"""Lance Namespace (catalog) integration layer.

Tables can be addressed by a ``(namespace_impl, namespace_properties, table_id)``
triple instead of a raw uri; this module owns everything between that triple and
a pylance call. Three design decisions shape the code:

1. **Only the triple is serialized, never the client.** Namespace clients are
   not picklable, so distributed tasks carry the triple and every process
   rebuilds its client through a per-process ``lru_cache``
   (:func:`get_or_create_namespace`). This is why entry points thread the three
   raw parameters around instead of a client object.

2. **Table creation delegates to the namespace.** ``mode="create"`` maps to
   the atomic ``declare_table`` operation, while overwrite describes first and
   declares only when the namespace raises its typed ``TableNotFoundError``.
   Other namespace failures propagate unchanged.

3. **Distributed workers reopen, they never receive an open dataset.**
   ``LanceDataset.__reduce__`` only carries (uri, storage_options, version,
   manifest, ...); ``_namespace_client``, ``_table_id`` and
   ``_namespace_client_managed_versioning`` are assigned after construction and
   are therefore dropped by pickle. A worker that received a pickled dataset
   would silently lose its namespace identity and its managed-versioning commit
   handler. :class:`DatasetOpenContext` carries the serializable facts instead
   and reopens on the worker.
"""

from __future__ import annotations

import os
from copy import copy
from dataclasses import dataclass, field
from datetime import datetime
from functools import lru_cache
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import unquote, urlparse

import lance
from lance.util import sanitize_ts
from lance_namespace import DeclareTableResponse, DescribeTableResponse, LanceNamespace

if TYPE_CHECKING:
    from collections.abc import Iterator

_NAMESPACE_CACHE_SIZE = int(os.environ.get("DAFT_LANCE_NAMESPACE_CACHE_SIZE", "16"))


def has_namespace_params(namespace_impl: str | None, table_id: list[str] | None) -> bool:
    """Whether namespace addressing is in effect (``namespace_properties`` stays optional)."""
    return namespace_impl is not None and table_id is not None


def validate_uri_or_namespace(
    uri: str | os.PathLike[str] | None,
    namespace_impl: str | None,
    table_id: list[str] | None,
    namespace_properties: dict[str, str] | None = None,
) -> None:
    """Enforce that exactly one addressing style is used: ``uri`` XOR the namespace triple."""
    has_uri = uri is not None
    has_ns = has_namespace_params(namespace_impl, table_id)

    if namespace_properties is not None and namespace_impl is None:
        raise ValueError("'namespace_impl' must be provided when 'namespace_properties' is provided.")
    if namespace_impl is not None and table_id is None:
        raise ValueError("'table_id' must be provided when 'namespace_impl' is provided.")
    if table_id is not None and namespace_impl is None:
        raise ValueError("'namespace_impl' must be provided when 'table_id' is provided.")
    if has_uri and has_ns:
        raise ValueError(
            "Cannot provide both 'uri' and namespace parameters. Use either 'uri' OR ('namespace_impl' + 'table_id')."
        )
    if not has_uri and not has_ns:
        raise ValueError("Must provide either 'uri' OR ('namespace_impl' + 'table_id').")


def _normalize_file_uri(location: str) -> str:
    """Strip a ``file://`` scheme to a plain filesystem path.

    Namespace impls return locations as URIs (dir namespace vends
    ``file:///...``), but the location is later used where a plain path is
    required: ``write_fragments(dataset_uri=...)``, ``LanceDataset.commit``,
    and ``pathlib`` checks in the sink. Object-store URIs pass through as-is.

    The path is percent-decoded: namespaces vend URI-encoded locations (a table
    under ``daft lance/`` comes back as ``daft%20lance/``), and writing to the
    literal encoded form would create a different directory than the one
    ``describe_table`` later resolves to.
    """
    parsed = urlparse(location)
    if parsed.scheme == "file":
        return unquote(parsed.path)
    return location


@lru_cache(maxsize=_NAMESPACE_CACHE_SIZE)
def _get_cached_namespace(
    namespace_impl: str, namespace_properties_tuple: tuple[tuple[str, str], ...] | None
) -> LanceNamespace:
    import lance_namespace as ln

    namespace_properties = dict(namespace_properties_tuple) if namespace_properties_tuple else {}
    return ln.connect(namespace_impl, namespace_properties)


def get_or_create_namespace(
    namespace_impl: str | None, namespace_properties: dict[str, str] | None
) -> LanceNamespace | None:
    """Per-process namespace client pool.

    ``ln.connect`` may build HTTP clients / perform auth, and workers re-derive
    the client for every scan task and fragment write, so connections are cached
    per (impl, properties). Properties are canonicalized to a sorted tuple
    because ``lru_cache`` keys must be hashable and dict ordering must not
    create duplicate connections.
    """
    if namespace_impl is None:
        return None
    namespace_properties_tuple = tuple(sorted(namespace_properties.items())) if namespace_properties else None
    return _get_cached_namespace(namespace_impl, namespace_properties_tuple)


def get_namespace_kwargs(
    namespace_impl: str | None,
    namespace_properties: dict[str, str] | None,
    table_id: list[str] | None,
) -> dict[str, Any]:
    """Kwargs wiring a namespace client into pylance APIs (``lance.dataset``, ``commit``, ...).

    Requires pylance >= 7 which accepts ``namespace_client`` + ``table_id`` natively.
    """
    if not has_namespace_params(namespace_impl, table_id):
        return {}

    namespace = get_or_create_namespace(namespace_impl, namespace_properties)
    if namespace is None:
        return {}
    return {"namespace_client": namespace, "table_id": table_id}


def get_namespace_commit_kwargs(
    namespace_impl: str | None,
    namespace_properties: dict[str, str] | None,
    table_id: list[str] | None,
    managed_versioning: bool,
) -> dict[str, Any]:
    """Namespace kwargs for commit APIs, including catalog-managed versioning."""
    kwargs = get_namespace_kwargs(namespace_impl, namespace_properties, table_id)
    if kwargs:
        kwargs["namespace_client_managed_versioning"] = managed_versioning
    return kwargs


# `lance.fragment.write_fragments` accepts the same namespace kwargs as `lance.dataset`.
get_write_fragments_kwargs = get_namespace_kwargs


def _storage_options(response: DescribeTableResponse | DeclareTableResponse) -> dict[str, str] | None:
    storage_options = getattr(response, "storage_options", None)
    if storage_options is None:
        return None
    return dict(storage_options)


def _response_location(response: DescribeTableResponse | DeclareTableResponse) -> str:
    location = getattr(response, "location", None) or getattr(response, "table_uri", None)
    if not location:
        raise ValueError("Namespace response did not include a table location.")
    return _normalize_file_uri(str(location))


@dataclass(frozen=True)
class ResolvedNamespaceTable:
    """A namespace table resolved to its physical access and versioning policy."""

    uri: str
    storage_options: dict[str, str] | None = None
    managed_versioning: bool = False


def _resolved_from_response(response: DescribeTableResponse | DeclareTableResponse) -> ResolvedNamespaceTable:
    return ResolvedNamespaceTable(
        uri=_response_location(response),
        storage_options=_storage_options(response),
        managed_versioning=getattr(response, "managed_versioning", None) is True,
    )


def _describe_table(namespace: LanceNamespace, table_id: list[str]) -> DescribeTableResponse:
    from lance_namespace import DescribeTableRequest

    # vend_credentials is explicit: when unset, whether the namespace returns
    # storage credentials is implementation-defined.
    return namespace.describe_table(DescribeTableRequest(id=table_id, vend_credentials=True))


def _declare_table(namespace: LanceNamespace, table_id: list[str]) -> ResolvedNamespaceTable:
    from lance_namespace import DeclareTableRequest

    response = namespace.declare_table(DeclareTableRequest(id=table_id, location=None, vend_credentials=True))
    return _resolved_from_response(response)


def resolve_namespace_table(
    *,
    namespace_impl: str | None,
    namespace_properties: dict[str, str] | None,
    table_id: list[str] | None,
    mode: str = "read",
) -> ResolvedNamespaceTable | None:
    """Resolve a namespace table to a :class:`ResolvedNamespaceTable`.

    ``mode="create"`` atomically declares a new table. ``mode="overwrite"``
    declares the table only when a typed ``TableNotFoundError`` is raised, and
    falls back to a second describe if it loses the declare race; other modes
    require the table to exist.
    """
    namespace = get_or_create_namespace(namespace_impl, namespace_properties)
    if namespace is None or table_id is None:
        return None

    if mode == "create":
        return _declare_table(namespace, table_id)

    from lance_namespace.errors import TableAlreadyExistsError, TableNotFoundError

    try:
        return _resolved_from_response(_describe_table(namespace, table_id))
    except TableNotFoundError:
        if mode != "overwrite":
            raise
        try:
            return _declare_table(namespace, table_id)
        except TableAlreadyExistsError:
            # Lost a declare race: another writer declared the table between our
            # describe and our declare. Overwrite targets whatever exists now, so
            # re-describing is the correct recovery. ``create`` deliberately does
            # not reach here -- for it the conflict is the answer.
            return _resolved_from_response(_describe_table(namespace, table_id))


def merge_storage_options(*layers: dict[str, Any] | None) -> dict[str, Any] | None:
    """Merge storage-option layers; later layers take precedence.

    Callers order layers from lowest to highest priority, conventionally:
    io_config-derived < user-provided ``storage_options`` < namespace-vended.

    Returning ``None`` rather than ``{}`` for an empty result is load-bearing:
    pylance only installs the namespace credential-refresh provider when the
    initial storage options are ``Some`` (``python/src/dataset.rs``). An empty
    dict would install a provider whose initial options carry no
    ``expires_at_millis``, i.e. one that is treated as never expiring and so
    never refreshes.
    """
    merged: dict[str, Any] = {}
    for layer in layers:
        if layer:
            merged.update(layer)
    return merged or None


def pop_namespace_params(open_kwargs: dict[str, Any]) -> tuple[str | None, dict[str, str] | None, list[str] | None]:
    """Remove and return the namespace triple from serialized open arguments."""
    return (
        open_kwargs.pop("namespace_impl", None),
        open_kwargs.pop("namespace_properties", None),
        open_kwargs.pop("table_id", None),
    )


def checkout_branch(
    dataset: lance.LanceDataset, branch: str, version: int | None = None, asof: Any = None
) -> lance.LanceDataset:
    if version is not None or asof is None:
        return dataset.checkout_version((branch, version))
    return checkout_asof(dataset.checkout_version((branch, None)), asof)


def checkout_asof(dataset: lance.LanceDataset, asof: Any) -> lance.LanceDataset:
    """Apply the same timestamp comparison as lance.dataset(asof=...)."""
    cutoff = sanitize_ts(asof)
    aware = cutoff.utcoffset() is not None
    candidates = []
    for item in dataset.versions():
        timestamp = cast(datetime, item["timestamp"])
        if (timestamp.astimezone() if aware else timestamp) < cutoff:
            candidates.append(item["version"])
    version = max(candidates, default=None)
    if version is None:
        raise ValueError(f"{cutoff} is earlier than the first version of this dataset")
    return dataset.checkout_version(version)


def branch_root_uri(uri: str, branch: str) -> str:
    """Remove the physical branch suffix using the branch from the opened manifest."""
    location = urlparse(uri)
    path = location.path.rstrip("/")
    for root in possible_branch_roots(uri):
        suffix = path[len(urlparse(root).path) :]
        if unquote(suffix) == f"/tree/{branch}":
            return root
    return uri


def possible_branch_roots(uri: str) -> Iterator[str]:
    """Look for an existing table above a path that does not open yet."""
    location = urlparse(uri)
    path = location.path.rstrip("/")
    while "/tree/" in path:
        path = path.rsplit("/tree/", 1)[0]
        yield location._replace(path=path).geturl()


def dataset_branch(dataset: lance.LanceDataset) -> str:
    return _snapshot_manifest_fields(dataset)[0]


def _read_varint(data: bytes, offset: int) -> tuple[int, int]:
    value = 0
    for shift in range(0, 70, 7):
        byte = data[offset]
        offset += 1
        value |= (byte & 127) << shift
        if byte < 128:
            return value, offset
    raise ValueError("Invalid Lance manifest varint")


def _snapshot_manifest_fields(dataset: lance.LanceDataset) -> tuple[str, bytes, bytes]:
    """Read the stable fields in Lance's Manifest protobuf from the opened handle.

    pylance 12 can retain the pre-checkout URI and cannot decode every branch
    transaction. The manifest carries timestamp (7), transaction file (12),
    and branch (20). Skip other fields, including unordered metadata maps.
    """
    data = dataset._ds.serialized_manifest()
    fields: dict[int, bytes] = {}
    offset = 0
    while offset < len(data):
        tag, offset = _read_varint(data, offset)
        number, wire_type = tag >> 3, tag & 7
        if wire_type == 2:
            size, offset = _read_varint(data, offset)
            if number in (7, 12, 20):
                fields[number] = data[offset : offset + size]
            offset += size
        elif wire_type == 0:
            _, offset = _read_varint(data, offset)
        elif wire_type in (1, 5):
            offset += 8 if wire_type == 1 else 4
        else:
            raise ValueError("Unsupported field in Lance manifest")
    return fields.get(20, b"main").decode(), fields.get(7, b""), fields.get(12, b"")


def _branch_generation(dataset: lance.LanceDataset, branch: str) -> tuple[tuple[int, str], ...]:
    if branch == "main":
        return ()
    metadata = dataset.branches.list().get(branch)
    if metadata is None or not metadata["branch_identifier"]:
        raise ValueError(f"Lance branch {branch!r} has no verifiable generation")
    return tuple(metadata["branch_identifier"])


@dataclass(frozen=True)
class SnapshotIdentity:
    branch: str
    generation: tuple[tuple[int, str], ...]
    timestamp: bytes
    transaction_file: bytes

    @classmethod
    def capture(cls, dataset: lance.LanceDataset) -> SnapshotIdentity:
        branch, timestamp, transaction_file = _snapshot_manifest_fields(dataset)
        if not timestamp and not transaction_file:
            raise ValueError("The Lance manifest has no verifiable snapshot identity")
        return cls(branch, _branch_generation(dataset, branch), timestamp, transaction_file)

    def verify(self, dataset: lance.LanceDataset) -> None:
        if self != self.capture(dataset):
            raise ValueError("Lance snapshot identity changed after planning")


def normalize_dataset_uri(uri: str) -> str:
    location = _normalize_file_uri(uri)
    parsed = urlparse(location)
    if not parsed.scheme:
        return os.path.realpath(location)
    return location.rstrip("/") if parsed.path.rstrip("/") else location


def open_resolved_dataset(
    uri: str,
    *,
    version: int | None = None,
    asof: Any = None,
    managed_versioning: bool = False,
    **options: Any,
) -> lance.LanceDataset:
    """Open a physical location without resolving a namespace table again."""
    if options.get("table_id") is None:
        return lance.dataset(uri, version=version, asof=asof, **options)
    dataset = lance.LanceDataset(
        uri, version=version, namespace_client_managed_versioning=managed_versioning, **options
    )
    return checkout_asof(dataset, asof) if version is None and asof is not None else dataset


@dataclass(frozen=True)
class DatasetOpenContext:
    """Everything a distributed worker needs to reopen a table, and nothing else.

    Maintenance operations (compaction, scalar index, merge columns) plan on the
    driver and execute on workers. The driver's live ``LanceDataset`` cannot be
    shipped: pickling it drops the namespace client, the table id and the
    managed-versioning flag (see this module's docstring), so a worker would
    commit as if the table were an unmanaged uri table.

    This context is the serializable substitute. It deliberately excludes the
    live dataset, the namespace client, ``serialized_manifest``, ``session``,
    ``commit_lock`` and ``asof``:

    * the client is rebuilt per process from the triple via the ``lru_cache``;
    * workers validate a compact snapshot identity against the reopened manifest;
    * the driver resolves ``asof`` and tags before serializing the context.
      A branch selected by checkout is recorded separately from the starting URI.
    """

    uri: str
    version: int
    storage_options: dict[str, Any] | None = field(default=None, repr=False)

    namespace_impl: str | None = None
    namespace_properties: dict[str, str] | None = None
    table_id: list[str] | None = None
    managed_versioning: bool = False

    block_size: int | None = None
    index_cache_size: int | None = None
    metadata_cache_size_bytes: int | None = None
    default_scan_options: dict[str, Any] | None = field(default=None, repr=False)
    branch: str | None = None
    identity: SnapshotIdentity | None = None
    open_options: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dataset(
        cls,
        dataset: lance.LanceDataset,
        uri: str,
        *,
        storage_options: dict[str, Any] | None = None,
        namespace_impl: str | None = None,
        namespace_properties: dict[str, str] | None = None,
        table_id: list[str] | None = None,
        managed_versioning: bool = False,
        block_size: int | None = None,
        index_cache_size: int | None = None,
        metadata_cache_size_bytes: int | None = None,
        default_scan_options: dict[str, Any] | None = None,
        branch: str | None = None,
        checkout: bool = True,
        open_options: dict[str, Any] | None = None,
    ) -> DatasetOpenContext:
        """Derive a context from the snapshot the driver actually opened."""
        identity = SnapshotIdentity.capture(dataset)
        if branch is not None and branch != identity.branch:
            raise ValueError(f"branch {branch!r} does not match the Dataset snapshot branch {identity.branch!r}")
        return cls(
            uri=uri,
            version=dataset.version,
            storage_options=storage_options,
            namespace_impl=namespace_impl,
            namespace_properties=namespace_properties,
            table_id=table_id,
            managed_versioning=managed_versioning,
            block_size=block_size,
            index_cache_size=index_cache_size,
            metadata_cache_size_bytes=metadata_cache_size_bytes,
            default_scan_options=default_scan_options,
            branch=identity.branch if checkout else None,
            identity=identity,
            open_options=dict(open_options or {}),
        )

    @property
    def namespace_kwargs(self) -> dict[str, Any]:
        return get_namespace_kwargs(self.namespace_impl, self.namespace_properties, self.table_id)

    @property
    def commit_kwargs(self) -> dict[str, Any]:
        return get_namespace_commit_kwargs(
            self.namespace_impl,
            self.namespace_properties,
            self.table_id,
            self.managed_versioning,
        )

    def _open(self, version: int | None) -> lance.LanceDataset:
        """Open through the low-level constructor, passing the physical uri.

        ``lance.dataset(None, namespace_client=..., table_id=...)`` resolves the
        location with a Python-side ``describe_table`` on *every* call, which
        would put one namespace round-trip on every task. The driver already
        resolved the location, so workers pass the uri directly and the
        constructor still installs the namespace wiring (credential provider and,
        when the catalog manages versioning, the commit handler).
        """
        dataset = open_resolved_dataset(
            self.uri,
            version=version if self.branch is None else None,
            storage_options=self.storage_options,
            block_size=self.block_size,
            index_cache_size=self.index_cache_size,
            metadata_cache_size_bytes=self.metadata_cache_size_bytes,
            default_scan_options=self.default_scan_options,
            managed_versioning=self.managed_versioning,
            **self.namespace_kwargs,
            **self.open_options,
        )
        return checkout_branch(dataset, self.branch, version) if self.branch is not None else dataset

    def open_pinned(self) -> lance.LanceDataset:
        """Open the exact snapshot the driver planned against.

        Every worker must see the same fragment ids and schema the coordinator
        used to build its plan, so this is the default for worker code.
        """
        dataset = self._open(self.version)
        if self.identity is not None:
            self.identity.verify(dataset)
        return dataset

    def open_latest(self, driver_dataset: lance.LanceDataset | None = None) -> lance.LanceDataset:
        """Open the newest version; only for coordinator steps that must observe worker output."""
        if driver_dataset is None:
            dataset = self._open(None)
        else:
            self.validate_namespace_binding()
            dataset = copy(driver_dataset)
            dataset.checkout_latest()  # type: ignore[no-untyped-call]
        if self.identity is not None:
            self.identity.verify(dataset.checkout_version(self.version))
        return dataset

    def validate_namespace_binding(self) -> None:
        """Check the catalog still registers the selected table before publishing."""
        if self.table_id is None:
            return
        resolved = resolve_namespace_table(
            namespace_impl=self.namespace_impl,
            namespace_properties=self.namespace_properties,
            table_id=self.table_id,
        )
        if resolved is None or (
            normalize_dataset_uri(resolved.uri) != normalize_dataset_uri(self.uri)
            or resolved.managed_versioning != self.managed_versioning
        ):
            raise ValueError("Lance namespace table binding changed after planning")

    def validate_for_commit(self) -> None:
        """Validate the published target without replacing the driver's Dataset."""
        self.validate_namespace_binding()
        if self.identity is not None:
            self.open_pinned()


def open_dataset_from_open_kwargs(ds_uri: str | None, open_kwargs: dict[str, Any] | None) -> lance.LanceDataset:
    """Re-open a dataset on a worker from serialized open arguments.

    The namespace client is not picklable, so only the (impl, properties, table_id)
    triple travels with the task; the client is re-created here via the lru cache.
    """
    open_kwargs = dict(open_kwargs or {})
    snapshot = open_kwargs.pop("snapshot", None)
    if isinstance(snapshot, DatasetOpenContext):
        return snapshot.open_pinned()
    namespace_impl, namespace_properties, table_id = pop_namespace_params(open_kwargs)
    return lance.dataset(
        None if has_namespace_params(namespace_impl, table_id) else ds_uri,
        **get_namespace_kwargs(namespace_impl, namespace_properties, table_id),
        **open_kwargs,
    )
