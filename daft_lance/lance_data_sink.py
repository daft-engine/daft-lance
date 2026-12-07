from __future__ import annotations

import logging
import pathlib
import uuid
import warnings
from dataclasses import dataclass
from itertools import chain
from typing import TYPE_CHECKING, Any, Literal, cast

import lance
from lance.fragment import FragmentMetadata

from daft.context import get_context
from daft.datatype import DataType
from daft.dependencies import pa
from daft.io import DataSink
from daft.io.object_store_options import io_config_to_storage_options
from daft.io.sink import WriteResult
from daft.recordbatch import MicroPartition
from daft.schema import Schema
from daft_lance._blob import (
    BlobV2WritePolicy,
    LanceStorageVersion,
    _pyarrow_schema_castable,
    blob_aware_schema_for_validation,
    detect_blob_v2_columns,
    resolve_storage_version,
)
from daft_lance.namespace import (
    DatasetOpenContext,
    ResolvedNamespaceTable,
    branch_root_uri,
    checkout_branch,
    dataset_branch,
    get_namespace_commit_kwargs,
    get_namespace_kwargs,
    get_write_fragments_kwargs,
    merge_storage_options,
    normalize_dataset_uri,
    open_resolved_dataset,
    possible_branch_roots,
    resolve_namespace_table,
    validate_uri_or_namespace,
)

DAFT_IDEMPOTENCE_KEY = "daft.idempotence-key"

if TYPE_CHECKING:
    from collections.abc import Iterator

    from daft.checkpoint import IdempotentCommit
    from daft.daft import IOConfig

logger = logging.getLogger(__name__)

# What the caller asks for, and what the write physically does. ``insert_overwrite``
# writes exactly like an append -- it only differs at commit time -- so it is
# normalized to "append" once in the constructor. Every mode check outside the
# commit path reads the normalized value, because a check that forgets the new
# mode fails silently (see resolve_storage_version, which would skip the
# storage-version compatibility check entirely).
LancePhysicalWriteMode = Literal["create", "append", "overwrite"]


@dataclass
class _CheckpointWriteResult(WriteResult[list[FragmentMetadata]]):
    target: tuple[str, str]


def _dataset_stats(dataset: lance.LanceDataset) -> MicroPartition:
    """The single-row write result: dataset stats plus the version just produced."""
    stats = dataset.stats.dataset_stats()
    return MicroPartition.from_pydict(
        {
            "num_fragments": pa.array([stats["num_fragments"]], type=pa.int64()),
            "num_deleted_rows": pa.array([stats["num_deleted_rows"]], type=pa.int64()),
            "num_small_files": pa.array([stats["num_small_files"]], type=pa.int64()),
            "version": pa.array([dataset.version], type=pa.int64()),
        }
    )


class LanceDataSink(DataSink[list[FragmentMetadata]]):
    """WriteSink for writing data to a Lance dataset."""

    def __init__(
        self,
        uri: str | pathlib.Path | None,
        schema: Schema | pa.Schema,
        mode: Literal["create", "append", "overwrite", "insert_overwrite"] = "create",
        io_config: IOConfig | None = None,
        *,
        branch: str | None = None,
        overwrite_where: str | None = None,
        table_id: list[str] | None = None,
        namespace_impl: str | None = None,
        namespace_properties: dict[str, str] | None = None,
        blob_columns: list[str] | None = None,
        max_rows_per_file: int = 1024 * 1024,
        max_rows_per_group: int = 1024,
        max_bytes_per_file: int = 90 * 1024 * 1024 * 1024,
        data_storage_version: LanceStorageVersion | None = None,
        use_legacy_format: bool | None = None,
        enable_stable_row_ids: bool = False,
        storage_options: dict[str, str] | None = None,
        use_mem_wal: bool = False,
        compact_after_write: bool = True,
        checkpoint: IdempotentCommit | None = None,
    ) -> None:
        self._reject_unsupported_modes(mode, use_legacy_format)
        self._reject_namespace_mem_wal(namespace_impl, table_id, use_mem_wal)
        self._validate_insert_overwrite(mode, overwrite_where, use_mem_wal)
        validate_uri_or_namespace(uri, namespace_impl, table_id, namespace_properties)
        if uri is not None and not isinstance(uri, (str, pathlib.Path)):
            raise TypeError(f"Expected URI to be str or pathlib.Path, got {type(uri)}")

        self._mode = mode
        self._is_insert_overwrite = mode == "insert_overwrite"
        self._write_mode: LancePhysicalWriteMode = "append" if mode == "insert_overwrite" else mode
        self._overwrite_where = overwrite_where.strip() if overwrite_where is not None else None
        self._uri = uri
        self._branch = branch
        if branch == "":
            raise ValueError("branch must be a non-empty name")
        if mode == "create" and branch is not None:
            raise ValueError("mode='create' creates a table. Use append or overwrite for an existing branch.")
        self._namespace_impl = namespace_impl
        self._namespace_properties = namespace_properties
        self._table_id = table_id
        self._io_config = get_context().daft_planning_config.default_io_config if io_config is None else io_config
        self._user_storage_options = storage_options
        if checkpoint is not None and mode != "append":
            raise NotImplementedError("Lance checkpoint writes currently support mode='append' only.")
        if checkpoint is not None and use_mem_wal:
            raise NotImplementedError("Lance checkpoint writes currently do not support use_mem_wal=True.")
        self._checkpoint = checkpoint
        self._checkpoint_enabled = checkpoint is not None
        self._init_lance_knobs(
            max_rows_per_file=max_rows_per_file,
            max_rows_per_group=max_rows_per_group,
            max_bytes_per_file=max_bytes_per_file,
            use_legacy_format=use_legacy_format,
            enable_stable_row_ids=enable_stable_row_ids,
        )
        self._pyarrow_schema = self._normalize_schema(schema)
        self._init_blob_policy(blob_columns)
        self._requested_storage_version = self._blob.apply_blob_v2_default(data_storage_version)

        self._use_mem_wal = use_mem_wal
        self._compact_after_write = compact_after_write
        self._mem_wal_total_rows: int = 0
        self._mem_wal_total_bytes: int = 0

        # Resolved by start() on the driver, before the sink is serialized to workers.
        # Construction must stay side-effect free: no namespace calls, no dataset opens.
        self._table_uri: str | None = None
        self._storage_options: dict[str, str] | None = None
        self._managed_versioning = False
        self._data_storage_version: LanceStorageVersion | None = None
        self._effective_pyarrow_schema: pa.Schema | None = None
        self._version: int = 0
        self._table_schema: pa.Schema | None = None
        self._target: DatasetOpenContext | None = None
        self._driver_dataset: lance.LanceDataset | None = None
        self._checkpoint_target: tuple[str, str] | None = None

        self._schema = Schema._from_field_name_and_types(
            [
                ("num_fragments", DataType.int64()),
                ("num_deleted_rows", DataType.int64()),
                ("num_small_files", DataType.int64()),
                ("version", DataType.int64()),
            ]
        )

    def start(self) -> None:
        """Resolve the target table and validate the requested mode against it.

        Runs once on the driver before the sink is serialized to workers, so this
        is the single place where namespace side effects (``declare_table``) and
        dataset opens happen.
        """
        resolved = self._resolve_table()
        self._table_uri = normalize_dataset_uri(resolved.uri)
        self._storage_options = self._merged_storage_options(resolved)
        self._managed_versioning = resolved.managed_versioning

        existing = self._absorb_existing_dataset()
        self._driver_dataset = existing
        self._target = None
        if existing is not None:
            self._target = DatasetOpenContext.from_dataset(
                existing,
                uri=self._table_uri,
                branch=self._branch,
                checkout=self._branch is not None,
                storage_options=self._storage_options,
                namespace_impl=self._namespace_impl,
                namespace_properties=self._namespace_properties,
                table_id=self._table_id,
                managed_versioning=self._managed_versioning,
            )
        if self._checkpoint is not None:
            assert self._target is not None and self._target.identity is not None
            branch = self._target.identity.branch
            root = branch_root_uri(self._table_uri, branch) if branch != "main" else self._table_uri
            self._checkpoint_target = root, branch
            self._checkpointed_write_results()
        existing_version = getattr(existing, "data_storage_version", None) if existing is not None else None
        self._data_storage_version = resolve_storage_version(
            self._requested_storage_version,
            existing_version,
            self._write_mode,
        )

        # Auto-pick up any existing lance.blob.v2 columns when appending so the
        # write path wraps the matching daft binary columns.
        if self._write_mode == "append" and self._table_schema is not None:
            self._blob.add_columns(detect_blob_v2_columns(self._table_schema))

        if self._is_insert_overwrite:
            assert existing is not None, "insert_overwrite requires an existing dataset"
            self._validate_overwrite_where_against_table(existing)

        # Schema actually written to the dataset (blob columns retyped to lance.blob.v2).
        self._effective_pyarrow_schema = self._blob.build_effective_schema(self._pyarrow_schema)

    def _ensure_started(self) -> None:
        """Resolve the table if this checkpoint path runs before write_sink().start()."""
        if self._effective_pyarrow_schema is None:
            self.start()

    def _validate_overwrite_where_against_table(self, dataset: lance.LanceDataset) -> None:
        """Fail on the driver, before any data is written, if the filter is unusable.

        Planning a scan is enough to surface parse errors and unknown columns;
        without this the write only fails at commit time, after the input has
        already been written to storage.
        """
        assert self._overwrite_where is not None
        try:
            dataset.scanner(columns=[], filter=self._overwrite_where, limit=1).explain_plan(True)
        except Exception as e:
            raise ValueError(
                f"overwrite_where={self._overwrite_where!r} is not a valid Lance filter for this table: {e}"
            ) from e

    @property
    def _namespace_kwargs(self) -> dict[str, Any]:
        return get_namespace_kwargs(self._namespace_impl, self._namespace_properties, self._table_id)

    @property
    def _namespace_commit_kwargs(self) -> dict[str, Any]:
        return get_namespace_commit_kwargs(
            self._namespace_impl,
            self._namespace_properties,
            self._table_id,
            self._managed_versioning,
        )

    @property
    def _dataset_uri_arg(self) -> str | None:
        return None if self._namespace_impl is not None and self._table_id is not None else self._table_uri

    def _resolve_table(self) -> ResolvedNamespaceTable:
        if self._uri is not None:
            return ResolvedNamespaceTable(uri=str(self._uri))
        mode = self._write_mode if self._branch is None and self._write_mode in ("create", "overwrite") else "read"
        resolved = resolve_namespace_table(
            namespace_impl=self._namespace_impl,
            namespace_properties=self._namespace_properties,
            table_id=self._table_id,
            mode=mode,
        )
        if resolved is None:
            raise ValueError("Unable to resolve Lance dataset URI from namespace.")
        return resolved

    def _merged_storage_options(self, resolved: ResolvedNamespaceTable) -> dict[str, str] | None:
        """Layer storage options: io_config-derived < user-provided < namespace-vended.

        For a plain URI, explicitly provided options (including ``{}``) replace
        the io_config-derived ones, preserving the historical sink behavior.
        """
        io_derived = io_config_to_storage_options(self._io_config, resolved.uri)
        if self._uri is not None:
            return self._user_storage_options if self._user_storage_options is not None else io_derived
        return merge_storage_options(io_derived, self._user_storage_options, resolved.storage_options)

    @staticmethod
    def _reject_unsupported_modes(
        mode: Literal["create", "append", "overwrite", "insert_overwrite"],
        use_legacy_format: bool | None,
    ) -> None:
        # This mode was never functional and customers must use merge_columns_df.
        if mode == "merge":  # type: ignore[comparison-overlap]
            raise ValueError(
                'mode="merge" is no longer supported by LanceDataSink. Use '
                "daft_lance.merge_columns_df(df, uri, ...) for row-level merges keyed by "
                "_rowaddr/fragment_id, or daft_lance.merge_columns(uri, transform=...) "
                "for column merges driven by a UDF."
            )
        # Remove this warning when use_legacy_format is removed upstream.
        if use_legacy_format is not None:
            warnings.warn(
                "use_legacy_format is deprecated upstream in Lance and will be removed; "
                "use data_storage_version instead.",
                DeprecationWarning,
                stacklevel=3,
            )

    @staticmethod
    def _validate_insert_overwrite(
        mode: Literal["create", "append", "overwrite", "insert_overwrite"],
        overwrite_where: str | None,
        use_mem_wal: bool,
    ) -> None:
        """Conditional overwrite needs a predicate, and only works copy-on-write."""
        if mode != "insert_overwrite":
            if overwrite_where is not None:
                raise ValueError(f'overwrite_where is only supported with mode="insert_overwrite", got mode="{mode}".')
            return
        if overwrite_where is None or not overwrite_where.strip():
            raise ValueError(
                'mode="insert_overwrite" requires a non-empty SQL predicate in overwrite_where, '
                "e.g. overwrite_where=\"dt = '2026-08-25'\"."
            )
        if use_mem_wal:
            raise ValueError(
                'mode="insert_overwrite" is not supported with use_mem_wal=True. The conditional '
                "overwrite commits deletions against a pinned dataset version, which the mem-WAL "
                "write path does not go through."
            )

    @staticmethod
    def _reject_namespace_mem_wal(namespace_impl: str | None, table_id: list[str] | None, use_mem_wal: bool) -> None:
        """Reject the namespace + mem-WAL combination instead of failing mid-write.

        The namespace write path declares the table up front (a metadata-only
        reservation), but the mem-WAL path then asks Lance for a namespace-aware
        ``write_dataset(mode="create")``, which declares the same table a second
        time and raises ``TableAlreadyExistsError``. Supporting this needs the
        mem-WAL path to skip our own declare and let the native create own it;
        until then, fail loudly at construction time.
        """
        if use_mem_wal and namespace_impl is not None and table_id is not None:
            raise ValueError(
                "use_mem_wal=True is not supported with namespace-addressed tables "
                "('namespace_impl' + 'table_id'). Write to a 'uri' instead, or set "
                "use_mem_wal=False."
            )

    def _init_lance_knobs(
        self,
        *,
        max_rows_per_file: int,
        max_rows_per_group: int,
        max_bytes_per_file: int,
        use_legacy_format: bool | None,
        enable_stable_row_ids: bool,
    ) -> None:
        self._max_rows_per_file = max_rows_per_file
        self._max_rows_per_group = max_rows_per_group
        self._max_bytes_per_file = max_bytes_per_file
        self._use_legacy_format = use_legacy_format
        self._enable_stable_row_ids = enable_stable_row_ids

    @staticmethod
    def _normalize_schema(schema: Schema | pa.Schema) -> pa.Schema:
        if isinstance(schema, Schema):
            return schema.to_pyarrow_schema()
        if isinstance(schema, pa.Schema):
            return schema
        raise TypeError(f"Expected schema to be Schema or pa.Schema, got {type(schema)}")

    def _init_blob_policy(self, blob_columns: list[str] | None) -> None:
        self._blob = BlobV2WritePolicy(blob_columns)
        self._blob.validate_columns_present(self._pyarrow_schema)

    def _absorb_existing_dataset(self) -> lance.LanceDataset | None:
        """Open the existing dataset (if any), set table-state, and validate the requested mode.

        - Returns the dataset when one exists.
        - Raises ``ValueError`` if appending to a missing dataset.
        - Raises ``ValueError`` if creating where a dataset already exists.
        - Raises ``FileExistsError`` if creating where a regular file already lives.
        """
        dataset: lance.LanceDataset | None
        assert self._table_uri is not None
        try:
            dataset = open_resolved_dataset(
                self._table_uri,
                storage_options=self._storage_options,
                managed_versioning=self._managed_versioning,
                **self._namespace_kwargs,
            )
        except (ValueError, FileNotFoundError, OSError) as e:
            # Pinned to the Rust message format; lance has no typed exception. See test_lance_message_format_unchanged.
            if "was not found" in str(e):
                dataset = None
            else:
                # Re-raise other errors (permissions, network, etc.)
                raise

        if dataset is None:
            if self._write_mode == "append" or self._branch is not None:
                raise ValueError(f"Cannot {self._mode} to non-existent Lance dataset.")
            if self._uri is not None:
                for root in possible_branch_roots(self._table_uri):
                    try:
                        lance.dataset(root, storage_options=self._storage_options)
                    except (ValueError, FileNotFoundError, OSError) as e:
                        if "was not found" not in str(e):
                            raise
                    else:
                        raise ValueError("The target branch does not exist. Create it in Lance before writing.")
            if self._write_mode == "create" and self._storage_options is None and self._table_uri is not None:
                p = pathlib.Path(self._table_uri)
                if p.is_file():
                    raise FileExistsError("Target path points to a file, cannot create a dataset here.")
            return None

        if self._branch is not None:
            uri_branch = dataset_branch(dataset)
            if uri_branch not in ("main", self._branch):
                raise ValueError(f"branch {self._branch!r} conflicts with dataset URI branch {uri_branch!r}")
            dataset = checkout_branch(dataset, self._branch)
        table_schema = dataset.schema
        self._table_schema = table_schema
        self._version = dataset.version

        if self._write_mode == "create":
            raise ValueError(
                "Cannot create a Lance dataset at a location where one already exists. "
                'Use mode="overwrite" to replace it or mode="append" to add to it.'
            )

        if self._write_mode == "append" and not _pyarrow_schema_castable(
            blob_aware_schema_for_validation(self._pyarrow_schema, table_schema),
            blob_aware_schema_for_validation(table_schema, table_schema),
        ):
            raise ValueError(
                "Schema of data does not match table schema\n"
                f"Data schema:\n{self._pyarrow_schema}\nTable Schema:\n{self._table_schema}"
            )
        return dataset

    def name(self) -> str:
        """Optional custom sink name."""
        return "Lance Write"

    def schema(self) -> Schema:
        return self._schema

    def checkpoint_file_format(self) -> str | None:
        """Return the checkpoint metadata format for this sink.

        Daft core calls this while building the DataSink pipeline. Returning
        "lance" means Daft should stage this sink's per-input write_results as
        Lance checkpoint metadata. Returning None keeps the normal DataSink path.
        """
        return "lance" if self._checkpoint_enabled else None

    def __getstate__(self) -> dict[str, Any]:
        """Customize how this sink is pickled for Ray workers.

        Ray workers call write(), but they do not call finalize(). They only
        need _checkpoint_enabled so Daft still stages write_results. The
        checkpoint store stays on the driver because it cannot be pickled and
        is only needed later by finalize().
        """
        state = self.__dict__.copy()
        state["_driver_dataset"] = None
        if self._checkpoint_enabled:
            state["_checkpoint"] = None
        return state

    def _prepare_arrow_table(self, input_table: pa.Table) -> pa.Table:
        target_schema = self._table_schema if self._table_schema is not None else self._pyarrow_schema
        target_schema = self._blob.cast_target_schema(target_schema)
        if self._table_schema is not None:
            return input_table.cast(target_schema)
        if not pa.Schema.equals(target_schema, input_table.schema):
            return input_table.cast(target_schema)
        return pa.Table.from_batches(input_table.to_batches(), target_schema)

    def _write_arrow_table(
        self, table: pa.Table, target: lance.LanceDataset | str
    ) -> WriteResult[list[FragmentMetadata]]:
        wrapped = self._blob.wrap_table(table)
        fragments = cast(
            list[FragmentMetadata],
            lance.fragment.write_fragments(
                wrapped,
                dataset_uri=target,
                mode=self._write_mode,
                storage_options=self._storage_options,
                max_rows_per_file=self._max_rows_per_file,
                max_rows_per_group=self._max_rows_per_group,
                max_bytes_per_file=self._max_bytes_per_file,
                data_storage_version=self._data_storage_version,
                use_legacy_format=self._use_legacy_format,
                enable_stable_row_ids=self._enable_stable_row_ids,
                **get_write_fragments_kwargs(self._namespace_impl, self._namespace_properties, self._table_id),
            ),
        )
        # Blob V2 sidecars are not included in FragmentMetadata.files.
        bytes_written = sum(
            (f.file_size_bytes or 0) for frag in fragments for f in (getattr(frag, "files", None) or ())
        )
        if self._checkpoint_enabled:
            assert self._checkpoint_target is not None
            return _CheckpointWriteResult(fragments, bytes_written, wrapped.num_rows, self._checkpoint_target)
        return WriteResult(result=fragments, bytes_written=bytes_written, rows_written=wrapped.num_rows)

    def _open_latest_target(self) -> lance.LanceDataset:
        if self._target is not None:
            return self._target.open_latest()
        return lance.dataset(self._dataset_uri_arg, storage_options=self._storage_options, **self._namespace_kwargs)

    def _ensure_mem_wal_dataset(self) -> lance.LanceDataset:
        assert self._effective_pyarrow_schema is not None, "LanceDataSink.start() must run before writes"
        try:
            ds = self._open_latest_target()
        except (ValueError, FileNotFoundError, OSError):
            if self._target is not None:
                raise
            ds = None

        if ds is None:
            ds = lance.write_dataset(
                pa.table(
                    {f.name: pa.array([], type=f.type) for f in self._effective_pyarrow_schema},
                    schema=self._effective_pyarrow_schema,
                ),
                self._dataset_uri_arg,
                mode="create",
                storage_options=self._storage_options,
                data_storage_version=self._data_storage_version,
                use_legacy_format=self._use_legacy_format,
                **self._namespace_kwargs,
            )

        details = ds.mem_wal_index_details()
        if details is None or details.get("num_shards", -1) < 0:
            ds.initialize_mem_wal(unsharded=True)

        return ds

    def _write_arrow_table_mem_wal(
        self, table: pa.Table, ds: lance.LanceDataset
    ) -> WriteResult[list[FragmentMetadata]]:
        shard_id = str(uuid.uuid4())
        with ds.mem_wal_writer(shard_id) as writer:
            writer.put(table)
            stats = writer.stats()
        bytes_written = stats.get("wal_flush_bytes", 0)
        return WriteResult(result=[], bytes_written=bytes_written, rows_written=table.num_rows)

    def write(self, micropartitions: Iterator[MicroPartition]) -> Iterator[WriteResult[list[FragmentMetadata]]]:
        """Writes fragments from the given micropartitions."""
        if self._use_mem_wal:
            yield from self._write_mem_wal(micropartitions)
        else:
            yield from self._write_cow(micropartitions)

    def _write_cow(self, micropartitions: Iterator[MicroPartition]) -> Iterator[WriteResult[list[FragmentMetadata]]]:
        assert self._table_uri is not None, "LanceDataSink.start() must run before writes"
        target = self._target.open_pinned() if self._target is not None else self._table_uri
        buffer = _LanceFragmentBuffer(
            max_rows=self._max_rows_per_file,
            max_bytes=self._max_bytes_per_file,
        )

        for micropartition in micropartitions:
            arrow_table = self._prepare_arrow_table(micropartition.to_arrow())

            # Oversized inputs flush whatever we already have, then write directly
            # so Lance can split internally.
            if arrow_table.num_rows >= self._max_rows_per_file or arrow_table.nbytes >= self._max_bytes_per_file:
                if buffer.has_rows():
                    yield self._write_arrow_table(buffer.drain(), target)
                yield self._write_arrow_table(arrow_table, target)
                continue

            if buffer.add(arrow_table):
                yield self._write_arrow_table(buffer.drain(), target)

        if buffer.has_rows():
            yield self._write_arrow_table(buffer.drain(), target)

    def _write_mem_wal(
        self, micropartitions: Iterator[MicroPartition]
    ) -> Iterator[WriteResult[list[FragmentMetadata]]]:
        ds = self._ensure_mem_wal_dataset()
        for micropartition in micropartitions:
            arrow_table = self._prepare_arrow_table(micropartition.to_arrow())
            wrapped = self._blob.wrap_table(arrow_table)
            result = self._write_arrow_table_mem_wal(wrapped, ds)
            self._mem_wal_total_rows += wrapped.num_rows
            self._mem_wal_total_bytes += result.bytes_written
            yield result

    @staticmethod
    def _enum_name(value: Any) -> str:
        """Return the name for checkpoint enum values."""
        if isinstance(value, str):
            return value
        name = getattr(value, "name", None)
        if isinstance(name, str):
            return name
        text = str(value)
        if "." in text:
            return text.rsplit(".", 1)[-1]
        raise TypeError(f"expected checkpoint enum or string, got {value!r}")

    def _pending_checkpoint_ids(self) -> list[str]:
        """Return checkpoint ids that are sealed but not marked committed.

        These ids point to staged Lance write_results. After the Lance append
        transaction lands, we mark these ids committed so the store stops
        returning their write_results as pending work.
        """
        assert self._checkpoint is not None
        return [
            checkpoint.id
            for checkpoint in self._checkpoint.store.list_checkpoints()
            if self._enum_name(checkpoint.status) == "Checkpointed"
        ]

    def _checkpointed_write_results(self) -> list[WriteResult[list[FragmentMetadata]]]:
        """Read staged Lance write_results from the checkpoint store.

        Daft core stores DataSink output as Arrow IPC MicroPartitions. This
        decodes those blobs and returns the original WriteResult objects, whose
        result fields contain Lance fragments.
        """
        assert self._checkpoint is not None

        write_results: list[WriteResult[list[FragmentMetadata]]] = []
        for file_metadata in self._checkpoint.store.get_checkpointed_files():
            if self._enum_name(file_metadata.format) != "Lance":
                raise RuntimeError(
                    "unexpected checkpoint metadata format for Lance write; "
                    f"expected Lance, got {file_metadata.format!r}"
                )

            try:
                micropartition = MicroPartition.from_ipc_stream(file_metadata.data)
                payload = micropartition.to_pydict()
                write_results.extend(payload["write_results"])
            except Exception as e:
                raise RuntimeError(
                    "failed to decode Lance write_results from checkpoint store; "
                    "expected an Arrow IPC MicroPartition with a python `write_results` column"
                ) from e
        if write_results and self._checkpoint_target is not None:
            target = self._checkpoint_target
            for result in write_results:
                if isinstance(result, _CheckpointWriteResult):
                    if result.target != target:
                        raise ValueError("Lance checkpoint contains staged fragments for a different table or branch")
                elif target[1] != "main":
                    raise ValueError("Lance checkpoint fragments lack a target branch. Use a new checkpoint store.")
        return write_results

    @staticmethod
    def _dataset_version(dataset: Any) -> int:
        """Return the current Lance dataset version number."""
        return int(getattr(dataset, "version", getattr(dataset, "latest_version", 0)))

    def _dataset_stats_result(self, dataset: Any) -> MicroPartition:
        """Build the MicroPartition returned by write_lance."""
        stats = dataset.stats.dataset_stats()
        return MicroPartition.from_pydict(
            {
                "num_fragments": pa.array([stats["num_fragments"]], type=pa.int64()),
                "num_deleted_rows": pa.array([stats["num_deleted_rows"]], type=pa.int64()),
                "num_small_files": pa.array([stats["num_small_files"]], type=pa.int64()),
                "version": pa.array([self._dataset_version(dataset)], type=pa.int64()),
            }
        )

    def _idempotence_key_exists(self, dataset: Any) -> bool:
        """Return True if Lance already has a transaction for this commit key.

        Checkpointed Lance commits write DAFT_IDEMPOTENCE_KEY into transaction
        properties. Retries scan the history for the same value to avoid
        appending the same fragments twice.
        """
        assert self._checkpoint is not None

        version = max(self._dataset_version(dataset), 1)
        if self._checkpoint_target is not None and self._checkpoint_target[1] != "main":
            branch = self._checkpoint_target[1]
            # The fork transaction cannot contain a sink commit key, and
            # pylance 12 cannot deserialize this operation into Python.
            fork_version = dataset.branches.list()[branch]["parent_version"]
            version -= fork_version
            if version <= 0:
                return False
        for transaction in dataset.get_transactions(version):
            if transaction is None:
                continue
            properties = getattr(transaction, "transaction_properties", None) or {}
            if properties.get(DAFT_IDEMPOTENCE_KEY) == self._checkpoint.idempotence_key:
                return True
        return False

    def checkpoint_commit_exists(self) -> bool:
        """Driver-side pre-check used before running the write pipeline.

        DataFrame.write_lance calls this before write_sink(). If the Lance
        transaction history already has this idempotence key, the logical commit
        has already landed. In that case, this retry does not run the pipeline,
        so there are no current-run write_results. DataFrame.write_lance still
        calls finalize([]), which lets the sink mark pending checkpoint ids from
        the previous attempt committed.
        """
        if not self._checkpoint_enabled:
            return False
        if self._checkpoint is None:
            raise RuntimeError("checking a Lance checkpoint commit requires the driver-side CheckpointStore")
        self._ensure_started()
        dataset = self._open_latest_target()
        return self._idempotence_key_exists(dataset)

    def _finalize_uncheckpointed(self, write_results: list[WriteResult[list[FragmentMetadata]]]) -> MicroPartition:
        """Commits the fragments to the Lance dataset. Returns a DataFrame with the stats of the dataset."""
        if self._use_mem_wal:
            return self._finalize_mem_wal(write_results)
        return self._finalize_cow(write_results)

    def _finalize_cow(self, write_results: list[WriteResult[list[FragmentMetadata]]]) -> MicroPartition:
        fragments = list(chain.from_iterable(write_result.result for write_result in write_results))

        if self._is_insert_overwrite:
            return self._finalize_insert_overwrite(fragments)

        assert self._effective_pyarrow_schema is not None, "LanceDataSink.start() must run before finalize"
        operation: lance.LanceOperation.BaseOperation
        if self._mode == "create" or self._mode == "overwrite":
            operation = lance.LanceOperation.Overwrite(self._effective_pyarrow_schema, fragments)
        elif self._mode == "append":
            operation = lance.LanceOperation.Append(fragments)

        assert self._table_uri is not None, "LanceDataSink.start() must run before finalize"
        target: str | lance.LanceDataset = self._table_uri
        if self._target is not None:
            self._target.validate_for_commit()
            assert self._driver_dataset is not None
            target = self._driver_dataset
        elif self._table_id is not None:
            DatasetOpenContext(
                uri=self._table_uri,
                version=0,
                namespace_impl=self._namespace_impl,
                namespace_properties=self._namespace_properties,
                table_id=self._table_id,
                managed_versioning=self._managed_versioning,
            ).validate_namespace_binding()
        dataset = lance.LanceDataset.commit(
            target,
            operation,
            read_version=self._version,
            storage_options=self._storage_options,
            **self._namespace_commit_kwargs,
        )
        return _dataset_stats(dataset)

    def _finalize_insert_overwrite(self, fragments: list[FragmentMetadata]) -> MicroPartition:
        """Delete the predicate's rows and add this batch's fragments in one commit."""
        from daft_lance.lance_insert_overwrite import apply_insert_overwrite

        assert self._overwrite_where is not None
        assert self._target is not None, "insert_overwrite requires an existing dataset"

        dataset = apply_insert_overwrite(
            open_context=self._target,
            driver_dataset=self._driver_dataset,
            predicate=self._overwrite_where,
            new_fragments=fragments,
        )
        if dataset is None:
            logger.info(
                "insert_overwrite matched no rows and wrote no data for predicate %r; no version created",
                self._overwrite_where,
            )
            dataset = self._open_latest_target()
        return _dataset_stats(dataset)

    def _finalize_mem_wal(self, write_results: list[WriteResult[list[FragmentMetadata]]]) -> MicroPartition:
        dataset = self._open_latest_target()

        if self._compact_after_write:
            logger.info(
                "MemWAL write complete (%d rows, %d bytes). Running compaction.",
                self._mem_wal_total_rows,
                self._mem_wal_total_bytes,
            )
            from daft_lance.lance_compaction import compact_files_internal

            # Mem-WAL rejects namespace addressing up front (issue #54), so this
            # is always a uri-only table and the context carries no triple.
            compact_files_internal(
                dataset,
                DatasetOpenContext.from_dataset(
                    dataset,
                    str(self._dataset_uri_arg),
                    storage_options=self._storage_options,
                    branch=self._branch,
                ),
            )
            dataset = self._open_latest_target()

        return _dataset_stats(dataset)

    def _finalize_checkpointed(self, write_results: list[WriteResult[list[FragmentMetadata]]]) -> MicroPartition:
        """Finalize a checkpointed append using write_results from the store.

        The current run's write_results are not the source of truth. A retry may
        skip inputs that were already checkpointed, so pending fragments must be
        recovered from the checkpoint store.
        """
        assert self._checkpoint is not None
        self._ensure_started()

        dataset = self._open_latest_target()
        pending_ids = self._pending_checkpoint_ids()
        checkpointed_write_results = self._checkpointed_write_results()

        # Check the Lance history again at finalize time. The pre-check in
        # DataFrame.write_lance runs before the pipeline starts, so it can miss:
        # 1. A concurrent retry that commits the same idempotence key while this
        #    retry is still running.
        # 2. A previous attempt that passed the pre-check, committed to Lance,
        #    and then crashed before mark_committed().
        if self._idempotence_key_exists(dataset):
            if pending_ids:
                self._checkpoint.store.mark_committed(pending_ids)
            return self._dataset_stats_result(dataset)

        if not checkpointed_write_results:
            if write_results:
                raise RuntimeError(
                    "write_lance checkpoint did not stage any Lance write_results. "
                    "Read the source with daft.CheckpointConfig using the same CheckpointStore."
                )
            return self._dataset_stats_result(dataset)

        fragments = list(chain.from_iterable(write_result.result for write_result in checkpointed_write_results))
        # It is possible to recover WriteResult objects whose result lists contain no
        # Lance fragments. For example, an input can reach the sink after all
        # rows were filtered out, so Daft still has a completed checkpoint
        # boundary but Lance did not create any physical fragment files.
        #
        # In that case there is no data change to append. We avoid creating a
        # no-op Lance transaction because it would add a new table version only
        # to record that nothing was appended. The useful recovery action is to
        # mark the sealed checkpoint ids committed so these inputs are not
        # returned as pending work again.
        if not fragments:
            if pending_ids:
                self._checkpoint.store.mark_committed(pending_ids)
            return self._dataset_stats_result(dataset)

        operation = lance.LanceOperation.Append(fragments)
        transaction = lance.Transaction(
            self._dataset_version(dataset),
            operation,
            transaction_properties={DAFT_IDEMPOTENCE_KEY: self._checkpoint.idempotence_key},
        )
        assert self._table_uri is not None, "LanceDataSink.start() must run before finalize"
        assert self._target is not None
        self._target.validate_namespace_binding()
        committed_dataset = lance.LanceDataset.commit(
            dataset,
            transaction,
            storage_options=self._storage_options,
            **self._namespace_commit_kwargs,
        )

        if pending_ids:
            self._checkpoint.store.mark_committed(pending_ids)
        return self._dataset_stats_result(committed_dataset)

    def finalize(self, write_results: list[WriteResult[list[FragmentMetadata]]]) -> MicroPartition:
        """Commits the fragments to the Lance dataset. Returns a DataFrame with the stats of the dataset."""
        if self._checkpoint_enabled:
            if self._checkpoint is None:
                raise RuntimeError("checkpointed Lance finalization requires the driver-side CheckpointStore")
            return self._finalize_checkpointed(write_results)
        return self._finalize_uncheckpointed(write_results)


class _LanceFragmentBuffer:
    """Accumulates pyarrow tables until a row-count or byte-size threshold is hit."""

    def __init__(self, max_rows: int, max_bytes: int) -> None:
        self._max_rows = max_rows
        self._max_bytes = max_bytes
        self._batches: list[pa.RecordBatch] = []
        self._rows = 0
        self._bytes = 0
        self._schema: pa.Schema | None = None

    def add(self, table: pa.Table) -> bool:
        """Add a table to the buffer, returning True if the buffer has reached its row or byte threshold."""
        if self._schema is None:
            self._schema = table.schema
        for b in table.to_batches():
            self._batches.append(b)
        self._rows += table.num_rows
        self._bytes += table.nbytes
        return self._rows >= self._max_rows or self._bytes >= self._max_bytes

    def has_rows(self) -> bool:
        return self._rows > 0

    def drain(self) -> pa.Table:
        """Build the accumulated table and reset internal state."""
        assert self._schema is not None
        table = pa.Table.from_batches(self._batches, schema=self._schema)
        self._batches = []
        self._rows = 0
        self._bytes = 0
        return table
