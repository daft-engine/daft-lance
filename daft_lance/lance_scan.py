from __future__ import annotations

import logging
import warnings
from collections.abc import Iterator
from typing import Any, cast

import lance

from daft.context import get_context
from daft.daft import CountMode, PyExpr, PyPartitionField, PyPushdowns, PyRecordBatch, ScanTask
from daft.dependencies import pa
from daft.expressions import Expression
from daft.expressions.visitor import _ColumnVisitor
from daft.io.pushdowns import SupportsPushdownFilters
from daft.io.scan import ScanOperator
from daft.logical.schema import Schema
from daft.recordbatch import RecordBatch

from ._metadata import convert_lance_schema
from .namespace import open_dataset_from_open_kwargs
from .point_lookup import detect_point_lookup_columns
from .utils import combine_filters_to_arrow

logger = logging.getLogger(__name__)


# TODO support fts and fast_search
def _lance_table_factory_function(
    ds_uri: str,
    open_kwargs: dict[Any, Any] | None = None,
    fragment_ids: list[int] | None = None,
    required_columns: list[str] | None = None,
    filter: pa.compute.Expression | None = None,
    limit: int | None = None,
    include_fragment_id: bool | None = False,
    nearest: dict[str, Any] | None = None,
) -> Iterator[PyRecordBatch]:
    if fragment_ids is not None and nearest is not None:
        raise ValueError(
            "fragment_ids and nearest options are mutually exclusive. "
            "Per-fragment scans do not support vector search as it would break global top-K semantics. "
            "Use nearest with fragment_ids=None for index-driven global vector search."
        )

    ds = open_dataset_from_open_kwargs(ds_uri, open_kwargs)

    def _iter_batches() -> Iterator[PyRecordBatch]:
        # Iterate fragments individually; append a fragment_id column only when requested
        # Handle limit correctly by tracking how many rows we've yielded so far
        rows_yielded = 0
        for fragment in fragments:
            # If we've already yielded enough rows, stop processing
            if limit is not None and rows_yielded >= limit:
                break

            # Exclude synthetic fragment_id from required columns passed to Lance
            cols = [c for c in (required_columns or []) if c != "fragment_id"]

            # Calculate how many rows we can still yield
            fragment_limit = None
            if limit is not None:
                fragment_limit = limit - rows_yielded

            scanner = ds.scanner(
                fragments=[fragment],
                columns=cols or None,
                filter=filter,
                limit=fragment_limit,
                blob_handling="blobs_descriptions",
            )

            for rb in scanner.to_batches():
                # If we have a limit, we may need to truncate this batch
                if limit is not None:
                    remaining_rows = limit - rows_yielded
                    if remaining_rows <= 0:
                        break
                    if len(rb) > remaining_rows:
                        # Truncate the batch to respect the limit
                        rb = rb.slice(0, remaining_rows)

                if include_fragment_id:
                    frag_id_array = pa.array([fragment.fragment_id] * len(rb), type=pa.int64())
                    new_rb = pa.RecordBatch.from_arrays(
                        rb.columns + [frag_id_array], names=rb.schema.names + ["fragment_id"]
                    )
                    yield RecordBatch.from_arrow_record_batches([new_rb], new_rb.schema)._recordbatch
                else:
                    yield RecordBatch.from_arrow_record_batches([rb], rb.schema)._recordbatch
                rows_yielded += len(rb)

    append_fragment_id = nearest is not None and include_fragment_id
    keep_row_address = required_columns is not None and "_rowaddr" in required_columns
    if append_fragment_id and required_columns is not None:
        required_columns = [c for c in required_columns if c != "fragment_id"]

    # If fragment_ids is None, let Lance choose fragments via index; omit the fragments parameter.
    if fragment_ids is None:
        if nearest is not None:
            # With no Daft projection, expose the full nearest scan schema.
            if required_columns is None:
                required_columns = ds.schema.names
                if "_distance" not in required_columns:
                    required_columns.append("_distance")
            elif not required_columns:
                # Daft needs a column to preserve row counts for literal-only projections.
                required_columns = ["_distance"]

        scanner = ds.scanner(
            columns=required_columns,
            filter=filter,
            limit=limit,
            nearest=nearest,
            with_row_address=True if append_fragment_id else None,
            blob_handling="blobs_descriptions",
            disable_scoring_autoprojection=True if nearest is not None else None,
        )

        def _batches() -> Iterator[PyRecordBatch]:
            for rb in scanner.to_batches():
                if append_fragment_id:
                    # Lance stores the fragment ID in the high 32 bits of the physical row address.
                    row_address = cast(pa.UInt64Array, rb.column("_rowaddr"))
                    fragment_id = pa.compute.shift_right(row_address, pa.scalar(32, type=pa.uint64()))
                    if not keep_row_address:
                        rb = rb.drop_columns(["_rowaddr"])
                    rb = rb.append_column("fragment_id", fragment_id.cast(pa.int64()))
                yield RecordBatch.from_arrow_record_batches([rb], rb.schema)._recordbatch

        return _batches()
    else:
        fragments_raw = [ds.get_fragment(id) for id in (fragment_ids or [])]
        fragments = [f for f in fragments_raw if f is not None]
        if not fragments:
            raise RuntimeError(f"Unable to find lance fragments {fragment_ids}")
        return _iter_batches()


def _lance_count_result_function(
    ds_uri: str,
    open_kwargs: dict[Any, Any] | None,
    required_column: str,
    filter: pa.compute.Expression | None = None,
) -> Iterator[PyRecordBatch]:
    """Use Lance's API to count rows and return a record batch with the count result."""
    ds = open_dataset_from_open_kwargs(ds_uri, open_kwargs)
    logger.debug("Using metadata for counting all rows")
    count = ds.count_rows(filter=filter)

    arrow_schema = pa.schema([pa.field(required_column, pa.uint64())])
    arrow_array = pa.array([count], type=pa.uint64())
    arrow_batch = pa.RecordBatch.from_arrays([arrow_array], [required_column])
    result_batch = RecordBatch.from_arrow_record_batches([arrow_batch], arrow_schema)
    yield result_batch._recordbatch


def _lancedb_table_factory_function(*args: Any, **kwargs: Any) -> Iterator[PyRecordBatch]:
    warnings.warn(
        "_lancedb_table_factory_function is deprecated and will be removed in a future release. "
        "Use _lance_table_factory_function instead.",
        DeprecationWarning,
        stacklevel=2,
    )
    return _lance_table_factory_function(*args, **kwargs)


def _lancedb_count_result_function(*args: Any, **kwargs: Any) -> Iterator[PyRecordBatch]:
    warnings.warn(
        "_lancedb_count_result_function is deprecated and will be removed in a future release. "
        "Use _lance_count_result_function instead.",
        DeprecationWarning,
        stacklevel=2,
    )
    return _lance_count_result_function(*args, **kwargs)


class LanceScanOperator(ScanOperator, SupportsPushdownFilters):
    def __init__(
        self,
        ds: lance.LanceDataset,
        fragment_group_size: int | None = None,
        include_fragment_id: bool | None = False,
        open_kwargs: dict[str, Any] | None = None,
        default_scan_options: dict[str, Any] | None = None,
    ):
        self._ds = ds
        self._open_kwargs = dict(open_kwargs or {})
        self._default_scan_options = default_scan_options
        self._pushed_filters: list[PyExpr] | None = None
        self._remaining_filters: list[PyExpr] | None = None
        self._fragment_group_size = fragment_group_size
        self._include_fragment_id = include_fragment_id
        self._nearest = self._nearest_default_option()
        self._post_scan_columns: set[str] = set()
        self._enable_strict_filter_pushdown = get_context().daft_planning_config.enable_strict_filter_pushdown
        base = self._ds.schema
        if self._nearest is not None:
            self._post_scan_columns.add("_distance")
            if "_distance" not in base.names:
                base = base.append(pa.field("_distance", pa.float32()))
        if self._include_fragment_id:
            if self._nearest is not None:
                self._post_scan_columns.add("fragment_id")
            metadata: dict[bytes | str, bytes | str] | None = (
                {k: v for k, v in base.metadata.items()} if base.metadata else None
            )
            base = pa.schema([*base, pa.field("fragment_id", pa.int64())], metadata=metadata)
        self._schema = convert_lance_schema(base)

    def name(self) -> str:
        return "LanceScanOperator"

    def display_name(self) -> str:
        return f"LanceScanOperator({self._ds.uri})"

    def schema(self) -> Schema:
        return self._schema

    def partitioning_keys(self) -> list[PyPartitionField]:
        return []

    def can_absorb_filter(self) -> bool:
        return isinstance(self, SupportsPushdownFilters)

    def can_absorb_limit(self) -> bool:
        return False

    def can_absorb_select(self) -> bool:
        return True

    def supports_count_pushdown(self) -> bool:
        """Returns whether this scan operator supports count pushdown."""
        return self._nearest is None

    def supported_count_modes(self) -> list[CountMode]:
        """Returns the count modes supported by this scan operator."""
        return [CountMode.All]

    def as_pushdown_filter(self) -> SupportsPushdownFilters | None:
        return self

    def multiline_display(self) -> list[str]:
        return [
            self.display_name(),
            f"Schema = {self.schema()}",
        ]

    def push_filters(self, filters: list[PyExpr]) -> tuple[list[PyExpr], list[PyExpr]]:
        pushed = []
        remaining = []

        for expr in filters:
            try:
                expression = Expression._from_pyexpr(expr)
                # Daft applies predicates on generated columns after the nearest scan.
                if self._post_scan_columns and not self._post_scan_columns.isdisjoint(
                    _ColumnVisitor().visit(expression)
                ):
                    remaining.append(expr)
                    continue
                expression.to_arrow_expr()
                pushed.append(expr)
            except NotImplementedError:
                remaining.append(expr)

        if pushed:
            self._pushed_filters = pushed
        else:
            self._pushed_filters = None

        self._remaining_filters = remaining if remaining else None

        return pushed, remaining

    def to_scan_tasks(self, pushdowns: PyPushdowns) -> Iterator[ScanTask]:
        required_columns: list[str] | None
        if pushdowns.columns is None:
            required_columns = None
        else:
            filter_required_column_names = pushdowns.filter_required_column_names()
            required_columns = list(
                set(
                    pushdowns.columns
                    if filter_required_column_names is None
                    else pushdowns.columns + filter_required_column_names
                )
            )
            if self._include_fragment_id:
                required_columns.append("fragment_id")

        nearest_option = self._nearest

        # Check if there is a count aggregation pushdown
        if (
            nearest_option is None
            and pushdowns.aggregation is not None
            and pushdowns.aggregation_count_mode() is not None
            and pushdowns.aggregation_required_column_names()
            and pushdowns.limit is None
        ):
            if pushdowns.aggregation_count_mode() not in self.supported_count_modes():
                logger.warning(
                    "Count mode %s is not supported for pushdown, falling back to original logic",
                    pushdowns.aggregation_count_mode(),
                )
                yield from self._create_regular_scan_tasks(pushdowns, required_columns, nearest_option)
            else:
                yield from self._create_count_rows_scan_task(pushdowns)
        # Check if there is a limit pushdown and no filters and no nearest search
        elif (
            pushdowns.limit is not None
            and self._pushed_filters is None
            and pushdowns.filters is None
            and nearest_option is None
        ):
            yield from self._create_scan_tasks_with_limit_and_no_filters(pushdowns, required_columns)
        else:
            yield from self._create_regular_scan_tasks(pushdowns, required_columns, nearest_option)

    def _create_count_rows_scan_task(self, pushdowns: PyPushdowns) -> Iterator[ScanTask]:
        """Create scan task for counting rows."""
        fields = pushdowns.aggregation_required_column_names()
        new_schema = Schema.from_pyarrow_schema(pa.schema([pa.field(fields[0], pa.uint64())]))
        yield ScanTask.python_factory_func_scan_task(
            module=_lancedb_count_result_function.__module__,
            func_name=_lancedb_count_result_function.__name__,
            func_args=(self._ds.uri, self._open_kwargs, fields[0], self._combine_filters_to_arrow()),
            schema=new_schema._schema,
            num_rows=1,
            size_bytes=None,
            pushdowns=pushdowns,
            stats=None,
            source_name=self.display_name(),
        )

    def _create_scan_tasks_with_limit_and_no_filters(
        self, pushdowns: PyPushdowns, required_columns: list[str] | None
    ) -> Iterator[ScanTask]:
        """Create scan tasks optimized for limit pushdown with no filters."""
        assert self._pushed_filters is None, "Expected no filters when creating scan tasks with limit and no filters"
        assert pushdowns.limit is not None, "Expected a limit when creating scan tasks with limit and no filters"

        fragments = self._ds.get_fragments()
        remaining_limit = pushdowns.limit

        for fragment in fragments:
            if remaining_limit <= 0:
                # No more rows needed, stop creating scan tasks
                break

            # Calculate effective rows using fragment.count_rows()
            # This is not expensive because count_rows simply checks physical_rows - num_deletions when there are no filters
            # https://github.com/lancedb/lance/blob/v0.34.0/rust/lance/src/dataset/fragment.rs#L1049-L1055
            effective_rows = fragment.count_rows()

            if effective_rows > 0:
                # Determine how many rows this fragment should contribute
                rows_to_scan = min(remaining_limit, effective_rows)
                remaining_limit -= rows_to_scan

                task_schema = self._schema
                yield ScanTask.python_factory_func_scan_task(
                    module=_lance_table_factory_function.__module__,
                    func_name=_lance_table_factory_function.__name__,
                    func_args=(
                        self._ds.uri,
                        self._open_kwargs,
                        [fragment.fragment_id],
                        required_columns,
                        None,
                        rows_to_scan,
                        self._include_fragment_id,
                        None,
                    ),
                    schema=task_schema._schema,
                    num_rows=rows_to_scan,
                    size_bytes=self._estimate_size_bytes(fragment),
                    pushdowns=pushdowns,
                    stats=None,
                    source_name=self.display_name(),
                )

    def _create_regular_scan_tasks(
        self, pushdowns: PyPushdowns, required_columns: list[str] | None, nearest_option: dict[str, Any] | None = None
    ) -> Iterator[ScanTask]:
        """Create regular scan tasks without count pushdown."""
        fragments = self._ds.get_fragments()
        pushed_expr = self._combine_filters_to_arrow()

        def _python_factory_func_scan_task(
            fragment_ids: list[int] | None = None,
            *,
            num_rows: int | None = None,
            size_bytes: int | None = None,
        ) -> ScanTask:
            return ScanTask.python_factory_func_scan_task(
                module=_lance_table_factory_function.__module__,
                func_name=_lance_table_factory_function.__name__,
                func_args=(
                    self._ds.uri,
                    self._open_kwargs,
                    fragment_ids,
                    required_columns,
                    pushed_expr,
                    self._compute_limit_pushdown_with_filter(pushdowns),
                    self._include_fragment_id,
                    nearest_option,
                ),
                schema=self.schema()._schema,
                num_rows=num_rows,
                size_bytes=size_bytes,
                pushdowns=pushdowns,
                stats=None,
                source_name=self.display_name(),
            )

        # Use index-driven scan for point lookups with BTREE indices or nearest search.
        if self._should_use_index_for_point_lookup() or nearest_option is not None:
            yield _python_factory_func_scan_task(fragment_ids=None, num_rows=None, size_bytes=None)
            return

        if self._fragment_group_size is None or self._fragment_group_size <= 1:
            # default behavior: one fragment per task
            for fragment in fragments:
                num_rows = fragment.count_rows(pushed_expr)
                if num_rows == 0:
                    continue

                yield _python_factory_func_scan_task(
                    [fragment.fragment_id],
                    num_rows=num_rows,
                    size_bytes=self._estimate_size_bytes(fragment),
                )
        else:
            # Group fragments
            fragment_groups = []
            current_group = []

            group_num_rows = 0
            group_size_bytes = 0
            for fragment in fragments:
                num_rows = fragment.count_rows(pushed_expr)
                if num_rows == 0:
                    continue

                current_group.append(fragment)
                group_num_rows += num_rows
                group_size_bytes += self._estimate_size_bytes(fragment)
                if len(current_group) >= self._fragment_group_size:
                    fragment_groups.append((current_group, group_num_rows, group_size_bytes))
                    current_group = []
                    group_num_rows = 0
                    group_size_bytes = 0

            # Add the last group if it has any fragments
            if current_group:
                fragment_groups.append((current_group, group_num_rows, group_size_bytes))

            # Create scan tasks for each fragment group
            for fragment_group, num_rows, size_bytes in fragment_groups:
                fragment_ids = [fragment.fragment_id for fragment in fragment_group]
                yield _python_factory_func_scan_task(fragment_ids, num_rows=num_rows, size_bytes=size_bytes)

    def _combine_filters_to_arrow(self) -> pa.compute.Expression | None:
        return combine_filters_to_arrow(self._pushed_filters)

    def _compute_limit_pushdown_with_filter(self, pushdowns: PyPushdowns) -> int | None:
        """Decide whether to push down `limit` when filters are present."""
        if not self._enable_strict_filter_pushdown and pushdowns.filters is not None:
            return None

        if self._enable_strict_filter_pushdown and self._remaining_filters is not None:
            return None

        return pushdowns.limit

    def _should_use_index_for_point_lookup(self) -> bool:
        """Use index-driven scan only when all point-lookup columns have BTREE or ZONEMAP.

        Otherwise fall back to fragment enumeration. Passing fragment_ids=None signals
        index-driven scan; factory omits fragments so Lance selects them using indices.
        """
        if not self._pushed_filters:
            return False

        try:
            point_columns = detect_point_lookup_columns(
                [Expression._from_pyexpr(expr) for expr in self._pushed_filters]
            )
        except (ValueError, TypeError, AttributeError) as e:
            logger.warning("Failed to analyze filters for point lookup: %s", e, exc_info=True)
            return False

        if not point_columns:
            return False

        point_column_set = set(point_columns)

        try:
            indices = self._ds.describe_indices()
        except Exception:
            logger.warning("Unable to fetch Lance indices for dataset %s", self._ds.uri, exc_info=True)
            return False

        if not indices:
            return False

        # Decision: point-lookup uses index only if each column in the predicate has a BTREE or ZONEMAP index.
        # Rationale: avoid partial/non-exact indices (e.g., bitmap/bloom) and Lance lacks composite-prefix semantics.
        scalar_indexed_columns: set[str] = set()
        for index in indices:
            idx_type = str(index.index_type or "").upper()
            if idx_type not in ("BTREE", "ZONEMAP"):
                continue
            for field in index.field_names or ():
                scalar_indexed_columns.add(field)
        # Use index-driven scan only if every point-lookup column has a BTREE or ZONEMAP index.
        if point_column_set and point_column_set.issubset(scalar_indexed_columns):
            return True
        return False

    def _nearest_default_option(self) -> dict[str, Any] | None:
        """Return the default nearest option configured on the Lance dataset, if any.

        Daft keeps the original options explicitly because unsupported planning
        keys such as ``nearest`` are stripped before calling ``lance.dataset``.
        """
        default_opts = self._default_scan_options
        if not isinstance(default_opts, dict):
            # Preserve direct ``LanceDBScanOperator(ds)`` compatibility. This
            # is Lance's own stored constructor option, not Daft metadata
            # attached to the third-party object.
            default_opts = getattr(self._ds, "_default_scan_options", None)
        if not isinstance(default_opts, dict):
            return None

        nearest = default_opts.get("nearest")
        if nearest is None:
            return None
        if not isinstance(nearest, dict):
            logger.warning(
                "Ignoring default_scan_options['nearest'] for dataset %s: expected dict, got %s",
                getattr(self._ds, "uri", "<unknown>"),
                type(nearest).__name__,
            )
            return None
        return nearest

    @staticmethod
    def _estimate_size_bytes(fragment: lance.LanceFragment) -> int:
        if fragment.metadata is None or fragment.metadata.files is None:
            return 0

        return sum(file.file_size_bytes for file in fragment.metadata.files if file.file_size_bytes is not None)


class LanceDBScanOperator(LanceScanOperator):
    def __init__(
        self,
        ds: lance.LanceDataset,
        fragment_group_size: int | None = None,
        include_fragment_id: bool | None = False,
    ):
        warnings.warn(
            "LanceDBScanOperator is deprecated and will be removed in a future release. Use LanceScanOperator instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        super().__init__(
            ds,
            fragment_group_size=fragment_group_size,
            include_fragment_id=include_fragment_id,
        )

    def name(self) -> str:
        return "LanceDBScanOperator"

    def display_name(self) -> str:
        return f"LanceDBScanOperator({self._ds.uri})"
