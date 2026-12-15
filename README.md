# daft-lance

Lance integration for [Daft](https://github.com/Eventual-Inc/Daft).

## Install

```
# Install just the daft-lance extension
pip install daft-lance

# Install daft with the daft-lance extension
pip install 'daft[lance]'
```

## Usage

### Vector Search

`read_lance` exposes Lance's `_distance` column as Float32 when `nearest` is
set. Use `nearest.distance_range` to restrict the search before its Top-K
cutoff, and sort explicitly when the output needs to be ordered.

```python
from daft import col
from daft_lance import read_lance

df = read_lance(
    "data.lance",
    default_scan_options={
        "nearest": {
            "column": "embedding",
            "q": [0.0, 1.0],
            "k": 10,
            "metric": "l2",
            "distance_range": (None, 0.5),
        },
        "filter": "category = 'news'",
        "prefilter": True,
    },
)
result = df.select("id", "_distance").sort("_distance")
closer_matches = result.where(col("_distance") < 0.25)
```

With `prefilter=True`, Lance searches only rows where `category = 'news'`
and returns up to 10 matches with distances strictly below `0.5`. Daft then
filters those matches to distances below `0.25` for `closer_matches`.
Putting the scalar filter in `default_scan_options` avoids a
[Daft pushdown limitation](https://github.com/Eventual-Inc/Daft/issues/7753)
when a single `where` combines scalar and `_distance` predicates with AND.

For `distance_range`, the lower bound is
inclusive, the upper bound is exclusive, and `None` leaves a side unbounded.
For an inclusive cutoff of `0.5`, pass the next representable Float32 as the
upper bound, for example `np.nextafter(np.float32(0.5), np.float32(np.inf)).item()`.

Smaller distances rank first. L2 reports squared Euclidean distance, cosine
reports one minus cosine similarity, dot reports one minus the dot product, and
Hamming counts differing bits. Thresholds use the chosen metric's units.

### Compaction

```python
from daft_lance import compact_files

compact_files("s3://bucket/my_dataset")
```

### Scalar Indexing

Every supported index type is built distributed: Daft workers build
independent index segments and the coordinator commits them atomically with
complete metadata. Supported types: `BITMAP`, `BTREE`, `INVERTED`, `FTS`,
`ZONEMAP`, `NGRAM`, `LABEL_LIST`, `BLOOMFILTER`.

```python
from daft_lance import create_scalar_index

create_scalar_index("s3://bucket/my_dataset", column="name", index_type="INVERTED")
create_scalar_index("s3://bucket/my_dataset", column="ts", index_type="ZONEMAP")
```

Types without a distributed path (e.g. `RTREE`) raise `ValueError` — call
pylance directly (`lance.dataset(uri).create_scalar_index(...)`) for
single-node indexing.

`replace=True` (the default) atomically swaps an existing index of the same
name: the segment commit retires the old overlapped segments in the same
transaction as the new ones (the index type may change on a full rebuild;
the column may not — drop the index with `drop_index` or use a different
name for that). `replace=False` rejects an existing name.

Scalar and vector index builds partition the selected fragments by ascending
fragment ID (dataset order) into `ceil(fragment_count / fragment_group_size)` non-empty segments
(`fragment_group_size` defaults to 10). Within this fixed segment count,
contiguous groups minimize the largest group's row count; the parameter is
not a hard limit on fragments per group. If the initial partition has fewer
segments, the heaviest splittable segment is repeatedly split near half its
rows to avoid leaving a tail of single-fragment segments. To align boundaries
across multiple indexes, build from the same dataset state with the same
selected fragments and grouping parameters. Too many segments can increase
index loading and query overhead, so avoid setting `fragment_group_size`
too small.
This preserves opportunities to compact adjacent small fragments within a
segment, although compaction still cannot cross different index-coverage
boundaries. Partial scalar builds may leave gaps between selected fragments.
Existing indexes with interleaved coverage need a full rebuild with
`replace=True` to adopt the new layout.

#### Partial Builds and Incremental Backfill

Pass `fragment_ids` to index only a subset of fragments today and backfill
the rest later. Fragments already covered by the existing same-name index
are skipped, and committed segments for other fragments are preserved
untouched:

```python
# Index the first two fragments now.
create_scalar_index("s3://bucket/my_dataset", column="name", index_type="INVERTED", fragment_ids=[0, 1])

# After appending data, backfill only the new fragments.
create_scalar_index("s3://bucket/my_dataset", column="name", index_type="INVERTED", fragment_ids=[2, 3])
```

Unknown fragment IDs and an empty list raise `ValueError`; duplicate IDs are
ignored. Indexing an empty dataset raises `ValueError` (no silent no-op), and
generated index names follow pylance's convention (`<column>_idx`); before
committing, the driver validates that the built segments cover every
scheduled fragment exactly once and reference no fragments that a concurrent
compaction removed. A same-name index keeps its column and, on backfill, its
index type — mismatches are rejected by Lance's build/commit APIs. Backfill appends and never replaces existing segments, so
`replace=False` does not apply to it; a fully covered request is a no-op
that leaves the dataset version unchanged (rebuild with `replace=True` and
no `fragment_ids` instead).


> **Breaking change (from 0.5.0):** the `segmented` parameter was removed —
> the distributed segment-index workflow is now the only code path, and
> the single-node fallbacks are gone. `replace` now defaults to `True` (matching
> pylance). Indexes created by older versions of
> `create_scalar_index` on `INVERTED` columns may carry empty index metadata
> (see #69); rebuilding them with `replace=True` records full metadata.

#### Index Maintenance

Appended data is not indexed automatically — queries stay correct (uncovered
fragments fall back to scans) but slow down as the unindexed share grows.
`optimize_indices` restores index health on the dataset's latest version:
it indexes newly appended fragments, merges small segments, and heals stale
fragment IDs left inside mixed segments by deletes as part of a commit that
indexes or merges new data. It commits no new version when there is no new
data to index and no segments to merge.

```python
from daft_lance import optimize_indices

updated = optimize_indices("s3://bucket/my_dataset")
updated = optimize_indices("s3://bucket/my_dataset", indices=["name_idx"], num_indices_to_merge=4)
```

`optimize_indices` delegates to pylance's
`DatasetOptimizer.optimize_indices`, runs in the coordinator process, and
returns the updated dataset; for a distributed rebuild use
`create_scalar_index(..., replace=True)`. Unknown or empty `indices` raise
`ValueError`.


### Vector Indexing

Vector indexes (`IVF_FLAT`, `IVF_PQ`, `IVF_SQ`, `IVF_HNSW_FLAT`,
`IVF_HNSW_PQ`, `IVF_HNSW_SQ`, `IVF_RQ`) are built distributed in three phases: the
driver trains the global model once — IVF centroids (and the PQ codebook for
PQ variants) via pylance's `IndicesBuilder` — then Daft workers each build one
uncommitted index segment for their fragment batch with the shared model, and
the coordinator commits all segments atomically. Segments built against the
same shared model commit as one logical index. IVF_RQ also generates one shared
RaBitQ rotation model on the coordinator and uses it in every segment.

```python
from daft_lance import create_vector_index

create_vector_index("s3://bucket/my_dataset", column="vector", index_type="IVF_PQ", num_partitions=16)
create_vector_index("s3://bucket/my_dataset", column="embedding", index_type="IVF_FLAT", metric="cosine")
create_vector_index("s3://bucket/my_dataset", column="vector", index_type="IVF_RQ", num_partitions=16)
```

`replace` defaults to `False`, matching pylance's `create_index` — which,
unlike its scalar counterpart `create_scalar_index` (default `True` above),
defaults `replace` to `False`. An existing index name is refused unless
`replace=True`, which rebuilds atomically (one manifest transaction retires
the old segments and lands the new ones).

`create_vector_index` always builds every fragment in the opened dataset version.
Use `optimize_indices` after appending data: Lance reuses the existing index model,
indexes uncovered fragments, and merges existing segments according to
`num_indices_to_merge`. Setting that option to `0` builds a new segment without
merging old segments. Full rebuilds remain distributed and use `replace=True`.
With `replace=False`, a concurrent same-name index creation is rejected; ordinary
data appends do not prevent the planned index commit.
If another task indexes appended fragments outside the rebuild's planned
snapshot, full replacement fails and must be retried to include those fragments.
This prevents old model segments from surviving a full rebuild.

**Breaking change — vector index migration:** `create_vector_index` no longer
accepts `fragment_ids`, `ivf_centroids`, or `pq_codebook`, partial builds, or
backfill/no-op requests. For an initial build, remove `fragment_ids` to create
coverage for the full dataset. Once the index exists, replace calls that used `create_vector_index(..., fragment_ids=[...])`
to cover appended data with:

```python
from daft_lance import optimize_indices

optimize_indices("s3://bucket/my_dataset", indices=["vector_idx"], num_indices_to_merge=0)
```

Maintenance discovers uncovered fragments automatically; it needs neither a
fragment list nor caller-supplied models. To retrain or replace the index, use
`create_vector_index(..., replace=True)`. Scalar `fragment_ids` and backfill
semantics are unchanged.

HNSW builds accept `m`, `max_level`, and `ef_construction`. Each worker generates
its own segment UUID, so `index_uuid` cannot be supplied.
The coordinator always trains the shared IVF centroids and, for PQ types,
the shared codebook; user-supplied models and `ivf_centroids_file` are not supported.
PQ builds retain `num_bits` (default 8; 4 and 8 are supported by Lance). The same
bit width is used for shared codebook training and every segment build.
For IVF_RQ, `num_bits` defaults to 1 bit per vector dimension. The vector dimension
must be divisible by 8; Lance validates supported configurations. The shared
rotation model lets independently built RQ segments use consistent encoding and
be merged by `optimize_indices`. `rabitq_model` is managed internally and cannot
be supplied by callers. Omitting `num_bits` preserves the existing 8-bit PQ default.
RQ is lossy: query recall depends on bit width and data. Use Lance nearest-query
`refine_factor` to fetch more candidates and rerank them using original vectors.

Training `sample_rate` is a multiplier, not a percentage: for example,
4 IVF partitions and `sample_rate=32` require 128 rows; 8-bit PQ requires
`256 * sample_rate` rows. The requested value is passed unchanged to Lance.
Automatic sample reduction has been removed. If training reports insufficient
data, lower the training parameters or provide more data. Calls that previously
provided pre-trained models should omit them and let the build train its models.

The SQ variants (`IVF_SQ`, `IVF_HNSW_SQ`) support multi-segment builds.
Each segment uses its own SQ quantization metadata
for queries. Independently built segments may have different quantization
metadata even when they share IVF centroids; Lance rejects attempts to merge
incompatible segments through `optimize_indices` with "vector index segments
do not share quantizer metadata". Use `fragment_group_size` large enough to
cover all fragments when a single segment is preferred. To consolidate
an existing index, rebuild with that grouping and `replace=True`. Use
`optimize_indices(..., num_indices_to_merge=0)` to add coverage without merging
incompatible old SQ segments.

Training runs in the coordinator process. Its memory footprint grows with
`num_partitions * sample_rate * dimension` for IVF and
`2**num_bits * sample_rate * dimension` for PQ.

### Dropping Indexes

`drop_index` removes one index by name and works for scalar and vector
indexes alike. Dropping is a single driver-side atomic commit — queries on
the indexed column fall back to full scans afterwards. Index names are not
column names: generated names follow pylance's convention (`<column>_idx`),
and `dataset.describe_indices()` lists the actual ones.

```python
from daft_lance import drop_index

updated = drop_index("s3://bucket/my_dataset", name="name_idx")
```

An unknown name raises `ValueError` listing the available indexes. Pass
`if_missing=True` to treat a missing index as a no-op that commits no new
version — useful for idempotent cleanup.

### Cleaning Up Old Versions

Overwrites and other operations leave data files behind that the latest
version no longer references; they are kept so older versions can be
restored. `cleanup_old_versions` removes unreferenced old versions and
their files, freeing storage. After it runs, removed versions can no
longer be checked out. It creates no new dataset version and returns a
`CleanupStats` with what was removed.

```python
from daft_lance import cleanup_old_versions

stats = cleanup_old_versions("s3://bucket/my_dataset")            # default: keep two weeks
stats = cleanup_old_versions("s3://bucket/my_dataset", retain_versions=5)
```

Retention parameters pass through to pylance unchanged: `older_than`
(default two weeks), `retain_versions`, an explicit `versions` list,
`delete_unverified` (only when no other process is working on the
dataset), and `error_if_tagged_old_versions` (default True — versions a
tag points at are never removed silently).


### Column Merging

```python
from daft_lance import merge_columns_df

merge_columns_df(df, "s3://bucket/my_dataset")
```

### Conditional Overwrite

Replace just the rows matching a predicate. One Lance commit deletes them from the existing
table and adds the new data, so readers see either the whole replacement or none of it.

```python
import daft_lance

daft_lance.write_lance(
    df,
    "s3://bucket/events",
    mode="insert_overwrite",
    overwrite_where="dt = DATE '2026-08-25'",
).collect()
```

The table must already exist. `overwrite_where` determines which existing rows are removed;
the input DataFrame is appended as-is. Rows outside `overwrite_where` are not replaced by a
later re-run, so callers should filter the input first when they need idempotent replacement.

> **Warning:** Lance does not treat a concurrent append or update as conflicting with this
> commit, so rows another writer adds while the overwrite runs survive it even when they match
> `overwrite_where`, without any error. Make sure no other writer touches the table during a
> conditional overwrite.

### Column Updates

Use a row-preserving transform to overwrite existing columns directly from the
current Lance snapshot. `where` is evaluated before the transform, and Daft
distributes work by fragment without grouping a user DataFrame:

```python
from daft_lance import update_columns

result = update_columns(
    "s3://bucket/my_dataset",
    transform={"score": "raw_score * weight", "status": "'processed'"},
    where="date >= DATE '2026-07-01'",
)
print(result.version, result.rows_updated)
```

`BatchUDF` transforms infer update columns from `output_schema`; use
`read_columns` to restrict the source columns supplied to the UDF:

```python
import lance
import pyarrow as pa
from daft_lance import update_columns

@lance.batch_udf(output_schema=pa.schema([pa.field("score", pa.int64())]))
def compute_score(batch: pa.RecordBatch) -> pa.RecordBatch:
    score = pa.compute.multiply(batch.column("raw_score"), batch.column("multiplier"))
    return pa.record_batch([score], names=["score"])

update_columns(
    "s3://bucket/my_dataset",
    transform=compute_score,
    where="status = 'new'",
    read_columns=["raw_score", "multiplier"],
)
```

Regular Python callables receive Arrow record batches after filtering. They
must declare `columns`, and return exactly those existing columns with the same
row count and order:

```python
import pyarrow as pa
from daft_lance import update_columns

def compute_average(batch: pa.RecordBatch) -> pa.RecordBatch:
    average = pa.compute.divide(batch.column("total"), batch.column("count"))
    return pa.record_batch([average], names=["average"])

update_columns(
    "s3://bucket/my_dataset",
    transform=compute_average,
    columns=["average"],
    read_columns=["total", "count"],
    batch_size=8192,
)
```

For a GPU-backed version of the callable above, request resources for each
Daft transform worker. The actual worker count remains bounded by Ray's
available resources. Include custom `ray_options` only when the Ray cluster
advertises the named resource:

```python
update_columns(
    "s3://bucket/my_dataset",
    transform=compute_average,
    columns=["average"],
    read_columns=["total", "count"],
    gpus=1,
    cpus=2,
    use_process=True,
    max_concurrency=8,
    ray_options={"resources": {"gpu_type_a10": 0.001}},
)
```

`cpus=None`, `gpus=0`, `use_process=None`, and `ray_options=None` preserve
Daft's defaults. These options apply only to transform workers; they are not
needed by `update_columns_df`, whose input values have already been computed.

Use a prepared Daft DataFrame to overwrite existing Lance columns while
preserving row addresses and untouched column files:

```python
import daft
from daft_lance import read_lance, update_columns_df

source = read_lance(
    "s3://bucket/my_dataset",
    default_scan_options={"with_row_address": True},
    include_fragment_id=True,
)
source = source.where(daft.col("date") >= "2026-07-01")
source = source.with_column("label", recompute_label(source["value"]))

result = update_columns_df(
    source.select("_rowaddr", "fragment_id", "label"),
    "s3://bucket/my_dataset",
    columns=["label"],
)
print(result.version, result.rows_updated)
```

Struct columns are not supported: a source struct that omits one of the
target's fields casts cleanly with that field set to null, which would silently
drop data the caller never meant to overwrite.

The source `_rowaddr` values must be unique and must identify live rows of the
pinned target snapshot. Neither is checked, because the rewrite is a
left-outer join on `_rowaddr` and both failures are expressible in it: an
address matching no live row updates nothing, and a repeated address updates
its row once with one of the submitted values, chosen by row order rather than
by any rule. Both are silent, and both still count towards `rows_updated`.
Read the source immediately before updating rather than replaying an address
list produced against an older snapshot, and make sure an upstream join cannot
fan a row address out. The update itself is committed atomically using Lance
`RewriteColumns`.

Stable-row-ID datasets are supported: each fragment rewrite propagates its
matched physical offsets so Lance updates `_row_last_updated_at_version` and
CDF metadata only for rows that actually changed.

Fragments are rewritten in parallel, so a per-fragment failure can surface
after other fragments have already written their new column files. Nothing is
committed and the dataset version does not move, but those unreferenced files
stay on storage until Lance cleans them up via
`LanceDataset.cleanup_old_versions`.

### Namespace Tables

Address Lance tables through a [Lance Namespace](https://lancedb.github.io/lance-namespace/)
(catalog) instead of a raw URI. Pass `namespace_impl` + `namespace_properties` + `table_id`
in place of `uri` — the namespace resolves the table's storage location and vends any storage
credentials. This works across `read_lance`, `write_lance`, `merge_columns_df`,
`update_columns`, `update_columns_df`, `create_scalar_index`, and `compact_files`.

```python
import daft
import daft_lance

table_id = ["my_table"]
namespace = {"namespace_impl": "dir", "namespace_properties": {"root": "/tmp/lance_tables"}}

daft_lance.write_lance(
    daft.from_pydict({"id": [1, 2, 3]}),
    table_id=table_id,
    mode="create",
    **namespace,
).collect()

df = daft_lance.read_lance(table_id=table_id, **namespace)
```

`uri` and the namespace parameters are mutually exclusive: provide exactly one of `uri` or
(`namespace_impl` + `table_id`).

#### Using a REST namespace (e.g. Gravitino Lance REST server)

```python
namespace = {
    "namespace_impl": "rest",
    "namespace_properties": {"uri": "http://127.0.0.1:9101/lance"},
}
table_id = ["lance_catalog", "sales", "orders"]

daft_lance.write_lance(df, table_id=table_id, mode="create", **namespace).collect()
daft_lance.read_lance(table_id=table_id, **namespace).show()
```

When the catalog holds the storage configuration (bucket, endpoint, credentials), the
`describe_table` response vends `storage_options` to the client, so you do not need to pass
object-store credentials yourself. If the namespace does not vend credentials, your
`io_config` (or explicit `storage_options`) is applied to the resolved location; when both
are present, namespace-vended options take precedence.

Namespace clients are cached per (implementation, properties) pair. The cache size defaults
to 16 and can be tuned with the `DAFT_LANCE_NAMESPACE_CACHE_SIZE` environment variable
(read once at import time).

#### Daft's own entry points

Native namespace support in `daft.read_lance` / `DataFrame.write_lance` is tracked in
[Eventual-Inc/Daft#7282](https://github.com/Eventual-Inc/Daft/issues/7282); until that lands,
use the `daft_lance` entry points shown above for namespace-addressed tables.

## Environment Variables

| Variable | Default | Effect |
| --- | --- | --- |
| `DAFT_LANCE_NAMESPACE_CACHE_SIZE` | `16` | Namespace client cache size, read at import time. |
| `DAFT_LANCE_SESSION_SHARING` | `true` | Share a process-local Lance Session for default opens and fragment writes. Set to `false` to restore Lance's per-open behavior. |
| `DAFT_LANCE_METADATA_CACHE_SIZE_BYTES` | Lance default | Metadata capacity of the default shared Session, in bytes. |
| `DAFT_LANCE_INDEX_CACHE_SIZE_BYTES` | Lance default | Index capacity of the default shared Session, in bytes. |

### Shared Lance caches

Daft-Lance shares one Lance Session per process by default. To compare behavior
or troubleshoot, set `DAFT_LANCE_SESSION_SHARING=false`; set it to `true` (the
default) to enable sharing.

`DAFT_LANCE_METADATA_CACHE_SIZE_BYTES` and
`DAFT_LANCE_INDEX_CACHE_SIZE_BYTES` set the corresponding cache capacities for
the shared Session. Values must be nonnegative integers. Set them in both the
driver and worker environments before the first dataset open. Each process has
its own cache budget, shared across tables.

These environment settings apply to default opens. Passing an explicit Lance
Session or cache-size argument to an open uses that configuration independently.

Use separate Sessions or processes if the same URI can refer to different data
through different endpoints. Lance controls cache admission and eviction; reuse
depends on the table's manifest format and available cache capacity.

## Migration

The migration only requires replacing `daft.io.lance` with `daft_lance`.

```sh
# See changes in current directory and all subdirectories
find . -type f -name "*.py" -exec sed 's/daft\.io\.lance/daft_lance/g' {} +

# Apply the changes
find . -type f -name "*.py" -exec sed -i 's/daft\.io\.lance/daft_lance/g' {} +
```

## Blob Support

The daft_lance extension supports Lance BLOB V2 by reading descriptors
into the following daft datatype. Note that `daft.read_lance` will NOT
materialize Lance BLOB V2 bytes.

```
{
  kind: uint8,
  position: uint64,
  size: uint64,
  blob_id: uint32,
  blob_uri: string,
}
```

To materialize blobs, read the dataset with row IDs enabled and call one of two
functions. Both mirror the Lance method of the same name and replace the
descriptor column in place:

| Function | Values | Runners | Memory |
|---|---|---|---|
| `read_blobs` | `bytes` (null blobs are `None`, empty blobs `b""`) | Any, including Ray | Reads each blob fully |
| `take_blobs` | lazy `lance.BlobFile` handles, with range reads | Native only | Reads on demand |

Prefer `read_blobs`. `BlobFile` handles cannot be pickled, so `take_blobs`
raises an error when the runner is Ray. Each handle is also a stateful file
object, so reusing a cached result can return handles that were already read to
the end.

```python
import lance
import daft
from daft_lance import read_blobs

ds = lance.dataset("s3://bucket/my_dataset")
# pin the version so row IDs in df match the dataset blobs are read from
df = daft.read_lance(ds.uri, version=ds.version, default_scan_options={"with_row_id": True})
df = read_blobs(df, ds, "blob_column")

data = df.select("blob_column").to_pydict()["blob_column"][0]  # bytes
```

`read_blobs` reads blobs in batches of `batch_size` rows (default 16) and holds a
whole batch in memory. Filter rows before calling it, and raise `batch_size` only
when blobs are small.
For namespace datasets on distributed runners, pass the originating handle's
`worker_open_context()` as `open_context` to preserve namespace credential refresh
when the worker reopens the pinned dataset. Without it, `read_blobs` keeps the
original Dataset closure behavior, including Lance's namespace-client serialization
limitations.

For large blobs where you only need part of each one on the native runner, use
`take_blobs` and call `.read()` (or seek and read a range) on each handle:

```python
from daft_lance import take_blobs

df = daft.read_lance(ds.uri, version=ds.version, default_scan_options={"with_row_id": True})
df = take_blobs(df, ds, "blob_column")
blob = df.select("blob_column").to_pydict()["blob_column"][0]
header = blob.read(1024)
```

The runner check in `take_blobs` runs when you call it. If you switch to the Ray
runner afterwards, the query still fails, with a pickle error.

To write binary columns as Lance Blob V2, use the `blob_columns` opt-in:

```python
import daft

df = daft.from_pydict({"id": [1, 2, 3], "data": [b"...", b"...", b"..."]})
df.write_lance("s3://bucket/my_dataset", blob_columns=["data"]).collect()
```

## Development

Requires [uv](https://docs.astral.sh/uv/).

```sh
# Sync the development environment
make sync

# Run tests
make test

# Run linting and type checks
make lint
make typecheck

# Format code
make format

# Run all pre-commit hooks
make precommit

# Build sdist and wheel packages
make build
```

## License

Apache-2.0
