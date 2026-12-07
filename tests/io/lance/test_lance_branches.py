from __future__ import annotations

import pickle
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from threading import Lock
from typing import Any, Literal, cast

import lance
import pyarrow as pa
import pytest
from lance_namespace import DeregisterTableRequest, ListTableVersionsRequest, RegisterTableRequest, connect

import daft
import daft_lance as dl
import daft_lance.lance_data_sink as sink_module
import daft_lance.utils as utils_module
from daft.recordbatch import MicroPartition
from daft_lance.lance_data_sink import LanceDataSink
from daft_lance.utils import construct_lance_dataset_handle


@pytest.fixture
def branches(tmp_path: Path) -> tuple[str, dict[str, Any]]:
    ns = {
        "namespace_impl": "dir",
        "namespace_properties": {"root": str(tmp_path)},
        "table_id": ["table"],
    }

    def table(value: int, payload: bytes) -> pa.Table:
        return pa.table({"id": [value], "blob": lance.blob_array([payload])})

    root = str(tmp_path / "table.lance")
    main = lance.write_dataset(table(0, b"base"), root, data_storage_version="2.2")
    side = main.create_branch("side")
    main = lance.write_dataset(table(11, b"main"), main, mode="append")
    side = lance.write_dataset(table(22, b"side"), side, mode="append")
    assert main.version == side.version == 2
    side.tags.create("snapshot", ("side", 2))
    return root, ns


@pytest.mark.parametrize("namespace", [False, True])
def test_scan_and_blob_reopen_preserve_branch(branches: tuple[str, dict[str, Any]], namespace: bool) -> None:
    root, ns = branches
    address = ns if namespace else {"uri": root}
    scan_options = {"with_row_id": True}
    handle = construct_lance_dataset_handle(
        **{"uri": None, **address}, version="snapshot", default_scan_options=scan_options
    )
    context = pickle.loads(pickle.dumps(handle.worker_open_context()))
    df = dl.read_lance(**address, version="snapshot", default_scan_options=scan_options)
    with pytest.raises(ValueError, match="same Lance table, branch and version"):
        dl.read_blobs(
            df,
            handle.dataset,
            "blob",
            open_context=construct_lance_dataset_handle(**{"uri": None, **address}, version=2).worker_open_context(),
        )

    side = lance.dataset(root).checkout_version(("side", None))
    side.tags.update("snapshot", ("main", 2))
    lance.write_dataset(pa.table({"id": [33], "blob": lance.blob_array([b"later"])}), side, mode="append")
    assert context.open_pinned().to_table()["id"].to_pylist() == [0, 22]
    assert context.open_latest().to_table()["id"].to_pylist() == [0, 22, 33]
    assert df.select("id").sort("id").to_pydict() == {"id": [0, 22]}
    assert dl.read_blobs(df, handle.dataset, "blob", open_context=context).sort("id").to_pydict()["blob"] == [
        b"base",
        b"side",
    ]
    if not namespace:
        bare = lance.dataset(root).checkout_version(("side", 2))
        assert dl.read_blobs(df, bare, "blob").sort("id").to_pydict()["blob"] == [b"base", b"side"]
    assert df.where("id = 22").count_rows() == 1
    assert df.select("id").limit(1).to_pydict() == {"id": [0]}
    assert dl.read_lance(**address, branch="side", asof="2100-01-01 00:00:00").count_rows() == 3
    assert dl.read_lance(**address, version="snapshot").select("id").to_pydict() == {"id": [0, 11]}
    assert dl.read_lance(**address, branch="side", version=2).select("id").to_pydict() == {"id": [0, 22]}
    with pytest.raises(ValueError, match="conflicts"):
        dl.read_lance(**address, branch="side", version="snapshot")
    if not namespace:
        assert dl.read_lance(side.uri, version="snapshot").select("id").to_pydict() == {"id": [0, 11]}


@pytest.mark.parametrize("namespace", [False, True])
@pytest.mark.parametrize(
    ("mode", "overwrite_where", "expected"),
    [("append", None, [0, 22, 33]), ("overwrite", None, [33]), ("insert_overwrite", "id = 22", [0, 33])],
)
def test_write_targets_branch(
    branches: tuple[str, dict[str, Any]],
    namespace: bool,
    mode: Literal["append", "overwrite", "insert_overwrite"],
    overwrite_where: str | None,
    expected: list[int],
) -> None:
    root, ns = branches
    address = ns if namespace else {"uri": root}
    dl.write_lance(
        daft.from_pydict({"id": [33], "blob": [b"new"]}),
        **address,
        branch="side",
        mode=mode,
        overwrite_where=overwrite_where,
        blob_columns=["blob"],
    ).collect()
    main = lance.dataset(root)
    side = main.checkout_version(("side", None))
    assert (main.version, main.to_table()["id"].to_pylist()) == (2, [0, 11])
    assert side.version == 3
    assert sorted(cast(list[int], side.to_table()["id"].to_pylist())) == expected


def test_maintenance_targets_branch(branches: tuple[str, dict[str, Any]]) -> None:
    root, _ = branches
    dl.merge_columns(root, branch="side", transform={"twice": "id * 2"})
    dl.update_columns(root, branch="side", transform={"twice": "twice + 1"}, where="id = 22")
    source = dl.read_lance(
        root, branch="side", default_scan_options={"with_row_address": True}, include_fragment_id=True
    )
    update = source.where("id = 22").with_column("twice", daft.col("twice") + 2)
    dl.update_columns_df(update, root, branch="side", columns=["twice"])
    dl.create_scalar_index(root, branch="side", column="id", index_type="BTREE", name="id_index")
    dl.compact_files(root, branch="side")
    optimized = dl.optimize_indices(root, branch="side", indices=["id_index"])
    main = lance.dataset(root)
    side = main.checkout_version(("side", None))
    assert main.version == 2 and main.schema.names == ["id", "blob"]
    assert main.describe_indices() == []
    assert side.version == optimized.version
    assert side.to_table()["twice"].to_pylist() == [0, 47]
    assert [index.name for index in side.describe_indices()] == ["id_index"]
    point = dl.read_lance(root, branch="side").where("id = 22").select("twice")
    assert point.to_pydict() == {"twice": [47]}


def test_branch_write_with_managed_namespace(tmp_path: Path) -> None:
    properties = {"root": str(tmp_path), "table_version_tracking_enabled": "true"}
    client = connect("dir", properties)
    table_id = ["managed"]
    main = lance.write_dataset(pa.table({"id": [1]}), namespace_client=client, table_id=table_id)
    main.create_branch("side")
    address: dict[str, Any] = {"namespace_impl": "dir", "namespace_properties": properties, "table_id": table_id}
    dl.write_lance(daft.from_pydict({"id": [22]}), **address, branch="side", mode="append").collect()
    assert dl.read_lance(**address, branch="side").to_pydict() == {"id": [1, 22]}
    assert dl.read_lance(**address).to_pydict() == {"id": [1]}
    assert [entry.version for entry in client.list_table_versions(ListTableVersionsRequest(id=table_id)).versions] == [
        1
    ]
    assert (
        max(
            entry.version
            for entry in client.list_table_versions(ListTableVersionsRequest(id=table_id, branch="side")).versions
        )
        == 2
    )


def test_checkpoint_rejects_other_branch_and_recovers(tmp_path: Path) -> None:
    from types import SimpleNamespace
    from unittest.mock import Mock

    root = str(tmp_path / "table.lance")
    table = pa.table({"id": [1]})
    lance.write_dataset(table, root).create_branch("side")
    store = Mock()
    store.get_checkpointed_files.return_value = []
    store.list_checkpoints.return_value = [SimpleNamespace(id="input", status="Checkpointed")]
    checkpoint = daft.IdempotentCommit(store=store, idempotence_key="branch-run")
    sink = LanceDataSink(root, table.schema, "append", branch="side", checkpoint=checkpoint)
    sink.start()
    staged = list(sink.write(iter([MicroPartition.from_pydict({"id": [22]})])))
    payload = MicroPartition.from_pydict({"write_results": staged}).to_ipc_stream()
    store.get_checkpointed_files.return_value = [SimpleNamespace(format="Lance", data=payload)]

    with pytest.raises(ValueError, match="different table or branch"):
        LanceDataSink(root, table.schema, "append", checkpoint=checkpoint).start()

    store.mark_committed.side_effect = [RuntimeError("interrupted"), None]
    with pytest.raises(RuntimeError, match="interrupted"):
        sink.finalize([])
    retry = LanceDataSink(root, table.schema, "append", branch="side", checkpoint=checkpoint)
    retry.finalize([])
    main = lance.dataset(root)
    side = main.checkout_version(("side", None))
    assert (main.version, main.to_table()["id"].to_pylist()) == (1, [1])
    assert (side.version, side.to_table()["id"].to_pylist()) == (2, [1, 22])
    assert store.mark_committed.call_count == 2


def test_branch_mem_wal_flush(tmp_path: Path) -> None:
    root = tmp_path / "table.lance"
    main = lance.write_dataset(pa.table({"id": [1]}), root)
    main.create_branch("side")
    dl.write_lance(daft.from_pydict({"id": [22]}), root, branch="side", mode="append", use_mem_wal=True).collect()

    fresh = lance.dataset(root)
    assert fresh.mem_wal_index_details() is None
    assert fresh.version == 1 and fresh.to_table()["id"].to_pylist() == [1]
    assert fresh.checkout_version(("side", None)).mem_wal_index_details() is not None
    (versions,) = (root / "tree" / "side").glob("*mem_wal/*/*gen_*/_versions")
    assert lance.dataset(versions.parent).to_table()["id"].to_pylist() == [22]


def test_vector_search_reads_branch_index(tmp_path: Path) -> None:
    root = str(tmp_path / "vectors.lance")

    def vectors(start: int) -> pa.Table:
        ids = list(range(start, start + 32))
        values = pa.array([value for item in ids for value in (float(item), 0.0)], type=pa.float32())
        return pa.table({"id": ids, "vector": pa.FixedSizeListArray.from_arrays(values, 2)})

    main = lance.write_dataset(vectors(0), root)
    side = main.create_branch("side")
    lance.write_dataset(vectors(100), main, mode="append")
    lance.write_dataset(vectors(200), side, mode="append")
    dl.create_vector_index(
        root, branch="side", column="vector", index_type="IVF_FLAT", num_partitions=1, sample_rate=32
    )
    df = dl.read_lance(
        root, branch="side", default_scan_options={"nearest": {"column": "vector", "q": [213.0, 0.0], "k": 1}}
    )
    assert df.select("id").to_pydict() == {"id": [213]}
    main = lance.dataset(root)
    assert main.version == 2 and not main.describe_indices()
    assert main.checkout_version(("side", None)).describe_indices()[0].num_rows_indexed == 64


def test_branch_uri_and_missing_branch(tmp_path: Path) -> None:
    root = tmp_path / "table.lance"
    main = lance.write_dataset(pa.table({"id": [1]}), root)
    side = main.create_branch("side")
    df = dl.read_lance(root)
    dl.write_lance(df, side.uri, mode="append").collect()
    assert dl.read_lance(side.uri).to_pydict() == {"id": [1, 1]}
    assert dl.read_lance(root).to_pydict() == {"id": [1]}
    with pytest.raises(ValueError, match="conflicts"):
        dl.read_lance(side.uri, branch="main")
    with pytest.raises(ValueError, match="does not exist"):
        dl.write_lance(df, root / "tree" / "missing", mode="overwrite").collect()
    assert not (root / "tree" / "missing").exists()


def test_relative_branch_uri_cannot_target_another_branch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "tree" / "tables" / "table.lance"
    main = lance.write_dataset(pa.table({"id": [1]}), root)
    main.create_branch("side")
    main.create_branch("other")
    monkeypatch.chdir(root)

    with pytest.raises(ValueError, match="conflicts"):
        dl.read_lance("tree/side", branch="other")
    with pytest.raises(ValueError, match="conflicts"):
        dl.write_lance(daft.from_pydict({"id": [22]}), "tree/side", branch="other", mode="append").collect()
    with pytest.raises(ValueError, match="does not exist"):
        dl.write_lance(daft.from_pydict({"id": [22]}), "tree/missing", mode="overwrite").collect()
    scan = dl.read_lance("tree/side")
    monkeypatch.chdir(tmp_path)
    assert scan.to_pydict() == {"id": [1]}
    for branch in ("side", "other"):
        current = lance.dataset(root).checkout_version((branch, None))
        assert current.version == 1
        assert current.to_table()["id"].to_pylist() == [1]


@pytest.mark.parametrize("write", [False, True])
def test_namespace_remap_keeps_driver_and_workers_on_one_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, write: bool
) -> None:
    properties = {"root": str(tmp_path), "dir_listing_enabled": "false"}
    namespace = connect("dir", properties)
    table_id = ["table"]
    old_uri, new_uri = tmp_path / "old.lance", tmp_path / "new.lance"
    lance.write_dataset(pa.table({"id": [100]}), old_uri)
    lance.write_dataset(pa.table({"id": [200]}), new_uri)
    namespace.register_table(RegisterTableRequest(id=table_id, location=old_uri.name))
    address: dict[str, Any] = {"namespace_impl": "dir", "namespace_properties": properties, "table_id": table_id}
    module = sink_module if write else utils_module
    resolve = module.resolve_namespace_table

    def remap(**kwargs: Any) -> Any:
        table = resolve(**kwargs)
        namespace.deregister_table(DeregisterTableRequest(id=table_id))
        namespace.register_table(RegisterTableRequest(id=table_id, location=new_uri.name))
        return table

    monkeypatch.setattr(module, "resolve_namespace_table", remap)
    if write:
        sink = LanceDataSink(None, pa.schema([("id", pa.int64())]), "append", **address)
        sink.start()
        assert sink._driver_dataset is not None
        assert sink._driver_dataset.to_table()["id"].to_pylist() == [100]
        worker = pickle.loads(pickle.dumps(sink))
        results = list(worker.write(iter([MicroPartition.from_pydict({"id": [55]})])))
        with pytest.raises(ValueError, match="namespace table binding changed"):
            sink.finalize(results)
    else:
        # Different rows with the same version and fragment address expose a
        # mismatch between planning and scan execution.
        df = dl.read_lance(**address)
        assert df.to_pydict() == {"id": [100]}
    assert lance.dataset(old_uri).to_table()["id"].to_pylist() == [100]
    assert lance.dataset(new_uri).to_table()["id"].to_pylist() == [200]


def test_recreated_branch_rejects_old_scan_and_write(tmp_path: Path) -> None:
    root = tmp_path / "table.lance"
    main = lance.write_dataset(pa.table({"id": [0]}), root)
    side = lance.write_dataset(pa.table({"id": [22]}), main.create_branch("side"), mode="append")
    scan = dl.read_lance(root, branch="side", version=2)
    handle = construct_lance_dataset_handle(root, branch="side", version=2)
    sink = LanceDataSink(root, side.schema, "append", branch="side")
    sink.start()
    worker = pickle.loads(pickle.dumps(sink))
    batches = [MicroPartition.from_pydict({"id": [55]})]
    staged = list(worker.write(iter(batches)))

    main.branches.delete("side")
    recreated = lance.write_dataset(pa.table({"id": [99]}), main.create_branch("side"), mode="append")
    assert recreated.version == side.version == 2

    with pytest.raises(Exception, match="snapshot identity changed"):
        scan.to_pydict()
    with pytest.raises(ValueError, match="snapshot identity changed"):
        handle.worker_open_context().open_latest()
    with pytest.raises(ValueError, match="snapshot identity changed"):
        list(worker.write(iter(batches)))
    with pytest.raises(ValueError, match="snapshot identity changed"):
        sink.finalize(staged)
    assert lance.dataset(root).checkout_version(("side", None)).to_table()["id"].to_pylist() == [0, 99]
    assert lance.dataset(root).to_table()["id"].to_pylist() == [0]


def test_maintenance_keeps_commit_lock_on_driver(tmp_path: Path) -> None:
    uri = tmp_path / "table.lance"
    lance.write_dataset(pa.table({"value": [0]}), uri)
    mutex = Lock()
    lock_calls = []

    @contextmanager
    def commit_lock(version: int) -> Iterator[None]:
        with mutex:
            lock_calls.append(version)
            yield

    result = dl.update_columns(uri, transform={"value": "value + 1"}, commit_lock=commit_lock)

    assert result.version == 2
    assert lock_calls == [2]
    assert lance.dataset(uri).to_table()["value"].to_pylist() == [1]
