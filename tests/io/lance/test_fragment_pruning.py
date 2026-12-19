from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import lance
import pyarrow as pa
import pytest

import daft
from daft.context import planning_config_ctx
from daft.daft import PyPushdowns, ScanTask
from daft_lance import read_lance
from daft_lance.lance_scan import LanceScanOperator


@pytest.fixture(params=[False, True])
def strict_filter_pushdown(request: pytest.FixtureRequest) -> Iterator[None]:
    with planning_config_ctx(enable_strict_filter_pushdown=request.param):
        yield


@pytest.mark.usefixtures("strict_filter_pushdown")
@pytest.mark.parametrize("group_size", [None, 2])
def test_zonemap_prunes_tasks_without_dropping_unindexed_rows(
    tmp_path: Path, group_size: int | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    uri = str(tmp_path / "table.lance")
    ds = lance.write_dataset(pa.table({"x": range(16)}), uri, max_rows_per_file=4, max_rows_per_group=2)
    ds.create_scalar_index("x", "ZONEMAP", rows_per_zone=2)
    indexed_version = ds.version
    lance.write_dataset(pa.table({"x": [100, -1]}), uri, mode="append")

    planned_task_counts: list[int] = []
    original = LanceScanOperator.to_scan_tasks

    def track_tasks(operator: LanceScanOperator, pushdowns: PyPushdowns) -> Iterator[ScanTask]:
        tasks = list(original(operator, pushdowns))
        planned_task_counts.append(len(tasks))
        yield from tasks

    monkeypatch.setattr(LanceScanOperator, "to_scan_tasks", track_tasks)
    for version, values, tasks in [
        (indexed_version, [10, 11, 12, 13, 14, 15], 2),
        (None, [10, 11, 12, 13, 14, 15, 100], 3),
    ]:
        df = read_lance(uri, version=version, fragment_group_size=group_size).where(daft.col("x") >= daft.lit(10))
        if group_size is not None:
            tasks = (tasks + group_size - 1) // group_size
        planned_task_counts.clear()
        assert sorted(df.to_pydict()["x"]) == values
        assert planned_task_counts and set(planned_task_counts) == {tasks}

    planned_task_counts.clear()
    df = read_lance(uri, version=indexed_version).where(daft.col("x") > daft.lit(100))
    assert df.to_pydict()["x"] == []
    assert planned_task_counts and set(planned_task_counts) == {0}

    df = read_lance(uri, version=indexed_version, fragment_group_size=group_size)
    values_after_limit = df.where(daft.col("x") > 9).select((daft.col("x") * 2).alias("value")).limit(1).to_pydict()
    assert len(values_after_limit["value"]) == 1
    assert values_after_limit["value"][0] in range(20, 32, 2)


@pytest.mark.usefixtures("strict_filter_pushdown")
@pytest.mark.parametrize("filtered", [False, True])
def test_regular_scan_planning_does_not_count_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, filtered: bool
) -> None:
    from lance.fragment import LanceFragment

    uri = str(tmp_path / "table.lance")
    lance.write_dataset(pa.table({"x": range(8)}), uri, max_rows_per_file=2, max_rows_per_group=2)

    def reject_count(fragment: LanceFragment, filter: object = None) -> int:
        raise AssertionError("regular scan planning should not count fragment rows")

    monkeypatch.setattr(LanceFragment, "count_rows", reject_count)
    df = read_lance(uri, fragment_group_size=3)
    if filtered:
        df = df.where(daft.col("x") > daft.lit(5))
    assert sorted(df.to_pydict()["x"]) == ([6, 7] if filtered else list(range(8)))


@pytest.mark.usefixtures("strict_filter_pushdown")
def test_zonemap_does_not_discard_unsupported_or_branch(tmp_path: Path) -> None:
    uri = str(tmp_path / "table.lance")
    ds = lance.write_dataset(pa.table({"x": range(8)}), uri, max_rows_per_file=2, max_rows_per_group=2)
    ds.create_scalar_index("x", "ZONEMAP")
    x = daft.col("x")
    assert sorted(read_lance(uri).where((x > daft.lit(6)) | ((x + 1) == daft.lit(1))).to_pydict()["x"]) == [0, 7]


@pytest.mark.usefixtures("strict_filter_pushdown")
@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") == "ray" and os.environ.get("LANCE_ENABLE_UNSTABLE_DATA_OVERLAY_FILES") != "1",
    reason="Lance overlay reads must be enabled in the Ray worker environment before startup",
)
def test_zonemap_preserves_fragment_with_updated_values(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from lance.file import LanceFileWriter
    from lance.fragment import DataFile

    monkeypatch.setenv("LANCE_ENABLE_UNSTABLE_DATA_OVERLAY_FILES", "1")
    path = tmp_path / "table.lance"
    ds = lance.write_dataset(pa.table({"x": range(8)}), path, max_rows_per_file=4, max_rows_per_group=4)
    ds.create_scalar_index("x", "ZONEMAP")
    base_file = ds.get_fragments()[0].metadata.files[0]
    major, minor = base_file.file_major_version, base_file.file_minor_version
    overlay_path = path / "data" / "overlay.lance"
    with LanceFileWriter(str(overlay_path), version=f"{major}.{minor}") as writer:
        writer.write_batch(pa.table({"x": [100]}))
    data_file = DataFile(
        path=overlay_path.name,
        fields=[0],
        column_indices=[0],
        file_major_version=major,
        file_minor_version=minor,
        file_size_bytes=overlay_path.stat().st_size,
    )
    overlay = lance.LanceOperation.DataOverlayFile(data_file, offsets=[0])
    operation = lance.LanceOperation.DataOverlay([lance.LanceOperation.DataOverlayGroup(0, [overlay])])
    lance.LanceDataset.commit(ds, operation, read_version=ds.version)

    assert read_lance(str(path)).where(daft.col("x") > daft.lit(50)).to_pydict()["x"] == [100]
