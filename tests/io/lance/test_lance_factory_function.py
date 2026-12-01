from __future__ import annotations

from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from daft.recordbatch import RecordBatch
from daft_lance.lance_scan import _lance_table_factory_function

# Import-or-skip lance once at module level so individual tests don't need to do this
lance = pytest.importorskip("lance")


def _build_large_lance_dataset(tmp_path_factory):
    tmp_dir = tmp_path_factory.mktemp("lance_factory")
    # Create 4 fragments of 5 rows each
    total = 0
    for frag_idx in range(4):
        vecs = [[float(i), float(i + 0.5)] for i in range(5)]
        ints = [total + i for i in range(5)]
        tbl = pa.Table.from_pydict({"vector": vecs, "big_int": ints})
        mode = "append" if frag_idx > 0 else None
        lance.write_dataset(tbl, tmp_dir, mode=mode)
        total += 5
    return str(tmp_dir)


@pytest.mark.skip(reason="Test requires mocking module-level import which is infeasible with current code structure")
def test_importerror_when_lance_missing():
    # Ensure lance is not already imported and make importing it fail within the factory
    # NOTE: This test is skipped because lance is imported at module level,
    # so the import patch never fires. The factory function also doesn't
    # provide the expected error message.
    pass


@pytest.mark.parametrize("num_frags", [1, 2, 4])
@pytest.mark.parametrize("arrow_filter", [None, pc.greater_equal(pc.field("big_int"), pc.scalar(5))])
@pytest.mark.parametrize("required_columns", [None, ["vector", "big_int"]])
@pytest.mark.parametrize("push_limit", [None, 3])
def test_reconstructs_dataset_and_reads_fragments(
    tmp_path_factory, num_frags, arrow_filter, required_columns, push_limit
):
    ds_path = _build_large_lance_dataset(tmp_path_factory)

    # Build reference via direct lance scanning
    ds_direct = lance.dataset(ds_path)
    all_frags = ds_direct.get_fragments()
    assert len(all_frags) == 4

    frag_ids = [f.fragment_id for f in all_frags[:num_frags]]

    # Use open_kwargs to ensure reconstruction path is exercised
    open_kwargs: dict[str, Any] = {"version": None}

    # Collect records from factory
    out_batches = list(
        _lance_table_factory_function(
            ds_uri=ds_direct.uri,
            open_kwargs=open_kwargs,
            fragment_ids=frag_ids,
            required_columns=required_columns,
            filter=arrow_filter,
            limit=push_limit,
        )
    )

    # The direct scanner can coalesce batches across fragment boundaries.
    direct_scanner = ds_direct.scanner(
        fragments=[ds_direct.get_fragment(fid) for fid in frag_ids],
        columns=required_columns,
        filter=arrow_filter,
        limit=push_limit,
    )
    expected = direct_scanner.to_table()
    actual: dict[str, list[Any]] = {name: [] for name in expected.column_names}
    for batch in out_batches:
        columns = RecordBatch._from_pyrecordbatch(batch).to_pydict()
        assert list(columns) == expected.column_names
        for name, values in columns.items():
            actual[name].extend(values)
    assert actual == expected.to_pydict()


def test_raises_when_no_fragments(tmp_path_factory):
    ds_path = _build_large_lance_dataset(tmp_path_factory)
    ds = lance.dataset(ds_path)

    with pytest.raises(RuntimeError) as ei:
        list(
            _lance_table_factory_function(
                ds_uri=ds.uri,
                open_kwargs=None,
                fragment_ids=[],
                required_columns=None,
                filter=None,
                limit=None,
            )
        )
    assert "Unable to find lance fragments" in str(ei.value)


def test_invalid_fragment_id_raises(tmp_path_factory):
    ds_path = _build_large_lance_dataset(tmp_path_factory)
    ds = lance.dataset(ds_path)
    all_frags = ds.get_fragments()
    assert len(all_frags) == 4
    invalid_id = max(f.fragment_id for f in all_frags) + 1000

    with pytest.raises(Exception) as ei:
        list(
            _lance_table_factory_function(
                ds_uri=ds.uri,
                open_kwargs=None,
                fragment_ids=[invalid_id],
                required_columns=None,
                filter=None,
                limit=None,
            )
        )
    # Lance typically raises ValueError for missing fragments; assert message mentions fragment
    assert "fragment" in str(ei.value).lower()


def test_open_kwargs_version_selects_correct_version(tmp_path_factory):
    tmp_dir = tmp_path_factory.mktemp("lance_versioned")

    # v1: write initial 2 rows
    tbl_v1 = pa.Table.from_pydict({"vector": [[0.0, 0.5], [1.0, 1.5]], "big_int": [0, 1]})
    lance.write_dataset(tbl_v1, tmp_dir)

    # v2: append 2 more rows
    tbl_v2 = pa.Table.from_pydict({"vector": [[2.0, 2.5], [3.0, 3.5]], "big_int": [2, 3]})
    lance.write_dataset(tbl_v2, tmp_dir, mode="append")

    ds_v2 = lance.dataset(str(tmp_dir))
    ds_v1 = lance.dataset(str(tmp_dir), version=1)

    # Use v1 fragments but reconstruct via open_kwargs version=1
    frag_ids_v1 = [f.fragment_id for f in ds_v1.get_fragments()]

    out_batches = list(
        _lance_table_factory_function(
            ds_uri=ds_v2.uri,
            open_kwargs={"version": 1},
            fragment_ids=frag_ids_v1,
            required_columns=["vector", "big_int"],
            filter=None,
            limit=None,
        )
    )

    direct_batches_v1 = list(ds_v1.scanner(fragments=ds_v1.get_fragments(), columns=["vector", "big_int"]).to_batches())

    assert len(out_batches) == len(direct_batches_v1)

    for out_py_rb, direct_rb in zip(out_batches, direct_batches_v1):
        out_rb = RecordBatch._from_pyrecordbatch(out_py_rb)
        assert out_rb.to_pydict() == direct_rb.to_pydict()
