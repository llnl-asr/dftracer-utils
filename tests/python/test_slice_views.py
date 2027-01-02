#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Series and DataFrame row ranges equal pyarrow's slice for every layout."""

import pytest

from dftracer.utils import DataFrame, Series

pa = pytest.importorskip("pyarrow")

STRINGS = [
    "read",
    None,
    "a string that is longer than twelve bytes",
    "",
    "write",
    None,
    "twelve bytes",
    "x",
    "another string that is longer than twelve",
    "0123456789abcdef",
    "y",
    None,
    "z",
    "close",
    "open",
    "seek",
    "stat",
    "fsync",
    "mmap",
]
BINARIES = [None if s is None else s.encode() for s in STRINGS]

RANGES = [(o, n) for o in (0, 1, 3, 7, 8, 9, 16) for n in (0, 1, 5, 8, 9, 100)]


def _arrays():
    return {
        "string": pa.array(STRINGS, pa.string()),
        "large_string": pa.array(STRINGS, pa.large_string()),
        "binary": pa.array(BINARIES, pa.binary()),
        "string_view": pa.array(STRINGS, pa.string_view()),
        "binary_view": pa.array(BINARIES, pa.binary_view()),
        "dictionary": pa.array(STRINGS).dictionary_encode(),
    }


@pytest.mark.parametrize("kind", sorted(_arrays()))
def test_series_slice_matches_pyarrow(kind):
    arr = _arrays()[kind]
    series = Series.from_arrow(arr)
    for offset, length in RANGES:
        want = arr.slice(offset, length).to_pylist()
        assert series.slice(offset, length).to_list() == want, (offset, length)


def test_slice_outlives_base_and_nests():
    arr = pa.array(STRINGS, pa.string_view())
    series = Series.from_arrow(arr)
    cut = series.slice(2, 12)
    del series
    assert cut.to_list() == STRINGS[2:14]
    assert cut.slice(3, 4).to_list() == STRINGS[5:9]


def test_numeric_and_bool_slice_with_nulls():
    ints = [1, None, 3, 4, None, 6, 7, 8, 9, None, 11]
    bools = [True, None, False, True, True, None, False, True, True, True, False]
    for values, typ in ((ints, pa.int64()), (bools, pa.bool_())):
        arr = pa.array(values, typ)
        series = Series.from_arrow(arr)
        for offset, length in RANGES:
            want = arr.slice(offset, length).to_pylist()
            assert series.slice(offset, length).to_list() == want


@pytest.mark.parametrize("kind", ["string", "string_view", "dictionary"])
def test_dataframe_slice_head_tail(kind):
    arr = _arrays()[kind]
    df = DataFrame({"k": Series.from_arrow(arr), "v": Series(list(range(len(STRINGS))))})
    want_k = arr.to_pylist()
    got = df.slice(3, 9)
    assert got["k"].to_list() == want_k[3:12]
    assert got["v"].to_list() == list(range(3, 12))
    assert df.head(4)["k"].to_list() == want_k[:4]
    assert df.tail(4)["k"].to_list() == want_k[-4:]


NESTED_ROWS = {
    "list": ([[1, 2], None, [], [3], [None, 4, 5]] * 5, pa.list_(pa.int64())),
    "list of text": (
        [["a", None], None, [], ["a longer text than twelve"]] * 6,
        pa.list_(pa.string()),
    ),
    "list of bool": ([[True, False, None], None, [], [True]] * 6, pa.list_(pa.bool_())),
    "list of list": ([[[1], [], None], None, [], [[2, 3]]] * 6, pa.list_(pa.list_(pa.int64()))),
    "large list": ([["a"], None, [], ["b", "c"]] * 6, pa.large_list(pa.string())),
    "fixed list": ([[1, 2], None, [None, 3]] * 7, pa.list_(pa.int64(), 2)),
    "map": ([[("k", 1)], None, [], [("j", 2), ("i", None)]] * 6, pa.map_(pa.string(), pa.int64())),
    "struct": (
        [{"a": 1, "b": "x", "c": [1]}, None, {"a": None, "b": None, "c": None}] * 7,
        pa.struct([("a", pa.int64()), ("b", pa.string()), ("c", pa.list_(pa.int64()))]),
    ),
}


@pytest.mark.parametrize("kind", sorted(NESTED_ROWS))
def test_nested_rows_match_pandas(kind):
    pd = pytest.importorskip("pandas")
    values, type_ = NESTED_ROWS[kind]
    want = pd.Series(values, dtype=object)
    series = Series.from_arrow(pa.array(values, type_))
    for offset, length in RANGES:
        rows = want.iloc[offset : offset + length].tolist()
        assert series.slice(offset, length).to_list() == rows
        assert series.iloc[offset : offset + length].to_list() == rows
        assert series.slice(offset, length).to_arrow().to_pylist() == rows
    assert series.head(7).to_list() == want.head(7).tolist()
    assert series.tail(7).to_list() == want.tail(7).tolist()
    assert series.iloc[-5:-1].to_list() == want.iloc[-5:-1].tolist()


@pytest.mark.parametrize("kind", sorted(NESTED_ROWS))
def test_a_nested_column_in_batches_slices_over_their_border(kind):
    values, type_ = NESTED_ROWS[kind]
    batches = [pa.array(values[:9], type_), pa.array(values[9:], type_)]
    series = Series.from_arrow(pa.chunked_array(batches))
    for offset, length in RANGES:
        cut = series.slice(offset, length)
        assert cut.to_list() == values[offset : offset + length]
        assert cut.to_arrow().to_pylist() == values[offset : offset + length]


def test_a_nested_slice_outlives_its_base_and_slices_again():
    for values, type_ in NESTED_ROWS.values():
        series = Series.from_arrow(pa.array(values, type_))
        cut = series.iloc[2:14]
        del series
        assert cut.iloc[3:7].to_list() == values[5:9]


def test_a_lazy_limit_of_nested_columns_keeps_the_rows():
    table = pa.table({kind: pa.array(v[:20], t) for kind, (v, t) in NESTED_ROWS.items()})
    got = DataFrame.from_arrow(table).lazy().slice(3, 9).collect()
    for kind, (values, _) in NESTED_ROWS.items():
        assert got[kind].to_list() == values[3:12]


def test_nested_columns_past_the_budget_keep_their_rows_and_slice():
    table = pa.table({kind: pa.array((v[:20] * 50), t) for kind, (v, t) in NESTED_ROWS.items()})
    frame = DataFrame.from_arrow(table)
    got = frame.lazy().memory_budget(1).collect(batch_size=70)
    again = got.lazy().memory_budget(1).collect(batch_size=33)
    assert pa.table(got).to_pydict() == table.to_pydict()
    assert pa.table(again).to_pydict() == table.to_pydict()
    for kind, (values, _) in NESTED_ROWS.items():
        column = again[kind]
        want = (values[:20] * 50)[61:82]
        assert column.iloc[61:82].to_list() == want
