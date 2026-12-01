# SPDX-License-Identifier: MIT
"""Text imported from Arrow is held as 16-byte views. Every kernel with a view
path must give what the plain Python answer gives, for values short enough to
sit inline (12 bytes or less) and longer ones, with nulls, over many batches."""

import collections

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, Series, col  # noqa: E402

VIEW = 4  # Encoding.View
_PYARROW_18 = int(pa.__version__.split(".")[0]) >= 18


def _values(n: int) -> list:
    # Lengths 0 to 20 around the 8, 12 and 16 byte edges, and shared prefixes.
    base = [
        "",
        "a",
        "ab",
        "abcdefg",
        "abcdefgh",
        "abcdefghi",
        "abcdefghijk",
        "abcdefghijkl",
        "abcdefghijklm",
        "abcdefghijklmnop",
        "abcdefghijklmnopq",
        "abcdefghijklmnopqrst",
        "abcdXfghijklmnop",
        "zzzz",
        "zzzzzzzzzzzzzzzz",
    ]
    return [None if i % 17 == 5 else base[(i * 7) % len(base)] for i in range(n)]


def _table(n: int = 70_000, batches: int = 1) -> pa.Table:
    s = _values(n)
    v = [float(i % 101) for i in range(n)]
    t = pa.table({"s": pa.array(s, pa.string()), "v": v})
    if batches > 1:
        t = pa.Table.from_batches(t.to_batches(max_chunksize=n // batches + 1))
    return t


@pytest.mark.parametrize("batches", [1, 4])
def test_import_gives_views_with_the_same_values(batches):
    t = _table(batches=batches)
    frame = DataFrame.from_arrow(t)
    assert frame["s"].encoding == VIEW
    assert frame["s"].to_list() == t["s"].to_pylist()
    large = DataFrame.from_arrow(t.cast(pa.schema([("s", pa.large_string()), ("v", pa.float64())])))
    assert large["s"].to_list() == t["s"].to_pylist()


def test_series_import_gives_views():
    arr = pa.array(["x", None, "a value longer than twelve"])
    s = Series.from_arrow(arr)
    assert s.encoding == VIEW and s.to_list() == arr.to_pylist()


def test_equal_and_not_equal_on_views_for_every_needle_length():
    t = _table()
    frame = DataFrame.from_arrow(t)
    values = t["s"].to_pylist()
    for needle in sorted({x for x in values if x is not None}) + ["abcdefghijklmnopz", "nope"]:
        eq = frame["s"] == needle
        ne = frame["s"] != needle
        assert eq.to_list() == [None if x is None else x == needle for x in values], needle
        assert ne.to_list() == [None if x is None else x != needle for x in values], needle


def test_predicates_on_views():
    t = _table()
    s = DataFrame.from_arrow(t)["s"]
    values = t["s"].to_pylist()
    assert s.str.startswith("abcdefghij").to_list() == [
        None if x is None else x.startswith("abcdefghij") for x in values
    ]
    assert s.str.contains("mnop", regex=False).to_list() == [
        None if x is None else "mnop" in x for x in values
    ]
    assert s.str.upper().to_list() == [None if x is None else x.upper() for x in values]
    assert (s < "abcdefghijklm").to_list() == [
        None if x is None else x < "abcdefghijklm" for x in values
    ]


@pytest.mark.parametrize("batches", [1, 3])
def test_group_by_view_key_matches_a_python_count(batches):
    t = _table(batches=batches)
    frame = DataFrame.from_arrow(t)
    got = (
        frame.lazy()
        .group_by("s")
        .agg(col("v").sum().alias("sum"), col("v").count().alias("n"))
        .collect()
    )
    want_sum = collections.defaultdict(float)
    want_n = collections.Counter()
    for s, v in zip(t["s"].to_pylist(), t["v"].to_pylist()):
        if s is None:  # a null key forms no group
            continue
        want_sum[s] += v
        want_n[s] += 1
    rows = dict(zip(got["s"].to_list(), zip(got["sum"].to_list(), got["n"].to_list())))
    assert set(rows) == set(want_n)
    for k, (total, n) in rows.items():
        assert total == pytest.approx(want_sum[k]) and n == want_n[k]


def test_join_on_view_keys_against_view_and_flat_keys():
    t = _table(20_000)
    names = sorted({x for x in t["s"].to_pylist() if x is not None})
    right = pa.table({"s": pa.array(names), "w": list(range(len(names)))})
    left = DataFrame.from_arrow(t)
    want = sorted(
        (s, v, names.index(s))
        for s, v in zip(t["s"].to_pylist(), t["v"].to_pylist())
        if s is not None
    )
    flat_right = DataFrame.from_pandas(right.to_pandas().astype({"s": object}))
    assert flat_right["s"].encoding != VIEW
    for r in (DataFrame.from_arrow(right), flat_right):
        out = left.merge(r, on="s", how="inner")
        got = sorted(zip(out["s"].to_list(), out["v"].to_list(), out["w"].to_list()))
        assert got == want


def test_filter_and_sort_keep_view_values():
    t = _table()
    frame = DataFrame.from_arrow(t)
    values = t["s"].to_pylist()
    kept = frame[frame["v"] > 50.0]["s"].to_list()
    assert kept == [s for s, v in zip(values, t["v"].to_pylist()) if v > 50.0]
    ordered = frame.sort_values("s")["s"].to_list()
    assert ordered == sorted([x for x in values if x is not None]) + [None] * values.count(None)


def test_export_gives_the_type_the_text_had():
    t = _table()
    frame = DataFrame.from_arrow(t)
    assert frame.to_arrow().schema.field("s").type == pa.string()
    assert (
        frame.lazy().filter(col("v") > 1.0).collect().to_arrow().schema.field("s").type
        == pa.string()
    )
    large = DataFrame.from_arrow(t.cast(pa.schema([("s", pa.large_string()), ("v", pa.float64())])))
    assert large["s"].encoding != VIEW
    assert large.to_arrow().schema.field("s").type == pa.large_string()


def test_mixed_views_stream_and_concat_keep_one_type():
    plain = DataFrame.from_arrow(
        pa.table({"s": pa.array(["y", "a value past twelve"], pa.string())})
    )
    views = DataFrame.from_arrow(
        pa.table({"s": pa.array(["x", "another long value"], pa.string_view())})
    )
    table = pa.RecordBatchReader.from_stream(views.lazy().concat(plain.lazy())).read_all()
    assert table["s"].to_pylist() == ["x", "another long value", "y", "a value past twelve"]
    assert plain.concat(plain).to_arrow().schema.field("s").type == pa.string()


@pytest.mark.skipif(not _PYARROW_18, reason="pyarrow 17 builds no view array with data buffers")
def test_null_view_rows_are_never_read():
    # A null row's view may hold any bytes (the Arrow spec ignores it).
    import struct

    good = struct.pack("<i12s", 2, b"ab")
    junk = struct.pack("<iiii", 1000, 0x61626364, 0, 1 << 30)
    views = pa.py_buffer(good + junk)
    validity = pa.py_buffer(bytes([0b01]))
    arr = pa.Array.from_buffers(pa.string_view(), 2, [validity, views, pa.py_buffer(b"x")])
    s = Series.from_arrow(arr)
    assert s.str.startswith("abcd").to_list() == [False, None]
    assert (s == "dcba" + "z" * 996).to_list() == [False, None]
    # A concat remaps each view's buffer index; a null row's is not read.
    junk = struct.pack("<iiii", 1000, 0, 0x7FFFFFFF, 0)
    bad = DataFrame(
        {
            "s": Series.from_arrow(
                pa.Array.from_buffers(
                    pa.string_view(), 2, [validity, pa.py_buffer(good + junk), pa.py_buffer(b"x")]
                )
            )
        }
    )
    assert bad.concat(bad)["s"].to_list() == ["ab", None, "ab", None]


def test_group_min_skips_a_leading_nan():
    import math

    frame = DataFrame.from_arrow(pa.table({"k": [1, 1, 2], "v": [math.nan, 2.0, math.nan]}))
    got = frame.groupby("k")["v"].min()
    assert got.to_list()[0] == 2.0 and math.isnan(got.to_list()[1])
