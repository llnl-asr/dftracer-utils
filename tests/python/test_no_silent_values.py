#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Ops that once gave a wrong value with no error: large integers searched as
floats, statistics of text, and times beside JSON."""

import datetime

import pytest

import dftracer.utils as dftu
from dftracer.utils import DataFrame, DType, Series, col
from dftracer.utils._expr import Agg, Col

BIG = 2**53
U64_MAX = 2**64 - 1


def test_search_sorted_places_large_integers():
    s = Series([BIG - 1, BIG, BIG + 1, BIG + 2])
    needles = [BIG, BIG + 1, BIG + 2, BIG + 3]
    assert s.search_sorted(needles).to_list() == [1, 2, 3, 4]
    assert s.search_sorted(needles, side="right").to_list() == [2, 3, 4, 4]
    assert s.search_sorted(Series(needles)).to_list() == [1, 2, 3, 4]
    assert [s.search_sorted(n) for n in needles] == [1, 2, 3, 4]
    assert s.search_sorted([BIG + 0.0, 0.5]).to_list() == [1, 0]


def test_search_sorted_of_unsigned_integers():
    s = Series([1, U64_MAX - 1, U64_MAX], dtype=DType.UINT64)
    assert s.search_sorted([U64_MAX - 1, U64_MAX]).to_list() == [1, 2]
    assert s.search_sorted(U64_MAX, side="right") == 3


def test_search_sorted_of_nanoseconds_equals_pandas():
    pd = pytest.importorskip("pandas")
    at = pd.Series(pd.to_datetime([1704067200000000000 + i for i in (0, 1, 2)]))
    mine = Series.from_pandas(at)
    assert mine.search_sorted(mine).to_list() == at.searchsorted(at).tolist() == [0, 1, 2]


def test_search_sorted_keeps_each_needle_of_a_mixed_list_exact():
    n = 2**53 + 1
    assert Series([n]).search_sorted([n, 0.5], side="right").to_list() == [1, 0]
    s = Series([-5, 2**53, n, 2**63 - 1])
    needles = [2**64 - 1, -1, n, 0.5, 2**63 - 1, -5, float("nan")]
    assert s.search_sorted(needles).to_list() == [4, 1, 2, 1, 3, 0, 4]
    assert s.search_sorted(needles, side="right").to_list() == [4, 1, 3, 1, 4, 1, 4]
    big = Series([0, 2**63, 2**64 - 1])
    assert big.dtype == DType.UINT64
    assert big.search_sorted([-1, 2**64 - 1, 2**63 + 1, 0.5]).to_list() == [0, 2, 2, 1]
    assert Series([1, 2]).search_sorted([]).to_list() == []


@pytest.mark.parametrize("n", [BIG + 1, 2**63 + 1, U64_MAX])
def test_a_numpy_integer_is_exact(n):
    np = pytest.importorskip("numpy")
    x = np.uint64(n)
    s = Series([5, n], dtype=DType.UINT64)
    assert s.search_sorted([x], side="right").to_list() == [2]
    assert s.search_sorted([x, 0.5]).to_list() == [1, 0]
    assert (s == x).to_list() == [False, True]
    assert s.is_between(x, x).to_list() == [False, True]
    assert s.clip(x, x).to_list() == [n, n]
    holed = Series([None, 5], dtype=DType.UINT64)
    assert holed.fill_null(x).to_list() == [n, 5]
    assert DataFrame({"a": holed}).fill_null(x)["a"].to_list() == [n, 5]
    assert DataFrame({"a": holed}).lazy().fill_null(x).collect()["a"].to_list() == [n, 5]


def test_filter_and_clip_against_a_large_python_int():
    d = DataFrame({"x": [BIG, BIG + 1, BIG + 2]})
    assert d.filter(col("x") == BIG + 1)["x"].to_list() == [BIG + 1]
    assert d.filter(col("x") > BIG)["x"].to_list() == [BIG + 1, BIG + 2]
    assert d["x"].clip(BIG + 1, BIG + 1).to_list() == [BIG + 1] * 3
    assert d["x"].is_between(BIG + 1, BIG + 1).to_list() == [False, True, False]


STATISTICS = [
    "mean",
    "std",
    "var",
    "skew",
    "kurt",
    "kurtosis",
    "sem",
    "prod",
    "product",
    "median",
    "quantile",
]


@pytest.mark.parametrize("name", STATISTICS)
def test_a_statistic_of_text_is_an_error(name):
    with pytest.raises(TypeError, match="not defined for type 'string'"):
        getattr(Series(["a", "b", "c"]), name)()


@pytest.mark.parametrize("name", ["std", "var", "median"])
def test_a_statistic_of_no_numbers_is_still_none(name):
    assert getattr(Series.from_list([], DType.FLOAT64), name)() is None


def test_agg_of_text_names_the_statistic():
    with pytest.raises(TypeError, match="stddev is not defined for type 'string'"):
        Series(["a", "b"]).agg(["std"])


@pytest.mark.parametrize("name", ["corr", "cov"])
def test_the_co_moments_of_text_are_an_error(name):
    text, numbers = Series(["a", "b", "c"]), Series([1, 2, 4])
    for a, b in ((text, numbers), (numbers, text)):
        with pytest.raises((TypeError, ValueError), match="String column|'string'"):
            getattr(a, name)(b)


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("op", ["corr", "covar_samp", "regr_slope"])
def test_a_grouped_co_moment_of_text_is_an_error(op, lazy):
    d = DataFrame({"k": [1, 1, 2], "c": ["a", "b", "a"], "x": [1, 2, 3]})
    for value, by in (("c", "x"), ("x", "c")):
        spec = Agg(op, Col(value), "z", by=Col(by))
        with pytest.raises(ValueError, match="aggregate 'z' reduces a String column"):
            out = (d.lazy() if lazy else d).group_by("k").agg(spec)
            if lazy:
                out.collect()


def test_a_grouped_co_moment_takes_an_all_null_text_column():
    d = DataFrame({"k": [1, 1], "c": Series.from_list([None, None], DType.STRING), "x": [1, 2]})
    out = d.group_by("k").agg(Agg("corr", Col("c"), "z", by=Col("x")))
    assert out["k"].to_list() == [1]


@pytest.mark.parametrize("time_first", [False, True])
def test_times_beside_json_are_an_error_that_names_the_column(time_first):
    when = Series([datetime.datetime(2024, 1, 1), datetime.datetime(2024, 1, 2)])
    times = DataFrame({"t": when})
    pa = pytest.importorskip("pyarrow")
    field = pa.field("t", pa.string(), metadata={"ARROW:extension:name": "arrow.json"})
    json = DataFrame.from_arrow(pa.table([pa.array(["[1]", "[2]"])], schema=pa.schema([field])))
    assert json["t"].is_json
    parts = [times, json] if time_first else [json, times]
    with pytest.raises(ValueError, match="column 't'"):
        parts[0].concat(parts[1], how="diagonal")
    with pytest.raises(ValueError, match="column 't'"):
        dftu.concat(parts).collect()
