# SPDX-License-Identifier: MIT
"""The answers of the window functions over nulls, NaN, huge values and integers."""

import datetime
import math
from decimal import Decimal

import pytest

from dftracer.utils import DataFrame, DType, Series, col
from dftracer.utils._expr import collect_columns, split_column_ops

NAN = float("nan")
FLOATS = [None, 1.0, NAN, 3.0, 2.0]
HUGE = 2**62


def over(values, expr):
    """`expr` of column `x` over one group, eager; the lazy answer must agree."""
    frame = DataFrame({"k": [1] * len(values), "x": Series.from_list(values)})
    step = expr.over("k").alias("y")
    eager = frame.with_columns(step)["y"]
    lazy = frame.lazy().with_columns(step).collect()["y"]
    assert eager.dtype == lazy.dtype
    assert same(eager.to_list(), lazy.to_list())
    return eager


def same(got, want):
    def key(value):
        return "nan" if isinstance(value, float) and math.isnan(value) else value

    return [key(v) for v in got] == [key(v) for v in want]


@pytest.mark.parametrize(
    ("name", "args", "want"),
    [
        ("cum_sum", (), [None, 1.0, NAN, NAN, NAN]),
        ("cum_prod", (), [None, 1.0, NAN, NAN, NAN]),
        ("cum_min", (), [None, 1.0, 1.0, 1.0, 1.0]),
        ("cum_max", (), [None, 1.0, 1.0, 3.0, 3.0]),
        ("rank", (), [None, 1.0, None, 3.0, 2.0]),
        ("forward_fill", (), [None, 1.0, NAN, 3.0, 2.0]),
        ("backward_fill", (), [1.0, 1.0, NAN, 3.0, 2.0]),
        ("ffill", (), [None, 1.0, 1.0, 3.0, 2.0]),
        ("bfill", (), [1.0, 1.0, 3.0, 3.0, 2.0]),
        ("rolling_sum", (2,), [None, None, NAN, NAN, 5.0]),
        ("rolling_mean", (2,), [None, None, NAN, NAN, 2.5]),
        ("rolling_min", (2,), [None, None, 1.0, 3.0, 2.0]),
        ("rolling_max", (2,), [None, None, 1.0, 3.0, 3.0]),
    ],
)
def test_a_nan_gives_one_answer_with_and_without_over(name, args, want):
    series = Series.from_list(FLOATS)
    assert same(getattr(series, name)(*args).to_list(), want)
    assert same(over(FLOATS, getattr(col("x"), name)(*args)).to_list(), want)


@pytest.mark.parametrize("name", ["ffill", "bfill"])
def test_a_pandas_fill_keeps_a_nan_with_nothing_to_fill_it(name):
    values = [NAN, None] if name == "ffill" else [None, NAN]
    assert same(getattr(Series.from_list(values), name)().to_list(), values)
    assert same(over(values, getattr(col("x"), name)()).to_list(), values)


@pytest.mark.parametrize(
    ("expr", "want"),
    [
        (col("x").shift(1), [None, HUGE + 1, 3]),
        (col("x").rolling_sum(2), [None, HUGE + 4, 8]),
        (col("x").rolling_min(2), [None, 3, 3]),
        (col("x").rolling_max(2), [None, HUGE + 1, 5]),
    ],
)
def test_an_integer_stays_an_exact_integer(expr, want):
    values = [HUGE + 1, 3, 5]
    got = over(values, expr)
    assert got.dtype == DType.INT64
    assert got.to_list() == want
    plain = DataFrame({"x": values}).with_columns(expr.alias("y"))["y"]
    assert plain.dtype == DType.INT64
    assert plain.to_list() == want


def test_the_rolling_object_gives_float64_as_pandas():
    rolling = Series.from_list([1, 2, 3]).rolling(2)
    for name in ("sum", "min", "max", "mean"):
        assert getattr(rolling, name)().dtype == DType.FLOAT64


def test_an_integer_rolling_sum_outside_its_type_is_null():
    series = Series.from_list([HUGE, HUGE, -5])
    assert series.rolling_sum(2).to_list() == [None, None, HUGE - 5]
    assert series.rolling_mean(2).to_list()[1] == float(HUGE)
    assert over([HUGE, HUGE, -5], col("x").rolling_sum(2)).to_list() == [None, None, HUGE - 5]


@pytest.mark.parametrize(
    ("dtype", "values", "want"),
    [
        (DType.INT64, [HUGE, HUGE, -5, None, 4], [HUGE, None, 2**63 - 5, 2**63 - 5, 2**63 - 1]),
        (DType.INT64, [-HUGE, -HUGE, -1, 1], [-HUGE, -(2**63), None, -(2**63)]),
        (DType.UINT64, [2**64 - 1, 1, 0], [2**64 - 1, None, None]),
    ],
)
def test_a_running_sum_past_its_type_is_the_null_of_the_group_sum(dtype, values, want):
    rows = DataFrame({"r": list(range(len(values))), "x": Series.from_list(values, dtype=dtype)})
    funcs = [("running_sum", "x", "a"), ("frame_sum", "x", None, 0, "b")]
    plan = rows.lazy().window([], ["r"], funcs)
    for got in (
        rows.window([], ["r"], funcs),
        plan.collect(),
        plan.collect(1),
        plan.memory_budget(1).collect(),
    ):
        assert got["a"].to_list() == got["b"].to_list() == want
        assert got["a"].dtype == got["b"].dtype == dtype
    grouped = [rows.head(n + 1).group_by([]).agg("sum:x") for n in range(len(values))]
    assert [g[g.columns[-1]].to_list()[0] for g in grouped] == want


RANKS = [
    ("row_number", "a"),
    ("rank", "a"),
    ("dense_rank", "a"),
    ("ntile", 3, "a"),
    ("lag", "x", 1, "a"),
    ("lead", "x", 1, "a"),
]


@pytest.mark.parametrize("mode", ["rows", "range"])
@pytest.mark.parametrize("rank", RANKS, ids=lambda rank: rank[0])
def test_a_rank_beside_a_frame_does_not_depend_on_the_budget(rank, mode):
    rows = DataFrame({"o": [i // 2 for i in range(20)], "x": [i % 5 for i in range(20)]})
    for op in ("frame_collect", "frame_sum", "frame_std"):
        for lo, hi in ((2, 0), (0, 2), (None, 0), (None, None)):
            funcs = [rank, (op, "x", lo, hi, "b", 0, mode)]
            want = rows.window([], ["o"], funcs).to_dict()
            for budget in (1, 8192):
                got = rows.lazy().memory_budget(budget).window([], ["o"], funcs).collect()
                assert got.to_dict() == want


def test_a_huge_or_infinite_value_leaves_with_its_row():
    values = [1e300, math.inf, 1.0, 2.0, 1e-3]
    assert over(values, col("x").rolling_sum(2)).to_list()[3:] == [3.0, 2.001]
    assert Series.from_list(values).rolling_mean(2).to_list()[3] == 1.5


def test_expanding_skips_a_nan_as_pandas():
    got = Series.from_list([1.0, NAN, 2.0]).expanding().sum().to_list()
    assert got == [1.0, 1.0, 3.0]


def fills(expr, names):
    for name in names:
        expr = getattr(expr, name)()
    return expr


@pytest.mark.parametrize(
    "names", [["ffill"], ["ffill", "bfill"], ["ffill", "bfill", "ffill", "bfill"]]
)
def test_a_chain_of_fills_costs_two_column_ops_for_each(names):
    chain = fills(col("x"), names)
    _, ops = split_column_ops(chain)
    assert len(ops) == 2 * len(names)

    values = [None, NAN, 2.0, NAN, None, 3.0, NAN]
    want = fills(Series.from_list(values), names).to_list()
    frame = DataFrame({"x": values})
    assert same(frame.with_columns(chain.alias("y"))["y"].to_list(), want)
    assert same(frame.lazy().with_columns(chain.alias("y")).collect()["y"].to_list(), want)
    assert same(over(values, chain).to_list(), want)


def test_a_long_chain_of_fills_stays_small():
    chain = fills(col("x") + col("y"), ["ffill", "bfill"] * 10)
    assert collect_columns(chain) == ["x", "y"]
    assert len(split_column_ops(chain)[1]) == 40
    frame = DataFrame({"x": [None, 1.0, NAN], "y": [1.0, 2.0, 3.0]})
    assert frame.with_columns(chain.alias("z"))["z"].to_list() == [3.0, 3.0, 3.0]


def test_a_fill_of_a_fill_with_over_keeps_to_the_group():
    frame = DataFrame({"k": [1, 1, 2, 2], "x": [1.0, NAN, None, 4.0]})
    step = col("x").ffill().over("k").bfill().over("k").alias("y")
    assert frame.with_columns(step)["y"].to_list() == [1.0, 1.0, 4.0, 4.0]
    assert frame.lazy().with_columns(step).collect()["y"].to_list() == [1.0, 1.0, 4.0, 4.0]


def typed(kind):
    if kind == "DURATION":
        return Series.from_list([datetime.timedelta(seconds=s) for s in (1, 0, 4, 2)])
    if kind == "BOOL":
        return Series.from_list([True, False, True, True])
    if kind == "DECIMAL128":
        pa = pytest.importorskip("pyarrow")
        cells = [Decimal(x) for x in ("1.25", "0.50", "4.00", "2.75")]
        return Series.from_arrow(pa.array(cells, type=pa.decimal128(10, 2)))
    return Series.from_list([1, 0, 4, 2]).cast(getattr(DType, kind))


SIGNED = [HUGE, HUGE, -HUGE, None, -HUGE, -HUGE, -HUGE, -1, 1, 5]
SIGNED_SUMS = [HUGE, None, HUGE, None, 0, -HUGE, -(2**63), None, -(2**63), -(2**63) + 5]
UNSIGNED = [2**63, 2**63, None, 1, 0]
UNSIGNED_SUMS = [2**63, None, None, None, None]


@pytest.mark.parametrize(
    ("dtype", "values", "want"),
    [
        (DType.INT64, SIGNED, SIGNED_SUMS),
        (DType.UINT64, UNSIGNED, UNSIGNED_SUMS),
        (DType.UINT64, [2**64 - 1, None, 0], [2**64 - 1, None, 2**64 - 1]),
    ],
)
@pytest.mark.parametrize("batch", [1, 2, 3])
def test_a_plain_cum_sum_past_its_type_is_the_null_of_one_with_over(batch, dtype, values, want):
    x = Series.from_list(values, dtype=dtype)
    frame = DataFrame({"k": [1] * len(values), "x": x})
    plain, over_k = col("x").cum_sum().alias("y"), col("x").cum_sum().over("k").alias("y")
    answers = [x.cum_sum(), x.cumsum(), frame.with_columns(plain)["y"]]
    for step in (plain, over_k):
        plan = frame.lazy().with_columns(step)
        answers += [
            plan.collect(batch)["y"],
            plan.memory_budget(1).collect(batch)["y"],
            plan.memory_budget(1 << 20).collect()["y"],
        ]
    for got in answers:
        assert got.dtype == dtype
        assert got.to_list() == want


def test_a_plain_cum_sum_of_a_duration_past_its_type_is_null():
    pa = pytest.importorskip("pyarrow")
    ticks = Series.from_arrow(pa.array([HUGE, HUGE, -HUGE], type=pa.duration("us")))
    got = ticks.cum_sum()
    assert got.dtype == ticks.dtype
    assert got.to_arrow().cast(pa.int64()).to_pylist() == [HUGE, None, HUGE]


@pytest.mark.parametrize("batch", [1, 2, 5])
@pytest.mark.parametrize("part", [[], ["k"]], ids=["whole", "groups"])
@pytest.mark.parametrize("kind", ["signed", "unsigned"])
def test_a_running_sum_in_a_budget_comes_back_into_its_type(kind, part, batch):
    signed = kind == "signed"
    values, want = (SIGNED, SIGNED_SUMS) if signed else (UNSIGNED, UNSIGNED_SUMS)
    dtype = DType.INT64 if signed else DType.UINT64
    size = len(values)
    # A window gives the sum so far at a null row, where cum_sum gives null.
    want = [
        want[i - 1] if v is None and i > 0 and want[i - 1] is not None else want[i]
        for i, v in enumerate(values)
    ]
    rows = DataFrame(
        {
            "k": [1] * size + [2] * size,
            "o": list(range(2 * size)),
            "x": Series.from_list(values + values, dtype=dtype),
        }
    )
    if not part:
        rows = rows.head(size)
    plan = rows.lazy().memory_budget(1).window(part, ["o"], [("running_sum", "x", "w")])
    got = plan.collect(batch).sort("o")["w"]
    assert got.dtype == dtype
    assert got.to_list() == (want * 2 if part else want)


KINDS = [
    "BOOL",
    "INT8",
    "UINT32",
    "INT64",
    "UINT64",
    "FLOAT16",
    "FLOAT32",
    "FLOAT64",
    "DECIMAL128",
    "DURATION",
]


@pytest.mark.parametrize("name", ["rolling_sum", "rolling_mean", "rolling_min", "rolling_max"])
@pytest.mark.parametrize("kind", KINDS)
def test_a_rolling_column_has_one_type_with_and_without_over(kind, name):
    values = typed(kind)
    want = getattr(values, name)(2)
    assert want.dtype.is_integer == (values.dtype.is_integer and name != "rolling_mean")
    frame = DataFrame({"k": [1] * 4, "x": values})
    step = getattr(col("x"), name)(2).over("k").alias("y")
    plan = frame.lazy().with_columns(step)
    for got in (frame.with_columns(step)["y"], plan.collect()["y"]):
        assert got.dtype == want.dtype
        assert got.to_list() == want.to_list()
    assert plan.schema["y"] == want.dtype


@pytest.mark.parametrize("name", ["sum", "mean", "min", "max"])
@pytest.mark.parametrize("kind", KINDS)
def test_a_pandas_rolling_group_is_float64_eager_and_lazy(kind, name):
    values = typed(kind)
    frame = DataFrame({"k": [1] * 4, "x": values})
    want = getattr(values, f"rolling_{name}")(2).to_list()
    eager = getattr(frame.groupby("k").rolling(2), name)()["x"]
    lazy = getattr(frame.lazy().group_by("k").rolling(2), name)().collect()["x"]
    for got in (eager, lazy):
        assert got.dtype == DType.FLOAT64
        assert got.to_list() == want


def test_an_expanding_sum_past_its_type_is_null_and_its_mean_a_number():
    window = Series.from_list([None, HUGE, None, HUGE, -HUGE, None, 5]).expanding()
    assert window.sum().to_list() == [None, HUGE, HUGE, None, HUGE, HUGE, HUGE + 5]
    first, *means = window.mean().to_list()
    assert first is None
    assert means == pytest.approx([HUGE, HUGE, HUGE, HUGE / 3, HUGE / 3, (HUGE + 5) / 4], rel=1e-12)
    dense = Series.from_list([HUGE, HUGE, 1]).expanding().sum()
    assert dense.to_list() == [HUGE, None, None]
    half, one = (datetime.timedelta(microseconds=n) for n in (HUGE, 1))
    spans = Series.from_list([half, None, half, one, -half]).expanding().sum()
    assert spans.to_list() == [half, half, None, None, half + one]
