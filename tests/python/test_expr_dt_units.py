# SPDX-License-Identifier: MIT
"""Expr ``dt`` ops read the unit of the column they run on, as the Series ones
do: date64 counts milliseconds, a timestamp its own unit."""

import datetime as dtm
import operator

import pytest

import dftracer.utils as dft
from dftracer.utils import dftracer_utils_ext as ext
from dftracer.utils._enums import DType

pytest.importorskip("dftracer.utils.dftracer_utils_ext")

MS_PER_DAY = 86_400_000


def _date64():
    ints = dft.Series([0, 365 * MS_PER_DAY, None, -1, 400 * MS_PER_DAY + 5000], name="x")
    return ext._series_retype(ints, int(DType.DATE64), 1, "")


def _timestamp(unit_code, per_second):
    secs = [0, 365 * 86400, None, -1, 1_700_000_000]
    ints = dft.Series([None if v is None else v * per_second for v in secs], name="x")
    return ext._series_retype(ints, int(DType.TIMESTAMP), unit_code, "")


def _date32():
    ints = dft.Series([0, 365, None, -1, 400], name="x").astype(DType.INT32)
    return ext._series_retype(ints, int(DType.DATE32), 0, "")


COLUMNS = {
    "date64": _date64,
    "timestamp_s": lambda: _timestamp(0, 1),
    "timestamp_ms": lambda: _timestamp(1, 1_000),
    "timestamp_us": lambda: _timestamp(2, 1_000_000),
    "timestamp_ns": lambda: _timestamp(3, 1_000_000_000),
}


@pytest.mark.parametrize("name", COLUMNS)
@pytest.mark.parametrize("rule", ["1h", "1d", "30min"])
def test_expr_round_and_truncate_match_the_series_ones(name, rule):
    s = COLUMNS[name]()
    frame = dft.DataFrame({"x": s})
    for expr_name, series_name in (("truncate", "floor"), ("round", "round")):
        got = getattr(dft.col("x").dt, expr_name)(rule).apply(frame)
        want = getattr(s.dt, series_name)(rule)
        assert got.to_list() == want.to_list(), (name, rule, expr_name)


def test_a_date64_column_one_year_after_the_epoch_stays_on_that_day():
    frame = dft.DataFrame({"x": _date64()})
    got = dft.col("x").dt.round("1h").apply(frame).to_list()
    assert got[1] == dtm.date(1971, 1, 1)


@pytest.mark.parametrize("name", [*COLUMNS, "date32"])
def test_expr_parts_match_the_series_ones(name):
    s = _date32() if name == "date32" else COLUMNS[name]()
    frame = dft.DataFrame({"x": s})
    for part in ("year", "month", "day", "hour", "minute", "second", "quarter"):
        got = getattr(dft.col("x").dt, part)().apply(frame).to_list()
        assert got == getattr(s.dt, part).to_list(), (name, part)
    got = dft.col("x").dt.strftime("%Y-%m-%d %H:%M:%S").apply(frame).to_list()
    assert got == s.dt.strftime("%Y-%m-%d %H:%M:%S").to_list()


def test_the_lazy_plan_rounds_a_date64_column_like_the_eager_one():
    frame = dft.DataFrame({"x": _date64()})
    eager = dft.col("x").dt.round("1h").apply(frame).to_list()
    lazy = frame.lazy().with_column("y", dft.col("x").dt.round("1h")).collect()["y"].to_list()
    assert lazy == eager


def _retype(values, kind, unit_code=0, zone=""):
    ints = dft.Series(values, name="x")
    if kind in (DType.DATE32, DType.TIME32):
        ints = ints.astype(DType.INT32)
    return ext._series_retype(ints, int(kind), unit_code, zone)


# Each pair holds the same kind of time: below, equal, above, a null.
TIME_PAIRS = {
    "one_unit": lambda: (
        _retype([1, 2, 3, 4], DType.TIMESTAMP, 1),
        _retype([2, 2, 2, None], DType.TIMESTAMP, 1),
    ),
    "two_units": lambda: (
        _retype([1500, 2000, 2500, 4], DType.TIMESTAMP, 1),
        _retype([2, 2, 2, None], DType.TIMESTAMP, 0),
    ),
    "two_zones": lambda: (
        _retype([1500, 2000, 2500, 4], DType.TIMESTAMP, 1, "UTC"),
        _retype([2, 2, 2, None], DType.TIMESTAMP, 0, "America/New_York"),
    ),
    "dates": lambda: (_retype([1, 2, 3, 4], DType.DATE32), _retype([2, 2, 2, None], DType.DATE32)),
    "date_and_moment": lambda: (
        _retype([1, 2, 3, 4], DType.DATE32),
        _retype([2 * MS_PER_DAY, 2 * MS_PER_DAY, 2 * MS_PER_DAY, None], DType.TIMESTAMP, 1),
    ),
    "durations": lambda: (
        _retype([1500, 2000, 2500, 4], DType.DURATION, 1),
        _retype([2, 2, 2, None], DType.DURATION, 0),
    ),
    "times_of_day": lambda: (
        _retype([1500, 2000, 2500, 4], DType.TIME32, 1),
        _retype([2_000_000, 2_000_000, 2_000_000, None], DType.TIME64, 2),
    ),
}

COMPARES = {
    "lt": (operator.lt, [True, False, False, None]),
    "le": (operator.le, [True, True, False, None]),
    "gt": (operator.gt, [False, False, True, None]),
    "ge": (operator.ge, [False, True, True, None]),
    "eq": (operator.eq, [False, True, False, None]),
    "ne": (operator.ne, [True, False, True, None]),
}


@pytest.mark.parametrize("name", TIME_PAIRS)
@pytest.mark.parametrize("op", COMPARES)
def test_an_expression_compares_two_columns_of_times_as_the_series_does(name, op):
    compare, want = COMPARES[op]
    a, b = TIME_PAIRS[name]()
    frame = dft.DataFrame({"r": [0, 1, 2, 3], "g": [0, 0, 1, 1], "a": a, "b": b})
    expr = compare(dft.col("a"), dft.col("b"))
    kept = [i for i, w in enumerate(want) if w]
    assert compare(a, b).to_list() == want
    assert expr.apply(frame).to_list() == want
    lazy = frame.lazy()
    assert lazy.with_column("x", expr).collect()["x"].to_list() == want
    assert lazy.with_column("x", expr).memory_budget(65536).collect(1)["x"].to_list() == want
    assert frame.filter(expr)["r"].to_list() == kept
    assert lazy.filter(expr).collect()["r"].to_list() == kept
    counts = {g: sum(1 for i in kept if i // 2 == g) for g in (0, 1)}
    agg = expr.cast("int64").sum().alias("n")
    for out in (frame.group_by("g").agg(agg), lazy.group_by("g").agg(agg).collect()):
        assert dict(zip(out["g"], out["n"])) == counts


def test_an_expression_refuses_two_kinds_of_time():
    frame = dft.DataFrame(
        {"a": _retype([1, 2], DType.TIMESTAMP, 1), "b": _retype([1, 2], DType.DURATION, 1)}
    )
    with pytest.raises(ValueError, match="no ordering"):
        (dft.col("a") < dft.col("b")).apply(frame)


KINDS_OF_TIME = {
    "moment": lambda: _retype([1, 2], DType.TIMESTAMP, 2),
    "date": lambda: _retype([1, 2], DType.DATE32),
    "duration": lambda: _retype([1, 2], DType.DURATION, 2),
    "time_of_day": lambda: _retype([1, 2], DType.TIME64, 2),
}


@pytest.mark.parametrize("op", COMPARES)
@pytest.mark.parametrize(
    ("left", "right"),
    [
        ("moment", "duration"),
        ("duration", "moment"),
        ("date", "duration"),
        ("time_of_day", "moment"),
        ("duration", "time_of_day"),
    ],
)
def test_two_kinds_of_time_raise_one_error_on_every_route(left, right, op):
    compare, _ = COMPARES[op]
    code = {"gt": 0, "ge": 1, "lt": 2, "le": 3, "eq": 4, "ne": 5}[op]
    a, b = KINDS_OF_TIME[left](), KINDS_OF_TIME[right]()
    frame = dft.DataFrame({"a": a, "b": b})
    expr = compare(dft.col("a"), dft.col("b"))
    said = set()
    for run in (
        lambda: compare(a, b),
        lambda: a.compare_series(b, code),
        lambda: expr.apply(frame),
        lambda: frame.filter(expr),
        lambda: frame.lazy().filter(expr).collect(),
        lambda: frame.lazy().with_column("m", expr).collect(),
    ):
        with pytest.raises(ValueError, match="compare of .* has no ordering") as raised:
            run()
        said.add(str(raised.value))
    assert len(said) == 1


def test_a_moment_still_compares_with_its_ticks_on_a_series():
    a, ticks = KINDS_OF_TIME["moment"](), dft.Series([1, 3])
    assert (a == ticks).to_list() == [True, False]
    assert (a < ticks).to_list() == [False, True]


EVAL_COMPARES = {"lt": "<", "le": "<=", "gt": ">", "ge": ">=", "eq": "==", "ne": "!="}


@pytest.mark.parametrize("name", TIME_PAIRS)
@pytest.mark.parametrize("op", COMPARES)
def test_eval_compares_two_columns_of_times_as_the_series_does(name, op):
    want = COMPARES[op][1]
    a, b = TIME_PAIRS[name]()
    frame = dft.DataFrame({"r": [0, 1, 2, 3], "a": a, "b": b})
    text = f"a {EVAL_COMPARES[op]} b"
    assert frame.eval(text).to_list() == want
    assert frame.query(text)["r"].to_list() == [i for i, w in enumerate(want) if w]


@pytest.mark.parametrize("op", COMPARES)
def test_eval_refuses_two_kinds_of_time(op):
    frame = dft.DataFrame({name: make() for name, make in KINDS_OF_TIME.items()})
    for left, right in (("moment", "duration"), ("date", "duration"), ("time_of_day", "moment")):
        text = f"{left} {EVAL_COMPARES[op]} {right}"
        for run in (frame.eval, frame.query):
            with pytest.raises(ValueError, match="compare of .* has no ordering"):
                run(text)


def test_eval_compares_values_whose_difference_passes_64_bits():
    top, least = 2**63 - 1, -(2**63)
    times = dft.DataFrame(
        {"a": _retype([top, -1], DType.TIMESTAMP), "b": _retype([-1, top], DType.TIMESTAMP)}
    )
    whole = dft.DataFrame({"a": [top, least], "b": [-1, 1]})
    mixed = dft.DataFrame({"a": dft.Series([2**64 - 1, 1], dtype=DType.UINT64), "b": [-1, 1]})
    for frame, want in ((times, [True, False]), (whole, [True, False]), (mixed, [True, False])):
        assert frame.eval("a > b").to_list() == want
        assert frame.eval("a <= b").to_list() == [not w for w in want]
        assert frame.query("a > b").height == 1
    assert mixed.eval("a == b").to_list() == [False, True]
    assert whole["a"].apply(lambda v: 1 if v > -1 else 0).to_list() == [1, 0]


def _matches(column, values):
    """The rows ``is_in`` keeps on each route."""
    frame = dft.DataFrame({"r": list(range(len(column))), "a": column})
    expr = dft.col("a").is_in(values)
    masks = [
        column.is_in(values).to_list(),
        expr.apply(frame).to_list(),
        frame.lazy().with_column("m", expr).collect()["m"].to_list(),
        [not v if v is not None else None for v in dft.col("a").not_in(values).apply(frame)],
    ]
    kept = [
        frame.filter(expr)["r"].to_list(),
        frame.lazy().filter(expr).collect()["r"].to_list(),
        frame.lazy().filter(expr).memory_budget(65536).collect(1)["r"].to_list(),
    ]
    assert all(m == masks[0] for m in masks), masks
    assert all(k == [i for i, v in enumerate(masks[0]) if v] for k in kept), kept
    return masks[0]


@pytest.mark.parametrize(
    ("column", "values"),
    [
        ((DType.TIMESTAMP, 1), (DType.TIMESTAMP, 0)),
        ((DType.DURATION, 1), (DType.DURATION, 0)),
        ((DType.TIME32, 1), (DType.TIME64, 2)),
    ],
)
def test_is_in_matches_two_units_of_one_kind_as_times(column, values):
    held = _retype([1000, 1500, 2, 2000], *column)
    ticks = {0: [1, 2], 2: [1_000_000, 2_000_000]}[values[1]]
    assert _matches(held, _retype(ticks, *values)) == [True, False, False, True]


def test_is_in_takes_python_times():
    held = _retype([1000, 1500, 2000], DType.TIMESTAMP, 1)
    assert _matches(held, [dtm.datetime(1970, 1, 1, 0, 0, 1)]) == [True, False, False]
    held = _retype([1000, 1500, 2000], DType.DURATION, 1)
    assert _matches(held, [dtm.timedelta(seconds=1.5)]) == [False, True, False]


@pytest.mark.parametrize(
    ("left", "right"), [("moment", "duration"), ("duration", "moment"), ("date", "duration")]
)
def test_is_in_refuses_two_kinds_of_time_on_every_route(left, right):
    a, values = KINDS_OF_TIME[left](), KINDS_OF_TIME[right]()
    frame = dft.DataFrame({"a": a})
    expr = dft.col("a").is_in(values)
    for run in (
        lambda: a.is_in(values),
        lambda: expr.apply(frame),
        lambda: frame.filter(expr),
        lambda: frame.lazy().filter(expr).collect(),
        lambda: frame.lazy().with_column("m", expr).collect(),
    ):
        with pytest.raises(ValueError, match="compare of .* has no ordering"):
            run()


def test_is_in_takes_a_time_that_no_python_object_holds():
    far = 2**62
    held = _retype([far, 1], DType.TIMESTAMP)
    assert _matches(held, _retype([far], DType.TIMESTAMP)) == [True, False]
    frame = dft.DataFrame({"a": held})
    assert frame.eval("a.isin(@b)", local_dict={"b": held.head(1)}).to_list() == [True, False]


DAY = dtm.datetime(2024, 1, 1)
_HOLD_A_DAY = {
    "list": lambda pd, np: [DAY],
    "tuple": lambda pd, np: (DAY,),
    "set": lambda pd, np: {DAY},
    "list_with_none": lambda pd, np: [DAY, None],
    "list_with_nat": lambda pd, np: [DAY, pd.NaT],
    "timestamps": lambda pd, np: [pd.Timestamp(DAY)],
    "datetime64s": lambda pd, np: [np.datetime64(DAY, "ns")],
    "numpy": lambda pd, np: np.array([DAY], "datetime64[ns]"),
    "numpy_us": lambda pd, np: np.array([DAY], "datetime64[us]"),
    "pandas": lambda pd, np: pd.Series([pd.Timestamp(DAY)], index=[7]),
    "pandas_with_null": lambda pd, np: pd.to_datetime(pd.Series([DAY, None])),
    "index": lambda pd, np: pd.DatetimeIndex([DAY]),
    "ours": lambda pd, np: dft.Series.from_list([DAY]),
    "ours_with_null": lambda pd, np: dft.Series.from_list([DAY, None]),
}


@pytest.mark.parametrize("name", _HOLD_A_DAY)
def test_eval_isin_takes_times_as_pandas_does(name):
    pd, np = pytest.importorskip("pandas"), pytest.importorskip("numpy")
    theirs = pd.DataFrame(
        {
            "a": pd.to_datetime(pd.Series([DAY, dtm.datetime(2024, 1, 2), None])),
            "n": pd.array([1, 2, None], "Int64"),
            "s": ["x", "y", None],
        }
    )
    ours = dft.DataFrame.from_pandas(theirs)
    held = _HOLD_A_DAY[name](pd, np)
    given = pd.Series(held.to_list()) if isinstance(held, dft.Series) else held
    for text in ("a.isin(@b)", "a in @b", "a not in @b", "n.isin(@b)", "n not in @b"):
        want = theirs.eval(text, engine="python", local_dict={"b": given}).tolist()
        assert ours.eval(text, local_dict={"b": held}).to_list() == want, text
    for text in ("a in @b", "a not in @b"):
        want = theirs.query(text, engine="python", local_dict={"b": given}).index.tolist()
        assert ours.query(text, local_dict={"b": held})["n"].to_list() == [
            theirs["n"][i] if i < 2 else None for i in want
        ]
    assert ours.eval("s.isin(@b)", local_dict={"b": held}).to_list()[:2] == [False, False]
    one = {"t": DAY}
    assert ours.eval("a.isin([@t])", local_dict=one).to_list() == [True, False, False]
    assert ours.query("1 in [@t]", local_dict=one).height == 0
    assert ours.query("1 in @b", local_dict={"b": [DAY]}).height == 0


def test_eval_isin_takes_timedeltas_and_refuses_another_kind_of_time():
    span = dtm.timedelta(seconds=1)
    frame = dft.DataFrame(
        {"a": _retype([1, 2], DType.DURATION), "t": _retype([1, 2], DType.TIMESTAMP)}
    )
    assert frame.eval("a.isin(@b)", local_dict={"b": [span]}).to_list() == [True, False]
    with pytest.raises(ValueError, match="compare of .* has no ordering"):
        frame.eval("t.isin(@b)", local_dict={"b": [span]})
    with pytest.raises(ValueError):
        frame.eval("t.isin(@b)", local_dict={"b": [DAY, 1]})


@pytest.mark.parametrize(
    ("column", "values"),
    [
        ([1, 2, None], [1, 5]),
        ([1, 2, None], [1, None]),
        ([1.5, 2.0, None], [1.5]),
        (["x", "y", None], ["x"]),
        (["x", "y", None], ["x", None]),
        ([True, False, None], [True]),
    ],
)
def test_eval_isin_takes_a_series_as_its_list(column, values):
    frame = dft.DataFrame({"a": column})
    for text in ("a.isin(@b)", "a in @b", "a not in @b"):
        listed = frame.eval(text, local_dict={"b": values}).to_list()
        assert frame.eval(text, local_dict={"b": dft.Series(values)}).to_list() == listed
    assert frame.eval("a.isin(@b)", local_dict={"b": dft.Series(values)}).to_list()[0] is True
