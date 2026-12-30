# SPDX-License-Identifier: MIT
"""``Series.apply`` / ``map`` and ``DataFrame.apply`` over a Python function:
the trace tier runs in the engine with no warning, a ``@jit.series`` /
``@jit.op`` function runs through its own path, and anything else runs in
Python with a warning naming the reason."""

import logging
import math
from concurrent.futures import ThreadPoolExecutor
from pathlib import PurePosixPath

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, Series, col, jit  # noqa: E402
from dftracer.utils._apply import Row  # noqa: E402
from dftracer.utils._jit_op import op  # noqa: E402


def _lst(s):
    return s.to_arrow().to_pylist()


def _dict(df):
    return df.to_arrow().to_pydict()


def test_series_apply_traces_an_expression_body(caplog):
    s = Series([1, 2, 3, None])
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        out = s.apply(lambda x: x * 2 + 1)
    assert _lst(out) == [3, 5, 7, None]
    assert caplog.records == []
    assert _lst(s.map(lambda x: x > 1)) == [False, True, True, None]
    assert _lst(s.apply(lambda x: x.clip(2, 2))) == [2, 2, 2, None]


def test_series_apply_compiles_control_flow(caplog):
    s = Series([1, 2, 3, None])
    THRESHOLD = 1  # noqa: N806 - a closure constant the transpiler inlines

    def branchy(x):
        return x if x > THRESHOLD else -x

    def staged(x):
        """Statements, elif, a local, min/max/abs and math."""
        y = x * 10
        if y < 15:
            return abs(y - 100)
        elif y < 25:
            return min(y, 22) + max(y, 0)
        return math.floor(y / 4)

    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(s.apply(branchy)) == [-1, 2, 3, None]
        assert _lst(s.apply(staged)) == [90, 40, 7, None]
        assert _lst(s.apply(lambda x: 1 if x >= 2 and x < 3 else 0)) == [0, 1, 0, None]
        assert _lst(s.apply(lambda x: x in (1, 3))) == [True, False, True, None]
        assert _lst(s.map(lambda x: 5 > x)) == [True, True, True, None]
    assert caplog.records == []

    def helper(v, k):
        return v * k if v > 0 else -v

    def outer(x):
        return helper(x, 3) + helper(-x, 2)

    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        # Python floor / mod semantics on negatives, ints stay ints.
        neg = Series([7, -7, 6, None])
        assert _lst(neg.apply(lambda x: x // 2)) == [3, -4, 3, None]
        assert _lst(neg.apply(lambda x: x % 3)) == [1, 2, 0, None]
        assert _lst(neg.apply(lambda x: x % -3)) == [-2, -1, 0, None]
        assert _lst(neg.apply(lambda x: x**2)) == [49, 49, 36, None]
        assert _lst(neg.apply(lambda x: x**0)) == [1, 1, 1, None]
        assert _lst(Series([4.0, 9.0]).apply(lambda x: x**0.5)) == [2.0, 3.0]
        assert _lst(Series([7.5]).apply(lambda x: x // 2)) == [3.0]
        # A call to another plain function is inlined.
        assert _lst(s.apply(outer)) == [4, 8, 12, None]
        assert _lst(s.apply(lambda x: max(x, 2, 0) + min(x, 1, 5))) == [3, 3, 4, None]
    assert caplog.records == []

    names = Series(["read", "Write", "fsync"])
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(names.apply(lambda n: 1 if n.lower().startswith("w") else 0)) == [0, 1, 0]
        assert _lst(names.apply(lambda n: "ea" in n)) == [True, False, False]
    assert caplog.records == []


def test_series_apply_falls_back_with_a_warning(caplog):
    s = Series([1, 2, 3, None])

    def loops(x):
        total = 0
        for _ in range(x):
            total += 2
        return total

    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        out = s.apply(loops)
    assert _lst(out) == [2, 4, 6, None]
    assert len(caplog.records) == 1
    msg = caplog.records[0].getMessage()
    assert "loops" in msg and "Python" in msg and "per element" in msg
    assert "not compilable" in msg and "For" in msg

    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        out = s.apply(lambda x: str(x) + "!")
    assert _lst(out) == ["1!", "2!", "3!", None]


def test_series_apply_accepts_jit_functions(caplog):
    @jit.series(module="test_apply_mod")
    def tripled(x):
        return x * 3

    @op
    def plus10(x: jit.i64) -> jit.i64:
        return x + 10

    s = Series([1, 2, 3])
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(s.apply(tripled)) == [3, 6, 9]
        assert _lst(s.apply(plus10)) == [11, 12, 13]
    assert caplog.records == []


def test_dataframe_apply_per_column_and_per_row(caplog):
    df = DataFrame({"a": [1, 2, 3], "b": [10, 20, 30]})
    assert _dict(df.apply(lambda s: s * 2)) == {"a": [2, 4, 6], "b": [20, 40, 60]}
    assert _dict(df.apply(lambda s: s.sum())) == {"a": [6], "b": [60]}
    assert _lst(df.apply(col("a") + col("b"))) == [11, 22, 33]
    with pytest.raises(TypeError):
        df.apply(lambda s: s.sum() if s.sum() > 10 else s)

    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        traced = df.apply(lambda r: r["a"] + r.b * 2, axis=1)
    assert _lst(traced) == [21, 42, 63]
    assert caplog.records == []

    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        compiled = df.apply(lambda r: r["a"] if r["b"] > 15 else r.b, axis=1)
    assert _lst(compiled) == [10, 2, 3]
    assert caplog.records == []

    # A generator over expressions still traces: sum() is just repeated +.
    assert _lst(df.apply(lambda r: sum(v for v in [r["a"], r["b"]]), axis=1)) == [11, 22, 33]

    def python_only(r):
        return f"{r['a']}-{r['b']}"

    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        slow = df.apply(python_only, axis=1)
    assert _lst(slow) == ["1-10", "2-20", "3-30"]
    assert len(caplog.records) == 1
    assert "per row" in caplog.records[0].getMessage()

    with pytest.raises(KeyError):
        df.apply(lambda r: r["nope"], axis=1)
    with pytest.raises(ValueError):
        df.apply(lambda r: r, axis=2)


def test_apply_lowers_is_none_to_the_null_mask(caplog):
    # `is` cannot be traced (Python never hands it to the tracer object), so
    # the source lowering reads `x is None` as the null mask; a traced form
    # would have folded it to False and silently taken the else arm.
    df = DataFrame({"a": [1, None, 2], "b": [10, 20, 30]})

    def is_missing(r):
        return r["a"] is None

    def fill_from_b(r):
        return r["b"] if r["a"] is None else r["a"]

    def present_and_big(r):
        return r["a"] is not None and r["a"] > 1

    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(df.apply(is_missing, axis=1)) == [False, True, False]
        assert _lst(df.apply(fill_from_b, axis=1)) == [1, 20, 2]
        assert _lst(df.apply(present_and_big, axis=1)) == [False, False, True]
        assert _lst(df.apply(lambda r: None is r["a"], axis=1)) == [False, True, False]
    assert caplog.records == []

    # Series.apply keeps its rule: a null element maps to a null result.
    def not_missing(x):
        return x is not None

    assert _lst(df["a"].apply(not_missing)) == [True, None, True]
    # `is` against anything but None has no engine form: the Python tier.
    sentinel = object()
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(df["a"].apply(lambda x: x is sentinel)) == [False, None, False]
    assert len(caplog.records) == 1
    assert "None only" in caplog.records[0].getMessage()


def test_select_expressions():
    from dftracer.utils._expr import if_else, when

    df = DataFrame({"a": [1, 5, None, 9], "s": ["x", "y", "z", "w"]})
    assert _lst(df.apply(when(col("a") > 2).then(col("a")).otherwise(0))) == [0, 5, 0, 9]
    assert _lst(df.apply(if_else(col("a") > 2, 1.5, 0))) == [0.0, 1.5, 0.0, 1.5]
    assert _lst(df.apply(col("a").where(col("a") > 2, -1))) == [-1, 5, -1, 9]
    assert _lst(df.apply(col("a").mask(col("a") > 2, -1))) == [1, -1, None, -1]
    assert _lst(df.apply(when(col("a") > 2).then(col("s")).otherwise(col("s").upper()))) == [
        "X",
        "y",
        "Z",
        "w",
    ]
    lazy = df.lazy().with_column("big", when(col("a") > 2).then(1).otherwise(0)).collect()
    assert _dict(lazy)["big"] == [0, 1, 0, 1]

    s = df["a"]
    assert _lst(s.where(s > 2, -1)) == [-1, 5, -1, 9]
    assert _lst(s.where(s > 2, 0.5)) == [0.5, 5.0, 0.5, 9.0]
    # A null condition takes other, as pandas Int64 does.
    assert _lst(s.mask(s > 2, -1)) == [1, -1, -1, -1]
    assert _lst(s.where(s > 2, Series([7, 7, 7, 7]))) == [7, 5, 7, 9]
    with pytest.raises(ValueError):
        s.where(s > 2, Series([1.0, 2.0, 3.0, 4.0]))


@pytest.mark.parametrize(
    "func",
    [
        lambda x: x // 0,
        lambda x: x % 0,
        lambda x: x / 0,
        lambda x: 7 // x,
        lambda x: 7 % x,
        lambda x: 1 / x,
        lambda x: 7 // x if x < 5 else 0,
        lambda x: (x + 1) // (x - x),
    ],
)
@pytest.mark.parametrize("values", [[3, 0, None], [3.0, 0.0, None]])
def test_a_function_that_divides_by_zero_raises_as_python(func, values):
    with pytest.raises(ZeroDivisionError):
        Series(values).apply(func)


def test_a_visible_def_that_divides_by_zero_raises_as_python():
    def f(x):
        return x // 0

    for run in (Series([7]).apply, Series([7]).map):
        with pytest.raises(ZeroDivisionError):
            run(f)
    assert _lst(Series([None, None]).cast("int64").apply(f)) == [None, None]


def test_a_guarded_division_stays_in_the_engine(caplog):
    s = Series([3, 0, None, -2])
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(s.apply(lambda x: 7 // x if x != 0 else -1)) == [2, -1, None, -4]
        assert _lst(s.apply(lambda x: 7 // x if x else -1)) == [2, -1, None, -4]
        assert _lst(s.apply(lambda x: -1 if x == 0 else 7 % x)) == [1, -1, None, -1]
    assert caplog.records == []


def test_a_row_function_that_divides_whole_numbers_by_zero_raises_as_python():
    df = DataFrame({"a": [7, 8], "b": [2, 0]})
    for func in (lambda r: r["a"] // r["b"], lambda r: r["a"] % r["b"], lambda r: r["a"] // 0):
        with pytest.raises(ZeroDivisionError):
            df.apply(func, axis=1)
    guarded = df.apply(lambda r: r["a"] // r["b"] if r["b"] else -1, axis=1)
    assert _lst(guarded) == [3, -1]


def test_a_jit_function_and_an_expression_keep_a_null_by_zero():
    @jit.series
    def f(x):
        return x // 0

    s = Series([7, None])
    assert _lst(s.apply(f)) == [None, None]
    assert _lst((col("x") // 0).apply(DataFrame({"x": s}))) == [None, None]


@pytest.mark.parametrize(
    "values",
    [
        [1, 0, None, -3],
        [1.5, 0.0, -0.0, float("nan")],
        ["a", "", None],
        [True, False, None],
    ],
)
def test_a_condition_that_is_a_value_reads_as_python_reads_it(values):
    def f(v):
        return 1 if v else 0

    def g(v):
        return 1 if not v else 0

    s = Series(values)
    for func in (f, g):
        want = [None if v is None else func(v) for v in values]
        assert _lst(s.apply(func)) == want


def _apply_both(frame, func, caplog, *, engine):
    """The answer or the error type of ``func`` per row, as Python gives it,
    and whether the engine ran it."""
    names = frame.columns
    rows = [Row(dict(zip(names, r))) for r in zip(*(frame[c].to_list() for c in names))]

    def outcome(run):
        try:
            return run()
        except ZeroDivisionError:
            return "by zero"

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        got = outcome(lambda: _lst(frame.apply(func, axis=1)))
    assert got == outcome(lambda: [func(r) for r in rows])
    assert (caplog.records == []) == engine


SKIPPED_RIGHT_SIDES = [
    lambda v: (v.x != 0 and 7 // v.x > 1) or 1 // (v.y + 1) > 0,
    lambda v: v.x != 0 and 7 // v.x > 1,
    lambda v: v.x == 0 or 7 // v.x > 1,
    lambda v: not (v.x == 0 or 7 % v.x > 1),
    lambda v: not (v.x != 0) or 7 // v.x > 1,
    lambda v: v.x != 0 and (v.y == 0 or 7 // v.y > v.x // v.x),
    lambda v: 1 if v.x != 0 and v.y // v.x == 0 else 2,
    lambda v: v.x > 0 and v.y > 0 and v.y // v.x > 0,
]
RUN_RIGHT_SIDES = [
    lambda v: v.x == 0 and 7 // v.x > 1,
    lambda v: v.x != 0 or 7 // v.x > 1,
    lambda v: not (v.x != 0) and 7 // v.x > 1,
    lambda v: (v.x != 0 and 7 // v.x > 1) or 1 // v.y > 0,
    lambda v: 7 // v.x > 1 and v.x != 0,
]


@pytest.mark.parametrize("func", SKIPPED_RIGHT_SIDES)
def test_a_right_side_that_python_skips_stays_in_the_engine(func, caplog):
    _apply_both(DataFrame({"x": [0, 2, 0], "y": [0, 0, 5]}), func, caplog, engine=True)


@pytest.mark.parametrize("func", RUN_RIGHT_SIDES)
def test_a_right_side_that_python_runs_raises_by_zero(func, caplog):
    _apply_both(DataFrame({"x": [0, 2, 0], "y": [0, 0, 5]}), func, caplog, engine=False)


def test_a_missing_left_side_skips_as_python_reads_none(caplog):
    frame = DataFrame({"x": Series([None, 1]), "y": [0, 3]})
    for func in (
        lambda v: v.x != 0 and 7 // v.y > 1,
        lambda v: v.x == 0 or 7 // v.y > 1,
        lambda v: not (v.x == 0) and 7 // v.y > 1,
    ):
        with pytest.raises(ZeroDivisionError):
            frame.apply(func, axis=1)
    kept = frame.apply(lambda v: 1 if v.x == 0 and 7 // v.y > 1 else 2, axis=1)
    assert _lst(kept) == [2, 2]
    assert _lst(frame.apply(lambda v: 1 if v.x != 0 or 7 // v.y > 1 else 2, axis=1))[1] == 1


def test_a_series_function_skips_the_right_side_as_python(caplog):
    s = Series([0, 2, None])
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(s.apply(lambda v: v != 0 and 7 // v > 1)) == [False, True, None]
        assert _lst(s.apply(lambda v: v == 0 or 7 / v > 1)) == [True, True, None]
    assert caplog.records == []
    with pytest.raises(ZeroDivisionError):
        s.apply(lambda v: v == 0 and 7 // v > 1)
    with pytest.raises(ZeroDivisionError):
        s.apply(lambda v: (v != 0) & (7 // v > 1))


def test_an_assignment_that_divides_by_zero_raises_though_no_branch_reads_it(caplog):
    def always(v):
        a = 7 // v
        return a if v != 0 else 0

    def guarded(v):
        if v != 0:
            a = 7 // v
            return a
        b = v + 1
        return b

    with pytest.raises(ZeroDivisionError):
        Series([0, 2]).apply(always)
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(Series([0, 2]).apply(guarded)) == [1, 3]
        assert _lst(Series([1, 2]).apply(always)) == [7, 3]
    assert caplog.records == []


def _constant_divisor(v):
    a = 2
    return v // a


def _constant_dividend(v):
    a = 7
    return a // v


def _constants_of_constants(v):
    a = 2
    b = a + 1
    return (v + b) % -a


def _constant_test(v):
    a = 2
    return 1 if a == v or 7 // v > 1 else 0


def _constant_zero_not_reached(v):
    a = 0
    return v // a if v > 5 else v


@pytest.mark.parametrize(
    "func",
    [
        _constant_divisor,
        _constant_dividend,
        _constants_of_constants,
        _constant_test,
        _constant_zero_not_reached,
    ],
)
def test_a_constant_name_divides_in_the_engine(func, caplog):
    def row(r):
        return func(r.v)

    values = [1, 2, 5]
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(Series(values).apply(func)) == [func(v) for v in values]
        assert _lst(DataFrame({"v": values}).apply(row, axis=1)) == [func(v) for v in values]
    assert caplog.records == []


def test_an_assigned_division_that_no_line_reads_raises_as_python(caplog):
    def by_row(v):
        a = 7 // v  # noqa: F841
        return v + 1

    def by_constant(v):
        a = 0
        b = 7 / a  # noqa: F841
        return v

    def of_frame(r):
        a = 7 // r.v  # noqa: F841
        return r.v + 1

    for func, s in ((by_row, Series([0, 1])), (by_constant, Series([1, 2]))):
        with pytest.raises(ZeroDivisionError):
            s.apply(func)
    with pytest.raises(ZeroDivisionError):
        DataFrame({"v": [0, 1]}).apply(of_frame, axis=1)
    assert _lst(Series([None, None], dtype="int64").apply(by_constant)) == [None, None]
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(Series([1, 2]).apply(by_row)) == [2, 3]
    assert caplog.records == []


_ROOT = PurePosixPath("/data")
_SCALE = 2.0


def test_an_assigned_division_of_constants_or_floats_stays_a_trace(caplog):
    def path_and_ratio(r):
        path = _ROOT / "a"
        return 1 / r.x if path.name else 0

    def root(v):
        a = v / _SCALE
        return a.sqrt()

    def annotated(r):
        a: float = r.x / _SCALE
        return a + 1.0

    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(DataFrame({"x": [0, 2]}).apply(path_and_ratio, axis=1)) == [math.inf, 0.5]
        assert _lst(Series([8.0, 2.0]).apply(root)) == [2.0, 1.0]
        assert _lst(DataFrame({"x": Series([None, 2])}).apply(annotated, axis=1)) == [None, 2.0]
    assert caplog.records == []


def _alone_on_a_line(v):
    7 // v
    return v + 1


def _in_an_unread_item(v):
    return (7 // v, v + 1)[1]


def _in_a_called_function(v):
    return _alone_on_a_line(v)


def _second(a, b):
    return b


def _in_an_unread_argument(v):
    return _second(7 // v, v // 2)


@pytest.mark.parametrize(
    "func", [_alone_on_a_line, _in_an_unread_item, _in_a_called_function, _in_an_unread_argument]
)
def test_a_division_that_the_result_does_not_hold_raises_by_zero(func):
    with pytest.raises(ZeroDivisionError):
        Series([0, 2]).apply(func)
    with pytest.raises(ZeroDivisionError):
        DataFrame({"v": [0, 2]}).apply(lambda r: func(r.v), axis=1)
    assert _lst(Series([1, 2]).apply(func)) == [func(1), func(2)]


@pytest.mark.parametrize(
    "func",
    [
        lambda v: _second(7 // v, v) if v != 0 else 0,
        lambda v: v != 0 and _second(7 // v, v) > 1,
        lambda v: v == 0 or _second(7 // v, v) > 1,
        lambda v: False and _second(7 // v, v) > 1,
        lambda v: True or _second(7 // v, v) > 1,
    ],
)
def test_an_unread_argument_of_a_call_python_skips_stays_in_the_engine(func, caplog):
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _lst(Series([0, 1, 2]).apply(func)) == [func(v) for v in (0, 1, 2)]
    assert caplog.records == []


def test_constants_that_divide_by_zero_raise_only_when_a_row_runs():
    def remainder(v):
        a, b = 7, 0
        return a % b

    with pytest.raises(ZeroDivisionError):
        Series([1]).apply(remainder)
    assert _lst(Series([None, None], dtype="int64").apply(remainder)) == [None, None]


def test_a_division_over_another_frame_is_no_part_of_the_function():
    other = DataFrame({"a": [6], "b": [2]})
    out = Series([0, 1]).apply(lambda v: v + other.eval("a / b")[0])
    assert _lst(out) == [3.0, 4.0]


def test_the_divisions_of_a_nested_or_parallel_apply_stay_apart():
    def inner(v):
        a = 7 // v  # noqa: F841
        return v + 1

    def outer(v):
        with pytest.raises(ZeroDivisionError):
            Series([0]).apply(inner)
        return v + 1

    assert _lst(Series([0, 2]).apply(outer)) == [1, 3]

    def run(_):
        with pytest.raises(ZeroDivisionError):
            Series([0, 2]).apply(inner)
        return _lst(Series([1, 2]).apply(inner))

    with ThreadPoolExecutor(8) as pool:
        assert list(pool.map(run, range(64))) == [[2, 3]] * 64
