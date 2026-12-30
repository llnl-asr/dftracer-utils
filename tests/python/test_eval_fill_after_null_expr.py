# SPDX-License-Identifier: MIT
"""``fillna`` after an expression that makes nulls (``where`` or ``mask`` with
no other value) fills them, in the type pandas gives, as it does for a nullable
column; and a numpy integer column read directly has no null to fill."""

import pandas as pd
import pytest

from dftracer.utils import DataFrame, DType, col

from .common import eval_null_by_zero, skip_below_pandas3


def _numpy_frame(rows):
    return DataFrame.from_pandas(pd.DataFrame(rows))


def _cells(values):
    return [None if (v is pd.NA or v != v) else v for v in values]


def _same_as_pandas(theirs, expr, same_type=True):
    want = eval_null_by_zero(theirs, expr)
    got = DataFrame.from_pandas(theirs).eval(expr)
    assert _cells(got.to_list()) == _cells(want.tolist()), expr
    if same_type:
        assert got.dtype.name.lower() == str(want.dtype).lower(), expr


def _frame():
    return pd.DataFrame(
        {
            "x": pd.Series([3, 1, 2], dtype="int64"),
            "o": pd.Series([2.5, 5.0, 7.0]),
            "whole": pd.Series([2.0, 5.0, 7.0]),
        }
    )


@pytest.mark.parametrize(
    "expr",
    [
        "x.mask(x > 2).fillna(0)",
        "x.mask(x > 2).fillna(o)",
        "x.where(x > 1).fillna(o)",
        "x.where(x > 1).fillna(7)",
        "x.mask(x < 2).fillna(o)",
        "x.mask(x < 2).fillna(7)",
        "x.where(x > 1).abs().fillna(0)",
        "x.where(x > 1).round().fillna(0)",
        "x.where(x > 1).clip(2, 3).fillna(0)",
        "(x.where(x > 1) + 1).fillna(0)",
        "(x.where(x > 1) + 1).fillna(o)",
        "x.where(x > 1).fillna(whole)",
    ],
)
def test_fillna_fills_the_nulls_an_expression_made(expr):
    skip_below_pandas3()
    # A where that makes a null is float64 here, as in pandas.
    _same_as_pandas(_frame(), expr)


@pytest.mark.parametrize(
    "expr",
    [
        "x.fillna(o)",
        "x.fillna(0)",
        "(x + 1).fillna(o)",
        "x.abs().fillna(o)",
        "x.where(x > 0).fillna(o)",
        "x.where(x > 1, 0).fillna(o)",
        "x.where(x > 1, 9).fillna(0)",
    ],
)
def test_fillna_of_an_expression_with_no_null_leaves_it(expr):
    skip_below_pandas3()
    _same_as_pandas(_frame(), expr)


def _mixed(x, xd, o, od):
    return pd.DataFrame({"x": pd.Series(x, dtype=xd), "o": pd.Series(o, dtype=od)})


@pytest.mark.parametrize(
    "x,xd,o,od",
    [
        ([2**53 + 1, 2, 3], "int64", [5, 7, 9], "uint64"),
        ([2**63 - 1, 1, 2], "int64", [2**64 - 1, 5, 7], "uint64"),
        ([2**64 - 1, 1, 2], "uint64", [5, -7, 9], "int64"),
        ([2**53 + 1, 2, 3], "int64", [1.5, 7.0, 9.0], "float64"),
    ],
)
@pytest.mark.parametrize(
    "expr",
    [
        "x.where(x > 0, o)",
        "x.mask(x < 0, o)",
        "x.where(o > 0, o)",
        "x.mask(o < 0, o)",
        "x.where(x > 2, o)",
        "x.mask(x > 2, o)",
        "x.where(o > 6, o)",
        "x.mask(o > 6, o)",
        "x.where(x < 0, o)",
        "x.mask(x > 0, o)",
    ],
)
def test_where_and_mask_keep_what_they_keep_and_widen_for_what_they_replace(x, xd, o, od, expr):
    skip_below_pandas3()
    _same_as_pandas(_mixed(x, xd, o, od), expr)


def _zeros():
    return pd.DataFrame(
        {
            "x": pd.Series([3, 1, 2], dtype="int64"),
            "z": pd.Series([1, 0, 2], dtype="int64"),
            "p": pd.Series([0, 1, 2], dtype="int64"),
            "o": pd.Series([2.5, 5.0, 7.0]),
        }
    )


@pytest.mark.parametrize(
    "expr",
    [
        "(5 % z).fillna(7)",
        "(x + 5 % z).fillna(7)",
        "p.where(p > 0, 10 % p).fillna(7)",
        "p.mask(p == 0, 10 % p).fillna(7)",
    ],
)
def test_fillna_fills_the_nulls_a_division_by_zero_made(expr):
    skip_below_pandas3()
    # pandas holds a numpy integer % by 0 as NaN in float64; here the integer
    # type stays.
    _same_as_pandas(_zeros(), expr, same_type=False)
    assert DataFrame.from_pandas(_zeros()).eval(expr).dtype == DType.INT64


@pytest.mark.parametrize(
    "tail",
    [
        "a.fillna(o)",
        "a.abs().fillna(o)",
        "(a + 1).fillna(o)",
        "a.fillna(0.5)",
        "a.fillna(7)",
    ],
)
@pytest.mark.parametrize("head", ["x.mask(x > 2)", "x.where(x > 2)"])
def test_a_column_a_mask_made_fills_as_float64(head, tail):
    skip_below_pandas3()
    text = "a = %s\nb = %s" % (head, tail)
    theirs = _frame()
    want = theirs.eval(text, engine="python")["b"]
    got = DataFrame.from_pandas(theirs).eval(text)["b"]
    assert _cells(got.to_list()) == _cells(want.tolist()), text


def test_a_chain_of_where_and_mask_keeps_an_int_it_does_not_replace():
    big = pd.DataFrame(
        {
            "x": pd.Series([2**53 + 1, 2], dtype="int64"),
            "o": pd.Series([1.0, 3.0]),
        }
    )
    for expr in (
        "x.where(x > 0, o).mask(x < 0, 0.5)",
        "x.mask(x < 0, o).where(x > 0, 0.5)",
        "x.where(x > 0, o).where(x > 0, 0.5)",
        "x.fillna(o).mask(x < 0, 0.5)",
        "x.where(x > 0, o).fillna(0.5)",
    ):
        _same_as_pandas(big, expr)


def _nulls():
    return pd.DataFrame(
        {
            "x": pd.Series([3, 1, 2], dtype="int64"),
            "z": pd.Series([0, 1, 2], dtype="int64"),
            "o": pd.Series([2.5, 5.0, 7.0]),
        }
    )


def _last_column(text, frame, ours):
    name = text.splitlines()[-1].split("=")[0].strip()
    if ours:
        return DataFrame.from_pandas(frame).eval(text)[name].to_list()
    return eval_null_by_zero(frame, text)[name].tolist()


@pytest.mark.parametrize(
    "text",
    [
        # E1: a Bool made from a null column stays Bool.
        "a = x.mask(x > 2).isna()\nb = ~a",
        "a = x.mask(x > 2).notna()\nb = ~a",
        "a = x.where(x > 2).isna()\nb = a & True",
        "a = x.mask(x > 2)\nb = a.isna()\nc = a.fillna(0.5)\nd = ~b",
        # E2: a column `%` by a zero row made is float64 in the lines after it.
        "a = 5 % z\nb = a.fillna(o)",
        "a = 5 % z\nb = a.fillna(0.5)",
        "a = 5 % z\nb = a.fillna(7)",
        "a = 5 % z\nb = a + 0.5",
        # E3: a null an inner call made is a null the outer one sees.
        "a = x.mask(x > 2).mask(x < 0, o)\nb = a.fillna(0.5)",
        "a = x.where(x < 3).where(x > 0, o)\nb = a.fillna(0.5)",
        "a = x.mask(x > 2).mask(x < 0)\nb = a.fillna(0.5)",
        # E4: a fill with a fraction is never cut to an integer.
        "a = x.mask(x > 2)\nb = a.fillna(0.5)",
        "a = 5 % z\nb = a.fillna(0.5)",
        "a = x.mask(x > 2).abs()\nb = a.fillna(0.5)",
        # E5: a row whose condition reads a NaN is not replaced by mask.
        "a = x.mask(x > 2)\nb = a.mask(a > 1, o)",
        "a = x.mask(x > 2)\nb = a.where(a > 1, o)",
        "a = x.mask(x > 2)\nb = a.where(a < 3, o)",
        "a = 5 % z\nb = a.mask(a > 1, o)",
        "a = x.mask(x > 2)\nb = a > 1\nc = ~b",
        "a = 5 % z\nb = a > 1\nc = ~b",
        "a = 5 % z\nb = a != 1\nc = b & True",
    ],
)
def test_a_column_made_with_a_null_is_float64_in_the_lines_after_it(text):
    theirs = _nulls()
    assert _cells(_last_column(text, theirs, True)) == _cells(_last_column(text, theirs, False))


@pytest.mark.parametrize(
    "expr",
    [
        "x.mask(x > 2).mask(x < 0, o).fillna(0.5)",
        "x.where(x < 3).where(x > 0, o).fillna(0.5)",
        "x.mask(x > 2).mask(x < 0).fillna(0.5)",
        "x.mask(x > 2).fillna(0.5)",
        "x.where(x > 2).fillna(0.5)",
        "(5 % z).fillna(0.5)",
        "(x + 5 % z).fillna(0.5)",
        "x.mask(x > 2).abs().fillna(0.5)",
        "x.mask(x > 2).mask(x.mask(x > 2) > 1, o)",
        "x.mask(x > 2).where(x > 0, o)",
        "(x.mask(x > 2) > 1) | True",
        "~(x.mask(x > 2) > 1)",
    ],
)
def test_an_expression_that_makes_a_null_is_float64_in_the_rest_of_it(expr):
    skip_below_pandas3()
    _same_as_pandas(_nulls(), expr)


def _kinds():
    return pd.DataFrame(
        {
            "x": pd.Series([3, 1, 2], dtype="int64"),
            "z": pd.Series([0, 1, 2], dtype="int64"),
            "o": pd.Series([2.5, 5.0, 7.0]),
            "c": pd.Series([pd.NA, True, False], dtype="boolean"),
            "n": pd.Series([pd.NA, 0, 2], dtype="Int64"),
            "f": pd.Series([1.0, float("nan"), 3.0]),
            "g": pd.Series([1.0, None, 3.0], dtype="Float64"),
            "ui": pd.Series([5, 6, 7], dtype="uint64"),
            "uz": pd.Series([0, 2, 0], dtype="uint64"),
            "ii": pd.Series([5, 6, -7], dtype="int64"),
            "iz": pd.Series([0, 2, 0], dtype="int64"),
            "ni": pd.Series([5, 6, 7], dtype="Int64"),
            "nz": pd.Series([0, 2, 0], dtype="Int64"),
        }
    )


@pytest.mark.parametrize(
    "expr",
    [
        "z.mask(x.where(x > 1).notna() & c, 99)",
        "z.mask(x.where(x > 1).isna() | c, 99)",
        "z.mask(x.mask(x > 1).isnull() & c, 99)",
        "z.mask(x.mask(x > 1).notnull() | c, 99)",
        "z.mask((x.where(x > 1) > 1) & c, 99)",
        "z.where(x.where(x > 1).notna() & c, 99)",
    ],
)
def test_a_test_for_a_null_is_never_null_inline(expr):
    _same_as_pandas(_kinds(), expr, same_type=False)


@pytest.mark.parametrize(
    "text",
    [
        "a = x.where(x > 1).notna()\nb = z.mask(a & c, 99)",
        "a = x.where(x > 1).isna()\nb = z.mask(a | c, 99)",
        "a = x.mask(x > 1).isnull()\nb = z.mask(a & c, 99)",
        "a = x.where(x > 1).notna()\nb = a & c\nd = z.mask(b, 99)",
        "a = x.where(x > 1).notna()\nb = a.isna()\nd = z.mask(b | c, 99)",
    ],
)
def test_a_test_for_a_null_is_never_null_when_assigned(text):
    theirs = _kinds()
    assert _cells(_last_column(text, theirs, True)) == _cells(_last_column(text, theirs, False))


@pytest.mark.parametrize(
    "expr",
    [
        "x.where(x > 1) > n",
        "x.where(x > 1) >= n",
        "x.where(x > 1) < n",
        "x.where(x > 1) == n",
        "x.where(x > 1) != n",
        "n > x.where(x > 1)",
        "n != x.mask(x > 1)",
        "x.where(x > 1) > g",
        "x.where(x > 1) > 1",
        "x.where(x > 1) != 1",
        "f > n",
    ],
)
def test_a_null_a_numpy_column_made_is_nan_unless_the_other_side_is_nullable(expr):
    # A NaN compares False, but a nullable column makes the comparison NA.
    _same_as_pandas(_kinds(), expr, same_type=False)


@pytest.mark.parametrize(
    "text",
    [
        "a = x.where(x > 1)\nb = a > n",
        "a = x.where(x > 1)\nb = a != n",
        "a = x.where(x > 1)\nb = n > a",
        "a = x.where(x > 1)\nb = a > 1",
        "a = x.where(x > 1)\nb = a != 1",
        "a = x.where(x > 1)\nb = a > g",
    ],
)
def test_a_null_a_numpy_column_made_is_nan_unless_the_other_side_is_nullable_assigned(text):
    theirs = _kinds()
    assert _cells(_last_column(text, theirs, True)) == _cells(_last_column(text, theirs, False))


@pytest.mark.parametrize(
    "expr",
    [
        "x.mask(f > 1, o)",
        "f.mask(f > 1, 9)",
        "x.mask(f > 1)",
        "x.mask(f < 2, o)",
        "x.mask(f != 1, o)",
        "x.mask(f > 1).fillna(0.5)",
        "x.where(f > 1, o)",
        "f.where(f > 1, 9)",
        "x.where(f > 1)",
        "x.mask((f > 1) & (x > 0), o)",
        "x.mask(f > g, o)",
        "f > 1",
        "f != 1",
        "f > f",
        "(f + 1) > 1",
        "(f > 1) & c",
    ],
)
def test_a_nan_in_a_float_column_compares_false_in_a_mask_condition(expr):
    _same_as_pandas(_kinds(), expr, same_type=False)


@pytest.mark.parametrize(
    "text",
    [
        "a = f > 1\nb = x.mask(a, o)",
        "a = x.mask(f > 1)\nb = a.fillna(0.5)",
        "a = f > 1\nb = f.mask(a, 9)",
        "a = f + 1\nb = x.mask(a > 2, o)",
    ],
)
def test_a_nan_in_a_float_column_compares_false_in_a_mask_condition_assigned(text):
    theirs = _kinds()
    assert _cells(_last_column(text, theirs, True)) == _cells(_last_column(text, theirs, False))


@pytest.mark.parametrize(
    "expr",
    [
        "ui % uz",
        "ui // uz",
        "ui % uz > 0",
        "ui % uz == 0",
        "(ui % uz).fillna(9)",
        "(ui // uz).fillna(9)",
        "ui // uz + 1.5",
        "ii % iz",
        "ii // iz",
        "ii % iz > 0",
        "(ii % iz).fillna(7)",
        "ii // 0",
        "ii % 0",
        "ui // 0",
        "ii // ii",
        "ii % ii",
        "ni % nz",
        "ni // nz",
        "ni // 0",
        "ni % 0",
        "ni // ni",
        "ni // (nz + 1)",
        "ii // (iz + 1)",
        "ii % 2",
        "ii // 2",
    ],
)
def test_a_zero_divisor_of_numpy_integers_keeps_the_type_pandas_gives_by_another(expr):
    skip_below_pandas3()
    # The type does not depend on the rows: it is the one pandas gives when no
    # divisor is 0.
    _same_as_pandas(_kinds(), expr, same_type=False)
    ones = _kinds().replace({"uz": {0: 1}, "iz": {0: 1}, "nz": {0: 1}, "ii": {0: 1}, "ni": {0: 1}})
    kept = ones.eval(expr.replace(" 0", " 1"), engine="python").dtype
    assert DataFrame.from_pandas(_kinds()).eval(expr).dtype.name.lower() == str(kept).lower()


@pytest.mark.parametrize(
    "text",
    [
        "a = ii // iz\nb = a > 0",
        "a = ii % iz\nb = a.fillna(0.5)",
        "a = ui % uz\nb = a > 0",
        "a = ui // uz\nb = a.fillna(9)",
        "a = ni // nz\nb = a + 1",
    ],
)
def test_a_zero_divisor_of_numpy_integers_gives_the_missing_rows_of_pandas_assigned(text):
    theirs = _kinds()
    assert _cells(_last_column(text, theirs, True)) == _cells(_last_column(text, theirs, False))


def test_numpy_integers_with_no_zero_divisor_keep_their_integer_type():
    theirs = pd.DataFrame(
        {
            "ii": pd.Series([5, 6, -7], dtype="int64"),
            "jj": pd.Series([2, 2, 3], dtype="int64"),
            "ui": pd.Series([5, 6, 7], dtype="uint64"),
            "uj": pd.Series([2, 2, 3], dtype="uint64"),
        }
    )
    for expr in ("ii // jj", "ii % jj", "ui // uj", "ui % uj"):
        _same_as_pandas(theirs, expr)


def _plain():
    # The same data as _kinds, but built with from_dict: no pandas dtype, so
    # the engine rules hold (a null stays null, an integer pair with a zero
    # divisor gives null).
    return DataFrame(
        {
            "x": [3, 1, 2],
            "z": [0, 1, 2],
            "o": [2.5, 5.0, 7.0],
            "c": [None, True, False],
            "n": [None, 0, 2],
            "f": [1.0, None, 3.0],
            "g": [1.0, None, 3.0],
            "ii": [5, 6, -7],
            "iz": [0, 2, 0],
        }
    )


def _last_of(frame, text):
    got = frame.eval(text)
    if isinstance(got, DataFrame):
        got = got[text.splitlines()[-1].split("=")[0].strip()]
    return got.to_list()


@pytest.mark.parametrize(
    "text,want",
    [
        ("x.where(x > 1) > 0", [True, None, True]),
        ("x.where(x > 1) > 1", [True, None, True]),
        ("x.where(x > 1) != 1", [True, None, True]),
        ("x.mask(x > 1) > 1", [None, False, None]),
        ("x.where(x > 1).fillna(0)", [3, 0, 2]),
        ("(x.where(x > 1) > 0).fillna(False)", [True, False, True]),
        ("a = x.where(x > 1)\nb = a > 0", [True, None, True]),
        ("a = x.where(x > 1)\nb = a > 0\nc = b.fillna(False)", [True, False, True]),
        ("x.where(x > 1).notna()", [True, False, True]),
        ("x.where(x > 1).isna()", [False, True, False]),
        ("x.where(x > 1) > n", [None, None, False]),
        ("x.where(x > 1) > g", [True, None, False]),
        ("f > 1", [False, None, True]),
        ("f > f", [False, None, False]),
        ("g > 1", [False, None, True]),
        ("g == 1", [True, None, False]),
        ("f.mask(f > 1)", [1.0, None, None]),
        ("x.mask(f > 1)", [3, None, None]),
        ("(f > 1) | c", [None, True, True]),
        ("~(f > 1)", [True, None, False]),
        ("ii // iz", [None, 3, None]),
        ("ii % iz", [None, 0, None]),
        ("x // z", [None, 1, 1]),
        ("a = x // z\nb = a.fillna(7)", [7, 1, 1]),
        ("x.where(x > 1, 0) > 0", [True, False, True]),
    ],
)
def test_a_from_dict_frame_keeps_the_engine_rules_for_a_null(text, want):
    # No NumPy mark: where makes a real null and a compare keeps it null.
    assert _last_of(_plain(), text) == want


def _marked():
    return pd.DataFrame(
        {
            "x": pd.Series([3, 1, 2], dtype="int64"),
            "b": pd.Series([0, 2, 3], dtype="int64"),
            "z": pd.Series([0, 1, 2], dtype="int64"),
            "n": pd.Series([pd.NA, 0, 2], dtype="Int64"),
            "c": pd.Series([pd.NA, True, False], dtype="boolean"),
            "g": pd.Series([1.0, None, 3.0], dtype="Float64"),
        }
    )


def _run_both(theirs, text, frame=None):
    want = eval_null_by_zero(theirs, text)
    if isinstance(want, pd.DataFrame):
        want = want[text.splitlines()[-1].split("=")[0].strip()]
    got = _last_of(DataFrame.from_pandas(theirs) if frame is None else frame, text)
    assert _cells(got) == _cells(want.tolist()), text


@pytest.mark.parametrize(
    "text",
    [
        # E2: an assignment to the name it reads keeps the kind of the column.
        "x = x + 1\nb = x // z",
        "x = x + 1\nb = x % z > 0",
        "z = z + 0\nb = x // z",
        "a = x // z\na = a + 1\nb = a > 1",
        "g = g + 1\nb = g > 1",
        "g = g + 1\nb = g != 2",
        "n = n + 1\nb = n > 1",
        "c = c | True\nb = c.fillna(False)",
        "x = x.where(x > 1)\nb = x > 1",
        "x = x.where(x > 1)\nb = x.fillna(0)",
    ],
)
def test_a_kind_survives_an_assignment_to_its_own_name(text):
    _run_both(_marked(), text)


@pytest.mark.parametrize(
    "text",
    [
        # E4: a remainder of NumPy integers beyond 2**53 is exact.
        "x % z",
        "x % z > 0",
        "(x % z).fillna(7)",
        "x // 0",
        "x % 2",
    ],
)
@pytest.mark.parametrize(
    "x,z,dtype",
    [
        ([2**53 + 1, 5], [2, 0], "int64"),
        ([2**63 - 1, 5], [2, 0], "int64"),
        ([2**64 - 1, 5], [2, 0], "uint64"),
        ([2**53 + 3, 4], [4, 3], "int64"),
    ],
)
def test_a_remainder_of_numpy_integers_beyond_2_to_53_is_exact(text, x, z, dtype):
    skip_below_pandas3()
    theirs = pd.DataFrame({"x": pd.Series(x, dtype=dtype), "z": pd.Series(z, dtype=dtype)})
    _run_both(theirs, text)
    # pandas rounds the quotient to float64 when a row is by zero.
    exact = [None if b == 0 else a // b for a, b in zip(x, z)]
    assert DataFrame.from_pandas(theirs).eval("x // z").to_list() == exact


@pytest.mark.parametrize(
    "text",
    [
        # E5: a constant on the left of a zero row.
        "7 // b",
        "5 // z",
        "5 % z",
        "-7 // b",
        "0 // b",
        "(7 // b) > 3",
        "(5 % z) > 0",
        "a = 7 // b\nc = a > 3",
        "a = 5 // z\nc = a.fillna(0)",
    ],
)
def test_a_constant_left_of_a_numpy_zero_row_gives_what_pandas_gives(text):
    _run_both(_marked(), text)


@pytest.mark.parametrize(
    "text",
    [
        # E6: where on a NumPy int makes a NaN, and a NaN compares False.
        "x.where(n > 0) > 1",
        "x.where(c) > 1",
        "x.mask(n > 0) > 1",
        "x.where(n > 0).fillna(0)",
        "x.where(c).isna()",
        "x.where(n > 0) > n",
        "x.where(n > 0) > g",
        "a = x.where(n > 0)\nb = a > 1",
        "a = x.where(c)\nb = a > 1",
    ],
)
def test_where_on_a_numpy_int_with_a_nullable_condition_makes_a_nan(text):
    _run_both(_marked(), text)


def _ops(frame):
    return {
        "select": frame.select("x", "d"),
        "filter": frame.filter(frame["x"] > 0),
        "head": frame.head(3),
        "sort": frame.sort("x"),
        "with_columns": frame.with_columns(q=frame["x"] + 1),
        "lazy-collect": frame.lazy().collect(),
        "lazy-filter": frame.lazy().filter(col("x") > 0).collect(),
        "lazy-select": frame.lazy().select("x", "d").collect(),
        "lazy-sort-head": frame.lazy().sort("x").head(3).collect(),
        "drop": frame.with_columns(q=frame["x"] + 1).drop("q"),
        "slice": frame.slice(0, 3),
        "tail": frame.tail(3),
        "take": frame.take([0, 2]),
    }


def _op_pandas(theirs):
    return {
        "select": theirs,
        "filter": theirs,
        "head": theirs.head(3),
        "sort": theirs.sort_values("x"),
        "with_columns": theirs,
        "lazy-collect": theirs,
        "lazy-filter": theirs,
        "lazy-select": theirs,
        "lazy-sort-head": theirs.sort_values("x").head(3),
        "drop": theirs,
        "slice": theirs.head(3),
        "tail": theirs.tail(3),
        "take": theirs.iloc[[0, 2]],
    }


_OP_NAMES = [
    "select",
    "filter",
    "head",
    "sort",
    "with_columns",
    "lazy-collect",
    "lazy-filter",
    "lazy-select",
    "lazy-sort-head",
    "drop",
    "slice",
    "tail",
    "take",
]


@pytest.mark.parametrize("op", _OP_NAMES)
@pytest.mark.parametrize("text", ["x // d", "x % d", "x.where(d > 0) > 1", "7 // d"])
def test_a_numpy_mark_survives_a_frame_op(op, text):
    # E3: the rule of the column does not change when a frame op copies it.
    theirs = pd.DataFrame(
        {
            "x": pd.Series([3, 1, 2, 4], dtype="int64"),
            "d": pd.Series([0, 2, 0, 1], dtype="int64"),
        }
    )
    frame = _ops(DataFrame.from_pandas(theirs))[op]
    _run_both(_op_pandas(theirs)[op].reset_index(drop=True), text, frame)


def test_a_nullable_mark_survives_a_frame_op():
    theirs = pd.DataFrame(
        {
            "x": pd.Series([3, 1, 2, 4], dtype="Int64"),
            "d": pd.Series([0, 2, 0, 1], dtype="Int64"),
        }
    )
    frame = DataFrame.from_pandas(theirs)
    for out, kept in (
        (frame.select("x", "d"), theirs),
        (frame.head(3), theirs.head(3)),
        (frame.lazy().collect(), theirs),
    ):
        for text in ("x // d", "x % d", "x.where(d > 0) > 1"):
            _run_both(kept, text, out)


def test_a_frame_made_with_from_dict_keeps_engine_rules_after_a_frame_op():
    frame = DataFrame({"x": [3, 1, 2, 4], "d": [0, 2, 0, 1]})
    for out in (frame.select("x", "d"), frame.head(3), frame.lazy().collect()):
        assert _last_of(out, "x // d")[:3] == [None, 0, None]


def _numpy_pair():
    theirs = pd.DataFrame(
        {
            "x": pd.Series([3, 1, 2, 4], dtype="int64"),
            "d": pd.Series([0, 2, 0, 1], dtype="int64"),
            "n": pd.Series([1, 1, 0, 2], dtype="int64"),
        }
    )
    return theirs, DataFrame.from_pandas(theirs)


def _set_d(f, value):
    f["d"] = value
    return f


def _set_x_where(f):
    f["x"] = f["x"].where(f["n"] > 0)
    return f


def _set_w(f):
    f["w"] = f["n"] + 1
    return f


def _loc_set(f):
    f.loc[f["n"] > 1, "x"] = 9
    return f


def _iloc_set(f):
    f.iloc[0, 1] = 5
    return f


_LINES = "y = x + 1\nz = y.where(n > 0)"

# id: (op on our frame, the same op on the pandas frame, the name x has after it)
_MARK_OPS = {
    "copy": (lambda f: f.copy(), lambda t: t.copy(), "x"),
    "colsel": (lambda f: f[["x", "d", "n"]], lambda t: t[["x", "d", "n"]], "x"),
    "mask": (lambda f: f[f["n"] > 0], lambda t: t[t["n"] > 0], "x"),
    "query": (lambda f: f.query("n > 0"), lambda t: t.query("n > 0"), "x"),
    "loc-mask": (lambda f: f.loc[f["n"] > 0], lambda t: t.loc[t["n"] > 0], "x"),
    "loc-rows": (lambda f: f.loc[[0, 2]], lambda t: t.loc[[0, 2]], "x"),
    "loc-slice": (lambda f: f.loc[1:2], lambda t: t.loc[1:2], "x"),
    "loc-cols": (lambda f: f.loc[:, ["x", "d"]], lambda t: t.loc[:, ["x", "d"]], "x"),
    "loc-mask-cols": (
        lambda f: f.loc[f["n"] > 0, ["x", "d"]],
        lambda t: t.loc[t["n"] > 0, ["x", "d"]],
        "x",
    ),
    "iloc-rows": (lambda f: f.iloc[[0, 2]], lambda t: t.iloc[[0, 2]], "x"),
    "iloc-slice": (lambda f: f.iloc[1:3], lambda t: t.iloc[1:3], "x"),
    "iloc-cols": (lambda f: f.iloc[:, :2], lambda t: t.iloc[:, :2], "x"),
    "concat": (lambda f: f.concat(f), lambda t: pd.concat([t, t]), "x"),
    "fillna": (lambda f: f.fillna(0), lambda t: t.fillna(0), "x"),
    "drop_duplicates": (lambda f: f.drop_duplicates(), lambda t: t.drop_duplicates(), "x"),
    "unique": (lambda f: f.unique(), lambda t: t.drop_duplicates(), "x"),
    "rename": (lambda f: f.rename({"x": "q"}), lambda t: t.rename(columns={"x": "q"}), "q"),
    "rename-twice": (lambda f: f.rename({"x": "q"}).rename({"q": "x"}), lambda t: t, "x"),
    "swap-names": (
        lambda f: f.rename({"x": "d", "d": "x"}),
        lambda t: t.rename(columns={"x": "d", "d": "x"}),
        "d",
    ),
    "setitem-d-plus-0": (
        lambda f: _set_d(f.copy(), f["d"] + 0),
        lambda t: t.assign(d=t["d"] + 0),
        "x",
    ),
    "setitem-d-from-n": (
        lambda f: _set_d(f.copy(), f["n"] + f["n"]),
        lambda t: t.assign(d=t["n"] + t["n"]),
        "x",
    ),
    "setitem-x-where": (
        lambda f: _set_x_where(f.copy()),
        lambda t: _set_x_where(t.copy()),
        "x",
    ),
    "setitem-new": (lambda f: _set_w(f.copy()), lambda t: _set_w(t.copy()), "x"),
    "assign-x-from-n": (
        lambda f: f.assign(x=f["n"] + 0),
        lambda t: t.assign(x=t["n"] + 0),
        "x",
    ),
    "assign-x-where": (
        lambda f: f.assign(x=f["x"].where(f["n"] > 0)),
        lambda t: t.assign(x=t["x"].where(t["n"] > 0)),
        "x",
    ),
    "loc-set": (lambda f: _loc_set(f.copy()), lambda t: _loc_set(t.copy()), "x"),
    "iloc-set": (lambda f: _iloc_set(f.copy()), lambda t: _iloc_set(t.copy()), "x"),
    "astype": (
        lambda f: f.astype({"n": "float64"}),
        lambda t: t.astype({"n": "float64"}),
        "x",
    ),
    "eval-lines": (lambda f: f.eval(_LINES), lambda t: t.eval(_LINES, engine="python"), "x"),
    "lazy-rename": (
        lambda f: f.lazy().rename({"x": "q"}).collect(),
        lambda t: t.rename(columns={"x": "q"}),
        "q",
    ),
    "lazy-rename-twice": (
        lambda f: f.lazy().rename({"x": "q"}).rename({"q": "x"}).collect(),
        lambda t: t,
        "x",
    ),
    "lazy-rename-list": (
        lambda f: f.lazy().rename(["x", "d", "m"]).collect(),
        lambda t: t.rename(columns={"n": "m"}),
        "x",
    ),
}


@pytest.mark.parametrize("op", sorted(_MARK_OPS))
@pytest.mark.parametrize("text", ["x // d", "x % d", "7 // d", "x.where(n > 0) > 1"])
def test_a_numpy_mark_goes_through_every_op_that_keeps_the_column(op, text):
    # E7: a column an op keeps as it is reads as the pandas column does.
    ours, theirs_op, name = _MARK_OPS[op]
    theirs, frame = _numpy_pair()
    got = ours(frame)
    want = theirs_op(theirs).reset_index(drop=True)
    if op == "swap-names":
        # x and d trade names, so the expression reads the old d as x.
        text = text.replace("x", "TMP").replace("d", "x").replace("TMP", "d")
    elif name != "x":
        text = text.replace("x", name)
    if "n" not in want.columns:
        # The op left n out (or renamed it): the mask reads another column.
        text = text.replace("n", "m" if "m" in want.columns else "d")
    if op in ("assign-x-where", "setitem-x-where") and "//" in text:
        # Our x stays an integer column with a null, where pandas makes it float64.
        want["x"] = want["x"].astype("Int64")
    if op == "eval-lines":
        # The first eval gives one frame; its marks are read by the second.
        assert set(got.columns) >= {"x", "d", "n", "y", "z"}
    _run_both(want, text, got)


def test_a_second_eval_reads_the_marks_of_the_first():
    theirs, frame = _numpy_pair()
    first = frame.eval(_LINES)
    mine = theirs.eval(_LINES, engine="python")
    for text in ("x // d", "x % d", "7 // d", "z > 1"):
        _run_both(mine, text, first)
    # z is a float column, whose zero divisor is inf as in pandas.
    want = mine.eval("z // d", engine="python").tolist()
    assert _cells(_last_of(first, "z // d")) == _cells(want)


# -- round 32: marks of new, joined and rewritten columns --


def _x_d():
    theirs = pd.DataFrame(
        {"x": pd.Series([3, 1], dtype="int64"), "d": pd.Series([0, 2], dtype="int64")}
    )
    return theirs, DataFrame.from_pandas(theirs)


_WHERE = "x.where(d > 0) > 1"


def test_a_new_column_does_not_take_the_mark_of_a_dropped_column_assign():
    # E9: the mark of x went with x; a new x is a column of the engine rules.
    _, frame = _x_d()
    plain = DataFrame({"x": [3, 3], "d": [0, 2]})
    want = plain.eval(_WHERE).tolist()
    assert want == [None, True]
    assert frame[["d"]].assign(x=3).eval(_WHERE).tolist() == want
    assert frame[["d"]].assign(x=3).assign(x=3).eval(_WHERE).tolist() == want


def test_a_new_column_does_not_take_the_mark_of_a_dropped_column_with_column():
    _, frame = _x_d()
    plain = DataFrame({"x": [3, 3], "d": [0, 2]})
    narrow = frame[["d"]]
    made = narrow.with_column("x", narrow["d"] * 0 + 3)
    assert made.eval(_WHERE).tolist() == plain.eval(_WHERE).tolist()


def test_a_name_the_frame_still_holds_keeps_its_mark_when_it_is_rewritten():
    theirs, frame = _x_d()
    want = theirs.assign(x=3).eval(_WHERE, engine="python").tolist()
    assert frame.assign(x=3).eval(_WHERE).tolist() == want
    assert _cells(frame.assign(x=3).eval(_WHERE).tolist()) == _cells(want)


def _marked_pair():
    theirs = pd.DataFrame(
        {"x": pd.Series([3, 1, 3, 1], dtype="int64"), "d": pd.Series([0, 2, 0, 2], dtype="int64")}
    )
    return DataFrame.from_pandas(theirs), DataFrame({"x": [3, 1, 3, 1], "d": [0, 2, 0, 2]})


@pytest.mark.parametrize("marked_first", [True, False])
def test_a_lazy_concat_keeps_a_mark_only_where_every_part_agrees(marked_first):
    # E10: the eager rule.
    marked, plain = _marked_pair()
    first, second = (marked, plain) if marked_first else (plain, marked)
    lazy = first.lazy().concat(second.lazy()).collect()
    eager = first.concat(second)
    assert lazy.eval(_WHERE).tolist() == eager.eval(_WHERE).tolist()
    assert lazy.eval(_WHERE).tolist() == [None, False] * 4


def test_a_lazy_concat_of_two_marked_frames_keeps_the_mark():
    marked, _ = _marked_pair()
    lazy = marked.lazy().concat(marked.lazy()).collect()
    assert lazy.eval(_WHERE).tolist() == marked.concat(marked).eval(_WHERE).tolist()
    assert lazy.eval(_WHERE).tolist() == [False] * 8


def _e11_frame(d_kind, y_kind):
    return pd.DataFrame(
        {
            "x": pd.Series([2, 3, 1, 4], dtype="int64"),
            "d": pd.Series([0, 1, 0, 1], dtype=d_kind),
            "y": pd.Series([0, 2, 0, 5], dtype=y_kind),
        }
    )


def _norm(values):
    return [
        "NA" if v is None or v is pd.NA or (isinstance(v, float) and v != v) else float(v)
        for v in values
    ]


@pytest.mark.parametrize("kinds", [("int64", "Int64"), ("Int64", "int64")])
@pytest.mark.parametrize("how", ["assign", "assign_plus_zero", "with_column"])
@pytest.mark.parametrize("text", ["x // d", "x % d", "y // d", "y % d"])
def test_a_column_assigned_a_column_of_a_marked_frame_takes_the_kind_of_that_column(
    kinds, how, text
):
    # E11: d takes the kind of y, not the kind d had.
    theirs = _e11_frame(*kinds)
    frame = DataFrame.from_pandas(theirs)
    if how == "assign":
        mine, ref = frame.assign(d=frame["y"]), theirs.assign(d=theirs["y"])
    elif how == "assign_plus_zero":
        mine, ref = frame.assign(d=frame["y"] + 0), theirs.assign(d=theirs["y"] + 0)
    else:
        mine, ref = frame.with_column("d", frame["y"]), theirs.assign(d=theirs["y"])
    assert _norm(mine.eval(text).tolist()) == _norm(eval_null_by_zero(ref, text).tolist())


def test_a_column_rewritten_with_a_value_that_is_no_column_keeps_its_numeric_kind():
    theirs = _e11_frame("int64", "int64")
    frame = DataFrame.from_pandas(theirs)
    mine = frame.assign(d=frame["d"] + 1)
    ref = theirs.assign(d=theirs["d"] + 1)
    for text in ("x // d", "x % d"):
        assert _norm(mine.eval(text).tolist()) == _norm(eval_null_by_zero(ref, text).tolist())


@pytest.mark.parametrize("make", [DataFrame.from_dict, _numpy_frame])
def test_a_floor_division_keeps_the_integer_type_whatever_the_rows_hold(make):
    big = 2**53 + 3
    rows = {"x": [big, 5], "y": [1, 0], "z": [2, 0], "u": [3, 3]}
    for frame in (make(rows), make({**rows, "y": [1, 1], "z": [2, 1]})):
        last = frame["y"].to_list()[1] or None
        for text, want in {
            "7 // y": [7, last and 7],
            "x // y": [big, last and 5],
            "(x // y) % 2": [1, last and 1],
            "(7 // y) // 0": [None, None],
            "(7 // y) // z": [3, last and 7],
            "(7 // y) % z + 1": [2, last and 1],
            "(x // y) // u": [big // 3, last and 1],
            f"{big} // y": [big, last and big],
            "a = x // y\nb = a % 2": [1, last and 1],
            "a = 7 // y\nb = a.fillna(4)": [7, last and 7 or 4],
            "(7 // y).where(x > 0, 1)": [7, last and 7],
        }.items():
            got = frame.eval(text)
            got = got["b"] if isinstance(got, DataFrame) else got
            assert got.to_list() == want, text
            assert got.dtype == DType.INT64, text


def test_a_fraction_fills_the_null_of_a_zero_divisor():
    frame = _numpy_frame({"y": [1, 0]})
    for text in ("a = 7 // y\nb = a.fillna(0.5)", "b = (7 // y).fillna(0.5)"):
        assert frame.eval(text)["b"].to_list() == [7.0, 0.5]
    assert frame.eval("a = 7 // y").eval("a.fillna(0.5)").to_list() == [7.0, 0.5]


def test_a_null_a_zero_divisor_made_reads_as_the_column_it_came_from():
    # pandas reads a NaN of a numpy column as False; a frame made elsewhere
    # keeps the null, in one line and over two evals.
    rows = {"x": [3, 5], "y": [0, 1]}
    for frame, missing in ((DataFrame.from_dict(rows), None), (_numpy_frame(rows), False)):
        assert frame.eval("(x // y) > 1").to_list() == [missing, True]
        assert frame.eval("(7 // y) > 1").to_list() == [missing, True]
        assert frame.eval("a = x // y").eval("a > 1").to_list() == [missing, True]


_E13 = "d.where(z < 3) > 0"


def _e13_frame(d, y):
    return pd.DataFrame(
        {
            "d": pd.Series(d, dtype="Int64"),
            "y": y,
            "z": pd.Series([2, 3], dtype="Int64"),
        }
    )


@pytest.mark.parametrize("how", ["assign", "with_column"])
def test_a_column_assigned_a_column_takes_the_kind_of_that_column_not_of_one_with_equal_values(
    how,
):
    # E13: y and the old d hold the same values and differ in kind. The kind
    # comes from the column the Series was read from, not from a value match.
    theirs = _e13_frame([0, 2], [0, 2])
    frame = DataFrame.from_pandas(theirs)
    if how == "assign":
        mine = frame.assign(d=frame["y"])
    else:
        mine = frame.with_column("d", frame["y"])
    ref = theirs.assign(d=theirs["y"])
    assert _norm(mine.eval(_E13).tolist()) == _norm(ref.eval(_E13, engine="python").tolist())


def test_a_column_assigned_a_column_expression_takes_the_kind_of_the_column_it_names():
    from dftracer.utils import col

    theirs = _e13_frame([0, 2], [0, 2])
    frame = DataFrame.from_pandas(theirs)
    mine = frame.assign(d=col("y"))
    ref = theirs.assign(d=theirs["y"])
    assert _norm(mine.eval(_E13).tolist()) == _norm(ref.eval(_E13, engine="python").tolist())


@pytest.mark.parametrize("how", ["assign", "with_column"])
def test_a_scalar_assigned_to_a_column_takes_the_kind_of_no_column_with_equal_values(how):
    # E13: d = 0 is no column; y holds zeros but its kind is not d's. d keeps
    # its own kind (nullable), so the row with a null condition is null.
    frame = DataFrame.from_pandas(_e13_frame([1, 2], [0, 0]))
    if how == "assign":
        mine = frame.assign(d=0)
    else:
        mine = frame.with_column("d", frame["y"] * 0)
    assert _norm(mine.eval(_E13).tolist()) == [0.0, "NA"]


@pytest.mark.parametrize("text", ["(x // y).fillna(0.5)", "(x % y).fillna(0.5)"])
def test_a_fraction_that_fills_no_row_keeps_the_exact_integers(text):
    big = 2**53 + 3
    divisor = 1 if "//" in text else 2**60
    frame = _numpy_frame({"x": [big, 7], "y": [divisor, divisor]})
    assert frame.eval(text).to_list() == [big, 7]
    assert frame.eval(text).dtype == DType.INT64
    lines = text.replace("(", "a = ", 1).replace(").", "\nb = a.")
    assert frame.eval(lines)["b"].to_list() == [big, 7]
    marked = _numpy_frame({"x": [big, 7], "y": [divisor, 0]}).eval("a = " + text.split(")")[0][1:])
    assert marked.eval("a.fillna(0.5)").to_list() == [float(big), 0.5]
    assert marked.query("y > 0").eval("a.fillna(0.5)").to_list() == [big]


_NULL_MADE = ["x // y", "x % y", "(x // y) + 1", "x.shift(1)", "x.where(x > 7)", "x.diff()"]


def _one_and_two_lines(frame, value, call):
    """The answer of ``call`` on ``value`` in one line, and with ``value``
    assigned by an earlier line or an earlier eval."""
    found = []
    for run in (
        lambda: frame.eval(f"b = ({value}).{call}"),
        lambda: frame.eval(f"a = {value}\nb = a.{call}"),
        lambda: frame.eval(f"a = {value}").eval(f"b = a.{call}"),
    ):
        try:
            b = run()["b"]
            found.append((b.to_list(), b.dtype))
        except TypeError as e:
            found.append(str(e))
    return found


@pytest.mark.parametrize("value", _NULL_MADE)
@pytest.mark.parametrize("call", ["fillna(0.5)", "clip(0.5, 2.5)", "where(y > 1, 0.5)"])
def test_a_fraction_beside_a_null_made_in_the_line_or_before_it_agrees(value, call):
    rows = {"x": [7, 9, 8], "y": [0, 2, 1]}
    held = _one_and_two_lines(DataFrame.from_dict(rows), value, call)
    assert held[0] in [f"Invalid value '{v}' for dtype 'Int64'" for v in (0.5, 2.5)]
    assert held == [held[0]] * 3
    nullable = DataFrame.from_pandas(pd.DataFrame(rows, dtype="Int64"))
    assert _one_and_two_lines(nullable, value, call) == held
    found = _one_and_two_lines(_numpy_frame(rows), value, call)
    assert found == [found[0]] * 3
    assert found[0][1] == DType.FLOAT64


@pytest.mark.parametrize("call", ["clip(0.5, 2.5)", "where(x > 7, 0.5)"])
def test_a_line_made_from_a_nullable_column_with_no_null_stays_nullable(call):
    theirs = pd.DataFrame({"x": [7, 9]}, dtype="Int64")
    with pytest.raises(TypeError) as want:
        theirs.eval(f"a = abs(x)\nb = a.{call}", engine="python")
    for found in _one_and_two_lines(DataFrame.from_pandas(theirs), "abs(x)", call):
        assert found == str(want.value)


def test_a_fraction_that_fills_no_row_of_a_from_dict_frame_keeps_the_integers():
    frame = DataFrame.from_dict({"x": [7, 9], "y": [1, 2]})
    for b, dtype in _one_and_two_lines(frame, "x // y", "fillna(0.5)"):
        assert (b, dtype) == ([7, 4], DType.INT64)


def test_an_arrow_integer_column_with_no_null_raises_nothing_for_a_fraction():
    pa = pytest.importorskip("pyarrow")
    theirs = pd.DataFrame({"x": pd.array([7, 9], dtype=pd.ArrowDtype(pa.int64()))})
    ours = DataFrame.from_pandas(theirs)
    text = "x.shift(1).fillna(0.5)"
    assert ours.eval(text).to_list() == theirs.eval(text, engine="python").tolist() == [0, 7]
    for text in ("x.clip(0.5, 2.5)", "abs(x).clip(0.5, 2.5)"):
        assert ours.eval(text).to_list() == [2.5, 2.5]
        lines = f"a = {text.split('.clip')[0]}\nb = a.clip(0.5, 2.5)"
        assert ours.eval(lines)["b"].to_list() == [2.5, 2.5]
    assert ours.eval("a = abs(x)").eval("a.clip(0.5, 2.5)").to_list() == [2.5, 2.5]


@pytest.mark.parametrize("text", ["x.shift(1).clip(1, 8).clip(2, 7)", "(x // y).fillna(3)"])
def test_a_whole_value_keeps_the_type_beside_a_null_made_in_the_line(text):
    frame = DataFrame.from_dict({"x": [7, 9], "y": [0, 2]})
    assert frame.eval(text).dtype == DType.INT64
    head, tail = text.split(").", 1)
    lines = f"a = {head.lstrip('(')}{')' if 'shift' in head else ''}\nb = a.{tail}"
    assert frame.eval(lines)["b"].to_list() == frame.eval(text).to_list()
