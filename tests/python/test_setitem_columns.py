# SPDX-License-Identifier: MIT
"""What an assignment to a frame takes: several columns from a frame, a list of
Series or a 2-D array, and one column from an array, a list or a pandas object."""

import datetime
import decimal
from functools import partial

import numpy as np
import pandas as pd
import pytest

from dftracer.utils import DataFrame, DType, Series, col

try:
    import polars as pl
except ImportError:
    pl = None
#: What makes a polars column, if there is a polars.
POLARS = [pl.Series] if pl else []


def _frame():
    return DataFrame.from_dict({"a": [1.0, 2.0, 3.0], "b": [10.0, 20.0, 30.0], "c": [7, 8, 9]})


def _other():
    return DataFrame.from_dict({"a": [100.0, 200.0, 300.0], "b": [1000.0, 2000.0, 3000.0]})


def _cols(frame):
    return frame.to_pandas().to_dict("list")


def test_proposal_repro_replace_existing_columns():
    d, o = _frame(), _other()
    d[["a", "b"]] = o[["a", "b"]]
    assert _cols(d) == {
        "a": [100.0, 200.0, 300.0],
        "b": [1000.0, 2000.0, 3000.0],
        "c": [7, 8, 9],
    }


def test_new_columns_are_added_after_the_existing_ones_in_order():
    d, o = _frame(), _other()
    d[["n1", "n2"]] = o[["a", "b"]]
    assert list(d.columns) == ["a", "b", "c", "n1", "n2"]
    assert _cols(d)["n1"] == [100.0, 200.0, 300.0]
    assert _cols(d)["n2"] == [1000.0, 2000.0, 3000.0]


def test_pairing_is_by_position_not_by_name():
    d, o = _frame(), _other()
    d[["a", "b"]] = o[["b", "a"]]
    got = _cols(d)
    assert got["a"] == [1000.0, 2000.0, 3000.0]
    assert got["b"] == [100.0, 200.0, 300.0]


def test_list_of_series_assigns_one_series_per_target():
    d, o = _frame(), _other()
    d[["p", "q"]] = [o["a"], o["b"]]
    got = _cols(d)
    assert got["p"] == [100.0, 200.0, 300.0]
    assert got["q"] == [1000.0, 2000.0, 3000.0]
    d[["r", "s"]] = (o["b"], o["a"])
    assert _cols(d)["r"] == [1000.0, 2000.0, 3000.0]


def test_a_column_count_that_differs_changes_nothing():
    d, o = _frame(), _other()
    before = _cols(d)
    with pytest.raises(ValueError, match=r"2 target columns but the value has 1 columns"):
        d[["a", "b"]] = o[["a"]]
    with pytest.raises(ValueError, match=r"2 target columns but the value has 3 columns"):
        d[["a", "b"]] = [o["a"], o["b"], o["a"]]
    assert _cols(d) == before


def test_a_row_count_that_differs_names_the_column_and_changes_nothing():
    d = _frame()
    before = _cols(d)
    short = DataFrame.from_dict({"x": [1.0, 2.0], "y": [3.0, 4.0]})
    with pytest.raises(ValueError, match=r"column 'a' gets 2 rows; the frame has 3"):
        d[["a", "b"]] = short
    assert _cols(d) == before


def test_a_failure_after_the_first_column_leaves_the_frame_as_it_was():
    d = _frame()
    before = _cols(d)
    # The first column writes, the second (a list column into a float one) cannot.
    mixed = DataFrame.from_dict({"x": [1.0, 2.0], "y": [[1], [2]]})
    with pytest.raises(TypeError, match="cannot cast list to float64"):
        d.loc[d["c"] != 8, ["a", "b"]] = mixed
    assert _cols(d) == before


def test_a_frame_with_one_column_fills_one_name():
    d, o = _frame(), _other()
    d["z"] = o[["b"]]
    assert _cols(d)["z"] == [1000.0, 2000.0, 3000.0]


def test_existing_forms_keep_their_meaning():
    d, o = _frame(), _other()
    d["z"] = o["b"]
    assert _cols(d)["z"] == [1000.0, 2000.0, 3000.0]
    d[["a", "b"]] = 0
    got = _cols(d)
    assert got["a"] == [0.0, 0.0, 0.0] and got["b"] == [0.0, 0.0, 0.0]
    d[["p", "q"]] = o["a"]
    assert _cols(d)["p"] == _cols(d)["q"] == [100.0, 200.0, 300.0]
    # a list of scalars is still one column of values
    d["w"] = [1, 2, 3]
    assert _cols(d)["w"] == [1, 2, 3]
    d[d["c"] > 7] = 0
    assert _cols(d)["c"] == [7, 0, 0]


def test_masked_frame_assignment_writes_only_the_selected_rows():
    d = _frame()
    selected = DataFrame.from_dict({"a": [100.0, 300.0], "b": [1000.0, 3000.0]})
    mask = d["c"] != 8
    d.loc[mask, ["a", "b"]] = selected
    got = _cols(d)
    assert got["a"] == [100.0, 2.0, 300.0]
    assert got["b"] == [1000.0, 20.0, 3000.0]
    assert got["c"] == [7, 8, 9]


def test_masked_row_count_mismatch_names_the_selection():
    d = _frame()
    mask = d["c"] != 8
    too_many = DataFrame.from_dict({"x": [1.0, 2.0, 3.0, 4.0], "y": [1.0, 2.0, 3.0, 4.0]})
    with pytest.raises(ValueError, match=r"column 'a' gets 4 rows; the selection has 2"):
        d.loc[mask, ["a", "b"]] = too_many


def test_iloc_setter_takes_a_frame():
    d, o = _frame(), _other()
    d.iloc[:, [0, 1]] = o[["a", "b"]]
    assert _cols(d)["a"] == [100.0, 200.0, 300.0]


def test_pandas_parity_on_random_data():
    rng = np.random.default_rng(3)
    base = pd.DataFrame(
        {"a": rng.normal(size=50), "b": rng.integers(0, 9, 50), "c": rng.normal(size=50)}
    )
    other = pd.DataFrame({"x": rng.normal(size=50), "y": rng.integers(0, 9, 50)})
    want = base.copy()
    want[["a", "b"]] = other[["x", "y"]].to_numpy()
    d = DataFrame.from_pandas(base)
    d[["a", "b"]] = DataFrame.from_pandas(other)
    got = d.to_pandas()
    assert np.allclose(got["a"], want["a"]) and (got["b"].to_numpy() == want["b"].to_numpy()).all()
    assert np.allclose(got["c"], want["c"])


def test_a_value_the_column_type_refuses_raises_without_pyarrow():
    d = _frame()
    for value in ("x", 1.5, True):
        with pytest.raises(TypeError, match="cannot assign"):
            d["c"] = value
    d["a"] = 4
    assert _cols(d)["a"] == [4.0, 4.0, 4.0]
    d.loc[d["c"] > 7, "c"] = 0
    assert _cols(d)["c"] == [7, 0, 0]


VALUES = {
    "list": [5, 6],
    "tuple": (5, 6),
    "range": range(5, 7),
    "uint32": np.array([5, 6], dtype="uint32"),
    "float32": np.array([1.5, 2.5], dtype="float32"),
    "bool": np.array([True, False]),
    "strided": np.arange(5, 9)[::2],
    "text": np.array(["x", "y"]),
    "objects": np.array(["x", None], dtype=object),
    "datetime64": np.array([1, 2], dtype="datetime64[s]"),
    "timedelta64": np.array([1, 2], dtype="timedelta64[ms]"),
    "one_column_2d": np.array([[5], [6]]),
    "0d": np.array(5),
    "numpy_scalar": np.int64(5),
    "series": pd.Series([5, 6], dtype="uint8"),
    "nullable_series": pd.Series([5, None], dtype="Int64"),
    "index": pd.Index([5, 6]),
    "categorical": pd.Categorical(["x", "y"]),
    "extension": pd.array([5, 6], dtype="Int16"),
    "none": None,
}


def _set(df, value):
    df["a"] = value
    return df


def _insert(df, value):
    df.insert(0, "a", value)
    return df


def _loc_new(df, value):
    df.loc[:, "a"] = value
    return df


def _loc_mask(df, value):
    df.loc[[True, True], "a"] = value
    return df


FORMS = {
    "set": _set,
    "insert": _insert,
    "loc": _loc_new,
    "mask": _loc_mask,
    "assign": lambda df, value: df.assign(a=value),
}


def _plain(values):
    """The values of a pandas or native column, each missing one as None."""
    return [None if v is None or pd.isna(v) else v for v in values.tolist()]


@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("name", VALUES)
def test_a_column_takes_one_value_for_each_row_as_pandas(form, name):
    ours = FORMS[form](DataFrame({"b": [0, 1]}), VALUES[name])
    theirs = FORMS[form](pd.DataFrame({"b": [0, 1]}), VALUES[name])
    assert ours.columns == list(theirs.columns)
    assert _plain(ours["a"].to_pandas()) == _plain(theirs["a"])
    assert ours["b"].to_list() == [0, 1]


@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize(
    "name", ["uint32", "float32", "bool", "datetime64", "timedelta64", "series", "extension"]
)
def test_a_new_column_keeps_the_type_of_the_array(form, name):
    value = VALUES[name]
    column = FORMS[form](DataFrame({"b": [0, 1]}), value)["a"]
    assert column.to_pandas().dtype == str(value.dtype).lower()


def test_an_array_from_polars_or_arrow_is_one_value_for_each_row():
    pa = pytest.importorskip("pyarrow")
    for value in (
        *(make([5, 6], dtype=pl.UInt8) for make in POLARS),
        pa.array([5, 6], pa.uint8()),
        pa.chunked_array([[5], [6]], pa.uint8()),
    ):
        for form in FORMS.values():
            column = form(DataFrame({"b": [0, 1]}), value)["a"]
            assert (column.to_list(), column.dtype) == ([5, 6], DType.UINT8)


def test_a_masked_array_gives_nulls():
    d = DataFrame({"b": [0, 1]}).assign(a=np.ma.array([5, 6], mask=[False, True]))
    assert d["a"].to_list() == [5, None]


@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize(
    ("value", "error", "text"),
    [
        ([1], ValueError, "value has 1 rows; the (frame|selection) has 2"),
        (np.array([1]), ValueError, "value has 1 rows; the (frame|selection) has 2"),
        (np.array([1, 2, 3]), ValueError, "value has 3 rows; the (frame|selection) has 2"),
        (pd.Series([1, 2, 3]), ValueError, "value has 3 rows; the (frame|selection) has 2"),
        (np.array([[1, 2], [3, 4]]), ValueError, r"shape \(2, 2\)"),
        ({1, 2}, TypeError, "a set has no order"),
        (pd.DataFrame({"x": [1, 2]}), TypeError, "cannot assign a DataFrame"),
        (np.array([1j, 2]), TypeError, "complex128"),
    ],
)
def test_a_value_that_is_no_column_is_an_error_and_changes_nothing(form, value, error, text):
    d = DataFrame({"b": [0, 1]})
    with pytest.raises(error, match=text):
        FORMS[form](d, value)
    assert d.to_dict() == {"b": [0, 1]}


@pytest.mark.parametrize("form", FORMS)
def test_the_labels_of_a_value_are_not_read(form):
    # pandas aligns by label here; this engine assigns by position.
    index = [1, 0]
    for value in (Series([10, 20], index=index), pd.Series([10, 20], index=index)):
        d = DataFrame({"b": Series([0, 1], index=[0, 1])})
        out = FORMS[form](d, value)
        assert out["a"].to_list() == [10, 20]
        assert out.index.to_list() == [0, 1]


@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize(
    "make",
    [
        lambda: np.array([1.5, 2.5]),
        lambda: pd.Series([1.5, 2.5]),
        lambda: pd.array([1.5, 2.5], dtype="Float64"),
        *(partial(make, [1.5, 2.5]) for make in POLARS),
    ],
    ids=["numpy", "pandas", "extension", *("polars" for _ in POLARS)],
)
def test_a_later_write_to_the_array_does_not_change_the_frame(form, make):
    value = make()
    out = FORMS[form](DataFrame({"b": [0, 1]}), value)
    if isinstance(value, pd.Series):
        value.iloc[0] = 99.0
    else:
        value[0] = 99.0
    assert out["a"].to_list() == [1.5, 2.5]


@pytest.mark.parametrize("value", [[7, 8], np.array([7, 8]), pd.Series([7, 8]), Series([7, 8])])
@pytest.mark.parametrize(
    ("accessor", "key"),
    [
        ("loc", ([True, False, True], "b")),
        ("loc", ([2, 0], "b")),
        ("loc", ([1, 1], "b")),
        ("iloc", ([2, 0], 0)),
        ("iloc", (slice(1, 3), 0)),
        ("iloc", (slice(None, None, -2), 0)),
        ("loc", ([True, False, True], "new")),
        ("loc", ([2, 0], "new")),
    ],
)
def test_some_rows_take_the_values_in_the_order_of_the_key_as_pandas(accessor, key, value):
    ours, theirs = DataFrame({"b": [0, 1, 2]}), pd.DataFrame({"b": [0, 1, 2]})
    getattr(ours, accessor)[key] = value
    getattr(theirs, accessor)[key] = np.asarray(value)
    for name in theirs.columns:
        assert _plain(ours[name].to_pandas()) == _plain(theirs[name])


def test_a_masked_write_keeps_the_type_of_the_column():
    moments = np.array([1, 2, 3], dtype="datetime64[ns]")
    d = DataFrame({"i": Series(np.array([1, 2, 3], dtype="int8")), "t": Series(moments)})
    mask = [True, False, True]
    d.loc[mask, "i"] = np.array([10, 30])
    d.loc[mask, "t"] = np.array([10, 30], dtype="datetime64[s]")
    got = d.to_pandas()
    assert (got["i"].tolist(), got["i"].dtype) == ([10, 2, 30], "int8")
    moments[[0, 2]] = np.array([10, 30], dtype="datetime64[s]")
    assert got["t"].dtype == "datetime64[ns]"
    assert (got["t"].to_numpy() == moments).all()


@pytest.mark.parametrize(
    ("column", "value"),
    [
        (np.array([1, 2, 3]), np.array([7.5, 8.0])),
        (np.array([1, 2, 3]), np.array([np.nan, 8.0])),
        (np.array([1, 2, 3]), np.array(["x", "y"])),
        (np.array([1, 2, 3], dtype="int8"), np.array([300, 1])),
        (np.array([1, 2, 3], dtype="uint32"), [-3, 1]),
        (np.array([1.0, 2.0, 3.0]), ["x", "y"]),
        (np.array([1.0, 2.0, 3.0]), np.array([1, 2], dtype="datetime64[us]")),
        (np.array([1, 2, 3]), np.array([1, 2], dtype="timedelta64[us]")),
        (np.array([1, 2, 3], dtype="datetime64[s]"), np.array([1, 2], dtype="datetime64[ns]")),
    ],
)
def test_a_masked_write_that_would_change_a_value_is_an_error(column, value):
    d = DataFrame({"c": Series(column)})
    with pytest.raises(TypeError, match="cannot assign to column 'c': .* do not fit"):
        d.loc[[True, True, False], "c"] = value
    assert (d["c"].to_numpy() == column).all()


@pytest.mark.parametrize("n", [2, 3])
@pytest.mark.parametrize(
    "value", [np.array([7, 8]), range(7, 9), pd.Series([7, 8]), pd.Index([7, 8])]
)
def test_a_cell_of_a_list_column_takes_an_array_whole(n, value):
    lists = [[1, 2], [3], [4]][:n]
    d = DataFrame({"l": lists, "b": list(range(n))})
    d.at[0, "l"] = value
    assert d["l"].to_list() == [[7, 8], *lists[1:]]
    d.loc[1, "l"] = value
    assert d["l"].to_list() == [[7, 8], [7, 8], *lists[2:]]
    d.loc[9, "l"] = value
    assert d["l"].to_list()[-1] == [7, 8]


def test_a_list_for_a_list_column_holds_one_item_for_each_row():
    d = DataFrame({"l": [[1, 2], [3], [4]]})
    d.loc[[True, False, True], "l"] = [[7], [8, 9]]
    assert d["l"].to_list() == [[7], [3], [8, 9]]
    d.at[1, "l"] = [[5, 6]]
    assert d["l"].to_list() == [[7], [5, 6], [8, 9]]
    with pytest.raises(ValueError, match="value has 2 rows; the selection has 1"):
        d.at[1, "l"] = [5, 6]
    d["l"] = np.array([1, 2, 3])
    assert d["l"].to_list() == [1, 2, 3]


def test_a_2d_array_gives_each_target_its_column_as_pandas():
    ours, theirs = _frame(), _frame().to_pandas()
    whole, part = np.arange(6).reshape(3, 2), np.array([[70, 80], [90, 100]])
    for d in (ours, theirs):
        d[["a", "n"]] = whole
        d.loc[:, ["b", "m"]] = whole
        d.loc[[True, False, True], ["a", "n"]] = part
    assert ours.columns == list(theirs.columns)
    assert _cols(ours) == theirs.to_dict("list")
    whole[0, 0] = 99
    assert _cols(ours) == theirs.to_dict("list")
    with pytest.raises(ValueError, match="2 target columns but the value has 3 columns"):
        ours[["a", "b"]] = np.zeros((3, 3))


def test_a_new_row_takes_an_array_by_position_as_pandas():
    ours, theirs = _frame(), _frame().to_pandas()
    for d in (ours, theirs):
        d.loc[3] = np.array([1, 2, 3])
    assert _cols(ours) == theirs.to_dict("list")
    for row in ([1, "x"], np.array([1, "x"], dtype=object), pd.Series([1, "x"], dtype=object)):
        d = DataFrame({"i": [0], "s": ["a"]})
        d.loc[1] = row
        assert d.to_dict() == {"i": [0, 1], "s": ["a", "x"]}


def test_a_numpy_scalar_fits_a_column_as_its_python_value():
    d = DataFrame({"i": [1, 2], "f": [1.5, 2.5], "s": ["x", "y"]})
    d["i"], d["s"] = np.uint8(7), np.str_("z")
    d.loc[0, "f"] = np.float32(0.5)
    assert d.to_dict() == {"i": [7, 7], "f": [0.5, 2.5], "s": ["z", "z"]}
    assert d["i"].dtype == DType.INT64


def test_assign_takes_the_scalars_that_setitem_takes():
    moment = datetime.datetime(2020, 1, 1)
    d = DataFrame({"b": [0, 1]}).assign(t=moment, raw=b"x")
    assert d["t"].to_list() == [moment, moment]
    assert d["raw"].to_list() == [b"x", b"x"]
    with pytest.raises(TypeError, match="cannot assign a dict"):
        d.assign(a={0: 1})
    assert DataFrame({}).assign(a=np.array([1, 2]), b=5)["b"].to_list() == [5, 5]


@pytest.mark.parametrize("make", [list, tuple, np.array, pd.Series, pd.Index, *POLARS, Series])
@pytest.mark.parametrize("form", ["set", "insert", "loc", "assign"])
def test_the_first_column_gives_an_empty_frame_its_rows_as_pandas(form, make):
    value = make([5, 6])
    ours = FORMS[form](DataFrame({}), value)
    theirs = FORMS[form](pd.DataFrame({}), np.asarray(value))
    assert (len(ours), ours.to_dict()) == (2, theirs.to_dict("list"))
    ours["b"] = 0
    assert ours["b"].to_list() == [0, 0]
    with pytest.raises(ValueError, match="value has 3 rows; the frame has 2"):
        ours["c"] = [1, 2, 3]


def test_the_first_column_of_an_empty_frame_keeps_its_type_and_no_labels():
    value = np.array([5, 6], dtype="uint8")
    for given in (value, pd.Series(value, index=[5, 6]), Series(value, index=[5, 6])):
        d = DataFrame({})
        d["a"] = given
        assert (d["a"].dtype, d.index_names()) == (DType.UINT8, [])
        assert d.index.to_list() == DataFrame({}).assign(a=given).index.to_list() == [0, 1]


@pytest.mark.parametrize("value", [5, "x", None, 1.5])
def test_a_scalar_gives_an_empty_frame_a_column_with_no_rows_as_pandas(value):
    ours, theirs, assigned = DataFrame({}), pd.DataFrame({}), DataFrame({}).assign(a=value)
    ours["a"] = theirs["a"] = value
    assert (len(ours), ours.columns) == (len(theirs), list(theirs.columns)) == (0, ["a"])
    assert ours["a"].dtype == assigned["a"].dtype


def test_several_first_columns_give_an_empty_frame_its_rows():
    two = DataFrame({"x": [1, 2], "y": [3, 4]})
    for value in (np.array([[1, 3], [2, 4]]), two, [two["x"], two["y"]], [[1, 3], [2, 4]]):
        d = DataFrame({})
        d[["a", "b"]] = value
        assert d.to_dict() == {"a": [1, 2], "b": [3, 4]}
    d = DataFrame({})
    with pytest.raises(ValueError, match="column 'b' gets 1 rows; the frame has 2"):
        d[["a", "b"]] = [Series([1, 2]), Series([1])]
    assert d.columns == []


def test_a_frame_with_only_an_index_takes_no_other_row_count():
    d = DataFrame({"i": [1, 2]}).set_index("i")
    d["a"] = [5, 6]
    assert (d["a"].to_list(), d.index.to_list()) == ([5, 6], [1, 2])
    d = DataFrame({"i": [1, 2]}).set_index("i")
    with pytest.raises(ValueError, match="value has 3 rows; the frame has 2"):
        d["a"] = [1, 2, 3]


ROW = {
    "list": [7, 8],
    "tuple": (7, 8),
    "range": range(7, 9),
    "array": np.array([7, 8]),
    "objects": np.array([7, 8], dtype=object),
    "index": pd.Index([7, 8]),
    "extension": pd.array([7, 8]),
    "one": [7],
    "three": [7, 8, 9],
    "one_in_array": np.array([7]),
    "three_in_array": np.array([7, 8, 9]),
    "ragged_rows": [[7, 8], [9]],
    "empty": [],
}
ROWS = {
    "lists": [[7, 8], [9, 10]],
    "arrays": [np.array([7, 8]), np.array([9, 10])],
    "wide": [[7, 8, 9], [9, 10, 11]],
}
SEVERAL = {
    "set": lambda d, v: d.__setitem__(["a", "b"], v),
    "set_new": lambda d, v: d.__setitem__(["a", "n"], v),
    "loc": lambda d, v: d.loc.__setitem__((slice(None), ["a", "b"]), v),
    "loc_slice": lambda d, v: d.loc.__setitem__((slice(None), slice("a", "b")), v),
    "loc_row": lambda d, v: d.loc.__setitem__((0, ["a", "b"]), v),
    "loc_mask": lambda d, v: d.loc.__setitem__(([True, False, True][: len(d)], ["b", "a"]), v),
    "loc_labels": lambda d, v: d.loc.__setitem__(([1, 0], ["a", "b"]), v),
    "iloc": lambda d, v: d.iloc.__setitem__((slice(None), [0, 1]), v),
    "iloc_slice": lambda d, v: d.iloc.__setitem__((slice(1, None), slice(0, 2)), v),
    "iloc_row": lambda d, v: d.iloc.__setitem__((1, [1, 0]), v),
    "whole_row": lambda d, v: d.loc.__setitem__(0, v),
    "whole_mask": lambda d, v: d.__setitem__(
        type(d["a"])(np.array([True, False, True][: len(d)])), v
    ),
}


def _same_as_pandas(n, form, value):
    data = {"a": [0, 1, 2][:n], "b": [10, 11, 12][:n], "c": [20, 21, 22][:n]}
    ours, theirs = DataFrame(data), pd.DataFrame(data)
    try:
        SEVERAL[form](theirs, value)
    except ValueError:
        with pytest.raises(ValueError):
            SEVERAL[form](ours, value)
        assert ours.to_dict() == data
    else:
        SEVERAL[form](ours, value)
        assert ours.to_dict() == theirs.to_dict("list")


@pytest.mark.parametrize("n", [2, 3])
@pytest.mark.parametrize("form", SEVERAL)
@pytest.mark.parametrize("name", ROW)
def test_several_columns_take_one_value_each_as_pandas(n, form, name):
    _same_as_pandas(n, form, ROW[name])


@pytest.mark.parametrize("name", ROWS)
@pytest.mark.parametrize(
    ("n", "form"),
    [(3, form) for form in SEVERAL]
    + [(2, form) for form in ("set", "set_new", "loc", "loc_slice", "loc_labels", "iloc")],
)
def test_a_list_of_rows_is_a_2d_array_as_pandas(n, form, name):
    _same_as_pandas(n, form, ROWS[name])


def test_a_count_that_is_not_that_of_the_columns_is_named():
    d = _frame()
    for value in ([1, 2, 3], np.array([1, 2, 3])):
        with pytest.raises(ValueError, match="2 target columns but the value has 3 values"):
            d[["a", "b"]] = value
    with pytest.raises(ValueError, match="2 target columns but the value has 1 values"):
        d[["a", "b"]] = [1]


def test_each_of_several_columns_gets_a_value_of_its_own_type():
    moment = datetime.datetime(2020, 1, 1)
    d = DataFrame({"i": [1, 2], "s": ["x", "y"], "l": [[1], [2]], "f": [1.5, 2.5]})
    d[["i", "s", "l", "f"]] = [7, "z", [3, 4], None]
    assert d.to_dict() == {
        "i": [7, 7],
        "s": ["z", "z"],
        "l": [[3, 4], [3, 4]],
        "f": [None, None],
    }
    assert (d["i"].dtype, d["f"].dtype) == (DType.INT64, DType.FLOAT64)
    d.loc[0, ["i", "l", "new"]] = [None, [5], moment]
    assert d["i"].to_list() == [None, 7]
    assert d["l"].to_list() == [[5], [3, 4]]
    assert d["new"].to_list() == [moment, None]
    d[["m", "n"]] = [{"k": 1}, {"k": 2}]
    assert d["n"].to_list() == [{"k": 2}, {"k": 2}]


def test_the_values_of_an_array_keep_their_type_in_new_columns():
    d = DataFrame({"b": [0, 1]})
    d[["x", "y"]] = np.array([1, 2], dtype="uint8")
    d[["t", "u"]] = np.array([1, 2], dtype="datetime64[ns]")
    got = d.to_pandas()
    assert (got["x"].dtype, got["y"].tolist()) == ("uint8", [2, 2])
    assert (got["t"].dtype, got["u"].to_numpy().tolist()) == ("datetime64[ns]", [2, 2])
    d[["x", "b"]] = np.array([7, 8])
    assert (d["x"].dtype, d["x"].to_list(), d["b"].to_list()) == (DType.UINT8, [7, 7], [8, 8])


@pytest.mark.parametrize("value", [[1, "x"], [1, 1.5], np.array([1.0, 1.5]), [1, [2]]])
def test_a_value_that_does_not_fit_its_column_changes_no_column(value):
    data = {"a": [0, 1], "b": [10, 11]}
    for form in ("set", "loc", "iloc", "loc_row"):
        d = DataFrame(data)
        with pytest.raises(TypeError, match="cannot assign"):
            SEVERAL[form](d, value)
        assert d.to_dict() == data


@pytest.mark.parametrize("make", [Series, pd.Series, *POLARS])
def test_a_series_is_a_column_for_each_of_several_targets(make):
    d = DataFrame({"a": [0, 1], "b": [10, 11]})
    d[["a", "b"]] = make([7, 8])
    assert d.to_dict() == {"a": [7, 8], "b": [7, 8]}
    d[["a", "b"]] = [make([1, 2]), make([3, 4])]
    assert d.to_dict() == {"a": [1, 2], "b": [3, 4]}


def test_a_name_of_two_columns_takes_a_value_for_each():
    d = DataFrame({"a": [0, 1], "b": [2, 3], "c": [4, 5]}).rename(columns={"b": "a"})
    d[["a", "c"]] = [7, 8, 9]
    assert [d.iloc[:, i].to_list() for i in range(3)] == [[7, 7], [8, 8], [9, 9]]


INTEGERS = [f"{sign}int{bits}" for sign in ("", "u") for bits in (8, 16, 32, 64)]
FLOATS = ["float16", "float32", "float64"]
NUMBERS = [*INTEGERS, *FLOATS]


def _edges(dtype):
    """The values of ``dtype`` at and next to the edges of every number type."""
    if dtype in FLOATS:
        info = np.finfo(dtype)
        found = [0.0, -0.0, 1.0, -1.0, 1.5, 0.1, np.nan, np.inf, -np.inf, info.max, info.min]
        found += [info.tiny, 1e300, -1e300, 1e80, 65504.0, 65536.0, 2.0**24, 2.0**53, 2.0**63]
        found += [2.0**64, -(2.0**63), 127.0, 128.0, 255.0, 256.0, -128.0, -129.0, 2.0**63 - 1024]
        with np.errstate(over="ignore"):
            return sorted({np.dtype(dtype).type(v).item() for v in found}, key=repr)
    low, high = np.iinfo(dtype).min, np.iinfo(dtype).max
    powers = [2**k + d for k in (7, 8, 11, 15, 16, 24, 31, 32, 53, 63, 64) for d in (-1, 0, 1)]
    found = [0, 1, *powers, *(-p for p in powers), low, high]
    return sorted({v for v in found if low <= v <= high})


def _held(value, dtype):
    """``value`` as ``dtype`` holds it, or None when that changes it; a float is
    rounded to a smaller float, which is no change unless it turns infinite."""
    if dtype in INTEGERS:
        info = np.iinfo(dtype)
        whole = np.isfinite(value) and value == int(value)
        return int(value) if whole and info.min <= value <= info.max else None
    with np.errstate(over="ignore"):
        out = np.dtype(dtype).type(value).item()
    if isinstance(value, int):
        return out if out == value else None
    return out if np.isinf(out) == np.isinf(value) else None


@pytest.mark.parametrize("target", NUMBERS)
@pytest.mark.parametrize("source", NUMBERS)
def test_a_masked_write_of_numbers_keeps_each_value_or_raises(source, target):
    column = np.array([3, 4, 5], dtype=target)
    for value in _edges(source):
        array = np.array([1, value], dtype=source)
        want = _held(value, target)
        # A NaN of a pandas Series is a null, which every column takes.
        for given in (array, pd.Series(array)) if value == value else (array,):
            d = DataFrame({"c": Series(column)})
            if want is None:
                with pytest.raises(TypeError, match="do not fit"):
                    d.loc[[True, True, False], "c"] = given
                np.testing.assert_array_equal(d["c"].to_numpy(), column)
            else:
                d.loc[[True, True, False], "c"] = given
                expected = np.array([1, want, 5], dtype=target)
                np.testing.assert_array_equal(d["c"].to_numpy(), expected)
                assert d["c"].to_numpy().dtype == target


@pytest.mark.parametrize("target", NUMBERS)
@pytest.mark.parametrize("source", NUMBERS)
def test_a_masked_write_of_numbers_that_pandas_takes_exactly_is_taken(source, target):
    for value in _edges(source):
        theirs = pd.Series(np.array([3, 4], dtype=target))
        array = np.array([value], dtype=source)
        try:
            theirs.loc[[True, False]] = array
        except (TypeError, ValueError):
            continue
        # pandas turns an integer column that gets a NaN into floats, and lets a
        # few values that wrap or lose digits through.
        got = theirs.iloc[0].item()
        if theirs.dtype != target or (got != value and value == value):
            continue
        d = DataFrame({"c": Series(np.array([3, 4], dtype=target))})
        d.loc[[True, False], "c"] = array
        np.testing.assert_array_equal(d["c"].to_numpy(), theirs.to_numpy())


KINDS = {
    "bool": np.array([True, False]),
    "int": np.array([1, 0]),
    "float": np.array([1.0, 0.0]),
    "text": ["1", "0"],
    "bytes": [b"1", b"0"],
    "date": [datetime.date(2020, 1, 1), datetime.date(2020, 1, 2)],
    "timestamp": np.array([1, 2], dtype="datetime64[us]"),
    "duration": np.array([1, 2], dtype="timedelta64[us]"),
    "time": [datetime.time(1), datetime.time(2)],
    "decimal": [decimal.Decimal("1.50"), decimal.Decimal("2.50")],
    "list": [[1], [2]],
    "struct": [{"k": 1}, {"k": 2}],
}
# The kinds that hold the values of another kind as they are.
TAKES = {("int", "float"), ("float", "int"), ("int", "decimal"), ("date", "timestamp")}


@pytest.mark.parametrize("target", KINDS)
@pytest.mark.parametrize("source", KINDS)
def test_a_masked_write_of_another_kind_of_value_is_an_error(source, target):
    column, values = Series(KINDS[target]), Series(KINDS[source])
    d = DataFrame({"c": column})
    if source == target or (source, target) in TAKES:
        d.loc[[True, False], "c"] = values.head(1)
        assert (d["c"].dtype, d["c"].item(1)) == (column.dtype, column.item(1))
        one, two = d["c"].item(0), values.item(0)
        assert (one.date() if source == "date" != target else one) == two
    else:
        with pytest.raises(TypeError, match="do not fit"):
            d.loc[[True, False], "c"] = values.head(1)
        assert d["c"].equals(column)


def test_a_masked_write_of_only_nulls_fits_every_column():
    for values in KINDS.values():
        d = DataFrame({"c": Series(values)})
        d.loc[[True, False], "c"] = [None]
        assert (d["c"].dtype, d["c"].is_null().to_list()) == (Series(values).dtype, [True, False])


def test_a_masked_write_between_units_zones_and_scales_keeps_the_value():
    pa = pytest.importorskip("pyarrow")
    cases = [
        (pa.time64("ns"), pa.time32("s"), 5, 5_000_000_000),
        (pa.time32("s"), pa.time64("ns"), 5_000_000_000, 5),
        (pa.time32("s"), pa.time64("ns"), 5, None),
        (pa.timestamp("ns", "UTC"), pa.timestamp("s", "Asia/Tokyo"), 5, 5_000_000_000),
        (pa.timestamp("ns"), pa.timestamp("s"), 10**12, None),
        (pa.timestamp("ns"), pa.timestamp("ns", "UTC"), 5, None),
        (pa.timestamp("ns", "UTC"), pa.timestamp("ns"), 5, None),
        (pa.duration("s"), pa.duration("ns"), 5, None),
        (pa.decimal128(9, 2), pa.decimal128(9, 1), decimal.Decimal("1.5"), decimal.Decimal("1.50")),
        (pa.decimal128(9, 1), pa.decimal128(9, 2), decimal.Decimal("1.55"), None),
        (pa.decimal128(3, 2), pa.decimal128(9, 1), decimal.Decimal("10.5"), None),
    ]
    for target, source, value, want in cases:
        column = Series.from_arrow(pa.nulls(2, target))
        d = DataFrame({"c": column})
        given = Series.from_arrow(pa.array([value], source))
        if want is None:
            with pytest.raises(TypeError, match="do not fit"):
                d.loc[[True, False], "c"] = given
            assert d["c"].null_count == 2
        else:
            d.loc[[True, False], "c"] = given
            assert d["c"].to_arrow().equals(pa.array([want, None], target))


def test_one_value_that_a_number_column_cannot_hold_is_an_error():
    d = DataFrame({"f": Series(np.array([1, 2], dtype="float32")), "i": [1, 2]})
    for name, value in (("f", 1e80), ("f", 2**24 + 1), ("i", 1.5), ("i", np.nan), ("i", 2**63)):
        with pytest.raises(TypeError, match="cannot assign"):
            d.loc[0, name] = value
        with pytest.raises(TypeError, match="cannot assign"):
            d[name] = value
    d.loc[0, "f"], d.loc[0, "i"] = 0.1, 7.0
    assert d.to_dict() == {"f": [np.float32(0.1).item(), 2.0], "i": [7, 2]}
    assert (d["f"].dtype, d["i"].dtype) == (DType.FLOAT32, DType.INT64)
    d.loc[0, ["f", "i"]] = pd.NA
    assert d.to_dict() == {"f": [None, 2.0], "i": [None, 2]}


@pytest.mark.parametrize("dtype", ["datetime64[ns]", "timedelta64[ns]"])
def test_no_write_loses_a_nanosecond(dtype):
    column, seven = np.array([1, 2], dtype=dtype), np.array([7], dtype=dtype)

    def row(d, value):
        d.loc[2] = value

    def cell(d, value):
        d.loc[0, "a"] = value

    def cells(d, value):
        d.loc[0, ["a", "b"]] = value

    def rows(d, value):
        d.loc[:, ["a", "n"]] = value

    two = np.repeat(seven, 2)
    objects = np.empty(2, dtype=object)
    objects[:] = [seven[0], seven[0]]
    for write, values in (
        (row, [two, *(make(two) for make in (pd.Series, Series, *POLARS))]),
        (row, [objects, {"a": seven}, seven[0]]),
        (cell, [seven, pd.Series(seven), seven[0], pd.Series(seven)[0]]),
        (cells, [two, pd.Index(two), objects, {"a": seven, "b": seven[0]}, [two]]),
        (rows, [two, [two, two], np.array([two, two]), pd.array(two)]),
    ):
        for value in values:
            d = DataFrame({"a": Series(column), "b": Series(column)})
            write(d, value)
            assert d["a"].to_numpy()[2 if write is row else 0] == seven[0]
            assert d["a"].to_numpy().dtype == dtype


def test_a_new_row_takes_a_series_of_every_kind():
    for source, values in KINDS.items():
        d = DataFrame({"c": Series(values)})
        d.loc[2] = Series(values).tail(1)
        assert d["c"].to_list() == [*Series(values).to_list(), Series(values).item(1)]
        for name in (n for n in KINDS if n != source and (source, n) not in TAKES):
            d = DataFrame({"c": Series(KINDS[name])})
            with pytest.raises(TypeError, match="cannot assign to column 'c'"):
                d.loc[2] = Series(values).tail(1)
            assert len(d) == 2


def test_values_with_a_missing_text_go_into_several_columns():
    for value in (
        pd.array(["x", None], dtype="string"),
        pd.Index(["x", None], dtype=object),
        np.array(["x", pd.NA], dtype=object),
        np.array(["x", None], dtype=object),
    ):
        d = DataFrame({"a": ["p", "q"], "b": ["r", "s"]})
        d[["a", "b"]] = value
        assert d.to_dict() == {"a": ["x", "x"], "b": [None, None]}
        d.loc[2] = value
        assert d.to_dict() == {"a": ["x", "x", "x"], "b": [None, None, None]}


def test_a_list_of_arrays_keeps_the_type_of_the_arrays():
    d = DataFrame({"b": [0, 1]})
    d[["x", "y"]] = [np.array([1, 2], dtype="uint8"), np.array([3, 4], dtype="uint8")]
    assert (d["x"].dtype, d["x"].to_list(), d["y"].to_list()) == (DType.UINT8, [1, 3], [2, 4])
    big = 2**53 + 1
    d[["x", "y"]] = [np.array([big, 1]), np.array([5, 2], dtype="uint8")]
    assert (d["x"].to_list(), d["y"].to_list()) == ([big, 5], [1, 2])


FAILING = {
    "mapping": lambda d: d.loc.__setitem__(
        (0, ["a", "b"]), {"a": np.array([9]), "b": 1.5, "new": 1}
    ),
    "mapping_new": lambda d: d.loc.__setitem__(slice(None), {"new": 5, "b": [1]}),
    "mapping_whole": lambda d: d.__setitem__("a", {"a": 9, "b": "x"}),
    "per_column": lambda d: d.loc.__setitem__(
        ([True, False], ["new", "b"]), DataFrame({"x": [1], "y": ["z"]})
    ),
    "one_each": lambda d: d.__setitem__(["a", "new", "b"], [9, 9, 1.5]),
    "one_value": lambda d: d.__setitem__(["a", "s"], 9),
    "new_row": lambda d: d.loc.__setitem__(5, {"a": 9, "b": 1.5}),
}


@pytest.mark.parametrize("form", FAILING)
def test_a_failed_write_leaves_the_frame_as_it_was(form):
    pandas = pd.DataFrame({"a": pd.array([1, None], dtype="Int8"), "b": [3, 4], "s": ["x", "y"]})
    d = DataFrame.from_pandas(pandas)
    marks, before = dict(d._marks), d.to_dict()
    with pytest.raises((TypeError, ValueError)):
        FAILING[form](d)
    assert (d.to_dict(), d.columns, d.index_names()) == (before, ["a", "b", "s"], [])
    assert dict(d._marks) == marks


def test_a_mapping_writes_each_name_in_one_step():
    d = DataFrame({"a": [1, 2, 3], "b": [4, 5, 6]})
    d.loc[d["a"] > 1] = {"a": 0, "b": np.array([7, 8]), "n": 1.5}
    assert d.to_dict() == {"a": [1, 0, 0], "b": [4, 7, 8], "n": [None, 1.5, 1.5]}
    e = DataFrame({})
    e.loc[:] = {"a": [1, 2], "b": 5}
    assert e.to_dict() == {"a": [1, 2], "b": [5, 5]}


def test_a_lazy_write_reads_the_values_from_before_it():
    data = {"a": [1, 2, 3], "b": [4, 5, 6]}
    plan = DataFrame(data).lazy()
    plan.loc[col("a") > 1, ["a", "b"]] = 0
    assert plan.collect().to_dict() == {"a": [1, 0, 0], "b": [4, 0, 0]}
    plan = DataFrame(data).lazy()
    plan.loc[col("a") > 1, ["a", "b"]] = {"a": 0, "b": col("a") + 10}
    assert plan.collect().to_dict() == {"a": [1, 0, 0], "b": [4, 12, 13]}
    plan = DataFrame(data).lazy()
    with pytest.raises(TypeError, match="a number or an expression"):
        plan.loc[:, ["a", "b"]] = {"a": 0, "b": "x"}
    assert plan.collect().to_dict() == data


def test_a_polars_series_or_an_arrow_array_is_shared():
    pa = pytest.importorskip("pyarrow")
    for make in (pa.array, *POLARS):
        array = np.array([1.5, 2.5])
        value = make(array)
        d = DataFrame({"b": [0, 1]})
        d["a"] = value
        array[0] = 99.0
        assert d["a"].to_list() == Series(value).to_list() == np.asarray(value).tolist()


@pytest.mark.parametrize("zone", ["UTC", ""])
def test_times_of_another_zone_convert_and_no_zone_is_an_error(zone):
    pa = pytest.importorskip("pyarrow")
    column = Series.from_arrow(pa.array([1, 2], pa.timestamp("us", zone or None)))
    tokyo = Series.from_arrow(pa.array([7, 8], pa.timestamp("us", "Asia/Tokyo")))
    naive = Series.from_arrow(pa.array([7, 8], pa.timestamp("us")))
    good, bad = (tokyo, naive) if zone else (naive, tokyo)
    writes = (
        lambda d, v: d.__setitem__(["a", "b"], v.to_pandas().array),
        lambda d, v: d.loc.__setitem__(([True, True], "a"), v),
        lambda d, v: d.loc.__setitem__((0, "a"), v.item(0)),
        lambda d, v: d.loc.__setitem__((0, "a"), v.to_pandas()[0]),
        lambda d, v: d.loc.__setitem__(9, v),
        lambda d, v: d.__setitem__("a", v.item(0)),
    )
    for write in writes:
        d = DataFrame({"a": column, "b": column})
        write(d, good)
        assert (d["a"].timezone, d["a"].time_unit) == (column.timezone, column.time_unit)
        assert 7 in d["a"].cast("int64").to_list()
        d = DataFrame({"a": column, "b": column})
        with pytest.raises(TypeError, match="do not fit a column of times (in UTC|with no zone)"):
            write(d, bad)
        assert d["a"].equals(column) and len(d) == 2


def test_a_number_is_no_time():
    for dtype in ("datetime64[ns]", "timedelta64[ns]"):
        d = DataFrame({"t": Series(np.array([1, 2], dtype=dtype))})
        for value in (5, np.int64(5), True, 1.5, "x"):
            with pytest.raises(TypeError, match="cannot assign"):
                d.loc[0, "t"] = value


def test_a_list_goes_into_some_rows_only_when_it_fits():
    for dtype, value in (
        ("uint64", -1),
        ("int8", 300),
        ("int64", "7"),
        ("bool", 1),
        ("float64", True),
    ):
        d = DataFrame({"a": Series(np.array([1, 0], dtype=dtype))})
        for given in ([value], np.array([value]), value):
            with pytest.raises(TypeError, match="cannot assign"):
                d.loc[[0], "a"] = given
    d = DataFrame({"a": ["x", "y"]})
    with pytest.raises(TypeError, match="cannot cast int64 to string"):
        d.loc[[0], "a"] = [8]


def test_an_array_in_a_list_is_a_value_or_a_cell():
    d = DataFrame({"a": [0, 0], "b": [0, 0], "l": [[1], [2]]})
    d[["a", "b"]] = [np.array(1), np.array(2)]
    assert (d["a"].to_list(), d["b"].to_list()) == ([1, 1], [2, 2])
    d[["a", "l"]] = [7, np.array([3, 4])]
    assert (d["a"].to_list(), d["l"].to_list()) == ([7, 7], [[3, 4], [3, 4]])
    d.loc[0, ["a", "l"]] = [8, np.array([5])]
    assert (d["a"].to_list(), d["l"].to_list()) == ([8, 7], [[5], [3, 4]])
    d.loc[2, ["a", "l"]] = [9, [6, 6]]
    assert (d["a"].to_list(), d["l"].to_list()) == ([8, 7, 9], [[5], [3, 4], [6, 6]])
    before = d.to_dict()
    for value in ([np.zeros((3, 2)), np.zeros((3, 2))], [7, np.zeros((3, 2))]):
        with pytest.raises(ValueError, match="one dimension"):
            d[["a", "b"]] = value
    assert d.to_dict() == before


@pytest.mark.parametrize("n", [2, 3])
@pytest.mark.parametrize("key", ["a", ["a"], ["a", "c"]])
@pytest.mark.parametrize("form", ["set", "loc"])
def test_a_repeated_name_counts_each_of_its_columns_as_pandas(n, key, form):
    width = 2 if key != ["a", "c"] else 3
    for value in (
        list(range(7, 7 + width)),
        np.arange(7, 7 + width),
        np.arange(n * width).reshape(n, width),
        5,
        [7, 8, 9, 10],
    ):
        theirs = pd.DataFrame({"a": range(n), "b": range(n), "c": range(n)})
        ours = DataFrame.from_pandas(theirs).rename(columns={"b": "a"})
        theirs.columns = ["a", "a", "c"]
        failed = False
        try:
            theirs.__setitem__(key, value) if form == "set" else theirs.loc.__setitem__(
                (slice(None), key), value
            )
        except ValueError:
            failed = True
        write = ours if form == "set" else ours.loc
        at = key if form == "set" else (slice(None), key)
        if failed:
            with pytest.raises(ValueError):
                write[at] = value
        else:
            write[at] = value
        for i in range(3):
            assert ours.iloc[:, i].to_list() == theirs.iloc[:, i].tolist()
    with pytest.raises(ValueError, match="target columns but the value has 5 columns"):
        write[at] = np.zeros((n, 5))


def test_a_value_outside_the_rows_need_not_fit():
    d = DataFrame({"i": Series(np.array([1, 2, 3], dtype="int8")), "big": [7, 300, -300]})
    for given in (d["big"], np.array([7, 300, -300]), np.array([7, 1e300, np.nan])):
        d.loc[[True, False, False], "i"] = given
        assert (d["i"].to_list(), d["i"].dtype) == ([7, 2, 3], DType.INT8)
    with pytest.raises(TypeError, match="do not fit"):
        d.loc[[True, True, False], "i"] = d["big"]


def test_a_list_of_masked_arrays_keeps_its_nulls():
    d = DataFrame({"a": [0, 0], "b": [0, 0]})
    d[["a", "b"]] = [np.ma.array([1, 2], mask=[False, True]), np.array([3, 4])]
    assert d.to_dict() == {"a": [1, 3], "b": [None, 4]}


class _NoRoom:
    """Arrow data whose producer has no memory left."""

    def __arrow_c_stream__(self, requested_schema=None):
        raise MemoryError("no room")


@pytest.mark.parametrize("key", ["a", "new"])
def test_a_value_with_no_room_raises_a_memory_error(key):
    d = _frame()
    with pytest.raises(MemoryError, match="no room"):
        d[key] = _NoRoom()
    assert list(d.columns) == ["a", "b", "c"]
    assert _cols(d)["a"] == [1.0, 2.0, 3.0]
