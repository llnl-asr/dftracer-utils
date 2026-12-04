# SPDX-License-Identifier: MIT
"""sort_values, take, sample and nlargest/nsmallest on a frame with no index
find their row positions first and take the real columns once. The result is
the one the old path gave: the ops under a full row-number column."""

import numpy as np
import pandas as pd
import pytest

from dftracer.utils import DataFrame
from dftracer.utils import dftracer_utils_ext as _ext
from dftracer.utils._dataframe import _bound

FRAME = {
    "a": [3, 1, None, 2, 1, 3, 2, None, 1, 5],
    "b": [1.5, 2.5, 0.5, float("nan"), None, 2.5, 1.5, 9.0, 2.5, 0.5],
    "s": ["x", "y", None, "x", "z", "y", None, "x", "y", "z"],
    "k": [True, False, True, None, False, True, True, False, None, False],
}


# pandas folds a float NaN into a null; this engine keeps them apart.
NO_NAN = {k: [None if v != v else v for v in vs] for k, vs in FRAME.items()}


def frame() -> DataFrame:
    return DataFrame.from_dict(FRAME)


def same(new: DataFrame, old: DataFrame) -> None:
    assert new.columns == old.columns
    assert len(new) == len(old)
    pd.testing.assert_frame_equal(new.to_pandas(), old.to_pandas(), check_exact=False)
    assert list(new.index_names()) == list(old.index_names())


SORT_CASES = [
    ("a", True, "last"),
    ("a", False, "last"),
    ("a", True, "first"),
    ("a", False, "first"),
    ("b", True, "last"),
    ("b", False, "first"),
    ("s", True, "last"),
    ("s", False, "first"),
    ("k", True, "first"),
    (["a", "s"], True, "last"),
    (["a", "s"], [True, False], "last"),
    (["a", "s"], [False, True], "first"),
    (["s", "a", "b"], [True, False, True], "first"),
    (["k", "b"], False, "last"),
    (["a", "a"], [True, False], "last"),
    (["a", "b", "a"], [False, True, True], "first"),
]


@pytest.mark.parametrize("by, ascending, na_position", SORT_CASES)
def test_sort_values_matches_the_row_number_path(by, ascending, na_position):
    f = frame()
    new = f.sort_values(by, ascending=ascending, na_position=na_position)
    old = f._selecting(lambda g: g._sort_values(by, ascending, na_position))
    same(new, old)
    assert new.index_names() != []


@pytest.mark.parametrize("by, ascending, na_position", SORT_CASES)
def test_sort_values_matches_pandas(by, ascending, na_position):
    f = DataFrame.from_dict(NO_NAN)
    new = f.sort_values(by, ascending=ascending, na_position=na_position).to_pandas()
    keys = [by] if isinstance(by, str) else by
    if len(set(keys)) != len(keys):
        pytest.skip("pandas refuses a repeated key")
    ref = pd.DataFrame(NO_NAN).sort_values(
        by, ascending=ascending, na_position=na_position, kind="stable"
    )
    assert list(new.index) == list(ref.index)


def test_sort_values_ties_keep_input_order():
    f = DataFrame.from_dict({"a": [2, 1, 2, 1, 2], "v": [0, 1, 2, 3, 4]})
    out = f.sort_values("a").to_pandas()
    assert list(out["v"]) == [1, 3, 0, 2, 4]
    assert list(out.index) == [1, 3, 0, 2, 4]


def test_sort_values_empty_and_single_row():
    for data in ({"a": []}, {"a": [4]}):
        f = DataFrame.from_dict(data)
        same(f.sort_values("a"), f._selecting(lambda g: g._sort_values("a")))


def test_sort_values_position_key_name_does_not_clash():
    f = DataFrame.from_dict({"__dftu_pos__": [2, 1, 2], "b": [3, 2, 1]})
    new = f.sort_values(["__dftu_pos__", "b"])
    old = f._selecting(lambda g: g._sort_values(["__dftu_pos__", "b"]))
    same(new, old)


def test_sort_values_errors_as_before():
    f = frame()
    with pytest.raises(ValueError):
        f.sort_values("a", na_position="middle")
    with pytest.raises(Exception) as new:
        f.sort_values("nope")
    with pytest.raises(Exception) as old:
        f._selecting(lambda g: g._sort_values("nope"))
    assert type(new.value) is type(old.value)
    with pytest.raises(Exception) as new2:
        f.sort_values(["a", "s", "b"], ascending=[True, False])
    with pytest.raises(Exception) as old2:
        f._selecting(lambda g: g._sort_values(["a", "s", "b"], [True, False]))
    assert type(new2.value) is type(old2.value)
    same(
        f.sort_values(["a", "s"], ascending=[False]),
        f._selecting(lambda g: g._sort_values(["a", "s"], [False])),
    )


def test_sort_values_keeps_an_index():
    f = frame().set_index("s")
    new = f.sort_values("a")
    old = f._selecting(lambda g: g._sort_values("a"))
    same(new, old)


GATHER_CASES = [
    [0],
    [9, 0, 3],
    [2, 2, 2, 5, 5],
    [4, 3, 2, 1, 0],
    [1, -1, 3],
    [-1, -1],
    [],
]


@pytest.mark.parametrize("indices", GATHER_CASES)
def test_take_matches_the_row_number_path(indices):
    f = frame()
    same(f.take(indices), f._selecting(lambda g: g.gather(indices)))


@pytest.mark.parametrize("indices", [c for c in GATHER_CASES if c and min(c) >= 0])
def test_take_matches_pandas(indices):
    f = frame()
    ref = pd.DataFrame(FRAME).take(indices)
    assert list(f.take(indices).to_pandas().index) == list(ref.index)


def test_take_series_and_numpy_indices():
    f = frame()
    indices = [7, 1, 1, 0]
    for given in (DataFrame.from_dict({"i": indices})["i"], np.array(indices)):
        same(f.take(given), f._selecting(lambda g: g.gather(indices)))


def test_take_past_the_end_is_an_index_error():
    with pytest.raises(IndexError):
        frame().take([10])
    with pytest.raises(IndexError):
        frame().take([0, 99])


def test_take_keeps_an_index():
    f = frame().set_index("s")
    same(f.take([3, 0, 0]), f._selecting(lambda g: g.gather([3, 0, 0])))


@pytest.mark.parametrize("n", [0, 1, 3, 10, 25, -2])
@pytest.mark.parametrize("seed", [0, 7, 12345])
def test_sample_matches_the_row_number_path(n, seed):
    f = frame()
    same(f.sample(n, seed), f._selecting(lambda g: _bound(_ext.DataFrame.sample(g, n, seed))))


def test_sample_random_state_is_the_seed():
    f = frame()
    same(f.sample(4, random_state=9), f.sample(4, seed=9))


def test_sample_with_a_position_column_name():
    f = DataFrame.from_dict({"__dftu_pos__": [5, 6, 7, 8], "b": [1, 2, 3, 4]})
    same(
        f.sample(2, 3),
        f._selecting(lambda g: _bound(_ext.DataFrame.sample(g, 2, 3))),
    )


def test_sample_keeps_an_index():
    f = frame().set_index("s")
    same(f.sample(4, 1), f._selecting(lambda g: _bound(_ext.DataFrame.sample(g, 4, 1))))


@pytest.mark.parametrize("column", ["a", "b", "s"])
@pytest.mark.parametrize("n", [0, 1, 3, 20])
def test_nlargest_nsmallest_match_the_row_number_path(column, n):
    f = frame()
    for largest, op in ((True, f.nlargest), (False, f.nsmallest)):
        old = f._selecting(
            lambda g, largest=largest: _bound(_ext.DataFrame.topk(g, column, n, largest))
        )
        same(op(n, column), old)


@pytest.mark.parametrize("column", ["a", "b"])
@pytest.mark.parametrize("n", [1, 3, 20])
def test_nlargest_nsmallest_match_pandas(column, n):
    f = DataFrame.from_dict(
        {"a": [3, 1, 4, 1, 5, 9, 2, 6], "b": [0.5, 2.5, 1.5, 9.5, 3.5, 8.5, 7.5, 4.5]}
    )
    ref = f.to_pandas()
    if column == "a" and n >= len(ref) and int(pd.__version__.split(".")[0]) < 3:
        pytest.skip("pandas 2 puts the last of tied rows first when n covers every row")
    assert list(f.nlargest(n, column).to_pandas().index) == list(ref.nlargest(n, column).index)
    assert list(f.nsmallest(n, column).to_pandas().index) == list(ref.nsmallest(n, column).index)


def test_sort_values_on_a_nested_key_words_the_same_error():
    f = DataFrame.from_dict({"a": [[1], [2], [0]], "b": [1, 2, 3]})
    for by in ("a", ["a", "b"]):
        with pytest.raises(Exception) as new:
            f.sort_values(by)
        with pytest.raises(Exception) as old:
            f._selecting(lambda g, by=by: g._sort_values(by))
        assert type(new.value) is type(old.value)
        assert str(new.value) == str(old.value)
