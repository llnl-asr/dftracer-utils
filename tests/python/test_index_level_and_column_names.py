# SPDX-License-Identifier: MIT
"""Every frame method reads a column by its place, so a frame whose index level
shares its name with a data column, and one with two data columns of one name,
give the pandas answer.

==============================  =============================================================================
what                            test
==============================  =============================================================================
a method that pandas answers    test_a_method_gives_the_pandas_frame
a write in place                test_a_write_gives_the_pandas_frame
a method that pandas refuses    test_a_method_that_pandas_refuses_reads_the_data_column
a reduction, corr, cov, T       test_a_reduction_reads_each_column
an expression by name           test_an_expression_reads_the_data_column
to_pandas                       test_a_frame_leaves_for_pandas_with_every_column
an ordered category             test_to_pandas_keeps_the_order_of_categories_beside_a_repeated_name
a key that is a Series          test_a_series_key_groups_a_frame_under_an_index
a level to a taken name         test_a_level_cannot_become_a_second_column_of_its_name
a level that has no namesake    test_a_level_name_alone_still_names_the_level
each public method, by number   test_a_method_reads_each_column_by_its_number
each one that picks by name     test_a_name_means_each_column_that_has_it
one that picks rows only        test_a_method_that_picks_rows_keeps_every_column
one that makes other columns    test_a_method_that_makes_columns_refuses_a_repeated_name
one that reads the first        test_a_method_reads_the_first_column_of_a_name
one with no answer              test_a_method_refuses_a_repeated_name
a name that a method makes      test_a_name_that_a_method_makes_is_none_that_it_reads
a suffix that makes a repeat    test_a_merge_refuses_a_suffix_that_makes_a_repeated_name
a query under a level           test_a_query_under_a_level_reads_and_makes_the_named_columns
all of them under a level       test_a_level_with_the_name_of_a_column_changes_no_cell
the whole class                 test_every_method_of_a_frame_is_in_a_table
a group-by                      test_a_group_by_reads_the_column_and_not_the_level
a group-by of the column        test_a_group_by_has_the_column_as_its_key_and_not_the_level
a second frame                  test_a_level_of_the_other_frame_is_no_column
a join on labels                test_a_join_on_labels_keeps_the_column_and_the_level
a new column named as a level   test_a_new_column_can_have_the_name_of_a_level
a call by the shared name       test_a_call_by_the_shared_name_gives_the_pandas_rows_of_the_column
a step of a frame or a plan     test_a_step_under_a_level_with_the_name_of_a_column_reads_the_column
a plan, by number               test_a_plan_keeps_each_column_of_a_repeated_name
a plan that refuses             test_a_plan_refuses_a_repeated_name_before_it_runs
a new name beside a level       test_a_new_column_keeps_its_name_beside_a_level_with_the_name_of_a_column
the kind of a category          test_a_method_that_keeps_a_category_keeps_its_order
the order after a join          test_a_join_gives_a_category_order_to_the_column_it_came_from
JSON from Arrow                 test_arrow_json_of_each_text_type_is_a_json_column
==============================  =============================================================================
"""

import copy
import datetime as dt
import math
import os
import pickle
import re
import tempfile

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame, LazyFrame, Series, col, lit
from dftracer.utils._lazyframe import LazyScalar
from dftracer.utils._series_index import levels_of, names_of

PANDAS_2 = int(pd.__version__.split(".")[0]) < 3

#: The two frames, and the name that two columns of each have.
LEVEL, TWICE = "level", "twice"
SHARED = {LEVEL: "i", TWICE: "a"}


def _ours(kind):
    if kind == LEVEL:
        frame = DataFrame({"i": [1, 2, 3], "v": [20.0, None, 10.0], "z": [3, 3, 4]})
        return frame.set_index("i").rename({"v": "i"})
    frame = DataFrame({"a": [1, 2, 3], "b": [20.0, None, 10.0], "z": [3, 3, 4]})
    return frame.rename({"b": "a"})


def _pandas(kind):
    if kind == LEVEL:
        frame = pd.DataFrame({"i": [1, 2, 3], "v": [20.0, None, 10.0], "z": [3, 3, 4]})
        frame = frame.set_index("i")
        frame.columns = ["i", "z"]
        return frame
    frame = pd.DataFrame({"a": [1, 2, 3], "b": [20.0, None, 10.0], "z": [3, 3, 4]})
    frame.columns = ["a", "a", "z"]
    return frame


def _cell(value):
    if value is None or value is pd.NA or value != value:
        return None
    if isinstance(value, np.generic):
        value = value.item()
    return float(value) if isinstance(value, int) and not isinstance(value, bool) else value


def _cells(values):
    return [_cell(v) for v in values]


def _seen(got):
    """``got`` by place: the index names and levels, the column names and their
    values, in order. Two columns of one name stay two."""
    if isinstance(got, pd.DataFrame):
        levels = [_cells(got.index.get_level_values(i)) for i in range(got.index.nlevels)]
        columns = [_cells(got.iloc[:, i]) for i in range(got.shape[1])]
        return list(got.index.names), levels, list(got.columns), columns
    if isinstance(got, pd.Series):
        return got.name, _cells(got), _cells(got.index)
    if isinstance(got, DataFrame):
        table = got.to_arrow()
        names = table.column_names
        index = got.index_names()
        # A level is the first column of its name.
        at = [names.index(n) for n in index]
        values = [_cells(c.to_pylist()) for c in table.columns]
        rest = [i for i in range(len(names)) if i not in at]
        levels = [values[i] for i in at] or [_cells(range(len(got)))]
        shown = [None if n.startswith("__index_level") else n for n in index] or [None]
        return shown, levels, [names[i] for i in rest], [values[i] for i in rest]
    if isinstance(got, Series):
        return got.name, _cells(got.to_list()), _cells(got.index.to_list())
    if isinstance(got, (list, tuple)):
        return [_seen(v) for v in got]
    return got if isinstance(got, str) else _cell(got)


#: method: a call of a frame and the shared name.
METHODS = {
    "reset_index drop": lambda f, n: f.reset_index(drop=True),
    "reset_index level drop": lambda f, n: f.reset_index(level=0, drop=True),
    "set_index": lambda f, n: f.set_index("z"),
    "set_index append": lambda f, n: f.set_index("z", append=True),
    "set_index append reset one": lambda f, n: f.set_index("z", append=True).reset_index(level="z"),
    "drop shared": lambda f, n: f.drop(columns=[n]),
    "drop other": lambda f, n: f.drop(columns=["z"]),
    "[[shared]]": lambda f, n: f[[n]],
    "[[other, shared]]": lambda f, n: f[["z", n]],
    "[mask]": lambda f, n: f[f["z"] == 3],
    "filter like": lambda f, n: f.filter(like=n),
    "filter regex": lambda f, n: f.filter(regex="^" + n),
    "fillna": lambda f, n: f.fillna(0),
    "fillna shared": lambda f, n: f.fillna({n: 0}),
    "fillna other": lambda f, n: f.fillna({"z": 0}),
    "rename shared": lambda f, n: f.rename(columns={n: "x"}),
    "rename to shared": lambda f, n: f.rename(columns={"z": n}),
    "astype": lambda f, n: f.astype("float32"),
    "astype shared": lambda f, n: f.astype({n: "float32"}),
    "astype other": lambda f, n: f.astype({"z": "float64"}),
    "assign shared": lambda f, n: f.assign(**{n: 5}),
    "assign new": lambda f, n: f.assign(w=5),
    "sort_values": lambda f, n: f.sort_values("z", ascending=False),
    "sort_index": lambda f, n: f.sort_index(ascending=False),
    "head": lambda f, n: f.head(2),
    "tail": lambda f, n: f.tail(1),
    "iloc rows": lambda f, n: f.iloc[1:],
    "iloc list": lambda f, n: f.iloc[[2, 0]],
    "iloc column 0": lambda f, n: f.iloc[:, 0],
    "iloc column 1": lambda f, n: f.iloc[:, 1],
    "iloc columns": lambda f, n: f.iloc[:, [1]],
    "iloc cell 0": lambda f, n: f.iloc[0, 0],
    "iloc cell 1": lambda f, n: f.iloc[0, 1],
    "loc rows": lambda f, n: f.loc[[1]],
    "loc columns": lambda f, n: f.loc[:, [n]],
    "loc rows and columns": lambda f, n: f.loc[[1], [n, "z"]],
    "loc mask": lambda f, n: f.loc[f["z"] == 3, ["z"]],
    "columns": lambda f, n: list(f.columns),
    "keys": lambda f, n: list(f.keys()),
    "itertuples": lambda f, n: [tuple(row) for row in f.itertuples()],
    "isna": lambda f, n: f.isna(),
    "dropna": lambda f, n: f.dropna(),
    "add_prefix": lambda f, n: f.add_prefix("p_"),
    "abs": lambda f, n: f.abs(),
}

#: The methods that pandas gives for a level's name only: with two data columns
#: it refuses the call, or it gives a frame where this one has a typed Series.
LEVEL_METHODS = {
    "[shared]": lambda f, n: f[n],
    "[shared].loc": lambda f, n: f[n].loc[1],
    "[shared].sum": lambda f, n: f[n].sum(),
    "loc column": lambda f, n: f.loc[:, n],
    "loc cell": lambda f, n: f.loc[1, n],
    "items": lambda f, n: [(name, column) for name, column in f.items()],
    "iloc row": lambda f, n: [f.iloc[0][name] for name in (n, "z")],
    "drop_duplicates": lambda f, n: f.drop_duplicates(),
    "drop_duplicates subset": lambda f, n: f.drop_duplicates(["z"]),
    "groupby head": lambda f, n: f.groupby("z").head(1),
    "groupby sum": lambda f, n: f.groupby("z").sum(),
    "groupby shared sum": lambda f, n: f.groupby("z")[n].sum(),
    "groupby cumsum": lambda f, n: f.groupby("z").cumsum(),
    "groupby shift": lambda f, n: f.groupby("z").shift(1),
    "filter items": lambda f, n: f.filter(items=[n]),
    "reindex": lambda f, n: f.reindex([3, 1]),
    "shift": lambda f, n: f.shift(1),
    "+": lambda f, n: f + 1,
    "+ frame": lambda f, n: f + f,
    "diff": lambda f, n: f.diff(),
    "cumsum": lambda f, n: f.cumsum(),
    "pct_change": lambda f, n: f.pct_change(),
    "replace": lambda f, n: f.replace(3, 9),
    "isin": lambda f, n: f.isin([3]),
    "combine": lambda f, n: f.combine(f, lambda a, b: a + b),
    "combine_first": lambda f, n: f.combine_first(f),
    "to_numpy": lambda f, n: [list(row) for row in f.fillna(0).to_numpy()],
    "nlargest": lambda f, n: f.nlargest(1, n),
    "nsmallest": lambda f, n: f.nsmallest(1, n),
    "select_dtypes": lambda f, n: f.select_dtypes("float64"),
    "apply": lambda f, n: f.apply(lambda column: column * 2),
    "query": lambda f, n: f.query(f"{n} > 15"),
    "merge": lambda f, n: f.merge(f.reset_index(drop=True)[["z"]].drop_duplicates(), on="z"),
    "melt": lambda f, n: f.melt(id_vars="z", value_vars=[n]),
    "pivot_table": lambda f, n: [
        f.pivot_table(values=n, index="z", columns="z").fillna(0).iloc[:, k].to_list()
        for k in (-2, -1)
    ],
    "stack": lambda f, n: f.fillna(0).stack().to_list(),
}

CASES = [(kind, name) for kind in (LEVEL, TWICE) for name in METHODS]
CASES += [(LEVEL, name) for name in LEVEL_METHODS if not (PANDAS_2 and name == "pct_change")]


@pytest.mark.parametrize("kind, method", CASES)
def test_a_method_gives_the_pandas_frame(kind, method):
    call = {**METHODS, **LEVEL_METHODS}[method]
    frame, shared = _ours(kind), SHARED[kind]
    before = _seen(frame)
    assert _seen(call(frame, shared)) == _seen(call(_pandas(kind), shared))
    assert _seen(frame) == before


def _write(name):
    def run(f, n):
        if name == "[shared] =":
            f[n] = 7
        elif name == "loc cell =":
            f.loc[1, n] = 7
        elif name == "loc column =":
            f.loc[:, n] = 7
        elif name == "iloc cell =":
            f.iloc[0, 1] = 7
        elif name == "pop":
            f.pop(n)
        else:
            f.insert(0, "w", 5)
        return f

    return run


WRITES = ["[shared] =", "loc cell =", "loc column =", "iloc cell =", "pop", "insert"]


@pytest.mark.parametrize("kind", [LEVEL, TWICE])
@pytest.mark.parametrize("write", WRITES)
def test_a_write_gives_the_pandas_frame(kind, write):
    run = _write(write)
    assert _seen(run(_ours(kind), SHARED[kind])) == _seen(run(_pandas(kind), SHARED[kind]))


def test_a_method_that_pandas_refuses_reads_the_data_column():
    level = _ours(LEVEL)
    down = level.sort_values("i", ascending=False)
    assert _seen(down)[1:] == ([[1.0, 3.0, 2.0]], ["i", "z"], [[20.0, 10.0, None], [3.0, 4.0, 3.0]])
    counted = level.groupby("i").sum()
    assert _seen(counted) == (["i"], [[10.0, 20.0]], ["z"], [[4.0, 3.0]])
    both = _ours(TWICE).filter(items=["a"])
    assert _seen(both)[2:] == (["a", "a"], [[1.0, 2.0, 3.0], [20.0, None, 10.0]])


REDUCTIONS = ["sum", "mean", "min", "count", "nunique", "median", "idxmax", "quantile"]


@pytest.mark.parametrize("kind", [LEVEL, TWICE])
def test_a_reduction_reads_each_column(kind):
    frame, theirs = _ours(kind), _pandas(kind)
    for name in REDUCTIONS:
        row = getattr(frame, name)()
        want = getattr(theirs, name)()
        assert row.columns == list(want.index), name
        assert [s[0] for _, s in row.items()] == pytest.approx(list(want)), name
    row = frame.apply(lambda column: column.max())
    assert row.columns == frame.columns
    assert [s[0] for _, s in row.items()] == list(theirs.max())
    for name in ("corr", "cov"):
        table = getattr(frame, name)()
        want = getattr(theirs, name)()
        assert table.columns == ["column", *want.columns]
        got = [s.to_list() for _, s in table.items()][1:]
        for ours, column in zip(got, range(len(got))):
            cells = [math.nan if v is None else v for v in ours]
            assert cells == pytest.approx(list(want.iloc[:, column]), nan_ok=True), name
    turned = frame.fillna(0).T
    assert turned["column"].to_list() == frame.columns
    assert turned["0"].to_list() == list(theirs.fillna(0).iloc[0])


def test_an_expression_reads_the_data_column():
    frame = _ours(LEVEL)
    assert frame.assign(w=col("i") * 2)["w"].to_list() == [40.0, None, 20.0]
    assert frame.filter(col("i") > 15).index.to_list() == [1]
    assert frame.select("i")["i"].to_list() == [20.0, None, 10.0]
    joined = frame.join(DataFrame({"i": [10.0, 20.0], "w": [1, 2]}), on="i")
    assert sorted(joined["w"].to_list()) == [1, 2]


@pytest.mark.parametrize("kind", [LEVEL, TWICE])
@pytest.mark.parametrize("arrow", [False, True])
def test_a_frame_leaves_for_pandas_with_every_column(kind, arrow):
    assert _seen(_ours(kind).to_pandas(arrow=arrow)) == _seen(_pandas(kind))


@pytest.mark.parametrize("call", [lambda f: f.reset_index(), lambda f: f.reset_index(level="i")])
def test_a_level_cannot_become_a_second_column_of_its_name(call):
    for frame in (_ours(LEVEL), _pandas(LEVEL)):
        with pytest.raises(ValueError, match="cannot insert i, already exists"):
            call(frame)


def test_a_level_name_alone_still_names_the_level():
    frame = DataFrame({"k": [2, 1], "v": [5, 6]}).set_index("k")
    assert frame["k"].to_list() == [2, 1]
    assert _seen(frame.rename({"k": "q"})) == (["q"], [[2.0, 1.0]], ["v"], [[5.0, 6.0]])
    assert _seen(frame.rename(columns={"k": "q"})) == (["k"], [[2.0, 1.0]], ["v"], [[5.0, 6.0]])
    assert frame.with_columns((col("k") + 1).alias("w")).to_dict() == {
        "v": [5, 6],
        "w": [3, 2],
    }
    assert frame.sort_values("k").index.to_list() == [1, 2]


def test_to_pandas_keeps_the_order_of_categories_beside_a_repeated_name():
    levels = pd.CategoricalDtype(["low", "high"], ordered=True)
    theirs = pd.DataFrame(
        {"a": [1, 2], "x": [3, 4], "c": pd.Categorical(["high", "low"], dtype=levels)}
    )
    ours = DataFrame.from_pandas(theirs).rename({"x": "a"}).to_pandas()
    pd.testing.assert_frame_equal(ours, theirs.rename(columns={"x": "a"}))


@pytest.mark.parametrize("dropna", [False, True])
def test_a_series_key_groups_a_frame_under_an_index(dropna):
    theirs = pd.DataFrame({"i": [1, 2, 3], "b": [3, 4, 3], "c": [1, 1, 1]}).set_index("i")
    ours = DataFrame.from_pandas(theirs)
    out = ours.groupby(ours["b"], dropna=dropna)["c"].sum()
    assert out.to_list() == theirs.groupby(theirs["b"], dropna=dropna)["c"].sum().to_list()


# Each public method runs on a frame a, b, c and on the same frame named a, a, c, and
# the two answers have the same cells by number. A method that takes names gets "a" on
# the second frame and both names on the first. The class itself gives the methods.


def _abc(twin=False, marked=False):
    frame = DataFrame({"a": [1, 1, 3], "b": [20.0, None, 10.0], "c": [3, 3, 4]})
    if marked:
        order = pd.CategoricalDtype(["low", "high"], ordered=True)
        theirs = pd.DataFrame({"c": pd.Categorical(["low", "low", "high"], dtype=order)})
        kept = DataFrame.from_pandas(theirs)
        frame = kept.assign(a=frame["a"], b=frame["b"])[["a", "b", "c"]]
        assert list(frame._marks) == ["c"]
    return frame.rename({"b": "a"}) if twin else frame


def _days():
    return Series.from_list([dt.datetime(2024, 1, d) for d in (1, 2, 3)])


def _on_days(f):
    """``f`` with one row a day."""
    return f.assign(t=_days()).set_index("t")


def _two_levels(f):
    levels = {"p": Series.from_list(["x", "x", "y"]), "q": Series.from_list([1, 2, 1])}
    return f.assign(**levels).set_index(["p", "q"])


def _changed(change):
    """The frame after a method that changes it in place."""

    def run(f, *names):
        change(f, *names)
        return f

    return run


def _in_file(write, read):
    """What ``read`` finds in the file that ``write`` made."""

    def run(f):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "f")
            write(f, path)
            return read(path)

    return run


def _bytes_of(path):
    with open(path, "rb") as file:
        return file.read()


def _collected(got):
    return got.collect() if isinstance(got, (LazyFrame, LazyScalar)) else got


def _beside(f, frame):
    """``frame``, as a plan beside a plan ``f``."""
    return frame.lazy() if isinstance(f, LazyFrame) else frame


def _with(f, **columns):
    return _beside(f, _collected(f).assign(**columns))


def _right(f, n="c"):
    """The rows of ``n`` one time each, to join on."""
    return _beside(f, DataFrame({n: _collected(f)[n].unique().to_list(), "w": [7, 8]}))


def _on_groups(f):
    return _with(f, g=1, h=Series.from_list([1, 2, 2]))


def _lists():
    return Series.from_list([[1, 2], [3], [4]])


def _spans(f):
    return _beside(f, DataFrame({"lo": [3], "hi": [3], "w": [7]}))


def _plus(a, b):
    return a + b


BINARY = [
    *("add", "sub", "mul", "div", "truediv", "floordiv", "mod", "pow", "subtract", "multiply"),
    *("divide", "radd", "rsub", "rmul", "rdiv", "rtruediv", "rfloordiv", "rmod", "rpow"),
    *("eq", "ne", "lt", "le", "gt", "ge"),
    *(f"__{op}__" for op in ("add", "sub", "mul", "truediv", "floordiv", "mod", "pow")),
    *(f"__r{op}__" for op in ("add", "sub", "mul", "truediv", "floordiv", "mod", "pow")),
]
NO_ARGUMENT = [
    *("abs", "bfill", "backfill", "ffill", "pad", "cummax", "cummin", "cumprod", "cumsum"),
    *("diff", "pct_change", "interpolate", "isna", "isnull", "notna", "notnull", "rank"),
    *("round", "convert_dtypes", "infer_objects", "copy", "clone", "clear", "reverse", "shift"),
    *("dropna", "drop_nulls", "drop_nans", "drop_duplicates", "unique", "head", "tail", "limit"),
    *("all", "any", "count", "idxmax", "idxmin", "kurt", "kurtosis", "max", "mean", "median"),
    *("min", "mode", "null_count", "nunique", "prod", "product", "quantile", "sem", "skew"),
    *("std", "sum", "var", "corr", "cov", "describe", "is_duplicated", "is_unique", "is_empty"),
    *("duplicated", "n_unique", "max_horizontal", "mean_horizontal", "min_horizontal"),
    *("sum_horizontal", "first_valid_index", "last_valid_index", "to_numpy", "to_records"),
    *("rows", "info", "to_string", "to_html", "to_csv", "transpose", "swapaxes"),
    *("stack", "get_columns", "memory_usage", "squeeze", "keys", "to_arrow"),
    *("to_pandas", "iter_columns", "iter_rows", "iter_slices", "iterrows", "items", "itertuples"),
    *("select_dtypes", "to_series", "__neg__", "__copy__", "__len__"),
    *("with_row_index", "sort_index", "reset_index", "index_levels", "to_ipc", "to_bytes"),
]
PROPERTIES = [
    *("T", "axes", "columns", "column_names", "dtypes", "empty", "height", "names", "ndim"),
    *("num_columns", "num_rows", "shape", "size", "values", "width", "index", "nlevels"),
]

#: The methods that read no column by its name.
BY_NUMBER = {
    **{n: lambda f, n=n: getattr(f, n)(2) for n in BINARY},
    **{n: lambda f, n=n: getattr(f, n)() for n in NO_ARGUMENT},
    **{n: lambda f, n=n: getattr(f, n) for n in PROPERTIES},
    "__deepcopy__": copy.deepcopy,
    "item": lambda f: (f.item(0, 1), f.item(0, 2)),
    "update": _changed(lambda f: f.update(f + 1)),
    "__arrow_c_stream__": lambda f: DataFrame.from_arrow(f),
    "add_prefix": lambda f: f.add_prefix("p_"),
    "add_suffix": lambda f: f.add_suffix("_s"),
    "agg": lambda f: f.agg("sum"),
    "aggregate": lambda f: f.aggregate(["sum", "max"]),
    "align": lambda f: f.align(f),
    "apply": lambda f: f.apply(lambda column: column * 2),
    "applymap": lambda f: f.fillna(0).applymap(lambda cell: cell + 1),
    "asfreq": lambda f: _on_days(f).asfreq("12h"),
    "assign": lambda f: f.assign(w=5),
    "astype": lambda f: f.astype("float32"),
    "at": lambda f: f.at[1, "c"],
    "at_time": lambda f: _on_days(f).at_time("00:00"),
    "between_time": lambda f: _on_days(f).between_time("00:00", "01:00"),
    "cast": lambda f: f.cast("float32"),
    "clip": lambda f: f.clip(2, 10),
    "combine": lambda f: f.combine(f, _plus),
    "combine_first": lambda f: f.combine_first(f.head(2)),
    "compare": lambda f: f.compare(f + 1),
    "concat": lambda f: f.concat(f),
    "corrwith": lambda f: f.corrwith(f),
    "dot": lambda f: f.fillna(0).dot(f.fillna(0)["c"]),
    "drop": lambda f: f.drop(columns="c"),
    "droplevel": lambda f: _two_levels(f).droplevel("q"),
    "equals": lambda f: (f.equals(f.copy()), f.equals(f + 1)),
    "ewm": lambda f: f.ewm(alpha=0.5).mean(),
    "expanding": lambda f: f.expanding().sum(),
    "fill_nan": lambda f: f.fill_nan(0),
    "fill_null": lambda f: f.fill_null(0),
    "fillna": lambda f: f.fillna(0),
    "filter": lambda f: f.filter(f["c"] == 3),
    "first": lambda f: _on_days(f).first("1D"),
    "from_arrow": lambda f: DataFrame.from_arrow(f.to_arrow()),
    "from_pandas": lambda f: DataFrame.from_pandas(f.to_pandas()),
    "gather": lambda f: f.gather([2, 0]),
    "gather_every": lambda f: f.gather_every(2),
    "get_level_values": lambda f: _two_levels(f).get_level_values("q"),
    "hstack": lambda f: f.hstack([Series.from_list([7, 8, 9]).rename("w")]),
    "iat": lambda f: (f.iat[0, 1], f.iat[0, 2]),
    "iloc": lambda f: f.iloc[[2, 0], [2, 1]],
    "insert": _changed(lambda f: f.insert(1, "w", 5)),
    "isin": lambda f: f.isin([3, 10]),
    "last": lambda f: _on_days(f).last("1D"),
    "lazy": lambda f: f.lazy().collect(),
    "loc": lambda f: f.loc[[2, 0]],
    "map": lambda f: f.fillna(0).map(lambda cell: cell + 1),
    "mask": lambda f: f.mask(f["c"] == 3),
    "pipe": lambda f: f.pipe(lambda g: g),
    "reduce": lambda f: f.reduce("sum"),
    "reindex": lambda f: f.reindex([2, 0, 9]),
    "reindex_like": lambda f: f.reindex_like(f.head(2)),
    "remove": lambda f: f.remove(f["c"] == 3),
    "rename": lambda f: f.rename(columns={"c": "w"}),
    "rename_axis": lambda f: f.rename_axis("r"),
    "reorder_levels": lambda f: _two_levels(f).reorder_levels(["q", "p"]),
    "replace": lambda f: f.replace(3, 9),
    "resample": lambda f: _on_days(f).resample("2D").sum(),
    "resample on": lambda f: f.assign(t=_days()).resample("2D", on="t").sum(),
    "rolling": lambda f: f.rolling(2).sum(),
    "row": lambda f: f.row(0),
    "sample": lambda f: f.sample(2),
    "select": lambda f: f.select("c"),
    "select_seq": lambda f: f.select_seq("c"),
    "set_axis": lambda f: f.set_axis(["x", "y", "z"]),
    "set_index": lambda f: f.set_index("c"),
    "set_names": lambda f: f.set_names(["x", "y", "z"]),
    "share": lambda f: f.share(),
    "slice": lambda f: f.slice(1, 1),
    "swaplevel": lambda f: _two_levels(f).swaplevel(),
    "take": lambda f: f.take([2, 0]),
    "transform": lambda f: f.transform(lambda column: column * 2),
    "truncate": lambda f: f.truncate(1, 2),
    "tz_localize": lambda f: _on_days(f).tz_localize("UTC"),
    "tz_convert": lambda f: _on_days(f).tz_localize("UTC").tz_convert("Asia/Tokyo"),
    "union": lambda f: f.union(f),
    "unstack": lambda f: _two_levels(f).unstack(),
    "vstack": lambda f: f.vstack(f),
    "where": lambda f: f.where(f["c"] == 3),
    "with_column": lambda f: f.with_column("w", f["c"]),
    "with_columns_seq": lambda f: f.with_columns_seq(w=f["c"]),
    "with_index": lambda f: f.with_index(["c"]),
    "xs": lambda f: _two_levels(f).xs("x"),
    "write_ipc": _in_file(DataFrame.write_ipc, lambda p: pa.ipc.open_stream(p).read_all()),
    "write_csv": _in_file(DataFrame.write_csv, _bytes_of),
    "to_feather": _in_file(DataFrame.to_feather, lambda p: pa.ipc.open_file(p).read_all()),
    "__arrow_c_array__": pa.record_batch,
    "__contains__": lambda f: ("a" in f, "w" in f),
    "__repr__": repr,
    "__reduce_ex__": lambda f: pickle.loads(pickle.dumps(f)),
    "index_names": lambda f: f.set_index("c").index_names(),
}

#: The methods that pick or order rows by the column ``n``, and the expressions of it:
#: the other columns keep their places.
ROWS_ONLY = {
    "hash_partition": lambda f, n: f.hash_partition(n, 2),
    "nlargest": lambda f, n: f.nlargest(1, n),
    "nsmallest": lambda f, n: f.nsmallest(1, n),
    "bottom_k": lambda f, n: f.bottom_k(1, by=n),
    "top_k": lambda f, n: f.top_k(1, by=n),
    "topk": lambda f, n: f.topk(n, 1),
    "partition_by": lambda f, n: f.partition_by(n),
    "partition_id": lambda f, n: f.partition_id([n], 2),
    "query": lambda f, n: f.query(f"{n} == 3"),
    "sort": lambda f, n: f.sort(n, descending=True),
    "sort_by": lambda f, n: f.sort_by(n, True),
    "sort_by_multi": lambda f, n: f.sort_by_multi([n], True),
    "sort_values": lambda f, n: f.sort_values(n, ascending=False),
    "with_columns": lambda f, n: f.with_columns((col(n) + 1).alias("w")),
    "eval": lambda f, n: f.eval(f"m = {n} + 1"),
    "query duql": lambda f, n: f.query(duql=f"{n} == 3"),
    "filter": lambda f, n: f.filter(col(n) == 3),
    "remove": lambda f, n: f.remove(col(n) == 3),
    "select": lambda f, n: f.select((col(n) + 1).alias("m")),
    "with_column": lambda f, n: f.with_column("m", col(n) + 1),
    "is_sorted": lambda f, n: f.is_sorted(n),
    "sort two keys": lambda f, n: f.sort([n, "c"], descending=[True, False]),
}

#: The methods that find the column ``n`` by name and make others. A plan has some too.
MAKES_COLUMNS = {
    "to_dummies": lambda f, n="c": f.to_dummies(n),
    "unnest": lambda f, n="x": _with(f, **{n: _lists()}).unnest(n),
    "explode": lambda f, n="x": _with(f, **{n: _lists()}).explode(n),
    "group_by_dynamic": lambda f, n="c": f.group_by_dynamic(n, 2, aggs=["count"]),
    "group_by_dynamic value": lambda f, n="c": f.group_by_dynamic("c", 2, aggs=[f"sum:{n}:m"]),
    "gap_fill": lambda f, n="c": f.unique([n]).gap_fill(None, n, 1, n),
    "gap_fill value": lambda f, n="c": f.unique(["c"]).gap_fill(None, "c", 1, n),
    "join": lambda f, n="c": f.join(_right(f, n), on=n),
    "join left_on": lambda f, n="c": f.join(_right(f).rename({"c": "k"}), left_on=n, right_on="k"),
    "join right": lambda f, n="c": _right(f, n).join(f, on=n),
    "join right_on": lambda f, n="c": _right(f).rename({"c": "k"}).join(f, left_on="k", right_on=n),
    "join twice": lambda f, n="c": f.join(f, on=n),
    "merge": lambda f, n="c": f.merge(_right(f, n), on=n),
    "merge shared": lambda f, n="c": f.merge(_right(f, n)),
    "merge right": lambda f, n="c": _right(f, n).merge(f, on=n),
    "window": lambda f, n="c": f.window([n], [n], [("row_number", "n")]),
    "window value": lambda f, n="c": f.window(None, ["c"], [("running_sum", n, "n")]),
    "pivot": lambda f, n="c": f.pivot(n, n, n),
    "pivot_table": lambda f, n="c": f.pivot_table(values=n, index=n, columns=n),
    "pivot_table median": lambda f, n="c": _on_groups(f).pivot_table(
        values=n, index="g", columns="h", aggfunc="median"
    ),
    "groupby": lambda f, n="c": f.groupby(n).size(),
    "groupby agg dict": lambda f, n="c": _on_groups(f).groupby("g").agg({n: "sum"}),
    "groupby agg pair": lambda f, n="c": f.groupby("c").agg(m=(n, "sum")),
    "groupby agg nunique": lambda f, n="c": f.groupby("c").agg(m=(n, "nunique")),
    "groupby agg expression": lambda f, n="c": f.groupby("c").agg((col(n).sum() + 1).alias("m")),
    "groupby column": lambda f, n="c": _on_groups(f).groupby("g")[n].sum(),
    "groupby columns": lambda f, n="c": _on_groups(f).groupby("g")[[n]].cumsum(),
    "groupby groups": lambda f, n="c": f.groupby(n).groups,
    "groupby ngroup": lambda f, n="c": f.groupby(n).ngroup(),
    "groupby head": lambda f, n="c": f.groupby(n).head(1),
    "groupby nth": lambda f, n="c": f.groupby(n).nth(0),
    "groupby get_group": lambda f, n="c": f.groupby(n).get_group(3),
    "groupby resample": lambda f, n="c": _on_groups(f).groupby("g").resample(2, on=n).size(),
    "group_by": lambda f, n="c": f.group_by(n, "count"),
    "group_by value": lambda f, n="c": f.group_by("c", f"sum:{n}:m"),
    "group_by agg": lambda f, n="c": f.group_by("c").agg(col(n).sum().alias("m")),
    "group_by agg dict": lambda f, n="c": f.group_by([]).agg({n: "sum"}),
    "group_by size": lambda f, n="c": f.group_by(n).size(),
    "group_by cumcount": lambda f, n="c": f.group_by(n).cumcount(),
    "group_by head": lambda f, n="c": f.group_by(n).head(1),
    "group_by tail": lambda f, n="c": f.group_by(n).tail(1),
    "group_by get_group": lambda f, n="c": f.group_by(n).get_group(3),
    "group_by resample": lambda f, n="c": _on_groups(f).group_by("g").resample(2, on=n).size(),
    "asof": lambda f, n="c": f.asof(_right(f, n), n),
    "join_asof": lambda f, n="c": f.join_asof(_right(f, n), n),
    "asof right": lambda f, n="c": _right(f, n).asof(f, n),
    "interval": lambda f, n="c": f.interval(_spans(f), n, "lo", "hi"),
    "interval right": lambda f, n="c": _beside(f, DataFrame({"p": [3]})).interval(f, "p", n, n),
    "resample": lambda f, n="c": f.resample(2, on=n).agg(m=("c", "sum")),
    "resample value": lambda f, n="c": f.resample(2, on="c").agg(m=(n, "sum")),
    "melt": lambda f, n="c": f.melt([n], ["c"]),
    "melt value": lambda f, n="c": f.melt(["c"], [n]),
    "unpivot": lambda f, n="c": f.unpivot(["c"], [n]),
    "agg": lambda f, n="c": f.agg({n: "sum"}),
    "agg pair": lambda f, n="c": f.agg(m=(n, "sum")),
    "agg spec": lambda f, n="c": f.agg(f"sum:{n}:m"),
    "query": lambda f, n="c": f.query(duql=f"{n} == 3", select=["c"]),
    "query select": lambda f, n="c": f.query(duql="c == 3", select=[n]),
    "query order_by": lambda f, n="c": f.query(order_by=n),
    "query group_by": lambda f, n="c": f.query(group_by=n, aggs=["sum:c"]),
    "query aggs": lambda f, n="c": f.query(group_by="c", aggs=[f"sum:{n}:m"]),
}

#: The methods that take every column by its name, and the joins on row labels.
TAKES_ALL = {
    "groupby sum": lambda f: f.groupby("c").sum(),
    "groupby agg": lambda f: f.groupby("c").agg("sum"),
    "groupby agg list": lambda f: f.groupby("c").agg(["sum", "max"]),
    "groupby median": lambda f: f.groupby("c").median(),
    "groupby describe": lambda f: f.groupby("c").describe(),
    "groupby nunique": lambda f: f.groupby("c").nunique(),
    "groupby cumsum": lambda f: f.groupby("c").cumsum(),
    "groupby shift": lambda f: f.groupby("c").shift(1),
    "groupby rolling": lambda f: f.groupby("c").rolling(1).sum(),
    "groupby expanding": lambda f: f.groupby("c").expanding().sum(),
    "groupby transform": lambda f: f.groupby("c").transform("sum"),
    "groupby apply": lambda f: f.groupby("c").apply(lambda part: part.head(1)),
    "groupby filter": lambda f: f.groupby("c").filter(lambda part: len(part) > 1),
    "group_by": lambda f: f.group_by("c").sum(),
    "group_by whole": lambda f: f.group_by([]).sum(),
    "group_by agg": lambda f: f.group_by("c").agg("sum"),
    "group_by quantile": lambda f: f.group_by("c").quantile(0.5),
    "group_by shift": lambda f: f.group_by("c").shift(1),
    "group_by transform": lambda f: f.group_by("c").transform("sum"),
    "group_by resample": lambda f: _on_groups(f).group_by("g").resample(2, on="c").sum(),
    "resample": lambda f: f.resample(2, on="c").sum(),
    "agg": lambda f: f.agg("sum", m=("c", "sum")),
    "compare_agg": lambda f: f.compare_agg(f),
    "join labels": lambda f: f.join(DataFrame({"w": [1, 2]})),
    "merge labels": lambda f: f.merge(DataFrame({"w": [1, 2]}), left_on="c", right_index=True),
}

#: The methods that pick columns by name: with "a" on the frame a, a, c and with
#: "a" and "b" on the frame a, b, c.
BY_NAME = {
    "__getitem__": lambda f, names: f[names],
    "__setitem__": _changed(lambda f, names: f.__setitem__(names, 5)),
    "assign": lambda f, names: f.assign(**dict.fromkeys(names, 5)),
    "astype": lambda f, names: f.astype(dict.fromkeys(names, "float32")),
    "cast": lambda f, names: f.cast(dict.fromkeys(names, "float32")),
    "drop": lambda f, names: f.drop(columns=names),
    "drop_duplicates": lambda f, names: f.drop_duplicates(names),
    "drop_nans": lambda f, names: f.drop_nans(names),
    "dropna": lambda f, names: f.dropna(subset=names),
    "duplicated": lambda f, names: f.duplicated(names),
    "fillna": lambda f, names: f.fillna(dict.fromkeys(names, 0)),
    "filter": lambda f, names: f.filter(items=names),
    "isin": lambda f, names: f.isin(dict.fromkeys(names, [1, 10])),
    "loc": lambda f, names: f.loc[[0, 2], names],
    "loc set": _changed(lambda f, names: f.loc.__setitem__((1, names), 5)),
    "n_unique": lambda f, names: f.n_unique(names),
    "reindex": lambda f, names: f.reindex(columns=["c"]),
    "select": lambda f, names: f.select(*names),
    "select_seq": lambda f, names: f.select_seq(*names),
    "unique": lambda f, names: f.unique(names),
    "with_columns": lambda f, names: f.with_columns(**dict.fromkeys(names, 5)),
    "pop": _changed(lambda f, names: [f.pop(name) for name in names]),
}

#: The methods that give one column: the first of its name.
FIRST = {
    "[name]": lambda f: f["a"],
    "get": lambda f: (f.get("a"), f.get("w")),
    "get_column": lambda f: f.get_column("a"),
    "column_index": lambda f: f.column_index("a"),
    "get_column_index": lambda f: f.get_column_index("a"),
    "[name] =": _changed(lambda f: f.__setitem__("c", f["a"])),
    "at": lambda f: f.at[2, "a"],
}

#: The methods whose answer has one entry for each name, or one column to read
#: the values of, and how the text of the error starts.
REFUSED = {
    "schema": lambda f: f.schema,
    "collect_schema": lambda f: f.collect_schema(),
    "to_dict": lambda f: f.to_dict(),
    "to_dicts": lambda f: f.to_dicts(),
    "rows": lambda f: f.rows(named=True),
    "row": lambda f: f.row(0, named=True),
    "iter_rows": lambda f: list(f.iter_rows(named=True)),
    "to_polars": lambda f: f.to_polars(),
    "to_parquet": lambda f: f.to_parquet("not-written"),
    "write_parquet": lambda f: f.write_parquet("not-written"),
    "write_table": lambda f: f.write_table("not-written"),
    "to_json": lambda f: f.to_json(),
    "value_counts": lambda f: f.value_counts(),
    "reindex": lambda f: f.reindex(columns=["a"]),
    "align": lambda f: f.align(f[["c"]]),
    "add": lambda f: f[["c"]].rename({"c": "a"}).add(f),
    "combine_first": lambda f: f.combine_first(f[["c"]]),
    "update": lambda f: f[["c"]].rename({"c": "a"}).update(f),
    "hstack": lambda f: f[["c"]].hstack(f),
    "merge": lambda f: f.merge(f),
    "concat diagonal": lambda f: DataFrame.concat(f, f[["c"]], how="diagonal"),
    "set_index": lambda f: f.set_index("a"),
    "set_index append": lambda f: f.set_index("c").set_index("a", append=True),
    "set_index plan": lambda f: f.lazy().set_index("a"),
    "with_index": lambda f: f.with_index(["a"]),
    "apply rows": lambda f: f.apply(lambda row: row["a"] + 1, axis=1),
    "apply rows in Python": lambda f: f.apply(lambda row: str(row["a"]), axis=1),
    "apply rows by attribute": lambda f: f.apply(lambda row: str(row.a), axis=1),
    "eval value": lambda f: f.eval("a.sum()"),
    "eval column": lambda f: f.eval("a.shift(1)"),
    "first": lambda f: f.assign(a=_days()).first("1D", on="a"),
    "last": lambda f: f.assign(a=_days()).last("1D", on="a"),
    "resample": lambda f: f.assign(a=_days()).resample("1D", on="a").sum(),
    "query aggs select": lambda f: f.query(aggs=["sum:c"], select=["a"]),
}

#: The other names of the class, and why no table has them.
NO_FRAME_READ = {
    **dict.fromkeys(
        ("from_dict", "from_numpy", "from_parquet", "from_polars", "from_records"),
        "makes a frame of other data",
    ),
    **dict.fromkeys(("__init__", "__new__"), "makes a frame of other data"),
    **dict.fromkeys(("__array_priority__", "__slots__"), "no method"),
    **dict.fromkeys(("write", "write_trace"), "writes records, which have the fields of an event"),
    "to_markdown": "needs the package tabulate; it prints the to_pandas frame",
}


def _b_as_a(text):
    return re.sub(r"(?<![A-Za-z])b(?![A-Za-z])", "a", text)


def _by_number(got):
    """``got`` with each column b under the name a."""
    if isinstance(got, DataFrame):
        return ["frame", _by_number(_seen(got))]
    if isinstance(got, Series):
        levels = [level.to_list() for level in levels_of(got)]
        return ["series", _by_number((got.name, got.to_list(), levels))]
    if isinstance(got, pd.DataFrame):
        columns = [got.iloc[:, i].to_list() for i in range(got.shape[1])]
        return ["frame", _by_number(list(got.columns)), _by_number(columns)]
    if isinstance(got, (pa.Table, pa.RecordBatch)):
        return [_by_number(got.schema.names), _by_number([c.to_pylist() for c in got.columns])]
    if isinstance(got, bytes):
        return re.sub(rb"(?<![A-Za-z])b(?![A-Za-z])", b"a", got)
    if isinstance(got, dict):
        return [_by_number(list(got.items()))]
    if isinstance(got, np.ndarray):
        return _by_number(got.tolist())
    if isinstance(got, (list, tuple, range)) or hasattr(got, "__next__"):
        return [_by_number(v) for v in got]
    if got is None or isinstance(got, (bool, int, float, np.generic)):
        return _cell(got)
    if isinstance(got, pd.Index):
        return _by_number(list(got))
    return _b_as_a(re.sub(r"0x[0-9a-f]+", "", str(got)))


@pytest.mark.parametrize("method", BY_NUMBER)
def test_a_method_reads_each_column_by_its_number(method):
    call = BY_NUMBER[method]
    assert _by_number(call(_abc(twin=True))) == _by_number(call(_abc()))


@pytest.mark.parametrize("method", BY_NAME)
def test_a_name_means_each_column_that_has_it(method):
    call = BY_NAME[method]
    assert _by_number(call(_abc(twin=True), ["a"])) == _by_number(call(_abc(), ["a", "b"]))


@pytest.mark.parametrize("method", ROWS_ONLY)
def test_a_method_that_picks_rows_keeps_every_column(method):
    call = ROWS_ONLY[method]
    twin = _abc(twin=True)
    assert _by_number(call(twin, "c")) == _by_number(call(_abc(), "c"))
    with pytest.raises(ValueError, match="more than one column has the name 'a', rename one"):
        call(twin, "a")


def _kinds(method):
    """The frame, and the plan when it has the method and its argument can be a plan."""
    lazy = hasattr(LazyFrame, method.split()[0]) and method != "join labels"
    return [lambda f: f, DataFrame.lazy] if lazy else [lambda f: f]


#: The second column of a name in the right frame gets the suffix.
SUFFIXED = ("asof right", "interval right")


@pytest.mark.parametrize("method", MAKES_COLUMNS)
def test_a_method_that_makes_columns_checks_the_names_it_reads(method):
    call = MAKES_COLUMNS[method]
    other = _abc().rename({"b": "a_right"}) if method in SUFFIXED else _abc()
    for kind in _kinds(method):
        got = _collected(call(kind(_abc(twin=True))))
        assert _by_number(got) == _by_number(_collected(call(kind(other))))
        if isinstance(got, DataFrame):
            got = got[[name for name in got.columns if not name.startswith("a")]]
        assert _by_number(got) == _by_number(_collected(call(kind(_abc()[["c"]]))))
        with pytest.raises(ValueError, match="more than one column has the name 'a', rename one"):
            call(kind(_abc(twin=True)), "a")


@pytest.mark.parametrize("method", TAKES_ALL)
def test_a_method_that_takes_all_columns_refuses_a_repeated_name(method):
    call = TAKES_ALL[method]
    for kind in _kinds(method):
        _collected(call(kind(_abc())))
        with pytest.raises(ValueError, match="more than one column has the name 'a', rename one"):
            call(kind(_abc(twin=True)))


@pytest.mark.parametrize("kind", [lambda f: f, DataFrame.lazy], ids=["frame", "plan"])
def test_a_step_after_a_join_of_three_frames_reads_the_columns_it_names(kind):
    one, two, three, four = (
        kind(DataFrame({"k": [1, 2, 2], "g": [i, i, i + 1], "v": [1.0 * i, 2.0, 3.0]}))
        for i in (1, 2, 3, 4)
    )
    joined = one.join(two, on="k").join(three, on="k")
    names = ["k", "g", "v", "g_right", "v_right", "g_right", "v_right"]
    assert joined.columns == names
    sums = {"k": [1, 2], "sum_v": [1.0, 20.0]}
    assert _collected(joined.group_by("k").agg(col("v").sum())).to_dict() == sums
    out = _collected(joined.join(four, on="k"))
    assert out.columns == [*names, "g_right", "v_right"]
    assert out.iloc[:, 8].to_list() == [4.0] + [2.0, 3.0] * 8
    if isinstance(joined, DataFrame):
        assert joined.groupby("k").agg({"v": "sum"})["v"].to_list() == [1.0, 20.0]
        assert joined.groupby("k")["v"].sum().to_list() == [1.0, 20.0]
        wide = joined.pivot_table(index="k", columns="g", values="v")
        assert wide.to_dict() == {"k": [1, 2], "1": [1.0, 2.0], "2": [None, 3.0]}
    with pytest.raises(ValueError, match="more than one column has the name 'g_right', rename"):
        joined.group_by("g_right").size()


@pytest.mark.parametrize("method", FIRST)
def test_a_method_reads_the_first_column_of_a_name(method):
    call = FIRST[method]
    assert _by_number(call(_abc(twin=True))) == _by_number(call(_abc()))


@pytest.mark.parametrize("method", REFUSED)
def test_a_method_refuses_a_repeated_name(method):
    if method == "to_polars":
        pytest.importorskip("polars")
    with pytest.raises(ValueError, match="'a'|duplicate labels"):
        REFUSED[method](_abc(twin=True))
    assert not os.path.exists("not-written")


#: The calls that make a column ``a``, and what they give without a repeated name.
MADE = {
    "select": (lambda f: f.select((col("c") + 1).alias("a")),) * 2,
    "select beside": (lambda f: f.select("c", (col("c") + 1).alias("a")),) * 2,
    "select column op": (lambda f: f.select(col("c").cum_sum().alias("a")),) * 2,
    "select aggregate": (lambda f: f.select(col("c").sum().alias("a")),) * 2,
    "group_by": (lambda f: f.group_by("c").agg(col("c").max().alias("a")),) * 2,
    "group_by spec": (lambda f: f.group_by("c", "sum:c:a"),) * 2,
    "agg": (lambda f: f.agg(a=("c", "sum")),) * 2,
    "window": (lambda f: f.window(None, ["c"], [("running_sum", "c", "a")])[["c"]],) * 2,
    "with_column": (
        lambda f: f.with_column("a", col("c") + 1),
        lambda f: f.with_columns(a=col("c") + 1, b=col("c") + 1),
    ),
    "with_columns": (
        lambda f: f.with_columns((col("c") + 1).alias("a")),
        lambda f: f.with_columns(a=col("c") + 1, b=col("c") + 1),
    ),
    "with_columns over": (
        lambda f: f.with_columns(a=col("c").cum_sum().over("c")),
        lambda f: f.with_columns(a=col("c").cum_sum().over("c"), b=col("c").cum_sum().over("c")),
    ),
    "select read and made": (
        lambda f: f.select("a", (col("c") + 1).alias("a")),
        lambda f: f.with_columns(a=col("c") + 1, b=col("c") + 1).select("a", "b"),
    ),
    "select name": (lambda f: f.select("a"), lambda f: f.select("a", "b")),
    "select list": (lambda f: f.select(["c", "a"]), lambda f: f.select("c", "a", "b")),
    "select col": (lambda f: f.select(col("a")), lambda f: f.select("a", "b")),
}


@pytest.mark.parametrize("kind", [lambda f: f, DataFrame.lazy], ids=["frame", "plan"])
@pytest.mark.parametrize("method", MADE)
def test_a_name_that_a_method_makes_is_none_that_it_reads(method, kind):
    call, plain = MADE[method]
    got = _collected(call(kind(_abc(twin=True))))
    assert _by_number(got) == _by_number(_collected(plain(kind(_abc()))))


@pytest.mark.parametrize(
    "left, right, on",
    [
        ({"x": [9], "x_x": [1]}, {"x_x": [1], "x": [8]}, {"on": "x_x"}),
        ({"x": [9], "x_y": [1]}, {"x_y": [1], "x": [8]}, {"on": "x_y"}),
        ({"k": [1], "x": [9], "x_x": [1]}, {"k": [1], "x": [8]}, {"on": "k"}),
        ({"x": [9], "x_x": [1]}, {"k": [1], "x": [8]}, {"left_on": "x_x", "right_on": "k"}),
        ({"x": [9], "k": [1]}, {"x_y": [1], "x": [8]}, {"left_on": "k", "right_on": "x_y"}),
    ],
)
def test_a_merge_refuses_a_suffix_that_makes_a_repeated_name(left, right, on):
    if not PANDAS_2:
        with pytest.raises(pd.errors.MergeError, match="cause duplicate columns"):
            pd.DataFrame(left).merge(pd.DataFrame(right), **on)
    with pytest.raises(ValueError, match="cause duplicate columns"):
        DataFrame(left).merge(DataFrame(right), **on)
    for kind in (lambda f: f, DataFrame.lazy):
        got = _collected(kind(DataFrame(left)).join(kind(DataFrame(right)), **on))
        assert [column[0] for column in _seen(got)[3]][: len(left)] == [v[0] for v in left.values()]


@pytest.mark.parametrize("side", ["left", "right"])
def test_a_suffix_makes_no_key_that_a_side_does_not_have(side):
    frame = DataFrame({"x": [1], "y": [2]})
    keys = {"left_on": "x", "right_on": "x", f"{side}_on": "x_q"}
    suffixes = ("_q", "_r") if side == "left" else ("_l", "_q")
    with pytest.raises(LookupError, match=f"no {side} column named x_q"):
        frame.merge(frame, **keys, suffixes=suffixes)


@pytest.mark.parametrize("names", [("i", "j"), ("i", "v"), ("v", "j")])
def test_a_diagonal_concat_under_two_index_names_makes_columns_of_the_levels(names):
    """Each level and each column has its own name back, also when one frame has both."""
    parts = []
    for level, name in zip("ij", names):
        plain = DataFrame({level: [1], "v": [2], "g": [3]}).set_index(level)
        parts.append(plain.rename(columns={"v": name}))
    got = parts[0].concat(parts[1], how="diagonal")
    assert (got.index_names(), got.columns) == ([], ["i", names[0], "g", "j", names[1]])
    values = [got.iloc[:, i].to_list() for i in range(5)]
    assert values == [[1, None], [2, None], [3, 3], [None, 1], [None, 2]]


#: An answer that needs the row count of the frame, or the type of no column.
CONSTANTS = {
    "assign": lambda f: f.assign(v=lit(4)).iloc[:, -1],
    "with_columns": lambda f: f.with_columns(v=lit(1.5)).iloc[:, -1],
    "apply an expression": lambda f: lit(4).apply(f),
    "apply a constant": lambda f: f.apply(lambda r: 5, axis=1),
    "eval": lambda f: f.eval("1 < 2"),
    "query true": lambda f: f.query("True").iloc[:, 0],
    "query a total": lambda f: f.query("c.sum() > 1").iloc[:, 0],
}


@pytest.mark.parametrize("method", CONSTANTS)
def test_a_constant_reads_no_column_by_name(method):
    call = CONSTANTS[method]
    assert call(_abc(twin=True)).to_list() == call(_abc()).to_list()


def test_a_query_under_a_level_reads_and_makes_the_named_columns():
    plain = DataFrame({"i": [10], "v": [7], "g": [1]}).set_index("i")
    shared = plain.rename(columns={"v": "i"})
    for f, name in ((plain, "v"), (shared, "i")):
        got = f.query(group_by="g", aggs=[f"sum:{name}:s"], select=["s"])
        assert (got.columns, got["s"].to_list()) == (["s"], [7])
        assert f.query(group_by="g", aggs=[f"sum:{name}:s"]).index_names() == ["g"]
    both = shared.concat(shared, how="diagonal")
    assert both.index_names() == ["i"]
    assert both.index_levels()[0].to_list() == [10, 10]
    assert [both.iloc[:, i].to_list() for i in range(2)] == [[7, 7], [1, 1]]


TABLES = (BY_NUMBER, BY_NAME, ROWS_ONLY, MAKES_COLUMNS, TAKES_ALL, FIRST, REFUSED)


class _Plain:
    """What this Python adds to each class on its own."""

    field: int


def test_every_method_of_a_frame_is_in_a_table():
    """A new method of the class goes in a table, or in the list of the ones that
    read no frame."""
    public = {n for n in dir(DataFrame) if not n.startswith("_")}
    public |= {n for c in DataFrame.__mro__[:-1] for n in vars(c) if n.startswith("__")}
    public -= {"__annotations__", "__annotations_cache__", *vars(_Plain)}
    tables = {name.split()[0] for table in TABLES for name in table}
    assert public - tables - set(NO_FRAME_READ) == set()
    assert (tables | set(NO_FRAME_READ)) - public == {"[name]"}


#: The calls of a group-by, with the columns to read.
GROUPED = {
    "sum": lambda g, names: g.sum(),
    "columns sum": lambda g, names: g[names].sum(),
    "agg name": lambda g, names: g.agg("max"),
    "agg list": lambda g, names: g.agg(["sum", "max"]),
    "agg dict": lambda g, names: g.agg(dict.fromkeys(names, "sum")),
    "agg dict of lists": lambda g, names: g[names].agg(dict.fromkeys(names, ["sum", "max"])),
    "agg pair": lambda g, names: g.agg(m=("a", "sum")),
    "agg expression": lambda g, names: g.agg(col("a").sum().alias("m")),
    "column": lambda g, names: g["a"].sum(),
    "size": lambda g, names: g.size(),
    "first": lambda g, names: g.first(),
    "nth": lambda g, names: g.nth(0),
    "head": lambda g, names: g.head(1),
    "describe": lambda g, names: g.describe(),
    "corr": lambda g, names: g.corr(),
    "nunique": lambda g, names: g.nunique(),
    "transform": lambda g, names: g.transform("sum"),
    "cumsum": lambda g, names: g.cumsum(),
    "shift": lambda g, names: g.shift(1),
    "rank": lambda g, names: g.rank(),
    "rolling": lambda g, names: g.rolling(2).sum(),
    "filter": lambda g, names: g.filter(lambda part: len(part) > 1),
    "apply": lambda g, names: g.apply(lambda part: part.head(1)),
    "get_group": lambda g, names: g.get_group(3),
}


#: The methods of ``MAKES_COLUMNS`` with the column a as a key.
LEVEL_KEYS = {
    "groupby": lambda f: f.groupby("a").sum(),
    "groupby two keys": lambda f: f.groupby(["a", "c"]).sum(),
    "group_by": lambda f: f.group_by("a").count(),
    "group_by_dynamic": lambda f: f.group_by_dynamic("a", 2, aggs=["count"]),
    "pivot": lambda f: f.pivot("a", "a", "c", agg="sum"),
    "pivot_table": lambda f: f.pivot_table(values="c", index="a", columns="a"),
    "window": lambda f: f.window(["a"], ["c"], [("row_number", "n")]),
    "join": lambda f: f.join(DataFrame({"a": [1, 3], "w": [7, 8]}), on="a"),
    "join left": lambda f: f.join(DataFrame({"a": [1, 9], "w": [7, 8]}), on="a", how="left"),
    "join outer": lambda f: f.join(DataFrame({"a": [1, 9], "w": [7, 8]}), on="a", how="outer"),
    "merge": lambda f: f.merge(DataFrame({"a": [1, 3], "w": [7, 8]}), on="a"),
    "join right": lambda f: DataFrame({"x": [1, 3], "w": [7, 8]}).join(
        f, left_on="x", right_on="a"
    ),
    "asof": lambda f: f.asof(DataFrame({"a": [1, 3], "w": [7, 8]}), "a"),
    "to_dummies": lambda f: f.to_dummies("a"),
    "interval": lambda f: f.interval(DataFrame({"lo": [3], "hi": [3], "w": [7]}), "a", "lo", "hi"),
    "gap_fill": lambda f: f.unique(["a"]).gap_fill(None, "a", 1, "c"),
}


def _under_level(f, name):
    """``f`` under one index level ``name``, which a column can have the name of."""
    held = f.assign(k=Series.from_list([0, 1, 2]))[["k", *f.columns]]
    return held.set_index("k").rename_axis(name)


@pytest.mark.parametrize("method", GROUPED)
def test_a_group_by_reads_the_column_and_not_the_level(method):
    call = GROUPED[method]
    for names in (["a"], ["a", "b"]):
        shared = call(_under_level(_abc(), "a").groupby("c"), names)
        assert _by_number(shared) == _k_as_a(call(_under_level(_abc(), "k").groupby("c"), names))


@pytest.mark.parametrize("by", ["a", ["a", "c"]])
@pytest.mark.parametrize("method", GROUPED)
def test_a_group_by_has_the_column_as_its_key_and_not_the_level(method, by):
    def result(level):
        return GROUPED[method](_under_level(_abc(), level).groupby(by), ["b"])

    if method in ("agg pair", "agg expression", "column", "get_group"):
        pytest.skip("reads the key as a value, or one key of another type")
    try:
        want = _k_as_a(result("k"))
    except ValueError as error:
        pytest.skip(str(error))
    try:
        assert _by_number(result("a")) == want
    except ValueError as error:
        # The key and the row label are two levels of the result.
        assert "two index levels of the result have the name 'a'" in str(error)


def _k_as_a(got):
    """:func:`_by_number` with the level k under the name a."""

    def named(part):
        if isinstance(part, list):
            return [named(v) for v in part]
        if isinstance(part, bytes):
            return part.replace(b"k", b"a")
        if isinstance(part, str):
            return re.sub(r"(?<![A-Za-z])k(?![A-Za-z])", "a", part)
        return part

    return named(_by_number(got))


#: The methods with no answer for a level and a column of one name: their answer has
#: one entry for each name, the level's too, or it would have two columns of the name.
NO_SHARED_LEVEL = {
    *("schema", "collect_schema", "to_polars", "to_parquet", "write_parquet"),
    *("write_table", "reset_index"),
}
#: The methods whose engine call reads a level as one more value column, or drops it. A column
#: hides it, so the answer is the one of a frame with no level.
READS_LEVELS = {
    *("group_by", "group_by on a", "gap_fill", "gap_fill on a", "asof right"),
    *("gap_fill value", "group_by cumcount", "query order_by", "resample", "resample value"),
    *("interval right", "compare_agg", "rows named", "row named", "iter_rows named"),
    "to_dicts",
}
#: The ones that give the keys as the index when the frame has one.
KEYS_AS_INDEX = {"group_by", "group_by on a"}
#: ``with_index`` names the index, and a level is the first column of its name, so there
#: is nothing to read for it here.
LEVEL_CALLS = {
    **{n: call for n, call in {**BY_NUMBER, **MAKES_COLUMNS}.items()},
    **{f"{n} by name": lambda f, c=c: c(f, ["a", "c"]) for n, c in BY_NAME.items()},
    **{f"{n} by a": lambda f, c=c: c(f, "a") for n, c in ROWS_ONLY.items()},
    **{f"{n} by c": lambda f, c=c: c(f, "c") for n, c in ROWS_ONLY.items()},
    **{f"{n} of a": call for n, call in FIRST.items() if n != "with_index"},
    **{f"{n} on a": call for n, call in LEVEL_KEYS.items()},
    **{f"{n} named": REFUSED[n] for n in ("rows", "row", "iter_rows")},
    **{n: REFUSED[n] for n in ("schema", "collect_schema", "to_dict", "to_dicts", "to_json")},
    **{n: REFUSED[n] for n in ("to_polars", "to_parquet", "write_parquet", "write_table")},
    "set_names": lambda f: f.set_names(["w", "x", "y", "z"]),
}


@pytest.mark.parametrize("method", LEVEL_CALLS)
def test_a_level_with_the_name_of_a_column_changes_no_cell(method):
    if method == "to_polars":
        pytest.importorskip("polars")
    call = LEVEL_CALLS[method]
    if method in NO_SHARED_LEVEL:
        with pytest.raises(ValueError, match="'a'|a, already exists"):
            call(_under_level(_abc(), "a"))
        assert not os.path.exists("not-written")
        return
    shared = call(_under_level(_abc(), "a"))
    if method in READS_LEVELS:
        want = call(_abc())
        if isinstance(shared, DataFrame):
            want = want.with_index(shared.index_names()) if method in KEYS_AS_INDEX else want
            shared, want = _seen(shared)[2:], _seen(want)[2:]
        assert _by_number(shared) == _by_number(want)
    else:
        assert _k_as_a(shared) == _k_as_a(call(_under_level(_abc(), "k")))


def _two_frames(kind):
    """A frame with the column b, and one whose index level has that name."""
    first = kind({"i": [1, 2, 3], "a": [1.0, 2.0, None], "b": [4.0, None, 6.0], "c": [7, 8, 9]})
    second = kind({"b": [1, 2, 3], "a": [10.0, 20.0, 30.0], "c": [1, 1, 2]})
    return first.set_index("i"), second.set_index("b")


def _shared(got):
    """The columns that both frames have: an operation of this library gives no
    others, and pandas gives nulls for them."""
    return got[["a", "c"]]


def _rows(got):
    """``got`` without the names of its index levels."""
    return [_rows(part) for part in got] if isinstance(got, list) else _seen(got)[1:]


#: The methods that take a second frame.
SECOND = {
    **{
        name: lambda f, g, name=name: _shared(getattr(f, name)(g))
        for name in ("add", "sub", "mul", "div", "floordiv", "mod", "radd", "rsub", "rmul", "rdiv")
    },
    "combine": lambda f, g: _shared(f.combine(g, _plus)),
    "combine_first": lambda f, g: f.combine_first(g),
    "combine_first more rows": lambda f, g: f.head(2).combine_first(g),
    "update": _changed(lambda f, g: f.update(g)),
    "align": lambda f, g: list(f.align(g)),
    "align fewer rows": lambda f, g: list(f.align(g.head(2), join="inner")),
    "align rows": lambda f, g: list(f.align(g, axis=0)),
    "reindex_like": lambda f, g: f.reindex_like(g),
    "merge": lambda f, g: f.merge(g, on="a"),
    "merge left": lambda f, g: f.merge(g, on="c", how="left"),
    "merge no key": lambda f, g: f.merge(g),
    "merge both indexes": lambda f, g: f.merge(g, left_index=True, right_index=True),
    "merge right index": lambda f, g: f.merge(g, left_on="b", right_index=True, how="left"),
}


@pytest.mark.parametrize("swap", [False, True])
@pytest.mark.parametrize("method", SECOND)
def test_a_level_of_the_other_frame_is_no_column(method, swap):
    if swap and method == "merge right index":
        pytest.skip("the other frame has no column b")
    if swap and PANDAS_2 and method.startswith("combine_first"):
        pytest.skip("pandas 2 sorts the columns")
    seen = []
    for kind in (DataFrame, pd.DataFrame):
        first, second = _two_frames(kind)
        seen.append(_rows(SECOND[method](second, first) if swap else SECOND[method](first, second)))
    assert seen[0] == seen[1]


@pytest.mark.parametrize("how", ["left", "right", "inner", "outer"])
@pytest.mark.parametrize("swap", [False, True])
def test_a_join_on_labels_keeps_the_column_and_the_level(how, swap):
    ours, theirs = _two_frames(DataFrame), _two_frames(pd.DataFrame)
    if swap:
        ours, theirs = ours[::-1], theirs[::-1]
    want = theirs[0].merge(theirs[1], left_index=True, right_index=True, how=how)
    got = ours[0].join(ours[1], how=how, suffixes=("_x", "_y"))
    assert _seen(got)[1:] == _seen(want)[1:]


def test_corrwith_reads_no_level_of_the_other_frame():
    first, second = _two_frames(DataFrame)
    assert first.corrwith(second).columns == ["a", "c"]
    assert second.corrwith(first).columns == ["a", "c"]


def _with_column_i(change):
    """Two columns under the level i, after ``change`` gave the frame a column i."""
    return lambda kind: change(kind({"i": [1, 2, 3], "a": [4, 5, 6]}).set_index("i"))


#: The ways to give a frame a data column that has the name of its index level.
NEW_COLUMN = {
    "[name] =": _with_column_i(_changed(lambda f: f.__setitem__("i", 5))),
    "loc column =": _with_column_i(_changed(lambda f: f.loc.__setitem__((slice(None), "i"), 5))),
    "loc rows =": _with_column_i(
        _changed(lambda f: f.loc.__setitem__((slice(None), ["a", "i"]), 5))
    ),
    "insert": _with_column_i(_changed(lambda f: f.insert(0, "i", 5))),
    "reindex": _with_column_i(lambda f: f.reindex(columns=["a", "i"])),
}


@pytest.mark.parametrize("method", NEW_COLUMN)
def test_a_new_column_can_have_the_name_of_a_level(method):
    call = NEW_COLUMN[method]
    assert _seen(call(DataFrame)) == _seen(call(pd.DataFrame))


#: The methods that give other values under the name of the column, or that leave
#: this library.
NEW_CELLS = {"__arrow_c_stream__", "from_arrow"}


def _graded():
    """The frame a, b, c with an ordered category k."""
    grades = pd.CategoricalDtype(["low", "high"], ordered=True)
    kept = DataFrame.from_pandas(
        pd.DataFrame({"k": pd.Categorical(["low", "low", "high"], dtype=grades)})
    )
    return kept.assign(**{name: _abc()[name] for name in "abc"})[["a", "b", "c", "k"]]


def _frames(got):
    if isinstance(got, DataFrame):
        yield got
    elif isinstance(got, (list, tuple)):
        for part in got:
            yield from _frames(part)


KEEPERS = {
    **{n: call for n, call in {**BY_NUMBER, **MAKES_COLUMNS}.items() if n not in NEW_CELLS},
    **{n: lambda f, c=c: c(f, "c") for n, c in ROWS_ONLY.items()},
    "melt id by name": lambda f: f.melt(id_vars=["k", "a"], value_vars="c"),
    "groupby by name": lambda f: f.groupby("c")[["k", "a"]].sum(),
    **{f"{n} by name": lambda f, c=c: c(f, ["k", "a"]) for n, c in BY_NAME.items()},
    "groupby head": lambda f: f.groupby("c").head(1),
    "groupby shift": lambda f: f.set_index("a").groupby("c").shift(1),
    "groupby filter": lambda f: f.groupby("c").filter(lambda part: len(part) > 1),
    "join on labels": lambda f: f.join(DataFrame({"w": [1, 2]})),
    "join other side": lambda f: DataFrame({"c": [3, 4], "k": [1, 2]}).join(f, on="c"),
    "join on the category": lambda f: f.join(f[["k"]].head(1), on="k", how="left"),
    "merge both indexes": lambda f: f.merge(f, left_index=True, right_index=True),
    "merge right index": lambda f: DataFrame({"at": [0, 2]}).merge(
        f, left_on="at", right_index=True
    ),
    "set_names": lambda f: f.set_names(["x", "y", "z", "k"]),
    "set_axis": lambda f: f.set_axis(["x", "y", "z", "k"]),
}

#: The methods that take no text column, or no fourth column.
NO_TEXT = {
    *("compare", "compare_agg"),
    *("lt", "le", "gt", "ge", "stack", "apply", "applymap", "map", "transform", "resample"),
    *("resample on", "pivot_table median"),
    *("__setitem__ by name", "fillna by name", "loc set by name", "melt by name"),
    *("unpivot by name", "agg by name"),
}


@pytest.mark.parametrize("method", [n for n in KEEPERS if n not in NO_TEXT])
def test_a_method_that_keeps_a_category_keeps_its_order(method):
    """A column of labels in the answer is an ordered category, as in pandas."""
    for frame in _frames(KEEPERS[method](_graded())):
        for name in frame._names():
            column = frame._col(name)
            if (
                column.dtype.is_text
                and column.null_count < len(column)
                and {*column.drop_nulls().to_list()} <= {"low", "high"}
            ):
                kind, _ = frame._marks[name]
                assert kind["categories"] == ["low", "high"] and kind["ordered"]


def test_a_category_that_gets_another_value_is_none():
    frame = _graded()
    other = DataFrame({"k": ["low", "mid"], "w": [1, 2]})
    outer = frame.merge(other, on="k", how="outer")
    assert set(outer["k"].to_list()) == {"low", "high", "mid"}
    assert outer.to_pandas()["k"].dtype != "category"
    assert frame.replace("low", "mid").to_pandas()["k"].dtype != "category"
    assert frame.replace("low", "high").to_pandas()["k"].dtype == "category"


def test_a_column_number_past_the_last_is_an_error():
    frame = _abc().set_index("a")
    for number in (2, 2**63 - 1, -1):
        with pytest.raises(IndexError):
            frame._data_column(number)


def test_a_tuple_of_labels_stays_as_it_is():
    frame = DataFrame({"1": [5], "2": [6]})
    key = (1, 2)
    assert frame[key].columns == ["1", "2"]
    assert key == (1, 2)


@pytest.mark.parametrize("storage", [pa.string(), pa.large_string()])
def test_arrow_json_of_each_text_type_is_a_json_column(storage):
    def table(cells):
        texts = pa.array(cells, storage)
        return pa.table({"j": pa.ExtensionArray.from_storage(pa.json_(storage), texts)})

    frame = DataFrame.from_arrow(table(['{"k": 1}', None, "[2]"]))
    assert frame.to_arrow().schema.field("j").type == pa.json_(pa.string())
    assert frame.to_arrow()["j"].to_pylist() == ['{"k": 1}', None, "[2]"]
    with pytest.raises(ValueError, match="j.*row 1"):
        DataFrame.from_arrow(table(["1", "{"]))


def test_a_large_text_that_is_no_json_stays_large():
    frame = DataFrame.from_arrow(pa.table({"t": pa.array(["{"], pa.large_string())}))
    assert frame.to_arrow().schema.field("t").type == pa.large_string()


def test_a_series_key_leaves_a_column_named_key_as_it_is():
    theirs = pd.DataFrame({"key": [1, 2, 3], "key0": [4, 5, 6], "v": [10, 20, 30]})
    ours = DataFrame.from_pandas(theirs)
    by, by_pd = Series.from_list([1, 1, 2]), pd.Series([1, 1, 2])
    out = ours.groupby(by).sum()
    assert list(out.columns) == ["key", "key0", "v"]
    assert out.to_dict() == theirs.groupby(by_pd).sum().to_dict("list")
    assert ours.groupby(by).agg("sum:key:s")["s"].to_list() == [3, 3]
    two = ours.groupby([by, by * 2]).sum()
    assert two.to_dict() == theirs.groupby([by_pd, by_pd * 2]).sum().to_dict("list")
    assert ours.groupby(by)["key"].sum().to_list() == [3, 3]
    assert ours.groupby(by)[["key", "v"]].max().to_dict() == {"key": [2, 3], "v": [20, 30]}
    grouped = ours.group_by(by)
    assert grouped.keys == ["key"]
    assert grouped.agg("sum").rows() == [(1, 3, 9, 30), (2, 3, 6, 30)]
    assert grouped.agg("sum").columns == ["key", "key", "key0", "v"]


@pytest.mark.parametrize("name", ["self", "other"])
def test_compare_under_a_level_named_as_its_columns(name):
    labels = pd.Index([4, 5, 6], name=name)
    left, right = pd.Series([1, 2, 3], index=labels), pd.Series([1, 5, 6], index=labels)
    out = Series.from_pandas(left).compare(Series.from_pandas(right))
    want = left.compare(right)
    assert out.to_dict() == {"self": [2, 3], "other": [5, 6]}
    assert out.index_levels()[0].to_list() == list(want.index)


def test_a_series_result_has_the_plain_names_of_its_levels():
    ours = DataFrame({"k": [7, 8, 9], "v": [3, 4, 5]}).set_index("k")
    ours["k"] = [1, 1, 2]
    assert ours.index_names() == ["k"] and ours.columns == ["v", "k"]
    by = Series.from_list([1, 1, 2])
    for made in (
        ours.groupby("k").size(),
        ours.groupby("k")["v"].cumsum(),
        ours["v"],
        DataFrame({"key": [1, 2, 3]}).groupby(by).size(),
        DataFrame({"key": [1, 2, 3]}).groupby(by)["key"].sum(),
    ):
        assert isinstance(made, Series)
        assert not any("\x1f" in name for name in names_of(made))
    for grouped in (ours.groupby("k"), ours.groupby("k")["v"]):
        with pytest.raises(ValueError, match="two index levels of the result have the name 'k'"):
            grouped.rolling(1).sum()


#: The steps of a plan that find a column a by name, on a frame with a level a too.
PLAN_READS = {
    "[name]": lambda f: f["a"].sum(),
    "filter": lambda f: f.filter(col("a") > 1),
    "remove": lambda f: f.remove(col("a") > 1),
    "select expression": lambda f: f.select((col("a") * 2).alias("m"), "c"),
    "select aggregate": lambda f: f.select(col("a").sum().alias("m")),
    "with_column": lambda f: f.with_column("a", col("a") + 1),
    "with_columns": lambda f: f.with_columns(m=col("a").cum_sum()),
    "over": lambda f: f.with_columns(m=col("c").sum().over("a")),
    "sum over": lambda f: f.with_columns(m=col("a").sum().over("c")),
    "cast": lambda f: f.cast({"a": "float64"}),
    "agg dict": lambda f: f.agg({"a": "sum"}),
    "agg pair": lambda f: f.agg(m=("a", "sum")),
    "sort": lambda f: f.sort("a", descending=True),
    "sort_by": lambda f: f.sort_by("a", True),
    "sort_by_multi": lambda f: f.sort_by_multi(["a", "c"], True),
    "sort_values": lambda f: f.sort_values("a", ascending=False),
    "top_k": lambda f: f.top_k(1, by="a"),
    "topk": lambda f: f.topk("a", 1),
    "loc": lambda f: f.loc[[2, 0], ["a", "c"]],
    "loc expression": lambda f: f.loc[col("a") > 1],
}
#: The steps that find a column a by name and make others, or take every column.
PLAN_MAKES_COLUMNS = {
    "group_by": lambda f: f.group_by("a").agg("sum:c"),
    "group_by Series key": lambda f: f.group_by("c").cumsum(),
    "group_by shift": lambda f: f.group_by("c").shift(1),
    "group_by rolling": lambda f: f.group_by("c").rolling(1).sum(),
    "group_by_dynamic": lambda f: f.group_by_dynamic("c", 2, aggs=["sum:a"]),
    "window": lambda f: f.window(["a"], ["c"], [("row_number", "n")]),
    "gap_fill": lambda f: f.unique("a").gap_fill(None, "a", 1, "c"),
    "pivot": lambda f: f.pivot("c", "a", "a", "sum"),
    "unpivot": lambda f: f.unpivot(["c"], ["a"]),
    "melt": lambda f: f.melt(["a"], ["c"]),
    "to_dummies": lambda f: f.to_dummies("a"),
    "join": lambda f: f.join(_beside(f, DataFrame({"a": [1, 3], "w": [7, 8]})), on="a"),
    "join right": lambda f: _beside(f, DataFrame({"a": [1, 3], "w": [7, 8]})).join(f, on="a"),
    "asof": lambda f: f.asof(_beside(f, DataFrame({"a": [1, 3], "w": [7, 8]})), "a"),
    "interval": lambda f: f.interval(
        _beside(f, DataFrame({"lo": [3], "hi": [3], "w": [7]})), "a", "lo", "hi"
    ),
    "resample": lambda f: f.resample(2, on="c").sum(),
}
#: The steps that find no column by name, or each column of a name.
PLAN_BY_NUMBER = {
    "collect": lambda f: f,
    "sum": lambda f: f.sum(),
    "null_count": lambda f: f.null_count(),
    "with_row_index": lambda f: f.with_row_index(),
    "drop_nulls": lambda f: f.drop_nulls(),
    "head": lambda f: f.head(2),
    "concat": lambda f: f.concat(f),
    "union": lambda f: f.union(f),
    "join twice": lambda f: f.join(f, on="c"),
    "filter other": lambda f: f.filter(col("c") == 3),
    "sort other": lambda f: f.sort("c", descending=True),
    "unique": lambda f: f.unique(sorted({"a", f.columns[1]})),
    "unique other": lambda f: f.unique("c"),
    "drop_duplicates": lambda f: f.drop_duplicates(sorted({"a", f.columns[1]})),
    "with_column other": lambda f: f.with_column("m", col("c") * 2),
    "select": lambda f: f.select("c", *sorted({"a", f.columns[1]})),
    "select other": lambda f: f.select("c"),
    "cast other": lambda f: f.cast({"c": "float64"}),
    "drop": lambda f: f.drop("c"),
    "rename": lambda f: f.rename({"c": "w"}),
    "iloc": lambda f: f.iloc[1:3],
    "set_index": lambda f: f.set_index("c"),
}


@pytest.mark.parametrize("method", [*PLAN_READS, *PLAN_MAKES_COLUMNS, *PLAN_BY_NUMBER])
def test_a_step_under_a_level_with_the_name_of_a_column_reads_the_column(method):
    call = {**PLAN_READS, **PLAN_MAKES_COLUMNS, **PLAN_BY_NUMBER}[method]
    # The engine reads a level as one more value column of these two, unless a column
    # hides it.
    plain = _abc() if method in ("gap_fill", "resample") else _under_level(_abc(), "k")
    for kind in (lambda f: f, lambda f: f.lazy()):
        want = _k_as_a(_collected(call(kind(plain))))
        assert _by_number(_collected(call(kind(_under_level(_abc(), "a"))))) == want


@pytest.mark.parametrize("method", PLAN_BY_NUMBER)
def test_a_plan_keeps_each_column_of_a_repeated_name(method):
    call = PLAN_BY_NUMBER[method]
    want = _by_number(_collected(call(_abc().lazy())))
    assert _by_number(_collected(call(_abc(twin=True).lazy()))) == want


@pytest.mark.parametrize("method", [*PLAN_READS, *PLAN_MAKES_COLUMNS])
def test_a_plan_refuses_a_repeated_name_before_it_runs(method):
    call = {**PLAN_READS, **PLAN_MAKES_COLUMNS}[method]
    with pytest.raises(ValueError, match="more than one column has the name 'a', rename one"):
        call(_abc(twin=True).lazy())


#: The calls that name the shared name, which pandas answers when the level has another
#: one. ``new`` makes a frame of the library of ``f``.
SHARED_KEY = {
    "groupby sum": lambda f, new: f.groupby("a").sum(),
    "groupby agg": lambda f, new: f.groupby("a").agg({"b": "max", "c": "min"}),
    "groupby size": lambda f, new: f.groupby("a").size(),
    "groupby two keys": lambda f, new: f.groupby(["a", "c"]).sum(),
    "groupby no index": lambda f, new: f.groupby("a", as_index=False).max(),
    "groupby cumsum": lambda f, new: f.groupby("a").cumsum(),
    "groupby shift": lambda f, new: f.groupby("a").shift(1),
    "groupby rank": lambda f, new: f.groupby("a").rank(),
    "groupby transform": lambda f, new: f.groupby("a")[["b"]].transform("max"),
    "groupby head": lambda f, new: f.groupby("a").head(1),
    "groupby filter": lambda f, new: f.groupby("a").filter(lambda part: len(part) > 1),
    "groupby other rolling": lambda f, new: f.groupby("c")["a"].rolling(1).sum().to_list(),
    "groupby other shift": lambda f, new: f.groupby("c")["a"].shift(1),
    "rolling": lambda f, new: f.rolling(2).sum(),
    "expanding": lambda f, new: f.expanding().max(),
    "ewm": lambda f, new: f[["a", "c"]].ewm(alpha=0.5).mean().round(9),
    "merge": lambda f, new: f.merge(new({"a": [1, 3], "w": [7, 8]}), on="a"),
    "merge left": lambda f, new: f.merge(new({"a": [1, 9], "w": [7, 8]}), on="a", how="left"),
    "merge outer": lambda f, new: f.merge(new({"a": [1, 9], "w": [7, 8]}), on="a", how="outer"),
    "merge from the right": lambda f, new: new({"a": [3, 1], "w": [7, 8]}).merge(f, on="a"),
    "merge column and labels": lambda f, new: f.merge(
        new({"r": [1, 3], "w": [7, 8]}).set_index("r"), left_on="a", right_index=True
    ),
    "join labels": lambda f, new: f.join(
        new({"r": [0, 2], "w": [7, 8]}).set_index("r"), how="inner"
    ),
    "sort_values": lambda f, new: f.sort_values("a", ascending=False).iloc[:1],
    "duplicated": lambda f, new: f.duplicated("a").to_list(),
    "drop_duplicates": lambda f, new: f.drop_duplicates("a"),
    "set_index": lambda f, new: f.set_index("a"),
    "nlargest": lambda f, new: f.nlargest(1, "a"),
    "query": lambda f, new: f.query("a > 1"),
    "melt": lambda f, new: f.melt(id_vars="a", value_vars=["c"]),
    "pivot_table": lambda f, new: (
        f.pivot_table(values="c", index="a", columns="c", aggfunc="sum").iloc[:, 0].to_list()
    ),
}


@pytest.mark.parametrize("method", SHARED_KEY)
def test_a_call_by_the_shared_name_gives_the_pandas_rows_of_the_column(method):
    if PANDAS_2 and method in ("join labels", "pivot_table"):
        pytest.skip("pandas 2 gives another answer")
    call = SHARED_KEY[method]
    theirs = _abc().to_pandas()
    theirs.index = pd.Index([0, 1, 2], name="k")
    ours = call(_under_level(_abc(), "a"), DataFrame)
    assert _by_number(_seen(ours)) == _k_as_a(_seen(call(theirs, pd.DataFrame)))


def _graded_sides():
    """A frame with a plain column c, and one with an ordered category c."""
    grades = pd.CategoricalDtype(["low", "high"], ordered=True)
    plain = pd.DataFrame({"k": [1, 2], "c": ["low", "high"]})
    graded = plain.assign(c=plain["c"].astype(grades))
    return DataFrame.from_pandas(plain), DataFrame.from_pandas(graded)


def _other_order(g):
    """The category of ``g`` with its labels the other way round, as the index."""
    labels = pd.Categorical(["low", "high"], ["high", "low"], ordered=True)
    return DataFrame.from_pandas(pd.DataFrame({"w": [1, 2]}, index=pd.Index(labels, name="c")))


def _ordered(got):
    """For each column of ``got`` and then each level, whether it is an ordered category."""
    theirs = got.to_pandas()
    kinds = [
        *theirs.dtypes,
        *(theirs.index.get_level_values(i).dtype for i in range(theirs.index.nlevels)),
    ]
    return [isinstance(kind, pd.CategoricalDtype) and kind.ordered for kind in kinds]


#: A join of a plain and a graded frame, and which columns, then levels, are ordered.
ORDERED = {
    "join": (lambda p, g: p.join(g, on="k"), [False, False, True, False]),
    "join swapped": (lambda p, g: g.join(p, on="k"), [False, True, False, False]),
    "merge": (lambda p, g: p.merge(g, on="k", suffixes=("_x", "")), [False, False, True, False]),
    "asof": (lambda p, g: p.asof(g, "k"), [False, False, True, False]),
    "interval": (
        lambda p, g: p.interval(g.rename({"k": "lo"}).with_columns(hi=col("lo")), "k", "lo", "hi"),
        [False, False, True, False],
    ),
    "key left": (lambda p, g: g.join(p, on="c", how="left"), [False, False, False, False]),
    "key left both": (lambda p, g: g.join(g, on="c", how="left"), [False, True, False, False]),
    "key left plain": (lambda p, g: p.join(g, on="c", how="left"), [False, False, False, False]),
    "key right": (lambda p, g: p.join(g, on="c", how="right"), [False, False, False, False]),
    "key semi": (lambda p, g: g.join(p, on="c", how="semi"), [False, True, False]),
    "key outer": (lambda p, g: g.join(p, on="c", how="outer"), [False, False, False, False]),
    "key outer both": (lambda p, g: g.join(g, on="c", how="outer"), [False, True, False, False]),
    "semi": (lambda p, g: g.join(p, on="k", how="semi"), [False, True, False]),
    "combine_first": (lambda p, g: p.combine_first(g), [False, False, False]),
    "combine_first swapped": (lambda p, g: g.combine_first(p), [False, False, False]),
    "combine_first both": (lambda p, g: g.combine_first(g), [False, True, False]),
    "combine_first one side": (lambda p, g: p[["k"]].combine_first(g), [False, True, False]),
    "labels": (
        lambda p, g: p.merge(g, left_index=True, right_index=True, suffixes=("_x", "_y")),
        [False, False, False, True, False],
    ),
    "shared level": (
        lambda p, g: g.set_index("c").merge(
            p.set_index("c"), left_index=True, right_index=True, suffixes=("_x", "_y")
        ),
        [False, False, False],
    ),
    "shared level both": (
        lambda p, g: g.set_index("c").merge(
            g.set_index("c"), left_index=True, right_index=True, suffixes=("_x", "_y")
        ),
        [False, False, True],
    ),
    "level of the right": (
        lambda p, g: p.set_index("c").join(g.rename({"k": "w"}).set_index("c"), how="right"),
        [False, False, True],
    ),
    "dropped level": (
        lambda p, g: p.assign(a=p["c"]).set_index("a")[["c"]].join(g.set_index("c"), how="left"),
        [False, False, False],
    ),
    "key and level": (
        lambda p, g: g.merge(
            g.rename({"k": "w"}).set_index("c"), left_on="c", right_index=True, how="outer"
        ),
        [False, True, False, False],
    ),
    "key and level of another order": (
        lambda p, g: g.merge(_other_order(g), left_on="c", right_index=True, how="outer"),
        [False, False, False, False],
    ),
    "level and key of another order": (
        lambda p, g: _other_order(g).merge(g, left_index=True, right_on="c", how="outer"),
        [False, False, False, False],
    ),
}


#: The first words of the joins above that a plan has too.
PLAN_JOINS = ("join", "asof", "interval", "key", "semi")


@pytest.mark.parametrize("method", ORDERED)
def test_a_join_gives_a_category_order_to_the_column_it_came_from(method):
    call, want = ORDERED[method]
    assert _ordered(call(*_graded_sides())) == want
    if method.split()[0] in PLAN_JOINS and " and " not in method:
        assert _ordered(call(*(side.lazy() for side in _graded_sides())).collect()) == want


def test_a_query_gives_the_order_of_a_category_to_no_other_column():
    grades = pd.CategoricalDtype(["low", "high"], ordered=True)
    f = DataFrame.from_pandas(
        pd.DataFrame(
            {"g": [1, 1], "x": ["low", "high"], "k": pd.Series(["high", "low"], dtype=grades)}
        )
    )
    assert _ordered(f.query(group_by="g", aggs=["first:x:k"])) == [False, False, False]
    assert _ordered(f.query(group_by="k", aggs=["count::n"])) == [True, False, False]
    assert _ordered(f.query(select=["k", "x"])) == [True, False, False]


#: The calls that make a column ``name``, or get one from another frame.
NEW_NAME = {
    "with_column": lambda f, name: f.with_column(name, col("c") * 2),
    "with_columns": lambda f, name: f.with_columns(**{name: col("c") * 2}),
    "select": lambda f, name: f.select((col("c") * 2).alias(name), "a"),
    "with_row_index": lambda f, name: f.with_row_index(name),
    "window": lambda f, name: f.window(["c"], ["c"], [("row_number", name)]),
    "resample": lambda f, name: f.resample(2).agg(**{name: ("c", "sum")}),
    "group_by": lambda f, name: f.group_by("a").agg(**{name: ("c", "sum")}),
    "join": lambda f, name: f.join(_beside(f, DataFrame({"c": [3, 4], name: [7, 8]})), on="c"),
    "asof": lambda f, name: f.asof(_beside(f, DataFrame({"c": [3, 4], name: [7, 8]})), "c"),
    "interval": lambda f, name: f.interval(
        _beside(f, DataFrame({"lo": [3], "hi": [3], name: [7]})), "c", "lo", "hi"
    ),
}


@pytest.mark.parametrize("name", ["a_", "__dftu_a__"])
@pytest.mark.parametrize("method", NEW_NAME)
def test_a_new_column_keeps_its_name_beside_a_level_with_the_name_of_a_column(method, name):
    if name != "a_" and method in ("resample", "group_by"):
        pytest.skip("names its columns after the group-by")
    call = NEW_NAME[method]
    for kind in (lambda f: f, lambda f: f.lazy()):
        want = _k_as_a(_collected(call(kind(_under_level(_abc(), "k")), name)))
        assert _by_number(_collected(call(kind(_under_level(_abc(), "a")), name))) == want


def test_a_lazy_join_beside_a_level_keeps_both_columns_of_one_name():
    rows = pd.DataFrame([[1, 10, 30], [2, 20, 40]], columns=["k", "a", "a"])
    left = DataFrame.from_pandas(rows.set_index(pd.Index([100, 200], name="i")))
    right = DataFrame({"k": [1, 2], "b": [5, 6]})
    want = [("a", [10, 20]), ("a", [30, 40]), ("b", [5, 6]), ("k", [1, 2])]
    for one, two in ((left, right), (right, left)):
        for got in (one.join(two, on="k"), one.lazy().join(two.lazy(), on="k").collect()):
            seen = got.to_pandas()
            cells = [(n, seen.iloc[:, i].to_list()) for i, n in enumerate(seen.columns)]
            assert sorted(cells) == want


def test_a_lazy_join_takes_an_index_of_names_and_a_level_with_no_text():
    left, right = DataFrame({"k": [1, 2], "v": [3, 4]}), DataFrame({"k": [2], "w": [5]})
    want = left.join(right, on="k").to_dict()
    for keys in ({"on": pd.Index(["k"])}, dict.fromkeys(("left_on", "right_on"), pd.Index(["k"]))):
        assert left.lazy().join(right.lazy(), **keys).collect().to_dict() == want
    one, two = (f.rename({"k": ""}).set_index("") for f in (left, right))
    assert _seen(one.lazy().join(two.lazy(), on="").collect()) == _seen(one.join(two, on=""))


def test_a_merge_names_a_missing_key_before_a_clash_of_suffixes():
    left, right = DataFrame({"a": [1], "a_x": [1]}), DataFrame({"a": [1]})
    with pytest.raises(Exception, match="gone"):
        left.merge(right, left_on="gone", right_on="a")
