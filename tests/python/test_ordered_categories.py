#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""An ordered pandas categorical keeps its labels and their order through the
ops of a DataFrame and a LazyFrame that keep its column."""

import os

import pytest

pd = pytest.importorskip("pandas")

import dftracer.utils as dftu  # noqa: E402
from dftracer.utils import DataFrame, col  # noqa: E402
from dftracer.utils.trace import TraceViewer  # noqa: E402

LEVELS = pd.CategoricalDtype(["low", "mid", "high", "never"], ordered=True)
MONTHS = pd.CategoricalDtype([3, 1, 9], ordered=True)


def _theirs():
    return pd.DataFrame(
        {
            "c": pd.Categorical(["mid", "low", None, "mid", "high"], dtype=LEVELS),
            "m": pd.Categorical([1, 3, 1, 9, 3], dtype=MONTHS),
            "x": [2, 1, 2, 2, 5],
            "t": ["low", "mid", "low", "mid", "low"],
        }
    )


def _ours():
    return DataFrame.from_pandas(_theirs())


ROW_OPS = {
    "sort_by": lambda d: d.sort_by("x"),
    "sort_by_multi": lambda d: d.sort_by_multi(["x", "t"]),
    "sort_values": lambda d: d.sort_values("x"),
    "sort_index": lambda d: d.sort_index(),
    "filter": lambda d: d.filter(col("x") > 1),
    "mask": lambda d: d[d["x"] > 1],
    "query": lambda d: d.query("x > 1"),
    "head": lambda d: d.head(2),
    "tail": lambda d: d.tail(2),
    "take": lambda d: d.take([3, 0]),
    "gather": lambda d: d.gather([3, 0, 0]),
    "gather_every": lambda d: d.gather_every(2),
    "slice": lambda d: d.slice(1, 3),
    "iloc": lambda d: d.iloc[1:3],
    "loc": lambda d: d.loc[[0, 1]],
    "reverse": lambda d: d.reverse(),
    "sample": lambda d: d.sample(3),
    "unique": lambda d: d.unique(),
    "drop_duplicates": lambda d: d.drop_duplicates("x"),
    "drop_nulls": lambda d: d.drop_nulls(),
    "dropna": lambda d: d.dropna(),
    "topk": lambda d: d.topk("x", 2),
    "top_k": lambda d: d.top_k(2, by="x"),
    "bottom_k": lambda d: d.bottom_k(2, by=["x", "t"]),
    "nlargest": lambda d: d.nlargest(2, "x"),
    "concat": lambda d: d.concat(d),
    "plan_concat": lambda d: dftu.concat([d, d]).collect(),
    "partition_by": lambda d: d.partition_by("x")[0],
    "select": lambda d: d.select(["c", "m"]),
    "drop": lambda d: d.drop("x"),
    "assign": lambda d: d.assign(y=col("x") * 2),
    "with_row_index": lambda d: d.with_row_index(),
    "set_index": lambda d: d.set_index("x"),
    "reset_index": lambda d: d.head(3).reset_index(),
    "with_column": lambda d: d.with_column("y", col("x") * 2),
    "with_columns": lambda d: d.with_columns(y=col("x"), t=col("x")),
    "clone": lambda d: d.clone(),
    "eval": lambda d: d.eval("y = x * 2"),
    "copy": lambda d: d.copy(),
    "lazy_filter": lambda d: d.lazy().filter(col("x") > 1).collect(),
    "lazy_sort": lambda d: d.lazy().sort_by("x").head(3).collect(),
    "chained": lambda d: d.filter(col("x") > 1).sort_by("x").head(2),
}


@pytest.mark.parametrize("nullable", [False, True])
@pytest.mark.parametrize("op", ROW_OPS)
def test_row_ops_keep_an_ordered_category(op, nullable):
    out = ROW_OPS[op](_ours())
    shown = out.to_pandas(nullable=nullable)
    assert shown["c"].dtype == LEVELS
    assert shown["m"].dtype == MONTHS
    assert [None if v is None else v for v in out["c"].to_list()] == [
        None if pd.isna(v) else v for v in shown["c"]
    ]
    assert out["m"].to_list() == shown["m"].tolist()


# The row ops and column picks that a plan has too.
PLAN_OPS = [
    *("sort_by", "sort_by_multi", "sort_values", "filter", "head", "tail", "gather"),
    *("gather_every", "slice", "reverse", "sample", "unique", "drop_duplicates"),
    *("drop_nulls", "topk", "top_k", "bottom_k", "concat", "select", "drop"),
    *("with_row_index", "set_index", "with_column", "with_columns", "clone", "chained"),
]


@pytest.mark.parametrize("op", PLAN_OPS)
def test_row_ops_of_a_plan_keep_an_ordered_category(op):
    shown = ROW_OPS[op](_ours().lazy()).collect().to_pandas()
    assert shown["c"].dtype == LEVELS
    assert shown["m"].dtype == MONTHS


def test_the_values_go_with_their_rows():
    want = _theirs().sort_values("x", kind="stable").reset_index(drop=True)
    pd.testing.assert_frame_equal(_ours().sort_by("x").to_pandas()[["c", "m"]], want[["c", "m"]])


def test_a_comparison_of_the_result_uses_the_label_order():
    shown = _ours().sort_by("x").to_pandas()["c"]
    assert (shown > "low").tolist() == [False, True, False, True, True]
    assert shown.min() == "low" and shown.max() == "high"


def test_rename_moves_the_category_and_a_copy_of_the_column_has_it():
    renamed = _ours().rename({"c": "k", "t": "c"}).to_pandas()
    assert renamed["k"].dtype == LEVELS
    assert not isinstance(renamed["c"].dtype, pd.CategoricalDtype)
    d = _ours()
    assert d.assign(k=d["c"]).to_pandas()["k"].dtype == LEVELS


def test_a_rewritten_column_is_no_category():
    d = _ours()
    upper = d.assign(c=d["t"], m=col("m") + 0).to_pandas()
    assert not isinstance(upper["c"].dtype, pd.CategoricalDtype)
    assert upper["m"].dtype == "int64"
    assert d.lazy().with_column("m", col("m") * 1).collect().to_pandas()["m"].dtype == "int64"


@pytest.mark.parametrize("op", ["assign", "with_columns"])
def test_each_assignment_reads_the_columns_as_they_are_by_then(op):
    d = _ours()
    out = getattr(d, op)(c=col("t"), k=col("c")).to_pandas()
    assert out["k"].tolist() == d["t"].to_list()
    assert not isinstance(out["k"].dtype, pd.CategoricalDtype)
    first = getattr(d, op)(k=col("c"), c=col("t")).to_pandas()
    assert first["k"].dtype == LEVELS
    assert not isinstance(first["c"].dtype, pd.CategoricalDtype)


# Each op makes a column under the name of an ordered category that it drops, or
# that an earlier op dropped.
NEW_COLUMNS = {
    "dropped": ("m", lambda d: d.drop("m").with_row_index("m")),
    "not_selected": ("m", lambda d: d.select("x").with_row_index("m")),
    "row_index_over": ("m", lambda d: d.with_row_index("m")),
    "reset_index": ("index", lambda d: d.reset_index()),
    "index_dropped": ("m", lambda d: d.set_index("m").set_index("x").with_row_index("m")),
    "with_column": ("m", lambda d: d.with_column("m", col("x"))),
    "rename": ("m", lambda d: d.drop("m").rename({"x": "m"})),
    "unpivot_name": ("variable", lambda d: d.unpivot(["t"], ["x"])),
    "unpivot_value": ("value", lambda d: d.unpivot(["t"], ["x"])),
    "melt": ("value", lambda d: d.melt(["t"], ["x"])),
    "pivot": ("low", lambda d: d.pivot("x", "t", "x")),
    "describe": ("statistic", lambda d: d.describe()),
    "window": ("m", lambda d: d.drop("m").window(["t"], ["x"], [("row_number", "m")])),
    "window_over": ("m", lambda d: d.window(["t"], ["x"], [("row_number", "m")])),
    "gap_fill": ("x", lambda d: d.gap_fill(["t"], "x", 1, [])),
    "null_count": ("m", lambda d: d.null_count()),
    "to_dummies": ("t_low", lambda d: d.drop("t_low").to_dummies("t")),
    "group_by": ("m", lambda d: d.group_by("t").agg(m=("x", "sum"))),
    "join": ("m", lambda d: d.drop("m").join(d.select("t", col("x").alias("m")), on="t")),
    "after_dummies": ("m", lambda d: d.to_dummies("t").with_column("m", col("x"))),
    "select_after_dummies": ("m", lambda d: d.to_dummies("t").select(col("x").alias("m"))),
    "group_after_dummies": ("m", lambda d: d.to_dummies("t").group_by("x").agg(m=("x", "sum"))),
}


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("op", NEW_COLUMNS)
def test_a_new_column_takes_no_order_from_an_old_one_of_its_name(op, lazy):
    name, step = NEW_COLUMNS[op]
    theirs = pd.DataFrame({"x": [2, 1, 3], "t": ["low", "mid", "low"]})

    def run(d):
        return step(d.lazy()).collect() if lazy else step(d)

    # The labels are every value of the new column, so only the kind tells the
    # two apart.
    made = run(DataFrame.from_pandas(theirs.assign(**{name: 0})))[name].drop_nulls().to_list()
    old = ["low", "mid", "x"] if isinstance(made[0], str) else [0, 1, 2]
    labels = pd.CategoricalDtype(list(dict.fromkeys([*old, *made])), ordered=True)
    d = DataFrame.from_pandas(theirs.assign(**{name: pd.Categorical(old, dtype=labels)}))
    assert d.to_pandas()[name].dtype == labels
    assert not getattr(run(d).to_pandas()[name].dtype, "ordered", False)


def _ordered(frame, name):
    return getattr(frame.to_pandas()[name].dtype, "ordered", False)


def test_a_rename_gives_no_order_to_two_columns_of_one_name():
    d = _ours()
    both = d.rename({"x": "z", "m": "z"})
    assert not _ordered(both, "z")
    assert not _ordered(d.rename({"m": "z", "x": "z"}), "z")
    assert not _ordered(d.rename({"x": "m"}), "m")
    assert _ordered(both, "c")


def test_a_rename_of_no_column_changes_nothing():
    out = _ours().rename({"nothing": "c"}).to_pandas()
    assert out["c"].dtype == LEVELS
    assert out["m"].dtype == MONTHS


@pytest.mark.parametrize("lazy", [False, True])
def test_describe_of_a_float_category_is_numbers(lazy):
    labels = pd.CategoricalDtype([1.0, 0.0, 2.0], ordered=True)
    d = DataFrame.from_pandas(pd.DataFrame({"f": pd.Categorical([1.0, 1.0], dtype=labels)}))
    assert _ordered(d, "f")
    # One row whose value is a label.
    out = d.lazy().describe().head(1).collect() if lazy else d.describe().head(1)
    assert out["f"].to_list() == [2.0]
    assert not _ordered(out, "f")


FILLS = {
    "fillna": lambda d, value: d.fillna({"c": value}).filter(col("x") != 2),
    "fill_null": lambda d, value: d.fill_null(value).filter(col("x") != 2),
    "plan": lambda d, value: d.lazy().fill_null(value).filter(col("x") != 2).collect(),
}


@pytest.mark.parametrize("fill", FILLS)
def test_a_filled_column_keeps_its_order_only_for_a_label(fill):
    # The filter drops the filled row, so each value left is a label again.
    lost = FILLS[fill](_ours(), "other")
    assert lost["c"].to_list() == ["low", "high"]
    assert not _ordered(lost, "c")
    assert FILLS[fill](_ours(), "never").to_pandas()["c"].dtype == LEVELS


def test_a_lazy_assignment_makes_new_values():
    plan = _ours().lazy()
    plan.loc[col("x") > 0, "m"] = 1
    assert plan.collect().to_pandas()["m"].dtype == "int64"


def test_an_aggregate_of_a_category_is_a_number():
    out = _ours().lazy().group_by("t").agg("sum:m:m").collect().to_pandas()
    assert out["m"].dtype == "int64"
    keyed = _ours().lazy().group_by("m").agg("sum:x:x").collect().to_pandas()
    assert keyed["m"].dtype == MONTHS


def test_a_value_that_is_no_label_gives_the_plain_column():
    filled = _ours().fillna({"c": "other"})
    assert not getattr(filled.to_pandas()["c"].dtype, "ordered", False)
    assert filled["c"].to_list() == ["mid", "low", "other", "mid", "high"]
    assert _ours().fillna({"c": "never"}).to_pandas()["c"].dtype == LEVELS


def test_concat_of_other_labels_is_not_ordered():
    a = DataFrame.from_pandas(_theirs()[["c"]])
    other = pd.CategoricalDtype(["high", "mid", "low"], ordered=True)
    b = DataFrame.from_pandas(pd.DataFrame({"c": pd.Categorical(["low"], dtype=other)}))
    out = a.concat(b)
    assert not getattr(out.to_pandas()["c"].dtype, "ordered", False)
    assert out["c"].to_list() == ["mid", "low", None, "mid", "high", "low"]


def test_an_ordered_index_level_keeps_its_order():
    theirs = _theirs().set_index("c")
    shown = DataFrame.from_pandas(theirs).sort_by("x").to_pandas()
    assert shown.index.dtype == LEVELS and shown.index.name == "c"


def test_an_unordered_category_is_not_made_ordered():
    theirs = pd.DataFrame({"c": pd.Categorical(["b", "a"]), "x": [2, 1]})
    assert not DataFrame.from_pandas(theirs).sort_by("x").to_pandas()["c"].dtype.ordered


def test_a_frame_with_a_datetime_column_keeps_the_order():
    theirs = _theirs().assign(when=pd.date_range("2024-01-01", periods=5))
    assert DataFrame.from_pandas(theirs).to_pandas()["c"].dtype == LEVELS


@pytest.mark.parametrize("filled", [False, True])
def test_a_sorted_frame_writes_and_reads_the_category(tmp_path, filled):
    d = _ours().sort_by("x")
    if filled:
        d = d.fillna({"c": "other"})
    path = os.path.join(str(tmp_path), "sorted.pfw.gz")
    d.write_table(path)
    back = TraceViewer(path).collect()
    assert back["c"].to_list() == d["c"].to_list()
    dtype = back.to_pandas()["c"].dtype
    assert (dtype == LEVELS) is (not filled)
    assert back.sort_by("x").to_pandas()["m"].dtype == MONTHS


def test_new_row_numbers_take_no_order_from_the_index_they_replace():
    index = pd.CategoricalIndex([1, 0, 2], categories=[1, 0, 2], ordered=True)
    d = DataFrame.from_pandas(pd.DataFrame({"x": [5, 6, 7], "y": [1, 2, 3]}, index=index))
    for source in (d, d.lazy()):
        out = source.set_index("x").reset_index(drop=True).set_index("y", append=True)
        got = (out if source is d else out.collect()).to_pandas()
        assert got.index.levels[0].dtype == "int64"
        assert got.index.tolist() == [(0, 1), (1, 2), (2, 3)]


ROW_NUMBERS = "__index_level_0__"


@pytest.mark.parametrize(
    "op",
    [
        lambda d: d.tail(2),
        lambda d: d.take([1, 0]),
        lambda d: d[d["y"] > 1],
        lambda d: d.sort_values("y", ascending=False),
        lambda d: d.sample(2),
        lambda d: d.loc[[1, 0]],
        lambda d: d.nlargest(2, "y"),
        lambda d: d.set_index("y", append=True),
    ],
    ids=["tail", "take", "mask", "sort_values", "sample", "loc", "nlargest", "set_index"],
)
def test_row_numbers_take_no_order_from_a_column_of_their_name(op):
    d = DataFrame.from_pandas(
        pd.DataFrame({"m": pd.Categorical([1, 0, 2], [1, 0, 2], ordered=True), "y": [1, 2, 3]})
    ).rename({"m": ROW_NUMBERS})
    out = op(d)
    assert out.index_names()[0] == ROW_NUMBERS
    assert out.to_pandas().index.get_level_values(0).dtype == "int64"
