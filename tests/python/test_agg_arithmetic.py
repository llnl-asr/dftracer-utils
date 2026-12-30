# SPDX-License-Identifier: MIT
"""``group_by(...).agg`` over arithmetic on aggregates, eager and lazy,
against polars."""

import math
from typing import Any, Callable, Dict, List

import pytest

from dftracer.utils import DataFrame, col, collect_all

pl = pytest.importorskip("polars")

# Group 3 has one row, group 4 has no value of "a" and "i" at all.
DATA: Dict[str, List[Any]] = {
    "k": [1, 1, 1, 2, 2, 2, 3, 4, 4],
    "g": [0, 0, 1, 0, 1, 1, 0, 0, 0],
    "a": [1.0, 2.0, None, 3.0, 5.0, 4.0, 6.0, None, None],
    "b": [4.0, None, 7.0, 2.5, 1.0, 8.0, 0.0, 1.0, 3.0],
    "i": [3, 1, None, 4, 1, 5, 9, None, None],
    "j": [2, 7, 1, None, 2, 8, 1, 2, 3],
}

Case = Callable[[Any], Any]

CASES: Dict[str, Case] = {
    "sub": lambda c: c("a").max() - c("b").min(),
    "add": lambda c: c("a").sum() + c("b").mean(),
    "mul": lambda c: c("i").sum() * c("j").max(),
    "div_float": lambda c: c("a").sum() / c("b").sum(),
    "div_int": lambda c: c("i").sum() / c("j").sum(),
    "div_zero": lambda c: c("j").sum() / (c("j").min() - c("j").min()),
    "agg_add_lit": lambda c: c("a").max() + 1,
    "lit_add_agg": lambda c: 1 + c("a").max(),
    "agg_sub_lit": lambda c: c("i").max() - 2,
    "lit_sub_agg": lambda c: 10 - c("i").max(),
    "agg_mul_lit": lambda c: c("a").min() * 2.5,
    "lit_mul_agg": lambda c: 3 * c("i").min(),
    "agg_div_lit": lambda c: c("i").sum() / 4,
    "lit_div_agg": lambda c: 100 / c("a").sum(),
    "pow_float": lambda c: c("a").mean() ** 2,
    "pow_int": lambda c: c("i").max() ** 2,
    "pow_zero": lambda c: c("a").max() ** 0,
    "lit_pow": lambda c: 2.0 ** c("a").min(),
    "agg_pow_agg": lambda c: c("b").max() ** c("a").min(),
    "agg_pow_expr": lambda c: c("a").max() ** (c("b").min() - 1),
    "expr_pow_agg": lambda c: (c("a").max() - 1) ** c("b").min(),
    "neg_agg": lambda c: -c("a").max(),
    "neg_expr": lambda c: -(c("i").max() - c("j").min()),
    "expr_add_agg": lambda c: (c("a").max() - c("a").min()) + c("b").max(),
    "agg_sub_expr": lambda c: c("b").max() - (c("a").max() * 2),
    "nested": lambda c: (c("a").max() - c("b").min()) / c("a").count(),
    "same_agg_twice": lambda c: c("a").max() / c("a").max(),
    "computed_value": lambda c: (c("a") * 2).max() - c("a").min(),
}


def _ours() -> DataFrame:
    return DataFrame(DATA)


def _same(got: Any, want: Any, keys: List[str]) -> None:
    left = pl.DataFrame(got.to_dict())
    assert left.columns == want.columns
    a, b = left.sort(keys).to_dict(as_series=False), want.sort(keys).to_dict(as_series=False)
    for name in want.columns:
        assert len(a[name]) == len(b[name]), name
        for x, y in zip(a[name], b[name]):
            if y is None:
                assert x is None, (name, a[name], b[name])
            elif isinstance(y, float):
                assert isinstance(x, float), (name, a[name], b[name])
                assert (math.isnan(x) and math.isnan(y)) or x == pytest.approx(y, rel=1e-9), (
                    name,
                    a[name],
                    b[name],
                )
            else:
                assert type(x) is type(y) and x == y, (name, a[name], b[name])


@pytest.mark.parametrize("name", list(CASES))
def test_eager_matches_polars(name: str) -> None:
    make = CASES[name]
    got = _ours().group_by("k").agg(make(col).alias("r"))
    want = pl.DataFrame(DATA).group_by("k").agg(make(pl.col).alias("r"))
    _same(got, want, ["k"])


@pytest.mark.parametrize("name", list(CASES))
def test_lazy_matches_polars(name: str) -> None:
    make = CASES[name]
    got = _ours().lazy().group_by("k").agg(make(col).alias("r")).collect()
    want = pl.DataFrame(DATA).group_by("k").agg(make(pl.col).alias("r"))
    _same(got, want, ["k"])


@pytest.mark.parametrize("lazy", [False, True])
def test_corr_squared_over_two_keys(lazy: bool) -> None:
    data: Dict[str, List[Any]] = {
        "id2": [1] * 5 + [1] * 4 + [2] * 4 + [3],
        "id4": [1] * 5 + [2] * 4 + [1] * 4 + [1],
        "v1": [1, 2, None, 4, 5, 3, 1, 4, 1, 9, 2, 6, 5, 3],
        "v2": [2, 1, 4, None, 9, 2, 7, 1, 8, 2, 8, 1, 8, 4],
    }
    frame = DataFrame(data)
    expr = (col("v1").corr(col("v2")) ** 2).alias("r2")
    got = (
        frame.lazy().group_by(["id2", "id4"]).agg(expr).collect()
        if lazy
        else frame.group_by(["id2", "id4"]).agg(expr)
    )
    want = pl.DataFrame(data).group_by("id2", "id4").agg((pl.corr("v1", "v2") ** 2).alias("r2"))
    single = (pl.col("id2") == 3) & (pl.col("id4") == 1)
    rows = pl.DataFrame(got.to_dict())
    others = DataFrame(rows.filter(~single).to_dict(as_series=False))
    _same(others, want.filter(~single), ["id2", "id4"])
    # The corr aggregate of this engine gives 0.0 for a one-row group, where
    # polars gives NaN.
    assert rows.filter(single)["r2"].to_list() == [0.0]


def _mixed(c: Any) -> List[Any]:
    return [
        c("a").sum().alias("s"),
        (c("a").max() - c("b").min()).alias("r"),
        c("b").max().alias("m"),
        (c("a").max() * c("j").sum()).alias("t"),
    ]


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("form", ["positional", "list", "keyword"])
def test_computed_beside_plain_keeps_the_argument_order(lazy: bool, form: str) -> None:
    def run(frame: Any, c: Any) -> Any:
        items = _mixed(c)
        grouped = frame.group_by("k")
        if form == "positional":
            return grouped.agg(*items)
        if form == "list":
            return grouped.agg(items)
        return grouped.agg(
            s=c("a").sum(),
            r=c("a").max() - c("b").min(),
            m=c("b").max(),
            t=c("a").max() * c("j").sum(),
        )

    frame = _ours()
    got = run(frame.lazy(), col).collect() if lazy else run(frame, col)
    _same(got, run(pl.DataFrame(DATA), pl.col), ["k"])


@pytest.mark.parametrize("lazy", [False, True])
def test_whole_frame_as_one_group(lazy: bool) -> None:
    frame = _ours()
    expr = ((col("a").max() - col("b").min()) / col("a").count()).alias("r")
    got = frame.lazy().group_by([]).agg(expr).collect() if lazy else frame.group_by([]).agg(expr)
    want = pl.DataFrame(DATA).select(
        ((pl.col("a").max() - pl.col("b").min()) / pl.col("a").count()).alias("r")
    )
    assert got.columns == ["r"]
    assert got["r"].to_list() == pytest.approx(want["r"].to_list())


@pytest.mark.parametrize("lazy", [False, True])
def test_empty_input(lazy: bool) -> None:
    frame = _ours().head(0)
    expr = (col("a").max() ** 2 - col("b").min()).alias("r")
    got = frame.lazy().group_by("k").agg(expr).collect() if lazy else frame.group_by("k").agg(expr)
    assert got.columns == ["k", "r"] and len(got) == 0


def test_pandas_groupby_keeps_the_keys_as_the_index() -> None:
    expr = (col("a").max() - col("b").min()).alias("r")
    got = _ours().groupby("k").agg(expr)
    plain = _ours().groupby("k").agg(col("a").max().alias("r"))
    assert got.columns == plain.columns
    assert got.index_names() == plain.index_names()
    assert got.reset_index()["k"].to_list() == [1, 2, 3, 4]


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize(
    "make,error,match",
    [
        (lambda: col("a").max() - col("b").min(), TypeError, "alias"),
        (lambda: (col("a") - col("b").min()).alias("r"), TypeError, "outside an aggregate"),
        (lambda: (col("a") ** col("b").min()).alias("r"), TypeError, "outside an aggregate"),
        (lambda: (col("a") * 2).alias("r"), TypeError, "no aggregate"),
        (lambda: (col("a").max() - 1).cum_sum().alias("r"), TypeError, "cumsum"),
        (lambda: (col("a").max() - 1).alias("k"), ValueError, "k"),
        (
            lambda: [col("a").sum().alias("r"), (col("a").max() - 1).alias("r")],
            ValueError,
            "'r'",
        ),
        (
            lambda: [(col("a").max() - 1).alias("r"), (col("a").min() - 1).alias("r")],
            ValueError,
            "'r'",
        ),
    ],
)
def test_refused(lazy: bool, make: Callable[[], Any], error: type, match: str) -> None:
    frame = _ours()
    grouped = frame.lazy().group_by("k") if lazy else frame.group_by("k")
    items = make()
    with pytest.raises(error, match=match):
        grouped.agg(*(items if isinstance(items, list) else [items]))


@pytest.mark.parametrize("lazy", [False, True])
def test_negation_of_a_row_expression(lazy: bool) -> None:
    frame = _ours()
    named = (-(col("a") - col("b"))).alias("r")
    got = frame.lazy().select(named).collect() if lazy else frame.select(named)
    want = pl.DataFrame(DATA).select((-(pl.col("a") - pl.col("b"))).alias("r"))
    assert got["r"].to_list() == want["r"].to_list()


@pytest.mark.parametrize("lazy", [False, True])
def test_negation_of_a_duration_aggregate(lazy: bool) -> None:
    pytest.importorskip("pyarrow")
    data = pl.DataFrame({"k": [1, 1, 2], "d": pl.Series([5, 9, None], dtype=pl.Duration("us"))})
    frame = DataFrame.from_arrow(data.to_arrow())
    expr = (-col("d").max()).alias("r")
    got = frame.lazy().group_by("k").agg(expr).collect() if lazy else frame.group_by("k").agg(expr)
    want = data.group_by("k").agg((-pl.col("d").max()).alias("r"))
    _same(got, want, ["k"])


def test_lazy_computed_value_matches_eager() -> None:
    expr = ((col("a") * 2).max() - 1).alias("r")
    got = _ours().lazy().group_by("k").agg(expr).collect()
    want = _ours().group_by("k").agg(expr)
    assert got.columns == want.columns == ["k", "r"]
    assert got.sort_by("k").to_dict() == want.sort_by("k").to_dict()


ROWS = 3000
WIDE = DataFrame(
    {
        "k": [i * 7919 % 41 for i in range(ROWS)],
        "i": [i * 31 % 1000 - 500 for i in range(ROWS)],
        "j": [i % 4 for i in range(ROWS)],
        "x": [i * 37 % 256 / 8.0 for i in range(ROWS)],
        "t": [f"Word-{i % 97}" for i in range(ROWS)],
    }
)

VALUES: Dict[str, Callable[[], Any]] = {
    "plain": lambda: col("i") * 3 + 1,
    "text": lambda: col("t").str.upper(),
    "floordiv": lambda: col("i") // col("j"),
    "mod_number": lambda: col("i") % 7,
    "power": lambda: col("x") ** 2,
    "nested": lambda: (col("i") % 7) * 2 + col("j"),
    "running": lambda: col("i").cum_sum(),
    "math": lambda: col("x").sqrt(),
}

AGGREGATES: Dict[str, Callable[[Any], Any]] = {
    "sum": lambda e: e.sum(),
    "max": lambda e: e.max(),
    "count": lambda e: e.count(),
    "median": lambda e: e.median(),
    "first": lambda e: e.first(),
    "n_unique": lambda e: e.n_unique(),
    "set_union": lambda e: e.set_union(),
    "typed_union": lambda e: e.set_union(typed=True),
    "sample": lambda e: e.sample(3),
    "approx_topk": lambda e: e.approx_topk(ROWS),
    "list_sorted": lambda e: e.list_sorted(col("i")),
    "topk_by_computed": lambda e: col("i").topk(e, 2),
    "argmax": lambda e: e.argmax(col("i") % 13),
    "arg_max": lambda e: e.arg_max(),
}
OF_NUMBERS = ("sum", "max", "median", "topk_by_computed", "arg_max")


def _near(got: list[Any], want: list[Any]) -> bool:
    return len(got) == len(want) and all(
        g is w if g is None or w is None else math.isclose(g, w, rel_tol=1e-12)
        for g, w in zip(got, want)
    )


@pytest.mark.parametrize(
    ("aggregate", "value"),
    [(a, v) for a in AGGREGATES for v in VALUES if v != "text" or a not in OF_NUMBERS],
)
def test_an_aggregate_of_a_computed_value_equals_that_of_a_column(
    aggregate: str, value: str
) -> None:
    computed = AGGREGATES[aggregate](VALUES[value]()).alias("out")
    made = WIDE.with_columns(made=VALUES[value]())
    bare = AGGREGATES[aggregate](col("made")).alias("out")
    for keys in (["k"], ["k", "j"], []):
        want = made.group_by(keys).agg(bare)
        plan = WIDE.lazy().group_by(keys).agg(computed)
        routes = {
            "eager": WIDE.group_by(keys).agg(computed),
            "collect(0)": plan.collect(0),
            "collect(64)": plan.collect(64),
            "spill": plan.memory_budget(65536).collect(256),
            "async": plan.collect_async(1024).get(),
            "collect_all": collect_all([plan])[0],
        }
        for route, got in routes.items():
            assert got.columns == [*keys, "out"], (route, keys)
            assert got["out"].dtype == want["out"].dtype, (route, keys)
            rows = [got, want] if not keys else [got.sort_by_multi(keys), want.sort_by_multi(keys)]
            a, b = (r.to_dict() for r in rows)
            if want["out"].dtype.is_float:
                assert _near(a.pop("out"), b.pop("out")), (route, keys)
            assert a == b, (route, keys)


@pytest.mark.parametrize("value", [v for v in VALUES if v != "text"])
def test_an_aggregate_of_a_computed_value_goes_over_its_group(value: str) -> None:
    computed = VALUES[value]()
    if value == "running":
        made = WIDE.with_columns(made=col("i").cum_sum().over("k"))
    else:
        made = WIDE.with_columns(made=computed)
    want = made.with_columns(out=col("made").sum().over("k"))["out"].to_list()
    over = computed.sum().over("k")
    assert WIDE.with_columns(out=over)["out"].to_list() == pytest.approx(want, rel=1e-12)
    got = WIDE.lazy().with_column("out", over).collect()["out"].to_list()
    assert got == pytest.approx(want, rel=1e-12)


def test_the_second_column_of_a_column_op_runs_within_the_group() -> None:
    over = (col("i") // col("j").cum_sum()).sum().over("k")
    made = WIDE.with_columns(run=col("j").cum_sum().over("k"))
    want = made.with_columns(out=(col("i") // col("run")).sum().over("k"))["out"].to_list()
    assert WIDE.with_columns(out=over)["out"].to_list() == want
    assert WIDE.lazy().with_column("out", over).collect()["out"].to_list() == want


def test_an_aggregate_of_a_text_function_goes_over_its_group() -> None:
    for value in (col("t").str.count("[0-9]"), col("t").str.capitalize().str.len_bytes()):
        want = WIDE.with_columns(made=value).with_columns(out=col("made").sum().over("k"))
        over = value.sum().over("k")
        assert WIDE.with_columns(out=over)["out"].to_list() == want["out"].to_list()
        got = WIDE.lazy().with_column("out", over).collect()["out"].to_list()
        assert got == want["out"].to_list()


def test_a_computed_value_keeps_its_name_beside_other_aggregates() -> None:
    frame = WIDE.with_columns(__dftu_value_0__=col("i"))
    aggs = [
        (col("i") // 3).sum(),
        col("__dftu_value_0__").max().alias("most"),
        ((col("i") % 5).max() - (col("i") % 5).min()).alias("spread"),
        col("i").min(),
    ]
    got = frame.group_by("k").agg(*aggs)
    want = frame.lazy().group_by("k").agg(*aggs).collect()
    assert got.columns == want.columns
    assert got.sort_by("k").to_dict() == want.sort_by("k").to_dict()


def test_a_pandas_groupby_takes_an_aggregate_of_a_column_op() -> None:
    frame = DataFrame({"k": [1, None, 1, 2], "i": [7, 8, 9, 10], "j": [2, 1, 0, 3]})
    aggs = {"s": (col("i") // col("j")).sum(), "u": (col("i") % 4).set_union()}
    got = frame.groupby("k").agg(**aggs)
    assert got.index_names() == ["k"]
    assert got.reset_index().to_dict() == {"k": [1, 2], "s": [3, 3], "u": ["1\x1e3", "2"]}
    rows = frame.groupby("k", dropna=False).agg(**aggs).reset_index()
    assert sorted(rows["s"].to_list()) == [3, 3, 8]
    labelled = frame.set_index("j").groupby("k").agg(top=(col("i") % 4).max())
    assert labelled.reset_index()["top"].to_list() == [3, 2]


ROW_BY_ROW: Dict[str, Callable[[Any], Any]] = {
    "cbrt": lambda e: e.cbrt(),
    "log10": lambda e: e.log10(),
    "log1p": lambda e: e.log1p(),
    "expm1": lambda e: (e / 100).expm1(),
    "sin": lambda e: e.sin(),
    "erf": lambda e: e.erf(),
}


@pytest.mark.parametrize("name", ROW_BY_ROW)
def test_a_row_by_row_function_works_inside_and_around_an_aggregate(name: str) -> None:
    f = ROW_BY_ROW[name]
    whole = col("i").abs() + 1
    want = WIDE.with_columns(made=f(whole)).with_columns(out=col("made").mean().over("k"))
    over = f(whole).mean().over("k")
    around = f(whole.sum() + 0).alias("out")
    sums = WIDE.group_by("k").agg(whole.sum().alias("s")).sort_by("k")
    rooted = f(col("s")).apply(sums).to_list()
    for frame in (
        WIDE.with_columns(out=over),
        WIDE.lazy().with_column("out", over).collect(),
    ):
        assert frame["out"].to_list() == pytest.approx(want["out"].to_list(), rel=1e-12)
    for got in (
        WIDE.group_by("k").agg(around),
        WIDE.lazy().group_by("k").agg(around).collect(64),
    ):
        assert got.sort_by("k")["out"].to_list() == pytest.approx(rooted, rel=1e-12)
