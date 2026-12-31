# SPDX-License-Identifier: MIT
from __future__ import annotations

import pytest

from dftracer.utils import DataFrame, col, when
from dftracer.utils._agg import count


@pytest.mark.parametrize("lazy", [False, True])
def test_a_row_count_alone_with_no_key_counts_the_rows(lazy):
    df = DataFrame({"flags": [1, 2, 7]})
    if lazy:
        got = df.lazy().group_by([]).agg(count()).collect()
    else:
        got = df.group_by([]).agg(count())
    assert got.to_dict() == {"count": [3]}


def test_a_group_size_with_no_key_counts_the_rows():
    assert DataFrame({"flags": [1, 2]}).group_by([]).size().to_dict() == {"size": [2]}


@pytest.mark.parametrize(
    "agg",
    [
        "distinct:x:d::0.5",
        col("x").distinct(0.5),  # type: ignore[arg-type]
        col("x").sample(0.5),  # type: ignore[arg-type]
        col("x").topk(col("x"), 0.5),  # type: ignore[arg-type]
    ],
)
@pytest.mark.parametrize("lazy", [False, True])
def test_a_sketch_width_below_one_takes_the_default(agg, lazy):
    df = DataFrame({"a": [1, 1, 2], "x": [1, 2, 3]})
    if lazy:
        got = df.lazy().group_by("a").agg(agg).collect()
    else:
        got = df.group_by("a").agg(agg)
    assert got["a"].to_list() == [1, 2]
    values = got[got.columns[1]].to_list()
    assert [v if isinstance(v, int) else len(v) for v in values] == [2, 1]


def test_group_keys_named_count_or_with_a_colon_stay_keys():
    df = DataFrame({"count": [1, 1, 2], "v": [1, 2, 3], "a:b": [5, 5, 6]})
    got = df.group_by(["a:b", "count"], col("v").sum())
    assert got.to_dict() == {"a:b": [5, 6], "count": [1, 2], "sum_v": [3, 3]}


@pytest.mark.parametrize("period", [None, 20])
@pytest.mark.parametrize("lazy", [False, True])
def test_a_dynamic_aggregate_named_as_the_time_key_is_refused(period, lazy):
    df = DataFrame({"ts": [0, 1, 10, 11], "v": [1, 2, 3, 4]})
    aggs = [col("v").sum().alias("ts")]
    with pytest.raises(ValueError, match="time column"):
        if lazy:
            df.lazy().group_by_dynamic("ts", 10, period=period, aggs=aggs).collect()
        else:
            df.group_by_dynamic("ts", 10, period=period, aggs=aggs)


@pytest.mark.parametrize("agg", ["sum::z", col("").sum().alias("z")])
def test_a_lazy_group_by_reads_a_column_named_empty(agg):
    df = DataFrame({"k": [1, 1, 2], "": [1, 2, 3]})
    got = df.lazy().group_by("k").agg(agg).collect()
    assert got.to_dict() == df.group_by("k").agg(agg).to_dict() == {"k": [1, 2], "z": [3, 3]}


@pytest.mark.parametrize(
    ("op", "want"),
    [
        ("first", [1.25, 3.75]),
        ("last", [2.5, 3.75]),
        ("min", [1.25, 3.75]),
        ("max", [2.5, 3.75]),
        ("sum", [3.75, 3.75]),
        ("mean", [1.875, 3.75]),
    ],
)
@pytest.mark.parametrize("lazy", [False, True])
def test_a_decimal_group_aggregate_reads_the_decimal_values(op, want, lazy):
    from decimal import Decimal

    from dftracer.utils import Series

    df = DataFrame(
        {"k": [1, 1, 2], "d": Series.from_list([Decimal("1.25"), Decimal("2.50"), Decimal("3.75")])}
    )
    agg = getattr(col("d"), op)()
    if lazy:
        plan = df.lazy().group_by("k").agg(agg)
        got = plan.collect()
        assert plan.schema == got.schema
    else:
        got = df.group_by("k").agg(agg)
    assert got[f"{op}_d"].to_list() == want


def test_a_decimal_sample_keeps_the_decimal_text():
    from decimal import Decimal

    from dftracer.utils import Series

    df = DataFrame(
        {"k": [1, 1, 2], "d": Series.from_list([Decimal("1.25"), Decimal("2.50"), Decimal("3.75")])}
    )
    got = df.group_by("k").agg(col("d").sample())
    assert got["sample_d"].to_list() == [["1.25", "2.50"], ["3.75"]]


def _no_match_right():
    r = DataFrame({"k": [7], "xs": [[1, 2]], "s": [{"x": 1}]})
    return r.lazy().join(DataFrame({"k": [8]}).lazy(), on="k", how="inner")


@pytest.mark.parametrize("how", ["left", "full"])
def test_a_lazy_join_with_a_nested_right_side_of_no_rows_gives_typed_nulls(how):
    a = DataFrame({"k": [1, 2]})
    got = a.lazy().join(_no_match_right(), on="k", how=how).collect(batch_size=1)
    assert got.to_dict() == {"k": [1, 2], "xs": [None, None], "s": [None, None]}
    assert got.schema == a.lazy().join(_no_match_right(), on="k", how=how).collect().schema


def test_a_nested_plan_of_no_rows_keeps_its_columns():
    got = _no_match_right().collect(batch_size=1)
    assert got.to_dict() == {"k": [], "xs": [], "s": []}
    assert got.schema == _no_match_right().collect().schema


def test_a_lazy_join_finds_a_key_renamed_after_a_group_by_that_keeps_nulls():
    lf = DataFrame({"k": [1, 1, None], "v": [1, 2, 3]}).lazy()
    grouped = lf.group_by("k", dropna=False).agg(col("v").sum()).rename({"k": "kk"})
    got = lf.with_columns(kk=col("k")).join(grouped, on=["kk"]).collect()
    assert got.to_dict() == {"k": [1, 1], "v": [1, 2], "kk": [1, 1], "sum_v": [3, 3]}


def _bits(x):
    import struct

    return struct.unpack("<Q", struct.pack("<d", x))[0]


@pytest.mark.parametrize("agg", ["sum", "mean", "max", "count"])
@pytest.mark.parametrize("zeros", [[-0.0, 0.0], [0.0, -0.0]])
@pytest.mark.parametrize("batch_size", [None, 1])
def test_a_lazy_reduce_pivot_keeps_the_first_rows_float_index_bits(agg, zeros, batch_size):
    import struct

    nan = struct.unpack("<d", struct.pack("<Q", 0x7FF8000000000123))[0]
    df = DataFrame({"i": [*zeros, nan, 1.0], "on": ["a", "b", "a", "b"], "v": [1, 2, 3, 4]})
    want = df.pivot(on="on", index="i", values="v", aggregate_function=agg)
    plan = df.lazy().pivot("i", "on", "v", agg)
    got = plan.collect() if batch_size is None else plan.collect(batch_size=batch_size)
    assert [_bits(x) for x in got["i"].to_list()] == [_bits(x) for x in want["i"].to_list()]
    assert got.drop("i").to_dict() == want.drop("i").to_dict()


@pytest.mark.parametrize(
    ("expr", "want"),
    [
        (col("v").cum_sum().sum().over("k"), [7, 7, 9]),
        ((col("v").cum_sum() * 2).max().over("k"), [8, 8, 18]),
    ],
)
@pytest.mark.parametrize("lazy", [False, True])
def test_a_column_op_inside_an_aggregate_over_runs_within_each_group(expr, want, lazy):
    df = DataFrame({"k": [0, 0, 1], "v": [3, 1, 9]})
    if lazy:
        got = df.lazy().with_columns(expr.alias("r")).collect()
    else:
        got = df.with_columns(expr.alias("r"))
    assert got["r"].to_list() == want


_NUL_FRAME = DataFrame({"a": [1], "k": [1]})


@pytest.mark.parametrize(
    "make",
    [
        lambda: DataFrame({"a\0b": [1]}),
        lambda: _NUL_FRAME.rename({"a": "x\0y"}),
        lambda: _NUL_FRAME.lazy().rename({"a": "x\0y"}).collect(),
        lambda: _NUL_FRAME.select("a\0b"),
        lambda: _NUL_FRAME.lazy().select("a\0b").collect(),
        lambda: _NUL_FRAME.group_by("k\0").agg(col("a").sum()),
        lambda: _NUL_FRAME.join(_NUL_FRAME, on="k\0"),
        lambda: _NUL_FRAME.with_columns(col("a").alias("z\0")),
        lambda: _NUL_FRAME.drop("a\0"),
        lambda: _NUL_FRAME.filter(items=["a\0"]),
        lambda: DataFrame({"i": [1, 1], "c": [b"p\0q", b"p"], "v": [1, 2]}).pivot(
            index="i", on="c", values="v"
        ),
    ],
    ids=[
        "ctor",
        "rename",
        "lazy_rename",
        "select",
        "lazy_select",
        "group_key",
        "join_on",
        "alias",
        "drop",
        "filter_items",
        "pivot_bytes",
    ],
)
def test_a_column_name_with_a_nul_is_refused(make):
    with pytest.raises(ValueError, match="null character"):
        make()


def test_a_key_named_value_in_an_apply_is_refused():
    df = DataFrame({"value": [1, 1, 2], "x": [1, 2, 3]})
    with pytest.raises(ValueError, match="clashes with the value output"):
        df.group_by("value").apply(lambda g: len(g))


@pytest.mark.parametrize("how", ["eager", "lazy", "eager_agg", "lazy_agg"])
def test_a_broadcast_sum_reads_a_column_named_with_a_colon(how):
    df = DataFrame({"k": [1, 1, 2], "x:0": [1, 2, 3], "x": [10, 20, 30]})
    if how == "eager":
        got = df.group_by("k").sum()
    elif how == "lazy":
        got = df.lazy().group_by("k").sum().collect()
    elif how == "eager_agg":
        got = df.group_by("k").agg("sum")
    else:
        got = df.lazy().group_by("k").agg("sum").collect()
    assert got.to_dict() == {"k": [1, 2], "x:0": [3, 3], "x": [30, 30]}


@pytest.mark.parametrize("lazy", [False, True])
def test_a_resample_sum_reads_a_column_named_with_a_colon(lazy):
    df = DataFrame({"t": [0, 1, 2, 3], "x:0": [1, 2, 3, 4], "x": [10, 20, 30, 40]})
    frame = df.lazy() if lazy else df
    got = frame.resample(2, on="t").sum()
    got = got.collect() if lazy else got
    assert got.to_dict() == {"t": [0, 2], "x:0": [3, 7], "x": [30, 70]}


def test_a_lazy_aggregate_reads_and_names_a_column_with_a_colon():
    df = DataFrame({"k": [1, 1, 2], "x:0": [1, 2, 3]})
    got = df.lazy().group_by("k").agg(col("x:0").max().alias("a:b")).collect()
    assert got.to_dict() == {"k": [1, 2], "a:b": [2, 3]}


def test_a_fixed_size_binary_expression_over_many_windows_keeps_its_values():
    pa = pytest.importorskip("pyarrow")
    n = (1 << 16) * 2 + 5
    vals = [None if i % 7 == 0 else bytes([i % 256]) * 3 for i in range(n)]
    df = DataFrame.from_arrow(pa.table({"b": pa.array(vals, pa.binary(3)), "i": list(range(n))}))
    out = df.with_columns(when(col("i") % 2 == 0).then(col("b")).otherwise(col("b")).alias("c"))
    assert out["c"].to_list() == vals


@pytest.mark.parametrize("lazy", [False, True])
def test_a_decimal_sum_beside_a_raw_aggregate_of_that_column_is_a_float(lazy):
    from decimal import Decimal

    df = DataFrame({"k": [1, 1], "d": [Decimal("1.25"), Decimal("2.50")]})
    aggs = (col("d").sum(), col("d").sample())
    got = df.lazy().group_by("k").agg(*aggs).collect() if lazy else df.group_by("k").agg(*aggs)
    assert got["sum_d"].to_list() == [3.75]


@pytest.mark.parametrize("key", ["count", "a:b"])
def test_a_reduce_keeps_a_second_key_named_like_a_spec(key):
    df = DataFrame({"k": [1, 1], key: [5, 5], "v": [1, 2]})
    assert df.group_by(["k", key]).sum().to_dict() == {"k": [1], key: [5], "v": [3]}


@pytest.mark.parametrize("key", ["count", "a:b"])
def test_a_spec_tuple_after_a_key_named_like_a_spec(key):
    df = DataFrame({key: [1, 1, 2], "v": [1, 2, 3]})
    got = df.group_by(key, ("sum", "v", "z", "", 0.0, 0, 0))
    assert got.to_dict() == {key: [1, 2], "z": [3, 3]}


@pytest.mark.parametrize("field", [0, 1, 2, 3])
def test_a_spec_tuple_with_a_nul_in_a_name_is_refused(field):
    spec = ["sum", "v", "z", "", 0.0, 0, 0]
    spec[field] = "v\0x"
    with pytest.raises(ValueError, match="null character"):
        DataFrame({"k": [1], "v": [2]}).group_by("k", tuple(spec))


@pytest.mark.parametrize(
    "call",
    [
        lambda df: df.column_index("a\0b"),
        lambda df: df.with_row_index("i\0j"),
        lambda df: df.explode("a\0b"),
        lambda df: df.to_dummies("a\0b"),
    ],
    ids=["column_index", "with_row_index", "explode", "to_dummies"],
)
def test_a_nul_name_in_a_one_name_method_is_a_value_error(call):
    with pytest.raises(ValueError, match="null character"):
        call(DataFrame({"a": [1]}))


@pytest.mark.parametrize("spec", ["count", "sum:v:q"])
def test_a_spec_string_before_a_spec_tuple_stays_a_spec(spec):
    df = DataFrame({"k": [1, 1], "v": [2, 3]})
    got = df.group_by("k", spec, ("sum", "v", "z", "", 0.0, 0, 0)).to_dict()
    assert got["k"] == [1] and got["z"] == [5] and len(got) == 3


@pytest.mark.parametrize("how", ["eager", "lazy", "spill"])
def test_a_null_never_ranks_in_top_k(how):
    f = DataFrame({"v": [None, 1, 5, None], "i": [0, 1, 2, 3]})
    source = {"eager": f, "lazy": f.lazy(), "spill": f.lazy().memory_budget(1)}[how]

    def rows(out):
        return (out if how == "eager" else out.collect())["i"].to_list()

    assert rows(source.top_k(3, by="v")) == [2, 1]
    assert rows(source.bottom_k(3, by="v")) == [1, 2]
    assert rows(source.top_k(1, by="v")) == [2]


@pytest.mark.parametrize("how", ["eager", "lazy", "spill"])
@pytest.mark.parametrize("values", [[None, 5, None, 7, None], [None, "a", None, "b", None]])
def test_the_first_and_last_of_a_pivot_skip_a_null(values, how):
    f = DataFrame({"i": [1, 1, 1, 1, 2], "on": ["x"] * 5, "v": values})
    source = {"eager": f, "lazy": f.lazy(), "spill": f.lazy().memory_budget(1)}[how]
    for agg, cell in (("first", values[1]), ("last", values[3])):
        out = source.pivot("i", "on", "v", agg)
        out = out if how == "eager" else out.collect()
        assert out.to_dict() == {"i": [1, 2], "x": [cell, None]}


def test_a_part_of_untyped_nulls_takes_the_type_of_the_others():
    pa = pytest.importorskip("pyarrow")

    def part(values):
        return DataFrame.from_arrow(pa.table({"a": values}))

    untyped = part(pa.nulls(2))
    for typed in (
        pa.array([None], pa.int64()),
        pa.array([None], pa.float64()),
        pa.array([None], pa.bool_()),
        pa.array([None], pa.timestamp("us")),
        pa.array([None], pa.list_(pa.int64())),
        pa.array([[1, 2]]),
        pa.array([3]),
    ):
        for out in (untyped.concat(part(typed)), part(typed).concat(untyped)):
            column = out.to_arrow().column("a")
            assert column.type == typed.type
            assert column.null_count == 2 + typed.null_count


@pytest.mark.parametrize("budget", [None, 1])
def test_a_plan_of_untyped_nulls_takes_the_type_of_the_others(budget):
    pa = pytest.importorskip("pyarrow")
    from dftracer.utils import concat

    def part(values):
        return DataFrame.from_arrow(pa.table({"b": range(len(values)), "a": values}))

    untyped = part(pa.nulls(2))
    steps = {
        "no step": lambda p: p,
        "rename": lambda p: p.rename({"a": "c"}).rename({"c": "a"}),
        "filter": lambda p: p.filter(col("b") >= 0).head(9),
        "with_column": lambda p: p.with_column("c", col("b") + 1).select("b", "a"),
    }
    for typed in (
        pa.array([None], pa.int64()),
        pa.array([None], pa.bool_()),
        pa.array([None], pa.timestamp("ms", "UTC")),
        pa.array([None], pa.decimal128(9, 2)),
        pa.array([None], pa.list_(pa.int64())),
        pa.array([[1, 2]]),
        pa.array([{"x": 1.5}]),
        pa.array(["t"]),
        pa.array([3]),
    ):
        other = part(typed)
        for order in ([untyped, other], [other, untyped], [untyped, untyped, other]):
            nulls = sum(f["a"].null_count for f in order)
            column = concat(order).collect().to_arrow().column("a")
            assert (column.type, column.null_count) == (typed.type, nulls)
            for name, step in steps.items():
                plan = concat([step(f.lazy()) for f in order])
                plan = plan if budget is None else plan.memory_budget(budget)
                got = plan.collect()
                assert got.to_arrow().column("a").type == typed.type, name
                assert got.to_arrow().column("a").null_count == nulls, name
                assert plan.schema == got.schema, name


def test_a_plan_whose_text_has_a_value_does_not_meet_a_number():
    text = DataFrame({"a": ["x", None]})
    numbers = DataFrame({"a": [1]})
    for left, right in ((text, numbers), (numbers, text)):
        with pytest.raises(ValueError, match="column 'a' type differs"):
            left.lazy().concat(right.lazy()).collect()
        filled = left.lazy().fill_null("z") if left is text else left.lazy()
        with pytest.raises(ValueError, match="column 'a' type differs"):
            filled.concat(right.lazy()).collect()
