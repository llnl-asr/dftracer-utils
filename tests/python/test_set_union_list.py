# SPDX-License-Identifier: MIT
"""set_union(typed=True) returns a list of the values in their own type; the
default stays the separator-joined text."""

import numpy as np
import pandas as pd

from dftracer.utils import DataFrame, col

SEP = "\x1e"


def frame(**cols):
    return DataFrame.from_pandas(pd.DataFrame(cols))


def agg(df, c, typed):
    return df.group_by("k").agg(u=col(c).set_union(typed=typed)).sort("k").to_pandas()


def test_integers_ordered_by_value():
    df = frame(k=[1, 1, 1, 2], n=[10, 9, 10, 5])
    out = agg(df, "n", True)
    assert [list(x) for x in out["u"]] == [[9, 10], [5]]


def test_default_text_is_unchanged():
    df = frame(k=[1, 1, 1], n=[10, 9, 10])
    assert list(agg(df, "n", False)["u"]) == ["10" + SEP + "9"]
    assert list(df.group_by("k").agg(u=col("n").set_union()).to_pandas()["u"]) == ["10" + SEP + "9"]


def test_string_with_separator_is_kept():
    df = frame(k=[1, 1, 1], s=["b" + SEP + "c", "a", "a"])
    assert [list(x) for x in agg(df, "s", True)["u"]] == [["a", "b" + SEP + "c"]]


def test_floats_bools_and_unsigned():
    df = frame(
        k=[1, 1, 1],
        f=[0.1, 1e300, 0.1],
        b=[True, False, True],
        u=np.array([2**64 - 1, 3, 3], dtype="uint64"),
    )
    out = (
        df.group_by("k")
        .agg(
            f=col("f").set_union(typed=True),
            b=col("b").set_union(typed=True),
            u=col("u").set_union(typed=True),
        )
        .to_pandas()
    )
    assert list(out["f"][0]) == [0.1, 1e300]
    assert list(out["b"][0]) == [False, True]
    assert list(out["u"][0]) == [3, 2**64 - 1]


def test_nulls_only_group_is_an_empty_list():
    df = frame(k=[1, 2], n=pd.array([5, None], dtype="Int64"))
    out = agg(df, "n", True)
    assert [list(x) for x in out["u"]] == [[5], []]


def test_lazy_schema_and_collect_agree():
    df = frame(k=[1, 1, 2], n=[10, 9, 7])
    lazy = df.lazy().group_by("k").agg(u=col("n").set_union(typed=True))
    assert lazy.schema["u"].name == "LIST"
    assert lazy.schema["k"].name == "INT64"
    out = lazy.collect().to_pandas().sort_values("k")
    assert [list(x) for x in out["u"]] == [[9, 10], [7]]
    assert df.lazy().group_by("k").agg(u=col("n").set_union()).schema["u"].name == "STRING"


def arrow_frame(v):
    import pyarrow as pa

    return DataFrame.from_arrow(pa.table({"k": [1, 1, 1, 2], "v": v}))


def typed_items(df):
    out = df.group_by("k").agg(u=col("v").set_union(typed=True)).sort("k")
    lazy = df.lazy().group_by("k").agg(u=col("v").set_union(typed=True))
    got = out.to_arrow()
    assert lazy.collect().sort("k").to_arrow().equals(got)
    return got.column("u")


def test_float16_and_large_string_items_widen_as_float32_and_string_do():
    import pyarrow as pa

    f16 = pa.array(
        [[np.float16(1.5)], [np.float16(-2)], [np.float16(1.5), None], None], pa.list_(pa.float16())
    )
    u = typed_items(arrow_frame(f16))
    assert u.type == pa.list_(pa.float64())
    assert u.to_pylist() == [[-2.0, 1.5], []]
    big = pa.array([["b"], ["a", "b"], [None], ["c"]], pa.list_(pa.large_string()))
    u = typed_items(arrow_frame(big))
    assert u.type == pa.list_(pa.string())
    assert u.to_pylist() == [["a", "b"], ["c"]]
    plain = pa.array([np.float16(3), np.float16(3), None, np.float16(1)], pa.float16())
    assert typed_items(arrow_frame(plain)).to_pylist() == [[3.0], [1.0]]


def test_date_timestamp_and_decimal_items_keep_their_type():
    import datetime
    import decimal

    import pyarrow as pa

    d = datetime.date
    dates = pa.array(
        [[d(2024, 1, 2)], [d(2024, 1, 1), d(2024, 1, 2)], None, [d(1969, 12, 31)]],
        pa.list_(pa.date32()),
    )
    u = typed_items(arrow_frame(dates))
    assert u.type == pa.list_(pa.date32())
    assert u.to_pylist() == [[d(2024, 1, 1), d(2024, 1, 2)], [d(1969, 12, 31)]]
    ts_type = pa.timestamp("ns", tz="UTC")
    ts = pa.array([[5, 3], [3], [None], [-1]], pa.list_(ts_type))
    u = typed_items(arrow_frame(ts))
    assert u.type == pa.list_(ts_type)
    assert u.cast(pa.list_(pa.int64())).to_pylist() == [[3, 5], [-1]]
    dec = decimal.Decimal
    decs = pa.array(
        [[dec("1.50")], [dec("-2.25"), dec("1.50")], [], [dec("0.01")]],
        pa.list_(pa.decimal128(10, 2)),
    )
    u = typed_items(arrow_frame(decs))
    assert u.type == pa.list_(pa.decimal128(10, 2))
    assert u.to_pylist() == [[dec("-2.25"), dec("1.50")], [dec("0.01")]]
    plain = pa.array([d(2024, 1, 2), None, d(2024, 1, 2), d(2000, 1, 1)], pa.date32())
    assert typed_items(arrow_frame(plain)).to_pylist() == [[d(2024, 1, 2)], [d(2000, 1, 1)]]


def test_wide_decimals_and_dictionary_items():
    import decimal

    import pyarrow as pa

    dec = decimal.Decimal
    big = pa.array(
        [[dec(10**25)], [dec(-(10**25)), dec(3)], None, [dec(1)]], pa.list_(pa.decimal128(38, 0))
    )
    assert typed_items(arrow_frame(big)).to_pylist() == [
        [dec(-(10**25)), dec(3), dec(10**25)],
        [dec(1)],
    ]
    items = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 0, 1], pa.int32()),
        pa.array([dec("1.50"), dec("-2.25")], pa.decimal128(10, 2)),
    )
    lists = pa.ListArray.from_arrays(pa.array([0, 1, 2, 3, 4], pa.int32()), items)
    assert typed_items(arrow_frame(lists)).to_pylist() == [
        [dec("-2.25"), dec("1.50")],
        [dec("-2.25")],
    ]
    untyped = arrow_frame(
        pa.array([dec("1.50"), dec("-2.25"), None, dec("0.01")], pa.decimal128(10, 2))
    )
    text = untyped.group_by("k").agg(u=col("v").set_union()).sort("k").to_pandas()["u"]
    assert sorted(text[0].split(SEP)) == ["-2.25", "1.50"]
    assert list(text[1:]) == ["0.01"]


def test_untyped_text_of_float16_and_large_string():
    import pyarrow as pa

    def text(v):
        return list(
            arrow_frame(v).group_by("k").agg(u=col("v").set_union()).sort("k").to_pandas()["u"]
        )

    got = text(pa.array([np.float16(1.5), np.float16(1.5), None, np.float16(-2)], pa.float16()))
    assert got == ["1.5", "-2"]
    got = text(pa.array(["b", "a", None, "c"], pa.large_string()))
    assert sorted(got[0].split(SEP)) == ["a", "b"] and got[1] == "c"
