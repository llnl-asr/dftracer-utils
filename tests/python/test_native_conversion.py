# SPDX-License-Identifier: MIT
"""The native one-pass conversions behind to_pandas, to_numpy and to_list:
values, nulls and dtypes equal what pandas holds, for every width, with nulls
at the byte edges of the validity bitmap, and repeated strings share objects."""

import datetime
import decimal

import numpy as np
import pandas as pd
import pytest

from dftracer.utils import DataFrame, DType, Series
from dftracer.utils.errors import DFTUtilsValueError

try:
    import polars as pl
except ImportError:
    pl = None

N = 1003  # not a multiple of 8, so the last validity byte is partial


def with_nulls(values, every=7):
    s = pd.Series(values)
    s = s.astype(
        {
            np.dtype("int8"): "Int8",
            np.dtype("int16"): "Int16",
            np.dtype("int32"): "Int32",
            np.dtype("int64"): "Int64",
            np.dtype("uint8"): "UInt8",
            np.dtype("uint16"): "UInt16",
            np.dtype("uint32"): "UInt32",
            np.dtype("uint64"): "UInt64",
            np.dtype("float32"): "Float32",
            np.dtype("float64"): "Float64",
        }[s.dtype]
    )
    s.iloc[::every] = pd.NA
    s.iloc[-1] = pd.NA  # the partial byte
    return s


@pytest.mark.parametrize(
    "dt",
    [
        "int8",
        "int16",
        "int32",
        "int64",
        "uint8",
        "uint16",
        "uint32",
        "uint64",
        "float32",
        "float64",
    ],
)
def test_numeric_with_nulls_nullable_and_default(dt):
    rng = np.random.default_rng(1)
    raw = rng.integers(0, 100, N).astype(dt) if "int" in dt else (rng.random(N) * 100).astype(dt)
    want = with_nulls(raw)
    s = Series.from_pandas(want)
    got = s.to_pandas(nullable=True)
    assert str(got.dtype) == str(want.dtype)
    assert got.equals(want)
    plain = s.to_pandas()
    expect = want.astype("float32" if dt == "float32" else "float64")
    assert plain.isna().equals(want.isna())
    assert np.allclose(plain.dropna().to_numpy("float64"), expect.dropna().to_numpy())
    assert s.to_list() == [
        None if v is pd.NA else v.item() if hasattr(v, "item") else v for v in want.tolist()
    ]


@pytest.mark.parametrize("dt", ["int64", "float64"])
def test_numeric_without_nulls_is_exact(dt):
    raw = np.arange(N).astype(dt)
    s = Series.from_pandas(pd.Series(raw))
    assert np.array_equal(s.to_numpy(), raw)
    assert s.to_pandas().equals(pd.Series(raw))
    assert s.to_list() == raw.tolist()


def test_bool_with_and_without_nulls():
    rng = np.random.default_rng(2)
    flags = pd.array(rng.random(N) < 0.5, dtype="boolean")
    flags[::5] = pd.NA
    flags[-1] = pd.NA
    s = Series.from_pandas(pd.Series(flags))
    got = s.to_pandas(nullable=True)
    assert str(got.dtype) == "boolean" and got.equals(pd.Series(flags))
    assert s.to_list() == [None if v is pd.NA else bool(v) for v in flags]
    solid = Series.from_pandas(pd.Series(rng.random(N) < 0.5))
    assert solid.to_numpy().dtype == np.bool_


def test_strings_with_nulls_unicode_and_sharing():
    names = ["app#host#1#1", "", "café", "日本語", "a" * 40]
    values = [names[i % len(names)] for i in range(N)]
    s = pd.Series(pd.array(values, dtype="string"))
    s.iloc[::9] = pd.NA
    s.iloc[-1] = pd.NA
    col = Series.from_pandas(s)
    got = col.to_pandas(nullable=True)
    assert got.equals(s)
    obj = col.to_numpy()
    assert obj.dtype == object
    assert [None if v is pd.NA else v for v in s.tolist()] == [
        None if v is None else v for v in obj.tolist()
    ]
    lst = col.to_list()
    assert lst == [None if v is pd.NA else v for v in s.tolist()]
    # repeated text is one object, not one per row
    firsts = [v for v in lst if v == "app#host#1#1"]
    assert len({id(v) for v in firsts}) == 1


def test_dictionary_encoded_strings_materialize():
    s = pd.Series(["x", "y", "x", None, "z", "y"] * 50)
    col = DataFrame.from_pandas(pd.DataFrame({"s": s}))["s"].dictionary_encode()
    assert col.to_list() == [None if pd.isna(v) else v for v in s.tolist()]
    got = col.to_pandas(nullable=True)
    assert isinstance(got.dtype, pd.CategoricalDtype)
    assert got.astype("string").equals(pd.Series(pd.array(s.tolist(), dtype="string")))


def test_frame_round_trips_every_column_kind():
    rng = np.random.default_rng(3)
    df = pd.DataFrame(
        {
            "i": with_nulls(rng.integers(0, 50, N).astype("int64")),
            "f": with_nulls((rng.random(N) * 9).astype("float64")),
            "b": pd.array(rng.random(N) < 0.3, dtype="boolean"),
            "s": pd.array([f"n{i % 17}" for i in range(N)], dtype="string"),
        }
    )
    df.loc[::11, "b"] = pd.NA
    df.loc[::13, "s"] = pd.NA
    back = DataFrame.from_pandas(df).to_pandas(nullable=True)
    for c in df.columns:
        assert str(back[c].dtype) == str(df[c].dtype), c
        assert back[c].equals(df[c]), c


def test_str_into_checks_its_destination():
    col = DataFrame.from_dict({"s": ["a", "b", "c"]})["s"]
    with pytest.raises(ValueError):
        col._str_into(np.empty(2, dtype=object), None)  # wrong length
    with pytest.raises(ValueError):
        col._str_into(np.empty(3, dtype=np.int64), None)  # not an object array
    with pytest.raises(DFTUtilsValueError):
        DataFrame.from_dict({"x": [1, 2]})["x"]._str_into(np.empty(2, dtype=object), None)


@pytest.mark.parametrize(
    "dtype",
    ["int8", "uint16", "uint32", "uint64", "float16", "float32", "bool", ">i4"]
    + ["datetime64[s]", "datetime64[ns]", "timedelta64[ms]"],
)
@pytest.mark.parametrize("size", [0, 3])
def test_a_series_of_a_numpy_array_keeps_its_type_and_owns_its_values(dtype, size):
    array = np.array([1, 0, 1][:size]).astype(dtype)
    want = array.astype(array.dtype.newbyteorder("=")).tolist()
    s = Series(array, name="n")
    array[:] = 0
    got = s.to_numpy()
    assert got.dtype == array.dtype.newbyteorder("=")
    assert got.tolist() == want
    assert s.name == "n"


def test_a_series_of_a_strided_or_masked_array_and_a_dtype():
    assert Series(np.arange(6, dtype="int16")[::2]).to_list() == [0, 2, 4]
    masked = np.ma.array([1, 2], mask=[False, True], dtype="uint8")
    assert Series(masked).to_list() == [1, None]
    assert Series(masked).dtype == Series(np.array([1], dtype="uint8")).dtype
    assert Series(np.array([1, 2], dtype="uint8"), dtype="float64").to_list() == [1.0, 2.0]
    assert Series(np.array([[1, 2], [3, 4]])).to_list() == [[1, 2], [3, 4]]


FOREIGN = {
    "series": lambda: pd.Series(np.array([1, 2], dtype="uint32"), index=[5, 6], name="n"),
    "nullable": lambda: pd.Series([1, None], dtype="Int16"),
    "nan": lambda: pd.Series([1.5, None], dtype="float32"),
    "text": lambda: pd.Series(["a", None], dtype=object),
    "categorical": lambda: pd.Series(["b", "a"], dtype="category"),
    "zoned": lambda: pd.Series(pd.to_datetime(["2020", "2021"]).tz_localize("UTC")),
    "empty": lambda: pd.Series([], dtype="float32"),
    "lists": lambda: pd.Series([[1], [2, 3]]),
    "sparse": lambda: pd.Series(pd.arrays.SparseArray([0, 2, 0], dtype="int16")),
    "sparse_array": lambda: pd.arrays.SparseArray([1.5, None]),
    "levels": lambda: pd.Series([1, 2], index=pd.MultiIndex.from_tuples([(1, "a"), (2, "b")])),
    "index": lambda: pd.Index(np.array([1, 2], dtype="uint8")),
    "range": lambda: pd.RangeIndex(2),
    "times": lambda: pd.DatetimeIndex(["2020", None]),
    "array": lambda: pd.array([1, None], dtype="Int16"),
}
if pl:
    FOREIGN["polars"] = lambda: pl.Series("p", [1, None], dtype=pl.Int8)
    FOREIGN["polars_lists"] = lambda: pl.Series([[1], [2, 3]])
#: What makes a polars column, if there is a polars.
POLARS = [pl.Series] if pl else []


@pytest.mark.parametrize("name", FOREIGN)
def test_a_series_of_a_pandas_or_polars_column_is_the_one_of_the_frame(name):
    got, want = Series(FOREIGN[name]()), DataFrame({"a": FOREIGN[name]()})["a"]
    assert got.to_list() == want.to_list()
    assert (got.dtype, got.time_unit, got.timezone) == (want.dtype, want.time_unit, want.timezone)
    assert got.index_names() == want.index_names()
    if want.index_names():
        assert got.to_pandas().index.equals(want.to_pandas().index)


@pytest.mark.parametrize(
    ("value", "own"),
    [
        (pd.Series([1], name="n"), "n"),
        (pd.Series([1]), None),
        (pd.Series([1], name=3), None),
        (pd.Index([1], name="i"), "i"),
        (pd.array([1]), None),
        *((make("p", [1]), "p") for make in POLARS),
        *((make([1]), None) for make in POLARS),
    ],
)
def test_a_series_of_a_named_column_has_its_name_unless_one_is_given(value, own):
    assert Series(value).name == own
    assert Series(value, dtype="int8").name == own
    assert Series(value, name="w").name == "w"


def test_a_later_write_to_the_pandas_series_does_not_change_the_series():
    source = pd.Series([1.5, 2.5])
    array = pd.array([1.5, 2.5], dtype="Float64")
    ours = Series(source), Series(array)
    source.iloc[0] = array[0] = 99.0
    assert [s.to_list() for s in ours] == [[1.5, 2.5], [1.5, 2.5]]


@pytest.mark.parametrize("dtype", ["float32", "string", "int64", "bool", "uint8"])
@pytest.mark.parametrize(
    "name", sorted({"series", "nullable", "index", "array", "polars", "levels"} & {*FOREIGN})
)
def test_a_series_of_a_pandas_or_polars_column_takes_a_dtype(name, dtype):
    value = FOREIGN[name]()
    got = Series(value, dtype=dtype)
    want = Series.from_list(Series(value).to_list(), dtype)
    assert (got.to_list(), got.dtype) == (want.to_list(), want.dtype)
    assert got.index_names() == Series(value).index_names()


@pytest.mark.parametrize("make", [pd.Series, pd.Index, pd.array, *POLARS])
@pytest.mark.parametrize(("values", "dtype"), [([300, 1], "int8"), ([1.5, 2.0], "int64")])
def test_a_value_that_an_integer_dtype_cannot_hold_is_an_error(make, values, dtype):
    with pytest.raises(OverflowError, match="does not fit"):
        Series(make(values), dtype=dtype)


def test_a_dtype_keeps_the_nanoseconds_of_a_pandas_series():
    pa = pytest.importorskip("pyarrow")
    times = pd.Series(np.array([1, 2], dtype="datetime64[ns]"), name="t")
    for dtype in ("timestamp", pa.timestamp("ns")):
        s = Series(times, dtype=dtype)
        assert (s.to_numpy().tolist(), s.name) == ([1, 2], "t")
    with pytest.raises(ValueError, match="finer than the unit"):
        Series(times, dtype=pa.timestamp("ms"))


def test_a_dtype_converts_a_pandas_series_value_by_value():
    pa = pytest.importorskip("pyarrow")
    day = pd.Series([datetime.date(2020, 1, 2)])
    assert Series(day, dtype=pa.timestamp("ms")).to_list() == [datetime.datetime(2020, 1, 2)]
    price = pd.Series([decimal.Decimal("1.50")])
    assert Series(price, dtype="decimal128").to_list() == price.tolist()
    assert Series(pd.Series([True, False]), dtype="string").to_list() == ["true", "false"]
    empty = Series(pd.Series([], dtype="int64"), dtype=pa.duration("s"))
    assert (len(empty), empty.dtype, empty.time_unit) == (0, DType.DURATION, 0)


def test_an_index_looks_up_a_pandas_series_by_label_as_pandas():
    source = pd.Series([1, 2], index=[5, 6])
    assert Series(source, index=[6, 5]).to_list() == pd.Series(source, index=[6, 5]).tolist()
    assert Series(source, index=[6, 7]).to_list() == [2, None]
    # A polars Series and an array have no labels, so they take these by position.
    for make in (*POLARS, pd.array, pd.Index):
        s = Series(make([1, 2]), index=[6, 5])
        assert (s.to_list(), s.index.to_list()) == ([1, 2], [6, 5])


@pytest.mark.parametrize("dtype", ["S1", "U1", "bool", "datetime64[ns]", "float16", object])
def test_a_series_of_an_empty_array_has_the_type_of_the_frame(dtype):
    array = np.array([], dtype=dtype)
    assert Series(array).dtype == DataFrame({"a": array})["a"].dtype
