# SPDX-License-Identifier: MIT
"""NumPy, pandas, polars and Arrow arrays as row keys and as the values of a
membership test."""

import datetime
import decimal
import importlib

import numpy as np
import pytest

from dftracer.utils import DataFrame, Series, col

_MODULES = {
    "numpy": "numpy",
    "objects": "numpy",
    "pandas": "pandas",
    "pandas_array": "pandas",
    "pandas_index": "pandas",
    "polars": "polars",
    "arrow": "pyarrow",
}


def _array(kind, values, dtype):
    module = pytest.importorskip(_MODULES[kind])
    array = np.array(values, dtype=dtype)
    return {
        "numpy": lambda: array,
        "objects": lambda: array.astype(object),
        "pandas": lambda: module.Series(array),
        "pandas_array": lambda: module.array(array),
        "pandas_index": lambda: module.Index(array),
        "polars": lambda: module.Series(array),
        "arrow": lambda: module.array(array),
    }[kind]()


_KINDS = pytest.mark.parametrize("kind", sorted(_MODULES))
# Each reader gives the values of "a" in the rows its key names.
_EAGER = {
    "df[]": lambda f, k: f[k]["a"],
    "filter": lambda f, k: f.filter(k)["a"],
    "loc": lambda f, k: f.loc[k]["a"],
    "iloc": lambda f, k: f.iloc[k]["a"],
    "s[]": lambda f, k: f["a"][k],
    "s.loc": lambda f, k: f["a"].loc[k],
    "s.iloc": lambda f, k: f["a"].iloc[k],
}
_LAZY = {
    "lazy loc": lambda f, k: f.lazy().loc[k].collect()["a"],
    "lazy iloc": lambda f, k: f.lazy().iloc[k].collect()["a"],
}
_READERS = {**_EAGER, **_LAZY}


def _frame():
    return DataFrame({"a": [10, 20, 30], "s": ["x", "y", "z"]})


def _error(read, *args):
    with pytest.raises((ValueError, IndexError, KeyError, TypeError)) as caught:
        read(*args)
    return str(caught.value)


@_KINDS
@pytest.mark.parametrize("reader", sorted(_READERS))
def test_an_array_of_bools_is_a_mask(kind, reader):
    for keep, want in (([True, False, True], [10, 30]), ([False] * 3, []), ([True] * 3, None)):
        got = _READERS[reader](_frame(), _array(kind, keep, bool)).to_list()
        assert got == ([10, 20, 30] if want is None else want)


@pytest.mark.parametrize("reader", sorted(_READERS))
def test_a_mask_drops_the_row_of_a_missing_value(reader):
    masks = [np.ma.array([True, False, True], mask=[False, False, True])]
    for name in ("pandas", "pyarrow", "polars"):
        try:
            module = importlib.import_module(name)
        except ImportError:
            continue
        make = module.Series if name == "polars" else module.array
        masks.append(make([True, False, None]))
        if name == "pandas":
            masks.append(module.Series([True, False, None], dtype="boolean"))
    for mask in masks:
        assert _READERS[reader](_frame(), mask).to_list() == [10], type(mask)


@pytest.mark.parametrize("n", [0, 2, 4])
@pytest.mark.parametrize("reader", sorted(_READERS))
def test_a_mask_of_another_length_is_an_error(reader, n):
    for mask in (np.ones(n, dtype=bool), Series(np.ones(n, dtype=bool))):
        text = _error(_READERS[reader], _frame(), mask)
        assert f"wrong length: {n} instead of 3" in text


def test_a_write_with_a_mask_of_another_length_is_an_error():
    for n in (0, 2, 4):
        mask = np.ones(n, dtype=bool)
        for write in (
            lambda f, k: f.loc.__setitem__((k, "a"), 1),
            lambda f, k: f.iloc.__setitem__((k, 0), 1),
            lambda f, k: f.__setitem__(k, 1),
        ):
            frame = DataFrame({"a": [10, 20, 30]})
            assert f"mask has {n} rows" in _error(write, frame, mask)
            assert frame["a"].to_list() == [10, 20, 30]


@_KINDS
def test_an_array_of_bools_names_the_rows_of_a_write(kind):
    keep = _array(kind, [True, False, True], bool)
    frames = [DataFrame({"a": [10, 20, 30]}) for _ in range(3)]
    frames[0][keep] = 1
    frames[1].loc[keep, "a"] = 1
    frames[2].iloc[keep, 0] = 1
    for frame in frames:
        assert frame["a"].to_list() == [1, 20, 1]


@_KINDS
@pytest.mark.parametrize("dtype", ["i1", "u1", "i4", "i8", "u8"])
def test_an_array_of_positions_picks_rows(kind, dtype):
    at = _array(kind, [2, 0], dtype)
    for reader in ("iloc", "s.iloc", "lazy iloc"):
        assert _READERS[reader](_frame(), at).to_list() == [30, 10]
    if dtype[0] == "i":
        last = _array(kind, [-1, 0], dtype)
        for reader in ("iloc", "s.iloc"):
            assert _READERS[reader](_frame(), last).to_list() == [30, 10]


@_KINDS
def test_an_array_of_labels_picks_rows(kind):
    frame = DataFrame({"a": [10, 20, 30], "k": [7, 8, 9]}).set_index("k")
    labels = _array(kind, [9, 7], "i8")
    for reader in ("loc", "s[]", "s.loc"):
        assert _READERS[reader](frame, labels).to_list() == [30, 10]
    assert _LAZY["lazy loc"](frame, labels).to_list() == [10, 30]
    named = _frame().set_index("s")
    texts = _array(kind, ["z", "x"], object)
    for reader in ("loc", "s[]", "s.loc"):
        assert _READERS[reader](named, texts).to_list() == [30, 10]
    assert _LAZY["lazy loc"](named, texts).to_list() == [10, 30]
    assert "q" in _error(lambda: named.loc[_array(kind, ["q"], object)])


@pytest.mark.parametrize("dtype", ["i8", "f8", "U1"])
def test_an_empty_array_picks_no_row(dtype):
    nothing = np.array([], dtype=dtype)
    for reader in ("loc", "s.loc", "s[]", "lazy loc"):
        assert _READERS[reader](_frame(), nothing).to_list() == []
    if dtype == "i8":
        for reader in ("iloc", "s.iloc", "lazy iloc"):
            assert _READERS[reader](_frame(), nothing).to_list() == []


def test_an_array_of_names_picks_columns():
    for names in (np.array(["s", "a"]), np.array(["s", "a"], dtype=object)):
        assert _frame()[names].columns == ["s", "a"]


def test_a_numpy_number_is_one_position_or_label():
    frame = _frame()
    for one in (np.int64(1), np.uint8(1)):
        assert frame.iloc[one] == frame.iloc[1]
        assert frame["a"].iloc[one] == frame["a"].loc[one] == 20
        assert frame.lazy().iloc[one].collect()["a"].to_list() == [20]
        assert frame.lazy().loc[one].collect()["a"].to_list() == [20]
        assert frame.lazy().loc[[one]].collect()["a"].to_list() == [20]
        assert frame.iloc[[one]]["a"].to_list() == [20]
    with pytest.raises(IndexError):
        frame["a"].iloc[np.int64(3)]


@pytest.mark.parametrize("bad", [np.array([0.0, 1.0]), np.array(["x"]), np.zeros((1, 2), "i8")])
def test_a_position_is_a_whole_number(bad):
    for reader in ("iloc", "s.iloc", "lazy iloc"):
        with pytest.raises(TypeError, match="iloc"):
            _READERS[reader](_frame(), bad)


def test_a_filter_takes_only_bools():
    for bad in (np.array([1, 0, 1]), np.array(["x", "y", "z"]), np.zeros((3, 1), bool), [1], 5):
        with pytest.raises(TypeError, match="mask"):
            _frame().filter(bad)


@_KINDS
@pytest.mark.parametrize("dtype", ["i1", "u1", "i8", "u8", "f4", "f8"])
def test_membership_of_an_array_is_that_of_its_list(kind, dtype):
    array = _array(kind, [1, 3], dtype)
    column = Series([1, 2, 3, None])
    assert column.is_in(array).to_list() == [True, False, True, False]
    assert Series([1.0, 0.1]).is_in(array).to_list() == [True, False]
    frame = DataFrame({"a": [1, 2, 3]})
    for keep, want in ((col("a").is_in(array), [1, 3]), (col("a").not_in(array), [2])):
        assert frame.filter(keep)["a"].to_list() == want
        assert frame.lazy().filter(keep).collect()["a"].to_list() == want


def test_membership_of_an_array_of_text_times_or_nothing():
    texts = Series(["a", "b", None])
    assert texts.is_in(np.array(["b", "c"])).to_list() == [False, True, False]
    for dtype in ("U1", "f8", "i8", "M8[us]"):
        nothing = np.array([], dtype=dtype)
        assert texts.is_in(nothing).to_list() == [False, False, False]
    assert texts.is_in(np.array([1, 2])).to_list() == [False, False, False]
    for unit in ("M8[us]", "M8[ns]", "m8[us]"):
        times = np.array([1, 2], dtype=unit)
        assert Series(times).is_in(times[1:]).to_list() == [False, True]
        frame = DataFrame({"t": times, "a": [1, 2]})
        assert frame.filter(col("t").is_in(times[1:]))["a"].to_list() == [2]


@pytest.mark.parametrize("dtype", ["M8[ns]", "m8[ns]", "M8[us]", "i8", "u8"])
def test_a_value_past_two_to_the_53_finds_only_itself(dtype):
    values = (np.arange(4) + 1_700_000_000_000_000_000).astype(dtype)
    frame = DataFrame({"t": values, "a": [0, 1, 2, 3]})
    indexed = frame.set_index("t")
    one = values[1:2]
    for key in (one, Series(one)):
        assert frame["t"].is_in(key).to_list() == [False, True, False, False]
        assert frame.filter(col("t").is_in(key))["a"].to_list() == [1]
        assert indexed.loc[key]["a"].to_list() == [1]
        assert indexed.lazy().loc[key].collect()["a"].to_list() == [1]


@pytest.mark.parametrize("make", [list, "numpy", "pandas"])
def test_a_large_integer_label_beside_a_float_is_not_rounded(make):
    big = 2**53
    frame = DataFrame({"k": [big, big + 1, 0], "a": [1, 2, 3]}).set_index("k")
    key = [big + 1, 0.0]
    if make == "numpy":
        key = np.array(key, dtype=object)
    elif make == "pandas":
        key = pytest.importorskip("pandas").Series(key, dtype=object)
    for keys in (key, [np.int64(big + 1), 0.0], np.array([np.int64(big + 1), 0.0], dtype=object)):
        assert frame.loc[keys]["a"].to_list() == [2, 3]
        assert frame.lazy().loc[keys].collect()["a"].to_list() == [2, 3]
    frame.loc[key, "a"] = 9
    assert frame["a"].to_list() == [1, 9, 9]


def test_an_array_of_tuples_names_rows_of_a_multi_index():
    pd = pytest.importorskip("pandas")
    frame = DataFrame({"x": [1, 1, 2], "y": [2, 3, 2], "a": [1, 2, 3]}).set_index(["x", "y"])
    tuples = np.empty(2, dtype=object)
    tuples[:] = [(2, 2), (1, 3)]
    for key in (tuples, pd.Series(tuples), pd.MultiIndex.from_tuples(list(tuples))):
        assert frame.loc[key]["a"].to_list() == [3, 2]
        assert frame.lazy().loc[key].collect()["a"].to_list() == [2, 3]


def test_an_array_finds_the_labels_its_list_finds():
    pa = pytest.importorskip("pyarrow")
    day, tenth = datetime.date(2024, 1, 1), decimal.Decimal("1.5")
    times = DataFrame({"k": np.array(["2024-01-01"], "M8[us]"), "a": [1]}).set_index("k")
    numbers = DataFrame({"k": pa.array([tenth], type=pa.decimal128(10, 2)), "a": [1]})
    for frame, label, kind in (
        (times, day, pa.date32()),
        (numbers.set_index("k"), tenth, pa.decimal128(10, 1)),
    ):
        assert frame.loc[[label]]["a"].to_list() == [1]
        assert frame.loc[pa.array([label], type=kind)]["a"].to_list() == [1]
    whole = DataFrame({"k": pa.array([decimal.Decimal(1)], type=pa.decimal128(10, 2)), "a": [1]})
    for key in ([1], np.array([1]), pa.array([1]), Series([1])):
        assert whole.set_index("k").loc[key]["a"].to_list() == [1]


def test_a_key_keeps_its_nanoseconds():
    pa = pytest.importorskip("pyarrow")
    for make in (pa.time64, pa.timestamp, pa.duration):
        frame = DataFrame({"k": pa.array([0, 1, 1000], make("ns")), "a": [1, 2, 3]}).set_index("k")
        assert frame.loc[pa.array([1], make("ns"))]["a"].to_list() == [2]
        coarse = DataFrame({"k": pa.array([0, 1], make("us")), "a": [1, 2]}).set_index("k")
        assert coarse.loc[pa.array([1000], make("ns"))]["a"].to_list() == [2]
        assert frame.loc[pa.array([1], make("us"))]["a"].to_list() == [3]
        for bad in ([1], [1001]):
            with pytest.raises(KeyError):
                coarse.loc[pa.array(bad, make("ns"))]
    days = DataFrame({"k": [datetime.date(1970, 1, 1)], "a": [1]}).set_index("k")
    with pytest.raises(KeyError):
        days.loc[pa.array([1], pa.timestamp("ns"))]
    times = DataFrame({"k": np.array([1, 1000], "M8[us]"), "a": [1, 2]}).set_index("k")
    assert times.loc[np.array(1000, "M8[ns]")]["a"] == 1


def test_a_decimal_or_a_time_finds_its_value_in_another_form():
    pa = pytest.importorskip("pyarrow")
    wide = pa.array([decimal.Decimal("1.50")], type=pa.decimal256(40, 2))
    frame = DataFrame({"k": wide, "a": [1]}).set_index("k")
    assert frame.loc[Series.from_arrow(wide)]["a"].to_list() == [1]
    other = pa.array([decimal.Decimal("15.0")], type=pa.decimal256(40, 1))
    with pytest.raises(KeyError):
        frame.loc[Series.from_arrow(other), "a"] = 7
    kinds = (pa.decimal128(10, 2), pa.time32("s"), pa.time64("us"))
    decimals, seconds, micros = (
        DataFrame({"k": values.cast(kind), "a": [1, 2]}).set_index("k")
        for values, kind in zip(
            (
                pa.array([decimal.Decimal("0.15"), decimal.Decimal("1.50")]),
                pa.array([1, 2], pa.int32()),
                pa.array([1, 1_000_000]),
            ),
            kinds,
        )
    )
    tenths = pa.array([decimal.Decimal("1.5")], pa.decimal128(10, 1))
    for frame, key, want in (
        (decimals, tenths, 2),
        (seconds, pa.array([2 * 10**9], pa.time64("ns")), 2),
        (seconds, pa.array([2 * 10**6], pa.time64("us")), 2),
        (micros, pa.array([1], pa.time32("s")), 2),
    ):
        for rows in (key, Series.from_arrow(key)):
            assert frame.loc[rows]["a"].to_list() == [want]
    for frame, key in (
        (decimals, pa.array([15])),
        (decimals, pa.array([decimal.Decimal("1.501")])),
        (seconds, pa.array([1], pa.time64("ns"))),
        (seconds, pa.array([10**9 + 1], pa.time64("ns"))),
        (seconds, pa.array([1], pa.time64("us"))),
        (micros, pa.array([1], pa.time32("ms"))),
    ):
        for rows in (key, Series.from_arrow(key)):
            with pytest.raises(KeyError):
                frame.loc[rows]


@_KINDS
def test_a_plan_takes_no_position_from_the_end(kind):
    for key in (
        [0, -1],
        _array(kind, [0, -1], "i8"),
        Series([0, -1]),
        _array(kind, [-(2**63)], "i8"),
    ):
        with pytest.raises(IndexError, match="non-negative"):
            _frame().lazy().iloc[key]
        with pytest.raises(IndexError, match="non-negative"):
            _frame().lazy().iloc[key, 0] = 7


def test_a_plain_key_finds_what_its_list_finds_in_an_index_of_another_type():
    pa = pytest.importorskip("pyarrow")
    fixed = DataFrame({"k": pa.array([b"ab", b"cd"], pa.binary(2)), "a": [1, 2]}).set_index("k")
    for key in ([b"cd"], pa.array([b"cd"]), Series([b"cd"])):
        assert fixed.loc[key]["a"].to_list() == [2]
    for kind in (pa.date32(), pa.time64("us"), pa.timestamp("us"), pa.duration("us")):
        frame = DataFrame({"k": pa.array([None, 10], kind), "a": [1, 2]}).set_index("k")
        for given in (None, 10):
            key = pa.array([given], pa.int64())
            for rows in ([given], key, Series.from_arrow(key)):
                with pytest.raises(KeyError):
                    frame.loc[rows]
                with pytest.raises(KeyError):
                    frame.loc[rows, "a"] = 7


@_KINDS
@pytest.mark.parametrize("dtype", ["M8[us]", "m8[us]", "M8[s]"])
def test_a_whole_number_is_no_time(kind, dtype):
    frame = DataFrame({"k": np.array([10, 20], dtype), "a": [1, 2]}).set_index("k")
    for ticks in (10, 10_000_000):
        for key in (_array(kind, [ticks], "i8"), Series([ticks]), [ticks], ticks):
            with pytest.raises(KeyError):
                frame.loc[key]


@_KINDS
def test_a_write_to_a_missing_label_of_an_array_is_a_key_error(kind):
    frame = _frame()
    with pytest.raises(KeyError, match="99"):
        frame.loc[_array(kind, [0, 99], "i8"), "a"] = 1
    assert frame["a"].to_list() == [10, 20, 30]
    levels = DataFrame({"x": [1], "y": [2], "a": [10]}).set_index(["x", "y"])
    with pytest.raises(KeyError):
        levels.loc[(1, _array(kind, [99], "i8")), "a"] = 1


def test_the_index_of_a_pandas_key_does_not_count():
    pd = pytest.importorskip("pandas")
    for reader, values, want in (
        ("df[]", [True, False, False], [10]),
        ("loc", [True, False, False], [10]),
        ("loc", [2, 0, 1], [30, 10, 20]),
        ("iloc", [2, 0, 1], [30, 10, 20]),
    ):
        key = pd.Series(values, index=[2, 1, 0])
        assert _READERS[reader](_frame(), key).to_list() == want


def test_an_array_of_more_dimensions_is_no_key():
    frame = _frame()
    for shape in ((0, 2), (3, 1), (3, 3)):
        for dtype in (bool, "i8"):
            key = np.zeros(shape, dtype=dtype)
            lazy, column = frame.lazy(), frame["a"]
            readers = (frame, frame.loc, frame.iloc, column.loc, column.iloc, lazy.loc, lazy.iloc)
            for rows in readers:
                with pytest.raises((TypeError, ValueError)):
                    rows[key]
    assert frame.loc[np.array(1)]["a"] == 20


def test_an_integer_too_large_for_a_column_is_a_missing_label():
    with pytest.raises(KeyError):
        _frame().loc[np.array([2**100], dtype=object)]


def test_a_numpy_number_is_a_part_of_a_tuple_label():
    frame = DataFrame({"x": [1, 1], "y": ["p", "q"], "a": [1, 2]}).set_index(["x", "y"])
    assert frame.loc[(np.int64(1), "q")]["a"] == 2
    assert frame.lazy().loc[(np.int64(1), "q")].collect()["a"].to_list() == [2]


@pytest.mark.skipif(np.lib.NumpyVersion(np.__version__) < "2.0.0", reason="NumPy 2 type")
def test_an_array_of_numpy_strings_names_rows_and_columns():
    text = np.dtypes.StringDType()
    frame = DataFrame({"k": ["x", "y"], "a": [1, 2]}).set_index("k")
    assert frame.loc[np.array(["y"], dtype=text)]["a"].to_list() == [2]
    assert frame[np.array(["a"], dtype=text)]["a"].to_list() == [1, 2]
    assert frame["a"].loc[np.array(["y", "x"], dtype=text)].to_list() == [2, 1]
    members = np.array(["y"], dtype=text)
    assert Series(["x", "y"]).is_in(members).to_list() == [False, True]
    assert frame.filter(col("a").is_in(np.array([2]))).loc[members]["a"].to_list() == [2]
    with pytest.raises(KeyError):
        frame.loc[np.array(["z"], dtype=text)]


def test_a_missing_member_matches_no_row():
    frame = DataFrame({"n": [1, 2, None], "s": ["x", None, "y"]})
    numbers = np.ma.array([1, 7], mask=[False, True])
    keys = [("n", numbers), ("n", Series([1, None])), ("s", Series(["x", None]))]
    for name, key in keys:
        assert frame[name].is_in(key).to_list() == [True, False, False]
        assert len(frame.filter(col(name).is_in(key))) == 1
    times = DataFrame({"t": np.array([1, 2], dtype="M8[us]")})
    assert len(times.filter(col("t").is_in(np.array([], dtype="m8[us]")))) == 0


def test_a_time_with_a_zone_is_no_label_without_one():
    pd = pytest.importorskip("pandas")
    naive = pd.DatetimeIndex(["1970-01-01"])
    aware = naive.tz_localize("UTC")
    for labels, same, other in ((naive, naive, aware), (aware, aware, naive)):
        frame = DataFrame({"t": Series(labels), "a": [1]}).set_index("t")
        for key in (same, Series(same)):
            assert frame.loc[key]["a"].to_list() == [1]
        for key in (other, Series(other)):
            with pytest.raises(KeyError):
                frame.loc[key]
            assert frame.loc[key[:0]]["a"].to_list() == []
    for key in (naive.to_numpy(), naive.to_numpy().astype("M8[us]"), list(naive.to_numpy())):
        with pytest.raises(KeyError):
            frame.loc[key]


def test_membership_of_mixed_objects_takes_the_family_of_the_column():
    mixed = np.array([1, "x"], dtype=object)
    assert Series([1, 2]).is_in(mixed).to_list() == [True, False]
    assert Series(["x", "1"]).is_in(mixed).to_list() == [True, False]


def test_a_plan_keeps_the_arrays_it_was_given():
    numbers, labels, at = np.array([1, 2]), np.array([1]), np.array([1])
    keep, days = np.array([False, True, False]), np.array([5], dtype="M8[us]")
    frame = DataFrame({"n": [0, 2, 9], "t": np.array([4, 5, 6], dtype="M8[us]")})
    plans = [
        frame.lazy().filter(col("n").is_in(numbers)),
        frame.lazy().filter(col("t").is_in(days)),
        frame.lazy().loc[labels],
        frame.lazy().loc[keep],
        frame.lazy().iloc[keep],
        frame.lazy().iloc[at],
    ]
    for array in (numbers, labels, at):
        array[:] = 0
    keep[:] = [True, False, True]
    days[:] = np.datetime64(4, "us")
    for plan in plans:
        assert plan.collect()["n"].to_list() == [2]


def test_a_plan_looks_up_times_to_the_nanosecond():
    frame = DataFrame({"t": np.array([1000, 1234], dtype="M8[ns]"), "a": [1, 2]}).set_index("t")
    key = np.array([1234], dtype="M8[ns]")
    assert frame.lazy().loc[key].collect()["a"].to_list() == [2]
    assert frame.loc[key]["a"].to_list() == [2]


def test_a_table_is_no_array():
    pd = pytest.importorskip("pandas")
    pa = pytest.importorskip("pyarrow")
    frame = _frame()
    assert frame[pd.DataFrame({"s": [True] * 3})].columns == ["s"]
    assert frame["s"].is_in(pd.DataFrame({"x": [1]})).to_list() == [True, False, False]
    for table in (frame, pd.DataFrame({"a": [True] * 3}), pa.table({"a": [True] * 3})):
        with pytest.raises(TypeError, match="mask"):
            frame.filter(table)
