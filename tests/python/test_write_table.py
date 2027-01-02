# SPDX-License-Identifier: MIT
"""Every column type x value x form of the value x way to write it: the stored
value equals the given one and the column keeps its type, or the write is a
TypeError and the frame is as it was."""

from __future__ import annotations

import datetime
import decimal
import math
import operator
import struct

import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, Series  # noqa: E402

UTC = datetime.timezone.utc
DAY = datetime.datetime(2020, 1, 2, 3, 4, 5)
D = decimal.Decimal
MISSING = "missing"


def _column(arrow_type, values):
    return pa.array(values, arrow_type)


COLUMNS = {
    **{
        str(t): _column(t, [1, 2, 3])
        for t in (
            *(pa.int8(), pa.int16(), pa.int32(), pa.int64()),
            *(pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64()),
        )
    },
    "float16": pa.array(np.array([1.5, 2.5, 3.5], dtype=np.float16)),
    "float32": _column(pa.float32(), [1.5, 2.5, 3.5]),
    "float64": _column(pa.float64(), [1.5, 2.5, 3.5]),
    "bool": _column(pa.bool_(), [True, False, True]),
    "string": _column(pa.string(), ["p", "q", "r"]),
    "large_string": _column(pa.large_string(), ["p", "q", "r"]),
    "dictionary": pa.array(["p", "q", "p"]).dictionary_encode(),
    "binary": _column(pa.binary(), [b"p", b"q", b"r"]),
    "large_binary": _column(pa.large_binary(), [b"p", b"q", b"r"]),
    "fixed_binary": _column(pa.binary(2), [b"pp", b"qq", b"rr"]),
    "date32": _column(pa.date32(), [DAY.date()] * 3),
    "date64": _column(pa.date64(), [DAY.date()] * 3),
    "time32[s]": _column(pa.time32("s"), [DAY.time()] * 3),
    "time64[us]": _column(pa.time64("us"), [DAY.time()] * 3),
    "time64[ns]": _column(pa.time64("ns"), [DAY.time()] * 3),
    **{
        f"timestamp[{unit}{zone and ', ' + zone}]": _column(
            pa.timestamp(unit, zone or None), [DAY.replace(tzinfo=UTC if zone else None)] * 3
        )
        for unit in ("s", "us", "ns")
        for zone in ("", "Asia/Tokyo")
    },
    "duration[ms]": _column(pa.duration("ms"), [datetime.timedelta(seconds=1)] * 3),
    "duration[ns]": _column(pa.duration("ns"), [datetime.timedelta(seconds=1)] * 3),
    "decimal128": _column(pa.decimal128(10, 2), [D("1.25")] * 3),
    "decimal256": _column(pa.decimal256(52, 2), [D("1.25")] * 3),
    "list<int64>": _column(pa.list_(pa.int64()), [[1, 2], [], [3]]),
    "list<int8>": _column(pa.list_(pa.int8()), [[1, 2], [], [3]]),
    "list<double>": _column(pa.list_(pa.float64()), [[1.5], [], [3.5]]),
    "list<string>": _column(pa.list_(pa.string()), [["p"], [], ["r"]]),
    "list<timestamp[ns]>": _column(pa.list_(pa.timestamp("ns")), [[DAY], [], [DAY]]),
    "list<list<int64>>": _column(pa.list_(pa.list_(pa.int64())), [[[1]], [], [[2], [3]]]),
    "list<struct>": _column(pa.list_(pa.struct({"k": pa.int64()})), [[{"k": 1}], [], [{"k": 2}]]),
    "large_list<int64>": _column(pa.large_list(pa.int64()), [[1, 2], [], [3]]),
    "fixed_list<int64>": _column(pa.list_(pa.int64(), 2), [[1, 2], [3, 4], [5, 6]]),
    "struct<k: int64>": _column(pa.struct({"k": pa.int64()}), [{"k": 1}, {"k": 2}, {"k": 3}]),
    "struct<k: double, j: list>": _column(
        pa.struct({"k": pa.float64(), "j": pa.list_(pa.int64())}),
        [{"k": 1.5, "j": [1]}, {"k": 2.5, "j": [2]}, {"k": 3.5, "j": []}],
    ),
    "struct<k: timestamp[ns]>": _column(pa.struct({"k": pa.timestamp("ns")}), [{"k": DAY}] * 3),
    "struct<k: timestamp[us, Asia/Tokyo]>": _column(
        pa.struct({"k": pa.timestamp("us", "Asia/Tokyo")}), [{"k": DAY.replace(tzinfo=UTC)}] * 3
    ),
    "struct<k: struct<k: int64>>": _column(
        pa.struct({"k": pa.struct({"k": pa.int64()})}), [{"k": {"k": 1}}, {"k": None}, None]
    ),
    "map": _column(pa.map_(pa.string(), pa.int64()), [[("p", 1)], [("q", 2)], []]),
}

VALUES = [
    *(0, 7, -1, 300, 2**53 + 1, 2**63 - 1, 2**63, 2**64 - 1, 2**70, np.int8(-3), np.uint64(2**63)),
    *(2.0, 0.1, 1.5, 1e80, 2.0**63, math.inf, math.nan, np.float32(0.1), np.float64(3.0)),
    *(True, np.bool_(False), "a", "7", "", b"pq", b"\x00"),
    *(None, pd.NA, pd.NaT, np.datetime64("NaT", "ns")),
    *(DAY, DAY.replace(tzinfo=UTC), DAY.date(), DAY.time(), DAY.replace(microsecond=7).time()),
    *(datetime.datetime(2500, 1, 1), datetime.datetime(1, 1, 1), datetime.timedelta(seconds=2)),
    *(pd.Timestamp(7), pd.Timestamp(7, tz="Asia/Tokyo"), pd.Timedelta(7), pd.Timedelta(3)),
    *(np.datetime64(7, "ns"), np.datetime64(5, "s"), np.timedelta64(7, "ns")),
    *(D("2.50"), D("0.001"), D("1e9")),
    *([], [7, 8], [None, 7], [2**53 + 1, 1.0], [1.0, 2.0], ["1"], [True], ["a", "b"], [300]),
    *([pd.Timestamp(7)], [DAY], [[7], [8]], [["a"]], [{"k": 7}], [{"k": "bad"}], (7, 8)),
    *(np.array([7, 8]), np.array(["a"]), np.array([7], dtype="M8[ns]"), np.array([0.5])),
    *({"k": 7}, {"k": "bad"}, {"k": None}, {"k": 7, "j": [8]}, {"j": [8], "k": 0.5}, {"k": 1.5}),
    *({"k": pd.Timestamp(7)}, {"k": pd.Timestamp(7000)}, {"z": 1}, {"k": 2**53 + 1, "j": None}),
    *({"k": DAY.replace(tzinfo=UTC)}, {"k": {"k": 7}}, {"k": {"k": 0.5}}, np.longdouble(1.5)),
]


def _plain(value):
    """``value`` as it reads back: times as (kind, zone or not, nanoseconds)."""
    if value is None or value is pd.NA or value is pd.NaT:
        return MISSING
    if isinstance(value, (np.datetime64, np.timedelta64)):
        value = (pd.Timestamp if value.dtype.kind == "M" else pd.Timedelta)(value)
        return _plain(value)
    if isinstance(value, (pd.Timestamp, pd.Timedelta)):
        span = isinstance(value, pd.Timedelta)
        raw = value.to_timedelta64() if span else value.to_datetime64()
        unit = np.datetime_data(raw.dtype)[0]
        nanos = int(raw.astype("int64")) * {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}[unit]
        return ("span", nanos) if span else ("time", value.tzinfo is not None, nanos)
    if isinstance(value, datetime.datetime):
        zero = datetime.datetime(1970, 1, 1, tzinfo=UTC if value.tzinfo else None)
        micros = (value - zero) // datetime.timedelta(microseconds=1)
        return ("time", value.tzinfo is not None, micros * 1000)
    if isinstance(value, datetime.timedelta):
        return ("span", value // datetime.timedelta(microseconds=1) * 1000)
    if isinstance(value, datetime.date):
        return ("date", value.isoformat())
    if isinstance(value, np.longdouble):
        # Its own item is a longdouble again.
        value = float(value)
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and value != value:
        return MISSING
    if isinstance(value, (bool, str, bytes, datetime.time)):
        return (type(value).__name__, value)
    if isinstance(value, (int, float, D)):
        return ("number", value)
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items() if _plain(v) != MISSING}
    if isinstance(value, (list, tuple, np.ndarray)):
        return [_plain(v) for v in value]
    raise AssertionError(type(value))


def _stored(array):
    """The rows of an Arrow array as :func:`_plain` gives them, nanoseconds too."""
    kind = array.type
    if pa.types.is_timestamp(kind) or pa.types.is_duration(kind):
        per = {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}[kind.unit]
        head = ("span",) if pa.types.is_duration(kind) else ("time", kind.tz is not None)
        ticks = array.cast(pa.int64()).to_pylist()
        return [MISSING if t is None else (*head, t * per) for t in ticks]
    if pa.types.is_time(kind) and kind == pa.time64("ns"):
        ticks = array.cast(pa.int64()).to_pylist()
        assert all(t is None or t % 1000 == 0 for t in ticks)
        array = array.cast(pa.time64("us"))
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        return [_stored(row.values) if row.is_valid else MISSING for row in array]
    if pa.types.is_struct(kind):
        fields = [_stored(f) for f in array.flatten()]
        rows = [
            {kind.field(i).name: f[r] for i, f in enumerate(fields) if f[r] != MISSING}
            for r in range(len(array))
        ]
        return [r if ok else MISSING for r, ok in zip(rows, array.is_valid().to_pylist())]
    return [_plain(v) for v in array.to_pylist()]


def _type(array):
    """The type of the values; a dictionary or a view is only a way to hold them."""
    kind = array.type
    kind = kind.value_type if pa.types.is_dictionary(kind) else kind
    return {pa.string_view(): pa.string(), pa.binary_view(): pa.binary()}.get(kind, kind)


def _is_list(kind):
    return pa.types.is_list(kind) or pa.types.is_large_list(kind)


def _date_as_time(kind, value):
    """A date is midnight of a column of times with no zone."""
    if pa.types.is_timestamp(kind) and kind.tz is None and value and value[0] == "date":
        return _plain(datetime.datetime.fromisoformat(value[1]))
    return value


def _equal(kind, got, value):
    if isinstance(value, list) and isinstance(got, list) and pa.types.is_nested(kind):
        return len(got) == len(value) and all(
            _equal(kind.value_type, g, v) for g, v in zip(got, value)
        )
    want = _date_as_time(kind, _plain(value))
    width = {pa.float16(): "e", pa.float32(): "f"}.get(kind)
    if width and want[0] == "number" and isinstance(want[1], float):
        # The one loss that is allowed: a float rounds to a smaller float.
        return got == ("number", struct.unpack(width, struct.pack(width, want[1]))[0])
    return got == want


def _object_array(*items):
    out = np.empty(len(items), dtype=object)
    out[:] = items
    return out


def _typed_array(value):
    if isinstance(value, (list, tuple, dict, np.ndarray)):
        raise LookupError
    a = np.array([value])
    if a.dtype == object or value == b"\x00":
        # NumPy drops a zero byte at the end.
        raise LookupError
    return a


def _arrow_array(value):
    a = pa.array([pa.array(value) if isinstance(value, np.ndarray) else value])
    if _stored(a) != [_plain(value)]:
        # pyarrow drops the nanoseconds of some pandas times.
        raise LookupError
    return a


# What holds Python objects as they are.
HOLDERS = {
    "list": lambda *items: list(items),
    "tuple": lambda *items: items,
    "object array": _object_array,
    "object array n x 1": lambda *items: _object_array(*items).reshape(-1, 1),
    "object Series": lambda *items: pd.Series(_object_array(*items), dtype=object),
    "object Index": lambda *items: pd.Index(_object_array(*items), dtype=object),
}
# The value alone, or in a column of one row.
FORMS = {
    "value": lambda v: v,
    **HOLDERS,
    "typed array": _typed_array,
    "Arrow array": _arrow_array,
}


def _set(target, key, value):
    operator.setitem(target, key, value)


# Each way writes one row or every row of column ``c``.
WAYS = {
    "loc": lambda d, v: _set(d.loc, ([1], "c"), v),
    "iloc": lambda d, v: _set(d.iloc, ([1], 0), v),
    "at": lambda d, v: _set(d.at, (1, "c"), v),
    "mask": lambda d, v: _set(d.loc, (Series([False, True, False]), "c"), v),
}
# Each way writes ``value`` in one cell, or in every row, beside another column.
WIDE = {
    "columns": (lambda d, v: _set(d, ["c", "i"], v), [0, 1, 2], 3),
    "loc columns": (lambda d, v: _set(d.loc, ([1], ["c", "i"]), v), [1], 3),
    "loc rows": (lambda d, v: _set(d.loc, ([1], ["c", "i"]), [v]), [1], 3),
    "loc 2-D": (lambda d, v: _set(d.loc, ([1], ["c", "i"]), _object_array(*v)[None]), [1], 3),
    "new row": (lambda d, v: _set(d.loc, 3, v), [3], 4),
}
WIDE_FORMS = {
    "list": lambda v: [v, 9],
    "tuple": lambda v: (v, 9),
    "object array": lambda v: _object_array(v, 9),
    "dict": lambda v: {"c": v, "i": 9},
}


def _frame(name):
    return DataFrame({"c": Series.from_arrow(COLUMNS[name]), "i": [4, 5, 6]})


def _table(d):
    return pa.array(d["c"]), d["i"].to_list()


def _check(name, kind, before, make, write, given, value, rows, n, failures, counts):
    try:
        v = make(given)
    except (LookupError, TypeError, ValueError, OverflowError, pa.ArrowException):
        return
    whole = _is_list(kind) and hasattr(v, "dtype")
    d = _frame(name)
    try:
        write(d, v)
    except RecursionError:
        failures.append(f"{given!r}: no end")
        return
    except (TypeError, ValueError) as e:
        # A value of another shape is a ValueError; one that does not fit is not.
        shape = isinstance(value, (list, tuple, dict, np.ndarray))
        counts["raised"] += 1
        after = _table(d)
        if not after[0].equals(before[0]) or after[1] != before[1] or d.columns != ["c", "i"]:
            failures.append(f"{given!r}: the frame changed on {e!r}")
        elif not isinstance(e, TypeError) and not shape:
            failures.append(f"{given!r}: {e!r}")
        return
    counts["stored"] += 1
    got, _ = _table(d)
    if _type(got) != kind or len(got) != n or d.columns != ["c", "i"]:
        failures.append(f"{given!r}: the column is now {got.type} with {len(got)} rows")
        return
    stored, old = _stored(got), _stored(before[0])
    for r in range(n):
        if r not in rows:
            ok = stored[r] == old[r]
        else:
            # An array of plain values is one cell of a list column.
            cell = whole and _equal(kind, stored[r], [value] if np.ndim(v) < 2 else [[value]])
            # A list in the mapping of a new row can hold its one value.
            if isinstance(v, dict) and n == 4 and isinstance(value, list) and len(value) == 1:
                cell = _equal(kind, stored[r], value[0])
            ok = cell or _equal(kind, stored[r], value)
        if not ok:
            failures.append(f"{given!r}: row {r} is {stored[r]!r}")
            break


@pytest.mark.parametrize("name", COLUMNS)
def test_a_write_stores_the_value_or_raises(name):
    before = _table(_frame(name))
    kind = _type(before[0])
    fields = pa.types.is_struct(kind)
    failures: list[str] = []
    counts = {"stored": 0, "raised": 0}
    for value in VALUES:
        for form, make in FORMS.items():
            for way, write in WAYS.items():
                found: list[str] = []
                if form == "value" and isinstance(value, (list, tuple, np.ndarray)):
                    # A list alone is one value for each row, not a cell.
                    continue
                if form == "value" and isinstance(value, dict) and not fields:
                    # The names of columns.
                    continue
                _check(name, kind, before, make, write, value, value, [1], 3, found, counts)
                failures += [f"{way}, {form}: {f}" for f in found]
        for form, hold in HOLDERS.items():
            if form not in ("list", "tuple", "object array n x 1"):
                found = []
                inside = lambda v, hold=hold: [hold(v)]  # noqa: E731
                _check(
                    name, kind, before, inside, WAYS["loc"], value, [value], [1], 3, found, counts
                )
                failures += [f"loc, a list with one {form}: {f}" for f in found]
        for form, make in WIDE_FORMS.items():
            for way, (write, rows, n) in WIDE.items():
                found = []
                if form == "dict" and way != "new row" and isinstance(value, (list, tuple)):
                    continue
                if form == "dict" and (
                    isinstance(value, np.ndarray) or way[:5] in ("loc r", "loc 2")
                ):
                    continue
                _check(name, kind, before, make, write, value, value, rows, n, found, counts)
                failures += [f"{way}, {form}: {f}" for f in found]
    assert not failures, f"{len(failures)} of {counts}\n" + "\n".join(failures[:40])
    assert counts["stored"] and counts["raised"]


@pytest.mark.parametrize("name", COLUMNS)
def test_a_mix_of_types_stores_each_value_or_raises(name):
    """Two values of different types in one list, which has no type of its own."""
    before = _table(_frame(name))
    kind = _type(before[0])
    plain = [v for v in VALUES if not isinstance(v, (list, tuple, dict, np.ndarray))]
    failures = []
    for i, a in enumerate(plain):
        for b in plain[i + 1 :: 3]:
            for make in (list, lambda v: _object_array(*v)):
                d = _frame(name)
                try:
                    d.loc[[2, 0], "c"] = make([a, b])
                except TypeError:
                    if not _table(d)[0].equals(before[0]):
                        failures.append(f"{a!r}, {b!r}: the frame changed")
                    continue
                got = _table(d)[0]
                rows = _stored(got)
                if make is not list and _is_list(kind) and isinstance(rows[2], list):
                    ok = _equal(kind, rows[2], [a, b]) and rows[0] == rows[2]
                else:
                    ok = _equal(kind, rows[2], a) and _equal(kind, rows[0], b)
                if _type(got) != kind or not ok:
                    failures.append(f"{a!r}, {b!r}: {got.type} {rows}")
    assert not failures, f"{len(failures)}\n" + "\n".join(failures[:40])


BIG = 2**53 + 1
NAN = math.nan
# Two values of two types that a column of one of them can change. pandas rounds an integer
# into a float, takes True for 1 and gives an infinity for 1e80 as a float32; a write of each raises here.
MIXES = [
    *((BIG, 1.0), (np.int64(BIG), 1.0), (2**24 + 1, 1.0), (2049, 1.0), (-2049, 0.5), (2**60, 1.0)),
    *((1, 2.0), (7, 1.5), (BIG, 1e80), (2**64 - 1, 1.0), (2**64 - 1, -1), (True, 1), (True, 0.5)),
    *(("a", 1), ("7", 7), ("a", b"a"), ("a", DAY), (D("1.5"), 1), (D("1.5"), 0.5), (1, DAY)),
    *((np.datetime64("9999-12-31", "D"), np.datetime64(7, "ns")), (DAY, np.datetime64(7, "ns"))),
    *((np.datetime64(5, "s"), np.datetime64(7, "ms")), (np.timedelta64(5, "D"), pd.Timedelta(7))),
    *((pd.Timestamp(7), datetime.datetime(2500, 1, 1)), (DAY, DAY.replace(tzinfo=UTC))),
    *((np.float32(0.1), 0.1), (np.longdouble(1.5), 1), (np.bool_(True), False), (DAY.date(), DAY)),
]
GAPS = {"None": None, "NaN": NAN, "NaT": pd.NaT}
MIXED = {
    str(t): pa.array([None] * 3, t)
    for item in (
        *(pa.float32(), pa.int64(), pa.float64(), pa.bool_(), pa.string(), pa.timestamp("ns")),
        *(pa.timestamp("s"), pa.duration("ns"), pa.decimal128(20, 1)),
    )
    for t in (item, pa.list_(item))
}
MIXED["halffloat"] = pa.array(np.array([1, 2, 3], dtype=np.float16))
MIXED["list<halffloat>"] = pa.ListArray.from_arrays([0, 1, 2, 3], MIXED["halffloat"])
MIXED |= {
    f"struct<k: {t}>": pa.array([{"k": None}] * 3, pa.struct({"k": t}))
    for t in (pa.int64(), pa.float64())
}
# The ways that write all three rows. The first three can give the column a new type.
WHOLE = {
    "assign": lambda d, v: d.assign(c=v),
    "column": lambda d, v: _set(d, "c", v),
    "one of columns": lambda d, v: _set(d, ["c"], v),
    "loc": lambda d, v: _set(d.loc, ([0, 1, 2], "c"), v),
    "iloc": lambda d, v: _set(d.iloc, ([0, 1, 2], 0), v),
    "mask": lambda d, v: _set(d.loc, (Series([True] * 3), "c"), v),
}
NEW_TYPE = ("assign", "column", "one of columns")


def _is_number(value):
    return isinstance(value, (int, float, np.integer, np.floating, D)) and not isinstance(
        value, bool
    )


@pytest.mark.parametrize("name", MIXED)
def test_a_mix_in_any_holder_stores_each_value_or_raises(name):
    before = MIXED[name]
    failures = []
    for a, b in MIXES:
        for gap_name, gap in GAPS.items():
            given = [a, gap, b]
            if _is_list(before.type):
                given = [[a, b], [gap], [a, gap, b]]
            elif pa.types.is_struct(before.type):
                given = [{"k": v} for v in given]
            for form, hold in HOLDERS.items():
                for way, write in WHOLE.items():
                    d = DataFrame({"c": Series.from_arrow(before)})
                    label = f"{way}, {form}: {given!r}"
                    try:
                        out = write(d, hold(*given)) or d
                    except RecursionError:
                        failures.append(f"{label}: no end")
                        continue
                    except (TypeError, ValueError) as e:
                        if way not in NEW_TYPE and not isinstance(e, TypeError):
                            failures.append(f"{label}: {e!r}")
                        if not pa.array(d["c"]).equals(before):
                            failures.append(f"{label}: the frame changed")
                        continue
                    got = pa.array(out["c"])
                    kind = _type(got)
                    if way not in NEW_TYPE and kind != before.type:
                        failures.append(f"{label}: {got.type}")
                    elif len(got) != 3 or not all(
                        _equal(kind, g, v) for g, v in zip(_stored(got), given)
                    ):
                        failures.append(f"{label}: {got.type} {_stored(got)}")
                    elif way not in NEW_TYPE and gap is not None and _refuses(before.type, gap):
                        failures.append(f"{label}: {gap_name} is no value of {kind}")
    assert not failures, f"{len(failures)}\n" + "\n".join(failures[:40])


def _refuses(kind, gap):
    """Whether a write of NaT or NaN to a column of ``kind`` is an error, as in pandas."""
    if _is_list(kind):
        return _refuses(kind.value_type, gap)
    if pa.types.is_struct(kind):
        return _refuses(kind.field(0).type, gap)
    if gap is pd.NaT:
        return pa.types.is_floating(kind) or pa.types.is_integer(kind) or pa.types.is_boolean(kind)
    return pa.types.is_integer(kind) or pa.types.is_boolean(kind) or pa.types.is_string(kind)


# Each dtype and the Arrow type it stands for; None where the unit is that of the values.
DTYPES = {
    **{str(t): t for t in (pa.int8(), pa.int32(), pa.int64(), pa.uint8(), pa.uint64())},
    "float16": pa.float16(),
    "float32": pa.float32(),
    "float64": pa.float64(),
    "bool": pa.bool_(),
    "string": pa.string(),
    "binary": pa.binary(),
    "date32": pa.date32(),
    "timestamp": None,
    "duration": None,
    "decimal128": None,
    pa.timestamp("ns"): pa.timestamp("ns"),
    pa.timestamp("s", "Asia/Tokyo"): pa.timestamp("s", "Asia/Tokyo"),
    pa.duration("us"): pa.duration("us"),
    "list<int64>": pa.list_(pa.int64()),
    "list<float32>": pa.list_(pa.float32()),
    "list<string>": pa.list_(pa.string()),
    "list<timestamp[ns]>": pa.list_(pa.timestamp("ns")),
}
KINDS = {"timestamp": "timestamp", "duration": "duration", "decimal128": "decimal128"}


def _means(kind, got, value):
    """Whether ``got`` is ``value``, or what ``value`` says in the type ``kind``."""
    if pa.types.is_floating(kind) and _is_number(value):
        # As pandas, a dtype of floats rounds an integer; a write raises.
        value = float(value)
    if isinstance(value, list) and isinstance(got, list):
        return len(got) == len(value) and all(map(_means, [kind.value_type] * len(got), got, value))
    if _equal(kind, got, value):
        return True
    if got == MISSING:
        return False
    if isinstance(value, np.generic):
        value = float(value) if isinstance(value, np.longdouble) else value.item()
    if pa.types.is_boolean(kind):
        # As pandas, any number but 0 is True.
        return isinstance(value, (int, float)) and got == ("bool", bool(value))
    if isinstance(value, bool):
        return got in (("number", int(value)), ("str", str(value).lower()))
    if pa.types.is_string(kind):
        text = got[1]
        if isinstance(value, bytes):
            return text.encode() == value
        return _is_number(value) and (float if isinstance(value, float) else D)(text) == value
    if pa.types.is_binary(kind):
        return isinstance(value, str) and got == ("bytes", value.encode())
    if pa.types.is_temporal(kind):
        # A whole number is a count of ticks, as in pandas.
        per = {"s": 10**9, "us": 10**3, "ns": 1}[kind.unit]
        return isinstance(value, int) and got[-1] == value * per
    if isinstance(value, D):
        # A decimal gives the nearest float, as in pandas.
        value = float(value)
    if isinstance(value, str) and got[0] == "number":
        value = (int if pa.types.is_integer(kind) else float)(value)
    return isinstance(value, (int, float)) and _equal(kind, got, value)


@pytest.mark.parametrize("dtype", DTYPES, ids=str)
def test_a_series_of_a_dtype_has_that_type_and_the_given_values(dtype):
    rows = [[v] for v in VALUES if not isinstance(v, np.ndarray)]
    rows += [[a, gap, b] for a, b in MIXES for gap in GAPS.values()]
    rows += [[a, b] for a, b in MIXES]
    if str(dtype).startswith("list"):
        rows = [[row, None, row[:1]] for row in rows if not isinstance(row[0], (list, tuple, dict))]
    failures = []
    stored = 0
    for given in rows:
        ways = {form: (Series, hold) for form, hold in HOLDERS.items() if "n x 1" not in form}
        ways["from_list"] = (Series.from_list, list)
        for form, (build, hold) in ways.items():
            held = hold(given) if hold is list else hold(*given)
            label = f"{form}: {given!r}"
            try:
                got = pa.array(build(held, dtype=dtype))
            except (TypeError, ValueError, OverflowError):
                continue
            except RecursionError:
                failures.append(f"{label}: no end")
                continue
            stored += 1
            kind = _type(got)
            want = DTYPES[dtype]
            if not (str(kind).startswith(KINDS[dtype]) if want is None else kind == want):
                failures.append(f"{label}: {kind}")
            elif not all(map(_means, [kind] * len(given), _stored(got), given)):
                failures.append(f"{label}: {_stored(got)}")
    assert not failures, f"{len(failures)}, {stored} stored\n" + "\n".join(failures[:40])
    assert stored


@pytest.mark.parametrize("hold", HOLDERS.values(), ids=HOLDERS)
def test_a_dtype_takes_a_missing_value_as_pandas(hold):
    for dtype in ("int64", "float32", "float64", "bool"):
        # pandas takes NaT for True.
        for values in ([pd.NaT], [1, pd.NaT]):
            with pytest.raises((TypeError, ValueError)):
                Series(hold(*values), dtype=dtype)
    if np.ndim(hold(1)) == 1:
        assert Series(hold("a", pd.NaT, None, NAN), dtype="string").to_list() == [
            "a",
            None,
            None,
            None,
        ]
        assert Series(hold(pd.Timestamp(7), pd.NaT), dtype="timestamp").null_count == 1
        assert Series(hold(1, pd.NA, None), dtype="int8").to_list() == [1, None, None]
        assert Series(hold(BIG, 1.0), dtype="int64").to_list() == [BIG, 1]


@pytest.mark.parametrize("hold", HOLDERS.values(), ids=HOLDERS)
def test_a_dtype_of_floats_rounds_an_integer_as_pandas(hold):
    if np.ndim(hold(1)) != 1:
        return
    for dtype, big in (("float16", 2049), ("float32", 2**24 + 1), ("float64", BIG)):
        for values in ([big], [big, 1.0]):
            want = pd.Series(values, dtype=dtype).tolist()
            assert Series(hold(*values), dtype=dtype).to_list() == want
    with pytest.raises(OverflowError):
        Series(hold(2**24), dtype="float16")


def _typed_frame(kind):
    return DataFrame({"c": Series.from_arrow(pa.array([None] * 3, kind))})


@pytest.mark.parametrize("way", ["assign", "column", "one of columns", "loc", "mask"])
@pytest.mark.parametrize("hold", HOLDERS.values(), ids=HOLDERS)
def test_an_integer_beside_a_float_keeps_its_digits_on_every_way(hold, way):
    ints, struct_ = pa.int64(), pa.struct({"k": pa.int64()})
    for kind, rows in (
        (ints, [BIG, None, 1.0]),
        (pa.list_(ints), [[BIG, 1.0], None, [2]]),
        (struct_, [{"k": BIG}, None, {"k": 1.0}]),
        (pa.list_(struct_), [[{"k": BIG}, {"k": 1.0}], None, []]),
    ):
        d = _typed_frame(kind)
        d = WHOLE[way](d, hold(*rows)) or d
        got = pa.array(d["c"])
        assert (got.type, got.to_pylist()) == (kind, rows)


@pytest.mark.parametrize("hold", HOLDERS.values(), ids=HOLDERS)
def test_a_new_row_keeps_or_refuses_each_value(hold):
    d = DataFrame({"i": [1, 2], "f": Series([0.5, 1.5], dtype="float32"), "s": ["a", "b"]})
    d.loc[2] = hold(BIG, 0.5, "c")
    assert d.to_dict() == {"i": [1, 2, BIG], "f": [0.5, 1.5, 0.5], "s": ["a", "b", "c"]}
    for row in ((1, 2**24 + 1, "c"), (pd.NaT, 0.5, "c"), (NAN, 0.5, "c"), (1, 0.5, NAN)):
        with pytest.raises(TypeError):
            d.loc[3] = hold(*row)
    assert len(d) == 3


@pytest.mark.parametrize("hold", HOLDERS.values(), ids=HOLDERS)
def test_an_integer_past_the_digits_of_a_small_float_is_an_error(hold):
    for kind, big in ((pa.float16(), 2049), (pa.float32(), 2**24 + 1), (pa.float64(), BIG)):
        for column, rows in ((kind, [big, 1.0]), (pa.list_(kind), [[big, 1.0], [0.5]])):
            d = _typed_frame(column)
            with pytest.raises(TypeError):
                d.loc[[0, 1], "c"] = hold(*rows)
            assert d["c"].null_count == 3
        d.loc[[0, 1], "c"] = hold([big - 1, 0.5], [1])
        assert d["c"].to_list() == [[big - 1, 0.5], [1], None]


def test_a_list_column_keeps_the_nanoseconds_with_a_dtype():
    lists = pa.array([[7], [8]], pa.list_(pa.timestamp("ns")))
    held = Series(pd.Series(lists, dtype=pd.ArrowDtype(lists.type)), dtype="list<timestamp[ns]>")
    assert _nanos(held.child(0)) == [7, 8]
    with pytest.raises(TypeError):
        Series(lists, dtype="list<timestamp[us]>")


@pytest.mark.parametrize("item", ["timestamp[ns]", "duration[ns]", "time64[ns]"])
def test_each_list_type_keeps_the_nanoseconds_with_a_dtype(item):
    kind = {"t": pa.timestamp("ns"), "d": pa.duration("ns"), "6": pa.time64("ns")}
    kind = kind["6" if item.startswith("time6") else item[0]]
    for lists in (pa.list_(kind), pa.large_list(kind), pa.list_(kind, 2)):
        rows = pa.array([[7, 1501], None, [8, 9]], lists)
        s = Series(rows, dtype=f"list<{item}>")
        assert pa.array(s).type == pa.list_(kind)
        assert pa.array(s.child(0)).cast(pa.int64()).to_pylist() == [7, 1501, 8, 9]
        coarse = "time32[s]" if item.startswith("time6") else item.replace("ns", "s")
        with pytest.raises((TypeError, ValueError)):
            Series(rows, dtype=f"list<{coarse}>")


@pytest.mark.parametrize("lists", [pa.list_, pa.large_list, lambda item: pa.list_(item, 2)])
def test_a_slice_of_lists_with_a_dtype_gives_its_own_rows(lists):
    rows = [[1000, 2000], [7000, 8000], [9000, 10000]]
    numbers = pa.array(rows, lists(pa.int64()))
    times = pa.array(rows, lists(pa.duration("ns")))
    for part in (slice(1, 2), slice(1, 3), slice(2, 3), slice(3, 3)):
        same = Series(numbers[part], dtype="list<int64>")
        assert pa.array(same).to_pylist() == rows[part]
        ticks = pa.array(Series(times[part], dtype="list<duration[us]>"))
        assert ticks.cast(pa.list_(pa.int64())).to_pylist() == [
            [v // 1000 for v in row] for row in rows[part]
        ]


@pytest.mark.parametrize("label", ["levels", "columns", "dtype", "name", "item"])
def test_a_row_label_that_is_a_python_name_changes_nothing(label):
    given = pd.Series([2.0, BIG, 1], index=[label, "bytes", "n"], dtype=object)
    assert Series(given, dtype="int64").to_list() == [2, BIG, 1]
    assert Series([given], dtype="list<int64>").to_list() == [[2, BIG, 1]]
    for way in ("assign", "column", "loc", "mask"):
        d = DataFrame({"c": [0, 0, 0]})
        d = WHOLE[way](d, given) or d
        assert d["c"].to_list() == [2, BIG, 1]


def test_a_typed_column_of_times_gives_its_ticks_as_pandas():
    times = pd.Series(np.array([7, 8], dtype="M8[ns]"))
    assert Series(times, dtype="int64").to_list() == pd.Series(times, dtype="int64").tolist()


def test_a_text_that_is_no_number_is_an_error():
    assert Series(["7", None], dtype="int8").to_list() == [7, None]
    assert Series(["1.5", "1e3"], dtype="float32").to_list() == [1.5, 1000.0]
    for text, dtype in (("x", "int64"), ("300", "int8"), ("1.5", "int64"), ("", "float64")):
        with pytest.raises((ValueError, OverflowError)):
            Series([text], dtype=dtype)


def test_an_arrow_array_takes_a_dtype():
    s = Series(pa.array([1, 2]), dtype="int8")
    assert (pa.array(s).type, s.to_list()) == (pa.int8(), [1, 2])


def test_a_mix_of_numpy_units_keeps_each_time():
    day, tick = np.datetime64("9999-12-31", "D"), np.datetime64(7, "ns")
    with pytest.raises((ValueError, OverflowError)):
        Series([day, tick])
    assert _nanos(Series([np.datetime64("2020-01-01", "D"), None, tick])) == [
        1577836800 * 10**9,
        None,
        7,
    ]
    d = DataFrame({"t": Series(np.array([1, 2], dtype="M8[ns]"))})
    with pytest.raises(TypeError):
        d.loc[[0, 1], "t"] = _object_array(day, tick)
    assert _nanos(d["t"]) == [1, 2]


def test_a_dict_takes_the_fields_of_a_struct_column():
    zoned = pa.struct(
        {"t": pa.timestamp("us", "Asia/Tokyo"), "n": pa.struct({"a": pa.int64(), "b": pa.string()})}
    )
    moment = DAY.replace(tzinfo=UTC)
    for rows in (
        [None, None],
        [{"t": moment, "n": {"a": 1, "b": "x"}}, None],
        [{"t": None, "n": None}] * 2,
    ):
        for given in (
            {"n": {"b": "y", "a": 2}, "t": moment},
            {"t": moment},
            {"n": {"b": "y"}},
        ):
            d = DataFrame({"s": Series.from_arrow(pa.array(rows, zoned))})
            d.loc[0, "s"] = given
            got = pa.array(d["s"])
            want = {"t": None, "n": None, **given}
            if want["n"]:
                want["n"] = {"a": None, "b": None, **want["n"]}
            assert (got.type, got.to_pylist()) == (zoned, [want, rows[1]])
            with pytest.raises(TypeError):
                d.loc[0, "s"] = {"z": 1}


def test_a_value_under_a_null_fixed_size_list_is_not_read():
    items = pa.array([1, 2, 800, 900, 3, 4])
    fixed = pa.FixedSizeListArray.from_arrays(items, 2, mask=pa.array([False, True, False]))
    for given in (fixed, fixed[1:]):
        n = len(given)
        d = DataFrame({"c": Series.from_arrow(pa.array([[9]] * n, pa.list_(pa.int8())))})
        d["i"] = list(range(n))
        d.loc[list(range(n)), "c"] = Series.from_arrow(given)
        assert pa.array(d["c"]).to_pylist() == given.to_pylist()


def _nanos(series):
    return pa.array(series).cast(pa.int64()).to_pylist()


def test_a_list_of_pandas_times_keeps_the_nanoseconds():
    stamp, span = pd.Timestamp(7), pd.Timedelta(7)
    for values in ([stamp], [pd.NaT, stamp, None], np.array([stamp, stamp], dtype=object)):
        s = Series(values)
        assert pa.array(s).type == pa.timestamp("ns")
        assert [v for v in _nanos(s) if v is not None] == [7] * (len(s) - s.null_count)
    assert pa.array(Series([span])).type == pa.duration("ns")
    assert _nanos(Series([span])) == [7]
    zoned = Series([pd.Timestamp(7, tz="Asia/Tokyo")])
    assert (pa.array(zoned).type, _nanos(zoned)) == (pa.timestamp("ns", "Asia/Tokyo"), [7])
    lists = Series([[stamp], None, [DAY]])
    assert pa.array(lists).type.value_type == pa.timestamp("ns")
    assert _nanos(lists.child(0))[0] == 7
    d = DataFrame({"i": [1, 2]})
    d["t"] = stamp
    d["n"] = pd.NaT
    assert _nanos(d["t"]) == [7, 7]
    assert pa.types.is_timestamp(pa.array(d["n"]).type) and d["n"].null_count == 2


def test_a_list_of_times_in_microseconds_keeps_its_unit():
    far = pd.Timestamp(7).replace(nanosecond=0)
    for values in (
        [DAY],
        [pd.Timestamp(DAY)],
        [None, DAY],
        [[DAY]],
        [far, datetime.datetime(2500, 1, 1)],
    ):
        kind = pa.array(Series(values)).type
        assert getattr(kind, "value_type", kind) == pa.timestamp("us")


def test_a_finer_time_in_a_dict_is_an_error():
    assert Series([{"t": pd.Timestamp(7000)}]).to_list() == [
        {"t": datetime.datetime(1970, 1, 1, microsecond=7)}
    ]
    for value in ({"t": pd.Timestamp(7)}, {"t": [pd.Timedelta(7)]}, [{"t": pd.Timestamp(7)}]):
        with pytest.raises(ValueError, match="finer than a microsecond"):
            Series([value])


def test_an_integer_in_a_mix_with_floats_keeps_its_digits():
    big = 2**53 + 1
    assert Series([big, 1.0], dtype="int64").to_list() == [big, 1]
    d = DataFrame({"a": [0, 0], "b": [0, 0]})
    d.loc[[0, 1], ["a", "b"]] = [[big, 1.0], [2.0, -big]]
    assert d.to_dict() == {"a": [big, 2], "b": [1, -big]}
    d.loc[[1, 0], ["a", "b"]] = np.array([[big, 1.0], [2.0, -big]], dtype=object)
    assert d.to_dict() == {"a": [2, big], "b": [-big, 1]}
    for given in ([big, 1.0], np.array([np.int64(big), 1.0], dtype=object)):
        d.loc[:, "a"] = given
        assert d["a"].to_list() == [big, 1]
        d[["a", "b"]] = [[2.5, 1], [2, 1]]
        assert d.to_dict() == {"a": [2.5, 2.0], "b": [1, 1]}
        with pytest.raises(TypeError, match="do not fit"):
            d["a"] = given
        d["a"] = [0, 0]
    f = DataFrame({"f": [0.5, 0.5]})
    with pytest.raises(TypeError, match="do not fit"):
        f.loc[[0, 1], "f"] = [big, 1.0]
    assert f.to_dict() == {"f": [0.5, 0.5]}


def test_an_object_array_of_numpy_numbers_is_a_column():
    s = Series(np.array([np.int16(3), np.int16(4)], dtype=object))
    assert (s.to_list(), pa.array(s).type) == ([3, 4], pa.int64())


def test_a_decimal256_write_of_the_same_type_keeps_the_values():
    kind = pa.decimal256(52, 2)
    d = DataFrame({"d": Series(pa.array([D("1.25"), D("2")], kind))})
    d.loc[[True, False], "d"] = Series(pa.array([D("3.25"), D("4")], kind))
    assert d["d"].to_list() == [D("3.25"), D("2")]


def test_a_time_past_the_range_of_the_unit_is_a_type_error():
    d = DataFrame({"t": Series(np.array([1], dtype="M8[us]"))})
    with pytest.raises(TypeError, match="do not fit"):
        d.loc[[0], "t"] = np.array([-(2**63) + 1], dtype="M8[ns]")
    assert _nanos(d["t"]) == [1]


def test_a_dict_in_a_mapping_is_the_value_of_its_column():
    d = DataFrame({"i": [1, 2], "s": Series([{"k": 1}, {"k": 2}])})
    d.loc[0, ["i", "s"]] = {"i": 3, "s": {"k": 5}}
    d.loc[1, "s"] = {"k": None}
    d.loc[9, "s"] = {"k": 8}
    assert d["i"].to_list() == [3, 2, None]
    assert d["s"].to_list() == [{"k": 5}, {"k": None}, {"k": 8}]
    with pytest.raises(TypeError, match="cannot cast struct to int64"):
        d.loc[0, "i"] = {"i": {"k": 1}}
    assert d.columns == ["i", "s"]


def test_a_list_array_of_another_item_type_is_written_item_by_item():
    hidden = pa.ListArray.from_arrays(
        pa.array([0, 2, 4, 5, 5]),
        pa.array([1, 2, 800, 900, 3]),
        mask=pa.array([False, True, False, False]),
    )
    rows = pa.array([[1], [2, 3], None, [], [4]])
    fixed = pa.array([[1, 2], None, [3, 4]], pa.list_(pa.int64(), 2))
    for given in (
        *(hidden, rows, rows[1:4], rows[1:2], rows[:2][1:], pa.chunked_array([rows, rows])),
        *(fixed, fixed[1:], fixed[2:]),
    ):
        for kind in (pa.list_(pa.int8()), pa.large_list(pa.float64())):
            n = len(given)
            d = DataFrame({"c": Series.from_arrow(pa.array([[9]] * (n + 1), kind))})
            d.loc[list(range(n)), "c"] = Series.from_arrow(given)
            got = pa.array(d["c"])
            assert (got.type, got.to_pylist()) == (kind, [*given.to_pylist(), [9]])


def test_a_write_to_no_rows_changes_nothing():
    d = DataFrame({"a": [1, 2], "l": [[1], [2]]})
    for column in ("a", "l"):
        for empty in ([], np.array([], dtype="M8[ns]"), Series([], dtype="string")):
            d.loc[[], column] = empty
            d.loc[[False, False], column] = empty
    assert d.to_dict() == {"a": [1, 2], "l": [[1], [2]]}
    with pytest.raises(ValueError, match="the selection has 0"):
        d.loc[[], "a"] = [1]


@pytest.mark.parametrize("kind", ["int64", object])
def test_a_dtype_keeps_the_labels_and_the_digits_of_a_pandas_series(kind):
    def held(s):
        out = s.to_pandas()
        return out.name, dict(zip(out.index, s.to_list()))

    given = pd.Series([BIG, 2], index=["a", "b"], name="n", dtype=kind)
    for s in (Series(given, dtype="int64"), Series(Series(given), dtype="int64")):
        assert held(s) == ("n", {"a": BIG, "b": 2})
    for source in (given, Series(given, dtype="int64")):
        s = Series(source, dtype="int64", index=["b", "a"])
        assert held(s) == ("n", {"b": 2, "a": BIG})
        s = Series(source, dtype="int64", index=["a", "c"])
        assert pa.array(s).type == pa.int64()
        assert held(s) == ("n", {"a": BIG, "c": None})
        s = Series(source[:0], dtype="int64", index=["a"])
        assert (pa.array(s).type, held(s)) == (pa.int64(), ("n", {"a": None}))
    names = pd.Index(["a", "b"], name="ix", dtype=object)
    assert Series(names, dtype="string").name == "ix"


def test_a_time_with_no_zone_does_not_go_into_a_dtype_with_one():
    ticks = np.array([7], dtype="M8[ns]")
    for naive in (ticks, pd.Series(ticks), pa.array(ticks), [pd.Timestamp(7)]):
        assert _nanos(Series(naive, dtype=pa.timestamp("ns", "UTC"))) == [7]
        with pytest.raises(TypeError):
            Series(naive, dtype=pa.timestamp("ns", "America/New_York"))
    for zoned in (pa.array(ticks).cast(pa.timestamp("ns", "UTC")), [pd.Timestamp(7, tz="UTC")]):
        assert _nanos(Series(zoned, dtype=pa.timestamp("ns", "America/New_York"))) == [7]
        with pytest.raises(TypeError):
            Series(zoned, dtype=pa.timestamp("ns"))


def test_a_text_of_a_large_uint64_is_read():
    for text in ("18446744073709551615", "9223372036854775808", "7"):
        assert Series([text], dtype="uint64").to_list() == [int(text)]
    for text in ("18446744073709551616", "-1"):
        with pytest.raises((ValueError, OverflowError)):
            Series([text], dtype="uint64")


def test_a_frame_in_a_list_is_no_value():
    with pytest.raises(TypeError):
        Series([pd.DataFrame({"a": [1]})])


def test_a_matrix_with_a_dtype_is_a_list_for_each_row():
    for matrix in (np.array([[1, 2], [3, 4]]), np.array([[1, 2], [3, 4]], dtype=object)):
        s = Series(matrix, dtype="list<float32>")
        assert (pa.array(s).type, s.to_list()) == (pa.list_(pa.float32()), [[1, 2], [3, 4]])
