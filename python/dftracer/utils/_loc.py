# SPDX-License-Identifier: MIT
"""The pandas ``iloc`` / ``loc`` / ``at`` / ``iat`` accessors and ``resample``
over the column model: the index is a named column (``set_index``) or the row
position, so every read is ``slice`` / ``take`` / ``filter`` / ``select`` and
every write is ``with_column`` over a masked ``where``.

Frames stay immutable: ``df.loc[mask, "c"] = 0`` builds a new native frame
(only column ``c`` is rebuilt; the rest is shared) and rebinds the Python
handle, the pandas 3 copy-on-write behaviour. A handle taken earlier
(``df2 = df.head(3)``) never changes; a second name for the same handle
(``df2 = df``) sees the write, as in pandas.
"""

from __future__ import annotations

import builtins
import datetime
import decimal
import numbers
import operator
import sys
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Sequence, SupportsIndex, TypeVar, cast

from . import dftracer_utils_ext as _ext
from ._agg import AggForm, AggKeyword, AggTuple, free_name, reduce_tuples
from ._apply import Row
from ._convert import (
    by_type,
    in_number,
    is_na,
    is_nat,
    is_number,
    list_like,
    list_of,
    missing,
    raw_items,
    rounds,
    temporal_from_values,
    values_like,
)
from ._enums import UNIT_NS, DType, unit_letters
from ._expr import Expr, col, collect_columns, lit, when
from ._groupby import can_free, freed, keys_shown
from ._series import Series, _column_of, _is_numpy, _is_series, _key_column, _python_scalars
from ._series_index import drop_levels, frame_under

if TYPE_CHECKING:
    from ._dataframe import DataFrame
    from ._expr import Expr
    from ._lazyframe import LazyFrame
    from ._series import FrameData

_C = TypeVar("_C")
_ROW = "__dftu_loc_row__"
# A plan has no length until it runs; an open slice end / a position bound.
_LAZY_END = 2**62


class Rows:
    """A row selection, normalized: every input spelling lands in one of
    ``all``, ``slice`` (offset, length), ``take`` (positions) or ``mask``
    (a Bool Series or an Expr)."""

    __slots__ = ("kind", "offset", "length", "positions", "mask", "one", "drop")

    def __init__(
        self,
        kind: str,
        offset: int = 0,
        length: int = 0,
        positions: list[int] | None = None,
        mask: object = None,
        one: bool = False,
        drop: tuple[int, ...] = (),
    ) -> None:
        self.kind = kind
        self.offset = offset
        self.length = length
        self.positions = positions or []
        self.mask = mask
        # A label lookup: whether the key was one whole label (not a list, a
        # slice or a part of a MultiIndex label), and the index levels the
        # result no longer has (the levels a partial key named).
        self.one = one
        self.drop = drop

    @classmethod
    def all(cls) -> Rows:
        return cls("all")

    @classmethod
    def slice(cls, offset: int, length: int) -> Rows:
        return cls("slice", offset=offset, length=length)

    @classmethod
    def take(cls, positions: list[int], one: bool = False, drop: tuple[int, ...] = ()) -> Rows:
        return cls("take", positions=positions, one=one, drop=drop)

    @classmethod
    def masked(cls, mask: object) -> Rows:
        return cls("mask", mask=mask)


def _is_all(key: object) -> bool:
    return key is None or (
        isinstance(key, builtins.slice)
        and key.start is None
        and key.stop is None
        and key.step is None
    )


def _bool_list(values: Sequence[object]) -> bool:
    numpy = sys.modules.get("numpy")
    bools = bool if numpy is None else (bool, numpy.bool_)
    return len(values) > 0 and all(isinstance(v, bools) for v in values)


def _position(value: object) -> int:
    """A Python or NumPy integer as an int."""
    try:
        if not isinstance(value, bool):
            return operator.index(cast("SupportsIndex", value))
    except TypeError:
        pass
    raise TypeError("iloc: positions must be ints")


def _positions(n: int, values: Sequence[object]) -> list[int]:
    out: list[int] = []
    for v in map(_position, values):
        p = v + n if v < 0 else v
        if p < 0 or p >= n:
            raise IndexError(f"iloc: position {v} is out of bounds for {n} rows")
        out.append(p)
    return out


def _is_bool(series: Series) -> bool:
    return series.dtype == DType.BOOL


def position_key(key: object, copy: bool = False) -> object:
    """An ``iloc`` key with an array as a Series and a NumPy integer as an int."""
    column = _key_column(key, copy)
    if column is not None:
        return column
    return _position(key) if hasattr(type(key), "__index__") and not isinstance(key, bool) else key


def rows_by_position(n: int, key: object) -> tuple[Rows, bool]:
    """``iloc`` rows: the selection and whether it names one row."""
    key = position_key(key)
    if _is_all(key):
        return Rows.all(), False
    if isinstance(key, bool):
        raise TypeError("iloc: a bool is not a position")
    if isinstance(key, int):
        return Rows.slice(_positions(n, [key])[0], 1), True
    if isinstance(key, builtins.slice):
        r = range(n)[key]
        if r.step == 1:
            return Rows.slice(r.start, len(r)), False
        return Rows.take(list(r)), False
    if isinstance(key, Series):
        if _is_bool(key):
            return Rows.masked(key), False
        return Rows.take(_positions(n, key.to_list())), False
    if isinstance(key, (list, tuple, range)):
        values = list(key)
        if _bool_list(values):
            return Rows.masked(Series.from_list(values)), False
        return Rows.take(_positions(n, values)), False
    raise TypeError(f"iloc: cannot select rows with {type(key).__name__}")


def _numeric_bounds(key: builtins.slice) -> tuple[float | None, float | None]:
    if key.step is not None:
        raise TypeError("loc: a label slice takes no step")
    for bound in (key.start, key.stop):
        if bound is not None and (isinstance(bound, bool) or not isinstance(bound, (int, float))):
            raise TypeError("loc: a label slice needs numeric bounds")
    return key.start, key.stop


class Labels:
    """The row labels of a frame or Series, looked up through the hash the
    native object builds on its first lookup and keeps (see
    ``Series._locate``). A frame or Series with no labels has the positions
    ``0 .. n-1`` as its one level."""

    __slots__ = ("frame", "series", "names")

    def __init__(self, native: DataFrame | Series) -> None:
        self.frame: DataFrame | None = None if isinstance(native, Series) else native
        self.series: Series | None = native if isinstance(native, Series) else None
        self.names: list[str] = native.index_names()

    @property
    def depth(self) -> int:
        return max(len(self.names), 1)

    def locate(self, keys: list[Series]) -> tuple[list[int], list[int]]:
        if self.frame is not None:
            return self.frame._locate(keys)
        assert self.series is not None
        return self.series._locate(keys)

    def locate_range(self, start: list[Series], stop: list[Series]) -> tuple[int, int]:
        if self.frame is not None:
            return self.frame._locate_range(start, stop)
        assert self.series is not None
        return self.series._locate_range(start, stop)

    def level(self, i: int) -> Series | None:
        """Label column ``i``; None for positions."""
        if not self.names:
            return None
        if self.frame is not None:
            return _ext.DataFrame._index_level(self.frame, i)
        assert self.series is not None
        return self.series._index_level(i)

    def dtype(self, i: int) -> DType:
        level = self.level(i)
        return DType.INT64 if level is None else level.dtype


# Label dtypes whose key columns compare by value in the native lookup. The
# others (dates, times, timestamps, durations, decimals) compare by their own
# type, so a key is converted to the label's type first.
_PLAIN = frozenset(d for d in DType if d.is_numeric) | {
    DType.BOOL,
    DType.FLOAT16,
    DType.STRING,
    DType.LARGE_STRING,
    DType.BINARY,
    DType.LARGE_BINARY,
}


class _Unkeyable(Exception):
    """Label values that do not make one key column (mixed types, or a type
    that cannot be the level's)."""


_TEXT = frozenset({DType.STRING, DType.LARGE_STRING, DType.BINARY, DType.LARGE_BINARY})
_NARROW_FLOATS = frozenset({DType.FLOAT16, DType.FLOAT32})
# Types whose columns look up each other's values as they are; a decimal has a scale.
_ONE_FORM = _TEXT | {DType.FLOAT64, DType.DATE32, DType.DATE64, DType.TIMESTAMP, DType.DURATION}


def _numpy_kind(value: object) -> str:
    return getattr(getattr(value, "dtype", None), "kind", "")


def _awareness_differs(values: list[object], tz: object) -> bool:
    """Whether a datetime key is timezone aware where the level is not, or the
    other way round (pandas raises ``KeyError`` for both)."""
    return any(
        (getattr(v, "tzinfo", None) is not None) != (tz is not None)
        for v in values
        if isinstance(v, datetime.datetime) or _numpy_kind(v) == "M"
    )


def _key_unit(values: list[object], level: Series) -> str:
    """The unit a key column of timestamps or durations is built in. A timestamp
    key keeps all its precision (nanoseconds when a value has them, else
    microseconds) when the labels are coarser, and the engine compares them in
    the finer unit, so a key that is not a whole tick of the labels finds nothing
    instead of rounding into a match."""
    unit = unit_letters(level.time_unit)
    if level.dtype != DType.TIMESTAMP or unit == "ns":
        return unit
    return "ns" if any(getattr(v, "nanosecond", 0) for v in values) else "us"


def _rounds(values: Sequence[object]) -> bool:
    """Whether ``values`` hold an integer that a double, which it becomes beside a
    float, can round."""
    return any(isinstance(v, numbers.Integral) and abs(int(v)) > 1 << 53 for v in values)


def _key_series(labels: Labels, level: int, values: list[object], scalar: bool = False) -> Series:
    """``values`` as the key column of index level ``level``."""
    own = labels.dtype(level)
    if own not in _TEXT and None in values:
        # As pandas, a None key finds null labels of a text level only; a NaN
        # key finds the NaN labels of a float level.
        raise _Unkeyable
    try:
        series = Series.from_list(values)
    except (TypeError, ValueError, OverflowError):
        series = None
    if series is not None and own in _PLAIN and series.dtype in _PLAIN:
        if series.dtype == DType.FLOAT64 and _rounds(values):
            raise _Unkeyable
        if scalar and own in _NARROW_FLOATS and series.dtype.is_numeric:
            # As pandas, one key is cast to the level's float type first (a
            # list of keys is not).
            series = series.astype(own)
        return series
    if own in _PLAIN:
        raise _Unkeyable
    lv = labels.level(level)
    assert lv is not None
    zone = lv.timezone if own == DType.TIMESTAMP else ""
    if _awareness_differs(values, zone or None):
        raise _Unkeyable
    if own in _SPANS and any(isinstance(v, int) or _numpy_kind(v) in ("i", "u") for v in values):
        raise _Unkeyable
    try:
        if own in _SPANS:
            return temporal_from_values(values, own, _key_unit(values, lv), zone)
        return values_like(values, lv)
    except (MemoryError, OSError):
        raise
    except Exception:
        raise _Unkeyable from None


def _key_columns(
    labels: Labels, items: list[object], depth: int, tupled: bool, scalar: bool = False
) -> list[Series]:
    """The key columns of ``items``: labels of one level, or (``tupled``)
    tuples naming the first ``depth`` levels."""
    if not tupled:
        return [_key_series(labels, 0, items, scalar)]
    rows = [cast("tuple[object, ...]", item) for item in items]
    return [_key_series(labels, i, [item[i] for item in rows], scalar) for i in range(depth)]


def _locate_each(
    labels: Labels, items: list[object], depth: int, tupled: bool
) -> tuple[list[int], list[int]]:
    """``locate`` one item at a time: for labels that make no one key column
    (``[1, "a"]``), where an item of another type simply has no row."""
    positions: list[int] = []
    missing: list[int] = []
    for i, item in enumerate(items):
        try:
            found, none = labels.locate(_key_columns(labels, [item], depth, tupled))
        except _Unkeyable:
            missing.append(i)
            continue
        positions.extend(found)
        missing.extend([i] if none else [])
    return positions, missing


def _locate_items(
    labels: Labels, items: list[object], depth: int, tupled: bool = False, scalar: bool = False
) -> tuple[list[int], list[int]]:
    if not items:
        return [], []
    try:
        keys = _key_columns(labels, items, depth, tupled, scalar)
    except _Unkeyable:
        return _locate_each(labels, items, depth, tupled)
    return labels.locate(keys)


def _missing_error(items: list[object], missing: list[int], one: bool) -> KeyError:
    if one:
        return KeyError(items[0])
    return KeyError(f"{[items[i] for i in missing]} not in index")


def _is_labels_list(key: object) -> bool:
    return isinstance(key, (list, range, set, frozenset))


def _slice_bound(labels: Labels, bound: object) -> list[Series]:
    if bound is None:
        return []
    tupled = isinstance(bound, tuple)
    depth = len(bound) if tupled else 1  # type: ignore[arg-type]
    if tupled and not 1 <= depth <= labels.depth:
        raise KeyError(bound)
    try:
        return _key_columns(labels, [bound], depth, tupled, True)
    except _Unkeyable:
        raise TypeError(f"loc: cannot slice with the label {bound!r}") from None


def _label_slice(labels: Labels, key: builtins.slice) -> Rows:
    if key.step is not None:
        raise TypeError("loc: a label slice takes no step")
    start = _slice_bound(labels, key.start)
    stop = _slice_bound(labels, key.stop)
    try:
        offset, length = labels.locate_range(start, stop)
    except KeyError as e:
        raise KeyError(f"{e}: {key.start!r}:{key.stop!r}") from None
    except ValueError as e:
        raise TypeError(f"loc: {e}") from None
    return Rows.slice(offset, length)


def _named(labels: Labels, depth: int) -> tuple[int, ...]:
    """The levels a key of ``depth`` leading levels leaves out of the result:
    none for a whole label, the leading ones for a part of it."""
    return tuple(range(depth)) if depth < labels.depth else ()


def _in_own_form(key: Series, own: DType | None) -> object:
    """``key`` as a list when its type is not the one of the index and a lookup would
    compare the two digit by digit."""
    if own is None or own in _PLAIN or _is_bool(key):
        return key
    if key.dtype in _PLAIN or own == DType.DECIMAL128:
        return key.to_list()
    if own not in _TIMES or key.dtype not in _TIMES or key.dtype == own:
        return key
    values = key.to_list()
    # A Python time holds no nanosecond.
    ticks = key.astype(DType.INT64).to_list() if unit_letters(key.time_unit) == "ns" else []
    if any(t % 1000 for t in ticks if t is not None):
        raise KeyError(f"{values} not in index")
    return values


def _label_key(key: object, own: DType | None = None, copy: bool = False) -> object:
    """A ``loc`` key with an array as a column: a mask, or labels. Labels of objects,
    and with ``own`` those of a type other than it, are a list, which takes the
    type of the labels value by value."""
    if isinstance(key, Series):
        return _in_own_form(key, own)
    if _is_numpy(key) and key.ndim != 1:
        if key.ndim:
            raise ValueError("loc: a row key has one dimension")
        return key[()]
    column = _key_column(key, copy)
    if str(getattr(key, "dtype", "")).lower() == "object":
        if column is None or not _is_bool(column):
            return list(cast("Sequence[object]", key))
    if column is None:
        return list(key) if _is_numpy(key) else key
    if own is None or _is_bool(column):
        return column
    if column.dtype.is_integer:
        return _in_own_form(column, own)
    if _is_numpy(key):
        return list(key)
    # A Python time holds no nanosecond.
    fine = column.dtype.is_temporal and unit_letters(column.time_unit) == "ns"
    if fine or (column.dtype == own and own in _ONE_FORM):
        return _in_own_form(column, own)
    return column.to_list()


def rows_by_label(labels: Labels, key: object) -> Rows:
    """``loc`` rows against the index of a frame or Series. A label (or a tuple
    naming the leading levels of a MultiIndex) or a list of them selects the
    rows that hold it, a list in its own order with a repeated label giving
    its rows again; a label slice is inclusive on both ends (binary search on
    a sorted index, else both bounds must be single labels); a Bool Series,
    list or array is a mask. A label no row holds is a ``KeyError``."""

    if isinstance(key, builtins.slice) and _is_all(key):
        return Rows.all()
    if isinstance(key, Expr):
        return Rows.masked(key)
    key = _label_key(key, labels.dtype(0))
    if isinstance(key, Series):
        if _is_bool(key):
            return Rows.masked(key)
        level = labels.level(0)
        if len(key) and level is not None and key.dtype == level.dtype:
            zones = key.dtype == DType.TIMESTAMP and bool(key.timezone) != bool(level.timezone)
            # The lookup compares a wide decimal without its scale.
            if zones or key._decimal[1] != level._decimal[1]:
                raise KeyError(f"{key.to_list()} not in index")
        positions, missing = labels.locate([key])
        if missing:
            raise KeyError(f"{key.gather(missing).to_list()} not in index")
        return Rows.take(positions, drop=_named(labels, 1))
    if isinstance(key, builtins.slice):
        return _label_slice(labels, key)
    if _is_labels_list(key):
        values = list(cast("Sequence[object]", key))
        if _bool_list(values):
            return Rows.masked(Series.from_list(values))
        tupled = (
            bool(values)
            and isinstance(values[0], tuple)
            and all(isinstance(v, tuple) for v in values)
        )
        depth = 1
        if tupled:
            depth = len(cast("tuple[object, ...]", values[0]))
            if not 1 <= depth <= labels.depth or any(
                len(cast("tuple[object, ...]", v)) != depth for v in values
            ):
                raise KeyError(f"{values} do not name the same 1 to {labels.depth} index levels")
        positions, missing = _locate_items(labels, values, depth, tupled)
        if missing:
            raise _missing_error(values, missing, False)
        return Rows.take(positions, drop=_named(labels, depth))
    if isinstance(key, tuple):
        if not 1 <= len(key) <= labels.depth or any(_is_many(k) for k in key):
            raise KeyError(key)
        positions, missing = _locate_items(labels, [key], len(key), True, True)
        depth = len(key)
    else:
        positions, missing = _locate_items(labels, [key], 1, False, True)
        depth = 1
    if missing:
        raise KeyError(key)
    return Rows.take(positions, one=depth == labels.depth, drop=_named(labels, depth))


def rows_by_level(labels: Labels, level: object, key: object) -> Rows:
    """The rows whose index level ``level`` (a position or a name) is ``key``
    (pandas ``xs(key, level=level)``)."""
    if not labels.names:
        if level not in (0, None):
            raise KeyError(f"Level {level!r} not found")
        return rows_by_label(labels, key)
    if isinstance(level, str):
        if level not in labels.names:
            raise KeyError(f"Level {level} not found")
        at = labels.names.index(level)
    else:
        at = int(cast(int, level))
        if not -len(labels.names) <= at < len(labels.names):
            raise IndexError(f"Too many levels: Index has only {len(labels.names)} levels")
        at %= len(labels.names)
    lv = labels.level(at)
    assert lv is not None
    # The hash is over the leading levels, so another level looks up through
    # a one-level view of the labels (built for this call).
    if at == 0:
        rows = rows_by_label(labels, key)
        return Rows.take(rows.positions, drop=(0,))
    if labels.frame is not None:
        found = Labels(_ext.DataFrame.with_index(labels.frame, [labels.names[at]]))
    else:
        from ._series_index import with_levels

        assert labels.series is not None
        found = Labels(with_levels(labels.series, [labels.names[at]], [lv]))
    rows = rows_by_label(found, key)
    return Rows.take(rows.positions, drop=(at,))


def columns_by_position(names: Sequence[_C], key: object) -> tuple[list[_C], bool]:
    """The ``names`` that an ``iloc`` key picks, and whether it picks one. A
    frame gives the numbers of its columns, as a name can repeat."""
    if _is_all(key):
        return list(names), False
    if isinstance(key, bool):
        raise TypeError("iloc: a bool is not a column position")
    if isinstance(key, int):
        return [names[key]], True
    if isinstance(key, str):
        raise TypeError("iloc: columns are selected by position; use loc for names")
    if isinstance(key, builtins.slice):
        return list(names[key]), False
    if isinstance(key, (list, tuple, range)):
        return [names[int(k)] for k in key], False
    raise TypeError(f"iloc: cannot select columns with {type(key).__name__}")


def places_by_name(names: list[str], key: object) -> tuple[list[int], bool]:
    """As :func:`columns_by_name`, the numbers of the columns: a list or a slice
    takes each column of a repeated name, a name the first."""
    if _is_all(key):
        return list(range(len(names))), False
    if isinstance(key, builtins.slice) and key.stop is not None:
        columns_by_name(names, key)
        lo = 0 if key.start is None else names.index(key.start)
        return list(range(lo, len(names) - names[::-1].index(key.stop))), False
    picked, one = columns_by_name(names, key)
    if one:
        return [names.index(picked[0])], True
    if isinstance(key, builtins.slice):
        return list(range(len(names) - len(picked), len(names))), False
    places: dict[str, list[int]] = {}
    for i, name in enumerate(names):
        places.setdefault(name, []).append(i)
    return [i for name in picked for i in places[name]], False


def columns_by_name(names: list[str], key: object, new_ok: bool = False) -> tuple[list[str], bool]:
    if _is_all(key):
        return list(names), False
    if isinstance(key, str):
        if key not in names and not new_ok:
            raise KeyError(f"loc: no column named {key!r}")
        return [key], True
    if isinstance(key, builtins.slice):
        start: Any = key.start
        stop: Any = key.stop
        lo = 0 if start is None else names.index(start)
        hi = len(names) - 1 if stop is None else names.index(stop)
        return list(names[lo : hi + 1]), False
    if isinstance(key, (list, tuple)):
        out = [str(k) for k in key]
        for k in out:
            if k not in names and not new_ok:
                raise KeyError(f"loc: no column named {k!r}")
        return out, False
    raise TypeError(f"loc: cannot select columns with {type(key).__name__}")


def _is_plain_label(value: object) -> bool:
    numpy = sys.modules.get("numpy")
    if numpy is not None and isinstance(value, numpy.generic):
        value = value.item()
    return isinstance(value, (int, float, str)) and not isinstance(value, bool)


def _split(key: object, levels: int = 1, names: Sequence[str] = ()) -> tuple[object, object]:
    """``[rows]`` or ``[rows, columns]``. On a several-column index a tuple
    of plain labels whose second item is not a column name is one row label
    (pandas reads ``loc[(a, b)]`` the same way); ``loc[(a, b), :]`` is the
    unambiguous spelling."""
    if isinstance(key, tuple):
        if (
            levels > 1
            and 1 <= len(key) <= levels
            and all(_is_plain_label(k) for k in key)
            and (len(key) == 1 or key[1] not in names)
        ):
            return key, None
        if len(key) != 2:
            raise TypeError("indexer takes [rows] or [rows, columns]")
        return key[0], key[1]
    return key, None


# ---- eager --------------------------------------------------------------------


def _eager_mask(df: DataFrame, mask: object) -> Series:
    if isinstance(mask, Expr):
        return mask.apply(df)
    assert isinstance(mask, Series)
    return mask


def _apply_rows(df: DataFrame, rows: Rows) -> DataFrame:
    if rows.kind == "all":
        return df
    if rows.kind == "slice":
        if rows.offset == 0:
            return df.slice(rows.offset, rows.length)
        return df._selecting(lambda f: f.slice(rows.offset, rows.length), True)
    if rows.kind == "take":
        return df.take(rows.positions)
    return df._masked(_eager_mask(df, rows.mask))


def _mask_of(df: DataFrame, rows: Rows) -> Series | None:
    """The full-length Bool mask a selection names, or None for every row."""
    if rows.kind == "all":
        return None
    n = len(df)
    if rows.kind == "slice":
        return Series.from_list(list(range(n))).is_between(
            rows.offset, rows.offset + rows.length - 1
        )
    if rows.kind == "take":
        return Series.from_list(list(range(n))).is_in(rows.positions)
    mask = _eager_mask(df, rows.mask)
    if len(mask) != n:
        raise ValueError(f"mask has {len(mask)} rows; the frame has {n}")
    return mask


# The types that hold the same values, so a cast between them keeps each one.
_KINDS = (
    frozenset({DType.STRING, DType.LARGE_STRING}),
    frozenset({DType.BINARY, DType.LARGE_BINARY}),
    frozenset({DType.LIST, DType.LARGE_LIST, DType.FIXED_SIZE_LIST}),
)
_TIMES = frozenset({DType.TIME32, DType.TIME64})
_SPANS = frozenset({DType.TIMESTAMP, DType.DURATION})
# The types whose Python values are exact, also those that differ in a scale.
_EXACT = frozenset(
    {DType.DATE32, DType.DATE64, DType.DECIMAL128, DType.DECIMAL256, DType.FIXED_SIZE_BINARY}
)
# The types whose columns can differ in more than the type: a unit, a zone, a
# scale, a width, an item or the fields.
_WITH_PARTS = _SPANS | _TIMES | _EXACT | _KINDS[2] | {DType.STRUCT, DType.MAP}


def _fill(value: object, n: int, like: Series) -> Series:
    """``value`` repeated ``n`` times as a Series of ``like``'s full type: its
    time unit, zone, decimal precision and scale, item type and fields."""
    if is_na(value):
        return like._nulls_like(n)
    try:
        return _repeat(_typed([value], like), n)
    except TypeError as e:
        column = like.dtype.name.lower()
        raise TypeError(f"cannot assign {value!r} to a {column} column: {e}") from None


def _repeat(one: Series, n: int) -> Series:
    """The one row of ``one``, ``n`` times."""
    return one if n == 1 else one.gather(_ext._series_nulls(int(DType.INT64), n).fill_null(0))


def _broadcast(value: object, n: int, like: Series | None) -> Series:
    """``value`` as an n-row Series of ``like``'s type (or the value's own)."""
    if isinstance(value, Series):
        if len(value) != n:
            raise ValueError(f"value has {len(value)} rows; the frame has {n}")
        return value
    if like is not None:
        return _fill(value, n, like)
    if n == 0:
        # The value's own type, as on a frame with rows; no rows has no type.
        return Series.from_list([value]).head(0)
    return Series.from_list([value] * n)


# A column as it is, or the value of every row.
_ONE_COLUMN = (Series, str, int, float)


def assigned(value: object) -> object:
    """``value`` as an assignment takes it: a Series when it holds one value for
    each row (see :func:`_column_of`), in memory that no later write to ``value``
    changes, else the one value that every row gets."""
    if value is None or isinstance(value, _ONE_COLUMN):
        return value
    if isinstance(value, (set, frozenset)):
        raise TypeError("a set has no order; assign a list of its values")
    if hasattr(type(value), "columns"):
        raise TypeError(f"cannot assign a {type(value).__name__} to one column")
    if _is_numpy(value):
        if value.ndim == 0:
            return value[()]
        if value.ndim > 2 or (value.ndim == 2 and value.shape[1] != 1):
            raise ValueError(f"cannot assign an array of shape {value.shape} to one column")
        # An array of one column gives its values, as pandas.
        value = value.reshape(len(value))
    column = _column_of(value, copy=True)
    return value if column is None else column


_LISTS = _KINDS[2]


def _in_cells(value: object, existing: Series | None, mask: Series | None, count: int) -> object:
    """:func:`assigned` for a write to the ``count`` rows of the column ``existing``
    that ``mask`` marks. An array of plain values is one item of a list column, so
    each row gets it whole; a list holds one item for each row."""
    if existing is None or value is None or isinstance(value, _ONE_COLUMN):
        return assigned(value)
    items = raw_items(value)
    if items is None and existing.dtype not in _LISTS:
        return assigned(value)
    if items is not None:
        lists = isinstance(value, (list, tuple)) or existing.dtype not in _LISTS
        if not lists and not all(is_na(v) or _is_row(v) for v in items):
            return value
        if mask is not None and _is_whole(len(items), count, len(mask)):
            # A value outside the rows is not written, so it need not fit.
            items = [v if hit else None for v, hit in zip(items, mask.to_list())]
        return _typed(items, existing)
    try:
        column = assigned(value)
    except (TypeError, ValueError):
        return value
    return column if isinstance(column, Series) and column.dtype in _LISTS else value


_NO_ROW = (str, bytes, bytearray, dict, set, frozenset, Series)


def _is_row(value: object) -> bool:
    """Whether ``value`` can be the one item of a list column."""
    return hasattr(value, "__len__") and not isinstance(value, _NO_ROW)


def _in_column(value: object, existing: Series | None) -> object:
    """:func:`assigned` for a write to every row, in the type of ``value``; in that
    of the column ``existing`` for Python values whose own type rounds an integer."""
    column = assigned(value)
    if existing is None or column is value or not isinstance(column, Series):
        return column
    return _typed(raw_items(value) or [], existing) if rounds(value, column, column) else column


def _selected(rows: Rows, mask: Series | None, n: int) -> int:
    """The number of values that a write to ``rows`` takes: a row picked twice
    takes two, as pandas."""
    if rows.kind == "take":
        return len(rows.positions)
    return n if mask is None else cast("Series[bool]", mask).sum()


def _is_whole(size: int, count: int, n: int) -> bool:
    """Whether ``size`` values are one for each of the ``n`` rows of the frame, not
    one for each of the ``count`` selected. ``ValueError`` when they are neither."""
    if size not in (count, n):
        raise ValueError(f"value has {size} rows; the selection has {count}")
    return size != count


def _spread(value: Series, rows: Rows, mask: Series, count: int, n: int) -> Series:
    """``value``, which has a row for each of the ``count`` selected in the order of the
    selection, with each at its place among the ``n`` rows of the frame. A
    ``value`` of ``n`` rows is at its places already."""
    if _is_whole(len(value), count, n):
        return value
    if rows.kind == "take":
        at = [-1] * n
        for i, place in enumerate(rows.positions):
            at[place] = i
        return value.gather(at)
    if len(value) == n:
        return value
    hit = mask.fill_null(False)
    return value.gather((hit.cast(DType.INT64).cum_sum() - 1).where(hit, -1))


def _typed(values: Sequence[object], like: Series) -> Series:
    """The Python ``values`` as a column of the full type of ``like``, by the rule
    of :func:`_in_type_of` for each of them, at any depth of a list or a dict.
    ``None``, ``pd.NA`` and ``NaT`` are null, but ``NaT`` is no number, and a NaN is
    null where the type has none."""
    try:
        built = Series.from_list(values)
        if (len(values) == 1 and not built.num_children()) or not rounds(values, built, like):
            return _in_type_of(built, like)
    except (TypeError, ValueError, OverflowError):
        # A mix of types, or a value that does not fit: each type on its own.
        pass
    return _typed_by_kind(values, like)


def _typed_by_kind(values: Sequence[object], like: Series) -> Series:
    """:func:`_typed` with a column for each Python type in ``values``."""
    column = like.dtype
    number = is_number(column) or column == DType.BOOL
    if number and any(map(is_nat, values)):
        raise TypeError("NaT is no number")
    gone = _is_gap if number or column in _KINDS[0] or column in _KINDS[1] else missing
    values = [None if gone(v) else v for v in values]
    try:
        if column in (DType.LIST, DType.LARGE_LIST):
            if not all(v is None or _is_row(v) for v in values):
                raise TypeError("a value is not a list")
            return list_like(values, like, _typed)
        if column == DType.STRUCT:
            return _structs(values, like)
        exact = {int, decimal.Decimal, type(None)}
        if column == DType.DECIMAL128 and exact.issuperset(map(type, values)):
            return values_like(values, like)
        nulls = like._nulls_like(len(values))
        return by_type(values, nulls, lambda part: _in_type_of(part, like))
    except (ValueError, OverflowError) as e:
        raise TypeError(str(e)) from None


def _is_gap(value: object) -> bool:
    """Whether ``value`` is ``None``, ``pd.NA`` or ``NaT``."""
    return is_na(value) or is_nat(value)


# A value of each type that the native build gives a column of Python values.
_SAMPLES: dict[DType, object] = {
    DType.BOOL: False,
    DType.INT64: 0,
    DType.FLOAT64: 0.0,
    DType.STRING: "",
    DType.BINARY: b"",
    DType.DATE32: datetime.date(1970, 1, 1),
    DType.TIME64: datetime.time(),
    DType.DURATION: datetime.timedelta(),
}


def _structs(values: Sequence[object], like: Series) -> Series:
    """``values``, dicts or None, as a column of the struct type of ``like``; a key
    that is missing is null. ``TypeError`` for a field of a type that Python
    values do not give, as nothing else builds a struct column."""
    given = [v for v in values if v is not None]
    if not given:
        return like._nulls_like(len(values))
    if not all(isinstance(v, dict) for v in given):
        raise TypeError("a value is not a dict")
    dicts = cast("list[dict[str, object]]", given)
    children = _fields(like)
    unknown = {name for v in dicts for name in v if name not in children}
    if unknown:
        raise TypeError(
            f"the struct type has the fields {list(children)}, not {sorted(map(str, unknown))}"
        )
    fields = [
        _typed([v.get(name) for v in dicts], child).to_list() for name, child in children.items()
    ]
    # The first row gives each field its type, also one with only nulls.
    rows = [_sample(like), *(dict(zip(children, v)) for v in zip(*fields))]
    built = Series.from_list(rows)
    if not _same_type(built, like):
        raise TypeError("no build of a struct column with these field types from Python values")
    at = iter(range(1, len(rows)))
    return built.gather([-1 if v is None else next(at) for v in values])


def _fields(like: Series) -> dict[str, Series]:
    """The fields of a struct column by name; an unnest is what tells the names."""
    one = _ext._series_list_of(like.head(0), cast("Series[int]", Series.from_list([0])))
    opened = _ext.DataFrame.unnest(_ext._dataframe_from_columns(["s"], [one]), "s", True)
    return {name: like.child(i) for i, name in enumerate(opened._names())}


def _sample(like: Series) -> object:
    """A value that gives a column of Python values the type of ``like``, None when
    there is none."""
    if like.dtype == DType.LIST:
        return [_sample(like.child(0))]
    if like.dtype == DType.STRUCT:
        return {name: _sample(child) for name, child in _fields(like).items()}
    if like.dtype == DType.TIMESTAMP:
        return temporal_from_values([0], like.dtype, "us", like.timezone).item(0)
    return _SAMPLES.get(like.dtype)


def _same_type(a: Series, b: Series) -> bool:
    """Whether two columns have one full type, the parts of :data:`_WITH_PARTS` too."""
    if a.dtype != b.dtype or a.dtype not in _WITH_PARTS:
        return a.dtype == b.dtype
    if a.dtype in _SPANS:
        return a.time_unit == b.time_unit and a.timezone == b.timezone
    if a.dtype in (DType.LIST, DType.LARGE_LIST):
        return _same_type(a.child(0), b.child(0))
    # The native check below does not see the items of lists that are empty.
    count = a.num_children()
    if count != b.num_children() or not all(
        _same_type(a.child(i), b.child(i)) for i in range(count)
    ):
        return False
    none = a._nulls_like(0)
    try:
        none.where(none.is_null(), b._nulls_like(0))
    except ValueError:
        return False
    return True


def _in_type_of(new: Series, existing: Series) -> Series:
    """``new`` in the full type of ``existing``, each value as it was, also those
    inside a list; only a float may be rounded to a smaller float. ``TypeError``
    for any other value: a number out of the range, a fraction, NaN or infinity
    for an integer, an integer whose digits a float does not hold, a time that is
    finer than the unit, or a value of another kind."""
    own, column = new.dtype, existing.dtype
    if own == column and (own not in _WITH_PARTS or _same_type(new, existing)):
        return new
    if new.null_count == len(new):
        if len(new) and own in _SPANS and (is_number(column) or column == DType.BOOL):
            raise TypeError("NaT is no number")
        return existing._nulls_like(len(new))
    if own in _SPANS and own == column:
        _check_zone(new, existing)
        out = _in_unit(new, existing)
    elif is_number(own) and is_number(column):
        out = in_number(new, column)
    elif own in _TIMES and column in _TIMES:
        out = _in_time_of_day(new, existing)
    elif own in _LISTS and column in (DType.LIST, DType.LARGE_LIST):
        out = _in_items(new, existing)
    elif any(own in kind and column in kind for kind in _KINDS[:2]):
        out = new.astype(column)
    elif _by_value(own, existing):
        try:
            out = values_like(new.to_list(), existing)
        except (TypeError, ValueError, OverflowError):
            out = None
    else:
        raise TypeError(
            f"the values do not fit: cannot cast {own.name.lower()} to {column.name.lower()}"
        )
    if out is None:
        raise TypeError(f"the values do not fit the {column.name.lower()} type")
    return out


def _in_items(new: Series, existing: Series) -> Series:
    """The lists of ``new`` with their items in the type of those of ``existing``."""
    present = new.is_not_null() if new.null_count else None
    # The child can hold items under a null list, and those of rows that a slice left out.
    if new.dtype == DType.FIXED_SIZE_LIST:
        items = (new if present is None else new.filter(present)).child(0)
        sizes = new.is_not_null().astype(DType.INT64) * new._fixed_size
    else:
        sizes = new.list.len().fill_null(0).astype(DType.INT64)
        items = new.filter(sizes > 0).explode()
    return list_of(_in_type_of(items, existing.child(0)), sizes.cum_sum(), present, existing)


def _by_value(own: DType, existing: Series) -> bool:
    """Whether Python values carry ``own`` to the type of ``existing`` with no
    loss, for the types that have no exact cast."""
    column = existing.dtype
    if own in (DType.DATE32, DType.DATE64) and column == DType.TIMESTAMP:
        return not existing.timezone
    if own.is_integer:
        return column == DType.DECIMAL128
    return column in _EXACT and (own in _EXACT or own == DType.BINARY)


def _check_zone(new: Series, existing: Series) -> None:
    """``TypeError`` when only one of two columns of times has a zone."""
    if bool(new.timezone) == bool(existing.timezone):
        return
    names = [f"in {s.timezone}" if s.timezone else "with no zone" for s in (new, existing)]
    raise TypeError(f"times {names[0]} do not fit a column of times {names[1]}")


def _in_unit(new: Series, existing: Series) -> Series | None:
    """The times or spans of ``new`` in the unit and the zone of ``existing``,
    the same instants; None when a value is finer or too large."""
    out = new
    if new.time_unit != existing.time_unit:
        try:
            out = new.dt.as_unit(unit_letters(existing.time_unit))
            back = out.dt.as_unit(unit_letters(new.time_unit))
        except ValueError:
            return None
        if not back.equals(new):
            return None
    return out if out.timezone == existing.timezone else out.with_timezone(existing.timezone)


def _in_time_of_day(new: Series, existing: Series) -> Series | None:
    """The times of day of ``new`` in the type and the unit of ``existing``;
    None when a value is finer."""
    if new.dtype == existing.dtype and new.time_unit == existing.time_unit:
        return new
    nanos = new.astype(DType.INT64) * UNIT_NS[unit_letters(new.time_unit)]
    tick = UNIT_NS[unit_letters(existing.time_unit)]
    ticks = nanos // tick
    if not (ticks * tick == nanos).all():
        return None
    width = DType.INT32 if existing.dtype == DType.TIME32 else DType.INT64
    return _ext._series_retype(ticks.astype(width), int(existing.dtype), existing.time_unit)


def _per_column(value: object, targets: int) -> list[Series | list[object]] | None:
    """The columns of a frame, the Series of a non-empty list or tuple of
    Series, or the columns of a 2-D array or of a list of rows for more than one
    target: one per target column, by position, a list where the items can be of
    several types. None for any other value."""
    from ._dataframe import DataFrame

    if isinstance(value, DataFrame):
        return [column for _, column in value.items()]
    if isinstance(value, (list, tuple)) and value:
        if all(isinstance(v, Series) for v in value):
            return list(value)
        if targets > 1 and all(_is_series(v, "pandas", "polars") for v in value):
            return list(value)
        arrays = [v for v in value if _is_numpy(v)] if targets > 1 else []
        if any(v.ndim > 1 for v in arrays):
            raise ValueError("assign: an array in a list has one dimension, or none")
        if targets > 1 and all(
            isinstance(v, (list, tuple)) or (_is_numpy(v) and v.ndim == 1) for v in value
        ):
            widths = {len(row) for row in value}
            if len(widths) > 1:
                raise ValueError(f"assign: the rows have different lengths: {sorted(widths)}")
            if not all(_is_numpy(row) and row.dtype == value[0].dtype for row in value):
                return [list(column) for column in zip(*value)]
            # The stack of numpy itself drops the mask of a masked array.
            value = sys.modules["numpy"].ma.stack(value)
    if targets > 1 and _is_numpy(value) and value.ndim == 2:
        if value.dtype == object:
            return [raw_items(value[:, i]) or [] for i in range(value.shape[1])]
        return [Series.from_numpy(value[:, i].copy()) for i in range(value.shape[1])]
    return None


@dataclass(frozen=True)
class _Same:
    """The value of every row: a column of one row, or a list, an array or a
    dict that is one cell."""

    value: object

    def row(self, like: Series | None) -> Series:
        """The value as one row, in the type of ``like`` when it is given."""
        if not isinstance(self.value, Series):
            return Series.from_list([self.value]) if like is None else _typed([self.value], like)
        return self.value if like is None else _in_type_of(self.value, like)


def _items(value: object) -> list[object] | None:
    """The items of a list or a tuple, or those of a 1-D array or a column, each
    of them a column of one row, which keeps its type. None for one value."""
    listed = raw_items(value)
    if listed is not None:
        # A list, an array or a dict in it is one cell, not one item for each row.
        return [
            v[()]
            if _is_numpy(v) and v.ndim == 0
            else _Same(v)
            if isinstance(v, dict) or _is_row(v)
            else v
            for v in listed
        ]
    column = assigned(value)
    if not isinstance(column, Series):
        return None
    # A slice of a list or a struct column has no native form.
    return [_Same(column.gather([i])) for i in range(len(column))]


def _check_per_column(
    columns: Sequence[str],
    series: Sequence[Series | list[object]],
    n: int,
    rows: Rows,
    mask: Series | None,
) -> None:
    """The counts and row counts of a multi-column assignment, before any write."""
    if len(columns) != len(series):
        raise ValueError(
            f"assign: {len(columns)} target columns but the value has {len(series)} columns"
        )
    selected = _selected(rows, mask, n)
    for name, s in zip(columns, series):
        if len(s) != n and len(s) != selected:
            what = "the frame has" if mask is None else "the selection has"
            raise ValueError(f"assign: column {name!r} gets {len(s)} rows; {what} {selected}")


def _by_name(
    columns: Sequence[str | int], value: object, df: DataFrame | None = None
) -> list[tuple[Sequence[str | int], object]]:
    """The writes that ``value`` holds: one for each name of a mapping, else
    ``value`` for ``columns``. A mapping inside it is the value of a struct
    column, and so is ``value`` for one struct column of ``df``."""
    if not isinstance(value, dict):
        return [(columns, value)]
    if df is not None and len(columns) == 1 and _is_struct(df, columns[0]):
        return [(columns, _Same(value))]
    cells = df is not None
    return [([str(k)], _Same(v) if cells and isinstance(v, dict) else v) for k, v in value.items()]


def _is_struct(df: DataFrame, key: str | int) -> bool:
    """Whether ``key``, a name or a number, is a struct column of ``df``."""
    if isinstance(key, int):
        return _ext.DataFrame._data_column(df, key).dtype == DType.STRUCT
    places = _ext.DataFrame._data_places(df, key)
    return bool(places) and _is_struct(df, places[0])


def _for_each(
    df: DataFrame,
    rows: Rows,
    mask: Series | None,
    n: int | None,
    columns: Sequence[str | int],
    value: object,
    one_for_all: bool,
) -> list[tuple[str | int, object]]:
    """What each of ``columns`` gets of ``value``, the counts checked."""
    if isinstance(value, _ONE_COLUMN):
        return [(key, value) for key in columns]
    placed: list[str | int] = []
    for key in columns:
        at = _ext.DataFrame._data_places(df, key) if isinstance(key, str) else [key]
        placed += at or [key]
    per_column = _per_column(value, len(placed))
    # A Series is one column of values, also one of pandas or polars.
    each = None
    if per_column is None and len(placed) > 1 and not _is_series(value, "pandas", "polars"):
        each = _items(value)
    # One name of several columns can still get one value for each row.
    if each is not None and one_for_all and len(each) == 1:
        each *= len(placed)
    if per_column is None and (each is None or (len(columns) == 1 and len(each) != len(placed))):
        return [(key, value) for key in columns]
    if per_column is not None:
        names = [df.columns[key] if isinstance(key, int) else key for key in placed]
        count = len(per_column[0]) if n is None and per_column else len(df)
        _check_per_column(names, per_column, count, rows, mask)
        return list(zip(placed, per_column))
    assert each is not None
    if len(each) != len(placed):
        raise ValueError(
            f"assign: {len(placed)} target columns but the value has {len(each)} values"
        )
    return list(zip(placed, each))


def assign_rows(
    df: DataFrame,
    rows: Rows,
    columns: Sequence[str | int],
    value: object,
    one_for_all: bool = True,
) -> None:
    """``df.loc[rows, columns] = value``: each column rebuilt where the rows
    select, then the handle rebound to the new frame once, so an error leaves
    it as it was. A mapping writes each name it has. A frame, a list of Series or
    a 2-D array gives each target column the value at the same position, and so
    does a list or a 1-D array for more than one target. With ``one_for_all`` a
    list of one value gives it to each of them. A name writes each column of
    that name, a number the one column of ``df.columns``. A frame with no
    columns takes its rows from the value."""
    n: int | None = len(df)
    mask = _mask_of(df, rows)
    if n == 0 and mask is None and not df._names() and not df.index_names():
        n = None
    writes = [
        write
        for some, v in _by_name(columns, value, df)
        for write in _for_each(df, rows, mask, n, some, v, one_for_all)
    ]
    native: DataFrame = df
    names = []
    for key, given in writes:
        if isinstance(key, str):
            name, places = key, _ext.DataFrame._data_places(native, key)
        else:
            name, places = native.columns[key], [key]
        names.append(name)
        held = {at: _ext.DataFrame._data_column(native, at) for at in places}
        native = native._replaced(
            {at: _written(given, rows, mask, n, name, c) for at, c in held.items()}
        )
        if not places:
            native = native._appended(name, _written(given, rows, mask, n, name, None))
        if n is None:
            n = len(native)
    if writes:
        rebind(df, native, names)


def _written(
    value: object,
    rows: Rows,
    mask: Series | None,
    n: int | None,
    name: str,
    existing: Series | None,
) -> Series:
    """The column ``name`` after ``value`` is written on ``rows``, which
    ``mask`` marks. With no row count ``n`` the values give it."""
    if isinstance(value, _Same):
        try:
            new = _repeat(value.row(existing), n or 0)
        except (TypeError, ValueError) as e:
            raise TypeError(f"cannot assign to column {name!r}: {e}") from None
        return new if mask is None else _on_rows(existing, mask, new, name)
    try:
        if mask is None:
            value = _in_column(value, existing)
        else:
            one = value is None or isinstance(value, (str, int, float))
            count = 0 if one else _selected(rows, mask, len(mask))
            try:
                value = _in_cells(value, existing, mask, count)
            except TypeError as e:
                raise TypeError(f"cannot assign to column {name!r}: {e}") from None
            if isinstance(value, Series):
                value = _spread(drop_levels(value), rows, mask, count, len(mask))
                if count == 0 and existing is not None:
                    return existing
        if n is None:
            n = len(value) if isinstance(value, Series) else 0
        new = _broadcast(value, n, existing)
    except (MemoryError, OSError):
        raise
    except Exception as e:
        if type(e) in (TypeError, ValueError):
            raise
        # A conversion error: the value does not fit the column.
        raise TypeError(f"cannot assign {value!r} to column {name!r}: {e}") from None
    if mask is None:
        return new
    if existing is not None:
        if not _same_type(new, existing):
            # A value outside the rows is not written, so it need not fit.
            new = _on_rows(None, mask, new, name)
        try:
            new = _in_type_of(new, existing)
        except TypeError as e:
            raise TypeError(f"cannot assign to column {name!r}: {e}") from None
    return _on_rows(existing, mask, new, name)


def _on_rows(existing: Series | None, mask: Series, new: Series, name: str) -> Series:
    """The column ``name`` with the values of ``new`` where ``mask`` holds, and
    those of ``existing``, or null, elsewhere."""
    hit = mask.fill_null(False)
    if existing is None:
        return _fill(None, len(new), new).mask(hit, new)
    try:
        return existing.mask(hit, new)
    except ValueError:
        # One type with another width or type of item.
        raise TypeError(
            f"cannot assign to column {name!r}: the values do not fit the parameters of "
            f"its {existing.dtype.name.lower()} type"
        ) from None


def rebind(df: DataFrame, new: _ext.DataFrame, written: Sequence[str] = ()) -> None:
    """Point the handle ``df`` at the frame ``new``. The frame changed, so the
    table header a read gave it no longer describes it; the kinds pandas held
    the columns with, which the header and the marks hold, stay as marks, those
    of the columns ``written`` for a number."""
    from ._dataframe import _pandas_marks, _written_marks

    marks = _pandas_marks(df)
    _ext.DataFrame._replace(df, new)
    if hasattr(df, "_table_header"):
        del df._table_header
    if marks:
        df._marks = _written_marks(marks, df, written)
    elif hasattr(df, "_marks"):
        del df._marks


def _column_at(df: DataFrame, place: int) -> Series:
    """The column number ``place`` of ``df.columns``; read by name when the name
    is its own, which keeps the kind pandas held it with."""
    names = df.columns
    if names.count(names[place]) == 1:
        return df[names[place]]
    return _ext.DataFrame._data_column(df, place)


class ILoc:
    """``df.iloc``: rows and columns by position."""

    __slots__ = ("_df",)

    def __init__(self, df: DataFrame) -> None:
        self._df = df

    def _read(self, key: object) -> tuple[DataFrame, list[int], object, bool, bool]:
        df = self._df
        rk, ck = _split(key)
        rows, one_row = rows_by_position(len(df), rk)
        cols, one_col = columns_by_position(range(len(df.columns)), ck)
        return _apply_rows(df, rows), cols, ck, one_row, one_col

    def frame(self, key: object) -> DataFrame:
        """The rows and columns of ``key`` as a frame, whatever their number:
        what a plan, which is always a frame, gives for the key."""
        out, cols, ck, _, _ = self._read(key)
        return out._columns_at(cols) if ck is not None else out

    def __getitem__(self, key: object) -> object:
        out, cols, ck, one_row, one_col = self._read(key)
        if one_row and one_col:
            return _column_at(out, cols[0]).item(0)
        if one_row:
            names = out.columns
            return Row.of([names[c] for c in cols], [_column_at(out, c).item(0) for c in cols])
        if one_col:
            return _column_at(out, cols[0])
        return out._columns_at(cols) if ck is not None else out

    def __setitem__(self, key: object, value: FrameData) -> None:
        df = self._df
        rk, ck = _split(key)
        rows, _ = rows_by_position(len(df), rk)
        cols, _ = columns_by_position(range(len(df.columns)), ck)
        assign_rows(df, rows, cols, value)


def drop_index_levels(out: DataFrame, names: list[str], drop: tuple[int, ...]) -> DataFrame:
    """``out`` without the index levels ``drop`` (positions in ``names``): the
    levels leave the frame, the others stay its index."""
    if not drop:
        return out
    return out._keep_levels([i for i in range(len(names)) if i not in drop])


class Loc:
    """``df.loc``: rows by index label (or a mask), columns by name."""

    __slots__ = ("_df",)

    def __init__(self, df: DataFrame) -> None:
        self._df = df

    def _rows(self, key: object) -> tuple[Rows, object, Labels]:
        df = self._df
        labels = Labels(df)
        rk, ck = _split(key, labels.depth, df.columns)
        return rows_by_label(labels, rk), ck, labels

    def _read(self, key: object) -> tuple[DataFrame, list[int], object, object, Rows, bool]:
        df = self._df
        labels = Labels(df)
        rk, ck = _split(key, labels.depth, df.columns)
        rows = rows_by_label(labels, rk)
        cols, one_col = places_by_name(df.columns, ck)
        out = drop_index_levels(_apply_rows(df, rows), labels.names, rows.drop)
        return out, cols, ck, rk, rows, one_col

    def frame(self, key: object) -> DataFrame:
        """The rows and columns of ``key`` as a frame, whatever their number:
        what a plan, which is always a frame, gives for the key."""
        out, cols, ck, _, _, _ = self._read(key)
        return out._columns_at(cols) if ck is not None else out

    def __getitem__(self, key: object) -> object:
        out, cols, ck, rk, rows, one_col = self._read(key)
        # A label that one row holds reads as pandas does: a value for a
        # column, a Series over the columns for the row. A repeated label
        # gives its rows.
        if rows.one and len(out) == 1:
            if one_col:
                return _column_at(out, cols[0]).item(0)
            return _row_series(out, cols, rk)
        if one_col:
            return _column_at(out, cols[0])
        return out._columns_at(cols) if ck is not None else out

    def __setitem__(self, key: object, value: FrameData) -> None:
        df = self._df
        try:
            rows, ck, _ = self._rows(key)
        except KeyError:
            label, ck = _split(key, Labels(df).depth, df.columns)
            if not _is_one_label(label, Labels(df).depth):
                raise
            places, _ = places_by_name(df.columns, [ck] if isinstance(ck, str) else ck)
            enlarge(df, label, places, value)
            return
        cols: Sequence[str | int]
        if _is_all(ck) or isinstance(ck, builtins.slice):
            cols, _ = places_by_name(df.columns, ck)
        else:
            cols, _ = columns_by_name(df.columns, ck, new_ok=True)
        assign_rows(df, rows, cols, value)


def _row_series(out: DataFrame, places: list[int], label: object) -> Series | Row:
    """The one row of ``out`` as a Series of its values under the column names
    (the pandas row of ``loc``), named by the label when that is text. A row
    whose columns share no type has no Series in this engine (no object
    dtype) and comes back as a :class:`Row`."""
    from ._series_index import default_name, with_levels

    shown = out.columns
    cols = [shown[i] for i in places]
    values = [_column_at(out, i).item(0) for i in places]
    try:
        row = Series.from_list(values)
    except ValueError:
        return Row.of(cols, values)
    named = with_levels(row, [default_name(0)], [Series.from_list(cols)])
    return named.rename(label if isinstance(label, str) else None)


def _is_many(key: object) -> bool:
    return hasattr(key, "__len__") and not isinstance(key, (str, bytes))


def _is_one_label(key: object, depth: int) -> bool:
    """Whether ``key`` names one whole row label: a value, or a tuple with a
    value for every index level."""
    if isinstance(key, tuple):
        return len(key) == depth and not any(
            _is_many(k) or isinstance(k, builtins.slice) for k in key
        )
    return depth == 1 and not _is_many(key) and not isinstance(key, (Expr, builtins.slice))


def _row_values(
    names: list[str], places: list[int], value: object, whole: bool
) -> dict[int, object]:
    """What each of the columns at ``places`` in ``names`` gets of the ``value``
    of a new row: a mapping by name, a list or an array by position, any other
    value for all of them, and with ``whole`` an array too."""
    columns = [names[i] for i in places]
    if isinstance(value, Row) and list(value) == columns:
        value = list(value.values())
    if isinstance(value, dict) or isinstance(value, Row):
        unknown = [str(n) for n in value if n not in columns]
        if unknown:
            raise KeyError(f"{unknown} are not among the columns {columns}")
        return {i: value[names[i]] for i in places if names[i] in value}
    items = None if whole and not isinstance(value, (list, tuple, Series)) else _items(value)
    if items is None:
        return dict.fromkeys(places, value)
    if len(items) != len(columns):
        raise ValueError(
            f"cannot set a row with mismatched columns: {len(items)} values "
            f"for {len(columns)} columns"
        )
    return dict(zip(places, items))


def _cell(value: object, like: Series, name: str) -> Series:
    """``value`` as the one row that a new row adds to the column ``name``."""
    try:
        if isinstance(value, _Same):
            return value.row(like)
        if isinstance(value, dict):
            return _typed([value], like)
        if like.dtype in _LISTS and isinstance(value, (list, tuple)):
            try:
                return _typed([value], like)
            except TypeError:
                # A list with the list of the one row.
                pass
        cells = _in_cells(value, like, None, 1)
        return _in_type_of(drop_levels(_broadcast(cells, 1, like)), like)
    except TypeError as e:
        raise TypeError(f"cannot assign to column {name!r}: {e}") from None


def enlarge(df: DataFrame, label: object, columns: list[int], value: object) -> None:
    """``df.loc[label, columns] = value``, the columns by their number, for a label the index does not have
    (pandas' setting with enlargement): one row at the end, the label in the
    index columns, ``value`` in ``columns`` and null in the rest. A frame with
    no index is labelled by its positions first, so the label must fit an
    Int64. The handle is rebound to the new frame."""
    base = df._labelled()
    names, levels, data, places = base._apart()
    shown = data._names()
    one = _ext.DataFrame._data_column(data, columns[0]).dtype if len(columns) == 1 else None
    cell = one == DType.STRUCT and isinstance(value, dict)
    given = {columns[0]: value} if cell else _row_values(shown, columns, value, one in _LISTS)
    parts = list(label) if isinstance(label, tuple) else [label]
    labels: list[Series] = []
    for part, level in zip(parts, levels):
        try:
            labels.append(_broadcast(part, 1, level))
        except (TypeError, ValueError) as e:
            raise TypeError(
                f"cannot add the label {label!r} to an index of "
                f"{level.dtype.name.lower()} values: {e}"
            ) from None
    cells = [
        _cell(given.get(i), _ext.DataFrame._data_column(data, i), name)
        for i, name in enumerate(shown)
    ]
    row = frame_under(_ext._dataframe_from_columns(shown, cells), names, labels, places)
    joined = _ext.DataFrame.concat(base, row)
    rebind(df, joined)


_IMMUTABLE = "a Series is immutable; assign through df.loc[rows, column] = value"
_VALUE = "__dftu_value__"


def set_series_label(s: Series, key: object, value: object) -> None:
    """``s[label] = value`` and ``s.loc[label] = value``: for a label the
    Series does not have, one row added at the end (pandas' setting with
    enlargement) and the handle rebound to the longer column. A label it has
    is a ``TypeError``: a Series holds its values."""
    from ._series_index import to_frame

    labels = Labels(s)
    if not _is_one_label(key, labels.depth):
        raise TypeError(_IMMUTABLE)
    try:
        rows_by_label(labels, key)
    except KeyError:
        pass
    else:
        raise TypeError(_IMMUTABLE)
    frame = to_frame(s, _VALUE)
    enlarge(frame, key, [0], value)
    grown = _ext.DataFrame.__getitem__(frame, _VALUE).rename(s.name)
    _ext.Series._replace(s, grown)


class At:
    """``df.at[label, column]`` / ``df.iat[position, column]``: one value."""

    __slots__ = ("_df", "_by_position")

    def __init__(self, df: DataFrame, by_position: bool) -> None:
        self._df = df
        self._by_position = by_position

    def _cell(self, key: object) -> tuple[Rows, str | int]:
        if not isinstance(key, tuple) or len(key) != 2:
            raise TypeError("at / iat take [row, column]")
        rk, ck = key
        cols: Sequence[str | int]
        if self._by_position:
            rows, _ = rows_by_position(len(self._df), rk)
            cols, _ = columns_by_position(range(len(self._df.columns)), ck)
        else:
            rows = rows_by_label(Labels(self._df), rk)
            if not rows.one:
                raise TypeError("at takes one whole row label")
            cols, _ = columns_by_name(self._df.columns, ck, new_ok=True)
        if len(cols) != 1:
            raise TypeError("at / iat name one column")
        return rows, cols[0]

    def __getitem__(self, key: object) -> object:
        rows, picked = self._cell(key)
        out = _apply_rows(self._df, rows)
        column = _column_at(out, picked) if isinstance(picked, int) else out[picked]
        # As pandas: the value of the one row, the Series of the column over
        # every row a repeated label has.
        return column.item(0) if self._by_position or len(out) == 1 else column

    def __setitem__(self, key: object, value: FrameData) -> None:
        rows, picked = self._cell(key)
        assign_rows(self._df, rows, [picked], value)


def series_by_label(
    s: Series, key: object, level: object = None, drop_level: bool = True
) -> object:
    """``s.loc[key]`` for a Series: the value of the one row a whole label
    names, else a Series of the rows (a labelled Series keeps its labels, a
    positional one is labelled by the positions it keeps), a part of a MultiIndex
    label leaving out the levels it names."""
    from ._series_index import (
        default_name,
        levels_of,
        names_of,
        positions,
        with_levels,
    )

    labels = Labels(s)
    rows = rows_by_label(labels, key) if level is None else rows_by_level(labels, level, key)
    if not drop_level:
        rows.drop = ()
    if rows.kind == "take" and rows.one and len(rows.positions) == 1:
        return s.item(rows.positions[0])
    if rows.kind == "all":
        out = s
    elif rows.kind == "slice":
        out = s.slice(rows.offset, rows.length)
    elif rows.kind == "take":
        out = s.gather(rows.positions)
    else:
        mask = rows.mask
        if not isinstance(mask, Series):
            raise TypeError("loc on a Series takes labels, a slice or a Bool mask")
        out = s.filter(mask)
    if not labels.names:
        # The rows keep their positions as labels, as pandas.
        if rows.kind == "slice":
            return with_levels(out, [default_name(0)], [positions(rows.length, rows.offset)])
        if rows.kind == "take":
            return with_levels(out, [default_name(0)], [Series.from_list(rows.positions)])
        if rows.kind == "mask":
            index = positions(len(s))
            assert isinstance(rows.mask, Series)
            return with_levels(out, [default_name(0)], [index.filter(rows.mask)])
        return out
    if rows.drop:
        names = names_of(out)
        levels = levels_of(out)
        keep = [i for i in range(len(names)) if i not in rows.drop]
        return with_levels(out, [names[i] for i in keep], [levels[i] for i in keep])
    return out


# ---- lazy ---------------------------------------------------------------------


def _lazy_rows(lf: LazyFrame, rows: Rows) -> LazyFrame:
    if rows.kind == "all":
        return lf
    if rows.kind == "slice":
        return lf.slice(rows.offset, rows.length)
    if rows.kind == "take":
        return lf.take(rows.positions)
    if isinstance(rows.mask, Expr):
        return lf.filter(rows.mask)
    assert isinstance(rows.mask, Series)
    return lf.filter_mask(rows.mask)


def lazy_rows_by_label(lf: LazyFrame, key: object) -> Rows:
    """``loc`` rows on a plan: an Expr mask over the index column."""

    if _is_all(key):
        return Rows.all()
    if isinstance(key, Expr):
        return Rows.masked(key)
    names = lf._index_names()
    index = col(names[0])
    key = _label_key(key, copy=True)
    if isinstance(key, Series):
        return Rows.masked(key if _is_bool(key) else index.is_in(key))

    def label(value: object, index: Expr = index) -> Expr:
        one = _python_scalars([value])[0]
        if isinstance(one, bool) or not isinstance(one, (int, float, str)):
            raise TypeError(f"loc: a label must be a number or a str, not {type(value).__name__}")
        return index == one

    def label_tuple(values: tuple[object, ...]) -> Expr:
        if not values or len(values) > len(names):
            raise KeyError(
                f"loc: a label tuple names 1 to {len(names)} index levels, got {len(values)}"
            )
        mask = label(values[0])
        for name, value in zip(names[1:], values[1:]):
            mask = mask & label(value, col(name))
        return mask

    if isinstance(key, tuple):
        return Rows.masked(label_tuple(key))
    if isinstance(key, builtins.slice):
        if len(names) > 1:
            raise TypeError("loc: a label slice needs a one-column index")
        lo, hi = _numeric_bounds(key)
        if lo is not None and hi is not None:
            return Rows.masked(index.is_between(lo, hi))
        if lo is not None:
            return Rows.masked(index >= lo)
        assert hi is not None
        return Rows.masked(index <= hi)
    if isinstance(key, (list, range, set, frozenset)):
        values = list(key)
        if _bool_list(values):
            return Rows.masked(Series.from_list(values))
        tuples = [v for v in values if isinstance(v, tuple)]
        if tuples and len(tuples) == len(values):
            mask = label_tuple(tuples[0])
            for v in tuples[1:]:
                mask = mask | label_tuple(v)
            return Rows.masked(mask)
        floats = [v for v in _python_scalars(values) if isinstance(v, float)]
        if floats and _rounds(values):
            others = [v for v in _python_scalars(values) if not isinstance(v, float)]
            return Rows.masked(index.is_in(cast("list[int]", others)) | index.is_in(floats))
        return Rows.masked(index.is_in(values))
    return Rows.masked(label(key))


def row_name(lf: LazyFrame) -> str:
    """The hidden row position column of ``lf``, apart from its columns."""

    return free_name(_ROW, lf.columns)


def _reads_row(lf: LazyFrame, mask: object) -> bool:
    """Whether a label mask is over the row position (no index column set)."""

    return isinstance(mask, Expr) and row_name(lf) in collect_columns(mask)


def _numbered(lf: LazyFrame) -> LazyFrame:
    """``lf`` with the hidden row position column, its index kept (a plan op
    that numbers rows drops the index and its columns)."""

    names = lf.index_names()
    row = row_name(lf)
    if not names:
        return lf.with_row_index(row)
    plain = lf._rows(_ext.LazyFrame.with_index(lf, []))
    return plain.with_row_index(row).set_index(names)


def _lazy_mask_expr(lf: LazyFrame, rows: Rows) -> tuple[LazyFrame, Expr | None]:
    """The plan (with a row index when the selection is positional) and the
    Expr mask the selection names; None for every row."""

    if rows.kind == "all":
        return lf, None
    if rows.kind == "slice":
        last = rows.offset + rows.length - 1
        return _numbered(lf), col(row_name(lf)).is_between(rows.offset, last)
    if rows.kind == "take":
        return _numbered(lf), col(row_name(lf)).is_in(rows.positions)
    if isinstance(rows.mask, Expr):
        return (_numbered(lf) if _reads_row(lf, rows.mask) else lf), rows.mask
    raise TypeError("a lazy assignment takes its rows as labels or an expression, not a Series")


def lazy_assign_rows(lf: LazyFrame, rows: Rows, columns: list[str], value: object) -> None:
    """``lf.loc[rows, columns] = value`` as ``with_column`` plan steps, the
    handle rebound to the longer plan."""

    schema = lf.columns
    index = lf.index_names()
    plan, mask = _lazy_mask_expr(lf, rows)
    writes: dict[str, Expr] = {}
    for some, given in _by_name(columns, value):
        if isinstance(given, Series):
            raise TypeError("a lazy assignment takes a scalar or an expression, not a Series")
        if not isinstance(given, (Expr, int, float)) or isinstance(given, bool):
            raise TypeError(
                f"a lazy assignment takes a number or an expression, not {type(given).__name__}"
            )
        fill = given if isinstance(given, Expr) else lit(given)
        for name in cast("Sequence[str]", some):
            if name not in schema:
                raise KeyError(
                    f"loc: no column named {name!r}; a lazy assignment cannot create one "
                    "(use with_column)"
                )
            writes[name] = fill if mask is None else when(mask).then(fill).otherwise(col(name))
    if len(writes) > 1:
        # The rows and the values are read before the first column changes.
        made: list[str] = []
        for new in writes.values():
            made.append(free_name("__dftu_new__", plan.columns))
            plan = plan.with_column(made[-1], new)
        writes = {name: col(new) for name, new in zip(writes, made)}
    for name, new in writes.items():
        plan = plan.with_column(name, new)
    if plan.columns != schema:
        plan = plan.select(*schema)
    # The positional steps above add a row index column, which has no index.
    plan = _ext.LazyFrame.with_index(plan, index)
    _ext.LazyFrame._replace(lf, plan)
    lf._forget_marks(list(writes))


_NO_END = "iloc on a LazyFrame takes a non-negative row position"


def _plan_positions(values: Sequence[object]) -> list[int]:
    if any(_position(v) < 0 for v in values):
        raise IndexError(_NO_END)
    return _positions(_LAZY_END, values)


def lazy_rows_by_position(key: object) -> Rows:
    """``iloc`` rows on a plan, whose length is unknown until it runs: a
    position or a unit-step slice must be non-negative (``slice`` / ``take``
    plan steps); a Bool Series, list or array is a mask."""
    key = position_key(key, copy=True)
    if _is_all(key):
        return Rows.all()
    if isinstance(key, bool):
        raise TypeError("iloc: a bool is not a position")
    if isinstance(key, int):
        if key < 0:
            raise IndexError(_NO_END)
        return Rows.slice(key, 1)
    if isinstance(key, builtins.slice):
        lo = key.start or 0
        if key.step not in (None, 1) or lo < 0 or (key.stop is not None and key.stop < 0):
            raise IndexError("iloc on a LazyFrame takes a non-negative, unit-step slice")
        if key.stop is None:
            return Rows.slice(lo, _LAZY_END)
        return Rows.slice(lo, max(key.stop - lo, 0))
    if isinstance(key, Series):
        if _is_bool(key):
            return Rows.masked(key)
        return Rows.take(_plan_positions(key.to_list()))
    if isinstance(key, (list, tuple, range)):
        values = list(key)
        if _bool_list(values):
            return Rows.masked(Series.from_list(values))
        return Rows.take(_plan_positions(values))
    raise TypeError(f"iloc: cannot select rows with {type(key).__name__}")


def _eager_read(frame: DataFrame, name: str, key: object) -> DataFrame:
    """``frame.loc[key]`` or ``frame.iloc[key]`` as a frame: the rows and
    columns the eager access reads for the key, as it is given, and its errors."""
    return (Loc(frame) if name == "loc" else ILoc(frame)).frame(key)


def _eager_write(frame: DataFrame, name: str, key: object, value: object) -> DataFrame:
    """``frame.loc[key] = value`` or ``frame.iloc[key] = value``, and the frame."""
    getattr(frame, name)[key] = value
    return frame


_holds_packed = _ext.LazyFrame.holds_packed_columns


class _LazyAccessor:
    """``iloc`` or ``loc`` of a plan. A plan that holds columns its data names
    has no column names to read yet, so an access to it is a plan step: it
    makes the eager access on the frame the plan collects to, once it runs,
    from the key and value as they were when the step was added (see
    :func:`~dftracer.utils._owned.owned`)."""

    __slots__ = ("_lf",)
    _NAME = ""

    def __init__(self, lf: LazyFrame) -> None:
        self._lf = lf

    def _get_later(self, key: object) -> LazyFrame:
        return self._lf._later_frame(self._NAME, _eager_read, (self._NAME, key))

    def _set_later(self, key: object, value: object) -> None:
        self._become(self._lf._later_frame(self._NAME, _eager_write, (self._NAME, key, value)))

    def _become(self, step: LazyFrame) -> None:
        _ext.LazyFrame._replace(self._lf, step)
        self._lf._marks = step._marks

    def _get_apart(self, key: object, read: Sequence[str]) -> LazyFrame:
        """The access to a plan that has one name twice (see ``_apart``)."""
        plan, shown = freed(self._lf, self._NAME, read)
        return keys_shown(cast("LazyFrame", getattr(plan, self._NAME)[key]), shown)

    def _set_apart(self, key: object, value: object, read: Sequence[str]) -> None:
        plan, shown = freed(self._lf, self._NAME, read)
        getattr(plan, self._NAME)[key] = value
        self._become(keys_shown(plan, shown))


class LazyILoc(_LazyAccessor):
    __slots__ = ()
    _NAME = "iloc"

    def __getitem__(self, key: object) -> LazyFrame:
        lf = self._lf
        if _holds_packed(lf):
            return self._get_later(key)
        if can_free(lf):
            return self._get_apart(key, ())
        rk, ck = _split(key)
        out = _lazy_rows(lf, lazy_rows_by_position(rk))
        if ck is None:
            return out
        cols, _ = columns_by_position(lf.columns, ck)
        return out.select(*cols)

    def __setitem__(self, key: object, value: object) -> None:
        lf = self._lf
        if _holds_packed(lf):
            self._set_later(key, value)
            return
        if can_free(lf):
            self._set_apart(key, value, ())
            return
        rk, ck = _split(key)
        cols, _ = columns_by_position(lf.columns, ck)
        lazy_assign_rows(lf, lazy_rows_by_position(rk), cols, value)


class LazyLoc(_LazyAccessor):
    __slots__ = ()
    _NAME = "loc"

    def _named(self, key: object, index: Sequence[str]) -> list[str]:
        """The columns that ``key`` names."""
        rk, ck = _split(key, len(index) or 1, self._lf.columns)
        read = collect_columns(rk) if isinstance(rk, Expr) else []
        return read if _is_all(ck) else [*read, *columns_by_name(self._lf.columns, ck, True)[0]]

    def _rows(self, key: object, index: Sequence[str]) -> tuple[Rows, object]:
        lf = self._lf
        rk, ck = _split(key, len(index) or 1, lf.columns)
        return lazy_rows_by_label(lf, rk), ck

    def __getitem__(self, key: object) -> LazyFrame:
        lf = self._lf
        index = lf._index_unless_waiting()
        if index is None:
            return self._get_later(key)
        if can_free(lf):
            return self._get_apart(key, self._named(key, index))
        rows, ck = self._rows(key, index)
        cols, _ = columns_by_name(lf.columns, ck)
        # With no index column the labels are row positions: a hidden row
        # index feeds the mask and is projected away again.
        needs_row = rows.kind == "mask" and _reads_row(lf, rows.mask)
        plan = _numbered(lf) if needs_row else lf
        out = _lazy_rows(plan, rows)
        return out.select(*cols) if (ck is not None or needs_row) else out

    def __setitem__(self, key: object, value: object) -> None:
        lf = self._lf
        index = lf._index_unless_waiting()
        if index is None:
            self._set_later(key, value)
            return
        if can_free(lf):
            self._set_apart(key, value, self._named(key, index))
            return
        rows, ck = self._rows(key, index)
        cols, _ = columns_by_name(lf.columns, ck, new_ok=True)
        lazy_assign_rows(lf, rows, cols, value)


# ---- resample -----------------------------------------------------------------


class Resampler:
    """``df.resample(rule, on=...)``: a tumbling time window over the index
    (or ``on``) column, with the ``group_by`` aggregate family. Each call is
    one ``group_by_dynamic`` over the frame (or plan) sorted by time. A column with
    the name of the time level gives ``time`` a free name, and a result shows
    ``name``."""

    __slots__ = ("_frame", "_time", "_every", "_name")

    def __init__(
        self, frame: DataFrame | LazyFrame, time: str, every: int, name: str | None = None
    ) -> None:
        self._frame = frame
        self._time = time
        self._every = every
        self._name = time if name is None else name

    def _run(
        self, specs: Sequence[str | AggTuple | tuple[str, str, list[str]]]
    ) -> DataFrame | LazyFrame:
        out = self._frame.sort_by(self._time).group_by_dynamic(self._time, self._every, None, specs)
        from ._groupby import keys_shown

        return keys_shown(out, {self._time: self._name})

    def agg(self, *specs: AggForm, **named: AggKeyword) -> DataFrame | LazyFrame:
        from ._lazyframe import agg_spec_strings

        return self._run(agg_spec_strings(self._frame, [self._time], specs, named))

    aggregate = agg

    def reduce(self, agg: str) -> DataFrame | LazyFrame:
        return self._run(reduce_tuples(self._frame, agg, [self._time]))

    def sum(self) -> DataFrame | LazyFrame:
        return self.reduce("sum")

    def mean(self) -> DataFrame | LazyFrame:
        return self.reduce("mean")

    def min(self) -> DataFrame | LazyFrame:
        return self.reduce("min")

    def max(self) -> DataFrame | LazyFrame:
        return self.reduce("max")

    def count(self) -> DataFrame | LazyFrame:
        return self.reduce("count_valid")

    def var(self) -> DataFrame | LazyFrame:
        return self.reduce("var")

    def std(self) -> DataFrame | LazyFrame:
        return self.reduce("std")

    def first(self) -> DataFrame | LazyFrame:
        return self.reduce("first")

    def last(self) -> DataFrame | LazyFrame:
        return self.reduce("last")

    def size(self) -> DataFrame | LazyFrame:
        return self._run(["count::size"])


__all__ = ["ILoc", "Loc", "At", "LazyILoc", "LazyLoc", "Resampler", "Rows"]
