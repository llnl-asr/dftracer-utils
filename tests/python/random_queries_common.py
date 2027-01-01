# SPDX-License-Identifier: MIT
"""Random tables, random queries, an exact model of both in plain Python, and
the judge that compares an engine result with the model.

A query is source text such as ``.filter(col('a') > 1).head(3)``. The same text
runs on every way and is what a failure prints, so a report is what ran.
"""

from __future__ import annotations

import gzip
import json
import math
import random
import re
import struct
import sys
import tempfile
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field, replace
from decimal import Decimal
from fractions import Fraction
from functools import lru_cache
from itertools import groupby
from pathlib import Path
from typing import Any, NamedTuple

import pyarrow as pa
from hypothesis import strategies as st

import dftracer.utils as dftu
from dftracer.utils._sink import TraceWriteOptions
from dftracer.utils.index import BloomConfig, Indexer
from dftracer.utils.runtime import Runtime
from dftracer.utils.trace import TraceViewer

NAN, INF = nan, inf = math.nan, math.inf  # the short names are how a repr spells them
LARGEST = sys.float_info.max

INTS = {
    "int64": (-(2**63), 2**63 - 1),
    "uint64": (0, 2**64 - 1),
    "int32": (-(2**31), 2**31 - 1),
    "int8": (-128, 127),
    "uint8": (0, 255),
}
FLOATS = ("double", "float")
TEXT = ("string", "binary")
STAMPS = ("timestamp[s]", "timestamp[ms]", "timestamp[us]", "timestamp[ns]")
TIMES = (*STAMPS, "date32[day]", "duration[ms]")
DECIMAL = "decimal128(20, 2)"
LIST, STRUCT = "list<item: int64>", "struct<p: int64, q: list<item: string>>"
NESTED = (LIST, STRUCT)
ARROW: dict[str, pa.DataType] = {
    **{name: getattr(pa, name)() for name in INTS},
    "double": pa.float64(),
    "float": pa.float32(),
    "bool": pa.bool_(),
    "string": pa.string(),
    "binary": pa.binary(),
    **{f"timestamp[{u}]": pa.timestamp(u) for u in ("s", "ms", "us", "ns")},
    "date32[day]": pa.date32(),
    "duration[ms]": pa.duration("ms"),
    DECIMAL: pa.decimal128(20, 2),
    LIST: pa.list_(pa.int64()),
    STRUCT: pa.struct([("p", pa.int64()), ("q", pa.list_(pa.string()))]),
}


def f32(v: float) -> float:
    """``v`` rounded to the nearest float32."""
    try:
        return struct.unpack("f", struct.pack("f", v))[0]
    except OverflowError:
        return math.copysign(INF, v)


def isnan(v: object) -> bool:
    return isinstance(v, float) and v != v


@dataclass(frozen=True)
class Near:
    """A float the engine may round in another order: right within ``slack``."""

    value: float
    slack: float


@dataclass(frozen=True)
class OneOf:
    """A text that names any of ``rows``, as the docs do not say which of equal rows wins.
    No docs say whether the answer of no row is null or empty."""

    rows: frozenset[int]

    def takes(self, got: Any) -> bool:
        return got in map(str, self.rows) if self.rows else not got


@dataclass(frozen=True)
class Texts:
    """A list of the texts of ``values``. No docs say how many digits a double gets, so its
    text is right when it reads back as the same double."""

    values: tuple[Any, ...]

    def takes(self, got: Any) -> bool:
        return (
            got is not None
            and len(got) == len(self.values)
            and all(map(same_text, self.values, got))
        )


@dataclass(frozen=True)
class Tally:
    """A list of each value with its count, the greatest count first, equal ones in any order."""

    counts: tuple[tuple[Any, int], ...]

    def takes(self, got: Any) -> bool:
        if got is None:
            return False
        held = [x["count"] for x in got]
        left = [*got]
        for v, n in self.counts:
            at = [x for x in left if x["count"] == n and same_text(v, x["value"])]
            if len(at) != 1:
                return False
            left.remove(at[0])
        return not left and held == sorted(held, reverse=True)


def length(cell: Any) -> int:
    return len(getattr(cell, "values", getattr(cell, "counts", cell)) or ())


def same_text(want: Any, got: str) -> bool:
    return same_cell(want, float(got)) if isinstance(want, float) else str(want) == got


@dataclass
class Table:
    """What the model holds: typed columns, and what the engine promises of
    the row order. ``uid`` names columns that together differ on every row."""

    types: dict[str, str]
    cols: dict[str, list[Any]]
    uid: tuple[str, ...] | None = None
    order: int = 2  # 2 on every way, 1 without a memory budget, 0 never
    lane: str = ""  # the rows of one value of this column keep their order on every way
    mixed: frozenset[str] = frozenset()  # numbers of a trace, which come as integers or doubles
    joined: bool = False  # only joins took the order away from the ways with a budget

    @property
    def rows(self) -> int:
        return len(next(iter(self.cols.values()))) if self.cols else 0

    def loose(self, name: str) -> bool:
        return any(isinstance(v, (Near, *OPEN)) for v in self.cols[name])

    def take(self, rows: list[int | None]) -> dict[str, list[Any]]:
        return {n: [None if i is None else c[i] for i in rows] for n, c in self.cols.items()}

    def kept(self, rows: list[int], order: int | None = None) -> Table:
        cols = self.take(list(rows))
        return replace(self, cols=cols, order=self.order if order is None else order)

    def plus(self, name: str, kind: str, values: list[Any], mixed: bool = False) -> Table:
        types, cols = {**self.types, name: kind}, {**self.cols, name: values}
        names = self.mixed - {name} | ({name} if mixed else set())
        return replace(self, types=types, cols=cols, mixed=names)

    def named(self, *kinds: str) -> list[str]:
        """The exact columns of the types ``kinds``."""
        return [n for n, k in self.types.items() if k in kinds and not self.loose(n)]


def reads(text: str, names: Iterable[str]) -> bool:
    """Whether ``text`` reads a column of ``names``. A cast says the type of what it gives."""
    return ").cast(" not in text and any(f"col({n!r})" in text for n in names)


def follows(answer: Callable[[str], str], kinds: Iterable[str]) -> bool:
    """Whether ``answer`` gives another type for another type of the numbers of a trace."""
    return len({answer(k) for k in kinds if k in ("int64", "uint64", "double")}) != 1


OPEN = (OneOf, Texts, Tally)
_CLOSE = {
    "double": [1e-7, 2e-7, 0.1, 0.1 + 2**-56, 1.0, 1.0 + 2**-52],
    "float": [f32(0.1), f32(0.1) + 2**-27, 1.0, 1.0 + 2**-23],
}
_EDGES: dict[str, list[Any]] = {
    "int64": [0, 1, -1, 2**53 - 1, 2**53, 2**53 + 1, -(2**53) - 1, 2**63 - 1, -(2**63), 7],
    "uint64": [0, 1, 2**53, 2**53 + 1, 2**63 - 1, 2**63, 2**63 + 1, 2**64 - 1, 7],
    "int32": [0, 1, -1, 2**31 - 1, -(2**31), 7],
    "int8": [0, 1, -1, 127, -128, 7],
    "uint8": [0, 1, 127, 128, 255, 7],
    "double": [0.0, -0.0, NAN, INF, -INF, 1.5, 1.7e308, -1.7e308, 5e-324, 2.0**53, 2.0**63, 0.1],
    "float": [0.0, -0.0, NAN, INF, 1.5, f32(3.4e38), f32(1e-45), f32(0.1), 2.0**24],
    "bool": [True, False],
    "string": ["", "a", "A", "1", "01", "1.0", "nan", "\u00e9", "\U0001f600", "a\x00b", " a"]
    + ["abcdefghijkl", "abcdefghijklm", "abcdefghijkln", "zz" * 40],
    "binary": [b"", b"a", b"\x00", b"a\x00", b"\xff\xfe", b"abcdefghijklm", b"zz" * 40],
    "date32[day]": [0, 1, -1, 18262, -25567, 47482],
    "duration[ms]": [0, 1, -1, 86_400_000, -(2**40)],
    **{s: [0, 1, -1, 951_782_400, -86_401, 2**31] for s in STAMPS},
    DECIMAL: [Decimal("0.00"), Decimal("-0.01"), Decimal("1.10"), Decimal(10**17)],
    LIST: [[], [1], [None], [2**53 + 1, None, -1], [3, 3]],
    STRUCT: [{"p": 1, "q": ["a"]}, {"p": None, "q": None}, {"p": 2**53 + 1, "q": ["", None]}],
}
_TAMES: dict[str, list[Any]] = {
    "double": [1.0, 2.5, -3.0, 0.25],
    "float": [1.0, 2.5, -3.0, 0.25],
    "string": ["x", "yy", "name-long-enough"],
    "binary": [b"x", b"yy", b"name-long-enough"],
    "bool": [True, False],
    DECIMAL: [Decimal("1.25"), Decimal("-2.50")],
    LIST: [[1, 2], [3]],
    STRUCT: [{"p": 1, "q": ["x"]}, {"p": 2, "q": []}],
}


def _distinct(kind: str, i: int) -> Any:
    if kind in INTS:
        low, high = INTS[kind]
        return low + (i * 7919 + 100 - low) % (min(high, 10**6) - low + 1)
    if kind in FLOATS:
        return f32(i * 1.25 - 40) if kind == "float" else i / 3 - 40
    if kind == "string":
        return f"{'key-' * (i % 5)}{i}"
    if kind == "binary":
        return b"k" * (i % 15) + str(i).encode()
    if kind in TIMES:
        return i * 37 - 500
    if kind == DECIMAL:
        return Decimal(i * 7 - 300) / 100
    return _EDGES[kind][i % len(_EDGES[kind])]


POOLS = ("one", "few", "edge", "distinct")


def pools_of(kind: str) -> tuple[str, ...]:
    return (*POOLS, "close", "close") if kind in _CLOSE else POOLS


def are_close(values: Iterable[Any]) -> bool:
    """Whether two of the doubles differ by less than a double shown with 6 digits does."""
    held = sorted({v for v in values if isinstance(v, float) and math.isfinite(v)})
    return any(b - a <= 1e-7 for a, b in zip(held, held[1:]))


ALL_KINDS = tuple(ARROW)


def make_values(kind: str, pool: str, nulls: int, seed: int, rows: int) -> list[Any]:
    """``rows`` values of ``kind``; ``nulls`` tenths of them are null."""
    rng = random.Random(f"{kind}{pool}{nulls}{seed}")
    tame = _TAMES.get(kind, [1, 2, 3])
    values: list[Any]
    if pool == "distinct":
        values = [_distinct(kind, i) for i in range(rows)]
        rng.shuffle(values)
    else:
        choices = {"one": tame[:1], "few": tame, "edge": _EDGES[kind], "close": _CLOSE.get(kind)}
        values = [rng.choice(choices[pool] or tame) for _ in range(rows)]
    return [None if rng.random() * 10 < nulls else v for v in values]


@dataclass
class Source:
    """A table cut into blocks; ``forms`` is how each column is held."""

    table: Table
    blocks: tuple[int, ...]
    forms: dict[str, str]
    raw: dict[str, list[Any]] = field(default_factory=dict)  # the values as a trace holds them

    def batches(self, mixed: bool = False) -> list[pa.RecordBatch]:
        """One batch per block. ``mixed`` gives odd blocks the plain form."""
        out, at = [], 0
        for b, size in enumerate(self.blocks):
            arrays = [
                arrow_array(
                    kind, self.table.cols[n][at : at + size], self.forms[n], mixed and b % 2
                )
                for n, kind in self.table.types.items()
            ]
            out.append(pa.RecordBatch.from_arrays(arrays, names=list(self.table.types)))
            at += size
        return out


FORMS = ("plain", "dict", "sliced", "view", "large")


def arrow_array(kind: str, values: list[Any], form: str = "plain", plain: object = 0) -> pa.Array:
    typ = ARROW[kind]
    if plain or form == "plain":
        return pa.array(values, typ)
    if form == "sliced":
        return pa.array([None, *values, None], typ).slice(1, len(values))
    if form == "dict":
        # Entry 0 is never used and the last one repeats entry 1.
        entries = list(dict.fromkeys(v for v in values if v is not None))
        at = {v: i + 1 for i, v in enumerate(entries)}
        book = [entries[-1] if entries else _EDGES[kind][0], *entries, *entries[:1]]
        codes = [None if v is None else at[v] for v in values]
        for i in range(1, len(codes), 2):
            codes[i] = len(book) - 1 if codes[i] == 1 else codes[i]
        return pa.DictionaryArray.from_arrays(pa.array(codes, pa.int32()), pa.array(book, typ))
    wide = {"view": {"string": pa.string_view(), "binary": pa.binary_view()}}.get(
        form, {"string": pa.large_string(), "binary": pa.large_binary()}
    )
    return pa.array(values, wide.get(kind, typ))


# The engine picks the form that holds text, and the docs promise only its values.
_SAME_TYPE = {
    "string_view": "string",
    "large_string": "string",
    "binary_view": "binary",
    "large_binary": "binary",
}


def read_result(frame: Any) -> Table:
    """An engine frame as exact Python values; times are their ticks."""
    table = frame.to_arrow()
    types: dict[str, str] = {}
    cols: dict[str, list[Any]] = {}
    for name, column in zip(table.schema.names, table.columns):
        if name.startswith("__index_level_"):
            continue  # the row labels of an eager tail or filter
        if name in types:
            raise AssertionError(f"two columns are named {name!r}")
        typ = column.type
        if pa.types.is_dictionary(typ):
            typ = typ.value_type
        kind = re.sub("dictionary<values=([^,]*),[^>]*>", r"\1", str(typ))
        for form, plain in _SAME_TYPE.items():
            kind = kind.replace(form, plain)
        if pa.types.is_date32(typ) or pa.types.is_time32(typ):
            column = column.cast(pa.int32())
        elif pa.types.is_temporal(typ):
            column = column.cast(pa.int64())
        elif kind.startswith("extension"):
            column = pa.chunked_array(
                [c.storage.cast(pa.string()) for c in column.chunks], pa.string()
            )
        types[name] = kind
        cols[name] = column.to_pylist()
    return Table(types, cols)


def same_cell(want: Any, got: Any) -> bool:
    """Whether ``got`` is the answer ``want``: null, NaN, -0.0, 1 and True all differ."""
    if isinstance(want, OPEN):
        return want.takes(got)
    if isinstance(want, Near):
        if not isinstance(got, float):
            return False
        if isnan(want.value) or isnan(got):
            return isnan(want.value) and isnan(got)
        if math.isinf(want.value):
            return got == want.value
        if math.isinf(got):
            return abs(want.value) + want.slack >= LARGEST and got * want.value > 0
        return abs(want.value - got) <= want.slack
    if want is None or got is None:
        return want is got
    if type(want) is not type(got):
        return False
    if isinstance(want, float):
        if want != want or got != got:
            return want != want and got != got
        return want == got and math.copysign(1.0, want) == math.copysign(1.0, got)
    if isinstance(want, list):
        return len(want) == len(got) and all(map(same_cell, want, got))
    if isinstance(want, dict):
        return want.keys() == got.keys() and all(same_cell(want[k], got[k]) for k in want)
    return want == got


def _canonical(table: Table, exact: list[str], loose: list[str]) -> list[int]:
    cols, floats = [table.cols[n] for n in exact], [table.cols[n] for n in loose]

    def size(v: Any) -> Any:
        v = v.value if isinstance(v, Near) else v
        return (2, 0) if v is None or isinstance(v, (*OPEN, str, list)) else rank_of(v)

    return sorted(
        range(table.rows),
        key=lambda i: ([repr(c[i]) for c in cols], [size(c[i]) for c in floats]),
    )


def _difference(want: Table, got: Table, left: list[int], right: list[int]) -> str | None:
    for name in want.types:
        w, g = want.cols[name], got.cols[name]
        for at, (i, j) in enumerate(zip(left, right)):
            if not same_cell(w[i], g[j]):
                return f"column {name!r} row {at}: want {w[i]!r}, got {g[j]!r}"
    return None


def _paired(
    want: Table, got: Table, left: list[int], right: list[int], exact: list[str]
) -> list[int]:
    """``right`` with the rows that tie on the ``exact`` columns in an order that fits ``left``."""
    out = list(right)
    keys = [[repr(want.cols[n][i]) for n in exact] for i in left]
    for _, tied in groupby(range(len(left)), key=lambda at: keys[at]):
        run = list(tied)
        fits = {
            at: [
                p
                for p in run
                if all(same_cell(want.cols[n][left[at]], got.cols[n][right[p]]) for n in want.types)
            ]
            for at in run
        }
        taken: dict[int, int] = {}
        if all(_place(at, fits, taken, set()) for at in run):
            for p, at in taken.items():
                out[at] = right[p]
    return out


def _place(at: int, fits: dict[int, list[int]], taken: dict[int, int], seen: set[int]) -> bool:
    """Gives ``at`` a place that fits it, and moves the rows that hold one when it must."""
    for p in fits[at]:
        if p not in seen:
            seen.add(p)
            if p not in taken or _place(taken[p], fits, taken, seen):
                taken[p] = at
                return True
    return False


def judge(want: Table, got: Table, ordered: bool) -> str | None:
    """None when ``got`` is the answer, else the first difference. Without
    ``ordered`` both sides are put in the order of their exact columns."""
    if list(want.types) != list(got.types):
        return f"columns: want {list(want.types)}, got {list(got.types)}"
    if want.types != got.types:
        bad = {n: (k, got.types[n]) for n, k in want.types.items() if got.types[n] != k}
        return f"types (want, got): {bad}"
    if want.rows != got.rows:
        return f"rows: want {want.rows}, got {got.rows}"
    left: list[int] = list(range(want.rows))
    right, exact, loose = left, list[str](), list[str]()
    if not ordered:
        loose = [n for n in want.types if want.loose(n)]
        exact = [n for n in want.types if n not in loose]
        left, right = _canonical(want, exact, loose), _canonical(got, exact, loose)
        if want.lane:
            for value in set(want.cols[want.lane]):
                sides = (
                    t.kept([i for i, v in enumerate(t.cols[want.lane]) if v == value])
                    for t in (want, got)
                )
                problem = judge(*sides, True)
                if problem:
                    return f"the rows of {value!r}: {problem}"
    problem = _difference(want, got, left, right)
    if problem and not ordered and loose:
        problem = _difference(want, got, left, _paired(want, got, left, right, exact))
    return problem


class Skip(Exception):
    """The step does not fit the table, or its answer has no rule here."""


def key_of(v: Any) -> Any:
    """What a key compares by: every NaN is one key, and -0.0 is 0.0."""
    return "nan" if isnan(v) else (v,)


def rank_of(v: Any) -> Any:
    return (1, 0) if isnan(v) else (0, v)


def arrange(values: list[Any], rows: list[int], desc: bool, nulls_last: bool) -> list[int]:
    """``rows`` sorted by ``values``, stable, a NaN above every number."""
    nulls = [i for i in rows if values[i] is None]
    rest = [i for i in rows if values[i] is not None]
    rest.sort(key=lambda i: rank_of(values[i]), reverse=desc)
    return rest + nulls if nulls_last else nulls + rest


def sorted_rows(table: Table, keys: list[str], desc: list[bool], last: list[bool]) -> list[int]:
    rows = list(range(table.rows))
    for k, d, n in reversed(list(zip(keys, desc, last))):
        rows = arrange(table.cols[k], rows, d, n)
    return rows


def groups_of(table: Table, keys: list[str], rows: list[int] | None = None) -> list[list[int]]:
    """The rows of each key, groups in the order they first appear."""
    out: dict[Any, list[int]] = {}
    cols = [table.cols[k] for k in keys]
    for i in range(table.rows) if rows is None else rows:
        out.setdefault(tuple(key_of(c[i]) for c in cols), []).append(i)
    return list(out.values())


def wide(kind: str) -> str:
    """The type a pick or a sum of a small integer gives."""
    if kind == "bool" or (kind in INTS and kind[0] == "i"):
        return "int64"
    return "uint64" if kind in INTS else kind


def wrap(v: int, kind: str) -> int:
    low, high = INTS[kind]
    return (v - low) % (high - low + 1) + low


def total(values: list[float]) -> tuple[Any, Any]:
    """The exact sum and the error the docs allow it: 1e-12 of the magnitudes."""
    ends = [v for v in values if v != v or math.isinf(v)]
    if ends:
        if sum(abs(Fraction(v)) for v in values if math.isfinite(v)) >= Fraction(1.7e308):
            raise Skip("a partial sum may overflow against the infinity")
        return (ends[0] if len(set(map(str, ends))) == 1 else NAN), 0.0
    try:
        return math.fsum(values), 1e-12 * math.fsum(map(abs, values))
    except OverflowError:
        exact = [Fraction(v) for v in values]
        return sum(exact), sum(map(abs, exact)) / 10**12


def near(value: Any, slack: Any, kind: str = "double") -> Near:
    """``value`` as a cell of ``kind``. An infinity is asked for only when the value
    is past the largest double by more than the slack."""
    if isinstance(value, float) and not math.isfinite(value):
        return Near(value, 0.0)
    if abs(Fraction(value)) - Fraction(slack) >= 2**1024 - 2**970:
        return Near(INF if value > 0 else -INF, 0.0)
    value, slack = float(max(min(value, LARGEST), -LARGEST)), float(min(slack, LARGEST)) + 1e-323
    if kind == "float":
        slack += abs(value) * 2**-22
        if math.isinf(f32(abs(value) + slack)) and not math.isinf(f32(abs(value) - slack)):
            raise Skip("at the edge of a float32")
        value = f32(value)
        slack = 0.0 if math.isinf(value) else slack
    return Near(value, slack)


@lru_cache(maxsize=4096)
def last_bit(v: float) -> float:
    """The largest power of two that ``v``, which is not 0, is a multiple of."""
    top, bottom = v.as_integer_ratio()
    return float(top & -top) / bottom if bottom < 2**1023 else 5e-324


def adds_exactly(values: list[float]) -> bool:
    """Whether doubles add without an error in any order: no partial sum needs more than the
    53 bits above the last bit of any value."""
    held = [v for v in values if v]
    if not all(map(math.isfinite, held)):
        return False
    try:
        return not held or math.fsum(map(abs, held)) < 2**53 * min(map(last_bit, held))
    except OverflowError:
        return False


def float_sum(values: list[float]) -> Any:
    if adds_exactly(values):
        return math.fsum(values) or Near(0.0, 0.0)
    return near(*total(values))


def single_sum(values: list[float]) -> Any:
    """The running sum of float32 cells, which rounds to a float32 at each step."""
    value, slack = total(values)
    if math.isfinite(value):
        slack += len(values) * 2**-24 * math.fsum(map(abs, values))
    return near(value, slack, "float")


def spread(values: list[Any], root: bool) -> Any:
    """The sample variance, or its root, right to the rounding of the values and their mean."""
    if len(values) < 2:
        return None
    if any(isinstance(v, float) and (v != v or math.isinf(v)) for v in values):
        return Near(NAN, 0.0)
    if len(set(values)) == 1:
        return 0.0
    exact = [Fraction(v) for v in values]
    mean = sum(exact) / len(exact)
    var = sum((v - mean) ** 2 for v in exact) / (len(exact) - 1)
    top = max(map(abs, exact))
    if top > 10**150:
        raise Skip("the squares pass the largest double")
    value, step = float(var), float(top) * 2**-52
    slack = 4 * step * (step + math.sqrt(value)) + 1e-12 * value
    if root:
        value = math.sqrt(value)
        slack = min(math.sqrt(slack), slack / value if value else INF)
    return Near(value, slack)


def quantile(values: list[Any], q: float, how: str) -> Any:
    """Exact ranks over the sorted values, in doubles; the sign of a zero is open."""
    if not values:
        return None
    vals = sorted((float(v) for v in values), key=rank_of)
    at = q * (len(vals) - 1)
    lo = vals[math.floor(at)]
    hi = vals[math.ceil(at)]
    if how == "linear" and (math.isinf(lo) or math.isinf(hi)):
        raise Skip("numpy and polars differ next to an infinity")
    if how in ("linear", "midpoint") and 2.0**1000 < max(abs(lo), abs(hi)) < INF:
        raise Skip("the midpoint may overflow, as in numpy")
    if how == "lower" or lo == hi or isnan(lo):
        return lo or Near(0.0, 0.0)
    if how == "higher" or isnan(hi):
        return hi or Near(0.0, 0.0)
    if math.isinf(lo) or math.isinf(hi):
        return lo + hi
    part = 0.5 if how == "midpoint" else at - math.floor(at)
    value = float(Fraction(lo) + (Fraction(hi) - Fraction(lo)) * Fraction(part))
    return Near(value, 1e-14 * max(abs(lo), abs(hi)) + 1e-323)


def best(values: list[Any], most: bool) -> Any:
    """The least or greatest value; a NaN only when there is no number."""
    real = [v for v in values if not isnan(v)]
    if not real:
        return values[0] if values else None
    pick = (max if most else min)(real)
    if pick == 0 and isinstance(pick, float):
        signs = [math.copysign(1.0, v) for v in real if v == 0]
        return math.copysign(0.0, max(signs) if most else min(signs))
    return pick


NUMERIC = (*INTS, *FLOATS, "bool")


@dataclass(frozen=True)
class Agg:
    """One aggregate: the types it takes, its text over ``{c}`` and its value.
    ``value(kind, cells, table, rows)`` gives the type and the cell."""

    kinds: tuple[str, ...]
    text: str
    value: Callable[[str, list[Any], Table, list[int]], tuple[str, Any]]
    ordered: bool = False


def _sum(kind: str, cells: list[Any], *_: Any) -> tuple[str, Any]:
    out = wide(kind)
    vals = [v for v in cells if v is not None]
    if kind in FLOATS:
        return kind, float_sum(vals) if kind == "double" else near(*total(vals), kind)
    low, high = INTS[out]
    return out, sum(vals) if low <= sum(vals) <= high else None


def _mean(kind: str, cells: list[Any], *_: Any) -> tuple[str, Any]:
    vals = [v for v in cells if v is not None]
    out = "float" if kind == "float" else "double"
    if not vals:
        return out, None
    if kind not in FLOATS:
        return out, sum(vals) / len(vals)
    value, slack = total(vals)
    return out, near(value / len(vals), slack / len(vals), kind)


def _pick(cells: list[Any], at: int) -> Any:
    vals = [v for v in cells if v is not None]
    return vals[at] if vals else None


def _as_wide(kind: str, value: Any) -> tuple[str, Any]:
    return wide(kind), int(value) if kind == "bool" and value is not None else value


def _arg(cells: list[Any], most: bool) -> int | None:
    vals = [(i, v) for i, v in enumerate(cells) if v is not None]
    real = [(i, v) for i, v in vals if not isnan(v)]
    if not real:
        return vals[0][0] if vals else None
    top = (max if most else min)(v for _, v in real)
    return next(i for i, v in real if v == top)


def _distinct_sorted(cells: list[Any]) -> list[Any]:
    seen = {key_of(v): positive_zero(v) for v in cells if v is not None}
    return sorted(seen.values(), key=rank_of)


def _count_distinct(cells: list[Any]) -> int:
    count = len(_distinct_sorted(cells))
    if count > 1023:
        raise Skip("the docs: a sketch that is exact below 1024 values")
    return count


def _ranked(cells: list[Any], table: Table, rows: list[int], most: bool, k: int | None) -> Any:
    by = table.cols["r"]
    order = sorted(
        (i for i in range(len(rows)) if by[rows[i]] is not None), key=lambda i: by[rows[i]]
    )
    order = order[::-1] if most else order
    held = [cells[i] for i in order if cells[i] is not None][:k]
    return Texts(tuple(held)) if any(isinstance(v, float) for v in held) else [*map(str, held)]


def _by_value(cells: list[Any], rows: list[int]) -> list[str]:
    """The texts of ``r`` in the order of ``cells``, equal ones in the order of the texts."""
    if any(map(isnan, cells)):
        raise Skip("no docs place a NaN")
    pairs = sorted((v, str(r)) for v, r in zip(cells, rows) if v is not None)
    return [r for _, r in pairs]


def _best_rows(cells: list[Any], rows: list[int], most: bool) -> OneOf:
    held = [v for v in cells if v is not None]
    if any(map(isnan, held)):
        raise Skip("no docs place a NaN")
    top = (max if most else min)(held, default=None)
    return OneOf(frozenset(r for v, r in zip(cells, rows) if v is not None and v == top))


def _tally(cells: list[Any]) -> Tally:
    held = [positive_zero(v) for v in cells if v is not None]
    counts = Counter(map(key_of, held))
    if len(counts) > 8:
        raise Skip("more values than counters")
    return Tally(tuple((next(v for v in held if key_of(v) == k), n) for k, n in counts.items()))


ORDERED = (*INTS, *FLOATS, "bool")
AGGS: dict[str, Agg] = {
    "argmax": Agg(
        ORDERED,
        "col('r').argmax({c})",
        lambda k, c, t, rows: ("string", _best_rows(c, [t.cols["r"][i] for i in rows], True)),
    ),
    "argmin": Agg(
        ORDERED,
        "col('r').argmin({c})",
        lambda k, c, t, rows: ("string", _best_rows(c, [t.cols["r"][i] for i in rows], False)),
    ),
    "list_by": Agg(
        (*INTS, *FLOATS),
        "col('r').list_sorted({c})",
        lambda k, c, t, rows: (
            "list<item: string>",
            _by_value(c, [t.cols["r"][i] for i in rows]),
        ),
    ),
    "approx_topk": Agg(
        (*INTS, "double", "string"),
        "{c}.approx_topk(8)",
        lambda k, c, *_: ("list<item: struct<value: string, count: uint64>>", _tally(c)),
    ),
    "len": Agg(ALL_KINDS[:-2], "{c}.len()", lambda k, c, *_: ("int64", len(c))),
    "count": Agg(
        ALL_KINDS[:-2], "{c}.count()", lambda k, c, *_: ("int64", sum(v is not None for v in c))
    ),
    "null_count": Agg(
        ALL_KINDS, "{c}.null_count()", lambda k, c, *_: ("int64", sum(v is None for v in c))
    ),
    "sum": Agg(NUMERIC, "{c}.sum()", _sum),
    "mean": Agg(NUMERIC, "{c}.mean()", _mean),
    "min": Agg(
        (*ORDERED, *TIMES),
        "{c}.min()",
        lambda k, c, *_: _as_wide(k, best([v for v in c if v is not None], False)),
    ),
    "max": Agg(
        (*ORDERED, *TIMES),
        "{c}.max()",
        lambda k, c, *_: _as_wide(k, best([v for v in c if v is not None], True)),
    ),
    "first": Agg(
        (*ORDERED, *TIMES, *TEXT), "{c}.first()", lambda k, c, *_: _as_wide(k, _pick(c, 0)), True
    ),
    "last": Agg(
        (*ORDERED, *TIMES, *TEXT), "{c}.last()", lambda k, c, *_: _as_wide(k, _pick(c, -1)), True
    ),
    "var": Agg(
        NUMERIC,
        "{c}.var()",
        lambda k, c, *_: ("double", spread([v for v in c if v is not None], False)),
    ),
    "std": Agg(
        NUMERIC,
        "{c}.std()",
        lambda k, c, *_: ("double", spread([v for v in c if v is not None], True)),
    ),
    "n_unique": Agg(
        (*ORDERED, *TEXT), "{c}.n_unique()", lambda k, c, *_: ("int64", _count_distinct(c))
    ),
    "median": Agg(
        (*INTS, *FLOATS),
        "{c}.median()",
        lambda k, c, *_: ("double", quantile([v for v in c if v is not None], 0.5, "midpoint")),
    ),
    **{
        f"quantile_{how}": Agg(
            (*INTS, *FLOATS),
            f"{{c}}.quantile(0.3, {how!r})",
            lambda k, c, *_, how=how: (
                "double",
                quantile([v for v in c if v is not None], 0.3, how),
            ),
        )
        for how in ("linear", "lower", "higher")
    },
    "arg_max": Agg(ORDERED, "{c}.arg_max()", lambda k, c, *_: ("int64", _arg(c, True)), True),
    "arg_min": Agg(ORDERED, "{c}.arg_min()", lambda k, c, *_: ("int64", _arg(c, False)), True),
    "set_union": Agg(
        (*INTS, *FLOATS, "string"),
        "{c}.set_union(typed=True)",
        lambda k, c, *_: (
            f"list<item: {'double' if k == 'float' else wide(k)}>",
            _distinct_sorted(c),
        ),
    ),
    "list_sorted": Agg(
        (*INTS, "double", "string"),
        "{c}.list_sorted(col('r'))",
        lambda k, c, t, rows: ("list<item: string>", _ranked(c, t, rows, False, None)),
    ),
    "topk": Agg(
        (*INTS, "double", "string"),
        "{c}.topk(col('r'), 2)",
        lambda k, c, t, rows: ("list<item: string>", _ranked(c, t, rows, True, 2)),
    ),
    "bottomk": Agg(
        (*INTS, "double", "string"),
        "{c}.bottomk(col('r'), 2)",
        lambda k, c, t, rows: ("list<item: string>", _ranked(c, t, rows, False, 2)),
    ),
}


# Those that need a type or an order that few tables have come up more often.
AGG_BAG = [
    *AGGS,
    *["argmax", "argmin", "list_by"] * 3,
    "approx_topk",
    "set_union",
    "list_sorted",
    "list_sorted",
]


@dataclass
class Case:
    """The step ``op`` that comes after ``steps``, for the table of known faults."""

    op: str
    steps: list[str]


class Fault(NamedTuple):
    """A known engine fault: the cases that meet it, a small query with its right
    answer and the part that is wrong in the one it gives, and the only sort of
    :class:`Way` that shows it (empty when every way does)."""

    what: str
    hits: Callable[[Any], bool]
    repro: Callable[[Path], Any]
    right: Any
    gives: str
    way: str = ""

    def __repr__(self) -> str:
        return self.what


@dataclass
class Query:
    """A query while it is drawn: its text so far and the model's answer."""

    draw: Callable[..., Any] = field(repr=False)
    table: Table = field(repr=False)
    sources: dict[str, Source] = field(repr=False)
    faults: tuple[Fault, ...] = field(default=(), repr=False)
    barred: frozenset[str] = frozenset()  # the sorts of way that do not run it
    text: str = ""
    steps: list[str] = field(default_factory=list)
    seen: Counter[str] = field(default_factory=Counter, repr=False)
    labelled: bool = False  # an eager frame has row labels, see :func:`relabel`
    key: str = ""  # the column that is the index of an eager frame
    dropped: str = ""  # the column that an eager step dropped with the index
    unsorted: bool = False  # the step reads the rows in the order that a join gives

    def pick(self, options: Any) -> Any:
        options = list(options)
        if not options:
            raise Skip("no column fits")
        return self.draw(st.sampled_from(options))

    def flag(self) -> bool:
        return self.draw(st.booleans())

    def some(self, options: list[str], least: int, most: int) -> list[str]:
        if len(options) < least:
            raise Skip("too few columns fit")
        return self.draw(
            st.lists(st.sampled_from(options), min_size=least, max_size=most, unique=True)
            if options
            else st.just([])
        )

    def avoid(self, op: str) -> None:
        """Leave the step out when it would meet a known fault."""
        case = Case(op, self.steps)
        for fault in self.faults:
            if fault.hits(case):
                if not fault.way:
                    raise Skip(fault.what)
                self.barred |= {fault.way}

    def fresh(self, stem: str = "c") -> str:
        i = 0
        while f"{stem}{i}" in self.table.types:
            i += 1
        return f"{stem}{i}"

    def settle(self) -> None:
        """Sort by the unique columns when the next step reads the row order."""
        if self.table.order == 2 or self.table.uid == ():
            return
        if self.table.order == 1 and self.flag():
            # joins.rst promises the order of a join that keeps its right side in memory.
            self.barred |= {"small budget" if self.table.joined else "budget"}
            self.table = replace(self.table, order=2)
            self.unsorted = self.table.joined
            return
        if self.table.uid is None:
            raise Skip("the rows have no order")
        by = list(self.table.uid)
        self.text += f".sort_by_multi({by!r})"
        flags = [False] * len(by)
        rows = sorted_rows(self.table, by, flags, [True] * len(by))
        self.table = self.table.kept(rows, 2)


# A decimal sorts but is refused as a window key: "of type decimal128 has no order".
WINDOW_KEYS = (*INTS, *FLOATS, "bool", *TEXT, *TIMES)
KEYS = (*INTS, *FLOATS, "bool", *TEXT, *TIMES, DECIMAL)
STEPS: dict[str, Callable[[Query], tuple[str, Table]]] = {}


def step(fn: Callable[[Query], tuple[str, Table]]) -> Callable[[Query], tuple[str, Table]]:
    STEPS[fn.__name__] = fn
    return fn


def _known(fn: Callable[[Any, Any], bool]) -> Callable[[Any, Any], bool | None]:
    return lambda a, b: None if a is None or b is None else fn(a, b)


COMPARE: dict[str, Callable[[Any, Any], bool | None]] = {
    "<": _known(lambda a, b: a < b),
    "<=": _known(lambda a, b: a <= b),
    ">": _known(lambda a, b: a > b),
    ">=": _known(lambda a, b: a >= b),
    "==": _known(lambda a, b: a == b),
    "!=": _known(lambda a, b: a != b),
}


def literal(q: Query, name: str) -> Any:
    """A constant to hold a column against: one of its values, or an edge."""
    kind = q.table.types[name]
    seen = sorted({v for v in q.table.cols[name] if v is not None and not isnan(v)})[:20]
    edges = [v for v in _EDGES[kind] if not isnan(v)]
    if kind in ("int64", "uint64"):
        edges += [2.0**53, 0.5]
    return q.pick([*seen, *edges])


def both(a: Any, b: Any) -> bool | None:
    return False if a is False or b is False else None if a is None or b is None else True


def either(a: Any, b: Any) -> bool | None:
    return True if a is True or b is True else None if a is None or b is None else False


def predicate(q: Query, depth: int = 0) -> tuple[str, list[bool | None]]:
    t = q.table
    form = q.pick(
        ["const", "const", "cols", "null", "text", "in", "both", "not"][: 6 if depth else 8]
    )
    if form in ("both", "not"):
        left, a = predicate(q, 1)
        if form == "not":
            return f"~({left})", [None if v is None else not v for v in a]
        right, b = predicate(q, 1)
        if q.flag():
            return f"({left}) & ({right})", [*map(both, a, b)]
        return f"({left}) | ({right})", [*map(either, a, b)]
    if form == "null":
        name = q.pick(t.types)
        return f"col({name!r}).is_null()", [v is None for v in t.cols[name]]
    if form == "text":
        name = q.pick(t.named("string"))
        part = q.pick(["a", "1", "", "name", "\u00e9", "key-"])
        op, fn = q.pick(
            [("contains", lambda v: part in v), ("starts_with", lambda v: v.startswith(part))]
        )
        cells = [None if v is None else fn(v) for v in t.cols[name]]
        return f"col({name!r}).str.{op}({part!r})", cells
    if form == "in":
        name = q.pick(t.named("int64", "uint64", "string"))
        values = [v for v in (literal(q, name), literal(q, name)) if not isinstance(v, float)]
        if not values:
            raise Skip("no value to look for")
        cells = [None if v is None else v in values for v in t.cols[name]]
        return f"col({name!r}).is_in({values!r})", [c is True for c in cells]
    op = q.pick(COMPARE)
    if form == "const":
        name = q.pick(t.named(*INTS, *FLOATS, "string"))
        value = literal(q, name)
        shown = f"float({str(value)!r})" if value in (INF, -INF) else repr(value)
        return f"col({name!r}) {op} {shown}", [COMPARE[op](v, value) for v in t.cols[name]]
    name = q.pick(t.named(*INTS, *FLOATS, "string"))
    text = t.types[name] == "string"
    other = q.pick(t.named("string") if text else t.named(*INTS, *FLOATS))
    pairs = list(zip(t.cols[name], t.cols[other]))
    return f"col({name!r}) {op} col({other!r})", [COMPARE[op](a, b) for a, b in pairs]


@step
def filter(q: Query) -> tuple[str, Table]:
    text, mask = predicate(q)
    return f".filter({text})", q.table.kept([i for i, m in enumerate(mask) if m])


def _arith(q: Query) -> tuple[str, str, list[Any]]:
    t = q.table
    name = q.pick(t.named(*INTS, "double"))
    kind = t.types[name]
    op, fn = q.pick(
        [
            ("+", lambda a, b: a + b),
            ("-", lambda a, b: a - b),
            ("*", lambda a, b: a * b),
            ("//", lambda a, b: a // b),
            ("%", lambda a, b: a % b),
        ]
    )
    if op in ("//", "%"):
        if kind == "double":
            raise Skip("a float floor division has no rule here")
        value = q.pick([2, 3, 7])
        text, pairs = f"col({name!r}) {op} {value}", [(v, value) for v in t.cols[name]]
    elif q.flag():
        other = q.pick([n for n in t.named(kind)])
        text, pairs = f"col({name!r}) {op} col({other!r})", list(zip(t.cols[name], t.cols[other]))
    else:
        value = q.pick([1, 2, 3] if kind != "double" else [2.0, 0.5, 1e300])
        text, pairs = f"col({name!r}) {op} {value!r}", [(v, value) for v in t.cols[name]]
    out = [None if a is None or b is None else fn(a, b) for a, b in pairs]
    if q.sources["T"].raw and any(v is not None and v < 0 for v in out) and kind == "uint64":
        raise Skip("a block of small integers is int64, which does not wrap at 0")
    return text, kind, [wrap(v, kind) if v is not None and kind in INTS else v for v in out]


def _cast(q: Query) -> tuple[str, str, list[Any]]:
    t = q.table
    name = q.pick(t.named(*INTS, "bool", "float", "string"))
    kind = t.types[name]
    if kind == "string":
        low, high = INTS["int64"]
        whole = [int(v) if v and re.fullmatch("-?[0-9]+", v) else None for v in t.cols[name]]
        cells = [v if v is not None and low <= v <= high else None for v in whole]
        return f"col({name!r}).cast('int64')", "int64", cells
    to = q.pick(["float64"] if kind == "float" else ["float64", "string", "int64"])
    if to == "int64" and kind == "uint64":
        raise Skip("may not fit")
    fn = {"float64": float, "int64": int, "string": lambda v: str(v).lower()}[to]
    cells = [None if v is None else fn(v) for v in t.cols[name]]
    return f"col({name!r}).cast({to!r})", {"float64": "double"}.get(to, to), cells


def _small(q: Query) -> tuple[str, str, list[Any]]:
    """The ops of one row: fill, text and tests."""
    t = q.table
    form = q.pick(["fill", "upper", "size", "divide", "mask"])
    if form == "mask":
        text, cells = predicate(q)
        return text, "bool", cells
    if form == "divide":
        name = q.pick(t.named("int64", "double"))
        value = q.pick([2.0, -4.0, 0.5])
        return (
            f"col({name!r}) / {value!r}",
            "double",
            [None if v is None else float(v) / value for v in t.cols[name]],
        )
    if form == "fill":
        name = q.pick(t.named("int64", "double", "string"))
        value = {"int64": 5, "double": 0.5, "string": "gone"}[t.types[name]]
        cells = [value if v is None else v for v in t.cols[name]]
        return f"col({name!r}).fill_null({value!r})", t.types[name], cells
    name = q.pick(t.named("string"))
    if form == "size":
        cells = [None if v is None else len(v.encode()) for v in t.cols[name]]
        return f"col({name!r}).str.len_bytes()", "int64", cells
    cells = [None if v is None else v.upper() for v in t.cols[name]]
    return f"col({name!r}).str.to_uppercase()", "string", cells


@step
def with_column(q: Query) -> tuple[str, Table]:
    text, kind, cells = q.pick([_arith, _cast, _small])(q)
    name = q.fresh()
    double = re.search(r" \S+ -?\d+(\.|e)", text)  # an op with a double gives one
    mixed = reads(text, q.table.mixed) and not double and ".len_bytes(" not in text
    after = q.table.plus(name, kind, cells, mixed)
    return f".with_column({name!r}, {text})", after


def _running(cells: list[Any], fn: Callable[[list[Any]], Any]) -> list[Any]:
    held: list[Any] = []
    out = []
    for v in cells:
        if v is not None:
            held.append(v)
        out.append(None if v is None else fn(held))
    return out


def _cum_sum(kind: str, cells: list[Any]) -> tuple[str, list[Any]]:
    out, running = [], 0
    if kind in FLOATS:
        if len(cells) > 400:
            raise Skip("a long prefix sum")
        return kind, _running(cells, float_sum if kind == "double" else single_sum)
    for v in cells:
        running += v or 0
        out.append(None if v is None else running)
    return wide(kind), out


def _cum_best(most: bool) -> Callable[[str, list[Any]], tuple[str, list[Any]]]:
    def fn(kind: str, cells: list[Any]) -> tuple[str, list[Any]]:
        out, top = [], None
        for v in cells:
            # An equal value, such as -0.0 after 0.0, does not take the place.
            if top is None or isnan(top) or (v is not None and (v > top if most else v < top)):
                top = v if v is not None else top
            out.append(None if v is None else top)
        return kind, out

    return fn


def _shift(n: int) -> Callable[[str, list[Any]], tuple[str, list[Any]]]:
    def fn(kind: str, cells: list[Any]) -> tuple[str, list[Any]]:
        size = len(cells)
        return kind, [cells[i - n] if 0 <= i - n < size else None for i in range(size)]

    return fn


def _fill(back: bool) -> Callable[[str, list[Any]], tuple[str, list[Any]]]:
    def fn(kind: str, cells: list[Any]) -> tuple[str, list[Any]]:
        out, held = [], None
        for v in reversed(cells) if back else cells:
            held = held if v is None else v
            out.append(held)
        return kind, out[::-1] if back else out

    return fn


def _rank(method: str) -> Callable[[str, list[Any]], tuple[str, list[Any]]]:
    def fn(kind: str, cells: list[Any]) -> tuple[str, list[Any]]:
        # series.rst: a NaN gets a null rank.
        cells = [None if isnan(v) else v for v in cells]
        rows = arrange(cells, [i for i, v in enumerate(cells) if v is not None], False, True)
        spans: dict[Any, list[int]] = {}
        for at, i in enumerate(rows, 1):
            spans.setdefault(key_of(cells[i]), []).append(at)
        dense = {k: d for d, k in enumerate(spans, 1)}
        rank = {
            "average": lambda k: sum(spans[k]) / len(spans[k]),
            "min": lambda k: float(spans[k][0]),
            "dense": lambda k: float(dense[k]),
        }[method]
        return "double", [None if v is None else rank(key_of(v)) for v in cells]

    return fn


def _rolling(op: str, width: int) -> Callable[[str, list[Any]], tuple[str, list[Any]]]:
    def fn(kind: str, cells: list[Any]) -> tuple[str, list[Any]]:
        out: list[Any] = []
        for i in range(len(cells)):
            held = [v for v in cells[max(0, i - width + 1) : i + 1] if v is not None]
            out.append(frame_value(op, kind, held) if len(held) == width else None)
        return "double" if op == "mean" else kind, out

    return fn


def frame_value(op: str, kind: str, held: list[Any]) -> Any:
    """The aggregate ``op`` of the values of one frame, where a sum past the type is null."""
    if op == "sum" and kind in INTS:
        return fitting(kind, sum(held))
    return AGGS[op].value(kind, held, Table({}, {}), [])[1]


def fits_in(kind: str, v: Any) -> bool:
    low, high = INTS.get(kind, (v, v))
    return v is None or kind not in INTS or low <= v <= high


def fitting(kind: str, v: Any) -> Any:
    return v if fits_in(kind, v) else None


SCANS: dict[str, tuple[tuple[str, ...], str, Callable[..., tuple[str, list[Any]]]]] = {
    "cum_sum": (NUMERIC[:-1], "cum_sum()", _cum_sum),
    "cum_max": (("int64", "uint64", "double"), "cum_max()", _cum_best(True)),
    "cum_min": (("int64", "uint64", "double"), "cum_min()", _cum_best(False)),
    "shift": (KEYS, "shift(2)", _shift(2)),
    "lead": (KEYS, "shift(-1)", _shift(-1)),
    "forward_fill": (("int64", "double", "string"), "forward_fill()", _fill(False)),
    "backward_fill": (("int64", "double", "string"), "backward_fill()", _fill(True)),
    "rank": (("int64", "uint64", "double"), "rank()", _rank("average")),
    "rank_min": (("int64", "uint64", "double"), "rank('min')", _rank("min")),
    "rank_dense": (("int64", "uint64", "double"), "rank('dense')", _rank("dense")),
}
ROLLS = {
    f"rolling_{op}": (("int64", "uint64", "double"), f"rolling_{op}(3)", _rolling(op, 3))
    for op in ("sum", "mean", "min", "max")
}


def _scan(q: Query, over: bool) -> tuple[str, Table]:
    q.settle()
    t = q.table
    label = q.pick([*SCANS, *ROLLS])
    kinds, text, fn = {**SCANS, **ROLLS}[label]
    name, out = q.pick(t.named(*kinds)), q.fresh()
    q.seen[label] += 1
    text = f"col({name!r}).{text}"
    mixed = name in t.mixed and follows(lambda k: fn(k, [])[0], kinds)
    is_sum = label == "cum_sum"
    if not over:
        kind, cells = fn(t.types[name], t.cols[name])
        if is_sum and kind in INTS:
            cells = [fitting(kind, v) for v in cells]
        return f".with_column({out!r}, {text})", t.plus(out, kind, cells, mixed)
    keys = q.some([k for k in t.named(*WINDOW_KEYS) if k != name], 1, 2)
    cells = [None] * t.rows
    kind = fn(t.types[name], [])[0]
    for rows in groups_of(t, keys):
        for i, v in zip(rows, fn(t.types[name], [t.cols[name][i] for i in rows])[1]):
            cells[i] = fitting(kind, v) if is_sum and kind in INTS else v
    after = t.plus(out, kind, cells, mixed)
    return f".with_column({out!r}, {text}.over({keys!r}))", after


@step
def scan(q: Query) -> tuple[str, Table]:
    return _scan(q, False)


@step
def scan_over(q: Query) -> tuple[str, Table]:
    return _scan(q, True)


@step
def group_by(q: Query) -> tuple[str, Table]:
    labels = q.draw(st.lists(st.sampled_from(AGG_BAG), min_size=1, max_size=5))
    if any(AGGS[x].ordered for x in labels):
        q.settle()
    t = q.table
    keys = q.some(t.named(*KEYS), 0, 3)
    dropna = q.flag()
    groups = groups_of(t, keys) if keys else [list(range(t.rows))]
    if dropna:
        groups = [g for g in groups if all(t.cols[k][g[0]] is not None for k in keys)]
    types = {k: t.types[k] for k in keys}
    cols = {k: [positive_zero(t.cols[k][g[0]]) for g in groups] for k in keys}
    specs, mixed = [], t.mixed & set(keys)
    for label in labels:
        agg = AGGS[label]
        names = [n for n in t.named(*agg.kinds) if n not in keys]
        if not names or ("'r'" in agg.text and t.uid != ("r",)):
            continue
        name = q.pick(names + [n for n in names if are_close(t.cols[n])] * 2)
        out = f"g{len(specs)}"
        while out in types:
            out += "_"
        try:
            values = [agg.value(t.types[name], [t.cols[name][i] for i in g], t, g) for g in groups]
        except Skip:
            continue
        types[out] = values[0][0] if values else agg.value(t.types[name], [], t, [])[0]
        cols[out] = [c for _, c in values]
        q.seen[f"close {label}"] += are_close(t.cols[name])
        specs.append(f"{agg.text.format(c=f'col({name!r})')}.alias({out!r})")
        mixed |= {out} if name in t.mixed and agg_follows(agg, t.types[name], t) else set()
        q.seen[label] += 1
        q.seen["float group sum"] += label in ("sum", "mean") and t.types[name] in FLOATS
    if not specs:
        raise Skip("no aggregate fits")
    text = f".group_by({keys!r}, dropna={dropna}).agg({', '.join(specs)})"
    order = min(t.order, 1) if keys else 2
    q.seen["close group keys"] += any(are_close(t.cols[k]) for k in keys)
    return text, Table(types, cols, tuple(keys), order, mixed=mixed)


def agg_follows(agg: Agg, kind: str, t: Table) -> bool:
    return kind.startswith("list") or follows(lambda k: agg.value(k, [], t, [])[0], agg.kinds)


@step
def agg_over(q: Query) -> tuple[str, Table]:
    """An aggregate of each group, given to every row of the group."""
    t = q.table
    label = q.pick(["sum", "mean", "min", "max", "count", "len", "n_unique", "median", "var"])
    agg = AGGS[label]
    name = q.pick(t.named(*agg.kinds))
    keys, out = q.some([k for k in t.named(*KEYS) if k != name], 1, 2), q.fresh()
    kind, cells = agg.value(t.types[name], [], t, [])[0], [None] * t.rows
    groups = groups_of(t, keys)
    for g in groups:
        value = agg.value(t.types[name], [t.cols[name][i] for i in g], t, g)[1]
        for i in g:
            cells[i] = value
    text = agg.text.format(c=f"col({name!r})")
    mixed = name in t.mixed and agg_follows(agg, t.types[name], t)
    after = t.plus(out, kind, cells, mixed)
    return f".with_column({out!r}, {text}.over({keys!r}))", after


def positive_zero(v: Any) -> Any:
    """A key as the engine gives it back: -0.0 is 0.0."""
    return 0.0 if isinstance(v, float) and v == 0 else v


@step
def sort(q: Query) -> tuple[str, Table]:
    keys = q.some(q.table.named(*KEYS), 1, 3)
    if q.table.uid is None or not set(q.table.uid) <= set(keys):
        q.settle()
    desc = [q.flag() for _ in keys]
    last = [q.flag() for _ in keys]
    rows = sorted_rows(q.table, keys, desc, last)
    return f".sort_by_multi({keys!r}, {desc!r}, {last!r})", q.table.kept(rows, 2)


@step
def sort_one(q: Query) -> tuple[str, Table]:
    q.settle()
    key, desc, last = q.pick(q.table.named(*KEYS)), q.flag(), q.flag()
    rows = sorted_rows(q.table, [key], [desc], [last])
    return f".sort({key!r}, descending={desc}, nulls_last={last})", q.table.kept(rows, 2)


@step
def unique(q: Query) -> tuple[str, Table]:
    q.settle()
    keys = q.some(q.table.named(*KEYS), 1, 3)
    rows = [g[0] for g in groups_of(q.table, keys)]
    return f".unique({keys!r})", q.table.kept(rows)


@step
def cut(q: Query) -> tuple[str, Table]:
    """The steps that keep a run of rows."""
    q.settle()
    n, rows = q.pick([0, 1, 3, 10, 100]), list(range(q.table.rows))
    form = q.pick(["head", "slice", "slice", "reverse", "top"])
    if form == "head":
        return f".head({n})", q.table.kept(rows[:n])
    if form == "slice":
        at = q.pick([0, 1, 7, 50])
        return f".slice({at}, {n})", q.table.kept(rows[at : at + n])
    if form == "reverse":
        return ".reverse()", q.table.kept(rows[::-1])
    key, up = q.pick(q.table.named(*INTS, *FLOATS, "string")), q.flag()
    held = [i for i in rows if q.table.cols[key][i] is not None]
    keep = arrange(q.table.cols[key], held, not up, True)[:n]
    return f".top_k({n}, by={key!r}, reverse={up})", q.table.kept(keep)


@step
def tail(q: Query) -> tuple[str, Table]:
    q.settle()
    n = q.pick([0, 1, 3, 10, 100])
    return f".tail({n})", q.table.kept(list(range(q.table.rows))[-n:] if n else [])


@step
def pick_of_group(q: Query) -> tuple[str, Table]:
    q.settle()
    t = q.table
    keys = q.some(t.named(*WINDOW_KEYS), 1, 2)
    if len(keys) == len(t.types):
        raise Skip("no other column")
    n, form = q.pick([1, 2]), q.pick(["head", "tail", "nth"])
    cut = {"head": slice(0, n), "tail": slice(-n, None), "nth": slice(n, n + 1)}[form]
    rows = sorted(i for g in groups_of(t, keys) for i in g[cut])
    return f".group_by({keys!r}, dropna=False).{form}({n})", t.kept(rows)


@step
def select(q: Query) -> tuple[str, Table]:
    t = q.table
    names = q.some(list(t.types), 1, len(t.types))
    uid = t.uid if t.uid is not None and set(t.uid) <= set(names) else None
    free = any(isinstance(v, OPEN) for n in names for v in t.cols[n])
    if uid is None and t.order < 2 and (free or sum(map(t.loose, names)) > 1):
        raise Skip("rows that no exact column tells apart")
    types, cols = {n: t.types[n] for n in names}, {n: t.cols[n] for n in names}
    lane = t.lane if t.lane in names else ""
    out = Table(types, cols, uid, t.order, lane, t.mixed & set(names), t.joined)
    return f".select(*{names!r})", out


@step
def row_index(q: Query) -> tuple[str, Table]:
    q.settle()
    t, name = q.table, q.fresh("i")
    types, cols = {name: "int64", **t.types}, {name: list(range(t.rows)), **t.cols}
    return f".with_row_index({name!r})", Table(types, cols, (name,), 2, mixed=t.mixed)


@step
def explode(q: Query) -> tuple[str, Table]:
    t = q.table
    name = q.pick([n for n, k in t.types.items() if k.startswith("list") and not t.loose(n)])
    rows, cells = [], []
    for i, v in enumerate(t.cols[name]):
        for x in v or [None]:
            rows.append(i)
            cells.append(x)
    others = [c for n, c in t.cols.items() if n != name and t.types[n].startswith("list")]
    if sum(length(c[i]) for c in others for i in rows) > 10**6:
        raise Skip("each row copies the other lists")
    out = t.kept(rows)
    out.cols[name], out.uid = cells, None
    out.types = {**t.types, name: t.types[name][len("list<item: ") : -1]}
    return f".explode({name!r})", out


@step
def unpivot(q: Query) -> tuple[str, Table]:
    t = q.table
    kind = q.pick(["int64", "double", "string"])
    # Text columns held in different forms are refused as different types.
    values = q.some(t.named(kind), 1, 1 if kind == "string" else 3)
    ids = [n for n in t.types if n not in values and t.types[n] not in NESTED]
    if {"variable", "value"} & set(ids):
        raise Skip("the names are taken")
    rows = [i for _ in values for i in range(t.rows)]
    cols = {n: [t.cols[n][i] for i in rows] for n in ids}
    cols["variable"] = [v for v in values for _ in range(t.rows)]
    cols["value"] = [c for v in values for c in t.cols[v]]
    types = {**{n: t.types[n] for n in ids}, "variable": "string", "value": kind}
    uid = None if t.uid is None or not set(t.uid) <= set(ids) else (*t.uid, "variable")
    mixed = t.mixed & set(ids) | ({"value"} if set(values) <= t.mixed else set())
    # The docs: the rows of each slice of the input are listed by value column.
    lane = "variable" if t.order == 2 else ""
    return f".unpivot({ids!r}, {values!r})", Table(types, cols, uid, 0, lane, mixed)


def right_side(q: Query, types: dict[str, str], keys: dict[str, str], rows: int) -> str:
    """A second table; ``keys`` maps its key columns to the left ones they draw
    most of their values from. Returns the name the query reads it by."""
    seed = q.draw(st.integers(0, 7))
    rng = random.Random(seed)
    cols = {}
    for n, kind in types.items():
        pool, nulls = q.pick(pools_of(kind)[1:]), q.pick([0, 0, 2])
        cells = make_values(kind, pool, nulls, seed, rows)
        if n in keys and q.table.rows:
            held = [v for v in q.table.cols[keys[n]] if fits_in(kind, v)] or [None]
            cells = [rng.choice(held) if rng.random() < 0.7 else v for v in cells]
        cols[n] = cells
    name = f"R{len(q.sources)}"
    q.sources[name] = cut_blocks(q, Table(types, cols, None))
    return name


def cut_blocks(q: Query, table: Table) -> Source:
    sizes = q.draw(st.lists(st.sampled_from([0, 1, 2, 5, 9]), max_size=5))
    blocks, left = [], table.rows
    for size in sizes:
        blocks.append(min(size, left))
        left -= blocks[-1]
    forms = {n: q.pick(forms_of(k)) for n, k in table.types.items()}
    return Source(table, (*blocks, left), forms)


def forms_of(kind: str) -> tuple[str, ...]:
    if kind == "string":
        return FORMS
    if kind == "binary":
        return ("plain", "sliced", "view", "large")
    return ("plain", "sliced", "dict") if kind == "int64" else ("plain", "sliced")


@step
def join(q: Query) -> tuple[str, Table]:
    t = q.table
    how = q.pick(["inner", "left", "right", "outer", "semi", "anti"])
    keys = q.some(of_one_type(q, t.named(*KEYS)), 1, 2)
    nulls_equal = q.flag()
    extra = {"rr": "int64", "w": q.pick(["int64", "double", "string"])}
    if any(n in t.types for n in ("rr", "w", "rr_right", "w_right")):
        raise Skip("joined before")
    rows = q.pick([0, 1, 4, 12])
    name = right_side(q, {**{k: t.types[k] for k in keys}, **extra}, {k: k for k in keys}, rows)
    right = q.sources[name].table
    right.cols["rr"] = list(range(rows))
    book: dict[Any, list[int]] = {}
    for g in groups_of(right, keys):
        cells = [right.cols[k][g[0]] for k in keys]
        if nulls_equal or None not in cells:
            book[tuple(map(key_of, cells))] = g
    pairs: list[tuple[int | None, int | None]] = []
    for i in range(t.rows):
        hits = book.get(tuple(key_of(t.cols[k][i]) for k in keys), [])
        if how == "semi" and hits or how == "anti" and not hits:
            pairs.append((i, None))
        elif how not in ("semi", "anti"):
            pairs += [(i, j) for j in hits] or ([(i, None)] if how in ("left", "outer") else [])
    if how in ("right", "outer"):
        met = {j for _, j in pairs}
        pairs += [(None, j) for j in range(rows) if j not in met]
    if len(pairs) > 20_000:
        raise Skip("too many pairs")
    types, cols = dict(t.types), t.take([i for i, _ in pairs])
    uid = t.uid
    if how not in ("semi", "anti"):
        types.update(extra)
        picked = right.take([j for _, j in pairs])
        cols.update({n: picked[n] for n in extra})
        for k in keys:
            cols[k] = [
                picked[k][at] if i is None else v
                for at, ((i, _), v) in enumerate(zip(pairs, cols[k]))
            ]
        uid = None if uid is None else tuple(dict.fromkeys((*uid, "rr")))
    q.seen["close join keys"] += any(are_close(t.cols[k]) for k in keys) and len(pairs) > 0
    text = f".join({name}, on={keys!r}, how={how!r}, nulls_equal={nulls_equal})"
    joined = t.order == 2 or t.joined
    after = Table(types, cols, uid, min(t.order, 1), "", t.mixed, joined)
    return text, after


def of_one_type(q: Query, names: Iterable[str]) -> list[str]:
    """The columns that a trace does not give in two number types; joins.rst asks for one."""
    return [n for n in names if n not in q.table.mixed]


@step
def asof(q: Query) -> tuple[str, Table]:
    q.settle()
    t = q.table
    on = q.pick(of_one_type(q, t.named("int64", "uint64", "double")))
    by = q.some([n for n in t.named("int64", "string") if n != on], 0, 1)
    if any(n in t.types for n in ("rr", "rr_right")):
        raise Skip("joined before")
    way = q.pick(["backward", "forward", *["nearest"] * (t.types[on] in INTS)])
    keys, whole = [*by, on], ("int64", "uint64")
    kinds = {k: q.pick(whole) if t.types[k] in whole else t.types[k] for k in keys}
    name = right_side(q, {**kinds, "rr": "int64"}, {k: k for k in keys}, 8)
    right = q.sources[name].table
    right.cols["rr"] = list(range(8))
    rows = sorted_rows(t, keys, [False] * len(keys), [True] * len(keys))
    found: list[int | None] = []
    for i in rows:
        at = t.cols[on][i]
        near_rows = [
            j
            for j in range(8)
            if at is not None
            and right.cols[on][j] is not None
            and all(t.cols[k][i] is not None and t.cols[k][i] == right.cols[k][j] for k in by)
            and (way != "backward" or right.cols[on][j] <= at)
            and (way != "forward" or right.cols[on][j] >= at)
        ]

        def rank(j: int, at: Any = at) -> Any:
            # The last of equal times that are not ahead, and the first of those ahead.
            far = right.cols[on][j]
            back = way == "backward" or way == "nearest" and far <= at
            return (
                abs(far - at) if way == "nearest" else 0,
                -far if way == "backward" else far,
                -j if back else j,
            )

        found.append(min(near_rows, key=rank, default=None))
        q.seen["asof of two types"] += bool(near_rows) and kinds[on] != t.types[on]
    text = f".asof({name}, on={on!r}, by={by!r}, direction={way!r})"
    return text, t.kept(rows).plus("rr", "int64", found)


@step
def concat(q: Query) -> tuple[str, Table]:
    t = q.table
    if any(t.loose(n) for n in t.types) or any(k not in ARROW for k in t.types.values()):
        raise Skip("no second table of this shape")
    if len(of_one_type(q, t.types)) < len(t.types):
        raise Skip("no second table of this shape")
    name = right_side(q, dict(t.types), {n: n for n in t.types}, q.pick([0, 1, 7]))
    other = q.sources[name].table
    cols = {n: c + other.cols[n] for n, c in t.cols.items()}
    after = Table(t.types, cols, None, t.order, "", t.mixed, t.joined)
    return f".concat({name})", after


def _frame_cells(cells: list[Any], at: int, before: int | None, after: int | None) -> list[Any]:
    low = 0 if before is None else max(0, at - before)
    high = len(cells) if after is None else at + after + 1
    return [v for v in cells[low:high] if v is not None]


def ntile(rows: int, tiles: int, at: int) -> int:
    small, extra = divmod(rows, tiles)
    edge = extra * (small + 1)
    return at // (small + 1) + 1 if at < edge else extra + (at - edge) // max(small, 1) + 1


def _window_spec(q: Query, out: str) -> tuple[tuple[Any, ...], str, Callable[..., Any]]:
    """A spec, its type and ``fn(cells, order, at)`` over one ordered partition."""
    t = q.table
    form = q.pick(["number", "rank", "lag", "ends", "running", "frame", "ntile"])
    if form == "number":
        return ("row_number", out), "int64", lambda c, o, i: i + 1
    if form == "rank":
        if q.flag():
            return ("rank", out), "int64", lambda c, o, i: o.index(o[i]) + 1
        return ("dense_rank", out), "int64", lambda c, o, i: len(set(o[: i + 1]))
    if form == "ntile":
        return ("ntile", 3, out), "int64", lambda c, o, i: ntile(len(o), 3, i)
    if form in ("lag", "ends"):
        name = q.pick(t.named("int64", "double", "string", "uint64"))
        kind = t.types[name]
        if form == "ends":
            return q.pick(
                [
                    (("first_value", name, out), kind, lambda c, o, i: c[0]),
                    (("last_value", name, out), kind, lambda c, o, i: c[-1]),
                    (
                        ("nth_value", name, 2, out),
                        kind,
                        lambda c, o, i: c[1] if len(c) > 1 else None,
                    ),
                    (("fill_forward", name, out), kind, lambda c, o, i: _fill(False)("", c)[1][i]),
                ]
            )
        n, op = q.pick([1, 3]), q.pick(["lag", "lead"])
        sign = -n if op == "lag" else n
        return (
            (op, name, n, out),
            kind,
            lambda c, o, i: c[i + sign] if 0 <= i + sign < len(c) else None,
        )
    before, after = q.pick([None, 0, 2]), q.pick([None, 0, 1])
    if form == "running":
        op, before, after = q.pick(["sum", "min", "max"]), None, 0
    else:
        op = q.pick(["sum", "min", "max", "count", "mean", "count_distinct", "collect", "var"])
    name = q.pick(t.named("int64", "uint64", "double"))
    kind = t.types[name]
    spec = (
        (f"running_{op}", name, out)
        if form == "running"
        else (f"frame_{op}", name, before, after, out)
    )

    def value(c: list[Any], o: list[Any], i: int) -> Any:
        held = _frame_cells(c, i, before, after)
        if op == "count":
            return len(held)
        if op == "count_distinct":
            return len(set(map(key_of, held)))
        if op == "collect":
            return held
        if not held:
            return None
        if form == "running" and op != "sum":
            return _cum_best(op == "max")(kind, held)[1][-1]
        return frame_value(op, kind, held)

    out_kind = {
        "count": "int64",
        "count_distinct": "int64",
        "mean": "double",
        "var": "double",
        "collect": f"list<item: {kind}>",
    }.get(op, kind)
    return spec, out_kind, value


@step
def window(q: Query) -> tuple[str, Table]:
    q.settle()
    t = q.table
    if t.rows > 1000:
        raise Skip("a quadratic model")
    part = q.some(t.named(*WINDOW_KEYS), 0, 2)
    order = q.some([n for n in t.named(*WINDOW_KEYS) if n not in part], 1, 2)
    specs = [_window_spec(q, f"w{i}") for i in range(q.pick([1, 2]))]
    if any(f"w{i}" in t.types for i in range(2)):
        raise Skip("windowed before")
    keys = [*part, *order]
    rows = sorted_rows(t, keys, [False] * len(keys), [True] * len(keys))
    out = t.kept(rows)
    ends = groups_of(out, part) if part else [list(range(out.rows))]
    for (spec, kind, fn), i in zip(specs, range(2)):
        cells: list[Any] = [None] * out.rows
        value = next((x for x in spec[1:2] if x in out.cols), None)
        for g in ends:
            held = [out.cols[value][j] for j in g] if value else []
            peers = [tuple(key_of(out.cols[k][j]) for k in order) for j in g]
            for at, j in enumerate(g):
                cells[j] = fn(held, peers, at)
        fixed = spec[0] in ("frame_count", "frame_count_distinct", "frame_mean", "frame_var")
        out = out.plus(f"w{i}", kind, cells, value in t.mixed and not fixed)
    return f".window({part!r}, {order!r}, {[s for s, _, _ in specs]!r})", out


@step
def pivot(q: Query) -> tuple[str, Table]:
    q.settle()
    t = q.table
    on = q.pick(t.named("string"))
    index = q.pick([n for n in t.named("int64", "string", "uint64") if n != on])
    value = q.pick([n for n in t.named("int64", "double") if n not in (on, index)])
    agg = q.pick(["first", "last", "sum", "min", "max"])
    rows = [i for i in range(t.rows) if t.cols[index][i] is not None]
    heads = sorted({v for v in t.cols[on] if v is not None}, key=str.encode)
    if len(heads) > 20 or index in heads or any(h == "" or "\0" in h for h in heads):
        raise Skip("too wide, a name is taken, or no name for a column")
    groups = sorted(groups_of(t, [index], rows), key=lambda g: t.cols[index][g[0]])
    types, cols = {index: t.types[index]}, {index: [t.cols[index][g[0]] for g in groups]}
    for head in heads:
        cells = [[t.cols[value][i] for i in g if t.cols[on][i] == head] for g in groups]
        types[head] = AGGS[agg].value(t.types[value], [], t, [])[0]
        cols[head] = [AGGS[agg].value(t.types[value], c, t, [])[1] if c else None for c in cells]
    text = f".pivot({index!r}, {on!r}, {value!r}, {agg!r})"
    mixed = t.mixed & {index} | (set(heads) if value in t.mixed else set())
    return text, Table(types, cols, (index,), mixed=mixed)


def relabel(q: Query, name: str, text: str, before: Table) -> None:
    """Follow the row labels that an eager ``tail`` gives when it drops a row. A pivot of
    a labelled frame has its key as the index. with_row_index drops the index, and so does a
    join on other columns."""
    if q.dropped:
        q.barred |= {"eager"}  # this step may read the column
    joined = name == "join" and f"{q.key!r}" not in text[text.index("on=[") : text.index("]")]
    if (name == "row_index" or joined) and q.key in before.types:
        q.dropped = q.key
    if name == "pivot":
        q.key = next(iter(q.table.types)) if q.labelled or q.key else ""
    elif name in ("row_index", "unpivot", "group_by", "join", "concat"):
        q.key = ""  # concat: pandas-index.rst, a part with no index makes the key a plain column
    if name in ("row_index", "unpivot", "group_by", "join", "pivot", "select"):
        q.labelled = False
    elif name == "tail" and q.table.rows < before.rows and not q.key:
        q.labelled = True


WEIGHTS = {
    "group_by": 5,
    "join": 4,
    "sort": 3,
    "sort_one": 2,
    "window": 4,
    "scan": 3,
    "scan_over": 3,
    "filter": 3,
    "with_column": 3,
    "pivot": 4,
    "explode": 4,
    "asof": 2,
}


# Pairs of a type and the pools of two sorts of blocks, which a trace gives in two types.
# trace_viewer.rst: integers past int64 are uint64 and a float makes float64.
# columnar-engine.rst: repeated text is a dictionary.
CHANGES: dict[str, tuple[str, list[Any], list[Any]]] = {
    "int64, double": ("double", [0, 1, 2, 5], [0.5, 2.5, 1e-7, 2e-7, 2.0]),
    "int64, uint64": ("uint64", [1, 2, 7], [2**63, 2**64 - 1, 5]),
    "text, dictionary": ("string", ["a", "b", "c", "", "name-long-enough"], ["a"]),
    "int64": ("int64", [-1, 2, 7], [5]),
}


@st.composite
def changing_tables(draw: Callable[..., Any]) -> Source:
    """A trace with the row id ``r`` whose blocks hold a column in two types."""
    blocks = tuple(draw(st.lists(st.sampled_from([1, 2, 3, 8, 17]), min_size=2, max_size=5)))
    rng = random.Random(draw(st.integers(0, 255)))
    ids = list(range(sum(blocks)))
    out = Source(Table({"r": "int64"}, {"r": ids}, ("r",), 0), blocks, {"r": "plain"}, {"r": ids})
    for name in ("k", *(f"v{i}" for i in range(draw(st.integers(1, 3))))):
        change = draw(st.sampled_from([*CHANGES]))
        nulls = draw(st.sampled_from([0, 0, 2]))
        no_value = change == "int64" or draw(st.integers(0, 7)) == 0
        kind, low, high = CHANGES[change]
        first = draw(st.booleans())
        cells: list[Any] = []
        for b, size in enumerate(blocks):
            pool = low if (b % 2 == 0) == first else high
            # The first value is the one that decides the type.
            block = [pool[0], *(rng.choice(pool) for _ in range(size - 1))]
            cells += [
                rng.choice([None, MISSING]) if (i or no_value) and rng.random() * 10 < nulls else v
                for i, v in enumerate(block)
            ]
        if high[0] not in cells:
            cells[blocks[0] * first] = high[0]
        out.raw[name] = cells
        held = [
            None if v == MISSING else float(v) if kind == "double" and v is not None else v
            for v in cells
        ]
        out.table = out.table.plus(name, kind, held, kind in ("double", "uint64"))
        out.forms[name] = change
    return out


@st.composite
def base_tables(
    draw: Callable[..., Any], kinds: tuple[str, ...] = ALL_KINDS, close: bool = False
) -> Source:
    """A table with the row id ``r``, a key column ``k`` and 1 to 4 more."""
    shape = draw(st.lists(st.sampled_from([0, 1, 2, 3, 8, 17, 64]), min_size=1, max_size=7))
    big = draw(st.sampled_from([1, 1, 1, 1, 1, 1, 1, 30]))
    blocks = tuple(b * big for b in shape)
    rows = sum(blocks)
    columns = [("k", tuple(k for k in kinds if k in KEYS))]
    columns += [(f"v{i}", kinds) for i in range(draw(st.integers(1, 4)))]
    table = Table({"r": "int64"}, {"r": list(range(rows))}, ("r",))
    forms = {"r": "plain"}
    for name, choices in columns:
        near = close and name == "v0"
        kind = "double" if near else draw(st.sampled_from((*choices, "double", "double")))
        pool = "close" if near else draw(st.sampled_from(pools_of(kind)))
        cells = make_values(
            kind, pool, draw(st.sampled_from([0, 1, 5])), draw(st.integers(0, 15)), rows
        )
        void = draw(st.sampled_from(["none", "none", "first", "last", "even", "all"]))
        at = 0
        for b, size in enumerate(blocks):
            hit = {"first": b == 0, "last": b == len(blocks) - 1, "even": b % 2 == 0, "all": True}
            if hit.get(void):
                cells[at : at + size] = [None] * size
            at += size
        table = table.plus(name, kind, cells)
        forms[name] = draw(st.sampled_from(forms_of(kind)))
    return Source(table, blocks, forms)


BAG = [n for n in STEPS for _ in range(WEIGHTS.get(n, 1))]


# The first steps of a query: over doubles that lie close, or in the order of a join.
STARTS = {
    "close": [["group_by", "group_by", "group_by", "join"]],
    "joined": [["join"], ["cut"] * 4 + ["tail", "unique", "pivot"] + ["group_by"] * 3],
}
# What reads the place of a row.
PLACES = ("first", "last", "head", "tail", "slice", "unique", "pivot")


def add_steps(q: Query, count: int, focus: str) -> None:
    """Draw ``count`` steps that fit the table; three that do not fit end the query.
    One step in four is ``focus``, a step or a key of ``STARTS``."""
    bag = BAG + [focus] * (len(BAG) // 3 if focus in STEPS else 0)
    first = STARTS.get(focus, [])
    misses = 0
    while len(q.steps) < count and misses < 3:
        name = q.pick(first[len(q.steps)] if len(q.steps) < len(first) else bag)
        before = q.table
        held = before, q.text, dict(q.sources), Counter(q.seen), q.barred
        q.unsorted = False
        try:
            q.avoid(name)
            text, after = STEPS[name](q)
        except Skip:
            q.table, q.text, q.sources, q.seen, q.barred = held
            misses += 1
            continue
        q.table = after
        q.text += text
        q.steps.append(name)
        if q.unsorted:
            q.seen.update(f"joined, then {w}" for w in PLACES if f".{w}(" in text)
        relabel(q, name, text, before)


@st.composite
def queries(draw: Callable[..., Any], faults: tuple[Fault, ...], focus: str) -> Query:
    base = draw(changing_tables() if focus == "changing" else base_tables(close=focus == "close"))
    q = Query(draw, base.table, {"T": base}, faults)
    add_steps(q, draw(st.integers(1, 5)), focus)
    return q


@dataclass(frozen=True)
class Way:
    """One way to run a query. ``frame`` says how the rows are held."""

    frame: str = "flat"
    batch: int = 0
    budget: int = 0
    threads: int = 1
    run: str = "collect"

    @property
    def traits(self) -> set[str]:
        # The right side of a drawn join is smaller than the largest budget.
        budget = {"budget", *(["small budget"] if self.budget < 2**16 else [])}
        return {self.run, *(budget if self.budget else ())}

    @property
    def text(self) -> str:
        """The query around ``{q}``, over the names of :func:`names_for`."""
        if self.run == "eager":
            return "T{q}"
        plan = f"T.lazy().memory_budget({self.budget}){{q}}" if self.budget else "T.lazy(){q}"
        if self.run == "stream":
            return f"list({plan}.stream({self.batch}))"
        return f"{plan}.collect({self.batch})"


FRAMES = ("flat", "chunks", "parts", "view", "narrow")
FILES = ("table", "table, no index")
# A trace of plain JSON lines or of events; "read" when a scan has read its types before.
TRACES = ("lines", "lines, read", "events", "events, read")
# The types a table file gives back as they went in.
IN_FILE = {"int64", "uint64", "int32", "int8", "uint8", "double", "float", "bool", "string", LIST}
PLAIN = Way()


@st.composite
def ways(draw: Callable[..., Any], q: Query) -> list[Way]:
    """The plain way and a few that differ from it, one of each sort."""
    base = q.sources["T"].table
    rows = base.rows
    batches = [0, 1, 3, 17] if rows <= 200 else [0, 97, 1000]
    frame, batch, threads = (st.sampled_from(x) for x in (FRAMES, batches, [1, 2, 16]))
    if q.sources["T"].raw:
        budget = st.sampled_from([0, 0, 1, 65536])
        forms = [Way(f, draw(batch), draw(budget), draw(threads)) for f in TRACES]
        forms = [replace(way, budget=0) if way.traits & q.barred else way for way in forms]
        return [way for way in forms if not way.traits & q.barred]
    out = [
        PLAIN,
        Way(draw(frame), draw(batch), 0, draw(threads)),
        Way(draw(frame), draw(batch), draw(st.sampled_from([1, 512, 4096, 65536])), draw(threads)),
        Way(draw(frame), draw(batch), draw(st.sampled_from([0, 1])), draw(threads), "stream"),
        Way("flat", 0, 0, draw(threads), "eager"),
    ]
    if rows and set(base.types.values()) <= IN_FILE:
        budget = draw(st.sampled_from([0, 0, 1]))
        out.append(Way(draw(st.sampled_from(FILES)), draw(batch), budget, draw(threads)))
    return [way for way in out if not way.traits & q.barred]


def _narrow(array: pa.Array) -> pa.Array:
    """A block in a narrower type that ``DataFrame.concat`` widens back."""
    if array.null_count == len(array):
        return pa.nulls(len(array)) if len(array) and not pa.types.is_nested(array.type) else array
    if array.type == pa.float64():
        cells = [v for v in array.to_pylist() if v is not None]
        # -0.0 is no integer, and an int64 past 2**53 may round.
        if all(math.isfinite(v) and v == int(v) and abs(v) < 2**53 for v in cells) and not any(
            v == 0 and math.copysign(1, v) < 0 for v in cells
        ):
            return array.cast(pa.int64())
    if array.type == pa.uint64() and all((v or 0) < 2**63 for v in array.to_pylist()):
        return array.cast(pa.int64())
    return array


def trace_plan(source: Source, form: str, folder: Path) -> Any:
    """A plan over a trace that holds each block of ``source`` as one gzip member."""
    names = list(source.raw)
    rows = [{n: v for n, v in zip(names, row) if v != MISSING} for row in zip(*source.raw.values())]
    events = form.startswith("events")
    if events:
        rows = [{"name": "n", "ph": "X", "ts": i, "dur": 1, "args": a} for i, a in enumerate(rows)]
    path = write_traces(files_of([*source.blocks], rows, 1), folder)[0]
    if form.endswith("read"):
        TraceViewer(path).collect()
    plan = TraceViewer(path).lazy()
    if not events:
        return plan.select(*names)
    return plan.select(*(f"args.{n}" for n in names)).rename({f"args.{n}": n for n in names})


def frame_of(source: Source, form: str, folder: Path) -> Any:
    """The rows of ``source`` as a DataFrame, or a plan for ``parts`` and a file."""
    make = dftu.DataFrame.from_arrow
    if form in TRACES:
        return trace_plan(source, form, Path(tempfile.mkdtemp(dir=folder)))
    if form in FILES:
        path = f"{tempfile.mkdtemp(dir=folder)}/table.pfw.gz"
        options = TraceWriteOptions(member_size=400, build_index=form == "table")
        whole = pa.Table.from_batches(source.batches())
        make(whole).write_table(path, name="t", mode="overwrite", options=options)
        return dftu.scan_file(path)
    batches = source.batches(mixed=form == "parts")
    tables = [pa.Table.from_batches([b]) for b in batches]
    if form == "parts":
        return dftu.concat([make(t) for t in tables])
    whole = pa.Table.from_batches(batches)
    if form == "chunks":
        return make(whole, rechunk=False)
    if form == "view":
        rows, table = source.table.rows, source.table
        doubled = table.take([i // 2 if i % 2 else (i * 7) % rows for i in range(2 * rows)])
        junk = Source(Table(table.types, doubled), (2 * rows,), source.forms).batches()
        keep = pa.array([i % 2 == 1 for i in range(2 * rows)], pa.bool_())
        return make(pa.Table.from_batches(junk)).filter(dftu.Series(keep))
    if form == "narrow":
        parts = [
            make(pa.table([_narrow(c.combine_chunks()) for c in t.columns], names=t.schema.names))
            for t in tables
        ]
        typed = make(whole.slice(0, 0))
        return typed.concat(*parts)
    return make(whole)


def run(text: str, way: Way, sources: dict[str, Source], folder: Path) -> Table:
    """The answer the engine gives to the query ``text`` on ``way``."""
    Runtime(threads=way.threads)
    names: dict[str, Any] = {"col": dftu.col, "lit": dftu.lit, "when": dftu.when}
    names |= {"nan": NAN, "inf": INF}
    for name, source in sources.items():
        # A file holds only the table the query starts from.
        form = "chunks" if way.frame in (*FILES, *TRACES) and name != "T" else way.frame
        names[name] = frame_of(source, form, folder)
        if way.run != "eager" and form not in TRACES:
            names[name] = names[name].lazy()
    out = eval(way.text.format(q=text), names)
    if way.run != "stream":
        return read_result(out)
    parts = [read_result(x) for x in out]
    whole = parts[0] if parts else Table({}, {})
    for part in parts[1:]:
        assert part.types == whole.types, f"chunks of {whole.types} and {part.types}"
        for name, cells in part.cols.items():
            whole.cols[name] += cells
    return whole


# How a refusal names a step, where that is not how the query spells it.
NAMED = {"sort_by": "sort", "slice": "head", "filter": "top_k", "topk": "top_k"}


def steps_of(text: str) -> list[str]:
    """The steps of a query, each with its arguments."""
    out, depth = [""], 0
    for at, c in enumerate(text):
        if c == "." and not depth and text[at + 1].isalpha():
            out.append("")
        depth += (c in "([") - (c in ")]")
        out[-1] += c
    return out[1:]


def refused_after_pivot(text: str, error: str) -> bool:
    """Whether ``error`` is a step on the answer of a pivot that is past the budget. The
    columns of a pivot are known only after it ran, so such a step needs its whole input."""
    found = re.match(
        r"(?:deferred )?(\w+)(?:\.\w+)?(?: on)?(.*): its input is \d+ bytes, past the memory", error
    )
    steps = steps_of(text)
    pivots = [i for i, s in enumerate(steps) if s.startswith(".pivot(")]
    if not found or not pivots:
        return False
    names = {found[1], NAMED.get(found[1])}
    columns = set(re.findall(r"\w+", found[2]))
    return any(
        s[1:].partition("(")[0] in names and columns <= set(re.findall(r"\w+", s))
        for s in steps[pivots[0] + 1 :]
    )


def check(q: Query, way: Way, folder: Path, kept: list[Table] | None = None) -> str | None:
    """None when ``way`` gives the answer of the model, else what is wrong. What it gives is
    added to ``kept``."""
    try:
        got = run(q.text, way, q.sources, folder)
    except Exception as e:
        if way.budget and refused_after_pivot(q.text, str(e)):
            return None
        return f"{type(e).__name__}: {e}"
    if way.run == "stream" and not q.table.rows and not got.types:
        return None  # a stream of no rows may hold no chunk to read the types from
    want = q.table
    if way.run == "eager" and q.dropped:
        want = replace(
            want,
            types={n: k for n, k in want.types.items() if n != q.dropped},
            cols={n: c for n, c in want.cols.items() if n != q.dropped},
        )
    if kept is not None:
        kept.append(got)
    if way.frame in TRACES:
        widen(want, got)
    return judge(want, got, want.order > (1 if way.budget else 0))


def widen(want: Table, got: Table) -> None:
    """Give a number the wanted type, in a list too. The type of a trace column follows its
    values, and no docs say whether those of the rows that a filter drops count."""

    def fits(v: Any) -> bool:
        if isinstance(v, (list, tuple)):
            return all(map(fits, v))
        return v is None or v == v and abs(v) != INF and as_type(v) == v

    def cast(v: Any) -> Any:
        if isinstance(v, (list, tuple)):
            return type(v)(map(cast, v))
        return None if v is None else as_type(v)

    number = "(?:int64|uint64|double)"
    for name, kind in got.types.items():
        to = want.types.get(name, kind)
        if (
            name not in want.mixed
            or to == kind
            or re.sub(number, "", to) != re.sub(number, "", kind)
        ):
            continue
        as_type = float if "double" in to else int
        if re.search(number, kind) and all(map(fits, got.cols[name])):
            got.cols[name] = [*map(cast, got.cols[name])]
            got.types[name] = to


SERIES: dict[str, Callable[[list[Any]], Callable[[Any], bool]]] = {
    "n_unique": lambda c: lambda got: got == len({key_of(v) for v in c if v is not None}),
    "arg_max": lambda c: lambda got: got == (-1 if (at := _arg(c, True)) is None else at),
    "arg_min": lambda c: lambda got: got == (-1 if (at := _arg(c, False)) is None else at),
    "mode": lambda c: lambda got: same_cell(mode(c), got.to_arrow().to_pylist()),
}


def mode(cells: list[Any]) -> list[Any]:
    """The value whose count reaches the top first."""
    seen: Counter[Any] = Counter()
    top: list[Any] = []
    for v in cells:
        if v is not None and not isnan(v):
            seen[v] += 1
            top = [positive_zero(v)] if seen[v] > seen[top[0] if top else None] else top
    return top


def check_series(source: Source, name: str, op: str, form: str, folder: Path) -> str | None:
    """None when a reduction of a whole column is right."""
    column = frame_of(source, form, folder)[name]
    try:
        got = getattr(column, op)()
    except Exception as e:
        return f"{type(e).__name__}: {e}"
    return None if SERIES[op](source.table.cols[name])(got) else f"{op}: got {got}"


def check_bits(q: Query, way: Way, folder: Path) -> str | None:
    """None when a float group sum of a whole frame has the same bits for two thread counts."""
    one, many = (run(q.text, replace(way, threads=n), q.sources, folder) for n in (1, 16))
    problem = judge(one, many, q.table.order > 0)
    return problem and f"16 threads against 1: {problem}"


def script(text: str, way: Way, sources: dict[str, Source]) -> str:
    """The code that runs one query again, from the root of the repository."""
    lines = [
        "import tempfile",
        "from tests.python.random_queries_common import *",
        *(
            f"{name} = Source(Table({s.table.types!r}, {s.table.cols!r}), {s.blocks!r}, {s.forms!r}"
            + (f", {s.raw!r})" if s.raw else ")")
            for name, s in sources.items()
        ),
        f"text = {text!r}",
        f"way = {way!r}",
        f"print(run(text, way, {{{', '.join(f'{n!r}: {n}' for n in sources)}}}, Path(tempfile.mkdtemp())))",
    ]
    return "\n".join(lines)


MISSING = "<missing>"
JSON_VALUES: dict[str, list[Any]] = {
    "int": [0, 1, 5, -7, 2**53, 2**53 + 1, 2**63 - 1, -(2**63)],
    "small": [0, 1, 5, 7],
    "unsigned": [2**63, 2**64 - 1],
    "double": [0.5, 2.0, 1e300, 2.0**53, 5.0],
    "string": ["", "a", "1", "5", "\u00e9", "name-long-enough"],
    "bool": [True, False],
    "null": [None],
    "missing": [MISSING],
}
Verdicts = list["bool | None"]


@dataclass
class FieldUse:
    """What a query over the fields of a record reads, for the table of known faults. The
    events ``kept`` by the first filter reach the columns ``late``, and the filter reads the
    fields ``first`` of the events ``seen``."""

    seen: list[dict[str, Any]]
    kept: list[dict[str, Any]]
    first: tuple[str, ...]
    late: tuple[str, ...]
    marks: frozenset[str]  # what is drawn, as the names the counters use
    retyped: bool = False  # the first filter keeps other events when it reads the JSON values
    late_retyped: bool = False  # the filter after the select does
    way: TraceWay | None = None

    def on(self, way: TraceWay, plan: str | None) -> FieldUse:
        """The same on ``way``. On a frame these filters read the columns too."""
        if way.route == "duql" or not re.search("is_null|is_in|group_by", plan or ""):
            return replace(self, way=way)
        return replace(self, kept=self.seen, late=(*self.first, *self.late), way=way)

    def reads(self, *names: str) -> Iterator[tuple[str, dict[str, Any]]]:
        """Each of the columns ``names`` that is read after the scan, with each event."""
        for name in names:
            if name in self.late:
                yield from ((name, e) for e in self.kept)


@dataclass(repr=False)
class TraceQuery:
    """Events in files of blocks, a query as duql and as frame text, and the answer."""

    files: list[list[list[dict[str, Any]]]]
    duql: str
    where: str
    frame: str | None  # None when the frame side has no such query
    rows: list[tuple[Any, ...]]
    names: tuple[str, ...]
    kept: list[int]
    types: dict[str, set[str]] = field(default_factory=dict)  # of columns with a rule of their own
    source: str = "data"  # or "all", which holds the metadata records too
    keyed: bool = False  # duql gives the rows in the order of ``rows``
    use: FieldUse | None = None

    def __repr__(self) -> str:
        return f"TraceQuery({self.duql})"

    def read(self, name: str) -> tuple[str, list[list[Any]], list[list[Any]]]:
        """The type of the field ``name`` and, for each block with a kept row, its values in
        the kept rows and in all."""
        rows, at = set(self.kept), name[5:]
        blocks = [
            [(e["args"]["r"] in rows, e["args"].get(at)) for e in b] for f in self.files for b in f
        ]
        held = [b for b in blocks if any(keep for keep, _ in b)]
        kept = [[v for keep, v in b if keep] for b in held]
        return type_of(v for b in blocks for _, v in b), kept, [[v for _, v in b] for b in held]

    def field(self, name: str) -> list[list[Any]]:
        """The present values of a field, in the blocks of the files."""
        cells = [[e["args"].get(name[5:]) for e in b] for f in self.files for b in f]
        return [[v for v in b if v is not None] for b in cells]


def json_class(v: Any) -> str:
    """The sort of JSON value a comparison needs on both sides."""
    if v is None or v == MISSING:
        return "none"
    if isinstance(v, (list, dict)):
        return "nested"
    return "bool" if isinstance(v, bool) else "string" if isinstance(v, str) else "number"


def _json_test(draw: Callable[..., Any], cells: dict[str, list[Any]]) -> tuple[str, str, Verdicts]:
    """One condition as duql text, as frame text and as its three-valued answers."""
    name = draw(st.sampled_from(sorted(cells)))
    values = cells[name]
    form = draw(st.sampled_from(["compare", "compare", "compare", "in", "null"]))
    if form == "null" and any(json_class(v) == "nested" for v in values):
        form = "compare"  # duql.rst calls such a value no null and also says that it reads null
    if form == "null":
        gone = [json_class(v) == "none" for v in values]
        text = f"({name} is null or {name} is missing)"
        return text, f"col('{name}').is_null()", gone
    # duql refuses an integer literal past int64.
    pool = [
        v
        for v in values
        if json_class(v) == "string" or json_class(v) == "number" and abs(v) < 2**63
    ] or [5]
    value = draw(st.sampled_from([*pool[:12], 5, "5", 2.0**53]))
    shown = f'"{value}"' if isinstance(value, str) else repr(value)
    one_class = {json_class(v) for v in values} <= {"none", json_class(value)}
    # A frame reads the column, where such an integer is already rounded.
    rounds = as_double(values) and past_2_53(values)
    if form == "in" and one_class:
        found = [None if json_class(v) == "none" else v == value for v in values]
        frame = "" if rounds else f"col('{name}').is_in([{value!r}])"
        return f"{name} in [{shown}]", frame, found
    op = draw(st.sampled_from(sorted(COMPARE)))
    seen = [COMPARE[op](v, value) if json_class(v) == json_class(value) else None for v in values]
    # A frame may refuse a constant of another type than the column.
    frame = f"col('{name}') {op} {value!r}" if one_class and not rounds else ""
    return f"{name} {op} {shown}", frame, seen


def as_double(values: list[Any]) -> bool:
    """Whether a column of these values is double: a float, or no integer type fits."""
    numbers = [v for v in values if json_class(v) == "number"]
    whole = [v for v in numbers if isinstance(v, int)]
    return len(whole) < len(numbers) or bool(whole) and max(whole) >= 2**63 and min(whole) < 0


def past_2_53(values: list[Any]) -> bool:
    return any(json_class(v) == "number" and isinstance(v, int) and abs(v) > 2**53 for v in values)


@st.composite
def trace_queries(draw: Callable[..., Any]) -> TraceQuery:
    sizes = draw(st.lists(st.sampled_from([1, 2, 5, 20]), min_size=1, max_size=6))
    total_rows = sum(sizes)
    cells: dict[str, list[Any]] = {}
    for name in ("args.a", "args.b"):
        picked = draw(st.lists(st.sampled_from(sorted(JSON_VALUES)), min_size=1, max_size=3))
        by_block = draw(st.booleans())
        rng = random.Random(draw(st.integers(0, 31)))
        out: list[Any] = []
        for b, size in enumerate(sizes):
            for _ in range(size):
                kind = picked[b % len(picked)] if by_block else rng.choice(picked)
                out.append(rng.choice(JSON_VALUES[kind]))
        cells[name] = out
    where, frame, mask = _json_test(draw, cells)
    if draw(st.booleans()):
        more, more_frame, second = _json_test(draw, cells)
        join, fold = draw(st.sampled_from([("and", "&"), ("or", "|")]))
        where = f"{where} {join} {more}"
        frame = f"({frame}) {fold} ({more_frame})" if frame and more_frame else ""
        stop = join == "or"
        mask = [
            stop if stop in (x, y) else None if None in (x, y) else not stop
            for x, y in zip(mask, second)
        ]
    kept = [i for i in range(total_rows) if mask[i]]
    held = {n: [None if v == MISSING else v for v in c] for n, c in cells.items()}
    classes = {n: {json_class(v) for v in c} - {"none"} for n, c in held.items()}
    tail = draw(st.sampled_from(["rows", "rows", "group", "whole"]))
    names: tuple[str, ...]
    rows: list[tuple[Any, ...]]
    keyed = False
    mixed = as_double(held["args.a"])
    # Keys that would round to one double are refused.
    if (
        tail == "group"
        and len(classes["args.a"]) == 1
        and not (mixed and past_2_53(held["args.a"]))
    ):
        names = ("args.a", "n", "s")
        book: dict[Any, list[int]] = {}
        for i in kept:
            v = held["args.a"][i]
            book.setdefault(float(v) if mixed and v is not None else v, []).append(i)
        rows = [(held["args.a"][g[0]], len(g), sum(g)) for g in book.values()]
        keyed = classes["args.a"] != {"nested"}
        if keyed:
            rows.sort(key=lambda row: (row[0] is None, row[0] or type(row[0])()))
        end = "group args.a { n = count(), s = sum(args.r) }"
        frame_end = ".group_by(['args.a'], dropna=False)"
        frame_end += ".agg(col('args.r').len().alias('n'), col('args.r').sum().alias('s'))"
    elif tail == "whole" and classes["args.a"] == {"number"} and not mixed:
        names = ("n", "s", "lo", "hi")
        seen = [held["args.a"][i] for i in kept if held["args.a"][i] is not None]
        whole = sum(seen) if seen and -(2**63) <= sum(seen) < 2**63 else None
        rows = [(len(kept), whole, min(seen, default=None), max(seen, default=None))]
        end = "group { n = count(), s = sum(args.a), lo = min(args.a), hi = max(args.a) }"
        frame_end = None  # the frame sums an unsigned column past int64, duql does not
    else:
        fields = draw(st.sampled_from([("args.a", "args.b"), ("args.a",), ("args.b",)]))
        names = ("args.r", *fields)
        rows = [(i, *(held[n][i] for n in fields)) for i in kept]
        end = f"sort args.r | select {', '.join(names)}"
        frame_end = f".sort('args.r').select(*{names!r})"
    events = [
        {"id": i, "name": f"n{i % 3}", "cat": "c", "pid": 1, "tid": 1, "ts": i, "dur": 1, "ph": "X"}
        | {"args": {"r": i, **{n[5:]: c[i] for n, c in cells.items() if c[i] != MISSING}}}
        for i in range(total_rows)
    ]
    files = files_of(sizes, events, draw(st.integers(1, 3)))
    text = f".lazy().filter({frame}){frame_end}" if frame and frame_end else None
    duql = f"where {where} | {end}"
    first = tuple(n for n in cells if n in where)
    use = FieldUse(events, [events[i] for i in kept], first, names, frozenset())
    return TraceQuery(files, duql, where, text, rows, names, kept, keyed=keyed, use=use)


# record-schema.rst: a value of another type than the field is declared with reads as null.
DECLARED = {"name": "string", "ts": "int", "dur": "int", "pid": "int", "tid": "int"}
IO_CATEGORY = {"read": 1, "write": 2, "open64": 3, "n": 6}  # as dfanalyzer numbers them
PHASES = {"X": 1, "C": 2, "M": 4}  # trace_viewer.rst: a column holds the number of a phase
ORDINARY: dict[str, list[Any]] = {
    "name": [*IO_CATEGORY],
    "cat": ["POSIX", "c", "name-long-enough"],
    "pid": [0, 1, 7, 2**40],
    "tid": [0, 1, 7, 2**40],
    "ts": [0, 1, 250, 2**53 + 1],
    "dur": [0, 1, 250, 2**53 + 1],
    "fhash": ["1a2b", "3c4d"],
    "hhash": ["1a2b", "3c4d"],
}
ODD: dict[str, dict[str, Any]] = {
    kind: {"missing": MISSING, "null": None, **odd}
    for kind, odd in {
        "string": {"empty": "", "quoted": 'q"\\\n\u00e9', "wrong type": 5},
        "int": {"negative": -1, "fraction": 2.5, "whole double": 3.0, "wrong type": "7"},
    }.items()
}
ELEMENTS: dict[str, list[Any]] = {
    "ints": [1, 5, 7, -7],
    "doubles": [0.5, 2.5, 5.0],
    "texts": ["a", "b", "name-long-enough"],
}
# Each reads a list; an object with no value is missing after the scan.
LISTS = ("args.l", "args.l", "slice(args.l, 1)", "values(args.o)", "keys(args.o)")
LIST_TESTS = ("any", "all", "any of", "all of", "len", "at", "index_of", "contains")


def value_at(event: dict[str, Any], name: str) -> Any:
    """The value of a path. duql.rst: a bare name is the top-level field, else the arg, and
    an arg wins over a top-level key that spells its path."""
    if name.startswith("args."):
        return event["args"].get(name[5:], event.get(name, MISSING))
    return event.get(name, event["args"].get(name, MISSING))


def reads_as(name: str, v: Any) -> Any:
    """``v`` as the declared type of ``name``: ``int`` keeps integers and whole numbers."""
    kind = DECLARED.get(name)
    if kind is None or json_class(v) == "none":
        return v
    if kind == "string":
        return v if isinstance(v, str) else None
    return int(v) if json_class(v) == "number" and v == int(v) else None


def cell_of(event: dict[str, Any], name: str) -> Any:
    """The cell of a column after the scan, where a missing field is null as a list is."""
    if name in ("io_cat", "acc_pat"):
        return "0" if name == "acc_pat" else IO_CATEGORY[event["name"]]
    if name == "ph":
        return PHASES.get(event["ph"], event["ph"])
    v = reads_as(name, value_at(event, name))
    return None if json_class(v) in ("none", "nested") else v


def field_types(name: str, every: list[Any], kept: list[Any]) -> set[str]:
    """The types of a column: of all its cells or of the kept ones."""
    if DECLARED.get(name) == "string" or name == "acc_pat":
        return {"string"}
    types = {type_of(every), type_of(kept), *(type_of([*kept, v]) for v in every)}
    if name in DECLARED and all(v is None or v >= 0 for v in kept):
        types |= {"int64", "uint64"}
    if all(v is None for v in kept):
        types |= {"string", "int64", "uint64", "double"}  # no docs type a column of nulls
    return types


def themed_events(
    draw: Callable[..., Any], theme: str, rng: random.Random
) -> tuple[list[int], list[dict[str, Any]], tuple[str, ...], set[str]]:
    """The sizes of the blocks, the events, the fields to query and what is drawn."""
    sizes = draw(st.lists(st.sampled_from([1, 2, 5, 20]), min_size=1, max_size=5))
    marks: set[str] = set()
    targets: tuple[str, ...] = ("args.a",)
    odd: dict[str, tuple[Any, bool, range]] = {}
    # A tracer writes the hashes as args.
    inner = theme == "built-in" and draw(st.booleans())
    if theme == "built-in":
        picked = draw(st.lists(st.sampled_from([*ORDINARY]), min_size=1, max_size=2, unique=True))
        targets = tuple(draw(st.permutations([*picked, "args.a"])))
        for name in picked:
            kinds = ODD["int" if DECLARED.get(name) == "int" else "string"]
            sort = draw(st.sampled_from(["ordinary", "ordinary", *kinds]))
            beside = draw(st.booleans())
            marks |= {name, sort} | ({"beside an arg"} if beside else set())
            # The dftracer schema needs name and ts in 90 percent of the records.
            few = name in ("name", "ts") and sort in ("missing", "null")
            sizes = [20, *sizes] if few else sizes
            odd[name] = (kinds.get(sort, name), beside, range(20, 22) if few else range(1, 200))
    letters = theme in ("built-in", "dotted") or draw(st.booleans())
    phases = ["X", "X", "C"] if letters else [1, 1, 2]
    if theme == "made":
        targets = tuple(draw(st.permutations(["io_cat", "acc_pat", "ph"]))[:2])
        marks |= {*targets}
    if theme == "metadata":
        targets = ("name", "ph", "args.a")
        if draw(st.sampled_from([False, False, True])):
            phases = [*phases, "i" if letters else 7]
            marks.add("other ph")
    events = []
    for i in range(sum(sizes)):
        event = {n: rng.choice(v) for n, v in ORDINARY.items() if n not in ("fhash", "hhash")}
        event |= {"id": i, "ph": rng.choice(phases if i else phases[:3])}
        args: dict[str, Any] = {"r": i, "a": rng.choice([0, 1, 5, 7])}
        for name, (value, beside, where) in odd.items():
            home = args if inner and name in ("fhash", "hhash") else event
            home[name] = rng.choice(ORDINARY[name])
            if value != name and i in where and rng.random() < 0.5:
                home[name] = value
            if home[name] == MISSING:
                del home[name]
            if beside and home is event and rng.random() < 0.7:
                args[name] = rng.choice(ORDINARY[name])
        # No docs give the columns of a trace that holds only metadata.
        if theme == "metadata" and i and rng.random() < 0.4:
            event |= {"ph": "M" if letters else 4, "name": rng.choice(["FH", "n"])}
            args |= {"name": "/a/file", "value": "1a2b"}
        if theme == "dotted" and rng.random() < 0.6:
            event["args.a"] = rng.choice([5, 7, 9])
            args["a"] = rng.choice([1, None, [5], MISSING, MISSING])
            if args["a"] == MISSING:
                del args["a"]
        if theme == "dotted" and not i:
            args["a"] = 1  # no docs type a column that holds only lists
        events.append({**event, "args": args})
    return sizes, events, targets, marks


@st.composite
def field_queries(draw: Callable[..., Any], theme: str) -> TraceQuery:
    """A query over the fields that every record has, or that the engine makes of them."""
    rng = random.Random(draw(st.integers(0, 255)))
    sizes, events, targets, marks = themed_events(draw, theme, rng)
    source = draw(st.sampled_from(["data", "all"])) if theme == "metadata" else "data"
    rows = [i for i, e in enumerate(events) if source == "all" or e["ph"] not in ("M", 4)]
    seen = [events[i] for i in rows]
    first, where, frame = (), "args.r >= 0", "col('args.r') >= 0"
    mask: Verdicts = [True] * len(rows)
    retyped = late_retyped = False
    shown = targets[:1] if draw(st.booleans()) else targets
    view = bool({"io_cat", "acc_pat"} & {*shown}) and draw(st.booleans())
    if source == "all" and draw(st.booleans()):
        first, where, frame = ("ph",), 'ph in ["M", 4]', ""
        mask = [e["ph"] in ("M", 4) for e in seen]
    elif draw(st.booleans()):
        name = draw(st.sampled_from([*targets]))
        made = name in ("io_cat", "acc_pat")
        read = cell_of if made else lambda e, n: reads_as(n, value_at(e, n))
        value_seed = draw(st.integers(0, 2**32))

        def test(values: list[Any]) -> tuple[str, str, Verdicts]:
            pool = [v for v in (cells or raw) if json_class(v) not in ("none", "nested")]
            return leaf_over(name, values, pool, random.Random(value_seed))

        raw = [read(e, name) if made else value_at(e, name) for e in seen]
        cells: list[Any] = []
        where, frame, mask = test([read(e, name) for e in seen])
        retyped = [m is True for m in mask] != [m is True for m in test(raw)[2]]
        if name == "ph" and not view:  # a plan reads the column
            cells = [cell_of(e, name) for e in seen]
            _, frame, numbers = test(cells)
            frame *= numbers == mask
        first = (name,)
    kept, targets = [i for i, m in zip(rows, mask) if m], shown
    end = draw(st.sampled_from(["rows", "late", "late", "sort", "group", "group"]))
    columns = {n: [cell_of(e, n) for e in events] for n in targets}
    # No docs order a text against a number.
    mixed = len({json_class(columns[targets[0]][i]) for i in kept} - {"none"}) > 1
    if end in ("late", "group") and not kept or end == "sort" and mixed:
        end = "rows"
    late: tuple[str, ...] = targets
    names: tuple[str, ...] = ("args.r", *targets)
    types = {
        n: field_types(n, [columns[n][i] for i in rows], [columns[n][i] for i in kept])
        for n in targets
    }
    if end == "group":
        key = targets[0]
        late, names = (key,), (key, "n", "s")
        groups: dict[Any, list[int]] = {}
        for i in kept:
            groups.setdefault(columns[key][i], []).append(i)
        keys = sorted(groups, key=lambda v: (v is None, isinstance(v, str), 0 if v is None else v))
        answer = [(k, len(groups[k]), sum(groups[k])) for k in keys]
        stage = f"group {key} {{ n = count(), s = sum(args.r) }}"
        plan = f"{'.lazy()' * view}.group_by([{key!r}], dropna=False)"
        plan += ".agg(col('args.r').len().alias('n'), col('args.r').sum().alias('s'))"
    else:
        order = kept
        stage, plan = "sort args.r", ".sort('args.r')"
        if end == "sort":
            down = draw(st.booleans())
            order = arrange(columns[targets[0]], kept, down, True)
            stage = f"sort {'-' * down}{targets[0]}, args.r"
            plan = f".sort_by_multi([{targets[0]!r}, 'args.r'], [{down}, False], [True, True])"
        stage += f" | select {', '.join(names)}"
        chosen = f".select(*{names!r})"
        # A viewer refuses a select that comes right after is_null().
        early = draw(st.booleans()) and not (view and "is_null" in frame)
        plan = chosen + plan if early else plan + chosen
        if end == "late":
            name = draw(st.sampled_from([*targets]))
            cells = [columns[name][i] for i in kept]
            again = random.Random()
            again.setstate(rng.getstate())
            text, more, second = leaf_over(name, cells, cells, rng)
            raw = [value_at(events[i], name) for i in kept] if name in DECLARED else cells
            others = leaf_over(name, raw, cells, again)[2]
            late_retyped = [m is True for m in second] != [m is True for m in others]
            stage += f" | where {text}"
            plan = f"{plan}.filter({more})" if more else ""
            order = [i for i, m in zip(kept, second) if m]
        answer = [(i, *(columns[n][i] for n in targets)) for i in order]
    drawn = frozenset({*marks, theme, end})
    use = FieldUse(seen, [events[i] for i in kept], first, late, drawn, retyped, late_retyped)
    prefix = "from all | " if source == "all" else ""
    return TraceQuery(
        # Each file needs its own 90 percent of names and times.
        files_of(sizes, events, 1 if sizes[0] == 20 else draw(st.integers(1, 3))),
        f"{prefix}where {where} | {stage}",
        where,
        f"{'.lazy()' * (not view)}.filter({frame}){plan}" if frame and plan else None,
        answer,
        names,
        kept,
        types | {"n": {"int64"}, "s": {"int64"}},
        source,
        not mixed,
        use,
    )


def leaf_over(
    name: str, values: list[Any], pool: list[Any], rng: random.Random
) -> tuple[str, str, Verdicts]:
    """One condition on ``name`` as duql text, as frame text and as its answers."""
    form = rng.choice(["compare", "compare", "compare", "in", "null"])
    nested = any(json_class(v) == "nested" for v in values)
    if form == "null" and not nested:  # duql.rst calls a list no null and says it reads null
        gone: Verdicts = [json_class(v) == "none" for v in values]
        return f"({name} is null or {name} is missing)", f"col({name!r}).is_null()", gone
    text = DECLARED.get(name, name) in ("string", "cat", "fhash", "hhash", "acc_pat")
    value = rng.choice([v for v in pool if v is not None] or ["a" if text else 5])
    shown = json.dumps(value)
    alike = [json_class(v) == json_class(value) for v in values]
    one_class = all(a or json_class(v) == "none" for a, v in zip(alike, values))
    if form == "in":
        found = [v == value if a else None for a, v in zip(alike, values)]
        return f"{name} in [{shown}]", f"col({name!r}).is_in([{value!r}])" * one_class, found
    op = rng.choice(sorted(COMPARE))
    found = [COMPARE[op](v, value) if a else None for a, v in zip(alike, values)]
    return f"{name} {op} {shown}", f"col({name!r}) {op} {value!r}" * one_class, found


def list_test(
    draw: Callable[..., Any], cells: list[Any], text: str, pool: list[Any], late: bool
) -> tuple[str, str, Verdicts]:
    """One test of the list ``text``, as its name, as duql and as its answers."""
    # duql.rst: contains() of a string array runs only in a scan filter.
    barred = {"contains"} if late and isinstance(pool[0], str) else set()
    barred |= {"at"} if text != "args.l" else set()
    kind = draw(st.sampled_from([t for t in LIST_TESTS if t not in barred]))
    v, op = draw(st.sampled_from(pool)), draw(st.sampled_from(sorted(COMPARE)))
    shown = json.dumps(v)

    def tests(cell: list[Any]) -> Verdicts:
        return [None if x is None else COMPARE[op](x, v) for x in cell]

    def answer(cell: Any) -> bool | None:
        if kind == "index_of" and at is None:
            return not isinstance(cell, list) or v not in cell
        if not isinstance(cell, list):
            return None
        if kind == "len":
            return COMPARE[op](len(cell), at)
        if kind == "contains":
            return v in cell
        if kind == "index_of":
            return cell.index(v) == at if v in cell else None
        if kind == "at":
            held = cell[at] if -len(cell) <= at < len(cell) else None
            return None if held is None else COMPARE[op](held, v)
        each = tests(cell)
        if kind == "any":
            return True in each
        stop = kind == "any of"
        return stop if stop in each else None if None in each else not stop

    at = draw(st.sampled_from([0, 1, 2]))
    if kind == "at":
        at = draw(st.sampled_from([0, 1, -1]))
    elif kind == "index_of":
        at = draw(st.sampled_from([0, 1, None]))
    forms = {
        "any": f"any({text}) {op} {shown}",
        "all": f"all({text}) {op} {shown}",
        "any of": f"any({text}, . {op} {shown})",
        "all of": f"all({text}, . {op} {shown})",
        "len": f"len({text}) {op} {at}",
        "at": f"{text}[{at}] {op} {shown}",
        "index_of": f"index_of({text}, {shown}) " + ("is null" if at is None else f"== {at}"),
        "contains": f"contains({text}, {shown})",
    }
    return kind, forms[kind], [answer(c) for c in cells]


@st.composite
def list_queries(draw: Callable[..., Any]) -> TraceQuery:
    """A filter over a list or over the values of an object, in the scan or after it."""
    rng = random.Random(draw(st.integers(0, 255)))
    sizes = draw(st.lists(st.sampled_from([1, 2, 5, 20]), min_size=1, max_size=5))
    kind = draw(st.sampled_from([*ELEMENTS]))
    odd = draw(st.lists(st.sampled_from([None, MISSING, []]), max_size=2))
    pool = ELEMENTS[kind]
    events = []
    for i in range(sum(sizes)):
        items: Any = [
            rng.choice([*pool, *([None] if odd else [])]) for _ in range(rng.randint(1, 3))
        ]
        items = rng.choice([items, items, *odd])
        args = {"r": i} | ({} if items == MISSING else {"l": items})
        args["o"] = {k: rng.choice([1, 5, 7]) for k in "pq" if not odd or rng.random() < 0.6}
        events.append(
            {"id": i, "name": "n", "cat": "c", "ph": "X", "ts": i, "dur": 1, "args": args}
        )
    stage = draw(st.sampled_from(["in the scan", "after the scan", "after a select"]))
    text = draw(st.sampled_from(LISTS[:2] if stage == "after a select" else LISTS))
    cells = []
    for e in events:
        held, o = e["args"].get("l"), e["args"]["o"]
        if text.startswith("slice"):
            held = held and held[1:]
        elif text != "args.l":
            held = [k if text.startswith("keys") else o[k] for k in sorted(o)]
            held = held if o or stage == "in the scan" else None
        cells.append(held)
    pool = {"values": [1, 5, 7], "keys": ["p", "q"]}.get(text.split("(")[0], pool)
    name, where, mask = list_test(draw, cells, text, pool, stage != "in the scan")
    marks = {"lists", stage, name, text, kind}
    if draw(st.booleans()):
        where, mask = f"not {where}", [None if m is None else not m for m in mask]
        marks.add("not")
    rows = [i for i, m in enumerate(mask) if m]
    if stage == "in the scan":
        duql, first, kept = f"where {where} | sort args.r | select args.r", where, rows
    else:
        first, kept = "args.r >= 0", [*range(len(events))]
        shown = " | select args.r, args.l" * (stage == "after a select")
        duql = f"where {first} | sort args.r{shown} | where {where} | select args.r"
    use = FieldUse(events, [events[i] for i in kept], (), (), frozenset(marks))
    files = files_of(sizes, events, draw(st.integers(1, 3)))
    return TraceQuery(
        files, duql, first, None, [(i,) for i in rows], ("args.r",), kept, keyed=True, use=use
    )


def files_of(
    sizes: list[int], events: list[dict[str, Any]], count: int
) -> list[list[list[dict[str, Any]]]]:
    """The events in up to ``count`` files, a block for each size."""
    ends = [sum(sizes[:k]) for k in range(len(sizes) + 1)]
    blocks = [events[x:y] for x, y in zip(ends, ends[1:])]
    return [f for k in range(count) if (f := blocks[k::count])]


@dataclass(frozen=True)
class TraceWay:
    route: str = "duql"  # or "frame", or "scan" for one file
    state: str = "fresh"  # or "warm", after a full scan, or "indexed", see :func:`open_trace`
    threads: int = 1
    batch: int = 0


def write_traces(
    files: list[list[list[dict[str, Any]]]], folder: Path, start: int = 0
) -> list[str]:
    """One gzip member for each block, added to the file when it exists."""
    paths = []
    for k, blocks in enumerate(files, start):
        paths.append(str(folder / f"part{k}.pfw.gz"))
        lines = ["".join(json.dumps(e) + "\n" for e in b).encode() for b in blocks]
        with open(paths[-1], "ab") as out:
            out.write(b"".join(map(gzip.compress, lines)))
    return paths


def states_of(query: TraceQuery) -> list[str]:
    """The states of the index that the files of ``query`` can have."""
    more = ["grown", "grown, scanned"] if len(query.files[0]) > 1 else []
    return ["fresh", "warm", "indexed", *more, *["beside"] * (len(query.files) > 1)]


def open_trace(query: TraceQuery, way: TraceWay, folder: Path) -> list[str]:
    """The files, with the index in its state. A ``grown`` file got its last half after the
    index was made or a scan ran, and ``beside`` indexes the first file before the others exist."""
    files, index = query.files, str(folder / "index")
    half = len(files[0]) // 2
    old = files[:1] if way.state == "beside" else files
    if way.state.startswith("grown"):
        old = [files[0][:half], *files[1:]]
    paths = write_traces(old, folder)
    if way.state in ("indexed", "grown", "beside"):
        bloom = BloomConfig(fields=["args.a", "args.b"], path_budget=0)
        Indexer(paths, index_dir=index, require_bloom=bloom, checkpoint_size="1B").ensure()
    elif way.state != "fresh":
        TraceViewer(paths, index_dir=index).collect()
    if way.state.startswith("grown"):
        write_traces([files[0][half:]], folder)
    elif way.state == "beside":
        paths += write_traces(files[1:], folder, 1)
    return paths


def run_trace(query: TraceQuery, way: TraceWay, folder: Path) -> Table:
    Runtime(threads=way.threads)
    paths, index = open_trace(query, way, folder), str(folder / "index")
    if way.route == "scan":  # with no viewer, which could renew the index before it
        plan = dftu.scan_file(paths[0], index)
    else:
        plan = TraceViewer(paths, index_dir=index)
        if way.route == "duql":
            return read_result(plan.duql(query.duql).collect())
        if query.source == "all":
            plan = plan.phase("any")
    return read_result(
        eval(f"plan{query.frame}", {"plan": plan, "col": dftu.col}).collect(way.batch)
    )


JSON_TYPE = "extension<arrow.json>"


def type_of(values: Iterable[Any]) -> str:
    """The type of a trace column that holds ``values``; a bool is held as 1 or 0."""
    held = [v for v in values if v is not None]
    if any(isinstance(v, str) for v in held):
        return "string" if all(isinstance(v, str) for v in held) else JSON_TYPE
    if any(isinstance(v, float) for v in held) or as_double(held):
        return "double"
    return "uint64" if any(v >= 2**63 for v in held) else "int64"


def types_for(query: TraceQuery, name: str) -> set[str]:
    """The types the column ``name`` may have: of its whole field, or of the kept rows or
    blocks, as a scan may read no more. A row that only one of two tests drops may count too."""
    if name in query.types:
        return query.types[name]
    if name in ("args.r", "n", "s"):  # a sum outside int64 is null
        return {"int64"}
    field = name if name.startswith("args.") else "args.a"
    full, kept, blocks = query.read(field)
    alone = {type_of([v]) for b in query.field(field) for v in b}
    if not blocks:
        # trace_viewer.rst: numbers behind a filter or beside a null have no known type.
        free = full not in ("string", JSON_TYPE) or " and " in query.where
        return {full, *(alone | {"int64"} if free else ())}
    # trace_viewer.rst: integers past int64 beside a negative one are uint64 in the index and
    # float64 in an answer.
    types = {full, *(alone & {"uint64"} if "double" not in alone else ())}
    rows = sum(kept, [])
    more = [[*rows, v] for v in set(sum(blocks, []))]
    return types | {*map(type_of, [rows, *kept, *blocks, *more])}


def whole(v: Any) -> Any:
    return int(v) if isinstance(v, float) and v.is_integer() else v


def judge_trace(query: TraceQuery, got: Table, ordered: bool = False) -> str | None:
    """As :func:`judge`, where the type of a column follows its JSON values."""
    if tuple(got.types) != query.names:
        return f"columns: want {query.names}, got {tuple(got.types)}"
    if got.rows != len(query.rows):
        return f"rows: want {len(query.rows)}, got {got.rows}"
    want = Table(dict(got.types), {})
    for at, (name, kind) in enumerate(got.types.items()):
        cells = [int(r[at]) if isinstance(r[at], bool) else r[at] for r in query.rows]
        types = types_for(query, name)
        if kind not in types:
            return f"types: want {name!r} as one of {sorted(types)}, got {kind}"
        if kind == "double":
            cells = [None if v is None else float(v) for v in cells]
        if kind == JSON_TYPE:
            # JSON has one sort of number, so 2.0 may be written as 2.
            got.cols[name] = [None if v is None else whole(json.loads(v)) for v in got.cols[name]]
            cells = [*map(whole, cells)]
        want.cols[name] = cells
    return judge(want, got, ordered or query.names[0] == "args.r")
