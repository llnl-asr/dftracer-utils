# SPDX-License-Identifier: MIT
"""Random expressions, windows over one large partition, time windows, sketches and
labelled columns: every way to run one gives the answer of a model in plain Python."""

from __future__ import annotations

import datetime as dt
import math
import operator
import os
import random
import re
import unicodedata
from bisect import bisect_left, bisect_right, insort
from collections import Counter
from collections.abc import Callable, Iterable
from contextlib import suppress
from dataclasses import dataclass, replace
from fractions import Fraction
from functools import cache, reduce
from itertools import accumulate
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

pytest.importorskip("dftracer.utils.dftracer_utils_ext")
pytest.importorskip("pyarrow")
pytest.importorskip("hypothesis")

from hypothesis import strategies as st  # noqa: E402

from dftracer.utils import Series  # noqa: E402

from .random_queries_common import (  # noqa: E402
    AGGS,
    COMPARE,
    FILES,
    FLOATS,
    INF,
    INTS,
    NAN,
    STAMPS,
    Agg,
    Near,
    Query,
    Skip,
    Source,
    Table,
    Texts,
    Way,
    arrange,
    base_tables,
    check,
    f32,
    forms_of,
    frame_of,
    groups_of,
    isnan,
    judge,
    key_of,
    make_values,
    near,
    positive_zero,
    quantile,
    read_result,
    same_cell,
    script,
    sorted_rows,
    spread,
    ways,
    wrap,
)
from .test_random_queries import (  # noqa: E402
    QUICK,
    SECONDS,
    SEED,
    assert_reached,
    draw_rest,
    search,
    shapes,
    spill_dir,  # noqa: F401
)

NUMBERS = (*INTS, *FLOATS)
WIDE = ("int64", "uint64", "double")
DAY = 86_400
PER_SECOND = {"s": 1, "ms": 10**3, "us": 10**6, "ns": 10**9}
ZONES = ("America/New_York", "Europe/London", "Asia/Kolkata", "Australia/Lord_Howe", "UTC")

WORDS = [
    "",
    "a",
    "Ab cD",
    " pad\t",
    "x,y,,z",
    "key=12",
    "-7",
    "42",
    "3.5",
    "1e3",
    "\u00e9t\u00e9 x",
    "\U0001f600 b",
    "e\u0301",
    "ABC",
    "Title Case Is",
    "a%b_c",
    "aaaa",
    "Under_score9",
    "THE QUICK BROWN FOX JUMPS, OVER",
    "abcdefghijklmnopqrstuvwxyz",
    "0123456789012345678901234567890",
    " \t\n",
    "caf\u00e9 " * 8,
    "\ufb01n,\u00c5",
    "\u01c6 it's \u00df",
    "\u0663\u0660\u00b2",
    "\u03a3\u03a3\u00a0",
]


def utc(*parts: int) -> int:
    return int(dt.datetime(*parts, tzinfo=dt.timezone.utc).timestamp())


# The hours around each change of the clocks, leap days, the ends of years and quarters.
MOMENTS = [
    *(utc(2021, 3, 14, h, 30) for h in (1, 2, 3, 6, 7)),
    *(utc(2021, 11, 7, h, 30) for h in (0, 1, 2, 5, 6)),
    *(utc(2021, 3, 28, h) for h in (0, 1, 2)),
    *(utc(2021, 10, 31, h, 59, 59) for h in (0, 1, 2)),
    *(utc(2021, 4, 3, h, 45) for h in (14, 15)),
    *(utc(2021, 4, 4, 1, m) for m in (15, 45)),
    utc(2021, 10, 3, 2, 10),
    *(utc(2020, 2, 29), utc(2000, 2, 29, 23, 59, 59), utc(2100, 3, 1), utc(2024, 12, 30, 12)),
    *(utc(2021, 1, 3), utc(2019, 12, 31, 23), utc(2021, 6, 30), utc(2021, 7, 1), utc(2038, 1, 19)),
    *(0, 1, -1, -DAY, utc(1972, 6, 30, 5)),
]
DAYS = "Monday Tuesday Wednesday Thursday Friday Saturday Sunday".split()
MONTHS = """January February March April May June July August September October November
December""".split()
PARTS_OF_SECOND = [0, 0, 1, 999_999_999, 500_000_000, 123_456_789]


def pool_of(kind: str) -> list[Any]:
    """Values of ``kind`` that the shared pools lack."""
    if kind == "string":
        return WORDS
    if kind == "date32[day]":
        return [m // DAY for m in MOMENTS]
    if kind in STAMPS:
        per = PER_SECOND[unit_of(kind)]
        return [m * per + n * per // 10**9 for m in MOMENTS for n in PARTS_OF_SECOND]
    return []


def unit_of(kind: str) -> str:
    return re.search(r"\[(\w+)", kind)[1]


def zone_of(kind: str) -> str:
    return found[1] if (found := re.search("tz=([^]]+)", kind)) else ""


def common(*kinds: str) -> str:
    """The type two columns meet at, where the docs give one that needs no table."""
    if len({*kinds}) == 1:
        return kinds[0]
    if {*kinds} <= {"int64", "int32", "int8", "uint8", "double"}:
        if {*kinds} == {"int8", "uint8"}:
            raise Skip("an int16, which no table here holds")
        return max(kinds, key=["uint8", "int8", "int32", "int64", "double"].index)
    raise Skip("no type is promised")


def whole(v: Any, kind: str) -> Any:
    """``v`` as a cell of ``kind``: an integer wraps and a float32 rounds."""
    return wrap(v, kind) if kind in INTS else f32(v) if kind == "float" else float(v)


def divide(a: float, b: float) -> float:
    if b:
        return a / b
    return NAN if not a or a != a else math.copysign(INF, a) * math.copysign(1, b)


def floor_divide(a: Any, b: Any) -> Any:
    return NAN if math.isinf(a) else a // b


def unless_zero(fn: Callable[[int, int], int]) -> Callable[[int, int], int | None]:
    """``fn`` of two integers, which has no answer for a zero."""
    return lambda a, b: wrap(fn(a, b), "int64") if b else None


def whole_float(fn: Callable[[float], int]) -> Callable[[Any], Any]:
    """``fn`` over a float, which keeps the sign of a zero and what is not finite."""

    def of(v: Any) -> Any:
        if isinstance(v, int) or not math.isfinite(v):
            return v
        return math.copysign(float(fn(v)), v) if abs(v) < 2**53 else v

    return of


def maths(fn: Callable[[float], float], low: float = -INF, high: float = INF) -> Callable:
    """A rounded function; outside its domain it is NaN or an infinity, as numpy."""

    def of(v: Any) -> Any:
        v = float(v)
        if v != v or v < low or v > high:
            return Near(NAN, 0.0)
        try:
            value = fn(v)
        except OverflowError:
            return Near(INF if v > 0 or fn is math.cosh else -INF, 0.0)
        except ValueError:
            if math.isinf(v):
                return Near(NAN, 0.0)
            return Near(-INF if v <= 0 else INF, 0.0)
        # Close to a root the error is that of the argument.
        return Near(value, 4e-15 * max(abs(value), min(abs(v), 1.0)) + 1e-320)

    return of


def bits(kind: str) -> int:
    return INTS[kind][1].bit_length() + (INTS[kind][0] < 0)


def unsigned(v: int, kind: str) -> int:
    return v % 2 ** bits(kind)


@dataclass(frozen=True)
class FloatText(Texts):
    """The text of a double: any that reads back as it and shows a point or an exponent."""

    def takes(self, got: Any) -> bool:
        v = self.values[0]
        if not isinstance(got, str) or not same_cell(v, float(got)):
            return False
        return not math.isfinite(v) or "." in got or "e" in got


def moment(ticks: int, kind: str) -> tuple[dt.datetime, int]:
    """The wall time of an instant, and the nanoseconds past its second."""
    if kind.startswith("date"):
        return dt.datetime(1970, 1, 1) + dt.timedelta(days=ticks), 0
    per = PER_SECOND[unit_of(kind)]
    seconds, rest = divmod(ticks, per)
    at = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc) + dt.timedelta(seconds=seconds)
    at = at.astimezone(ZoneInfo(zone_of(kind))) if zone_of(kind) else at.replace(tzinfo=None)
    return at, rest * (10**9 // per)


def ticks_of(wall: dt.datetime, per: int = 1) -> int:
    """The seconds of a wall time since 1970 as if it were in UTC, in ``per`` each."""
    gone = wall.replace(tzinfo=None) - dt.datetime(1970, 1, 1)
    return (gone.days * DAY + gone.seconds) * per


PARTS: dict[str, Callable[[dt.datetime, int], Any]] = {
    "year": lambda d, n: d.year,
    "month": lambda d, n: d.month,
    "day": lambda d, n: d.day,
    "hour": lambda d, n: d.hour,
    "minute": lambda d, n: d.minute,
    "second": lambda d, n: d.second,
    "millisecond": lambda d, n: n // 10**6,
    "microsecond": lambda d, n: n // 10**3,
    "nanosecond": lambda d, n: n % 10**3,
    "dayofweek": lambda d, n: d.weekday(),
    "dayofyear": lambda d, n: d.timetuple().tm_yday,
    "quarter": lambda d, n: (d.month + 2) // 3,
    "days_in_month": lambda d, n: last_day(d),
    "week()": lambda d, n: d.isocalendar()[1],
    "iso_year()": lambda d, n: d.isocalendar()[0],
    "ordinal_day()": lambda d, n: d.timetuple().tm_yday,
}
PART_TESTS: dict[str, Callable[[dt.datetime, int], bool]] = {
    "is_leap_year": lambda d, n: d.year % 4 == 0 and (d.year % 100 != 0 or d.year % 400 == 0),
    "is_month_start": lambda d, n: d.day == 1,
    "is_month_end": lambda d, n: d.day == last_day(d),
    "is_year_start": lambda d, n: (d.month, d.day) == (1, 1),
    "is_year_end": lambda d, n: (d.month, d.day) == (12, 31),
    "is_quarter_start": lambda d, n: d.day == 1 and d.month % 3 == 1,
    "is_quarter_end": lambda d, n: d.month % 3 == 0 and d.day == last_day(d),
}


def last_day(d: dt.datetime) -> int:
    return ((d.replace(day=28) + dt.timedelta(days=4)).replace(day=1) - dt.timedelta(days=1)).day


def format_time(kind: str, ticks: int, fmt: str) -> str:
    at, nanos = moment(ticks, kind)
    second = ticks * DAY if kind.startswith("date") else ticks // PER_SECOND[unit_of(kind)]
    zone = at if at.tzinfo else at.replace(tzinfo=dt.timezone.utc)
    day, month = DAYS[at.weekday()], MONTHS[at.month - 1]
    for sign, text in {  # the names of strftime() follow the locale
        "%f": f"{nanos // 1000:06d}",
        "%s": str(second),
        "%a": day[:3],
        "%A": day,
        "%b": month[:3],
        "%B": month,
        "%p": "AM" if at.hour < 12 else "PM",
    }.items():
        fmt = fmt.replace(sign, text)
    for sign in ("%z", "%Z"):
        fmt = fmt.replace(sign, zone.strftime(sign))
    return at.strftime(fmt)


def rounded(v: int, step: int, how: str) -> int:
    """``v`` at a multiple of ``step``; a half goes to the even multiple."""
    down, rest = divmod(v, step)
    up = {"floor": 0, "ceil": rest > 0, "round": 2 * rest > step or 2 * rest == step and down % 2}
    return (down + up[how]) * step


def round_time(kind: str, ticks: int, rule: tuple[int, str], how: str) -> int:
    per = PER_SECOND[unit_of(kind)]
    step = rule[0] * per
    if not zone_of(kind):
        return rounded(ticks, step, how)
    at, _ = moment(ticks, kind)
    wall = rounded(ticks_of(at, per) + ticks % per, step, how)
    first, second = instants(wall // per, zone_of(kind))
    if first != second:
        raise Skip("the rounded wall time happens twice or never, which is an error")
    return first * per + wall % per


def instants(wall: int, zone: str) -> tuple[int, int]:
    """The instants of a wall time by the offsets before and after a change of the clocks."""
    at = dt.datetime(1970, 1, 1) + dt.timedelta(seconds=wall)
    offsets = (at.replace(tzinfo=ZoneInfo(zone), fold=f).utcoffset() for f in (0, 1))
    before, after = (int(o.total_seconds()) for o in offsets)
    return wall - before, wall - after


@cache
def change_between(low: int, high: int, zone: str) -> int:
    """The first second in (low, high] with another offset than ``low``."""

    def offset(at: int) -> Any:
        return dt.datetime.fromtimestamp(at, ZoneInfo(zone)).utcoffset()

    was = offset(low)
    while high - low > 1:
        middle = (low + high) // 2
        low, high = (middle, high) if offset(middle) == was else (low, middle)
    return high


def localize(kind: str, ticks: int, zone: str, twice: str, never: str) -> int | None:
    per = PER_SECOND[unit_of(kind)]
    first, second = instants(ticks // per, zone)
    if first == second:
        return first * per + ticks % per
    if first < second:
        if twice in ("null", "NaT"):
            return None
        return (first if twice == "earliest" else second) * per + ticks % per
    if never == "NaT":
        return None
    change = change_between(second - 1, first, zone)
    return change * per - (never == "shift_backward")


def like(pattern: str, fold: bool = False) -> Callable[[str], bool]:
    names = {"%": ".*", "_": "."}
    text = "".join(names.get(c, re.escape(c)) for c in pattern)
    return lambda v: re.fullmatch(text, v, re.S | re.I * fold | re.A * fold) is not None


def splits(v: str, pat: str, n: int, right: bool = False) -> list[str]:
    return (v.rsplit if right else v.split)(pat, n if n > 0 else -1)


def cut_out(v: str, start: int | None, stop: int | None, put: str | None) -> str:
    """pandas ``slice_replace``: an empty range keeps the row from its start."""
    start = start or 0
    rest = "" if stop is None else v[start:] if not v[start:stop] else v[stop:]
    return v[:start] + (put or "") + rest


def at(v: Any, i: int) -> Any:
    return v[i] if -len(v) <= i < len(v) else None


def number(v: str, kind: str) -> Any:
    if kind == "int64" and re.fullmatch("-?[0-9]+", v):
        return int(v) if abs(int(v)) < 2**63 else None
    if kind == "double" and re.fullmatch(r"-?[0-9]+(\.[0-9]+)?(e-?[0-9]+)?", v):
        return float(v)
    if re.fullmatch(r"nan|-?[0-9.e-]+", v.strip().lower()):
        raise Skip("no docs say how a float is an integer, or what a space or a nan does")
    return None


@dataclass(frozen=True)
class Op:
    """A function of one or more columns. ``text`` is over {0}, {1} and the parameters p;
    ``fn`` gives one cell, or with ``column`` all of them, from the cells and p."""

    takes: tuple[Any, ...]  # the types of each argument
    gives: Any  # a type, a function of the types and p, or None for that of the first one
    text: str
    fn: Callable[..., Any]
    params: tuple[Any, ...] = ((),)
    typed: bool = False  # fn reads the types of the arguments first
    nulls: bool = False  # fn reads nulls
    column: bool = False
    rough: bool = False  # the answer is rounded, so no other function takes it
    series: str | None = ""  # the text over a Series, when it differs; None has none


S, B, LISTS = ("string",), ("bool",), ("list<item: string>",)
TIMES = (*STAMPS, "date32[day]")


MARKED = r"[\w\u0300-\u036f]"  # duql.rst: a combining mark is a \w here and not in Python


def text_op(text: str, fn: Callable[..., Any], *params: Any, gives: str = "string", **more: Any):
    return Op((S,), gives, f"{{0}}.str.{text}", fn, params or ((),), **more)


# fmt: off
TEXTS: dict[str, Op] = {
    "upper": text_op("upper()", str.upper),
    "lower": text_op("to_lowercase()", str.lower),
    "casefold": text_op("casefold()", str.casefold),
    "strip": text_op("strip()", str.strip),
    "lstrip": text_op("strip_chars_start()", str.lstrip),
    "rstrip": text_op("rstrip()", str.rstrip),
    "capitalize": text_op("capitalize()", str.capitalize),
    "title": text_op("title()", str.title),
    "titlecase": text_op("to_titlecase()", str.title),
    "swapcase": text_op("swapcase()", str.swapcase),
    **{
        name: text_op(f"{name}()", getattr(str, name), gives="bool")
        for name in ("isalnum", "isalpha", "isdigit", "isdecimal", "isnumeric", "isspace", "islower", "isupper", "istitle")
    },
    "isascii": text_op("isascii()", str.isascii, gives="bool"),
    "len_bytes": text_op("len_bytes()", lambda v: len(v.encode()), gives="int64"),
    "len_chars": text_op("len_chars()", len, gives="int64"),
    "pad_start": text_op("pad_start({p[0]}, {p[1]!r})", str.rjust, (5, "*"), (30, " ")),
    "pad_end": text_op("ljust({p[0]}, {p[1]!r})", str.ljust, (5, "*"), (30, " ")),
    "center": text_op("center({p[0]}, {p[1]!r})", str.center, (6, "*"), (7, "."), (33, " ")),
    "zfill": text_op("zfill({p[0]})", str.zfill, (4,), (9,)),
    "slice": text_op("slice({p[0]}, {p[1]})", lambda v, a, b: v[a:b], (1, 3), (0, -1), (-3, None), (2, 1)),
    "head": text_op("head({p[0]})", lambda v, n: v[:n], (0,), (2,), (-1,), (40,)),
    "tail": text_op("tail({p[0]})", lambda v, n: v[-n:], (1,), (3,), (40,)),
    "removeprefix": text_op("removeprefix({p[0]!r})", str.removeprefix, ("a",), ("key=",), ("",)),
    "removesuffix": text_op("strip_suffix({p[0]!r})", str.removesuffix, ("a",), ("12",), ("",)),
    "repeat": text_op("repeat({p[0]})", lambda v, n: v * n, (0,), (1,), (3,)),
    "replace": text_op("replace({p[0]!r}, {p[1]!r}, {p[2]})", str.replace, ("a", "<>", -1), (",", "", 1)),
    "replace_all": text_op("replace_all({p[0]!r}, {p[1]!r}, literal=True)", str.replace, ("aa", "b"), ("\u00e9", "e")),
    "regex_replace": text_op(
        "replace_all({p[0]!r}, {p[1]!r})",
        lambda v, pat, to, py: re.sub(pat.replace(r"\w", MARKED), py, v),
        ("[0-9]+", "<$0>", r"<\g<0>>"),
        (r"(\w)=(\d)", "$2=$1$$", r"\2=\1$"),
        ("[aeiou]|,", "", ""),
        ("#*", "-", "-"),
    ),
    "slice_replace": text_op("slice_replace({p[0]}, {p[1]}, {p[2]!r})", cut_out, (1, 3, "_"), (None, 2, None), (2, 1, "-")),
    "translate": text_op("translate({p[0]!r})", lambda v, table: v.translate(str.maketrans(table)), ({"a": "bb", "\u00e9": None, " ": "\u00e9"},)),
    "normalize": text_op("normalize({p[0]!r})", lambda v, form: unicodedata.normalize(form, v), *((form,) for form in ("NFC", "NFD", "NFKC", "NFKD"))),
    "find": text_op(
        "find({p[0]!r})",
        lambda v, s: v.find(s) if s in v else None,
        ("a",),
        ("b",),
        (" ",),
        gives="int64",
        series=None,  # -1 where it is absent
    ),
    "rfind": text_op("rfind({p[0]!r})", str.rfind, ("a",), (",",), (" ",), gives="int64"),
    "count": text_op("count({p[0]!r})", lambda v, pat: len(re.findall(pat, v)), ("a",), ("aa",), ("[a-z]+|,",), (" *",), gives="int64"),
    "contains": text_op("contains({p[0]!r}, literal=True)", lambda v, s: s in v, ("a",), ("",), (" x",), gives="bool"),
    "contains any case": text_op("contains({p[0]!r}, case=False, regex=False)", lambda v, s: re.search(re.escape(s), v, re.I) is not None, ("AB",), ("t",), ("\u00c5",), gives="bool"),
    "regex": text_op(
        "contains({p[0]!r})",
        lambda v, pat: re.search(pat, v) is not None,
        ("^a",),
        ("[a-z]+[0-9]",),
        ("(?i)ab",),
        ("a.*c",),
        ("b|,,",),
        (r"\d{3,}",),
        ("",),
        gives="bool",
    ),
    "match": text_op("match({p[0]!r})", lambda v, pat: re.match(pat, v) is not None, ("a|k",), ("[A-Z]b",), gives="bool"),
    "fullmatch": text_op("fullmatch({p[0]!r})", lambda v, pat: re.fullmatch(pat, v) is not None, ("a+",), ("a|abc|.b",), gives="bool"),
    "starts_with": text_op("startswith({p[0]!r})", str.startswith, ("a",), ("",), ("\u00e9",), gives="bool"),
    "ends_with": text_op("ends_with({p[0]!r})", str.endswith, ("a",), ("",), ("z",), gives="bool"),
    "like": Op(
        (S,),
        "bool",
        "{0}.like({p[0]!r})",
        lambda v, p: like(p)(v),
        (("a%",), ("%b_c",), ("_",), ("%",), ("",), ("%,_%",)),
        series="{0}.str_like({p[0]!r})",
    ),
    "ilike": Op((S,), "bool", "{0}.ilike({p[0]!r})", lambda v, p: like(p, True)(v), (("A%",), ("%B%",)), series=None),
    "extract": text_op(
        "extract({p[0]!r}, {p[1]})",
        lambda v, pat, g: m[g] if (m := re.search(pat, v)) else None,
        ("([a-z]+)=([0-9]+)", 2),
        ("(.)(.)", 1),
        ("[0-9]+", 0),
    ),
    "findall": text_op("findall({p[0]!r})", lambda v, pat: [m[0] for m in re.finditer(pat, v)], ("[a-z]+",), ("(.),",), gives=LISTS[0]),
    "split": text_op("split({p[0]!r}, n={p[1]})", splits, (",", -1), (" ", 1), ("aa", 0), gives=LISTS[0]),
    "rsplit": text_op("rsplit({p[0]!r}, n={p[1]})", lambda v, s, n: splits(v, s, n, True), (",", 1), ("aa", -1), gives=LISTS[0]),
    "partition": text_op("partition({p[0]!r}, expand=False)", lambda v, s: list(v.partition(s)), (",",), (" ",), gives=LISTS[0]),
    "rpartition": text_op("rpartition({p[0]!r}, expand=False)", lambda v, s: list(v.rpartition(s)), (",",), (" ",), gives=LISTS[0]),
    "get": Op(((*S, *LISTS),), "string", "{0}.str.get({p[0]})", at, ((0,), (1,), (-1,), (-3,), (30,))),
    "join": Op((LISTS,), "string", "{0}.str.join({p[0]!r})", lambda v, s: s.join(v), (("-",), ("",))),
    "cat": Op((S, S), "string", "{0}.str.cat({1}, sep={p[0]!r})", lambda a, b, s: a + s + b, (("",), ("-",))),
    "text cast": Op((S,), "binary", "{0}.str.encode()", str.encode),
    "contains column": Op((S, S), "bool", "{0}.str.contains({1})", lambda a, b: b in a, series=None),
    "starts with column": Op((S, S), "bool", "{0}.str.starts_with({1})", str.startswith, series=None),
    "ends with column": Op((S, S), "bool", "{0}.str.ends_with({1})", str.endswith, series=None),
    "replace column": Op((S, S, S), "string", "{0}.str.replace_all({1}, {2})", lambda a, b, c: a.replace(b, c) if b else a, series=None),
    "to number": Op(
        (S,),
        lambda k, t: {"float64": "double"}.get(t, t),
        "{0}.cast({p[0]!r})",
        lambda v, t: number(v, {"float64": "double"}.get(t, t)),
        (("int64",), ("float64",)),
    ),
}
# fmt: on


def arithmetic(sign: str, fn: Callable[[Any, Any], Any], kinds: tuple[str, ...] = NUMBERS) -> Op:
    return Op(
        (kinds, kinds),
        lambda a, b: common(a, b),
        f"({{0}} {sign} {{1}})",
        lambda ks, a, b: whole(fn(*(whole(v, common(*ks)) for v in (a, b))), common(*ks)),
        typed=True,
    )


def with_number(sign: str, fn: Callable[[Any, Any], Any], *values: int) -> Op:
    return Op(
        (NUMBERS,),
        None,
        f"({{0}} {sign} {{p[0]}})",
        lambda ks, a, b: whole(fn(a, whole(b, ks[0])), ks[0]),
        tuple((v,) for v in values),
        typed=True,
    )


def math_op(name: str, *domain: float, fn: Callable | None = None) -> Op:
    return Op(
        (("double", "int64"),),
        "double",
        f"{{0}}.{name}()",
        maths(fn or getattr(math, name), *domain),
        rough=True,
    )


def bit_op(name: str, fn: Callable[[int, int], int]) -> Op:
    return Op(
        (tuple(INTS),),
        "uint32",
        f"{{0}}.bitwise_{name}()",
        lambda ks, v: fn(unsigned(v, ks[0]), bits(ks[0])),
        typed=True,
        rough=True,
    )


def three_valued(op: str) -> Callable[[Any, Any], Any]:
    end = op == "|"
    return lambda a, b: end if a is end or b is end else None if a is None or b is None else not end


def cube_root(v: float) -> float:
    if not v or math.isinf(v):
        return v
    root = abs(v) ** (1 / 3)
    return math.copysign(root - (root - abs(v) / root / root) / 3, v)


def leading(v: int, width: int) -> int:
    return width - v.bit_length()


def trailing(v: int, width: int) -> int:
    return (v & -v).bit_length() - 1 if v else width


# fmt: off
NUMERIC: dict[str, Op] = {
    "+": arithmetic("+", lambda a, b: a + b),
    "-": arithmetic("-", lambda a, b: a - b),
    "*": arithmetic("*", lambda a, b: a * b),
    "/": Op((WIDE, WIDE), "double", "({0} / {1})", lambda a, b: divide(float(a), float(b))),
    "+ number": with_number("+", lambda a, b: a + b, 1, 100),
    "* number": with_number("*", lambda a, b: a * b, 0, 3),
    "// number": with_number("//", floor_divide, 2, 7),
    "% number": with_number("%", lambda a, b: a % b if math.isfinite(a) else NAN, 3, 10),
    "// column": Op((("int64",), ("int64",)), "int64", "({0} // {1})", unless_zero(operator.floordiv), series=None),
    "% column": Op((("int64",), ("int64",)), "int64", "({0} % {1})", unless_zero(operator.mod), series=None),
    "** number": Op((("int64", "uint64"),), None, "({0} ** {p[0]})", lambda ks, a, n: wrap(a**n, ks[0]), ((0,), (2,), (3,)), typed=True),
    "neg": Op((("int64", "double"),), None, "{0}.neg()", lambda ks, v: whole(-v, ks[0]), typed=True, series=None),
    "abs": Op((NUMBERS,), None, "{0}.abs()", lambda ks, v: whole(abs(v), ks[0]), typed=True),
    "floor": Op((NUMBERS,), None, "{0}.floor()", whole_float(math.floor)),
    "ceil": Op((NUMBERS,), None, "{0}.ceil()", whole_float(math.ceil)),
    "trunc": Op((NUMBERS,), None, "{0}.trunc()", whole_float(math.trunc)),
    "round": Op((NUMBERS,), None, "{0}.round()", whole_float(round)),
    "sign": Op((NUMBERS,), None, "{0}.sign()", lambda ks, v: v if v != v else whole(0 if not v else 1 if v > 0 else -1, ks[0]), typed=True),
    "clip": Op(
        (WIDE,),
        None,
        "{0}.clip({p[0]}, {p[1]})",
        lambda ks, v, lo, hi: v if v != v else whole(lo if v < lo else hi if v > hi else v, ks[0]),
        ((0, 5), (2, 2)),
        typed=True,
    ),
    "sqrt": Op((("double",),), "double", "{0}.sqrt()", lambda v: NAN if v < 0 else math.sqrt(v)),
    **{n: math_op(n) for n in ("exp", "expm1", "cos", "sin", "sinh", "cosh", "tanh", "erf", "erfc")},
    "cbrt": math_op("cbrt", fn=cube_root),
    "arctan": math_op("arctan", fn=math.atan),
    "arcsin": math_op("arcsin", -1, 1, fn=math.asin),
    "arccos": math_op("arccos", -1, 1, fn=math.acos),
    "arcsinh": math_op("arcsinh", fn=math.asinh),
    "arccosh": math_op("arccosh", 1, INF, fn=math.acosh),
    "arctanh": math_op("arctanh", -1, 1, fn=lambda v: math.copysign(INF, v) if abs(v) == 1 else math.atanh(v)),
    "log": math_op("log", 0),
    "log10": math_op("log10", 0),
    "log1p": math_op("log1p", -1),
    "is_nan": Op((("double", "float"),), "bool", "{0}.is_nan()", isnan),
    "is_finite": Op((("double", "float"),), "bool", "{0}.is_finite()", math.isfinite),
    "is_infinite": Op((("double", "float"),), "bool", "{0}.is_infinite()", math.isinf),
    "fill_nan": Op((("double",),), None, "{0}.fill_nan({p[0]})", lambda v, to: to if v != v else v, ((None,), (0.5,))),
    "count_ones": bit_op("count_ones", lambda v, w: v.bit_count()),
    "count_zeros": bit_op("count_zeros", lambda v, w: w - v.bit_count()),
    "leading_ones": bit_op("leading_ones", lambda v, w: leading(2**w - 1 - v, w)),
    "leading_zeros": bit_op("leading_zeros", leading),
    "trailing_ones": bit_op("trailing_ones", lambda v, w: trailing(2**w - 1 - v, w)),
    "trailing_zeros": bit_op("trailing_zeros", trailing),
    **{
        name: Op(
            (("int64", "uint64"),),
            "int64",
            f"{{0}}.{name}()",
            lambda v, fn=fn: fn(v % 2**64),
            series=None,
        )
        for name, fn in {
            "bit_width": int.bit_length,
            "popcount": int.bit_count,
            "clz": lambda v: leading(v, 64),
            "ctz": lambda v: trailing(v, 64),
        }.items()
    },
    "to double": Op((tuple(k for k in (*NUMBERS, "bool") if k != "double"),), "double", "{0}.cast('float64')", float),
    "to integer": Op((("double", "bool", "int32", "int8", "uint8"),), "int64", "{0}.cast('int64')", lambda v: to_int(v)),
    "to bool": Op((NUMBERS,), "bool", "{0}.cast('bool')", lambda v: None if v != v else bool(v)),
    "to text": Op(((*INTS, "bool"),), "string", "{0}.cast('string')", lambda v: str(v).lower(), series=None),
    "double to text": Op((("double",),), "string", "{0}.cast('string')", lambda v: FloatText((v,)), rough=True),
}
# fmt: on


def to_int(v: Any) -> int:
    if not math.isfinite(v) or abs(v) >= 2**63:
        raise Skip("no docs give the integer of such a double")
    return int(v)


ANY = (*NUMBERS, "bool", "string")


def rolled(width: int, fn: Callable[[list[Any]], Any]) -> Callable[..., list[Any]]:
    """``fn`` over each full window with no null in it."""

    def of(cells: list[Any]) -> list[Any]:
        held = (cells[max(0, i - width + 1) : i + 1] for i in range(len(cells)))
        return [None if len(h) < width or None in h else fn(h) for h in held]

    return of


def running_product(cells: list[Any]) -> list[Any]:
    out, product = [], 1
    for v in cells:
        product = wrap(product * (1 if v is None else v), "int64")
        out.append(None if v is None else product)
    return out


def differences(cells: list[Any]) -> list[Any]:
    if any(isinstance(v, int) and abs(v) >= 2**53 for v in cells):
        raise Skip("no docs say how the double of such an integer rounds")
    pairs = zip([None, *cells], cells)
    return [None if None in x else float(x[1]) - float(x[0]) for x in pairs]


def between_known(cells: list[Any]) -> list[Any]:
    """Nulls between two values on the line through them."""
    known = [i for i, v in enumerate(cells) if v is not None]
    out = [None if v is None else float(v) for v in cells]
    for a, b in zip(known, known[1:]):
        for i in range(a + 1, b):
            low, high = Fraction(cells[a]), Fraction(cells[b])
            value = float(low + (high - low) * Fraction(i - a, b - a))
            out[i] = Near(value, 1e-14 * float(max(abs(low), abs(high))))
    return out


def finite(cells: list[Any]) -> list[Any]:
    if any(isinstance(v, float) and not abs(v) < 1e100 for v in cells if v is not None):
        raise Skip("no rule here for a column with a NaN or a huge value")
    return cells


def times_seen(cells: list[Any]) -> list[int]:
    counts = Counter(map(key_of, cells))
    return [counts[key_of(v)] for v in cells]


def sort_order(cells: list[Any], down: bool, last: bool) -> list[int]:
    return arrange(cells, [*range(len(cells))], down, last)


def sort_text(name: str) -> str:
    return f"{{0}}.{name}(descending={{p[0]}}, nulls_last={{p[1]}})"


SORTS = tuple((a, b) for a in (False, True) for b in (False, True))
# fmt: off
SHAPES: dict[str, Op] = {
    "when": Op(
        (B, ANY, ANY),
        lambda c, a, b: common(a, b)
        if a == b or {a, b} & {"int64", "double"}
        else skip("no docs give the width"),
        "when({0}).then({1}).otherwise({2})",
        lambda ks, c, a, b: picked(a if c else b, common(*ks[1:])),
        typed=True,
        nulls=True,
        series=None,
    ),
    "when null": Op(
        (B, ("int64", "double", "string")),
        lambda c, a: a,
        "when({0}).then(None).otherwise({1})",
        lambda c, a: None if c else a,
        nulls=True,
        series=None,
    ),
    "where": Op(
        (ANY, B, ANY),
        lambda a, c, b: common(a, b) if a == b else skip("widens"),
        "{0}.where({1}, {2})",
        lambda a, c, b: a if c else b,
        nulls=True,
        series=None,
    ),
    "&": Op((B, B), "bool", "({0} & {1})", three_valued("&"), nulls=True),
    "|": Op((B, B), "bool", "({0} | {1})", three_valued("|"), nulls=True),
    "~": Op((B,), "bool", "(~{0})", lambda v: not v),
    **{sign: Op((WIDE, WIDE), lambda a, b: "bool", f"({{0}} {sign} {{1}})", fn, series=None) for sign, fn in COMPARE.items()},
    "text ==": Op((S, S), "bool", "({0} == {1})", lambda a, b: a == b, series=None),
    "text <": Op((S, S), "bool", "({0} < {1})", lambda a, b: a.encode() < b.encode(), series=None),
    "> number": Op((NUMBERS,), "bool", "({0} > {p[0]})", lambda v, n: v > n, ((0,), (2,), (0.5,))),
    "is_between": Op((WIDE,), "bool", "{0}.is_between({p[0]}, {p[1]})", lambda v, a, b: a <= v <= b, ((0, 5), (1, 1))),
    "is_null": Op((ANY,), "bool", "{0}.is_null()", lambda v: v is None, nulls=True),
    "is_not_null": Op((ANY,), "bool", "{0}.is_not_null()", lambda v: v is not None, nulls=True),
    "isna": Op((ANY,), "bool", "{0}.isna()", lambda v: v is None or v != v, nulls=True),
    "fill_null": Op(
        (("int64", "uint64", "double"),),
        None,
        "{0}.fill_null({p[0]})",
        lambda ks, v, to: whole(to, ks[0]) if v is None else v,
        ((0,), (7,)),
        typed=True,
        nulls=True,
    ),
    "fillna": Op((("double",),), None, "{0}.fillna(0.5)", lambda v: 0.5 if v is None or v != v else v, nulls=True),
    "fill text": Op((S,), None, "{0}.fill_null('gone')", lambda v: "gone" if v is None else v, nulls=True),
    "is_in": Op((("int64", "uint64"),), "bool", "{0}.is_in([1, 2, 7])", lambda v: v in (1, 2, 7), nulls=True),
    "text is_in": Op((S,), "bool", "{0}.is_in(['a', '42', ''])", lambda v: v in ("a", "42", ""), nulls=True),
    "reverse": Op((ANY,), None, "{0}.reverse()", lambda c: c[::-1], column=True),
    "sort": Op((ANY,), None, sort_text("sort"), lambda c, d, n: [c[i] for i in sort_order(c, d, n)], SORTS, column=True),
    "arg_sort": Op((ANY,), "int64", sort_text("arg_sort"), sort_order, SORTS, column=True, series=sort_text("argsort")),
    "is_unique": Op((ANY,), "bool", "{0}.is_unique()", lambda c: [n == 1 for n in times_seen(c)], column=True, series=None),
    "is_duplicated": Op((ANY,), "bool", "{0}.is_duplicated()", lambda c: [n > 1 for n in times_seen(c)], column=True),
    "cum_prod": Op((("int64",),), None, "{0}.cum_prod()", running_product, column=True),
    "cum_count": Op((ANY,), "int64", "{0}.cum_count()", lambda c: [sum(v is not None for v in c[: i + 1]) for i in range(len(c))], column=True),
    "diff": Op((("int64", "double"),), "double", "{0}.diff()", differences, column=True),
    "interpolate": Op((("int64", "double"),), "double", "{0}.interpolate()", lambda c: between_known(finite(c)), column=True, rough=True),
    **{
        f"rolling_{name}": Op(
            (("int64", "double"),),
            "double",
            f"{{0}}.rolling_{name}({args})",
            lambda c, fn=fn: rolled(3, fn)(finite(c)),
            column=True,
            rough=True,
        )
        for name, args, fn in (("median", "3", lambda h: quantile(h, 0.5, "linear")),)
    },
    **{
        f"rolling_{name}": Op(
            (("int64", "double"),),
            "double",
            f"{{0}}.rolling_{name}(3)",
            lambda c, root=root: rolled(3, lambda h: scaled(spread(h, False), 1, root))(finite(c)),
            column=True,
            rough=True,
        )
        for name, root in (("var", False), ("std", True))
    },
}
# fmt: on


def sure(value: float, slack: float) -> Near:
    """``value`` within ``slack``, when that tells it from a wrong value."""
    if slack > 1e-3 * (abs(value) or 1):
        raise Skip("the rounding hides the answer")
    return Near(value, slack)


def scaled(var: Any, by: float, root: bool) -> Near:
    """The variance of :func:`spread` times ``by``, or its root."""
    value, slack = (var.value, var.slack) if isinstance(var, Near) else (var, 0.0)
    value, slack = value * by, slack * by
    if root:
        value = math.sqrt(value)
        slack = slack / value + 4e-16 * value if value else math.sqrt(slack)
    return sure(value, slack)


def skip(why: str) -> Any:
    raise Skip(why)


def picked(v: Any, kind: str) -> Any:
    return v if v is None or kind in ("string", "bool") else whole(v, kind)


ROUNDINGS = tuple((n, name) for n, name in ((3600, "1h"), (DAY, "1d"), (900, "15min"), (7, "7s")))
FORMATS = ("%Y-%m-%d %H:%M:%S %y %j %a %A %b %B", "%I %p %F %T %% %f %s %z %Z")


def unit_change(ks: tuple[str, ...], v: int, unit: str) -> int:
    out = v * PER_SECOND[unit] // PER_SECOND[unit_of(ks[0])]
    return out if abs(out) < 2**63 else skip("does not fit, which is an error")


def parts(table: dict[str, Any], gives: str) -> dict[str, Op]:
    return {
        name: Op(
            (TIMES,),
            gives,
            f"{{0}}.dt.{name.removesuffix('()')}()",
            lambda ks, v, fn=fn: fn(*moment(v, ks[0])),
            typed=True,
            series=f"{{0}}.dt.{name}",
        )
        for name, fn in table.items()
    }


def localized(kind: str, zone: str, *_: str) -> str:
    return skip("is an error") if zone_of(kind) else zoned(kind, zone)


def zoned(kind: str, zone: str, *_: str) -> str:
    return f"timestamp[{unit_of(kind)}, tz={zone}]"


# fmt: off
CLOCK: dict[str, Op] = {
    **parts(PARTS, "int64"),
    **parts(PART_TESTS, "bool"),
    "weekday": Op((TIMES,), "int64", "{0}.dt.weekday()", lambda ks, v: moment(v, ks[0])[0].isoweekday(), typed=True, series=None),
    "strftime": Op((TIMES,), "string", "{0}.dt.strftime({p[0]!r})", lambda ks, v, f: format_time(ks[0], v, f), tuple((f,) for f in FORMATS), typed=True),
    **{
        f"{how} of time": Op(
            (STAMPS,),
            None,
            f"{{0}}.dt.{how}({{p[0][1]!r}})",
            lambda ks, v, rule, how=how: round_time(ks[0], v, rule, how),
            tuple((r,) for r in ROUNDINGS),
            typed=True,
        )
        for how in ("floor", "ceil", "round")
    },
    "midnight": Op((STAMPS,), None, "{0}.dt.normalize()", lambda ks, v: round_time(ks[0], v, (DAY, ""), "floor"), typed=True),
    "date": Op((STAMPS,), "date32[day]", "{0}.dt.date()", lambda ks, v: ticks_of(moment(v, ks[0])[0]) // DAY, typed=True, series="{0}.dt.date"),
    "time": Op(
        (STAMPS,),
        lambda k: f"time{'32' if unit_of(k) in ('s', 'ms') else '64'}[{unit_of(k)}]",
        "{0}.dt.time()",
        lambda ks, v: (
            ticks_of(moment(v, ks[0])[0]) % DAY * PER_SECOND[unit_of(ks[0])]
            + v % PER_SECOND[unit_of(ks[0])]
        ),
        typed=True,
        series="{0}.dt.time",
    ),
    "epoch": Op((STAMPS,), "int64", "{0}.dt.epoch({p[0]!r})", unit_change, tuple((u,) for u in PER_SECOND), typed=True),
    "cast_time_unit": Op(
        (STAMPS,),
        lambda k, u: k.replace(f"[{unit_of(k)}", f"[{u}", 1),
        "{0}.dt.cast_time_unit({p[0]!r})",
        unit_change,
        (("ms",), ("us",), ("ns",)),
        typed=True,
    ),
    "tz_convert": Op(
        (STAMPS,),
        zoned,
        "{0}.dt.tz_convert({p[0]!r})",
        lambda v, z: v,
        tuple((z,) for z in ZONES),
        series="{0}.dt.tz_localize('UTC').dt.tz_convert({p[0]!r})",
    ),
    "tz_localize": Op(
        (STAMPS,),
        localized,
        "{0}.dt.tz_localize({p[0]!r}, {p[1]!r}, {p[2]!r})",
        lambda ks, v, *p: localize(ks[0], v, *p),
        typed=True,
        series=None,
        params=tuple(
            (z, a, n)
            for z in ZONES
            for a in ("earliest", "latest", "NaT")
            for n in ("NaT", "shift_forward", "shift_backward")
        ),
    ),
    "replace_time_zone": Op(
        (STAMPS,),
        localized,
        "{0}.dt.replace_time_zone({p[0]!r}, ambiguous={p[1]!r}, non_existent='null')",
        lambda ks, v, z, a: localize(ks[0], v, z, a, "NaT"),
        typed=True,
        params=tuple((z, a) for z in ZONES for a in ("earliest", "latest", "null")),
    ),
    "difference": Op(
        (STAMPS, STAMPS),
        lambda a, b: f"duration[{unit_of(a)}]" if a == b else skip("two units"),
        "({0} - {1})",
        lambda a, b: wrap(a - b, "int64"),
    ),
    "time <": Op((STAMPS, STAMPS), lambda a, b: "bool" if a == b else skip("two units"), "({0} < {1})", lambda a, b: a < b, series=None),
}
# fmt: on
OPS: dict[str, Op] = TEXTS | NUMERIC | SHAPES | CLOCK
THEMES = {
    "text": (TEXTS, ("string",)),
    "numbers": (NUMERIC, (*NUMBERS, "int64", "double", "bool")),
    "shapes": (SHAPES, ("int64", "double", "string", "bool", "uint64")),
    "clock": (CLOCK, TIMES),
}


@dataclass(frozen=True)
class Node:
    text: str
    kind: str
    cells: list[Any]
    depth: int = 0
    series: str | None = None  # the same over a Series, when it reads plain columns
    uses: tuple[str, ...] = ()  # the functions in it that gave a value


def fits(kind: str, kinds: tuple[str, ...]) -> bool:
    return re.sub(", tz=[^]]*", "", kind) in kinds


def tells(answer: Any) -> bool:
    """Whether to be right in this cell says something."""
    return answer is not None and not isinstance(answer, Silent)


def call(q: Query, name: str, args: list[Node]) -> Node:
    """The function ``name`` of ``args``, with its answer by the model."""
    op, kinds = OPS[name], tuple(a.kind for a in args)
    p = q.pick(op.params)
    if any(a.text.startswith("lit(") for a in args) and {*kinds} & {"int32", "int8", "uint8"}:
        raise Skip("a number keeps the type of a narrow column")
    gives = op.gives(*kinds, *p) if callable(op.gives) else op.gives or kinds[0]
    text = op.text.format(*(a.text for a in args), p=p)
    head = (kinds,) if op.typed else ()
    if op.column:
        cells = op.fn(*head, *(a.cells for a in args), *p)
    else:
        rows = zip(*(a.cells for a in args))
        cells = [None if None in x and not op.nulls else op.fn(*head, *x, *p) for x in rows]
    over = None
    if op.series is not None and all(a.text.startswith("col(") and not a.depth for a in args):
        over = (op.series or op.text).format(*(a.text for a in args), p=p)
    uses = tuple(n for a in args for n in a.uses) + (name,) * any(map(tells, cells))
    return Node(text, gives, cells, 1 + max(a.depth for a in args), over, uses)


def argument(q: Query, kinds: tuple[str, ...], depth: int, first: bool = True) -> Node:
    """A column of one of ``kinds``, a function that gives one, or a constant."""
    columns = [n for n, k in q.table.types.items() if fits(k, kinds) and not q.table.loose(n)]
    if depth and (not columns or q.pick([True, True, False])):
        made = [
            n
            for n, op in OPS.items()
            if not op.rough
            and (op.gives in kinds if isinstance(op.gives, str) else {*op.takes[-1]} & {*kinds})
        ]
        with suppress(Skip):
            node = nested(q, q.pick(made), depth - 1, kinds)
            if fits(node.kind, kinds) and not any(isinstance(v, Texts) for v in node.cells):
                return node
    if columns and (first or q.pick([True, True, False])):
        name = q.pick(columns)
        return Node(f"col({name!r})", q.table.types[name], q.table.cols[name])
    values = {"int64": [0, 3], "double": [0.5, 2.0], "string": ["", "a"]}
    kind = q.pick(k for k in kinds if k in values and not first)
    value = q.pick(values[kind])
    return Node(f"lit({value!r})", kind, [value] * q.table.rows)


def nested(q: Query, name: str, depth: int, kinds: tuple[str, ...] | None = None) -> Node:
    """The function ``name`` of arguments up to ``depth`` functions deep. When its type is that
    of its arguments, they are of ``kinds``."""
    op, args = OPS[name], []
    for i, takes in enumerate(op.takes):
        if kinds and not isinstance(op.gives, str) and {*takes} & {*kinds} and takes != B:
            takes = tuple(k for k in takes if k in kinds)
        args.append(argument(q, takes, depth, not i))
    return call(q, name, args)


def theme_of(name: str) -> tuple[str, ...]:
    return next(kinds for ops, kinds in THEMES.values() if name in ops)


@st.composite
def tables(draw: Callable[..., Any], kinds: tuple[str, ...]) -> Source:
    """A table of the shared sort, half of its columns with the values of :func:`pool_of`."""
    source = draw(base_tables(kinds=kinds))
    rng = random.Random(draw(st.integers(0, 255)))
    cols = dict(source.table.cols)
    for name, kind in source.table.types.items():
        if (pool := pool_of(kind)) and draw(st.integers(0, 3)):
            pool = (
                [v for v in pool if v.isascii()]
                if kind == "string" and rng.random() < 0.5
                else pool
            )
            cols[name] = [None if v is None else rng.choice(pool) for v in cols[name]]
    source.table = replace(source.table, cols=cols)
    return source


AMPLE = "!"  # ends the focus of a query over a table of :func:`ample`


@st.composite
def ample(draw: Callable[..., Any], columns: dict[str, tuple[str, ...]]) -> Source:
    """A table with rows and many values in each of ``columns``, which are of one of the
    types given, and of one type where they can be."""
    rng, rows = random.Random(draw(st.integers(0, 255))), 30
    table, forms, held = Table({"r": "int64"}, {"r": [*range(rows)]}, ("r",)), {"r": "plain"}, ""
    for name, kinds in columns.items():
        kind = held = held if held in kinds else draw(st.sampled_from(kinds))
        cells = make_values(
            kind, rng.choice(["few", "distinct", "edge"]), 1, rng.randrange(99), rows
        )
        if pool := pool_of(kind):
            if kind == "string" and rng.random() < 0.5:
                pool = [v for v in pool if v.isascii()]
            cells = [*rng.sample(pool, min(len(pool), rows - 1)), None]
            cells = rng.sample(cells + rng.choices(cells, k=rows - len(cells)), rows)
        table = table.plus(name, kind, cells)
        forms[name] = draw(st.sampled_from(forms_of(kind)))
    return Source(table, (13, 0, 17), forms)


@st.composite
def expressions(draw: Callable[..., Any], focus: str) -> tuple[Query, Node | None, Counter[str]]:
    """A query of one to three new columns, the first by the function ``focus``, and then
    a filter or not. The counter holds what its answer shows."""
    full, focus = focus.endswith(AMPLE), focus.removesuffix(AMPLE)
    kinds, takes = theme_of(focus), OPS[focus].takes
    names = [n for n in OPS if {*OPS[n].takes[0]} & {*kinds}]
    lists = LISTS in takes
    for _ in range(30 if full else 1):
        columns = {f"v{i}": tuple(k for k in t if k not in LISTS) or S for i, t in enumerate(takes)}
        source = draw(ample(columns) if full else tables(kinds))
        q = Query(draw, source.table, {"T": source})
        made: dict[str, Node] = {}
        for i in range(draw(st.integers(1, 3))):
            depth = int(lists) if full and not i else draw(st.integers(0, 3))
            with suppress(Skip):
                node = nested(q, focus if not i else q.pick(names), depth)
                q.table = q.table.plus(f"x{i}", node.kind, node.cells)
                q.text += f".with_column('x{i}', {node.text})"
                q.steps.append(f"depth {min(node.depth, 4)}")
                made[f"x{i}"] = node
        if any(focus in node.uses for node in made.values()):
            break
    shown: Counter[str] = Counter()
    if made and not full and draw(st.integers(0, 2)) == 0:
        with suppress(Skip):
            node = argument(q, B, 2)
            if node.depth:
                q.table = q.table.kept([i for i, v in enumerate(node.cells) if v])
                q.text += f".filter({node.text})"
                q.steps.append("filter")
                shown.update([*node.uses, *(["filter"] if node.uses else [])])
    for name, node in made.items():
        if any(map(tells, q.table.cols[name])):
            shown.update([*node.uses, f"depth {min(node.depth, 4)}"])
    return q, next(iter(made.values()), None), shown


def check_column(source: Source, node: Node, form: str, folder: Path) -> str | None:
    """None when the function of ``node`` gives the same over the Series of a frame."""
    frame = frame_of(source, form, folder)
    try:
        got = eval(node.series, {"col": frame.__getitem__})
    except Exception as e:
        return f"{type(e).__name__}: {e}"
    answer = read_result(got.rename("x").to_frame())
    return judge(Table({"x": node.kind}, {"x": node.cells}), answer, True)


def is_simplest(data: Any, focus: str) -> bool:
    """Whether to leave out the first query that Hypothesis draws, always the simplest one."""
    return focus.endswith(AMPLE) and data.draw(st.integers(0, 10**6)) == 0


def some_ways(data: Any, query: Query) -> list[Way]:
    """The ways of a query. To write a file takes most of the time, so one in three does. A
    quick run takes the plain way and two more."""
    files = data.draw(st.integers(0, 2)) == 1
    out = [way for way in data.draw(ways(query)) if files or way.frame not in FILES]
    if QUICK and len(out) > 3:
        at = data.draw(st.integers(1, len(out) - 2))
        out = [out[0], *out[at : at + 2]]
    return out


def ask_expression(data: Any, focus: str, seen: Counter[str], folder: Path) -> None:
    if is_simplest(data, focus):
        return
    query, first, shown = data.draw(expressions(focus))
    if first is None:
        return
    ran = some_ways(data, query)
    for way in ran:
        problem = check(query, way, folder)
        assert problem is None, f"{problem}\n\n{script(query.text, way, query.sources)}"
        if shown:
            seen.update([way.frame, way.run, *(["budget"] if way.budget else [])])
    if ran:
        seen.update([*shown, *shapes(query)])
    if first.series:
        form = data.draw(st.sampled_from(["flat", "chunks", "narrow", "view"]))
        problem = check_column(query.sources["T"], first, form, folder)
        table = script("", Way(form), query.sources)
        assert problem is None, f"{problem}\n\n{table}\n{first.series}"
        seen["series"] += bool(first.uses)


def assert_met(
    seen: Counter[str],
    names: list[str],
    test: Callable[[Any, str], None],
    rounds: list[str],
    examples: int,
) -> None:
    """Every name came up with a value, in the quick run too."""
    if SEED or SECONDS:
        return
    draw_rest(seen, names, test, rounds, examples)
    missed = [n for n in names if not seen[n]]
    assert not missed, f"never seen with a value: {missed}"


def test_random_expressions(spill_dir: Path) -> None:  # noqa: F811
    seen: Counter[str] = Counter()
    focuses = [name + AMPLE for name in OPS]

    def test(data: Any, op: str) -> None:
        ask_expression(data, op, seen, spill_dir)

    search(test, focuses, 2)
    assert_met(seen, [*OPS], test, focuses, 2)
    if not QUICK:
        search(test, [*OPS], 2)
    wanted = ["depth 3", "depth 4", "filter", "series", "budget", "stream", "table"]
    assert_reached(seen, wanted, test, [*OPS, *focuses], 2)


@dataclass(frozen=True)
class Silent(Texts):
    """An answer that no docs give: every way gives the same."""

    values: tuple[Any, ...] = ()
    slack: float = 0.0  # by which two ways may differ

    def takes(self, got: Any) -> bool:
        return True

    def agree(self, one: Any, two: Any) -> bool:
        if isinstance(one, float) and isinstance(two, float) and abs(one - two) <= self.slack:
            return True
        return same_cell(one, two)


def moments(cells: list[Any]) -> tuple[int, Fraction, list[Fraction]]:
    """The count, the mean and the second to the fourth central moment."""
    held = [Fraction(v) for v in finite([v for v in cells if v is not None])] or [Fraction(0)]
    mean = sum(held) / len(held)
    return len(held), mean, [sum((v - mean) ** p for v in held) / len(held) for p in (2, 3, 4)]


def shape_of(cells: list[Any], fourth: bool, sample: bool) -> Any:
    """The skewness, or the excess kurtosis, of a population or by the pandas estimator."""
    n, mean, (m2, m3, m4) = moments(cells)
    if not sample and not held_in(cells):
        return None
    if n < 3 + fourth and sample or not m2:
        return Near(NAN, 0.0)
    if m2 < 1e-70:
        raise Skip("the powers leave a double")
    value = float(m4 / m2**2) - 3 if fourth else float(m3) / float(m2) ** 1.5
    if sample and fourth:
        value = (n - 1) / ((n - 2) * (n - 3)) * ((n + 1) * value + 6)
    elif sample:
        value *= math.sqrt(n * (n - 1)) / (n - 2)
    top = float(max(map(abs, held_in(cells)))) / math.sqrt(m2)
    return sure(value, 2**-48 * (1 + top**4) * n)


def pair_stat(name: str, ys: list[Any], xs: list[Any]) -> Any:
    pairs = [
        (Fraction(y), Fraction(x)) for y, x in zip(finite(ys), finite(xs)) if None not in (y, x)
    ]
    n = len(pairs)
    if not n or n < 2 and name != "covar_pop":
        return Silent()
    my, mx = (sum(side) / n for side in zip(*pairs))
    top = float(max(abs(v) for pair in pairs for v in pair)) + 1
    xy = sum((y - my) * (x - mx) for y, x in pairs)
    xx, yy = sum((x - mx) ** 2 for _, x in pairs), sum((y - my) ** 2 for y, _ in pairs)
    if name.startswith("covar"):
        return sure(float(xy / (n - (name == "covar_samp"))), 1e-13 * n * top**2)
    if top > 1e6 or top**2 > 1e6 * min(xx or 1, yy or 1):
        raise Skip("the deviations round")
    if not xx or not yy and name in ("corr", "regr_r2"):
        return Silent(slack=1e-12 * top)
    slope = float(xy / xx)
    if name == "corr":
        value = float(xy) / math.sqrt(xx * yy)
    elif name == "regr_r2":
        value = float(xy**2 / (xx * yy))
    else:
        value = slope if name == "regr_slope" else float(my - xy / xx * mx)
    return sure(value, 1e-12 * (1 + abs(slope)) * top)


@dataclass(frozen=True)
class Roughly(Texts):
    """A number between two others."""

    def takes(self, got: Any) -> bool:
        low, high = self.values
        return got is not None and low <= got <= high


def reach(v: float, values: Iterable[float]) -> float:
    """How far from zero the bucket of ``v`` can end. statistics.rst: a magnitude of less than
    about 1e-20 of the largest one of its sign shares the bucket nearest zero."""
    return max(abs(v), 1.1e-20 * max((abs(w) for w in values if (w > 0) == (v > 0)), default=0))


@dataclass(frozen=True)
class Buckets(Texts):
    """A histogram: each value is in a bucket, which is two percent wide. No docs say what no
    value gives."""

    def takes(self, got: Any) -> bool:
        if not isinstance(got, list):
            return got is None and not self.values
        left, end = sorted(self.values), -INF
        for bucket in got:
            low, high, count = bucket["lo"], bucket["hi"], bucket["count"]
            slack = 1e-9 * max(abs(low), abs(high))
            wide = 0.0203 * max(abs(low), abs(high)) + slack
            if not (-INF < low <= high < INF and end - slack <= low and high <= low + wide):
                return False
            if type(count) is not int or not 0 < count <= len(left):
                return False
            held, left, end = left[:count], left[count:], high
            for v in held:
                shared = v and (v > 0) == (high > 0) and abs(v) <= max(abs(low), abs(high))
                shared = shared and max(abs(low), abs(high)) <= reach(v, self.values)
                if not (low - slack <= v <= high + slack or shared):
                    return False
        return not left


def rough_quantile(cells: list[Any], q: float) -> Any:
    held = sorted(float(v) for v in finite(held_in(cells)))
    if not held:
        return Near(NAN, 0.0)  # statistics.rst
    value = held[max(math.ceil(q * len(held)), 1) - 1]
    low = -reach(value, held) if value < 0 else value
    high = reach(value, held) if value > 0 else value
    slack = 0.01 * (1 + 1e-9)
    return Roughly((max(low - slack * abs(low), held[0]), min(high + slack * abs(high), held[-1])))


def histogram(cells: list[Any]) -> Any:
    return Buckets(tuple(float(v) for v in finite(held_in(cells))))


def product(cells: list[Any]) -> Any:
    held = finite([v for v in cells if v is not None])
    value = math.prod(map(Fraction, held))
    sizes = [abs(Fraction(v)) for v in held if v]
    if math.prod(max(v, 1) for v in sizes) > 1e300 or math.prod(min(v, 1) for v in sizes) < 1e-290:
        raise Skip("past a double")
    return Near(float(value), 1e-15 * len(held) * abs(float(value)))


def bitwise(op: Callable[[int, int], int], cells: list[Any]) -> Any:
    held = [v for v in cells if v is not None]
    return reduce(op, held) if held else None


def held_texts(cells: list[Any]) -> list[str]:
    return sorted({str(v) for v in cells if v is not None}, key=str.encode)


def alone(
    text: str, kinds: tuple[str, ...], gives: str | None, fn: Callable[[list[Any]], Any]
) -> Agg:
    return Agg(kinds, text, lambda k, c, *_: (gives or k, fn(c)))


REALS = ("int64", "double")
# fmt: off
MORE_AGGS: dict[str, Agg] = {
    "skew": alone("{c}.skew()", REALS, "double", lambda c: shape_of(c, False, False)),
    "kurt": alone("{c}.kurt()", REALS, "double", lambda c: shape_of(c, True, False)),
    "sample skew": alone("{c}.skew(bias=False)", REALS, "double", lambda c: shape_of(c, False, True)),
    "sample kurt": alone("{c}.kurt(bias=False)", REALS, "double", lambda c: shape_of(c, True, True)),
    "sumsq": alone(
        "{c}.sumsq()",
        REALS,
        "double",
        lambda c: (lambda total: near(total, total / 10**12))(
            sum((Fraction(v) ** 2 for v in finite(held_in(c))), Fraction(0))
        ),
    ),
    "prod": alone("{c}.prod()", REALS, "double", product),
    "and": alone("{c}.bitwise_and()", ("int64", "uint64"), None, lambda c: bitwise(operator.and_, c)),
    "or": alone("{c}.bitwise_or()", ("int64", "uint64"), None, lambda c: bitwise(operator.or_, c)),
    "xor": alone("{c}.bitwise_xor()", ("int64", "uint64"), None, lambda c: bitwise(operator.xor, c)),
    "midpoint": alone("{c}.quantile(0.75, 'midpoint')", REALS, "double", lambda c: quantile(finite([v for v in c if v is not None]), 0.75, "midpoint")),
    "approx_quantile": alone("{c}.approx_quantile(0.7)", REALS, "double", lambda c: rough_quantile(c, 0.7)),
    "approx_median": alone("{c}.approx_quantile(0.5)", REALS, "double", lambda c: rough_quantile(c, 0.5)),
    "hist": alone(
        "{c}.hist()",
        REALS,
        "list<item: struct<lo: double, hi: double, count: uint64>>",
        histogram,
    ),
    "union": alone("{c}.set_union()", ("int64", "string"), "string", lambda c: "\x1e".join(held_texts(c))),
    "sample": alone("{c}.sample(100)", ("int64", "string"), "list<item: string>", lambda c: held_texts(c) if len({*c}) < 100 else skip("a part of the values")),
    **{name: AGGS[name] for name in ("sum", "mean", "min", "max", "count", "var", "std", "first", "last", "n_unique", "median")},
}
# fmt: on
SKETCHES = ("approx_quantile", "approx_median", "hist")
PAIRS = ("corr", "covar_pop", "covar_samp", "regr_slope", "regr_intercept", "regr_r2")


def aggregates(
    q: Query, focus: str, groups: list[list[int]], depths: Any = (0, 1, 2)
) -> tuple[list[str], dict[str, str], dict[str, list[Any]]]:
    """Up to three aggregates of ``groups``, the first ``focus``: their texts, types and cells."""
    specs, types, cols = list[str](), dict[str, str](), dict[str, list[Any]]()
    for label in (focus, *(q.pick([*MORE_AGGS, *PAIRS]) for _ in range(q.pick([0, 1, 2])))):
        kinds = REALS if label in PAIRS else MORE_AGGS[label].kinds
        node = argument(q, kinds, q.pick(depths))
        by = argument(q, kinds, 0) if label in PAIRS else node
        if label in PAIRS and "y" in q.table.types and q.flag():
            node, by = (Node(f"col({n!r})", "double", q.table.cols[n]) for n in ("y", "x"))
        if label in SKETCHES and "z" in q.table.types and q.flag():
            node = by = Node("col('z')", "double", q.table.cols["z"])
        held = [[[n.cells[i] for i in g] for g in groups] for n in (node, by)]
        name = f"g{len(specs)}"
        if label in PAIRS:
            text, types[name] = f"{node.text}.{label}({by.text})", "double"
            cols[name] = [pair_stat(label, *pair) for pair in zip(*held)]
        else:
            agg = MORE_AGGS[label]
            text = agg.text.format(c=node.text)
            answers = [agg.value(node.kind, cells, q.table, g) for cells, g in zip(held[0], groups)]
            types[name], cols[name] = answers[0][0], [v for _, v in answers]
        specs.append(f"{text}.alias({name!r})")
        if any(map(tells, cols[name])):
            q.seen.update([label, *node.uses])
    return specs, types, cols


@st.composite
def groupings(draw: Callable[..., Any], focus: str) -> Query:
    """A group_by, or time windows over a column in order."""
    full, focus = focus.endswith(AMPLE), focus.removesuffix(AMPLE)
    label, dynamic = focus.removesuffix(" by time"), focus.endswith(" by time")
    if full:
        columns = {"k": ("int64", "string"), "v0": ("int64",), "v1": ("double",), "v2": S}
        source = draw(ample(columns))
        keys = source.table.cols["k"]
        keys[:] = [v[:1] if isinstance(v, str) else v for v in keys]
    else:
        source = draw(tables(("int64", "double", "string", "int64")))
    table, n = source.table, source.table.rows
    if not 0 < n < 1000:
        raise Skip("no group, or a stream of too many parts")
    if dynamic:
        rng, step = random.Random(draw(st.integers(0, 99))), draw(st.sampled_from([1, 4, 50]))
        times = sorted(rng.randrange(-20, n * step) for _ in range(n))
        table = source.table = table.plus("t", "int64", times)
        source.forms["t"] = "plain"
    if label in (*PAIRS, *SKETCHES):
        rng = random.Random(draw(st.integers(0, 99)))
        far = [None, 0.0, 0.5, 1.0, 3.0, 40.0, 1000.0, *[-7.0] * rng.randrange(2)]
        near_zero = [None, *(i / 4 for i in range(-20, 20))]
        for name in ("y", "x") if label in PAIRS else ("z",):
            cells = [rng.choice(near_zero if label in PAIRS else far) for _ in range(n)]
            table = source.table = table.plus(name, "double", cells)
            source.forms[name] = "plain"
    q = Query(draw, table, {"T": source})
    if not dynamic:
        groups = groups_of(table, ["k"])
        specs, types, cols = aggregates(q, label, groups)
        q.text = f".group_by(['k'], dropna=False).agg({', '.join(specs)})"
        keys = {"k": [positive_zero(table.cols["k"][g[0]]) for g in groups]}
        q.table = Table({"k": table.types["k"], **types}, {**keys, **cols}, ("k",), 1)
        return q
    every, origin = draw(st.sampled_from([3, 10, 100])), draw(st.sampled_from([0, 0, 7]))
    period = draw(st.sampled_from([0, 0, 2, 25, 100]))
    windows: dict[int, list[int]] = {}
    start = rounded(times[0] - origin, every, "floor") + origin
    for i, t in enumerate(times):
        at = rounded(t - origin, every, "floor") + origin
        while at >= start and t < at + (period or every):
            windows.setdefault(at, []).append(i)
            at -= every
    starts = sorted(windows)
    if not starts:
        raise Skip("no window")
    specs, types, cols = aggregates(q, label, [windows[s] for s in starts], [0])
    q.text = f".group_by_dynamic('t', {every}, {period}, [{', '.join(specs)}], {origin})"
    q.table = Table({"t": "int64", **types}, {"t": starts, **cols}, ("t",), 2)
    return q


def open_answers(want: Table, got: Table) -> dict[tuple[str, str], Any]:
    """What ``got`` holds in the cells that ``want`` leaves open, by the first column."""
    key = [*want.types][0]
    at = {repr(k): i for i, k in enumerate(got.cols[key])}
    return {
        (name, repr(k)): (v, got.cols[name][at[repr(k)]])
        for name, cells in want.cols.items()
        for k, v in zip(want.cols[key], cells)
        if isinstance(v, Texts)
    }


def disagreement(first: dict[Any, Any], got: dict[Any, Any]) -> str | None:
    """The first open cell in which two ways differ."""
    for place, (want, two) in got.items():
        one = first[place][1]
        same = want.agree(one, two) if isinstance(want, Silent) else same_cell(one, two)
        if not same:
            return f"two ways give {one!r} and {two!r} at {place}"
    return None


def ask_groups(data: Any, focus: str, seen: Counter[str], folder: Path) -> None:
    if is_simplest(data, focus):
        return
    query = None
    for _ in range(30 if focus.endswith(AMPLE) else 1):
        with suppress(Skip):
            query = data.draw(groupings(focus))
            if (
                not focus.endswith(AMPLE)
                or query.seen[focus.removesuffix(AMPLE).removesuffix(" by time")]
            ):
                break
    if query is None:
        return
    first, ran = None, some_ways(data, query)
    for way in ran:
        shown = script(query.text, way, query.sources)
        kept: list[Table] = []
        problem = check(query, way, folder, kept)
        assert problem is None, f"{problem}\n\n{shown}"
        if kept and (got := open_answers(query.table, kept[0])):
            problem = disagreement(first, got) if first else None
            assert problem is None, f"{problem}\n\n{shown}"
            seen["compared"] += first is not None
            first = got if first is None else first
        seen.update([way.frame, way.run, *(["budget"] if way.budget else [])])
    if ran and query.seen:
        seen.update([*query.seen, "by time" if ".group_by_dynamic" in query.text else "by key"])


def test_random_groups(spill_dir: Path) -> None:  # noqa: F811
    seen: Counter[str] = Counter()
    focuses = [f"{name}{how}" for name in (*MORE_AGGS, *PAIRS) for how in ("", " by time")]
    full = [name + AMPLE for name in focuses]

    def test(data: Any, op: str) -> None:
        ask_groups(data, op, seen, spill_dir)

    search(test, full, 2)
    assert_met(seen, [*MORE_AGGS, *PAIRS, "by key", "by time"], test, full, 2)
    if not QUICK:
        search(test, focuses, 2)
    assert_reached(seen, ["compared", "budget", "stream", "table"], test, [*focuses, *full], 2)


def folds(op: str, cells: list[Any], other: list[Any], q: float, back: bool = False) -> list[Any]:
    """The answer of ``op`` over the first 0, 1, 2, ... cells, with its count of values.
    ``back`` says that they come last to first."""
    n, add, squares, best, seen, order = 0, 0, 0, None, set(), list[Any]()
    out = [(0, None)]
    for v, by in zip(cells, other):
        shown = by if op.startswith("arg") else v
        if shown is not None:
            n += 1
            if op in ("sum", "mean", "var", "std"):
                add, squares = add + v, squares + v * v
            elif op == "count_distinct":
                seen.add(v)
            elif op == "quantile":
                insort(order, v)
            elif op == "collect":
                order.append(v)
            elif op != "count":
                better = best is None or (
                    shown > best[0] if op.endswith("max") else shown < best[0]
                )
                best = (shown, v) if better or back and shown == best[0] else best
        out.append((n, folded(op, n, add, squares, best, len(seen), order, q)))
    return out


def folded(
    op: str, n: int, add: Any, squares: Any, best: Any, distinct: int, order: list[Any], q: float
) -> Any:
    if op in ("count", "count_distinct", "collect"):
        return {
            "count": n,
            "count_distinct": distinct,
            "collect": [*order] if op == "collect" else 0,
        }[op]
    if op in ("var", "std"):
        if n < 2:
            return None
        var = (n * squares - add * add) / (n * (n - 1))  # the values are quarters, so it is exact
        value = var if op == "var" else math.sqrt(var)
        return Near(value, 1e-9 * (1 + float(squares) / n)) if var else Near(0.0, 1e-9)
    if not n:
        return None
    if op == "quantile":
        at = q * (n - 1)
        return quantile(order[math.floor(at) : math.floor(at) + 2], at % 1, "linear")
    return (
        add
        if op == "sum"
        else add / n
        if op == "mean"
        else best[1]
        if op.startswith("arg")
        else best[0]
    )


def frame_answers(
    op: str, cells: list[Any], other: list[Any], q: float, ends: list[tuple[int, int]], least: int
) -> list[Any]:
    """``op`` over the rows [low, high) of each row."""
    n = len(cells)
    if all(low == 0 for low, _ in ends):
        whole = folds(op, cells, other, q)
        answers = [whole[high] for _, high in ends]
    elif all(high == n for _, high in ends):
        whole = folds(op, cells[::-1], other[::-1], q, True)
        answers = [whole[n - low] for low, _ in ends]
    else:
        found = {(a, b): folds(op, cells[a:b], other[a:b], q)[-1] for a, b in {*ends}}
        answers = [found[at] for at in ends]
    fixed = op in ("count", "count_distinct", "collect")
    empty = {"count": 0, "count_distinct": 0, "collect": []}.get(op)
    return [
        (empty if a is None else a) if count >= least or fixed else None for count, a in answers
    ]


FRAME_OPS = ("sum", "min", "max", "count", "mean", "var", "std", "count_distinct", "collect")
FRAME_OPS += ("quantile", "arg_max", "arg_min")
PLACED = ("row_number", "rank", "dense_rank", "lag", "lead", "ntile", "first_value", "last_value")
PLACED += ("nth_value", "fill_forward", "delta", "sessionize", "running_sum", "running_min")
PLACED += ("running_max", "running_count", "running_prod")


def placed(
    q: Query, op: str, name: str, out: str
) -> tuple[tuple[Any, ...], str, Callable[..., list[Any]]]:
    """A window function with no frame: its spec, its type and its answers over the cells and
    the order values of one partition."""
    kind = q.table.types[name]
    if op == "row_number":
        return (op, out), "int64", lambda c, o: [*range(1, len(c) + 1)]
    if op == "rank":
        return (op, out), "int64", lambda c, o: [bisect_left(o, v) + 1 for v in o]
    if op == "dense_rank":
        return (op, out), "int64", lambda c, o: [bisect_right(sorted({*o}), v) for v in o]
    if op == "sessionize":
        gap, span = q.pick([1, 3]), q.pick([0, 40])
        return (op, "o", gap, out, None, span), "int64", lambda c, o: sessions(o, gap, span)
    if op in ("lag", "lead", "nth_value", "ntile"):
        k = q.pick([1, 2, 700, 5000])
        if op == "ntile":
            return (op, k, out), "int64", lambda c, o: tiles(len(o), k)
        if op == "nth_value":
            return (
                (op, name, k, out),
                kind,
                lambda c, o: [c[k - 1] if k <= len(c) else None] * len(c),
            )
        step = -k if op == "lag" else k
        return (
            (op, name, k, out),
            kind,
            lambda c, o: [c[i + step] if 0 <= i + step < len(c) else None for i in range(len(c))],
        )
    if op in ("first_value", "last_value"):
        return (op, name, out), kind, lambda c, o: [c[0 if op == "first_value" else -1]] * len(c)
    if op == "fill_forward":
        return (op, name, out), kind, lambda c, o: carried(c)
    if op == "delta":
        return (
            (op, name, out),
            "double",
            lambda c, o: [None if None in x else float(x[1] - x[0]) for x in zip([None, *c], c)],
        )
    if op == "running_count":
        return (op, name, out), "int64", lambda c, o: [*range(1, len(c) + 1)]
    if op == "running_prod":
        return (op, name, out), "int64", lambda c, o: carried(running_product(c))
    return (
        (op, name, out),
        kind,
        lambda c, o: [v for _, v in folds(op[8:], c, c, 0)[1:]],
    )


def carried(cells: list[Any]) -> list[Any]:
    return [*accumulate(cells, lambda a, b: a if b is None else b)]


def tiles(n: int, k: int) -> list[int]:
    small, extra = divmod(n, k)
    return [t + 1 for t in range(min(n, k)) for _ in range(small + (t < extra))]


def sessions(times: list[int], gap: int, span: int) -> list[int]:
    out, number, first, last = [], 0, 0, 0
    for t in times:
        if not number or t - last > gap or span and t - first > span:
            number, first = number + 1, t
        last = t
        out.append(number)
    return out


@st.composite
def large_windows(draw: Callable[..., Any], focus: str) -> Query:
    """One to three window functions over one or two partitions that a small budget cannot hold."""
    rows = draw(st.sampled_from([1500, 2500]))
    rng = random.Random(draw(st.integers(0, 999)))
    ties, nulls = draw(st.sampled_from([1, 3, 40])), draw(st.sampled_from([0, 2]))

    def column(make: Callable[[], Any]) -> list[Any]:
        return [None if i > 9 and rng.random() * 10 < nulls else make() for i in range(rows)]

    cols = {
        "r": [*range(rows)],
        "p": [rng.random() < 0.02 for _ in range(rows)],
        "o": [rng.randrange(rows // ties) for _ in range(rows)],
        "i": column(lambda: rng.randrange(-50, 50)),
        "d": column(lambda: rng.randrange(-400, 400) / 4),
        "s": column(lambda: rng.choice(WORDS)),
        "b": column(lambda: rng.randrange(300)),
        "h": column(lambda: rng.choice([2**62, -(2**62), 2**61, 7])),
    }
    types = dict(
        zip(cols, ("int64", "bool", "int64", "int64", "double", "string", "int64", "int64"))
    )
    source = Source(Table(types, cols, ("r",)), (rows,), dict.fromkeys(cols, "plain"))
    q = Query(draw, source.table, {"T": source})
    part = ["p"] if q.flag() else []
    order = sorted_rows(q.table, [*part, "o"], [False] * 2, [True] * 2)
    out = q.table.kept(order)
    groups = groups_of(out, part) if part else [[*range(rows)]]
    specs = []
    others = (q.pick([*PLACED, *FRAME_OPS]) for _ in range(q.pick([0, 0, 1, 2])))
    for op in (focus, *others):
        x, answers = f"w{len(specs)}", [None] * rows
        if op in PLACED:
            texts = op in ("lag", "lead", "first_value", "last_value", "nth_value", "fill_forward")
            names = ["i"] if op == "running_prod" else ["i", "d", "s"][: 2 + texts]
            name = q.pick(names + ["h"] * (op == "running_sum"))
            spec, kind, fn = placed(q, op, name, x)
        else:
            name = q.pick(["i", "d"] + ["h"] * (op == "sum"))
            mode = q.pick(["rows", "range"])
            ends = [None, None, 0, 2] if op != "collect" else [0, 2]
            before, after, least = q.pick(ends), q.pick(ends), q.pick([0, 1, 3])
            q.seen[
                f"{'start' if before is None else 'near'} to {'end' if after is None else 'near'}"
            ] += 1
            more = {"quantile": (0.3,), "arg_max": ("b",), "arg_min": ("b",)}.get(op, ())
            spec = (f"frame_{op}", name, before, after, x, least, mode, *more)
            kind = {
                "count": "int64",
                "count_distinct": "int64",
                "collect": f"list<item: {types[name]}>",
                "sum": types[name],
                "min": types[name],
                "max": types[name],
                "arg_max": types[name],
                "arg_min": types[name],
            }.get(op, "double")

            def fn(
                c: list[Any],
                o: list[int],
                by: list[Any],
                at: Any = (op, before, after, least, mode),
            ) -> list[Any]:
                op, before, after, least, mode = at
                n = len(c)
                if mode == "rows":
                    ends = [
                        (
                            0 if before is None else max(0, i - before),
                            n if after is None else min(n, i + after + 1),
                        )
                        for i in range(n)
                    ]
                else:
                    ends = [
                        (
                            0 if before is None else bisect_left(o, v - before),
                            n if after is None else bisect_right(o, v + after),
                        )
                        for v in o
                    ]
                return frame_answers(op, c, by, 0.3, ends, least)

        for g in groups:
            args = [[out.cols[n][i] for i in g] for n in (name, "o", "b")]
            for i, v in zip(g, fn(*args[: 2 + (op in FRAME_OPS)])):
                past = kind == "int64" and v is not None and not -(2**63) <= v < 2**63
                answers[i] = None if past else v
                q.seen["a sum past int64"] += past
        out = out.plus(x, kind, answers)
        specs.append(spec)
        q.seen[op] += any(map(tells, answers))
    q.table, q.text = out, f".window({part!r}, ['o'], {specs!r})"
    return q


def ask_window(data: Any, focus: str, seen: Counter[str], folder: Path) -> None:
    if is_simplest(data, focus):
        return
    try:
        query = data.draw(large_windows(focus.removesuffix(AMPLE)))
    except Skip:
        return
    budget, batch = st.sampled_from([1, 2**16, 2**18]), st.sampled_from([0, 700])
    threads = st.sampled_from([1, 2, 16])
    for way in (Way(), Way("flat", data.draw(batch), data.draw(budget), data.draw(threads))):
        os.utime(folder / "spill", (0, 0))
        problem = check(query, way, folder)
        assert problem is None, f"{problem}\n\n{script(query.text, way, query.sources)}"
        seen["spilled"] += (folder / "spill").stat().st_mtime_ns != 0
    seen.update(query.seen)


def test_random_large_windows(spill_dir: Path) -> None:  # noqa: F811
    seen: Counter[str] = Counter()
    full = [name + AMPLE for name in (*PLACED, *FRAME_OPS, *([] if QUICK else FRAME_OPS))]

    def test(data: Any, op: str) -> None:
        ask_window(data, op, seen, spill_dir)

    search(test, full, 2 if QUICK else 4)
    reach = ["start to end", "start to near", "near to end", "near to near", "spilled"]
    reach.append("a sum past int64")
    assert_reached(seen, [*PLACED, *FRAME_OPS, *reach], test, full, 4)


LABELS = ("k", "j", "__index_level_0__")


def labels_of(t: Table) -> list[tuple[Any, ...]]:
    return [*zip(*(t.cols[n] for n in t.types if n in LABELS))]


def in_order(label: tuple[Any, ...]) -> list[tuple[bool, Any]]:
    return [(v is None, 0 if v is None else v) for v in label]


def gathered(t: Table, rows: list[int | None], labels: list[tuple[Any, ...]]) -> Table:
    """The ``rows`` of ``t`` under ``labels``; integers that gain a null are doubles."""
    types, cols = dict[str, str](), dict[str, list[Any]]()
    for n, kind in t.types.items():
        if n in LABELS:
            cols[n] = [label[len(types)] for label in labels]
        else:
            cols[n] = [None if i is None else t.cols[n][i] for i in rows]
            if None in rows and kind in INTS:
                kind, cols[n] = "double", [None if v is None else float(v) for v in cols[n]]
        types[n] = kind
    return Table(types, cols)


def chosen(t: Table, rows: list[int]) -> Table:
    labels = labels_of(t)
    return gathered(t, [*rows], [labels[i] for i in rows])


def aligned(a: Table, b: Table, how: str) -> tuple[Table, Table]:
    """Both tables on the join of their labels."""
    one, two = labels_of(a), labels_of(b)
    if one == two:
        return a, b
    if how == "right":
        return aligned(b, a, "left")[::-1]
    left, right = dict[Any, list[Any]](), dict[Any, list[Any]]()
    for side, labels in ((left, one), (right, two)):
        for i, label in enumerate(labels):
            side.setdefault(label, []).append(i)
    if how == "outer":
        order = sorted({*one, *two}, key=in_order)
        rows = [(label, i) for label in order for i in left.get(label, [None])]
    else:
        rows = [(label, i) for i, label in enumerate(one) if how == "left" or label in right]
    pairs = [(label, i, j) for label, i in rows for j in right.get(label, [None])]
    names = [label for label, _, _ in pairs]
    return gathered(a, [i for _, i, _ in pairs], names), gathered(b, [j for *_, j in pairs], names)


def label_sum(q: Query, a: Table, b: Table) -> tuple[str, Table]:
    sign = q.pick(["+", "-", "*", "/"])
    a, b = aligned(a, b, "outer")
    kinds = (a.types["v"], b.types["v"])
    op = OPS[sign]
    pairs = zip(a.cols["v"], b.cols["v"])
    head = (kinds,) if op.typed else ()
    cells = [None if None in p else op.fn(*head, *p) for p in pairs]
    kind = op.gives(*kinds) if callable(op.gives) else op.gives
    return f"a {sign} b", Table({**a.types, "v": kind}, {**a.cols, "v": cells})


def label_align(q: Query, a: Table, b: Table) -> tuple[str, Table]:
    how, side = q.pick(["outer", "inner", "left", "right"]), q.pick([0, 1])
    axis = ", axis=0" if "w" in a.types else ""
    one, two = labels_of(a), labels_of(b)
    if how == "right" and one != two:
        shared = {*one} & {*two}
        q.seen["right of repeated labels"] += any(
            min(one.count(v), two.count(v)) > 1 for v in shared
        )
    return f"a.align(b, join={how!r}{axis})[{side}]", aligned(a, b, how)[side]


def label_first(q: Query, a: Table, b: Table) -> tuple[str, Table]:
    if len({*labels_of(a)}) < a.rows or len({*labels_of(b)}) < b.rows or a.types != b.types:
        raise Skip("no docs give the answer for a repeated label or for two types")
    if a.types["v"] != "double":
        raise Skip("no docs give the type")
    a, b = aligned(a, b, "outer")
    cells = [y if x is None else x for x, y in zip(a.cols["v"], b.cols["v"])]
    return "a.combine_first(b)", replace(a, cols={**a.cols, "v": cells})


def label_reindex(q: Query, a: Table, b: Table) -> tuple[str, Table]:
    labels, wanted = labels_of(a), labels_of(b)
    names = [v[0] if len(v) == 1 else v for v in wanted]
    if len({*labels}) < len(labels) and wanted != labels:
        raise Skip("refused")
    types = ("int32", "uint64")
    if not names or a.types["k"] in types or any(None in v for v in (*labels, *wanted)):
        raise Skip("a list of labels says its type")
    if wanted == labels:
        return f"a.reindex({names!r})", a
    at = {v: i for i, v in enumerate(labels)}
    rows, fill = [at.get(v) for v in wanted], q.pick([None, 7])
    out = gathered(a, rows, wanted)
    for n, kind in a.types.items():
        if fill is not None and None in rows and n not in LABELS:
            cells = [fill if i is None else a.cols[n][i] for i in rows]
            out.cols[n] = [None if v is None else whole(v, kind) for v in cells]
            out.types[n] = kind
    return f"a.reindex({names!r}, fill_value={fill})", out


def label_near(q: Query, a: Table, b: Table) -> tuple[str, Table]:
    """``reindex`` that takes the row of the nearest label."""
    keys = sorted({v for v in a.cols["k"] if v is not None})
    names = [v for v in b.cols["k"] if v is not None]
    if a.types["k"] != "int64" or "j" in a.types or a.cols["k"] != keys or names in ([], keys):
        raise Skip("a method needs labels in order")
    how, reach = q.pick(["nearest", "ffill", "bfill"]), q.pick([None, None, 0, 2])
    most = q.pick([None, 1, 2]) if how != "nearest" and names == sorted(names) else None
    rows: list[int | None] = [None] * len(names)
    used: Counter[int] = Counter()
    for w, name in sorted(enumerate(names), reverse=how == "bfill"):
        up = bisect_left(keys, name)
        if up < len(keys) and keys[up] == name:
            rows[w] = up
            continue
        near = {"ffill": [up - 1], "bfill": [up], "nearest": [up, up - 1]}[how]
        near = [i for i in near if 0 <= i < len(keys)]
        best = min(near, key=lambda i: abs(keys[i] - name), default=None)
        if best is None or reach is not None and abs(keys[best] - name) > reach:
            continue
        used[best] += 1
        rows[w] = best if most is None or used[best] <= most else None
    q.seen.update([how, f"limit {most}"])
    more = f", method={how!r}, limit={most}, tolerance={reach}"
    return f"a.reindex({names!r}{more})", gathered(a, rows, [(v,) for v in names])


def label_loc(q: Query, a: Table, b: Table) -> tuple[str, Table]:
    labels = labels_of(a)
    if not labels or any(None in v for v in labels):
        raise Skip("a list of labels says its type")
    names = [v[0] if len(v) == 1 else v for v in labels]
    how = q.pick(["list", "slice", "mask"])
    if how == "mask":
        mask = [q.draw(st.booleans()) for _ in labels]
        return f"a.loc[{mask}]", chosen(a, [i for i, m in enumerate(mask) if m])
    if how == "list":
        wanted = [q.pick(names) for _ in range(q.pick([1, 2, 5]))]
        rows = [i for w in wanted for i, v in enumerate(names) if v == w]
        return f"a.loc[{wanted!r}]", chosen(a, rows)
    low, high = sorted([q.pick(names), q.pick(names)])
    if labels != sorted(labels) or len(labels[0]) > 1:
        raise Skip("a slice needs labels in order")
    return f"a.loc[{low!r}:{high!r}]", chosen(
        a, [i for i, v in enumerate(names) if low <= v <= high]
    )


def label_sort(q: Query, a: Table, b: Table) -> tuple[str, Table]:
    names = [n for n in a.types if n in LABELS]
    down, last = [q.flag() for _ in names], q.flag()
    rows = sorted_rows(a, names, down, [last] * len(names))
    order = [not d for d in down]
    args = f"ascending={order if len(names) > 1 else order[0]}"
    if len(names) > 1:
        args += f", level={names!r}"
    return f"a.sort_index({args}, na_position={'last' if last else 'first'!r})", chosen(a, rows)


def label_rows(q: Query, a: Table, b: Table) -> tuple[str, Table]:
    """The steps that keep some rows with their labels."""
    n, k, v = a.rows, q.pick([0, 1, 3, 9]), a.cols["v"]
    every = [*range(n)]
    down = q.flag()
    again = [v.index(x) for x in v]
    picks = [q.draw(st.integers(0, n - 1)) for _ in range(k)] if n else []
    by = '"v", ' if "w" in a.types else ""
    frame = "w" in a.types
    text, rows = q.pick(
        [
            (f"a.head({k})", every[:k]),
            (f"a.tail({k})", every[max(0, n - k) :]),
            (f"a.take({picks})", picks),
            (f"a.sort_values({by}ascending={not down})", arrange(v, every, down, True)),
            *(
                []
                if frame
                else [
                    ("a.dropna()", [i for i in every if v[i] is not None]),
                    ("a.reverse()", every[::-1]),
                    ("a.filter(a > 0)", [i for i in every if v[i] is not None and v[i] > 0]),
                    ("a.drop_duplicates()", [i for i in every if again[i] == i]),
                ]
            ),
        ]
    )
    q.seen[re.findall(r"a\.(\w+)", text)[0]] += 1
    return text, chosen(a, rows)


def label_concat(q: Query, a: Table, b: Table) -> tuple[str, Table]:
    if a.types != b.types:
        raise Skip("two types")
    return "a.concat(b)", Table(a.types, {n: [*a.cols[n], *b.cols[n]] for n in a.cols})


def label_counts(q: Query, a: Table, b: Table) -> tuple[str, Table]:
    if "w" in a.types:
        raise Skip("a frame counts its rows")
    up = q.flag()
    counts = Counter(v for v in a.cols["v"] if v is not None)
    found = sorted(counts.items(), key=lambda x: x[1] if up else -x[1])
    cols = {"v": [v for v, _ in found], "count": [n for _, n in found]}
    return f"a.value_counts(ascending={up})", Table({"v": a.types["v"], "count": "int64"}, cols)


LABELLED = {
    "arithmetic of labels": label_sum,
    "align": label_align,
    "combine_first": label_first,
    "reindex": label_reindex,
    "reindex to the nearest": label_near,
    "loc": label_loc,
    "sort_index": label_sort,
    "rows of labels": label_rows,
    "concat": label_concat,
    "value_counts": label_counts,
}


@st.composite
def labelled(draw: Callable[..., Any], simple: bool) -> tuple[Source, Source]:
    """Two tables of values under labels of the same types, or under ``simple`` ones: whole
    numbers in order."""
    rng = random.Random(draw(st.integers(0, 9999)))
    kind = draw(st.sampled_from(["int64", "int64", "string", "double", "int32", "uint64"]))
    kind = "int64" if simple else kind
    names, wide = {"k": kind}, draw(st.booleans())
    if not simple and draw(st.integers(0, 3)) == 0:
        names["j"] = "string"
    repeats = not simple and draw(st.integers(0, 2)) == 1
    made: list[Source] = []
    for step in (2 if simple else 1, 1):
        rows = draw(st.sampled_from([8, 30, 30, 3, 1, 700, 0]))
        pool = {
            "int64": range(-3, rows * 2, step),
            "int32": range(-3, rows * 2),
            "uint64": range(2**63 - rows, 2**63 + rows + 3),
            "double": [i / 4 for i in range(-3, rows * 2)],
            "string": [w + str(i) for i in range(1 + rows // 12) for w in WORDS],
        }[kind]
        pool = [*pool][: rows // 2 + 1] if repeats else [*pool]
        keys = (rng.choices if repeats else rng.sample)(pool, k=rows)
        if simple or draw(st.booleans()):
            keys.sort()
        if rows and not simple and draw(st.integers(0, 3)) == 0:
            keys[rng.randrange(rows)] = None
        cols = {"k": keys, "j": [rng.choice(["x", "y", "\u00e9"]) for _ in keys]}
        types = dict(names)
        for name in ("v", "w")[: 1 + wide]:
            types[name] = draw(st.sampled_from(["int64", "double"]))
            values = [rng.randrange(-9, 20) for _ in keys]
            cells = [v / 4 if types[name] == "double" else v for v in values]
            cols[name] = [None if rng.random() < 0.1 else v for v in cells]
        table = Table(types, {n: cols[n] for n in types})
        made.append(Source(table, (rows - rows // 3, rows // 3), dict.fromkeys(types, "plain")))
    if draw(st.integers(0, 3)) == 0:
        same = {n: [*made[0].table.cols[n]] for n in names} | {
            n: made[0].table.cols[n][::-1] for n in ("v", "w")[: 1 + wide]
        }
        made[1] = replace(made[0], table=Table(made[0].table.types, same))
    return made[0], made[1]


def ask_labels(data: Any, focus: str, seen: Counter[str], folder: Path) -> None:
    sources = data.draw(labelled(focus == "reindex to the nearest"))
    a, b = (s.table for s in sources)
    q = Query(data.draw, a, {"a": sources[0], "b": sources[1]})
    held = [n for n in a.types if n in LABELS]
    try:
        text, want = LABELLED[focus](q, a, b)
    except Skip:
        return
    series = focus in ("arithmetic of labels", "combine_first") or "w" not in a.types
    pick = "v" if series and focus != "concat" else ""
    if pick:
        want = Table(*({n: v for n, v in x.items() if n != "w"} for x in (want.types, want.cols)))
    form = data.draw(st.sampled_from(["flat", "chunks", "narrow", "view"]))
    names: dict[str, Any] = {}
    for name, source in zip("ab", sources):
        frame = frame_of(source, form, folder).set_index(held)
        names[name] = frame[pick] if pick else frame
    shown = f"{text}\n{form} {held} {pick}\na = {a}\nb = {b}"
    try:
        out = eval(text, names)
        got = read_result(out if hasattr(out, "columns") else out.to_frame())
    except Exception as e:
        raise AssertionError(f"{type(e).__name__}: {e}\n\n{shown}") from e
    # No docs give the place of the index among the columns of a frame.
    if not pick and got.types.keys() == want.types.keys():
        got = Table({n: got.types[n] for n in want.types}, got.cols)
    problem = judge(want, got, True)
    assert problem is None, f"{problem}\n\n{shown}"
    if not any(tells(v) for n, c in want.cols.items() if n not in LABELS for v in c):
        return
    seen.update([focus, "frame" if not pick else "series", *(+q.seen)])


def test_random_labels(spill_dir: Path) -> None:  # noqa: F811
    seen: Counter[str] = Counter()

    def test(data: Any, op: str) -> None:
        ask_labels(data, op, seen, spill_dir)

    rounds = [*LABELLED, "rows of labels"]
    search(test, rounds, 20 if QUICK else 80)
    rows = ["head", "tail", "take", "sort_values", "dropna", "reverse", "filter", "drop_duplicates"]
    rows += ["ffill", "bfill", "nearest", "limit 1", "limit 2"]
    rows += ["right of repeated labels", "frame", "series"]
    assert_reached(seen, [*LABELLED, *rows], test, rounds, 80)


def held_in(cells: list[Any]) -> list[Any]:
    return [v for v in cells if v is not None]


def deviation(cells: list[Any], ddof: int, root: bool = True, by: bool = False) -> Any:
    """The standard deviation or the variance, over the root of the count when ``by``."""
    held = held_in(cells)
    n = len(held)
    if not n:
        return None
    if n <= ddof:
        return Near(NAN, 0.0)
    share = (n - 1) / (n - ddof) / (n if by else 1)
    return scaled(spread(held, False) if n > 1 else 0.0, share, root)


def by_less_one(cells: list[Any], fn: Callable[[int, int], int]) -> list[Any]:
    """``fn`` of each integer and the one below it, which is missing where that is 0."""
    of = unless_zero(fn)
    return [None if v is None else of(v, wrap(v - 1, "int64")) for v in cells]


def places(cells: list[Any], breaks: list[Any], right: bool, outer: bool) -> list[Any]:
    out = []
    for v in cells:
        at = None if v is None else (bisect_left if right else bisect_right)(breaks, v)
        out.append(at if at is None or outer else at - 1 if 0 < at < len(breaks) else None)
    return out


def nearest(held: list[Any], q: float) -> Any:
    at = q * (len(held) - 1)
    if at % 1 == 0.5:
        raise Skip("no docs settle a tie")
    return float(held[round(at)]) if held else None


def found(order: list[Any], cells: list[Any], how: Callable[..., int] = bisect_left) -> list[int]:
    return [-1 if v is None else how(order, v) for v in cells]


def distinct(cells: list[Any]) -> list[Any]:
    held = held_in(cells)
    return [None] * (len(held) < len(cells)) + sorted({*held})


def first_of(cells: list[Any], best: Callable[..., Any]) -> int:
    held = held_in(cells)
    return cells.index(best(held)) if held else -1


def shares(cells: list[Any], dense: bool) -> list[Any]:
    held = sorted({*cells} - {None}) if dense else sorted(held_in(cells))
    return [
        None if v is None else Near((bisect_left(held, v) + 1) / len(held), 1e-12) for v in cells
    ]


WHOLES = ("int64", "int32", "uint8", "uint64")
SHORT = ("int64", "double")
# fmt: off
# The text over a Series s, the types it takes, the type of an answer with rows and the answer.
REDUCED: dict[str, tuple[str, tuple[str, ...], str, Callable[..., Any]]] = {
    "sum": ("s.sum()", WHOLES, "", lambda c, kind: AGGS["sum"].value(kind, c)[1]),
    "product": ("s.product()", ("int64",), "", lambda c: wrap(math.prod(held_in(c)), "int64")),
    "min": ("s.min()", (*WHOLES, "double", "string"), "", lambda c: min(held_in(c), default=None)),
    "max": ("s.max()", (*WHOLES, "double", "string"), "", lambda c: max(held_in(c), default=None)),
    "mean": ("s.mean()", SHORT, "", lambda c, kind: AGGS["mean"].value(kind, c)[1]),
    "// of whole": ("s // (s - 1)", ("int64",), "same", lambda c: by_less_one(c, operator.floordiv)),
    "% of whole": ("s % (s - 1)", ("int64",), "same", lambda c: by_less_one(c, operator.mod)),
    "median": ("s.median()", SHORT, "", lambda c: quantile(held_in(c), 0.5, "linear")),
    **{f"quantile {how}": (f"s.quantile(0.3, {how!r})", SHORT, "", lambda c, how=how: quantile(held_in(c), 0.3, how)) for how in ("linear", "lower", "higher", "midpoint")},
    "quantile nearest": ("s.quantile(0.3, 'nearest')", SHORT, "", lambda c: nearest(sorted(held_in(c)), 0.3)),
    "var": ("s.var()", SHORT, "", lambda c: deviation(c, 1, False)),
    "var of all": ("s.var(ddof=0)", SHORT, "", lambda c: deviation(c, 0, False)),
    "std": ("s.std()", SHORT, "", lambda c: deviation(c, 1)),
    "sem": ("s.sem()", SHORT, "", lambda c: deviation(c, 1, by=True) if len(held_in(c)) > 1 else skip("no docs")),
    "skew": ("s.skew()", SHORT, "", lambda c: shape_of(c, False, True)),
    "kurt": ("s.kurt()", SHORT, "", lambda c: shape_of(c, True, True)),
    "count": ("s.count()", (*WHOLES, "double", "string"), "", lambda c: len(held_in(c))),
    "how many": ("s.n_unique()", (*WHOLES, "double", "string"), "", lambda c: len({*held_in(c)})),
    "arg_max": ("s.arg_max()", (*WHOLES, "double"), "", lambda c: first_of(c, max)),
    "arg_min": ("s.arg_min()", (*WHOLES, "double"), "", lambda c: first_of(c, min)),
    "is_sorted": ("s.drop_nulls().is_sorted()", (*WHOLES, "double", "string"), "", lambda c: held_in(c) == sorted(held_in(c))),
    "is_sorted down": ("s.sort(descending=True).drop_nulls().is_sorted(descending=True)", (*WHOLES, "string"), "", lambda c: True),
    "all": ("(s > 1).all()", SHORT, "", lambda c: all(v > 1 for v in held_in(c))),
    "any": ("(s > 1).any()", SHORT, "", lambda c: any(v > 1 for v in held_in(c))),
    "unique": ("s.unique()", (*WHOLES, "double", "string"), "same", distinct),
    "unique in order": ("s.unique(maintain_order=True)", (*WHOLES, "double", "string"), "same", lambda c: [*dict.fromkeys(c)]),
    "codes": ("s.factorize()[0]", (*WHOLES, "string"), "int64", lambda c: found(sorted({*held_in(c)}), c)),
    "names": ("s.factorize()[1]", (*WHOLES, "string"), "same", lambda c: sorted({*held_in(c)})),
    "top_k": ("s.drop_nulls().top_k(5)", (*WHOLES, "double"), "same", lambda c: sorted(held_in(c))[::-1][:5]),
    "bottom_k": ("s.drop_nulls().bottom_k(5)", (*WHOLES, "double"), "same", lambda c: sorted(held_in(c))[:5]),
    "cut": ("s.cut(Series([-1, 0, 5]))", SHORT, "int32", lambda c: places(c, [-1, 0, 5], False, True)),
    "cut right": ("s.cut(Series([-1, 0, 5]), right=True)", SHORT, "int32", lambda c: places(c, [-1, 0, 5], True, True)),
    "cut inner": ("s.cut(Series([-1, 0, 5]), right=True, outer=False)", SHORT, "int32", lambda c: places(c, [-1, 0, 5], True, False)),
    "search": ("s.drop_nulls().sort().search_sorted(s.drop_nulls())", WHOLES, "int64", lambda c: found(sorted(held_in(c)), held_in(c))),
    "search right": ("s.drop_nulls().sort().search_sorted(s.drop_nulls(), side='right')", WHOLES, "int64", lambda c: found(sorted(held_in(c)), held_in(c), bisect_right)),
    "rank share": ("s.rank('min', pct=True)", SHORT, "double", lambda c: shares(c, False)),
    "rank share dense": ("s.rank('dense', pct=True)", SHORT, "double", lambda c: shares(c, True)),
}
# fmt: on


@st.composite
def many_values(draw: Callable[..., Any], kinds: tuple[str, ...]) -> Source:
    """A column of more rows than the threads of one core take."""
    kind = draw(st.sampled_from([k for k in kinds if k in ("int64", "string")]))
    rng, rows = random.Random(draw(st.integers(0, 99))), 140_000
    span, tail = draw(st.sampled_from([300, 40_000, 2**40])), draw(st.sampled_from(["", "z" * 20]))
    cells = [rng.randrange(-span, span) if rng.random() < 0.99 else None for _ in range(rows)]
    if kind == "string":
        cells = [None if v is None else f"{v}{tail}" for v in cells]
    return Source(
        Table({"v0": kind}, {"v0": cells}), (rows // 3, rows - rows // 3), {"v0": "plain"}
    )


MANY = [f"{name} of many" for name in ("how many", "unique", "unique in order", "codes", "names")]


def ask_column(data: Any, focus: str, seen: Counter[str], folder: Path) -> None:
    if is_simplest(data, focus):
        return
    op, many = focus.removesuffix(AMPLE).removesuffix(" of many"), focus.endswith(" of many")
    text, kinds, gives, fn = REDUCED[op]
    if many:
        drawn = many_values(kinds)
    else:
        full = focus.endswith(AMPLE)
        drawn = ample({"v0": kinds}) if full else tables((data.draw(st.sampled_from(kinds)),))
    source = data.draw(drawn)
    name = next((n for n, k in source.table.types.items() if n != "r" and k in kinds), None)
    if name is None:
        return
    kind, cells = source.table.types[name], source.table.cols[name]
    if any(isinstance(v, float) and not abs(v) < 1e100 for v in cells):
        cells = source.table.cols[name] = [
            None if isinstance(v, float) and not abs(v) < 1e100 else v for v in cells
        ]
    if any(v == 0 and isinstance(v, float) for v in cells):
        cells = source.table.cols[name] = [None if v is None else v + 0.0 for v in cells]
    try:
        want = fn(cells, kind) if op in ("sum", "mean") else fn(cells)
    except Skip:
        return
    form = data.draw(st.sampled_from(["flat", "chunks", "narrow", "view"]))
    shown = f"{text}\n{form} {str(source)[:20000]}"
    frame = frame_of(source, form, folder)
    try:
        got = eval(text, {"s": frame[name], "Series": Series})
    except Exception as e:
        raise AssertionError(f"{type(e).__name__}: {e}\n\n{shown}") from e
    if gives:
        table = Table({"x": kind if gives == "same" else gives}, {"x": want})
        problem = judge(table, read_result(got.rename("x").to_frame()), True)
    else:
        problem = None if same_cell(want, got) else f"want {want}, got {got!r}"
    assert problem is None, f"{problem}\n\n{shown}"
    if op in ("sum", "min", "max", "mean", "var", "std", "skew", "kurt") and kind != "string":
        whole = frame.select(name)
        for held in (getattr(whole, op)(), getattr(whole.lazy(), op)().collect()):
            out = read_result(held).cols[name][0]
            # The docs of Series.var() promise NaN for one value, those of a frame say nothing.
            few_values = op in ("var", "std") and len(held_in(cells)) == 1 and out is None
            assert few_values or same_cell(want, out), (
                f"a frame gives {out}, want {want}\n\n{shown}"
            )
            seen["frame"] += 1
    seen[f"{op} of many" if many else op] += len({*held_in(cells)}) > 1


def test_random_columns(spill_dir: Path) -> None:  # noqa: F811
    seen: Counter[str] = Counter()
    full = [name + AMPLE for name in REDUCED]

    def test(data: Any, op: str) -> None:
        ask_column(data, op, seen, spill_dir)

    search(test, full, 4)
    assert_met(seen, [*REDUCED], test, full, 4)
    if not QUICK:
        search(test, [*REDUCED], 12)
        search(test, MANY, 2)
    assert_reached(seen, [*MANY, "frame"], test, [*full, *MANY], 2)


def test_the_open_answers_refuse_a_wrong_one() -> None:
    bucket = {"lo": 0.99, "hi": 1.01, "count": 2}
    assert Buckets((1.0, 1.0)).takes([bucket])
    for cells, right, wrong in (
        ([1, 100, 200], 99.5, 98.5),
        ([1, 100], 1.0, 0.995),
        ([4], 4.0, 4.01),
    ):
        assert rough_quantile(cells, 0.5).takes(right)
        for bad in (None, NAN, wrong, 50.0):
            assert not rough_quantile(cells, 0.5).takes(bad)
    for change in ({"count": 1}, {"count": 0}, {"hi": 1.2}, {"lo": NAN, "hi": NAN}):
        assert not Buckets((1.0, 1.0)).takes([bucket | change])
    small = {"lo": 0.99e-20, "hi": 1.01e-20, "count": 1}
    assert Buckets((1e-300, 1.0)).takes([small, bucket | {"count": 1}])
    assert not Buckets((1e-19, 1.0)).takes([small, bucket | {"count": 1}])
    other = {"lo": 1.99, "hi": 2.02, "count": 1}
    assert Buckets((1.0, 1.0, 2.0)).takes([bucket, other])
    for wrong in (None, [], [bucket], [other, bucket], [bucket, bucket]):
        assert not Buckets((1.0, 1.0, 2.0)).takes(wrong)
    assert FloatText((0.1,)).takes("0.1") and not FloatText((0.1,)).takes("0.2")
