# SPDX-License-Identifier: MIT
"""Random duql expressions and questions over random traces, and their model in plain Python.
docs/source/reference/duql.rst is the rule."""

from __future__ import annotations

import importlib
import json
import math
import os
import re
import shutil
import tempfile
from collections import Counter
from collections.abc import Callable, Collection, Iterable
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from functools import partial
from itertools import repeat, takewhile
from multiprocessing import get_context
from pathlib import Path
from typing import Any, NamedTuple

import pytest
from hypothesis import Phase, assume
from hypothesis import strategies as st

import dftracer.utils as dftu
from dftracer.utils.dftracer_utils_ext import duql_canonical
from dftracer.utils.runtime import Runtime
from dftracer.utils.trace import TraceViewer

from .random_queries_common import (
    COMPARE,
    MISSING,
    Near,
    Query,
    Skip,
    Table,
    TraceQuery,
    TraceWay,
    both,
    either,
    judge,
    open_trace,
    positive_zero,
    read_result,
    same_cell,
    spread,
    total,
    widen,
)

INT, DOUBLE, TEXT, BOOL = "int64", "double", "string", "bool"
INT_LIST, TEXT_LIST = "list<item: int64>", "list<item: string>"
KINDS = {"i": INT, "d": DOUBLE, "s": TEXT, "b": BOOL, "l": INT_LIST, "w": TEXT_LIST}
Files = list[list[list[dict[str, Any]]]]  # of blocks of events
WORDS = ["", "x", "yy\u00e9", "Key-12", "key-7-b", "a b ", "50%", "a_b", "\u00c9X", "a\nb", "abcab"]
NUMBERS = ["7", "-12", "12", "x1"]


def fit(v: int) -> int | None:
    """duql.rst: an integer result outside int64 is unknown."""
    return v if -(2**63) <= v < 2**63 else None


def exact(v: int) -> float:
    if abs(v) > 2**53:
        raise Skip("rounds on its way to a double")
    return float(v)


def tie_up(v: float, digits: int = 0) -> float:
    return float(Decimal(v).quantize(Decimal(1).scaleb(-digits), ROUND_HALF_UP))


def no_null(items: list[Any]) -> list[Any]:
    if not items or None in items:
        raise Skip("no docs give the sum or the best of no item or of a null one")
    return items


def item(items: list[Any], at: int) -> Any:
    return items[at] if -len(items) <= at < len(items) else None


def unique(items: list[Any]) -> list[Any]:
    return list(dict.fromkeys(items))


def ascending(items: list[Any]) -> list[Any]:
    return sorted(v for v in items if v is not None) + [None] * items.count(None)


def like(text: str, pattern: str, escape: str = "", flags: int = 0) -> bool:
    out, at = "", 0
    while at < len(pattern):
        c = pattern[at]
        if escape and c == escape:
            at += 1
            out += re.escape(pattern[at])
        else:
            out += {"%": ".*", "_": "."}.get(c, re.escape(c))
        at += 1
    return bool(re.fullmatch(out, text, re.S | flags))


def group_text(pattern: str, group: int, text: str) -> str | None:
    found = re.search(pattern, text)
    return found and found[group]


def when(us: int) -> datetime:
    if abs(us) > 2**55:
        raise Skip("no year of four digits")
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=us)


def ascii_case(text: str, up: bool) -> str:
    return "".join((c.upper() if up else c.lower()) if c.isascii() else c for c in text)


class Fn(NamedTuple):
    """A duql function or operator: the kinds of its answer and its arguments, its text and its
    model. An answer is null where an argument is, unless ``open``. ``only`` names the place
    that runs it, ``frame`` spells it for a frame and ``rough`` allows a relative error."""

    out: str
    args: str
    text: str
    model: Callable[..., Any]
    frame: str = ""
    only: str = ""
    open: bool = False
    rough: bool = False


PATTERNS = [
    *("a", "^a", "b$", "[a-c]+", r"\d+", "(?i)key", "x|yy", r"\bb\b", r"k(e|x)y-(\d)"),
    *("^$", "^(a|b)+$", "[^ -~]", "a.*b", "(?s)a.b", r"^[[:alpha:]]", "\u00e9$"),
]
LIKES = ["%", "", "a%", "%b", "%y%", "_", "a_b", "Key-__", "%-%-%"]
STARTS = ["", "a", "k", "\u00c9"]
DATE_PARTS: dict[str, Callable[[datetime], int]] = {
    **{p: lambda t, p=p: getattr(t, p) for p in ("year", "month", "day", "hour", "minute")},
    "second": lambda t: t.second,
    "millisecond": lambda t: t.microsecond // 1000,
    "microsecond": lambda t: t.microsecond,
    "nanosecond": lambda t: 0,
    "day_of_week": lambda t: t.weekday(),
    "day_of_year": lambda t: t.timetuple().tm_yday,
    "quarter": lambda t: (t.month + 2) // 3,
    "iso_week": lambda t: t.isocalendar()[1],
    "iso_year": lambda t: t.isocalendar()[0],
}
DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
MONTHS = (
    "January February March April May June July August September October November December".split()
)
STAMP = "%Y %y %m %d %H %I %M %S %f %j %a %A %b %B %p %F %T %z %Z %%"


def stamp(t: datetime) -> str:
    """``STAMP`` of a time in UTC, with the English names in any locale."""
    day, month, half = DAYS[t.weekday()], MONTHS[t.month - 1], "PM" if t.hour > 11 else "AM"
    head = f"{t:%Y %y %m %d %H %I %M %S %f %j} {day[:3]} {day} {month[:3]} {month} {half}"
    return f"{head} {t:%Y-%m-%d %H:%M:%S} +0000 UTC %"


def every(tests: Iterable[bool | None]) -> bool | None:
    held = [*tests]
    return False if False in held else None if None in held else True


def some(tests: Iterable[bool | None]) -> bool | None:
    held = [*tests]
    return True if True in held else None if None in held else False


def skip() -> Any:
    raise Skip("too large")


def as_python(pattern: str) -> str:
    return pattern.replace("[[:alpha:]]", r"[^\W\d_]")


def between_all(a: Any, b: Any, c: Any) -> bool | None:
    return both(None if None in (a, b) else a >= b, None if None in (a, c) else a <= c)


FNS = [
    Fn("i", "ii", "({0} + {1})", lambda a, b: fit(a + b), "({0} + {1})"),
    Fn("i", "ii", "({0} - {1})", lambda a, b: fit(a - b), "({0} - {1})"),
    Fn("i", "ii", "({0} * {1})", lambda a, b: fit(a * b), "({0} * {1})"),
    Fn("i", "ii", "({0} // {1})", lambda a, b: fit(a // b) if b else None),
    Fn("i", "ii", "({0} % {1})", lambda a, b: a % b if b else None),
    Fn("i", "i", "(-{0})", lambda a: fit(-a)),
    Fn("i", "i", "abs({0})", lambda a: fit(abs(a))),
    Fn("i", "i", "floor({0})", lambda a: a),
    Fn("i", "s", "len({0})", len),
    Fn("i", "s", "int({0})", lambda s: int(s) if re.fullmatch("-?[0-9]+", s) else None),
    Fn("i", "ii", "min({0}, {1})", min),
    Fn("i", "iii", "max({0}, {1}, {2})", max),
    Fn("i", "ii", "({0} ?? {1})", lambda a, b: b if a is None else a, open=True),
    Fn(
        "i",
        "ii",
        "coalesce({0}, {1}, 7)",
        lambda *v: next((x for x in v if x is not None), 7),
        open=True,
    ),
    Fn("i", "bii", "if({0}, {1}, {2})", lambda c, a, b: a if c is True else b, open=True),
    Fn("i", "bi", "case {{ {0} => {1} }}", lambda c, a: a if c is True else None, open=True),
    Fn(
        "i",
        "bibii",
        "case({0}, {1}, {2}, {3}, {4})",
        lambda c, a, e, b, z: a if c is True else b if e is True else z,
        open=True,
    ),
    Fn("i", "l", "len({0})", len),
    Fn("i", "l", "first({0})", lambda x: item(x, 0)),
    Fn("i", "l", "last({0})", lambda x: item(x, -1)),
    Fn("i", "l", "sum({0})", lambda x: fit(sum(no_null(x)))),
    Fn("i", "l", "max({0})", lambda x: max(no_null(x))),
    Fn("i", "l", "min({0})", lambda x: min(no_null(x))),
    Fn("i", "l", "index_of({0}, 5)", lambda x: x.index(5) if 5 in x else None),
    Fn("i", "Li", "{0}[{1}]", item),
    Fn("i", "L", "{0}[-2]", lambda x: item(x, -2)),
    Fn("i", "t", "bin({0}, 7)", lambda t: t // 7 * 7),
    Fn("i", "t", "bin({0}, 2ms)", lambda t: t // 2000 * 2000),
    Fn("i", "t", "({0} - 1ms)", lambda t: t - 1000),
    *(
        Fn("i", "t", f'date_part({{0}}, "{p}")', lambda t, f=f: f(when(t)))
        for p, f in DATE_PARTS.items()
    ),
    Fn("d", "ii", "({0} / {1})", lambda a, b: exact(a) / exact(b) if b else None),
    Fn("d", "di", "({0} + {1})", lambda a, b: a + b, "({0} + {1})"),
    Fn("d", "dd", "({0} - {1})", lambda a, b: a - b, "({0} - {1})"),
    Fn("d", "id", "({0} * {1})", lambda a, b: a * b, "({0} * {1})"),
    Fn("d", "d", "(floor({0}) * 1.0)", lambda a: float(math.floor(a))),
    Fn("d", "d", "(ceil({0}) * 1.0)", lambda a: float(math.ceil(a))),
    Fn("d", "d", "abs({0})", abs),
    Fn("d", "d", "(round({0}) * 1.0)", tie_up),
    Fn("d", "d", "round({0}, 1)", lambda a: tie_up(a, 1), rough=True),
    Fn("d", "i", "exp({0})", lambda a: math.exp(a) if abs(a) < 99 else skip(), rough=True),
    Fn("d", "d", "log({0})", lambda a: math.log(a) if a > 0 else None, rough=True),
    Fn("d", "d", "pow({0}, 2)", lambda a: a**2, rough=True),
    Fn("d", "i", "float({0})", exact),
    Fn("d", "t", "to_seconds({0})", lambda t: t / 1e6, rough=True),
    Fn("d", "dd", "({0} ?? {1})", lambda a, b: b if a is None else a, open=True),
    Fn("s", "ss", 'concat({0}, "-", {1})', lambda a, b: f"{a}-{b}"),
    Fn("s", "si", "concat({0}, {1})", lambda a, b: f"{a}{b}"),
    Fn("s", "s", "lower({0})", lambda s: ascii_case(s, False)),
    Fn("s", "s", "upper({0})", lambda s: ascii_case(s, True)),
    Fn("s", "s", "trim({0})", lambda s: s.strip(" \n")),
    Fn("s", "s", "substr({0}, 1)", lambda s: s[1:]),
    Fn("s", "s", "substr({0}, 1, 2)", lambda s: s[1:3]),
    Fn("s", "s", 'replace({0}, "a", "zz")', lambda s: s.replace("a", "zz")),
    Fn(
        "s",
        "s",
        r'regex_replace({0}, "([a-z])(\\d|-)", "$2<$1>$$")',
        lambda s: re.sub(r"([a-z])(\d|-)", r"\2<\1>$", s),
    ),
    Fn(
        "s", "s", 'regex_replace({0}, "(?<w>b+)", "[${{w}}]")', lambda s: re.sub("(b+)", r"[\1]", s)
    ),
    Fn("s", "s", 'regex_replace({0}, "q*", "-")', lambda s: re.sub("q*", "-", s)),
    Fn("s", "s", r'extract({0}, "[a-z]+")', lambda s: group_text("[a-z]+", 0, s)),
    Fn(
        "s",
        "s",
        r'extract({0}, "([A-Z])(\\w)", 2)',
        lambda s: group_text(r"([A-Z])(\w)", 2, s),
    ),
    Fn("s", "i", "string({0})", str),
    Fn("s", "i", "json({0})", lambda a: "null" if a is None else str(a), only="late", open=True),
    Fn("s", "s", 'type({0} ?? "")', lambda s: "string", open=True),
    Fn("s", "bss", "if({0}, {1}, {2})", lambda c, a, b: a if c is True else b, open=True),
    Fn("s", "ss", "({0} ?? {1})", lambda a, b: b if a is None else a, open=True),
    Fn("s", "w", 'join({0}, "+")', lambda x: "+".join(v for v in x if v is not None)),
    Fn("s", "W", "{0}[1]", lambda x: item(x, 1)),
    Fn("s", "t", f'format_time({{0}}, "{STAMP}")', lambda t: stamp(when(t))),
    Fn("s", "t", 'format_time({0}, "%s")', lambda t: str(t // 10**6)),
    *(
        Fn("b", "ii", f"{{0}} {o} {{1}}", f, f"({{0}} {o} {{1}})", open=True)
        for o, f in COMPARE.items()
    ),
    *(
        Fn("b", "di", f"{{0}} {o} {{1}}", f, f"({{0}} {o} {{1}})", open=True)
        for o, f in COMPARE.items()
    ),
    *(
        Fn("b", "ss", f"{{0}} {o} {{1}}", f, f"({{0}} {o} {{1}})", open=True)
        for o, f in COMPARE.items()
    ),
    Fn("b", "ii", "{0} in [{1}, 3]", lambda a, b: None if a is None else a in (b, 3), open=True),
    Fn("b", "s", '{0} not in ["x", "a_b"]', lambda s: s not in ("x", "a_b")),
    Fn("b", "iii", "{0} between {1} and {2}", between_all, open=True),
    Fn("b", "i", "{0} not between 1 and 5", lambda a: not 1 <= a <= 5),
    Fn("b", "i", "{0} is null", lambda a: a is None, "{0}.is_null()", "late", open=True),
    Fn("b", "s", "{0} is not null", lambda a: a is not None, "(~{0}.is_null())", "late", open=True),
    Fn("b", "C", "{0} is null", lambda a: a is None, only="scan", open=True),
    Fn("b", "C", "{0} is missing", lambda a: a == MISSING, only="scan", open=True),
    Fn("b", "C", "{0} is not missing", lambda a: a != MISSING, only="scan", open=True),
    Fn("b", "C", "exists({0})", lambda a: a != MISSING, only="scan", open=True),
    Fn("b", "C", 'type({0}) == "null"', lambda a: a is None, only="scan", open=True),
    Fn("b", "C", 'type({0}) == "missing"', lambda a: a == MISSING, only="scan", open=True),
    Fn("b", "bb", "({0} and {1})", both, "({0} & {1})", open=True),
    Fn("b", "bb", "({0} or {1})", either, "({0} | {1})", open=True),
    Fn("b", "b", "(not {0})", lambda a: not a, "(~{0})"),
    *(Fn("b", "s", f'{{0}} like "{p}"', lambda s, p=p: like(s, p)) for p in LIKES),
    Fn("b", "s", '{0} not like "%b"', lambda s: not like(s, "%b")),
    Fn("b", "s", '{0} ilike "KEY%"', lambda s: like(s, "KEY%", flags=re.I | re.A)),
    Fn("b", "s", '{0} not ilike "%B"', lambda s: not like(s, "%B", flags=re.I | re.A)),
    Fn("b", "s", '{0} like "50!%" escape "!"', lambda s: like(s, "50!%", "!")),
    Fn("b", "s", '{0} like "%!_%" escape "!"', lambda s: like(s, "%!_%", "!")),
    *(
        Fn("b", "s", "{0} ~ " + json.dumps(p), lambda s, p=p: bool(re.search(as_python(p), s)))
        for p in PATTERNS
    ),
    Fn("b", "s", '{0} ~* "KEY|\u00e9x"', lambda s: bool(re.search("KEY|\u00e9x", s, re.I))),
    Fn("b", "s", '{0} !~ "[0-9]"', lambda s: not re.search("[0-9]", s)),
    Fn("b", "s", '{0} !~* "X"', lambda s: not re.search("X", s, re.I)),
    Fn("b", "S", '"B" in {0}', lambda s: "b" in ascii_case(s, False)),
    Fn("b", "S", '"b" not in {0}', lambda s: "b" not in ascii_case(s, False)),
    *(
        Fn(
            "b",
            "s",
            f'starts_with({{0}}, "{p}")',
            lambda s, p=p: s.startswith(p),
            f'{{0}}.str.starts_with("{p}")',
        )
        for p in STARTS
    ),
    Fn("b", "ss", "starts_with({0}, {1})", str.startswith),
    Fn("b", "ss", "ends_with({0}, {1})", str.endswith),
    Fn("b", "ss", "contains({0}, {1})", lambda a, b: b in a),
    Fn("b", "li", "contains({0}, {1})", lambda x, v: v in x, only="scan"),
    Fn("b", "l", "contains({0}, 5)", lambda x: 5 in x),
    Fn("b", "w", 'contains({0}, "x")', lambda x: "x" in x, only="scan"),
    Fn("b", "L", "any({0}) > 3", lambda x: any(v > 3 for v in x if v is not None)),
    Fn("b", "L", "all({0}) > 3", lambda x: every(None if v is None else v > 3 for v in x)),
    Fn(
        "b", "LR", "any({0}, . > ^.{1})", lambda x, r: some(None if v is None else v > r for v in x)
    ),
    Fn(
        "b",
        "W",
        'any({0}, . like "%b" or . == "x")',
        lambda x: some(None if v is None else v == "x" or v[-1:] == "b" for v in x),
    ),
    Fn("b", "l", "any({0}) == 5", lambda x: 5 in x),
    # A slice of no list is null, and its text is "null"; the text of a missing field is unknown.
    Fn("b", "l", 'json(slice({0}, 0)) == "[5,1]"', lambda x: x == [5, 1], only="scan", open=True),
    Fn("l", "L", "slice({0}, 1)", lambda x: x[1:]),
    Fn("l", "L", "slice({0}, -2, -1)", lambda x: x[-2:-1]),
    Fn("l", "L", "sort({0})", ascending),
    Fn("l", "L", "unique({0})", unique),
    Fn("l", "ii", "[{0}, {1}]", lambda *v: [*v], open=True),
    Fn("w", "s", 'split({0}, "-")', lambda s: s.split("-")),
    Fn("w", "W", "sort({0})", ascending),
    Fn("w", "ss", "[{0}, {1}]", lambda *v: [*v], open=True),
]


@dataclass
class Program(Query):
    """A duql program while it is drawn, over the rows ``data`` of a trace."""

    data: Table = field(default_factory=lambda: Table({}, {}), repr=False)
    raw: dict[str, list[Any]] = field(default_factory=dict, repr=False)  # with MISSING
    files: Files = field(default_factory=list, repr=False)
    counts: set[str] = field(default_factory=set)  # the aggregates that count
    decls: list[str] = field(default_factory=list)
    params: dict[str, Any] = field(default_factory=dict)
    frame: str = ""
    plain: bool = False  # draw only what a frame can ask too
    scan: bool = True  # only filters so far, which read the records
    shown: bool = False  # a stage named the columns
    marks: set[str] = field(default_factory=set)  # what the program does
    lists: set[str] = field(default_factory=lambda: {"args.l", "args.w"})  # columns that read them
    reads: dict[str, str] = field(default_factory=dict)  # by each new column of a stage, as text
    joined: bool = False  # the order of the rows holds only without a budget
    focus: Any = None
    tally: Counter[str] = field(default_factory=Counter)  # what it did to rows with values
    placed: bool = False  # a stage read the place of a row after a join
    place: str = ""  # the stage that is drawn

    @property
    def query(self) -> str:
        return "".join(f"{d}; " for d in self.decls) + " | ".join(self.steps)

    def new(self, stem: str) -> str:
        taken = {*self.table.types, *re.findall(r"\w+", " ".join(self.decls + self.steps))}
        return next(f"{stem}{i}" for i in range(99) if f"{stem}{i}" not in taken)

    def timed(self, *names: str, null: bool = False) -> list[str]:
        """The time columns, which a rename or a drop takes away."""
        if not {*names} <= {*self.table.types}:
            raise Skip("no time in the rows")
        if not null and any(None in self.table.cols[n] for n in names):
            raise Skip("no docs give the place of a row with no time")
        return [*names]

    def literal(self, v: Any) -> str:
        least = v == -(2**63)
        if least and self.plain:
            raise Skip("no text of a program gives this number")
        if least or not self.plain and self.pick(range(6)) == 0:
            name = f"p{len(self.params)}"
            self.params[name] = v
            return f"${name}"
        shown = json.dumps(v)
        return f"({shown})" if shown.startswith("-") else shown


Drawn = tuple[str, str, list[Any]]  # as duql, as an expression of a frame, and the cells


def argument(q: Program, kind: str, depth: int) -> Drawn:
    t = q.table
    if kind == "C":
        name = q.pick(q.raw)
        return name, "", [q.raw[name][r] for r in t.cols["args.r"]]
    columns = {
        "L": t.named(INT_LIST),
        "W": t.named(TEXT_LIST),
        "S": t.named(TEXT),
        "R": [n for n in ("args.r",) if n in t.types],
    }
    if kind in columns or kind == "t":
        name = q.pick(columns[kind] if kind != "t" else q.timed("ts"))
        return name, f"col({name!r})", t.cols[name]
    if kind not in "bl" or depth:
        form = q.pick(["column", "column", "column", "literal", *["call"] * depth])
    else:
        form = "call"
    if form == "call" or kind in "bw":
        return expression(q, kind, max(depth - 1, 0))
    names = t.named(KINDS[kind])
    if form == "literal" or not names:
        if kind not in "ids":
            raise Skip("no column fits")
        pool = {"i": [0, 1, 5, -3, 2**62], "d": [0.5, -2.5, 4.0], "s": ["a", "b", "x", "\u00e9"]}
        v = q.pick(pool[kind])
        text = q.literal(v)
        return text, f"dftu.lit({v!r})", [v] * t.rows
    name = q.pick(names)
    return name, f"col({name!r})", t.cols[name]


def label(fn: Any) -> str:
    return f"{type(fn).__name__} {fn.out} {fn.args} {fn.text}"


def holds(cells: Iterable[Any]) -> bool:
    return any(c is not None for c in cells)


def fits(q: Program, fn: Fn, root: bool) -> bool:
    if q.plain and not fn.frame or fn.rough and not root:
        return False
    if q.place == "block" and re.match(r"(min|max|sum|first|last)\(\{0\}\)", fn.text):
        return False  # there they are aggregates
    return fn.only in ("", "scan" if q.scan and q.place == "where" else "late")


def expression(q: Program, kind: str, depth: int, root: bool = False) -> Drawn:
    if root and isinstance(q.focus, Fn) and q.focus.out == kind and fits(q, q.focus, True):
        fn, q.focus = q.focus, None
        aimed = fn.args == "C"
    else:
        fn, aimed = q.pick([f for f in FNS if f.out == kind and fits(q, f, root)]), False
    args = [argument(q, k, depth) for k in fn.args]
    if aimed:  # at a field with a record that passes
        kept = q.table.cols["args.r"]
        hits = [n for n, c in q.raw.items() if any(fn.model(c[r]) is True for r in kept)]
        name = q.pick(hits or [*q.raw])
        args = [(name, "", [q.raw[name][r] for r in kept])]
    if all(
        re.fullmatch(r"\$?\w*|\(?-?[\d.]+\)?|\".*\"", a[0]) and a[0] not in q.table.types
        for a in args
    ):
        raise Skip("no column in it")
    if fn.text.startswith("{0} is") and args[0][0] not in q.table.types and "(" not in args[0][0]:
        raise Skip("no docs give a constant that is null")
    if "t" in fn.args and "no time" in q.marks:
        raise Skip("the ts of the program holds no time")
    if q.plain and kind in "id" and any(mixed_in(q, a[0]) for a in args):
        raise Skip("the numbers of a frame are uint64 there, with rules of their own")
    if fn.text[0] == "[" and any(mixed_in(q, a[0]) for a in args):
        raise Skip("a list of signed and unsigned numbers holds doubles")
    if fn.open and kind == "i" and any(mixed_in(q, a[0]) for a in args):
        raise Skip("pid, ts and dur are uint64, and an if needs one type")
    cells = []
    for row in zip(*(a[2] for a in args)):
        v = None if None in row and not fn.open else fn.model(*row)
        if isinstance(v, float) and not math.isfinite(v):
            raise Skip("past the largest double")
        if q.plain and v is None and None not in row:
            raise Skip("a frame wraps past int64, where duql gives null")
        cells.append(Near(v, 1e-12 * abs(v)) if fn.rough and v is not None else v)
    q.seen[label(fn)] += holds(cells)
    text = fn.text.format(*(a[0] for a in args))
    return text, fn.frame.format(*(a[1] for a in args)), cells


def names_in(text: str, names: Iterable[str]) -> bool:
    return any(re.search(rf"(?<![\w]){re.escape(n)}(?!\w)", text) for n in names)


def mixed_in(q: Program, text: str) -> bool:
    return names_in(text, q.table.mixed)


def condition(q: Program) -> Drawn:
    """A test, or a comparison of another expression with one of its values."""
    focus = q.focus
    if not isinstance(focus, Fn) or focus.out == "b":
        return expression(q, "b", 2, True)
    text, _, cells = expression(q, focus.out, 1, True)
    if focus.out in "lw":
        n = q.pick([0, 1, 2])
        return f"len({text}) > {n}", "", [None if c is None else len(c) > n for c in cells]
    held = [c for c in cells if c is not None and not isinstance(c, Near)]
    if focus.rough or not held:
        rough = [None if c is None else (c.value if isinstance(c, Near) else c) for c in cells]
        if focus.out == "s" or any(v is not None and abs(v - 1.23456) < 1e-9 for v in rough):
            raise Skip("no value to hold it against")
        return f"{text} > 1.23456", "", [None if v is None else v > 1.23456 for v in rough]
    op, v = q.pick(COMPARE), q.pick(held[:9])
    return f"{text} {op} {q.literal(v)}", "", [COMPARE[op](c, v) for c in cells]


def shown_names(t: Table) -> list[str]:
    """Without the arrays of the trace: one that no stage reads as an array reads by name."""
    return [n for n in t.types if n not in ("args.l", "args.w")]


def only(t: Table, names: Iterable[str]) -> Table:
    names = [*names]
    types, cols = {n: t.types[n] for n in names}, {n: t.cols[n] for n in names}
    return Table(types, cols, mixed=t.mixed & {*names})


def held(cells: list[Any]) -> list[Any]:
    return [c for c in cells if c is not None]


def rough_quantile(q: float) -> Callable[..., Any]:
    """Within 1 percent of the value at rank ``ceil(q * n)`` from 1, as duql.rst says."""

    def fn(_: int, cells: list[Any]) -> Any:
        v = sorted(map(float, held(cells)))
        if not v:
            return None
        value = v[max(math.ceil(q * len(v)), 1) - 1]
        slack = 0.01 * abs(value) * (1 + 1e-9)
        # statistics.rst: an estimate stays between the least and the greatest value.
        low, high = max(value - slack, v[0]), min(value + slack, v[-1])
        return Near(low + (high - low) / 2, (high - low) / 2 * (1 + 1e-9))

    return fn


WILD = ("args.c.x.m", "args.c.y.m")
BASE = {
    **{"args.r": INT, "name": TEXT, "cat": TEXT, "pid": INT, "tid": INT, "ts": INT, "dur": INT},
    **{"args.a": INT, "args.b": DOUBLE, "args.s": TEXT, "args.l": INT_LIST, "args.w": TEXT_LIST},
    **dict.fromkeys(WILD, INT),
}
POOLS: dict[str, list[Any]] = {
    "args.a": [0, 1, 5, -3, 7, 2**40, 2**62, None, MISSING],
    "args.b": [0.5, -2.5, 4.0, 1e6 + 0.25, 0.125, None, MISSING],
    "args.s": [*WORDS, *NUMBERS, None, MISSING],
    "args.l": [[], [5, 1], [1, 5, 5], [3], [9, -2, 0, 4]],
    "args.w": [["b", "a b "], ["x"], [], ["yy\u00e9", "x", "Key-12"]],
    "args.c.x.m": [1, 6, 9, None, MISSING],
    "args.c.y.m": [0, 5, 8, MISSING],
}


def set_path(event: dict[str, Any], path: str, v: Any) -> None:
    *above, last = path.split(".")
    for part in above:
        event = event.setdefault(part, {})
    event[last] = v


def draw_files(q: Any, most: int = 5) -> Files:
    """Files of blocks. The first record holds a value of each field, so the trace has them."""
    at, r = q.pick([0, 1000, 1_700_000_000_123_456]), 0
    files: Files = []
    for _ in range(q.pick([1, 1, 2, 3])):
        files.append([])
        for _ in range(q.pick([1, 2, 3])):
            files[-1].append([])
            for k in range(q.pick(range(1, most + 1))):
                at += q.pick([0, 1, 2, 5, 30, 3000])
                e: dict[str, Any] = {
                    "name": q.pick(["read", "write", "open64"]),
                    "cat": q.pick(["POSIX", "STDIO"]),
                    **{"ph": "X", "pid": q.pick([1, 2]), "tid": q.pick([1, 2])},
                    "ts": max(0, at - q.pick([0, 0, 0, 4]) * (r > 0)),
                    "dur": q.pick([0, 1, 4, 40, 2500]),
                    "args": {"r": r},
                }
                for path, pool in POOLS.items():
                    v = q.pick([v for v in pool if v not in (None, MISSING, [])] if not r else pool)
                    if v != MISSING:
                        set_path(e, path, v)
                files[-1][-1].append(e)
                r += 1
    return files


def events_of(files: Files) -> list[dict[str, Any]]:
    return [e for blocks in files for block in blocks for e in block]


def get_path(event: Any, path: str) -> Any:
    for part in path.split("."):
        event = event.get(part, MISSING) if isinstance(event, dict) else MISSING
    return event


def table_of(events: list[dict[str, Any]]) -> tuple[Table, dict[str, list[Any]]]:
    raw = {n: [get_path(e, n) for e in events] for n in BASE}
    cols = {n: [None if v == MISSING else v for v in c] for n, c in raw.items()}
    return Table({**BASE}, cols, mixed=frozenset(["pid", "tid", "ts", "dur"])), raw


def compare(
    want: Table, got: Table, ordered: bool, untyped: Collection[str], no_value: bool = False
) -> str | None:
    """As ``judge``, and -0.0 is 0.0 outside keys too. trace_viewer.rst: the type of a number
    with a null is unknown. A column of ``untyped`` with no value can have any type. With
    ``no_value`` a step had rows and no value of a column."""
    sides = [
        replace(t, cols={n: [*map(positive_zero, c)] for n, c in t.cols.items()})
        for t in (want, got)
    ]
    for t in sides:
        t.types = {n: k.replace("<item: uint64>", "<item: int64>") for n, k in t.types.items()}
    for n, kind in got.types.items():
        cells = want.cols.get(n, [])  # no docs give the type of the items of only empty lists
        empty = n in untyped or [] in cells or (cells or no_value) and want.types[n] == DOUBLE
        empty = empty and all(c in (None, []) for c in cells)
        if n in want.types and (want.types[n] == "list of rows" or empty):
            sides[0].types[n] = sides[1].types[n]
    widen(*sides)
    if list(want.types) != list(got.types) and sorted(want.types) == sorted(got.types):
        return f"the order of the columns: want {list(want.types)}, got {list(got.types)}"
    problem = judge(*sides, ordered)
    if problem and ordered and not judge(*sides, False):
        return f"the order of the rows: {problem}"
    return problem


@dataclass(frozen=True)
class Route(TraceWay):
    """A way with a memory budget, one gzip member for each file or the canonical text."""

    budget: int = 0
    member: bool = False
    canonical: bool = False


def open_way(files: Files, way: Route, folder: Path) -> TraceViewer:
    Runtime(threads=way.threads)
    if way.member:
        files = [[sum(blocks, [])] for blocks in files]
    query = TraceQuery(files, "", "", "", [], (), [])
    trace = TraceViewer(open_trace(query, way, folder), index_dir=str(folder / "index"))
    return trace.memory_budget(way.budget) if way.budget else trace


def ask_way(
    files: Files, text: str, params: dict[str, Any], frame: str, way: Route, folder: Path
) -> Table:
    trace = open_way(files, way, folder)
    if way.route == "frame":
        plan = trace.lazy().sort("args.r")
        return read_result(
            eval(f"plan{frame}", {"plan": plan, "col": dftu.col, "dftu": dftu}).collect(way.batch)
        )
    trace = trace.duql(duql_canonical(text) if way.canonical else text, **params)
    return read_result(trace.collect(way.batch))


def folder_in(spill_dir: Path) -> Path:
    """A new folder in place of the last one, where the engine may still write its index."""
    for old_folder in spill_dir.glob("ask*"):
        shutil.rmtree(old_folder, ignore_errors=True)
    return Path(tempfile.mkdtemp(prefix="ask", dir=spill_dir))


def span_peak(spans: list[tuple[int, int]]) -> int:
    return max((sum(s <= at < e for s, e in spans) for at, _ in spans), default=0)


def covered(spans: list[tuple[int, int]]) -> int:
    return len({us for s, e in spans for us in range(s, e)})


class Part(NamedTuple):
    """One group of a trace aggregation: the records that start in it, the spans that overlap
    it and its length."""

    rows: list[dict[str, Any]]
    spans: list[tuple[int, int]]
    long: int | None
    frames: bool

    def count(self) -> int:
        return sum(1 if self.frames else e["args"].get("dft_cnt", 1) for e in self.rows)

    def durs(self, end: str) -> list[int]:
        """The durations, where a producer record gives its ``end``: sum, min or max."""
        total = [] if self.frames else [e["args"].get(f"dur_{end}") for e in self.rows]
        return held([*total, *(e.get("dur") for e in self.rows)])

    def mean(self) -> Any:
        """No docs say that a record with no duration, such as a counter, leaves the mean."""
        calls = [e["args"].get("dft_cnt", 1) for e in self.rows if e["args"].get("dur_sum")]
        n = sum(calls) * (not self.frames) + sum("dur" in e for e in self.rows)
        return near_ratio(sum(self.durs("sum")), n) if n else None

    def spread(self, fn: Callable[[list[int]], Any]) -> Any:
        whole = not self.frames and any("dft_cnt" in e["args"] for e in self.rows)
        return None if whole else fn(self.durs("sum"))

    def field(self, path: str) -> list[Any]:
        return [v for e in self.rows if (v := get_path(e, path)) not in (MISSING, None)]

    def busy(self) -> float:
        return float(covered(self.spans))

    def width(self) -> int:
        # No docs say if an event of no length counts in the makespan of the group.
        ends = [end for span in self.spans for end in span] or [0]
        return self.long or max(ends) - min(ends)


def near_ratio(a: float, b: float) -> Any:
    """No docs give the concurrency or the utilization of no busy time; each way gives 0."""
    return Near(a / b, 1e-12 * abs(a / b)) if b else 0.0


def double_sum(values: list[float]) -> Any:
    return Near(*total(values)) if values else None


# The spec of the viewer, the aggregate of duql, whether it runs on frames, and its model.
SPECS: dict[str, tuple[str, bool, Callable[[Part], Any]]] = {
    "count": ("count()", False, Part.count),
    "sum:dur": ("sum(dur)", False, lambda p: sum(v) if (v := p.durs("sum")) else None),
    "min:dur": ("min(dur)", False, lambda p: min(p.durs("min"), default=None)),
    "max:dur": ("max(dur)", False, lambda p: max(p.durs("max"), default=None)),
    "mean:dur": ("mean(dur)", False, Part.mean),
    "var:dur": ("var(dur)", False, lambda p: p.spread(lambda v: spread(v, False))),
    "p50:dur": (
        "quantile(dur, 0.5)",
        False,
        lambda p: p.spread(partial(rough_quantile(0.5), 0)),
    ),
    "min:ts": ("min(ts)", False, lambda p: min((e["ts"] for e in p.rows), default=None)),
    "max:te": (
        "max(ts + dur)",
        False,
        lambda p: max((e["ts"] + e.get("dur", 0) for e in p.rows), default=None),
    ),
    "count:args.b": ("count(args.b)", True, lambda p: len(p.field("args.b"))),
    "sum:args.b": ("sum(args.b)", True, lambda p: double_sum(p.field("args.b"))),
    "max:args.c.x.m": ("max(args.c.x.m)", True, lambda p: max(p.field("args.c.x.m"), default=None)),
    "uniq:args.s": ("", True, lambda p: "\x1e".join(sorted({*p.field("args.s")}))),
    "busy": ("", True, Part.busy),
    "active": ("", True, lambda p: float(span_peak(p.spans))),
    "concurrency": ("", True, lambda p: near_ratio(sum(e - s for s, e in p.spans), p.busy())),
    "utilization": ("", True, lambda p: near_ratio(p.busy(), p.width())),
}
BUSY = ("busy", "active", "concurrency", "utilization")


@dataclass(frozen=True)
class Question:
    """A trace aggregation, or some fields of the events when there is no ``specs``."""

    keep: frozenset[int]  # the ``args.r`` of the records that ``filters`` keep
    filters: tuple[str, ...]
    keys: tuple[str, ...]
    specs: tuple[str, ...] = ()
    window: tuple[int, int] | None = None
    bucket: tuple[int, Any] | None = None

    def plan(self, view: Any) -> Any:
        for text in self.filters:
            view = view.duql(text)
        view = view.time_range(*self.window) if self.window else view
        view = view.time_bucket(*self.bucket) if self.bucket else view
        return view.group_by(*self.keys).agg(*self.specs) if self.specs else view.select(*self.keys)

    def duql(self, view: Any) -> Any:
        steps = [f"where {text}" for text in self.filters]
        steps += [f"time_range {self.window[0]} .. {self.window[1]}"] if self.window else []
        steps += [f"bucket {self.bucket[0]} as time_bucket"] if self.bucket else []
        entries = ", ".join(f"g{i} = {SPECS[s][0]}" for i, s in enumerate(self.specs))
        head = f"group {', '.join(self.keys)}" if self.keys else "agg"
        steps += [f"{head} {{ {entries} }}" if entries else f"select {', '.join(self.keys)}"]
        return view.duql(" | ".join(steps))

    def key(self, event: dict[str, Any], text: bool) -> list[Any]:
        """No docs say that the keys of a viewer are texts. That it folds a cat to lower case is
        in tutorials/analyze-in-cpp.rst."""
        cells = [None if (v := get_path(event, k)) == MISSING else v for k in self.keys]
        if not text or not self.specs:
            return cells
        folds = [str.lower if k == "cat" else str for k in self.keys]
        return [None if v is None else fold(str(v)) for v, fold in zip(cells, folds)]

    def grid(self, events: list[dict[str, Any]]) -> tuple[int, int]:
        width, origin = self.bucket or (2**62, 0)
        first = min((e["ts"] for e in events), default=0)
        return width, first if origin == "min" else origin or 0

    def answer(
        self, events: list[dict[str, Any]], text: bool = True, family: bool = False
    ) -> list[list[Any]]:
        """The rows, each with its bucket, its keys and its values. trace_viewer.rst: a ``family``
        of the index records with no record has no row."""
        start, end = self.window or (0, 2**62)
        mine = [e for e in events if e["args"]["r"] in self.keep]
        if not self.specs:
            return [self.key(e, text) for e in mine if start <= e["ts"] < end]
        width, origin = self.grid(events)
        parts: dict[tuple[Any, ...], tuple[list[Any], list[Any]]] = {}
        if not self.keys and not self.bucket and not family:
            parts[(origin,)] = [], []  # one row, also with no record
        for e in mine:
            low, high = max(start, e["ts"]), min(end, e["ts"] + e.get("dur", 0))
            for at in range((low - origin) // width, (max(low, high - 1) - origin) // width + 1):
                first = at * width + origin
                begins = start <= e["ts"] < end and first <= e["ts"] < first + width
                span = (max(low, first), min(high, first + width))
                if begins or span[0] < span[1] and {*BUSY} & {*self.specs}:
                    part = parts.setdefault((first, *self.key(e, text)), ([], []))
                    part[0].extend([e] * begins)
                    part[1].extend([span] * (span[0] < span[1]))
        out = []
        for (first, *names), (rows, spans) in parts.items():
            close = min(end, first + width) - max(start, first)
            part = Part(rows, spans, close if self.window or self.bucket else None, self.frames())
            head = [str(first) if text else first] if self.bucket else []
            out.append([*head, *names, *(SPECS[s][2](part) for s in self.specs)])
        return out

    def frames(self) -> bool:
        """Whether each record is one row, see "Producer aggregates" of aggregation-rules.rst."""
        made = any(SPECS[s][1] for s in self.specs) or (self.bucket or (0, None))[1] is not None
        return made or any(k.startswith("args.") for k in self.keys)

    def read(self, table: Table) -> list[list[Any]]:
        head = ["time_bucket"] if self.bucket and self.specs else []
        made = [
            "count" if s.startswith("count") else s.replace("uniq:", "set_").replace(":", "_")
            for s in self.specs
        ]
        if "g0" in table.types:
            made = [f"g{i}" for i in range(len(self.specs))]
        names = [*head, *self.keys, *made]
        return [list(row) for row in zip(*(table.cols[n] for n in names))] if table.rows else []

    def reached(self, events: list[dict[str, Any]]) -> list[str]:
        """The specs with a value."""
        cells = zip(*(row[len(row) - len(self.specs) :] for row in self.answer(events)))
        return [s for s, column in zip(self.specs, cells) if holds(column)]

    def problem(
        self, events: list[dict[str, Any]], tables: list[Table], how: str = "collect"
    ) -> str | None:
        """The first difference of the answer in ``tables``, asked in the way ``how``."""
        duql = how == "duql"
        keys = len(self.keys) + (self.bucket is not None and bool(self.specs))
        want = self.answer(events, not duql, how == "index records")
        got = [row for t in tables for row in self.read(t)]
        # duql sorts the groups by key and else keeps the input order; no docs give a viewer one.
        for side in (want, got) if not duql else (want,) if self.specs else ():
            side.sort(key=lambda row: [(v is None, 0 if v is None else v) for v in row[:keys]])
        if len(want) != len(got):
            return f"rows: want {len(want)}, got {len(got)}: {want} and {got}"
        for a, b in zip(want, got):
            same = [
                *map(same_cell, a[:keys], b[:keys]),
                *(takes(s, x, y, duql) for s, x, y in zip(self.specs, a[keys:], b[keys:])),
            ]
            if not all(same):
                return f"row: want {a}, got {b}"
        return None


def takes(spec: str, want: Any, got: Any, duql: bool) -> bool:
    """Whether ``got`` is right. No docs say what a viewer gives for no value: it sums to 0 and
    a percentile is NaN, where duql.rst asks for null."""
    if want is None and not duql and spec[:3] in ("sum", "p50"):
        zero = got == 0 and not isinstance(got, bool)
        return zero if spec[:3] == "sum" else got is None or got != got
    return same_cell(want, got)


def draw_question(q: Program, files: Files, wide: Question | None) -> Question:
    """A new question, or one that a saved answer of ``wide`` can serve."""
    if wide and wide.specs and q.flag():
        keys = tuple(k for k in wide.keys if q.flag())
        bucket = wide.bucket and (wide.bucket[0] * q.pick([1, 1, 2, 3]), wide.bucket[1])
        specs = tuple(s for i, s in enumerate(wide.specs) if not i or q.flag())
        return replace(wide, keys=keys, bucket=bucket, specs=specs)
    r = q.data.cols["args.r"]
    keep, filters = frozenset(r), ()
    if wide and q.flag():
        keep, filters = wide.keep, wide.filters
    for _ in range(q.pick([0, 1, 1])):
        q.table, q.scan, q.place = q.data, True, "where"
        text, _, cells = condition(q)
        for p, v in q.params.items():
            value = f"({v})" if isinstance(v, (int, float)) else json.dumps(v)
            text = re.sub(rf"\${p}\b", value.replace("\\", r"\\"), text)
        filters += (text,)
        keep &= {i for i, c in zip(r, cells) if c}
    first = min(e["ts"] for e in events_of(files))
    low = first + q.pick([-3, 0, 1, 5, 30])
    window = q.pick([None, None, (max(low, 0), low + q.pick([4, 40, 3000]))])
    if q.pick(range(4)) == 0:
        return Question(keep, filters, tuple(q.some(shown_names(q.data), 1, 4)), (), window)
    near_by = max(e["ts"] for e in events_of(files)) - first < 20_000
    widths = [100, 1000, 3000] if near_by else [100_000]
    # No docs say if a first time of 0 counts as an origin.
    least = all(e["ts"] for e in events_of(files))
    origin = q.pick([None, None, None, 7, "min" if least else 7])
    bucket = (q.pick(widths), origin) if q.flag() else None
    keys = q.some(["name", "cat", "pid", "tid", "args.s", "args.a", "args.c.y.m"], 0, 2)
    pool = [s for s in SPECS if s != "count:args.b"]
    if any(e["ph"] != "X" for e in events_of(files)):
        pool = [s for s in pool if s not in ("min:ts", "max:te")]
    if window or bucket or not all(e["ph"] == "X" for e in events_of(files)):
        # No docs give the other values of a group with no record that starts in it.
        pool = ["count", *BUSY] if q.pick(range(4)) == 0 else [s for s in pool if s not in BUSY]
    specs = ["count:args.b"] if q.pick(range(8)) == 0 else q.some(pool, 1, 4)
    return Question(keep, filters, tuple(keys), tuple(specs), window, bucket)


class Search(NamedTuple):
    """What a file asks: a function of drawn data and a focus, the focus of each round, the
    examples of a round in a quick and a full run, the focus that draws each counter that must
    be seen, and the greatest share that a counter may have of another one."""

    ask: Callable[..., None]
    rounds: list[Any]
    examples: tuple[int, int]
    wanted: dict[str, Any]
    most: dict[str, tuple[float, str]]


PARTS = 4


def search_part(module: str, part: int, folder: Path) -> Counter[str]:
    from . import test_random_queries as old

    how = importlib.import_module(module).SEARCH
    seen: Counter[str] = Counter()
    folder.mkdir()

    def test(data: Any, focus: Any) -> None:
        assume(data.draw(st.integers(0, 99)))  # Hypothesis starts each round with all zeros
        how.ask(data, focus, seen, folder)

    old.search(test, how.rounds[part::PARTS], how.examples[0 if old.QUICK else 1])
    if not (old.QUICK or old.SECONDS or old.SEED):  # draw what is not seen yet until it is
        for what, focus in [*how.wanted.items()][part::PARTS]:
            old.search(test, takewhile(lambda _, what=what: not seen[what], repeat(focus, 300)), 1)
    return seen


def run_search(module: str, folder: Path) -> Counter[str]:
    """The search of a test file in processes of its own, fewer when other tests run too."""
    how = importlib.import_module(module).SEARCH
    count = max(1, PARTS // int(os.environ.get("PYTEST_XDIST_WORKER_COUNT", 1)))
    with ProcessPoolExecutor(count, get_context("spawn")) as pool:
        parts = [pool.submit(search_part, module, k, folder / str(k)) for k in range(PARTS)]
        seen = sum((p.result() for p in parts), Counter())
    seen["lost"] = seen["past the budget"] + seen["left out"]
    seen["asked"] = seen["lost"] + seen["judged"]
    assert seen["judged"] > 0, "no answer was judged"
    for what, (share, of) in how.most.items():
        assert seen[what] <= share * seen[of], f"{seen[what]} {what} of {seen[of]} {of}"
    return seen


def refuses_a_lost_row(ask: Any, focus: Any, folder: Path, monkeypatch: Any) -> None:
    """An answer without its last row fails the search, so the others can fail."""
    from . import test_random_queries as old

    real = read_result

    def cut_short(result: Any) -> Table:
        table = real(result)
        return table.kept([*range(table.rows - 1)])

    for names in (ask.__globals__, globals()):
        monkeypatch.setitem(names, "read_result", cut_short)
    monkeypatch.setattr(old, "settings", partial(old.settings, phases=[Phase.generate]))
    with pytest.raises(AssertionError) as lost:
        old.search(lambda data, name: ask(data, name, Counter(), folder), [focus], 20)
    counts = re.match(r"(?:step 0, \w+: )?rows: want (\d+), got (\d+)", str(lost.value))
    assert counts and int(counts[1]) == int(counts[2]) + 1, str(lost.value)
