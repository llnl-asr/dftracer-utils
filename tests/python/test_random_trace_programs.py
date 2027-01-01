# SPDX-License-Identifier: MIT
"""Random duql programs of several stages over random traces: each way gives the answer of a
model in plain Python. docs/source/reference/duql.rst is the rule."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Callable, Iterable
from copy import copy
from dataclasses import replace
from functools import partial
from pathlib import Path
from typing import Any, NamedTuple

import pytest

pytest.importorskip("dftracer.utils.dftracer_utils_ext")
pytest.importorskip("pyarrow")
pytest.importorskip("hypothesis")

from . import test_random_queries as old  # noqa: E402
from .random_queries_common import (  # noqa: E402
    AGGS,
    Near,
    Skip,
    Table,
    TraceQuery,
    arrange,
    best,
    groups_of,
    key_of,
    near,
    ntile,
    quantile,
    same_cell,
    sorted_rows,
    spread,
    states_of,
)
from .random_trace_common import (  # noqa: E402
    BOOL,
    DOUBLE,
    FNS,
    INT,
    INT_LIST,
    KINDS,
    TEXT,
    TEXT_LIST,
    WILD,
    Fn,
    Program,
    Route,
    Search,
    argument,
    ask_way,
    compare,
    condition,
    double_sum,
    draw_files,
    events_of,
    every,
    exact,
    expression,
    fit,
    folder_in,
    held,
    holds,
    item,
    label,
    mixed_in,
    names_in,
    near_ratio,
    only,
    refuses_a_lost_row,
    rough_quantile,
    run_search,
    shown_names,
    some,
    table_of,
)

spill_dir = old.spill_dir


def form_of(q: Program) -> str:
    """A form of the stage that is drawn."""
    focus, forms = q.focus, FORMS[q.place][1]
    if isinstance(focus, Form) and focus.stage == q.place:
        q.focus = None
        return focus.name
    return q.pick(forms[:2] if q.plain else forms)


def shared(q: Program, text: str) -> str:
    """The same expression, sometimes through a macro of one of its columns."""
    # A name of one letter can stand in a pattern too.
    names = [
        n
        for n in q.table.types
        if len(n) > 1 and re.search(rf"(?<![\w.$]){re.escape(n)}(?![\w.])", text)
    ]
    if q.plain or not names or q.pick(range(6)) or re.split(r"\W", text)[0] in STAGES:
        return text
    name, macro = q.pick(names), q.new("m")
    body = re.sub(rf"(?<![\w.$]){re.escape(name)}(?![\w.])", "given", text)
    q.decls.append(f"def {macro}(given) = {body}")
    q.seen["macro"] += 1
    return f"{macro}({name})"


STAGES: dict[str, Callable[[Program], tuple[str, str, Table]]] = {}


class Form(NamedTuple):
    """A focus on one form of a stage."""

    stage: str
    name: str


class Framed(NamedTuple):
    """A focus on an aggregate over a frame."""

    fold: Fold


# The forms of a stage, each with a counter: the name of the counter and its ends.
FORMS = {
    "cut": ("take", ["take", "skip", "range", "by"]),
    "bucket": (
        "bucket",
        ["plain", "at", "every", "fill", "fill forward", "fill linear", "fill from"],
    ),
    "time_range": ("time range", ["", "overlap", "low", "high"]),
    "lookup": ("lookup", ["left", "inner", "into", "anti"]),
    "lookup_time": (
        "lookup",
        ["backward", "forward", "nearest", "below zero", "overlap", "overlap into"],
    ),
    "subquery": (
        "subquery",
        ["in", "not in", "arrow", "arrow test", "count", "max", "below", "band", "whole"],
    ),
    "wildcard": ("wildcard", ["select", "drop", "unpivot", "any", "all"]),
}


def stage(fn: Any) -> Any:
    STAGES[fn.__name__] = fn
    return fn


@stage
def where(q: Program) -> tuple[str, str, Table]:
    text, frame, cells = condition(q)
    kept = q.table.kept([i for i, c in enumerate(cells) if c is True])
    return f"where {shared(q, text)}", f".filter({frame})", kept


def named_value(q: Program, kinds: str = "iiddssblw") -> tuple[str, str, str, Table]:
    kind = q.focus.out if isinstance(q.focus, Fn) and q.focus.out in kinds else q.pick(kinds)
    text, frame, cells = expression(q, kind, 2, True)
    name = q.new("c")
    q.reads[name] = text
    after = q.table.plus(name, KINDS[kind], cells, mixed=kind in "il" and mixed_in(q, text))
    return name, shared(q, text), frame, after


@stage
def derive(q: Program) -> tuple[str, str, Table]:
    items, frames = [], ""
    for _ in range(q.pick([1, 2])):
        name, text, frame, q.table = named_value(q)
        items.append(f"{name} = {text}")
        frames += f".with_column({name!r}, {frame})"
    return f"derive {', '.join(items)}", frames, q.table


@stage
def select(q: Program) -> tuple[str, str, Table]:
    names = q.some(shown_names(q.table), 1, 6)
    items, table = [*names], q.table
    if not q.plain and q.flag():
        name, text, _, table = named_value(q)
        names, items = [*names, name], [*items, q.pick([f"{name} = {text}", f"{text} as {name}"])]
    q.shown = True
    return f"select {', '.join(items)}", f".select(*{names!r})", only(table, names)


@stage
def drop(q: Program) -> tuple[str, str, Table]:
    gone = q.some([*q.table.types][1:], 1, 2)
    left = [n for n in q.table.types if n not in gone]
    return f"drop {', '.join(gone)}", f".drop(*{gone!r})", only(q.table, left)


def renamed(t: Table, now: dict[str, str]) -> Table:
    types, cols = ({now[n]: v for n, v in m.items()} for m in (t.types, t.cols))
    return Table(types, cols, mixed=frozenset(now[n] for n in t.mixed))


@stage
def rename(q: Program) -> tuple[str, str, Table]:
    was, now = q.pick([n for n in shown_names(q.table) if n not in ("ts", "dur")]), q.new("n")
    names = {n: now if n == was else n for n in q.table.types}
    q.reads[now] = was
    if f"fresh {was}" in q.marks:
        q.marks.add(f"fresh {now}")
    return f"rename {now} = {was}", f".rename({{{was!r}: {now!r}}})", renamed(q.table, names)


KEYS = (INT, DOUBLE, TEXT, BOOL)


def keys_of(q: Program, least: int, most: int) -> tuple[list[str], list[str]]:
    """Keys as text and as the names of their columns, which join the table of ``q``."""
    names = q.some(q.table.named(*KEYS), least, most)
    items = [*names]
    if not q.plain and q.pick(range(3)) == 0:
        name, text, _, q.table = named_value(q, "iisb")
        if q.table.loose(name):
            raise Skip("a rough key")
        names.append(name)
        items.append(q.pick([f"{name} = {text}", f"{text} as {name}"]))
    return items, names


@stage
def distinct(q: Program) -> tuple[str, str, Table]:
    every_name = [*q.table.types]
    if q.shown and q.table.named(*KEYS) == every_name and q.flag():
        rows = sorted(g[0] for g in groups_of(q.table, every_name))
        return "distinct", f".unique({every_name!r})", q.table.kept(rows)
    items, names = keys_of(q, 1, 2)
    rows = [g[0] for g in groups_of(q.table, names)]
    q.shown = True
    frame = f".unique({names!r}).select(*{names!r})"
    return f"distinct {', '.join(items)}", frame, only(q.table.kept(rows), names)


def upward(t: Table, keys: list[str]) -> list[int]:
    return sorted_rows(t, keys, [False] * len(keys), [True] * len(keys))


def order_by(q: Program, least: int = 1) -> tuple[str, str, list[int]]:
    keys = q.some(q.table.named(*KEYS), least, 3)
    desc, first = [q.flag() for _ in keys], [q.pick(range(3)) == 0 for _ in keys]
    text = ", ".join(
        f"{'-' * d}{k}{' nulls first' * f or q.pick(['', '', ' nulls last'])}"
        for k, d, f in zip(keys, desc, first)
    )
    last = [not f for f in first]
    rows = sorted_rows(q.table, keys, desc, last)
    return text, f".sort_by_multi({keys!r}, {desc!r}, {last!r})", rows


@stage
def sort(q: Program) -> tuple[str, str, Table]:
    text, frame, rows = order_by(q)
    return f"sort {text}", frame, q.table.kept(rows)


@stage
def cut(q: Program) -> tuple[str, str, Table]:
    n, rows = q.pick([0, 1, 3, 10]), [*range(q.table.rows)]
    form = form_of(q)
    q.seen[f"take {form}"] += 1
    if form == "take":
        return f"take {q.literal(n)}", f".head({n})", q.table.kept(rows[:n])
    if form == "skip":
        return f"skip {q.literal(n)}", f".slice({n}, 1000000)", q.table.kept(rows[n:])
    if form == "range":
        a, b = sorted((n + 1, q.pick([1, 2, 7])))
        return f"take {a}..{b}", "", q.table.kept(rows[a - 1 : b])
    items, names = keys_of(q, 1, 1)
    if len(names) > 1:
        raise Skip("no docs say whether a made key stays")
    text = ""
    if q.flag():
        text, _, rows = order_by(q)
        text = f" sort {text}"
    kept = sorted(
        i for g in groups_of(q.table, names, rows) for i in [rows.index(x) for x in g[:n]]
    )
    return f"take {n} by {', '.join(items)}{text}", "", q.table.kept([rows[i] for i in kept])


class Fold(NamedTuple):
    """An aggregate: ``model`` gets the number of rows and the cells of each argument."""

    out: str
    args: str
    text: str
    model: Callable[..., Any]
    frame: str = ""
    ordered: bool = False


def by_name(name: str, kind: str) -> Callable[..., Any]:
    """As the frame does, but null when there is no value."""

    def value(_: int, cells: list[Any]) -> Any:
        got = AGGS[name].value(KINDS[kind], cells, Table({}, {}), [])[1] if held(cells) else None
        if name == "mean" and isinstance(got, float):  # it rounds once for each large integer
            return near(got, 2**-52 * len(cells) * abs(got))
        return got

    return value


def arg_best(most: bool) -> Callable[..., Any]:
    def fn(_: int, cells: list[Any], by: list[Any]) -> Any:
        rows = arrange(by, [i for i, v in enumerate(by) if v is not None], most, True)
        return cells[rows[0]] if rows else None

    return fn


def _divide(a: Any, b: Any) -> Any:
    return None if a is None or not b else exact(a) / b


def minus(a: Any, b: Any) -> Any:
    return None if None in (a, b) else fit(a - b)


FOLDS = [
    Fold("i", "", "count()", lambda n: n, "col({r!r}).len()"),
    Fold("i", "i", "count({0})", lambda n, c: len(held(c)), "{0}.count()"),
    Fold("i", "s", "count({0})", lambda n, c: len(held(c)), "{0}.count()"),
    Fold("i", "b", "count_if({0})", lambda n, c: c.count(True)),
    Fold("i", "i", "count_distinct({0})", lambda n, c: len({*held(c)})),
    Fold("i", "s", "count_distinct({0})", lambda n, c: len({*held(c)})),
    *(
        Fold(out or k, k, f"{op}({{0}})", by_name(op, k), f"{{0}}.{op}()")
        for ops, out in ((("sum", "min", "max"), ""), (("mean", "var", "std"), "d"))
        for op in ops
        for k in "id"
    ),
    *(
        Fold(k, k, f"{op}({{0}})", lambda n, c, at=at: item(held(c), at), "", True)
        for op, at in (("first", 0), ("last", -1))
        for k in "ids"
    ),
    Fold("l", "i", "collect({0})", lambda n, c: held(c) if n else None, "", True),
    Fold("w", "s", "collect({0})", lambda n, c: held(c) if n else None, "", True),
    Fold("s", "si", "arg_max({0}, {1})", arg_best(True), "", True),
    Fold("i", "is", "arg_min({0}, {1})", arg_best(False), "", True),
    Fold("d", "d", "quantile({0}, 0.5)", rough_quantile(0.5)),
    Fold("d", "i", "quantile({0}, 0.9)", rough_quantile(0.9)),
    Fold("d", "i", "sum({0}) / count()", lambda n, c: _divide(by_name("sum", "i")(n, c), n)),
    Fold("i", "i", "coalesce(max({0}), 0)", lambda n, c: max(held(c), default=0)),
    Fold(
        "i",
        "ii",
        "max({0}) - min({1})",
        lambda n, a, b: minus(best(held(a), True), best(held(b), False)),
    ),
]


def folds_of(
    q: Program, groups: list[list[int]], out: Table, few: bool = False
) -> tuple[str, str, Table]:
    """The entries of a block over ``groups`` and ``out`` with a column for each."""
    items, frames, q.place, q.counts = [], [], "block", set()
    for _ in range(q.pick([1, 2, 3])):
        options = [f for f in FOLDS if (f.frame or not q.plain) and (not few or f.text in FILLED)]
        fold = q.focus if q.focus in options else q.pick(options)
        q.focus = None if fold is q.focus else q.focus
        args = [argument(q, k, 0 if q.plain else 1) for k in fold.args]
        cells = [fold.model(len(g), *([a[2][i] for i in g] for a in args)) for g in groups]
        if q.plain and "sum" in fold.text and None in cells:
            raise Skip("a sum of nothing is 0 in a frame and null in duql")
        text = fold.text.format(*(shared(q, a[0]) for a in args))
        name = q.new("g")
        while name in out.types:
            name += "_"
        if not q.plain and q.pick(range(4)) == 0:
            # The text as duql writes it back: a case with no last branch ends in null.
            name = re.sub(r"(case {[^}]*)}", r"\1null", text)
            name = re.sub("(?<=_)[^A-Za-z0-9_]+|[^A-Za-z0-9_]+(?=_)", "", name)
            name = re.sub("[^A-Za-z0-9_]+", "_", name).strip("_")
            if name in out.types or name[0].isdigit() or re.search(r'[$"]', text):
                continue
            items.append(text)
            q.seen["an entry with no name"] += 1
        else:
            items.append(f"{name} = {text}")
        q.seen[label(fold)] += holds(cells)
        shown = fold.frame.format(*(a[1] for a in args), r=next(iter(q.table.types)))
        frames.append(f"{shown}.alias({name!r})")
        mixed = fold.out in "il" and any(mixed_in(q, a[0]) for a in args)
        q.reads[name] = " ".join(a[0] for a in args)
        q.counts |= {name} if "count" in fold.text else set()
        out = out.plus(name, KINDS[fold.out], cells, mixed=mixed)
        q.placed |= q.joined and fold.ordered
    if not items:
        raise Skip("no aggregate fits")
    return ", ".join(items), ", ".join(frames), out


@stage
def group(q: Program) -> tuple[str, str, Table]:
    before = q.table
    items, names = keys_of(q, 1, 2)
    groups = groups_of(q.table, names)
    out = only(q.table.kept([g[0] for g in groups]), names)
    q.table = before  # no docs say that an aggregate can read a made key
    entries, frames, out = folds_of(q, groups, out)
    rows = upward(out, names)
    q.shown = True
    frame = f".group_by({names!r}, dropna=False).agg({frames}).sort_by_multi({names!r})"
    return f"group {', '.join(items)} {{ {entries} }}", frame, out.kept(rows)


@stage
def agg(q: Program) -> tuple[str, str, Table]:
    if not q.plain and q.pick(range(4)) == 0:
        d, key = q.pick(q.table.named(DOUBLE)), q.pick(q.table.named(*KEYS))
        q.shown = True
        q.seen["sketch"] += holds(q.table.cols[d])
        text = f"group {key} {{ sk = sketch({d}) }} | agg {{ q = quantile(merge(sk), 0.5) }}"
        value = rough_quantile(0.5)(0, q.table.cols[d])
        return text, "", Table({"q": DOUBLE}, {"q": [value]})
    entries, frames, out = folds_of(q, [[*range(q.table.rows)]], Table({}, {}))
    q.shown = True
    return f"{q.pick(['agg', 'group'])} {{ {entries} }}", f".group_by([]).agg({frames})", out


FILLED = {"count()": 0, "sum({0})": None, "min({0})": None, "max({0})": None, "mean({0})": None}
MOST_BUCKETS = 300


@stage
def bucket(q: Program) -> tuple[str, str, Table]:
    """A bucket and the group or agg after it, with overlapping windows or filled ones."""
    t, (time,) = q.table, q.timed("ts")
    form = form_of(q)
    wide, step = q.pick([(3, 2), (50, 20), (5000, 3000), (1000, 1000), (20, 50)])
    text, at = f"bucket {q.pick([wide, '1ms']) if wide == 1000 else q.literal(wide)}", 0
    if form == "every":
        text += f" every {q.literal(step)}"
    else:
        step = wide
    if form == "at" or form == "every" and q.flag():
        at = q.pick([1, 7])
        text += f" at {at}"
    keys = q.some([n for n in t.named(INT, TEXT) if n != time], 0, 2)
    starts, rows = [], []
    for i, v in enumerate(t.cols[time]):
        mine = range((v - at - wide) // step + 1, (v - at) // step + 1)
        starts += [at + k * step for k in mine]
        rows += [i] * len(mine)
    name = "bucket"
    if q.flag():
        name = q.new("w")
        text += "" if form.startswith("fill") else f" as {name}"
    whole = Table({name: INT, **t.types}, {name: starts, **t.take(rows)}, mixed=t.mixed)
    groups = groups_of(whole, [name, *keys])
    out = only(whole.kept([g[0] for g in groups]), [name, *keys])
    q.table = only(whole, t.types)  # no docs say that an aggregate can read the bucket
    entries, _, out = folds_of(q, groups, out, form.startswith("fill"))
    if form.startswith("fill"):
        low, high = min(starts, default=0), max(starts, default=0)
        text += f" {form}".replace(" from", "")
        if form == "fill from":
            low = low + q.pick([-2, 0, 1]) * step
            high = max(low, high + q.pick([-1, 0, 2]) * step)
            text += f" from {low} to {high + 1}" if low >= 0 else " from 0 to 9"
            low, high = (low, high) if low >= 0 else (0, 9 // step * step)
        text += f" as {name}" * (name != "bucket")
        if (max([high, *starts]) - min([low, *starts])) / step > MOST_BUCKETS:
            raise Skip("too many buckets")
        out = filled(q, out, name, keys, range(low, high + 1, step), form.split()[-1])
    rows = upward(out, [name, *keys])
    q.shown = True
    q.seen[f"bucket {form}"] += 1
    after = f"group {', '.join(keys)}" if keys else "agg"
    return f"{text} | {after} {{ {entries} }}", "", out.kept(rows)


def filled(q: Program, out: Table, name: str, keys: list[str], grid: range, mode: str) -> Table:
    values = [n for n in out.types if n not in (name, *keys)]
    cols: dict[str, list[Any]] = {n: [] for n in out.types}
    for g in groups_of(out, keys) if keys else [[*range(out.rows)]] * bool(out.rows):
        at = {out.cols[name][i]: i for i in g}
        for b in sorted({*grid, *at}):
            for n, cells in out.cols.items():
                if b in at or n in keys:
                    cell = cells[at.get(b, g[0])]
                elif n == name or n in q.counts:
                    cell = b if n == name else 0
                else:
                    has = [(x, cells[at[x]]) for x in sorted(at) if cells[at[x]] is not None]
                    low, high = [h for h in has if h[0] < b], [h for h in has if h[0] > b]
                    cell = between(b, item(low, -1), item(high, 0), mode)
                cols[n].append(cell)
    # The values of a line are doubles, see guides/data/time-windows.rst.
    lines = {n for n in values if out.types[n] == INT and n not in q.counts and mode == "linear"}
    for n in lines:
        cols[n] = [exact(v) if isinstance(v, int) else v for v in cols[n]]
    types = {n: DOUBLE if n in lines else k for n, k in out.types.items()}
    return Table(types, cols, mixed=out.mixed - lines)


def between(b: int, low: Any, high: Any, mode: str) -> Any:
    if mode != "linear" or not low or not high:
        return low[1] if low and mode == "forward" else None
    (x, v), (y, w) = low, high
    v, w = (c.value if isinstance(c, Near) else c for c in (v, w))
    return Near(v + (w - v) * (b - x) / (y - x), 2**-50 * (abs(v) + abs(w)))


@stage
def time_range(q: Program) -> tuple[str, str, Table]:
    times = q.table.cols[q.timed("ts")[0]]
    low, high = sorted(q.pick([*times[:9], 0]) + q.pick([-1, 0, 5]) for _ in "ab")
    low = max(low, 0)
    high = max(low, high)
    ends = [q.literal(low), q.pick([q.literal(high), f"{low} + {high - low}"])]
    lap, form = [0] * q.table.rows, form_of(q)
    if form == "overlap":
        lap = q.table.cols[q.timed("dur")[0]]
        kept = [i for i, v in enumerate(times) if v < high and v + lap[i] > low]
    else:
        above, below = -(2**63) if form == "high" else low, 2**63 if form == "low" else high
        kept = [i for i, v in enumerate(times) if above <= v < below]
    text = f"{'' if form == 'high' else ends[0]} .. {'' if form == 'low' else ends[1]}"
    q.seen[f"time range {form}"] += 1
    return f"time_range {text}{' overlap' * (form == 'overlap')}", "", q.table.kept(kept)


class Pane(NamedTuple):
    """A window function: ``model`` gets the peers of the partition, a row of it and the cells
    of each argument over the partition."""

    out: str
    args: str
    text: str
    model: Callable[..., Any]


def shifted(by: int, default: Any = None) -> Callable[..., Any]:
    return lambda p, i, c: c[i + by] if 0 <= i + by < len(c) else default


def running(fold: Callable[[list[Any]], Any]) -> Callable[..., Any]:
    return lambda p, i, c: fold(held(c[: i + 1])) if held(c[: i + 1]) else None


PANES = [
    Pane("i", "", "row_number()", lambda p, i: i + 1),
    Pane("i", "", "running_count()", lambda p, i: i + 1),
    Pane("i", "", "rank()", lambda p, i: p.index(p[i]) + 1),
    Pane("i", "", "dense_rank()", lambda p, i: len(set(p[: i + 1]))),
    Pane("i", "", "ntile(3)", lambda p, i: ntile(len(p), 3, i)),
    Pane(
        "d", "", "percent_rank()", lambda p, i: p.index(p[i]) / (len(p) - 1) if len(p) > 1 else 0.0
    ),
    Pane("d", "", "cume_dist()", lambda p, i: (len(p) - p[::-1].index(p[i])) / len(p)),
    *(Pane(k, k, "lag({0})", shifted(-1)) for k in "ids"),
    Pane("i", "i", "lead({0}, 2)", shifted(2)),
    Pane("i", "i", "lag({0}, 2, -1)", shifted(-2, -1)),
    Pane("s", "s", 'lead({0}, 1, "end")', shifted(1, "end")),
    Pane("i", "i", "({0} - lag({0}))", lambda p, i, c: minus(c[i], c[i - 1]) if i else None),
    Pane("i", "i", "running_sum({0})", running(sum)),
    Pane("d", "d", "running_sum({0})", running(lambda v: AGGS["sum"].value(DOUBLE, v)[1])),
    Pane("i", "i", "running_min({0})", running(min)),
    Pane("d", "d", "running_max({0})", running(max)),
    Pane("d", "i", "running_mean({0})", running(partial(by_name("mean", "i"), 0))),
    Pane("s", "s", "nth({0}, 2)", lambda p, i, c: item(c, 1)),
    Pane("i", "i", "fill_forward({0})", lambda p, i, c: item(held(c[: i + 1]), -1)),
]
# These take a frame, and give what the group aggregate gives over it, but a quantile is exact.
FRAMED = [
    *(f for f in FOLDS if f.text.count("(") == 1 and not re.match("(first|last|quant)", f.text)),
    Fold("d", "i", "quantile({0}, 0.9)", lambda n, c: quantile(held(c), 0.9, "linear")),
]


@stage
def window(q: Program) -> tuple[str, str, Table]:
    t = q.table
    part = q.some(t.named(*KEYS), 0, 2)
    ranged = q.pick(range(3)) == 0
    if ranged:
        order = [q.pick([n for n in t.named(INT) if n not in part])]
        text, rows = order[0], upward(t, order)
    else:
        text, _, rows = order_by(q)
        order = [re.sub("^-", "", k.split(" nulls ")[0]) for k in text.split(", ")]
    items, out, q.place = [], t, "block"
    for _ in range(q.pick([1, 2])):
        name = q.new("w")
        name = f"{name}{'_' * len(items)}"
        framed = ranged or q.pick(range(2)) == 0
        fn: Any = q.pick(FRAMED if framed else [*PANES, *FRAMED[:-1]])
        if isinstance(q.focus, Pane) and not framed or isinstance(q.focus, Framed) and framed:
            fn, q.focus = q.focus if isinstance(q.focus, Pane) else q.focus.fold, None
        args = [argument(q, k, 1) for k in fn.args]
        over, frame = "", None
        if fn in FRAMED and framed:
            wide = q.pick([1, 3, 20])
            over, frame = f" over {wide}" if ranged else f" over {wide} rows", wide
        if fn.text.endswith("-1)") and mixed_in(q, args[0][0]):
            raise Skip("pid, ts and dur are uint64, which holds no -1")
        cells: list[Any] = [None] * t.rows
        for g in groups_of(t, part, rows) if part else [rows]:
            peers = [tuple(key_of(t.cols[k][i]) for k in order) for i in g]
            mine = [[a[2][i] for i in g] for a in args]
            keys = [t.cols[order[0]][i] for i in g]
            if ranged and None in keys:
                raise Skip("no docs give the frame of a null key")
            for at, i in enumerate(g):
                if isinstance(fn, Pane):
                    cells[i] = fn.model(peers, at, *mine)
                    continue
                low, high = 0, len(g)
                if ranged and frame:
                    low = next(j for j, k in enumerate(keys) if k >= keys[at] - frame)
                    high = max(j for j, k in enumerate(keys) if k == keys[at]) + 1
                elif frame:
                    low, high = max(0, at - frame + 1), at + 1
                cells[i] = fn.model(high - low, *(c[low:high] for c in mine))
        if fn.out == "i":
            cells = [None if c is None else fit(c) for c in cells]
        q.seen[f"{label(fn)}{' over' * bool(over)}"] += holds(cells)
        items.append(f"{name} = {fn.text.format(*(a[0] for a in args))}{over}")
        q.reads[name] = " ".join(a[0] for a in args)
        mixed = fn.out in "il" and any(mixed_in(q, a[0]) for a in args)
        out = out.plus(name, KINDS[fn.out], cells, mixed=mixed)
    q.seen["range frame"] += ranged
    head = f"window {', '.join(part)}".rstrip()
    return f"{head} sort {text} {{ {', '.join(items)} }}", "", out


@stage
def session(q: Program) -> tuple[str, str, Table]:
    t = q.table
    keys = q.some([n for n in t.named(INT, TEXT) if n != "ts"], 0, 2)
    time, dur = q.timed("ts", "dur", null=True)
    gap, most = q.pick([(0, 0), (3, 0), (10, 60), (1000, 5000)])
    cells: list[Any] = [None] * t.rows
    rows = upward(t, [time])
    for g in groups_of(t, keys, rows) if keys else [rows]:
        number, first, end = 0, 0, 0
        for i in g:
            at = t.cols[time][i]
            if at is None:
                continue  # it has no session and changes none
            if not number or at > end + gap or most and at > first + most:
                number, first, end = number + 1, at, at
            end = max(end, at + (t.cols[dur][i] or 0))
            cells[i] = number
    name = q.pick(["session", q.new("s")])
    if name in t.types:
        raise Skip("the name is taken")
    text = f"session {', '.join(keys)}".rstrip() + f" gap {q.pick([gap, f'{gap}us'])}"
    text += f" max {most}" * bool(most) + f" as {name}" * (name != "session")
    return text, "", t.plus(name, INT, cells)


@stage
def expand(q: Program) -> tuple[str, str, Table]:
    t = q.table
    name, e, i = q.pick(t.named(INT_LIST, TEXT_LIST)), q.new("e"), q.new("i")
    keep, indexed = q.flag(), q.flag()
    rows, cells, at = [], [], []
    for r, items in enumerate(t.cols[name]):
        # A missing array gives one row, and an empty one gives it only with keep_empty.
        single = items is None or keep and not items
        for k, v in enumerate([None] if single else items):
            rows.append(r)
            cells.append(v)
            at.append(None if single else k)
    if t.rows and not rows:
        q.marks.add("no value")  # only empty lists, whose items have no type
    out = only(t.kept(rows), [n for n in t.types if n != name])
    out = out.plus(e, INT if t.types[name] == INT_LIST else TEXT, cells)
    text, q.reads[e] = f"expand {name} as {e}", name
    if indexed:
        text, out = f"{text} with_index {i}", out.plus(i, INT, at)
    names = [x for n in t.types for x in ([e, *[i] * indexed] if n == name else [n])]
    out.mixed |= {e} if name in t.mixed else set()
    return text + " keep_empty" * keep, "", only(out, names)


@stage
def parse(q: Program) -> tuple[str, str, Table]:
    name, a, b = q.pick(q.table.named(TEXT)), q.new("a"), q.new("b")
    forms = ["(?<A>[a-zA-Z]+)(?:-(?<B>\\d+))?", "^(?<A>.)(?<B>.*)$", "(?i)(?<A>KEY|x)|(?<B>\\d)"]
    pattern = q.pick(forms).replace("A>", f"{a}>").replace("B>", f"{b}>")
    found = [
        v is not None and re.search(pattern.replace("(?<", "(?P<"), v) for v in q.table.cols[name]
    ]
    out = q.table
    for n in (a, b):
        out = out.plus(n, TEXT, [m[n] if m else None for m in found])
    return f"parse {name} ~ {json.dumps(pattern)}", "", out


def grouped(q: Program) -> bool:
    """Whether the columns are those of a group, not the fields of a scan."""
    return any(s.startswith(("group", "agg", "bucket")) for s in q.steps)


def bare_name(field: str) -> str:
    """The key of a pivot over a scan field. duql.rst, "Pivot": ``f`` and not ``args.f``."""
    return field.removeprefix("args.")


@stage
def pivot(q: Program) -> tuple[str, str, Table]:
    t, first = q.table, ""
    on = q.pick(t.named(INT, TEXT, BOOL))
    fold = q.pick([f for f in FOLDS if len(f.args) <= 1 and " " not in f.text])
    value = [q.pick([n for n in t.named(KINDS[fold.args]) if n != on])] if fold.args else []
    keys = [n for n in t.types if n not in (on, *value)]
    if not q.shown or q.flag():
        # A pivot groups by each other column of its input, so name them.
        keys = q.some([n for n in t.named(*KEYS) if n not in (on, *value)], 1, 2)
        first, t = f"select {', '.join([on, *value, *keys])} | ", only(t, [on, *value, *keys])
        q.shown = True
    if t.named(*KEYS) != [*t.types] or not keys:
        raise Skip("a key that has no order, or no key")
    seen = sorted({v for v in t.cols[on] if v is not None})[:3] + [q.pick(["z", 9, True])]
    seen = [v for v in seen if type(v) is type(next(iter(held(t.cols[on])), "")) and v != ""]
    if not seen or len({*seen}) < len(seen):
        raise Skip("no value to name a column by")
    groups = groups_of(t, keys)
    out = only(t.kept([g[0] for g in groups]), keys)
    listed, mixed = [], bool(t.mixed & {*value}) and fold.out in "il"
    for k, v in enumerate(seen):
        name = f"g.{v}"
        listed.append(json.dumps(v))
        # `g.true` is no path.
        if isinstance(v, bool) or not re.fullmatch(r"\w+", str(v), re.A) or k == 0 and q.flag():
            name = next(
                p for p in (f"p{i}" for i in range(99)) if p not in {**t.types, **out.types}
            )
            listed[-1] += f" as {name}"
        cells = []
        for rows in ([i for i in g if t.cols[on][i] == v] for g in groups):
            mine = [[t.cols[n][i] for i in rows] for n in value]
            cells.append(fold.model(len(rows), *mine) if rows else None)
        if name in keys:
            raise Skip("the name is taken")
        q.reads[name] = " ".join(value)
        out = out.plus(name, KINDS[fold.out], cells, mixed=mixed)
    rows = upward(out, keys)
    out = out if grouped(q) else renamed(out, {n: bare_name(n) for n in out.types})
    text = f"{first}pivot {on} in [{', '.join(listed)}] {{ g = {fold.text.format(*value)} }}"
    q.placed |= q.joined and fold.ordered
    return text, "", out.kept(rows)


def melted(t: Table, names: Iterable[str], key: str, value: str, kind: str) -> Table:
    cells = [t.cols[n][i] for i in range(t.rows) for n in names]
    if kind == DOUBLE:
        cells = [exact(c) if isinstance(c, int) else c for c in cells]
    out = t.kept([i for i in range(t.rows) for _ in names]).plus(key, TEXT, [*names] * t.rows)
    out = out.plus(value, kind, cells, mixed=bool({*names} & t.mixed))
    return only(out, [n for n in out.types if n not in names])


@stage
def unpivot(q: Program) -> tuple[str, str, Table]:
    t, (key, value) = q.table, (q.new("k"), q.new("v"))
    kinds = q.pick([(INT,), (DOUBLE,), (TEXT,), (INT, DOUBLE)])
    names = q.some([n for n in t.named(*kinds) if n not in ("ts", "dur")], 1, 3)
    kind = DOUBLE if DOUBLE in {t.types[n] for n in names} else t.types[names[0]]
    q.reads[value] = " ".join(names)
    after = melted(t, names, key, value, kind)
    # With no index, a filter that drops the doubles leaves the type to the integers beside them.
    if kind == DOUBLE and value not in after.mixed:
        if not any(held(t.cols[n]) for n in names if t.types[n] == DOUBLE):
            after = replace(after, mixed=after.mixed | {value})
            q.marks.add(f"fresh {value}")
    return f"unpivot {', '.join(names)} as {key}, {value}", "", after


def side(q: Program, items: dict[str, str], unique: bool = False) -> tuple[str, Table]:
    """Some rows of the trace as a pipeline: ``items`` gives the column of each name."""
    d, (m, n) = q.data, q.pick([(3, 1), (2, 0), (1, 0), (5, 2), (1, 1)])
    rows = [i for i, r in enumerate(d.cols["args.r"]) if r % m == n]
    out = Table(
        {k: d.types[c] for k, c in items.items()},
        {k: [d.cols[c][i] for i in rows] for k, c in items.items()},
    )
    out.mixed = frozenset(k for k, c in items.items() if c in d.mixed)
    shown = [k if k == c else f"{k} = {c}" for k, c in items.items()]
    text = f"where args.r % {m} == {n}"
    if unique:
        key, *values = items
        best = ", ".join(f"{v} = max({items[v]})" for v in values)
        out = out.kept([g[-1] for g in groups_of(out, [key])])
        return f"{text} | group {shown[0]} {{ {best} }}", out
    return f"{text} | select {', '.join(shown)}", out


def named_side(q: Program, text: str) -> str:
    if q.flag():
        name = q.new("rows")
        q.decls.append(f"let {name} = {q.pick(['', 'from data | '])}{text}")
        return name
    return f"(from data | {text})"


def key_pair(q: Program) -> tuple[str, str]:
    """A column of the rows and a field of the trace of the same type."""
    name = q.pick(q.table.named(INT, TEXT))
    return name, q.pick([n for n in q.data.named(q.table.types[name]) if n != "dur"])


def matches(a: list[Any], b: list[Any]) -> list[list[int]]:
    book: dict[Any, list[int]] = {}
    for j, v in enumerate(b):
        book.setdefault(v, []).append(j)
    return [[] if v is None else book.get(v, []) for v in a]


@stage
def lookup(q: Program) -> tuple[str, str, Table]:
    how = form_of(q)
    t, (name, other), (k, v) = q.table, key_pair(q), (q.new("k"), q.new("v"))
    text, rows = side(q, {k: other, v: "args.r"}, how in ("left", "inner"))
    pairs = matches(t.cols[name], rows.cols[k])
    q.seen[f"lookup {how}"] += 1
    head = f"lookup {named_side(q, text)} on {name} == {k}"
    q.joined = True
    if how == "anti":
        return f"{head} anti", "", t.kept([i for i, p in enumerate(pairs) if not p])
    if how == "into":
        cells = [[{n: rows.cols[n][j] for n in (k, v)} for j in p] for p in pairs]
        return f"{head} into {v}", "", t.plus(v, "list of rows", cells)
    out = t.plus(v, INT, [rows.cols[v][p[0]] if p else None for p in pairs])
    if how == "inner":
        out = out.kept([i for i, p in enumerate(pairs) if p])
        return f"{head} inner", "", out
    return head, "", out


def overlap(a: Any, b: Any) -> bool:
    """Whether two spans of a start and a length meet."""
    if None in (*a, *b) or a[1] < 0 or b[1] < 0:
        return False
    return b[0] < a[0] + a[1] and a[0] < b[0] + b[1]


@stage
def lookup_time(q: Program) -> tuple[str, str, Table]:
    """The nearest row in time, or those whose span overlaps."""
    t, (name, other), (k, v) = q.table, key_pair(q), (q.new("k"), q.new("v"))
    how = form_of(q)
    q.joined = True
    if how.startswith("overlap"):
        q.seen[f"lookup {how}"] += 1
        time, dur = q.timed("ts", "dur", null=True)
        if name in ("ts", "dur") or other == "ts":
            raise Skip("the key is the interval")
        first, start = "", q.pick(["ts", "args.r"])
        if "args.r" in t.types and q.flag():
            first = "derive ts = args.r - 4 | "
            t = t.plus("ts", INT, [minus(v, 4) for v in t.cols["args.r"]])
            q.marks.add("no time")  # duql.rst: a column has the unit of its expression
            q.seen["overlap below zero"] += 1
        text, rows = side(q, {k: other, "ts": start, "dur": "dur", v: "args.r"})
        if start == "args.r":
            text = text.replace("ts = args.r", "ts = args.r - 4")
            rows.cols["ts"] = [minus(v, 4) for v in rows.cols["ts"]]
        spans = [*zip(rows.cols["ts"], rows.cols["dur"])]
        pairs = [
            [j for j in p if overlap(span, spans[j])]
            for p, *span in zip(matches(t.cols[name], rows.cols[k]), t.cols[time], t.cols[dur])
        ]
        head = f"{first}lookup {named_side(q, text)} on {name} == {k} overlap"
        if how == "overlap into":
            cells = [[{n: rows.cols[n][j] for n in rows.types} for j in p] for p in pairs]
            return f"{head} into {v}", "", t.plus(v, "list of rows", cells)
        flat = [(i, j) for i, p in enumerate(pairs) for j in p or [None]]
        out = t.kept([i for i, _ in flat])
        return head, "", out.plus(v, INT, [None if j is None else rows.cols[v][j] for _, j in flat])
    times, at = ["ts", "args.r", "args.a"], q.new("t")
    options = [n for n in t.named(INT, DOUBLE) if not t.loose(n)]
    if below := how == "below zero":  # against a column that is unsigned
        how, times = q.pick(["backward", "forward", "nearest"]), ["ts", "pid", "dur"]
        options = [n for n in options if min(held(t.cols[n]), default=0) < 0] or options
    on = q.pick(options)
    q.seen[f"lookup {how}"] += 1
    q.seen["lookup below zero"] += below and min(held(t.cols[on]), default=0) < 0
    text, rows = side(q, {k: other, at: q.pick(times), v: "args.r"})
    if t.types[on] == DOUBLE:
        rows.cols[at] = [None if c is None else exact(c) for c in rows.cols[at]]
    most = q.pick([None, 0, 3, 100])
    cells = []
    for i, p in enumerate(matches(t.cols[name], rows.cols[k])):
        mine, best = t.cols[on][i], None
        for j in p if mine is not None else []:
            far = rows.cols[at][j]
            if far is None or how == "backward" and far > mine or how == "forward" and far < mine:
                continue
            # A tie goes to the earlier time, then as in pandas to the last row looking back and
            # to the first one looking ahead.
            rank = (abs(far - mine), far, j if how == "forward" or far > mine else -j)
            best = min(best or rank, rank)
        close = best is not None and (most is None or best[0] <= most)
        cells.append(rows.cols[v][abs(best[2])] if best and close else None)
    text = f"lookup {named_side(q, text)} on {name} == {k} asof {on} == {at}"
    text += f" {how}" * (how != "backward" or q.flag())
    text += f" within {q.literal(most)}" if most is not None else ""
    return text, "", t.plus(v, INT, cells)


@stage
def union(q: Program) -> tuple[str, str, Table]:
    if not q.shown:
        raise Skip("the rows show columns that the program does not name")
    t = q.table
    items = {}
    for n in t.named(INT, DOUBLE, TEXT):
        if n in q.data.types if "." in n else q.pick(range(4)):
            items[n] = n if "." in n else q.pick(q.data.named(t.types[n]))
    items[q.new("u")] = q.pick(["args.r", "args.s", "args.b"])
    text, rows = side(q, items)
    if q.flag() and rows.named(INT, TEXT):
        mine, q.table, q.focus, q.place = (q.table, q.focus), rows, None, "lookup"
        step, _, rows = lookup(q)
        (q.table, q.focus), q.place = mine, "union"
        text = f"{text} | {step}"
        q.seen["union of a lookup"] += 1
    if items.get("ts", "ts") != "ts":
        q.marks.add("no time")
    if not all(map(held, rows.cols.values())):
        q.marks.add("no value")
    types = {**{n: k for n, k in t.types.items()}, **rows.types}
    none = [None] * t.rows, [None] * rows.rows
    cols = {n: t.cols.get(n, none[0]) + rows.cols.get(n, none[1]) for n in types}
    return f"union {named_side(q, text)}", "", Table(types, cols, mixed=t.mixed | rows.mixed)


@stage
def subquery(q: Program) -> tuple[str, str, Table]:
    """A test or a column that reads other rows of the trace."""
    form = form_of(q)
    t, d, (name, other), new = q.table, q.data, key_pair(q), q.new("c")
    q.seen[f"subquery {form}"] += 1
    q.joined = True
    if form in ("in", "not in"):
        text, rows = side(q, {"k": other})
        found, no = {*rows.cols["k"]}, form == "not in"
        kept = [i for i, v in enumerate(t.cols[name]) if v is not None and (v in found) != no]
        return f"where {name} {form} (from data | {text})", "", t.kept(kept)
    if form.startswith("arrow"):
        k, v = q.new("k"), q.new("v")
        text, rows = side(q, {k: other, v: "args.r"}, form == "arrow")
        q.decls.append(f"let {(let := q.new('rows'))} = {text}")
        pairs = matches(t.cols[name], rows.cols[k])
        if form == "arrow":
            cells = [rows.cols[v][p[0]] if p else None for p in pairs]
            return f"derive {new} = {name} -> {let}({k}).{v}", "", t.plus(new, INT, cells)
        kept = [i for i, p in enumerate(pairs) if any(rows.cols[v][j] > 5 for j in p)]
        return f"where {name} -> {let}({k}).{v} > 5", "", t.kept(kept)
    if form == "whole":
        if t.types[name] != INT:
            raise Skip("a text")
        double = [None if v is None else fit(v * 2) for v in t.cols[name]]
        kept = [i for i, v in enumerate(double) if (v or 0) > max(d.cols["args.r"])]
        return f"where {name} * 2 > (from data | agg {{ m = max(args.r) }})", "", t.kept(kept)
    pairs = matches(t.cols[name], d.cols[other])
    keep: Any = None
    more = ""
    if form in ("below", "band"):
        on, field_ = q.pick(t.named(INT)), q.pick(["args.r", "ts", "args.a"])
        mine, far = t.cols[on], d.cols[field_]
        more = f" and {field_} < ^.{on}"
        keep = lambda i, j: None not in (mine[i], far[j]) and far[j] < mine[i]  # noqa: E731
        if form == "band":
            more = f" and {field_} between ^.{on} - 4 and ^.{on}"
            keep = lambda i, j: None not in (mine[i], far[j]) and mine[i] - 4 <= far[j] <= mine[i]  # noqa: E731
            if any(v is not None and v - 4 < -(2**63) for v in mine):
                raise Skip("past int64")
    kinds = [("count()", len), ("max(args.r)", lambda v: max(v, default=None))]
    fold, model = kinds[form == "max"] if form in ("count", "max") else q.pick(kinds)
    cells = [
        model([d.cols["args.r"][j] for j in p if not keep or keep(i, j)])
        for i, p in enumerate(pairs)
    ]
    text = f"from data | where {other} == ^.{name}{more} | agg {{ m = {fold} }}"
    return f"derive {new} = ({text})", "", t.plus(new, INT, cells)


@stage
def wildcard(q: Program) -> tuple[str, str, Table]:
    t = q.table
    if q.shown or not {*WILD, "args.r"} <= {*t.types}:
        raise Skip("the paths are gone")
    form, cells = form_of(q), [t.cols[n] for n in WILD]
    q.seen[f"wildcard {form}"] += 1
    if form == "select":
        q.shown = True
        return "select args.r, args.c.*.m", "", only(t, ["args.r", *WILD])
    if form == "drop":
        return "drop args.c.*.m", "", only(t, [n for n in t.types if n not in WILD])
    if form == "unpivot":
        k, v = q.new("k"), q.new("v")
        return f"unpivot args.c.*.m as {k}, {v}", "", melted(t, WILD, k, v, INT)
    fold = some if form == "any" else every
    tests = [fold(None if v is None else v > 5 for v in row) for row in zip(*cells)]
    kept = t.kept([i for i, x in enumerate(tests) if x is True])
    return f"where {form}(args.c.*.m) > 5", "", kept


def draw_program(data: Any, focus: Any, seen: Counter[str]) -> Program:
    files = draw_files(Program(data.draw, Table({}, {}), {}))
    table, raw = table_of(events_of(files))
    q = Program(data.draw, table, {}, data=table, raw=raw, files=files, plain=focus == "plain")
    q.focus = None if isinstance(focus, str) else focus
    first = {Fn: "where", Fold: "group", Pane: "window", Framed: "window"}.get(type(focus), focus)
    first = focus.stage if isinstance(focus, Form) else first
    count = q.pick([1, 2, 3, 4])
    at = q.pick(range(count))
    for k in range(count):
        for _ in range(4):
            seen["stage"] += 1
            name = q.pick([n for n in STAGES if n in PLAIN or not q.plain])
            if k == at and first != "plain":
                name = first
                if isinstance(q.focus, Fn) and (
                    q.focus.only == "late" or not q.focus.only and q.flag()
                ):
                    name = q.pick(["derive", "sort"]) if q.scan else "derive"
            own = {n: copy(getattr(q, n)) for n in ("marks", "params", "decls", "lists")}
            before = replace(q, **own, seen=Counter())
            q.seen, q.place, q.reads = Counter(), name, {}
            try:
                step, frame, table = STAGES[name](q)
            except Skip:
                q = before
                seen["stage that failed"] += 1
                continue
            for n, text in q.reads.items():
                q.lists = q.lists | {n} if names_in(text, q.lists) else q.lists - {n}
            q.lists &= {*table.types}
            q.table, q.frame = table, q.frame + frame
            q.placed |= q.joined and name in ("cut", "window", "distinct", "session")
            q.marks.add(name)
            if table.rows and not all(map(held, table.cols.values())):
                q.marks.add("no value")
            q.steps.append(step)
            q.scan &= name in ("where", "wildcard") and step.startswith("where")
            q.joined |= before.joined
            if before.table.rows and any(map(holds, table.cols.values())):
                q.tally.update([name, *q.seen.elements()])
            break
        if q.table.rows > 400:
            break
    if not q.shown:
        names = shown_names(q.table)
        q.steps.append(f"select {', '.join(names)}")
        q.frame, q.table = f"{q.frame}.select(*{names!r})", only(q.table, names)
    return q


PLAIN = {"where", "derive", "select", "drop", "rename", "sort", "cut", "group", "agg"}


def is_fresh(way: Route) -> bool:
    """No scan has seen the types of all files."""
    return way.state in ("fresh", "beside")


def judge_program(q: Program, way: Route, got: Table) -> str | None:
    no_value = "no value" in q.marks
    # trace_viewer.rst: a list column has no known type.
    untyped = q.lists if q.table.rows else set()
    if is_fresh(way) and (q.table.rows or "cut" in q.marks or no_value):
        untyped = {*q.table.types}
    ordered = not (way.budget and q.joined)
    known = set() if is_fresh(way) else {n for n in q.table.types if f"fresh {n}" in q.marks}
    want = replace(q.table, mixed=q.table.mixed - known)
    return compare(want, got, ordered, untyped, no_value)


def is_past_budget(q: Program, way: Route, problem: str) -> bool:
    """duql.rst: past the budget an ``in (from ...)`` fails naming the side."""
    return bool(
        way.budget
        and re.search(r"(?<!not) in \(from", q.query)
        and re.search("^DFTUtilsValueError: .*more distinct rows than the memory", problem)
    )


def ways_of(q: Program) -> list[Route]:
    states = states_of(TraceQuery(q.files, "", "", "", [], (), []))
    ways = [
        Route("duql", "fresh", q.pick([1, 2, 16])),
        Route("duql", q.pick(states[1:]), q.pick([1, 2, 16]), q.pick([0, 1])),
    ]
    member = q.flag()
    state = q.pick(states[:3] if member else states)
    # Past the budget a join goes through partitions on disk and keeps no order.
    ways.append(
        Route("duql", state, 2, 0, 0 if q.placed else q.pick([0, 1, 65536]), member, q.flag())
    )
    if q.plain:
        ways.append(Route("frame", q.pick(states), 2))
    return ways


def ask_program(data: Any, focus: Any, seen: Counter[str], spill_dir: Path) -> None:
    q = draw_program(data, focus, seen)
    full = any(map(holds, q.table.cols.values()))
    seen.update(["program", *["empty program"] * (not full)])
    for way in ways_of(q):
        try:
            got = ask_way(q.files, q.query, q.params, q.frame, way, folder_in(spill_dir))
        except Exception as e:
            problem = f"{type(e).__name__}: {e}"
            if is_past_budget(q, way, problem):
                seen["past the budget"] += 1
                continue
        else:
            problem = judge_program(q, way, got)
        assert problem is None, f"{problem}\n\n{program_script(q, way)}"
        seen["judged"] += 1
        if full:
            seen.update([way.route, way.state, *["budget"] * bool(way.budget), *q.tally])
            seen["canonical"] += way.canonical


def program_script(q: Program, way: Route) -> str:
    return (
        "import tempfile\nfrom tests.python.test_random_trace_programs import *\n"
        f"files = {q.files!r}\ntext = {q.query!r}\n"
        f"print(ask_way(files, text, {q.params!r}, {q.frame!r}, {way!r}, Path(tempfile.mkdtemp())))\n"
        f"# want {q.table.types} {q.table.cols}"
    )


FEW = 0.15 * old.QUICK  # a share of few draws moves more
STATES = ["fresh", "warm", "indexed", "budget", "frame", "canonical"]
SEARCH = Search(
    ask_program,
    [*STAGES, "plain", *FNS[:: 6 if old.QUICK else 1]],
    (1, 2),
    {
        **{name: name for name in STAGES},
        **{label(f): f for f in (*FNS, *FOLDS, *PANES)},
        **{f"{label(f)} over": Framed(f) for f in FRAMED},
        **{f"{what} {f}": Form(name, f) for name, (what, forms) in FORMS.items() for f in forms},
        **{
            "macro": "derive",
            "overlap below zero": Form("lookup_time", "overlap"),
            "sketch": "agg",
            "union of a lookup": "union",
            "an entry with no name": "group",
        },
        **{"range frame": "window"},
        **dict.fromkeys(STATES, "plain"),
    },
    {
        "lost": (0.08, "asked"),
        "stage that failed": (0.45 + FEW, "stage"),
        "empty program": (0.35 + FEW, "program"),
    },
)


def test_random_programs(spill_dir: Path) -> None:
    old.assert_reached(run_search(__name__, spill_dir), SEARCH.wanted)


@pytest.mark.parametrize("size", [1e-12, 1.0, 1e12])
def test_an_allowance_refuses_zero_and_the_double(size: float) -> None:
    same = [size] * 3
    for cell in (
        near_ratio(size, 1),
        double_sum(same),
        spread([size, 2 * size, 4 * size], False),
        between(1, (0, size), (2, size), "linear"),
        rough_quantile(0.5)(0, same),
        by_name("mean", "d")(3, same),
        by_name("mean", "i")(3, [round(size) + 1] * 3),
        *(p.model([0], 0, [round(size) + 1]) for p in PANES if p.text == "running_mean({0})"),
    ):
        cell = cell if isinstance(cell, Near) else Near(cell, 0.0)
        assert same_cell(cell, cell.value)
        assert not same_cell(cell, 0.0)
        assert not same_cell(cell, 2 * cell.value)


def test_a_percentile_is_one_of_two_values() -> None:
    for q, right, wrong in ((0.5, 10.0, 9.95), (0.5, 10.0, 20.0), (0.9, 19.9, 20.1)):
        want = rough_quantile(q)(0, [10, 20])
        assert same_cell(want, right) and not same_cell(want, wrong)


def test_only_a_column_that_reads_a_list_has_an_open_type() -> None:
    want = Table({"a": INT, "b": INT}, {"a": [None], "b": [None]})
    got = Table({"a": TEXT, "b": INT}, want.cols)
    q = Program(lambda *_: None, want, {}, lists={"b"}, steps=["derive b = args.l[0]"])
    way = Route("duql", "warm")
    assert "types" in (judge_program(q, way, got) or "")
    q.lists = {"a"}
    assert judge_program(q, way, got) is None


def test_a_planted_answer_is_refused(spill_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    refuses_a_lost_row(ask_program, "sort", spill_dir, monkeypatch)
