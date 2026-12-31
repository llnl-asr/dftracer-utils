# SPDX-License-Identifier: MIT
"""Each read of a path that holds other kinds of values in other records.

A model in plain Python says what a query gives, and no part of the answer may
change with the index, the layout of the files or the side of a union that a
record comes from. The default run takes a share of the traces for each place.
DFTRACER_UTILS_ALL_SHAPES=1 takes them all, in some minutes.
"""

import gzip
import itertools
import json
import os
import random

import pytest

from dftracer.utils.errors import DFTUtilsError
from dftracer.utils.index import Indexer
from dftracer.utils.trace import TraceViewer

TAKES_ALL = os.environ.get("DFTRACER_UTILS_ALL_SHAPES") == "1"

SHAPES = {
    "null": None,
    "plain": 3,
    "no items": [],
    "list": [1, 2],
    "lists": [[1, 2], [5]],
    "names": {"a": 3},
    "numbers": {"0": 4},
    "both": {"0": 6, "a": 7},
}
MISSING = "missing"
# What a dotted key holds beside the nested value, which wins.
LOSERS = [[8, 9], {"0": 8}, {"z": 8}, 8, {"0": [8]}]


def in_root(r, value):
    return {"f": value}, {}


def in_args(r, value):
    return {}, {"f": value}


def in_either(r, value):
    return in_args(r, value) if r % 2 else in_root(r, value)


def dotted(r, value):
    return {}, {"p.f": value}


def nested(r, value):
    return {}, {"p": {"f": value}}


def dotted_and_nested(r, value):
    both = [("p", {"f": value}), ("p.f", LOSERS[r % len(LOSERS)])]
    return {}, dict(both if r % 2 else both[::-1])


def under_a_number(r, value):
    return {}, {"p": {"0": value}}


# How a record holds its value, and the path that reads it.
PLACES = {
    "root": (in_root, "f"),
    "args": (in_args, "args.f"),
    "bare": (in_args, "f"),
    "root or args": (in_either, "f"),
    "args beside root": (in_either, "args.f"),
    "dotted": (dotted, "args.p.f"),
    "nested": (nested, "args.p.f"),
    "dotted and nested": (dotted_and_nested, "args.p.f"),
    "under a number": (under_a_number, "args.p.0"),
    # Records of no known schema, which are read by their paths.
    "paths": (in_root, "f"),
    "dotted and nested paths": (dotted_and_nested, "p.f"),
}


def is_by_path(place):
    return place.endswith("paths")


def is_in_root(place, r):
    """Whether the value of record ``r`` is a root value that a bare name reads."""
    return not is_by_path(place) and bool(PLACES[place][0](r, 0)[0])


def record(r, place, shape):
    root, args = ({}, {}) if shape == MISSING else PLACES[place][0](r, SHAPES[shape])
    if is_by_path(place):
        return {"r": r, **root, **args}
    event = {"name": "n", "cat": "c", "ph": "X", "pid": 1, "tid": 1, "ts": 7, "dur": 1}
    return event | root | {"args": {"r": r, **args}}


def is_plain(value):
    return value is not None and not isinstance(value, list | dict)


def leaves(value, path=()):
    """The plain values of ``value`` that are no item of a list, by their paths."""
    if isinstance(value, dict):
        return tuple(leaf for k, v in sorted(value.items()) for leaf in leaves(v, (*path, k)))
    return ((path, value),) if is_plain(value) else ()


class Model:
    """What the reads of a path give over the values that the records hold there."""

    def __init__(self, values, has_plain):
        self.values = values
        self.has_plain = has_plain

    def column(self):
        """A list beside a plain value reads null, and so does each object."""
        kind = int if self.has_plain else list
        return [v if isinstance(v, kind) else None for v in self.values]

    def lengths(self):
        return [None if v is None or self.has_plain else len(v) for v in self.column()]

    def keys(self):
        return [sorted(v) if isinstance(v, dict) else None for v in self.values]

    def fields(self):
        return [[v[k] for k in sorted(v)] if isinstance(v, dict) else None for v in self.values]

    def firsts(self):
        def first(v):
            return (
                v.get("0") if isinstance(v, dict) else v[0] if isinstance(v, list) and v else None
            )

        return [first(v) for v in self.values]

    def groups(self):
        column = self.column()
        return sorted(((v, column.count(v)) for v in set(column)), key=repr)

    def pivot(self, is_column):
        """The records of each row, by the values that ``is_column`` says are columns."""
        rows = {}
        for r, value in enumerate(self.values):
            rows.setdefault(leaves(value) if is_column(r) else (), []).append(r)
        return sorted(rows.values())


def ask(paths, program):
    try:
        return TraceViewer(paths).duql(program).collect().to_arrow().to_pydict()
    except DFTUtilsError as error:
        return str(error)


def write(folder, records, is_warm):
    """The files of ``records``: one block, a block for each or a file for each."""
    folder.mkdir(parents=True)
    shape = len(json.dumps(records)) % 3
    files = [[r] for r in records] if shape == 2 else [records]
    paths = []
    for i, rows in enumerate(files):
        lines = [json.dumps(r) + "\n" for r in rows]
        blocks = lines if shape == 1 else ["".join(lines)]
        path = folder / f"{i}.pfw.gz"
        path.write_bytes(b"".join(gzip.compress(b.encode()) for b in blocks))
        paths.append(str(path))
    if is_warm:
        with Indexer(files=paths) as indexer:
            indexer.ensure()
    return paths


def programs(place, shapes, added):
    """Each query, how to read its answer, and the answer that the model gives."""
    path = PLACES[place][1]
    r = "r" if is_by_path(place) else "args.r"
    is_arg = path.startswith("args.")
    # A name of an arg reads no root value, and a bare name reads the arg of the
    # rows that a union adds.
    unread = {i for i in range(len(shapes)) if is_in_root(place, i) and (is_arg or i in added)}
    values = [None if i in unread else SHAPES.get(s) for i, s in enumerate(shapes)]
    typing = values if is_arg else [SHAPES.get(s) for s in shapes]
    model = Model(values, any(map(is_plain, typing)))
    n = len(shapes)

    counts = ", ".join(f"n.{i}" for i in range(n))
    pivot = f"pivot {r} in {list(range(n))} {{ n = count() }} | select {counts}"

    def rows(got):
        table = zip(*(got[f"n.{i}"] for i in range(n)), strict=True)
        return sorted([i for i, x in enumerate(row) if x] for row in table)

    # A root field is a column of a pivot only when the query names it.
    yield pivot, rows, model.pivot(lambda i: not is_in_root(place, i))
    keys = f"select r = {r}, c = keys({path}) | sort r"
    yield keys, lambda got: got["c"], model.keys()
    # The items of a list of lists come as JSON text, or as an error.
    if "lists" in shapes:
        return
    named = f"derive x = {path}, y = {path}.0, z = {path}.a | drop x, y, z"
    yield f"{named} | {pivot}", rows, model.pivot(lambda i: True)
    reads = {
        path: model.column(),
        f"len({path})": model.lengths(),
        f"keys({path})": model.keys(),
        f"values({path})": model.fields(),
        f"{path}[0]": model.firsts(),
    }
    for read, want in reads.items():
        if read != f"keys({path})":
            yield f"select r = {r}, c = {read} | sort r", lambda got: got["c"], want
    names = [f"c{i}" for i in range(len(reads))]
    derived = ", ".join(f"{c} = {read}" for c, read in zip(names, reads, strict=True))
    yield (
        f"derive {derived} | select r = {r}, {', '.join(names)} | sort r",
        lambda got: [got[c] for c in names],
        list(reads.values()),
    )
    # A key of lists is an error. The catalog lists the number keys of an object
    # as it does the items of a list, so an object alone gives that error too.
    if not model.has_plain:
        if not {"numbers", "both"} & set(shapes) and any(isinstance(v, list) for v in values):
            yield f"group k = {path} {{ n = count() }}", None, "'list'"
            yield f"distinct k = {path}", None, "'list'"
        return
    yield (
        f"group k = {path} {{ n = count() }}",
        lambda got: sorted(zip(got["k"], got["n"], strict=True), key=repr),
        model.groups(),
    )
    yield (
        f"distinct k = {path}",
        lambda got: sorted(got["k"], key=repr),
        [k for k, _ in model.groups()],
    )


def is_open(place, shapes):
    """Whether a read of these records is a known open fault."""
    at_root = {s for r, s in enumerate(shapes) if is_in_root(place, r)}
    is_beside = place == "args beside root"
    seen = {s for r, s in enumerate(shapes) if not (is_beside and is_in_root(place, r))}
    # A path that holds only empty lists reads null.
    has_only_empty_lists = "no items" in seen and not seen & {"list", "plain"}
    # The scan gives an arg the type of a plain value of its name at the root.
    is_typed_by_root = is_beside and "plain" in at_root and "list" in seen
    return has_only_empty_lists or is_typed_by_root


def wrong_answers(folder, place, shapes):
    """The queries over a trace of ``shapes`` that differ from the model."""
    records = [record(r, place, s) for r, s in enumerate(shapes)]
    n = len(shapes)
    sources = [(f"{warm=}", write(folder / f"{warm}", records, warm), "", ()) for warm in (0, 1)]
    if n > 2:
        for warm, is_other_warm in itertools.product((0, 1), repeat=2):
            here = folder / f"{warm}{is_other_warm}"
            mine = write(here / "mine", records[:-1], warm)
            other = write(here / "other", records[-1:], is_other_warm)
            union = f"union (from {json.dumps(str(other[0]))}) | "
            sources.append((f"{warm=} {is_other_warm=}", mine, union, (n - 1,)))
    for route, paths, before, added in sources:
        for program, read, want in programs(place, shapes, added):
            got = ask(paths, before + program)
            if read is None:
                is_right = isinstance(got, str) and want in got
            else:
                got = got if isinstance(got, str) else read(got)
                is_right = got == want
            if not is_right:
                yield f"{shapes} {route} {before and 'union | '}{program}\n  {got}\n  {want}"


def traces(place):
    names = [MISSING, *SHAPES]
    few = [*((s,) for s in names), *itertools.combinations(names, 2)]
    many = list(itertools.permutations(names, 3))
    if not TAKES_ALL:
        few = random.Random(place).sample(few, 8)
        many = random.Random(place).sample(many, 5)
    return [t for t in few + many if not is_open(place, t)]


@pytest.mark.parametrize("place", PLACES)
def test_each_read_of_a_path_follows_the_record(tmp_path, place):
    wrong = [
        answer
        for i, shapes in enumerate(traces(place))
        for answer in wrong_answers(tmp_path / f"{i}", place, shapes)
    ]
    assert not wrong, f"{len(wrong)} wrong answers\n" + "\n".join(wrong[:5])
