# SPDX-License-Identifier: MIT
"""Random traces that a tool, a sink or a writer writes again hold the same records, and give the
answers of a model in plain Python."""

from __future__ import annotations

import gzip
import json
import shutil
import subprocess
from collections import Counter
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("dftracer.utils.dftracer_utils_ext")
pytest.importorskip("pyarrow")
pytest.importorskip("hypothesis")

from dftracer.utils import dftracer_utils_ext  # noqa: E402
from dftracer.utils.dftracer_utils_ext import merge_flamegraph_partials  # noqa: E402
from dftracer.utils.index import (  # noqa: E402
    Indexer,
    close_index_root,
    consolidate_shard_set,
    write_shard_set,
)
from dftracer.utils.trace import TraceViewer, TraceWriter  # noqa: E402

from . import test_random_queries as old  # noqa: E402
from .random_queries_common import MISSING, Skip, Table, read_result, write_traces  # noqa: E402
from .random_trace_common import (  # noqa: E402
    Program,
    Search,
    draw_files,
    draw_question,
    events_of,
    folder_in,
    item,
    refuses_a_lost_row,
    run_search,
    table_of,
)

spill_dir = old.spill_dir


WHOLE = [
    *(
        {"y": {"k": [1, 2], "m": 1}, "x": "t"},
        {"x": '\u00e9 "q"', "y": {"k": []}},
        {},
        [],
        [[1, 2], [3]],
    ),
    *(
        [{"q": 2}, {"q": 2.5}],
        {"y": {"k": [{"z": 1}, {"z": None}]}},
        5,
        2.5,
        "t",
        True,
        None,
        MISSING,
    ),
]


def canonical(v: Any) -> str:
    return json.dumps(v, separators=(",", ":"), sort_keys=True, ensure_ascii=False)


def kind_of(v: Any) -> str:
    if v == MISSING or v is None:
        return "missing" if v == MISSING else "null"
    names = {bool: "bool", int: "number", float: "number", str: "string", list: "array"}
    return names.get(type(v), "object")


# Tests of a whole value in the scan: the text, given the value that it asks for, and a model.
WHOLES: dict[str, tuple[Callable[[Any], str], Callable[[Any, Any], bool]]] = {
    "json": (
        lambda w: f"json(args.o) == {json.dumps(canonical(w), ensure_ascii=False)}",
        lambda v, w: v != MISSING and canonical(v) == canonical(w),
    ),
    "type": (lambda w: f'type(args.o) == "{kind_of(w)}"', lambda v, w: kind_of(v) == kind_of(w)),
    "path": (lambda w: "args.o.y.k[0] == 1", lambda v, w: item_of(v, "y", "k", 0) == 1),
    "deep": (lambda w: "args.o.y.k[-2].z == 1", lambda v, w: item_of(v, "y", "k", -2, "z") == 1),
    "any": (
        lambda w: "any(args.o, .q == 2.5)",
        lambda v, w: isinstance(v, list) and any(item_of(x, "q") == 2.5 for x in v),
    ),
    "exists": (lambda w: "exists(args.o.y)", lambda v, w: isinstance(v, dict) and "y" in v),
    "len": (lambda w: "len(args.o) == 2", lambda v, w: isinstance(v, (list, dict)) and len(v) == 2),
}


def item_of(v: Any, *path: Any) -> Any:
    for at in path:
        if isinstance(at, int):
            v = item(v, at) if isinstance(v, list) else None
        else:
            v = v.get(at) if isinstance(v, dict) else None
    return v


def nest(q: Program, events: list[dict[str, Any]]) -> None:
    """Give the events of each lane times that hold each other in full or not at all, as no
    docs give the parent of an event that ends after the one it starts in."""
    lanes: dict[tuple[int, int], list[int]] = {}
    for e in events:
        ends = lanes.setdefault((e["pid"], e["tid"]), [1000])
        # ends: the next free start, then the end of each open event.
        while len(ends) > 1 and (ends[-1] - ends[0] < 2 or q.flag()):
            ends[0] = ends.pop() + 1
        room = ends[-1] - ends[0] if len(ends) > 1 else 5000
        e["ts"], e["dur"] = ends[0], q.pick([n for n in (1, 3, 40, 900, 4000) if n <= room])
        ends.append(e["ts"] + e["dur"])
        ends[0] += 1


def tree_of(events: list[dict[str, Any]]) -> list[tuple[dict[str, Any], int, int]]:
    """The events by pid, tid and start, each with its depth and the row of its parent."""
    out: list[tuple[dict[str, Any], int, int]] = []
    for e in sorted(events, key=lambda e: (e["pid"], e["tid"], e["ts"])):
        above = [
            i
            for i, (p, _, _) in enumerate(out)
            if (p["pid"], p["tid"]) == (e["pid"], e["tid"]) and e["ts"] < p["ts"] + p["dur"]
        ]
        out.append((e, len(above), above[-1] if above else -1))
    return out


def flame_of(events: list[dict[str, Any]], group: str | None) -> dict[Any, list[float]]:
    """The total, the self time and the count of each path of names."""
    nodes: dict[Any, list[float]] = {("all",): [0, 0, 0]}
    tree = tree_of(events)
    paths: list[tuple[str, ...]] = []
    for e, _, parent in tree:
        root = ("all", *([str(e[group])] if group else []))
        paths.append((paths[parent] if parent >= 0 else root) + (e["name"],))
        inner = sum(c["dur"] for c, _, p in tree if p == len(paths) - 1)
        for path in [paths[-1]] if parent >= 0 else [root[:1], *[root] * bool(group), paths[-1]]:
            node = nodes.setdefault(path, [0, 0, 0])
            mine = path == paths[-1]
            for k, v in enumerate((e["dur"], (e["dur"] - inner) * mine, 1)):
                node[k] += v
    return nodes


def flame_paths(table: Table) -> dict[Any, list[float]]:
    out: dict[Any, list[float]] = {}
    paths: dict[int, tuple[str, ...]] = {-1: ()}
    c = table.cols
    for i, node in enumerate(c["node_id"]):
        paths[node] = (*paths[c["parent"][i]], c["name"][i])
        assert len(paths[node]) == c["level"][i] + 1 and paths[node] not in out
        out[paths[node]] = [c["total"][i], c["self"][i], c["count"][i]]
    return out


def tool(name: str, *args: Any) -> None:
    # An editable install keeps the Python files apart from the extension and the tools.
    site = Path(dftracer_utils_ext.__file__).parents[2]
    places = [site / owner / "bin" for owner in ("dftracer", "dftracer_utils_native")]
    # which() also knows the .exe of Windows.
    path = next(filter(None, (shutil.which(name, path=p) for p in places)), shutil.which(name))
    assert path, f"no {name} in {places}"
    done = subprocess.run([path, *map(str, args)], capture_output=True, timeout=60)
    assert done.returncode == 0, f"{name} {args}: {done.stderr.decode()[-900:]}"


def traces_in(folder: Path) -> list[str]:
    return sorted(str(p) for p in folder.rglob("*.pfw.gz"))


def sunk(q: Program, paths: list[str], events: Any, out: Path) -> Any:
    TraceViewer(paths).sink_trace(str(out / "a.pfw.gz"))
    return traces_in(out), events


def in_parts(q: Program, paths: list[str], events: Any, out: Path) -> Any:
    TraceViewer(paths).sink_trace(str(out / "p"), part_size=q.pick([1, 2, 5]))
    return traces_in(out), events


def in_part(q: Program, paths: list[str], events: Any, out: Path) -> Any:
    r = q.pick([e["args"]["r"] for e in events])
    TraceViewer(paths).filter(f"args.r <= {r}").sink_trace(str(out / "a.pfw.gz"))
    return traces_in(out), [e for e in events if e["args"]["r"] <= r]


def split_up(q: Program, paths: list[str], events: Any, out: Path) -> Any:
    tool("dftracer_split", Path(paths[0]).parent, "-o", out, "--chunk-size", "1KB", "--verify")
    return traces_in(out), events


def in_one(q: Program, paths: list[str], events: Any, out: Path) -> Any:
    tool("dftracer_view", Path(paths[0]).parent, "--merge", "-o", out / "m.pfw.gz", "--verify")
    return traces_in(out), events


def zipped(q: Program, paths: list[str], events: Any, out: Path) -> Any:
    for path in paths:
        (out / Path(path).stem).write_bytes(gzip.decompress(Path(path).read_bytes()))
    tool("dftracer_pgzip", out)
    return traces_in(out), events


def by_writer(q: Program, paths: list[str], events: Any, out: Path) -> Any:
    size = q.pick([1, 300, 4194304])
    with TraceWriter(str(out / "a.pfw.gz"), member_size=size) as writer:
        for e in events:
            writer.write_event(*(e[k] for k in ("name", "cat", "ts", "dur", "pid", "tid", "args")))
    return traces_in(out), [{**e, "ph": 1} for e in events]


def as_shards(q: Program, paths: list[str], events: Any, out: Path) -> Any:
    root, shards = out / "index", [out / "index" / "shards" / str(k) for k in range(len(paths))]
    for path, shard in zip(paths, shards):
        with Indexer([path], index_dir=str(shard)) as indexer:
            indexer.ensure()
        close_index_root(str(shard))
    write_shard_set(str(root), [str(s) for s in shards])
    if q.flag():
        consolidate_shard_set(str(root))
    return paths, events


# How a trace is written again: a writer gives the new files and the events they hold.
WRITERS = {
    f.__name__: f for f in (sunk, in_parts, in_part, split_up, in_one, zipped, by_writer, as_shards)
}


def lines_of(paths: list[str]) -> list[dict[str, Any]]:
    out = []
    for path in paths:
        text = gzip.decompress(Path(path).read_bytes()).decode()
        out += [
            json.loads(t) for x in text.split("\n") if (t := x.strip(" ,\r")) not in ("", "[", "]")
        ]
    return sorted((e for e in out if "r" in e.get("args", {})), key=lambda e: e["args"]["r"])


def ask_written(data: Any, focus: str, seen: Counter[str], spill_dir: Path) -> None:
    """A trace written again holds the same records and gives the same answers."""
    q = Program(data.draw, Table({}, {}), {})
    files = q.files = draw_files(q)
    events = events_of(files)
    for e in events:
        if (v := q.pick(WHOLE)) != MISSING:
            e["args"]["o"] = v
    nest(q, events)
    q.data, q.raw = table_of(events)
    folder = folder_in(spill_dir)
    for name in ("in", "out"):
        (folder / name).mkdir()
    paths, held = WRITERS[focus](q, write_traces(files, folder / "in"), events, folder / "out")
    story = f"{focus} of files = {files!r}"
    assert lines_of(paths) == held, story
    view = partial(TraceViewer, paths, index_dir=str(folder / "out" / "index"))
    seen[focus] += bool(held)

    for name in q.some([*WHOLES], 1, 3):
        text, model = WHOLES[name]
        asked = q.pick([v for v in WHOLE if v != MISSING])
        want = [e["args"]["r"] for e in held if model(e["args"].get("o", MISSING), asked)]
        got = read_result(
            view().duql(f"where {text(asked)} | sort args.r | select args.r").collect()
        )
        rows = got.cols.get("args.r", [])
        assert rows == want, f"rows: want {len(want)}, got {len(rows)}: {text(asked)} on {story}"
        seen[name] += bool(want)

    for _ in range(4):
        try:
            question = draw_question(q, [[held]], None)
            problem = question.problem(held, [read_result(question.plan(view()).collect())])
        except Skip:
            continue
        assert problem is None, f"{problem}\n{question} on {story}"
        seen["judged"] += 1
        break
    else:
        seen["left out"] += 1

    tree = tree_of(held)
    want = [[e[k] for k in ("pid", "tid", "ts", "dur", "name")] + [d, p] for e, d, p in tree]
    both = view().containment().collect()
    for how, got in {
        "duql call_tree": view().duql("call_tree").collect(),
        "call_tree": view().call_tree().collect(),
        "containment": both.call_tree,
    }.items():
        cols = read_result(got).cols
        place = ["depth", "parent"] if "depth" in cols else ["level", "parent_id"]
        rows = [*zip(*(cols[k] for k in ("pid", "tid", "ts", "dur", "name", *place)))]
        assert [list(r) for r in rows] == want, f"{how} on {story}"
    group = q.pick([None, "pid", "cat"])
    keys = [group] if group else []
    partials = [TraceViewer(p).flamegraph_partial(group=keys).collect() for p in paths]
    alone: dict[Any, list[float]] = {}
    for part in (lines_of([p]) for p in paths):
        for path, node in flame_of(part, group).items():
            alone[path] = [a + b for a, b in zip(alone.get(path, [0, 0, 0]), node)]
    for how, got, nodes in (
        ("flamegraph", view().flamegraph(group=keys).collect(), flame_of(held, group)),
        ("containment", both.flamegraph, flame_of(held, None)),
        ("partials", merge_flamegraph_partials(partials), alone),
    ):
        assert flame_paths(read_result(got)) == nodes, f"{how} by {group} on {story}"
    seen.update(["a tree"] * any(d for _, d, _ in tree))


SEARCH = Search(
    ask_written,
    [*WRITERS],
    (1, 12),
    {**{name: name for name in WRITERS}, **{name: "sunk" for name in [*WHOLES, "a tree"]}},
    {"lost": (0.2, "asked")},
)


def test_random_written_traces(spill_dir: Path) -> None:
    old.assert_reached(run_search(__name__, spill_dir), SEARCH.wanted)


def test_a_planted_answer_is_refused(spill_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    refuses_a_lost_row(ask_written, "sunk", spill_dir, monkeypatch)
