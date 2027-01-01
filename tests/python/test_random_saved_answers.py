# SPDX-License-Identifier: MIT
"""Random questions to saved answers, sessions, shards and the aggregation index over files that
change: each way gives the answer of a model in plain Python."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("dftracer.utils.dftracer_utils_ext")
pytest.importorskip("pyarrow")
pytest.importorskip("hypothesis")

import dftracer.utils as dftu  # noqa: E402
from dftracer.utils.index import AggregationConfig, Indexer  # noqa: E402
from dftracer.utils.runtime import Runtime  # noqa: E402
from dftracer.utils.trace import LiveTraceViewer, TraceViewer  # noqa: E402

from . import test_random_queries as old  # noqa: E402
from .random_queries_common import Skip, Table, read_result, write_traces  # noqa: E402
from .random_trace_common import (  # noqa: E402
    SPECS,
    Files,
    Program,
    Question,
    Search,
    draw_files,
    draw_question,
    events_of,
    folder_in,
    refuses_a_lost_row,
    run_search,
    table_of,
)

spill_dir = old.spill_dir


def merged(q: Question, paths: list[str], view: Callable[[], Any], save: bool) -> Any:
    parts = [q.plan(TraceViewer(p)).aggregate_partial().collect() for p in paths]
    if not save:
        return q.plan(view()).merge_partials(parts)
    q.plan(view()).materialize_partials(parts)
    kept = q.plan(view()).reconstruct_if_cached()
    return q.plan(view()).collect() if kept is None else kept


def saved(q: Question, view: Callable[[], Any]) -> Any:
    q.plan(view()).materialize()
    return q.plan(view()).collect()


def in_session(q: Question, view: Callable[[], Any]) -> Any:
    with (base := view()).session() as s:
        s.collect(base.group_by("cat").agg("count"))
        answer = s.collect(q.plan(base))
    return answer.result()


# How a question is asked, given the files, their index and a maker of a viewer on them.
Ask = Callable[[Question, list[str], str, Callable[[], Any]], Any]
ASKS: dict[str, Ask] = {
    "collect": lambda q, paths, index, view: q.plan(view()).collect(),
    "budget": lambda q, paths, index, view: q.plan(view().memory_budget(1)).collect(),
    "saved": lambda q, paths, index, view: saved(q, view),
    "session": lambda q, paths, index, view: in_session(q, view),
    "together": lambda q, paths, index, view: dftu.collect_all(
        [q.plan(view()), view().select("name"), view().group_by("name").agg("count")]
    )[0],
    "live": lambda q, paths, index, view: q.plan(
        LiveTraceViewer(paths, index_dir=index).snapshot()
    ).collect(),
    "stream": lambda q, paths, index, view: [*q.plan(view()).stream(2)],
    "partials": lambda q, paths, index, view: merged(q, paths, view, False),
    "saved partials": lambda q, paths, index, view: merged(q, paths, view, True),
    "index records": lambda q, paths, index, view: q.plan(view()).collect_index_records().regular,
    "duql": lambda q, paths, index, view: q.duql(view()).collect(),
}


def asks_of(q: Question, files: Files, tier: Any) -> list[str]:
    """The ways that can answer ``q``."""
    events = events_of(files)
    out = ["collect", "budget", "saved", "session", "together", "live", "stream"]
    # distributed-aggregation.rst: a partial refuses the origin "min".
    if q.specs and (q.bucket or (0, 0))[1] != "min":
        out += ["partials", "saved partials"]
    if q.specs and tier and not q.frames():
        out += ["index records"] * all(e["ph"] == "X" for e in events)
    if all(SPECS[s][0] for s in q.specs) and not (q.bucket or (0, None))[1]:
        out += ["duql"] * ((not q.specs or bool(q.keys)) and all(e["ph"] == "X" for e in events))
    return out


def write_files(old: Files, new: Files, folder: Path) -> list[str]:
    """Bring the files from ``old`` to ``new``: a longer file grows, another one is replaced."""
    for k in range(max(len(old), len(new))):
        path = folder / f"part{k}.pfw.gz"
        if k >= len(new):
            path.unlink()
        elif k < len(old) and new[k][: len(old[k])] == old[k]:
            write_traces([new[k][len(old[k]) :]], folder, k)
        else:
            path.unlink(missing_ok=True)
            write_traces([new[k]], folder, k)
    return [str(folder / f"part{k}.pfw.gz") for k in range(len(new))]


Step = tuple[Files, Any, Question, str]


def replay(steps: list[Step], folder: Path, seen: Counter[str]) -> str | None:
    """Write the files of each step, ask its question and give the first wrong answer. An
    index is built on the first files, with buckets of the given milliseconds."""
    index, old = str(folder / "index"), []
    for at, (files, tier, question, how) in enumerate(steps):
        paths, changed = write_files(old, files, folder), at > 0 and old != files
        if tier is not None:
            config = AggregationConfig(time_interval_ms=tier)
            with Indexer(paths, index_dir=index, aggregation_config=config) as indexer:
                indexer.ensure()
        old = files
        view = partial(TraceViewer, paths, index_dir=index)
        Runtime(threads=8)
        try:
            got = ASKS[how](question, paths, index, view)
            tables = [read_result(t) for t in (got if isinstance(got, list) else [got])]
            problem = question.problem(events_of(files), tables, how)
            seen["judged"] += 1
            seen["changed files"] += changed
            seen.update(
                [how, *question.reached(events_of(files))] if any(t.rows for t in tables) else []
            )
        except Skip:
            seen["left out"] += 1
            continue
        except Exception as e:
            refused = how == "index records" and "cannot answer this grouped query" in str(e)
            problem = None if refused else f"{type(e).__name__}: {e}"
            seen["left out"] += refused
        if problem:
            return f"step {at}, {how}: {problem}"
    return None


def ask_steps(data: Any, focus: str, seen: Counter[str], spill_dir: Path) -> None:
    """Questions on files that grow, shrink, change, come and go between them."""
    q = Program(data.draw, Table({}, {}), {})
    pool = q.files = draw_files(q)
    if q.pick(range(3)) == 0:
        for e in (e for blocks in pool for block in blocks for e in block[1:] if q.flag()):
            part = q.pick([{"dft_cnt": 3, "dur_sum": 60, "dur_min": 10, "dur_max": 30}, {}])
            e.update(ph=3 if part else "C", args={"r": e["args"]["r"], **part})
            del e["dur"]
    q.data, q.raw = table_of(events_of(pool))
    steps: list[Step] = []
    tier = q.pick([1000, 1] if focus == "index records" else [None, None, 1000, 1])
    files, question = pool, None
    for k in range(q.pick([2, 3, 4])):
        if q.flag():
            half = {"all": 0, "head": 1, "tail": 2}
            files = [
                {0: b, 1: b[: (len(b) + 1) // 2], 2: b[len(b) // 2 :]}[q.pick(half.values())]
                for b in pool[: q.pick(range(1, len(pool) + 1))]
            ]
        try:
            for _ in range(9 if k == 0 else 1):
                if not question or q.flag() or k == 0:
                    question = draw_question(q, pool, question)
                if focus in asks_of(question, files, tier):
                    break
            how = focus if k == 0 else q.pick([*ASKS])
            now = k == 0 or q.flag()
            steps.append((files, tier if now else None, question, how))
            if how not in asks_of(question, files, steps[-1][1]):
                steps[-1] = (*steps[-1][:3], "collect")
        except Skip:
            continue
    problem = replay(steps, folder_in(spill_dir), seen)
    assert problem is None, f"{problem}\n\n{steps_script(steps)}"


def steps_script(steps: list[Step]) -> str:
    return (
        "import tempfile\nfrom tests.python.test_random_saved_answers import *\n"
        f"steps = {steps!r}\nprint(replay(steps, Path(tempfile.mkdtemp()), Counter()))\n"
    )


SEARCH = Search(
    ask_steps,
    [*ASKS],
    (2, 25),
    {**{name: "collect" for name in [*SPECS, "changed files"]}, **{name: name for name in ASKS}},
    {"lost": (0.05, "asked")},
)


def test_random_saved_answers(spill_dir: Path) -> None:
    old.assert_reached(run_search(__name__, spill_dir), SEARCH.wanted)


def test_only_duql_promises_the_order_of_the_groups() -> None:
    events = [
        {"name": n, "cat": "c", "ph": "X", "pid": p, "tid": 1, "ts": 0, "dur": d, "args": {"r": r}}
        for r, (n, p, d) in enumerate([("b", 1, 10), ("b", 1, 20), ("a", 1, 40)])
    ]
    q = Question(frozenset(range(3)), (), ("name",), ("p50:dur",))
    right, turned, high = (["a", "b"], [40.0, 10.0]), (["b", "a"], [10.0, 40.0]), [40.0, 20.0]
    types = {"name": "string", "g0": "double"}
    ways = ((right, True, True), (turned, True, False), ((right[0], high), False, False))
    for (names, values), viewer, duql in ways:
        table = Table(types, {"name": names, "g0": values})
        assert (q.problem(events, [table]) is None) == viewer
        assert (q.problem(events, [table], "duql") is None) == duql


def test_a_planted_answer_is_refused(spill_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    refuses_a_lost_row(ask_steps, "collect", spill_dir, monkeypatch)
