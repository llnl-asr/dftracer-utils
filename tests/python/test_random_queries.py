# SPDX-License-Identifier: MIT
"""Random queries over random tables: every way to run one gives the answer of
an exact model in plain Python."""

from __future__ import annotations

import faulthandler
import os
import tempfile
import time
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("dftracer.utils.dftracer_utils_ext")
pytest.importorskip("pyarrow")
pytest.importorskip("hypothesis")

import pyarrow as pa  # noqa: E402
from hypothesis import HealthCheck, given, seed, settings  # noqa: E402
from hypothesis import strategies as st  # noqa: E402

from dftracer.utils import DataFrame, LazyFrame, col  # noqa: E402
from dftracer.utils import dftracer_utils_ext as ext  # noqa: E402
from dftracer.utils.errors import DFTUtilsError, DFTUtilsValueError  # noqa: E402
from dftracer.utils.runtime import Runtime  # noqa: E402
from dftracer.utils.trace import TraceViewer  # noqa: E402

from .random_queries_common import (  # noqa: E402
    AGGS,
    ARROW,
    BAG,
    CHANGES,
    DECLARED,
    ELEMENTS,
    FORMS,
    FRAMES,
    LARGEST,
    LIST,
    LIST_TESTS,
    LISTS,
    ODD,
    ORDINARY,
    PLACES,
    ROLLS,
    SCANS,
    SERIES,
    STEPS,
    TRACES,
    Case,
    Fault,
    Near,
    OneOf,
    Query,
    Source,
    Table,
    TraceQuery,
    TraceWay,
    Way,
    are_close,
    cell_of,
    check,
    check_bits,
    check_series,
    field_queries,
    float_sum,
    judge,
    judge_trace,
    list_queries,
    queries,
    read_result,
    reads,
    refused_after_pivot,
    run,
    run_trace,
    same_cell,
    script,
    states_of,
    steps_of,
    trace_queries,
    value_at,
    ways,
    widen,
    write_traces,
)

NAN, INF = float("nan"), float("inf")

# One seed makes one run. A time in seconds makes a run of new seeds until it is over.
SEED = int(os.environ.get("DFTRACER_UTILS_RANDOM_QUERIES_SEED", "0"))
SECONDS = float(os.environ.get("DFTRACER_UTILS_RANDOM_QUERIES_SECONDS", "0"))
QUICK = os.environ.get("DFTRACER_UTILS_QUICK_TESTS") == "1"


def frame(**columns: Any) -> DataFrame:
    return DataFrame.from_arrow(pa.table(columns))


def lazy(**columns: Any) -> LazyFrame:
    return frame(**columns).lazy()


def cells(answer: Any) -> dict[str, list[str]]:
    """The columns as text, where a NaN equals a NaN and 0.0 is not -0.0."""
    return {n: [str(v) for v in c] for n, c in read_result(answer).cols.items()}


def wide(data: Any) -> Any:
    """A pivot of ``data`` with one column for each value of ``on``."""
    return data.pivot("i", "on", "v", "sum")


def sorted_joins(case: Case) -> bool:
    """Whether a sort came after two joins."""
    at = [i for i, s in enumerate(case.steps) if s == "join"]
    return len(at) > 1 and bool({"sort", "sort_one"} & {*case.steps[at[1] :]})


def over_two_joins(_: Path) -> list[str]:
    left, rows = lazy(r=[0, 1, 2, 3], k=[1] * 4), lazy(r=[0, 1, 2, 3], a=[1] * 4)
    joined = left.memory_budget(2**20).join(rows, on=["r"]).join(lazy(k=[1], b=[1]), on=["k"])
    return cells(joined.sort("k").with_column("c", col("a").sum().over(["k"])).collect())["r"]


FAULTS = {
    "over-two-joins": Fault(
        "with a budget that all fits in, over() after two joins and a sort moves equal rows",
        lambda c: c.op in ("scan_over", "agg_over") and sorted_joins(c),
        over_two_joins,
        ["0", "1", "2", "3"],
        "['1', '3', '",
        "budget",
    ),
}


def event(at: int = 0, **fields: Any) -> dict[str, Any]:
    args = {"r": at, **fields.pop("args", {})}
    return {"name": "n", "ph": "X", "ts": at, "dur": 1, **fields, "args": args}


def ask(folder: Path, query: str, *events: dict[str, Any]) -> dict[str, list[str]]:
    return cells(TraceViewer(write_traces([[[*events]]], folder)[0]).duql(query).collect())


FIELD_FAULTS = {
    "empty-text": Fault(
        "a column gives null for an empty top-level text; the docs say that it is a value",
        lambda u: any(e.get(n) == "" for n, e in u.reads("name", "cat")),
        lambda d: ask(d, "select name", event(name="")),
        {"name": [""]},
        "{'name': ['None']}",
    ),
    "zero-int": Fault(
        "a pid, tid or ts that is missing, null, negative or no integer is 0 in a column",
        lambda u: any(
            (v := cell_of(e, n)) is None or v < 0 or e.get(n) != v
            for n, e in u.reads("pid", "tid", "ts")
        ),
        lambda d: ask(d, "sort args.r | select pid", event(pid=-1), event(1), event(2, pid="7")),
        {"pid": ["-1", "None", "None"]},
        "['0', '0', '0']",
    ),
    "negative-dur": Fault(
        "a negative dur is null in a column",
        lambda u: any((cell_of(e, n) or 0) < 0 for n, e in u.reads("dur")),
        lambda d: ask(d, "select dur", event(dur=-1)),
        {"dur": ["-1"]},
        "['None']",
    ),
    "no-fallback": Fault(
        "a column of a built-in field does not read the arg where the record has no such field",
        lambda u: any(n not in e and n in e["args"] for n, e in u.reads(*DECLARED, "cat")),
        lambda d: ask(d, 'where cat == "c" | select cat', event(args={"cat": "c"})),
        {"cat": ["c"]},
        "['None']",
    ),
    "cat-number": Fault(
        "a cat, fhash or hhash that is a number is null in a column",
        lambda u: any(isinstance(value_at(e, n), int) for n, e in u.reads("cat", "fhash", "hhash")),
        lambda d: ask(d, "where cat == 5 | select cat", event(cat=5)),
        {"cat": ["5"]},
        "['None']",
    ),
    "top-hash": Fault(
        "a column fhash or hhash reads only the arg, not the top-level field that a filter reads",
        lambda u: any(
            n in e and (e[n] is not None or n in e["args"]) for n, e in u.reads("fhash", "hhash")
        ),
        lambda d: ask(d, 'where fhash == "t" | select fhash', event(fhash="t")),
        {"fhash": ["t"]},
        "['None']",
    ),
    "other-ph": Fault(
        "a query drops a record whose ph is no X, C or M, also with from all",
        lambda u: any(e["ph"] in ("i", 7) for e in u.kept),
        lambda d: ask(d, "sort args.r | select args.r", event(), event(1, ph="i")),
        {"args.r": ["0", "1"]},
        "{'args.r': ['0']}",
    ),
    "dotted-key": Fault(
        "a filter finds the top-level key 'args.a', a column does not",
        lambda u: any("a" not in e["args"] and n in e for n, e in u.reads("args.a")),
        lambda d: ask(d, "where args.a == 5 | select args.a", event(**{"args.a": 5})),
        {"args.a": ["5"]},
        "['None']",
    ),
    "wrong-type": Fault(
        "a filter finds a value of a type that its field is not declared with, which reads as null",
        lambda u: u.retyped or u.late_retyped and u.way.route != "duql",  # a plan moves it up
        lambda d: ask(d, "where name == 5 | select args.r, name", event(name=5)),
        {"args.r": [], "name": []},
        "{'args.r': ['0'], 'name': ['None']}",
    ),
}


@pytest.fixture
def spill_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A folder that holds only ``spill`` files; the thread count is put back after the test."""
    (tmp_path / "spill").mkdir()
    monkeypatch.setenv("DFTRACER_UTILS_SPILL_DIR", str(tmp_path / "spill"))
    threads = Runtime().threads
    yield tmp_path
    Runtime(threads=threads)


def search(
    test: Callable[[Any, str], None],
    rounds: list[str],
    examples: int,
    seen: Counter[str] | None = None,
    names: Iterable[str] = (),
) -> None:
    """Run ``test`` over drawn data: fixed seeds until ``names`` came up, or new ones for a
    time. Many short rounds, as Hypothesis repeats much of what it drew before in one long
    round."""
    if SECONDS:
        # Python can crash when it dumps the stack of a thread that runs, as pytest asks
        # after faulthandler_timeout.
        faulthandler.cancel_dump_traceback_later()
    deadline = time.monotonic() + SECONDS
    at = SEED or (int.from_bytes(os.urandom(6), "big") if SECONDS else 0)
    configured = settings(
        max_examples=examples,
        deadline=None,
        database=None,
        print_blob=False,
        report_multiple_bugs=False,
        suppress_health_check=list(HealthCheck),
    )
    while True:
        for i, focus in enumerate(rounds):
            try:
                seed(at * 1000 + i)(configured(given(st.data(), st.just(focus))(test)))()
            except BaseException:
                print(f"seed: DFTRACER_UTILS_RANDOM_QUERIES_SEED={at}")
                raise
            if SECONDS and time.monotonic() >= deadline:
                return
        if not SECONDS:
            # One seed draws other data in each version of Hypothesis and Python.
            if at == 4 or not missed(seen or Counter(), names):
                assert_reached(seen or Counter(), names)
                return
        at += 1


def shapes(query: Query) -> Iterator[str]:
    """What the data of a query reaches, as the names the counters use."""
    for source in query.sources.values():
        blocks, at = source.blocks, 0
        yield from {"empty block" for n in blocks if n == 0}
        yield from {"one-row block" for n in blocks if n == 1}
        if sum(0 < n < 10 for n in blocks) >= 4:
            yield "many small blocks"
        for name, cells in source.table.cols.items():
            yield source.table.types[name]
            yield f"form {source.forms[name]}"
            parts = []
            at = 0
            for n in blocks:
                parts.append(cells[at : at + n])
                at += n
            null = [bool(p) and all(v is None for v in p) for p in parts]
            if any(null) and not all(v is None for v in cells):
                yield "null block"
                yield from ["null block first"] * null[0] + ["null block last"] * null[-1]


def missed(seen: Counter[str], names: Iterable[str]) -> list[str]:
    """The names that never came up; only the fixed seeds promise them."""
    return [] if SEED or SECONDS or QUICK else [n for n in names if not seen[n]]


def assert_reached(seen: Counter[str], names: Iterable[str]) -> None:
    assert not missed(seen, names), f"never drawn: {missed(seen, names)}"


def ask_table(data: Any, focus: str, seen: Counter[str], spill_dir: Path) -> None:
    query = data.draw(queries(tuple(FAULTS.values()), focus))
    plans = data.draw(ways(query))
    if not plans:
        return
    seen.update([*query.steps, *shapes(query)])
    for way in plans:
        spills = way.budget and not way.frame.startswith("table")
        # The dir of the unlinked spill files changes when one is made.
        os.utime(spill_dir / "spill", (0, 0))
        ext._table_read_counters(True)
        problem = check(query, way, spill_dir)
        assert problem is None, f"{problem}\n\n{script(query.text, way, query.sources)}"
        read = ext._table_read_counters(True)
        spilled = bool(spills) and (spill_dir / "spill").stat().st_mtime_ns != 0
        seen["spilled"] += spilled
        joined = f"joined and spilled on {way.threads} threads"
        if spilled and not seen[joined] and query.text.startswith(".join("):
            os.utime(spill_dir / "spill", (0, 0))
            run(steps_of(query.text)[0], way, query.sources, spill_dir)
            seen[joined] += (spill_dir / "spill").stat().st_mtime_ns != 0
        seen["index skipped chunks"] += way.frame == "table" and read["chunks_skipped"] > 0
        seen.update([way.frame, way.run, f"{way.threads} threads"])
    if query.seen["float group sum"] and not query.sources["T"].raw:
        way = Way("chunks")
        problem = check_bits(query, way, spill_dir)
        assert problem is None, f"{problem}\n\n{script(query.text, way, query.sources)}"
        seen["bits"] += 1
    seen.update(query.seen)
    source = query.sources["T"]
    if source.raw:
        return
    name = data.draw(st.sampled_from(source.table.named("double", "int64", "uint64", "string")))
    kind, column = source.table.types[name], source.table.cols[name]
    numeric = kind != "string"
    op = data.draw(st.sampled_from([*SERIES] if numeric else ["n_unique", "mode"]))
    form = data.draw(st.sampled_from(["flat", "chunks", "narrow", "view"]))
    problem = check_series(source, name, op, form, spill_dir)
    assert problem is None, f"{problem}\n\n{script('', Way(form), {'T': source})}\n{name} {op}"
    seen[f"close {op}"] += are_close(column)


def test_random_queries(spill_dir: Path) -> None:
    seen: Counter[str] = Counter()

    search(
        lambda data, focus: ask_table(data, focus, seen, spill_dir),
        BAG + ["joined", "close", "changing"] * 5,
        7 if QUICK else 20,
        seen,
        [*STEPS, *AGGS, *SCANS, *ROLLS, *ARROW, *(f"form {f}" for f in FORMS), *FRAMES]
        + ["table", "table, no index", "eager", "stream", "1 threads", "2 threads", "16 threads"]
        + ["empty block", "one-row block", "many small blocks"]
        + ["null block", "null block first", "null block last"]
        + [f"joined, then {step}" for step in PLACES]
        + [*TRACES, *(f"form {change}" for change in CHANGES)]
        + [f"joined and spilled on {n} threads" for n in (1, 2, 16)]
        + [
            "asof of two types",
            "spilled",
            "index skipped chunks",
            "bits",
            "close group keys",
            "close join keys",
        ]
        + [f"close {op}" for op in (*SERIES, "argmax", "argmin", "approx_topk")]
        + [f"close {op}" for op in ("list_sorted", "list_by", "set_union")],
    )


def meets(query: TraceQuery, way: TraceWay) -> bool:
    """Whether ``query`` shows a known fault on ``way``."""
    use = query.use.on(way, query.frame)
    return any(f.hits(use) for f in FIELD_FAULTS.values())


def ask_trace(data: Any, theme: str, seen: Counter[str], spill_dir: Path) -> None:
    made_by = {"": trace_queries, "lists": list_queries}.get(theme)
    query = data.draw(made_by() if made_by else field_queries(theme))
    seen["some rows"] += bool(query.kept)
    for route in ("duql", "frame", "scan"):
        if route != "duql" and not query.frame:
            continue
        if route == "scan" and (len(query.files) > 1 or query.source == "all"):
            continue
        if route == "scan" and not str(query.frame).startswith(".lazy()"):
            continue  # the steps of a viewer
        threads, batch = (
            data.draw(st.sampled_from([1, 2, 16])),
            data.draw(st.sampled_from([0, 1])),
        )
        late = states_of(query)[3:]
        more = [data.draw(st.sampled_from(late))] if late else []
        for state in ("fresh", data.draw(st.sampled_from(["warm", "indexed"])), *more):
            way = TraceWay(route, state, threads, batch)
            if meets(query, way):
                continue
            with tempfile.TemporaryDirectory(dir=spill_dir) as folder:
                try:
                    got = run_trace(query, way, Path(folder))
                    keyed = query.keyed and route == "duql"
                    problem = judge_trace(query, got, keyed)
                    viewed = query.source == "data" and not meets(query, TraceWay("frame"))
                    if state == "indexed" and route == "duql" and viewed:
                        files = sorted(map(str, Path(folder).glob("part*")))
                        trace = TraceViewer(files, index_dir=f"{folder}/index")
                        frame, counts = trace.filter(query.where)._collect_counted()
                        assert frame.height == len(query.kept), "the View filter"
                        seen["index skipped chunks"] += counts["chunks_skipped"] > 0
                except Exception as e:
                    problem = f"{type(e).__name__}: {e}"
            assert problem is None, f"{problem}\n\n{trace_script(query, way)}"
            seen.update([route, state, *query.use.marks])


def test_random_trace_queries(spill_dir: Path) -> None:
    seen: Counter[str] = Counter()

    ways = ["duql", "frame", "scan", "fresh", "warm", "indexed", "grown", "grown, scanned"]
    odd = ["ordinary", *ODD["string"], *ODD["int"], "beside an arg"]
    search(
        lambda data, theme: ask_trace(data, theme, seen, spill_dir),
        ["", "built-in", "made", "", "lists", "built-in", "metadata", "dotted", "lists"] * 5,
        4 if QUICK else 12,
        seen,
        [*ways, "beside", "some rows", "index skipped chunks", *ORDINARY, *odd]
        + [
            *LIST_TESTS,
            *LISTS,
            *ELEMENTS,
            "not",
            "in the scan",
            "after the scan",
            "after a select",
            "io_cat",
            "acc_pat",
            "ph",
            "made",
            "metadata",
            "other ph",
            "dotted",
            "rows",
            "late",
            "sort",
            "group",
        ],
    )


def trace_script(query: TraceQuery, way: TraceWay) -> str:
    keyed = query.keyed and way.route == "duql"
    return (
        "import tempfile\nfrom tests.python.random_queries_common import *\n"
        f"query = TraceQuery({query.files!r}, {query.duql!r}, {query.where!r}, {query.frame!r}, "
        f"{query.rows!r}, {query.names!r}, {query.kept!r}, {query.types!r}, {query.source!r})\n"
        f"got = run_trace(query, {way!r}, Path(tempfile.mkdtemp()))\n"
        f"print(got, judge_trace(query, got, {keyed}))"
    )


REFUSED: dict[str, tuple[str, type[Exception], str]] = {
    "a sort by a list": (".sort('l')", DFTUtilsValueError, "column l has no order"),
    "a sum of text": (
        ".group_by(['r']).agg(col('t').sum().alias('s'))",
        DFTUtilsValueError,
        "'s' reduces a String column",
    ),
    "an unknown column": (".filter(col('nope') > 1)", KeyError, "^'nope'$"),
    "an unknown key": (
        ".group_by(['nope']).agg(col('r').sum().alias('s'))",
        KeyError,
        "^'nope'$",
    ),
    "a join on two types": (
        ".join(O, on=['r'], how='inner')",
        DFTUtilsValueError,
        "'r' is int64 on the left but 'r' is string",
    ),
    "a concat of two types": (
        ".concat(O.select('r', 't', 'l'))",
        DFTUtilsValueError,
        "column 'r' type differs",
    ),
}


@pytest.mark.parametrize("what", REFUSED)
def test_every_way_refuses_with_one_error(what: str, spill_dir: Path) -> None:
    text, error, words = REFUSED[what]
    table = pa.table({"r": [1, 2, 3], "t": ["a", "a", None], "l": [[1], [], None]})
    names = {
        "T": DataFrame.from_arrow(table).lazy(),
        "O": lazy(r=["1", "2"], t=["a", "b"], l=[[1], [2]]),
        "col": col,
    }
    for budget, batch, threads in ((0, 0, 1), (0, 1, 2), (1, 0, 1), (1, 1, 8)):
        Runtime(threads=threads)
        with pytest.raises(error, match=words):
            eval(f"T.memory_budget({budget}){text}", names).collect(batch)


def table(kind: str, *values: Any, order: int = 2) -> Table:
    return Table(
        {"r": "int64", "v": kind}, {"r": [*range(len(values))], "v": [*values]}, ("r",), order
    )


def exactly(want: Table) -> Table:
    """The answer with every cell at the value the model names."""
    cols = {n: [v.value if isinstance(v, Near) else v for v in c] for n, c in want.cols.items()}
    return Table(want.types, cols)


@pytest.mark.parametrize(
    ("want", "got", "why"),
    [
        (table("int64", 2**53), table("int64", 2**53 + 1), "column 'v'"),
        (table("double", None), table("double", NAN), "column 'v'"),
        (table("double", NAN), table("double", None), "column 'v'"),
        (table("double", 0.0), table("double", -0.0), "column 'v'"),
        (table("int64", 1), table("double", 1.0), "types"),
        (table("int64", 1), table("int64", 1.0), "column 'v'"),
        (table("bool", True), table("bool", 1), "column 'v'"),
        (table("int64", 1, 2), table("int64", 1), "rows"),
        (table("int64", 1, 2), table("int64", 2, 1), "column 'v'"),
        (
            table("list<item: int64>", [1, None]),
            table("list<item: int64>", [None, 1]),
            "column 'v'",
        ),
        (table("double", Near(1.0, 1e-9)), table("double", 1.1), "column 'v'"),
        (table("double", Near(1.0, 1e-9)), table("double", NAN), "column 'v'"),
        (table("double", Near(NAN, 0.0)), table("double", 1.0), "column 'v'"),
        (table("double", Near(1.0, 1e-9)), table("double", None), "column 'v'"),
        (table("double", Near(1.0, 1e-9)), table("double", INF), "column 'v'"),
        (table("double", Near(INF, 0.0)), table("double", 1.0), "column 'v'"),
        (table("double", Near(INF, 0.0)), table("double", LARGEST), "column 'v'"),
        (table("double", Near(LARGEST, 1.0)), table("double", -INF), "column 'v'"),
    ],
)
def test_the_judge_sees_a_wrong_answer(want: Table, got: Table, why: str) -> None:
    assert (judge(want, got, True) or "").startswith(why)
    assert (judge(want, got, False) or "").startswith(why)
    assert judge(want, exactly(want), True) is None


def test_the_judge_reads_the_order_only_when_it_is_promised() -> None:
    want = table("int64", 5, 6, 6)
    turned = Table(want.types, {n: c[::-1] for n, c in want.cols.items()})
    assert judge(want, turned, True) is not None
    assert judge(want, turned, False) is None


def test_the_judge_sees_swapped_columns_and_a_repeated_row() -> None:
    want = Table({"a": "int64", "b": "int64"}, {"a": [1, 2], "b": [3, 4]})
    assert judge(want, Table(want.types, {"a": [3, 4], "b": [1, 2]}), False) is not None
    assert judge(want, Table({"b": "int64", "a": "int64"}, want.cols), False) is not None
    assert judge(want, Table(want.types, {"a": [1, 1], "b": [3, 3]}), False) is not None


@pytest.mark.valgrind
def test_the_model_is_not_the_engine(spill_dir: Path) -> None:
    """The planted answer of a query is refused, so the runs above can fail."""
    source = Query(lambda *_: None, table("int64", 1, 2), {})
    source.table = table("int64", 1, 3)
    source.sources = {"T": Source(table("int64", 1, 2), (1, 1), {"r": "plain", "v": "plain"})}
    assert "want 3, got 2" in (check(source, Way(), spill_dir) or "")


def test_the_judge_takes_an_infinity_only_at_the_largest_double() -> None:
    got = table("double", INF)
    assert judge(table("double", Near(LARGEST, 1e290)), got, True) is None
    assert judge(table("double", Near(LARGEST / 2, 1e290)), got, True) is not None


def answer(step: str, start: Table, *drawn: Any) -> Table:
    """The answer the model gives when ``step`` draws ``drawn``."""
    left = iter(drawn)
    sources = {"T": Source(start, (start.rows,), {})}
    after = STEPS[step](Query(lambda _: next(left), start, sources))[1]
    assert next(left, None) is None, "a draw was left over"
    return after


def refuses(want: Table, column: str, row: int, wrong: Any) -> bool:
    """Whether ``wrong`` in one cell fails, where the wanted values pass."""
    got = exactly(want)
    assert judge(want, got, True) is None
    got.cols[column][row] = wrong
    return judge(want, got, True) is not None


@pytest.mark.parametrize("last", [LARGEST, 1e300, INF, NAN])
def test_the_slack_of_a_frame_comes_from_its_own_values(last: float) -> None:
    start = table("double", 0.5, 0.1, last)
    running = answer("window", start, [], ["r"], 1, "running", None, 0, "sum", "v")
    assert refuses(running, "w0", 1, 0.7)
    sliding = answer("window", start, [], ["r"], 1, "frame", 0, 0, "sum", "v")
    assert refuses(sliding, "w0", 1, 0.2)


def test_the_mean_of_an_integer_frame_has_no_slack_from_other_rows() -> None:
    start = table("int64", 1, 2**62)
    want = answer("window", start, [], ["r"], 1, "frame", 0, 0, "mean", "v")
    assert refuses(want, "w0", 0, 2.0)


def test_a_number_of_a_trace_may_change_its_type_but_not_its_value() -> None:
    want = Table({"v": "double", "u": LIST}, {"v": [1.0, None], "u": [[2**63], [5]]})
    want.types["u"] = LIST.replace("int64", "uint64")
    want.mixed = frozenset("vu")
    for low, ok in ((1, True), (0, False)):
        got = Table({"v": "int64", "u": LIST}, {"v": [low, None], "u": [[2**63], [5]]})
        widen(want, got)
        assert (judge(want, got, True) is None) == ok
    got = Table({"v": "string", "u": LIST}, {"v": ["1", None], "u": [[2**63], [5]]})
    widen(want, got)
    assert judge(want, got, True)
    cast = want.plus("c", "double", [1.0, None], reads("col('v').cast('float64')", want.mixed))
    got = Table({**want.types, "c": "int64"}, {**want.cols, "c": [1, None]})
    widen(cast, got)
    assert judge(cast, got, True)  # a cast says the type


def test_rows_that_tie_on_their_exact_columns_match_in_any_order() -> None:
    types = {"k": "int64", "g": "string"}
    want = Table(types, {"k": [1, 1, 1], "g": [OneOf(frozenset(x)) for x in ({3, 5}, {3}, {7})]})
    assert judge(want, Table(types, {"k": [1, 1, 1], "g": ["3", "7", "5"]}), False) is None
    assert judge(want, Table(types, {"k": [1, 1, 1], "g": ["3", "7", "5"]}), True)
    assert judge(want, Table(types, {"k": [1, 1, 1], "g": ["5", "7", "5"]}), False)


def test_close_doubles_are_not_one_value() -> None:
    values = 0.1, 0.1 + 2**-56, 0.1, None
    start = Table({"r": "int64", "v": "double"}, {"r": [0, 1, 2, 3], "v": [*values]}, ("r",))
    (tally,) = answer("group_by", start, ["approx_topk"], [], False, "v").cols["g0"]
    right = [{"value": "0.1", "count": 2}, {"value": "0.10000000000000002", "count": 1}]
    assert same_cell(tally, right)
    assert not same_cell(tally, right[::-1])
    assert not same_cell(tally, [{"value": "0.1", "count": 3}])
    (texts,) = answer("group_by", start, ["list_sorted"], [], False, "v").cols["g0"]
    assert same_cell(texts, ["0.100000", "0.10000000000000002", "0.1"])
    assert not same_cell(texts, ["0.1", "0.1", "0.1"])
    (top,) = answer("group_by", start, ["argmax"], [], False, "v").cols["g0"]
    assert same_cell(top, "1") and not same_cell(top, "0") and not same_cell(top, None)
    (low,) = answer("group_by", start, ["argmin"], [], False, "v").cols["g0"]
    assert same_cell(low, "0") and same_cell(low, "2") and not same_cell(low, "1")


def test_a_sum_of_whole_doubles_is_exact() -> None:
    want = answer("group_by", table("double", 2.0, 3.0), ["sum"], [], False, "v")
    assert refuses(want, "g0", 0, 5.000000000000001)
    want = answer("group_by", table("double", 2.0**60), ["sum"], [], False, "v")
    assert refuses(want, "g0", 0, 2.0**60 + 2**8)
    want = answer("group_by", table("double", 2.5, 3.1), ["sum"], [], False, "v")
    assert not refuses(want, "g0", 0, 5.600000000000001)


@pytest.mark.parametrize(
    ("values", "slack"),
    [
        ([2.0**63, 0.0], False),
        ([0.5, 0.25, -3.0], False),
        ([2.0**51, 0.5], False),
        ([2.0**53, 0.5], True),
        ([2.0**53, 1.0, -(2.0**53)], True),
        ([0.1, 0.2], True),
    ],
)
def test_a_sum_has_slack_only_where_doubles_round(values: list[float], slack: bool) -> None:
    assert isinstance(float_sum(values), Near) == slack


def test_the_variance_of_equal_values_is_zero() -> None:
    want = answer("group_by", table("double", 0.1, 0.1, 0.1), ["var"], [], False, "v")
    assert refuses(want, "g0", 0, 1e-34)


def test_the_variance_of_close_values_has_the_slack_of_their_rounding() -> None:
    want = answer("group_by", table("int64", 2**53, 2**53 + 1), ["var"], [], False, "v")
    assert refuses(want, "g0", 0, 1e12)
    assert refuses(want, "g0", 0, 50.0)
    assert not refuses(want, "g0", 0, 0.0)  # 2**53 + 1 rounds to 2**53
    want = answer("group_by", table("double", 1.0, 1.5), ["var"], [], False, "v")
    assert refuses(want, "g0", 0, 0.125 + 1e-10)


def test_an_unpivot_keeps_the_order_of_each_value_column() -> None:
    start = Table({"a": "int64", "b": "int64"}, {"a": [1, 2], "b": [3, 4]})
    want = answer("unpivot", start, "int64", ["a", "b"])
    pairs = {"mixed": [("a", 1), ("b", 3), ("a", 2), ("b", 4)]}
    pairs["turned"] = [("a", 2), ("a", 1), ("b", 3), ("b", 4)]
    got = {
        n: Table(want.types, {"variable": [v for v, _ in p], "value": [v for _, v in p]})
        for n, p in pairs.items()
    }
    assert judge(want, got["mixed"], False) is None
    assert judge(want, got["turned"], False) is not None


@pytest.mark.parametrize(
    ("types", "row", "why"),
    [
        ({"args.a": "double", "n": "int64", "s": "int64"}, (2.0**53, 1, 0), "types: want 'args.a'"),
        ({"args.a": "int64", "n": "double", "s": "int64"}, (2**53 + 1, 1.0, 0), "types: want 'n'"),
        ({"args.a": "int64", "n": "int64", "s": "int64"}, (2**53, 1, 0), "column 'args.a'"),
        ({}, (), "columns"),
    ],
)
def test_the_judge_of_a_trace_reads_the_types(types: dict[str, str], row: Any, why: str) -> None:
    events = [[[{"args": {"r": 0, "a": 2**53 + 1}}]]]
    names = ("args.a", "n", "s")
    query = TraceQuery(events, "", "", None, [(2**53 + 1, 1, 0)], names, [0])
    got = Table(types, {n: [v] for n, v in zip(types, row)})
    assert (judge_trace(query, got) or "").startswith(why)
    nothing = TraceQuery(events, "", "", None, [], names, [])
    assert judge_trace(nothing, Table({}, {})) is not None
    whole = TraceQuery(events, "", "", None, [(0, None)], ("n", "s"), [])
    got = Table({"n": "int64", "s": "double"}, {"n": [0], "s": [None]})
    assert (judge_trace(whole, got) or "").startswith("types: want 's'")
    mixed = replace(nothing, files=[[[{"args": {"r": 0, "a": "x"}}, {"args": {"r": 1, "a": 5}}]]])
    part = Table({"args.a": "string", "n": "int64", "s": "int64"}, {"args.a": [], "n": [], "s": []})
    assert (judge_trace(mixed, part) or "").startswith("types: want 'args.a'")


def test_a_refusal_past_the_budget_is_taken_only_after_a_pivot() -> None:
    error = "sort_by i: its input is 9 bytes, past the memory budget of 1 byte, and this op"
    assert refused_after_pivot(".pivot('i', 'k', 'v', 'sum').sort('i')", error)
    assert not refused_after_pivot(".sort('i').pivot('i', 'k', 'v', 'sum')", error)
    assert not refused_after_pivot(".sort('i').pivot('i', 'k', 'v', 'sum').head(1)", error)
    assert not refused_after_pivot(".sort('i').pivot('i', 'k', 'v', 'sum').sort('x')", error)
    error = error.replace("sort_by i", "topk i")
    assert refused_after_pivot(".pivot('i', 'k', 'v', 'sum').top_k(3, by='i')", error)


@pytest.mark.valgrind
def test_an_eager_row_index_or_join_drops_the_index_of_a_pivot() -> None:
    """``tail`` gives a frame an index, so its pivot is indexed by the key."""
    start = frame(i=[1, 2], on=["x", "x"], v=[5, 6])
    assert cells(wide(start).with_row_index("n")) == {
        "n": ["0", "1"],
        "i": ["1", "2"],
        "x": ["5", "6"],
    }
    assert cells(wide(start.tail(1)).with_row_index("n")) == {"n": ["0"], "x": ["6"]}
    assert list(cells(wide(start.tail(2)).with_row_index("n"))) == ["n", "i", "x"]
    other = frame(x=[6], w=[7])
    assert cells(wide(start).join(other, on=["x"])) == {"i": ["2"], "x": ["6"], "w": ["7"]}
    assert cells(wide(start.tail(1)).join(other, on=["x"])) == {"x": ["6"], "w": ["7"]}


class StillWrong(Exception):
    """The engine has the known fault, as the table describes it."""


@pytest.mark.parametrize("name", [*FAULTS, *FIELD_FAULTS])
@pytest.mark.xfail(strict=True, raises=StillWrong)
def test_known_fault(name: str, spill_dir: Path) -> None:
    """When one passes, delete it from its table, so that the random queries meet it again."""
    fault = (FAULTS | FIELD_FAULTS)[name]
    try:
        got = fault.repro(spill_dir)
    except (DFTUtilsError, KeyError, ValueError) as e:
        got = f"{type(e).__name__}: {e}"
    if got != fault.right:
        assert fault.gives in str(got), "wrong in another way than the table says"
        raise StillWrong(f"{fault.what}: {got}")
