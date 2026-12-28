# SPDX-License-Identifier: MIT
"""An arg whose values change type inside a trace. Each block of a scan has the
type of its own rows, and a query finds equal keys by value, so it gives the
right rows or an error that names the column at any memory budget."""

import gzip
import json
import os
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from statistics import median
from typing import Any

import pytest

from dftracer.utils import DataFrame, LazyFrame, col, collect_all
from dftracer.utils.errors import DFTUtilsError
from dftracer.utils.trace import LiveTraceViewer, TraceViewer

from .common import valgrind_scale

# The scan gives each half of a trace in more than one block.
HALF = valgrind_scale(40000, 4)
SMALL = 1 << 20
LARGE = 1 << 34

FORMS: dict[str, Callable[[int], str]] = {
    "int": str,
    "negative": lambda i: str(-1 - i),
    "uint": lambda i: str((1 << 63) + i),
    "float": lambda i: str(i + 0.5 if i % 50 == 0 else float(i)),
    "bool": lambda i: "true" if i % 2 else "false",
    "text": lambda i: '"x%d"' % i if i % 50 == 0 else str(i),
    "digits": lambda i: "9" * 30 + str(i),
}

# The two halves of a trace and the type its joined column has.
KINDS: dict[str, tuple[str, str, str]] = {
    "same": ("int", "int", "INT64"),
    "int-float": ("int", "float", "FLOAT64"),
    "float-int": ("float", "int", "FLOAT64"),
    "bool-float": ("bool", "float", "FLOAT64"),
    "bool-int": ("bool", "int", "INT64"),
    "int-uint": ("int", "uint", "UINT64"),
    "int-text": ("int", "text", "STRING"),
    "int-digits": ("int", "digits", "STRING"),
    "digits": ("digits", "digits", "STRING"),
}


def _write(path: Path, *halves: str | Callable[[int], str], rows: int = HALF) -> None:
    with gzip.open(path, "wt", compresslevel=1) as f:
        f.write("[\n")
        i = 0
        for half in halves:
            text = FORMS[half] if isinstance(half, str) else half
            for j in range(rows):
                f.write(
                    '{"id":%d,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":%d,"dur":3,'
                    '"ph":"X","args":{"k":%s,"v":%d}}\n' % (i, 1000 + i * 5, text(j), i % 3)
                )
                i += 1


def _index(path: Path, index: Path) -> None:
    TraceViewer(str(path), index_dir=str(index)).select("args.k").collect()


def _value(kind: str, text: str) -> Any:
    """The cell the column of `kind` holds for the JSON value `text`."""
    if KINDS[kind][2] == "STRING":
        # An integer past UINT64_MAX is text.
        big = text[0] == "9" and len(text) > 20
        return '"%s"' % text if big and kind != "digits" else text
    value = json.loads(text)
    return float(value) if KINDS[kind][2] == "FLOAT64" else int(value)


class Trace:
    def __init__(self, kind: str, folder: Path) -> None:
        self.kind = kind
        self.path = folder / "t.pfw.gz"
        self.index = folder / "idx"
        halves = KINDS[kind][:2]
        _write(self.path, *halves)
        _index(self.path, self.index)
        texts = [FORMS[h](j) for h in halves for j in range(HALF)]
        self.k = [_value(kind, t) for t in texts]

    def viewer(self) -> TraceViewer:
        return TraceViewer(str(self.path), index_dir=str(self.index))

    def lazy(self, budget: int) -> LazyFrame:
        return self.viewer().select("args.k", "args.v").lazy().memory_budget(budget)


@pytest.fixture(scope="module", params=list(KINDS))
def trace(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> Trace:
    return Trace(request.param, tmp_path_factory.mktemp(request.param))


def _columns(frame: DataFrame) -> list[list[Any]]:
    return [column.to_pylist() for column in frame.to_arrow().columns]


def _pairs(frame: DataFrame) -> list[tuple[Any, ...]]:
    return sorted(zip(*_columns(frame), strict=True))


def _same(got: Any, want: Any) -> None:
    """Fails with the first difference: pytest's own diff of long lists takes minutes."""
    got, want = list(got), list(want)
    differ = next((p for p in zip(got, want, strict=False) if p[0] != p[1]), None)
    assert differ is None and len(got) == len(want), (differ, len(got), len(want))


def _same_counts(got: Any, want: Any) -> None:
    _same(sorted(Counter(got).items()), sorted(Counter(want).items()))


def test_the_blocks_join_to_the_type_of_the_column(trace: Trace) -> None:
    viewer = trace.viewer().select("args.k")
    whole = viewer.collect()
    assert whole.schema["args.k"].name == KINDS[trace.kind][2]
    _same_counts(_columns(whole)[0], trace.k)
    blocks = list(viewer.stream(8192))
    assert len(blocks) > 1
    if KINDS[trace.kind][2] != "STRING":
        _same_counts((v for b in blocks for v in _columns(b)[0]), trace.k)


@pytest.mark.parametrize("budget", [SMALL, LARGE])
def test_grouped_and_distinct_rows(trace: Trace, budget: int) -> None:
    lazy = trace.lazy(budget)
    count = col("args.v").count().alias("n")
    keys = Counter(trace.k)
    _same(_pairs(lazy.group_by("args.k").agg(count).collect()), sorted(keys.items()))
    # A view gives its keys as text.
    viewed = trace.viewer().group_by("args.k").agg("count").memory_budget(budget).collect()
    names, counts = _columns(viewed)
    assert (len(set(names)), sum(counts)) == (len(keys), len(trace.k))
    if KINDS[trace.kind][2] != "STRING":
        _same_counts((float(name) for name in names), (float(k) for k in keys))
    two = Counter((k, i % 3) for i, k in enumerate(trace.k))
    by_two = lazy.group_by("args.k", "args.v").agg(count).collect()
    _same(_pairs(by_two), sorted((*key, n) for key, n in two.items()))

    renamed = lazy.rename({"args.k": "k", "args.v": "v"})
    derived = lazy.with_column("z", col("args.v") + 1)
    for plan in (lazy.unique("args.k"), renamed.unique("k"), derived.unique("args.k")):
        _same_counts(_columns(plan.collect())[0], set(keys))


@pytest.mark.parametrize("budget", [SMALL, LARGE])
def test_values_of_a_group(trace: Trace, budget: int) -> None:
    k = col("args.k")
    aggs = [k.first().alias("f"), k.last().alias("l"), k.count().alias("n")]
    number = KINDS[trace.kind][2] != "STRING"
    if number:
        aggs += [k.min().alias("lo"), k.max().alias("hi"), k.median().alias("mid")]
    got = _pairs(trace.lazy(budget).group_by("args.v").agg(*aggs).collect())
    for v, first, last, n, *rest in got:
        values = trace.k[v::3]
        assert (first, last, n) == (values[0], values[-1], len(values))
        if number:
            assert rest[:2] == [min(values), max(values)]
            assert rest[2] == pytest.approx(median(values), rel=1e-15)


@pytest.mark.parametrize("budget", [SMALL, LARGE])
def test_sort_pivot_join_and_window(trace: Trace, budget: int) -> None:
    lazy = trace.lazy(budget).rename({"args.k": "k", "args.v": "v"})
    mixed = trace.kind not in ("same", "digits")

    def right_or_refused(plan: LazyFrame, check: Callable[[list[list[Any]]], None]) -> None:
        """A sort on disk and a join refuse a key column of two types."""
        try:
            rows = _columns(plan.collect())
        except DFTUtilsError as error:
            assert mixed
            assert "column 'k'" in str(error) or "key 'k'" in str(error)
        else:
            check(rows)

    right_or_refused(lazy.select("k").sort("k"), lambda c: _same(c[0], sorted(trace.k)))

    def pivoted(rows: list[list[Any]]) -> None:
        _same_counts(rows[0], set(trace.k))
        assert sum(n or 0 for column in rows[1:] for n in column) == len(trace.k)

    wide = lazy.memory_budget(max(budget, 16 << 20)).with_column("on", col("v"))
    pivoted(_columns(wide.pivot("k", "on", "v", "count").collect()))

    keys = Counter(trace.k)
    counts = lazy.group_by("k").agg(col("v").count().alias("n"))
    right_or_refused(
        lazy.select("k").join(counts, on="k", how="inner"),
        lambda c: _same_counts(zip(*c, strict=True), ((k, keys[k]) for k in trace.k)),
    )

    ranked = lazy.with_columns(col("v").cum_count().over("k").alias("c")).select("k", "c")
    right_or_refused(
        ranked, lambda c: _same_counts(c[1], (i for n in keys.values() for i in range(1, n + 1)))
    )


def _rows_or_guard(run: Callable[[], DataFrame], want: Counter[Any]) -> bool:
    """Whether the query gave its rows; else it has to name the mixed column."""
    try:
        got = _pairs(run())
    except DFTUtilsError as error:
        assert "holds" in str(error) or "change from" in str(error)
        return False
    _same(got, sorted(want.items()))
    return True


def _count_by_k(viewer: TraceViewer, budget: int) -> DataFrame:
    lazy = viewer.select("args.k", "args.v").lazy().memory_budget(budget)
    return lazy.group_by("args.k").agg(col("args.v").count().alias("n")).collect()


@pytest.mark.parametrize("kind", ["int-float", "int-uint", "int-text"])
def test_a_query_with_no_index_is_right_or_refused(tmp_path: Path, kind: str) -> None:
    path = tmp_path / "t.pfw.gz"
    halves = KINDS[kind][:2]
    _write(path, *halves)
    keys = Counter(_value(kind, FORMS[h](j)) for h in halves for j in range(HALF))
    queries: dict[str, Callable[[TraceViewer], DataFrame]] = {
        "group": lambda viewer: _count_by_k(viewer, SMALL),
        "count": lambda viewer: (
            viewer.select("args.k").lazy().select(col("args.k").n_unique().alias("n")).collect()
        ),
    }
    for name, query in queries.items():
        index = str(tmp_path / name)

        def run(query: Any = query, index: str = index) -> DataFrame:
            return query(TraceViewer(str(path), index_dir=index))

        for _ in range(2):
            if name == "group":
                assert _rows_or_guard(run, keys)
                continue
            try:
                count = run().to_dict()["n"][0]
            except DFTUtilsError as error:
                assert "Cast the column to one type" in str(error)
            else:
                assert count == pytest.approx(len(keys), rel=0.1)


@pytest.mark.skipif(os.geteuid() == 0, reason="root writes to a read-only folder")
def test_a_file_that_a_read_only_index_does_not_hold(tmp_path: Path) -> None:
    traces, index = tmp_path / "traces", tmp_path / "idx"
    traces.mkdir()
    _write(traces / "a.pfw.gz", "int")
    _index(traces, index)
    _write(traces / "b.pfw.gz", "float")
    keys = Counter(float(FORMS[h](j)) for h in ("int", "float") for j in range(HALF))
    folders = [Path(root) for root, _, _ in os.walk(index)]
    for folder in folders:
        folder.chmod(0o555)
    try:
        for budget in (LARGE, SMALL):
            viewer = TraceViewer(str(traces), index_dir=str(index))
            _rows_or_guard(lambda v=viewer, b=budget: _count_by_k(v, b), keys)
    finally:
        for folder in folders:
            folder.chmod(0o755)


@pytest.mark.parametrize("budget", [SMALL, LARGE])
def test_a_live_view_that_grows_from_int_to_float(tmp_path: Path, budget: int) -> None:
    path, more = tmp_path / "t.pfw.gz", tmp_path / "more.pfw.gz"
    _write(path, "int")
    live = LiveTraceViewer(str(path), index_dir=str(tmp_path / "idx"))
    ints = Counter(range(HALF))
    before = live.snapshot()
    _same(_pairs(_count_by_k(before, budget)), sorted(ints.items()))
    _write(more, "float")
    with path.open("ab") as f:
        f.write(more.read_bytes())
    both = Counter(float(FORMS[h](j)) for h in ("int", "float") for j in range(HALF))
    _same(_pairs(_count_by_k(live.snapshot(), budget)), sorted(both.items()))


@pytest.mark.parametrize("budget", [SMALL, LARGE])
def test_a_trace_written_again_with_another_type(tmp_path: Path, budget: int) -> None:
    path, index = tmp_path / "t.pfw.gz", tmp_path / "idx"
    _write(path, "int")
    _index(path, index)
    _write(path, "int", "float")
    keys = Counter(float(FORMS[h](j)) for h in ("int", "float") for j in range(HALF))

    def run() -> DataFrame:
        return _count_by_k(TraceViewer(str(path), index_dir=str(index)), budget)

    _rows_or_guard(run, keys)
    assert _rows_or_guard(run, keys)


@pytest.mark.parametrize("budget", [SMALL, LARGE])
def test_negative_integers_beside_ids_past_int64(tmp_path: Path, budget: int) -> None:
    _write(tmp_path / "a.pfw.gz", "negative")
    _write(tmp_path / "b.pfw.gz", "uint")
    floats = Counter(float(FORMS[h](j)) for h in ("negative", "uint") for j in range(HALF))
    _index(tmp_path, tmp_path / "idx")

    def lazy() -> LazyFrame:
        viewer = TraceViewer(str(tmp_path), index_dir=str(tmp_path / "idx"))
        return viewer.select("args.k", "args.v").lazy().memory_budget(budget)

    plain = _columns(lazy().select("args.k").collect())[0]
    _same_counts((float(v) for v in plain), floats.elements())
    try:
        total = lazy().select(col("args.k").n_unique().alias("n")).collect().to_dict()["n"][0]
    except DFTUtilsError as error:
        assert "change from integers to floats" in str(error)
    else:
        assert total == pytest.approx(len(floats), rel=0.1)
    count = col("args.v").count().alias("n")
    _rows_or_guard(lambda: lazy().group_by("args.k").agg(count).collect(), floats)
    try:
        rows = _columns(lazy().select("args.k").unique("args.k").collect())[0]
    except DFTUtilsError as error:
        assert "args.k" in str(error)
    else:
        _same_counts((float(v) for v in rows), set(floats))


@pytest.mark.parametrize("budget", [SMALL, LARGE])
def test_a_number_has_one_text_beside_text(tmp_path: Path, budget: int) -> None:
    halves = ("int", "float", "text")
    _write(tmp_path / "t.pfw.gz", *halves)
    _index(tmp_path / "t.pfw.gz", tmp_path / "idx")
    # A float with no fraction has the text of its integer.
    texts = [FORMS[h](j).removesuffix(".0") for h in halves for j in range(HALF)]

    viewer = TraceViewer(str(tmp_path / "t.pfw.gz"), index_dir=str(tmp_path / "idx"))
    _same(_pairs(_count_by_k(viewer, budget)), sorted(Counter(texts).items()))
    k = col("args.k")
    lazy = viewer.select("args.k", "args.v").lazy().memory_budget(budget)
    for v, first, last in _pairs(
        lazy.group_by("args.v").agg(k.first().alias("f"), k.last().alias("l")).collect()
    ):
        values = [t for i, t in enumerate(texts) if i % 3 == v]
        assert (first, last) == (values[0], values[-1])


def test_a_block_of_one_value_gives_what_a_mixed_block_gives(tmp_path: Path) -> None:
    values = ["1", "2.0", '"a"', "1e3", "2.50", "-0.0", "1e400", "-1e400", "1e22", "1e-7", "-5"]
    seen = []
    for name, repeats in ("mixed", 1), ("apart", HALF):
        path = tmp_path / f"{name}.pfw.gz"
        _write(path, lambda i, n=repeats: values[i // n], rows=len(values) * repeats)
        _index(path, tmp_path / name)
        viewer = TraceViewer(str(path), index_dir=str(tmp_path / name))
        seen.append(sorted(set(_columns(viewer.select("args.k").collect())[0])))
    assert seen[0] == seen[1]


def test_plans_that_share_a_scan_keep_the_type(trace: Trace) -> None:
    frames = collect_all([trace.lazy(LARGE), trace.lazy(LARGE).select("args.k")])
    for frame in frames:
        assert frame.schema["args.k"].name == KINDS[trace.kind][2]
        _same_counts(_columns(frame)[0], trace.k)


def _small(folder: Path, *rows: str) -> Callable[[], TraceViewer]:
    """A viewer of a trace with one event for each args object, or for each
    pair of a top-level member and an args object."""
    path = folder / "t.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for i, row in enumerate(rows):
            top, args = row.split("|") if "|" in row else ("", row)
            f.write(
                '{"id":%d,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":%d,"dur":3,"ph":"X",'
                '%s"args":%s}\n' % (i, 1000 + i, top, args)
            )
    _index(path, folder / "idx")
    return lambda: TraceViewer(str(path), index_dir=str(folder / "idx"))


NEAR = [9007199254740992, 9007199254740993]


def test_a_dropped_float_rounds_no_id(tmp_path: Path) -> None:
    view = _small(
        tmp_path, *('{"b":%d,"k":%d}' % (n, k) for k, n in enumerate(NEAR)), '{"b":0.5,"k":3}'
    )
    kept = view().filter("args.k < 3").select("args.b")
    plan = kept.lazy()
    count = col("args.b").count().alias("n")
    assert _columns(kept.collect()) == [NEAR]
    assert _columns(plan.sort("args.b").collect()) == [NEAR]
    assert sorted(_columns(plan.unique("args.b").collect())[0]) == NEAR
    assert _pairs(plan.group_by("args.b").agg(count).collect()) == [(n, 1) for n in NEAR]


def test_a_top_level_member_does_not_type_an_arg(tmp_path: Path) -> None:
    view = _small(tmp_path, *('"b":0.5,|{"b":%d}' % n for n in NEAR))
    assert _columns(view().select("args.b").collect()) == [NEAR]
    assert _columns(view().select("args.b").lazy().unique("args.b").collect()) == [NEAR]


def test_a_dropped_integer_past_64_bits_makes_no_text(tmp_path: Path) -> None:
    past = "9" * 30
    view = _small(tmp_path, '{"b":10,"k":1}', '{"b":2,"k":2}', '{"b":%s,"k":3}' % past)
    kept = view().filter("args.k < 3").select("args.b")
    assert _columns(kept.lazy().sort("args.b").collect()) == [[2, 10]]
    alone = view().filter("args.k == 3").select("args.b")
    assert _columns(alone.collect()) == [[past]]


def _strict(cell: str) -> Any:
    def refuse(name: str) -> None:
        raise ValueError(f"{name} is not JSON")

    return json.loads(cell, parse_constant=refuse)


@pytest.mark.parametrize("budget", [SMALL, LARGE])
def test_a_number_past_every_double_is_a_json_cell(tmp_path: Path, budget: int) -> None:
    half = 3000
    values = ["1e400", "-1e400", "2.5"], ['"a"', "1e400", "7"]
    path = tmp_path / "t.pfw.gz"
    _write(path, *(lambda i, v=v: v[i % 3] for v in values), rows=half)
    _index(path, tmp_path / "idx")
    lazy = (
        TraceViewer(str(path), index_dir=str(tmp_path / "idx"))
        .select("name", "cat", "pid", "tid", "ts", "ph", "dur", "args.k")
        .lazy()
        .memory_budget(budget)
    )
    want = Counter(json.loads(v) for part in values for v in part * (half // 3))

    out = tmp_path / "out.pfw"
    lazy.sink_trace(out)
    events = [_strict(line) for line in out.read_text().splitlines() if line.startswith("{")]
    cells = [e["args"]["k"] for e in events if "k" in e.get("args", {})]
    assert Counter(_strict(c) if isinstance(c, str) else c for c in cells) == want

    count = col("args.k").count().alias("n")
    for frame in (lazy.collect(), lazy.group_by("args.k").agg(count).collect()):
        texts = frame.select("args.k").to_arrow().columns[0].to_pylist()
        assert {_strict(text) for text in texts} == set(want)
    _same(
        sorted(
            (repr(_strict(k)), n) for k, n in _pairs(lazy.group_by("args.k").agg(count).collect())
        ),
        sorted((repr(k), n) for k, n in want.items()),
    )
