#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""An answer with no rows has the columns and the types of the same query with
rows: in memory, in batches and in a budget, and for a trace also when no scan
has read the file before."""

import gzip
import json
from pathlib import Path
from typing import Any, Callable

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, Series, col, collect_all, scan_file  # noqa: E402
from dftracer.utils.errors import DFTUtilsValueError  # noqa: E402
from dftracer.utils.trace import TraceViewer  # noqa: E402

RUNS: dict[str, Callable[[Any], DataFrame]] = {
    "whole": lambda plan: plan.collect(),
    "batches": lambda plan: plan.collect(1),
    "budget": lambda plan: plan.memory_budget(1 << 20).collect(),
}


def _types(frame: DataFrame) -> dict[str, str]:
    kinds = zip(frame.columns, frame.to_arrow().schema.types)
    return {name: str(kind).replace("string_view", "string") for name, kind in kinds}


def _rows() -> DataFrame:
    return DataFrame.from_arrow(
        pa.table({"k": [1, 1, 2], "v": [1, 2, 3], "x": [1.5, 2.5, 3.5], "s": ["a", "b", "c"]})
    )


def _other() -> DataFrame:
    return DataFrame({"k": [1, 2], "z": [7, 8]})


FRAME_QUERIES: dict[str, Callable[[Any, Any], Any]] = {
    "window": lambda q, _: q.window(["k"], ["v"], [("lag", "v", 1, "w"), ("row_number", "n")]),
    "over": lambda q, _: q.with_column("o", col("v").sum().over(["k"])),
    "asof": lambda q, other: q.asof(other, on="k"),
    "group": lambda q, _: q.group_by(["k"], dropna=False).agg(col("v").sum().alias("t")),
    "group by text": lambda q, _: q.group_by(["s"]).agg(col("x").max(), col("v").sum()),
    "group of nothing": lambda q, _: q.group_by([]).agg(col("v").sum().alias("t")),
    "join": lambda q, other: q.join(other, on=["k"]),
    "left join": lambda q, other: q.join(other, on=["k"], how="left"),
    "semi join": lambda q, other: q.join(other, on=["k"], how="semi"),
    "unpivot": lambda q, _: q.unpivot(["k"], ["v"]),
    "concat": lambda q, _: q.concat(q),
    "sort": lambda q, _: q.sort("x"),
    "top": lambda q, _: q.top_k(2, by="v"),
    "unique": lambda q, _: q.unique("k"),
    "transform": lambda q, _: q.group_by(["k"]).cumsum(),
}


@pytest.mark.parametrize("run", RUNS)
@pytest.mark.parametrize("name", FRAME_QUERIES)
def test_a_query_over_no_rows_keeps_its_columns_and_types(name: str, run: str) -> None:
    query = FRAME_QUERIES[name]
    rows, other = _rows(), _other()
    want = _types(query(rows, other))
    none = col("k") > 9
    assert _types(query(rows.filter(none), other)) == want
    assert _types(RUNS[run](query(rows.lazy().filter(none), other.lazy()))) == want


# An asof names its right columns with no type until it has run.
AFTER_ASOF: dict[str, Callable[[Any], Any]] = {
    "pivot": lambda q: q.pivot("z", "s", "v", "first").select("z"),
    "group": lambda q: q.group_by(["z"], dropna=False).agg(col("v").sum().alias("t")),
    "group and pivot": lambda q: (
        q.group_by(["z", "v"]).agg(col("x").sum().alias("t")).pivot("z", "v", "t", "first")
    ).select("z"),
    "unique": lambda q: q.unique("z"),
    "sort": lambda q: q.sort("z"),
    "over": lambda q: q.with_column("o", col("z").sum().over(["k"])),
    "window": lambda q: q.window(["z"], ["v"], [("lag", "z", 1, "w")]),
    "top": lambda q: q.top_k(2, by="z"),
    "join": lambda q: q.join(DataFrame({"z": [7], "y": [0.5]}).lazy(), on=["z"], how="left"),
}


@pytest.mark.parametrize("run", RUNS)
@pytest.mark.parametrize("name", AFTER_ASOF)
def test_a_step_after_an_asof_of_no_rows_knows_the_types(name: str, run: str) -> None:
    query, other = AFTER_ASOF[name], _other().lazy()
    want = _types(query(_rows().lazy().asof(other, on="k")).collect())
    none = _rows().lazy().filter(col("k") > 9).asof(other, on="k")
    assert _types(RUNS[run](query(none))) == want


@pytest.mark.parametrize("pick", ["head", "tail", "nth"])
@pytest.mark.parametrize("by", ["i", "x"])
def test_a_pick_of_no_row_finds_the_index_of_a_pivot(pick: str, by: str) -> None:
    start = DataFrame({"i": [1, 2, 3], "on": ["x", "x", "x"], "v": [5, 6, 7]})
    wide = start.tail(2).pivot("i", "on", "v", "sum")
    assert wide.index_names() == ["i"]

    def picked(frame: DataFrame) -> DataFrame:
        return getattr(frame.group_by([by], dropna=False), pick)(1)

    none = picked(wide.head(0))
    assert (none.index_names(), _types(none)) == (["i"], _types(picked(wide)))
    bare = start.tail(0).pivot("i", "on", "v", "sum").group_by(["i"], dropna=False)
    assert getattr(bare, pick)(1).index_names() == ["i"]


def _trace(folder: Path, scanned: bool) -> str:
    path = folder / "a.pfw.gz"
    lines = b""
    for r in range(3):
        args = {"r": r, "i": r, "a": r + 0.5, "t": "x", "l": [r]}
        event = {"name": "read", "cat": "POSIX", "ph": "X", "pid": 1, "tid": 1}
        event.update({"id": r, "ts": r, "dur": 1, "args": args})
        lines += json.dumps(event).encode() + b"\n"
    path.write_bytes(gzip.compress(lines))
    if scanned:
        TraceViewer(str(path)).collect()
    return str(path)


# The queries keep the rows of a filter for FILTER.
DUQL_QUERIES = {
    "select": "FILTER | select args.a, args.i, args.t",
    "every column": "FILTER",
    "sort": "FILTER | sort args.a",
    "group": "FILTER | group args.a { s = sum(args.r) }",
    "group by text": "FILTER | group args.t { s = sum(args.a), m = max(args.i), n = count() }",
    "sum": "FILTER | group { s = sum(args.i), t = sum(args.a) }",
    "all records": "from all | FILTER | sort args.r | select args.r",
    "all columns of all": "from all | FILTER | sort args.r",
    "made column": "FILTER | derive z = args.a + 1 | select z",
    "io_cat": "FILTER | select io_cat, acc_pat, name",
    "io_cat late": "select io_cat, args.r | FILTER",
    "distinct": "FILTER | distinct args.i, args.t",
    "window": "FILTER | window args.i sort args.a { p = lag(args.a), s = running_sum(args.i) }",
    "folded window": "FILTER | window sort args.r { v = var(args.a), q = quantile(args.a, 0.5), "
    "h = histogram(args.a) } | select args.r, v, q, h",
    "folded window by key": "FILTER | window args.i sort ts { s = std(args.a), n = row_number() } "
    "| select args.i, s, n",
    "group by a length": "FILTER | group c = len(args.t) { count() } | select x = c + 1",
    "expand": "FILTER | select args.i, args.l | expand args.l as l",
    "made field": "FILTER | sort args.r | select args.r, acc_pat",
    "made field and list": "sort args.r | FILTER | select args.l, io_cat, acc_pat, args.a",
    "length of a list": "FILTER | derive z = len(args.l) | select z",
    "part of a list": "sort args.r | FILTER | derive z = slice(args.l, 1) | select z",
    "all of a list": "sort args.r | FILTER | where not all(slice(args.l, 1), . <= 0) | select args.r",
    "unpivot": "FILTER | select args.i, args.a | unpivot args.i, args.a as k, v",
    "row set": "let x = from data | FILTER | select args.i, args.a; from x | sort args.a",
    "overlap": "FILTER | lookup (from data | select k = args.r, ts, dur, v = args.a) "
    "on args.r == k overlap | select args.r, name, ts, args.t, args.l, v",
    "union": "let x = from data | FILTER | select args.i; FILTER | select args.i | union (from x)",
}


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("name", DUQL_QUERIES)
def test_a_duql_query_that_keeps_no_event_keeps_its_columns_and_types(
    name: str, scanned: bool, tmp_path: Path
) -> None:
    def ask(keeps: bool) -> dict[str, str]:
        folder = tmp_path / str(keeps)
        folder.mkdir()
        text = DUQL_QUERIES[name].replace("FILTER", f"where args.r {'<' if keeps else '>'} 9")
        return _types(TraceViewer(_trace(folder, scanned)).duql(text).collect())

    assert ask(False) == ask(True)


@pytest.mark.parametrize("budget", [None, 1, 1 << 20])
@pytest.mark.parametrize("rows", [[], [5]], ids=["no rows", "one row"])
def test_an_anti_join_that_drops_the_row_of_a_count_is_empty(
    rows: list[int], budget: int | None
) -> None:
    plan = DataFrame({"r": Series(rows, dtype="int64")}).lazy().filter(col("r") < 3)
    if budget:
        plan = plan.memory_budget(budget)
    counted = plan.group_by([]).agg(col("r").len().alias("n"))
    got = counted.join(DataFrame({"n": [0]}).lazy(), on=["n"], how="anti").collect()
    assert got.to_arrow().to_pylist() == []
    assert _types(got) == {"n": "int64"}


def _stats(q: Any) -> Any:
    return q.group_by(["args.t"]).agg(col("args.a").sum().alias("s"))


PLAN_QUERIES: dict[str, Callable[[Any], Any]] = {
    "select": lambda q: q.select("args.a", "args.i", "args.t"),
    "group": lambda q: q.group_by(["args.a"], dropna=False).agg(
        col("args.r").sum().alias("s"), col("args.i").max().alias("m")
    ),
    "group of nothing": lambda q: q.group_by([]).agg(col("args.a").sum().alias("s")),
    "compare": lambda q: _stats(q).compare_agg(_stats(q), on="args.t"),
    "window": lambda q: q.select("args.i", "args.a").window(
        ["args.i"], ["args.a"], [("lag", "args.a", 1, "p")]
    ),
    "over": lambda q: q.select("args.i", "args.a").with_column(
        "o", col("args.a").sum().over(["args.i"])
    ),
    "rolling over after a join": lambda q: (
        q.select("args.i", "args.a")
        .join(DataFrame({"args.i": [0, 1, 2], "w": [3, 4, 5]}).lazy(), on=["args.i"])
        .with_column("o", col("args.i").rolling_sum(3).over(["args.a"]))
    ),
    "right join": lambda q: q.select("args.t", "args.a").join(
        DataFrame({"args.t": ["y"], "w": [3]}).lazy(), on=["args.t"], how="right"
    ),
}


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("run", RUNS)
@pytest.mark.parametrize("name", PLAN_QUERIES)
def test_a_plan_over_no_event_keeps_its_columns_and_types(
    name: str, run: str, scanned: bool, tmp_path: Path
) -> None:
    path = _trace(tmp_path, scanned)
    none = _types(RUNS[run](PLAN_QUERIES[name](scan_file(path).filter(col("args.r") > 9))))
    TraceViewer(path).collect()
    rows = PLAN_QUERIES[name](scan_file(path).filter(col("args.r") < 9)).collect()
    assert none == _types(rows)


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
def test_a_count_over_no_line_is_one_row(scanned: bool, tmp_path: Path) -> None:
    path = tmp_path / "a.jsonl.gz"
    path.write_bytes(gzip.compress(b'{"r": 1, "v": 1, "k": "a"}\n'))
    if scanned:
        scan_file(str(path)).collect()
    none = TraceViewer(str(path)).lazy().select("v", "k").filter(col("v") > 9)
    for plan in (
        none.group_by([]).agg(col("v").len().alias("n")),
        none.select(col("v").len().alias("n")),
    ):
        assert plan.collect()["n"].to_list() == [0]


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
def test_plain_lines_keep_their_types(scanned: bool, tmp_path: Path) -> None:
    path = tmp_path / "a.jsonl.gz"
    path.write_bytes(gzip.compress(b'{"r": 1, "v": 1.5, "k": "a"}\n'))
    if scanned:
        scan_file(str(path)).collect()
    plan = TraceViewer(str(path)).lazy().select("v", "k", "r")
    assert _types(plan.filter(col("r") > 9).collect()) == {
        "v": "double",
        "k": "string",
        "r": "int64",
    }


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("how", ["sum", "min", "max", "mean"])
def test_a_reduction_over_no_event_is_one_row(how: str, scanned: bool, tmp_path: Path) -> None:
    none = scan_file(_trace(tmp_path, scanned)).filter(col("ts") > 10**15)
    got = getattr(none.select("args.a", "args.i"), how)().collect().to_arrow().to_pylist()
    want = 0 if how == "sum" else None
    assert got == [{"args.a": want, "args.i": want}]


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
def test_queries_that_share_a_scan_keep_their_types(scanned: bool, tmp_path: Path) -> None:
    path = _trace(tmp_path, scanned)
    asked = [f"where args.r > 9 | select args.{name}" for name in "ait"]
    got = collect_all([TraceViewer(path).duql(text) for text in asked])
    assert [_types(frame) for frame in got] == [
        {"args.a": "double"},
        {"args.i": "int64"},
        {"args.t": "string"},
    ]


@pytest.mark.parametrize("run", RUNS)
@pytest.mark.parametrize("kind", [pa.date32(), pa.time32("s")], ids=str)
def test_a_difference_of_no_dates_has_the_type_of_one_of_dates(kind: pa.DataType, run: str) -> None:
    frame = DataFrame.from_arrow(pa.table({"d": pa.array([1, 3], pa.int32()).cast(kind)}))

    def ask(rows: Any) -> Any:
        return rows.with_column("gap", col("d") - col("d"))

    want = _types(ask(frame))
    assert _types(ask(frame.head(0))) == want
    assert _types(RUNS[run](ask(frame.lazy().head(0)))) == want


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("name", ["select", "group", "every column"])
def test_an_arrow_stream_of_no_event_has_the_types_of_the_plan(
    name: str, scanned: bool, tmp_path: Path
) -> None:
    query = PLAN_QUERIES.get(name, lambda q: q)
    path = _trace(tmp_path, scanned)
    reader = pa.RecordBatchReader.from_stream(query(scan_file(path).filter(col("args.r") > 9)))
    want = _types(query(scan_file(path).filter(col("args.r") > 9)).collect())
    got = {field.name: str(field.type) for field in reader.schema if field.name != "_extra"}
    assert reader.read_all().num_rows == 0
    assert got == want
    assert want["args.a"] == "double"


def _write(path: Path, *args: dict[str, object], name: str = "read") -> str:
    lines = b""
    for ts, arg in enumerate(args):
        event = {"name": name, "cat": "POSIX", "ph": "X", "pid": 1, "tid": 1}
        event.update({"ts": ts, "dur": 1, "args": arg})
        lines += json.dumps(event).encode() + b"\n"
    path.write_bytes(gzip.compress(lines))
    return str(path)


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize(
    ("made", "want"),
    [
        (
            "c = count_distinct(args.i), s = sum(args.i)",
            {"args.a": "double", "c": "int64", "s": "int64"},
        ),
        ("l = collect(args.i)", {"args.a": "double", "l": "list<item: int64>"}),
    ],
    ids=["count_distinct", "collect"],
)
def test_a_group_folded_from_no_event_has_the_types_of_its_input(
    made: str, want: dict[str, str], scanned: bool, tmp_path: Path
) -> None:
    query = f"where args.r > 9 | group args.a {{ {made} }}"
    got = TraceViewer(_trace(tmp_path, scanned)).duql(query).collect()
    assert _types(got) == want


GROUPS: dict[str, Callable[[TraceViewer, str], Any]] = {
    "view": lambda v, f: v.filter(f).group_by("args.i").agg("sum:args.i"),
    "view and a step": lambda v, f: (
        v.filter(f).group_by("args.i").agg("sum:args.i").lazy().sort("args.i")
    ),
    "fold": lambda v, f: v.duql(
        f"where {f} | derive y = args.i + 1 | group y {{ n = count_distinct(args.t) }}"
    ),
}


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("name", GROUPS)
def test_a_group_beside_a_row_query_keeps_its_types(
    name: str, scanned: bool, tmp_path: Path
) -> None:
    view = TraceViewer(_trace(tmp_path, scanned))
    rows = view.duql("where args.r > 9 | select args.a")
    got = collect_all([rows, GROUPS[name](view, "args.r > 9")])[1]
    assert _types(got) == _types(GROUPS[name](view, "args.r >= 0").collect())


def test_plans_that_hold_their_rows_share_the_types_of_the_scan(tmp_path: Path) -> None:
    path = _trace(tmp_path, False)
    view = TraceViewer(path)
    group = view.filter("args.r > 9").group_by("args.i").agg("sum:args.i")
    picked = view.duql("where args.r > 9 | select args.a, args.i")
    # A query of the metadata records holds its rows, so the one beside it does.
    metadata = view.phase("metadata")
    assert _types(collect_all([group, metadata])[0]) == _types(group.collect())
    assert list(_types(group.collect())) == ["args.i", "sum_args.i"]
    assert _types(collect_all([picked, metadata])[0]) == {"args.a": "double", "args.i": "int64"}


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize(
    ("blocks", "want"),
    [
        (({"a": "x"}, {}), "string"),
        (({}, {"a": "x"}), "string"),
        (({}, {"a": 5}, {}), "int64"),
        (({"a": 5}, {"a": -1}, {"a": 2**64 - 1}), "double"),
        (({"a": 2**64 - 1}, {"a": 5}, {"a": -1}), "double"),
        (({"a": -1}, {"a": 5}, {"a": 2**64 - 1}), "double"),
        (({"a": 5}, {"a": 2**64 - 1}), "uint64"),
    ],
    ids=[
        "text first",
        "text last",
        "number",
        "later sign",
        "past first",
        "sign first",
        "past int64",
    ],
)
def test_the_blocks_of_a_field_join_to_its_type(
    blocks: tuple[dict[str, object], ...], want: str, scanned: bool, tmp_path: Path
) -> None:
    path = tmp_path / "a.pfw.gz"
    path.write_bytes(b"".join(Path(_write(path, {"r": 1, **args})).read_bytes() for args in blocks))
    if scanned:
        TraceViewer(str(path)).collect()
    none = scan_file(str(path)).filter(col("args.r").is_null())
    total = col("args.r").sum().alias("s")
    for plan in (
        none,
        none.select("args.a"),
        none.group_by(["args.a"], dropna=False).agg(total),
    ):
        assert _types(plan.collect(1))["args.a"] == want


def test_a_changed_file_forgets_what_an_older_scan_saw(tmp_path: Path) -> None:
    path = tmp_path / "a.pfw.gz"
    view = TraceViewer(_write(path, {"r": 1, "old": 5, "a": 5})).filter("args.r > 9")
    assert _types(view.collect())["args.old"] == "int64"
    _write(path, {"r": 1, "new": "s", "a": "text", "pad": "x" * 50})
    TraceViewer(str(path)).filter("args.r > 5").collect()
    got = _types(view.collect())
    assert got["args.a"] == "string"
    assert got["args.new"] == "string"
    assert "args.old" not in got


def test_a_shared_scan_types_no_rows_with_an_index_it_cannot_write(tmp_path: Path) -> None:
    index = tmp_path / "index"
    index.mkdir()
    path = _trace(tmp_path, False)
    TraceViewer(path, index_dir=str(index)).filter("args.r > 8").collect()
    asked = [f"where args.r > 9 | select args.{name}" for name in "at"]
    index.chmod(0o555)
    try:
        view = TraceViewer(path, index_dir=str(index))
        for run in (lambda: collect_all([view.duql(t) for t in asked]),) * 2:
            got = run()
            assert [_types(f) for f in got] == [{"args.a": "double"}, {"args.t": "string"}]
    finally:
        index.chmod(0o755)


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
def test_an_arg_with_the_name_of_a_field_keeps_its_column(scanned: bool, tmp_path: Path) -> None:
    path = _write(tmp_path / "a.pfw.gz", {"name": "inner", "ts": 1.5})
    if scanned:
        TraceViewer(path).collect()
    want = _types(TraceViewer(path).filter('name == "read"').collect())
    assert (want["name"], want["args.name"], want["args.ts"]) == ("string", "string", "double")
    fresh = tmp_path / "b"
    fresh.mkdir()
    again = _write(fresh / "a.pfw.gz", {"name": "inner", "ts": 1.5})
    for asked in (path, again):
        assert _types(TraceViewer(asked).filter('name == "missing"').collect()) == want


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("items", [[1, 2.5], [1, 2**63 + 1], [-1, 2]], ids=str)
def test_a_list_of_numbers_keeps_its_type(
    items: list[float], scanned: bool, tmp_path: Path
) -> None:
    def ask(sign: str) -> dict[str, str]:
        folder = tmp_path / ("lt" if sign == "<" else "gt")
        folder.mkdir()
        path = _write(folder / "a.pfw.gz", {"r": 1, "l": items})
        if scanned:
            TraceViewer(path).collect()
        text = f"where args.r {sign} 9 | derive z = slice(args.l, 0) | select z"
        return _types(TraceViewer(path).duql(text).collect())

    assert ask(">") == ask("<")


@pytest.mark.parametrize("run", RUNS)
def test_a_null_count_of_no_rows_is_a_row_of_zeros(run: str) -> None:
    none = DataFrame({"k": [1], "v": [2]}).lazy().filter(col("k") > 9).null_count()
    assert RUNS[run](none).to_arrow().to_pylist() == [{"k": 0, "v": 0}]


@pytest.mark.parametrize("run", RUNS)
def test_a_describe_of_no_rows_describes_each_column(run: str) -> None:
    rows = DataFrame({"k": [1], "v": [2.5]})
    want = rows.filter(col("k") > 9).describe()
    got = RUNS[run](rows.lazy().filter(col("k") > 9).describe())
    assert _types(got) == _types(want)
    assert got.to_arrow().to_pylist() == want.to_arrow().to_pylist()


@pytest.mark.parametrize("keys", [[], ["args.i"]], ids=["no key", "key"])
def test_a_stored_group_of_no_event_reads_as_it_was_made(keys: list[str], tmp_path: Path) -> None:
    path = _trace(tmp_path, False)

    def ask() -> tuple[dict[str, str], list[dict[str, object]]]:
        made = "count" if not keys else "sum:args.i"
        view = TraceViewer(path).filter("args.r > 9").group_by(*keys).agg(made)
        view.materialize()
        frame = view.collect()
        return _types(frame), frame.to_arrow().to_pylist()

    first = ask()
    assert [ask(), ask()] == [first, first]


INDEXED: dict[str, Callable[[Any], Any]] = {
    "named late": lambda q: q.lazy().with_index(["i"]),
    "frame": lambda q: q.set_index("i").lazy(),
    "sort": lambda q: q.set_index("i").lazy().sort("v"),
}


@pytest.mark.parametrize("name", INDEXED)
def test_an_arrow_stream_of_no_rows_has_the_metadata_of_one_with_rows(name: str) -> None:
    plan = INDEXED[name](DataFrame({"i": [1], "v": [2]}))
    some, none = (pa.RecordBatchReader.from_stream(plan.filter(col("v") > n)) for n in (0, 9))
    assert none.schema == some.schema
    assert none.schema.metadata == some.schema.metadata
    assert none.read_all().num_rows == 0


LISTS: tuple[dict[str, object], ...] = (
    {"r": 1, "l": [1, 2], "w": ["a"], "d": [1.5], "t": "x"},
    {"r": 2, "l": [3], "w": ["b", "c"], "d": [2.5, 3.5], "t": "y"},
)
MAX_OF = "lookup (from data | group {0} = args.r {{ {1} = max(args.r) }}) on args.r == {0}"


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize(
    ("made", "want"),
    [
        ("first(args.l)", "int64"),
        ("last(args.l)", "int64"),
        ("first(args.none)", "int64"),
        ("first(args.l) + 1", "int64"),
        ("first(args.l) == 1", "bool"),
        ("first(args.none) == 1", "bool"),
        ("args.l[0]", "int64"),
        ("args.l[-1]", "int64"),
        ("args.l[args.r]", "int64"),
        ("args.l[args.r - 5] + 1", "int64"),
        ("args.none[-1]", "int64"),
        ("args.t[-1]", "int64"),
        ("args.w[-1]", "string"),
        ("args.w[args.r]", "string"),
        ("last(args.w)", "string"),
        ("args.d[-1]", "double"),
        ("first(args.d)", "double"),
        ("float(args.l[-1])", "double"),
        ("float(args.l[-1]) + 1", "double"),
        ("int(args.d[-1])", "int64"),
        ("float(args.none[-1])", "double"),
        ("int(args.none[-1])", "int64"),
        ("args.none[args.r]", "int64"),
        ("args.t[args.r]", "int64"),
        ("args.none[args.r] ?? 'a'", "string"),
        ("args.none[-1] ?? 'a'", "string"),
    ],
)
def test_an_item_of_a_list_keeps_its_type(
    made: str, want: str, scanned: bool, tmp_path: Path
) -> None:
    path = _write(tmp_path / "t.pfw.gz", *LISTS)
    if scanned:
        TraceViewer(path).collect()
    got = TraceViewer(path).duql(f"where args.r > 9 | select c = {made}").collect()
    assert _types(got) == {"c": want}


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize(
    ("steps", "want"),
    [
        (
            f"{MAX_OF.format('k', 'v')} | {MAX_OF.format('m', 'w')} | select args.r, v, w",
            {"args.r": "int64", "v": "int64", "w": "int64"},
        ),
        (
            "lookup (from data | group k = args.r { t = max(args.t) }) on args.r == k "
            "| select args.r, t",
            {"args.r": "int64", "t": "string"},
        ),
        (
            "lookup (from data | group k = args.r { v = max(args.r) }) on args.r == k "
            "| agg { n = count(), s = sum(v) } | select n, s",
            {"n": "int64", "s": "int64"},
        ),
    ],
    ids=["two sides", "text", "agg"],
)
def test_a_grouped_side_of_no_row_keeps_its_columns(
    steps: str, want: dict[str, str], scanned: bool, tmp_path: Path
) -> None:
    path = _write(tmp_path / "t.pfw.gz", *LISTS)
    if scanned:
        TraceViewer(path).collect()
    assert _types(TraceViewer(path).duql(f"where args.r > 9 | {steps}").collect()) == want


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("rows", ["none", "all"])
def test_a_plan_names_a_field_no_record_holds(rows: str, scanned: bool, tmp_path: Path) -> None:
    viewer = TraceViewer(_write(tmp_path / "t.pfw.gz", *LISTS))
    if scanned:
        viewer.lazy().collect()
    keep = col("args.r") > (9 if rows == "none" else 0)
    plan = viewer.lazy().select("args.r", "args.a")
    got = plan.filter(keep).collect()
    assert got.to_dict() == {
        "args.r": [] if rows == "none" else [1, 2],
        "args.a": [] if rows == "none" else [None, None],
    }
    assert plan.filter(col("args.a") > 5).collect().to_dict() == {"args.r": [], "args.a": []}
    assert plan.filter(col("args.a").is_null()).collect()["args.r"].to_list() == [1, 2]


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize(
    "steps",
    [
        "select l = args.l, w = args.w, d = args.d",
        "sort args.r | select l = args.l, w = args.w, d = args.d",
        "select l = args.l, w = args.w, d = args.d, i = args.l[0], j = args.w[-1]",
        "derive l = args.l, w = args.w, d = args.d | select l, w, d",
    ],
)
def test_a_list_field_stays_a_list(steps: str, scanned: bool, tmp_path: Path) -> None:
    path = _write(tmp_path / "t.pfw.gz", *LISTS)
    if scanned:
        TraceViewer(path).collect()
    none, some = (
        _types(TraceViewer(path).duql(f"where args.r > {low} | {steps}").collect())
        for low in (9, 0)
    )
    assert none == some
    assert [none[name].split("<")[0] for name in "lwd"] == ["list"] * 3


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("steps", ["select c = {0}", "sort args.r | derive c = {0} | select c"])
@pytest.mark.parametrize(
    "read",
    ["args.z", "args.n", "args.z[-1]", "args.z[0]", "first(args.z)", "len(args.z)", "max(args.z)"],
)
def test_a_list_with_no_item_in_any_record_keeps_its_type(
    read: str, steps: str, scanned: bool, tmp_path: Path
) -> None:
    path = _write(tmp_path / "t.pfw.gz", {"r": 1, "z": [], "n": None}, {"r": 2, "z": [], "n": []})
    if scanned:
        TraceViewer(path).collect()
    none, some = (
        _types(TraceViewer(path).duql(f"where args.r > {low} | {steps.format(read)}").collect())
        for low in (9, 0)
    )
    kind = {"args.z": "list", "args.n": "list", "max(args.z)": "bool"}.get(read, "int64")
    assert none == some
    assert none["c"].startswith(kind)


READS_OF_A_LIST = [
    "derive c = args.l[-1]",
    "derive c = args.l[0]",
    "derive c = args.l[args.r]",
    "derive c = first(args.l), d = last(args.w)",
    "derive c = args.l",
    "derive c = any(args.l, . > 1)",
    "derive c = keys(args)",
    "derive c = args.r + 1",
    "derive c = args.r + 1, d = args.l[-1] | drop d",
    "derive c = 1 | where args.l[-1] == 3",
    "where args.l[-1] >= 0 | derive c = 1",
    "sort args.l[0]",
    "sort args.r | where args.l[-1] >= 0",
    "window sort ts { w = sum(args.l[-1]) }",
    "derive c = args.l[-1] | distinct",
    "derive c = args.l[-1] | union (from data | derive c = args.l[0])",
    "group args.l[-1] { n = count() }",
    "group name { n = max(args.l[-1]) }",
    "group k = last(args.l) { n = count() }",
]


@pytest.mark.parametrize("rows", ["none", "all"])
@pytest.mark.parametrize("query", READS_OF_A_LIST)
def test_a_read_of_a_list_adds_no_column(query: str, rows: str, tmp_path: Path) -> None:
    if rows == "none":
        query = f"where args.r > 9 | {query}"
    fresh = TraceViewer(_write(tmp_path / "a.pfw.gz", *LISTS)).duql(query).collect()
    path = _write(tmp_path / "b.pfw.gz", *LISTS)
    TraceViewer(path).collect()
    scanned = TraceViewer(path).duql(query).collect()
    assert "args.l" not in fresh.columns
    assert _types(fresh) == _types(scanned)


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize(
    ("steps", "name"),
    [
        ("derive c = args.l[-1] | select c, args.l", "args.l"),
        ("derive c = args.l[-1] | select args.l, c | sort c", "args.l"),
        ("derive c = args.l[-1] | rename kept = args.l", "kept"),
        ("derive c = args.l[-1], kept = args.l", "kept"),
    ],
)
def test_a_list_that_a_query_names_stays(
    steps: str, name: str, scanned: bool, tmp_path: Path
) -> None:
    path = _write(tmp_path / "t.pfw.gz", *LISTS)
    if scanned:
        TraceViewer(path).collect()
    frame = TraceViewer(path).duql(steps).collect()
    assert frame[name].to_list() == [[1, 2], [3]]
    assert frame["c"].to_list() == [2, 3]


def test_plans_that_share_a_scan_or_a_join_add_no_list(tmp_path: Path) -> None:
    path = _write(tmp_path / "t.pfw.gz", *LISTS)
    plans = [
        TraceViewer(path).duql(query).lazy()
        for query in ("derive c = args.l[-1]", "derive c = args.r, d = last(args.w)")
    ]
    keys = DataFrame({"c": [2, 3], "z": [7, 8]}).lazy()
    frames = [*collect_all(plans), keys.join(plans[0], on=["c"]).collect()]
    for frame in frames:
        assert not {"args.l", "args.w"} & set(frame.columns)
        assert {"args.r", "args.l.0", "c"} <= set(frame.columns)
        assert frame.num_rows == 2


def test_a_later_step_reads_a_field_that_a_query_reads(tmp_path: Path) -> None:
    path = _write(tmp_path / "t.pfw.gz", *LISTS)
    plan = TraceViewer(path).duql("derive c = args.r + 1, d = args.l[-1]").lazy()
    lists = [[1, 2], [3]]
    assert plan.select("args.l", "d").collect()["args.l"].to_list() == lists
    assert plan.filter(col("args.r") > 1).collect()["c"].to_list() == [3]
    assert plan.sort("args.r", descending=True).collect()["c"].to_list() == [3, 2]
    assert plan.with_column("args.l", col("args.l")).collect()["args.l"].to_list() == lists


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
def test_a_later_step_reads_a_field_that_a_query_does_not_read(
    scanned: bool, tmp_path: Path
) -> None:
    path = _write(tmp_path / "t.pfw.gz", *LISTS)
    if scanned:
        TraceViewer(path).collect()
    plan = TraceViewer(path).duql("derive c = args.l[-1] + 1").lazy()
    got = plan.select("args.none", "c", "args.w").collect()
    assert got["args.none"].to_list() == [None, None]
    assert got["c"].to_list() == [3, 4]
    whole = TraceViewer(path).lazy().select("args.w").collect()
    assert got["args.w"].to_list() == whole["args.w"].to_list()
    dropped = TraceViewer(path).duql("derive c = args.l[-1] | drop args.r").lazy()
    with pytest.raises(LookupError, match="args.r"):
        dropped.select("args.r").collect()


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("rows", ["none", "all"])
@pytest.mark.parametrize("read", ["args.r", "args.l[-1]"])
@pytest.mark.parametrize(
    "stage",
    [
        "window { d = running_sum(args.r) }",
        "window name sort ts { d = row_number() } | where d > 0",
        "window sort ts { d = lag(args.r) } | window { e = running_sum(args.r) }",
        "distinct | window { d = running_sum(args.r) }",
        "sort args.r",
        "session name gap 10 as burst",
        "expand args.w as i | sort args.r",
    ],
)
def test_a_later_step_reads_a_field_past_a_stage_that_ends_the_batches(
    stage: str, read: str, rows: str, scanned: bool, tmp_path: Path
) -> None:
    path = _write(tmp_path / "t.pfw.gz", *LISTS)
    if scanned:
        TraceViewer(path).collect()
    low = 9 if rows == "none" else 0
    plan = TraceViewer(path).duql(f"where args.r > {low} | derive c = {read} | {stage}").lazy()
    rs = plan.select("args.r", "c").collect()["args.r"].to_list()
    assert sorted(set(rs)) == ([] if rows == "none" else [1, 2])
    assert plan.filter(col("args.r") > 1).collect().num_rows == rs.count(2)
    if not stage.startswith("distinct"):
        got = plan.select("args.r", "args.l").collect()
        lists = {1: [1, 2], 2: [3]}
        assert got["args.l"].to_list() == [lists[r] for r in got["args.r"].to_list()]


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("read", ["args.r", "args.l[-1]", "r"])
def test_a_field_that_a_query_takes_away_is_gone(read: str, scanned: bool, tmp_path: Path) -> None:
    def run(at: int, steps: str) -> DataFrame:
        (tmp_path / str(at)).mkdir()
        path = _write(tmp_path / str(at) / "t.pfw.gz", *LISTS)
        if scanned:
            TraceViewer(path).collect()
        return TraceViewer(path).duql(f"derive c = {read} | {steps}").collect()

    renamed = run(0, "rename z = args.r")
    assert renamed["z"].to_list() == [1, 2]
    assert "args.r" not in renamed.columns
    for at, stage in enumerate(("drop args.r", "rename z = args.r"), 1):
        with pytest.raises(DFTUtilsValueError, match="has no column 'args.r'"):
            run(at, f"{stage} | derive d = args.r")


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("name", ["float", "int"])
def test_a_cast_of_a_field_no_record_holds_has_its_type(
    name: str, scanned: bool, tmp_path: Path
) -> None:
    path = _write(tmp_path / "t.pfw.gz", *LISTS)
    if scanned:
        TraceViewer(path).collect()
    want = {"c": "double" if name == "float" else "int64"}
    for low in (9, 0):
        for term in (f"{name}(args.none)", f"{name}(args.none) + 1", f"{name}(null)"):
            got = TraceViewer(path).duql(f"where args.r > {low} | select c = {term}").collect()
            assert _types(got) == want
            assert set(got["c"].to_list()) <= {None}


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("low", [9, 0], ids=["no rows", "rows"])
@pytest.mark.parametrize("fn", ["sum(args.r)", "running_sum(args.r)", "max(args.r)"])
@pytest.mark.parametrize(
    ("steps", "want"),
    [
        ("select c = float(w)", "double"),
        ("where w >= 0 | select c = float(w)", "double"),
        ("derive c = float(w) | select c", "double"),
        ("select c = float(w + 1)", "double"),
        ("group name { c = sum(float(w)) } | select c", "double"),
        ("select c = int(w)", "int64"),
        ("select c = w", "int64"),
        ("select c = string(w)", "string"),
    ],
)
def test_a_cast_of_a_window_sum_has_its_type(
    steps: str, want: str, fn: str, low: int, scanned: bool, tmp_path: Path
) -> None:
    path = _write(tmp_path / "t.pfw.gz", *LISTS)
    if scanned:
        TraceViewer(path).collect()
    query = f"where args.r > {low} | window sort args.r {{ w = {fn} }} | {steps}"
    assert _types(TraceViewer(path).duql(query).collect()) == {"c": want}


def test_a_concat_of_a_tail_and_a_frame_keeps_both() -> None:
    rows = DataFrame({"i": [1, 2], "on": ["x", "x"], "v": [5, 6]})
    other = DataFrame({"i": [3]})
    eager = rows.tail(1).pivot("i", "on", "v", "first").select("i")
    assert eager.concat(other).to_dict() == {"i": [2, 3]}
    assert other.concat(eager).to_dict() == {"i": [3, 2]}
    lazy = rows.lazy().tail(1).pivot("i", "on", "v", "first").select("i").concat(other.lazy())
    assert lazy.collect().to_dict() == {"i": [2, 3]}
    wide = rows.tail(1).pivot("i", "on", "v", "first")
    assert wide.concat(rows.pivot("i", "on", "v", "first")).to_dict() == {
        "i": [2, 1, 2],
        "x": [6, 5, 6],
    }
    assert wide.head(1).select("i").concat(other.tail(1)).to_dict() == {"i": [2, 3]}
    assert wide.concat(wide).index_names() == ["i"]
    with pytest.raises(DFTUtilsValueError, match="must share a schema"):
        rows.set_index("i").concat(rows)
    assert rows.tail(1).concat(rows.head(1)).to_dict() == {
        "i": [2, 1],
        "on": ["x", "x"],
        "v": [6, 5],
    }


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize("rows", ["none", "all"])
def test_a_field_that_an_unpivot_folds_is_gone(rows: str, scanned: bool, tmp_path: Path) -> None:
    path = _write(tmp_path / "t.pfw.gz", {"r": 1, "s": 3, "l": [1]}, {"r": 2, "s": 4, "l": [2]})
    if scanned:
        TraceViewer(path).collect()
    low = 9 if rows == "none" else 0
    query = f"where args.r > {low} | unpivot args.r, args.s as k, v"
    plan = TraceViewer(path).duql(query).lazy()
    assert plan.select("args.l").collect().num_rows == (0 if rows == "none" else 4)
    for name in ("args.r", "args.s"):
        with pytest.raises(LookupError, match=name):
            plan.select("k", name).collect()
