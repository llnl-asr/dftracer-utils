# SPDX-License-Identifier: MIT
"""A query gives the rows a plain Python evaluation gives, with no index, with
an index built before it and with the one that a first query leaves."""

import gzip
import json
import os
import shutil
import subprocess
import sys

import pytest

from dftracer.utils import col, collect_all, index, schemas
from dftracer.utils.errors import DFTUtilsNotFoundError
from dftracer.utils.trace import TraceViewer

from .common import open_file_count

ROWS = 300
MEMBER = 25  # records per gzip member, one index chunk each
ODD = 140  # the one record that differs from the others
MISSING = object()


def write(path, records, mode="wb"):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open(mode) as out:
        for start in range(0, len(records), MEMBER):
            lines = (json.dumps(r) + "\n" for r in records[start : start + MEMBER])
            out.write(gzip.compress("".join(lines).encode()))


def build(path, schema=None):
    index.Indexer(files=[str(path)], checkpoint_size=1024, schema=schema).build()


class Copies:
    """One trace read with no index, with a built one and with the index that
    the first query leaves."""

    def __init__(self, tmp_path, records, schema=None, save=write):
        self.schema = schema
        self.paths = {k: tmp_path / k / "t.pfw.gz" for k in ("none", "built", "touched")}
        for path in self.paths.values():
            save(path, records)
        build(self.paths["built"], schema)

    def ask(self, read):
        """What `read` gives for a viewer of each copy."""
        out = {}
        for name, path in self.paths.items():
            if name == "none":
                shutil.rmtree(path.parent / ".dftindex", ignore_errors=True)
            out[name] = read(TraceViewer(str(path), record_schema=self.schema))
        return out


def value_at(value, keys):
    """The value at the path `keys`: a nested one wins over a key with dots."""
    if not keys:
        return value
    if isinstance(value, list):
        inside = keys[0].isdigit() and int(keys[0]) < len(value)
        return value_at(value[int(keys[0])], keys[1:]) if inside else MISSING
    if isinstance(value, dict):
        for n in range(1, len(keys) + 1):
            found = value_at(value.get(".".join(keys[:n]), MISSING), keys[n:])
            if found is not MISSING:
                return found
    return MISSING


def read_field(record, path, bare_reads_args=True):
    keys = path.replace("[", ".").replace("]", "").split(".")
    found = value_at(record, keys)
    if found is MISSING and bare_reads_args:
        found = value_at(record, ["args", *keys])
    return as_event_field(path, found) if bare_reads_args else found


def as_event_field(path, value):
    """What an event field of a fixed type reads for `value`."""
    if value is MISSING or value is None:
        return value
    if path in ("dur", "ts"):
        return value if isinstance(value, int) else None
    if path in ("fhash", "name"):
        return str(value) if isinstance(value, (int, str)) else None
    return value


def compare(op, value, literal):
    """The answer of `value op literal`, None for a missing or other type."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    if isinstance(value, str) != isinstance(literal, str):
        return None
    return {"==": value == literal, "!=": value != literal, ">": value > literal}[op]


def negate(answer):
    return None if answer is None else not answer


def any_equal(value, literal):
    return any(compare("==", v, literal) for v in value) if isinstance(value, list) else None


def filters(path, bare_reads_args=True):
    """(text, answer of a record) of each form of filter on `path`."""

    def form(text, answer):
        return text, lambda r: answer(read_field(r, path, bare_reads_args))

    for x in (5, "y5"):
        lit = json.dumps(x)
        for op in ("==", "!=", ">"):
            yield form(f"{path} {op} {lit}", lambda v, op=op, x=x: compare(op, v, x))
        yield form(f"not ({path} == {lit})", lambda v, x=x: negate(compare("==", v, x)))
        yield form(f'{path} in [{lit}, "zz"]', lambda v, x=x: compare("==", v, x))
        yield form(f"any({path}) == {lit}", lambda v, x=x: any_equal(v, x))
    yield form(f'{path} like "y%"', lambda v: isinstance(v, str) and v.startswith("y"))
    yield form(f"{path} is null", lambda v: v is None)
    yield form(f"{path} is not null", lambda v: v is not None)
    yield form(f"{path} is missing", lambda v: v is MISSING)


def event(i, ph="X"):
    args = {"zid": i, "b": f"x{i // MEMBER}", "fhash": f"h{i % 4}", "pad": "p" * 60}
    head = {"id": i, "name": "r", "cat": "A", "pid": 1, "tid": 1}
    return {**head, "ts": 100 + i, "dur": 6, "ph": ph, "args": args}


def odd_event(root, args, drop=(), ph="X"):
    record = event(ODD, ph)
    for name in drop:
        (record if name in record else record["args"]).pop(name)
    record.update(root)
    record["args"].update(args)
    return record


MANY = {f"k{i}": 1 for i in range(300)}
B_PATHS = ("args.b", "b", "args.b.c", "args.b[0]")
# What the odd event holds at its root and in its args, the arg `b` left out.
SHAPES = {
    "root args.b text": ({"args.b": "y5"}, {}),
    "root args.b number": ({"args.b": 5}, {}),
    "root args.b null": ({"args.b": None}, {}),
    "root args.b list": ({"args.b": ["y5", 5]}, {}),
    "root args.b object": ({"args.b": {"c": "y5"}}, {}),
    "root args.b.c": ({"args.b.c": "y5"}, {}),
    "root args.b and arg b": ({"args.b": "y5"}, {"b": "x"}),
    "root b": ({"b": "y5"}, {}),
    "root b and arg b": ({"b": 5}, {"b": "x"}),
    "arg b.c": ({}, {"b.c": "y5"}),
    "arg b null": ({}, {"b": None}),
    "arg b long list": ({}, {"b": ["y5"] + [0] * 299}),
    "arg b long object": ({}, {"b": {"c": "y5", **MANY}}),
    "arg b missing": ({}, {}),
}


def check_filters(copies, records, paths, read_ids, bare_reads_args=True):
    for path in paths:
        for text, answer in filters(path, bare_reads_args and not path.startswith("args.")):
            want = [i for i, r in enumerate(records) if answer(r) is True]
            got = copies.ask(lambda v, text=text: read_ids(v, text))
            assert got == dict.fromkeys(copies.paths, want), text


def event_ids(phase):
    def read(viewer, text):
        rows = viewer.phase(phase).filter(text).select("zid").collect().to_dict()
        return sorted(rows.get("args.zid", []))

    return read


@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("phase", ["events", "metadata"])
def test_filter_on_an_arg(tmp_path, shape, phase):
    ph = "X" if phase == "events" else "M"
    records = [event(i, ph) for i in range(ROWS)]
    records[ODD] = odd_event(*SHAPES[shape], drop=["b"], ph=ph)
    copies = Copies(tmp_path, records)
    check_filters(copies, records, B_PATHS, event_ids(phase))


@pytest.mark.parametrize("name", ["fhash", "dur", "name", "ts"])
@pytest.mark.parametrize("value", [5, "y5"])
@pytest.mark.parametrize("phase", ["events", "metadata"])
def test_filter_on_a_field_of_the_event(tmp_path, name, value, phase):
    ph = "X" if phase == "events" else "M"
    records = [event(i, ph) for i in range(ROWS)]
    drop = [name] if name in ("fhash", "dur") else []
    records[ODD] = odd_event({f"args.{name}": value}, {}, drop, ph)
    copies = Copies(tmp_path, records)
    check_filters(copies, records, (f"args.{name}", name), event_ids(phase))


@pytest.mark.parametrize("named", [False, True])
@pytest.mark.parametrize("odd", [{"b": ["y5"] + [0] * 299}, {"b": {"c": "y5", **MANY}}])
def test_filter_on_an_item_of_a_long_value(tmp_path, named, odd):
    """A named field at a path below a value too long to index item by item."""
    schema = f"scan_index_{'named' if named else 'plain'}"
    fields = {schema: {"type": "int"}}
    if named:
        rest = {"type": "string", "optional": True, "always_index": True}
        fields["first"] = {**rest, "path": "args.b.0"}
        fields["member"] = {**rest, "path": "args.b.c"}
    schemas.register({"id": schema, "fields": fields})
    small = {"b": ["x"]} if isinstance(odd["b"], list) else {"b": {"c": "x"}}
    records = [{schema: i, "pad": "p" * 60, "args": small} for i in range(ROWS)]
    records[ODD]["args"] = odd
    copies = Copies(tmp_path, records, schema)

    def ids(viewer, text):
        return sorted(viewer.filter(text).select(schema).collect().to_dict().get(schema, []))

    check_filters(copies, records, ("args.b[0]", "args.b.c"), ids, bare_reads_args=False)


GROUPS = [
    "group args.b { n = count() }",
    "group b { n = count() }",
    "group fhash { n = count() }",
    "group args.fhash { n = count(), s = sum(dur) }",
    "group args.fhash, name { n = count() }",
    "derive x = args.fhash | group x { n = count() }",
    "distinct args.fhash",
    'where args.b == "y5" | group name { n = count() }',
    'where fhash == "y5" | group name { n = count() }',
]


def rows_of(viewer, query):
    columns = viewer.duql(query).collect().to_dict()
    return sorted(zip(*columns.values(), strict=True), key=str)


@pytest.mark.parametrize("name", ["b", "fhash"])
def test_group_beside_a_root_key_with_dots(tmp_path, name):
    records = [event(i) for i in range(ROWS)]
    records[ODD] = odd_event({f"args.{name}": "y5"}, {}, [name])
    copies = Copies(tmp_path, records)
    for query in GROUPS:
        got = copies.ask(lambda v, query=query: rows_of(v, query))
        assert got["none"] == got["built"] == got["touched"], query
    count = dict(
        rows_of(TraceViewer(str(copies.paths["none"])), "group args.fhash { n = count() }")
    )
    assert count["h1"] == ROWS / 4


def test_values_of_an_object_in_some_rows_and_a_list_in_others(tmp_path):
    shapes = [{}, {"o": {"k": 1}}, {"o": [{"k": 1}]}, {"o": [[1]]}]
    records = [event(i) for i in range(ROWS)]
    for i, record in enumerate(records):
        record["args"].update(shapes[0 if i == 0 else i % 4])
    copies = Copies(tmp_path, records)
    want = [[1] if i % 4 == 1 else None for i in range(ROWS)]
    for query in ("derive v = values(o) | select v", "derive v = values(args.o) | select v"):
        got = copies.ask(lambda v, query=query: v.duql(query).collect().to_dict()["v"])
        assert got == dict.fromkeys(copies.paths, want), query


@pytest.mark.parametrize("case", ["root key", "text beside a number"])
def test_filter_after_the_file_grew(tmp_path, case):
    """The new chunk keeps no bloom of `b`, so the one of the old file must go."""
    records = [event(i) for i in range(ROWS)]
    if case == "root key":
        records[ODD] = odd_event({"args.b": "y5"}, {}, ["b"])
    else:
        records[ODD]["args"]["b"] = "y5"
        records[ODD + 1]["args"]["b"] = 5
    path = tmp_path / "t.pfw.gz"
    write(path, records[:100])
    build(path)
    write(path, records[100:], "ab")
    build(path)
    for text in ('args.b == "y5"', 'b in ["y5", "zz"]'):
        assert event_ids("events")(TraceViewer(str(path)), text) == [ODD], text


def write_texts(path, texts, mode="wb"):
    """One gzip member a text, which may end inside a line."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open(mode) as out:
        for text in texts:
            out.write(gzip.compress(text.encode()))


def last_line_texts(form):
    lines = [json.dumps(event(i)) for i in range(5)]
    lines.append(json.dumps({**event(5), "name": "last", "dur": 90}))
    text = "[\n" + "\n".join(lines)
    return {
        "one member": [text],
        "two records": ["\n".join(lines[-2:])],
        "one record": [lines[-1]],
        "own member": [text.removesuffix(lines[-1]), lines[-1]],
        "split line": [text[:-9], text[-9:]],
        "empty member": [text, ""],
        "bracket": [text + "\n]"],
    }[form]


@pytest.mark.parametrize(
    "form",
    [
        "one member",
        "two records",
        "one record",
        "own member",
        "split line",
        "empty member",
        "bracket",
    ],
)
def test_a_last_line_with_no_newline_is_a_record(tmp_path, form):
    texts = last_line_texts(form)
    ids = [json.loads(s)["id"] for s in "".join(texts).splitlines() if s.startswith("{")]
    copies = Copies(tmp_path, texts, save=write_texts)
    wants = {
        "select args.zid": [(i,) for i in ids],
        'where name == "last" | select args.zid': [(5,)],
        "where args.zid >= 5 | select args.zid": [(5,)],
        "agg { n = count(), s = sum(dur) }": [(len(ids), 90 + 6 * (len(ids) - 1))],
        "group name { n = count() }": sorted(
            [("last", 1)] + [("r", len(ids) - 1)] * (len(ids) > 1)
        ),
        'where name == "last" | agg { n = count(), m = max(ts) }': [(1, 105)],
    }
    for query, want in wants.items():
        got = copies.ask(lambda v, query=query: rows_of(v, query))
        assert got == dict.fromkeys(copies.paths, want), query


@pytest.mark.parametrize("built", [False, True])
def test_a_last_line_that_gets_its_newline_later_is_there_once(tmp_path, built):
    path = tmp_path / "t.pfw.gz"
    lines = [json.dumps(event(i)) for i in range(9)]
    for end, mode, text in (
        (3, "wb", "\n".join(lines[:3])),
        (6, "ab", "\n" + "\n".join(lines[3:6])),
        (6, "ab", "\n"),
        (9, "ab", "\n".join(lines[6:])),
    ):
        write_texts(path, [text], mode)
        if built:
            build(path)
        for _ in range(2):
            view = TraceViewer(str(path))
            assert rows_of(view, "select args.zid") == [(i,) for i in range(end)]
            assert rows_of(view, "agg { n = count() }") == [(end,)]


def test_second_range_filters_the_first(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(i) for i in range(3)])
    view = TraceViewer(str(path))
    query = "time_range 101 .. 102 | time_range 100 .. 109 | select ts"
    assert view.duql(query).collect().to_dict() == {"ts": [101]}


def test_overlap_keeps_absent_and_sparse_columns(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [{**event(0), "args": {"r": 0, "s": "x"}}])
    write(path, [{**event(1), "args": {"r": 1, "a": -3}}], "ab")
    view = TraceViewer(str(path))
    lookup = "lookup (from data | select k = args.r, ts, dur) on args.a == k overlap"
    union = "union (from data | where args.r == 9 | select args.s, u = 1)"
    query = f"{lookup} | select args.s | {union} | select args.s, u"
    assert view.duql(query).collect().to_dict() == {"args.s": ["x", None], "u": [None, None]}


def test_overlap_missing_column_before_side(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(0)])
    query = "lookup (from data | select k = cat, ts, dur, v = args.zid) on cat == k overlap | select args.absent, v"
    got = TraceViewer(str(path)).duql(query).collect().to_dict()
    assert got == {"args.absent": [None], "v": [0]}


def test_shared_scan_any_empty_list(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [{**event(i), "args": {"r": i, "l": a}} for i, a in enumerate([[], [3], [4]])])
    view = TraceViewer(str(path))
    plan = view.duql("where not any(args.l) > 3").group_by("args.r").agg("count")
    got, _ = collect_all([plan, view.select("name")])
    assert sorted(got["args.r"].to_list()) == ["0", "1"]


def test_rename_with_adjacent_trace_field(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [odd_event({}, {"c": {"m": 1}})])
    plan = TraceViewer(str(path)).lazy().sort("args.zid").rename({"args.c.m": "n"})
    assert plan.select("args.b", "n").collect().to_dict() == {"args.b": ["x5"], "n": [1]}
    assert plan.filter(col("n") == 1).select("args.b").collect().to_dict() == {"args.b": ["x5"]}


def test_budget_keeps_unpivot(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(0)])
    plan = TraceViewer(str(path)).duql("select name | unpivot name as k, v")
    assert plan.memory_budget(65536).collect().to_dict() == {"k": ["name"], "v": ["r"]}


def test_bucket_from_first_before_index(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(20), event(-50)])
    view = TraceViewer(str(path))
    plan = view.time_bucket(100, "min").group_by().agg("count")
    assert plan.collect().to_dict() == {"time_bucket": ["50"], "count": [2]}
    assert collect_all([plan, view.select("name")])[0].to_dict() == plan.collect().to_dict()
    plan.materialize()
    assert plan.reconstruct_if_cached().to_dict() == {"time_bucket": ["50"], "count": [2]}

    early = tmp_path / "early.pfw.gz"
    write(early, [event(-75)])
    both = TraceViewer([str(path), str(early)]).filter("ts > 25")
    plan = both.time_bucket(100, "min").group_by().agg("count")
    assert plan.collect().to_dict() == {"time_bucket": ["25"], "count": [2]}


def test_cold_bucket_origins_one_worker(tmp_path):
    paths = [tmp_path / str(i) / "t.pfw.gz" for i in range(10)]
    for i, path in enumerate(paths):
        write(path, [event(i + 20), event(i)])
    child = """
import sys
from dftracer.utils import collect_all
from dftracer.utils.runtime import Runtime
from dftracer.utils.trace import TraceViewer

with Runtime(threads=1) as runtime:
    assert runtime.threads == 1
    views = [TraceViewer(path, runtime=runtime) for path in sys.argv[1:]]
    plans = [v.time_bucket(100, "min").group_by().agg("count") for v in views[:9]]
    assert plans[0].collect().to_dict() == {"time_bucket": ["100"], "count": [2]}
    for i, result in enumerate(collect_all(plans[1:]), 1):
        assert result.to_dict() == {"time_bucket": [str(100 + i)], "count": [2]}
    shared = [views[9].time_bucket(n, "min").group_by().agg("count") for n in range(100, 108)]
    for result in collect_all(shared):
        assert result.to_dict() == {"time_bucket": ["109"], "count": [2]}
"""
    subprocess.run(
        [sys.executable, "-c", child, *paths],
        check=True,
        timeout=300,
        env={**os.environ, "DFTRACER_UTILS_THREADS": "1"},
    )


def test_bucket_ends_at_boundary(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(-6)])
    plan = TraceViewer(str(path)).time_bucket(100).group_by().agg("active")
    assert plan.collect()["time_bucket"].to_list() == ["0"]
    path = tmp_path / "tied.pfw.gz"
    write(path, [{**event(-4), "dur": 104}, {**event(1), "dur": 99}])
    plan = TraceViewer(str(path)).time_bucket(100).group_by().agg("active")
    assert sorted(plan.collect()["time_bucket"].to_list()) == ["0", "100"]


def test_empty_partial_preserves_null_key(tmp_path):
    paths = [str(tmp_path / f"{i}.pfw.gz") for i in range(2)]
    for i, path in enumerate(paths):
        write(tmp_path / path, [event(i)])

    def plan(files):
        return TraceViewer(files).filter("args.zid > 0").group_by("args.a").agg("count")

    parts = [plan(p).aggregate_partial().collect() for p in paths]
    for order in (parts, parts[::-1]):
        assert plan(paths).merge_partials(order).to_dict() == {"args.a": [None], "count": [1]}


def test_flamegraph_roots_follow_each_call(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(0), {**event(10), "cat": "B"}])
    tree = TraceViewer(str(path)).flamegraph(group=("cat",)).collect()
    assert sorted(tree.filter(col("level") == 1)["name"].to_list()) == ["A", "B"]


def test_saved_rows_do_not_count_calls(tmp_path):
    path = tmp_path / "t.pfw.gz"
    calls = {"zid": 1, "dft_cnt": 3, "dur_sum": 60, "dur_min": 10, "dur_max": 30}
    write(path, [event(0), {**event(1, 3), "args": calls}])
    view = TraceViewer(str(path), index_dir=str(tmp_path / "index"))
    view.group_by("args.zid").agg("count").materialize()
    assert view.group_by().agg("count").collect().to_dict() == {"count": [4]}

    path = tmp_path / "zero.pfw.gz"
    write(path, [{**event(0), "ts": 0}, {**event(1, 3), "ts": 1, "args": calls}])
    view = TraceViewer(str(path))
    for origin in ("min", 0):
        plan = view.time_bucket(100, origin).group_by().agg("count")
        assert plan.collect().to_dict() == {"time_bucket": ["0"], "count": [2]}
        plan.materialize()
    assert view.time_bucket(100).group_by().agg("count").collect()["count"].to_list() == [4]


def test_same_second_rewrite(tmp_path):
    path = tmp_path / "t.pfw.gz"
    root = str(tmp_path / "index")
    for dur in (1, 2):
        with gzip.open(path, "wt", compresslevel=0) as out:
            out.write(json.dumps({**event(0), "dur": dur}) + "\n")
        # Windows keeps a file time in steps of 100 ns.
        step = 100 if sys.platform == "win32" else 1
        os.utime(path, ns=(10**18 + dur * step,) * 2)
        if dur == 1:
            with index.Indexer([str(path)], index_dir=root) as builder:
                builder.ensure()
    view = TraceViewer(str(path), index_dir=root)
    assert view.group_by("name").agg("sum:dur").collect()["sum_dur"].to_list() == [2]


@pytest.mark.serial
def test_materialize_releases_closed_roots(tmp_path):
    held = []
    for i in range(20):
        path = tmp_path / str(i) / "t.pfw.gz"
        write(path, [event(i)])
        root = str(path.parent / "index")
        TraceViewer(str(path), index_dir=root).group_by("name").agg("sum:dur").materialize()
        index.close_index_root(root)
        held.append(open_file_count())
    assert max(held[6:]) <= held[5]


def test_add_tier_to_whole_second_trace(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(0)])
    os.utime(path, ns=(10**18 + 123456789,) * 2)
    with index.Indexer([str(path)], require_bloom=False, extensions=["zonemap"]) as builder:
        builder.ensure()
    os.utime(path, ns=(10**18,) * 2)
    with index.Indexer([str(path)], require_bloom=True) as builder:
        assert len(builder.status().needs_work) == 1
        builder.ensure()
        assert not builder.status().needs_work
        builder.ensure()
        assert not builder.status().needs_work


def test_partial_needs_shared_origin(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(0), event(50)])
    view = TraceViewer(str(path)).time_bucket(100, "min")
    with pytest.raises(ValueError, match="numeric origin"):
        view.group_by().agg("count").aggregate_partial().collect()
    with pytest.raises(ValueError, match="numeric origin"):
        view.flamegraph_partial().collect()


@pytest.mark.parametrize(
    ("schema", "start", "negative"),
    [
        ("bucket_clock", 250, True),
        (None, 1700000000000000123, False),
        ("bucket_clock", 1700000000000000123, False),
        ("bucket_clock", 1700000000000000123, True),
    ],
)
def test_exact_bucket_minimum(tmp_path, schema, start, negative):
    times = [start, start + 50, start + 120]
    if schema:
        schemas.register({"id": schema, "fields": {schema: {"type": "int", "role": "time"}}})
        if negative:
            times.insert(0, -50)
        records = [{schema: t} for t in times]
    else:
        records = [{**event(i), "ts": t} for i, t in enumerate(times)]
    copies = Copies(tmp_path, records, schema)
    for _ in range(2):
        results = copies.ask(
            lambda v: v.time_bucket(100, "min").group_by().agg("count").collect().to_dict()
        )
        for result in results.values():
            assert sorted(zip(result["time_bucket"], result["count"])) == [
                (str(start), 2),
                (str(start + 100), 1),
            ]


@pytest.mark.parametrize("kind", ["string", "int", "float"])
@pytest.mark.parametrize(
    "route",
    [
        "count",
        "busy",
        "partial",
        "saved",
        "min",
        "range",
        "rollup",
        "shared",
        "sink_trace",
        "materialize",
    ],
)
def test_bucket_time_role(tmp_path, kind, route):
    schema = "raw_clock_" + kind
    schemas.register(
        {
            "id": schema,
            "fields": {
                schema: {"type": kind, "role": "time"},
                "n": {"type": "string", "role": "name"},
                "length": {"type": "int", "role": "duration"},
            },
        }
    )
    times = {
        "null": None,
        "bool": True,
        "digits": "5",
        "bad": "bad",
        "negative": -1,
        "overflow": 1e20,
        "old": "1969-12-31T00:00:00Z",
    }
    if kind == "string":
        times.update(number=5, valid="1970-01-01T00:00:00.000150Z")
        expected = {"valid": 150}
    else:
        times.update(fraction=50.5, valid=150)
        expected = {"fraction": 51, "valid": 150}
        if route in ("sink_trace", "materialize"):
            times["upper"] = expected["upper"] = 2**64 - 1
            times["past_upper"] = 2**64
    records = [{"n": name, schema: t, "length": 2} for name, t in times.items()]
    records.append({"n": "missing", "length": 2})
    if route == "sink_trace":
        field = "args." + schema
        schema += "_events"
        schemas.register({"id": schema, "fields": {field: {"type": kind, "role": "time"}}})
        records = [
            {"name": row["n"], "cat": "A", "pid": 1, "tid": 1, "ts": i, "ph": 1, "args": row}
            for i, row in enumerate(records)
        ]
    copies = Copies(tmp_path, records, schema)

    def read(view):
        if route == "range":
            return view.time_range(0, 2**64).select("n").collect()
        if route == "sink_trace":
            path = str(tmp_path / "out.pfw.gz")
            view.time_range(0, 2e20).sink_trace(path, mode="overwrite")
            return TraceViewer(path, record_schema=schema).select("name").collect()
        if route == "materialize":
            window = view.time_range(0, 2e20)
            window.materialize()
            parts = window.mv_source()
            assert parts
            return TraceViewer(parts, record_schema=schema).select("n").collect()
        plan = (
            view.time_bucket(100, "min" if route == "min" else 0)
            .group_by("n")
            .agg("busy" if route == "busy" else "count")
        )
        if route == "partial":
            return plan.merge_partials([plan.aggregate_partial().collect()])
        if route == "shared":
            result, plain = collect_all([plan, view.select("n")])
            assert len(plain["n"]) == len(records)
            return result
        if route == "rollup":
            plan.materialize()
            return view.time_bucket(100, 0).group_by().agg("count").collect()
        if route == "saved":
            plan.materialize()
            return plan.reconstruct_if_cached()
        return plan.collect()

    for source, frame in copies.ask(read).items():
        if route == "rollup":
            assert sorted(zip(frame["time_bucket"], frame["count"])) == sorted(
                (str(t - t % 100), 1) for t in expected.values()
            ), source
            continue
        label = "name" if route == "sink_trace" else "n"
        assert sorted(frame[label].to_list()) == sorted(expected), source
        if route in ("range", "sink_trace", "materialize"):
            continue
        origin = min(expected.values()) if route == "min" else 0
        assert dict(zip(frame["n"], frame["time_bucket"])) == {
            k: str(t - (t - origin) % 100) for k, t in expected.items()
        }, source
        if route == "busy":
            assert frame["busy"].to_list() == [2] * len(expected)


def test_minimum_from_raw_times_on_shards(tmp_path):
    schema = "raw_shard_clock"
    schemas.register({"id": schema, "fields": {schema: {"type": "int", "role": "time"}}})
    paths = []
    for i, times in enumerate([["5", 50.5, 150], [251, 252]]):
        path = tmp_path / f"{i}.pfw.gz"
        write(path, [{schema: t} for t in times])
        build(path, schema)
        paths.append(str(path))
    view = TraceViewer(paths, record_schema=schema)
    plan = view.time_bucket(100, "min").group_by().agg("count")
    origin = plan._bucket_origin()
    assert origin == 51
    shards = [
        TraceViewer(p, record_schema=schema).time_bucket(100, origin).group_by().agg("count")
        for p in paths
    ]
    parts = [s.aggregate_partial().collect() for s in shards]
    for result in (plan.collect(), shards[0].merge_partials(parts)):
        assert sorted(zip(result["time_bucket"], result["count"])) == [("251", 2), ("51", 2)]


@pytest.mark.parametrize(("scale", "origin"), [(2.0, 10**18), (0.5, 2**63 - 10)])
def test_scaled_bucket_large_origin(tmp_path, scale, origin):
    path = tmp_path / "t.pfw.gz"
    write(path, [{**event(0), "ts": 5, "dur": 30}])
    view = TraceViewer(str(path)).time_scale(scale)
    for ops in [("busy", "utilization"), ("count",)]:
        expected = view.time_bucket(100, origin % 100).group_by().agg(*ops).collect().to_dict()
        result = view.time_bucket(100, origin).group_by().agg(*ops).collect().to_dict()
        assert result == expected
        if scale == 2.0 and "busy" in ops:
            assert result["time_bucket"] == ["0"]
            assert result["busy"] == [30]
            assert result["utilization"] == [0.6]


def test_large_bucket_start_in_shared_and_clipped_aggregates(tmp_path):
    path = tmp_path / "t.pfw.gz"
    start = 1700000000000000123
    write(path, [{**event(i), "ts": start + i} for i in (0, 50, 120)])
    view = TraceViewer(str(path))
    plan = view.time_bucket(100, start).group_by()
    counts, active = collect_all([plan.agg("count"), plan.agg("active")])
    assert sorted(zip(counts["time_bucket"], counts["count"])) == [
        (str(start), 2),
        (str(start + 100), 1),
    ]
    assert sorted(active["time_bucket"].to_list()) == [str(start), str(start + 100)]


def test_bucket_crossing_zero_clips_utilization(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [{**event(0), "ts": 5, "dur": 10}])
    plan = TraceViewer(str(path)).time_bucket(100, 20).group_by().agg("utilization")
    assert plan.collect()["utilization"].to_list() == [0.5]


@pytest.mark.parametrize(
    ("start", "duration", "width", "scale", "expected"),
    [
        (2**63 - 5, 7, 10, 1, 9223372036854775800),
        (2**63 - 5, 15, 100, 1, 9223372036854775800),
        (2**63 - 5, 15, 10, 1, None),
        (2**63 + 1, 1, 10, 1, 9223372036854775800),
        (2**64 - 5, 12, 10, 1, None),
        (4, 2**64 - 1, 10, 1, None),
        (0, 2**63 - 1, 1, 1, None),
        (2**63 - 5, 7, 100, 1e-18, 0),
    ],
)
def test_occupancy_at_integer_limits(tmp_path, start, duration, width, scale, expected):
    path = tmp_path / "t.pfw.gz"
    write(path, [{**event(0), "ts": start, "dur": duration}])
    child = """
import json
import sys
from dftracer.utils.trace import TraceViewer

path, width, scale = sys.argv[1:]
view = TraceViewer(path).time_scale(float(scale)).time_bucket(int(width), 0)
try:
    result = view.group_by().agg("busy", "active").collect().to_dict()
except ValueError as error:
    result = str(error)
print(json.dumps(result))
"""
    output = subprocess.check_output(
        [sys.executable, "-c", child, path, str(width), str(scale)], timeout=300
    )
    got = json.loads(output)
    if expected is None:
        assert isinstance(got, str) and ("occupancy" in got or "time bucket" in got)
    else:
        assert got == {
            "time_bucket": [str(expected)],
            "busy": [duration],
            "active": [1],
            "busy_cell_us": [0],
        }


@pytest.mark.parametrize("with_zero", [False, True])
def test_origin_after_delete(tmp_path, with_zero):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(400)])
    build(path)
    files = [str(path)]
    if with_zero:
        zero = tmp_path / "a.pfw.gz"
        write(zero, [{**event(0), "ts": 0}])
        build(zero)
        files.insert(0, str(zero))
    view = TraceViewer(files)
    plan = view.time_bucket(100, "min").group_by().agg("count")
    path.unlink()
    with pytest.raises(DFTUtilsNotFoundError, match=path.name):
        plan._bucket_origin()
    with pytest.raises(DFTUtilsNotFoundError, match=path.name):
        view.select("ts").collect()


def test_origin_after_rewrite(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(400)])
    build(path)
    view = TraceViewer(str(path))
    write(path, [event(50), event(80)])
    plan = view.time_bucket(100, "min").group_by().agg("count")
    got = plan.collect().to_dict()
    assert view.select("ts").collect()["ts"].to_list() == [150, 180]
    assert got == {"time_bucket": ["150"], "count": [2]}


def test_intersect_time_ranges(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(i) for i in range(4)])
    view = TraceViewer(str(path)).time_range(100, 102)
    assert view.time_range(101, 104).select("ts").collect()["ts"].to_list() == [101]
    empty = view.time_range(102, 104)
    assert empty.select("ts").collect().num_rows == 0
    assert empty.group_by("name").agg("utilization").collect().num_rows == 0


@pytest.mark.parametrize(
    "query",
    [
        "sort ts | select name, args.p | unpivot name as k, v | take 1",
        "sort ts | group name { n = count_distinct(ts) }",
        "group ts { n = count() } | unpivot n as k, v | take 1",
    ],
)
def test_budget_reaches_inner_operation(tmp_path, monkeypatch, query):
    path = tmp_path / "t.pfw.gz"
    write(path, [{**event(i), "args": {"p": "p" * 128}} for i in reversed(range(8192))])
    plan = TraceViewer(str(path)).duql(query)
    monkeypatch.setenv("DFTRACER_UTILS_SPILL_DIR", str(path / "bad"))
    with pytest.raises(Exception, match="DFTRACER_UTILS_SPILL_DIR"):
        plan.memory_budget(256 * 1024).collect()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_child_reopens_cached_store(tmp_path):
    path = tmp_path / "t.pfw.gz"
    write(path, [event(0)])
    child = """
import os
import sys
from dftracer.utils.trace import TraceViewer

plan = TraceViewer(sys.argv[1]).group_by("name").agg("sum:dur")
plan.materialize()
pid = os.fork()
if pid == 0:
    fresh = TraceViewer(sys.argv[1]).group_by("name").agg("sum:dur")
    assert fresh.reconstruct_if_cached()["sum_dur"].to_list() == [6]
    os._exit(0)
assert os.waitpid(pid, 0)[1] == 0
"""
    run = subprocess.run(
        [sys.executable, "-c", child, path], check=True, timeout=300, capture_output=True
    )
    assert b"handle belongs to the parent" not in run.stderr
