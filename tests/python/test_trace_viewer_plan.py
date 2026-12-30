# SPDX-License-Identifier: MIT
"""TraceViewer as a LazyFrame: one collect, absorbed ops, lazy indexing,
lazy results, collect_all and sessions."""

import gzip
import json
import os

import pytest

import dftracer.utils as dft
from dftracer.utils import F, LazyFrame, LazyResult, LazyScalar, col
from dftracer.utils._enums import DType
from dftracer.utils.errors import DFTUtilsValueError
from dftracer.utils.trace import TraceViewer

# Two lanes of nested calls: "step" holds "read", which holds "decode"; then a
# sibling "write". 32 events, 16 POSIX.
LANES = (1, 2)
STEPS = 4
EVENTS = (
    ("step", "APP", 0, 900),
    ("read", "POSIX", 10, 400),
    ("decode", "APP", 20, 100),
    ("write", "POSIX", 500, 300),
)


@pytest.fixture
def trace(tmp_path):
    path = str(tmp_path / "nested.pfw.gz")
    with gzip.open(path, "wt") as f:
        for tid in LANES:
            for k in range(STEPS):
                t0 = 1000 + k * 1000
                for name, cat, off, dur in EVENTS:
                    f.write(
                        json.dumps(
                            {
                                "ph": 1,
                                "name": name,
                                "cat": cat,
                                "pid": 1,
                                "tid": tid,
                                "ts": t0 + off,
                                "dur": dur,
                                "args": {"size": dur * 2},
                            }
                        )
                        + "\n"
                    )
    return path


@pytest.fixture
def tv(trace):
    return TraceViewer(trace)


def _rows(frame, cols):
    data = frame.to_dict()
    return sorted(zip(*(data[c] for c in cols)))


class TestDuqlPipeline:
    QUERY = "where dur > $min | sort ts, name | take $n | select name, dur"

    def test_pipeline_with_parameters(self, tv):
        out = tv.duql(self.QUERY, min=350, n=3).collect().to_dict()
        assert list(zip(out["name"], out["dur"])) == [
            ("step", 900),
            ("step", 900),
            ("read", 400),
        ]

    def test_durations_take_the_role_unit(self, tv):
        assert tv.duql("where dur > 0.35ms").collect().height == 16

    def test_explain_lists_the_steps(self, tv):
        plan = tv.explain_duql(self.QUERY, min=350, n=3)
        assert plan.splitlines() == [
            "scan filter: dur > 350 (pushed)",
            "scan select: ts, name, dur",
            "scan order: file, then line",
            "sort_by_multi ts, name",
            "head 3",
            "select name, dur",
        ]

    def test_bad_parameter_type(self, tv):
        with pytest.raises(TypeError):
            tv.duql(self.QUERY, min={"a": 1}, n=3)
        with pytest.raises(DFTUtilsValueError, match=r"\$min holds a list"):
            tv.duql(self.QUERY, min=[1], n=3)
        with pytest.raises(OverflowError):
            tv.duql(self.QUERY, min=-(2**70), n=3)

    def test_stage_of_a_later_release(self, tv):
        with pytest.raises(DFTUtilsValueError, match="Unknown function 'myplug.sessions'"):
            tv.duql("where dur > 1 | call myplug.sessions(gap = 5)")

    def test_semi_join_arrow_and_lookup(self, tv):
        semi = tv.duql('where name in (from data | where cat == "POSIX" | select name)')
        assert semi.collect().height == 16
        cats = "let cats = where dur == 400 | select name, c = cat; "
        arrow = tv.duql(cats + 'where name -> cats.c == "POSIX"')
        assert set(arrow.collect().to_dict()["name"]) == {"read"}
        assert arrow.collect().height == 8
        looked = tv.duql(
            cats + "where tid == 1 and ts < 2000 | lookup cats on name | select name, c"
        )
        out = looked.collect().to_dict()
        assert list(zip(out["name"], out["c"])) == [
            ("step", None),
            ("read", "POSIX"),
            ("decode", None),
            ("write", None),
        ]
        plan = tv.explain_duql(cats + 'where name -> cats.c == "POSIX"')
        assert "side cats: from data" in plan
        assert "name in (keys of cats) (pushed)" in plan

    def test_folded_aggregates_and_array_functions(self, tv):
        q = (
            "where tid == 1 | group name { d = count_distinct(ts), c = collect(dur),"
            " a = arg_max(ts, size) } | sort name"
        )
        out = tv.duql(q).collect().to_dict()
        assert out["name"] == ["decode", "read", "step", "write"]
        assert out["d"] == [STEPS] * 4
        assert out["c"][1] == [400] * STEPS
        assert out["a"][2] == 1000
        assert "group fold over" in tv.explain_duql(q)
        parts = tv.duql('where tid == 1 | derive p = split(name, "e") | select name, p | take 1')
        assert parts.collect().to_dict()["p"] == [["st", "p"]]

    def test_group_with_a_parameter(self, tv):
        q = "where dur > $min | group name { n = count(), t = sum(dur) }"
        out = tv.duql(q, min=350).collect().to_dict()
        rows = tv.duql("where dur > 350").collect().to_dict()
        want = {}
        for name, dur in zip(rows["name"], rows["dur"]):
            n, t = want.get(name, (0, 0))
            want[name] = (n + 1, t + dur)
        assert out["name"] == sorted(want)
        assert list(zip(out["n"], out["t"])) == [want[n] for n in out["name"]]
        assert "group (trace plan)" in tv.explain_duql(q, min=350)


class TestOneCollect:
    def test_collect_returns_a_dataframe(self, tv):
        out = tv.filter('cat == "POSIX"').collect()
        assert isinstance(out, dft.DataFrame)
        assert out.height == 16

    def test_trace_group_by_and_agg(self, tv):
        out = tv.group_by("name").agg("count", F.dur.sum()).collect()
        assert _rows(out, ["name", "count", "sum_dur"]) == [
            ("decode", 8, 800),
            ("read", 8, 3200),
            ("step", 8, 7200),
            ("write", 8, 2400),
        ]

    def test_expression_filter_on_events(self, tv):
        assert tv.filter(col("dur") > 350).collect().height == 16

    def test_expression_filter_on_an_aggregation_filters_rows(self, tv):
        out = tv.group_by("name").agg(F.dur.sum()).filter(col("sum_dur") > 3000).collect()
        assert sorted(out.to_dict()["name"]) == ["read", "step"]


class TestTypes:
    def test_absorbed_ops_keep_the_trace_type(self, tv):
        for plan in (
            tv.filter("dur > 1"),
            tv.select("name", "dur"),
            tv.sort_by("ts"),
            tv.head(3),
            tv.offset(2),
            tv.with_column("d2", col("dur") * 2),
            tv[["name"]],
            tv[1:3],
        ):
            assert isinstance(plan, TraceViewer)

    def test_other_ops_are_plain_lazyframes(self, tv):
        joined = tv.join(tv.select("name", "cat"), on="name")
        assert type(joined) is LazyFrame
        assert type(tv.flamegraph()) is LazyFrame
        assert type(tv.unique("name")) is LazyFrame

    def test_trace_builder_after_a_generic_op_names_it(self, tv):
        with pytest.raises(DFTUtilsValueError, match="sort_by"):
            tv.sort_by("ts").phase("events")

    def test_terminal_names_the_op_it_cannot_take(self, tv):
        with pytest.raises(DFTUtilsValueError, match="sort_by"):
            tv.sort_by("ts").flamegraph()
        with pytest.raises(DFTUtilsValueError, match="aggregates"):
            tv.group_by("name").agg("count").flamegraph()
        with pytest.raises(DFTUtilsValueError, match="group_by or agg"):
            tv.aggregate_partial()


class TestColumnsAndSchema:
    def test_columns_and_schema_are_properties(self, tv):
        plan = tv.select("name", "dur")
        assert plan.columns == ["name", "dur"]
        assert plan.schema == {"name": DType.STRING, "dur": DType.UINT64}

    def test_aggregation_schema_without_a_scan(self, tv):
        plan = tv.group_by("name").agg("count")
        assert plan.columns == ["name", "count"]
        assert plan.schema["count"] == DType.INT64

    def test_select_reads_an_arg_the_index_does_not_list(self, tv):
        out = tv.select("name", "size").collect()
        assert out.columns == ["name", "args.size"]
        assert sorted(set(out.to_dict()["args.size"])) == [200, 600, 800, 1800]

    def test_column_info_reads_the_index(self, trace, tv):
        with dft.index.Indexer(files=[trace]) as indexer:
            indexer.ensure()
        info = tv.column_info()
        assert info["dur"] == "int64"
        assert "size" in info


class TestLazyIndexing:
    def test_getitem_forms(self, tv):
        assert tv[["name", "dur"]].columns == ["name", "dur"]
        assert tv[tv["dur"] > 350].collect().height == 16
        assert tv["dur"].name == "dur"
        assert tv.sort_by("ts")[2:5].collect().height == 3
        with pytest.raises(KeyError):
            tv["nope"]
        with pytest.raises(ValueError):
            tv[::2]

    def test_bound_column_reductions_are_lazy_scalars(self, tv):
        mean = tv["dur"].mean()
        assert isinstance(mean, LazyScalar)
        assert mean.collect() == 425.0
        assert tv.filter('cat == "APP"')["dur"].max().collect() == 900
        assert tv["dur"].count().collect() == 32


class TestTerminals:
    def test_flamegraph_is_a_plan(self, tv):
        top = tv.flamegraph().filter(col("level") == 1).collect()
        assert _rows(top, ["name", "total"]) == [("step", 7200.0)]

    def test_containment_collects_both_frames(self, tv):
        both = tv.containment().collect()
        assert both.call_tree.height == 32
        assert _rows(both.flamegraph, ["name", "level"]) == _rows(
            tv.flamegraph().collect(), ["name", "level"]
        )

    def test_partials_merge_to_the_result(self, tv):
        part = tv.flamegraph_partial().collect()
        assert isinstance(part, bytes)
        merged = TraceViewer.merge_flamegraph_partials([part, part])
        assert _rows(merged, ["name", "level"]) == _rows(
            tv.flamegraph().collect(), ["name", "level"]
        )
        agg = tv.group_by("name").agg("count")
        out = agg.merge_partials([agg.aggregate_partial().collect()])
        assert _rows(out, ["name", "count"]) == _rows(agg.collect(), ["name", "count"])

    def test_sink_eager_and_lazy(self, tv, tmp_path):
        path = str(tmp_path / "posix.pfw.gz")
        summary = tv.filter('cat == "POSIX"').sink_trace(path)
        assert (summary.rows, summary.kind, summary.part_count) == (16, "events", 1)
        assert TraceViewer(path).collect().height == 16
        lazy = tv.filter('cat == "APP"').sink_trace(str(tmp_path / "app.pfw.gz"), lazy=True)
        assert isinstance(lazy, LazyResult)
        assert lazy.collect().rows == 16

    def test_statistics(self, tv):
        stats = tv.statistics()
        assert stats["duration_count"] == 32
        assert stats["duration_mean_us"] == 425.0

    def test_resolution_on_occupancy(self, tv):
        out = tv.time_range(0, 10000).group_by("name").agg(F.dur.busy(resolution="1ms")).collect()
        assert set(out.columns) >= {"name", "busy"}
        with pytest.raises(ValueError, match="one resolution"):
            tv.group_by("name").agg(F.dur.busy(resolution=1), F.dur.active(resolution=2))

    def test_compare(self, tv):
        base = tv.group_by("name").agg("count")
        out = base.compare(tv.filter('cat == "POSIX"')).collect()
        assert _rows(out, ["name", "l_count", "r_count"]) == [
            ("decode", 8, None),
            ("read", 8, 8),
            ("step", 8, None),
            ("write", 8, 8),
        ]


class TestCollectAll:
    def test_mixed_roots_in_order(self, tv, tmp_path):
        path = str(tmp_path / "app.pfw.gz")
        fg, both, stats, rows, mean = dft.collect_all(
            [
                tv.flamegraph(),
                tv.containment(),
                tv.filter('cat == "APP"').sink_trace(path, lazy=True),
                tv.filter('cat == "POSIX"'),
                tv["dur"].mean(),
            ]
        )
        assert _rows(fg, ["name", "level"]) == _rows(both.flamegraph, ["name", "level"])
        assert both.call_tree.height == 32
        assert stats.rows == 16
        assert rows.height == 16
        assert mean == 425.0

    def test_session(self, tv, tmp_path):
        path = str(tmp_path / "posix.pfw.gz")
        with tv.session() as s:
            by_name = s.collect(tv.group_by("name").agg("count"))
            both = s.collect(tv.containment())
            written = s.sink_trace(tv.filter('cat == "POSIX"'), path)
        assert by_name.result().height == 4
        assert both.result().call_tree.height == 32
        assert written.result().rows == 16
        assert TraceViewer(path).collect().height == 16
        with pytest.raises(RuntimeError):
            s.collect(tv)

    def test_session_materialize_serves_later_reads(self, tv, tmp_path):
        agg = tv.rollup_root(str(tmp_path / "rollups")).group_by("name").agg("count")
        assert agg.mv_source() == []
        s = tv.session()
        built = s.materialize(agg)
        s.execute()
        assert isinstance(built.result(), dict)
        assert _rows(agg.collect(), ["name", "count"]) == _rows(
            tv.group_by("name").agg("count").collect(), ["name", "count"]
        )


class TestRuntimeAndStream:
    def test_stream_chunks(self, tv):
        sizes = [c.height for c in tv.stream(10)]
        assert sum(sizes) == 32

    def test_runtime_runs_the_plan(self, trace):
        rt = dft.runtime.Runtime(threads=2)
        try:
            viewer = TraceViewer(trace, runtime=rt)
            assert viewer.filter('cat == "POSIX"').collect().height == 16
            assert viewer.group_by("name").agg("count").sort_by("name").collect().height == 4
        finally:
            rt.shutdown()
        assert rt.get_progress()["completed"] >= 2

    def test_directory_input(self, trace):
        viewer = TraceViewer(os.path.dirname(trace))
        assert viewer.collect().height == 32


@pytest.fixture
def sparse_trace(tmp_path):
    """Events whose ``args.x`` is a number, null or missing."""
    path = str(tmp_path / "sparse.pfw.gz")
    cells = [{"x": 5}, {}, {"x": None}, {"x": 7}, {"x": 5}]
    with gzip.open(path, "wt") as f:
        for i, cell in enumerate(cells):
            event = {"name": "n", "cat": "c", "pid": 1, "tid": 1, "ph": "X", "ts": i, "dur": 1}
            f.write(json.dumps({"id": i, **event, "args": {"r": i, **cell}}) + "\n")
    return path


@pytest.mark.parametrize("scanned", [False, True])
def test_a_pushed_filter_keeps_the_rows_the_engine_keeps(sparse_trace, scanned):
    if scanned:
        TraceViewer(sparse_trace).collect()
    x, r = col("args.x"), col("args.r")
    inf = float("inf")
    cases = {
        "not in": (~x.is_in([5]), [1, 2, 3]),
        "not in nothing": (~x.is_in([]), [0, 1, 2, 3, 4]),
        "in nothing": (x.is_in([]), []),
        "not in and": (~(x.is_in([5]) & (r >= 0)), [1, 2, 3]),
        "not in or": (~(x.is_in([5]) | (r > 3)), [1, 2, 3]),
        "not not in": (~~x.is_in([5]), [0, 4]),
        "not equal": (~(x == 5), [3]),
        "below inf": (x < inf, [0, 3, 4]),
        "above -inf": (x > -inf, [0, 3, 4]),
        "not inf": (x != inf, [0, 3, 4]),
        "inf": (x == inf, []),
    }
    for name, (predicate, want) in cases.items():
        plan = TraceViewer(sparse_trace).lazy().select("args.r", "args.x")
        assert sorted(plan.filter(predicate).collect()["args.r"].to_list()) == want, name
        held = plan.collect().lazy().filter(predicate).collect()
        assert sorted(held["args.r"].to_list()) == want, name


_INF, _NAN = float("inf"), float("nan")
_X, _S, _T = col("args.x"), col("args.s"), col("args.t")
_ORDER = ("__lt__", "__le__", "__gt__", "__ge__", "__eq__", "__ne__")


def _number_shapes():
    out = {f"{op} {v}": getattr(_X, op)(v) for v in (5, 7.5, _INF, -_INF, _NAN) for op in _ORDER}
    for values in ([5], [5, 7.5], [-3, 0], [], [_NAN], [5, _INF], [_NAN, 5.0]):
        out[f"in {values}"] = _X.is_in(values)
        out[f"not in {values}"] = _X.not_in(values)
    out["between"] = _X.is_between(0, 5)
    out["known"] = _X.is_not_null()
    return out


def _text_shapes():
    out = {f"{op} {v}": getattr(_S, op)(v) for v in ("ab", "a_b") for op in _ORDER}
    for values in (["ab"], ["ab", "a_b"], []):
        out[f"in {values}"] = _S.is_in(values)
        out[f"not in {values}"] = _S.not_in(values)
    for text in ("a_", "a\\", "%", "b", ""):
        out[f"contains {text}"] = _S.contains(text)
        out[f"icontains {text}"] = _S.contains(text, case=False)
        out[f"starts {text}"] = _S.starts_with(text)
        out[f"ends {text}"] = _S.ends_with(text)
    for pattern in ("a_b", "a\\_b", "a\\\\b", "A%", "%"):
        out[f"like {pattern}"] = _S.like(pattern)
        out[f"ilike {pattern}"] = _S.ilike(pattern)
    for pattern in ("a.b", "^a", "B$"):
        out[f"regex {pattern}"] = _S.regex(pattern)
    out["contains column"] = _S.contains(_T)
    out["starts column"] = _S.starts_with(_T)
    return out


@pytest.mark.parametrize("kind", ["int", "float", "text"])
def test_a_viewer_filter_keeps_the_rows_the_plan_and_the_frame_keep(tmp_path, kind):
    cells = {
        "int": [{"x": 5}, {}, {"x": None}, {"x": 7}, {"x": 5}, {"x": -3}, {"x": 0}],
        "float": [{"x": 5.0}, {}, {"x": None}, {"x": 7.5}, {"x": -0.0}, {"x": 1e300}],
        "text": [
            {"s": "ab", "t": "a"},
            {},
            {"s": None, "t": "a"},
            {"s": "AB", "t": "B"},
            {"s": "a_b", "t": "_"},
            {"s": "a\\b", "t": "x"},
            {"s": "a%b"},
        ],
    }[kind]
    with gzip.open(tmp_path / "a.pfw.gz", "wt") as f:
        for i, cell in enumerate(cells):
            event = {"name": "n", "cat": "c", "pid": 1, "tid": 1, "ph": "X", "ts": i, "dur": 1}
            # 1e400 is valid JSON, which reads as inf.
            line = json.dumps({"id": i, **event, "args": {"r": i, **cell}})
            f.write(line.replace("1e+300", "1e400") + "\n")
    names = ["args.r", "args.s", "args.t"] if kind == "text" else ["args.r", "args.x"]
    shapes = _text_shapes() if kind == "text" else _number_shapes()
    other = _S == "AB" if kind == "text" else _X > 6
    viewer = TraceViewer(str(tmp_path))
    held = viewer.lazy().select(*names).collect()

    def rows(frame):
        return sorted(frame["args.r"].to_list())

    for name, shape in shapes.items():
        forms = (shape, ~shape, ~~shape, shape | other, ~(shape | other), other & ~shape)
        for at, form in enumerate(forms):
            want = rows(held.filter(form))
            assert rows(viewer.filter(form).select(*names).collect()) == want, (name, at)
            assert rows(viewer.lazy().select(*names).filter(form).collect()) == want, (name, at)


def _lines(path, cells, **event):
    base = {"name": "n", "cat": "c", "pid": 1, "tid": 1, "ph": "X", "dur": 5, **event}
    with gzip.open(path, "wt") as f:
        for i, cell in enumerate(cells):
            f.write(json.dumps({"id": i, "ts": i, **base, "args": {"r": i, "x": cell}}) + "\n")


@pytest.mark.parametrize("cells", [[1, 2, 3, 0, None, -1], [1.0, 2.5, 3.0, 0.0, None]])
def test_a_bool_in_a_list_is_a_number_as_in_the_engine(tmp_path, cells):
    _lines(tmp_path / "a.pfw.gz", cells)
    viewer = TraceViewer(str(tmp_path))
    held = viewer.lazy().select("args.r", "args.x").collect()
    lists = (
        [True, 2],
        [2, True],
        [False, 3],
        [True, 2.5],
        [2.5, False],
        [True],
        [False],
        [True, False],
        [True, False, 2, 2.5],
    )
    for values in lists:
        for name, form in {
            "in": _X.is_in(values),
            "not": ~_X.is_in(values),
            "not in": _X.not_in(values),
            "not not in": ~_X.not_in(values),
        }.items():
            want = held.filter(form)["args.r"].to_list()
            pushed = viewer.lazy().select("args.r", "args.x").filter(form).collect()
            assert pushed["args.r"].to_list() == want, (values, name)
            got = viewer.filter(form).select("args.r").collect()
            assert got["args.r"].to_list() == want, (values, name)


def test_a_viewer_keeps_the_true_and_false_of_a_record_for_a_bool_in_a_list(tmp_path):
    cells = [True, False, None, 1, 0, 2]
    _lines(tmp_path / "a.pfw.gz", cells)
    viewer = TraceViewer(str(tmp_path))

    def rows(form):
        return viewer.filter(form).select("args.r").collect()["args.r"].to_list()

    for values in ([True], [False], [True, 2], [2, True], [True, False], [False, 2.5]):
        want = [i for i, x in enumerate(cells) if x is not None and x in values]
        rest = [i for i in range(len(cells)) if i not in want]
        assert rows(_X.is_in(values)) == want, values
        assert rows(~_X.is_in(values)) == rows(_X.not_in(values)) == rest, values


def test_a_list_of_numbers_and_text_is_refused_on_both_ways():
    for values in ([1, "a"], ["a", 1], [True, "a"], [2.5, "a"]):
        with pytest.raises(TypeError, match="all numbers .* or all strings"):
            _X.is_in(values)


def test_a_list_above_int64_keeps_the_same_rows_on_both_ways(tmp_path):
    big = 2**63 + 5
    _lines(tmp_path / "a.pfw.gz", [1, 2, big, big + 1, 2**64 - 1, 0])
    viewer = TraceViewer(str(tmp_path))
    plan = viewer.lazy().select("args.r", "args.x")
    # No duql text holds such a number, so the engine filters, which needs the
    # types that the first scan finds.
    assert plan.collect().height == 6
    for values, want in (([big], [2]), ([1, big], [0, 2]), ([True, 2**64 - 1], [0, 4])):
        rest = [i for i in range(6) if i not in want]
        for form, rows in ((_X.is_in(values), want), (~_X.is_in(values), rest)):
            assert plan.filter(form).collect()["args.r"].to_list() == rows, values
            got = viewer.filter(form).select("args.r").collect()
            assert got["args.r"].to_list() == rows, values


def test_a_list_of_a_float_and_the_largest_int64_filters_on_both_ways(tmp_path):
    _lines(tmp_path / "a.pfw.gz", [0.5, 2.0])
    viewer = TraceViewer(str(tmp_path))
    form = _X.is_in([2**63 - 1, 0.5])
    assert viewer.filter(form).select("args.r").collect()["args.r"].to_list() == [0]
    plan = viewer.lazy().select("args.r", "args.x")
    assert plan.filter(form).collect()["args.r"].to_list() == [0]


@pytest.mark.parametrize("scanned", [False, True])
def test_a_filter_finds_a_text_that_holds_a_nul(tmp_path, scanned):
    cells = ["a\x00b", "a", "a_b", "\x00", "a\x00", None]
    _lines(tmp_path / "a.pfw.gz", cells)
    if scanned:
        TraceViewer(str(tmp_path)).collect()
    viewer = TraceViewer(str(tmp_path))
    texts = [c for c in cells if c is not None]
    for text in texts:
        at = cells.index(text)
        others = [i for i in range(len(cells)) if i != at]
        for form, want in (
            (_X == text, [at]),
            (_X.is_in([text]), [at]),
            (_X.is_in(["none", text]), [at]),
            (~_X.is_in([text]), others),
            (_X.not_in([text]), others),
            (_X.starts_with(text), [i for i, c in enumerate(cells) if c and c.startswith(text)]),
        ):
            got = viewer.filter(form).select("args.r").collect()
            assert got["args.r"].to_list() == want, (text, want)
            lazy = viewer.lazy().select("args.r", "args.x").filter(form).collect()
            assert lazy["args.r"].to_list() == want, (text, want)
        got = viewer.duql("where args.x == $t", t=text).select("args.r").collect()
        assert got["args.r"].to_list() == [at]
        got = viewer.duql("where args.x in $t", t=[text]).select("args.r").collect()
        assert got["args.r"].to_list() == [at]


def test_a_viewer_filters_the_fields_as_the_record_holds_them(tmp_path):
    _lines(tmp_path / "a.pfw.gz", [1, 2, 3])
    viewer = TraceViewer(str(tmp_path))
    scaled = viewer.time_scale(2)

    def rows(v, form):
        return v.filter(form).select("args.r").collect()["args.r"].to_list()

    every = [0, 1, 2]
    ph, dur, ts = col("ph"), col("dur"), col("ts")
    for form, want in (
        (ph == "X", every),
        (ph.is_in(["X"]), every),
        (ph == 1, []),
        (ph.is_in([1]), []),
        (~ph.is_in([1]), every),
        (dur == 5, every),
        (dur.is_in([5]), every),
        (dur.is_in([5.0, 7.5]), every),
        (dur == 10, []),
        (dur.is_in([10]), []),
        (dur < 7, every),
        (ts == 2, [2]),
        (ts.is_in([2]), [2]),
        (ts < 2, [0, 1]),
    ):
        assert rows(scaled, form) == want
    # The rows of the plan have the number of the phase and the scaled time.
    plan = scaled.lazy().select("ph", "dur", "ts", "args.r")
    assert plan.filter(ph == 1).collect().height == 3
    assert plan.filter(dur.is_in([10])).collect().height == 3
    assert plan.filter(dur < 7).collect().height == 0
