# SPDX-License-Identifier: MIT
"""duql (col/Expr) serialization and TraceViewer.filter(Expr) wiring."""

import gzip
import itertools
import json
import os
import shutil
import subprocess
import sys

import pytest

from dftracer.utils import Expr, col


def _indexed_trace(tmp_path, write):
    from dftracer.utils.index import AggregationConfig, Indexer

    write(os.path.join(tmp_path, "t.pfw.gz"))
    idx = os.path.join(tmp_path, "idx")
    with Indexer(
        str(tmp_path),
        index_dir=idx,
        aggregation_config=AggregationConfig(time_interval_ms=100000),
    ) as ix:
        ix.ensure()
    return idx


def test_comparisons():
    assert str(col("cat") == "POSIX") == 'cat == "POSIX"'
    assert str(col("dur") > 1000) == "dur > 1000"
    assert str(col("dur") <= 5) == "dur <= 5"
    assert str(col("ok") == True) == "ok == true"  # noqa: E712


def test_boolean_composition():
    q = (col("cat") == "POSIX") & (col("dur") > 1000)
    assert str(q) == '(cat == "POSIX" and dur > 1000)'
    q = (col("cat") == "POSIX") | (col("cat") == "STDIO")
    assert str(q) == '(cat == "POSIX" or cat == "STDIO")'
    assert str(~(col("cat") == "POSIX")) == 'not (cat == "POSIX")'


def test_in_and_not_in():
    assert str(col("cat").is_in(["POSIX", "STDIO"])) == 'cat in ["POSIX", "STDIO"]'
    # A row with no value is in neither filter, as when the frame runs them.
    known = '(cat == "MPI") is not null'
    assert str(col("cat").not_in(["MPI"])) == f'not ((cat in ["MPI"] and {known}))'


def test_string_match_ops():
    assert str(col("name").like("%read%")) == 'name like "%read%"'
    assert str(col("name").ilike("READ")) == 'name ilike "READ"'
    assert str(col("name").regex("^p?read$")) == 'name ~ "^p?read$"'
    assert str(col("name").iregex("READ")) == 'name ~* "READ"'
    # Substring is case-sensitive (pandas / polars), so it serializes as an
    # escaped LIKE; the DSL's literal-first `"sub" in field` is the
    # case-insensitive form.
    assert str(col("args.file").contains("tmp")) == 'args.file like "%tmp%"'
    assert (
        str(col("args.file").contains("a%b_c", case=True))
        == 'args.file like "%a\\\\%b\\\\_c%" escape "\\\\"'
    )
    assert str(col("args.file").contains("tmp", case=False)) == '"tmp" in args.file'
    assert str(col("name").starts_with("pre")) == 'name like "pre%"'
    assert str(col("name").ends_with("64")) == 'name like "%64"'
    with pytest.raises(TypeError, match="not an index-pushable"):
        col("name").fullmatch("x").to_duql()
    with pytest.raises(TypeError, match="not an index-pushable"):
        col("name").lower().like("x").to_duql()


def test_nested_field_path():
    assert str(col("args.level") == "DEBUG") == 'args.level == "DEBUG"'


def test_flat_dotted_arg_key_serializes():
    # A flat arg key that itself contains dots ("cqe.raw_ns") serializes as
    # written, bare or with the explicit args. prefix.
    assert str(col("cqe.raw_ns") > 100) == "cqe.raw_ns > 100"
    assert str(col("args.cqe.raw_ns") > 100) == "args.cqe.raw_ns > 100"


def _write_trace(path):
    with gzip.open(path, "wt") as f:
        for i in range(20):
            name = ["read", "write"][i % 2]
            cat = ["POSIX", "STDIO"][i % 2]
            f.write(
                '{"ph":1,"name":"%s","cat":"%s","pid":1,"tid":1,'
                '"ts":%d,"dur":%d,"args":{}}\n' % (name, cat, 1000 + i, 5 + i)
            )


def _write_dotted_arg_trace(path):
    # Half the events carry a large cqe.raw_ns; op distinguishes the two groups.
    # Both arg keys are flat members whose names contain dots.
    with gzip.open(path, "wt") as f:
        for i in range(20):
            op = "SEND" if i % 2 == 0 else "RECV"
            raw = 100 if i % 2 == 0 else 200
            f.write(
                '{"ph":1,"name":"rdma","cat":"ib","pid":1,"tid":1,'
                '"ts":%d,"dur":5,"args":{"cqe.raw_ns":%d,"mlx5.op":"%s"}}\n' % (1000 + i, raw, op)
            )


def test_flat_dotted_arg_key_resolves_at_runtime(tmp_path):
    """A flat arg key that contains dots resolves through the native query and
    group-by paths, bare or args.-prefixed, identically."""
    pa = pytest.importorskip("pyarrow")
    from dftracer.utils.trace import TraceViewer

    idx = _indexed_trace(tmp_path, _write_dotted_arg_trace)

    def count(pred):
        tbl = (
            TraceViewer(str(tmp_path), index_dir=idx)
            .phase("events")
            .filter(pred)
            .group_by("mlx5.op")
            .agg("count")
            .collect()
        )
        df = pa.table(tbl).to_pandas()
        return int(df["count"].sum())

    # Group-by a flat dotted key returns both groups.
    all_ops = count(col("cat") == "ib")
    assert all_ops == 20
    # Filter on the flat dotted key, bare and prefixed, agree and select half.
    assert count(col("cqe.raw_ns") > 150) == 10
    assert count(col("args.cqe.raw_ns") > 150) == 10


def test_traceviewer_filter_accepts_expr(tmp_path):
    """filter()/query() accept an Expr, producing the same result as its str()."""
    pa = pytest.importorskip("pyarrow")
    from dftracer.utils.trace import TraceViewer

    idx = _indexed_trace(tmp_path, _write_trace)

    expr = col("cat") == "POSIX"
    assert isinstance(expr, Expr)

    def count(pred):
        tbl = (
            TraceViewer(str(tmp_path), index_dir=idx)
            .phase("events")
            .filter(pred)
            .group_by("cat")
            .agg("count")
            .collect()
        )
        df = pa.table(tbl).to_pandas()
        return int(df["count"].sum())

    # Passing the Expr must match passing its serialized string.
    assert count(expr) == count(str(expr)) == 10


def test_unified_f_is_one_object():
    """The two historical `F`s (columnar value builder, query predicate builder)
    are now the same object, exported from every entry point."""
    from dftracer.utils import F as columnar_f
    from dftracer.utils import F as top_f
    from dftracer.utils import col as columnar_col
    from dftracer.utils import col as top_col

    assert top_f is columnar_f
    assert top_col is columnar_col
    # col("dur") and F.dur are the same field leaf.
    assert isinstance(columnar_col("dur"), Expr)
    assert str(columnar_col("dur") == 1) == str(top_f.dur == 1)
    import dftracer.utils as dft

    assert not hasattr(dft, "Field") and not hasattr(dft, "ColumnExpr")


def test_unified_f_value_and_predicate():
    """One F builds an in-memory value/mask via .apply and a pushdown predicate
    via .to_duql()/str()."""
    pa = pytest.importorskip("pyarrow")
    from dftracer.utils import F
    from dftracer.utils._dataframe import _dataframe_from_arrow

    df = _dataframe_from_arrow(pa.table({"dur": pa.array([1, 5, 9], pa.int64())}))
    assert (F.dur * 2).apply(df).to_arrow().to_pylist() == [2, 10, 18]
    assert (F.dur > 4).apply(df).to_arrow().to_pylist() == [False, True, True]
    assert (F.dur > 4).to_duql() == "dur > 4"
    assert str(F.cat == "POSIX") == 'cat == "POSIX"'


def test_unified_predicate_methods_serialize():
    from dftracer.utils import F

    assert str(F.cat.like("%io%")) == 'cat like "%io%"'
    assert str(F.cat.is_in(["POSIX", "STDIO"])) == 'cat in ["POSIX", "STDIO"]'
    assert str(F.cat.eq("io")) == 'cat == "io"'
    assert str((F.cat == "POSIX") & (F.dur > 1000)) == '(cat == "POSIX" and dur > 1000)'


def test_non_pushable_predicate_raises():
    from dftracer.utils import F

    with pytest.raises(TypeError, match="not an index-pushable predicate"):
        ((F.a + F.b) > 3).to_duql()


def test_string_predicates_apply_in_memory():
    """String match, membership and string compares (ordered by bytes) run
    through the engine's string kernels; only iregex and a bool comparison stay
    filter-only."""
    pa = pytest.importorskip("pyarrow")
    from dftracer.utils import F
    from dftracer.utils._dataframe import _dataframe_from_arrow

    df = _dataframe_from_arrow(
        pa.table({"cat": pa.array(["io", "cpu", "IO", "Disk io"], pa.string())})
    )

    def mask(expr):
        return expr.apply(df).to_arrow().to_pylist()

    assert mask(F.cat.like("%io%")) == [True, False, False, True]
    assert mask(F.cat.ilike("%io%")) == [True, False, True, True]
    assert mask(F.cat == "io") == [True, False, False, False]
    assert mask(F.cat != "io") == [False, True, True, True]
    assert mask(F.cat.contains("io")) == [True, False, False, True]
    assert mask(F.cat.contains("IO", case=False)) == [True, False, True, True]
    assert mask(F.cat.starts_with("c")) == [False, True, False, False]
    assert mask(F.cat.ends_with("o")) == [True, False, False, True]
    assert mask(F.cat.regex("^[a-z]+$")) == [True, True, False, False]
    assert mask(F.cat.regex("io")) == [True, False, False, True]
    assert mask(F.cat.fullmatch("io")) == [True, False, False, False]
    assert mask(F.cat.is_in(["io", "IO"])) == [True, False, True, False]
    assert mask(F.cat.not_in(["io", "IO"])) == [False, True, False, True]
    assert mask(F.cat.lower().is_in(["io"])) == [True, False, True, False]
    with pytest.raises(TypeError):
        F.cat.iregex("io").apply(df)
    assert mask(F.cat > "a") == [True, True, False, False]
    with pytest.raises(TypeError):
        F.cat.is_in([1, "a"])


def test_string_values_apply_in_memory():
    pa = pytest.importorskip("pyarrow")
    from dftracer.utils import F
    from dftracer.utils._dataframe import _dataframe_from_arrow

    df = _dataframe_from_arrow(pa.table({"s": pa.array([" Read ", "pread64"], pa.string())}))

    def vals(expr):
        return expr.apply(df).to_arrow().to_pylist()

    assert vals(F.s.upper()) == [" READ ", "PREAD64"]
    assert vals(F.s.lower()) == [" read ", "pread64"]
    assert vals(F.s.strip()) == ["Read", "pread64"]
    assert vals(F.s.lstrip()) == ["Read ", "pread64"]
    assert vals(F.s.rstrip()) == [" Read", "pread64"]
    assert vals(F.s.len_bytes()) == [6, 7]
    assert vals(F.s.len_chars()) == [6, 7]
    assert vals(F.s.find("ead")) == [2, 2]
    assert vals(F.s.replace("e", "E")) == [" REad ", "prEad64"]
    assert vals(F.s.replace_all("e", "E")) == [" REad ", "prEad64"]
    assert vals(F.s.slice(1, 3)) == ["Rea", "rea"]
    assert vals(F.s.strip().len_bytes() + 1) == [5, 8]


def test_traceviewer_filter_unified_predicates(tmp_path):
    """filter() accepts unified-F predicates (comparison, membership, like);
    a non-pushable one filters the plan's rows instead."""
    pa = pytest.importorskip("pyarrow")
    from dftracer.utils import F
    from dftracer.utils.trace import TraceViewer

    idx = _indexed_trace(tmp_path, _write_trace)

    def count(pred):
        tbl = (
            TraceViewer(str(tmp_path), index_dir=idx)
            .phase("events")
            .filter(pred)
            .group_by("cat")
            .agg("count")
            .collect()
        )
        return int(pa.table(tbl).to_pandas()["count"].sum())

    assert count(F.cat.is_in(["POSIX"])) == count('cat in ["POSIX"]') == 10
    assert count(F.dur > 0) == count("dur > 0")

    # filter accepts like predicates (built and pushed down).
    v = TraceViewer(str(tmp_path), index_dir=idx).phase("events").filter(F.cat.like("POS%"))
    assert isinstance(v, TraceViewer)

    # A non-pushable predicate filters the collected rows, not the index.
    events = TraceViewer(str(tmp_path), index_dir=idx).phase("events")
    v3 = events.filter((F.dur + F.ts) > 1005)
    assert isinstance(v3, TraceViewer)
    every = pa.table(events.collect()).to_pandas()
    kept = pa.table(v3.collect()).to_pandas()
    expected = every[every["dur"] + every["ts"] > 1005]
    assert 0 < len(kept) < len(every)
    assert sorted(kept["ts"]) == sorted(expected["ts"])


def test_string_predicates_match_literal_wildcards_in_a_scan(tmp_path):
    """starts_with, ends_with and contains take `_` and `%` literally when the
    scan filters a trace, as str.startswith does."""
    import dftracer.utils as dftu
    from dftracer.utils import col

    names = ["MPI_Send", "MPIX", "MPI%x", "a_b", "axb", "mpi_send"]
    path = tmp_path / "names.ndjson.gz"
    lines = [f'{{"name":"{n}","ts":{i}}}' for i, n in enumerate(names)]
    path.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode()))
    tv = dftu.trace.TraceViewer(str(path))

    def kept(expr):
        return sorted(tv.filter(expr).collect()["name"].to_list())

    assert kept(col("name").str.starts_with("MPI_")) == ["MPI_Send"]
    assert kept(col("name").str.starts_with("MPI%")) == ["MPI%x"]
    assert kept(col("name").str.ends_with("_b")) == ["a_b"]
    assert kept(col("name").str.contains("I_S")) == ["MPI_Send"]
    assert kept(col("name").str.starts_with("MPI")) == ["MPI%x", "MPIX", "MPI_Send"]


def test_any_renders_and_filters_array_elements(tmp_path):
    import dftracer.utils as dftu
    from dftracer.utils import F

    assert str(col("tags").any() == "a") == 'any(tags) == "a"'
    assert str(F.sizes.any() > 10) == "any(sizes) > 10"
    assert str(F.tags.any().is_in(["a", "b"])) == 'any(tags) in ["a", "b"]'
    with pytest.raises(dftu.errors.DFTUtilsValueError, match="any"):
        (F.tags.any() == "a").apply(dftu.DataFrame.from_dict({"tags": [1]}))

    path = tmp_path / "tags.ndjson.gz"
    lines = [
        '{"op":"read","tags":["a","b"],"sizes":[1,4096]}',
        '{"op":"read","tags":["c"],"sizes":[2]}',
        '{"op":"read"}',
    ]
    path.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode()))
    tv = dftu.trace.TraceViewer(str(path))
    assert len(tv.duql('any(tags) == "a"').collect()) == 1
    assert len(tv.filter(F.sizes.any() > 100).collect()) == 1
    assert len(tv.duql('not any(tags) == "a"').collect()) == 1


def test_load_path_macros_expand_in_queries(tmp_path):
    from dftracer.utils.duql import load_path
    from dftracer.utils.errors import DFTUtilsIOError
    from dftracer.utils.trace import TraceViewer

    trace = os.path.join(tmp_path, "t.pfw.gz")
    _write_trace(trace)
    macros = tmp_path / "m.duql"
    macros.write_text("def longer_than(t) = dur > t;\n")
    load_path(str(macros))
    tv = TraceViewer(trace).phase("events")
    assert tv.duql("where longer_than(10)").collect().num_rows == 14
    with pytest.raises(DFTUtilsIOError):
        load_path(str(tmp_path / "missing.duql"))


def test_traceviewer_group_by_takes_a_list(tmp_path):
    import dftracer.utils as dftu

    path = tmp_path / "keys.ndjson.gz"
    lines = [
        f'{{"op":"{op}","host":"{h}","ts":{i}}}'
        for i, (op, h) in enumerate([("r", "a"), ("w", "a"), ("r", "b"), ("r", "a")])
    ]
    path.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode()))
    tv = dftu.trace.TraceViewer(str(path))

    def counts(view):
        return sorted(view.agg("count").collect().to_pandas().itertuples(index=False, name=None))

    assert counts(tv.group_by(["op", "host"])) == counts(tv.group_by("op", "host"))
    assert len(counts(tv.group_by(("op", "host")))) == 3


def _write_letters_trace(path):
    names = ["\u00c9T", "\u00e9t", "\u00a0x ", " x", "stra\u00dfe", "STRASSE"]
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for i in range(60):
            f.write(
                '{"ph":1,"name":"%s","cat":"io","pid":1,"tid":1,'
                '"ts":%d,"dur":5,"args":{}}\n' % (names[i % len(names)], 1000 + i)
            )


_WORDS = ["\u00c9T", "\u00e9t", "stra\u00dfe", "STRASSE"]


@pytest.mark.parametrize(
    "text,expr,keep",
    [
        ('lower(name) == "\u00c9t"', None, ["\u00c9T"]),
        ('lower(name) == "\u00e9t"', None, ["\u00e9t"]),
        ('upper(name) == "\u00c9T"', None, ["\u00c9T"]),
        ('upper(name) == "STRASSE"', None, ["STRASSE"]),
        ('trim(name) == "x"', None, [" x"]),
        ('trim(name) == "\u00a0x"', None, ["\u00a0x "]),
        ('name ilike "\u00c9t"', lambda c: c.ilike("\u00c9t"), ["\u00c9T"]),
        ('name ilike "\u00e9T"', lambda c: c.ilike("\u00e9T"), ["\u00e9t"]),
        ('name ilike "strass%"', lambda c: c.ilike("strass%"), ["STRASSE"]),
        ('name ~ "^\\\\w+$"', lambda c: c.regex(r"^\w+$"), _WORDS),
        ('name ~ "^\\\\s"', lambda c: c.regex(r"^\s"), ["\u00a0x ", " x"]),
        ('name ~ "stra\\\\b"', lambda c: c.regex(r"stra\b"), []),
        ('"\u00c9t" in name', lambda c: c.contains("\u00c9t", case=False), ["\u00c9T"]),
        ('"\u00e9T" in name', lambda c: c.contains("\u00e9T", case=False), ["\u00e9t"]),
    ],
)
def test_duql_letters_are_the_same_in_the_scan_and_in_both_frames(tmp_path, text, expr, keep):
    from dftracer.utils import DataFrame
    from dftracer.utils._expr import where
    from dftracer.utils.trace import TraceViewer

    idx = _indexed_trace(tmp_path, _write_letters_trace)
    events = TraceViewer(str(tmp_path), index_dir=idx).phase("events")
    frame = DataFrame.from_dict({"name": events.collect().to_dict()["name"]})
    assert len(frame["name"].to_list()) == 60

    def names(rows):
        return sorted(rows.to_dict().get("name", []))

    want = sorted(keep * 10)
    assert names(events.filter(text).collect()) == want
    # After a row limit the step runs over columns and not in the scan.
    assert names(events.duql(f"take 1000 | where {text}").collect()) == want
    assert names(where(frame, text)) == want
    if expr is not None:
        assert expr(col("name")).to_duql() == text
        assert names(events.filter(expr(col("name"))).collect()) == want
        assert names(frame.filter(expr(col("name")))) == want
        assert names(frame.lazy().filter(expr(col("name"))).collect()) == want


def _event(r, **args):
    return {"name": "n", "cat": "c", "ph": "X", "pid": 1, "tid": 1, "ts": r, "dur": 1} | {
        "args": {"r": r, **args}
    }


# One block of a file each: lists of numbers and texts, no list, no item.
LISTS = [
    [_event(0, l=[5, 4], w=["a"], x=2)],
    [_event(1)],
    [_event(2, l=[], w=[])],
    [_event(3, l=[7, 8, 9], w=["b", "c"], x=3)],
]


TWO_TYPES = "chooses between values of different types"


def _gzip_blocks(blocks):
    lines = ("".join(json.dumps(r) + "\n" for r in b) for b in blocks)
    return b"".join(gzip.compress(b.encode()) for b in lines)


def _ask(folder, files, program, warm):
    """The answer of ``program`` over ``files``, each a list of blocks, or its error."""
    from dftracer.utils.errors import DFTUtilsError
    from dftracer.utils.index import Indexer
    from dftracer.utils.trace import TraceViewer

    folder.mkdir()
    paths = []
    for i, blocks in enumerate(files):
        path = folder / f"{i}.pfw.gz"
        path.write_bytes(_gzip_blocks(blocks))
        paths.append(str(path))
    if warm:
        with Indexer(files=paths) as indexer:
            indexer.ensure()
    try:
        return TraceViewer(paths).duql(program).collect().to_arrow().to_pydict()
    except DFTUtilsError as error:
        return f"{type(error).__name__}: {error}"


def _answers(folder, blocks, program):
    """The answer of ``program`` over ``blocks`` by the state and the layout of its files."""
    shapes = {
        "one block": [[sum(blocks, [])]],
        "many blocks": [blocks],
        "two files": [blocks[:1], blocks[1:]],
    }
    folder.mkdir()
    return {
        (state, shape): _ask(folder / f"{state} {shape}", files, program, state == "warm")
        for state in ("fresh", "warm")
        for shape, files in shapes.items()
    }


@pytest.fixture(params=["fresh", "warm"])
def lists(request, tmp_path):
    """The rows of ``LISTS`` that a program gives in one file and in many."""
    calls = 0

    def run(program):
        nonlocal calls
        calls += 1
        warm = request.param == "warm"
        one = _ask(tmp_path / f"{calls}-one", [LISTS], program, warm)
        many = _ask(tmp_path / f"{calls}-many", [[b] for b in LISTS], program, warm)
        assert one == many
        return one

    return run


@pytest.mark.parametrize(
    "expr, want",
    [
        ("args.l[(0)]", [5, None, None, 7]),
        ("args.l[(-1)]", [4, None, None, 9]),
        ("string(args.l[(-1)])", ["4", None, None, "9"]),
        ("args.l[(0)] + args.r", [5, None, None, 10]),
        ("args.l[(0)] ?? 1", [5, 1, 1, 7]),
        ("upper(args.w[(0)])", ["A", None, None, "B"]),
        ("[args.l[(0)], 1]", [[5, 1], [None, 1], [None, 1], [7, 1]]),
        ("first(sort(args.l))", [4, None, None, 7]),
        ("sum(slice(args.l, 1))", [4, None, 0, 17]),
        ("sum(flatten(args.l))", [9, None, 0, 24]),
        ('join(flatten(args.w), "")', ["a", None, "", "bc"]),
        ("any(sort(args.l)) > 6", [False, None, False, True]),
        ("args.l[(args.r)]", [5, None, None, None]),
    ],
)
def test_a_term_over_a_list_has_the_type_that_each_block_gives(lists, expr, want):
    got = lists(f"derive c = {expr} | select r = args.r, c | sort r")
    assert got == {"r": [0, 1, 2, 3], "c": want}


@pytest.mark.parametrize(
    "expr, want",
    [
        ("sort(args.l)", [[4, 5], None, [], [7, 8, 9]]),
        ("unique(args.l)", [[5, 4], None, [], [7, 8, 9]]),
        ("sum(args.l)", [9, None, 0, 24]),
        ("last(args.l)", [4, None, None, 9]),
        ("string(first(args.l))", ["5", None, None, "7"]),
        ("args.l[0] ?? 1", [5, 1, 1, 7]),
        ("len(args.l)", [2, None, 0, 3]),
    ],
)
def test_a_tested_list_keeps_its_item_type_beside_the_test(lists, expr, want):
    got = lists(f"derive a = any(args.l) > 4, c = {expr} | select r = args.r, a, c | sort r")
    assert got == {"r": [0, 1, 2, 3], "a": [True, None, False, True], "c": want}


@pytest.mark.parametrize(
    "expr, want",
    [
        ('args.w[7] ?? "z"', ["z"] * 4),
        ('if(args.r == 2, args.w[7], "k")', ["k", "k", None, "k"]),
        (
            'case { args.r == 3 => args.w[7], args.r == 2 => "k", else => null }',
            [*[None] * 2, "k", None],
        ),
        ('(args.w[7] + 1) ?? "z"', ["z"] * 4),
        ('min(args.w[7], 1) ?? "z"', ["z"] * 4),
        ('[args.w[7], "a"]', [[None, "a"]] * 4),
        ("(args.x + 1) ?? 0.5", [3.0, 0.5, 0.5, 4.0]),
    ],
)
def test_a_value_that_a_block_lacks_takes_the_type_of_the_other(lists, expr, want):
    assert lists(f"derive c = {expr} | select r = args.r, c | sort r")["c"] == want


def test_values_of_two_types_are_an_error(lists):
    for expr in ("args.w[0] ?? 1", "if(args.r == 0, args.x, args.w[0])"):
        got = lists(f"derive c = {expr} | select c")
        assert got.startswith("DFTUtilsValueError") and TWO_TYPES in got


@pytest.mark.parametrize(
    "stages, want",
    [
        ("group k = args.l[(0)] { n = count() }", {"k": [5, 7, None], "n": [1, 1, 2]}),
        ("agg { m = max(args.l[(0)]), s = sum(int(args.l[(0)])) }", {"m": [7], "s": [12]}),
        ("agg { m = max(first(args.l)) }", {"m": [7]}),
        ("distinct c = string(args.l[(0)]) | sort c", {"c": ["5", "7", None]}),
        ('derive z = 1 | where string(args.l[(0)]) == "5" | select args.r', {"args.r": [0]}),
    ],
)
def test_a_stage_reads_a_computed_index_that_some_blocks_lack(lists, stages, want):
    assert lists(stages) == want


def test_min_and_max_of_signed_and_unsigned_stay_integers(lists):
    got = lists(
        "select r = args.r, a = float(min(args.r, pid)), b = max(args.r, pid),"
        " c = float(max(pid, 2.5)), d = int(round(pid)) | sort r"
    )
    assert got["a"] == [0.0, 1.0, 1.0, 1.0]
    assert all(isinstance(v, float) for v in got["a"] + got["c"])
    assert got["b"] == [1, 1, 2, 3]
    assert all(isinstance(v, int) for v in got["b"])
    assert got["c"] == [2.5] * 4
    assert got["d"] == [1] * 4


BIG = 2**63 + 5

# The blocks of each trace: a field that some of them lack, or that has no
# value or no item there.
TRACES = {
    "far": [[_event(0, a=0)], [_event(49, a=49)]],
    "lists": LISTS,
    "late item": [[_event(0, l=["x"])], [_event(1, l=["b", "c"])]],
    "null list": [[_event(0, l=[5, 4])], [_event(1, l=None)]],
    "text": [[_event(0, w="a")], [_event(1)]],
    "null item": [[_event(0, l=[3, None, 4])], [_event(1, l=[2])]],
    "no item": [[_event(0, w=[])], [_event(1, w=["a"])]],
    "object": [[_event(0, o={"a": 1, "b": 2})], [_event(1)], [_event(2, o={"a": 3})]],
    "far lists": [[_event(0, l=[1]) | {"ts": 7}], [_event(1, l=[2]) | {"ts": 7}]],
    "same but args": [[_event(0, x=2) | {"ts": 7}], [_event(1, x=3) | {"ts": 7}]],
    "signs": [[_event(0, x=-1) | {"pid": BIG}], [_event(1, x=1) | {"pid": BIG}]],
    "large": [[_event(0, x=2) | {"pid": BIG}], [_event(1, x=-5) | {"pid": BIG}]],
    # Keys that look like the positions of a list.
    "number keys": [
        [_event(0, o={"0": 2, "1": 5}) | {"ts": 7}],
        [_event(1, o={"0": 4, "1": 5}) | {"ts": 7}],
    ],
    "dotted keys": [
        [_event(0, **{"l.0": 2, "0": 6}) | {"ts": 7}],
        [_event(1, **{"l.0": 4, "0": 6}) | {"ts": 7}],
    ],
    "list and object": [
        [_event(0, o=[7, 8])],
        [_event(1, o={"0": 3})],
        [_event(2, o={"a": 3})],
        [_event(3, o=[])],
    ],
    "object, then lists": [
        [_event(0, l={"0": 1}) | {"ts": 7}],
        [_event(1, l={"0": 2}) | {"ts": 7}],
        [_event(2, l=[5]) | {"ts": 7}, _event(3, l=[6]) | {"ts": 7}],
    ],
    "list, number": [[_event(0, l=[1, 2])], [_event(1, l=3)]],
    "number, list": [[_event(0, l=3)], [_event(1, l=[1, 2])]],
    "list, text": [[_event(0, l=["a"])], [_event(1, l="b")]],
    "item types": [[_event(0, l=[1])], [_event(1, l=[2.5])], [_event(2, l=[])]],
    "empty, null": [[_event(0, l=[])], [_event(1, l=None)]],
    "no value": [[_event(0, l=[])], [_event(1, l=None)], [_event(2)], [_event(3, l=[None])]],
    "late value": [[_event(0, l=[])], [_event(1, l=None)], [_event(2, l=[4, 3])]],
    "late text": [[_event(0, l=[])], [_event(1, l=None)], [_event(2, l=["b", "a"])]],
}

BY_ROW = [
    # A block with no value gives way to the type of the others.
    ("late item", 'args.l[1] ?? "z"', ["z", "c"]),
    ("late item", "upper(args.l[1])", [None, "C"]),
    ("text", 'split(args.w, ",")', [["a"], None]),
    ("object", "keys(args.o)", [["a", "b"], None, ["a"]]),
    ("null list", "len(args.l)", [2, None]),
    ("null list", "slice(args.l, 1)", [[4], None]),
    ("null list", "any(sort(args.l)) == 4", [True, None]),
    # It does not hide that the types of two operands differ.
    ("late item", "args.l[1] ?? 1", TWO_TYPES),
    ("lists", "args.w[7] ?? 1", TWO_TYPES),
    ("lists", "args.w[(7)] ?? 1", TWO_TYPES),
    ("lists", "json(args.w[7] + 1) ?? 1", TWO_TYPES),
    ("lists", "json(args.w[7]) ?? 1", TWO_TYPES),
    # Only an array is a list: an object with number keys and a dotted name are none.
    ("number keys", "args.o", [None, None]),
    ("number keys", "len(args.o)", [None, None]),
    ("number keys", "keys(args.o)", [["0", "1"]] * 2),
    ("number keys", "values(args.o)", [[2, 5], [4, 5]]),
    ("number keys", "args.o.0", [2, 4]),
    ("dotted keys", "args.l", [None, None]),
    ("dotted keys", "args.l.0", [2, 4]),
    ("list and object", "args.o", [[7, 8], None, None, []]),
    ("list and object", "keys(args.o)", [None, ["0"], ["a"], None]),
    ("list and object", "values(args.o)", [None, [3], [3], None]),
    # A field that holds plain values reads a list as null.
    ("list, number", "args.l", [None, 3]),
    ("number, list", "args.l", [3, None]),
    ("list, text", "args.l", [None, "b"]),
    ("item types", "args.l", [[1.0], [2.5], []]),
    # A call with no value in a block gives way to the type of the others.
    *(
        (trace, call, want)
        for call, number, text in (
            ("min(args.l)", 3, "a"),
            ("max(args.l)", 4, "b"),
            ("args.l[0]", 4, "b"),
            ("min(sort(args.l))", 3, "a"),
            ("first(slice(args.l, 1))", 3, "a"),
        )
        for trace, want in (
            ("empty, null", [None] * 2),
            ("no value", [None] * 4),
            ("late value", [None, None, number]),
            ("late text", [None, None, text]),
        )
    ),
    ("no value", "index_of(args.l, args.r)", [None] * 4),
    ("no value", "keys(args.l)", [None] * 4),
    ("late text", "keys(args.l)", [None] * 3),
    ("late text", "values(args.l)", [None] * 3),
    ("lists", "args.w ?? [1]", TWO_TYPES),
    ("lists", "lower(args.w[7]) ?? 1", TWO_TYPES),
    ("lists", "case { args.r == 3 => args.w[7], args.r == 2 => 4, else => 0.5 }", TWO_TYPES),
    ("lists", "[args.w[7], 1]", "needs items of one type"),
    ("lists", "sort(args.l)", [[4, 5], None, [], [7, 8, 9]]),
    ("lists", "unique(args.w)", [["a"], None, [], ["b", "c"]]),
    ("lists", "slice(args.l, 1)", [[4], None, [], [8, 9]]),
    ("lists", "flatten(args.l)", [[5, 4], None, [], [7, 8, 9]]),
    ("lists", 'args.w ?? ["q"]', [["a"], ["q"], [], ["b", "c"]]),
    ("no item", "sum(args.w)", [0, None]),
    ("lists", "sum(args.w)", [None, None, 0, None]),
    # A test or a text of null is a value.
    ("lists", 'json(args.w[7]) ?? "z"', ["null"] * 4),
    ("lists", "json(args.x + 1)", ["3", "null", "null", "4"]),
    ("lists", "type(args.w[7])", ["null"] * 4),
    ("lists", "exists(args.w[7])", [False] * 4),
    ("lists", "args.w[7] is null", [True] * 4),
    ("lists", 'args.w[7] in ["a"]', [None] * 4),
    ("lists", 'args.w[7] between "a" and "b"', [None] * 4),
    ("lists", 'args.w[7] ~ "a"', [None] * 4),
    # Integers of two signs, in any order of the operands.
    ("lists", "if(args.r == 0, args.r, pid)", [0, 1, 1, 1]),
    ("lists", "if(args.r == 0, pid, args.r)", [1, 1, 2, 3]),
    (
        "lists",
        "case { args.r == 0 => 1.5, args.r == 1 => pid, else => args.r }",
        [1.5, 1.0, 2.0, 3.0],
    ),
    ("large", "float(max(args.r, pid, 1.0))", [float(BIG)] * 2),
    ("large", "float(max(1.0, pid, args.r))", [float(BIG)] * 2),
    ("large", "max(args.x, pid)", [BIG] * 2),
    ("large", "if(args.r == 0, pid, args.x) == pid", [None, False]),
    ("large", "string(if(args.r == 0, pid, args.x))", [None, "-5"]),
    ("large", "coalesce(args.x, pid)", [2, -5]),
    ("large", "args.none ?? pid", [BIG] * 2),
    ("null list", "if(args.r == 0, pid, -1)", [1, -1]),
    ("large", "min(args.x, pid)", [2, -5]),
    ("large", "max(args.x, pid) == pid", [True] * 2),
    ("large", "pid ?? args.x", [None] * 2),
    ("large", "args.x ?? pid", [2, -5]),
    ("large", "if(args.r == 0, args.x, pid)", [2, None]),
    ("large", "if(args.r == 0, pid, args.x)", [None, -5]),
    # The type of a choice comes from the types of its operands, so no split of
    # the rows and no value changes it.
    ("signs", "if(args.r == 0, args.x, pid) == pid", [False, None]),
    ("signs", "string(if(args.r == 0, args.x, pid))", ["-1", None]),
    ("signs", "case { true => pid, args.r == 0 => args.x, else => pid }", [None] * 2),
    ("signs", "if(true, -1, pid)", [-1] * 2),
    ("signs", "if(args.r == 0, pid, 0)", [BIG, 0]),
    ("signs", "case { args.r == 0 => pid, args.r == 9 => 5, else => 6 }", [BIG, 6]),
    ("signs", "if(args.r == 0, pid, args.x + 0.0)", [float(BIG), 1.0]),
    ("signs", "if(args.r == 0, float(args.x), float(pid)) == float(pid)", [False, True]),
    ("signs", "pid ?? (-1)", [None] * 2),
    ("signs", "pid ?? 0", [BIG] * 2),
    ("signs", "args.none ?? pid", [BIG] * 2),
    ("signs", "coalesce(args.none, pid, args.x)", [None] * 2),
    ("signs", "min(pid, 7)", [7] * 2),
    ("signs", "max(pid, 7)", [BIG] * 2),
    *(
        ("signs", f"{fn}({', '.join(order)})", want)
        for order in itertools.permutations(["pid", "args.x", "args.r"])
        for fn, want in (("min", [-1, 1]), ("max", [BIG] * 2))
    ),
    # Lists and constants after the scan.
    ("lists", "6 in [args.x, 3]", [False] * 4),
    ("lists", "2 in [args.x, 3]", [True, False, False, False]),
    ("lists", "contains(args.l, args.r + 4)", [True, None, False, True]),
    ("lists", "contains(args.l, args.x)", [False, None, None, False]),
    ("lists", 'contains(args.w, lower("B"))', [False, None, False, True]),
    ("lists", "flatten(name)", [None] * 4),
    # The least and greatest item, null as a scan gives it.
    ("lists", "max(args.l)", [5, None, None, 9]),
    ("lists", "min(args.l)", [4, None, None, 7]),
    ("lists", "max(args.w)", ["a", None, None, "c"]),
    ("lists", "min(slice(args.l, 1)) + 1", [5, None, None, 9]),
    ("lists", "max([args.r, args.x ?? 9])", [2, 9, 9, 3]),
    ("lists", "max(args.x)", [None] * 4),
    ("lists", "max(args.l) ?? args.r", [5, 1, 2, 9]),
    ("null list", "max(args.l)", [5, None]),
    ("null item", "max(args.l)", [None, 2]),
    ("lists", "flatten([1, 2])", [[1, 2]] * 4),
]

LISTS_L = [[5, 4], None, [], [7, 8, 9]]

BY_PROGRAM = [
    (
        "late item",
        "group k = upper(args.l[1]) { n = count() } | sort k",
        {"k": ["C", None], "n": [1, 1]},
    ),
    ("late item", "group k = args.l[1] { n = count() } | sort k", {"k": ["c", None], "n": [1, 1]}),
    ("text", "skip 1 | derive c = args.w ?? 1 | select c", TWO_TYPES),
    ("text", "derive z = 1 | where args.r == 1 | derive c = args.w ?? 1 | select c", TWO_TYPES),
    ("text", 'skip 1 | derive c = args.w ?? "k" | select c', {"c": ["k"]}),
    ("lists", "skip 1 | take 1 | derive c = first(args.w) ?? 1 | select c", TWO_TYPES),
    (
        "lists",
        "sort args.r | window { s = sum(max(args.r, args.x ?? 0)), m = max(min(args.r, 2)) }"
        " | select args.r, s, m",
        {"args.r": [0, 1, 2, 3], "s": [8] * 4, "m": [2] * 4},
    ),
    # An item of a derive reads the items before it, and the record's field
    # when its own name comes later.
    ("lists", "select x = max(args.l)", {"x": [5, None, None, 9]}),
    ("text", 'derive c = split(args.w, ","), d = c[0] | select d', {"d": ["a", None]}),
    ("lists", "derive c = args.w, d = c[-1], e = len(d) | select e", {"e": [1, None, None, 1]}),
    (
        "text",
        "window sort args.r { c = collect(args.r), d = c[0] + row_number() } | select d",
        {"d": [1, 2]},
    ),
    ("lists", "derive d = l[0], l = 1 | select d, l", {"d": [5, None, None, 7], "l": [1] * 4}),
    (
        "lists",
        "lookup (from data | where args.r == 1 | select k = args.r, ts, dur, v = args.r)"
        " on args.r == k overlap into v"
        " | derive a = args.r, b = a + 1 | select n = len(v), b",
        {"n": [0, 1, 0, 0], "b": [1, 2, 3, 4]},
    ),
    (
        "signs",
        "group k = (if(args.r == 0, args.x, pid) == pid) { n = count() } | sort k",
        {"k": [False, None], "n": [1, 1]},
    ),
    (
        "signs",
        "lookup (from data | select k = args.r, v = pid) on args.r == k"
        " | derive a = if(args.r == 0, args.x, v), b = max(args.x, v) | select a, b",
        {"a": [-1, None], "b": [BIG] * 2},
    ),
    (
        "signs",
        "derive k = if(args.r == 0, args.x, pid)"
        " | lookup (from data | select j = args.x, v = args.r) on k == j | select k, v",
        {"k": [-1, None], "v": [0, None]},
    ),
    ("no item", "derive c = args.w[7] | select c", {"c": [None, None]}),
    # A chosen column keeps its place when another one goes.
    (
        "lists",
        "select args.r, name, cat | drop name | sort args.r",
        {"args.r": [0, 1, 2, 3], "cat": ["c"] * 4},
    ),
    # A list that is read whole is there on the first read of a trace too.
    *(
        ("lists", f"{plan} | select {', '.join(want)}", want)
        for plan, want in (
            ("derive z = 1", {"args.l": LISTS_L}),
            ("derive x = args.l, y = args.l[0]", {"x": LISTS_L, "y": [5, None, None, 7]}),
            ("derive y = args.l[0]", {"args.l": LISTS_L, "y": [5, None, None, 7]}),
            (
                "expand args.w as e",
                {"e": ["a", None, "b", "c"], "args.l": [LISTS_L[i] for i in (0, 1, 3, 3)]},
            ),
            (
                "expand args.w as e | derive n = len(args.l)",
                {"e": ["a", None, "b", "c"], "n": [2, None, 3, 3]},
            ),
        )
    ),
    ("lists", "select x = args.l, y = args.l[0]", {"x": LISTS_L, "y": [5, None, None, 7]}),
    ("lists", "select x = args.l", {"x": LISTS_L}),
    ("lists", "distinct args.l", "column type 'list' has no per-row value to key on"),
    ("lists", "distinct args.x | sort args.x", {"args.x": [2, 3, None]}),
    (
        "lists",
        "select n = len(args.l), y = args.l[0]",
        {"n": [2, None, 0, 3], "y": [5, None, None, 7]},
    ),
    ("lists", "select args.r, args.l | derive n = len(args.l) | select n", {"n": [2, None, 0, 3]}),
    # A sort joins the blocks, and one with no list takes the type of the rest.
    ("lists", "sort -ts | select args.l", {"args.l": LISTS_L[::-1]}),
    ("lists", "derive x = args.l | sort -ts | take 3 | select x", {"x": LISTS_L[:0:-1]}),
    # An aggregate over rows skips a list, beside an item of it too.
    (
        "lists",
        "derive y = args.l[0] | group pid { n = count(args.l), m = count(y) }",
        {"pid": [1], "n": [0], "m": [2]},
    ),
    # A pivot keeps a row for each tuple of the other columns.
    (
        "lists",
        "pivot args.r in [0, 1] { n = count() } | select ts, n.0, n.1",
        {"ts": [0, 1, 2, 3], "n.0": [1, None, None, None], "n.1": [None, 1, None, None]},
    ),
    (
        "lists",
        "pivot args.r in [0, 1] { n = count() } | select n.0, n.1",
        {"n.0": [1, None, None, None], "n.1": [None, 1, None, None]},
    ),
    # A key that looks like a position is part of the tuple.
    (
        "number keys",
        "pivot name { n = max(args.r) }",
        {"cat": ["c"] * 2, "pid": [1] * 2, "tid": [1] * 2, "ts": [7] * 2, "dur": [1] * 2}
        | {"ph": [1] * 2, "o.0": [2, 4], "o.1": [5, 5], "n.n": [0, 1]},
    ),
    (
        "dotted keys",
        "pivot name { n = max(args.r) }",
        {"cat": ["c"] * 2, "pid": [1] * 2, "tid": [1] * 2, "ts": [7] * 2, "dur": [1] * 2}
        | {"ph": [1] * 2, "0": [6, 6], "l.0": [2, 4], "n.n": [0, 1]},
    ),
    *(
        (
            "object, then lists",
            f"{first}pivot name in ['n'] {{ n = max(args.r) }} | select n.n | sort n.n",
            {"n.n": [0, 1, 3]},
        )
        for first in (
            "",
            "derive x = args.l[0] | drop x | ",
            "derive x = len(l) | drop x | ",
            "distinct | ",
            "union (from data | where args.r == 9) | ",
        )
    ),
    # The items of a list are no part of the tuple, unless a select names them.
    (
        "far lists",
        "pivot args.r in [0, 1] { n = count() } | select n.0, n.1",
        {"n.0": [1], "n.1": [1]},
    ),
    (
        "far lists",
        "union (from data | where args.r == 9) | pivot args.r in [0, 1] { n = count() }"
        " | select n.0, n.1",
        {"n.0": [1], "n.1": [1]},
    ),
    (
        "far lists",
        "lookup (from data | pivot args.r in [0, 1] { n = min(args.r) } | select name, n.0) on name"
        " | select n.0",
        {"n.0": [0, 0]},
    ),
    (
        "far lists",
        "select args.l[0], args.r | pivot args.r in [0, 1] { n = count() } | select n.0, n.1",
        {"n.0": [1, None], "n.1": [None, 1]},
    ),
    (
        "far lists",
        "distinct | select args.l[0], args.r | pivot args.r in [0, 1] { n = count() }"
        " | select n.0, n.1",
        {"n.0": [1, None], "n.1": [None, 1]},
    ),
    (
        "same but args",
        "pivot args.r in [0, 1] { n = count() } | select x, n.0, n.1",
        {"x": [2, 3], "n.0": [1, None], "n.1": [None, 1]},
    ),
    (
        "same but args",
        "derive z = 1 | pivot args.r in [0, 1] { n = count() } | select n.0",
        {"n.0": [1, None]},
    ),
    (
        "lists",
        "select cat, args.r | pivot args.r in [0, 1] { n = count() }",
        {"cat": ["c"], "n.0": [1], "n.1": [1]},
    ),
    (
        "large",
        "derive c = if(args.r == 0, pid, args.x) | where c == args.x | select args.r, c",
        {"args.r": [1], "c": [-5]},
    ),
    (
        "large",
        "lookup (from data | select j = args.r, v = pid) on args.r == j"
        " | derive c = if(args.r == 0, v, args.x), d = max(v, args.x) | select c, d",
        {"c": [None, -5], "d": [BIG] * 2},
    ),
    # The line between two integers is not cut to an integer.
    (
        "far",
        "bucket 1 fill linear | agg { g = max(args.a), n = count() }"
        " | where bucket == 1 or bucket == 24 | select c = g >= 1, g, n",
        {"c": [True, True], "g": [1.0, 24.0], "n": [0, 0]},
    ),
]


@pytest.mark.parametrize(
    "trace, program, want",
    [
        *(
            (trace, f"derive c = {expr} | select r = args.r, c | sort r", want)
            for trace, expr, want in BY_ROW
        ),
        *BY_PROGRAM,
    ],
)
def test_an_answer_does_not_depend_on_the_blocks_files_or_index(tmp_path, trace, program, want):
    answers = _answers(tmp_path / "t", TRACES[trace], program)
    for route, got in answers.items():
        if isinstance(want, str):
            assert want in got, route
        else:
            assert got == (want if isinstance(want, dict) else got | {"c": want}), route
    assert len({repr(got) for got in answers.values()}) == 1


def test_a_query_that_reads_the_keys_of_a_path_can_pivot(tmp_path):
    blocks = [[_event(i, f=f) | {"ts": 7}] for i, f in enumerate([[1], {"0": 2}, 3])]
    program = 'derive k = len(keys(args.f)) | pivot name in ["n"] { n = count() } | select k, n.n | sort k'
    for route, got in _answers(tmp_path / "t", blocks, program).items():
        assert got == {"k": [1, None, None], "n.n": [1, 1, 1]}, route


def test_a_pivot_column_of_a_value_with_brackets_can_be_read(tmp_path):
    names = ["a[0]", "[own]n", "x\\y", "]"]
    blocks = [[_event(i, f=i) | {"name": name}] for i, name in enumerate(names)]
    listed = ", ".join(json.dumps(name) for name in names)
    columns = [f"n.{name}" for name in ("a\\[0\\]", "\\[own\\]n", "x\\y", "\\]")]
    counts = f"group k = 1, name {{ n = count() }} | pivot name in [{listed}] {{ n = sum(n) }}"
    read = "select a = n.`a[0]`, b = n.`[own]n`, c = n.`]`"
    for program, want in {
        counts: {"k": [1]} | dict.fromkeys(columns, [1]),
        f"{counts} | {read}": {"a": [1], "b": [1], "c": [1]},
        "group k = 1, name { n = count() } | pivot name { n = sum(n) }": {"k": [1]}
        | dict.fromkeys(sorted(columns), [1]),
    }.items():
        for route, got in _answers(tmp_path / str(len(program)), blocks, program).items():
            assert got == want, (route, program)


@pytest.mark.parametrize(
    "x, y, want",
    [
        ([9, 100], [20, 3], [100, 20, 9, 3]),
        ([9, 100], [20.5, 3.5], [100.0, 20.5, 9.0, 3.5]),
        ([9, 100], [None, 3], [100, 9, 3, None]),
    ],
)
def test_unpivot_keeps_numbers_on_the_first_read_of_a_file(tmp_path, x, y, want):
    blocks = [[_event(i, x=a, y=b)] for i, (a, b) in enumerate(zip(x, y, strict=True))]
    program = "select x = args.x, y = args.y | unpivot x, y as k, v | sort -v | select v"
    for route, got in _answers(tmp_path / "t", blocks, program).items():
        assert got == {"v": want}, route
        assert [type(v) for v in got["v"]] == [type(v) for v in want], route


# A column of mixed values leaves through Arrow as JSON text.
PAST_64 = 10**20


@pytest.mark.parametrize(
    "x, y, want",
    [
        ([3, None], [4, None], [3, None, 4, None]),
        ([3, None], [4.5, None], [3.0, None, 4.5, None]),
        ([3, PAST_64], [4, 5], ["3", f'"{PAST_64}"', "4", "5"]),
        ([3, 4], [5, PAST_64], ["3", "4", "5", f'"{PAST_64}"']),
        ([-1, 2**63 + 2048], [5, 6], [-1.0, float(2**63 + 2048), 5.0, 6.0]),
    ],
    ids=["nulls", "floats", "past 64 bits", "past 64 bits after", "signs"],
)
@pytest.mark.parametrize("stage", ["union", "unpivot"])
def test_rows_of_two_columns_have_the_type_of_their_values(tmp_path, stage, x, y, want):
    if stage == "union":
        blocks = [[_event(i, x=v)] for i, v in enumerate([*x, *y])]
        side = "where args.r {} 2 | select r = args.r, v = args.x"
        program = f"{side.format('<')} | union (from data | {side.format('>=')}) | sort r"
    else:
        blocks = [[_event(i, x=a, y=b)] for i, (a, b) in enumerate(zip(x, y, strict=True))]
        program = "select r = args.r, x = args.x, y = args.y | unpivot x, y as k, v | sort k, r"
    for route, got in _answers(tmp_path / "t", blocks, f"{program} | select v").items():
        assert got == {"v": want}, route
        assert [type(v) for v in got["v"]] == [type(v) for v in want], route


@pytest.mark.parametrize("before", ["", "group name { count() } | take 0 | "])
def test_a_union_of_no_rows_keeps_its_columns(tmp_path, before):
    values = "from data | group k = args.r { v = max(args.r) }"
    side = f"from data | where args.r > 9 | select u = args.r | lookup ({values}) on u == k"
    program = f"{before or 'where args.r > 9 | select name | '}union ({side})"
    want = {"name": [], **({"count": []} if before else {}), "u": [], "v": []}
    for route, got in _answers(tmp_path / "t", [[_event(0)]], program).items():
        assert got == want, route


@pytest.mark.parametrize("before", ["", "union (from data | where args.r == 9) | "])
def test_values_keeps_each_number_of_fields_with_nulls(tmp_path, before):
    fields = [{"a": 1, "b": 2}, {"a": 1.5, "b": None}, {"a": None, "b": 7}]
    blocks = [[_event(i, f=f)] for i, f in enumerate(fields)]
    program = f"{before}sort args.r | select v = values(args.f)"
    for route, got in _answers(tmp_path / "t", blocks, program).items():
        assert got == {"v": [[1.0, 2.0], [1.5], [7.0]]}, route


@pytest.mark.parametrize("before", ["", "union (from data | where args.r == 9) | "])
def test_values_refuses_a_number_beside_text_with_nulls(tmp_path, before):
    blocks = [[_event(0, f={"a": 1, "b": "q"})], [_event(1, f={"a": None, "b": None})]]
    program = f"{before}select v = values(args.f)"
    for route, got in _answers(tmp_path / "t", blocks, program).items():
        assert "values() reads fields of different types" in got, route


@pytest.mark.parametrize("warm", [False, True])
def test_unpivot_refuses_numbers_beside_text(tmp_path, warm):
    program = "select x = args.x, y = args.y | unpivot x, y as k, v"
    got = _ask(tmp_path / "t", [[[_event(0, x=1, y="a")]]], program, warm)
    assert "mixes the types of x (int64), y (string)" in got


# Names that a plan had for its own columns, or has now.
PLAN_NAMES = [
    *("__is_list:f", "__list:f", "__own:f", "__own_in:f", "__clip:ts", "__win:f", "__derived:f"),
    *(
        "[own][is_list]args.f",
        "[own]f",
        "[list]f",
        "[win]f",
        "[clip]ts",
        "[duql]key_0",
        "[duql]range",
        "[rest]",
    ),
    *("__rest", "__ck0", "__correlated_value", "__correlated_range", "__duql_pivot", "__sub_0"),
]


def _plan_name_rows(is_root):
    rows = [_event(0, f=[2]) | {"ts": 7}, _event(1, f=3) | {"ts": 7}]
    for value, row in zip((42, 43), rows, strict=True):
        (row if is_root else row["args"]).update(dict.fromkeys(PLAN_NAMES, value))
    return rows


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("is_root", [False, True])
@pytest.mark.parametrize(
    "program, want, want_root",
    [
        ("select x = `N`", {"x": [42, 43]}, None),
        ("select x = args.`N`", {"x": [42, 43]}, {"x": [None, None]}),
        ("sort -`N` | select x = `N`", {"x": [43, 42]}, None),
        (
            "group k = `N` { n = count(), m = max(`N`) } | sort k",
            {"k": [42, 43], "n": [1, 1], "m": [42, 43]},
            None,
        ),
        ("distinct k = `N` | sort k", {"k": [42, 43]}, None),
        (
            'derive x = `N` | pivot name in ["n"] { n = count() } | select x, n.n | sort x',
            {"x": [42, 43], "n.n": [1, 1]},
            None,
        ),
        (
            "union (from data | where `N` == 43) | select x = args.`N`",
            {"x": [42, 43, 43]},
            {"x": [None, None, None]},
        ),
    ],
)
def test_a_field_with_a_name_of_the_plan_is_a_field(
    tmp_path, warm, is_root, program, want, want_root
):
    if is_root and want_root:
        want = want_root
    for i, name in enumerate(PLAN_NAMES):
        got = _ask(
            tmp_path / str(i), [[_plan_name_rows(is_root)]], program.replace("N", name), warm
        )
        assert got == want, name


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("name", ["__ck0", "__correlated_range", "[duql]key_0", "[duql]range"])
def test_a_correlated_query_reads_a_field_with_a_name_of_the_plan(tmp_path, warm, name):
    inner = "from data | where args.r == ^.args.r | agg { m = max(`N`) }"
    program = f"where `N` >= ({inner}) | select x = `N`".replace("N", name)
    assert _ask(tmp_path / "t", [[_plan_name_rows(False)]], program, warm) == {"x": [42, 43]}


@pytest.mark.parametrize("name", ["__ck0", "__correlated_range", "__rest", "__duql_c_0"])
@pytest.mark.parametrize(
    "program, want",
    [
        (
            "where args.r > (from data | derive N = args.r | where cat == ^.cat"
            " | agg { m = min(N) }) | select args.r",
            {"args.r": [1, 2, 3]},
        ),
        ("derive N = len(args.l) | distinct N | sort N", {"N": [0, 2, 3, None]}),
        ("group N = args.r > 1 { n = count() } | sort N", {"N": [False, True], "n": [2, 2]}),
        ("derive N = args.r | take 1 by cat sort -N | select N", {"N": [3]}),
    ],
)
def test_a_column_can_have_a_name_of_the_plan(lists, name, program, want):
    assert lists(program.replace("N", name)) == {k.replace("N", name): v for k, v in want.items()}


def test_values_of_a_path_that_a_list_or_a_plain_value_holds_sort(tmp_path):
    blocks = [[_event(0) | {"f": None}], [_event(1, f=3)], [_event(2, f=[1, 2])]]
    program = "select r = args.r, v = values(f) | sort r"
    for route, got in _answers(tmp_path / "t", blocks, program).items():
        assert got == {"r": [0, 1, 2], "v": [None, None, None]}, route


UNION_LEFT = [[_event(0, l=[1, 2]) | {"ts": 7}], [_event(1, l={"0": 5}) | {"ts": 7}]]
UNION_RIGHT = [[_event(2, l=[3, 4]) | {"ts": 7, "l": {"0": 9}}]]


@pytest.mark.parametrize(
    "stages, want",
    [
        ("select args.r, args.l", {"args.r": [0, 1, 2], "args.l": [[1, 2], None, [3, 4]]}),
        ("sort -args.r | select args.r, args.l.0", {"args.r": [2, 1, 0], "args.l.0": [3, 5, 1]}),
        ("take 5 | select args.r", {"args.r": [0, 1, 2]}),
        ("distinct args.l.0 | sort args.l.0", {"args.l.0": [1, 3, 5]}),
        ("group k = args.l.1 { n = count() } | sort k", {"k": [2, 4, None], "n": [1, 1, 1]}),
        (
            "derive k = keys(args.l), n = len(args.l) | select k, n",
            {"k": [None, ["0"], None], "n": [2, None, 2]},
        ),
        # A bare name reads the arg of the rows that a union adds.
        (
            "pivot args.r in [0, 1, 2] { n = count() } | select l.0, n.0, n.1, n.2",
            {"l.0": [5, None], "n.0": [None, 1], "n.1": [1, None], "n.2": [None, 1]},
        ),
        (
            "lookup (from data | group args.r { n = count() }) on args.r | select args.l.0, n",
            {"args.l.0": [1, 5, 3], "n": [1, 1, None]},
        ),
        (
            "union (from data) | derive k = keys(args.l) | select args.r, k",
            {"args.r": [0, 1, 2, 0, 1], "k": [None, ["0"], None, None, ["0"]]},
        ),
    ],
)
def test_a_union_gives_all_its_rows_with_no_index_on_a_side(tmp_path, stages, want):
    from dftracer.utils.index import Indexer
    from dftracer.utils.trace import TraceViewer

    for left_warm, right_warm in itertools.product([False, True], repeat=2):
        paths = []
        for side, (blocks, warm) in {
            "left": (UNION_LEFT, left_warm),
            "right": (UNION_RIGHT, right_warm),
        }.items():
            folder = tmp_path / f"{left_warm}-{right_warm}-{side}"
            folder.mkdir()
            path = folder / "t.pfw.gz"
            path.write_bytes(_gzip_blocks(blocks))
            if warm:
                with Indexer(files=[str(path)]) as indexer:
                    indexer.ensure()
            paths.append(path)
        program = f"union (from {json.dumps(str(paths[1]))}) | {stages}"
        got = TraceViewer(str(paths[0])).duql(program).collect().to_arrow().to_pydict()
        assert got == want, (left_warm, right_warm)


def test_a_read_that_stops_or_fails_early_does_not_end_the_process(tmp_path):
    for i in range(40):
        (tmp_path / f"{i}").mkdir()
        for j in range(16):
            rows = [[_event(k, l=j if j % 2 else [j, j + 1]) for k in range(200)]]
            (tmp_path / f"{i}" / f"{j}.pfw.gz").write_bytes(_gzip_blocks(rows))
    broken = tmp_path / "broken.pfw.gz"
    whole = _gzip_blocks([[_event(k, l=[k])] for k in range(64)])
    broken.write_bytes(whole[:-8] + bytes(4) + whole[-4:])
    code = """
import sys
from dftracer.utils.errors import DFTUtilsError
from dftracer.utils.trace import TraceViewer

for folder in sys.argv[2:]:
    chunks = TraceViewer(folder).duql("select args.r, args.l").stream()
    next(chunks)
    chunks.close()
for program in ("select args.l", "derive z = 1 | select args.l"):
    try:
        TraceViewer(sys.argv[1]).duql(program).collect()
    except DFTUtilsError as error:
        print("is damaged" in str(error))
"""
    folders = [str(tmp_path / f"{i}") for i in range(40)]
    done = subprocess.run(
        [sys.executable, "-c", code, str(broken), *folders],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.split() == ["True"] * 2, done.stdout


@pytest.mark.parametrize(
    "program",
    [
        "derive c = args.x ?? 1",
        "derive c = if(args.r == 0, args.x, pid) | select c",
        "derive c = slice(args.l, 1), d = sort(args.w) | select c",
        "pivot args.r in [0] { n = count() }",
        "lookup (from data | select r = args.r, k = args.x) on args.r == r | derive c = k ?? 1",
        "lookup (from data | select ts, dur, k = args.r) on args.r == k overlap into v"
        " | derive n = len(v)",
        "where args.r in (from data | select args.r) | select args.r",
        "let t = select args.r, args.x; from t | derive c = args.x ?? args.r",
        "union (from data | select z = args.x ?? 1) | select z",
    ],
)
def test_a_plain_explain_neither_scans_nor_writes(tmp_path, program):
    from dftracer.utils.trace import TraceViewer

    path = tmp_path / "t.pfw.gz"
    path.write_bytes(_gzip_blocks(LISTS))
    tv = TraceViewer([str(path)])
    text = tv.explain_duql(program)
    assert "\n".join(tv.duql("explain " + program).collect().to_dict()["plan"]) + "\n" == text
    assert [p.name for p in tmp_path.iterdir()] == ["t.pfw.gz"]
    # The query itself still builds the index.
    tv.duql(program).collect()
    assert (tmp_path / ".dftindex").exists()


OPEN_TYPES = [[_event(i, x=i + 2, f=i + 0.5, s="ab"[i % 2], l=[i], o={"a": i})] for i in range(4)]
SIDE = "let s = from data | select k = args.r, t = ts, v = args.x, w = args.s; lookup s on "


@pytest.mark.parametrize(
    "program",
    [
        SIDE + "args.r == k asof ts == t",
        SIDE + "args.r == k asof ts == t nearest",
        SIDE + "ts == t asof args.r == k",
        SIDE + "args.s == w asof args.r == k",
        SIDE + "args.r + 1 == k asof args.x == v",
        "let s = from data | select args.r, ts, v = args.x; lookup s on args.r asof ts",
        "let s = from data | group k = args.s { t = max(args.x) };"
        " lookup s on args.s == k asof args.r == t",
        "let s = from data | derive q = args.r ?? 1 | select q, ts; lookup s on args.r == q asof ts",
        SIDE + "args.f == k",
        SIDE + "args.r == k into q",
        "lookup (from data | select pid, ts = args.r, dur = args.x) on pid overlap into m",
        "select k = args.r | union (from data | select k = args.f)",
        "unpivot args.r, args.f as k, v | select k, v",
        "pivot args.s { m = sum(args.x) }",
        "window args.s sort args.r { p = lag(args.x), c = sum(args.x) over 2 rows }",
        "window sort args.f { c = sum(args.x) over 2 }",
        "window sort ts { a = arg_max(args.s, args.x), b = first(args.o) }",
        "session args.s gap 2",
        "bucket 1 fill linear | agg { c = max(args.x) }",
        "bucket 2 every 1 | group args.s { c = max(args.x) }",
        "group args.s { n = sum(args.x), m = max(args.f) } | derive z = n + 1 | where z > 2",
        "group z = args.x ?? 1 { n = count() }",
        "sort args.x, -args.s | take 1 by args.s",
        "expand args.l as e | derive z = e + 1",
        'parse args.s ~ "(?<op>a)"',
        "derive m = (from data | where args.r == ^.args.r | agg { m = max(args.x) })",
        "derive a = keys(args.o), b = values(args.o), c = min(args.l), d = args.l[0]",
        "derive w = args.x + 1",
        "window args.r sort ts { rn = row_number() }",
        "sample 100%",
    ],
)
def test_a_plain_explain_plans_each_query_that_runs(tmp_path, program):
    from dftracer.utils.index import Indexer
    from dftracer.utils.trace import TraceViewer

    path = tmp_path / "t.pfw.gz"
    path.write_bytes(_gzip_blocks(OPEN_TYPES))
    tv = TraceViewer([str(path)])
    assert tv.explain_duql(program)
    assert [p.name for p in tmp_path.iterdir()] == ["t.pfw.gz"]
    for _ in ("fresh", "warm"):
        assert tv.duql(program).lazy().explain()
        assert "analyze:" in tv.duql(program).lazy().explain(analyze=True)
        assert tv.duql(program).collect().num_rows > 0
        with Indexer(str(path)) as indexer:
            indexer.ensure()


@pytest.mark.parametrize("clause", ["nope == k asof ts == t", "ts == t asof args.r == nope"])
def test_an_explain_still_refuses_a_lookup_by_a_column_that_is_not_there(tmp_path, clause):
    from dftracer.utils.trace import TraceViewer

    path = tmp_path / "t.pfw.gz"
    path.write_bytes(_gzip_blocks(OPEN_TYPES))
    program = SIDE.replace("lookup", "select ts, args.r | lookup") + clause
    with pytest.raises(ValueError, match="nope"):
        TraceViewer([str(path)]).explain_duql(program)


@pytest.mark.parametrize("threads", ["1", "4"])
def test_a_first_read_types_a_field_of_lists_and_numbers_once(tmp_path, threads):
    values = [[1, 2]] * 40 + [3] * 40
    folders = []
    for order in (values, values[::-1]):
        for files in (1, 2):
            folder = tmp_path / str(len(folders))
            folder.mkdir()
            rows = [[_event(i, l=v)] for i, v in enumerate(order)]
            for i in range(files):
                part = rows[i * len(rows) // files : (i + 1) * len(rows) // files]
                (folder / f"{i}.pfw.gz").write_bytes(_gzip_blocks(part))
            folders.append(str(folder))
    code = """
import sys
from dftracer.utils import collect_all
from dftracer.utils.trace import TraceViewer

def rows(frame):
    got = frame.to_dict()
    assert all(v is None or v == 3 for v in got["args.l"]), got
    return len(got["args.l"]), sum(v == 3 for v in got["args.l"])

for budget in (0, 1 << 20):
    for folder in sys.argv[1:]:
        trace = TraceViewer(folder).memory_budget(budget)
        first = trace.duql("select args.l")
        assert rows(first.collect()) == (80, 40)
        both = [first, trace.duql("derive z = 1 | select args.l")]
        assert [rows(f) for f in collect_all(both)] == [(80, 40)] * 2
    sys.argv[1:] = [f + "b" for f in sys.argv[1:]]
"""
    for folder in folders:
        shutil.copytree(folder, folder + "b")
    env = dict(os.environ, DFTRACER_UTILS_THREADS=threads)
    done = subprocess.run(
        [sys.executable, "-c", code, *folders], env=env, capture_output=True, text=True, timeout=120
    )
    assert done.returncode == 0, done.stderr


def test_a_plain_explain_of_a_wildcard_asks_for_the_index(tmp_path):
    from dftracer.utils.trace import TraceViewer

    path = tmp_path / "t.pfw.gz"
    path.write_bytes(_gzip_blocks(LISTS))
    with pytest.raises(ValueError, match="build the full index"):
        TraceViewer([str(path)]).explain_duql("select args.*")
    assert [p.name for p in tmp_path.iterdir()] == ["t.pfw.gz"]


@pytest.mark.parametrize(
    "program", ["derive c = args.x", "derive c = args.x ?? 1", "pivot pid in [1] { n = count() }"]
)
def test_a_missing_file_is_the_error_of_the_run(tmp_path, program):
    from dftracer.utils.errors import DFTUtilsNotFoundError
    from dftracer.utils.trace import TraceViewer

    q = TraceViewer([str(tmp_path / "none.pfw.gz")]).duql(program)
    with pytest.raises(DFTUtilsNotFoundError):
        q.collect()


def test_a_plain_column_of_nulls_has_the_type_of_the_catalog(tmp_path):
    from dftracer.utils.index import Indexer
    from dftracer.utils.trace import TraceViewer

    path = str(tmp_path / "t.pfw.gz")
    with open(path, "wb") as f:
        f.write(_gzip_blocks([[_event(0, w=["a"])], [_event(1)]]))
    with Indexer(files=[path]) as ix:
        ix.ensure()
    got = TraceViewer([path]).duql("derive c = args.w[7] | select c").collect().to_arrow()
    assert got.to_pydict() == {"c": [None, None]}
    assert "string" in str(got.schema.field("c").type)


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("select", ["args.l", "args.l, args.r", "l"])
def test_a_plain_select_gives_the_lists_of_a_trace(tmp_path, warm, select):
    got = _ask(tmp_path / "t", [TRACES["lists"]], f"select {select}", warm)
    # A plain select gives the rows in any order.
    assert sorted(got["args.l"], key=repr) == sorted(LISTS_L, key=repr)


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("key", ["cat", "args.s"])
@pytest.mark.parametrize("values", ["v = args.r", "v = args.s", "v = args.s, u = args.r"])
@pytest.mark.parametrize("clause", ["", " asof args.r == t"])
def test_a_side_key_of_nulls_matches_no_row(tmp_path, warm, key, values, clause):
    rows = [_event(i, s=s) for i, s in enumerate(["", None, "x"])]
    side = f"from data | where args.r == 1 | select k = args.s, t = ts, {values}"
    program = f"lookup ({side}) on {key} == k{clause} | select args.r, v | sort args.r"
    got = _ask(tmp_path / "t", [[rows]], program, warm)
    assert got == {"args.r": [0, 1, 2], "v": [None] * 3}


GROUPED = {"cat": ["c", "c"], "args.s": ["", "x"], "g": [1, 1]}


@pytest.mark.parametrize("budget", [0, 1 << 20])
@pytest.mark.parametrize(
    "program, want",
    [
        ("group cat, args.s { g = min(pid) }", GROUPED),
        ("select args.s, pid, cat | group cat, args.s { g = min(pid) }", GROUPED),
        (
            "select args.s, pid, cat | pivot args.s in ['x', 'z'] { g = min(pid) }",
            {"cat": ["c"], "g.x": [1], "g.z": [None]},
        ),
    ],
)
def test_a_group_of_a_first_read_keeps_its_columns_in_order(tmp_path, budget, program, want):
    from dftracer.utils.trace import TraceViewer

    path = tmp_path / "t.pfw.gz"
    path.write_bytes(_gzip_blocks([[_event(0, s=""), _event(1, s="x")]] * 2))
    trace = TraceViewer([str(path)]).memory_budget(budget)
    got = trace.duql(program).collect().to_arrow().to_pydict()
    assert (list(got), got) == (list(want), want)


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("plan", ["", "derive z = 1 | "])
@pytest.mark.parametrize("width", [7, 49, 100])
def test_a_linear_fill_gives_doubles_with_and_without_a_gap(tmp_path, warm, plan, width):
    got = _ask(
        tmp_path / "t",
        [TRACES["far"]],
        f"{plan}bucket {width} fill linear | agg {{ g = max(args.a), s = first(name), n = count() }}",
        warm,
    )
    assert {type(v) for v in got["g"]} == {float}
    assert {type(v) for v in got["n"]} == {int}
    assert got["g"][-1] == 49.0
    assert got["g"] == ([49.0] if width == 100 else [float(b) for b in got["bucket"]])


def test_a_choice_nested_thirty_deep_is_compiled_once(tmp_path):
    deep = "pid"
    for k in range(30):
        deep = f"if(args.r == {k + 1}, {'pid' if k % 2 else 'args.x'}, {deep})"
    got = _ask(tmp_path / "t", [TRACES["signs"]], f"derive c = {deep} | select c", True)
    assert got == {"c": [None, 1]}


# Whole numbers that one double stands for, or that stand beside a double, with
# the row of the greatest and of the least.
TOP = 2**63
CLOSE = {
    "signed": ([TOP - 2, TOP - 1, 5, 1 - TOP, -TOP], 1, 4),
    "unsigned": ([2 * TOP - 2, 2 * TOP - 1, TOP + 1, TOP], 1, 3),
    "mixed": ([TOP - 1, TOP + 1, TOP + 2, -5, 1 - TOP, -TOP], 2, 5),
    "doubles": ([TOP - 2, TOP - 1, 1.5, 1 - TOP, -TOP], 1, 4),
}
BY = "a = arg_max(ts, args.s), b = arg_min(ts, args.s)"
OF_X = "a = arg_max(ts, x), b = arg_min(ts, x)"
IN_FRAME = "a = arg_max(ts, args.s) over {0}, b = arg_min(ts, args.s) over {0}"


def _close_rows(name):
    return [[_event(i, s=v, k=None if i % 2 else 7)] for i, v in enumerate(CLOSE[name][0])]


@pytest.mark.parametrize("name", CLOSE)
@pytest.mark.parametrize(
    "program",
    [
        f"group {{ {BY} }}",
        "group { a = arg_max(ts, s), b = arg_min(ts, s) }",
        f"group name {{ {BY} }}",
        f"group args.none {{ {BY} }}",
        f"group args.none, cat {{ {BY} }}",
        f"sort -ts | group args.none {{ {BY} }}",
        f"sort args.s | group {{ {BY} }}",
        f"where args.s != 0 | group args.none {{ {BY} }}",
        f"let r = where ts >= 0; union (from r) | group args.none {{ {BY} }}",
        f"let r = where ts >= 0 | select ts, x = args.s; from r | group {{ {OF_X} }}",
        f"select ts, args.s | group {{ {BY} }}",
        f"select ts, x = args.s | group {{ {OF_X} }}",
        f"derive y = args.s | derive x = y | drop y | group args.none {{ {OF_X} }}",
        f"rename x = args.s | group {{ {OF_X} }}",
        f"distinct args.s, ts | group {{ {BY} }}",
        f"bucket 1s | group name {{ {BY} }}",
        f"from all | group name {{ {BY} }}",
        f"window {{ {BY} }} | where ts == 1",
        f"window name, args.none {{ {BY} }} | where ts == 1",
        f"rename x = args.s | window name {{ {OF_X} }} | where ts == 1",
        f"window name sort ts {{ {IN_FRAME.format('100 rows')} }} | sort -ts | where args.r > 2",
        f"window name sort ts {{ {IN_FRAME.format('1s')} }} | sort -ts | where args.r > 2",
    ],
)
def test_arg_max_tells_whole_numbers_apart_that_one_double_stands_for(tmp_path, name, program):
    _, most, least = CLOSE[name]
    for at, got in _answers(tmp_path / "t", _close_rows(name), program).items():
        assert (got["a"][0], got["b"][0]) == (most, least), at


@pytest.mark.parametrize("warm", [False, True])
def test_arg_max_keeps_the_digits_under_two_keys_and_in_a_pivot(tmp_path, warm):
    rows = _close_rows("mixed")
    want = {7: (2, 4), None: (1, 5)}
    two = _ask(tmp_path / "two", [rows], f"group args.k, name {{ {BY} }}", warm)
    assert dict(zip(two["args.k"], zip(two["a"], two["b"]))) == want
    pivot = "select ts, name, args.s, args.k | pivot args.k in [7] "
    got = _ask(tmp_path / "pivot", [rows], pivot + f"{{ {BY} }}", warm)
    assert (got["a.7"], got["b.7"]) == ([2], [4])


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("keys", [(), ("name",), ("args.none",), ("name", "args.none")])
@pytest.mark.parametrize("name", CLOSE)
def test_the_viewer_argmax_tells_close_whole_numbers_apart(tmp_path, warm, keys, name):
    from dftracer.utils.index import Indexer
    from dftracer.utils.trace import TraceViewer

    _, most, _ = CLOSE[name]
    rows = _close_rows(name)
    for shape, blocks in {"one": [sum(rows, [])], "many": rows}.items():
        path = tmp_path / shape / "t.pfw.gz"
        path.parent.mkdir()
        path.write_bytes(_gzip_blocks(blocks))
        if warm:
            with Indexer(files=[str(path)]) as indexer:
                indexer.ensure()
        for budget in (0, 1 << 20):
            trace = TraceViewer(str(path)).memory_budget(budget)
            got = trace.group_by(*keys).agg("argmax:ts:args.s").collect().to_dict()
            assert list(got.values())[-1] == [str(most)], (shape, budget)


@pytest.mark.parametrize(
    "values, most, least",
    [(["10", 9, "x", 100], 2, 1), ([5, [1], 3, {"a": 1}, 7], 4, 2), ([True, 5, "a", 0.5], 2, 3)],
)
def test_a_window_orders_a_mixed_field_as_a_group_does(tmp_path, values, most, least):
    blocks = [[_event(i, s=v)] for i, v in enumerate(values)]
    for i, stage in enumerate(("group name", "window name")):
        program = f"{stage} {{ {BY} }} | select a, b | distinct"
        for at, got in _answers(tmp_path / str(i), blocks, program).items():
            assert got == {"a": [most], "b": [least]}, at


MADE = [
    [_event(0) | {"name": "read"}],
    [_event(1) | {"name": "write", "ph": "C"}],
    [_event(2) | {"name": "read", "ph": 1}, _event(3) | {"name": "open"}],
    [_event(4) | {"name": "n", "ph": 2}],
]


@pytest.mark.parametrize(
    "program, want",
    [
        ("where io_cat == 1 | select ts, io_cat", {"ts": [0, 2], "io_cat": [1, 1]}),
        ("select ts, io_cat | where io_cat == 1", {"ts": [0, 2], "io_cat": [1, 1]}),
        ("where io_cat in [1, 3] | select ts", {"ts": [0, 2, 3]}),
        ("where not (io_cat == 1) | select ts", {"ts": [1, 3, 4]}),
        ("where io_cat == 1 or ts == 1 | select ts", {"ts": [0, 1, 2]}),
        ("where io_cat + 0 == 1 and ts > 0 | select ts", {"ts": [2]}),
        ("where ts > 0 | where io_cat == 1 | where ts < 9 | select ts", {"ts": [2]}),
        ("where name == 'read' and io_cat == 1 | group { n = count() }", {"n": [2]}),
        ("where io_cat == 1 | group io_cat { n = count() }", {"io_cat": [1], "n": [2]}),
        ("where acc_pat == '0' | group { n = count() }", {"n": [5]}),
        ("where args.io_cat == 1 | select ts", {"ts": []}),
        ("let r = where io_cat == 1; from r | select ts", {"ts": [0, 2]}),
        ("from all | where io_cat == 1 | select ts", {"ts": [0, 2]}),
        (
            "from all | sort -ts | select ts, io_cat",
            {"ts": [4, 3, 2, 1, 0], "io_cat": [6, 3, 1, 2, 1]},
        ),
        (
            "from all | where ts > 2 | derive x = args.none | select ts, x",
            {"ts": [3, 4], "x": [None] * 2},
        ),
        ("group ph { n = count() } | sort ph", {"ph": [1, 2], "n": [3, 2]}),
        ("sort ts | group ph { n = count() } | sort ph", {"ph": [1, 2], "n": [3, 2]}),
        (
            "group ph, io_cat { n = count() } | group ph { n = sum(n) } | sort ph",
            {"ph": [1, 2], "n": [3, 2]},
        ),
        ("where ph == 'X' | group ph { n = sum(dur) }", {"ph": [1], "n": [2]}),
        ("group { m = max(ph), s = sum(ph) }", {"m": [2], "s": [7]}),
    ],
)
def test_a_column_that_the_scan_makes_reads_the_same_before_and_after_a_stage(
    tmp_path, program, want
):
    for at, got in _answers(tmp_path / "t", MADE, program).items():
        assert got == want, at
