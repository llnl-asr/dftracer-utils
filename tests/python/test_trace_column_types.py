# SPDX-License-Identifier: MIT
"""A field of a trace has one type in the whole answer, whatever the values of
each block are, with no scan before the query and with one."""

import gzip
import json
from itertools import combinations

import pytest

import dftracer.utils as dftu
from dftracer.utils import DType, col
from dftracer.utils.trace import TraceViewer

BIG = 2**64 - 1
SIGN = 2**63
PAST = 2**53 + 1  # no double holds it
INT, UINT, FLOAT, TEXT = DType.INT64, DType.UINT64, DType.FLOAT64, DType.STRING
MISSING = object()

each_state = pytest.mark.parametrize("scanned", [False, True], ids=["fresh", "scanned"])
each_budget = pytest.mark.parametrize("budget", [None, 1], ids=["free", "budget"])
STEPS = ["scan", "sort", "tail", "filter"]
each_batch = pytest.mark.parametrize("batch", [0, 1, 3])


def write(path, blocks, form="events", **more):
    """One gzip member a block of values of ``v``; ``r`` is the row number."""
    row = 0
    with path.open("wb") as out:
        for block in blocks:
            lines = []
            for value in block:
                args = {"r": row, "v": value, **{n: c[row] for n, c in more.items()}}
                args = {n: v for n, v in args.items() if v is not MISSING}
                event = {"name": "n", "ph": "X", "ts": row, "dur": 1, "args": args}
                lines.append(json.dumps(event if form == "events" else args) + "\n")
                row += 1
            out.write(gzip.compress("".join(lines).encode()))
    return str(path)


def plan(path, scanned, budget=None, names=("r", "v"), form="events"):
    if scanned:
        TraceViewer(path).collect()
    lazy = TraceViewer(path).lazy()
    if form == "events":
        lazy = lazy.select(*(f"args.{n}" for n in names))
        lazy = lazy.rename({f"args.{n}": n for n in names})
    else:
        lazy = lazy.select(*names)
    return lazy if budget is None else lazy.memory_budget(budget)


def in_step(lazy, step):
    """``lazy`` with a step that keeps all of its rows, in the order of ``r``."""
    if step == "sort":
        return lazy.sort("r")
    return {
        "scan": lambda: lazy,
        "tail": lambda: lazy.tail(9),
        "filter": lambda: lazy.filter(col("r") >= 0),
    }[step]()


def cells(frame, name):
    return frame[name].to_list(), frame[name].dtype


def outputs(make, tmp_path):
    """The sorted values and the type of the one column of ``make()``, as a
    collect, an Arrow stream and a table sink give them."""
    pa = pytest.importorskip("pyarrow")
    frame = make().collect()
    (name,) = frame.columns
    batches = list(pa.RecordBatchReader.from_stream(make()))
    assert len({batch.schema.field(name).type for batch in batches}) == 1
    table = str(tmp_path / "sink.pfw.gz")
    make().sink_table(table, mode="overwrite")
    sunk = dftu.scan_file(table).collect()
    return (
        cells(frame.sort(name), name),
        sorted(v for batch in batches for v in batch.column(name).to_pylist() if v is not None),
        cells(sunk.sort(name), name),
    )


FIELDS = {
    "numbers": ([[1], [0.5]], [1.0, 0.5], FLOAT),
    "nulls first": ([[None, None], [0.5]], [None, None, 0.5], FLOAT),
    "nulls then text": ([[None], ["x"], [None]], [None, "x", None], TEXT),
    "unsigned": ([[1], [BIG]], [1, BIG], UINT),
    "text and numbers": ([[5], ["x"], [PAST]], [5, "x", PAST], TEXT),
    "one block of all": ([[5, "x", PAST, 0.5]], [5, "x", PAST, 0.5], TEXT),
}
LISTS = {
    "lists": ([[[1]], [None], [[]], [[2, 3]]], [[1], None, [], [2, 3]]),
    "empty lists first": ([[[]], [["a"]]], [[], ["a"]]),
    "unsigned items": ([[[BIG]], [[1]]], [[BIG], [1]]),
    "integers and doubles": ([[[1]], [[0.5, 2]]], [[1.0], [0.5, 2.0]]),
    "numbers and text": ([[[5]], [["x", PAST]]], [["5"], ['"x"', str(PAST)]]),
    "text, then numbers": ([[["x"], []], [[1, 0.5]]], [['"x"'], [], ["1", "0.5"]]),
    # A field with values reads its lists as null.
    "lists then a value": ([[[5]], [["a"]], [2.5], [[6]]], [None, None, 2.5, None]),
    "a value then lists": ([["x"], [[5]], [None]], ["x", None, None]),
}


@each_state
@each_batch
@each_budget
@pytest.mark.parametrize("step", STEPS)
@pytest.mark.parametrize("field", FIELDS)
def test_each_step_gives_the_type_of_the_field(tmp_path, field, step, budget, batch, scanned):
    blocks, want, dtype = FIELDS[field]
    lazy = plan(write(tmp_path / "t.pfw.gz", blocks), scanned, budget)
    got = in_step(lazy, step).collect(batch).sort("r")
    assert cells(got, "v") == (want, dtype)


@each_state
@each_batch
@each_budget
@pytest.mark.parametrize("step", STEPS)
@pytest.mark.parametrize("field", LISTS)
def test_each_step_gives_the_lists_of_the_field(tmp_path, field, step, budget, batch, scanned):
    blocks, want = LISTS[field]
    path = write(tmp_path / "t.pfw.gz", blocks)
    if scanned:
        TraceViewer(path).collect()
    query = "sort args.r | select args.r, args.v"
    # After a scan a list of numbers and text is a json field, which len() refuses.
    if "value" not in field and "text" not in field:
        query = "select args.r, args.v | where len(args.v) >= 0 or args.v is null"
    lazy = TraceViewer(path).duql(query).lazy().rename({"args.r": "r", "args.v": "v"})
    lazy = lazy if budget is None else lazy.memory_budget(budget)
    assert in_step(lazy, step).collect(batch).sort("r")["v"].to_list() == want


@each_state
@each_budget
@pytest.mark.parametrize("field", LISTS)
def test_a_select_of_a_lazy_frame_reads_the_lists(tmp_path, field, budget, scanned):
    blocks, want = LISTS[field]
    path = write(tmp_path / "t.pfw.gz", blocks)
    for rows in (lambda z: z.sort("r").collect(), lambda z: z.collect().sort("r")):
        assert rows(plan(path, scanned, budget))["v"].to_list() == want


@each_state
@pytest.mark.parametrize(
    "query, want",
    [
        ("select v = index_of(slice(args.v, 1), 7)", [0, None, None]),
        ("select v = len(slice(sort(args.v), 0))", [2, 1, None]),
        ("select args.v | select v = args.v[0]", [5, 6, None]),
        ("select l = args.v | select v = l[-1]", [7, 6, None]),
        ("derive v = args.v[0] | select args.v, v", [5, 6, None]),
        ("select v, args.v", [[5, 7], [6], None]),
        ("where args.v[0] == 6 | select v = args.v", [[6]]),
    ],
)
def test_a_late_stage_reads_the_lists_of_a_field(tmp_path, query, want, scanned):
    path = write(tmp_path / "t.pfw.gz", [[[5, 7]], [[6]], [None]])
    if scanned:
        TraceViewer(path).collect()
    got = TraceViewer(path).duql(f"sort args.r | {query}").collect()
    assert got["v"].to_list() == want


@each_state
@each_budget
@pytest.mark.parametrize("blocks", [[[1], [[5]]], [[[5]], [1]]], ids=["value first", "list first"])
@pytest.mark.parametrize(
    "query, want",
    [
        ("group args.v { n = count() }", {(1, 1), (None, 1)}),
        ("distinct args.v", {(1,), (None,)}),
        ("sort args.r | select args.v | distinct args.v", {(1,), (None,)}),
        ("sort args.r | group args.v { n = count() }", {(1, 1), (None, 1)}),
        (
            "select args.r, args.v | unpivot args.v as k, v | select v = string(v)",
            {("1",), (None,)},
        ),
    ],
)
def test_a_list_beside_a_value_is_a_null_key(tmp_path, blocks, query, want, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", blocks)
    if scanned:
        TraceViewer(path).collect()
    lazy = TraceViewer(path).duql(query).lazy()
    got = (lazy if budget is None else lazy.memory_budget(budget)).collect()
    assert {tuple(row[n] for n in got.columns) for row in got.to_dicts()} == want


@each_state
@each_budget
@pytest.mark.parametrize("blocks", [[[[5]], [[6]]], [[None], [[6]]]], ids=["lists", "null first"])
def test_a_field_of_only_lists_is_no_key_of_distinct(tmp_path, blocks, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", blocks)
    if scanned:
        TraceViewer(path).collect()
    lazy = TraceViewer(path).duql("distinct args.v").lazy()
    with pytest.raises(ValueError, match="'list' has no per-row value"):
        (lazy if budget is None else lazy.memory_budget(budget)).collect()


@each_state
@each_budget
@pytest.mark.parametrize("batch", [0, 1])
@pytest.mark.parametrize(
    "blocks, want",
    [
        ([[2, None], [0.5], ["x"], [1]], None),
        ([[BIG], [1], [0.5]], [2, 1, 0]),
    ],
    ids=["text and numbers", "numbers"],
)
def test_a_sort_by_the_field_is_the_sort_of_the_whole_column(
    tmp_path, blocks, want, batch, budget, scanned
):
    path = write(tmp_path / "t.pfw.gz", blocks)
    got = plan(path, scanned, budget).sort("v").collect(batch)
    assert got["r"].to_list() == (
        want or plan(path, True).collect().sort("r").sort("v")["r"].to_list()
    )


WINDOWS = {
    "shift": (lambda v: v.shift(1), [None, 1.0, 0.5, 2.0, None]),
    "cum_sum": (lambda v: v.cum_sum(), [1.0, 1.5, 3.5, None, 6.5]),
    "cum_max": (lambda v: v.cum_max(), [1.0, 1.0, 2.0, None, 3.0]),
    "cum_min": (lambda v: v.cum_min(), [1.0, 0.5, 0.5, None, 0.5]),
    "forward_fill": (lambda v: v.forward_fill(), [1.0, 0.5, 2.0, 2.0, 3.0]),
    "max": (lambda v: v.max(), [3.0] * 5),
    "sum": (lambda v: v.sum(), [6.5] * 5),
}


@each_state
@each_budget
@pytest.mark.parametrize("form", ["events", "lines"])
@pytest.mark.parametrize("batch", [0, 1])
@pytest.mark.parametrize("name", WINDOWS)
def test_over_carries_values_not_bits(tmp_path, name, batch, form, budget, scanned):
    make, want = WINDOWS[name]
    blocks = [[1], [0.5], [2, None], [3]]
    path = write(tmp_path / "t.pfw.gz", blocks, form, k=[7] * 5)
    lazy = plan(path, scanned, budget, ("r", "k", "v"), form).sort("r")
    got = lazy.with_column("c", make(col("v")).over(["k"])).sort("r").collect(batch)
    assert cells(got, "c") == (want, FLOAT)


@each_state
@each_budget
@pytest.mark.parametrize("name", ["cum_max", "cum_min", "cum_sum", "shift"])
def test_a_running_value_past_int64_stays_exact(tmp_path, name, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[1], [SIGN], [5]], k=[7] * 3)
    lazy = plan(path, scanned, budget, ("r", "k", "v")).sort("r")
    got = lazy.with_column("c", getattr(col("v"), name)().over(["k"])).sort("r").collect(1)
    want = {
        "cum_max": [1, SIGN, SIGN],
        "cum_min": [1, 1, 1],
        "cum_sum": [1, SIGN + 1, SIGN + 6],
        "shift": [None, 1, SIGN],
    }
    assert cells(got, "c") == (want[name], UINT)


MIXED_SIGNS = [[SIGN, 1], [-3, 1], [7, -8]]  # no integer type holds all of them


@each_state
@each_budget
@pytest.mark.parametrize("batch", [0, 1])
@pytest.mark.parametrize(
    "name, want",
    [
        ("cum_sum", [2.0**63, 1.0, 2.0**63, 2.0, 2.0**63, -6.0]),
        ("cum_min", [2.0**63, 1.0, -3.0, 1.0, -3.0, -8.0]),
        ("shift", [None, None, 2.0**63, 1.0, -3.0, 1.0]),
    ],
)
def test_over_joins_integers_of_two_signs(tmp_path, name, want, batch, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", MIXED_SIGNS, k=[0, 1] * 3)
    lazy = plan(path, scanned, budget, ("r", "k", "v"))
    got = lazy.with_column("c", getattr(col("v"), name)().over(["k"])).sort("r").collect(batch)
    assert cells(got, "c") == (want, FLOAT)


@each_state
@each_budget
def test_a_partition_key_of_two_signs_is_one_partition(tmp_path, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", MIXED_SIGNS)
    lazy = plan(path, scanned, budget).window(["v"], ["r"], [("ntile", 2, "w")])
    assert lazy.sort("r").collect()["w"].to_list() == [1, 1, 1, 2, 1, 1]


@pytest.mark.parametrize("rows, is_exact", [(8, True), (20000, False)])
def test_integers_in_turn_with_floats_make_few_blocks(tmp_path, rows, is_exact):
    values = [PAST + 2 * i if i % 2 else i + 0.5 for i in range(rows)]
    path = write(tmp_path / "t.pfw.gz", [values])
    blocks = [b["args.v"] for b in TraceViewer(path).select("args.v").stream()]
    assert (INT in {b.dtype for b in blocks}) == is_exact
    assert len(blocks) < 200
    assert cells(plan(path, False).sort("r").collect(), "v") == ([float(v) for v in values], FLOAT)


def test_the_limit_of_blocks_is_for_each_field(tmp_path):
    turns = [PAST + 2 * i if i % 2 else i + 0.5 for i in range(12)]
    same = [0.5] * len(turns)
    path = write(tmp_path / "t.pfw.gz", [turns + same], w=same + turns)
    seen = {"args.v": set(), "args.w": set()}
    for block in TraceViewer(path).select(*seen).stream():
        for name, values in seen.items():
            values.update(block[name].to_list())
    exact = {v for v in turns if isinstance(v, int)}
    for name, values in seen.items():
        assert exact <= {v for v in values if isinstance(v, int)}, name


@each_state
@each_budget
@pytest.mark.parametrize("batch", [0, 1])
@pytest.mark.parametrize(
    "call, want",
    [
        ("ntile(2)", [1, 1, 2, 1]),
        ("percent_rank()", [0.0, 0.0, 1.0, 0.0]),
        ("cume_dist()", [2 / 3, 2 / 3, 1.0, 1.0]),
    ],
)
def test_a_key_that_is_1_and_1_0_is_one_partition(tmp_path, call, want, batch, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[1], [1.0, 1], [0.5]], w=[1, 1, 2, 9])
    if scanned:
        TraceViewer(path).collect()
    query = f"select r = args.r, v = args.v, w = args.w | window v sort w {{ c = {call} }} | sort r"
    lazy = TraceViewer(path).duql(query).lazy()
    got = (lazy if budget is None else lazy.memory_budget(budget)).collect(batch)
    assert got["c"].to_list() == want


@each_state
@pytest.mark.parametrize("form", ["events", "lines"])
@pytest.mark.parametrize("ascending", [True, False])
@pytest.mark.parametrize("method", ["average", "min", "max", "dense", "ordinal"])
@pytest.mark.parametrize(
    "values",
    [[SIGN, 1, None, SIGN, BIG], [0.5, 2, None, 2, 1e-20, 2e-20], [3, -1, 3, 3, None, 0]],
    ids=["unsigned", "doubles", "signed"],
)
def test_a_rank_of_an_unread_column_is_the_eager_rank(
    tmp_path, values, method, ascending, form, scanned
):
    blocks, keys, names = [[v] for v in values], [r % 2 for r in range(6)], ("r", "k", "v")
    path = write(tmp_path / "t.pfw.gz", blocks, form, k=keys)
    whole = plan(path, True, names=names, form=form).collect().sort("r")
    by = {"method": method, "descending": not ascending}
    want = whole.with_column("c", col("v").rank(**by).over(["k"])).sort("r")["c"].to_list()
    # A folder with an index lists the columns of each file in it.
    (tmp_path / "own").mkdir()
    fresh = write(tmp_path / "own" / "t.pfw.gz", blocks, form, k=keys)
    lazy = plan(fresh, scanned, names=names, form=form)
    got = lazy.with_column("c", col("v").rank(**by).over(["k"])).sort("r").collect()
    assert got["c"].to_list() == want


@each_state
@each_budget
@pytest.mark.parametrize("how", ["inner", "left", "semi", "anti"])
def test_a_block_of_nulls_joins_no_value(tmp_path, how, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[None, None], ["x"]])
    right = dftu.DataFrame({"v": ["x", "y"], "n": [10, 20]}).lazy()
    lazy = plan(path, scanned, budget)
    got = lazy.join(right, on="v", how=how).sort("r").collect(1)
    rows = {"inner": [2], "left": [0, 1, 2], "semi": [2], "anti": [0, 1]}
    assert got["r"].to_list() == rows[how]
    # The trace on the right: all its keys are null.
    nulls = write(tmp_path / "n.pfw.gz", [[None]])
    got = right.join(plan(nulls, scanned, budget), on="v", how=how).sort("n").collect(1)
    assert len(got) == {"inner": 0, "left": 2, "semi": 0, "anti": 2}[how]


@each_state
@each_budget
def test_an_aggregate_over_a_field_with_a_block_of_nulls(tmp_path, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[None], ["x"], ["x", None]])
    lazy = plan(path, scanned, budget).with_column("m", col("r").max().over(["v"]))
    assert lazy.sort("r").collect(1)["m"].to_list() == [3, 2, 2, 3]


@each_state
@each_budget
def test_set_union_keeps_integers_past_int64(tmp_path, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[BIG, 5], [1]])
    lazy = plan(path, scanned, budget).group_by(["r"])
    lazy = lazy.agg(col("v").set_union(typed=True).alias("s"))
    assert lazy.sort("r").collect(1)["s"].to_list() == [[BIG], [5], [1]]
    more = dftu.DataFrame({"r": [9]}).lazy().with_column("s", col("r") * 0 + 7)
    more = more.group_by(["r"]).agg(col("s").set_union(typed=True).alias("s"))
    small = plan(write(tmp_path / "s.pfw.gz", [[1]]), scanned, budget).group_by(["r"])
    small = small.agg(col("v").set_union(typed=True).alias("s"))
    assert sorted(small.concat(more).collect()["s"].to_list()) == [[1], [7]]


@each_batch
def test_arithmetic_of_a_scanned_unsigned_field_is_exact(tmp_path, batch):
    path = write(tmp_path / "t.pfw.gz", [[1], [BIG]], w=[SIGN, 2])
    lazy = plan(path, True, names=("r", "v", "w"))
    got = lazy.with_column("p", col("v") * col("w")).sort("r").collect(batch)
    assert cells(got, "p") == ([SIGN, 2**64 - 2], UINT)


@each_state
def test_duql_groups_and_sums_an_unsigned_field(tmp_path, scanned):
    path = write(tmp_path / "t.pfw.gz", [[BIG, 1]])
    if scanned:
        TraceViewer(path).collect()

    def ask(query):
        got = TraceViewer(path).duql(query).collect()
        return {n: got[n].to_list() for n in got.columns}

    keys = ask("group args.v { n = count(), m = max(args.v) } | sort args.v")
    assert keys == {"args.v": [1, BIG], "n": [1, 1], "m": [1, BIG]}
    # The docs: a sum outside int64 is null.
    sums = ask("group args.r { s = sum(args.v) } | sort args.r")
    assert sums == {"args.r": [0, 1], "s": [None, 1]}
    assert sums == ask("sort args.r | group args.r { s = sum(args.v) } | sort args.r")


@each_state
@pytest.mark.parametrize(
    "test, blocks, want",
    [
        ("len(args.v) == 0", [[[]], [None], [MISSING], [[1]]], [0]),
        ("args.v is not null", [[[]], [None], [[1]]], [0, 2]),
        ("len(args.v) > 1", [[None], [["a", "b"]], [["c"]]], [1]),
        ('args.v == "x"', [[None], ["x"], ["y"]], [1]),
        ("args.v > 1", [[1], [BIG], [0]], [1]),
    ],
)
def test_a_filter_after_the_scan_reads_each_block_alike(tmp_path, test, blocks, want, scanned):
    path = write(tmp_path / "t.pfw.gz", blocks)
    if scanned:
        TraceViewer(path).collect()
    late = TraceViewer(path).duql(f"sort args.r | where {test} | select args.r").collect()
    early = TraceViewer(path).duql(f"where {test} | sort args.r | select args.r").collect()
    assert late["args.r"].to_list() == want
    assert early["args.r"].to_list() == want


@each_state
@pytest.mark.parametrize(
    "step",
    [
        lambda q: q.sort("args.r"),
        lambda q: q.sort("args.r", descending=True),
        lambda q: q.reverse(),
        lambda q: q.with_column("z", col("args.r") + 1).drop("z"),
    ],
    ids=["sort", "descending", "reverse", "with_column"],
)
def test_a_step_keeps_the_order_of_a_select(tmp_path, step, scanned):
    path = write(tmp_path / "t.pfw.gz", [[1, 2]])
    if scanned:
        TraceViewer(path).collect()
    lazy = TraceViewer(path).lazy().select("args.v", "args.r", "name")
    assert list(step(lazy).collect().columns) == ["args.v", "args.r", "name"]


@each_state
def test_a_plan_after_a_pivot_with_no_column(tmp_path, scanned):
    path = write(tmp_path / "t.pfw.gz", [[1]], h=["a"])
    right = dftu.DataFrame({"h": ["b", None], "w": [3, 4]}).lazy().filter(col("w") == 4)
    lazy = plan(path, scanned, names=("r", "v", "h")).join(right, on=["h"], how="right")
    assert lazy.pivot("w", "h", "r", "last").select("w").collect()["w"].to_list() == [4]


def test_a_boolean_is_1_or_0(tmp_path):
    path = write(tmp_path / "t.pfw.gz", [[True], [False]])
    for scanned in (False, True):
        assert cells(plan(path, scanned).sort("r").collect(), "v") == ([1, 0], INT)
        got = TraceViewer(path).duql("where args.v == true | select args.r").collect()
        assert got["args.r"].to_list() == [0]


BOOL_TESTS = {
    "in [True]": lambda v: v.is_in([True]),
    "in [False]": lambda v: v.is_in([False]),
    "in [0, 3]": lambda v: v.is_in([0, 3]),
    "in [0.0, 0.5]": lambda v: v.is_in([0.0, 0.5]),
    "not in [1]": lambda v: ~v.is_in([1]),
    "not in [7]": lambda v: ~v.is_in([7]),
    "== 1": lambda v: v == 1,
    "== 0": lambda v: v == 0,
    "!= 0": lambda v: v != 0,
    "!= 5": lambda v: v != 5,
    ">= 1": lambda v: v >= 1,
    "> 1": lambda v: v > 1,
    "< 0.5": lambda v: v < 0.5,
    "<= 0.0": lambda v: v <= 0.0,
    "not == 5": lambda v: ~(v == 5),
    "not > 2": lambda v: ~(v > 2),
    "not < 1": lambda v: ~(v < 1),
    "not (not != 1)": lambda v: ~~(v != 1),
    "not (== 1 or > 2)": lambda v: ~((v == 1) | (v > 2)),
    "== 1 and >= 1": lambda v: (v == 1) & (v >= 1),
}


@each_state
@pytest.mark.parametrize(
    "values", [[True, False, None, MISSING], [True, 3, 0, False, 1, None, 0.5, MISSING]]
)
def test_a_filter_reads_a_boolean_as_its_column_does(tmp_path, values, scanned):
    path = write(tmp_path / "t.pfw.gz", [values[:2], values[2:]])
    whole = plan(path, True).sort("r").collect()
    for i, (name, test) in enumerate(BOOL_TESTS.items()):
        want = whole.filter(test(col("v")))["r"].to_list()
        # A new file of the same rows has no index.
        fresh = write(tmp_path / f"{i}.pfw.gz", [values[:2], values[2:]])
        if scanned:
            TraceViewer(fresh).collect()
        # The scan takes a filter that comes before the select.
        got = TraceViewer(fresh).lazy().filter(test(col("args.v"))).select("args.r").collect()
        assert sorted(got["args.r"].to_list()) == want, name


@each_state
@pytest.mark.parametrize(
    ("query", "want"),
    [
        ("args.v == true", [0]),
        ("args.v == false", [3]),
        ("args.v in [true, 3]", [0, 1]),
        ("not (args.v == true)", [3]),
        ("args.v == 1", [4]),
    ],
)
def test_duql_compares_booleans_apart(tmp_path, query, want, scanned):
    path = write(tmp_path / "t.pfw.gz", [[True, 3], [0, False, 1, None]])
    if scanned:
        TraceViewer(path).collect()
    got = TraceViewer(path).duql(f"where {query} | select args.r").collect()
    assert sorted(got["args.r"].to_list()) == want


@each_state
@each_budget
@pytest.mark.parametrize("rows", [1, 2, 3])
def test_a_sort_after_a_limit_reads_the_rows_that_are_left(tmp_path, rows, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[3], ["x"], [PAST, 0.5]])
    got = plan(path, scanned, budget).head(rows).sort("v").collect(1).sort("r")
    values = [3, "x", PAST, 0.5]
    assert len(got) == rows
    assert got["v"].to_list() == [values[r] for r in got["r"].to_list()]


@each_state
def test_an_answer_of_no_rows_keeps_the_names_of_a_late_select(tmp_path, scanned):
    path = write(tmp_path / "t.pfw.gz", [[[-7, 1]]])
    if scanned:
        TraceViewer(path).collect()
    query = "where args.r >= 0 | sort args.r | where not any(args.v) != 1 | select args.r"
    got = TraceViewer(path).duql(query).collect()
    assert list(got.columns) == ["args.r"]
    assert got["args.r"].to_list() == []


@each_state
@each_budget
@pytest.mark.parametrize("batch", [0, 1])
@pytest.mark.parametrize("keys", [[-1, SIGN, SIGN + 1, "x"], [-1, BIG, "x"], [1, 1.0, 1, 1.0]])
def test_a_group_key_keeps_each_integer(tmp_path, keys, batch, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[key] for key in keys])
    got = plan(path, scanned, budget).group_by("v").agg(col("r").argmax(col("r")).alias("a"))
    rows = got.collect(batch)
    assert dict(zip(rows["v"].to_list(), map(int, rows["a"].to_list()), strict=True)) == {
        key: r for r, key in enumerate(keys)
    }


@each_state
@pytest.mark.parametrize("budget", [0, 1])
def test_a_concat_of_two_types_is_refused_before_it_reads(tmp_path, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[0.5], [2.5]])
    left = dftu.DataFrame({"r": [9], "v": [7]}).lazy()
    with pytest.raises(Exception, match="column 'v' type differs"):
        left.concat(plan(path, scanned)).memory_budget(budget).fill_null(0.5).collect()


@each_state
@pytest.mark.parametrize("budget", [0, 1])
def test_a_filter_that_drops_the_floats_leaves_exact_integers(tmp_path, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[PAST, PAST - 1], [0.5]])
    kept = plan(path, scanned, budget, names=("r", "v")).filter(col("r") < 2)
    assert kept.sort("v").collect()["v"].to_list() == [PAST - 1, PAST]
    assert kept.unique(["v"]).collect().num_rows == 2
    assert kept.group_by("v").agg(n=("r", "count")).collect().num_rows == 2


@each_state
@pytest.mark.parametrize("blocks", [[[7], [10**30]], [[10**30], [7]], [[2.5], [10**30]]])
def test_an_integer_past_64_bits_is_one_column_with_its_neighbours(tmp_path, blocks, scanned):
    path = write(tmp_path / "t.pfw.gz", blocks)
    lazy = plan(path, scanned)
    whole = lazy.collect()
    got = lazy.sort("v").collect(1)
    assert got["v"].to_list() == whole.sort("v")["v"].to_list()
    assert got["v"].dtype == whole["v"].dtype


@each_state
@pytest.mark.parametrize("budget", [0, 1])
def test_a_join_finds_each_number_by_its_value(tmp_path, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[PAST, PAST - 1], [float(PAST - 1), 0.5]])
    right = dftu.DataFrame({"v": [PAST - 1, PAST], "n": [0, 1]}).lazy()
    got = plan(path, scanned, budget, names=("r", "v")).join(right, on="v").sort(["r", "n"])
    assert [(row["r"], row["n"]) for row in got.collect(1).to_dicts()] == [
        *((0, 1), (1, 0)),
        *((2, 0), (2, 1)),
    ]
    assert got.collect(1)["v"].dtype == FLOAT


@each_state
@pytest.mark.parametrize("blocks", [[[2.0], [1]], [[2.0, 1]]])
def test_an_answer_of_no_rows_has_the_type_of_the_whole_column(tmp_path, blocks, scanned):
    path = write(tmp_path / "t.pfw.gz", blocks)
    none = plan(path, scanned).filter(col("v").is_in([2.0]) & (col("v") != 2.0))
    assert none.sort("v").collect()["v"].dtype == FLOAT
    assert none.group_by("v").agg(n=("v", "count")).collect()["v"].dtype == FLOAT


@pytest.mark.parametrize("blocks", [[[None, False]], [[None], [False], [1]]])
def test_a_group_of_booleans_and_nulls_reads_them_as_integers(tmp_path, blocks):
    path = write(tmp_path / "t.pfw.gz", blocks)
    for _ in range(2):
        got = TraceViewer(str(path)).duql("group args.v { n = count() }").collect()
        assert got["args.v"].dtype == INT
        assert set(got["args.v"].to_list()) == {v for block in blocks for v in block}


@each_state
@pytest.mark.parametrize(
    "blocks", [[[[None]], [None]], [[None], [[None]]], [[None], [10**30]], [[{"a": None}], [None]]]
)
def test_a_field_of_only_nulls_in_the_catalog_keeps_its_cells(tmp_path, blocks, scanned):
    path = write(tmp_path / "t.pfw.gz", blocks)
    lazy = plan(path, scanned)
    whole = lazy.collect().sort("r")
    assert lazy.sort("r").collect()["v"].to_list() == whole["v"].to_list()
    assert lazy.sort("r").collect()["v"].dtype == whole["v"].dtype


@each_state
def test_a_late_filter_on_one_block_of_lists_keeps_the_row(tmp_path, scanned):
    path = write(tmp_path / "t.pfw.gz", [[[-7, 1]]])
    if scanned:
        TraceViewer(path).collect()
    query = "sort args.r | select args.r, args.v | where any(args.v) != 1 | select args.r"
    assert TraceViewer(path).duql(query).collect()["args.r"].to_list() == [0]


@each_state
@pytest.mark.parametrize("first", ["", "select args.r, args.v | where args.r >= 0 | ", "take 9 | "])
@pytest.mark.parametrize(
    "blocks, want",
    [
        ([[1], ["x"]], [1, 3]),
        ([[[1]], ["x"]], [None, 1]),
        ([[[1]], [2]], [None] * 2),
        ([[[1]], [None], [2]], [None] * 3),
        ([[2], [0.5], [[1]]], [None] * 3),
    ],
)
def test_a_term_reads_each_block_in_the_type_of_the_field(tmp_path, blocks, want, first, scanned):
    path = write(tmp_path / "t.pfw.gz", blocks)
    if scanned:
        TraceViewer(path).collect()
    got = TraceViewer(path).duql(f"{first}select args.r, c = len(args.v)").collect()
    assert got["c"].to_list() == want


@each_state
@pytest.mark.parametrize("item, want", [("v ?? 1", [1, 1]), ("v + 1", [None, None])])
def test_a_field_of_only_nulls_takes_the_type_of_what_it_meets(tmp_path, item, want, scanned):
    path = write(tmp_path / "t.pfw.gz", [[None], [None]])
    if scanned:
        TraceViewer(path).collect()
    query = f"derive v = args.v | sort args.r | select args.r, c = {item}"
    assert cells(TraceViewer(path).duql(query).collect(), "c") == (want, INT)


@each_state
@pytest.mark.parametrize("late", ["", "sort args.r | select args.r, args.v | "])
def test_an_aggregate_of_no_rows_has_the_type_of_the_field(tmp_path, late, scanned):
    path = write(tmp_path / "t.pfw.gz", [[5, None]])
    if scanned:
        TraceViewer(path).collect()
    query = f"{late}where args.v != 5 | group {{ s = sum(args.v), lo = min(args.v) }}"
    got = TraceViewer(path).duql(query).collect()
    assert (got["s"].dtype, got["lo"].dtype) == (INT, INT)


@each_state
def test_a_null_count_with_no_select_has_the_columns_of_its_schema(tmp_path, scanned):
    path = write(tmp_path / "t.pfw.gz", [[1], [0.5]], w=[3, 4])
    if scanned:
        TraceViewer(path).collect()
    asked = TraceViewer(path).lazy().with_column("c", col("args.v") + 1).null_count()
    assert asked.collect().columns == asked.columns


@each_state
@pytest.mark.parametrize("extra", [-1, 1, 3])
def test_a_rename_by_list_needs_a_name_for_each_column_of_the_schema(tmp_path, extra, scanned):
    path = write(tmp_path / "t.pfw.gz", [[1], [0.5]])
    if scanned:
        TraceViewer(path).collect()
    lazy = TraceViewer(path).lazy()
    names = [f"c{i}" for i in range(len(lazy.columns) + extra)]
    with pytest.raises(ValueError, match="name count must match columns"):
        lazy.rename(names).sort("c0").collect()


@each_state
def test_nulls_after_the_last_value_keep_the_type_of_the_field(tmp_path, scanned):
    lazy = plan(write(tmp_path / "t.pfw.gz", [[7], [None]]), scanned)
    with pytest.raises(Exception, match="got int64"):
        lazy.tail(1).with_column("n", col("v").str.len_bytes()).collect()


@each_state
@each_budget
def test_numbers_beside_a_list_join_as_floats(tmp_path, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[[5]], [1], [2.5]])
    right = dftu.DataFrame({"v": [1.0, 2.5], "n": [10, 20]}).lazy()
    got = plan(path, scanned, budget).join(right, on="v").sort("n").collect()
    assert cells(got, "v") == ([1.0, 2.5], FLOAT)
    assert got["r"].to_list() == [1, 2]


SIGNS = [[-1], [SIGN]], [-1.0, float(SIGN)], FLOAT
LONG = [[1], [10**30]], [1, str(10**30)], TEXT


@each_state
@pytest.mark.parametrize("blocks, want, dtype", [SIGNS, LONG], ids=["signs", "long"])
def test_a_fold_of_duql_has_one_type_for_its_field(tmp_path, blocks, want, dtype, scanned):
    path = write(tmp_path / "t.pfw.gz", blocks)
    if scanned:
        TraceViewer(path).collect()
    keys = TraceViewer(path).duql("group args.v { d = count_distinct(name) }").collect()
    assert (sorted(keys["args.v"].to_list(), key=str), keys["args.v"].dtype) == (
        sorted(want, key=str),
        dtype,
    )
    items = TraceViewer(path).duql("group { v = collect(args.v) }").collect()["v"].to_list()[0]
    assert sorted(map(str, items)) == sorted(
        json.dumps(v) if dtype == TEXT else str(v) for v in want
    )


@each_state
@each_budget
@pytest.mark.parametrize("how", ["inner", "left", "right", "outer", "asof", "interval"])
@pytest.mark.parametrize(
    "blocks, want, dtype", [SIGNS, LONG, FIELDS["numbers"]], ids=["signs", "long", "numbers"]
)
def test_the_right_side_of_a_join_has_one_type(tmp_path, how, blocks, want, dtype, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", blocks)
    if scanned:
        TraceViewer(path).collect()
    # The source takes the select, so the plan of this side has no step.
    right = TraceViewer(path).lazy().select("args.r", "args.v")
    left = dftu.DataFrame({"p": [0, 1]}).lazy()
    left = left if budget is None else left.memory_budget(budget)
    if how == "asof":
        got = left.rename({"p": "args.r"}).asof(right, on="args.r")
    elif how == "interval":
        ends = right.with_column("hi", col("args.r") + 0)
        got = left.interval(ends, point="p", lo="args.r", hi="hi")
    else:
        got = left.join(right, left_on="p", right_on="args.r", how=how)
    got = got.sort("args.v").collect()["args.v"]
    assert (sorted(got.to_list(), key=str), got.dtype) == (sorted(want, key=str), dtype)


@each_state
def test_the_arrow_stream_of_a_plan_has_one_type(tmp_path, scanned):
    pa = pytest.importorskip("pyarrow")
    table = pa.table(plan(write(tmp_path / "t.pfw.gz", [[1], [0.5]]), scanned))
    assert table.schema.field("v").type == pa.float64()
    assert sorted(table["v"].to_pylist()) == [0.5, 1.0]


@each_state
def test_an_index_stays_on_a_plan_whose_types_the_scan_tells(tmp_path, scanned):
    path = write(tmp_path / "t.pfw.gz", [[3], [0.5]])
    if scanned:
        TraceViewer(path).collect()
    counts = TraceViewer(path).lazy().sort("args.v").null_count().set_index("ts")
    assert counts.sort("dur").collect().index_names() == ["ts"]


STEPS_OF_NUMBERS = {
    "a computed column": (
        lambda z: z.with_column("w", col("v") * 2).filter(col("w") > 1),
        ([float(PAST), 3.0], FLOAT),
    ),
    "a filter in the scan": (lambda z: z.filter(col("r") < 1).sort("v"), ([PAST], INT)),
    "a filter on another column": (
        lambda z: z.with_column("w", col("r") + 1).filter(col("w") < 2).sort("v"),
        ([PAST], INT),
    ),
    "a limit": (lambda z: z.head(1).sort("v"), ([PAST], INT)),
}


@each_state
@each_budget
@pytest.mark.parametrize("step", STEPS_OF_NUMBERS)
def test_integers_beside_floats_are_floats_while_all_rows_are_there(
    tmp_path, step, budget, scanned
):
    path = write(tmp_path / "t.pfw.gz", [[PAST], [0.5], [3]])
    take, want = STEPS_OF_NUMBERS[step]
    assert cells(take(plan(path, scanned, budget)).sort("r").collect(), "v") == want


@each_state
@each_budget
@pytest.mark.parametrize("other", [[], [5], {}, {"k": 5}], ids=str)
def test_integers_beside_floats_and_an_object_are_one_column(tmp_path, other, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[other], [1], [2.5]])
    lazy = plan(path, scanned, budget).with_column("w", col("r") + 1).filter(col("w") > 1)
    got = lazy.sort("r").collect()
    assert cells(got, "v") == ([1.0, 2.5], FLOAT)


@pytest.mark.parametrize("select", [True, False], ids=["select", "all"])
def test_integers_beside_floats_are_not_kept_for_their_type(tmp_path, monkeypatch, select):
    blocks = [list(range(20_000)), [i + 0.5 for i in range(20_000)]]
    path = write(tmp_path / "t.pfw.gz", blocks)
    TraceViewer(path).collect()
    lazy = TraceViewer(path).lazy()
    if select:
        lazy = lazy.select("args.v", "ts")
    monkeypatch.setenv("DFTRACER_UTILS_SPILL_DIR", str(tmp_path / "t.pfw.gz" / "sub"))
    lazy = lazy.memory_budget(1 << 16).with_column("w", col("args.v") * 2)
    got = lazy.filter(col("w") < 2).collect()
    assert cells(got.sort("ts"), "args.v") == ([0.0, 0.5], FLOAT)


@each_state
@pytest.mark.parametrize("files", [1, 2])
@pytest.mark.parametrize(
    "blocks, want, dtype",
    [([[1], [None], [0.5]], [None, 0.5, 1.0], FLOAT), ([[1, 10**30], [0.5]], None, TEXT)],
    ids=["null", "long"],
)
def test_a_null_or_a_long_integer_beside_floats(tmp_path, blocks, want, dtype, files, scanned):
    if files == 1:
        paths = [write(tmp_path / "a.pfw.gz", blocks)]
    else:
        paths = [write(tmp_path / f"{i}.pfw.gz", [block]) for i, block in enumerate(blocks)]
    if scanned:
        for path in paths:
            TraceViewer(path).collect()
    lazy = TraceViewer(paths).lazy().select("args.v").with_column("w", col("args.v").is_null())
    got = lazy.sort("args.v").collect()["args.v"]
    assert got.dtype == dtype
    if want is not None:
        assert sorted(got.to_list(), key=str) == sorted(want, key=str)


@each_state
@pytest.mark.parametrize("step", ["sort", "aggregate", "computed"])
def test_a_float_of_an_event_that_is_no_row_leaves_the_integers(tmp_path, step, scanned):
    path = tmp_path / "t.pfw.gz"
    events = [("X", PAST), (None, 0.5), (None, 0.5)]
    with path.open("wb") as out:
        for row, (ph, value) in enumerate(events):
            event = {"name": "n", "ph": ph, "ts": row, "dur": 1, "args": {"r": row, "v": value}}
            out.write(gzip.compress((json.dumps(event) + "\n").encode()))
    lazy = plan(str(path), scanned)
    got = {
        "sort": lambda: lazy.sort("r"),
        "aggregate": lambda: lazy.group_by("r").agg(v=("v", "max")),
        "computed": lambda: lazy.with_column("w", col("v") + 1).filter(col("w") > 0),
    }[step]()
    assert cells(got.collect(), "v") == ([PAST], INT)


ITEMS = [None, 10**30 + 1, [], {}, 1, 0.5, SIGN, True, "x", [1]]
NUMBERS = dftu.DataFrame({"args.v": [1.0, 0.5], "k": [1, 2]})


def rows_of(frame, *names):
    return str(frame[names[-1]].dtype), sorted(zip(*(map(repr, frame[n].to_list()) for n in names)))


def table_of(lazy):
    table = pytest.importorskip("pyarrow").table(lazy)
    names = ("args.r", "args.v")
    values = sorted(zip(*(map(repr, table[n].to_pylist()) for n in names)))
    return str(table.schema.field("args.v").type), values


ANSWERS = {
    "collect": lambda view, z: rows_of(z.collect(), "args.r", "args.v"),
    "sort": lambda view, z: rows_of(z.sort("args.v").collect(), "args.r", "args.v"),
    "join": lambda view, z: rows_of(z.join(NUMBERS.lazy(), on="args.v").collect(), "k", "args.v"),
    "group": lambda view, z: rows_of(
        z.group_by("args.v").agg(n=("args.r", "sum")).collect(), "n", "args.v"
    ),
    "duql": lambda view, z: rows_of(
        view.duql("group args.v { n = sum(args.r) }").collect(), "n", "args.v"
    ),
    "term": lambda view, z: rows_of(
        view.duql("select args.r, c = len(args.v)").collect(), "args.r", "c"
    ),
    "table": lambda view, z: table_of(z),
}


@pytest.mark.parametrize(
    "blocks", [*combinations(ITEMS, 2), ([], 1, 0.5), (10**30 + 1, 1, 0.5)], ids=str
)
def test_blocks_of_two_files_are_read_as_those_of_one(tmp_path, blocks):
    """The answer, or the error, is the same for each cut into files."""
    members = []
    for row, value in enumerate(blocks):
        event = {"name": "n", "ph": "X", "ts": row, "dur": 1, "args": {"r": row, "v": value}}
        members.append(gzip.compress((json.dumps(event) + "\n").encode()))
    cuts = {"one": [members], "two": [members[:-1], members[-1:]]}
    cuts["turned"] = cuts["two"][::-1]
    for name, answer in ANSWERS.items():
        got = {}
        for cut, files in cuts.items():
            for scanned in (False, True):
                paths = []
                for i, file in enumerate(files):
                    path = tmp_path / f"{name}_{cut}_{scanned}_{i}.pfw.gz"
                    path.write_bytes(b"".join(file))
                    paths.append(str(path))
                if scanned:
                    TraceViewer(paths).collect()
                view = TraceViewer(paths)
                try:
                    out = answer(view, view.lazy().select("args.r", "args.v"))
                except (ValueError, OSError) as error:
                    out = str(error).replace(str(tmp_path), "")
                got[cut, scanned] = out
        assert all(out == got["one", False] for out in got.values()), (name, got)


def write_events(paths, files):
    """One gzip member for each block of (root fields, args), a file a list of blocks."""
    ts = 0
    for path, blocks in zip(paths, files, strict=True):
        with path.open("wb") as out:
            for block in blocks:
                lines = []
                for root, args in block:
                    event = {"name": "n", "ph": "X", "ts": ts, "dur": 1, **root, "args": args}
                    lines.append(json.dumps(event) + "\n")
                    ts += 1
                out.write(gzip.compress("".join(lines).encode()))
    return [str(p) for p in paths]


@each_state
@each_budget
@pytest.mark.parametrize("files", [1, 2])
@pytest.mark.parametrize("arg_first", [False, True], ids=["root first", "arg first"])
@pytest.mark.parametrize(
    "root, arg, dtype",
    [
        ("aaa", 7, INT),
        (0.5, PAST, INT),
        (0.5, True, INT),
        (7, "x", TEXT),
        (7, 0.5, FLOAT),
        ([1], 7, INT),
        ({"a": 1}, 7, INT),
        ("aaa", BIG, UINT),
    ],
)
def test_a_root_field_gives_no_type_to_an_arg_of_its_name(
    tmp_path, root, arg, dtype, arg_first, files, budget, scanned
):
    rows = [({"v": root}, {}), ({}, {"v": arg})]
    want = [None, arg]
    if arg_first:
        rows, want = rows[::-1], want[::-1]
    blocks = [[row] for row in rows]
    paths = write_events(
        [tmp_path / f"{i}.pfw.gz" for i in range(files)],
        [blocks] if files == 1 else [[b] for b in blocks],
    )
    if scanned:
        TraceViewer(paths).collect()
        assert TraceViewer(paths).schema["args.v"] in (dtype, DType.UNKNOWN)
    lazy = TraceViewer(paths).lazy().select("ts", "args.v").sort("ts")
    lazy = lazy if budget is None else lazy.memory_budget(budget)
    assert cells(lazy.collect(), "args.v") == (want, dtype)
    if dtype in (INT, UINT) and arg != BIG:
        more = lazy.with_column("w", col("args.v") + 1).collect()
        assert more["w"].to_list() == [None if v is None else v + 1 for v in want]


@each_state
@pytest.mark.parametrize("name", ["v", "ts"])
def test_an_arg_with_the_name_of_a_base_column_has_the_same_type(tmp_path, name, scanned):
    path = str(tmp_path / "t.pfw.gz")
    write_events([tmp_path / "t.pfw.gz"], [[[({}, {name: [5]})], [({}, {name: 1})]]])
    if scanned:
        TraceViewer(path).collect()
    view = TraceViewer(path)
    assert view.schema[f"args.{name}"] == DType.UNKNOWN
    assert view.lazy().select(f"args.{name}").schema[f"args.{name}"] == DType.UNKNOWN
    got = view.lazy().select(f"args.{name}").collect()[f"args.{name}"].to_list()
    assert sorted(got, key=str) == [1, None]


def arrow_values(table):
    """args.v of each row by args.r, from its column or, when it came late, from _extra."""
    names = ["args.r", "args.v", "_extra"]
    columns = [
        table[n].to_pylist() if n in table.column_names else [None] * len(table) for n in names
    ]
    rows = []
    for at, value, extra in zip(*columns, strict=True):
        late = json.loads(extra or "{}")
        assert value is None or "args.v" not in late
        rows.append((at, late.get("args.v", value)))
    return [value for _, value in sorted(rows)]


@each_state
@pytest.mark.parametrize("late", ["hello", 'a "text" longer than a view', 5, 0.5, PAST])
def test_a_late_column_of_the_arrow_stream_keeps_its_values(tmp_path, late, scanned):
    pa = pytest.importorskip("pyarrow")
    path = write(tmp_path / "t.pfw.gz", [[MISSING], [late]])
    if scanned:
        TraceViewer(path).collect()
    assert arrow_values(pa.table(TraceViewer(path).lazy())) == [None, late]


@each_state
@pytest.mark.parametrize("step", ["all", "head", "slice"])
def test_a_limit_keeps_the_rounding_out_of_an_open_arrow_stream(tmp_path, step, scanned):
    pa = pytest.importorskip("pyarrow")
    path = write(tmp_path / "t.pfw.gz", [[PAST], [0.5]])
    if scanned:
        TraceViewer(path).collect()
    lazy = TraceViewer(path).lazy()
    table = pa.table({"all": lazy, "head": lazy.head(2), "slice": lazy.slice(0, 2)}[step])
    assert arrow_values(table) == [PAST, 0.5]


@each_state
@pytest.mark.parametrize("null_first", [False, True])
def test_null_lists_of_arrow_beside_lists_of_a_trace_give_way_to_a_number(
    tmp_path, null_first, scanned
):
    pa = pytest.importorskip("pyarrow")
    path = write(tmp_path / "t.pfw.gz", [[[5]]])
    if scanned:
        TraceViewer(path).collect()
    nulls = pa.table({"args.v": pa.array([None], pa.list_(pa.int64()))})
    parts = [TraceViewer(path).lazy().select("args.v"), dftu.DataFrame.from_arrow(nulls).lazy()]
    lists = dftu.concat(parts[::-1] if null_first else parts).collect()
    got = lists.concat(dftu.DataFrame({"args.v": [9]}), how="diagonal")
    assert cells(got, "args.v") == ([None, None, 9], INT)


def join_sides(tmp_path, blocks, scanned, budget):
    path = write(tmp_path / "t.pfw.gz", blocks)
    if scanned:
        TraceViewer(path).collect()
    left = dftu.DataFrame({"p": list(range(200)), "x": list(range(200))}).lazy()
    return left if budget is None else left.memory_budget(budget), TraceViewer(path).lazy()


@each_state
@each_budget
@pytest.mark.parametrize("how", ["right", "outer"])
def test_a_shared_key_of_a_join_has_one_type(tmp_path, how, budget, scanned):
    pa = pytest.importorskip("pyarrow")
    path = write(tmp_path / "t.pfw.gz", [[1] * 100, [2.5] * 100])
    if scanned:
        TraceViewer(path).collect()
    left = dftu.DataFrame({"args.v": [1, 2, 3], "x": [10, 20, 30]}).lazy()
    left = left if budget is None else left.memory_budget(budget)
    right = TraceViewer(path).lazy().select("args.r", "args.v")
    joined = left.join(right, on="args.v", how=how)
    want = [1.0] * 100 + ([2.0] if how == "outer" else []) + [2.5] * 100
    want += [3.0] if how == "outer" else []
    assert cells(joined.sort("args.v").collect(), "args.v") == (want, FLOAT)
    assert sorted(pa.table(joined)["args.v"].to_pylist()) == want


@each_state
@each_budget
def test_a_step_after_a_join_finds_one_type_in_an_undeclared_column(tmp_path, budget, scanned):
    left, right = join_sides(tmp_path, [[None] + [1] * 99, ["x"] * 100], scanned, budget)
    joined = left.join(right.head(200), left_on="p", right_on="ts", how="inner")
    got = joined.fill_null(0.25).sort("p").collect()
    assert cells(got, "args.v") == ([None] + [1] * 99 + ["x"] * 100, TEXT)


@each_state
@each_budget
def test_the_rows_of_a_nest_join_have_one_type(tmp_path, budget, scanned):
    pa = pytest.importorskip("pyarrow")
    left, right = join_sides(tmp_path, [[1] * 100, [0.5] * 100], scanned, budget)
    right = right.select("args.r", "args.v")
    table = pa.table(left.join(right, left_on="p", right_on="args.r", how="nest"))
    rows = sorted(zip(table["p"].to_pylist(), table["_right"].to_pylist(), strict=True))
    assert [r[0]["args.v"] for _, r in rows] == [1.0] * 100 + [0.5] * 100


@each_state
@pytest.mark.parametrize("null_first", [False, True])
def test_a_column_of_nulls_beside_lists_with_an_open_member_is_a_list(
    tmp_path, null_first, scanned
):
    left, right = join_sides(tmp_path, [[[5]], [1]], scanned, None)
    nested = left.join(
        right.select("args.r", "args.v"), left_on="p", right_on="args.r", how="nest"
    ).head(2)
    nulls = dftu.DataFrame({"p": [0], "x": [0], "_right": [None]}).lazy()
    both = nulls.concat(nested) if null_first else nested.concat(nulls)
    assert both.schema["_right"] == DType.LIST
    assert both.collect().num_rows == 3
    assert both.unnest("_right").select("p").collect()["p"].to_list() == [0, 1]
    lists = nested.concat(nested.select("p", "x", "_right"))
    assert lists.collect().num_rows == 4


@each_state
def test_a_concat_of_lists_with_an_open_member_keeps_each_field_in_its_place(tmp_path, scanned):
    left, right = join_sides(tmp_path, [[[5]], [1]], scanned, None)

    def nest(fields):
        return left.join(fields, left_on="p", right_on="args.r", how="nest").head(1)

    known = nest(dftu.DataFrame({"args.r": [0], "args.v": [99]}).lazy())
    same = known.concat(nest(right.select("args.r", "args.v").head(2)))
    assert same.unnest("_right").select("args.r").collect()["args.r"].to_list() == [0, 0]
    turned = nest(right.select("args.v", "args.r").head(2))
    with pytest.raises(ValueError, match="column '_right' type differs"):
        known.concat(turned).collect()


@each_state
def test_a_concat_of_lists_with_an_open_member_declares_only_types_it_gives(tmp_path, scanned):
    pa = pytest.importorskip("pyarrow")
    left, right = join_sides(tmp_path, [[1], [[5]]], scanned, None)

    def clocks(dtype):
        table = pa.table({"args.r": [0], "t": pa.array([1], type=dtype)})
        return dftu.DataFrame.from_arrow(table).lazy()

    def nest(fields):
        return left.join(fields, left_on="p", right_on="args.r", how="nest").head(1)

    traced = nest(
        clocks(pa.time32("s")).join(right.select("args.r", "args.v").head(2), on="args.r")
    )
    known = nest(clocks(pa.time64("us")).with_column("args.v", dftu.lit(99)))
    for first, second in [(traced, known), (known, traced)]:
        for count in [1, 2]:
            rows = first.concat(second).head(count).unnest("_right")
            assert rows.schema["t"] == DType.UNKNOWN
            assert rows.collect().num_rows == count
            assert rows.sort("t").filter(col("t").is_not_null()).collect().num_rows == count
        late = first.concat(second).head(1).unnest("_right").select("t")
        both = clocks(pa.time32("s")).select("t").concat(late)
        assert both.schema["t"] == DType.UNKNOWN
        assert both.collect().num_rows == 2


@pytest.mark.parametrize("open_first", [True, False])
def test_a_concat_with_an_undeclared_column_declares_no_type(tmp_path, open_first):
    _, right = join_sides(tmp_path, [[1.5], ["x"]], False, None)
    parts = [right.select("args.v").head(1), dftu.DataFrame({"args.v": [1]}).lazy()]
    both = parts[0].concat(parts[1]) if open_first else parts[1].concat(parts[0])
    assert both.schema["args.v"] == DType.UNKNOWN
    assert cells(both.sort("args.v").collect(), "args.v") == ([1.0, 1.5], FLOAT)


@pytest.mark.parametrize("parts", ["open, none", "none, open", "open, known"])
@pytest.mark.parametrize("shape", ["list", "empty_struct"])
def test_a_concat_of_an_undeclared_and_a_nested_column_declares_no_type(tmp_path, parts, shape):
    pa = pytest.importorskip("pyarrow")
    _, right = join_sides(tmp_path, [[1.5], ["x"]], False, None)
    nested = pa.array([[{"a": 3}]]) if shape == "list" else pa.array([{}], type=pa.struct([]))
    known = dftu.DataFrame.from_arrow(pa.table({"args.v": nested})).lazy()
    sides = {"open": right.select("args.v").head(1), "none": known.head(0), "known": known}
    first, second = (sides[name] for name in parts.split(", "))
    both = first.concat(second)
    assert both.schema["args.v"] == DType.UNKNOWN
    assert cells(both.head(1).collect(), "args.v") == ([1.5], FLOAT)


def test_a_plan_after_an_unnest_of_an_undeclared_column_reads_by_name(tmp_path):
    pa = pytest.importorskip("pyarrow")
    _, right = join_sides(tmp_path, [[1.5], ["x"]], False, None)
    values = [[{"a": 3, "b": 4}], [{"a": 5, "b": 7}]]
    known = dftu.DataFrame.from_arrow(pa.table({"args.v": values, "args.r": [7, 0]})).lazy()
    flat = known.concat(right.select("args.v", "args.r").head(0)).unnest("args.v")
    want = {"a": [3], "b": [4], "args.r": [7]}
    assert flat.filter(col("args.r") == 7).collect().to_dict() == want
    assert flat.select("b").collect().to_dict() == {"b": [4, 7]}
    assert flat.sort("args.r").collect().to_dict() == {"a": [5, 3], "b": [7, 4], "args.r": [0, 7]}
    first = dftu.DataFrame({"b": [10], "a": [20], "args.r": [30]}).lazy()
    both = {"b": [10, 4, 7], "a": [20, 3, 5], "args.r": [30, 7, 0]}
    assert first.concat(flat).collect(batch_size=1).to_dict() == both


@each_state
def test_each_value_of_a_json_column_of_the_arrow_stream_is_json(tmp_path, scanned):
    pa = pytest.importorskip("pyarrow")
    path = write(tmp_path / "t.pfw.gz", [[2, "x"], ["abc"]])
    if scanned:
        TraceViewer(path).collect()
    table = pa.table(TraceViewer(path).lazy().head(3))
    assert "json" in str(table.schema.field("args.v"))
    late = [json.loads(extra or "{}") for extra in table["_extra"].to_pylist()]
    values = [None if v is None else json.loads(v) for v in table["args.v"].to_pylist()]
    got = [more.get("args.v", value) for value, more in zip(values, late, strict=True)]
    assert got == [2, "x", "abc"]


@each_budget
@pytest.mark.parametrize("how", ["right", "outer"])
def test_a_shared_key_of_two_frames_has_one_type(how, budget):
    left = dftu.DataFrame({"k": [2**53 + 1] + [1, 2, 3] * 50}).lazy()
    left = left if budget is None else left.memory_budget(budget)
    joined = left.join(dftu.DataFrame({"k": [2.0, 2.5] * 50}).lazy(), on="k", how=how)
    want = joined.memory_budget(0).sort("k").collect()
    assert cells(joined.sort("k").collect(), "k") == cells(want, "k")
    assert cells(want, "k")[1] == FLOAT
    assert len(joined.filter(col("k") - 2**53 > 0).collect()) == 0


def test_keys_of_two_names_keep_their_types_and_stream(tmp_path, monkeypatch):
    monkeypatch.setenv("DFTRACER_UTILS_SPILL_DIR", str(tmp_path / "none" / "sub"))
    path = write(tmp_path / "t.pfw.gz", [[1], [2.5]])
    (tmp_path / "none").write_text("")
    rows = list(range(20000))
    left = dftu.DataFrame({"p": rows, "x": rows}).lazy().memory_budget(65536)
    right = TraceViewer(path).lazy().select("args.v")
    joined = left.join(right, left_on="p", right_on="args.v", how="outer")
    for key in ("x", "p"):
        assert len(joined.with_column("w", col(key) + 1).head(1).collect()) == 1


@each_budget
def test_a_mixed_key_of_an_inner_plan_has_one_type(budget):
    pa = pytest.importorskip("pyarrow")

    def frame(values):
        plan = dftu.DataFrame({"k": values}).lazy()
        return plan if budget is None else plan.memory_budget(budget)

    joined = frame([2**53 + 1]).join(frame([2.5]), on="k", how="outer")
    assert sorted(pa.table(joined)["k"].to_pylist()) == [2.5, 2.0**53]
    for both in (frame([7]).concat(joined), joined.concat(frame([7]))):
        assert cells(both.sort("k").collect(), "k") == ([2.5, 7.0, 2.0**53], FLOAT)
        assert len(both.filter(col("k") - 2**53 > 0).collect()) == 0


@each_state
@each_budget
def test_a_mixed_key_of_two_traces_has_one_type(tmp_path, budget, scanned):
    pa = pytest.importorskip("pyarrow")
    paths = [write(tmp_path / f"{i}.pfw.gz", [[v]]) for i, v in enumerate([2**53 + 1, 2.5])]
    if scanned:
        for path in paths:
            TraceViewer(path).collect()
    left, right = (TraceViewer(path).lazy() for path in paths)
    left = left if budget is None else left.memory_budget(budget)
    joined = left.join(right, on="args.v", how="outer").select("args.v", "args.r_right")
    assert sorted(pa.table(joined)["args.v"].to_pylist()) == [2.5, 2.0**53]
    assert cells(joined.sort("args.v").collect(), "args.v") == ([2.5, 2.0**53], FLOAT)
    assert len(joined.filter(col("args.v") - 2**53 > 0).collect()) == 0


def duql(path, scanned, budget, query):
    if scanned:
        TraceViewer(path).collect()
        assert TraceViewer(path).schema
    view = TraceViewer(path)
    return (view if budget is None else view.memory_budget(budget)).duql(query).collect()


# The values of `w` and `v`, and what `w | union v` gives in ascending order.
UNIONS = {
    "a negative number under an unsigned one": ([SIGN + 1, 5], [-3, -4], None),
    "small unsigned": ([1, 2], [-3, 4], INT),
    "past int64": ([SIGN + 5, 1], [0, 7], UINT),
    "a double": ([1, 2], [2.5, 3], FLOAT),
    "text": (["a", "b"], ["c", "d"], TEXT),
}


@each_state
@each_budget
@pytest.mark.parametrize("flip", [False, True])
@pytest.mark.parametrize("case", UNIONS)
def test_a_union_keeps_each_number(tmp_path, case, flip, budget, scanned):
    w, v, dtype = UNIONS[case]
    path = write(tmp_path / "t.pfw.gz", [v], w=w)
    first, second = ("v", "w") if flip else ("w", "v")
    query = f"select u = args.{first} | union (from data | select u = args.{second}) | sort u"
    # No integer type holds both, so they are doubles.
    want = sorted([*w, *v]) if dtype else sorted(map(float, [*w, *v]))
    assert cells(duql(path, scanned, budget, query), "u") == (want, dtype or FLOAT)


@each_state
@each_budget
def test_a_union_gives_a_missing_column_its_type(tmp_path, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[-3, 4]], w=[[5], [6, 7]])
    for query in (
        "select v = args.v | union (from data | select w = args.w)",
        "select w = args.w | union (from data | select v = args.v)",
    ):
        got = duql(path, scanned, budget, query)
        assert cells(got.filter(col("v").is_not_null()), "v") == ([-3, 4], INT)
        assert got["v"].null_count == 2
        lists = [value for value in got["w"].to_list() if value is not None]
        assert sorted(lists) == [[5], [6, 7]]


@each_state
@each_budget
def test_a_union_in_a_lookup_keeps_each_number(tmp_path, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [[-3, -3]], w=[1, SIGN + 1])
    query = (
        "lookup (from data | select k = args.w, n = 1 | union (from data | select k = args.v, n = 2)"
        " | distinct) on args.v == k | select n"
    )
    assert cells(duql(path, scanned, budget, query), "n") == ([2, 2], INT)


@each_state
@each_budget
def test_an_unpivot_of_integers_wraps_none(tmp_path, budget, scanned):
    path = tmp_path / "t.pfw.gz"
    write_events([path], [[[({"pid": SIGN + 1}, {"w": 0}), ({"pid": 5}, {"w": 1})]]])
    got = duql(str(path), scanned, budget, "unpivot pid, args.w as k, u | sort u | select u")
    assert [int(value) for value in got["u"].to_list()] == [0, 1, 5, SIGN + 1]


@each_state
@each_budget
@pytest.mark.parametrize(
    "values, want, dtype",
    [([1, 2], 3, INT), ([SIGN, 5], SIGN + 5, UINT), ([1, 0.5], 1.5, FLOAT)],
)
@pytest.mark.parametrize(
    "step, name",
    [
        ("group name { g = max(w) }", "g"),
        ('select name, w | pivot name in ["n"] { g = max(w) }', "g.n"),
    ],
)
def test_a_window_sum_keeps_its_type(tmp_path, step, name, values, want, dtype, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [values])
    query = f"window name sort args.r {{ w = sum(args.v) }} | {step}"
    assert cells(duql(path, scanned, budget, query), name) == ([want], dtype)


@each_state
@pytest.mark.parametrize(
    "query, want",
    [
        ("unpivot name as k, v | where ts >= 1us | select ts", [1]),
        ("select ts | union (from data | select ts) | where ts >= 1us | select ts", [1, 1]),
        ("select ts | union (from data | select name) | where ts >= 1us | select ts", [1]),
        ("select t = ts | union (from data | select name) | where t >= 1us | select t", [1]),
        ("select name, ts | drop ts | union (from data | select ts) | where ts >= 1us"
         " | select ts", [1]),
        ("select name, ts | unpivot ts as k, v | union (from data | select ts)"
         " | where ts >= 1us | select ts", [1]),
        ("where args.r > 0 | call_tree | where dur >= 1us | select ts", [1]),
        ("select r = args.r | lookup (from data | select k = args.r, t = ts) on r == k"
         " | where t >= 1us | select t", [1]),
        ('group name { t = max(ts) } | pivot name in ["n" as x] { g = max(t) }'
         " | where x >= 1us | select x", [1]),
        ('group name { t = max(ts) } | pivot name in ["n"] { g = max(t) }'
         " | where g.n >= 1us | select x = g.n", [1]),
    ],
)  # fmt: skip
def test_a_time_stays_one_after_a_reshape(tmp_path, query, want, scanned):
    got = duql(write(tmp_path / "t.pfw.gz", [[0, 0]]), scanned, None, query)
    assert got[got.columns[0]].to_list() == want


@pytest.mark.parametrize(
    "query",
    [
        "unpivot ts as k, v | where v >= 1us",
        "select ts | union (from data | select ts = args.r) | where ts >= 1us",
        'group name { t = max(ts) } | pivot name in ["n"] { g = count() } | where g.n >= 1us',
        'pivot name in ["n"] { args = max(ts) } | where args.r >= 1us',
        'pivot name in ["n"] { g = max(ts) } | lookup (from data | select k = args.r,'
        " ts = args.r) on g.n == k | where ts >= 1us",
        "select n = name | union (from data | select name) | lookup (from data |"
        " select k = name, ts = args.r | distinct) on name == k | where ts >= 1us",
    ],
)
def test_a_reshape_makes_no_time_of_a_number(tmp_path, query):
    with pytest.raises(ValueError, match="duration"):
        duql(write(tmp_path / "t.pfw.gz", [[0, 0]]), False, None, query)


@each_state
@each_budget
@pytest.mark.parametrize("nested", [False, True])
def test_a_lookup_matches_a_json_key_with_the_text_in_it(tmp_path, nested, budget, scanned):
    path = write(tmp_path / "t.pfw.gz", [["x", "y"], [5]], w=["x", "y", "5"])
    text = "(from data | select w = args.w, n = args.r)"
    json_key = "(from data | select v = args.v, n = args.r)"
    for query in (
        f"select r = args.r, v = args.v | lookup {text} on v == w",
        f"select r = args.r, w = args.w | lookup {json_key} on w == v",
    ):
        got = duql(path, scanned, budget, f"{query} into m" if nested else query).sort("r")
        found = [[m["n"] for m in cell] for cell in got["m"].to_list()] if nested else got["n"]
        assert list(found) == ([[0], [1], [2]] if nested else [0, 1, 2])


@each_state
@each_budget
@pytest.mark.parametrize("how", ["inner", "left", "right", "outer", "semi"])
def test_a_json_key_matches_the_text_in_it(tmp_path, how, budget, scanned):
    lazy = plan(write(tmp_path / "t.pfw.gz", [["x", 'a "b"'], [5]]), scanned, budget)
    texts = dftu.DataFrame({"v": ["x", 'a "b"', "5"], "n": [0, 1, 2]})
    for got in (
        lazy.join(texts.lazy(), on="v", how=how).collect(),
        lazy.collect().join(texts, on="v", how=how),
    ):
        assert sorted(got["r"].to_list()) == [0, 1, 2]
        if how != "semi":
            assert got["n"].to_list() == got["r"].to_list()
    flipped = texts.lazy().join(lazy, on="v", how=how).collect()
    assert sorted(flipped["n"].to_list()) == [0, 1, 2]


@each_state
def test_a_join_narrows_a_scan_to_no_json_text(tmp_path, scanned):
    blocks = [[f"k{b}" if b % 2 else b] for b in range(200)]
    lazy = plan(write(tmp_path / "t.pfw.gz", blocks), scanned)
    texts = plan(write(tmp_path / "u.pfw.gz", [[f"k{b}"] for b in range(200)]), scanned)
    keys = lazy.collect().filter(col("r") >= 100).rename({"r": "n"})
    got = texts.join(keys.lazy(), on="v", how="inner").collect()
    assert sorted(got["r"].to_list()) == list(range(101, 200, 2))


@each_state
def test_a_plan_of_no_type_gives_one_type_to_each_output(tmp_path, scanned):
    path = write(tmp_path / "t.pfw.gz", [[-1], [0]], u=[5, SIGN + 1])
    if scanned:
        TraceViewer(path).collect()
    for query, want in (
        ("unpivot args.u, args.v as k, x | select x", [-1, 0, 5, SIGN + 1]),
        ("select x = args.u | union (from data | select x = args.v)", [-1, 0, 5, SIGN + 1]),
        (
            "unpivot args.u, args.v as k, x | select x"
            " | union (from data | unpivot args.v, args.u as k, x | select x)",
            [-1, -1, 0, 0, 5, 5, SIGN + 1, SIGN + 1],
        ),
    ):
        got, arrow, sunk = outputs(lambda q=query: TraceViewer(path).duql(q).lazy(), tmp_path)
        assert got == sunk
        # Without a scan first, an unpivot of fields with no type gives text.
        want = sorted(map(str, want)) if got[1] == TEXT else [float(v) for v in want]
        assert got[0] == arrow == want


@each_state
@pytest.mark.parametrize("eager", [False, True])
def test_a_trace_sink_keeps_each_json_value(tmp_path, eager, scanned):
    values = [5, "x", "5", True, 1.5, 'a "b"\n', [1, "z\n"], None]
    path = tmp_path / "t.pfw.gz"
    lines = [
        {"name": "n", "cat": "c", "pid": 1, "tid": 1, "ph": "X", "ts": r, "dur": 1}
        | {"args": {"v": value}}
        for r, value in enumerate(values)
    ]
    path.write_bytes(b"".join(gzip.compress(json.dumps(x).encode() + b"\n") for x in lines))
    if scanned:
        TraceViewer(str(path)).collect()

    def plan():
        return TraceViewer(str(path)).lazy().select(*ENVELOPE, "args.v")

    out = str(tmp_path / "out.pfw.gz")
    if eager:
        plan().collect().write_trace(out)
    else:
        plan().sink_trace(out)
    written = [json.loads(line) for line in gzip.open(out, "rt")]
    got = {event["ts"]: event.get("args", {}).get("v") for event in written}
    assert [got[r] for r in range(5)] == [5, "x", "5", 1, 1.5]
    assert got[5] == 'a "b"\n'
    assert cells(TraceViewer(out).lazy().collect().sort("ts"), "args.v") == cells(
        plan().collect().sort("ts"), "args.v"
    )


ENVELOPE = ("name", "cat", "pid", "tid", "ts", "ph", "dur")


@each_state
@each_budget
@pytest.mark.parametrize("side", ["args.r", "ts"])
@pytest.mark.parametrize("first", ["window sort args.r { n = count() over 1 }", "sort args.r"])
def test_an_index_built_by_a_query_moves_no_column(tmp_path, first, side, budget, scanned):
    """The plan reads the columns before the side of its ``in`` builds the
    index, which lists more of them and in another order."""
    path = write(tmp_path / "a.pfw.gz", [[0.5, 0.25]], a=["a", "b"])
    query = (
        f"{first} | where args.v - args.v < 1 | where args.r <= args.r"
        f" | where {side} in (from data | select k = ts) | select args.v, args.r, args.a"
    )
    frame = duql(path, scanned, budget, query).sort("args.r")
    assert cells(frame, "args.r") == ([0, 1], INT)
    assert cells(frame, "args.v") == ([0.5, 0.25], FLOAT)
    assert cells(frame, "args.a") == (["a", "b"], TEXT)
