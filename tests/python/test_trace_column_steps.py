# SPDX-License-Identifier: MIT
"""Each step that keeps rows, keys or values between the blocks of a trace gives
what it gives over one frame of the whole column, in every state of the plan."""

import itertools
import re

import pytest

from dftracer.utils import DType, col

from .test_trace_column_types import (
    BIG,
    FLOAT,
    INT,
    PAST,
    SIGN,
    TEXT,
    UINT,
    plan,
    write,
)

LIST = DType.LIST

# The blocks of the field, then its cells and type as one column.
FIELDS = {
    "int, double": ([[1], [0.5]], [1.0, 0.5], FLOAT),
    "null, text": ([[None], ["x"]], [None, "x"], TEXT),
    "past int64, negative": ([[SIGN], [-1]], [2.0**63, -1.0], FLOAT),
    "negative, past int64": ([[-1], [SIGN]], [-1.0, 2.0**63], FLOAT),
    "past 2^53, double": ([[PAST], [0.5]], [float(PAST), 0.5], FLOAT),
    "list, double": ([[[5]], [2.5]], [None, 2.5], FLOAT),
    "nulls": ([[None]], [None], INT),
    "lists of two signs": ([[[-1]], [[SIGN]]], [[-1.0], [2.0**63]], LIST),
    "text, numbers": ([["x"], [0.5, PAST]], ["x", 0.5, PAST], TEXT),
    "unsigned, list": ([[7], [BIG], [[5]]], [7, BIG, None], UINT),
    "nulls, int": ([[None], [None], [1]], [None, None, 1], INT),
    "lists, int": ([[[5]], [[6]], [1]], [None, None, 1], INT),
    "two past 2^53, double": ([[PAST], [PAST - 1], [0.5]], [2.0**53, 2.0**53, 0.5], FLOAT),
    "a double, null": ([[0.5, None], [None], [PAST]], [0.5, None, None, 2.0**53], FLOAT),
    "1, 1.0, text": ([[1], [1.0], ["x"]], [1, 1.0, "x"], TEXT),
    "two signs, text": ([[-1], [SIGN + 1], ["x"]], [-1, SIGN + 1, "x"], TEXT),
    "lists, null": ([[[1, 2]], [None], [[]]], [[1, 2], None, []], LIST),
    "objects, null": ([[[{"a": 1}]], [None]], [['{"a":1}'], None], LIST),
    "null, empty list": ([[None], [[]]], [None, []], LIST),
}


def ordered(step):
    step.is_ordered = True
    return step


def over(make, keys="k"):
    return lambda z, _: z.with_column("c", make(col("v")).over([keys]))


def running(make):
    return ordered(lambda z, _: z.with_column("c", make(col("v"))))


# ``whole`` is the field as one frame, for the steps that take a second plan.
STEPS = {
    "sort": ordered(lambda z, _: z.sort("r")),
    "sort by it": ordered(lambda z, _: z.sort("v")),
    "sort by it, down": ordered(lambda z, _: z.sort("v", descending=True)),
    "sort by it and r": ordered(lambda z, _: z.sort(["v", "r"], descending=[True, False])),
    "first rows, by it": ordered(lambda z, _: z.sort("r").head(2).sort("v")),
    "topk": ordered(lambda z, _: z.topk("r", 2)),
    "topk 1": ordered(lambda z, _: z.topk("r", 1)),
    "topk of it": ordered(lambda z, _: z.topk("v", 2)),
    "topk 1 of it": ordered(lambda z, _: z.topk("v", 1, largest=False)),
    "sample": ordered(lambda z, _: z.sample(2)),
    "sample 1": ordered(lambda z, _: z.sample(1)),
    "tail": ordered(lambda z, _: z.tail(2)),
    "tail 1": ordered(lambda z, _: z.tail(1)),
    "take": ordered(lambda z, _: z.gather([0])),
    "reverse": ordered(lambda z, _: z.reverse()),
    "no rows": lambda z, _: z.filter(col("r") > 99).sort("r"),
    "head_by": lambda z, _: z.sort("r").head_by(["v"], 1),
    "unique": lambda z, _: z.unique(["v"]),
    "is_duplicated": ordered(lambda z, _: z.is_duplicated()),
    "group by it": lambda z, _: z.group_by("v", dropna=False).agg(n=("r", "sum")),
    "group": lambda z, _: z.group_by("k").agg(a=("v", "min"), b=("v", "max"), c=("v", "sum")),
    "group, its values": lambda z, _: z.group_by("k").agg(
        a=("v", "first"), b=("v", "last"), c=("v", "distinct"), d=("v", "set_union")
    ),
    "argmax": lambda z, _: z.group_by("v").agg(col("r").argmax(col("r")).alias("a")),
    "arg_max": lambda z, _: z.sort("r").group_by("k").agg(col("v").arg_max().alias("a")),
    "time window": lambda z, _: z.sort("r").group_by_dynamic("r", 2, aggs=["max:v", "count"]),
    "over it": lambda z, _: z.with_column("c", col("r").sum().over(["v"])),
    "cumsum in it": lambda z, _: z.with_column("c", col("r").cum_sum().over(["v"])),
    "shift in it": lambda z, _: z.with_column("c", col("r").shift(1).over(["v"])),
    "cumsum over": over(lambda v: v.cum_sum()),
    "max over": over(lambda v: v.max()),
    "shift over": over(lambda v: v.shift(1)),
    "forward_fill over": over(lambda v: v.forward_fill()),
    "backward_fill over": over(lambda v: v.backward_fill()),
    "ntile in it": lambda z, _: z.window(["v"], ["r"], [("ntile", 2, "w")]),
    "ntile by it": lambda z, _: z.window(["k"], ["v"], [("ntile", 2, "w")]),
    "lag": lambda z, _: z.window(["k"], ["r"], [("lag", "v", 1, "w")]),
    "rolling_sum": running(lambda v: v.rolling_sum(2)),
    "rolling_max": running(lambda v: v.rolling_max(2)),
    "cum_sum": running(lambda v: v.cum_sum()),
    "cum_max": running(lambda v: v.cum_max()),
    "cum_min": running(lambda v: v.cum_min()),
    "shift": running(lambda v: v.shift(1)),
    "shift back": running(lambda v: v.shift(-1)),
    "forward_fill": running(lambda v: v.forward_fill()),
    "backward_fill": running(lambda v: v.backward_fill()),
    "join": lambda z, w: z.join(w.lazy().rename({"r": "n", "k": "m"}), on="v"),
    "left join": lambda z, w: z.join(w.lazy().rename({"r": "n", "k": "m"}), on="v", how="left"),
    "join to it": lambda z, w: w.lazy().join(z, on="r", how="outer"),
    "join of two, by it": lambda z, w: (
        w.lazy().rename({"r": "n", "k": "m"}).join(z, on="v", how="left")
    ),
    "asof in it": lambda z, w: z.asof(w.lazy().rename({"k": "m"}), "r", by=["v"]),
    "asof on it": lambda z, w: z.asof(w.lazy().rename({"r": "n", "k": "m"}), "v"),
    "interval": lambda z, w: z.interval(
        w.with_column("hi", w["v"]).rename({"r": "n", "k": "m", "v": "lo"}).lazy(),
        "v",
        "lo",
        "hi",
    ),
    "pivot by it": lambda z, _: z.pivot("v", "k", "r"),
    "pivot of it": lambda z, _: z.pivot("r", "k", "v", "last"),
    "unpivot": lambda z, _: z.unpivot(["r"], ["v", "k"]),
    "describe": ordered(lambda z, _: z.describe()),
    "null_count": ordered(lambda z, _: z.null_count()),
    "compare": lambda z, w: z.select("r", "v").compare_agg(w.lazy().select("r", "v")),
    "compare by it": lambda z, w: z.select("v", "r").compare_agg(w.lazy().select("v", "r")),
    "union": lambda z, w: z.concat(w.lazy()),
    "union to it": lambda z, w: w.lazy().concat(z).sort("r"),
    "union to it, by it": lambda z, w: w.lazy().concat(z).sort("v"),
    "explode": lambda z, _: z.explode("v"),
    "unnest": lambda z, _: z.unnest("v"),
    "two columns": lambda z, _: z.with_columns(c=col("v").shift(1), d=col("v").cum_max()),
    "fill_null": lambda z, _: z.fill_null(0.5),
    "fill_null of it": lambda z, _: z.with_column("c", col("v").fill_null(0.5)),
    "fill_null, big": lambda z, _: z.with_column("c", col("v").fill_null(SIGN)),
    "fill_null, true": lambda z, _: z.with_column("c", col("v").fill_null(True)),
}
for name, make in {
    "is_in": lambda v: v.is_in([0.5, 2.5]),
    "is_in, true": lambda v: v.is_in([True]),
    "is_in, text": lambda v: v.is_in(["x"]),
    "equals": lambda v: v == 0.5,
    "equals, text": lambda v: v == "x",
    "above": lambda v: v > 0,
    "plus": lambda v: v + 1,
    "cast": lambda v: v.cast("float64"),
    "is_null": lambda v: v.is_null(),
    "length": lambda v: v.str.len_bytes(),
}.items():
    STEPS[name] = lambda z, _, make=make: z.with_column("c", make(col("v")))


def says(words, *steps):
    return dict.fromkeys(steps, words)


NO_FRAME = "the op returned no frame"  # the op logs why
NOT_A_LIST = says("v is not a List column", "explode", "unnest")
NOT_TEXT = {
    **NOT_A_LIST,
    **says("needs a String or Binary column", "length"),
    **says("needs .* values, got string", "is_in, text"),
    **says("does not take its input column type", "equals, text"),
}
# The steps that do not take the field, by its type, and what they say.
REFUSED = {
    INT: NOT_TEXT,
    FLOAT: NOT_TEXT,
    UINT: NOT_TEXT | says("RUNNING_SUM overflows uint64", "cumsum over"),
    TEXT: {
        **NOT_A_LIST,
        **says("reduces a String column numerically", "group", "time window", "max over"),
        **says("column must be a number", "arg_max"),
        **says("no eligible columns|over a non-numeric column", "cumsum over"),
        **says(
            NO_FRAME, "rolling_sum", "rolling_max", "cum_sum", "cum_max", "cum_min", "two columns"
        ),
        **says(f"time columns must be numeric|{NO_FRAME}", "asof on it", "interval"),
        **says("value_vars must share a type", "unpivot"),
        **says("takes a string fill", "fill_null of it", "fill_null, big", "fill_null, true"),
        **says("needs string values", "is_in", "is_in, true"),
        **says("does not take its input column type", "equals", "above", "plus"),
    },
    LIST: {
        **says(
            "has no order|no per-row (value|order)",
            *("sort by it", "sort by it, down", "sort by it and r", "union to it, by it"),
            "first rows, by it",
            *("topk of it", "topk 1 of it", "unique", "is_duplicated", "head_by"),
            *("cumsum in it", "shift in it", "ntile in it", "ntile by it", "pivot by it"),
            *("join", "left join", "join of two, by it", "compare by it", "asof in it"),
        ),
        **says("not supported as a group key", "group by it", "argmax", "over it"),
        **says(
            "cannot read a list column", "group", "group, its values", "time window", "max over"
        ),
        **says("column must be a number", "arg_max"),
        **says("no eligible columns|an unsupported column type", "cumsum over"),
        **says(
            NO_FRAME, "rolling_sum", "rolling_max", "cum_sum", "cum_max", "cum_min", "two columns"
        ),
        **says(f"must be numeric|has no order|{NO_FRAME}", "asof on it", "interval"),
        **says("needs a String or Binary column", "length"),
        **says("needs list values", "is_in", "is_in, true", "is_in, text"),
        **says(
            "does not take its input column type",
            *("fill_null of it", "fill_null, big", "fill_null, true"),
            *("equals", "equals, text", "above", "plus", "cast"),
        ),
    },
}

STATES = list(itertools.product([False, True], [None, 1], [0, 1]))


def answer(make, is_ordered):
    try:
        got = make()
    except Exception as error:  # noqa: BLE001
        return f"{type(error).__name__}: {error}"
    # The last digits of a deviation come from the order of the sums.
    rows = [repr(row) for row in got.to_dicts() if row.get("statistic") != "std"]
    types = [(name, str(got[name].dtype)) for name in got.columns]
    return types if rows else [], rows if is_ordered else sorted(rows)


PLAIN = list(itertools.product([None, 1], [0, 1]))


def in_each_state(tmp_path, blocks, make, is_ordered=False):
    """What ``make`` gives over the field as one frame, in each order of the
    blocks, and what it gives in each state of a trace."""
    rows, names = sum(map(len, blocks)), ("r", "v", "k")

    def lazy(name, *state):
        (tmp_path / name).mkdir()
        path = write(tmp_path / name / "t.pfw.gz", blocks, k=[7] * rows)
        return plan(path, *state, names=names)

    whole = lazy("whole", True).collect().sort("r")
    # A scan gives its blocks in any order.
    ends = list(itertools.accumulate(map(len, blocks)))
    ranges = [range(end - len(block), end) for end, block in zip(ends, blocks, strict=True)]
    orders = [list(itertools.chain(*order)) for order in itertools.permutations(ranges)]
    frames = [whole.lazy().gather(order).collect() for order in orders]
    want = [answer(lambda z=z: make(z.lazy(), whole).collect(), is_ordered) for z in frames]
    got = {}
    for scanned, budget, batch in STATES:
        state = f"{'scanned' if scanned else 'fresh'} budget={budget} batch={batch}"
        z = lazy(state, scanned, budget)
        got[state] = answer(lambda z=z, n=batch: make(z, whole).collect(n), is_ordered)
    for budget, batch in PLAIN:
        z = whole.lazy().memory_budget(budget or 0)
        got[f"plain budget={budget} batch={batch}"] = answer(
            lambda z=z, n=batch: make(z, whole).collect(n), is_ordered
        )
    return whole["v"], want, got


# In some orders of the blocks a window holds 7 and BIG, whose sum is past
# uint64.
SOME_ORDERS_REFUSE = {("rolling_sum", "unsigned, list")}


@pytest.mark.parametrize("field", FIELDS)
@pytest.mark.parametrize("step", STEPS)
def test_each_step_is_the_step_over_the_whole_column(tmp_path, step, field):
    blocks, values, dtype = FIELDS[field]
    make = STEPS[step]
    whole, want, got = in_each_state(tmp_path, blocks, make, hasattr(make, "is_ordered"))
    assert (whole.to_list(), whole.dtype) == (values, dtype)
    # A field of only nulls takes the type that a step asks for.
    refusal = (NOT_A_LIST if field == "nulls" else REFUSED[dtype]).get(step)
    if refusal is None:
        assert {s: g for s, g in got.items() if g not in want} == {}, want
        refused = [w for w in want if isinstance(w, str)]
        assert bool(refused) == ((step, field) in SOME_ORDERS_REFUSE), want
        assert len(refused) < len(want), want
    else:
        said = [*want, *got.values()]
        assert [g for g in said if not (isinstance(g, str) and re.search(refusal, g))] == []
