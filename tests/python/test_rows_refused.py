# SPDX-License-Identifier: MIT
"""An operation that moves rows, under a hard limit too small for its result.

Each child runs with one limit and makes all the calls of that limit, so a
refusal is also shown to leave the process able to go on.
"""

import os
import subprocess
import sys

import pytest

from .common import cap_like_12

_SCRIPT = """
import datetime
import sys
import numpy as np
import pyarrow as pa
from dftracer.utils import DataFrame, Series, col
from dftracer.utils import dftracer_utils_ext as _ext

ROWS = 2_500_000
ints = pa.array(np.arange(ROWS, dtype=np.int64))
floats = pa.array(np.where(np.arange(4_000_000) % 7 == 3, np.nan, 1.5))
fixed = pa.FixedSizeListArray.from_arrays(
    pa.array(np.arange(2_500_000, dtype=np.int32)), 10)
starts = pa.array(np.arange(0, 1_500_001, dtype=np.int32))
lists = pa.ListArray.from_arrays(starts, pa.array(np.arange(1_500_000, dtype=np.int64)))
bits = np.arange(ROWS) % 2 == 0
half = pa.array(bits)
nans = np.where(np.arange(5_000_000) % 7 == 3, np.nan, 1.5)
holes = pa.array(np.arange(ROWS), mask=np.arange(ROWS) % 2 == 0)
words = pa.array([f"ab{i % 10}" for i in range(1000)] * 600)
quarter = pa.array(np.arange((ROWS + 1) // 2) % 2 == 0)


def half_null_bytes(n):
    valid = pa.py_buffer(bytes([0xAA]) * (n // 8))
    return pa.Array.from_buffers(pa.int8(), n, [valid, pa.py_buffer(np.zeros(n, "i1"))])


def rows(n, first=0):
    return Series(pa.array(np.arange(first, first + n)))


def narrow_rows(n):
    return Series(pa.array(np.arange(n, dtype=np.int32)))


def labelled(n, first=0):
    return Series(pa.array(np.arange(n)), index=rows(n, first))


def categories(first):
    names = pa.array([f"label {first + i}" for i in range(150_000)])
    return pa.DictionaryArray.from_arrays(pa.array([0], pa.int32()), names)


def two_categories():
    return pa.table({"a": pa.chunked_array([categories(0), categories(150_000)])})


def long_categories():
    codes = pa.array(np.zeros(400_000, np.int32))
    chunk = pa.DictionaryArray.from_arrays(codes, pa.array(["z" * 100]))
    return pa.chunked_array([chunk, chunk])


def chunks(column):
    return DataFrame.from_arrow(pa.table({"a": column}), rechunk=False)["a"]


def one_text(size):
    return DataFrame.from_arrow(pa.table({"a": pa.array(["z" * size], pa.large_string())}))


def read_beside(data, held):
    return _ext._dataframe_from_bytes(data).shape


def last(s):
    return s.tail(1).to_list()[0]


def frame(*columns):
    return DataFrame.from_arrow(pa.table(dict(zip("ab", columns))))


CALLS = {
    "take": lambda: last(Series(ints).take(np.arange(1, ROWS))),
    "take of a list": lambda: last(Series(ints).gather([0] * ROWS)),
    "filter": lambda: last(Series(ints).filter(Series(half)).filter(Series(quarter))),
    "reverse": lambda: last(Series(fixed).reverse()),
    "ops reverse": lambda: last(_ext.op_run("dftu.series.reverse", Series(ints))),
    "drop_nulls": lambda: len(Series(ints).drop_nulls()),
    "drop_nans": lambda: len(Series(floats).drop_nans()),
    "head": lambda: last(Series(lists).head(1_400_000)),
    "tail": lambda: last(Series(lists).tail(1_400_000)),
    "sample": lambda: len(Series(ints).sample(2_000_000, seed=3)),
    "sort": lambda: last(
        Series(pa.array(np.arange(1_000_000) * 7919 % 1_000_000), index=Series(pa.array(np.arange(1_000_000)))).sort()
    ),
    "past the end": lambda: Series(lists).take([10**9]),
    "sample of a frame": lambda: frame(ints).sample(3).shape,
    "take of a frame": lambda: frame(ints).take([-1]).shape,
    "tail of a frame": lambda: frame(ints).tail(2_000_000).shape,
    "drop_nans of half floats": lambda: len(Series(pa.array(nans.astype("f2"))).drop_nans()),
    "drop_nans of a frame": lambda: frame(nans.astype("f4"), nans.astype("f4")).drop_nans().shape,
    "fill_null of a frame": lambda: frame(holes).fill_null(1).shape,
    "query of a frame": lambda: frame(ints).query("a > 5").shape,
    "sample of null text": lambda: len(
        DataFrame.from_arrow(pa.table({"a": pa.chunked_array([pa.nulls(300_000, pa.string())] * 4)}))["a"].sample(1)
    ),
    "add": lambda: last(Series(ints) + Series(ints)),
    "add of a number": lambda: last(Series(ints) + 1),
    "add of a text": lambda: last("x" + Series(words)),
    "compare": lambda: last(Series(ints) > 5),
    "abs": lambda: last(Series(ints).abs()),
    "cast": lambda: last(Series(ints).cast("float64")),
    "cumsum": lambda: last(Series(ints).cumsum()),
    "fill_nan": lambda: last(Series(pa.array(nans)).fill_nan(2.0)),
    "unique": lambda: len(Series(ints).unique()),
    "n_unique": lambda: Series(ints).n_unique(),
    "value_counts": lambda: len(Series(ints).value_counts()),
    "dictionary_encode": lambda: len(Series(words).dictionary_encode()),
    "median": lambda: Series(ints).median(),
    "arg_true": lambda: len(Series(pa.array(np.ones(ROWS, dtype=bool)))._arg_true()),
    "rolling": lambda: len(Series(ints).rolling(5, "mean")),
    "shift": lambda: last(Series(ints).shift(2_200_000)),
    "shift of int8": lambda: len(Series(half_null_bytes(140_000_000)).shift(-1)),
    "str_normalize": lambda: len(Series(["\\u00e9" * 2_200_000]).str.normalize("NFC").to_list()[0]),
    "str_translate": lambda: len(Series(["x" * 100_000]).str.translate({"x": "a" * 200}).to_list()[0]),
    "str_wrap": lambda: len(Series(["z" * 5_000_000]).str.wrap(20).to_list()[0]),
    "is_unique": lambda: one_text(18_000_000).is_unique().to_list(),
    "is_duplicated": lambda: one_text(18_000_000).is_duplicated().to_list(),
    "join of categories": lambda: DataFrame.from_arrow(two_categories()).shape,
    "join of category chunks": lambda: len(
        DataFrame.from_arrow(two_categories(), rechunk=False)["a"]._joined_dictionary()
    ),
    "add of labels": lambda: last(labelled(4_000_000) + labelled(4_000_000)),
    "add of moved labels": lambda: len(labelled(4_000_000) + labelled(4_000_000, 3)),
    "str_cat of other labels": lambda: last(
        Series(pa.array(["ab"] * ROWS), index=rows(ROWS)).str_cat(
            Series(pa.array([""] * ROWS), index=narrow_rows(ROWS))
        )
    ),
    "where of other labels": lambda: last(
        _ext.Series.where(
            Series(half, index=rows(ROWS)), Series(half), Series(half, index=narrow_rows(ROWS))
        )
    ),
    "item of a dictionary chunk": lambda: len(chunks(long_categories()).iloc[0]),
    "item of a struct": lambda: len(
        chunks(pa.chunked_array([pa.StructArray.from_arrays([c], ["w"]) for c in long_categories().chunks])).iloc[0]["w"]
    ),
    "to_list of a struct": lambda: len(
        chunks(pa.chunked_array([pa.StructArray.from_arrays([c], ["w"]) for c in long_categories().chunks])).to_list()
    ),
    "to_numpy of chunks": lambda: len(_ext.Series._np_parts(chunks(pa.chunked_array([ints, ints])))[0]),
    "str_findall": lambda: Series(
        pa.array(["a" * 60 + "!", "z" * 18_000_000, "a"], pa.large_string())
    ).str.findall("^(a|aa)+$").to_list(),
    "list_of": lambda: len(
        _ext._series_list_of(Series(pa.array([7])), Series(pa.array(np.ones(1_000_000, np.int64))))
    ),
    "nlargest of a frame": lambda: frame(ints).nlargest(2_000_000, "a").shape,
    "nsmallest of a frame": lambda: frame(ints).nsmallest(2_000_000, "a").shape,
    "align": lambda: len(labelled(4_000_000).align(labelled(4_000_000, 3))[0]),
    "align of frames": lambda: len(
        frame(ints, ints).set_index("b").align(frame(ints, ints).set_index("b").iloc[3:])[0]
    ),
    "unstack": lambda: (
        DataFrame.from_arrow(pa.table({"r": ints, "c": pa.array(np.zeros(ROWS, dtype=np.int64)), "v": ints}))
        .set_index(["r", "c"])["v"]
        .unstack()
        .shape
    ),
    "Series of ints": lambda: last(Series([7] * ROWS)),
    "Series of dates": lambda: last(Series([None, datetime.date(2020, 1, 2)] * 2_500_000)).year,
    "Series of texts": lambda: last(Series([None, "a text of 22 characters"] * 1_000_000)),
    "Series of lists": lambda: last(Series([[1, 2]] * ROWS)),
    "Series of dicts": lambda: last(Series([{"a": 1}] * ROWS)),
    "Series of bools": lambda: len(Series(np.zeros(140_000_000, dtype=bool))),
    "is_in of a list": lambda: (
        frame(half).lazy().filter(~col("a").cast("int64").is_in([7] * ROWS)).collect().shape
    ),
    "take of a plan": lambda: frame(half).lazy().take([0] * ROWS).collect().shape,
    "to_bytes of a frame": lambda: len(frame(ints).to_bytes()),
    "from_bytes of a frame": lambda: read_beside(frame(ints).to_bytes(), rows(1_300_000).reverse()),
    "to_ipc of a frame": lambda: len(frame(ints).to_ipc()),
}
for name in sys.argv[1:]:
    try:
        print(name, "OK", CALLS[name](), sep="|")
    except (MemoryError, IndexError) as e:
        print(name, type(e).__name__, e, sep="|")
    assert Series([3, 1, 2]).take([2, 0]).to_list() == [2, 3]
"""

# The calls at each limit in MiB, and the value a call with room gives.
_AT = {
    12: ["head", "tail", "past the end", "sort"],
    16: ["take", "take of a list", "ops reverse", "drop_nulls", "drop_nans", "sample"],
    18: ["reverse", "head", "tail"],
    22: ["filter", "ops reverse", "take"],
    24: ["reverse", "drop_nans", "take of a list"],
    26: ["filter", "sample"],
    30: ["filter", "head", "tail"],
    32: ["head", "tail", "drop_nulls"],
    120: ["unstack"],
}
# The calls at every limit of _LIMITS: which of them is refused moves with the
# room that an operation takes, so only the smallest limit must refuse one.
_LIMITS = (16, 32, 60)
_AT_ALL = [
    "sample of a frame",
    "take of a frame",
    "tail of a frame",
    "drop_nans of half floats",
    "drop_nans of a frame",
    "fill_null of a frame",
    "query of a frame",
    "sample of null text",
    "add",
    "add of a number",
    "add of a text",
    "compare",
    "abs",
    "cast",
    "cumsum",
    "fill_nan",
    "unique",
    "n_unique",
    "value_counts",
    "dictionary_encode",
    "median",
    "arg_true",
    "rolling",
    "to_list of a struct",
    "to_numpy of chunks",
    "str_findall",
    "list_of",
]
# The calls that 16 MiB always refuses, and that have their value or an error
# at each limit above it.
_REFUSED = [
    "shift",
    "shift of int8",
    "str_normalize",
    "str_translate",
    "str_wrap",
    "is_unique",
    "is_duplicated",
    "join of categories",
    "join of category chunks",
    "add of labels",
    "add of moved labels",
    "str_cat of other labels",
    "where of other labels",
    "nlargest of a frame",
    "nsmallest of a frame",
    "align",
    "align of frames",
    "Series of ints",
    "Series of dates",
    "Series of texts",
    "Series of lists",
    "Series of dicts",
    "Series of bools",
    "is_in of a list",
    "take of a plan",
    "to_bytes of a frame",
    "from_bytes of a frame",
    "to_ipc of a frame",
]
# The calls that need memory for one row only, so each limit has room for them.
_ALWAYS = ["item of a dictionary chunk", "item of a struct"]
# The step that asks for the memory, where it is not the call itself.
_STEPS = {
    "sample of a frame": ("with_row_index", "sample"),
    "take of a frame": ("with_row_index", "take"),
    "tail of a frame": ("positions", "tail"),
    "query of a frame": ("filter", "expr"),
    "sample of null text": ("from_arrow", "sample"),
    "str_normalize": ("Series", "str_normalize"),
    "str_translate": ("Series", "str_translate"),
    "str_wrap": ("Series", "str_wrap"),
    "is_in of a list": ("is_in", "expr"),
    "from_bytes of a frame": ("to_bytes", "reverse", "from_bytes"),
    "to_ipc of a frame": ("arrow ipc write",),
    "join of categories": ("from_arrow",),
    "join of category chunks": ("joined_dictionary",),
    "add of moved labels": ("align: join", "align", "add"),
    "nlargest of a frame": ("nlargest", "take"),
    "nsmallest of a frame": ("nsmallest", "take"),
    "align": ("align: join", "align"),
    "align of frames": ("align: join", "align"),
}
_WANT = {
    "take": "2499999",
    "take of a list": "0",
    "filter": "2499996",
    "reverse": "[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]",
    "ops reverse": "0",
    "drop_nulls": "2500000",
    "drop_nans": "3428571",
    "head": "[1399999]",
    "tail": "[1499999]",
    "sample": "2000000",
    "sort": "999999",
    "sample of a frame": "(3, 1)",
    "take of a frame": "(1, 1)",
    "tail of a frame": "(2000000, 1)",
    "drop_nans of half floats": "4285714",
    "drop_nans of a frame": "(4285714, 2)",
    "fill_null of a frame": "(2500000, 1)",
    "query of a frame": "(2499994, 1)",
    "sample of null text": "1",
    "add": "4999998",
    "add of a number": "2500000",
    "add of a text": "xab9",
    "compare": "True",
    "abs": "2499999",
    "cast": "2499999.0",
    "cumsum": "3124998750000",
    "fill_nan": "1.5",
    "unique": "2500000",
    "n_unique": "2500000",
    "value_counts": "2500000",
    "dictionary_encode": "600000",
    "median": "1249999.5",
    "arg_true": "2500000",
    "rolling": "2500000",
    "item of a dictionary chunk": "100",
    "item of a struct": "100",
    "to_list of a struct": "800000",
    "to_numpy of chunks": "40000000",
    "str_findall": "[None, [], ['a']]",
    "list_of": "1000000",
    "unstack": "(2500000, 1)",
    "shift": "299999",
    "shift of int8": "140000000",
    "str_normalize": "2200000",
    "str_translate": "20000000",
    "str_wrap": "5249999",
    "is_unique": "[True]",
    "is_duplicated": "[False]",
    "join of categories": "(2, 1)",
    "join of category chunks": "2",
    "add of labels": "7999998",
    "add of moved labels": "4000003",
    "str_cat of other labels": "ab",
    "where of other labels": "False",
    "nlargest of a frame": "(2000000, 1)",
    "nsmallest of a frame": "(2000000, 1)",
    "align": "4000003",
    "align of frames": "2500000",
    "Series of ints": "7",
    "Series of dates": "2020",
    "Series of texts": "a text of 22 characters",
    "Series of lists": "[1, 2]",
    "Series of dicts": "{'a': 1}",
    "Series of bools": "140000000",
    "is_in of a list": "(2500000, 1)",
    "take of a plan": "(2500000, 1)",
    "to_bytes of a frame": "20000054",
    "from_bytes of a frame": "(2500000, 1)",
    "to_ipc of a frame": "20000288",
}


def _run(mib, names):
    env = dict(os.environ, DFTRACER_UTILS_THREADS="2")
    env.pop("DFTRACER_UTILS_MEM_HARD_LIMIT", None)
    if mib:
        cap = max(mib << 20, cap_like_12(mib << 20, 2))
        env["DFTRACER_UTILS_MEM_HARD_LIMIT"] = str(cap)
    done = subprocess.run(
        [sys.executable, "-I", "-c", _SCRIPT, *names],
        capture_output=True,
        text=True,
        timeout=300,
        env=env,
    )
    assert done.returncode == 0, (mib, done.stdout, done.stderr[-2000:])
    return {line.split("|", 1)[0]: line.split("|", 1)[1] for line in done.stdout.splitlines()}


def test_no_limit_gives_the_rows():
    pytest.importorskip("pyarrow")
    got = _run(0, [*_WANT, "past the end"])
    assert got.pop("past the end").startswith("IndexError|take: ")
    assert got == {name: f"OK|{value}" for name, value in _WANT.items()}


@pytest.mark.parametrize("mib", sorted(_AT))
def test_a_refused_call_gives_a_memory_error_that_names_it(mib):
    pytest.importorskip("pyarrow")
    got = _run(mib, _AT[mib])
    assert list(got) == _AT[mib]
    for name, text in got.items():
        if name == "past the end":
            assert text.startswith("IndexError|take: "), text
            continue
        steps = ("scan", "sort") if name == "sort" else (name.replace("ops ", "").split(" of ")[0],)
        assert text == f"OK|{_WANT[name]}" or text.startswith(
            tuple(f"MemoryError|{step}: no memory for " for step in steps)
        ), (name, text)
    assert any(text.startswith("MemoryError") for text in got.values()), got


@pytest.mark.parametrize("mib", _LIMITS)
def test_every_call_gives_its_value_or_a_memory_error(mib):
    pytest.importorskip("pyarrow")
    got = _run(mib, _REFUSED + _AT_ALL + _ALWAYS)
    assert list(got) == _REFUSED + _AT_ALL + _ALWAYS
    for name in _ALWAYS:
        assert got[name] == f"OK|{_WANT[name]}"
    for name, text in got.items():
        steps = _STEPS.get(name, (name.split(" of ")[0],))
        assert text == f"OK|{_WANT[name]}" or text.startswith(
            tuple(f"MemoryError|{step}: no memory for " for step in steps)
        ), (name, text)
    if mib == min(_LIMITS):
        assert any(got[name].startswith("MemoryError") for name in _AT_ALL), got
        assert [name for name in _REFUSED if got[name].startswith("OK")] == []
