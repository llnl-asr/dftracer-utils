# SPDX-License-Identifier: MIT
"""The few rows that stand for a partition of a Dask frame give the types and the refusals
that the whole partitions give in a concat."""

import datetime as dt
import random
import subprocess
import sys

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, Series  # noqa: E402
from dftracer.utils.dask import DaskFrame, _frame  # noqa: E402
from dftracer.utils.errors import DFTUtilsValueError  # noqa: E402

from .common import PEAK_SOURCE  # noqa: E402

LEAVES = [
    (pa.bool_(), True),
    (pa.int32(), 1),
    (pa.int64(), 2),
    (pa.int64(), -2),
    (pa.uint64(), 3),
    (pa.uint64(), 2**64 - 2),
    (pa.float32(), 1.5),
    (pa.string(), "a"),
    (pa.large_string(), "b"),
    (pa.binary(), b"a"),
    (pa.large_binary(), b"b"),
    (pa.binary(2), b"ab"),
    (pa.binary(3), b"abc"),
    (pa.date32(), dt.date(2020, 1, 2)),
    (pa.time32("s"), dt.time(1)),
    (pa.time64("ns"), dt.time(2)),
    (pa.timestamp("s"), 5),
    (pa.timestamp("ns"), 6),
    (pa.timestamp("ns", "UTC"), 7),
    (pa.duration("ms"), 8),
    (pa.duration("us"), 9),
    (pa.decimal128(5, 2), 1),
    (pa.decimal128(9, 4), 2),
]


def leaf(rng, n):
    dtype, value = rng.choice(LEAVES)
    share = rng.choice([0.0, 0.5, 1.0])
    return pa.array([None if rng.random() < share else value for _ in range(n)], dtype)


def mask(rng, n):
    """Null rows, or none. The items under a null row stay."""
    share = rng.choice([0.0, 0.0, 0.4, 1.0])
    return pa.array([rng.random() < share for _ in range(n)], pa.bool_())


def nested(rng, n, shape):
    """A column of ``n`` rows: ``shape`` names its levels from the outside in."""
    if not shape:
        return leaf(rng, n)
    kind, rest = shape[0], shape[1:]
    if kind == "struct":
        names = rng.choice([["a"], ["a", "b"], ["b"]])
        fields = [nested(rng, n, rest if name == "a" else ()) for name in names]
        return pa.StructArray.from_arrays(fields, names, mask=mask(rng, n))
    if kind == "dict":
        # Some entries are null, some have no code and some codes are null.
        size = rng.randint(1, 4)
        codes = [rng.choice([None, rng.randrange(size)]) for _ in range(n)]
        index = pa.array(codes, rng.choice([pa.int8(), pa.int32(), pa.int64()]))
        return pa.DictionaryArray.from_arrays(index, nested(rng, size, rest))
    if kind.startswith("fixed"):
        width = int(kind[5:])
        return pa.FixedSizeListArray.from_arrays(
            nested(rng, n * width, rest), width, mask=mask(rng, n)
        )
    most = rng.choice([0, 1, 2])
    offsets = [0]
    for _ in range(n):
        offsets.append(offsets[-1] + rng.randint(0, most))
    items = nested(rng, offsets[-1], rest)
    if kind == "map":
        keys = pa.array([str(i) for i in range(offsets[-1])], pa.string())
        return pa.MapArray.from_arrays(pa.array(offsets, pa.int32()), keys, items)
    wide = kind == "large"
    make = pa.LargeListArray if wide else pa.ListArray
    return make.from_arrays(
        pa.array(offsets, pa.int64() if wide else pa.int32()), items, mask=mask(rng, n)
    )


def partition(rng, shape):
    """A partition of one to four rows, some of them cut from a longer column."""
    n = rng.randint(1, 4)
    before, after = rng.choice([(0, 0), (2, 1)])
    column = nested(rng, before + n + after, shape)
    frame = DataFrame.from_arrow(pa.table({"v": column}))
    return frame.slice(before, n)


def met(frames):
    """The type that the frames meet in, or ``None`` when they do not."""
    try:
        return _frame._types(_frame._concat(frames)).schema
    except DFTUtilsValueError:
        return None


SHAPES = [
    (),
    ("list",),
    ("large",),
    ("fixed1",),
    ("fixed3",),
    ("struct",),
    ("map",),
    ("list", "list"),
    ("list", "struct"),
    ("struct", "list"),
    ("struct", "struct"),
    ("fixed1", "struct"),
    ("struct", "fixed3", "list"),
    ("list", "fixed1", "struct"),
    ("map", "struct", "list"),
]
SHAPES += [("dict", *shape) for shape in SHAPES]
SHAPES += [("list", "dict", "list"), ("list", "struct", "dict", "list"), ("dict", "struct", "dict")]


@pytest.mark.parametrize("shape", SHAPES, ids="-".join)
def test_the_type_rows_meet_as_the_whole_partitions_do(shape):
    rng = random.Random(f"rows {shape}")
    outcomes = set()
    for _ in range(400):
        other = shape if rng.random() < 0.9 else rng.choice(SHAPES)
        parts = [partition(rng, shape), partition(rng, other)]
        rows = [_frame._ext._dataframe_from_bytes(_frame._types(p).rows) for p in parts]
        whole = met(parts)
        outcomes.add(whole is None)
        assert met(rows) == whole, [p.to_arrow().to_pylist() for p in parts] + [
            str(p.to_arrow().schema) for p in parts
        ]
    assert outcomes == {True, False}


INT_LISTS = {
    "list": lambda v, t: pa.array([v], pa.list_(t)),
    "large": lambda v, t: pa.array([v], pa.large_list(t)),
    "fixed": lambda v, t: pa.array([v], pa.list_(t, 2)),
    "list-list": lambda v, t: pa.array([[v]], pa.list_(pa.list_(t))),
    "struct-list": lambda v, t: pa.array([{"a": v}], pa.struct([("a", pa.list_(t))])),
    "dict-list": lambda v, t: pa.DictionaryArray.from_arrays(
        pa.array([0]), pa.array([v], pa.list_(t))
    ),
}


@pytest.mark.parametrize("signed", [[2, 2], [2, -2]])
@pytest.mark.parametrize("unsigned", [[3, 3], [3, 2**63 + 1]])
@pytest.mark.parametrize("shape", INT_LISTS)
def test_the_type_rows_hold_the_sign_and_the_size_of_the_items_of_a_list(shape, signed, unsigned):
    make = INT_LISTS[shape]
    parts = [
        DataFrame.from_arrow(pa.table({"v": make(signed, pa.int64())})),
        DataFrame.from_arrow(pa.table({"v": make(unsigned, pa.uint64())})),
    ]
    rows = [_frame._ext._dataframe_from_bytes(_frame._types(p).rows) for p in parts]
    assert met(rows) == met(parts) is not None
    full = _frame._ext.DataFrame._full_rows(_frame._concat(parts))
    cut = [p for p, v in zip(parts, (signed, unsigned)) if v[0] == v[1]]
    assert met([full, *cut]) == met(parts)


def shuffled_types(parts):
    """The types of the partitions of a shuffle, or ``None`` when they do not meet."""
    base = 0
    keyed = []
    for p in parts:
        keyed.append(p.with_columns(k=Series(list(range(base, base + len(p))))))
        base += len(p)
    try:
        out = DaskFrame.from_frames(keyed).shuffle("k", 4)._parts
    except DFTUtilsValueError:
        return None
    return {_frame._types(_frame._only(p, ["v"])).schema for p in out if len(p)}


@pytest.mark.parametrize("shape", SHAPES, ids="-".join)
def test_every_partition_of_a_shuffle_has_the_type_of_the_whole(shape):
    rng = random.Random(f"shuffle {shape}")
    for _ in range(60):
        parts = [partition(rng, shape), partition(rng, shape)]
        whole = met(parts)
        assert shuffled_types(parts) == (None if whole is None else {whole}), [
            str(p.to_arrow().schema) for p in parts
        ]


def struct(dtype):
    return pa.struct([("a", dtype)])


@pytest.mark.parametrize(
    ("one", "other", "want"),
    [
        (
            pa.array([[None], [1]], pa.list_(pa.int32())),
            pa.array([[None], [2]], pa.list_(pa.int64())),
            pa.list_(pa.float64()),
        ),
        (
            pa.array([{"a": None}, {"a": 1}], struct(pa.int32())),
            pa.array([{"a": None}, {"a": 2}], struct(pa.int64())),
            struct(pa.float64()),
        ),
        (
            pa.array([[("x", None)], [("x", 1)]], pa.map_(pa.string(), pa.int32())),
            pa.array([[("x", None)], [("x", 2)]], pa.map_(pa.string(), pa.int64())),
            pa.map_(pa.string(), pa.float64()),
        ),
        (
            pa.array([[None], [], [], []], pa.list_(pa.int32())),
            pa.array([["a"], ["b"], ["c"], ["d"]], pa.list_(pa.string())),
            pa.list_(pa.string()),
        ),
        (
            pa.array([[{"a": None}], [], [], []], pa.list_(struct(pa.int32()))),
            pa.array([[{"a": "x"}]] * 4, pa.list_(struct(pa.string()))),
            pa.list_(struct(pa.string())),
        ),
    ],
    ids=["list", "struct", "map", "empty lists", "empty lists of structs"],
)
def test_a_null_before_a_value_does_not_hide_its_type(one, other, want):
    parts = [DataFrame.from_arrow(pa.table({"v": c})) for c in (one, other)]
    whole = _frame._concat(parts)
    assert whole.to_arrow().schema.field("v").type.equals(want)
    assert shuffled_types(parts) == {_frame._types(whole).schema}


@pytest.mark.parametrize(
    ("ints", "uints", "want"),
    [
        ([-1], [3] * 8, pa.int64()),
        ([-1] * 8, [3], pa.int64()),
        ([1] * 8, [3] * 8, pa.uint64()),
        ([1] * 8, [2**64 - 1], pa.uint64()),
        ([-1], [3] * 8 + [2**64 - 1], pa.float64()),
    ],
)
def test_partitions_of_int64_and_uint64_take_the_type_of_the_whole(ints, uints, want):
    columns = pa.array(ints, pa.int64()), pa.array(uints, pa.uint64())
    parts = [DataFrame.from_arrow(pa.table({"v": c})) for c in columns]
    whole = _frame._concat(parts)
    assert whole.to_arrow().schema.field("v").type.equals(want)
    assert shuffled_types(parts) == {_frame._types(whole).schema}


def test_the_type_rows_do_not_carry_the_cells():
    big = "x" * 1_000_000
    nested_type = pa.list_(pa.struct([("a", pa.string()), ("b", pa.list_(pa.binary()))]))
    table = pa.table(
        {
            "text": [big],
            "raw": [big.encode()],
            "items": [list(range(100_000))],
            "nested": pa.array([[{"a": big, "b": [big.encode()] * 3}] * 5], nested_type),
        }
    )
    types = _frame._types(DataFrame.from_arrow(table))
    assert len(types.schema) + len(types.rows) < 2000


@pytest.mark.serial
@pytest.mark.parametrize("codes", ["int32", "int64"])
@pytest.mark.parametrize(
    "value",
    ["[list(range(512))], pa.list_(pa.int32())", "[bytes(1024)], pa.binary(1024)"],
    ids=["list", "fixed_size_binary"],
)
def test_a_dictionary_of_one_long_value_is_not_expanded(value, codes):
    """Half a million codes over one value, 0.5 GB or more when each code gets its own copy."""
    code = PEAK_SOURCE + (
        "import pyarrow as pa\n"
        "from dftracer.utils import DataFrame\n"
        "from dftracer.utils.dask import _frame\n"
        f"values = pa.array({value})\n"
        f"codes = pa.array([0] * 500_000, pa.{codes}())\n"
        "v = pa.DictionaryArray.from_arrays(codes, values)\n"
        "f = DataFrame.from_arrow(pa.table({'v': v}))\n"
        "for read in (_frame._types, lambda f: f.partition_id('v', 4)):\n"
        "    base = peak()\n"
        "    read(f)\n"
        "    print(peak() - base)\n"
    )
    done = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True
    )
    grown = [int(line) for line in done.stdout.split()]
    assert len(grown) == 2 and max(grown) < 50_000_000, grown


@pytest.mark.parametrize(
    ("dtype", "values"),
    [
        (pa.list_(pa.int64()), [[1, 2], [], None, [3]]),
        (pa.large_list(pa.string()), [["a"], [], None, ["b", "c"]]),
        (pa.list_(pa.int32(), 2), [[1, 2], [3, 4], None, [5, 6]]),
        (pa.struct([("a", pa.int64()), ("b", pa.string())]), [{"a": 1, "b": "x"}, None]),
        (pa.map_(pa.string(), pa.int64()), [[("a", 1)], [], None]),
        (pa.binary(3), [b"abc", b"abd", None]),
        (pa.decimal128(9, 2), [1, 2, None]),
        (pa.decimal256(50, 2), [1, 2, None]),
    ],
    ids=lambda v: str(v) if isinstance(v, pa.DataType) else "",
)
@pytest.mark.parametrize("nulls", [False, True])
def test_a_dictionary_of_wide_values_goes_with_its_flat_values(dtype, values, nulls):
    codes = [*range(len(values)), *([None] if nulls else [])] * 700
    entries = pa.array(values, dtype)
    coded = pa.DictionaryArray.from_arrays(pa.array(codes, pa.int32()), entries)
    flat = entries.take(pa.array(codes, pa.int32()))
    ids = [
        DataFrame.from_arrow(pa.table({"k": k})).partition_id("k", 1 << 20).to_list()
        for k in (coded, flat)
    ]
    assert len(ids[0]) == len(codes) and ids[0] == ids[1]
