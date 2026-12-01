# SPDX-License-Identifier: MIT
"""An Int64 or Int32 column in an op with a float is converted block by block
inside the output, on the pool for long columns. Each value must equal what
numpy gives for the cast column, and nulls must stay where they were."""

import operator

import pytest

np = pytest.importorskip("numpy")
pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, col  # noqa: E402

# Past several pool tasks and not a whole number of blocks.
ROWS = 3 * (1 << 20) + 4099

OPS = [operator.add, operator.sub, operator.mul, operator.truediv]


def _ints(dtype, n):
    rng = np.random.default_rng(11)
    xs = rng.integers(-(1 << 40), 1 << 40, n).astype(dtype)
    xs[::97] = 0
    xs[5] = np.iinfo(dtype).max
    xs[6] = np.iinfo(dtype).min
    xs[-1] = np.iinfo(dtype).max
    xs[-2] = np.iinfo(dtype).min
    return xs


def _floats(n):
    rng = np.random.default_rng(12)
    ys = rng.standard_normal(n) * 1e6
    ys[::89] = 0.0
    return ys


def _nulls(n, start, every):
    mask = np.zeros(n, dtype=bool)
    mask[start::every] = True
    return mask


def _frame(ints, floats, null_every=None, float_nulls=None):
    mask = None if null_every is None else _nulls(len(ints), 3, null_every)
    table = pa.table({"i": pa.array(ints, mask=mask), "f": pa.array(floats, mask=float_nulls)})
    return DataFrame.from_arrow(table), mask


def _same(got, want, mask=None):
    arr = got.to_arrow() if hasattr(got, "to_arrow") else got
    vals = np.asarray(arr.to_numpy(zero_copy_only=False), dtype=np.float64)
    if mask is not None:
        nulls = np.asarray(arr.is_null().to_numpy(zero_copy_only=False))
        assert (nulls == mask).all()
        vals, want = vals[~mask], want[~mask]
    np.testing.assert_array_equal(vals, want)


@pytest.mark.parametrize("dtype", [np.int64, np.int32])
@pytest.mark.parametrize("op", OPS)
@pytest.mark.parametrize("n", [ROWS, 1000])
def test_int_column_with_a_float_scalar(dtype, op, n):
    ints = _ints(dtype, n)
    frame, _ = _frame(ints, _floats(n))
    with np.errstate(divide="ignore", invalid="ignore"):
        _same(op(frame["i"], 1e-6), op(ints.astype(np.float64), 1e-6))
        _same(op(frame["i"], 0.0), op(ints.astype(np.float64), 0.0))


@pytest.mark.parametrize("dtype", [np.int64, np.int32])
@pytest.mark.parametrize("op", OPS)
@pytest.mark.parametrize("ints_left", [True, False])
def test_int_column_with_a_float_column(dtype, op, ints_left):
    ints, floats = _ints(dtype, ROWS), _floats(ROWS)
    frame, _ = _frame(ints, floats)
    left, right = (frame["i"], frame["f"]) if ints_left else (frame["f"], frame["i"])
    a, b = ints.astype(np.float64), floats
    with np.errstate(divide="ignore", invalid="ignore"):
        _same(op(left, right), op(a, b) if ints_left else op(b, a))


@pytest.mark.parametrize("op", OPS)
def test_nulls_stay_on_their_rows(op):
    ints, floats = _ints(np.int64, ROWS), _floats(ROWS)
    frame, mask = _frame(ints, floats, null_every=7)
    a = ints.astype(np.float64)
    with np.errstate(divide="ignore", invalid="ignore"):
        _same(op(frame["i"], 2.5), op(a, 2.5), mask)
        _same(op(frame["f"], frame["i"]), op(floats, a), mask)


# The native methods call each op. sub_scalar adds the negated scalar, so the
# lazy test below is the one that reaches the engine's scalar subtract.
NATIVE_SCALAR = {
    "add_scalar": operator.add,
    "sub_scalar": operator.sub,
    "mul_scalar": operator.mul,
    "div_scalar": operator.truediv,
}
NATIVE_COLUMN = {
    "add": operator.add,
    "sub": operator.sub,
    "mul": operator.mul,
    "div": operator.truediv,
}


@pytest.mark.parametrize("dtype", [np.int64, np.int32])
@pytest.mark.parametrize("name", list(NATIVE_SCALAR))
def test_native_scalar_methods(dtype, name):
    ints = _ints(dtype, ROWS)
    frame, _ = _frame(ints, _floats(ROWS))
    want = NATIVE_SCALAR[name](ints.astype(np.float64), 0.75)
    _same(getattr(frame["i"], name)(0.75), want)


@pytest.mark.parametrize("dtype", [np.int64, np.int32])
@pytest.mark.parametrize("name", list(NATIVE_COLUMN))
@pytest.mark.parametrize("ints_left", [True, False])
def test_native_column_methods(dtype, name, ints_left):
    ints, floats = _ints(dtype, ROWS), _floats(ROWS)
    frame, _ = _frame(ints, floats)
    a = ints.astype(np.float64)
    op = NATIVE_COLUMN[name]
    with np.errstate(divide="ignore", invalid="ignore"):
        if ints_left:
            _same(getattr(frame["i"], name)(frame["f"]), op(a, floats))
        else:
            _same(getattr(frame["f"], name)(frame["i"]), op(floats, a))


@pytest.mark.parametrize("name", list(NATIVE_COLUMN))
def test_nulls_on_both_sides(name):
    ints, floats = _ints(np.int64, ROWS), _floats(ROWS)
    frame, int_nulls = _frame(ints, floats, null_every=7, float_nulls=_nulls(ROWS, 4, 5))
    either = int_nulls | _nulls(ROWS, 4, 5)
    op = NATIVE_COLUMN[name]
    with np.errstate(divide="ignore", invalid="ignore"):
        _same(getattr(frame["i"], name)(frame["f"]), op(ints.astype(np.float64), floats), either)


@pytest.mark.parametrize(
    "left,right",
    [
        (pa.float32(), pa.int32()),
        (pa.int32(), pa.float32()),
        (pa.int8(), pa.float64()),
        (pa.uint64(), pa.float64()),
        (pa.float64(), pa.int16()),
    ],
)
@pytest.mark.parametrize("name", list(NATIVE_COLUMN))
def test_other_type_pairs_keep_their_values(left, right, name):
    rng = np.random.default_rng(13)
    n = ROWS
    xs = rng.integers(0, 100, n)
    ys = rng.integers(1, 100, n)
    table = pa.table({"a": pa.array(xs).cast(left), "b": pa.array(ys).cast(right)})
    frame = DataFrame.from_arrow(table)
    a = table["a"].to_numpy().astype(np.float64)
    b = table["b"].to_numpy().astype(np.float64)
    # Small whole numbers: every value is exact in each type on the way.
    _same(getattr(frame["a"], name)(frame["b"]), NATIVE_COLUMN[name](a, b))


@pytest.mark.parametrize("op", OPS)
def test_same_type_columns_on_the_pool(op):
    floats = _floats(ROWS)
    other = _floats(ROWS)[::-1].copy()
    frame = DataFrame.from_arrow(pa.table({"a": floats, "b": other}))
    with np.errstate(divide="ignore", invalid="ignore"):
        _same(op(frame["a"], frame["b"]), op(floats, other))
        _same(op(frame["a"], 3.0), op(floats, 3.0))


@pytest.mark.parametrize("dtype", [np.int64, np.int32])
@pytest.mark.parametrize("op", OPS)
def test_lazy_int_column_with_a_float(dtype, op):
    ints = _ints(dtype, ROWS)
    frame, _ = _frame(ints, _floats(ROWS))
    got = frame.lazy().select(op(col("i"), 0.75).alias("r")).collect()["r"]
    with np.errstate(divide="ignore", invalid="ignore"):
        _same(got, op(ints.astype(np.float64), 0.75))
