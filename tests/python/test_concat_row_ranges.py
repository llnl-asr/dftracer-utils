# SPDX-License-Identifier: MIT
"""Fixed-width parts join by ranges of output rows, so one long part copies
on many threads: parts of any length, empty ones included, keep their values
and nulls in order."""

import pytest

pa = pytest.importorskip("pyarrow")

import dftracer.utils as dfu  # noqa: E402
from dftracer.utils import DataFrame, col  # noqa: E402

SIZES = [0, 70_001, 1, 0, 200_000, 65_536, 3]


def _part(start: int, n: int) -> pa.Table:
    vals = [None if (start + r) % 13 == 4 else start + r for r in range(n)]
    return pa.table(
        {
            "x": pa.array(vals, pa.int64()),
            "f": pa.array([float(v or 0) for v in vals], pa.float64()),
        }
    )


def test_parts_of_any_length_join_in_order():
    tables, start = [], 0
    for n in SIZES:
        tables.append(_part(start, n))
        start += n
    got = dfu.concat([DataFrame.from_arrow(t) for t in tables]).collect().to_arrow()
    want = pa.concat_tables(tables)
    assert got["x"].to_pylist() == want["x"].to_pylist()
    assert got["f"].to_pylist() == want["f"].to_pylist()


@pytest.mark.parametrize("n", [1, -1, 70_000, -199_999, 200_000, -300_000])
def test_lazy_shift_matches_python(n):
    rows = 200_000
    vals = [None if r % 9 == 2 else r for r in range(rows)]
    f = DataFrame.from_arrow(pa.table({"x": pa.array(vals, pa.int64())}))
    got = f.lazy().select(col("x").shift(n).alias("x")).collect().to_arrow()["x"].to_pylist()
    want = [vals[r - n] if 0 <= r - n < rows else None for r in range(rows)]
    assert got == want
