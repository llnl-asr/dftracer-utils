# SPDX-License-Identifier: MIT
"""drop_duplicates over a few small integer keys marks the first row of each
key per row chunk: the same rows, in the same order, as the general path."""

import random

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402

ROWS = 300_007


def _want(cols: list) -> list:
    seen, rows = set(), []
    for r, key in enumerate(zip(*cols)):
        if key not in seen:
            seen.add(key)
            rows.append(r)
    return rows


@pytest.mark.parametrize(
    "shape",
    ["pid_tid", "negative", "int32", "late_keys", "one_key", "wide"],
)
def test_dense_keys_match_first_rows(shape):
    rng = random.Random(3)
    pid = [rng.randrange(64) for _ in range(ROWS)]
    tid = [rng.randrange(8) for _ in range(ROWS)]
    types = (pa.int64(), pa.int64())
    if shape == "negative":
        pid = [p - 40 for p in pid]
    elif shape == "int32":
        types = (pa.int32(), pa.int32())
    elif shape == "late_keys":
        # Keys first seen only in the last chunks.
        pid = [p if r < ROWS - 1000 else 100 + r % 7 for r, p in enumerate(pid)]
    elif shape == "wide":
        # Too many cells for the table: the general path.
        pid = [r % 50_000 for r in range(ROWS)]
    cols = [pid] if shape == "one_key" else [pid, tid]
    names = ["pid"] if shape == "one_key" else ["pid", "tid"]
    arrays = {n: pa.array(c, t) for n, c, t in zip(names, cols, types)}
    arrays["r"] = range(ROWS)
    table = pa.table(arrays)
    got = DataFrame.from_arrow(table).drop_duplicates(subset=names).to_arrow().to_pydict()
    assert got["r"] == _want(cols)
