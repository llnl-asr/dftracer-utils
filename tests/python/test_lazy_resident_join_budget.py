# SPDX-License-Identifier: MIT
"""A lazy key join of two resident frames gives the eager rows, also when the
right plan can grow (an explode), where the run streams instead."""

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402

ROWS = 50_000


def _rows(t: pa.Table) -> list:
    return sorted(zip(*(t.column(c).to_pylist() for c in t.column_names)))


@pytest.mark.parametrize("batch_size", [0, 1000], ids=["whole", "batched"])
def test_join_on_an_exploding_right_plan_matches_eager(batch_size):
    left = DataFrame.from_arrow(pa.table({"k": [r % 97 for r in range(ROWS)], "v": range(ROWS)}))
    right = DataFrame.from_arrow(
        pa.table({"k": list(range(97)), "w": [[r, r + 1, r + 2] for r in range(97)]})
    )
    want = left.join(right.explode("w"), on="k").to_arrow()
    got = (
        left.lazy()
        .join(right.lazy().explode("w"), on="k")
        .collect(batch_size=batch_size)
        .to_arrow()
    )
    assert got.column_names == want.column_names
    assert _rows(got) == _rows(want)


def test_join_on_a_right_plan_that_joins_matches_eager():
    n = 2_000
    left = DataFrame.from_arrow(pa.table({"k": [0] * 10, "v": range(10)}))
    a = DataFrame.from_arrow(pa.table({"k": [0] * n, "j": [0] * n, "x": range(n)}))
    b = DataFrame.from_arrow(pa.table({"j": [0] * 50, "y": range(50)}))
    want = left.join(a.join(b, on="j"), on="k").to_arrow()
    got = left.lazy().join(a.lazy().join(b.lazy(), on="j"), on="k").collect().to_arrow()
    assert got.num_rows == want.num_rows == 10 * n * 50
    assert _rows(got) == _rows(want)
