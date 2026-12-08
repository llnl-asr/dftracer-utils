# SPDX-License-Identifier: MIT
"""A lazy plan whose output reads no column, such as a literal that replaces
the only column a filter left, keeps the filtered row count."""

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, col, lit  # noqa: E402


@pytest.mark.parametrize("batch_size", [None, 1], ids=["whole", "batched"])
def test_a_literal_after_a_filter_keeps_the_rows(batch_size):
    f = DataFrame.from_arrow(pa.table({"x": [1, 2, 3], "z": [-1, 2, 3]}))
    plan = f.lazy().filter(col("z") > 0).with_column("x", lit(9)).select("x")
    out = plan.collect() if batch_size is None else plan.collect(batch_size=batch_size)
    assert out.to_arrow().to_pydict() == {"x": [9, 9]}
