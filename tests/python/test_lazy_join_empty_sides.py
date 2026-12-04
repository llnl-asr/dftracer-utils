#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""A streaming join whose right side or result has no rows keeps the types of
a list or struct column, as the eager join does."""

from typing import Any, Callable, Dict, List

import pyarrow as pa
import pytest

from dftracer.utils import DataFrame


def _frame(**cols: Any) -> DataFrame:
    return DataFrame.from_arrow(pa.table(cols))


def _runs(plan: Any) -> List[Callable[[], DataFrame]]:
    return [plan.collect, lambda: plan.collect(batch_size=1)]


@pytest.mark.parametrize(
    "extra",
    [
        {"xs": pa.array([[1]], pa.list_(pa.int64()))},
        {"st": pa.array([{"a": 1, "b": "x"}])},
        {"ls": pa.array([[{"a": 1}]], pa.list_(pa.struct([("a", pa.int64())])))},
    ],
    ids=["list", "struct", "list_of_struct"],
)
def test_a_left_join_over_an_empty_right_side_gives_nulls(extra: Dict[str, pa.Array]) -> None:
    left = _frame(k=[0])
    a = _frame(k=[0], j=[0], **extra)
    b = _frame(j=[1])
    want = left.join(a.join(b, on="j"), on="k", how="left").to_arrow()
    plan = left.lazy().join(a.lazy().join(b.lazy(), on="j"), on="k", how="left")
    for run in _runs(plan):
        got = run().to_arrow()
        assert got.schema == want.schema
        assert got.to_pydict() == want.to_pydict()


def test_an_inner_join_with_no_rows_keeps_its_columns() -> None:
    left = _frame(k=[0])
    a = _frame(k=[1], j=[0], xs=pa.array([[1]], pa.list_(pa.int64())))
    b = _frame(j=[0])
    want = left.join(a.join(b, on="j"), on="k").to_arrow()
    plan = left.lazy().join(a.lazy().join(b.lazy(), on="j"), on="k")
    for run in _runs(plan):
        got = run().to_arrow()
        assert got.num_rows == 0
        assert got.schema == want.schema
