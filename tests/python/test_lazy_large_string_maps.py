#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Lazy string expressions take a large_string column, as the eager Series
string methods do."""

import pyarrow as pa

from dftracer.utils import DataFrame, col


def _frame() -> DataFrame:
    return DataFrame.from_arrow(pa.table({"s": pa.array(["ab", "Cd", None], pa.large_string())}))


def test_maps_lengths_and_predicates_read_large_string() -> None:
    out = (
        _frame()
        .lazy()
        .with_columns(
            col("s").str.to_uppercase().alias("up"),
            col("s").str.len_bytes().alias("n"),
            col("s").str.contains("d").alias("has"),
        )
        .collect()
        .to_arrow()
        .to_pydict()
    )
    assert out["up"] == ["AB", "CD", None]
    assert out["n"] == [2, 2, None]
    assert out["has"] == [False, True, None]
