#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""A Float64 group sum and mean of a long frame give the bits pandas gives
(a Kahan sum in row order), through every key form the row-id driver takes."""

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame

ROWS = 400_000


def _values(rng: np.random.Generator) -> np.ndarray:
    v = rng.standard_normal(ROWS) * 10.0 ** rng.integers(-8, 9, ROWS)
    v[rng.integers(0, ROWS, 50)] = -0.0
    return v


@pytest.mark.parametrize("groups", [1, 7, 1000, 50_000])
@pytest.mark.parametrize("key", ["int", "text"])
def test_sum_and_mean_match_pandas_bits(groups: int, key: str) -> None:
    rng = np.random.default_rng(groups)
    k = rng.integers(0, groups, ROWS)
    keys = k if key == "int" else np.array([f"key{x:06d}" for x in k])
    v = _values(rng)
    ours = DataFrame.from_arrow(pa.table({"k": keys, "v": v}))
    want = pd.DataFrame({"k": keys, "v": v}).groupby("k")["v"].agg(["sum", "mean"])
    got = ours.groupby("k")["v"].agg(["sum", "mean"]).to_pandas()
    assert list(got.index) == list(want.index)
    for name in ("sum", "mean"):
        g = got[name].to_numpy()
        w = want[name].to_numpy()
        assert np.array_equal(g.view(np.int64), w.view(np.int64)), name


def test_nulls_count_out_of_the_mean_and_an_empty_group_sums_to_zero() -> None:
    rng = np.random.default_rng(3)
    k = np.repeat(np.arange(4), ROWS // 4)
    v = pa.array(_values(rng), mask=(k == 3) | (rng.random(ROWS) < 0.1))
    ours = DataFrame.from_arrow(pa.table({"k": k, "v": v}))
    out = ours.lazy().group_by(["k"], "sum:v", "mean:v").collect().to_arrow().to_pydict()
    p = pd.DataFrame({"k": k, "v": v.to_numpy(zero_copy_only=False)})
    want = p.groupby("k")["v"].agg(["sum", "mean"])
    assert out["sum_v"][3] == 0.0 and out["mean_v"][3] is None
    for g in range(3):
        assert out["sum_v"][g] == want["sum"][g]
        assert out["mean_v"][g] == want["mean"][g]


@pytest.mark.parametrize("scale", [5, 1 << 50])
@pytest.mark.parametrize("dtype", [np.int64, np.int32, np.uint16])
def test_integer_means_match_pandas_bits(scale: int, dtype: type) -> None:
    # Small values sum exactly in any order; values near 2^50 can pass 2^53
    # in a group, so those take the Kahan fold in row order.
    rng = np.random.default_rng(scale % 97)
    top = min(scale, np.iinfo(dtype).max)
    v = rng.integers(-top if np.issubdtype(dtype, np.signedinteger) else 0, top, ROWS)
    v = v.astype(dtype)
    k = rng.integers(0, 100, ROWS)
    nulls = rng.random(ROWS) < 0.05
    ours = DataFrame.from_arrow(
        pa.table({"k": k, "v": pa.array(v, mask=nulls), "f": rng.random(ROWS)})
    )
    # pandas takes an integer mean as the mean of the values as float64.
    as_float = np.where(nulls, np.nan, v.astype(np.float64))
    want = pd.DataFrame({"k": k, "v": as_float}).groupby("k")["v"].mean()
    got = ours.groupby("k").agg({"v": "mean", "f": "mean"}).to_pandas()["v"]
    assert list(got.index) == list(want.index)
    assert np.array_equal(got.to_numpy().view(np.int64), want.to_numpy().view(np.int64))


@pytest.mark.parametrize(
    "dtype,top",
    [
        (np.int8, 127),
        (np.uint64, 1 << 20),
        # The exact sum's bound is the largest magnitude times the rows:
        # 2^53 / ROWS just fits, twice that takes the Kahan fold.
        (np.int64, (1 << 53) // ROWS),
        (np.int64, 2 * ((1 << 53) // ROWS)),
        (np.uint64, 2 * ((1 << 53) // ROWS)),
    ],
)
def test_integer_means_equal_pandas_on_the_integer_column(dtype: type, top: int) -> None:
    rng = np.random.default_rng(top % 1009)
    low = -top if np.issubdtype(dtype, np.signedinteger) else 0
    v = rng.integers(low, top, ROWS, endpoint=True).astype(dtype)
    k = rng.integers(0, 37, ROWS)
    want = pd.DataFrame({"k": k, "v": v}).groupby("k")["v"].mean()
    ours = DataFrame.from_arrow(pa.table({"k": k, "v": v, "f": rng.random(ROWS)}))
    got = ours.groupby("k").agg({"v": "mean", "f": "mean"}).to_pandas()["v"]
    assert list(got.index) == list(want.index)
    assert np.array_equal(got.to_numpy().view(np.int64), want.to_numpy().view(np.int64))
