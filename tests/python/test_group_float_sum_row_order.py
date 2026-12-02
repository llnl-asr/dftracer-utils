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


def _bits_equal(got: pd.Series, want: pd.Series) -> bool:
    g = got.to_numpy(dtype=np.float64, na_value=np.nan)
    w = want.to_numpy(dtype=np.float64, na_value=np.nan)
    return np.array_equal(g.view(np.int64), w.view(np.int64))


# More rows than one block of the blocked fold (1 << 20), so groups carry
# their sums across blocks and some groups first show up in a later block.
LONG = (1 << 21) + 12_345


@pytest.mark.parametrize("dtype", [np.int64, np.int32, np.int16])
@pytest.mark.parametrize("dropna", [False, True])
@pytest.mark.parametrize("filtered", [False, True])
def test_long_int_key_sums_match_pandas_in_first_seen_order(
    filtered: bool, dropna: bool, dtype: type
) -> None:
    rng = np.random.default_rng(11)
    k = rng.integers(0, 3000, LONG)
    # Ids that only the last block holds, past the others and below them.
    k[-5000:] = rng.integers(-40, -1, 5000)
    k[-100:] = 5000
    k = k.astype(dtype)
    v = _values(np.random.default_rng(12)).repeat(LONG // ROWS + 1)[:LONG]
    w = rng.standard_normal(LONG)
    key_null = rng.random(LONG) < 0.01
    val_null = rng.random(LONG) < 0.05
    t = pa.table(
        {
            "k": pa.array(k, mask=key_null),
            "v": pa.array(v, mask=val_null),
            "w": w,
            "keep": rng.random(LONG) < 0.7,
        }
    )
    p = t.to_pandas()
    ours = DataFrame.from_arrow(t)
    if filtered:
        ours = ours[ours["keep"]]
        p = p[p["keep"]]
    for sort in (True, False):
        got = (
            ours.groupby("k", sort=sort, dropna=dropna)[["v", "w"]].agg(["sum", "mean"]).to_pandas()
        )
        want = p.groupby("k", sort=sort, dropna=dropna)[["v", "w"]].agg(["sum", "mean"])
        assert list(got.index.astype("float64")) == pytest.approx(
            list(want.index.astype("float64")), nan_ok=True
        )
        for col, agg in want.columns:
            assert _bits_equal(got[f"{col}_{agg}"], want[(col, agg)]), (sort, col, agg)


@pytest.mark.parametrize("key", ["text", "int_mean"])
def test_long_id_buffer_route_matches_pandas(key: str) -> None:
    # The id-buffer route of the blocked fold over more than one block: a
    # text key, and an integer mean too large for the exact integer sum.
    rng = np.random.default_rng(21)
    k = rng.integers(0, 2000, LONG)
    k[-300:] = 2500
    if key == "text":
        keys = np.array([f"key{x:05d}" for x in range(2501)])[k]
        v = rng.standard_normal(LONG) * 1e6
    else:
        keys = k
        v = rng.integers(-(1 << 50), 1 << 50, LONG)
    t = pa.table({"k": keys, "v": v})
    want = t.to_pandas().groupby("k", sort=False)["v"].agg(["sum", "mean"])
    got = DataFrame.from_arrow(t).groupby("k", sort=False)["v"].agg(["sum", "mean"]).to_pandas()
    assert list(got.index) == list(want.index)
    cols = ["mean"] if key == "int_mean" else ["sum", "mean"]
    for name in cols:
        assert _bits_equal(got[name], want[name]), name
