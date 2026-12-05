#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""A Float64 group sum and mean of a long frame give the bits pandas gives
(a Kahan sum in row order), through every key form the row-id driver takes."""

import json
import os
import subprocess
import sys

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
    # A lazy float sum adds in fixed chunks, so it can miss pandas' last bit.
    for g in range(3):
        assert out["sum_v"][g] == pytest.approx(want["sum"][g], rel=1e-14)
        assert out["mean_v"][g] == pytest.approx(want["mean"][g], rel=1e-14)


_LAZY_SUMS = """
import json
import numpy as np, pyarrow as pa
from dftracer.utils import DataFrame, col
rng = np.random.default_rng(5)
rows = 1_200_000
k = rng.integers(0, 3000, rows)
v = rng.standard_normal(rows) * 10.0 ** rng.integers(-8, 9, rows)
w = rng.random(rows)
if TEXT_KEY:
    k = np.char.add("p", k.astype(str))
frame = DataFrame.from_arrow(pa.table({"k": k, "v": v, "w": w}))
out = frame.lazy()
split = None
if FILTERED:
    out = out.filter(col("w") < 0.5)
    first = frame.lazy().filter(col("w") < 0.5).collect().lazy()
    split = first.group_by(["k"], "sum:v").collect().to_arrow().to_pydict()
    split = [x.hex() for x in split["sum_v"]]
out = out.group_by(["k"], "sum:v", "mean:v").collect().to_arrow().to_pydict()
print(json.dumps([out["k"], [x.hex() for x in out["sum_v"]], [x.hex() for x in out["mean_v"]], split]))
"""


@pytest.mark.parametrize("text_key", [False, True])
@pytest.mark.parametrize("filtered", [False, True])
def test_lazy_float_sums_have_the_same_bits_for_any_thread_count(
    filtered: bool, text_key: bool
) -> None:
    # A filter into the sum folds the kept rows where they lie.
    runs = []
    for threads in ("1", "4"):
        env = dict(os.environ, DFTRACER_UTILS_THREADS=threads)
        done = subprocess.run(
            [sys.executable, "-c", f"FILTERED = {filtered}\nTEXT_KEY = {text_key}\n" + _LAZY_SUMS],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        runs.append(json.loads(done.stdout.strip().splitlines()[-1]))
    assert runs[0][:3] == runs[1][:3]
    if filtered and not text_key:
        # The filter ran inside the fold: its chunks split all rows, so some
        # sum differs from the filter first in the last place.
        assert runs[0][1] != runs[0][3]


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


@pytest.mark.parametrize("rows", [1000, 30_000, 100_000])
def test_a_lone_float_sum_of_a_short_frame_matches_pandas_bits(rows: int) -> None:
    # One summed column takes its own fast fold, apart from the shared one.
    rng = np.random.default_rng(rows)
    k = rng.integers(0, 50, rows)
    v = rng.standard_normal(rows) * 1e6
    v[rng.integers(0, rows, 5)] = -0.0
    ours = DataFrame.from_arrow(pa.table({"k": k, "v": v}))
    want = pd.DataFrame({"k": k, "v": v}).groupby("k")["v"].sum().to_numpy()
    got = ours.groupby("k")["v"].sum().to_pandas().sort_index().to_numpy()
    lazy = ours.lazy().group_by("k", "sum:v").collect().to_pandas().sort_values("k")
    assert np.array_equal(got.view(np.int64), want.view(np.int64))
    assert np.array_equal(lazy["sum_v"].to_numpy().view(np.int64), want.view(np.int64))


def test_a_lazy_filter_into_a_chunked_sum_reads_the_kept_rows() -> None:
    # A filter keeping a fifth of the rows hands the sum row-list views.
    from dftracer.utils import col

    rng = np.random.default_rng(11)
    rows = 2_000_000
    k = rng.integers(0, 500, rows)
    v = rng.standard_normal(rows)
    w = rng.random(rows)
    nulls = rng.random(rows) < 0.05
    table = pa.table({"k": k, "v": pa.array(v, mask=nulls), "w": w})
    out = (
        DataFrame.from_arrow(table)
        .lazy()
        .filter(col("w") < 0.2)
        .group_by(["k"], "sum:v", "mean:v")
        .collect()
        .to_pandas()
        .sort_values("k")
    )
    keep = w < 0.2
    p = pd.DataFrame({"k": k[keep], "v": np.where(nulls, np.nan, v)[keep]})
    want = p.groupby("k")["v"].agg(["sum", "mean"])
    assert out["k"].tolist() == want.index.tolist()
    np.testing.assert_allclose(
        out["sum_v"].to_numpy(), want["sum"].to_numpy(), rtol=1e-12, atol=1e-12
    )
    np.testing.assert_allclose(
        out["mean_v"].to_numpy(), want["mean"].to_numpy(), rtol=1e-12, atol=1e-12
    )


def test_a_lazy_filter_into_a_sum_matches_the_filter_first() -> None:
    # The filter runs inside the fold, whose chunks split all rows, so the
    # sums match a filter first to rounding, not to the bit.
    from dftracer.utils import col

    rng = np.random.default_rng(3)
    rows = 1 << 21
    k = rng.integers(0, 40, rows)
    v = rng.standard_normal(rows)
    w = rng.random(rows)
    nulls = rng.random(rows) < 0.05
    frame = DataFrame.from_arrow(pa.table({"k": k, "v": pa.array(v, mask=nulls), "w": w}))
    fused = frame.lazy().filter(col("w") < 0.6).group_by(["k"], "sum:v", "mean:v").collect()
    first = frame.lazy().filter(col("w") < 0.6).collect()
    split = first.lazy().group_by(["k"], "sum:v", "mean:v").collect()
    a = fused.to_arrow().to_pydict()
    b = split.to_arrow().to_pydict()
    assert a["k"] == b["k"]
    for name in ("sum_v", "mean_v"):
        np.testing.assert_allclose(a[name], b[name], rtol=1e-12, atol=1e-12)
