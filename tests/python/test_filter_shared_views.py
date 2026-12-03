#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""A filter that keeps a sixteenth to a quarter of a long frame hands out
views of the columns another frame still holds, when the engine allocated
them, and copies the rest."""

import operator

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame, Series, col
from dftracer.utils import dftracer_utils_ext as _ext

ROWS = 400_000
SELECTION = 3  # Encoding::Selection
FLAT = 0


def _encoding(frame: DataFrame, name: str) -> int:
    return _ext.DataFrame.__getitem__(frame, name).encoding


def _owned(p: pd.DataFrame) -> DataFrame:
    # Columns the engine allocates, not borrowed from an Arrow batch.
    return DataFrame.from_dict({c: p[c].tolist() for c in p.columns})


def test_filter_views_columns_held_elsewhere_and_copies_the_rest() -> None:
    rng = np.random.default_rng(3)
    p = pd.DataFrame({"ts": rng.integers(0, 10**9, ROWS), "dur": rng.integers(0, 100, ROWS)})
    t = _owned(p)
    a = t.assign(end=t["ts"] + t["dur"])
    got = a[a["dur"] > 80]  # about a fifth of the rows
    assert _encoding(got, "ts") == SELECTION  # t holds it too
    assert _encoding(got, "end") == FLAT  # only a holds it
    want = p.assign(end=p["ts"] + p["dur"]).query("dur > 80")
    out = got.to_pandas()
    for c in ["ts", "dur", "end"]:
        assert out[c].tolist() == want[c].tolist()


def test_sparse_filter_copies_columns_borrowed_from_an_arrow_batch() -> None:
    # A borrowed column keeps its whole batch alive, which its size does not
    # show, so a filter under a quarter copies it even while another frame
    # holds it.
    rng = np.random.default_rng(10)
    p = pd.DataFrame({"ts": rng.integers(0, 10**9, ROWS), "dur": rng.integers(0, 100, ROWS)})
    t = DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
    a = t.assign(end=t["ts"] + t["dur"])
    got = a[a["dur"] > 80]
    assert _encoding(got, "ts") == FLAT
    assert got.to_pandas()["ts"].tolist() == p.query("dur > 80")["ts"].tolist()


def test_filter_of_a_frame_no_one_else_holds_copies_every_column() -> None:
    rng = np.random.default_rng(4)
    p = pd.DataFrame({"ts": rng.integers(0, 10**9, ROWS), "dur": rng.integers(0, 100, ROWS)})
    t = _owned(p)
    got = t[t["dur"] > 80]
    assert _encoding(got, "ts") == FLAT
    assert _encoding(got, "dur") == FLAT
    assert got.to_pandas()["ts"].tolist() == p.query("dur > 80")["ts"].tolist()


@pytest.mark.parametrize("dtype", ["int64", "float64"])
@pytest.mark.parametrize("op", ["+", "-", "*"])
def test_arithmetic_of_two_filtered_columns_matches_pandas(dtype: str, op: str) -> None:
    # Both operands are views over one row list: the rows are read through it
    # once, with wrapping integers as numpy gives.
    rng = np.random.default_rng(5)
    p = pd.DataFrame(
        {
            "x": rng.integers(-(2**62), 2**62, ROWS).astype(dtype),
            "y": rng.integers(-(2**62), 2**62, ROWS).astype(dtype),
            "k": rng.integers(0, 100, ROWS),
        }
    )
    f = DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
    sub = f[f["k"] > 40]
    assert _encoding(sub, "x") == SELECTION
    q = p[p["k"] > 40]
    fn = {"+": operator.add, "-": operator.sub, "*": operator.mul}[op]
    got = fn(sub["x"], sub["y"])
    want = fn(q["x"], q["y"])
    with np.errstate(over="ignore"):
        assert np.array_equal(
            np.asarray(got.to_numpy()).view(np.int64), np.asarray(want.to_numpy()).view(np.int64)
        )


def test_float_arithmetic_of_filtered_columns_keeps_nan_and_signed_zero() -> None:
    rng = np.random.default_rng(6)
    x = rng.standard_normal(ROWS)
    y = rng.standard_normal(ROWS)
    x[::7] = np.nan
    x[1::11] = -0.0
    y[2::13] = 0.0
    y[3::17] = np.inf
    k = rng.integers(0, 100, ROWS)
    # NaN in both operands on one row, and signed zeros: the row-list kernel
    # gives what the engine's own loop over plain columns gives.
    bits = np.array([0x7FF8000000000001, 0x7FF8000000000002], dtype=np.int64).view(np.float64)
    x[5::19] = bits[0]
    y[5::19] = bits[1]
    # from_pandas=False keeps a NaN a value, not a null, so the row-list
    # kernel runs and not the fallback for columns with nulls.
    f = DataFrame.from_arrow(
        pa.table({"x": pa.array(x, from_pandas=False), "y": pa.array(y, from_pandas=False), "k": k})
    )
    sub = f[f["k"] > 40]
    assert _encoding(sub, "x") == SELECTION
    px = Series.from_numpy(np.asarray(sub["x"].to_numpy(), dtype=np.float64).copy())
    py = Series.from_numpy(np.asarray(sub["y"].to_numpy(), dtype=np.float64).copy())
    for fn in (operator.add, operator.sub, operator.mul):
        g = np.asarray(fn(sub["x"], sub["y"]).to_numpy(), dtype=np.float64)
        w = np.asarray(fn(px, py).to_numpy(), dtype=np.float64)
        # IEEE leaves the payload of NaN op NaN open; the rest is exact.
        nan = np.isnan(w)
        assert np.array_equal(np.isnan(g), nan)
        assert np.array_equal(g[~nan].view(np.int64), w[~nan].view(np.int64))


def test_filter_copies_a_column_the_frame_uses_twice_or_masks_with() -> None:
    # Two names for one column, and a mask that is a column of the frame
    # itself: the frame's own uses are not another holder, so nothing is
    # viewed.
    rng = np.random.default_rng(8)
    k = rng.integers(0, 100, ROWS)
    t = _owned(pd.DataFrame({"k": k, "flag": k > 80}))
    two = t.assign(k2=t["k"])
    del t
    got = two[two["k"] > 80]
    assert _encoding(got, "k") == FLAT
    assert _encoding(got, "k2") == FLAT
    assert got.to_pandas()["k2"].tolist() == k[k > 80].tolist()
    by_flag = two[two["flag"]]
    assert _encoding(by_flag, "flag") == FLAT
    assert _encoding(by_flag, "k") == FLAT
    assert by_flag.to_pandas()["k"].tolist() == k[k > 80].tolist()


def test_filter_keeping_under_a_sixteenth_copies_even_shared_columns() -> None:
    rng = np.random.default_rng(9)
    p = pd.DataFrame({"ts": rng.integers(0, 10**9, ROWS), "dur": rng.integers(0, 100, ROWS)})
    t = _owned(p)
    a = t.assign(end=t["ts"] + t["dur"])
    got = a[a["dur"] > 96]  # about three in a hundred rows
    assert _encoding(got, "ts") == FLAT
    assert got.to_pandas()["ts"].tolist() == p.query("dur > 96")["ts"].tolist()


def test_lazy_filter_views_the_source_columns() -> None:
    # The lazy source holds every column, so a lazy filter that keeps a
    # sixteenth to a quarter views them, and the plan after it reads them.
    rng = np.random.default_rng(12)
    p = pd.DataFrame({"ts": rng.integers(0, 10**9, ROWS), "dur": rng.integers(0, 100, ROWS)})
    t = _owned(p)
    got = t.lazy().filter(col("dur") > 80).collect()
    assert _encoding(got, "ts") == SELECTION
    want = p.query("dur > 80")
    out = got.to_pandas()
    for c in ["ts", "dur"]:
        assert out[c].tolist() == want[c].tolist()
    summed = (
        t.lazy()
        .with_column("end", col("ts") + col("dur"))
        .filter(col("dur") > 80)
        .group_by("dur", "max:end")
        .collect()
        .to_pandas()
        .sort_values("dur")
    )
    exp = want.assign(end=want["ts"] + want["dur"]).groupby("dur")["end"].max()
    assert summed["max_end"].tolist() == exp.tolist()
