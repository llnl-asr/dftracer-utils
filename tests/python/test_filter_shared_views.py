#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""A filter that keeps a sixteenth to a quarter of a long frame hands out
views of the columns another frame still holds, when the engine allocated
them, and copies the rest."""

import numpy as np
import pandas as pd
import pyarrow as pa

from dftracer.utils import DataFrame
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
