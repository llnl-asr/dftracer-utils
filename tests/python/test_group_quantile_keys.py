#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""A pandas ``groupby(...).median()`` and ``quantile()`` keep the null key
group with ``dropna=False`` and the first-seen key order with ``sort=False``,
as ``sum`` does."""

from typing import Any, Dict

import pandas as pd
import pytest

from dftracer.utils import DataFrame

DATA = {"k": ["b", "a", None, "b", "a"], "v": [1.0, 2.0, 3.0, 4.0, 8.0], "w": [1, 2, 3, 4, 5]}


@pytest.mark.parametrize(
    "kw",
    [{}, {"dropna": False}, {"sort": False}, {"dropna": False, "sort": False}, {"as_index": False}],
    ids=["default", "dropna", "sort", "both", "as_index"],
)
@pytest.mark.parametrize("how", ["median", "q25", "q90_nearest"])
def test_quantile_keys_match_pandas(kw: Dict[str, Any], how: str) -> None:
    ours = DataFrame(DATA).groupby("k", **kw)
    theirs = pd.DataFrame(DATA).groupby("k", **kw)
    if how == "median":
        got, want = ours.median(), theirs.median()
    elif how == "q25":
        got, want = ours.quantile(0.25), theirs.quantile(0.25)
    else:
        got = ours.quantile(0.9, "nearest")
        want = theirs.quantile(0.9, interpolation="nearest")
    g = got.to_pandas().reset_index().to_dict("list")
    w = want.reset_index().to_dict("list")
    assert list(g) == list(w)
    for name in w:
        assert [None if pd.isna(x) else x for x in g[name]] == [
            None if pd.isna(x) else x for x in w[name]
        ], name
