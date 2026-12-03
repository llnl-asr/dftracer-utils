#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""The distinct count of a long text column, counted without an id per row
when its values are short and few, matches pandas'."""

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame

ROWS = 300_000  # past the row count the count-only route starts at


def _values(distinct: int, seed: int) -> list:
    rng = np.random.default_rng(seed)
    out = [f"call_{x:03d}" for x in rng.integers(0, distinct, ROWS)]
    for r in rng.integers(0, ROWS, 400):
        out[r] = None
    out[5] = ""
    return out


@pytest.mark.parametrize("kind", [pa.string(), pa.large_string()])
@pytest.mark.parametrize(
    "case",
    ["few", "few_no_nulls", "many", "long_tail", "all_null"],
)
def test_nunique_of_long_text_matches_pandas(kind: pa.DataType, case: str) -> None:
    values = _values(300 if case != "many" else 200_000, 3)
    if case == "few_no_nulls":
        values = [v if v is not None else "x" for v in values]
    if case == "long_tail":
        values[ROWS - 3] = "a value longer than sixteen bytes"
    if case == "all_null":
        values = [None] * ROWS
    table = pa.table({"name": pa.array(values, type=kind)})
    got = DataFrame.from_arrow(table)["name"].nunique()
    assert got == table.to_pandas()["name"].nunique()


def _group_frame(groups: int, distinct: int, text: bool) -> pd.DataFrame:
    rng = np.random.default_rng(groups + distinct)
    k = rng.integers(0, groups, ROWS).astype(float)
    k[rng.integers(0, ROWS, 300)] = np.nan
    raw = rng.integers(0, distinct, ROWS)
    if text:
        v = np.array([f"call_{x:05d}" for x in raw], dtype=object)
        v[rng.integers(0, ROWS, 300)] = None
    else:
        v = pd.array(raw, dtype="Int64")
        v[rng.integers(0, ROWS, 300)] = pd.NA
    f = pd.DataFrame({"k": pd.array(k, dtype="Int64"), "j": rng.integers(0, 3, ROWS), "v": v})
    # A group whose values are all missing counts zero.
    f.loc[f["k"] == 7, "v"] = None
    return f


@pytest.mark.parametrize("shape", [(20, 300), (50_000, 50_000)])
@pytest.mark.parametrize("text", [True, False])
@pytest.mark.parametrize("keys", [["k"], ["k", "j"]])
@pytest.mark.parametrize("sort", [False, True])
def test_group_nunique_matches_pandas(shape: tuple, text: bool, keys: list, sort: bool) -> None:
    # Few groups and values take one bit per pair; many take numbered pairs.
    p = _group_frame(shape[0], shape[1], text)
    want = p.groupby(keys, sort=sort, dropna=False)["v"].nunique()
    got = (
        DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
        .groupby(keys, sort=sort, dropna=False)["v"]
        .nunique()
        .to_pandas()
    )
    assert list(got.index) == list(want.index)
    assert got.tolist() == want.tolist()


def test_group_nunique_of_narrow_keys_joins_other_aggregates() -> None:
    # An Int32 key, a categorical key and a float column next to the text
    # one: the native counts and the other aggregates must share key types.
    rng = np.random.default_rng(9)
    p = pd.DataFrame(
        {
            "k": rng.integers(0, 40, ROWS).astype(np.int32),
            "cat": pd.Categorical(rng.choice(["a", "b", "c"], ROWS)),
            "v": np.array([f"n{x}" for x in rng.integers(0, 90, ROWS)], dtype=object),
            "w": rng.standard_normal(ROWS),
        }
    )
    p.loc[p.index[::97], "v"] = None
    f = DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
    want = p.groupby("k").agg(n=("v", "nunique"), s=("w", "count"), m=("v", "nunique"))
    got = f.groupby("k").agg(n=("v", "nunique"), s=("w", "count"), m=("v", "nunique")).to_pandas()
    assert list(got.index) == list(want.index)
    assert got["n"].tolist() == want["n"].tolist()
    assert got["m"].tolist() == want["m"].tolist()
    want = p[["k", "v", "w"]].groupby("k").nunique()
    got = f.select("k", "v", "w").groupby("k").nunique().to_pandas()
    assert got["v"].tolist() == want["v"].tolist()
    assert got["w"].tolist() == want["w"].tolist()
    want = p.groupby(["cat", "k"], observed=True)["v"].nunique()
    got = f.groupby(["cat", "k"])["v"].nunique().to_pandas()
    assert got.tolist() == want.tolist()


def test_group_nunique_of_two_columns_keeps_the_null_key_group() -> None:
    p = _group_frame(20, 300, True)
    p["u"] = p["v"].str.slice(0, 7)
    want = p[["k", "v", "u"]].groupby("k", sort=False, dropna=False).nunique()
    got = (
        DataFrame.from_arrow(pa.Table.from_pandas(p[["k", "v", "u"]], preserve_index=False))
        .groupby("k", sort=False, dropna=False)
        .nunique()
        .to_pandas()
    )
    assert list(got.index) == list(want.index)
    assert got["v"].tolist() == want["v"].tolist()
    assert got["u"].tolist() == want["u"].tolist()


@pytest.mark.parametrize("rows", [300, ROWS])
@pytest.mark.parametrize("value", ["category", "bool", "text"])
def test_group_nunique_of_other_value_kinds_matches_pandas(rows: int, value: str) -> None:
    # A small frame takes the dense numbering; a Uint32 key next to a sum
    # takes the other widening; a categorical value has null rows.
    rng = np.random.default_rng(rows)
    k = rng.integers(0, 30, rows).astype(np.uint32)
    raw = rng.integers(0, 5, rows)
    if value == "category":
        v = pd.Categorical(np.array([f"c{x}" for x in raw], dtype=object))
        v[rng.integers(0, rows, rows // 20)] = None
    elif value == "bool":
        v = pd.array(raw % 2 == 0, dtype="boolean")
        v[rng.integers(0, rows, rows // 20)] = pd.NA
    else:
        v = np.array([f"t{x}" for x in raw], dtype=object)
        v[rng.integers(0, rows, rows // 20)] = None
    p = pd.DataFrame({"k": k, "v": v, "w": rng.standard_normal(rows)})
    p.loc[p["k"] == 3, "v"] = None
    want = p.groupby("k", sort=False).agg(n=("v", "nunique"), s=("w", "sum"))
    got = (
        DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
        .groupby("k", sort=False)
        .agg(n=("v", "nunique"), s=("w", "sum"))
        .to_pandas()
    )
    assert list(got.index) == list(want.index)
    assert got["n"].tolist() == want["n"].tolist()
    np.testing.assert_allclose(got["s"].to_numpy(), want["s"].to_numpy(), rtol=1e-12)
