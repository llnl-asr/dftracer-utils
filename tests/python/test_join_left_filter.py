# SPDX-License-Identifier: MIT
"""A join whose left rows each meet at most one right row keeps the left rows
in order: the left columns are shared when every row stays and filtered by a
mask when some leave. A key met twice gathers the rows. Each gives what pandas
gives, for number, text and nullable columns."""

import numpy as np
import pytest

pd = pytest.importorskip("pandas")
pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402

ROWS = 200_003
_PANDAS_22 = tuple(int(x) for x in pd.__version__.split(".")[:2]) >= (2, 2)


def _left() -> pa.Table:
    rng = np.random.default_rng(21)
    k = rng.integers(0, 1000, ROWS)
    nulls = np.zeros(ROWS, dtype=bool)
    nulls[::17] = True
    return pa.table(
        {
            "k": pa.array(k, pa.int64()),
            "i32": pa.array(rng.integers(-5000, 5000, ROWS), pa.int32()),
            "f": pa.array(rng.standard_normal(ROWS), mask=nulls),
            "s": pa.array([f"name_{x % 37}" for x in k]),
        }
    )


def _right(keys: np.ndarray) -> pa.Table:
    rng = np.random.default_rng(22)
    return pa.table({"k": pa.array(keys, pa.int64()), "w": rng.standard_normal(len(keys))})


def _same(got: DataFrame, want: pd.DataFrame, sort: bool) -> None:
    g = got.to_pandas()
    w = want
    if sort:
        g = g.sort_values(list(g.columns)).reset_index(drop=True)
        w = w.sort_values(list(w.columns)).reset_index(drop=True)
    assert list(g.columns) == list(w.columns)
    assert len(g) == len(w)
    for c in w.columns:
        a, b = g[c].to_numpy(), w[c].to_numpy()
        if a.dtype.kind == "f" or b.dtype.kind == "f":
            np.testing.assert_allclose(a.astype(float), b.astype(float), equal_nan=True)
        else:
            assert (a == b).all(), c


@pytest.mark.parametrize("how", ["inner", "left"])
@pytest.mark.parametrize(
    "keys",
    [np.arange(0, 1000), np.arange(0, 1000, 3), np.arange(500, 1500)],
    ids=["all", "some", "half"],
)
def test_unique_right_keys_keep_the_left_order(how, keys):
    if how == "inner" and not _PANDAS_22:
        pytest.skip("pandas before 2.2 groups an inner merge by key, not in left order")
    left, right = _left(), _right(keys)
    got = DataFrame.from_arrow(left).merge(DataFrame.from_arrow(right), on="k", how=how)
    want = left.to_pandas().merge(right.to_pandas(), on="k", how=how)
    _same(got, want, sort=False)


def test_a_key_met_twice_gathers_the_rows():
    left = _left()
    keys = np.concatenate([np.arange(0, 1000, 2), np.arange(0, 1000, 5)])
    right = _right(keys)
    got = DataFrame.from_arrow(left).merge(DataFrame.from_arrow(right), on="k", how="inner")
    want = left.to_pandas().merge(right.to_pandas(), on="k", how="inner")
    _same(got, want, sort=True)


@pytest.mark.parametrize("how", ["semi", "anti"])
def test_semi_and_anti_keep_the_left_order(how):
    left, right = _left(), _right(np.arange(0, 1000, 3))
    got = DataFrame.from_arrow(left).join(DataFrame.from_arrow(right), on="k", how=how)
    lp = left.to_pandas()
    hit = lp["k"].isin(right.to_pandas()["k"])
    want = lp[hit if how == "semi" else ~hit].reset_index(drop=True)
    _same(got, want, sort=False)


def test_a_cross_join_with_one_right_row_keeps_every_left_row():
    left = _left()
    right = pa.table({"w": [2.5]})
    got = DataFrame.from_arrow(left).join(DataFrame.from_arrow(right), how="cross")
    want = left.to_pandas().assign(w=2.5)
    _same(got, want, sort=False)


def test_kept_rows_in_one_run_give_the_run():
    # Sorted keys: the right keys meet one contiguous run of left rows.
    left = _left().sort_by("k")
    right = _right(np.arange(200, 400))
    got = DataFrame.from_arrow(left).merge(DataFrame.from_arrow(right), on="k", how="inner")
    want = left.to_pandas().merge(right.to_pandas(), on="k", how="inner")
    _same(got, want, sort=False)
