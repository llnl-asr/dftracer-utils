# SPDX-License-Identifier: MIT
"""A frame filtered by a Bool mask copies each flat 4- or 8-byte column
straight from the mask bits and gathers the other columns by the kept
positions. Every column must hold what pandas keeps, under the same labels."""

import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402

ROWS = 300_037  # not a whole number of 64-row words


def _table(n):
    rng = np.random.default_rng(21)
    nulls = np.zeros(n, dtype=bool)
    nulls[5::13] = True
    return pa.table(
        {
            "i64": rng.integers(-(1 << 60), 1 << 60, n),
            "i32": pa.array(rng.integers(-(1 << 30), 1 << 30, n).astype(np.int32)),
            "f64": pa.array(rng.standard_normal(n), mask=nulls),
            "i32n": pa.array(rng.integers(-1000, 1000, n).astype(np.int32), mask=nulls),
            "f32": pa.array(rng.standard_normal(n).astype(np.float32)),
            "d32": pa.array(rng.integers(0, 20000, n).astype(np.int32)).cast(pa.date32()),
            "u8": pa.array(rng.integers(0, 255, n).astype(np.uint8)),
            "b": pa.array(rng.random(n) > 0.5),
            "ts": pa.array(rng.integers(0, 1 << 40, n), pa.timestamp("us")),
            "s": pa.array([f"text_{i % 977}_{'x' * (i % 23)}" for i in range(n)]),
            "v": rng.random(n),
        }
    )


@pytest.fixture(scope="module")
def frames():
    table = _table(ROWS)
    return table, DataFrame.from_arrow(table), table.to_pandas()


@pytest.mark.parametrize(
    "name,keep",
    [
        ("half", lambda v, n: v > 0.5),
        ("sparse", lambda v, n: v > 0.999),
        ("dense", lambda v, n: v > 0.001),
        ("tail", lambda v, n: np.arange(n) >= n - 70),
        ("run", lambda v, n: (np.arange(n) >= 1000) & (np.arange(n) < 200_000)),
        ("none", lambda v, n: np.zeros(n, dtype=bool)),
        ("all", lambda v, n: np.ones(n, dtype=bool)),
    ],
)
def test_filter_keeps_what_pandas_keeps(frames, name, keep):
    table, ours, pdf = frames
    v = table["v"].to_numpy()
    mask = keep(v, ROWS)
    ours_mask = DataFrame.from_arrow(pa.table({"m": pa.array(mask)}))["m"]
    got = ours[ours_mask]
    want = pdf[mask]
    assert got.index.to_list() == want.index.tolist()
    for c in table.column_names:
        g = got[c].to_arrow()
        w = pa.Array.from_pandas(want[c]) if c != "ts" else pa.array(want[c], pa.timestamp("us"))
        assert g.equals(w.cast(g.type)), c


def test_a_mask_with_nulls_keeps_no_null_row(frames):
    table, ours, pdf = frames
    v = table["v"].to_numpy()
    raw = v > 0.4
    nulls = np.zeros(ROWS, dtype=bool)
    nulls[::7] = True
    ours_mask = DataFrame.from_arrow(pa.table({"m": pa.array(raw, mask=nulls)}))["m"]
    got = ours[ours_mask]
    keep = raw & ~nulls
    want = pdf[keep]
    assert got.index.to_list() == want.index.tolist()
    assert got["i64"].to_list() == want["i64"].tolist()
    assert got["s"].to_list() == want["s"].tolist()


def test_a_comparison_mask_on_the_frame(frames):
    table, ours, pdf = frames
    got = ours[ours["v"] > 0.5]
    want = pdf[pdf["v"] > 0.5]
    assert got.index.to_list() == want.index.tolist()
    assert got["i32"].to_list() == want["i32"].tolist()
    assert got["f64"].to_arrow().equals(pa.Array.from_pandas(want["f64"]))
