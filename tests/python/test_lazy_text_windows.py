# SPDX-License-Identifier: MIT
"""A lazy text expression over more rows than one evaluation window joins the
windows into one flat column: the same values and nulls as the eager op."""

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, col  # noqa: E402

ROWS = 200_003  # three windows and a part of a fourth


def _names(n: int) -> list:
    return [None if r % 7 == 3 else f"call_{r % 101}" + "x" * (r % 19) for r in range(n)]


@pytest.mark.parametrize("rows", [1_000, ROWS], ids=["one-window", "windows"])
def test_upper_over_windows_matches_eager(rows):
    names = _names(rows)
    f = DataFrame.from_arrow(pa.table({"name": pa.array(names, pa.string())}))
    got = f.lazy().select(col("name").str.to_uppercase().alias("n")).collect().to_arrow()
    assert got["n"].to_pylist() == [None if x is None else x.upper() for x in names]
    assert got.schema.field("n").type == pa.string()


@pytest.mark.parametrize(
    "kind,expr,fn",
    [
        (pa.int64(), lambda c: c * 3, lambda x: x * 3),
        (pa.int64(), lambda c: c * 1e-6, lambda x: x * 1e-6),
        (pa.int32(), lambda c: c + 7, lambda x: x + 7),
        (pa.float64(), lambda c: c / 2.0, lambda x: x / 2.0),
    ],
    ids=["i64-mul", "i64-scale", "i32-add", "f64-div"],
)
@pytest.mark.parametrize("nulls", ["none", "some-windows", "all-windows"])
def test_numbers_over_windows_match_python(kind, expr, fn, nulls):
    def gone(r: int) -> bool:
        if nulls == "none":
            return False
        if nulls == "some-windows":
            return 70_000 <= r < 140_000 and r % 3 == 0
        return r % 11 == 5

    vals = [None if gone(r) else r - 50_000 for r in range(ROWS)]
    if kind == pa.float64():
        vals = [None if v is None else v + 0.5 for v in vals]
    f = DataFrame.from_arrow(pa.table({"x": pa.array(vals, kind)}))
    got = f.lazy().select(expr(col("x")).alias("y")).collect().to_arrow()["y"]
    want = [None if v is None else fn(v) for v in vals]
    assert len(got) == ROWS
    assert got.null_count == sum(v is None for v in vals)
    for g, w in zip(got.to_pylist(), want):
        assert (g is None and w is None) or g == pytest.approx(w)
