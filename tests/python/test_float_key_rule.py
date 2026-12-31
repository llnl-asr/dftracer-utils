# SPDX-License-Identifier: MIT
"""One float key rule across the engine: -0.0 is 0.0 and every NaN is one
value (as pandas and Polars key a float), in unique, nunique, merge, isin,
mode and the sets of a group."""

import gzip
import math

import pytest

pd = pytest.importorskip("pandas")

from dftracer.utils import DataFrame, Series, col  # noqa: E402

pytestmark = pytest.mark.filterwarnings("ignore::FutureWarning", "ignore::DeprecationWarning")

NAN = float("nan")
NEG_NAN = -NAN
VALUES = [0.0, -0.0, NAN, NEG_NAN, 1.0, 1.0]


def _same(a, b):
    return [("nan" if isinstance(x, float) and math.isnan(x) else x) for x in a] == [
        ("nan" if isinstance(x, float) and math.isnan(x) else x) for x in b
    ]


def test_unique_and_nunique():
    ref, got = pd.Series(VALUES), Series.from_list(VALUES)
    assert _same(got.unique(maintain_order=True).to_list(), list(ref.unique()))
    assert got.nunique() == ref.nunique(dropna=False) == 3


def test_isin_with_nan_and_signed_zero():
    ref = pd.Series(VALUES).isin([NAN, -0.0]).tolist()
    assert Series.from_list(VALUES).is_in([NAN, -0.0]).to_list() == ref


def test_mode_is_positive_zero():
    value = Series.from_list([-0.0, 0.0, -0.0, 2.0]).mode().to_list()[0]
    assert value == 0.0 and math.copysign(1.0, value) == 1.0


def test_merge_matches_zero_and_nan_keys():
    left = {"k": [0.0, NAN, 1.0], "x": [1, 2, 3]}
    right = {"k": [-0.0, NEG_NAN, 1.0], "y": [10, 20, 30]}
    ref = pd.DataFrame(left).merge(pd.DataFrame(right), on="k")
    got = DataFrame(left).join(DataFrame(right), on="k")
    assert got.num_rows == len(ref) == 3
    assert got["y"].to_list() == ref["y"].tolist()


@pytest.mark.parametrize("first", [0.0, -0.0])
@pytest.mark.parametrize("kind", ["double", "float", "halffloat"])
@pytest.mark.parametrize("how", ["eager", "lazy", "spill"])
def test_the_sets_of_a_group_hold_each_float_key_once(kind, how, first):
    np = pytest.importorskip("numpy")
    pa = pytest.importorskip("pyarrow")
    dtype = {"double": np.float64, "float": np.float32, "halffloat": np.float16}[kind]
    v = pa.array(np.array([first, -first, NAN, NEG_NAN, 1.0], dtype))
    f = DataFrame.from_arrow(pa.table({"k": [1] * 5, "v": v, "l": [[x] for x in v]}))
    source = {"eager": f, "lazy": f.lazy(), "spill": f.lazy().memory_budget(1)}[how]
    out = source.group_by("k").agg(
        n=col("v").n_unique(),
        s=col("v").set_union(typed=True),
        t=col("v").set_union(),
        l=col("l").set_union(typed=True),
        m=col("v").sample(8),
        top=col("v").approx_topk(8),
    )
    row = (out if how == "eager" else out.collect()).to_dicts()[0]
    assert row["n"] == 3
    assert sorted(row["t"].split("\x1e")) == ["0", "1", "nan"]
    for values in (row["s"], row["l"], map(float, row["m"])):
        assert sorted(map(repr, values)) == ["0.0", "1.0", "nan"]
    top = {repr(float(e["value"])): e["count"] for e in row["top"]}
    assert top == {"0.0": 2, "1.0": 1, "nan": 2}


@pytest.mark.parametrize("budget", [None, 1])
def test_a_zero_of_a_long_group_is_shown_without_its_sign(budget):
    rows = 200_000
    keys = [i % 3 for i in range(rows)]
    # The groups 0 and 2 start with -0.0 and the group 1 with 0.0.
    values = [(-0.0 if k != 1 else 0.0) if i < 3 else (i % 2 - 1) * 0.0 for i, k in enumerate(keys)]
    f = DataFrame({"k": keys, "v": values}).lazy()
    f = f if budget is None else f.memory_budget(budget)
    v = col("v")
    out = f.group_by("k").agg(n=v.n_unique(), s=v.set_union(typed=True), m=v.sample(4))
    got = out.collect().sort("k").to_dicts()
    assert [r["n"] for r in got] == [1, 1, 1]
    for name in ("s", "m"):
        assert [list(map(repr, map(float, r[name]))) for r in got] == [["0.0"]] * 3


@pytest.mark.parametrize("how", ["viewer", "lazy", "eager", "parts"])
def test_the_zeros_of_a_trace_are_one_value(tmp_path, how):
    from dftracer.utils.trace import TraceViewer

    for part in range(2):
        with gzip.open(tmp_path / f"{part}.pfw.gz", "wt") as f:
            for i, x in enumerate(["-0.0", "0.0", "-0e0", "0.0", "1.5"]):
                # `x` is a float in each event and `y` holds JSON.
                y = '"a"' if i == 4 else x
                f.write(
                    f'{{"id":{i},"name":"n","cat":"c","pid":{part},"tid":1,"ts":{i},"dur":1,'
                    f'"ph":"X","args":{{"x":{x},"y":{y}}}}}\n'
                )
    x, y = col("args.x"), col("args.y")
    viewer = TraceViewer(str(tmp_path))
    if how == "viewer":
        (row,) = viewer.group_by("name").agg(x.set_union(), y.set_union()).collect().to_dicts()
        cells = sorted(sorted(str(v).split("\x1e")) for k, v in row.items() if k != "name")
        assert cells == [['"a"', "0"], ["0", "1.5"]]
        return
    rows = viewer.lazy().select("name", "args.x", "args.y")
    if how == "parts":
        rows = rows.memory_budget(1)
    source = rows.collect() if how == "eager" else rows
    out = source.group_by("name").agg(
        n=x.n_unique(), m=y.n_unique(), s=x.set_union(), t=y.set_union(), k=x.approx_topk(8)
    )
    (row,) = (out if how == "eager" else out.collect()).to_dicts()
    assert (row["n"], row["s"]) == (2, "0\x1e1.5")
    assert (row["m"], row["t"]) == (2, '"a"\x1e0')
    assert {float(e["value"]): e["count"] for e in row["k"]} == {0.0: 8, 1.5: 2}
    assert math.copysign(1.0, min(float(e["value"]) for e in row["k"])) == 1.0
    counts = source.group_by("name").nunique()
    assert (counts if how == "eager" else counts.collect()).to_dicts()[0]["args.x"] == 2


def test_the_zero_texts_of_a_text_column_stay_apart():
    v = col("v")
    f = DataFrame({"k": [1] * 4, "v": ["0", "-0", "0.0", "-0.0"]})
    (row,) = f.group_by("k").agg(n=v.n_unique(), s=v.set_union(typed=True)).to_dicts()
    assert row["n"] == 4 and row["s"] == ["-0", "-0.0", "0", "0.0"]
