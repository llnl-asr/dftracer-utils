# SPDX-License-Identifier: MIT
"""DaskFrame: map, combine, shuffle, join and seams, in process and on a cluster.

Every test runs twice: with no client (in memory) and on a LocalCluster of four
worker processes. Each compares with the same operation on the concatenated frame,
so the two modes are also equal to each other.
"""

import inspect
import math
import random
import statistics
import sys

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("distributed")
cloudpickle = pytest.importorskip("cloudpickle")

from dftracer.utils import DataFrame, DType, Series, col  # noqa: E402
from dftracer.utils.dask import DaskFrame as ExportedDaskFrame  # noqa: E402
from dftracer.utils.dask import _frame  # noqa: E402
from dftracer.utils.dask._frame import (  # noqa: E402
    DaskFrame,
    _combine,
    _finish,
    _halves,
    _join,
    _mean,
    _partial,
)
from dftracer.utils.errors import DFTUtilsValueError  # noqa: E402

# Workers are spawned processes that cannot import this module; ship its functions by value.
cloudpickle.register_pickle_by_value(sys.modules[__name__])


@pytest.fixture(scope="module")
def cluster():
    from dask.distributed import Client, LocalCluster

    lc = LocalCluster(
        n_workers=4,
        threads_per_worker=1,
        processes=True,
        silence_logs=40,
        dashboard_address=None,
    )
    client = Client(lc)
    yield client
    client.close()
    lc.close()


@pytest.fixture(params=["local", "cluster"])
def client(request):
    return None if request.param == "local" else request.getfixturevalue("cluster")


def sorted_pd(frame, keys):
    return frame.to_pandas().sort_values(keys).reset_index(drop=True)


def assert_same(a, b, keys, rtol=None):
    x, y = sorted_pd(a, keys), sorted_pd(b, keys)
    assert list(x.columns) == list(y.columns)
    if rtol is None:
        pd.testing.assert_frame_equal(x, y, check_dtype=False, check_exact=True)
    else:
        pd.testing.assert_frame_equal(x, y, check_dtype=False, rtol=rtol, atol=0)


def make_events(seed, n=1_000_000):
    r = np.random.default_rng(seed)
    return DataFrame.from_pandas(
        pd.DataFrame(
            {
                "name": r.choice(["read", "write", "open", "close"], n),
                "pid": r.integers(0, 64, n),
                "dur": r.integers(1, 10_000, n),
            }
        )
    )


def make_keyed(seed, n=400_000, keys=200_000):
    r = np.random.default_rng(seed)
    return DataFrame.from_pandas(
        pd.DataFrame(
            {
                "k": r.integers(0, keys, n),
                "x": r.integers(0, 1000, n),
                "y": r.integers(0, 50, n),
                "s": r.choice([f"s{i}" for i in range(20)], n),
            }
        )
    )


def make_small(seed, n=1000):
    r = np.random.default_rng(seed)
    return DataFrame.from_pandas(
        pd.DataFrame({"a": r.integers(0, 10, n), "x": r.integers(0, 100, n)})
    )


def make_series(seed):
    return DataFrame.from_pandas(
        pd.DataFrame({"x": np.random.default_rng(seed).normal(0, 1, 1000)})
    )


def per_group_exact(frame):
    g = frame.group_by("k")
    out = g.agg(nu=col("y").distinct(), n=col("x").count()).to_pandas().set_index("k")
    out["med"] = g.quantile(0.5).to_pandas().set_index("k")["x"]
    out["p90"] = g.quantile(0.9).to_pandas().set_index("k")["x"]
    return DataFrame.from_pandas(out.reset_index())


def per_group_sets(frame):
    return frame.group_by("k").agg(u=col("s").set_union())


def test_exported_from_dask_module():
    assert ExportedDaskFrame is DaskFrame


@pytest.mark.valgrind
def test_map_partitions_adds_a_column(client):
    f = DaskFrame.from_function(make_small, range(4), client)
    out = f.map_partitions(lambda p: p.with_columns(y=col("x") * 2))
    whole = f.to_frame().with_columns(y=col("x") * 2)
    pd.testing.assert_frame_equal(out.to_frame().to_pandas(), whole.to_pandas(), check_dtype=False)
    f.close()


def test_agg_partials_equal_the_whole(client):
    f = DaskFrame.from_function(make_events, range(4), client)
    keys = ["name", "pid"]
    got = f.group_by(keys).agg(
        n=col("dur").count(),
        s=col("dur").sum(),
        lo=col("dur").min(),
        hi=col("dur").max(),
        sq=col("dur").sumsq(),
    )
    whole = (
        f.to_frame()
        .group_by(keys)
        .agg(
            n=col("dur").count(),
            s=col("dur").sum(),
            lo=col("dur").min(),
            hi=col("dur").max(),
            sq=col("dur").sumsq(),
        )
    )
    # Counts, sums, min and max are exact. The sum of squares is rebuilt from the
    # central moments (n * mean^2 + M2), so it matches the whole frame to rounding
    # (about 1e-15 relative), not bit for bit as the raw sum of small integers did.
    exact = [*keys, "n", "s", "lo", "hi"]
    assert_same(got.to_frame().select(*exact), whole.select(*exact), keys)
    assert_same(got.to_frame().select(*keys, "sq"), whole.select(*keys, "sq"), keys, rtol=1e-12)
    f.close()


def test_agg_mean_var_std_from_partials(client):
    f = DaskFrame.from_function(make_events, range(4), client)
    got = f.group_by("name").agg(m=("dur", "mean"), v=("dur", "var"), sd=("dur", "std"))
    whole = (
        f.to_frame()
        .group_by("name")
        .agg(m=col("dur").mean(), v=col("dur").var(), sd=col("dur").std())
    )
    assert_same(got.to_frame(), whole, ["name"], rtol=1e-9)
    f.close()


def test_agg_refuses_a_non_combining_aggregate(client):
    f = DaskFrame.from_function(make_small, range(2), client)
    with pytest.raises(ValueError, match=r"median.*shuffle"):
        f.group_by("a").agg(m=("x", "median"))
    with pytest.raises(ValueError, match="shuffle"):
        f.group_by("a").agg(q=col("x").quantile(0.5))
    f.close()


@pytest.mark.valgrind
def test_reduce_is_a_tree(client):
    f = DaskFrame.from_function(make_small, range(5), client)
    assert f.reduce(len, sum, split_every=2) == 5000
    assert f.reduce(len, sum) == 5000
    one = DaskFrame.from_function(make_small, [0], client)
    assert one.reduce(len, sum) == 1000
    with pytest.raises(ValueError):
        f.reduce(len, sum, split_every=1)
    f.close()


def test_shuffle_puts_each_key_in_one_partition(client):
    f = DaskFrame.from_function(make_keyed, range(8), client)
    s = f.shuffle("k", 8)
    parts = s._gather(s._parts)
    assert sum(len(p) for p in parts) == 3_200_000
    keysets = [set(p.to_pandas()["k"]) for p in parts]
    assert sum(len(a & b) for i, a in enumerate(keysets) for b in keysets[i + 1 :]) == 0
    sizes = [len(p) for p in parts]
    assert (max(sizes) - min(sizes)) / min(sizes) < 0.02
    f.close()


def test_exact_per_group_operations_after_a_shuffle(client):
    f = DaskFrame.from_function(make_keyed, range(8), client)
    got = f.shuffle("k", 8).map_partitions(per_group_exact).to_frame()
    whole = per_group_exact(f.to_frame())
    x, y = sorted_pd(got, ["k"]), sorted_pd(whole, ["k"])
    assert len(x) == len(y) == len(set(f.to_frame().to_pandas()["k"]))
    assert (x["med"] == y["med"]).all() and (x["n"] == y["n"]).all() and (x["nu"] == y["nu"]).all()
    assert np.abs(x["p90"].values - y["p90"].values).max() <= 1e-9
    f.close()


def test_set_union_after_a_shuffle(client):
    f = DaskFrame.from_function(make_keyed, range(4), client)
    got = sorted_pd(f.shuffle("k", 4).map_partitions(per_group_sets).to_frame(), ["k"])
    whole = sorted_pd(per_group_sets(f.to_frame()), ["k"])
    assert len(got) == len(whole)
    assert all(set(a.split("\x1e")) == set(b.split("\x1e")) for a, b in zip(got["u"], whole["u"]))
    f.close()


CHUNKED = 5


def make_nullable(seed, n=50_000):
    r = np.random.default_rng(seed)
    missing = r.random(n) < 0.1
    return DataFrame.from_pandas(
        pd.DataFrame(
            {
                "k": r.integers(0, 5_000, n),
                "x": pd.arrays.IntegerArray(r.integers(0, 1000, n), missing),
                "f": pd.arrays.FloatingArray(r.random(n), missing),
                "s": pd.array(
                    np.where(missing, None, r.choice([f"s{i}" for i in range(50)], n)),
                    dtype="string",
                ),
            }
        )
    )


def same_on_joined(part):
    """Results on the shuffled partition equal those on its rows joined into one buffer."""
    joined = DataFrame.from_pandas(part.to_pandas())
    assert_same(part, joined, ["k", "x", "f", "s"])
    assert_same(
        part.group_by("k").agg(n=col("x").count(), t=col("f").sum(), u=col("s").count()),
        joined.group_by("k").agg(n=col("x").count(), t=col("f").sum(), u=col("s").count()),
        ["k"],
        rtol=1e-12,
    )
    assert_same(
        part.filter(part["x"] > 500), joined.filter(joined["x"] > 500), ["k", "x", "f", "s"]
    )
    pd.testing.assert_frame_equal(
        part.sort_values(["k", "x", "f", "s"]).to_pandas(),
        joined.sort_values(["k", "x", "f", "s"]).to_pandas(),
    )


@pytest.mark.parametrize("stages", [1, 2])
def test_shuffled_partitions_equal_their_joined_rows(client, stages):
    f = DaskFrame.from_function(make_nullable, range(8), client)
    s = f.shuffle("k", 8, stages=stages)
    parts = s._gather(s._parts)
    assert sum(len(p) for p in parts) == 400_000
    for p in parts:
        same_on_joined(p)
    s.close()
    f.close()


@pytest.mark.parametrize("stages", [1, 2])
def test_shuffle_keeps_the_pieces_as_chunks(stages):
    f = DaskFrame.from_function(make_nullable, range(8))
    s = f.shuffle("k", 8, stages=stages)
    for p in s._parts:
        assert all(p[c].encoding == CHUNKED for c in p.columns)
    whole = f.to_frame()
    assert all(whole[c].encoding == CHUNKED for c in whole.columns)


def test_shuffle_concat_keeps_the_columns_of_an_empty_output_with_a_list_column(client):
    keys = ["g", "p"]
    native = DataFrame.from_dict(
        {"g": ["a", "a", "b"], "p": ["x", "y", "y"], "col": [[1], [2], [3]]}
    )
    f = DaskFrame.from_frames([native.slice(0, 2), native.slice(2, 1)], client)
    parts = f.shuffle(keys, 4)
    outs = parts._gather(parts._parts)
    assert any(len(p) == 0 for p in outs)
    assert all(p.columns == ["g", "p", "col"] for p in outs)
    grouped = parts.map_partitions(lambda p: p.group_by(keys).agg(n=col("col").count()))
    assert sorted_pd(grouped.to_frame(), keys)["n"].tolist() == [1, 1, 1]
    parts.close()
    f.close()


def test_shuffle_concat_keeps_row_labels(client):
    def labelled(seed):
        frame = make_small(seed).to_pandas()
        frame.index = pd.Index(np.arange(len(frame)) + seed * 10_000, name="row")
        return DataFrame.from_pandas(frame)

    f = DaskFrame.from_function(labelled, range(4), client)
    got = f.shuffle("a", 4).to_frame().to_pandas().sort_index()
    want = pd.concat([labelled(i).to_pandas() for i in range(4)]).sort_index()
    pd.testing.assert_frame_equal(got, want, check_dtype=False)
    f.close()


def make_dim(_):
    r = np.random.default_rng(99)
    return DataFrame.from_pandas(
        pd.DataFrame({"k": np.arange(100_000), "w": r.integers(0, 10, 100_000)})
    )


def make_fact(seed):
    r = np.random.default_rng(seed)
    return DataFrame.from_pandas(
        pd.DataFrame({"k": r.integers(0, 100_000, 300_000), "v": r.integers(0, 100, 300_000)})
    )


@pytest.mark.parametrize("strategy", ["broadcast", "shuffle"])
def test_join_equals_the_single_frame_join(client, strategy):
    fact = DaskFrame.from_function(make_fact, range(8), client)
    dim = DaskFrame.from_function(make_dim, [0], client)
    got = fact.join(dim, on="k", strategy=strategy).to_frame()
    whole = fact.to_frame().join(dim.to_frame(), on="k")
    assert len(got) == len(whole) == 2_400_000
    gp, wp = got.to_pandas(), whole.to_pandas()
    assert int((gp.v * gp.w).sum()) == int((wp.v * wp.w).sum())
    fact.close()


@pytest.mark.valgrind
@pytest.mark.parametrize("strategy", ["broadcast", "shuffle"])
def test_left_join_keeps_unmatched_rows(client, strategy):
    left = DaskFrame.from_function(make_small, range(3), client)
    right = DataFrame.from_pandas(pd.DataFrame({"a": [0, 1, 2], "tag": ["p", "q", "r"]}))
    got = left.join(right, on="a", how="left", strategy=strategy).to_frame()
    whole = left.to_frame().join(right, on="a", how="left")
    assert len(got) == len(whole) == 3000
    assert (
        int(got.to_pandas()["tag"].isna().sum()) == int(whole.to_pandas()["tag"].isna().sum()) > 0
    )
    left.close()


def test_broadcast_rejects_a_kind_it_cannot_do():
    left = DaskFrame.from_function(make_small, range(2))
    with pytest.raises(ValueError, match="shuffle"):
        left.join(make_small(0), on="a", how="outer", strategy="broadcast")


def roll(frame):
    return frame.with_column("r", frame["x"].rolling(5).mean())


def diff1(frame):
    return frame.with_column("r", frame["x"].diff())


def shift1(frame):
    return frame.with_column("r", frame["x"].shift(1))


@pytest.mark.valgrind
@pytest.mark.parametrize(("fn", "k"), [(roll, 4), (diff1, 1), (shift1, 1)])
def test_overlap_makes_seams_exact(client, fn, k):
    f = DaskFrame.from_function(make_series, [1, 2], client)
    whole = fn(f.to_frame()).to_pandas()["r"].fillna(-1e9).values
    fixed = f.map_partitions(fn, overlap=k).to_pandas()["r"].fillna(-1e9).values
    naive = f.map_partitions(fn).to_pandas()["r"].fillna(-1e9).values
    # the first partition has no previous one, so its leading nulls are real in both
    assert np.allclose(fixed[:1000], whole[:1000]) and np.allclose(fixed, whole)
    assert not np.allclose(naive, whole)
    f.close()


def boom(_frame):
    raise ValueError("bad row")


def test_a_worker_error_reaches_the_caller(client):
    f = DaskFrame.from_function(make_small, range(2), client)
    with pytest.raises(ValueError, match="bad row"):
        f.map_partitions(boom).to_frame()
    f.close()


@pytest.mark.valgrind
def test_an_empty_partition_keeps_its_types(client):
    low = DataFrame.from_pandas(pd.DataFrame({"a": [1, 2], "x": [10, 20]}))
    high = DataFrame.from_pandas(pd.DataFrame({"a": [7, 8, 8], "x": [30, 40, 50]}))
    f = DaskFrame.from_frames([low, high], client)
    out = f.map_partitions(lambda p: p.filter(col("a") >= 5))  # the first partition is now empty
    parts = out._gather(out._parts)
    assert [len(p) for p in parts] == [0, 3]
    assert out.to_frame().dtypes == high.dtypes
    got = out.group_by("a").agg(n=col("x").count(), s=col("x").sum()).to_frame()
    assert sorted_pd(got, ["a"]).to_dict("list") == {"a": [7, 8], "n": [1, 2], "s": [30, 90]}
    f.close()


def test_close_releases_the_partitions(client):
    f = DaskFrame.from_function(make_small, range(2), client)
    f.close()
    assert f.npartitions == 0
    with pytest.raises(ValueError):
        f.to_frame()


def test_scattered_frames_shuffle_and_broadcast_join_on_a_cluster(cluster):
    parts = [make_nullable(i, 20_000) for i in range(8)]
    dim = DataFrame.from_pandas(pd.DataFrame({"k": np.arange(5_000), "w": np.arange(5_000) % 7}))
    want = DaskFrame.from_frames(parts).shuffle("k").join(dim, on="k", strategy="broadcast")
    dist = DaskFrame.from_frames(parts, cluster)
    got = dist.shuffle("k").join(dim, on="k", strategy="broadcast")
    assert got.npartitions == 8
    assert_same(got.to_frame(), want.to_frame(), ["k", "x", "f", "s"])
    got.close()
    dist.close()


def test_both_modes_agree(cluster):
    local = DaskFrame.from_function(make_events, range(2))
    dist = DaskFrame.from_function(make_events, range(2), cluster)
    a = local.group_by("name").agg(s=col("dur").sum(), v=("dur", "var")).to_frame()
    b = dist.group_by("name").agg(s=col("dur").sum(), v=("dur", "var")).to_frame()
    assert_same(a, b, ["name"], rtol=1e-12)
    dist.close()


def _two_pass_var(values):
    """The corrected two-pass sample variance of a float array (the reference)."""
    import math

    v = np.asarray(values, dtype=np.float64)
    n = len(v)
    d = v - math.fsum(v) / n
    s1, s2 = d.sum(), (d * d).sum()
    return (s2 - s1 * (s1 / n)) / (n - 1)


@pytest.mark.parametrize("offset", [1e9, 1e12])
def test_agg_var_std_are_accurate_with_a_large_offset(client, offset):
    # Two groups at the offset, split over uneven partitions: a single value, an empty
    # partition and a partition that holds only one of the groups. The merge of
    # (n, mean, M2) must equal the one-pass value to a relative 1e-9 on any partitioning.
    rng = np.random.default_rng(12)
    n = 400_000
    g = rng.integers(0, 2, n)
    x = offset + rng.normal(0.0, 1.0, n)
    cuts = [0, 1, 50_000, 50_001, 180_000, 399_999, n]

    def part(a, b):
        return DataFrame.from_dict({"g": g[a:b].tolist(), "x": x[a:b].tolist()})

    parts = [part(a, b) for a, b in zip(cuts, cuts[1:])]
    parts.append(parts[0].head(0))
    f = DaskFrame.from_frames(parts, client)
    out = (
        f.group_by("g").agg(v=("x", "var"), sd=("x", "std")).to_frame().to_pandas().sort_values("g")
    )
    for row in out.itertuples():
        want = _two_pass_var(x[g == row.g])
        assert abs(row.v - want) / want < 1e-9
        assert abs(row.sd - want**0.5) / want**0.5 < 1e-9
    f.close()


@pytest.mark.valgrind
def test_agg_var_of_a_group_with_one_value_is_null(client):
    f = DaskFrame.from_frames(
        [
            DataFrame.from_dict({"g": ["a", "b", "b"], "x": [5.0, 1.0, 3.0]}),
            DataFrame.from_dict({"g": ["b"], "x": [2.0]}),
        ],
        client,
    )
    out = (
        f.group_by("g")
        .agg(v=("x", "var"))
        .to_frame()
        .to_pandas()
        .sort_values("g")
        .reset_index(drop=True)
    )
    assert pd.isna(out["v"][0]) and out["v"][1] == pytest.approx(1.0)  # b: 1, 3, 2
    f.close()


# ---------------------------------------------------------------------------
# distributed-frame-extensions: join kinds, forward overlap, exact aggregates,
# a two-stage shuffle, the nulls_equal pass-through and near-constant variance.
# ---------------------------------------------------------------------------


def make_left(i):
    """Keys i*1000 .. i*1000 + 999: three of these cover keys 0 .. 2999."""
    return DataFrame.from_pandas(
        pd.DataFrame({"k": np.arange(i * 1000, (i + 1) * 1000), "a": np.arange(1000) + i * 1000})
    )


def make_table():
    """Keys 1500 .. 4499, so 1500 keys match the left side and 1500 are only here."""
    return DataFrame.from_pandas(pd.DataFrame({"k": np.arange(1500, 4500), "b": np.arange(3000)}))


def count_submits(monkeypatch):
    """Count every task a DaskFrame submits (in process, one ``_submit`` call is one task)."""
    calls = []
    orig = DaskFrame._submit

    def counting(self, fn, *args):
        calls.append(fn)
        return orig(self, fn, *args)

    monkeypatch.setattr(DaskFrame, "_submit", counting)
    return calls


@pytest.mark.parametrize("how", ["inner", "left", "right", "outer"])
def test_shuffle_join_kinds_equal_the_single_frame_join(client, how):
    left = DaskFrame.from_function(make_left, range(3), client)
    table = make_table()
    got = left.join(table, on="k", how=how, strategy="shuffle").to_frame()
    want = left.to_frame().join(table, on="k", how=how)
    assert_same(got, want, ["k"])
    left.close()


def test_outer_join_keeps_unmatched_rows_of_both_sides(client):
    left = DaskFrame.from_function(make_left, range(3), client)
    got = left.join(make_table(), on="k", how="outer", strategy="shuffle").to_frame().to_pandas()
    assert sorted(got["k"]) == list(range(4500))
    assert int(got["a"].isna().sum()) == 1500 and int(got["b"].isna().sum()) == 1500
    left.close()


@pytest.mark.parametrize("how", ["right", "outer"])
def test_auto_strategy_picks_the_shuffle_for_right_and_outer(client, how):
    left = DaskFrame.from_function(make_left, range(3), client)
    table = make_table()
    for other in (table, DaskFrame.from_frames([table], client)):
        got = left.join(other, on="k", how=how).to_frame()
        assert_same(got, left.to_frame().join(table, on="k", how=how), ["k"])
    left.close()


@pytest.mark.parametrize("how", ["right", "outer"])
def test_broadcast_refuses_right_and_outer_before_any_task(monkeypatch, how):
    left = DaskFrame.from_function(make_left, range(2))
    calls = count_submits(monkeypatch)
    with pytest.raises(ValueError, match=r"unmatched.*strategy='shuffle'"):
        left.join(make_table(), on="k", how=how, strategy="broadcast")
    assert calls == []


def lead2(frame):
    return frame.with_column("r", frame["x"].shift(-2))


def centered5(frame):
    x = frame["x"]
    return frame.with_column("r", (x.shift(2) + x.shift(1) + x + x.shift(-1) + x.shift(-2)) / 5)


def three_series_parts(client):
    rng = np.random.default_rng(7)
    parts = [DataFrame.from_pandas(pd.DataFrame({"x": rng.normal(0, 1, 500)})) for _ in range(3)]
    return DaskFrame.from_frames(parts, client)


@pytest.mark.valgrind
def test_overlap_next_makes_a_lead_exact_across_seams(client):
    f = three_series_parts(client)
    want = lead2(f.to_frame()).to_pandas()
    got = f.map_partitions(lead2, overlap_next=2).to_frame().to_pandas()
    pd.testing.assert_frame_equal(got, want)
    # Without the overlap the last two rows of the first two partitions are wrong (null).
    plain = f.map_partitions(lead2).to_frame().to_pandas()
    assert not plain.equals(want)
    f.close()


def test_overlap_next_with_overlap_gives_a_centered_window(client):
    f = three_series_parts(client)
    want = centered5(f.to_frame()).to_pandas()
    got = f.map_partitions(centered5, overlap=2, overlap_next=2).to_frame().to_pandas()
    pd.testing.assert_frame_equal(got, want)
    f.close()


def test_overlap_rejects_a_negative_size():
    f = DaskFrame.from_frames([make_small(0)])
    with pytest.raises(ValueError, match="0 or more"):
        f.map_partitions(lambda x: x, overlap_next=-1)


def exact_want(whole):
    g = whole.group_by("k")
    out = g.agg(tot=col("x").sum()).to_pandas().set_index("k")
    out["med"] = g.quantile(0.5).to_pandas().set_index("k")["x"]
    out["p90"] = g.quantile(0.9).to_pandas().set_index("k")["x"]
    nu = whole.select("k", "y").drop_duplicates().group_by("k").agg(nu=col("y").count())
    out["nu"] = nu.to_pandas().set_index("k")["nu"]
    return out.reset_index().sort_values("k").reset_index(drop=True)


def test_exact_agg_runs_median_quantile_nunique_and_sum_in_one_call(client):
    f = DaskFrame.from_function(make_keyed, range(8), client)
    got = (
        f.group_by("k")
        .agg(
            exact=True,
            med=("x", "median"),
            p90=("x", "quantile", 0.9),
            nu=("y", "nunique"),
            tot=col("x").sum(),
        )
        .to_frame()
        .to_pandas()
        .sort_values("k")
        .reset_index(drop=True)
    )
    want = exact_want(f.to_frame())
    assert len(got) == len(want) == len(set(want["k"]))
    for c in ("med", "p90", "tot"):
        assert np.abs(got[c].to_numpy(float) - want[c].to_numpy(float)).max() <= 1e-9
    assert (got["nu"].to_numpy() == want["nu"].to_numpy()).all()
    f.close()


def test_exact_agg_accepts_a_quantile_agg_and_stays_partitioned(client):
    f = DaskFrame.from_function(make_keyed, range(3), client)
    for interp in ("nearest", "lower", "higher", "midpoint", "linear"):
        out = f.group_by("k").agg(exact=True, q=col("x").quantile(0.3, interp))
        assert out.npartitions == f.npartitions
        got = out.to_frame().to_pandas().sort_values("k").reset_index(drop=True)
        want = f.to_frame().group_by("k").quantile(0.3, interp).to_pandas().sort_values("k")
        assert np.abs(got["q"].to_numpy(float) - want["x"].to_numpy(float)).max() <= 1e-9
    f.close()


@pytest.mark.valgrind
def test_exact_agg_set_union_equals_the_whole(client):
    f = DaskFrame.from_function(lambda i: make_keyed(i, 20_000, 500), range(4), client)
    got = f.group_by("k").agg(exact=True, u=("s", "set_union")).to_frame().to_pandas()
    want = f.to_frame().group_by("k").agg(u=col("s").set_union()).to_pandas()
    a = {r.k: set(r.u.split("\x1e")) for r in got.itertuples()}
    b = {r.k: set(r.u.split("\x1e")) for r in want.itertuples()}
    assert a == b
    f.close()


def test_agg_without_exact_is_still_refused_and_says_how():
    f = DaskFrame.from_function(make_small, range(2))
    with pytest.raises(ValueError, match=r"median.*shuffle.*exact=True"):
        f.group_by("a").agg(m=("x", "median"))
    with pytest.raises(ValueError, match="needs its level"):
        f.group_by("a").agg(exact=True, q=("x", "quantile"))


def keyed_small(i):
    r = np.random.default_rng(i)
    return DataFrame.from_pandas(
        pd.DataFrame({"k": r.integers(0, 5000, 200), "v": r.integers(0, 100, 200)})
    )


def sorted_rows(frame):
    pdf = frame.to_pandas()
    return pdf.sort_values(list(pdf.columns)).reset_index(drop=True)


@pytest.mark.parametrize("m", [64, 128])
def test_two_stage_shuffle_equals_one_stage_with_fewer_tasks(monkeypatch, m):
    f = DaskFrame.from_frames([keyed_small(i) for i in range(m)])
    calls = count_submits(monkeypatch)
    one = f.shuffle("k", m, stages=1)
    tasks_one = len(calls)
    calls.clear()
    two = f.shuffle("k", m, stages=2)
    tasks_two = len(calls)
    calls.clear()
    auto = f.shuffle("k", m)  # m * m is above the threshold: two stages
    assert len(calls) == tasks_two < tasks_one
    assert tasks_one == m + m * m + m
    for a, b, c in zip(one._parts, two._parts, auto._parts):
        pd.testing.assert_frame_equal(sorted_rows(a), sorted_rows(b))
        pd.testing.assert_frame_equal(sorted_rows(b), sorted_rows(c))
    assert sum(len(p) for p in two._parts) == 200 * m
    print(f"shuffle {m}x{m}: one stage {tasks_one} tasks, two stages {tasks_two} tasks")


def test_small_shuffles_stay_one_stage(monkeypatch):
    f = DaskFrame.from_frames([keyed_small(i) for i in range(8)])
    calls = count_submits(monkeypatch)
    f.shuffle("k", 8)
    assert len(calls) == 8 + 8 * 8 + 8  # 64 splits: below the threshold


def test_two_stage_shuffle_on_a_cluster_equals_in_process(cluster):
    parts = [keyed_small(i) for i in range(64)]
    local = DaskFrame.from_frames(parts).shuffle("k", 64, stages=2)
    dist = DaskFrame.from_frames(parts, cluster).shuffle("k", 64, stages=2)
    for a, b in zip(local._parts, dist._gather(dist._parts)):
        pd.testing.assert_frame_equal(sorted_rows(a), sorted_rows(b))
    dist.close()


def test_join_of_a_one_stage_side_with_a_two_stage_side_is_correct(client):
    left = DaskFrame.from_function(keyed_small, range(16), client)
    right = DaskFrame.from_function(lambda i: keyed_small(100 + i).select("k"), range(16), client)
    a = left.shuffle("k", 8, stages=1)
    b = right.shuffle("k", 8, stages=2)
    got = a._like([a._submit(_join, x, y, "k", "inner", {}) for x, y in zip(a._parts, b._parts)])
    want = left.to_frame().join(right.to_frame(), on="k", how="inner")
    pd.testing.assert_frame_equal(sorted_rows(got.to_frame()), sorted_rows(want))
    left.close()
    right.close()


def test_stages_must_be_one_or_two_and_two_needs_four_outputs():
    f = DaskFrame.from_frames([keyed_small(0), keyed_small(1)])
    with pytest.raises(ValueError, match="1 or 2"):
        f.shuffle("k", 4, stages=3)
    with pytest.raises(ValueError, match="at least 4"):
        f.shuffle("k", 3, stages=2)


HAS_NULLS_EQUAL = "nulls_equal" in inspect.signature(DataFrame.join).parameters


@pytest.mark.skipif(HAS_NULLS_EQUAL, reason="the engine's join has the nulls_equal option")
def test_nulls_equal_without_the_engine_option_raises_before_any_task(monkeypatch):
    left = DaskFrame.from_function(make_left, range(2))
    calls = count_submits(monkeypatch)
    with pytest.raises(NotImplementedError, match="nulls_equal"):
        left.join(make_table(), on="k", nulls_equal=True)
    assert calls == []


def make_null_keys(i):
    keys = ["a", None, "b", None, "c"] if i == 0 else ["b", None, "d"]
    return DataFrame.from_dict({"k": keys, "v": list(range(len(keys)))})


@pytest.mark.skipif(
    not HAS_NULLS_EQUAL,
    reason="DataFrame.join has no nulls_equal option yet (change join-null-keys)",
)
@pytest.mark.parametrize("strategy", ["broadcast", "shuffle"])
@pytest.mark.parametrize("nulls_equal", [True, False])
def test_nulls_equal_is_passed_to_the_engine_join(client, strategy, nulls_equal):
    left = DaskFrame.from_function(make_null_keys, range(2), client)
    right = DataFrame.from_dict({"k": ["b", None, "z"], "w": [1, 2, 3]})
    got = left.join(right, on="k", how="inner", strategy=strategy, nulls_equal=nulls_equal)
    want = left.to_frame().join(right, on="k", how="inner", nulls_equal=nulls_equal)  # type: ignore
    assert_same(got.to_frame(), want, ["v", "w"])
    left.close()


def test_agg_std_var_of_near_constant_data_across_four_partitions_near_constant(client):
    # 1e9 + N(0, 1): the spread is a billionth of the mean. A sum-of-squares merge gives NaN or
    # garbage here; the (n, mean, M2) merge stays within a relative 1e-9 of the two-pass value.
    rng = np.random.default_rng(0)
    x = 1e9 + rng.normal(0.0, 1.0, 4_000_000)
    parts = [
        DataFrame.from_dict(
            {"g": ["a"] * 1_000_000, "x": x[i * 1_000_000 : (i + 1) * 1_000_000].tolist()}
        )
        for i in range(4)
    ]
    f = DaskFrame.from_frames(parts, client)
    out = f.group_by("g").agg(v=("x", "var"), sd=("x", "std")).to_frame().to_pandas()
    want = _two_pass_var(x)
    assert not np.isnan(out["v"][0]) and not np.isnan(out["sd"][0])
    assert abs(out["v"][0] - want) / want < 1e-9
    assert abs(out["sd"][0] - want**0.5) / want**0.5 < 1e-9
    f.close()


# ---- a frame with no partitions is refused by name


def _empty():
    return DaskFrame.from_frames([])


def _one():
    return DaskFrame.from_frames([DataFrame.from_dict({"k": [1, 2], "v": [3, 4]})])


@pytest.mark.parametrize(
    "name, call",
    [
        ("reduce", lambda e: e.reduce(lambda f: f, lambda a: a[0])),
        ("group_by().agg", lambda e: e.group_by("k").agg(s=("v", "sum"))),
        ("shuffle", lambda e: e.shuffle(["k"], 2)),
        ("join", lambda e: e.join(_one(), on="k")),
        ("map_partitions", lambda e: e.map_partitions(lambda f: f)),
    ],
)
def test_no_partitions_is_refused_by_name(name, call):
    with pytest.raises(ValueError, match=name.replace("(", r"\(").replace(")", r"\)")) as e:
        call(_empty())
    assert "no partitions" in str(e.value)


def test_no_partitions_join_other_side_is_refused():
    with pytest.raises(ValueError, match="join") as e:
        _one().join(_empty(), on="k")
    assert "no partitions" in str(e.value)


def test_no_partitions_npartitions_and_close():
    e = _empty()
    assert e.npartitions == 0
    e.close()


@pytest.mark.parametrize("use_client", [False, True])
def test_to_frame_widens_partitions_whose_types_differ_as_concat_does(client, use_client):
    ints = DataFrame.from_dict({"x": [1, 2]})
    floats = DataFrame.from_dict({"x": [1.5]})
    f = DaskFrame.from_frames([ints, floats], client if use_client else None)
    got = f.to_frame()
    assert got.to_dict() == ints.concat(floats).to_dict() == {"x": [1.0, 2.0, 1.5]}
    f.close()


def test_to_frame_keeps_row_labels_when_only_some_partitions_have_them():
    labelled = DataFrame.from_pandas(pd.DataFrame({"x": [1, 2]}, index=pd.Index([10, 20])))
    plain = DataFrame.from_dict({"x": [3, 4]})
    f = DaskFrame.from_frames([labelled, plain])
    got = f.to_frame().to_pandas()
    want = labelled.concat(plain).to_pandas()
    pd.testing.assert_frame_equal(got, want)
    assert got.index.tolist() == [10, 20, 0, 1]
    f.close()


_LIMITS = {"bool": (0, 1)}
for _bits in (8, 16, 32, 64):
    _LIMITS[f"int{_bits}"] = (-(2 ** (_bits - 1)), 2 ** (_bits - 1) - 1)
    _LIMITS[f"uint{_bits}"] = (0, 2**_bits - 1)
_TOTALS = ("sum", "min", "max", "mean", "var", "std", "count")
_ENDS = ("first", "last")


def rows_frame(rows, dtype):
    return DataFrame(
        {
            "k": Series([k for k, _ in rows], dtype="int64"),
            "v": Series([v for _, v in rows], dtype=dtype),
        }
    )


def assert_as_one_process(whole, parts, ops, client=None, exact=False):
    """Every aggregate of the parts has the type and the values of the whole frame. One process
    rounds each value before a variance, so that is checked against exact fractions."""
    want = whole.group_by("k").agg(**{op: getattr(col("v"), op)() for op in ops})
    want = want.sort_by("k")
    f = DaskFrame.from_frames(parts, client)
    out = f.group_by("k").agg(exact=exact, **{op: ("v", op) for op in ops})
    got = out.to_frame().sort_by("k")
    out.close()
    f.close()
    context = [(p["v"].dtype.name, p["k"].to_list(), p["v"].to_list()) for p in parts]
    assert got["k"].to_list() == want["k"].to_list(), context
    for op in ops:
        assert got[op].dtype == want[op].dtype, (op, context)
        if op not in ("var", "std") or exact:
            assert got[op].to_list() == want[op].to_list(), (op, context)
    if exact or "var" not in ops:
        return
    values = {}
    for k, v in zip(whole["k"].to_list(), whole["v"].to_list()):
        values.setdefault(k, []).extend([] if v is None else [v + 0])
    for k, var, std in zip(*(got[c].to_list() for c in ("k", "var", "std"))):
        if len(values[k]) < 2:
            assert var is None and std is None, context
        else:
            assert math.isclose(var, statistics.variance(values[k]), rel_tol=1e-12), context
            assert math.isclose(std, statistics.stdev(values[k]), rel_tol=1e-12), context


@pytest.mark.parametrize("exact", [False, True])
@pytest.mark.parametrize("ops", [_TOTALS, _ENDS], ids=["totals", "ends"])
@pytest.mark.parametrize("dtype", _LIMITS)
def test_agg_of_any_split_equals_one_process(dtype, ops, exact):
    r = random.Random(7)
    low, high = _LIMITS[dtype]
    pools = [[low, high, 0, None]]
    if dtype != "bool":
        pools += [
            [low, low + 1, low // 2, None],
            [high, high - 1, high // 2, high // 2 + 1, None],
            [low, high, 0, 1, high // 2, None],
        ]
    for pool in pools:
        for i in range(8):
            values = [r.choice(pool) for _ in range(12)]
            if i % 2:
                values[:4] = [None] * 4  # a first part with no value
            if dtype == "bool":
                values = [None if v is None else bool(v) for v in values]
            rows = [(r.randrange(3), v) for v in values]
            for count in (1, 2, 3, 20):
                cuts = [0, *sorted(r.randrange(13) for _ in range(count - 1)), 12]
                parts = [rows_frame(rows[a:b], dtype) for a, b in zip(cuts, cuts[1:])]
                assert_as_one_process(rows_frame(rows, dtype), parts, ops, exact=exact)


_HALF_RANGE = 2**62
_MIXED = {
    # A worker with only int64 rows, whose sum of group 0 needs uint64.
    "past int64": (
        [
            ([(0, _HALF_RANGE), (0, _HALF_RANGE)], "int64"),
            ([(1, 2**63 + 1)], "uint64"),
        ],
        "uint64",
    ),
    "one group": ([([(0, 5), (0, 6)], "int64"), ([(0, 2**63 + 1)], "uint64")], "uint64"),
    "every sum past its type": (
        [([(0, 2**63), (0, 2**63)], "uint64"), ([(0, 2**63 - 1), (0, 2**63 - 1)], "int64")],
        "uint64",
    ),
    "no value": (
        [
            ([(0, None), (2, None)], "float64"),
            ([(0, 2**63 - 1)], "int64"),
            ([], "float64"),
            ([(1, 2**63 + 1)], "uint64"),
        ],
        "uint64",
    ),
    "null key": ([([(0, _HALF_RANGE)] * 2, "int64"), ([(None, 2**63)], "uint64")], "uint64"),
    "negative": ([([(0, -4), (1, 8)], "int64"), ([(1, 2**63)], "uint64")], "float64"),
}


@pytest.mark.parametrize("exact", [False, True])
@pytest.mark.parametrize("ops", [_TOTALS, _ENDS], ids=["totals", "ends"])
@pytest.mark.parametrize("case", _MIXED)
def test_agg_of_int64_and_uint64_partitions_equals_one_process(client, case, ops, exact):
    parts, dtype = _MIXED[case]
    rows = [(k, v) for part, _ in parts for k, v in part]
    if dtype == "float64":
        rows = [(k, None if v is None else float(v)) for k, v in rows]
    frames = [rows_frame(part, t) for part, t in parts]
    assert_as_one_process(rows_frame(rows, dtype), frames, ops, client, exact)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("labels", [False, True])
def test_to_frame_joins_int64_and_uint64_partitions_as_uint64(client, labels, reverse):
    values = [[1, 2**63 - 1, None], [2**63 + 1, 2**64 - 1]]
    parts = [DataFrame({"x": Series(v, dtype=t)}) for v, t in zip(values, ("int64", "uint64"))]
    if labels:
        index = pd.Index([7, 8, 9])
        parts[0] = DataFrame.from_pandas(
            pd.DataFrame({"x": pd.array(values[0], dtype="Int64")}, index=index)
        )
    if reverse:
        parts, values = parts[::-1], values[::-1]
    f = DaskFrame.from_frames(parts, client)
    got = f.to_frame()
    f.close()
    assert got["x"].dtype.name == "UINT64"
    assert got["x"].to_list() == values[0] + values[1]
    if labels:
        rows = [[7, 8, 9], [0, 1]]
        assert got.to_pandas().index.to_list() == sum(rows[::-1] if reverse else rows, [])


def test_to_frame_joins_a_negative_int64_with_uint64_as_float64():
    parts = [
        DataFrame({"x": Series(v, dtype=t)}) for v, t in (([-1], "int64"), ([2**63], "uint64"))
    ]
    got = DaskFrame.from_frames(parts).to_frame()
    assert got["x"].dtype.name == "FLOAT64"
    assert got["x"].to_list() == [-1.0, 2.0**63]


def test_mean_of_integer_sums_is_rounded_once():
    r = random.Random(3)
    pairs = []
    for _ in range(50_000):
        n = r.choice([1, 3, r.randrange(1, 100), r.randrange(1, 2**31)])
        halfway = (2 * r.randrange(2**52, 2**53) + 1) * n  # between two doubles
        pairs.append((r.choice([halfway + r.choice([-1, 0, 1]), r.randrange(-(2**94), 2**94)]), n))
    assert sum(float(s) / n != s / n for s, n in pairs) > 1000
    limbs = [
        Series([s // 2**64 for s, _ in pairs]),
        Series([s // 2**32 % 2**32 for s, _ in pairs]),
        Series([s % 2**32 for s, _ in pairs]),
    ]
    got = _mean(limbs, Series([n for _, n in pairs])).to_list()
    assert got == [s / n for s, n in pairs]
    whole = [(s, n) for s, n in pairs if abs(s) < 2**63]
    assert len(whole) > 1000
    limbs = [Series([s // 2**32 for s, _ in whole]), Series([s % 2**32 for s, _ in whole])]
    got = _mean(limbs, Series([n for _, n in whole])).to_list()
    assert got == [s / n for s, n in whole]


def test_agg_refuses_a_duration_sum_that_one_partition_cannot_hold():
    def part(*ns):
        return DataFrame.from_pandas(
            pd.DataFrame({"k": [0] * len(ns), "v": pd.to_timedelta(list(ns), unit="ns")})
        )

    f = DaskFrame.from_frames([part(_HALF_RANGE, _HALF_RANGE), part(7)])
    with pytest.raises(DFTUtilsValueError, match=r"duration sum of column 'v'.*exact=True"):
        f.group_by("k").agg(total=("v", "sum"))
    total = f.group_by("k").agg(exact=True, total=("v", "sum")).to_frame()
    assert total["total"].null_count == 1


@pytest.mark.parametrize("stages", [1, 2])
def test_shuffle_gives_every_partition_the_type_of_the_whole_column(client, stages):
    parts = [rows_frame([(k, 7) for k in range(40)], "int64"), rows_frame([(50, 2**63)], "uint64")]
    f = DaskFrame.from_frames(parts, client)
    s = f.shuffle("k", 4, stages=stages)
    got = DaskFrame.from_frames(s._gather(s._parts))
    assert {p["v"].dtype.name for p in got._parts if len(p)} == {"UINT64"}
    assert sum(len(p) > 0 for p in got._parts) > 1
    assert sorted(got.to_frame()["v"].to_list()) == [7] * 40 + [2**63]
    s.close()
    f.close()


def index_frame(order, dtype, rows, row_dtype="int64"):
    """Columns in ``order``, of which "row" is the index. "k" is a key of type ``dtype``."""
    row, k, big = zip(*rows)
    held = {
        "row": Series(row, dtype=row_dtype),
        "k": Series(k, dtype=dtype),
        "big": Series(big, dtype="uint64"),
        "half": Series([x + 0.5 for x in k], dtype="float64"),
    }
    return DataFrame({c: held[c] for c in order}).set_index("row")


def labelled_rows(frame):
    """The index names, and the type and the sorted rows of all columns with the index."""
    columns = [*frame.index_names(), *frame.columns]
    rows = zip(*(frame[c].to_list() for c in columns))
    return frame.index_names(), {c: frame[c].dtype for c in columns}, sorted(rows)


_INDEX_PLACES = [
    ("row", "k", "half", "big"),
    ("k", "row", "big", "half"),
    ("half", "k", "big", "row"),
]


@pytest.mark.parametrize("stages", [1, 2])
@pytest.mark.parametrize("order", _INDEX_PLACES, ids="-".join)
def test_shuffle_keeps_the_types_of_columns_beside_an_index(client, order, stages):
    parts = [
        index_frame(order, "int64", [(-1, 1, 5), (-2, 2, 2**63 + 1)]),
        index_frame(order, "uint64", [(3, 1, 2**63 + 1), (4, 3, 7)]),
    ]
    f = DaskFrame.from_frames(parts, client)
    whole = f.to_frame()
    assert whole["k"].dtype == whole["big"].dtype == DType.UINT64
    got = f.shuffle("k", 4, stages=stages).to_frame()
    assert labelled_rows(got) == labelled_rows(whole)


@pytest.mark.parametrize("row_dtype", ["uint64", "float64"])
@pytest.mark.parametrize("order", _INDEX_PLACES, ids="-".join)
def test_an_index_of_two_types_meets_as_in_one_process(order, row_dtype):
    parts = [
        index_frame(order, "int64", [(-1, 1, 5), (-2, 2, 6)]),
        index_frame(order, "int64", [(3, 1, 2**63 + 1), (4, 3, 8)], row_dtype),
    ]
    f = DaskFrame.from_frames(parts)
    whole = f.to_frame()
    assert whole["row"].dtype == (DType.INT64 if row_dtype == "uint64" else DType.FLOAT64)
    assert labelled_rows(f.shuffle("k").to_frame()) == labelled_rows(whole)
    plain = DaskFrame.from_frames([p.reset_index() for p in parts])
    indexed = plain.map_partitions(lambda p: p.set_index("row")).shuffle("k")
    assert labelled_rows(indexed.to_frame()) == labelled_rows(whole)
    ops = {"total": ("row", "sum"), "least": ("row", "min"), "n": ("half", "count")}
    want = whole.group_by("k").agg(
        total=col("row").sum(), least=col("row").min(), n=col("half").count()
    )
    for exact in (False, True):
        got = f.group_by("k").agg(exact=exact, **ops).to_frame()
        assert labelled_rows(got) == labelled_rows(want)
    right = whole.select("k", "big").rename(columns={"big": "other"})
    got = f.join(DaskFrame.from_frames([right]), on="k", strategy="shuffle").to_frame()
    assert labelled_rows(got) == labelled_rows(whole.join(right, on="k"))


def test_a_part_with_an_index_beside_one_without_is_refused_as_in_one_process():
    order = ("row", "k", "big", "half")
    parts = [
        index_frame(order, "int64", [(-1, 1, 5)]),
        index_frame(order, "uint64", [(3, 2, 2**63 + 1)]).reset_index(),
    ]
    f = DaskFrame.from_frames(parts)
    for call in (f.to_frame, lambda: f.shuffle("k", 1), lambda: f.shuffle("k", 8).to_frame()):
        with pytest.raises(DFTUtilsValueError, match="must share a schema"):
            call()


_PARTIAL_NAMES = ["__hi_x", "__top_x", "__mid_x", "__s_x", "__n_x", "__m_x", "__ref_x", "__d_x"]


@pytest.mark.parametrize("name", _PARTIAL_NAMES)
def test_agg_keeps_user_columns_named_like_a_partial_apart(name):
    parts = [
        DataFrame({name: [1, 1, 2], "x": [2**62, 2**62, 3]}),
        DataFrame({name: [1, 2, 2], "x": [5, 6, 7]}),
    ]
    whole = parts[0].concat(parts[1])
    ops = ("sum", "mean", "first", "max", "std")
    for key, value in ((name, "x"), ("x", name)):
        got = DaskFrame.from_frames(parts).group_by(key).agg(**{op: (value, op) for op in ops})
        want = whole.group_by(key).agg(**{op: getattr(col(value), op)() for op in ops})
        got, want = got.to_frame().sort_by(key).to_dict(), want.sort_by(key).to_dict()
        assert list(got) == [key, *ops]
        assert got.pop("std") == pytest.approx(want.pop("std"), nan_ok=True)
        assert got == want
    both = [p.with_columns(k=p["x"] * 0) for p in parts]
    got = DaskFrame.from_frames(both).group_by("k").agg(a=("x", "sum"), b=(name, "sum"))
    assert got.to_frame().to_dict() == {"k": [0], "a": [None], "b": [9]}
    # The column is in the frame but not in the aggregate.
    got = DaskFrame.from_frames(both).group_by("k").agg(var=("x", "var")).to_frame()
    assert got["var"].to_list() == pytest.approx([statistics.variance(whole["x"].to_list())])


def test_mean_of_more_rows_than_int64_halves_can_sum():
    def part(*values):
        return _partial(rows_frame([(0, v) for v in values], "uint64"), ["k"], {"v": ("n", "s")})

    total, n, partials = 8 * (2**64 - 1), 8, part(*[2**64 - 1] * 8)
    for _ in range(10):
        partials = _combine([partials] * 8, ["k"])
        total, n = total * 8, n * 8
    partials = _combine([partials, part(2**32)], ["k"])
    out = _finish(partials.frame, ["k"], [("sum", "v", "sum"), ("mean", "v", "mean")])
    assert n > 2**31
    assert out["mean"].to_list() == [(total + 2**32) / (n + 1)]
    assert out["sum"].dtype == DType.UINT64 and out["sum"].to_list() == [None]


def test_agg_refuses_a_group_whose_limbs_pass_int64_in_one_partition(monkeypatch):
    monkeypatch.setattr(_frame, "_HALF", 2**62)
    f = DaskFrame.from_frames([rows_frame([(0, 2**62 - 1)] * 3, "int64")])
    with pytest.raises(DFTUtilsValueError, match="too many rows in one partition.*'v'"):
        f.group_by("k").agg(total=("v", "sum"))


@pytest.mark.parametrize("dtype", ["int32", "uint32", "int64", "uint64"])
def test_halves_of_an_integer_column_give_it_back(dtype):
    values = [*_LIMITS[dtype], 0, 1]
    halves = _halves("v", Series(values, dtype=dtype))
    high, low = (h.to_list() for h in halves.values())
    assert [h * 2**32 + n for h, n in zip(high, low)] == values
    assert all(0 <= n < 2**32 for n in low)


@pytest.mark.parametrize("value", [math.inf, math.nan, 1e30])
def test_agg_of_an_int64_sum_past_its_type_beside_floats(value):
    parts = [rows_frame([(0, 2**62)] * 2, "int64"), rows_frame([(0, value)], "float64")]
    got = DaskFrame.from_frames(parts).group_by("k").agg(sum=("v", "sum"), mean=("v", "mean"))
    want = 2.0**63 + value
    got = got.to_frame()
    assert got["sum"].to_list() == pytest.approx([want], nan_ok=True)
    assert got["mean"].to_list() == pytest.approx([want / 3], nan_ok=True)
    assert [h.to_list() for h in _halves("v", Series([value])).values()] == [[0], [0]]


@pytest.mark.parametrize("stages", [1, 2])
def test_a_column_named_self_meets_as_any_other(stages):
    parts = [
        DataFrame({"k": [1, 1], "self": Series([1, 2], dtype="int64")}),
        DataFrame({"k": [1], "self": Series([2**63], dtype="uint64")}),
    ]
    f = DaskFrame.from_frames(parts)
    want = [1, 2, 2**63]
    assert f.to_frame()["self"].to_list() == want
    assert sorted(f.shuffle("k", 4, stages=stages).to_frame()["self"].to_list()) == want
    got = f.group_by("k").agg(total=("self", "sum"), var=("self", "var")).to_frame()
    assert got["total"].to_list() == [2**63 + 3]
    assert got["var"].to_list() == pytest.approx([statistics.variance(want)])


@pytest.mark.parametrize("stages", [1, 2])
def test_shuffle_takes_an_empty_partition_without_a_value_column(stages):
    parts = [
        rows_frame([(1, 1), (2, 2)], "int64"),
        DataFrame({"k": Series([], dtype="int64")}),
        rows_frame([(2, 2**63)], "uint64"),
    ]
    got = DaskFrame.from_frames(parts).shuffle("k", 4, stages=stages).to_frame()
    assert sorted(zip(got["k"].to_list(), got["v"].to_list())) == [(1, 1), (2, 2), (2, 2**63)]


_KEYS = {
    "int8": [-3, 0, 1, 7],
    "int64": [-3, 0, 1, 7, 2**53 + 1, 2**62],
    "uint8": [0, 1, 7],
    "uint64": [0, 1, 7, 2**53, 2**62, 2**63],
    "float32": [-3.0, -0.0, 1.0, 0.5, math.nan],
    "float64": [-3.0, 0.0, 1.0, 7.0, 0.5, 2.0**53, 2.0**62, 2.0**63, math.nan],
    "bool": [True, False],
    "string": ["", "a", "1"],
}


def key_frame(dtype, start=0, value="v"):
    keys = [*_KEYS[dtype], None] * 2
    return DataFrame(
        {
            "k": Series(keys, dtype=dtype),
            value: Series(range(start, start + len(keys)), dtype="int64"),
        }
    )


def plain_rows(frame):
    """The type of each column and the rows in one order, a NaN equal to a NaN."""
    rows = zip(*(frame[c].to_list() for c in frame.columns))
    return [frame[c].dtype for c in frame.columns], sorted(
        [repr(round(x, 9) + 0.0 if isinstance(x, float) else x) for x in row] for row in rows
    )


_NUMBER_KEYS = [
    ("int8", "int64"),
    ("int64", "uint64"),
    ("int8", "uint64"),
    ("int64", "float64"),
    ("uint64", "float64"),
    ("uint8", "float32"),
    ("float32", "float64"),
]


@pytest.mark.parametrize("types", _NUMBER_KEYS, ids="+".join)
def test_keys_of_two_number_types_meet_as_in_one_process(client, types):
    parts = [key_frame(t, 100 * i) for i, t in enumerate((*types, types[0]))]
    f = DaskFrame.from_frames(parts, client)
    whole = f.to_frame()
    for exact in (False, True):
        ops = ("sum", "count", "mean", "std", "first")
        want = whole.group_by("k").agg(**{op: getattr(col("v"), op)() for op in ops})
        got = f.group_by("k").agg(exact=exact, **{op: ("v", op) for op in ops})
        assert plain_rows(got.to_frame()) == plain_rows(want), exact
    want = whole.group_by("k").agg(total=col("k").sum())
    assert plain_rows(f.group_by("k").agg(exact=True, total=("k", "sum")).to_frame()) == plain_rows(
        want
    )
    for stages in (1, 2):
        pieces = f.shuffle("k", 5, stages=stages)
        pieces = pieces._gather(pieces._parts)
        assert {p["k"].dtype for p in pieces} == {whole["k"].dtype}
        homes = [{repr(k) for k in p["k"].to_list()} for p in pieces]
        assert sum(map(len, homes)) == len(set().union(*homes))
        assert plain_rows(DaskFrame.from_frames(pieces).to_frame()) == plain_rows(whole)
    other = DaskFrame.from_frames([key_frame(t, value="w") for t in reversed(types)], client)
    for how in ("inner", "left", "right", "outer"):
        want = whole.join(other.to_frame(), on="k", how=how)
        got = f.join(other, on="k", how=how, strategy="shuffle").to_frame()
        assert plain_rows(got) == plain_rows(want), how


def test_text_and_dictionary_text_keys_meet(client):
    text = key_frame("string")
    coded = text.with_columns(k=text["k"].dictionary_encode())
    f = DaskFrame.from_frames([text, coded], client)
    want = f.to_frame().group_by("k").agg(total=col("v").sum())
    for exact in (False, True):
        got = f.group_by("k").agg(exact=exact, total=("v", "sum")).to_frame()
        assert plain_rows(got) == plain_rows(want)
    assert len(f.join(f, on="k", strategy="shuffle").to_frame()) == 3 * 4 * 4


@pytest.mark.parametrize("dtype", ["int64", "int32", "float64", "bool", "timestamp[us]", "date32"])
def test_a_dictionary_key_of_numbers_goes_with_its_flat_values(client, dtype):
    pa = pytest.importorskip("pyarrow")
    values = [False, True] if dtype == "bool" else [0, 1, 7, 100]
    codes = [*range(len(values)), None] * 3
    parts = []
    for i, entries in enumerate((values, values[::-1])):
        coded = pa.DictionaryArray.from_arrays(
            pa.array(codes, pa.int32()), pa.array(entries, pa.type_for_alias(dtype))
        )
        rows = pa.array(range(100 * i, 100 * i + len(codes)))
        flat = coded.dictionary_decode()
        parts += [DataFrame.from_arrow(pa.table({"k": k, "v": rows})) for k in (coded, flat)]
    f = DaskFrame.from_frames(parts, client)
    whole = DaskFrame.from_frames([parts[1], parts[1], parts[3], parts[3]]).to_frame()
    pieces = f.shuffle("k", 5)
    homes = [{repr(k) for k in p["k"].to_list()} for p in pieces._gather(pieces._parts)]
    assert sum(map(len, homes)) == len(set().union(*homes)) == len(values) + 1
    want = whole.group_by("k").agg(total=col("v").sum())
    for exact in (False, True):
        got = f.group_by("k").agg(exact=exact, total=("v", "sum")).to_frame()
        assert plain_rows(got) == plain_rows(want)


@pytest.mark.parametrize("types", [("int64", "string"), ("uint8", "bool"), ("float64", "bool")])
def test_key_types_that_do_not_meet_name_the_column(types):
    f = DaskFrame.from_frames([key_frame(t) for t in types])
    calls = [
        f.to_frame,
        lambda: f.shuffle("k"),
        lambda: f.group_by("k").agg(total=("v", "sum")),
        lambda: f.group_by("k").agg(exact=True, total=("v", "sum")),
        lambda: f.join(key_frame(types[0], value="w"), on="k", strategy="shuffle"),
    ]
    for call in calls:
        with pytest.raises(DFTUtilsValueError, match=f"column 'k' as .*{types[1]}.* share a type"):
            call()


def arrow_parts(*held, name="k"):
    """One part for each ``(arrow type, values)``. Column "n" numbers the rows of all parts."""
    pa = pytest.importorskip("pyarrow")
    parts, start = [], 0
    for dtype, values in held:
        n = pa.array(range(start, start + len(values)), pa.int64())
        parts.append(DataFrame.from_arrow(pa.table({name: pa.array(values, dtype), "n": n})))
        start += len(values)
    return parts


def _meeting():
    pa = pytest.importorskip("pyarrow")
    return {
        "time32+time64": ((pa.time32("s"), [1, 2, None]), (pa.time64("us"), [10**6, 5])),
        "time32 s+ms": ((pa.time32("s"), [1, 2]), (pa.time32("ms"), [1000, 5])),
        "timestamp us+ns": ((pa.timestamp("us"), [-1, 2]), (pa.timestamp("ns"), [-1000, 7])),
        "duration s+ns": ((pa.duration("s"), [-1, 2]), (pa.duration("ns"), [-(10**9), 7])),
        "decimal": ((pa.decimal128(10, 2), [1, 2]), (pa.decimal128(12, 3), [1, 5])),
        "list": ((pa.list_(pa.int32()), [[1], None]), (pa.list_(pa.int64()), [[2**40]])),
        "string+large": ((pa.string(), ["a", "b"]), (pa.large_string(), ["a"])),
        "null text+time": ((pa.string(), [None, None]), (pa.time64("ns"), [5])),
    }


@pytest.mark.parametrize("stages", [1, 2])
@pytest.mark.parametrize("case", list(_meeting()))
def test_a_shuffle_gives_the_types_that_a_concat_gives(client, case, stages):
    f = DaskFrame.from_frames(arrow_parts(*_meeting()[case]), client)
    whole = f.to_frame()
    shuffled = f.shuffle("n", 6, stages=stages)
    parts = [p for p in shuffled._gather(shuffled._parts) if len(p)]
    assert len(parts) > 1
    assert {(p["k"].dtype, p["k"].time_unit) for p in parts} == {
        (whole["k"].dtype, whole["k"].time_unit)
    }
    got = shuffled.to_frame().sort_by("n")
    assert got.to_dict() == whole.to_dict()


@pytest.mark.parametrize("case", [c for c in _meeting() if c != "list"])
def test_equal_keys_of_two_units_are_one_group(client, case):
    f = DaskFrame.from_frames(arrow_parts(*_meeting()[case]), client)
    ops = ("sum", "first", "std")
    want = f.to_frame().group_by("k").agg(**{op: getattr(col("n"), op)() for op in ops})
    for exact in (False, True):
        got = f.group_by("k").agg(exact=exact, **{op: ("n", op) for op in ops}).to_frame()
        assert plain_rows(got) == plain_rows(want)


@pytest.mark.parametrize("types", [*_NUMBER_KEYS, ("string", "bool")], ids="+".join)
def test_an_empty_partition_has_no_say_in_the_type_of_a_key(types):
    empty, held = key_frame(types[0]).head(0), key_frame(types[1])
    nulls = DataFrame({"k": Series([None], dtype=types[0]), "v": [7]})
    for parts in ([empty, held], [held, empty, empty], [empty, held, nulls], [empty, empty]):
        f = DaskFrame.from_frames(parts)
        want = f.to_frame().group_by("k").agg(total=col("v").sum(), std=col("v").std())
        for exact in (False, True):
            got = f.group_by("k").agg(exact=exact, total=("v", "sum"), std=("v", "std"))
            assert plain_rows(got.to_frame()) == plain_rows(want)


def test_a_payload_that_does_not_meet_is_refused_by_name():
    pa = pytest.importorskip("pyarrow")
    refused = [
        ((pa.date32(), [1]), (pa.int64(), [1])),
        ((pa.timestamp("us", "UTC"), [1]), (pa.timestamp("us", "Asia/Tokyo"), [1])),
        ((pa.binary(2), [b"ab"]), (pa.binary(3), [b"abc"])),
    ]
    for held in refused:
        f = DaskFrame.from_frames(arrow_parts(*held, name="pay"))
        with pytest.raises(DFTUtilsValueError, match="column 'pay' as .* share a type"):
            f.to_frame()
        with pytest.raises(DFTUtilsValueError, match="column 'pay' as .* share a type"):
            f.shuffle("n", 8)


def test_agg_takes_no_account_of_a_column_that_it_does_not_name(client):
    parts = [
        DataFrame({"k": [1, 1, 2], "v": [2, 4, 3], "note": ["a", "b", "c"]}),
        DataFrame({"k": [1, 2, 2], "v": [0.5, 6.0, 7.0], "note": [1, 2, 3]}),
    ]
    f = DaskFrame.from_frames(parts, client)
    named = DaskFrame.from_frames([p.select("k", "v") for p in parts]).to_frame()
    want = named.group_by("k").agg(total=col("v").sum(), std=col("v").std())
    for g in (f, f.map_partitions(lambda p: p.set_index("note"))):
        got = g.group_by("k").agg(total=("v", "sum"), std=("v", "std")).to_frame()
        assert plain_rows(got) == plain_rows(want)


@pytest.mark.parametrize("ops", [("first", "last"), ("first", "last", "std")], ids="-".join)
def test_first_and_last_of_keys_that_round_to_one_double(client, ops):
    base = 2**53
    keys = [base + 1, base, *range(0, 400, 2), base, base + 1]
    parts = [
        DataFrame({"k": keys, "v": list(range(len(keys)))}),
        DataFrame({"k": [1.5, float(base)], "v": [1000, 1001]}),
    ]
    for held in (parts, parts[::-1], [parts[0], parts[0], parts[1]]):
        f = DaskFrame.from_frames(held, client)
        want = f.to_frame().group_by("k").agg(**{op: getattr(col("v"), op)() for op in ops})
        got = f.group_by("k").agg(**{op: ("v", op) for op in ops}).to_frame()
        assert plain_rows(got) == plain_rows(want)


@pytest.mark.parametrize("other", ["float16", "float32", "float64", "int64", "uint8"])
def test_a_float16_column_meets_the_other_numbers(client, other):
    parts = [
        DataFrame.from_pandas(pd.DataFrame({"k": [0, 1], "h": np.array([1.5, 2]).astype(t)}))
        for t in ("float16", other)
    ]
    f = DaskFrame.from_frames(parts, client)
    whole = f.to_frame()
    assert whole["h"].dtype == (DType.FLOAT16 if other == "float16" else DType.FLOAT64)
    assert plain_rows(f.shuffle("h", 8).to_frame()) == plain_rows(whole)
    for key, value in (("k", "h"), ("h", "k")):
        want = whole.group_by(key).agg(total=col(value).sum(), last=col(value).last())
        for exact in (False, True):
            got = f.group_by(key).agg(exact=exact, total=(value, "sum"), last=(value, "last"))
            assert plain_rows(got.to_frame()) == plain_rows(want)


@pytest.mark.parametrize("stat", ["sum", "median", "nunique", "set_union"])
def test_an_exact_aggregate_leaves_the_other_columns_alone(client, stat):
    parts = [
        DataFrame({"k": [1, 2], "v": [3, 4], "note": ["a", "b"]}),
        DataFrame({"k": [1, 2], "v": [5, 6], "note": [7, 8]}),
    ]
    f = DaskFrame.from_frames(parts, client)
    with pytest.raises(DFTUtilsValueError, match="note"):
        f.shuffle("k").to_frame()
    got = f.group_by("k").agg(exact=True, out=("v", stat)).to_frame()
    want = {
        "sum": [8, 10],
        "median": [4.0, 5.0],
        "nunique": [2, 2],
        "set_union": [{"3", "5"}, {"4", "6"}],
    }
    out = got["out"].to_list()
    if stat == "set_union":
        out = [set(u.split("\x1e")) for u in out]
    assert dict(zip(got["k"].to_list(), out)) == dict(zip([1, 2], want[stat]))
