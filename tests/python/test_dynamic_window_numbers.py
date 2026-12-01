# SPDX-License-Identifier: MIT
"""Tumbling windows over an ascending time column fold by window number and
put the window starts back on the output rows. Each window gives what a plain
fold gives, for an off-grid origin, negative times and empty windows."""

import random

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402

ROWS = 200_003


def _times(seed: int, start: int) -> list:
    rng = random.Random(seed)
    t, out = start, []
    for _ in range(ROWS):
        # Mostly small steps with a few long gaps, so some windows stay empty.
        t += rng.randrange(0, 40) if rng.random() > 1e-3 else rng.randrange(5_000, 50_000)
        out.append(t)
    return out


def _fold(ts: list, v: list, every: int, origin: int) -> dict:
    start0 = origin + (ts[0] - origin) // every * every
    out: dict = {}
    for t, x in zip(ts, v):
        s = start0 + (t - start0) // every * every
        g = out.setdefault(s, [0, 0, None, None])
        g[0] += 1
        g[1] += x
        g[2] = x if g[2] is None else min(g[2], x)
        g[3] = x if g[3] is None else max(g[3], x)
    return out


@pytest.mark.parametrize(
    "start,every,origin",
    [(0, 1000, 0), (-3_000_017, 700, 0), (123_456, 1000, 333), (7, 1, 0)],
    ids=["grid", "negative", "origin", "every-1"],
)
def test_windows_match_a_plain_fold(start, every, origin):
    ts = _times(3, start)
    rng = random.Random(4)
    v = [rng.randrange(-1000, 1000) for _ in ts]
    df = DataFrame.from_arrow(pa.table({"ts": pa.array(ts, pa.int64()), "v": v}))
    got = (
        df.group_by_dynamic("ts", every, aggs=["count", "sum:v", "min:v", "max:v"], origin=origin)
        .to_arrow()
        .to_pydict()
    )
    want = _fold(ts, v, every, origin)
    assert got["ts"] == sorted(want)
    for row, s in enumerate(got["ts"]):
        w = want[s]
        assert got["count"][row] == w[0]
        assert got["sum_v"][row] == w[1]
        assert got["min_v"][row] == w[2]
        assert got["max_v"][row] == w[3]


def test_lazy_windows_match_the_eager_ones():
    ts = _times(5, 1_000_000)
    df = DataFrame.from_arrow(pa.table({"ts": pa.array(ts, pa.int64()), "v": [1] * ROWS}))
    eager = df.group_by_dynamic("ts", 1000, aggs=["count", "sum:v"]).to_arrow()
    lazy = df.lazy().group_by_dynamic("ts", 1000, aggs=["count", "sum:v"]).collect().to_arrow()
    assert eager.to_pydict() == lazy.to_pydict()


@pytest.mark.parametrize("at", [1, ROWS // 2, ROWS - 1])
def test_a_time_that_falls_is_refused(at):
    ts = list(range(ROWS))
    ts[at] = ts[at - 1] - 1
    df = DataFrame.from_arrow(pa.table({"ts": pa.array(ts, pa.int64()), "v": [1] * ROWS}))
    with pytest.raises(Exception, match="must ascend"):
        df.group_by_dynamic("ts", 1000, aggs=["count"])


def test_times_that_span_past_int64_differences():
    # The last time minus the first window start is past INT64_MAX.
    every = 1 << 62
    ts = [-(1 << 63) + 5, -(1 << 63) + 9, (1 << 63) - 5]
    df = DataFrame.from_arrow(pa.table({"ts": pa.array(ts, pa.int64()), "v": [1, 2, 3]}))
    got = df.group_by_dynamic("ts", every, aggs=["count", "sum:v"]).to_arrow().to_pydict()
    want = _fold(ts, [1, 2, 3], every, 0)
    assert got["ts"] == sorted(want)
    assert got["count"] == [want[s][0] for s in got["ts"]]
    assert got["sum_v"] == [want[s][1] for s in got["ts"]]
