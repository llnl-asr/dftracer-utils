# SPDX-License-Identifier: MIT
"""duql `lookup ... asof` against pandas merge_asof."""

import gzip
import json
import math
import random

import pytest

import dftracer.utils as dftu

pytest.importorskip("dftracer.utils.dftracer_utils_ext")
pd = pytest.importorskip("pandas")

QUERY = (
    'let s = where name == "smp" | select pid, t = ts, v = dur; '
    'where name == "ev" | lookup s on pid asof ts == t {clause} | select tid, pid, ts, v'
)


def _trace(tmp_path, events):
    path = tmp_path / "t.pfw.gz"
    path.write_bytes(gzip.compress(("\n".join(json.dumps(e) for e in events) + "\n").encode()))
    return dftu.trace.TraceViewer(str(path))


def _random_events(seed, n):
    rng = random.Random(seed)
    events = []
    for i in range(n):
        smp = rng.random() < 0.4
        events.append(
            {
                "ph": 1,
                "name": "smp" if smp else "ev",
                "cat": "POSIX",
                "pid": rng.randint(1, 4),
                "tid": i,
                "ts": rng.randrange(0, 400),
                "dur": rng.randrange(0, 1000) if smp else 0,
            }
        )
    return events


def _expected(events, direction, tolerance):
    left = pd.DataFrame([e for e in events if e["name"] == "ev"])
    right = pd.DataFrame([e for e in events if e["name"] == "smp"])
    right = right.rename(columns={"ts": "t", "dur": "v"})[["pid", "t", "v"]]
    right = right.sort_values("t", kind="stable")
    merged = pd.merge_asof(
        left.sort_values("ts", kind="stable"),
        right,
        left_on="ts",
        right_on="t",
        by="pid",
        direction=direction,
        tolerance=tolerance,
    )
    return {
        int(r.tid): (None if math.isnan(r.v) else int(r.v)) for r in merged.itertuples(index=False)
    }


@pytest.mark.parametrize("direction", ["backward", "forward", "nearest"])
@pytest.mark.parametrize("tolerance", [None, 7])
@pytest.mark.parametrize("seed", [1, 2, 3])
def test_asof_matches_merge_asof(tmp_path, direction, tolerance, seed):
    events = _random_events(seed, 3000)
    clause = direction + (f" within {tolerance}" if tolerance is not None else "")
    got = _trace(tmp_path, events).duql(QUERY.format(clause=clause)).collect().to_dict()
    ours = dict(zip(got["tid"], got["v"]))
    assert ours == _expected(events, direction, tolerance)
    assert len(got["tid"]) == sum(e["name"] == "ev" for e in events)
    assert any(v is not None for v in got["v"])


@pytest.mark.parametrize("within", ["7", "7.5", "$w", "7us", "0.007ms"])
def test_asof_within_forms(tmp_path, within):
    events = _random_events(4, 3000)
    tv = _trace(tmp_path, events)
    got = tv.duql(QUERY.format(clause="nearest within " + within), w=7).collect().to_dict()
    assert dict(zip(got["tid"], got["v"])) == _expected(events, "nearest", 7)


def test_asof_keeps_input_order(tmp_path):
    events = _random_events(9, 2000)
    got = _trace(tmp_path, events).duql(QUERY.format(clause="")).collect().to_dict()
    assert got["tid"] == [e["tid"] for e in events if e["name"] == "ev"]


def test_asof_null_key_and_time(tmp_path):
    events = [
        {"ph": 1, "name": "smp", "pid": 1, "tid": 0, "ts": 10, "dur": 5},
        {"ph": 1, "name": "smp", "pid": 1, "tid": 1, "dur": 6},
        {"ph": 1, "name": "smp", "tid": 2, "ts": 11, "dur": 7},
        {"ph": 1, "name": "ev", "pid": 1, "tid": 3, "ts": 12},
        {"ph": 1, "name": "ev", "tid": 4, "ts": 12},
        {"ph": 1, "name": "ev", "pid": 1, "tid": 5},
    ]
    got = _trace(tmp_path, events).duql(QUERY.format(clause="")).collect().to_dict()
    assert dict(zip(got["tid"], got["v"])) == {3: 5, 4: None, 5: None}


def test_asof_equal_times(tmp_path):
    events = [
        {"ph": 1, "name": "smp", "pid": 1, "tid": 0, "ts": 10, "dur": 1},
        {"ph": 1, "name": "smp", "pid": 1, "tid": 1, "ts": 10, "dur": 2},
        {"ph": 1, "name": "ev", "pid": 1, "tid": 2, "ts": 10},
    ]
    for direction, want in [("backward", 2), ("forward", 1), ("nearest", 2)]:
        got = _trace(tmp_path, events).duql(QUERY.format(clause=direction)).collect().to_dict()
        assert got["v"] == [want], direction


def test_asof_refusals(tmp_path):
    tv = _trace(tmp_path, _random_events(4, 50))
    for clause in ["into m", "within -1", "within dur", "within 1 + 3"]:
        with pytest.raises(Exception):
            tv.duql(QUERY.format(clause=clause)).collect()
    with pytest.raises(Exception, match="asof"):
        tv.duql(
            'let s = where name == "smp" | select pid, t = name, v = dur; '
            'where name == "ev" | lookup s on pid asof ts == t'
        ).collect()


NEAR = "let s = select k0 = {key}, t0 = {time}, v0 = args.r; lookup s on {on} == k0 asof {t} == t0 "


def _numbers(tmp_path, *rows):
    event = {"name": "read", "cat": "c", "pid": 1, "tid": 1, "dur": 1, "ph": "X"}
    return _trace(tmp_path, [{**event, "ts": ts, "args": args} for ts, args in rows])


@pytest.mark.parametrize("scanned", [True, False], ids=["scanned", "fresh"])
@pytest.mark.parametrize(
    ("value", "direction", "want"),
    [
        (-3, "forward", 0),
        (-3, "backward", None),
        (-3, "nearest", 0),
        (5000.5, "forward", 1),
        (5000.5, "backward", 0),
        (2**63 + 5, "backward", 1),
        (2**63 + 5, "forward", None),
    ],
)
def test_asof_compares_times_of_two_number_types(tmp_path, value, direction, want, scanned):
    tv = _numbers(tmp_path, (5000, {"a": value, "r": 0}), (5001, {"a": None, "r": 1}))
    if scanned:
        tv.collect()
    ask = NEAR.format(key="pid", time="ts", on="pid", t="args.a") + direction
    got = tv.duql(ask + " | select args.a, v0").collect().to_dict()
    assert got == {"args.a": [value, None], "v0": [want, None]}


@pytest.mark.parametrize(("key", "on"), [("args.u", "args.a"), ("args.a", "args.u")])
def test_asof_and_equal_keys_keep_a_negative_apart_from_its_unsigned_bits(tmp_path, key, on):
    rows = [(1, {"a": -3, "u": 2**64 - 3, "r": 0}), (2, {"a": 7, "u": 7, "r": 1})]
    tv = _numbers(tmp_path, *rows)
    ask = NEAR.format(key=key, time="ts", on=on, t="ts") + "nearest | select v0"
    assert tv.duql(ask).collect()["v0"].to_list() == [None, 1]
    ask = f"let s = select k0 = {key}, v0 = args.r; lookup s on {on} == k0 | select v0"
    assert tv.duql(ask).collect()["v0"].to_list() == [None, 1]


def test_an_overlap_lookup_keeps_a_negative_key_apart_from_its_unsigned_bits(tmp_path):
    rows = [(1, {"a": -3, "u": 2**64 - 3, "r": 0}), (1, {"a": 7, "u": 7, "r": 1})]
    ask = (
        "let s = select k0 = args.u, ts, dur, v0 = args.r; "
        "lookup s on args.a == k0 overlap | select v0"
    )
    assert _numbers(tmp_path, *rows).duql(ask).collect()["v0"].to_list() == [None, 1]


def test_asof_takes_the_row_of_equal_times_by_the_side_it_comes_from(tmp_path):
    rows = [{"ph": 1, "name": "smp", "pid": 1, "tid": 0, "ts": 16, "dur": d} for d in (1, 2)]
    rows += [{"ph": 1, "name": "ev", "pid": 1, "tid": t, "ts": t} for t in (12, 16, 20)]
    got = _trace(tmp_path, rows).duql(QUERY.format(clause="nearest")).collect().to_dict()
    assert got["v"] == [1, 2, 2]
