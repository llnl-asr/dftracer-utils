# SPDX-License-Identifier: MIT
"""The ends of the range of a built-in field: times near 2^64, ids that a hash or
a double would merge, and answers that an index must not give."""

import gzip
import re
import tempfile

import pytest

import dftracer.utils as dftu

TOP = 2**64 - 1
STATES = ("none", "cold", "warm", "tier")


def _line(k, args="", **fields):
    top = {"name": '"read"', "cat": '"POSIX"', "pid": 1, "tid": 1, "ts": 1000 + k, "dur": 3}
    top |= {"ph": '"X"'} | fields
    head = ",".join(f'"{name}":{text}' for name, text in top.items() if text is not None)
    return f'{{"id":{k},{head},"args":{{"k":{k}{args}}}}}\n'


def _write(path, lines):
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        f.writelines(lines)
    return path


def build_index(path, index, interval_ms=5000):
    with dftu.index.Indexer(
        [str(path)],
        index_dir=index,
        require_bloom=dftu.index.BloomConfig(fields=["pid", "tid", "name", "cat"]),
        checkpoint_size=64 * 1024,
        aggregation_config=dftu.index.AggregationConfig(time_interval_ms=interval_ms),
    ) as indexer:
        indexer.build()


def _open(path, tmp, state):
    if state == "none":
        return dftu.trace.TraceViewer(str(path))
    index = tempfile.mkdtemp(dir=tmp)
    if state != "cold":
        build_index(path, index, 1 if state == "tier" else 5000)
    return dftu.trace.TraceViewer(str(path), index_dir=index)


def _ask(tmp_path, lines, state, text):
    """The columns of the answer to `text`, asked of a new viewer."""
    path = tmp_path / "t.pfw.gz"
    if not path.exists():
        _write(path, lines)
    frame = _open(path, tmp_path, state).duql(text).collect()
    return {name: frame[name].to_list() for name in frame.columns}


@pytest.mark.parametrize("state", STATES)
def test_the_largest_time_counts_with_no_time_filter(tmp_path, state):
    lines = [_line(0, ts=TOP, dur=0), _line(1, ts=5)]
    for text, want in (
        ("agg { n = count() }", [2]),
        ("where ts is not null | agg { n = count() }", [2]),
        ("agg { n = max(ts) }", [TOP]),
        ("group name { n = count() }", [2]),
    ):
        assert _ask(tmp_path, lines, state, text)["n"] == want, text


@pytest.mark.parametrize("state", STATES)
def test_the_first_bucket_ignores_a_record_with_no_phase(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    _write(path, [_line(0, ts=7, ph="null"), _line(1, ts=100), _line(2, ts=109)])
    plan = _open(path, tmp_path, state).time_bucket(10, normalize_to="min")
    frame = plan.group_by("time").agg("count").collect()
    assert [int(t) for t in frame["time_bucket"].to_list()] == [100]


@pytest.mark.parametrize("state", STATES)
def test_an_end_past_the_range_hides_no_chunk(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    _write(path, [_line(0, ts=7, dur=TOP), _line(1, ts=10, dur=1)])
    viewer = _open(path, tmp_path, state)
    window = viewer.time_range(40, 50)
    assert window.duql("select args.k").collect().height == 0
    for plan in (window.group_by(), window.resolution(1).group_by()):
        assert sum(plan.agg("busy").collect()["busy"].to_list()) == 10
    ends = viewer.group_by().agg("max:te").collect()
    assert [int(v) for v in ends[ends.columns[-1]].to_list()] == [int(TOP)]


@pytest.mark.parametrize("state", STATES)
def test_a_category_filter_tells_the_cases_apart(tmp_path, state):
    lines = [_line(0, cat='"IO"'), _line(1, cat='"io"'), _line(2, cat='"IO"')]
    for where, want in (
        ('cat == "IO"', 2),
        ('cat == "io"', 1),
        ('cat == "Io"', 0),
        ('cat in ["IO", "x"]', 2),
        ('cat != "IO"', 1),
        ('cat == "io" and name == "read"', 1),
    ):
        text = f"where {where} | agg {{ n = count() }}"
        assert sum(_ask(tmp_path, lines, state, text)["n"]) == want, text
    groups = _ask(tmp_path, lines, state, "group cat { n = count() }")
    assert dict(zip(groups["cat"], groups["n"], strict=True)) == {"IO": 2, "io": 1}


@pytest.mark.parametrize("state", STATES)
def test_a_duql_time_range_compares_whole_numbers(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    times = [2**53 + k for k in range(6)]
    _write(path, [_line(k, ts=ts, dur=0) for k, ts in enumerate(times)])
    viewer = _open(path, tmp_path, state)
    for low, high in ((2**53 + 1, 2**53 + 2), (2**53 + 3, 2**53 + 5)):
        want = [k for k, ts in enumerate(times) if low <= ts < high]
        frame = viewer.duql(f"time_range {low} .. {high} | select args.k").collect()
        assert (frame["args.k"].to_list() if frame.height else []) == want


@pytest.mark.parametrize("state", STATES)
def test_the_python_groups_count_each_event(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    hashes = ["0000000000000000", "0000000000000001", "1", "0"]
    lines = [_line(k, f',"fhash":"{h}"', ts=TOP, dur=0) for k, h in enumerate(hashes)]
    _write(path, [*lines, _line(9, f',"fhash":"{hashes[0]}"', pid="null")])
    viewer = _open(path, tmp_path, state)
    assert viewer.group_by().agg("count").collect()["count"].to_list() == [5]
    groups = viewer.group_by("fhash").agg("count").collect()
    got = dict(zip(groups["fhash"].to_list(), groups["count"].to_list(), strict=True))
    assert got == {hashes[0]: 2} | dict.fromkeys(hashes[1:], 1)


HASHES = ("0000000000000000", "0000000000000001", "1", "0", "00", "abcdef0123456789")


@pytest.mark.parametrize("state", STATES)
def test_a_file_hash_keeps_its_text(tmp_path, state):
    hashes = [*HASHES, "ABCDEF0123456789"]
    lines = [_line(k, f',"fhash":"{h}"') for k, h in enumerate(hashes)]
    for text in ("group fhash { n = count() }", "group fhash, name { n = count() }"):
        groups = _ask(tmp_path, lines, state, text)
        got = dict(zip(groups["fhash"], groups["n"], strict=True))
        assert got == dict.fromkeys(hashes, 1), text
    count = _ask(tmp_path, lines, state, "agg { n = count_distinct(fhash) }")
    assert count["n"] == [len(hashes)]


@pytest.mark.parametrize("state", STATES)
def test_a_window_compares_whole_numbers(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    times = [2**53 + k for k in range(8)] + [2**63 + k for k in (0, 1, 2)] + [TOP - 1, TOP]
    _write(path, [_line(k, ts=ts, dur=0) for k, ts in enumerate(times)])
    viewer = _open(path, tmp_path, state)
    for low, high in (
        (2**53 + 2, 2**53 + 4),
        (2**53 + 3, 2**53 + 4),
        (2**53 + 5, 2**53 + 6),
        (2**53 + 1, 2**53 + 7),
        (2**63 - 1, 2**63 + 2),
        (2**63 + 1, 2**63 + 2),
        (TOP - 1, TOP),
    ):
        want = [k for k, ts in enumerate(times) if low <= ts < high]
        window = viewer.time_range(low, high)
        for text in ("select args.k", "where args.k >= 0 | select args.k"):
            frame = window.duql(text).collect()
            got = frame["args.k"].to_list() if frame.height else []
            assert got == want, (low, high, text)
        count = window.duql("agg { n = count() }").collect()
        assert sum(count["n"].to_list()) == len(want), (low, high)


@pytest.mark.parametrize("state", STATES)
def test_a_lane_is_its_keys(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    pids = ["null", 11906007993592129047]
    lines = [_line(k, pid=p, ts=10 + k, dur=9 - 2 * k) for k, p in enumerate(pids)]
    _write(path, lines)
    frame = _open(path, tmp_path, state).call_tree().collect()
    assert frame["level"].to_list() == [0, 0]


@pytest.mark.parametrize("state", STATES)
def test_a_lane_field_keeps_its_fraction_and_its_type(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    values = ["1.25", "1.5", '"1"', "1", "null", "true", '"true"', str(2**64 - 1), "-1"]
    lines = [_line(k, f',"lane":{v}', ts=10 + k, dur=40 - 2 * k) for k, v in enumerate(values)] + [
        _line(len(values), ',"lane":1.0', ts=20 + len(values), dur=1)
    ]
    _write(path, lines)
    viewer = _open(path, tmp_path, state)
    frame = viewer.call_tree(partition=["args.lane"]).collect()
    levels = dict(zip(frame["ts"].to_list(), frame["level"].to_list(), strict=True))
    assert levels == {10 + k: 0 for k in range(len(values))} | {20 + len(values): 1}


@pytest.mark.parametrize("state", STATES)
def test_a_call_tree_holds_the_largest_times(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    spans = [(2**63, 100), (2**63 + 10, 5), (5, 1), (TOP - 10, TOP), (TOP - 5, 3)]
    _write(path, [_line(k, ts=ts, dur=dur) for k, (ts, dur) in enumerate(spans)])
    frame = _open(path, tmp_path, state).call_tree().collect()
    got = zip(*(frame[name].to_list() for name in ("ts", "dur", "level")), strict=True)
    assert list(got) == [
        (5, 1, 0),
        (2**63, 100, 0),
        (2**63 + 10, 5, 1),
        (TOP - 10, TOP, 0),
        (TOP - 5, 3, 1),
    ]


@pytest.mark.parametrize("state", STATES)
def test_a_filter_at_the_largest_time_hides_no_chunk(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    times = [5, TOP - 1, TOP]
    _write(path, [_line(k, ts=ts, dur=0) for k, ts in enumerate(times)])
    viewer = _open(path, tmp_path, state)
    for bound in (TOP, TOP - 1, TOP - 2):
        for op, test in (
            (">=", lambda ts, b: ts >= b),
            (">", lambda ts, b: ts > b),
            ("<=", lambda ts, b: ts <= b),
            ("<", lambda ts, b: ts < b),
            ("==", lambda ts, b: ts == b),
        ):
            want = [k for k, ts in enumerate(times) if test(ts, bound)]
            frame = viewer.duql(f"where ts {op} $b | select args.k", b=bound).collect()
            assert (frame["args.k"].to_list() if frame.height else []) == want, (op, bound)


OVERLAPS = (
    (7, 2**63 - 1),
    (7, TOP),
    (7, 33),
    (7, 34),
    (40, 0),
    (45, 2),
    (50, 9),
    (0, 2**63),
    (2**63 - 1, 2),
    (2**63, 0),
    (2**63 + 5, 1),
    (2**63 + 20, TOP),
    (TOP - 1, 1),
    (TOP, 0),
    (TOP, TOP),
    (10, -5),
    (60, -5),
    (TOP - 3, -1),
)


@pytest.mark.parametrize("state", STATES)
def test_an_overlap_compares_a_sum_past_the_range(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    lines = [_line(k, ts=ts, dur=dur) for k, (ts, dur) in enumerate(OVERLAPS)]
    _write(path, [*lines, _line(90, ts="null"), _line(91, ts=7, dur="null")])
    viewer = _open(path, tmp_path, state)
    # A duration below zero does not fit its field and reads as null.
    spans = [(k, ts, dur) for k, (ts, dur) in enumerate(OVERLAPS) if dur >= 0]
    for low, high in (
        (40, 50),
        (7, 8),
        (0, 1),
        (2**63 - 2, 2**63),
        (2**63 - 1, 2**63),
        (2**63, 2**63 + 6),
        (2**63 + 6, 2**63 + 21),
        (TOP - 1, TOP),
        (TOP, TOP),
    ):
        want = [k for k, ts, dur in spans if ts < high and ts + dur > low]
        stage = "time_range $low .. $high overlap | select args.k"
        # A sort ends the scan, so the stage reads the columns.
        columns = f"select ts, dur, args.k | sort args.k | {stage}"
        for text in (stage, columns):
            if text == columns and high >= 2**63:
                with pytest.raises(ValueError, match="above int64"):
                    viewer.duql(text, low=low, high=high).collect()
                continue
            frame = viewer.duql(text, low=low, high=high).collect()
            got = frame["args.k"].to_list() if frame.height else []
            assert got == want, (low, high, text)
    for low in (0, 7, 40, 2**63 - 1):
        want = [k for k, ts, dur in spans if ts + dur > low]
        stage = "time_range $low .. overlap | select args.k"
        for text in (stage, f"select ts, dur, args.k | sort args.k | {stage}"):
            frame = viewer.duql(text, low=low).collect()
            assert frame["args.k"].to_list() == want, (low, text)


@pytest.mark.parametrize("state", STATES)
def test_a_duration_literal_keeps_each_digit(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    times = [2**53 + k for k in range(4)] + [2**53 * 1000, 2**53 * 1000 + 1000]
    _write(path, [_line(k, ts=ts, dur=0) for k, ts in enumerate(times)])
    viewer = _open(path, tmp_path, state)
    odd = 2**53 + 1
    for text, want in (
        (f"time_range {odd}us .. {odd + 1}us", [1]),
        (f"time_range {odd - 1}us + 1us .. {odd - 1}us + 2us", [1]),
        (f"time_range {2 * odd}us / 2 .. 2 * {odd + 1}us - {odd + 1}us", [1]),
        (f"time_range {odd}000ns .. {odd + 1}000ns", [1]),
        (f"time_range {odd}us .. {odd + 1}us overlap", []),
        (f"time_range {odd - 1}us .. {odd + 1}us overlap", [1]),
        (f"time_range {odd - 1}ms .. {odd}ms", [4]),
        (f"where ts >= {odd}us and ts < {odd + 1}us", [1]),
        (f"where ts == {odd}ms", [5]),
    ):
        frame = viewer.duql(f"{text} | select args.k").collect()
        assert (frame["args.k"].to_list() if frame.height else []) == want, text
    with pytest.raises(ValueError, match="low <= high"):
        viewer.duql(f"time_range {odd}us .. {odd - 1}us").collect()


@pytest.mark.parametrize("state", STATES)
def test_an_overlap_takes_the_smallest_duration(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    low = -(2**63)
    spans = [(2**63 + 1, low), (2**63, low), (2**63 + 1, low + 1), (5, low), (5, 1)]
    _write(path, [_line(k, ts=ts, args=f',"d":{dur}') for k, (ts, dur) in enumerate(spans)])
    viewer = _open(path, tmp_path, state)
    text = "select ts, args.k, dur = args.d | sort args.k | time_range 0 .. overlap | select args.k"
    frame = viewer.duql(text).collect()
    assert frame["args.k"].to_list() == [k for k, (ts, dur) in enumerate(spans) if ts + dur > 0]


@pytest.mark.parametrize("state", STATES)
def test_a_decimal_duration_is_the_time_it_spells(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    big = 1700000000000008
    times = [0, 2006, 2007, 2008, big - 1, big, big + 1]
    _write(path, [_line(k, ts=ts, dur=ts % 5000) for k, ts in enumerate(times)])
    viewer = _open(path, tmp_path, state)
    for text, want in (
        ("time_range 0 .. 2.007ms", [0, 1]),
        ("time_range 2.007ms .. 2.008ms", [2]),
        ("time_range 0.002007s .. 2.0080ms", [2]),
        (f"time_range 0 .. 2.007{'0' * 33}ms", [0, 1]),
        ("time_range 2.0065ms .. 2.0075ms", [2]),
        ("time_range 2ms + 0.007ms .. 2.008ms", [2]),
        ("where ts == 2.007ms", [2]),
        ("where ts < 2.007ms", [0, 1]),
        ("where dur == 2.007ms", [2]),
        ("where dur > 2.007ms and ts < 1s", [3]),
        (f"time_range {big}.000us .. {big}.5us", [5]),
        (f"time_range {big} * 1000000 / 1000000 .. {big + 1}", [5]),
        (f"time_range {big} * 1000000 * 1000000 / 1000000000000 .. {big + 1}", [5]),
        (f"time_range -(-{big} * 1000000) / 1000000 .. {big + 1}", [5]),
    ):
        frame = viewer.duql(f"{text} | select args.k").collect()
        assert (frame["args.k"].to_list() if frame.height else []) == want, text


@pytest.mark.parametrize("state", STATES)
def test_a_call_tree_nests_spans_that_end_past_the_range(tmp_path, state):
    path = tmp_path / "t.pfw.gz"
    spans = [(TOP - 1, 2), (TOP, 1), (TOP, 0)]
    _write(path, [_line(k, ts=ts, dur=dur) for k, (ts, dur) in enumerate(spans)])
    viewer = _open(path, tmp_path, state)
    frame = viewer.call_tree().collect()
    assert list(zip(frame["ts"].to_list(), frame["dur"].to_list(), strict=True)) == spans
    assert frame["level"].to_list() == [0, 1, 2]
    assert frame["parent_id"].to_list() == [-1, 0, 1]


@pytest.mark.parametrize("state", STATES)
def test_distinct_arg_hashes_are_all_kept(tmp_path, state):
    lines = [_line(k, f',"fhash":"{h}"') for k, h in enumerate("abab")]
    for text in ("select args.fhash | distinct", "distinct args.fhash"):
        (values,) = _ask(tmp_path, lines, state, text).values()
        assert sorted(values) == ["a", "b"], text


@pytest.mark.parametrize("state", STATES)
def test_a_null_id_is_no_distinct_id(tmp_path, state):
    lines = [_line(0, pid="null", tid="[]"), _line(1, pid=5, tid=6), _line(2, pid=0, tid=0)]
    for field, want in (("pid", 2), ("tid", 2)):
        got = _ask(tmp_path, lines, state, f"agg {{ n = count_distinct({field}) }}")
        assert got["n"] == [want], field


PHASES = ('"X"', '"C"', '"i"', "5", '"5"', "1.0", "[1]", '"B"')


@pytest.mark.parametrize("state", STATES)
def test_an_unknown_phase_reads_the_same_in_a_term(tmp_path, state):
    lines = [_line(k, ph=ph) for k, ph in enumerate(PHASES)]
    for literal in ('"X"', "1", "2", '"i"', "5", '"5"', "1.0", "5.0", '"B"'):
        for op in ("==", "!="):
            plain = _ask(tmp_path, lines, state, f"where ph {op} {literal} | select args.k")
            term = _ask(
                tmp_path, lines, state, f"where if(ph {op} {literal}, 1, 0) == 1 | select args.k"
            )
            assert term == plain, (op, literal)
        plain = _ask(tmp_path, lines, state, f"where ph in [{literal}] | select args.k")
        term = _ask(
            tmp_path, lines, state, f"where if(ph in [{literal}], 1, 0) == 1 | select args.k"
        )
        assert term == plain, literal
        listed = _ask(tmp_path, lines, state, f"where ph in [{literal}, args.none] | select args.k")
        assert listed == plain, literal


@pytest.mark.parametrize("state", STATES)
def test_only_the_numbers_of_phases_have_an_order(tmp_path, state):
    lines = [_line(k, ph=ph) for k, ph in enumerate(PHASES)]
    for where, want in (
        ('ph > "X"', []),
        ('ph <= "X"', []),
        ('ph < "Z"', []),
        ("ph >= 1", [0, 1, 5]),
        ("ph < 9", [0, 1, 5]),
        ("ph between 1 and 9", [0, 1, 5]),
        ('ph between "A" and "z"', []),
    ):
        for text in (where, f"if({where}, 1, 0) == 1"):
            for query in (f"where {text} | select args.k", f"select args.k, ph | where {text}"):
                got = _ask(tmp_path, lines, state, query)
                assert got.get("args.k", []) == want, query


@pytest.mark.parametrize("state", STATES)
def test_an_unknown_phase_is_null_in_a_formula(tmp_path, state):
    lines = [_line(k, ph=ph) for k, ph in enumerate(PHASES)]
    unknown = [2, 3, 4, 6, 7]
    for where, want in (
        ('coalesce(ph, ph) > "X"', []),
        ('coalesce(ph, ph) == "i"', []),
        ("(ph ?? 9) == 9", unknown),
        ("if(ph == 1, ph, 9) == 9", [1, *unknown]),
        ("ph + 0 == 1", [0, 5]),
    ):
        for query in (f"where {where} | select args.k", f"select args.k, ph | where {where}"):
            assert _ask(tmp_path, lines, state, query).get("args.k", []) == want, query


@pytest.mark.parametrize("state", STATES)
def test_no_warning_for_a_record_that_the_source_leaves_out(tmp_path, capfd, state):
    path = tmp_path / "t.pfw.gz"
    odd = {1: '"C"', 2: "null", 3: '"M"', 4: None}
    _write(
        path, [_line(k, ph=odd.get(k, '"X"'), pid='"abc"' if k in odd else 1) for k in range(40)]
    )
    for phase, source in (
        ("events", "data"),
        ("counters", "data"),
        ("any", "data"),
        ("any", "all"),
    ):
        found = {}
        for at in ("none", state):
            capfd.readouterr()
            viewer = _open(path, tmp_path, at).phase(phase)
            viewer.duql(f"from {source} | group pid {{ n = count() }}").collect()
            found[at] = re.findall(r"(\d+) value\(s\) of built-in", capfd.readouterr().err)
        assert found[state] == found["none"], (phase, source)
        if phase == "events":
            assert found["none"] == []
