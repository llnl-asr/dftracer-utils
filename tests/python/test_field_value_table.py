# SPDX-License-Identifier: MIT
"""One table for the value of a built-in field: a filter, a column, a key and an
aggregate read the same value, with no index and with each kind of index."""

import gzip
import json
import re
import tempfile
from decimal import Decimal, InvalidOperation

import pytest

import dftracer.utils as dftu

CHUNK = 64 * 1024
# Plain records around the odd ones, so an index has chunks to leave out.
PLAIN = 1200
FIRST_ODD = 500

MISSING = object()

# The JSON text of each shape of value.
SHAPES = {
    "missing": MISSING,
    "null": "null",
    "empty_object": "{}",
    "empty_list": "[]",
    "empty_text": '""',
    "text": '"POSIX"',
    "text_7": '"7"',
    "text_space_7": '" 7"',
    "text_7.5": '"7.5"',
    "text_abc": '"abc"',
    "5": "5",
    "-1": "-1",
    "7.5": "7.5",
    "70e0": "70e0",
    "700": "700",
    "text_7e2": '"7e2"',
    "escaped_700": r'"\u003700"',
    "text_1e3": '"1e3"',
    "2^53": str(2**53),
    "2^53+1": str(2**53 + 1),
    "2^63": str(2**63),
    "2^64-1": str(2**64 - 1),
    "2^64": str(2**64),
    "true": "true",
    "list": "[1,2]",
    "object": '{"a":1}',
}

NUMBERS = ("pid", "tid", "ts", "dur")
TEXTS = ("name", "cat", "fhash", "hhash")

UNFIT = object()


def _whole(text):
    try:
        number = Decimal(text)
    except InvalidOperation:
        return UNFIT
    if not number.is_finite() or number != number.to_integral_value():
        return UNFIT
    return int(number) if 0 <= number < 2**64 else UNFIT


def _convert(field, text):
    """The value the table gives one JSON text, or UNFIT."""
    value = json.loads(text)
    if value is None or value == {} or value == []:
        return None
    if field in NUMBERS:
        if isinstance(value, str):
            is_number = value != "" and value.strip() == value
            return _whole(value) if is_number else UNFIT
        if isinstance(value, (bool, list, dict)):
            return UNFIT
        return _whole(text)
    if isinstance(value, str):
        return value
    return UNFIT if isinstance(value, (list, dict)) else text


def _held(root, arg, key):
    """The first of the places that has a value: the field at the root, the arg and
    the root key that spells the arg."""
    return next((text for text in (root, arg, key) if text is not MISSING), MISSING)


def expected(field, root, arg, key):
    text = _held(root, arg, key)
    if text is MISSING:
        return None
    value = _convert(field, text)
    return None if value is UNFIT else value


def is_unfit(field, root, arg, key):
    text = _held(root, arg, key)
    return text is not MISSING and _convert(field, text) is UNFIT


# The JSON text of the field at the root, in args and at the root key "args.<field>".
PLACES = (
    [
        (text, arg, MISSING)
        for text in SHAPES.values()
        for arg in (MISSING, "9")
        if not (text is MISSING and arg is MISSING)
    ]
    + [(MISSING, text, MISSING) for text in SHAPES.values()]
    + [(MISSING, MISSING, text) for text in SHAPES.values() if text is not MISSING]
    + [(MISSING, "null", "9"), (MISSING, "8", "9"), ("null", MISSING, "9")]
)


def _line(k, field=None, root=MISSING, arg=MISSING, key=MISSING, has_args=True):
    top = {
        "id": str(k),
        "seq": str(k),
        "name": '"read"',
        "cat": '"POSIX"',
        "pid": str(1 + k % 5),
        "tid": "1",
        "ts": str(1000 + k),
        "dur": "3",
        "ph": '"X"',
    }
    args = {"fhash": '"f1"', "hhash": '"h1"', "k": str(k)}
    if field is not None:
        top.pop(field, None)
        args.pop(field, None)
        if root is not MISSING:
            top[field] = root
        if arg is not MISSING:
            args[field] = arg
        if key is not MISSING:
            top[f"args.{field}"] = key
    body = ",".join(f'"{key}":{text}' for key, text in args.items())
    head = ",".join(f'"{key}":{text}' for key, text in top.items())
    if not has_args:
        return f"{{{head}}}\n"
    return f'{{{head},"args":{{{body}}}}}\n'


def write(path, field):
    """Plain records with one odd record for each place of `field` among them,
    and the table's value by the number of each odd record."""
    values = {}
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(FIRST_ODD):
            f.write(_line(k))
        for i, place in enumerate(PLACES):
            k = FIRST_ODD + i
            values[k] = expected(field, *place)
            f.write(_line(k, field, *place))
        for k in range(FIRST_ODD + len(PLACES), PLAIN):
            f.write(_line(k))
    return values


def build_index(path, index, interval_ms=5000):
    bloom = dftu.index.BloomConfig(fields=["pid", "tid", "name", "cat"])
    with dftu.index.Indexer(
        [str(path)],
        index_dir=str(index),
        require_bloom=bloom,
        checkpoint_size=CHUNK,
        aggregation_config=dftu.index.AggregationConfig(time_interval_ms=interval_ms),
    ) as indexer:
        indexer.build()


# "cold" is an index folder with nothing in it for each query, "warm" an index
# of the default time buckets and "tier" one with buckets of a millisecond.
STATES = ("none", "cold", "warm", "tier")


class ColdViewer:
    """A new viewer with an empty index folder for each query."""

    def __init__(self, path, tmp):
        self._path, self._tmp = path, tmp

    def __getattr__(self, name):
        index = tempfile.mkdtemp(dir=self._tmp)
        return getattr(dftu.trace.TraceViewer(str(self._path), index_dir=index), name)


def open_state(path, tmp, state):
    if state == "none":
        return dftu.trace.TraceViewer(str(path))
    if state == "cold":
        return ColdViewer(path, tmp)
    index = tmp / f"idx_{state}"
    if not index.exists():
        index.mkdir()
        build_index(path, index, 1 if state == "tier" else 5000)
    return dftu.trace.TraceViewer(str(path), index_dir=str(index))


def _literal(value):
    return json.dumps(value) if isinstance(value, str) else str(value)


def all_values(field, odd):
    """The table's value of `field` for every record."""
    out = {}
    for k in range(PLAIN):
        if k in odd:
            out[k] = odd[k]
            continue
        record = json.loads(_line(k))
        out[k] = record.get(field, record["args"].get(field))
    return out


def _keep(viewer, text):
    frame = viewer.duql(f"{text} | select args.k").collect()
    return sorted(frame["args.k"].to_list()) if frame.height else []


def _where_cases(field, values):
    # Each value of the odd records and of a few plain ones, which differ only in ts.
    asked = [*range(FIRST_ODD - 5, FIRST_ODD + len(PLACES) + 5), 0, PLAIN - 1]
    distinct = sorted({values[k] for k in asked} - {None}, key=str)
    for value in distinct:
        if isinstance(value, int) and value >= 2**63:
            continue
        literal = _literal(value)
        same = [k for k, v in values.items() if v == value]
        other = [k for k, v in values.items() if v is not None and v != value]
        yield f"{field} == {literal}", same
        yield f"{field} != {literal}", other
        yield f"not ({field} == {literal})", other
        yield f"{field} in [{literal}]", same
        yield f"{field} not in [{literal}]", other
    present = [k for k, v in values.items() if v is not None]
    yield f"{field} is not null and {field} is not missing", present
    absent = [k for k, v in values.items() if v is None]
    yield f"{field} is null or {field} is missing", absent
    if field in NUMBERS:
        yield f"{field} >= 0", present
        yield f"{field} < 0", []
        yield f'{field} == "7"', []
        yield f"{field} > {2**63 - 1}", [k for k in present if values[k] > 2**63 - 1]
        yield f"{field} < 8", [k for k in present if values[k] < 8]
    else:
        yield f'{field} >= ""', present
        yield f"{field} == 5", []


@pytest.fixture(scope="module", params=NUMBERS + TEXTS)
def table(request, tmp_path_factory):
    field = request.param
    tmp = tmp_path_factory.mktemp(field)
    path = tmp / "odd.pfw.gz"
    odd = write(path, field)
    return field, path, tmp, all_values(field, odd)


@pytest.mark.parametrize("state", STATES)
def test_a_filter_reads_the_table(table, state):
    field, path, tmp, values = table
    wrong = []
    viewer = open_state(path, tmp, state)
    for where, want in _where_cases(field, values):
        got = _keep(viewer, f"where {where}")
        if got != want:
            wrong.append((where, sorted(set(got) ^ set(want))[:12]))
    assert wrong == []


@pytest.mark.parametrize("state", STATES)
def test_a_column_reads_the_table(table, state):
    field, path, tmp, values = table
    frame = open_state(path, tmp, state).duql(f"select args.k, {field}").collect()
    got = dict(zip(frame["args.k"].to_list(), frame[field].to_list(), strict=True))
    assert got == values


@pytest.mark.parametrize("state", STATES)
def test_a_filter_after_a_select_reads_the_table(table, state):
    field, path, tmp, values = table
    wrong = []
    viewer = open_state(path, tmp, state)
    for where, want in _where_cases(field, values):
        frame = viewer.duql(f"select args.k, {field} | where {where}").collect()
        got = sorted(frame["args.k"].to_list()) if frame.height else []
        if got != want:
            wrong.append((where, sorted(set(got) ^ set(want))[:12]))
    assert wrong == []


def _counts(values):
    out = {}
    for v in values:
        out[v] = out.get(v, 0) + 1
    return out


@pytest.mark.parametrize("state", STATES)
def test_a_group_and_a_distinct_read_the_table(table, state):
    field, path, tmp, values = table
    viewer = open_state(path, tmp, state)
    want = _counts(values.values())
    frame = viewer.duql(f"group {field} {{ n = count() }}").collect()
    keys = frame[field].to_list()
    assert len(keys) == len(set(keys))
    assert dict(zip(keys, frame["n"].to_list(), strict=True)) == want
    distinct = viewer.duql(f"select {field} | distinct").collect()[field].to_list()
    assert sorted(distinct, key=str) == sorted(want, key=str)


@pytest.mark.parametrize("state", STATES)
def test_a_sort_reads_the_table(table, state):
    field, path, tmp, values = table
    viewer = open_state(path, tmp, state)
    present = sorted(v for v in values.values() if v is not None)
    for text in (f"select {field} | sort {field}", f"sort {field} | select {field}"):
        got = viewer.duql(text).collect()[field].to_list()
        assert [v for v in got if v is not None] == present
        assert len(got) == len(values)


@pytest.mark.parametrize("state", STATES)
def test_an_aggregate_reads_the_table(table, state):
    field, path, tmp, values = table
    viewer = open_state(path, tmp, state)
    present = [v for v in values.values() if v is not None]
    frame = viewer.duql(
        f"agg {{ n = count({field}), low = min({field}), high = max({field}), "
        f"u = count_distinct({field}) }}"
    ).collect()
    got = {name: frame[name].to_list()[0] for name in ("n", "low", "high", "u")}
    want = {
        "n": len(present),
        "low": min(present),
        "high": max(present),
        "u": len(set(present)),
    }
    assert got == want


@pytest.mark.parametrize("state", STATES)
def test_a_join_key_reads_the_table(table, state):
    field, path, tmp, values = table
    viewer = open_state(path, tmp, state)
    want = {v: n for v, n in _counts(values.values()).items() if v is not None}
    text = (
        f"let t = from data | group {field} {{ n = count() }}; "
        f"from data | select args.k, {field} | lookup t on {field} inner | expand t"
    )
    frame = viewer.duql(text).collect()
    got = {
        k: (v, n)
        for k, v, n in zip(
            frame["args.k"].to_list(), frame[field].to_list(), frame["n"].to_list(), strict=True
        )
    }
    assert got == {k: (v, want[v]) for k, v in values.items() if v is not None}


@pytest.fixture(scope="module", params=NUMBERS + TEXTS)
def no_args(request, tmp_path_factory):
    """Records whose odd ones have no args object."""
    field = request.param
    tmp = tmp_path_factory.mktemp(f"no_args_{field}")
    path = tmp / "no_args.pfw.gz"
    values = {}
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(PLAIN):
            i = k - FIRST_ODD
            places = [(text, MISSING, MISSING) for text in SHAPES.values()]
            places += [(MISSING, MISSING, text) for text in SHAPES.values() if text is not MISSING]
            if 0 <= i < len(places):
                f.write(_line(k, field, *places[i], has_args=False))
                values[k] = expected(field, *places[i])
            else:
                f.write(_line(k))
                record = json.loads(_line(k))
                values[k] = record.get(field, record["args"].get(field))
    return field, path, tmp, values


@pytest.mark.parametrize("state", STATES)
def test_a_record_with_no_args_reads_the_table(no_args, state):
    field, path, tmp, values = no_args
    viewer = open_state(path, tmp, state)
    frame = viewer.duql(f"select seq, {field}").collect()
    assert dict(zip(frame["args.seq"].to_list(), frame[field].to_list(), strict=True)) == values
    groups = viewer.duql(f"group {field} {{ n = count() }}").collect()
    got = dict(zip(groups[field].to_list(), groups["n"].to_list(), strict=True))
    assert got == _counts(values.values())
    for where, want in _where_cases(field, values):
        kept = viewer.duql(f"where {where} | select seq").collect()
        assert (sorted(kept["args.seq"].to_list()) if kept.height else []) == want, where


# The JSON text of a ph, its number in a column, and the texts a filter of the
# record knows it by. "none" is a record that is no row, "M" a metadata record and
# None a ph that no text equals.
PHASES = {
    "missing": (MISSING, None, "none"),
    "null": ("null", None, "none"),
    "empty_object": ("{}", None, "none"),
    "empty_list": ("[]", None, "none"),
    "list": ("[1]", None, None),
    "object": ('{"a":1}', None, None),
    "X": ('"X"', 1, "X"),
    "C": ('"C"', 2, "C"),
    "A": ('"A"', 3, "A"),
    "text_1": ('"1"', 1, "X"),
    "text_2": ('"2"', 2, "C"),
    "text_3": ('"3"', 3, "A"),
    "1": ("1", 1, "X"),
    "2": ("2", 2, "C"),
    "3": ("3", 3, "A"),
    "1.0": ("1.0", 1, "X"),
    "M": ('"M"', 4, "M"),
    "text_4": ('"4"', 4, "M"),
    "4": ("4", 4, "M"),
    "4.0": ("4.0", 4, "M"),
    "i": ('"i"', None, "i"),
    "B": ('"B"', None, "B"),
    "empty_text": ('""', None, ""),
    "5": ("5", None, "5"),
}


@pytest.fixture(scope="module")
def phases(tmp_path_factory):
    """The number and the text of the ph of each record in a trace. Only the root
    holds a phase."""
    tmp = tmp_path_factory.mktemp("ph")
    path = tmp / "ph.pfw.gz"
    odd = [
        (text, arg, MISSING, shape) for text, *shape in PHASES.values() for arg in (MISSING, '"C"')
    ]
    odd += [(MISSING, MISSING, '"C"', (None, "none"))]
    records = {}
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(PLAIN):
            i = k - FIRST_ODD
            place, records[k] = (MISSING, MISSING, MISSING), (1, "X")
            if 0 <= i < len(odd):
                *place, (number, text) = odd[i]
                records[k] = (number, text)
                f.write(_line(k, "ph", *place))
            else:
                f.write(_line(k))
    return path, tmp, records


def _rows(records):
    """The records that are rows of the data."""
    return {k: v for k, v in records.items() if v[1] not in ("none", "M")}


@pytest.mark.parametrize("state", STATES)
def test_ph_reads_as_a_number_and_an_unknown_one_keeps_its_event(phases, state):
    path, tmp, records = phases
    values = _rows(records)
    viewer = open_state(path, tmp, state)
    frame = viewer.duql("select args.k, ph").collect()
    got = dict(zip(frame["args.k"].to_list(), frame["ph"].to_list(), strict=True))
    assert got == {k: number for k, (number, _) in values.items()}
    want = _counts(number for number, _ in values.values())
    groups = viewer.duql("group ph { n = count() }").collect()
    assert dict(zip(groups["ph"].to_list(), groups["n"].to_list(), strict=True)) == want
    assert viewer.duql("agg { n = count() }").collect()["n"].to_list() == [len(values)]


@pytest.mark.parametrize("state", STATES)
def test_a_ph_filter_takes_letters_and_numbers(phases, state):
    path, tmp, records = phases
    values = _rows(records)
    viewer = open_state(path, tmp, state)
    wrong = []

    def check(text, want):
        frame = viewer.duql(text).collect()
        got = sorted(frame["args.k"].to_list()) if frame.height else []
        if got != sorted(want):
            wrong.append((text, sorted(set(got) ^ set(want))[:12]))

    for number, letter in ((1, "X"), (2, "C"), (3, "A")):
        same = [k for k, (_, text) in values.items() if text == letter]
        other = [k for k, (_, text) in values.items() if text not in (letter, None)]
        known = [k for k in other if values[k][0] is not None]
        for literal in (f'"{letter}"', f'"{number}"', str(number)):
            for where, want, after in (
                (f"ph == {literal}", same, same),
                (f"ph in [{literal}]", same, same),
                (f"ph != {literal}", other, known),
                (f"ph not in [{literal}]", other, known),
                (f"not (ph == {literal})", other, known),
            ):
                check(f"where {where} | select args.k", want)
                check(f"select args.k, ph | where {where}", after)
            renamed = f"select args.k, p = ph | where p == {literal}"
            check(renamed, same)
    for text in ("i", "B", "", "5"):
        want = [k for k, (_, t) in values.items() if t == text]
        check(f'where ph == "{text}" | select args.k', want)
        check(f'select args.k, ph | where ph == "{text}"', [])
    unknown = [k for k, (number, _) in values.items() if number is None]
    check("select args.k, ph | where ph is null", unknown)
    assert wrong == []


@pytest.mark.parametrize("state", STATES)
def test_all_reads_every_record(phases, state):
    path, tmp, records = phases
    viewer = open_state(path, tmp, state)
    frame = viewer.duql("from all | select args.k, ph").collect()
    got = dict(zip(frame["args.k"].to_list(), frame["ph"].to_list(), strict=True))
    assert got == {k: number for k, (number, _) in records.items()}
    count = viewer.duql("from all | agg { n = count() }").collect()
    assert count["n"].to_list() == [len(records)]
    # A record that is no row is in no zone of an index.
    none = [k for k, (_, text) in records.items() if text == "none"]
    for k in none:
        for where in (f"ts == {1000 + k}", f"args.k == {k}"):
            kept = viewer.duql(f"from all | where {where} | select args.k").collect()
            assert kept["args.k"].to_list() == [k], where
    meta = [k for k, (number, _) in records.items() if number == 4]
    for where in ('ph == "M"', "ph == 4", 'ph == "4"'):
        kept = viewer.duql(f"from all | where {where} | select args.k").collect()
        assert sorted(kept["args.k"].to_list()) == meta, where


@pytest.mark.parametrize("state", STATES)
def test_a_term_reads_ph_as_a_filter_does(phases, state):
    path, tmp, records = phases
    values = _rows(records)
    viewer = open_state(path, tmp, state)
    for letter, number in (("X", 1), ("C", 2), ("A", 3)):
        same = [k for k, (n, _) in values.items() if n == number]
        for where in (
            f'if(ph == "{letter}", 1, 0) == 1',
            f'if("{letter}" == ph, 1, 0) == 1',
            f'if(ph == "{number}", 1, 0) == 1',
            f'if(ph != "{letter}", 1, 0) == 0 and ph is not null',
            f'ph in ["{letter}", args.none]',
            f"if(ph == {number}, 1, 0) == 1",
        ):
            for text in (
                f"where {where} | select args.k",
                f"select args.k, args.none, ph | where {where}",
            ):
                frame = viewer.duql(text).collect()
                got = sorted(frame["args.k"].to_list()) if frame.height else []
                assert got == same, text


@pytest.mark.parametrize("state", STATES)
def test_ph_among_args_is_an_arg(phases, state):
    path, tmp, records = phases
    viewer = open_state(path, tmp, state)
    odd = range(FIRST_ODD, FIRST_ODD + 2 * len(PHASES))
    want = [k for i, k in enumerate(odd) if i % 2 == 1 and records[k][1] not in ("none", "M")]
    got = viewer.duql('where args.ph == "C" | select args.k').collect()["args.k"].to_list()
    assert sorted(got) == want


@pytest.mark.parametrize("state", STATES)
def test_an_index_step_and_the_field_are_two_values(tmp_path, state):
    path = tmp_path / "steps.pfw.gz"
    odd = {0: ("pid", "[7]"), 1: ("name", "[1,2]"), 2: ("pid", "7")}
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(PLAIN):
            f.write(_line(k, *odd.get(k - FIRST_ODD, ())))
    viewer = open_state(path, tmp_path, state)
    for where, want in (
        ("pid is null and pid[-1] == 7", [0]),
        ("pid[-1] == 7 and pid is null", [0]),
        ("pid is null and pid[0] == 7", [0]),
        ('name == "x" or name[0] == 1', [1]),
        ('name[0] == 1 or name == "x"', [1]),
        ("name is null and name[-1] == 2", [1]),
    ):
        assert _keep(viewer, f"where {where}") == [FIRST_ODD + k for k in want], where


@pytest.mark.parametrize("state", STATES)
@pytest.mark.parametrize("field", ["fhash", "hhash"])
def test_an_arg_hash_reads_as_any_other_arg(tmp_path, state, field):
    # The text of the field at the root, in args and at "args.<field>".
    shapes = [
        (MISSING, "5", MISSING),
        ('"r"', '"a"', MISSING),
        ('"s"', '"s"', MISSING),
        ('"r"', "5", MISSING),
        ('"r"', MISSING, MISSING),
        ('"r"', "null", MISSING),
        ("null", '"a"', MISSING),
        ("5", '"a"', MISSING),
        ('"r"', MISSING, '"a"'),
        (MISSING, "true", MISSING),
        (MISSING, "[]", MISSING),
        (MISSING, "7.5", MISSING),
    ]
    lines = []
    for k in range(PLAIN):
        i = k - FIRST_ODD
        lines.append(_line(k, field, *shapes[i]) if 0 <= i < len(shapes) else _line(k))
    viewers = {}
    for name in (field, "tag"):
        path = tmp_path / f"{name}.pfw.gz"
        with gzip.open(path, "wt") as f:
            f.write("[\n")
            for line in lines:
                f.write(line.replace(f'"{field}"', f'"{name}"').replace(f".{field}", f".{name}"))
        (tmp_path / name).mkdir()
        viewers[name] = open_state(path, tmp_path / name, state)

    def ask(text):
        found = []
        for name, viewer in viewers.items():
            frame = viewer.duql(text.replace("HASH", f"args.{name}")).collect()
            found.append([frame[column].to_list() for column in frame.columns])
        assert found[0] == found[1], text
        return found[0]

    ask("select args.k, HASH | sort args.k")
    # A scan tells the numbers of a mixed column apart, the trace fold does not.
    groups = []
    for name, viewer in viewers.items():
        frame = viewer.duql(f"group args.{name} {{ n = count() }}").collect()
        keys = [str(key) for key in frame[f"args.{name}"].to_list()]
        groups.append(dict(zip(keys, frame["n"].to_list(), strict=True)))
    assert groups[0] == groups[1]
    ask("select HASH | distinct | agg { n = count() }")
    for value in ("5", '"5"', '"a"', '"s"', "true", '"true"', "7.5"):
        ((kept),) = ask(f"where HASH == {value} | select args.k") or [[]]
        want = [
            FIRST_ODD + i
            for i, (_, arg, key) in enumerate(shapes)
            if value in (arg if arg is not MISSING else key,)
        ]
        assert kept == want, value
        ask(f"where HASH == {value} | agg {{ n = count() }}")
        ask(f"select args.k, HASH | where HASH == {value} | select args.k")


@pytest.mark.parametrize("state", STATES)
def test_a_column_of_an_arg_hash_keeps_its_type(tmp_path, state):
    path = tmp_path / "typed.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(4):
            f.write(
                f'{{"id":{k},"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":{k},"dur":1,'
                f'"ph":1,"args":{{"k":{k},"fhash":{k + 5},"hhash":{"true" if k else "false"}}}}}\n'
            )
    frame = open_state(path, tmp_path, state).duql("select args.fhash, args.hhash, fhash").collect()
    assert frame["args.fhash"].to_list() == [5, 6, 7, 8]
    assert frame["args.hhash"].to_list() == [False, True, True, True]
    assert frame["fhash"].to_list() == ["5", "6", "7", "8"]


NAMES = ("read", "write", "open64", "close", "fsync", "compute", "mkdir")


@pytest.fixture(scope="module")
def categories(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("io_cat")
    path = tmp / "io_cat.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(PLAIN):
            f.write(_line(k, "name", json.dumps(NAMES[k % len(NAMES)])))
    return path, tmp


@pytest.mark.parametrize("state", STATES)
@pytest.mark.parametrize("field", ["io_cat", "acc_pat"])
def test_a_computed_field_reads_the_same_in_each_stage(categories, state, field):
    path, tmp = categories
    viewer = open_state(path, tmp, state)
    frame = viewer.duql(f"select args.k, {field}").collect()
    values = dict(zip(frame["args.k"].to_list(), frame[field].to_list(), strict=True))
    assert len(values) == PLAIN and None not in values.values()
    for value in set(values.values()):
        want = [k for k, v in values.items() if v == value]
        literal = _literal(value)
        assert _keep(viewer, f"where {field} == {literal}") == want
        kept = viewer.duql(f"where {field} == {literal} | select {field}").collect()
        assert kept[field].to_list() == [value] * len(want)
        rest = [k for k in values if values[k] != value]
        assert _keep(viewer, f"where {field} != {literal}") == rest
    groups = viewer.duql(f"group {field} {{ n = count() }}").collect()
    counts = dict(zip(groups[field].to_list(), groups["n"].to_list(), strict=True))
    assert counts == _counts(values.values())
    ordered = viewer.duql(f"sort {field} | select {field}").collect()[field].to_list()
    assert ordered == sorted(values.values())


@pytest.mark.parametrize("state", STATES)
def test_an_arg_reads_the_root_key_of_its_full_name(tmp_path, state):
    path = tmp_path / "a.pfw.gz"
    # The root text of "args.a", the text of a in args, the value of args.a.
    shapes = [("5", None, 5), ("5", "6", 6), (None, "7", 7), ("5", "null", None)]
    values = {}
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(PLAIN):
            root, arg, values[k] = shapes[k % 4] if k % 40 < 4 else (None, None, None)
            top = "" if root is None else f'"args.a":{root},'
            args = f'"k":{k}' + ("" if arg is None else f',"a":{arg}')
            f.write(
                f'{{{top}"id":{k},"name":"read","cat":"POSIX","pid":1,"tid":1,'
                f'"ts":{1000 + k},"dur":3,"ph":"X","args":{{{args}}}}}\n'
            )
    viewer = open_state(path, tmp_path, state)
    frame = viewer.duql("select args.k, args.a").collect()
    got = dict(zip(frame["args.k"].to_list(), frame["args.a"].to_list(), strict=True))
    assert got == values
    for value in (5, 6, 7):
        want = [k for k, v in values.items() if v == value]
        assert _keep(viewer, f"where args.a == {value}") == want
        kept = viewer.duql(f"where args.a == {value} | select args.a").collect()
        assert kept["args.a"].to_list() == [value] * len(want)


@pytest.mark.parametrize("state", STATES)
def test_a_root_key_names_an_arg_of_a_record_with_no_args(tmp_path, state):
    path = tmp_path / "a.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(PLAIN):
            f.write(
                _line(k, "a", MISSING, MISSING, "5", has_args=False) if k % 40 == 0 else _line(k)
            )
    viewer = open_state(path, tmp_path, state)
    odd = list(range(0, PLAIN, 40))
    frame = viewer.duql("select seq, args.a").collect()
    got = dict(zip(frame["args.seq"].to_list(), frame["args.a"].to_list(), strict=True))
    assert got == {k: 5 if k % 40 == 0 else None for k in range(PLAIN)}
    kept = viewer.duql("where args.a == 5 | select seq").collect()
    assert kept["args.seq"].to_list() == odd
    total = viewer.duql("agg { s = sum(args.a), n = count(args.a) }").collect()
    assert (total["s"].to_list(), total["n"].to_list()) == ([5 * len(odd)], [len(odd)])
    groups = viewer.duql("group args.a { n = count() }").collect()
    counts = dict(zip(groups["args.a"].to_list(), groups["n"].to_list(), strict=True))
    assert counts == {5: len(odd), None: PLAIN - len(odd)}


@pytest.mark.parametrize("state", STATES)
def test_an_arg_with_the_name_of_a_field_stays_as_written(tmp_path, state):
    path = tmp_path / "args.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(PLAIN):
            odd = k % 50 == 0
            f.write(_line(k, "pid", "3", '"7"') if odd else _line(k))
    viewer = open_state(path, tmp_path, state)
    odd = list(range(0, PLAIN, 50))
    assert _keep(viewer, 'where args.pid == "7"') == odd
    assert _keep(viewer, "where args.pid == 7") == []
    assert _keep(viewer, "where pid == 7") == []
    frame = viewer.duql("where args.pid is not missing | select pid, args.pid").collect()
    assert frame["pid"].to_list() == [3] * len(odd)
    assert frame["args.pid"].to_list() == ["7"] * len(odd)


@pytest.mark.parametrize("state", STATES)
def test_a_time_range_leaves_out_an_event_with_no_time(tmp_path, state):
    path = tmp_path / "ts.pfw.gz"
    values = all_values("ts", write(path, "ts"))
    viewer = open_state(path, tmp_path, state)
    for low, high in ((0, 10), (1000, 1100), (0, 2**62)):
        frame = viewer.time_range(low, high).duql("select args.k").collect()
        got = sorted(frame["args.k"].to_list()) if frame.height else []
        assert got == [k for k, v in values.items() if v is not None and low <= v < high]


@pytest.mark.parametrize("state", STATES)
def test_a_null_field_counts_in_an_aggregate(tmp_path, state):
    path = tmp_path / "null.pfw.gz"
    odd = {"null": "null", "missing": MISSING, "empty": "[]", "unfit": '"abc"'}
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(PLAIN):
            shape = list(odd.values())[k - FIRST_ODD] if 0 <= k - FIRST_ODD < 4 else "1"
            f.write(_line(k, "pid", shape))
    viewer = open_state(path, tmp_path, state)
    for where, want in (
        ("pid is null", 3),
        ("pid is missing", 1),
        ("pid is null or pid is missing", 4),
        ("pid is not null", PLAIN - 3),
        ("pid is not missing", PLAIN - 1),
    ):
        text = f"where {where} | agg {{ n = count() }}"
        assert viewer.duql(text).collect()["n"].to_list() == [want], text
        kept = viewer.duql(f"where {where} | select args.k").collect()
        assert kept.height == want, where


@pytest.mark.parametrize("state", STATES)
@pytest.mark.parametrize("dur", ["-1", '"abc"', "null"])
def test_the_first_bucket_starts_at_the_first_time(tmp_path, state, dur):
    path = tmp_path / "origin.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(3 * PLAIN):
            f.write(_line(k, "dur", dur).replace('"ts":1000,', '"ts":7,') if k == 0 else _line(k))
    viewer = open_state(path, tmp_path, state)
    plan = viewer.time_bucket(100, normalize_to="min").group_by("time").agg("count")
    frame = plan.collect()
    assert min(int(t) for t in frame["time_bucket"].to_list()) == 7


NOTE = re.compile(r"(\d+) value\(s\) of built-in fields .* the first is '(\w+)' in (\S+):(\d+)")


def _cut(path, size):
    """Cuts the text of `path` into gzip members of `size` bytes, so that most
    of them open inside a line."""
    text = gzip.decompress(path.read_bytes())
    parts = (text[at : at + size] for at in range(0, len(text), size))
    path.write_bytes(b"".join(gzip.compress(part) for part in parts))


@pytest.mark.parametrize("mid_line", [False, True])
@pytest.mark.parametrize("field", NUMBERS + TEXTS)
def test_one_warning_counts_the_values_that_do_not_fit(tmp_path, capfd, field, mid_line):
    path = tmp_path / "odd.pfw.gz"
    write(path, field)
    if mid_line:
        _cut(path, 5000)
    unfit = [i for i, place in enumerate(PLACES) if is_unfit(field, *place)]
    # Line 1 is the bracket.
    want = [(str(len(unfit)), field, str(path), str(FIRST_ODD + unfit[0] + 2))]
    queries = [
        (f"select args.k, {field}", want),
        (f"group {field} {{ n = count() }}", want),
        (f"where {field} is null | agg {{ n = count() }}", want),
        ("select args.k", []),
        ("agg { n = count() }", []),
    ]
    if field in NUMBERS:
        queries += [(f"group ph {{ n = sum({field}) }}", want)]
    # As many scan states as there are chunks still give one line.
    for state in STATES:
        viewer = open_state(path, tmp_path, state)
        for query, lines in queries:
            capfd.readouterr()
            viewer.duql(query).collect()
            found = NOTE.findall(capfd.readouterr().err)
            assert found == lines, (state, query)


def test_no_warning_for_a_value_that_is_missing_or_converts(tmp_path, capfd):
    path = tmp_path / "fine.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(PLAIN):
            field, text = (
                [
                    ("pid", '"7"'),
                    ("name", "5"),
                    ("cat", "true"),
                    ("dur", "null"),
                    ("ts", MISSING),
                    ("ph", '"i"'),
                    ("tid", "7.0"),
                    ("dur", "[]"),
                ][k % 8]
                if k % 16 < 8 and k >= FIRST_ODD
                else (None, MISSING)
            )
            f.write(_line(k, field, text))
    viewer = dftu.trace.TraceViewer(str(path))
    viewer.duql("select pid, tid, ts, dur, name, cat, ph").collect()
    assert "do not fit" not in capfd.readouterr().err


@pytest.mark.parametrize("field", ["name", "cat", "pid", "tid", "ts", "ph"])
def test_a_trace_sink_refuses_a_null_with_the_row_and_the_field(tmp_path, field):
    path = tmp_path / "in.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(PLAIN):
            odd = '"i"' if field == "ph" else "null"
            f.write(_line(k, field, odd) if k == FIRST_ODD else _line(k))
    viewer = dftu.trace.TraceViewer(str(path))
    out = tmp_path / "out"
    with pytest.raises(dftu.errors.DFTUtilsError, match=f"row {FIRST_ODD}: .* {field} is null"):
        viewer.duql(f'from data | sink trace "{out.as_posix()}"').collect()


@pytest.mark.parametrize("state", STATES)
def test_a_call_tree_keeps_an_event_with_no_pid_apart(tmp_path, state):
    path = tmp_path / "tree.pfw.gz"
    top = 2**64 - 1
    # The inner event of each pair has the pid that a null one could stand for.
    pairs = [("null", str(top)), (str(top), "null"), ("null", "0"), ("null", "null")]
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for k in range(PLAIN):
            f.write(_line(k))
        for i, pair in enumerate(pairs):
            for pid, ts, dur in zip(pair, (10, 12), (9, 3), strict=True):
                f.write(
                    f'{{"ph":1,"name":"p{i}","cat":"c","pid":{pid},"tid":1,'
                    f'"ts":{10**6 * (i + 1) + ts},"dur":{dur},"args":{{}}}}\n'
                )
    frame = open_state(path, tmp_path, state).call_tree().collect()
    rows = {}
    for name, pid, level in zip(
        frame["name"].to_list(), frame["pid"].to_list(), frame["level"].to_list(), strict=True
    ):
        if name.startswith("p"):
            rows.setdefault(name, []).append((None if pid is None else pid % 2**64, level))
    key = str
    assert {name: sorted(held, key=key) for name, held in rows.items()} == {
        "p0": sorted([(None, 0), (top, 0)], key=key),
        "p1": sorted([(None, 0), (top, 0)], key=key),
        "p2": sorted([(None, 0), (0, 0)], key=key),
        "p3": sorted([(None, 0), (None, 1)], key=key),
    }
