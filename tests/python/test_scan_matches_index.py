# SPDX-License-Identifier: MIT
"""A query gives the rows a plain Python evaluation gives, with no index, with
an index built before it and with the one that a first query leaves."""

import gzip
import json
import shutil

import pytest

from dftracer.utils import index, schemas
from dftracer.utils.trace import TraceViewer

ROWS = 300
MEMBER = 25  # records per gzip member, one index chunk each
ODD = 140  # the one record that differs from the others
MISSING = object()


def write(path, records, mode="wb"):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open(mode) as out:
        for start in range(0, len(records), MEMBER):
            lines = (json.dumps(r) + "\n" for r in records[start : start + MEMBER])
            out.write(gzip.compress("".join(lines).encode()))


def build(path, schema=None):
    index.Indexer(files=[str(path)], checkpoint_size=1024, schema=schema).build()


class Copies:
    """One trace read with no index, with a built one and with the index that
    the first query leaves."""

    def __init__(self, tmp_path, records, schema=None):
        self.schema = schema
        self.paths = {k: tmp_path / k / "t.pfw.gz" for k in ("none", "built", "touched")}
        for path in self.paths.values():
            write(path, records)
        build(self.paths["built"], schema)

    def ask(self, read):
        """What `read` gives for a viewer of each copy."""
        out = {}
        for name, path in self.paths.items():
            if name == "none":
                shutil.rmtree(path.parent / ".dftindex", ignore_errors=True)
            out[name] = read(TraceViewer(str(path), record_schema=self.schema))
        return out


def value_at(value, keys):
    """The value at the path `keys`: a nested one wins over a key with dots."""
    if not keys:
        return value
    if isinstance(value, list):
        inside = keys[0].isdigit() and int(keys[0]) < len(value)
        return value_at(value[int(keys[0])], keys[1:]) if inside else MISSING
    if isinstance(value, dict):
        for n in range(1, len(keys) + 1):
            found = value_at(value.get(".".join(keys[:n]), MISSING), keys[n:])
            if found is not MISSING:
                return found
    return MISSING


def read_field(record, path, bare_reads_args=True):
    keys = path.replace("[", ".").replace("]", "").split(".")
    found = value_at(record, keys)
    if found is MISSING and bare_reads_args:
        found = value_at(record, ["args", *keys])
    return found


def compare(op, value, literal):
    """The answer of `value op literal`, None for a missing or other type."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    if isinstance(value, str) != isinstance(literal, str):
        return None
    return {"==": value == literal, "!=": value != literal, ">": value > literal}[op]


def negate(answer):
    return None if answer is None else not answer


def any_equal(value, literal):
    return any(compare("==", v, literal) for v in value) if isinstance(value, list) else None


def filters(path, bare_reads_args=True):
    """(text, answer of a record) of each form of filter on `path`."""

    def form(text, answer):
        return text, lambda r: answer(read_field(r, path, bare_reads_args))

    for x in (5, "y5"):
        lit = json.dumps(x)
        for op in ("==", "!=", ">"):
            yield form(f"{path} {op} {lit}", lambda v, op=op, x=x: compare(op, v, x))
        yield form(f"not ({path} == {lit})", lambda v, x=x: negate(compare("==", v, x)))
        yield form(f'{path} in [{lit}, "zz"]', lambda v, x=x: compare("==", v, x))
        yield form(f"any({path}) == {lit}", lambda v, x=x: any_equal(v, x))
    yield form(f'{path} like "y%"', lambda v: isinstance(v, str) and v.startswith("y"))
    yield form(f"{path} is null", lambda v: v is None)
    yield form(f"{path} is not null", lambda v: v is not None)
    yield form(f"{path} is missing", lambda v: v is MISSING)


def event(i, ph="X"):
    args = {"zid": i, "b": f"x{i // MEMBER}", "fhash": f"h{i % 4}", "pad": "p" * 60}
    head = {"id": i, "name": "r", "cat": "A", "pid": 1, "tid": 1}
    return {**head, "ts": 100 + i, "dur": 6, "ph": ph, "args": args}


def odd_event(root, args, drop=(), ph="X"):
    record = event(ODD, ph)
    for name in drop:
        (record if name in record else record["args"]).pop(name)
    record.update(root)
    record["args"].update(args)
    return record


MANY = {f"k{i}": 1 for i in range(300)}
B_PATHS = ("args.b", "b", "args.b.c", "args.b[0]")
# What the odd event holds at its root and in its args, the arg `b` left out.
SHAPES = {
    "root args.b text": ({"args.b": "y5"}, {}),
    "root args.b number": ({"args.b": 5}, {}),
    "root args.b null": ({"args.b": None}, {}),
    "root args.b list": ({"args.b": ["y5", 5]}, {}),
    "root args.b object": ({"args.b": {"c": "y5"}}, {}),
    "root args.b.c": ({"args.b.c": "y5"}, {}),
    "root args.b and arg b": ({"args.b": "y5"}, {"b": "x"}),
    "root b": ({"b": "y5"}, {}),
    "root b and arg b": ({"b": 5}, {"b": "x"}),
    "arg b.c": ({}, {"b.c": "y5"}),
    "arg b null": ({}, {"b": None}),
    "arg b long list": ({}, {"b": ["y5"] + [0] * 299}),
    "arg b long object": ({}, {"b": {"c": "y5", **MANY}}),
    "arg b missing": ({}, {}),
}


def check_filters(copies, records, paths, read_ids, bare_reads_args=True):
    for path in paths:
        for text, answer in filters(path, bare_reads_args and not path.startswith("args.")):
            want = [i for i, r in enumerate(records) if answer(r) is True]
            got = copies.ask(lambda v, text=text: read_ids(v, text))
            assert got == dict.fromkeys(copies.paths, want), text


def event_ids(phase):
    def read(viewer, text):
        rows = viewer.phase(phase).filter(text).select("zid").collect().to_dict()
        return sorted(rows.get("args.zid", []))

    return read


@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("phase", ["events", "metadata"])
def test_filter_on_an_arg(tmp_path, shape, phase):
    ph = "X" if phase == "events" else "M"
    records = [event(i, ph) for i in range(ROWS)]
    records[ODD] = odd_event(*SHAPES[shape], drop=["b"], ph=ph)
    copies = Copies(tmp_path, records)
    check_filters(copies, records, B_PATHS, event_ids(phase))


@pytest.mark.parametrize("name", ["fhash", "dur", "name", "ts"])
@pytest.mark.parametrize("value", [5, "y5"])
@pytest.mark.parametrize("phase", ["events", "metadata"])
def test_filter_on_a_field_of_the_event(tmp_path, name, value, phase):
    ph = "X" if phase == "events" else "M"
    records = [event(i, ph) for i in range(ROWS)]
    drop = [name] if name in ("fhash", "dur") else []
    records[ODD] = odd_event({f"args.{name}": value}, {}, drop, ph)
    copies = Copies(tmp_path, records)
    check_filters(copies, records, (f"args.{name}", name), event_ids(phase))


@pytest.mark.parametrize("named", [False, True])
@pytest.mark.parametrize("odd", [{"b": ["y5"] + [0] * 299}, {"b": {"c": "y5", **MANY}}])
def test_filter_on_an_item_of_a_long_value(tmp_path, named, odd):
    """A named field at a path below a value too long to index item by item."""
    schema = f"scan_index_{'named' if named else 'plain'}"
    fields = {schema: {"type": "int"}}
    if named:
        rest = {"type": "string", "optional": True, "always_index": True}
        fields["first"] = {**rest, "path": "args.b.0"}
        fields["member"] = {**rest, "path": "args.b.c"}
    schemas.register({"id": schema, "fields": fields})
    small = {"b": ["x"]} if isinstance(odd["b"], list) else {"b": {"c": "x"}}
    records = [{schema: i, "pad": "p" * 60, "args": small} for i in range(ROWS)]
    records[ODD]["args"] = odd
    copies = Copies(tmp_path, records, schema)

    def ids(viewer, text):
        return sorted(viewer.filter(text).select(schema).collect().to_dict().get(schema, []))

    check_filters(copies, records, ("args.b[0]", "args.b.c"), ids, bare_reads_args=False)


GROUPS = [
    "group args.b { n = count() }",
    "group b { n = count() }",
    "group fhash { n = count() }",
    "group args.fhash { n = count(), s = sum(dur) }",
    "group args.fhash, name { n = count() }",
    "derive x = args.fhash | group x { n = count() }",
    "distinct args.fhash",
    'where args.b == "y5" | group name { n = count() }',
    'where fhash == "y5" | group name { n = count() }',
]


def rows_of(viewer, query):
    columns = viewer.duql(query).collect().to_dict()
    return sorted(zip(*columns.values(), strict=True), key=str)


@pytest.mark.parametrize("name", ["b", "fhash"])
def test_group_beside_a_root_key_with_dots(tmp_path, name):
    records = [event(i) for i in range(ROWS)]
    records[ODD] = odd_event({f"args.{name}": "y5"}, {}, [name])
    copies = Copies(tmp_path, records)
    for query in GROUPS:
        got = copies.ask(lambda v, query=query: rows_of(v, query))
        assert got["none"] == got["built"] == got["touched"], query
    count = dict(
        rows_of(TraceViewer(str(copies.paths["none"])), "group args.fhash { n = count() }")
    )
    assert count["h1"] == ROWS / 4


def test_values_of_an_object_in_some_rows_and_a_list_in_others(tmp_path):
    shapes = [{}, {"o": {"k": 1}}, {"o": [{"k": 1}]}, {"o": [[1]]}]
    records = [event(i) for i in range(ROWS)]
    for i, record in enumerate(records):
        record["args"].update(shapes[0 if i == 0 else i % 4])
    copies = Copies(tmp_path, records)
    want = [[1] if i % 4 == 1 else None for i in range(ROWS)]
    for query in ("derive v = values(o) | select v", "derive v = values(args.o) | select v"):
        got = copies.ask(lambda v, query=query: v.duql(query).collect().to_dict()["v"])
        assert got == dict.fromkeys(copies.paths, want), query


@pytest.mark.parametrize("case", ["root key", "text beside a number"])
def test_filter_after_the_file_grew(tmp_path, case):
    """The new chunk keeps no bloom of `b`, so the one of the old file must go."""
    records = [event(i) for i in range(ROWS)]
    if case == "root key":
        records[ODD] = odd_event({"args.b": "y5"}, {}, ["b"])
    else:
        records[ODD]["args"]["b"] = "y5"
        records[ODD + 1]["args"]["b"] = 5
    path = tmp_path / "t.pfw.gz"
    write(path, records[:100])
    build(path)
    write(path, records[100:], "ab")
    build(path)
    for text in ('args.b == "y5"', 'b in ["y5", "zz"]'):
        assert event_ids("events")(TraceViewer(str(path)), text) == [ODD], text
