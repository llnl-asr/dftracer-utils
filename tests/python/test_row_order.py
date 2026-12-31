# SPDX-License-Identifier: MIT
"""The rows of a trace come in the order of the trace, whichever part of it the
scan has read first."""

import gzip
import json
from collections.abc import Callable
from pathlib import Path

import pytest

from dftracer.utils import DataFrame, col, collect_all
from dftracer.utils.trace import TraceViewer

# A long first member, so the ones after it are read before it.
MEMBERS = [2000, 3, 3, 3]
RUNS = 5


def _write(path: Path, first: int) -> None:
    row = first
    with open(path, "wb") as out:
        for i, count in enumerate(MEMBERS):
            lines = []
            for _ in range(count):
                args = {"r": row, "k": row % 4}
                # Only the late members have it, so it is the last column.
                if i > 0:
                    args["late"] = row
                event = {"id": row, "name": "n", "cat": "c", "pid": 1, "tid": 1, "ph": "X"}
                event.update(ts=row + 1, dur=1, args=args)
                lines.append(json.dumps(event) + "\n")
                row += 1
            out.write(gzip.compress("".join(lines).encode()))


def _rows(frame: DataFrame) -> list[int]:
    return frame["args.r"].to_list()


def _stream(v: TraceViewer) -> list[int]:
    return [r for frame in v.lazy().select("args.r").stream() for r in _rows(frame)]


def _arrow(v: TraceViewer) -> list[int]:
    pa = pytest.importorskip("pyarrow")
    reader = pa.RecordBatchReader.from_stream(v.lazy().select("args.r"))
    return reader.read_all().column("args.r").to_pylist()


def _both(v: TraceViewer) -> list[int]:
    rows = v.lazy().select("args.r", "args.k")
    whole, part = collect_all([rows, rows.filter(col("args.k") >= 0)])
    assert _rows(part) == _rows(whole)
    return _rows(whole)


def _join(v: TraceViewer) -> list[int]:
    keys = DataFrame({"args.k": [3, 2, 1, 0], "w": [3, 2, 1, 0]}).lazy()
    return _rows(v.lazy().select("args.r", "args.k").join(keys, on="args.k").collect())


READS: dict[str, Callable[[TraceViewer], list[int]]] = {
    "collect": lambda v: _rows(v.lazy().select("args.r").collect()),
    "viewer collect": lambda v: _rows(v.collect()),
    "filter": lambda v: _rows(v.lazy().filter(col("args.k") >= 0).collect()),
    "stream": _stream,
    "arrow": _arrow,
    "collect_all": _both,
    "join": _join,
    "duql select": lambda v: _rows(v.duql("select args.r").collect()),
    "duql where": lambda v: _rows(v.duql("where args.k >= 0").collect()),
    "duql from all": lambda v: _rows(v.duql("from all").collect()),
    "duql take": lambda v: _rows(v.duql("from all | take 2009").collect()),
}


@pytest.fixture(scope="module", params=[1, 2], ids=["one file", "two files"])
def trace(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> Path:
    folder = tmp_path_factory.mktemp("order")
    for i in range(request.param):
        _write(folder / f"f{i}.pfw.gz", i * sum(MEMBERS))
    return folder


def _want(trace: Path) -> list[int]:
    return list(range(sum(MEMBERS) * len(list(trace.glob("*.pfw.gz")))))


@pytest.mark.parametrize("read", READS)
def test_rows_come_in_the_order_of_the_trace(trace: Path, read: str) -> None:
    want = _want(trace)
    if read == "duql take":
        want = want[:2009]
    for _ in range(RUNS):
        assert READS[read](TraceViewer(str(trace))) == want


def test_a_first_read_gives_the_order_too(tmp_path: Path) -> None:
    for i in range(RUNS):
        folder = tmp_path / str(i)
        folder.mkdir()
        _write(folder / "f.pfw.gz", 0)
        assert _rows(TraceViewer(str(folder)).collect()) == list(range(sum(MEMBERS)))


@pytest.mark.parametrize(("sink", "key"), [("sink_table", "args.r"), ("sink_trace", "r")])
def test_a_sink_writes_the_order(trace: Path, tmp_path: Path, sink: str, key: str) -> None:
    for i in range(RUNS):
        out = tmp_path / f"{i}.pfw"
        getattr(TraceViewer(str(trace)).lazy(), sink)(str(out))
        events = [json.loads(line) for line in out.read_text().splitlines()]
        assert [e["args"][key] for e in events if key in e["args"]] == _want(trace)


def test_columns_come_in_the_order_the_trace_names_them(trace: Path) -> None:
    orders = {tuple(TraceViewer(str(trace)).collect().columns) for _ in range(RUNS)}
    assert len(orders) == 1
    assert orders.pop()[-1] == "args.late"


def test_a_stored_lookup_side_has_the_order_of_the_files(tmp_path: Path) -> None:
    def write(name: str, *args: dict[str, object]) -> str:
        path = tmp_path / f"{name}.pfw.gz"
        event = {"name": "n", "cat": "c", "pid": 1, "tid": 1, "ph": "X", "ts": 1, "dur": 1}
        lines = [json.dumps({**event, "id": i, "args": a}) for i, a in enumerate(args)]
        path.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode()))
        return str(path)

    a = write("a", {"host": "a", "run": 1}, {"at": 1})
    b = write("b", {"host": "b", "run": 1})
    TraceViewer([a, b], index_dir=str(tmp_path / "idx")).collect()
    query = (
        "let homes = where args.host is not null | select run = args.run, host = args.host; "
        "where args.at == 1 | lookup homes on args.at == run into hs | expand hs "
        "| select host = hs.host"
    )
    for files in ([a, b], [b, a], [a, b]):
        got = TraceViewer(files, index_dir=str(tmp_path / "idx")).duql(query).collect()
        assert got["host"].to_list() == [Path(f).name[0] for f in files]


def test_a_saved_view_does_not_change_the_order(tmp_path: Path) -> None:
    files = [str(tmp_path / name) for name in ("a.pfw.gz", "b.pfw.gz")]
    for i, path in enumerate(files):
        _write(Path(path), i * sum(MEMBERS))
    index = str(tmp_path / "index")

    def view(order: list[str]) -> TraceViewer:
        return TraceViewer(order, index_dir=index).time_range(1900, 2100)

    view(files).materialize()
    want = _rows(view(files).lazy().select("args.r").collect())
    cut = sum(r < sum(MEMBERS) for r in want)
    assert 0 < cut < len(want)
    assert _both(view(files)) == want
    assert _both(view(files[::-1])) == want[cut:] + want[:cut]
