# SPDX-License-Identifier: MIT
"""Trace writers and result readers shared by the jit plugin tests."""

import gzip
import os
import shutil
import tempfile

import pytest

from dftracer.utils._build import BuildError, compiler

# A set-union aggregate finalizes to one String cell per group: the distinct
# reprs, sorted, joined by this separator.
SET_SEP = "\x1e"


def _has_compiler() -> bool:
    try:
        return shutil.which(compiler()) is not None
    except BuildError:
        return False


HAS_CXX = _has_compiler()

requires_cxx = pytest.mark.skipif(
    not HAS_CXX, reason="no C++ compiler available for the jit backend"
)

_TRACE_DIRS: dict = {}


def trace_dir(write, *args):
    """A directory holding one written trace, shared by every test that asks
    for the same one.

    The tests only read it, and a fresh directory costs a full index build on
    first use: 0.6 s natively, two orders of magnitude more under Valgrind,
    against 0.01 s to reuse one.
    """
    key = (write.__name__,) + tuple(repr(a) for a in args)
    d = _TRACE_DIRS.get(key)
    if d is None:
        d = tempfile.mkdtemp(prefix="dftu_jit_trace_")
        write(os.path.join(d, "trace.pfw.gz"), *args)
        _TRACE_DIRS[key] = d
    return d


def run_plugin(plugin, write, *args):
    """Run ``plugin`` over the shared trace directory that ``write(*args)`` makes."""
    from dftracer.utils.plugins import Plugins

    return Plugins([plugin]).run(trace_dir(write, *args))


STD_PIDS = [1, 2]
STD_FILES = ["fileA", "fileB", "fileC"]


def run_edges(plugin, n):
    """Run ``plugin`` over the standard trace: ``n`` reads on ``STD_PIDS``, ``STD_FILES``."""
    return run_plugin(plugin, write_trace, n, STD_PIDS, STD_FILES)


def check_count_dur(run, n):
    """The ``edges`` result holds a count and a dur column for ``n`` standard events."""
    import pyarrow as pa

    tbl = pa.table(run.results["edges"])
    assert tbl.column_names == ["k0", "k1", "count", "dur"]
    assert int(tbl.column("count").to_numpy(zero_copy_only=False).sum()) == n
    assert float(tbl.column("dur").to_numpy(zero_copy_only=False).sum()) == float(
        sum(10 + i for i in range(n))
    )
    return tbl


def min_max_by_pid(n, pids):
    """Per-pid min and max dur of the ``n`` standard events."""
    lo: dict = {}
    hi: dict = {}
    for i in range(n):
        pid = pids[i % len(pids)]
        dur = 10 + i
        lo[pid] = min(lo.get(pid, dur), dur)
        hi[pid] = max(hi.get(pid, dur), dur)
    return lo, hi


DUR_EVENTS = [(1, 20, 10), (1, 5, 20), (1, 20, 30), (1, 8, 40), (2, 3, 1), (2, 7, 5)]


def durs_by_pid(events):
    durs: dict = {}
    for pid, dur, _ts in events:
        durs.setdefault(pid, []).append(dur)
    return durs


def value_table(run, name, kind):
    """The ``name`` result as a k0 / value table whose value type is ``kind``."""
    import pyarrow as pa

    tbl = pa.table(run.results[name])
    assert tbl.column_names == ["k0", "value"]
    assert getattr(pa.types, f"is_{kind}")(tbl.schema.field("value").type)
    return tbl


def string_lists_by_pid(run, result):
    import pyarrow as pa

    tbl = pa.table(run.results[result])
    assert tbl.column_names == ["k0", "value"]
    vtype = tbl.schema.field("value").type
    assert pa.types.is_list(vtype)
    assert pa.types.is_string(vtype.value_type)
    return pairs_of(tbl)


def write_flat_trace(directory, count: int, event) -> str:
    """One trace file in ``directory`` of ``count`` arg-less events; ``event(i)``
    gives the name, pid and dur of event ``i``."""
    with gzip.open(os.path.join(directory, "t.pfw.gz"), "wt", encoding="utf-8") as fh:
        for i in range(count):
            name, pid, dur = event(i)
            fh.write(
                f'{{"name":"{name}","cat":"POSIX","pid":{pid},"tid":1,"ts":{1000 + i},'
                f'"dur":{dur},"ph":1,"args":{{}}}}\n'
            )
    return str(directory)


def write_trace(path: str, n: int, pids, files) -> None:
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for i in range(n):
            pid = pids[i % len(pids)]
            fhash = files[i % len(files)]
            f.write(
                f'{{"name":"read","cat":"POSIX","pid":{pid},"tid":1,'
                f'"ts":{1000 + i},"dur":{10 + i},"ph":1,'
                f'"args":{{"fhash":"{fhash}","ret":{i}}}}}\n'
            )


def write_homog_trace(path: str, n: int, name: str, cat: str) -> None:
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for i in range(n):
            f.write(
                f'{{"name":"{name}","cat":"{cat}","pid":1,"tid":1,'
                f'"ts":{1000 + i * 100},"dur":{10 + i},"ph":1,"args":{{}}}}\n'
            )


def kv_of(tbl, value_col="value"):
    keys = tbl.column("k0").to_pylist()
    vals = tbl.column(value_col).to_numpy(zero_copy_only=False)
    return {k: v for k, v in zip(keys, vals)}


def pairs_of(tbl):
    return dict(zip(tbl.column("k0").to_pylist(), tbl.column("value").to_pylist()))


def sets_of(tbl):
    return {
        k: v.split(SET_SEP)
        for k, v in zip(tbl.column("k0").to_pylist(), tbl.column("value").to_pylist())
    }


def write_dur_trace(path: str, events) -> None:
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for pid, dur, ts in events:
            f.write(
                f'{{"name":"read","cat":"POSIX","pid":{pid},"tid":1,'
                f'"ts":{ts},"dur":{dur},"ph":1,"args":{{}}}}\n'
            )


SEQ_EVENTS = [(1, "c", 30), (1, "a", 10), (1, "b", 20), (2, "y", 5), (2, "x", 1)]


def write_seq_trace(path: str, events) -> None:
    """Events of (pid, name, ts), written in the order given."""
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for pid, name, ts in events:
            f.write(
                f'{{"name":"{name}","cat":"POSIX","pid":{pid},"tid":1,'
                f'"ts":{ts},"dur":1,"ph":1,"args":{{}}}}\n'
            )


def write_pid_tid_trace(path: str, rows) -> None:
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for i, (pid, tid) in enumerate(rows):
            f.write(
                f'{{"name":"read","cat":"POSIX","pid":{pid},"tid":{tid},'
                f'"ts":{1000 + i},"dur":1,"ph":1,"args":{{}}}}\n'
            )


def indexed_viewer(tmp_path, files, source=None):
    """A TraceViewer over ``files`` whose index sits in ``tmp_path``, built first."""
    import dftracer.utils as dftu

    with dftu.index.Indexer(files=files, index_dir=str(tmp_path)) as ix:
        ix.ensure()
    return dftu.trace.TraceViewer(files if source is None else source, index_dir=str(tmp_path))


def load_module(directory, name: str, source: str):
    """Import ``source`` as module ``name`` from a file in ``directory``, so a
    compiled body can carry a literal path chosen by the test (the compiler reads
    the source of the class from its file)."""
    import importlib.util
    import textwrap

    path = os.path.join(str(directory), f"{name}.py")
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(textwrap.dedent(source))
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def plugin_stats(plugins_so: str):
    """The counters a compiled plugin that uses tasks or files keeps (task frames
    started, released, files opened, closed, task frames completed, strings interned, cancels seen at an await). The library
    is the one the host loaded, so call it while the Plugins object is alive."""
    import ctypes

    lib = ctypes.CDLL(plugins_so)
    lib.dftu_jit_stat.restype = ctypes.c_longlong
    lib.dftu_jit_stat.argtypes = [ctypes.c_int]
    names = ("started", "released", "opened", "closed", "completed", "interned", "cancelled")
    return {n: lib.dftu_jit_stat(i) for i, n in enumerate(names)}


def assert_located(err) -> None:
    """A compile error names the file, the 1-based line and column and the source
    line of the construct, and ``str(err)`` has the one stable form."""
    assert err.file is not None and err.line is not None and err.col is not None
    assert err.line >= 1 and err.col >= 1 and err.source is not None
    assert str(err) == f"{err.file}:{err.line}:{err.col}: {err.reason}\n{err.source}"


def compile_error(match=None):
    """``pytest.raises(JitError, match=...)`` that also checks the location."""
    import contextlib

    import pytest

    from dftracer.utils.jit import JitError

    @contextlib.contextmanager
    def check():
        with pytest.raises(JitError, match=match) as info:
            yield info
        assert_located(info.value)

    return check()


BAD_PLUGIN_BASE = """
from dftracer.utils import jit

@jit.plugin
class Bad:
    n: int = 0
"""

BAD_EVENT_HEAD = (
    BAD_PLUGIN_BASE
    + """
    @jit.each_event
    def step(self, e):
"""
)


def source_error(module_name: str, source: str):
    """The JitError raised by compiling ``source``, after checking its location."""
    import tempfile

    import pytest

    from dftracer.utils import jit

    with tempfile.TemporaryDirectory() as tmp:
        with pytest.raises(jit.JitError) as info:
            load_module(tmp, module_name, source)
    assert_located(info.value)
    return info.value
