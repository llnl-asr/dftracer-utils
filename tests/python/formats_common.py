# SPDX-License-Identifier: MIT
"""Helpers shared by the JSON and YAML format tests."""

import gc
import gzip
import subprocess
import sys
import textwrap
from collections.abc import Mapping

import pytest

from dftracer.utils.errors import DFTUtilsReaderError

_PEAK_SCRIPT = textwrap.dedent(
    """
    import resource, sys
    from dftracer.utils.formats import FMT
    path, batch_bytes = sys.argv[1], int(sys.argv[2])
    def peak():
        if sys.platform == "darwin":
            return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        with open("/proc/self/status") as status:
            return next(int(l.split()[1]) for l in status if l.startswith("VmHWM:")) * 1024
    for _ in FMT.read_records(path, batch_bytes=1 << 20):
        break
    before = peak()
    count = 0
    for batch in FMT.read_records(path, batch_bytes=batch_bytes):
        count += len(batch)
    print(count, before, peak())
    """
)


def read_back(path):
    data = open(path, "rb").read()
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    return data.decode("utf-8")


def assert_read_records_holds_about_one_batch(fmt, path, count, size):
    batch_bytes = 4 << 20
    got = subprocess.run(
        [sys.executable, "-I", "-c", _PEAK_SCRIPT.replace("FMT", fmt), str(path), str(batch_bytes)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    seen, before, after = int(got[0]), int(got[1]), int(got[2])
    assert seen == count
    assert size > 30 * batch_bytes
    # The peak is the process RSS high water: Python has no tracked-bytes API.
    # One live batch is about batch_bytes; the loop holds the previous batch
    # while it reads the next.
    assert after - before < 3 * batch_bytes
    assert after - before < size // 3


def assert_both_readers_reject(fmt, text):
    """``fmt.parse`` and ``fmt.loads`` both raise a reader error for ``text``."""
    with pytest.raises(DFTUtilsReaderError):
        fmt.parse(text)
    with pytest.raises(DFTUtilsReaderError):
        fmt.loads(text)


def assert_a_syntax_error_names_the_line(fmt, tmp_path, whole, records):
    """``whole`` and ``records`` are ``(name, text, match)``: the whole-file read
    and the record read of ``fmt`` both raise a reader error that names the file
    and the line of the mistake."""
    reads = (fmt.read, lambda path: list(fmt.read_records(path)))
    for read, (name, text, match) in zip(reads, (whole, records)):
        path = tmp_path / name
        path.write_text(text)
        with pytest.raises(DFTUtilsReaderError, match=match):
            read(path)


def parse_large_array(module, count):
    value = module.parse("[" + ",".join(str(i) for i in range(count)) + "]")
    total = 0
    for i in range(len(value)):
        total += value[i].as_int()
    assert total == count * (count - 1) // 2
    assert value[-1].as_int() == count - 1
    return value


class BadItems(Mapping):
    """A Mapping whose items() does not give pairs."""

    def __init__(self, items):
        self._items = items

    def __getitem__(self, key):
        return 1

    def __iter__(self):
        return iter(["a"])

    def __len__(self):
        return 1

    def items(self):
        return self._items


def assert_non_pair_items_raise_type_error(module, tmp_path, items, suffix, empty_doc):
    bad = BadItems(items)
    with module.Writer(tmp_path / f"o{suffix}") as w:
        with pytest.raises(TypeError):
            w.write(bad)
        with pytest.raises(TypeError):
            w.write({"k": [bad]})
        w.write({"ok": 1})
    m = module.parse(empty_doc).mutable()
    m["x"] = bad
    with pytest.raises(TypeError):
        m.to_python()
    with module.Writer(tmp_path / f"p{suffix}") as w:
        with pytest.raises(TypeError):
            w.write(m)


def assert_dropped_writer_removes_output(module, path):
    w = module.Writer(path)
    w.write({"a": 1})
    del w
    gc.collect()
    assert not path.exists()
