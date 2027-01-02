#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Native calls raise the typed DFTUtils*Error classes, not bare ValueError or
RuntimeError."""

import gzip
import os
import subprocess
import sys

import pytest

import dftracer.utils as dft
from dftracer.utils import dftracer_utils_ext as ext
from dftracer.utils import duql
from dftracer.utils.errors import (
    DFTUtilsDuqlError,
    DFTUtilsError,
    DFTUtilsIndexerError,
    DFTUtilsIOError,
    DFTUtilsNotFoundError,
    DFTUtilsValueError,
)


def _frame():
    return dft.DataFrame({"a": [1, 2, 3], "s": ["x", "y", "z"]})


def test_value_error_class_is_also_a_value_error():
    assert issubclass(DFTUtilsValueError, DFTUtilsError)
    assert issubclass(DFTUtilsValueError, ValueError)


def test_explode_of_a_non_list_column_raises_value_error_class():
    with pytest.raises(DFTUtilsValueError, match="not a List column"):
        ext.DataFrame.explode(_frame(), "a")


def test_group_by_unknown_aggregate_raises_value_error_class():
    with pytest.raises(DFTUtilsValueError, match="unknown aggregate op"):
        ext.DataFrame.group_by(_frame(), "a", "bogus:a")


def test_lazy_unknown_column_raises_not_found_class():
    with pytest.raises(DFTUtilsNotFoundError, match="no column named zz"):
        ext.DataFrame.lazy(_frame()).head_by("zz", 1)


def test_not_found_class_is_also_a_key_error():
    assert issubclass(DFTUtilsNotFoundError, DFTUtilsError)
    assert issubclass(DFTUtilsNotFoundError, KeyError)


def test_eager_and_lazy_unknown_column_agree():
    with pytest.raises(DFTUtilsNotFoundError) as eager:
        ext.DataFrame.select(_frame(), "zz")
    with pytest.raises(DFTUtilsNotFoundError) as lazy:
        ext.DataFrame.lazy(_frame()).head_by("zz", 1)
    assert isinstance(eager.value, KeyError) and isinstance(lazy.value, KeyError)
    assert str(eager.value) == "select: no column named zz"
    assert str(lazy.value) == "head_by: no column named zz"


def test_duql_parse_error_raises_duql_class():
    with pytest.raises(DFTUtilsDuqlError):
        ext.DataFrame.query(_frame(), "(((")


@pytest.mark.parametrize(
    "program, message",
    [
        ('where name == "\u00e9\U0001f600" and \u00e9', "Unexpected character '\u00e9'"),
        ("where \u20ac", "Unexpected character '\u20ac'"),
        ('where name == "\u00e9', "Unterminated string literal"),
        ('derive t = format_time(as_time(1, "s"), "%\u00e9")', "directive '%\u00e9'"),
    ],
)
def test_a_program_error_shows_letters_past_ascii(program, message):
    with pytest.raises(DFTUtilsError) as raised:
        dft.trace.TraceViewer("t.pfw.gz").duql(program).collect()
    assert message in str(raised.value)
    assert program in str(raised.value)


def test_the_mark_of_a_program_error_counts_letters():
    with pytest.raises(DFTUtilsError) as raised:
        dft.trace.TraceViewer("t.pfw.gz").duql('where name == "\u00e9\u20ac" and !').collect()
    line, mark = str(raised.value).split("\n")[1:3]
    assert line[len(mark) - 1] == "!"


def test_an_error_shows_bytes_that_are_no_text(tmp_path):
    macros = tmp_path / "m.duql"
    macros.write_bytes(b'def f(x) = x == "\xe9" \xff;\n')
    with pytest.raises(DFTUtilsError) as raised:
        duql.load_path(str(macros))
    assert "Unexpected character '\\xff'" in str(raised.value)
    assert 'x == "\\xe9" \\xff' in str(raised.value)


def test_missing_gz_path_raises_indexer_class(tmp_path):
    with pytest.raises(DFTUtilsIndexerError, match="does not exist"):
        ext.CheckpointIndexer(str(tmp_path / "missing.pfw.gz"), str(tmp_path / "missing.idx"))


def test_batch_index_of_a_non_gzip_file_raises_value_class(tmp_path):
    bad = tmp_path / "bad.pfw.gz"
    bad.write_bytes(b"not gzip")
    with pytest.raises(DFTUtilsValueError, match="not gz"):
        ext.build_index_batch(
            files=[str(bad)],
            index_dir=str(tmp_path / "idx"),
        )


def test_missing_trace_raises_not_found_class(tmp_path):
    view = dft.trace.TraceViewer([os.fspath(tmp_path / "missing.pfw.gz")])
    with pytest.raises(DFTUtilsNotFoundError):
        view.agg("count").collect()


def test_unreadable_trace_raises_io_class(tmp_path):
    bad = tmp_path / "bad.pfw.gz"
    bad.write_bytes(b"not gzip")
    with pytest.raises(DFTUtilsIOError):
        dft.trace.TraceViewer([str(bad)]).agg("count").collect()


def _index_natively(way, trace, index):
    if way == "batch":
        return ext.build_index_batch(files=[trace], index_dir=index)
    indexer = ext.CheckpointIndexer(trace, os.path.join(index, "x.idx"), build_bloom=True)
    return indexer.build() if way == "build" else indexer.build_async().get()


@pytest.mark.parametrize("way", ["batch", "build", "build_async"])
def test_an_index_build_with_no_room_raises_memory_error(tmp_path, way):
    trace = tmp_path / "names.pfw.gz"
    with gzip.open(trace, "wt", compresslevel=1) as out:
        for i in range(200000):
            out.write(
                f'{{"id":{i},"name":"{"n" * 160}{i}","cat":"C","pid":1,"tid":1,'
                f'"ph":"X","ts":{i},"dur":1}}\n'
            )
    program = (
        "import sys; sys.path.insert(0, sys.argv.pop(1))\n"
        "from test_errors_typed import _index_natively\n"
        "try: _index_natively(*sys.argv[1:])\n"
        "except MemoryError as error: print(error)\n"
    )
    index = tmp_path / "index"
    index.mkdir()
    done = subprocess.run(
        [sys.executable, "-c", program, os.path.dirname(__file__), way, str(trace), str(index)],
        env={**os.environ, "DFTRACER_UTILS_MEM_BUDGET": "4MiB"},
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stderr
    assert "past its budget" in done.stdout
