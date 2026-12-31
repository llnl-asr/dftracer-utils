#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""One input rule for TraceViewer and Indexer, and a forced build next to a
trace folder that shares its index_dir."""

import gzip
import json
import os
import pathlib
import subprocess
import sys
import time

import pytest

import dftracer.utils as dftu

from .common import Environment


def _viewer(files, index_dir):
    return dftu.trace.TraceViewer(files, index_dir=index_dir)


def _indexer(files, index_dir):
    return dftu.index.Indexer(files, index_dir=index_dir)


def _two_folders(env):
    a = env.create_dft_trace_file_with_pid("A/a.pfw.gz", 1, num_events=5)
    b = env.create_dft_trace_file_with_pid("B/b.pfw.gz", 2, num_events=5)
    shared = os.path.join(env.temp_dir, "shared_index")
    return a, b, shared, [os.path.dirname(a), os.path.dirname(b)]


def _rows(files, index_dir):
    return _viewer(files, index_dir).lazy().collect().num_rows


class TestOneInputRule:
    @pytest.mark.parametrize("make", [_viewer, _indexer], ids=["TraceViewer", "Indexer"])
    def test_a_pathlike_works_alone_and_in_a_list(self, make):
        with Environment() as env:
            trace = env.create_test_gzip_file()
            index_dir = os.path.join(env.temp_dir, "idx")
            make(pathlib.Path(trace), index_dir)
            make([pathlib.Path(trace)], index_dir)
            make((pathlib.Path(trace), trace), index_dir)

    def test_pathlike_reads_the_same_rows_as_str(self):
        with Environment() as env:
            trace = env.create_test_gzip_file()
            index_dir = os.path.join(env.temp_dir, "idx")
            expected = _rows(trace, index_dir)
            assert expected > 0
            assert _rows(pathlib.Path(trace), index_dir) == expected
            assert _rows([pathlib.Path(trace)], index_dir) == expected

    @pytest.mark.parametrize("make", [_viewer, _indexer], ids=["TraceViewer", "Indexer"])
    @pytest.mark.parametrize("bad", [b"x.pfw.gz", [b"x.pfw.gz"], [3], 3])
    def test_bytes_and_other_types_are_type_errors(self, make, bad):
        with Environment() as env:
            with pytest.raises(TypeError):
                make(bad, os.path.join(env.temp_dir, "idx"))

    def test_a_repeated_path_is_read_once(self):
        with Environment() as env:
            trace = env.create_test_gzip_file()
            index_dir = os.path.join(env.temp_dir, "idx")
            once = _rows([trace], index_dir)
            assert _rows([trace, trace, pathlib.Path(trace)], index_dir) == once
            status = _indexer([trace, trace, pathlib.Path(trace)], index_dir).status()
            assert status.total_files == 1
            assert status.needs_work == [trace]

    def test_duplicates_keep_the_first_occurrence_order(self):
        with Environment() as env:
            first = env.create_dft_trace_file_with_pid("a.pfw.gz", 1)
            second = env.create_dft_trace_file_with_pid("b.pfw.gz", 2)
            status = _indexer(
                [second, first, second, first], os.path.join(env.temp_dir, "idx")
            ).status()
            assert status.needs_work == [second, first]

    def test_an_empty_list_is_a_value_error_for_the_indexer_only(self):
        with Environment() as env:
            index_dir = os.path.join(env.temp_dir, "idx")
            with pytest.raises(ValueError, match="at least one path"):
                _indexer([], index_dir)
            # A shard with no files is a view of no rows.
            assert _rows([], index_dir) == 0

    def test_a_missing_path_is_not_found(self):
        with Environment() as env:
            trace = env.create_test_gzip_file()
            index_dir = os.path.join(env.temp_dir, "idx")
            for spec in (
                os.path.join(env.temp_dir, "nope.pfw.gz"),
                os.path.join(env.temp_dir, "no_folder"),
                [trace, os.path.join(env.temp_dir, "nope.pfw.gz")],
            ):
                # Indexer stats its files on the first call, TraceViewer reads
                # them when the plan runs; every read path names the missing path.
                with pytest.raises(dftu.errors.DFTUtilsNotFoundError):
                    _indexer(spec, index_dir).status()
                with pytest.raises(dftu.errors.DFTUtilsNotFoundError):
                    _viewer(spec, index_dir).lazy().collect()
                with pytest.raises(dftu.errors.DFTUtilsNotFoundError):
                    _viewer(spec, index_dir).time_bucket(1_000_000).lazy().collect()
                with pytest.raises(dftu.errors.DFTUtilsNotFoundError):
                    _viewer(spec, index_dir).group_by(["cat"]).lazy().collect()
                with pytest.raises(dftu.errors.DFTUtilsNotFoundError):
                    dftu.trace.LiveTraceViewer(spec, index_dir=index_dir).snapshot()

    def test_an_empty_directory_has_no_files(self):
        with Environment() as env:
            empty = os.path.join(env.temp_dir, "empty")
            os.makedirs(empty)
            index_dir = os.path.join(env.temp_dir, "idx")
            assert _rows(empty, index_dir) == 0
            status = _indexer(empty, index_dir).status()
            assert status.total_files == 0
            assert status.needs_work == []

    @pytest.mark.parametrize(
        "read",
        [
            lambda viewer: viewer.group_by("name").agg("count").collect(),
            lambda viewer: viewer.statistics(),
        ],
        ids=["group_by", "statistics"],
    )
    @pytest.mark.parametrize(
        "spoil, why",
        [
            (lambda member: b"x" * 4096, "is not gzip"),
            (lambda member: b"x" * 100 + member, "is not gzip"),
            (lambda member: member + b"x" * 100, "is damaged"),
            (lambda member: member[:-8] + bytes(4) + member[-4:], "is damaged"),
        ],
        ids=["no_gzip", "bytes_before", "bytes_after", "checksum"],
    )
    def test_a_count_stops_at_a_file_that_an_index_refuses_in_each_run(self, read, spoil, why):
        with Environment() as env:
            good = [
                env.create_dft_trace_file_with_pid(name, 1, num_events=n)
                for name, n in (("a.pfw.gz", 10), ("b.pfw.gz", 7))
            ]
            bad = os.path.join(env.temp_dir, "bad.pfw.gz")
            pathlib.Path(bad).write_bytes(spoil(pathlib.Path(good[0]).read_bytes()))
            index_dir = os.path.join(env.temp_dir, "idx")
            errors = []
            for _ in range(2):
                with pytest.raises(dftu.errors.DFTUtilsIOError, match=why) as error:
                    read(_viewer([good[0], bad, good[1]], index_dir))
                errors.append(str(error.value))
            assert errors[0].startswith(f"failed to index {bad}: ")
            assert errors[1] == errors[0]
            counted = _viewer(good, index_dir).group_by("name").agg("count").collect()
            assert counted["count"].sum() == 17

    def test_a_non_trace_file_fails_when_it_is_read(self):
        with Environment() as env:
            junk = os.path.join(env.temp_dir, "notes.txt")
            pathlib.Path(junk).write_text("hello\n")
            index_dir = os.path.join(env.temp_dir, "idx")
            viewer = _viewer(junk, index_dir)
            with pytest.raises(dftu.errors.DFTUtilsIOError):
                viewer.lazy().collect()
            indexer = _indexer(junk, index_dir)
            assert indexer.status().needs_work == [junk]
            with pytest.raises(dftu.errors.DFTUtilsIOError):
                indexer.ensure()


def _tree(env):
    """root/a.pfw.gz, b.pfw.gz, x1.pfw.gz, x[1].pfw.gz, sub/c.pfw.gz,
    sub/deep/d.pfw.gz, other/e.pfw.gz, notes.txt; one pid per file."""
    names = [
        "a.pfw.gz",
        "b.pfw.gz",
        "x1.pfw.gz",
        "x[1].pfw.gz",
        "sub/c.pfw.gz",
        "sub/deep/d.pfw.gz",
        "other/e.pfw.gz",
    ]
    paths = {}
    for pid, name in enumerate(names, start=1):
        paths[name] = env.create_dft_trace_file_with_pid(name, pid, num_events=5)
    notes = os.path.join(env.temp_dir, "notes.txt")
    pathlib.Path(notes).write_text("not a trace\n")
    paths["notes.txt"] = notes
    return paths


def _pids(files, index_dir):
    return sorted(set(_viewer(files, index_dir).lazy().collect().to_dict()["pid"]))


def _listed(files, index_dir):
    return _indexer(files, index_dir).status().needs_work


@pytest.mark.parametrize("make", [_viewer, _indexer], ids=["TraceViewer", "Indexer"])
class TestEveryInputForm:
    def test_a_directory_is_scanned_recursively(self, make):
        with Environment() as env:
            paths = _tree(env)
            idx = os.path.join(env.temp_dir, "idx")
            expected = sorted(v for k, v in paths.items() if k.endswith(".pfw.gz"))
            if make is _indexer:
                assert sorted(_listed(env.temp_dir, idx)) == expected
            else:
                assert _pids(env.temp_dir, idx) == [1, 2, 3, 4, 5, 6, 7]

    def test_a_list_of_directories_and_a_mixed_list(self, make):
        with Environment() as env:
            paths = _tree(env)
            idx = os.path.join(env.temp_dir, "idx")
            sub = os.path.join(env.temp_dir, "sub")
            other = os.path.join(env.temp_dir, "other")
            make([sub, other], idx)
            if make is _indexer:
                assert _listed([sub, other], idx) == [
                    paths["sub/c.pfw.gz"],
                    paths["sub/deep/d.pfw.gz"],
                    paths["other/e.pfw.gz"],
                ]
                assert _listed([paths["a.pfw.gz"], sub, paths["b.pfw.gz"]], idx) == [
                    paths["a.pfw.gz"],
                    paths["sub/c.pfw.gz"],
                    paths["sub/deep/d.pfw.gz"],
                    paths["b.pfw.gz"],
                ]
            else:
                assert _pids([sub, other], idx) == [5, 6, 7]
                assert _pids([paths["a.pfw.gz"], sub, paths["b.pfw.gz"]], idx) == [1, 2, 5, 6]

    def test_overlapping_inputs_and_symlinks_name_a_file_once(self, make):
        with Environment() as env:
            paths = _tree(env)
            idx = os.path.join(env.temp_dir, "idx")
            sub = os.path.join(env.temp_dir, "sub")
            link = os.path.join(env.temp_dir, "linked")
            os.symlink(sub, link)
            alias = os.path.join(env.temp_dir, "alias.pfw.gz")
            os.symlink(paths["a.pfw.gz"], alias)
            spec = [sub, link, paths["sub/c.pfw.gz"], env.temp_dir, alias]
            if make is _indexer:
                listed = _listed(spec, idx)
                assert len(listed) == 7
                assert len({os.path.realpath(p) for p in listed}) == 7
                assert listed[:2] == [paths["sub/c.pfw.gz"], paths["sub/deep/d.pfw.gz"]]
            else:
                rows = _viewer(spec, idx).lazy().collect().num_rows
                real = [v for k, v in paths.items() if k.endswith(".pfw.gz")]
                assert rows == _rows(real, idx)

    def test_glob_star_question_and_classes(self, make):
        with Environment() as env:
            paths = _tree(env)
            idx = os.path.join(env.temp_dir, "idx")
            root = env.temp_dir
            if make is _indexer:
                assert _listed(os.path.join(root, "*.pfw.gz"), idx) == [
                    paths["a.pfw.gz"],
                    paths["b.pfw.gz"],
                    paths["x1.pfw.gz"],
                    paths["x[1].pfw.gz"],
                ]
                assert _listed(os.path.join(root, "x?.pfw.gz"), idx) == [paths["x1.pfw.gz"]]
                assert _listed(os.path.join(root, "[ab].pfw.gz"), idx) == [
                    paths["a.pfw.gz"],
                    paths["b.pfw.gz"],
                ]
                assert _listed(os.path.join(root, "[!a]*.pfw.gz"), idx) == [
                    paths["b.pfw.gz"],
                    paths["x1.pfw.gz"],
                    paths["x[1].pfw.gz"],
                ]
                assert _listed(os.path.join(root, "[^ab]?.pfw.gz"), idx) == [paths["x1.pfw.gz"]]
                assert _listed(os.path.join(root, "*", "*.pfw.gz"), idx) == [
                    paths["other/e.pfw.gz"],
                    paths["sub/c.pfw.gz"],
                ]
            else:
                assert _pids(os.path.join(root, "*.pfw.gz"), idx) == [1, 2, 3, 4]
                assert _pids(os.path.join(root, "x?.pfw.gz"), idx) == [3]
                assert _pids(os.path.join(root, "[ab].pfw.gz"), idx) == [1, 2]
                assert _pids(os.path.join(root, "[!a]*.pfw.gz"), idx) == [2, 3, 4]
                assert _pids(os.path.join(root, "*", "*.pfw.gz"), idx) == [5, 7]

    def test_glob_double_star_alone_and_in_a_list(self, make):
        with Environment() as env:
            paths = _tree(env)
            idx = os.path.join(env.temp_dir, "idx")
            root = env.temp_dir
            if make is _indexer:
                assert _listed(os.path.join(root, "**", "*.pfw.gz"), idx) == sorted(
                    v for k, v in paths.items() if k.endswith(".pfw.gz")
                )
                assert _listed(os.path.join(root, "**", "d.pfw.gz"), idx) == [
                    paths["sub/deep/d.pfw.gz"]
                ]
                assert _listed(
                    [paths["a.pfw.gz"], os.path.join(root, "sub", "**", "*.pfw.gz")], idx
                ) == [paths["a.pfw.gz"], paths["sub/c.pfw.gz"], paths["sub/deep/d.pfw.gz"]]
            else:
                assert _pids(os.path.join(root, "**", "*.pfw.gz"), idx) == [1, 2, 3, 4, 5, 6, 7]
                assert _pids(os.path.join(root, "**", "d.pfw.gz"), idx) == [6]
                assert _pids(
                    [paths["a.pfw.gz"], os.path.join(root, "sub", "**", "*.pfw.gz")], idx
                ) == [1, 5, 6]

    def test_an_existing_file_with_a_wildcard_in_its_name_is_taken_literally(self, make):
        with Environment() as env:
            paths = _tree(env)
            idx = os.path.join(env.temp_dir, "idx")
            if make is _indexer:
                assert _listed(paths["x[1].pfw.gz"], idx) == [paths["x[1].pfw.gz"]]
            else:
                assert _pids(paths["x[1].pfw.gz"], idx) == [4]

    def test_a_glob_that_matches_nothing_is_an_empty_input(self, make):
        with Environment() as env:
            _tree(env)
            idx = os.path.join(env.temp_dir, "idx")
            nothing = os.path.join(env.temp_dir, "*.nothing")
            if make is _indexer:
                for spec in (nothing, [nothing]):
                    status = _indexer(spec, idx).status()
                    assert status.total_files == 0
                    assert status.needs_work == []
            else:
                assert _rows(nothing, idx) == 0
                assert _rows([nothing], idx) == 0

    def test_a_file_that_is_named_is_taken_whatever_its_name(self, make):
        with Environment() as env:
            paths = _tree(env)
            idx = os.path.join(env.temp_dir, "idx")
            notes = paths["notes.txt"]
            if make is _indexer:
                assert _listed([notes], idx) == [notes]
            else:
                with pytest.raises(dftu.errors.DFTUtilsIOError):
                    _viewer(notes, idx).lazy().collect()


class TestHardLinksAndStagingNames:
    def test_a_hard_link_names_its_file_once(self):
        with Environment() as env:
            a = env.create_dft_trace_file_with_pid("a.pfw.gz", 1, num_events=5)
            os.link(a, os.path.join(env.temp_dir, "b.pfw.gz"))
            idx = os.path.join(env.temp_dir, "idx")
            assert _listed([env.temp_dir, a], idx) == [a]
            assert _listed([os.path.join(env.temp_dir, "b.pfw.gz"), a], idx) == [
                os.path.join(env.temp_dir, "b.pfw.gz")
            ]
            assert _rows([env.temp_dir, a], idx) == _rows(a, idx)

    def test_staging_folders_and_index_folders_are_not_read(self):
        with Environment() as env:
            a = env.create_dft_trace_file_with_pid("a.pfw.gz", 1, num_events=5)
            env.create_dft_trace_file_with_pid(".out.tmp-1/p.pfw.gz", 2, num_events=5)
            env.create_dft_trace_file_with_pid(".out.old-2/p.pfw.gz", 3, num_events=5)
            env.create_dft_trace_file_with_pid(".dftindex-x/p.pfw.gz", 4, num_events=5)
            idx = os.path.join(env.temp_dir, "idx")
            root = env.temp_dir
            assert _rows(os.path.join(root, "*", "*.gz"), idx) == 0
            for spec in (root, os.path.join(root, "**", "*.pfw.gz")):
                assert _pids(spec, idx) == [1]
            assert _listed(root, idx) == [a]
            assert _listed(os.path.join(root, "**", "*.pfw.gz"), idx) == [a]
            assert _pids(root, idx) == [1]


class TestTwoFoldersOneIndexRoot:
    def test_two_folders_in_one_list_share_an_index_root(self):
        with Environment() as env:
            a, b, shared, folders = _two_folders(env)
            both = _indexer(folders, shared)
            assert both.status().needs_work == [a, b]
            assert both.ensure().needs_work == []
            assert _pids(folders, shared) == [1, 2]
            assert _indexer(folders, shared).status().needs_work == []

    def test_a_rebuild_of_one_folder_keeps_the_data_of_the_other(self):
        with Environment() as env:
            a, b, shared, folders = _two_folders(env)
            assert _indexer(folders, shared).ensure().needs_work == []
            before = _counts(folders, shared)

            only_a = _indexer(os.path.dirname(a), shared)
            assert only_a.build(force=True).needs_work == []

            assert _indexer(folders, shared).status().needs_work == []
            assert _counts(folders, shared) == before
            assert _pids(folders, shared) == [1, 2]

    def test_a_changed_file_in_one_folder_rebuilds_only_that_folder(self):
        with Environment() as env:
            a, b, shared, folders = _two_folders(env)
            assert _indexer(folders, shared).ensure().needs_work == []
            env.create_dft_trace_file_with_pid("A/a.pfw.gz", 1, num_events=9)
            assert _indexer(folders, shared).status().needs_work == [a]
            assert _indexer(folders, shared).ensure().needs_work == []
            assert _rows(folders, shared) == _rows(a, shared) + _rows(b, shared)


class TestPathParsing:
    @pytest.mark.serial
    @pytest.mark.skipif(
        bool(os.environ.get("DFTRACER_UTILS_VALGRIND")),
        reason="a time limit cannot hold under valgrind",
    )
    def test_a_hundred_thousand_distinct_paths_construct_quickly(self):
        with Environment() as env:
            paths = [
                os.path.join(env.temp_dir, "some", "long", "dir", f"trace-{i:08d}.pfw.gz")
                for i in range(100_000)
            ]
            start = time.monotonic()
            _indexer(paths, os.path.join(env.temp_dir, "idx"))
            assert time.monotonic() - start < 20.0

    def test_a_fspath_that_shrinks_the_list_is_safe(self):
        with Environment() as env:
            trace = env.create_test_gzip_file()
            items = []

            class Shrinks:
                def __fspath__(self):
                    items.clear()
                    return trace

            items.extend([Shrinks(), trace, trace, trace])
            status = _indexer(items, os.path.join(env.temp_dir, "idx")).status()
            assert status.needs_work == [trace]


def _write_named(path, name, count=20):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, "wt") as f:
        for i in range(count):
            f.write(
                f'{{"name":"{name}","cat":"POSIX","pid":1,"tid":1,"ts":{1000000 + i * 1000},'
                f'"dur":100,"ph":1,"args":{{}}}}\n'
            )


def _counts(files, index_dir):
    df = _viewer(files, index_dir).group_by("name").agg("count").collect().to_dict()
    return dict(zip(df["name"], df[next(k for k in df if k != "name")]))


class TestForcedBuildKeepsOtherFolders:
    def test_the_forced_folder_drops_its_old_names_and_matches_a_fresh_index(self):
        with Environment() as env:
            a = os.path.join(env.temp_dir, "A", "a.pfw.gz")
            b = os.path.join(env.temp_dir, "B", "b.pfw.gz")
            _write_named(a, "old_a")
            _write_named(b, "name_b")
            shared = os.path.join(env.temp_dir, "shared_index")
            ia = _indexer(a, shared)
            ib = _indexer(b, shared)
            ia.ensure()
            ib.ensure()
            _write_named(a, "new_a", 7)
            assert ia.build(force=True).needs_work == []
            assert ib.status().needs_work == []
            both = _counts([a, b], shared)
            assert set(both) == {"new_a", "name_b"}
            assert both == _counts([a, b], os.path.join(env.temp_dir, "fresh_index"))
            assert both["new_a"] == 7

    def test_a_forced_build_of_one_folder_leaves_the_other_clean(self):
        with Environment() as env:
            a = env.create_dft_trace_file_with_pid("A/a.pfw.gz", 1)
            b = env.create_dft_trace_file_with_pid("B/b.pfw.gz", 2)
            index_dir = os.path.join(env.temp_dir, "shared_index")
            ia = _indexer(os.path.dirname(a), index_dir)
            ib = _indexer(os.path.dirname(b), index_dir)
            assert ia.ensure().needs_work == []
            assert ib.ensure().needs_work == []

            def counts():
                view = _viewer(os.path.dirname(b), index_dir)
                return view.group_by("name").agg("count").collect().to_dict()

            before = counts()
            assert before

            forced = ia.build(force=True)
            assert forced.needs_work == []
            assert ib.status().needs_work == []
            assert ib.build().needs_work == []
            assert counts() == before


# Counts the rows of a folder tree as rows, as filtered rows and as groups, with
# few open files. The limit stays in this process.
_COUNT_WITH_FEW_FILES = """
import json
import resource
import sys

from dftracer.utils import col
from dftracer.utils.trace import TraceViewer

root, limit = sys.argv[1], int(sys.argv[2])
soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
if hard != resource.RLIM_INFINITY:
    limit = min(limit, hard)
resource.setrlimit(resource.RLIMIT_NOFILE, (limit, hard))
counts = [
    lambda view: view.collect().num_rows,
    lambda view: view.lazy().filter(col("dur") > 1).collect().num_rows,
    lambda view: sum(view.group_by("name").agg("count").collect()["count"].to_list()),
]
answers = []
for count in counts:
    try:
        answers.append(int(count(TraceViewer(root))))
    except Exception as error:
        answers.append(f"{type(error).__name__}: {error}")
resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
print("ANSWERS " + json.dumps(answers))
"""

# Reads many folders in turn, twice, where each has its own index.
_READ_IN_TURN_WITH_FEW_FILES = """
import json
import resource
import sys

from dftracer.utils.trace import TraceViewer

hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
resource.setrlimit(resource.RLIMIT_NOFILE, (256, hard))
in_use = TraceViewer(sys.argv[1]).lazy().stream(batch_size=1)
next(in_use)
rows = [
    read(TraceViewer(path))
    for _ in range(2)
    for path in sys.argv[2:]
    for read in (
        lambda view: view.collect().num_rows,
        lambda view: view.duql("agg { n = count(), s = sum(dur) }").collect()["n"].to_list()[0],
    )
]
print("ANSWERS " + json.dumps([rows, 1 + sum(frame.num_rows for frame in in_use)]))
"""

# Asks one question while no file can be opened, and again after that.
_ASK_WITH_NO_FILES = """
import json
import resource
import sys

from dftracer.utils import lit
from dftracer.utils.dftracer_utils_ext import CheckpointIndexer
from dftracer.utils.trace import TraceViewer

name, path, index = sys.argv[1:4]
if name in ("need_rebuild", "has_bloom"):
    indexer = CheckpointIndexer(path, index)
    ask = {"need_rebuild": indexer.need_rebuild, "has_bloom": lambda: indexer.has_bloom}[name]
else:
    # The default index root is empty, so the columns come from the trace.
    plan = TraceViewer(path).lazy()
    ask = {
        "schema": lambda: list(plan.with_column("x", lit(1)).schema),
        "output_schema": lambda: list(plan.with_column("x", lit(1)).output_schema()),
    }[name]


def answer():
    try:
        return ask()
    except Exception as error:
        return f"{type(error).__name__}: {error}"


soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
resource.setrlimit(resource.RLIMIT_NOFILE, (0, hard))
refused = answer()
resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
print("ANSWERS " + json.dumps([refused, answer()]))
"""


@pytest.mark.skipif(sys.platform == "win32", reason="sets a limit on the open files")
class TestFewOpenFiles:
    def _answers(self, root, limit):
        return self._run(_COUNT_WITH_FEW_FILES, root, str(limit))

    def _run(self, script, *args):
        done = subprocess.run(
            [sys.executable, "-c", script, *args],
            capture_output=True,
            text=True,
            timeout=300,
        )
        lines = [line for line in done.stdout.splitlines() if line.startswith("ANSWERS ")]
        assert lines, done.stdout + done.stderr
        return json.loads(lines[-1][len("ANSWERS ") :])

    def test_a_count_over_folders_is_right_or_names_the_lack_of_open_files(self):
        folders, events, enough = 60, 5, 2048
        import resource

        hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
        # A machine with a lower hard limit cannot have enough open files.
        has_enough = hard == resource.RLIM_INFINITY or hard >= enough
        with Environment() as env:
            for state in ("new", "ready"):
                for limit in (48, 64, 100, 160, 256, enough):
                    root = os.path.join(env.temp_dir, f"{state}{limit}")
                    for i in range(folders):
                        env.create_dft_trace_file_with_pid(
                            os.path.join(root, f"f{i}", "t.pfw.gz"), 1, num_events=events
                        )
                    if state == "ready":
                        ready = self._answers(root, enough)
                        assert not has_enough or ready == [folders * events] * 3
                    answers = self._answers(root, limit)
                    for answer in answers:
                        if isinstance(answer, int):
                            assert answer == folders * events, (state, limit, answers)
                        else:
                            assert "Too many open files" in answer, (state, limit, answers)
                            # The error can name the folder by its real path.
                            assert os.path.basename(root) in answer, (state, limit, answers)
                    if limit == enough and has_enough:
                        assert answers == [folders * events] * 3

    def test_folders_read_in_turn_give_back_their_files(self):
        with Environment() as env:
            paths = [
                env.create_dft_trace_file_with_pid(f"f{i}/t.pfw.gz", 1, num_events=5)
                for i in range(70)
            ]
            rows, rows_in_use = self._run(_READ_IN_TURN_WITH_FEW_FILES, *paths)
            assert rows == [5] * (4 * (len(paths) - 1))
            assert rows_in_use == 5

    @pytest.mark.parametrize("name", ["need_rebuild", "has_bloom", "schema", "output_schema"])
    def test_an_answer_with_no_open_files_left_is_the_cause(self, name):
        with Environment() as env:
            path = env.create_dft_trace_file_with_pid("t.pfw.gz", 1, num_events=5)
            index_dir = os.path.join(env.temp_dir, "index")
            with dftu.index.Indexer([path], index_dir=index_dir) as indexer:
                indexer.ensure()
                index = indexer.get_checkpoint_indexer(path).index_dir
            refused, answer = self._run(_ASK_WITH_NO_FILES, name, path, index)
            assert "Too many open files" in str(refused)
            if name == "need_rebuild":
                assert answer is False
            elif name == "has_bloom":
                assert answer is True
            else:
                names = [column if name == "schema" else column[0] for column in answer]
                assert names == ["name", "cat", "pid", "tid", "ts", "dur", "ph", "x"]
