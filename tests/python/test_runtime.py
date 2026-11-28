#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Test cases for Runtime Python bindings."""

from contextlib import contextmanager

import pytest

import dftracer.utils as dftu_utils


class TestRuntimeCreation:
    def test_default_threads(self):
        rt = dftu_utils.runtime.Runtime()
        assert rt.threads > 0

    def test_custom_threads(self):
        rt = dftu_utils.runtime.Runtime(threads=2)
        assert rt.threads == 2
        rt.shutdown()

    def test_context_manager(self):
        with dftu_utils.runtime.Runtime(threads=2) as rt:
            assert rt.threads == 2

    def test_shutdown_idempotent(self):
        rt = dftu_utils.runtime.Runtime(threads=2)
        rt.shutdown()
        rt.shutdown()  # should not raise

    def test_get_progress(self):
        rt = dftu_utils.runtime.Runtime(threads=2)
        p = rt.get_progress()
        assert isinstance(p, dict)
        assert "total" in p
        assert "completed" in p
        rt.shutdown()

    def test_is_responsive(self):
        rt = dftu_utils.runtime.Runtime(threads=2)
        assert rt.is_responsive() is True
        rt.shutdown()

    def test_get_default_runtime(self):
        rt = dftu_utils.runtime.get_default_runtime()
        assert isinstance(rt, dftu_utils.runtime.Runtime)

    def test_every_runtime_is_the_process_runtime(self):
        default = dftu_utils.runtime.get_default_runtime()
        dftu_utils.runtime.Runtime(threads=1)
        assert default.threads == 1
        dftu_utils.runtime.Runtime(threads=2)
        assert default.threads == 2

    def test_leaving_a_with_block_keeps_the_runtime_running(self):
        with dftu_utils.runtime.Runtime(threads=2):
            pass
        assert dftu_utils.runtime.get_default_runtime().is_responsive() is True


class TestRuntimeProgress:
    """Progress tracking tests."""

    def test_progress_keys(self):
        rt = dftu_utils.runtime.Runtime(threads=2)
        p = rt.get_progress()
        for key in (
            "total",
            "completed",
            "running",
            "queued",
            "failed",
            "workers",
            "tasks",
            "errors",
        ):
            assert key in p
        rt.shutdown()

    def test_progress_counts_are_consistent(self):
        # The process runtime is shared, so its counts include earlier work.
        rt = dftu_utils.runtime.Runtime(threads=2)
        p = rt.get_progress()
        assert p["completed"] + p["failed"] <= p["total"]
        assert isinstance(p["tasks"], list)
        assert isinstance(p["errors"], list)
        rt.shutdown()

    def test_progress_workers_present(self):
        rt = dftu_utils.runtime.Runtime(threads=2)
        p = rt.get_progress()
        assert isinstance(p["workers"], list)
        assert len(p["workers"]) >= 1
        for w in p["workers"]:
            assert "id" in w
            assert "idle" in w
            assert "task" in w
            assert "queue_depth" in w
        rt.shutdown()

    def _indexed(self, env):
        gz = env.create_test_gzip_file()
        with dftu_utils.index.Indexer(files=[gz], index_dir=env.temp_dir) as ix:
            ix.ensure()
        return gz

    @contextmanager
    def _streaming(self):
        """The path and index of a fresh trace and the runtime to stream it with;
        the runtime is shut down when the block ends, so the progress read after
        it is the progress of the finished run. The viewer is built inside the
        block, because building it submits work to the shared runtime."""
        from .common import Environment

        with Environment(lines=10) as env:
            gz = self._indexed(env)
            rt = dftu_utils.runtime.Runtime(threads=2)
            try:
                yield gz, env.temp_dir, rt
            finally:
                rt.shutdown()

    def test_progress_after_stream(self):
        with self._streaming() as (gz, index_dir, rt):
            list(dftu_utils.trace.TraceViewer(gz, index_dir=index_dir, runtime=rt).stream())
        p = rt.get_progress()
        assert p["total"] >= 1
        assert p["completed"] >= 1

    def test_progress_task_details(self):
        with self._streaming() as (gz, index_dir, rt):
            list(dftu_utils.trace.TraceViewer(gz, index_dir=index_dir, runtime=rt).stream())
        p = rt.get_progress()
        assert len(p["tasks"]) >= 1
        task = p["tasks"][0]
        assert "name" in task and "state" in task
        assert task["state"] == "completed"
        assert task["execution_duration_ms"] >= 0
        assert task["queued_duration_ms"] >= 0

    def test_progress_after_multiple_ops(self):
        with self._streaming() as (gz, index_dir, rt):
            viewer = dftu_utils.trace.TraceViewer(gz, index_dir=index_dir, runtime=rt)
            list(viewer.stream())
            list(viewer.stream())
            viewer.statistics()
        p = rt.get_progress()
        assert p["total"] >= 3
        assert p["completed"] >= 3
        assert len(p["tasks"]) >= 3

    def test_progress_no_failures_on_success(self):
        with self._streaming() as (gz, index_dir, rt):
            # The process runtime is shared, so earlier tests may have failed
            # tasks in it. This stream must add no failure of its own. The
            # snapshot comes first: building the viewer already submits work.
            before = rt.get_progress()
            list(dftu_utils.trace.TraceViewer(gz, index_dir=index_dir, runtime=rt).stream())
        p = rt.get_progress()
        assert p["failed"] == before["failed"]
        assert isinstance(p["errors"], list)


if __name__ == "__main__":
    pytest.main([__file__])
