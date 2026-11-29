#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
End-to-end Dask integration tests for  utilities
Tests combining indexer and reader functionality with Dask distributed computing
"""

import json
import os
import subprocess
import sys

import pytest

try:
    import dask
    import dask.dataframe as dd

    DASK_AVAILABLE = True
except ImportError:
    DASK_AVAILABLE = False

import dftracer.utils as dftu_utils
from dftracer.utils.dftracer_utils_ext import CheckpointIndexer as NativeIndexer

from .common import Environment, determine_index_path

ASSIGN_SNIPPET = """
import json
from dftracer.utils.dask import assign_files_by_pid

paths = ["/data/trace%d.pfw.gz" % i for i in range(8)]
out = assign_files_by_pid({p: set() for p in paths}, 4)
print(json.dumps({str(w): sorted(f) for w, f in out.items()}, sort_keys=True))
"""


def _assign_in_new_process():
    done = subprocess.run(
        [sys.executable, "-c", ASSIGN_SNIPPET],
        capture_output=True,
        check=True,
        text=True,
    )
    return json.loads(done.stdout)


def test_assign_files_by_pid_is_stable_across_processes():
    """Files with no PID land on the same worker in two separate processes"""
    first = _assign_in_new_process()
    second = _assign_in_new_process()
    assert first == second
    assigned = sorted(f for files in first.values() for f in files)
    assert assigned == ["/data/trace%d.pfw.gz" % i for i in range(8)]


def test_assign_files_by_pid_groups_by_majority_pid():
    """Files that share a majority PID land on the same worker"""
    from dftracer.utils.dask import assign_files_by_pid

    out = assign_files_by_pid({"/t/a.pfw.gz": {7}, "/t/b.pfw.gz": {7, 9}, "/t/c.pfw.gz": {9}}, 4)
    worker = {f: w for w, files in out.items() for f in files}
    assert sorted(worker) == ["/t/a.pfw.gz", "/t/b.pfw.gz", "/t/c.pfw.gz"]
    assert worker["/t/a.pfw.gz"] == worker["/t/b.pfw.gz"]


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDaskIntegration:
    """End-to-end tests with Dask distributed computing"""

    def test_dask_basic_import(self):
        """Test that Dask imports work correctly"""
        assert DASK_AVAILABLE
        assert hasattr(dask, "__version__")
        assert hasattr(dd, "DataFrame")

    def test_parallel_indexer_creation(self):
        """Test creating multiple indexers in parallel with Dask"""
        with Environment(lines=1000) as env:
            # Create multiple test files
            gz_files = []
            for i in range(3):
                gz_file = env.create_test_gzip_file(
                    os.path.join(f"file_{i}", f"test_{i}.pfw.gz"), bytes_per_line=512
                )
                gz_files.append(gz_file)

            def create_and_build_indexer(gz_file):
                """Helper function to create and build an indexer"""
                try:
                    with NativeIndexer(gz_file, checkpoint_size=256 * 1024) as indexer:
                        if indexer.need_rebuild():
                            indexer.build()
                        return {
                            "file": gz_file,
                            "max_bytes": indexer.get_max_bytes(),
                            "num_lines": indexer.get_num_lines(),
                            "success": True,
                        }
                except Exception as e:
                    return {"file": gz_file, "error": str(e), "success": False}

            # Use Dask delayed for parallel processing
            delayed_tasks = [
                dask.delayed(create_and_build_indexer)(gz_file) for gz_file in gz_files
            ]
            results = dask.compute(*delayed_tasks)

            # Verify all indexers were created successfully
            assert len(results) == 3
            for result in results:
                assert result["success"]
                assert result["max_bytes"] > 0
                assert result["num_lines"] > 0

                # Verify index store was created
                index_path = env.get_index_path(result["file"])
                assert os.path.exists(index_path)


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDirectoryIndexerWithDask:
    """Tests for the directory-level Indexer API with Dask."""

    def test_directory_indexer_indexes_all_files(self):
        """Test that directory-level Indexer indexes all files in a directory."""
        with Environment(lines=100) as env:
            # Create multiple test files in the same directory
            gz_files = []
            for i in range(3):
                gz_file = env.create_test_gzip_file(f"test_{i}.pfw.gz", bytes_per_line=256)
                gz_files.append(gz_file)

            # Use directory-level Indexer
            indexer = dftu_utils.index.Indexer(env.temp_dir)

            # Check status before build
            before = indexer.status()
            assert before.total_files == 3
            assert len(before.needs_work) == 3
            assert len(before.ready) == 0

            # Build indexes
            indexer.build()

            # Check status after build
            after = indexer.status()
            assert after.total_files == 3
            assert len(after.ready) == 3
            assert len(after.needs_work) == 0

    def test_directory_indexer_ensure_indexed_idempotent(self):
        """Test that ensure is idempotent - calling multiple times is safe."""
        with Environment(lines=50) as env:
            env.create_test_gzip_file()

            indexer = dftu_utils.index.Indexer(env.temp_dir)

            # First call builds the index
            status1 = indexer.ensure()
            assert len(status1.ready) == 1

            # Second call should find everything already indexed
            status2 = indexer.ensure()
            assert len(status2.ready) == 1
            assert len(status2.needs_work) == 0


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDistributedIndex:
    """distributed_index builds one shard per worker and merges it into the root."""

    def _query(self, files, index_dir):
        table = (
            dftu_utils.trace.TraceViewer(files, index_dir=index_dir)
            .group_by("cat")
            .agg("count", "sum:dur")
            .collect()
            .to_dict()
        )
        return {k: sorted(v) for k, v in table.items()}

    def _assert_one_store_then_index_locally(self, env, files, index_path):
        assert os.path.isdir(os.path.join(index_path, "store"))
        assert not os.path.exists(os.path.join(index_path, "shards"))
        assert not os.path.exists(os.path.join(index_path, "shards.json"))

        local = determine_index_path(files[0], os.path.join(env.temp_dir, "local"))
        with dftu_utils.index.Indexer(files=files, index_dir=os.path.dirname(local)) as ix:
            ix.ensure()
        return os.path.dirname(local)

    def test_inline_build_merges_into_the_index_root(self):
        from dftracer.utils.dask import distributed_index

        with Environment(lines=100) as env:
            files = [
                env.create_test_gzip_file(os.path.join(f"g{k}", f"t{k}.pfw.gz")) for k in range(4)
            ]
            index_path = determine_index_path(files[0], env.temp_dir)
            result = distributed_index(files=files, index_dir=index_path)

            assert result["total_files"] == 4
            local_dir = self._assert_one_store_then_index_locally(env, files, index_path)
            assert self._query(files, index_path) == self._query(files, local_dir)

    def test_merges_worker_shards_into_the_index_root(self):
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import distributed_index
        from dftracer.utils.dftracer_utils_ext import Index

        with Environment(lines=100) as env:
            files = [
                env.create_test_gzip_file(os.path.join(f"f{k}", f"t{k}.pfw.gz")) for k in range(4)
            ]
            index_path = determine_index_path(files[0], env.temp_dir)

            cluster = LocalCluster(processes=True, n_workers=2, threads_per_worker=1)
            client = Client(cluster)
            try:
                result = distributed_index(files=files, index_dir=index_path, client=client)
            finally:
                client.close()
                cluster.close()

            assert result["total_files"] == 4
            assert sum(result["per_worker"]) == 4
            # Every shard arrived, so the merge left one store and no bookkeeping.
            local_dir = self._assert_one_store_then_index_locally(env, files, index_path)

            with dftu_utils.index.Indexer(files=files, index_dir=env.temp_dir) as ix:
                status = ix.status()
            assert sorted(status.ready) == sorted(files)
            assert status.needs_work == []
            assert Index(index_path).find_stale_files(files)["stale"] is False
            assert self._query(files, index_path) == self._query(files, local_dir)


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDistributedWriteTrace:
    """distributed_write_trace fans TraceViewer.export across dask workers."""

    def test_writes_reindexable_shards(self):
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import distributed_write_trace

        with Environment(lines=200) as env:
            files = [
                env.create_test_gzip_file(os.path.join(f"f{k}", f"t{k}.pfw.gz")) for k in range(3)
            ]
            with dftu_utils.index.Indexer(files=files, index_dir=env.temp_dir) as ix:
                ix.ensure()

            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:
                out = os.path.join(env.temp_dir, "shards")
                res = distributed_write_trace(
                    files, out, index_dir=env.temp_dir, files_per_task=1, client=client
                )
                assert len(res["files"]) == 3
                # Each shard is a re-indexable .pfw.gz trace.
                reidx = os.path.join(env.temp_dir, "reidx")
                with dftu_utils.index.Indexer(files=res["files"], index_dir=reidx) as ix2:
                    ix2.ensure()
                total = sum(
                    dftu_utils.trace.TraceViewer(f, index_dir=reidx).statistics()["duration_count"]
                    for f in res["files"]
                )
                assert total > 0
            finally:
                client.close()
                cluster.close()


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDaskTraceViewer:
    """Distributed TraceViewer: collect via partials, cursor pages, write."""

    def _cluster_files(self, env):
        files = [env.create_test_gzip_file(os.path.join(f"f{k}", f"t{k}.pfw.gz")) for k in range(4)]
        with dftu_utils.index.Indexer(files=files, index_dir=env.temp_dir) as ix:
            ix.ensure()
        return files

    def test_collect_matches_single_node(self):
        import pyarrow as pa
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer
        from dftracer.utils.trace import TraceViewer

        with Environment(lines=200) as env:
            files = self._cluster_files(env)
            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:
                dist = pa.table(
                    DaskTraceViewer(files, env.temp_dir, client=client)
                    .group_by("cat")
                    .agg("count", "mean:dur", "std:dur")
                    .collect()
                ).sort_by("cat")
                whole = pa.table(
                    TraceViewer(files, index_dir=env.temp_dir)
                    .group_by("cat")
                    .agg("count", "mean:dur", "std:dur")
                    .collect()
                ).sort_by("cat")
                assert dist.to_pandas().round(4).equals(whole.to_pandas().round(4))
            finally:
                client.close()
                cluster.close()

    def test_plan_order_is_free_and_limit_applies_to_merged_rows(self):
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer

        with Environment(lines=200) as env:
            files = self._cluster_files(env)
            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:
                base = DaskTraceViewer(files, env.temp_dir, client=client)
                full = base.group_by("cat").agg("count", "busy:dur").resolution("1ms").collect()
                assert full.height > 1
                # Builders after limit still shape the scan; the limit trims the
                # merged result, not each shard.
                one = base.head(1).resolution("1ms").group_by("cat").agg("count", "busy:dur")
                assert one.collect().height == 1
            finally:
                client.close()
                cluster.close()

    def test_flamegraph_matches_single_node(self, tmp_path):
        import gzip
        import json

        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer
        from dftracer.utils.trace import TraceViewer

        # One file per pid so each (pid,tid) lane lives entirely on one shard.
        files = []
        for pid in (1, 2):
            p = str(tmp_path / f"p{pid}.pfw.gz")
            rows = [
                {"ph": 1, "name": n, "cat": "c", "pid": pid, "tid": 1, "ts": t, "dur": d}
                for n, t, d in [("A", 0, 100), ("B", 10, 30), ("C", 15, 10)]
            ]
            with gzip.open(p, "wt") as f:
                f.write("\n".join(json.dumps(r) for r in rows) + "\n")
            files.append(p)
        with dftu_utils.index.Indexer(files=files, index_dir=str(tmp_path)) as ix:
            ix.ensure()

        cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
        client = Client(cluster)
        try:
            dist = (
                DaskTraceViewer(files, str(tmp_path), client=client)
                .flamegraph()
                .to_arrow()
                .to_pydict()
            )
            whole = (
                TraceViewer(files, index_dir=str(tmp_path))
                .flamegraph()
                .collect()
                .to_arrow()
                .to_pydict()
            )

            def totals(d):
                return {n: d["total"][i] for i, n in enumerate(d["name"])}

            assert totals(dist) == totals(whole)
            # A folds across both pid lanes: 100 + 100.
            assert totals(dist)["A"] == 200
        finally:
            client.close()
            cluster.close()

    def test_materialize_row_view_distributed(self, tmp_path):
        import pyarrow as pa
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer
        from dftracer.utils.trace import TraceViewer

        with Environment(lines=200) as env:
            files = self._cluster_files(env)
            mv_root = str(tmp_path / "mv")

            def full_count():
                tv = (
                    TraceViewer(files, index_dir=env.temp_dir)
                    .filter('cat == "STDIO"')
                    .views_root(mv_root)
                )
                return sum(pa.record_batch(c).num_rows for c in tv.stream(batch_size=128))

            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:
                base = full_count()
                assert base > 0

                # Each shard materializes its own subdir; coordinator writes one
                # manifest over the full base set.
                DaskTraceViewer(files, env.temp_dir, client=client, files_per_task=1).filter(
                    'cat == "STDIO"'
                ).views_root(mv_root).materialize()

                parts = [
                    f for _root, _dirs, fs in os.walk(mv_root) for f in fs if f.endswith(".pfw.gz")
                ]
                assert len(parts) >= 2, "expected one part per shard"

                # A matching full read returns the same events (served from parts).
                assert full_count() == base
            finally:
                client.close()
                cluster.close()

    def test_materialize_row_view_processes_share_one_view_root(self):
        import pyarrow as pa
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer
        from dftracer.utils.trace import TraceViewer

        with Environment(lines=200) as env:
            files = self._cluster_files(env)

            def query():
                return TraceViewer(files, index_dir=env.temp_dir).filter('cat == "STDIO"')

            def rows():
                return sum(pa.record_batch(c).num_rows for c in query().stream(batch_size=128))

            def parts(views):
                return sorted(
                    os.path.join(r, f)
                    for r, _d, fs in os.walk(views)
                    for f in fs
                    if f.endswith(".pfw.gz")
                )

            cluster = LocalCluster(processes=True, n_workers=2, threads_per_worker=1)
            client = Client(cluster)
            try:
                base = rows()
                assert base > 0

                DaskTraceViewer(files, env.temp_dir, client=client, files_per_task=1).filter(
                    'cat == "STDIO"'
                ).materialize()

                views = os.path.join(env.temp_dir, ".dftindex", "views")
                slugs = os.listdir(views)
                assert len(slugs) == 1
                root = os.path.join(views, slugs[0])
                found = parts(views)
                assert len(found) >= 2
                for part in found:
                    rel = os.path.relpath(part, root).split(os.sep)
                    assert rel[0] == "parts" and rel[1].startswith("shard-")
                assert os.path.isdir(os.path.join(root, "store"))
                stray = [
                    r for r, ds, _f in os.walk(os.path.join(root, "parts")) if ".dftindex" in ds
                ]
                assert stray == []

                assert rows() == base
                assert parts(views) == found
            finally:
                client.close()
                cluster.close()

    def test_pages_cover_all_events_once(self, tmp_path):
        import gzip

        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer

        # Disjoint, globally-unique ts per file so cursor paging has no ties.
        files = []
        for k in range(4):
            p = str(tmp_path / f"t{k}.pfw.gz")
            with gzip.open(p, "wt") as f:
                for i in range(250):
                    f.write(
                        '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,'
                        '"ts":%d,"dur":%d,"args":{}}\n' % (1000 + k * 1000 + i, 10 + i)
                    )
            files.append(p)
        with dftu_utils.index.Indexer(files=files, index_dir=str(tmp_path)) as ix:
            ix.ensure()

        cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
        client = Client(cluster)
        try:
            dv = DaskTraceViewer(files, str(tmp_path), client=client).select("ts", "dur")
            seen = []
            for tbl in dv.pages(page_size=97):
                seen.extend(tbl.column("ts").to_pylist())
            assert len(seen) == 1000  # all events, once
            assert len(set(seen)) == 1000  # no page overlap
        finally:
            client.close()
            cluster.close()

    def test_collect_cache_matches_and_reuses(self, tmp_path):
        import pyarrow as pa
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer

        with Environment(lines=200) as env:
            files = self._cluster_files(env)
            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:

                def agg():
                    return (
                        DaskTraceViewer(files, env.temp_dir, client=client)
                        .rollup_root(str(tmp_path / "vc"))
                        .group_by("cat")
                        .agg("count", "mean:dur")
                    )

                plain = pa.table(agg().collect()).sort_by("cat")
                assert agg().reconstruct_if_cached() is None  # cold
                agg().materialize()  # build the rollup MV
                warm = agg().reconstruct_if_cached()
                assert warm is not None  # read it back, no scan
                assert (
                    pa.table(warm)
                    .sort_by("cat")
                    .to_pandas()
                    .round(6)
                    .equals(plain.to_pandas().round(6))
                )
            finally:
                client.close()
                cluster.close()

    def test_cache_terminals_gated_to_aggregation(self):
        from dftracer.utils.dask import DaskAggregatedTraceViewer, DaskTraceViewer

        with Environment(lines=50) as env:
            files = self._cluster_files(env)
            base = DaskTraceViewer(files, env.temp_dir)
            # Raw viewer has no cache terminals; group_by promotes to the type
            # that does.
            assert not hasattr(base, "reconstruct_if_cached")
            assert not hasattr(base.select("ts"), "reconstruct_if_cached")
            assert isinstance(base.group_by("cat"), DaskAggregatedTraceViewer)
            assert isinstance(base.agg("count"), DaskAggregatedTraceViewer)
            # An aggregated viewer stays aggregated through further ops.
            assert isinstance(base.group_by("cat").time_range(0, 1), DaskAggregatedTraceViewer)


def _native_row_count(records):
    assert isinstance(records.regular, dftu_utils.DataFrame)
    return len(records.regular)


def _index_records_row_count(records):
    tables = (records.regular, records.aggregated, records.counters)
    return sum(t.num_rows for t in tables)


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestIndexRecordFutures:
    """DaskTraceViewer.index_record_futures: one ungathered future per worker."""

    @staticmethod
    def _rows(table):
        return sorted((r["name"], r["pid"], r["count"]) for r in table.to_pylist())

    def test_futures_cover_the_local_index_records_read(self):
        import time

        import pyarrow as pa
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer, ProgressAggregator

        with Environment(lines=300) as env:
            files = [
                env.create_test_gzip_file(os.path.join(f"f{k}", f"t{k}.pfw.gz")) for k in range(3)
            ]
            with dftu_utils.index.Indexer(
                files=files,
                index_dir=env.temp_dir,
                aggregation_config=dftu_utils.index.AggregationConfig(time_interval_ms=1000),
            ) as ix:
                ix.ensure()
            local = pa.table(
                dftu_utils.trace.TraceViewer(files, index_dir=env.temp_dir)
                .group_by("name", "pid")
                .agg("count")
                .collect_index_records()
                .regular
            )
            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:
                dv = (
                    DaskTraceViewer(files, env.temp_dir, client=client)
                    .group_by("name", "pid")
                    .agg("count")
                )
                futures = dv.index_record_futures()
                assert len(futures) == 2
                parts = client.gather(futures)
                regular = pa.concat_tables(
                    [p.regular for p in parts],
                    promote_options="permissive",
                )
                assert self._rows(regular) == self._rows(local)
                assert self._rows(dv.collect_index_records().regular) == self._rows(local)
                native = client.gather(dv.index_record_futures(native=True))
                assert all(isinstance(p.regular, dftu_utils.DataFrame) for p in native)
                assert self._rows(
                    pa.concat_tables(
                        [p.regular.to_arrow() for p in native], promote_options="permissive"
                    )
                ) == self._rows(local)
                sizes = client.gather(
                    dv.index_record_futures(map_fn=_native_row_count, native=True)
                )
                assert sum(sizes) == sum(len(p.regular) for p in native)

                seen = []
                with ProgressAggregator(
                    client, lambda done, total, phase: seen.append((phase, done, total))
                ):
                    counts = client.gather(
                        dv.index_record_futures(
                            map_fn=_index_records_row_count, progress="index records read"
                        )
                    )
                    deadline = time.monotonic() + 10
                    while not seen and time.monotonic() < deadline:
                        time.sleep(0.05)
                assert sum(counts) == sum(_index_records_row_count(p) for p in parts)
                assert seen and {phase for phase, _, _ in seen} == {"index records read"}
                assert seen[-1][1] <= seen[-1][2]
            finally:
                client.close()
                cluster.close()


if __name__ == "__main__":
    pytest.main([__file__])
