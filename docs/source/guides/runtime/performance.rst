:description: The runtime tuning surface in one place: worker thread count and the knobs to reach for when a scan, aggregation, or plugin run is slow.

Tune runtime performance
=========================

.. admonition:: Goal
   :class: goal

   Know which knob to reach for when a scan, aggregation, or plugin run is
   slower or heavier than it should be. This page collects the tuning surface in
   one place; it does not re-explain the runtime model (see
   :doc:`../../concepts/async-runtime`) or memory budgeting (see
   :doc:`memory-budget`, not duplicated here).

Worker thread count
--------------------

The number of worker threads the runtime schedules coroutines on is the first
knob. More threads help a workload that is CPU-bound across many independent
chunks; too many on a shared or oversubscribed node hurts more than it helps.

.. tab-set::

   .. tab-item:: C++

      ``Runtime`` (``dftracer/utils/runtime/runtime.h``, namespace
      ``dftracer::utils``) takes a thread count directly, or a full
      ``ExecutorConfig`` for finer control:

      .. code-block:: cpp

         #include <dftracer/utils/runtime/runtime.h>
         using namespace dftracer::utils;

         Runtime rt(8);   // 8 worker threads; 0 = hardware_concurrency

         ExecutorConfig config;
         config.thread_count = 8;      // running cap; 0 = hardware_concurrency
         config.io_pool_size = 4;     // I/O thread pool; 0 = one per worker
         config.min_workers = 2;      // elastic floor: start at 2, grow to
                                       // thread_count under backlog, idle-retire
                                       // back down (0 = eager, spawn all up front)
         Runtime elastic_rt(config);

      ``DFTRACER_UTILS_THREADS`` overrides any requested count at process
      start, taking precedence over both the constructor argument and
      ``ExecutorConfig::thread_count``.
      Set it to ``1`` for a single-threaded async loop while debugging.

   .. tab-item:: Python

      ``Runtime`` (``dftracer.utils.runtime.Runtime``) wraps the same C++ executor and
      adds a separate pool for plain Python callables:

      .. code-block:: python

         from dftracer.utils.runtime import Runtime
         from dftracer.utils.trace import TraceViewer

         rt = Runtime(threads=8, io_threads=8, python_threads=4)
         tv = TraceViewer("./traces", runtime=rt)  # view execution uses rt's pool

      - ``threads``: C++ executor worker threads (0 keeps the current count,
        the hardware concurrency for a new runtime).
      - ``io_threads``: C++ I/O threads, which only grow (0 keeps the count).
      - ``python_threads``: a ``ThreadPoolExecutor`` size for
        ``rt.submit(python_callable)`` (0 = ``min(32, threads)``); it does not
        affect C++-side scan/aggregation work.

      A process has one runtime, and every viewer, pipeline and index build
      runs on it. ``Runtime(threads=...)`` sets its thread count in place,
      while work runs, and the new count holds for everything after; leaving
      a ``with`` block does not stop the runtime, which runs until the
      process exits.

Many worker processes on one host
---------------------------------

A pool of worker processes that each start a default runtime sizes every one
to the whole host. Give each worker its share with
:func:`~dftracer.utils.runtime.apply_worker_share` as the pool initializer: it sets
the thread counts and the memory budget of the process to the usable CPUs and
the budget divided by the worker count.

.. code-block:: python

   from concurrent.futures import ProcessPoolExecutor

   from dftracer.utils.runtime import apply_worker_share, get_default_runtime


   def threads_of_worker(_: int) -> int:
       return get_default_runtime().threads


   if __name__ == "__main__":
       workers = 4
       with ProcessPoolExecutor(
           max_workers=workers, initializer=apply_worker_share, initargs=(workers,)
       ) as pool:
           print(list(pool.map(threads_of_worker, range(workers))))

Each worker reports the usable CPUs divided by 4, at least 1.
:func:`~dftracer.utils.runtime.worker_share` returns the same numbers without applying
them, with the environment variables a launcher can set for its workers. See
:doc:`../../environment` for the variables and the CPU and thread limits that
the default sizes follow.

Data-parallel loops: parallel_for / parallel_reduce
---------------------------------------------------------

``Runtime::parallel_for`` and ``Runtime::parallel_reduce`` (same header) are
C++-only fork-join helpers over an index range, used internally by the
columnar and scan code and available to any C++ caller. There is no Python
binding; from Python, parallelism comes from the view/DataFrame APIs that use
these internally, not from calling them directly.

.. code-block:: cpp

   Runtime& rt = dftracer::utils::default_runtime();

   // Split [0, n) into grain-sized chunks, run body on the pool, block until done.
   rt.parallel_for(n, /*grain=*/4096, [&](std::int64_t begin, std::int64_t end) {
       for (std::int64_t i = begin; i < end; ++i) process(i);
   });

   // Same split, but each chunk maps to a T and partials combine (associative).
   std::int64_t total = rt.parallel_reduce<std::int64_t>(
       n, /*grain=*/4096, /*identity=*/0,
       [&](std::int64_t begin, std::int64_t end) { return partial_sum(begin, end); },
       [](std::int64_t a, std::int64_t b) { return a + b; });

Both pick ``min(chunks, threads())`` workers and drain an atomic chunk counter
for dynamic, load-balanced scheduling.
They run inline serial for a single chunk and detect nesting so a call
already inside a ``parallel_for`` or ``parallel_reduce`` body runs serial
rather than forking a nested fork-join. ``grain`` is the
per-chunk unit size: too small and the atomic-counter overhead dominates, too
large and load balancing degrades to one chunk per worker regardless of skew.

What the DataFrame engine parallelizes
--------------------------------------

The dataframe library does not depend on the runtime.
Its kernels run in parallel only after a host installs a parallel backend.
The Python extension does this when you import it.
In C++, call ``install_runtime_parallel_backend()`` once (``dataframe/parallel.h``).
Without a backend, every kernel runs serial.

With a backend, these kernels split their input over the pool:

- group-by, the reductions and the field statistics
- filters, comparisons, arithmetic and expression evaluation
- select, take and the gathers behind filter, take and sort
- sort (a sample sort), dedup (``unique``, ``is_duplicated``) and dictionary encoding
- the hash join probe
- the string kernels, casts, prefix scans (``cumsum`` and the rest) and rolling windows

The temporal kernels, ``skew``, ``kurt`` and the logical ops run serial.
Input below the grain size also runs serial, so a small frame does not pay for the fan-out.

Against pandas, polars and DuckDB
---------------------------------

``benchmarks/dataframe_vs_pandas_polars.py`` runs the same ops over the same Arrow tables in each engine.
It has two tables:

- A generic table.
- A trace-shaped one with ``ts``, ``dur``, ``pid``, ``tid``, ``name`` and ``cat``.

After the timing, it checks the result of each engine against ours and prints how many cores each engine kept busy.
``--memory`` runs each pair of op and engine in its own process and reports how much the resident memory grows.

.. code-block:: console

   $ python benchmarks/dataframe_vs_pandas_polars.py --rows 10_000_000 --repeat 5
   $ python benchmarks/dataframe_vs_pandas_polars.py --rows 10_000_000 --memory

The table gives milliseconds, so a lower number is faster.
It is for 10M rows and 10k group keys on an Apple M4 Pro (10 performance and 4 efficiency cores), in November 2026.
The script reports the best of 5 runs, and each number is the better of two such rounds, which agreed within 20%.
The versions were pandas 3.1, polars 2.2, DuckDB 2.0 and pyarrow 26.
Every engine gave the same result as ours on every op.

.. list-table::
   :header-rows: 1
   :widths: 35 13 13 13 13 13

   * - op
     - ours
     - lazy
     - pandas
     - polars
     - duckdb
   * - filter v > 0.5
     - 26
     - 17
     - 37
     - 4.2
     - 9.4
   * - group_by k: sum v, mean v
     - 29
     - 42
     - 97
     - 45
     - 9.5
   * - sort by v
     - 110
     - 98
     - 1535
     - 149
     - 124
   * - join on k (inner)
     - 21
     - 71
     - 33
     - 33
     - 19
   * - rolling(100).mean of v
     - 3.9
     - 112
     - 44
     - 93
     - 136
   * - s contains 'file_00'
     - 11
     - 15
     - 154
     - 12
     - 14
   * - cumsum of n
     - 2.1
     - 109
     - 16
     - 27
     - 171
   * - filter then group_by
     - 40
     - 31
     - 68
     - 4.9
     - 6.8
   * - trace: 1s time buckets, count + sum dur
     - 19
     - 33
     - 46
     - 47
     - 7.3
   * - trace: slowest 100 calls
     - 14
     - 6.8
     - 61
     - 47
     - 11
   * - trace: per (pid, name) mean/max dur
     - 136
     - 158
     - 209
     - 81
     - 19
   * - trace: POSIX calls over 100us, per name count
     - 37
     - 17
     - 69
     - 2.1
     - 12
   * - trace: per-pid busy time (sum dur)
     - 7.0
     - 7.2
     - 32
     - 4.1
     - 5.5
   * - trace: gaps between calls (ts diff), p99
     - 12
     - 348
     - 73
     - 13
     - 131

``lazy`` is the same op as a plan on our ``LazyFrame``.
A plan is faster where it reads fewer columns, such as the slowest 100 calls.
Today it is much slower on ``cumsum``, ``rolling`` and the p99 of a diff.

The DuckDB numbers include the result as an Arrow table, which is what the other engines return.
Under ``--memory``, DuckDB grows the least on 7 of the 14 ops.
Ours grows between 154 MB and 431 MB on 12 of the 14 ops, 786 MB on the sort and 2.5 MB on the string search.
polars grows the most on 5 ops, up to 1192 MB on the per (pid, name) group-by.
The numbers change with the machine and the data shape, so run the script on your own machine before you choose.

Where the copies are
--------------------

The engine is zero-copy where a copy would buy nothing.

- A Series filter or slice returns a SELECTION view over the base column.
- A repeated string column stays a DICTIONARY.
- ``share()`` is a refcount.
- ``to_arrow()`` and ``to_pandas(arrow=True)`` hand the engine's buffers to Arrow without copying.
- ``to_polars()`` shares the numeric columns.

Two places copy on purpose.
``to_pandas()`` builds NumPy arrays.
A kernel over a view materializes the view once before it runs.
Every kernel is written against flat buffers, see :doc:`../../concepts/dataframe-model`.

A frame's ``filter`` / ``sort_by`` / ``take`` gather every column flat.
So a frame filtered once and read many times pays the gather once.
A gather that is the identity shares the column instead.

Where the memory budget fits in
-------------------------------------

Thread count controls how much CPU-parallel work runs at once; it does not
bound how much memory that work holds. A wide thread count over a large
group-by can build many large in-memory group maps in parallel and exhaust
memory faster than a narrow one would. See :doc:`memory-budget` for
``View::memory_budget`` / ``auto_spill`` (and the Python equivalents), which
cap and spill that side independently of the thread count set here.

Find why a query is slow
------------------------

When a ``TraceViewer`` or ``View`` query returns the right answer slowly, measure where the time goes before changing any knob.
Set environment variables at process start (full list in :doc:`../../environment`):

- ``DFTRACER_UTILS_MONITOR=tree`` prints a per-task timing tree to stderr on exit; ``deep`` and ``trace`` add detail, while ``summary`` collapses it.
- ``DFTRACER_UTILS_MONITOR_FILE=run.csv`` writes the same timing data as CSV, and ``DFTRACER_UTILS_MONITOR_MIN_US`` hides tasks below a duration threshold.
- ``DFTRACER_UTILS_LOG_LEVEL=debug`` logs index resolution, index builds, and scan phases so you see whether time goes to indexing, decompression, or aggregation (see :doc:`../tools/logging`).

.. code-block:: console

   $ DFTRACER_UTILS_MONITOR=tree DFTRACER_UTILS_LOG_LEVEL=debug \
       dftracer_view traces/ -q 'cat == "POSIX"'

In Python, call ``Runtime.get_progress()`` to poll per-worker state and per-task durations while a query runs.
Once you see which stage dominates, walk through these five checks in order:

1. Confirm the index exists and pushdown runs.
   A directory without ``.dftindex`` pays for a full scan and index build on the first query.
   Build the index explicitly instead of relying on bootstrap if ``.dftindex`` is missing; see :doc:`../core/indexing`.
   These indexed fields push down to skip unread chunks:

   - ``cat``, ``name``, ``pid``, ``ts`` and ``dur``.
   - Row-set arrows such as ``fhash -> files.path``.

   Other predicates fall back to a SIMD mask over every scanned batch without skipping I/O; see :doc:`../core/duql` and :doc:`../../concepts/indexing-and-pushdown`.
   Replacing or appending files invalidates the stale index, so the next query pays to rebuild it.

2. Narrow the scan with an earlier predicate and projection.
   Push ``filter`` or ``time_range`` before ``group_by`` so pruning skips chunks before aggregation:

   .. tab-set::

      .. tab-item:: Python

         .. code-block:: python

            # Narrower: prunes chunks outside this pid/time range before scanning.
            view.filter('pid == 1234 and ts >= 1000000 and ts < 2000000')

      .. tab-item:: C++

         .. code-block:: cpp

            view.time_range(1e6, 2e6).filter(F("pid") == 1234);

   Call ``.select({...})`` on wide row queries so unused columns are dropped before materializing; see :doc:`../analysis/views`.

3. Raise the thread count if CPU-bound across chunks.
   When a selective predicate still saturates CPU across many chunks, raise ``threads`` and ``io_threads`` as shown under `Worker thread count`_ above, or test with ``DFTRACER_UTILS_THREADS``.
   Avoid raising threads blindly on shared or oversubscribed nodes, because extra threads also allocate extra parallel group maps.

4. Cap or spill memory before adding more threads.
   Swapping or OOM kills point to memory pressure rather than thread shortage, and more threads worsen memory growth.
   Use ``memory_budget``, ``auto_spill`` and ``memory_budget_advice`` in :doc:`memory-budget` to bound memory or size how many nodes to use.

5. Materialize repeated views and rollups.
   When dashboards or batch jobs re-run the same filter or rollup, call ``.materialize()`` (or ``View::materialize(group_by, agg)`` in C++) after steps 1 to 4 are already tuned.
   Persisted results live under ``rollups/`` and ``views/`` in the index root, capped per store by ``DFTRACER_UTILS_CACHE_MAX_BYTES`` with LRU eviction.
   Deleting those directories only triggers a rebuild; see :doc:`../analysis/views` and :doc:`../analysis/aggregation`.

See also
--------

- :doc:`../../concepts/async-runtime` for the coroutine/executor model these
  knobs configure.
- :doc:`memory-budget` for bounding memory instead of CPU parallelism.
- :doc:`../../concepts/coroutine-caveats` for rules to follow before sharing
  state across a parallel body.
- :doc:`../troubleshooting` for wrong-result symptoms rather than slow queries.
