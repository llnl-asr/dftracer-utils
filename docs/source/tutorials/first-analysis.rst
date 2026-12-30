:description: Create a DFTracer trace, index it, and run an aggregation query that prints a small table, in Python or C++.

Your first analysis
===================

By the end you will have created a DFTracer trace, indexed it, and run an
aggregation query over it that prints a small table. Type each command in
order. The expected output is shown so you can check each step. It takes about
five minutes.

Each analysis step is shown in both **Python** and **C++**. Pick the tab for
your language and follow it top to bottom. Both paths read the same trace and
give the same numbers.

Before you start, install the package (see
:doc:`../getting-started/installation`) so that ``import dftracer.utils`` works
for the Python tabs. The C++ tabs link ``dftracer::utils`` (see
:doc:`../developers` to build it).

Shared setup: create and index a trace
--------------------------------------

Steps 1 and 2 are language-agnostic setup: they produce one ``.pfw.gz`` trace
and its index, which both the Python and C++ analysis below read. Run them once,
in Python.

1. Create a trace
~~~~~~~~~~~~~~~~~

DFTracer traces are line-delimited JSON, usually gzip-compressed
(``.pfw.gz``). The Python ``Indexer`` and ``TraceViewer`` read gzip files only,
whether the file has one member or many. A plain ``.pfw``, ``.jsonl`` or
``.ndjson`` file has to be gzipped first. Write a tiny
gzip trace so the rest of the page has something to read:

.. code-block:: python

   import gzip

   with gzip.open("trace.pfw.gz", "wt") as f:
       for i in range(500):
           cat = "POSIX" if i % 2 else "STDIO"
           f.write(
               f'{{"name":"read","cat":"{cat}","pid":1,"tid":1,'
               f'"ts":{1000 + i},"dur":{10 + i},"ph":1,"args":{{}}}}\n'
           )

You now have ``trace.pfw.gz`` with 500 events, alternating between the
categories ``POSIX`` and ``STDIO``.

2. Index it
~~~~~~~~~~~

Indexing builds a fast, queryable index next to the trace. It is idempotent:
running it again on an unchanged trace does nothing. The index is shared, so the
Python and C++ analysis paths both use it.

.. code-block:: python

   import dftracer.utils as dft

   with dft.index.Indexer(files=["trace.pfw.gz"]) as ix:
       ix.ensure()

The CLI does the same without Python. It indexes every trace under a directory,
so run ``dftracer_index .`` in the folder that holds ``trace.pfw.gz``.

3. Group and aggregate
----------------------

Group the events by category and aggregate three ways: a row ``count``, the sum
of ``dur``, and the mean of ``dur``. The aggregate columns are named after the
spec: ``count``, ``sum_dur``, ``mean_dur``.

.. tab-set::

   .. tab-item:: Python

      ``TraceViewer`` is the entry point for reading a trace. It is a lazy
      ``LazyFrame`` over the trace: its builder methods chain and do no work,
      and ``collect()`` runs the scan and returns the native ``DataFrame``.

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         df = (
             TraceViewer("trace.pfw.gz")
             .group_by("cat")
             .agg("count", "sum:dur", "mean:dur")
             .sort_by("cat")
             .collect()
         )
         print(df.to_pandas())

      Expected output (one row per category):

      .. code-block:: text

              cat  count  sum_dur  mean_dur
         0  posix    250    65000     260.0
         1  stdio    250    64750     259.0

      ``collect()`` returns a native ``DataFrame``; ``to_pandas()``
      converts it at the edge, only when you ask. Note the lowercase
      ``posix``/``stdio``:
      ``group_by`` canonicalizes ``cat`` to lowercase, so a
      ``cat == "POSIX"`` filter still matches the raw events but the grouped
      output key is ``posix``.

      The same query reads as one duql text. A duql ``group`` keeps the
      value as stored, so the keys come back as ``POSIX`` and ``STDIO``:

      .. code-block:: python

         df = (
             TraceViewer("trace.pfw.gz")
             .duql("group cat { count(), sum(dur), mean(dur) } | sort cat")
             .collect()
         )

      The unnamed entries give the columns ``count``, ``sum_dur`` and
      ``mean_dur``. :doc:`analysis-in-depth` uses duql text and the Python duql
      builder in more depth.

   .. tab-item:: C++

      ``View`` is the C++ entry point (namespace
      ``dftracer::utils::trace::views``). The builder methods chain the same
      way; ``View`` is itself a ``LazyFrame`` over the trace scan
      (``dataframe::LazyOps<View>``), so its own ``collect()`` runs the scan
      directly and returns a coroutine task. ``.get()`` drives that to completion
      for a non-coroutine caller such as ``main()`` and gives a
      ``dstd::Result<DataFrame>``. ``.value()`` takes the table out, or ends the
      program with the error.

      .. code-block:: cpp

         #include <dftracer/utils/trace/views/view.h>

         #include <cstdint>
         #include <cstdio>

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;

         int main() {
             auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                           .group_by({GroupKey::cat()})
                           .agg({AggSpec(AggOp::Count),
                                 AggSpec(AggOp::Sum, "dur"),
                                 AggSpec(AggOp::Mean, "dur")})
                           .sort_by("cat")
                           .collect()
                           .get()  // blocks
                           .value();

             auto cat = df.column("cat");
             const auto count = df.column("count").materialize();
             const auto sum_dur = df.column("sum_dur").materialize();
             const auto mean_dur = df.column("mean_dur").materialize();
             for (std::int64_t i = 0; i < df.num_rows(); ++i)
                 std::printf("%-6.*s %4lld %8llu %8.1f\n",
                             static_cast<int>(cat.string_at(i).size()),
                             cat.string_at(i).data(),
                             static_cast<long long>(count.data<std::int64_t>()[i]),
                             static_cast<unsigned long long>(
                                 sum_dur.data<std::uint64_t>()[i]),
                             mean_dur.data<double>()[i]);
         }

      Expected output (one row per category):

      .. code-block:: text

         posix   250    65000    260.0
         stdio   250    64750    259.0

      The default aggregate column names are ``count``, ``sum_dur``,
      ``mean_dur``; access a column by name with ``df.column(...)`` (the
      ``DataFrame`` has no ``operator[]``). ``sum_dur`` is an unsigned 64-bit
      column (``dur`` is a non-negative field). Result columns may be chunked,
      so call ``materialize()`` before ``data<std::uint64_t>()``. Inside async code, ``co_await`` the task
      instead of ``.get()``. See :doc:`../concepts/coroutine-caveats`.

4. Filter before aggregating
----------------------------

Add a predicate to keep only the rows you care about. Build it with ``col`` in
Python and ``Field`` in C++:
the same predicate reads almost identically in Python and C++. Keep only the
``POSIX`` events, then aggregate as before.

.. tab-set::

   .. tab-item:: Python

      Compose the predicate with Python operators and pass its string form to
      ``duql``:

      .. code-block:: python

         from dftracer.utils import col
         from dftracer.utils.trace import TraceViewer

         df = (
             TraceViewer("trace.pfw.gz")
             .duql(str(col("cat") == "POSIX"))
             .group_by("cat")
             .agg("count", "mean:dur")
             .collect()
         )
         print(df.to_pandas())

      Expected output (only the ``POSIX`` group survives the filter):

      .. code-block:: text

                 cat  count  mean_dur
            0  posix    250     260.0

   .. tab-item:: C++

      The C++ ``Field`` builder (namespace ``dftracer::utils::duql``, header
      ``duql/builder.h``) mirrors the Python ``col``. ``Field("cat") == "POSIX"``
      returns an ``Expr``; ``.to_string()`` serializes it to the duql string that
      ``View::duql`` takes.

      .. code-block:: cpp

         #include <dftracer/utils/duql/builder.h>
         #include <dftracer/utils/trace/views/view.h>

         #include <cstdint>
         #include <cstdio>

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;
         using dftracer::utils::duql::Field;

         int main() {
             auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                           .duql((Field("cat") == "POSIX").to_string())
                           .group_by({GroupKey::cat()})
                           .agg({AggSpec(AggOp::Count),
                                 AggSpec(AggOp::Mean, "dur")})
                           .collect()
                           .get().value();

             auto cat = df.column("cat");
             const auto count = df.column("count").materialize();
             const auto mean_dur = df.column("mean_dur").materialize();
             for (std::int64_t i = 0; i < df.num_rows(); ++i)
                 std::printf("%-6.*s %4lld %8.1f\n",
                             static_cast<int>(cat.string_at(i).size()),
                             cat.string_at(i).data(),
                             static_cast<long long>(count.data<std::int64_t>()[i]),
                             mean_dur.data<double>()[i]);
         }

      Expected output (only the ``POSIX`` group survives the filter):

      .. code-block:: text

         posix   250    260.0

5. Point at a directory
-----------------------

In practice a run produces many traces in a directory tree. Point at the
**directory** and the reader scans the tree for trace files in parallel.
Do not glob and pass a file list yourself; the built-in scanner is faster and
recursive. Put your trace in a folder and read the folder:

.. code-block:: python

   import os, shutil

   os.makedirs("traces", exist_ok=True)
   shutil.copy("trace.pfw.gz", "traces/trace.pfw.gz")

Now read the folder.

.. tab-set::

   .. tab-item:: Python

      Pass the directory to ``TraceViewer``:

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         df = (
             TraceViewer("traces")
             .group_by("cat")
             .agg("count")
             .sort_by("cat")
             .collect()
         )
         print(df.to_pandas())

      Expected output (both categories, counted across every ``.pfw.gz`` under
      ``traces/``):

      .. code-block:: text

                 cat  count
            0  posix    250
            1  stdio    250

   .. tab-item:: C++

      ``View::from_directory`` scans the tree in parallel. It is self-contained,
      so it returns a coroutine task; drive it with ``.get()`` (or
      ``co_await`` it in async code), take the ``View`` with ``.value()``, then
      chain as usual.

      .. code-block:: cpp

         #include <dftracer/utils/trace/views/view.h>

         #include <cstdint>
         #include <cstdio>

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;

         int main() {
             View view = View::from_directory(dstd::Path("traces")).get().value();
             auto df = view.group_by({GroupKey::cat()})
                           .agg({AggSpec(AggOp::Count)})
                           .sort_by("cat")
                           .collect()
                           .get().value();

             auto cat = df.column("cat");
             const auto count = df.column("count").materialize();
             for (std::int64_t i = 0; i < df.num_rows(); ++i)
                 std::printf("%-6.*s %4lld\n",
                             static_cast<int>(cat.string_at(i).size()),
                             cat.string_at(i).data(),
                             static_cast<long long>(count.data<std::int64_t>()[i]));
         }

      Expected output (both categories, counted across every ``.pfw.gz`` under
      ``traces/``):

      .. code-block:: text

         posix   250
         stdio   250

Read events, not aggregates
---------------------------

A query with no ``group_by`` or ``agg`` returns the matching events, one row
each. Nothing scans until ``collect()``. Use ``collect_index_records()`` to split
events into the ``regular``, ``counters`` and ``aggregated`` phase families, and
``stream()`` to read in chunks without holding the result:

.. code-block:: python

   view = TraceViewer("traces/")

   events = view.filter('cat == "POSIX"').collect()
   regular = view.filter('cat == "POSIX"').collect_index_records().regular

   for chunk in view.filter('cat == "POSIX"').stream(batch_size=10000):
       process(chunk.to_arrow())

By default ``ts`` and ``dur`` use the trace's native time unit, from its ``CM``
``time_metric`` event (no event means microseconds). ``view.time_unit("us")``
rescales them for display, and predicates always match the native unit. See
:doc:`../api/trace_viewer` for the full builder.

What's next
-----------

- :doc:`duql-first-steps` teaches duql, the query language, step by step.
- :doc:`analysis-in-depth` turns these pieces into a real analysis: derived
  columns, a richer query, reshaping the result, and exporting it.
- :doc:`../guides/index` has one how-to page for each common task.
