:description: Turn one aggregation into a complete analysis with a richer query, a derived column, reshaping, a summary number, and an export.

Analysis in depth
=================

In :doc:`first-analysis` you ran a single aggregation. This tutorial turns that
into a complete analysis: a richer query, a derived column you compute
yourself, a couple of reshaping steps, a summary number, and an export. Type
each block in order.

Every analysis step is shown in both **Python** and **C++**: pick your tab and
follow it. The two paths read the same trace and produce the same numbers. Every
step runs on one trace you build in step 1, and the expected output is shown
after each command.

1. Build a richer trace
-----------------------

This is shared, language-agnostic setup. The introductory trace had a single event
name; here we want several, so grouping and filtering have something to
separate. Write three event kinds, each with its own duration:

.. code-block:: python

   import gzip

   DURS = {"read": 100, "write": 200, "open": 50}
   NAMES = ["read", "write", "open"]

   with gzip.open("app.pfw.gz", "wt") as f:
       for i in range(300):
           name = NAMES[i % 3]
           f.write(
               f'{{"name":"{name}","cat":"POSIX","pid":1,"tid":1,'
               f'"ts":{1000 + i},"dur":{DURS[name]},"ph":1,"args":{{}}}}\n'
           )

This produces 300 events. There are 100 events each of ``read`` with duration 100,
``write`` with duration 200, and ``open`` with duration 50.
The reader indexes the trace on first touch, so there is no required separate index step.

When pointing at a full application run rather than a single file, ``TraceViewer`` and ``View`` accept a directory of traces (such as ``traces/``) or a list of files.
A directory is scanned recursively for ``*.gz`` files.
In C++, open a directory with ``View::from_directory(dstd::Path("traces/")).get().value()``.

To warm the index ahead of queries, index explicitly with ``Indexer``:

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils.index import Indexer

         with Indexer("app.pfw.gz") as ix:
             ix.ensure()

   .. tab-item:: C++

      .. code-block:: cpp

         #include <dftracer/utils/trace/index/indexer.h>
         using namespace dftracer::utils::trace::index;

         Indexer indexer = Indexer::open({"app.pfw.gz"}).value();
         indexer.build().value();

See :doc:`../guides/core/indexing` for full indexing details.

2. Aggregate everything
-----------------------

Start from the full picture. Group by event name, aggregate, and sort the result
by name so the output is stable.

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         df = (
             TraceViewer("app.pfw.gz")
             .group_by("name")
             .agg("count", "sum:dur", "mean:dur")
             .sort_by("name")
             .collect()
         )
         print(df.to_pandas())

      Expected output:

      .. code-block:: text

               name  count  sum_dur  mean_dur
          0    open    100     5000      50.0
          1    read    100    10000     100.0
          2   write    100    20000     200.0

   .. tab-item:: C++

      .. code-block:: cpp

         #include <dftracer/utils/trace/views/view.h>

         #include <cstdint>
         #include <cstdio>

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;

         int main() {
             auto df = View::from_file(dstd::Path("app.pfw.gz"))
                           .group_by({GroupKey::name()})
                           .agg({AggSpec(AggOp::Count),
                                 AggSpec(AggOp::Sum, "dur"),
                                 AggSpec(AggOp::Mean, "dur")})
                           .sort_by("name")
                           .collect()
                           .get().value();

             auto name = df.column("name");
             const auto count = df.column("count").materialize();
             const auto sum_dur = df.column("sum_dur").materialize();
             const auto mean_dur = df.column("mean_dur").materialize();
             for (std::int64_t i = 0; i < df.num_rows(); ++i)
                 std::printf("%-6.*s %4lld %8llu %8.1f\n",
                             static_cast<int>(name.string_at(i).size()),
                             name.string_at(i).data(),
                             static_cast<long long>(count.data<std::int64_t>()[i]),
                             static_cast<unsigned long long>(
                                 sum_dur.data<std::uint64_t>()[i]),
                             mean_dur.data<double>()[i]);
         }

      Expected output:

      .. code-block:: text

         open    100     5000     50.0
         read    100    10000    100.0
         write   100    20000    200.0

3. Query with a predicate
-------------------------

Now narrow to the events that matter. Predicates compose with logical operators
and offer string matchers. Use ``like`` for SQL wildcards and ``contains``
for substring matching. Keep the events whose name contains the letter ``r`` and whose
duration is at least 100 microseconds.

.. tab-set::

   .. tab-item:: Python

      The Python builder composes with ``&`` (and), ``|`` (or), and ``~`` (not):

      .. code-block:: python

         from dftracer.utils import col
         from dftracer.utils.trace import TraceViewer

         q = col("name").like("%r%") & (col("dur") >= 100)

         df = (
             TraceViewer("app.pfw.gz")
             .duql(str(q))
             .group_by("name")
             .agg("count", "sum:dur", "mean:dur")
             .sort_by("name")
             .collect()
         )
         print(df.to_pandas())

      Expected output (``open`` is dropped: it has no ``r`` and its duration is
      below the threshold):

      .. code-block:: text

               name  count  sum_dur  mean_dur
          0    read    100    10000     100.0
          1   write    100    20000     200.0

      The same filter and aggregation read as one duql text, and the Python
      duql builder gives the same query as values. Both run on the viewer
      through ``duql(...)`` or ``on(...)``:

      .. code-block:: python

         from dftracer.utils.duql import Pipe, c, fn

         text = TraceViewer("app.pfw.gz").duql(
             'where name like "%r%" and dur >= 100 '
             "| group name { n = count(), total = sum(dur) } | sort name"
         )
         built = (
             Pipe()
             .where(c("name").like("%r%") & (c("dur") >= 100))
             .group("name", n=fn.count(), total=c("dur").sum())
             .sort("name")
             .on(TraceViewer("app.pfw.gz"))
         )
         print(built.collect().to_pandas())

      Expected output (``text.collect()`` gives the same rows):

      .. code-block:: text

               name    n  total
          0    read  100  10000
          1   write  100  20000

      duql also reads names that a trace stores by hash through row sets
      of the record schema's source, for example
      ``fhash -> files.path like "%/scratch/%"`` or
      ``hhash -> hosts.name == "node01"`` in ``TraceViewer.duql``. Those
      need traces that carry the matching metadata, so they are not part of
      this tutorial's path; see the :doc:`../guides/core/duql` guide.

   .. tab-item:: C++

      The C++ ``Field`` builder composes with ``&&``, ``||``, and ``!`` (the
      C++ operators) and has the same matchers. ``.to_string()`` hands the built
      expression to ``View::duql``.

      .. code-block:: cpp

         #include <dftracer/utils/duql/builder.h>
         #include <dftracer/utils/trace/views/view.h>

         #include <cstdint>
         #include <cstdio>

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;
         using dftracer::utils::duql::Field;

         int main() {
             auto q = Field("name").like("%r%") && (Field("dur") >= 100);

             auto df = View::from_file(dstd::Path("app.pfw.gz"))
                           .duql(q.to_string())
                           .group_by({GroupKey::name()})
                           .agg({AggSpec(AggOp::Count),
                                 AggSpec(AggOp::Sum, "dur"),
                                 AggSpec(AggOp::Mean, "dur")})
                           .sort_by("name")
                           .collect()
                           .get().value();

             auto name = df.column("name");
             const auto count = df.column("count").materialize();
             const auto sum_dur = df.column("sum_dur").materialize();
             const auto mean_dur = df.column("mean_dur").materialize();
             for (std::int64_t i = 0; i < df.num_rows(); ++i)
                 std::printf("%-6.*s %4lld %8llu %8.1f\n",
                             static_cast<int>(name.string_at(i).size()),
                             name.string_at(i).data(),
                             static_cast<long long>(count.data<std::int64_t>()[i]),
                             static_cast<unsigned long long>(
                                 sum_dur.data<std::uint64_t>()[i]),
                             mean_dur.data<double>()[i]);
         }

      Expected output (``open`` is dropped: it has no ``r`` and its duration is
      below the threshold):

      .. code-block:: text

         read    100    10000    100.0
         write   100    20000    200.0

      For names stored by hash, write an arrow such as
      ``fhash -> files.path`` in ``View::duql``; see
      :doc:`../guides/core/duql`.

4. Derive a column yourself
---------------------------

The aggregation already gave you ``mean_dur``, but you will often need a metric
the aggregator did not compute. Build one from the columns you have and attach
it to the collected frame. Recreate the mean from ``sum_dur`` and ``count`` to
see it match.

.. tab-set::

   .. tab-item:: Python

      Use ``F`` to name columns, combine them arithmetically, and evaluate the
      expression against the frame with ``df.apply(...)`` to get a ``Series``
      back:

      .. code-block:: python

         from dftracer.utils import F
         from dftracer.utils.trace import TraceViewer

         df = (
             TraceViewer("app.pfw.gz")
             .group_by("name")
             .agg("count", "sum:dur")
             .sort_by("name")
             .collect()
         )

         avg = df.apply(F.sum_dur / F.count)     # a Series
         df = df.with_column("avg_dur", avg)     # attach it as a new column
         print(df.to_pandas())

      Expected output:

      .. code-block:: text

               name  count  sum_dur  avg_dur
          0    open    100     5000     50.0
          1    read    100    10000    100.0
          2   write    100    20000    200.0

      A duql query can also derive the column before ``collect()``, so the
      frame arrives with it:

      .. code-block:: python

         df = (
             TraceViewer("app.pfw.gz")
             .duql(
                 "group name { n = count(), total = sum(dur) } "
                 "| derive avg = total / n | sort name"
             )
             .collect()
         )

   .. tab-item:: C++

      C++ has no column-expression DSL; compute the derived column directly with
      ``Series`` arithmetic and attach it with ``with_column``. Cast to
      ``Float64`` first so the division is a true (non-integer) mean.

      .. code-block:: cpp

         #include <dftracer/utils/dataframe/dataframe.h>
         #include <dftracer/utils/trace/views/view.h>

         #include <cstdint>
         #include <cstdio>

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;
         using dftracer::utils::dataframe::Series;
         using dftracer::utils::dataframe::TypeId;

         int main() {
             auto df = View::from_file(dstd::Path("app.pfw.gz"))
                           .group_by({GroupKey::name()})
                           .agg({AggSpec(AggOp::Count),
                                 AggSpec(AggOp::Sum, "dur")})
                           .sort_by("name")
                           .collect()
                           .get().value();

             Series avg = df.column("sum_dur").cast(TypeId::Float64)
                              .div(df.column("count").cast(TypeId::Float64));
             df = df.with_column("avg_dur", avg).value();

             auto name = df.column("name");
             const auto count = df.column("count").materialize();
             const auto sum_dur = df.column("sum_dur").materialize();
             const auto avg_dur = df.column("avg_dur").materialize();
             for (std::int64_t i = 0; i < df.num_rows(); ++i)
                 std::printf("%-6.*s %4lld %8llu %8.1f\n",
                             static_cast<int>(name.string_at(i).size()),
                             name.string_at(i).data(),
                             static_cast<long long>(count.data<std::int64_t>()[i]),
                             static_cast<unsigned long long>(
                                 sum_dur.data<std::uint64_t>()[i]),
                             avg_dur.data<double>()[i]);
         }

      Expected output:

      .. code-block:: text

         open    100     5000     50.0
         read    100    10000    100.0
         write   100    20000    200.0

5. Add several derived columns
------------------------------

You will often want more than one derived column. Add both an average and the
total duration in milliseconds.

.. tab-set::

   .. tab-item:: Python

      When you have several expressions, ``eval_many`` compiles them into a
      single pass and shares any common subexpression, instead of walking the
      columns once per expression. It returns one ``Series`` per input
      expression, in order:

      .. code-block:: python

         from dftracer.utils import eval_many, F

         avg_dur, total_ms = eval_many(
             [F.sum_dur / F.count, F.sum_dur / 1000],
             df,
         )
         df = df.with_column("avg_dur", avg_dur).with_column("total_ms", total_ms)
         print(df.to_pandas())

      Expected output (``total_ms`` is ``sum_dur`` in milliseconds):

      .. code-block:: text

               name  count  sum_dur  avg_dur  total_ms
          0    open    100     5000     50.0       5.0
          1    read    100    10000    100.0      10.0
          2   write    100    20000    200.0      20.0

   .. tab-item:: C++

      Build each column with ``Series`` arithmetic and attach them in turn.
      Scalar division (``/ 1000.0``) broadcasts the constant across the column.

      .. code-block:: cpp

         #include <dftracer/utils/dataframe/dataframe.h>
         #include <dftracer/utils/trace/views/view.h>

         #include <cstdint>
         #include <cstdio>

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;
         using dftracer::utils::dataframe::DataFrame;
         using dftracer::utils::dataframe::Series;
         using dftracer::utils::dataframe::TypeId;

         int main() {
             auto df = View::from_file(dstd::Path("app.pfw.gz"))
                           .group_by({GroupKey::name()})
                           .agg({AggSpec(AggOp::Count),
                                 AggSpec(AggOp::Sum, "dur")})
                           .sort_by("name")
                           .collect()
                           .get().value();

             Series sum_f = df.column("sum_dur").cast(TypeId::Float64);
             Series avg_dur = sum_f.div(df.column("count").cast(TypeId::Float64));
             Series total_ms = df.column("sum_dur").cast(TypeId::Float64) / 1000.0;
             df = df.with_column("avg_dur", avg_dur).value()
                      .with_column("total_ms", total_ms).value();

             auto name = df.column("name");
             const auto count = df.column("count").materialize();
             const auto sum_dur = df.column("sum_dur").materialize();
             const auto avg = df.column("avg_dur").materialize();
             const auto tms = df.column("total_ms").materialize();
             for (std::int64_t i = 0; i < df.num_rows(); ++i)
                 std::printf("%-6.*s %4lld %8llu %8.1f %8.1f\n",
                             static_cast<int>(name.string_at(i).size()),
                             name.string_at(i).data(),
                             static_cast<long long>(count.data<std::int64_t>()[i]),
                             static_cast<unsigned long long>(
                                 sum_dur.data<std::uint64_t>()[i]),
                             avg.data<double>()[i], tms.data<double>()[i]);
         }

      Expected output (``total_ms`` is ``sum_dur`` in milliseconds):

      .. code-block:: text

         open    100     5000     50.0      5.0
         read    100    10000    100.0     10.0
         write   100    20000    200.0     20.0

6. Reshape and summarize
------------------------

The result is an ordinary frame with the usual operations. Rank the event kinds
by total duration, largest first, then reduce a single column to one number.

.. tab-set::

   .. tab-item:: Python

      ``sort_by`` orders the rows; a ``Series`` reduces to a scalar. Pull one
      column out with ``df[...]`` and reduce it:

      .. code-block:: python

         ranked = df.sort_by("sum_dur", descending=True)
         print(ranked.to_pandas())
         print("events:", df["count"].sum())
         print("slowest mean:", df["avg_dur"].max())

      Expected output:

      .. code-block:: text

               name  count  sum_dur  avg_dur  total_ms
          0   write    100    20000    200.0      20.0
          1    read    100    10000    100.0      10.0
          2    open    100     5000     50.0       5.0
          events: 300
          slowest mean: 200.0

   .. tab-item:: C++

      ``sort_by`` takes a ``descending`` flag; the ``Series`` reducers return a
      ``Result`` of a typed ``Scalar``. Read the scalar with ``.i64()`` / ``.f64()`` / ``.as<T>()``,
      never a raw union member.

      .. code-block:: cpp

         #include <dftracer/utils/dataframe/dataframe.h>
         #include <dftracer/utils/trace/views/view.h>

         #include <cstdint>
         #include <cstdio>

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;
         using dftracer::utils::dataframe::DataFrame;

         int main() {
             DataFrame df = View::from_file(dstd::Path("app.pfw.gz"))
                                .group_by({GroupKey::name()})
                                .agg({AggSpec(AggOp::Count),
                                      AggSpec(AggOp::Sum, "dur"),
                                      AggSpec(AggOp::Mean, "dur")})
                                .collect()
                                .get()
                                .value();
             DataFrame ranked = df.sort_by("sum_dur", /*descending=*/true).value();

             auto name = ranked.column("name");
             const auto sum_dur = ranked.column("sum_dur").materialize();
             for (std::int64_t i = 0; i < ranked.num_rows(); ++i)
                 std::printf("%-6.*s %8llu\n",
                             static_cast<int>(name.string_at(i).size()),
                             name.string_at(i).data(),
                             static_cast<unsigned long long>(
                                 sum_dur.data<std::uint64_t>()[i]));

             std::printf("events: %lld\n",
                         static_cast<long long>(df.column("count").sum().value().i64()));
             std::printf("slowest mean: %.1f\n",
                         df.column("mean_dur").max().value().f64());
         }

      Expected output:

      .. code-block:: text

         write     20000
         read      10000
         open       5000
         events: 300
         slowest mean: 200.0

7. Export at the edge
---------------------

Keep the data in the native engine while you work, then convert only when you
hand it to another library. This is a Python-edge concern: a ``DataFrame``
converts to pandas, Arrow, or polars there.

.. code-block:: python

   pdf = df.to_pandas()          # a pandas.DataFrame
   table = df.to_arrow()         # a pyarrow.Table
   print(type(pdf).__name__, type(table).__name__)

Expected output:

.. code-block:: text

   DataFrame Table

To write rows back out as a trace, use the viewer instead of the frame.
``TraceViewer.sink_trace`` writes the selected events as an indexed gzip trace and
returns a ``SinkSummary``:

.. code-block:: python

   summary = TraceViewer("app.pfw.gz").filter('name == "read"').sink_trace("reads.pfw.gz")
   print(summary.rows)

Expected output:

.. code-block:: text

   100

In C++ there is no edge to cross: ``collect()`` already returns the native
columnar ``dataframe::DataFrame``. Result columns may be chunked, so call
``df.column(name).materialize()`` and read the buffer with ``data<T>()`` (as
the tabs above do). No conversion is needed.

Serve queries over HTTP
^^^^^^^^^^^^^^^^^^^^^^^

Instead of exporting tables locally, you can serve queries over HTTP using ``dftracer_server``:

.. code-block:: console

   $ dftracer_server app.pfw.gz

This exposes a REST API and an interactive UI at ``http://127.0.0.1:8080/`` over the same index.
See :doc:`../guides/serving/http-server` and :doc:`../trace-viewer`.

If something goes wrong along the way
-------------------------------------

- Empty results, a stale index, or a predicate the index cannot prune: see :doc:`../guides/troubleshooting`.
- For query performance diagnostics, see :doc:`../guides/runtime/performance`.

What's next
-----------

- For the full frame and column reference, see :doc:`../guides/data/dataframe`.
- For SIMD and columnar operations, see :doc:`../guides/data/series`.
- To pick a different entry point such as a plugin or the C ABI, see :doc:`../guides/index`.
- To add your own scan when built-in aggregates are not enough, see :doc:`extending-the-engine`.
- For the architectural design of execution stages, see :doc:`../concepts/architecture`.
