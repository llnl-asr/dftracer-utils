:description: A C++-first lesson: query, aggregate, and read a trace end to end against the View engine, from producing a trace to printing the result.

Analyze a trace in C++
======================

The other tutorials lead with Python and show C++ as a second tab. This lesson
is the opposite: everything from the query onward is C++, start to finish,
against the ``View`` engine (namespace ``dftracer::utils::trace::views``,
header ``dftracer/utils/trace/views/view.h``). It assumes
:doc:`first-analysis`, so the concepts (index, group-by, aggregate) are not
re-explained here, only the C++ surface.

Compile every snippet below against the installed headers, linking
``dftracer::utils`` (``find_package(dftracer_utils REQUIRED)`` +
``target_link_libraries(my_tool PRIVATE dftracer::utils)``); see
:doc:`../getting-started/installation` for the CMake setup.

1. Produce a trace
-------------------

One piece of setup is not C++: writing the gzip-JSON trace file itself. DFTracer
traces are gzip-compressed line-delimited JSON (``.pfw.gz``); the fastest way to
get one on disk for this lesson is a few lines of Python, exactly as in
:doc:`first-analysis`:

.. code-block:: python

   import gzip

   with gzip.open("trace.pfw.gz", "wt") as f:
       for i in range(500):
           cat = "POSIX" if i % 2 else "STDIO"
           f.write(
               f'{{"name":"read","cat":"{cat}","pid":1,"tid":1,'
               f'"ts":{1000 + i},"dur":{10 + i},"ph":1,"args":{{}}}}\n'
           )

Everything from here on is C++.

2. Load the trace and filter with the fluent builder
------------------------------------------------------

``View::from_file`` opens one trace (building its index on first touch).

Build a predicate with the unified ``F``:

- Namespace: ``dftracer::utils::dataframe::field``.
- Header: ``dftracer/utils/dataframe/field.h``.
- ``F("dur") < 300`` is a field predicate that ``View::filter`` takes directly and pushes down to the index.
- The same ``F`` also builds value/derived columns (see step 5).

``View`` derives from ``dataframe::LazyOps<View>``, so it is itself a ``LazyFrame`` over the trace scan.
Its own ``collect()`` returns a coroutine task, and ``.get()`` runs it to completion.
That gives a ``dstd::Result<DataFrame>``, which holds the table or an error such as a missing file.

``.value()`` takes the table out.
On an error it ends the program with the message, which is enough for these short programs.
In a real tool, test the result first with ``if (!result)`` and read ``result.error()``.

.. code-block:: cpp

   #include <dftracer/utils/dataframe/field.h>
   #include <dftracer/utils/trace/views/view.h>

   #include <cstdint>
   #include <cstdio>

   using namespace dftracer::utils;
   using namespace dftracer::utils::trace::views;
   using dftracer::utils::dataframe::field::F;

   int main() {
       auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                     .filter(F("dur") < 300)
                     .group_by({GroupKey::cat()})
                     .agg({AggSpec(AggOp::Count), AggSpec(AggOp::Sum, "dur")})
                     .sort_by("cat")
                     .collect()
                     .get()  // blocks
                     .value();

       auto cat = df.column("cat");
       const auto count = df.column("count").materialize();
       const auto sum_dur = df.column("sum_dur").materialize();
       for (std::int64_t i = 0; i < df.num_rows(); ++i)
           std::printf("%-6.*s %4lld %8llu\n",
                       static_cast<int>(cat.string_at(i).size()),
                       cat.string_at(i).data(),
                       static_cast<long long>(count.data<std::int64_t>()[i]),
                       static_cast<unsigned long long>(
                           sum_dur.data<std::uint64_t>()[i]));
   }

Expected output (only the 290 events with ``dur < 300`` survive the filter,
split by category):

.. code-block:: text

   posix   145    22475
   stdio   145    22330

A ``cat`` group key is always folded to lowercase.
So ``POSIX`` and ``posix`` land in the same group even if a producer is inconsistent.
The input JSON's casing does not survive into the result.

- ``df.column(name)`` returns a ``Series``.
  There is no ``operator[]`` on ``DataFrame``.
- ``sum_dur`` here is an unsigned 64-bit column (``dur`` is a non-negative field).
  Read it with ``data<std::uint64_t>()``, not ``std::int64_t``.
- Result columns may be chunked, so call ``materialize()`` before ``data<T>()``.
- Inside async code, ``co_await`` the task in place of ``.get()``.
  See :doc:`../concepts/coroutine-caveats`.

3. Reduce a column to a scalar
-------------------------------

A ``Series`` has its own reducers (``sum()``, ``min()`` and ``max()``), each
returning a ``Result`` of a ``Scalar`` (header ``dftracer/utils/dataframe/scalar.h``). Read it
back typed with ``.f64()`` or ``.i64()``:

.. code-block:: cpp

   #include <dftracer/utils/trace/views/view.h>

   #include <cstdio>

   using namespace dftracer::utils;
   using namespace dftracer::utils::trace::views;

   int main() {
       auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                     .group_by({GroupKey::cat()})
                     .agg({AggSpec(AggOp::Sum, "dur")})
                     .collect()
                     .get().value();

       auto sum_dur = df.column("sum_dur");
       double grand_total = sum_dur.sum().value().f64();
       std::printf("total dur across both categories: %.1f\n", grand_total);
   }

Expected output (the full, unfiltered trace: POSIX 65000 + STDIO 64750):

.. code-block:: text

   total dur across both categories: 129750.0

4. Write the query as duql
--------------------------

``View::duql`` takes a duql text, and the filter, the grouping and the sort
read as one query. The ``duql::Pipe`` builder (header
``dftracer/utils/duql/builder.h``) builds the same text from C++ values, and
``View::duql(const duql::Pipe&)`` runs it:

.. code-block:: cpp

   #include <dftracer/utils/duql/builder.h>
   #include <dftracer/utils/trace/views/view.h>

   #include <cstdint>
   #include <cstdio>

   using namespace dftracer::utils;
   using namespace dftracer::utils::trace::views;
   using namespace dftracer::utils::duql;

   int main() {
       // The text form: "where dur < 300 | group cat { n = count(), total = sum(dur) } | sort cat"
       auto pipe = Pipe()
                       .where(c("dur") < 300)
                       .group({"cat"}, {{"n", fn("count")},
                                        {"total", fn("sum", {c("dur")})}})
                       .sort({c("cat")});

       auto df = View::from_file(dstd::Path("trace.pfw.gz")).duql(pipe).collect().get().value();

       auto cat = df.column("cat");
       const auto n = df.column("n").materialize();
       const auto total = df.column("total").materialize();
       for (std::int64_t i = 0; i < df.num_rows(); ++i)
           std::printf("%-6.*s %4lld %8lld\n",
                       static_cast<int>(cat.string_at(i).size()),
                       cat.string_at(i).data(),
                       static_cast<long long>(n.data<std::int64_t>()[i]),
                       static_cast<long long>(total.data<std::int64_t>()[i]));
   }

Expected output:

.. code-block:: text

   POSIX   145    22475
   STDIO   145    22330

A duql ``group`` keeps ``cat`` as stored, so the keys keep their case. The
``group_by`` of step 2 folds ``cat`` to lowercase. The aggregates of a duql
``group`` are ``Int64`` columns here, so read them with ``data<std::int64_t>()``.

5. A custom fold with View::branch
------------------------------------

The built-in ``AggSpec`` ops cover common reductions.
Sometimes you want a one-off accumulation without writing a full plugin (see :doc:`write-a-c-plugin` for that path).

- ``View::branch<T>`` registers a caller branch on the view's scan.
- The callback receives a ``ViewSession&`` to attach the branch to and returns the branch's ``Deferred<T>``.
- ``branch<T>`` wraps that into a ``dataframe::LazyResult<T>`` you drive like any other plan.
- ``ViewSession::fold<P>`` folds each matching event's raw JSON into a partial ``P``, combining per-worker partials with the function you supply.

Here is an example:

.. code-block:: cpp

   #include <dftracer/utils/dataframe/field.h>
   #include <dftracer/utils/json/value.h>
   #include <dftracer/utils/trace/views/view.h>

   #include <cstdio>

   using namespace dftracer::utils;
   using namespace dftracer::utils::trace::views;
   using dftracer::utils::dataframe::field::F;
   using dftracer::utils::dataframe::LazyResult;
   using dftracer::utils::json::Value;

   int main() {
       View view = View::from_file(dstd::Path("trace.pfw.gz"));

       LazyResult<double> posix_dur_sum_plan = view.branch<double>(
           [](ViewSession& session) {
               return session.fold<double>(
                   F("cat") == "POSIX",
                   [](double& acc, Value& event, std::string_view /*raw*/) {
                       auto dur = event.find("dur");
                       acc += dur ? dur->as_double().value_or(0.0) : 0.0;
                   },
                   [](double&& a, double&& b) { return a + b; });
           });

       double posix_dur_sum = posix_dur_sum_plan.collect().get().value();
       std::printf("POSIX dur sum: %.1f\n", posix_dur_sum);
   }

Expected output (matches the ``sum_dur`` a ``group_by("cat")`` would give the
``posix`` group over the full trace):

.. code-block:: text

   POSIX dur sum: 65000.0

The predicate here matches the raw JSON field, not a group key.
So its case sensitivity is unaffected by the lowercasing ``group_by({GroupKey::cat()})`` does in step 2.
``F("cat") == "POSIX"`` only matches events whose ``cat`` field is literally ``"POSIX"``.

- ``fold`` accepts the ``F`` predicate directly.
  It derives the pushdown ``Query`` via ``.to_duql()``.
- A predicate that mixes in value ops is not pushable, so ``session.fold`` keeps an error and ``.collect().get()`` returns it.
- Reading the ``Deferred<P>`` the callback returns (via ``get()``, ``*`` or ``->``) before the branch's scan has run ends the process.
- ``posix_dur_sum_plan.collect()`` is what runs that scan and resolves it.
  So the ``.collect()`` above is a hard prerequisite, not an optimization.

What you learned
-----------------

- ``View::from_file`` / ``View::from_directory`` open a trace; the unified
  ``F("field")`` (``dftracer/utils/dataframe/field.h``) builds a predicate that
  ``View::filter`` / ``fold`` take directly (pushdown), and the same ``F`` builds
  value/derived columns via ``.apply(df)``.
- ``group_by`` + ``agg`` + ``collect().get()`` gives a ``Result<DataFrame>``; read a
  column with ``df.column(name)`` and reduce it with ``Series::sum()`` /
  ``min()`` / ``max()``, each returning a ``Result<Scalar>`` read back with
  ``.value().f64()`` / ``.value().i64()``.
- ``View::duql(text)`` or ``View::duql(duql::Pipe)`` runs a whole filter,
  group and sort query, and the duql ``group`` keeps the key as stored.
- For a one-off computation the built-in ``AggOp`` set does not cover, use
  ``View::branch<T>`` with a callback that registers a ``ViewSession::fold<P>``
  op; ``.collect()`` on the returned ``LazyResult<T>`` runs the scan and
  resolves it.

For the built-in aggregates in depth, see :doc:`../guides/analysis/views`; for
a computation that needs its own mergeable state and runs as a first-class
plugin instead of an inline fold, see :doc:`write-a-c-plugin`.
