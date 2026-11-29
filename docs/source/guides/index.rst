:description: The tasks most dftracer-utils users come for, one card each, with a link to the section that holds the rest.

Common tasks
============

Pick the task you came for. Each card opens one how-to page with Python and
C++ steps. New to duql, the query language? Start with
:doc:`../tutorials/duql-first-steps`. When your task is not here, open the
section for your goal at the end of this page.

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: :octicon:`filter` Filter events
      :link: core/duql
      :link-type: doc

      Keep only the events you want, such as one category or calls over 1 ms.

   .. grid-item-card:: :octicon:`graph` Compute stats per group
      :link: analysis/aggregation
      :link-type: doc

      Count events and sum or average durations per name, file or rank.

   .. grid-item-card:: :octicon:`clock` Measure busy time
      :link: analysis/aggregation-busy-time
      :link-type: doc

      Wall-clock busy time and concurrency, with overlaps counted once.

   .. grid-item-card:: :octicon:`git-compare` Compare two runs
      :link: analysis/comparison
      :link-type: doc

      Join a baseline and a variant and read which calls got slower.

   .. grid-item-card:: :octicon:`table` Get data out
      :link: analysis/export
      :link-type: doc

      Move a result to pandas, polars, Arrow or NumPy.

   .. grid-item-card:: :octicon:`zap` Make repeat queries fast
      :link: core/indexing
      :link-type: doc

      Build an index once so later queries skip decompression.

   .. grid-item-card:: :octicon:`server` Serve traces over HTTP
      :link: serving/http-server
      :link-type: doc

      Run dftracer_server and query it, or open the web viewer.

   .. grid-item-card:: :octicon:`plug` Write your own analysis
      :link: plugins/jit-plugins
      :link-type: doc

      A Python class that compiles to native code and runs in the same scan.

.. _choose-an-api:

Choose an API
-------------

Pick an entry point before you write code.

.. list-table::
   :header-rows: 1
   :widths: 30 45 25

   * - If you want to...
     - Use
     - See
   * - Query trace files directly: filter, group-by/aggregate, export, from
       Python
     - ``TraceViewer``
     - :doc:`../api/trace_viewer`, :doc:`analysis/views`
   * - Query trace files directly, from C++, or need the lower-level escape
       hatches (``ViewSession``, custom folds)
     - ``View``
     - :doc:`analysis/views`
   * - Compute over data you already hold in memory (already collected, or
       imported from pandas/polars/Arrow/NumPy), such as arithmetic, joins, reshape,
       time windows
     - ``DataFrame`` / ``Series``
     - :doc:`data/dataframe`, :doc:`data/series`, :doc:`analysis/export`
   * - Add a new aggregation or analysis that rides the engine's fused scan,
       authored in Python, without writing C++
     - a JIT plugin (``@jit.plugin``)
     - :doc:`plugins/jit-plugins`
   * - Add a new aggregation or analysis that needs native performance, custom
       state, or capabilities beyond the JIT subset (joins, nested maps,
       inter-plugin channels, custom I/O)
     - a compiled C plugin
     - :doc:`plugins/plugin-basics`, :doc:`plugins/inter-plugin-comms`
   * - Call the engine from a C program, or from another language via its C
       FFI, with no C++ in your own translation unit
     - the C ABI (``dftu_duql``, ``dftu_series``/``dftu_dataframe``,
       ``dftu_plugin``)
     - :doc:`core/c-abi`
   * - Serve query results over HTTP, or open the interactive timeline UI
     - ``dftracer_server``
     - :doc:`serving/http-server`, :doc:`../trace-viewer`
   * - Run a flamegraph, counters or an aggregation across many nodes / MPI
       ranks
     - ``dftracer_view`` under ``mpirun``
     - :doc:`scale/distributed-aggregation`

How to read the table
~~~~~~~~~~~~~~~~~~~~~

**Trace query vs in-memory compute** is the first fork.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Side
     - Role
   * - ``TraceViewer``/``View``
     - They own reading ``.pfw.gz`` files.
       They apply predicate pushdown against the index (:doc:`core/indexing`) so a filtered query can skip whole chunks unread.
   * - ``DataFrame``/``Series``
     - They have no file-reading concept of their own.
       They are the result type a view query (or any other ``from_*`` importer) hands you.
       The SIMD arithmetic, joins, and reshaping live here once the data is in memory.

A view's terminal (``collect()``) is exactly the seam between the two.
Before it you are describing a scan over trace files.
After it you are computing over a native columnar table.

**Python vs C++** is not a choice between different capabilities.
``TraceViewer`` is a thin wrapper over the same ``View`` engine, and the
``DataFrame``/``Series`` Python classes wrap the same C++ columnar engine.
Pick based on where the rest of your code lives. C++ exposes a few extra
low-level escape hatches, like the ``map_batches`` custom fold, that have no
Python binding.
See :doc:`analysis/aggregation-custom-fold` for that fold.

**Plugin vs duql** is about where the logic runs. The duql filter language and
``group_by``/``agg`` vocabulary (:doc:`core/duql`, :doc:`analysis/aggregation`)
cover filtering and the built-in aggregate ops without writing any new code.
Reach for a plugin only when the built-in vocabulary cannot express what you
need: custom per-event state, a join across two of your own maps, or an
output shape group-by does not produce. Within plugins, prefer the JIT layer
first: it compiles a statically-typed Python method to the same native plugin
ABI, so you get native speed without writing C. Drop to a hand-written C
plugin when you need a capability outside the JIT's typed subset (see the
vocabulary and typing notes in :doc:`../reference/jit`).

**The C ABI** is not a reduced or interop-only surface. It is the same engine
the C++ and Python layers call into. Reach for it directly when your caller is
C, or another language's FFI, and you do not want a C++ compiler in the
dependency chain.

Browse by goal
--------------

- :doc:`query-traces`: open, filter and index traces.
- :doc:`analyze-traces`: group, measure, compare and export.
- :doc:`scale-and-serve`: run across ranks, tune speed and memory, serve over
  HTTP.
- :doc:`standalone-tools`: command-line tools to compress, replay and convert
  traces.
- :doc:`extend-the-engine`: plugins, JIT, the runtime and the C ABI.

