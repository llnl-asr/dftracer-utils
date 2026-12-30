:description: Group trace events by one or more keys and compute counts and duration stats per group, also per time bucket.

Group trace events and compute stats per group
==============================================

Roll a trace up into a table with one row per group, such as per category, file, host or rank.
Each row holds the counts and duration stats that you ask for.

.. tab-set::

   .. tab-item:: Python
      :sync: python

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         df = (TraceViewer("traces/")
               .group_by("cat")
               .agg("count", "sum:dur", "mean:dur")
               .collect())

   .. tab-item:: C++
      :sync: cpp

      .. literalinclude:: ../../../../examples/aggregation/aggregation_group_by.cpp
         :language: cpp
         :start-after: [START group_by]
         :end-before: [END group_by]

The result is a ``DataFrame`` with one row per category.
Its columns are the key ``cat``, then ``count``, ``sum_dur`` and ``mean_dur``.

Before you begin
----------------

* A gzip trace file (``.pfw.gz``) or a folder of them, written by `DFTracer <https://dftracer.readthedocs.io/en/latest/>`_.
* The ``dftracer.utils`` Python package, or the C++ library and its headers. See :doc:`../../getting-started/installation`.

Steps
-----

1. **Open the trace.**
   In Python, ``TraceViewer`` takes a file or a folder.
   In C++, use ``View::from_file(path)`` for one file.
   For a folder, use ``View::from_directory(path).get()``.
   It gives an ``Expected<View>``, so call ``.value()`` or check it first.
   A path is a ``dstd::Path``, so wrap a string literal in ``dstd::Path(...)``.

2. **Pick the group keys.**
   Pass one key, or pass more than one to group on all of them together.

   .. list-table::
      :header-rows: 1
      :widths: 40 30 30

      * - Key
        - Python
        - C++
      * - event name
        - ``"name"``
        - ``GroupKey::name()``
      * - category
        - ``"cat"``
        - ``GroupKey::cat()``
      * - process or thread ID
        - ``"pid"``, ``"tid"``
        - ``GroupKey::pid()``, ``GroupKey::tid()``
      * - file hash or file path
        - ``"fhash"``, ``"file_path"``
        - ``GroupKey::fhash()``, ``GroupKey::file_path()``
      * - host hash or host name
        - ``"hhash"``, ``"host_name"``
        - ``GroupKey::hhash()``, ``GroupKey::host_name()``
      * - MPI rank
        - ``"rank"``
        - ``GroupKey::rank()``
      * - one ``args`` entry
        - ``"arg:level"``
        - ``GroupKey::of_arg("level")``

   C++ also has ``GroupKey::io_cat()``, ``GroupKey::acc_pat()`` and ``GroupKey::file_name()``.

   You can also group on any other field by its name, such as ``"type"`` or ``"ph"``.
   In C++ that is ``GroupKey::field("type")``.
   To reach a nested value, write a path such as ``"args.meta.host"`` or ``"args.tags[0]"``.
   The same path works in an aggregate, such as ``"mean:args.n.v"``, and in a duql filter.

3. **Pick the aggregates.**
   In Python each aggregate is a string.
   In C++ it is an ``AggSpec`` of ``{op, field, out_name}``.

   .. list-table::
      :header-rows: 1
      :widths: 34 33 33

      * - Aggregate
        - Python
        - C++ ``AggOp``
      * - rows in the group
        - ``"count"``
        - ``Count``
      * - sum, min, max
        - ``"sum:dur"``, ``"min:dur"``, ``"max:dur"``
        - ``Sum``, ``Min``, ``Max``
      * - mean, standard deviation
        - ``"mean:dur"``, ``"std:dur"``
        - ``Mean``, ``Std``
      * - percentile
        - ``"p99:dur"``
        - ``Pct`` with ``q = 0.99``
      * - distinct values
        - ``"uniq:name"``
        - ``SetUnion``

4. **Collect the result.**
   Call ``collect()`` to run the scan and get the ``DataFrame``.
   Nothing runs before you call it.
   In C++, ``collect()`` is a coroutine.
   Call ``.get()`` on it if your code is not a coroutine.

For the full list of aggregates, see :class:`dftracer.utils.AggOp` in Python and :cpp:enum:`dftracer::utils::trace::views::AggOp` in C++.
For percentiles and histograms, see :doc:`statistics`.
For the filter syntax, see :doc:`../core/duql`.

.. _aggregate-per-time-bucket:

Aggregate per time bucket
-------------------------

Add ``time_bucket(interval_us)`` to get one row per group and time bucket.
The width is in microseconds.
An event goes into the bucket where it starts.
For a schema with its own time field, buckets and ``time_range`` both require a nonnegative time that fits in microseconds, given as a number for numeric fields or an ISO-8601 timestamp for text fields.
For the window model, see :doc:`../data/time-windows`.

.. tab-set::

   .. tab-item:: Python
      :sync: python

      .. code-block:: python

         df = (TraceViewer("traces/")
               .group_by("cat")
               .time_bucket(1000)
               .agg("count", "sum:dur")
               .collect())

   .. tab-item:: C++
      :sync: cpp

      .. literalinclude:: ../../../../examples/aggregation/aggregation_time_bucket.cpp
         :language: cpp
         :start-after: [START time_bucket]
         :end-before: [END time_bucket]

To write the bucketed rows as a ``ph=2`` counter trace that you can index again, use C++ or the ``dftracer_view`` CLI.
The Python package has no counter trace writer.
For the CLI flags, see :doc:`../../cli`.

.. tab-set::

   .. tab-item:: Python
      :sync: python

      .. code-block:: bash

         dftracer_view traces/ --group-by cat --time-bucket 1000 \
             --agg count --counters -o counters.pfw

   .. tab-item:: C++
      :sync: cpp

      ``sink_counters`` writes each row to an ``ExportSink``, a class that you write.

      .. literalinclude:: ../../../../examples/aggregation/aggregation_counter_trace.cpp
         :language: cpp
         :start-after: [START counter_trace]
         :end-before: [END counter_trace]

Other ways to do it
-------------------

**Typed specs.**
A type checker cannot check a Python string such as ``"sum:dur"``.
Use ``AggOp`` to get a checked spec.
``agg`` takes it in place of a string.
In C++, ``AggOp`` is already an enum, so the compiler checks each spec.

.. code-block:: python

   from dftracer.utils import AggOp

   AggOp.SUM.of("dur")   # "sum:dur"
   AggOp.BUSY.of()       # "busy"

**F expressions.**
``F("dur").sum()`` gives the same column as ``"sum:dur"``.
You can mix ``F`` expressions and specs in one ``agg`` call.
``F.x.count()`` counts the rows where ``x`` is present.
``F.any.count()`` counts all rows.

.. tab-set::

   .. tab-item:: Python
      :sync: python

      .. code-block:: python

         from dftracer.utils import F
         from dftracer.utils.trace import TraceViewer

         df = (TraceViewer("trace.pfw.gz")
               .group_by("cat")
               .agg(F.dur.sum(), F("dur").mean(), F.any.count())
               .collect())

   .. tab-item:: C++
      :sync: cpp

      C++ has only the call form ``F("dur")``, not ``F.dur``.
      It also has ``F("name").argmax_by("dur")``.

      .. literalinclude:: ../../../../examples/aggregation/aggregation_field_exprs.cpp
         :language: cpp
         :start-after: [START field_exprs]
         :end-before: [END field_exprs]

**All numeric args at once.**
Use this when you do not know the counter fields ahead of time.
With no reductions, ``agg_numeric_args`` gives one mean column per numeric ``args`` field.
With reductions, it gives one ``<op>_<arg>`` column per arg and reduction.

.. tab-set::

   .. tab-item:: Python
      :sync: python

      .. code-block:: python

         df = (TraceViewer("counters.pfw.gz")
               .group_by("cat")
               .agg_numeric_args("sum", "p90")
               .collect())

   .. tab-item:: C++
      :sync: cpp

      .. literalinclude:: ../../../../examples/aggregation/aggregation_numeric_args.cpp
         :language: cpp
         :start-after: [START numeric_args]
         :end-before: [END numeric_args]

Edge cases
----------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Case
     - What happens
   * - An ``args`` key has the same name as a top-level field
     - The top-level field wins. Write ``args.<name>`` to get the arg.
   * - An ``args`` key has dots in its name, such as ``cqe.raw_ns``
     - The key is one flat name. It is not a nested path.
   * - A pid has no rank record
     - Its ``rank`` is the empty string.
   * - ``uniq`` over a trace
     - One text cell per group. The values are sorted and joined with the byte ``\x1e``.
   * - A counter record with ``args.count``
     - It counts as ``args.count`` events, not as one.

For the full rules behind these cases, see :doc:`aggregation-rules`.

What's next
-----------

- :doc:`aggregation-busy-time` to measure wall-clock busy time and concurrency.
- :doc:`aggregation-custom-fold` to write your own metric in C++.
- :doc:`sessions` to run several aggregations over one scan.
- :doc:`aggregation-rules` for the rules behind each edge case.
- :doc:`../../api/enums` for the Python ``GroupKey`` and ``AggOp`` reference.
