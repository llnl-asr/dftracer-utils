:description: Compute percentiles and histograms over trace durations from a DDSketch built during the scan.

Distributions, percentiles, and sketches
=========================================

The scan builds a DDSketch for trace durations or any other numeric field.
The sketch estimates percentiles and counts values in histogram buckets
without keeping every value. It orders negative values before zero and
positive values after zero.

At the default accuracy, the estimate has at most 1% relative error for
values in the covered range. Each sign has up to 2,304 buckets, enough for
a ratio of about 10^20 between the largest and smallest magnitudes of
that sign. Smaller magnitudes share the bucket nearest zero and can exceed
the error bound. Zero has its own bucket.

The sketch ranks negative infinity first and positive infinity after all
finite numbers. Each infinity has a bucket with both bounds equal to that
infinity. NaNs rank last and share a bucket with two NaN bounds. A NaN
quantile level gives NaN. Estimates stay within the observed numeric range.
A bucket count stops at 4,294,967,295. The sketch keeps the full input
count and uses the stored bucket counts to rank values. The ``q``-quantile of
``n`` values is the one at rank ``ceil(q * n)``, counted from 1.

Percentiles and histograms from a query
---------------------------------------

The trace aggregation surface exposes quantile and histogram aggregates
directly. A quantile aggregate reduces each group to the ``q``-quantile of a
field from a DDSketch; a histogram aggregate emits the raw sketch bins.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         #include <dftracer/utils/trace/views/view.h>

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;

         auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                       .group_by({GroupKey::cat()})
                       .agg({{AggOp::Pct, "dur", "p50", "", 0.50},
                             {AggOp::Pct, "dur", "p99", "", 0.99},
                             {AggOp::Hist, "dur", "hist"}})
                       .collect()
                       .get()
                       .value();

      The ``Pct`` spec's fifth field is the quantile ``q`` in (0,1). ``Hist``
      emits a ``list<struct<lo,hi,count>>`` column.

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         df = (TraceViewer("traces/")
               .group_by("cat")
               .agg("p50:dur", "p99:dur", "hist:dur")
               .collect())     # -> DataFrame

      ``"pNN:<field>"`` is percentile shorthand (``"p999:dur"`` is the 99.9th);
      ``"pct:<field>:<q>"`` takes an explicit quantile.

See :doc:`aggregation` for the full aggregate vocabulary.

From the CLI
-------------

``dftracer_stats`` reports the same bloom-accelerated statistics from a
pre-built ``.dftindex`` (auto-building one if missing) without decompressing
the trace:

.. code-block:: console

   dftracer_stats traces/ --report summary
   dftracer_stats traces/ --report detailed --group-by name --top-n 20
   dftracer_stats a.pfw.gz b.pfw.gz --report duration --json

``--report`` selects the report: ``summary``, ``categories``, ``names``,
``pid_tids``, ``time_range``, ``duration``, ``top-names``, ``top-categories``,
or ``detailed``.
The ``detailed`` report gives per-operation duration and I/O distributions,
grouped by ``--group-by``.

Other flags:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Flag
     - What it does
   * - ``--top-n``
     - Caps top-N results (``0`` = all).
   * - ``--top-n-pid-tid``
     - Caps PID:TID pairs shown in the summary header.
   * - ``--group-by``
     - Takes one or more of ``name``, ``cat``, ``pid``, ``tid``, ``fhash``, ``hhash``, ``pid_tid`` for composite grouping (``detailed`` only).
   * - ``--filter-names`` / ``--filter-cats``
     - Restrict which events are scanned.
   * - ``--json``
     - Switches to machine-readable output.
   * - ``--no-auto-index``
     - Refuses to build a missing index instead of doing it implicitly.

It shares the directory/files, ``--index-dir``, ``--query``, and
executor-thread flags common to the other CLI tools.
Run ``dftracer_stats --help`` for the full list.

Whole-trace summary
-------------------

For a quick single-row summary without choosing group keys, Python's
``statistics()`` returns a dict of duration count, mean and standard deviation
plus the timestamp range.

.. tab-set::

   .. tab-item:: C++

      There is no ``statistics()`` shortcut in C++; aggregate the whole trace
      with an empty ``group_by`` (one output row).

      .. code-block:: cpp

         auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                       .group_by({})
                       .agg({{AggOp::Count, "", "duration_count"},
                             {AggOp::Mean, "dur", "duration_mean_us"},
                             {AggOp::Std, "dur", "duration_stddev_us"},
                             {AggOp::Min, "ts", "min_timestamp_us"},
                             {AggOp::Max, "ts", "max_timestamp_us"}})
                       .collect()
                       .get()
                       .value();

   .. tab-item:: Python

      .. code-block:: python

         stats = TraceViewer("traces/").statistics()
         # {"duration_count", "duration_mean_us", "duration_stddev_us",
         #  "min_timestamp_us", "max_timestamp_us"}

Column-level statistics
-----------------------

Any ``Series`` (a column of a collected frame) carries the reducers directly, so
you can compute a percentile or moment on a result column without another scan.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         double p99 = df.column("dur").quantile(0.99);
         double sd  = df.column("dur").stddev();     // sample; stddev(false) for population
         double sk  = df.column("dur").skewness();
         double ku  = df.column("dur").kurtosis();

   .. tab-item:: Python

      .. code-block:: python

         p99 = df["dur"].quantile(0.99)
         sd  = df["dur"].stddev()          # stddev(sample=False) for population
         sk  = df["dur"].skewness()
         ku  = df["dur"].kurtosis()

See :doc:`../data/series` for the full reducer list.

Sketches (C++)
--------------

The sketches live in ``dftracer/utils/dataframe/`` (namespace
``dftracer::utils::dataframe``). Use them to accumulate a distribution
incrementally or off a set of values.

``DDSketch`` is a relative-accuracy quantile sketch, mergeable across threads.
Merge sketches that use the same accuracy. The order of the merges does
not affect the estimates.

.. code-block:: cpp

   #include <dftracer/utils/dataframe/sketch.h>

   using namespace dftracer::utils::dataframe;

   DDSketch sketch(0.01);          // 1% relative accuracy
   for (double v : durations) sketch.add(v);
   double p99 = sketch.quantile(0.99);   // NaN on an empty sketch
   // sketch.merge(other), sketch.bins(), sketch.serialize()

This is a C++ / native primitive. Python exposes the aggregate-level percentiles
and ``Series`` reducers above rather than the sketch objects; for a fitted
distribution from Python, collect the values and fit them with SciPy.

See also
--------

- :doc:`aggregation` for the query-level aggregate vocabulary.
- :doc:`../data/series` for column reducers and kernels.
- :doc:`comparison` for baseline-vs-variant regression on these stats.
