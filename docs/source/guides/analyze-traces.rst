:description: Group events and compute stats, measure distributions, compare runs, work with frames and move results to other tools.

Analyze and export
==================

Group events and compute stats, measure distributions, compare runs, work with
frames and move results to other tools.

Lessons
-------

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: Analysis in depth
      :link: ../tutorials/analysis-in-depth
      :link-type: doc

      Derived columns, duql filters and frame operations in one real analysis.

   .. grid-item-card:: Analyze a trace in C++
      :link: ../tutorials/analyze-in-cpp
      :link-type: doc

      The core path in C++: View, predicates, group_by and a custom fold.

Group and measure
-----------------

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: Compute stats per group
      :link: analysis/aggregation
      :link-type: doc

      Group events by keys, also per time bucket, and reduce each group.

   .. grid-item-card:: Measure busy time
      :link: analysis/aggregation-busy-time
      :link-type: doc

      Wall-clock busy time and concurrency, with overlaps counted once.

   .. grid-item-card:: Custom metrics in C++
      :link: analysis/aggregation-custom-fold
      :link-type: doc

      Fold over the scanned batches with your own code.

   .. grid-item-card:: Aggregation rules and edge cases
      :link: analysis/aggregation-rules
      :link-type: doc

      Field and rank lookup, occupancy clipping and pre-aggregated records.

   .. grid-item-card:: Distributions and percentiles
      :link: analysis/statistics
      :link-type: doc

      Percentiles, histograms and fitted distributions from sketches.

   .. grid-item-card:: Roll up over time windows
      :link: data/time-windows
      :link-type: doc

      Bucket rows by time and aggregate each window.

   .. grid-item-card:: Compare two runs
      :link: analysis/comparison
      :link-type: doc

      Join a baseline and a variant and read the deltas.

Work with frames
----------------

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: Work with DataFrames
      :link: data/dataframe
      :link-type: doc

      Build or import a frame, then project, filter, sort and reshape it.

   .. grid-item-card:: Work with Series
      :link: data/series
      :link-type: doc

      Reducers, element-wise math, scans and expressions on typed columns.

   .. grid-item-card:: Join frames
      :link: data/joins
      :link-type: doc

      Inner, outer, semi, anti, cross and as-of joins on keys.

   .. grid-item-card:: Plans with LazyFrame
      :link: data/lazyframe
      :link-type: doc

      Build a deferred plan and run it once.

   .. grid-item-card:: Use pandas and polars code
      :link: data/pandas-polars
      :link-type: doc

      Use pandas or polars habits on native frames.

   .. grid-item-card:: Use the index, loc and iloc
      :link: data/pandas-index
      :link-type: doc

      Label lookup, levels and Series labels, as in pandas.

Export
------

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: Get data out
      :link: analysis/export
      :link-type: doc

      Move results to pandas, polars, Arrow or NumPy.

   .. grid-item-card:: Save a frame as a table file
      :link: data/save-tables
      :link-type: doc

      Store a frame as a typed JSON-lines file and read it back.

   .. grid-item-card:: Keep results in one file
      :link: data/artifacts
      :link-type: doc

      Save tables, notes and plots by name in one ``.dfa`` artifact file.

.. toctree::
   :hidden:

   ../tutorials/analysis-in-depth
   ../tutorials/analyze-in-cpp
   analysis/aggregation
   analysis/aggregation-busy-time
   analysis/aggregation-custom-fold
   analysis/aggregation-rules
   analysis/statistics
   data/time-windows
   analysis/comparison
   data/dataframe
   data/series
   data/joins
   data/lazyframe
   data/pandas-polars
   data/pandas-index
   analysis/export
   data/save-tables
   data/artifacts
