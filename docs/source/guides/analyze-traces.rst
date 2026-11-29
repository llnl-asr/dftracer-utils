:description: Roll events up, measure distributions, compare runs and hand results to other tools.

Analyze traces
==============

Roll events up, measure distributions, compare runs and hand results to other tools.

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

   .. grid-item-card:: Compare two runs
      :link: analysis/comparison
      :link-type: doc

      Join a baseline and a variant and read the deltas.

   .. grid-item-card:: Get data out
      :link: analysis/export
      :link-type: doc

      Move results to pandas, polars, Arrow, NumPy or Parquet.

.. toctree::
   :hidden:

   analysis/aggregation
   analysis/aggregation-busy-time
   analysis/aggregation-custom-fold
   analysis/aggregation-rules
   analysis/statistics
   analysis/comparison
   analysis/export
