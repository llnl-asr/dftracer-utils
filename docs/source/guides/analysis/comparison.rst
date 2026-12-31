:description: Quantify a regression: aggregate two runs the same way, equi-join the groups, and read off per-metric delta and percent-change columns.

Compare a baseline against a variant
====================================

Quantify a regression: aggregate two runs the same way, line the groups up, and read off the per-metric delta.
Both sides run their own pruned scan.
The results are equi-joined on the shared group key.
Each numeric metric ``m`` receives a ``delta_<m>`` column for the difference of variant minus baseline, and a ``pct_<m>`` column for the percent change.

Compare two views
-----------------

.. tab-set::

   .. tab-item:: Python

      ``TraceViewer.compare(other)`` compares against another viewer and
      returns a lazy ``LazyFrame``; ``collect()`` runs it. The baseline must
      already carry a ``group_by`` + ``agg`` plan; that plan drives both sides.

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         baseline = TraceViewer("baseline.pfw.gz").group_by("cat").agg("count", "mean:dur")
         cmp = baseline.compare(TraceViewer("variant.pfw.gz")).collect()

The result carries the group key columns, an ``l_<m>`` / ``r_<m>`` pair for each
metric (left = baseline, right = variant), and the derived ``delta_<m>`` and
``pct_<m>``. Comparing a run against itself yields all-zero deltas.

From the command line
---------------------

``dftracer_comparator`` runs the comparison over files or directories and prints
a table (or JSON). It supports a hierarchical config for nested metric groups.

.. code-block:: console

   $ dftracer_comparator --baseline baseline/ --variant variant/ \
       --group-by cat,name --threshold 5 --format table

Verified options:

.. list-table::
   :header-rows: 1
   :widths: 32 68

   * - Option
     - Meaning
   * - ``--baseline`` / ``--variant``
     - Baseline / variant trace file or directory
   * - ``--baseline-index-dir`` / ``--variant-index-dir``
     - Index directory for each side (default: co-located with the data)
   * - ``--group-by``
     - Comma-separated group keys (default: ``cat,name``, the only supported keys)
   * - ``--format``
     - ``table`` (default) or ``json``
   * - ``-t`` / ``--time-interval``
     - Time bucket width (default: 5000, or the value of the config file). A
       bare number is milliseconds. A suffix such as ``5s`` converts
   * - ``--threshold``
     - Hide changes below this percentage
   * - ``-q`` / ``--query``
     - duql filter applied to both sides (default: all events)
   * - ``--duql-path``
     - A ``.duql`` macro file or a directory of them (repeatable)
   * - ``-f`` / ``--force``
     - Force an index rebuild
   * - ``--config``
     - JSON config file for a hierarchical comparison
   * - ``--preset``
     - Built-in preset (supported: ``dlio``)
   * - ``--no-color`` / ``--compact``
     - Disable ANSI color / compact output

Example: find a regression
--------------------------

1. Create a baseline and a slower variant
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Write two traces in Python.
Both traces share the same 500 alternating ``POSIX`` and ``STDIO`` events, but the variant adds 150 microseconds to every ``POSIX`` event:

.. code-block:: python

   import gzip

   def write_trace(path, posix_penalty):
       with gzip.open(path, "wt") as f:
           for i in range(500):
               cat = "POSIX" if i % 2 else "STDIO"
               dur = 10 + i + (posix_penalty if cat == "POSIX" else 0)
               f.write(
                   f'{{"name":"read","cat":"{cat}","pid":1,"tid":1,'
                   f'"ts":{1000 + i},"dur":{dur},"ph":1,"args":{{}}}}\n'
               )

   write_trace("baseline.pfw.gz", posix_penalty=0)
   write_trace("variant.pfw.gz", posix_penalty=150)

Both files have identical event counts and identical ``STDIO`` durations.
Only the ``POSIX`` events in the variant are slower.

2. Index both traces
^^^^^^^^^^^^^^^^^^^^

Indexing is idempotent and keyed by each trace path:

.. code-block:: python

   import dftracer.utils as dft

   with dft.index.Indexer(files=["baseline.pfw.gz", "variant.pfw.gz"]) as ix:
       ix.ensure()

See :doc:`../core/indexing` for index options.

3. Compare the runs
^^^^^^^^^^^^^^^^^^^

``TraceViewer.compare(other)`` returns a lazy plan that aggregates both sides using the baseline plan and joins the results on the group key.
Call ``collect()`` to run both scans:

.. code-block:: python

   from dftracer.utils.trace import TraceViewer

   baseline = (
       TraceViewer("baseline.pfw.gz")
       .group_by("cat")
       .agg("count", "mean:dur")
   )
   cmp = baseline.compare(TraceViewer("variant.pfw.gz")).collect()

4. Read the regression columns
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The comparison preserves the group key ``cat``.
For each aggregate, it adds these columns:

- An ``l_<m>`` and ``r_<m>`` pair, where left represents the baseline and right represents the variant.
- Derived columns ``delta_<m>`` for variant minus baseline, and ``pct_<m>`` for percent change.

With ``count`` and ``mean_dur`` as the aggregates, the result includes:

- ``l_count`` and ``l_mean_dur``
- ``r_count`` and ``r_mean_dur``
- ``delta_count`` and ``pct_count``
- ``delta_mean_dur`` and ``pct_mean_dur``

Convert the result with ``cmp.to_pandas()`` to inspect each group.
The group key is lowercase because ``group_by`` canonicalizes ``cat``:

.. list-table::
   :header-rows: 1
   :widths: 14 12 16 12 16 14 14 18 18

   * - cat
     - l_count
     - l_mean_dur
     - r_count
     - r_mean_dur
     - delta_count
     - pct_count
     - delta_mean_dur
     - pct_mean_dur
   * - posix
     - 250
     - 260.0
     - 250
     - 410.0
     - 0
     - 0.0
     - 150.0
     - 57.69
   * - stdio
     - 250
     - 259.0
     - 250
     - 259.0
     - 0
     - 0.0
     - 0.0
     - 0.0

``POSIX`` carries the regression: ``delta_mean_dur`` is +150 microseconds, representing a 57.69% increase.
``STDIO`` is untouched, so both of its deltas are zero.
``delta_count`` and ``pct_count`` are zero because the penalty did not change event counts.

This comparison DataFrame has no statistical-significance or pass/fail column.
It reports baseline and variant deltas without thresholding.
For threshold-based filtering, hierarchical breakdowns, or effect sizes (Cohen's d), use the ``dftracer_comparator`` command line tool (see :doc:`../../cli`).

See also
--------

- :doc:`aggregation` for the ``group_by`` / ``agg`` vocabulary both sides share.
- :doc:`../data/joins` for the join underneath the comparison.
- :doc:`statistics` for the per-metric distributions being compared.
- :doc:`../core/indexing` for trace index creation and warming.
