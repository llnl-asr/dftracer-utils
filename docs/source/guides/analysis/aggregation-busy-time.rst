:description: Measure wall-clock busy time, concurrency, utilization and peak concurrency per group, so overlapping events count once.

Measure busy time and concurrency
=================================

Find how long each group was really busy, and how many of its events ran at the same time.
``sum:dur`` counts overlapping events more than once, so it overstates wall-clock time for async I/O and threads.

.. tab-set::

   .. tab-item:: Python
      :sync: python

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         df = (TraceViewer("trace.pfw.gz")
               .group_by("name")
               .agg("busy", "concurrency", "active")
               .collect())

   .. tab-item:: C++
      :sync: cpp

      .. literalinclude:: ../../../../examples/aggregation/aggregation_busy_time.cpp
         :language: cpp
         :start-after: [START busy_time]
         :end-before: [END busy_time]

The result has one row per event name, with the columns ``busy``, ``concurrency`` and ``active``.

Before you begin
----------------

* A trace that you can group and aggregate. See :doc:`aggregation`.

Steps
-----

1. **Pick the group keys.**
   Group as for any other aggregate.
   For example, group by ``name`` and ``file_path`` to get the concurrent ``pread`` calls per file.

2. **Pick the occupancy metrics.**
   They take no field, because each one uses the event interval ``[ts, ts + dur)``.

   .. list-table::
      :header-rows: 1
      :widths: 22 22 56

      * - Python
        - C++ ``AggOp``
        - What it gives
      * - ``"busy"``
        - ``Busy``
        - Microseconds when one or more events were active.
      * - ``"concurrency"``
        - ``Concurrency``
        - Mean number of events active at once. It is ``sum(dur) / busy``.
      * - ``"utilization"``
        - ``Utilization``
        - ``busy`` divided by the elapsed time of the group, window or bucket.
      * - ``"active"``
        - ``Active``
        - Peak number of events active at once.

3. **Collect the result.**
   Call ``collect()`` to run the scan.
   Each occupancy result has a ``busy_cell_us`` column that shows the cell size of step 4.

4. **Set a cell size, if you need one.**
   The default cell is 0, which gives the exact union of the intervals.
   A larger cell rounds each short event up to one cell.
   Set the cell on the view.
   The CLI flag is ``--occ-cell``.

   .. tab-set::

      .. tab-item:: Python
         :sync: python

         A bare number is microseconds.
         A string such as ``"1ms"`` has a unit.
         You can also set the cell in one aggregate with ``F.dur.busy(resolution="1ms")``.

         .. code-block:: python

            df = (TraceViewer("trace.pfw.gz")
                  .resolution("1ms")
                  .group_by("name")
                  .agg("busy")
                  .collect())

      .. tab-item:: C++
         :sync: cpp

         The cell is in microseconds.
         C++ ``F`` has no ``busy``, so set the cell on the view.

         .. literalinclude:: ../../../../examples/aggregation/aggregation_busy_cell.cpp
            :language: cpp
            :start-after: [START busy_cell]
            :end-before: [END busy_cell]

Edge cases
----------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Case
     - What happens
   * - ``time_range`` cuts an event
     - Occupancy counts only the part inside the window. ``count`` counts only events that start in it.
   * - ``time_bucket`` and an event that spans buckets
     - Occupancy splits the event across the buckets. ``count`` and ``sum(dur)`` stay in its first bucket.

For the clipping rules and Little's law, see :doc:`aggregation-rules`.

What's next
-----------

- :ref:`aggregate-per-time-bucket` to see busy time per time bucket.
- :doc:`aggregation` for the other aggregates.
- :doc:`aggregation-rules` for the clipping rules and Little's law.
- :doc:`../data/time-windows` for the window model.
- :doc:`../../cpp_api/trace` for the C++ ``AggOp`` reference.
