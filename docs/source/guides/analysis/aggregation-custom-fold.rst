:description: Write your own trace metric in C++ by folding over the scanned batches with map_batches.

Write a custom trace metric in C++
==================================

Fold over the raw scanned events with your own code when no built-in aggregate fits.
Examples are custom bucketing, a representative value or a side output.
The fold runs on the same parallel scan as the built-in aggregates.

.. literalinclude:: ../../../../examples/aggregation/aggregation_custom_fold.cpp
   :language: cpp
   :start-after: [START custom_fold]
   :end-before: [END custom_fold]

``result`` holds a ``BatchResult``.
Its ``value`` is the combined ``MyPartial`` and its ``stats`` are the scan stats.

Python has no ``map_batches``.
In Python, use :doc:`../plugins/jit-plugins`.

Before you begin
----------------

* The C++ library and its headers. See :doc:`../../getting-started/installation`.
* A trace that you can open with ``View``. See :doc:`aggregation`.

Steps
-----

1. **Define the partial state.**
   A default ``MyPartial`` must be the identity of ``combine``.

2. **Write the fold.**
   ``fold`` gets the partial of one worker slot and a batch of raw event lines.
   Each line is one JSON event.

3. **Write the combine.**
   ``combine`` merges two partials into one.

4. **Run the scan.**
   Call ``map_batches<P>(fold, combine, slot_count)``.
   ``slot_count`` is the number of worker slots.
   An optional fourth argument, ``limit``, stops the scan between batches once that many events came in.
   So the last batch can carry more events than the limit.

What's next
-----------

- :doc:`aggregation` for the built-in aggregates.
- :doc:`sessions` to share one scan across many reads.
- :doc:`../../concepts/fused-scan` for how one scan feeds many folds.
- :doc:`../../cpp_api/trace` for the ``View`` and ``BatchResult`` reference.
