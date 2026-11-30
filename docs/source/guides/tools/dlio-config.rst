:description: Turn a trace directory into a DLIO Benchmark config with dftracer_gen_dlio_config, or re-execute recorded I/O operations with dftracer_replay.

Simulate and replay a workload
==============================

.. admonition:: Goal
   :class: goal

   Model a workload as a `DLIO Benchmark
   <https://github.com/argonne-lcf/dlio_benchmark>`_ config with
   ``dftracer_gen_dlio_config``, or re-execute the I/O operations recorded in
   a trace with ``dftracer_replay`` to reproduce its timing and load.

Both are CLI tools. Neither has a Python binding.

Generate a DLIO config (dftracer_gen_dlio_config)
-------------------------------------------------

``dftracer_gen_dlio_config`` loads and aggregates a trace directory, simulates the data-loader barrier to refine a percentile bound, and emits a DLIO YAML config with fitted computation and preprocess timing distributions:

.. code-block:: bash

   # Minimal: read ./traces, write dlio.yaml
   dftracer_gen_dlio_config ./traces -o dlio.yaml

   # Tune the simulator: more iterations, tighter convergence
   dftracer_gen_dlio_config ./traces -o dlio.yaml \
       --simulation-iterations 20 --target-e2e-error 0.02

``-o``/``--output`` is required. The trace PATH argument defaults to ``.`` and takes ``.pfw.gz`` traces.

Key DLIO flags
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 34 16 50

   * - Flag
     - Default
     - Meaning
   * - ``-o``, ``--output``
     - (required)
     - Output path for the DLIO YAML config.
   * - ``--max-bound-percentile``
     - ``95.0``
     - Initial ``max_bound`` percentile (0-100).
   * - ``--simulation-iterations``
     - ``5``
     - Max simulator iterations for percentile refinement.
   * - ``--target-e2e-error``
     - ``0.05``
     - Target relative end-to-end error to declare convergence.
   * - ``--target-cdf-similarity``
     - ``0.90``
     - Target fetch_block CDF similarity.
   * - ``--patience``
     - ``10``
     - Early-stop after this many iterations without improvement.
   * - ``--min-percentile``
     - ``50.0``
     - Floor on the ``max_bound`` percentile.
   * - ``--num-workers``
     - ``8``
     - DataLoader worker count for the simulator.
   * - ``--prefetch-factor``
     - ``2``
     - DataLoader prefetch factor.
   * - ``-t``, ``--time-interval``
     - ``5000.0``
     - Aggregation time interval in ms.
   * - ``--event-map``
     - ``""``
     - YAML or JSON file remapping the ``(cat, name)`` of the ``fetch_block`` /
       ``fetch_iter`` / ``preprocess`` / ``item`` components.

The optimizer also accepts ``--epsilon``, ``--momentum``, ``--seed``, ``--max-samples-per-entry``, and simulator seed controls.
Run ``dftracer_gen_dlio_config --help`` for the full list.

Remapping event names
~~~~~~~~~~~~~~~~~~~~~

The pipeline recognizes four components by their ``(category, name)`` pair:

- ``fetch_block``: defaults to ``dataloader`` / ``fetch.block``.
- ``fetch_iter``: defaults to ``dataloader`` / ``fetch.iter``.
- ``preprocess``: defaults to ``data`` / ``preprocess``.
- ``item``: defaults to ``data`` / ``item``.

If your traces use different names, point ``--event-map`` at a YAML or JSON file that remaps them.

What it emits
~~~~~~~~~~~~~

The generated YAML carries the fitted timing blocks, shaped as ``train.computation_time`` and ``reader.preprocess_time``.
Each block includes a distribution ``type`` and a ``max_bound`` in seconds chosen by the barrier simulator.
Feed the file straight to DLIO Benchmark.

Replay a trace (dftracer_replay)
--------------------------------

``dftracer_replay`` re-executes the I/O operations recorded in a trace, either doing real I/O or sleeping for each operation's duration:

.. code-block:: bash

   # Replay a directory, honoring the original timing
   dftracer_replay ./traces

   # Sleep-based replay (no real I/O), as fast as possible
   dftracer_replay ./traces --dftracer-mode --no-sleep

   # Analyze only, do no I/O
   dftracer_replay ./traces --dry-run

The inputs are one or more ``.pfw`` or ``.pfw.gz`` files or directories; any directory is read recursively with all of its subfolders.
Files replay in parallel, up to ``--executor-threads`` at once, and each file keeps its own timeline.

Selected replay flags
~~~~~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 34 16 50

   * - Flag
     - Default
     - Meaning
   * - ``inputs``
     - (required)
     - Trace files or directories.
   * - ``--no-timing``
     - off
     - Ignore original timing; run as fast as possible.
   * - ``--dry-run``
     - off
     - Parse and analyze without executing operations.
   * - ``--dftracer-mode``
     - off
     - Sleep for each operation's duration instead of doing real I/O.
   * - ``--no-sleep``
     - off
     - With ``--dftracer-mode``, skip the sleeps (max speed).
   * - ``--filter-function`` / ``--exclude-function``
     - ``""``
     - Comma-separated function names to keep or drop (e.g. ``read,write``).
   * - ``--filter-category`` / ``--exclude-category``
     - ``""``
     - Comma-separated categories (e.g. ``POSIX,storage``).
   * - ``--filter-pid`` / ``--filter-tid``
     - ``""``
     - Comma-separated PIDs / TIDs to keep (matching ``--exclude-*`` drop).
   * - ``--start-timestamp`` / ``--end-timestamp``
     - ``0`` / max
     - Time window to replay.
   * - ``--min-size`` / ``--max-size``
     - ``-1``
     - Operation size bounds in bytes.
   * - ``--sample-rate``
     - ``1.0``
     - Fraction of events to replay (``0.1`` = 10%).
   * - ``--max-events``
     - ``0``
     - Cap on events replayed (0 = unlimited).

Some flags require others: ``--no-sleep`` needs ``--dftracer-mode``, ``--hierarchical-replay`` needs ``--use-call-tree``, and ``--respect-call-hierarchy`` needs ``--hierarchical-replay``.
The process exits ``0`` when at least one event executed and none failed, ``1`` when nothing executed, and ``2`` when any event failed.

See also
--------

- :doc:`../../trace-viewer` for inspecting the timing distributions the config is fitted to.
- :doc:`../../cli` for full option lists for ``dftracer_gen_dlio_config`` and ``dftracer_replay``.
