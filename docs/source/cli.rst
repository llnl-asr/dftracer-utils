:description: Reference for the dftracer_* command-line tools and their shared pipeline, indexing, and duql flags for working with trace files.

Command-Line Tools
==================

DFTracer Utils provides several command-line utilities for working with DFTracer trace files and compressed archives.

.. _cli-shared-flags:

Shared CLI Flags
----------------

Most tools wire in a common set of argument schemas defined in
``src/dftracer/utils/cli/common_cli.h``. The flags below have identical
semantics across every binary that exposes the relevant schema and are not
repeated in each tool's section.

.. note::

   **Humanized sizes and durations.**

   .. list-table::
      :header-rows: 1
      :widths: 20 80

      * - Flag
        - Accepted suffixes
      * - ``<bytes>``
        - ``64MB``, ``1.5GiB``, ``512KB``, ``8kb``.
          Byte units are 1024-based, so ``KB`` == ``KiB``.
          ``B`` is bytes and ``b`` is bits (divided by 8).
      * - ``<s>``
        - ``30s``, ``5m``, ``1.5h``, ``500ms``, ``200us``.

   A **bare number keeps the flag's native unit**.
   A ``<bytes>`` flag reads it as bytes and a ``<s>`` flag reads it as seconds.

   Two flags take no bare number at all, because theirs once meant megabytes.
   They require a unit such as ``4MB``:

   - ``--chunk-size`` of ``dftracer_split``
   - ``--read-batch-size`` of ``dftracer_index``

   The same coercion is available from the Python API, whose byte/duration arguments accept either a number or a unit string.

.. note::

   **A file that is not gzip or is damaged.**
   A tool that gives rows or one total stops at an input file that the index build refuses because it is not gzip or has bad bytes in it.
   A file that is only cut short is no error: its whole lines count.
   The error names the file, the tool gives no total, and the exit code is 1, in each run, with an index and without one.
   A ``dftracer_view`` run that copies whole files to stdout (such as ``--merge`` with no ``--output``) and has no index yet can print the rows of the files before it first.
   Leave the file out, or gzip it when it is a plain trace.
   A tool that reports on each file (``dftracer_stats``, ``dftracer_info``, ``dftracer_validate``) goes on with the other files and exits 1.
   ``dftracer_event_count`` also counts a plain trace, and stops at a file with no trace text and at a damaged gzip file.

**Runtime** (``RuntimeArgs``)

- ``--executor-threads <count>``: Number of worker threads for parallel
  processing (default: number of CPU cores)
- ``--io-threads <count>``: Number of I/O threads (default: number of CPU
  cores)
- ``--time-profiling``: Print stage timing breakdown to stderr
- ``--eager-thread-pools``: Start the full worker pool up front instead of
  growing it on demand (lower first-batch latency, holds all threads)

**Indexing** (``IndexingArgs``)

- ``--index-dir <path>``: Directory for ``.dftindex`` stores
- ``--checkpoint-size <bytes>``: Checkpoint size for gzip indexing in bytes
  (default: 33554432 B / 32 MB). This is also the gzip member size: the
  checkpoint is the pruning/decode unit, so trace-writing tools (``split``)
  size their output gzip members to match. See :ref:`multi-member-gzip`.
- ``-f, --force``: Force index recreation

**Reader** (``ReaderArgs``)

- ``--format <name>``: Force the reader of every input file by name instead of
  the content probe: ``jsonl`` (the built-in trace reader) or a file format a
  plugin registered. An unknown name is an error that lists the known ones.
  Given by ``dftracer_index``, ``dftracer_view`` and ``dftracer_run``.
  A ``dftracer_index`` run indexes a file that a plugin file format reads through
  that format.
  The other two read trace files only.
  So a file a plugin format claims, or a plugin name here, stops them with an error that points to
  ``scan_file``.

Plugins named by ``DFTRACER_UTILS_PLUGINS`` (see :doc:`environment`) are loaded
before any tool parses its arguments, so their formats are known to
``--format``.

**duql** (``DuqlArgs``)

- ``-q, --query <duql>``: duql filter
  (e.g., ``'cat == "POSIX" and dur > 1000'``)
- ``--duql-path PATH``: Load the ``.duql`` macro file or directory PATH
  (repeatable), after ``$DFTRACER_UTILS_DUQL_PATH``

**Watchdog** (``WatchdogArgs``)

- ``--disable-watchdog``: Disable watchdog for hang detection
- ``--watchdog-global-timeout <s>``: Watchdog global timeout for pipeline
  execution in seconds (0 = no timeout, default: 0)
- ``--watchdog-task-timeout <s>``: Watchdog default task timeout in seconds
  (0 = no timeout, default: 0)
- ``--watchdog-interval <s>``: Watchdog check interval in seconds
  (default: 1)
- ``--watchdog-warning-threshold <s>``: Watchdog long-running task warning
  threshold in seconds (default: 300)
  (0 = use default, default: 300)
- ``--watchdog-deadlock-timeout <s>``: Watchdog deadlock timeout in seconds
  (0 = use default, default: 600)

**Inputs** (``DirectoryArgs`` / ``FilesArgs``)

- ``<path>...``: Positional inputs, trace files and at most one folder mixed. Every one of them is read.
  A file that is reached twice counts once: named twice, named and in the folder, or named through a link.
  ``dftracer_index``, ``dftracer_split``, ``dftracer_server`` and ``dftracer_gen_dlio_config`` take one folder and refuse files.

**Logging**

- ``--log-level <level>``: Logging verbosity: ``trace``, ``debug``, ``info``
  (default), ``warn``, ``error``, or ``off``. Available on every tool; overrides
  the ``DFTRACER_UTILS_LOG_LEVEL`` environment variable (see
  :doc:`getting-started/installation`).

.. _multi-member-gzip:

Multi-member gzip output
------------------------

The trace-writing tools (``split``) emit **multi-member gzip**: each
compressed ``.pfw.gz`` file is a sequence of independent gzip members rather
than one monolithic stream.

**Why it matters.** A single-member gzip stream can only be inflated serially,
so indexing and reading a large file is limited to one core per file.
Multi-member output lets readers and the indexer divide a single file into
per-member work and inflate/parse it in parallel (see the ``gzip_member_scanner``
and the parallel index build). This is what keeps large traces fast without
first building an index. The native DFTracer runtime writes multi-member gzip;
tools that re-chunk traces should preserve that shape.

**Sizing.** The gzip member size is the same knob as the index checkpoint
size, ``--checkpoint-size`` (uncompressed bytes), because the gzip member is
the pruning/checkpoint unit. This is intentionally a different unit from the
tools' ``--chunk-size`` (which controls the **compressed** on-disk file size):

- ``--chunk-size`` (compressed): how big each output file is on disk.
- ``--checkpoint-size`` (uncompressed): the intra-file parallelism granularity.

Because a chunk is sized in compressed bytes (roughly 10x smaller than
uncompressed), a chunk comfortably holds many members. For example a 32 MB
compressed chunk is ~300 MB uncompressed, so a 4 MB ``--checkpoint-size``
yields roughly 75 members (300 / 4). Smaller members give more parallelism at
a small compression-ratio cost (each member resets the deflate dictionary);
larger members compress slightly better with coarser parallelism.

**Traces in one gzip member.** A file written by plain ``gzip`` or Python
``gzip`` is one member. Its first index build inflates it once, serially, and
records a restart point (bit offset and the 32 KiB inflate window) at the
first deflate block boundary after every ``--checkpoint-size`` of output.
Each piece between restart points is then its own unit for scans and
pruning, so later reads run in parallel as for multi-member files. The
windows add about 32 KiB per checkpoint to the index.

dftracer_info
-------------

**Description:** Display metadata and index information for DFTracer compressed files

**Usage:**

.. code-block:: bash

   dftracer_info [OPTIONS]

**Options:**

- ``<path>...``: Positional inputs, trace files and a folder mixed. Directory containing files to inspect, read with all of its subfolders
- ``--report <type>``: Report type: ``summary`` (aggregate all files, default) or ``detailed`` (per-file output including detailed statistics)
- ``-f, --force``: Force rebuild index files
- ``--checkpoint-size <bytes>``: Checkpoint size for indexing in bytes (default: 33554432 B / 32 MB)
- ``--index-dir <path>``: Directory to store index files (default: system temp directory)
- ``--executor-threads <count>``: Number of worker threads for parallel processing (default: number of CPU cores)

**Example:**

.. code-block:: bash

   # Show info for files in a directory
   dftracer_info ./logs

   # Show detailed per-file info
   dftracer_info trace1.pfw.gz trace2.pfw.gz --report detailed

   # Per-file detailed output
   dftracer_info ./traces --report detailed

   # Analyze with 4 threads
   dftracer_info --executor-threads 4 ./traces

dftracer_split
--------------

**Description:** Split DFTracer traces into equal-sized chunks in parallel

**Usage:**

.. code-block:: bash

   dftracer_split [OPTIONS]

**Options:**

- ``--app-name <name>``: Application name for output files (default: app)
- ``<path>``: One folder. A file is refused with an error. Input directory containing gzip trace files (every ``*.gz`` file), read with all of its subfolders (default: .)
- ``-o, --output <dir>``: Output directory for split files (default: ./split)
- ``--chunk-size <bytes>``: Output file size, approximate **compressed** on-disk size, with a unit (default: 4MB, e.g. ``512KB``, ``4MB``)
- ``--compress``: Compress output files with gzip (a value-less flag;
  output is gzip-compressed by default)
- ``--checkpoint-size <bytes>``: Gzip member size of the output files in
  uncompressed bytes (default: 33554432 B / 32 MB)
- ``--executor-threads <count>``: Number of worker threads for parallel processing (default: number of CPU cores)
- ``--memory-budget <bytes>``: Most memory the chunk writers hold, with units
  (e.g. 64GB). Chunk files are written in groups at once, and a group is
  admitted only while the budget holds its writer; one group always runs.
  It is the budget of the whole :ref:`process <process-budget>` too.
  0 means ``DFTRACER_UTILS_MEM_BUDGET``, else a third of the available memory (default: 0)
- ``--verify``: Verify output chunks match input by comparing event IDs

.. note::

   ``--chunk-size`` is **compressed** (the resulting on-disk file size), while
   ``--checkpoint-size`` is **uncompressed** (the parallel-work / gzip member
   granularity). They are orthogonal: a 32 MB compressed chunk holds ~300 MB
   uncompressed, so at an 8 MB checkpoint size it contains ~37 members. See
   :ref:`multi-member-gzip`.

   ``dftracer_split`` reads each input file once and writes no index. It
   estimates the compression ratio of a file from its first megabyte of gzip
   data, so the size of a chunk file is approximate. A chunk file ends at the
   member end nearest to its size, so it is within about half a member of
   ``--chunk-size``. The last chunk file of a group of input files is
   usually shorter.

**Example:**

.. code-block:: bash

   # Split files into 4MB chunks
   dftracer_split ./logs -o ./split_output

   # Split with 10MB chunks and custom app name
   dftracer_split ./traces --chunk-size 10MB --app-name myapp -o ./chunks

   # Larger chunks with a fine-grained 4 MB checkpoint size for more read parallelism
   dftracer_split ./traces --chunk-size 256MB --checkpoint-size 4194304 -o ./chunks

   # Verify that split output matches the input event IDs
   dftracer_split ./data --verify -o ./output

dftracer_event_count
--------------------

**Description:** Count valid events in DFTracer .pfw.gz files. The tool reads the count of a file from its index when the index is fresh. Otherwise it inflates and counts the file and writes nothing, so it never builds an index.

**Usage:**

.. code-block:: bash

   dftracer_event_count [OPTIONS]

**Options:**

- ``<path>...``: Positional inputs, trace files and a folder mixed. Directory containing .pfw.gz files, read with all of its subfolders (default: .)
- ``-f, --force``: Ignore any index and stream every file to count its events
- ``--executor-threads <count>``: Number of worker threads for parallel processing (default: number of CPU cores)
- ``--index-dir <path>``: Directory that holds .dftindex stores to read counts from (never written)

**Example:**

.. code-block:: bash

   # Count events in current directory
   dftracer_event_count

   # Count events in specific directory with 8 threads
   dftracer_event_count ./traces --executor-threads 8

   # Count by streaming the files, even where an index exists
   dftracer_event_count ./logs -f

dftracer_validate
-----------------

**Description:** Validate DFTracer ``.pfw.gz`` trace files by
confirming every non-wrapper line is valid JSON. A fast, parallel C++
equivalent of the ``dftracer_validate`` shell script.

**Usage:**

.. code-block:: bash

   dftracer_validate [OPTIONS]

**Options:**

- ``<path>...``: Positional inputs, trace files and a folder mixed. Directory scanned recursively (and in parallel)
  for ``.pfw.gz`` files
- ``--executor-threads <count>``: Worker threads for parallel validation
  (default: number of CPU cores)

Give at least one path, a file or a folder. Files are
validated concurrently; a line counts as invalid if it is not well-formed JSON
(the wrapper ``[`` / ``]`` lines and blanks are skipped). The command exits
non-zero if any file fails validation or no files are found. See also the
shared :ref:`cli-shared-flags` (e.g. ``--log-level``).

**Example:**

.. code-block:: bash

   # Validate every trace under a directory (recursive, parallel)
   dftracer_validate ./traces

   # Validate specific files
   dftracer_validate run0.pfw.gz run1.pfw.gz

   # Show per-file detail
   dftracer_validate ./traces --log-level debug

.. _cli-artifact:

dftracer_artifact
-----------------

**Description:** List, read, save and remove the items of a ``.dfa`` artifact file, which holds named tables, notes and blobs.
:doc:`guides/data/artifacts` shows when to use one.

**Usage:**

.. code-block:: bash

   dftracer_artifact list FILE [--json]
   dftracer_artifact read FILE NAME [--limit N] [-o PATH]
   dftracer_artifact save FILE NAME --text TEXT
   dftracer_artifact save FILE NAME PATH [--media-type TYPE]
   dftracer_artifact save FILE NAME PATH --table [--partition N [--num-partitions N]]
   dftracer_artifact remove FILE NAME
   dftracer_artifact compact FILE
   dftracer_artifact verify FILE

**Commands:**

- ``list``: Each item with its kind, rows, columns, partitions, size, time of the save (UTC) and media type.
  ``--json`` prints one JSON object per item.
- ``read``: A table as JSON lines, one object per row, a note as its text and a blob as its bytes.
  A blob does not go to a terminal.
- ``save``: Saves a note, the bytes of a file or the rows in it, in place of an item of the same name.
- ``remove``: Takes an item out of the file.
  Its bytes stay until ``compact``.
- ``compact``: Writes the file again without unused bytes and with all partitions in it.
- ``verify``: Reads the whole file and checks it.
  It prints ``ok`` or ``damaged`` for each item with what is wrong, and exits with 1 when there is a problem.

**Options:**

- ``--limit <count>``: ``read`` prints at most this many rows of a table (0 = all)
- ``-o, --output <path>``: ``read`` writes to this file, which appears when it is whole (default: stdout)
- ``--text <text>``: ``save`` makes a note of this text
- ``--table``: ``save`` reads the rows of a trace or a table file, and not its bytes
- ``--media-type <type>``: The type of a saved file (default: from the extension, else ``application/octet-stream``)
- ``--index-dir <path>``: The folder for the index of a trace that ``save --table`` reads (default: beside the trace)
- ``--partition <number>``: The rows are this partition of the table, from 0 on
- ``--num-partitions <count>``: How many partitions make the whole table
- ``--memory-budget <bytes>``: Most memory the tool holds.
  ``save`` refuses a file whose bytes, twice, do not fit in it.

``save --table`` on a trace uses the index of the trace and builds a missing one beside it, or in the folder of ``--index-dir``.
See also the shared :ref:`cli-shared-flags`.

**Example:**

.. code-block:: bash

   # Save a note, a plot and the rows of a trace
   dftracer_artifact save run1.dfa why --text "Rank 7 was slow"
   dftracer_artifact save run1.dfa plot plot.png
   dftracer_artifact save run1.dfa events rows.pfw.gz --table

   # Look at the first rows
   dftracer_artifact read run1.dfa events --limit 20

   # Write the plot to a file
   dftracer_artifact read run1.dfa plot -o plot.png

dftracer_pgzip
--------------

**Description:** Parallel gzip compression for DFTracer .pfw files

**Usage:**

.. code-block:: bash

    dftracer_pgzip [OPTIONS]

**Options:**

- ``<path>...``: Positional inputs, ``.pfw`` files and a folder of them mixed (default: .). A named file that does not end in ``.pfw`` is refused
- ``--compression-level <0-12>``: Compression level (default: 6)
- ``--chunk-size <bytes>``: Gzip member size: a member ends at the first line end after this many uncompressed bytes, and members are compressed in parallel (default: 4194304 B / 4 MB). A last line without a newline is kept as is.
- ``--executor-threads <count>``: Number of worker threads for parallel processing (default: number of CPU cores)

**Example:**

.. code-block:: bash

    # Compress all .pfw files in current directory
    dftracer_pgzip

    # Compress files in a specific directory with debug logging
    dftracer_pgzip ./logs --log-level debug

    # Maximum compression with a larger parallel chunk size
    dftracer_pgzip ./logs --compression-level 12 --chunk-size 8388608

    # Compress with 16 threads
    dftracer_pgzip ./traces --executor-threads 16

dftracer_server
---------------

**Description:** HTTP server for querying and streaming DFTracer trace data via REST API

**Usage:**

.. code-block:: bash

     dftracer_server [OPTIONS] <path>

**Options:**

- ``-b, --bind <address>``: Bind address (default: 127.0.0.1; use 0.0.0.0 to expose on all interfaces)
- ``-p, --port <number>``: Listen port (default: 8080)
- ``<path>``: One folder. A file is refused with an error. Directory containing trace files [required]
- ``--index-dir <path>``: Directory for root-local ``.dftindex`` stores (default: the input folder)
- ``--token <token>``: Optional access token; when set, every request must
  supply it via ``?token=`` or an ``Authorization: Bearer <token>`` header
- ``--allow-origin <origin>``: Also let the web pages of this origin read the
  server, such as ``https://my.site`` or ``'http://localhost:*'``. ``'*'``
  allows every page. Repeatable. Pages of the server itself and VS Code are
  always allowed
- ``--checkpoint-size <bytes>``: Decompression checkpoint interval in bytes
  for auto-indexing (default: 33554432 B / 32 MB). Smaller = finer zoom-in
  seeks, larger index
- ``--member-cache-size <bytes>``: Bytes of decoded gzip members retained to
  share across concurrent queries (0 disables retention but still coalesces
  in-flight decodes; default: a quarter of the memory budget, at most 1 GB)
- ``--timeout <s>``: Auto-shutdown after this much uptime (0 disables,
  default). Useful to stop lingering processes when a client such as the
  VSCode extension closes without killing the server
- ``--executor-threads <count>``: Number of worker threads (default: number of CPU cores)

**Example:**

.. code-block:: bash

     # Start server on default port 8080, bound to localhost
     dftracer_server ./traces

     # Expose on all interfaces on a custom port
     dftracer_server -b 0.0.0.0 -p 9000 ./traces

     # Start with custom index directory, an access token, and thread count
     dftracer_server ./traces --index-dir /var/cache/dftracer_indexes \
         --token secret123 --executor-threads 8

dftracer_stats
--------------

**Description:** Compute event statistics with bloom filter acceleration and detailed distribution analysis

**Usage:**

.. code-block:: bash

    dftracer_stats [OPTIONS]

**Options:**

- ``<path>...``: Positional inputs, trace files and a folder mixed. Directory containing gzip trace files (every ``*.gz`` file), read with all of its subfolders (default: .)
- ``--index-dir <path>``: Directory to store index files (default: system temp directory)
- ``--report <type>``: Report type: summary, categories, names, pid_tids, time_range, duration, top-names, top-categories, detailed (default: summary)
- ``--top-n <count>``: Number of results for top-N queries (0=show all, default: 0)
- ``--top-n-pid-tid <count>``: Max PID:TID pairs to display (0=show all, default: 10)
- ``-q, --query <duql>``: duql filter (e.g., ``'cat == "POSIX" and dur > 1000'``)
- ``--duql-path PATH``: Load the ``.duql`` macro file or directory PATH (repeatable), after ``$DFTRACER_UTILS_DUQL_PATH``
- ``--group-by <dims...>``: Group-by dimensions: name, cat, pid, tid, fhash, hhash, pid_tid (default: name for detailed)
- ``--filter-names <names...>``: Filter by event names
- ``--filter-cats <cats...>``: Filter by event categories
- ``--json``: Output in JSON format
- ``--no-auto-index``: Disable automatic bloom index building
- ``--checkpoint-size <bytes>``: Checkpoint size for indexing in bytes (default: 33554432 B / 32 MB)
- ``--executor-threads <count>``: Number of worker threads (default: number of CPU cores)

**Example:**

.. code-block:: bash

    # Summary statistics
    dftracer_stats ./traces

    # Top operations and categories
    dftracer_stats ./traces --report categories

    # Detailed duration distribution per operation
    dftracer_stats ./traces --report detailed --group-by name --top-n 20

    # Filter to POSIX operations only
    dftracer_stats ./traces --report duration -q 'cat == "POSIX"'

dftracer_view
-------------

**Description:** Extract filtered subsets of trace data using query-based filtering with chunk pruning

**Usage:**

.. code-block:: bash

    dftracer_view [OPTIONS]

**Options:**

- ``<path>...``: Positional inputs, trace files and a folder mixed. Directory scanned recursively for gzip trace files (every ``*.gz`` file)
- ``--preset <name>``: Predefined view: io, compute, dlio
- ``--recipe <path>``: Custom view JSON file path
- ``--save-recipe <path>``: Save the constructed view to a JSON file
- ``-q, --query <duql>``: duql filter or pipeline (e.g., ``'cat == "POSIX" | derive ms = dur / 1000 | sort -ms | take 5'``). A pipeline with stages after the scan prints a table and does not combine with aggregation, counters, index-records, materialize, call-tree, flamegraph or merge output, nor with ``--save-recipe``
- ``--param <name=value>``: Bind a ``--query`` parameter; the value is a duql literal such as ``5``, ``1.5``, ``'"read"'`` or ``true`` (repeatable)
- ``--explain``: Print the plan of ``--query`` and exit without scanning
- ``--time-range <min,max>``: Keep events starting in ``[min, max)``, in microseconds (e.g., 1000000,2000000)
- ``--min-duration <us>``: Minimum event duration in microseconds
- ``--max-duration <us>``: Maximum event duration in microseconds
- ``-o, --output <path>``: Output file path (default: stdout)
- ``--duql-path PATH``: Load the ``.duql`` macro file or directory PATH (repeatable), after ``$DFTRACER_UTILS_DUQL_PATH``
- ``--index-dir <path>``: Directory where ``.dftindex`` stores are created
- ``--no-auto-index``: Disable automatic index building for files missing ``.dftindex``
- ``--checkpoint-size <bytes>``: Checkpoint size for auto-indexing in bytes (default: 33554432 B / 32 MB)
- ``--executor-threads <count>``: Number of worker threads (default: number of CPU cores)

**Aggregation:**

- ``--group-by <cols>``: Aggregate: group by columns, comma-separated.
  Any field name works, top-level then args.
  The named dims are ``name``, ``cat``,
  ``pid``, ``tid``, ``fhash``, ``hhash``, ``io_cat``, ``acc_pat``,
  ``file_path``, ``file_name``, ``host_name``, ``rank`` (pid resolved to MPI
  rank via ``PR`` metadata), or ``arg:KEY`` for an args
  field.
  Dotted/bracketed paths descend nested args (``args.meta.host``,
  ``args.tags[0]``). See :doc:`guides/analysis/aggregation-rules`
- ``--agg <reducers>``: Aggregate: reducers, comma-separated (``count``,
  ``sum:FIELD``, ``min:FIELD``, ``max:FIELD``, ``mean:FIELD``, ``var:FIELD``,
  ``std:FIELD``, ``skew:FIELD``, ``kurt:FIELD``, ``pNN:FIELD`` e.g.
  ``p99:dur``, ``pct:FIELD:Q``, and the field-less occupancy reducers ``busy``,
  ``concurrency``, ``utilization``, ``active``. See
  :doc:`guides/analysis/aggregation-busy-time`)
- ``--time-bucket <us>``: Aggregate into time buckets of N microseconds
- ``--occ-cell <us>``: Occupancy cell size (busy quantum) for
  ``busy``/``concurrency``/``utilization``; finer resolves overlap on short
  events (default 0, the exact union)
- ``--counters``: Emit the aggregation as ``ph=2`` counter events
- ``--phase <phase>``: Select events by phase: ``events`` (ph=1),
  ``counters`` (ph=2), ``aggregated`` (rollup records), ``metadata`` (ph=4),
  ``any`` (every record, metadata included)
- ``--schema <id>``: Read records as this registered record schema instead of the one recorded for each file
- ``--select <cols>``: Project the result to these columns, comma-separated
- ``--limit <n>``: Cap the output to N rows/events (0 = unlimited)
- ``--offset <n>``: Skip the first N rows/events before applying ``--limit``.
  A written trace counts the events in input order.
  Printed events are counted as the scan finishes them, so use ``-q '... | take n'`` there for the first ``n`` in input order
- ``--time-scale <ratio>``: Scale timestamps/durations by this
  ns-per-unit ratio (0 = leave as stored)
- ``--memory-budget <bytes>``: Spill aggregation to disk past N in-core
  bytes (0 = ``DFTRACER_UTILS_MEM_BUDGET``, else about a third of available memory).
  It is the budget of the whole :ref:`process <process-budget>` too.
- ``--no-spill``: Keep aggregation fully in memory (disable the default spill). ``--memory-budget`` then has no effect
- ``--agg-numeric-args``: Aggregate every numeric ``args.*`` field automatically
- ``--index-records``: Dump the aggregation index's regular/aggregated/counters families (one pass)
- ``--materialize``: Persist this aggregation as a rollup for instant reuse (needs ``--group-by``/``--agg``)

**Merging:**

- ``--merge``: Merge all inputs into one trace written to ``--output``
- ``--no-index``: Do not build an index for the written trace (default: index)
- ``--verify``: Re-scan the exported output and confirm the event count round-trips

**Call tree / flamegraph:**

- ``--call-tree``: Emit the containment call tree as NDJSON
- ``--flamegraph``: Emit the folded flamegraph as NDJSON. Distributes under
  ``mpirun``: each rank folds an arena partial, ranks all-gather, and rank 0
  merges.
- ``--ct-partition <keys>``: Comma-separated lane keys for
  ``--call-tree``/``--flamegraph`` (default: ``pid,tid``)

**Example:**

.. code-block:: bash

    # Extract I/O operations
    dftracer_view --preset io ./traces -o io_events.pfw

    # Custom duql filter: POSIX read/write operations
    dftracer_view ./traces -q 'cat == "POSIX" and name in ["read", "write"]' -o posix_rw.pfw

    # Time-filtered view, printed to stdout as NDJSON
    dftracer_view ./traces --time-range 1000000,5000000

dftracer_index
--------------

**Description:** Build per-chunk bloom filter indices for efficient chunk-skipping queries

**Usage:**

.. code-block:: bash

    dftracer_index [OPTIONS]

**Options:**

- ``<path>``: One folder. A file is refused with an error. Input directory containing gzip trace files (every ``*.gz`` file), read with all of its subfolders (default: .)
- ``--dimensions <dims>``: Comma-separated args fields to index by name, nested ones included (e.g., level,mode,io.size)
- ``--schema <id>``: Record schema of every trace: a registered id, such as ``dftracer`` or ``generic`` (default: detected per file from its first lines)
- ``--memory-budget <bytes>``: Bytes the build may hold at once.
  It is the budget of the whole :ref:`process <process-budget>` too.
  A file starts when its expected bytes fit, so past the budget fewer files run at a time, and large files spill to disk.
  Each worker holds at least 8 MiB of the output it has not committed, in half of the budget.
  So a budget of 64 MB or less runs at most 4 workers (default: 0 = ``DFTRACER_UTILS_MEM_BUDGET``, else about a third of available memory; accepts units such as 512MB)
- ``--stats-share <fraction>``: Also index each file's other paths, most frequent first, while their evidence fits this fraction of the file's compressed size, at least 8 MiB.
  Numbers get a per-chunk min/max.
  Strings get a per-chunk bloom up to 256 distinct values (default: 0.05; must be in (0, 1])
- ``--path-budget <n>``: Ceiling on how many other paths get evidence (default: 0, no count limit)
- ``-f, --force``: Force index recreation even if already built
- ``--checkpoint-size <bytes>``: Checkpoint size for gzip indexing in bytes (default: 33554432 B / 32 MB)
- ``--executor-threads <count>``: Number of worker threads for parallel processing (default: number of CPU cores)
- ``--index-dir <path>``: Directory to store index files (default: same as data files)
- ``--expected-entries <count>``: Expected entries per chunk for bloom filter sizing (default: 1024)
- ``--false-positive-rate <rate>``: Bloom filter false positive rate (default: 0.01)
- ``--read-batch-size <bytes>``: Batch read size for stream processing, with a unit (default: 4MB, e.g. ``512KB``, ``4MB``)
- ``--plugin <path>``: Plugin shared library to load for the build. Its index extensions are built for every file (repeatable)

This binary also accepts the shared :ref:`cli-shared-flags` (Pipeline,
Indexing, Reader).

**Example:**

.. code-block:: bash

    # Build bloom indices for all traces
    dftracer_index ./traces

    # Also index a nested args field by name, and force a rebuild
    dftracer_index ./traces --dimensions "io.size" --force


dftracer_run
------------

**Description:** Load one or more compiled plugins (``.so``) and run them
over a directory or file list of DFTracer traces. Files are normalized to
multi-member gzip (so every checkpoint is a real gzip member) before the
plugins run, unless ``--no-auto-index`` is given.
A run that fails logs the error and exits 1.

**Usage:**

.. code-block:: bash

    dftracer_run [OPTIONS] --plugin <path.so> [--plugin <path.so> ...]

**Options:**

- ``<path>...``: Positional inputs, trace files and a folder mixed. Directory containing trace files, read with all of its subfolders
- ``--index-dir <path>``: Directory where ``.dftindex`` stores are created
- ``--checkpoint-size <bytes>``: Checkpoint size for gzip indexing in bytes (default: 33554432 B / 32 MB)
- ``--no-auto-index``: Disable automatic index building for files missing ``.dftindex``
- ``--describe``: Load ``--plugin`` libraries, print what each provides/consumes,
  and exit without scanning
- ``--plugin <path>``: Path to a plugin shared object. Repeatable; each
  occurrence starts a new plugin block that the following ``--parg``/``--pconfig``
  apply to
- ``--parg <key=value>``: Set a config key for the plugin block started by
  the preceding ``--plugin``. Repeatable
- ``--pconfig <path>``: JSON config file merged into the plugin block
  started by the preceding ``--plugin``
- ``--shared-parg <key=value>``: Set a config key applied to every plugin
  block. Repeatable
- ``--shared-pconfig <path>``: JSON config file merged into every plugin
  block

These flags are extracted before the option parser runs, so they can be interleaved
freely with the tool's other options. This binary also accepts the shared
:ref:`cli-shared-flags` (Pipeline and Watchdog schemas).

**Example:**

.. code-block:: bash

    # Run a single plugin over a directory of traces
    dftracer_run ./traces --plugin ./libmy_plugin.so

    # Pass per-plugin args and a shared config file to two plugins
    dftracer_run ./traces \
        --plugin ./libfoo.so --parg mode=fast \
        --plugin ./libbar.so --pconfig bar.json \
        --shared-pconfig shared.json

dftracer_gen_dlio_config
------------------------

**Description:** Generate a DLIO YAML configuration directly from a directory
of raw DFTracer traces. The tool indexes the inputs, aggregates them into the
internal ``AGGREGATION`` column family (DDSketch forced on), fits per-component
distributions, refines ``max_bound`` against an internal barrier simulator, and
emits a DLIO ``train.computation_time`` + ``reader.preprocess_time`` block. No
separate aggregation step is required; the tool populates the ``AGGREGATION``
column family itself.

Default input event names: ``cat=dataloader`` with ``name=fetch.block`` /
``fetch.iter``, and ``cat=data`` with ``name=preprocess`` / ``item``. Traces
that label these phases differently can be remapped with ``--event-map`` (see
below). The tool exits non-zero with an explanatory message if no DLIO events
are present.

**Usage:**

.. code-block:: bash

    dftracer_gen_dlio_config [OPTIONS] -o <config.yaml>

**Options:**

- ``<path>``: One folder. A file is refused with an error. Input directory containing .pfw.gz traces (default: .)
- ``-o, --output <path>``: Output path for the DLIO YAML config [required]
- ``--max-bound-percentile <pct>``: Initial max_bound percentile, 0-100 (default: 95)
- ``--simulation-iterations <n>``: Max simulator iterations for percentile refinement (default: 5)
- ``--target-e2e-error <frac>``: Target relative E2E error to declare convergence (default: 0.05)
- ``--target-cdf-similarity <frac>``: Target fetch_block CDF similarity (default: 0.90)
- ``--patience <n>``: Early-stop after this many iterations without improvement (default: 10)
- ``--epsilon <step>``: Base step size for percentile adjustment (default: 1.0)
- ``--momentum <m>``: Momentum factor in [0, 1) (default: 0.9)
- ``--min-percentile <pct>``: Floor on max_bound percentile during optimization (default: 50)
- ``--num-workers <n>``: DataLoader worker count for the simulator (default: 8)
- ``--prefetch-factor <n>``: DataLoader prefetch factor (default: 2)
- ``--seed <n>``: Base seed for simulator and sampler (default: 42)
- ``--max-samples-per-entry <n>``: Cap on synthesized samples per aggregation entry; 0 disables (default: 100)
- ``-t, --time-interval <ms>``: Aggregation time interval in ms (default: 5000)
- ``--event-map <path>``: YAML or JSON file remapping the ``(cat, name)`` of the ``fetch_block`` / ``fetch_iter`` / ``preprocess`` / ``item`` components (see below)
- ``--index-dir <path>``: Directory for the shared index store (default: system temp dir)
- ``--checkpoint-size <bytes>``: Checkpoint size for indexing in bytes (default: 33554432 B / 32 MB)
- ``--executor-threads <count>``: Number of executor threads for parallel processing
- ``-f, --force``: Force index recreation

**Distribution pool:** Each component is fit as the lowest-BIC choice among
{Normal, Lognormal, Gamma, Exponential, Weibull, Gaussian Mixture (K=2),
Gaussian Mixture (K=3)}. Mixture candidates are only considered when the
sample count is at least 20.

**Event map:** ``--event-map`` points at a YAML or JSON file.
JSON is parsed as a YAML subset, so either form works.
The top-level keys ``fetch_block``,
``fetch_iter``, ``preprocess`` and ``item`` each carry an optional ``cat`` and
``name``.
Omitted keys and fields keep the defaults above, so only the events
that differ need an entry.

.. code-block:: yaml

    # event_map.yaml
    fetch_block:
      cat: io
      name: read
    preprocess:
      cat: cpu
      name: transform

**Example:**

.. code-block:: bash

    # Generate config from a directory of raw traces
    dftracer_gen_dlio_config ./traces -o dlio_config.yaml

    # Refine harder against the simulator with a tighter convergence target
    dftracer_gen_dlio_config ./traces -o dlio_config.yaml \
        --simulation-iterations 20 --target-e2e-error 0.02 --patience 5

    # Reuse a shared index directory across runs to skip re-indexing
    dftracer_gen_dlio_config ./traces -o dlio_config.yaml \
        --index-dir /var/cache/dftracer/idx

    # Remap non-default event names onto the DLIO components
    dftracer_gen_dlio_config ./traces -o dlio_config.yaml \
        --event-map event_map.yaml

**Output schema:**

.. code-block:: yaml

    train:
      computation_time:
        type: <normal|lognormal|gamma|exponential|weibull|mixture>
        # single distribution: per-family params (mean/stdev, mu/sigma,
        # shape/scale, rate)
        # mixture: n_components + components: [{weight, params: {type, ...}}]
        max_bound: <seconds>
    reader:
      preprocess_time:
        # same structure

dftracer_replay
---------------

**Description:** Replay I/O operations from DFTracer trace files with timing and filtering support

**Usage:**

.. code-block:: bash

    dftracer_replay [OPTIONS] <inputs...>

**Options:**

- ``inputs``: Trace files (.pfw.gz) or directories, read with all of their subfolders [required]
- ``--no-timing``: Ignore original timing and execute as fast as possible
- ``--dry-run``: Parse and analyze traces without executing operations
- ``--dftracer-mode``: Use DFTracer sleep-based replay (sleep for operation duration instead of doing actual I/O)
- ``--no-sleep``: When used with --dftracer-mode, disable sleep calls for maximum speed
- ``--use-call-tree``: Build and use call tree structure for hierarchical replay
- ``--hierarchical-replay``: Replay operations respecting parent-child call hierarchy (requires --use-call-tree)
- ``--respect-call-hierarchy``: Replay child nodes immediately after parent (requires --use-call-tree and --hierarchical-replay)
- ``--filter-pid <pids>``: Only replay events from specific PID(s) (comma-separated)
- ``--exclude-pid <pids>``: Exclude events from specific PID(s) (comma-separated)
- ``--filter-tid <tids>``: Only replay events from specific TID(s) (comma-separated)
- ``--exclude-tid <tids>``: Exclude events from specific TID(s) (comma-separated)
- ``--filter-function <funcs>``: Only replay specific function(s) (comma-separated, e.g., read,write,open)
- ``--exclude-function <funcs>``: Exclude specific function(s) (comma-separated)
- ``--filter-category <cats>``: Only replay specific category/categories (comma-separated, e.g., POSIX,storage)
- ``--exclude-category <cats>``: Exclude specific category/categories (comma-separated)
- ``--start-timestamp <us>``: Only replay events after this timestamp (microseconds)
- ``--end-timestamp <us>``: Only replay events before this timestamp (microseconds)
- ``--min-size <bytes>``: Only replay operations with size >= this value (bytes)
- ``--max-size <bytes>``: Only replay operations with size <= this value (bytes)
- ``--sample-rate <rate>``: Sample rate for replay (0.0-1.0, 1.0=all events, 0.1=10%)
- ``--sample-seed <seed>``: Random seed for sampling (for reproducibility)
- ``--max-events <count>``: Maximum number of events to replay (0=unlimited)
- ``--channel-capacity <n>``: Bounded ``Channel<Trace>`` capacity, at least 1, between the
  read/parse producer and the dispatch consumer (default: 4096)

**Example:**

.. code-block:: bash

    # Replay with original timing
    dftracer_replay ./traces/rank_0.pfw.gz

    # Dry-run analysis of trace file with debug logging
    dftracer_replay ./traces/rank_0.pfw.gz --dry-run --log-level debug

    # Replay only POSIX read operations
    dftracer_replay ./traces --filter-category POSIX --filter-function read

For detailed usage, see :doc:`guides/tools/dlio-config`.

dftracer_gen_fake_trace
-----------------------

**Description:** Generate realistic synthetic DFTracer traces for testing bloom filter indexing

**Usage:**

.. code-block:: bash

    dftracer_gen_fake_trace [OPTIONS] --output <dir>

**Options:**

- ``-o, --output <dir>``: Output folder for trace files [required]
- ``--num-processes <count>``: Number of ranks (default: 8)
- ``--num-hosts <count>``: Number of hosts (default: 4)
- ``--num-epochs <count>``: Training epochs (default: 500)
- ``--steps-per-epoch <count>``: Steps per epoch (default: 1000)
- ``--checkpoint-every <n>``: Checkpoint every N epochs (default: 5)
- ``--validation-every <n>``: Validate every N epochs (default: 2)
- ``--num-train-files <count>``: Training data shards (default: 8)
- ``--num-val-files <count>``: Validation data shards (default: 2)
- ``--step-duration-ms <ms>``: Base step duration in milliseconds (default: 100)
- ``--seed <seed>``: Random seed for duration jitter (default: 42)
- ``--verify``: After generation, build bloom indices and run queries to verify chunk-skipping works
- ``--checkpoint-size <bytes>``: Gzip checkpoint size in bytes for indexing (default: 2 MB)

**Example:**

.. code-block:: bash

    # Generate synthetic traces for 4 ranks
    dftracer_gen_fake_trace -o ./traces --num-processes 4

    # Generate with verification of bloom filters
    dftracer_gen_fake_trace -o ./traces --num-processes 8 --num-hosts 2 --verify

    # Generate with custom training parameters
    dftracer_gen_fake_trace -o ./traces --num-epochs 100 --steps-per-epoch 500 --checkpoint-every 10

dftracer_comparator
-------------------

**Description:** Compare DFTracer trace metrics between a baseline and a variant run. Produces a hierarchical tree table showing per-category and per-operation deltas with Cohen's d significance classification.

**Usage:**

.. code-block:: bash

    dftracer_comparator [OPTIONS]

**Options:**

- ``--baseline <path>``: Baseline trace file or directory [required unless ``--config``]
- ``--variant <path>``: Variant trace file or directory [required unless ``--config``]
- ``--config <path>``: JSON config file for hierarchical comparison (replaces ``--baseline``/``--variant``)
- ``--preset <name>``: Built-in comparison preset (see **Presets** below). Requires ``--baseline`` and ``--variant``
- ``-q, --query <duql>``: duql filter (default: all events). With ``--config`` or ``--preset``, ANDed into every top-level node query to narrow the results without replacing the node structure
- ``--duql-path PATH``: Load the ``.duql`` macro file or directory PATH (repeatable), after ``$DFTRACER_UTILS_DUQL_PATH``
- ``--group-by <keys>``: Comma-separated group keys (default: cat,name). Only ``cat`` and ``name`` are supported, and the groups are always by both, also with ``--config`` or ``--preset``; another key is an error
- ``--format <fmt>``: Output format: ``table`` (default) or ``json``
- ``-t, --time-interval <ms>``: Time interval for bucketing (default: 5000, or the value of the config file). A bare number is milliseconds; a suffix such as ``5s`` converts. From 1 microsecond to 31 years (``1e12`` ms)
- ``--threshold <pct>``: Hide changes below this percentage (default: 0.0)
- ``--no-color``: Disable ANSI color output
- ``--compact``: Collapse nodes where all metrics are negligible to a single ``(no change)`` line; useful for large presets where most categories are unchanged
- ``--executor-threads <count>``: Number of parallel threads (default: auto)
- ``--baseline-index-dir <path>``: Index directory for baseline (default: co-located with data)
- ``--variant-index-dir <path>``: Index directory for variant (default: co-located with data)
- ``-f, --force``: Force index rebuild
- ``--checkpoint-size <bytes>``: Checkpoint size for indexing in bytes (default: 33554432 B / 32 MB)

**Example:**

.. code-block:: bash

    # Quick comparison of two trace files
    dftracer_comparator --baseline run_v1.pfw.gz --variant run_v2.pfw.gz

    # Compare directories with 1-second buckets
    dftracer_comparator --baseline ./traces_v1 --variant ./traces_v2 -t 1000

    # JSON output for programmatic consumption
    dftracer_comparator --baseline run_v1.pfw.gz --variant run_v2.pfw.gz --format json

    # Filter to specific operations
    dftracer_comparator --baseline a.pfw.gz --variant b.pfw.gz \
        -q 'cat == "POSIX" AND name == "write"'

    # DLIO preset: full hierarchical coverage of all DLIO annotation categories
    dftracer_comparator --preset dlio --baseline ./run_v1 --variant ./run_v2

    # DLIO preset narrowed to a single host, with compact output
    dftracer_comparator --preset dlio --baseline ./run_v1 --variant ./run_v2 \
        -q 'hhash == "abc123"' --compact

    # Hierarchical comparison via JSON config
    dftracer_comparator --config compare.json

**Output format:**

The table output starts with a one-line summary preamble:

.. code-block:: text

    8 nodes  2 regressions  1 improvement  4 no data

followed by the comparison tree. Each node renders its metrics under a ``SUMMARY``
sub-node. Nodes with no matching events show ``(no data)`` inline. With
``--compact``, nodes where every metric is negligible show ``(no change)`` inline
instead of expanding.

After the tree, a **Top regressions** footer lists up to 5 nodes with the largest
percentage regressions (significance >= ``MEDIUM``). The footer is suppressed when
there are no regressions.

**Output columns:**

- **baseline / variant**: Metric values for each side (with +/-stdev when multiple time windows).
  The ``dur`` and ``size`` means, ``transfer_size`` and ``bandwidth`` are per time
  window (``--time-interval``) and use the busiest (pid, tid) pair of each window; the
  shown value is the mean of those window peaks. ``count``, the percentiles and the totals cover every event.
- **delta**: Absolute difference (variant - baseline)
- **change**: Percentage change
- **sig**: Cohen's d significance marker: ``~`` negligible, ``*`` small, ``**`` medium, ``***`` large

**Presets:**

Presets provide a ready-made hierarchical comparison config covering all annotation
categories for a given workload type. Pass ``--preset <name>`` with ``--baseline``
and ``--variant``.

``dlio``
    Full coverage of DLIO benchmark annotation categories. Produces 8 top-level nodes:

    - **Pipeline**: Epoch-level timing (Epoch, Train, Evaluate, Test)
    - **Data Ingestion**: Data loading paths (Item Loading, Batch Fetch, Reader, DataLoader, Generator)
    - **Checkpointing**: Save and restore paths (Save, Load)
    - **Compute**: AI framework and device operations (Forward/Backward, Framework, Device Transfer)
    - **Storage**: Object store I/O (Read, Write)
    - **POSIX/STDIO I/O**: Low-level syscalls intercepted by dftracer (Read, Write, Metadata, Sync)
    - **Communication**: Distributed collectives
    - **Benchmark**: DLIO orchestration overhead (Lifecycle, Checkpoint I/O, Config)

**JSON config format:**

.. code-block:: json

    {
        "baseline": "./traces_v1",
        "variant": "./traces_v2",
        "defaults": {
            "time_interval_ms": 5000,
            "threshold_pct": 1.0,
            "percentiles": [0.5, 0.95, 0.99]
        },
        "nodes": [
            {
                "name": "POSIX I/O",
                "duql": "cat == \"POSIX\"",
                "children": [
                    {"name": "reads", "duql": "name == \"read\""},
                    {"name": "writes", "duql": "name == \"write\""}
                ]
            }
        ]
    }

``baseline`` and ``variant`` are required.
Without ``nodes``, one node compares every event.
An unknown key, a value of the wrong type and an unknown name are errors that name the place in the file.

.. list-table::
   :header-rows: 1
   :widths: 24 20 56

   * - Key
     - In
     - Value
   * - ``time_interval_ms``
     - ``defaults``
     - Time bucket width in milliseconds, from ``0.001`` to ``1e12`` (default ``5000``). ``--time-interval`` wins over it
   * - ``metrics``
     - ``defaults``, node
     - Any of ``count``, ``duration``, ``size``, ``transfer_size`` and ``bandwidth`` (default: all)
   * - ``percentiles``
     - ``defaults``, node
     - Fractions from ``0`` to ``1`` (default ``[0.5, 0.95, 0.99]``)
   * - ``threshold_pct``
     - ``defaults``, node
     - Hide changes below this percentage (default ``0``)
   * - ``sort_by``
     - ``defaults``, node
     - ``regression``, the only order
   * - ``name``
     - node
     - Shown name (required)
   * - ``duql``
     - node
     - duql filter, ANDed with the filter of the parent node. ``query`` is its older name
   * - ``group_by``
     - node
     - ``cat`` and ``name``, the only keys
   * - ``children``
     - node
     - Array of nodes. A child takes each setting it does not give from its parent

dftracer_genesis_gen_dist
-------------------------

**Description:** Build per-call-path duration and counter distributions from genesis sweep traces into one combined ``.pfw.gz`` trace

**Usage:**

.. code-block:: bash

   dftracer_genesis_gen_dist [OPTIONS] --output <file> <roots...>

**Options:**

- ``<roots...>``: Genesis trace roots to walk for ``nodes_<N>/ppn_<M>`` runs
- ``-o, --output <file>``: Output ``.pfw.gz`` file (required)
- ``--member-size <bytes>``: Gzip member size (default: 33554432 B / 32 MB, the index checkpoint size). Accepts units such as ``512KB`` or ``32MB``. Lowered, to no less than 1 MiB, until each worker's member fits a quarter of its part of the writer's eighth of the budget
- ``--shard <i/N>``: Process only part ``i`` of ``N`` of the run groups (``0 <= i < N``).
  The parts are split so they hold about the same trace bytes.
  Discovery skips are reported by part 0 only.
  The parts concatenate into one file.
  An MPI build splits between its ranks by default and refuses ``--shard`` with more than one rank
- ``--memory-budget <bytes>``: Most memory the tool holds (default ``0``: ``DFTRACER_UTILS_MEM_BUDGET``, else a third of the memory available to the process, which respects a cgroup limit). Accepts units such as ``64GB``; must be at least 64 MB when set. It is the budget of the whole :ref:`process <process-budget>` too. Calls beyond the budget are written to ``DFTRACER_UTILS_SPILL_DIR``.
  When it is unset, the tool takes the first of these that it finds:

  1. the temp folder of the job (``FLUX_JOB_TMPDIR``, then ``TMPDIR`` unless it is ``/tmp``), when not RAM-backed
  2. the writable node-local disk mount with the most free space, never RAM-backed or network
  3. a per-user directory under ``/var/tmp`` or ``~/.cache`` on a local disk
  4. the system temp directory, when not RAM-backed
  5. ``.dftracer-utils-spill`` in a working directory on a parallel or network file system
  6. ``~/.cache/dftracer-utils/spill``, when not RAM-backed

  A RAM-backed directory is never used, so with none of these the run fails and names the variable

The output holds one record per run (``gtype`` ``run``), per call path
(``func``) and per call path and counter (``counter``). Each distribution
carries its quantiles and its DDSketch as base64 ``sketch``, so distributions
merge exactly. The records match the built-in ``genesis`` record schema. This
binary also accepts the shared :ref:`cli-shared-flags` (Pipeline, Logging).

The run groups share one pool, largest group first.
A group takes its part of the pool by trace bytes, at least an even split.
Its share bounds what it holds:

- its open readers
- its decoded calls
- its sort buffer
- its counter series and path records, which it keeps until its runs are written

A run's output lines are made 1 MiB at a time as they are written.
A group whose counter series or path records do not fit its share runs again
with four times the share.
Only a run that does not fit the whole pool is
skipped, with a reason that names the share (raise ``--memory-budget`` for
it).
The exit status is 0 when runs are skipped and 1 only when the output
cannot be written.

**Example:**

.. code-block:: bash

   dftracer_genesis_gen_dist ./sweep_a ./sweep_b -o dist.pfw.gz
