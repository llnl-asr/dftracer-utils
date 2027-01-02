:description: Keep a scan or aggregation inside a memory ceiling: cap and spill a view's group map, and check whether a footprint fits across nodes.

Bound memory usage
==================

.. admonition:: Goal
   :class: goal

   Keep a scan or aggregation inside a memory ceiling instead of letting the
   group map grow until the process is killed.
   Two tools do this.
   One is a builder setting on the view that caps and spills intermediate memory.
   The other is a free advisory that tells you whether a required footprint fits and how many nodes to spread it across.

Cap and spill a view
--------------------

``View::memory_budget(bytes)`` (in ``dftracer/utils/trace/views/view.h``,
namespace ``dftracer::utils::trace::views``) sets one ceiling that bounds two
things during a run, both intermediate memory, never the returned result:

- **Scan decode.** The bytes decompressed concurrently across worker slices are
  always held under the ceiling, so a large trace cannot OOM the box.
  This bound is always on.
  With no explicit budget it is ``DFTRACER_UTILS_MEM_BUDGET``, else half of detected memory.
  Detected memory is ``MemAvailable`` of ``/proc/meminfo``, or the free and inactive pages on macOS.
  In a cgroup with a limit it is at most what is left under that limit, and the file cache counts as free.
  It is 1 GB where none can be read.
  A single unit larger than the whole ceiling still runs once the scan is otherwise idle rather than deadlocking.
  A scan that cannot make progress fails loudly instead of hanging.
- **Group-map spill.** Each worker's aggregation group map spills to sorted
  temporary runs past its share of the budget.
  The default ``0`` is ``DFTRACER_UTILS_MEM_BUDGET``, else about one third of available memory.
  ``NO_SPILL_BUDGET`` keeps the group map in memory.

``auto_spill()`` sets the default budget explicitly. Both are chainable and
available on the Python viewer too.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         #include <dftracer/utils/trace/views/view.h>
         using namespace dftracer::utils::trace::views;

         auto df = view
             .memory_budget(2ull * 1024 * 1024 * 1024)   // 2 GiB per worker
             .group_by({GroupKey::cat()})
             .agg({{AggOp::Sum, "dur", "sum_dur"}})
             .collect()
             .get()
             .value();

         auto spilled = view.auto_spill()
                            .group_by({GroupKey::cat()})
                            .agg({{AggOp::Count, "", "count"}})
                            .collect()
                            .get()
                            .value();

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         tv = TraceViewer("./traces")

         result = (
             tv.memory_budget(2 * 1024**3)   # 2 GiB per worker
               .group_by("cat")
               .agg("sum:dur")
               .collect()                    # -> DataFrame
         )

         spilled = tv.auto_spill().group_by("cat").agg("count").collect()

Collect past the budget
-----------------------

``LazyFrame::collect`` of a streamed plan holds its result parts in memory
until they pass the memory budget. Every later part is written to one spill
file and read back through read-only mappings, so the resident set stays near
the budget plus one part. The returned frame has the same values, nulls and
types as a collect with no budget. A nested column (list, struct, map) goes to
the file too, with all the columns below it. What stays in memory is the distinct
values of a dictionary, a constant, and a nested column that has a constant,
repeated text, a column in chunks or one of picked rows below it. ``NO_SPILL_BUDGET`` never spills.

The spill file is unlinked as soon as it is created, so nothing stays in the
spill directory while the frame lives or after it is freed. The mappings keep
the data readable for as long as any column of the frame is alive.

``DFTRACER_UTILS_SPILL_DIR`` names the directories for every spill file: this
collect file, the run files of a spilling sort, group-by, join or window, and the
state of a plugin. Put ``:`` between two directories, as in ``PATH``:

.. code-block:: bash

   export DFTRACER_UTILS_SPILL_DIR=/l/ssd/$USER:/p/lustre1/$USER/tmp

They are used in that order, so put the fastest one first. When one is full, new
data goes to the next one, and the data that is there stays and is read from there.
A directory is full when the limit below is reached, when the disk has no space
left or when your quota is used up. It then comes last until the process holds no
spill files. A second directory on the same full disk does not help and is not
tried, but it is tried after a quota error. A directory that cannot be created or
written is passed over with one warning.

When the variable is unset or names no directory, these are used in the same way. The temp
folder of the job comes first (``FLUX_JOB_TMPDIR``, then
``TMPDIR`` unless it is just ``/tmp``), then the writable node-local disks, the one
with the most free space first, then the system temp directory. After them comes
``.dftracer-utils-spill`` in the working directory when that is on a parallel or
network file system, and ``~/.cache/dftracer-utils/spill`` is last, because a home
folder has a quota. A RAM-backed directory is never chosen, since
the spilled data would stay in memory.

With no usable directory the first spill fails. When all that is found is
RAM-backed, a sort, a join, a group-by and the result of a collect or of an operation on
a table stay in memory up to the hard limit instead. When the variable is set, only the
directories in it are used, and the error names each one and its cause.

A query stops before it fills a disk. By default a directory is full once 80% of
the space that was free on its disk when the process began to spill there is taken,
by this process or any other program, so a fifth of it stays free.
``DFTRACER_UTILS_SPILL_LIMIT`` sets another percentage, a size
such as ``500GB`` for all spill files of this process, or ``none``. A size is
one limit for all directories, so a query that reaches it fails at once. A returned
frame that spilled counts toward the limit until it is freed, so while you keep
it the next query has less room. With a file size limit (``ulimit -f``) the data
goes to more files, at most 64 for a returned frame, and a block that is larger
than the limit is an error.

A query fails when every directory is full. The error gives for each one the
reason (such as ``No space left on device`` or the limit), the free space and
what to do: free space there, or set the variable to a directory with more
space. It is the ``NoSpace`` condition in C++, ``DFTU_E_NO_SPACE`` in the C ABI
and ``DFTUtilsIOError`` in Python. The query removes its files, so it can run
again in the same process. A spill file that something else cut while a query
used it is an error too, never a result with rows missing.

Set the variable on a fast local disk. On an HPC node ``/tmp`` is often a
tmpfs held in RAM, so spilling there only moves the data from one part of
memory to another and gives no relief.

.. _process-budget:

Budget of a job and of the process
----------------------------------

A ``memory_budget`` that a program sets on a view, a plan or an index build bounds that job.
Parts that jobs share follow the budget of the process: ``DFTRACER_UTILS_MEM_BUDGET``, else about one third of available memory.
One such part is the writer of the index store.
It holds at most a quarter of that budget in writes that did not end, and never less than 16 MiB.
So a library caller that wants a small process sets both.

``--memory-budget`` of a command line tool sets both at once and wins over ``DFTRACER_UTILS_MEM_BUDGET``.
Below 64 MB it still bounds the job, and the process gets 64 MB.
With ``dftracer_view --no-spill`` it has no effect.

Operations on a frame in memory
-------------------------------

An operation on a ``DataFrame`` runs at once and has no budget setting of its own.
It follows the budget of the process: ``DFTRACER_UTILS_MEM_BUDGET``, else about one third of available memory.
The rows, their order and their types are the same as with no budget.

.. code-block:: bash

   export DFTRACER_UTILS_MEM_BUDGET=2GiB
   export DFTRACER_UTILS_SPILL_DIR=/local/scratch

These operations write to disk past the budget:

- ``join`` with each ``how``, ``asof``, ``interval`` and ``compare_agg`` run in memory while their index, their row lists and their result fit the budget.
  Past it they run again as the plan does, which writes its rows to disk.
- ``explode``, ``unnest``, ``unpivot`` and ``to_dummies`` make their result in pieces.
  The pieces past the budget go to a spill file like those of a ``collect``.
- ``group_by`` with at least one key writes its groups to disk when a sample of the rows shows that they pass the budget.
  A group-by of many rows with few groups stays in memory.
  When a few hundred rows or their groups already take more than a quarter of the budget, it goes to disk with no sample.
- A group-by or a ``reduce`` with no key goes to disk in the same way when it has an exact ``quantile`` or ``median``, a ``list_sorted``, a ``set_union``, or one of ``busy``, ``concurrency``, ``utilization`` and ``active``.
- ``sort_by`` and ``sort_by_multi`` sort on disk.

These stay in memory whatever the budget:

- The output of ``gap_fill``, and a nested column that a collect keeps in memory too, as `Collect past the budget`_ says.
- The list that a ``join`` with ``nest`` makes for one row.
- The output of one input row of an ``explode`` or ``unnest``, such as one list that is longer than the budget, until it is whole.
  Then it can go to disk.
- A ``group_by`` with ``col("v").arg_max()`` or ``col("v").arg_min()``, the position of a value in its group, or with a user-defined aggregate that must see the rows in turn.
  ``col("name").argmax(by)`` and ``col("name").argmin(by)`` follow the budget.
- A ``group_by`` that aggregates the result of a volatile user-defined function, because a sample would call the function again for some rows.
- ``pivot``, ``group_by_dynamic`` and a reduction with no key that has other aggregates only.

A sum or mean of floats that goes through disk adds the rows in other groups of rows, so its last digits can differ.

Which ops stream under a budget
-------------------------------

These rules cover a ``LazyFrame`` plan that runs under ``memory_budget``.

Window functions stream under a budget.
A chunk of the sorted input may end inside a partition, so a partition larger than the budget is fine for these:

- Running sum, product, min, max and forward fill.
- ``row_number``, ``rank``, ``dense_rank``, ``lag``, ``lead``, ``delta`` and ``rate``.
- Row frames of min, max, count, integer sum, quantile, distinct count and arg min and max.
- Float sums and means of row frames.
- ``sessionize``.

``ntile``, ``percent_rank``, ``cume_dist`` and frames over a whole partition (count, min, max, integer sum) are answered from per-partition figures.
The sort collects these figures while it reads its input.

That covers these functions of a group-by, with or without partition columns:

- ``cumsum``, ``cummax``, ``cummin``, ``cumcount`` and ``cumprod``.
- ``shift``, ``diff``, ``ffill`` and ``bfill``.
- ``rolling_*`` and ``rank``.
- ``head``, ``tail`` and ``nth``.

The simple cumulative functions are one native step.
They are ``cumsum``, ``cummax``, ``cummin``, ``cumprod``, ``cumcount``, ``shift``, ``diff`` and ``ffill`` over numeric columns.
The step is a hash pass in input order when their groups fit the budget.
Otherwise it is a spilled sort by group and back by row.

These frames stream too, from state carried across the cut:

- Row frames from the partition start: count, sum, mean, min, max, variance and standard deviation.
- Variance and standard deviation over a row frame.
- Collect over a row frame.
- ``first_value``, ``nth_value`` and ``last_value``.

``last_value`` and a float sum, mean or variance over a whole partition depend on the sorted order of the partition.
A window with more partitions than the figures table holds (an eighth of the budget) has no table.
For these, the sorted stream is written once to a spool (a quarter of the budget in memory, the rest on disk).
The figures of each partition are collected in sorted order.
The window then reads the spool and the figures back in step.
``nth_value`` holds back the ``n - 1`` rows before the row it reads, so a large ``n`` needs that many rows.

A row frame that ends at the partition end starts each partition from its figures.
It keeps at most the rows it reaches back.
A float sum or mean, a variance, a min or a max to the end needs the rows still ahead.
So the sorted spool is also read backwards once.
A column per function is written in the morsels of the rows and read back with them.

A float sum, a mean or a variance never takes a row out of its frame.
The frame joins the state of two groups of rows, so it keeps one state for each row it reaches.
A frame gives the same bits in memory, in chunks and from disk.

A min or max of a text column from the partition start to the row or a few rows after it carries its best value across the cut.
Row frames and running functions may share a window as long as each stays within the limits below.

Any other window needs its whole partition.
A partition larger than a quarter of the budget then goes to disk, and each function reads it from there.
These cases need a whole partition:

- A range frame that has a bound.
  How many rows a range holds is known only once they are read, and with equal order values it can hold the whole partition.
- A row frame whose rows, with the state kept for them, fill a quarter of the budget.
  The rows of all functions of the window count together.
- A quantile, distinct count, arg min or arg max from the partition start or to the partition end.
- Running functions that are mixed with ranks, ``lag``, ``lead``, ``delta``, ``rate`` or a frame the kernel answers from the rows around the cut.
  The same holds for running functions that read one column twice (a running sum and a running min of the same column).

Two functions have no answer from disk, so a window with one of them holds the partition in memory:

- A collect frame that is a range frame, has no bound on one side or reaches 1024 rows or more.
- A frame of a user-defined aggregate.

``nth_value`` holds back ``n - 1`` rows.
``cume_dist`` holds back the rows of one order value until the next value.
``compare_agg`` over plans whose column types are only known after they run reads the types off the first morsel.
So an empty side gets no ``delta_`` or ``pct_`` columns.

An op that makes more rows than it reads hands them on in morsels that fit a quarter of the budget.
These ops are:

- ``join``: a left morsel that matches many right rows, and the unmatched right rows of a right or outer join.
- ``explode``, ``unnest``, ``unpivot`` and ``to_dummies``.
- The results of ``take``, ``group_by_dynamic`` and a ``group_by`` with aggregates that name their own columns.

The rows of one long list, or the matches of one left row, can lie in several morsels.
One output row larger than that share still comes out whole.
``unpivot`` lists each slice of its input by value column, so the order of its rows follows the morsels.
With a budget the slices are smaller.
So the rows of one value column come out in input order but interleaved with the other columns differently.
A cross join keeps a right side that fits a quarter of the budget in memory and spools a larger one.
It joins the spooled side chunk by chunk against each slice of the left.
So the rows of one left slice come out by right chunk, not by left row.

A join whose right side passes the budget is split on the key into partitions on disk.
A partition that one key fills cannot be split.
So its right side is read in blocks that fit the budget, and the whole left partition is probed against each block:

- A left or outer join emits a left row that no block matched once, at the end.
- A semi join emits a matched left row once.
- An anti join emits the rows that no block matched.

A lookup join reads such a partition in blocks too.
It keeps, per key, only its first right row and whether the rows of the key differ.
Then it probes the left partition once.
It gives the error the in-memory join gives.
That per-key state (a row and the key text for each distinct key of the partition) is held in memory.

A nest join packs the keys of such a partition into groups that fit a block.
It joins one group per pass over the right side.
A left row leaves with its list in the pass of its key.
A left row with no match leaves at the end with an empty list.
The list of a row holds its key's right rows in right order, as in memory.
So one key whose rows pass the budget still makes one list that passes it.
Each probe takes as many left rows as the output share allows from what the last probes made.

``asof`` and ``interval`` stream under a budget.
Both plans are sorted by (``by`` keys, time) with the spilling sort and merged.
So the join holds only what the merge is on:

- For ``asof``, the right rows around the current left time (the first and last row of the latest run of equal times).
- For ``interval``, the ranges that are open at the current point.
  They are copied out of their morsels, so a long range does not keep a whole morsel.

The rows come out ordered by (``by``, time) with ties in input order, the order of the eager ops.
They come out in morsels of a quarter of the budget.
The pairs of one point that lies in more ranges than fit that share are cut into several morsels.
A plan with no budget runs under the automatic one.
When a plan's columns are only known after it runs (a ``pivot``, a ``to_dummies``), both plans are collected and the eager op runs.
When the open ranges pass a quarter of the budget, or when another query needs the memory, their rows go to disk.
So ``interval`` over ranges that all contain one point stays near the budget too, but it reads those rows again for each batch of points.

Some ops do not follow the budget.
The registry frame ops (``gap_fill``, and a window with no budget) take their input as one frame.
So the whole input and the whole result are in memory at once.

A frame op that has a native lazy op of the same name runs as that op, so it follows the budget.
Such ops are ``unique``, ``sort_by``, ``group_by``, ``join``, ``topk`` and the like.
So do ``filter`` by a mask column (``filter_mask``), ``sort_by_multi_per_col`` (``sort_by_multi``) and ``group_by_dynamic``.

A ``column_op`` runs one morsel at a time when its op gives each row from the same row of its operands.
These are arithmetic, comparison, ``cast``, and the string and date ops.
Under a budget, these also run one morsel at a time:

- ``cumsum``, ``cum_prod``, ``cummax`` and ``cummin`` of an integer column.
- ``forward_fill``, ``diff`` and ``shift`` (by 0 to 1024 rows) of a numeric column.

The running value or the last rows of the morsel before are carried over.
So the result is the op over the whole column, nulls and integer sums past the 64-bit type included.
The same ops over a float column need the whole column, because a float sum depends on its order.
So do ``rolling_*`` and any other sorting, ranking or reducing column op.
A ``with_column`` of a column takes the matching rows of the column one morsel at a time.

Any other registry frame op (``union``, ``concat``, ``gap_fill``) holds its input in memory up to a quarter of the budget.
It maps the rest from a spill file.
The mapped part costs memory only while the op reads it.
An op that needs one contiguous column (a sort, a rank, a running op) copies that column back into memory.
The op also makes its whole result in memory, so such an op holds one column and its whole result.

A ``group_by`` splits a spill part that is too large up to three times.
When a part is still too large, the values of an exact ``quantile`` or ``median`` are sorted on disk.
So are the start and end times of ``busy``, ``concurrency``, ``utilization`` and ``active``, and the items of ``list_sorted`` and ``set_union``.
So one group may keep more values, intervals or items than the budget, and so may a group-by with no key.
A part that fits in memory is never sorted.
It gives an out-of-memory error when the sort has no room either.
With a budget of a few MiB, the sort of a group of hundreds of MiB merges its runs in several passes.
Its files then take up to twice the space of the sorted values, times and items.
With other aggregates only, such a part stays in memory, and a group is never split.
The result of ``list_sorted`` and ``set_union`` for a group is as large as the group.
A part that was sorted on disk gives these columns from a mapped file, so they cost memory only while you read them.
The file goes away with the last column that uses it.
An eager ``group_by`` with keys then puts its groups in order, and that copies these columns to memory.
One ``list_sorted`` or typed ``set_union`` holds at most 2,147,483,647 items, and a longer one is an error that names the column and the group.
``distinct`` and ``pct`` keep a sketch of fixed size.
A ``group_by`` that spills finds equal keys by value, also when a key column has two types in two parts of the input.
It refuses two integers that round to one ``float64`` beside floats.
A ``distinct`` refuses each integer that no ``float64`` holds beside floats, and NaN beside text or JSON.
The error names the column. Cast it to one type, or raise the budget when the error says so.
A sort that spills compares a key column with two types in the one type that holds both, such as ``float64`` for integers and floats.
Text beside numbers is an error that names the column.
A sort keeps at least 64 KiB of rows in memory, also under a smaller budget.
A ``group_by`` with dyn aggregates finalizes each spill part under the dyn column names of all of them.
A plugin node gets the plan's budget, but the host can only ask it for bytes to give back.
It cannot make the node stay under the budget.

Hold a plugin to the budget
---------------------------

The same ceiling reaches a plugin's own state. A registered state
(``dftu_svc_agg``) is spilled by the host through its ``serialize`` pair.
A plugin's fold slice reserves its bytes through the memory service
(``DFTU_SVC_MEMORY``, ``Host::memory()``) instead:

- ``reserve`` opens a reservation in the pool of the plugin, which is named
  after it, so the reserved bytes show in the pool gauges. The slice calls
  ``try_grow`` as its state grows and ``shrink`` or ``release`` as it
  shrinks.
- ``try_grow`` that would pass the scan's budget, or the budget of the
  process, returns ``DFTU_E_NO_MEMORY`` with a message and leaves the
  reservation as it was; the step or merge that returns it fails the scan.
- A reclaimer set with ``set_reclaimer`` is called first, once, with the
  number of bytes missing. It frees what it can (writes a part out, compacts,
  drops a cache) and returns the bytes freed, and the grow then goes through
  when that made room. The reclaimer runs on the thread that called
  ``try_grow``, so it needs no lock of its own against the slice. It is also
  called after a step or a merge when another holder of the process budget
  asked for bytes and the plugin's pool was asked to give some back.
- The scan's budget is one budget for all the reservations of a plugin
  together.

A slice that reserves and sets no reclaimer is refused at the budget.

A provider's cursor and a plan node's cursor reserve the same way.
The host that a provider's ``scan`` or a node's ``open`` receives serves the memory service.
It charges the reservations to the pool of the plugin.
It runs a cursor's reclaimers between two of its ``next()`` calls when another holder of the process budget asked the pool for bytes. A reservation a cursor leaves when
it is destroyed is released and logged.

Check a footprint before you run
--------------------------------

``memory_budget_advice`` judges a required byte footprint against available
memory (auto-detected and cgroup-aware when you pass ``0`` or omit it). It
returns whether the footprint fits, the peak it expects, and how many nodes
would spread that peak under the available limit.

.. code-block:: python

   from dftracer.utils.runtime import memory_budget_advice

   advice = memory_budget_advice(required_bytes=40 * 1024**3)
   if not advice.fits:
       print(advice.warning)
       print("spread across", advice.suggested_nodes, "nodes")

The Python function returns a frozen ``MemoryBudgetAdvice``.
Its fields are:

- ``fits``: the peak is within the available memory.
- ``required_bytes``: what you passed.
- ``peak_bytes``: required times a peak factor.
- ``available_bytes``: what it judged against.
- ``suggested_nodes``: how many nodes would spread the peak.
- ``warning``: a ready message, empty when it fits.

Count your own allocations
--------------------------

``memory::Pool`` (in ``dftracer/utils/memory/pool.h``) is one node of the pool
tree that the budget counts. Open a child of ``memory::root_pool()`` with
``child(name, kind, limits)``. ``limits.bytes`` caps the **reservations** of the
pool and of the pools below it. It does not cap single allocations: blocks
that a ``PoolAllocator`` hands out are counted in ``live()`` and ``peak()``
but never refused.

So reserve first. ``try_reserve(bytes)`` returns a ``memory::Reservation``. It
is empty when this pool or a pool above it has no room, and then you skip the
work or wait. The reservation gives its bytes back when it is destroyed or when
you call ``release()``. It must not outlive its pool. Close each child handle
before its parent. When the pool table is full the handle is empty and
``status()`` says why.

.. code-block:: cpp

   #include <dftracer/utils/dstd/vector.h>
   #include <dftracer/utils/memory/allocator.h>
   #include <dftracer/utils/memory/pool.h>

   #include <cstdio>

   using namespace dftracer::utils;

   memory::PoolHandle handle = memory::root_pool().child(
       "my scan", memory::PoolKind::Scratch, {64ull * 1024 * 1024});
   if (!handle) return;  // handle.status() is the reason

   constexpr std::size_t N = 1'000'000;
   memory::Reservation room = handle->try_reserve(N * sizeof(int));
   if (!room) return;  // no room: skip the work or wait

   {
       dstd::PoolVector<int> values{memory::PoolAllocator<int>(*handle)};
       values.resize(N);
       std::printf("live=%zu\n", handle->live());  // at least 4 MB; peak() records it
   }
   room.release();
   // handle->live() is 0 again. handle->peak() is the largest live() a read saw.

What the budget counts
----------------------

The budget bounds the memory dftracer-utils tracks, not the resident memory of the whole process.
It counts the blocks of its own allocator, including the state of zlib-ng, zstd and libdeflate, and the bytes each scan, file and spill reserves.
It does not count the program and its libraries, the thread stacks, the partly used pages each thread's heap keeps, or the up to 64 MiB of freed pages the allocator keeps for reuse.
In our measurements an index build used up to about 60 MB more than a 256 MB budget, and up to about 160 MB more than a 128 MB budget.
DuckDB, Velox and Trino treat their memory limits the same way.

To hold the whole process under a hard limit, run it in a job or a cgroup with that limit, and set the budget well below it, for example at three quarters of the limit.

Two queries that need the last memory
-------------------------------------

A sort that finds no room under ``DFTRACER_UTILS_MEM_HARD_LIMIT`` and has nothing to spill waits about 5 seconds for the memory that other queries hold.
When none comes back, the query that holds the most is stopped, and the others go on.
The stopped query ends with ``MemoryError`` in Python and ``OutOfMemory`` in C++.
The message says ``stopped to free N bytes for another query``, or ``no memory for N bytes`` when the sort that waits holds the most itself.
A sort that holds less than 1 MiB stops no other query and gets the error itself.
A stream that you do not read cannot stop, so the sort that waits for it gets the error, after 20 seconds at most.
No other dataframe operation waits for the memory of other queries.

See also
--------

- :doc:`../../api/trace_viewer` for the viewer whose builder ``memory_budget`` tunes.
- :doc:`../scale/distributed-aggregation` to spread a job across ``suggested_nodes`` with the MPI
  binaries.
