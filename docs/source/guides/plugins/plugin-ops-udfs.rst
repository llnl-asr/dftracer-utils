:description: Register an op, a scalar UDF or a user-defined aggregate from a plugin so duql, Python and C++ can call it by name.

Register ops, UDFs and aggregates from a plugin
===============================================

Add a function to the engine from a plugin.
An op is a named column function, a UDF is a scalar function that duql calls by name, and a UDAF keeps one state per group.
Once registered, each one is reachable from duql, Python, C and C++.

Before you begin
----------------

- A plugin that builds and loads. :doc:`plugin-basics` writes one.

Steps
-----

1. Register an op for an aggregate over one column.
2. Register a scalar UDF that duql calls by name.
3. Register a UDAF for a per-group state, and use it as a window function.

Names and registries
--------------------

A plugin is not only a fold over the scan.
Three registries let it add to the engine itself.
Each is name-keyed and process-wide.
Each refuses a duplicate name and the host's own namespaces.
Bare names and ``dftu.`` are the host's, and a plugin's names are ``<plugin>.<name>``.
Register from the factory, because by run time the registries are settled.
A format or a sink is the one exception, because it may take the plugin's own bare name.

**An op** (``DFTU_SVC_OPS``). The same registry the engine's built-ins live in.
A ``dftu_op_desc`` is a name, a packed signature (``DFTU_OP_SIG(SERIES, SERIES, NONE, NONE)`` for ``series -> series``) and a function pointer.
Once registered it is reachable from anywhere:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Caller
     - Entry point
   * - Another plugin
     - ``run`` / ``run_frame`` / ``run_aggregate`` / ``run_lazy``
   * - C
     - ``dftu_op_run``
   * - Python
     - ``op_run``
   * - A ``LazyFrame`` plan
     - ``dftu_lazyframe_op``

The same service runs any built-in on handles the
plugin already holds (``Host::run_op("dftu.hash.fnv1a", {column})``).
So a plugin does not link the dataframe ABI to use the engine.
A plugin that reads or
builds a column's buffers does link the dataframe library.
The process must hold exactly one copy of it, the one the host runs on, because the host frees
the column.

The SDK registers one op shape, an aggregate over one borrowed
column returning an int64 (``OpSpec::series_i64``).
Any other signature token
needs the ``dftu_op_desc`` form of the C ABI, which the same registry takes.

.. code-block:: cpp

   // The op body: a borrowed column in, one int64 aggregate out.
   std::int64_t row_count(const dataframe::ColumnView& v);

   DFTU_PLUGIN("me", "1.0",
               [](PluginBuilder& p, const Config& config)
                   -> dstd::Result<void> {
                   (void)config;
                   p.op(OpSpec::series_i64<&row_count>("me.row_count"));
                   p.fold<MySlice>();   // the fold or state that runs it
                   return {};
               })

**A scalar UDF** (``dftu_svc_ops::register_udf``). A function that duql
calls by name, such as ``to_ms(dur)`` or ``is_slow(dur, 1000)``, in a ``derive``,
``select``, ``where``, join key or any other expression.
Unlike an op, its name
is the duql name as the query spells it, with no ``<plugin>.`` prefix.
A name
that a built-in function or another UDF holds fails the load with a message.

A ``dftu_udf_desc`` (``dataframe/c_api_udf.h``) has the name, the argument
counts ``min_args`` and ``max_args``, flags and three callbacks:

- ``bind`` runs once per call site with the argument types (``dftu_type_info``).
  For each argument the query writes as a constant, it also gets its ``dftu_scalar``.
  It picks the result type and may keep state in ``bound``.
- ``exec`` runs on one batch.
  The input is the argument columns, borrowed, and the row count.
  The output is one new column of that many rows and the bound type.
  It never runs per row.
- ``free_bound`` releases ``bound``.

A UDF takes and gives Bool, the integer and float types, String and Binary.
Bool columns are bit-packed, one bit per row, least significant bit first.

The registration serves every surface.
Python calls the UDF as
``dft.udf["to_ms"](dft.col("dur"))`` or ``dft.call("to_ms", dft.col("dur"))``,
C++ as ``dataframe::udf("to_ms")->operator()(col(0))``, and ``dftu_op_find("to_ms")``
finds a record of it in the op registry.
That record has no function to run.
The UDF runs through duql and expressions, which bind it.

``exec`` may run on several batches at once, so it reads ``bound`` and writes
only what it owns.
By default the UDF is deterministic and a row with a null
argument gives a null result.
The host nulls those rows after ``exec``, which
may compute anything for them.

``DFTU_FN_NULL_AWARE`` passes the columns as they
are and keeps the result's validity.
``DFTU_FN_VOLATILE`` marks a result that
can differ for the same arguments.
The flag is advisory.
The SDK spells the same
two flags ``pl::UdfFlag::NullAware`` and ``pl::UdfFlag::Volatile``.
They are declared in
the ``FLAGS`` of a class you name or returned from ``bind``.

A UDF call is never
folded to a constant either way.
A ``lookup`` side that calls a UDF is not
stored in the lookup cache.
A ``bind`` that fails owns its own cleanup.
The host ignores ``*bound`` and calls ``free_bound`` only for a ``bind`` that succeeded.

A long ``exec`` polls once per few thousand rows, with ``dftu_check`` in C or
``UdfBatch::check()`` in C++, and returns the error it reports.
A cancelled
query, such as one past a deadline, then stops within one batch.
A UDF that
never polls delays the stop until its batch is done.
An error status with a
message from ``exec`` fails the query with that message.

duql has no join predicate, so a UDF joins as a key function.
A Bool UDF joins as
a key too: ``lookup flags on is_slow(dur, 1000) == slow``.

.. code-block:: cpp

   struct ToMs {                                  // plugins/plugin/udf.h
       dataframe::TypeId type;
       static dstd::Result<dstd::UniquePtr<ToMs>> bind(pl::UdfBind& bind);
       dstd::Result<dataframe::Column> exec(pl::UdfBatch& batch) const;
   };
   return plugin(ctx, h, config).udf<ToMs>("to_ms").build(out);

``examples/plugins/duration_udfs.cpp`` is a full plugin with two UDFs.

**A UDF in the same process.** Code that is not a plugin registers the same class with ``dataframe::make_udf<T>()`` (``dataframe/udf.h``).

- ``T`` is the class a plugin passes to ``PluginBuilder::udf``, plus a static ``NAME`` and optional ``MIN_ARGS``, ``MAX_ARGS`` and ``FLAGS``.
- Both paths build the ``dftu_udf_desc`` through one adapter.
- The result is a ``dstd::Result<dataframe::Udf>``.
- A clash with a built-in function, another UDF or an op is an error with a message.

.. code-block:: cpp

   struct PlusOne {
       static constexpr const char* NAME = "plus_one";
       static dstd::Result<dstd::UniquePtr<PlusOne>> bind(dataframe::UdfBind&);
       dstd::Result<dataframe::Column> exec(dataframe::UdfBatch&) const;
   };
   auto plus_one = dataframe::make_udf<PlusOne>();   // owns the registration
   Expr e = (*plus_one)(col(0));                     // Udf is callable

The ``Udf`` that ``make_udf`` returns owns the registration.
When it is
destroyed the name leaves the registry, so a later lookup, query or
``dftu_op_find`` finds nothing.
A plan or expression that took the UDF before
keeps it and runs.
A ``Udf`` is move only, and moving it keeps one
registration.
``dataframe::udf(name)`` gives a ``Udf`` that only looks the name
up, so destroying it never unregisters.
It fails with NotFound for an unknown name.

**A user-defined aggregate** (``dftu_svc_ops::register_udaf``). A function
that keeps one state per group, such as ``p95(dur)``.
Its name follows the
rules of a UDF name.
A name that a built-in function or aggregate, an op, a
UDF or another aggregate holds fails the load with a message.

A ``dftu_udaf_desc`` (``dataframe/c_api_udaf.h``) has the name, the argument
counts, flags, ``state_size`` and ``state_align``, and the callbacks.
The host
owns the memory of every state, in blocks that never move while the table
grows.
The callbacks are:

- ``bind`` runs for a group-by and again for each state set the host
  builds apart from the first, such as a partial fed on another thread or states read back
  from a spill.
- ``init`` makes new states ready.
- ``update`` feeds a batch of rows to the states of their groups (``states[i]`` is the state of row ``i``).
- ``combine`` merges states.
- ``finalize`` gives one result row per state.
- ``free_bound`` releases ``bound``, after the last state.

The callbacks other than ``bind`` and ``free_bound`` run over arrays and columns,
never row by row.

Without ``DFTU_AGG_NULL_AWARE`` the host passes a NULL state pointer for a row
where any argument is null, so ``update`` skips it.
With the flag the plugin
sees every row (``pl::UdafFlag::NullAware`` in the SDK).

``DFTU_AGG_STATE_POD``
marks a state that is plain bytes.
The host zero-fills it, and may copy it to
spill or move it.
So it needs no ``destroy``, ``serialize`` or ``deserialize``.
In the SDK the adapter adds that flag itself, from the state type.

Any other state needs all three.
``destroy`` runs on every state that ``init`` made.
``serialize`` writes a state as bytes for a spill or a merge across processes.
It has a two-call size query, where a NULL ``out``, or a ``cap`` that is too small, only sets ``*size``.
A UDAF with neither a POD state nor the serialize pair
fails the load.

Under a hard memory limit, the host asks for room for the reported ``*size`` before the second call.
When there is no room, the query ends with an error.
The C++ adapter builds the whole string in both calls, before the host knows its size.
So keep a serialized state no larger than the state itself: a small state that writes a much larger string can end the process at the limit.

``DFTU_AGG_PARALLEL_SAFE`` lets the host feed several state sets on different threads and merge them with ``combine``.
One set is never used by two threads at once.

Without the flag no callback of the UDAF runs on two threads at once.
That covers these callbacks:

- ``bind``, ``init`` and ``update``
- ``combine`` and ``finalize``
- ``destroy`` and ``free_bound``
- ``serialize`` and ``deserialize``

So a group-by with such a UDAF runs on one state set.

``DFTU_AGG_HAS_RETRACT`` needs
``retract`` and ``value`` for a sliding window.

A UDAF is also a window function.
A ``window`` block of duql calls it with
``over`` (``usum(x) over 10 rows``, ``usum(x) over 5s``).
The C ABI runs it
as ``DFTU_WINDOW_FRAME_UDAF`` with ``udaf``, ``args`` and ``arg_count`` in the
frame of a ``dftu_window_spec``.

With ``DFTU_AGG_HAS_RETRACT`` the host slides the frame.
It cuts a partition into slices of at least 1024 rows wherever the
frame is no longer than the slice so far.
A running frame stays one slice.
The host keeps one state per slice and moves every slice one row per step.
These calls follow:

- ``update`` takes the rows that join the frames of all slices in one call.
- ``retract`` takes the rows that leave them in one call, with the same null pointers as ``update``.
- ``value`` gives the result of each frame.

A row costs O(1) rows of ``update``
and ``retract`` and one ``value`` call, whatever the frame size.

A UDAF without
them is merged from a tree.
The host feeds each row to a state of its own with ``update``.
It merges the states of two neighbors into a state of the next level
with ``combine``.
It gives each frame a fresh state.
``combine`` merges the O(log w) tree states tiling the frame into that state, from left to right.
So ``combine`` must keep the order of the rows if the result depends on it.
A ``combine`` leaves its ``from`` state unchanged, because a tree state feeds
many frames.
``finalize`` gives the results of a chunk of frames at once.

A frame of at most 8 rows of a ``ROWS`` frame is not worth a tree.
Each such frame gets a state of its own, fed its rows by ``update``.
The tree holds about two
states per row of a partition.
So a state that grows with its rows (a list of
values) holds O(n log n) values of it.

A frame with no fed row, or fewer than the
``min_count`` the query sets, gives null without calling ``value``.
A ``window`` entry with no ``over`` runs the UDAF over each whole partition as ``group``
does.
A window over a stream is cut at partition boundaries, as for the
built-in frame functions that need the whole partition.

``DataFrame::group_by``, ``LazyFrame::group_by`` and ``group_by_dynamic`` run a UDAF as a ``GroupAgg``.
The fields of the ``GroupAgg`` are:

- ``op = Agg::Udaf``
- ``fn`` is the registered name
- ``column`` is the first argument
- ``args`` are the others

Other ways to call a UDAF:

- The C ABI does the same.
  An ``op`` name of ``dftu_dataframe_group_by`` that no built-in aggregate has resolves to the registered UDAF of that name, with ``column`` as its one argument.
- A duql ``group`` or ``agg`` block calls a UDAF by name, as ``n = usum(size)`` (see :ref:`duql-plugin-udafs`).
- A duql ``window`` block runs a UDAF over a frame, as described above.

The argument types are fixed by the first batch, and a later batch with another type fails.
A group-by that spills writes each group state with ``serialize`` and merges the runs with ``combine``.

Python calls a UDAF from ``group_by(...).agg``.
``dft.udaf`` is the read-only registry, like ``dft.udf``.

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Item
     - Rule
   * - ``dft.udaf["p95"]``
     - A ``Udaf`` with ``name``, ``min_args``, ``max_args`` and ``flags``.
       An unknown name raises ``KeyError``.
   * - Calling it with column expressions
     - Gives an ``Agg`` that takes ``.alias(...)`` or a keyword name.
       The output column is ``<name>_<column>`` by default.
   * - Each argument
     - A column or a computed value, such as ``dft.col("dur") / 1000``.
   * - A wrong argument count
     - Raises ``TypeError``.
   * - A failure in the UDAF
     - Raises ``ValueError``.
   * - ``LazyFrame.group_by``
     - Takes the same ``Agg``.
   * - ``group_by_dynamic`` (lazy and eager)
     - Takes the same ``Agg``.
       Its arguments must be bare columns, or it raises ``ValueError``.

The group-by finds the UDAF by name when it runs, so the plugin must still be loaded then.

.. code-block:: python

   df.group_by("pid").agg(dft.udaf["p95"](dft.col("dur")).alias("dur_p95"))

.. code-block:: cpp

   struct P95 {                                   // plugins/plugin/udaf.h
       struct State { Sketch sketch; };           // not trivially copyable
       static dstd::Result<dstd::UniquePtr<P95>> bind(pl::UdfBind& bind);
       dstd::Result<void> update(pl::UdafStateSet<State>& states,
                                 const pl::UdfBatch& batch) const;
       dstd::Result<void> combine(State& into, const State& from) const;
       dstd::Result<dataframe::Column> finalize(
           pl::UdafStateSet<State>& states) const;
       void serialize(const State& state, dstd::String& out) const;
       dstd::Result<void> deserialize(State& state, dstd::StringView in) const;
   };
   return plugin(ctx, h, config).udaf<P95>("p95").build(out);

A ``State`` that is trivially copyable is a POD state and needs no
``serialize`` pair. Code that is not a plugin registers the same class, plus a
static ``NAME``, with ``dataframe::make_udaf<A>()`` (``dataframe/udaf.h``);
the ``dataframe::Udaf`` it returns owns the registration, as ``Udf`` does, and
``dataframe::udaf(name)`` only looks a name up.

What's next
-----------

- :doc:`plugin-sources-nodes` registers a source and a plan node.
- :doc:`plugin-aggregation` uses host-owned accumulators when no custom function is needed.
- :doc:`../core/duql` shows how a query calls a UDF or UDAF.
- :doc:`../../cpp_api/plugins` lists the host services behind each accessor.
