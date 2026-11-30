:description: Narrow the scan with a duql predicate, accumulate mergeable aggregates and quantile sketches, and filter events with compiled duql in a plugin.

Aggregate, filter and sketch in a plugin
========================================

Let the host do the merging.
Name the key columns and the aggregates you want, feed each batch in, and the host merges the slices across workers and returns one table.
It also covers a coarse duql predicate, a quantile sketch and a per-event duql filter.

Before you begin
----------------

- A plugin fold that builds and loads. :doc:`plugin-basics` writes one.

Steps
-----

1. Push a coarse duql predicate down to prune index chunks.
2. Accumulate a keyed or scalar aggregate with ``DFTU_SVC_AGG``.
3. Register your own mergeable state when no aggregate op fits.
4. Add a quantile sketch for approximate percentiles.
5. Compile a duql filter and test it against events.

Coarse predicate pushdown (plan_duql)
-------------------------------------


A plugin can narrow the shared scan to the chunks that can possibly match, using
the same duql filter language the analytics use (see :doc:`../core/duql`). The
host uses the returned predicate to prune index chunks before the fold ever sees
them; it is a coarse filter, so a plugin still checks per event if it needs
exactness. Returning nothing scans everything.

.. tab-set::

   .. tab-item:: C++ (SDK)

      ``make_plugin`` reads the pushdown predicate from the plugin's ``"duql"``
      config value, so set it with ``--parg duql=...`` (see :doc:`plugin-basics`) or a config
      file. There is no separate ``Slice`` method for it.

      .. code-block:: bash

         dftracer_run --plugin ./p.so --parg duql='cat == "POSIX"' \
                      trace.pfw.gz

   .. tab-item:: C (raw ABI)

      Implement ``plan_duql`` to return any duql string (scan-lifetime storage),
      or NULL for no filter.

      .. code-block:: c

         static const char* plan_duql(void* self) {
             (void)self;
             return "cat == \"POSIX\"";
         }

Mergeable aggregation (DFTU_SVC_AGG)
------------------------------------


A host-owned accumulator is the usual way a plugin accumulates a result. It
wraps the dataframe engine's ``AggState``: you name the key columns to group by
and the aggregates to compute, then fold whole column batches into it. The host
merges same-named accumulators across all worker slices and finalizes each at
scan end to a dataframe (the key columns, then one column per aggregate),
returned under the accumulator name. Because the accumulator is write-only and
host-merged, ``merge`` stays empty and there is nothing to free.

This is the one accumulator surface: a keyed map is an accumulator **with** key
columns, and a scalar handle is one with **zero** key columns.

**The seam.** ``on_batch`` already hands each batch across as a
``dftu_dataframe``, so an accumulator that eats columns is fed straight from
it. There is no separate per-event callback to opt into.
The batch carries these columns:

- ``name``, ``cat``, ``pid``, ``tid``, ``ts``, ``dur`` and ``ph``.
- ``fhash`` / ``hhash`` when any event has one.
- One ``args.<key>`` column per arg key present.

When a plugin declares ``reads``, the batch holds only those columns (see :doc:`plugin-basics`).

**The spec.** One aggregate is a ``dftu_agg_col`` with these parts:

- An op code (a ``DFTU_AGG_*`` value of ``dftu_agg_op``).
- The ``value`` column read in each batch.
  It is NULL for ``DFTU_AGG_COUNT``, the group row count.
- The ``out`` result column name.
- A scalar ``param``.
- A second input column ``by``.

``param`` carries the
quantile for ``PCT``, k for ``TOPK`` / ``BOTTOMK`` / ``APPROX_TOPK`` /
``SAMPLE`` / ``DISTINCT``, and the endpoint-snap tolerance for the occupancy
ops. ``by`` carries the ordering column for ``ARGMAX`` / ``ARGMIN`` /
``LIST_SORTED`` / ``TOPK`` / ``BOTTOMK``, x for the co-moment ops, and dur for
the occupancy ops.

**The op table** (``dftracer/utils/dataframe/agg_op_codes.h``):

- Counting: ``COUNT`` (group rows), ``COUNT_VALID`` (non-null values of the
  value column), ``DISTINCT`` (approximate distinct count, a KMV sketch).
- Numeric: ``SUM``, ``SUMSQ``, ``MIN``, ``MAX``, ``MEAN``, ``VAR``, ``STD``,
  ``SKEW``, ``KURT``, ``BIT_OR``, ``PROD`` (Float64; 1 for a group with no
  present value).
- Positional: ``FIRST``, ``LAST``, ``ARGMAX`` / ``ARGMIN`` (the value at the
  row maximizing / minimizing ``by``).
- Distributional: ``PCT`` (a mergeable DDSketch quantile), ``HIST`` (the whole
  DDSketch histogram as a ``list<struct{lo, hi, count}>`` column).
- Collections: ``SET_UNION`` (distinct values, sorted and joined),
  ``LIST_SORTED`` (a ``list<string>`` ordered by ``by``), ``TOPK`` /
  ``BOTTOMK`` (bounded ``list<string>``), ``APPROX_TOPK`` (heavy hitters, a
  ``list<struct{value, count}>``), ``SAMPLE`` (a deterministic
  bottom-k-by-hash ``list<string>``).
- Co-moments over ``(x = by, y = value)``: ``CORR``, ``COVAR_POP`` /
  ``COVAR_SAMP``, ``REGR_SLOPE`` / ``REGR_INTERCEPT`` / ``REGR_R2``.
- Occupancy over ``(ts = value, dur = by)``: ``BUSY`` (interval-union length),
  ``CONCURRENCY``, ``UTILIZATION``, ``ACTIVE`` (peak overlap depth).

Keyed accumulator
~~~~~~~~~~~~~~~~~

Count events and total their duration per ``(pid, event-name)``:

.. tab-set::

   .. tab-item:: C++ (SDK)

      ``Host::agg`` takes the name, the key column names and the aggregates,
      and returns a non-owning ``Agg``; the ``agg::`` factories build each
      ``AggCol`` with exactly the fields its op uses, so a bad combination does
      not compile.

      .. code-block:: cpp

         dstd::Result<void> step(dataframe::FrameView b, Host h) {
             DFTRACER_UTILS_TRY(Agg edges,
                                h.agg("name_edges", {"pid", "name"},
                                      {agg::count("edges"),
                                       agg::sum("dur", "dur_sum")}));
             return edges.accumulate(b);
         }

   .. tab-item:: C (raw ABI)

      Fetch ``DFTU_SVC_AGG``, ``agg_new`` with the key names and the spec
      array, then ``agg_accumulate`` the batch. ``agg_new`` is get-or-create,
      so calling it every batch is the normal shape.

      .. code-block:: c

         static dftu_status on_batch(dftu_ctx* ctx, void* slice,
                                     const dftu_dataframe* df,
                                     const dftu_plugin_host* host) {
             (void)slice;
             const dftu_svc_agg* agg =
                 (const dftu_svc_agg*)host->get_service(host->h, DFTU_SVC_AGG);
             static const char* const keys[2] = {"pid", "name"};
             static const dftu_agg_col specs[2] = {
                 {DFTU_AGG_COUNT, NULL, "edges", 0.0, NULL},
                 {DFTU_AGG_SUM, "dur", "dur_sum", 0.0, NULL}};
             dftu_agg* a = NULL;
             dftu_status st;
             if (!agg || !agg->agg_new)
                 return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no aggregation service");
             st = agg->agg_new(ctx, host->h, "name_edges", keys, 2, specs, 2, &a);
             if (st < 0) return st;
             return agg->agg_accumulate(ctx, host->h, a, df);
         }

A batch missing any referenced key or value column is skipped whole rather than
folded under a partial key.

Scalar accumulator
~~~~~~~~~~~~~~~~~~

Pass zero key columns and the whole scan is one group, which is the AggState
form of a scalar handle:

.. code-block:: c

   static const dftu_agg_col specs[3] = {
       {DFTU_AGG_COUNT, NULL, "count", 0.0, NULL},
       {DFTU_AGG_PCT, "dur", "p50", 0.5, NULL},
       {DFTU_AGG_MAX, "dur", "max", 0.0, NULL}};
   dftu_agg* a = NULL;
   dftu_status st = agg->agg_new(ctx, host->h, "com.example.dur_stats", NULL, 0,
                                 specs, 3, &a);

Reading another plugin's result
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``agg_result(name)`` returns the cross-worker-merged, finalized result of any
plugin's accumulator as a new owned dataframe (free it with
``dftu_dataframe_free``; the SDK's ``Host::agg_result`` returns an
``OwnedDataFrame`` that does it for you). Call it at ``on_finalize``. Name the
accumulator in the reading plugin's ``consumes`` (see :doc:`inter-plugin-comms`).
The host orders
the fold so every producer of a consumed name finalizes first.
It refuses to
run at all if no loaded plugin provides it. There is no manual ordering to get
right.

.. code-block:: c

   dftu_dataframe* res = NULL;
   dftu_status st = agg->agg_result(ctx, host->h, "com.example.dur_stats", &res);
   if (st >= 0 && res) { /* read columns, then: */ dftu_dataframe_free(res); }

Reading the columns of that frame needs the dataframe C ABI
(``dftracer/utils/dataframe/c_api.h``), the one part of the plugin surface that
links the engine rather than headers alone. ``examples/plugins/dur_stats_producer.c``
and ``dur_stats_consumer.c`` are the pair end to end.

Your own mergeable state (register_state)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When no op in the table fits (a graph, a session tracker, a custom sketch),
register a state **type** instead of writing the fold by hand. The host then
drives it exactly like an accumulator: one instance per worker slice,
``update`` per batch, ``merge`` at the fan-in, ``finalize`` once, and the
result published under the state's name for ``agg_result`` and
``Plugins::run``. Register from the factory (the build phase); by run time
the registry is settled.

.. tab-set::

   .. tab-item:: C++ (SDK)

      .. code-block:: cpp

         struct Graph {
             void update(dataframe::FrameView batch);
             void merge(Graph& other);
             dstd::Result<OwnedDataFrame> finalize();  // or a dstd::String of bytes
             std::uint64_t bytes() const;              // optional: the budget measure
             dstd::String serialize() const;           // optional pair: spill
             static Graph* deserialize(dstd::StringView);
         };

         DFTU_PLUGIN("me", "1.0",
                     [](PluginBuilder& p, const Config& config)
                         -> dstd::Result<void> {
                         (void)config;
                         p.state<Graph>("me.graph");
                         return {};
                     })

      ``state<T>`` reads ``update``, ``merge`` and ``finalize`` off ``T``, and
      takes ``bytes`` and the ``serialize`` pair only when ``T`` provides them.
      A plugin may have a fold and several states; the ``PluginBuilder`` the
      ``DFTU_PLUGIN`` body receives is the builder for all of them
      (``fold<Slice>()``, ``state<T>(name)``, ``op(spec)``), and an error the
      body returns fails the load.

   .. tab-item:: C (raw ABI)

      Fill a ``dftu_state_desc`` (``init`` / ``update`` / ``merge`` /
      ``finalize`` / ``destroy``, optional ``bytes`` and a ``serialize`` /
      ``deserialize`` pair) and call ``agg->register_state(ctx, h->h, &desc,
      self)`` from the factory. Every state callback takes the ``dftu_ctx*``
      first and returns a ``dftu_status``; an error from ``update``, ``merge``
      or ``finalize`` fails the scan with the plugin's message.

A state that declares ``bytes`` is measured against the scan's memory budget;
one that also has the ``serialize`` pair is spilled to sorted runs past it and
merged back at finalize. A state with ``bytes`` but no pair is refused a
spill, once, out loud (``state_spill_refused``), and kept whole.

Quantile sketches (DFTU_SVC_SKETCH)
-----------------------------------


A plugin-owned DDSketch accumulates values and reports mergeable quantiles
(``Quantiles``: ``count``, ``min``, ``max``, ``mean``, ``p50``, ``p90``,
``p95``, ``p99``). Unlike a map, the plugin owns the handle and merges it itself
across slices.

.. tab-set::

   .. tab-item:: C++ (SDK)

      ``Host::make_sketch()`` returns an RAII ``Sketch`` that frees itself.
      Keep one per slice, ``add`` during ``step``, ``merge`` in ``merge``, read
      ``result`` at ``finalize``.

      .. code-block:: cpp

         #include <dftracer/utils/dstd/optional.h>

         struct Durations {
             dstd::Optional<Sketch> sk;     // built lazily from the first Host
             explicit Durations(const Config&) {}
             void step(const Batch& b, Host h) {
                 if (!sk) sk.emplace(h);    // Sketch{h}
                 for (const Event& e : b)
                     if (e.has_dur()) sk->add(double(e.dur()));
             }
             void merge(Durations& o) { if (sk && o.sk) sk->merge(*o.sk); }
             void finalize(Host) {
                 if (sk) { Quantiles q = sk->result(); (void)q; }
             }
         };

   .. tab-item:: C (raw ABI)

      .. code-block:: c

         const dftu_svc_sketch* sk =
             (const dftu_svc_sketch*)host->get_service(host->h, DFTU_SVC_SKETCH);
         dftu_sketch* s = sk->sketch_create(host->h);
         sk->sketch_add(host->h, s, (double)e->dur, 1.0);
         /* sk->sketch_merge(host->h, into, other) in merge */
         dftu_quantiles q = sk->sketch_result(host->h, s);
         sk->sketch_free(host->h, s);   /* plugin owns it */

For a per-key quantile table instead of one global sketch, use an accumulator
with key columns and a ``DFTU_AGG_PCT`` (or ``DFTU_AGG_HIST``) aggregate from
"Mergeable aggregation" above.

duql filters against events (DFTU_SVC_DUQL)
-------------------------------------------


Beyond coarse pushdown above, a plugin can compile a query once and test
it against individual events. The compiled ``dftu_duql`` is valid for the whole
scan; do not free it.

.. tab-set::

   .. tab-item:: C++ (SDK)

      ``Host::compile`` accepts either a raw duql string or an expression built
      with the ergonomic ``F`` / ``Field`` builder. The SDK re-exports the
      builder into ``dftracer::utils::plugins``, so ``plugin.h`` is the only include and no
      ``duql::`` qualifier is needed; the host parses the rendered string, so
      the plugin still links nothing from the duql library.

      .. code-block:: cpp

         struct Filtered {
             Query q;
             explicit Filtered(const Config&) {}
             dstd::Result<void> step(dataframe::FrameView b, Host h) {
                 if (!q) {
                     DFTRACER_UTILS_TRY(q, h.compile(F("dur") > 1000));
                     // Equivalent: h.compile("dur > 1000");
                 }
                 for (std::int64_t row = 0; row < b.row_count(); ++row)
                     if (q.matches(b, row)) { /* ... */ }
                 return {};
             }
             void merge(Filtered&) {}
             void finalize(Host) {}
         };

   .. tab-item:: C (raw ABI)

      .. code-block:: c

         const dftu_svc_duql* Q =
             (const dftu_svc_duql*)host->get_service(host->h, DFTU_SVC_DUQL);
         dftu_duql* q = NULL;
         dftu_status st = Q->duql_compile(ctx, host->h, "dur > 1000", 10, &q);
         if (st >= 0 && Q->duql_matches(host->h, q, df, row)) { /* ... */ }

What's next
-----------

- :doc:`plugin-results` reads the tables these accumulators produce.
- :doc:`inter-plugin-comms` lets another plugin read an accumulator by name.
- :doc:`plugin-async-io` does file and network work from a plugin.
- :doc:`../core/duql` describes the filter language.
