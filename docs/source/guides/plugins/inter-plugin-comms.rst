:description: Have plugins share data within one scan by publishing and consuming batch-scoped ports.

How to communicate between plugins
====================================

.. admonition:: Goal
   :class: goal

   Have one plugin publish a value during a batch and another plugin
   consume it, within the one shared scan ``--plugin a --plugin b`` already
   runs. See :doc:`plugin-basics` for the plugin model this builds on.

**Ports** (``DFTU_SVC_PORTS``) are the one mechanism: a producer publishes a
value during a batch and a consumer reads it back in the same batch. A port is
a name, and the two ends are wired by naming the same one. The ``dftu.``
prefix is reserved for the host; a port that ever needs a version carries it
in the name.

Ports: publish and consume
----------------------------

A port is a batch-scoped slot, identified by its name, that resets between
batches. A producer writes to it during the batch fold; a
consumer reads it back during the same batch.

.. tab-set::

   .. tab-item:: C++ (SDK)

      The ``Host`` wrapper (``dftracer/utils/plugins/plugin.h``) exposes ports
      as a typed pair, ``publish_port<T>``/``consume_port<T>``, built once from
      a port name and used every batch through ``send``/``recv``:

      .. code-block:: cpp

         template <class T> OutPort<T> publish_port(dstd::CStringView cap_id) const;
         template <class T> InPort<T> consume_port(dstd::CStringView cap_id) const;

         // OutPort<T>: void send(const T& v) const;
         // InPort<T>:  dstd::Optional<T> recv() const;

      ``T`` must be trivially copyable; the host copies ``sizeof(T)`` bytes per
      publish. A producer built with ``dftracer::utils::plugins::make_plugin<Slice>``
      publishes from its ``step`` and names the port in a static ``provides()``:

      .. code-block:: cpp

         #include <dftracer/utils/plugins/plugin.h>

         constexpr const char* PORT_CAP = "com.example.perbatch";

         struct ProducerSlice {
             static auto provides() {
                 return std::array<const char*, 1>{PORT_CAP};
             }

             explicit ProducerSlice(const dftracer::utils::plugins::Config&) {}
             void step(dataframe::FrameView b, dftracer::utils::plugins::Host h) {
                 std::uint64_t with_dur = 0;
                 if (const auto dur = b.column("dur")) {
                     for (std::int64_t row = 0; row < b.row_count(); ++row)
                         if (!dur->is_null(row)) ++with_dur;
                 }
                 h.publish_port<std::uint64_t>(PORT_CAP).send(with_dur);
             }
             void merge(ProducerSlice&) {}
             void finalize(dftracer::utils::plugins::Host) {}
         };

      A consumer reads it back with the same port name, named in its own
      static ``consumes()`` so the host runs the producer first:

      .. code-block:: cpp

         struct ConsumerSlice {
             static auto consumes() {
                 return std::array<const char*, 1>{PORT_CAP};
             }

             explicit ConsumerSlice(const dftracer::utils::plugins::Config&) {}
             void step(dataframe::FrameView, dftracer::utils::plugins::Host h) {
                 if (auto with_dur = h.consume_port<std::uint64_t>(PORT_CAP).recv()) {
                     // ... use *with_dur for this batch
                 }
             }
             void merge(ConsumerSlice&) {}
             void finalize(dftracer::utils::plugins::Host) {}
         };

   .. tab-item:: C (raw ABI)

      A plugin fetches the raw port channel from the host through
      ``host->get_service(host->h, DFTU_SVC_PORTS)``:

      .. code-block:: c

         typedef struct dftu_svc_ports {
             uint64_t (*port_key)(void* h, const char* cap_id);
             void (*publish)(void* h, uint64_t key, const void* data, uint32_t len);
             const void* (*consume)(void* h, uint64_t key, uint32_t* out_len);
         } dftu_svc_ports;

      ``port_key`` interns a port name once (cache the returned
      ``uint64_t``); ``publish`` copies ``len`` bytes into the batch-scoped
      slot; ``consume`` returns a borrowed pointer valid only until the
      current ``on_batch`` returns (NULL if nothing was published this batch).
      A producer's ``on_batch`` reads the ``ph`` column to mirror
      ``Event::has_dur()`` (a duration means ``phase() == Complete``):

      .. code-block:: c

         static dftu_status on_batch(dftu_ctx* ctx, void* slice,
                                     const dftu_dataframe* df,
                                     const dftu_plugin_host* host) {
             MyState* s = (MyState*)slice;
             const dftu_svc_ports* ports =
                 (const dftu_svc_ports*)host->get_service(host->h, DFTU_SVC_PORTS);
             (void)ctx;
             if (!s->port_key) s->port_key = ports->port_key(host->h, "com.example.perbatch");

             int64_t n = dftu_dataframe_num_rows(df);
             dftu_series* ph_col = dftu_dataframe_column(df, "ph");
             const int64_t* ph = (ph_col && dftu_series_type(ph_col) == DFTU_TYPE_INT64)
                 ? (const int64_t*)dftu_series_data(ph_col) : NULL;
             uint64_t with_dur = 0;
             int64_t i;
             if (ph)
                 for (i = 0; i < n; ++i)
                     if (ph[i] == DFTU_PH_COMPLETE) ++with_dur;
             if (ph_col) dftu_series_free(ph_col);
             ports->publish(host->h, s->port_key, &with_dur, sizeof(with_dur));
             return DFTU_OK;  /* synchronous */
         }

      and a consumer reads it back with the same key:

      .. code-block:: c

         static dftu_status on_batch(dftu_ctx* ctx, void* slice,
                                     const dftu_dataframe* df,
                                     const dftu_plugin_host* host) {
             MyState* s = (MyState*)slice;
             const dftu_svc_ports* ports =
                 (const dftu_svc_ports*)host->get_service(host->h, DFTU_SVC_PORTS);
             (void)ctx;
             if (!s->port_key) s->port_key = ports->port_key(host->h, "com.example.perbatch");

             (void)df;
             uint32_t len = 0;
             const void* v = ports->consume(host->h, s->port_key, &len);
             if (v && len == sizeof(uint64_t)) {
                 uint64_t with_dur; memcpy(&with_dur, v, sizeof(with_dur));
                 /* ... use with_dur for this batch */
             }
             return DFTU_OK;
         }

   .. tab-item:: Python (JIT)

      A ``@jit.plugin`` class declares a port with ``jit.publish`` or
      ``jit.consume(Producer.sig)`` and reads or writes it inside ``@jit.each_event``.
      A JIT plugin and a C++ or C plugin can sit on either end of a port.
      :doc:`jit-plugins` has the Producer and Consumer example, the wire widths and the
      errors for a wrong access.

The ordering rule
-------------------

A consumer sees nothing published whenever the producer has not published for the current batch.
That is an empty ``dstd::Optional`` in C++, NULL in C and ``0`` in JIT.
The most common cause is a producer that runs after the consumer.

Name the port in the
consumer's ``consumes`` and the producer's ``provides``.
Each is a single NULL-terminated name array per plugin, in one namespace shared with accumulator
names (see :doc:`plugin-aggregation`).
The host orders the fold from that
declaration and runs every provider of a consumed name first.
It refuses to
run the set at all if no loaded plugin provides it.
There is no ``--plugin``
flag order to get right.

A value published in one batch does not carry over to the next: the host
clears every port between batches, so a consumer sees nothing published until
that batch's producer publishes again.

In C++, ``recv()`` copies the published bytes into the returned
``dstd::Optional<T>``, so the result is safe to keep past the current
``on_batch``/``step`` call without any manual copying. In C, ``consume``
returns a pointer that is only valid until ``on_batch`` returns; copy it out
if you need it longer.

Rewriting the batch for the plugins after you
-----------------------------------------------

A port carries a value beside the batch. To change the batch itself, so
that every plugin after yours reads your rows instead of the scanned ones,
give the plugin a ``transform`` in place of ``on_batch``:

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         struct Sessionize {
             explicit Sessionize(const Config&) {}
             // The rewritten batch (the host frees it), or an empty frame for
             // "unchanged". Takes the place of step().
             dstd::Result<OwnedDataFrame> transform(dataframe::FrameView df,
                                                    Host h);
             void merge(Sessionize&) {}
             void finalize(Host) {}
             static auto provides() { return std::array{"sessions.batch"}; }
         };

   .. tab-item:: C

      .. code-block:: c

         /* dftu_status (ctx, slice, df, host, dftu_dataframe** out); NULL in *out
            means "unchanged" */
         g_plugin.transform = sessionize;

The rewrite may drop rows, add rows, and add, drop or change columns. A
transform sees the whole batch (its ``reads`` is ignored); a plugin after it
gets its own ``reads`` projection of the rewritten frame, by name, and its
``plan_duql`` is applied again to the rewritten rows. A plugin before it in
fold order still sees the scan as it was. Order it the same way as a port:
a plugin that must see the rewrite ``consumes`` a name the transform
``provides``. Two transforms chain, each seeing the previous one's output.

Channels between stages
-----------------------

A port lives for one batch.
When a plugin needs a stream that outlives a batch, declare a channel in the plugin factory with ``Ports::open`` (the C ABI ``channel_open``).

- A bare name is yours, and the host prefixes it with ``plugin.<your name>.``.
- The plugin that reads it opens ``plugin.<owner>.<name>`` with the same credits, overflow mode and message size.

How a channel affects the order graph:

- A ``Block`` channel adds an edge from each plugin that sets ``sends`` to each plugin that sets ``receives``.
  So the cycle rule covers blocking channels.
- ``Fail`` and ``DropOldest`` channels never wait and add no edge.
  So a request channel and a response channel between two plugins are fine.

.. code-block:: cpp

   // factory of "owner"
   plugins::ChannelOptions options;
   options.credits = 8;
   options.overflow = plugins::Overflow::DropOldest;  // never a silent default
   options.max_msg_bytes = sizeof(Reading);
   DFTRACER_UTILS_TRY(plugins::ChannelId id,
                      host.ports().open("readings", options));

   // a task of "reader"
   plugins::Channel<Reading> readings(h.ports(), id);
   auto op = readings.recv();
   dstd::Result<Reading> got = co_await op;

Pick the overflow mode on purpose.

- ``Fail`` reports ``PortError::Full``.
- ``DropOldest`` keeps the newest messages.
- ``Block`` makes the sender wait for a credit.
  The host accepts it only when every end sets ``task_end``, so
  that no end runs in the fused ``on_batch`` loop, and ``sends`` or ``receives``.

A ``Block`` send that starts from ``on_batch`` anyway fails at once with an
error that names the channel.
``Channel<T>::recv`` drops a message whose size
is not ``sizeof(T)`` and gives ``PortError::TooBig`` with both sizes.
So one wrong message never blocks the channel.

For a value that many readers
poll, use a latest port (``latest_set``, ``latest_get``).
It is a hint, and ``NotReady`` means nothing was set yet.
To merge a value over all slices, use a phase result.
Declare each generation in the factory, call ``phase_contribute``
from the slices, call ``phase_seal`` on the generation, and read it with
``phase_result``.
The rules for each call follow under "Channel, latest-value and phase-result rules".

A receive that waits is a task, and another thread may stop it: ``retain`` the
task before you hand it over, then call ``test`` or ``cancel`` there and
``release`` it when you are done. The task still completes once, with
``DFTU_E_CANCELLED`` when the cancel won. The reference rule is in :doc:`plugin-async-io`.

Two phases in one plan
----------------------

Some plugins need a fact about the whole input before they look at the first
batch.
One example is the first timestamp, to report times from the start of the run.
Another is the number of events, to size a table.
A scan cannot give it, because a slice sees
only the batches it reads.
Pick the cheapest tool that is exact enough:

- *The value is an index statistic: use a seed.* ``Ports::seed`` makes a phase
  generation hold the earliest start (``PhaseSeed::TsMin``), the latest end
  (``TsMax``) or the event count (``EventCount``) of the input files. The host
  fills and seals it before the scan from the index, from its cache of an
  earlier pass, or from a pass of its own, and the value is ready in the first
  batch.
- *An approximate answer in one pass is enough: use a sketch.* A quantile
  sketch (``Host::make_sketch()``) takes a value at a time, merges across
  slices and answers in the same scan, but only at the end.
- *Anything else: run two plans.* Compute your value in a first run and keep it
  in the plugin store (``Host::store()``), keyed by the sources it was computed
  from.
  The second run reads it and checks the key.

A seed. ``examples/plugins/two_phase_normalize.cpp`` reports event times
relative to the start of all the files:

.. code-block:: cpp

   // in the factory
   plugins::Ports ports = p.ports();
   DFTRACER_UTILS_TRY(std::uint64_t gen,
                      ports.phase_declare("origin", plugins::MergeOp::Min,
                                          plugins::PhaseType::U64));
   DFTRACER_UTILS_TRY_VOID(ports.seed("origin", gen, plugins::PhaseSeed::TsMin));

   // in step(), at the first batch
   std::uint64_t origin = 0;
   DFTRACER_UTILS_TRY(auto size, h.ports().phase_result(
       "origin", 1, dstd::MutableByteView(
                        reinterpret_cast<std::byte*>(&origin), sizeof origin)));
   // every event is at e.ts() - origin from here on

A seed covers the input files, not the view: a filter on the view does not
change it, which is why it is the same for every slice and every run over the
same files. The plugin may not contribute to a seeded generation.

A one-pass sketch. Slices keep a sketch, merge them, and finalize reads the
quantiles; no second pass is needed when the answer may be approximate:

.. code-block:: cpp

   struct DurationQuantiles {
       dstd::Optional<plugins::Sketch> sketch;
       explicit DurationQuantiles(const plugins::Config&) {}

       void step(const plugins::Batch& b, plugins::Host h) {
           if (!sketch) sketch.emplace(h);
           for (const plugins::Event& e : b)
               if (e.has_dur()) sketch->add(static_cast<double>(e.dur()));
       }
       void merge(DurationQuantiles& other) {
           if (sketch && other.sketch) sketch->merge(*other.sketch);
       }
       dstd::Result<void> finalize(plugins::Host h) {
           if (!sketch) return {};
           const plugins::Quantiles q = sketch->result();
           const dstd::String text = dstd::fmt<"p50={} p99={}">(q.p50, q.p99);
           return h.emit_result("duration_quantiles.text", text);
       }
   };

A sketch gives each quantile within a bounded relative error, not the exact
value; use a seed or two runs when you need the exact one.

Channel, latest-value and phase-result rules
--------------------------------------------

**Channels, latest values and phase results** are further members of
``DFTU_SVC_PORTS``, in ``dftracer/utils/plugins/plugin/ports.h`` for C++. A
payload is bytes, a fixed-size value or a frame, never a pointer, a ``size_t``
or a ``long``. The host copies a payload before the call returns.

Names are logical. A bare name belongs to the plugin that declares it, and the
host prefixes it with ``plugin.<plugin name>.``. A plugin that reads another
plugin's channel names it in full, ``plugin.<owner>.<name>``. A name is
``[a-z0-9._/-]`` and stays out of the ``dftu.`` namespace. The host checks the
plan before the scan and refuses it, naming the cause, when:

- two plugins declare ports under one ``plugin.<name>.`` namespace, or one
  plugin declares a channel twice;
- a plugin opens a channel no loaded plugin declares, or declares another
  credit count, overflow mode or message size than the owner;
- a phase result skips a generation, or a phase seed breaks one of the rules
  below;
- the ``DFTU_OVERFLOW_BLOCK`` channels and the ``provides`` / ``consumes``
  names hold a cycle. A Block channel orders every plugin that declares
  ``DFTU_CHANNEL_F_SENDS`` at one of its ends before every plugin that declares
  ``DFTU_CHANNEL_F_RECEIVES``, and every end of a Block channel declares one of
  the two or both. A Fail or DropOldest channel never waits, so it adds no
  order, and a request channel with a response channel is not a cycle. The
  message lists the plugins and the names on the cycle, such as
  ``'a' -[plugin.a.x]-> 'b' -[plugin.b.y]-> 'a'``;
- a ``DFTU_OVERFLOW_BLOCK`` channel has an end that shares the fused scan stage.

  - Declare ``DFTU_CHANNEL_F_TASK_END`` at every end.
    It says the plugin touches the channel only from tasks it starts, never from ``on_batch``.
    Otherwise a full channel would stop the loop that must drain it.
  - Use ``DFTU_OVERFLOW_FAIL`` or ``DFTU_OVERFLOW_DROP_OLDEST`` otherwise.
  - The plan check trusts the ``TASK_END`` bit.
  - At run time the host also refuses a Block ``channel_send`` that starts from ``on_batch`` or ``transform``, with an error that names the channel.
  - A plugin that set the bit and broke it fails at once and does not deadlock.

*Channels.* A plugin factory declares each end with ``channel_open`` and a ``dftu_channel_desc``.
The descriptor holds ``credits``, ``overflow`` and ``max_msg_bytes``, each with a ``field_mask`` bit.
The defaults are 16 credits, fail and 65536 bytes.
A callback opens the declared channel by the same name to get its handle.
``channel_send`` and ``channel_recv`` start a task.

The task completes with ``DFTU_OK`` and sets the port status.
The port status is one of:

- ``DFTU_PORT_OK``
- ``DFTU_PORT_FULL`` (fail mode, no credit)
- ``DFTU_PORT_TOO_BIG``
- ``DFTU_PORT_CLOSED``

A receive into a short buffer is ``DFTU_PORT_TOO_BIG`` with the needed length in ``*out_len``, and the message stays queued.
``channel_recv_exact`` is the receive of a channel of fixed-size values.
A message whose length is not ``cap`` is taken off the queue and dropped, and the status is ``DFTU_PORT_TOO_BIG`` with the length it had.

Send and close behaviour:

- A send under ``DFTU_OVERFLOW_BLOCK`` waits for a credit.
- A send under ``DFTU_OVERFLOW_DROP_OLDEST`` drops the oldest message to make room.
- ``channel_try_send`` never waits.
- ``channel_close`` ends the sends.
  A receive still drains the queue and then gives ``DFTU_PORT_CLOSED``.

The host closes a channel when every plugin that opened it with ``DFTU_CHANNEL_F_SENDS`` has finished its ``on_finalize`` or has none.
A pending task or a failure of it counts as finished.
So a plugin need not call ``channel_close``.
A channel that no plugin opened with ``DFTU_CHANNEL_F_SENDS`` closes when the scan ends.
So does every channel left open.
This holds for a scan that ``Plugins::run`` drives and for one that ``Plugins::attach`` joins to a session.

*Call contract.* Every call except ``port_key``, ``publish`` and ``consume`` takes a ``dftu_ctx*`` and returns a status.

- A negative status sets its message on ``ctx``.
  The plan refusals above reach the plugin this way, from ``channel_open``, ``phase_declare`` and ``phase_seed``.
- A port status (``DFTU_PORT_*``) is not an error.
  The call returns ``DFTU_OK`` and the status is in ``*out_status``.
- These give ``DFTU_E_INVALID``:

  - A NULL ``out_status``, ``out_len``, ``out_generation`` or ``out_task``.
  - A NULL ``data`` or ``buf`` with a length above 0.
  - A NULL name.
  - A descriptor whose ``struct_size`` is wrong.

- A NULL ``data`` with length 0 is an empty message.
- The host copies the bytes of ``channel_try_send``, ``latest_set`` and ``phase_contribute`` before the call returns, so the plugin keeps its buffer.

A call that starts a task needs more.
These four things must stay valid until the task completes:

- The ``data`` of ``channel_send``.
- The ``buf``, ``*out_len`` and ``*out_status`` of ``channel_send``, ``channel_recv`` and ``channel_recv_exact``.

The task belongs to the caller.
The caller hands it back through a ``pending`` or ``wait`` slot, waits with ``dftu_svc_task::run`` or gives it up with ``discard``.

``channel_open`` as a declaration, ``phase_declare`` and ``phase_seed`` run only in the plugin factory.
Every other call runs after the plan, from a task or a callback, on any thread.
A call locks the one port it names.
So two plugins that use different ports never wait for each other.

*Latest ports* are hints.
``latest_set`` stores the last value under a name and gives its generation, a 64-bit count of sets from 1 that the host assigns.
``latest_get`` never waits.
It gives the generation it read, so a reader tells a new value from one it has seen.

- ``DFTU_PORT_NOT_READY`` before the first set.
- ``DFTU_PORT_TOO_BIG`` with the needed size in ``*out_len`` for a short buffer.

*Phase results* merge the values of many slices by a named op.

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Op
     - Values
   * - ``DFTU_MERGE_SUM``, ``MIN`` and ``MAX``
     - ``DFTU_T_I64``, ``DFTU_T_U64`` or ``DFTU_T_F64``
   * - ``DFTU_MERGE_UNION``
     - A set of ``DFTU_T_U64``
   * - ``DFTU_MERGE_CONCAT``
     - ``DFTU_T_BYTES``, appended in the order the host received them

A factory calls ``phase_declare`` once for each generation, with generation 0 to take the next.
The host assigns generations in order from 1, and a request that skips one fails the load.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Call
     - Rule
   * - ``phase_contribute``
     - Merges into an open generation.
       It gives ``DFTU_PORT_TOO_BIG`` for a payload the op refuses and ``DFTU_PORT_CLOSED`` once the generation is sealed.
   * - ``phase_seal``
     - Closes generations in order.
       Sealing one whose predecessor is open is ``DFTU_E_INVALID``.
   * - ``phase_result``
     - Gives the merged value of a sealed generation.
       It gives ``DFTU_PORT_NOT_READY`` while the generation is open and ``DFTU_PORT_TOO_BIG`` with the needed size for a short buffer.

A generation with no contribution gives an empty result.

Phase seeds
-----------

A plugin that needs a number about the whole input before its
first batch, such as the start time of the trace, asks the host for it.
``phase_seed(name, generation, seed)`` in the plugin factory, after
``phase_declare`` of that generation, makes the generation a seed. The host
fills it and seals it before the scan starts, so ``phase_result`` is ready in
the first batch of every slice. The values are exact for the input files and
cover every event that is not a metadata record, whatever filter the view
carries:

.. list-table::
   :header-rows: 1
   :widths: 30 20 50

   * - Seed
     - Declared with
     - Value (``DFTU_T_U64``, 8 bytes)
   * - ``DFTU_PHASE_SEED_TS_MIN``
     - ``DFTU_MERGE_MIN``
     - The earliest event start above 0. Events recorded without a clock, at
       ``ts`` 0, are left out. 0 when there is none.
   * - ``DFTU_PHASE_SEED_TS_MAX``
     - ``DFTU_MERGE_MAX``
     - The latest event end, ``ts`` + ``dur``. 0 for an empty input.
   * - ``DFTU_PHASE_SEED_EVENT_COUNT``
     - ``DFTU_MERGE_SUM``
     - The number of events.

The plan is refused, naming the phase, when the generation:

- was not declared;
- was declared with another merge or value type than the seed takes;
- is already seeded or belongs to another plugin;
- follows a generation that is not seeded, since generations seal in order.

A plugin that calls ``phase_contribute`` on a
seeded generation gets an error that names it. ``phase_seed`` is a factory
call; a callback gets ``DFTU_E_UNSUPPORTED``. In C++, ``Ports::seed(name,
generation, PhaseSeed::TsMin)`` and ``PluginBuilder::ports()``.

The host takes the values from the first source that is exact for the input,
in this order, and never from a stale one:

1. *The index.* When every file of the run has an index that is current for the
   file's mtime and size and holds its statistics, the host merges them. Nothing
   is scanned.
2. *The seed cache.* The host keeps the values of an earlier pass in the store
   under the index root, in ``phase_seeds``. The key is a hash of the file
   paths, nanosecond mtimes, sizes and a sample of the bytes of every file, with
   the api and index versions. An entry is used only on an exact match, so a
   file that changed is a miss.
3. *A pass of the host.* One scan of the files, with no plugin code and none of
   the view's filters, computes the three values and writes them to the cache.
   A stale index is rebuilt first, as the files' view does when it is made.

The cache needs one index root for the files and is skipped, with the index
route, for a view that pins a file, such as a live view. ``Plugins::run`` and
``Plugins::attach`` seed alike; an attached set seeds when its session starts
executing, before the scan. ``PluginRun::seed_source`` tells which source
filled the seeds.

Port status calls and the typed channel
---------------------------------------

``publish`` and ``consume`` keep their shape. ``try_publish`` and
``try_consume`` are their status forms: ``DFTU_PORT_FULL`` when the batch's
port bytes are used up, ``DFTU_PORT_CLOSED`` outside a scan,
``DFTU_PORT_NOT_READY`` and ``DFTU_PORT_TOO_BIG`` with the size needed.

The channel code is the example under "Channels between stages".

``co_await ports.recv(id, buffer)`` gives a ``dstd::Result<std::uint32_t>``
with the message length, or an error with a ``PortError`` code
(``Full``, ``TooBig``, ``Closed``, ``NotReady``). ``Channel<T>`` accepts only a
trivially copyable ``T``. The SDK has no exceptions.

Cross-worker accumulators (DFTU_SVC_AGG)
----------------------------------------

A cross-worker accumulator is the whole-scan channel: a
producer accumulates into a named accumulator (:doc:`plugin-aggregation`) and any plugin reads
the cross-worker-merged, finalized result by that name at ``on_finalize``.

.. code-block:: cpp

   // producer, in step (or on_batch):
   DFTRACER_UTILS_TRY(Agg a, h.agg("com.example.total", {},
                                   {agg::count("count")}));
   DFTRACER_UTILS_TRY_VOID(a.accumulate(b));

   // consumer, in on_finalize:
   DFTRACER_UTILS_TRY(OwnedDataFrame res,
                      h.agg_result("com.example.total"));
   if (res.get()) { /* read the "count" column */ }

The C calls (``agg_new``, ``agg_accumulate``, ``agg_result``) are in
:doc:`plugin-aggregation`.

Named results (DFTU_SVC_RESULT)
-------------------------------

Named results emit an opaque blob, a native frame or a
lazy plan under a name; all surface from ``Plugins::run`` keyed by that name.
Use ``Host::emit_result`` / ``emit_result_frame`` / ``emit_result_lazyframe``
(C: ``emit`` on ``dftu_svc_result``), best called at finalize.

See also
--------

- :doc:`plugin-basics` for the plugin lifecycle (``make_slice`` /
  ``on_batch`` / ``merge`` / ``on_finalize``) these channels plug into.
- :doc:`jit-plugins` for the full JIT walkthrough, including ports and
  cross-worker shared handles.
- :doc:`../../c_api/plugins` for the full C ABI reference and
  :doc:`../../cpp_api/plugins` for the C++ SDK.
