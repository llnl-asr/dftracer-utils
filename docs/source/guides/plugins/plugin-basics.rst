:description: Write a plugin fold in C++ or C that declares the columns it reads, takes config and reads events from each batch.

Write a plugin fold
===================

Build a shared library that the host loads and runs on every batch of the shared scan.
In C++ you write one ``Slice`` struct with ``step``, ``merge`` and ``finalize``.
In C you fill the ``dftu_plugin`` struct by hand.
Each step shows both forms.

Before you begin
----------------

- A C++20 compiler for the SDK, or a C compiler for the raw ABI.
  :doc:`write-and-test-a-plugin` makes a project that builds with either.

Steps
-----

1. Export the entry point and fill the fold callbacks.
2. Declare the batch columns you read.
3. Read the config the user passes.
4. Read events from each batch.
5. Get results back and check the plugin, on :doc:`plugin-results`.

Two ways to write a plugin
--------------------------

A plugin extends trace analysis with your own compiled code, loaded at runtime
from a shared library. It rides the same fused scan the built-in analytics use:
N plugins share one traversal that parses each event once, so
``--plugin a --plugin b`` decompresses and parses the trace a single time.

There are two ways to author one:

- **The C++ SDK** (``<dftracer/utils/plugins/plugin.h>``, namespace
  ``dftracer::utils::plugins``): a plain ``Slice`` struct with ``step`` / ``merge`` /
  ``finalize`` methods, registered from a ``DFTU_PLUGIN`` body with
  ``p.fold<Slice>()`` (or, from C++ that already holds a host, with
  ``plugin(ctx, h, config).fold<Slice>().build(out)``).
  Typed ``Batch`` / ``Event`` views, host-owned ``Agg`` accumulators, and an
  RAII ``Host`` read like ordinary C++.
- **The raw C ABI** (``<dftracer/utils/plugins/abi.h>``): a small set of C
  structs you fill by hand. This is the stable boundary the SDK compiles down
  to, and the path for a C-only toolchain.

Both compile to the same loadable ``.so`` and link nothing from the internal
library, so a plugin stays compatible across releases. Every section below shows
the C++ and the C form side by side; the SDK is a header-only, zero-cost wrapper
over the ABI, so any SDK call maps to one ABI call underneath.

A plugin is a fold
------------------


- **A plugin is a Fold**: it sees each batch of parsed events and folds them
  into its own state. There is no per-event callback overhead and no threading
  code, and the host runs one fold slice per worker and merges the results.
- **State is host-owned where it can be**: a mergeable aggregation accumulator
  is owned and merged by the host, so parallelism and the final materialization
  are free and ``merge`` stays empty.
- **The fold is columnar**: each batch arrives as one ``dftu_dataframe`` (N
  rows in scan order is N events).
  The ``Batch``/``Event`` row cursor resolves
  every fixed column once per batch.
  So a string field is a zero-copy
  ``string_view`` into the frame's own buffer with nothing copied on the hot
  path.
- **Services are optional extension groups**: aggregation, async I/O, duql filters,
  writers, sketches, and inter-plugin channels are fetched by id; a
  missing group degrades to a null or no-op.

Entry point and lifecycle
-------------------------


A plugin is a shared library exporting two symbols: ``dftracer_plugin_info``
(the ``DFTRACER_UTILS_PLUGIN_INFO_SYMBOL``) and ``dftracer_plugin`` (the
``DFTRACER_UTILS_PLUGIN_FACTORY_SYMBOL``, which the loader resolves via
``dlsym``). The factory receives the parsed config tree (NULL when none given)
and returns a ``dftu_plugin``.

In C++, ``DFTU_PLUGIN(name, version, ...)`` writes both symbols and the entry
body, and it is the one way to write a C++ entry point: the only ``DFTU_`` name
a C++ plugin file spells. The body is a lambda or a function name callable as
``dstd::Result<void>(PluginBuilder&, const Config&)``; it fills the builder and
returns the first error it hit, which fails the load with that error's condition
and its message.

The last argument is variadic, so a comma in the body outside
parentheses, as in a structured binding or a braced initializer, does not end the
macro's arguments. A body that registers a fold and then returns an error
unregisters nothing itself.
The builder destroys the fold it still holds when it goes away.
Nothing throws.

The C ABI described below is what the SDK translates to.
So a C++ plugin never writes a ``dftu_*`` type, call or ``DFTU_*`` constant.
Each ``C++ (SDK)`` tab below gives the C++ spelling of that part.

- Name a ``dstd::Condition`` through ``make_error`` or a named helper for an error.
  The helpers are ``invalid_argument``, ``io_error``, ``unsupported``, ``internal``, ``not_found``, ``parse_error``, ``cancelled`` and ``out_of_memory``.
- Use a ``dstd::CStringView`` or ``dstd::StringView`` for a string.

The host then drives that plugin as a data-parallel fold:

.. mermaid::

   graph LR
       make["make_slice /<br/>Slice(Config)<br/>(per worker)"] --> step["on_batch / step<br/>(per batch)"]
       step --> step
       step --> merge["merge<br/>(fold slices together)"]
       merge --> fin["on_finalize / finalize<br/>(emit output)"]
       fin --> destroy["destroy_slice /<br/>destroy"]

Each stage maps one-to-one between the SDK and the ABI:

.. list-table::
   :header-rows: 1
   :widths: 34 34 32

   * - ``dftracer::utils::plugins`` Slice
     - ``dftu_plugin`` callback
     - When
   * - ``Slice(const Config&)``
     - ``make_slice``
     - once per worker slice
   * - ``step`` / ``on_batch``
     - ``on_batch``
     - once per event batch
   * - ``merge``
     - ``merge``
     - to fold two slices into one
   * - ``finalize`` / ``on_finalize``
     - ``on_finalize``
     - once on the merged slice, to emit
   * - destructor
     - ``destroy_slice`` / ``destroy``
     - teardown
   * - ``static ... reads()``
     - ``reads``
     - queried before the scan (see "Declaring the batch columns you read" below)
   * - config ``"duql"`` key
     - ``plan_duql``
     - queried before the scan (:doc:`plugin-aggregation`)
   * - ``transform``
     - ``transform``
     - in place of ``step``: rewrites the batch for every later plugin
       (:doc:`inter-plugin-comms`)
   * - ``Host::memory()`` (``Reservation::set_reclaimer``)
     - ``DFTU_SVC_MEMORY``
     - a grow past the memory budget runs the reclaimer
       (:doc:`../runtime/memory-budget`)
   * - ``static ... provides()`` / ``consumes()``
     - ``provides`` / ``consumes``
     - queried before the scan, settles the fold order, as in the transform row
   * - ``static ... config_keys()``
     - ``config_keys``
     - queried at load, validates the config (see "Configuration and arguments" below)

Callback rules:

- ``on_batch`` returns a ``dftu_status`` (or nothing, for the sync SDK ``step``) since it is always synchronous.
- ``on_finalize`` leaves ``*pending`` NULL when handled synchronously, or sets a ``dftu_task`` the host awaits for async work (:doc:`plugin-async-io`).
- Every callback takes the host's ``dftu_ctx*`` first.
- A negative status is an error.
  Report it with ``dftu_fail(ctx, code, message)``, and the host names the plugin and the callback in the error the caller sees.
- A long loop polls ``dftu_check(ctx)`` and returns what it gives, so a cancelled scan stops.

The delivered ``dftu_dataframe`` is owned by the host and valid only for the call.
N rows in scan order is N events.
Never retain the pointer.

``DFTRACER_UTILS_PLUGIN_ABI_VERSION`` comes from the ``abi`` line of the
``VERSION`` file, packed as ``(major << 16) | (minor << 8) | patch``. The
loader reads ``dftracer_plugin_info`` before it runs any plugin code. A plugin
that exports no ``dftracer_plugin_info`` is refused at load.
So is a plugin built against an ABI version
whose major differs from the host's or whose minor is greater than the host's.
The message names both versions, and the plugin is never called
into.
Rebuild the plugin against the host you run.

.. tab-set::

   .. tab-item:: C++ (SDK)

      A ``Slice`` provides the constructor and methods; the ``DFTU_PLUGIN``
      body registers it with ``p.fold<Slice>()``, and the ``dstd::Result<void>``
      the body returns is adapted at the boundary. An error fails the load with
      its condition and its message. The SDK throws nothing and catches
      nothing, and its headers compile with ``-fno-exceptions``. A call that
      can fail returns a ``dstd::Result``, and a callback returns a
      ``dstd::Result<void>`` (or ``void`` where it cannot fail); the SDK turns
      the error into the callback's status and message. A callback that throws
      terminates the process. A Slice that can fail at creation, for a bad
      config, provides ``static dstd::Result<Slice> from_config(const
      Config&)``, which the SDK uses in place of the constructor.
      ``struct_size`` is set for you.

      .. code-block:: cpp

         #include <dftracer/utils/plugins/plugin.h>

         using namespace dftracer::utils;
         using namespace dftracer::utils::plugins;

         struct MyPlugin {
             explicit MyPlugin(const Config&) {}   // per-worker state

             void step(const Batch& b, Host h) {   // fold one batch
                 (void)b; (void)h;
             }
             void merge(MyPlugin&) {}               // combine two slices
             void finalize(Host) {}                 // emit output
         };

         DFTU_PLUGIN("my_plugin", "1.0",
                     [](PluginBuilder& p, const Config& config)
                         -> dstd::Result<void> {
                         (void)config;
                         p.fold<MyPlugin>();
                         return {};
                     })

   .. tab-item:: C (raw ABI)

      Fill the ``dftu_plugin`` struct by hand. Set ``struct_size`` to
      ``sizeof(dftu_plugin)``; ``self`` is the read-only config shared across
      slices.

      .. code-block:: c

         #include <dftracer/utils/plugins/abi.h>
         #include <stdlib.h>

         static const char* plan_duql(void* self) { (void)self; return NULL; }
         static dftu_status make_slice(dftu_ctx* ctx, void* self, void** out) {
             (void)self;
             *out = calloc(1, 1);
             return *out ? DFTU_OK : dftu_fail(ctx, DFTU_E_NO_MEMORY, "out of memory");
         }
         static dftu_status on_batch(dftu_ctx* ctx, void* slice,
                                     const dftu_dataframe* df,
                                     const dftu_plugin_host* host) {
             (void)ctx; (void)slice; (void)df; (void)host;
             return DFTU_OK;  /* synchronous */
         }
         static dftu_status merge(dftu_ctx* ctx, void* into, void* other) {
             (void)ctx; (void)into; (void)other;
             return DFTU_OK;
         }
         static dftu_status on_finalize(dftu_ctx* ctx, void* s,
                                        const dftu_plugin_host* h,
                                        dftu_task** pending) {
             (void)ctx; (void)s; (void)h;
             *pending = NULL;
             return DFTU_OK;
         }
         static void destroy_slice(void* slice) { free(slice); }
         static void destroy(void* self) { (void)self; }

         static dftu_plugin g_plugin;

         DFTU_PLUGIN_INFO("my_plugin", "1.0")

         DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(
             dftu_ctx* ctx, dftu_plugin_host* h, const dftu_value* config,
             dftu_plugin** out) {
             (void)ctx; (void)h; (void)config;
             g_plugin.struct_size   = sizeof(dftu_plugin);
             g_plugin.self          = NULL;
             g_plugin.plan_duql    = plan_duql;
             g_plugin.make_slice    = make_slice;
             g_plugin.on_batch      = on_batch;
             g_plugin.merge         = merge;
             g_plugin.on_finalize   = on_finalize;
             g_plugin.destroy_slice = destroy_slice;
             g_plugin.destroy       = destroy;
             *out = &g_plugin;
             return DFTU_OK;
         }

Declaring the batch columns you read (reads)
--------------------------------------------


Undeclared, the host materializes the whole batch for every plugin.
That is:

- The seven fixed columns.
- ``fhash`` / ``hhash``.
- One column per distinct arg key seen in the batch.

That is unbounded, since a trace with fifty arg keys builds fifty columns even for a plugin that only reads ``dur``.

A plugin that declares ``reads`` gets only those columns.
Every other column is absent from the frame, so a lookup for it returns NULL.
Names are batch column names as ``on_batch`` sees them: ``"dur"``, ``"cat"``, ``"fhash"``, an arg as ``"args.<key>"``.

A plugin that registers a state (:doc:`plugin-aggregation`) is exempt.
Its state is handed the same frame regardless, so it always keeps every column.

.. tab-set::

   .. tab-item:: C++ (SDK)

      Add a ``static ... reads()`` returning a range of ``const char*`` column
      names outliving the plugin; the SDK wires it to ``dftu_plugin::reads``.
      Omit it to keep every column.

      .. code-block:: cpp

         struct MyPlugin {
             static auto reads() {
                 return std::array<const char*, 2>{"dur", "cat"};
             }

             explicit MyPlugin(const Config&) {}
             void step(const Batch& b, Host) {
                 for (const Event& e : b) { /* e.dur(), e.cat() are populated */ }
             }
             void merge(MyPlugin&) {}
             void finalize(Host) {}
         };

   .. tab-item:: C (raw ABI)

      .. code-block:: c

         static const char* const g_reads[] = {"dur", "cat", NULL};
         static const char* const* reads(void* self) { (void)self; return g_reads; }

         /* g_plugin.reads = reads; */

Configuration and arguments
---------------------------


``dftracer_run`` layers a JSON config tree per plugin block and passes it to the
factory. On the command line, arguments attach to the ``--plugin`` they follow:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Flag
     - Effect
   * - ``--parg key=value``
     - Set one config key for the preceding ``--plugin`` block.
   * - ``--pconfig file.json``
     - Merge a JSON config file into the preceding block.
   * - ``--shared-parg key=value``
     - Set a key on every plugin block.
   * - ``--shared-pconfig file.json``
     - Merge a JSON file into every block.

Layering is low to high: shared config file, shared args, block config file,
block args (later wins). A plugin reads the resulting tree from its factory.

.. tab-set::

   .. tab-item:: C++ (SDK)

      ``Config`` (``plugin.h``) is a typed view over the tree; a ``Slice`` may
      keep returned ``string_view``s since the host-owned tree outlives it.
      Accessors: ``get`` (string), ``get_int``, ``get_double``, ``get_bool``,
      ``child`` (nested object), ``array`` / ``get_int_array`` /
      ``get_double_array`` / ``get_string_array``.

      .. code-block:: cpp

         struct MyPlugin {
             std::int64_t threshold_;
             std::string label_;

             explicit MyPlugin(const Config& cfg)
                 : threshold_(cfg.get_int("threshold", 0)),
                   label_(cfg.get("label", "events")) {}

             void step(const Batch&, Host) {}
             void merge(MyPlugin&) {}
             void finalize(Host) {}
         };

   .. tab-item:: C (raw ABI)

      The tree is a ``dftu_value`` passed to the factory; ``self`` should carry
      whatever the slices need. Read it with the inline coercions
      ``dftu_obj_get`` / ``dftu_as_i64`` / ``dftu_as_f64`` / ``dftu_as_bool`` /
      ``dftu_as_str``.

      .. code-block:: c

         DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(
             dftu_ctx* ctx, dftu_plugin_host* h, const dftu_value* config,
             dftu_plugin** out) {
             (void)h;
             int64_t threshold = dftu_as_i64(dftu_obj_get(config, "threshold"), 0);
             if (threshold < 0)
                 return dftu_fail(ctx, DFTU_E_INVALID, "threshold must not be negative");
             /* stash `threshold` in a static/self the slices can read */
             /* ... fill g_plugin ... */
             *out = &g_plugin;
             return DFTU_OK;
         }

      Declaring ``config_keys`` (a ``dftu_config_key`` array terminated by a
      NULL-name entry in the C ABI, or a Slice's ``static ... config_keys()``
      returning ``ConfigKey`` values in the SDK)
      makes the host validate the config before the plugin runs: an undeclared
      key, a key of the wrong kind, or a missing required key each fail the
      load, instead of a typo silently doing nothing. An undeclared plugin's
      config is not validated at all.

Events and batches
------------------


``on_batch`` / ``step`` receives one batch as a ``dftu_dataframe``. N rows in
scan order is N events, one column per field. The SDK's ``Batch`` and ``Event``
are a zero-copy row cursor over that frame, valid only for the call that
delivered it.
String fields resolve to ``std::string_view``\ s straight from the
frame's own buffers, with no interned-id round trip needed at the row level.
Every
``Event`` accessor:

.. list-table::
   :header-rows: 1
   :widths: 30 15 55

   * - ``Event`` (SDK)
     - Batch column
     - Meaning
   * - ``pid()`` / ``tid()``
     - ``pid`` / ``tid``
     - process / thread id (``uint64``), 0 for an event with no such value
   * - ``ts()`` / ``dur()``
     - ``ts`` / ``dur``
     - start timestamp / duration, 0 for an event with no such value
   * - ``has_dur()``
     - -
     - ``phase() == Phase::Complete`` (the row-fold engine tracks no per-row
       null for ``dur``)
   * - ``phase()``
     - ``ph``
     - ``Phase``: ``Unknown`` / ``Complete`` / ``Counter`` / ``Aggregated`` /
       ``Metadata``
   * - ``has_cat()`` / ``has_name()`` / ``has_fhash()`` / ``has_hhash()``
     - ``cat`` / ``name`` / ``fhash`` / ``hhash``
     - whether the column is present in this batch for this row
   * - ``cat()`` / ``name()`` / ``fhash()`` / ``hhash()``
     - ``cat`` / ``name`` / ``fhash`` / ``hhash``
     - zero-copy ``string_view`` into the frame; empty when absent
   * - ``has_arg(key)`` / ``arg_is_i64/f64/str(key)``
     - ``args.<key>``
     - whether a dyn arg column exists and its type, by dotted key
   * - ``arg_i64/f64/str(key)``
     - ``args.<key>``
     - the arg value for this row

In C, a plugin working straight off the columns (no per-row cursor) reads the ``dftu_dataframe`` with the dataframe C ABI (``dftracer/utils/dataframe/c_api.h``).

- Call ``dftu_dataframe_column`` by name, then ``dftu_series_type`` / ``dftu_series_data``.
- A string column can be a dictionary column, for which ``dftu_series_data`` and ``dftu_series_offsets`` are null.
  Read its strings with ``dftu_series_string_at(col, row, &len)``.

In C++ the same access is ``FrameView::column(name)``, a borrowed ``ColumnView``.
Its ``values<T>()`` gives the column's values as a span.
Its ``flat()`` turns any other encoding into a FLAT column.

.. tab-set::

   .. tab-item:: C++ (SDK)

      .. code-block:: cpp

         void step(const Batch& b, Host) {
             for (const Event& e : b) {
                 if (!e.has_name()) continue;
                 std::string_view cat = e.cat();          // zero-copy view
                 std::uint64_t dur = e.has_dur() ? e.dur() : 0;
                 if (e.arg_is_i64("ret")) { /* e.arg_i64("ret") */ }
             }
         }

   .. tab-item:: C (raw ABI)

      .. code-block:: c

         static dftu_status on_batch(dftu_ctx* ctx, void* slice,
                                     const dftu_dataframe* df,
                                     const dftu_plugin_host* host) {
             (void)ctx; (void)slice;
             int64_t n = dftu_dataframe_num_rows(df);
             dftu_series* ph_col = dftu_dataframe_column(df, "ph");
             const int64_t* ph = (ph_col && dftu_series_type(ph_col) == DFTU_TYPE_INT64)
                 ? (const int64_t*)dftu_series_data(ph_col) : NULL;
             int64_t i;
             if (ph)
                 for (i = 0; i < n; ++i)
                     if (ph[i] == DFTU_PH_COMPLETE) { /* row i has a duration */ }
             if (ph_col) dftu_series_free(ph_col);
             (void)host;
             return DFTU_OK;
         }

What's next
-----------

- :doc:`plugin-results` runs the plugin, reads its result tables and checks what it registered.
- :doc:`plugin-aggregation` adds host-owned accumulators, sketches and duql filters.
- :doc:`write-and-test-a-plugin` builds the project and proves it with golden tests.
- :doc:`../../cpp_api/plugins` lists the C++ SDK types and the host services.
