:description: Run a set of plugins over one scan, read each result table from Python, C++ or the command line, and check what a plugin registered.

Get results from a plugin run
=============================

Run one or more plugins over a trace and read each result table by name.
Then list what a loaded plugin registered and validate the frames it hands back.
This is for a plugin author who has a built ``.so`` and wants to see its output.

Before you begin
----------------

- A built plugin ``.so``. :doc:`plugin-basics` writes one and :doc:`write-and-test-a-plugin` builds it.

Steps
-----

1. Run the plugin set from Python, C++ or ``dftracer_run`` and read the result tables.
2. List what each loaded plugin registered.
3. Turn on the frame check while you develop a plugin.
4. Load plugins for the whole process when a tool should always have them.

Getting results back
--------------------


Each host-owned accumulator is finalized at scan end to a table keyed by the
accumulator's name, with the key columns first and one column per aggregate.
Interned string ids are resolved to their labels once, so a string key column is
a real ``string``.
Named results (:doc:`inter-plugin-comms`) surface the same way, keyed by their
emit name.

**From Python**, build a fixed set of plugins and run them over a single fused
scan; each result comes back shaped by its emit kind (a native
:class:`~dftracer.utils.DataFrame`, a
:class:`~dftracer.utils.LazyFrame`, or ``bytes``):

.. code-block:: python

   from dftracer.utils.plugins import Plugins

   plugins = Plugins(["./name_edges.so"])   # .so paths, or @jit.plugin classes
   run = plugins.run("./traces")            # a directory or list of .pfw.gz traces
   table = run.results["name_edges"]        # DataFrame[pid, name, edges, dur_sum]
   df = table.to_pandas()
   print(run.stats["events_scanned"])

Construction (``Plugins(...)``) builds the set immediately. The dlopen, the ABI
gate, and the fold order are all resolved in ``__init__``, so a bad path or an
ABI mismatch raises there rather than from ``run()``. The output tables cross
to NumPy or pandas cheaply (zero-copy where the dtype allows).
The fold itself
runs in compiled code.
So aggregate in the native scan and do NumPy / pandas
analysis on the (much smaller) result tables:

.. code-block:: python

   values = table.to_arrow().column("edges").to_numpy(zero_copy_only=False)

**From C++**, ``Plugins`` is the same immutable set.
``builder()`` loads each ``.so`` with its config.
``build()`` settles the ABI gate, the fold order and
the union prune once.
``run(view)`` folds the set over one scan of a ``View``.

``attach(session)`` instead joins the plugins to a ``ViewSession``
as one more fused branch, so they co-scan with the session's own queries.
The union prune is then only an offer the session may drop.
The shared scan must stay wide enough for every branch:

.. code-block:: cpp

   using dftracer::utils::plugins::host::Plugins;

   auto set = Plugins::builder()
                  .add("./name_edges.so", R"({"duql": "cat == \"POSIX\""})")
                  .add("./dur_stats.so")
                  .build();                      // dstd::Result<Plugins>: a bad path,
   if (!set) throw std::runtime_error(set.error().message);   // ABI or graph fault
   PluginRun run = co_await set->run(View::from_files(files));
   // NamedResult is a variant: bytes, OwnedDataFrame, OwnedLazyFrame.
   auto& table = std::get<OwnedDataFrame>(run.results.results().at("name_edges"));

**From the command line**, ``dftracer_run`` folds every ``--plugin`` over one
shared, index-pruned scan and reports the scan on stderr (it does not print
result tables, so read those through :class:`~dftracer.utils.plugins.Plugins`):

.. code-block:: bash

   dftracer_run --plugin ./name_edges.so trace.pfw.gz
   dftracer_run --plugin ./a.so --plugin ./b.so ./traces      # one shared scan

Pass a folder as the PATH argument to scan a whole tree.

Arrow from a plugin
~~~~~~~~~~~~~~~~~~~

The plugin ABI has no Arrow type, and it does not need one: every buffer a
column holds is already in Arrow's layout. The validity bitmap is one bit per
row with 1 meaning valid, String and Binary offsets are int32 (int64 for their
Large forms), and a StringView column holds Arrow's 16-byte views. A plugin
that wants Arrow builds the arrays itself, with nanoarrow, libarrow or
anything else, borrowing the column's buffers with no copy:

.. code-block:: c

   int64_t bit_offset = 0;
   const uint8_t* validity = dftu_series_validity(col, &bit_offset);  /* NULL: no nulls */
   const void* values = dftu_series_data(col);        /* Int64: 8 bytes per row */
   const int32_t* offsets = dftu_series_offsets(col); /* String: length+1 entries */

``dftu_series_validity``, ``dftu_series_offsets``, ``dftu_series_offsets64``,
``dftu_series_data``, ``dftu_series_chunk_count`` with ``dftu_series_chunk``,
``dftu_series_dictionary_codes`` with ``dftu_series_dictionary_values`` and
``dftu_series_view_data`` with ``dftu_series_view_buffer_count`` and
``dftu_series_view_buffer`` hand out the buffers of a FLAT, VIEW, DICTIONARY
or CHUNKED column. They are borrowed and stay valid while the column lives, and
return NULL (or -1) for an encoding that has no such buffer.

Arrow memory comes back the same way. ``dftu_series_new_flat_borrowed``,
``dftu_series_new_string_borrowed`` and ``dftu_series_new_string_view`` build a
column that borrows the buffers and the validity bitmap with no copy.
The column calls ``release(ctx)`` exactly once, when the last column using them is freed.
So ``release`` can be the ArrowArray's own release callback. See
``examples/plugins/arrow_convert.c`` for the whole round trip (Int64, Float64,
String by offsets and by views, and a dictionary column) and the
``arrow_convert`` test that runs it.

What a loaded plugin registered
-------------------------------


``Plugins::describe()`` (``plugins/host/plugins.h``) reports, for every loaded
plugin, these facts:

- Its path and its ABI version.
- Whether it declares ``plan_duql``.
- Whether its descriptor carries a fold at all (``has_fold``).
  A fold is a ``make_slice`` or a ``transform`` slot.
- The names it registered, one list per kind: ``ops``,
  ``udfs``, ``udafs``, ``states``, ``providers``, ``nodes``,
  ``index_extensions``, ``file_formats`` and ``sinks``.

``has_fold`` reads the descriptor, not the names.
A descriptor written by hand that only registers names reports false.
A plugin built with the C++ SDK always reports true.
The SDK fills an empty fold for a plugin that declares none, so the host can drive the states it registered.

``dftracer_run --describe --plugin path.so`` prints the same facts, one line
per list, and needs no trace and no index:

.. code-block:: text

   plugin: /path/to/com.example.formats.so
   abi_version: 0
   plan_duql: no
   fold: no
   provides: (none)
   consumes: (none)
   ops: (none)
   udfs: (none)
   udafs: (none)
   states: (none)
   providers: (none)
   nodes: (none)
   index_extensions: (none)
   file_formats: com.example.toy
   sinks: com.example.toy_sink

Checking the frames a plugin returns
------------------------------------


Set ``DFTRACER_UTILS_PLUGIN_CHECK=1`` to make the host validate every frame and
column a plugin hands back.
It checks these:

- The frames of a provider cursor, of a file format cursor and of a node's output cursor.
- A UDF's ``exec`` result and a UDAF's ``finalize`` result.
- A plugin op's result and a fold transform's output.

A broken one fails the run with an error naming the
plugin, the callback and the rule that broke, such as

.. code-block:: text

   provider 'com.example.p' next returned a broken frame: column 'dur':
   its offset buffer holds 4 bytes, but 2 rows need 3 entries of 4 bytes

The check covers these faults:

- A negative length.
- A validity bitmap or null count that disagrees with the rows.
- A data buffer too short for its rows.
- Variable-width offsets that are too few, negative, decreasing or past the data.
- A string view whose inline length, buffer index or range is out of bounds.
- A dictionary code past its values.
- A selection index past its base.
- Chunks that do not add up.
- A struct field of another length.
- List offsets past the values column.
- A frame whose names disagree with its columns.

It is off by default.
Off costs one cached boolean test per frame.

Whatever the kind, the check runs on the host side only, after the plugin
returns; a plugin cannot see it and its own tests are unaffected.

From Python, ``Plugins.describe()`` returns one ``PluginInfo`` per plugin, a
named tuple with ``path``, ``abi_version``, ``has_plan_duql``, ``has_fold`` and
one ``List[str]`` per kind, so a caller prints or filters a plugin's registered
names without scanning a trace:

.. code-block:: python

   from dftracer.utils.plugins import Plugins

   for info in Plugins(["./my_formats.so"]).describe():
       print(info.file_formats, info.udfs)

Read a plugin format from Python
--------------------------------

A format a plugin registers is readable from Python with
``dftracer.utils.scan_file``, which plans the read with the format that claims
the file:

.. code-block:: python

   import dftracer.utils as dft

   frame = dft.scan_file("rows.toy").collect()

The plan is lazy.
``collect()`` raises:

- ``DFTUtilsNotFoundError`` (``no format claims <path>``) for a file no reader claims.
- ``DFTUtilsValueError`` when two readers tie for it.

``scan_file(path, format="name")`` skips the probe and reads with the reader of that name: ``"jsonl"`` or a registered format.
An unknown name raises ``DFTUtilsValueError`` and lists the known ones.

``Indexer(..., format=)`` and ``TraceViewer(..., format=)`` take the same argument.
The tools ``dftracer_index``, ``dftracer_view`` and ``dftracer_run`` take ``--format``.

A ``TraceViewer`` reads trace files only.
A file a plugin format claims makes it fail with an error that points to ``scan_file``.

.. _plugins-global:

Load plugins for the whole process
----------------------------------

``DFTRACER_UTILS_PLUGINS`` is a list of
plugin paths separated by ``:``, on Windows by ``;``. The tools, the Python extension and the server
load them once, at the first call that reads a trace, and keep them until the
process ends. A path that does not load is an error that names the path, an
empty item is skipped and a path named twice loads once.

From Python, ``dft.plugins.load_plugin(path)`` loads one plugin and returns a handle
that works as a context manager:

.. code-block:: python

   import dftracer.utils as dft

   with dft.plugins.load_plugin("./csv_reader.so"):
       frame = dft.scan_file("data.csv").collect()
   # the format is gone here

A path that is already loaded, by another handle or by the environment, loads
nothing again, and a plugin goes when its last handle closes. ``close()`` raises
``DFTUtilsValueError`` and keeps the plugin while a plan made by ``scan_file``
through one of its formats is alive: drop the plan first. A plugin named by
``DFTRACER_UTILS_PLUGINS`` stays loaded after its handle closes.

What's next
-----------

- :doc:`plugin-aggregation` adds host-owned accumulators whose results come back as these tables.
- :doc:`inter-plugin-comms` passes values between plugins in the same scan.
- :doc:`write-and-test-a-plugin` proves a plugin with golden tests.
- :doc:`../../cpp_api/plugins` lists the C++ SDK types and the host services.
