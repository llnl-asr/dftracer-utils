:description: Write a plugin that takes the rows of a query and writes them somewhere.

Write a sink plugin
===================

A sink is a plugin that takes the rows of a query and writes them where you
want them: a CSV file, a database, an object store. This page writes one and
calls it from every surface.

Goal
----

A sink named ``csv.write`` that writes a header line and then every row, into
the file its option ``path`` names.

Write it
--------

A sink is one class with a ``bind`` and a writer class with ``write``, ``finalize`` and ``abort``.
It registers through ``DFTU_SVC_FILE_FORMATS`` (``register_sink`` in C, ``PluginBuilder::sink<S>`` in C++).

- ``bind`` gets a ``BindView`` with the caller's column ``names``, their ``types`` and the ``options`` tree, and hands back a ``SinkWriter``.
- ``write`` gets one borrowed ``FrameView`` per call, so keep no pointer to it.
- A column of the frame is a ``ColumnView`` that shares its buffers, so ``write`` reads the rows in place.

.. code-block:: cpp

   #include <dftracer/utils/plugins/plugin.h>

   class Writer : public pl::SinkWriter {
    public:
       explicit Writer(FILE* out) : out_(out) {}
       dstd::Result<void> write(pl::FrameView batch) override {
           // One CSV line per row. bind took only "id", so it is column 0.
           // flat() shares a FLAT column's buffer with no copy, and turns a
           // selection or dictionary column into a FLAT one.
           dstd::Result<pl::Column> id = batch.column(0).flat();
           if (!id) return pl::invalid_argument("csv: no id column");
           const dstd::Span<const std::int64_t> ids =
               pl::ColumnView(id->get()).values<std::int64_t>();
           for (const std::int64_t value : ids)
               std::fprintf(out_, "%lld\n", static_cast<long long>(value));
           return {};
       }
       dstd::Result<void> finalize() override { std::fclose(out_); return {}; }
       void abort() override { std::fclose(out_); }
    private:
       FILE* out_;
   };

   class Csv : public pl::Sink {
    public:
       dstd::Result<dstd::UniquePtr<pl::SinkWriter>> bind(
           const pl::BindView& view) override {
           // view.names and view.types are the caller's columns in order;
           // view.options is the option tree it passed.
           return {dstd::make_unique<Writer>(
               open_path(view.options.get("path")))};
       }
   };

   return plugin(ctx, h, config).sink<Csv>("csv.write", out).build(out);

Register the full name ``<plugin>.<name>``, here ``csv.write``.
A sink may also use the plugin's own name alone, such as ``toy`` from plugin
``toy``. Any other name fails the load.
``tests/plugins/toy_sink_plugin.cpp`` and ``examples/plugins/csv_sink.cpp``
are complete versions.

Call it
-------

.. code-block:: cpp

   // A frame or a whole plan, streamed in batches of batch_size (here 65536).
   auto summary = plan.sink("csv.write", {{"path", "out.csv"}}, 65536).get().value();
   // summary.rows, summary.batches

.. code-block:: c

   int64_t rows = 0, batches = 0;
   dftu_lazyframe_sink(lf, "csv.write", keys, values, n, &rows, &batches);

.. code-block:: python

   import dftracer.utils as dft
   from dftracer.utils.plugins import Plugins

   Plugins(["./csv.dylib"])                     # keep it alive for the call
   summary = df.lazy().filter(dft.col("dur") > 1000).sink("out.csv", format="csv.write")
   print(summary.rows, summary.part_count)

.. code-block:: text

   dftracer_view ./traces --plugin ./csv.dylib --sink csv.write \
                 --sink-option path=out.csv -q 'where dur > 1000'

The query result goes to the sink instead of to stdout, and the run prints one
line to stderr: ``sink csv.write: <rows> rows in <batches> batches``.

Check it
--------

The sink is bound with the output column names and types of the plan. An
``Unknown`` type passes through as ``Unknown``. Then every frame the plan
streams is written and ``finalize`` runs. A bind error, a scan error and a write
error each call ``abort`` exactly once and return the error to the caller, and
cancelling the task aborts too.

Every frame must have the columns the sink was bound with. A trace can bring new
fields in a later block, and the run then aborts with an error that names the
first column that differs. Select the columns before the sink.

Read the file back and compare it with the rows the same query prints. A name
no plugin registered fails with ``no sink named '<name>'`` and lists the sinks
it knows, so a typo is visible at once, and a sink that fails mid-way is aborted
once, not twice.

A duql pipeline can end in a sink too, and a stage after it is a parse error.
The pipeline returns one row of the totals, with the columns ``rows`` and
``batches``: ``from data | where dur > 1000 | sink "csv.write" path "out.csv"``.
See :doc:`../../reference/duql`.

What's next
-----------

- :doc:`write-and-test-a-plugin` to build the plugin project and prove it with golden tests.
- :doc:`plugin-results` to run plugins over one scan and read each result table.
- :doc:`plugin-async-io` to do file and network work from a plugin with coroutine tasks.
