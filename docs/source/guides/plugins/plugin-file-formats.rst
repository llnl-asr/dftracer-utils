:description: Teach the engine to read a new file kind from a plugin, index it and explain and plan its scan.

Add a file format to a plugin
=============================

Let the engine scan a file kind it does not know.
The engine asks every reader to score a file, picks the highest and scans the file through it, so every op works on the file without knowing its format.
This page also covers indexing a format, explain output and scan planning.

Before you begin
----------------

- A plugin that builds and loads. :doc:`plugin-basics` writes one.

Steps
-----

1. Write a format class with a probe, a schema, chunks and a scan.
2. Give each chunk a token so the index can prune it.
3. Add explain and plan hooks.

File formats (DFTU_SVC_FILE_FORMATS)
------------------------------------

A file format teaches the engine to read a file kind it does not know. The
engine asks every reader for a score, picks the highest, and scans the file
through it.

The built-in trace reader is one of the readers, named ``jsonl``.
It scores 50 for a gzip file (by its magic bytes) and for a text file whose
first lines are JSON objects.
It scores 10 for an empty file.
A format that scores above 50 wins such a file, and a format at exactly 50 ties with it.
The probe reads only the first 4 KiB of the file.
The same probe picks the reader for
``Indexer``, ``TraceViewer`` and ``scan_file``.
The call is ``LazyFrame::scan_file(path)`` from C++ and
``dftu_lazyframe_scan_file(path, NULL, 0, &lf)`` from C.
The planning, the columns and the result are the ones ``LazyFrame::scan`` gives.
So every op works on the file without knowing its format.

A ``dftu_file_format_vt`` (``plugins/abi/file_formats.h``) is:

- ``probe(self, head, n, path)`` returns 0 to 100. The head is the first 4 KiB
  of the file, read once for the whole choice. The highest score above 0 wins.
  Two readers at the same top score, the built-in one included, are an
  error that names both.
  So a format must not claim a file another one claims equally well. Nothing above 0 is ``NotFound``, "no format claims <path>".
  ``extensions`` is a hint only.
- ``open(ctx, self, path, &file)`` opens the file, ``schema(ctx, file,
  &out)`` fills a ``dftu_schema`` with its names and types, and
  ``chunks(ctx, file, &n)`` says how many pieces of the file can be scanned
  independently, at least 1.
- ``chunk_stats(ctx, file, chunk, &out)`` is optional (NULL for none) and
  gives the row count of one chunk, -1 when it does not know. The host does not
  call it yet; it is a hint for a planner.
- ``scan(ctx, file, chunk, host, req, out_pushed, &cursor_self, &cursor_vt)``
  opens one chunk's cursor. ``req`` is the provider ``dftu_scan_request``:
  projection, filters, limit and memory budget. The format honors what it
  can and answers per filter how completely it did it
  (``DFTU_PUSHED_NO`` / ``INEXACT`` / ``EXACT``); the host re-applies
  anything short of exact. Every chunk of one scan must report the same
  votes, so a filter counts as pushed only when all chunks took it, and a
  chunk that disagrees fails the scan.
- ``chunk_token(ctx, file, chunk, &token)`` is optional (NULL for none), the
  last field of the vtable, so a plugin built before it loads and runs
  unchanged. It names chunk ``chunk`` by what is in the file, such as the byte
  offset of the chunk or the number of its row group, and is described under
  "Indexing a file format" below.
- ``close(file)`` and ``destroy(self)``, each called once.

The engine walks the chunks of a scan in order, one cursor at a time. The file
stays open while any plan or cursor made from it lives.
The plugin's library stays loaded for as long as they do.
So a plan keeps working after the plugin set is dropped.
After that a new ``scan_file`` no longer finds the format. A negative status from ``probe``, ``open``, ``schema``, ``chunks`` or
``scan`` surfaces to the caller with the message the callback set on the ctx.

In C++, derive from ``pl::FileFormat<F>`` (``plugins/plugin/file_format.h``)
and call ``.file_format<F>()`` on the builder. The trampolines hold no catch: a
callback returns a ``dstd::Result``, which becomes its status and message, so a
callback that throws terminates the process.

.. code-block:: cpp

   #include <dftracer/utils/plugins/plugin.h>
   namespace pl = dftracer::utils::plugins;

   class Rows : public pl::FileFormat {     // a file of "<id> <name>" lines
    public:
       std::int32_t probe(dstd::ByteView head,
                          dstd::CStringView path) override {
           (void)path;
           return head.size() >= 4 &&
                          std::memcmp(head.data(), "TOY1", 4) == 0
                      ? 90
                      : 0;
       }
       dstd::Result<dstd::UniquePtr<pl::FormatFile>> open(
           dstd::StringView path) override;
   };

   class File : public pl::FormatFile {     // the parsed rows
    public:
       void schema(pl::SchemaBuilder& out) const override {
           out.add("id", pl::TypeId::Int64, false);
           out.add("name", pl::TypeId::String);
       }
       std::uint64_t chunks() const override { return 2; }
       dstd::Result<pl::ScanResult<pl::FormatCursor>> scan(
           std::uint64_t chunk, const pl::ScanView&) override;
   };

   return plugin(ctx, h, config).file_format<Rows>().fold<MySlice>().build(out);

``examples/plugins/csv_reader.cpp`` is a complete format.
It does these things:

- It claims a file whose name ends in ``.csv`` and whose first line reads as a CSV header.
- It names its columns from that line.
- It types each column from its data.
  The type is int64 when every cell is a whole number, double when every cell is a number and string otherwise.
- It splits the rows into chunks of 1024 so the chunks scan in parallel.
- It keeps exactly the projected columns.
- It votes on no filter.

Its golden test is
``examples/plugins/tests/csv_reader/basic.test``.

Indexing a file format
----------------------

``Indexer::open`` takes the path of a file that a
registered format claims.
The probe is the same one ``scan_file`` uses.
Name the file, since a directory contributes only the trace files it holds.
It builds the index the trace files get.
This is the zonemap, bloom, counts and postings of ``IndexerOptions::
extensions``, and every registered plugin index extension that takes columns.
The format is the reader, and one chunk of the format is one granule.
The host scans the chunk and collects it as one frame.
The summaries of each column of the frame become granule ``chunk``.
The index is written under
``index_dir`` as for any trace.
``Indexer::status`` and ``build`` treat these files like the others.

A directory given to ``Indexer::open`` contributes only
the files that match the trace patterns (``.pfw``, ``.pfw.gz`` and the like).
So a format's files are never found by listing a folder.
Pass each of them by its path.

``chunk_token`` makes the granules mean something later. A token is a 64-bit
value that identifies one chunk of one file by its bytes. It is the same for the
same bytes, and it increases from one chunk to the next, which a host checks
when it opens the file. The host stores the tokens next to the summaries. A
format that leaves ``chunk_token`` NULL has chunks the index cannot name, so
the whole file is one granule: the index can rule out the file, never one of
its chunks.

The index records, per file, the format name, the settings of the summaries,
and the size and mtime of the file.
A file is indexed again, and only that file, in these cases:

- Its size or mtime changed.
- Another format or the built-in trace reader claims it.
- The format is registered under another name.
- The plugin that registers the format declares another version.
- The extensions or the bloom settings changed.
- A plugin index extension is registered that the file's index lacks.

The index of another file, or of a
file under another folder that shares the ``index_dir``, is not read or removed.

``LazyFrame::scan_file(path, index_dir)`` uses the index.
An empty ``index_dir`` looks beside the file, as the tools do.
The same argument is
``dftu_lazyframe_scan_file(path, index_dir, index_dir_len, &lf)`` from C.
Pass NULL and 0 for the default.
The string is borrowed and copied.
From Python it is ``dftracer.utils.scan_file(path, index_dir="")``.

The comparisons ``column <, <=, >, >=,
== literal`` of the filters of the scan, joined by AND, are asked of the
summaries of each chunk.
The chunks that none of them can hold a row for are never scanned.
``scan`` is not called for them.
No other filter shape prunes.
Nothing is skipped without evidence.
These files are read in full:

- A file with no index.
- A file that changed since it was indexed.
- A file another reader indexed.
- A file whose ``chunk_token`` values are not the stored ones.

The filters are always applied again to the rows.
So a scan gives the same rows with or without the index.
As the first chunk to scan is no longer chunk 0, its votes are
the votes of the scan.
``tests/plugins/chunked_format_plugin.c`` is a complete
format with tokens, and the same format without them.

A C++ format gives its chunks tokens by naming its file class and giving it a method.
Put ``using File = MyFile;`` in the ``FileFormat`` class.
The method is
``dstd::Result<std::uint64_t> MyFile::chunk_token(std::uint64_t chunk)``.
``PluginBuilder::file_format<F>`` then sets the ``chunk_token`` entry, and
leaves it NULL for a class without both. ``tests/plugins/
sdk_chunked_format_plugin.cpp`` is an example.

Explain and counters
--------------------

A plugin source, file format and node can say what it
plans, and add to named counters while a plan runs. Both are optional and need
no registration beyond the vtable.

``dftu_source_vt::explain(ctx, self, req, out)``,
``dftu_file_format_vt::explain(ctx, file, req, out)`` and
``dftu_node_vt::explain(ctx, self, args, out)`` are the last field of each
vtable, so a plugin built before them loads unchanged.

A source and a format get
the ``dftu_scan_request`` that ``LazyFrame::explain`` builds for the plan.
It has the same projection, filters and limit a scan gets.
A node gets its ``dftu_op_arg``.
Both are borrowed for the call and nothing is opened or read.
The plugin calls ``out->add(out->self, key, key_len, value, value_len)`` once per
line.
The host copies both strings, so they need not outlive the call.
A hook states what the plugin would do, such as the filters it accepts, the chunks it reads or an
option that shapes the scan. A NULL hook adds nothing, and a hook that fails
adds nothing and logs its message. A format also gets a ``chunks=K of N read``
line from the host, the chunks its index keeps.

.. code-block:: text

   scan [id, v]
     provider 'explain_plugin.src': filters_offered=1; filters_accepted=1; columns=2
   filter
   op explain_plugin.pass
     node 'explain_plugin.pass': mode=pass

``dftu_counter(ctx, "morsels", 1)`` adds to
the counter ``name`` of the source, format or node whose callback makes the call.
Use ``dftu_counter_n`` to pass a length.
``dftu_ctx_vt::counter`` is the last field of the ctx vtable.
The inline helper checks that the host has it, so a plugin calls it without a check.
Call it from ``scan`` and ``next``, once per morsel or chunk and not per row.
Outside ``LazyFrame::explain_analyze`` the call does nothing (a null check).
An analysis makes counters of its own and hands them to the scans and nodes it opens.
Each cursor keeps a reference, so the counters live as long as anything adds to them.

Two analyses at once on two threads each count only their own run.
A plain run of the same plugin beside an analysis adds to nothing.
The other side of a join, a cross join or a concat counts too, and so do its own direct partners.
A partner plan that a partner collects in batches is read without the analysis.
So its plugins add nothing, and the stage lines show only the main chain.
Call the helper only inside the callback.
The ``ctx`` is valid for that call only.
The SDK's ``plugins::counter`` does nothing on a thread that is in no callback.

``LazyFrame::explain_analyze()`` (Python ``explain(analyze=True)``,
``dftu_lazyframe_explain_analyze``, and ``explain analyze`` in duql) runs the plan
to its end, drops the rows and appends what it measured:

.. code-block:: text

   analyze:
     pushed filter 0: inexact
     scan: rows out 6, time (incl. inputs) 0.1 ms
     filter: rows in 6, rows out 4, time (incl. inputs) 0.2 ms
     op explain_plugin.pass: rows in 4, rows out 4, time (incl. inputs) 0.2 ms
     counter explain_plugin.pass.frames: 2
     counter explain_plugin.src.morsels: 2
     counter explain_plugin.src.rows: 6

``pushed filter`` is what the source voted for each filter it was offered
(``exact``, ``inexact`` or ``no``), the same votes the scan acts on. A stage's
time (incl. inputs) includes the stages below it, since each pulls from the one before. A
counter line is ``<registered name>.<counter>``.

A C++ plugin adds the hooks to its class:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Class
     - Hook
   * - A source
     - ``dstd::Result<void> explain(const ScanView&, const ExplainOut&) const``
   * - The file class of a format
     - The same, not const (``using File = MyFile;``, as for ``chunk_token``).
   * - A node
     - ``dstd::Result<void> explain(const OpArgs&, const ExplainOut&) const``

``PluginBuilder`` sets the vtable entry for a class that has the method.
``plugins::counter("rows", n)`` adds to a counter from inside any SDK callback.
``tests/plugins/explain_plugin.c`` is a C plugin with the hooks and counters, and ``tests/plugins/sdk_explain_plugin.cpp`` a C++ one.

Plan and plan_duql
------------------

A source and a file format can plan a scan before it opens a cursor.

- ``dftu_source_vt::plan(ctx, self, req, out)`` and ``dftu_file_format_vt::plan(ctx, file, req, out)`` come after ``explain`` at the end of each vtable.
- So a plugin built before them loads unchanged.
- A plugin without ``plan`` behaves as before: its votes come from ``scan``.

The host calls ``plan`` once per scan, before ``scan``, with the same ``dftu_scan_request`` a scan gets, and also once for an explain.
The plugin fills ``out``, a ``dftu_plan_result``:

- ``votes`` has one entry per filter, pre-filled ``DFTU_PUSHED_NO``. A value
  outside ``DFTU_PUSHED_NO``, ``DFTU_PUSHED_INEXACT`` and ``DFTU_PUSHED_EXACT``
  reads as ``DFTU_PUSHED_NO``.
- ``cost`` is the relative price of the scan, one unit about one row read and
  decoded. It is comparable only between plans of one plugin, and a negative or
  NaN value means unknown (the pre-filled value is -1).
- ``est_rows`` is the number of rows the scan gives after the filters it voted
  ``DFTU_PUSHED_EXACT``; a negative value means unknown (pre-filled -1).
- ``token`` is a ``uint64`` that the host stores and hands back unchanged in
  ``dftu_scan_request::plan`` (the same ``dftu_plan_result``, borrowed for the
  call; NULL when the plugin has no plan hook). It carries the work of planning
  to ``scan``. The host never frees it, and ``scan`` may not run at all (an
  explain plans without scanning), so a token names state that needs no release.

The votes of a plan are the votes of the scan.
The host decides before it scans which filters stay above the scan.
It ignores what ``scan`` writes to ``out_pushed``.
A scan therefore applies exactly the filters its plan voted ``DFTU_PUSHED_EXACT``.
For a file format the plan holds for every chunk of the scan.
So the host does not compare the votes of the chunks, and each ``scan``
call gets the plan in its request.
A failing plan fails the query with the status and the message of the plugin.
An explain has no error to return, so it prints the message in place of the plan.

The ctx of a plan call is valid for the call only, and ``dftu_counter`` works inside it.

``explain`` prints the plan after the lines of the plugin's own ``explain``
hook, so a plugin that has neither hook prints nothing and one that has ``plan``
prints a line for its source:

.. code-block:: text

   scan [id, v]
     provider 'plan_plugin.src': plan_votes=exact; plan_cost=10; plan_est_rows=4
   filter

The host calls ``plan`` before the ``explain`` hook, so that hook gets the
plan in ``req->plan`` (NULL when the plugin has no plan hook or the plan failed).
The host does not use ``cost`` and ``est_rows`` to choose anything.
No part of the planner chooses between sources or join sides by size today.
The right side of a join is always the build side.
So the two numbers are for explain and for the plugin's own tooling.

``dftu_source_vt::plan_duql`` and ``dftu_file_format_vt::plan_duql`` are for a
plugin that reads duql. The host says the filters it can in duql and calls
``plan_duql(ctx, self, req, q, out)`` in place of ``plan``. ``q`` is a
``dftu_plan_duql`` with these fields:

- ``text`` is the conjunction of those filters as one duql condition.
  The filters are joined by ``and`` and a compound filter is in parentheses.
  A column is named by its schema name and quoted with backticks when it is not a plain word.
- ``text_len`` is its length.
- ``filter_index[i]`` for ``i < n_filters`` is the index in ``req->filters`` of the i-th conjunct.

``req`` still carries every filter.
So a filter the host could not say stays visible, and the votes in ``out`` are indexed by ``req``.

The duql the host says is a column against a number or a string (``> >= < <= == !=``).
It also says ``in`` a list of integers, floats or strings, ``is null`` and ``is not null``.
On a string column it says ``contains``, ``starts_with``, ``ends_with`` and ``like``.
It says ``and``, ``or`` and ``not`` over those.

A filter outside that set is not in the text.
Such filters are a regular expression, arithmetic, a column against a column, a NaN and an unsigned number above ``int64``.
An unsigned literal that fits an ``int64`` reads as the signed one, which means the same value.
When no filter can be said, the host calls ``plan`` if the plugin has it, and otherwise there is no plan.
Parsing the text is the plugin's work.

A C++ plugin adds the hooks to its class.
A source has these methods:

.. code-block:: cpp

   dstd::Result<PlanResult> plan(const ScanView&) const
   dstd::Result<PlanResult> plan_duql(const ScanView&, dstd::StringView text,
                                      dstd::Span<const std::int32_t> filter_index) const

The file class of a format (``using File = MyFile;``) has the same, not const.

``PlanResult`` holds ``votes`` (a ``dstd::Vector<Pushed>``), ``cost``, ``est_rows`` and ``token``.
``ScanView::plan`` is the answer in ``scan``.
``PluginBuilder`` sets the vtable entries for a class that has the methods.
``tests/plugins/plan_plugin.c`` is a C plugin with ``plan`` and ``plan_duql``, and ``tests/plugins/sdk_plan_plugin.cpp`` a C++ one with a source and a format.

What's next
-----------

- :doc:`plugin-index-extensions` adds index evidence for typed columns.
- :doc:`plugin-async-io` registers a sink that writes a plan's output.
- :doc:`write-and-test-a-plugin` proves a format with golden tests.
- :doc:`inter-plugin-comms` passes values between plugins.
- :doc:`../../cpp_api/plugins` lists the host services behind each accessor.
