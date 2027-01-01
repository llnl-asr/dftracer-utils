:description: Do file, network and blocking work from a plugin finalize with coroutine tasks, and write trace or gzip output through the host.

Run async work and write output from a plugin
=============================================

Move blocking work out of the batch loop.
A plugin keeps ``step`` CPU-bound and does its file and network work in ``finalize``, as a task the host awaits.
This page also covers the host writers for trace and gzip output, and sinks.

Before you begin
----------------

- A plugin fold that builds and loads. :doc:`plugin-basics` writes one.

Steps
-----

1. Return a task from ``finalize`` and ``co_await`` the I/O calls.
2. Offload blocking calls to a pool worker.
3. Write a trace or gzip file through the host writers.
4. Register a sink that writes the output of a plan.

Async work and I/O
------------------


``on_batch`` / ``step`` is always synchronous. It returns its status (or
nothing, for ``step``) and stays CPU-bound. Only ``on_finalize`` may set
``*pending`` to a task for overlapped I/O or a custom fan-out; the host awaits
it before considering the fold done. Offload real blocking work through the
task service (``JobWhere::Blocking``; ``DFTU_JOB_BLOCKING`` in C), never inside
``on_batch``.

A task is owned by whoever awaits it: the host, once the task comes back
through ``*pending`` or a ``drive`` wait slot. A plugin must hand back every
task it starts, also on an error return. The first error of a combinator
cancels and awaits the tasks it no longer needs before it finishes, and a
cancelled task reports ``DFTU_E_CANCELLED``.

``dftu_svc_task::test`` tells without waiting whether a task has finished (1 or
0). ``dftu_svc_task::cancel`` asks a task to stop and returns at once; the task
still completes exactly once, with ``DFTU_OK``, ``DFTU_E_CANCELLED`` or another
error, and its owner still awaits and frees it. A cancel of a finished task
does nothing. Both calls use no state of the host handle, and ``test`` gives
``DFTU_E_INVALID`` for a NULL task.

A task is reference counted so that another thread can cancel it.
It starts with one reference, the owner's.
A thread that holds a reference calls
``dftu_svc_task::retain`` and then hands the task to another thread.
That thread may call ``test`` and ``cancel`` on it and calls ``dftu_svc_task::release`` when it
is done.
Call ``retain`` before the handoff and never from the receiving thread.

The reference rule is that ``test``, ``cancel`` and ``retain`` are valid only while the
caller holds a reference.
No thread uses the task after its own ``release``.
A cancel may complete the task on another thread, but the task stays valid until
the last reference goes, so the cancel never touches freed memory.
``run`` drops the owner's reference in every case.
So it frees the task unless another thread still holds one.
The last ``release`` frees it.

.. tab-set::

   .. tab-item:: C++ (SDK)

      Give the Slice an ``on_finalize(Host) -> Task`` method (instead of
      ``finalize``) and the SDK detects the coroutine signature.
      Inside it, ``co_await`` the async accessors.

      ``Io`` (from ``Host::io()``) wraps the full backend surface:

      - ``open`` / ``close`` / ``read`` / ``write`` / ``pread`` / ``pwrite`` / ``fsync`` / ``ftruncate`` / ``fstat``
      - The vectored ``readv`` / ``writev`` / ``preadv`` / ``pwritev``
      - ``lseek`` and ``sendfile``
      - The socket ops ``socket`` / ``connect`` / ``bind`` / ``listen`` / ``accept`` / ``recv`` / ``send`` / ``sendv`` / ``shutdown`` / ``close_socket``

      A file or a socket is a ``std::int64_t``, and -1 is none.
      Close a file with ``close`` and a socket with ``close_socket``.

      Run and compose tasks:

      - ``Host::spawn`` runs a callable on a pool worker.
        Pass ``JobWhere::Blocking`` for a call that blocks, so the worker gives back its run permit.
      - ``Host::all`` awaits several spawned tasks together.
      - A step after a task is the next ``co_await``.
      - Typed jobs (``job.h``, ``make_job<In, Out>``) pipe with ``|`` and fan out with ``when_all`` / ``when_any``.
        See :doc:`compose-ops`.

      Failure ends the ``Task`` with its error:

      - A call the host refuses, or a task that fails, ends the ``Task``.
        The ``co_await`` does not return, the host reports the status and message, and the frame is destroyed.
        That gives back every task its locals still own.
      - ``co_await op.expected()`` returns the failure as a ``dstd::Result`` instead and the ``Task`` goes on.
      - A ``Task`` ends when its body ends, or fails with ``co_await fail(error)``.
      - ``co_await`` on a ``dstd::Result`` gives its value or ends the ``Task`` the same way.
      - In a plain function, use ``DFTRACER_UTILS_TRY(decl, expr)`` and ``DFTRACER_UTILS_TRY_VOID(expr)`` from ``dstd/result.h``, which return the error.

      .. code-block:: cpp

         #include <dftracer/utils/plugins/plugin.h>

         using namespace dftracer::utils;
         using namespace dftracer::utils::plugins;

         struct Note {
             explicit Note(const Config&) {}
             void step(const Batch&, Host) {}
             void merge(Note&) {}

             Task on_finalize(Host h) {
                 std::int64_t file = -1;
                 dstd::OpenOptions options;
                 options.access = dstd::Access::Write;
                 options.creation = dstd::Creation::AlwaysNew;
                 co_await h.io().open("/tmp/out.bin", options, &file);
                 std::int64_t n = 0;
                 const char msg[] = "done";
                 // A failed write must not skip the close.
                 auto wrote = co_await h.io()
                                  .write(file,
                                         dstd::ByteView(msg, sizeof(msg) - 1),
                                         &n)
                                  .expected();
                 co_await h.io().close(file);
                 co_await std::move(wrote);
             }
         };

         DFTU_PLUGIN("note", "1.0",
                     [](PluginBuilder& p, const Config& config)
                         -> dstd::Result<void> {
                         (void)config;
                         p.fold<Note>();
                         return {};
                     })

   .. tab-item:: C (raw ABI)

      Fetch two services:

      - ``DFTU_SVC_IO`` for the ``dftu_io`` calls.
        Each starts a ``dftu_task`` and hands it back through an out-parameter.
        The out-slot must outlive it.
      - ``DFTU_SVC_TASK`` for jobs (``job`` / ``then`` / ``all`` / ``any`` / ``map`` / ``start``), ``spawn`` and ``drive``.
        The SDK's coroutine adapter uses ``drive``.

      Set ``*pending`` from ``on_finalize`` only.
      ``on_batch`` returns its status.

      .. code-block:: c

         static int64_t file = -1;

         static dftu_status on_finalize(dftu_ctx* ctx, void* slice,
                                        const dftu_plugin_host* host,
                                        dftu_task** pending) {
             (void)slice;
             const dftu_io* io =
                 (const dftu_io*)host->get_service(host->h, DFTU_SVC_IO);
             dftu_open_options options = {0};
             if (!io) return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no io service");
             /* the task the host awaits; its status is the open's status. A task
                that follows it writes to the file and closes it. */
             options.struct_size = sizeof(options);
             options.access = DFTU_ACCESS_WRITE;
             options.creation = DFTU_CREATION_ALWAYS_NEW;
             options.mode = 0644;
             return io->open(ctx, host->h, "/tmp/out.bin", &options, &file,
                             pending);
         }

``DFTU_SVC_IO`` also has these calls:

- ``unlink``, ``rmdir``, ``rename``, ``mkdir``, ``linkat``, ``symlinkat`` and ``fadvise``
- ``sendmsg``, ``recvmsg`` and ``poll_add``
- ``statx``, ``fallocate``, ``sync_file_range``, ``splice``, ``openat2``, the four ``xattr`` calls, ``tee`` and ``pipe``

The host copies each path, name, socket address and options struct when called.
A buffer, a buffer array, a message header or a result slot stays valid until the task finishes.
The files, sockets, buffers, addresses and flags are types of the plugin interface, not of the system, so a plugin that uses only them compiles on every system.

The call returns ``DFTU_E_INVALID`` and starts no task for these inputs:

- A NULL path, name, address, ``msg`` or ``how``, or a NULL slot for the task or for a new file or socket.
- A wrong ``struct_size`` of the options, or an address of more than 128 bytes.
- A position of more than ``INT64_MAX`` in ``pread``, ``pwrite``, ``preadv`` and ``pwritev``.
- A negative buffer count, or a NULL buffer array with a count over 0.
- An enum value or a message flag that the host does not know.

``readv``, ``writev``, ``lseek``, ``sendfile``, ``fadvise``, ``linkat``, ``symlinkat``, ``sendmsg``, ``recvmsg`` and ``poll_add`` need Unix.
``statx``, ``fallocate``, ``sync_file_range``, ``splice``, ``openat2``, the ``xattr`` calls, ``tee`` and ``pipe`` need Linux.
Elsewhere the call returns ``DFTU_E_UNSUPPORTED`` and starts no task.

From C++ the SDK spells these types:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Use
     - SDK type
   * - A path or a name
     - ``dstd::CStringView``
   * - A buffer in
     - ``dstd::ByteView``
   * - A buffer out
     - ``dstd::MutableByteView``
   * - The pieces of a vectored call
     - A span of ``Buffer`` for a write or a send, each made from a ``dstd::ByteView``.
       A span of ``MutableBuffer`` for a read, each made from a ``dstd::MutableByteView``
   * - The ``open`` options
     - ``dstd::OpenOptions``
   * - A socket address
     - ``SocketAddress``, made from the bytes of a ``sockaddr_in`` or another
   * - The socket choices
     - ``SocketFamily``, ``SocketKind``, ``ShutdownSide`` and ``MessageFlags``
   * - The ``openat2`` arguments
     - ``OpenHow``
   * - The two stat results
     - ``Stat`` and ``Statx``

``DFTU_SVC_FS`` (``Host::fs()``) is the runtime file system layer.
Its calls are:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Kind
     - Calls
   * - Whole files
     - ``read_file``, ``write_file``
   * - Byte ranges
     - ``read_at``, ``write_at``
   * - Directories and paths
     - ``list_dir``, ``find_all``, ``exists``, ``create_directories``, ``remove``
   * - Metadata
     - ``stat_batch``

Each call copies its paths and starts a task.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Call
     - Result
   * - ``read_file``
     - Host-owned bytes that the plugin frees through ``free_fn``.
   * - ``list_dir``, ``find_all``
     - A host-owned ``dftu_path_list``, read with ``list_count`` and ``list_entry`` and freed with ``list_free``.
       The SDK ``PathList`` does that.
   * - ``stat_batch``
     - One stat and one status per path.
       A missing path is ``DFTU_E_NOT_FOUND`` in its slot, not a failed task.

From C++ the SDK spells these types:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Use
     - SDK type
   * - A path
     - ``dstd::CStringView``
   * - A buffer
     - ``dstd::ByteView`` or ``dstd::MutableByteView``
   * - The result slots
     - ``FileStat`` and ``StatStatus``
   * - The ``find_all`` options
     - ``FindOptions``
   * - A reported bool
     - ``Flag``

``DFTU_SVC_JSON`` and ``DFTU_SVC_YAML`` (``Host::json()``, ``Host::yaml()``) serve one table type, ``dftu_svc_format``.
So a plugin reads and writes either format with the same calls.
The calls are synchronous.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Item
     - Rule
   * - ``parse``
     - Copies the text and gives a ``dftu_doc``.
   * - ``root``
     - Gives its ``dftu_value`` tree, built once and valid until ``doc_free``.
       The SDK ``Doc`` frees it, and hands the root over as a ``ConfigValue``.
   * - A parse error
     - ``DFTU_E_PARSE`` with the message ``line:column: reason``.
   * - A JSON number
     - ``I64`` or ``F64``.
   * - A YAML scalar
     - Untyped text, so it is ``STR``.
       It is ``NULL`` for an empty value, ``~`` or ``null``.

The writer streams these calls:

- ``begin_object`` and ``end_object``
- ``begin_array`` and ``end_array``
- ``key``
- ``i64``, ``f64``, ``str``, ``boolean``, ``null`` and ``raw``

``finish`` gives the text as ``dftu_bytes`` that the plugin frees through ``free_fn``.
A call that breaks the grammar, such as a value in an object without a key, returns ``DFTU_E_INVALID`` and a message, and leaves the writer as it was.
Per-event JSON is not in this service.
The host columns read it.

``DFTU_SVC_MEMORY`` (``Host::memory()``, ``dftu_svc_memory``) is the host's
memory manager lent to a plugin. Every loaded plugin has one pool, named after
the plugin, so the bytes of its blocks and reservations show in the pool gauges
under that name. ``alloc``, ``realloc`` and ``free`` take the size and the
alignment and keep no header.
A block still live when the plugin unloads is
reported as a leak.

A slice that holds growing state reserves it instead of
reporting a size.
``reserve`` opens a reservation, ``try_grow`` adds bytes and
``shrink`` and ``release`` give them back.
The SDK ``Reservation`` releases in its destructor.
``try_grow`` is all or nothing.
Past the scan's memory budget
or the process budget it returns ``DFTU_E_NO_MEMORY`` with a message and leaves
the reservation as it was.

Before it fails, the host calls the reclaimer set
with ``set_reclaimer`` once with the number of bytes missing.
The reclaimer
frees that much of the slice (writes part of it out, compacts, drops a cache)
and returns how many bytes it freed.
The host takes that off the reservation,
and the grow then succeeds when that made room.
A reservation the plugin leaves
at unload is released by the host, which logs an error.

The run-time host that a fold callback receives serves the service.
So does the host that a provider's ``scan`` or a node's ``open`` receives (see "The cursor host" in
:doc:`plugin-sources-nodes`).
The build-phase host does not.
``dftu_ctx`` scratch stays the tool
for short per-call buffers.

A host utility is reached as a named op instead (``Host::run_op("dftu.hash.fnv1a", {column})``, ``DFTU_SVC_OPS``).

Every ``dftu_svc_task`` call has an SDK form, so async composition needs no raw ABI.
The SDK forms are ``Host::spawn``, ``Host::tasks()`` and the typed ``Job`` in ``job.h``.

``dftu_svc_task::run`` blocks until a task ends, frees it and returns its status.
A node's input cursor uses it, since a node has no host to await with.
It uses no host state, so a plugin may keep the service pointer after the factory returns.

Output writers
--------------


Two writer groups exist. The **trace writer (DFTU_SVC_TRACE)** appends events to
a gzip ``.pfw.gz`` and has an SDK wrapper on ``Host``; the index is built lazily
on first read, not at close.

.. tab-set::

   .. tab-item:: C++ (SDK)

      ``Host::trace_open_write`` / ``trace_write`` / ``trace_close``, plus
      ``trace_read`` to scan an existing (auto-indexed) trace.

      .. code-block:: cpp

         dstd::Result<void> step(dataframe::FrameView b, Host h) {
             DFTRACER_UTILS_TRY(TraceWriter w,
                                h.trace_writer("/tmp/out.pfw.gz"));  // RAII
             DFTRACER_UTILS_TRY_VOID(w.write(b));
             return w.close();
         }

   .. tab-item:: C (raw ABI)

      .. code-block:: c

         const dftu_svc_trace* T =
             (const dftu_svc_trace*)host->get_service(host->h, DFTU_SVC_TRACE);
         dftu_trace_writer* w = NULL;
         T->trace_open_write(ctx, host->h, "/tmp/out.pfw.gz", &w);
         T->trace_write(ctx, host->h, w, df);   /* every row of df, by column name */
         T->trace_close(ctx, host->h, w);

The **file service (DFTU_SVC_FILEIO)** gathers the host's file readers and
writers in one table. A reader or writer handle is owned by the host.
A close call ends it.
The host frees one that the plugin did not close at the end of
the fold.
A gzip writer that was not closed is aborted and its files are
removed.
Calls on one handle must not overlap.

- ``lines_open`` / ``lines_next`` / ``lines_close``: lines of a plain or gzip file.

  - The host detects the ``1f 8b`` magic.
  - Lines run from ``start_line`` to ``end_line`` (1-based, and 0 means the first and the last line).
  - ``lines_next`` gives a batch of borrowed ``dftu_bytes`` that stays valid until the next call.
  - The task status is ``DFTU_END`` at the end of the file.
  - A last line with no newline is a line.
  - A missing file is ``DFTU_E_NOT_FOUND``.
- ``chunks_open`` / ``chunks_next`` / ``chunks_close``: the bytes of a file in
  chunks, borrowed until the next call, ``DFTU_END`` at the end.
- ``gz_open`` / ``gz_append`` / ``gz_close``: a gzip line writer.
  ``gz_append`` copies whole lines (data must end with ``'\n'``, else
  ``DFTU_E_INVALID``); ``gz_close`` gives a ``dftu_gz_summary``.
- ``compress`` / ``decompress``: whole-file gzip.
- ``logical_path`` / ``mtime`` / ``size`` / ``sampled_hash``: file helpers; a
  missing file is ``DFTU_E_NOT_FOUND``.
- The **parallel writer** is a sharded, multi-worker gzip-member output
  (``writer_create`` / ``writer_open`` / ``writer_chunk`` / ``writer_close`` /
  ``merge_shards``). It replaces the former ``dftu.svc.writer`` service.

.. tab-set::

   .. tab-item:: C++ (SDK)

      ``Host::fileio()`` returns a ``Fileio`` with a ``LineReader`` and a
      ``ChunkReader`` that close in their destructors, and a ``GzWriter`` that
      the plugin closes with ``co_await close()`` (one left open is aborted at
      the end of the fold and its files are removed);
      ``co_await reader.next()`` gives the next batch, or ``nullopt`` at the end.
      ``Host::writer`` returns the ``Writer`` of the parallel writer as a
      ``dstd::Result`` (host-owned, nothing to free); ``open`` / ``chunk`` / ``close`` are ``co_await``-able
      AsyncOps, and ``Host::merge_shards`` concatenates shard files into a
      target.
      ``examples/plugins/duration_report.cpp`` is a full plugin that writes its
      report with ``GzWriter``.

      .. code-block:: cpp

         Task on_finalize(Host h) {
             auto reader = co_await h.fileio().lines("/tmp/in.pfw");
             for (;;) {
                 auto batch = co_await reader.next(1024);
                 if (!batch) break;
                 for (std::string_view line : *batch) { /* ... */ }
             }

             auto gz = co_await h.fileio().gz("/tmp/out.pfw.gz");
             co_await gz.open();
             co_await gz.append("{\"name\":\"x\"}\n");
             GzSummary summary = co_await gz.close();

             Writer w = co_await h.writer("/tmp/out2.pfw.gz", /*worker_count=*/4,
                                          /*gzip=*/true);
             co_await w.open();
             co_await w.chunk(/*worker=*/0, std::string_view{"payload"});
             co_await w.close();
         }

   .. tab-item:: C (raw ABI)

      .. code-block:: c

         const dftu_svc_fileio* F =
             (const dftu_svc_fileio*)host->get_service(host->h, DFTU_SVC_FILEIO);
         dftu_line_reader* r = NULL;
         F->lines_open(ctx, host->h, "/tmp/in.pfw", 0, 0, &r);
         /* await F->lines_next(ctx, host->h, r, 1024, &batch, &task) until
            its status is DFTU_END, then: */
         F->lines_close(host->h, r);

         dftu_writer* w = NULL;
         F->writer_create(ctx, host->h, "/tmp/out.pfw.gz",
                          /*num_workers=*/4, /*gzip=*/1, &w);
         /* co-await F->writer_open / writer_chunk / writer_close (tasks) */

Sinks
-----

``DFTU_SVC_FILE_FORMATS`` also takes a sink: an output format that receives
every frame a plan streams, such as a CSV writer. :doc:`write-a-sink` writes one
and calls it from C++, C, Python, ``dftracer_view --sink`` and the duql ``sink``
stage. ``examples/plugins/csv_sink.cpp`` is a complete sink.

What's next
-----------

- :doc:`plugin-ops-udfs` registers ops, UDFs and aggregates the engine can call by name.
- :doc:`compose-ops` pipes typed jobs with ``when_all`` and ``when_any``.
- :doc:`write-a-sink` writes a sink plugin.
- :doc:`../../cpp_api/plugins` lists the host services behind each accessor.
