:description: Open traces in your own web page with the dftracer-utils package for the browser and query them with no server.

Query a trace in a web page
===========================

The package ``dftracer-utils`` for JavaScript runs the query engine inside the browser.
Use it for your own page or dashboard when the user has the trace file and you want no server.

.. code-block:: ts

   import { c, fn, TraceViewer } from "dftracer-utils";

   const file = document.querySelector<HTMLInputElement>("#trace")!.files![0]!;

   const top = await new TraceViewer(file)
     .where(c("cat").eq("POSIX"))
     .group("name", { calls: fn.count(), total: c("dur").sum() })
     .sort("-total")
     .collect();

   for (const row of top.rows()) console.log(row.name, row.calls, row.total);

The file stays on the computer of the user.
The engine reads the parts it needs, in its own threads.

Before you begin
----------------

- Chrome 133, Firefox 135, Safari 27 or later.
- The file ``dftracer-utils-<version>-js.tar.gz`` of a `GitHub release <https://github.com/llnl-asr/dftracer-utils/releases>`_.
  Add it with ``npm install ./dftracer-utils-<version>-js.tar.gz``.
- A server that sends your page over HTTPS or from ``localhost`` with these two headers.
  Without them the browser gives a page no threads.

  .. code-block:: text

     Cross-Origin-Opener-Policy: same-origin
     Cross-Origin-Embedder-Policy: require-corp

With Vite, set the headers in ``vite.config.js``:

.. code-block:: js

   const headers = {
     "Cross-Origin-Opener-Policy": "same-origin",
     "Cross-Origin-Embedder-Policy": "require-corp",
   };
   export default { server: { headers }, preview: { headers } };

Write the query
---------------

Each method adds one stage of duql and gives a new viewer.
Nothing runs before ``collect()``, ``stream()`` or ``explain()``.
You can also write a stage as text, and mix both forms:

.. code-block:: ts

   import { duration, fn, TraceViewer } from "dftracer-utils";

   const slow = new TraceViewer([rank0, rank1])
     .duql("where dur >= $low", { low: 1000 })
     .bucket(duration(1, "s"), { as: "second" })
     .group("name", { busy: fn.busy() });

   slow.toString(); // the duql text

A query written as text has no column types.
Name them yourself, as in ``.duql<{ name: string; dur: number }>("select name, dur")``.

Read the answer
---------------

``collect()`` gives a ``DataFrame`` with the whole answer.

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Call
     - Gives
   * - ``df.rows()``
     - One object for each row. A missing value is ``null``.
   * - ``df.column("dur")``
     - One column. Numbers are a ``Float64Array``, where a missing value is ``NaN``.
   * - ``df.column("ts", { bigint: true })``
     - Whole numbers over 2\ :sup:`53`, which are an error without it.
   * - ``df.arrow()``
     - The bytes of an Arrow IPC stream, for a library that reads Arrow.

Show the first rows while the trace is read
-------------------------------------------

.. code-block:: ts

   for await (const part of new TraceViewer(file).select("ts", "dur").stream()) {
     draw(part.column("ts"), part.column("dur"));
     if (isFull()) break; // stops the query
   }

To stop a query from outside, pass ``{ signal }`` of an ``AbortController`` to ``stream()`` or ``collect()``.

Ask about the trace itself
--------------------------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Call
     - Gives
   * - ``await viewer.columnInfo()``
     - The columns that a query can name, with their types.
   * - ``await viewer.schemaTree()``
     - The keys of the events as a tree, with types and counts.
   * - ``await viewer.timeUnit()``
     - The unit of ``ts`` and ``dur``, such as ``"us"``.
   * - ``await viewer.flamegraph({ group: "cat" })``
     - A ``DataFrame`` with one row for each path of calls. Only filters can go before it.

Make the next visit fast
------------------------

An index makes later queries on a large trace fast.
Keep it in the storage of the browser with a ``Runtime`` of your own:

.. code-block:: ts

   import { Indexer, Runtime, TraceViewer } from "dftracer-utils";

   const runtime = new Runtime({ storage: true, memoryLimit: "4GB" });
   await new Indexer(file, { runtime }).build(); // does nothing when it is there
   const viewer = new TraceViewer(file, { runtime });

Only one tab of a website can use the storage at a time.
``runtime.shutdown()`` frees it and the memory.

Read a trace from a URL
-----------------------

Pass ``new URL("https://example.org/run.pfw.gz")`` in place of a file.
The server must answer range requests and send ``Last-Modified`` or ``ETag``, or the query fails with the code ``IO``.
Each query asks the server if the file changed, and then reads the new one.
A server of another website must also allow your page with CORS, and expose ``ETag`` when it sends no ``Last-Modified``.

Errors
------

A failed query throws a ``DftracerError``, and its ``code`` tells the reason.
A query that you stop with a ``signal`` throws the reason of that signal.

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Code
     - Reason
   * - ``UNSUPPORTED``
     - The headers are missing, or the browser is too old.
   * - ``BAD_QUERY``
     - The duql is wrong.
   * - ``BAD_FILE``
     - The file is not a trace, or it is damaged.
   * - ``IO``
     - A file, a URL or the storage could not be read or written.
   * - ``OUT_OF_MEMORY``
     - The query needs more than ``memoryLimit``, which is 2 GB unless you set it and 8 GB at most.
   * - ``BUSY``
     - Another tab uses the storage.
   * - ``STOPPED``
     - The runtime was shut down, or it crashed.
   * - ``INTERNAL``
     - A bug. Please report it.

What's next
-----------

- :doc:`../../reference/duql` for each stage and function.
- :doc:`http-server` for traces that are too large to send to a browser.
- :doc:`../../getting-started/installation` for the C++ libraries as WebAssembly.
