:description: Run dftracer_server over a trace directory and query the index from any HTTP client over its JSON REST API, and serve the web UI.

Serve and query traces over HTTP
================================

.. admonition:: Goal
   :class: goal

   Run ``dftracer_server`` over a directory of ``.pfw.gz`` traces and query the
   index from any HTTP client. The server loads or builds sidecar indexes on
   startup, then answers JSON requests over its REST API and serves the
   :doc:`../../trace-viewer` web UI.

This guide is CLI-primary because the server is a compiled binary with no Python binding.
Any HTTP client (``curl``, a browser, or an editor webview) can call the routes.
For every endpoint schema and parameter, see :doc:`../../reference/rest-api`.

Start the server
----------------

.. code-block:: bash

   # Serve ./traces on the default 127.0.0.1:8080
   dftracer_server ./traces

   # Expose on all interfaces (see Access token below), custom port
   dftracer_server ./traces -b 0.0.0.0 -p 9000

   # Keep indexes on fast local disk when traces live on NFS
   dftracer_server ./traces --index-dir /var/cache/dftracer

   # Use 16 worker threads and auto-shutdown after 30 minutes
   dftracer_server ./traces --executor-threads 16 --timeout 30m

The server scans the trace folder on startup, loads or builds the ``.dftindex`` stores, and listens for requests.
It also serves the interactive trace viewer at ``/`` and ``/index.html``.
``--timeout`` bounds total uptime and triggers a graceful shutdown.
Use it when a client such as the VSCode extension closes without stopping the server.

Server flags
~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 25 45

   * - Flag
     - Default
     - Meaning
   * - ``PATH``
     - (required)
     - Trace folder to serve, as the first argument. Must exist.
   * - ``-b``, ``--bind``
     - ``127.0.0.1``
     - Bind address. Use ``0.0.0.0`` to reach it from other hosts.
   * - ``-p``, ``--port``
     - ``8080``
     - Listen port.
   * - ``--index-dir``
     - (falls back to ``PATH``)
     - Directory for the root-local ``.dftindex`` stores.
   * - ``--token``
     - ``""``
     - Access token. When set, every request must present it.
   * - ``--allow-origin``
     - (none)
     - Also let the web pages of this origin read the server. Repeatable, see
       :ref:`server-web-pages`.
   * - ``--checkpoint-size``
     - build default
     - Decompression checkpoint interval (bytes) for auto-indexing. Smaller
       gives finer zoom-in seeks at the cost of a larger index.
   * - ``--member-cache-size``
     - a quarter of the memory budget, at most 1 GB
     - Bytes of decoded gzip members retained to share across concurrent
       queries. ``0`` disables retention.
   * - ``--executor-threads``
     - hardware concurrency
     - Worker threads for concurrent request handling.
   * - ``--timeout``
     - ``0`` (disabled)
     - Shut the server down after this much uptime. Accepts units such as
       ``30s``, ``10m`` or ``1.5h``.

Limit the memory
----------------

On the first start the server reads the traces and builds a summary that the timeline answers from.
The size of that summary and of the decoded-member cache follows the memory budget, which is a third of the available memory unless you set it:

.. code-block:: bash

   DFTRACER_UTILS_MEM_BUDGET=512MB dftracer_server ./traces

A small budget gives the summary wider time buckets, not fewer events.
A deep zoom then reads the trace more often, so it takes longer.
The budget is a target and not a hard limit.
Each worker thread also holds the part of the trace it reads, and the summary keeps at least 4,096 time buckets for each traced thread.
The summary is saved in the index with the detail it was built with.
To get a finer one after you raise the budget, use a new ``--index-dir``.

Security and access token
-------------------------

The server binds to loopback by default, so it is not reachable off-host unless you pass ``-b 0.0.0.0`` or another address.
When you expose it beyond localhost, set an access token:

.. code-block:: bash

   dftracer_server ./traces -b 0.0.0.0 --token "$(openssl rand -hex 16)"

With ``--token`` set, every request must present the token as a ``?token=<TOKEN>`` query parameter or an ``Authorization: Bearer <TOKEN>`` header.
Requests without a valid token receive ``401 Unauthorized``.

.. _server-web-pages:

Web pages that may read the server
----------------------------------

A web page can read the server only when it is a page of the server itself or a webview of desktop VS Code.
A page of any other website gets ``403 Forbidden``.
Tools that are not a browser, such as ``curl`` and Python, send no page address, so only the host name rule below applies to them.

Allow more pages with ``--allow-origin``, once for each origin:

.. code-block:: bash

   dftracer_server ./traces --allow-origin https://my.site
   dftracer_server ./traces --allow-origin 'http://localhost:*'

An origin is the scheme, the host and the port, with no path.
One ``*`` in it stands for any text.
``--allow-origin '*'`` allows every website, so use it only with a token.

Without a token the server also checks the name in the address.
It answers for an IP address, ``localhost``, the names of the machine and the hosts of ``--allow-origin``, and gives ``403 Forbidden`` for any other name.
For a reverse proxy, pass its address, such as ``--allow-origin https://proxy.my.site``.
For VS Code in a browser, pass the address of its webviews.

Walkthrough: create, serve, and query with curl
-----------------------------------------------

This walkthrough starts ``dftracer_server`` over a sample directory and queries it with plain ``curl``.

1. Create a trace directory
~~~~~~~~~~~~~~~~~~~~~~~~~~~

The server serves a **directory**, so place a sample trace inside one:

.. code-block:: python

   import gzip, os

   os.makedirs("traces", exist_ok=True)
   with gzip.open("traces/trace-0.pfw.gz", "wt") as f:
       for i in range(500):
           cat = "POSIX" if i % 2 else "STDIO"
           f.write(
               f'{{"name":"read","cat":"{cat}","pid":1,"tid":1,'
               f'"ts":{1000 + i},"dur":{10 + i},"ph":1,"args":{{}}}}\n'
           )

2. Start the server on a test port
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``dftracer_server`` builds any missing ``.dftindex`` sidecars on startup and prints the listen address:

.. code-block:: console

   $ dftracer_server ./traces -p 8099
   Using trace directory for indexes: ./traces
   ...
   DFTracer server listening on 127.0.0.1:8099
   Trace viewer UI: http://127.0.0.1:8099/
   Serving 1 trace files from ./traces

Leave it running in that terminal and query it from another terminal.

3. Check the global summary and file list
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Start with ``/api/info`` and ``/api/files``:

.. code-block:: console

   $ curl 'http://127.0.0.1:8099/api/info'
   {"file_count":1,"schema":{"id":"dftracer","decoder":"dftracer","fields":{
    "time":"ts","duration":"dur","entity":"pid","lane":"tid","label":"name",
    "entity_name":"pid"}},"time_range":{"min_timestamp_us":1000,
    "max_timestamp_us":2008},"files":[{"path":"./traces/trace-0.pfw.gz","has_bloom_data":true,
    "has_checkpoint_index":true,"min_timestamp_us":1000,"max_timestamp_us":2008}]}

   $ curl 'http://127.0.0.1:8099/api/files'
   {"files":[{"path":"./traces/trace-0.pfw.gz","has_bloom_data":true,
    "has_checkpoint_index":true}],"count":1}

A file that the server cannot index, such as a damaged one, has an ``error`` string there that names the cause.
The server serves the other files, and the viewer shows the failed ones in its status bar.

The trace timestamps run from 1000 to 2008 microseconds.
``schema`` names the record schema the server read the trace with and the field that plays each role.
Because the server reads traces through their schema, the viewer's time, lane, and name fields follow it.

4. Fetch and filter timeline events
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``/api/viz/events`` returns time-windowed, level-of-detail-aggregated events.
``begin``, ``end``, and ``summary`` are required, and ``summary=1`` selects full detail.
Pass a window that covers the trace's real span.
A huge ``end`` such as ``999999999`` sets a coarse duration floor that drops sub-millisecond events in a tiny demo trace:

.. code-block:: console

   $ curl 'http://127.0.0.1:8099/api/viz/events?begin=0&end=1600&summary=1' | head -c 300
   {"events":[{"name":"read","cat":"STDIO","pid":1,"tid":1,"ts":0,"dur":10,
   "ph":1,"args":{}},{"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1,
   "dur":11,"ph":1,"args":{}}, ...

``metadata.count`` is 500, ``ts`` is normalized to start at 0, and ``metadata.global_min_timestamp_us`` (1000) records the offset that was subtracted.
Narrow the result with ``cat`` or a ``duql`` predicate:

.. code-block:: console

   $ curl -s 'http://127.0.0.1:8099/api/viz/events?begin=0&end=1600&summary=1&cat=POSIX' \
       | python3 -c 'import json,sys; print(json.load(sys.stdin)["metadata"])'
   {'begin': 0.0, 'end': 1600.0, 'count': 250, 'limit': 0, 'truncated': False,
    'ts_normalized': True, 'global_min_timestamp_us': 1000}

   $ curl -s 'http://127.0.0.1:8099/api/viz/events?begin=0&end=1600&summary=1&duql=dur%20%3E%3D%20400' \
       | python3 -c 'import json,sys; print(json.load(sys.stdin)["metadata"]["count"])'
   110

5. Request a per-name summary
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``/api/viz/stats`` aggregates by event name over the same time window for the viewer's Analyze tab:

.. code-block:: console

   $ curl 'http://127.0.0.1:8099/api/viz/stats?begin=0&end=1600&summary=1'
   {"count":500,"total_dur":129750.0,"wall":1600.0,"truncated":false,
    "names":[{"name":"read","count":500,"total":129750.0,"avg":259.5,
    "min":10.0,"max":509.0,"coverage":0.0}]}

Query the API
-------------

Every route returns a single JSON response.
Besides ``/api/info`` and ``/api/files``, you can fetch metadata for one file or resolve interned content hashes back to names:

.. code-block:: bash

   curl 'http://127.0.0.1:8080/api/files/info?file=trace-0.pfw.gz'

   # Row set, key column, value column; comma-separate the keys.
   curl 'http://127.0.0.1:8080/api/rowset?name=files&key=fhash&value=path&keys=314c1a1cdb22a136'
   # {"names":{"314c1a1cdb22a136":"/data/train/img_0.npz"}}

Data routes
~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 12 30 58

   * - Method
     - Path
     - Description
   * - GET
     - ``/api/info``
     - File count, schema fields, and time bounds. Param: ``file`` for the
       time bounds of one file.
   * - GET
     - ``/api/files``
     - List the indexed trace files. No params.
   * - GET
     - ``/api/files/info``
     - Metadata for one file. Param: ``file`` (required).
   * - GET
     - ``/api/rowset``
     - Values of a source row set by key. Required params: ``name``, ``key``,
       ``value``, and comma-separated ``keys``. Returns
       ``{"names":{"<key>":"<value>"}}``.
   * - POST
     - ``/api/cancel``
     - Cancel an in-flight request. Param: ``id`` (the request's
       ``X-Request-Id``). Returns ``{"cancelled":true|false}``.

Visualization and provenance routes
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The ``/api/viz/*`` routes back the trace viewer; see :doc:`viz-api` for query guides and :doc:`../../reference/rest-api` for full request and response schemas.
Most routes take a required ``begin`` and ``end`` microsecond window and a ``summary`` level-of-detail knob (``1`` means full detail).
``/api/viz/breaks``, ``/api/viz/proctree``, ``/api/viz/columns``, ``/api/viz/layers``, and ``/api/viz/untimed`` look at the whole trace without a time window.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Path
     - Description and extra params
   * - ``/api/viz/events``
     - Time-windowed, LOD-aggregated events for rendering. Extra: ``pid``,
       ``cat``, ``duql`` (a duql predicate, e.g. ``dur >= 1000``).
   * - ``/api/viz/density``
     - Sub-pixel events bucketed into density blocks. Extra: ``width``
       (default ``1920``); ``summary`` defaults to ``2`` here.
   * - ``/api/viz/breaks``
     - Globally-idle time gaps, multi-run detection and the traced run. Params:
       ``file``, ``ts_normalize`` (default ``1``).
   * - ``/api/viz/counters``
     - Read/write bytes and I/O op counts per time bucket.
   * - ``/api/viz/proctree``
     - Inferred process/fork hierarchy with host, rank, I/O. Param: ``file``.
   * - ``/api/viz/columns``
     - Groupable columns present in the trace. No params.
   * - ``/api/viz/stats``
     - Per-name aggregation over the time range.
   * - ``/api/viz/calltree``
     - Merged flamegraph tree from ts/dur containment. Extra: ``group`` (set
       to ``pid`` to keep processes separate).
   * - ``/api/viz/histogram``
     - Duration distribution: percentiles and log-spaced buckets. Extra:
       ``duql``.
   * - ``/api/viz/layers``
     - Operation-name to category map. No params.
   * - ``/api/viz/untimed``
     - Records written without a clock (``ts`` 0) that the timeline cannot
       place, longest first. Params: ``duql``, ``file``, ``offset`` and
       ``limit`` (default ``1000``, at most ``10000``). No time window.

``GET /api/prov/graph`` returns the provenance graph of entities, activities, and cause/effect edges from dftracer provenance-mode records.
Optional parameters are ``file``, ``io`` defaulting to ``1``, ``all_files`` defaulting to ``0``, and comma-separated ``mounts``.
A machine-readable OpenAPI 3.1 spec is served at ``/api/openapi.json``, and an interactive explorer at ``/api``.

Cancel a slow request
---------------------

Send an ``X-Request-Id`` header with a long-running query, then POST to ``/api/cancel`` with that ID to abort it:

.. code-block:: bash

   curl -H 'X-Request-Id: q42' \
     'http://127.0.0.1:8080/api/viz/calltree?begin=0&end=999999999&summary=1' &

   curl -X POST 'http://127.0.0.1:8080/api/cancel?id=q42'
   # {"cancelled":true}

Indexing
--------

Every trace file without an existing sidecar index is automatically indexed with bloom filters on startup, regardless of file size.
Bloom filters let scans skip chunks that cannot contain matching events.
Checkpoint indexes store byte offsets and decompression state for random access by line number or byte position.
Sidecar ``.dftindex`` stores live in the trace directory (or ``--index-dir`` if specified) and persist across restarts to avoid rebuilding indexes.

Error handling
--------------

The server returns standard HTTP status codes with a JSON error body:

.. list-table::
   :header-rows: 1
   :widths: 28 72

   * - Status
     - Meaning
   * - ``200 OK``
     - Request succeeded.
   * - ``400 Bad Request``
     - Invalid query parameter or filter syntax.
   * - ``401 Unauthorized``
     - Missing or invalid token when ``--token`` is set.
   * - ``403 Forbidden``
     - A web page or a host name that the server does not allow, see
       :ref:`server-web-pages`.
   * - ``404 Not Found``
     - Requested file or endpoint does not exist.
   * - ``500 Internal Server Error``
     - Unexpected server error; check server logs.

Error responses include a JSON message:

.. code-block:: json

   {
       "error": "File not found: trace.pfw.gz"
   }

Performance and client timeouts
-------------------------------

The server uses coroutine-based concurrency; set ``--executor-threads`` to match your CPU core count for higher throughput.
Event filtering streams through bloom indexes and partial reads to keep scan memory low.
Each response is still built as one JSON body once the scan completes, rather than streamed in chunks.

A ``/api/viz/*`` request holds the connection open while scanning chunks before writing response bytes.
Clients should set a receive timeout of at least 15 seconds to handle the worst-case index-warmup path.
That matches the bundled integration tests, which raised the limit from 2 seconds.
The server enforces no global request timeout (``with_global_timeout(0)``); cancel slow requests with ``POST /api/cancel?id=<X-Request-Id>``.

To speed up visualization queries:

- Use narrow time ranges on ``/api/viz/events``.
- Apply ``cat``, ``pid``, ``tid``, or ``duql`` filters to scan fewer events.
- Use ``limit`` for pagination and higher ``summary`` levels to aggregate short events.
- Pass ``lanes`` filters to reduce network payload size.

See also
--------

- :doc:`../../reference/rest-api` for every endpoint, parameter, and response schema.
- :doc:`viz-api` for visualization routes and result caching.
- :doc:`../../trace-viewer` for the web UI the server hosts at ``/``.
- :doc:`../core/duql` for the predicate language accepted by ``duql``.
- :doc:`../../cli` for offline CLI tools such as ``dftracer_view``.
