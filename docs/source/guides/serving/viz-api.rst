:description: Drive the /api/viz/* routes directly to build your own timeline, density plot, or flamegraph over a served trace directory.

Query the visualization API
============================

.. admonition:: Goal
   :class: goal

   Drive the ``/api/viz/*`` routes directly, the way the bundled
   :doc:`../../trace-viewer` does, to build your own timeline, density plot, or
   flamegraph over a served trace directory. This guide assumes
   ``dftracer_server`` is already running; see :doc:`http-server` for how to
   start it, the shared ``/api/*`` data routes, and the access token.

Every route below returns one JSON response.

- Most take ``begin`` and ``end`` as a required microsecond time window.
  A request missing either one gets a ``400 Bad Request``.
- ``breaks``, ``proctree``, ``columns``, ``layers`` and ``untimed`` take none.
- Pass ``0`` and ``999999999`` to mean "the whole trace" in practice.
- ``summary`` is the level-of-detail knob.
  ``1`` is full detail.
  Higher values apply a coarser duration floor, so a zoomed-out view returns fewer, larger events instead of every sub-pixel one.

Fetch events for a timeline
----------------------------

``/api/viz/events`` is the workhorse: time-windowed, LOD-aggregated Chrome
Trace Event JSON for rendering a timeline.

.. code-block:: bash

   curl 'http://127.0.0.1:8080/api/viz/events?begin=0&end=1000000&summary=1'
   # {"events":[...],"metadata":{"begin":0,"end":1000000,"count":42,
   #  "limit":0,"truncated":false,"ts_normalized":true,
   #  "global_min_timestamp_us":1000000}}

``begin``/``end``/``summary`` are required. Narrow the result with:

.. list-table::
   :header-rows: 1
   :widths: 22 78

   * - Param
     - Meaning
   * - ``pid``, ``tid``
     - Keep only events on this process / thread id. ``-1`` keeps the events
       that have none.
   * - ``cat``
     - Keep only events in this category.
   * - ``file``
     - Scan only this one indexed file (by path), instead of every file.
   * - ``duql``
     - A :doc:`../core/duql` predicate, e.g. ``dur >= 1000``, ANDed onto
       the other filters.
   * - ``lanes``
     - A JSON array of ``{"field": ..., "value": ...}`` objects (or one such
       object), each turned into a ``field == value`` clause. This is how the
       viewer's per-lane selection narrows a request.
   * - ``filters``
     - A JSON array of ``{"field": ..., "op": ..., "value": ...}`` objects.
       ``op`` is one of ``=``, ``>=``, ``<=``, ``>``, ``<``. ``begin``/``end``
       map to the ``ts`` column and ``duration`` maps to ``dur``.
   * - ``limit``
     - Cap the number of events returned (``0`` = unlimited). The response
       marks ``truncated: true`` when the cap was hit.
   * - ``width``
     - Client canvas width in px; sets the sub-pixel duration cutoff used at
       ``summary=1`` so a wide unfiltered window does not return millions of
       events that could not be drawn anyway. Default ``1920``.
   * - ``lookback``
     - How far (us) to look behind ``begin`` for events that started earlier
       but extend into the window. Default ``0``.
   * - ``ts_normalize``
     - ``1`` (default) sends/receives timestamps relative to the first
       time of the trace, or of ``file``; ``0`` uses absolute timestamps.

``lanes`` and ``filters`` become the same kind of predicate as ``duql``, and
all of them combine with AND. The field decides how a ``value`` compares:

- ``pid``, ``tid``, ``ts`` and ``dur`` compare as numbers. ``"40.5"`` and
  ``40.5`` are the same value.
- ``name``, ``cat``, ``fhash``, ``hhash`` and ``ph`` compare as text. ``5`` and
  ``"5"`` are the same value.
- On any other field a JSON number matches numbers. A text such as ``"5"``
  matches the text and the number that it spells, and with ``>``, ``>=``, ``<``
  or ``<=`` only numbers.

A whole number keeps each digit, up to the largest 64-bit one. A clause that
makes no filter matches no event, such as one with an unknown ``op``, a ``null``
or an object as its ``value``, or ``"40k"`` for ``dur``.

Other visualization routes
---------------------------

.. list-table::
   :header-rows: 1
   :widths: 26 74

   * - Path
     - Description and extra params
   * - ``/api/viz/density``
     - Sub-pixel events folded into density blocks for a minimap or overview
       track. Extra: ``width`` (default ``1920``, sets the fold cutoff),
       ``group_by`` (comma-separated column names to key blocks by, e.g.
       ``pid,tid``). ``summary`` defaults to ``2`` here (vs. ``1`` for
       ``/events``). Same ``duql``/``lanes``/``filters``/``file``/
       ``ts_normalize`` as ``/events``.
   * - ``/api/viz/breaks``
     - Globally-idle time gaps and multi-run detection, for drawing "run"
       boundaries, plus the traced ``run`` and the count of events
       ``outside`` it. Params: ``file``, ``ts_normalize`` (default ``1``). No
       time window needed; it looks at the whole trace or the whole file.
   * - ``/api/viz/counters``
     - Read/write bytes and I/O op counts per time bucket (``ph=2``
       events). Extra: ``buckets`` (target bucket count, default ``800``,
       clamped to ``[16, 4000]``), ``duql``.
   * - ``/api/viz/proctree``
     - Inferred process/fork hierarchy with host, rank, and I/O per process.
       Param: ``file`` (limit to one trace file), ``ts_normalize``. No time
       window; it summarizes the whole trace.
   * - ``/api/viz/columns``
     - The set of groupable columns present in the trace (for populating a
       "group by" dropdown). No params.
   * - ``/api/viz/stats``
     - Per-name (or per-``group``) aggregation over ``[begin, end]``: count,
       total/avg/min/max duration, and wall-time coverage. Extra: ``group``
       (``name`` default, or ``cat``/``pid``/``fhash``/``file``), plus the
       same ``duql``/``lanes``/``filters``/``file``/``pid``/``tid`` filters
       as ``/events``.
   * - ``/api/viz/calltree``
     - A merged flamegraph tree built from ts/dur containment across the
       window. Extra: ``group`` (set to ``pid`` to keep processes separate
       instead of folding them together), ``limit`` (cap events folded in).
   * - ``/api/viz/histogram``
     - The duration distribution of matching events: percentiles (p50/p90/
       p95/p99) and a log-spaced bucket histogram. Extra: ``buckets``
       (bucket count, default ``40``, clamped to ``[4, 200]``), ``duql``.
   * - ``/api/viz/layers``
     - The whole-trace operation-name to category map, plus declared vs.
       I/O-touched file counts. No params.
   * - ``/api/viz/untimed``
     - Records written without a clock (``ts`` 0, such as CUDA activity), which the timeline cannot place.
       Longest first, paged.
       No time window.

       - Extra: ``duql``, ``file``, ``offset`` (default ``0``) and ``limit`` (default ``1000``, at most ``10000``).
       - Each uncached page streams the sorted matches and keeps only its own rows, so memory is bounded by ``limit``.
         The page is then held in the result cache.
       - The response carries ``events``, ``count`` (every match), ``offset`` and ``limit``.

A couple of worked requests
-----------------------------

Per-category duration breakdown over a window:

.. code-block:: bash

   curl 'http://127.0.0.1:8080/api/viz/stats?begin=0&end=1000000&group=cat'
   # {"count":100,"total_dur":5000,"wall":1000000,"truncated":false,
   #  "names":[{"name":"posix","count":50,"total":2500,"avg":50,
   #            "min":10,"max":90,"coverage":480000}]}

Narrow to one lane and one field filter with ``lanes``/``filters`` (URL-encode
the JSON in a real client; ``curl -G --data-urlencode`` does it here):

.. code-block:: bash

   curl -G 'http://127.0.0.1:8080/api/viz/events' \
     --data-urlencode 'begin=0' \
     --data-urlencode 'end=1000000' \
     --data-urlencode 'summary=1' \
     --data-urlencode 'lanes=[{"field":"pid","value":100}]' \
     --data-urlencode 'filters=[{"field":"duration","op":">=","value":1000}]'

A flamegraph, grouped by process:

.. code-block:: bash

   curl 'http://127.0.0.1:8080/api/viz/calltree?begin=0&end=1000000&group=pid'
   # {"truncated":false,"tree":{"name":"all","total":5000,"self":0,
   #  "count":0,"children":[{"name":"read","total":2500,"self":2500,
   #  "count":50,"children":[]}]}}

Provenance graph
----------------

``/api/prov/graph`` is not under ``/api/viz`` and takes no time window. It
assembles entities, activities and their cause and effect edges from dftracer
provenance-mode records.

.. code-block:: bash

   curl 'http://127.0.0.1:8080/api/prov/graph?io=1'
   # {"entities":[...],"activities":[...],"stats":{"entities":1,
   #  "activities":1,"dangling_hashes":0}}

.. list-table::
   :header-rows: 1
   :widths: 22 78

   * - Param
     - Meaning
   * - ``file``
     - Limit the graph to one trace file.
   * - ``io``
     - ``1`` (default) attributes POSIX and STDIO I/O to activities, which adds
       files and mounts. ``0`` leaves it out.
   * - ``all_files``
     - ``0`` (default) drops interpreter and system files (``.py``, ``.so``,
       ``/proc``). ``1`` keeps them.
   * - ``mounts``
     - Extra mount points, comma-separated, such as compute-node mounts.

Requests are cancellable and cacheable the same way as any other route; see
:doc:`http-server` for the ``X-Request-Id`` / ``/api/cancel`` flow and the
access token.

Where the viz caches live
-------------------------

The server keeps two caches in the index store of each trace folder, the same
store that ``--index-dir`` points at, so a restart serves them without a scan:

- the whole-trace summary, in the store namespace ``server.viz_summary``;
- each computed response, in the store namespace ``server.viz_result``, keyed
  by the request and a fingerprint of the folder's trace files.

Both sit in one scope per trace folder. Several folders under one
``--index-dir`` keep separate scopes, so a change in one folder never drops
another folder's caches.

When a trace file in the folder changes, or a file is added or removed, the
server finds the folder stale at startup.
It drops that folder's scope.
The summary and every stored response are computed again on the next request.

A response is held in memory first and written to the store after the request
returns, so no request waits for the store. The store copy becomes readable by
a later run when the server shuts down and flushes the store. A response that
leaves the in-memory cache during a run is computed again in that run.

``DFTRACER_UTILS_VIZ_RESULT_STORE_BYTES`` bounds the stored responses of one
folder (64 MiB by default). A folder that would pass it drops its stored
responses and starts again.

See also
--------

- :doc:`http-server`: starting the server, the shared ``/api/*`` data
  routes, and request cancellation.
- :doc:`../core/duql`: the predicate language accepted by ``duql``,
  and what ``lanes``/``filters`` compile into.
- :doc:`../../trace-viewer`: the bundled web UI built on these routes.
