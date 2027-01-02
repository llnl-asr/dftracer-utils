:description: Run across ranks and dask workers, tune speed and memory, and serve indexed traces over HTTP and the web viewer.

Scale and serve
===============

Run across ranks and dask workers, tune speed and memory, and serve indexed
traces over HTTP and the web viewer.

Run at scale
------------

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: Combine aggregations across ranks
      :link: scale/distributed-aggregation
      :link-type: doc

      Run under MPI and merge per-rank partials without a rescan.

   .. grid-item-card:: Index on a dask cluster
      :link: scale/distributed-index
      :link-type: doc

      Build index shards in parallel on workers.

   .. grid-item-card:: Partitioned DataFrames
      :link: scale/distributed-frame
      :link-type: doc

      Map, combine, shuffle and join across partitions.

   .. grid-item-card:: Tune performance
      :link: runtime/performance
      :link-type: doc

      Worker threads, the knobs for scans and aggregations, and how to find
      why a query is slow.

   .. grid-item-card:: Bound memory
      :link: runtime/memory-budget
      :link-type: doc

      Keep a scan or aggregation under a memory ceiling.

Serve
-----

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: Serve traces over HTTP
      :link: serving/http-server
      :link-type: doc

      Run dftracer_server over an indexed trace directory and query it.

   .. grid-item-card:: The visualization API
      :link: serving/viz-api
      :link-type: doc

      Drive the /api/viz routes for your own plots.

   .. grid-item-card:: Query a trace in a web page
      :link: serving/browser
      :link-type: doc

      Run duql inside the browser with the JavaScript package, with no server.

   .. grid-item-card:: Explore in the web viewer
      :link: ../trace-viewer
      :link-type: doc

      Browse traces in the viewer that dftracer_server serves.

.. toctree::
   :hidden:

   scale/distributed-aggregation
   scale/distributed-index
   scale/distributed-frame
   runtime/performance
   runtime/memory-budget
   serving/http-server
   serving/viz-api
   serving/browser
   ../trace-viewer
