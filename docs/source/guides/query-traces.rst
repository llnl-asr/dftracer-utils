:description: Open traces, filter them with duql, keep an index fresh and run many reads over one scan.

Query traces
============

Open traces, filter them with duql, keep an index fresh and run many reads over
one scan.

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: Filter with duql
      :link: core/duql
      :link-type: doc

      Write filters and pipelines in duql from Python, C++ or text.

   .. grid-item-card:: Query with the View engine
      :link: analysis/views
      :link-type: doc

      Filter, aggregate, export or fold in one lazy pass.

   .. grid-item-card:: Build and use an index
      :link: core/indexing
      :link-type: doc

      Build the .dftindex once so later queries skip decompression.

   .. grid-item-card:: Many reads, one scan
      :link: analysis/sessions
      :link-type: doc

      Share one scan across several branches with a session.

A query that is slow: see :doc:`runtime/performance`.

.. toctree::
   :hidden:

   core/duql
   analysis/views
   core/indexing
   analysis/sessions
