:description: Reference for the DFTracer domain layer: aggregators, bloom-filter indexing, views and predicates, comparators, statistics, and the visitors.

Trace Analysis
==============

The DFTracer domain layer under ``dftracer::utils::trace``: event aggregators,
the bloom-filter indexing system, views and predicates, comparators, statistics,
and the visitors.

Type relationships
------------------

Composition and inheritance across the trace-analysis types:

.. mermaid:: /_generated/trace.mmd

.. include:: /cpp_api/_generated/trace.rst.inc
.. include:: /cpp_api/_generated/trace.views.rst.inc
.. include:: /cpp_api/_generated/domains.analysis.provenance.rst.inc

.. doxygenenum:: dftracer::utils::trace::views::AggOp
   :project: dftracer-utils
