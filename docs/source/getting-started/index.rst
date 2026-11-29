:description: Start here: install dftracer-utils, run your first analysis in ten minutes, then pick a common task.

Get started
===========

New to dftracer-utils? Install it, run one analysis end to end, then pick the
task you came for.

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: :octicon:`download` 1. Install
      :link: installation
      :link-type: doc

      Install the Python package with pip.

   .. grid-item-card:: :octicon:`zap` 2. Your first analysis
      :link: ../tutorials/first-analysis
      :link-type: doc

      Filter a trace, group its events and read the result as a pandas
      DataFrame. About ten minutes.

   .. grid-item-card:: :octicon:`terminal` 3. Learn duql
      :link: ../tutorials/duql-first-steps
      :link-type: doc

      Filter, group, sort and bucket events with duql, the query language.
      About ten minutes.

   .. grid-item-card:: :octicon:`checklist` 4. Common tasks
      :link: ../guides/index
      :link-type: doc

      The tasks most users come for, one card each.

   .. grid-item-card:: :octicon:`alert` Troubleshoot
      :link: ../guides/troubleshooting
      :link-type: doc

      Match a symptom to its cause and fix.

What's next
-----------

After the first analysis, read the lessons in this order:

#. :doc:`../tutorials/analysis-in-depth`: derived columns, duql filters and
   DataFrame and Series operations.
#. :doc:`../tutorials/analyze-in-cpp`: the same path in C++.
#. :doc:`../tutorials/extending-the-engine`: your own analysis as a Python JIT
   plugin.
#. :doc:`../tutorials/write-a-c-plugin`: a compiled plugin in C++.

.. toctree::
   :hidden:
   :maxdepth: 1

   installation
   ../tutorials/first-analysis
   ../tutorials/duql-first-steps
   ../guides/index
   ../guides/troubleshooting
