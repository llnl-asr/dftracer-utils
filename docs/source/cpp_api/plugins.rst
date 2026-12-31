:description: Reference for the header-only C++ plugin SDK that wraps the plugin C ABI: Host services and typed helpers over each extension group.

Plugins
=======

.. seealso::

   :doc:`../guides/plugins/plugin-basics` for the plugin guide (Fold lifecycle, memory model,
   building, and running), :doc:`../guides/plugins/jit-plugins` to author a plugin in Python, and
   :doc:`../c_api/plugins` for the stable C ABI a plugin fills.

The header-only C++ SDK in ``dftracer::utils::plugins`` wraps the plugin C ABI for writing a plugin in C++.
Host services are reached through ``Host``.
The typed helpers over each extension group are:

- ``Io``, ``Agg``, ``Writer`` and ``Sketch``
- ``Event``, ``Batch`` and ``Config``
- ``OutPort`` / ``InPort``
- ``Task`` and ``AsyncOp``

``Agg`` comes with the ``AggCol`` builder and the ``agg::`` per-op factories.
A plugin is registered with ``make_plugin``.

.. code-block:: cpp

   #include <dftracer/utils/plugins/plugin.h>

   using namespace dftracer::utils::plugins;

Host services index
-------------------

Every service is an optional extension group fetched by id
(``host->get_service``); the SDK ``Host`` memoizes each group and degrades a
missing one to a null/no-op. The map from SDK accessor to group to the guide
that covers it:

.. list-table::
   :header-rows: 1
   :widths: 30 22 48

   * - C++ SDK accessor
     - Extension group
     - Covered in
   * - ``Host::agg`` / ``agg_result`` (``Agg``, the ``agg::`` col factories)
     - ``DFTU_SVC_AGG``
     - :doc:`../guides/plugins/plugin-aggregation`
   * - ``Host::make_sketch`` (RAII ``Sketch``)
     - ``DFTU_SVC_SKETCH``
     - :doc:`../guides/plugins/plugin-aggregation`
   * - ``Host::publish_port`` / ``consume_port`` (``OutPort`` / ``InPort``)
     - ``DFTU_SVC_PORTS``
     - :doc:`../guides/plugins/inter-plugin-comms`
   * - ``Host::ports()`` (``Ports``, ``Channel<T>``: channels, latest values,
       phase results)
     - ``DFTU_SVC_PORTS``
     - :doc:`../guides/plugins/inter-plugin-comms`
   * - ``Host::emit_result``
     - ``DFTU_SVC_RESULT``
     - :doc:`../guides/plugins/inter-plugin-comms`
   * - ``Host::spawn`` / ``all`` / ``tasks()``, typed ``Job``
     - ``DFTU_SVC_TASK``
     - :doc:`../guides/plugins/plugin-async-io`
   * - ``Host::io()`` (typed ``Io``: file, directory, link, socket, poll,
       xattr, splice and pipe calls; the Unix-only and Linux-only ones answer
       ``DFTU_E_UNSUPPORTED`` elsewhere)
     - ``DFTU_SVC_IO``
     - :doc:`../guides/plugins/plugin-async-io`
   * - ``Host::fs()`` (typed ``Fs``, RAII ``PathList``)
     - ``DFTU_SVC_FS``
     - :doc:`../guides/plugins/plugin-async-io`
   * - ``Host::json()`` / ``Host::yaml()`` (typed ``Json``, ``Yaml``, RAII
       ``Doc``)
     - ``DFTU_SVC_JSON``, ``DFTU_SVC_YAML``
     - :doc:`../guides/plugins/plugin-async-io`
   * - ``Host::memory()`` (typed ``Memory``, RAII ``Reservation``)
     - ``DFTU_SVC_MEMORY``
     - :doc:`../guides/plugins/plugin-async-io`
   * - ``Host::compile`` / ``Query::matches``
     - ``DFTU_SVC_DUQL``
     - :doc:`../guides/plugins/plugin-aggregation`
   * - ``Host::trace_open_write`` / ``trace_write`` / ``trace_read``
     - ``DFTU_SVC_TRACE``
     - :doc:`../guides/plugins/plugin-async-io`
   * - ``Host::fileio()`` (typed ``Fileio``), ``Host::writer``,
       ``Host::merge_shards``
     - ``DFTU_SVC_FILEIO``
     - :doc:`../guides/plugins/plugin-async-io`
   * - ``Host::run_op`` / ``run_op_frame`` / ``run_op_aggregate``,
       ``PluginBuilder::op``
     - ``DFTU_SVC_OPS``
     - :doc:`../guides/plugins/plugin-ops-udfs`
   * - ``PluginBuilder::source<S>``
     - ``DFTU_SVC_PROVIDERS``
     - :doc:`../guides/plugins/plugin-sources-nodes`
   * - ``PluginBuilder::node<N>``
     - ``DFTU_SVC_NODES``
     - :doc:`../guides/plugins/plugin-sources-nodes`
   * - ``Host::emit_result_frame`` / ``emit_result_lazyframe``,
       ``OwnedLazyFrame``
     - ``DFTU_SVC_RESULT``
     - :doc:`../guides/plugins/plugin-sources-nodes`
   * - ``PluginBuilder::state<T>``
     - ``DFTU_SVC_AGG`` (``register_state``)
     - :doc:`../guides/plugins/plugin-aggregation`
   * - none (raw ``get_service``)
     - ``DFTU_SVC_INDEX``
     - :doc:`../guides/plugins/plugin-index-extensions`
   * - ``LazyFrame::scan_file``, ``dftu_lazyframe_scan_file``,
       ``PluginBuilder::file_format<F>``
     - ``DFTU_SVC_FILE_FORMATS``
     - :doc:`../guides/plugins/plugin-file-formats`

Type relationships
------------------

Composition among the plugin SDK types:

.. mermaid:: /_generated/plugins.mmd

.. include:: /cpp_api/_generated/plugins.rst.inc
.. include:: /cpp_api/_generated/plugins.agg.rst.inc
