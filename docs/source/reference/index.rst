:description: Look one thing up: the duql language, the record schema, pandas and polars names, JIT rules, the REST API, CLI flags, environment variables and the generated Python, C++ and C API.

Reference
=========

Language, format and tool references, and the complete generated API.
Reference is for looking one thing up mid-task. For learning, start with
:doc:`Get started <../getting-started/index>`. For the why, see
:doc:`Concepts <../concepts/index>`.

.. grid:: 1 1 3 3
   :gutter: 3

   .. grid-item-card:: :octicon:`file-code` Python API
      :link: ../api/index
      :link-type: doc

      The ``dftracer.utils`` package: the DataFrame engine, TraceViewer, the
      duql and columnar builders, the JIT, and the indexer.

   .. grid-item-card:: :octicon:`cpu` C++ API
      :link: ../cpp_api/index
      :link-type: doc

      The C++20 engine: the runtime, DataFrame ``Series``/``DataFrame``, the
      duql builder, the trace layer, and the plugin SDK.

   .. grid-item-card:: :octicon:`file-binary` C API Reference
      :link: ../c_api/index
      :link-type: doc

      The stable ``dftu_`` C ABI for C consumers, FFI, and hand-written
      plugins: the DataFrame, indexer, duql, View and plugin interfaces.

More reference
--------------

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: duql syntax
      :link: duql
      :link-type: doc

      Every stage, operator and function of the duql language.

   .. grid-item-card:: duql for SQL and pandas users
      :link: duql-for-sql-and-pandas
      :link-type: doc

      The duql form of a task that you know in SQL or pandas.

   .. grid-item-card:: Record schema
      :link: record-schema
      :link-type: doc

      The fields of a trace record and how each one is read.

   .. grid-item-card:: pandas and polars names
      :link: pandas-polars-names
      :link-type: doc

      Every pandas and polars name the frame types answer to.

   .. grid-item-card:: JIT language
      :link: jit
      :link-type: doc

      Every construct a JIT plugin body may use and what it lowers to.

   .. grid-item-card:: REST API
      :link: rest-api
      :link-type: doc

      Every route of dftracer_server, with its parameters.

   .. grid-item-card:: Command-line tools
      :link: ../cli
      :link-type: doc

      Every tool and every flag.

   .. grid-item-card:: Environment variables
      :link: ../environment
      :link-type: doc

      Every variable the library reads, with its default.


.. toctree::
   :hidden:
   :maxdepth: 1

   ../api/index
   ../cpp_api/index
   ../c_api/index
   duql
   duql-for-sql-and-pandas
   record-schema
   pandas-polars-names
   jit
   rest-api
   ../cli
   ../environment
