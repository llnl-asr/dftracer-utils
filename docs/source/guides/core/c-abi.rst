:description: Use the stable C ABI: parse queries, build and operate on columns, and evaluate a query as a mask, following the library's ownership rules.

Use the library from C
=======================

dftracer-utils ships a stable C ABI alongside the C++ API: opaque handles,
``extern "C"`` functions, and plain C types. It is not a thin wrapper bolted on
for interop. It is the same engine the C++ and Python surfaces call into, so a
C program gets the same SIMD kernels and query engine with no C++ in its own
translation unit.

Two headers cover the pieces most programs need:

- ``dftracer/utils/duql/c_api.h``: parse and build query predicates.
- ``dftracer/utils/dataframe/c_api.h``: build, inspect, and operate on columns
  (``dftu_series``) and frames (``dftu_dataframe``), including evaluating a
  query as a mask.

A third header, ``dftracer/utils/plugins/abi.h``, is the C ABI for writing a
plugin that rides the engine's fused scan.
It has a ``dftu_plugin_host`` vtable, interned strings and typed extension
tables.
See :doc:`../../c_api/plugins` if you are extending the engine rather than
consuming its output.

Every function returns an owned handle or ``NULL`` on failure; free what you
own. There is no partial ownership: a "consumes" argument is freed for you
even on error, and a "borrows" argument is never freed by the callee.

Index a trace and count events
------------------------------

The indexer C ABI is in ``dftracer/utils/trace/index/c_api.h`` and the View
C ABI is in ``dftracer/utils/trace/views/c_api.h``. Every returned handle is owned by the
caller and freed with its ``_free`` call.

.. code-block:: c

   #include <dftracer/utils/dataframe/c_api.h>
   #include <dftracer/utils/trace/index/c_api.h>
   #include <dftracer/utils/duql/c_api.h>
   #include <dftracer/utils/trace/views/c_api.h>
   #include <inttypes.h>
   #include <stdio.h>

   int main(void) {
       const char* paths[] = {"trace.pfw.gz"};

       /* Build the checkpoint and bloom tiers; fresh files are skipped. */
       dftu_indexer* indexer = NULL;
       dftu_error err = DFTU_ERROR_INIT;
       if (dftu_indexer_open(paths, 1, NULL, &indexer, &err) != DFTU_OK) {
           fprintf(stderr, "%s\n", err.message);
           dftu_error_release(&err);
           return 1;
       }
       dftu_indexer_report report;
       if (dftu_indexer_build(indexer, &report, &err) != DFTU_OK) {
           fprintf(stderr, "%s\n", err.message);
           dftu_error_release(&err);
           dftu_indexer_free(indexer);
           return 1;
       }
       dftu_indexer_free(indexer);

       /* Count the read events. */
       dftu_duql* q = dftu_duql_parse("name == \"read\"");
       dftu_view* all = dftu_view_from_files(paths, NULL, 1);
       dftu_view* reads = dftu_view_filter(all, q);
       dftu_dataframe* df = dftu_view_collect(reads, NULL);
       printf("%" PRId64 " read events\n", dftu_dataframe_num_rows(df));

       dftu_dataframe_free(df);
       dftu_view_free(reads);
       dftu_view_free(all);
       dftu_duql_free(q);
       return 0;
   }

Parse a query
-------------

``dftu_duql_parse`` compiles the same duql string the Python and C++ builders
produce (see :doc:`duql`) into an opaque ``dftu_duql*``. You can also
build one from typed pieces without a string, which avoids escaping and
sidesteps a parse error at runtime:

.. code-block:: c

   #include <dftracer/utils/duql/c_api.h>

   /* From duql text: */
   dftu_duql* q1 = dftu_duql_parse("cat == \"POSIX\" and dur > 1000");

   /* Or from typed builders (structurally equivalent): */
   dftu_duql* a = dftu_duql_cmp_str("cat", DFTU_DUQL_CMP_EQ, "POSIX");
   dftu_duql* b = dftu_duql_cmp_i64("dur", DFTU_DUQL_CMP_GT, 1000);
   dftu_duql* q2 = dftu_duql_and(a, b);   /* consumes a and b */

   dftu_duql_free(q1);
   dftu_duql_free(q2);

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Call
     - Rule
   * - ``dftu_duql_and``, ``dftu_duql_or``, ``dftu_duql_not``
     - They **consume** their argument handles.
       Do not free or reuse ``a`` or ``b`` after passing them in.
       A ``NULL`` argument frees the other side and yields ``NULL``.
   * - Comparison ops
     - ``DFTU_DUQL_CMP_EQ``, ``NE``, ``GT``, ``LT``, ``GE`` and ``LE``.
   * - ``dftu_duql_match``
     - Pattern matching with ``DFTU_DUQL_MATCH_LIKE``, ``ILIKE``, ``REGEX``, ``IREGEX`` or ``ICONTAINS``.
   * - ``dftu_duql_in_i64``, ``dftu_duql_in_str``
     - They build a membership test over an array of values.
       Their ``not_in`` counterparts do the same for non-membership.
   * - ``dftu_duql_to_string``
     - It serializes a built query back to the canonical duql string.
       Free the result with ``dftu_duql_string_free``.

Build columns
-------------

A ``dftu_series`` is one typed, columnar array. Build one by copying data in,
or borrow an existing buffer to avoid the copy:

.. code-block:: c

   #include <dftracer/utils/dataframe/c_api.h>

   /* Element types are the named dftu_dtype enum (DFTU_TYPE_BOOL ...
      DFTU_TYPE_BINARY), whose values mirror dataframe::TypeId's C++ enum
      ordinals. No hand-defined macros are needed. */

   int64_t durs[4] = {100, 250, 50, 900};
   dftu_series* dur = dftu_series_new_flat(DFTU_TYPE_INT64, durs, 4,
                                          /* validity = */ NULL);

   int32_t offsets[3] = {0, 4, 9};
   dftu_series* cat = dftu_series_new_string(DFTU_TYPE_STRING, offsets,
                                            "readwrite", 2, NULL);

``dftu_series_new_flat_borrowed`` shares a caller-owned buffer zero-copy
instead of copying, releasing it through a callback when the column's last
reference drops. The element type is the named ``dftu_dtype`` enum, whose values
match the ``dataframe::TypeId`` C++ enum ordinals; the encoding code returned by
``dftu_series_encoding`` mirrors ``dataframe::Encoding``.

``dftu_series_name`` gives the name of a column, or ``NULL`` when it has none,
as bytes that are not NUL-terminated and stay valid while the column lives.
``dftu_series_rename`` returns a new owned column that shares the buffers of the
first and has the given name; a ``NULL`` name or a zero length clears it. Free
the result with ``dftu_series_free``. ``dftu_series_share`` and
``dftu_series_slice`` keep the name; the other functions do not promise one.

Evaluate a mask
---------------

``dftu_dataframe_mask`` evaluates a compiled query as a bit-packed boolean mask
over a batch of named columns, the same columnar path the engine uses during a
scan:

.. code-block:: c

   const dftu_series* columns[2] = {cat, dur};
   const char* col_names[2] = {"cat", "dur"};

   dftu_series* mask = dftu_dataframe_mask(q2, columns, col_names, 2);
   if (mask == NULL) {
       /* No columnar lowering for this predicate (e.g. a pattern the
          columnar evaluator does not cover, or a referenced field missing
          from the batch): fall back to the scan-time evaluator. */
   } else {
       dftu_series* hits = dftu_series_filter(dur, mask);
       /* ... read hits ... */
       dftu_series_free(hits);
       dftu_series_free(mask);
   }

For a scalar operand in a comparison or arithmetic call (``dftu_series_compare``,
``dftu_series_add_scalar``, ...), tag it with ``dftu_scalar_tag`` so the kernel
converts it to the column's element type. From C, the ``DFTU_SCALAR_I64``/
``DFTU_SCALAR_U64``/``DFTU_SCALAR_F64`` macros build the tagged value in one
expression:

.. code-block:: c

   dftu_series* over_100 =
       dftu_series_compare(dur, DFTU_CMP_GT, DFTU_SCALAR_I64(100));

Build a frame
-------------

``dftu_dataframe`` is the named-columns counterpart to ``dftu_series``.
``dftu_dataframe_new`` takes ownership of the column handles you pass it (do
not free them afterward); every frame op below returns a new owned frame:

.. code-block:: c

   dftu_series* cols[2] = {cat, dur};
   const char* col_names2[2] = {"cat", "dur"};
   dftu_dataframe* df = dftu_dataframe_new(col_names2, cols, 2);

   dftu_dataframe* filtered = dftu_dataframe_filter(df, mask);
   dftu_series* dur_col = dftu_dataframe_column(filtered, "dur");

   dftu_series_free(dur_col);
   dftu_dataframe_free(filtered);
   dftu_dataframe_free(df);

Run any op by name
------------------

Every ``Series``, ``DataFrame`` and ``LazyFrame`` method is a registered op with a name and a packed signature.
So a C caller is not limited to the ``dftu_series_*`` entry points.

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Call
     - What it does
   * - ``dftu_op_find(name)``
     - Looks one op up (built-in or a plugin's).
   * - ``dftu_op_run``, ``dftu_op_run_frame``, ``dftu_op_run_aggregate``, ``dftu_op_run_lazy``
     - Run it on handles, with the other operands in a ``dftu_op_arg`` bag.
   * - ``dftu_op_count``, ``dftu_op_at``
     - List the registry.
   * - ``dftu_op_signature``
     - Spells a signature (``"(series, scalar) -> series"``).

.. code-block:: c

   const dftu_op_desc* op = dftu_op_find("dftu.series.cumsum");
   const dftu_series* in[1] = {dur};
   dftu_series* running = dftu_op_run(op, in, 1, NULL);

Errors and results
------------------

A call that can fail returns a ``dftu_status``:

- A negative value is an error (``DFTU_E_NOT_FOUND``, ``DFTU_E_INVALID``, ...).
- ``DFTU_OK`` is success.
- A positive value is a non-error outcome, such as ``DFTU_END`` when a cursor has no more items.

The result goes through an out-parameter after the inputs.
The last parameter is a ``dftu_error* err`` that may be NULL.

- A failing call fills ``err`` with a ``(domain, code)`` identity, the portable ``status`` and an owned ``message``.
  It leaves the other out-parameters unchanged, except an out pointer, which it sets to NULL.
- A successful call leaves ``err`` as it was.
- Start ``err`` with ``DFTU_ERROR_INIT`` and call ``dftu_error_release`` when you are done with it.

.. code-block:: c

   dftu_store_t* store = NULL;
   dftu_error err = DFTU_ERROR_INIT;
   if (dftu_store_open("/tmp/store", &store, &err) != DFTU_OK) {
       fprintf(stderr, "%s\n", err.message);
       dftu_error_release(&err);
   }

A callback that the host calls, such as a plugin op, reports an error
through the host-owned ``dftu_ctx`` it receives first: it returns
``dftu_fail(ctx, code, message)`` and calls ``dftu_check(ctx)`` in long loops.
No exception ever crosses the C boundary. The simpler ``dftu_series_*`` calls
return NULL on failure.

A struct that you pass in as options starts with a ``uint32_t struct_size``
that you set to its ``sizeof``. A library that is newer than your code reads
zero for the fields your struct does not have.

Plans from C
------------

``dftu_dataframe_lazy(df)`` starts a plan over a frame.
``dftu_lazyframe_from_provider(name)`` starts one over a source registered under
that name by a plugin (``DFTU_SVC_PROVIDERS``).
Every builder step is a ``dftu_lazyframe_*`` call.
``dftu_lazyframe_op(lf, name, args)`` appends a node registered by a plugin
(``DFTU_SVC_NODES``).
``dftu_lazyframe_explain`` prints the plan and ``dftu_lazyframe_collect`` runs
it. :doc:`../data/lazyframe` has the
contract a source and a node fill.

Clean up
--------

Free every owned handle exactly once, and only handles you still own (a
"consumes" call already freed its inputs):

.. code-block:: c

   dftu_duql_free(q2);

Link a C program
-----------------

The C ABI ships in the same libraries as the C++ API, so linking is identical
whether your translation unit is C or C++: link ``dftracer::utils`` and
include the C headers.

.. code-block:: cmake

   find_package(dftracer_utils REQUIRED)

   add_executable(my_c_tool main.c)
   target_link_libraries(my_c_tool PRIVATE dftracer::utils)

See :doc:`../../getting-started/installation` for the install and
``pkg-config`` details, and :doc:`../../developers` for the build (they are not C-specific).

See also
--------

- :doc:`duql` for the predicate language ``dftu_duql_parse`` compiles.
- :doc:`../data/dataframe` and :doc:`../data/series` for the C++/Python
  surface the same engine exposes.
- :doc:`../../c_api/plugins` for the plugin C ABI (``dftracer/utils/plugins/abi.h``),
  which extends the scan itself rather than consuming its output.
