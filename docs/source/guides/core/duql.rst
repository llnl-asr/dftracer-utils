:description: Build a trace filter predicate in duql, the filter language, from Python or C++, applied as a SIMD mask and pushed down to the index at scan time.

Filter traces with duql
=======================

A duql filter is a predicate over trace events. You write it as duql text or
build it with a typed builder. The same predicate reads the same in Python and
C++, and a built predicate serializes to one canonical duql string that the C
ABI parser also accepts.

New to duql? Start with :doc:`../../tutorials/duql-first-steps`, which teaches
the language step by step on a small trace.

Build a predicate
-----------------

Start from a field, compare it, and combine.

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils import F
         from dftracer.utils.trace import TraceViewer

         # F.<name> is a field; compare and combine with & | ~
         q = (F.cat == "POSIX") & (F.dur > 1000)

         # filter() accepts the Expr directly (or a duql string):
         df = TraceViewer("traces/").filter(q).group_by("cat").agg("count").collect()

      ``F.dur`` is shorthand for ``col("dur")``. For a nested or
      non-identifier field name, call or subscript it:
      ``F("args.level")`` or ``F["args.io.size"]``. The path rules are in
      :ref:`the path rules <duql-paths-builder>`. The same paths group and aggregate (see
      :doc:`../analysis/aggregation`). This is the same ``F`` used for
      columnar value expressions (see :doc:`../../api/columnar`). A pure
      predicate pushes down to the index. A predicate that mixes in value ops
      filters the scanned rows as a plan step, with no index pruning.

   .. tab-item:: C++

      The one ``F`` for filtering and value columns lives in the dataframe
      layer (``dftracer::utils::dataframe::field``). ``F("name")`` is a field
      leaf. Comparisons build a predicate, and arithmetic builds a value
      expression. C++ has no ``F.dur`` form.

      .. code-block:: cpp

         #include <dftracer/utils/dataframe/field.h>
         #include <dftracer/utils/trace/views/view.h>
         using namespace dftracer::utils::dataframe::field;
         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;

         // A predicate pushes down to the index at scan time. View::filter()
         // takes the F expression directly:
         auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                       .filter((F("cat") == "POSIX") && (F("dur") > 1000))
                       .group_by({}).agg({{AggOp::Count, "", "n"}})
                       .collect().get().value();
         // Or a duql string directly: View::from_file(...).duql(str)

         // The same F builds a value column, evaluated in memory on a
         // DataFrame you already hold:
         #include <dftracer/utils/dataframe/dataframe.h>
         Series latency_us = (F("dur") / 1000).apply(frame);
         Series mask = (F("dur") > 1000).apply(frame);   // a comparison is a mask

         // A predicate that mixes in value ops cannot push down, so
         // collect() on the filtered view fails. Evaluate it with .apply() instead:
         Series m2 = ((F("a") + F("b")) > 3).apply(frame);

      Plugins link the duql layer only and use ``duql::F``
      (``<dftracer/utils/duql/builder.h>``), the predicate-only F with no
      dataframe link. The dataframe-layer ``F`` above adds the value ops.

      .. code-block:: cpp

         // The lower-level duql-layer F (plugins, no dataframe link):
         #include <dftracer/utils/duql/builder.h>
         auto q = ((dftracer::utils::duql::F("cat") == "POSIX") &&
                   (dftracer::utils::duql::F("dur") > 1000)).build();

   .. tab-item:: C

      .. code-block:: c

         #include <dftracer/utils/duql/c_api.h>

         dftu_duql* a = dftu_duql_cmp_str("cat", DFTU_DUQL_CMP_EQ, "POSIX");
         dftu_duql* b = dftu_duql_cmp_i64("dur", DFTU_DUQL_CMP_GT, 1000);
         dftu_duql* q = dftu_duql_and(a, b);   /* consumes a and b */
         /* ... dftu_dataframe_mask(q, ...) ... */
         dftu_duql_free(q);

Operators
---------

Every field supports the comparisons, membership, ``like``, regex and
substring tests, and ``&``, ``|`` and ``~`` to combine. In Python they are
methods on ``col``/``F``. In C++ they are methods on
``dftracer::utils::duql::Field``, which has ``any()``; the ``dataframe::field``
``F`` does not. The method for each predicate is in
:ref:`the builder methods <duql-builder-methods>`.

Match any element of an array
-----------------------------

``any(<path>)`` stands for any element of the array at ``<path>``: a predicate
on it holds when at least one scalar element satisfies it. It takes every
operator above.

.. tab-set::

   .. tab-item:: duql

      .. code-block:: text

         any(tags) == "gpu"
         any(sizes) > 4096
         any(tags) in ["gpu", "cpu"]
         not any(tags) == "debug"

   .. tab-item:: Python

      .. code-block:: python

         TraceViewer("logs/").filter(F.tags.any() == "gpu").collect()

   .. tab-item:: C++

      .. code-block:: cpp

         using dftracer::utils::duql::Field;
         auto q = (Field("tags").any() == "gpu").build();
         // C ABI: dftu_duql_cmp_str("any(tags)", DFTU_DUQL_CMP_EQ, "gpu")

A value that is not an array, an empty array, and elements that are objects or
arrays match nothing. The index prunes through the evidence it keeps for each
position (``tags.0``, ``tags.1``, ...). An array wider than 256 positions is
scanned. ``Expr.apply`` cannot evaluate ``any()``.

Read names through row sets
---------------------------

Traces store hashes, not strings, for host, file path and command.
The record schema's source names row sets that map each hash to its string.
An arrow reads a value from one of them.

For example, ``fhash -> files.path`` is the ``path`` of the ``files`` row whose ``fhash`` equals the event's ``fhash``.

- A filter on an arrow at the top of the leading ``where`` still skips chunks through the index.
- Arrows also work in ``select``, ``derive`` and ``group``.

.. tab-set::

   .. tab-item:: duql

      .. code-block:: text

         where fhash -> files.path like "%/scratch/%" and hhash -> hosts.name == "node01"
         | derive path = fhash -> files.path

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         tv = TraceViewer("trace.pfw.gz")
         df = tv.duql('where fhash -> files.path like "%/scratch/%"').collect()

   .. tab-item:: CLI

      .. code-block:: bash

         dftracer_view trace.pfw.gz \
             -q 'where fhash -> files.path like "%/scratch/%"'

The dftracer source declares the row sets ``files`` (``fhash``, ``path``),
``hosts`` (``hhash``, ``name``), ``strings`` (``shash``, ``value``) and
``ranks`` (``pid``, ``rank``). The arrow for each is in
:ref:`the arrows of the dftracer source <duql-dftracer-arrows>`.

``from files`` reads a row set as the rows of a query. The index build stores
these row sets, so reading them decodes no trace. From Python,
``Indexer(files=["trace.pfw.gz"]).rowset("files")`` returns the stored rows as a
DataFrame.

A query with no ``from`` reads the source's ``data``: for a dftracer trace,
every record but the ``ph: 4`` metadata records and those with no ``ph``.
``from all`` reads every record.

Name a condition with a macro
-----------------------------

``def`` names an expression with parameters. A call expands to the body before
the query is planned, so a macro in a filter pushes down like the expression it
stands for.

.. code-block:: text

   def slow(t) = dur > t;
   def scratch(p) = p like "%/scratch/%";
   where slow(250us) and scratch(fhash -> files.path)

To share macros, put ``def`` lines in ``.duql`` files and list them in
``$DFTRACER_UTILS_DUQL_PATH`` (``:``-separated) or pass ``--duql-path PATH`` to
the CLI tools.

.. code-block:: bash

   echo 'def slow(t) = dur > t;' > ~/duql/io.duql
   export DFTRACER_UTILS_DUQL_PATH=~/duql
   dftracer_view trace.pfw.gz -q 'where slow(250us)'

The scope rules are in :doc:`../../reference/duql`.

Name a run of stages with a macro
---------------------------------

A body that starts with a stage word, or with an expression followed by
``|``, names a run of stages. Call it after a ``|`` or as the first stage.

.. code-block:: text

   def io_rate(d) = where cat == "POSIX" | bucket d | agg { b = sum(size) };
   from data | io_rate(1ms) | sort b

The call expands before planning, so a leading call pushes its ``where`` into
the scan. Call it at a stage position: ``where io_rate(1ms)`` is an error.

Shape the result with a pipeline
--------------------------------

On a trace view, a duql query can go on after the filter: stages joined by
``|`` derive, select, sort and cut the rows. Bind ``$name`` parameters
instead of formatting values into the text.

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         tv = TraceViewer("traces/")
         q = "where cat == $cat and dur > 250us | derive ms = dur / 1000 | sort -ms | take $n"
         df = tv.duql(q, cat="POSIX", n=5).collect()
         print(tv.explain_duql(q, cat="POSIX", n=5))

   .. tab-item:: C++

      .. code-block:: cpp

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;
         dftracer::utils::duql::Params p;
         p.emplace("cat", std::string("POSIX"));
         p.emplace("n", std::uint64_t{5});
         View v = View::from_file(dstd::Path("trace.pfw.gz")).duql(
             "where cat == $cat and dur > 250us"
             " | derive ms = dur / 1000 | sort -ms | take $n",
             p);

   .. tab-item:: CLI

      .. code-block:: bash

         dftracer_view trace.pfw.gz \
             -q 'where cat == $cat and dur > 250us | derive ms = dur / 1000 | sort -ms | take $n' \
             --param cat='"POSIX"' --param n=5

``250us`` takes the unit of ``dur`` from the schema. Add ```--explain``
(or call ``explain_duql``) to print the plan without scanning. The leading
``where`` uses the index; the stages after it run on the scanned columns. The
stages are in :doc:`../../reference/duql`.

Aggregate with a pipeline
-------------------------

``group`` and ``agg`` summarize the rows, and the trace stages cut them by
time. Each recipe below is one query for ``TraceViewer.duql``,
``View::duql`` or ``dftracer_view -q``.

Time per function
~~~~~~~~~~~~~~~~~

.. tab-set::

   .. tab-item:: duql

      .. code-block:: text

         where cat == "POSIX"
         | group name { calls = count(), total = sum(dur), p99 = quantile(dur, 0.99) }
         | sort -total
         | take 10

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         tv = TraceViewer("traces/")
         q = (
             "where cat == $cat"
             " | group name { calls = count(), total = sum(dur), p99 = quantile(dur, 0.99) }"
             " | sort -total | take 10"
         )
         df = tv.duql(q, cat="POSIX").collect()

   .. tab-item:: CLI

      .. code-block:: bash

         dftracer_view trace.pfw.gz -q 'where cat == "POSIX"
             | group name { calls = count(), total = sum(dur), p99 = quantile(dur, 0.99) }
             | sort -total | take 10'

To report milliseconds, divide inside the aggregate: ``sum(dur / 1000)``. A
key can be a named expression: ``group name, dur > 1ms as slow { n = count() }``.

Busy time per 1 ms bucket
~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
   | bucket 1ms
   | agg { busy = busy(), n = count() }

Each row is one bucket: ``busy`` is the time in it during which at least
one POSIX call ran, and ``n`` counts the calls that start in it. Add ``fill``
(``bucket 1ms fill``) to get a row for every bucket, empty ones included. Put
``time_range`` first to look at one window only:

.. code-block:: text

   time_range 2s .. 3s
   | bucket 100ms
   | group name { busy = busy(), util = utilization() }

Moving rate
~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
   | bucket 5s every 1s
   | agg { b = sum(size), n = count() }

Each row is a 5 s window that starts every 1 s, so a call is in five rows.
``b`` is the bytes in the window. ``at 500ms`` moves the window starts.

Top 3 slowest calls per file
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
   | take 3 by fname sort -dur
   | select fname, name, dur

``fname`` reads ``args.fname``. Without ``sort``, it keeps the first three calls of each file in trace order.

A repeatable sample
~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX" | sample 1000 seed 7 | select name, ts, dur

The same query, seed and files give the same rows. ``sample 5%`` keeps about 5%.

Nesting of calls
~~~~~~~~~~~~~~~~

.. code-block:: text

   where pid == 1 | call_tree | where depth == 0 | sort -dur | take 5

``call_tree`` gives each event its ``depth`` and its ``parent`` row, per
``pid`` and ``tid``; ``depth == 0`` keeps the outermost calls.

Files and the slowest call of each process
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
   | group pid { files = count_distinct(fname), slowest = arg_max(name, dur),
                 calls = collect(name) }

``count_distinct`` counts each file once, ``arg_max`` gives the name of the
longest call and ``collect`` lists the calls in trace order.

Median over stored sketches
~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   group name { s = sketch(dur) }
   | agg { p50 = quantile(merge(s), 0.5) }

``sketch`` stores each group's durations as a DDSketch; ``merge`` adds the
sketches together, so the median covers every group.

Split and slice text and arrays
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where len(split(fname, "/")) > 3
   | derive dir = first(slice(split(fname, "/"), -2)), fields = keys(args)

``split`` gives the parts of a string, ``slice`` a part of an array and
``keys`` the field names of an object.

Check which plan a group took
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Run the query with ``--explain`` (or ``explain_duql``). A ``group`` right
after the leading ``where``, with field keys and inputs, runs in the scan:

.. code-block:: text

   scan filter: cat == "POSIX" (pushed)
   group (trace plan): keys name; aggs calls = count(), total = sum(dur), p99 = quantile(dur, 0.99)

An expression key or input, or a stage such as ``derive`` before the
``group``, gives ``group (frame plan)``. Both plans give the same rows, but
``busy`` and its relatives work only on the trace plan (see
:doc:`../../reference/duql`, and :doc:`../analysis/aggregation-busy-time` for
what they measure).

Rank, compare and reshape
-------------------------

``window``, ``expand``, ``pivot`` and ``unpivot`` reshape the rows, and
``any`` and ``all`` test array elements. See :doc:`../../reference/duql`.

Top 3 calls per file, with ranks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
   | window fname sort -dur { r = row_number() }
   | where r <= 3
   | select fname, name, dur, r

``window`` keeps every row and adds ``r``, the position by descending
duration inside each file. Use ``rank()`` to give equal durations the same
rank.

Gap to the previous call
~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
   | window pid, tid sort ts { gap = ts - lag(ts) }
   | sort -gap
   | take 10
   | select pid, tid, name, ts, gap

``lag(ts)`` is the start of the previous call of the same thread, so ``gap``
is the time since it. The first call of a thread has a null ``gap``.

Share of a partition
~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
   | window fname { share = dur / sum(dur) }
   | select fname, name, dur, share

Without ``sort``, ``sum(dur)`` is the total of the partition, here one file.

One row per array element
~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
   | expand sizes as size with_index i
   | group name { n = count(), biggest = max(size) }

Each call becomes one row for each entry of ``sizes``. Calls with no entries
drop out; add ``keep_empty`` to keep them with a null ``size``.

Fields out of a name
~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
   | parse name ~ "(?<op>[a-z]+)\d*_(?<fd>\d+)"
   | derive dir = regex_replace(fname, "/+", "/")
   | group op { n = count() }

``parse`` turns a name such as ``open64_17`` into the columns ``op`` (``open``)
and ``fd`` (``17``). ``regex_replace`` collapses each run of slashes in
``fname`` into one.

Metrics as columns
~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat in ["POSIX", "STDIO"]
   | group name, cat { t = sum(dur) }
   | pivot cat in ["POSIX", "STDIO"] { t = sum(t) }

The result has one row for each ``name`` and the columns ``t.POSIX`` and
``t.STDIO``. A cell is null when the name has no call of that category.
Without ``in`` you get every value (see the reference for the limit).

Fields to rows
~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
   | unpivot rbytes, wbytes as kind, bytes
   | group kind { total = sum(bytes) }

Each call gives one row for ``rbytes`` and one for ``wbytes``; ``kind`` holds
the field name. The fields must have a common type.

Find hosts that are down
~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   any(hosts, .state == "down")

The event matches when some element of ``hosts`` has ``state`` equal to
``"down"``. Use ``all(hosts, .state == "up")`` for the opposite test, and
``^.name`` to read a field of the event inside the test. In a leading
``where`` the test does not skip chunks.

Relate records to other records
-------------------------------

A ``let`` names a row set; sub-queries, arrows (``->``), ``lookup`` and
``union`` read it by key. The rules, limits and cache are in
:doc:`../../reference/duql`.

Calls of the runs of one app
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   let runs = where type == "run";
   where type == "call" and run -> runs.app == "laghos"

The row set ``runs`` runs first. Its ``run`` values whose ``app`` is
``laghos`` become ``run in {...}`` on the scan, so chunks without them are
skipped.

Files no call touched
~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where type == "file"
     and path not in (from data | where type == "call" | select path)

A call with no ``path`` hides no file.

Name each event's host
~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   let hosts = where type == "host" | select hid, host = name;
   where type == "ev"
   | lookup hosts on hid
   | group host { n = count() }

Every event stays, once; an event whose ``hid`` has no host gets a null
``host``. For a key with several rows, use
``lookup hosts on hid into hs | expand hs``.

Share of the whole trace
~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
   | derive share = dur / (from data | where cat == "POSIX" | agg { t = sum(dur) })

A sub-query in an expression gives its one value.

Slower than the average of its own kind
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: text

   where cat == "POSIX"
     and dur > (from data | where name == ^.name | agg { m = mean(dur) })

``^.name`` is the event around the sub-query. The sub-query scans once and
groups by ``name``; every event reads the mean of its own name. See
:doc:`../../reference/duql` for the limits.

Two traces as one
~~~~~~~~~~~~~~~~~

.. code-block:: text

   union (from "other.pfw.gz")
   | group name { n = count() }

Columns match by name. The other file is read with its own index.


Call a plugin function
~~~~~~~~~~~~~~~~~~~~~~

A function a loaded plugin registers runs in a ``derive`` or ``select``
entry. Keep the :class:`~dftracer.utils.plugins.Plugins` set alive while the
query runs.

.. code-block:: python

   from dftracer.utils.trace import TraceViewer
   from dftracer.utils.plugins import Plugins

   plugins = Plugins(["myplug.so"])
   tv = TraceViewer("trace.pfw.gz")
   df = tv.duql("derive e = myplug.entropy(dur, 8) | select name, e").collect()

``| call myplug.head(3)`` runs a table function as the last stage. See
:ref:`duql-plugin-functions` for the argument rules and the limits.


Filter raw JSON events without an index
---------------------------------------

Where there is no index, such as a live trace, a socket or a plugin, check one
JSON line at a time with ``Query::matches``. It applies the same filter text
that ``View`` and the CLI accept.

.. code-block:: cpp

   #include <dftracer/utils/duql/query.h>
   #include <dftracer/utils/json/value.h>

   using namespace dftracer::utils;

   auto q = duql::Query::from_string("cat == \"POSIX\" and dur > 1000");
   json::Document doc;                  // one per reader, reused for every line
   std::string line;
   while (std::getline(std::cin, line)) {
       auto ev = doc.parse(line);       // an object or array; else an error
       if (!ev) continue;
       if (q->matches(*ev)) forward(line);
   }

Given these three lines::

   {"name":"read","cat":"POSIX","dur":2000}
   {"name":"write","cat":"POSIX","dur":10}
   {"name":"MPI_Send","cat":"MPI","dur":5000}

the loop forwards only the first.

A bare name that the event lacks is read under ``args``, the rule for DFTracer
events. For records with an ``args`` object of their own, pass
``duql::ArgsFallback::Off``.

``matches`` looks up only the fields the filter names and builds no tree. To
read a few fields yourself, call ``find`` and ``as_int`` or ``as_double`` on the
value. For files on disk, use ``View``, which reads through the index.


How it runs
-----------

A predicate over indexed fields (``cat``, ``name``, ``pid``, ``ts``, ``dur``,
arrows into row sets) is pushed down to the index, so only matching chunks are
read. Anything else is a SIMD mask over the columnar batch. You write the
predicate once; see
:doc:`../../concepts/indexing-and-pushdown` for the pushdown model.

What's next
-----------

- :doc:`../../reference/duql` to look up the full syntax and grammar.
- :doc:`../../reference/duql-for-sql-and-pandas` to find the duql form of a SQL or pandas task.
- :doc:`../analysis/views` to apply a predicate in a lazy View query.
- :doc:`indexing` to build the index that makes pushdown skip chunks.
- :doc:`../plugins/plugin-aggregation` to filter events with compiled duql in a plugin.
