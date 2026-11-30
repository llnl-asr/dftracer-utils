:description: Learn the duql query language from zero by filtering, grouping, sorting and bucketing a small trace, one query at a time.

Learn duql in ten minutes
=========================

By the end you will write duql queries that filter a trace, group it, rank the groups and cut it into time buckets.
You will chain them into one pipeline that prints a small table.
It takes about ten minutes and runs on your own machine, with no cluster or job queue.

duql is the query language of dftracer-utils.
A duql query is one line of text that says which events you want and what to compute from them.

Before you start
----------------

Install the package (see :doc:`../getting-started/installation`).
This command proves it works.

.. code-block:: bash

   python -c "import dftracer.utils; print('ok')"

.. code-block:: text

   ok

Where you can use duql
----------------------

The query text is the same everywhere.
Only the way you hand it over changes.

- **Python.** ``TraceViewer(path).duql(text)`` returns a lazy frame, and ``collect()`` runs it.
  This page uses Python.
- **C++.** ``View::duql(text)`` does the same.
  See :doc:`../guides/core/duql` for the C++ calls.
- **Command line.** ``dftracer_view trace.pfw.gz -q 'text'`` prints the result.
  See :doc:`../cli`.
- **HTTP server.** ``dftracer_server`` takes a ``duql`` query parameter on its endpoints.
  The server takes one filter and no pipeline stages.
  See :doc:`../guides/serving/http-server`.

If you know SQL or pandas
-------------------------

A duql query reads like a short SQL query or a chain of pandas calls.
Each stage does one thing, and ``|`` passes its rows to the next stage.

.. list-table::
   :header-rows: 1

   * - Task
     - duql
     - SQL
     - pandas
   * - Keep some rows
     - ``where cat == "POSIX"``
     - ``WHERE cat = 'POSIX'``
     - ``df[df["cat"] == "POSIX"]``
   * - Count rows
     - ``agg { n = count() }``
     - ``SELECT COUNT(*) AS n``
     - ``len(df)``
   * - Sum per key
     - ``group name { total = sum(dur) }``
     - ``SELECT name, SUM(dur) AS total ... GROUP BY name``
     - ``df.groupby("name").agg(total=("dur", "sum"))``
   * - Top two
     - ``sort -total | take 2``
     - ``ORDER BY total DESC LIMIT 2``
     - ``.sort_values("total", ascending=False).head(2)``

Each step below that runs a query has a **Same in pandas** box with the pandas code for that step, except the error in step 3.
Run the boxes in order, because a later box uses the names of an earlier one.
It prints the same numbers.
For a longer list, see :doc:`../reference/duql-for-sql-and-pandas`.

1. Make a small trace
---------------------

Work in a new folder, and keep the trace there.
This script writes ``trace.pfw.gz`` with 500 events.
Half of them are ``POSIX`` calls named ``read``, ``write`` and ``open``.
The other half are ``STDIO`` calls named ``fread`` and ``fwrite``.
Two processes share the work.

.. code-block:: python

   import gzip

   names = {"POSIX": ["read", "write", "open"], "STDIO": ["fread", "fwrite"]}
   with gzip.open("trace.pfw.gz", "wt") as f:
       for i in range(500):
           cat = "POSIX" if i % 2 else "STDIO"
           name = names[cat][(i // 2) % len(names[cat])]
           f.write(
               f'{{"name":"{name}","cat":"{cat}","pid":{1 + (i // 2) % 2},"tid":1,'
               f'"ts":{1000 + i * 10},"dur":{100 + (i * 37) % 2400},"ph":1,"args":{{}}}}\n'
           )

The script prints nothing.
Check that the file is there.

.. code-block:: python

   import os

   print(os.path.getsize("trace.pfw.gz") > 0)

.. code-block:: text

   True

Times in this trace are in microseconds.
The events start between ``ts`` 1000 and ``ts`` 5990, so the trace is about 5 ms long.

2. Run your first query
-----------------------

Open the trace and set up a small helper, so each later step is one line.
``TraceViewer`` reads the trace.
``duql()`` takes the query text and does no work yet.
``collect()`` runs it.

.. code-block:: python

   from dftracer.utils.trace import TraceViewer

   tv = TraceViewer("trace.pfw.gz")

   def show(query):
       print(tv.duql(query).collect().to_pandas())

Now ask for the events of one category.
``where`` keeps the rows for which its condition is true, and ``take 5`` keeps the first five.

.. code-block:: python

   show('where cat == "POSIX" | take 5')

.. code-block:: text

       name    cat  pid  tid    ts  dur  ph
   0   read  POSIX    1    1  1010  137   1
   1  write  POSIX    2    1  1030  211   1
   2   open  POSIX    1    1  1050  285   1
   3   read  POSIX    2    1  1070  359   1
   4  write  POSIX    1    1  1090  433   1

.. dropdown:: Same in pandas

   .. code-block:: python

      import pandas as pd

      df = pd.read_json("trace.pfw.gz", lines=True).drop(columns="args")
      print(df[df["cat"] == "POSIX"].head(5))

   .. code-block:: text

          name    cat  pid  tid    ts  dur  ph
      1   read  POSIX    1    1  1010  137   1
      3  write  POSIX    2    1  1030  211   1
      5   open  POSIX    1    1  1050  285   1
      7   read  POSIX    2    1  1070  359   1
      9  write  POSIX    1    1  1090  433   1

pandas reads the whole file into memory first.
The ``drop`` removes the ``args`` column, which is empty in this trace.
Its row labels are the line numbers in the file, so they skip the STDIO rows.
The later boxes use this ``df``.

The first call builds an index next to the trace, in a ``.dftindex`` folder.
It is safe to delete, and the next run builds it again.
You may also see a few ``INFO`` log lines on the screen.
They are not part of the result.

The trace has eight fields, but ``args`` is empty in every event, so duql leaves it out and you see seven columns.

Each ``|`` passes the rows from one stage to the next.
Read the query as "keep the POSIX events, then take five".
Text in quotes is a string, and ``==`` tests for equality.

3. Fix a mistake
----------------

A single ``=`` is a common slip.
Run it on purpose, so you know what the error looks like.

.. code-block:: python

   try:
       show('where cat = "POSIX"')
   except Exception as e:
       print(e)

.. code-block:: text

   View::duql duql parse error at line 1, column 10:
     where cat = "POSIX"
               ^
     Expected '|', an operator or the end of the query, got '='

The caret points at the first character duql could not read.
Change ``=`` to ``==`` and the query runs.
A parse error does not touch the trace, so you can retry as often as you like.

4. Count the matches
--------------------

A table of rows is long, so count them.
``agg`` turns all the input rows into one row.
``n = count()`` names the column ``n`` and fills it with the row count.

.. code-block:: python

   show('where cat == "POSIX" | agg { n = count() }')

.. code-block:: text

        n
   0  250

You get 250, half of the 500 events.
The braces hold the columns you want, each written as ``name = expression``.

.. dropdown:: Same in pandas

   .. code-block:: python

      print((df["cat"] == "POSIX").sum())

   .. code-block:: text

      250

.. dropdown:: Same in plain Python

   .. code-block:: python

      import gzip
      import json

      n = 0
      with gzip.open("trace.pfw.gz", "rt") as f:
          for line in f:
              if json.loads(line)["cat"] == "POSIX":
                  n += 1
      print(n)

   .. code-block:: text

      250

The plain loop reads and parses every line of the trace.
duql reads the index first and skips the parts of the trace that cannot match.

5. Compare durations with units
-------------------------------

A duration can carry a unit.
``1ms`` means one millisecond, and duql turns it into the unit of ``dur`` for you.
In this trace ``dur`` is in microseconds, so ``dur > 1ms`` means ``dur > 1000``.
The units are ``ns``, ``us``, ``ms``, ``s``, ``m``, ``h`` and ``d``.

.. code-block:: python

   show('where dur > 1ms | agg { n = count() }')

.. code-block:: text

        n
   0  305

305 events ran longer than a millisecond.
Combine conditions with ``and``, ``or`` and ``not``.
Add the category and the count drops.

.. code-block:: python

   show('where cat == "POSIX" and dur > 1ms | agg { n = count() }')

.. code-block:: text

        n
   0  153

A list test says "one of these" in a short form.
``name in ["open", "fread"]`` is the same as ``name == "open" or name == "fread"``.

.. code-block:: python

   show('where name in ["open", "fread"] | agg { n = count() }')

.. code-block:: text

        n
   0  208

.. dropdown:: Same in pandas

   .. code-block:: python

      print((df["dur"] > 1000).sum())
      print(((df["cat"] == "POSIX") & (df["dur"] > 1000)).sum())
      print(df["name"].isin(["open", "fread"]).sum())

   .. code-block:: text

      305
      153
      208

pandas has no units, so you write ``1000`` and keep in mind that it means microseconds.

Exercise.
How many events are named ``read``?
Predict a number, then run ``where name == "read" | agg { n = count() }``.

.. code-block:: text

       n
   0  84

The ``read`` calls are a third of the 250 POSIX events, so a number near 83 is a good guess.

6. Pick the fields you want
---------------------------

An event has seven fields, and you rarely need all of them.
``select`` keeps only the ones you list, in the order you list them.

.. code-block:: python

   show('where cat == "POSIX" and dur > 1ms | select name, ts, dur | take 5')

.. code-block:: text

       name    ts   dur
   0   read  1250  1025
   1  write  1270  1099
   2   open  1290  1173
   3   read  1310  1247
   4  write  1330  1321

.. dropdown:: Same in pandas

   .. code-block:: python

      is_long_posix = (df["cat"] == "POSIX") & (df["dur"] > 1000)
      print(df.loc[is_long_posix, ["name", "ts", "dur"]].head(5))

   .. code-block:: text

           name    ts   dur
      25   read  1250  1025
      27  write  1270  1099
      29   open  1290  1173
      31   read  1310  1247
      33  write  1330  1321

The five rows are the first long POSIX calls in trace order.
The ``select`` comes after the ``where``, so it only trims the columns of the rows that passed.

7. Group and aggregate
----------------------

``group`` makes one row for each distinct value of a key.
The braces say what to compute inside each group.
Here the key is ``name``, and the block has a count, a sum and a mean.

.. code-block:: python

   show('where cat == "POSIX" | group name { n = count(), total = sum(dur), avg = mean(dur) }')

.. code-block:: text

       name   n   total          avg
   0   open  83  104721  1261.698795
   1   read  84  106200  1264.285714
   2  write  83  105779  1274.445783

.. dropdown:: Same in pandas

   .. code-block:: python

      posix = df[df["cat"] == "POSIX"]
      print(posix.groupby("name").agg(n=("dur", "size"), total=("dur", "sum"), avg=("dur", "mean")))

   .. code-block:: text

              n   total          avg
      name
      open   83  104721  1261.698795
      read   84  106200  1264.285714
      write  83  105779  1274.445783

The boxes in steps 8 and 9 use this ``posix``.

The rows come out sorted by the key.
You can also skip the names.
An entry with no name gets one from its text, such as ``count`` and ``sum_dur``.

.. code-block:: python

   show('group cat { count(), sum(dur), mean(dur) }')

.. code-block:: text

        cat  count  sum_dur  mean_dur
   0  POSIX    250   316700    1266.8
   1  STDIO    250   317050    1268.2

The ``dur`` sum is in microseconds, as in the trace.
Divide inside the aggregate if you want milliseconds, such as ``sum(dur / 1000)``.

Exercise.
Group all the events by ``pid``, and count them and sum ``dur``.
Run ``group pid { n = count(), total = sum(dur) }``.

.. code-block:: text

      pid    n   total
   0    1  250  317225
   1    2  250  316525

The two processes did the same number of calls, and process 1 spent a little more time.

8. Sort and keep the top rows
-----------------------------

``sort`` orders the rows, and a ``-`` in front of the key means largest first.
``take`` then keeps the first rows.
Together they give a top list.

.. code-block:: python

   show('where cat == "POSIX" | group name { n = count(), total = sum(dur) } | sort -total')

.. code-block:: text

       name   n   total
   0   read  84  106200
   1  write  83  105779
   2   open  83  104721

Keep the top two.

.. code-block:: python

   show('where cat == "POSIX" | group name { n = count(), total = sum(dur) } | sort -total | take 2')

.. code-block:: text

       name   n   total
   0   read  84  106200
   1  write  83  105779

.. dropdown:: Same in pandas

   .. code-block:: python

      by_name = posix.groupby("name").agg(n=("dur", "size"), total=("dur", "sum"))
      print(by_name.sort_values("total", ascending=False).head(2))

   .. code-block:: text

              n   total
      name
      read   84  106200
      write  83  105779

The ``sort`` runs on the columns that ``group`` made, so ``total`` is a valid key here.
Without the ``-`` you get the smallest first.

9. Cut the trace into time buckets
----------------------------------

``bucket`` splits time into equal windows.
It works together with the ``group`` or ``agg`` that follows it.
Each bucket becomes a row, and its ``bucket`` column holds the start time of the window.

.. code-block:: python

   show('where cat == "POSIX" | bucket 1ms | agg { n = count(), total = sum(dur) }')

.. code-block:: text

      bucket   n  total
   0    1000  50  54300
   1    2000  50  71300
   2    3000  50  59500
   3    4000  50  69300
   4    5000  50  62300

.. dropdown:: Same in pandas

   .. code-block:: python

      bucket = posix["ts"] // 1000 * 1000
      print(posix.groupby(bucket.rename("bucket")).agg(n=("dur", "size"), total=("dur", "sum")))

   .. code-block:: text

               n  total
      bucket
      1000    50  54300
      2000    50  71300
      3000    50  59500
      4000    50  69300
      5000    50  62300

In pandas you make the bucket key yourself.
Round ``ts`` down to a whole millisecond.

A bucket holds the events that start in it.
Each 1 ms window has 50 POSIX events, and the bucket that starts at 2000 spent the most time.

Put a ``group`` after the ``bucket`` and each bucket splits by key.
Here the buckets are 2 ms wide.

.. code-block:: python

   show('where cat == "POSIX" | bucket 2ms | group name { n = count() }')

.. code-block:: text

      bucket   name   n
   0       0   open  16
   1       0   read  17
   2       0  write  17
   3    2000   open  34
   4    2000   read  33
   5    2000  write  33
   6    4000   open  33
   7    4000   read  34
   8    4000  write  33

The first bucket starts at 0 and holds only the events before 2000, so it has fewer rows.

Exercise.
Cut the ``STDIO`` events into 2 ms buckets.
For each bucket, count the events and find the longest ``dur`` with ``max(dur)``.
Run ``where cat == "STDIO" | bucket 2ms | agg { n = count(), longest = max(dur) }``.

.. code-block:: text

      bucket    n  longest
   0       0   50     2468
   1    2000  100     2478
   2    4000  100     2498

10. Chain it all in one pipeline
--------------------------------

You have used each stage on its own.
Now join them.
This query finds the two POSIX calls that are slowest on average among the calls longer than 1 ms, and shows two columns.

.. code-block:: python

   show('where cat == "POSIX" and dur > 1ms | group name { n = count(), avg = mean(dur) } | sort -avg | take 2 | select name, avg')

.. code-block:: text

       name          avg
   0  write  1727.588235
   1   open  1727.040000

.. dropdown:: Same in pandas

   .. code-block:: python

      long_posix = df[(df["cat"] == "POSIX") & (df["dur"] > 1000)]
      by_name = long_posix.groupby("name").agg(n=("dur", "size"), avg=("dur", "mean"))
      print(by_name.sort_values("avg", ascending=False).head(2)[["avg"]])

   .. code-block:: text

                     avg
      name
      write  1727.588235
      open   1727.040000

Read it from left to right.
Each stage gets the rows from the stage before it, so you can build a long query one ``|`` at a time and run it after each addition.
A later stage can use only the columns that the stage before it made, which is why ``select name, avg`` comes last.

The same text runs in the command line tool.
Pass the trace and the query.

.. code-block:: bash

   dftracer_view trace.pfw.gz -q 'where cat == "POSIX" | group name { n = count(), total = sum(dur) } | sort -total | take 2'

.. code-block:: text

   {"name":"read","n":84,"total":106200}
   {"name":"write","n":83,"total":105779}

The tool prints one JSON object for each row.

What you built
--------------

You filtered with ``where``, counted with ``agg``, trimmed with ``select``, summarized with ``group``, ranked with ``sort`` and ``take``, and split time with ``bucket``.
Then you chained them with ``|``.

What's next
-----------

- :doc:`../guides/core/duql` has recipes for time per function, moving rates, ranks, joins and macros.
- :doc:`../reference/duql` lists every token, stage, function and aggregate.
- :doc:`../guides/analysis/aggregation` covers grouping and aggregation in depth.
- :doc:`first-analysis` shows the same trace flow with the Python builder and C++.
