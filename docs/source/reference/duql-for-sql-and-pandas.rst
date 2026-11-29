:description: Find the duql form of a task that you already know in SQL or pandas, with the three forms side by side.

duql for SQL and pandas users
=============================

Each row gives one task in duql, in SQL over a table named ``trace`` and in pandas over a frame named ``df``.
Every row on this page runs in the test suite and gives the same result in all three forms.

Set up the trace
----------------

This script writes a small trace and loads it two ways.
``tv`` is for duql.
``df`` is for pandas.
Times are in microseconds.

.. code-block:: python

   import gzip

   import pandas as pd
   from dftracer.utils.trace import TraceViewer

   names = {"POSIX": ["read", "write", "open"], "STDIO": ["fread", "fwrite"]}
   with gzip.open("trace.pfw.gz", "wt") as f:
       for i in range(500):
           cat = "POSIX" if i % 2 else "STDIO"
           name = names[cat][(i // 2) % len(names[cat])]
           f.write(
               f'{{"name":"{name}","cat":"{cat}","pid":{1 + (i // 2) % 2},"tid":1,'
               f'"ts":{1000 + i * 10},"dur":{100 + (i * 37) % 2400},"ph":1,"args":{{}}}}\n'
           )

   tv = TraceViewer("trace.pfw.gz")
   df = pd.read_json("trace.pfw.gz", lines=True)

Run a duql query with ``tv.duql(query).collect().to_pandas()``.

Filter
------

.. list-table::
   :header-rows: 1
   :widths: 34 33 33

   * - duql
     - SQL
     - pandas
   * - ``where cat == "POSIX"``
     - ``SELECT * FROM trace WHERE cat = 'POSIX'``
     - ``df[df.cat == "POSIX"]``
   * - ``where cat == "POSIX" and dur > 1ms``
     - ``SELECT * FROM trace WHERE cat = 'POSIX' AND dur > 1000``
     - ``df[(df.cat == "POSIX") & (df.dur > 1000)]``
   * - ``where name in ["open", "fread"]``
     - ``SELECT * FROM trace WHERE name IN ('open', 'fread')``
     - ``df[df.name.isin(["open", "fread"])]``
   * - ``where name like "f%"``
     - ``SELECT * FROM trace WHERE name LIKE 'f%'``
     - ``df[df.name.str.startswith("f")]``

A duration such as ``1ms`` takes the unit of the field it meets.
Here ``dur`` is in microseconds, so ``dur > 1ms`` is ``dur > 1000``.
The SQL and pandas forms need the number.

Case:

- duql ``like`` and pandas ``startswith`` match case.
- ``LIKE`` in SQLite and in MySQL ignores ASCII case by default.
- Use ``ilike`` in duql to ignore ASCII case.

On this trace duql returns no ``args`` column, because ``args`` is empty.
The pandas frame keeps it.

Pick columns
------------

.. list-table::
   :header-rows: 1
   :widths: 34 33 33

   * - duql
     - SQL
     - pandas
   * - ``select name, dur``
     - ``SELECT name, dur FROM trace``
     - ``df[["name", "dur"]]``
   * - ``distinct cat, name``
     - ``SELECT DISTINCT cat, name FROM trace``
     - ``df[["cat", "name"]].drop_duplicates()``

``distinct`` keeps the first-seen order of the keys.

Aggregate
---------

.. list-table::
   :header-rows: 1
   :widths: 34 33 33

   * - duql
     - SQL
     - pandas
   * - ``agg { n = count() }``
     - ``SELECT COUNT(*) AS n FROM trace``
     - ``pd.DataFrame({"n": [len(df)]})``
   * - ``agg { total = sum(dur), avg = mean(dur), longest = max(dur) }``
     - ``SELECT SUM(dur) AS total, AVG(dur) AS avg, MAX(dur) AS longest FROM trace``
     - ``pd.DataFrame({"total": [df.dur.sum()], "avg": [df.dur.mean()], "longest": [df.dur.max()]})``
   * - ``agg { kinds = count_distinct(name) }``
     - ``SELECT COUNT(DISTINCT name) AS kinds FROM trace``
     - ``pd.DataFrame({"kinds": [df.name.nunique()]})``
   * - ``agg { slow = count_if(dur > 1ms) }``
     - ``SELECT COUNT(*) FILTER (WHERE dur > 1000) AS slow FROM trace``
     - ``pd.DataFrame({"slow": [(df.dur > 1000).sum()]})``
   * - ``agg { p50 = quantile(dur, 0.5) }``
     - ``SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY dur) AS p50 FROM trace``
     - ``pd.DataFrame({"p50": [df.dur.quantile(0.5)]})``

``agg`` always gives one row, also over zero input rows.
Every aggregate skips null inputs.
``quantile`` is an estimate with a relative error of at most 1%.
The pandas and SQL forms are exact, so the test compares them with a 2% tolerance.
``PERCENTILE_CONT`` is in PostgreSQL and Oracle, but not in SQLite.

Group
-----

.. list-table::
   :header-rows: 1
   :widths: 34 33 33

   * - duql
     - SQL
     - pandas
   * - ``group cat { n = count(), total = sum(dur) }``
     - ``SELECT cat, COUNT(*) AS n, SUM(dur) AS total FROM trace GROUP BY cat``
     - ``df.groupby("cat", as_index=False).agg(n=("dur", "size"), total=("dur", "sum"))``
   * - ``group cat, pid { avg = mean(dur) }``
     - ``SELECT cat, pid, AVG(dur) AS avg FROM trace GROUP BY cat, pid``
     - ``df.groupby(["cat", "pid"], as_index=False).agg(avg=("dur", "mean"))``
   * - ``group name { n = count() } | where n > 100``
     - ``SELECT name, COUNT(*) AS n FROM trace GROUP BY name HAVING COUNT(*) > 100``
     - ``df.groupby("name", as_index=False).agg(n=("dur", "size")).query("n > 100")``

duql has no ``HAVING``.
A ``where`` after the ``group`` filters the groups.
Rows come out sorted by the key, with null keys last.
A null key is its own group in duql, and pandas drops it unless you pass ``dropna=False``.

Sort and limit
--------------

.. list-table::
   :header-rows: 1
   :widths: 34 33 33

   * - duql
     - SQL
     - pandas
   * - ``sort -dur | take 5``
     - ``SELECT * FROM trace ORDER BY dur DESC LIMIT 5``
     - ``df.sort_values("dur", ascending=False, kind="stable").head(5)``
   * - ``sort ts | skip 10 | take 5``
     - ``SELECT * FROM trace ORDER BY ts LIMIT 5 OFFSET 10``
     - ``df.sort_values("ts", kind="stable").iloc[10:15]``
   * - ``group name { n = count() } | sort -n, name | take 3``
     - ``SELECT name, COUNT(*) AS n FROM trace GROUP BY name ORDER BY n DESC, name LIMIT 3``
     - ``df.groupby("name", as_index=False).agg(n=("dur", "size")).sort_values(["n", "name"], ascending=[False, True]).head(3)``
   * - ``take 2 by cat sort -dur``
     - ``SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY cat ORDER BY dur DESC) AS rn FROM trace) AS t WHERE rn <= 2``
     - ``df.sort_values("dur", ascending=False, kind="stable").groupby("cat").head(2)``

A ``-`` before a key sorts it in descending order.
Nulls come last in both directions unless you write ``nulls first``.
``LIMIT`` is not in the SQL standard, but PostgreSQL, MySQL and SQLite all take it.
``take n by key`` is the top rows of each group.
SQL needs a window function for it, and the SQL form also returns the extra column ``rn``.

Time buckets
------------

.. list-table::
   :header-rows: 1
   :widths: 34 33 33

   * - duql
     - SQL
     - pandas
   * - ``bucket 1ms | agg { n = count() }``
     - ``SELECT ts / 1000 * 1000 AS bucket, COUNT(*) AS n FROM trace GROUP BY ts / 1000 * 1000``
     - ``df.assign(bucket=df.ts // 1000 * 1000).groupby("bucket", as_index=False).agg(n=("ts", "size"))``
   * - ``bucket 1ms | group cat { total = sum(dur) }``
     - ``SELECT ts / 1000 * 1000 AS bucket, cat, SUM(dur) AS total FROM trace GROUP BY ts / 1000 * 1000, cat``
     - ``df.assign(bucket=df.ts // 1000 * 1000).groupby(["bucket", "cat"], as_index=False).agg(total=("dur", "sum"))``

``bucket`` adds a first key named ``bucket`` to the next ``group`` or ``agg``.
The key is the start of the window that holds the event start, aligned to 0, in the unit of ``ts``.

The SQL form uses integer division.
Some engines divide integers to a fraction, so use ``FLOOR(ts / 1000) * 1000`` there.

A bucket with no event gets no row.
Add ``fill`` to get a row for each empty bucket, as in ``bucket 1ms fill | agg { n = count() }``.

Derived columns
---------------

.. list-table::
   :header-rows: 1
   :widths: 34 33 33

   * - duql
     - SQL
     - pandas
   * - ``derive ms = dur / 1000 | select name, ms``
     - ``SELECT name, dur / 1000.0 AS ms FROM trace``
     - ``df.assign(ms=df.dur / 1000)[["name", "ms"]]``
   * - ``derive kind = if(dur > 1ms, "slow", "fast") | group kind { n = count() }``
     - ``SELECT CASE WHEN dur > 1000 THEN 'slow' ELSE 'fast' END AS kind, COUNT(*) AS n FROM trace GROUP BY 1``
     - ``df.assign(kind=df.dur.gt(1000).map({True: "slow", False: "fast"})).groupby("kind", as_index=False).agg(n=("dur", "size"))``

``/`` in duql divides to a fraction, so ``137 / 1000`` is ``0.137``.
Many SQL engines divide two integers to an integer, so the SQL form writes ``1000.0``.
``case { c1 => a1, else => d }`` is the multi-branch form of ``if``.

Window and rank
---------------

.. list-table::
   :header-rows: 1
   :widths: 34 33 33

   * - duql
     - SQL
     - pandas
   * - ``window pid sort ts { gap = ts - lag(ts) } | select pid, ts, gap``
     - ``SELECT pid, ts, ts - LAG(ts) OVER (PARTITION BY pid ORDER BY ts) AS gap FROM trace``
     - ``df.assign(gap=df.ts - df.sort_values("ts", kind="stable").groupby("pid").ts.shift())[["pid", "ts", "gap"]]``
   * - ``window cat sort -dur { r = rank() } | select cat, dur, r | where r <= 2``
     - ``SELECT cat, dur, r FROM (SELECT cat, dur, RANK() OVER (PARTITION BY cat ORDER BY dur DESC) AS r FROM trace) AS t WHERE r <= 2``
     - ``df.assign(r=df.groupby("cat").dur.rank(method="min", ascending=False))[["cat", "dur", "r"]].query("r <= 2")``
   * - ``window pid sort ts { run = running_sum(dur) } | select pid, ts, run``
     - ``SELECT pid, ts, SUM(dur) OVER (PARTITION BY pid ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run FROM trace``
     - ``df.assign(run=df.sort_values("ts", kind="stable").groupby("pid").dur.cumsum())[["pid", "ts", "run"]]``

``window`` keeps every row, in input order, and adds one column for each entry.

- The keys before ``sort`` are the ``PARTITION BY`` of SQL.
- The first row of a partition has a null ``lag``.
- Rows with equal ``sort`` keys keep their input order, so the pandas forms sort with ``kind="stable"``.
- The SQL default frame is ``RANGE``, which adds rows with equal keys together, so the SQL form of ``running_sum`` says ``ROWS``.
- SQL cannot filter on a window result in the same query level, so it needs an outer query.
  In duql the next ``where`` does that.

Join or lookup
--------------

.. list-table::
   :header-rows: 1
   :widths: 34 33 33

   * - duql
     - SQL
     - pandas
   * - ``lookup (from data | group pid { total = sum(dur) }) on pid | select pid, ts, total``
     - ``SELECT t.pid, t.ts, s.total FROM trace AS t LEFT JOIN (SELECT pid, SUM(dur) AS total FROM trace GROUP BY pid) AS s ON t.pid = s.pid``
     - ``df.merge(df.groupby("pid", as_index=False).agg(total=("dur", "sum")), on="pid", how="left")[["pid", "ts", "total"]]``
   * - ``where pid in (from data | where dur > 2495 | select pid)``
     - ``SELECT * FROM trace WHERE pid IN (SELECT pid FROM trace WHERE dur > 2495)``
     - ``df[df.pid.isin(df[df.dur > 2495].pid)]``

``lookup`` is a left join that keeps every row once.
A row with no match gets nulls.
Add ``inner`` to keep only the rows with a match, or ``anti`` to keep only the rows without one.
``lookup ... asof t`` joins the row nearest in time, as pandas ``merge_asof`` does.
``from data`` is the trace itself.
A name from ``let`` or a row set of the record schema works in its place.

Pivot
-----

.. list-table::
   :header-rows: 1
   :widths: 34 33 33

   * - duql
     - SQL
     - pandas
   * - ``group name, cat { t = sum(dur) } | pivot cat in ["POSIX", "STDIO"] { t = sum(t) }``
     - ``SELECT name, SUM(CASE WHEN cat = 'POSIX' THEN dur END) AS "t.POSIX", SUM(CASE WHEN cat = 'STDIO' THEN dur END) AS "t.STDIO" FROM trace GROUP BY name``
     - ``df.pivot_table(index="name", columns="cat", values="dur", aggfunc="sum").add_prefix("t.").reset_index()``

``pivot`` names each new column ``aggregate.value``, such as ``t.POSIX``.
A cell is null when the row has no event for that value.
SQL has no portable pivot, so the SQL form uses ``CASE``.

What is different
-----------------

The three forms give the same rows.
They get there in different ways.

- **Where the data lives.**
  ``pd.read_json`` reads the whole trace into memory before the first filter.
  duql runs on the compressed trace and its index, and a query that names few fields reads only those fields.
- **Which chunks are read.**
  A ``where`` at the start of a query that compares one field with a literal can skip chunks through the index.
  Any other condition is checked on every record that the scan reads.
  See :doc:`duql` for the exact rules.
- **Missing fields.**
  A record with no ``dur`` has a null ``dur`` after the scan, and a JSON ``null`` gives the same null.
  In a leading ``where``, ``x is missing`` and ``x is null`` are different tests.
  pandas gives ``NaN`` for both.
- **Lazy run.**
  ``tv.duql(query)`` does no work.
  ``collect()`` runs the query and ``to_pandas()`` converts the result.
- **Order.**
  Without ``sort``, rows come in file order, then line order.
  A ``group`` sorts by its keys.
  SQL gives no order without ``ORDER BY``.

See also
--------

- :doc:`../tutorials/duql-first-steps`
- :doc:`duql`
- :doc:`../guides/core/duql`
