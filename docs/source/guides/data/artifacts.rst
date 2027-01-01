:description: Save tables, notes and plots of a trace analysis in one .dfa artifact file, read them back from Python or the shell, and write one table from many workers.

Keep the results of an analysis in one file
===========================================

.. admonition:: Goal
   :class: goal

   Keep the tables, notes and plots of an analysis together in one ``.dfa`` file, and read each one back by its name.

.. code-block:: python

   from pathlib import Path
   from dftracer.utils import Artifact, DataFrame, col

   steps = DataFrame.from_dict({"rank": [0, 0, 7, 7], "dur": [10, 12, 95, 90]})

   run = Artifact("run1.dfa")
   run.save("steps", steps, meta={"filter": "io"})
   run.save("why", "Rank 7 was slow")
   run.save("plot", Path("plot.png").read_bytes(), media_type="image/png")

A frame becomes a table, a ``str`` a note and ``bytes`` a blob.
The first save makes the file.

``save`` replaces an item of the same name.
Do not give an artifact a name that ends in ``.lock``, because ``run1.dfa.lock`` is the lock file of ``run1.dfa``.

Before you begin
----------------

- Have a result to save: a :doc:`DataFrame <dataframe>`, a :doc:`LazyFrame <lazyframe>`, or a pandas or polars frame.

Save from the shell
-------------------

``dftracer_artifact`` does the same work without Python:

.. code-block:: bash

   dftracer_artifact save run1.dfa why --text "Rank 7 was slow"
   dftracer_artifact save run1.dfa plot plot.png
   dftracer_artifact save run1.dfa events rows.pfw.gz --table

Without ``--table`` the command saves the bytes of the file as a blob.
With it, the command saves the rows of a trace or a table file as a table.

See what is in the file
-----------------------

.. code-block:: python

   run.list()

.. code-block:: bash

   dftracer_artifact list run1.dfa
   dftracer_artifact list run1.dfa --json

``--json`` prints one JSON object per item, for ``jq`` or a script.

Read an item
------------

.. code-block:: python

   run.read_table("steps")
   run.read_text("why")
   run.read_bytes("plot")

   slow = run.scan("steps").filter(col("dur") > 50).collect()

``scan`` gives a plan that reads only the columns and rows that the query needs, so use it for a large table.
A table that came from pandas gives the same pandas frame back with ``run.read_table(name).to_pandas()``.
When two columns have one name, most columns come back with plain types, such as ``int64`` for ``Int64``.

.. code-block:: bash

   dftracer_artifact read run1.dfa steps --limit 20
   dftracer_artifact read run1.dfa plot -o plot.png

The command prints a table as JSON lines and a note as its text.

Save several items at once
--------------------------

.. code-block:: python

   with run.batch() as batch:
       batch.save("slow", slow)
       batch.save("why", "Rank 7 was slow in each step")

Other readers see all changes of a batch or none.

Save one table from many workers
--------------------------------

Each worker saves its rows as one partition of the table:

.. code-block:: python

   def save_rows(rows, rank, size):
       Artifact("run1.dfa").save("events", rows, partition=rank, num_partitions=size)

   for rank in range(2):  # in a job, each rank makes one of these calls
       save_rows(steps, rank, 2)

- The numbers start at 0, and the workers can save in any order.
- ``num_partitions`` is the number of partitions in the whole table.
  The table cannot be read before all of them are there.
- All partitions have the same columns.

Remove the table before you run the job again.
A second run that stops half way leaves its new partitions beside the old ones, and the table then mixes both runs.

.. code-block:: python

   run.remove("events")

A partition cannot go into a table that was saved whole, so give the two different names.

From the shell, add ``--partition`` and ``--num-partitions`` to ``save --table``.

Clean up
--------

.. code-block:: python

   run.remove("slow")
   run.compact()

.. code-block:: bash

   dftracer_artifact remove run1.dfa why
   dftracer_artifact compact run1.dfa

``remove`` takes an item out of the list.
The bytes of a removed or replaced item stay in the file until ``compact``.

Move or copy the file
---------------------

Large partitions are files in a folder beside the ``.dfa`` file.
Run ``compact`` first, which puts them all into the one file:

.. code-block:: bash

   dftracer_artifact compact run1.dfa
   cp run1.dfa /path/to/results/

Check a file
------------

.. code-block:: python

   report = run.verify()
   print(report)          # one line per item
   assert report.ok

.. code-block:: bash

   dftracer_artifact verify run1.dfa

``verify`` reads every item and its part files, so run it after a copy or before you delete the original.
The command exits with 1 when it finds a problem.

Make filters faster on a file you trust
---------------------------------------

.. code-block:: python

   mine = Artifact("run1.dfa", trusted=True)
   slow = mine.scan("steps").filter(col("dur") > 50).collect()

The file keeps the smallest and the largest value of each part of a column.
With ``trusted=True`` a filter believes them and skips the parts that cannot match.
A file that somebody made with wrong values hides rows, and only ``verify`` shows it.

Use it only for a file that you or your own job wrote.
For a file from somebody else, run ``verify`` first.

Choose between an artifact and a table file
-------------------------------------------

.. list-table::
   :header-rows: 1

   * - You want to
     - Use
   * - Keep several tables, notes and plots together
     - An artifact
   * - Write one table from many workers
     - An artifact
   * - Read only some columns or rows of a large table
     - An artifact
   * - Read one table with ``zcat``, ``jq`` or your own parser
     - A :doc:`table file <save-tables>`

What's next
-----------

- :doc:`save-tables` for one table as JSON lines.
- :doc:`lazyframe` for more queries on ``run.scan(name)``.
- :doc:`/api/artifact` for each method and its errors.
- :ref:`cli-artifact` for each option of the command.
