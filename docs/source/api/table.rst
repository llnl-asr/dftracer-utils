:description: Reference for DataFrame.write_table and TraceViewer, which store a DataFrame as a typed DFTracer table file and read it back.

Tables (DataFrame.write_table, TraceViewer)
===========================================

``DataFrame.write_table`` stores a dftracer.utils ``DataFrame`` as DFTracer-style
files of JSON lines, and ``TraceViewer(path).collect()`` reads them back as a
dftracer.utils ``DataFrame``. A path ending in ``.pfw.gz`` is one gzip file,
readable with ``zcat`` and ``jq``, whose members decode in parallel; ``.pfw``
is plain text; any other path is a folder of ``part-NNNNN.pfw.gz`` files.
Encoding and decoding run in C++.

.. code-block:: python

   from dftracer.utils import DataFrame
   from dftracer.utils.trace import TraceViewer

   df = DataFrame.from_dict(
       {"proc": ["a", "b", "a"], "calls": [3, 5, 7], "time": [0.5, 1.5, 2.0]}
   )
   summary = df.write_table("frame.pfw.gz", name="frame", meta={"source": "demo"}, mode="overwrite")
   frame = TraceViewer("frame.pfw.gz").collect()
   busy = frame.filter(frame["calls"] > 3)
   totals = frame.group_by("proc").sum()

``frame.to_pandas()`` with no arguments gives the exact pandas frame that was
written, with its dtypes, categories and index.
This works because the frame a table read returns carries the table header.
``write_table`` stores a header that keeps it.

.. code-block:: python

   import pandas as pd

   original = DataFrame.from_pandas(
       pd.DataFrame({"a": pd.array([1, None], dtype="Int64"), "s": ["x", None]})
   )
   original.write_table("typed.pfw.gz", name="typed", mode="overwrite")
   exact = TraceViewer("typed.pfw.gz").collect().to_pandas()

A table can sit in the same folder as traces, such as a checkpoint written next to the traces it came from.
When the files given to ``TraceViewer``, the ``Indexer`` or ``discover_trace_files`` hold both traces and tables, the tables are left out and only the traces are read.
A file is a table when its first line is a dftu.table header record.
When every file is a table, they are read as one table.

A new frame (a filter, a join) has no header, and a frame changed in place
(``df["a"] = ...``, ``df.loc[...] = ...``) drops it. ``to_pandas`` with an explicit ``arrow``, ``nullable`` or ``index``
argument ignores the header too. Each of these behaves as ``to_pandas`` does
for any frame.

Writing
-------

The verb chooses what is written.

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Verb
     - What it writes
   * - ``write_table``
     - Typed records: line 1 is the header and every other line is one row.
   * - ``LazyFrame.sink_table`` and ``TraceViewer.sink_table``
     - A plan, the same way, without collecting it.
   * - ``write_trace``, ``LazyFrame.sink_trace`` and ``TraceViewer.sink_trace``
     - DFTracer events.
       They need the event envelope (``name``, ``cat``, ``pid``, ``tid``, ``ts``, ``ph``, with ``dur`` and ``args.<key>`` columns).
       A plan without it raises an error that names the missing columns.
   * - ``sink(path, format=...)`` on a plan and ``write(path, format=...)`` on a frame
     - A plugin format.
       ``format`` is required.

A ``TraceViewer.sink_trace`` of the viewer's own events (no column op, select, row window or ``partition_by``) writes each event line as the trace holds it.
So a key that no column carries stays.
Any other plan writes each value of an ``args.<key>`` column with its JSON type, so 5 stays 5 and "5" stays "5".

Options:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Option
     - What it does
   * - ``lazy=True``
     - Taken by the sink verbs.
       It returns a :class:`~dftracer.utils.LazyResult` for :func:`~dftracer.utils.collect_all`.
       The write verbs run at once.
   * - ``name`` and ``meta``
     - Set the table name and metadata, so only the table verbs take them.
   * - ``mode="error"``
     - Refuses an existing target.
   * - ``mode="overwrite"``
     - Replaces an existing target.
   * - ``part_size``
     - The rows of one part of a folder.
   * - ``TraceWriteOptions``
     - Sets ``level``, ``member_size`` (0 is automatic, 4 MiB of text per gzip member) and ``build_index``.

The output is staged next to the target (``.<name>.tmp-<id>``), synced and renamed into place.
So a failed write leaves nothing at the target.
A leftover staging path of a crashed write is removed by the next write of that target.

One index is built for all the files, after the rename.
A crash between the two leaves data that readers scan.

A streamed plan cannot know before it runs whether a column holds a null or how
many rows it has.
The header of a ``sink_table`` therefore types integers and booleans as the
nullable pandas dtypes.
It starts with ``nrows`` ``-1`` in a 20-character slot.
The writer overwrites the slot with the part's row count before it syncs.
It also writes the CRC32 of the header member.
A reader refuses a file whose slot still holds ``-1``.
``DataFrame.write_table`` knows both and writes them at once.

Columns of the frame a table read returns
-----------------------------------------

The columns are the engine's types: Int64, Uint64, Float64, Bool and String, with a null for NA (a float NaN stays a value).

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Column
     - What it holds
   * - ``category``
     - Its labels as plain values (the native column is not dictionary-encoded).
   * - List column whose field has an ``elem_dtype``
     - A native List column whose items have exactly that type: ``int32`` gives an Int32 child, not Int64.
   * - List column with no ``elem_dtype`` (a file from an older version or another tool)
     - The JSON text of each cell.
   * - Set column
     - The JSON text of each cell.

``to_pandas()`` restores the categories and builds the sets and lists.
``to_pandas(set_type=...)`` builds each set cell with another type, such as ``frozenset`` or a ``set`` subclass, from the list of its values.

The header's index levels are the frame's row index, so ``frame.index_names()`` lists them.

Writing a dftracer.utils frame
------------------------------

A dftracer.utils frame is written from its columns:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Column
     - Written as
   * - Any column
     - It keeps its width (``int32``, ``uint8``, ``float32``).
   * - A column that holds a null
     - A nullable dtype (``Int32``, ``Float64``, ``boolean``), so a null stays apart from NaN.
   * - String
     - ``object``
   * - Dictionary-encoded string
     - ``category``

The frame's row index names become the header's index.

A list column of integers, floats (``float16`` too), bools, strings, dates,
timestamps or ``decimal128`` values is written with the ``elem_dtype`` of its
items.
Two kinds of list column have no known item type.
One is a list column made by a plan written through ``sink``, because the plan
knows only that it is a list.
The other is a list column of a pandas object column (``from_pandas``).
These are written without ``elem_dtype`` and read back as JSON text.
A column of another type is refused with ``TypeError``.
Examples are a scalar timestamp, a struct and a list of other items.

File format
-----------

Line 1 is a ``ph`` 4 record.
Its ``args`` hold these keys:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Key
     - Value
   * - ``format``
     - ``"dftu.table"``
   * - ``format_version``
     - The ``table`` line of ``VERSION``.
   * - ``table``
     - The table name.
   * - ``nrows``
     - The row count.
   * - ``index``
     - The index levels, as fields.
   * - ``index_names``
     - The index names.
   * - ``fields``
     - The fields.
   * - ``meta``
     - The metadata.

Each field has a ``name`` and the exact pandas ``dtype``.
Some fields add more keys:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Field
     - Added keys
   * - ``category``
     - ``categories``, ``ordered`` and ``categories_dtype``.
       The ``categories_dtype`` is the dtype of the categories, restored exactly, such as ``int32`` or ``float32``.
   * - ``object`` of sets or lists
     - ``elem`` (``"set"`` or ``"list"``).
   * - List written from a column of known item type
     - ``elem_dtype``, the pandas-style name of the items.
   * - ``ArrowDtype``
     - ``arrow_type``, the text of its pyarrow type (``"string"``, ``"int64"``, ``"double"``), which the reader rebuilds with ``pyarrow.type_for_alias``.
       This keeps ``ArrowDtype(pa.string())`` apart from ``StringDtype("pyarrow")``, which print alike.

The item names of ``elem_dtype`` are:

- ``int8`` to ``int64`` and ``uint8`` to ``uint64``
- ``float16``, ``float32`` and ``float64``
- ``bool`` and ``string``
- ``date32`` and ``date64``
- ``timestamp[unit]`` and ``timestamp[unit, tz=zone]``
- ``decimal128(precision, scale)``

Here ``unit`` is ``s``, ``ms``, ``us`` or ``ns``.
A ``StringDtype`` with NA names its storage, as ``string[pyarrow]`` or ``string[python]``.

Every other line is a ``ph`` 3 record whose ``args`` hold one row, in field order.

``format_version`` is the string ``"MAJOR.MINOR"`` (the ``table`` line of ``VERSION``, ``"1.0"`` today).

- A new optional header key raises the minor.
- A change that an old reader cannot read raises the major.
- A reader takes a file whose major equals its own and whose minor is not greater.
- It refuses any other value, a malformed string or an unknown major.
- The error names the file's value and the reader's own version.
- The integer ``1``, as DFAnalyzer's writer stamps it, reads as ``"1.0"``.

Rules for list fields:

- A list field with no ``elem_dtype`` reads as JSON text.
- A present ``elem_dtype`` must be a valid item name on a list field, else the reader refuses the header.
- A list cell must be a well-formed JSON array of values of that type.
- A finite value that overflows a ``float32`` or ``float16`` item is refused.
- A malformed cell is an error that names the row and the column.

Cell values:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Value
     - Written as
   * - NA
     - ``null``
   * - NaN, ``+inf`` and ``-inf``
     - The strings ``"NaN"``, ``"Infinity"`` and ``"-Infinity"``, so a nullable float column keeps NaN apart from NA.
   * - Other floats
     - The shortest text that reads back to the same bits.
   * - Infinite float category label
     - The same way.
   * - Category cell
     - Its label.
   * - Set or list cell
     - A JSON array.
       A null item of a list is ``null`` and a null list is ``null``.
   * - Float item that is NaN or infinite
     - The same strings as a float cell.
   * - Date or timestamp item
     - Its stored count (days for ``date32``, milliseconds for ``date64``, the unit of a timestamp).
   * - Decimal item
     - The string of its exact value, such as ``"-12.30"``.

``DataFrame.from_pandas`` turns a pandas index into columns and the frame's row index.
An unnamed level is stored as ``__index_level_<i>__`` and restored without a name.
DFAnalyzer's checkpoint tables use the same format, and each side reads the other's files.

What a table carries
--------------------

Carried:

- ``int8`` to ``int64``, ``uint8`` to ``uint64``, ``float32``, ``float64`` and ``bool``.
- The nullable ``Int*``, ``UInt*``, ``Float32``, ``Float64`` and ``boolean``.
- Strings, and dictionary-encoded string columns as ``category``.
- Lists of integers, floats, bools or strings.

A column of another type (timestamps, structs) is refused with ``TypeError``.

A table file written by another tool may also hold Arrow-backed dtypes, set and list columns and categories of numbers.
A table read restores them and keeps them when the frame is written again.

Folders
-------

A table read of a folder reads every ``*.pfw.gz`` in it in part-number order
and concatenates them; the parts must agree on their fields (including the
``elem_dtype`` of a list) and index.
``write_table`` with ``part_size`` writes such a folder. A folder is always gzip:
``TraceWriteOptions(compress=False)`` for a folder raises, and plain output is
one ``.pfw`` file.

Classes
-------

.. autoclass:: dftracer.utils.SinkSummary

.. autoclass:: dftracer.utils.TraceWriteOptions

.. automethod:: dftracer.utils.DataFrame.write_table

.. automethod:: dftracer.utils.DataFrame.write_trace

.. automethod:: dftracer.utils.DataFrame.write

.. automethod:: dftracer.utils.LazyFrame.sink_table

.. automethod:: dftracer.utils.LazyFrame.sink_trace

.. automethod:: dftracer.utils.LazyFrame.sink
