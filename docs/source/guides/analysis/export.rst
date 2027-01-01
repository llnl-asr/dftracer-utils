:description: Import from and export to pandas, polars, Arrow, Parquet, or NumPy, crossing the Arrow C Data Interface without copying.

Move data in and out
====================

``DataFrame`` and ``Series`` connect directly to external data ecosystems.
Every ``from_*`` classmethod imports external data, and every ``to_*`` method hands it back out.
You can keep the bulk of your analysis in pandas, polars, or plain NumPy while dftracer-utils handles columnar processing.
Most of these paths cross the boundary through the `Arrow C Data Interface <https://arrow.apache.org/docs/format/CDataInterface.html>`_.
Both sides read the shared memory layout directly.
Importing a ``pyarrow.Table`` or a ``polars.DataFrame`` does not copy underlying buffers.

Bring data in
-------------

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils import DataFrame, Series

         df = DataFrame.from_pandas(pandas_df)
         df = DataFrame.from_arrow(pyarrow_table)
         df = DataFrame.from_polars(polars_df)
         df = DataFrame.from_parquet("data.parquet", columns=["dur", "cat"])
         df = DataFrame.from_dict({"cat": ["POSIX", "STDIO"], "dur": [100, 200]})
         df = DataFrame.from_numpy(arr, columns=["a", "b"])  # 2-D array, or {name: 1-D array}

         s = Series.from_pandas(pandas_series)
         s = Series.from_arrow(pyarrow_array)
         s = Series.from_polars(polars_series)
         s = Series.from_numpy(numpy_array)
         s = Series.from_list([1, 2, 3])            # optional dtype= a native DType or a pyarrow type

Only the Arrow paths need pyarrow.
Everything else reads through the native engine, so an environment without pyarrow still imports and exports every column type:

- ``Series.from_arrow`` accepts any object implementing the Arrow PyCapsule protocol via ``__arrow_c_array__`` and imports it without copying.
  ``DataFrame.from_arrow`` takes a ``pyarrow.Table``, a ``RecordBatch``, or any object exposing the duck-typed ``column_names`` and ``column()`` API, importing each column without copying.
- ``from_pandas`` and ``from_polars`` read through NumPy.

  .. list-table::
     :header-rows: 1
     :widths: 30 70

     * - Source
       - Rule
     * - pandas dtypes
       - NumPy-backed and nullable dtypes, categoricals, zoned ``datetime64`` and ``timedelta64`` columns are supported.
     * - polars dtypes
       - Numeric, boolean, text, binary, date, datetime, duration, time, decimal and categorical columns are supported.
         List, array and struct columns import as list and struct columns.
     * - Nulls
       - A float ``NaN`` in pandas, a ``NaT`` and a missing value read as null.
     * - pandas index
       - A non-default index becomes columns after the data columns.
     * - pandas Arrow-backed column
       - It needs pyarrow because pandas needs it to hold one.
     * - pandas ``str`` column
       - A column that pyarrow holds, the pandas 3 default, shares its text buffer without copying.
     * - pandas ``category`` column
       - Categories that are strings give a dictionary-encoded string column.
         Other categories keep their values.
         The column is built from category codes, with or without pyarrow, and preserves category order.

- ``from_parquet`` reads through ``pyarrow.parquet``.
- ``from_dict`` builds the frame natively from these value types:

  - Series.
  - Lists of scalars.
  - NumPy arrays.
  - pandas or polars Series.

  A mapping with any other type, such as a pyarrow array or nested lists, goes through ``pyarrow.table``.

  An empty list or a list of only ``None`` with no ``dtype`` produces a string column of nulls.
  That matches the type ``from_pandas`` assigns to a column of ``None``.
  Use ``astype`` or pass ``dtype=`` to ``Series.from_list`` to type it up front.

- ``Series.from_numpy`` borrows the buffer of a 1-D, C-contiguous, fixed-width numeric array without copying and without pyarrow.
  These arrays are copied natively:

  - Bool, ``float16``, ``datetime64``, ``timedelta64``, text, bytes and object arrays.
  - Non-contiguous arrays.
  - Masked arrays.

  ``DataFrame.from_numpy`` builds each column through ``Series.from_numpy``.

- ``Series.from_list`` has no shared buffer shortcut because a Python list has no buffer to share.
  It natively reads these Python types, using ``None`` for null:

  - ``bool``, ``int``, ``float``, ``str`` and ``bytes``.
  - ``datetime.datetime``, ``datetime.date``, ``datetime.time`` and ``datetime.timedelta``.
  - ``decimal.Decimal``.

  .. list-table::
     :header-rows: 1
     :widths: 30 70

     * - Input
       - Result
     * - Integers beyond int64 range
       - They convert to uint64.
     * - Timestamps
       - They are in microseconds.
         Aware ``datetime.datetime`` values keep the ``zoneinfo`` key, ``UTC`` or a fixed offset.
     * - Decimals
       - They use decimal128 with the widest scale up to 38 digits.
     * - Lists and tuples
       - They become list columns.
     * - Dictionaries
       - They become struct columns with keys in first-seen order and missing keys as null.
     * - Nested lists and dictionaries
       - They work to any depth.

Every ``from_*`` path except ``from_arrow`` works without pyarrow, apart from the specific cases noted above.

Get data out
------------

Everything upstream stays in the native columnar engine.
When you need data in another tool, such as pandas, polars, or an Arrow file, convert at the edge.
The crossing uses the Arrow C Data Interface, so a flat non-null numeric column moves without copying.

To pandas, polars, or Arrow (Python)
------------------------------------

A collected ``DataFrame`` or a single ``Series`` converts on demand:

.. code-block:: python

   tbl = df.to_arrow()       # pyarrow.Table (without copying)
   pdf = df.to_pandas()      # pandas DataFrame
   pldf = df.to_polars()     # polars DataFrame

   arr = df["dur"].to_arrow()    # pyarrow.Array
   np_arr = df["dur"].to_numpy() # NumPy array

By default ``to_pandas()`` gives NumPy dtypes for columns without nulls.
The result for other columns is:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Column
     - ``to_pandas()`` gives
   * - Integer, bool or string with nulls
     - Pandas' own nullable dtype (``Int64``, ``boolean``, ``string``), so ``DataFrame.from_pandas(df).to_pandas()`` keeps those dtypes.
       On pandas 3 a string column with nulls is the default ``str`` dtype, which holds missing values already.
   * - Float
     - It keeps NaN.
   * - Dates and times
     - They keep their NumPy types.
   * - Dictionary-encoded string
     - ``category``.

``from_pandas`` stores a ``category`` column with string categories as a dictionary-encoded column.
``to_pandas`` gives back only the categories that are used.
The categories keep the dictionary order and no string is built per row, with or without pyarrow.

Two options change the result further, and neither needs pyarrow:

.. code-block:: python

   pdf = df.to_pandas(nullable=True)               # Int64, Float64, boolean, string; a null is pd.NA
   pdf = df.to_pandas(index=["name", "hash"])      # those columns become the (Multi)Index

``nullable=True``:

- It gives pandas' own nullable dtypes for integer, float, bool and string columns, even when the column holds no nulls.
- It gives ``category`` for a dictionary column.
- A float NaN stays NaN and only a null is ``pd.NA``.
- Other column types convert as usual.

``index``:

- It moves the named columns into the pandas index in the order given.
- One name produces a flat index.
- Multiple names produce a MultiIndex.
- An unknown name raises ``KeyError`` and a repeated name raises ``ValueError``.

The two options combine.
Using ``nullable=True`` together with ``arrow=True`` raises an error.
``Series.to_pandas`` accepts ``nullable`` as well.
The frame itself has no row index.
Keep key columns in the frame and request the index during export.

The conversions to pandas, NumPy and Python lists run natively in one pass per column, with no pyarrow and no Python object per row for numbers and bools.
On 5,000,000 rows, converting 20 integer and float columns with nulls via ``to_pandas(nullable=True)`` takes about 55 ms.
A bool column with nulls takes 2 ms.
Running ``to_list`` on an integer column with nulls takes about 56 ms, while Python alone needs 50 ms to build such a list.
A string column fills a NumPy object array or a list directly.
Rows with the same text share one string instance, so repeated names allocate once per distinct value.

A dictionary-encoded column keeps its nulls.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Call
     - Result for a dictionary-encoded column
   * - ``to_arrow``
     - An Arrow dictionary array, which pandas and polars read through Arrow as a categorical column.
   * - ``to_pandas``
     - ``category``.
   * - ``to_polars``
     - ``Categorical``.
   * - ``to_list`` and ``to_numpy``
     - Plain strings.
   * - ``from_polars``
     - A ``Categorical`` or ``Enum`` column is read as a dictionary-encoded column, so an ``Enum`` returns as ``Categorical``.
   * - ``to_ipc``
     - The column is written as its values.

``to_list``, ``to_numpy`` and pandas string columns decode each dictionary value once, not once per row.

``from_arrow`` holds ``string`` and ``binary`` text as 16-byte views into the Arrow buffers, as polars does, and ``to_arrow`` copies it back into that type.
A column with the ``arrow.json`` extension is checked once when it comes in.
A cell that is not JSON is an error with the column and the row.
A value with a line break or white space around it is stored on one line.
A column that came in as ``string_view`` or ``binary_view`` exports as a view array with zero copy on pyarrow 16 or later.
``large_string`` and ``large_binary`` stay as they came in.
``to_polars`` reads the native Arrow stream through polars' own Arrow import on polars 1.3 or later without pyarrow.
``to_pandas`` builds a string column from its Arrow array when pandas keeps strings in Arrow.
``benchmarks/groupby_analyzer_bench.py --ops to_pandas`` measures these conversions.

Write Parquet with ``to_parquet`` (or the polars-shaped ``write_parquet``), or through the Arrow edge:

.. code-block:: python

   df.to_parquet("out.parquet")
   # or: import pyarrow.parquet as pq; pq.write_table(df.to_arrow(), "out.parquet")
   # or: df.to_polars().write_parquet("out.parquet")

``to_parquet`` and ``write_parquet`` also write the pandas metadata block.
Because of this metadata, ``pandas.read_parquet`` reads each column like this:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Column
     - ``pandas.read_parquet`` gives
   * - Integer, bool or string that holds a null
     - The nullable extension dtype.
   * - No null
     - The pandas default, such as ``int64`` and ``bool``.
   * - Float with nulls
     - ``float64`` with NaN.

A frame has no memory of the dtype it came from.
A pandas ``Int64`` column with no null returns as ``int64``.
Read with ``dtype_backend="numpy_nullable"`` or cast it if you need ``Int64`` regardless.

``DataFrame.from_parquet`` reads a file or a directory of part files.
A directory written by Dask with its default index holds an extra column named ``__null_dask_index__``.
``from_parquet`` drops this column, and keeps any other stored index as a column.
The part files of such a directory, whose strings are ``large_string``, concatenate with ``concat`` like any other frames.

The native ``DataFrame`` also implements ``__arrow_c_stream__`` and ``Series`` implements ``__arrow_c_array__``, so any Arrow-aware library can pull data directly.

Read and write Arrow IPC files (Python)
---------------------------------------

To read already-written ``.arrow`` IPC files back in, open them with pyarrow and import the table with ``DataFrame.from_arrow``:

.. code-block:: python

   import pyarrow as pa
   from dftracer.utils import DataFrame

   tables = [pa.ipc.open_file(path).read_all() for path in ["a.arrow", "b.arrow"]]
   df = DataFrame.from_arrow(pa.concat_tables(tables))

``df.write_ipc(path)`` writes the frame as an Arrow IPC stream, and ``df.to_ipc()`` gives the same bytes in memory; read either back with ``pa.ipc.open_stream``.
For the IPC file format, convert through pyarrow with ``pa.ipc.new_file(...).write_table(df.to_arrow())``.

The Arrow C Data Interface (C++)
--------------------------------

The bridge without copying is three free functions:

- ``to_arrow``
- ``series_from_arrow``
- ``dataframe_from_arrow``

Where they live:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Item
     - Name
   * - Installed public headers
     - ``dftracer/utils/arrow/arrow.h`` and ``dftracer/utils/arrow/batch.h``
   * - Namespace
     - ``dftracer::utils::arrow``
   * - Library
     - ``dftracer_utils_arrow``, which only Python and tests link

``to_arrow`` returns a ``Batch``.
This is a move-only RAII owner of the paired ``ArrowSchema`` and ``ArrowArray`` whose buffers alias the column.
The caller never manages release callbacks manually.
A ``DataFrame`` exports as a struct array with one child per column.
Every call reports failure as a ``dstd::Result``.
The headers define the Arrow C Data Interface structs directly, so callers do not need an external Arrow library.

.. code-block:: cpp

   #include <dftracer/utils/arrow/arrow.h>

   using namespace dftracer::utils;

   dstd::Result<arrow::Batch> a = arrow::to_arrow(df);   // export without copying
   if (!a) return a.error();
   // Hand (a->schema(), a->array()) to any Arrow consumer, or transfer
   // ownership with a->release_into(&schema, &array).

   // A single column round-trips the same way.
   dstd::Result<arrow::Batch> col = arrow::to_arrow(df.column("dur"));
   dstd::Result<dataframe::Series> s =
       arrow::series_from_arrow(std::move(*col));

The IPC format is ``arrow::Writer`` and ``arrow::Reader`` in ``dftracer/utils/arrow/ipc.h``.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Name
     - Rule
   * - ``arrow::Writer``
     - It goes to a file or to a buffer.
       It takes one ``DataFrame`` per record batch and is closed by ``finish()``.
   * - ``arrow::Reader``
     - It hands back one record batch per ``next()`` as a ``DataFrame``.
   * - ``scan_ipc``
     - It returns a ``LazyFrame`` over the record batches of several files, read in parallel by the engine and honouring the column projection.
   * - ``read_ipc``
     - It is that scan collected.

.. code-block:: cpp

   #include <dftracer/utils/arrow/ipc.h>

   arrow::Writer writer = arrow::Writer::to_buffer();
   writer.write(df);
   writer.finish();
   dstd::RawBuffer<std::uint8_t> bytes = writer.take_bytes();

   dstd::Result<arrow::Reader> reader =
       arrow::Reader::from_bytes(dstd::Span<const std::uint8_t>(
           bytes.data(), bytes.size()));
   while (auto batch = reader->next()) {
       if (!batch->has_value()) break;
       dataframe::DataFrame part = std::move(**batch);
   }

Write a new trace
-----------------

To export matching events back out as a re-indexable ``.pfw.gz`` trace rather than a table, use the trace query's own export path.
Use ``sink_json`` in C++ for newline-delimited events.
Use ``sink_trace`` in C++ or ``TraceViewer.sink_trace(path)`` in Python for the parallel multi-member writer.
``sink_trace`` keeps the events in the order of the trace, and ``sink_json`` writes them as the scan finishes them.
See :doc:`../../api/trace_viewer`.

A worked round trip
-------------------

.. code-block:: python

   import pandas as pd
   from dftracer.utils import Series
   from dftracer.utils.trace import TraceViewer

   result = (
       TraceViewer("traces/")
       .group_by("cat")
       .agg("count", "mean:dur")
       .collect()
   )

   # Do the rest of the analysis in pandas:
   pdf = result.to_pandas()
   pdf["mean_dur"].plot.bar()

   # Or hand a NumPy array straight to something that only wants numbers:
   import numpy as np
   durs = result["mean_dur"].to_numpy()
   np.percentile(durs, 90)

   # Bring an externally-computed column back in:
   adjusted = pd.Series(durs * 1.1, name="adjusted_mean_dur")
   result_with_adjustment = result.with_column(
       "adjusted_mean_dur", Series.from_pandas(adjusted)
   )

``np.asarray(series)`` also works directly because ``Series`` implements the NumPy array protocol.
Series arithmetic (``+ - * /``) and comparisons against another ``Series`` or a Python scalar return a ``Series``, so you rarely need to round-trip through NumPy to do elementwise math.

See also
--------

- :doc:`../data/dataframe` and :doc:`../data/series` for data frame operations.
- :doc:`../core/c-abi` for the C ABI column boundary.
- :doc:`../../concepts/columnar-engine` for details on Arrow bridges and encodings.
- :doc:`../../api/trace_writer` for writing trace archives.
