:description: Get and operate on one typed Series column or expression with SIMD kernels: reducers, element-wise math, scans, strings, and edge conversions.

Work with Series and expressions
================================

A ``Series`` is one typed column using SIMD (Highway) kernels over a
flat, dictionary, or selection-encoded buffer, NumPy-like in Python.
Every op below returns a new ``Series`` without mutating in place and stays
inside the native engine.
``to_arrow``, ``to_pandas``, ``to_numpy``, and ``to_polars`` are conversions at
the edge.
For how a ``DataFrame`` holds these columns see :doc:`dataframe`.

Get a Series
-------------

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         dur = df["dur"]        # __getitem__
         dur = df.column("dur")

   .. tab-item:: C++

      .. code-block:: cpp

         Series dur = df.column("dur");  // shares the frame's buffer, zero-copy

Or build one from data you already have.

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils import Series

         s = Series(arr)              # a NumPy array: its type is kept, its values copied
         s = Series(pandas_series)    # the same, with the name and the row labels
         s = Series.from_numpy(arr)   # as above, but numbers borrow the array's memory
         s = Series.from_pandas(pandas_series)
         s = Series.from_arrow(pyarrow_array)
         s = Series.from_polars(polars_series)
         s = Series.from_list([1, 2, 3])

   .. tab-item:: C++

      ``Series::flat`` (and the ``flat_i64`` / ``flat_f64`` shorthands) copy a
      fixed-width buffer; ``strings`` / ``structs`` / ``list`` build the nested
      encodings. To wrap external memory with **no copy**, use
      ``Series::from_borrowed``: the column points straight at your buffer, which
      you keep alive until the release callback fires.
      It runs exactly once when the column's last reference is dropped,
      possibly off the creating thread.

      .. code-block:: cpp

         std::vector<std::int64_t> v = {1, 2, 3};

         // Copying factories.
         Series a = Series::flat_i64(v.data(), v.size());

         // Zero-copy borrow with a release callback (data must outlive it).
         Series b = Series::from_borrowed(
             TypeId::Int64, v.data(), v.size(), /*validity=*/nullptr,
             [](void* ctx) { /* free ctx */ }, /*release_ctx=*/nullptr);

         // Zero-copy borrow that takes ownership of a move-in owner; the owner
         // (here the vector backing the buffer) is destroyed with the column.
         const std::int64_t* data = v.data();
         Series c = Series::from_borrowed(TypeId::Int64, data, v.size(),
                                          std::move(v));

      Borrowing rejects variable-width types (String/Binary), returning an
      invalid ``Series`` (and running the release once). Pass a null ``release``
      to borrow static or otherwise-owned memory.

Names
-----

A ``Series`` can carry a name like a pandas Series, so ``df["dur"].name`` is
``"dur"``.
``from_pandas`` and ``from_polars`` keep string names (dropping non-``str``
pandas names and polars ``""``), and ``to_pandas`` and ``to_polars`` restore
them.

Unary ops such as ``abs``, ``cast``, ``fill_null``, ``cum_sum``, ``rolling``,
string ops, ``sort``, ``filter``, and slices keep the input name.
Binary ops (``+``, ``-``, ``*``, ``/``, comparisons, ``&``, ``|``) keep the name
only when both inputs share it.
Reductions return scalars with no name, and index arrays from ``argsort`` or
``search_sorted`` have none.

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         s = Series([1, 2, 3], name="dur")
         s.name = "latency"          # set
         t = s.rename("lat2")         # a new Series, same values
         s.to_frame().columns         # ["latency"]

   .. tab-item:: C++

      .. code-block:: cpp

         Series named = s.rename("dur");  // shares the buffers, zero-copy
         dstd::StringView n = named.name();  // empty when there is no name

Arithmetic and the numpy-like protocol
----------------------------------------

.. tab-set::

   .. tab-item:: Python

      A ``Series`` behaves like a NumPy array: elementwise ``+ - * /`` against
      another ``Series`` or a scalar, ``s[i]`` / ``s[a:b]`` indexing, and
      ``np.asarray(s)``.

      .. code-block:: python

         total = a + b
         scaled = dur * 2
         first = dur[0]           # a Python scalar
         window = dur[10:20]      # a Series (step-1 slices only)
         arr = np.asarray(dur)    # zero-copy for flat, non-null, fixed-width numeric

      Comparisons return a boolean mask ``Series``: ``a < b``, ``dur > 100``, or
      the named form ``dur.gt(100)`` / ``.ge()`` / ``.lt()`` / ``.le()`` /
      ``.eq()`` / ``.ne()``. ``==``/``!=`` are not overloaded (so a ``Series``
      still hashes and works with ``in``); use ``.eq()`` / ``.ne()``.
      Reflected scalar division (``2 / s``) is not provided; use ``2 /
      s.to_numpy()``.

   .. tab-item:: C++

      .. code-block:: cpp

         Series total = a + b;              // or a.add(b)
         Series scaled = dur * 2;           // operator sugar; mul_scalar is Python-only
         Series mask = dur.gt(100);         // template compare: gt/ge/lt/le/eq/ne
         Series mask2 = dur > 100;          // operator sugar for gt
         Series between = dur.is_between(10, 100);
         Series both = mask & mask2;        // logical_and; also | (or), ~ (not)

      Binary ``Series`` ops need FLAT numeric columns of equal length. Scalar
      arithmetic converts the scalar to the column's element type.

Arithmetic (``+ - * / // % **``) takes numpy's result type.
A Python int or bool keeps an integer or float column's type, so an Int8 column with ``3`` stays Int8.
An int outside a narrow integer column's range raises ``OverflowError``.
Two columns meet at numpy's common type, such as Int16 for Int8 and UInt8 and Float32 for Float32 and Int16.
Float16 computes in Float32 and rounds back to Float16.
An integer to a negative integer power raises ``ValueError``.
An integer ``//`` or ``%`` by zero is null on every route, where pandas gives ``inf`` or ``NaN`` for a NumPy type and 0 for a nullable one.
Call ``.fill_null(0)`` on the result to get 0.

Reducers
---------

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         total = dur.sum()
         avg = dur.mean()
         p99 = dur.quantile(0.99)
         spread = dur.stddev()      # sample by default; stddev(False) for population (positional only)
         var = dur.variance()
         n = dur.count()            # non-null row count
         hi = dur.max()

   .. tab-item:: C++

      .. code-block:: cpp

         // Reducers that can carry any domain return a typed Scalar; read it
         // with .i64() / .f64() / .as<T>() (no raw union access).
         auto total = dur.sum();
         if (total && total->tag() != DFTU_SCALAR_TAG_NULL) {
             std::int64_t ticks = total->i64();
         }
         auto avg = dur.mean();
         double p99 = dur.quantile(0.99);
         double spread = dur.stddev();      // stddev(bool sample = true)
         double var = dur.variance();
         std::int64_t n = dur.count();
         auto hi = dur.max();

Also available on both sides: ``min``, ``product`` / ``prod``, ``median``,
``sem``, ``skewness``, ``kurtosis``, ``mode``, ``all``, ``any``, ``arg_min``,
``arg_max``, and ``nunique`` (``n_unique`` in Python).

An integer sum outside the range of its signed or unsigned 64-bit result gives ``None`` in Python and a null scalar in C and C++.
Only the final total must fit.
For example, ``Series([2**63 - 1, 1, -1]).sum()`` gives ``2**63 - 1``.

Bool and string reductions:

- Bool ``sum()`` counts ``True`` as 1.
- Bool ``mean()`` returns the true fraction.
- String ``min()`` and ``max()`` return the bytewise smallest and largest strings.

Undefined reductions such as ``sum()`` on a string or timestamp, or ``stddev()`` on a string, fail per binding:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Binding
     - Result
   * - Python
     - Raises ``TypeError``.
   * - C++
     - Returns an error ``dstd::Result``; one that returns a ``double`` gives NaN.
   * - C
     - Returns ``DFTU_SCALAR_TAG_ERR``.

On an empty or all-null column:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Binding
     - Result
   * - Python
     - ``min``, ``max``, ``mean``, ``median``, ``quantile``, ``var`` and ``std`` return ``None``.
       ``sum`` returns 0.
   * - C++
     - ``Series::min()`` and ``max()`` return ``DFTU_SCALAR_TAG_NULL``.
       ``mean``, ``median``, ``variance``, ``stddev`` and ``quantile`` return ``NaN``.
   * - C
     - ``dftu_series_reduce`` keeps 0 for empty numeric inputs.
       Unsupported types fail first.

Sample ``variance`` and ``stddev`` also return ``NaN`` for a single value.

Element-wise kernels
----------------------

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         positive = dur.abs()
         bounded = dur.clip(0, 1000)   # single bound via lower= or upper=
         rounded = dur.round()         # also ceil() floor() trunc() sign()
         filled = dur.fill_null(0)     # fillna is the pandas name
         masked = dur.where(dur > 0, None)  # mask() is the inverse; also full_like(v)
         root = dur.sqrt()             # also exp() log()
         as_f64 = dur.cast("float64")  # DType, int code, name, Python or NumPy type
         encoded = names.dictionary_encode()
         interp = dur.interpolate()    # linear fill of interior nulls, edges stay null

   .. tab-item:: C++

      .. code-block:: cpp

         Series positive = dur.abs();
         Series bounded = dur.clip(0, 1000);  // natural values, no dftu_scalar
         Series rounded = dur.round();
         Series filled = dur.fillna(0);       // fillna(1.5) for a float column
         Series root = dur.sqrt();
         Series as_f64 = dur.cast(TypeId::Float64);
         Series encoded = names.dictionary_encode();
         Series interp = dur.interpolate();

``cast`` / ``astype`` converts to another ``TypeId`` (``Bool``, ``Int8`` ..
``Int64``, ``Uint8`` .. ``Uint64``, ``Float32``, ``Float64``, ``String``) and
returns the column unchanged when the target matches.
In Python, ``astype(t)`` takes a ``DType``, int code, dtype name, Python type
(``str``, ``int``, ``float``, ``bool``), or NumPy type.

Cast rules:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - From and to
     - Result
   * - Ints, floats and bools to string
     - Floats use the shortest text with a point or exponent such as ``2.0`` and ``1e+21``.
       Bools cast to ``True`` or ``False`` in Python ``astype``.
       Bools cast to ``true`` or ``false`` in the engine, C++, C and ``col(x).cast("string")``.
   * - Ints and floats to bool
     - Zero is false.
       NaN and null stay null.
   * - Strings to numbers
     - Parse, and unparseable text turns to null.
   * - Unsupported pairs such as string to bool
     - Raise ``TypeError`` naming both types (C ABI returns ``NULL``).
   * - ``col(x).cast(...)``
     - Targets ``int64``, ``uint64``, ``float64``, ``bool`` and ``string``.

Null and fill rules:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Call
     - Rule
   * - ``where(cond, other)``, ``mask(cond, other)``
     - Take a null ``other`` (``None`` or ``pd.NA``) to set selected rows to null while keeping the column type.
       An int ``other`` outside the column's range widens the column as pandas 3 does, such as uint8 with ``-1`` to Int16 and uint64 with ``-1`` to Float64.
       A value past both the Int64 and UInt64 range widens to Float64 and rounds.
       On a numeric column, ``full_like(v)`` widens the same way for an int outside the column's range.
   * - ``clip``
     - Takes one bound (``clip(lower=0)`` or ``clip(upper=b)``).
       Preserves nulls.
       Raises ``TypeError`` with no bound.
   * - ``fillna(v)``
     - Takes a boolean for a bool column and a string for a string column.
   * - ``dictionary_encode``
     - Rewrites a column to dictionary encoding.
       Most other kernels accept it transparently.

Scans and windows
-------------------

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         running = dur.cumsum()      # also cummax() cummin() cum_prod() cum_count()
         delta = dur.diff()
         pct = dur.pct_change()
         lagged = dur.shift(1)       # negative n leads instead
         smoothed = dur.rolling(window=5, op="mean")   # sum|mean|min|max; also expanding()
         med = dur.rolling_median(5)
         ema = dur.ewm(span=5).mean()  # alpha|span|com|halflife; sum|mean|min|max|var|std|median|quantile
         ranked = dur.rank(method="average", descending=False, pct=False)

   .. tab-item:: C++

      .. code-block:: cpp

         Series running = dur.cumsum();
         Series delta = dur.diff();
         Series pct = dur.pct_change();
         Series lagged = dur.shift(1);
         Series smoothed = dur.rolling(RollingOp::Mean, 5);  // Sum/Min/Max too
         Series var = dur.rolling_var(5);           // rolling_std / rolling_median /
                                                     // rolling_quantile(w, q) also exist
         Series ranked = dur.rank(RankMethod::Average);  // descending and pct flags too
         Series ewm = dur.ewm_mean(0.3);            // ewm_std(alpha) too

In Python and C++, ``rolling`` leaves the first ``window - 1`` rows null.
This includes ``rolling_var``, ``rolling_std``, ``rolling_median`` and ``rolling_quantile``.

A moving window gives what the same function gives for its rows alone.

- ``rolling_sum``, ``rolling_min`` and ``rolling_max`` of an integer column are exact integers.
  A sum that leaves the 64-bit type is null.
  Every other column gives Float64.
  The ``rolling(n)`` object, of a column or of a group-by, gives Float64 for integers too, as pandas does.
- ``rolling_min`` and ``rolling_max`` take a number before a ``NaN``, as ``min`` and ``max`` do.
  A window of only ``NaN`` gives ``NaN``.
- A ``NaN`` makes ``rolling_sum`` and ``rolling_mean`` ``NaN`` only while it is in the window.

``cum_sum`` and ``cum_prod`` are ``NaN`` from the first ``NaN`` on, and ``cum_min`` and ``cum_max`` take a number before a ``NaN``.
A ``cum_sum`` of integers that leaves the 64-bit type is null, and a later sum that fits has its value.
pandas and Polars wrap around there.
``forward_fill`` and ``backward_fill`` keep a ``NaN`` as a value, and ``ffill`` and ``bfill`` fill it like a null.
All of these, the ``rolling_*`` functions and ``rank`` give the same answer and type with ``over()``.

``rank`` takes a ``RankMethod`` tie-break in C++ and ``pct=True`` in Python.
``pct=True`` returns a percentile rank in ``(0, 1]``.
It divides by the non-null count (or distinct non-null count for ``method="dense"``).
Null values and float ``NaN`` receive a null rank and are excluded from the count.

In the C ABI, ``dftu_series_rank`` takes ``flags``.
Combine these values:

- ``DFTU_RANK_FLAG_DESCENDING`` = 1
- ``DFTU_RANK_FLAG_PCT`` = 2

Binning and search
--------------------

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         breaks = Series.from_list([10, 100, 1000])
         bins = dur.cut(breaks)        # Int32 bin index (count of breaks <= x)
         # pandas.cut(labels=False): right-closed interior bins numbered from 0
         pbins = dur.cut(breaks, right=True, outer=False)
         quartile = dur.qcut(4)        # Int32 bins 0..3, by this column's quantiles
         idx = dur.search_sorted(Series.from_list([50, 500]))  # Int64 insertion index

   .. tab-item:: C++

      .. code-block:: cpp

         Series bins = dur.cut(breaks);
         // right-closed interior bins numbered from 0
         Series pbins = dur.cut(breaks, DFTU_CUT_RIGHT | DFTU_CUT_INNER);
         Series quartile = dur.qcut(4);
         Series idx = dur.search_sorted(values);

``cut`` and ``search_sorted`` both assume the input is ascending.
The input is ``breaks`` for ``cut`` and ``dur`` itself for ``search_sorted``.
A null row in ``cut`` yields a null bin.
Both compare values exactly: large integers are not rounded to floats, and two timestamp columns of different units compare as times.

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Option
     - Effect
   * - Default
     - The intervals are ``[a, b)``.
       A value below the first break gets bin 0.
   * - ``right=True`` (``DFTU_CUT_RIGHT``)
     - Closes each interval on the right, ``(a, b]``.
   * - ``outer=False`` (``DFTU_CUT_INNER``)
     - Gives a null for a value outside the interior intervals and numbers them from 0.
   * - Both set
     - ``cut`` equals ``pandas.cut(labels=False)``.

Select and test rows
-----------------------

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         asc = dur.sort()
         order = dur.argsort()         # Int64 row order; df.take(order) reorders a frame
         worst = dur.top_k(10)         # also bottom_k(k), reverse()
         first10 = dur.head(10)
         part = dur.slice(20, 5)       # shares the values, also those of a list, map or struct
         mask = dur.is_in(other)       # also isna(), notna(), is_nan(), is_finite(), is_infinite()
         nonnull = dur.drop_nulls()
         sorted_ok = dur.is_sorted()   # also compare(other)
         seen = dur.value_counts()     # a Series of counts labelled by the values
         dup_mask = dur.is_duplicated()  # also is_unique(); per-value, not per-row
                                          # (see DataFrame.is_duplicated for whole-row)

   .. tab-item:: C++

      .. code-block:: cpp

         Series asc = dur.sort();
         Series order = dur.argsort();  // Int64 row order for take()
         Series worst = dur.top_k(10);
         Series first10 = dur.head(10);
         Series part = dur.slice(20, 5);  // shares the values, as in Python
         Series mask = dur.is_in(other);
         Series nonnull = dur.drop_nulls();
         bool sorted_ok = dur.is_sorted();
         Series dup_mask = dur.is_duplicated();  // also is_unique()

Note the Python/C++ asymmetry: the Python ``DataFrame`` op is spelled
``topk``, while ``Series`` uses ``top_k`` in both languages.
Check each surface's method table before relying on the name.

Strings
--------

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         posix = names.str_eq("POSIX")
         has = names.str_contains("read")
         starts = names.str_starts_with("lib")
         glob = names.str_like("lib%.so")
         re = names.str_matches(r"^lib.*\.so$")
         lower = names.to_lowercase()       # also to_uppercase()
         trimmed = names.str_strip()
         short = names.str_slice(0, 8)
         parts = names.str_split(",")       # -> List<String> column

   .. tab-item:: C++

      .. code-block:: cpp

         Series posix = names.str_eq("POSIX");
         Series has = names.str_contains("read");
         Series starts = names.str_starts_with("lib");
         Series glob = names.str_like("lib%.so");
         Series re = names.str_matches(R"(^lib.*\.so$)");
         Series lower = names.to_lowercase();
         Series trimmed = names.str_strip();
         Series short_s = names.str_slice(0, 8);
         Series parts = names.str_split(",");

Also on both sides: ``str_ends_with``, ``str_find``, ``str_rfind``,
``str_len_bytes``, ``str_len_chars``, ``str_replace``, ``str_replace_all``,
``str_regex_replace(pattern, to)``, ``str_lstrip``, ``str_rstrip``,
``str_pad_start``, ``str_pad_end``, ``str_slice_replace``, and ``str_zfill``.
In Python, ``.str``, ``.dt``, and ``.list`` accessors also expose
``tz_localize``, ``tz_convert``, and list ``len``, ``get``, and ``join``.

String match ops:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Call
     - Rule
   * - ``str_like``
     - Follows SQL LIKE rules.
       ``%`` matches any run including newlines.
       ``_`` matches one UTF-8 character.
       ``\`` escapes literals.
   * - ``str_matches``
     - Matches a duql regex against the whole string.
   * - ``str_search``
     - Matches anywhere in the string.
   * - ``str_regex_replace``
     - Replaces every match with ``to``, which supports ``$n``, ``${n}``, ``${name}`` and ``$$``.
       An invalid pattern or replacement raises ``ValueError`` in Python.
       In C it is ``dftu_series_str_regex_replace``, and ``DFTU_STR_FN_REGEX_REPLACE`` for ``dftu_expr_str_fn``.
   * - pandas ``.str.replace``
     - Stays literal.

See :doc:`/reference/duql` for the regex dialect and match limit.

``Expr.starts_with``, ``ends_with``, ``contains``, and ``replace_all`` also
take an ``Expr`` argument such as ``col("fname").starts_with(col("prefix"))``
to compare row by row.
``replace`` and eager ``Series.str`` methods take literal arguments only.
The C++ builders are ``expr_str_pred_col``, ``expr_str_replace_col``,
``expr_str_substr_col``, ``expr_round_col``, ``expr_str_extract_col``, and ``expr_list_contains_col``.
The C ABI provides ``dftu_expr_str_pred_col``, ``dftu_expr_str_replace_col``,
``dftu_expr_str_substr_col``, and ``dftu_expr_round_col``.

String kernels scan the data buffer with Highway SIMD.
Set ``DFTRACER_UTILS_STRING_SCALAR`` to run the byte-at-a-time reference for
tests and benchmarks (``benchmarks/string_methods_bench.py``).
Character-class predicates switch strategy at a mean length of 24 bytes:
longer strings scan vector by vector and stop at the first bad vector, while
shorter strings build a buffer bit mask.
Set ``DFTRACER_UTILS_STRING_PREDICATE`` to ``bits`` or ``rows`` to force one.

``dt_format(fmt, unit)`` formats a time column as text.
It takes ``unit`` as in ``dt_part`` (0 seconds, 1 milliseconds, 2 microseconds, 3 nanoseconds) or uses a timestamp column's own unit.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Case
     - Result
   * - Python
     - ``.dt.strftime(fmt)``.
       Supports directives ``%Y %y %m %d %H %I %M %S %f %j %a %A %b %B %p %F %T %s %z %Z`` and ``%%``.
       ``%f`` has six digits, and names are English.
   * - A timestamp with a zone
     - Prints wall time with the ``%z`` offset and ``%Z`` abbreviation.
   * - All other columns
     - Print UTC (``+0000`` and ``UTC``).
   * - An unknown directive or trailing ``%``
     - Raises ``ValueError``.
   * - An unknown zone
     - Raises ``KeyError``.
   * - duql ``date_part`` and ``format_time``
     - Read integers as UTC and refuse zoned timestamps.
   * - C
     - ``dftu_series_dt_format``.
       ``dftu_expr_date_part`` and ``dftu_expr_format_time`` build the duql expressions.

Derived columns via F expressions
------------------------------------

Build a column expression from ``F.<name>`` or ``col("name")`` and evaluate
it with ``.apply()`` or ``df.apply()`` to get a plain ``Series``:

.. code-block:: python

   from dftracer.utils import F, col, lit, eval_many

   avg = (F.sum_dur / F.count).apply(df)         # Series
   avg = df.apply(F.sum_dur / F.count)           # frame-first spelling, same result
   ms = (F.dur * lit(0.001)).apply(df)           # int * float -> float
   bucket = F.dur.ilog2().apply(df)              # numeric prim (ilog2, bit_width,
                                                 # popcount, clz, ctz, mix64)

Both spellings evaluate the same way.
``df.apply(expr)`` is :meth:`DataFrame.apply <dftracer.utils.DataFrame.apply>`.

Expressions combine with these:

- ``+ - * /``
- comparisons (``> >= < <= == !=``)
- ``& | ~`` to combine predicates

This is the same ``F`` used to build row-filter predicates for ``TraceViewer.filter()`` (see :doc:`../core/duql`).
A numeric comparison evaluates to a mask, while string-match and membership predicates are filter-only.
Evaluate several expressions in one pass with shared sub-expressions computed
once:

.. code-block:: python

   a, b = eval_many([F.sum_dur / F.count, (F.sum_dur / F.count) * lit(2)], df)

``source`` for ``.apply()`` / ``eval_many`` is a ``DataFrame``, a
``{name: Series}`` mapping, or a ``pyarrow.Table`` (imported at the boundary).

The same expression layer is in C++ via ``dftracer::utils::dataframe::field`` (``<dftracer/utils/dataframe/field.h>``).
It also builds ``View::filter`` predicates.

``F("dur")`` is a field leaf.
These build the expression evaluated with ``.apply(df)``:

- ``+ - * /``
- the numeric prims: ``.ilog2()``, ``.bit_width()``, ``.popcount()``, ``.clz()``, ``.ctz()`` and ``.mix64()``
- comparisons

.. code-block:: cpp

   #include <dftracer/utils/dataframe/field.h>
   using namespace dftracer::utils::dataframe::field;

   Series avg = (F("sum_dur") / F("count")).apply(df);
   Series bucket = F("dur").ilog2().apply(df);
   Series mask = (F("dur") > 1000).apply(df);   // a comparison is a mask

For the lower-level index-based API, use ``col(i)`` with ``eval`` /
``eval_many`` in ``<dftracer/utils/dataframe/expr.h>`` to compute shared
subexpressions once, or call ``Series`` arithmetic and ``Series::prim``
directly.

To invoke registered built-in or ``@jit.series`` plugin ops by name, use
``ops.run(name, *columns)`` or ``s.ops.<module>.<name>()``, and inspect
signatures with ``ops.info(name)``.

Convert out (only at the edge)
--------------------------------

.. code-block:: python

   dur.to_arrow()     # pyarrow.Array (zero-copy)
   dur.to_pandas()     # pandas Series (nullable dtype for ints and bools with nulls)
   dur.to_numpy()      # NumPy array (zero-copy for flat, non-null, fixed-width numeric)
   dur.to_polars()     # polars Series

See also
---------

- :doc:`dataframe` for the frame-level how-to: project, select rows, reshape,
  summarize, and join.
- :doc:`../core/duql` for the expression filter language and regex dialect.
- :doc:`../../cpp_api/dataframe` for the generated C++ member reference and the
  C ABI.
- :doc:`../../concepts/columnar-engine` for how the engine is built: encodings, SIMD
  kernels, and the Arrow bridge.
