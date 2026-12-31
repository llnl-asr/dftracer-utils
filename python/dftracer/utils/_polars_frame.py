# SPDX-License-Identifier: MIT
"""The polars frame spellings that the pandas surface does not already
cover, each a thin name over an engine op or an Arrow export: the
horizontal reductions, the stacks, `partition_by`, `gather_every`,
`join_asof`, the row iterators and the writers."""

from __future__ import annotations

import importlib
import types
from typing import TYPE_CHECKING, Iterator, Literal, Sequence

from . import dftracer_utils_ext as _ext
from ._convert import _require_pyarrow
from ._pandas_frame import is_numeric_series
from ._series import Series
from ._series_index import column_series, public_name

if TYPE_CHECKING:
    from ._dataframe import DataFrame
    from ._enums import DType
    from ._expr import Expr
    from ._groupby import GroupKey


def _require_polars() -> types.ModuleType:
    try:
        return importlib.import_module("polars")
    except ImportError:
        raise ImportError(
            "polars is required for to_polars(). Install with: pip install polars"
        ) from None


class FramePolarsMixin:
    """Mixed into :class:`DataFrame`; every method reads the frame through
    the wrapper's own API."""

    __slots__ = ()

    def _frame(self) -> DataFrame:
        from ._dataframe import DataFrame

        assert isinstance(self, DataFrame)
        return self

    def _numeric_columns(self, method: str) -> list[Series]:
        found = [s for _, s in self._frame().items() if is_numeric_series(s)]
        if not found:
            raise ValueError(f"{method}: no numeric column")
        return found

    def _polars_columns(self) -> list[tuple[str, Series]]:
        """The name and the values of each column that the Polars names list, in
        order."""
        f = self._frame()
        index, levels, data, places = f._apart()
        cells = [*zip(index, levels), *data.items()]
        placed = sorted(range(len(cells)), key=places.__getitem__)
        return [cells[i] for i in placed if public_name(cells[i][0]) is not None]

    # -- horizontal reductions --------------------------------------------------
    def sum_horizontal(self) -> Series:
        """The row-wise sum of the numeric columns (a null counts as 0 when
        another value is present; polars ``sum_horizontal``)."""
        cols = self._numeric_columns("sum_horizontal")
        out = cols[0].astype("float64").fill_null(0.0)
        present = cols[0].is_not_null()
        for s in cols[1:]:
            out = out + s.astype("float64").fill_null(0.0)
            present = present.logical(1, s.is_not_null())
        return out.where(present, out.shift(len(out)))

    def mean_horizontal(self) -> Series:
        cols = self._numeric_columns("mean_horizontal")
        count = cols[0].is_not_null().astype("int64")
        for s in cols[1:]:
            count = count + s.is_not_null().astype("int64")
        total = self.sum_horizontal()
        return total / count.where(count.ge(1), count.shift(len(count)))

    def min_horizontal(self) -> Series:
        return self._extreme_horizontal(min=True)

    def max_horizontal(self) -> Series:
        return self._extreme_horizontal(min=False)

    def _extreme_horizontal(self, min: bool) -> Series:
        cols = self._numeric_columns("min_horizontal" if min else "max_horizontal")
        out = cols[0].astype("float64")
        for s in cols[1:]:
            other = s.astype("float64")
            # Fill each side from the other so a lone value wins, then pick.
            other = other.where(other.is_not_null(), out)
            out = out.where(out.is_not_null(), other)
            diff = other - out
            pick_other = diff.lt(0) if min else diff.gt(0)
            out = other.where(pick_other, out)
        return out

    # -- stacks and picks -------------------------------------------------------
    def hstack(self, columns: DataFrame | Sequence[Series] | dict[str, Series]) -> DataFrame:
        """This frame with ``columns`` (a frame, a ``{name: Series}`` or
        Series with names) appended on the right (polars ``hstack``)."""
        from ._dataframe import DataFrame

        out = self._frame()
        if isinstance(columns, DataFrame):
            columns._refuse_repeats("hstack", held=columns._names())
            items: list[tuple[str, Series]] = [
                (c, column_series(columns, c)) for c in columns._names()
            ]
        elif isinstance(columns, dict):
            items = list(columns.items())
        else:
            items = [(f"column_{i}", s) for i, s in enumerate(columns)]
        for name, s in items:
            out = out.with_column(name, s)
        return out

    def vstack(self, other: DataFrame) -> DataFrame:
        """``other``'s rows below this frame's (polars ``vstack``)."""
        return self._frame().concat(other)

    def is_sorted(
        self,
        by: str | Sequence[str],
        *more_by: str,
        descending: bool = False,
        nulls_last: bool = False,
    ) -> bool:
        """Whether the rows already are in the order ``sort(by, ...)`` gives
        (polars ``is_sorted``)."""
        f = self._frame()
        keys = [by] if isinstance(by, str) else list(by)
        keys += more_by
        ordered = f.select(*keys)
        return ordered.equals(ordered.sort(keys, descending=descending, nulls_last=nulls_last))

    def iter_slices(self, n_rows: int = 10_000) -> Iterator[DataFrame]:
        """The frame in consecutive slices of ``n_rows`` rows, the last one
        shorter (polars ``iter_slices``)."""
        if n_rows < 1:
            raise ValueError("iter_slices: n_rows must be at least 1")
        f = self._frame()
        for offset in range(0, len(f), n_rows):
            yield f.slice(offset, n_rows)

    def remove(self, predicate: Series | Expr) -> DataFrame:
        """The rows where ``predicate`` is not true: false and null rows stay
        (polars ``remove``), where :meth:`filter` of the negation drops the
        null ones."""
        f = self._frame()
        mask = predicate if isinstance(predicate, Series) else predicate.apply(f)
        return f.filter(~mask.fill_null(False))

    def gather_every(self, n: int, offset: int = 0) -> DataFrame:
        """Every ``n``-th row from ``offset`` (polars ``gather_every``)."""
        if n < 1:
            raise ValueError("gather_every: n must be at least 1")
        f = self._frame()
        return f.gather(list(range(offset, len(f), n)))

    def partition_by(
        self, by: str | Sequence[str], *, as_dict: bool = False
    ) -> list[DataFrame] | dict[GroupKey, DataFrame]:
        """One frame per distinct key (polars ``partition_by``), in first-seen
        key order; ``as_dict`` keys them by the key value (a tuple for several
        columns)."""
        from ._groupby import GroupBy

        f = self._frame()
        keys = [by] if isinstance(by, str) else list(by)
        held = f
        if _ext.DataFrame._names_repeat(f):
            f._refuse_repeats("partition_by", keys)
            held = f._keyed(keys)
        groups = GroupBy(held, keys).groups
        parts = {label: f.gather(rows) for label, rows in groups.items()}
        return parts if as_dict else list(parts.values())

    def join_asof(
        self,
        other: DataFrame,
        on: str,
        by: str | Sequence[str] | None = None,
        strategy: Literal["backward", "forward", "nearest"] = "backward",
        tolerance: float | None = None,
    ) -> DataFrame:
        """The polars spelling of :meth:`asof`."""
        return self._frame().asof(other, on, by, strategy, tolerance)

    # -- rows and cells ---------------------------------------------------------
    def iter_rows(self, *, named: bool = False) -> Iterator[tuple[object, ...] | dict[str, object]]:
        """The rows as tuples, or dicts with ``named`` (polars ``iter_rows``; a Python object
        per cell, so not a fast path)."""
        frame = self._frame()
        cells = self._polars_columns()
        names = [name for name, _ in cells]
        if named:
            frame._refuse_repeats("iter_rows")
        columns = [s.to_list() for _, s in cells]
        for i in range(len(frame)):
            row = tuple(col[i] for col in columns)
            yield dict(zip(names, row)) if named else row

    def rows(self, *, named: bool = False) -> list[tuple[object, ...] | dict[str, object]]:
        return list(self.iter_rows(named=named))

    def to_dicts(self) -> list[dict[str, object]]:
        return [r for r in self.iter_rows(named=True) if isinstance(r, dict)]

    def row(self, index: int, *, named: bool = False) -> tuple[object, ...] | dict[str, object]:
        f = self._frame()
        if index < 0:
            index += len(f)
        if not 0 <= index < len(f):
            raise IndexError(f"row: {index} out of range")
        cells = self._polars_columns()
        names = [name for name, _ in cells]
        if named:
            f._refuse_repeats("row")
        values = tuple(s.iloc[index] for _, s in cells)
        return dict(zip(names, values)) if named else values

    def item(self, row: int | None = None, column: int | str | None = None) -> object:
        """The one cell of a 1x1 frame, or the cell at ``row`` / ``column``."""
        f = self._frame()
        if row is None and column is None:
            if f.shape != (1, 1):
                raise ValueError(f"item: the frame is {f.shape}, not 1x1; pass row and column")
            row, column = 0, 0
        if row is None or column is None:
            raise ValueError("item: pass both row and column")
        s = self.to_series(column) if isinstance(column, int) else column_series(f, column)
        return s.iloc[row]

    def get_column(self, name: str) -> Series:
        return column_series(self._frame(), name)

    def get_columns(self) -> list[Series]:
        return [s for _, s in self._polars_columns()]

    def get_column_index(self, name: str) -> int:
        return self._frame().column_index(name)

    def to_series(self, index: int = 0) -> Series:
        return self._polars_columns()[index][1]

    def is_empty(self) -> bool:
        return len(self._frame()) == 0

    def collect_schema(self) -> dict[str, DType]:
        """:attr:`schema` (polars ``collect_schema``)."""
        return self._frame().schema

    def n_unique(self, subset: str | Sequence[str] | None = None) -> int:
        """The number of distinct rows (or distinct ``subset`` rows)."""
        f = self._frame()
        return len(f.unique(subset))

    def drop_nans(self, subset: str | Sequence[str] | None = None) -> DataFrame:
        """The rows with no NaN in the float columns (or in ``subset``); a null
        is not a NaN, so a null row stays."""
        from ._dataframe import _bound, _carry_marks

        f = self._frame()
        if subset is None:
            return _carry_marks(f, _bound(_ext.DataFrame.drop_nans(f)))
        names = [subset] if isinstance(subset, str) else list(subset)
        keep: Series | None = None
        for s in [s for name in names for s in f._columns_named(name)]:
            if not s.dtype.is_float:
                continue
            ok = s.is_nan().fill_null(False).logical_not()
            keep = ok if keep is None else keep.logical(0, ok)
        if keep is None or bool(keep.all()):
            return f.share()
        return _bound(f.filter(keep))

    # -- writers, through pyarrow -------------------------------------------------
    def write_parquet(self, path: str, **kwargs: object) -> None:
        pa = _require_pyarrow()
        import pyarrow.parquet as pq

        pq.write_table(self._frame()._arrow_for_parquet(), path, **kwargs)
        del pa

    def write_csv(self, path: str, **kwargs: object) -> None:
        _require_pyarrow()
        import pyarrow.csv as pcsv

        pcsv.write_csv(self._frame().to_arrow(), path, **kwargs)

    def write_ipc(self, path: str) -> None:
        with open(path, "wb") as f:
            f.write(self._frame().to_ipc())
