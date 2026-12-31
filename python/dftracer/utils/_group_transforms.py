# SPDX-License-Identifier: MIT
"""The per-group row transforms that GroupBy and LazyGroupBy share."""

from __future__ import annotations

from typing import Generic, Mapping, Sequence, TypeVar

from ._enums import DIFF_TAKES, DURATION_ONLY, DType, refuse_scan

R = TypeVar("R")

#: The kinds that read the keys alone; the rows they pick keep every column.
READS_KEYS = frozenset(("cumcount", "ngroup", "head", "tail", "nth"))


class GroupTransforms(Generic[R]):
    """Each method is one ``_transform`` kind; ``R`` is the result type
    (``DataFrame`` for :class:`GroupBy`, ``LazyFrame`` for ``LazyGroupBy``)."""

    def _transform(
        self, kind: str, n: int = 0, method: str = "average", ascending: bool = True
    ) -> R:
        raise NotImplementedError

    def _pandas_face(self) -> bool:
        """Whether this is the pandas ``groupby`` (a negative ``head`` or
        ``tail`` ``n`` is allowed) and not the Polars ``group_by``."""
        return False

    def _check_pick(self, n: int) -> None:
        if n < 0 and not self._pandas_face():
            raise ValueError(f"a negative n ({n}) is not taken by the Polars group_by head or tail")

    def take(self, indices: Sequence[int]) -> R:
        raise NotImplementedError

    def _take_rows(self, indices: Sequence[int]) -> R:
        """The rows at ``indices`` of each group, in input order."""
        raise NotImplementedError

    def reduce(self, agg: str) -> R:
        raise NotImplementedError

    def _value_dtypes(self) -> Mapping[str, DType]:
        """The type of each non-key column (UNKNOWN where a plan has none)."""
        raise NotImplementedError

    def _refuse_temporal(self, op: str, takes: frozenset[DType] = frozenset()) -> None:
        for dtype in self._value_dtypes().values():
            refuse_scan(dtype, op, takes)

    def _refuse_bool(self, op: str) -> None:
        """Raise ``TypeError`` for a Bool column, as pandas raises for a
        nullable boolean one."""
        if DType.BOOL in self._value_dtypes().values():
            raise TypeError(f"{op} takes no bool column")

    def cumsum(self) -> R:
        """Each numeric, Bool or Duration column's running sum within its group;
        a Bool column counts its trues as Int64. A date, time or timestamp
        column raises ``TypeError``, as pandas raises."""
        self._refuse_temporal("cumsum", DURATION_ONLY)
        return self._transform("cumsum")

    def cummax(self) -> R:
        return self._transform("cummax")

    def cummin(self) -> R:
        return self._transform("cummin")

    def cumprod(self) -> R:
        """Each numeric or Bool column's running product within its group; an
        integer column keeps its type (Int64 or UInt64), a Bool column gives
        Int64 and the product wraps on overflow. A temporal column raises
        ``TypeError``, as pandas raises."""
        self._refuse_temporal("cumprod")
        return self._transform("cumprod")

    def cumcount(self) -> R:
        """The 0-based position of each row within its group, as ``cumcount``."""
        return self._transform("cumcount")

    def shift(self, periods: int = 1) -> R:
        """Each column shifted by ``periods`` rows within its group (a negative
        ``periods`` looks ahead); the vacated rows are null."""
        return self._transform("shift", periods)

    def diff(self) -> R:
        """Each value minus the one before it within its group; every temporal
        column gives a Duration (its own unit, seconds for a Date32 and
        milliseconds for a Date64). A Bool column raises ``TypeError``."""
        self._refuse_temporal("diff", DIFF_TAKES)
        self._refuse_bool("diff")
        return self._transform("diff")

    def pct_change(self) -> R:
        """``c / o - 1`` within each group. A date, time, timestamp or Bool
        column raises ``TypeError``, as pandas raises."""
        self._refuse_temporal("pct_change", DURATION_ONLY)
        self._refuse_bool("pct_change")
        return self._transform("pct_change")

    def rank(self, method: str = "average", ascending: bool = True) -> R:
        """Each numeric, Bool or temporal column's rank within its group by value: ``method`` is
        ``average`` (the pandas default), ``min``, ``max``, ``dense`` or ``first``; a
        null value has a null rank."""
        return self._transform("rank", 0, method, ascending)

    def ngroup(self) -> R:
        """The 0-based number of each row's group, groups numbered in sorted
        key order (pandas ``ngroup``)."""
        return self._transform("ngroup")

    def head(self, n: int = 5) -> R:
        """The first ``n`` rows of each group, in input order (pandas
        ``head``). A negative ``n`` (pandas ``groupby`` only) keeps all but the
        last ``-n`` rows of each group."""
        self._check_pick(n)
        return self._transform("head", n)

    def tail(self, n: int = 5) -> R:
        """The last ``n`` rows of each group, in input order. A negative ``n``
        (pandas ``groupby`` only) keeps all but the first ``-n`` rows."""
        self._check_pick(n)
        return self._transform("tail", n)

    def nth(self, n: int | Sequence[int]) -> R:
        """The ``n``-th row of each group (0-based; negative counts from the
        end), or of each position in a list, in input order."""
        if isinstance(n, int):
            return self._transform("nth", n)
        return self._take_rows(n)

    def prod(self) -> R:
        return self.reduce("prod")
