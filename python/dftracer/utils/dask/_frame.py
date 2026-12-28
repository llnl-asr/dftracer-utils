# SPDX-License-Identifier: MIT
"""A partitioned DataFrame over Dask futures, or in memory with no client.

``DaskFrame`` holds an ordered list of :class:`~dftracer.utils.DataFrame`
partitions. With a Dask ``client`` each partition is a ``Future`` held on a
worker; with ``client=None`` the partitions are in-memory frames and every
method runs the same functions in a loop, so both modes give equal results.

It covers the patterns a partitioned analysis needs: ``map_partitions`` (with an
optional ``overlap`` of rows from the previous and the next partition), a tree
``reduce``, ``group_by().agg()`` for aggregates that combine (and, with
``exact=True``, for median, quantile, distinct count and set union), ``shuffle``
by key (one or two stages; after it any per-group operation is exact), and
``join`` with a broadcast or a shuffle strategy.
"""

from __future__ import annotations

import inspect
import math
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Iterable,
    List,
    Literal,
    NamedTuple,
    Sequence,
    Tuple,
    TypeVar,
    Union,
    cast,
)

from .. import dftracer_utils_ext as _ext
from .._agg import UdafAgg, free_names
from .._dataframe import DataFrame, JoinHow
from .._enums import DType
from .._expr import Agg, col
from .._lazyframe import concat
from .._series import Series
from ..errors import DFTUtilsValueError
from ._workers import _require_workers

if TYPE_CHECKING:
    from dask.distributed import Client
    from pandas import DataFrame as PandasFrame
    from typing_extensions import ParamSpec

    _P = ParamSpec("_P")

Keys = Union[str, Sequence[str]]
_Interpolation = Literal["linear", "nearest", "lower", "higher", "midpoint"]
# One ``agg`` value: an ``Agg``, a ``(column, op)`` pair or ``(column, "quantile", q)``.
AggSpec = Union[Agg, Tuple[str, str], Tuple[str, str, float]]
# A plain value ``map_partitions`` hands to every call of ``fn`` after the partition.
Extra = Union[str, int, float, bool, None, DataFrame, Sequence[str]]
_R = TypeVar("_R")
_T = TypeVar("_T")

# Aggregates that combine from per-partition partials, and the partial columns
# each needs: n = non-null count, s = sum, ss = sum of squares, f and l = first and
# last value, m = mean and m2 = the sum of squared deviations from the mean (what
# var and std merge from).
_NEEDS: dict[str, tuple[str, ...]] = {
    "count": ("n",),
    "sum": ("s",),
    "min": ("mn",),
    "max": ("mx",),
    "sumsq": ("ss",),
    "first": ("f",),
    "last": ("l",),
    "mean": ("n", "s"),
    "var": ("n", "m", "m2"),
    "std": ("n", "m", "m2"),
}
# The aggregate that fills each partial column in one partition. "var" becomes m2 after it.
_PARTIAL_OP = {
    "n": "count",
    "s": "sum",
    "ss": "sumsq",
    "mn": "min",
    "mx": "max",
    "f": "first",
    "l": "last",
    "m": "mean",
    "m2": "var",
}
# The engine's Agg op name for each aggregate a caller can write as an Agg.
_AGG_OP = {
    "count_valid": "count",
    "sum": "sum",
    "min": "min",
    "max": "max",
    "sumsq": "sumsq",
    "mean": "mean",
    "var": "var",
    "std": "std",
}


# Aggregates that need a whole group in one partition: exact only after a shuffle by the keys.
_HOLISTIC = ("median", "quantile", "nunique", "set_union")


def _direct(name: str) -> Callable[[str], Agg]:
    def build(column: str) -> Agg:
        return cast("Agg", getattr(col(column), name)())

    return build


# The combining aggregates computed straight on a whole group (the exact=True path).
_DIRECT: dict[str, Callable[[str], Agg]] = {name: _direct(name) for name in _NEEDS}
# Shuffle by hash into pieces: above this many splits (inputs * outputs) use two stages.
_TREE_THRESHOLD = 1024
# A sum past its integer type travels as three limbs, (top * _HALF + mid) * _HALF + low.
_HALF = 2**32
_EXACT_FLOAT = 2**53  # every integer up to it is a Float64


def _keys(keys: Keys) -> list[str]:
    return [keys] if isinstance(keys, str) else list(keys)


def _s(frame: DataFrame, name: str) -> Series:
    """One column of ``frame`` as a ``Series``."""
    return frame[name]


def _meet_unsigned(frames: Sequence[DataFrame]) -> list[DataFrame]:
    """The frames with an Int64 column as Uint64 where another frame has Uint64 values and no
    value is negative, as the engine's own aggregates meet. A concat would give Float64."""
    out = list(frames)
    for name in frames[0].columns:
        parts = [_s(f, name) for f in frames if name in f]
        valued = [s for s in parts if s.null_count < len(s)]
        if {s.dtype for s in valued} != {DType.INT64, DType.UINT64}:
            continue
        if any(s.dtype == DType.INT64 and (s < 0).any() for s in valued):
            continue
        out = [
            f.cast({name: DType.UINT64}) if name in f and _s(f, name).dtype == DType.INT64 else f
            for f in out
        ]
    return out


def _concat(frames: Sequence[DataFrame]) -> DataFrame:
    """The frames one after another as chunked columns: each part keeps its buffers.
    Parts whose column types or row labels differ take the eager concat, which
    widens the types and keeps the labels."""

    def eager() -> DataFrame:
        first, *rest = _meet_unsigned(rows)
        try:
            return first.concat(*rest)
        except DFTUtilsValueError as e:
            _refuse_by_name(rows, e)
            raise

    # A plan of empty parts only collects to no columns when a column is nested.
    rows = [f for f in frames if len(f)] or [frames[0]]
    if len(rows) == 1:
        return rows[0]
    labels = _ext.DataFrame.index_names(rows[0])
    if any(_ext.DataFrame.index_names(f) != labels for f in rows[1:]):
        return eager()
    try:
        plan = concat(rows)
    except DFTUtilsValueError:
        return eager()
    return plan.collect()


def _refuse_by_name(rows: Sequence[DataFrame], error: DFTUtilsValueError) -> None:
    """Raise ``error`` of a concat again with the first column that does not concat alone."""
    names = rows[0].column_names
    if any(f.column_names != names for f in rows):
        return
    for c in names:
        first, *rest = (_only(f, [c]) for f in rows)
        try:
            first.concat(*rest)
        except DFTUtilsValueError:
            types = " and ".join(sorted({_s(f, c).dtype.name.lower() for f in rows}))
            raise DFTUtilsValueError(
                f"the partitions hold column {c!r} as {types}, which do not share a type: {error}"
            ) from error


def _only(frame: DataFrame, columns: Sequence[str]) -> DataFrame:
    """``columns`` of the frame with no index. A column of the index is a plain one."""
    return _ext.DataFrame.with_index(_ext.DataFrame.select(frame, *columns), [])


def _family(dtype: DType) -> str | None:
    if dtype.is_float:
        return "float"
    bounds = dtype.int_range
    return None if bounds is None else "signed" if bounds[0] else "unsigned"


class _Types(NamedTuple):
    """The column types of a partition, as the bytes of two frames. A partition with no rows has
    no say in a type, so it gives none."""

    schema: bytes = b""  # no rows
    rows: bytes = b""  # a few rows that stand for the partition in a concat


class _Piece(NamedTuple):
    frame: DataFrame
    types: _Types  # of the whole partition


def _types(frame: DataFrame) -> _Types:
    return _Types(*_ext.DataFrame._type_rows(frame)) if len(frame) else _Types()


def _meet(parts: Sequence[_Types]) -> DataFrame | None:
    """Rows with a value at each level, in the types that a concat of all partitions gives, or
    ``None`` when the partitions have the same types."""
    held = [p for p in parts if p.schema]
    if len({p.schema for p in held}) < 2:
        return None
    met = _concat([_ext._dataframe_from_bytes(p.rows) for p in held])
    return _ext.DataFrame._full_rows(met)


def _concat_as(frames: Sequence[DataFrame], types: DataFrame | None) -> DataFrame:
    """:func:`_concat` in the types that :func:`_meet` gives. Its rows join the concat, so the
    rule for types is that of the concat, and then leave."""
    if types is None:
        return _concat(frames)
    out = _concat([types, *frames])
    return out.slice(len(types), len(out) - len(types))


def _replace(frame: DataFrame, columns: DataFrame) -> DataFrame:
    """``frame`` with each of ``columns`` in place of its own of that name."""
    for c in columns.columns:
        frame = _ext.DataFrame.with_column(frame, c, _s(columns, c))
    return frame


def _cast_as(frame: DataFrame, columns: list[str], parts: Sequence[_Types]) -> DataFrame:
    """``frame`` with ``columns`` in the types that ``parts`` meet in."""
    return _replace(frame, _concat_as([_only(frame, columns)], _meet(parts)))


def _pick(parts: Sequence[_Piece], i: int) -> _Piece:
    return parts[i]


def _split(frame: DataFrame, keys: list[str], n: int, is_joined: bool = False) -> list[_Piece]:
    """``is_joined`` says that :func:`_join_pieces` made the frame, so its types are settled."""
    types = _Types() if is_joined else _types(frame)
    return [_Piece(piece, types) for piece in frame.hash_partition(keys, n)]


def _join_pieces(pieces: Sequence[_Piece]) -> DataFrame:
    """One output of a shuffle. Each output sees the types of every partition, so all of them
    pick the same ones."""
    return _concat_as([p.frame for p in pieces], _meet([p.types for p in pieces]))


def _tail(frame: DataFrame, k: int) -> DataFrame:
    return _ext.DataFrame.tail(frame, k)


def _head(frame: DataFrame, k: int) -> DataFrame:
    return frame.head(k)


def _with_overlap(
    fn: Callable[[DataFrame], DataFrame],
    prev: DataFrame | None,
    frame: DataFrame,
    nxt: DataFrame | None,
) -> DataFrame:
    """``fn`` over ``prev + frame + nxt``, keeping only the rows that belong to ``frame``."""
    before = prev if prev is not None and len(prev) else None
    after = nxt if nxt is not None and len(nxt) else None
    if before is None and after is None:
        return fn(frame)
    lead = 0 if before is None else len(before)
    out = fn(_concat([x for x in (before, frame, after) if x is not None]))
    return out.slice(lead, len(frame))


def _join(left: DataFrame, right: DataFrame, on: Keys, how: str, kw: dict[str, bool]) -> DataFrame:
    return left.join(
        right,
        on=on,
        how=cast("JoinHow", how),
        nulls_equal=kw.get("nulls_equal", False),
    )


def _select_as(frame: DataFrame, names: dict[str, str]) -> DataFrame:
    """The columns that ``names`` lists, under their new names."""
    return frame.select(*names).rename(columns=names)


def _aggregate(frame: DataFrame, keys: list[str], aggs: dict[str, Agg]) -> DataFrame:
    return frame.group_by(keys).agg(**aggs)


# The number families that the parts hold a column in.
_Kinds = dict[str, frozenset[str]]


class _Partials(NamedTuple):
    frame: DataFrame
    kinds: _Kinds


def _kinds(frame: DataFrame, columns: Sequence[str]) -> _Kinds:
    families = {c: _family(_s(frame, c).dtype) for c in columns if len(frame)}
    return {c: frozenset({f}) for c, f in families.items() if f is not None}


def _refs(frame: DataFrame, keys: list[str], columns: list[str]) -> DataFrame:
    """One partition's per-group reference values: the minimum of each column."""
    return _aggregate(frame, keys, {f"__ref_{c}": col(c).min() for c in columns})


def _min_fold(parts: Sequence[DataFrame], keys: list[str]) -> DataFrame:
    merged = _concat(parts)
    return _aggregate(merged, keys, {n: col(n).min() for n in merged.columns if n not in keys})


def _above(src: DataFrame, refs: DataFrame, c: str) -> Series:
    """Column ``c`` less its group's minimum. An Int64 difference past the type wraps, and its
    bits are the right Uint64 value, because no difference is negative."""
    d = _s(src, c) - _s(src, f"__ref_{c}")
    can_wrap = d.dtype == DType.INT64 and (_s(refs, f"__ref_{c}") < 0).any()
    return d.cast(DType.UINT64) if can_wrap else d


def _past_int(partial: DataFrame) -> list[str]:
    """The columns with an integer sum that a group's type cannot hold, which the engine gives
    as null. The sum of no value is 0."""
    sums = [(n[4:], _s(partial, n)) for n in partial.columns if n.startswith("__s_")]
    return [c for c, s in sums if s.null_count and s.dtype.is_integer]


def _refuse_lost_sum(frames: Sequence[DataFrame]) -> None:
    """A Duration sum past its type has no limbs to merge from."""
    for f in frames:
        for n in f.columns:
            if n.startswith("__s_") and _s(f, n).null_count and not _s(f, n).dtype.is_integer:
                dtype = _s(f, n).dtype.name.lower()
                raise DFTUtilsValueError(
                    f"group_by().agg: the {dtype} sum of column {n[4:]!r} passes its type before "
                    "all partitions are merged; use exact=True"
                )


def _halves(c: str, x: Series) -> dict[str, Series]:
    """The high and the low 32 bits of integers, with the sign in the high ones."""
    if x.dtype.is_float:  # a first pass over parts of two types, whose sums are not used
        x = x.is_null().cast(DType.INT64)
    x = x.cast(DType.UINT64 if _family(x.dtype) == "unsigned" else DType.INT64)
    return {
        f"__mid_{c}": (x // _HALF).cast(DType.INT64),
        f"__lo_{c}": (x % _HALF).cast(DType.INT64),
    }


def _carry(partial: DataFrame, columns: Iterable[str]) -> DataFrame:
    """``partial`` with less than ``_HALF`` in the two lower limbs, so that limbs merge without
    a wrap however many rows they stand for."""
    limbs = {}
    for c in columns:
        mid, low = _s(partial, f"__mid_{c}"), _s(partial, f"__lo_{c}")
        if mid.null_count or low.null_count:
            raise DFTUtilsValueError(
                f"group_by().agg: a group has too many rows in one partition for the sum of "
                f"column {c!r}; use more partitions"
            )
        carried = mid % _HALF + low // _HALF
        top = mid // _HALF + carried // _HALF
        limbs[f"__top_{c}"] = top + _s(partial, f"__top_{c}") if f"__top_{c}" in partial else top
        limbs[f"__mid_{c}"] = carried % _HALF
        limbs[f"__lo_{c}"] = low % _HALF
    return partial.with_columns(**limbs)


def _with_limbs(partial: DataFrame, columns: set[str]) -> DataFrame:
    """``partial`` with the limbs of the sum of each of ``columns`` that it still holds whole.
    From then on the sum itself only carries the type, so it has no null: the engine does not
    join columns of two types that hold only nulls."""
    whole = [c for c in sorted(columns) if f"__top_{c}" not in partial]
    halves = {n: s for c in whole for n, s in _halves(c, _s(partial, f"__s_{c}")).items()}
    sums = {f"__s_{c}": _s(partial, f"__s_{c}").fill_null(0) for c in columns}
    return _carry(partial.with_columns(**halves, **sums), whole)


def _double_pair(big: Series, small: Series) -> tuple[Series, Series]:
    """``big + small`` rounded, and what the rounding lost. ``big`` is 0 or not the smaller."""
    total = big + small
    return total, (big - total) + small


def _mean(limbs: Sequence[Series], n: Series) -> Series:
    """The sum in ``limbs`` (two or three, the highest first) over ``n``, rounded once as the
    engine's mean of integers. The rounded quotient is corrected by its exact remainder. The
    products are exact by T. J. Dekker, "A floating-point technique for extending the
    available precision", Numerische Mathematik 18, 1971,
    https://doi.org/10.1007/BF01397083"""

    def split(x: Series) -> tuple[Series, Series]:
        t = x * 134217729.0  # 2**27 + 1
        top = t - (t - x)
        return top, x - top

    # ``total + lost`` is the exact sum.
    *top, mid, low = (x.cast(DType.FLOAT64) for x in limbs)
    total: Series = mid * float(_HALF)
    rest: Series = low
    if top:
        total, over = _double_pair(top[0] * float(_HALF**2), total)
        rest = over + low
    total, lost = _double_pair(total, rest)
    count = n.cast(DType.FLOAT64)
    q = total / count
    p = q * count
    (qh, ql), (nh, nl) = split(q), split(count)
    error = ((qh * nh - p) + qh * nl + ql * nh) + ql * nl
    return q + (((total - p) - error) + lost) / count


def _partial(
    frame: DataFrame,
    keys: list[str],
    plan: dict[str, tuple[str, ...]],
    refs: DataFrame | None = None,
) -> _Partials:
    """One partition's partial aggregates, one row per group.

    ``refs`` holds a reference value per group and column. The mean and the sum of squared
    deviations are taken of ``x - ref``: a variance does not change with a shift, and the
    shifted means are small, so they merge without losing the digits a mean of 1e9 or 1e12
    next to a spread of 1 would."""
    moment_cols = [c for c, needs in plan.items() if "m2" in needs] if refs is not None else []
    src = frame
    if moment_cols:
        least = cast(DataFrame, refs)
        src = frame.select(*dict.fromkeys((*keys, *plan)))
        own, met = _only(src, keys), _only(least, keys)
        if not len(own):
            src = _replace(src, met.head(0))
        elif _types(own.head(1)).schema != _types(met.head(1)).schema:
            src = _replace(src, _concat_as([own], met))
        src = src.join(least, on=keys, how="inner")
        src = src.with_columns(**{f"__d_{c}": _above(src, least, c) for c in moment_cols})
    aggs: dict[str, Agg] = {}
    for c, needs in plan.items():
        for kind in needs:
            x = f"__d_{c}" if c in moment_cols and kind in ("m", "m2") else c
            aggs[f"__{kind}_{c}"] = _DIRECT[_PARTIAL_OP[kind]](x)
    out = _aggregate(src, keys, aggs)
    past = _past_int(out)
    if past:
        halves = {n: s for c in past for n, s in _halves(c, _s(src, c)).items()}
        aggs.update({n: col(n).sum() for n in halves})
        out = _carry(_aggregate(src.with_columns(**halves), keys, aggs), past)
    for c, needs in plan.items():
        if "m2" in needs:
            # M2 = var * (n - 1), 0 for a group of fewer than two values; the mean of
            # an empty group is null, and weighs 0 in the merge.
            n = _s(out, f"__n_{c}")
            out = out.with_columns(
                **{
                    f"__m2_{c}": (_s(out, f"__m2_{c}") * (n - 1)).fill_null(0.0),
                    f"__m_{c}": _s(out, f"__m_{c}").fill_null(0.0),
                }
            )
    return _Partials(out, _kinds(frame, [*keys, *plan]))


def _combine(parts: Sequence[_Partials], keys: list[str]) -> _Partials:
    """Merge partials. A sum that a part or the merge cannot hold is merged from its limbs."""
    frames = [p.frame for p in parts]
    _refuse_lost_sum(frames)
    past = {n[6:] for f in frames for n in f.columns if n.startswith("__top_")}
    out = _merge(frames, keys, past)
    more = set(_past_int(out)) - past
    if more:
        past |= more
        out = _merge(frames, keys, past)
    out = _carry(out, past)
    kinds = {
        c: frozenset().union(*(p.kinds.get(c, ()) for p in parts)) for q in parts for c in q.kinds
    }
    return _Partials(out, kinds)


def _merge(frames: Sequence[DataFrame], keys: list[str], past: set[str]) -> DataFrame:
    """Merge partial frames: counts, sums and sums of squares add; min, max, first and last
    fold; (n, mean, M2) merge as within-partition spread plus the spread of the means."""
    if past:
        frames = [_with_limbs(f, past) for f in frames]
        frames = [f.select(*frames[0].columns) for f in frames]
    merged = _concat(frames)
    names = [n for n in merged.columns if n not in keys]
    moments = [n[4:] for n in names if n.startswith("__m_")]  # the columns with a mean
    aggs: dict[str, Agg] = {}
    for n in names:
        kind = n[2:].split("_", 1)[0]
        if kind == "m":
            continue  # rebuilt below from the deviations of the means
        aggs[n] = _DIRECT[_PARTIAL_OP[kind] if kind in ("mn", "mx", "f", "l") else "sum"](n)
    if not moments:
        return _aggregate(merged, keys, aggs)
    # Take every mean relative to its group's smallest mean, so the weighted mean and the
    # between-partition spread are sums of small numbers however large the means are.
    refs = _aggregate(merged, keys, {f"__ref_{c}": col(f"__m_{c}").min() for c in moments})
    merged = merged.join(refs, on=keys, how="inner")
    dev = {}
    for c in moments:
        d = _s(merged, f"__m_{c}") - _s(merged, f"__ref_{c}")
        dev[f"__d_{c}"] = d
        dev[f"__nd_{c}"] = _s(merged, f"__n_{c}") * d
    merged = merged.with_columns(**dev)
    step1 = dict(aggs)
    for c in moments:
        step1[f"__nd_{c}"] = col(f"__nd_{c}").sum()
        step1[f"__ref_{c}"] = col(f"__ref_{c}").min()
    first = _aggregate(merged, keys, step1)
    mean_d = {}
    for c in moments:
        n_total = _s(first, f"__n_{c}")
        mean_d[f"__md_{c}"] = (_s(first, f"__nd_{c}") / n_total).where(n_total > 0, 0.0)
    first = first.with_columns(**mean_d)
    merged = merged.join(first.select(*keys, *mean_d), on=keys, how="inner")
    between = {}
    for c in moments:
        e = _s(merged, f"__d_{c}") - _s(merged, f"__md_{c}")
        between[f"__b_{c}"] = _s(merged, f"__n_{c}") * e * e
    merged = merged.with_columns(**between)
    second = _aggregate(merged, keys, {f"__b_{c}": col(f"__b_{c}").sum() for c in moments})
    out = first.join(second, on=keys, how="inner")
    fin = {}
    for c in moments:
        fin[f"__m_{c}"] = _s(out, f"__ref_{c}") + _s(out, f"__md_{c}")
        fin[f"__m2_{c}"] = _s(out, f"__m2_{c}") + _s(out, f"__b_{c}")
    out = out.with_columns(**fin)
    drop = {f"__nd_{c}" for c in moments} | {f"__ref_{c}" for c in moments}
    drop |= {f"__md_{c}" for c in moments} | {f"__b_{c}" for c in moments}
    return out.select(*[n for n in out.columns if n not in drop])


def _sum_and_mean(partial: DataFrame, c: str, n: Series | None) -> tuple[Series, Series | None]:
    """The sum of column ``c``, null when it is past its type, and its mean over ``n`` values."""
    s = _s(partial, f"__s_{c}")
    is_past = f"__top_{c}" in partial
    if not is_past and n is None:
        return s, None
    is_exact = s.dtype.is_integer and (
        is_past or (s > _EXACT_FLOAT).any() or (s < -_EXACT_FLOAT).any()
    )
    if not is_exact:
        return s, None if n is None else (s / n).where(n > 0, None)
    if is_past:
        limbs = [_s(partial, f"__{limb}_{c}") for limb in ("top", "mid", "lo")]
        top, mid, low = limbs
        lowest, highest = cast("tuple[int, int]", s.dtype.int_range)
        high = top * _HALF + mid
        fits = (top >= lowest // _HALF**2) & (top <= highest // _HALF**2)
        fits = fits & (high >= lowest // _HALF) & (high <= highest // _HALF)
        s = (high * _HALF + low).cast(s.dtype).where(fits, None)
    else:
        limbs = list(_halves(c, s).values())
    return s, None if n is None else _mean(limbs, n).where(n > 0, None)


def _finish(partial: DataFrame, keys: list[str], specs: list[tuple[str, str, str]]) -> DataFrame:
    """Turn the merged partials into the requested aggregates."""
    out: dict[str, Series] = {}
    for name, c, op in specs:
        if op == "sum":
            out[name] = _sum_and_mean(partial, c, None)[0]
        elif len(_NEEDS[op]) == 1:
            out[name] = _s(partial, f"__{_NEEDS[op][0]}_{c}")
        elif op == "mean":
            out[name] = cast(Series, _sum_and_mean(partial, c, _s(partial, f"__n_{c}"))[1])
        else:
            # var and std come from the merged (n, mean, M2): M2 / (n - 1), null below two values.
            nn, m2 = _s(partial, f"__n_{c}"), _s(partial, f"__m2_{c}")
            var = (m2 / (nn - 1)).where(nn >= 2, None)
            out[name] = var if op == "var" else var.sqrt()
    return partial.with_columns(**out).select(*keys, *[name for name, _, _ in specs])


def _parse(name: str, spec: AggSpec) -> tuple[str, str, float | None, _Interpolation]:
    """One ``agg`` value as ``(column, op, param, interpolation)``: an ``Agg`` over one plain
    column, or a ``(column, op)`` pair, or ``(column, "quantile", q)`` (linear). A
    ``col(c).quantile(q)`` Agg is a quantile with its own interpolation, ``median`` is the 0.5
    quantile."""
    interpolation: _Interpolation = "linear"
    if isinstance(spec, Agg):
        if isinstance(spec, UdafAgg):
            raise TypeError(f"agg {name!r}: the udaf {spec.name!r} does not combine from partials")
        column = getattr(spec.value, "name", None)
        op, param = _AGG_OP.get(spec.op, spec.op), None
        interpolation = cast(_Interpolation, getattr(spec, "interpolation", None) or "linear")
        if op == "pct":
            op, param = "quantile", spec.param
        elif op == "quantile":
            param = spec.param
    else:
        column, op, *rest = spec
        param = rest[0] if rest else None
    if column is None:
        raise ValueError(
            f"agg {name!r}: only an aggregate over one plain column combines from partials"
        )
    if op == "quantile" and param is None:
        raise ValueError(f"agg {name!r}: a quantile needs its level, as (column, 'quantile', q)")
    return column, op, param, interpolation


def _exact_part(
    frame: DataFrame,
    keys: list[str],
    specs: list[tuple[str, str, str, float | None, _Interpolation]],
) -> DataFrame:
    """Every requested aggregate per group over one whole-group partition."""
    outs: list[DataFrame] = []
    direct = {n: _DIRECT[op](c) for n, c, op, _, _ in specs if op in _DIRECT}
    if direct:
        outs.append(_aggregate(frame, keys, direct))
    for name, c, op, param, interpolation in specs:
        if op in ("median", "quantile"):
            g = (
                frame.select(*keys, c)
                .group_by(keys)
                .quantile(
                    0.5 if op == "median" else cast(float, param),
                    "linear" if op == "median" else interpolation,
                )
            )
            outs.append(g.with_columns(**{name: _s(g, c)}).select(*keys, name))
        elif op == "nunique":
            outs.append(
                _aggregate(frame.select(*keys, c).drop_duplicates(), keys, {name: col(c).count()})
            )
        elif op == "set_union":
            outs.append(_aggregate(frame, keys, {name: col(c).set_union()}))
    out = outs[0]
    for o in outs[1:]:
        out = out.join(o, on=keys, how="inner")
    return out.select(*keys, *[n for n, _, _, _, _ in specs])


class _GroupBy:
    def __init__(self, frame: DaskFrame, keys: list[str]) -> None:
        self._frame = frame
        self._keys = keys

    def agg(self, *, exact: bool = False, **named: AggSpec) -> DaskFrame:
        """Aggregate per group. Each value is a ``col(c).sum()``-style ``Agg`` or a
        ``(column, name)`` pair with ``name`` one of ``count``, ``sum``, ``min``, ``max``,
        ``sumsq``, ``mean``, ``var``, ``std``, ``first``, ``last`` (``var`` and ``std`` are the
        sample form); the result is one partition, computed from per-partition partials.
        However the rows are split, the types and the integer values are those of one process,
        so an integer sum past its type is null.

        An aggregate that does not combine (``median``, ``quantile``, ``nunique``,
        ``set_union``) is refused unless ``exact=True``: then the group keys and the
        named columns are shuffled by the keys once and every aggregate is computed per group,
        exactly: ``(column, "median")``, ``(column, "quantile", q)`` (or ``col(c).quantile(q)``, which means the
        exact value here), ``(column, "nunique")`` (distinct non-null values) and
        ``(column, "set_union")``. The result then stays hash-partitioned by the keys."""
        self._frame._need_parts("group_by().agg")
        specs: list[tuple[str, str, str]] = []
        full: list[tuple[str, str, str, float | None, _Interpolation]] = []
        plan: dict[str, tuple[str, ...]] = {}
        for name, spec in named.items():
            column, op, param, interpolation = _parse(name, spec)
            if op not in _NEEDS and op not in _HOLISTIC:
                raise ValueError(
                    f"agg {name!r}: {op} does not combine from partials; shuffle by the group key first"
                )
            if op in _HOLISTIC and not exact:
                raise ValueError(
                    f"agg {name!r}: {op} does not combine from partials; shuffle by the group "
                    "key first (or pass exact=True)"
                )
            full.append((name, column, op, param, interpolation))
            if op in _NEEDS:
                specs.append((name, column, op))
                plan[column] = tuple(dict.fromkeys(plan.get(column, ()) + _NEEDS[op]))
        f = self._frame
        keys = self._keys
        if exact:
            used = list(dict.fromkeys((*keys, *(c for _, c, _, _, _ in full))))
            held = f._like([f._submit(_only, p, used) for p in f._parts])
            shuffled = held.shuffle(keys)
            return shuffled._like(
                [shuffled._submit(_exact_part, p, keys, full) for p in shuffled._parts]
            )
        # The partial columns are named "__...", so the columns they come from must not be.
        own = [c for c in dict.fromkeys((*keys, *plan)) if c.startswith("__")]
        if own:
            free = free_names((c.strip("_") or "c" for c in own), {*keys, *plan, *named})
            to = {**{c: c for c in (*keys, *plan)}, **dict(zip(own, free))}
            f = f._like([f._submit(_select_as, p, to) for p in f._parts])
            renamed: dict[str, AggSpec] = {name: (to[c], op) for name, c, op in specs}
            done = f.group_by([to[k] for k in keys]).agg(exact=False, **renamed)
            back = {**{to[k]: k for k in keys}, **{name: name for name in named}}
            return done._like([done._submit(_select_as, p, back) for p in done._parts])
        moment_cols = [c for c, needs in plan.items() if "m2" in needs]

        def merged(f: DaskFrame) -> _Partials:
            refs = (
                f.reduce(lambda p: _refs(p, keys, moment_cols), lambda ps: _min_fold(ps, keys))
                if moment_cols
                else None
            )
            return f.reduce(lambda p: _partial(p, keys, plan, refs), lambda ps: _combine(ps, keys))

        out = merged(f)
        same = f._same_types(out.kinds)
        if same is not f:
            out = merged(same)
        return DaskFrame.from_frames([_finish(out.frame, keys, specs)], f._client)


class DaskFrame:
    """An ordered list of ``DataFrame`` partitions, on Dask workers or in memory.

    Build one with :meth:`from_frames` or :meth:`from_function`. With
    ``client=None`` everything runs in this process. The frame owns its
    futures: :meth:`close` (or dropping it) releases them.
    """

    # A partition is a ``DataFrame`` in memory or a ``Future`` of one on a worker. Both are typed
    # as the frame they stand for, because Dask resolves a future before it calls a function.
    def __init__(self, parts: list[DataFrame], client: Client | None = None) -> None:
        self._parts = parts
        self._client = client

    @classmethod
    def from_frames(cls, frames: Sequence[DataFrame], client: Client | None = None) -> DaskFrame:
        frames = list(frames)
        if client is None:
            return cls(frames, client)
        _require_workers(client)
        return cls(cast(List[DataFrame], client.scatter(frames, hash=False, direct=True)), client)

    @classmethod
    def from_function(
        cls, fn: Callable[[_T], DataFrame], args: Sequence[_T], client: Client | None = None
    ) -> DaskFrame:
        """One partition per element of ``args``: ``fn(arg)`` runs on a worker (or here)."""
        f = cls([], client)
        if client is not None:
            _require_workers(client)
        f._parts = [f._submit(fn, a) for a in args]
        return f

    @property
    def npartitions(self) -> int:
        return len(self._parts)

    def _submit(self, fn: Callable[_P, _R], *args: _P.args, **kwargs: _P.kwargs) -> _R:
        if self._client is None:
            return fn(*args, **kwargs)
        return cast(_R, self._client.submit(fn, *args, pure=False, **kwargs))

    def _gather(self, items: list[_R]) -> list[_R]:
        if self._client is None:
            return list(items)
        _require_workers(self._client)
        return cast(List[_R], self._client.gather(items))

    def _like(self, parts: list[DataFrame]) -> DaskFrame:
        return DaskFrame(parts, self._client)

    def _same_types(self, kinds: _Kinds) -> DaskFrame:
        """The frame with each column that the parts hold in several number families in the one
        type that :meth:`to_frame` gives it."""
        mixed = [c for c, families in kinds.items() if len(families) > 1]
        if not mixed:
            return self
        held = [self._submit(_only, p, mixed) for p in self._parts]
        types = self._gather([self._submit(_types, p) for p in held])
        return self._like([self._submit(_cast_as, p, mixed, types) for p in self._parts])

    def close(self) -> None:
        """Release the partitions' futures."""
        if self._client is not None:
            for p in self._parts:
                cast(Any, p).release()
        self._parts = []

    def _need_parts(self, what: str) -> None:
        if not self._parts:
            raise ValueError(f"DaskFrame.{what}: the frame has no partitions")

    def to_frame(self) -> DataFrame:
        """One frame: the partitions concatenated in order."""
        if not self._parts:
            raise ValueError("DaskFrame has no partitions")
        return _concat(self._gather(self._parts))

    def to_pandas(
        self,
        *,
        arrow: bool = False,
        nullable: bool = False,
        index: str | Sequence[str] | None = None,
    ) -> PandasFrame:
        """:meth:`DataFrame.to_pandas` of the concatenated partitions."""
        return self.to_frame().to_pandas(arrow=arrow, nullable=nullable, index=index)

    def map_partitions(
        self,
        fn: Callable[..., DataFrame],
        *args: Extra,
        overlap: int = 0,
        overlap_next: int = 0,
    ) -> DaskFrame:
        """``fn(partition, *args)`` on every partition, results in the same order.

        With ``overlap=k``, ``fn`` also sees the last ``k`` rows of the previous
        partition in front of the partition, and with ``overlap_next=m`` the first ``m``
        rows of the next partition after it; the extra output rows are dropped, so
        ``rolling``, ``diff`` and ``shift`` over a window reaching at most ``k`` rows back
        and ``m`` rows ahead equal the single-frame result (a ``lead`` or a centered
        window needs ``overlap_next``). ``fn`` must keep one output row per input row, in
        order.
        """
        self._need_parts("map_partitions")
        if overlap < 0 or overlap_next < 0:
            raise ValueError("overlap and overlap_next must be 0 or more")
        if overlap == 0 and overlap_next == 0:
            return self._like([self._submit(fn, p, *args) for p in self._parts])
        # The overlap comes from the neighbouring partition only, so a window that
        # reaches past a neighbour shorter than the overlap is wrong.
        n = len(self._parts)
        prevs: list[DataFrame | None] = [None] * n
        nexts: list[DataFrame | None] = [None] * n
        if overlap:
            prevs[1:] = [self._submit(_tail, p, overlap) for p in self._parts[:-1]]
        if overlap_next:
            nexts[:-1] = [self._submit(_head, p, overlap_next) for p in self._parts[1:]]

        def bound(frame: DataFrame) -> DataFrame:
            return fn(frame, *args)

        return self._like(
            [
                self._submit(_with_overlap, bound, pv, p, nx)
                for pv, p, nx in zip(prevs, self._parts, nexts)
            ]
        )

    def reduce(
        self,
        partial: Callable[[DataFrame], _R],
        combine: Callable[[list[_R]], _R],
        split_every: int = 8,
    ) -> _R:
        """``partial`` on every partition, then ``combine`` on groups of up to
        ``split_every`` results as a tree. ``combine`` takes a list and must give
        a value it can take again. One partition gives its ``partial`` unchanged."""
        self._need_parts("reduce")
        if split_every < 2:
            raise ValueError("split_every must be at least 2")
        items = [self._submit(partial, p) for p in self._parts]
        while len(items) > 1:
            items = [
                self._submit(combine, items[i : i + split_every])
                for i in range(0, len(items), split_every)
            ]
        return self._gather(items)[0]

    def group_by(self, keys: Keys) -> _GroupBy:
        return _GroupBy(self, _keys(keys))

    def shuffle(self, keys: Keys, n: int | None = None, stages: int | None = None) -> DaskFrame:
        """Hash-partition by ``keys`` into ``n`` partitions (default: as many as now), so all
        rows of a key are in one partition. A key goes to the same partition in every process,
        and in both forms below.

        One stage runs ``M`` splits and ``M * N`` small fetch tasks. Two stages group the rows
        into about ``sqrt(N)`` coarse partitions first and split those, which is about
        ``M * sqrt(N) + N * sqrt(N)`` tasks and moves the data twice. ``stages=None`` picks two
        when ``M * N`` is above 1024 and ``N`` is at least 4, else one; ``stages=1`` or ``2``
        forces it (two needs ``N >= 4``). The rows inside a partition may be in another order.
        """
        self._need_parts("shuffle")
        k = _keys(keys)
        n = n or self.npartitions
        if stages not in (None, 1, 2):
            raise ValueError("stages must be 1 or 2")
        if stages is None:
            stages = 2 if self.npartitions * n > _TREE_THRESHOLD and n >= 4 else 1
        elif stages == 2 and n < 4:
            raise ValueError("a two-stage shuffle needs at least 4 output partitions")
        if stages == 1:
            splits = [self._submit(_split, p, k, n) for p in self._parts]
            pieces = [[self._submit(_pick, sp, j) for sp in splits] for j in range(n)]
            return self._like([self._submit(_join_pieces, pc) for pc in pieces])
        # Stage 1 only groups rows into a coarse partitions; stage 2 recomputes the final
        # assignment with the one-stage hash, so output j holds exactly the rows the one-stage
        # form puts there, whatever a is.
        a = max(2, math.isqrt(n))
        first = [self._submit(_split, p, k, a) for p in self._parts]
        coarse = [
            self._submit(_join_pieces, [self._submit(_pick, sp, i) for sp in first])
            for i in range(a)
        ]
        second = [self._submit(_split, c, k, n, True) for c in coarse]
        return self._like(
            [
                self._submit(_join_pieces, [self._submit(_pick, sp, j) for sp in second])
                for j in range(n)
            ]
        )

    def join(
        self,
        other: DaskFrame | DataFrame,
        on: Keys,
        how: str = "inner",
        strategy: str = "auto",
        nulls_equal: bool | None = None,
    ) -> DaskFrame:
        """Join with ``other`` on ``on``. ``strategy="broadcast"`` copies ``other`` to every
        partition (``how`` inner or left only: an unmatched row of the broadcast side would
        repeat on every partition); ``"shuffle"`` hashes both sides by ``on`` and joins matching
        partitions, for any ``how`` including ``right`` and ``outer``; ``"auto"`` broadcasts when
        ``other`` is a frame or one partition and ``how`` is inner or left, else shuffles.

        Null keys match as the engine's ``join`` says. ``nulls_equal=True`` or ``False`` is
        passed to it, and raises ``NotImplementedError`` if this build's ``join`` has no such
        option."""
        self._need_parts("join")
        if isinstance(other, DaskFrame):
            other._need_parts("join (the other frame)")
        if strategy not in ("auto", "broadcast", "shuffle"):
            raise ValueError(f"unknown join strategy {strategy!r}")
        kw: dict[str, bool] = {}
        if nulls_equal is not None:
            if "nulls_equal" not in inspect.signature(DataFrame.join).parameters:
                raise NotImplementedError(
                    "DataFrame.join has no nulls_equal option in this build (change join-null-keys)"
                )
            kw["nulls_equal"] = nulls_equal
        if strategy == "auto":
            small = isinstance(other, DataFrame) or other.npartitions == 1
            strategy = "broadcast" if small and how in ("inner", "left") else "shuffle"
        if strategy == "broadcast":
            if how not in ("inner", "left"):
                raise ValueError(
                    f"a broadcast join cannot do how={how!r}: an unmatched row of the broadcast "
                    "side would repeat on every partition; use strategy='shuffle'"
                )
            right = other if isinstance(other, DataFrame) else other.to_frame()
            if self._client is not None:
                _require_workers(self._client)
                ref = self._client.scatter(right, broadcast=True, direct=True)
            else:
                ref = right
            return self._like([self._submit(_join, p, ref, on, how, kw) for p in self._parts])
        right_frame = (
            other if isinstance(other, DaskFrame) else DaskFrame.from_frames([other], self._client)
        )
        n = max(self.npartitions, right_frame.npartitions)
        left, right_s = self.shuffle(on, n), right_frame.shuffle(on, n)
        return self._like(
            [self._submit(_join, a, b, on, how, kw) for a, b in zip(left._parts, right_s._parts)]
        )
