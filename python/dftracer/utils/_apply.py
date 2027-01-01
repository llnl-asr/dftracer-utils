# SPDX-License-Identifier: MIT
"""``apply`` / ``map`` over a user function, engine-first.

A Python callable is tried in three tiers, fastest first:

1. Trace. The function is called once with a symbolic column (or a symbolic
   row whose fields are columns); if it returns a columnar ``Expr``, the whole
   thing runs fused in the engine with no per-row Python. This is what
   ``@jit.series`` does at decoration time, done at call time instead.
2. Transpile. When tracing cannot see through the function (a Python ``if``
   on a value), its source is lowered to an ``Expr`` by ``_transpile``,
   control flow and calls to other plain functions included. A ``@jit.op``
   value transform lowers to the same engine when its body allows, else runs
   its compiled graph per element.
3. Fall back to plain Python per element (or per row), with a warning naming
   the construct that kept the function out of the engine, so the slow path
   is never silent.

On every tier a null element maps to a null result for ``Series.apply`` /
``map``; a row function sees the engine's rule (a null test takes the else
arm) on the engine tiers and ``None`` values on the Python tier.

A function gives Python's answer, so a call that divides by zero runs on the
Python tier, where Python raises ``ZeroDivisionError``. A row function counts
only ``//`` and ``%`` of whole numbers: pandas hands it NumPy numbers, whose
other divisions give inf or NaN.
"""

from __future__ import annotations

import ast
import copy
from typing import TYPE_CHECKING, Callable, ItemsView, Iterator, Mapping, Sequence, ValuesView, cast

from . import dftracer_utils_ext as _ext
from ._agg import _operands
from ._enums import DType
from ._eval import Columnar
from ._expr import (
    Bin,
    Cmp,
    ColumnOpNode,
    Expr,
    Lit,
    Logical,
    Scalar,
    Select,
    col,
    collect_columns,
    has_column_op,
    record_divisions,
)
from ._series import Series
from ._series_index import column_series as _column
from ._series_index import refuse_repeats

if TYPE_CHECKING:
    from typing_extensions import TypeGuard

    from ._dataframe import DataFrame
    from ._jit_op import Op

_TRACE_INPUT = "__x0__"


def trace_errors() -> tuple[type[Exception], ...]:
    from .jit import JitError

    return (TypeError, AttributeError, ValueError, KeyError, NotImplementedError, JitError)


def _is_jit_series(func: object) -> bool:
    return callable(func) and str(getattr(func, "__qualname__", "")).startswith("ops.")


def _is_jit_op(func: object) -> TypeGuard[Op]:
    from ._jit_op import Op

    return isinstance(func, Op)


def warn_fallback(what: str, func: object, reason: str) -> None:
    import logging

    name = getattr(func, "__name__", repr(func))
    logging.getLogger("dftracer.utils").warning(
        "%s: '%s' could not be traced into the engine (%s); running it in Python "
        "per %s, which is orders of magnitude slower. Write it over column "
        "expressions, or decorate it with @jit.series / @jit.op.",
        what,
        name,
        reason,
        "group" if what.startswith("GroupBy") else "row" if what.endswith("axis=1)") else "element",
    )


def _eval_expr(expr: Expr, source: Mapping[str, Series]) -> Series:
    from ._expr import has_column_op
    from ._expr_ops import eval_with_column_ops

    if has_column_op(expr):
        # A whole-column op, such as the floor of `x // y`, runs before the
        # row expression that reads it.
        return eval_with_column_ops(expr, dict(source))
    return Columnar(expr).apply(dict(source))


def _python_tests(expr: Expr, empty: Mapping[str, Series]) -> Expr:
    """``expr`` with each condition read as Python reads its truth: a number is
    true unless it is 0 (a NaN is true) and text unless it is empty. ``empty``
    is the source with no rows, which gives the type of a condition."""
    if isinstance(expr, ColumnOpNode):
        spec = copy.copy(expr.spec)
        if spec.column2 is not None:
            spec.column2 = _python_tests(spec.column2, empty)
        return ColumnOpNode(_python_tests(expr.arg, empty), spec)
    out = copy.copy(expr)
    for key, value in list(vars(out).items()):
        if isinstance(value, Expr):
            setattr(out, key, _python_tests(value, empty))
    if isinstance(out, Select):
        held = _eval_expr(out.cond, empty).dtype
        if held.is_text:
            out.cond = out.cond.ne("")
        elif held.is_integer or held.is_float:
            out.cond = out.cond.ne(0)
    return out


def _division(expr: Expr) -> tuple[str, Expr | Scalar | None, Expr | Scalar | None] | None:
    """The operator, the dividend and the divisor of a division node, a
    constant one as its number."""

    def number(e: Expr | Scalar | None) -> Expr | Scalar | None:
        return cast("Scalar", e.value) if isinstance(e, Lit) else e

    if isinstance(expr, Bin) and expr.op == "/":
        return "/", number(expr.left), number(expr.right)
    if not isinstance(expr, ColumnOpNode):
        return None
    name = expr.spec.op.removeprefix("dftu.series.")
    if name in ("floordiv", "mod"):
        return name, number(expr.arg), number(expr.spec.column2)
    if name in ("floordiv_scalar", "mod_scalar"):
        first, second = number(expr.arg), expr.spec.a
        return (name, second, first) if expr.spec.b else (name, first, second)
    return None


def _python_truth(expr: Expr) -> Expr:
    """The rows where Python reads the test ``expr`` as true. A null is a None
    there, which is false and equal to a None only."""
    if isinstance(expr, Logical):
        left = _python_truth(expr.left)
        if expr.right is None:
            return ~left
        right = _python_truth(expr.right)
        return left & right if expr.op == "and" else left | right
    if not isinstance(expr, Cmp) or expr.op not in ("eq", "ne"):
        return expr.fill_null(False)
    unequal = expr.op == "ne"
    if not isinstance(expr.rhs, Expr) or isinstance(expr.left, Lit):
        return expr.fill_null(unequal)
    both = expr.left.is_null() & expr.rhs.is_null()
    return expr.fill_null(True) & ~both if unequal else expr.fill_null(False) | both


def _zero_rows(
    expr: Expr, counts: Callable[[Expr], bool], skips: bool, reached: Expr | None = None
) -> Iterator[Expr]:
    """The rows where each division of ``expr`` that ``counts`` divides a present
    value by zero. A branch of a conditional runs only on its own rows, and with
    ``skips`` (``and`` and ``or``, not ``&`` and ``|``) the right side of a
    logical runs only where the left one leaves it open."""

    def also(rows: Expr) -> Expr:
        return rows if reached is None else reached & rows

    if isinstance(expr, Select):
        yield from _zero_rows(expr.cond, counts, skips, reached)
        taken = expr.cond.fill_null(False)
        for arm, rows in ((expr.a, taken), (expr.b, ~taken)):
            yield from _zero_rows(arm, counts, skips, also(rows))
        return
    if skips and isinstance(expr, Logical) and expr.right is not None:
        yield from _zero_rows(expr.left, counts, skips, reached)
        left = _python_truth(expr.left)
        yield from _zero_rows(expr.right, counts, skips, also(left if expr.op == "and" else ~left))
        return
    for operand in _operands(expr):
        yield from _zero_rows(operand, counts, skips, reached)
    parts = _division(expr)
    if parts is None or not counts(expr):
        return
    _, top, bottom = parts
    if not isinstance(bottom, Expr) and bottom != 0:
        return
    tests = [
        reached,
        top.is_not_null() if isinstance(top, Expr) else None,
        bottom.eq(0).fill_null(False) if isinstance(bottom, Expr) else None,
    ]
    held = [t for t in tests if t is not None]
    if held:
        rows = held[0]
        for test in held[1:]:
            rows = rows & test
        yield rows


def _divides_by_zero(
    exprs: Sequence[Expr], source: Mapping[str, Series], skips: bool, whole_only: bool = False
) -> bool:
    """Whether a row of ``source`` divides by zero in one of ``exprs``; with
    ``whole_only`` only a ``//`` or ``%`` of two whole numbers counts. ``skips``
    is as in :func:`_zero_rows`."""

    def whole(e: Expr | Scalar | None) -> bool:
        if not isinstance(e, Expr):
            return isinstance(e, int)
        dtype = _eval_expr(e, _no_rows(source)).dtype
        return dtype.is_integer or dtype == DType.BOOL

    def counts(e: Expr) -> bool:
        op, top, bottom = cast("tuple[str, Expr | Scalar, Expr | Scalar]", _division(e))
        return not whole_only or (op != "/" and whole(top) and whole(bottom))

    return any(
        bool(_eval_expr(rows, source).any())
        for expr in exprs
        for rows in _zero_rows(expr, counts, skips)
    )


def _no_rows(source: Mapping[str, Series]) -> dict[str, Series]:
    return {name: s.head(0) for name, s in source.items()}


_BY_ZERO = "a row divides by zero, which Python refuses"


def _from_python(values: Sequence[object]) -> Series:
    return Series.from_list(list(values))


def apply_series(series: Series, func: Callable[..., object], what: str) -> Series:
    """Elementwise ``func`` over ``series`` (pandas ``Series.apply`` / ``map``)."""

    if _is_jit_series(func):
        out = func(series)
        if not isinstance(out, Series):
            raise TypeError(
                f"{what}: the jit.series op returned {type(out).__name__}, not a Series"
            )
        return out
    if _is_jit_op(func):
        return _apply_jit_op(series, func, what)

    source = {_TRACE_INPUT: series}
    unread: list[Expr] = []
    expr, reason = _trace(func, col(_TRACE_INPUT), source, unread)
    assigned: list[Expr] = []
    lowered = expr is None
    if lowered:
        expr, reason = _transpile(func, None, source, assigned)
    if expr is not None and _divides_by_zero([expr, *unread, *assigned], source, lowered):
        expr, reason = None, _BY_ZERO
    if expr is not None:
        return _null_where_input_is(_eval_expr(expr, source), series)

    warn_fallback(what, func, reason)
    values = [None if v is None else func(v) for v in series.to_list()]
    return _from_python(values)


def _null_where_input_is(out: Series, series: Series) -> Series:
    """A null element maps to a null result on every tier. The engine's own
    rule (a null test takes the else arm) would otherwise let a branch turn a
    missing value into a present one."""
    if series.null_count == 0:
        return out
    return out.where(series.is_not_null())


def _trace(
    func: Callable[..., object], arg: object, source: Mapping[str, Series], unread: list[Expr]
) -> tuple[Expr | None, str]:
    """Tier 1: run ``func`` once on a symbolic argument. The Expr it built, or
    None and the reason. ``unread`` receives the divisions it built that its
    result does not hold: Python computes them all the same."""
    if uses_identity_test(func):
        return None, "`is` cannot be traced; lowered from source instead"
    try:
        with record_divisions() as made:
            traced = func(arg)
    except ZeroDivisionError:
        return None, _BY_ZERO
    except trace_errors() as e:
        return None, f"{type(e).__name__}: {e}"
    if not isinstance(traced, Expr):
        return None, f"returned {type(traced).__name__}, not a column expression"
    try:
        _check_columns(traced, source)
        # The function can also build expressions over another frame.
        divisions = _unread([d for d in made if source.keys() >= {*collect_columns(d)}], traced)
    except trace_errors() as e:
        return None, f"{type(e).__name__}: {e}"
    if has_column_op(traced):
        return None, "a column op is not a row-wise node; lowered from source instead"
    unread += divisions
    return traced, ""


def uses_identity_test(func: Callable[..., object]) -> bool:
    """Whether the function's source holds an ``is`` / ``is not`` test. Python
    resolves ``is`` on the tracer object itself (never a hook), so tracing
    would fold ``x is None`` to False; the source lowering reads it as the
    null mask."""
    from ._transpile import source_node
    from .errors import DFTUtilsTranspileError

    try:
        node = source_node(func)
    except DFTUtilsTranspileError:
        return False
    return any(
        isinstance(op, (ast.Is, ast.IsNot))
        for n in ast.walk(node)
        if isinstance(n, ast.Compare)
        for op in n.ops
    )


def _unread(made: Sequence[Expr], result: Expr) -> list[Expr]:
    """The divisions of ``made``, in the order a trace built them, that
    ``result`` does not hold and no other one of them does."""
    held: set[int] = set()

    def note(expr: Expr) -> None:
        if id(expr) not in held:
            held.add(id(expr))
            for operand in _operands(expr):
                note(operand)

    note(result)
    out = []
    for division in reversed(made):
        if id(division) not in held:
            out.append(division)
            note(division)
    return out


def _transpile(
    func: Callable[..., object],
    columns: Sequence[str] | None,
    source: Mapping[str, Series],
    assigned: list[Expr],
) -> tuple[Expr | None, str]:
    """Tier 2: lower the function's own source, control flow included.
    ``assigned`` receives the values of its assignments and of the arguments
    of the functions it calls."""
    from ._transpile import transpile
    from .errors import DFTUtilsTranspileError

    int_inputs = {name: s.dtype.is_integer for name, s in source.items()}
    try:
        expr = transpile(func, columns, int_inputs, assigned)
        _check_columns(expr, source)
        # A value the engine refuses, such as `x and y` of numbers, is for Python.
        empty = _no_rows(source)
        expr = _python_tests(expr, empty)
        assigned[:] = [_python_tests(e, empty) for e in assigned]
        _eval_expr(expr, empty)
    except DFTUtilsTranspileError as e:
        return None, f"not compilable: {e}"
    except trace_errors() as e:
        return None, f"{type(e).__name__}: {e}"
    return expr, ""


def _check_columns(expr: Expr, source: Mapping[str, Series]) -> None:

    for name in collect_columns(expr):
        if name not in source:
            raise KeyError(f"no column named {name!r}")


def _apply_jit_op(series: Series, op_obj: Op, what: str) -> Series:
    from ._jit_op import lower_to_expr, run_op

    tokens = lower_to_expr(op_obj)
    if tokens is not None:
        return _ext.vec_eval(tokens, [series])
    warn_fallback(what, op_obj, "the @jit.op body has no columnar Expr form")
    values: list[object] = [
        None if v is None else run_op(op_obj, cast(float, v)) for v in series.to_list()
    ]
    return _from_python(values)


class _RowTrace:
    """The symbolic row handed to ``func`` on the trace tier: each field read
    is the column expression for that name."""

    __slots__ = ("_columns",)

    def __init__(self, columns: Sequence[str]) -> None:
        self._columns = list(columns)

    def __getitem__(self, name: str) -> object:

        if name not in self._columns:
            raise KeyError(f"no column named {name!r}")
        return col(name)

    def __getattr__(self, name: str) -> object:
        if name.startswith("_"):
            raise AttributeError(name)
        return self[name]

    def keys(self) -> list[str]:
        return list(self._columns)

    def __contains__(self, name: object) -> bool:
        return name in self._columns


class _Pairs(ItemsView[str, object]):
    """The columns and values of a :class:`Row` whose columns repeat a name."""

    __slots__ = ("_row_pairs",)

    def __init__(self, row: Row, pairs: Sequence[tuple[str, object]]) -> None:
        super().__init__(row)
        self._row_pairs = pairs

    def __iter__(self) -> Iterator[tuple[str, object]]:
        return iter(self._row_pairs)


class Row(Mapping[str, object]):
    """One row on the Python fallback tier: a read-only mapping of column name
    to value, with attribute access (``row.dur``) like a pandas row. A repeated
    name is a ``ValueError``; ``items``, ``values``, ``len`` and iteration give
    every column."""

    # ``_pairs`` is None when no name repeats.
    __slots__ = ("_values", "_pairs")
    _pairs: Sequence[tuple[str, object]] | None

    def __init__(self, values: dict[str, object]) -> None:
        self._values = values
        self._pairs = None

    @classmethod
    def of(cls, names: Sequence[str], cells: Sequence[object]) -> Row:
        """The row of ``cells`` under the column ``names``, which can repeat."""
        row = cls(dict(zip(names, cells)))
        if len(row._values) != len(names):
            row._pairs = list(zip(names, cells))
        return row

    def __getitem__(self, name: str) -> object:
        if self._pairs is not None:
            refuse_repeats("row", (held for held, _ in self._pairs), [name])
        return self._values[name]

    def __getattr__(self, name: str) -> object:
        if name.startswith("_"):
            raise AttributeError(name)
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None

    def __iter__(self) -> Iterator[str]:
        return iter(self._values if self._pairs is None else [name for name, _ in self._pairs])

    def __len__(self) -> int:
        return len(self._values if self._pairs is None else self._pairs)

    def items(self) -> ItemsView[str, object]:
        return self._values.items() if self._pairs is None else _Pairs(self, self._pairs)

    def values(self) -> ValuesView[object]:
        if self._pairs is None:
            return self._values.values()
        return dict(enumerate(value for _, value in self._pairs)).values()

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Row) and (self._pairs or other._pairs):
            return list(self.items()) == list(other.items())
        return super().__eq__(other)

    def __repr__(self) -> str:
        if self._pairs is None:
            return f"Row({self._values!r})"
        return "Row({" + ", ".join(f"{name!r}: {value!r}" for name, value in self._pairs) + "})"


def apply_rows(frame: DataFrame, func: Callable[..., object], what: str) -> Series:
    """``func`` once per row (pandas ``DataFrame.apply(axis=1)``)."""

    columns = frame.columns
    source = {name: _column(frame, name) for name in columns}
    unread: list[Expr] = []
    expr, reason = _trace(func, _RowTrace(columns), source, unread)
    assigned: list[Expr] = []
    lowered = expr is None
    if lowered:
        expr, reason = _transpile(func, columns, source, assigned)
    if expr is not None and _divides_by_zero(
        [expr, *unread, *assigned], source, lowered, whole_only=True
    ):
        expr, reason = None, _BY_ZERO
    if expr is not None:
        return expr.apply(frame)

    warn_fallback(what, func, reason)
    lists = [s.to_list() for _, s in frame.items()]
    values = [func(Row.of(columns, [c[i] for c in lists])) for i in range(frame.height)]
    return _from_python(values)
