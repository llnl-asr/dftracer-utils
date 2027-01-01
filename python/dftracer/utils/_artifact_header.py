# SPDX-License-Identifier: MIT
"""What a table of an artifact file keeps of its pandas frame. The file has the
column types and the index itself, so only the fields of a ``dftu.table`` header
that those do not tell are stored, as one JSON text in the meta of the item."""

from __future__ import annotations

import json
import math
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Sequence, Union, cast

from ._convert import index_columns
from ._dataframe import DataFrame, _category_marks
from ._enums import DType
from ._sink import _carried_fits
from ._table import (
    _FLOAT_TEXT,
    _column,
    _fits,
    _float_text,
    _holds_labels,
    _level_name,
    _pandas_field,
    _result_header,
    _table_args,
    _with_header,
)

if TYPE_CHECKING:
    import pandas as pd

    from ._lazyframe import LazyFrame
    from ._series import Series

    Field = Dict[str, Any]
    IndexName = Union[None, str, int]

# The key of the item's meta that holds the text.
META_KEY = "pandas"
# Each open of the file reads the text of every table.
MAX_BYTES = 64 * 1024


def _is_told(field: Field, dtype: DType) -> bool:
    """Whether a column of type ``dtype`` gives the dtype of ``field`` alone."""
    text = field["dtype"]
    return (text == "str" and dtype.is_text) or (
        text == dtype.name.lower() and "arrow_type" not in field
    )


def _text(fields: Sequence[Field], index_names: Sequence[IndexName] | None) -> str:
    """The text to store, at most ``MAX_BYTES`` long, or ``""`` when there is
    nothing to say. Above the limit an unordered category loses its labels, which
    its rows then give, and after that a dtype the column type stands in for. A
    column of lists or other objects keeps its field, because its cells would come back
    as text."""

    def packed(kept: Sequence[Field]) -> str:
        stored: dict[str, object] = {"fields": kept} if kept else {}
        if index_names is not None:
            stored["index_names"] = index_names
        return json.dumps(stored, ensure_ascii=False, allow_nan=False, separators=(",", ":"))

    def is_short(text: str) -> bool:
        return len(text.encode()) <= MAX_BYTES

    if not fields and index_names is None:
        return ""
    if is_short(text := packed(fields)):
        return text
    bare = [
        f if f.get("ordered") else {k: v for k, v in f.items() if k != "categories"} for f in fields
    ]
    if is_short(text := packed(bare)):
        return text
    ordered = [f for f in fields if f.get("ordered")]
    needed = [f for f in fields if f.get("ordered") or "elem" in f]
    if not needed:
        return ""
    if is_short(text := packed(needed)):
        return text
    objects = [f for f in fields if "elem" in f]
    if not ordered or not is_short(packed(objects)):
        raise ValueError(
            f"the names and types of the {len(objects)} columns with lists, sets or other objects "
            f"take more than {MAX_BYTES // 1024} KiB as text: save the columns as several tables"
        )
    largest = max(ordered, key=lambda f: len(f["categories"]))
    raise ValueError(
        f"the ordered categories take more than {MAX_BYTES // 1024} KiB as text, the most in "
        f"column {largest['name']!r} with {len(largest['categories'])} labels: remove the labels "
        "that no row has, or make the category unordered (cat.as_unordered())"
    )


def frame_text(frame: DataFrame) -> str:
    """The text to store for ``frame``."""
    carried = getattr(frame, "_table_header", None)
    own = _result_header(frame, carried) if carried is not None else None
    if own is not None:
        fields = [f for f in own["fields"] if "dtype" in f]
        fields = [f for f in fields if _fits(f["name"], _column(frame, f["name"]), f)]
        return _stored(frame, fields, own.get("index_names"))
    fields = [
        {"name": name, **mark[0]}
        for name, mark in _category_marks(frame).items()
        if _holds_labels(name, _column(frame, name), mark)
    ]
    return _stored(frame, fields, None)


def pandas_text(df: pd.DataFrame, frame: DataFrame) -> str:
    """The text to store for ``frame``, which ``DataFrame.from_pandas(df)`` gave."""
    # The fields of a header find their columns by name.
    if hasattr(frame, "_table_header") or frame._names_repeat():
        return frame_text(frame)
    # One column has a dtype that no header describes. The others still have theirs.
    levels = index_columns(df)
    columns = [(str(name), df[name]) for name in df.columns]
    described = [_pandas_field(name, series) for name, series in columns + levels]
    return _stored(
        frame, [d[0] for d in described if d is not None], list(df.index.names) if levels else None
    )


def _stored(
    frame: DataFrame, fields: Sequence[Field], index_names: Sequence[IndexName] | None
) -> str:
    dtypes = {str(f["name"]): _column(frame, str(f["name"])).dtype for f in fields}
    return _text(
        [f for f in fields if not _is_told(f, dtypes[str(f["name"])])],
        _own_names(frame.index_names(), index_names),
    )


def _own_names(
    index: Sequence[str], names: Sequence[IndexName] | None
) -> Sequence[IndexName] | None:
    """``names`` when the columns ``index`` do not tell them."""
    return names if index and names and list(names) != [_level_name(n) for n in index] else None


def plan_text(plan: LazyFrame) -> str:
    """The text to store for the rows of ``plan``: that of the table it scans, or
    the ordered categories it holds."""
    schema = plan.schema
    stored = getattr(plan, "_stored", None)
    if stored is not None:
        fields = [
            f for n, f in stored.fields.items() if n in schema and _carried_fits(f, schema[n])
        ]
        return _text(fields, stored.index_names)
    marks = getattr(plan, "_marks", None) or {}
    return _text(
        [
            {"name": n, **kind}
            for n, (kind, dtype) in marks.items()
            if isinstance(kind, dict) and schema.get(n) == dtype
        ],
        None,
    )


class StoredHeader:
    """The stored text of one table, read. A file can come from anywhere, and the
    partitions of a table from many writers, so nothing in it is believed before
    it fits the rows."""

    __slots__ = ("fields", "index_names")

    def __init__(self, text: object) -> None:
        self.fields: dict[str, Field] = {}
        self.index_names: List[IndexName] | None = None
        try:
            stored = json.loads(text) if isinstance(text, str) else None
        except (RecursionError, ValueError):
            return
        if not isinstance(stored, dict):
            return
        fields = stored.get("fields")
        for field in fields if isinstance(fields, list) else ():
            if isinstance(field, dict) and all(
                isinstance(field.get(k), str) for k in ("name", "dtype")
            ):
                self.fields[field["name"]] = field
        names = stored.get("index_names")
        if isinstance(names, list) and all(n is None or isinstance(n, (str, int)) for n in names):
            self.index_names = names

    def __bool__(self) -> bool:
        return bool(self.fields) or self.index_names is not None

    def marks(self, schema: Mapping[str, DType]) -> dict[str, tuple[Field, DType]]:
        """The ordered categories as the marks of a plan with ``schema``."""
        return {
            name: ({k: v for k, v in field.items() if k != "name"}, schema[name])
            for name, field in self.fields.items()
            if field.get("ordered") is True
            and isinstance(field.get("categories"), list)
            and name in schema
        }

    def attach(self, frame: DataFrame) -> DataFrame:
        """``frame``, all rows of the table, with the header that the text and its
        columns make. A field that does not fit its column is left out, and the
        type of the column then decides, as for all columns when two have one name."""
        if frame._names_repeat():
            return frame
        names = frame._names()
        index = frame.index_names()
        shown = self.index_names
        if shown is None or len(shown) != len(index):
            shown = [_level_name(n) for n in index]
        fields: list[Field] = []
        for name in names:
            field = self.fields.get(name)
            fitted = None if field is None else _fitted(name, _column(frame, name), field)
            fields.append(fitted or {"name": name})
        return _with_header(
            frame,
            {
                **_table_args(""),
                "nrows": frame.num_rows,
                "index": index,
                "index_names": shown,
                "fields": fields,
            },
        )


def _fitted(name: str, native: Series, field: Field) -> Field | None:
    """``field`` when every value of ``native`` fits it, with the labels of an
    unordered category that only the rows have, or None."""
    try:
        if not _fits(name, native, field):
            return None
        if field["dtype"] == "category":
            return _with_labels(native, field)
        if field.get("elem") and not field.get("elem_dtype"):
            cells = cast("List[str]", native.drop_nulls().unique().to_list())
            return field if all(_is_flat_list(json.loads(c)) for c in cells) else None
        return field
    # A dtype, or a package, that this process does not have, or no field at all.
    except (
        AttributeError,
        ImportError,
        KeyError,
        OverflowError,
        RecursionError,
        TypeError,
        ValueError,
    ):
        return None


def _is_flat_list(cell: object) -> bool:
    return isinstance(cell, list) and not any(isinstance(v, (dict, list)) for v in cell)


def _with_labels(native: Series, field: Field) -> Field | None:
    given = list(field.get("categories") or [])
    is_float = str(field.get("categories_dtype", "")).lower().startswith("float")
    labels = [_FLOAT_TEXT.get(c, c) if is_float and isinstance(c, str) else c for c in given]
    is_text = native.dtype.is_text
    kinds = (str,) if is_text else (int, float) if native.dtype.is_float else (int,)
    if len(set(labels)) != len(labels) or any(type(c) not in kinds for c in labels):
        return None
    known = set(labels)
    values = cast("List[Any]", native.drop_nulls().unique().to_list())
    more = [v for v in values if v not in known]
    if not more:
        return field if "categories" in field else {**field, "categories": given}
    # An order says nothing about a label that it does not have, and pandas has
    # no NaN label.
    if field.get("ordered") or any(isinstance(v, float) and math.isnan(v) for v in more):
        return None
    out = {**field, "categories": given + [_label(v) for v in sorted(more)]}
    if not is_text:
        # The labels of another writer can need more bits.
        out["categories_dtype"] = "float64" if native.dtype.is_float else "int64"
    return out


def _label(value: object) -> object:
    return _float_text(value) if isinstance(value, float) and math.isinf(value) else value
