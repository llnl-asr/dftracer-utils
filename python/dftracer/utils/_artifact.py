# SPDX-License-Identifier: MIT
"""The ``.dfa`` artifact file: named tables, notes and blobs in one file."""

from __future__ import annotations

import json
import operator
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import (
    TYPE_CHECKING,
    Callable,
    Dict,
    List,
    Mapping,
    Protocol,
    Tuple,
    Union,
    cast,
    overload,
)

from . import dftracer_utils_ext as _ext
from ._artifact_header import META_KEY, StoredHeader, frame_text, pandas_text, plan_text
from ._dataframe import DataFrame
from ._lazyframe import LazyFrame
from ._sink import _meta_text
from .errors import DFTUtilsError, DFTUtilsNotFoundError

if TYPE_CHECKING:
    from types import TracebackType

    import pandas as pd
    import polars as pl

    from .schemas import JsonValue

    class OtherFrame(Protocol):
        """A pandas or a polars DataFrame. A type checker that does not see those
        packages reads their names as Any, which would take a str as a table."""

        @property
        def columns(self) -> object: ...
        @property
        def dtypes(self) -> object: ...
        @property
        def shape(self) -> tuple[int, int]: ...

    PathLike = Union[str, "os.PathLike[str]"]
    Table = Union[DataFrame, LazyFrame, OtherFrame]
    BytesLike = Union[bytes, bytearray, memoryview]
    # name, kind, rows, columns, size, created_us, partition_count,
    # num_partitions, engine, meta
    Row = Tuple[str, str, int, int, int, int, int, Union[int, None], str, str]

_DEFAULT_MEDIA_TYPE = "application/octet-stream"
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_READERS = {"table": "read_table", "note": "read_text"}


@dataclass(frozen=True)
class ArtifactItem:
    """One item of an artifact file, as :meth:`Artifact.list` gives it.

    ``kind`` is ``"table"``, ``"note"``, ``"blob"`` or the name of a kind that a
    later version added. ``rows`` and ``columns`` are 0 for an item that is no
    table. ``size`` is its bytes in the file and in the part files of its
    partitions, ``created`` the UTC time of the last save and ``engine`` the
    version of dftracer-utils that wrote it. ``partitions`` is how many
    partitions are there, None for an item without any, and ``num_partitions``
    how many make the whole table, when a save said it. ``media_type`` is None
    for an item that is no blob. ``meta`` is the ``meta`` that the save got."""

    name: str
    kind: str
    rows: int
    columns: int
    size: int
    created: datetime
    partitions: int | None
    num_partitions: int | None
    engine: str
    media_type: str | None
    meta: dict[str, JsonValue]


def _item(row: Row) -> ArtifactItem:
    name, kind, rows, columns, size, created_us, there, whole, engine, text = row
    meta = cast("Dict[str, JsonValue]", json.loads(text))
    media_type = meta.pop("media_type", None) if kind == "blob" else None
    if kind == "table":
        meta.pop(META_KEY, None)
    try:
        created = _EPOCH + timedelta(microseconds=created_us)
    except OverflowError:  # a time that no writer of ours has
        created = _EPOCH
    return ArtifactItem(
        name=name,
        kind=kind,
        rows=rows,
        columns=columns,
        size=size,
        created=created,
        partitions=there or None,
        num_partitions=whole,
        engine=engine,
        media_type=media_type if isinstance(media_type, str) else None,
        meta=meta,
    )


class _Items(List[ArtifactItem]):
    """The items, shown as a table."""

    __slots__ = ()

    def _frame(self) -> DataFrame:
        def count(item: ArtifactItem, value: int) -> str:
            return str(value) if item.kind == "table" else ""

        def parts(item: ArtifactItem) -> str:
            if item.partitions is None:
                return ""
            whole = item.num_partitions
            return str(item.partitions) if whole is None else f"{item.partitions}/{whole}"

        return DataFrame.from_dict(
            {
                "name": [i.name for i in self],
                "kind": [i.kind for i in self],
                "rows": [count(i, i.rows) for i in self],
                "columns": [count(i, i.columns) for i in self],
                "partitions": [parts(i) for i in self],
                "bytes": [i.size for i in self],
                "created": [i.created.strftime("%Y-%m-%d %H:%M:%S") for i in self],
            }
        )

    def __repr__(self) -> str:
        return repr(self._frame()) if self else "no items"

    def _repr_html_(self) -> str:
        return self._frame()._repr_html_() if self else "<p>no items</p>"


@dataclass(frozen=True)
class ArtifactReport:
    """What :meth:`Artifact.verify` found. It is true when all is well, and prints
    as one line per item.

    ``items`` are the names of the items that were checked. ``problems`` has a
    text per problem: the name of the item, a colon and what is wrong, or only
    what is wrong when it is of the file. At most 20 of one item are there, and
    then one text says how many more it has."""

    path: str
    items: list[str]
    problems: list[str]
    _found: list[tuple[str, str]] = field(repr=False)

    @property
    def ok(self) -> bool:
        """Whether there is no problem."""
        return not self.problems

    def __bool__(self) -> bool:
        return self.ok

    def __repr__(self) -> str:
        def counted(count: int, what: str) -> str:
            return f"{count} {what}{'' if count == 1 else 's'}"

        state = counted(len(self._found), "problem") if self._found else "ok"
        lines = [f"{self.path}: {state}, {counted(len(self.items), 'item')} checked"]
        lines += [f"  {text}" for item, text in self._found if not item]
        width = max((len(name) for name in self.items), default=0)
        for name in self.items:
            texts = [text for item, text in self._found if item == name] or ["ok"]
            lines += [
                f"  {name if n == 0 else '':<{width}}  {text}" for n, text in enumerate(texts)
            ]
        return "\n".join(lines)


def _name(name: str) -> str:
    if not isinstance(name, str):
        raise TypeError(f"the name of an item must be a str, not {type(name).__name__}")
    return name


def _count(value: int | None, what: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise TypeError(f"{what} must be an int, not bool")
    try:
        number = operator.index(value)
    except TypeError:
        raise TypeError(f"{what} must be an int, not {type(value).__name__}") from None
    if not 0 <= number < 2**63:
        raise ValueError(f"{what} is {number}: it must be 0 or more and fit in 64 bits")
    return number


def _is_a(data: object, package: str) -> bool:
    """Whether ``data`` is a DataFrame of ``package``, which is imported when it is."""
    module = sys.modules.get(package)
    return module is not None and isinstance(data, module.DataFrame)


def _table(data: object) -> tuple[DataFrame | LazyFrame, str] | None:
    """``data`` as a frame or a plan, and the text that the file keeps to give a
    pandas frame back, or None when it is no table."""
    if isinstance(data, DataFrame):
        return data, frame_text(data)
    if isinstance(data, LazyFrame):
        return data, plan_text(data)
    if _is_a(data, "pandas"):
        df = cast("pd.DataFrame", data)
        frame = DataFrame.from_pandas(df)
        if frame.num_rows != len(df):
            raise ValueError(
                f"the frame has {len(df)} rows and no column, and a table keeps none of them: "
                "reset_index() makes a column of the index"
            )
        return frame, pandas_text(df, frame)
    if _is_a(data, "polars"):
        return DataFrame.from_polars(cast("pl.DataFrame", data)), ""
    return None


class _Changes:
    """``save`` and ``remove``, written once for the artifact and its batch."""

    __slots__ = ()

    if TYPE_CHECKING:

        def _change(self, run: Callable[[_ext.ArtifactWriter], None]) -> None: ...

    @overload
    def save(
        self, name: str, data: Table, *, meta: Mapping[str, JsonValue] | None = ...
    ) -> None: ...
    @overload
    def save(
        self,
        name: str,
        data: Table,
        *,
        meta: Mapping[str, JsonValue] | None = ...,
        partition: int,
        num_partitions: int | None = ...,
    ) -> None: ...
    @overload
    def save(self, name: str, data: str) -> None: ...
    @overload
    def save(self, name: str, data: BytesLike, *, media_type: str = ...) -> None: ...

    def save(
        self,
        name: str,
        data: Table | str | BytesLike,
        *,
        meta: Mapping[str, JsonValue] | None = None,
        partition: int | None = None,
        num_partitions: int | None = None,
        media_type: str | None = None,
    ) -> None:
        """Save ``data`` as the item ``name``, in place of an item of that name.

        A :class:`DataFrame`, a :class:`LazyFrame`, a pandas or a polars
        DataFrame is a table, a ``str`` a note and ``bytes``, ``bytearray`` or
        ``memoryview`` a blob of the type ``media_type``. The rows of a
        LazyFrame go to the file as they come, so they need not fit in memory.
        A table from pandas gives the same pandas frame back: the dtypes, the
        categories and the index.

        ``meta`` is a mapping of JSON values that :meth:`Artifact.list` shows.
        The key ``"pandas"`` is taken.

        ``partition`` saves the rows as that partition of the table, from 0 on,
        in place of the one with that number. Many processes can save partitions
        of one table at the same time, in any order. ``num_partitions`` is how
        many make the whole table, which cannot be read before all are there.
        The ``meta`` of a partition replaces the keys it has in the meta of the
        table and keeps the others. All partitions need the same columns and
        column types, and a pandas dtype is that of the last save. When the
        writers have different categories, the category has the labels of the last
        save and those that the rows have; an ordered one is then plain values.

        The labels of the categories of one table take up to 64 KiB. Above it an
        unordered category comes back with the labels that its rows have, and an
        ordered one is a ``ValueError``."""
        _name(name)
        table = _table(data)
        if table is not None:
            if media_type is not None:
                raise TypeError("media_type is for bytes, and a table has none")
            self._save_table(name, table, meta, partition, num_partitions)
            return
        if isinstance(data, _ext.TraceViewer):
            raise TypeError("save() takes no TraceViewer: pass its lazy() or its collect()")
        if not isinstance(data, (str, bytes, bytearray, memoryview)):
            raise TypeError(
                "save() takes a DataFrame, a LazyFrame, a pandas or polars DataFrame, a str or "
                f"bytes, not {type(data).__name__}"
            )
        kind = "a note" if isinstance(data, str) else "a blob"
        for what, value in (
            ("meta", meta),
            ("partition", partition),
            ("num_partitions", num_partitions),
        ):
            if value is not None:
                raise TypeError(f"{what} is for tables, and a {type(data).__name__} is {kind}")
        if isinstance(data, str):
            if media_type is not None:
                raise TypeError(
                    "media_type is for bytes, and a str is a note: encode() it to save a blob"
                )
            text = data
            self._change(lambda writer: writer.add_note(name, text))
            return
        if media_type is None:
            media_type = _DEFAULT_MEDIA_TYPE
        elif not isinstance(media_type, str):
            raise TypeError(f"media_type must be a str, not {type(media_type).__name__}")
        elif not media_type:
            raise ValueError("media_type is empty: give a type such as 'image/png'")
        # Another thread can change any other buffer during the save.
        blob, of_type = data if type(data) is bytes else bytes(data), media_type
        self._change(lambda writer: writer.add_blob(name, blob, of_type))

    def _save_table(
        self,
        name: str,
        table: tuple[DataFrame | LazyFrame, str],
        meta: Mapping[str, JsonValue] | None,
        partition: int | None,
        num_partitions: int | None,
    ) -> None:
        number = _count(partition, "partition")
        whole = _count(num_partitions, "num_partitions")
        if whole is not None and number is None:
            raise ValueError("num_partitions needs partition, the number of the one to save")
        text = _meta_text({} if meta is None else meta)
        if meta is not None and META_KEY in meta:
            raise ValueError(
                f"the meta key {META_KEY!r} is taken, for what gives a pandas frame back: use "
                "another key"
            )
        rows, header = table
        # A piece without rows says less than the header that another writer gave.
        is_empty_piece = number is not None and isinstance(rows, DataFrame) and not rows.num_rows
        if header and not is_empty_piece:
            text = _meta_text({**(meta or {}), META_KEY: header})
        self._change(lambda writer: writer.add_table(name, rows, text, number, whole))

    def remove(self, name: str) -> None:
        """Take the item ``name`` out of the file. Its bytes stay until
        :meth:`Artifact.compact`. No such item is a ``DFTUtilsNotFoundError``,
        in a batch at its end."""
        _name(name)
        self._change(lambda writer: writer.remove(name))


class ArtifactBatch(_Changes):
    """Changes of an artifact file that become visible together, from
    :meth:`Artifact.batch`. It works once, inside its ``with``, and one thread at
    a time may use it."""

    __slots__ = ("_path", "_native", "_is_used")

    def __init__(self, path: str) -> None:
        self._path = path
        self._native: _ext.ArtifactWriter | None = None
        self._is_used = False

    def __enter__(self) -> ArtifactBatch:
        if self._is_used:
            raise DFTUtilsError("a batch works once: call batch() again")
        self._is_used = True
        self._native = _ext.ArtifactWriter(os.fsencode(self._path))
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        native, self._native = self._native, None
        if exc_type is None and native is not None:
            native.commit()

    def _change(self, run: Callable[[_ext.ArtifactWriter], None]) -> None:
        if self._native is None:
            raise DFTUtilsError(
                "the batch is over: call batch() again"
                if self._is_used
                else "a batch works inside its with: with artifact.batch() as batch"
            )
        run(self._native)


class Artifact(_Changes):
    """A ``.dfa`` artifact file: named tables, notes and blobs in one file.

    ``path`` is the file. Making the object opens and creates nothing: the first
    ``save`` creates the file, and every read opens it anew and gives its newest
    state. A change is visible whole or not at all, also after a crash, and many
    processes can change one file. A change waits while others hold the lock file
    ``<path>.lock`` and raises ``DFTUtilsBusyError`` when they hold it for too
    long.

    Large partitions are files of their own in a folder beside the file. Call
    :meth:`compact` before you move or copy such a file to another folder.

    With ``trusted=True`` a filter believes the bounds and the filters in the
    file and skips the rows that they rule out. Set it only for a file that you
    made yourself or that :meth:`verify` found good: false bounds hide rows, and no
    checksum shows it. It is for every read and scan of this object.
    """

    __slots__ = ("_path", "_is_trusted")

    def __init__(self, path: PathLike, *, trusted: bool = False) -> None:
        text = os.fspath(path)
        if not isinstance(text, str):
            raise TypeError("the artifact path must be a str or a path-like object of str")
        if not text:
            raise ValueError("the artifact path is empty")
        if not isinstance(trusted, bool):
            raise TypeError(f"trusted must be a bool, not {type(trusted).__name__}")
        self._path = text
        self._is_trusted = trusted

    def __repr__(self) -> str:
        return f"Artifact({self._path!r}{', trusted=True' if self._is_trusted else ''})"

    def _file(self) -> _ext.ArtifactFile:
        return _ext.ArtifactFile(os.fsencode(self._path), self._is_trusted)

    def _change(self, run: Callable[[_ext.ArtifactWriter], None]) -> None:
        writer = _ext.ArtifactWriter(os.fsencode(self._path))
        run(writer)
        writer.commit()

    def _open(self, name: str) -> tuple[_ext.ArtifactFile, Row]:
        _name(name)
        file = self._file()
        for row in file.items():
            if row[0] == name:
                return file, row
        raise DFTUtilsNotFoundError(f"{self._path}: the file has no item {name!r}")

    def batch(self) -> ArtifactBatch:
        """Changes that become visible together: ``with artifact.batch() as b:
        b.save(...)``. They are there after a normal end of the ``with``, and an
        exception inside it discards them all."""
        return ArtifactBatch(self._path)

    def read(self, name: str) -> DataFrame | str | bytes:
        """What was saved as ``name``: a table as a :class:`DataFrame`, a note as
        ``str`` and a blob as ``bytes``."""
        file, row = self._open(name)
        if row[1] == "table":
            return _plan(file, row).collect()
        data = file.read(name)
        return data.decode() if row[1] == "note" else data

    def read_table(self, name: str) -> DataFrame:
        """The table ``name``. Another kind of item is a ``TypeError``.
        ``to_pandas()`` of a table that was saved from pandas gives the same
        frame back."""
        return self.scan(name).collect()

    def read_text(self, name: str) -> str:
        """The note ``name``. Another kind of item is a ``TypeError``."""
        file, row = self._open(name)
        _require(row, "read_text")
        return file.read(name).decode()

    def read_bytes(self, name: str) -> bytes:
        """The bytes of the blob ``name``. A table or a note is a ``TypeError``."""
        file, row = self._open(name)
        _require(row, "read_bytes")
        return file.read(name)

    def scan(self, name: str) -> LazyFrame:
        """The table ``name`` as a :class:`LazyFrame` that reads only what the
        query needs. It keeps the file open as it is now, so a later change of
        the file does not show in it. A query on the plan keeps ordered
        categories; :meth:`read_table` also gives back every other pandas type."""
        file, row = self._open(name)
        _require(row, "read_table")
        return _plan(file, row)

    def compact(self) -> None:
        """Write the file again without the bytes that no item uses and with all
        partitions in it. Do it before you move or copy a file with partitions to
        another folder."""
        _ext._artifact_compact(os.fsencode(self._path))

    def verify(self) -> ArtifactReport:
        """Read every item and its part files and check them: every checksum, that
        all partitions are there, the rows and columns of the tables, and that the
        bounds and the filters are true, so that ``trusted=True`` hides no row.

        Damage is in the report, also when the file is cut short or is no artifact.
        An exception says that the check could not run, such as for no such file.
        It repairs nothing, and it cannot find rows that somebody changed on
        purpose with new checksums."""
        items, found = _ext._artifact_verify(os.fsencode(self._path))
        return ArtifactReport(
            path=self._path,
            items=items,
            problems=[f"{item}: {text}" if item else text for item, text in found],
            _found=found,
        )

    # The last method, because its name hides the builtin in the class.
    def list(self) -> List[ArtifactItem]:
        """Every item of the file. The list shows as a table."""
        return _Items(_item(row) for row in self._file().items())


def _require(row: Row, reader: str) -> None:
    right = _READERS.get(row[1], "read_bytes")
    if right != reader:
        raise TypeError(f"the item {row[0]!r} is a {row[1]}: read it with {right}()")


def _plan(file: _ext.ArtifactFile, row: Row) -> LazyFrame:
    plan = cast("LazyFrame", file.table(row[0]))
    stored = StoredHeader(json.loads(row[9]).get(META_KEY))
    if stored:
        plan._stored = stored
        plan._marks = stored.marks(plan.schema)
    return plan


__all__ = ["Artifact", "ArtifactBatch", "ArtifactItem", "ArtifactReport"]
