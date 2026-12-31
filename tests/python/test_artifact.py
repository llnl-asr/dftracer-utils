# SPDX-License-Identifier: MIT
"""The ``.dfa`` artifact file: what is saved comes back, whole or not at all."""

from __future__ import annotations

import datetime as dt
import decimal
import json
import multiprocessing
import os
import shutil
import threading
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import dftracer.utils as dft
from dftracer.utils import Artifact, DataFrame, DType, Series
from dftracer.utils.errors import (
    DFTUtilsBusyError,
    DFTUtilsError,
    DFTUtilsNotFoundError,
    DFTUtilsValueError,
)

UTC = dt.timezone.utc


@pytest.fixture
def run(tmp_path: Path) -> Artifact:
    return Artifact(tmp_path / "run.dfa")


def _back(run: Artifact, df: pd.DataFrame) -> pd.DataFrame:
    run.save("t", df)
    return run.read_table("t").to_pandas()


# -- items ------------------------------------------------------------------


@pytest.mark.wheel
def test_each_kind_comes_back(run: Artifact) -> None:
    run.save("events", DataFrame.from_dict({"a": [1, 2, None], "s": ["x", None, "z"]}))
    run.save("why", "Rank 7 was slow \u00e9")
    run.save("plot", b"\x89PNG\0", media_type="image/png")
    assert run.read("events").to_dict() == {"a": [1, 2, None], "s": ["x", None, "z"]}
    assert run.read_table("events").num_rows == 3
    assert run.read("why") == run.read_text("why") == "Rank 7 was slow \u00e9"
    assert run.read("plot") == run.read_bytes("plot") == b"\x89PNG\0"


def test_making_the_object_opens_nothing(tmp_path: Path) -> None:
    path = tmp_path / "no" / "such.dfa"
    assert repr(Artifact(path)) == f"Artifact({str(path)!r})"
    assert not path.parent.exists()


@pytest.mark.parametrize("path", ["", b"x.dfa", 3])
def test_a_bad_path_is_refused(path: object) -> None:
    with pytest.raises((TypeError, ValueError)):
        Artifact(path)  # ty: ignore[invalid-argument-type]


def test_a_path_with_other_text_works(tmp_path: Path) -> None:
    run = Artifact(str(tmp_path / "caf\u00e9 1.dfa"))
    run.save("n", "x")
    assert (tmp_path / "caf\u00e9 1.dfa").is_file()
    assert run.read("n") == "x"


@pytest.mark.parametrize(
    "data", [b"abc", bytearray(b"abc"), memoryview(b"abc"), memoryview(b"a.b.c.")[::2]]
)
def test_every_bytes_like_is_a_blob(run: Artifact, data: bytes | bytearray | memoryview) -> None:
    run.save("b", data)
    assert run.read("b") == b"abc"
    assert run.list()[0].media_type == "application/octet-stream"


def test_an_empty_note_and_blob(run: Artifact) -> None:
    run.save("n", "")
    run.save("b", b"")
    assert run.read("n") == ""
    assert run.read("b") == b""


def test_save_replaces_and_remove_takes_out(run: Artifact) -> None:
    run.save("x", "one")
    run.save("x", DataFrame.from_dict({"a": [1]}))
    assert [(i.name, i.kind) for i in run.list()] == [("x", "table")]
    run.remove("x")
    assert run.list() == []
    with pytest.raises(DFTUtilsNotFoundError, match="x"):
        run.remove("x")


def test_list_says_what_is_there(run: Artifact) -> None:
    before = dt.datetime.now(UTC) - dt.timedelta(seconds=2)
    run.save("t", DataFrame.from_dict({"a": [1, 2], "b": [3, 4]}), meta={"filter": "io", "n": [1]})
    run.save("n", "text")
    run.save("b", b"12345", media_type="image/png")
    items = {i.name: i for i in run.list()}
    t = items["t"]
    assert (t.kind, t.rows, t.columns, t.partitions, t.num_partitions, t.media_type) == (
        "table",
        2,
        2,
        None,
        None,
        None,
    )
    assert t.meta == {"filter": "io", "n": [1]}
    assert before <= t.created <= dt.datetime.now(UTC) + dt.timedelta(seconds=2)
    assert t.created.utcoffset() == dt.timedelta(0)
    assert t.size > 0
    assert t.engine
    n, b = items["n"], items["b"]
    assert (n.kind, n.partitions, n.media_type, n.meta) == ("note", None, None, {})
    assert (b.kind, b.size, b.media_type, b.meta) == ("blob", 5, "image/png", {})
    with pytest.raises(AttributeError):
        t.name = "u"  # ty: ignore[invalid-assignment]


def test_list_shows_as_a_table(run: Artifact) -> None:
    run.save("steps", DataFrame.from_dict({"a": [1, 2]}), partition=1, num_partitions=4)
    run.save("why", "text")
    items = run.list()
    shown = repr(items)
    assert "steps" in shown and "1/4" in shown and "note" in shown
    html = items._repr_html_()  # ty: ignore[unresolved-attribute]
    assert "<table" in html and "steps" in html
    run.remove("steps")
    run.remove("why")
    assert repr(run.list()) == "no items"


def test_a_name_with_markup_is_safe_in_a_notebook(run: Artifact) -> None:
    run.save("<script>", "text")
    assert "<script>" not in run.list()._repr_html_()  # ty: ignore[unresolved-attribute]


# -- mistakes ---------------------------------------------------------------

_FRAME = DataFrame.from_dict({"a": [1]})


@pytest.mark.parametrize(
    ("data", "options", "error", "says"),
    [
        (_FRAME, {"media_type": "image/png"}, TypeError, "media_type is for bytes"),
        ("t", {"media_type": "text/plain"}, TypeError, "encode"),
        ("t", {"meta": {}}, TypeError, "meta is for tables"),
        ("t", {"partition": 0}, TypeError, "partition is for tables"),
        (b"t", {"num_partitions": 2}, TypeError, "num_partitions is for tables"),
        (b"t", {"media_type": ""}, ValueError, "empty"),
        (b"t", {"media_type": 3}, TypeError, "media_type"),
        (_FRAME, {"num_partitions": 2}, ValueError, "needs partition"),
        (_FRAME, {"partition": 2, "num_partitions": 2}, ValueError, "partition"),
        (_FRAME, {"partition": -1}, ValueError, "partition"),
        (_FRAME, {"partition": True}, TypeError, "partition"),
        (_FRAME, {"partition": 1.0}, TypeError, "partition"),
        (_FRAME, {"partition": 2**70}, ValueError, "partition"),
        (_FRAME, {"partition": 0, "num_partitions": 0}, ValueError, "partitions"),
        (_FRAME, {"meta": {"pandas": 1}}, ValueError, "another key"),
        (_FRAME, {"meta": [1]}, TypeError, "mapping"),
        (_FRAME, {"meta": {"a": {1}}}, ValueError, "JSON"),
        (_FRAME, {"meta": {"a": float("nan")}}, ValueError, "JSON"),
        ({"a": [1]}, {}, TypeError, "dict"),
        (None, {}, TypeError, "NoneType"),
    ],
)
def test_a_wrong_save_says_what_to_do(
    run: Artifact, data: object, options: dict[str, object], error: type[Exception], says: str
) -> None:
    with pytest.raises(error, match=says):
        run.save("x", data, **options)  # ty: ignore[no-matching-overload]
    assert not os.path.exists(run._path)


def test_a_viewer_is_no_table(run: Artifact, tmp_path: Path) -> None:
    trace = tmp_path / "t.pfw"
    trace.write_text('[\n{"id":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1,"ph":"X"}\n]\n')
    with pytest.raises(TypeError, match=r"lazy\(\)"):
        run.save("x", dft.trace.TraceViewer([str(trace)]))  # ty: ignore[no-matching-overload]


@pytest.mark.parametrize("name", ["", "a" * 300, "a\0b"])
def test_a_bad_name_is_refused(run: Artifact, name: str) -> None:
    with pytest.raises(DFTUtilsValueError):
        run.save(name, "x")
    with pytest.raises(TypeError, match="str"):
        run.save(3, "x")  # ty: ignore[no-matching-overload]


def test_a_strict_read_names_the_right_call(run: Artifact) -> None:
    run.save("t", _FRAME)
    run.save("n", "text")
    run.save("b", b"blob")
    for call, name, right in (
        (run.read_text, "t", "read_table"),
        (run.read_bytes, "t", "read_table"),
        (run.read_table, "n", "read_text"),
        (run.read_bytes, "n", "read_text"),
        (run.scan, "b", "read_bytes"),
        (run.read_text, "b", "read_bytes"),
    ):
        with pytest.raises(TypeError, match=right):
            call(name)


def test_what_is_missing_is_not_found(run: Artifact) -> None:
    for call in (run.list, run.compact, lambda: run.read("x"), lambda: run.scan("x")):
        with pytest.raises(DFTUtilsNotFoundError):
            call()
    run.save("a", "x")
    for reader in (run.read, run.read_table, run.read_text, run.read_bytes, run.scan):
        with pytest.raises(DFTUtilsNotFoundError, match="nope"):
            reader("nope")


def test_a_damaged_file_is_an_error(run: Artifact) -> None:
    run.save("a", DataFrame.from_dict({"a": list(range(1000))}))
    with open(run._path, "r+b") as f:
        f.truncate(100)
    with pytest.raises(DFTUtilsError):
        run.read("a")
    with open(run._path, "wb") as f:
        f.write(b"not an artifact" * 1000)
    with pytest.raises(DFTUtilsError):
        run.list()


@pytest.mark.skipif(
    os.environ.get("DFTRACER_UTILS_QUICK_TESTS") == "1", reason="the wait for a lock is 30 s"
)
def test_a_held_lock_is_a_busy_error(run: Artifact) -> None:
    run.save("a", "x")
    lock = Path(f"{run._path}.lock")
    lock.touch()
    with pytest.raises(DFTUtilsBusyError, match="lock") as busy:
        run.save("a", "y")
    assert isinstance(busy.value, DFTUtilsError) and isinstance(busy.value, TimeoutError)
    assert run.read("a") == "x"
    lock.unlink()
    run.save("a", "y")
    assert run.read("a") == "y"


# -- batch ------------------------------------------------------------------


def test_a_buffer_that_changes_during_the_save_is_saved_as_it_was(run: Artifact) -> None:
    data = bytearray(os.urandom(8 << 20))
    is_over = threading.Event()

    def change() -> None:
        while not is_over.is_set():
            data[:4096] = os.urandom(4096)
            data[-4096:] = os.urandom(4096)

    thread = threading.Thread(target=change)
    thread.start()
    try:
        for name in ("a", "b", "c"):
            run.save(name, data)
    finally:
        is_over.set()
        thread.join()
    report = run.verify()
    assert report.ok, report


def test_a_column_that_changes_during_the_save_agrees_with_its_bounds(run: Artifact) -> None:
    values = np.zeros(1 << 20, dtype=np.int64)
    is_over = threading.Event()

    def change() -> None:
        n = 0
        while not is_over.is_set():
            n += 1
            values[:] = n

    thread = threading.Thread(target=change)
    thread.start()
    try:
        for number in range(8):
            run.save(f"t{number}", DataFrame({"v": values}))
    finally:
        is_over.set()
        thread.join()
    report = run.verify()
    assert report.ok, report


def test_a_batch_shows_at_once(run: Artifact) -> None:
    run.save("old", "x")
    with run.batch() as w:
        w.save("a", _FRAME)
        w.save("n", "text")
        w.save("b", b"blob", media_type="image/png")
        w.remove("old")
        assert [i.name for i in run.list()] == ["old"]
    assert sorted(i.name for i in run.list()) == ["a", "b", "n"]


def test_a_batch_that_fails_changes_nothing(run: Artifact) -> None:
    run.save("keep", "first")
    held = Path(run._path).read_bytes()
    with pytest.raises(ZeroDivisionError):
        with run.batch() as w:
            w.save("keep", "second")
            w.save("more", DataFrame.from_dict({"a": list(range(1000))}))
            raise ZeroDivisionError
    assert run.read("keep") == "first"
    assert [i.name for i in run.list()] == ["keep"]
    assert Path(run._path).read_bytes()[: len(held)] == held


def test_a_plan_that_fails_leaves_the_file(run: Artifact) -> None:
    run.save("t", _FRAME)

    with dft.udf.scope():

        @dft.udf(batch=True, returns=np.int64)
        def fails(_: np.ndarray) -> np.ndarray:
            raise ZeroDivisionError("on purpose")

        plan = _FRAME.lazy().with_columns(b=fails(dft.col("a")))
        with pytest.raises(Exception, match="on purpose") as wanted:
            plan.collect()
        with pytest.raises(wanted.type, match="on purpose"):
            run.save("t", plan)
    assert run.read_table("t").to_dict() == {"a": [1]}


def test_a_batch_works_only_inside_its_with(run: Artifact) -> None:
    w = run.batch()
    with pytest.raises(DFTUtilsError, match="inside its with"):
        w.save("a", "x")
    with w:
        w.save("a", "x")
    for call in (lambda: w.save("b", "x"), lambda: w.remove("a"), w.__enter__):
        with pytest.raises(DFTUtilsError, match=r"batch\(\) again"):
            call()
    assert [i.name for i in run.list()] == ["a"]


def test_one_thread_at_a_time_uses_a_batch(run: Artifact) -> None:
    said: list[str] = []
    with dft.udf.scope(), run.batch() as w:

        @dft.udf(batch=True, returns=np.int64)
        def saves(x: np.ndarray) -> np.ndarray:
            with pytest.raises(DFTUtilsError) as error:
                w.save("n", "x")
            said.append(str(error.value))
            return x

        w.save("t", _FRAME.lazy().with_columns(b=saves(dft.col("a"))))
    assert said and all("another thread" in text for text in said)
    assert [i.name for i in run.list()] == ["t"]


def test_an_empty_batch_is_no_error(run: Artifact) -> None:
    run.save("a", "x")
    with run.batch():
        pass
    assert run.read("a") == "x"


# -- the types of a table ---------------------------------------------------


def _native_columns() -> dict[str, tuple[Series, DType]]:
    day = dt.date(2024, 2, 29)
    at = dt.datetime(2024, 2, 29, 1, 2, 3, 456789)
    numbers = {
        t.name.lower(): (Series.from_list([1, None, 3], t), t)
        for t in DType
        if t.is_integer or t.is_float
    }
    others = {
        "bool": Series.from_list([True, None, False]),
        "string": Series.from_list(["a", None, ""]),
        "binary": Series.from_list([b"\0a", None, b""]),
        "date": Series.from_list([day, None, day]),
        "time": Series.from_list([at.time(), None, at.time()]),
        "naive": Series.from_list([at, None, at]),
        "aware": Series.from_list([at.replace(tzinfo=UTC), None, at.replace(tzinfo=UTC)]),
        "duration": Series.from_list([dt.timedelta(microseconds=5), None, dt.timedelta(1)]),
        "decimal": Series.from_list([decimal.Decimal("1.25"), None, decimal.Decimal("-3.50")]),
    }
    return {**numbers, **{n: (s, DType(s.type)) for n, s in others.items()}}


@pytest.mark.parametrize("name", list(_native_columns()))
def test_our_types_come_back(run: Artifact, name: str) -> None:
    column, dtype = _native_columns()[name]
    run.save("t", DataFrame.from_dict({"c": column}))
    back = run.read_table("t")["c"]
    assert back.dtype == dtype
    assert back.to_list() == column.to_list()
    assert run.list()[0].meta == {}


def test_nested_types_come_back(run: Artifact) -> None:
    pl = pytest.importorskip("polars")
    table = pl.DataFrame(
        {
            "list": [[1, 2], None, []],
            "struct": [{"a": 1, "b": "x"}, {"a": None, "b": "y"}, {"a": 3, "b": None}],
            "deep": [[{"a": [1.5]}], [], None],
        }
    )
    run.save("t", table)
    assert run.read_table("t").to_polars().to_dicts() == table.to_dicts()


def test_polars_comes_back(run: Artifact) -> None:
    pl = pytest.importorskip("polars")
    at = dt.datetime(2024, 2, 29, 1, 2, 3)
    table = pl.DataFrame(
        {
            "i": pl.Series([1, None, 3], dtype=pl.Int8),
            "u": pl.Series([1, 2, 2**64 - 1], dtype=pl.UInt64),
            "f": pl.Series([1.5, None, float("inf")], dtype=pl.Float32),
            "s": ["a", None, "c"],
            "c": pl.Series(["x", "y", "x"], dtype=pl.Categorical),
            "b": [b"a", None, b"\0"],
            "d": [at.date(), None, at.date()],
            "at": pl.Series([at, None, at], dtype=pl.Datetime("ms", "Europe/Paris")),
            "took": pl.Series([dt.timedelta(1), None, dt.timedelta(2)], dtype=pl.Duration("us")),
            "n": pl.Series([decimal.Decimal("1.25"), None, None], dtype=pl.Decimal(10, 2)),
        }
    )
    run.save("t", table)
    back = run.read_table("t").to_polars()
    for name in table.columns:
        assert back[name].to_list() == table[name].to_list(), name
    assert back["at"].dtype == table["at"].dtype
    assert back["i"].dtype == pl.Int8


# -- pandas -----------------------------------------------------------------


def _pandas_columns() -> dict[str, pd.Series]:
    out: dict[str, pd.Series] = {}
    for name in ("int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64"):
        out[name] = pd.Series([1, 2, 3], dtype=name)
        nullable = name.replace("uint", "UInt") if name[0] == "u" else name.title()
        out[nullable] = pd.Series([1, None, 3], dtype=nullable)
        out[f"{nullable} full"] = pd.Series([1, 2, 3], dtype=nullable)
    for name in ("float32", "float64"):
        out[name] = pd.Series([1.5, np.nan, np.inf], dtype=name)
        out[name.title()] = pd.Series([1.5, None, 3], dtype=name.title())
    out["bool"] = pd.Series([True, False, True])
    out["boolean"] = pd.Series([True, None, False], dtype="boolean")
    out["str"] = pd.Series(["a", None, "c"])
    out["object"] = pd.Series(["a", None, "c"], dtype=object)
    out["string[python]"] = pd.Series(["a", None, "c"], dtype="string[python]")
    out["string[pyarrow]"] = pd.Series(["a", None, "c"], dtype="string[pyarrow]")
    out["int64[pyarrow]"] = pd.Series([1, None, 3], dtype="int64[pyarrow]")
    out["double[pyarrow]"] = pd.Series([1.5, None, 3], dtype="double[pyarrow]")
    out["sets"] = pd.Series([{1, 2}, None, set()], dtype=object)
    out["lists"] = pd.Series([[1, 2], None, []], dtype=object)
    for name, labels in {
        "text": ["z", "a", "m"],
        "whole": [3, 1, 2],
        "float": [2.5, 1.0, np.inf],
    }.items():
        for ordered in (False, True):
            kind = pd.CategoricalDtype(labels, ordered=ordered)
            out[f"{name} labels {ordered}"] = pd.Series([labels[1], None, labels[2]], dtype=kind)
            out[f"no {name} label {ordered}"] = pd.Series([None, None, None], dtype=kind)
    out["naive"] = pd.Series(
        np.array(["2024-02-29T01:02:03.000000001", "NaT", "1960-01-01"], "M8[ns]")
    )
    out["zone"] = pd.Series(pd.date_range("2024", periods=3, tz="Europe/Paris"))
    out["seconds"] = pd.Series(pd.date_range("2024", periods=3, unit="s"))
    out["took"] = pd.Series(pd.to_timedelta([1, None, 3], unit="ms"))
    return out


@pytest.mark.parametrize("name", list(_pandas_columns()))
def test_pandas_columns_come_back(run: Artifact, name: str) -> None:
    df = pd.DataFrame({"c": _pandas_columns()[name]})
    pd.testing.assert_frame_equal(_back(run, df), df)
    assert run.list()[0].meta == {}


@pytest.mark.wheel
def test_pandas_columns_come_back_together(run: Artifact) -> None:
    df = pd.DataFrame(_pandas_columns())
    back = _back(run, df)
    pd.testing.assert_frame_equal(back, df)
    back.iloc[0, 0] = 7  # the frame owns its values


@pytest.mark.parametrize("rows", [0, 3])
@pytest.mark.parametrize(
    "index",
    [
        pd.RangeIndex(3),
        pd.RangeIndex(3, name="r"),
        pd.RangeIndex(2, 8, 2),
        pd.Index([5, 6, 7]),
        pd.Index(["a", "b", "c"], name="k"),
        pd.Index([5, 6, 7], name=4),
        pd.Index(["a", "b", "c"], name="__index_level_0__"),
        pd.CategoricalIndex(["b", "a", "b"], categories=["b", "a", "c"], ordered=True, name="k"),
        pd.DatetimeIndex(["2024-01-01", "2024-01-05", "2024-01-02"], name="at"),
        pd.MultiIndex.from_arrays([[1, 1, 2], ["a", "b", "a"]], names=["m", None]),
        pd.MultiIndex.from_arrays(
            [[1, 1, 2], pd.DatetimeIndex(["2024", "2025", "2026"])], names=[None, None]
        ),
    ],
    ids=str,
)
def test_the_pandas_index_comes_back(run: Artifact, index: pd.Index, rows: int) -> None:
    df = pd.DataFrame({"a": [1, 2, 3], "s": ["x", "y", "z"]}, index=index).iloc[:rows]
    back = _back(run, df)
    pd.testing.assert_frame_equal(back, df, check_index_type="equiv" if rows else False)
    assert list(back.index.names) == list(df.index.names)


def test_empty_tables_come_back(run: Artifact) -> None:
    df = pd.DataFrame(_pandas_columns()).iloc[:0]
    pd.testing.assert_frame_equal(_back(run, df), df)
    run.save("none", DataFrame.from_dict({}))
    assert run.read_table("none").shape == (0, 0)
    assert _back(run, pd.DataFrame()).shape == (0, 0)


def test_a_file_stores_no_text_it_does_not_need(run: Artifact, tmp_path: Path) -> None:
    plain = pd.DataFrame({"a": [1, 2], "f": [1.5, 2], "at": pd.date_range("2024", periods=2)})
    if str(pd.Series(["x"]).dtype) == "str":
        plain["s"] = ["x", "y"]
    run.save("t", plain.set_index("a"))
    native = dft.dftracer_utils_ext.ArtifactFile(os.fsencode(run._path), False)
    assert native.items()[0][-1] == "{}"


def test_ops_on_what_was_read_keep_the_labels(run: Artifact) -> None:
    kind = pd.CategoricalDtype(["z", "a", "m"], ordered=True)
    df = pd.DataFrame({"c": pd.Series(["a", "z", "m"], dtype=kind), "v": [1, 2, 3]})
    run.save("t", df)
    held = run.scan("t").filter(dft.col("v") > 1).collect().to_pandas()
    pd.testing.assert_series_equal(held["c"], df["c"].iloc[1:].reset_index(drop=True))
    first = run.read_table("t").head(1).to_pandas()
    assert first["c"].dtype == kind


def test_a_memory_budget_keeps_what_the_file_says(run: Artifact) -> None:
    df = pd.DataFrame(_pandas_columns())
    run.save("t", df)
    for plan in (run.scan("t").memory_budget(1 << 26), run.scan("t").auto_spill()):
        pd.testing.assert_frame_equal(plan.collect().to_pandas(), df)


def test_what_was_read_goes_to_the_next_file(run: Artifact, tmp_path: Path) -> None:
    df = pd.DataFrame(_pandas_columns())
    run.save("t", df)
    other = Artifact(tmp_path / "other.dfa")
    other.save("read", run.read_table("t"))
    other.save("plan", run.scan("t"))
    pd.testing.assert_frame_equal(other.read_table("read").to_pandas(), df)
    pd.testing.assert_frame_equal(other.read_table("plan").to_pandas(), df)
    pd.testing.assert_frame_equal(run.scan("t").collect_async().get().to_pandas(), df)
    pd.testing.assert_frame_equal(dft.collect_all([run.scan("t")])[0].to_pandas(), df)


def test_what_was_read_goes_to_a_table_file(run: Artifact, tmp_path: Path) -> None:
    df = pd.DataFrame(_pandas_columns()).drop(columns=["naive", "zone", "seconds", "took"])
    df["dict"] = pd.Series(["b", "a", "b"], dtype="category")
    run.save("t", df)
    path = tmp_path / "t.pfw.gz"
    run.read_table("t").write_table(str(path))
    back = dft.trace.TraceViewer(str(path)).collect().to_pandas()
    for name in ("Int8", "string[pyarrow]", "sets", "text labels True", "whole labels False"):
        pd.testing.assert_series_equal(back[name], df[name])
    assert back["str"].tolist()[0::2] == ["a", "c"]


def test_a_frame_that_changed_gives_its_new_values(run: Artifact) -> None:
    kind = pd.CategoricalDtype(["a", "b"], ordered=True)
    df = pd.DataFrame({"c": pd.Series(["a", "b"], dtype=kind), "i": pd.array([1, 2], "Int8")})
    frame = DataFrame.from_pandas(df)
    changed = frame.with_columns(c=Series.from_list(["new", "new"]), i=dft.col("i") + 0.5)
    run.save("t", changed)
    back = run.read_table("t").to_pandas()
    assert back["c"].tolist() == ["new", "new"]
    assert back["i"].tolist() == [1.5, 2.5]


@pytest.mark.parametrize(
    "text",
    [
        "no json",
        "[]",
        '{"fields":3,"index_names":4}',
        '{"fields":[3,{"name":"c"},{"name":"c","dtype":7}]}',
        '{"fields":[{"name":"c","dtype":"int8"}]}',
        '{"fields":[{"name":"c","dtype":"datetime64[ns]"}]}',
        '{"fields":[{"name":"c","dtype":"no such"}]}',
        '{"fields":[{"name":"c","dtype":"int64[pyarrow]","arrow_type":"no such"}]}',
        '{"fields":[{"name":"c","dtype":"object","elem":"set"}]}',
        '{"fields":[{"name":"c","dtype":"category","categories":[1,2],"ordered":false}]}',
        '{"fields":[{"name":"c","dtype":"category","categories":["a","a"],"ordered":false}]}',
        '{"fields":[{"name":"c","dtype":"category","categories":7,"ordered":false}]}',
        '{"fields":[{"name":"c","dtype":"category","categories":["a"],"ordered":true}]}',
        '{"fields":[{"name":"c","dtype":"category","categories":["a","b"],"categories_dtype":"no"}]}',
        '{"fields":[{"name":"c","dtype":"category","categories":["a","b"],"categories_dtype":"int8"}]}',
        '{"fields":[{"name":"n","dtype":"category","categories":[null,1,300]}]}',
        '{"fields":[{"name":"n","dtype":"category","categories":[true,1.5]}]}',
        '{"fields":[{"name":"n2","dtype":"category","categories":[-1,2],"categories_dtype":"uint8"}]}',
        '{"fields":[{"name":"n","dtype":"category","categories":[1,300],"categories_dtype":"int8"}]}',
        "[" * 100_000,
        '{"fields":[{"name":"n","dtype":"int8"},{"name":"n2","dtype":"uint32"}]}',
        '{"index_names":["too","many"]}',
    ],
)
def test_a_text_that_does_not_fit_gives_the_values(run: Artifact, text: str) -> None:
    frame = DataFrame.from_dict({"c": ["a", "b", None], "n": [1, 300, None], "n2": [-1, 2, 3]})
    writer = dft.dftracer_utils_ext.ArtifactWriter(os.fsencode(run._path))
    writer.add_table("t", frame, json.dumps({"pandas": text}), None, None)
    writer.commit()
    back = run.read_table("t").to_pandas()
    assert back["c"].tolist()[:2] == ["a", "b"] and pd.isna(back["c"].iloc[2])
    assert back["n"].tolist()[:2] == [1, 300] and pd.isna(back["n"].iloc[2])
    assert back["n2"].tolist() == [-1, 2, 3]
    assert run.list()[0].meta == {}


# -- many labels ------------------------------------------------------------


def _many(ordered: bool) -> pd.DataFrame:
    labels = [f"a long label with the number {i}" for i in range(5000)]
    kind = pd.CategoricalDtype(labels, ordered=ordered)
    used = [labels[9], labels[3], None, labels[9]]
    return pd.DataFrame({"c": pd.Series(used, dtype=kind), "i": pd.array([1, 2, 3, 4], "Int8")})


def test_many_unordered_labels_give_those_of_the_rows(run: Artifact) -> None:
    df = _many(ordered=False)
    back = _back(run, df)
    assert sorted(back["c"].cat.categories) == sorted(df["c"].dropna().unique())
    assert back["c"].tolist()[:2] == df["c"].tolist()[:2]
    assert back["i"].dtype == "Int8"


def test_many_ordered_labels_are_refused(run: Artifact) -> None:
    with pytest.raises(ValueError, match=r"64 KiB.*'c'.*as_unordered"):
        run.save("t", _many(ordered=True))
    assert not os.path.exists(run._path)


def test_many_columns_of_sets_stay_sets_or_are_refused(run: Artifact) -> None:
    df = pd.DataFrame({f"c{i:03}": [{i}, {1, 2}] for i in range(300)})
    df = df.assign(**{"x" * 60_000: pd.array([1, 2], "Int8")})
    back = _back(run, df)
    assert back["c007"].tolist() == [{7}, {1, 2}]
    with pytest.raises(ValueError, match="several tables"):
        run.save("t", df.rename(columns=lambda name: name * 80))


def test_rows_without_a_column_are_refused(run: Artifact) -> None:
    with pytest.raises(ValueError, match="3 rows and no column"):
        run.save("t", pd.DataFrame(index=pd.RangeIndex(3)))
    run.save("t", pd.DataFrame())
    assert run.list()[0].rows == 0


def _repeated() -> list[pd.DataFrame]:
    level = pd.Index([7, 8], name="i")
    kind = pd.CategoricalDtype(["low", "high"], ordered=True)
    return [
        pd.DataFrame({"i": [20, 30], "k": pd.array([1, 2], dtype="Int64")}, index=level),
        pd.DataFrame([[1, 2], [3, 4]], columns=["a", "a"]),
        pd.DataFrame(
            {"i": [20, 30], "c": pd.Categorical(["high", "low"], dtype=kind)}, index=level
        ),
    ]


@pytest.mark.parametrize("at", range(3), ids=["level", "columns", "ordered"])
@pytest.mark.parametrize("form", ["pandas", "frame", "plan"])
def test_two_columns_may_have_one_name(run: Artifact, at: int, form: str) -> None:
    df = _repeated()[at]
    frame = DataFrame.from_pandas(df)
    run.save("t", {"pandas": df, "frame": frame, "plan": frame.lazy()}[form])
    for back in (run.read_table("t"), run.scan("t").collect()):
        pd.testing.assert_frame_equal(back.to_pandas(), df, check_dtype=at == 2)


# -- partitions -------------------------------------------------------------


@pytest.mark.parametrize("order", [(0, 1, 2), (2, 1, 0), (1, 2, 0)])
def test_partitions_come_back_in_their_order(run: Artifact, order: tuple[int, ...]) -> None:
    pieces = [
        pd.DataFrame(
            {
                "c": pd.Categorical(["b", None], categories=["b"]),
                "n": pd.Categorical([1, 2]),
                "i": pd.Series([1, 2], dtype="int64"),
            }
        ),
        pd.DataFrame(
            {
                "c": pd.Categorical(["a", "z"], categories=["z", "a"]),
                "n": pd.Categorical([None, None], categories=[7]),
                "i": pd.array([None, 4], dtype="Int64"),
            }
        ),
        pd.DataFrame(
            {
                "c": pd.Categorical([None, "q"], categories=["q", "b"]),
                "n": pd.Categorical([3, 1]),
                "i": pd.Series([5, 6], dtype="int64"),
            }
        ),
    ]
    for number in order:
        run.save("t", pieces[number], partition=number, num_partitions=3)
    back = run.read_table("t").to_pandas()
    assert back["c"].astype(object).where(back["c"].notna(), None).tolist() == [
        "b",
        None,
        "a",
        "z",
        None,
        "q",
    ]
    assert back["n"].astype("Int64").fillna(-1).tolist() == [1, 2, -1, -1, 3, 1]
    assert back["i"].astype("Int64").fillna(-1).tolist() == [1, 2, -1, 4, 5, 6]
    assert isinstance(back["c"].dtype, pd.CategoricalDtype)
    item = run.list()[0]
    assert (item.partitions, item.num_partitions, item.rows) == (3, 3, 6)


@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
def test_an_ordered_category_never_loses_a_value(run: Artifact, order: tuple[int, ...]) -> None:
    labels = [["a", "b"], ["b", "a", "c"]]
    pieces = [
        pd.DataFrame({"c": pd.Categorical(kinds, categories=kinds, ordered=True)})
        for kinds in labels
    ]
    for number in order:
        run.save("t", pieces[number], partition=number)
    assert run.read_table("t").to_pandas()["c"].tolist() == ["a", "b", "b", "a", "c"]
    held = run.scan("t").filter(dft.col("c") != "b").collect().to_pandas()
    assert held["c"].tolist() == ["a", "a", "c"]


def test_an_empty_partition_leaves_the_dtypes(run: Artifact) -> None:
    df = pd.DataFrame(
        {"s": pd.Series([{1, 2}, set()], dtype=object), "i": pd.array([1, 2], "Int8")}
    )
    run.save("t", df, partition=0)
    run.save("t", df.iloc[:0], partition=1)
    pd.testing.assert_frame_equal(run.read_table("t").to_pandas(), df)


def test_the_meta_of_partitions_joins(run: Artifact) -> None:
    df = pd.DataFrame({"i": pd.array([1, 2], "Int8")})
    run.save("t", df, partition=0, meta={"a": 1, "b": 1})
    run.save("t", _FRAME.rename({"a": "i"}).cast({"i": "int8"}), partition=1, meta={"b": 2})
    run.save("t", df, partition=2)
    assert run.list()[0].meta == {"a": 1, "b": 2}
    assert run.read_table("t").to_pandas()["i"].dtype == "Int8"


def test_a_partition_is_replaced(run: Artifact) -> None:
    run.save("t", DataFrame.from_dict({"a": [1]}), partition=0)
    run.save("t", DataFrame.from_dict({"a": [2]}), partition=1)
    run.save("t", DataFrame.from_dict({"a": [3, 4]}), partition=0)
    assert run.read_table("t")["a"].to_list() == [3, 4, 2]


def test_a_missing_partition_is_an_error(run: Artifact) -> None:
    run.save("t", _FRAME, partition=0, num_partitions=3)
    run.save("t", _FRAME, partition=2, num_partitions=3)
    item = run.list()[0]
    assert (item.partitions, item.num_partitions) == (2, 3)
    for read in (run.read, run.read_table, run.scan):
        with pytest.raises(DFTUtilsNotFoundError, match="1"):
            read("t")


def _save_piece(path: str, number: int) -> None:
    letters = [f"label {number}", "all", f"label {number} too"]
    df = pd.DataFrame(
        {
            "c": pd.Categorical([letters[2], None, "all", letters[0]] * 500, categories=letters),
            "n": range(number * 2000, (number + 1) * 2000),
            "i": pd.array([number, None] * 1000, dtype="Int16"),
        }
    )
    Artifact(path).save(
        "t", df, partition=number, num_partitions=8, meta={f"from {number}": number}
    )


def test_eight_processes_save_partitions_at_once(run: Artifact) -> None:
    with ProcessPoolExecutor(8, mp_context=multiprocessing.get_context("spawn")) as pool:
        for done in [pool.submit(_save_piece, run._path, n) for n in reversed(range(8))]:
            done.result(timeout=300)
    back = run.read_table("t").to_pandas()
    assert back["n"].tolist() == list(range(16000))
    wanted = [v for n in range(8) for v in [f"label {n} too", None, "all", f"label {n}"] * 500]
    assert back["c"].astype(object).where(back["c"].notna(), None).tolist() == wanted
    assert len(back["c"].cat.categories) == 17
    assert back["i"].dtype == "Int16"
    assert run.list()[0].meta == {f"from {n}": n for n in range(8)}


def test_a_copy_with_partitions_needs_compact(run: Artifact, tmp_path: Path) -> None:
    rows = np.random.default_rng(1).integers(0, 2**62, 150_000)
    run.save("t", pd.DataFrame({"a": rows}), partition=0)
    moved = tmp_path / "away"
    moved.mkdir()
    shutil.copy(run._path, moved / "run.dfa")
    with pytest.raises(DFTUtilsError, match="compact"):
        Artifact(moved / "run.dfa").read("t")
    run.compact()
    shutil.copy(run._path, moved / "run.dfa")
    assert Artifact(moved / "run.dfa").read_table("t")["a"].to_list() == rows.tolist()


def _flip(path: str, at: int) -> None:
    with open(path, "r+b") as f:
        f.seek(at)
        byte = f.read(1)[0]
        f.seek(at)
        f.write(bytes([byte ^ 1]))


@pytest.mark.wheel
def test_verify_names_the_damaged_item(run: Artifact) -> None:
    run.save("why", "x" * 30)
    end = os.path.getsize(run._path)
    noise = np.random.default_rng(1).bytes(5000)
    run.save("plot", noise)
    run.save("t", DataFrame.from_dict({"a": list(range(1000))}))
    good = run.verify()
    assert good and good.ok and good.problems == []
    assert good.items == [item.name for item in run.list()]
    assert repr(good) == f"{run._path}: ok, 3 items checked\n  why   ok\n  plot  ok\n  t     ok"
    with open(run._path, "rb") as f:
        at = f.read().index(noise)
    assert at >= end - 4096
    _flip(run._path, at + 100)
    bad = run.verify()
    assert not bad and not bad.ok and bad.items == good.items
    assert len(bad.problems) == 1 and bad.problems[0].startswith("plot: ")
    assert "checksum" in bad.problems[0]
    lines = repr(bad).splitlines()
    assert lines[0] == f"{run._path}: 1 problem, 3 items checked"
    assert lines[1] == "  why   ok" and lines[2].startswith("  plot  ") and lines[3] == "  t     ok"
    assert run.read_table("t").num_rows == 1000


def test_verify_of_what_is_no_artifact(run: Artifact) -> None:
    with pytest.raises(DFTUtilsNotFoundError):
        run.verify()
    Path(run._path).write_bytes(b"not an artifact" * 1000)
    report = run.verify()
    assert not report and report.items == [] and len(report.problems) == 1
    assert repr(report) == f"{run._path}: 1 problem, 0 items checked\n  {report.problems[0]}"


def test_verify_says_which_partition_is_missing(run: Artifact) -> None:
    run.save("steps", DataFrame.from_dict({"a": [1]}), partition=1, num_partitions=2)
    report = run.verify()
    assert report.items == ["steps"] and len(report.problems) == 1
    assert "misses 1 of its 2 partitions: 0" in report.problems[0]


def test_compact_gives_the_bytes_back(run: Artifact) -> None:
    for number in range(4):
        run.save("b", np.random.default_rng(number).bytes(100_000))
    before = os.path.getsize(run._path)
    run.compact()
    assert os.path.getsize(run._path) < before / 2
    assert run.read("b") == np.random.default_rng(3).bytes(100_000)


# -- plans ------------------------------------------------------------------

_ROWS = 150_000


@pytest.fixture(scope="module")
def big(tmp_path_factory: pytest.TempPathFactory) -> Artifact:
    run = Artifact(tmp_path_factory.mktemp("big") / "big.dfa")
    frame = DataFrame.from_pandas(
        pd.DataFrame({"n": np.arange(_ROWS), "k": np.arange(_ROWS) % 7, "s": "x"})
    )
    run.save("t", frame.lazy().filter(dft.col("k") != 3).with_columns(d=dft.col("n") * 2))
    return run


def test_a_plan_streams_into_the_file(big: Artifact) -> None:
    kept = np.arange(_ROWS)[np.arange(_ROWS) % 7 != 3]
    back = big.read_table("t").to_pandas()
    assert big.list()[0].rows == len(kept)
    np.testing.assert_array_equal(back["n"], kept)
    np.testing.assert_array_equal(back["d"], kept * 2)


def test_a_scan_with_a_filter_gives_the_same_rows(big: Artifact) -> None:
    wanted = big.read_table("t").to_pandas().query("n >= 149000 and k == 2")[["n", "k"]]
    plan = big.scan("t").filter((dft.col("n") >= 149_000) & (dft.col("k") == 2)).select("n", "k")
    pd.testing.assert_frame_equal(plan.collect().to_pandas(), wanted.reset_index(drop=True))


@pytest.mark.parametrize(
    "keep",
    [
        dft.col("n") == 123_456,
        (dft.col("n") > 149_990) | (dft.col("n") < 3),
        dft.col("d") == 246_914,
        dft.col("s") == "y",
        dft.col("k") == 3,
    ],
    ids=str,
)
def test_a_trusted_filter_gives_the_same_rows(big: Artifact, keep: dft.Expr) -> None:
    trusted = Artifact(big._path, trusted=True)
    assert repr(trusted) == f"Artifact({big._path!r}, trusted=True)"
    wanted = big.scan("t").filter(keep).collect()
    assert trusted.scan("t").filter(keep).collect().to_dict() == wanted.to_dict()
    assert trusted.read_table("t").filter(keep).to_dict() == wanted.to_dict()


def test_trusted_is_a_bool_by_name(tmp_path: Path) -> None:
    with pytest.raises(TypeError, match="bool"):
        Artifact(tmp_path / "x.dfa", trusted="no")  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        Artifact(tmp_path / "x.dfa", True)  # ty: ignore[too-many-positional-arguments]


def test_a_plan_with_a_python_function(run: Artifact) -> None:
    rows = np.arange(100_000)
    with dft.udf.scope():

        @dft.udf(batch=True, returns=np.int64)
        def flipped(x: np.ndarray) -> np.ndarray:
            return -np.sort(x)

        frame = DataFrame.from_pandas(pd.DataFrame({"a": rows}))
        run.save("t", frame.lazy().with_columns(b=flipped(dft.col("a"))))
    np.testing.assert_array_equal(run.read_table("t")["b"].to_numpy(), -rows)


def test_a_plan_reads_the_item_it_replaces(run: Artifact) -> None:
    run.save("t", DataFrame.from_dict({"a": [1, 2, 3]}))
    run.save("t", run.scan("t").filter(dft.col("a") > 1))
    assert run.read_table("t")["a"].to_list() == [2, 3]


def test_an_open_scan_keeps_its_rows(run: Artifact) -> None:
    run.save("t", DataFrame.from_dict({"a": [1, 2]}))
    plan = run.scan("t")
    run.save("t", DataFrame.from_dict({"a": [9]}))
    assert plan.collect()["a"].to_list() == [1, 2]
    run.compact()
    assert plan.collect()["a"].to_list() == [1, 2]
    assert run.read_table("t")["a"].to_list() == [9]


@pytest.mark.skipif(os.name != "posix", reason="fork is POSIX only")
@pytest.mark.filterwarnings(
    "ignore:This process .* is multi-threaded, use of fork:DeprecationWarning"
)
def test_a_batch_in_a_forked_child_is_an_error(run: Artifact) -> None:
    def child(call: Callable[[], object]) -> int:
        pid = os.fork()
        if pid == 0:
            try:
                call()
            except DFTUtilsError:
                os._exit(7)
            except BaseException:
                os._exit(8)
            os._exit(0)
        return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])

    with run.batch() as w:
        w.save("a", "x")
        assert child(lambda: w.save("b", "x")) == 7
    assert [i.name for i in run.list()] == ["a"]
