# SPDX-License-Identifier: MIT
"""where and mask default to null, and None is an all-null String constant column."""

import gzip
import json

import pytest

from dftracer.utils import DataFrame, lit
from dftracer.utils._enums import DType
from dftracer.utils.trace import TraceViewer


def test_where_without_a_replacement_is_null_where_false():
    d = DataFrame.from_dict({"x": [1.0, 2.0, None]})
    assert d["x"].where(d["x"] > 1).to_list() == [None, 2.0, None]


def test_an_integer_column_keeps_its_type():
    d = DataFrame.from_dict({"i": [1, 2, 3]})
    out = d["i"].where(d["i"] > 1)
    assert out.to_list() == [None, 2, 3]
    assert out.dtype == DType.INT64


def test_mask_without_a_replacement_is_null_where_true():
    d = DataFrame.from_dict({"x": [1.0, 2.0, None]})
    assert d["x"].mask(d["x"] > 1).to_list() == [1.0, None, None]


def test_the_frame_forms_default_to_null():
    d = DataFrame.from_dict({"a": [1.0, 2.0, 3.0], "i": [1, 2, 3]})
    keep = d["i"] == 2
    out = d.where(keep).to_pandas()
    assert out["a"].isna().tolist() == [True, False, True]
    assert out["i"].isna().tolist() == [True, False, True]
    out = d.mask(keep).to_pandas()
    assert out["a"].isna().tolist() == [False, True, False]


def test_an_explicit_replacement_still_works():
    d = DataFrame.from_dict({"x": [1.0, 2.0, 3.0]})
    assert d["x"].where(d["x"] > 1, 0).to_list() == [0.0, 2.0, 3.0]
    assert d["x"].mask(d["x"] > 1, -1).to_list() == [1.0, -1.0, -1.0]


def test_none_and_lit_none_add_an_all_null_string_column():
    d = DataFrame.from_dict({"x": [1.0, 2.0, 3.0]})
    for value in (None, lit(None)):
        out = d.with_columns(z=value)
        assert out["z"].to_list() == [None, None, None]
        assert out["z"].dtype == DType.STRING


def test_the_null_constant_has_the_type_of_a_column_of_only_none():
    only_none = DataFrame.from_dict({"z": [None, None]})
    added = DataFrame.from_dict({"x": [1, 2]}).with_columns(z=None)
    assert only_none["z"].dtype == added["z"].dtype


def test_a_frame_with_no_rows_gets_an_empty_column():
    empty = DataFrame.from_dict({"a": []}).with_columns(z=None)
    assert len(empty["z"].to_list()) == 0
    assert "z" in empty.columns


@pytest.mark.parametrize(
    ("expr", "want"),
    [
        ("(args.a ?? 5) > 3", True),
        ("coalesce(args.a, args.b, 5) == 5", True),
        ("floor(args.a ?? 5.5)", 5.0),
        ("ceil(args.a ?? 5.5)", 6.0),
        ("round(args.a ?? 5.26, 1)", 5.3),
        ("abs(args.a ?? 5)", 5),
        ("-(args.a ?? 5)", -5),
        ("(args.a ?? 5) + 1", 6),
        ("(args.a ?? 5) is null", False),
        ("(args.a ?? 5) is not null", True),
        ("(args.a ?? 5) in [5, 6]", True),
        ("not (args.a ?? true)", False),
        ("(args.a ?? true) and (args.b ?? true)", True),
        ("if((args.a ?? 5) > 3, 1, 0)", 1),
    ],
)
def test_an_expression_reads_the_default_of_a_block_of_nulls(tmp_path, expr, want):
    event = {"name": "read", "cat": "c", "pid": 1, "tid": 1, "ts": 1, "dur": 1, "ph": "X"}
    lines = [json.dumps({**event, "args": {"a": None, "r": r}}) for r in range(2)]
    path = tmp_path / "t.pfw.gz"
    path.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode()))
    got = TraceViewer(str(path)).duql(f"select c = {expr}").collect()["c"].to_list()
    assert got == [want, want]
