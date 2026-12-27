# SPDX-License-Identifier: MIT
"""A dictionary code outside its dictionary is refused where the column enters."""

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, Series  # noqa: E402

WIDTHS = {
    pa.int8(): 100,
    pa.int16(): 30_000,
    pa.int32(): 2**31 - 1,
    pa.int64(): 2**32,
    pa.uint8(): 200,
    pa.uint16(): 60_000,
    pa.uint32(): 2**32 - 1,
    pa.uint64(): 2**32,
}


def _coded(codes, index_type, values=("a", "b")):
    return pa.DictionaryArray.from_arrays(
        pa.array(codes, index_type), pa.array(list(values), pa.string()), safe=False
    )


def _garbage_under_nulls(index_type, code):
    """Rows a, null, b whose null row holds ``code``."""
    plain = pa.array([0, code, 1], index_type)
    codes = pa.Array.from_buffers(index_type, 3, [pa.py_buffer(b"\x05"), plain.buffers()[1]])
    return pa.DictionaryArray.from_arrays(codes, pa.array(["a", "b"]), safe=False)


@pytest.mark.parametrize("index_type", WIDTHS, ids=str)
def test_a_code_past_the_dictionary_is_refused_and_named(index_type):
    column = _coded([0, 1, WIDTHS[index_type]], index_type)
    says = "'k': the code of row 2 is outside its dictionary of 2 values"
    with pytest.raises((TypeError, ValueError), match=says):
        DataFrame.from_arrow(pa.table({"n": [1, 2, 3], "k": column}))
    with pytest.raises((TypeError, ValueError), match="the code of row 2 is outside"):
        Series.from_arrow(column)


@pytest.mark.parametrize("index_type", [pa.int8(), pa.int32(), pa.int64()], ids=str)
def test_a_negative_code_is_refused(index_type):
    with pytest.raises((TypeError, ValueError), match="'k': the code of row 1 is outside"):
        DataFrame.from_arrow(pa.table({"k": _coded([0, -1], index_type)}))


@pytest.mark.parametrize("code", [2**63, 2**63 + 1, 2**64 - 1, 2**32 + 1])
def test_a_code_past_int64_does_not_wrap_into_the_dictionary(code):
    column = _coded([0, code, 1, code], pa.uint64())
    with pytest.raises((TypeError, ValueError), match="'k': the code of row 1 is outside"):
        DataFrame.from_arrow(pa.table({"k": column}))
    assert Series.from_arrow(_garbage_under_nulls(pa.uint64(), code)).to_list() == ["a", None, "b"]


@pytest.mark.parametrize("index_type", WIDTHS, ids=str)
def test_a_null_row_holds_any_code(index_type):
    column = _garbage_under_nulls(index_type, WIDTHS[index_type])
    frame = DataFrame.from_arrow(pa.table({"k": column, "v": [1, 2, 3]}))
    assert frame["k"].to_list() == ["a", None, "b"]
    assert frame.group_by("k", "sum:v").sort_by("k").to_dict() == {"k": ["a", "b"], "sum_v": [1, 3]}


def test_a_bad_code_in_a_later_batch_or_slice_is_refused():
    good, bad = _coded([0, 1, 0], pa.int32()), _coded([0, 1, 7], pa.int32())
    table = pa.table({"k": pa.chunked_array([good, bad])})
    with pytest.raises((TypeError, ValueError), match="'k': the code of row 2 is outside"):
        DataFrame.from_arrow(table)
    assert DataFrame.from_arrow(table.slice(0, 5))["k"].to_list() == ["a", "b", "a", "a", "b"]


def test_a_bad_code_in_a_nested_column_names_the_field():
    bad = _coded([0, 5], pa.int32())
    struct = pa.StructArray.from_arrays([bad], ["f"])
    with pytest.raises((TypeError, ValueError), match="column 's' field 'f': the code of row 1"):
        DataFrame.from_arrow(pa.table({"s": struct}))
    rows = pa.ListArray.from_arrays(pa.array([0, 1, 2], pa.int32()), bad)
    with pytest.raises((TypeError, ValueError), match="column 'l': the code of row 1"):
        DataFrame.from_arrow(pa.table({"l": rows}))


def test_a_code_under_a_null_struct_or_list_row_is_null():
    kind = pa.dictionary(pa.int32(), pa.string())
    column = pa.array([None, None], pa.struct([("f", kind)]))
    assert DataFrame.from_arrow(pa.table({"s": column}))["s"].to_list() == [None, None]
    pairs = pa.array([None, None], pa.list_(kind, 2))
    assert DataFrame.from_arrow(pa.table({"l": pairs}))["l"].to_list() == [None, None]

    bad = _coded([0, 5, 1], pa.int32())
    hidden = pa.StructArray.from_arrays([bad], ["f"], mask=pa.array([False, True, False]))
    frame = DataFrame.from_arrow(pa.table({"s": hidden}))
    assert frame["s"].to_list() == [{"f": "a"}, None, {"f": "b"}]
    assert frame["s"].child(0).to_list() == ["a", None, "b"]
