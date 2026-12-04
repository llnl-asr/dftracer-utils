#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""A sort over two keys where a number key is a filtered column (a view of
the kept rows) gives the rows the sort of the same values gives."""

from dftracer.utils import DataFrame, Series


def test_two_keys_over_filtered_columns() -> None:
    keep = Series([True, False, True, True, True, True, False, True, True])
    k = Series([1.0, 5.0, None, 2.0, float("nan"), 1.0, 2.0, 3.0, 1.0])[keep]
    j = Series(["a", "a", "b", "b", None, "a", "b", "c", "d"])[keep]
    v = Series([1, 2, 3, 4, 5, 6, 7, 8, 9])[keep]
    assert k.encoding == 3
    got = DataFrame.from_dict({"k": k, "j": j, "v": v}).sort_by_multi(["k", "j"])
    plain = DataFrame.from_dict({"k": k.to_list(), "j": j.to_list(), "v": v.to_list()})
    want = plain.sort_by_multi(["k", "j"])
    assert str(got.to_arrow().to_pydict()) == str(want.to_arrow().to_pydict())
