# SPDX-License-Identifier: MIT
"""A join refuses fixed-width binary keys of two widths, which would read the
right keys at the left stride."""

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402


def test_a_join_on_fixed_width_keys_of_other_widths_is_refused():
    left = DataFrame.from_arrow(pa.table({"k": pa.array([b"a" * 8], pa.binary(8)), "v": [1]}))
    right = DataFrame.from_arrow(pa.table({"k": pa.array([b"a" * 4], pa.binary(4)), "w": [2]}))
    with pytest.raises(Exception):
        left.join(right, on="k")


def test_a_join_on_int_keys_of_two_widths_names_the_types():
    left = DataFrame.from_arrow(pa.table({"k": pa.array([1], pa.int32()), "v": [1]}))
    right = DataFrame.from_arrow(pa.table({"k": pa.array([1], pa.int64()), "w": [2]}))
    with pytest.raises(Exception, match="on the left but") as err:
        left.join(right, on="k")
    assert "bytes wide" not in str(err.value)
