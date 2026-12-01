# SPDX-License-Identifier: MIT
"""Long key columns of a short integer range or of short text get their ids
without a hash of each row. drop_duplicates, unique, nunique and the group
transforms must still give what pandas gives: first-seen order, a null as one
value, the index labels of the kept rows."""

import random

import pytest

pd = pytest.importorskip("pandas")
pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402

ROWS = 300_000  # past the row count the fast ids start at


@pytest.fixture(scope="module")
def frames():
    rng = random.Random(5)
    small = [rng.randrange(-40, 25) for _ in range(ROWS)]
    big = [rng.choice([-(1 << 62), 1 << 62, 0]) for _ in range(ROWS)]  # a wide range
    text = [None if i % 53 == 7 else f"k{rng.randrange(300)}" for i in range(ROWS)]
    longs = [f"a_text_longer_than_sixteen_bytes_{rng.randrange(50)}" for _ in range(ROWS)]
    nulls = [None if i % 31 == 0 else rng.randrange(8) for i in range(ROWS)]
    pdf = pd.DataFrame({"small": small, "big": big, "text": text, "longs": longs, "nulls": nulls})
    table = pa.table(
        {
            "small": pa.array(small, pa.int16()),
            "big": pa.array(big, pa.int64()),
            "text": pa.array(text, pa.string()),
            "longs": pa.array(longs, pa.string()),
            "nulls": pa.array(nulls, pa.int32()),
        }
    )
    return pdf, DataFrame.from_arrow(table)


@pytest.mark.parametrize(
    "subset",
    [
        ["small"],
        ["big"],
        ["text"],
        ["longs"],
        ["nulls"],
        ["small", "text"],
        ["text", "nulls", "small"],
        ["longs", "big"],
    ],
)
def test_drop_duplicates_keeps_the_first_rows_and_their_labels(frames, subset):
    pdf, ours = frames
    got = ours.drop_duplicates(subset)
    want = pdf.drop_duplicates(subset)
    assert got.index.to_list() == want.index.tolist()
    for c in subset:
        assert got[c].to_list() == [None if pd.isna(x) else x for x in want[c].tolist()]


@pytest.mark.parametrize("name", ["small", "big", "text", "longs", "nulls"])
def test_unique_and_nunique_of_a_long_column(frames, name):
    pdf, ours = frames
    seen = list(dict.fromkeys(None if pd.isna(x) else x for x in pdf[name].tolist()))
    assert ours[name].nunique() == len([x for x in seen if x is not None])
    assert ours[name].unique(maintain_order=True).to_list() == seen


def test_group_cumcount_over_a_short_range_key(frames):
    pdf, ours = frames
    got = ours.groupby("small")["big"].cumcount().to_list()
    assert got == pdf.groupby("small")["big"].cumcount().tolist()


@pytest.mark.parametrize("tail", [5, -50_000_000, 2_000_000_000, None])
def test_an_extreme_key_in_the_last_rows_keeps_its_own_group(tail):
    # The range scan must read the rows past the last whole block of rows.
    n = 140_000
    xs = [0] * (n - 1) + [tail]
    xs[1] = None
    frame = DataFrame.from_arrow(pa.table({"k": pa.array(xs, pa.int64()), "v": list(range(n))}))
    seen = list(dict.fromkeys(xs))
    assert frame["k"].unique(maintain_order=True).to_list() == seen
    assert frame["k"].nunique() == len([x for x in seen if x is not None])
    got = frame.groupby("k")["v"].median()
    want = pd.DataFrame({"k": xs, "v": list(range(n))}).groupby("k")["v"].median()
    assert got.to_list() == want.tolist()


def test_a_sorted_key_of_many_values():
    n = 140_000
    xs = [i // 2 for i in range(n)]
    frame = DataFrame.from_dict({"k": xs})
    assert frame["k"].nunique() == n // 2
    assert len(frame.drop_duplicates("k")) == n // 2


def test_an_empty_subset_is_an_error():
    frame = DataFrame.from_dict({"a": [1, 1, 2]})
    with pytest.raises(ValueError):
        frame.drop_duplicates([])
    with pytest.raises(ValueError):
        pd.DataFrame({"a": [1, 1, 2]}).drop_duplicates([])
