# SPDX-License-Identifier: MIT
"""Key paths that split a long column into parallel runs give the same
answer as a plain row loop: first-seen order, nulls and every row."""

import random

import pytest

from dftracer.utils import DataFrame, Series

ROWS = 300_000  # more than one parallel run of rows


def text_keys() -> list:
    rng = random.Random(7)
    names = [f"name_{i}" for i in range(5000)]
    return [None if rng.random() < 0.01 else rng.choice(names) for _ in range(ROWS)]


def test_long_text_column_counts_and_orders_like_a_row_loop():
    xs = text_keys()
    s = Series.from_list(xs)
    seen = list(dict.fromkeys(xs))
    assert s.nunique() == len(seen) - 1  # nunique leaves the null out
    assert s.drop_duplicates().to_list() == seen


@pytest.mark.valgrind
def test_per_key_cumsum_over_a_long_unsorted_int_key():
    rng = random.Random(11)
    pid = [rng.randrange(3000) for _ in range(ROWS)]
    dur = [rng.randrange(100) for _ in range(ROWS)]
    got = DataFrame.from_dict({"pid": pid, "dur": dur}).groupby("pid")["dur"].cumsum()
    run: dict[int, int] = {}
    want = []
    for p, d in zip(pid, dur):
        run[p] = run.get(p, 0) + d
        want.append(run[p])
    assert got.to_list() == want


@pytest.mark.valgrind
def test_take_reads_a_one_shot_iterator_once():
    f = DataFrame.from_dict({"a": [10, 20, 30, 40]})
    assert f.take(iter([2, 0, 3])).to_dict()["a"] == [30, 10, 40]


def _transform_frame(kind: str, groups: int, seed: int):
    import numpy as np
    import pandas as pd

    rng = np.random.default_rng(seed)
    n = 400_000  # several chunks of the parallel transform pass
    key = rng.integers(0, groups, n)
    if kind == "float":
        v = rng.normal(size=n)
        v[rng.random(n) < 0.05] = np.nan
        values = pd.Series(v)
    elif kind == "uint":
        values = pd.Series(rng.integers(0, 1000, n).astype(np.uint64))
    else:
        values = pd.Series(rng.integers(-1000, 1000, n), dtype="Int64")
        values[rng.random(n) < 0.05] = pd.NA
    return pd.DataFrame({"k": key, "v": values})


def test_per_key_transforms_over_long_columns_match_pandas():
    import numpy as np
    import pytest

    for kind in ("int", "uint", "float"):
        for groups in (7, 3000):
            pdf = _transform_frame(kind, groups, groups)
            ours = DataFrame.from_pandas(pdf).groupby("k")["v"]
            want = pdf.groupby("k")["v"]
            for op in ("cumsum", "cummax", "cummin", "diff", "ffill"):
                got = np.asarray(getattr(ours, op)().to_list(), dtype=float)
                exp = getattr(want, op)().to_numpy(dtype=float, na_value=np.nan)
                assert got == pytest.approx(exp, nan_ok=True, rel=1e-9, abs=1e-9), (
                    kind,
                    groups,
                    op,
                )


def test_per_key_cumsum_past_int64_is_null_and_comes_back():
    n = 400_000
    big = 2**62
    # Each key sees big, big, -big, -big, ...: the sum 2**63 fits no int64.
    values = [big if i // 3 % 4 < 2 else -big for i in range(n)]
    frame = DataFrame.from_dict({"k": [i % 3 for i in range(n)], "v": values})
    got = frame.groupby("k")["v"].cumsum().to_list()
    assert got == [(big, None, big, 0)[i // 3 % 4] for i in range(n)]


def test_per_key_cumprod_over_a_long_float_column_matches_pandas():
    import numpy as np
    import pandas as pd
    import pytest

    rng = np.random.default_rng(5)
    n = 400_000
    pdf = pd.DataFrame({"k": rng.integers(0, 50, n), "v": 1.0 + 1e-4 * rng.normal(size=n)})
    got = np.asarray(DataFrame.from_pandas(pdf).groupby("k")["v"].cumprod().to_list(), dtype=float)
    assert got == pytest.approx(pdf.groupby("k")["v"].cumprod().to_numpy(), rel=1e-9)


def test_per_key_float_cumprod_and_cumsum_at_the_float_limits():
    n = 400_000
    keys = [0] * n
    zeros = DataFrame.from_dict({"k": keys, "v": [0.0] + [2.0] * (n - 1)})
    assert set(zeros.groupby("k")["v"].cumprod().to_list()) == {0.0}
    # A first chunk that sums to inf and a second that sums to -inf: chunk
    # totals added as carries would give NaN. A sum is infinite only where the
    # exact one is past the largest double, as in the sum of a group.
    vals = [1e308] * 65536 + [-1e308] * 65536 + [0.0] * (n - 131072)
    big = DataFrame.from_dict({"k": keys, "v": vals})
    got = big.groupby("k")["v"].cumsum().to_list()
    counts = [*range(1, 65537), *range(65535, -1, -1), *[0] * (n - 131072)]
    want = [c * 1e308 for c in counts]
    assert all(a == b or abs(a - b) < 1e298 for a, b in zip(got, want, strict=True))
