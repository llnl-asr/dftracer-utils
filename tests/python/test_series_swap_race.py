# SPDX-License-Identifier: MIT
"""Setting a new label swaps the column of a Series while other threads read it.

A call over a long column runs with the GIL released, so it must hold a share of
each column that it reads. The race ends the process, so it runs in a subprocess.
"""

import os
import subprocess
import sys
import textwrap

import pytest

_CODE = textwrap.dedent(
    """
    import sys
    import threading
    import time

    import numpy as np
    import pyarrow as pa
    from dftracer.utils import DataFrame, Series
    from dftracer.utils import dftracer_utils_ext as ext

    ROWS = 200_000
    half = np.arange(ROWS // 2)
    parts = pa.chunked_array([pa.array(half), pa.array(half)])
    codes = pa.array(np.zeros(ROWS, np.int32))
    words = pa.DictionaryArray.from_arrays(codes, pa.array(["ab"]))

    def chunked():
        return DataFrame.from_arrow(pa.table({"a": parts}), rechunk=False)["a"]

    def labelled(first):
        # Each side is short, and the two together are long.
        rows = pa.array(np.arange(first, first + 12_000))
        return Series(rows, index=Series(rows))

    def columns():
        return chunked(), Series(words), labelled(0), labelled(3)

    ints, text, left, right = shared = columns()
    spare = columns()
    ends = Series(pa.array(np.arange(1, ROWS + 1)))
    reads = {
        "item": lambda: (ext.Series.item(ints, 5), ext.Series.item(text, 5)),
        "compare": lambda: ints == ints,
        "add": lambda: left + right,
        "shift": lambda: ints.shift(3),
        "retype": lambda: ext._series_retype(ints, 21, 2, ""),
        "to_list": lambda: ints.to_list(),
        "list_of": lambda: ext._series_list_of(ints, ends),
        "nulls_like": lambda: text._nulls_like(ROWS),
        "slice": lambda: ext.Series.slice(ints, 1, ROWS - 2),
    }
    stop = False
    errors = []

    def reader(read):
        try:
            while not stop:
                read()
        except BaseException as exc:
            errors.append(repr(exc))

    threads = [threading.Thread(target=reader, args=(reads[n],)) for n in sys.argv[1:]]
    for t in threads:
        t.start()
    until = time.monotonic() + 1.5
    while time.monotonic() < until:
        for column, other in zip(shared, spare):
            column._replace(other)
    stop = True
    for t in threads:
        t.join()
    print(errors or "ok")
    """
)


@pytest.mark.parametrize(
    "reads",
    [
        ("item", "compare"),
        ("add",),
        ("shift", "slice"),
        ("retype", "list_of"),
        ("to_list", "nulls_like"),
    ],
)
def test_a_column_is_swapped_while_other_threads_read_it(reads):
    pytest.importorskip("pyarrow")
    # The debug heap overwrites what is freed, so a read of a freed column fails.
    env = dict(os.environ, DFTRACER_UTILS_MEMORY_DEBUG="1")
    out = subprocess.run(
        [sys.executable, "-I", "-c", _CODE, *reads],
        capture_output=True,
        text=True,
        timeout=300,
        env=env,
    )
    assert out.returncode == 0 and "ok" in out.stdout, (
        out.returncode,
        out.stdout[-500:],
        out.stderr[-800:],
    )
