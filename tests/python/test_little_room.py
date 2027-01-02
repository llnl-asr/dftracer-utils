# SPDX-License-Identifier: MIT
"""An operation on rows in memory under a hard limit that is too small for it.

It gives a MemoryError that names it, not the end of the process, and with
enough room the rows that it gives with no limit.
"""

import os
import subprocess
import sys

import pytest

from .common import cap_like_12

_SCRIPT = """
import hashlib, sys
import numpy as np
import pyarrow as pa
from dftracer.utils import DataFrame
def digest(r):
    if isinstance(r, (bytes, int)):
        return repr(r)
    t = r.to_arrow()
    t = t.combine_chunks() if hasattr(t, "combine_chunks") else t
    return repr((len(t), t.slice(0, 50).to_pylist(), t.slice(max(0, len(t) - 50)).to_pylist()))
n = 400_000
at = np.arange(n, dtype=np.int64) * 7919 % n
text = [f"a value of the text {i}" for i in at.tolist()]
v = pa.array(at, mask=np.arange(n) % 31 == 5)
step = "import"
try:
    f = DataFrame.from_arrow(pa.table({"id": at, "k": at // 2, "v": v, "u": text}))
    step = "call"
    result = eval(sys.argv[1])
    step = "export"
    print("OK", hashlib.sha256(digest(result).encode()).hexdigest())
except MemoryError as e:
    print("MemoryError", step, e)
"""

# The call and the name in its error.
_OPS = {
    "take": ("f.take(at[::-1].tolist())", "take"),
    "filter": ("f.filter(f['k'] > 10)", "filter"),
    "reverse": ("f.reverse()", "reverse"),
    "drop_nulls": ("f.drop_nulls()", "drop_nulls"),
    "concat": ("f.concat(f, f)", "concat"),
    "unique": ("f.unique(['u'])", "unique"),
    "is_duplicated": ("f.select('k', 'u').is_duplicated()", "is_duplicated"),
    "melt": ("f.melt(['id'], ['k', 'v'])", "unpivot"),
    "to_bytes": ("len(f.take(at.tolist()).to_bytes())", "to_bytes"),
    "to_ipc": ("len(f.to_ipc())", "ipc"),
    "series unique": ("f['u'].unique()", "unique"),
    "series n_unique": ("f['v'].n_unique()", "n_unique"),
    "series mode": ("f['k'].mode()", "mode"),
    "series value_counts": ("f['u'].value_counts()", "value_counts"),
    "series sort": ("f['u'].sort()", "sort"),
    "series argsort": ("f['v'].argsort()", "argsort"),
    "series rank": ("f['v'].rank()", "rank"),
    "series reverse": ("f['u'].reverse()", "reverse"),
    "series sample": ("f['u'].sample(350_000, 3)", "sample"),
    "series is_duplicated": ("f['u'].is_duplicated()", "is_duplicated"),
    "series dictionary_encode": ("f['u'].dictionary_encode()", "dictionary_encode"),
}


def _run(call, mib):
    env = dict(os.environ, DFTRACER_UTILS_THREADS="2")
    env.pop("DFTRACER_UTILS_MEM_HARD_LIMIT", None)
    if mib:
        cap = max(mib << 20, cap_like_12(mib << 20, 2))
        env["DFTRACER_UTILS_MEM_HARD_LIMIT"] = str(cap)
    done = subprocess.run(
        [sys.executable, "-I", "-c", _SCRIPT, call],
        capture_output=True,
        text=True,
        timeout=600,
        env=env,
    )
    assert done.returncode == 0, (mib, done.stderr[-2000:])
    return done.stdout.strip().splitlines()[-1]


@pytest.mark.parametrize("name", sorted(_OPS))
def test_little_room_gives_a_memory_error_that_names_the_operation(name):
    pytest.importorskip("pyarrow")
    call, op = _OPS[name]
    want = _run(call, 0)
    assert want.startswith("OK"), want
    refused = []
    for mib in (16, 20, 24, 26, 28, 34, 48, 512):
        last = _run(call, mib)
        if last != want:
            assert last.startswith("MemoryError"), (mib, last)
            refused.append(last)
    # A call that takes little, such as a filter, may leave it to the export.
    calls = [text for text in refused if text.startswith("MemoryError call")]
    assert refused
    assert not calls or any(op in text for text in calls), refused
    assert last == want
