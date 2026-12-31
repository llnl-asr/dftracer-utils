# SPDX-License-Identifier: MIT
"""A collect with a memory budget below its size spills later parts to a mapped,
unlinked file in DFTRACER_UTILS_SPILL_DIR and returns the unbudgeted values."""

import os
import subprocess
import sys
import textwrap

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402
from dftracer.utils import dftracer_utils_ext as _ext  # noqa: E402

pytestmark = pytest.mark.skipif(
    not hasattr(_ext, "LazyFrame"), reason="extension built without Arrow support"
)

N = 3000
MORSEL = 100


def _frame():
    return DataFrame.from_arrow(
        pa.table(
            {
                "i": pa.array([None if i % 5 == 2 else i * 37 - 100 for i in range(N)], pa.int64()),
                "f": pa.array([i * 1.5 for i in range(N)], pa.float64()),
                "b": pa.array([i % 3 != 1 for i in range(N)], pa.bool_()),
                "s": pa.array([None if i % 7 == 3 else "name-%d" % (i % 11) for i in range(N)]),
            }
        )
    )


def test_budgeted_collect_equals_unbudgeted(tmp_path, monkeypatch):
    monkeypatch.setenv("DFTRACER_UTILS_SPILL_DIR", str(tmp_path))
    df = _frame()
    want = df.lazy().collect(MORSEL).to_arrow().to_pydict()
    got = df.lazy().memory_budget(1).collect(MORSEL)
    assert got.to_arrow().to_pydict() == want
    assert list(tmp_path.iterdir()) == []


def test_spill_dir_is_honored(tmp_path, monkeypatch):
    blocker = tmp_path / "file"
    blocker.write_text("x")
    bad = os.path.join(str(blocker), "sub")
    monkeypatch.setenv("DFTRACER_UTILS_SPILL_DIR", bad)
    with pytest.raises(Exception) as err:
        _frame().lazy().memory_budget(1).collect(MORSEL)
    assert bad in str(err.value)
    assert "DFTRACER_UTILS_SPILL_DIR" in str(err.value)


STEPS = {
    "collect": lambda lf: lf,
    "sort": lambda lf: lf.sort("i"),
    "group_by": lambda lf: lf.group_by("i").agg({"f": "sum"}),
    "unique": lambda lf: lf.unique(subset=["f"]),
}


@pytest.mark.parametrize("step", STEPS)
def test_a_failed_spill_write_tells_the_cause_and_the_way_out(step, tmp_path, monkeypatch):
    resource = pytest.importorskip("resource", reason="sets a limit on the size of a file")
    monkeypatch.setenv("DFTRACER_UTILS_SPILL_DIR", str(tmp_path))
    plan = STEPS[step](_frame().lazy().memory_budget(1))
    # No file grows past the limit, as on a disk with no room. Python ignores SIGXFSZ.
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    try:
        resource.setrlimit(resource.RLIMIT_FSIZE, (64, hard))
        with pytest.raises(_ext.DFTUtilsIOError) as err:
            plan.collect(MORSEL)
    finally:
        resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))
    text = str(err.value)
    assert "File too large" in text
    assert str(tmp_path) in text
    assert "DFTRACER_UTILS_SPILL_DIR" in text
    assert list(tmp_path.iterdir()) == []
    assert plan.collect(MORSEL).num_rows > 0


@pytest.mark.parametrize("step", STEPS)
def test_the_budget_of_the_process_is_the_budget_of_each_plan(step, tmp_path):
    blocker = tmp_path / "file"
    blocker.write_text("x")
    bad = str(blocker / "sub")
    script = textwrap.dedent(
        """
        import sys
        import pyarrow as pa
        from dftracer.utils import DataFrame

        n = 200_000
        frame = DataFrame.from_arrow(
            pa.table({"i": [(x * 7919) % n for x in range(n)], "f": [x * 1.5 for x in range(n)]})
        ).lazy()
        plan = {
            "collect": lambda lf: lf,
            "sort": lambda lf: lf.sort("i"),
            "group_by": lambda lf: lf.group_by("i").agg({"f": "sum"}),
            "unique": lambda lf: lf.unique(subset=["f"]),
        }[sys.argv[1]](frame)
        try:
            print("rows", plan.collect(10_000).num_rows)
        except Exception as e:
            print(type(e).__name__, e)
        """
    )

    base = {k: v for k, v in os.environ.items() if k != "DFTRACER_UTILS_MEM_BUDGET"}
    base["DFTRACER_UTILS_SPILL_DIR"] = bad

    def run(**env):
        return subprocess.run(
            [sys.executable, "-I", "-c", script, step],
            capture_output=True,
            text=True,
            env=base | env,
            check=True,
        ).stdout

    assert run() == "rows 200000\n"
    # The plan goes past 1 MiB, so it needs the directory that cannot be made.
    said = run(DFTRACER_UTILS_MEM_BUDGET="1MiB")
    assert bad in said
    assert "DFTRACER_UTILS_SPILL_DIR" in said


def test_a_plan_with_no_limit_keeps_the_plans_inside_it_in_memory(tmp_path):
    blocker = tmp_path / "file"
    blocker.write_text("x")
    script = textwrap.dedent(
        """
        import pyarrow as pa
        from dftracer.utils import DataFrame

        n = 200_000
        frame = DataFrame.from_arrow(pa.table({"i": [(x * 7919) % n for x in range(n)]})).lazy()
        plan = frame.concat(frame.sort("i")).memory_budget(2**64 - 1)
        print("rows", plan.collect().num_rows)
        """
    )
    env = dict(
        os.environ,
        DFTRACER_UTILS_SPILL_DIR=str(blocker / "sub"),
        DFTRACER_UTILS_MEM_BUDGET="1MiB",
    )
    done = subprocess.run(
        [sys.executable, "-I", "-c", script], capture_output=True, text=True, env=env, check=False
    )
    assert done.stdout == "rows 400000\n", done.stderr[-2000:]


@pytest.mark.parametrize("step", ["join", "group_by"])
def test_the_budget_of_the_process_is_the_budget_of_a_frame_in_memory(step, tmp_path):
    good = tmp_path / "spill"
    good.mkdir()
    blocker = tmp_path / "file"
    blocker.write_text("x")
    script = textwrap.dedent(
        """
        import hashlib
        import sys
        import pyarrow as pa
        from dftracer.utils import DataFrame

        def frame(n, keys):
            k = [(x * 7919) % keys for x in range(n)]
            return DataFrame.from_arrow(
                pa.table({"i": k, "s": ["name-%d" % x for x in k], "f": [x * 1.5 for x in range(n)]})
            )

        try:
            if sys.argv[1] == "join":
                out = frame(6_000, 300).join(frame(6_000, 300), on="i")
            else:
                out = frame(30_000, 30_000).group_by("s").agg({"f": "sum", "i": "median"})
            print(out.num_rows, hashlib.sha256(repr(out.to_arrow().to_pydict()).encode()).hexdigest())
        except Exception as e:
            print(type(e).__name__, e)
        """
    )

    base = {k: v for k, v in os.environ.items() if k != "DFTRACER_UTILS_MEM_BUDGET"}

    def run(spill_dir, **env):
        return subprocess.run(
            [sys.executable, "-I", "-c", script, step],
            capture_output=True,
            text=True,
            env=base | {"DFTRACER_UTILS_SPILL_DIR": str(spill_dir)} | env,
            check=True,
        ).stdout

    bad = blocker / "sub"
    want = run(bad)
    assert want.split()[0] == {"join": "120000", "group_by": "30000"}[step]
    # Past 1 MiB the op needs the directory that cannot be made.
    assert str(bad) in run(bad, DFTRACER_UTILS_MEM_BUDGET="1MiB")
    assert run(good, DFTRACER_UTILS_MEM_BUDGET="1MiB") == want
    assert list(good.iterdir()) == []
