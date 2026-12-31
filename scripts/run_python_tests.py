#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the Python tests: all but the serial ones in parallel, then the serial ones alone.

Every argument but ``--mixed`` and ``--wheel`` goes to pytest. With ``--mixed`` one run holds
all tests, so a test that disturbs the next one still shows. ``--wheel`` keeps only the tests
marked ``wheel``. The exit code is the first bad one, and a step that finds no test fails.
``-m`` is refused, as it would replace the split.

The parallel run has a worker for each processor, up to ``DFTRACER_UTILS_TEST_WORKERS`` (4).
On Linux a free worker takes waiting tests of the others, so the tests of one file can run on
several.
"""

from __future__ import annotations

import os
import subprocess
import sys

WORKERS = os.environ.get("DFTRACER_UTILS_TEST_WORKERS") or "4"
# Fixtures and caches of a file are then held more than once, too much for a Mac with 7 GB.
DIST = "worksteal" if sys.platform == "linux" else "loadfile"
PARALLEL = ["-n", "logical", "--maxprocesses", WORKERS, "--dist", DIST]
SPLIT = [("not serial", PARALLEL), ("serial", ["-n", "0"])]


def main(args: list[str]) -> int:
    if any(arg.startswith("-m") for arg in args):
        sys.exit("run_python_tests.py: -m would replace the split; call pytest for it")
    # pytest-xdist takes 0 as no limit.
    if not WORKERS.isdecimal() or int(WORKERS) < 1:
        sys.exit(f"DFTRACER_UTILS_TEST_WORKERS must be 1 or more, not {WORKERS!r}")
    rest = [arg for arg in args if arg not in ("--mixed", "--wheel")]
    codes = []
    for mark, how in [("", PARALLEL)] if "--mixed" in args else SPLIT:
        marks = [mark] * bool(mark) + ["wheel"] * ("--wheel" in args)
        step = ["-m", " and ".join(marks)] if marks else []
        command = [sys.executable, "-m", "pytest", *step, *how, *rest]
        codes.append(subprocess.run(command, check=False).returncode)
    return next((code for code in codes if code), 0)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
