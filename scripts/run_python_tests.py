#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the Python tests: all but the serial ones in parallel, then the serial ones alone.

Every argument but ``--mixed`` goes to pytest. With ``--mixed`` one run holds all tests,
so a test that disturbs the next one still shows. The exit code is the first bad one, and
a step that finds no test fails. ``-m`` is refused, as it would replace the split.

The parallel run has a worker for each core, up to ``DFTRACER_UTILS_TEST_WORKERS`` (4).
"""

from __future__ import annotations

import os
import subprocess
import sys

WORKERS = os.environ.get("DFTRACER_UTILS_TEST_WORKERS") or "4"
PARALLEL = ["-n", "auto", "--maxprocesses", WORKERS, "--dist", "loadfile"]
SPLIT = [["-m", "not serial", *PARALLEL], ["-m", "serial", "-n", "0"]]


def main(args: list[str]) -> int:
    if any(arg.startswith("-m") for arg in args):
        sys.exit("run_python_tests.py: -m would replace the split; call pytest for it")
    # pytest-xdist takes 0 as no limit.
    if not WORKERS.isdecimal() or int(WORKERS) < 1:
        sys.exit(f"DFTRACER_UTILS_TEST_WORKERS must be 1 or more, not {WORKERS!r}")
    mixed = "--mixed" in args
    rest = [arg for arg in args if arg != "--mixed"]
    codes = [
        subprocess.run([sys.executable, "-m", "pytest", *step, *rest], check=False).returncode
        for step in ([PARALLEL] if mixed else SPLIT)
    ]
    return next((code for code in codes if code), 0)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
