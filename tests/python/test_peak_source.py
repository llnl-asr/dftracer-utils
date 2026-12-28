# SPDX-License-Identifier: MIT
"""The memory tests read a child's own peak, whatever its parent held before."""

import subprocess
import sys

import pytest

from .common import PEAK_SOURCE

MIB = 1 << 20

_CHILD = """
base = peak()
held = b"x" * (64 << 20)
print(peak() - base)
"""

# This process holds more than the child ever does while it spawns it.
_PARENT = """
import subprocess, sys
held = b"x" * (256 << 20)
print(subprocess.run([sys.executable, "-I", "-c", sys.argv[1]], capture_output=True, text=True, check=True).stdout)
del held
"""


@pytest.mark.serial
@pytest.mark.skipif(sys.platform == "win32", reason="peak memory is read with resource")
def test_a_child_of_a_large_process_sees_its_own_growth():
    done = subprocess.run(
        [sys.executable, "-I", "-c", _PARENT, PEAK_SOURCE + _CHILD],
        capture_output=True,
        text=True,
        check=True,
    )
    assert 60 * MIB < int(done.stdout) < 80 * MIB
