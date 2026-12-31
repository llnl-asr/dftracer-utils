# SPDX-License-Identifier: MIT
"""Pytest configuration for dftracer-utils tests."""

import functools
import gc
import os
import re
import subprocess
import sys
import tempfile

import pytest

# Force an eager default runtime so tests are deterministic (the extension reads
# this when it lazily builds the default runtime). Set before importing the ext.
os.environ.setdefault("DFTRACER_UTILS_ELASTIC", "0")

# A file that uses one of these can give another result on another wheel.
_WHEEL = re.compile(
    r"\b(threading|multiprocessing|concurrent\.futures|atexit|os\.fork|__version__|"
    r"sys\.version_info|platform\.(system|machine)|sys\.platform(?! == .win32))"
)


@functools.cache
def _is_wheel_file(path):
    return _WHEEL.search(path.read_text(encoding="utf-8")) is not None


def pytest_configure(config):
    # Capture is off here, so descriptor 2 is still the real stderr.
    try:
        from dftracer.utils.dftracer_utils_ext import _set_fatal_fd
    except ImportError:
        pass
    else:
        # A pytest-xdist worker on Windows has the null device there.
        _set_fatal_fd(os.dup(sys.stderr.fileno() if sys.platform == "win32" else 2))
    config.addinivalue_line(
        "markers",
        "valgrind: representative case exercising a native path; the Valgrind "
        "run executes only these in files that mark any.",
    )
    config.addinivalue_line(
        "markers",
        "serial: runs while no other test runs, also under pytest-xdist; for a "
        "test that measures peak memory, threads or time.",
    )
    config.addinivalue_line(
        "markers",
        "wheel: runs on every wheel, because the result can depend on the Python, the "
        "platform, the installed files or a library version. A file that uses threads, "
        "fork or such a version gets it by itself.",
    )


def pytest_terminal_summary(terminalreporter):
    env = os.environ
    if env.get("DFTRACER_UTILS_VALGRIND") or env.get("DFTRACER_UTILS_COVERAGE"):
        cases = "fewer, for Valgrind or coverage"
    elif env.get("DFTRACER_UTILS_QUICK_TESTS") == "1":
        cases = "the quick set"
    else:
        cases = "all"
    terminalreporter.write_line("cases: " + cases)


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_protocol(item):
    run_id = getattr(item.config, "workerinput", {}).get("testrunuid")
    # Windows has no fcntl, and there scripts/run_python_tests.py runs the serial tests apart.
    if run_id is None or sys.platform == "win32":
        return (yield)
    import fcntl

    base = os.path.join(tempfile.gettempdir(), f"dftu-pytest-{run_id}")
    with open(base + ".gate", "w") as gate, open(base + ".run", "w") as run:
        # A serial test holds the gate while it waits, so no new test starts.
        fcntl.flock(gate, fcntl.LOCK_EX)
        fcntl.flock(run, fcntl.LOCK_EX if item.get_closest_marker("serial") else fcntl.LOCK_SH)
        fcntl.flock(gate, fcntl.LOCK_UN)
        return (yield)


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(item, call):
    report = yield
    # The text of this error names only the command and the exit code.
    error = call.excinfo.value if call.excinfo else None
    if (
        isinstance(error, subprocess.CalledProcessError | subprocess.TimeoutExpired)
        and error.stderr
    ):
        text = error.stderr
        if isinstance(text, bytes):
            text = text.decode(errors="replace")
        report.sections.append(("Captured stderr of the subprocess", text))
    return report


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config, items):
    for item in items:
        if _is_wheel_file(item.path):
            item.add_marker("wheel")
    if not os.environ.get("DFTRACER_UTILS_VALGRIND"):
        return

    by_file = {}
    for item in items:
        by_file.setdefault(item.nodeid.split("::", 1)[0], []).append(item)

    selected = []
    deselected = []
    for file_items in by_file.values():
        marked = [it for it in file_items if it.get_closest_marker("valgrind")]
        if marked:
            selected.extend(marked)
            deselected.extend(it for it in file_items if it not in marked)
        else:
            selected.extend(file_items)

    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = selected


@pytest.hookimpl(trylast=True)
def pytest_collection_finish():
    # A test that collects garbage would walk every collected test, too.
    gc.collect()
    gc.freeze()


@pytest.hookimpl(trylast=True)
def pytest_sessionfinish():
    gc.unfreeze()
