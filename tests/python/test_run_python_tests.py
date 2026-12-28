# SPDX-License-Identifier: MIT
"""scripts/run_python_tests.py: each test runs once, and no failure is lost."""

import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "run_python_tests.py"
pytestmark = pytest.mark.skipif(not SCRIPT.is_file(), reason="not a source checkout")

SUITE = """
import pathlib, pytest
ran = pathlib.Path(__file__).with_name("ran")
def note(name, config):
    with ran.open("a") as f:
        f.write(f"{name} {'worker' if hasattr(config, 'workerinput') else 'alone'}\\n")
def test_other(pytestconfig):
    note("other", pytestconfig)
    assert OTHER
@MARK
def test_serial(pytestconfig):
    note("serial", pytestconfig)
    assert SERIAL
"""


def run(folder, *args, other=True, serial=True, mark="pytest.mark.serial"):
    text = SUITE.replace("OTHER", str(other)).replace("SERIAL", str(serial))
    (folder / "test_suite.py").write_text(text.replace("MARK", mark))
    (folder / "pytest.ini").write_text("[pytest]\nmarkers = serial\n")
    done = subprocess.run(
        [sys.executable, SCRIPT, folder, "-q", "-p", "no:cacheprovider", *args],
        cwd=folder,
        capture_output=True,
        text=True,
    )
    return done.returncode, (folder / "ran").read_text().splitlines(), done.stdout


def test_the_serial_tests_run_after_the_others_and_alone(tmp_path):
    code, ran, _ = run(tmp_path)
    assert (code, ran) == (0, ["other worker", "serial alone"])


def test_a_mixed_run_holds_every_test_once(tmp_path):
    code, ran, _ = run(tmp_path, "--mixed")
    assert (code, sorted(ran)) == (0, ["other worker", "serial worker"])


@pytest.mark.parametrize("bad", ["other", "serial"])
def test_a_failure_in_one_step_stops_no_step_and_fails_the_run(tmp_path, bad):
    code, ran, out = run(tmp_path, **{bad: False})
    assert code == 1
    assert ran == ["other worker", "serial alone"]
    assert f"FAILED test_suite.py::test_{bad}" in out


def test_a_step_with_no_test_fails_the_run(tmp_path):
    code, ran, _ = run(tmp_path, mark="pytest.mark.filterwarnings('ignore')")
    assert (code, len(ran)) == (5, 2)


def test_a_marker_of_the_caller_is_refused(tmp_path):
    done = subprocess.run([sys.executable, SCRIPT, tmp_path, "-m", "x"], capture_output=True)
    assert done.returncode == 1
    assert b"-m would replace the split" in done.stderr


def test_the_environment_sets_the_most_workers(tmp_path, monkeypatch):
    monkeypatch.setenv("PYTEST_XDIST_AUTO_NUM_WORKERS", "2")
    monkeypatch.setenv("DFTRACER_UTILS_TEST_WORKERS", "1")
    text = (
        "def test_count(pytestconfig):\n    assert pytestconfig.workerinput['workercount'] == 1\n"
    )
    (tmp_path / "test_count.py").write_text(text)
    code, _, out = run(tmp_path, "--mixed")
    assert code == 0, out


@pytest.mark.parametrize("bad", ["0", "-1", "many"])
def test_a_worker_limit_that_is_no_count_is_refused(tmp_path, monkeypatch, bad):
    monkeypatch.setenv("DFTRACER_UTILS_TEST_WORKERS", bad)
    done = subprocess.run([sys.executable, SCRIPT, tmp_path], capture_output=True)
    assert done.returncode == 1
    assert b"DFTRACER_UTILS_TEST_WORKERS must be 1 or more" in done.stderr
