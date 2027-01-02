# SPDX-License-Identifier: MIT
"""scripts/watch_writes.py: who may run all tests, and the stop of a test that writes too much."""

import os
import signal
import subprocess
import sys
import textwrap
import time

import pytest

from .ci_scripts import FOLDER, load

watch = load("../watch_writes")
SCRIPT = FOLDER.parent / "watch_writes.py"
PRESETS = FOLDER.parents[1] / "CMakePresets.json"
WRITES = """
import os, sys, time
with open(sys.argv[1], "wb") as out:
    for _ in range(int(sys.argv[2])):
        out.write(os.urandom(1 << 20))
        out.flush()
        os.fsync(out.fileno())
time.sleep(float(sys.argv[3]))
"""


@pytest.mark.parametrize(
    ("args", "full"),
    [
        ("--preset tests -j 8", True),
        ("--test-dir build -E slow", True),
        ("--preset tests -LE slow", True),
        ("--preset tests -R coro/", False),
        ("--preset tests -L quick", False),
        ("--preset tests -I 1,,4", False),
        ("--preset tests --rerun-failed", False),
        ("--preset wasm-browser-tests", False),
        ("--preset=wasm-browser-tests", False),
        ("-j 8", True),
    ],
)
def test_a_run_with_no_filter_is_full(args, full):
    assert watch.is_full(args.split(), PRESETS) is full


def test_only_a_mac_outside_ci_refuses_a_full_run(monkeypatch):
    for name in ("CI", "DFTRACER_UTILS_FULL_SUITE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(watch.sys, "platform", "linux")
    assert watch.may_run_all()
    monkeypatch.setattr(watch.sys, "platform", "darwin")
    assert not watch.may_run_all()
    monkeypatch.setenv("DFTRACER_UTILS_FULL_SUITE", "1")
    assert watch.may_run_all()
    monkeypatch.delenv("DFTRACER_UTILS_FULL_SUITE")
    monkeypatch.setenv("CI", "true")
    assert watch.may_run_all()


@pytest.fixture
def counted(tmp_path):
    """A folder on a disk whose writes the system counts."""
    before = watch.bytes_written(os.getpid())
    with open(tmp_path / "x", "wb") as out:
        out.write(os.urandom(1 << 20))
        out.flush()
        os.fsync(out.fileno())
    if watch.bytes_written(os.getpid()) - before < 1 << 19:
        pytest.skip("the system counts no writes to this folder")
    return tmp_path


def start(folder, name, mb, stays):
    """A runner whose one child writes `mb` MB, as `name` below a folder `tests`."""
    script = folder / "tests" / name
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text(WRITES, encoding="utf-8")
    child = [sys.executable, str(script), str(folder / "out"), str(mb), str(stays)]
    runner = f"import subprocess; print(subprocess.run({child!r}).returncode)"
    return subprocess.Popen([sys.executable, "-c", runner], stdout=subprocess.PIPE, text=True)


def wait_for(ready):
    end = time.monotonic() + 120
    while not ready():
        assert time.monotonic() < end
        time.sleep(0.1)


def watched(runner, what, place, limit_gb):
    """Starts the watcher of this runner."""
    env = {**os.environ, "DFTRACER_UTILS_TEST_MAX_WRITE_GB": str(limit_gb)}
    env["CI"] = "true"
    command = [sys.executable, SCRIPT, what, str(runner.pid), str(place)]
    subprocess.run(command, env=env, stdout=subprocess.PIPE, timeout=300, check=True)


@pytest.mark.serial
def test_a_test_over_its_limit_is_stopped(counted):
    runner = start(counted, "store/test_big", 30, 300)
    report = counted / "Writes.txt"
    watched(runner, "ctest", report, limit_gb=0.02)
    code, *said = runner.communicate(timeout=300)[0].split()
    assert code == str(-signal.SIGKILL)
    line = "watch_writes.py stopped store/test_big: it wrote 0.0"
    if sys.platform == "linux":
        assert line in " ".join(said)
    else:
        wait_for(lambda: report.exists() and line in report.read_text(encoding="utf-8"))


@pytest.mark.serial
def test_the_watcher_holds_no_pipe_of_its_starter(tmp_path):
    runner = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(300)"])
    try:
        watched(runner, "ctest", tmp_path / "Writes.txt", limit_gb=20)
        assert runner.poll() is None
    finally:
        runner.kill()
        runner.wait()


@pytest.mark.serial
def test_the_test_of_a_pytest_worker_is_named(counted):
    names = counted / "names"
    names.mkdir()
    runner = start(counted, "worker", 30, 300)
    (names / "run").write_text(str(runner.pid), encoding="ascii")
    (names / str(runner.pid)).write_text("test_a.py::test_b", encoding="utf-8")
    watched(runner, "pytest", names, limit_gb=0.02)
    said = runner.communicate(timeout=300)[0]
    assert runner.returncode == -signal.SIGKILL
    if sys.platform == "linux":
        assert "watch_writes.py stopped test_a.py::test_b: it wrote 0.0" in said
    wait_for(lambda: not names.exists())


GB = 10**9
RUN, TEST, CHILD, GRANDCHILD, OTHER = 10, 11, 12, 13, 14


@pytest.fixture
def looks(tmp_path, monkeypatch):
    """Gives a look at the processes {pid: (parent, bytes written)} of a run on Linux."""
    monkeypatch.setattr(watch.sys, "platform", "linux")
    monkeypatch.setattr(watch, "bytes_written", lambda pid: 0)
    monkeypatch.setattr(watch.os, "kill", lambda pid, signal: pytest.fail(f"kills {pid}"))
    watched = watch.Watch(RUN, tmp_path)

    def look(**named):
        tree = {1: (0, 0), RUN: (1, 0), **{globals()[name]: row for name, row in named.items()}}
        monkeypatch.setattr(
            watch, "processes", lambda: {p: (up, "x") for p, (up, _) in tree.items()}
        )
        monkeypatch.setattr(watch, "bytes_written", lambda pid: tree[pid][1])
        assert watched.look()
        return {name: written / GB for name, written in watched.by_test().items()}

    look.watched = watched
    return look


def test_a_process_outside_the_run_is_left_alone(looks, tmp_path):
    (tmp_path / str(OTHER)).write_text("a worker that ended", encoding="utf-8")
    assert looks(OTHER=(1, 30 * GB)) == {}


def test_writes_of_processes_that_end_together_count_once(looks, tmp_path):
    (tmp_path / str(TEST)).write_text("t", encoding="utf-8")
    alive = {"CHILD": (TEST, 2 * GB), "GRANDCHILD": (CHILD, 11 * GB)}
    assert looks(TEST=(RUN, GB), **alive) == {"t": 14}
    assert looks(TEST=(RUN, 15 * GB)) == {"t": 15}


def test_a_child_that_ends_during_a_look_counts_once(looks, tmp_path):
    (tmp_path / str(TEST)).write_text("t", encoding="utf-8")
    assert looks(TEST=(RUN, 0), CHILD=(TEST, 11 * GB)) == {"t": 11}
    assert looks(TEST=(RUN, 11 * GB), CHILD=(TEST, None)) == {"t": 11}
    assert looks(TEST=(RUN, 11 * GB)) == {"t": 11}


def test_a_child_that_its_parent_waits_for_during_a_look_counts_once(looks, tmp_path, monkeypatch):
    (tmp_path / str(TEST)).write_text("t", encoding="utf-8")
    numbers = {RUN: [0], TEST: [11 * GB], CHILD: [11 * GB, None]}
    looks(TEST=(RUN, 0), CHILD=(TEST, 0))
    monkeypatch.setattr(
        watch,
        "bytes_written",
        lambda pid: numbers[pid].pop(0) if numbers[pid][1:] else numbers[pid][0],
    )
    assert looks.watched.look()
    assert looks.watched.by_run == {(TEST, "t"): 11 * GB}


def test_a_child_that_its_parent_waits_for_later_counts_once(looks, tmp_path):
    (tmp_path / str(TEST)).write_text("t", encoding="utf-8")
    assert looks(TEST=(RUN, 0), CHILD=(TEST, 11 * GB)) == {"t": 11}
    assert looks(TEST=(RUN, 0)) == {"t": 11}
    assert looks(TEST=(RUN, 12 * GB)) == {"t": 12}


def test_a_pid_that_another_process_took_is_not_stopped(looks, tmp_path, monkeypatch):
    (tmp_path / str(TEST)).write_text("t", encoding="utf-8")
    looks(TEST=(RUN, 0))
    trees = [{RUN: (1, "x"), TEST: (RUN, "x")}, {RUN: (1, "x"), TEST: (1, "another")}]
    monkeypatch.setattr(watch, "processes", lambda: trees.pop(0))
    monkeypatch.setattr(watch, "bytes_written", lambda pid: 30 * GB)
    assert looks.watched.look()
    assert not trees


@pytest.mark.parametrize("seen_gone", [True, False])
def test_a_later_test_with_the_pid_of_a_stopped_one_goes_on(
    seen_gone, looks, tmp_path, monkeypatch
):
    killed = []
    monkeypatch.setattr(watch.os, "kill", lambda pid, signal: killed.append(pid))
    (tmp_path / str(TEST)).write_text("t", encoding="utf-8")
    assert looks(TEST=(RUN, 21 * GB)) == {"t": 21}
    assert killed == [TEST]
    if seen_gone:
        assert looks() == {"t": 21}
    assert looks(TEST=(RUN, 0)) == {"t": 21}
    assert killed == [TEST]


def test_the_folder_of_something_else_is_refused(tmp_path, monkeypatch):
    monkeypatch.setattr(watch, "leave", lambda: pytest.fail("starts"))
    (tmp_path / "run").write_text("98", encoding="ascii")
    with pytest.raises(SystemExit):
        watch.main("pytest", "99", str(tmp_path))


@pytest.mark.parametrize(
    "args", [["pytest"], ["--help"], [], ["pytest", "99", "."], ["ctest", "0", "x"]]
)
def test_wrong_arguments_start_nothing(args, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(watch, "leave", lambda: pytest.fail("starts"))
    with pytest.raises(SystemExit):
        watch.main(*args)


def test_writes_of_a_child_count_once(counted, monkeypatch):
    monkeypatch.setattr(watch, "LIMIT_GB", 20)
    code = textwrap.dedent(
        """
        import subprocess, sys, time
        subprocess.run([sys.executable, *sys.argv[1:]])
        time.sleep(300)
        """
    )
    script = counted / "tests" / "test_child"
    script.parent.mkdir()
    script.write_text(WRITES, encoding="utf-8")
    command = [sys.executable, "-c", code, str(script), str(counted / "out"), "20", "1"]
    runner = subprocess.Popen(command)
    try:
        names = counted / "names"
        names.mkdir()
        (names / str(runner.pid)).write_text("test_a.py::test_b", encoding="utf-8")
        looks = watch.Watch(runner.pid, names)
        end = time.monotonic() + 120
        child_was_seen = False
        while time.monotonic() < end:
            looks.look()
            child_was_seen |= len(looks.seen) > 1
            if child_was_seen and len(looks.seen) == 1:
                break
            time.sleep(0.1)
        looks.look()
        (written,) = looks.by_run.values()
        assert 19 << 20 <= written < 30 << 20
    finally:
        runner.kill()
        runner.wait()
