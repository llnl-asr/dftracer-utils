# SPDX-License-Identifier: MIT
"""scripts/ci/local/run.py: the jobs it runs are those of CI, and `short` picks by the change."""

import os
import re
import shutil
import subprocess
import sys

import pytest

from .ci_scripts import FOLDER, load

pytest.importorskip("fcntl", reason="run.py works only on a Unix host")
run = load("local/run")
JOBS = run.read_jobs()
LINUX_TESTS = FOLDER.parents[1] / ".github" / "workflows" / "linux-tests.yml"


def names(*groups):
    return {name for name, job in JOBS.items() if set(groups) & set(job.groups)}


def of_ci():
    """Each command of a job script that a full CI run starts on Linux x86."""
    found = set()
    for block in re.split(r"\n(?=  [\w-]+:\n)", LINUX_TESTS.read_text().split("\njobs:\n")[1]):

        def value(key, default="", block=block):
            match = re.search(rf"^      {key}: (.*)$", block, re.M)
            return match[1].strip("'") if match else default

        if "/test.yml" in block and "arm" not in value("os") and value("coverage") != "true":
            for suite in re.findall(r"\w+", value("suites", "cpp")):
                option = {"cpp": "clang-mpi", "python": "mixed"}[suite]
                extra = f" {option}" if value(option) == "true" else ""
                found.add((value("os"), f"test.sh {{}} {suite}{extra}"))
        elif "/sanitizers.yml" in block:
            shards = re.findall(r"\d+", value("shards"))
            tests = "all" if value("all") == "true" else "risky"
            for shard in shards:
                preset = value("preset", "asan-ubsan")
                command = f"sanitizer.sh {{}} {preset} {tests} {shard} {len(shards)}"
                found.add(("ubuntu-24.04", command))
        elif "/ubsan.yml" in block:
            found.add(("ubuntu-24.04", "sanitizer.sh {} ubsan"))
        elif "single_library.sh" in block:
            found.add(("ubuntu-22.04", "single_library.sh {}"))
    return found


def test_a_full_run_has_the_jobs_of_ci():
    ours = {
        (JOBS[name].system, JOBS[name].command.removeprefix("scripts/ci/jobs/"))
        for name in names("full")
        if "/jobs/" in JOBS[name].command and JOBS[name].python == "3.12"
    }
    assert ours == of_ci() | {("ubuntu-24.04", "wasm.sh {}")}


@pytest.mark.parametrize(
    ("changed", "groups"),
    [
        ("docs/source/index.rst", ["always"]),
        ("src/dftracer/utils/duql/lexer.cpp", ["always"]),
        ("python/dftracer/utils/__init__.py", ["always", "python"]),
        ("src/dftracer/utils/dataframe/series.cpp", ["always", "python"]),
        (
            "src/dftracer/utils/dataframe/ops/sort_spill.cpp",
            ["always", "python", "risky", "timing"],
        ),
        ("include/dftracer/utils/coro/task.h", ["always", "risky", "timing"]),
        ("tests/store/test_concurrent.cpp", ["always", "risky", "timing"]),
        ("tests/testing_utilities.cpp", ["always", "risky", "timing"]),
        ("cmake/modules/Dependencies.cmake", ["always", "risky", "timing", "wasm"]),
        ("src/dftracer/utils/memory/heap.cpp", ["always", "risky", "timing", "wasm"]),
        ("scripts/run_python_tests.py", ["always", "python"]),
        ("scripts/ci/jobs/sanitizer.sh", ["always", "risky", "timing"]),
        ("scripts/ci/jobs/common.sh", ["always", "risky", "timing", "wasm"]),
        (".github/workflows/sanitizers.yml", ["always", "risky", "timing"]),
        (".github/workflows/wasm.yml", ["always", "wasm"]),
    ],
)
def test_short_runs_what_the_change_needs(changed, groups):
    assert set(run.short_jobs([changed], JOBS)) == names(*groups)


def test_the_summary_names_the_counts_and_the_red_tests(tmp_path):
    log = tmp_path / "job.log"
    log.write_text(
        "97% tests passed, 1 tests failed out of 33\n"
        "The following tests FAILED:\n"
        "\t 12 - coro/test_monitor (Timeout)\n"
        "\t 13 - memory/test_heap (Subprocess killed)\n"
        "\t 14 - store/test_big (Skipped)\n"
        "FAILED tests/python/test_x.py::test_y - assert 1 == 2\n"
        "ERROR tests/python/test_z.py - ImportError\n"
        "==== 1 failed, 20 passed, 3 skipped, 1 error in 4.20s ====\n"
    )
    assert run.summarize(log) == (
        "97% tests passed, 1 tests failed out of 33; 1 failed, 20 passed, 3 skipped, 1 error; "
        "red: coro/test_monitor; red: memory/test_heap; red: tests/python/test_x.py::test_y; "
        "red: tests/python/test_z.py"
    )


def test_a_full_disk_stops_the_first_machine_and_holds_the_next(tmp_path, monkeypatch):
    monkeypatch.setattr(run, "free_disk_gb", lambda _: 35)
    monkeypatch.setattr(run, "machines", list)
    monkeypatch.setattr(run, "host_memory_gb", lambda: 100)
    monkeypatch.setattr(run.os, "cpu_count", lambda: 32)
    monkeypatch.setattr(run, "SPARE_DISK_GB", 1)
    assert run.room_for(tmp_path, 33)
    with pytest.raises(RuntimeError, match="needs 36 GB of free disk .* the host has 35 GB"):
        run.room_for(tmp_path, 35)
    monkeypatch.setattr(run, "machines", lambda: [{"config": {"user.dftu.disk": "5"}}])
    assert run.room_for(tmp_path, 28)
    assert not run.room_for(tmp_path, 30)


def test_disk_that_the_storage_once_held_is_free_again(tmp_path, monkeypatch):
    gb = 1 << 30
    used, settings = [50 * gb], {}

    def lxc(what, *args):
        if what == "query":
            return run.json.dumps({"space": {"total": 200 * gb, "used": used[0]}})
        if args[0] == "set":
            key, _, value = args[2].partition("=")
            settings[key] = value
        return settings.get(args[2], "")

    monkeypatch.setattr(run, "lxc", lxc)
    usage = run.shutil.disk_usage(tmp_path)._replace(free=30 * gb)
    monkeypatch.setattr(run.shutil, "disk_usage", lambda _: usage)
    assert run.free_disk_gb(tmp_path) == 30
    used[0] = 20 * gb
    assert run.free_disk_gb(tmp_path) == 60
    used[0] = 190 * gb
    assert run.free_disk_gb(tmp_path) == 10


def test_machines_share_no_core_and_tests_keep_their_own(monkeypatch):
    """A host of 32 processors, 2 per core, with room for 3 machines."""
    found, limits = [], {}
    monkeypatch.setattr(run, "host_cores", lambda: [[n, n + 16] for n in range(16)])
    monkeypatch.setattr(run, "host_memory_gb", lambda: 96)
    monkeypatch.setattr(run.os, "cpu_count", lambda: 32)
    monkeypatch.setattr(run, "machines", lambda: found)
    for number in range(3):
        cpus = run.own_processors()
        assert len(run.processors(cpus)) == 10
        found.append({"name": f"m{number}", "config": {"limits.cpu": cpus}})
    used = [n for machine in found for n in run.processors(machine["config"]["limits.cpu"])]
    assert len(used) == len(set(used))

    def lxc(what, verb, name, *values):
        if verb == "get":
            return found[1]["config"]["limits.cpu"] + "\n"
        limits.update(value.split("=") for value in values)
        return ""

    monkeypatch.setattr(run, "lxc", lxc)
    run.start_tests("m1")
    assert limits["limits.cpu"] == "5,21,6,22"
    assert limits["limits.memory"] == "16GiB"


def test_without_the_cores_of_the_host_a_machine_gets_a_count(monkeypatch):
    monkeypatch.setattr(run, "host_cores", list)
    monkeypatch.setattr(run, "machines", list)
    monkeypatch.setattr(run.os, "cpu_count", lambda: 4)
    assert run.own_processors() == "4"


def test_a_list_of_processors_may_hold_ranges():
    assert run.processors("0-1,48") == [0, 1, 48]


@pytest.mark.skipif(sys.platform != "linux", reason="reads /proc")
def test_only_my_machines_of_ended_runs_are_deleted(monkeypatch):
    mine = run.process(os.getpid())
    pid, start, boot = mine.split(":")
    owners = {
        "live": mine,
        "reused": f"{pid}:1{start}:{boot}",
        "ended": f"999999999:1:{boot}",
        "odd": "",
    }
    found = [{"name": name, "config": {"user.dftu.owner": owners[name]}} for name in owners]
    asked, deleted = [], []
    monkeypatch.setattr(run, "machines", lambda prefix: asked.append(prefix) or found)
    monkeypatch.setattr(run, "lxc", lambda *args, **_: deleted.append(args[-1]))
    run.delete_ended()
    assert deleted == ["reused", "ended"]
    assert asked == [f"dftu-ci-{os.getuid()}-"]


def test_only_old_base_machines_of_these_runs_are_deleted(tmp_path, monkeypatch):
    mine = {"user.dftu.owner": "1:1:x"}
    old, new = f"{run.BASE}ubuntu-22-04-0", f"{run.BASE}ubuntu-22-04-{run.recipe()}"
    found = [
        {"name": old, "config": mine},
        {"name": new, "config": mine},
        {"name": f"{run.BASE}notes", "config": {}},
    ]
    deleted = []
    monkeypatch.setattr(run, "machines", lambda prefix: found)
    monkeypatch.setattr(run, "delete", deleted.append)
    monkeypatch.setattr(run, "delete_ended", lambda: None)
    monkeypatch.setattr(run, "trim_caches", lambda home: None)
    run.clean(tmp_path)
    assert deleted == [old]


def test_a_folder_with_other_files_is_refused(tmp_path):
    bash = ["bash", "-c"]
    ours, other, hidden = tmp_path / "a 'folder", tmp_path / "other", tmp_path / "hidden"
    (other / "runs").mkdir(parents=True)
    (hidden / ".dftu-ci").mkdir(parents=True)
    ours.mkdir()
    run.mark_home(bash, str(ours))
    (ours / "runs").mkdir()
    run.mark_home(bash, str(ours))
    (tmp_path / "link").mkdir()
    (tmp_path / "link" / ".dftu-ci").symlink_to(tmp_path / "target")
    (tmp_path / "text").mkdir()
    (tmp_path / "text" / ".dftu-ci").write_text("mine")
    for folder in (other, hidden, *(tmp_path / name for name in ("missing", "link", "text"))):
        with pytest.raises(SystemExit, match="holds other files"):
            run.mark_home(bash, str(folder))
    assert [file.name for file in other.iterdir()] == ["runs"]
    assert not list((hidden / ".dftu-ci").iterdir())
    assert not (tmp_path / "target").exists()
    assert (tmp_path / "text" / ".dftu-ci").read_text() == "mine"


def test_a_machine_that_stays_is_deleted_by_the_next_run_that_waits(monkeypatch, capsys):
    asked = []

    def lxc(*args, check=True):
        asked.append(args)
        if args[0] in broken:
            raise RuntimeError("the storage is busy")

    monkeypatch.setattr(run, "lxc", lxc)
    monkeypatch.setattr(run, "STOP", run.threading.Event())
    broken = ["delete"]
    run.delete("m1")
    assert not run.STOP.is_set()
    assert "m1 is still there" in capsys.readouterr().out
    assert asked[1] == ("config", "set", "m1", "user.dftu.owner=ended")
    assert run.process("ended") != "ended"
    broken.append("config")
    run.delete("m1")
    assert run.STOP.is_set()


def git(folder, *args):
    command = [
        "git",
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@t",
        "-c",
        "commit.gpgsign=false",
        "-c",
        "tag.gpgsign=false",
    ]
    done = subprocess.run([*command, *args], cwd=folder, check=True, stdout=subprocess.PIPE)
    return done.stdout.decode().strip()


@pytest.mark.skipif(not shutil.which("flock"), reason="needs flock(1) of Linux")
def test_a_commit_goes_to_the_runs_without_the_push_hook(tmp_path, monkeypatch):
    source, there, here = tmp_path / "source", tmp_path / "there", tmp_path / "here"
    for folder in (source, there, here):
        folder.mkdir()
    git(source, "init", "-q")
    git(there, "init", "-q", "--bare", "repo.git")
    monkeypatch.chdir(source)
    commits = []
    for number in range(3):
        git(source, "commit", "-q", "--allow-empty", "-m", str(number))
        commits.append(git(source, "rev-parse", "HEAD"))
    # A new one, one that the repository has as a parent, and a later one.
    for commit in (commits[1], commits[0], commits[2], commits[2]):
        run.send_commit(["bash", "-c"], str(there), commit)
        run.fetch_commit(here / "repo.git", commit)
        for repo in (there / "repo.git", here / "repo.git"):
            assert git(repo, "rev-parse", f"refs/ci/{commit}") == commit
    # Tags that come after the commit, with and without an object of their own.
    git(source, "tag", "v1", commits[1])
    git(source, "tag", "-a", "v2", "-m", "v2", commits[2])
    run.send_commit(["bash", "-c"], str(there), commits[2])
    assert git(there / "repo.git", "describe", commits[2]) == "v2"
    assert git(there / "repo.git", "describe", "--tags", commits[1]) == "v1"
    assert git(source, "for-each-ref", "refs/ci") == ""
    git(there / "repo.git", "fsck", "--full", "--strict")


@pytest.mark.parametrize("words", ["repeat", "shell", "shell windows", "clean now", "short asan-1"])
def test_wrong_arguments_are_named(words, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["run.py", *words.split()])
    with pytest.raises(SystemExit):
        run.main()
    assert words.split()[0] in capsys.readouterr().err
