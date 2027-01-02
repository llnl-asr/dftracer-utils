# SPDX-License-Identifier: MIT
"""scripts/ci/local/run.py: the jobs it runs are those of CI, and `short` picks by the change."""

import json
import os
import re
import shutil
import subprocess
import sys
import threading
from types import SimpleNamespace

import pytest

from .ci_scripts import FOLDER, load

run = load("local/run")
lxd = run.lxd
tart = run.tart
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
        ("js/src/worker.ts", ["always", "wasm"]),
        ("src/dftracer/utils/wasm/c_api.cpp", ["always", "wasm"]),
        ("src/dftracer/utils/dstd/browser_storage.cpp", ["always", "wasm"]),
        ("js/test/builder_golden.json", ["always", "python", "wasm"]),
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
        "\u2139 tests 5\n\u2139 suites 0\n\u2139 pass 3\n\u2139 fail 2\n\u2139 cancelled 0\n",
        encoding="utf-8",
    )
    assert run.summarize(log) == (
        "97% tests passed, 1 tests failed out of 33; 1 failed, 20 passed, 3 skipped, 1 error; 2 failed, 3 passed; "
        "red: coro/test_monitor; red: memory/test_heap; red: tests/python/test_x.py::test_y; "
        "red: tests/python/test_z.py"
    )


def test_a_full_disk_stops_the_first_machine_and_holds_the_next(tmp_path, monkeypatch):
    monkeypatch.setattr(lxd, "free_disk_gb", lambda _: 35)
    monkeypatch.setattr(lxd, "machines", list)
    monkeypatch.setattr(lxd, "host_memory_gb", lambda: 100)
    monkeypatch.setattr(lxd.os, "cpu_count", lambda: 32)
    monkeypatch.setattr(lxd, "SPARE_DISK_GB", 1)
    assert lxd.room_gb(tmp_path, 33) == 34
    with pytest.raises(RuntimeError, match="needs 36 GB of free disk .* the host has 35 GB"):
        lxd.room_gb(tmp_path, 35)
    monkeypatch.setattr(lxd, "machines", lambda: [{"config": {"user.dftu.disk": "5"}}])
    assert lxd.room_gb(tmp_path, 30) == 29
    monkeypatch.setattr(lxd.os, "cpu_count", lambda: 1)
    assert lxd.room_gb(tmp_path, 1) == 0


def test_the_run_with_the_fewest_machines_goes_first(tmp_path, monkeypatch):
    running = ["dftu-ci-by-hand", "dftu-ci-x", "dftu-ci-debug-20-copy"]
    monkeypatch.setattr(sys.modules["shared"], "LOCKS", [tmp_path])
    monkeypatch.setattr(lxd, "LOCKS", [tmp_path])
    monkeypatch.setattr(lxd, "machines", lambda: [{"name": n} for n in running])

    def waits(pid, disk_gb):
        monkeypatch.setattr(lxd.os, "getpid", lambda: pid)
        return lxd.waiting(disk_gb)

    (tmp_path / f"{lxd.WAIT}30-1-14").touch()  # its run was killed
    notes = tmp_path / f"{lxd.WAIT}notes.txt"
    notes.touch()
    with waits(10, 40) as first, waits(20, 14) as second:
        assert lxd.is_next(first, 50)
        assert not lxd.is_next(second, 50)
        assert sorted(tmp_path.glob(f"{lxd.WAIT}*")) == [first, second, notes]
        # The first job does not fit, so it holds nobody back.
        assert lxd.is_next(second, 35)
        lxd.os.truncate(first, 1)
        assert lxd.is_next(second, 50)
        lxd.os.truncate(first, 0)
        # Jobs of one run go in any order.
        with waits(10, 14) as third:
            assert lxd.is_next(third, 50)
        running += ["dftu-ci-1000-10-7"]
        assert lxd.is_next(second, 50)
        running += ["dftu-ci-1001-20-8"]
        assert lxd.is_next(first, 50)
    assert [*tmp_path.glob(f"{lxd.WAIT}*")] == [notes]


def test_disk_that_the_storage_once_held_is_free_again(tmp_path, monkeypatch):
    gb = 1 << 30
    used, settings = [50 * gb], {}

    def lxc(what, *args):
        if what == "query":
            return json.dumps({"space": {"total": 200 * gb, "used": used[0]}})
        if args[0] == "set":
            key, _, value = args[2].partition("=")
            settings[key] = value
        return settings.get(args[2], "")

    monkeypatch.setattr(lxd, "lxc", lxc)
    usage = lxd.shutil.disk_usage(tmp_path)._replace(free=30 * gb)
    monkeypatch.setattr(lxd.shutil, "disk_usage", lambda _: usage)
    assert lxd.free_disk_gb(tmp_path) == 30
    used[0] = 20 * gb
    assert lxd.free_disk_gb(tmp_path) == 60
    used[0] = 190 * gb
    assert lxd.free_disk_gb(tmp_path) == 10


def test_machines_share_no_core_and_tests_keep_their_own(monkeypatch):
    """A host of 32 processors, 2 per core, with room for 3 machines."""
    found, limits = [], {}
    monkeypatch.setattr(lxd, "host_cores", lambda: [[n, n + 16] for n in range(16)])
    monkeypatch.setattr(lxd, "host_memory_gb", lambda: 96)
    monkeypatch.setattr(lxd.os, "cpu_count", lambda: 32)
    monkeypatch.setattr(lxd, "machines", lambda: found)
    for number in range(3):
        cpus = lxd.own_processors()
        assert len(lxd.processors(cpus)) == 10
        found.append({"name": f"m{number}", "config": {"limits.cpu": cpus}})
    used = [n for machine in found for n in lxd.processors(machine["config"]["limits.cpu"])]
    assert len(used) == len(set(used))

    def lxc(what, verb, name, *values):
        if verb == "get":
            return found[1]["config"]["limits.cpu"] + "\n"
        limits.update(value.split("=") for value in values)
        return ""

    monkeypatch.setattr(lxd, "lxc", lxc)
    lxd.start_tests("m1")
    assert limits["limits.cpu"] == "5,21,6,22"
    assert limits["limits.memory"] == "16GiB"


def test_without_the_cores_of_the_host_a_machine_gets_a_count(monkeypatch):
    monkeypatch.setattr(lxd, "host_cores", list)
    monkeypatch.setattr(lxd, "machines", list)
    monkeypatch.setattr(lxd.os, "cpu_count", lambda: 4)
    assert lxd.own_processors() == "4"


def test_a_list_of_processors_may_hold_ranges():
    assert lxd.processors("0-1,48") == [0, 1, 48]


@pytest.mark.skipif(sys.platform != "linux", reason="reads /proc")
def test_only_my_machines_of_ended_runs_are_deleted(monkeypatch):
    mine = lxd.process(os.getpid())
    pid, start, boot = mine.split(":")
    owners = {
        "live": mine,
        "reused": f"{pid}:1{start}:{boot}",
        "ended": f"999999999:1:{boot}",
        "odd": "",
    }
    found = [{"name": name, "config": {"user.dftu.owner": owners[name]}} for name in owners]
    asked, deleted = [], []
    monkeypatch.setattr(lxd, "machines", lambda prefix: asked.append(prefix) or found)
    monkeypatch.setattr(lxd, "lxc", lambda *args, **_: deleted.append(args[-1]))
    lxd.delete_ended()
    assert deleted == ["reused", "ended"]
    assert asked == [f"dftu-ci-{os.getuid()}-"]


def test_only_old_base_machines_of_these_runs_are_deleted(tmp_path, monkeypatch):
    mine = {"user.dftu.owner": "1:1:x"}
    old, new = f"{lxd.BASE}ubuntu-22-04-0", f"{lxd.BASE}ubuntu-22-04-{lxd.recipe()}"
    found = [
        {"name": old, "config": mine},
        {"name": new, "config": mine},
        {"name": f"{lxd.BASE}notes", "config": {}},
    ]
    deleted = []
    monkeypatch.setattr(lxd, "machines", lambda prefix: found)
    monkeypatch.setattr(lxd, "delete", deleted.append)
    monkeypatch.setattr(lxd, "begin", lambda home: None)
    lxd.clean(tmp_path)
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

    monkeypatch.setattr(lxd, "lxc", lxc)
    monkeypatch.setattr(lxd, "STOP", threading.Event())
    broken = ["delete"]
    lxd.delete("m1")
    assert not lxd.STOP.is_set()
    assert "m1 is still there" in capsys.readouterr().out
    assert asked[1] == ("config", "set", "m1", "user.dftu.owner=ended")
    assert lxd.process("ended") != "ended"
    monkeypatch.setattr(lxd, "LEFT", set())
    broken.append("config")
    lxd.delete("m1")
    mine = {"user.dftu.owner": "7:1:x"}
    monkeypatch.setattr(lxd, "process", lambda _pid: "7:1:x")
    found = [{"name": name, "config": mine} for name in ("m1", "m2")]
    monkeypatch.setattr(lxd, "machines", lambda _prefix: found)
    assert lxd.ended("m") == ["m1"]
    assert not lxd.STOP.is_set()


def test_a_job_gives_up_when_only_machines_that_stay_hold_the_room(tmp_path, monkeypatch):
    config = {"user.dftu.owner": "ended"}
    stay = [{"name": f"{lxd.PREFIX}{uid}-1-1", "config": config} for uid in (lxd.os.getuid(), "x")]
    others = [{"name": f"{lxd.PREFIX}x-2-2", "config": {}}] * 5
    monkeypatch.setattr(sys.modules["shared"], "LOCKS", [tmp_path])
    monkeypatch.setattr(lxd, "LOCKS", [tmp_path])
    monkeypatch.setattr(lxd, "lxc", lambda *_args, **_options: "")
    monkeypatch.setattr(lxd, "has_free_home", lambda _home: True)
    monkeypatch.setattr(lxd, "room_gb", lambda _home, _disk_gb: 0)
    tries = []

    def machines(prefix=lxd.PREFIX):
        return [m for m in (*stay, *others) if m["name"].startswith(prefix)]

    def wait(seconds):
        tries.append(seconds)
        if others:
            others.pop()

    monkeypatch.setattr(lxd, "machines", machines)
    monkeypatch.setattr(lxd, "STOP", SimpleNamespace(is_set=lambda: False, wait=wait))
    with pytest.raises(RuntimeError, match="no room, and LXD cannot delete [^ ]+ [^ ]+-x-1-1"):
        lxd.claim_machine(tmp_path, ["copy", "base"], 14, 40)
    assert len(tries) == 5 + lxd.MOST_DELETES - 1


def test_only_mac_machines_of_ended_runs_are_deleted(monkeypatch):
    starts = {"10": "aaaaaaaa", "11": "bbbbbbbb"}
    found = [
        "dftu-ci-macos-26-10-aaaaaaaa-5",
        "dftu-ci-ubuntu-22.04-arm-11-aaaaaaaa-6",
        "dftu-ci-macos-26-12-aaaaaaaa-7",
        "dftu-ci-of-another-tool",
    ]
    deleted = []
    monkeypatch.setattr(tart, "names", lambda: found)
    monkeypatch.setattr(tart, "process_start", lambda pid: starts.get(pid, ""))
    monkeypatch.setattr(tart, "delete", deleted.append)
    tart.delete_ended()
    assert deleted == found[1:3]


def test_a_mac_machine_that_does_not_stop_is_an_error(monkeypatch):
    found = [{"Name": "m1", "Running": True}]
    monkeypatch.setattr(tart, "tart", lambda *_, **__: "")
    monkeypatch.setattr(tart, "machines", lambda: found)
    monkeypatch.setattr(tart.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="m1 did not shut down"):
        tart.shut_down("m1")
    found[0]["Running"] = False
    tart.shut_down("m1")


def test_only_old_base_machines_of_the_mac_are_deleted(tmp_path, monkeypatch):
    new = tart.base_name("macos-26")
    old = f"{new[:-12]}0123456789ab"
    deleted = []
    monkeypatch.setattr(sys.modules["shared"], "LOCKS", [tmp_path])
    monkeypatch.setattr(tart, "begin", lambda home: None)
    monkeypatch.setattr(tart, "names", lambda prefix: [old, new, "dftu-base-notes"])
    monkeypatch.setattr(tart, "tart", lambda *args, **_: deleted.append(args))
    tart.clean(tmp_path)
    assert deleted == [("delete", old)]


def test_a_mac_machine_that_stays_ends_the_run(monkeypatch):
    left = ["m1"]
    monkeypatch.setattr(tart, "STOP", threading.Event())
    monkeypatch.setattr(tart, "tart", lambda *_, **__: "")
    monkeypatch.setattr(tart, "names", lambda: left)
    monkeypatch.setattr(tart.time, "sleep", lambda _: left.clear())
    tart.delete("m1")
    assert not tart.STOP.is_set()
    left.append("m1")
    monkeypatch.setattr(tart.time, "sleep", lambda _: None)
    tart.delete("m1")
    assert tart.STOP.is_set()


def test_a_guest_that_does_not_answer_is_given_up(tmp_path, monkeypatch):
    fake = tmp_path / "tart"
    fake.write_text("#!/bin/sh\nexec sleep 30\n")
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:/usr/bin:/bin")
    with pytest.raises(RuntimeError, match="no answer in 0.2 s"):
        tart.tart("exec", "m1", "true", timeout=0.2)
    assert tart.tart("exec", "m1", "true", check=False, timeout=0.2) == ""


@pytest.mark.parametrize(
    ("system", "there", "pushed"),
    [
        (lxd, "jobs", ["local"]),
        (lxd, "jobs local", []),
        (tart, "jobs local", ["jobs", "local"]),
        (tart, "jobs local CI_SKIP_TESTS", []),
    ],
)
def test_an_old_commit_gets_the_scripts_of_the_runner(system, there, pushed, monkeypatch):
    found, got = there.split(), []

    def push(machine, folder, target):
        got.append(folder.name)
        found.append("CI_SKIP_TESTS")

    monkeypatch.setattr(run, "machines", system)
    monkeypatch.setattr(system, "push", push)
    monkeypatch.setattr(
        run,
        "execute",
        lambda m, j, script, *_: not any(f"{word} " in f"{script} " for word in found),
    )
    run.add_runner_files("m1", JOBS["cpp-gcc12"], None, "")
    assert got == pushed


def test_each_left_out_test_of_the_mac_is_there():
    heavy = re.fullmatch(r"\^dataframe/test_\((.*)\)", tart.HEAVY_TESTS)
    for name in heavy[1].split("|"):
        assert list((FOLDER.parents[1] / "tests" / "dataframe").glob(f"test_{name}*.cpp")), name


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


def test_the_results_of_a_pushed_commit_go_to_github(tmp_path, monkeypatch):
    commit = "0123456789abcdef" * 2 + "01234567"
    runs = tmp_path / "runs"
    counts = "100% tests passed, 0 tests failed out of 9"
    secret = "red: /home/me/x.py; red: me@host; red: build-01.internal:; written by the tests: 3 GB on /dev/me"
    results = {
        # The first run ends its last job after the second one.
        "0123456789ab-0101-1": [
            f"asan-1\tred in run\t9 min\t{secret}; red: memory/test_a; red: {'x' * 200}\t100.500",
            "ubsan\tred in run\t7 min\tred: tests/test_b.py::test_c[/home/me]\t300.500",
            "tsan-1\tgreen\t2 min\t\t",
            "tsan-1\tgre",
        ],
        "0123456789ab-0101-2": [
            f"asan-1\tgreen\t8 min\t{counts}\t200.500",
            "ubsan\tgreen\t7 min\t\t200.500",
            "web\tgreen\t1 min\t\t50.500",
        ],
        "0123456789ab-0101-3": [
            "ubsan\tbroken\t0 min\t\t400.000",
            "tsan-1\tstopped\t2 min\t\t400.000",
        ],
        "aaaaaaaaaaaa-0101-4": ["tsan-1\tgreen\t2 min\t\t400.000"],
    }
    for name, rows in results.items():
        (runs / name).mkdir(parents=True)
        (runs / name / "result.tsv").write_text("\n" + "\n\n".join(rows))
    gh = tmp_path / "gh"
    gh.write_text(
        f'#!/bin/sh\nprintf "%s\\n" "$*" >> {tmp_path}/calls\n[ ! -e {tmp_path}/unknown ]\n'
    )
    gh.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    places = [(["bash", "-c"], str(tmp_path))]

    assert run.show(places, commit, JOBS) == 0
    first, *sent = (tmp_path / "calls").read_text().splitlines()
    assert first.endswith(f"/commits/{commit}")
    to = f"api --silent repos/{{owner}}/{{repo}}/statuses/{commit} -f state="
    assert sorted(sent) == [
        f"{to}failure -f context=local/ubsan -f description=red in run after 7 min. "
        "red: tests/test_b.py::test_c",
        f"{to}success -f context=local/asan-1 -f description=green after 8 min (1 red before). {counts}",
    ]
    _, text = run.statuses(results["0123456789ab-0101-1"], JOBS)["asan-1"]
    assert text.startswith("red in run after 9 min. red: memory/test_a; red: xxx")
    assert len(text) == 140
    assert run.public("5 failed, 1 passed, 2 warnings; 3 hosts; 1 passed, 2 disks") == (
        "5 failed, 1 passed, 2 warnings"
    )

    (tmp_path / "unknown").touch()
    with pytest.raises(SystemExit, match="Push it first"):
        run.show(places, commit, JOBS)
    with pytest.raises(SystemExit, match="no job"):
        run.show(places, "b" * 40, JOBS)


@pytest.mark.parametrize("words", ["repeat", "shell", "shell windows", "clean now", "short asan-1"])
def test_wrong_arguments_are_named(words, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["run.py", *words.split()])
    with pytest.raises(SystemExit):
        run.main()
    assert words.split()[0] in capsys.readouterr().err


@pytest.mark.skipif(sys.platform != "darwin", reason="reads the ps of macOS")
def test_the_start_of_a_process_is_the_same_in_every_time_zone(monkeypatch):
    starts = set()
    for zone in ("UTC", "America/Chicago", "Asia/Jakarta"):
        monkeypatch.setenv("TZ", zone)
        starts.add(tart.process_start(os.getpid()))
    assert len(starts) == 1 and starts != {""}


@pytest.mark.parametrize(
    ("free_gb", "running", "room"), [(61, 0, True), (109, 1, False), (111, 1, True)]
)
def test_a_running_mac_machine_keeps_its_disk(free_gb, running, room, monkeypatch, tmp_path):
    monkeypatch.setattr(tart, "names", lambda: ["m"] * running)
    usage = SimpleNamespace(free=free_gb << 30)
    monkeypatch.setattr(tart.shutil, "disk_usage", lambda _: usage)
    assert tart.has_room(tmp_path, 50) is room


def test_a_heavy_test_is_not_repeated_on_a_mac(monkeypatch):
    words = "run.py repeat dataframe/test_join_spill_wide --system macos-26 --commit " + "0" * 40
    monkeypatch.setattr(sys, "argv", words.split())
    monkeypatch.setattr(sys, "platform", "darwin")
    with pytest.raises(SystemExit, match="writes too much"):
        run.main()
