# SPDX-License-Identifier: MIT
"""scripts/ci/plan_packages.py: what a night, a release and a trial build and publish."""

import subprocess
import sys
from unittest.mock import create_autospec

import pytest

from .ci_scripts import load

plan_packages = load("plan_packages")

DEVELOP = plan_packages.DEVELOP
FULL, SHORT = "Packages", "Packages (short)"
OWN = "0.1.2.dev261227000000"


class World:
    """A small repository, and what GitHub and PyPI answer."""

    def __init__(self, folder, monkeypatch):
        self.folder = folder
        self.runs = {"schedule": [], "workflow_dispatch": []}
        self.passed = set()
        self.pypi = {}
        self.own = OWN
        self.valgrind = True
        monkeypatch.chdir(folder)
        for name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"):
            monkeypatch.delenv(name, raising=False)
        self.git("init", "-q", "-b", "develop")
        self.commit("src/a.cpp")
        monkeypatch.setattr(plan_packages, "runs", lambda event: self.runs[event])
        monkeypatch.setattr(plan_packages, "lanes_passed", lambda run: run in self.passed)
        monkeypatch.setattr(plan_packages, "title", lambda run: self.title)
        monkeypatch.setattr(plan_packages, "valgrind_passed", lambda: self.valgrind)
        monkeypatch.setattr(
            plan_packages,
            "published",
            create_autospec(
                plan_packages.published, side_effect=lambda *key: self.pypi.get(key, "absent")
            ),
        )
        monkeypatch.setattr(plan_packages, "script", self.script)

    def git(self, *args):
        who = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
        who += ["-c", "tag.gpgsign=false", "-c", "core.hooksPath=/dev/null"]
        return subprocess.run(
            ["git", *who, *args], check=True, stdout=subprocess.PIPE, text=True
        ).stdout.strip()

    def commit(self, path):
        file = self.folder / path
        file.parent.mkdir(parents=True, exist_ok=True)
        with file.open("a") as out:
            out.write("line\n")
        self.git("add", path)
        self.git("commit", "-q", "-m", path)
        return self.head()

    def head(self):
        return self.git("rev-parse", "HEAD")

    def script(self, name, *args):
        if args == ("native-commit",):
            return self.git("log", "-1", "--format=%H", "--", "src")
        return self.own

    def night(self, run, passed, status="completed", title=FULL):
        self.runs["schedule"].append(
            {"id": run, "head_sha": self.head(), "status": status, "display_title": title}
        )
        if passed:
            self.passed.add(run)

    def short_night(self, run, **more):
        self.night(run, title=SHORT, **more)

    def nightly(self, version, main="complete", native="complete"):
        self.git("tag", f"nightly-{version}")
        self.pypi["dftracer-utils", version] = main
        self.pypi["dftracer-utils-native", version] = native

    def plan(self, event="schedule", ref=DEVELOP, run=100, title=FULL):
        self.title = title
        return plan_packages.plan(event, ref, self.head(), run)


@pytest.fixture
def world(tmp_path, monkeypatch):
    return World(tmp_path, monkeypatch)


def test_a_night_with_a_new_commit_tests_and_publishes(world):
    assert world.plan() == {
        "run": True,
        "tests": True,
        "full": True,
        "upload": True,
        "version": OWN,
        "native-version": OWN,
        "native-published": False,
        "native-windows-published": False,
    }


def test_a_proven_commit_needs_no_night_but_a_button_run_tests_again(world):
    world.night(1, passed=True)
    world.commit("docs/guide.rst")
    world.commit("docs/other.md")
    world.pypi["dftracer-utils", OWN] = "complete"
    assert world.plan() == {"run": False}
    assert world.plan("workflow_dispatch")["tests"]
    world.commit("tests/python/test_a.py")
    assert world.plan()["run"]


def test_a_proven_commit_that_never_reached_pypi_is_published_without_the_tests(world):
    world.night(1, passed=True)
    result = world.plan()
    assert result["upload"] and not result["tests"]


def test_a_run_that_did_nothing_proves_nothing(world):
    world.night(1, passed=False)
    assert world.plan()["run"]
    with pytest.raises(SystemExit, match="No full run passed both lanes"):
        world.plan("release", "refs/tags/v0.1.2")


def test_a_short_night_tests_new_code_but_proves_no_release(world):
    result = world.plan(title=SHORT)
    assert result["tests"] and result["upload"] and not result["full"]
    world.short_night(1, passed=True)
    world.pypi["dftracer-utils", OWN] = "complete"
    assert world.plan(title=SHORT) == {"run": False}
    assert world.plan()["full"]
    with pytest.raises(SystemExit, match="No full run passed both lanes"):
        world.plan("release", "refs/tags/v0.1.2")


def test_a_full_night_leaves_nothing_for_a_short_one(world):
    world.night(1, passed=True)
    world.pypi["dftracer-utils", OWN] = "complete"
    assert world.plan(title=SHORT) == {"run": False}


def test_the_last_green_commit_may_come_from_a_short_night(world):
    world.night(1, passed=True)
    world.commit("src/a.cpp")
    world.short_night(2, passed=True)
    assert plan_packages.last_proven() == world.head()


def test_a_release_and_a_button_run_are_full(world):
    assert world.plan("workflow_dispatch")["full"]
    world.night(1, passed=True)
    assert world.plan("release", "refs/tags/v0.1.2")["full"]


def test_only_the_older_of_two_runs_of_one_commit_goes_on(world):
    world.night(99, passed=False, status="in_progress")
    assert world.plan(run=100) == {"run": False}
    assert world.plan(run=98)["run"]


def test_a_full_run_waits_for_a_short_one_of_the_same_commit(world):
    world.short_night(98, passed=False, status="in_progress")
    with pytest.raises(SystemExit, match="The short night 98 still tests this commit"):
        world.plan("workflow_dispatch")
    assert world.plan(title=SHORT) == {"run": False}
    world.night(99, passed=False, status="in_progress")
    assert world.plan("workflow_dispatch") == {"run": False}


def test_a_branch_never_publishes(world):
    result = world.plan("workflow_dispatch", "refs/heads/ci/try")
    assert result["run"] and result["tests"] and not result["upload"]


@pytest.mark.parametrize("state", ["linux", "partial", "complete"])
def test_a_version_on_pypi_is_not_built_again(world, state):
    world.pypi["dftracer-utils", OWN] = state
    assert not world.plan()["upload"]
    world.night(1, passed=True)
    with pytest.raises(SystemExit, match="has files of"):
        world.plan("release", "refs/tags/v0.1.2")


def test_a_night_publishes_only_a_change_since_the_last_complete_nightly(world):
    world.nightly("0.1.2.dev1")
    world.commit("tests/python/test_a.py")
    result = world.plan()
    assert result["tests"] and not result["upload"]
    world.pypi["dftracer-utils", "0.1.2.dev1"] = "linux"
    assert world.plan()["upload"]


def test_a_change_of_the_wheel_build_is_published(world):
    world.nightly("0.1.2.dev1")
    world.commit(".github/workflows/wheel.yml")
    assert world.plan()["upload"]


def test_a_release_tag_is_never_a_nightly(world):
    world.git("tag", "v0.1.2")
    assert not world.plan()["upload"]


def test_a_release_needs_both_lanes_and_valgrind_and_skips_the_long_tests(world):
    world.night(1, passed=True)
    result = world.plan("release", "refs/tags/v0.1.2")
    assert result["upload"] and not result["tests"]
    world.valgrind = False
    with pytest.raises(SystemExit, match="Valgrind"):
        world.plan("release", "refs/tags/v0.1.2")


def test_a_python_change_pins_the_newest_native_package_that_is_complete(world):
    world.nightly("0.1.2.dev1")
    world.commit("python/a.py")
    world.nightly("0.1.2.dev2", native="linux")
    world.commit("python/a.py")
    result = world.plan()
    assert (result["native-version"], result["native-published"]) == ("0.1.2.dev1", True)
    world.commit("src/a.cpp")
    result = world.plan()
    assert (result["native-version"], result["native-published"]) == (OWN, False)


def test_a_pinned_native_package_without_its_windows_file_gets_it_from_this_run(world):
    world.nightly("0.1.2.dev1")
    world.commit("python/a.py")
    result = world.plan()
    assert result["native-published"] and not result["native-windows-published"]
    world.pypi["dftracer-utils-native", "0.1.2.dev1", "windows"] = "complete"
    assert world.plan()["native-windows-published"]
    world.commit("src/a.cpp")
    assert not world.plan()["native-windows-published"]


def test_a_release_pins_a_release_and_never_a_dev_build(world):
    world.nightly("0.1.2.dev1")
    world.commit("python/a.py")
    world.night(1, passed=True)
    assert world.plan("release", "refs/tags/v0.1.2")["native-version"] == OWN
    world.git("tag", "v0.1.1", "HEAD~1")
    world.pypi["dftracer-utils-native", "0.1.1"] = "complete"
    assert world.plan("release", "refs/tags/v0.1.2")["native-version"] == "0.1.1"


@pytest.mark.skipif(sys.platform == "win32", reason="runs a shell script")
def test_two_commits_of_one_minute_get_versions_in_order(world, monkeypatch):
    monkeypatch.delenv("RELEASE_VERSION", raising=False)
    world.git("tag", "v0.1.1")
    found = []
    for second in ("19", "39"):
        monkeypatch.setenv("GIT_COMMITTER_DATE", f"2026-12-26T20:20:{second}-06:00")
        world.commit("src/a.cpp")
        script = plan_packages.HERE / "version.sh"
        found.append(subprocess.run([script], check=True, capture_output=True, text=True).stdout)
    assert found == ["0.1.2.dev261227022019\n", "0.1.2.dev261227022039\n"]


def test_half_of_a_native_version_from_another_run_stops_the_night(world):
    world.pypi["dftracer-utils-native", OWN] = "linux"
    with pytest.raises(SystemExit, match="from another run"):
        world.plan()
    assert world.plan("workflow_dispatch", "refs/heads/ci/try")["run"]
