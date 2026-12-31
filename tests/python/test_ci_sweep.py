# SPDX-License-Identifier: MIT
"""scripts/ci/sweep.py: which runs get a restart, and how a release gets its Macs."""

import datetime

import pytest

from .ci_scripts import load

sweep = load("sweep")

HOME = "org/project"
LOST = "The job was not acquired by Runner of type hosted even after multiple attempts"
CTEST = "2026-01-01T00:00:00.1Z The following tests FAILED:\n2026-01-01T00:00:00.1Z \t 12 - "


def job(
    name="test",
    conclusion="failure",
    os="ubuntu-22.04",
    runner="GitHub 1",
    note="",
    log="",
    steps=(),
):
    status = "completed" if conclusion else "queued"
    return {
        "id": 0,
        "name": name,
        "status": status,
        "conclusion": conclusion,
        "labels": [os],
        "runner_name": runner,
        "note": note,
        "log": log,
        "ran_steps": list(steps),
    }


def lost(name="wheel-macos", os="macos-15"):
    return job(name, "cancelled", os, "", LOST)


def mac():
    return job("mac", None, "macos-15", "")


def uploaded(*steps, conclusion="success", log=""):
    return job("Publish dftracer-utils to PyPI (Linux)", conclusion, steps=steps, log=log)


def flaky(name="test", test="store/test_a"):
    return job(name, log=f"{CTEST}{test} (Failed)")


class FakeGitHub:
    def __init__(self):
        self.home = HOME
        self.all = []
        self.of = {}
        self.moved = set()
        self.files = set()
        self.before = set()
        self.steps_before = {}
        self.urgent = set()
        self.done = []
        self.refuse = {}
        self.no_jobs = set()

    def add(self, jobs, path="ci.yml", event="pull_request", branch="fix/a", attempt=1, **more):
        number = len(self.all) + 1
        now = datetime.datetime.now(datetime.timezone.utc)
        ended = all(j["status"] == "completed" for j in jobs)
        bad = any(j["conclusion"] not in ("success", "skipped") for j in jobs)
        run = {
            "id": number,
            "path": f".github/workflows/{path}",
            "event": event,
            "status": "completed" if ended else "in_progress",
            "conclusion": ("failure" if bad else "success") if ended else None,
            "run_attempt": attempt,
            "head_branch": branch,
            "head_sha": f"sha{number}",
            "display_title": "Packages",
            "created_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "updated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "repo": HOME,
            **more,
        }
        for at, entry in enumerate(jobs):
            entry["id"] = number * 100 + at
        self.all.append(run)
        self.of[number] = jobs
        return run

    def night(self, jobs, **more):
        web = job("Web UI", "success")
        return self.add([web, *jobs], "python-publish.yaml", "schedule", "develop", **more)

    def release(self, jobs, **more):
        return self.add(jobs, "python-publish.yaml", "release", "v1.0.0", **more)

    def runs(self, days):
        return [dict(run) for run in self.all]

    def run(self, number):
        return dict(self.all[number - 1])

    def act(self, action, run):
        if run["id"] in self.refuse:
            raise sweep.ApiError(self.refuse[run["id"]])
        self.done.append((action, run["id"]))

    def jobs(self, number):
        if number in self.no_jobs:
            raise sweep.ApiError("HTTP 502")
        return self.of[number]

    def _job(self, number):
        return self.of[number // 100][number % 100]

    def notes(self, number):
        return self._job(number)["note"]

    def log(self, number):
        return self._job(number)["log"]

    def is_tip(self, run):
        return run["id"] not in self.moved

    def pull(self, run):
        return {"labels": ["urgent"] if run["id"] in self.urgent else []}

    def changed(self, run):
        return self.files

    def failed_before(self, run):
        return self.before

    def ran_before(self, run):
        return self.steps_before.get(run["id"], set())

    def restart(self, run):
        self.act("restart", run)
        self.all[run["id"] - 1].update(
            status="in_progress", conclusion=None, run_attempt=run["run_attempt"] + 1
        )
        return True

    def cancel(self, run):
        self.act("cancel", run)
        self.end(run["id"], "cancelled")
        return True

    def end(self, number, conclusion):
        self.all[number - 1].update(status="completed", conclusion=conclusion)
        for entry in self.of[number]:
            if entry["status"] != "completed":
                entry.update(status="completed", conclusion=conclusion)


@pytest.fixture
def github():
    return FakeGitHub()


def do(github, record=None):
    """One sweep. Returns what it did and the new record."""
    saved = {}
    github.done = []
    sweep.Sweep(github, record or {}, lambda new: saved.update(new)).sweep()
    sweep.Sweep(github, saved, lambda new: None).stop()
    return github.done, saved


def kind(entry):
    return sweep.classify(entry, lambda: entry["note"], lambda: entry["log"])


@pytest.mark.parametrize(
    ("entry", "wanted"),
    [
        (lost(), ("no machine", [])),
        (job(conclusion="cancelled"), ("real", [])),
        (job(conclusion="cancelled", runner=""), ("real", [])),
        (job(conclusion="timed_out"), ("real", [])),
        (job(note="The hosted runner lost communication with the server."), ("network", [])),
        (job(log="curl: (6) Could not resolve host: github.com"), ("network", [])),
        (job(log="error: HTTP 503"), ("network", [])),
        (job(log="a.cpp:3:1: error: expected ';'\nninja: build stopped"), ("real", [])),
        (job(log="nothing to see"), ("unknown", [])),
        (flaky(), ("test", ["store/test_a"])),
        (job(log=f"{CTEST}store/test_a (SEGFAULT)"), ("crash", ["store/test_a"])),
        (
            job(log=f"WARNING: ThreadSanitizer: data race\n{CTEST}store/test_a (Failed)"),
            ("real", ["store/test_a"]),
        ),
        (
            job(log="FAILED ../project/tests/python/test_b.py::test_x[1] - assert"),
            ("test", ["tests/python/test_b.py::test_x[1]"]),
        ),
        # A test that fails prints a network error too: the test counts.
        (
            job(log=f"Connection refused\n{CTEST}store/test_a (Failed)"),
            ("test", ["store/test_a"]),
        ),
    ],
)
def test_each_failure_gets_its_kind(entry, wanted):
    assert kind(entry) == wanted


def test_many_failed_tests_are_a_broken_build():
    log = CTEST + "\n 12 - ".join(f"store/test_{n} (Failed)" for n in range(9))
    assert kind(job(log=log))[0] == "real"


def test_many_failed_tests_of_one_python_file_are_a_broken_build():
    log = "\n".join(f"FAILED tests/python/test_b.py::test_{n} - assert" for n in range(6))
    assert kind(job(log=log))[0] == "real"


def test_a_lost_machine_restarts_until_the_attempts_are_used_up(github):
    for attempt in range(1, 5):
        github.add([lost()], branch=f"fix/{attempt}", attempt=attempt)
    assert do(github)[0] == [("restart", 1), ("restart", 2), ("restart", 3)]


def test_a_release_and_a_night_with_linux_files_out_get_more_attempts(github):
    arm = "ubuntu-22.04-arm"
    github.release([lost(os=arm)], attempt=19)
    github.release([lost(os=arm)], attempt=20)
    # The upload to GitHub can be the lost job: PyPI has the files.
    github.night([uploaded("Upload to PyPI"), lost(os=arm)], attempt=19)
    github.night([uploaded(), lost(os=arm)], attempt=19)
    github.night([lost(os=arm)], attempt=1)
    assert do(github)[0] == [("restart", 1), ("restart", 3), ("restart", 5)]


def test_a_night_waits_for_its_macs_while_a_release_is_restarted(github):
    github.release([lost()])
    github.night([lost()])
    assert do(github)[0] == [("restart", 1)]


def test_the_summary_job_is_not_a_failure_of_its_own(github):
    github.add([lost(), job("ci / Summary")])
    assert do(github)[0] == [("restart", 1)]


def test_one_real_failure_stops_the_restart_of_the_run(github):
    github.add([lost(), job(log="ninja: build stopped: subcommand failed.")])
    assert do(github)[0] == []


@pytest.mark.parametrize(
    "name",
    [
        "wasm / WebAssembly",
        "package-wasm / C/C++ package",
        "test-windows / cpp (Windows, cl)",
        "wheel-windows / wheels",
        "Windows lane",
    ],
)
def test_a_job_that_stops_no_release_does_not_hold_back_a_lost_one(name, github):
    broken = job(name, log="ninja: build stopped: x")
    github.release([lost(), dict(broken)])
    github.night([dict(broken)])
    github.add([lost(), dict(broken)])
    assert do(github)[0] == [("restart", 1)]


def test_a_test_failure_restarts_once_and_is_flaky_when_it_passes(github):
    run = github.add([flaky()])
    done, record = do(github)
    assert done == [("restart", 1)]
    assert record["failures"][0]["outcome"] == "restarted"
    github.of[1] = [job(conclusion="success")]
    run.update(status="completed", conclusion="success")
    done, record = do(github, record)
    assert done == [] and record["failures"][0]["outcome"] == "flaky"


def test_the_same_failure_twice_is_real_with_and_without_a_record(github):
    run = github.add([flaky()])
    record = do(github)[1]
    run.update(status="completed", conclusion="failure")
    assert run["run_attempt"] == 2
    assert do(github, record)[0] == []
    github.before = {"test"}
    assert do(github)[0] == []


def test_a_test_that_fails_on_two_platforms_is_real(github):
    github.add([flaky("x86"), flaky("arm")])
    assert do(github)[0] == []


@pytest.mark.parametrize(
    ("test", "path"),
    [("store/test_a", "tests/store/test_a.cpp"), (None, "tests/python/test_b.py")],
)
def test_a_test_that_the_change_touches_is_real(github, test, path):
    github.add([flaky(test=test) if test else job(log=f"FAILED {path}::test_x")])
    github.files = {path}
    assert do(github)[0] == []


def test_a_run_that_nobody_waits_for_stays_as_it_is(github):
    github.add([lost()])
    github.add([job(conclusion=None)])
    github.moved = {github.add([lost()], branch="fix/b")["id"]}
    assert do(github)[0] == []


def test_a_fork_with_the_same_branch_name_replaces_nothing(github):
    github.add([lost()])
    github.add([job(conclusion=None)], repo="fork/project")
    assert do(github)[0] == [("restart", 1)]


def test_a_night_yields_to_a_newer_night_that_did_something(github):
    github.night([lost()])
    idle = [job("Web UI", "skipped")]
    github.add(idle, "python-publish.yaml", "schedule", "develop")
    assert do(github)[0] == [("restart", 1)]
    github.night([lost()])
    assert do(github)[0] == [("restart", 3)]


def test_a_night_whose_upload_broke_off_does_not_yield(github):
    github.night([uploaded("Upload to PyPI", conclusion="failure", log="HTTP 503")])
    github.night([lost(os="ubuntu-22.04")])
    assert sorted(do(github)[0]) == [("restart", 1), ("restart", 2)]


def test_an_upload_of_an_earlier_attempt_still_counts(github):
    github.night([lost(os="ubuntu-22.04")], attempt=2)
    github.night([job(conclusion="success")])
    assert do(github)[0] == []
    github.steps_before = {1: {"Upload to PyPI"}}
    assert do(github)[0] == [("restart", 1)]


def test_two_runs_of_one_commit_never_upload_both(github):
    broken = uploaded("Upload to PyPI", conclusion="failure", log="HTTP 503")
    github.night([broken])
    github.night([job(conclusion=None)], head_sha="sha1")
    assert do(github)[0] == []
    # The second one uploaded nothing, so the first one goes on.
    github.end(2, "success")
    assert do(github)[0] == [("restart", 1)]


def test_only_one_of_two_failed_runs_of_one_commit_goes_on(github):
    broken = uploaded("Upload to PyPI", conclusion="failure", log="HTTP 503")
    github.night([broken])
    github.night([lost(os="ubuntu-22.04")], head_sha="sha1")
    done, record = do(github)
    assert done == [("restart", 1)]
    assert do(github, record)[0] == []
    # The first run succeeds and is too old for the list some days later.
    runs, github.runs = github.runs, lambda days: runs(days)[1:]
    assert do(github, record)[0] == []
    github.runs = runs

    # Neither uploaded, and the newer one was lost before it built anything.
    github.night([lost(os="ubuntu-22.04")], head_sha="sha3")
    early = [lost("Web UI", "ubuntu-latest")]
    github.add(early, "python-publish.yaml", "schedule", "develop", head_sha="sha3")
    assert do(github, record)[0] == [("restart", 4)]


def test_the_run_that_uploaded_last_keeps_the_version(github):
    broken = uploaded("Upload to PyPI", conclusion="failure", log="HTTP 503")
    github.night([dict(broken)])
    github.night([dict(broken)], head_sha="sha1")
    assert do(github)[0] == [("restart", 2)]


def test_a_full_run_goes_on_after_a_short_night_published_the_commit(github):
    github.night([uploaded("Upload to PyPI")], display_title="Packages (short)")
    github.night([lost()], head_sha="sha1")
    assert do(github)[0] == [("restart", 2)]


def test_a_full_run_that_met_a_short_night_starts_after_it(github):
    github.night([job(conclusion=None)], display_title="Packages (short)")
    plan = job("Plan the run", log="##[error]The short night 1 still tests this commit.")
    github.add([plan], "python-publish.yaml", "workflow_dispatch", "develop", head_sha="sha1")
    assert do(github)[0] == []
    github.end(1, "success")
    assert do(github)[0] == [("restart", 2)]


def test_the_order_is_release_night_develop_urgent_then_the_oldest(github):
    github.add([lost(os="ubuntu-22.04")], branch="fix/1", created_at="2026-01-02T00:00:00Z")
    github.add([lost(os="ubuntu-22.04")], branch="fix/2", created_at="2026-01-01T00:00:00Z")
    github.urgent = {github.add([lost(os="ubuntu-22.04")], branch="fix/3")["id"]}
    github.add([lost(os="ubuntu-22.04")], event="push", branch="develop")
    github.night([lost(os="ubuntu-22.04")])
    github.release([lost(os="ubuntu-22.04")])
    assert [number for _, number in do(github)[0]] == [6, 5, 4, 3, 2, 1]


def test_a_sweep_restarts_only_a_few_and_the_rest_later(github):
    for number in range(4):
        github.add([flaky()], branch=f"fix/{number}")
    for number in range(4, 10):
        github.add([lost()], branch=f"fix/{number}")
    done, record = do(github)
    assert len(done) == sweep.RESTARTS
    assert {number for _, number in done} == set(range(5, 11))
    assert do(github, record)[0] == [("restart", 1), ("restart", 2)]


def test_a_release_takes_the_macs_and_gives_them_back(github):
    github.release([mac()])
    github.add([mac(), job(conclusion="success")])
    github.add([job(conclusion=None)], branch="fix/no-mac")
    github.add([lost()], branch="fix/b")
    github.add([mac()], event="push", branch="develop")
    done, record = do(github)
    assert done == [("cancel", 2)]
    assert record["parked"] == {"2": 1}
    # The release still waits: nothing comes back yet.
    assert do(github, record)[0] == []

    github.end(1, "success")
    done, record = do(github, record)
    assert sorted(done) == [("restart", 2), ("restart", 4)]
    assert record["parked"] == {}


def test_a_stopped_run_waits_while_the_release_is_itself_restarted(github):
    github.release([lost()])
    github.add([job(conclusion="cancelled")]).update(conclusion="cancelled")
    record = {"parked": {"2": 1}}
    done, record = do(github, record)
    assert done == [("restart", 1)] and record["parked"] == {"2": 1}


def test_a_restarted_release_takes_the_macs_at_once(github):
    github.release([lost()])
    github.add([mac()])
    assert do(github)[0] == [("restart", 1), ("cancel", 2)]


def test_a_release_takes_the_macs_before_github_lists_its_own_mac_jobs(github):
    github.release([job("Plan the run", "success"), job("Web UI", None)])
    github.add([mac()])
    assert do(github)[0] == [("cancel", 2)]
    github.add([mac()], branch="fix/b")
    for conclusion in ("success", "failure", "skipped"):
        github.of[1] = [job("Mac lane", conclusion), job("Publish", None)]
        assert ("cancel", 3) not in do(github)[0]


def test_a_run_that_is_done_with_its_mac_is_not_stopped(github):
    github.release([mac()])
    github.add([job("mac", "success", "macos-15"), job("linux", None)])
    sweep.Sweep(github, {"parked": {"2": 1}}, lambda new: None).stop()
    assert github.done == []


def test_a_run_whose_jobs_cannot_be_read_does_not_end_the_sweep(github):
    github.release([mac()])
    github.add([mac()])
    github.add([mac()], branch="fix/b")
    github.no_jobs = {2}
    assert do(github)[0] == [("cancel", 3)]


def test_a_run_is_stopped_only_in_the_attempt_and_the_time_of_the_record(github):
    github.release([mac()])
    run = github.add([mac()])
    bot = sweep.Sweep(github, {"parked": {"2": 1}}, lambda new: None)
    run["run_attempt"] = 2
    bot.stop()
    assert github.done == []
    run["run_attempt"] = 1
    github.end(1, "success")
    sweep.Sweep(github, {"parked": {"2": 1}}, lambda new: None).stop()
    assert github.done == []


def test_a_run_that_failed_before_the_stop_is_judged_like_any_other(github):
    github.add([job(log="ninja: build stopped")])
    done, record = do(github, {"parked": {"1": 1}})
    assert done == [] and record["parked"] == {}
    assert do(github, record)[0] == []


def test_stopped_runs_share_the_limit_of_a_sweep(github):
    for number in range(8):
        github.add([job(conclusion="cancelled")], branch=f"fix/{number}")
    done, record = do(github, {"parked": {str(number): 1 for number in range(1, 9)}})
    assert len(done) == sweep.RESTARTS
    assert record["parked"] == {"7": 1, "8": 1}


def test_a_refused_call_does_not_end_the_sweep(github):
    github.add([lost()])
    github.add([lost()], branch="fix/b")
    github.refuse = {1: "HTTP 403"}
    assert do(github)[0] == [("restart", 2)]

    github.release([mac()])
    github.add([mac()], branch="fix/c")
    github.add([mac()], branch="fix/d")
    github.refuse = {1: "HTTP 403", 4: "HTTP 409"}
    assert do(github)[0] == [("cancel", 5)]

    github.end(3, "success")
    github.end(4, "cancelled")
    done, record = do(github, {"parked": {"4": 1, "5": 1}})
    assert done == [("restart", 5)] and record["parked"] == {"4": 1}


def test_a_stopped_run_with_a_newer_push_stays_stopped(github):
    github.add([job(conclusion="cancelled")]).update(conclusion="cancelled")
    github.add([job(conclusion=None)])
    done, record = do(github, {"parked": {"1": 1}})
    assert done == [] and record["parked"] == {}


def test_a_night_holds_its_macs_for_some_hours(github):
    night = github.night([mac()])
    github.add([lost()])
    github.add([lost(os="ubuntu-22.04")], branch="fix/b")
    assert do(github)[0] == [("restart", 3)]
    night["created_at"] = "2026-01-01T00:00:00Z"
    assert ("restart", 2) in do(github)[0]


def test_a_night_is_not_restarted_beside_a_new_run_of_its_commit(monkeypatch):
    fake, posted = FakeGitHub(), []
    night = fake.night([lost()])
    monkeypatch.setenv("GITHUB_REPOSITORY", HOME)
    monkeypatch.setattr(sweep, "post", posted.append)
    monkeypatch.setattr(
        sweep, "api", lambda path, *_: fake.runs(1) if "branch=" in path else [fake.run(1)]
    )
    twin = fake.night([job(conclusion=None)], head_sha="sha1")
    assert not sweep.GitHub(dry_run=False).restart(fake.run(1)) and posted == []
    twin["head_sha"] = "other"
    assert sweep.GitHub(dry_run=False).restart(night)
    assert posted == ["actions/runs/1/rerun-failed-jobs"]


def test_text_of_a_pull_request_cannot_write_markdown():
    assert sweep.clean("a](http://x) `b` <img>\n# c") == "a?(http://x) ?b? ?img??# c"
