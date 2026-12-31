#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Restart workflow runs whose jobs were lost or may be flaky.

``sweep.py sweep [--dry-run] [--record FILE]`` looks at every run of the last days that ended
red, restarts the ones worth it, and writes down which runs to stop for a release that waits
for macOS machines. ``sweep.py stop`` then stops those. The record is uploaded in between,
because a stopped run that no record names never comes back.
``sweep.py verdict RUN`` prints the decision for one run.

The record is JSON for the next sweep and for other bots: ``failures`` (each failed job with
its tests, and whether a restart showed it is flaky), ``parked`` (runs to stop for
a release, with the attempt).
Job logs, job names and branch names come from pull requests: they pick a decision, and are
cleaned before they are printed. No code of a pull request runs here.
"""

from __future__ import annotations

import argparse
import datetime
import functools
import json
import os
import re
import sys
import urllib.parse
from collections import Counter
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path

from github_api import ApiError, api, calls_left, log, post

PACKAGES, VALGRIND, CI, FULL = "python-publish.yaml", "valgrind.yml", "ci.yml", "full.yml"
DAYS = 3
# Attempts of one run: usual, and for a release or a version that lacks only its macOS files.
ATTEMPTS, ATTEMPTS_PUBLISHED = 4, 20
RESTARTS, UNCLEAR_RESTARTS = 6, 2
NIGHT_HOLDS_MACS_HOURS = 6
# The token has 1,000 calls an hour, and the uploads of a release need some of them.
CALLS_TO_LEAVE = 300
KEEP_DAYS = 14
# More failed tests than this in one job is a broken build, not a flaky test.
FLAKY_TESTS = 5
LOST_VERSION = "another run has the same version"
DERIVED = {"Summary", "Report on the develop issue"}
# The jobs of a night or a release that stop nothing when they fail.
WARN_ONLY = (
    "wasm / ",
    "package-wasm / ",
    "test-windows / ",
    "wheel-windows / ",
    "Windows lane",
)

NO_MACHINE = re.compile(r"was not acquired by Runner")
DEAD_RUNNER = re.compile(
    r"lost communication with the server|received a shutdown signal"
    r"|hosted runner encountered an error|runner .* did not respond",
    re.IGNORECASE,
)
NETWORK = re.compile(
    r"could not resolve host|connection (?:reset|refused|timed out)|operation timed out"
    r"|TLS handshake|ECONNRESET|ETIMEDOUT|EAI_AGAIN|temporary failure in name resolution"
    r"|(?:HTTP|status|error)[^\n]{0,20}\b(?:429|50[0234])\b|bad gateway|service unavailable",
    re.IGNORECASE,
)
CTEST = re.compile(r"^\s*\d+ - ([\w./-]+) \(([\w *]+)\)", re.MULTILINE)
PYTEST = re.compile(r"^(?:FAILED|ERROR) \S*?(tests/python/\S+)", re.MULTILINE)
CRASH = re.compile(r"SEGFAULT|Subprocess aborted|ILLEGAL|BUS|Exit code 0x", re.IGNORECASE)
SANITIZER = re.compile(r"(?:Address|Thread|Leak|UndefinedBehavior)Sanitizer:|: runtime error: ")
BUILD = re.compile(r"ninja: build stopped|: (?:fatal )?error: |CMake Error")
STAMP = re.compile(r"^\S+Z ", re.MULTILINE)

MACHINE, NETWORK_KIND, TEST, CRASHED, REAL, UNKNOWN = (
    "no machine",
    "network",
    "test",
    "crash",
    "real",
    "unknown",
)


@dataclass
class Failure:
    """One bad job of one run attempt."""

    run: int
    attempt: int
    job: str
    kind: str
    sha: str
    branch: str
    day: str
    tests: list[str] = field(default_factory=list)
    outcome: str = ""


@dataclass
class Decision:
    restart: bool
    reason: str
    failures: list[Failure] = field(default_factory=list)
    needs_mac: bool = False
    unclear: bool = False


def is_bad(job: dict) -> bool:
    # A job of a run that has not ended has no conclusion yet.
    return job["name"].rsplit(" / ", 1)[-1] not in DERIVED and job["conclusion"] not in (
        None,
        "success",
        "skipped",
        "neutral",
    )


def on_mac(job: dict) -> bool:
    return any(label.startswith("macos") for label in job["labels"])


def classify(job: dict, notes: Callable[[], str], log: Callable[[], str]) -> tuple[str, list[str]]:
    """The kind of a bad job and its failed tests. ``notes`` are the annotations."""
    note = notes()
    if job["conclusion"] == "cancelled":
        if not job["runner_name"] and NO_MACHINE.search(note):
            return MACHINE, []
        return (NETWORK_KIND, []) if DEAD_RUNNER.search(note) else (REAL, [])
    if DEAD_RUNNER.search(note):
        return NETWORK_KIND, []
    if job["conclusion"] != "failure":
        return REAL, []
    out = STAMP.sub("", log())
    failed = (
        CTEST.findall(out[out.rfind("The following tests FAILED:") :])
        if ("The following tests FAILED:" in out)
        else []
    )
    tests = sorted({name for name, _ in failed} | set(PYTEST.findall(out)))
    # A race or a bad access is a bug, also when the next try passes.
    if SANITIZER.search(out) or len(tests) > FLAKY_TESTS:
        return REAL, tests[:20]
    if any(CRASH.search(why) for _, why in failed):
        return CRASHED, tests
    if tests:
        return TEST, tests
    end = "\n".join(out.splitlines()[-300:])
    if NETWORK.search(end):
        return NETWORK_KIND, []
    return (REAL if BUILD.search(end) else UNKNOWN), []


def source_of(test: str) -> str:
    file = test.split("::")[0]
    return file if file.endswith(".py") else f"tests/{test}.cpp"


def decide(
    failures: list[Failure],
    attempt: int,
    limit: int,
    record: list[Failure],
    failed_before: Callable[[], set[str]] = set,
    changed: Callable[[], set[str]] = set,
) -> Decision:
    """Whether the run is worth a restart. One real failure is enough for a no."""
    if not failures:
        return Decision(False, "no failed job")
    if attempt >= limit:
        return Decision(False, f"attempt {attempt} was the last one", failures)
    here = (failures[0].run, attempt)
    earlier = [
        old
        for old in record
        if old.sha == failures[0].sha and old.kind != MACHINE and (old.run, old.attempt) != here
    ]
    twice = Counter(test for failure in failures for test in set(failure.tests))
    unclear = False
    for failure in failures:
        if failure.kind == MACHINE:
            continue
        if failure.kind == REAL:
            return Decision(False, f"{failure.job}: a real failure", failures)
        before = any(f.job == failure.job or set(f.tests) & set(failure.tests) for f in earlier)
        if before or failure.job in failed_before():
            return Decision(False, f"{failure.job}: failed before on this commit", failures)
        if any(twice[test] > 1 for test in failure.tests):
            return Decision(False, f"{failure.job}: a test failed in two jobs", failures)
        if failure.tests and {source_of(test) for test in failure.tests} & changed():
            return Decision(False, f"{failure.job}: the change touches the test", failures)
        unclear |= failure.kind != NETWORK_KIND
    kinds = ", ".join(sorted({failure.kind for failure in failures}))
    return Decision(True, kinds, failures, unclear=unclear)


def clean(value: object) -> str:
    """Text from a pull request, safe in Markdown."""
    return re.sub(r"[^\w ./:,()#=-]", "?", str(value))[:120]


# ---- runs


def workflow(run: dict) -> str:
    return run["path"].split("@")[0].rsplit("/", 1)[-1]


def is_release(run: dict) -> bool:
    return workflow(run) == PACKAGES and run["event"] == "release"


def is_night(run: dict) -> bool:
    return (
        workflow(run) == PACKAGES
        and run["head_branch"] == "develop"
        and run["event"] in ("schedule", "workflow_dispatch")
    )


def on_develop(run: dict) -> bool:
    return run["head_branch"] == "develop" and run["event"] in (
        "push",
        "schedule",
        "workflow_dispatch",
    )


def family(run: dict) -> tuple:
    """Runs of one family replace each other: the newest one counts."""
    name = workflow(run)
    return CI if name == FULL else name, run["head_branch"], run["repo"]


def newer(run: dict, runs: list[dict]) -> bool:
    return any(
        other["id"] > run["id"]
        and family(other) == family(run)
        and other["event"] != "release"
        and other["conclusion"] != "skipped"
        for other in runs
    )


def is_twin(run: dict, other: dict) -> bool:
    """Another night of the same commit is active. Two must not upload one version."""
    return (
        is_night(other)
        and other["id"] != run["id"]
        and other["head_sha"] == run["head_sha"]
        and other["status"] != "completed"
    )


def rank(run: dict, urgent: bool) -> int:
    if is_release(run):
        return 0
    if is_night(run):
        return 1
    if on_develop(run):
        return 2
    return 3 if urgent else 4


class GitHub:
    """What a sweep reads and does."""

    RUN = (
        "{id, path, event, status, conclusion, run_attempt, head_branch, head_sha, display_title, "
        "created_at, updated_at, repo: (.head_repository.full_name // null)}"
    )

    def __init__(self, dry_run: bool = True) -> None:
        self.dry_run = dry_run
        self.home = os.environ["GITHUB_REPOSITORY"]
        self._pulls: list[dict] | None = None

    def runs(self, days: int) -> list[dict]:
        since = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=days)
        found: list[dict] = []
        for name in (PACKAGES, VALGRIND, CI, FULL):
            path = f"actions/workflows/{name}/runs?created=%3E%3D{since:%Y-%m-%d}&per_page=100"
            found += api(path, f".workflow_runs[] | {self.RUN}", pages=True)
        return found

    def run(self, run: int) -> dict:
        return api(f"actions/runs/{run}", self.RUN)[0]

    def jobs(self, run: int) -> list[dict]:
        fields = (
            "{id, name, status, conclusion, labels, runner_name, "
            'ran_steps: [.steps[]? | select(.conclusion != "skipped") | .name]}'
        )
        return api(f"actions/runs/{run}/jobs?per_page=100", f".jobs[] | {fields}", pages=True)

    def _earlier(self, run: dict, jq: str) -> set[str]:
        found: set[str] = set()
        for attempt in range(1, run["run_attempt"]):
            path = f"actions/runs/{run['id']}/attempts/{attempt}/jobs?per_page=100"
            found |= set(api(path, f".jobs[] | {jq}", pages=True))
        return found

    def failed_before(self, run: dict) -> set[str]:
        """The jobs that failed on a machine in an earlier attempt."""
        return self._earlier(run, 'select(.conclusion == "failure") | .name')

    def ran_before(self, run: dict) -> set[str]:
        """The steps that ran in an earlier attempt."""
        return self._earlier(run, '.steps[]? | select(.conclusion != "skipped") | .name')

    def notes(self, job: int) -> str:
        return "\n".join(api(f"check-runs/{job}/annotations", '.[] | (.message // "")'))

    def log(self, job: int) -> str:
        try:
            return log(f"actions/jobs/{job}/logs")
        except ApiError as error:
            print(f"No log for job {job}: {error}", file=sys.stderr)
            return ""

    def pulls(self) -> list[dict]:
        if self._pulls is None:
            fields = (
                "{number, sha: .head.sha, repo: .head.repo.full_name, labels: [.labels[].name]}"
            )
            self._pulls = api("pulls?state=open&per_page=100", f".[] | {fields}", pages=True)
        return self._pulls

    def pull(self, run: dict) -> dict | None:
        for pull in self.pulls():
            if (pull["sha"], pull["repo"]) == (run["head_sha"], run["repo"]):
                return pull
        return None

    def is_tip(self, run: dict) -> bool:
        if self.pull(run):
            return True
        if run["event"] == "pull_request" or run["repo"] != self.home:
            return False
        branch = urllib.parse.quote(run["head_branch"])
        refs = api(f"git/matching-refs/heads/{branch}", ".[] | [.ref, .object.sha]")
        return [f"refs/heads/{run['head_branch']}", run["head_sha"]] in refs

    def changed(self, run: dict) -> set[str]:
        pull = self.pull(run)
        if not pull:
            return set()
        return set(api(f"pulls/{pull['number']}/files?per_page=100", ".[].filename", pages=True))

    def _act(self, run: dict, action: str) -> bool:
        """Do ``action`` unless a person or a push was faster."""
        now = self.run(run["id"])
        if (now["run_attempt"], now["status"]) != (run["run_attempt"], run["status"]):
            return False
        if not self.dry_run:
            post(f"actions/runs/{run['id']}/{action}")
        return True

    def restart(self, run: dict) -> bool:
        if is_night(run) or not on_develop(run):
            branch = urllib.parse.quote(run["head_branch"] or "", safe="")
            path = f"actions/runs?branch={branch}&per_page=50"
            latest = api(path, f".workflow_runs[] | {self.RUN}")
            # In ci.yml a restart of an old run would cancel the newer one.
            if any(is_twin(run, r) for r in latest) if is_night(run) else newer(run, latest):
                return False
        return self._act(run, "rerun-failed-jobs")

    def cancel(self, run: dict) -> bool:
        return self._act(run, "cancel")


class Sweep:
    def __init__(self, github: GitHub, record: dict, save: Callable[[dict], None]) -> None:
        self.github = github
        self.failures = [Failure(**entry) for entry in record.get("failures", [])]
        self.parked: dict[str, int] = dict(record.get("parked", {}))
        self.seen: dict[str, str] = dict(record.get("seen", {}))
        self.save = save
        self.lines: list[str] = []
        self._jobs: dict[int, list[dict]] = {}
        self.left = RESTARTS

    def say(self, run: dict, what: str) -> None:
        url = f"https://github.com/{self.github.home}/actions/runs/{run['id']}"
        name = f"{workflow(run)}, {run['event']}, {clean(run['head_branch'])}"
        self.lines.append(f"- [{name}]({url}) attempt {run['run_attempt']}: {clean(what)}")

    def write(self) -> None:
        oldest = (
            datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=KEEP_DAYS)
        ).strftime("%Y-%m-%d")
        self.failures = [f for f in self.failures if f.day >= oldest]
        self.save(
            {
                "failures": [asdict(f) for f in self.failures],
                "parked": self.parked,
                "seen": dict(list(self.seen.items())[-500:]),
            }
        )

    def jobs(self, run: dict) -> list[dict]:
        if run["id"] not in self._jobs:
            self._jobs[run["id"]] = self.github.jobs(run["id"])
        return self._jobs[run["id"]]

    def passed(self, run: dict, name: str) -> bool:
        return any(j["name"] == name and j["conclusion"] == "success" for j in self.jobs(run))

    def linux_published(self, run: dict) -> bool:
        """PyPI may have some: a failed upload counts, because no other run can finish it."""
        return any(
            "Upload to PyPI" in job["ran_steps"] for job in self.jobs(run)
        ) or "Upload to PyPI" in self.github.ran_before(run)

    def judge(self, run: dict) -> Decision:
        """The decision for the bad jobs of ``run``, whatever else is going on."""
        bad = [job for job in self.jobs(run) if is_bad(job)]
        if workflow(run) == PACKAGES:
            bad = [job for job in bad if not job["name"].startswith(WARN_ONLY)] or bad
        failures = []
        for job in bad:
            number = job["id"]
            kind, tests = classify(
                job,
                lambda number=number: self.github.notes(number),
                lambda number=number: self.github.log(number),
            )
            failures.append(
                Failure(
                    run["id"],
                    run["run_attempt"],
                    job["name"],
                    kind,
                    run["head_sha"],
                    run["head_branch"] or "",
                    run["updated_at"][:10],
                    tests,
                )
            )
        published = is_release(run) or (workflow(run) == PACKAGES and self.linux_published(run))
        limit = ATTEMPTS_PUBLISHED if published else ATTEMPTS
        decision = decide(
            failures,
            run["run_attempt"],
            limit,
            self.failures,
            functools.cache(lambda: self.github.failed_before(run)),
            functools.cache(lambda: self.github.changed(run)),
        )
        decision.needs_mac = any(on_mac(job) for job in bad)
        return decision

    def owner(self, run: dict, runs: list[dict]) -> int:
        """The one night of this commit that may go on: two would upload two builds of a version."""
        # A short night proves less than a full run, so neither stands in for the other.
        same = ("head_sha", "display_title")
        twins = [r for r in runs if is_night(r) and all(r[key] == run[key] for key in same)]
        worked = [r for r in twins if r["conclusion"] != "success" or self.passed(r, "Web UI")]
        if len(worked) < 2:
            return run["id"]
        return max(worked, key=lambda r: (self.linux_published(r), r["id"]))["id"]

    def stale(self, run: dict, runs: list[dict]) -> str:
        """Why nobody waits for ``run`` any more, or nothing."""
        if is_release(run):
            return ""
        if is_night(run):
            # A night that found nothing to do builds no web page and replaces nothing.
            later = [r for r in runs if is_night(r) and r["id"] > run["id"]]
            if any(is_twin(run, r) for r in runs):
                return "another run of this commit is active"
            if self.owner(run, runs) != run["id"]:
                return LOST_VERSION
            took_over = any(r["status"] != "completed" or self.passed(r, "Web UI") for r in later)
            if took_over and not self.linux_published(run):
                return "a newer night took over"
            return ""
        if newer(run, runs):
            return "a newer run took over"
        return "" if self.github.is_tip(run) else "the branch moved on"

    def note_flaky(self, runs: list[dict]) -> None:
        """A failure that a restart did not repeat was flaky."""
        latest = {run["id"]: run for run in runs if run["status"] == "completed"}
        for failure in self.failures:
            run = latest.get(failure.run)
            if failure.outcome != "restarted" or not run or run["run_attempt"] <= failure.attempt:
                continue
            try:
                jobs = self.jobs(run)
            except ApiError as error:
                self.say(run, f"left for the next sweep, {error}")
                continue
            for job in jobs:
                if job["name"] == failure.job and job["conclusion"] == "success":
                    failure.outcome = (
                        "crashed once, look at it" if (failure.kind == CRASHED) else "flaky"
                    )

    def release_waits_for_macs(self, runs: list[dict]) -> bool:
        # GitHub lists no job that still waits for another one, so ask for the end of the lane.
        return any(
            is_release(run)
            and run["status"] != "completed"
            and not any(j["name"] == "Mac lane" and j["conclusion"] for j in self.jobs(run))
            for run in runs
        )

    def holds_macs(self, run: dict) -> bool:
        return any(on_mac(job) and job["status"] != "completed" for job in self.jobs(run))

    def night_needs_macs(self, runs: list[dict]) -> bool:
        now = datetime.datetime.now(datetime.timezone.utc)
        return any(
            is_night(run)
            and run["status"] != "completed"
            and (now - _time(run["created_at"])).total_seconds() < NIGHT_HOLDS_MACS_HOURS * 3600
            and self.holds_macs(run)
            for run in runs
        )

    def make_room(self, runs: list[dict]) -> None:
        for run in runs:
            if run["status"] == "completed" or workflow(run) not in (CI, FULL) or on_develop(run):
                continue
            try:
                if not self.holds_macs(run):
                    continue
            except ApiError as error:
                self.say(run, f"left for the next sweep, {error}")
                continue
            self.parked[str(run["id"])] = run["run_attempt"]
            self.say(run, "to stop, a release needs the Macs")

    def stop(self) -> None:
        if not self.parked or not self.release_waits_for_macs(self.github.runs(DAYS)):
            return
        for number, attempt in self.parked.items():
            try:
                run = self.github.run(int(number))
                if (
                    run["status"] != "completed"
                    and run["run_attempt"] == attempt
                    and self.holds_macs(run)
                    and self.github.cancel(run)
                ):
                    self.say(run, "stopped until the release has its Macs")
            except ApiError as error:
                self.lines.append(f"- run {number} not stopped, {clean(error)}")

    def unpark(self, runs: list[dict]) -> None:
        for number, attempt in list(self.parked.items()):
            try:
                run = self.github.run(int(number))
                if run["run_attempt"] == attempt:
                    if run["status"] != "completed":
                        continue
                    if reason := self.stale(run, runs):
                        self.say(run, f"stays stopped, {reason}")
                    # Without a cancelled job it ended before the stop, and restart() judges it.
                    elif any(job["conclusion"] == "cancelled" for job in self.jobs(run)):
                        if self.left == 0:
                            self.say(run, "waits for the next sweep")
                            continue
                        if self.github.restart(run):
                            self.left -= 1
                            self.say(run, "restarted, the release has its Macs")
            except ApiError as error:
                self.lines.append(f"- run {number} not restarted, {clean(error)}")
                if "HTTP 404" not in str(error):
                    continue
            del self.parked[number]
            self.write()

    def restart(self, runs: list[dict]) -> bool:
        """True when a release waits for a Mac, also after a restart."""
        todo = []
        for run in runs:
            if run["status"] != "completed" or run["conclusion"] not in ("failure", "cancelled"):
                continue
            key = f"{run['id']}.{run['run_attempt']}"
            if key in self.seen or str(run["id"]) in self.parked:
                continue
            try:
                if reason := self.stale(run, runs):
                    # For good: the other run leaves the list of runs before this one.
                    if not is_night(run) or reason == LOST_VERSION:
                        self.seen[key] = "stale"
                    continue
                decision = self.judge(run)
            except ApiError as error:
                self.say(run, f"left for the next sweep, {error}")
                continue
            if decision.restart:
                pull = self.github.pull(run)
                urgent = bool(pull and "urgent" in pull["labels"])
                todo.append((rank(run, urgent), decision.unclear, run["created_at"], run, decision))
                continue
            self.seen[key] = decision.reason
            for failure in decision.failures:
                failure.outcome = failure.kind if failure.kind != TEST else "real"
            self.failures += decision.failures
            self.say(run, f"no restart, {decision.reason}")

        release = self.release_waits_for_macs(runs)
        night = self.night_needs_macs(runs)
        unclear_left = UNCLEAR_RESTARTS
        for level, unclear, _, run, decision in sorted(
            todo, key=lambda item: (item[1] and item[0] > 1, *item[:3])
        ):
            if decision.needs_mac and ((release and level > 0) or (night and level >= 3)):
                self.say(run, "waits, a night or a release needs the Macs")
                night |= level == 1
                continue
            if self.left == 0 or (unclear and unclear_left == 0):
                self.say(run, "waits for the next sweep")
                continue
            key = f"{run['id']}.{run['run_attempt']}"
            try:
                restarted = self.github.restart(run)
            except ApiError as error:
                self.say(run, f"not restarted, {error}")
                continue
            if restarted:
                release |= level == 0 and decision.needs_mac
                night |= level == 1 and decision.needs_mac
                self.left -= 1
                unclear_left -= unclear
                for failure in decision.failures:
                    failure.outcome = "restarted"
                self.failures += decision.failures
                self.seen[key] = "restarted"
                self.write()
                self.say(run, f"restarted, {decision.reason}")
        return release

    def sweep(self) -> None:
        runs = self.github.runs(DAYS)
        self.note_flaky(runs)
        if self.restart(runs):
            self.make_room(runs)
        else:
            self.unpark(runs)
        self.write()


def _time(value: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("sweep")
    command.add_argument("--dry-run", action="store_true")
    command.add_argument("--record", type=Path, default=Path("sweep-record.json"))
    command = commands.add_parser("stop")
    command.add_argument("--dry-run", action="store_true")
    command.add_argument("--record", type=Path, default=Path("sweep-record.json"))
    command = commands.add_parser("verdict")
    command.add_argument("run", type=int)
    command.add_argument("--record", type=Path, default=Path("sweep-record.json"))
    args = parser.parse_args()

    record = json.loads(args.record.read_text()) if args.record.is_file() else {}
    if args.command == "verdict":
        github = GitHub()
        decision = Sweep(github, record, lambda _: None).judge(github.run(args.run))
        print(f"{'restart' if decision.restart else 'no restart'}: {clean(decision.reason)}")
        return 0
    sweep = Sweep(
        GitHub(args.dry_run),
        record,
        lambda new: None if args.dry_run else args.record.write_text(json.dumps(new, indent=1)),
    )
    if calls_left() < CALLS_TO_LEAVE:
        print("Too few API calls are left in this hour.")
        return 0
    try:
        if args.command == "stop":
            sweep.stop()
        else:
            sweep.sweep()
    finally:
        print("\n".join(sweep.lines) or "Nothing to do.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
