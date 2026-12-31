#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Decide what a Packages run does, and print it as job outputs.

``run``: false when nothing is left to do.
``tests``: run the long tests too. A release builds a commit that a full run has proven.
``full``: false on a short night, which proves no release.
``upload``: publish the files.
``version``, ``native-version``, ``native-published``: what to build, and whether PyPI
has the native package already.
With ``last-proven`` it prints the newest commit that passed both lanes.
"""

from __future__ import annotations

import datetime
import json
import os
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

from github_api import api

HERE = Path(__file__).parent
MAIN = "dftracer-utils"
NATIVE = "dftracer-utils-native"
WORKFLOW = "python-publish.yaml"
LANES = {"Linux lane", "Mac lane"}
DEVELOP = "refs/heads/develop"
SHIPPED = (
    "CMakeLists.txt pyproject.toml cmake src include python web VERSION README.md LICENSE NOTICE "
    "THIRD-PARTY-NOTICES.md scripts/ci .github/actions/wheel-build .github/workflows/wheel.yml "
    ".github/workflows/python-publish.yaml :(exclude)scripts/ci/local"
).split()
NOT_TEXT = [".", *(f":(exclude,glob){glob}" for glob in ("*.md", "docs/**/*.md", "docs/**/*.rst"))]


def git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, stdout=subprocess.PIPE, text=True).stdout


def git_ok(*args: str) -> bool:
    return subprocess.run(["git", *args], stderr=subprocess.DEVNULL, check=False).returncode == 0


def script(*args: str) -> str:
    return subprocess.run(
        [HERE / args[0], *args[1:]], check=True, stdout=subprocess.PIPE, text=True
    ).stdout.strip()


def published(project: str, version: str, lane: str = "all") -> str:
    return script("packaging.py", "published", project, version, "--lane", lane)


def runs(event: str) -> list[dict]:
    path = f"actions/workflows/{WORKFLOW}/runs?event={event}&per_page=100"
    return api(path, ".workflow_runs[] | {id, head_sha, status, display_title}")


def title(run: int) -> str:
    return api(f"actions/runs/{run}", ".display_title")[0]


def is_short(name: str) -> bool:
    return name.endswith("(short)")


def lanes_passed(run: int) -> bool:
    """The conclusion of a run is no proof: one that had nothing to do is a success too."""
    jobs = api(f"actions/runs/{run}/jobs?per_page=100", ".jobs[] | {name, conclusion}", pages=True)
    return LANES <= {job["name"] for job in jobs if job["conclusion"] == "success"}


def proven(short: bool = False) -> bool:
    """A full run passed both lanes on HEAD, or on an ancestor with only docs text changed since.

    With ``short`` a short night counts too.
    """
    for run in [*runs("schedule"), *runs("workflow_dispatch")]:
        sha = run["head_sha"]
        if (
            (short or not is_short(run["display_title"]))
            and git_ok("merge-base", "--is-ancestor", sha, "HEAD")
            and git_ok("diff", "--quiet", sha, "HEAD", "--", *NOT_TEXT)
            and lanes_passed(run["id"])
        ):
            print(f"Both lanes passed at {sha}, run {run['id']}")
            return True
    return False


def last_proven() -> str:
    """The newest ancestor of HEAD that passed both lanes in any run, or nothing."""
    found = sorted([*runs("schedule"), *runs("workflow_dispatch")], key=lambda run: -run["id"])
    for run in found:
        if git_ok("merge-base", "--is-ancestor", run["head_sha"], "HEAD") and lanes_passed(
            run["id"]
        ):
            return run["head_sha"]
    return ""


def valgrind_passed() -> bool:
    since = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=8)
    path = (
        "actions/workflows/valgrind.yml/runs?branch=develop&status=success&per_page=100"
        f"&created=%3E%3D{since:%Y-%m-%dT%H:%M:%SZ}"
    )
    found = api(path, ".workflow_runs[] | {head_sha, event}")
    return any(
        run["event"] in ("schedule", "workflow_dispatch")
        and git_ok("merge-base", "--is-ancestor", run["head_sha"], "HEAD")
        for run in found
    )


def shipped_files_changed() -> bool:
    """Something changed since the last nightly that has all its files on PyPI."""
    for tag in git("tag", "--merged", "HEAD", "--sort=-creatordate", "--list", "nightly-*").split():
        if published(MAIN, tag.removeprefix("nightly-")) == "complete":
            return not git_ok("diff", "--quiet", tag, "HEAD", "--", *SHIPPED)
    return True


def native_version(own: str, release: bool) -> str:
    """An older native package that fits HEAD and lacks no file, else a new one."""
    # The cleanup deletes dev builds, so a release must not pin one.
    tags = ["v[0-9]*"] if release else ["v[0-9]*", "nightly-*"]
    commit = script("version.sh", "native-commit")
    for tag in git(
        "tag", "--contains", commit, "--merged", "HEAD", "--sort=-creatordate", "--list", *tags
    ).split():
        candidate = tag.removeprefix("nightly-").removeprefix("v")
        if candidate != own and published(NATIVE, candidate) == "complete":
            return candidate
    return own


def plan(event: str, ref: str, sha: str, run: int, say: Callable[[str], None] = print) -> dict:
    full = not is_short(title(run))
    nothing = {"run": False}
    release = event == "release"
    own = script("version.sh")
    on_pypi = published(MAIN, own)
    if release:
        if not proven():
            raise SystemExit(
                f"::error::No full run passed both lanes on {sha}. Run: gh workflow run {WORKFLOW} "
                "--ref develop, then rerun this job."
            )
        if not valgrind_passed():
            raise SystemExit(
                "::error::Valgrind was not green on develop in the last 8 days. Run: "
                "gh workflow run valgrind.yml --ref develop, then rerun this job."
            )
        if on_pypi != "absent":
            raise SystemExit(
                f"::error::PyPI has files of {own} already. Rerun the failed jobs of the run that "
                "uploaded them, because only that run has the same build."
            )
        tests, upload = False, True
    else:
        older = [
            other
            for other in [*runs("schedule"), *runs("workflow_dispatch")]
            if other["head_sha"] == sha and other["status"] != "completed" and other["id"] < run
        ]
        if older and full and all(is_short(other["display_title"]) for other in older):
            # sweep.py starts this run again when the short night has ended.
            raise SystemExit(
                f"::error::The short night {older[0]['id']} still tests this commit. Rerun this "
                "job when it has ended."
            )
        if older:
            say(f"Run {older[0]['id']} tests this commit already.")
            return nothing
        upload = False
        if ref != DEVELOP:
            say("Only develop publishes.")
        elif git_ok("describe", "--tags", "--exact-match", "--match", "v*"):
            say("This commit is a release.")
        elif on_pypi != "absent":
            say(f"PyPI has {own} already.")
        elif not shipped_files_changed():
            say("No shipped file changed since the last complete nightly.")
        else:
            upload = True
        # An upload that failed leaves a proven commit to publish.
        tests = event != "schedule" or not proven(short=not full)
        if not tests and not upload:
            return nothing

    native = native_version(own, release)
    if native == own and upload and published(NATIVE, own) != "absent":
        raise SystemExit(
            f"::error::PyPI has files of {NATIVE} {own} already, from another run. Rerun the "
            "failed jobs of that run. A later commit also gets a new version."
        )
    return {
        "run": True,
        "tests": tests,
        "full": full,
        "upload": upload,
        "version": own,
        "native-version": native,
        "native-published": native != own,
        # An older one may lack this file, which then comes from this run.
        "native-windows-published": native != own
        and published(NATIVE, native, "windows") == "complete",
    }


def main() -> int:
    if sys.argv[1:] == ["last-proven"]:
        print(last_proven())
        return 0
    env = os.environ
    result = plan(
        env["GITHUB_EVENT_NAME"], env["GITHUB_REF"], env["GITHUB_SHA"], int(env["GITHUB_RUN_ID"])
    )
    with open(env.get("GITHUB_OUTPUT", os.devnull), "a") as out:
        for key, value in result.items():
            line = f"{key}={value if isinstance(value, str) else json.dumps(value)}"
            print(line)
            print(line, file=out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
