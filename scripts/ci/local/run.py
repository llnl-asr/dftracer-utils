#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the CI jobs of a commit in machines like GitHub's, before you push.

  run.sh setup                  check the host and make the base machines
  run.sh list                   the jobs
  run.sh short                  the jobs that find most faults of the changed files
  run.sh full                   every Linux x86 job that runs here
  run.sh mac                    the C++ tests on macOS and Linux ARM, on a Mac with Tart
  run.sh <job>...               some jobs
  run.sh repeat <test>...       some C++ tests 50 times on busy processors
  run.sh shell <system>         a shell in a new machine, such as ubuntu-22.04
  run.sh show                   show the results of a pushed commit as checks on GitHub
  run.sh clean                  delete what your ended runs left

Settings:
  DFTRACER_UTILS_CI_HOME  a new folder for the caches and logs, and on a Mac for all of Tart.
  DFTRACER_UTILS_CI_HOST  <ssh host>:<that folder there>, to run on another Linux host.

Each job may write to the caches, so run only commits that you trust.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import contextlib
import fcntl
import os
import re
import shlex
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple

import lxd
import tart
from shared import HERE, STOP, delete_old, out, say

# main() takes `tart` for the jobs of a Mac.
machines = lxd

PYTHON_PATHS = (
    "python/",
    "tests/python/",
    "pyproject.toml",
    "scripts/run_python_tests.py",
    "js/test/builder_golden.json",
)
PYTHON_CODE = ("src/dftracer/utils/python/", "src/dftracer/utils/dataframe/")
RISKY = re.compile(
    r"^((include|src)/dftracer/utils|tests)/((memory|coro|runtime|store|fileio)/"
    r"|(common|dataframe)/.*(spill|memory|cap_gaps|query_run)|trace/.*memory)|^cmake/|^tests/[^/]*\.(h|cpp)$"
    r"|^\.github/workflows/(test|sanitizers)\.yml$"
    r"|^scripts/ci/(start_sccache|jobs/(common|sanitizer|test))\.sh$"
)
WASM = re.compile(
    r"^(tests/wasm|cmake|js|src/dftracer/utils/wasm)/|^CMakePresets\.json$|/memory/heap|/common/platform_compat\.h$"
    r"|/dstd/(bits|int128|rename|file_lock|browser_storage)\.|/dataframe/exec/parts\.h$"
    r"|^\.github/workflows/wasm\.yml$"
    r"|^scripts/ci/(install_emsdk|start_sccache|jobs/(common|wasm))\.sh$"
)


# The longest text that GitHub takes for a status.
DESCRIPTION_SIZE = 140
PUBLIC = re.compile(
    r"\d+% tests passed(, \d+ tests failed)? out of \d+"
    r"|(\d+ (passed|failed|errors?|skipped|deselected|xfailed|xpassed|warnings?|rerun)(, |$))+"
    r"|red: (\w+(/\w+)*|tests/[\w/]+\.py(::\w+)*)"
)
ROW = re.compile(r"([\w-]+)\t([\w ]+)\t(\d+ min)\t([^\t]*)\t(\d+\.\d{3})")


class Job(NamedTuple):
    name: str
    system: str
    python: str
    disk_gb: int
    groups: list[str]
    steps: list[str]
    command: str
    # What to give run.sh to start it again, when it is not the name.
    again: str = ""


class Result(NamedTuple):
    job: str
    state: str
    minutes: float
    summary: str
    log: Path


def read_jobs() -> dict[str, Job]:
    jobs = {}
    for line in (HERE / "jobs.tsv").read_text().splitlines():
        if line and not line.startswith("#"):
            name, system, python, disk, groups, steps, command = line.split("\t")
            jobs[name] = Job(
                name, system, python, int(disk), groups.split(","), steps.split(","), command
            )
    return jobs


# Which jobs a change needs.


def changed_files(commit: str) -> list[str]:
    base = out("git", "merge-base", "origin/develop", commit).strip()
    return out("git", "diff", "--name-only", base, commit).splitlines()


def short_jobs(files: list[str], jobs: dict[str, Job]) -> list[str]:
    groups = {"always"}
    if any(name.startswith(PYTHON_PATHS + PYTHON_CODE) for name in files):
        groups.add("python")
    if any(RISKY.match(name) for name in files):
        groups |= {"risky", "timing"}
    if any(WASM.search(name) for name in files):
        groups.add("wasm")
    return [name for name, job in jobs.items() if groups & set(job.groups)]


def environment(job: Job, commit: str) -> dict[str, str]:
    at = machines.folders(job.system)
    cache = at.cache
    # em++ is a script and new in each machine, so the pinned version stands for the compiler.
    emscripten = {
        "CCACHE_COMPILERCHECK": "content",
        "CCACHE_EXTRAFILES": f"{at.work}/scripts/ci/install_emsdk.sh",
    }
    brew = "/opt/homebrew/bin:" if job.system.startswith("macos") else ""
    return {
        **(emscripten if job.name == "wasm" else {}),
        "CI": "true",
        "HOME": at.home,
        "USER": Path(at.home).name,
        "LANG": "C.UTF-8",
        "PATH": f"/opt/python-{job.python}/bin:{at.home}/.local/bin:{brew}"
        "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "CMAKE_POLICY_VERSION_MINIMUM": "3.5",
        **{f"CMAKE_{language}_COMPILER_LAUNCHER": "ccache" for language in ("C", "CXX", "ASM")},
        "CCACHE_DIR": f"{cache}/ccache",
        "DFTRACER_UTILS_DEPS_PREFIX": f"{at.work}/.deps",
        "UV_CACHE_DIR": f"{cache}/uv",
        "PIP_CACHE_DIR": f"{cache}/pip",
        "npm_config_cache": f"{cache}/npm",
        "UV_HTTP_RETRIES": "6",
        "DEBIAN_FRONTEND": "noninteractive",
        # Git reads each file for the version, which is slow on a busy host.
        "SETUPTOOLS_SCM_SUBPROCESS_TIMEOUT": "600",
        "CI_WORK": at.work,
        "CI_REPO": at.repo,
        "CI_CACHE": cache,
        "CI_DEPS_CACHE": f"{cache}/{job.system}/deps",
        "CI_SKIP_TESTS": tart.HEAVY_TESTS if job.system in tart.SYSTEMS else "",
        "COMMIT": commit,
    }


CHECKOUT = """set -euo pipefail
git init -q "$CI_WORK"
cd "$CI_WORK"
git config --global --add safe.directory '*'
echo "$CI_REPO/objects" > .git/objects/info/alternates
git fetch -q "$CI_REPO" 'refs/tags/*:refs/tags/*'
git checkout -q --detach "$COMMIT"
mkdir -p .cpmsource .deps web/dist "$CI_CACHE/cpmsource" "$CI_DEPS_CACHE"
shopt -s nullglob
for pack in "$CI_DEPS_CACHE"/*.tar; do tar -xf "$pack" -C .deps; done
for pack in "$CI_CACHE"/cpmsource/*/*.tar; do
  folder=".cpmsource/$(basename "$(dirname "$pack")")"
  mkdir -p "$folder"
  tar -xf "$pack" -C "$folder"
done
"""

# Without them the build embeds an empty page and says so only in its log.
PAGES = """set -euo pipefail
pages="$CI_CACHE/web/$(git rev-parse HEAD:web)"
cp "$pages/index.html" "$pages/api.html" web/dist/
"""

# Another machine may save the same folder now or copy it, so a rename makes each one appear at once.
# Perl has the plain rename of both systems: mv of macOS moves into a folder that is there.
PUBLISH = """set -euo pipefail
mkdir -p "$CI_CACHE/.tmp"
stage="$(mktemp -d "$CI_CACHE/.tmp/XXXXXX")"
trap 'rm -rf "$stage"' EXIT
publish() {
  mkdir -p "$(dirname "$2")"
  perl -e 'exit !rename($ARGV[0], $ARGV[1])' "$1" "$2" || rm -rf "$1"
}
"""

# One file for each package, as a shared folder of Tart is slow with many small ones.
SAVE = (
    PUBLISH
    + """
shopt -s nullglob
export COPYFILE_DISABLE=1
save() {
  if [[ ! -e "$2" ]]; then
    tar --no-xattrs -cf "$stage/new" -C "$(dirname "$1")" "$(basename "$1")"
    publish "$stage/new" "$2"
  fi
}
for path in .deps/*; do save "$path" "$CI_DEPS_CACHE/$(basename "$path").tar"; done
for path in .cpmsource/*/*; do save "$path" "$CI_CACHE/cpmsource/${path#.cpmsource/}.tar"; done
"""
)

WEB = (
    PUBLISH
    + """
tree="$(git rev-parse HEAD:web)"
cd web
npm ci
npm run build
mkdir "$stage/pages"
cp dist/index.html dist/api.html "$stage/pages/"
publish "$stage/pages" "$CI_CACHE/web/$tree"
"""
)


def execute(machine: str, job: Job, script: str, log: Path, commit: str) -> int:
    go = 'cd "$HOME"\n' if script == CHECKOUT else 'cd "$CI_WORK"\n'
    start = machines.command(machine, job.system, environment(job, commit))
    with log.open("a") as output:
        return subprocess.run(
            [*start, "bash", "-c", go + script],
            check=False,
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        ).returncode


def add_runner_files(machine: str, job: Job, log: Path, commit: str) -> None:
    """A commit from before these scripts gets those of the runner."""
    # On a Mac also one that cannot leave out the tests that write most.
    skips = "grep -qs CI_SKIP_TESTS scripts/ci/jobs/test.sh"
    old = machines is tart and execute(machine, job, skips, log, commit)
    for folder in ("jobs", "local"):
        if old or execute(machine, job, f"[ -e scripts/ci/{folder} ]", log, commit):
            at = machines.folders(job.system)
            machines.push(machine, HERE.parent / folder, f"{at.work}/scripts/ci")


def summarize(log: Path) -> str:
    """The counts of ctest, pytest and node, and the first tests that failed."""
    text = log.read_text(errors="replace")
    found = re.findall(r"^\d+% tests passed(?:, \d+ tests failed)? out of \d+", text, re.M)
    found += re.findall(r"^=+ (\d+ (?:passed|failed|error|skipped).*?) in [\d.]+s", text, re.M)
    for passed, failed in re.findall(r"^\S+ pass (\d+)\n\S+ fail (\d+)$", text, re.M):
        found.append(f"{failed} failed, {passed} passed")
    found += re.findall(r"^written by the tests: .*", text, re.M)
    # The list at the end of ctest. It names a skipped test in the same way.
    failed = re.findall(r"^\s*\d+ - (\S+) \((?!Skipped|Disabled)[^)]*\)", text, re.M)
    failed += re.findall(r"^(?:FAILED|ERROR) (tests/\S+)", text, re.M)
    return "; ".join(found + [f"red: {name}" for name in list(dict.fromkeys(failed))[:8]])


def run_steps(machine: str, job: Job, commit: str, log: Path) -> str:
    """Runs a job in its machine and returns its state."""
    if execute(machine, job, CHECKOUT, log, commit):
        return "broken"
    if job.name != "web" and execute(machine, job, PAGES, log, commit):
        return "broken"
    add_runner_files(machine, job, log, commit)
    # TSan stops at the random addresses that the kernel of a newer host gives.
    fixed = " tsan" in job.command and not job.system.startswith("macos")
    command = f"setarch -R {job.command}" if fixed else job.command
    for step in job.steps:
        if step == "run" and job.name != "web":
            execute(machine, job, SAVE, log, commit)
            machines.start_tests(machine)
        with log.open("a") as output:
            output.write(f"\n===== {job.name}: {step}\n")
        if execute(machine, job, command.replace("{}", step), log, commit):
            return f"red in {step}"
    if "build" not in job.steps and job.name != "web":
        execute(machine, job, SAVE, log, commit)
    return "green"


def row(result: Result) -> str:
    return f"{result.job}\t{result.state}\t{result.minutes:.0f} min\t{result.summary}"


def run_job(home: Path, folder: Path, job: Job, commit: str) -> Result:
    log = folder / f"{job.name}.log"
    log.write_text("")
    start = time.monotonic()
    state = "broken"
    try:
        with machines.new_machine(home, job.system, job.disk_gb) as machine:
            start = time.monotonic()
            say(f"{job.name}: started")
            state = run_steps(machine, job, commit, log)
            with log.open("a") as output:
                output.write(machines.report(machine, job.system))
    except (RuntimeError, OSError) as error:
        with log.open("a") as output:
            output.write(f"\n{error}\n")
        if not STOP.is_set():
            say(f"{job.name}: {error}")
    if STOP.is_set():
        state = "stopped"
    result = Result(job.name, state, (time.monotonic() - start) / 60, summarize(log), log)
    with (folder / "result.tsv").open("a") as results:
        # A run that was killed may leave a part of a row, so each one starts on its own line.
        results.write(f"\n{row(result)}\t{time.time():.3f}\n")
    say(f"{job.name}: {state} after {result.minutes:.0f} min. {result.summary}")
    return result


def build_web(home: Path, folder: Path, commit: str) -> None:
    tree = out("git", "rev-parse", f"{commit}:web", cwd=home / "repo.git").strip()
    if (home / "cache" / "web" / tree).is_dir():
        return
    job = Job("web", machines.WEB_SYSTEM, "3.12", 2, [], ["run"], WEB)
    result = run_job(home, folder, job, commit)
    if result.state != "green":
        sys.exit(f"the web pages did not build, see {result.log}")


def run_here(home: Path, commit: str, jobs: list[Job], note: str) -> int:
    machines.check_host(home)
    runs = home / "runs"
    for old in (runs, home / "remote"):
        delete_old(old)
    machines.begin(home)
    folder = runs / f"{commit[:12]}-{time.strftime('%m%d-%H%M%S')}-{os.getpid()}"
    folder.mkdir()
    say(f"{len(jobs)} jobs on {commit[:12]}, logs in {folder}")
    try:
        build_web(home, folder, commit)
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(jobs)) as pool:
            running = [pool.submit(run_job, home, folder, job, commit) for job in jobs]
            try:
                results = [job.result() for job in running]
            finally:
                # The pool waits for its threads, and a job ends with its machine.
                if any(not job.done() for job in running):
                    say("stopping: deleting the machines of this run")
                    machines.stop_all()
    except KeyboardInterrupt:
        machines.stop_all()
        raise
    print("\n" + "\n".join(row(result) for result in results) + f"\n{note}")
    red = [result for result in results if result.state != "green"]
    words = {job.name: job.again or job.name for job in jobs}
    for result in red:
        print(f"red: {result.job}, log {result.log}")
        print(f"  again: scripts/ci/local/run.sh {words[result.job]} --commit {commit[:12]}")
    return 1 if red else 0


def public(summary: str) -> str:
    """The counts and the names of tests in a summary, and no other text of the log."""
    parts = [part.split("[")[0] for part in summary.split("; ")]
    return "; ".join(part for part in parts if PUBLIC.fullmatch(part))


def statuses(rows: list[str], jobs: dict[str, Job]) -> dict[str, tuple[str, str]]:
    """The GitHub state and text of each job, from the rows of its runs."""
    found: dict[str, tuple[str, str]] = {}
    failures: dict[str, int] = {}
    whole = [match.groups() for line in rows if (match := ROW.fullmatch(line))]
    for name, state, minutes, summary, _ in sorted(whole, key=lambda fields: float(fields[4])):
        # A broken or stopped job says nothing of the commit.
        if name not in jobs or not state.startswith(("green", "red")):
            continue
        earlier = failures.get(name, 0)
        text = f"{state} after {minutes}"
        if earlier:
            text += f" ({earlier} red before)"
        if state != "green":
            failures[name] = earlier + 1
        found[name] = (
            "success" if state == "green" else "failure",
            f"{text}. {public(summary)}"[:DESCRIPTION_SIZE].rstrip(),
        )
    return found


def show(places: list[tuple[list[str], str]], commit: str, jobs: dict[str, Job]) -> int:
    """Puts the results of a commit on GitHub, from each folder of runs and the shell to it."""
    rows = []
    for shell, home in places:
        script = (
            f"cd {shlex.quote(home)}/runs && "
            f"find . -path './{commit[:12]}-*/result.tsv' -user \"$(id -u)\" -exec cat {{}} +"
        )
        rows += out(*shell, f"bash -c {shlex.quote(script)}").splitlines()
    found = statuses(rows, jobs)
    if not found:
        sys.exit(f"no job of {commit[:12]} has ended here")
    api = ["gh", "api", "--silent"]
    if subprocess.run([*api, f"repos/{{owner}}/{{repo}}/commits/{commit}"], check=False).returncode:
        sys.exit(f"GitHub did not find {commit[:12]}. Push it first.")
    for name, (state, text) in found.items():
        out(*api, f"repos/{{owner}}/{{repo}}/statuses/{commit}", "-f", f"state={state}",
            "-f", f"context=local/{name}", "-f", f"description={text}")  # fmt: skip
        say(f"local/{name}: {text}")
    return 0


def setup(home: Path, systems: list[str]) -> None:
    machines.check_host(home)
    for system in systems or list(machines.SYSTEMS):
        machines.ensure_base(home, system)
        say(f"{system}: ready")


def shell(home: Path, system: str, commit: str) -> int:
    machines.check_host(home)
    job = Job("shell", system, "3.12", 20, [], [], "")
    log = home / "runs" / f"shell-{os.getpid()}.log"
    with machines.new_machine(home, system, job.disk_gb) as machine:
        if execute(machine, job, CHECKOUT, log, commit):
            sys.exit(f"could not check out {commit}, see {log}")
        add_runner_files(machine, job, log, commit)
        log.unlink()
        # Ctrl-C is for the commands in the shell.
        signal.signal(signal.SIGINT, lambda *_: None)
        start = machines.command(machine, system, environment(job, commit), tty=True)
        return subprocess.run(
            [*start, "bash", "-c", 'cd "$CI_WORK" && exec bash'], check=False
        ).returncode


MARK = "a folder of scripts/ci/local/run.py"


def mark_home(shell: list[str], home: str) -> None:
    """Takes an empty folder for these runs, because they delete old files in it."""
    # One line, for any login shell. Another run may write the mark at this moment.
    marked = f'[ "$(cat .dftu-ci 2>/dev/null)" = "{MARK}" ]'
    script = (
        f'cd {shlex.quote(home)} || exit 1; {marked} && exit 0; files="$(ls -A)" || exit 1; '
        f'[ -n "$files" ] || (set -C; echo "{MARK}" > .dftu-ci) 2>/dev/null; '
        f"{marked} || {{ sleep 1; {marked}; }}"
    )
    if subprocess.run([*shell, f"bash -c {shlex.quote(script)}"], check=False).returncode:
        sys.exit(f"{home} holds other files than those of these runs. Give them a new folder.")


# The commit goes to a bare repository of the runs, which is not a place to publish.


@contextlib.contextmanager
def locked_folder(folder: Path) -> Iterator[None]:
    """The lock that flock(1) takes on a folder."""
    lock = os.open(folder, os.O_RDONLY)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield
    finally:
        os.close(lock)


def under_lock(home: str, script: str) -> str:
    """A command for any login shell of the other host."""
    return f"flock {home} bash -c {shlex.quote(script)}"


def fetch_commit(repo: Path, commit: str) -> None:
    source = out("git", "rev-parse", "--path-format=absolute", "--git-common-dir").strip()
    with locked_folder(repo.parent):
        if not (repo / "HEAD").exists():
            out("git", "init", "-q", "--bare", str(repo))
        out("git", "-c", "gc.auto=0", "fetch", "-q", "--force", source,
            # The tags of the versions. V0.0.8 and v0.0.8 are one file on the disk of a Mac.
            f"{commit}:refs/ci/{commit}", "refs/tags/v*:refs/tags/v*",
            "refs/tags/nightly-*:refs/tags/nightly-*", cwd=repo)  # fmt: skip


def refs(text: str) -> dict[str, str]:
    return dict(line.split() for line in text.splitlines())


def send_commit(ssh: list[str], home: str, commit: str) -> None:
    """Sends the commit, and the tags that the version of the package comes from."""
    repo = f"{home}/repo.git"
    names = "for-each-ref --format='%(refname) %(objectname)' refs/"
    there = refs(out(*ssh, f"git -C {repo} {names}"))
    here = refs(out("git", *shlex.split(names + "tags")))
    new = {name: value for name, value in here.items() if there.get(name) != value}
    if f"refs/ci/{commit}" not in there:
        new[f"refs/ci/{commit}"] = commit
    if not new:
        return
    check = subprocess.run(
        ["git", "cat-file", "--batch-check=%(objectname) %(objecttype)"],
        input="\n".join(there.values()), stdout=subprocess.PIPE, text=True, check=True,
    )  # fmt: skip
    known = {line.split()[0] for line in check.stdout.splitlines() if not line.endswith("missing")}
    wanted = [*(set(new.values()) - known), *(f"^{old}" for old in known)]
    with tempfile.TemporaryFile() as pack:
        subprocess.run(
            ["git", "pack-objects", "--revs", "--stdout", "-q"],
            input="\n".join(wanted).encode(), stdout=pack, check=True,
        )  # fmt: skip
        pack.seek(0)
        update = shlex.quote("".join(f"update {name} {value}\n" for name, value in new.items()))
        subprocess.run(
            [*ssh, under_lock(home, f"git -C {repo} index-pack --stdin --fix-thin > /dev/null && "
                              f"printf %s {update} | git -C {repo} update-ref --stdin")],
            stdin=pack, check=True,
        )  # fmt: skip


def without_caches(entry: tarfile.TarInfo) -> tarfile.TarInfo | None:
    return None if "__pycache__" in entry.name else entry


def over_ssh(host: str, home: str, arguments: list[str], commit: str, tty: bool) -> int:
    ssh = ["ssh", "-o", "ServerAliveInterval=30", host]
    quoted = shlex.quote(home)
    out(*ssh, f"mkdir -p {quoted}")
    mark_home(ssh, home)
    out(*ssh, f"mkdir -p {quoted}/remote")
    files = out(
        *ssh,
        under_lock(
            quoted, f"git init -q --bare {quoted}/repo.git && mktemp -d {quoted}/remote/XXXXXX"
        ),
    ).strip()
    if commit:
        send_commit(ssh, quoted, commit)
    here = shlex.quote(files)
    with subprocess.Popen([*ssh, f"tar -xf - -C {here}"], stdin=subprocess.PIPE) as unpack:
        assert unpack.stdin
        with tarfile.open(fileobj=unpack.stdin, mode="w|") as archive:
            for name in ("jobs", "local"):
                archive.add(HERE.parent / name, name, filter=without_caches)
    if unpack.returncode:
        sys.exit("could not copy the runner to the host")
    again = f"DFTRACER_UTILS_CI_HOME={quoted} python3 {here}/local/run.py {shlex.join(arguments)}"
    if tty:
        script = f"{again}; code=$?; rm -r {here}; exit $code"
        return subprocess.run(
            [*ssh[:1], "-t", *ssh[1:], f"bash -c {shlex.quote(script)}"], check=False
        ).returncode
    # The run goes on when the connection ends, and Ctrl-C stops it.
    inner = f"trap : TERM; echo $$ > pid; {again}; echo $? > code"
    script = (
        f"cd {here}; touch log; setsid -w bash -c {shlex.quote(inner)} > log 2>&1 < /dev/null & pid=$!; "
        f"tail -n +1 -F --pid=$pid log 2>/dev/null; "
        f"if [ -e code ]; then code=$(cat code); rm -r {here}; exit $code; fi; exit 1"
    )
    try:
        return subprocess.run([*ssh, f"bash -c {shlex.quote(script)}"], check=False).returncode
    except KeyboardInterrupt:
        say(f"stopping the run on {host}")
        stop = (
            f"cd {here} || exit 0; for _ in 1 2 3 4 5 6; do [ -s pid ] && break; sleep 1; done; "
            "[ -e code ] || kill -TERM -- -$(cat pid)"
        )
        subprocess.run([*ssh, f"bash -c {shlex.quote(stop)}"], check=False)
        raise


def stop_on_signal(number: int, _frame: object) -> None:
    raise KeyboardInterrupt(number)


def check_arguments(parser: argparse.ArgumentParser, what: str, rest: list[str]) -> None:
    if what in ("list", "short", "full", "mac", "show", "clean") and rest:
        parser.error(f"{what} takes no more names")
    if what == "repeat" and not rest:
        parser.error("repeat needs the name of a C++ test, such as coro/test_monitor")
    if what in ("setup", "shell"):
        systems = [*lxd.SYSTEMS, *tart.SYSTEMS]
        unknown = set(rest) - set(systems)
        if unknown or (what == "shell" and len(rest) != 1):
            parser.error(f"{what} takes {' or '.join(systems)}")


def main() -> int:
    global machines
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "what", nargs="+", help="setup, list, short, full, mac, repeat, shell, show, clean or jobs"
    )
    parser.add_argument(
        "--commit", default="HEAD", help="a commit, not the changes of the work tree"
    )
    parser.add_argument("--preset", default="tests", help="of repeat, such as tsan")
    parser.add_argument("--count", type=int, default=50, help="of repeat")
    systems_of_repeat = [*lxd.SYSTEMS, *tart.SYSTEMS]
    parser.add_argument(
        "--system", default="ubuntu-24.04", choices=systems_of_repeat, help="of repeat"
    )
    options = parser.parse_args()
    for number in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, stop_on_signal)
    jobs = read_jobs()
    what, rest = options.what[0], options.what[1:]
    check_arguments(parser, what, rest)

    if what == "list":
        for job in jobs.values():
            print(f"{job.name:16} {job.system}  {','.join(job.groups)}")
        return 0

    commit = "" if what in ("setup", "clean") else options.commit
    if commit and not re.fullmatch(r"[0-9a-f]{40}", commit):
        commit = out("git", "rev-parse", f"{commit}^{{commit}}").strip()
        if options.commit == "HEAD" and out("git", "status", "--porcelain").strip():
            say("the changes that are not committed are left out")

    names = options.what
    if what == "short":
        names = short_jobs(changed_files(commit), jobs)
    elif what in ("full", "mac"):
        names = [name for name, job in jobs.items() if what in job.groups]
    if what not in ("setup", "shell", "show", "clean", "repeat"):
        unknown = [name for name in names if name not in jobs]
        if unknown:
            sys.exit(f"no job {' '.join(unknown)}, see run.sh list")

    remote = os.environ.get("DFTRACER_UTILS_CI_HOST", "")
    home_name = os.environ.get("DFTRACER_UTILS_CI_HOME", "")
    if what == "show":
        places = [(["bash", "-c"], home_name)] if home_name else []
        if remote and (not home_name or sys.platform == "darwin"):
            host, _, home = remote.partition(":")
            places.append((["ssh", host], home))
        return show(places, commit, jobs)
    systems = {jobs[name].system for name in names if name in jobs} or set(rest)
    if what == "repeat":
        systems = {options.system}
    if systems & set(tart.SYSTEMS) or (
        sys.platform == "darwin" and home_name and not systems and what in ("setup", "clean")
    ):
        if sys.platform != "darwin" or systems - set(tart.SYSTEMS):
            sys.exit("The macOS and ARM jobs run only on a Mac, and apart from the others.")
        machines = tart
        heavy = [test for test in rest if what == "repeat" and re.match(tart.HEAVY_TESTS, test)]
        if heavy:
            sys.exit(
                f"{' '.join(heavy)} writes too much for the SSD of a Mac, so repeat it on Linux"
            )
    elif remote and (not home_name or sys.platform == "darwin"):
        host, _, home = remote.partition(":")
        if not home.startswith("/"):
            sys.exit("DFTRACER_UTILS_CI_HOST must be <ssh host>:<absolute path>")
        arguments = [*names, "--preset", options.preset, "--count", str(options.count)]
        arguments += ["--system", options.system]
        if commit:
            arguments += ["--commit", commit]
        code = over_ssh(host, home, arguments, commit, tty=what == "shell")
        if what in ("short", "full"):
            print(machines.NOT_COVERED)
        return code
    if not home_name:
        sys.exit("Set DFTRACER_UTILS_CI_HOME or DFTRACER_UTILS_CI_HOST, see run.sh --help")
    home = Path(home_name)
    if not home.is_dir():
        sys.exit(f"DFTRACER_UTILS_CI_HOME: no folder {home}")
    mark_home(["bash", "-c"], home_name)
    if what == "setup":
        setup(home, rest)
        return 0
    if what == "clean":
        machines.check_host(home)
        machines.clean(home)
        return 0
    if not HERE.is_relative_to(home.resolve() / "remote"):
        fetch_commit(home / "repo.git", commit)
    if what == "shell":
        try:
            return shell(home, rest[0], commit)
        except KeyboardInterrupt:
            machines.stop_all()
            raise
    if what == "repeat":
        command = "scripts/ci/local/repeat.sh {} " + shlex.join(
            [options.preset, str(options.count), *rest]
        )
        again = shlex.join(
            [*options.what, "--preset", options.preset, "--count", str(options.count),
             "--system", options.system]
        )  # fmt: skip
        steps = ["install", "build", "run"]
        chosen = [Job("repeat", options.system, "3.12", 8, [], steps, command, again)]
    else:
        chosen = [jobs[name] for name in names]
    return run_here(
        home, commit, chosen, machines.NOT_COVERED if what in ("short", "full", "mac") else ""
    )


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
