#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the CI jobs of a commit in Linux machines like GitHub's, before you push.

  run.sh setup                  check the host and make the base machines
  run.sh list                   the jobs
  run.sh short                  the jobs that find most faults of the changed files
  run.sh full                   every Linux x86 job that runs here
  run.sh <job>...               some jobs
  run.sh repeat <test>...       some C++ tests 50 times on busy processors
  run.sh shell <system>         a shell in a new machine, such as ubuntu-22.04
  run.sh clean                  delete what your ended runs left

Settings:
  DFTRACER_UTILS_CI_HOME  a new folder for the caches and logs. Needs LXD on this host.
  DFTRACER_UTILS_CI_HOST  <ssh host>:<that folder there>, to run on another Linux host.

Each job may write to the caches, so run only commits that you trust.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import contextlib
import fcntl
import hashlib
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple

HERE = Path(__file__).resolve().parent
SYSTEMS = {"ubuntu-22.04": "ubuntu:22.04", "ubuntu-24.04": "ubuntu:24.04"}
WORK = "/home/runner/work/dftracer-utils/dftracer-utils"
PREFIX = "dftu-ci-"
MINE = f"{PREFIX}{os.getuid()}-"
BASE = f"dftu-base-{os.getuid()}-"
# LVM copies a machine at once, and its ext4 is what GitHub has.
POOL = "dftu"
POOL_GB = 200
BASE_DISK_GB = 10
CPUS = 4
MEMORY_GB = 16
# A build may take more than GitHub gives. The tests never do.
BUILD_CPUS = 16
BUILD_MEMORY_GB = 32
# What a machine takes of the host at a normal moment.
SLOT_CPUS = 8
SLOT_MEMORY_GB = 24
# The machine of a test wins over a build and over other work on the host, or its times mean nothing.
TEST_WEIGHT = "1000%"
KEEP_LOG_DAYS = 7
SPARE_DISK_GB = 10
CACHE_GB = 10
CCACHE_GB = 30

NOT_COVERED = (
    "Not run here: macOS, ARM, the wheels, the package, Valgrind, the lint, naming and plugin ABI "
    "checks, the checks of the web viewer, and in `full` the two coverage jobs."
)
PYTHON_PATHS = ("python/", "tests/python/", "pyproject.toml", "scripts/run_python_tests.py")
PYTHON_CODE = ("src/dftracer/utils/python/", "src/dftracer/utils/dataframe/")
RISKY = re.compile(
    r"^((include|src)/dftracer/utils|tests)/((memory|coro|runtime|store|fileio)/"
    r"|(common|dataframe)/.*(spill|memory|cap_gaps|query_run)|trace/.*memory)|^cmake/|^tests/[^/]*\.(h|cpp)$"
    r"|^\.github/workflows/(test|sanitizers)\.yml$"
    r"|^scripts/ci/(start_sccache|jobs/(common|sanitizer|test))\.sh$"
)
WASM = re.compile(
    r"^(tests/wasm|cmake)/|^CMakePresets\.json$|/memory/heap|/common/platform_compat\.h$"
    r"|/dstd/(bits|int128|rename|file_lock)\.|/dataframe/exec/parts\.h$"
    r"|^\.github/workflows/wasm\.yml$"
    r"|^scripts/ci/(install_emsdk|start_sccache|jobs/(common|wasm))\.sh$"
)


# Set when this run ends early. No job starts a machine after that.
STOP = threading.Event()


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


def out(*command: str, cwd: Path | None = None) -> str:
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True, cwd=cwd).stdout


def say(text: str) -> None:
    print(time.strftime("%H:%M:%S"), text, flush=True)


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


# The machines.


def lxc(*args: str, check: bool = True, quiet: bool = True) -> str:
    done = subprocess.run(
        ["lxc", *args],
        check=False,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT if quiet else None,
        text=True,
        # Ctrl-C reaches only this script, which then deletes the machines.
        start_new_session=True,
    )
    if check and done.returncode:
        raise RuntimeError(f"lxc {' '.join(args)}: {done.stdout.strip()}")
    return done.stdout


def machines(prefix: str = PREFIX) -> list[dict]:
    found = json.loads(lxc("list", "--format", "json", quiet=False))
    return [machine for machine in found if machine["name"].startswith(prefix)]


@contextlib.contextmanager
def locked(name: str) -> Iterator[None]:
    """A lock that all users of the host share, because they share the LXD storage."""
    path = f"/tmp/dftu-ci-{name}.lock"
    start = time.monotonic()
    while True:
        try:
            # With O_CREAT, Linux refuses the file of another user in /tmp.
            lock = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
            break
        except PermissionError:
            # Its owner makes it readable right after this.
            if time.monotonic() > start + 5:
                raise
            time.sleep(0.1)
        except FileNotFoundError:
            with contextlib.suppress(FileExistsError):
                lock = os.open(path, os.O_RDONLY | os.O_CREAT | os.O_EXCL)
                os.fchmod(lock, 0o644)
                break
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield
    finally:
        os.close(lock)


def process(pid: str | int) -> str:
    """Names one process of this boot, also after its number is used again. Empty when it ended."""
    try:
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        # The name in parentheses may hold spaces. The start time is field 22.
        start = Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[19]
    except OSError:
        return ""
    return f"{pid}:{start}:{boot}"


def recipe() -> str:
    text = (HERE / "provision.sh").read_text() + str(BASE_DISK_GB)
    return hashlib.sha256(text.encode()).hexdigest()[:12]


def base_name(system: str) -> str:
    return f"{BASE}{system.replace('.', '-')}-{recipe()}"


def wait_for_network(machine: str) -> None:
    for _ in range(60):
        done = subprocess.run(
            ["lxc", "exec", machine, "--", "getent", "hosts", "github.com"],
            check=False,
            stdin=subprocess.DEVNULL,
            capture_output=True,
        )
        if done.returncode == 0:
            return
        time.sleep(1)
    raise RuntimeError(
        f"{machine} has no network. A firewall on the host may block the bridge lxdbr0. "
        "With firewalld: sudo firewall-cmd --permanent --zone=trusted --add-interface=lxdbr0 "
        "&& sudo firewall-cmd --reload"
    )


def host_memory_gb() -> float:
    return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30


def free_disk_gb(home: Path) -> float:
    """What a new machine can write. Call it with the lock `machines`."""
    space = json.loads(lxc("query", f"/1.0/storage-pools/{POOL}/resources"))["space"]
    # The storage is a file that grows and never shrinks, so what it once held is free again.
    old = lxc("storage", "get", POOL, "user.dftu.peak").strip()
    peak = max(int(old or 0), space["used"])
    if str(peak) != old:
        lxc("storage", "set", POOL, f"user.dftu.peak={peak}")
    disks = [Path("/var/snap/lxd/common"), Path("/var/lib/lxd"), home]
    disk = shutil.disk_usage(next(disk for disk in disks if disk.exists())).free
    return min(disk + peak - space["used"], space["total"] - space["used"]) / 2**30


def slot_count() -> int:
    """How many machines the host can run at a time."""
    slots = min((os.cpu_count() or CPUS) // SLOT_CPUS, int(host_memory_gb() * 0.8 / SLOT_MEMORY_GB))
    return max(slots, 1)


def room_for(home: Path, disk_gb: int) -> bool:
    """Whether the host can take one more machine, next to all that run now."""
    running = machines()
    disk = sum(int(machine["config"].get("user.dftu.disk", 0)) for machine in running)
    free_disk = free_disk_gb(home)
    # The caches and logs may be on another disk than the machines.
    free_home = shutil.disk_usage(home).free / 2**30
    has_disk = free_disk - disk > disk_gb + SPARE_DISK_GB and free_home > SPARE_DISK_GB
    if not running and not has_disk:
        raise RuntimeError(
            f"needs {disk_gb + SPARE_DISK_GB} GB of free disk for the machine and {SPARE_DISK_GB} GB "
            f"in {home}, and the host has {free_disk:.0f} GB and {free_home:.0f} GB"
        )
    return has_disk and len(running) < slot_count()


def delete(name: str) -> None:
    try:
        lxc("delete", "--force", name)
    except RuntimeError as error:
        # Another thread of this run may delete it too.
        if "not found" not in str(error).lower():
            say(f"{name} is still there: {error}")
            # Each run of this user that waits for room then tries again.
            try:
                lxc("config", "set", name, "user.dftu.owner=ended")
            except RuntimeError:
                # It keeps its slot until this run ends, so no job may wait for that slot.
                STOP.set()


def ended(prefix: str) -> list[str]:
    """The machines of these runs whose run ended."""
    owners = {
        machine["name"]: machine["config"].get("user.dftu.owner", "")
        for machine in machines(prefix)
    }
    return [
        name
        for name, owner in owners.items()
        if owner and process(owner.partition(":")[0]) != owner
    ]


def delete_ended() -> None:
    """Deletes your machines whose run ended. Call it with the lock `machines`."""
    for name in ended(MINE):
        lxc("delete", "--force", name, check=False)


def trim_caches(home: Path) -> None:
    """Keeps each cache small. ccache has its own limit. Call it with the lock `machines`."""
    if machines():
        return
    shutil.rmtree(home / "cache" / ".tmp", ignore_errors=True)
    for cache in (home / "cache").iterdir():
        if (
            cache.is_dir()
            and cache.name != "ccache"
            and int(out("du", "-sk", str(cache)).split()[0]) > CACHE_GB << 20
        ):
            say(f"{cache} is over {CACHE_GB} GB, so it starts again")
            shutil.rmtree(cache)
            cache.mkdir()


def limit_ccache(home: Path) -> None:
    """Lets the compiler cache grow only into the disk that is free."""
    folder = home / "cache" / "ccache"
    used = int(out("du", "-sk", str(folder)).split()[0]) / 2**20
    free = shutil.disk_usage(home).free / 2**30 - SPARE_DISK_GB
    limit = max(1, int(min(CCACHE_GB, used + free / 2)))
    (folder / "ccache.conf").write_text(f"max_size = {limit}G\n")


def delete_old(folder: Path) -> None:
    for old in folder.iterdir():
        if old.is_dir() and time.time() - old.stat().st_mtime > KEEP_LOG_DAYS * 86400:
            shutil.rmtree(old, ignore_errors=True)


def clean(home: Path) -> None:
    with locked("machines"):
        delete_ended()
        trim_caches(home)
        # A run of an older version that still waits then stops with the name of its base.
        for base in machines(BASE):
            if "user.dftu.owner" in base["config"] and not base["name"].endswith(recipe()):
                delete(base["name"])


def memory_limit(memory_gb: int) -> str:
    return f"limits.memory={min(memory_gb, int(host_memory_gb() * 0.9))}GiB"


def host_cores() -> list[list[int]]:
    """The processors of each core of the host, one socket after the other. Empty when unknown."""
    cores = {}
    try:
        online = set(processors(Path("/sys/devices/system/cpu/online").read_text()))
        for number in online:
            topology = Path(f"/sys/devices/system/cpu/cpu{number}/topology")
            core = processors((topology / "thread_siblings_list").read_text())
            socket = int((topology / "physical_package_id").read_text())
            cores[core[0]] = (socket, [thread for thread in core if thread in online])
    except (OSError, ValueError):
        return []
    return [core for _, core in sorted(cores.values())]


def processors(text: str) -> list[int]:
    """The numbers in a list such as "0-1,48"."""
    found: list[int] = []
    for part in text.split(","):
        first, _, last = part.partition("-")
        found += range(int(first), int(last or first) + 1)
    return found


def pick_processors(cores: list[list[int]], taken: set[int], count: int) -> list[int]:
    """At most `count` processors, of whole free cores."""
    picked: list[int] = []
    for core in cores:
        if not taken.intersection(core) and len(picked) + len(core) <= count:
            picked += core
    return picked


def own_processors() -> str:
    """Processors that no other machine of these runs has. Call it with the lock `machines`."""
    count = max(CPUS, min(BUILD_CPUS, (os.cpu_count() or CPUS) // slot_count()))
    lists = [machine["config"].get("limits.cpu", "") for machine in machines()]
    taken = {number for text in lists if "," in text for number in processors(text)}
    picked = pick_processors(host_cores(), taken, count)
    if len(picked) < CPUS:
        # The cores of the host are not known or too few, so LXD picks.
        return str(min(count, os.cpu_count() or CPUS))
    return ",".join(map(str, picked))


def start_tests(machine: str) -> None:
    """Gives the machine the size of GitHub's, on cores that it already has."""
    have = processors(lxc("config", "get", machine, "limits.cpu").strip())
    picked = pick_processors([core for core in host_cores() if set(core) <= set(have)], set(), CPUS)
    cpus = ",".join(map(str, picked)) if len(picked) == CPUS else str(CPUS)
    lxc("config", "set", machine, f"limits.cpu={cpus}", memory_limit(MEMORY_GB),
        f"limits.cpu.allowance={TEST_WEIGHT}")  # fmt: skip


def claim_machine(home: Path, command: list[str], disk_gb: int, size_gb: int) -> str:
    """Waits for room on the host and makes a machine, which then counts as running."""
    waited = False
    while not STOP.is_set():
        with locked("machines"):
            if STOP.is_set():
                break
            delete_ended()
            if room_for(home, disk_gb):
                name = f"{MINE}{os.getpid()}-{time.monotonic_ns() % 10**9}"
                lxc(*command, name, "-s", POOL, "-c", f"user.dftu.owner={process(os.getpid())}",
                    "-c", f"user.dftu.disk={disk_gb}", "-c", "limits.kernel.nofile=65536",
                    "-c", "limits.kernel.core=0", "-c", "limits.kernel.nproc=63000",
                    "-c", f"limits.cpu={own_processors()}", "-c", memory_limit(BUILD_MEMORY_GB),
                    "-c", "limits.memory.swap=false", "-d", f"root,size={size_gb}GiB")  # fmt: skip
                return name
        if not waited:
            say(f"waiting for disk, memory or a slot for {command[-1]}")
            # The host may hide the processes of other users, so their machines stay.
            others = [name for name in ended(PREFIX) if not name.startswith(MINE)]
            if others:
                say(
                    f"the runs of {' '.join(others)} seem to have ended: their user can run `run.sh clean`"
                )
            waited = True
        STOP.wait(20)
    raise RuntimeError("stopped")


def ensure_base(home: Path, system: str) -> None:
    """Makes the base machine under another name, so one with the name of a base is ready."""
    base = base_name(system)
    with locked(base):
        if machines(base):
            return
        name = claim_machine(home, ["init", SYSTEMS[system]], BASE_DISK_GB, BASE_DISK_GB)
        say(f"making the base machine of {system}, about 5 minutes")
        try:
            lxc("start", name)
            wait_for_network(name)
            lxc("file", "push", str(HERE / "provision.sh"), f"{name}/root/provision.sh")
            log = home / "runs" / f"{base}.log"
            with log.open("w") as output:
                code = subprocess.run(
                    ["lxc", "exec", name, "--", "bash", "/root/provision.sh", str(os.getuid()),
                     str(os.getgid())],
                    check=False, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
                    start_new_session=True,
                ).returncode  # fmt: skip
            if code:
                raise RuntimeError(f"the setup of {system} failed, see {log}")
            lxc("stop", name)
            lxc("move", name, base)
        finally:
            delete(name)


@contextlib.contextmanager
def new_machine(home: Path, system: str, disk_gb: int) -> Iterator[str]:
    ensure_base(home, system)
    name = claim_machine(home, ["copy", base_name(system)], disk_gb, BASE_DISK_GB + disk_gb)
    try:
        for device, folder, extra in (
            ("cache", "cache", []),
            ("repo", "repo.git", ["readonly=true"]),
        ):
            lxc("config", "device", "add", name, device, "disk", f"source={home / folder}",
                f"path=/{device}", "shift=true", *extra)  # fmt: skip
        lxc("start", name)
        wait_for_network(name)
        yield name
    finally:
        delete(name)


def stop_all() -> None:
    """Ends every job of this run: without its machine, its command ends too."""
    STOP.set()
    # No machine of this run comes after the lock. A delete is slow, so it holds up nobody else.
    with locked("machines"):
        mine = machines(f"{MINE}{os.getpid()}-")
    for machine in mine:
        delete(machine["name"])


def environment(job: Job) -> dict[str, str]:
    cache = f"/cache/{job.system}"
    # em++ is a script and new in each machine, so the pinned version stands for the compiler.
    emscripten = {
        "CCACHE_COMPILERCHECK": "content",
        "CCACHE_EXTRAFILES": f"{WORK}/scripts/ci/install_emsdk.sh",
    }
    return {
        **(emscripten if job.name == "wasm" else {}),
        "CI": "true",
        "HOME": "/home/runner",
        "USER": "runner",
        "LANG": "C.UTF-8",
        "PATH": f"/opt/python-{job.python}/bin:/home/runner/.local/bin:/usr/local/sbin:/usr/local/bin"
        ":/usr/sbin:/usr/bin:/sbin:/bin",
        "CMAKE_POLICY_VERSION_MINIMUM": "3.5",
        **{f"CMAKE_{language}_COMPILER_LAUNCHER": "ccache" for language in ("C", "CXX", "ASM")},
        "CCACHE_DIR": "/cache/ccache",
        "DFTRACER_UTILS_DEPS_PREFIX": f"{WORK}/.deps",
        "CI_DEPS_CACHE": f"{cache}/deps",
        "UV_CACHE_DIR": "/cache/uv",
        "PIP_CACHE_DIR": "/cache/pip",
        "npm_config_cache": "/cache/npm",
        "UV_HTTP_RETRIES": "6",
        "DEBIAN_FRONTEND": "noninteractive",
        # Git reads each file for the version, which is slow on a busy host.
        "SETUPTOOLS_SCM_SUBPROCESS_TIMEOUT": "600",
    }


CHECKOUT = f"""set -euo pipefail
git init -q {WORK}
cd {WORK}
git config --global --add safe.directory '*'
echo /repo/objects > .git/objects/info/alternates
git fetch -q /repo 'refs/tags/*:refs/tags/*'
git checkout -q --detach "$COMMIT"
mkdir -p .cpmsource .deps web/dist /cache/cpmsource "$CI_DEPS_CACHE"
cp -a /cache/cpmsource/. .cpmsource/
cp -a "$CI_DEPS_CACHE"/. .deps/
"""

# Without them the build embeds an empty page and says so only in its log.
PAGES = """set -euo pipefail
pages="/cache/web/$(git rev-parse HEAD:web)"
cp "$pages/index.html" "$pages/api.html" web/dist/
"""

# Another machine may save the same folder now or copy it, so a rename makes each one appear at once.
PUBLISH = """set -euo pipefail
shopt -s nullglob
mkdir -p /cache/.tmp
stage="$(mktemp -d /cache/.tmp/XXXXXX)"
trap 'rm -rf "$stage"' EXIT
publish() {
  if [[ ! -e "$2" ]]; then
    mkdir -p "$(dirname "$2")"
    cp -a "$1" "$stage/new"
    mv -T "$stage/new" "$2" 2>/dev/null || rm -rf "$stage/new"
  fi
}
"""

SAVE = (
    PUBLISH
    + """
for path in .deps/*; do publish "$path" "$CI_DEPS_CACHE/$(basename "$path")"; done
for path in .cpmsource/*/*; do publish "$path" "/cache/cpmsource/${path#.cpmsource/}"; done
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
publish "$stage/pages" "/cache/web/$tree"
"""
)


def as_runner(machine: str, job: Job, commit: str, folder: str) -> list[str]:
    user, group = str(os.getuid()), str(os.getgid())
    command = ["lxc", "exec", machine, "--user", user, "--group", group, "--cwd", folder]
    for key, value in {**environment(job), "COMMIT": commit}.items():
        command += ["--env", f"{key}={value}"]
    return [*command, "--", "bash"]


def execute(machine: str, job: Job, script: str, log: Path, commit: str) -> int:
    folder = "/home/runner" if script == CHECKOUT else WORK
    with log.open("a") as output:
        return subprocess.run(
            [*as_runner(machine, job, commit, folder), "-c", script],
            check=False,
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        ).returncode


def add_runner_files(machine: str) -> None:
    """A commit from before these scripts gets the ones of the runner."""
    for folder in ("jobs", "local"):
        target = f"{WORK}/scripts/ci/{folder}"
        if "yes" not in lxc(
            "exec", machine, "--", "sh", "-c", f"[ -e {target} ] && echo yes || true"
        ):
            lxc("file", "push", "--recursive", "--create-dirs", str(HERE.parent / folder),
                f"{machine}{WORK}/scripts/ci/")  # fmt: skip


def summarize(log: Path) -> str:
    """The counts of ctest and pytest, and the first tests that failed."""
    text = log.read_text(errors="replace")
    found = re.findall(r"^\d+% tests passed, \d+ tests failed out of \d+", text, re.M)
    found += re.findall(r"^=+ (\d+ (?:passed|failed|error|skipped).*?) in [\d.]+s", text, re.M)
    # The list at the end of ctest. It names a skipped test in the same way.
    failed = re.findall(r"^\s*\d+ - (\S+) \((?!Skipped|Disabled)[^)]*\)", text, re.M)
    failed += re.findall(r"^(?:FAILED|ERROR) (\S+)", text, re.M)
    return "; ".join(found + [f"red: {name}" for name in list(dict.fromkeys(failed))[:8]])


def run_steps(machine: str, job: Job, commit: str, log: Path) -> str:
    """Runs a job in its machine and returns its state."""
    if execute(machine, job, CHECKOUT, log, commit):
        return "broken"
    if job.name != "web" and execute(machine, job, PAGES, log, commit):
        return "broken"
    add_runner_files(machine)
    # TSan stops at the random addresses that the kernel of a newer host gives.
    command = f"setarch -R {job.command}" if " tsan" in job.command else job.command
    for step in job.steps:
        if step == "run" and job.name != "web":
            execute(machine, job, SAVE, log, commit)
            start_tests(machine)
        with log.open("a") as output:
            output.write(f"\n===== {job.name}: {step}\n")
        if execute(machine, job, command.replace("{}", step), log, commit):
            return f"red in {step}"
    if "build" not in job.steps and job.name != "web":
        execute(machine, job, SAVE, log, commit)
    return "green"


def run_job(home: Path, folder: Path, job: Job, commit: str) -> Result:
    log = folder / f"{job.name}.log"
    log.write_text("")
    start = time.monotonic()
    state = "broken"
    try:
        with new_machine(home, job.system, job.disk_gb) as machine:
            start = time.monotonic()
            say(f"{job.name}: started")
            state = run_steps(machine, job, commit, log)
            with log.open("a") as output:
                output.write(lxc("exec", machine, "--", "df", "-h", "/", check=False))
    except (RuntimeError, OSError) as error:
        with log.open("a") as output:
            output.write(f"\n{error}\n")
        if not STOP.is_set():
            say(f"{job.name}: {error}")
    if STOP.is_set():
        state = "stopped"
    result = Result(job.name, state, (time.monotonic() - start) / 60, summarize(log), log)
    say(f"{job.name}: {state} after {result.minutes:.0f} min. {result.summary}")
    return result


def build_web(home: Path, folder: Path, commit: str) -> None:
    tree = out("git", "rev-parse", f"{commit}:web", cwd=home / "repo.git").strip()
    if (home / "cache" / "web" / tree).is_dir():
        return
    job = Job("web", "ubuntu-24.04", "3.12", 2, [], ["run"], WEB)
    result = run_job(home, folder, job, commit)
    if result.state != "green":
        sys.exit(f"the web pages did not build, see {result.log}")


def run_here(home: Path, commit: str, jobs: list[Job], note: str) -> int:
    check_host(home)
    # One LXD machine per job. A job of 4 processors needs one slot.
    runs = home / "runs"
    for old in (runs, home / "remote"):
        delete_old(old)
    with locked("machines"):
        delete_ended()
        trim_caches(home)
        limit_ccache(home)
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
                    stop_all()
    except KeyboardInterrupt:
        stop_all()
        raise
    lines = [f"{r.job}\t{r.state}\t{r.minutes:.0f} min\t{r.summary}" for r in results]
    (folder / "result.tsv").write_text("\n".join(lines) + "\n")
    print("\n" + "\n".join(lines) + f"\n{note}")
    red = [result for result in results if result.state != "green"]
    words = {job.name: job.again or job.name for job in jobs}
    for result in red:
        print(f"red: {result.job}, log {result.log}")
        print(f"  again: scripts/ci/local/run.sh {words[result.job]} --commit {commit[:12]}")
    return 1 if red else 0


def check_host(home: Path) -> None:
    if sys.platform != "linux" or not shutil.which("lxc"):
        sys.exit("The Linux jobs need a Linux host with LXD (sudo snap install lxd). "
                 "On another system set DFTRACER_UTILS_CI_HOST.")  # fmt: skip
    if subprocess.run(["lxc", "info"], check=False, capture_output=True).returncode:
        sys.exit("lxc does not answer. Is your user in the group lxd, and did lxd init run?")
    for name in ("ccache", "web", "uv", "pip", "npm", *SYSTEMS):
        (home / "cache" / name).mkdir(parents=True, exist_ok=True)
    for name in ("runs", "remote"):
        (home / name).mkdir(exist_ok=True)
    with locked("machines"):
        pools = json.loads(lxc("storage", "list", "--format", "json", quiet=False))
        if POOL not in [pool["name"] for pool in pools]:
            say(f"making the LXD storage {POOL}, at most {POOL_GB} GB")
            lxc("storage", "create", POOL, "lvm", f"size={POOL_GB}GiB")


def setup(home: Path, systems: list[str]) -> None:
    check_host(home)
    for system in systems or list(SYSTEMS):
        ensure_base(home, system)
        say(f"{system}: ready")


def shell(home: Path, system: str, commit: str) -> int:
    check_host(home)
    job = Job("shell", system, "3.12", 20, [], [], "")
    log = home / "runs" / f"shell-{os.getpid()}.log"
    with new_machine(home, system, job.disk_gb) as machine:
        if execute(machine, job, CHECKOUT, log, commit):
            sys.exit(f"could not check out {commit}, see {log}")
        add_runner_files(machine)
        log.unlink()
        # Ctrl-C is for the commands in the shell.
        signal.signal(signal.SIGINT, lambda *_: None)
        return subprocess.run(as_runner(machine, job, commit, WORK), check=False).returncode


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
        if not repo.is_dir():
            out("git", "init", "-q", "--bare", str(repo))
        out("git", "-c", "gc.auto=0", "fetch", "-q", "--force", source,
            f"{commit}:refs/ci/{commit}", "refs/tags/*:refs/tags/*", cwd=repo)  # fmt: skip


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
    if what in ("list", "short", "full", "clean") and rest:
        parser.error(f"{what} takes no more names")
    if what == "repeat" and not rest:
        parser.error("repeat needs the name of a C++ test, such as coro/test_monitor")
    if what in ("setup", "shell"):
        unknown = set(rest) - set(SYSTEMS)
        if unknown or (what == "shell" and len(rest) != 1):
            parser.error(f"{what} takes {' or '.join(SYSTEMS)}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "what", nargs="+", help="setup, list, short, full, repeat, shell, clean or jobs"
    )
    parser.add_argument(
        "--commit", default="HEAD", help="a commit, not the changes of the work tree"
    )
    parser.add_argument("--preset", default="tests", help="of repeat, such as tsan")
    parser.add_argument("--count", type=int, default=50, help="of repeat")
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
    elif what == "full":
        names = [name for name, job in jobs.items() if "full" in job.groups]
    if what not in ("setup", "shell", "clean", "repeat"):
        unknown = [name for name in names if name not in jobs]
        if unknown:
            sys.exit(f"no job {' '.join(unknown)}, see run.sh list")

    remote = os.environ.get("DFTRACER_UTILS_CI_HOST", "")
    home_name = os.environ.get("DFTRACER_UTILS_CI_HOME", "")
    if remote and not home_name:
        host, _, home = remote.partition(":")
        if not home.startswith("/"):
            sys.exit("DFTRACER_UTILS_CI_HOST must be <ssh host>:<absolute path>")
        arguments = [*names, "--preset", options.preset, "--count", str(options.count)]
        if commit:
            arguments += ["--commit", commit]
        code = over_ssh(host, home, arguments, commit, tty=what == "shell")
        if what in ("short", "full"):
            print(NOT_COVERED)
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
        check_host(home)
        clean(home)
        return 0
    if not HERE.is_relative_to(home.resolve() / "remote"):
        fetch_commit(home / "repo.git", commit)
    if what == "shell":
        try:
            return shell(home, rest[0], commit)
        except KeyboardInterrupt:
            stop_all()
            raise
    if what == "repeat":
        command = "scripts/ci/local/repeat.sh {} " + shlex.join(
            [options.preset, str(options.count), *rest]
        )
        again = shlex.join(
            [*options.what, "--preset", options.preset, "--count", str(options.count)]
        )
        steps = ["install", "build", "run"]
        chosen = [Job("repeat", "ubuntu-24.04", "3.12", 8, [], steps, command, again)]
    else:
        chosen = [jobs[name] for name in names]
    return run_here(home, commit, chosen, NOT_COVERED if what in ("short", "full") else "")


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
