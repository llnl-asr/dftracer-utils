# SPDX-License-Identifier: MIT
"""macOS and Linux ARM machines on a Mac, with Tart."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NamedTuple

from shared import (
    HERE,
    LOCKS,
    SPARE_DISK_GB,
    STOP,
    Folders,
    limit_ccache,
    locked,
    make_folders,
    say,
    trim_caches,
)


class System(NamedTuple):
    image: str
    # The size of a GitHub machine, for the tests.
    cpus: int
    memory_gb: int


SYSTEMS = {
    "macos-26": System("ghcr.io/cirruslabs/macos-tahoe-base:latest", 3, 7),
    "ubuntu-22.04-arm": System("ghcr.io/cirruslabs/ubuntu:22.04", 4, 16),
}
NOT_COVERED = "Not run here: the Linux x86 jobs, the wheels, and the C++ tests that write most."
WEB_SYSTEM = "macos-26"
# They write over 60 GB a run, and the SSD of a Mac wears out. Linux runs them.
HEAVY_TESTS = "^dataframe/test_(group_kept|join_spill|cap_gaps|group_op|group_windows)"
# Apple allows two macOS machines on one Mac.
MACHINES = 2
DISK_GB = 100
# The most that a job or an image takes of it.
JOB_DISK_GB = 50
BUILD_CPUS = 8
BUILD_MEMORY_GB = 24
NAME = re.compile(r"dftu-ci-(?P<system>.+)-(?P<pid>\d+)-(?P<start>[0-9a-f]{8})-\d+")
BASE = re.compile(r"dftu-base-.+-[0-9a-f]{12}")
SHARED = "/Volumes/My Shared Files"
# How long a machine may take until it answers.
START_SECONDS = 180


def tart(*args: str, check: bool = True, timeout: float | None = None) -> str:
    try:
        done = subprocess.run(
            ["tart", *args],
            check=False,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            # Ctrl-C reaches only this script, which then deletes the machines.
            start_new_session=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as error:
        if check:
            raise RuntimeError(f"tart {' '.join(args)}: no answer in {timeout} s") from error
        return ""
    if check and done.returncode:
        raise RuntimeError(f"tart {' '.join(args)}: {done.stderr.strip()}")
    return done.stdout


def machines() -> list[dict[str, Any]]:
    return json.loads(tart("list", "--source", "local", "--format", "json"))


def names(prefix: str = "dftu-ci-") -> list[str]:
    return [machine["Name"] for machine in machines() if machine["Name"].startswith(prefix)]


def process_start(pid: str | int) -> str:
    """Tells a process from a later one with the same number. Empty when it ended."""
    done = subprocess.run(
        ["ps", "-o", "lstart=", "-p", str(pid)],
        check=False,
        capture_output=True,
        text=True,
        # The date that it prints follows these two.
        env={**os.environ, "TZ": "UTC", "LC_ALL": "C"},
    )
    start = done.stdout.strip()
    return hashlib.sha256(start.encode()).hexdigest()[:8] if start else ""


def delete(machine: str) -> None:
    tart("stop", "--timeout", "2", machine, check=False, timeout=60)
    for _ in range(5):
        tart("delete", machine, check=False, timeout=60)
        if machine not in names():
            return
        time.sleep(1)
    say(f"could not delete {machine}, the next run tries again")
    # It keeps its slot, so no job may wait for that slot.
    STOP.set()


def shut_down(machine: str) -> None:
    """Saves the files of the guest first. "tart stop" loses what macOS did not write yet."""
    tart("exec", machine, "sudo", "/sbin/shutdown", "-h", "now", check=False, timeout=60)
    for _ in range(90):
        if not any(found["Running"] for found in machines() if found["Name"] == machine):
            return
        time.sleep(1)
    raise RuntimeError(f"{machine} did not shut down")


def delete_ended() -> None:
    for name in names():
        owner = NAME.fullmatch(name)
        if owner and process_start(owner["pid"]) != owner["start"]:
            delete(name)


def recipe(system: str) -> str:
    script = (HERE / provision(system)).read_text()
    # The Linux machine has a user with the numbers of this one.
    user = "" if system.startswith("macos") else f"{os.getuid()}:{os.getgid()}"
    text = f"{script}{SYSTEMS[system].image}{DISK_GB}{user}"
    return hashlib.sha256(text.encode()).hexdigest()[:12]


def provision(system: str) -> str:
    return "provision_mac.sh" if system.startswith("macos") else "provision.sh"


def base_name(system: str) -> str:
    return f"dftu-base-{system}-{recipe(system)}"


def folders(system: str) -> Folders:
    home = "/Users/admin" if system.startswith("macos") else "/home/runner"
    shared = f"{home}/shared"
    work = f"{home}/work/dftracer-utils/dftracer-utils"
    return Folders(home, work, f"{shared}/cache", f"{shared}/repo")


def check_host(home: Path) -> None:
    if not shutil.which("tart"):
        sys.exit("The Mac jobs need Tart (brew install cirruslabs/cli/tart).")
    # Tart keeps its images and machines there, and nothing on the disk of the system.
    os.environ["TART_HOME"] = str(home / "tart")
    os.environ["TMPDIR"] = str(home / "tmp")
    for name in ("tart", "tmp"):
        (home / name).mkdir(exist_ok=True)
    LOCKS[0] = home / "tmp"
    make_folders(home, list(SYSTEMS))


def begin(home: Path) -> None:
    """Cleans up after the runs that ended."""
    with locked("machines"):
        delete_ended()
        if not names():
            trim_caches(home)
        limit_ccache(home)


def clean(home: Path) -> None:
    begin(home)
    with locked("machines"):
        for base in names("dftu-base-"):
            if BASE.fullmatch(base) and base not in map(base_name, SYSTEMS):
                tart("delete", base, check=False, timeout=60)


def has_room(home: Path, disk_gb: int) -> bool:
    """Whether the disk holds one more machine when those that run get as large as they can."""
    running = len(names())
    needed = disk_gb + SPARE_DISK_GB + running * JOB_DISK_GB
    free = shutil.disk_usage(home).free / 2**30
    if free < needed and not running:
        raise RuntimeError(f"needs {needed} GB in {home}, it has {free:.0f}")
    return free >= needed


def claim_machine(home: Path, system: str, source: str, disk_gb: int) -> str:
    """Waits for room on the host and makes a machine, which then counts as running."""
    waited = False
    while not STOP.is_set():
        with locked("machines"):
            delete_ended()
            if not STOP.is_set() and len(names()) < MACHINES and has_room(home, disk_gb):
                pid = os.getpid()
                name = f"dftu-ci-{system}-{pid}-{process_start(pid)}-{time.monotonic_ns() % 10**9}"
                tart("clone", source, name)
                return name
        if not waited:
            say(f"waiting for disk or a slot for {system}")
            waited = True
        STOP.wait(20)
    raise RuntimeError("stopped")


# An answer of the guest, and the shared folders are there.
READY = f"ls '{SHARED}/cache' || ls /mnt/shared/cache"


def start(home: Path, machine: str, cpus: int, memory_gb: int, ready: str = READY) -> None:
    tart("set", machine, "--cpu", str(cpus), "--memory", str(memory_gb * 1024))
    with (home / "runs" / "tart.log").open("a") as log:
        run = subprocess.Popen(
            ["tart", "run", machine, "--no-graphics", "--no-audio", "--root-disk-opts=sync=none",
             f"--dir=cache:{home / 'cache'}", f"--dir=repo:{home / 'repo.git'}:ro"],
            stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True,
        )  # fmt: skip
    end = time.monotonic() + START_SECONDS
    while time.monotonic() < end and not STOP.is_set() and run.poll() is None:
        with contextlib.suppress(RuntimeError):
            tart("exec", machine, "sh", "-c", ready, timeout=20)
            return
        time.sleep(1)
    raise RuntimeError(f"{machine} did not start, see {home}/runs/tart.log")


def pull(home: Path, image: str) -> None:
    """Downloads one image at a time, so that two do not count on the same free disk."""
    with locked("pull"):
        if image in tart("list", "--source", "oci", "--quiet").split():
            return
        while not STOP.is_set() and not has_room(home, 2 * JOB_DISK_GB):
            STOP.wait(20)
        if STOP.is_set():
            raise RuntimeError("stopped")
        tart("pull", image)


def ensure_base(home: Path, system: str) -> None:
    """Makes the base machine under another name, so one with the name of a base is ready."""
    base = base_name(system)
    with locked(base):
        if names(base):
            return
        say(f"making the base machine of {system}, about 5 minutes after the download of its image")
        pull(home, SYSTEMS[system].image)
        name = claim_machine(home, system, SYSTEMS[system].image, JOB_DISK_GB)
        try:
            tart("set", name, "--disk-size", str(DISK_GB))
            (home / "repo.git").mkdir(exist_ok=True)
            start(home, name, BUILD_CPUS, BUILD_MEMORY_GB, ready="true")
            log = home / "runs" / f"{base}.log"
            # Not through stdin: brew would read the rest of the script.
            script = (HERE / provision(system)).read_text()
            with log.open("w") as output:
                code = subprocess.run(
                    ["tart", "exec", name, "sudo", "bash", "-c", script, "setup",
                     str(os.getuid()), str(os.getgid())],
                    check=False, stdin=subprocess.DEVNULL, stdout=output,
                    stderr=subprocess.STDOUT, start_new_session=True,
                ).returncode  # fmt: skip
            if code:
                raise RuntimeError(f"the setup of {system} failed, see {log}")
            shut_down(name)
            tart("rename", name, base)
        finally:
            if name in names():
                delete(name)


HOMES: dict[str, Path] = {}
# What each machine wrote before its tests.
WRITTEN: dict[str, float | None] = {}


@contextlib.contextmanager
def new_machine(home: Path, system: str, disk_gb: int) -> Iterator[str]:
    ensure_base(home, system)
    name = claim_machine(home, system, base_name(system), disk_gb)
    HOMES[name] = home
    try:
        start(home, name, BUILD_CPUS, BUILD_MEMORY_GB)
        yield name
    finally:
        delete(name)


def start_tests(machine: str) -> None:
    """Starts the machine again with the size of GitHub's."""
    owner = NAME.fullmatch(machine)
    assert owner
    size = SYSTEMS[owner["system"]]
    shut_down(machine)
    start(HOMES[machine], machine, size.cpus, size.memory_gb)
    WRITTEN[machine] = written_gb(machine)


def stop_all() -> None:
    """Ends every job of this run: without its machine, its command ends too."""
    STOP.set()
    with locked("machines"):
        mine = [name for name in names() if f"-{os.getpid()}-{process_start(os.getpid())}-" in name]
    for name in mine:
        delete(name)


def command(machine: str, system: str, values: dict[str, str], *, tty: bool = False) -> list[str]:
    user = [] if system.startswith("macos") else ["sudo", "-u", "runner"]
    pairs = [f"{key}={value}" for key, value in values.items()]
    return ["tart", "exec", *(["-i", "-t"] if tty else []), machine, *user, "env", *pairs]


def push(machine: str, folder: Path, target: str) -> None:
    owner = NAME.fullmatch(machine)
    assert owner
    pack = subprocess.run(
        ["tar", "--no-xattrs", "--exclude=__pycache__", "-cf", "-", "-C", str(folder.parent),
         folder.name],
        check=True, capture_output=True, env={**os.environ, "COPYFILE_DISABLE": "1"},
    ).stdout  # fmt: skip
    # As the user of the job, who owns the target.
    start = command(machine, owner["system"], {})
    script = 'mkdir -p "$0" && tar -xf - -C "$0"'
    subprocess.run(
        [*start[:2], "-i", *start[2:], "bash", "-c", script, target], input=pack, check=True
    )


def written_gb(machine: str) -> float | None:
    """What the machine wrote to its disk since it started, nothing when it does not answer."""
    script = """if [ -e /sys/block/vda/stat ]; then
  awk '{printf "%.0f", $7 * 512}' /sys/block/vda/stat
else
  ioreg -c IOBlockStorageDriver -r -w0 | grep -o '"Bytes (Write)"=[0-9]*' |
    awk -F= '{sum += $2} END {printf "%.0f", sum}'
fi"""
    answer = tart("exec", machine, "sh", "-c", script, check=False, timeout=60).strip()
    return int(answer) / 1e9 if answer.isdigit() else None


def report(machine: str, _system: str) -> str:
    disk = tart("exec", machine, "df", "-h", "/", check=False, timeout=60)
    before, after = WRITTEN.get(machine), written_gb(machine)
    if before is None or after is None:
        return disk
    return f"{disk}written by the tests: {after - before:.1f} GB\n"
