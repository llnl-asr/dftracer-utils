# SPDX-License-Identifier: MIT
"""Linux x86 machines with LXD."""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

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

SYSTEMS = {"ubuntu-22.04": "ubuntu:22.04", "ubuntu-24.04": "ubuntu:24.04"}
PREFIX = "dftu-ci-"
MINE = f"{PREFIX}{os.getuid()}-"
BASE = f"dftu-base-{os.getuid()}-"
# The user, the process of the run and a number of the machine.
NAME = re.compile(re.escape(PREFIX) + r"\d+-(\d+)-\d+")
# One file per waiting job: its process, its start in ns and its disk in GB. It is not
# empty while the job cannot start because the disk of its own folder is full.
WAIT = "dftu-ci-wait-"
WAITING = re.compile(re.escape(WAIT) + r"(\d+)-(\d+)-(\d+)")
# LVM copies a machine at once, and its ext4 is what GitHub has.
POOL = "dftu"
POOL_GB = 200
BASE_DISK_GB = 10
NOT_COVERED = (
    "Not run here: macOS, ARM, the wheels, the package, Valgrind, the lint, naming and plugin ABI "
    "checks, the checks of the web viewer, and in `full` the two coverage jobs."
)
WEB_SYSTEM = "ubuntu-24.04"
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


def has_free_home(home: Path) -> bool:
    """The caches and logs may be on another disk than the machines."""
    return shutil.disk_usage(home).free / 2**30 > SPARE_DISK_GB


def room_gb(home: Path, disk_gb: int) -> float:
    """The disk that one more machine may take next to all that run now, 0 when none may start."""
    running = machines()
    disk = sum(int(machine["config"].get("user.dftu.disk", 0)) for machine in running)
    free_disk = free_disk_gb(home)
    room = free_disk - disk - SPARE_DISK_GB if has_free_home(home) else 0
    if not running and room <= disk_gb:
        raise RuntimeError(
            f"needs {disk_gb + SPARE_DISK_GB} GB of free disk for the machine and {SPARE_DISK_GB} GB "
            f"in {home}, and the host has {free_disk:.0f} GB and "
            f"{shutil.disk_usage(home).free / 2**30:.0f} GB"
        )
    return room if len(running) < slot_count() else 0


@contextlib.contextmanager
def waiting(disk_gb: int) -> Iterator[Path]:
    """A file that tells every run on the host that one more job waits for a machine."""
    with locked("machines"):
        mark = LOCKS[0] / f"{WAIT}{os.getpid()}-{time.time_ns()}-{disk_gb}"
        lock = os.open(mark, os.O_RDONLY | os.O_CREAT | os.O_EXCL)
        os.fchmod(lock, 0o644)
        fcntl.flock(lock, fcntl.LOCK_EX)
    try:
        yield mark
    finally:
        mark.unlink(missing_ok=True)
        os.close(lock)


def is_held(mark: Path) -> bool:
    try:
        lock = os.open(mark, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return False
    try:
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(lock)
    return False


def is_empty(mark: Path) -> bool:
    try:
        return mark.stat().st_size == 0
    except FileNotFoundError:
        return False  # its job has just stopped


def is_next(mark: Path, room: float) -> bool:
    """Whether no job of another run that fits in `room` GB goes first. The run with the fewest
    machines goes first, or else the one that waits longest. Call it with the lock `machines`."""
    names = [NAME.fullmatch(machine["name"]) for machine in machines()]
    running = Counter(name[1] for name in names if name)
    mine, since, _ = WAITING.fullmatch(mark.name).groups()
    line = [(running[mine], int(since), mine)]
    for other in LOCKS[0].glob(f"{WAIT}*"):
        name = WAITING.fullmatch(other.name)
        if name is None or other == mark:
            continue
        pid, start, disk_gb = name.groups()
        if not is_held(other):
            # Its run was killed. In /tmp only its user can delete it.
            with contextlib.suppress(OSError):
                other.unlink()
        elif int(disk_gb) < room and is_empty(other):
            line.append((running[pid], int(start), pid))
    return min(line)[2] == mine


# The machines of this run that it could not delete. Each job that waits tries again.
LEFT: set[str] = set()
# After so many tries, 20 s apart, a job gives up when nothing else can make room.
MOST_DELETES = 15


def delete(name: str) -> None:
    try:
        lxc("delete", "--force", name)
    except RuntimeError as error:
        # Another thread of this run may delete it too.
        if "not found" not in str(error).lower():
            say(f"{name} is still there: {error}")
            # Another run of this user that waits for room then tries again.
            try:
                lxc("config", "set", name, "user.dftu.owner=ended")
            except RuntimeError:
                LEFT.add(name)


def ended(prefix: str) -> list[str]:
    """The machines of these runs whose run ended."""
    owners = {
        machine["name"]: machine["config"].get("user.dftu.owner", "")
        for machine in machines(prefix)
    }
    return [
        name
        for name, owner in owners.items()
        if owner and (name in LEFT or process(owner.partition(":")[0]) != owner)
    ]


def delete_ended() -> None:
    """Deletes your machines whose run ended. Call it with the lock `machines`."""
    for name in ended(MINE):
        lxc("delete", "--force", name, check=False)


def begin(home: Path) -> None:
    """Cleans up after the runs that ended."""
    with locked("machines"):
        delete_ended()
        if not machines():
            trim_caches(home)
        limit_ccache(home)


def clean(home: Path) -> None:
    begin(home)
    with locked("machines"):
        # A run of an older version that still waits then stops with the name of its base.
        for base in machines(BASE):
            if "user.dftu.owner" in base["config"] and not base["name"].endswith(recipe()):
                delete(base["name"])


def folders(_system: str) -> Folders:
    return Folders(
        "/home/runner", "/home/runner/work/dftracer-utils/dftracer-utils", "/cache", "/repo"
    )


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
    with waiting(disk_gb) as mark:
        waited = False
        stuck = 0
        while not STOP.is_set():
            with locked("machines"):
                if STOP.is_set():
                    break
                delete_ended()
                os.truncate(mark, 0 if has_free_home(home) else 1)
                room = room_gb(home, disk_gb)
                if room > disk_gb and is_next(mark, room):
                    name = f"{MINE}{os.getpid()}-{time.monotonic_ns() % 10**9}"
                    lxc(*command, name, "-s", POOL, "-c", f"user.dftu.owner={process(os.getpid())}",
                        "-c", f"user.dftu.disk={disk_gb}", "-c", "limits.kernel.nofile=65536",
                        "-c", "limits.kernel.core=0", "-c", "limits.kernel.nproc=63000",
                        "-c", f"limits.cpu={own_processors()}", "-c", memory_limit(BUILD_MEMORY_GB),
                        "-c", "limits.memory.swap=false", "-d", f"root,size={size_gb}GiB")  # fmt: skip
                    return name
                owners = {m["name"]: m["config"].get("user.dftu.owner") for m in machines()}
                left = {name for name, owner in owners.items() if owner == "ended"}
                left.update(ended(MINE))
                stuck = stuck + 1 if left and left >= owners.keys() else 0
            if stuck == MOST_DELETES:
                raise RuntimeError(f"no room, and LXD cannot delete {' '.join(sorted(left))}")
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


def command(machine: str, _system: str, values: dict[str, str], *, tty: bool = False) -> list[str]:
    """The start of a command of the user `runner`. LXD sees itself whether there is a terminal."""
    user, group = str(os.getuid()), str(os.getgid())
    start = ["lxc", "exec", machine, "--user", user, "--group", group]
    return [*start, *(f"--env={key}={value}" for key, value in values.items()), "--"]


def push(machine: str, folder: Path, target: str) -> None:
    lxc("file", "push", "--recursive", "--create-dirs", str(folder), f"{machine}{target}/")


def report(machine: str, _system: str) -> str:
    return lxc("exec", machine, "--", "df", "-h", "/", check=False)


def check_host(home: Path) -> None:
    if sys.platform != "linux" or not shutil.which("lxc"):
        sys.exit("The Linux jobs need a Linux host with LXD (sudo snap install lxd). "
                 "On another system set DFTRACER_UTILS_CI_HOST.")  # fmt: skip
    if subprocess.run(["lxc", "info"], check=False, capture_output=True).returncode:
        sys.exit("lxc does not answer. Is your user in the group lxd, and did lxd init run?")
    make_folders(home, list(SYSTEMS))
    with locked("machines"):
        pools = json.loads(lxc("storage", "list", "--format", "json", quiet=False))
        if POOL not in [pool["name"] for pool in pools]:
            say(f"making the LXD storage {POOL}, at most {POOL_GB} GB")
            lxc("storage", "create", POOL, "lvm", f"size={POOL_GB}GiB")
    # LVM keeps a file per change in a folder of 4 MB in the snap. A full one fails every delete.
    keep = rf"ls -t | grep -E '^{POOL}_[0-9]+-[0-9]+\.vg$' | tail -n +21 | xargs -r rm -f --"
    inside = ["sudo", "-n", "nsenter", "--mount=/run/snapd/ns/lxd.mnt", "sh", "-c"]
    with contextlib.suppress(OSError):
        subprocess.run(
            [*inside, f"cd /etc/lvm/archive && {keep}"], check=False, capture_output=True
        )
