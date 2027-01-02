#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Watch what the tests of one ctest or pytest run write to disk.

    watch_writes.py full                   exits with 3 where no full run may start
    watch_writes.py ctest <pid> <file>     the same for a full run, or else watches
    watch_writes.py pytest <pid> <folder>  <folder>/<pid> names the test of that process

It stays until that process ends. It stops a test that wrote more than about
DFTRACER_UTILS_TEST_MAX_WRITE_GB (20), and lists it at the end with the tests that wrote more
than 1 GB, in <file> or <folder>/report and, where it can, in the output of ctest. What a process
writes in its last second counts for the next test or not at all, and Linux counts nothing in tmpfs.
"""

from __future__ import annotations

import collections
import ctypes
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import BinaryIO

GB = 10**9
# This file in the folder of a pytest run holds the pid of that run.
OWNER = "run"
LIMIT_GB = float(os.environ.get("DFTRACER_UTILS_TEST_MAX_WRITE_GB") or 20)
# Each step of the memory cap is a case of this test, and each one goes to disk.
MORE_GB = {"dataframe/test_group_kept": 60}
FULL_RUN = (
    "The full suites write more than 100 GB, which wears out the SSD of a Mac. Run a part of them "
    "(ctest -R, a test file or pytest -k), run them on Linux, or set DFTRACER_UTILS_FULL_SUITE=1."
)
FILTERS = re.compile(r"-[RIN]|-L(?!E)|--(tests|label)-regex|--tests-information|--show-only|--rerun-failed"
                     r"|--tests-from-file|--print-labels")  # fmt: skip
TEST_NAME = re.compile(r"/tests/(\S*test_\w+)")


def may_run_all() -> bool:
    env = os.environ
    return (
        sys.platform != "darwin"
        or bool(env.get("CI"))
        or env.get("DFTRACER_UTILS_FULL_SUITE") == "1"
    )


def is_full(args: list[str], presets: Path) -> bool:
    """Whether these arguments of ctest pick no tests."""
    if any(FILTERS.match(arg) for arg in args):
        return False
    name = re.search(r"(?:^| )--preset[ =](\S+)", " ".join(args))
    tests = json.loads(presets.read_text(encoding="utf-8"))["testPresets"]
    return not any(name and preset["name"] == name[1] and "filter" in preset for preset in tests)


def bytes_written(pid: int) -> int | None:
    """What a process wrote to disk, None when it is gone. On Linux with the children it waited
    for."""
    if sys.platform == "linux":
        try:
            text = Path(f"/proc/{pid}/io").read_text(encoding="ascii")
        except OSError:
            return None
        found = re.search(r"^write_bytes: (\d+)", text, re.M)
        return int(found[1]) if found else None
    usage = (ctypes.c_uint64 * 64)()
    # RUSAGE_INFO_V4: 16 bytes of uuid, then ri_diskio_byteswritten is the 18th number.
    failed = ctypes.CDLL(None).proc_pid_rusage(pid, 4, usage)
    return None if failed else usage[2 + 17]


def processes() -> dict[int, tuple[int, str]]:
    """The parent and the command of each process. An ended one that nobody waited for is there
    with no command."""
    if sys.platform == "linux":
        found = {}
        for folder in Path("/proc").glob("[0-9]*"):
            try:
                state, parent = (
                    (folder / "stat").read_text(errors="replace").rpartition(")")[2].split()[:2]
                )
                command = (
                    (folder / "cmdline").read_text(errors="replace").replace("\0", " ").strip()
                )
            except (OSError, ValueError):
                continue
            found[int(folder.name)] = (int(parent), "" if state == "Z" else command or "?")
        return found
    command = ["ps", "-axww", "-o", "pid=,ppid=,stat=,args="]
    text = subprocess.run(command, capture_output=True, check=True).stdout.decode(errors="replace")
    rows = [line.split(None, 3) for line in text.splitlines()]
    return {
        int(row[0]): (int(row[1]), "" if row[2].startswith("Z") else row[3])
        for row in rows
        if len(row) == 4
    }


class Watch:
    def __init__(self, root: int, folder: Path | None) -> None:
        self.root = root
        self.folder = folder
        self.seen: dict[int, tuple[int, int]] = {root: (0, bytes_written(root) or 0)}
        self.by_run: collections.Counter[tuple[int, str]] = collections.Counter()
        self.ended: collections.Counter[str] = collections.Counter()
        self.stopped: dict[tuple[int, str], str] = {}
        # What ended children wrote, which their parent counts too once it waited for them.
        self.owed: collections.Counter[int] = collections.Counter()

    def test_of(self, pid: int, tree: dict[int, tuple[int, str]]) -> tuple[int, str] | None:
        """The process that runs the test `pid` belongs to, and the name of that test. None for a
        process that is not of this run."""
        found = None
        while pid in tree:
            parent, command = tree[pid]
            if self.folder is not None:
                try:
                    name = (self.folder / str(pid)).read_text("utf-8", "replace").strip()
                except OSError:
                    name = ""
                if name:
                    found = pid, name
            elif parent == self.root:
                test = TEST_NAME.search(command)
                found = pid, test[1] if test else command[:60]
            if pid == self.root:
                return found
            pid = parent
        return None

    def is_ours(self, pid: int, tree: dict[int, tuple[int, str]]) -> bool:
        while pid in tree and pid != self.root:
            pid = tree[pid][0]
        return pid == self.root

    def look(self) -> bool:
        """Adds what was written since the last look and stops a test over its limit. False when
        the run ended."""
        tree = processes()
        if not tree.get(self.root, (0, ""))[1]:
            return False
        written = {pid: bytes_written(pid) for pid in tree if self.is_ours(pid, tree)}
        if sys.platform == "linux":
            # One that ended since may be in the number of its parent by now.
            written = {
                pid: None if bytes_written(pid) is None else now for pid, now in written.items()
            }
            for pid, (_, before) in self.seen.items():
                if written.get(pid) is not None or (pid in tree and pid not in written):
                    continue
                before += self.owed.pop(pid, 0)
                while pid in self.seen and written.get(pid) is None:
                    pid = self.seen[pid][0]
                self.owed[pid] += before
        seen = {}
        running = set()
        for pid, now in written.items():
            if now is None:
                continue
            before = self.seen.get(pid, (0, 0))[1]
            seen[pid] = (tree[pid][0], max(now, before))
            new = max(0, now - before)
            counted = min(new, self.owed[pid])
            self.owed[pid] -= counted
            test = self.test_of(pid, tree)
            if test is not None:
                running.add(test)
                self.by_run[test] += new - counted
        self.seen = seen
        # A later test can have the same name and pid.
        for test in self.by_run.keys() - running:
            self.ended[test[1]] += self.by_run.pop(test)
        over = {
            test: limit
            for test, number in self.by_run.items()
            if number > (limit := max(LIMIT_GB, MORE_GB.get(test[1], 0))) * GB
        }
        if over:
            self.stop(over)
        return True

    def stop(self, over: dict[tuple[int, str], float]) -> None:
        """Kills the processes that are in these tests now."""
        tree = processes()
        for pid in tree:
            test = self.test_of(pid, tree)
            if test not in over:
                continue
            self.stopped[test] = (f"watch_writes.py stopped {test[1]}: it wrote "
                                  f"{self.by_run[test] / GB:.1f} GB, more than {over[test]:g}")  # fmt: skip
            try:
                os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
        for test in over:
            self.ended[test[1]] += self.by_run.pop(test)

    def by_test(self) -> collections.Counter[str]:
        tests = self.ended.copy()
        for (_, name), written in self.by_run.items():
            tests[name] += written
        return tests

    def report(self) -> str:
        tests: collections.Counter[str] = collections.Counter()
        for name, written in self.by_test().items():
            tests[name.partition("::")[0]] += written
        most = [(name, written) for name, written in tests.most_common(20) if written > GB]
        lines = [*self.stopped.values()]
        if most:
            lines.append(f"written to disk: {sum(tests.values()) / GB:.1f} GB, most of it by")
        return "".join(f"{line}\n" for line in lines) + "".join(
            f"{written / GB:8.1f} GB  {name}\n" for name, written in most
        )


def output_of(pid: int) -> BinaryIO | None:
    """The output of another process, for more lines at its end. On a Mac only a terminal."""
    try:
        if sys.platform == "linux":
            return open(f"/proc/{pid}/fd/1", "ab", buffering=0)
        lsof = subprocess.run(["lsof", "-a", "-p", str(pid), "-d", "1", "-Fn"],
                              capture_output=True, text=True)  # fmt: skip
        terminal = re.search(r"^n(/dev/tty\S+)", lsof.stdout, re.M)
        return open(terminal[1], "ab", buffering=0) if terminal else None
    except OSError:
        return None


def watch(root: int, names: Path | None, report: Path) -> None:
    output = output_of(root)
    watched = Watch(root, names)
    while watched.look():
        if not report.parent.exists():
            return
        new = report.with_name(f"{report.name}.{os.getpid()}")
        new.write_text(watched.report(), encoding="utf-8")
        new.replace(report)
        time.sleep(1)
    if names is not None:
        # pytest prints the report and takes the folder away, unless it was killed.
        if not names.exists():
            return
        for file in names.iterdir():
            if file.name.isdecimal() or file.name.startswith("report"):
                file.unlink()
        (names / OWNER).unlink()
        names.rmdir()
    if output is not None and (text := watched.report()):
        output.write(f"\n{text}".encode())


def leave() -> bool:
    """Goes on in a process that no test and no runner waits for. False in the first one."""
    if os.fork():
        return False
    os.setsid()
    if os.fork():
        os._exit(0)
    # Some versions of ctest wait until nobody holds their pipes.
    nothing = os.open(os.devnull, os.O_RDWR)
    for stream in range(3):
        os.dup2(nothing, stream)
    return True


def main(what: str = "", pid: str = "0", place: str = "") -> int:
    if what == "full":
        print("" if may_run_all() else FULL_RUN)
        return 0 if may_run_all() else 3
    root = int(pid)
    if root < 2 or what not in ("ctest", "pytest") or not place:
        sys.exit(__doc__)
    owner = Path(place, OWNER)
    if what == "pytest" and not (owner.is_file() and owner.read_text(encoding="ascii") == pid):
        sys.exit(f"{place} is not the folder of the pytest run {pid}")
    if what == "ctest":
        args = processes()[root][1].split()[1:]
        if any(re.match(r"-N|--show-only|--print-labels", arg) for arg in args):
            return 0
        if not may_run_all() and is_full(args, Path(__file__).parents[1] / "CMakePresets.json"):
            print(FULL_RUN, file=sys.stderr)
            return 3
    if leave():
        path = Path(place)
        watch(root, None, path) if what == "ctest" else watch(root, path, path / "report")
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
