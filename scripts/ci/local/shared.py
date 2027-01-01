# SPDX-License-Identifier: MIT
"""What the Linux and the Mac machines of run.py share."""

from __future__ import annotations

import contextlib
import fcntl
import os
import shutil
import subprocess
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple

HERE = Path(__file__).resolve().parent
KEEP_LOG_DAYS = 7
SPARE_DISK_GB = 10
CACHE_GB = 10
CCACHE_GB = 30

# All users of a Linux host share the LXD storage, so they share the locks. A Mac has its own folder.
LOCKS = [Path("/tmp")]

# Set when this run ends early. No job starts a machine after that.
STOP = threading.Event()


def out(*command: str, cwd: Path | None = None) -> str:
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True, cwd=cwd).stdout


def say(text: str) -> None:
    print(time.strftime("%H:%M:%S"), text, flush=True)


@contextlib.contextmanager
def locked(name: str) -> Iterator[None]:
    path = LOCKS[0] / f"dftu-ci-{name}.lock"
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


class Folders(NamedTuple):
    """Where a job finds things in its machine."""

    home: str
    work: str
    cache: str
    repo: str


def make_folders(home: Path, systems: list[str]) -> None:
    for name in ("ccache", "web", "uv", "pip", "npm", "cpmsource", *systems):
        (home / "cache" / name).mkdir(parents=True, exist_ok=True)
    for name in ("runs", "remote"):
        (home / name).mkdir(exist_ok=True)


def trim_caches(home: Path) -> None:
    """Keeps each cache small. ccache has its own limit. Call it when no machine runs."""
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
    new = folder / f"ccache.conf.{os.getpid()}"
    new.write_text(f"max_size = {limit}G\n")
    # A machine that runs never reads half of it.
    new.replace(folder / "ccache.conf")


def delete_old(folder: Path) -> None:
    for old in folder.iterdir():
        if old.is_dir() and time.time() - old.stat().st_mtime > KEEP_LOG_DAYS * 86400:
            shutil.rmtree(old, ignore_errors=True)
