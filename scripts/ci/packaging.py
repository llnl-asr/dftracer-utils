#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Make the dftracer-utils and dftracer-utils-native files from one source tree.

A wheel built with DFTRACER_UTILS_NATIVE_DIR=dftracer_utils_native holds both
packages. ``split`` sorts its files into two wheels and changes no binary.
``sdist`` edits pyproject.toml in a CI checkout for one of the two projects.
``check`` compares the metadata of the files of one version, as uv expects it to match.
``published`` prints which files of a version PyPI has.
"""

from __future__ import annotations

import argparse
import base64
import fnmatch
import hashlib
import json
import re
import subprocess
import sys
import tarfile
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

MAIN = "dftracer-utils"
NATIVE = "dftracer-utils-native"
NATIVE_DIR = "dftracer_utils_native"
SUMMARY = "Libraries, tools and headers of dftracer-utils"
README = "Install `dftracer-utils`. It needs one exact version of this package."
LANES = {
    "manylinux.*_x86_64": "linux",
    "manylinux.*_aarch64": "linux",
    "macosx_.*_arm64": "mac",
    "win_amd64": "windows",
}
PYTHONS = ("cp310", "cp311", "cp312", "cp313", "cp314", "cp315")


def pin(version: str) -> str:
    return f"{NATIVE}=={version}"


def _headers(metadata: str) -> tuple[list[str], str]:
    head, _, body = metadata.partition("\n\n")
    return head.splitlines(), body


def main_metadata(metadata: str, native_version: str) -> str:
    head, body = _headers(metadata)
    if any(line.startswith(f"Requires-Dist: {NATIVE}") for line in head):
        raise SystemExit("packaging.py: the wheel already names the native package")
    at = next(
        i for i, line in enumerate(head) if line.startswith(("Provides-Extra:", "Description-"))
    )
    head.insert(at, f"Requires-Dist: {pin(native_version)}")
    return "\n".join(head) + "\n\n" + body


def native_metadata(metadata: str, native_version: str) -> str:
    keep = ("Metadata-Version:", "Author", "License", "Requires-Python:")
    head = [line for line in _headers(metadata)[0] if line.startswith(keep)]
    head[1:1] = [f"Name: {NATIVE}", f"Version: {native_version}", f"Summary: {SUMMARY}"]
    head.append("Description-Content-Type: text/markdown")
    return "\n".join(head) + "\n\n" + README + "\n"


def _write_wheel(
    source: zipfile.ZipFile, path: Path, entries: list[tuple[zipfile.ZipInfo, str, bytes | None]]
) -> None:
    """Write ``entries`` (source entry, name, new content or None to copy) and RECORD."""
    rows = []
    record = zipfile.ZipInfo()
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as out:
        for info, name, content in entries:
            new = zipfile.ZipInfo(name, info.date_time)
            new.external_attr = info.external_attr
            new.compress_type = zipfile.ZIP_DEFLATED
            if name.endswith(".dist-info/RECORD"):
                record = new
                continue
            data = source.read(info) if content is None else content
            out.writestr(new, data)
            digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
            rows.append(f"{name},sha256={digest},{len(data)}\n")
        out.writestr(record, "".join(rows) + f"{record.filename},,\n")


def split(wheel: Path, native_version: str, out: Path) -> tuple[Path, Path]:
    """Split a full wheel into the main wheel and the native wheel in ``out``."""
    name, version, python, abi, platform = wheel.stem.split("-")
    dist_info = f"{name}-{version}.dist-info/"
    native_info = f"{NATIVE_DIR}-{native_version}.dist-info/"
    main_files: list[tuple[zipfile.ZipInfo, str, bytes | None]] = []
    native_files: list[tuple[zipfile.ZipInfo, str, bytes | None]] = []
    out.mkdir(parents=True, exist_ok=True)
    main_path = out / wheel.name
    native_path = out / f"{NATIVE_DIR}-{native_version}-py3-none-{platform}.whl"
    with zipfile.ZipFile(wheel) as source:
        for info in source.infolist():
            path = info.filename
            if info.is_dir():
                continue
            if path.startswith(f"{NATIVE_DIR}/"):
                native_files.append((info, path, None))
                continue
            if not path.startswith(dist_info):
                main_files.append((info, path, None))
                continue
            part = path[len(dist_info) :]
            text = source.read(info).decode() if part in ("METADATA", "WHEEL") else ""
            if part == "METADATA":
                main_files.append((info, path, main_metadata(text, native_version).encode()))
                native = native_metadata(text, native_version).encode()
                native_files.append((info, native_info + part, native))
            elif part == "WHEEL":
                main_files.append((info, path, None))
                tags = re.sub(rf"(?m)^Tag: {python}-{abi}-", "Tag: py3-none-", text)
                native_files.append((info, native_info + part, tags.encode()))
            else:
                main_files.append((info, path, None))
                if part == "RECORD" or part.startswith("licenses/"):
                    native_files.append((info, native_info + part, None))
        libraries = (
            f"{NATIVE_DIR}/bin/dftracer_utils.dll"
            if platform.startswith("win")
            else f"{NATIVE_DIR}/lib/*"
        )
        if not any(fnmatch.fnmatch(name, libraries) for _, name, _ in native_files):
            raise SystemExit(f"packaging.py: {wheel.name} has no {libraries}")
        _write_wheel(source, main_path, main_files)
        _write_wheel(source, native_path, native_files)
    return main_path, native_path


def _replace(text: str, old: str, new: str) -> str:
    if text.count(old) != 1:
        raise SystemExit(f"packaging.py: pyproject.toml does not hold {old!r} exactly once")
    return text.replace(old, new)


def main_pyproject(text: str, native_version: str) -> str:
    text = _replace(
        text, "\ndependencies = [\n", f'\ndependencies = [\n  "{pin(native_version)}",\n'
    )
    text = _replace(text, "\nwheel.exclude = [\n", f'\nwheel.exclude = [\n  "{NATIVE_DIR}/**",\n')
    return _native_layout(text)


def native_pyproject(text: str) -> str:
    start, end = text.index("[project]\n"), text.index("[build-system]\n")
    python = re.search(r"(?m)^requires-python = .*$", text[start:end])
    if python is None:
        raise SystemExit("packaging.py: pyproject.toml has no requires-python")
    project = f"""[project]
name = "{NATIVE}"
dynamic = ["version"]
description = "{SUMMARY}"
readme = {{ text = "{README}", content-type = "text/markdown" }}
{python.group()}
license = {{ text = "MIT" }}

"""
    text = text[:start] + project + text[end:]
    text = _replace(
        text, 'wheel.packages = ["python/dftracer"]', 'wheel.packages = []\nwheel.py-api = "py3"'
    )
    text = _replace(text, "-DDFTRACER_UTILS_BUILD_PYTHON=ON", "-DDFTRACER_UTILS_BUILD_PYTHON=OFF")
    return _native_layout(text)


def _native_layout(text: str) -> str:
    if "-DDFTRACER_UTILS_NATIVE_DIR=" in text:
        raise SystemExit(
            "packaging.py: pyproject.toml is already edited, start from a clean checkout"
        )
    return _replace(
        text,
        "\ncmake.args = [\n",
        f'\ncmake.args = [\n  "-DDFTRACER_UTILS_NATIVE_DIR={NATIVE_DIR}",\n',
    )


def is_complete(filenames: list[str], lane: str = "all") -> bool:
    """True when ``filenames`` is every file of ``lane``.

    ``all`` is Linux and macOS, because Windows only warns.
    The native wheels have no Python version. The sdist belongs to the Mac lane: before the
    macOS wheels are up, pip would build it on macOS in place of taking the last version.
    """
    native = any(name.startswith(f"{NATIVE_DIR}-") for name in filenames)
    tags = ["py3-none"] if native else [f"{python}-{python}" for python in PYTHONS]
    lanes = ("linux", "mac") if lane == "all" else (lane,)
    platforms = [platform for platform, its in LANES.items() if its in lanes]
    wanted = [rf"-{tag}-{platform}\.whl" for tag in tags for platform in platforms]
    if "mac" in lanes:
        wanted.append(r"\.tar\.gz")
    return len(filenames) == len(wanted) and all(
        any(re.search(rf"{end}$", name) for name in filenames) for end in wanted
    )


def state(files: list[dict], lane: str = "all") -> str:
    """``absent``, ``linux``, ``complete`` or ``partial`` from the PyPI file list."""
    if not files:
        return "absent"
    is_windows = lane == "windows"
    names = [
        file["filename"]
        for file in files
        if not file["yanked"] and file["filename"].endswith("-win_amd64.whl") == is_windows
    ]
    if is_windows:
        return "complete" if is_complete(names, lane) else "partial" if names else "absent"
    if is_complete(names):
        return "complete"
    return "linux" if is_complete(names, "linux") else "partial"


def published(project: str, version: str, lane: str = "all") -> str:
    try:
        with urllib.request.urlopen(
            f"https://pypi.org/pypi/{project}/{version}/json", timeout=60
        ) as reply:
            return state(json.load(reply)["urls"], lane)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return "absent"
        raise


def _dependencies(path: Path) -> tuple[str, ...]:
    if path.suffix == ".whl":
        with zipfile.ZipFile(path) as wheel:
            name = next(n for n in wheel.namelist() if n.endswith(".dist-info/METADATA"))
            text = wheel.read(name).decode()
    else:
        with tarfile.open(path) as sdist:
            member = sdist.extractfile(f"{path.name.removesuffix('.tar.gz')}/PKG-INFO")
            assert member is not None
            text = member.read().decode()
    keys = ("Name:", "Version:", "Requires-Dist:", "Requires-Python:", "Provides-Extra:")
    return tuple(sorted(line for line in _headers(text)[0] if line.startswith(keys)))


def check(folder: Path, lane: str = "all") -> None:
    """Fail unless ``folder`` holds every file of ``lane``, all with the same dependencies."""
    files = sorted(folder.iterdir())
    if not is_complete([file.name for file in files], lane):
        raise SystemExit(
            f"packaging.py: a file is missing or extra: {[file.name for file in files]}"
        )
    found = {_dependencies(file): file.name for file in files}
    if len(found) != 1:
        raise SystemExit(f"packaging.py: the metadata differs between {sorted(found.values())}")


def check_sdist(sdist: Path) -> None:
    """Fail unless ``sdist`` holds each tracked file and built web page that a build reads."""
    tracked = subprocess.run(
        ["git", "ls-files", "CMakeLists.txt", "VERSION", "cmake", "include", "python", "src"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    with tarfile.open(sdist) as archive:
        packed = {name.partition("/")[2] for name in archive.getnames()}
    web = ["web/dist/index.html", "web/dist/api.html"] if Path("web/dist").is_dir() else []
    missing = sorted({*tracked, *web} - packed)
    if missing:
        raise SystemExit(f"packaging.py: {sdist.name} lacks {len(missing)} files: {missing[:20]}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("split")
    command.add_argument("wheel", type=Path)
    command.add_argument("--native-version", required=True)
    command.add_argument("--out", type=Path, required=True)
    command = commands.add_parser("sdist")
    command.add_argument("project", choices=("main", "native"))
    command.add_argument("--native-version", required=True)
    command = commands.add_parser("check")
    command.add_argument("folder", type=Path)
    command.add_argument("--lane", choices=("linux", "mac", "windows", "all"), default="all")
    command = commands.add_parser("check-sdist")
    command.add_argument("sdist", type=Path)
    command = commands.add_parser("published")
    command.add_argument("project", choices=(MAIN, NATIVE))
    command.add_argument("version")
    command.add_argument("--lane", choices=("windows", "all"), default="all")
    args = parser.parse_args()

    if args.command == "split":
        for path in split(args.wheel, args.native_version, args.out):
            print(f"{path} {path.stat().st_size / 1e6:.1f} MB")
    elif args.command == "sdist":
        path = Path("pyproject.toml")
        text = path.read_text()
        path.write_text(
            main_pyproject(text, args.native_version)
            if args.project == "main"
            else native_pyproject(text)
        )
    elif args.command == "check":
        check(args.folder, args.lane)
    elif args.command == "check-sdist":
        check_sdist(args.sdist)
    else:
        print(published(args.project, args.version, args.lane))
    return 0


if __name__ == "__main__":
    sys.exit(main())
