#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Build and run the C++ programs of the tutorials against an installed tree.

A page's Python blocks that import only SETUP_MODULES write its traces. Each C++
block with a main() is built the way the page says, runs in that folder and
must print the page's next text block.
"""

import argparse
import ast
import re
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

BLOCK = re.compile(r"( *)\.\. code-block:: (\S+)\s*$")

SETUP_MODULES = {"gzip", "os", "shutil"}

PROJECT = """\
cmake_minimum_required(VERSION 3.20)
project(docs_examples LANGUAGES C CXX)
find_package(dftracer_utils REQUIRED)
file(GLOB programs *.cpp)
foreach(source ${programs})
  get_filename_component(name ${source} NAME_WE)
  add_executable(${name} ${source})
  target_link_libraries(${name} PRIVATE dftracer::utils)
endforeach()
"""


def blocks(page):
    lines = page.read_text().splitlines()
    i = 0
    while i < len(lines):
        head = BLOCK.match(lines[i])
        i += 1
        if not head:
            continue
        start, body = i, []
        while i < len(lines) and (
            not lines[i].strip() or len(lines[i]) - len(lines[i].lstrip()) > len(head[1])
        ):
            body.append(lines[i])
            i += 1
        while body and re.match(r"\s*:[\w-]+:", body[0]):
            body.pop(0)
        yield head[2], start, textwrap.dedent("\n".join(body)).strip("\n")


def imports(code):
    names = set()
    for node in ast.walk(ast.parse(code)):
        if isinstance(node, ast.Import):
            names |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            names.add(node.module)
    return names


def empty_dir(path):
    shutil.rmtree(path, ignore_errors=True)
    path.mkdir(parents=True)
    return path


def words(text):
    return [line.split() for line in text.splitlines()]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--docs", type=Path, required=True)
    ap.add_argument("--work", type=Path, required=True)
    ap.add_argument("--cmake", required=True)
    ap.add_argument("configure", nargs="*")
    args = ap.parse_args()

    source = empty_dir(args.work / "source")
    build = empty_dir(args.work / "build")
    (source / "CMakeLists.txt").write_text(PROJECT)
    runs, unmatched = [], []
    for page in sorted(args.docs.glob("tutorials/*.rst")):
        if "int main(" not in page.read_text():
            continue
        data = empty_dir(args.work / page.stem)
        program = None
        for language, line, text in blocks(page):
            if language == "python" and set() < imports(text) <= SETUP_MODULES:
                subprocess.run([sys.executable, "-c", text], cwd=data, check=True)
            elif language == "cpp" and "int main(" in text:
                unmatched += [program] if program else []
                program = f"{page.stem.replace('-', '_')}_{line}"
                (source / f"{program}.cpp").write_text(text + "\n")
            elif language == "text" and program:
                runs.append((program, data, f"{page.name}:{line}", text))
                program = None
        unmatched += [program] if program else []
    if unmatched or not runs:
        sys.exit(f"C++ programs with no expected output: {unmatched or 'all'}")

    subprocess.run([args.cmake, "-S", source, "-B", build, *args.configure], check=True)
    subprocess.run([args.cmake, "--build", build], check=True)
    failed = 0
    for program, data, where, expected in runs:
        got = subprocess.run([build / program], cwd=data, stdout=subprocess.PIPE, text=True)
        if got.returncode or words(got.stdout) != words(expected):
            failed += 1
            print(f"{where}: exit {got.returncode}, printed\n{got.stdout}\nnot\n{expected}")
    print(f"{len(runs)} programs, {failed} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
