#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Lists the tests of the last ctest run that used half of their time limit."""

import argparse
import json
import os
import re
import subprocess
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=Path)
    parser.add_argument("limit", type=float, help="seconds, for a test with no TIMEOUT")
    args = parser.parse_args()

    log = args.build / "Testing/Temporary/LastTest.log"
    if not log.exists():
        return
    listed = subprocess.run(
        ["ctest", "--test-dir", args.build, "--show-only=json-v1"],
        check=True,
        capture_output=True,
        text=True,
    )
    limits = {
        test["name"]: prop["value"]
        for test in json.loads(listed.stdout)["tests"]
        for prop in test.get("properties", [])
        if prop["name"] == "TIMEOUT"
    }
    used = []
    name = ""
    for line in log.read_text(errors="replace").splitlines():
        if found := re.match(r"\d+/\d+ Testing: (\S+)", line):
            name = found[1]
        elif found := re.match(r"Test time = +([\d.]+) sec", line):
            limit = limits.get(name, args.limit)
            used.append((float(found[1]) / limit, limit, name))
    lines = [
        f"    {share:4.0%} of {limit:.0f} s  {name}\n"
        for share, limit, name in sorted(used, reverse=True)
        if share >= 0.5
    ]
    print("".join(lines), end="")
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as out:
            out.writelines(lines)


if __name__ == "__main__":
    main()
