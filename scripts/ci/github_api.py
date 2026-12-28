# SPDX-License-Identifier: MIT
"""Calls to the GitHub API through ``gh``, with a second try after a server error."""

from __future__ import annotations

import json
import os
import subprocess
import time


class ApiError(RuntimeError):
    pass


def _gh(args: list[str]) -> str:
    error = ""
    for wait in (5, 20, None):
        reply = subprocess.run(["gh", "api", *args], capture_output=True, text=True, check=False)
        if reply.returncode == 0:
            return reply.stdout
        error = reply.stderr.strip()
        if wait is None or "HTTP 4" in error or "unknown flag" in error:
            break
        time.sleep(wait)
    raise ApiError(f"{args[-1]}: {error}")


def _url(path: str) -> str:
    return f"repos/{os.environ['GITHUB_REPOSITORY']}/{path}"


def api(path: str, jq: str, pages: bool = False) -> list:
    """The values that ``jq`` prints, one for each line."""
    more = ["--paginate"] if pages else []
    out = _gh([*more, "--jq", f"{jq} | tojson", _url(path)])
    return [json.loads(line) for line in out.splitlines()]


def log(path: str) -> str:
    try:
        return _gh(["--allow-escape-sequences", _url(path)])
    except ApiError as error:
        # An older gh prints them without a flag.
        if "unknown flag" not in str(error):
            raise
        return _gh([_url(path)])


def calls_left() -> int:
    return int(_gh(["--jq", ".resources.core.remaining", "rate_limit"]))


def post(path: str) -> None:
    _gh(["--method", "POST", _url(path)])
