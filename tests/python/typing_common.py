# SPDX-License-Identifier: MIT
"""Runners and assertions shared by the static-typing guard tests."""

import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
TYPING_DIR = Path(__file__).parent / "typing"

# Pinned, so a new release of a checker cannot turn CI red.
TY = "ty@1.5.0"
MYPY = "mypy@2.5.0"

requires_uvx = pytest.mark.skipif(
    shutil.which("uvx") is None, reason="uvx not available to run the type checkers"
)


def wrong_lines(wrong: Path, marker: str = "#") -> int:
    return len(
        [
            line
            for line in wrong.read_text(encoding="utf-8").splitlines()
            if marker in line and not line.startswith(("#", '"""'))
        ]
    )


def run_ty(path: Path) -> subprocess.CompletedProcess:
    return subprocess.run(["uvx", TY, "check", str(path)], capture_output=True, text=True, cwd=ROOT)


def run_mypy(tmp_path: Path, *paths: Path, extra=()) -> subprocess.CompletedProcess:
    # Settings live in [tool.mypy] in pyproject.toml, read from the repo root.
    return subprocess.run(
        [
            "uvx",
            "--python",
            sys.executable,
            MYPY,
            "--strict",
            *extra,
            "--cache-dir",
            str(tmp_path / "mypy_cache"),
            *map(str, paths),
        ],
        capture_output=True,
        text=True,
        cwd=ROOT,
    )


def assert_clean(r: subprocess.CompletedProcess) -> None:
    assert r.returncode == 0, f"expected clean, got:\n{r.stdout}\n{r.stderr}"


def rejected_output(r: subprocess.CompletedProcess, tool: str) -> str:
    assert r.returncode != 0, f"{tool} accepted code with known errors"
    return r.stdout + r.stderr


def assert_diagnostics(out: str, names, form: str = "{}") -> None:
    for name in names:
        assert form.format(name) in out, f"expected {name} diagnostic, got:\n{out}"


def assert_ty_flags(wrong: Path, kinds) -> None:
    """ty rejects the wrong fixture with every one of `kinds` at a wrong line."""
    out = rejected_output(run_ty(wrong), "ty")
    assert_diagnostics(out, kinds)
    assert_line_per_mistake(out, wrong, wrong_lines(wrong))


def assert_mypy_flags(tmp_path: Path, wrong: Path, kinds) -> None:
    """mypy rejects the wrong fixture with every one of `kinds` at a wrong line."""
    out = rejected_output(run_mypy(tmp_path, wrong), "mypy")
    assert_diagnostics(out, kinds, "[{}]")
    assert_line_per_mistake(out, wrong, wrong_lines(wrong), ": error")


def assert_line_per_mistake(out: str, wrong: Path, lines: int, suffix: str = "") -> None:
    flagged = set(re.findall(rf"{re.escape(wrong.name)}:(\d+){suffix}", out))
    assert len(flagged) >= lines, f"expected a diagnostic per wrong line:\n{out}"
