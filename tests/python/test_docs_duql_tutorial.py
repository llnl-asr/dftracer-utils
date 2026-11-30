# SPDX-License-Identifier: MIT
"""The duql tutorial runs as written: each Python block on the page runs in
order, and each block followed by a text block prints that text."""

import contextlib
import io
import re
import textwrap
from pathlib import Path

import pytest

pytest.importorskip("pandas")

ROOT = Path(__file__).resolve().parents[2]
PAGE = ROOT / "docs" / "source" / "tutorials" / "duql-first-steps.rst"
BLOCK = re.compile(r"^(\s*)\.\. code-block:: (\w+)\s*$")
EXERCISE = re.compile(r"[Rr]un ``([^`]+)``\.\n\n\.\. code-block:: text\n\n((?:   .*\n)+)")


def _blocks(path):
    lines = path.read_text(encoding="utf-8").splitlines()
    i = 0
    while i < len(lines):
        m = BLOCK.match(lines[i])
        i += 1
        if not m:
            continue
        indent = len(m.group(1))
        while i < len(lines) and lines[i].lstrip().startswith(":"):
            i += 1
        start = i
        body = []
        while i < len(lines):
            line = lines[i]
            if line.strip() and len(line) - len(line.lstrip()) <= indent:
                break
            body.append(line)
            i += 1
        yield start + 1, m.group(2), textwrap.dedent("\n".join(body)).strip("\n")


def _pairs():
    blocks = list(_blocks(PAGE))
    for k, (line, lang, code) in enumerate(blocks):
        if lang != "python":
            continue
        nxt = blocks[k + 1] if k + 1 < len(blocks) else None
        expected = nxt[2] if nxt is not None and nxt[1] == "text" else None
        yield line, code, expected


def _norm(text):
    return "\n".join(line.rstrip() for line in text.strip("\n").splitlines())


def test_tutorial_runs_as_written(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    pairs = list(_pairs())
    assert len(pairs) > 20
    ns = {"__name__": "__tutorial__"}
    for line, code, expected in pairs:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            exec(compile(code, f"{PAGE.name}:{line}", "exec"), ns)
        if expected is not None:
            assert _norm(out.getvalue()) == _norm(expected), f"{PAGE.name}:{line}"
    exercises = EXERCISE.findall(PAGE.read_text(encoding="utf-8"))
    assert len(exercises) == 3
    for query, expected in exercises:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            ns["show"](query)
        assert _norm(out.getvalue()) == _norm(textwrap.dedent(expected)), query
