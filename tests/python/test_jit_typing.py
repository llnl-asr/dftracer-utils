# SPDX-License-Identifier: MIT
"""Static-typing regression guard for the typed @jit.plugin DSL.

Runs ty and mypy --strict on two fixtures under tests/python/typing/: the
sample must check clean and cover every name in ``jit.__all__``, and the wrong
fixture must be flagged on every deliberate mistake. mypy also checks the jit
modules themselves. This locks the DSL signatures so a future edit cannot
silently loosen them.
"""

import re

from dftracer.utils import jit

from . import typing_common as tc

_SAMPLE = tc.TYPING_DIR / "jit_typed_sample.py"
_WRONG = tc.TYPING_DIR / "jit_typed_wrong.py"
_JIT_SOURCES = [
    tc.ROOT / "python" / "dftracer" / "utils" / "jit" / "__init__.py",
    tc.ROOT / "python" / "dftracer" / "utils" / "jit" / "ops.py",
    tc.ROOT / "python" / "dftracer" / "utils" / "jit" / "_batch.py",
    tc.ROOT / "python" / "dftracer" / "utils" / "jit" / "_flow.py",
    tc.ROOT / "python" / "dftracer" / "utils" / "jit" / "_channels.py",
]

pytestmark = tc.requires_uvx


def test_typed_sample_checks_clean():
    tc.assert_clean(tc.run_ty(_SAMPLE))


def test_wrong_fixture_is_flagged():
    out = tc.rejected_output(tc.run_ty(_WRONG), "type checker")
    tc.assert_diagnostics(
        out,
        (
            "unsupported-operator",
            "missing-argument",
            "missing-attribute",
            "invalid-argument-type",
        ),
    )


def test_mypy_sample_and_jit_modules_check_clean(tmp_path):
    tc.assert_clean(tc.run_mypy(tmp_path, _SAMPLE, *_JIT_SOURCES))


def test_mypy_flags_the_wrong_fixture(tmp_path):
    out = tc.rejected_output(tc.run_mypy(tmp_path, _WRONG), "mypy")
    tc.assert_diagnostics(
        out, ("arg-type", "call-arg", "attr-defined", "call-overload", "operator", "misc"), "[{}]"
    )
    wrong_lines = len(re.findall(r"jit_typed_wrong\.py:\d+: error:", out))
    assert wrong_lines >= 20, f"expected one diagnostic per wrong use, got {wrong_lines}:\n{out}"


def test_sample_covers_every_public_jit_name():
    src = _SAMPLE.read_text(encoding="utf-8")

    def used(name: str) -> bool:
        n = re.escape(name)
        return bool(re.search(rf"\bjit\.{n}\b", src) or re.search(rf"^\s+{n},$", src, re.M))

    missing = [n for n in jit.__all__ if not used(n)]
    assert not missing, f"jit_typed_sample.py never uses: {missing}"
