# SPDX-License-Identifier: MIT
"""Static-typing regression guard for DataFrame, LazyFrame and TraceViewer.

Runs ty and mypy --strict on the fixtures under tests/python/typing/: the
sample must check clean, and the wrong fixture must be flagged on every
deliberate mistake. This locks the ``Self`` returns, the plan and frame
types, and the column type of ``df["x"]``.
"""

from . import typing_common as tc

_SAMPLE = tc.TYPING_DIR / "frames_typed_sample.py"
_WRONG = tc.TYPING_DIR / "frames_typed_wrong.py"
_WRONG_LINES = tc.wrong_lines(_WRONG)

pytestmark = tc.requires_uvx


def test_ty_sample_checks_clean():
    tc.assert_clean(tc.run_ty(_SAMPLE))


def test_mypy_sample_checks_clean(tmp_path):
    tc.assert_clean(tc.run_mypy(tmp_path, _SAMPLE))


def test_ty_flags_the_wrong_fixture():
    out = tc.rejected_output(tc.run_ty(_WRONG), "ty")
    tc.assert_diagnostics(
        out,
        (
            "missing-attribute",
            "invalid-argument-type",
            "invalid-assignment",
            "type-assertion-failure",
        ),
    )
    tc.assert_line_per_mistake(out, _WRONG, _WRONG_LINES)


def test_mypy_flags_the_wrong_fixture(tmp_path):
    out = tc.rejected_output(tc.run_mypy(tmp_path, _WRONG), "mypy")
    tc.assert_diagnostics(
        out, ("attr-defined", "arg-type", "assignment", "assert-type", "misc"), "[{}]"
    )
    tc.assert_line_per_mistake(out, _WRONG, _WRONG_LINES, ": error")
