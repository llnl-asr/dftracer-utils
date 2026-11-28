# SPDX-License-Identifier: MIT
"""Static-typing regression guard for the group-by forms, collect_all, session
handles and Indexer results.

Runs ty and mypy --strict on the fixtures under tests/python/typing/: the
sample must check clean, and the wrong fixture must be flagged on every
deliberate mistake. This locks the overloads and the typed dicts that the public API returns.
"""

from . import typing_common as tc

_SAMPLE = tc.TYPING_DIR / "api_typed_sample.py"
_WRONG = tc.TYPING_DIR / "api_typed_wrong.py"
_WRONG_LINES = tc.wrong_lines(_WRONG)

pytestmark = tc.requires_uvx


def test_ty_sample_checks_clean():
    tc.assert_clean(tc.run_ty(_SAMPLE))


def test_mypy_sample_checks_clean(tmp_path):
    tc.assert_clean(tc.run_mypy(tmp_path, _SAMPLE))


def test_ty_flags_the_wrong_fixture():
    out = tc.rejected_output(tc.run_ty(_WRONG), "ty")
    tc.assert_diagnostics(
        out, ("type-assertion-failure", "invalid-argument-type", "missing-attribute")
    )
    tc.assert_line_per_mistake(out, _WRONG, _WRONG_LINES)


def test_mypy_flags_the_wrong_fixture(tmp_path):
    out = tc.rejected_output(tc.run_mypy(tmp_path, _WRONG), "mypy")
    tc.assert_diagnostics(
        out,
        ("attr-defined", "arg-type", "assert-type", "typeddict-item", "call-overload"),
        "[{}]",
    )
    tc.assert_line_per_mistake(out, _WRONG, _WRONG_LINES, ": error")
