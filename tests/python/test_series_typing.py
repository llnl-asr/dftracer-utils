# SPDX-License-Identifier: MIT
"""Static-typing regression guard for the generic ``Series``.

Runs ty and mypy --strict on the fixtures under tests/python/typing/: the
sample must check clean with every public Series method group asserted, the
constructor sample must check clean under mypy, and the wrong fixture must be
flagged on every deliberate mistake. This locks the element type, the ``Self``
returns, the promotion rules and the dtype-literal ``cast``.
"""

from . import typing_common as tc

_SAMPLE = tc.TYPING_DIR / "series_typed_sample.py"
_CTOR = tc.TYPING_DIR / "series_ctor_sample.py"
_WRONG = tc.TYPING_DIR / "series_typed_wrong.py"
_WRONG_LINES = tc.wrong_lines(_WRONG)

pytestmark = tc.requires_uvx


def test_ty_sample_checks_clean():
    tc.assert_clean(tc.run_ty(_SAMPLE))


def test_mypy_sample_checks_clean(tmp_path):
    tc.assert_clean(tc.run_mypy(tmp_path, _SAMPLE))


def test_mypy_constructor_sample_checks_clean(tmp_path):
    tc.assert_clean(tc.run_mypy(tmp_path, _CTOR))


def test_ty_flags_the_wrong_fixture():
    out = tc.rejected_output(tc.run_ty(_WRONG), "ty")
    tc.assert_diagnostics(
        out,
        (
            "invalid-attribute-access",
            "missing-attribute",
            "invalid-argument-type",
            "unsupported-operator",
            "no-matching-overload",
            "invalid-assignment",
            "type-assertion-failure",
        ),
    )
    tc.assert_line_per_mistake(out, _WRONG, _WRONG_LINES)


def test_mypy_flags_the_wrong_fixture(tmp_path):
    out = tc.rejected_output(tc.run_mypy(tmp_path, _WRONG), "mypy")
    tc.assert_diagnostics(
        out,
        (
            "misc",
            "attr-defined",
            "call-overload",
            "arg-type",
            "operator",
            "assignment",
            "assert-type",
        ),
        "[{}]",
    )
    tc.assert_line_per_mistake(out, _WRONG, _WRONG_LINES, ": error")
