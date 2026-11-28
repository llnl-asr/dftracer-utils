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
_TY_KINDS = ("type-assertion-failure", "invalid-argument-type", "missing-attribute")
_MYPY_KINDS = (
    "attr-defined",
    "arg-type",
    "assert-type",
    "typeddict-item",
    "call-overload",
)

pytestmark = tc.requires_uvx


def test_ty_sample_checks_clean():
    tc.assert_clean(tc.run_ty(_SAMPLE))


def test_mypy_sample_checks_clean(tmp_path):
    tc.assert_clean(tc.run_mypy(tmp_path, _SAMPLE))


def test_ty_flags_the_wrong_fixture():
    tc.assert_ty_flags(_WRONG, _TY_KINDS)


def test_mypy_flags_the_wrong_fixture(tmp_path):
    tc.assert_mypy_flags(tmp_path, _WRONG, _MYPY_KINDS)
