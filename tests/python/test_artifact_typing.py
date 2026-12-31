# SPDX-License-Identifier: MIT
"""Static-typing regression guard for the overloads of ``Artifact.save``."""

from . import typing_common as tc

_SAMPLE = tc.TYPING_DIR / "artifact_typed_sample.py"
_WRONG = tc.TYPING_DIR / "artifact_typed_wrong.py"

pytestmark = tc.requires_uvx


def test_typed_sample_checks_clean():
    tc.assert_clean(tc.run_ty(_SAMPLE))


def test_wrong_fixture_is_flagged():
    tc.assert_ty_flags(
        _WRONG, ["invalid-argument-type", "no-matching-overload", "too-many-positional-arguments"]
    )
