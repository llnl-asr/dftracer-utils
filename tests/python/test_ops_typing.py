# SPDX-License-Identifier: MIT
"""Static-typing regression guard for the typed DataFrame analytical-op surface.

Runs the type checker on two fixtures under tests/python/typing/: the sample
must check clean, and the wrong fixture must be flagged on every deliberate
mistake (bad enum literal, misspelled/mistyped/wrong-arity window spec). This
locks the DataFrame method signatures so a future edit cannot silently loosen
them.
"""

from . import typing_common as tc

_SAMPLE = tc.TYPING_DIR / "ops_typed_sample.py"
_WRONG = tc.TYPING_DIR / "ops_typed_wrong.py"

pytestmark = tc.requires_uvx


def test_typed_sample_checks_clean():
    tc.assert_clean(tc.run_ty(_SAMPLE))


def test_wrong_fixture_is_flagged():
    out = tc.rejected_output(tc.run_ty(_WRONG), "type checker")
    assert "invalid-argument-type" in out, f"expected diagnostic, got:\n{out}"
    for fn in ("join", "gap_fill", "asof", "window"):
        assert f"`DataFrame.{fn}`" in out, f"expected a {fn} diagnostic, got:\n{out}"
    assert out.count("invalid-argument-type") >= 6, f"expected all 6 flagged, got:\n{out}"
