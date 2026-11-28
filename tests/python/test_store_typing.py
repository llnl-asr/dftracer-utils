# SPDX-License-Identifier: MIT
"""Static-typing regression guard for the typed key-value store API.

The sample under tests/python/typing/ must check clean, which includes each
assert_type for the overloads. The wrong fixture must be flagged on every
deliberate mistake.
"""

from . import typing_common as tc

_SAMPLE = tc.TYPING_DIR / "store_typed_sample.py"
_WRONG = tc.TYPING_DIR / "store_typed_wrong.py"

pytestmark = tc.requires_uvx


def test_typed_sample_checks_clean():
    tc.assert_clean(tc.run_ty(_SAMPLE))


def test_wrong_fixture_is_flagged():
    out = tc.rejected_output(tc.run_ty(_WRONG), "type checker")
    assert out.count("`Batch.put`") == 2, f"expected both put mistakes flagged, got:\n{out}"
    assert "no attribute `fold`" in out, f"expected the fold mistake, got:\n{out}"
    assert out.count("No overload of bound method `Snapshot.get`") == 2, out
    assert out.count("No overload of bound method `Store.namespace`") == 1, out
    assert "`register_type`" in out, f"expected the register_type mistake, got:\n{out}"
    assert "Found 8 diagnostics" in out, f"expected all 8 flagged, got:\n{out}"
