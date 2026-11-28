# SPDX-License-Identifier: MIT
"""Helpers shared by the store tests."""

from dftracer.utils.store import _codec as store_codec


def restore_codec_registry():
    """Yield, then put the codec registries back as they were."""
    by_class = dict(store_codec._by_class)
    by_id = dict(store_codec._by_id)
    unaware = set(store_codec._unaware)
    yield
    store_codec._by_class.clear()
    store_codec._by_class.update(by_class)
    store_codec._by_id.clear()
    store_codec._by_id.update(by_id)
    store_codec._unaware.clear()
    store_codec._unaware.update(unaware)
