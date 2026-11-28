# SPDX-License-Identifier: MIT
"""Key-value store: namespaces, batched writes and point-in-time reads, and the
order-preserving byte encoding of its keys and values."""

from __future__ import annotations

from .._public import set_home as _set_home
from ._codec import (
    MAX_DEPTH,
    BytesLike,
    Encodable,
    StoreAware,
    decode,
    encode,
    encode_prefix,
    matches_prefix,
    register_type,
)
from ._store import (
    Batch,
    CopyInfo,
    Namespace,
    PackReport,
    RawBatch,
    RawNamespace,
    Scope,
    ScopeState,
    Snapshot,
    SourceStat,
    Store,
)

__all__ = [
    "Batch",
    "MAX_DEPTH",
    "BytesLike",
    "CopyInfo",
    "Encodable",
    "Namespace",
    "PackReport",
    "RawBatch",
    "RawNamespace",
    "Scope",
    "ScopeState",
    "Snapshot",
    "SourceStat",
    "Store",
    "StoreAware",
    "decode",
    "encode",
    "encode_prefix",
    "matches_prefix",
    "register_type",
]

_set_home(__name__, globals(), __all__)
