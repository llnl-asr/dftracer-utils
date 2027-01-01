// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_STORE_ERROR_H
#define DFTRACER_UTILS_TRACE_INDEX_STORE_ERROR_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::trace::index::store {

enum class IndexerErrorKind {
    DatabaseError,
    FileError,
    CompressionError,
    InvalidArgument,
    BuildError,
    UnknownError
};

/// An error of `code` with the message "<kind text>: <message>".
dstd::Error indexer_error(IndexerErrorKind kind, dstd::StringView message,
                          common::ErrorCode code = common::ErrorCode::Indexer);

/// The error of a read that stops because `file` got no index: "failed to
/// index <file>: <why>".
dstd::Error index_failure(dstd::PathView file, dstd::StringView why);

/// As above, and an out of memory or exhausted @p cause keeps its code.
dstd::Error index_failure(dstd::PathView file, const dstd::Error& cause);

}  // namespace dftracer::utils::trace::index::store

#endif  // DFTRACER_UTILS_TRACE_INDEX_STORE_ERROR_H
