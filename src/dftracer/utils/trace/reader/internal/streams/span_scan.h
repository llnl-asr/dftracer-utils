// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_READER_INTERNAL_STREAMS_SPAN_SCAN_H
#define DFTRACER_UTILS_TRACE_READER_INTERNAL_STREAMS_SPAN_SCAN_H

// Scanning a span for lines, shared by the line streams. Internal; not
// installed.

#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstring>

namespace dftracer::utils::trace::reader::internal {

/// The first newline of @p span at or after @p from; null when there is none.
inline const char* find_newline_from(dstd::Span<const char> span,
                                     std::size_t from) {
    return static_cast<const char*>(
        std::memchr(span.data() + from, '\n', span.size() - from));
}

/// Appends the part of @p span at or after @p from to @p out.
inline void append_from(dstd::String& out, dstd::Span<const char> span,
                        std::size_t from) {
    out.append(span.data() + from, span.size() - from);
}

}  // namespace dftracer::utils::trace::reader::internal

#endif  // DFTRACER_UTILS_TRACE_READER_INTERNAL_STREAMS_SPAN_SCAN_H
