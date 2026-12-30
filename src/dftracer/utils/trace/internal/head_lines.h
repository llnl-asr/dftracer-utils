// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INTERNAL_HEAD_LINES_H
#define DFTRACER_UTILS_TRACE_INTERNAL_HEAD_LINES_H

#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>

namespace dftracer::utils::trace::internal {

/// Feeds `emit` the lines from the start of a gzip or plain file, the last one
/// without its newline too, until it returns false or `max_text` bytes of text
/// were read.
dstd::Result<void> for_each_head_line(
    const dstd::File& file, dstd::StringView path,
    dstd::FunctionRef<bool(dstd::StringView)> emit, std::size_t max_text);

}  // namespace dftracer::utils::trace::internal

#endif  // DFTRACER_UTILS_TRACE_INTERNAL_HEAD_LINES_H
