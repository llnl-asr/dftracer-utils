// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INTERNAL_IO_CALL_TABLE_H
#define DFTRACER_UTILS_TRACE_INTERNAL_IO_CALL_TABLE_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/io_call.h>

#include <cstdint>

namespace dftracer::utils::trace::internal {

/// Which argument of a call tells the bytes that it moved.
enum class MovedBytes : std::uint8_t {
    None,
    Ret,
    RetTimesSize,  ///< the call returns items
    One,           ///< the call returns the character
    RetLen,
    StrLen
};

/// What a POSIX or STDIO call does to its file.
struct IoCall {
    dstd::StringView op;  ///< read, write, open, delete or meta
    MovedBytes bytes = MovedBytes::None;

    /// The bytes that the call with these arguments moved, 0 when it failed.
    std::uint64_t bytes_moved(const IoCallArgs& args) const;
};

/// The kind of the call @p name, also of a kernel function such as
/// `__arm64_sys_read`. Nothing when the name is not known.
dstd::Optional<IoCall> io_call_of(dstd::StringView name);

}  // namespace dftracer::utils::trace::internal

#endif  // DFTRACER_UTILS_TRACE_INTERNAL_IO_CALL_TABLE_H
