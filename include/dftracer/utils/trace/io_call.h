// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_IO_CALL_H
#define DFTRACER_UTILS_TRACE_IO_CALL_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>

#include <cstdint>

namespace dftracer::utils::trace {

/// The numbers that a trace records for one call, by the name of the field.
struct IoCallArgs {
    dstd::Optional<std::int64_t> ret{};
    dstd::Optional<std::int64_t> size{};     ///< Bytes of one item.
    dstd::Optional<std::int64_t> ret_len{};  ///< Bytes of the text returned.
    dstd::Optional<std::int64_t> str_len{};  ///< Bytes of the text passed in.
};

struct IoBytes {
    std::uint64_t read = 0;
    std::uint64_t write = 0;
};

/// The bytes that the POSIX or STDIO call @p name moved, also of a kernel
/// function such as `__arm64_sys_read`. Both are 0 for a call that failed or
/// moves none, such as `open`. Nothing when the name is not known.
dstd::Optional<IoBytes> io_bytes(dstd::StringView name, const IoCallArgs& args);

}  // namespace dftracer::utils::trace

#endif  // DFTRACER_UTILS_TRACE_IO_CALL_H
