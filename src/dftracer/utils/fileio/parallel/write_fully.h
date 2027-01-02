// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_PARALLEL_WRITE_FULLY_H
#define DFTRACER_UTILS_FILEIO_PARALLEL_WRITE_FULLY_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/optional.h>

#include <cstdint>

namespace dftracer::utils::fileio::parallel {

/// Writes all of @p data at @p offset, or at the position of the file when no
/// offset is given, which needs a file whose position the system keeps. Gives 0
/// or a negative errno, which the caller logs with its path.
coro::CoroTask<int> write_fully(
    dstd::NativeHandle file, dstd::ByteView data,
    dstd::Optional<std::uint64_t> offset = dstd::nullopt);

}  // namespace dftracer::utils::fileio::parallel

#endif  // DFTRACER_UTILS_FILEIO_PARALLEL_WRITE_FULLY_H
