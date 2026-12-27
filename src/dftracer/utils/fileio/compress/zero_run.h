// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_COMPRESS_ZERO_RUN_H
#define DFTRACER_UTILS_FILEIO_COMPRESS_ZERO_RUN_H

#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::fileio::compress {

/// The zeros that `bytes` opens with. Zeros before, between and after gzip
/// members are padding or a hole that a parallel writer has not filled yet, so
/// each reader of members passes over them.
inline std::size_t leading_zeros(dstd::Span<const std::uint8_t> bytes) {
    const auto data = std::find_if(bytes.begin(), bytes.end(),
                                   [](std::uint8_t b) { return b != 0; });
    return static_cast<std::size_t>(data - bytes.begin());
}

/// The first byte of `file` from `from` on that is not zero, or `to`. A file
/// that ends before `to` gives its end.
inline dstd::Result<std::uint64_t> skip_zeros(const dstd::File& file,
                                              std::uint64_t from,
                                              std::uint64_t to) {
    std::uint8_t block[std::size_t{16} << 10];
    std::uint64_t at = from;
    while (at < to) {
        const auto want = static_cast<std::size_t>(
            std::min<std::uint64_t>(sizeof block, to - at));
        const auto got =
            file.read_at(at, dstd::Span<std::uint8_t>(block, want));
        if (!got) return got.error();
        const std::size_t zeros =
            leading_zeros(dstd::Span<const std::uint8_t>(block, *got));
        at += zeros;
        if (zeros != *got || *got == 0) break;
    }
    return at;
}

}  // namespace dftracer::utils::fileio::compress

#endif  // DFTRACER_UTILS_FILEIO_COMPRESS_ZERO_RUN_H
