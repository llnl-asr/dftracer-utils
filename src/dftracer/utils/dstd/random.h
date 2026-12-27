// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_RANDOM_H
#define DFTRACER_UTILS_DSTD_RANDOM_H

#include <dftracer/utils/dstd/result.h>

#include <cstdint>

namespace dftracer::utils::dstd {

/// 64 random bits of the system. It opens no file, so it also works when the
/// process has no descriptor left, where std::random_device throws.
Result<std::uint64_t> random_bits();

/// Bits that differ for each call and process, made of the clock, the process
/// id and a counter, so it cannot fail. Others can guess them.
std::uint64_t unique_bits() noexcept;

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_RANDOM_H
