// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_STORE_EXTENT_SIZE_H
#define DFTRACER_UTILS_STORE_EXTENT_SIZE_H

#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::store::engine {

/// The extent size P of a new data file, a multiple of 4096 in
/// [STORE_MIN_EXTENT_BYTES, STORE_MAX_EXTENT_BYTES].
///
/// A set `override_bytes` wins and is rejected with InvalidArgument when it is
/// not a multiple of 4096 or out of that range. Without one, `stripe_size`
/// (0 when unknown) becomes P, rounded down to a multiple of 4096 and capped at
/// STORE_MAX_EXTENT_BYTES; 0 gives STORE_DEFAULT_EXTENT_BYTES.
dstd::Expected<std::uint32_t, dstd::Error> choose_extent_size(
    std::size_t stripe_size, dstd::Optional<std::uint64_t> override_bytes);

/// choose_extent_size for the data files in `dir`: the Lustre stripe size of
/// `dir` and the DFTRACER_UTILS_STORE_EXTENT_BYTES override, both read here. An
/// unreadable stripe is unknown, not an error; a set but unparsable or
/// out-of-range override is InvalidArgument. Never throws.
dstd::Expected<std::uint32_t, dstd::Error> extent_size_for(dstd::PathView dir);

}  // namespace dftracer::utils::store::engine

#endif  // DFTRACER_UTILS_STORE_EXTENT_SIZE_H
