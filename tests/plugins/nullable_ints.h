// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_NULLABLE_INTS_H
#define DFTRACER_UTILS_TESTS_PLUGINS_NULLABLE_INTS_H

#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::plugin_test {

// An Int64 series of `values`; row i is null when `null_every` divides i + 1,
// and zero means no nulls.
inline dataframe::Series nullable_ints(dstd::Vector<std::int64_t> values,
                                       std::int64_t null_every = 0) {
    dstd::Vector<std::uint8_t> valid((values.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < values.size(); ++i)
        if (null_every == 0 ||
            (static_cast<std::int64_t>(i) + 1) % null_every != 0)
            valid[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    return dataframe::Series::flat_i64(
        values.data(), static_cast<std::int64_t>(values.size()),
        null_every == 0 ? nullptr : valid.data());
}

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_NULLABLE_INTS_H
