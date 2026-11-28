// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_QUANTILE_REFERENCE_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_QUANTILE_REFERENCE_H
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstddef>

namespace quantile_reference {

// The exact quantile of `values` by linear interpolation between ranks.
inline double exact_rule(dftracer::utils::dstd::Span<const double> values,
                         double q) {
    dftracer::utils::dstd::Vector<double> v(values.begin(), values.end());
    std::sort(v.begin(), v.end());
    const std::size_t n = v.size();
    if (q <= 0.0) return v.front();
    if (q >= 1.0) return v.back();
    const double pos = q * static_cast<double>(n - 1);
    const auto lo = static_cast<std::size_t>(pos);
    const double frac = pos - static_cast<double>(lo);
    if (lo + 1 >= n) return v[lo];
    return v[lo] * (1.0 - frac) + v[lo + 1] * frac;
}

}  // namespace quantile_reference

#endif
