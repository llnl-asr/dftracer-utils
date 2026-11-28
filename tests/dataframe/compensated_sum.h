// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_COMPENSATED_SUM_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_COMPENSATED_SUM_H

#include <dftracer/utils/dstd/span.h>

#include <cmath>

// Neumaier-compensated sum: the reference must not lose digits to the very
// cancellation under test (on some targets `long double` is a plain double).
inline double compensated_sum(dftracer::utils::dstd::Span<const double> v) {
    double sum = 0.0, c = 0.0;
    for (double x : v) {
        const double t = sum + x;
        c += std::fabs(sum) >= std::fabs(x) ? (sum - t) + x : (x - t) + sum;
        sum = t;
    }
    return sum + c;
}

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_COMPENSATED_SUM_H
