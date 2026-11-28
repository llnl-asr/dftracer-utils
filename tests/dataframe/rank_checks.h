// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_RANK_CHECKS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_RANK_CHECKS_H

#include <dftracer/utils/dataframe/series.h>
#include <doctest/doctest.h>

// The percentile ranks of three rows holding 10, 30 and 20 in this order.
inline void check_percentile_ranks_of_10_30_20(
    const dftracer::utils::dataframe::Series& r) {
    CHECK(r.data<double>()[0] == doctest::Approx(1.0 / 3.0));
    CHECK(r.data<double>()[1] == doctest::Approx(1.0));
    CHECK(r.data<double>()[2] == doctest::Approx(2.0 / 3.0));
}

// Percentile ranks of three rows whose middle row is null: the others rank
// half and whole, as the null row does not count.
inline void check_percentile_ranks_around_null(
    const dftracer::utils::dataframe::Series& r) {
    CHECK(r.data<double>()[0] == doctest::Approx(0.5));
    CHECK(r.is_null(1));
    CHECK(r.data<double>()[2] == doctest::Approx(1.0));
}

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_RANK_CHECKS_H
