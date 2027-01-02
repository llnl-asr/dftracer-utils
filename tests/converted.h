// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_CONVERTED_H
#define DFTRACER_UTILS_TESTS_CONVERTED_H

#include <dftracer/utils/dstd/vector.h>

namespace dftu_utils_test {

/// The values of `from` as `To`.
template <class To, class Range>
dftracer::utils::dstd::Vector<To> converted(const Range& from) {
    dftracer::utils::dstd::Vector<To> out;
    out.reserve(from.size());
    for (const auto& value : from) out.push_back(static_cast<To>(value));
    return out;
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_CONVERTED_H
