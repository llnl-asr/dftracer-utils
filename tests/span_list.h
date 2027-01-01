// SPDX-License-Identifier: MIT
#ifndef DFTU_TESTS_SPAN_LIST_H
#define DFTU_TESTS_SPAN_LIST_H

#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <initializer_list>

namespace dftu_utils_test {

/// A braced list as a read-only span, as C++26 gives std::span. The span views
/// the backing array of the list, which lives to the end of the full
/// expression that holds the call, so pass it straight to a function.
template <class T>
dftracer::utils::dstd::Span<const T> span_of(std::initializer_list<T> items) {
    return {items.begin(), items.size()};
}

/// The items of a buffer that has no comparison of its own.
template <class Items>
auto listed(const Items& items) {
    return dftracer::utils::dstd::Vector<typename Items::value_type>(
        items.begin(), items.end());
}

/// The bytes of a buffer as text.
template <class Bytes>
dftracer::utils::dstd::String text_of(const Bytes& bytes) {
    return dftracer::utils::dstd::String(
        reinterpret_cast<const char*>(bytes.data()), bytes.size());
}

}  // namespace dftu_utils_test

#endif  // DFTU_TESTS_SPAN_LIST_H
