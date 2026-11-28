// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_DETAIL_NARROW_GET_H
#define DFTRACER_UTILS_DSTD_DETAIL_NARROW_GET_H

#include <cstdint>
#include <type_traits>

namespace dftracer::utils::dstd::detail {

/// `v.get<T>(fallback)` for float and the narrower integer types, read through
/// the double, uint64 or int64 get of `v` and cast to T. Any other T does not
/// compile.
template <class T, class V>
T narrow_get(const V& v, const T& fallback) {
    if constexpr (std::is_same_v<T, float>) {
        return static_cast<float>(
            v.template get<double>(static_cast<double>(fallback)));
    } else if constexpr (std::is_integral_v<T> && std::is_unsigned_v<T>) {
        return static_cast<T>(v.template get<std::uint64_t>(
            static_cast<std::uint64_t>(fallback)));
    } else if constexpr (std::is_integral_v<T> && std::is_signed_v<T>) {
        return static_cast<T>(
            v.template get<std::int64_t>(static_cast<std::int64_t>(fallback)));
    } else {
        static_assert(!sizeof(T),
                      "get<T>() supports bool, strings and the number types");
    }
}

}  // namespace dftracer::utils::dstd::detail

#endif  // DFTRACER_UTILS_DSTD_DETAIL_NARROW_GET_H
