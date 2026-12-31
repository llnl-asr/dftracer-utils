// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_BITS_H
#define DFTRACER_UTILS_DSTD_BITS_H

#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

// The one compiler here that has no __builtin_ functions.
#if defined(_MSC_VER) && !defined(__clang__)
#include <intrin.h>
#define DFTRACER_UTILS_DSTD_BITS_MSVC 1
#else
#define DFTRACER_UTILS_DSTD_BITS_MSVC 0
#endif

namespace dftracer::utils::dstd::bits {

/// Count leading zero bits of `x`; 64 when `x` is 0.
inline int clz_u64(std::uint64_t x) { return std::countl_zero(x); }

/// Count trailing zero bits of `x`; 64 when `x` is 0.
inline int ctz_u64(std::uint64_t x) { return std::countr_zero(x); }

/// Count trailing zero bits of `x`; 32 when `x` is 0.
inline int ctz_u32(std::uint32_t x) { return std::countr_zero(x); }

/// Number of set bits in `x`.
inline int popcount_u64(std::uint64_t x) {
#if (defined(__x86_64__) || defined(__i386__)) && !defined(__POPCNT__)
    // x86 without POPCNT turns the builtin into a libgcc call. SWAR count from
    // Bit Twiddling Hacks, https://graphics.stanford.edu/~seander/bithacks.html
    // (public domain).
    x = x - ((x >> 1) & 0x5555555555555555ULL);
    x = (x & 0x3333333333333333ULL) + ((x >> 2) & 0x3333333333333333ULL);
    x = (x + (x >> 4)) & 0x0F0F0F0F0F0F0F0FULL;
    return static_cast<int>((x * 0x0101010101010101ULL) >> 56);
#else
    return std::popcount(x);
#endif
}

/// Sets the bits `bits` of a byte whose other bits other threads can set at the
/// same time. Apple's libc++ of the wheel toolchain has no std::atomic_ref.
inline void set_shared_bits(std::uint8_t& byte, std::uint8_t bits) {
#if DFTRACER_UTILS_DSTD_BITS_MSVC
    ::_InterlockedOr8(reinterpret_cast<char*>(&byte), static_cast<char>(bits));
#else
    __atomic_fetch_or(&byte, bits, __ATOMIC_RELAXED);
#endif
}

/// Number of set bits in the `n` bytes at `data`.
std::size_t popcount_bytes(const std::uint8_t* data, std::size_t n);

/// Floor of log2(`x`): index of the highest set bit; 0 when `x` is 0.
inline int ilog2_u64(std::uint64_t x) { return 63 - std::countl_zero(x | 1); }

/// Number of bits needed to represent `x` (ilog2 + 1); 0 when `x` is 0.
inline int bit_width_u64(std::uint64_t x) { return 64 - std::countl_zero(x); }

/// `x` rounded up to a multiple of `a`, or `x` itself when `a` is 0. The result
/// has the common type of the arguments.
template <typename T, typename U>
constexpr std::common_type_t<T, U> align_up(T x, U a) {
    using R = std::common_type_t<T, U>;
    return a ? (static_cast<R>(x) + static_cast<R>(a) - 1) / static_cast<R>(a) *
                   static_cast<R>(a)
             : static_cast<R>(x);
}

/// `n / d` rounded up, for a positive `d` and a `n` that is not negative. The
/// result has the common type of the arguments.
template <typename T, typename U>
constexpr std::common_type_t<T, U> div_ceil(T n, U d) {
    using R = std::common_type_t<T, U>;
    return (static_cast<R>(n) + static_cast<R>(d) - 1) / static_cast<R>(d);
}

/// Stores `a + b` in `*out` and returns true when the sum does not fit in `T`;
/// the stored value is then the wrapped sum.
template <typename T>
inline bool add_overflow(T a, T b, T* out) {
#if defined(_MSC_VER)
    // The 128-bit integers are classes here.
    if constexpr (!std::is_integral_v<T>) {
        *out = a + b;
        return b < 0 ? *out > a : *out < a;
    } else
#endif
#if DFTRACER_UTILS_DSTD_BITS_MSVC
    {
        using U = std::make_unsigned_t<T>;
        const T sum = static_cast<T>(static_cast<U>(a) + static_cast<U>(b));
        *out = sum;
        if constexpr (std::is_signed_v<T>)
            // Both terms have a sign that the sum has not.
            return ((a ^ sum) & (b ^ sum)) < 0;
        else
            return sum < a;
    }
#else
    return __builtin_add_overflow(a, b, out);
#endif
}

/// Stores `a - b` in `*out` and returns true when the difference does not fit
/// in `T`; the stored value is then the wrapped difference.
template <typename T>
inline bool sub_overflow(T a, T b, T* out) {
#if defined(_MSC_VER)
    if constexpr (!std::is_integral_v<T>) {
        *out = a - b;
        return b < 0 ? *out < a : *out > a;
    } else
#endif
#if DFTRACER_UTILS_DSTD_BITS_MSVC
    {
        using U = std::make_unsigned_t<T>;
        const T rest = static_cast<T>(static_cast<U>(a) - static_cast<U>(b));
        *out = rest;
        if constexpr (std::is_signed_v<T>)
            // The signs differ and the difference does not have that of `a`.
            return ((a ^ b) & (a ^ rest)) < 0;
        else
            return a < b;
    }
#else
    return __builtin_sub_overflow(a, b, out);
#endif
}

/// Stores `a * b` in `*out` and returns true when the product does not fit in
/// `T`; the stored value is then the wrapped product.
template <typename T>
inline bool mul_overflow(T a, T b, T* out) {
#if defined(_MSC_VER)
    if constexpr (!std::is_integral_v<T>) {
        *out = a * b;
        if (a == 0 || b == 0) return false;
        if constexpr (std::numeric_limits<T>::is_signed) {
            // The division below would overflow for the smallest product.
            if (b == -1) return *out == a;
        }
        return *out / b != a;
    } else
#endif
#if DFTRACER_UTILS_DSTD_BITS_MSVC
    {
        using Wide = std::conditional_t<std::is_signed_v<T>, std::int64_t,
                                        std::uint64_t>;
        static_assert(sizeof(T) <= sizeof(Wide));
        if constexpr (sizeof(T) < sizeof(Wide)) {
            const Wide product = Wide{a} * Wide{b};
            *out = static_cast<T>(product);
            return product != Wide{*out};
        } else {
            *out = static_cast<T>(static_cast<std::uint64_t>(a) *
                                  static_cast<std::uint64_t>(b));
            if constexpr (std::is_signed_v<T>)
                return ::__mulh(a, b) != (*out >> 63);
            else
                return ::__umulh(a, b) != 0;
        }
    }
#else
    return __builtin_mul_overflow(a, b, out);
#endif
}

/// `a * b`, or the largest `T` when the product does not fit.
template <typename T>
inline T mul_sat(T a, T b) {
    T r{};
    return mul_overflow(a, b, &r) ? std::numeric_limits<T>::max() : r;
}

/// `a + b`, or the largest `T` when the sum does not fit.
template <typename T>
inline T add_sat(T a, T b) {
    T r{};
    return add_overflow(a, b, &r) ? std::numeric_limits<T>::max() : r;
}

/// `a - b`, or 0 when `b` is larger.
template <typename T>
constexpr T sub_sat(T a, T b) {
    static_assert(std::is_unsigned_v<T>, "0 is the least value of T");
    return a > b ? a - b : 0;
}

/// Hints that the cache line at `p` will be read soon.
inline void prefetch_read(const void* p) {
#if !DFTRACER_UTILS_DSTD_BITS_MSVC
    __builtin_prefetch(p, 0);
#elif defined(_M_ARM64)
    ::__prefetch(p);
#else
    ::_mm_prefetch(static_cast<const char*>(p), _MM_HINT_T0);
#endif
}

/// Hints that the cache line at `p` will be written soon.
inline void prefetch_write(const void* p) {
#if DFTRACER_UTILS_DSTD_BITS_MSVC
    prefetch_read(p);
#else
    __builtin_prefetch(p, 1);
#endif
}

}  // namespace dftracer::utils::dstd::bits

#undef DFTRACER_UTILS_DSTD_BITS_MSVC

#endif  // DFTRACER_UTILS_DSTD_BITS_H
