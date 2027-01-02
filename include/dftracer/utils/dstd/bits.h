// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_BITS_H
#define DFTRACER_UTILS_DSTD_BITS_H

#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

namespace dftracer::utils::dstd::bits {

/// Count leading zero bits of `x`; 64 when `x` is 0.
inline int clz_u64(std::uint64_t x) { return x == 0 ? 64 : __builtin_clzll(x); }

/// Count trailing zero bits of `x`; 64 when `x` is 0.
inline int ctz_u64(std::uint64_t x) { return x == 0 ? 64 : __builtin_ctzll(x); }

/// Count trailing zero bits of `x`; 32 when `x` is 0.
inline int ctz_u32(std::uint32_t x) { return x == 0 ? 32 : __builtin_ctz(x); }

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
    return __builtin_popcountll(x);
#endif
}

/// Sets the bits `bits` of a byte whose other bits other threads can set at the
/// same time. Apple's libc++ of the wheel toolchain has no std::atomic_ref.
inline void set_shared_bits(std::uint8_t& byte, std::uint8_t bits) {
    __atomic_fetch_or(&byte, bits, __ATOMIC_RELAXED);
}

/// Number of set bits in the `n` bytes at `data`.
std::size_t popcount_bytes(const std::uint8_t* data, std::size_t n);

/// Floor of log2(`x`): index of the highest set bit; 0 when `x` is 0.
inline int ilog2_u64(std::uint64_t x) {
    return x == 0 ? 0 : 63 - __builtin_clzll(x);
}

/// Number of bits needed to represent `x` (ilog2 + 1); 0 when `x` is 0.
inline int bit_width_u64(std::uint64_t x) {
    return x == 0 ? 0 : 64 - __builtin_clzll(x);
}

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
    return __builtin_add_overflow(a, b, out);
}

/// Stores `a - b` in `*out` and returns true when the difference does not fit
/// in `T`; the stored value is then the wrapped difference.
template <typename T>
inline bool sub_overflow(T a, T b, T* out) {
    return __builtin_sub_overflow(a, b, out);
}

/// Stores `a * b` in `*out` and returns true when the product does not fit in
/// `T`; the stored value is then the wrapped product.
template <typename T>
inline bool mul_overflow(T a, T b, T* out) {
    return __builtin_mul_overflow(a, b, out);
}

/// `a * b`, or the largest `T` when the product does not fit.
template <typename T>
inline T mul_sat(T a, T b) {
    T r{};
    return __builtin_mul_overflow(a, b, &r) ? std::numeric_limits<T>::max() : r;
}

/// `a + b`, or the largest `T` when the sum does not fit.
template <typename T>
inline T add_sat(T a, T b) {
    T r{};
    return __builtin_add_overflow(a, b, &r) ? std::numeric_limits<T>::max() : r;
}

/// `a - b`, or 0 when `b` is larger.
template <typename T>
constexpr T sub_sat(T a, T b) {
    static_assert(std::is_unsigned_v<T>, "0 is the least value of T");
    return a > b ? a - b : 0;
}

/// Hints that the cache line at `p` will be read soon.
inline void prefetch_read(const void* p) { __builtin_prefetch(p, 0); }

/// Hints that the cache line at `p` will be written soon.
inline void prefetch_write(const void* p) { __builtin_prefetch(p, 1); }

}  // namespace dftracer::utils::dstd::bits

#endif  // DFTRACER_UTILS_DSTD_BITS_H
