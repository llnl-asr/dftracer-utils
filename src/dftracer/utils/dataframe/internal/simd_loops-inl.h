// SPDX-License-Identifier: MIT
// Per-target Highway helpers: include after <hwy/highway.h> and outside the
// per-target namespace, once per translation unit.
#if defined(DFTRACER_UTILS_DATAFRAME_INTERNAL_SIMD_LOOPS_INL_H) == \
    defined(HWY_TARGET_TOGGLE)
#ifdef DFTRACER_UTILS_DATAFRAME_INTERNAL_SIMD_LOOPS_INL_H
#undef DFTRACER_UTILS_DATAFRAME_INTERNAL_SIMD_LOOPS_INL_H
#else
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_SIMD_LOOPS_INL_H
#endif

#include <hwy/highway.h>

#include <cstddef>
#include <cstdint>
#include <cstring>

HWY_BEFORE_NAMESPACE();
namespace dftracer::utils::dataframe {
namespace HWY_NAMESPACE {

/// The lanes of mask `m` as the low bits of a word.
template <class D, class M>
HWY_INLINE std::uint64_t lane_bits(D d, M m) {
    std::uint64_t bits = 0;
    hwy::HWY_NAMESPACE::StoreMaskBits(d, m,
                                      reinterpret_cast<std::uint8_t*>(&bits));
    const std::size_t lanes = hwy::HWY_NAMESPACE::Lanes(d);
    return lanes >= 64 ? bits : bits & ((std::uint64_t{1} << lanes) - 1);
}

/// Packs `mask_at(row)` for every whole block of 64 rows into the bitmap
/// `out`, a word per block so each store is byte aligned, and returns the rows
/// done. `mask_at(row)` is the mask of the lanes that start at `row`.
template <class D, class MaskAt>
HWY_INLINE std::int64_t pack_mask_blocks(D d, std::int64_t n, std::uint8_t* out,
                                         MaskAt&& mask_at) {
    const std::size_t lanes = hwy::HWY_NAMESPACE::Lanes(d);
    std::int64_t i = 0;
    for (; i + 64 <= n; i += 64) {
        std::uint64_t bits = 0;
        for (std::size_t c = 0; c < 64; c += lanes)
            bits |= lane_bits(d, mask_at(i + static_cast<std::int64_t>(c)))
                    << c;
        std::memcpy(out + (i >> 3), &bits, 8);
    }
    return i;
}

/// Calls `body(i)` for each whole vector of lanes in [0, n) and returns the
/// rows done, so the caller finishes the tail.
template <class D, class Body>
HWY_INLINE std::size_t for_each_vector(D d, std::size_t n, Body&& body) {
    const std::size_t lanes = hwy::HWY_NAMESPACE::Lanes(d);
    std::size_t i = 0;
    for (; i + lanes <= n; i += lanes) body(i);
    return i;
}

/// Folds whole vectors with `step(acc, row)`, which adds the lanes that start
/// at `row` to `acc`, into two accumulators so the adds do not form one serial
/// chain, and returns their horizontal sum. The rows done go to `done`.
/// Floating point needs this by hand, as the compiler does not reassociate it.
template <class D, class Step>
HWY_INLINE auto sum_vectors(D d, std::int64_t n, std::int64_t& done,
                            Step&& step) {
    const std::int64_t lanes =
        static_cast<std::int64_t>(hwy::HWY_NAMESPACE::Lanes(d));
    auto acc0 = hwy::HWY_NAMESPACE::Zero(d);
    auto acc1 = hwy::HWY_NAMESPACE::Zero(d);
    std::int64_t i = 0;
    for (; i + 2 * lanes <= n; i += 2 * lanes) {
        acc0 = step(acc0, i);
        acc1 = step(acc1, i + lanes);
    }
    for (; i + lanes <= n; i += lanes) acc0 = step(acc0, i);
    done = i;
    return hwy::HWY_NAMESPACE::ReduceSum(d,
                                         hwy::HWY_NAMESPACE::Add(acc0, acc1));
}

}  // namespace HWY_NAMESPACE
}  // namespace dftracer::utils::dataframe
HWY_AFTER_NAMESPACE();

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_SIMD_LOOPS_INL_H
