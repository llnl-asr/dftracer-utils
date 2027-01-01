// SPDX-License-Identifier: MIT
// Per-target Highway helper: include after <hwy/highway.h> and outside the
// per-target namespace, once per translation unit.
#if defined(DFTRACER_UTILS_DSTD_MASK_BITS_INL_H) == defined(HWY_TARGET_TOGGLE)
#ifdef DFTRACER_UTILS_DSTD_MASK_BITS_INL_H
#undef DFTRACER_UTILS_DSTD_MASK_BITS_INL_H
#else
#define DFTRACER_UTILS_DSTD_MASK_BITS_INL_H
#endif

#include <hwy/highway.h>

#include <cstddef>
#include <cstdint>

HWY_BEFORE_NAMESPACE();
namespace dftracer::utils::dstd {
namespace HWY_NAMESPACE {

/// The first 64 lanes of mask `m` as the bits of a word, lane 0 lowest; the
/// bits past the last lane are zero.
template <class D, class M>
HWY_INLINE std::uint64_t mask_bits(D d, M m) {
#if HWY_COMPILER_GCC_ACTUAL && HWY_ARCH_X86 && HWY_TARGET <= HWY_AVX3
    // GCC 13 can spill a mask register as 32 bits and reload 64, so a mask of
    // 32 lanes or fewer goes through a general register first.
    if constexpr (hwy::HWY_NAMESPACE::MaxLanes(D()) <= 32) {
        auto low =
            static_cast<std::uint32_t>(hwy::HWY_NAMESPACE::BitsFromMask(d, m));
        hwy::PreventElision(low);
        return low;
    } else {
        return hwy::HWY_NAMESPACE::BitsFromMask(d, m);
    }
#elif HWY_MAX_BYTES <= 64
    return hwy::HWY_NAMESPACE::BitsFromMask(d, m);
#else
    std::uint8_t bytes[HWY_MAX_BYTES / 8] = {};
    hwy::HWY_NAMESPACE::StoreMaskBits(d, m, bytes);
    std::uint64_t bits = 0;
    for (std::size_t i = 0; i < 8; ++i)
        bits |= static_cast<std::uint64_t>(bytes[i]) << (8 * i);
    return bits;
#endif
}

}  // namespace HWY_NAMESPACE
}  // namespace dftracer::utils::dstd
HWY_AFTER_NAMESPACE();

#endif
