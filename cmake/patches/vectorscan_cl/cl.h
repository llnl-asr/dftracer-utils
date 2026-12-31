// SPDX-License-Identifier: MIT
// Included before each file of Vectorscan when cl compiles it: what GCC and
// Clang have built in and Vectorscan uses.
#ifndef DFTRACER_UTILS_VECTORSCAN_CL_H
#define DFTRACER_UTILS_VECTORSCAN_CL_H

#include <intrin.h>

// cl has no switch for SSE4.2, the least processor that Vectorscan runs on.
#define __SSE4_2__ 1
#define __POPCNT__ 1
// Vectorscan has a form without inline assembly, which cl does not take.
#define NO_ASM
// Its own check declares the function in a way that intrin.h does not allow.
#define HAVE__ALIGNED_MALLOC 1

#define __attribute__(x) CL_ATTRIBUTE x
#define CL_ATTRIBUTE(name, ...) CL_ATTRIBUTE_##name
#define CL_ATTRIBUTE_aligned(bytes) __declspec(align bytes)
#define CL_ATTRIBUTE_always_inline __forceinline
#define CL_ATTRIBUTE_noinline __declspec(noinline)
#define CL_ATTRIBUTE_packed
#define CL_ATTRIBUTE_unused
#define CL_ATTRIBUTE_visibility(kind)

#define __builtin_assume_aligned(pointer, bytes) (pointer)
#define __builtin_expect(x, likely) (x)
#define __builtin_prefetch(pointer) \
    _mm_prefetch((const char*)(pointer), _MM_HINT_T0)

#define __builtin_popcount(x) ((int)__popcnt(x))
#define __builtin_popcountll(x) ((int)__popcnt64(x))
#define __builtin_ctz cl_ctz
#define __builtin_ctzll cl_ctzll
#define __builtin_clz cl_clz
#define __builtin_clzll cl_clzll

static __forceinline int cl_ctz(unsigned x) {
    unsigned long bit;
    _BitScanForward(&bit, x);
    return (int)bit;
}
static __forceinline int cl_ctzll(unsigned long long x) {
    unsigned long bit;
    _BitScanForward64(&bit, x);
    return (int)bit;
}
static __forceinline int cl_clz(unsigned x) {
    unsigned long bit;
    _BitScanReverse(&bit, x);
    return 31 - (int)bit;
}
static __forceinline int cl_clzll(unsigned long long x) {
    unsigned long bit;
    _BitScanReverse64(&bit, x);
    return 63 - (int)bit;
}

#ifdef __cplusplus
#define __typeof__ decltype
#endif

#endif  // DFTRACER_UTILS_VECTORSCAN_CL_H
