// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_WASM_X86INTRIN_H
#define DFTRACER_UTILS_WASM_X86INTRIN_H

// What the SSE4.2 code of simdjson needs and the headers of Emscripten lack.
#include <smmintrin.h>

static inline int _popcnt64(long long x) { return __builtin_popcountll(x); }

/// Only the low half, and only for a multiplier of all ones: the exclusive or
/// of each bit with all bits below it.
static inline __m128i _mm_clmulepi64_si128(__m128i a, __m128i, int) {
    unsigned long long x = static_cast<unsigned long long>(_mm_cvtsi128_si64(a));
    for (int shift = 1; shift < 64; shift *= 2) x ^= x << shift;
    return _mm_cvtsi64_si128(static_cast<long long>(x));
}

static inline unsigned long long _umul128(unsigned long long a,
                                          unsigned long long b,
                                          unsigned long long* high) {
    const unsigned __int128 product = static_cast<unsigned __int128>(a) * b;
    *high = static_cast<unsigned long long>(product >> 64);
    return static_cast<unsigned long long>(product);
}

#endif
