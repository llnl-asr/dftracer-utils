// SPDX-License-Identifier: MIT
// The part of <cpuid.h> of GCC and Clang that Vectorscan uses, for cl.
#include <intrin.h>

#define __cpuid_count(leaf, part, a, b, c, d)    \
    do {                                         \
        int cl_words[4];                         \
        __cpuidex(cl_words, (leaf), (part));     \
        (a) = (unsigned)cl_words[0];             \
        (b) = (unsigned)cl_words[1];             \
        (c) = (unsigned)cl_words[2];             \
        (d) = (unsigned)cl_words[3];             \
    } while (0)
