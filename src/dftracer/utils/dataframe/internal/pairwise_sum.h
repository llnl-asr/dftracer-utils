// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_PAIRWISE_SUM_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_PAIRWISE_SUM_H

#include <cstdint>

namespace dftracer::utils::dataframe {

/// The sum of `get(begin)` .. `get(begin + n - 1)` in numpy's pairwise order,
/// so a float sum has the bits `np.sum` gives: eight running sums over a block
/// of at most 128 values, and longer runs split in halves on a multiple of 8.
/// `Acc` is the type numpy adds in: float for a float32 array.
/// Order from numpy's `pairwise_sum` (numpy/_core/src/umath/loops_utils.h.src,
/// https://github.com/numpy/numpy, BSD-3-Clause).
template <class Acc = double, class Get>
Acc pairwise_sum(const Get& get, std::int64_t begin, std::int64_t n) {
    constexpr std::int64_t BLOCK = 128;
    if (n < 8) {
        Acc res = 0;
        for (std::int64_t i = 0; i < n; ++i) res += get(begin + i);
        return res;
    }
    if (n <= BLOCK) {
        Acc r[8];
        for (std::int64_t j = 0; j < 8; ++j) r[j] = get(begin + j);
        std::int64_t i = 8;
        for (; i < n - n % 8; i += 8)
            for (std::int64_t j = 0; j < 8; ++j) r[j] += get(begin + i + j);
        Acc res =
            ((r[0] + r[1]) + (r[2] + r[3])) + ((r[4] + r[5]) + (r[6] + r[7]));
        for (; i < n; ++i) res += get(begin + i);
        return res;
    }
    std::int64_t half = n / 2;
    half -= half % 8;
    return pairwise_sum<Acc>(get, begin, half) +
           pairwise_sum<Acc>(get, begin + half, n - half);
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_PAIRWISE_SUM_H
