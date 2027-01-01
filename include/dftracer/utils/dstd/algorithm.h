// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_ALGORITHM_H
#define DFTRACER_UTILS_DSTD_ALGORITHM_H

#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstddef>
#include <functional>
#include <iterator>
#include <utility>

namespace dftracer::utils::dstd {

/// std::sort of [first, last).
template <class It, class Compare = std::less<>>
void sort(It first, It last, Compare comp = {}) {
    std::sort(first, last, comp);
}

/// std::is_sorted of [first, last).
template <class It, class Compare = std::less<>>
bool is_sorted(It first, It last, Compare comp = {}) {
    return std::is_sorted(first, last, comp);
}

/// std::lower_bound of value in the sorted [first, last).
template <class It, class T, class Compare = std::less<>>
It lower_bound(It first, It last, const T& value, Compare comp = {}) {
    return std::lower_bound(first, last, value, comp);
}

/// stable_sort takes no buffer for this many elements or fewer.
inline constexpr std::size_t STABLE_SORT_RUN = 32;

/// The most elements in the merge buffer of a stable_sort of @p count elements.
constexpr std::size_t stable_sort_buffer(std::size_t count) {
    return count > STABLE_SORT_RUN ? count / 2 : 0;
}

namespace detail {

/// The sort of @ref stable_sort through the empty list `side`, which holds the
/// shorter side of a merge. `reserve()` makes room for it before the first one
/// and gives what @ref Result<void> gives.
template <class It, class Compare, class Side, class Reserve>
Result<void> stable_sort_with(It first, It last, Compare& comp, Side& side,
                              Reserve reserve) {
    using T = typename std::iterator_traits<It>::value_type;
    using Diff = typename std::iterator_traits<It>::difference_type;
    constexpr Diff RUN = STABLE_SORT_RUN;
    const Diff n = last - first;
    if (n < 2) return {};
    for (Diff lo = 0; lo < n; lo += RUN) {
        const Diff hi = std::min(lo + RUN, n);
        for (Diff i = lo + 1; i < hi; ++i) {
            T x = std::move(first[i]);
            Diff j = i;
            for (; j > lo && comp(x, first[j - 1]); --j)
                first[j] = std::move(first[j - 1]);
            first[j] = std::move(x);
        }
    }
    if (n <= RUN) return {};
    for (Diff width = RUN; width < n; width *= 2) {
        for (Diff lo = 0; lo + width < n; lo += 2 * width) {
            const Diff mid = lo + width;
            const Diff hi = std::min(lo + 2 * width, n);
            if (!comp(first[mid], first[mid - 1])) continue;
            if (side.capacity() == 0) DFTRACER_UTILS_TRY_VOID(reserve());
            side.clear();
            if (hi - mid < width) {
                std::move(first + mid, first + hi, std::back_inserter(side));
                std::size_t j = side.size();
                Diff i = mid;
                Diff k = hi;
                while (j > 0 && i > lo) {
                    if (comp(side[j - 1], first[i - 1])) {
                        first[--k] = std::move(first[--i]);
                    } else {
                        first[--k] = std::move(side[--j]);
                    }
                }
                while (j > 0) first[--k] = std::move(side[--j]);
                continue;
            }
            std::move(first + lo, first + mid, std::back_inserter(side));
            std::size_t i = 0;
            Diff j = mid;
            Diff k = lo;
            while (i < side.size() && j < hi) {
                if (comp(first[j], side[i])) {
                    first[k++] = std::move(first[j++]);
                } else {
                    first[k++] = std::move(side[i++]);
                }
            }
            while (i < side.size()) first[k++] = std::move(side[i++]);
        }
    }
    return {};
}

}  // namespace detail

/// Sorts [first, last) and keeps the order of equal elements, as
/// std::stable_sort does. Its merge buffer comes from memory::detail::allocate,
/// where std::stable_sort takes one from operator new.
template <class It, class Compare = std::less<>>
void stable_sort(It first, It last, Compare comp = {}) {
    Vector<typename std::iterator_traits<It>::value_type> side;
    // This buffer is never refused.
    (void)detail::stable_sort_with(first, last, comp, side, [&] {
        side.reserve(
            stable_sort_buffer(static_cast<std::size_t>(last - first)));
        return Result<void>{};
    });
}

/// @ref stable_sort of trivially copyable elements, or @ref
/// Condition::OutOfMemory when there is no memory for the merge buffer. The
/// elements are then in some order.
template <class It, class Compare = std::less<>>
[[nodiscard]] Result<void> try_stable_sort(It first, It last,
                                           Compare comp = {}) {
    RawBuffer<typename std::iterator_traits<It>::value_type> side;
    return detail::stable_sort_with(first, last, comp, side, [&] {
        return side.try_reserve(
            stable_sort_buffer(static_cast<std::size_t>(last - first)));
    });
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_ALGORITHM_H
