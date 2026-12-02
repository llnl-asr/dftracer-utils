// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_VECTOR_H
#define DFTRACER_UTILS_DSTD_VECTOR_H

#include <dftracer/utils/memory/allocator.h>

#include <iterator>
#include <vector>

namespace dftracer::utils::dstd {

template <class T>
using Vector = std::vector<T, memory::Allocator<T>>;

/// resize() leaves new trivial elements unset.
template <class T>
using NoFillVector = std::vector<T, memory::NoFillAllocator<T>>;

/// Charged to the pool its allocator names, on any thread.
template <class T>
using PoolVector = std::vector<T, memory::PoolAllocator<T>>;

/// @brief Free the capacity of @p v past its size.
///
/// Use this, not the member: libstdc++ makes std::vector::shrink_to_fit a
/// no-op when exceptions are off, as this library builds.
template <class T, class A>
void shrink_to_fit(std::vector<T, A>& v) {
    if (v.capacity() == v.size()) return;
    std::vector<T, A>(std::make_move_iterator(v.begin()),
                      std::make_move_iterator(v.end()), v.get_allocator())
        .swap(v);
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_VECTOR_H
