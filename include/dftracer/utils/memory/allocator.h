// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_ALLOCATOR_H
#define DFTRACER_UTILS_MEMORY_ALLOCATOR_H

#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/pool.h>

#include <cstddef>
#include <limits>
#include <new>
#include <type_traits>
#include <utility>

namespace dftracer::utils::memory {

/**
 * @brief A standard allocator over allocate() and the sized deallocate().
 *
 * Blocks are charged to the scope pool of the thread that allocates them.
 * Empty, and every instance compares equal.
 */
template <class T>
class Allocator {
   public:
    using value_type = T;
    using size_type = std::size_t;
    using difference_type = std::ptrdiff_t;
    using propagate_on_container_move_assignment = std::true_type;
    using is_always_equal = std::true_type;

    Allocator() noexcept = default;
    template <class U>
    constexpr Allocator(const Allocator<U>&) noexcept {}

    [[nodiscard]] T* allocate(std::size_t n) {
        if (n > std::numeric_limits<std::size_t>::max() / sizeof(T)) {
            detail::size_overflow();
        }
        return static_cast<T*>(detail::allocate(n * sizeof(T), alignof(T)));
    }

    void deallocate(T* p, std::size_t n) noexcept {
        detail::deallocate(p, n * sizeof(T));
    }
};

template <class T, class U>
constexpr bool operator==(const Allocator<T>&, const Allocator<U>&) noexcept {
    return true;
}

/**
 * @brief An Allocator whose new elements are default-initialized: a trivial
 * one is left unset, so a buffer that a parallel pass fills whole skips the
 * serial zero fill of resize().
 */
template <class T>
class NoFillAllocator : public Allocator<T> {
   public:
    NoFillAllocator() noexcept = default;
    template <class U>
    constexpr NoFillAllocator(const NoFillAllocator<U>&) noexcept {}

    template <class U>
    void construct(U* p) noexcept(std::is_nothrow_default_constructible_v<U>) {
        ::new (static_cast<void*>(p)) U;
    }
    template <class U, class... Args>
    void construct(U* p, Args&&... args) {
        ::new (static_cast<void*>(p)) U(std::forward<Args>(args)...);
    }
};

/**
 * @brief A standard allocator that charges every block to one pool, whatever
 * the scope.
 *
 * Two compare equal when they name the same pool. The pool must be open while
 * the allocator allocates. A block that outlives it is reported as a leak.
 */
template <class T>
class PoolAllocator {
   public:
    using value_type = T;
    using size_type = std::size_t;
    using difference_type = std::ptrdiff_t;
    using propagate_on_container_copy_assignment = std::true_type;
    using propagate_on_container_move_assignment = std::true_type;
    using propagate_on_container_swap = std::true_type;
    using is_always_equal = std::false_type;

    explicit PoolAllocator(Pool& pool) noexcept : pool_(&pool) {}
    template <class U>
    constexpr PoolAllocator(const PoolAllocator<U>& other) noexcept
        : pool_(&other.pool()) {}

    Pool& pool() const noexcept { return *pool_; }

    [[nodiscard]] T* allocate(std::size_t n) {
        if (n > std::numeric_limits<std::size_t>::max() / sizeof(T)) {
            detail::size_overflow();
        }
        return static_cast<T*>(
            detail::allocate(n * sizeof(T), alignof(T), *pool_));
    }

    void deallocate(T* p, std::size_t n) noexcept {
        detail::deallocate(p, n * sizeof(T));
    }

   private:
    Pool* pool_;
};

template <class T, class U>
constexpr bool operator==(const PoolAllocator<T>& a,
                          const PoolAllocator<U>& b) noexcept {
    return &a.pool() == &b.pool();
}

}  // namespace dftracer::utils::memory

#endif  // DFTRACER_UTILS_MEMORY_ALLOCATOR_H
