// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_NO_DESTRUCTOR_H
#define DFTRACER_UTILS_DSTD_NO_DESTRUCTOR_H

#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/memory/detail/heap.h>

#include <new>
#include <utility>

namespace dftracer::utils::dstd {

/**
 * @brief Holds a T in aligned in-object storage, constructed on first use and
 * never destructed.
 *
 * For a function-local static whose destructor at exit would be unsafe, such as
 * one that races another library's static teardown. Empty a map, a set or a
 * list in T by clear(), merge() or splice() and not by swap(): with Visual
 * Studio a swap leaves it a block that the exit check of the allocator counts.
 */
template <class T>
class NoDestructor {
   public:
    template <class... Args>
    explicit NoDestructor(Args&&... args) {
        auto make = [&] { ::new (storage_) T(std::forward<Args>(args)...); };
        // The empty containers of a T that nothing destroys are no leak.
        if constexpr (DFTRACER_UTILS_EMPTY_CONTAINERS_ALLOCATE) {
            memory::detail::run_for_process(
                [](void* raw) { (*static_cast<decltype(make)*>(raw))(); },
                &make);
        } else {
            make();
        }
    }
    NoDestructor(const NoDestructor&) = delete;
    NoDestructor& operator=(const NoDestructor&) = delete;

    T& operator*() { return *get(); }
    T* operator->() { return get(); }
    T* get() { return std::launder(reinterpret_cast<T*>(storage_)); }

   private:
    alignas(T) unsigned char storage_[sizeof(T)];
};

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_NO_DESTRUCTOR_H
