// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_ATOMIC_REF_H
#define DFTRACER_UTILS_DSTD_ATOMIC_REF_H

#include <atomic>

namespace dftracer::utils::dstd::internal {

#if defined(__cpp_lib_atomic_ref)

using std::atomic_ref;

#else

/// std::atomic_ref, which Apple's libc++ of the wheel toolchain lacks.
template <class T>
class atomic_ref {
    static_assert(
        static_cast<int>(std::memory_order_relaxed) == __ATOMIC_RELAXED &&
        static_cast<int>(std::memory_order_acquire) == __ATOMIC_ACQUIRE &&
        static_cast<int>(std::memory_order_release) == __ATOMIC_RELEASE &&
        static_cast<int>(std::memory_order_acq_rel) == __ATOMIC_ACQ_REL &&
        static_cast<int>(std::memory_order_seq_cst) == __ATOMIC_SEQ_CST);

   public:
    explicit atomic_ref(T& value) noexcept : value_(&value) {}

    T load(std::memory_order order) const noexcept {
        return __atomic_load_n(value_, static_cast<int>(order));
    }
    T fetch_add(T by, std::memory_order order) const noexcept {
        return __atomic_fetch_add(value_, by, static_cast<int>(order));
    }
    T fetch_and(T bits, std::memory_order order) const noexcept {
        return __atomic_fetch_and(value_, bits, static_cast<int>(order));
    }
    T fetch_or(T bits, std::memory_order order) const noexcept {
        return __atomic_fetch_or(value_, bits, static_cast<int>(order));
    }

   private:
    T* value_;
};

#endif

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_ATOMIC_REF_H
