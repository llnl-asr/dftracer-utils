// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_LINK_H
#define DFTRACER_UTILS_MEMORY_LINK_H

#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/memory/asan.h>
#include <dftracer/utils/memory/vg.h>

#include <cstddef>

namespace dftracer::utils::memory::detail {

// The free-list link sits in the first bytes of a free block, which ASan and
// Valgrind mark unaddressable. Only these two functions step around the
// checks.
#ifdef DFTRACER_UTILS_MEMORY_ASAN
#define DFTRACER_UTILS_MEMORY_LINK_ATTRS \
    [[gnu::no_sanitize("address")]] DFTRACER_UTILS_NOINLINE
#else
#define DFTRACER_UTILS_MEMORY_LINK_ATTRS
#endif

DFTRACER_UTILS_MEMORY_LINK_ATTRS inline void* load_link(void* block) noexcept {
    if (vg_active()) [[unlikely]] {
        vg_define(block, sizeof(void*));
        void* next = *static_cast<void**>(block);
        vg_noaccess(block, sizeof(void*));
        return next;
    }
    return *static_cast<void**>(block);
}

DFTRACER_UTILS_MEMORY_LINK_ATTRS inline void store_link(void* block,
                                                        void* next) noexcept {
    if (vg_active()) [[unlikely]] {
        vg_define(block, sizeof(void*));
        *static_cast<void**>(block) = next;
        vg_noaccess(block, sizeof(void*));
        return;
    }
    *static_cast<void**>(block) = next;
}

}  // namespace dftracer::utils::memory::detail

#endif  // DFTRACER_UTILS_MEMORY_LINK_H
