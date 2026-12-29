// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_MEMORY_FALLIBLE_FULL_H
#define DFTRACER_UTILS_TESTS_MEMORY_FALLIBLE_FULL_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <cstddef>
#include <vector>

// A hard cap whose fallible cap is the backed bytes now: no fallible room,
// and the fatal room under the hard cap. No cap after.
struct FallibleFull {
    static constexpr std::size_t FATAL_ROOM = std::size_t{4} << 20;

    explicit FallibleFull(std::size_t fatal_room = FATAL_ROOM) {
        using dftracer::utils::memory::detail::fallible_cap_for;
        dftracer::utils::memory::detail::set_fallible_reserve_max(fatal_room);
        const std::size_t backed =
            dftracer::utils::memory::detail::backed_total();
        // The fatal room shrinks with a small cap: lower the cap until the
        // fallible cap meets the backed bytes.
        std::size_t cap = backed + fatal_room;
        for (int step = 0; step < 64; ++step) {
            const std::size_t fallible = fallible_cap_for(cap);
            if (fallible <= backed) break;
            cap -= fallible - backed;
        }
        set_cap(cap);
    }
    ~FallibleFull() {
        set_cap(dftracer::utils::memory::NO_HARD_CAP);
        dftracer::utils::memory::detail::set_fallible_reserve_max(
            std::size_t{64} << 20);
    }
    FallibleFull(const FallibleFull&) = delete;
    FallibleFull& operator=(const FallibleFull&) = delete;

   private:
    static void set_cap(std::size_t cap) {
        dftracer::utils::memory::Config config;
        config.hard_cap = cap;
        dftracer::utils::memory::configure(config);
    }
};

// No fallible room for a whole process, and none in the free blocks of the
// calling thread's heap: a c_malloc() on it is refused while allocate() still
// has `fatal_room`. Only for a fresh process, since the room stays raised.
class FallibleRefused {
   public:
    explicit FallibleRefused(std::size_t fatal_room) {
        using dftracer::utils::memory::detail::HEAP_FATAL_PAGES;
        using dftracer::utils::memory::detail::HEAP_PAGE_SIZE;
        dftracer::utils::memory::detail::expect_heaps(
            fatal_room / (HEAP_FATAL_PAGES * HEAP_PAGE_SIZE) + 1);
        dftracer::utils::memory::detail::trim(
            dftracer::utils::memory::detail::Mode::All);
        held_.reserve(std::size_t{1} << 16);
        full_.emplace(fatal_room);
        for (std::size_t size = LARGEST;;
             size = std::max(size - size / 16, SMALLEST)) {
            while (void* p = dftracer::utils::memory::detail::c_malloc(size))
                held_.push_back(p);
            if (size == SMALLEST) break;
        }
    }
    ~FallibleRefused() {
        full_.reset();
        for (void* p : held_) dftracer::utils::memory::detail::c_free(p);
    }
    FallibleRefused(const FallibleRefused&) = delete;
    FallibleRefused& operator=(const FallibleRefused&) = delete;

    // Whether the calling thread is refused a fallible block of each size now.
    static bool holds() {
        for (std::size_t size = LARGEST; size >= SMALLEST; size /= 2)
            if (void* p = dftracer::utils::memory::detail::c_malloc(size)) {
                dftracer::utils::memory::detail::c_free(p);
                return false;
            }
        return true;
    }

   private:
    static constexpr std::size_t LARGEST = std::size_t{4} << 20;
    static constexpr std::size_t SMALLEST = 1024;

    std::vector<void*> held_;
    dftracer::utils::dstd::Optional<FallibleFull> full_;
};

#endif  // DFTRACER_UTILS_TESTS_MEMORY_FALLIBLE_FULL_H
