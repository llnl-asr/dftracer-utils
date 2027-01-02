// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/debug.h>
#include <dftracer/utils/memory/detail/constants.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <memory/fallible_full.h>
#include <memory/fresh_process.h>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <new>
#include <string>
#include <vector>

using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;

namespace {

// Starts @p test_case without the debug mode, which counts blocks in its own
// way.
fresh_process::Result run_plain(dftracer::utils::dstd::StringView test_case) {
    ::setenv(constants::DEBUG_ENV, "0", 1);
    auto result = fresh_process::run(test_case, 300000);
    ::setenv(constants::DEBUG_ENV, debug_enabled() ? "1" : "0", 1);
    return result;
}

constexpr std::size_t BIG_BYTES = std::size_t{3} << 20;
constexpr std::size_t OVER_ALIGN = 256;
constexpr std::size_t PLANTED_BYTES = 777777;
constexpr std::size_t PLANTED_SPAN = 512;
constexpr std::size_t EARLY_BYTES = std::size_t{64} << 20;
constexpr std::size_t LATE_BYTES = std::size_t{128} << 20;

struct alignas(OVER_ALIGN) Wide {
    char bytes[OVER_ALIGN];
};

// The debug mode holds freed blocks back, so drain them before a count.
std::size_t live() {
    debug_drain();
    return Manager::get().root().live();
}

// Runs @p make, checks the heap counted at least @p bytes more while the
// result lives and gave them back when it was destroyed.
template <class Make>
void check_served(std::size_t bytes, Make make) {
    const std::size_t base = live();
    const std::uint64_t count = detail::debug_allocation_count();
    std::size_t held = 0;
    {
        auto owner = make();
        held = live();
        CHECK(detail::debug_allocation_count() > count);
        CHECK(held >= base + bytes);
    }
    CHECK(live() + bytes <= held);
}

// C++ lets the compiler drop a new and delete pair whose block does not
// escape, and clang does at -O2; the empty asm makes the block escape.
template <class T>
T* escape(T* p) {
    asm volatile("" : "+r"(p) : : "memory");
    return p;
}

// The empty asm keeps the call to new from becoming a tail call, which would
// make its caller the caller of plant.
__attribute__((noinline)) char* plant() {
    char* p = new char[PLANTED_BYTES];
    asm volatile("" : "+r"(p));
    return p;
}

struct Found {
    std::uintptr_t site = 0;
    std::size_t live = 0;
    std::size_t peak = 0;
};

void find_planted(void* context, const detail::DebugSiteTotal& total) noexcept {
    if (total.peak == PLANTED_BYTES)
        *static_cast<Found*>(context) = {total.site, total.live, total.peak};
}

constexpr std::size_t MANY_ALLOCATIONS = 200000;

__attribute__((noinline)) void plant_many() {
    for (std::size_t i = 0; i < MANY_ALLOCATIONS; ++i) {
        char* p = new char[16];
        asm volatile("" : "+r"(p));
        delete[] p;
    }
}

struct MostAllocations {
    std::uintptr_t site = 0;
    std::size_t allocations = 0;
};

void take_first(void* context, const detail::DebugSiteTotal& total) noexcept {
    *static_cast<MostAllocations*>(context) = {total.site, total.allocations};
}

// Own functions, so each has its own site. The empty asm keeps the call to new
// from becoming a tail call.
__attribute__((noinline)) char* plant_early() {
    char* p = new char[EARLY_BYTES];
    asm volatile("" : "+r"(p));
    return p;
}

__attribute__((noinline)) char* plant_late() {
    char* p = new char[LATE_BYTES];
    asm volatile("" : "+r"(p));
    return p;
}

struct AtPeak {
    std::size_t early = 0;
    std::size_t late = 0;
};

// True when @p site is in @p fn, the closer of the two planters below it.
bool inside(std::uintptr_t site, char* (*fn)()) {
    auto start = reinterpret_cast<std::uintptr_t>(fn);
    auto early = reinterpret_cast<std::uintptr_t>(&plant_early);
    auto late = reinterpret_cast<std::uintptr_t>(&plant_late);
    std::uintptr_t other = start == early ? late : early;
    bool other_between = other > start && other < site;
    return site > start && site < start + PLANTED_SPAN && !other_between;
}

void find_at_peak(void* context, const detail::DebugSiteTotal& total) noexcept {
    auto& found = *static_cast<AtPeak*>(context);
    if (total.peak == EARLY_BYTES && inside(total.site, plant_early))
        found.early = total.live;
    if (total.peak == LATE_BYTES && inside(total.site, plant_late))
        found.late = total.live;
}

}  // namespace

TEST_SUITE("GlobalNew") {
    TEST_CASE("a std::vector is served and counted by the heap") {
        check_served(1000 * sizeof(int),
                     [] { return std::make_unique<std::vector<int>>(1000); });
    }

    TEST_CASE("a std::string past the small string size is counted") {
        check_served(200, [] {
            return std::make_unique<std::string>(std::string(200, 'x'));
        });
    }

    TEST_CASE("a block above the page heap size classes is served") {
        const std::size_t base = live();
        const std::uint64_t count = detail::debug_allocation_count();
        char* big = escape(new char[BIG_BYTES]);
        for (std::size_t i = 0; i < BIG_BYTES; i += 4096) big[i] = 1;
        big[BIG_BYTES - 1] = 1;
        const std::size_t held = live();
        CHECK(detail::debug_allocation_count() > count);
        CHECK(held >= base + BIG_BYTES);
        delete[] big;
        CHECK(live() + BIG_BYTES <= held);
    }

    TEST_CASE("an over-aligned new keeps its alignment and is counted") {
        const std::uint64_t count = detail::debug_allocation_count();
        Wide* w = escape(new Wide);
        CHECK(reinterpret_cast<std::uintptr_t>(w) % OVER_ALIGN == 0);
        CHECK(detail::debug_allocation_count() > count);
        delete w;
        Wide* many = escape(new Wide[4]);
        CHECK(reinterpret_cast<std::uintptr_t>(many) % OVER_ALIGN == 0);
        delete[] many;
    }

    TEST_CASE("a nothrow new is served and counted") {
        const std::size_t base = live();
        const std::uint64_t count = detail::debug_allocation_count();
        char* p = escape(new (std::nothrow) char[5000]);
        REQUIRE(p != nullptr);
        CHECK(detail::debug_allocation_count() > count);
        CHECK(live() >= base + 5000);
        const std::size_t held = live();
        delete[] p;
        CHECK(live() + 5000 <= held);
    }

    TEST_CASE("nothrow new with no fallible room" * doctest::skip()) {
        fresh_process::announce();
        const FallibleRefused refused(std::size_t{16} << 20);
        REQUIRE(refused.holds());
        Wide* wide = escape(new (std::nothrow) Wide[64]);
        CHECK(wide != nullptr);
        char* bytes = escape(new (std::nothrow) char[BIG_BYTES]);
        REQUIRE(bytes != nullptr);
        bytes[BIG_BYTES - 1] = 1;
        delete[] bytes;
        delete[] wide;
    }

    TEST_CASE("a nothrow new takes the room a fallible request may not") {
        CHECK(run_plain("nothrow new with no fallible room").ok());
    }

    TEST_CASE("nothrow new above the limit" * doctest::skip()) {
        fresh_process::announce_abort();
        // Volatile, so the size is not a constant the compiler rejects.
        volatile std::size_t huge = std::size_t{1} << 62;
        escape(new (std::nothrow) char[huge]);
    }

    TEST_CASE("a nothrow new above the limit ends the process") {
        CHECK(run_plain("nothrow new above the limit")
                  .aborted_with("out of memory allocating"));
    }

    TEST_CASE("global new bytes are not counted again as external bytes") {
        const std::size_t external = Manager::get().stats().external;
        const std::size_t base = live();
        auto block = std::make_unique<std::vector<char>>(BIG_BYTES);
        CHECK(live() >= base + BIG_BYTES);
        CHECK(Manager::get().stats().external == external);
    }

    TEST_CASE("the debug mode names the code that called new") {
        char* block = plant();
        const auto start = reinterpret_cast<std::uintptr_t>(&plant);
        Found found;
        debug_top_sites(64, DebugRank::Live, find_planted, &found);
        CHECK(found.live == PLANTED_BYTES);
        CHECK(found.site > start);
        CHECK(found.site < start + PLANTED_SPAN);
        delete[] block;
        live();
        found = {};
        debug_top_sites(64, DebugRank::Peak, find_planted, &found);
        CHECK(found.peak == PLANTED_BYTES);
        CHECK(found.live == 0);
    }

    TEST_CASE("the debug mode ranks sites by allocation count") {
        plant_many();
        const auto start = reinterpret_cast<std::uintptr_t>(&plant_many);
        MostAllocations top;
        debug_top_sites(1, DebugRank::Allocations, take_first, &top);
        CHECK(top.allocations >= MANY_ALLOCATIONS);
        CHECK(top.site > start);
        CHECK(top.site < start + PLANTED_SPAN);
    }

    TEST_CASE("the peak table holds the sites live at the peak") {
        char* early = plant_early();
        delete[] early;
        char* late = plant_late();
        AtPeak found;
        DebugPeak peak = debug_top_sites_at_peak(64, find_at_peak, &found);
        CHECK(found.late == LATE_BYTES);
        CHECK(found.early == 0);
        CHECK(peak.total >= LATE_BYTES);
        CHECK(peak.big >= LATE_BYTES);
        delete[] late;
        found = {};
        debug_top_sites_at_peak(64, find_at_peak, &found);
        CHECK(found.late == LATE_BYTES);
    }
}
