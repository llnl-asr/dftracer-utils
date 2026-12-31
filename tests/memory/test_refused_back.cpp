// SPDX-License-Identifier: MIT
// The system refuses to back pages of a mapped range, as Windows does at its
// commit limit. A request that fails changes no counter, and what it looked at
// is there for the next one. Runs on the page heap.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/os_memory.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>

#include <cstddef>
#include <cstring>
#include <thread>

using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;

namespace {

constexpr std::size_t KIB = 1024;
constexpr std::size_t MIB = 1024 * KIB;
// Goes back to the system when it is freed.
constexpr std::size_t COLD = LARGE_PURGE_SIZE;

struct Counters {
    std::size_t backed = backed_total();
    std::size_t reserved = page_reserved();
    std::size_t idle = page_idle_backed();
    std::size_t live = page_stats().live;
    bool operator==(const Counters&) const = default;
};

// The request that a refused back ends changes nothing, and the next one works
// and backs @p backed bytes. Returns its block.
void* refuse_once(std::size_t size, std::size_t backed) {
    const Counters before;
    fail_next_back();
    CHECK(page_try_allocate(size, 16) == nullptr);
    CHECK(last_refused() == Refused::Map);
    CHECK_FALSE(take_back_failure());
    CHECK(Counters{} == before);

    void* p = page_try_allocate(size, 16);
    REQUIRE(p != nullptr);
    std::memset(p, 0x5a, size);
    CHECK(page_reserved() == before.reserved + backed);
    CHECK(backed_total() == before.backed + backed);
    return p;
}

void* g_freed_later = nullptr;

// Lists a cold run after the first look at the caches and before the second.
void free_when_charged(CapProbe point) noexcept {
    if (point != CapProbe::BackChecked || g_freed_later == nullptr) return;
    void* p = g_freed_later;
    g_freed_later = nullptr;
    page_deallocate(p, COLD);
}

}  // namespace

TEST_CASE("no pages for the heap of a new thread") {
    CHECK(fresh_process::run("new thread scenario").ok());
}

TEST_CASE("new thread scenario" * doctest::skip()) {
    fresh_process::announce();
    page_deallocate(page_allocate(64, 16), 64);
    const std::size_t heaps = page_heap_count();
    std::thread([&] {
        const Counters before;
        fail_next_back();
        CHECK(page_try_allocate(64, 16) == nullptr);
        CHECK(last_refused() == Refused::Map);
        CHECK(Counters{} == before);
        CHECK(page_heap_count() == heaps);
        void* p = page_try_allocate(64, 16);
        CHECK(p != nullptr);
        CHECK(page_heap_count() == heaps + 1);
        page_deallocate(p, 64);
    }).join();
}

TEST_CASE("no pages for the header of a span") {
    CHECK(fresh_process::run("new span scenario").ok());
}

TEST_CASE("new span scenario" * doctest::skip()) {
    fresh_process::announce();
    // Makes the heap of this thread and no span.
    void* huge = page_allocate(LARGE_MAX + 1, 16);
    void* p = refuse_once(HEAP_PAGE_SIZE, 2 * HEAP_PAGE_SIZE);
    page_deallocate(p, HEAP_PAGE_SIZE);
    page_deallocate(huge, LARGE_MAX + 1);
}

TEST_CASE("no pages for a run of a span") {
    void* keeps_span = page_allocate(HEAP_PAGE_SIZE, 16);
    page_trim(Mode::All);
    void* p = refuse_once(4 * HEAP_PAGE_SIZE, 4 * HEAP_PAGE_SIZE);
    page_deallocate(p, 4 * HEAP_PAGE_SIZE);
    page_deallocate(keeps_span, HEAP_PAGE_SIZE);
}

TEST_CASE("no pages for a new large or huge block") {
    page_trim(Mode::All);
    for (const std::size_t size : {5 * MIB, LARGE_MAX + MIB}) {
        CAPTURE(size);
        const std::size_t before = page_reserved();
        void* p = refuse_once(size, HEAP_PAGE_SIZE + size);
        page_deallocate(p, size);
        page_trim(Mode::All);
        // The header page of a cached run stays backed and is not counted.
        CHECK(page_reserved() <= before + HEAP_PAGE_SIZE);
    }
}

TEST_CASE("a cold run that could not be backed is found again") {
    void* cold = page_allocate(COLD, 16);
    page_deallocate(cold, COLD);
    void* again = refuse_once(COLD, COLD);
    CHECK(again == cold);

    // The second look, after the charge for a map, finds it now.
    const std::size_t before = page_reserved();
    g_freed_later = again;
    set_cap_probe(free_when_charged);
    fail_next_back();
    CHECK(page_try_allocate(COLD, 16) == nullptr);
    set_cap_probe(nullptr);
    CHECK(last_refused() == Refused::Map);
    CHECK_FALSE(take_back_failure());
    CHECK(page_reserved() == before - COLD);
    CHECK(backed_total() == page_reserved());

    again = page_try_allocate(COLD, 16);
    CHECK(again == cold);
    CHECK(page_reserved() == before);
    page_deallocate(again, COLD);
}

TEST_CASE("a huge block that cannot grow keeps its place and its bytes" *
          doctest::skip(!OS_RESERVES_AHEAD)) {
    constexpr std::size_t SIZE = LARGE_MAX + MIB;
    auto* p = static_cast<unsigned char*>(page_allocate(SIZE, 16));
    p[0] = 1;
    p[SIZE - 1] = 2;
    const Counters before;
    fail_next_back();
    CHECK(page_grow_huge(p, SIZE + MIB, 16) == nullptr);
    CHECK_FALSE(take_back_failure());
    CHECK(Counters{} == before);
    CHECK(p[0] == 1);
    CHECK(p[SIZE - 1] == 2);

    CHECK(page_grow_huge(p, SIZE + MIB, 16) == p);
    CHECK(p[SIZE - 1] == 2);
    CHECK(page_reserved() == before.reserved + MIB);
    CHECK(backed_total() == page_reserved());
    page_deallocate(p, SIZE + MIB);
}

TEST_CASE("the cap that has no room for a copy does not stop a growth" *
          doctest::skip(!OS_RESERVES_AHEAD)) {
    CHECK(fresh_process::run("grow at the cap scenario").ok());
}

TEST_CASE("grow at the cap scenario" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::size_t SIZE = 145 * MIB;
    set_hard_cap(160 * MIB);
    void* p = page_allocate(SIZE, 16);
    fail_next_back();
    CHECK(page_grow_huge(p, SIZE + MIB, 16) == nullptr);
    CHECK_FALSE(take_back_failure());
    CHECK(last_refused() == Refused::Map);
    CHECK(page_grow_huge(p, SIZE + MIB, 16) == p);
    page_deallocate(p, SIZE + MIB);
}

TEST_CASE("a fatal request gives idle memory back and tries once more") {
    fail_next_back();
    void* p = page_allocate(COLD, 16);
    CHECK_FALSE(take_back_failure());
    page_deallocate(p, COLD);

    page_trim(Mode::All);
    fail_next_map();
    p = page_allocate(7 * MIB, 16);
    CHECK_FALSE(take_map_failure());
    page_deallocate(p, 7 * MIB);
    CHECK(backed_total() == page_reserved());

    CHECK(fresh_process::run("two refused backs scenario")
              .aborted_with("out of memory"));
}

TEST_CASE("two refused backs scenario" * doctest::skip()) {
    fresh_process::announce_abort();
    page_deallocate(page_allocate(64, 16), 64);
    fail_next_back(2);
    (void)page_allocate(COLD, 16);
}
