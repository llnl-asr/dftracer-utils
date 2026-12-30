// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/cap_guard.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/store/page_cache.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <scoped_env.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>

using namespace dftracer::utils;

namespace {

constexpr std::size_t PAGE = 32 * 1024;

dstd::SharedPtr<dstd::RawBuffer<std::uint8_t>> page_of(std::uint8_t fill) {
    auto page = dstd::make_shared<dstd::RawBuffer<std::uint8_t>>(PAGE);
    std::fill(page->data(), page->data() + page->size(), fill);
    return page;
}

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::uint64_t FULL_PAGES = 64 * MIB / PAGE;

// Room for FULL_PAGES in each spread of the keys over the shards.
constexpr std::size_t WIDE = 256 * MIB;

std::uint8_t fill_of(std::uint64_t page) {
    return static_cast<std::uint8_t>(page % 251);
}

void fill(store::engine::PageCache& cache, std::uint64_t pages = FULL_PAGES) {
    for (std::uint64_t i = 0; i < pages; ++i)
        cache.insert(1, i * PAGE, page_of(fill_of(i)));
    REQUIRE(cache.bytes() == pages * PAGE);
}

// A hard cap that leaves `room` bytes beside what is backed now.
memory::Config with_room(std::size_t room) {
    memory::detail::trim(memory::detail::Mode::All);
    return CapGuard::with(cap_for(memory::detail::backed_total() + room),
                          std::size_t{1} << 40);
}

memory::Reservation ask(std::size_t bytes) {
    return memory::detail::PoolAccess::reserve(memory::root_pool(), bytes);
}

}  // namespace

TEST_SUITE("index store page cache") {
    TEST_CASE("a page is found by its file and its offset") {
        store::engine::PageCache cache(16 * 64 * PAGE);
        CHECK(cache.find(1, 0) == nullptr);
        const store::engine::CachedPage kept = cache.insert(1, 0, page_of(7));
        REQUIRE(kept != nullptr);
        CHECK(cache.find(1, 0) == kept);
        CHECK(cache.find(2, 0) == nullptr);
        CHECK(cache.find(1, PAGE) == nullptr);
        CHECK(cache.bytes() == PAGE);
    }

    TEST_CASE("a second insert of one place returns the page kept first") {
        store::engine::PageCache cache(16 * 64 * PAGE);
        const store::engine::CachedPage first = cache.insert(1, 0, page_of(1));
        const store::engine::CachedPage second = cache.insert(1, 0, page_of(2));
        CHECK(second == first);
        CHECK((*second)[0] == 1);
        CHECK(cache.bytes() == PAGE);
    }

    TEST_CASE("the cache stays within its capacity") {
        const std::size_t capacity = 16 * 4 * PAGE;
        store::engine::PageCache cache(capacity);
        for (std::uint64_t i = 0; i < 4096; ++i) {
            cache.insert(i % 3, i * PAGE, page_of(1));
            CHECK(cache.bytes() <= capacity);
        }
        std::size_t found = 0;
        for (std::uint64_t i = 0; i < 4096; ++i) {
            if (cache.find(i % 3, i * PAGE) != nullptr) ++found;
        }
        CHECK(found > 0);
        CHECK(found <= 16 * 4);
    }

    TEST_CASE("a page the cache drops lives while a query holds it") {
        store::engine::PageCache cache(16 * PAGE);
        const store::engine::CachedPage held = cache.insert(1, 0, page_of(9));
        for (std::uint64_t i = 1; i < 1024; ++i) {
            cache.insert(1, i * PAGE, page_of(0));
        }
        CHECK(cache.find(1, 0) == nullptr);
        REQUIRE(held != nullptr);
        CHECK(held->size() == PAGE);
        CHECK((*held)[PAGE - 1] == 9);
    }

    TEST_CASE("a page found again is kept over one never found") {
        // Two pages a shard. Three places of one shard: a cache of one page a
        // shard keeps only one of two places when they share a shard.
        dstd::Vector<std::uint64_t> same{0};
        for (std::uint64_t i = 1; same.size() < 3; ++i) {
            store::engine::PageCache probe(16 * PAGE);
            probe.insert(1, 0, page_of(0));
            probe.insert(1, i * PAGE, page_of(0));
            if (probe.find(1, 0) == nullptr) same.push_back(i);
        }
        store::engine::PageCache cache(16 * 2 * PAGE);
        cache.insert(1, same[0] * PAGE, page_of(1));
        cache.insert(1, same[1] * PAGE, page_of(2));
        CHECK(cache.find(1, same[0] * PAGE) != nullptr);
        cache.insert(1, same[2] * PAGE, page_of(3));
        CHECK(cache.find(1, same[0] * PAGE) != nullptr);
        CHECK(cache.find(1, same[1] * PAGE) == nullptr);
        CHECK(cache.find(1, same[2] * PAGE) != nullptr);
    }

    TEST_CASE("threads that insert and find at once see whole pages") {
        store::engine::PageCache cache(16 * 8 * PAGE);
        std::atomic<std::size_t> wrong{0};
        dstd::Vector<dstd::Thread> threads;
        for (int t = 0; t < 8; ++t) {
            threads.emplace_back([&cache, &wrong, t] {
                for (std::uint64_t i = 0; i < 2000; ++i) {
                    const std::uint64_t at = (i * 7 + t) % 64;
                    const auto fill = static_cast<std::uint8_t>(at);
                    store::engine::CachedPage page = cache.find(0, at * PAGE);
                    if (page == nullptr) {
                        page = cache.insert(0, at * PAGE, page_of(fill));
                    }
                    if ((*page)[0] != fill || (*page)[PAGE - 1] != fill) {
                        wrong.fetch_add(1);
                    }
                }
            });
        }
        for (dstd::Thread& thread : threads) thread.join();
        CHECK(wrong.load() == 0);
        CHECK(cache.bytes() <= 16 * 8 * PAGE);
    }

    TEST_CASE("a request that fits only without the cache gets its room") {
        store::engine::PageCache cache(WIDE);
        fill(cache);
        const ConfigGuard cap{with_room(16 * MIB)};
        const memory::Reservation got = ask(48 * MIB);
        CHECK(got);
        CHECK(cache.bytes() <= 32 * MIB);
        CHECK(cache.bytes() > 0);
    }

    TEST_CASE("a cache that gave pages finds the rest and takes new ones") {
        store::engine::PageCache cache(WIDE);
        fill(cache);
        {
            const ConfigGuard cap{with_room(16 * MIB)};
            REQUIRE(ask(48 * MIB));
        }
        const std::size_t left = cache.bytes() / PAGE;
        REQUIRE(left < FULL_PAGES);
        std::size_t found = 0;
        std::size_t wrong = 0;
        for (int pass = 0; pass < 2; ++pass) {
            for (std::uint64_t i = 0; i < FULL_PAGES; ++i) {
                store::engine::CachedPage page = cache.find(1, i * PAGE);
                if (page == nullptr) {
                    page = cache.insert(1, i * PAGE, page_of(fill_of(i)));
                } else if (pass == 0) {
                    ++found;
                }
                wrong +=
                    (*page)[0] != fill_of(i) || (*page)[PAGE - 1] != fill_of(i);
            }
            CHECK(cache.bytes() == 64 * MIB);
        }
        CHECK(found == left);
        CHECK(wrong == 0);
    }

    TEST_CASE("a cache gives no page that a query holds") {
        store::engine::PageCache cache(WIDE);
        fill(cache);
        dstd::Vector<store::engine::CachedPage> held;
        for (std::uint64_t i = 0; i < FULL_PAGES; ++i)
            held.push_back(cache.find(1, i * PAGE));
        {
            const ConfigGuard cap{with_room(16 * MIB)};
            CHECK(!ask(48 * MIB));
        }
        CHECK(cache.bytes() == 64 * MIB);
        // Every second page is free to go, and the others stay.
        for (std::uint64_t i = 0; i < FULL_PAGES; i += 2) held[i].reset();
        {
            const ConfigGuard cap{with_room(0)};
            CHECK(!ask(64 * MIB));
        }
        CHECK(cache.bytes() == 32 * MIB);
        for (std::uint64_t i = 0; i < FULL_PAGES; ++i)
            CHECK((cache.find(1, i * PAGE) != nullptr) == (i % 2 == 1));
    }

    TEST_CASE("the count of blocks as a cache gives" * doctest::skip()) {
        fresh_process::announce();
        store::engine::PageCache cache(WIDE);
        fill(cache);
        const ConfigGuard cap{with_room(16 * MIB)};
        const std::uint64_t before = memory::detail::debug_allocation_count();
        REQUIRE(before > 0);
        const memory::Reservation got = ask(48 * MIB);
        const std::uint64_t after = memory::detail::debug_allocation_count();
        CHECK(cache.bytes() < 64 * MIB);
        CHECK(after == before);
    }

    TEST_CASE("a cache allocates nothing as it gives") {
        const dftu_utils_test::ScopedEnv debug{"DFTRACER_UTILS_MEMORY_DEBUG",
                                               "1"};
        CHECK(fresh_process::run("the count of blocks as a cache gives").ok());
    }

    TEST_CASE("threads read right pages while requests take them") {
        constexpr std::uint64_t PAGES = 16 * MIB / PAGE;
        constexpr int READERS = 4;
        constexpr int ASKERS = 2;
        store::engine::PageCache cache(WIDE);
        fill(cache, PAGES);
        // The readers allocate with no way to fail. The first pages stay with
        // the heap of this thread and the readers fill the cache once more, so
        // the room is many times that.
        const ConfigGuard cap{with_room(128 * MIB)};
        std::atomic<int> ready{0};
        std::atomic<int> asking{ASKERS};
        std::atomic<std::size_t> wrong{0};
        std::atomic<std::size_t> again{0};
        const auto start = [&ready] {
            ready.fetch_add(1);
            while (ready.load() < READERS + ASKERS) std::this_thread::yield();
        };
        dstd::Vector<dstd::Thread> threads;
        for (int t = 0; t < READERS; ++t) {
            threads.emplace_back([&, t] {
                start();
                // The last pass starts after the last request, so it meets
                // each page that is gone.
                for (bool is_last = false; !is_last;) {
                    is_last = asking.load() == 0;
                    for (std::uint64_t i = 0; i < PAGES; ++i) {
                        const std::uint64_t at = (i * 7 + t) % PAGES;
                        store::engine::CachedPage page =
                            cache.find(1, at * PAGE);
                        if (page == nullptr) {
                            again.fetch_add(1);
                            page = cache.insert(1, at * PAGE,
                                                page_of(fill_of(at)));
                        }
                        if ((*page)[0] != fill_of(at) ||
                            (*page)[PAGE - 1] != fill_of(at)) {
                            wrong.fetch_add(1);
                        }
                    }
                }
            });
        }
        for (int t = 0; t < ASKERS; ++t) {
            threads.emplace_back([&] {
                start();
                for (int i = 0; i < 50; ++i)
                    const memory::Reservation got = ask(136 * MIB);
                asking.fetch_sub(1);
            });
        }
        for (dstd::Thread& thread : threads) thread.join();
        CHECK(wrong.load() == 0);
        CHECK(again.load() > 0);
    }
}
