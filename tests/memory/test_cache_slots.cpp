// SPDX-License-Identifier: MIT
// A request that the hard cap refuses takes room from the caches in the table.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/cap_guard.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/child.h>
#include <memory/fresh_process.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <thread>
#include <vector>

using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;

/// Past the sizes that a heap serves from its own spans: any thread can give
/// such a block back, also one that did not allocate it.
constexpr std::size_t BLOCK = 2 * MIB;

/// Blocks that a refused request takes one by one.
class Blocks {
   public:
    explicit Blocks(std::size_t count)
        : kept_(count),
          slot_(attach_cache(
              [](void* self, std::size_t want) noexcept {
                  return static_cast<Blocks*>(self)->give(want);
              },
              this)) {}

    std::size_t size() {
        const std::lock_guard<std::mutex> locked(mutex_);
        return kept_.blocks.size();
    }
    int calls() const { return calls_.load(); }
    bool is_attached() const { return static_cast<bool>(slot_); }

   private:
    // Filled before the slot begins and freed after it ends.
    struct Kept {
        explicit Kept(std::size_t count) {
            for (std::size_t i = 0; i < count; ++i)
                blocks.push_back(allocate(BLOCK, 64));
        }
        ~Kept() {
            for (void* p : blocks) deallocate(p, BLOCK);
        }
        Kept(const Kept&) = delete;
        Kept& operator=(const Kept&) = delete;

        std::vector<void*> blocks;
    };

    std::size_t give(std::size_t want) noexcept {
        calls_.fetch_add(1);
        const std::unique_lock<std::mutex> locked(mutex_, std::try_to_lock);
        if (!locked) return 0;
        std::size_t given = 0;
        while (given < want && !kept_.blocks.empty()) {
            deallocate(kept_.blocks.back(), BLOCK);
            kept_.blocks.pop_back();
            given += BLOCK;
        }
        return given;
    }

    std::mutex mutex_;
    Kept kept_;
    std::atomic<int> calls_{0};
    CacheSlot slot_;
};

/// A hard cap that leaves @p room bytes for reservations. It holds 64 MiB, so
/// that the requests of a test are smaller than the whole cap.
class Cap {
   public:
    explicit Cap(std::size_t room, std::size_t budget = std::size_t{1} << 40)
        : held_(allocate(HELD, 64)), set_(with_room(room, budget)) {}
    ~Cap() { deallocate(held_, HELD); }
    Cap(const Cap&) = delete;
    Cap& operator=(const Cap&) = delete;

   private:
    static constexpr std::size_t HELD = 64 * MIB;

    static Config with_room(std::size_t room, std::size_t budget) {
        trim(Mode::All);
        return CapGuard::with(cap_for(backed_total() + room), budget);
    }

    void* held_;
    ConfigGuard set_;
};

Reservation ask(Pool& pool, std::size_t bytes) {
    return PoolAccess::reserve(pool, bytes);
}

}  // namespace

TEST_CASE("a request that the cap refuses takes what it is short of") {
    Blocks cache(32);
    const Cap cap(8 * MIB);
    CHECK(ask(root_pool(), 4 * MIB));
    CHECK(cache.calls() == 0);
    const Reservation got = ask(root_pool(), 16 * MIB);
    CHECK(got);
    CHECK(cache.size() < 32);
    CHECK(cache.size() >= 24);
}

TEST_CASE("the next cache gives what the first one does not have") {
    Blocks small(2);
    Blocks large(32);
    const Cap cap(4 * MIB);
    CHECK(ask(root_pool(), 16 * MIB));
    CHECK(small.size() == 0);
    CHECK(large.size() < 32);
    CHECK(large.size() > 0);
}

TEST_CASE("a refusal by a pool or by the budget leaves the caches alone") {
    Blocks cache(8);
    PoolHandle pool =
        root_pool().child("limited", PoolKind::Scratch, Limits{2 * MIB});
    {
        // Past the pool and past the room of the cap at once.
        const Cap cap(MIB);
        const Reservation held = ask(*pool, MIB / 2);
        REQUIRE(held);
        CHECK(!ask(*pool, 7 * MIB / 4));
    }
    {
        const Cap cap(8 * MIB, 4 * MIB);
        const Reservation held = ask(root_pool(), 3 * MIB);
        REQUIRE(held);
        CHECK(!ask(root_pool(), 2 * MIB));
    }
    CHECK(cache.calls() == 0);
    CHECK(cache.size() == 8);
}

TEST_CASE("a request past the whole cap leaves the caches alone") {
    Blocks cache(8);
    const Cap cap(MIB);
    const Reservation got = ask(root_pool(), std::size_t{1} << 38);
    CHECK(got.status() == Status::OverCap);
    CHECK(cache.calls() == 0);
}

TEST_CASE("a try that asks nobody leaves the caches alone") {
    Blocks cache(8);
    const Cap cap(MIB);
    CHECK(!root_pool().try_reserve(4 * MIB));
    CHECK(cache.calls() == 0);
}

TEST_CASE("the cap that counts is the one after the wait for the table") {
    Blocks cache(32);
    const Cap cap(0);
    struct Request {
        std::size_t bytes = 48 * MIB;
        int tries = 0;
    } request;
    // The second try runs with the table held.
    const CapTry is_refused = [](void* context) noexcept {
        auto& r = *static_cast<Request*>(context);
        if (++r.tries == 2)
            configure(CapGuard::with(cap_for(fallible_cap() + 40 * MIB),
                                     std::size_t{1} << 40));
        return r.tries < 3 || backed_total() + r.bytes > fallible_cap();
    };
    CHECK(retry_with_caches(request.bytes, is_refused, &request));
    CHECK(cache.size() < 32);
    CHECK(cache.size() >= 24);
}

TEST_CASE("a request that stays refused ends with a cap near the largest") {
    int calls = 0;
    // Says that it gives, but not without end, so that a loop shows as a count.
    const CacheSlot slot = attach_cache(
        [](void* context, std::size_t want) noexcept {
            return ++*static_cast<int*>(context) < 1000 ? want : 0;
        },
        &calls);
    REQUIRE(slot);
    const ConfigGuard cap{CapGuard::with(SIZE_MAX - 1, std::size_t{1} << 40)};
    // The whole cap, so that each round is short of something.
    CHECK(!retry_with_caches(
        fallible_cap(), [](void*) noexcept { return true; }, nullptr));
    CHECK(calls > 0);
    CHECK(calls < 100);
}

TEST_CASE("a cold thread takes a whole cache" * doctest::skip()) {
    // Here no ended thread has left a heap that the cold one could take.
    fresh_process::announce();
    // Backs what stays with the allocator when such a cache is gone.
    {
        const Blocks warm(8);
    }
    trim(Mode::All);
    const std::size_t before = backed_total();
    Blocks cache(8);
    trim(Mode::All);
    const std::size_t all = backed_total() - before;
    REQUIRE(all >= 8 * BLOCK);
    const Cap cap(0);
    bool is_granted = false;
    std::thread cold([&] { is_granted = bool(ask(root_pool(), all)); });
    cold.join();
    CHECK(is_granted);
    CHECK(cache.size() == 0);
}

TEST_CASE("the frees of a thread with no heap take none of the room") {
    CHECK(
        fresh_process::run("a cold thread takes a whole cache", 300'000).ok());
}

TEST_CASE("a cache gives small blocks of a thread that sleeps") {
    if (config().backend != Backend::PageHeap) return;
    constexpr std::size_t SMALL = 4096;
    std::vector<void*> blocks(16 * MIB / SMALL);
    std::atomic<bool> is_asleep{false};
    std::atomic<bool> can_wake{false};
    std::thread owner([&] {
        for (void*& p : blocks) p = allocate(SMALL, 16);
        const LentHeap lent;
        is_asleep.store(true);
        while (!can_wake.load()) std::this_thread::yield();
    });
    while (!is_asleep.load()) std::this_thread::yield();
    {
        const CacheSlot slot = attach_cache(
            [](void* context, std::size_t want) noexcept {
                auto& kept = *static_cast<std::vector<void*>*>(context);
                std::size_t given = 0;
                for (; given < want && !kept.empty(); given += SMALL) {
                    deallocate(kept.back(), SMALL);
                    kept.pop_back();
                }
                return given;
            },
            &blocks);
        const Cap cap(0);
        CHECK(ask(root_pool(), 12 * MIB));
    }
    can_wake.store(true);
    owner.join();
    for (void* p : blocks) deallocate(p, SMALL);
}

TEST_CASE("empty caches end the request") {
    Blocks cache(2);
    const Cap cap(0);
    CHECK(ask(root_pool(), 16 * MIB).status() == Status::Pending);
    CHECK(cache.size() == 0);
}

TEST_CASE("two threads that are refused at once both get the room") {
    constexpr int THREADS = 2;
    for (int round = 0; round < 50; ++round) {
        Blocks cache(16);
        const Cap cap(0);
        std::atomic<int> ready{0};
        std::atomic<int> granted{0};
        std::vector<Reservation> held(THREADS);
        std::vector<std::thread> threads;
        for (int t = 0; t < THREADS; ++t) {
            threads.emplace_back([&, t] {
                ready.fetch_add(1);
                while (ready.load() < THREADS) std::this_thread::yield();
                held[static_cast<std::size_t>(t)] = ask(root_pool(), 12 * MIB);
                if (held[static_cast<std::size_t>(t)]) granted.fetch_add(1);
            });
        }
        for (std::thread& t : threads) t.join();
        CHECK(granted.load() == THREADS);
    }
}

TEST_CASE("a cache can end while requests take from it") {
    Blocks kept(4);
    const Cap cap(0);
    std::atomic<bool> done{false};
    std::vector<std::thread> threads;
    for (int t = 0; t < 3; ++t) {
        threads.emplace_back([&] {
            while (!done.load()) {
                const Reservation got = ask(root_pool(), 32 * MIB);
            }
        });
    }
    for (int i = 0; i < 500; ++i) {
        const Blocks cache(0);
        std::this_thread::yield();
    }
    // A busy machine can pass a cache that lives so short, so these stay until
    // a request asks.
    int given = 0;
    for (int i = 0; i < 20; ++i) {
        const Blocks cache(0);
        const auto end =
            dftracer::utils::dstd::steady_now() + std::chrono::seconds(20);
        while (cache.calls() == 0 && dftracer::utils::dstd::steady_now() < end)
            std::this_thread::yield();
        given += cache.calls() != 0;
    }
    done.store(true);
    for (std::thread& t : threads) t.join();
    CHECK(given == 20);
}

TEST_CASE("a cache past the last slot keeps its bytes") {
    std::vector<dftracer::utils::dstd::UniquePtr<Blocks>> full;
    for (std::size_t i = 0; i < CACHE_SLOTS; ++i) {
        full.push_back(dftracer::utils::dstd::make_unique<Blocks>(0));
        CHECK(full.back()->is_attached());
    }
    auto late = dftracer::utils::dstd::make_unique<Blocks>(4);
    CHECK(!late->is_attached());
    {
        const Cap cap(0);
        CHECK(!ask(root_pool(), 2 * MIB));
    }
    CHECK(late->calls() == 0);
    CHECK(late->size() == 4);
    late.reset();
    full.pop_back();
    const Blocks next(0);
    CHECK(next.is_attached());
}

namespace {

dftracer::utils::dstd::Optional<Blocks> g_parent;
std::atomic<bool> g_is_giving{false};
std::atomic<bool> g_may_end{false};

std::size_t give_slowly(void*, std::size_t) noexcept {
    g_is_giving.store(true);
    while (!g_may_end.load()) std::this_thread::yield();
    return 0;
}

}  // namespace

TEST_CASE("a forked child starts with an empty table") {
    g_parent.emplace(8);
    int status = memory_test::run_in_child(
        [] {
            // The slot of the parent's cache has a new owner when that cache
            // ends, and the new one must stay.
            Blocks own(8);
            const int parent_calls = g_parent->calls();
            if (!own.is_attached()) ::_exit(2);
            {
                const Cap cap(0);
                if (!ask(root_pool(), 2 * MIB)) ::_exit(3);
            }
            if (g_parent->calls() != parent_calls) ::_exit(4);
            g_parent.reset();
            const std::size_t left = own.size();
            const Cap cap(0);
            if (!ask(root_pool(), 2 * MIB)) ::_exit(5);
            if (own.size() >= left) ::_exit(6);
        },
        30);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
    g_parent.reset();
}

TEST_CASE("a child forked while a cache gives can use the table") {
    const CacheSlot slow = attach_cache(give_slowly, nullptr);
    REQUIRE(slow);
    const Cap cap(0);
    bool is_refused = false;
    std::atomic<bool> is_done{false};
    std::thread asking([&] {
        is_refused = !ask(root_pool(), 2 * MIB);
        is_done.store(true);
    });
    while (!g_is_giving.load() && !is_done.load()) std::this_thread::yield();
    CHECK(g_is_giving.load());
    int status = memory_test::run_in_child(
        [] {
            configure(Config{});
            Blocks own(4);
            const Cap room(0);
            if (!ask(root_pool(), 2 * MIB)) ::_exit(2);
        },
        30);
    g_may_end.store(true);
    asking.join();
    CHECK(is_refused);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}

namespace {

// Ends after main, with the static objects.
Blocks& static_cache() {
    static Blocks cache(4);
    return cache;
}

}  // namespace

TEST_CASE("a static cache gives and ends" * doctest::skip()) {
    fresh_process::announce();
    REQUIRE(static_cache().is_attached());
    const Cap cap(0);
    CHECK(ask(root_pool(), 2 * MIB));
    CHECK(static_cache().size() < 4);
    CHECK(static_cache().size() > 0);
}

TEST_CASE("a cache can end with the static objects") {
    CHECK(fresh_process::run("a static cache gives and ends", 300'000).ok());
}
