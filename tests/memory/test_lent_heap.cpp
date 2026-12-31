// SPDX-License-Identifier: MIT
// A thread lends its heap while it sleeps, so a trim on another thread gives
// its idle pages back.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/child.h>
#include <unix_process.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <thread>
#include <utility>
#include <vector>

using namespace dftracer::utils;
using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;
using memory_test::exit_code;

namespace {

// A run that shares its span with the block that a sleeper keeps, so the span
// never empties and its pages stay in the heap.
constexpr std::size_t IDLE_RUN = 15 * HEAP_PAGE_SIZE;

bool on_page_heap() { return config().backend == Backend::PageHeap; }

template <class Done>
bool wait_until(Done done) {
    const std::uint64_t end = dstd::steady_now_ns() + 30'000'000'000ULL;
    while (!done()) {
        if (dstd::steady_now_ns() > end) return false;
        std::this_thread::yield();
    }
    return true;
}

bool wait_for(const std::atomic<bool>& flag) {
    return wait_until([&] { return flag.load(std::memory_order_acquire); });
}

// A thread with an idle run in its heap that sleeps, with its heap lent, until
// wake(). It then allocates from that heap and ends.
class Sleeper {
   public:
    explicit Sleeper(bool should_lend = true)
        : thread_([this, should_lend] {
              kept_ = allocate(64, 16);
              remote_ = allocate(IDLE_RUN, 16);
              deallocate(allocate(IDLE_RUN, 16));
              {
                  const LentHeap lent(should_lend);
                  asleep_.store(true, std::memory_order_release);
                  static_cast<void>(wait_for(woken_));
              }
              awake_.store(true, std::memory_order_release);
              deallocate(allocate(IDLE_RUN, 16));
              deallocate(kept_);
          }) {
        REQUIRE(wait_for(asleep_));
    }
    ~Sleeper() {
        wake();
        thread_.join();
        free_remote();
    }
    Sleeper(const Sleeper&) = delete;
    Sleeper& operator=(const Sleeper&) = delete;

    void wake() { woken_.store(true, std::memory_order_release); }
    bool awake() const { return awake_.load(std::memory_order_acquire); }
    // Frees a block of the sleeper's heap on the calling thread.
    void free_remote() {
        deallocate(remote_);
        remote_ = nullptr;
    }

   private:
    void* kept_ = nullptr;
    void* remote_ = nullptr;
    std::atomic<bool> asleep_{false};
    std::atomic<bool> woken_{false};
    std::atomic<bool> awake_{false};
    std::thread thread_;
};

// The bytes that one full trim gives back.
std::size_t trimmed() {
    const std::size_t before = backed_total();
    trim(Mode::All);
    return before - backed_total();
}

TEST_CASE("a trim gives back the idle pages of a lent heap") {
    if (!on_page_heap()) return;
    trim(Mode::All);
    Sleeper lends;
    CHECK(trimmed() >= IDLE_RUN);
    CHECK(trimmed() == 0);
    // Freed here, so it waits in the inbox of the sleeping owner.
    lends.free_remote();
    CHECK(trimmed() >= IDLE_RUN);
}

// A driver lends under a mutex that each waker takes, so no page goes there.
TEST_CASE("a lend leaves the blocks in its inbox and the purge to a trim") {
    if (!on_page_heap()) return;
    constexpr std::size_t RUNS = 10;
    trim(Mode::All);
    std::atomic<void*> remote{nullptr};
    std::atomic<bool> is_freed{false};
    std::atomic<bool> is_lent{false};
    std::atomic<bool> woken{false};
    std::size_t given = 0;
    std::thread sleeper([&] {
        void* const kept = allocate(64, 16);
        void* const run = allocate(IDLE_RUN, 16);
        void* idle[RUNS];
        for (void*& p : idle) p = allocate(IDLE_RUN, 16);
        for (void* p : idle) deallocate(p);
        remote.store(run);
        static_cast<void>(wait_for(is_freed));
        {
            const std::size_t before = backed_total();
            const LentHeap lent;
            given = before - backed_total();
            is_lent.store(true);
            static_cast<void>(wait_for(woken));
        }
        deallocate(kept);
    });
    CHECK(wait_until([&] { return remote.load() != nullptr; }));
    // Past the idle cap, a free purges the pages that are idle this long.
    std::this_thread::sleep_for(std::chrono::milliseconds(3 * RELIEF_AGE_MS));
    page_set_idle_cap(0);
    deallocate(remote.load());
    is_freed.store(true);
    CHECK(wait_for(is_lent));
    CHECK(given == 0);
    CHECK(trimmed() >= (RUNS + 1) * IDLE_RUN);
    woken.store(true);
    sleeper.join();
    page_set_idle_cap(LARGE_IDLE_CAP);
    configure(Config{});
}

TEST_CASE("a heap that is not lent keeps its idle pages") {
    if (!on_page_heap()) return;
    trim(Mode::All);
    Sleeper keeps(false);
    CHECK(trimmed() == 0);
}

TEST_CASE("the blocks that a sleeper freed for another heap reach it") {
    if (!on_page_heap()) return;
    void* const kept = allocate(64, 16);
    void* const block = allocate(64, 16);
    std::atomic<bool> asleep{false};
    std::atomic<bool> woken{false};
    std::thread sleeper([&] {
        deallocate(block);
        const LentHeap lent;
        asleep.store(true);
        static_cast<void>(wait_for(woken));
    });
    REQUIRE(wait_for(asleep));
    trim(Mode::All);
    // The free block of this heap that was used last.
    void* const again = allocate(64, 16);
    CHECK(again == block);
    woken.store(true);
    sleeper.join();
    deallocate(again);
    deallocate(kept);
}

TEST_CASE("a thread with no heap lends nothing and gets no heap") {
    const std::size_t heaps = page_heap_count();
    std::thread([] { const LentHeap lent; }).join();
    CHECK(page_heap_count() == heaps);
}

TEST_CASE("the system backend lends nothing") {
    if (on_page_heap()) return;
    // The thread has a page heap besides.
    void* const p = page_allocate(64, 16);
    const LentHeap lent;
    page_deallocate(p);
    deallocate(allocate(64, 16));
}

TEST_CASE("threads lend and take back while others trim") {
    if (!on_page_heap()) return;
    constexpr int SLEEPERS = 8;
    constexpr int ROUNDS = 2000;
    std::atomic<bool> stop{false};
    std::vector<std::thread> trimmers;
    for (int i = 0; i < 4; ++i)
        trimmers.emplace_back([&] {
            while (!stop.load()) trim(Mode::All);
        });
    std::atomic<void*> slots[SLEEPERS]{};
    std::vector<std::thread> sleepers;
    for (int t = 0; t < SLEEPERS; ++t)
        sleepers.emplace_back([&slots, t] {
            for (int i = 0; i < ROUNDS; ++i) {
                void* const small = allocate(48, 16);
                void* const run = allocate(3 * HEAP_PAGE_SIZE, 16);
                *static_cast<int*>(small) = t;
                *static_cast<int*>(run) = t;
                // Freed by the neighbour, often while this thread sleeps.
                deallocate(slots[t].exchange(small));
                deallocate(slots[(t + 1) % SLEEPERS].exchange(nullptr));
                {
                    const LentHeap lent;
                    std::this_thread::yield();
                }
                if (*static_cast<int*>(run) != t) ::abort();
                deallocate(run);
            }
        });
    for (std::thread& sleeper : sleepers) sleeper.join();
    stop.store(true);
    for (std::thread& trimmer : trimmers) trimmer.join();
    for (std::atomic<void*>& slot : slots) deallocate(slot.load());
    CHECK(backed_total() == page_reserved());
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES

TEST_CASE("only the outer one of two nested guards takes the heap back") {
    if (!on_page_heap()) return;
    std::thread([] {
        deallocate(allocate(64, 16));
        const std::size_t lent_before = page_lent_heaps();
        {
            const LentHeap outer;
            CHECK(page_lent_heaps() == lent_before + 1);
            {
                const LentHeap inner;
            }
            CHECK(page_lent_heaps() == lent_before + 1);
        }
        CHECK(page_lent_heaps() == lent_before);
        deallocate(allocate(64, 16));
    }).join();
}

bool aborted(int status) {
    return WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT;
}

TEST_CASE("an allocation or a free on a lent heap ends the process") {
    if (!on_page_heap()) return;
    CHECK(aborted(memory_test::run_in_child([] {
        deallocate(allocate(64, 16));
        const LentHeap lent;
        static_cast<void>(allocate(64, 16));
    })));
    CHECK(aborted(memory_test::run_in_child([] {
        void* const p = allocate(64, 16);
        const LentHeap lent;
        deallocate(p);
    })));
}

// Stops the thread that set t_stop when it is about to purge pages.
struct Stop {
    std::atomic<bool> reached{false};
    std::atomic<bool> go{false};
};
thread_local Stop* t_stop = nullptr;
std::atomic<int> g_room_waits{0};
std::atomic<bool> g_awaits_trim{false};
// Unset, it holds a trim that is about to wait for another one.
std::atomic<bool> g_can_await{true};
// Set by the thread whose next purge forks; the result is in g_forked.
thread_local bool t_forks = false;
pid_t g_forked = -1;
std::atomic<bool> g_is_wanted{false};

void probe(CapProbe point) noexcept {
    if (point == CapProbe::RoomWait) g_room_waits.fetch_add(1);
    if (point == CapProbe::TrimWait) {
        g_awaits_trim.store(true);
        static_cast<void>(wait_for(g_can_await));
    }
    if (point == CapProbe::HeapWanted) g_is_wanted.store(true);
    if (point == CapProbe::GiveBack && std::exchange(t_forks, false))
        g_forked = ::fork();
    if (point != CapProbe::GiveBack || t_stop == nullptr) return;
    Stop* const stop = std::exchange(t_stop, nullptr);
    stop->reached.store(true, std::memory_order_release);
    static_cast<void>(wait_for(stop->go));
}

struct ProbeGuard {
    ProbeGuard() {
        g_room_waits.store(0);
        g_awaits_trim.store(false);
        g_is_wanted.store(false);
        set_cap_probe(probe);
    }
    ~ProbeGuard() { set_cap_probe(nullptr); }
};

// A trim on its own thread that stops inside the first purge, which is that of
// the only heap with idle pages.
class StoppedTrim {
   public:
    StoppedTrim()
        : thread_([this] {
              t_stop = &stop_;
              trim(Mode::All);
          }) {
        REQUIRE(wait_for(stop_.reached));
    }
    ~StoppedTrim() { finish(); }
    StoppedTrim(const StoppedTrim&) = delete;
    StoppedTrim& operator=(const StoppedTrim&) = delete;

    void finish() {
        stop_.go.store(true, std::memory_order_release);
        if (thread_.joinable()) thread_.join();
    }

   private:
    Stop stop_;
    std::thread thread_;
};

TEST_CASE("an owner that wakes waits for the trim of its heap") {
    if (!on_page_heap()) return;
    trim(Mode::All);
    const ProbeGuard guard;
    Sleeper sleeper;
    StoppedTrim trimmer;
    sleeper.wake();
    CHECK(wait_for(g_is_wanted));
    CHECK_FALSE(sleeper.awake());
    trimmer.finish();
    CHECK(wait_until([&] { return sleeper.awake(); }));
}

TEST_CASE("a refused request takes the room that another trim gives back") {
    if (!on_page_heap()) return;
    const int status = memory_test::run_in_child(
        [] {
            trim(Mode::All);
            set_cap_probe(probe);
            Sleeper sleeper;
            void* got = nullptr;
            StoppedTrim trimmer;
            Config c;
            c.hard_cap = backed_total() + 4 * HEAP_PAGE_SIZE;
            set_fallible_reserve_max(0);
            configure(c);
            std::thread asker([&] { got = allocate(IDLE_RUN, 16); });
            if (!wait_for(g_awaits_trim)) ::_exit(3);
            trimmer.finish();
            asker.join();
            ::_exit(got != nullptr && g_room_waits.load() == 0 ? 0 : 4);
        },
        60);
    CHECK(exit_code(status) == 0);
}

TEST_CASE("a request that waits finds a heap that is lent meanwhile") {
    if (!on_page_heap()) return;
    const int status = memory_test::run_in_child(
        [] {
            trim(Mode::All);
            set_cap_probe(probe);
            std::atomic<bool> has_idle{false};
            std::atomic<bool> is_served{false};
            std::thread sleeper([&] {
                void* const kept = allocate(64, 16);
                deallocate(allocate(IDLE_RUN, 16));
                has_idle.store(true);
                static_cast<void>(
                    wait_until([] { return g_room_waits.load() != 0; }));
                const LentHeap lent;
                static_cast<void>(wait_for(is_served));
                static_cast<void>(kept);
            });
            if (!wait_for(has_idle)) ::_exit(3);
            Config c;
            c.hard_cap = backed_total() + 4 * HEAP_PAGE_SIZE;
            set_fallible_reserve_max(0);
            configure(c);
            void* const got = allocate(IDLE_RUN, 16);
            is_served.store(true);
            sleeper.join();
            ::_exit(got != nullptr && g_room_waits.load() == 1 ? 0 : 4);
        },
        60);
    CHECK(exit_code(status) == 0);
}

// Ends the process with 0 when a request that waits for room at a limit gets
// its block once the limit is higher.
template <bool HAS_HEAP>
void raise_limit_in_wait() {
    // A request above the whole limit does not wait.
    void* const held = allocate(IDLE_RUN, 16);
    trim(Mode::All);
    set_cap_probe(probe);
    set_fallible_reserve_max(0);
    std::atomic<bool> is_ready{false};
    std::atomic<bool> is_capped{false};
    void* got = nullptr;
    std::thread asker([&] {
        void* const kept = HAS_HEAP ? allocate(64, 16) : nullptr;
        is_ready.store(true);
        static_cast<void>(wait_for(is_capped));
        got = allocate(IDLE_RUN, 16);
        static_cast<void>(kept);
    });
    if (!wait_for(is_ready)) ::_exit(3);
    Config c;
    c.hard_cap = backed_total() + 4 * HEAP_PAGE_SIZE;
    configure(c);
    is_capped.store(true);
    if (!wait_until([] { return g_room_waits.load() != 0; })) ::_exit(4);
    c.hard_cap += 4 * IDLE_RUN;
    configure(c);
    asker.join();
    static_cast<void>(held);
    ::_exit(got != nullptr ? 0 : 5);
}

TEST_CASE("a request that waits meets a higher limit that is set meanwhile") {
    if (!on_page_heap()) return;
    CHECK(exit_code(memory_test::run_in_child(raise_limit_in_wait<true>, 60)) ==
          0);
    // A thread with no heap reads the limit for its first page too.
    CHECK(exit_code(
              memory_test::run_in_child(raise_limit_in_wait<false>, 60)) == 0);
}

TEST_CASE("a trim takes the block that a trim before it came too early for") {
    if (!on_page_heap()) return;
    trim(Mode::All);
    const ProbeGuard guard;
    Sleeper sleeper;
    StoppedTrim first;
    // The first trim has emptied the inbox already.
    sleeper.free_remote();
    std::thread second([] { trim(Mode::All); });
    CHECK(wait_for(g_awaits_trim));
    first.finish();
    second.join();
    CHECK(trimmed() == 0);
}

TEST_CASE("a trim does not wait for the next trim of the same heap") {
    if (!on_page_heap()) return;
    trim(Mode::All);
    const ProbeGuard guard;
    Sleeper sleeper;
    dstd::Optional<StoppedTrim> first;
    first.emplace();
    std::atomic<bool> is_done{false};
    g_can_await.store(false);
    std::thread waiter([&] {
        trim(Mode::All);
        is_done.store(true);
    });
    CHECK(wait_for(g_awaits_trim));
    first->finish();
    // For the second one, as the first takes what comes before it ends.
    sleeper.free_remote();
    StoppedTrim second;
    g_can_await.store(true);
    CHECK(wait_for(is_done));
    second.finish();
    waiter.join();
}

TEST_CASE("a child of a fork uses the lent heaps of its parent") {
    if (!on_page_heap()) return;
    trim(Mode::All);
    Sleeper sleeper;
    const int status = memory_test::run_in_child(
        [] {
            const std::size_t heaps = page_heap_count();
            if (page_lent_heaps() != 0) ::_exit(2);
            if (trimmed() < IDLE_RUN) ::_exit(3);
            std::thread([] { deallocate(allocate(IDLE_RUN, 16)); }).join();
            ::_exit(page_heap_count() == heaps ? 0 : 4);
        },
        60);
    CHECK(exit_code(status) == 0);
}

// In a child of a fork that met one lent heap in the middle of its trim: that
// heap serves no thread, and no trim waits for it.
void use_heaps_in_child() {
    trim(Mode::All);
    if (g_awaits_trim.load()) ::_exit(5);
    deallocate(allocate(64, 16));
    const std::size_t heaps = page_heap_count();
    std::atomic<bool> can_end{false};
    std::vector<std::thread> holders;
    // Every heap but this thread's and the lost one.
    for (std::size_t i = 2; i <= heaps; ++i) {
        if (page_heap_count() != heaps) ::_exit(7);
        std::atomic<bool> has_heap{false};
        holders.emplace_back([&] {
            deallocate(allocate(IDLE_RUN, 16));
            has_heap.store(true);
            static_cast<void>(wait_for(can_end));
        });
        if (!wait_for(has_heap)) ::_exit(8);
    }
    if (page_heap_count() != heaps + 1) ::_exit(9);
    can_end.store(true);
    for (std::thread& holder : holders) holder.join();
}

// Ends a child whose own child ended with @p status: 0 for 0, else 20 more than
// the code of that one, which is then none of this child's.
[[noreturn]] void exit_as(int status) {
    const int code = exit_code(status);
    ::_exit(code == 0 ? 0 : 20 + code);
}

TEST_CASE("a fork in the middle of a trim leaves the child nothing to await") {
    if (!on_page_heap()) return;
    trim(Mode::All);
    const ProbeGuard guard;
    Sleeper sleeper;
    StoppedTrim trimmer;
    const auto child = [] {
        use_heaps_in_child();
        exit_as(memory_test::run_in_child(use_heaps_in_child, 30));
    };
    CHECK(exit_code(memory_test::run_in_child(child, 60)) == 0);
    // The owner wants the heap back now.
    sleeper.wake();
    CHECK(wait_for(g_is_wanted));
    CHECK(exit_code(memory_test::run_in_child(child, 60)) == 0);
}

TEST_CASE("the thread that trims a lent heap can fork") {
    if (!on_page_heap()) return;
    const int status = memory_test::run_in_child(
        [] {
            trim(Mode::All);
            set_cap_probe(probe);
            Sleeper sleeper;
            t_forks = true;
            trim(Mode::All);
            if (g_forked == 0) {
                use_heaps_in_child();
                ::_exit(0);
            }
            int child = -1;
            if (::waitpid(g_forked, &child, 0) != g_forked) ::_exit(3);
            exit_as(child);
        },
        60);
    CHECK(exit_code(status) == 0);
}

#endif

}  // namespace
