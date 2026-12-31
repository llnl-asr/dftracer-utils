// SPDX-License-Identifier: MIT
// A request that the hard cap refuses takes the idle pages of a sleeping
// worker or driver at once, without waiting for that thread to wake.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/io/io_backend.h>
#ifdef DFTRACER_UTILS_HAVE_IO_URING
#include <dftracer/utils/runtime/io/io_uring_backend.h>
#endif
#include <dftracer/utils/runtime/io/ops.h>
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <runtime/cap_wait.h>
#include <task_result.h>
#include <unix_process.h>
#ifdef _WIN32
#include <sockets.h>
#else
#include <dftracer/utils/dstd/scoped_fd.h>
#endif

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <thread>

using namespace dftracer::utils;
using cap_wait::Blocks;
using cap_wait::MIB;
using memory::detail::CapProbe;

namespace {

std::atomic<int> g_waits{0};

void count_waits(CapProbe point) noexcept {
    if (point == CapProbe::RoomWait) g_waits.fetch_add(1);
}

// Leaves 30 MiB of idle pages in the heap of the calling thread.
void leave_idle_pages(Blocks& live) {
    Blocks idle;
    cap_wait::fill_spans(idle, live);
}

// Asks for more than the hard cap leaves beside the idle pages of the sleeping
// thread. True when the request never waited for that thread.
bool takes_room_at_once() {
    memory::detail::set_fallible_reserve_max(0);
    g_waits.store(0);
    memory::detail::set_cap_probe(count_waits);
    memory::detail::set_hard_cap(memory::detail::backed_total() + 2 * MIB);
    Blocks asked;
    asked.add(1, 20 * MIB);
    memory::detail::set_cap_probe(nullptr);
    memory::configure(memory::Config{});
    memory::detail::set_fallible_reserve_max(64 * MIB);
    return g_waits.load() == 0;
}

// An earlier case can leave idle pages that would make room for this one.
struct NoIdlePages {
    NoIdlePages() { memory::detail::trim(memory::detail::Mode::All); }
};

bool one_heap_is_lent() {
    return cap_wait::until(
        [] { return memory::detail::page_lent_heaps() == 1; });
}

coro::CoroTask<void> fill(Blocks* live) {
    leave_idle_pages(*live);
    co_return;
}

TEST_CASE_FIXTURE(NoIdlePages, "a parked worker lends its idle pages") {
    REQUIRE(memory::config().backend == memory::Backend::PageHeap);
    Runtime rt(1);
    Blocks live;
    dftu_utils_test::ok(rt.submit(fill(&live)).wait());
    CHECK(one_heap_is_lent());
    CHECK(takes_room_at_once());
}

TEST_CASE_FIXTURE(NoIdlePages,
                  "a worker that waits for a permit lends its idle pages") {
    Runtime rt(1);
    Blocks live;
    std::atomic<bool> busy{false};
    std::atomic<bool> stop{false};
    // Handed off while it blocks, so its permit goes to the busy task.
    const auto blocks = [&]() -> coro::CoroTask<void> {
        leave_idle_pages(live);
        const coro::BlockingRegion region;
        while (!busy.load()) std::this_thread::yield();
        co_return;
    };
    const auto spins = [&]() -> coro::CoroTask<void> {
        busy.store(true);
        while (!stop.load()) std::this_thread::yield();
        co_return;
    };
    auto first = rt.submit(blocks());
    auto second = rt.submit(spins());
    dftu_utils_test::ok(first.wait());
    CHECK(one_heap_is_lent());
    CHECK(takes_room_at_once());
    stop.store(true);
    dftu_utils_test::ok(second.wait());
}

TEST_CASE_FIXTURE(NoIdlePages, "a parked driver lends its idle pages") {
    Blocks live;
    std::atomic<bool> done{false};
    dstd::Thread driver([&] {
        leave_idle_pages(live);
        const auto ready = [](void* flag) {
            return static_cast<const std::atomic<bool>*>(flag)->load();
        };
        while (!done.load())
            coro::park_driver(ready, &done, std::chrono::seconds(30));
    });
    CHECK(one_heap_is_lent());
    CHECK(takes_room_at_once());
    done.store(true);
    coro::notify_task_finished();
    driver.join();
}

#ifdef _WIN32
/// Two sockets, because a read of a pipe holds a thread of the pool.
struct Ends {
    dftu_utils_test::SocketPair pair;
    dstd::ScopedSocket read = std::move(pair.server);
    dstd::ScopedSocket write = std::move(pair.client);

    static bool send_byte(const dstd::ScopedSocket& to) {
        return dftu_utils_test::send_text(to.get(), "x");
    }
};
#else
struct Ends {
    dstd::ScopedFd read;
    dstd::ScopedFd write;

    Ends() {
        int fds[2];
        REQUIRE(::pipe(fds) == 0);
        read.reset(fds[0]);
        write.reset(fds[1]);
    }
    static bool send_byte(const dstd::ScopedFd& to) {
        return ::write(to.get(), "x", 1) == 1;
    }
};
#endif

/// One worker of @p config sleeps while its read of an empty pipe is pending.
/// @p read starts that read.
template <class Read>
void check_park_beside_read(const ExecutorConfig& config, Read read) {
    Blocks live;
    char byte = 0;
    std::atomic<bool> started{false};
    Ends ends;
    Runtime rt(config);
    // Closed before the runtime ends, which waits for the read.
    const auto write_end = std::move(ends.write);
    const auto reads = [&]() -> coro::CoroTask<ssize_t> {
        leave_idle_pages(live);
        started.store(true);
        co_return co_await read(ends.read.get(), &byte);
    };
    auto result = rt.submit(reads());
    // Before that, the worker lends in the park that the task ends.
    REQUIRE(cap_wait::until([&] { return started.load(); }));
    CHECK(one_heap_is_lent());
    CHECK(takes_room_at_once());
    REQUIRE(Ends::send_byte(write_end));
    CHECK(dftu_utils_test::ok(result.get()) == 1);
}

TEST_CASE_FIXTURE(
    NoIdlePages, "a worker parked beside a pending read lends its idle pages") {
    check_park_beside_read(ExecutorConfig{.thread_count = 1},
#ifdef _WIN32
                           [](dstd::NativeSocket from, char* byte) {
                               return runtime::io::recv(
                                   from, byte, 1,
                                   runtime::io::MessageFlags::None);
                           });
#else
        [](int fd, char* byte) { return runtime::io::read(fd, byte, 1); });
#endif
}

#ifdef DFTRACER_UTILS_HAVE_IO_URING
void check_park_in_ring(unsigned masked_features) {
    if (!runtime::io::IoUringBackend().probe()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    const auto make =
        [](void* masked) -> dstd::UniquePtr<runtime::io::IoBackend> {
        return dstd::make_unique<runtime::io::IoUringBackend>(
            4, runtime::io::IoPoolOptions{}, *static_cast<unsigned*>(masked));
    };
    // A pread goes to the worker's own ring, and offset -1 suits a pipe.
    check_park_beside_read(
        ExecutorConfig{.thread_count = 1,
                       .io_backend_factory = make,
                       .io_backend_context = &masked_features},
        [](int fd, char* byte) {
            return runtime::io::pread(fd, byte, 1, ~std::uint64_t{0});
        });
}

TEST_CASE_FIXTURE(NoIdlePages,
                  "a worker that sleeps in its own ring lends its idle pages") {
    check_park_in_ring(0);
}

TEST_CASE_FIXTURE(
    NoIdlePages,
    "a worker that sleeps in a ring with no timed enter lends too") {
    check_park_in_ring(IORING_FEAT_EXT_ARG);
}
#endif

// Its park allocates and frees, so the heap must not be lent around it.
class AllocatingBackend final : public runtime::io::IoBackend {
   public:
    explicit AllocatingBackend(std::atomic<int>& parks) : parks_(parks) {}
    dstd::Result<void> start() override { return {}; }
    void stop() override {}
    void submit(runtime::io::IoOp& op) override {
        op.result = runtime::io::run_blocking(op);
        op.complete(op);
    }
    int flush() override { return 0; }
    std::size_t poll(int) override { return 0; }
    void* prepare_park() override { return this; }
    void park(void*, std::int64_t) override {
        Blocks blocks;
        blocks.add(8, 100 * cap_wait::KIB);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        parks_.fetch_add(1);
    }
    dstd::String name() const override { return "allocating"; }

   private:
    std::atomic<int>& parks_;
};

TEST_CASE("the park of a backend that the caller gave lends nothing") {
    std::atomic<int> parks{0};
    const auto make =
        [](void* count) -> dstd::UniquePtr<runtime::io::IoBackend> {
        return dstd::make_unique<AllocatingBackend>(
            *static_cast<std::atomic<int>*>(count));
    };
    Runtime rt(ExecutorConfig{.thread_count = 2,
                              .io_backend_factory = make,
                              .io_backend_context = &parks});
    CHECK(cap_wait::until([&] {
        memory::detail::trim(memory::detail::Mode::All);
        return parks.load() >= 20;
    }));
}

coro::CoroTask<void> churn(std::atomic<int>* done) {
    {
        Blocks blocks;
        blocks.add(4, 100 * cap_wait::KIB);
        blocks.add(16, 200);
    }
    done->fetch_add(1);
    co_return;
}

TEST_CASE("workers park, wake and end while other threads trim") {
    constexpr int ROUNDS = 20;
    constexpr int BURSTS = 20;
    constexpr int TASKS = 16;
    std::atomic<bool> stop{false};
    dstd::Vector<dstd::Thread> trimmers;
    for (int i = 0; i < 4; ++i)
        trimmers.emplace_back([&] {
            while (!stop.load())
                memory::detail::trim(memory::detail::Mode::All);
        });
    std::atomic<int> done{0};
    for (int round = 0; round < ROUNDS; ++round) {
        Runtime rt(8);
        for (int burst = 0; burst < BURSTS; ++burst) {
            for (int i = 0; i < TASKS; ++i) rt.submit(churn(&done));
            rt.wait_all();
        }
    }
    stop.store(true);
    for (dstd::Thread& trimmer : trimmers) trimmer.join();
    CHECK(done.load() == ROUNDS * BURSTS * TASKS);
}

}  // namespace
