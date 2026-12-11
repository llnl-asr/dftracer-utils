// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/io_backend.h>
#include <dftracer/utils/runtime/io/ops.h>
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <thread>

using namespace dftracer::utils;
using namespace std::chrono_literals;

namespace {

// Voluntary only on Linux: a thread that polls gives up the CPU itself, while
// preemptions grow with the load of the machine. macOS counts every switch,
// sleeps too, as involuntary.
std::int64_t context_switches() {
    rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
#ifdef __APPLE__
    return static_cast<std::int64_t>(usage.ru_nivcsw);
#else
    return static_cast<std::int64_t>(usage.ru_nvcsw);
#endif
}

std::chrono::microseconds cpu_time() {
    rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
    auto us = [](const timeval& tv) {
        return static_cast<std::int64_t>(tv.tv_sec) * 1000000 + tv.tv_usec;
    };
    return std::chrono::microseconds(us(usage.ru_utime) + us(usage.ru_stime));
}

// Runs an operation only in flush(), so a poll from another thread never
// starts it.
class FlushOnlyBackend final : public runtime::io::IoBackend {
   public:
    dstd::Result<void> start() override { return {}; }
    void stop() override {}
    void submit(runtime::io::IoOp& op) override {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!cancelled_) {
                held_.push_back(&op);
                return;
            }
        }
        op.result = -ECANCELED;
        op.complete(op);
    }
    int flush() override {
        dstd::Vector<runtime::io::IoOp*> ready;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ready.swap(held_);
            running_ += ready.size();
        }
        for (runtime::io::IoOp* op : ready) {
            op->result = runtime::io::run_blocking(*op);
            op->complete(*op);
            std::lock_guard<std::mutex> lock(mutex_);
            --running_;
        }
        return static_cast<int>(ready.size());
    }
    void cancel_pending() override {
        dstd::Vector<runtime::io::IoOp*> held;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            cancelled_ = true;
            held.swap(held_);
        }
        for (runtime::io::IoOp* op : held) {
            op->result = -ECANCELED;
            op->complete(*op);
        }
    }
    std::size_t poll(int) override { return 0; }
    std::size_t in_flight() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return held_.size() + running_;
    }
    dstd::String name() const override { return "flush only"; }

   private:
    mutable std::mutex mutex_;
    dstd::Vector<runtime::io::IoOp*> held_;
    std::size_t running_ = 0;
    bool cancelled_ = false;
};

dstd::UniquePtr<runtime::io::IoBackend> make_flush_only(void*) {
    return dstd::make_unique<FlushOnlyBackend>();
}

}  // namespace

TEST_SUITE("ExecutorWakeups") {
    TEST_CASE("idle workers between bursts do not poll on the short timer") {
        // With every worker on the backoff ladder a gap costs about 8 switches
        // per worker, and with one poller far fewer. The bound sits
        // between the two.
        constexpr std::size_t THREADS = 32;
        constexpr int BURSTS = 20;
        [[maybe_unused]] constexpr std::int64_t MAX_SWITCHES_PER_GAP = 190;

        Runtime rt(THREADS);
        auto tiny = []() -> coro::CoroTask<void> { co_return; };
        dstd::Vector<TaskHandle> handles;
        handles.reserve(THREADS);

        const auto before = context_switches();
        for (int burst = 0; burst < BURSTS; ++burst) {
            handles.clear();
            for (std::size_t i = 0; i < THREADS; ++i) {
                handles.push_back(rt.submit(tiny(), "Tiny"));
            }
            for (auto& handle : handles) dftu_utils_test::ok(handle.wait());
            std::this_thread::sleep_for(60ms);
        }
        const auto switches = context_switches() - before;
        rt.shutdown();

        MESSAGE("context switches per gap: " << switches / BURSTS);
#if !defined(DFTRACER_UTILS_TSAN_ENABLED) && \
    !defined(DFTRACER_UTILS_VALGRIND_MODE)
        // ThreadSanitizer and Valgrind add switches of their own, so the count
        // says nothing there. The bursts still run for their checks.
        CHECK(switches / BURSTS < MAX_SWITCHES_PER_GAP);
#endif
    }
    TEST_CASE("a worker blocked in get() parks while its task waits") {
        // The task waits on a semaphore that this thread releases after WAIT.
        // A waiter that spins burns about the whole wait of CPU, and one that
        // re-checks every millisecond switches about once per millisecond. The
        // median of the rounds keeps one slow wake-up from deciding the check.
        constexpr std::size_t THREADS = 4;
        constexpr int ROUNDS = 5;
        constexpr auto WAIT = 80ms;
        constexpr auto MAX_CPU = 80ms;
        [[maybe_unused]] constexpr std::int64_t MAX_SWITCHES = 300;
        constexpr auto MAX_MEDIAN_LATENCY = 2ms;

        Runtime rt(THREADS);
        coro::AsyncSemaphore gate(1);
        REQUIRE(gate.try_acquire(1));
        std::atomic<std::int64_t> finished_ns{0};

        auto inner = [&]() -> coro::CoroTask<void> {
            co_await gate.acquire(1);
            gate.release(1);
            REQUIRE(gate.try_acquire(1));
        };
        auto outer = [&]() -> coro::CoroTask<void> {
            dftu_utils_test::ok(inner().get());
            finished_ns.store(dstd::steady_now().time_since_epoch().count(),
                              std::memory_order_release);
            co_return;
        };

        // Let the pool settle on its idle backoff first.
        std::this_thread::sleep_for(100ms);
        const auto before = context_switches();
        const auto cpu_before = cpu_time();
        dstd::Vector<std::chrono::nanoseconds> latencies;
        for (int round = 0; round < ROUNDS; ++round) {
            TaskHandle handle = rt.submit(outer(), "Outer");
            std::this_thread::sleep_for(WAIT);
            const auto released = dstd::steady_now();
            gate.release(1);
            dftu_utils_test::ok(handle.wait());
            latencies.push_back(std::chrono::nanoseconds(finished_ns.load()) -
                                released.time_since_epoch());
        }
        const auto switches = context_switches() - before;
        const auto cpu = cpu_time() - cpu_before;
        rt.shutdown();

        std::sort(latencies.begin(), latencies.end());
        const auto median = latencies[latencies.size() / 2];
        MESSAGE("context switches over the waits: " << switches);
        MESSAGE("cpu over the waits: " << cpu.count() << " us");
        MESSAGE("median get() return after the release: "
                << std::chrono::duration_cast<std::chrono::microseconds>(median)
                       .count()
                << " us");
        CHECK(cpu < MAX_CPU);
#ifndef DFTRACER_UTILS_VALGRIND_MODE
        // Valgrind runs one thread at a time and switches between them on its
        // own, so the count says nothing there.
        CHECK(switches < MAX_SWITCHES);
#endif
        CHECK(median < MAX_MEDIAN_LATENCY);
    }
    TEST_CASE("an I/O op starts without waiting for its worker to idle") {
        // The write is submitted in one slice and a later slice on the same
        // worker blocks until the write lands, so the write must start while
        // that worker is blocked. The backend starts a write only in a flush,
        // so only the flush after each slice can start it.
        constexpr auto DEADLINE = 3s;
        constexpr std::size_t WORKERS = 1;
        const auto path =
            dftu_utils_test::make_unique_test_path("io_flush_per_slice");
        auto file = dstd::File::open(dstd::PathView(path),
                                     {.access = dstd::Access::Write,
                                      .creation = dstd::Creation::AlwaysNew});
        REQUIRE(file);
        const int fd = file->native_handle();
        static const char BYTE = 'x';

        Runtime rt(ExecutorConfig{.thread_count = WORKERS,
                                  .io_backend_factory = &make_flush_only},
                   false);
        REQUIRE(rt.executor()->io_backend().name() == "flush only");
        // A second worker would start the write in its idle flush.
        if (rt.threads() != WORKERS) {
            MESSAGE(
                "skipped: DFTRACER_UTILS_THREADS sets more than one worker");
            dstd::fs::remove(path).discard();
            return;
        }
        bool landed = false;
        // The scheduler may resume this body before the spawned task, so it
        // yields until the write is submitted and only then blocks.
        std::atomic<bool> submitted{false};
        dftu_utils_test::ok(rt.block_on(coro::named(
            "io_flush",
            coro::with_scope([&](coro::Scope& s) -> coro::CoroTask<void> {
                s.spawn([fd, &submitted]() -> coro::CoroTask<void> {
                    submitted.store(true, std::memory_order_release);
                    co_await runtime::io::pwrite(fd, &BYTE, 1, 0);
                });
                const auto until = dstd::steady_now() + DEADLINE;
                while (!submitted.load(std::memory_order_acquire) &&
                       dstd::steady_now() < until)
                    co_await coro::yield();
                struct stat st{};
                while (dstd::steady_now() < until) {
                    if (::stat(path.c_str(), &st) == 0 && st.st_size == 1) {
                        landed = true;
                        break;
                    }
                    std::this_thread::sleep_for(1ms);
                }
                co_return;
            }))));
        rt.shutdown();
        dstd::fs::remove(path).discard();
        CHECK(landed);
    }
}
