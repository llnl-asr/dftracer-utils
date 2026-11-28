// SPDX-License-Identifier: MIT
// Benchmark: the coroutine runtime primitives on a 4 thread executor.
//
// Every case runs one top-level coroutine on a ThreadPoolExecutor. The clock
// starts and stops inside that coroutine, so executor start-up and the final
// wait are not timed. The result of a rep is wall time divided by operations.
//
// Cases (one op is named per case):
//   semaphore_uncontended  one coroutine, acquire(1)+release(1) on a semaphore
//                          that never runs out. One op is one pair.
//   semaphore_contended    2x threads coroutines loop acquire(1)+release(1) on
//                          a semaphore of threads/2 permits, so most acquires
//                          queue. One op is one pair, over all coroutines.
//   mutex_uncontended      one coroutine, lock+unlock. One op is one pair.
//   mutex_contended        2x threads coroutines increment one counter under
//                          the lock. One op is one increment.
//   when_all_ready         when_all over K children that are already done. One
//                          op is one when_all (K children).
//   when_all_yield         when_all over K children that each yield once. One
//                          op is one when_all (K children).
//   when_any_ready         when_any over K children that are all ready. One op
//                          is one when_any (K children).
//   when_any_loser_yield   when_any over K children: child 0 is ready, the
//                          others complete after one yield. A loser is
//                          cancelled and awaited, so this also pays for the
//                          cancelled losers, which code that lets a loser run
//                          on does not. One op is one when_any (K children).
//   parallel_for_small     parallel_for over 64 items in 4 chunks, one after
//                          the other in one coroutine. One op is one call.
//   read_loop              pread of a 4 KiB block of a regular file, one after
//                          the other in one coroutine. One op is one read.
//
//   coro_bench                       (all cases, 5 reps, table)
//   coro_bench --reps R              (R reps per case)
//   coro_bench --case NAME           (one case)
//   coro_bench --format csv|table    (output shape)
//   coro_bench --record FILE         (write the per-case counts as JSON)
//   coro_bench --check FILE          (fail when a case retires more than 2%
//                                     more instructions per op, makes any
//                                     more allocations per op or holds more
//                                     than 5% more peak heap than the
//                                     record; wall time is only printed)
//   coro_bench --smoke               (about 2% of the sizes, 1 rep, and every
//                                     result must be positive and correct)

#define DFTRACER_UTILS_BENCH_COUNT_NEW
#include <bench_cases.h>
#include <bench_counters.h>
#include <bench_record.h>
#include <bench_stats.h>
#include <dftracer/utils/coro/async_mutex.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/parallel.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/coro/when_any.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/io.h>
#include <dftracer/utils/runtime/runtime.h>
#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iterator>

namespace {

using namespace dftracer::utils;

using dftu::bench::CHECK_INSTR_PCT;
using dftu::bench::Clock;
using dftu::bench::Stats;
using dftu::bench::summarize;

constexpr std::size_t THREADS = 4;
constexpr std::size_t KIB = 1024;
constexpr std::size_t READ_BLOCK = 4 * KIB;
constexpr std::size_t READ_FILE_BLOCKS = 16;
constexpr std::size_t FANOUT = 8;

struct Result {
    double total_ns = 0;
    std::uint64_t instructions = 0;
    std::uint64_t allocations = 0;
    std::uint64_t peak_heap = 0;
    bool correct = true;
};

// The counts cover the timed part of a case, all threads of the process.
struct Meter {
    Clock::time_point time;
    std::uint64_t instructions;
    std::uint64_t allocations;
};

Meter begin_meter() {
    return {dstd::steady_now(), dftu::bench::instructions_retired(),
            dftu::bench::allocations()};
}

void finish_meter(const Meter &start, Result &r) {
    std::uint64_t instructions = dftu::bench::instructions_retired();
    std::uint64_t allocations = dftu::bench::allocations();
    r.total_ns = dftu::bench::elapsed_ns(start.time, dstd::steady_now());
    r.instructions = instructions - start.instructions;
    r.allocations = allocations - start.allocations;
    r.peak_heap = dftu::bench::peak_heap_bytes();
}

void require_ran(const dstd::Result<void> &ran) {
    if (ran.has_value()) return;
    std::fprintf(stderr, "coro_bench: %s\n", ran.error().format().c_str());
    std::exit(1);
}

// Runs `body` as the only top-level coroutine and returns what it stored.
template <class Body>
Result run_on_executor(Body body) {
    Runtime rt(ExecutorConfig{.thread_count = THREADS}, false);
    Result result;
    require_ran(rt.block_on(body(result)));
    return result;
}

coro::CoroTask<void> semaphore_worker(coro::AsyncSemaphore &sem,
                                      std::size_t iters) {
    for (std::size_t i = 0; i < iters; ++i) {
        co_await sem.acquire(1);
        sem.release(1);
    }
}

Result semaphore_uncontended(std::size_t n) {
    return run_on_executor([n](Result &r) -> coro::CoroTask<void> {
        coro::AsyncSemaphore sem(1 << 20);
        Meter start = begin_meter();
        co_await semaphore_worker(sem, n);
        finish_meter(start, r);
    });
}

Result semaphore_contended(std::size_t n) {
    return run_on_executor([n](Result &r) -> coro::CoroTask<void> {
        constexpr std::size_t workers = 2 * THREADS;
        coro::AsyncSemaphore sem(THREADS / 2);
        dstd::Vector<coro::CoroTask<void>> tasks;
        for (std::size_t i = 0; i < workers; ++i) {
            tasks.push_back(semaphore_worker(sem, n / workers));
        }
        Meter start = begin_meter();
        co_await coro::when_all(std::move(tasks));
        finish_meter(start, r);
    });
}

coro::CoroTask<void> mutex_worker(coro::AsyncMutex &mutex,
                                  std::uint64_t &counter, std::size_t iters) {
    for (std::size_t i = 0; i < iters; ++i) {
        co_await mutex.lock();
        ++counter;
        mutex.unlock();
    }
}

Result mutex_uncontended(std::size_t n) {
    return run_on_executor([n](Result &r) -> coro::CoroTask<void> {
        coro::AsyncMutex mutex;
        std::uint64_t counter = 0;
        Meter start = begin_meter();
        co_await mutex_worker(mutex, counter, n);
        finish_meter(start, r);
        r.correct = counter == n;
    });
}

Result mutex_contended(std::size_t n) {
    return run_on_executor([n](Result &r) -> coro::CoroTask<void> {
        constexpr std::size_t workers = 2 * THREADS;
        coro::AsyncMutex mutex;
        std::uint64_t counter = 0;
        dstd::Vector<coro::CoroTask<void>> tasks;
        for (std::size_t i = 0; i < workers; ++i) {
            tasks.push_back(mutex_worker(mutex, counter, n / workers));
        }
        Meter start = begin_meter();
        co_await coro::when_all(std::move(tasks));
        finish_meter(start, r);
        r.correct = counter == (n / workers) * workers;
    });
}

coro::CoroTask<int> ready_child(int value) { co_return value; }

coro::CoroTask<int> yield_child(int value) {
    co_await coro::yield();
    co_return value;
}

// What child k of a fan-out does.
coro::CoroTask<int> ready_one(std::size_t) { return ready_child(1); }

coro::CoroTask<int> yield_one(std::size_t) { return yield_child(1); }

coro::CoroTask<int> ready_index(std::size_t k) {
    return ready_child(static_cast<int>(k));
}

// Child 0 is ready, the others yield once.
coro::CoroTask<int> ready_then_yield(std::size_t k) {
    return k == 0 ? ready_child(0) : yield_child(static_cast<int>(k));
}

template <auto Child>
dstd::Vector<coro::CoroTask<int>> fan_out_children() {
    dstd::Vector<coro::CoroTask<int>> children;
    children.reserve(FANOUT);
    for (std::size_t k = 0; k < FANOUT; ++k) children.push_back(Child(k));
    return children;
}

// Every op runs one when_all, or one when_any when `ANY`, over the children.
template <bool ANY, auto Child>
Result fan_out_case(std::size_t n) {
    return run_on_executor([n](Result &r) -> coro::CoroTask<void> {
        std::size_t seen = 0;
        Meter start = begin_meter();
        for (std::size_t i = 0; i < n; ++i) {
            auto children = fan_out_children<Child>();
            if constexpr (ANY) {
                auto winner = co_await coro::when_any(std::move(children));
                if (winner.index < FANOUT) ++seen;
            } else {
                auto values = co_await coro::when_all(std::move(children));
                for (int v : values) seen += static_cast<std::size_t>(v);
            }
        }
        finish_meter(start, r);
        r.correct = seen == (ANY ? n : n * FANOUT);
    });
}

Result parallel_for_small(std::size_t n) {
    return run_on_executor([n](Result &r) -> coro::CoroTask<void> {
        std::atomic<std::int64_t> sum{0};
        Meter start = begin_meter();
        for (std::size_t i = 0; i < n; ++i) {
            const coro::ParallelForOptions options{.grain = 16,
                                                   .max_in_flight = 4};
            co_await coro::parallel_for(
                64,
                [&sum](std::int64_t begin, std::int64_t end) {
                    sum.fetch_add(end - begin, std::memory_order_relaxed);
                },
                options);
        }
        finish_meter(start, r);
        r.correct = sum.load() == static_cast<std::int64_t>(n) * 64;
    });
}

Result read_loop(std::size_t n) {
    char path[] = "/tmp/dftracer_coro_bench_XXXXXX";
    int fd = ::mkstemp(path);
    if (fd < 0) std::abort();
    ::unlink(path);
    dstd::String block(READ_BLOCK * READ_FILE_BLOCKS, 'x');
    if (::write(fd, block.data(), block.size()) !=
        static_cast<ssize_t>(block.size())) {
        std::abort();
    }
    Result result = run_on_executor([n, fd](Result &r) -> coro::CoroTask<void> {
        dstd::Vector<char> buf(READ_BLOCK);
        std::size_t good = 0;
        Meter start = begin_meter();
        for (std::size_t i = 0; i < n; ++i) {
            auto offset = (i % READ_FILE_BLOCKS) * READ_BLOCK;
            ssize_t got =
                co_await runtime::io::pread(fd, buf.data(), READ_BLOCK, offset);
            if (got == static_cast<ssize_t>(READ_BLOCK)) ++good;
        }
        finish_meter(start, r);
        r.correct = good == n;
    });
    ::close(fd);
    return result;
}

using Case = dftu::bench::OpsCase<Result>;

std::size_t per_worker(std::size_t n) {
    constexpr std::size_t workers = 2 * THREADS;
    return (n / workers) * workers;
}

dstd::Vector<Case> make_cases() {
    using dftu::bench::exact_ops;
    static constexpr Case CASES[] = {
        {"semaphore_uncontended", 25000000, semaphore_uncontended, exact_ops},
        {"semaphore_contended", 25000000, semaphore_contended, per_worker},
        {"mutex_uncontended", 50000000, mutex_uncontended, exact_ops},
        {"mutex_contended", 50000000, mutex_contended, per_worker},
        {"when_all_ready", 1000000, fan_out_case<false, ready_one>, exact_ops},
        {"when_all_yield", 200000, fan_out_case<false, yield_one>, exact_ops},
        {"when_any_ready", 1000000, fan_out_case<true, ready_index>, exact_ops},
        {"when_any_loser_yield", 4000, fan_out_case<true, ready_then_yield>,
         exact_ops},
        {"parallel_for_small", 200000, parallel_for_small, exact_ops},
        {"read_loop", 40000, read_loop, exact_ops},
    };
    return dstd::Vector<Case>(std::begin(CASES), std::end(CASES));
}

// A case passes --check when dftu::bench::counts_worse finds nothing: its
// instructions per op grow by at most max(CHECK_INSTR_PCT, the spread of the
// record), its allocations per op by at most CHECK_ALLOC_SLACK (the few blocks
// that a contended run takes depend on timing, a block per op or per rep is far
// above it) and its peak resident set by at most CHECK_MEMORY_PCT. Wall time is
// printed and never checked.
// read_loop takes an I/O request from the page heap on every read, which costs
// more instructions per op than the object pool it replaced; this allowance
// stays until the heap's small-allocation path is cheaper.
constexpr double READ_LOOP_INSTR_PCT = 3.0;

struct Recorded {
    dstd::String name;
    double ns = 0.0;
    double instr = 0.0;
    double allocs = 0.0;
    double peak = 0.0;
    double instr_spread_pct = 0.0;

    static void print(std::FILE *f, const Recorded &r) {
        std::fprintf(f,
                     "\"instr_per_op\": %.3f, \"allocs_per_op\": "
                     "%.4f, \"peak_heap_bytes\": %.0f, \"instr_spread_pct\": "
                     "%.3f, \"ns_per_op\": %.3f",
                     r.instr, r.allocs, r.peak, r.instr_spread_pct, r.ns);
    }

    static bool parse(dstd::CStringView line, char (&name)[128], Recorded &r) {
        return std::sscanf(line.c_str(),
                           " \"%127[^\"]\": {\"instr_per_op\": %lf, "
                           "\"allocs_per_op\": %lf, \"peak_heap_bytes\": %lf, "
                           "\"instr_spread_pct\": %lf, \"ns_per_op\": %lf",
                           name, &r.instr, &r.allocs, &r.peak,
                           &r.instr_spread_pct, &r.ns) == 6;
    }

    static bool is_worse(const Recorded &n, const Recorded &b) {
        const double floor =
            n.name == "read_loop"
                ? std::max(CHECK_INSTR_PCT, READ_LOOP_INSTR_PCT)
                : CHECK_INSTR_PCT;
        return dftu::bench::counts_worse(
            {24, 10, 7, "peak"}, n.name, {n.instr, n.allocs, n.peak},
            {b.instr, b.allocs, b.peak}, b.instr_spread_pct, floor);
    }
};

// The reps of one case.
struct Reps {
    dstd::Vector<double> per_op;
    dstd::Vector<double> instr_per_op;
    dstd::Vector<double> allocs_per_op;
    double peak = 0.0;

    void add(const Result &r, double ops) {
        per_op.push_back(r.total_ns / ops);
        instr_per_op.push_back(static_cast<double>(r.instructions) / ops);
        allocs_per_op.push_back(static_cast<double>(r.allocations) / ops);
        peak = std::max(peak, static_cast<double>(r.peak_heap));
    }
};

int run(dstd::Span<const Case> cases, const dftu::bench::CaseArgs &args) {
    dstd::Vector<Recorded> rows;
    if (args.csv) {
        std::printf(
            "name,median_ns_per_op,min,max,spread_pct,instr_per_op,"
            "instr_spread_pct,allocs_per_op,peak_heap_bytes\n");
    } else {
        std::printf(
            "coro_bench threads=%zu reps=%d%s instructions=%s\n", THREADS,
            args.reps, args.smoke ? " smoke" : "",
            dftu::bench::instructions_available() ? "yes" : "unavailable");
        std::printf(
            "| case | median ns/op | min | max | spread %% | instr/op | instr "
            "spread %% | allocs/op | peak heap bytes |\n"
            "|---|---|---|---|---|---|---|---|---|\n");
    }
    const int failures = dftu::bench::run_cases<Reps>(
        cases, args, [&](const Case &c, const Reps &reps) {
            Stats s = summarize(reps.per_op);
            Stats si = summarize(reps.instr_per_op);
            Stats sa = summarize(reps.allocs_per_op);
            const double peak = reps.peak;
            rows.push_back(
                {c.name, s.median, si.median, sa.median, peak, si.spread_pct});
            if (args.csv) {
                std::printf("%s,%.1f,%.1f,%.1f,%.1f,%.1f,%.2f,%.4f,%.0f\n",
                            c.name, s.median, s.min, s.max, s.spread_pct,
                            si.median, si.spread_pct, sa.median, peak);
            } else {
                std::printf(
                    "| %s | %.1f | %.1f | %.1f | %.1f | %.1f | %.2f | %.4f "
                    "| %.0f |\n",
                    c.name, s.median, s.min, s.max, s.spread_pct, si.median,
                    si.spread_pct, sa.median, peak);
            }
        });
    return dftu::bench::finish_record<Recorded>(failures == 0 ? 0 : 1,
                                                args.record, args.check, rows);
}

}  // namespace

int main(int argc, char **argv) {
    dftu::bench::init_counters();
    return dftu::bench::case_main(argc, argv, "coro_bench", make_cases(), run);
}
