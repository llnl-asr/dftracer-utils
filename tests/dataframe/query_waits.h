// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_QUERY_WAITS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_QUERY_WAITS_H

// Queries that hold memory and wait for more, with no plan behind them.

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/query_run.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <runtime/cap_wait.h>
#include <task_result.h>
#include <testing_runtime.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <utility>

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES

namespace dftracer::utils::dataframe::query_waits {

inline constexpr int SCALE = dftu_utils_test::SLOW_BUILD ? 5 : 1;

/// Every part takes `part`, so a test of a choice ends soon.
inline WaitTimes times_of(int part) {
    using Span = WaitTimes::Span;
    return {Span(part * SCALE), Span(100 * SCALE), Span(50 * SCALE),
            Span(5000 * SCALE)};
}

/// For a wait that must end by an event, also one of a slow child process.
inline constexpr WaitTimes::Span LONG_WAIT{120'000 * SCALE};
inline constexpr WaitTimes LONG_TIMES{LONG_WAIT, WaitTimes::Span(1000),
                                      WaitTimes::Span(50), LONG_WAIT};

/// What the hard cap leaves free now.
inline std::size_t free_room() {
    return memory::detail::PoolAccess::free_room(
        memory::detail::AdmitMode::PastBudget);
}

/// Takes the room under the hard cap for `pool`, but about `room` bytes.
inline memory::Reservation take_all_but(memory::Pool& pool, std::size_t room) {
    memory::detail::trim(memory::detail::Mode::All);
    memory::Reservation all;
    for (std::size_t size = free_room(); !all && size > room;
         size -= 32 * cap_wait::KIB)
        all =
            memory::detail::PoolAccess::reserve_past_budget(pool, size - room);
    return all;
}

/// A query with `bytes` of memory, and how its wait for more ended.
struct Query {
    explicit Query(std::size_t bytes)
        : Query(QueryRun::join_or_open(), bytes) {}
    Query(QueryRun::Part of, std::size_t bytes) : part(std::move(of)) {
        REQUIRE(part);
        held = memory::detail::PoolAccess::reserve_past_budget(part->pool(),
                                                               bytes);
        REQUIRE(held);
    }
    // Its memory goes before it leaves the list.
    void end() {
        held.release();
        got.release();
        part.leave();
    }
    bool is_error(dstd::StringView text) const {
        return part->is_stopped() &&
               dstd::StringView(part->stop_error().c_str()).find(text) !=
                   dstd::StringView::npos;
    }

    QueryRun::Part part;
    memory::Reservation held;
    memory::Reservation got;
    WaitEnd how{};
    bool keeps_when_stopped = false;
};

inline coro::CoroTask<void> wait_in(Query* q, std::size_t bytes,
                                    WaitTimes times) {
    auto waiting = q->part->wait(q->part->pool(), q->got, bytes, bytes, times);
    q->how = co_await std::move(waiting);
    if (q->how == WaitEnd::Stopped && !q->keeps_when_stopped) q->held.release();
}

inline void finish(TaskHandle& task) { dftu_utils_test::ok(task.get()); }

/// A plan has to come as far as its wait, which takes long in a slow build with
/// many threads.
inline constexpr std::chrono::seconds MOST_WAIT{30 * SCALE};

inline bool are_asking(std::size_t count) {
    return cap_wait::until([&] { return asker_count() == count; }, MOST_WAIT);
}

/// The times of the waits of plans, until the end of it.
struct Times {
    explicit Times(WaitTimes times) { set_wait_times(times); }
    ~Times() { set_wait_times({}); }
    Times(const Times&) = delete;
    Times& operator=(const Times&) = delete;
};

inline bool has_begun(std::size_t before) {
    return cap_wait::until([&] { return wait_count() > before; }, MOST_WAIT);
}

/// One row with a list whose copy takes `bytes`: half of values and half of
/// their places. A sort of it asks for twice that, and for three times that
/// with the write of a run.
inline LazyFrame wide_row(std::size_t bytes) {
    const auto wide =
        static_cast<std::int32_t>(bytes / 2 / sizeof(std::int64_t));
    const std::int64_t key = 1;
    const std::int32_t offsets[] = {0, wide};
    const dstd::Vector<std::int64_t> items(static_cast<std::size_t>(wide));
    DataFrame frame;
    frame.names = {dstd::SharedString{"k"}, dstd::SharedString{"v"}};
    frame.columns.push_back(Series::flat_i64(&key, 1));
    frame.columns.push_back(
        Series::list(offsets, Series::flat_i64(items.data(), wide)));
    return frame.lazy();
}

/// It asks for 32 MiB, and for 48 with the write of a run.
inline LazyFrame wide_sort() {
    return wide_row(16 * cap_wait::MIB)
        .memory_budget(256 * cap_wait::MIB)
        .sort_by("k");
}

}  // namespace dftracer::utils::dataframe::query_waits

#endif

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_QUERY_WAITS_H
