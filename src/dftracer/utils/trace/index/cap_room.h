// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_CAP_ROOM_H
#define DFTRACER_UTILS_TRACE_INDEX_CAP_ROOM_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/reserve_async.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/buffer_room.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/trace/index/file_charge.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

namespace dftracer::utils::trace::index {

/// A step of a build or of a read asks for no less: a hard limit keeps some
/// memory back for what is small.
inline constexpr std::size_t UNASKED_BYTES = std::size_t{64} << 10;

#if DFTRACER_UTILS_TEST_PROBES
/// When not 0, how long an ask waits for the hard limit. For tests.
inline std::atomic<std::int64_t> g_cap_wait_ms{0};
/// Asks for room under the hard limit, and those refused as if no room came:
/// from g_cap_refuse_from on, and before g_cap_refuse_to. For tests.
inline std::atomic<std::uint64_t> g_cap_asks{0};
inline std::atomic<std::uint64_t> g_cap_refuse_from{
    std::numeric_limits<std::uint64_t>::max()};
inline std::atomic<std::uint64_t> g_cap_refuse_to{
    std::numeric_limits<std::uint64_t>::max()};

inline bool refuse_ask() noexcept {
    const std::uint64_t ask = g_cap_asks.fetch_add(1);
    return ask >= g_cap_refuse_from.load() && ask < g_cap_refuse_to.load();
}
#endif

/// How long a step waits for room under the hard limit.
inline std::chrono::milliseconds cap_wait() noexcept {
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::int64_t ms = g_cap_wait_ms.load())
        return std::chrono::milliseconds(ms);
#endif
    return std::chrono::milliseconds(
        common::constants::file_admission::CAP_WAIT_MS);
}

/// Waits up to @p wait until the hard limit has room for @p bytes, or gives
/// OutOfMemory. The budget refuses nothing. The holder of the memory can be the
/// task that waits for this build, so the wait has an end. Stops the task when
/// the executor shuts down first.
inline coro::CoroTask<dstd::Result<memory::Reservation>> wait_for_cap(
    memory::Pool& pool, std::size_t bytes, std::chrono::milliseconds wait,
    dstd::StringView step) {
    auto waiting = coro::reserve_async(pool, bytes, dstd::steady_now() + wait,
                                       memory::detail::AdmitMode::PastBudget);
    auto got = co_await waiting;
    if (got) co_return std::move(*got);
    if (got.error() == memory::Status::Cancelled) co_await coro::stop_here();
    co_return dstd::no_memory(step, bytes);
}

/// dstd::admit() for @p bytes of a step, which skips up to @p unasked bytes.
/// Steps whose memory adds up ask for each byte, with 0.
inline dstd::Result<void> admit_step(memory::Reservation& room,
                                     std::size_t bytes, dstd::StringView step,
                                     std::size_t unasked = UNASKED_BYTES) {
    if (bytes <= unasked || !dstd::has_hard_limit()) return {};
#if DFTRACER_UTILS_TEST_PROBES
    if (refuse_ask()) return dstd::no_memory(step, bytes);
#endif
    return dstd::admit(room, bytes, step);
}

/// admit_step() for what @p bytes gives, in the file that @p meter measures. A
/// refusal reads it again once the ticket of the file is settled.
template <class Bytes>
dstd::Result<void> admit_step(FileCharge* meter, memory::Reservation& room,
                              Bytes bytes, dstd::StringView step,
                              std::size_t unasked = UNASKED_BYTES) {
    if (!dstd::has_hard_limit()) return {};
    auto done = admit_step(room, bytes(), step, unasked);
    if (done || meter == nullptr || !meter->settle_ticket()) return done;
    return admit_step(room, bytes(), step, unasked);
}

/// admit_step() that waits up to cap_wait() for the room.
inline coro::CoroTask<dstd::Result<void>> wait_step(
    memory::Reservation& room, std::size_t bytes, dstd::StringView step,
    std::size_t unasked = UNASKED_BYTES) {
    if (bytes <= unasked) co_return dstd::Result<void>{};
#if DFTRACER_UTILS_TEST_PROBES
    if (refuse_ask()) co_return dstd::no_memory(step, bytes);
#endif
    auto waiting = wait_for_cap(
        memory::detail::current_pool(),
        dstd::bits::add_sat(bytes, bytes / memory::detail::LARGE_BLOCK_STEPS),
        cap_wait(), step);
    auto got = co_await std::move(waiting);
    if (!got) co_return got.error();
    room = std::move(*got);
    co_return dstd::Result<void>{};
}

}  // namespace dftracer::utils::trace::index

#endif  // DFTRACER_UTILS_TRACE_INDEX_CAP_ROOM_H
