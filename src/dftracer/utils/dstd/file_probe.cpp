// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file_probe.h>

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES

#include <atomic>
#include <cerrno>
#include <mutex>

namespace dftracer::utils::dstd::detail {

namespace {
std::atomic<std::int64_t> g_disk_room{-1};

struct FaultPlan {
    /// The calls up to and with the one that takes the fault. The mutex guards
    /// every change of a plan.
    std::atomic<std::uint32_t> left{0};
    FileFault fault = FileFault::None;
    void (*before)() = nullptr;
};
std::mutex g_fault_mutex;
FaultPlan g_fault_plans[static_cast<std::size_t>(FileCall::IoOp) + 1];
std::atomic<bool> g_cuts_writes{false};
std::atomic<std::uint32_t> g_cut_calls{0};
std::atomic<std::uint32_t> g_short_writes{0};
}  // namespace

bool take_disk_room(std::size_t bytes) noexcept {
    const auto need = static_cast<std::int64_t>(bytes);
    std::int64_t room = g_disk_room.load(std::memory_order_relaxed);
    while (room >= 0) {
        if (need > room) {
            errno = ENOSPC;
            return false;
        }
        if (g_disk_room.compare_exchange_weak(room, room - need,
                                              std::memory_order_relaxed))
            break;
    }
    return true;
}

void set_disk_room(std::int64_t bytes) noexcept {
    g_disk_room.store(bytes, std::memory_order_relaxed);
}

void plan_file_fault(FileCall call, FileFault fault, std::uint32_t skip,
                     void (*before)()) noexcept {
    FaultPlan& plan = g_fault_plans[static_cast<std::size_t>(call)];
    const std::lock_guard<std::mutex> lock(g_fault_mutex);
    plan.fault = fault;
    plan.before = before;
    plan.left.store(skip + 1);
}

bool drop_file_fault(FileCall call) noexcept {
    const std::lock_guard<std::mutex> lock(g_fault_mutex);
    return g_fault_plans[static_cast<std::size_t>(call)].left.exchange(0) == 0;
}

std::uint32_t cut_writes(bool is_on) noexcept {
    if (is_on) g_short_writes.store(0);
    g_cuts_writes.store(is_on);
    return g_short_writes.load();
}

FileFault take_file_fault(FileCall call) noexcept {
    FaultPlan& plan = g_fault_plans[static_cast<std::size_t>(call)];
    if (plan.left.load() != 0) {
        std::unique_lock<std::mutex> lock(g_fault_mutex);
        if (plan.left.load() != 0 && plan.left.fetch_sub(1) == 1) {
            const FileFault fault = plan.fault;
            void (*const before)() = plan.before;
            lock.unlock();
            if (before != nullptr) before();
            return fault;
        }
    }
    if (call != FileCall::Write || !g_cuts_writes.load())
        return FileFault::None;
    switch (g_cut_calls.fetch_add(1) % 3) {
        case 0:
            return FileFault::Interrupted;
        case 1:
            g_short_writes.fetch_add(1);
            return FileFault::Short;
        default:
            return FileFault::None;
    }
}

}  // namespace dftracer::utils::dstd::detail

#endif
