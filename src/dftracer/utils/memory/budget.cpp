// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/pressure.h>
#include <dftracer/utils/memory/reading_cache.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <utility>

namespace dftracer::utils::memory {

static constexpr std::size_t FALLBACK_AVAILABLE_BYTES =
    1ULL * 1024 * 1024 * 1024;

static std::size_t read_free_or_fallback() noexcept {
    return detail::available_within(detail::read_free_memory_now(),
                                    std::nullopt);
}

static std::size_t read_available_memory() {
    return detail::available_within(detail::read_free_memory_now(),
                                    detail::read_limit_room());
}

namespace {

// A reading is read again once it is this old. Each one opens files and asks
// the kernel, and a plan reads it on every run, while free memory moves much
// more slowly than a run of a small plan.
constexpr std::uint64_t READING_AGE_NS = 50ULL * 1000 * 1000;
detail::ReadingCache g_reading{READING_AGE_NS};
// Free memory alone: two reads close in time agree.
detail::ReadingCache g_free_reading{READING_AGE_NS};
std::atomic<std::uint64_t> g_process_budget{0};

}  // namespace

namespace detail {

std::size_t available_within(std::optional<std::size_t> machine,
                             std::optional<std::size_t> room) noexcept {
    if (!machine && !room) return FALLBACK_AVAILABLE_BYTES;
    constexpr std::size_t NONE = std::numeric_limits<std::size_t>::max();
    return std::max<std::size_t>(
        std::min(machine.value_or(NONE), room.value_or(NONE)), 1);
}

void set_process_budget(std::size_t bytes) noexcept {
    g_process_budget.store(bytes, std::memory_order_release);
}

std::size_t read_free_memory() noexcept {
    return g_free_reading.get(dstd::coarse_now_ns(), read_free_or_fallback);
}

}  // namespace detail

std::size_t detect_available_memory() {
    return g_reading.get(dstd::coarse_now_ns(), read_available_memory);
}

std::uint64_t process_budget() noexcept {
    return g_process_budget.load(std::memory_order_acquire);
}

std::uint64_t automatic_budget() {
    return std::max<std::uint64_t>(detect_available_memory() / 3,
                                   MIN_MEMORY_BUDGET_BYTES);
}

std::uint64_t resolve_spill_budget(std::uint64_t configured) {
    if (configured != 0) return configured;
    const std::uint64_t set = process_budget();
    return set != 0 ? set : automatic_budget();
}

namespace {

// Live scopes per power of two of their budget; the lowest bucket in use sets
// the idle cap. No lock, so a fork cannot leave one held in the child. A writer
// that sees the version move under it computes the cap again, so the last
// store follows the last change.
constexpr int BUDGET_BUCKETS = 64;
std::atomic<std::uint32_t> g_budget_scopes[BUDGET_BUCKETS];
std::atomic<std::uint64_t> g_budget_version{0};

int budget_bucket(std::uint64_t budget) noexcept {
    if (budget == 0 || budget / 4 >= detail::LARGE_IDLE_CAP) return -1;
    return static_cast<int>(std::bit_width(budget)) - 1;
}

void apply_idle_cap() noexcept {
    for (;;) {
        const std::uint64_t seen =
            g_budget_version.load(std::memory_order_acquire);
        std::size_t cap = detail::LARGE_IDLE_CAP;
        for (int b = 0; b < BUDGET_BUCKETS; ++b) {
            if (g_budget_scopes[b].load(std::memory_order_acquire) != 0) {
                cap = (std::size_t{1} << b) / 4;
                break;
            }
        }
        detail::page_set_idle_cap(cap);
        if (g_budget_version.load(std::memory_order_acquire) == seen) return;
    }
}

void change_scopes(int bucket, bool add) noexcept {
    if (add) {
        g_budget_scopes[bucket].fetch_add(1, std::memory_order_acq_rel);
    } else {
        g_budget_scopes[bucket].fetch_sub(1, std::memory_order_acq_rel);
    }
    g_budget_version.fetch_add(1, std::memory_order_acq_rel);
    apply_idle_cap();
}

}  // namespace

JobBudgetScope::JobBudgetScope(std::uint64_t budget) noexcept
    : bucket_(budget_bucket(budget)) {
    if (bucket_ >= 0) change_scopes(bucket_, true);
}

JobBudgetScope::JobBudgetScope(JobBudgetScope &&other) noexcept
    : bucket_(std::exchange(other.bucket_, -1)) {}

JobBudgetScope::~JobBudgetScope() {
    if (bucket_ >= 0) change_scopes(bucket_, false);
}

}  // namespace dftracer::utils::memory
