// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/cgroup.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/pressure.h>
#include <dftracer/utils/memory/reading_cache.h>
#include <dftracer/utils/memory/settings.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#ifdef __APPLE__
#include <mach/mach.h>
#include <sys/sysctl.h>
#endif

namespace dftracer::utils::memory {

static constexpr std::size_t FALLBACK_AVAILABLE_BYTES =
    1ULL * 1024 * 1024 * 1024;

// Empty when the file cannot be read or holds "max".
static std::optional<std::size_t> read_size_at(std::string_view dir,
                                               std::string_view leaf) {
    const std::string text = read_cgroup_file(dir, leaf);
    char *end = nullptr;
    const unsigned long long val = std::strtoull(text.c_str(), &end, 10);
    if (end == text.c_str()) return std::nullopt;
    return static_cast<std::size_t>(val);
}

// The file cache in `dir`, which the kernel drops before it refuses memory.
static std::size_t file_cache_at(std::string_view dir, bool v2) {
    std::string path(dir);
    path.append("/memory.stat");
    FILE *f = std::fopen(path.c_str(), "r");
    if (!f) return 0;
    const std::string_view active = v2 ? "active_file " : "total_active_file ";
    const std::string_view inactive =
        v2 ? "inactive_file " : "total_inactive_file ";
    std::size_t total = 0;
    char line[256];
    while (std::fgets(line, sizeof(line), f)) {
        for (const std::string_view key : {active, inactive})
            if (std::string_view(line).starts_with(key))
                total += static_cast<std::size_t>(
                    std::strtoull(line + key.size(), nullptr, 10));
    }
    std::fclose(f);
    return total;
}

static std::optional<std::size_t> cgroup_room_at(std::string_view root,
                                                 std::string_view cg_path,
                                                 bool v2) {
    const std::string_view limit_leaf =
        v2 ? "/memory.max" : "/memory.limit_in_bytes";
    const std::string_view usage_leaf =
        v2 ? "/memory.current" : "/memory.usage_in_bytes";
    std::optional<std::size_t> room;
    if (cg_path == "/") cg_path = {};
    // A parent group can be tighter than the group of the process.
    for_each_cgroup_dir(root, cg_path, [&](std::string_view dir) {
        const auto limit = read_size_at(dir, limit_leaf);
        if (!limit || *limit >= detail::CGROUP_NO_LIMIT) return false;
        // The cache first: what comes between the two reads counts as used.
        const std::size_t cache = file_cache_at(dir, v2);
        const auto usage = read_size_at(dir, usage_leaf);
        if (!usage) return false;
        const std::size_t used = *usage - std::min(*usage, cache);
        const std::size_t here = used >= *limit ? 0 : *limit - used;
        room = room ? std::min(*room, here) : here;
        return false;
    });
    return room;
}

static std::optional<std::size_t> try_proc_meminfo() {
    FILE *f = std::fopen("/proc/meminfo", "r");
    if (!f) return std::nullopt;
    char line[256];
    while (std::fgets(line, sizeof(line), f)) {
        if (std::strncmp(line, "MemAvailable:", 13) == 0) {
            char *p = line + 13;
            while (*p == ' ') ++p;
            char *end = nullptr;
            unsigned long long val = std::strtoull(p, &end, 10);
            std::fclose(f);
            return static_cast<std::size_t>(val) * 1024;
        }
    }
    std::fclose(f);
    return std::nullopt;
}

// macOS: the free, inactive and speculative pages, which is what the
// kernel would hand out without swapping.
static std::optional<std::size_t> try_darwin() {
#ifdef __APPLE__
    vm_statistics64_data_t vm{};
    mach_msg_type_number_t count = HOST_VM_INFO64_COUNT;
    if (host_statistics64(mach_host_self(), HOST_VM_INFO64,
                          reinterpret_cast<host_info64_t>(&vm),
                          &count) != KERN_SUCCESS)
        return std::nullopt;
    vm_size_t page = 0;
    if (host_page_size(mach_host_self(), &page) != KERN_SUCCESS)
        return std::nullopt;
    const std::uint64_t pages = static_cast<std::uint64_t>(vm.free_count) +
                                vm.inactive_count + vm.speculative_count;
    return static_cast<std::size_t>(pages * page);
#else
    return std::nullopt;
#endif
}

static std::optional<std::size_t> read_machine_memory() noexcept {
    const auto avail = try_proc_meminfo();
    return avail ? avail : try_darwin();
}

static std::size_t read_free_memory_now() noexcept {
    return detail::available_within(read_machine_memory(), std::nullopt);
}

static std::size_t read_available_memory() {
    return detail::available_within(
        read_machine_memory(),
        detail::read_cgroup_room("/proc/self/cgroup", "/sys/fs/cgroup"));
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

std::optional<std::size_t> read_cgroup_room(std::string_view proc_file,
                                            std::string_view root) {
    const CgroupPaths paths = read_self_cgroup_paths(proc_file, "memory");
    if (const auto room = cgroup_room_at(root, paths.v2, true)) return room;
    std::string v1_root(root);
    v1_root.append("/memory");
    return cgroup_room_at(v1_root, paths.v1, false);
}

void set_process_budget(std::size_t bytes) noexcept {
    g_process_budget.store(bytes, std::memory_order_release);
}

std::size_t read_free_memory() noexcept {
    return g_free_reading.get(dstd::coarse_now_ns(), read_free_memory_now);
}

std::size_t read_physical_memory() noexcept {
    const long pages = ::sysconf(_SC_PHYS_PAGES);
    const long page = ::sysconf(_SC_PAGESIZE);
    if (pages <= 0 || page <= 0) return 0;
    return static_cast<std::size_t>(pages) * static_cast<std::size_t>(page);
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
