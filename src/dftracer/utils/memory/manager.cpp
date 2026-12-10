// SPDX-License-Identifier: MIT
#include <cxxabi.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/memory/attrib.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/debug.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/heap_system.h>
#include <dftracer/utils/memory/os_map.h>
#include <dftracer/utils/memory/pressure.h>
#include <dftracer/utils/memory/settings.h>
#include <dlfcn.h>
#include <pthread.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <new>

#if defined(__SANITIZE_THREAD__)
#define DFTRACER_UTILS_MEMORY_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define DFTRACER_UTILS_MEMORY_TSAN 1
#endif
#endif

namespace dftracer::utils::memory::detail {

namespace {

#if defined(DFTRACER_UTILS_MEMORY_TSAN)
// TSan does not model fences, so under TSan a seq_cst RMW on one shared word
// stands in for each fence.
std::atomic<std::uint32_t> fence_word{0};
#endif

inline void full_fence() noexcept {
#if defined(DFTRACER_UTILS_MEMORY_TSAN)
    fence_word.fetch_add(0, std::memory_order_seq_cst);
#else
    std::atomic_thread_fence(std::memory_order_seq_cst);
#endif
}

constexpr std::uint32_t STATE_FREE = 0;
constexpr std::uint32_t STATE_OPEN = 1;
constexpr std::uint32_t STATE_CLOSED = 2;
constexpr std::uint32_t STATE_BUSY = 3;

constexpr std::ptrdiff_t MIB = std::ptrdiff_t{1} << 20;
constexpr std::size_t PATH_DEPTH = 64;
constexpr std::size_t REPORT_BYTES = 1024;
constexpr std::size_t TABLE_ALIGN = std::size_t{16} << 10;
constexpr std::size_t MAX_POSTS = 64;
constexpr std::size_t NAME_MAX_BYTES = 47;
constexpr std::uint64_t NO_WAITER = ~std::uint64_t{0};

constexpr std::uint32_t ENTRY_FREE = 0;
constexpr std::uint32_t ENTRY_BUSY = 1;
constexpr std::uint32_t ENTRY_ATTACHED = 2;

struct Admit {
    Status status;
    std::size_t shortfall;
};

std::atomic<Manager*> g_manager{nullptr};
std::atomic<AttribCache*> g_attrib_caches{nullptr};
std::atomic<Reporter> g_reporter{nullptr};
std::atomic<bool> g_exit_check{false};
std::atomic<bool> g_exit_report{false};
std::atomic<std::uint16_t> g_exit_exempt{0};
std::atomic<bool> g_exit_hook{false};
std::atomic<bool> g_exit_ran{false};
constexpr std::size_t EXIT_HOOK_SLOTS = 8;
std::atomic<void (*)() noexcept> g_exit_hooks[EXIT_HOOK_SLOTS];
std::atomic<std::size_t> g_exit_hook_count{0};

void write_report(std::string_view text) noexcept {
    const char* data = text.data();
    std::size_t left = text.size();
    while (left > 0) {
        ssize_t n = ::write(STDERR_FILENO, data, left);
        if (n <= 0) break;
        data += n;
        left -= static_cast<std::size_t>(n);
    }
}

void report(std::string_view text) noexcept {
    Reporter reporter = g_reporter.load(std::memory_order_acquire);
    if (reporter == nullptr) {
        write_report(text);
    } else {
        reporter(text);
    }
}

constexpr std::ptrdiff_t quantize(std::ptrdiff_t total) noexcept {
    if (total <= 0) return 0;
    std::ptrdiff_t q = total < 16 * MIB   ? MIB
                       : total < 64 * MIB ? 4 * MIB
                                          : 8 * MIB;
    return (total + q - 1) / q * q;
}

void raise(std::atomic<std::ptrdiff_t>& peak, std::ptrdiff_t value) noexcept {
    std::ptrdiff_t seen = peak.load(std::memory_order_relaxed);
    while (seen < value && !peak.compare_exchange_weak(
                               seen, value, std::memory_order_relaxed)) {
    }
}

constexpr std::size_t clamp_size(std::ptrdiff_t n) noexcept {
    return n > 0 ? static_cast<std::size_t>(n) : 0;
}

template <class Fn>
void for_each_entry(AttribCache& cache, Fn&& fn) noexcept {
    fn(cache.hot);
    for (AttribEntry& e : cache.entries) fn(e);
}

}  // namespace

struct alignas(64) ReclaimEntry {
    std::atomic<std::uint32_t> state;
    std::atomic<std::uint32_t> generation;
    std::atomic<std::uint16_t> pool_id;
    std::atomic<std::size_t> reclaimable;
    std::atomic<std::size_t> requested;
};

struct alignas(64) ExternalEntry {
    std::atomic<std::uint32_t> state;
    std::atomic<std::size_t> counted;
    std::atomic<std::size_t> reported;
    std::uint8_t name_size;
    char name[NAME_MAX_BYTES + 1];
};

struct ManagerAccess {
    static Pool& slot(Manager& m, std::size_t id) noexcept {
        return m.table_[id];
    }
    // A constructor would write the atomics while a counter read walks them.
    static Pool* init_slot(Manager& m, std::size_t id) noexcept {
        Pool* p = &m.table_[id];
        p->id_ = static_cast<std::uint16_t>(id);
        return p;
    }
    static std::size_t slot_count(const Manager& m) noexcept {
        return m.fresh_.load(std::memory_order_acquire);
    }
    static void mark_dirty(Manager& m) noexcept {
        if (!m.dirty_.load(std::memory_order_relaxed)) {
            m.dirty_.store(true, std::memory_order_relaxed);
        }
    }
    static const ExternalEntry& external_at(const Manager& m,
                                            std::size_t i) noexcept {
        return m.externals_[i];
    }
    static std::size_t counted_total(const Manager& m) noexcept;
    static std::size_t reported_total(const Manager& m) noexcept;
    static std::size_t limit(Manager& m) noexcept;
    static void refresh(Manager& m, bool read_process) noexcept;
    static void apply(Manager& m, const Config& config) noexcept;
    static std::uint16_t top_of(Manager& m, std::uint16_t id) noexcept;
    static std::size_t post_requests(Manager& m, const Pool& caller,
                                     std::size_t shortfall) noexcept;
    static ReclaimEntry* claim_reclaimer(Manager& m) noexcept;
    static ExternalEntry* claim_external(Manager& m) noexcept;
    static std::uint16_t pop_free(Manager& m) noexcept;
    static void push_free(Manager& m, Pool& p) noexcept;
    static Pool* claim(Manager& m) noexcept;
    static Pool* reap(Manager& m) noexcept;
    static Manager* create() noexcept;
    static void after_fork_child() noexcept;
    static std::ptrdiff_t exported_total(Manager& m) noexcept;
    static void exit_check() noexcept;
    static void report_sites(Manager& m, std::uint16_t pool) noexcept;
    static bool push_wait(Manager& m, ReserveWait& w) noexcept;
    static void wake(Manager& m) noexcept;
    static bool grant(Manager& m, std::uint64_t self) noexcept;
    static void grant_pass(Manager& m, std::uint64_t self,
                           bool& self_granted) noexcept;
    static ReserveWait* merge_arrivals(ReserveWait* a, ReserveWait* b) noexcept;
    static ReserveWait* sort_arrivals(ReserveWait* list) noexcept;
};

struct PoolInternals {
    struct Snapshot {
        std::vector<std::ptrdiff_t> own_bytes;
        std::vector<std::ptrdiff_t> own_blocks;
        std::vector<std::ptrdiff_t> sub_bytes;
        std::vector<std::ptrdiff_t> sub_blocks;
    };

    static Snapshot snapshot(Manager& m);
    static void credit(Pool& p, std::ptrdiff_t bytes,
                       std::ptrdiff_t blocks) noexcept {
        p.live_.fetch_add(bytes, std::memory_order_relaxed);
        p.blocks_.fetch_add(blocks, std::memory_order_relaxed);
    }
    static std::ptrdiff_t live_of(const Pool& p) noexcept {
        return p.live_.load(std::memory_order_relaxed);
    }
    static bool is_open(const Pool& p) noexcept {
        return p.state_.load(std::memory_order_acquire) == STATE_OPEN;
    }
    static std::size_t peak_of(const Pool& p) noexcept {
        return clamp_size(p.peak_.load(std::memory_order_relaxed));
    }
    static std::vector<std::size_t> adopted_by(Manager& m, const Snapshot& s);
    static bool try_add(Manager& m, Pool& p, std::ptrdiff_t n,
                        std::size_t slack, std::size_t& shortfall) noexcept;
    static Status settle(Manager& m, Pool& p, std::size_t slack,
                         std::size_t& shortfall) noexcept;
    static bool never_fits(Manager& m, const Pool& p,
                           std::size_t bytes) noexcept;
    static std::size_t slack_of(Manager& m, const Pool& p) noexcept {
        return p.reclaiming_.load(std::memory_order_relaxed) != 0
                   ? m.spill_headroom()
                   : 0;
    }
    static Admit add_reserved(Manager& m, Pool& p, std::size_t bytes,
                              std::size_t slack) noexcept;
    static void uncharge(Manager& m, Pool& p, std::size_t bytes) noexcept;
    static void sub_reserved(Pool& p, std::size_t bytes) noexcept;
    static void own_totals(Manager& m, std::uint16_t id, std::ptrdiff_t& bytes,
                           std::ptrdiff_t& blocks) noexcept;
    static bool reapable(Manager& m, Pool& p) noexcept;
    static bool take_closed(Manager& m, Pool& p) noexcept;
    static void retire(Manager& m, Pool& p) noexcept;
    static void close(Pool& p, std::uint32_t generation) noexcept;
    static std::size_t path(Manager& m, std::uint16_t id, char* out,
                            std::size_t capacity) noexcept;
};

PoolInternals::Snapshot PoolInternals::snapshot(Manager& m) {
    std::size_t n = ManagerAccess::slot_count(m);
    Snapshot s;
    s.own_bytes.assign(n, 0);
    s.own_blocks.assign(n, 0);
    s.sub_bytes.assign(n, 0);
    s.sub_blocks.assign(n, 0);
    for (std::size_t i = 0; i < n; ++i) {
        Pool& p = ManagerAccess::slot(m, i);
        s.own_bytes[i] = p.live_.load(std::memory_order_relaxed);
        s.own_blocks[i] = p.blocks_.load(std::memory_order_relaxed);
    }
    for (AttribCache* c = g_attrib_caches.load(std::memory_order_acquire);
         c != nullptr; c = c->next.load(std::memory_order_relaxed)) {
        for_each_entry(*c, [&](AttribEntry& e) {
            std::uint32_t id = e.id.load(std::memory_order_relaxed);
            if (id >= n) return;
            std::int64_t word = e.word.load(std::memory_order_relaxed);
            s.own_bytes[id] += attrib_bytes(word);
            s.own_blocks[id] += attrib_blocks(word);
        });
    }
    for (std::size_t i = 0; i < n; ++i) {
        if (s.own_bytes[i] == 0 && s.own_blocks[i] == 0) continue;
        std::size_t a = i;
        for (std::size_t depth = 0; depth <= n; ++depth) {
            s.sub_bytes[a] += s.own_bytes[i];
            s.sub_blocks[a] += s.own_blocks[i];
            if (a == ROOT_POOL_ID) break;
            a = ManagerAccess::slot(m, a).parent_;
        }
    }
    for (std::size_t i = 0; i < n; ++i) {
        if (s.sub_bytes[i] > 0) {
            raise(ManagerAccess::slot(m, i).peak_, s.sub_bytes[i]);
        }
    }
    return s;
}

std::uint16_t ManagerAccess::pop_free(Manager& m) noexcept {
    std::uint64_t old = m.free_head_.load(std::memory_order_acquire);
    while (true) {
        auto id = static_cast<std::uint16_t>(old & 0xffff);
        if (id == 0) return 0;
        std::uint16_t next =
            m.table_[id].next_free_.load(std::memory_order_relaxed);
        std::uint64_t tag = (old >> 16) + 1;
        if (m.free_head_.compare_exchange_weak(old, (tag << 16) | next,
                                               std::memory_order_acquire,
                                               std::memory_order_acquire)) {
            return id;
        }
    }
}

void ManagerAccess::push_free(Manager& m, Pool& p) noexcept {
    std::uint64_t old = m.free_head_.load(std::memory_order_relaxed);
    do {
        p.next_free_.store(static_cast<std::uint16_t>(old & 0xffff),
                           std::memory_order_relaxed);
    } while (!m.free_head_.compare_exchange_weak(
        old, (((old >> 16) + 1) << 16) | p.id_, std::memory_order_release,
        std::memory_order_relaxed));
}

Pool* ManagerAccess::reap(Manager& m) noexcept {
    std::size_t n = slot_count(m);
    for (std::size_t i = GENERAL_POOL_ID + 1; i < n; ++i) {
        Pool& p = m.table_[i];
        if (p.state_.load(std::memory_order_relaxed) != STATE_CLOSED) continue;
        if (PoolInternals::take_closed(m, p)) return &p;
    }
    return nullptr;
}

Pool* ManagerAccess::claim(Manager& m) noexcept {
    if (std::uint16_t id = pop_free(m); id != 0) return &m.table_[id];
    std::uint32_t n = m.fresh_.load(std::memory_order_relaxed);
    while (n < POOL_SLOTS) {
        if (m.fresh_.compare_exchange_weak(n, n + 1,
                                           std::memory_order_acq_rel)) {
            return init_slot(m, n);
        }
    }
    return reap(m);
}

void ManagerAccess::after_fork_child() noexcept { system_attrib_after_fork(); }

std::ptrdiff_t ManagerAccess::exported_total(Manager& m) noexcept {
    std::ptrdiff_t total = 0;
    std::size_t n = slot_count(m);
    for (std::size_t i = 0; i < n; ++i) {
        total += m.table_[i].exported_.load(std::memory_order_relaxed);
    }
    return total;
}

void ManagerAccess::report_sites(Manager& m, std::uint16_t pool) noexcept {
    struct Context {
        Manager* manager;
    } context{&m};
    debug_for_each_site(
        pool,
        [](void* raw, const DebugSite& group) noexcept {
            Manager& manager = *static_cast<Context*>(raw)->manager;
            char text[REPORT_BYTES];
            char where[REPORT_BYTES / 2];
            int n;
            if (group.site == 0) {
                n = std::snprintf(text, sizeof(text),
                                  "dftracer-utils memory: leak: other sites "
                                  "hold %zu bytes in %zu blocks\n",
                                  group.bytes, group.blocks);
            } else {
                std::size_t size = PoolInternals::path(
                    manager, group.pool, where, sizeof(where) - 1);
                where[size] = '\0';
                n = std::snprintf(text, sizeof(text),
                                  "dftracer-utils memory: leak: pool %s site "
                                  "0x%llx holds %zu bytes in %zu blocks\n",
                                  where,
                                  static_cast<unsigned long long>(group.site),
                                  group.bytes, group.blocks);
            }
            report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                                sizeof(text) - 1)});
        },
        &context);
}

constexpr std::size_t TOP_SITES = 20;
constexpr std::size_t TOP_PEAK_SITES = 25;

static void describe_site(std::uintptr_t site, char* out,
                          std::size_t capacity) {
    Dl_info info{};
    void* address = reinterpret_cast<void*>(site);
    if (::dladdr(address, &info) == 0) {
        std::snprintf(out, capacity, "0x%llx",
                      static_cast<unsigned long long>(site));
        return;
    }
    if (info.dli_sname != nullptr) {
        int status = 0;
        char* name =
            abi::__cxa_demangle(info.dli_sname, nullptr, nullptr, &status);
        std::snprintf(
            out, capacity, "%s+0x%llx",
            status == 0 && name != nullptr ? name : info.dli_sname,
            static_cast<unsigned long long>(
                site - reinterpret_cast<std::uintptr_t>(info.dli_saddr)));
        std::free(name);
        return;
    }
    std::snprintf(out, capacity, "%s+0x%llx",
                  info.dli_fname != nullptr ? info.dli_fname : "?",
                  static_cast<unsigned long long>(
                      site - reinterpret_cast<std::uintptr_t>(info.dli_fbase)));
}

static void report_top_sites(DebugRank rank) noexcept {
    const char* order = rank == DebugRank::Live   ? "live bytes"
                        : rank == DebugRank::Peak ? "peak bytes"
                                                  : "allocations";
    char text[REPORT_BYTES];
    int n = std::snprintf(
        text, sizeof(text),
        "dftracer-utils memory: top %zu sites by %s, allocations=%llu\n",
        TOP_SITES, order,
        static_cast<unsigned long long>(debug_allocation_count()));
    report({text, static_cast<std::size_t>(n)});
    debug_top_sites(
        TOP_SITES, rank,
        [](void*, const DebugSiteTotal& total) noexcept {
            char where[REPORT_BYTES / 2];
            describe_site(total.site, where, sizeof(where));
            char line[REPORT_BYTES];
            int len =
                std::snprintf(line, sizeof(line),
                              "dftracer-utils memory: site live=%zu peak=%zu "
                              "allocations=%zu %s\n",
                              total.live, total.peak, total.allocations, where);
            report({line, std::min<std::size_t>(static_cast<std::size_t>(len),
                                                sizeof(line) - 1)});
        },
        nullptr);
}

static void report_peak_sites() noexcept {
    struct Sum {
        std::size_t covered = 0;
    } sum;
    char lines[TOP_PEAK_SITES][REPORT_BYTES];
    std::size_t count = 0;
    struct Context {
        Sum* sum;
        char (*lines)[REPORT_BYTES];
        std::size_t* count;
    } context{&sum, lines, &count};
    DebugPeak peak = debug_top_sites_at_peak(
        TOP_PEAK_SITES,
        [](void* raw, const DebugSiteTotal& total) noexcept {
            auto& c = *static_cast<Context*>(raw);
            c.sum->covered += total.live;
            char where[REPORT_BYTES / 2];
            describe_site(total.site, where, sizeof(where));
            std::snprintf(c.lines[*c.count], REPORT_BYTES,
                          "dftracer-utils memory: peak site live=%zu "
                          "allocations=%zu %s\n",
                          total.live, total.allocations, where);
            ++*c.count;
        },
        &context);
    char text[REPORT_BYTES];
    int n = std::snprintf(
        text, sizeof(text),
        "dftracer-utils memory: at the process peak %zu live bytes, the top "
        "%zu sites hold %zu, blocks above 1 MiB hold %zu\n",
        peak.total, count, sum.covered, peak.big);
    report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                        sizeof(text) - 1)});
    for (std::size_t i = 0; i < count; ++i) {
        report(lines[i]);
    }
}

void ManagerAccess::exit_check() noexcept {
    if (g_exit_ran.exchange(true, std::memory_order_relaxed)) return;
    const bool check = g_exit_check.load(std::memory_order_relaxed);
    const bool summary = g_exit_report.load(std::memory_order_relaxed);
    const bool sites = debug_enabled();
    if (!check && !summary && !sites) return;
    std::size_t hooks = std::min(
        g_exit_hook_count.load(std::memory_order_acquire), EXIT_HOOK_SLOTS);
    while (hooks > 0) {
        void (*hook)() noexcept =
            g_exit_hooks[--hooks].load(std::memory_order_acquire);
        if (hook != nullptr) hook();
    }
    Manager& m = Manager::get();
    if (summary) {
        Stats st = m.stats();
        char line[REPORT_BYTES];
        int len = std::snprintf(
            line, sizeof(line),
            "dftracer-utils memory: peak=%zu live=%zu measured=%zu "
            "limit=%zu heap_peak=%zu used_peak=%zu idle_backed=%zu heaps=%zu\n",
            st.peak, st.live, st.measured, st.limit,
            active_backend() == Backend::PageHeap ? page_reserved_peak() : 0,
            active_backend() == Backend::PageHeap ? page_used_peak() : 0,
            active_backend() == Backend::PageHeap ? page_idle_backed() : 0,
            active_backend() == Backend::PageHeap ? page_heap_count() : 0);
        report({line, std::min<std::size_t>(static_cast<std::size_t>(len),
                                            sizeof(line) - 1)});
    }
    if (sites) {
        report_top_sites(DebugRank::Live);
        report_top_sites(DebugRank::Peak);
        report_top_sites(DebugRank::Allocations);
        report_peak_sites();
    }
    if (!check) return;
    debug_drain();
    debug_drain_held(DEBUG_ALL_POOLS);
    const std::uint16_t exempt = g_exit_exempt.load(std::memory_order_relaxed);
    std::ptrdiff_t live = attrib_live_total() - exported_total(m);
    if (exempt != 0) {
        std::ptrdiff_t bytes = 0;
        std::ptrdiff_t blocks = 0;
        PoolInternals::own_totals(m, exempt, bytes, blocks);
        live -= bytes;
    }
    bool leaked = m.leaked_.load(std::memory_order_relaxed);
    if (live == 0 && !leaked) return;
    char text[REPORT_BYTES];
    int n = std::snprintf(text, sizeof(text),
                          "dftracer-utils memory: exit check failed: %lld "
                          "live bytes not exported, pool leak flag %d\n",
                          static_cast<long long>(live), leaked ? 1 : 0);
    report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                        sizeof(text) - 1)});
    std::size_t slots = slot_count(m);
    for (std::size_t i = 0; i < slots; ++i) {
        std::ptrdiff_t bytes = 0;
        std::ptrdiff_t blocks = 0;
        PoolInternals::own_totals(m, static_cast<std::uint16_t>(i), bytes,
                                  blocks);
        if ((bytes == 0 && blocks == 0) || i == exempt) continue;
        char where[REPORT_BYTES / 2];
        std::size_t size = PoolInternals::path(m, static_cast<std::uint16_t>(i),
                                               where, sizeof(where) - 1);
        where[size] = '\0';
        n = std::snprintf(text, sizeof(text),
                          "dftracer-utils memory: leak: pool %s holds %lld "
                          "bytes in %lld blocks\n",
                          where, static_cast<long long>(bytes),
                          static_cast<long long>(blocks));
        report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                            sizeof(text) - 1)});
    }
    if (debug_enabled()) report_sites(m, DEBUG_ALL_POOLS);
    ::_Exit(constants::EXIT_CHECK_STATUS);
}

static void register_exit_hook() noexcept {
    if (!g_exit_hook.exchange(true, std::memory_order_relaxed)) {
        if (std::atexit([] { ManagerAccess::exit_check(); }) != 0) {
            abort_with("dftracer-utils memory: cannot register exit hook\n");
        }
    }
}

void set_exit_check(bool enabled) noexcept {
    g_exit_check.store(enabled, std::memory_order_relaxed);
    if (enabled) register_exit_hook();
}

void rearm_exit_check() noexcept {
    if (std::atexit([] { ManagerAccess::exit_check(); }) != 0) {
        abort_with("dftracer-utils memory: cannot register exit hook\n");
    }
}

void exempt_from_exit_check(Pool& pool) noexcept {
    g_exit_exempt.store(PoolAccess::id(pool), std::memory_order_relaxed);
}

void set_exit_report(bool enabled) noexcept {
    g_exit_report.store(enabled, std::memory_order_relaxed);
    if (enabled) register_exit_hook();
}

void add_exit_hook(void (*hook)() noexcept) noexcept {
    std::size_t slot =
        g_exit_hook_count.fetch_add(1, std::memory_order_acq_rel);
    if (slot >= EXIT_HOOK_SLOTS) {
        abort_with("dftracer-utils memory: too many exit hooks\n");
    }
    g_exit_hooks[slot].store(hook, std::memory_order_release);
}

Manager* ManagerAccess::create() noexcept {
    constexpr std::size_t entry_align = alignof(ReclaimEntry);
    std::size_t header =
        (sizeof(Manager) + TABLE_ALIGN - 1) & ~(TABLE_ALIGN - 1);
    std::size_t pools =
        (POOL_SLOTS * sizeof(Pool) + entry_align - 1) & ~(entry_align - 1);
    std::size_t bytes = header + pools +
                        RECLAIMER_SLOTS * sizeof(ReclaimEntry) +
                        EXTERNAL_SLOTS * sizeof(ExternalEntry);
    void* raw = os_mmap(nullptr, bytes, PROT_READ | PROT_WRITE,
                        MAP_PRIVATE | MAP_ANON, -1, 0);
    if (raw == MAP_FAILED) {
        abort_with("dftracer-utils memory: cannot map the pool table\n");
    }
    auto* m = new (raw) Manager;
    m->table_ = reinterpret_cast<Pool*>(static_cast<char*>(raw) + header);
    m->reclaimers_ = reinterpret_cast<ReclaimEntry*>(static_cast<char*>(raw) +
                                                     header + pools);
    m->externals_ = reinterpret_cast<ExternalEntry*>(
        reinterpret_cast<char*>(m->reclaimers_) +
        RECLAIMER_SLOTS * sizeof(ReclaimEntry));
    Pool* root = init_slot(*m, ROOT_POOL_ID);
    std::memcpy(root->name_, "root", 4);
    root->name_size_ = 4;
    root->generation_.store(1, std::memory_order_relaxed);
    root->state_.store(STATE_OPEN, std::memory_order_relaxed);
    Pool* general = init_slot(*m, GENERAL_POOL_ID);
    std::memcpy(general->name_, "general", 7);
    general->name_size_ = 7;
    general->parent_ = ROOT_POOL_ID;
    general->generation_.store(1, std::memory_order_relaxed);
    general->state_.store(STATE_OPEN, std::memory_order_relaxed);
    root->children_.store(1, std::memory_order_relaxed);
    root->open_children_.store(1, std::memory_order_relaxed);
    m->fresh_.store(GENERAL_POOL_ID + 1, std::memory_order_relaxed);

    Manager* expected = nullptr;
    if (!g_manager.compare_exchange_strong(expected, m,
                                           std::memory_order_acq_rel)) {
        os_munmap(raw, bytes);
        return expected;
    }
    if (::pthread_atfork(nullptr, nullptr, after_fork_child) != 0) {
        abort_with("dftracer-utils memory: cannot register fork hook\n");
    }
    if (exit_check_env()) set_exit_check(true);
    if (debug_enabled()) register_exit_hook();
    return m;
}

void attrib_register(AttribCache& cache) noexcept {
    AttribCache* head = g_attrib_caches.load(std::memory_order_relaxed);
    do {
        cache.next.store(head, std::memory_order_relaxed);
    } while (!g_attrib_caches.compare_exchange_weak(
        head, &cache, std::memory_order_release, std::memory_order_relaxed));
}

void attrib_flush(AttribEntry& entry) noexcept {
    std::int64_t word = entry.word.load(std::memory_order_relaxed);
    if (word == 0) return;
    Pool& p = ManagerAccess::slot(Manager::get(),
                                  entry.id.load(std::memory_order_relaxed));
    PoolInternals::credit(p, attrib_bytes(word), attrib_blocks(word));
    entry.word.store(0, std::memory_order_relaxed);
}

void attrib_direct(std::uint16_t id, std::ptrdiff_t bytes,
                   std::ptrdiff_t blocks) noexcept {
    PoolInternals::credit(ManagerAccess::slot(Manager::get(), id), bytes,
                          blocks);
}

void attrib_switch(AttribEntry& entry, std::uint16_t id) noexcept {
    attrib_flush(entry);
    entry.id.store(id, std::memory_order_relaxed);
}

// Pools whose ids share a home slot, such as a task pool and general, must not
// evict each other on every resume.
static AttribEntry& attrib_park_entry(AttribCache& cache,
                                      std::uint16_t id) noexcept {
    AttribEntry* empty = nullptr;
    for (std::size_t i = 0; i < ATTRIB_ENTRIES; ++i) {
        AttribEntry& e = cache.entries[(id + i) % ATTRIB_ENTRIES];
        if (e.id.load(std::memory_order_relaxed) == id) return e;
        if (!empty && e.word.load(std::memory_order_relaxed) == 0) empty = &e;
    }
    return empty ? *empty : cache.entries[id % ATTRIB_ENTRIES];
}

// Parks the hot counts in the leaving pool's entry instead of flushing, so a
// switch on the resume path does no atomic read-modify-write.
void attrib_set_scope(AttribCache& cache, std::uint16_t id) noexcept {
    AttribEntry& hot = cache.hot;
    std::int64_t word = hot.word.load(std::memory_order_relaxed);
    if (word != 0) {
        auto leaving =
            static_cast<std::uint16_t>(hot.id.load(std::memory_order_relaxed));
        AttribEntry& park = attrib_park_entry(cache, leaving);
        if (park.id.load(std::memory_order_relaxed) != leaving)
            attrib_switch(park, leaving);
        std::int64_t parked = park.word.load(std::memory_order_relaxed) + word;
        park.word.store(parked, std::memory_order_relaxed);
        hot.word.store(0, std::memory_order_relaxed);
        std::int64_t bytes = attrib_bytes(parked);
        if (bytes >= ATTRIB_FLUSH_BYTES || bytes <= -ATTRIB_FLUSH_BYTES)
            attrib_flush(park);
    }
    hot.id.store(id, std::memory_order_relaxed);
    cache.scope = id;
    cache.tag_id = 0xffff;
}

std::optional<std::ptrdiff_t> attrib_live_total_if_ready() noexcept {
    if (g_manager.load(std::memory_order_acquire) == nullptr)
        return std::nullopt;
    return attrib_live_total();
}

std::ptrdiff_t attrib_live_total() noexcept {
    Manager& m = Manager::get();
    std::ptrdiff_t total = 0;
    std::size_t n = ManagerAccess::slot_count(m);
    for (std::size_t i = 0; i < n; ++i) {
        total += PoolInternals::live_of(ManagerAccess::slot(m, i));
    }
    for (AttribCache* c = g_attrib_caches.load(std::memory_order_acquire);
         c != nullptr; c = c->next.load(std::memory_order_relaxed)) {
        for_each_entry(*c, [&](AttribEntry& e) {
            total += attrib_bytes(e.word.load(std::memory_order_relaxed));
        });
    }
    return total;
}

Manager& Manager::get() noexcept {
    Manager* m = g_manager.load(std::memory_order_acquire);
    if (m == nullptr) [[unlikely]]
        m = ManagerAccess::create();
    return *m;
}

Pool& Manager::root() noexcept { return table_[ROOT_POOL_ID]; }

Pool& Manager::general() noexcept { return table_[GENERAL_POOL_ID]; }

std::size_t Manager::budget() noexcept {
    std::size_t b = budget_.load(std::memory_order_relaxed);
    if (b != 0) return b;
    std::uint64_t resolved = resolve_spill_budget(0);
    b = resolved >= std::numeric_limits<std::size_t>::max()
            ? std::numeric_limits<std::size_t>::max()
            : static_cast<std::size_t>(resolved);
    std::size_t expected = 0;
    budget_.compare_exchange_strong(expected, b, std::memory_order_relaxed);
    b = budget_.load(std::memory_order_relaxed);
    set_map_budget(b);
    return b;
}

void Manager::set_budget(std::size_t bytes) noexcept {
    budget_.store(bytes, std::memory_order_relaxed);
    set_map_budget(bytes != 0 ? bytes : budget());
    ManagerAccess::mark_dirty(*this);
    ManagerAccess::wake(*this);
}

std::size_t Manager::limit_headroom() noexcept {
    std::size_t configured = limit_headroom_.load(std::memory_order_relaxed);
    if (configured != 0) return configured;
    std::uint64_t share =
        static_cast<std::uint64_t>(ManagerAccess::limit(*this)) / 100 *
        constants::LIMIT_HEADROOM_PERCENT;
    return static_cast<std::size_t>(
        std::max(share, constants::LIMIT_HEADROOM_MIN_BYTES));
}

std::size_t Manager::spill_headroom() noexcept {
    std::size_t configured = spill_headroom_.load(std::memory_order_relaxed);
    if (configured != 0) return configured;
    std::uint64_t share = static_cast<std::uint64_t>(budget()) / 100 *
                          constants::SPILL_HEADROOM_PERCENT;
    return static_cast<std::size_t>(
        std::max(share, constants::SPILL_HEADROOM_MIN_BYTES));
}

std::size_t ManagerAccess::limit(Manager& m) noexcept {
    std::size_t limit = m.limit_.load(std::memory_order_relaxed);
    if (limit != 0) return limit;
    limit = read_process_limit();
    if (limit == 0) limit = detect_available_memory();
    m.limit_.store(limit, std::memory_order_relaxed);
    return limit;
}

std::size_t ManagerAccess::counted_total(const Manager& m) noexcept {
    std::size_t total = 0;
    for (std::size_t i = 0; i < EXTERNAL_SLOTS; ++i) {
        total += m.externals_[i].counted.load(std::memory_order_relaxed);
    }
    return total;
}

std::size_t ManagerAccess::reported_total(const Manager& m) noexcept {
    std::size_t total = 0;
    for (std::size_t i = 0; i < EXTERNAL_SLOTS; ++i) {
        total += m.externals_[i].reported.load(std::memory_order_relaxed);
    }
    return total;
}

namespace {

std::uint64_t now_ms() noexcept { return dstd::steady_now_ns() / 1000000ULL; }

std::size_t heap_reserved() noexcept {
    return active_backend() == Backend::PageHeap
               ? page_reserved()
               : clamp_size(attrib_live_total());
}

}  // namespace

// The dirty flag goes down before the terms are read, so a change that lands
// meanwhile raises it again.
void ManagerAccess::refresh(Manager& m, bool read_process) noexcept {
    std::uint64_t now = now_ms();
    if (read_process ||
        now >= m.next_sample_ms_.load(std::memory_order_relaxed)) {
        m.measured_.store(read_process_memory(), std::memory_order_relaxed);
        m.limit_used_.store(read_limit_memory(), std::memory_order_relaxed);
        m.next_sample_ms_.store(now + constants::PRESSURE_SAMPLE_MS,
                                std::memory_order_relaxed);
    }
    m.dirty_.store(false, std::memory_order_relaxed);
    std::size_t ours =
        std::max(heap_reserved(), m.root().reserved()) + counted_total(m);
    bool over_budget = ours > m.budget();
    std::size_t limit = ManagerAccess::limit(m);
    std::size_t headroom = m.limit_headroom();
    bool near_limit =
        limit > headroom &&
        m.limit_used_.load(std::memory_order_relaxed) > limit - headroom;
    m.pressure_.store(over_budget || near_limit, std::memory_order_relaxed);
}

bool Manager::under_pressure() noexcept {
    if (dirty_.load(std::memory_order_relaxed) ||
        now_ms() >= next_sample_ms_.load(std::memory_order_relaxed)) {
        ManagerAccess::refresh(*this, false);
    }
    return pressure_.load(std::memory_order_relaxed);
}

Stats Manager::stats() {
    PoolInternals::Snapshot s = PoolInternals::snapshot(*this);
    ManagerAccess::refresh(*this, true);
    Stats out{};
    out.live = clamp_size(s.sub_bytes[ROOT_POOL_ID]);
    out.blocks = clamp_size(s.sub_blocks[ROOT_POOL_ID]);
    out.peak = PoolInternals::peak_of(table_[ROOT_POOL_ID]);
    out.reserved =
        active_backend() == Backend::PageHeap ? page_reserved() : out.live;
    out.pool_reserved = table_[ROOT_POOL_ID].reserved();
    out.budget = budget();
    const std::size_t counted = ManagerAccess::counted_total(*this);
    out.external = counted + ManagerAccess::reported_total(*this);
    out.measured = measured_.load(std::memory_order_relaxed);
    out.limit_used = limit_used_.load(std::memory_order_relaxed);
    std::size_t ours = out.reserved + counted;
    out.unattributed = out.measured > ours ? out.measured - ours : 0;
    out.limit = ManagerAccess::limit(*this);
    return out;
}

void ManagerAccess::apply(Manager& m, const Config& config) noexcept {
    m.set_budget(config.budget);
    set_hard_cap(config.hard_cap);
    m.limit_headroom_.store(config.limit_headroom, std::memory_order_relaxed);
    m.spill_headroom_.store(config.spill_headroom, std::memory_order_relaxed);
    m.limit_.store(0, std::memory_order_relaxed);
    mark_dirty(m);
}

void Manager::trim(Mode mode) noexcept { detail::trim(mode); }

Reporter set_reporter(Reporter reporter) noexcept {
    return g_reporter.exchange(reporter, std::memory_order_acq_rel);
}

Pool& current_pool() {
    return ManagerAccess::slot(Manager::get(), attrib_fast().scope);
}

Scope::Scope(Pool& pool) noexcept
    : cache_(&attrib_fast()),
      previous_user_(cache_->user),
      previous_(cache_->scope) {
    if (PoolAccess::id(pool) != previous_) {
        attrib_set_scope(*cache_, PoolAccess::id(pool));
    }
}

Scope::Scope(Pool& pool, void* user) noexcept : Scope(pool) {
    cache_->user = user;
}

Scope::~Scope() {
    cache_->user = previous_user_;
    if (cache_->scope != previous_) attrib_set_scope(*cache_, previous_);
}

PoolTag current_pool_tag() noexcept {
    AttribCache& cache = attrib_fast();
    std::uint16_t id = cache.scope;
    if (cache.tag_id != id) [[unlikely]] {
        cache.tag_generation =
            PoolAccess::generation(ManagerAccess::slot(Manager::get(), id));
        cache.tag_id = id;
    }
    return PoolTag{cache.tag_generation, id};
}

TaskTag current_task() noexcept {
    AttribCache& cache = attrib_fast();
    std::uint16_t id = cache.scope;
    if (cache.tag_id != id) [[unlikely]] {
        cache.tag_generation =
            PoolAccess::generation(ManagerAccess::slot(Manager::get(), id));
        cache.tag_id = id;
    }
    return TaskTag{PoolTag{cache.tag_generation, id}, cache.user};
}

void enter_task(TaskTag tag) noexcept {
    AttribCache& cache = attrib_fast();
    cache.user = tag.user;
    if (cache.scope == tag.pool.id) return;
    std::uint16_t id = GENERAL_POOL_ID;
    if (tag.pool.id < ManagerAccess::slot_count(Manager::get())) {
        Pool& p = ManagerAccess::slot(Manager::get(), tag.pool.id);
        if (PoolInternals::is_open(p) &&
            PoolAccess::generation(p) == tag.pool.generation)
            id = tag.pool.id;
    }
    if (cache.scope != id) attrib_set_scope(cache, id);
}

void* task_user() noexcept { return attrib_fast().user; }

void set_task_user(void* user) noexcept { attrib_fast().user = user; }

void enter_pool(PoolTag tag) noexcept {
    AttribCache& cache = attrib_fast();
    if (cache.scope == tag.id) return;
    std::uint16_t id = GENERAL_POOL_ID;
    if (tag.id < ManagerAccess::slot_count(Manager::get())) {
        Pool& p = ManagerAccess::slot(Manager::get(), tag.id);
        // The acquire of the open state orders the generation read after it.
        if (PoolInternals::is_open(p) &&
            PoolAccess::generation(p) == tag.generation)
            id = tag.id;
    }
    if (cache.scope != id) attrib_set_scope(cache, id);
}

bool PoolInternals::try_add(Manager& m, Pool& p, std::ptrdiff_t n,
                            std::size_t slack,
                            std::size_t& shortfall) noexcept {
    bool is_root = p.id_ == ROOT_POOL_ID;
    std::size_t budget = is_root ? m.budget() : 0;
    std::size_t external = is_root ? ManagerAccess::counted_total(m) : 0;
    std::ptrdiff_t cur = p.reserved_.load(std::memory_order_relaxed);
    do {
        auto next = static_cast<std::size_t>(cur + n);
        const std::size_t limit = p.limit_.load(std::memory_order_relaxed);
        if (limit != 0 && next > limit) {
            shortfall = next - limit;
            return false;
        }
        if (is_root) {
            std::size_t total = next + external;
            if (total > budget && total - budget > slack) {
                shortfall = total - budget;
                return false;
            }
        }
    } while (!p.reserved_.compare_exchange_weak(cur, cur + n,
                                                std::memory_order_relaxed));
    return true;
}

// Growing can fail at a limit or the budget and then leaves every level as it
// found it. Shrinking cannot fail.
Status PoolInternals::settle(Manager& m, Pool& p, std::size_t slack,
                             std::size_t& shortfall) noexcept {
    if (p.id_ == ROOT_POOL_ID) return Status::Ok;
    std::size_t ignored = 0;
    while (true) {
        std::ptrdiff_t want =
            quantize(p.reserved_.load(std::memory_order_relaxed));
        std::ptrdiff_t cur = p.charged_.load(std::memory_order_relaxed);
        if (want == cur) return Status::Ok;
        if (!p.charged_.compare_exchange_weak(cur, want,
                                              std::memory_order_relaxed)) {
            continue;
        }
        Pool& parent = ManagerAccess::slot(m, p.parent_);
        std::ptrdiff_t delta = want - cur;
        if (delta < 0) {
            parent.reserved_.fetch_add(delta, std::memory_order_relaxed);
            settle(m, parent, 0, ignored);
            return Status::Ok;
        }
        if (!try_add(m, parent, delta, slack, shortfall)) {
            p.charged_.fetch_sub(delta, std::memory_order_relaxed);
            return Status::OverBudget;
        }
        Status status = settle(m, parent, slack, shortfall);
        if (status != Status::Ok) {
            parent.reserved_.fetch_sub(delta, std::memory_order_relaxed);
            settle(m, parent, 0, ignored);
            p.charged_.fetch_sub(delta, std::memory_order_relaxed);
        }
        return status;
    }
}

bool PoolInternals::never_fits(Manager& m, const Pool& p,
                               std::size_t bytes) noexcept {
    if (bytes > m.budget() ||
        bytes > static_cast<std::size_t>(
                    std::numeric_limits<std::ptrdiff_t>::max() / 2)) {
        return true;
    }
    for (const Pool* a = &p; a->id_ != ROOT_POOL_ID;
         a = &ManagerAccess::slot(m, a->parent_)) {
        const std::size_t limit = a->limit_.load(std::memory_order_relaxed);
        if (limit != 0 && bytes > limit) return true;
    }
    return false;
}

Admit PoolInternals::add_reserved(Manager& m, Pool& p, std::size_t bytes,
                                  std::size_t slack) noexcept {
    if (never_fits(m, p, bytes)) return {Status::OverBudget, 0};
    auto n = static_cast<std::ptrdiff_t>(bytes);
    std::size_t shortfall = 0;
    if (!try_add(m, p, n, slack, shortfall)) {
        return {Status::OverBudget, shortfall};
    }
    Status status = settle(m, p, slack, shortfall);
    if (status != Status::Ok) {
        std::size_t ignored = 0;
        p.reserved_.fetch_sub(n, std::memory_order_relaxed);
        settle(m, p, 0, ignored);
        return {status, shortfall};
    }
    return {Status::Ok, 0};
}

std::vector<std::size_t> PoolInternals::adopted_by(Manager& m,
                                                   const Snapshot& s) {
    std::vector<std::size_t> adopted(s.sub_bytes.size(), 0);
    for (std::size_t i = GENERAL_POOL_ID + 1; i < s.sub_bytes.size(); ++i) {
        const Pool& c = ManagerAccess::slot(m, i);
        if (c.state_.load(std::memory_order_acquire) == STATE_CLOSED &&
            c.kind_ == PoolKind::Results) {
            adopted[c.parent_] += clamp_size(s.sub_bytes[i]);
        }
    }
    return adopted;
}

void PoolInternals::uncharge(Manager& m, Pool& p, std::size_t bytes) noexcept {
    std::size_t ignored = 0;
    p.reserved_.fetch_sub(static_cast<std::ptrdiff_t>(bytes),
                          std::memory_order_relaxed);
    settle(m, p, 0, ignored);
    ManagerAccess::mark_dirty(m);
}

void PoolInternals::sub_reserved(Pool& p, std::size_t bytes) noexcept {
    Manager& m = Manager::get();
    uncharge(m, p, bytes);
    ManagerAccess::wake(m);
}

void PoolInternals::own_totals(Manager& m, std::uint16_t id,
                               std::ptrdiff_t& bytes,
                               std::ptrdiff_t& blocks) noexcept {
    Pool& p = ManagerAccess::slot(m, id);
    bytes = p.live_.load(std::memory_order_relaxed);
    blocks = p.blocks_.load(std::memory_order_relaxed);
    for (AttribCache* c = g_attrib_caches.load(std::memory_order_acquire);
         c != nullptr; c = c->next.load(std::memory_order_relaxed)) {
        for_each_entry(*c, [&](AttribEntry& e) {
            if (e.id.load(std::memory_order_relaxed) != id) return;
            std::int64_t word = e.word.load(std::memory_order_relaxed);
            bytes += attrib_bytes(word);
            blocks += attrib_blocks(word);
        });
    }
}

// A slot is reused only when no block, reservation, child or export names it. A
// flush during the read can show a total twice or not at all, so two reads in a
// row must agree on zero.
bool PoolInternals::reapable(Manager& m, Pool& p) noexcept {
    if (p.children_.load(std::memory_order_acquire) != 0 ||
        p.reserved_.load(std::memory_order_relaxed) != 0 ||
        p.reclaiming_.load(std::memory_order_relaxed) != 0 ||
        p.exported_.load(std::memory_order_relaxed) != 0) {
        return false;
    }
    for (int read = 0; read < 2; ++read) {
        std::ptrdiff_t bytes = 0;
        std::ptrdiff_t blocks = 0;
        own_totals(m, p.id_, bytes, blocks);
        if (bytes != 0 || blocks != 0) return false;
        full_fence();
    }
    return true;
}

bool PoolInternals::take_closed(Manager& m, Pool& p) noexcept {
    if (!reapable(m, p)) return false;
    std::uint32_t expected = STATE_CLOSED;
    if (!p.state_.compare_exchange_strong(expected, STATE_BUSY,
                                          std::memory_order_acq_rel)) {
        return false;
    }
    ManagerAccess::slot(m, p.parent_)
        .children_.fetch_sub(1, std::memory_order_release);
    return true;
}

std::size_t PoolInternals::path(Manager& m, std::uint16_t id, char* out,
                                std::size_t capacity) noexcept {
    std::uint16_t chain[PATH_DEPTH];
    std::size_t depth = 0;
    for (std::uint16_t a = id; depth < PATH_DEPTH;) {
        chain[depth++] = a;
        if (a == ROOT_POOL_ID) break;
        a = ManagerAccess::slot(m, a).parent_;
    }
    std::size_t n = 0;
    for (std::size_t i = depth; i-- > 0;) {
        const Pool& p = ManagerAccess::slot(m, chain[i]);
        if (n > 0 && n < capacity) out[n++] = '/';
        std::size_t take = std::min<std::size_t>(p.name_size_, capacity - n);
        std::memcpy(out + n, p.name_, take);
        n += take;
    }
    return n;
}

namespace {
constexpr int CLOSE_READS = 200;
constexpr timespec CLOSE_READ_WAIT{0, 500000};
}  // namespace

void PoolInternals::close(Pool& p, std::uint32_t generation) noexcept {
    if (p.generation_.load(std::memory_order_relaxed) != generation) return;
    std::uint32_t expected = STATE_OPEN;
    if (!p.state_.compare_exchange_strong(expected, STATE_CLOSED,
                                          std::memory_order_acq_rel)) {
        return;
    }
    Manager& m = Manager::get();
    ManagerAccess::slot(m, p.parent_)
        .open_children_.fetch_sub(1, std::memory_order_relaxed);

    debug_drain();
    debug_drain_held(p.id_);
    char text[REPORT_BYTES];
    char where[REPORT_BYTES / 2];
    std::size_t where_size = path(m, p.id_, where, sizeof(where) - 1);
    where[where_size] = '\0';
    std::ptrdiff_t bytes = 0;
    std::ptrdiff_t blocks = 0;
    own_totals(m, p.id_, bytes, blocks);
    // A thread stopped inside a flush or a scope switch shows a charge twice or
    // not at all for as long as it stays stopped, so equal reads prove nothing.
    // A real leak never reaches zero, so it alone is left after the wait.
    // Only a scratch pool reports a leak; other pools may close holding blocks.
    for (int read = 0; p.kind_ == PoolKind::Scratch && read < CLOSE_READS &&
                       (bytes != 0 || blocks != 0);
         ++read) {
        ::nanosleep(&CLOSE_READ_WAIT, nullptr);
        full_fence();
        own_totals(m, p.id_, bytes, blocks);
    }
    if (p.kind_ == PoolKind::Scratch && (bytes != 0 || blocks != 0)) {
        int n = std::snprintf(
            text, sizeof(text),
            "dftracer-utils memory: leak: pool %s closed with %lld live "
            "bytes in %lld blocks\n",
            where, static_cast<long long>(bytes),
            static_cast<long long>(blocks));
        m.leaked_.store(true, std::memory_order_relaxed);
        report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                            sizeof(text) - 1)});
        if (debug_enabled()) ManagerAccess::report_sites(m, p.id_);
    }
    std::uint32_t open = p.open_children_.load(std::memory_order_relaxed);
    if (open != 0) {
        int n = std::snprintf(text, sizeof(text),
                              "dftracer-utils memory: leak: pool %s closed "
                              "with %u open children\n",
                              where, open);
        m.leaked_.store(true, std::memory_order_relaxed);
        report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                            sizeof(text) - 1)});
    }
    if (take_closed(m, p)) retire(m, p);
}

void PoolInternals::retire(Manager& m, Pool& p) noexcept {
    Pool& parent = ManagerAccess::slot(m, p.parent_);
    p.state_.store(STATE_FREE, std::memory_order_release);
    ManagerAccess::push_free(m, p);
    if (parent.id_ > GENERAL_POOL_ID &&
        parent.state_.load(std::memory_order_relaxed) == STATE_CLOSED &&
        take_closed(m, parent)) {
        retire(m, parent);
    }
}

ReserveWait* ReserveWait::create(Pool& pool, std::size_t bytes, Resume resume,
                                 void* context) noexcept {
    void* raw =
        try_allocate_at(sizeof(ReserveWait), alignof(ReserveWait),
                        Manager::get().general(), __builtin_return_address(0));
    if (raw == nullptr) return nullptr;
    return new (raw) ReserveWait(pool, bytes, resume, context);
}

void ReserveWait::retain() noexcept {
    refs_.fetch_add(1, std::memory_order_relaxed);
}

void ReserveWait::drop() noexcept {
    if (refs_.fetch_sub(1, std::memory_order_acq_rel) != 1) return;
    if (state_.load(std::memory_order_relaxed) == WaitState::Granted &&
        !taken_) {
        PoolInternals::sub_reserved(*pool_, bytes_);
    }
    this->~ReserveWait();
    deallocate(this, sizeof(ReserveWait));
}

Status ReserveWait::push() noexcept {
    Manager& m = Manager::get();
    if (PoolInternals::never_fits(m, *pool_, bytes_)) return Status::OverBudget;
    return ManagerAccess::push_wait(m, *this) ? Status::Ok : Status::Pending;
}

bool ReserveWait::cancel() noexcept {
    WaitState expected = WaitState::Waiting;
    if (!state_.compare_exchange_strong(expected, WaitState::Cancelled,
                                        std::memory_order_acq_rel)) {
        return false;
    }
    ManagerAccess::wake(Manager::get());
    return true;
}

Reservation ReserveWait::take() noexcept {
    if (taken_ || state() != WaitState::Granted) return Reservation{};
    taken_ = true;
    return Reservation{pool_, bytes_, Status::Ok};
}

// The seq_cst fence pairs with the one in wake(), so either the releaser sees
// this waiter or the grant pass sees the released bytes. The pusher names its
// node by arrival, never by address, since a listed node can be granted, freed
// and its block reused.
bool ManagerAccess::push_wait(Manager& m, ReserveWait& w) noexcept {
    w.refs_.fetch_add(1, std::memory_order_relaxed);
    std::uint64_t arrival =
        m.wait_arrivals_.fetch_add(1, std::memory_order_relaxed);
    w.arrival_ = arrival;
    m.waiters_.fetch_add(1, std::memory_order_relaxed);
    ReserveWait* head = m.wait_head_.load(std::memory_order_relaxed);
    do {
        w.next_ = head;
    } while (!m.wait_head_.compare_exchange_weak(
        head, &w, std::memory_order_release, std::memory_order_relaxed));
    full_fence();
    return grant(m, arrival);
}

void ManagerAccess::wake(Manager& m) noexcept {
    full_fence();
    if (m.waiters_.load(std::memory_order_relaxed) == 0) return;
    grant(m, NO_WAITER);
}

// `again` is raised before `granting` is tried and the holder re-reads it after
// lowering `granting`, so a caller that loses the flag is served by the holder.
// Every write to `again` is a read-modify-write, so the holder synchronizes
// with each caller that raised it.
bool ManagerAccess::grant(Manager& m, std::uint64_t self) noexcept {
    bool self_granted = false;
    m.again_.exchange(true, std::memory_order_seq_cst);
    while (true) {
        if (m.granting_.exchange(true, std::memory_order_seq_cst)) {
            return self_granted;
        }
        while (m.again_.exchange(false, std::memory_order_seq_cst)) {
            grant_pass(m, self, self_granted);
        }
        m.granting_.store(false, std::memory_order_seq_cst);
        if (!m.again_.load(std::memory_order_seq_cst)) return self_granted;
    }
}

// Runs only while `granting` is held, which owns wait_held_. Held nodes are
// sorted by arrival, so merging the taken list keeps first in, first out.
void ManagerAccess::grant_pass(Manager& m, std::uint64_t self,
                               bool& self_granted) noexcept {
    ReserveWait* taken =
        m.wait_head_.exchange(nullptr, std::memory_order_acquire);
    if (taken != nullptr) {
        m.wait_held_ = merge_arrivals(m.wait_held_, sort_arrivals(taken));
    }
    ReserveWait** link = &m.wait_held_;
    while (ReserveWait* w = *link) {
        if (w->state_.load(std::memory_order_acquire) == WaitState::Cancelled) {
            *link = w->next_;
            m.waiters_.fetch_sub(1, std::memory_order_relaxed);
            w->drop();
            continue;
        }
        Pool& p = *w->pool_;
        if (PoolInternals::add_reserved(m, p, w->bytes_,
                                        PoolInternals::slack_of(m, p))
                .status != Status::Ok) {
            break;
        }
        *link = w->next_;
        m.waiters_.fetch_sub(1, std::memory_order_relaxed);
        WaitState expected = WaitState::Waiting;
        if (w->state_.compare_exchange_strong(expected, WaitState::Granted,
                                              std::memory_order_acq_rel)) {
            mark_dirty(m);
            if (w->arrival_ == self) {
                self_granted = true;
            } else {
                w->resume_(w->context_);
            }
        } else {
            PoolInternals::uncharge(m, p, w->bytes_);
        }
        w->drop();
    }
}

ReserveWait* ManagerAccess::merge_arrivals(ReserveWait* a,
                                           ReserveWait* b) noexcept {
    ReserveWait* out = nullptr;
    ReserveWait** tail = &out;
    while (a != nullptr && b != nullptr) {
        ReserveWait*& pick = a->arrival_ < b->arrival_ ? a : b;
        *tail = pick;
        tail = &pick->next_;
        pick = pick->next_;
    }
    *tail = a != nullptr ? a : b;
    return out;
}

ReserveWait* ManagerAccess::sort_arrivals(ReserveWait* list) noexcept {
    if (list == nullptr || list->next_ == nullptr) return list;
    ReserveWait* slow = list;
    for (ReserveWait* fast = list->next_;
         fast != nullptr && fast->next_ != nullptr; fast = fast->next_->next_) {
        slow = slow->next_;
    }
    ReserveWait* second = slow->next_;
    slow->next_ = nullptr;
    return merge_arrivals(sort_arrivals(list), sort_arrivals(second));
}

std::vector<PoolStats> pool_stats() {
    Manager& m = Manager::get();
    PoolInternals::Snapshot s = PoolInternals::snapshot(m);
    std::vector<std::size_t> adopted = PoolInternals::adopted_by(m, s);
    std::vector<PoolStats> out;
    for (std::size_t i = 0; i < s.sub_bytes.size(); ++i) {
        const Pool& p = ManagerAccess::slot(m, i);
        if (!PoolInternals::is_open(p)) continue;
        PoolStats st{};
        st.id = PoolAccess::id(p);
        st.parent = PoolAccess::parent(p);
        st.kind = p.kind();
        st.path = p.path();
        st.live = clamp_size(s.sub_bytes[i]);
        st.blocks = clamp_size(s.sub_blocks[i]);
        st.reserved = p.reserved();
        st.peak = PoolInternals::peak_of(p);
        st.adopted = adopted[i];
        st.exported = PoolAccess::exported(p);
        out.push_back(std::move(st));
    }
    return out;
}

std::uint16_t ManagerAccess::top_of(Manager& m, std::uint16_t id) noexcept {
    for (std::size_t depth = 0; id != ROOT_POOL_ID && depth < PATH_DEPTH;
         ++depth) {
        std::uint16_t parent = m.table_[id].parent_;
        if (parent == ROOT_POOL_ID) return id;
        id = parent;
    }
    return ROOT_POOL_ID;
}

std::size_t ManagerAccess::post_requests(Manager& m, const Pool& caller,
                                         std::size_t shortfall) noexcept {
    std::uint16_t home = top_of(m, caller.id_);
    std::uint64_t picked[RECLAIMER_SLOTS / 64] = {};
    std::size_t posted = 0;
    for (std::size_t round = 0; round < MAX_POSTS && posted < shortfall;
         ++round) {
        std::size_t best = RECLAIMER_SLOTS;
        std::size_t best_give = 0;
        bool best_home = false;
        for (std::size_t i = 0; i < RECLAIMER_SLOTS; ++i) {
            if ((picked[i / 64] >> (i % 64)) & 1) continue;
            ReclaimEntry& e = m.reclaimers_[i];
            if (e.state.load(std::memory_order_acquire) != ENTRY_ATTACHED) {
                continue;
            }
            std::size_t have = e.reclaimable.load(std::memory_order_relaxed);
            std::size_t asked = e.requested.load(std::memory_order_relaxed);
            std::size_t give = have > asked ? have - asked : 0;
            if (give == 0) continue;
            bool is_home =
                top_of(m, e.pool_id.load(std::memory_order_relaxed)) == home;
            if (best == RECLAIMER_SLOTS || (is_home && !best_home) ||
                (is_home == best_home && give > best_give)) {
                best = i;
                best_give = give;
                best_home = is_home;
            }
        }
        if (best == RECLAIMER_SLOTS) break;
        picked[best / 64] |= std::uint64_t{1} << (best % 64);
        std::size_t take = std::min(best_give, shortfall - posted);
        m.reclaimers_[best].requested.fetch_add(take,
                                                std::memory_order_relaxed);
        posted += take;
    }
    return posted;
}

ReclaimEntry* ManagerAccess::claim_reclaimer(Manager& m) noexcept {
    for (std::size_t i = 0; i < RECLAIMER_SLOTS; ++i) {
        std::uint32_t expected = ENTRY_FREE;
        if (m.reclaimers_[i].state.compare_exchange_strong(
                expected, ENTRY_BUSY, std::memory_order_acquire)) {
            return &m.reclaimers_[i];
        }
    }
    return nullptr;
}

ExternalEntry* ManagerAccess::claim_external(Manager& m) noexcept {
    for (std::size_t i = 0; i < EXTERNAL_SLOTS; ++i) {
        std::uint32_t expected = ENTRY_FREE;
        if (m.externals_[i].state.compare_exchange_strong(
                expected, ENTRY_BUSY, std::memory_order_acquire)) {
            return &m.externals_[i];
        }
    }
    return nullptr;
}

ReclaimSlot::ReclaimSlot(ReclaimSlot&& other) noexcept
    : entry_(other.entry_),
      pool_(other.pool_),
      generation_(other.generation_),
      status_(other.status_) {
    other.entry_ = nullptr;
}

ReclaimSlot& ReclaimSlot::operator=(ReclaimSlot&& other) noexcept {
    if (this != &other) {
        detach();
        entry_ = other.entry_;
        pool_ = other.pool_;
        generation_ = other.generation_;
        status_ = other.status_;
        other.entry_ = nullptr;
    }
    return *this;
}

ReclaimSlot::~ReclaimSlot() { detach(); }

void ReclaimSlot::set_reclaimable(std::size_t bytes) noexcept {
    if (entry_ != nullptr) {
        entry_->reclaimable.store(bytes, std::memory_order_relaxed);
    }
}

std::size_t ReclaimSlot::take_request() noexcept {
    if (entry_ == nullptr) return 0;
    return entry_->requested.exchange(0, std::memory_order_relaxed);
}

ReclaimGuard ReclaimSlot::begin_reclaim() noexcept {
    if (entry_ == nullptr) return ReclaimGuard{};
    pool_->reclaiming_.fetch_add(1, std::memory_order_relaxed);
    return ReclaimGuard{pool_};
}

void ReclaimSlot::detach() noexcept {
    if (entry_ == nullptr) return;
    if (entry_->generation.load(std::memory_order_relaxed) == generation_) {
        entry_->reclaimable.store(0, std::memory_order_relaxed);
        entry_->requested.store(0, std::memory_order_relaxed);
        entry_->generation.fetch_add(1, std::memory_order_relaxed);
        entry_->state.store(ENTRY_FREE, std::memory_order_release);
    }
    entry_ = nullptr;
}

ReclaimGuard& ReclaimGuard::operator=(ReclaimGuard&& other) noexcept {
    if (this != &other) {
        if (pool_ != nullptr) {
            pool_->reclaiming_.fetch_sub(1, std::memory_order_relaxed);
        }
        pool_ = other.pool_;
        other.pool_ = nullptr;
    }
    return *this;
}

ReclaimGuard::~ReclaimGuard() {
    if (pool_ != nullptr) {
        pool_->reclaiming_.fetch_sub(1, std::memory_order_relaxed);
    }
}

ExternalSlot attach_external(std::string_view name) {
    Manager& m = Manager::get();
    ExternalEntry* e = ManagerAccess::claim_external(m);
    if (e == nullptr) return ExternalSlot{nullptr, Status::SlotTableFull};
    std::size_t size = std::min<std::size_t>(name.size(), NAME_MAX_BYTES);
    std::memcpy(e->name, name.data(), size);
    e->name_size = static_cast<std::uint8_t>(size);
    e->counted.store(0, std::memory_order_relaxed);
    e->reported.store(0, std::memory_order_relaxed);
    e->state.store(ENTRY_ATTACHED, std::memory_order_release);
    return ExternalSlot{e, Status::Ok};
}

ExternalSlot::ExternalSlot(ExternalSlot&& other) noexcept
    : entry_(other.entry_), status_(other.status_) {
    other.entry_ = nullptr;
}

ExternalSlot& ExternalSlot::operator=(ExternalSlot&& other) noexcept {
    if (this != &other) {
        detach();
        entry_ = other.entry_;
        status_ = other.status_;
        other.entry_ = nullptr;
    }
    return *this;
}

ExternalSlot::~ExternalSlot() { detach(); }

void ExternalSlot::set(std::size_t bytes) noexcept {
    if (entry_ == nullptr) return;
    std::size_t old =
        entry_->counted.exchange(bytes, std::memory_order_relaxed);
    Manager& m = Manager::get();
    ManagerAccess::mark_dirty(m);
    if (bytes < old) ManagerAccess::wake(m);
}

void ExternalSlot::add(std::ptrdiff_t delta, Kind kind) noexcept {
    if (entry_ == nullptr || delta == 0) return;
    if (kind == Kind::Reported) {
        entry_->reported.fetch_add(static_cast<std::size_t>(delta),
                                   std::memory_order_relaxed);
        return;
    }
    entry_->counted.fetch_add(static_cast<std::size_t>(delta),
                              std::memory_order_relaxed);
    Manager& m = Manager::get();
    ManagerAccess::mark_dirty(m);
    if (delta < 0) ManagerAccess::wake(m);
}

std::size_t ExternalSlot::bytes() const noexcept {
    return entry_ == nullptr
               ? 0
               : entry_->counted.load(std::memory_order_relaxed) +
                     entry_->reported.load(std::memory_order_relaxed);
}

void ExternalSlot::detach() noexcept {
    if (entry_ == nullptr) return;
    entry_->counted.store(0, std::memory_order_relaxed);
    entry_->reported.store(0, std::memory_order_relaxed);
    entry_->state.store(ENTRY_FREE, std::memory_order_release);
    entry_ = nullptr;
    Manager& m = Manager::get();
    ManagerAccess::mark_dirty(m);
    ManagerAccess::wake(m);
}

std::vector<ExternalStats> external_stats() {
    Manager& m = Manager::get();
    std::vector<ExternalStats> out;
    for (std::size_t i = 0; i < EXTERNAL_SLOTS; ++i) {
        const ExternalEntry& e = ManagerAccess::external_at(m, i);
        if (e.state.load(std::memory_order_acquire) != ENTRY_ATTACHED) {
            continue;
        }
        out.push_back({std::string(e.name, e.name_size),
                       e.counted.load(std::memory_order_relaxed) +
                           e.reported.load(std::memory_order_relaxed)});
    }
    return out;
}

}  // namespace dftracer::utils::memory::detail

namespace dftracer::utils::memory {

using namespace detail;

Reservation::Reservation(Reservation&& other) noexcept
    : pool_(other.pool_), bytes_(other.bytes_), status_(other.status_) {
    other.pool_ = nullptr;
    other.bytes_ = 0;
}

Reservation& Reservation::operator=(Reservation&& other) noexcept {
    if (this != &other) {
        release();
        pool_ = other.pool_;
        bytes_ = other.bytes_;
        status_ = other.status_;
        other.pool_ = nullptr;
        other.bytes_ = 0;
    }
    return *this;
}

Reservation::~Reservation() { release(); }

Status Reservation::grow(std::size_t bytes) noexcept {
    if (pool_ == nullptr) {
        return status_ == Status::Ok ? Status::OverBudget : status_;
    }
    Reservation extra = pool_->reserve(bytes);
    if (!extra) return extra.status();
    take_from(extra, extra.bytes_);
    return Status::Ok;
}

Status Reservation::try_grow(std::size_t bytes) noexcept {
    if (pool_ == nullptr) {
        return status_ == Status::Ok ? Status::OverBudget : status_;
    }
    Reservation extra = pool_->try_reserve(bytes);
    if (!extra) return extra.status();
    take_from(extra, extra.bytes_);
    return Status::Ok;
}

std::size_t Reservation::take_from(Reservation& other,
                                   std::size_t bytes) noexcept {
    const std::size_t moved = std::min(bytes, other.bytes_);
    if (pool_ == nullptr) {
        pool_ = other.pool_;
        status_ = Status::Ok;
    }
    other.bytes_ -= moved;
    bytes_ += moved;
    return moved;
}

void Reservation::release() noexcept {
    if (pool_ != nullptr && bytes_ != 0) {
        PoolInternals::sub_reserved(*pool_, bytes_);
    }
    pool_ = nullptr;
    bytes_ = 0;
}

PoolHandle::PoolHandle(PoolHandle&& other) noexcept
    : pool_(other.pool_),
      generation_(other.generation_),
      status_(other.status_) {
    other.pool_ = nullptr;
}

PoolHandle& PoolHandle::operator=(PoolHandle&& other) noexcept {
    if (this != &other) {
        close();
        pool_ = other.pool_;
        generation_ = other.generation_;
        status_ = other.status_;
        other.pool_ = nullptr;
    }
    return *this;
}

PoolHandle::~PoolHandle() { close(); }

void PoolHandle::close() noexcept {
    if (pool_ != nullptr) PoolInternals::close(*pool_, generation_);
    pool_ = nullptr;
}

PoolHandle Pool::child(std::string_view name, PoolKind kind, Limits limits) {
    Manager& m = Manager::get();
    Pool* p = ManagerAccess::claim(m);
    if (p == nullptr) {
        return PoolHandle{nullptr, 0, Status::PoolTableFull};
    }
    std::size_t size = std::min<std::size_t>(name.size(), NAME_CAPACITY - 1);
    std::memcpy(p->name_, name.data(), size);
    p->name_size_ = static_cast<std::uint8_t>(size);
    p->parent_ = id_;
    p->kind_ = kind;
    p->limit_.store(limits.bytes, std::memory_order_relaxed);
    p->peak_.store(0, std::memory_order_relaxed);
    std::uint32_t generation =
        p->generation_.load(std::memory_order_relaxed) + 1;
    p->generation_.store(generation, std::memory_order_relaxed);
    children_.fetch_add(1, std::memory_order_relaxed);
    open_children_.fetch_add(1, std::memory_order_relaxed);
    p->state_.store(STATE_OPEN, std::memory_order_release);
    return PoolHandle{p, generation, Status::Ok};
}

Reservation Pool::reserve(std::size_t bytes) noexcept {
    if (bytes == 0) return Reservation{this, 0, Status::Ok};
    Manager& m = Manager::get();
    bool reclaiming = reclaiming_.load(std::memory_order_relaxed) != 0;
    std::size_t slack = reclaiming ? m.spill_headroom() : 0;
    Admit admit = PoolInternals::add_reserved(m, *this, bytes, slack);
    if (admit.status != Status::Ok && admit.shortfall != 0 && !reclaiming) {
        std::size_t posted =
            ManagerAccess::post_requests(m, *this, admit.shortfall);
        m.trim(Mode::All);
        admit = PoolInternals::add_reserved(m, *this, bytes, slack);
        if (admit.status != Status::Ok && posted != 0) {
            admit.status = Status::Pending;
        }
    }
    if (admit.status != Status::Ok) {
        // A failed attempt that charged a level and took it back can make a
        // grant pass stop on room that is free again.
        ManagerAccess::wake(m);
        return Reservation{nullptr, 0, admit.status};
    }
    ManagerAccess::mark_dirty(m);
    return Reservation{this, bytes, Status::Ok};
}

namespace {

// Under a hard cap, a reservation is refused when the heap's backed bytes
// and every open reservation would pass the fallible cap with it, so the work
// it admits never ends the process. A reservation whose bytes are already
// taken counts twice, which only refuses early.
bool past_cap_now(Manager& m, std::size_t cap, std::size_t bytes) noexcept {
    const std::size_t heap =
        active_backend() == Backend::PageHeap
            ? page_reserved()
            : static_cast<std::size_t>(
                  std::max<std::ptrdiff_t>(attrib_live_total(), 0));
    const std::size_t open = ManagerAccess::slot(m, ROOT_POOL_ID).reserved();
    return heap > cap || open > cap - heap || bytes > cap - heap - open;
}

// A thread heap can map a span more than the bytes it was admitted for, so
// past the cap's spare room a reservation also leaves a span a heap, at most
// an eighth of the cap more.
std::size_t span_slack() noexcept {
    if (active_backend() != Backend::PageHeap) return 0;
    const std::size_t hard = hard_cap();
    const std::size_t spare = hard - fallible_cap();
    const std::size_t spans = page_heap_count() * HEAP_SPAN_SIZE;
    return spans > spare ? std::min(spans - spare, hard / 8) : 0;
}

// As past_cap_now, after the heap gives back the freed pages it still backs.
bool past_cap(Manager& m, std::size_t bytes) noexcept {
    std::size_t cap = fallible_cap();
    if (cap == 0) return false;
    cap -= span_slack();
    if (!past_cap_now(m, cap, bytes)) return false;
    if (active_backend() == Backend::PageHeap) page_trim(Mode::All);
    return past_cap_now(m, cap, bytes);
}

}  // namespace

Reservation Pool::try_reserve(std::size_t bytes) noexcept {
    if (bytes == 0) return Reservation{this, 0, Status::Ok};
    Manager& m = Manager::get();
    if (past_cap(m, bytes)) return Reservation{nullptr, 0, Status::OverCap};
    const bool reclaiming = reclaiming_.load(std::memory_order_relaxed) != 0;
    const Admit admit = PoolInternals::add_reserved(
        m, *this, bytes, reclaiming ? m.spill_headroom() : 0);
    if (admit.status != Status::Ok) {
        ManagerAccess::wake(m);
        return Reservation{nullptr, 0, admit.status};
    }
    // Checked again with the bytes counted: of two reservations that passed
    // the first check at once, the later sees both and gives way.
    if (past_cap(m, 0)) {
        PoolInternals::uncharge(m, *this, bytes);
        ManagerAccess::wake(m);
        return Reservation{nullptr, 0, Status::OverCap};
    }
    ManagerAccess::mark_dirty(m);
    return Reservation{this, bytes, Status::Ok};
}

void Pool::raise_limit(std::size_t bytes) noexcept {
    std::size_t cur = limit_.load(std::memory_order_relaxed);
    while (cur != 0 && !limit_.compare_exchange_weak(
                           cur, cur + bytes, std::memory_order_relaxed)) {
    }
    if (cur != 0) ManagerAccess::wake(Manager::get());
}

std::string Pool::path() const {
    char buffer[PATH_DEPTH * (NAME_CAPACITY + 1)];
    std::size_t n =
        PoolInternals::path(Manager::get(), id_, buffer, sizeof(buffer));
    return std::string(buffer, n);
}

std::size_t Pool::live() const {
    return clamp_size(PoolInternals::snapshot(Manager::get()).sub_bytes[id_]);
}

std::size_t Pool::blocks() const {
    return clamp_size(PoolInternals::snapshot(Manager::get()).sub_blocks[id_]);
}

std::size_t Pool::peak() const {
    PoolInternals::snapshot(Manager::get());
    return PoolInternals::peak_of(*this);
}

std::size_t Pool::reserved() const noexcept {
    return clamp_size(reserved_.load(std::memory_order_relaxed));
}

std::size_t Pool::adopted() const {
    Manager& m = Manager::get();
    return PoolInternals::adopted_by(m, PoolInternals::snapshot(m))[id_];
}

std::size_t Pool::exported() const noexcept {
    return clamp_size(exported_.load(std::memory_order_relaxed));
}

void Pool::add_exported(std::size_t bytes) noexcept {
    exported_.fetch_add(static_cast<std::ptrdiff_t>(bytes),
                        std::memory_order_relaxed);
}

void Pool::sub_exported(std::size_t bytes) noexcept {
    exported_.fetch_sub(static_cast<std::ptrdiff_t>(bytes),
                        std::memory_order_relaxed);
}

ReclaimSlot Pool::attach(Reclaimer& reclaimer) {
    std::size_t first = reclaimer.reclaimable();
    Manager& m = Manager::get();
    ReclaimEntry* e = ManagerAccess::claim_reclaimer(m);
    if (e == nullptr)
        return ReclaimSlot{nullptr, this, 0, Status::SlotTableFull};
    e->pool_id.store(id_, std::memory_order_relaxed);
    e->reclaimable.store(first, std::memory_order_relaxed);
    e->requested.store(0, std::memory_order_relaxed);
    std::uint32_t generation = e->generation.load(std::memory_order_relaxed);
    e->state.store(ENTRY_ATTACHED, std::memory_order_release);
    return ReclaimSlot{e, this, generation, Status::Ok};
}

void configure(const Config& config) noexcept {
    detail::ManagerAccess::apply(detail::Manager::get(), config);
}

Pool& root_pool() noexcept { return detail::Manager::get().root(); }

}  // namespace dftracer::utils::memory
