// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/memory/attrib.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/debug.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/heap_system.h>
#include <dftracer/utils/memory/os_memory.h>
#include <dftracer/utils/memory/os_thread.h>
#include <dftracer/utils/memory/pressure.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <new>
#include <utility>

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
// Its close still reads the slot, so no other pool may get it.
constexpr std::uint32_t STATE_CLOSING = 4;
// Open since before the fork that made this process.
constexpr std::uint32_t STATE_INHERITED = 5;

constexpr std::size_t PATH_DEPTH = 64;
constexpr std::size_t REPORT_BYTES = 1024;
constexpr std::size_t TABLE_ALIGN = std::size_t{16} << 10;
constexpr std::size_t MAX_POSTS = 64;
constexpr std::size_t NAME_MAX_BYTES = 47;
constexpr std::uint64_t NO_WAITER = ~std::uint64_t{0};

constexpr std::uint32_t ENTRY_FREE = 0;
constexpr std::uint32_t ENTRY_BUSY = 1;
constexpr std::uint32_t ENTRY_ATTACHED = 2;

static_assert(ROOT_POOL_ID == 0);

// The slack of AdmitMode::PastBudget: no limit and no budget refuses.
constexpr std::size_t PAST_BUDGET = ~std::size_t{0};

// The bounds that refused the askers of a reclaim entry.
constexpr std::uint8_t BOUND_BUDGET = 1;
constexpr std::uint8_t BOUND_POOL = 2;
constexpr std::uint8_t BOUND_CAP = 4;
// An asker that names no size, so its request is always valid.
constexpr std::uint8_t BOUND_ALWAYS = 8;

constexpr std::size_t POOL_LOCK = std::size_t{1} << 63;
static_assert(MAX_RESERVED < POOL_LOCK);
constexpr int LOCK_SPINS = 64;

// One past the highest external slot ever claimed; root_over() reads no slot
// above it.
std::atomic<std::size_t> g_external_fresh{0};

// Odd while a settings change stores the budget and the headrooms, so a
// reader takes both from one change.
std::atomic<std::uint64_t> g_settings_seq{0};

// Whether this thread's last failed Pool::reserve was a cap refusal that a
// release can end.
constinit thread_local bool t_cap_wait = false;

// Whether the head of the wait queue waits for cap room. Only the grant pass
// writes it.
alignas(64) std::atomic<bool> g_cap_parked{false};

// The steady time before which retry_cap_wait() starts no pass. Never more
// than CAP_RETRY_MIN_MS past the clock, so a lost or old value, such as one a
// fork copied, skips at most one look of a waiter.
std::atomic<std::uint64_t> g_next_retry_ns{0};

// Since when every grant pass found no committed reservation and none was given
// back. The holder of the grant protocol owns it.
struct EmptyTree {
    bool open = false;
    std::uint64_t since_ms = 0;
};
EmptyTree g_empty_tree;

// Set by the release of a committed reservation while waiters are listed, so
// one that came and went between two passes counts as seen.
alignas(64) std::atomic<bool> g_released{false};

// The forks between the first process and this one.
std::atomic<std::uint32_t> g_forks{0};

// The low bits of the pool_ of a reservation name the process that made it, as
// its padding belongs to old clients. 0 is a process that was never forked, and
// the others repeat after 7 forks in a chain.
constexpr std::uintptr_t FORK_TAG = alignof(Pool) - 1;
std::uintptr_t fork_tag() noexcept {
    const std::uint32_t n = fork_count();
    return n == 0 ? 0 : 1 + (n - 1) % FORK_TAG;
}
Pool* untagged(Pool* held) noexcept {
    return reinterpret_cast<Pool*>(reinterpret_cast<std::uintptr_t>(held) &
                                   ~FORK_TAG);
}
Pool* tagged(Pool* held) noexcept {
    return reinterpret_cast<Pool*>(
        reinterpret_cast<std::uintptr_t>(untagged(held)) | fork_tag());
}

// Set in waiters_ in a forked child whose reservations g_own counts, so a
// release has one word to look at.
constexpr std::uint32_t FORKED = std::uint32_t{1} << 31;

// In a forked process, the cap bytes from before the fork that no one gave
// back, and the bytes of the reservations made or grown since. Mostly the
// first belong to threads it does not have, so no release gives them back.
std::atomic<std::size_t> g_inherited{0};
alignas(64) std::atomic<std::size_t> g_own{0};

// Never below 0: a tag that repeats takes inherited bytes for the child's own.
void sub_own(std::size_t bytes) noexcept {
    std::size_t own = g_own.load(std::memory_order_relaxed);
    while (!g_own.compare_exchange_weak(own, own - std::min(own, bytes),
                                        std::memory_order_relaxed)) {
    }
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
std::atomic<std::uint64_t> g_cap_stall_ms{constants::CAP_STALL_MS};
std::uint64_t cap_stall_ms() noexcept {
    return g_cap_stall_ms.load(std::memory_order_relaxed);
}
#else
constexpr std::uint64_t cap_stall_ms() noexcept {
    return constants::CAP_STALL_MS;
}
#endif

// The least a refused request takes from the caches: a page of the heap is
// given back only when each block in it is free.
constexpr std::size_t CACHE_GIVE_MIN = std::size_t{1} << 20;

// Guarded by CacheTable but for the count. Never destroyed, so a cache can end
// in a static destructor.
struct CacheEntry {
    GiveCache give = nullptr;
    void* context = nullptr;
    std::uint64_t id = 0;
};
CacheEntry g_cache_entries[CACHE_SLOTS];
std::uint64_t g_cache_ids = 0;
std::atomic<std::uint32_t> g_cache_count{0};
// Asleep, not spinning: near a limit each thread can wait here while one frees.
constinit Mutex g_cache_table_lock;

struct CacheTable {
    CacheTable() noexcept { g_cache_table_lock.lock(); }
    ~CacheTable() { g_cache_table_lock.unlock(); }
    CacheTable(const CacheTable&) = delete;
    CacheTable& operator=(const CacheTable&) = delete;

    std::size_t give(std::size_t want) const noexcept {
        // No page fits this cap, so a thread with no heap yet frees without
        // one: its first page could take the last bytes that the request needs.
        const CapSnapshot full(1);
        std::size_t given = 0;
        for (const CacheEntry& e : g_cache_entries) {
            if (given >= want) break;
            if (e.give != nullptr) given += e.give(e.context, want - given);
        }
        return given;
    }
};

// A thread of the parent can have held the table, and a cache can have lived on
// its stack.
void forget_caches() noexcept {
    for (CacheEntry& e : g_cache_entries) e = CacheEntry{};
    g_cache_count.store(0, std::memory_order_relaxed);
    new (&g_cache_table_lock) Mutex;
}

alignas(64) std::atomic<Manager*> g_manager{nullptr};
std::atomic<AttribCache*> g_attrib_caches{nullptr};
std::atomic<Reporter> g_reporter{nullptr};
enum class ExitCheck : std::uint8_t { Unset, Off, On };
std::atomic<ExitCheck> g_exit_check{ExitCheck::Unset};
std::atomic<bool> g_exit_report{false};
constexpr std::size_t EXIT_EXEMPT_SLOTS = 2;
std::atomic<std::uint16_t> g_exit_exempt[EXIT_EXEMPT_SLOTS];
std::atomic<bool> g_exit_hook{false};
std::atomic<bool> g_exit_began{false};
std::atomic<bool> g_exit_ran{false};
constexpr std::size_t EXIT_HOOK_SLOTS = 8;
std::atomic<void (*)() noexcept> g_exit_hooks[EXIT_HOOK_SLOTS];
std::atomic<std::size_t> g_exit_hook_count{0};
constexpr std::size_t FORK_HOOK_SLOTS = 16;
std::atomic<void (*)() noexcept> g_fork_hooks[FORK_HOOK_SLOTS];
std::atomic<std::size_t> g_fork_hook_count{0};

void report(std::string_view text) noexcept {
    Reporter reporter = g_reporter.load(std::memory_order_acquire);
    // The library of the reporter can be gone when the other threads are.
    if (reporter == nullptr || others_were_ended()) {
        write_all(text);
    } else {
        reporter(text);
    }
}

static_assert((RESERVE_QUANTUM_MAX & (RESERVE_QUANTUM_MAX - 1)) == 0);
static_assert(quantize(MAX_RESERVED) == MAX_RESERVED);

void raise(std::atomic<std::ptrdiff_t>& peak, std::ptrdiff_t value) noexcept {
    std::ptrdiff_t seen = peak.load(std::memory_order_relaxed);
    while (seen < value && !peak.compare_exchange_weak(
                               seen, value, std::memory_order_relaxed)) {
    }
}

constexpr std::size_t clamp_size(std::ptrdiff_t n) noexcept {
    return n > 0 ? static_cast<std::size_t>(n) : 0;
}

// The sum, or the largest size when it does not fit.
constexpr std::size_t add_sat(std::size_t a, std::size_t b) noexcept {
    constexpr std::size_t ALL = std::numeric_limits<std::size_t>::max();
    return b > ALL - a ? ALL : a + b;
}

struct Counts {
    std::ptrdiff_t bytes = 0;
    std::ptrdiff_t blocks = 0;

    static Counts from_word(std::int64_t word) noexcept {
        return {attrib_bytes(word), attrib_blocks(word)};
    }
    bool is_zero() const noexcept { return bytes == 0 && blocks == 0; }
    Counts& operator+=(Counts other) noexcept {
        bytes += other.bytes;
        blocks += other.blocks;
        return *this;
    }
};

// One count from a read before and a read after the walk over the places its
// parts can move to or come from. A part that moved during the walk then adds
// too few bytes or too many blocks, as attrib_move states.
constexpr Counts settle(Counts before, Counts after) noexcept {
    return {std::min(before.bytes, after.bytes),
            std::max(before.blocks, after.blocks)};
}

void count_read_probe() noexcept {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CountRead);
#endif
}

// Calls @p fn with a pool id and the Counts of each entry of each thread. The
// caller settles the pools' own counters around it. A scope switch moves counts
// from the hot entry to another one, so the hot entry is read on both sides. A
// scope met only by the second read adds no bytes, because a free that the
// thread made before them can be in an entry the walk has passed.
template <class Fn>
void for_each_count(Fn&& fn) noexcept {
    const auto read = [](const AttribEntry& e) {
        const std::uint32_t id = e.id.load(std::memory_order_acquire);
        return std::pair{
            id, Counts::from_word(e.word.load(std::memory_order_acquire))};
    };
    count_read_probe();
    for (AttribCache* c = g_attrib_caches.load(std::memory_order_acquire);
         c != nullptr; c = c->next.load(std::memory_order_relaxed)) {
        const auto [id, before] = read(c->hot);
        count_read_probe();
        for (const AttribEntry& e : c->entries) {
            const auto [entry_id, counts] = read(e);
            fn(entry_id, counts);
        }
        count_read_probe();
        const auto [now, after] = read(c->hot);
        if (now == id) {
            fn(id, settle(before, after));
        } else {
            fn(id, settle(before, {}));
            fn(now, settle({}, after));
        }
    }
    count_read_probe();
}

// A sum past the range counts as the whole range.
template <class Get>
std::size_t sum_slots(Get&& get) noexcept {
    std::size_t total = 0;
    for (std::size_t i = 0; i < EXTERNAL_SLOTS; ++i)
        total = add_sat(total, get(i));
    return total;
}

std::size_t read_limit() noexcept {
    const std::size_t limit = read_process_limit();
    return limit != 0 ? limit : read_free_memory();
}

}  // namespace

struct alignas(64) ReclaimEntry {
    std::atomic<std::uint32_t> state;
    std::atomic<std::uint32_t> generation;
    std::atomic<std::uint16_t> pool_id;
    std::atomic<std::size_t> reclaimable;
    std::atomic<std::size_t> requested;
    // The Askers, in one word so that no reader mixes those of two requests.
    std::atomic<std::uint64_t> askers;
    std::atomic<bool> has_budget;
};

// Who asked the holder of a reclaim entry: the largest size that was refused,
// the pool that it was refused at and the BOUND_ bits that refused.
struct Askers {
    static constexpr int BOUND_BITS = 4;
    static constexpr int POOL_BITS = 16;
    static constexpr std::uint64_t WHOLE_MAX = ~std::uint64_t{0} >>
                                               (BOUND_BITS + POOL_BITS);

    std::uint64_t whole = 0;
    std::uint16_t pool = ROOT_POOL_ID;
    std::uint8_t bound = 0;

    static Askers from(std::uint64_t word) noexcept {
        return {word >> (BOUND_BITS + POOL_BITS),
                static_cast<std::uint16_t>(word >> BOUND_BITS),
                static_cast<std::uint8_t>(word & ((1U << BOUND_BITS) - 1))};
    }
    std::uint64_t word() const noexcept {
        return whole << (BOUND_BITS + POOL_BITS) |
               std::uint64_t{pool} << BOUND_BITS | bound;
    }
    // What one word cannot say of both makes the request always valid.
    Askers with(const Askers& o) const noexcept {
        if (bound == 0) return o;
        Askers both = whole < o.whole ? o : *this;
        both.bound = bound | o.bound;
        if (pool != o.pool && (both.bound & (BOUND_POOL | BOUND_BUDGET)) != 0)
            both.bound |= BOUND_ALWAYS;
        return both;
    }
};
static_assert((BOUND_BUDGET | BOUND_POOL | BOUND_CAP | BOUND_ALWAYS) <
              1U << Askers::BOUND_BITS);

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
    static std::size_t admitted(const Manager& m) noexcept {
        return m.admitted_.load(std::memory_order_relaxed);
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
    static std::size_t under_cap(const Manager& m) noexcept;
    static bool fits_beside_backed(const Manager& m, std::size_t open,
                                   std::size_t bytes, std::size_t cap) noexcept;
    static std::size_t reported_total(const Manager& m) noexcept;
    static std::size_t root_over(const Manager& m, std::size_t budget,
                                 std::size_t extra, bool& past) noexcept;
    static std::size_t resolved_budget() noexcept;
    static void store_budget(Manager& m, std::size_t bytes,
                             std::size_t asked) noexcept;
    static void resolve_again(Manager& m) noexcept;
    // The budget and the spill headroom of one settings change.
    struct Settings {
        std::size_t budget = 0;
        std::size_t spill_headroom = 0;
    };
    static std::size_t headroom_of(std::size_t budget,
                                   std::size_t configured) noexcept;
    static bool read_settings(Manager& m, Settings& out) noexcept;
    static Settings settings(Manager& m) noexcept;
    static std::uint64_t begin_settings() noexcept;
    static void end_settings(std::uint64_t seq) noexcept;
    static std::size_t limit(Manager& m) noexcept;
    static void refresh(Manager& m, bool read_process) noexcept;
    static void apply(Manager& m, const Config& config) noexcept;
    static Config asked(const Manager& m) noexcept;
    static std::uint16_t top_of(Manager& m, std::uint16_t id,
                                std::uint16_t stop_at = ROOT_POOL_ID) noexcept;
    static std::size_t post_requests(Manager& m, const Pool& caller,
                                     const Admit& admit,
                                     const ReclaimEntry* own) noexcept;
    // What one asker wants of the holders. Holders that offer at most
    // `more_than` are passed over.
    struct Request {
        std::size_t shortfall = 0;
        std::size_t whole = 0;
        std::uint8_t bound = BOUND_ALWAYS;
        std::uint16_t refused_by = ROOT_POOL_ID;
        bool is_of_cap = false;
        std::size_t more_than = 0;
    };
    static std::size_t post(Manager& m, const Pool& caller,
                            const Request& request, const ReclaimEntry* own,
                            std::size_t posted) noexcept;
    static std::size_t offered(const ReclaimEntry& e) noexcept;
    static bool has_room(Manager& m, const Askers& askers) noexcept;
    static ReclaimEntry* claim_reclaimer(Manager& m) noexcept;
    static ExternalEntry* claim_external(Manager& m) noexcept;
    static std::uint16_t pop_free(Manager& m) noexcept;
    static void push_free(Manager& m, Pool& p) noexcept;
    static void repair_slots(Manager& m) noexcept;
    static Pool* claim(Manager& m) noexcept;
    static Pool* reap(Manager& m) noexcept;
    static Manager* create() noexcept;
    static std::ptrdiff_t exported_total(Manager& m) noexcept;
    static void begin_exit() noexcept;
    static void exit_check() noexcept;
    static void report_sites(Manager& m, std::uint16_t pool) noexcept;
    static Status push_wait(Manager& m, ReserveWait& w) noexcept;
    static void wake(Manager& m) noexcept;
    static Status grant(Manager& m, std::uint64_t self) noexcept;
    static void grant_pass(Manager& m, std::uint64_t self,
                           Status& self_status) noexcept;
    static std::size_t slack_of(const ReserveWait& w,
                                const Settings& s) noexcept;
    static Status impossible(Manager& m, const ReserveWait& w, std::size_t cap,
                             const Settings& s) noexcept;
    static void refuse(Manager& m, ReserveWait& w, Status why,
                       std::uint64_t self, Status& self_status) noexcept;
    static bool forked(const Manager& m) noexcept {
        return (m.waiters_.load(std::memory_order_relaxed) & FORKED) != 0;
    }
    static bool reservation_open(const Manager& m) noexcept;
    static bool tree_empty(Manager& m) noexcept;
    static bool cap_stalled(Manager& m, const ReserveWait& w) noexcept;
    static Admit last_try(Manager& m, ReserveWait& w, Settings& s) noexcept;
    static void forget_waits(Manager& m) noexcept;
    static ReserveWait* merge_arrivals(ReserveWait* a, ReserveWait* b) noexcept;
    static ReserveWait* sort_arrivals(ReserveWait* list) noexcept;
};

struct PoolInternals {
    // Which pool has a slot and the pool above it. The counts of a slot that a
    // new pool took during the read are in the sums of the root only.
    struct Link {
        std::uint32_t generation = 0;
        std::uint16_t parent = 0;
        bool is_retaken = false;
    };
    struct Snapshot {
        std::vector<Link> links;
        std::vector<std::ptrdiff_t> own_bytes;
        std::vector<std::ptrdiff_t> own_blocks;
        std::vector<std::ptrdiff_t> sub_bytes;
        std::vector<std::ptrdiff_t> sub_blocks;
    };

    static Link link_of(Manager& m, std::size_t id) noexcept;
    static bool has_same_pool(Manager& m, std::size_t id,
                              const Link& link) noexcept {
        return link_of(m, id).generation == link.generation;
    }
    static Snapshot snapshot(Manager& m);
    static void credit(Pool& p, std::ptrdiff_t bytes,
                       std::ptrdiff_t blocks) noexcept {
        p.live_.fetch_add(bytes, std::memory_order_release);
        p.blocks_.fetch_add(blocks, std::memory_order_release);
    }
    static Counts counters(const Pool& p) noexcept {
        return {p.live_.load(std::memory_order_acquire),
                p.blocks_.load(std::memory_order_acquire)};
    }
    static bool is_open(const Pool& p) noexcept {
        const std::uint32_t state = p.state_.load(std::memory_order_acquire);
        return state == STATE_OPEN || state == STATE_INHERITED;
    }
    static std::size_t peak_of(const Pool& p) noexcept {
        return clamp_size(p.peak_.load(std::memory_order_relaxed));
    }
    static std::vector<std::size_t> adopted_by(Manager& m, const Snapshot& s);
    // What one level of the pool tree meets besides its own limit: at the
    // root, the budget, beside the counted external bytes when `external`.
    struct Bound {
        bool is_root = false;
        std::size_t budget = 0;
        bool external = true;
    };
    static Status level_fits(Manager& m, const Pool& p, const Bound& bound,
                             std::size_t cur, std::size_t n, std::size_t slack,
                             std::size_t& shortfall) noexcept;
    static std::size_t lock(Pool& p) noexcept;
    static void unlock(Pool& p, std::size_t reserved) noexcept;
    static Admit grow(Manager& m, Pool& p, std::size_t n, std::size_t budget,
                      std::size_t slack) noexcept;
    static void shrink(Manager& m, Pool& p, std::size_t n) noexcept;
    static bool never_fits(Manager& m, const Pool& p, std::size_t bytes,
                           std::size_t budget, std::size_t slack) noexcept;
    static std::size_t slack_of(const Pool& p,
                                const ManagerAccess::Settings& s) noexcept {
        return p.reclaiming_.load(std::memory_order_relaxed) != 0
                   ? std::min(s.spill_headroom, PAST_BUDGET - 1)
                   : 0;
    }
    static Status admit_cap(Manager& m, std::size_t bytes,
                            std::size_t cap) noexcept;
    static Admit pool_verdict(Manager& m, const Pool& p, std::size_t bytes,
                              std::size_t budget, std::size_t slack,
                              std::uint8_t bounds = BOUND_BUDGET |
                                                    BOUND_POOL) noexcept;
    static Admit add_capped(Manager& m, Pool& p, std::size_t bytes,
                            std::size_t cap, std::size_t budget,
                            std::size_t slack, bool can_trim) noexcept;
    static Admit attempt(Manager& m, Pool& p, std::size_t bytes,
                         std::size_t cap, const ManagerAccess::Settings& s,
                         std::size_t slack, bool can_trim = true) noexcept;
    static Admit attempt(Manager& m, Pool& p, std::size_t bytes,
                         bool can_trim = true) noexcept;
    static Admit reserve(Manager& m, Pool& p, std::size_t bytes,
                         const ReclaimEntry* own) noexcept;
    static void uncharge(Manager& m, Pool& p, std::size_t bytes) noexcept;
    static std::ptrdiff_t charged(const Pool& p) noexcept {
        return p.charged_.load(std::memory_order_relaxed);
    }
    // The pool_ of a new reservation of @p bytes at @p p.
    static Pool* claim(Manager& m, Pool* p, std::size_t bytes) noexcept {
        if (!ManagerAccess::forked(m)) [[likely]]
            return p;
        return claim_forked(p, bytes);
    }
    static Pool* claim_forked(Pool* p, std::size_t bytes) noexcept;
    static void own_inherited(Pool*& held, std::size_t bytes) noexcept;
    static void sub_marked(Manager& m, Pool* held, std::size_t bytes,
                           std::uint32_t waiters) noexcept;
    static void sub_reserved(Pool* held, std::size_t bytes) noexcept;
    static void mark_release(std::uint32_t waiters) noexcept;
    static void to_held(Pool*& promised, std::size_t all,
                        std::size_t bytes) noexcept;
    static void give_back(Pool& p, std::size_t bytes) noexcept;
    static void add_wait(Pool& p) noexcept {
        p.waits_.fetch_add(1, std::memory_order_relaxed);
    }
    // Release, as who reuses the slot must see what the grant pass did to it.
    static void sub_wait(Pool& p) noexcept {
        p.waits_.fetch_sub(1, std::memory_order_release);
    }
    static Counts own_totals(Manager& m, std::uint16_t id) noexcept;
    static bool reapable(Manager& m, Pool& p) noexcept;
    static bool take_closed(Manager& m, Pool& p) noexcept;
    static void retire(Manager& m, Pool& p) noexcept;
    static void unlock_after_fork() noexcept;
    static void close(Pool& p, std::uint32_t generation) noexcept;
    static void report_leak(Manager& m, const Pool& p) noexcept;
    static std::size_t path(Manager& m, std::uint16_t id, char* out,
                            std::size_t capacity) noexcept;
};

PoolInternals::Link PoolInternals::link_of(Manager& m,
                                           std::size_t id) noexcept {
    // child() sets both under the lock. The root and the general pool keep
    // theirs.
    Pool& p = ManagerAccess::slot(m, id);
    const bool is_fixed = id <= GENERAL_POOL_ID;
    const std::size_t cur = is_fixed ? 0 : lock(p);
    const Link link{p.generation_.load(std::memory_order_relaxed), p.parent_};
    if (!is_fixed) unlock(p, cur);
    return link;
}

PoolInternals::Snapshot PoolInternals::snapshot(Manager& m) {
    Snapshot s;
    std::size_t n = 0;
    // A slot can be taken again under a pool that came after the count.
    do {
        n = ManagerAccess::slot_count(m);
        s.links.resize(n);
        for (std::size_t i = 0; i < n; ++i) s.links[i] = link_of(m, i);
    } while (ManagerAccess::slot_count(m) != n);
    s.own_bytes.assign(n, 0);
    s.own_blocks.assign(n, 0);
    s.sub_bytes.assign(n, 0);
    s.sub_blocks.assign(n, 0);
    // The sums hold the first read of the counters until the walk ends, because
    // an array of its own can be memory that this read counts.
    for (std::size_t i = 0; i < n; ++i) {
        const Counts before = counters(ManagerAccess::slot(m, i));
        s.sub_bytes[i] = before.bytes;
        s.sub_blocks[i] = before.blocks;
    }
    const auto add = [&](std::size_t id, Counts counts) {
        if (id >= n) return;
        s.own_bytes[id] += counts.bytes;
        s.own_blocks[id] += counts.blocks;
    };
    for_each_count(add);
    for (std::size_t i = 0; i < n; ++i) {
        add(i, settle({std::exchange(s.sub_bytes[i], 0),
                       std::exchange(s.sub_blocks[i], 0)},
                      counters(ManagerAccess::slot(m, i))));
    }
    for (std::size_t i = 0; i < n; ++i)
        s.links[i].is_retaken = !has_same_pool(m, i, s.links[i]);
    // The pools that kept their slots from the first link to the last one were
    // one tree in between, so each walk ends.
    for (std::size_t i = 0; i < n; ++i) {
        if (s.own_bytes[i] == 0 && s.own_blocks[i] == 0) continue;
        const auto add_to = [&](std::size_t a) {
            s.sub_bytes[a] += s.own_bytes[i];
            s.sub_blocks[a] += s.own_blocks[i];
        };
        add_to(ROOT_POOL_ID);
        for (std::size_t a = i; a != ROOT_POOL_ID && !s.links[a].is_retaken;
             a = s.links[a].parent)
            add_to(a);
    }
    for (std::size_t i = 0; i < n; ++i) {
        Pool& p = ManagerAccess::slot(m, i);
        if (s.sub_bytes[i] <= p.peak_.load(std::memory_order_relaxed)) continue;
        if (i == ROOT_POOL_ID) {
            raise(p.peak_, s.sub_bytes[i]);
            continue;
        }
        // child() starts the peak of the next pool of the slot under the lock.
        const std::size_t cur = lock(p);
        if (p.generation_.load(std::memory_order_relaxed) ==
            s.links[i].generation)
            raise(p.peak_, s.sub_bytes[i]);
        unlock(p, cur);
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

// In a forked child, which has one thread. Another thread of the parent can
// have held the lock of a slot, or been halfway through a claim, a close or a
// reuse of one, and nobody ends that here. The states that are left give the
// free slots and the children of each pool.
void ManagerAccess::repair_slots(Manager& m) noexcept {
    const auto add_one = [](std::atomic<std::uint32_t>& count) {
        count.store(count.load(std::memory_order_relaxed) + 1,
                    std::memory_order_relaxed);
    };
    const std::size_t n = slot_count(m);
    for (std::size_t i = 0; i < n; ++i) {
        Pool& p = m.table_[i];
        p.reserved_.store(
            p.reserved_.load(std::memory_order_relaxed) & ~POOL_LOCK,
            std::memory_order_relaxed);
        p.children_.store(0, std::memory_order_relaxed);
        p.open_children_.store(0, std::memory_order_relaxed);
    }
    m.free_head_.fetch_and(~std::uint64_t{0xffff}, std::memory_order_relaxed);
    for (std::size_t i = n; i-- > GENERAL_POOL_ID;) {
        Pool& p = m.table_[i];
        const std::uint32_t state = p.state_.load(std::memory_order_relaxed);
        if (state == STATE_FREE || state == STATE_BUSY) {
            p.state_.store(STATE_FREE, std::memory_order_relaxed);
            push_free(m, *init_slot(m, i));
            continue;
        }
        Pool& parent = m.table_[p.parent_];
        add_one(parent.children_);
        if (state == STATE_CLOSING) {
            p.state_.store(STATE_CLOSED, std::memory_order_relaxed);
        } else if (state != STATE_CLOSED) {
            p.state_.store(STATE_INHERITED, std::memory_order_relaxed);
            add_one(parent.open_children_);
        }
    }
}

Pool* ManagerAccess::reap(Manager& m) noexcept {
    constexpr std::size_t FIRST = GENERAL_POOL_ID + 1;
    const std::size_t n = slot_count(m) - FIRST;
    // Starts at the last slot taken, so the closed pools before it that still
    // hold memory are not looked at again for each claim.
    const std::size_t start = m.reaped_.load(std::memory_order_relaxed);
    for (std::size_t k = 0; k < n; ++k) {
        const std::size_t at = (start + k) % n;
        Pool& p = m.table_[FIRST + at];
        if (p.state_.load(std::memory_order_relaxed) != STATE_CLOSED) continue;
        if (!PoolInternals::take_closed(m, p)) continue;
        m.reaped_.store(static_cast<std::uint32_t>(at),
                        std::memory_order_relaxed);
        return &p;
    }
    return nullptr;
}

// Before the slot counts as used, so who reads slot_count() can read it.
static bool back_slot(Manager& m, const Pool& slot) noexcept {
    return back_sparse(
        &m,
        static_cast<std::size_t>(reinterpret_cast<const char*>(&slot) -
                                 reinterpret_cast<const char*>(&m)),
        sizeof(Pool));
}

Pool* ManagerAccess::claim(Manager& m) noexcept {
    if (std::uint16_t id = pop_free(m); id != 0) return &m.table_[id];
    std::uint32_t n = m.fresh_.load(std::memory_order_relaxed);
    while (n < POOL_SLOTS && back_slot(m, m.table_[n])) {
        if (m.fresh_.compare_exchange_weak(n, n + 1,
                                           std::memory_order_acq_rel)) {
            return init_slot(m, n);
        }
    }
    if (Pool* p = reap(m); p != nullptr) return p;
    // A pool that closed during the search is on the free list.
    const std::uint16_t id = pop_free(m);
    return id != 0 ? &m.table_[id] : nullptr;
}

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

static bool is_exempt(std::size_t pool) noexcept {
    for (const auto& exempt : g_exit_exempt) {
        const std::uint16_t id = exempt.load(std::memory_order_relaxed);
        if (id != 0 && id == pool) return true;
    }
    return false;
}

void ManagerAccess::begin_exit() noexcept {
    if (g_exit_began.exchange(true, std::memory_order_relaxed)) return;
    if (!exit_check_enabled() &&
        !g_exit_report.load(std::memory_order_relaxed) && !debug_enabled())
        return;
    std::size_t hooks = std::min(
        g_exit_hook_count.load(std::memory_order_acquire), EXIT_HOOK_SLOTS);
    while (hooks > 0) {
        void (*hook)() noexcept =
            g_exit_hooks[--hooks].load(std::memory_order_acquire);
        if (hook != nullptr) hook();
    }
    collect_ended_threads();
}

void ManagerAccess::exit_check() noexcept {
    // A process that ended without exit() has no such report.
    if (!g_exit_began.load(std::memory_order_relaxed)) return;
    if (g_exit_ran.exchange(true, std::memory_order_relaxed)) return;
    const bool check = exit_check_enabled();
    const bool summary = g_exit_report.load(std::memory_order_relaxed);
    const bool sites = debug_enabled();
    if (!check && !summary && !sites) return;
    collect_ended_threads();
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
    // A debug free can leave the calling thread system credit.
    if (active_backend() == Backend::System) system_return_credit();
    std::ptrdiff_t live = attrib_live_total() - exported_total(m);
    for (const auto& exempt : g_exit_exempt) {
        const std::uint16_t id = exempt.load(std::memory_order_relaxed);
        if (id != 0) live -= PoolInternals::own_totals(m, id).bytes;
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
        const Counts held =
            PoolInternals::own_totals(m, static_cast<std::uint16_t>(i));
        if (held.is_zero() || is_exempt(i)) continue;
        char where[REPORT_BYTES / 2];
        std::size_t size = PoolInternals::path(m, static_cast<std::uint16_t>(i),
                                               where, sizeof(where) - 1);
        where[size] = '\0';
        n = std::snprintf(text, sizeof(text),
                          "dftracer-utils memory: leak: pool %s holds %lld "
                          "bytes in %lld blocks\n",
                          where, static_cast<long long>(held.bytes),
                          static_cast<long long>(held.blocks));
        report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                            sizeof(text) - 1)});
    }
    if (debug_enabled()) report_sites(m, DEBUG_ALL_POOLS);
    end_process(constants::EXIT_CHECK_STATUS);
}

void rearm_exit_check() noexcept {
    if (!at_library_end([] { ManagerAccess::exit_check(); }) ||
        !at_process_exit([] { ManagerAccess::begin_exit(); })) {
        abort_with("dftracer-utils memory: cannot register exit hook\n");
    }
}

static void register_exit_hook() noexcept {
    if (!g_exit_hook.exchange(true, std::memory_order_relaxed))
        rearm_exit_check();
}

void set_exit_check(bool enabled) noexcept {
    g_exit_check.store(enabled ? ExitCheck::On : ExitCheck::Off,
                       std::memory_order_relaxed);
    if (enabled) register_exit_hook();
}

/// The variable decides only what no call of set_exit_check() did.
static void set_exit_check_from_env() noexcept {
    ExitCheck unset = ExitCheck::Unset;
    if (exit_check_env() &&
        g_exit_check.compare_exchange_strong(unset, ExitCheck::On,
                                             std::memory_order_relaxed))
        register_exit_hook();
}

bool exit_check_enabled() noexcept {
    return g_exit_check.load(std::memory_order_relaxed) == ExitCheck::On;
}

void exempt_from_exit_check(Pool& pool) noexcept {
    for (auto& exempt : g_exit_exempt) {
        std::uint16_t free = 0;
        if (exempt.compare_exchange_strong(free, PoolAccess::id(pool),
                                           std::memory_order_relaxed))
            return;
    }
    abort_with("dftracer-utils memory: too many pools without exit check\n");
}

void run_for_process(void (*make)(void*), void* arg) {
    Manager& manager = Manager::get();
    alignas(PoolHandle) static unsigned char storage[sizeof(PoolHandle)];
    static Pool* const pool = [&manager] {
        auto* handle = new (storage)
            PoolHandle(manager.root().child("process", PoolKind::Results));
        if (handle->get() == nullptr)
            abort_with("dftracer-utils memory: no pool is left\n");
        exempt_from_exit_check(**handle);
        return handle->get();
    }();
    const Scope scope(*pool);
    make(arg);
}

void set_exit_report(bool enabled) noexcept {
    g_exit_report.store(enabled, std::memory_order_relaxed);
    if (enabled) register_exit_hook();
}

std::uint32_t fork_count() noexcept {
    return g_forks.load(std::memory_order_relaxed);
}

void add_exit_hook(void (*hook)() noexcept) noexcept {
    std::size_t slot =
        g_exit_hook_count.fetch_add(1, std::memory_order_acq_rel);
    if (slot >= EXIT_HOOK_SLOTS) {
        abort_with("dftracer-utils memory: too many exit hooks\n");
    }
    g_exit_hooks[slot].store(hook, std::memory_order_release);
}

void add_fork_hook(void (*hook)() noexcept) noexcept {
    const std::size_t slot =
        g_fork_hook_count.fetch_add(1, std::memory_order_acq_rel);
    if (slot >= FORK_HOOK_SLOTS) {
        abort_with("dftracer-utils memory: too many fork hooks\n");
    }
    g_fork_hooks[slot].store(hook, std::memory_order_release);
}

namespace {

constinit Once g_fork_once;

void register_fork_hook() noexcept {
    if (!on_fork(nullptr, nullptr, PoolInternals::unlock_after_fork)) {
        abort_with("dftracer-utils memory: cannot register the fork hook\n");
    }
}

}  // namespace

void install_fork_hooks() noexcept {
    install_system_fork_hooks();
    install_page_fork_hooks();
    g_fork_once.run(register_fork_hook);
}

// The fork hook is in place before the manager is published, so no fork can
// copy a pool lock that the child keeps. With no manager the hook does
// nothing.
Manager* ManagerAccess::create() noexcept {
    g_fork_once.run(register_fork_hook);
    constexpr std::size_t entry_align = alignof(ReclaimEntry);
    std::size_t header =
        (sizeof(Manager) + TABLE_ALIGN - 1) & ~(TABLE_ALIGN - 1);
    std::size_t pools =
        (POOL_SLOTS * sizeof(Pool) + entry_align - 1) & ~(entry_align - 1);
    std::size_t bytes = header + pools +
                        RECLAIMER_SLOTS * sizeof(ReclaimEntry) +
                        EXTERNAL_SLOTS * sizeof(ExternalEntry);
    const std::size_t tail = header + pools;
    void* raw = map_sparse(bytes);
    if (raw == nullptr ||
        !back_sparse(raw, 0, header + (GENERAL_POOL_ID + 1) * sizeof(Pool)) ||
        !back_sparse(raw, tail, bytes - tail)) {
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
        unmap_sparse(raw, bytes);
        return expected;
    }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::ManagerMade);
#endif
    set_exit_check_from_env();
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

// Moves the counts @p word of @p from to where @p add puts them. A read during
// the move may show too few bytes or too many blocks, never the opposite: too
// many bytes refuse work that fits, and too few blocks give away the slot of a
// pool that still holds one. So new bytes and freed blocks leave the old place
// first, and the others leave it last.
template <class Add>
static void attrib_move(AttribEntry& from, std::int64_t word,
                        Add add) noexcept {
    const std::int64_t last =
        std::min<std::int64_t>(attrib_bytes(word), 0) +
        std::max<std::int64_t>(attrib_blocks(word), 0) * ATTRIB_BLOCK;
    from.word.store(last, std::memory_order_release);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CountMoving);
#endif
    add();
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CountMoving);
#endif
    from.word.store(0, std::memory_order_release);
}

void attrib_flush(AttribEntry& entry) noexcept {
    std::int64_t word = entry.word.load(std::memory_order_relaxed);
    if (word == 0) return;
    Pool& p = ManagerAccess::slot(Manager::get(),
                                  entry.id.load(std::memory_order_relaxed));
    attrib_move(entry, word, [&] {
        PoolInternals::credit(p, attrib_bytes(word), attrib_blocks(word));
    });
}

void attrib_direct(std::uint16_t id, std::ptrdiff_t bytes,
                   std::ptrdiff_t blocks) noexcept {
    PoolInternals::credit(ManagerAccess::slot(Manager::get(), id), bytes,
                          blocks);
}

void attrib_switch(AttribEntry& entry, std::uint16_t id) noexcept {
    attrib_flush(entry);
    entry.id.store(id, std::memory_order_release);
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
        attrib_move(hot, word, [&] {
            park.word.store(parked, std::memory_order_release);
        });
        std::int64_t bytes = attrib_bytes(parked);
        if (bytes >= ATTRIB_FLUSH_BYTES || bytes <= -ATTRIB_FLUSH_BYTES)
            attrib_flush(park);
    }
    hot.id.store(id, std::memory_order_release);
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
    const std::size_t n = ManagerAccess::slot_count(m);
    const auto pools = [&] {
        Counts total;
        for (std::size_t i = 0; i < n; ++i)
            total += PoolInternals::counters(ManagerAccess::slot(m, i));
        return total;
    };
    const Counts before = pools();
    Counts cached;
    for_each_count([&](std::uint32_t, Counts counts) { cached += counts; });
    return cached.bytes + settle(before, pools()).bytes;
}

Manager& Manager::get() noexcept {
    Manager* m = g_manager.load(std::memory_order_acquire);
    if (m == nullptr) [[unlikely]]
        m = ManagerAccess::create();
    return *m;
}

Pool& Manager::root() noexcept { return table_[ROOT_POOL_ID]; }

Pool& Manager::general() noexcept { return table_[GENERAL_POOL_ID]; }

std::size_t ManagerAccess::resolved_budget() noexcept {
    const std::uint64_t resolved = automatic_budget();
    return resolved >= std::numeric_limits<std::size_t>::max()
               ? std::numeric_limits<std::size_t>::max()
               : static_cast<std::size_t>(resolved);
}

// Inside begin_settings() and end_settings(). The caller resolves a zero
// before, so no reader sees a zero budget and no file is read in the change.
// `asked` is the value before that, stored first: a fork in between leaves the
// child to resolve it again.
void ManagerAccess::store_budget(Manager& m, std::size_t bytes,
                                 std::size_t asked) noexcept {
    set_process_budget(asked);
    m.budget_.store(bytes, std::memory_order_release);
    set_map_budget(bytes);
}

void ManagerAccess::resolve_again(Manager& m) noexcept {
    const auto asked = static_cast<std::size_t>(process_budget());
    m.budget_.store(asked, std::memory_order_relaxed);
    set_map_budget(asked);
}

std::size_t ManagerAccess::headroom_of(std::size_t budget,
                                       std::size_t configured) noexcept {
    if (configured != 0) return configured;
    std::uint64_t share = static_cast<std::uint64_t>(budget) / 100 *
                          constants::SPILL_HEADROOM_PERCENT;
    return static_cast<std::size_t>(
        std::max(share, constants::SPILL_HEADROOM_MIN_BYTES));
}

// False only when a change runs. A zero budget is resolved before the count is
// read, so both values come from one state. The data loads acquire the release
// stores of a change, so a load that sees a change's value makes the second
// count read see the change begin.
bool ManagerAccess::read_settings(Manager& m, Settings& out) noexcept {
    if (m.budget_.load(std::memory_order_relaxed) == 0) [[unlikely]] {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::BudgetUnset);
#endif
        m.budget();
    }
    const std::uint64_t seq = g_settings_seq.load(std::memory_order_acquire);
    if ((seq & 1) != 0) return false;
    const std::size_t budget = m.budget_.load(std::memory_order_acquire);
    const std::size_t headroom =
        m.spill_headroom_.load(std::memory_order_acquire);
    if (g_settings_seq.load(std::memory_order_relaxed) != seq) return false;
    out = {budget, headroom_of(budget, headroom)};
    return true;
}

// A change stores a few words and runs no call that waits, so the wait is
// short.
ManagerAccess::Settings ManagerAccess::settings(Manager& m) noexcept {
    Settings s;
    while (!read_settings(m, s)) yield_thread();
    return s;
}

// One change at a time: the count goes odd only from even.
std::uint64_t ManagerAccess::begin_settings() noexcept {
    std::uint64_t seq = g_settings_seq.load(std::memory_order_relaxed);
    while (true) {
        if ((seq & 1) != 0) {
            yield_thread();
            seq = g_settings_seq.load(std::memory_order_relaxed);
            continue;
        }
        if (g_settings_seq.compare_exchange_weak(seq, seq + 1,
                                                 std::memory_order_acquire,
                                                 std::memory_order_relaxed)) {
            return seq + 1;
        }
    }
}

void ManagerAccess::end_settings(std::uint64_t seq) noexcept {
    g_settings_seq.store(seq + 1, std::memory_order_release);
}

std::size_t Manager::budget() noexcept {
    std::size_t b = budget_.load(std::memory_order_relaxed);
    if (b != 0) return b;
    b = ManagerAccess::resolved_budget();
    std::size_t expected = 0;
    budget_.compare_exchange_strong(expected, b, std::memory_order_relaxed);
    b = budget_.load(std::memory_order_relaxed);
    set_map_budget(b);
    return b;
}

void Manager::set_budget(std::size_t bytes) noexcept {
    const std::size_t b = bytes != 0 ? bytes : ManagerAccess::resolved_budget();
    const std::uint64_t seq = ManagerAccess::begin_settings();
    ManagerAccess::store_budget(*this, b, bytes);
    ManagerAccess::end_settings(seq);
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
    return ManagerAccess::settings(*this).spill_headroom;
}

std::size_t ManagerAccess::limit(Manager& m) noexcept {
    std::size_t limit = m.limit_.load(std::memory_order_relaxed);
    if (limit != 0) return limit;
    limit = read_limit();
    m.limit_.store(limit, std::memory_order_relaxed);
    return limit;
}

// Allocates nothing through this library, so the first hard_cap() read can
// resolve the default from any allocation. The memory of the machine, not the
// free part: what is free at one moment says little about what the process may
// need, and the cap ends a process that passes it.
std::size_t default_hard_cap() noexcept {
    std::size_t limit = read_process_limit();
    if (limit == 0) limit = read_physical_memory();
    if (limit == 0) limit = read_free_memory();
    return limit / 100 * constants::DEFAULT_HARD_CAP_PERCENT;
}

// The bytes that take cap room whatever was admitted. The default cap is a
// share of the machine or the job, so files in RAM count there. A cap that a
// caller set is about the heap alone.
std::size_t ManagerAccess::under_cap(const Manager& m) noexcept {
    const std::size_t backed = backed_total();
    return configured_hard_cap() == 0 ? add_sat(backed, counted_total(m))
                                      : backed;
}

// True when those, @p open admitted bytes and @p bytes more fit @p cap.
bool ManagerAccess::fits_beside_backed(const Manager& m, std::size_t open,
                                       std::size_t bytes,
                                       std::size_t cap) noexcept {
    const std::size_t used = under_cap(m);
    return used <= cap && open <= cap - used && bytes <= cap - used - open;
}

std::size_t ManagerAccess::counted_total(const Manager& m) noexcept {
    return sum_slots([&](std::size_t i) {
        return m.externals_[i].counted.load(std::memory_order_relaxed);
    });
}

std::size_t ManagerAccess::reported_total(const Manager& m) noexcept {
    return sum_slots([&](std::size_t i) {
        return m.externals_[i].reported.load(std::memory_order_relaxed);
    });
}

// What the counted external bytes and @p extra, the root's own total, pass
// @p budget by. Each term meets the room the ones before it left, so no sum
// wraps. The excess saturates, and @p past says it passed the whole range,
// so no headroom covers it.
std::size_t ManagerAccess::root_over(const Manager& m, std::size_t budget,
                                     std::size_t extra, bool& past) noexcept {
    std::size_t room = budget;
    std::size_t over = 0;
    past = false;
    auto take = [&](std::size_t x) {
        if (x <= room) {
            room -= x;
            return;
        }
        const std::size_t more = x - room;
        if (over > std::numeric_limits<std::size_t>::max() - more) past = true;
        over = add_sat(over, more);
        room = 0;
    };
    const std::size_t used = g_external_fresh.load(std::memory_order_acquire);
    for (std::size_t i = 0; i < used; ++i) {
        take(m.externals_[i].counted.load(std::memory_order_relaxed));
    }
    take(extra);
    return over;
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
        // A process with no file left to open cannot read them, and 0 would
        // look like an empty process, so the last readings stay.
        if (const std::size_t bytes = read_process_memory(); bytes != 0)
            m.measured_.store(bytes, std::memory_order_relaxed);
        if (const std::size_t bytes = read_limit_memory(); bytes != 0)
            m.limit_used_.store(bytes, std::memory_order_relaxed);
        m.next_sample_ms_.store(now + constants::PRESSURE_SAMPLE_MS,
                                std::memory_order_relaxed);
    }
    m.dirty_.store(false, std::memory_order_relaxed);
    const std::size_t pools = std::max(heap_reserved(), m.root().reserved());
    bool past = false;
    const bool over_budget = root_over(m, m.budget(), pools, past) > 0;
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
    out.external = add_sat(counted, ManagerAccess::reported_total(*this));
    out.measured = measured_.load(std::memory_order_relaxed);
    out.limit_used = limit_used_.load(std::memory_order_relaxed);
    const std::size_t ours = add_sat(out.reserved, counted);
    out.unattributed = out.measured > ours ? out.measured - ours : 0;
    out.limit = ManagerAccess::limit(*this);
    return out;
}

// The budget and the headrooms are one change that readers take whole, and
// every setting is stored before the one wake. The files the budget and the
// limit come from are read before the change.
void ManagerAccess::apply(Manager& m, const Config& config) noexcept {
    const std::size_t budget =
        config.budget != 0 ? config.budget : resolved_budget();
    m.limit_.store(0, std::memory_order_relaxed);
    limit(m);
    const std::size_t default_cap =
        config.hard_cap == 0 ? default_hard_cap() : 0;
    const std::uint64_t seq = begin_settings();
    if (config.hard_cap == NO_HARD_CAP) {
        set_hard_cap(0);
    } else if (config.hard_cap != 0) {
        set_hard_cap(config.hard_cap);
    } else {
        set_default_hard_cap(default_cap);
    }
    set_configured_hard_cap(config.hard_cap);
    store_budget(m, budget, config.budget);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::SettingsBudget);
#endif
    m.limit_headroom_.store(config.limit_headroom, std::memory_order_release);
    m.spill_headroom_.store(config.spill_headroom, std::memory_order_release);
    end_settings(seq);
    mark_dirty(m);
    wake(m);
}

Config ManagerAccess::asked(const Manager& m) noexcept {
    Config out;
    out.backend = active_backend();
    out.decay_ms = decay_ms();
    while (true) {
        const std::uint64_t seq =
            g_settings_seq.load(std::memory_order_acquire);
        out.budget = process_budget();
        out.hard_cap = configured_hard_cap();
        out.limit_headroom = m.limit_headroom_.load(std::memory_order_acquire);
        out.spill_headroom = m.spill_headroom_.load(std::memory_order_acquire);
        if ((seq & 1) == 0 &&
            g_settings_seq.load(std::memory_order_relaxed) == seq)
            return out;
        yield_thread();
    }
}

void Manager::trim(Mode mode) noexcept { detail::trim(mode); }

Reporter set_reporter(Reporter reporter) noexcept {
    return g_reporter.exchange(reporter, std::memory_order_acq_rel);
}

void report_line(std::string_view line) noexcept { report(line); }

Pool& current_pool() {
    return ManagerAccess::slot(Manager::get(), attrib_fast().scope);
}

Scope::Scope(Pool& pool) noexcept
    : cache_(&attrib_fast()),
      previous_user_(cache_->user),
      previous_(cache_->scope),
      previous_tag_id_(cache_->tag_id),
      previous_generation_(cache_->tag_generation) {
    if (PoolAccess::id(pool) != previous_) {
        attrib_set_scope(*cache_, PoolAccess::id(pool));
    } else {
        // The cached generation can be of an older pool of this slot.
        cache_->tag_id = 0xffff;
    }
}

Scope::Scope(Pool& pool, void* user) noexcept : Scope(pool) {
    cache_->user = user;
}

Scope::~Scope() {
    cache_->user = previous_user_;
    if (cache_->scope != previous_) attrib_set_scope(*cache_, previous_);
    cache_->tag_id = previous_tag_id_;
    cache_->tag_generation = previous_generation_;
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

// A thread already in the slot is checked too: the pool of the tag can have
// closed and a newer one can have its slot. The cache keeps the generation it
// found, so the next child task does not read it.
static void enter_tag(AttribCache& cache, PoolTag tag) noexcept {
    // The general pool never closes.
    if (tag.id == GENERAL_POOL_ID && cache.scope == tag.id) return;
    Manager& m = Manager::get();
    if (tag.id < ManagerAccess::slot_count(m)) {
        const Pool& p = ManagerAccess::slot(m, tag.id);
        // The acquire of the open state orders the generation read after it.
        if (PoolInternals::is_open(p) &&
            PoolAccess::generation(p) == tag.generation) {
            if (cache.scope != tag.id) attrib_set_scope(cache, tag.id);
            cache.tag_generation = tag.generation;
            cache.tag_id = tag.id;
            return;
        }
    }
    if (cache.scope != GENERAL_POOL_ID)
        attrib_set_scope(cache, GENERAL_POOL_ID);
}

void enter_task(TaskTag tag) noexcept {
    AttribCache& cache = attrib_fast();
    cache.user = tag.user;
    enter_tag(cache, tag.pool);
}

void* task_user() noexcept { return attrib_fast().user; }

void set_task_user(void* user) noexcept { attrib_fast().user = user; }

void enter_pool(PoolTag tag) noexcept { enter_tag(attrib_fast(), tag); }

// The one rule of a level: @p n more bytes on @p cur reserved at @p p. The
// width bound comes before the sum, so a sum never passes MAX_RESERVED and
// never reaches the lock bit.
Status PoolInternals::level_fits(Manager& m, const Pool& p, const Bound& bound,
                                 std::size_t cur, std::size_t n,
                                 std::size_t slack,
                                 std::size_t& shortfall) noexcept {
    // The excess is the shortfall: a release can end it. A request no release
    // can end fails never_fits() first.
    if (cur > MAX_RESERVED || n > MAX_RESERVED - cur) {
        shortfall = cur > MAX_RESERVED ? n : n - (MAX_RESERVED - cur);
        return Status::OverBudget;
    }
    if (slack == PAST_BUDGET) return Status::Ok;
    const std::size_t next = cur + n;
    // The root has no limit, as no call sets one: its bound is the budget.
    if (!bound.is_root) {
        const std::size_t limit = p.limit_.load(std::memory_order_relaxed);
        if (limit != 0 && next > limit) {
            shortfall = next - limit;
            return Status::OverBudget;
        }
        return Status::Ok;
    }
    std::size_t over = 0;
    bool past = false;
    if (bound.external) {
        over = ManagerAccess::root_over(m, bound.budget, next, past);
    } else if (next > bound.budget) {
        over = next - bound.budget;
    }
    if (!past && over <= slack) return Status::Ok;
    shortfall = over;
    return Status::OverBudget;
}

// The room a reservation meets: the fallible cap it read once, or NO_CAP.
std::size_t reservation_cap() noexcept {
    const Limit limit = limit_for(true);
    return limit.hard == 0 ? NO_CAP : std::min(limit.hard, limit.fallible);
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
std::ptrdiff_t pool_charged(const Pool& pool) noexcept {
    return PoolInternals::charged(pool);
}
#endif

/// Bit 63 of a non-root pool's reserved_ is its lock; the pool's charge in its
/// parent changes only under it. The root takes no lock. Lock order: the grant
/// protocol (granting_, again_), a pool, its parent. Under a pool lock nothing
/// wakes or grants waiters, trims pages, meets the cap, posts reclaim requests,
/// runs resume callbacks or reads the budget. Only reservations, releases, the
/// reuse of a closed slot and the statistics take it, never an allocation.
std::size_t PoolInternals::lock(Pool& p) noexcept {
    std::size_t cur = p.reserved_.load(std::memory_order_relaxed);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    bool waited = false;
#endif
    while (true) {
        if ((cur & POOL_LOCK) == 0) {
            if (p.reserved_.compare_exchange_weak(cur, cur | POOL_LOCK,
                                                  std::memory_order_acquire,
                                                  std::memory_order_relaxed)) {
                return cur;
            }
            continue;
        }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        if (!waited) {
            waited = true;
            cap_probe(CapProbe::PoolLockWait);
        }
#endif
        for (int i = 0; i < LOCK_SPINS && (cur & POOL_LOCK) != 0; ++i)
            cur = p.reserved_.load(std::memory_order_relaxed);
        if ((cur & POOL_LOCK) != 0) {
            yield_thread();
            cur = p.reserved_.load(std::memory_order_relaxed);
        }
    }
}

void PoolInternals::unlock(Pool& p, std::size_t reserved) noexcept {
    p.reserved_.store(reserved, std::memory_order_release);
}

// Parent first: the parent admits the rounded change while the pool holds its
// lock, and a refusal anywhere leaves every level as it was. A change inside
// one rounding step swaps the whole word with no lock, which is exact because
// quantize() is nondecreasing and the charge stays quantize(reserved).
Admit PoolInternals::grow(Manager& m, Pool& p, std::size_t n,
                          std::size_t budget, std::size_t slack) noexcept {
    std::size_t shortfall = 0;
    std::size_t cur = p.reserved_.load(std::memory_order_relaxed);
    if (p.id_ == ROOT_POOL_ID) {
        do {
            if (Status fits = level_fits(m, p, Bound{true, budget}, cur, n,
                                         slack, shortfall);
                fits != Status::Ok)
                return {fits, shortfall};
        } while (!p.reserved_.compare_exchange_weak(cur, cur + n,
                                                    std::memory_order_relaxed));
        return {Status::Ok, 0};
    }
    while ((cur & POOL_LOCK) == 0 &&
           level_fits(m, p, Bound{}, cur, n, slack, shortfall) == Status::Ok &&
           quantize(cur + n) == quantize(cur)) {
        if (p.reserved_.compare_exchange_weak(cur, cur + n,
                                              std::memory_order_relaxed)) {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
            cap_probe(CapProbe::PoolFast);
#endif
            return {Status::Ok, 0};
        }
    }
    cur = lock(p);
    if (Status fits = level_fits(m, p, Bound{}, cur, n, slack, shortfall);
        fits != Status::Ok) {
        unlock(p, cur);
        return {fits, shortfall, false, p.id_};
    }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::PoolAdmit);
#endif
    const std::size_t next = cur + n;
    const std::size_t want = quantize(next);
    const auto charged =
        static_cast<std::size_t>(p.charged_.load(std::memory_order_relaxed));
    if (want > charged) {
        const Admit up = grow(m, ManagerAccess::slot(m, p.parent_),
                              want - charged, budget, slack);
        if (up.status != Status::Ok) {
            unlock(p, cur);
            return up;
        }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::PoolCharged);
#endif
        p.charged_.store(static_cast<std::ptrdiff_t>(want),
                         std::memory_order_relaxed);
    }
    unlock(p, next);
    return {Status::Ok, 0};
}

// A give-back meets no bound. The pool shows its own total first, then the
// parent drops the rounded change, so a reader sees at most an over-count.
void PoolInternals::shrink(Manager& m, Pool& p, std::size_t n) noexcept {
    if (p.id_ == ROOT_POOL_ID) {
        p.reserved_.fetch_sub(n, std::memory_order_relaxed);
        return;
    }
    std::size_t cur = p.reserved_.load(std::memory_order_relaxed);
    while ((cur & POOL_LOCK) == 0 && quantize(cur - n) == quantize(cur)) {
        if (p.reserved_.compare_exchange_weak(cur, cur - n,
                                              std::memory_order_relaxed)) {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
            cap_probe(CapProbe::PoolFast);
#endif
            return;
        }
    }
    cur = lock(p);
    const std::size_t next = cur - n;
    const std::size_t want = quantize(next);
    const auto charged =
        static_cast<std::size_t>(p.charged_.load(std::memory_order_relaxed));
    if (charged > want) {
        p.charged_.store(static_cast<std::ptrdiff_t>(want),
                         std::memory_order_relaxed);
        p.reserved_.store(next | POOL_LOCK, std::memory_order_relaxed);
        shrink(m, ManagerAccess::slot(m, p.parent_), charged - want);
    }
    unlock(p, next);
}

// The one level rule on an empty tree: the rounded charge each level passes
// up against every limit, the width and the root budget with @p slack, the
// slack the caller's write path may use. External bytes can go, so the root
// meets the budget alone. A request that fails it waits for no release.
bool PoolInternals::never_fits(Manager& m, const Pool& p, std::size_t bytes,
                               std::size_t budget, std::size_t slack) noexcept {
    if (bytes > static_cast<std::size_t>(
                    std::numeric_limits<std::ptrdiff_t>::max() / 2)) {
        return true;
    }
    std::size_t n = bytes;
    for (const Pool* a = &p;; a = &ManagerAccess::slot(m, a->parent_)) {
        const bool is_root = a->id_ == ROOT_POOL_ID;
        std::size_t shortfall = 0;
        if (level_fits(m, *a, Bound{is_root, budget, false}, 0, n, slack,
                       shortfall) != Status::Ok)
            return true;
        if (is_root) return false;
        n = quantize(n);
    }
}

// The exact bytes of every open reservation, beside the backed bytes, meet
// @p cap in one swap; pool rounding never counts here. A backing drawn
// between the backed read and the swap can pass the cap by the draws in
// flight; each draw still meets the hard cap itself.
Status PoolInternals::admit_cap(Manager& m, std::size_t bytes,
                                std::size_t cap) noexcept {
    std::size_t cur = m.admitted_.load(std::memory_order_relaxed);
    do {
        if (cur > std::numeric_limits<std::size_t>::max() - bytes)
            return Status::OverBudget;
        if (cap != NO_CAP &&
            !ManagerAccess::fits_beside_backed(m, cur, bytes, cap))
            return Status::OverCap;
    } while (!m.admitted_.compare_exchange_weak(cur, cur + bytes,
                                                std::memory_order_relaxed));
    return Status::Ok;
}

// The verdict grow() would give @p bytes as the tree stands, read with no
// lock: each level meets the change in rounding the level below passes up,
// and a zero change ends the walk. It picks the cause of a cap refusal. Only
// the levels of @p bounds can refuse.
Admit PoolInternals::pool_verdict(Manager& m, const Pool& p, std::size_t bytes,
                                  std::size_t budget, std::size_t slack,
                                  std::uint8_t bounds) noexcept {
    std::size_t n = bytes;
    const Pool* a = &p;
    // A pool that closed meanwhile can have its slot in a chain of new pools.
    for (std::size_t depth = 0; depth < POOL_SLOTS;
         ++depth, a = &ManagerAccess::slot(m, a->parent_)) {
        const std::size_t cur =
            a->reserved_.load(std::memory_order_relaxed) & ~POOL_LOCK;
        const bool is_root = a->id_ == ROOT_POOL_ID;
        std::size_t shortfall = 0;
        const bool can_refuse =
            (bounds & (is_root ? BOUND_BUDGET : BOUND_POOL)) != 0;
        if (Status fits = can_refuse ? level_fits(m, *a, Bound{is_root, budget},
                                                  cur, n, slack, shortfall)
                                     : Status::Ok;
            fits != Status::Ok)
            return {fits, shortfall, false, a->id_};
        if (is_root) return {Status::Ok, 0};
        n = quantize(cur + n) - quantize(cur);
        if (n == 0) return {Status::Ok, 0};
    }
    return {Status::OverBudget, 0};
}

// The caller read @p cap and @p budget, before any pool lock, and ruled out a
// request past the whole cap and never_fits(). A cap refusal the pool tree
// would admit is transient. A pool refusal gives the cap bytes back; the
// caller, outside the grant protocol, wakes.
Admit PoolInternals::add_capped(Manager& m, Pool& p, std::size_t bytes,
                                std::size_t cap, std::size_t budget,
                                std::size_t slack, bool can_trim) noexcept {
    Status admitted = admit_cap(m, bytes, cap);
    if (can_trim && admitted == Status::OverCap) {
        trim(Mode::All);
        admitted = admit_cap(m, bytes, cap);
    }
    if (admitted == Status::OverCap) {
        const Admit pool = pool_verdict(m, p, bytes, budget, slack);
        if (pool.status != Status::Ok) return pool;
        return {Status::OverCap, 0, true};
    }
    if (admitted != Status::Ok) return {admitted, 0};
    const Admit admit = grow(m, p, bytes, budget, slack);
    if (admit.status != Status::Ok)
        m.admitted_.fetch_sub(bytes, std::memory_order_relaxed);
    return admit;
}

// One try of @p bytes at @p p with the cap @p cap and the settings @p s, each
// read once for it. The whole cap comes first, then the pool tree on an empty
// tree, so a request no release can fit names the cap when it passes both.
Admit PoolInternals::attempt(Manager& m, Pool& p, std::size_t bytes,
                             std::size_t cap, const ManagerAccess::Settings& s,
                             std::size_t slack, bool can_trim) noexcept {
    if (cap != NO_CAP && bytes > cap) return {Status::OverCap, 0};
    if (never_fits(m, p, bytes, s.budget, slack))
        return {Status::OverBudget, 0};
    return add_capped(m, p, bytes, cap, s.budget, slack, can_trim);
}

// The cap, then the settings: a settings change between the two reads is in
// the verdict.
Admit PoolInternals::attempt(Manager& m, Pool& p, std::size_t bytes,
                             bool can_trim) noexcept {
    const std::size_t cap = reservation_cap();
    const ManagerAccess::Settings s = ManagerAccess::settings(m);
    return attempt(m, p, bytes, cap, s, slack_of(p, s), can_trim);
}

// The bytes that must go before @p bytes more fit @p cap.
static std::size_t cap_shortage(std::size_t bytes, std::size_t cap) noexcept {
    const Manager& m = Manager::get();
    const std::size_t need = add_sat(
        add_sat(ManagerAccess::under_cap(m), ManagerAccess::admitted(m)),
        bytes);
    return need > cap ? need - cap : 0;
}

bool retry_with_caches(std::size_t bytes, CapTry is_refused,
                       void* context) noexcept {
    // Read before the try: a cache that is gone by then gave its room before.
    const bool has_caches = g_cache_count.load(std::memory_order_acquire) != 0;
    // No room that comes back helps a request past the whole cap.
    if (trim_for_room(bytes <= reservation_cap(), is_refused, context))
        return true;
    if (!has_caches) return false;
    const CacheTable table;
    // The wait for the table can be long, and other threads freed memory
    // meanwhile.
    trim(Mode::All);
    if (!is_refused(context)) return true;
    // The wait for the table can be long, so a read before it can be old.
    const std::size_t cap = reservation_cap();
    if (cap == NO_CAP || bytes > cap) return false;
    // Blocks that go can share a heap page with blocks that stay, so what a
    // cache gives can be more than what comes back.
    for (std::size_t least = CACHE_GIVE_MIN;; least *= 2) {
        if (table.give(std::max(least, cap_shortage(bytes, cap))) == 0)
            return false;
        trim(Mode::All);
        if (!is_refused(context)) return true;
        if (least > cap / 2) return false;
    }
}

bool make_cap_room(std::size_t bytes) noexcept {
    if (cap_shortage(bytes, reservation_cap()) == 0) return true;
    return retry_with_caches(
        bytes,
        [](void* context) noexcept {
            return cap_shortage(*static_cast<const std::size_t*>(context),
                                reservation_cap()) != 0;
        },
        &bytes);
}

// A refusal a release can end tries once more. A cap refusal that holds
// through both tries comes back transient: other requests hold the cap room,
// and their release or refusal wakes.
Admit PoolInternals::reserve(Manager& m, Pool& p, std::size_t bytes,
                             const ReclaimEntry* own) noexcept {
    const bool reclaiming = p.reclaiming_.load(std::memory_order_relaxed) != 0;
    Admit admit = attempt(m, p, bytes);
    if (admit.status == Status::Ok ||
        !(admit.transient || (admit.shortfall != 0 && !reclaiming))) {
        return admit;
    }
    std::size_t posted = 0;
    if (admit.shortfall != 0 && !reclaiming)
        posted = ManagerAccess::post_requests(m, p, admit, own);
    struct Retry {
        Manager& m;
        Pool& p;
        std::size_t bytes;
        Admit& admit;
    } retry{m, p, bytes, admit};
    retry_with_caches(
        bytes,
        [](void* context) noexcept {
            const Retry& r = *static_cast<Retry*>(context);
            // retry_with_caches() trims.
            r.admit = attempt(r.m, r.p, r.bytes, false);
            return r.admit.transient;
        },
        &retry);
    if (admit.status != Status::Ok && admit.shortfall != 0 && posted != 0)
        admit.status = Status::Pending;
    return admit;
}

std::vector<std::size_t> PoolInternals::adopted_by(Manager& m,
                                                   const Snapshot& s) {
    std::vector<std::size_t> adopted(s.sub_bytes.size(), 0);
    for (std::size_t i = GENERAL_POOL_ID + 1; i < s.sub_bytes.size(); ++i) {
        if (s.sub_bytes[i] <= 0) continue;
        Pool& c = ManagerAccess::slot(m, i);
        const std::size_t cur = lock(c);
        const bool is_adopted =
            c.generation_.load(std::memory_order_relaxed) ==
                s.links[i].generation &&
            c.state_.load(std::memory_order_acquire) == STATE_CLOSED &&
            c.kind() == PoolKind::Results;
        unlock(c, cur);
        if (is_adopted)
            adopted[s.links[i].parent] += clamp_size(s.sub_bytes[i]);
    }
    return adopted;
}

// The exact bytes leave the cap's count once, after the pool tree.
void PoolInternals::uncharge(Manager& m, Pool& p, std::size_t bytes) noexcept {
    shrink(m, p, bytes);
    m.admitted_.fetch_sub(bytes, std::memory_order_relaxed);
    ManagerAccess::mark_dirty(m);
}

DFTRACER_UTILS_NOINLINE Pool* PoolInternals::claim_forked(
    Pool* p, std::size_t bytes) noexcept {
    g_own.fetch_add(bytes, std::memory_order_relaxed);
    return tagged(p);
}

// The holder of a reservation from before a fork is alive in the child when it
// changes it, so its bytes count as the child's own from then on.
void PoolInternals::own_inherited(Pool*& held, std::size_t bytes) noexcept {
    if (held == nullptr || held == tagged(held)) return;
    held = tagged(held);
    g_own.fetch_add(bytes, std::memory_order_relaxed);
    g_inherited.fetch_sub(bytes, std::memory_order_relaxed);
}

// Marks a release before its bytes go: a pass that finds them gone sees the
// mark. @p waiters is the word the caller read.
void PoolInternals::mark_release(std::uint32_t waiters) noexcept {
    if ((waiters & ~FORKED) == 0) return;
    g_released.store(true, std::memory_order_relaxed);
    full_fence();
}

// The bytes stay in the tree, so only the cap gets room. @p all is what the
// promise has.
void PoolInternals::to_held(Pool*& promised, std::size_t all,
                            std::size_t bytes) noexcept {
    Manager& m = Manager::get();
    const std::uint32_t waiters = m.waiters_.load(std::memory_order_relaxed);
    const bool is_forked = (waiters & FORKED) != 0;
    if (is_forked) own_inherited(promised, all);
    mark_release(waiters);
    if (is_forked) sub_own(bytes);
    m.admitted_.fetch_sub(bytes, std::memory_order_relaxed);
    ManagerAccess::wake(m);
}

void PoolInternals::give_back(Pool& p, std::size_t bytes) noexcept {
    Manager& m = Manager::get();
    mark_release(m.waiters_.load(std::memory_order_relaxed));
    shrink(m, p, bytes);
    ManagerAccess::mark_dirty(m);
    ManagerAccess::wake(m);
}

HeldCharge& HeldCharge::operator=(HeldCharge&& other) noexcept {
    if (this != &other) {
        PoolAccess::give_back(*this, bytes_);
        pool_ = std::exchange(other.pool_, nullptr);
        bytes_ = std::exchange(other.bytes_, 0);
    }
    return *this;
}

HeldCharge::~HeldCharge() { PoolAccess::give_back(*this, bytes_); }

void PoolAccess::charge_held(HeldCharge& held, Pool& p,
                             std::size_t bytes) noexcept {
    if (bytes == 0) return;
    if (held.bytes_ != 0 && held.pool_ != &p)
        abort_with("dftracer-utils memory: a held charge met a second pool\n");
    Manager& m = Manager::get();
    // Only the width refuses here.
    std::size_t n = std::min(bytes, MAX_RESERVED);
    while (n != 0 &&
           PoolInternals::grow(m, p, n, 0, PAST_BUDGET).status != Status::Ok)
        n /= 2;
    if (n == 0) return;
    held.pool_ = &p;
    held.bytes_ += n;
    ManagerAccess::mark_dirty(m);
}

void PoolAccess::to_held(HeldCharge& held, Reservation& promise,
                         std::size_t bytes) noexcept {
    const std::size_t n = std::min(bytes, promise.bytes_);
    if (n == 0) return;
    Pool* p = untagged(promise.pool_);
    if (held.bytes_ != 0 && held.pool_ != p)
        abort_with("dftracer-utils memory: a held charge met a second pool\n");
    PoolInternals::to_held(promise.pool_, promise.bytes_, n);
    promise.bytes_ -= n;
    held.pool_ = p;
    held.bytes_ += n;
}

void PoolAccess::give_back(HeldCharge& held, std::size_t bytes) noexcept {
    const std::size_t n = std::min(bytes, held.bytes_);
    if (n == 0) return;
    Pool& p = *held.pool_;
    held.bytes_ -= n;
    if (held.bytes_ == 0) held.pool_ = nullptr;
    PoolInternals::give_back(p, n);
}

Admit PoolAccess::try_once(Reservation& r, std::size_t bytes,
                           AdmitMode mode) noexcept {
    if (r.pool_ == nullptr) return {Status::OverBudget, 0};
    if (bytes == 0) return {Status::Ok, 0};
    Manager& m = Manager::get();
    Pool& p = *untagged(r.pool_);
    const std::size_t cap = reservation_cap();
    const Admit admit = PoolInternals::attempt(
        m, p, bytes, cap, ManagerAccess::settings(m),
        mode == AdmitMode::PastBudget ? PAST_BUDGET : 0, false);
    if (admit.status != Status::Ok) {
        ManagerAccess::wake(m);
        return admit;
    }
    ManagerAccess::mark_dirty(m);
    Reservation extra{PoolInternals::claim(m, &p, bytes), bytes, Status::Ok};
    r.take_from(extra, bytes);
    return admit;
}

Reservation PoolAccess::reserve_past_budget(Pool& p,
                                            std::size_t bytes) noexcept {
    struct Try {
        Reservation room;
        std::size_t bytes;
        Admit admit;
    } last{reserve(p, 0), bytes, {}};
    const CapTry is_refused = [](void* context) noexcept {
        Try& t = *static_cast<Try*>(context);
        t.admit = try_once(t.room, t.bytes, AdmitMode::PastBudget);
        return t.admit.status != Status::Ok;
    };
    if (is_refused(&last) && !retry_with_caches(bytes, is_refused, &last))
        return Reservation{
            nullptr, 0,
            last.admit.transient ? Status::Pending : last.admit.status};
    return std::move(last.room);
}

std::size_t PoolAccess::free_room(AdmitMode mode) noexcept {
    Manager& m = Manager::get();
    const auto left = [](std::size_t limit, std::size_t used) {
        return limit > used ? limit - used : 0;
    };
    const std::size_t beside_cap =
        left(reservation_cap(),
             add_sat(ManagerAccess::under_cap(m), ManagerAccess::admitted(m)));
    if (mode == AdmitMode::PastBudget) return beside_cap;
    return std::min(beside_cap,
                    left(m.budget(), add_sat(ManagerAccess::counted_total(m),
                                             m.root().reserved())));
}

std::size_t PoolAccess::shortage(std::size_t bytes) noexcept {
    return cap_shortage(bytes, reservation_cap());
}

bool PoolAccess::is_within(const Pool& p, const Pool& above) noexcept {
    return ManagerAccess::top_of(Manager::get(), p.id_, above.id_) == above.id_;
}

std::size_t PoolAccess::exact_bytes(const Pool& p) noexcept {
    Manager& m = Manager::get();
    auto total = static_cast<std::ptrdiff_t>(p.reserved());
    const std::size_t slots = ManagerAccess::slot_count(m);
    for (std::size_t id = GENERAL_POOL_ID + 1; id < slots; ++id) {
        const Pool& below = ManagerAccess::slot(m, id);
        const std::uint32_t generation =
            below.generation_.load(std::memory_order_acquire);
        // A closed pool can still have a charge in its parent.
        const std::ptrdiff_t rounding =
            PoolInternals::charged(below) -
            static_cast<std::ptrdiff_t>(below.reserved());
        if (rounding <= 0 || &below == &p || !is_within(below, p)) continue;
        if (below.generation() == generation) total -= rounding;
    }
    return clamp_size(total);
}

std::size_t PoolAccess::ask_others(const Reservation& r, const Admit& refusal,
                                   std::size_t whole, const ReclaimSlot& own,
                                   std::size_t more_than) noexcept {
    if (r.pool_ == nullptr) return 0;
    Manager& m = Manager::get();
    ManagerAccess::Request request;
    request.whole = whole;
    request.more_than = more_than;
    request.refused_by = refusal.refused_by;
    request.shortfall = refusal.shortfall;
    request.is_of_cap = refusal.status == Status::OverCap;
    if (request.is_of_cap) {
        request.bound = BOUND_CAP;
        const std::size_t cap = reservation_cap();
        const std::size_t need = add_sat(
            add_sat(ManagerAccess::under_cap(m), ManagerAccess::admitted(m)),
            whole);
        request.shortfall = need > cap ? need - cap : 0;
    } else {
        request.bound =
            refusal.refused_by == ROOT_POOL_ID ? BOUND_BUDGET : BOUND_POOL;
    }
    return ManagerAccess::post(m, *untagged(r.pool_), request, own.entry_, 0);
}

DFTRACER_UTILS_NOINLINE void PoolInternals::sub_marked(
    Manager& m, Pool* held, std::size_t bytes, std::uint32_t waiters) noexcept {
    const bool forked = (waiters & FORKED) != 0;
    if (forked) own_inherited(held, bytes);
    mark_release(waiters);
    if (forked) sub_own(bytes);
    uncharge(m, *untagged(held), bytes);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::Released);
#endif
    ManagerAccess::wake(m);
}

void PoolInternals::sub_reserved(Pool* held, std::size_t bytes) noexcept {
    Manager& m = Manager::get();
    // Not 0 with waiters listed or in a forked child.
    const std::uint32_t waiters = m.waiters_.load(std::memory_order_relaxed);
    if (waiters != 0) [[unlikely]]
        return sub_marked(m, held, bytes, waiters);
    uncharge(m, *held, bytes);
    ManagerAccess::wake(m);
}

// A thread counts a pool in its hot entry while the pool is its scope and in
// one mapped entry, each below ATTRIB_FLUSH_BYTES.
static_assert(PoolAccess::UNFLUSHED_PER_THREAD == 2 * ATTRIB_FLUSH_BYTES);

std::ptrdiff_t PoolAccess::own_bytes(const Pool& p) noexcept {
    return PoolInternals::own_totals(Manager::get(), p.id_).bytes;
}

Counts PoolInternals::own_totals(Manager& m, std::uint16_t id) noexcept {
    const Pool& p = ManagerAccess::slot(m, id);
    const Counts before = counters(p);
    Counts total;
    for_each_count([&](std::uint32_t entry_id, Counts counts) {
        if (entry_id == id) total += counts;
    });
    total += settle(before, counters(p));
    return total;
}

// A slot is reused only when no block, reservation, wait, child or export names
// it.
// One count that moves during a read never hides a block. Two that move on
// different threads can, so two reads in a row must agree on zero.
bool PoolInternals::reapable(Manager& m, Pool& p) noexcept {
    if (p.children_.load(std::memory_order_seq_cst) != 0 ||
        (p.reserved_.load(std::memory_order_relaxed) & ~POOL_LOCK) != 0 ||
        p.reclaiming_.load(std::memory_order_relaxed) != 0 ||
        p.waits_.load(std::memory_order_acquire) != 0 ||
        p.exported_.load(std::memory_order_relaxed) != 0) {
        return false;
    }
    for (int read = 0; read < 2; ++read) {
        if (!own_totals(m, p.id_).is_zero()) return false;
        full_fence();
    }
    return true;
}

// Under the pool's lock, so a release still in the pool's parents ends
// before the slot can be reused. The checks before the lock can be for an
// earlier pool of the slot, so under the lock the slot must still be that
// closed pool and still reapable. The parent is touched after the unlock.
bool PoolInternals::take_closed(Manager& m, Pool& p) noexcept {
    if (p.state_.load(std::memory_order_acquire) != STATE_CLOSED) return false;
    const std::uint32_t generation =
        p.generation_.load(std::memory_order_acquire);
    if (!reapable(m, p)) return false;
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::ReapChecked);
#endif
    const std::size_t cur = lock(p);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::ReapLocked);
#endif
    bool taken = cur == 0 && p.charged_.load(std::memory_order_relaxed) == 0 &&
                 p.generation_.load(std::memory_order_acquire) == generation &&
                 p.state_.load(std::memory_order_acquire) == STATE_CLOSED &&
                 reapable(m, p);
    if (taken) {
        std::uint32_t expected = STATE_CLOSED;
        taken = p.state_.compare_exchange_strong(expected, STATE_BUSY,
                                                 std::memory_order_acq_rel);
    }
    unlock(p, cur);
    if (!taken) return false;
    ManagerAccess::slot(m, p.parent_)
        .children_.fetch_sub(1, std::memory_order_seq_cst);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::ReapTaken);
#endif
    return true;
}

// A fork copies only the calling thread, so a pool lock another thread held
// stays held in the child. Clearing it leaves at most an over-count in that
// pool's parents from a growth admitted there and never committed.
// A settings change cut short by the fork ends too, or a reader waits on it
// forever.
void PoolInternals::unlock_after_fork() noexcept {
    const std::uint64_t seq = g_settings_seq.load(std::memory_order_relaxed);
    Manager* m = g_manager.load(std::memory_order_acquire);
    if ((seq & 1) != 0) {
        if (m != nullptr) ManagerAccess::resolve_again(*m);
        g_settings_seq.store(seq + 1, std::memory_order_relaxed);
    }
    if (m != nullptr) {
        // Counted only where forget_waits() sets FORKED: a tag needs both.
        g_forks.fetch_add(1, std::memory_order_relaxed);
        ManagerAccess::repair_slots(*m);
        ManagerAccess::forget_waits(*m);
    }
    forget_caches();
    for (auto& slot : g_fork_hooks) {
        void (*hook)() noexcept = slot.load(std::memory_order_acquire);
        if (hook != nullptr) hook();
    }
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
        Pool& p = ManagerAccess::slot(m, chain[i]);
        if (n > 0 && n < capacity) out[n++] = '/';
        // The slot can be taken again meanwhile, and child() names it under
        // the lock. The root and the general pool keep their names.
        const bool is_fixed = chain[i] <= GENERAL_POOL_ID;
        const std::size_t cur = is_fixed ? 0 : lock(p);
        const auto take = std::min<std::size_t>(p.name_size_, capacity - n);
        std::memcpy(out + n, p.name_, take);
        if (!is_fixed) unlock(p, cur);
        n += take;
    }
    return n;
}

namespace {
constexpr int CLOSE_READS = 200;
constexpr std::uint64_t CLOSE_READ_WAIT_NS = 500'000;
}  // namespace

// STATE_CLOSING keeps the slot, and through its child count the pools above it,
// until the report is done. After STATE_CLOSED another thread can take it.
void PoolInternals::close(Pool& p, std::uint32_t generation) noexcept {
    if (p.generation_.load(std::memory_order_relaxed) != generation) return;
    if (!is_open(p)) return;
    const bool inherited =
        p.state_.load(std::memory_order_relaxed) == STATE_INHERITED;
    // No other thread writes the state of an open pool.
    p.state_.store(STATE_CLOSING, std::memory_order_relaxed);
    Manager& m = Manager::get();
    ManagerAccess::slot(m, p.parent_)
        .open_children_.fetch_sub(1, std::memory_order_relaxed);

    debug_drain();
    debug_drain_held(p.id_);
    // Threads that a forked child does not have can hold the blocks and the
    // children of an inherited pool, so they are no leak there.
    if (!inherited) report_leak(m, p);
    // seq_cst, as the child count and the state read in retire(): this thread
    // sees the last child gone, or the one that retires it sees this pool
    // closed.
    p.state_.exchange(STATE_CLOSED, std::memory_order_seq_cst);
    if (take_closed(m, p)) retire(m, p);
}

void PoolInternals::report_leak(Manager& m, const Pool& p) noexcept {
    char text[REPORT_BYTES];
    char where[REPORT_BYTES / 2];
    // Only for a leak, as path() locks each pool above this one.
    const auto name_pool = [&] {
        where[path(m, p.id_, where, sizeof(where) - 1)] = '\0';
    };
    Counts held = own_totals(m, p.id_);
    // A thread stopped inside a flush or a scope switch shows a charge twice or
    // not at all for as long as it stays stopped, so equal reads prove nothing.
    // A real leak always shows its blocks. Its bytes can be zero, or below it
    // while a larger free moves.
    // Only a scratch pool reports a leak; other pools may close holding blocks.
    for (int read = 0;
         p.kind() == PoolKind::Scratch && read < CLOSE_READS && !held.is_zero();
         ++read) {
        sleep_thread(CLOSE_READ_WAIT_NS);
        full_fence();
        held = own_totals(m, p.id_);
    }
    if (p.kind() == PoolKind::Scratch && held.blocks > 0) {
        name_pool();
        int n = std::snprintf(
            text, sizeof(text),
            "dftracer-utils memory: leak: pool %s closed with %lld live "
            "bytes in %lld blocks\n",
            where,
            static_cast<long long>(std::max<std::ptrdiff_t>(held.bytes, 0)),
            static_cast<long long>(held.blocks));
        m.leaked_.store(true, std::memory_order_relaxed);
        report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                            sizeof(text) - 1)});
        if (debug_enabled()) ManagerAccess::report_sites(m, p.id_);
    }
    std::uint32_t open = p.open_children_.load(std::memory_order_relaxed);
    if (open != 0) {
        name_pool();
        int n = std::snprintf(text, sizeof(text),
                              "dftracer-utils memory: leak: pool %s closed "
                              "with %u open children\n",
                              where, open);
        m.leaked_.store(true, std::memory_order_relaxed);
        report({text, std::min<std::size_t>(static_cast<std::size_t>(n),
                                            sizeof(text) - 1)});
    }
}

void PoolInternals::retire(Manager& m, Pool& p) noexcept {
    Pool& parent = ManagerAccess::slot(m, p.parent_);
    p.state_.store(STATE_FREE, std::memory_order_release);
    ManagerAccess::push_free(m, p);
    if (parent.id_ > GENERAL_POOL_ID &&
        parent.state_.load(std::memory_order_seq_cst) == STATE_CLOSED &&
        take_closed(m, parent)) {
        retire(m, parent);
    }
}

ReserveWait* ReserveWait::create(Pool& pool, std::size_t bytes, Resume resume,
                                 void* context, Status* refusal,
                                 AdmitMode mode) noexcept {
    Status why = Status::Ok;
    void* raw = try_allocate_at(sizeof(ReserveWait), alignof(ReserveWait),
                                Manager::get().general(),
                                DFTRACER_UTILS_RETURN_ADDRESS(), why);
    if (raw == nullptr) {
        if (refusal != nullptr) *refusal = why;
        return nullptr;
    }
    PoolInternals::add_wait(pool);
    return new (raw) ReserveWait(pool, bytes, resume, context, mode);
}

void ReserveWait::retain() noexcept {
    refs_.fetch_add(1, std::memory_order_relaxed);
}

void ReserveWait::drop() noexcept {
    if (refs_.fetch_sub(1, std::memory_order_acq_rel) != 1) return;
    if (state_.load(std::memory_order_relaxed) == WaitState::Granted &&
        !taken_) {
        PoolInternals::sub_reserved(pool_, bytes_);
    }
    PoolInternals::sub_wait(*untagged(pool_));
    this->~ReserveWait();
    deallocate(this, sizeof(ReserveWait));
}

// A request no release can fit is refused here, never listed.
Status ReserveWait::push() noexcept {
    Manager& m = Manager::get();
    const std::size_t cap = reservation_cap();
    const Status why =
        ManagerAccess::impossible(m, *this, cap, ManagerAccess::settings(m));
    if (why != Status::Ok) {
        refusal_ = why;
        state_.store(WaitState::Refused, std::memory_order_release);
        return why;
    }
    return ManagerAccess::push_wait(m, *this);
}

// What @p w may pass the budget by. In the mode PastBudget no pool refuses.
std::size_t ManagerAccess::slack_of(const ReserveWait& w,
                                    const Settings& s) noexcept {
    return w.mode_ == AdmitMode::PastBudget
               ? PAST_BUDGET
               : PoolInternals::slack_of(*w.pool_, s);
}

// Whether no release can fit @p w: the whole cap @p cap first, then the pool
// tree under @p s with the slack its pool has now.
Status ManagerAccess::impossible(Manager& m, const ReserveWait& w,
                                 std::size_t cap, const Settings& s) noexcept {
    const Pool& p = *w.pool_;
    if (cap != NO_CAP && w.bytes_ > cap) return Status::OverCap;
    if (PoolInternals::never_fits(m, p, w.bytes_, s.budget, slack_of(w, s)))
        return Status::OverBudget;
    return Status::Ok;
}

// Takes an unlisted @p w out of the wait count and resumes it with @p why.
void ManagerAccess::refuse(Manager& m, ReserveWait& w, Status why,
                           std::uint64_t self, Status& self_status) noexcept {
    m.waiters_.fetch_sub(1, std::memory_order_relaxed);
    w.refusal_ = why;
    WaitState expected = WaitState::Waiting;
    if (w.state_.compare_exchange_strong(expected, WaitState::Refused,
                                         std::memory_order_acq_rel)) {
        if (w.arrival_ == self) {
            self_status = why;
        } else {
            w.resume_(w.context_);
        }
    }
    w.drop();
}

bool ReserveWait::cancel() noexcept {
    WaitState expected = WaitState::Waiting;
    // seq_cst, as in_hand_ in the grant pass: the pass sees this, or who reads
    // in_hand_ next sees that the pass may hold a charge.
    if (!state_.compare_exchange_strong(expected, WaitState::Cancelled,
                                        std::memory_order_seq_cst)) {
        return false;
    }
    ManagerAccess::wake(Manager::get());
    return true;
}

Reservation ReserveWait::take() noexcept {
    if (taken_) return Reservation{};
    const WaitState s = state();
    if (s == WaitState::Refused) {
        taken_ = true;
        return Reservation{nullptr, 0, refusal_};
    }
    if (s != WaitState::Granted) return Reservation{};
    taken_ = true;
    return Reservation{pool_, bytes_, Status::Ok};
}

// The seq_cst fence pairs with the one in wake(), so either the releaser sees
// this waiter or the grant pass sees the released bytes. The pusher names its
// node by arrival, never by address, since a listed node can be granted, freed
// and its block reused.
Status ManagerAccess::push_wait(Manager& m, ReserveWait& w) noexcept {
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
    if ((m.waiters_.load(std::memory_order_relaxed) & ~FORKED) == 0) return;
    grant(m, NO_WAITER);
}

bool cap_wait_parked() noexcept {
    return g_cap_parked.load(std::memory_order_relaxed);
}

bool cap_room_wanted() noexcept {
    return cap_wait_parked() || page_room_asked();
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
void set_cap_stall_ms(std::uint64_t ms) noexcept {
    g_cap_stall_ms.store(ms != 0 ? ms : constants::CAP_STALL_MS,
                         std::memory_order_relaxed);
}
#endif

void wake_reservations() noexcept {
    if (Manager* m = g_manager.load(std::memory_order_acquire))
        ManagerAccess::wake(*m);
}

void retry_cap_wait() noexcept {
    if (!cap_wait_parked()) return;
    const std::uint64_t now = dstd::steady_now_ns();
    std::uint64_t next = g_next_retry_ns.load(std::memory_order_relaxed);
    if (now < next || !g_next_retry_ns.compare_exchange_strong(
                          next, now + constants::CAP_RETRY_MIN_MS * 1000000ULL,
                          std::memory_order_relaxed))
        return;
    wake_reservations();
}

// In a forked child. The waiters it inherited belong to threads it does not
// have, and one at the head, or a pass cut short, would hold up every wait of
// the child. Their nodes stay allocated, as their frames do.
void ManagerAccess::forget_waits(Manager& m) noexcept {
    m.wait_head_.store(nullptr, std::memory_order_relaxed);
    m.wait_held_ = nullptr;
    m.waiters_.store(FORKED, std::memory_order_relaxed);
    m.granting_.store(false, std::memory_order_relaxed);
    m.again_.store(false, std::memory_order_relaxed);
    g_cap_parked.store(false, std::memory_order_relaxed);
    g_empty_tree = {};
    g_released.store(false, std::memory_order_relaxed);
    g_inherited.store(m.admitted_.load(std::memory_order_relaxed),
                      std::memory_order_relaxed);
    g_own.store(0, std::memory_order_relaxed);
}

// `again` is raised before `granting` is tried and the holder re-reads it after
// lowering `granting`, so a caller that loses the flag is served by the holder.
// Every write to `again` is a read-modify-write, so the holder synchronizes
// with each caller that raised it.
DFTRACER_UTILS_NOINLINE Status
ManagerAccess::grant(Manager& m, std::uint64_t self) noexcept {
    Status self_status = Status::Pending;
    m.again_.exchange(true, std::memory_order_seq_cst);
    while (true) {
        if (m.granting_.exchange(true, std::memory_order_seq_cst)) {
            return self_status;
        }
        while (m.again_.exchange(false, std::memory_order_seq_cst)) {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
            cap_probe(CapProbe::GrantPass);
#endif
            grant_pass(m, self, self_status);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
            cap_probe(CapProbe::GrantPassed);
#endif
        }
        m.granting_.store(false, std::memory_order_seq_cst);
        if (!m.again_.load(std::memory_order_seq_cst)) return self_status;
    }
}

// Whether a reservation is committed that a release can end. Only a growth that
// passed every level changes the bytes read here, so a try that fails never
// counts. Bytes inherited at a fork never count.
bool ManagerAccess::reservation_open(const Manager& m) noexcept {
    const auto& bytes = forked(m) ? g_own : m.table_[ROOT_POOL_ID].reserved_;
    return bytes.load(std::memory_order_acquire) != 0;
}

// Whether none is open, noted for the stall rule. A release marks before its
// bytes go, so a mark can show with them still open: hence the second look.
bool ManagerAccess::tree_empty(Manager& m) noexcept {
    bool open = reservation_open(m);
    if (!open && g_released.load(std::memory_order_relaxed)) {
        g_released.exchange(false, std::memory_order_acq_rel);
        g_empty_tree.open = false;
        open = reservation_open(m);
    }
    if (open) {
        g_empty_tree.open = false;
        return false;
    }
    if (!g_empty_tree.open) g_empty_tree = {true, now_ms()};
    return true;
}

// Whether the head @p w was listed for a full stall window in which no
// reservation was seen open or given back, so no release can end its wait for
// cap room.
bool ManagerAccess::cap_stalled(Manager& m, const ReserveWait& w) noexcept {
    if (!tree_empty(m)) return false;
    const std::uint64_t since = std::max(g_empty_tree.since_ms, w.listed_ms_);
    return now_ms() - since >= cap_stall_ms();
}

// The verdict on a head whose stall window ended, on a new read of the cap and
// the settings. A refusal is final when the head is still stalled and does not
// fit beside the backed bytes alone, as cap room another try holds comes back.
// A change of the cap or the settings meanwhile keeps the wait, as a later pass
// sees it.
Admit ManagerAccess::last_try(Manager& m, ReserveWait& w,
                              Settings& s) noexcept {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CapStalled);
#endif
    const std::size_t cap = reservation_cap();
    if (!read_settings(m, s)) return {Status::OverCap, 0, true};
    const Admit last =
        PoolInternals::attempt(m, *w.pool_, w.bytes_, cap, s, slack_of(w, s));
    if (!last.transient || !cap_stalled(m, w)) return last;
    // The cap comes second, so bytes a higher cap let in show that cap.
    if (ManagerAccess::fits_beside_backed(
            m, g_inherited.load(std::memory_order_relaxed), w.bytes_, cap) ||
        reservation_cap() != cap)
        return last;
    return {Status::OverCap, 0};
}

// Runs only while `granting` is held, which owns wait_held_, in arrival order.
// One that waits for cap room stops all behind it, and one that only a budget
// or a pool refuses stops those that meet them too. A waiter no release can fit
// turns Refused and is resumed wherever it stands. Inside a settings change it
// does nothing: the change wakes later.
void ManagerAccess::grant_pass(Manager& m, std::uint64_t self,
                               Status& self_status) noexcept {
    Settings s;
    if (!read_settings(m, s)) return;
    tree_empty(m);
    bool cap_parked = false;
    bool budget_parked = false;
    ReserveWait* taken =
        m.wait_head_.exchange(nullptr, std::memory_order_acquire);
    if (taken != nullptr) {
        const std::uint64_t now = now_ms();
        for (ReserveWait* w = taken; w != nullptr; w = w->next_)
            w->listed_ms_ = now;
        m.wait_held_ = merge_arrivals(m.wait_held_, sort_arrivals(taken));
    }
    ReserveWait** link = &m.wait_held_;
    while (ReserveWait* w = *link) {
        const bool is_behind =
            cap_parked || (budget_parked && w->mode_ == AdmitMode::Budget);
        if (!is_behind) w->in_hand_.store(true, std::memory_order_seq_cst);
        if (w->state_.load(std::memory_order_seq_cst) == WaitState::Cancelled) {
            w->in_hand_.store(false, std::memory_order_release);
            *link = w->next_;
            m.waiters_.fetch_sub(1, std::memory_order_relaxed);
            w->drop();
            continue;
        }
        if (is_behind) {
            const Status why = impossible(m, *w, reservation_cap(), s);
            if (why == Status::Ok) {
                link = &w->next_;
                continue;
            }
            *link = w->next_;
            refuse(m, *w, why, self, self_status);
            continue;
        }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::WaitSeen);
#endif
        Pool& p = *w->pool_;
        Admit added = PoolInternals::attempt(m, p, w->bytes_, reservation_cap(),
                                             s, slack_of(*w, s));
        if (added.transient && cap_stalled(m, *w)) added = last_try(m, *w, s);
        if (added.status != Status::Ok) {
            w->in_hand_.store(false, std::memory_order_release);
            if (added.shortfall != 0 || added.transient) {
                (added.transient ? cap_parked : budget_parked) = true;
                link = &w->next_;
                continue;
            }
            *link = w->next_;
            refuse(m, *w, added.status, self, self_status);
            continue;
        }
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::WaitCharged);
#endif
        *link = w->next_;
        m.waiters_.fetch_sub(1, std::memory_order_relaxed);
        w->pool_ = PoolInternals::claim(m, &p, w->bytes_);
        WaitState expected = WaitState::Waiting;
        if (w->state_.compare_exchange_strong(expected, WaitState::Granted,
                                              std::memory_order_acq_rel)) {
            w->in_hand_.store(false, std::memory_order_release);
            mark_dirty(m);
            if (w->arrival_ == self) {
                self_status = Status::Ok;
            } else {
                w->resume_(w->context_);
            }
        } else {
            PoolInternals::uncharge(m, p, w->bytes_);
            if (forked(m)) sub_own(w->bytes_);
            w->in_hand_.store(false, std::memory_order_release);
        }
        w->drop();
    }
    if (g_cap_parked.load(std::memory_order_relaxed) != cap_parked)
        g_cap_parked.store(cap_parked, std::memory_order_relaxed);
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
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::StatsRow);
#endif
        PoolStats st{};
        st.id = PoolAccess::id(p);
        st.parent = s.links[i].parent;
        st.kind = p.kind();
        st.path = p.path();
        st.live = clamp_size(s.sub_bytes[i]);
        st.blocks = clamp_size(s.sub_blocks[i]);
        st.reserved = p.reserved();
        st.peak = PoolInternals::peak_of(p);
        st.adopted = adopted[i];
        st.exported = PoolAccess::exported(p);
        // Only a pool that is still open keeps its slot and those above it, so
        // the row of any other one can mix two pools. The state is read first,
        // as a new pool has its generation before it is open.
        if (!PoolInternals::is_open(p) ||
            !PoolInternals::has_same_pool(m, i, s.links[i]))
            continue;
        out.push_back(std::move(st));
    }
    return out;
}

std::uint16_t ManagerAccess::top_of(Manager& m, std::uint16_t id,
                                    std::uint16_t stop_at) noexcept {
    for (std::size_t depth = 0; id != ROOT_POOL_ID && depth < PATH_DEPTH;
         ++depth) {
        if (id == stop_at) return id;
        std::uint16_t parent = m.table_[id].parent_;
        if (parent == ROOT_POOL_ID) return id;
        id = parent;
    }
    return ROOT_POOL_ID;
}

// The bytes @p own, the caller's slot, can give are part of the result, and
// nothing is asked of it.
std::size_t ManagerAccess::post_requests(Manager& m, const Pool& caller,
                                         const Admit& admit,
                                         const ReclaimEntry* own) noexcept {
    Request request;
    request.shortfall = admit.shortfall;
    request.refused_by = admit.refused_by;
    request.is_of_cap = admit.status == Status::OverCap;
    return post(m, caller, request, own,
                own != nullptr ? std::min(offered(*own), admit.shortfall) : 0);
}

// What @p e offers and nobody asked for yet.
std::size_t ManagerAccess::offered(const ReclaimEntry& e) noexcept {
    // Pairs with request(), answer() and detach(): who sees a request
    // lowered sees the offer that was lowered before it.
    const std::size_t asked = e.requested.load(std::memory_order_acquire);
    const std::size_t have = e.reclaimable.load(std::memory_order_relaxed);
    return have > asked ? have - asked : 0;
}

// Whether each bound that refused @p askers has room now for the largest of
// their requests, by the rules of a try. False when one named no size.
bool ManagerAccess::has_room(Manager& m, const Askers& askers) noexcept {
    const std::uint8_t bound = askers.bound;
    if (bound == 0 || (bound & BOUND_ALWAYS) != 0) return false;
    const auto whole = static_cast<std::size_t>(askers.whole);
    if ((bound & BOUND_CAP) != 0) {
        const std::size_t cap = reservation_cap();
        if (cap != NO_CAP && !fits_beside_backed(m, admitted(m), whole, cap))
            return false;
    }
    return PoolInternals::pool_verdict(m, slot(m, askers.pool), whole,
                                       settings(m).budget, 0, bound)
               .status == Status::Ok;
}

// @p posted is what the caller can count on without asking.
std::size_t ManagerAccess::post(Manager& m, const Pool& caller,
                                const Request& request, const ReclaimEntry* own,
                                std::size_t posted) noexcept {
    const std::size_t shortfall = request.shortfall;
    // A size that the word cannot hold counts as none.
    const bool has_size =
        request.whole != 0 && request.whole <= Askers::WHOLE_MAX;
    const Askers asker{has_size ? request.whole : 0, caller.id_,
                       has_size ? request.bound : BOUND_ALWAYS};
    const bool is_local = request.refused_by != ROOT_POOL_ID;
    const auto home = is_local ? request.refused_by : top_of(m, caller.id_);
    std::uint64_t picked[RECLAIMER_SLOTS / 64] = {};
    for (std::size_t round = 0; round < MAX_POSTS && posted < shortfall;
         ++round) {
        std::size_t best = RECLAIMER_SLOTS;
        std::size_t best_give = 0;
        bool best_home = false;
        for (std::size_t i = 0; i < RECLAIMER_SLOTS; ++i) {
            if ((picked[i / 64] >> (i % 64)) & 1) continue;
            ReclaimEntry& e = m.reclaimers_[i];
            if (&e == own ||
                e.state.load(std::memory_order_acquire) != ENTRY_ATTACHED ||
                (!request.is_of_cap &&
                 !e.has_budget.load(std::memory_order_relaxed))) {
                continue;
            }
            const std::size_t give = offered(e);
            if (give <= request.more_than) continue;
            const bool is_home =
                top_of(m, e.pool_id.load(std::memory_order_relaxed),
                       request.refused_by) == home;
            if (is_local && !is_home) continue;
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
        ReclaimEntry& e = m.reclaimers_[best];
        std::uint64_t before = e.askers.load(std::memory_order_relaxed);
        while (!e.askers.compare_exchange_weak(
            before, Askers::from(before).with(asker).word(),
            std::memory_order_relaxed)) {
        }
        // The holder that sees the request sees its askers.
        e.requested.fetch_add(take, std::memory_order_release);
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
            std::size_t fresh =
                g_external_fresh.load(std::memory_order_relaxed);
            while (fresh <= i && !g_external_fresh.compare_exchange_weak(
                                     fresh, i + 1, std::memory_order_release,
                                     std::memory_order_relaxed)) {
            }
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
    const std::uint64_t askers = entry_->askers.load(std::memory_order_relaxed);
    const std::size_t asked =
        entry_->requested.exchange(0, std::memory_order_relaxed);
    if (asked != 0) forget(askers);
    return asked;
}

// The askers of @p known have their answer. One that came since then stays.
void ReclaimSlot::forget(std::uint64_t known) noexcept {
    entry_->askers.compare_exchange_strong(known, 0, std::memory_order_relaxed);
}

std::size_t ReclaimSlot::valid_request(std::size_t most) noexcept {
    while (true) {
        std::size_t asked = request(most);
        if (asked == 0) return 0;
        std::atomic_thread_fence(std::memory_order_acquire);
        const std::uint64_t askers =
            entry_->askers.load(std::memory_order_relaxed);
        if (!ManagerAccess::has_room(Manager::get(), Askers::from(askers)))
            return asked;
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::RequestChecked);
#endif
        // Only what the check read goes. A request that came since then has a
        // check of its own.
        if (entry_->requested.compare_exchange_strong(
                asked, 0, std::memory_order_relaxed)) {
            forget(askers);
            return 0;
        }
    }
}

std::size_t ReclaimSlot::request(std::size_t most) noexcept {
    if (entry_ == nullptr) return 0;
    std::size_t asked = entry_->requested.load(std::memory_order_relaxed);
    while (asked > most && !entry_->requested.compare_exchange_weak(
                               asked, most, std::memory_order_release,
                               std::memory_order_relaxed)) {
    }
    return std::min(asked, most);
}

void ReclaimSlot::answer(std::size_t bytes) noexcept {
    if (entry_ == nullptr || bytes == 0) return;
    const std::uint64_t askers = entry_->askers.load(std::memory_order_relaxed);
    std::size_t asked = entry_->requested.load(std::memory_order_relaxed);
    while (asked != 0 &&
           !entry_->requested.compare_exchange_weak(
               asked, asked - std::min(asked, bytes), std::memory_order_release,
               std::memory_order_relaxed)) {
    }
    if (asked != 0 && asked <= bytes) forget(askers);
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
        entry_->requested.store(0, std::memory_order_release);
        entry_->askers.store(0, std::memory_order_relaxed);
        entry_->generation.fetch_add(1, std::memory_order_relaxed);
        entry_->state.store(ENTRY_FREE, std::memory_order_release);
    }
    entry_ = nullptr;
}

// The end of a reclaim takes its slack away, so waiters that fit only with
// it are refused at the wake.
ReclaimGuard& ReclaimGuard::operator=(ReclaimGuard&& other) noexcept {
    if (this != &other) {
        if (pool_ != nullptr) {
            pool_->reclaiming_.fetch_sub(1, std::memory_order_relaxed);
            ManagerAccess::wake(Manager::get());
        }
        pool_ = other.pool_;
        other.pool_ = nullptr;
    }
    return *this;
}

ReclaimGuard::~ReclaimGuard() {
    if (pool_ != nullptr) {
        pool_->reclaiming_.fetch_sub(1, std::memory_order_relaxed);
        ManagerAccess::wake(Manager::get());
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

// Saturates up and stops at zero down. The magnitude of a negative delta is
// taken in unsigned arithmetic, so the most negative one needs no negation.
void ExternalSlot::add(std::ptrdiff_t delta, Kind kind) noexcept {
    if (entry_ == nullptr || delta == 0) return;
    std::atomic<std::size_t>& bytes =
        kind == Kind::Reported ? entry_->reported : entry_->counted;
    const auto magnitude =
        delta > 0 ? static_cast<std::size_t>(delta)
                  : std::size_t{0} - static_cast<std::size_t>(delta);
    std::size_t cur = bytes.load(std::memory_order_relaxed);
    std::size_t next = 0;
    do {
        next = delta > 0         ? add_sat(cur, magnitude)
               : cur > magnitude ? cur - magnitude
                                 : 0;
    } while (
        !bytes.compare_exchange_weak(cur, next, std::memory_order_relaxed));
    if (kind == Kind::Reported) return;
    Manager& m = Manager::get();
    ManagerAccess::mark_dirty(m);
    if (delta < 0) ManagerAccess::wake(m);
}

std::size_t ExternalSlot::bytes() const noexcept {
    return entry_ == nullptr
               ? 0
               : add_sat(entry_->counted.load(std::memory_order_relaxed),
                         entry_->reported.load(std::memory_order_relaxed));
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

CacheSlot attach_cache(GiveCache give, void* context) noexcept {
    // The manager brings the fork hook that clears the table.
    Manager::get();
    const CacheTable table;
    for (std::size_t i = 0; i < CACHE_SLOTS; ++i) {
        if (g_cache_entries[i].give != nullptr) continue;
        g_cache_entries[i] = CacheEntry{give, context, ++g_cache_ids};
        g_cache_count.fetch_add(1, std::memory_order_release);
        return CacheSlot{i, g_cache_ids};
    }
    return CacheSlot{0, 0};
}

CacheSlot::~CacheSlot() {
    if (id_ == 0) return;
    const CacheTable table;
    CacheEntry& e = g_cache_entries[index_];
    // Another id is a cache of a forked child in a slot of the parent.
    if (e.id != id_) return;
    e = CacheEntry{};
    g_cache_count.fetch_sub(1, std::memory_order_release);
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
                       add_sat(e.counted.load(std::memory_order_relaxed),
                               e.reported.load(std::memory_order_relaxed))});
    }
    return out;
}

}  // namespace dftracer::utils::memory::detail

namespace dftracer::utils::memory {

using namespace detail;

Reservation::Reservation(Reservation&& other) noexcept
    : pool_(other.pool_), bytes_(other.bytes_), status_(other.status_) {
    // The installed layout of a reservation, which inline code of a client
    // built against an older header reads: pool_ at 0, bytes_ at one pointer
    // and status_ at two, and nothing in the padding after status_.
    static_assert(sizeof(Reservation) == 3 * sizeof(void*));
    static_assert(alignof(Reservation) == alignof(void*));
    static_assert(offsetof(Reservation, pool_) == 0);
    static_assert(offsetof(Reservation, bytes_) == sizeof(void*));
    static_assert(offsetof(Reservation, status_) == 2 * sizeof(void*));
    static_assert(sizeof(status_) == 1);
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
    return grow(bytes, detail::ReclaimSlot{});
}

Status Reservation::grow(std::size_t bytes,
                         const detail::ReclaimSlot& own) noexcept {
    if (pool_ == nullptr) {
        return status_ == Status::Ok ? Status::OverBudget : status_;
    }
    Reservation extra = untagged(pool_)->reserve(bytes, own);
    if (!extra) return extra.status();
    take_from(extra, extra.bytes_);
    return Status::Ok;
}

Status Reservation::try_grow(std::size_t bytes) noexcept {
    if (pool_ == nullptr) {
        return status_ == Status::Ok ? Status::OverBudget : status_;
    }
    Reservation extra = untagged(pool_)->try_reserve(bytes);
    if (!extra) return extra.status();
    take_from(extra, extra.bytes_);
    return Status::Ok;
}

std::size_t Reservation::take_from(Reservation& other,
                                   std::size_t bytes) noexcept {
    PoolInternals::own_inherited(pool_, bytes_);
    PoolInternals::own_inherited(other.pool_, other.bytes_);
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
        PoolInternals::sub_reserved(pool_, bytes_);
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
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::SlotTaken);
#endif
    // A reaper that lost the slot can still hold its lock, so the slot is set
    // up under it. A slot is reused only after its last release: a count here
    // is a bug.
    const std::size_t cur = PoolInternals::lock(*p);
    if (cur != 0 || p->charged_.load(std::memory_order_relaxed) != 0) {
        abort_with("dftracer-utils memory: a reused pool slot holds bytes\n");
    }
    std::size_t size = std::min<std::size_t>(name.size(), NAME_CAPACITY - 1);
    std::memcpy(p->name_, name.data(), size);
    p->name_size_ = static_cast<std::uint8_t>(size);
    p->parent_ = id_;
    p->kind_.store(kind, std::memory_order_relaxed);
    p->limit_.store(limits.bytes, std::memory_order_relaxed);
    p->peak_.store(0, std::memory_order_relaxed);
    std::uint32_t generation =
        p->generation_.load(std::memory_order_relaxed) + 1;
    p->generation_.store(generation, std::memory_order_release);
    PoolInternals::unlock(*p, 0);
    children_.fetch_add(1, std::memory_order_relaxed);
    open_children_.fetch_add(1, std::memory_order_relaxed);
    p->state_.store(STATE_OPEN, std::memory_order_release);
    return PoolHandle{p, generation, Status::Ok};
}

// OverCap only for a request past the whole cap. A cap refusal other
// requests hold through both tries is Pending: their release or refusal
// wakes, so the caller can try again.
Reservation Pool::reserve(std::size_t bytes) noexcept {
    return reserve(bytes, detail::ReclaimSlot{});
}

Reservation Pool::reserve(std::size_t bytes,
                          const detail::ReclaimSlot& own) noexcept {
    if (bytes == 0) return Reservation{this, 0, Status::Ok};
    Manager& m = Manager::get();
    const Admit admit = PoolInternals::reserve(m, *this, bytes, own.entry_);
    if (admit.status != Status::Ok) {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        cap_probe(CapProbe::ReserveRefused);
#endif
        // A failed attempt that took cap room or a level's charge and gave it
        // back can make a grant pass stop on room that is free again.
        ManagerAccess::wake(m);
        t_cap_wait = admit.transient;
        return Reservation{nullptr, 0,
                           admit.transient ? Status::Pending : admit.status};
    }
    ManagerAccess::mark_dirty(m);
    return Reservation{PoolInternals::claim(m, this, bytes), bytes, Status::Ok};
}

bool detail::last_reserve_cap_wait() noexcept { return detail::t_cap_wait; }

Reservation Pool::try_reserve(std::size_t bytes) noexcept {
    if (bytes == 0) return Reservation{this, 0, Status::Ok};
    Manager& m = Manager::get();
    const Admit admit = PoolInternals::attempt(m, *this, bytes);
    if (admit.status != Status::Ok) {
        ManagerAccess::wake(m);
        return Reservation{nullptr, 0, admit.status};
    }
    ManagerAccess::mark_dirty(m);
    return Reservation{PoolInternals::claim(m, this, bytes), bytes, Status::Ok};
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
    return reserved_.load(std::memory_order_relaxed) & ~POOL_LOCK;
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

ReclaimSlot Pool::attach(Reclaimer& reclaimer, bool has_budget) {
    std::size_t first = reclaimer.reclaimable();
    Manager& m = Manager::get();
    ReclaimEntry* e = ManagerAccess::claim_reclaimer(m);
    if (e == nullptr)
        return ReclaimSlot{nullptr, this, 0, Status::SlotTableFull};
    e->pool_id.store(id_, std::memory_order_relaxed);
    e->reclaimable.store(first, std::memory_order_relaxed);
    e->requested.store(0, std::memory_order_relaxed);
    e->askers.store(0, std::memory_order_relaxed);
    e->has_budget.store(has_budget, std::memory_order_relaxed);
    std::uint32_t generation = e->generation.load(std::memory_order_relaxed);
    e->state.store(ENTRY_ATTACHED, std::memory_order_release);
    return ReclaimSlot{e, this, generation, Status::Ok};
}

void configure(const Config& config) noexcept {
    detail::ManagerAccess::apply(detail::Manager::get(), config);
}

Config config() noexcept {
    return detail::ManagerAccess::asked(detail::Manager::get());
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
std::size_t detail::admitted_reservations() noexcept {
    return detail::ManagerAccess::admitted(detail::Manager::get());
}
#endif

Pool& root_pool() noexcept { return detail::Manager::get().root(); }

}  // namespace dftracer::utils::memory
