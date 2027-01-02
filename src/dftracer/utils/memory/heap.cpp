// SPDX-License-Identifier: MIT
#include <dftracer/utils/memory/attrib.h>
#include <dftracer/utils/memory/debug.h>
#include <dftracer/utils/memory/detail/constants.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/heap_system.h>
#include <dftracer/utils/memory/settings.h>
#if defined(__linux__)
#include <sched.h>
#endif
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <new>
#include <string_view>
#include <utility>

namespace dftracer::utils::memory::detail {

namespace {

// The debug values wrap the backend of the same name without Debug, so debug
// costs the plain cases nothing.
enum class Dispatch : std::uint8_t {
    PageHeap,
    System,
    DebugPageHeap,
    DebugSystem,
    Unresolved = 0xff,
};

std::atomic<std::uint8_t> g_dispatch{
    static_cast<std::uint8_t>(Dispatch::Unresolved)};
std::atomic<bool> g_exit_check{constants::DEFAULT_EXIT_CHECK};
std::atomic<std::uint32_t> g_decay_ms{constants::DEFAULT_DECAY_MS};
// The cap in force. A value past any real cap marks it unresolved; the first
// read resolves the default.
constexpr std::size_t CAP_UNRESOLVED = ~std::size_t{0};
constexpr std::size_t CAP_MAX = CAP_UNRESOLVED - 1;
std::atomic<std::size_t> g_hard_cap{CAP_UNRESOLVED};
// What config() reports: the hard_cap value a caller passed.
std::atomic<std::size_t> g_hard_cap_set{0};
std::atomic<std::size_t> g_reserve_max{std::size_t{64} << 20};
std::atomic<std::size_t> g_map_budget{0};
std::atomic<std::size_t> g_expected_heaps{0};

// The thread heaps the cap leaves fatal room for before they exist: the most
// a thread pool said it runs, and at least a worker for each processor that
// this process may use, besides the main thread and the pool monitor.
std::size_t expected_heaps() noexcept {
    static const std::size_t cpus = [] {
        long n = ::sysconf(_SC_NPROCESSORS_ONLN);
#if defined(__linux__)
        cpu_set_t allowed;
        if (::sched_getaffinity(0, sizeof(allowed), &allowed) == 0)
            n = CPU_COUNT(&allowed);
#endif
        return static_cast<std::size_t>(n > 0 ? n : 1) + 2;
    }();
    return std::max(cpus, g_expected_heaps.load(std::memory_order_relaxed));
}

constexpr Backend compiled_backend() noexcept {
#ifdef DFTRACER_UTILS_MEMORY_BACKEND_SYSTEM
    return Backend::System;
#else
    return Config{}.backend;
#endif
}

struct Resolved {
    Config config;
    bool debug = constants::DEFAULT_DEBUG;
    bool exit_check = constants::DEFAULT_EXIT_CHECK;
};

bool read_flag(std::string_view name, bool fallback) noexcept {
    char terminated[64];
    if (name.size() >= sizeof(terminated))
        abort_with("dftracer-utils memory: environment name too long\n");
    std::memcpy(terminated, name.data(), name.size());
    terminated[name.size()] = '\0';
    const char* value = std::getenv(terminated);
    if (value == nullptr || value[0] == '\0') return fallback;
    if (std::strcmp(value, "1") == 0) return true;
    if (std::strcmp(value, "0") == 0) return false;
    char message[160];
    std::snprintf(message, sizeof(message),
                  "dftracer-utils memory: %.*s must be 0 or 1\n",
                  static_cast<int>(name.size()), name.data());
    abort_with(message);
}

// The one getenv in memory. These settings must be fixed before the first
// allocation, which can come before common reads the environment.
Resolved resolve_environment() noexcept {
    Resolved resolved;
    Config& config = resolved.config;
    const char* backend = std::getenv(constants::MEMORY_BACKEND_ENV);
    if (backend == nullptr || backend[0] == '\0') {
        config.backend = compiled_backend();
    } else if (std::strcmp(backend, "page_heap") == 0) {
        config.backend = Backend::PageHeap;
    } else if (std::strcmp(backend, "system") == 0) {
        config.backend = Backend::System;
    } else {
        abort_with(
            "dftracer-utils memory: DFTRACER_UTILS_MEMORY_BACKEND must be "
            "page_heap or system\n");
    }
    const char* decay = std::getenv(constants::DECAY_MS_ENV);
    if (decay != nullptr && decay[0] != '\0') {
        char* end = nullptr;
        errno = 0;
        unsigned long long value = std::strtoull(decay, &end, 10);
        if (decay[0] < '0' || decay[0] > '9' || *end != '\0' || errno != 0 ||
            value > std::numeric_limits<std::uint32_t>::max()) {
            abort_with(
                "dftracer-utils memory: DFTRACER_UTILS_MEM_DECAY_MS must be "
                "a whole number of milliseconds up to 4294967295\n");
        }
        config.decay_ms = static_cast<std::uint32_t>(value);
    }
    resolved.debug = read_flag(constants::DEBUG_ENV, resolved.debug);
    resolved.exit_check =
        read_flag(constants::EXIT_CHECK_ENV, resolved.exit_check);
    return resolved;
}

constexpr Dispatch dispatch_of(Backend backend, bool debug) noexcept {
    if (backend == Backend::PageHeap) {
        return debug ? Dispatch::DebugPageHeap : Dispatch::PageHeap;
    }
    return debug ? Dispatch::DebugSystem : Dispatch::System;
}

// The other settings are stored before the dispatch value, which readers load
// with acquire.
[[gnu::noinline]] Dispatch resolve_dispatch() noexcept {
    Resolved resolved = resolve_environment();
    g_decay_ms.store(resolved.config.decay_ms, std::memory_order_relaxed);
    g_exit_check.store(resolved.exit_check, std::memory_order_relaxed);
    Dispatch d = dispatch_of(resolved.config.backend, resolved.debug);
    g_dispatch.store(static_cast<std::uint8_t>(d), std::memory_order_release);
    return d;
}

Dispatch dispatch() noexcept {
    auto d = static_cast<Dispatch>(g_dispatch.load(std::memory_order_acquire));
    if (d == Dispatch::Unresolved) [[unlikely]]
        return resolve_dispatch();
    return d;
}

// The page heap and system paths below are tail calls, so they run without a
// frame of their own and keep the return address of the public entry as the
// site. Kept allocations may take the room the cap keeps back.
template <bool Fatal, bool Kept = Fatal>
[[gnu::noinline]] void* allocate_other(std::size_t size, std::size_t align,
                                       void* site) {
    switch (dispatch()) {
        case Dispatch::PageHeap:
            if constexpr (Fatal) return page_allocate(size, align);
            return page_try_allocate(size, align, Kept);
        case Dispatch::System:
            if constexpr (Fatal) return system_allocate(size, align);
            return system_try_allocate(size, align, Kept);
        case Dispatch::DebugPageHeap:
        case Dispatch::DebugSystem: {
            void* p = debug_allocate(size, align, site, Kept);
            if constexpr (Fatal) {
                if (p == nullptr) out_of_memory(size);
            }
            return p;
        }
        case Dispatch::Unresolved:
            break;
    }
    abort_with("dftracer-utils memory: unknown backend\n");
}

[[gnu::noinline]] void deallocate_other(void* p, std::size_t size,
                                        bool sized) noexcept {
    switch (dispatch()) {
        case Dispatch::PageHeap:
            sized ? page_deallocate(p, size) : page_deallocate(p);
            return;
        case Dispatch::System:
            sized ? system_deallocate(p, size) : system_deallocate(p);
            return;
        case Dispatch::DebugPageHeap:
        case Dispatch::DebugSystem:
            debug_deallocate(p, size, sized);
            return;
        case Dispatch::Unresolved:
            break;
    }
    abort_with("dftracer-utils memory: unknown backend\n");
}

Backend backend() noexcept {
    switch (dispatch()) {
        case Dispatch::PageHeap:
        case Dispatch::DebugPageHeap:
            return Backend::PageHeap;
        case Dispatch::System:
        case Dispatch::DebugSystem:
            return Backend::System;
        case Dispatch::Unresolved:
            break;
    }
    abort_with("dftracer-utils memory: unknown backend\n");
}

}  // namespace

Backend active_backend() noexcept { return backend(); }

bool debug_enabled() noexcept {
    Dispatch d = dispatch();
    return d == Dispatch::DebugPageHeap || d == Dispatch::DebugSystem;
}

bool exit_check_env() noexcept {
    dispatch();
    return g_exit_check.load(std::memory_order_relaxed);
}

std::uint32_t decay_ms() noexcept {
    backend();
    return g_decay_ms.load(std::memory_order_relaxed);
}

namespace {

// The one counter the hard cap meets: the bytes the heap backs.
std::atomic<std::size_t> g_backed{0};
thread_local const CapSnapshot* t_snapshot = nullptr;
// Why the thread's last backing failed, and the cap that refused it, for the
// abort message and a typed refusal.
thread_local Refused t_refused = Refused::No;
thread_local std::size_t t_refused_cap = 0;
thread_local bool t_is_ending = false;
thread_local bool t_is_granted = false;
// The innermost one of the thread.
thread_local BlockAhead* t_ahead = nullptr;

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
std::atomic<CapProbeHook> g_cap_probe{nullptr};
std::atomic<bool> g_fail_map{false};
std::atomic<RequestHook> g_request_probe{nullptr};
std::atomic<EndingHook> g_ending_probe{nullptr};
#endif

// False when a test refuses the request.
template <bool Fatal>
bool is_admitted([[maybe_unused]] std::size_t bytes) noexcept {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    const RequestHook hook = g_request_probe.load(std::memory_order_acquire);
    if (hook != nullptr && !hook(bytes, !Fatal) && !Fatal) {
        note_refused(Refused::Map);
        return false;
    }
#endif
    return true;
}

// One compare-and-swap, so two threads never pass @p cap with the same bytes.
// A release, as is each add to g_backed: who reads the bytes with acquire reads
// no older cap after them than the one that let them in.
bool add_within(std::atomic<std::size_t>& counter, std::size_t bytes,
                std::size_t cap) noexcept {
    std::size_t cur = counter.load(std::memory_order_relaxed);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::BackRead);
#endif
    do {
        if (cur > cap || bytes > cap - cur) return false;
    } while (!counter.compare_exchange_weak(cur, cur + bytes,
                                            std::memory_order_release,
                                            std::memory_order_relaxed));
    return true;
}

std::size_t over(std::size_t total, std::size_t bytes,
                 std::size_t cap) noexcept {
    if (total > cap) return total - cap + bytes;
    return bytes > cap - total ? bytes - (cap - total) : 0;
}

// Each reader that finds the cap unresolved reads the default itself: the
// limit readers allocate nothing through this heap, so no reader waits for
// another, none runs uncapped and a fork leaves no half-made state. One swap
// publishes it; a configure() that lands first wins.
[[gnu::noinline]] std::size_t resolve_hard_cap() noexcept {
    const std::size_t value = std::min(default_hard_cap(), CAP_MAX);
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CapResolve);
#endif
    std::size_t seen = CAP_UNRESOLVED;
    if (g_hard_cap.compare_exchange_strong(seen, value,
                                           std::memory_order_relaxed))
        return value;
    return seen;
}

}  // namespace

std::size_t hard_cap() noexcept {
    const std::size_t cap = g_hard_cap.load(std::memory_order_relaxed);
    if (cap == CAP_UNRESOLVED) [[unlikely]]
        return resolve_hard_cap();
    return cap;
}

void set_hard_cap(std::size_t bytes) noexcept {
    g_hard_cap_set.store(bytes == 0 ? NO_HARD_CAP : bytes,
                         std::memory_order_release);
    g_hard_cap.store(std::min(bytes, CAP_MAX), std::memory_order_release);
}

void set_default_hard_cap(std::size_t bytes) noexcept {
    g_hard_cap_set.store(0, std::memory_order_release);
    g_hard_cap.store(std::min(bytes, CAP_MAX), std::memory_order_release);
}

void set_configured_hard_cap(std::size_t value) noexcept {
    g_hard_cap_set.store(value, std::memory_order_release);
}

std::size_t configured_hard_cap() noexcept {
    return g_hard_cap_set.load(std::memory_order_acquire);
}

std::size_t fallible_cap() noexcept { return fallible_cap_for(hard_cap()); }

std::size_t fallible_cap_for(std::size_t cap) noexcept {
    // Room stays for the fatal allocations no reservation admits: an eighth of
    // the cap, or HEAP_FATAL_PAGES pages a thread heap if more, at most 64 MiB.
    const std::size_t heaps = std::max(page_heap_count(), expected_heaps());
    const std::size_t room =
        std::min(std::max(cap / 8, heaps * HEAP_FATAL_PAGES * HEAP_PAGE_SIZE),
                 g_reserve_max.load(std::memory_order_relaxed));
    return cap > room ? cap - room : 0;
}

void expect_heaps(std::size_t heaps) noexcept {
    std::size_t old = g_expected_heaps.load(std::memory_order_relaxed);
    while (heaps > old && !g_expected_heaps.compare_exchange_weak(
                              old, heaps, std::memory_order_relaxed)) {
    }
}

void set_fallible_reserve_max(std::size_t bytes) noexcept {
    g_reserve_max.store(bytes, std::memory_order_relaxed);
}

CapSnapshot::CapSnapshot() noexcept : nested_(t_snapshot != nullptr) {
    if (!nested_) t_snapshot = this;
}

CapSnapshot::CapSnapshot(std::size_t hard) noexcept : CapSnapshot() {
    if (!nested_) fix(hard);
}

CapSnapshot::~CapSnapshot() {
    if (!nested_) t_snapshot = nullptr;
}

void CapSnapshot::fix(std::size_t hard) const noexcept {
    hard_ = hard;
    fallible_ = limit_of(hard, true).fallible;
    taken_ = true;
}

void CapSnapshot::raise() noexcept {
    const CapSnapshot* const s = t_snapshot;
    if (s == nullptr || !s->taken_ || s->hard_ == 0) return;
    const std::size_t hard = hard_cap();
    if (hard == 0 || hard > s->hard_) s->fix(hard);
}

std::size_t read_hard_cap() noexcept { return limit_for(false).hard; }

Limit limit_of(std::size_t hard, bool fallible) noexcept {
    if (hard == 0 || !fallible) return {hard, NO_CAP};
    return {hard, fallible_cap_for(hard)};
}

// Inside a snapshot the first read fixes the fallible cap too, before a heap
// the allocation makes can change the heap count it depends on.
Limit limit_for(bool fallible) noexcept {
    const CapSnapshot* s = t_snapshot;
    if (s != nullptr && s->taken_)
        return {s->hard_, fallible ? s->fallible_ : NO_CAP};
    const std::size_t hard = hard_cap();
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    cap_probe(CapProbe::CapRead);
#endif
    if (s == nullptr) return limit_of(hard, fallible);
    s->fix(hard);
    return {hard, fallible ? s->fallible_ : NO_CAP};
}

std::size_t past_limit(std::size_t bytes, const Limit& limit) noexcept {
    if (limit.hard == 0) return 0;
    return over(g_backed.load(std::memory_order_relaxed), bytes,
                std::min(limit.hard, limit.fallible));
}

std::size_t backed_total() noexcept {
    return g_backed.load(std::memory_order_acquire);
}

bool charge_backing(std::size_t bytes, const Limit& limit,
                    BackCharge& out) noexcept {
    if (limit.hard == 0) {
        g_backed.fetch_add(bytes, std::memory_order_release);
    } else if (!add_within(g_backed, bytes,
                           std::min(limit.hard, limit.fallible))) {
        t_refused = Refused::Cap;
        t_refused_cap = limit.hard;
        return false;
    }
    t_refused = Refused::No;
    out = {bytes};
    return true;
}

void refund_backing(const BackCharge& charge) noexcept {
    g_backed.fetch_sub(charge.bytes, std::memory_order_relaxed);
}

void uncharge_backed(std::size_t bytes) noexcept {
    g_backed.fetch_sub(bytes, std::memory_order_relaxed);
}

void note_refused(Refused why) noexcept { t_refused = why; }

Refused last_refused() noexcept { return t_refused; }

std::size_t last_refused_cap() noexcept {
    return t_refused == Refused::Cap ? t_refused_cap : 0;
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
void set_cap_probe(CapProbeHook hook) noexcept {
    g_cap_probe.store(hook, std::memory_order_release);
}

void set_request_probe(RequestHook hook) noexcept {
    g_request_probe.store(hook, std::memory_order_release);
}

void set_ending_probe(EndingHook hook) noexcept {
    g_ending_probe.store(hook, std::memory_order_release);
}

void note_ending() noexcept {
    const EndingHook hook = g_ending_probe.load(std::memory_order_acquire);
    if (hook != nullptr && !EndingScope::is_open()) hook();
}

void unresolve_hard_cap() noexcept {
    g_hard_cap_set.store(0, std::memory_order_release);
    g_hard_cap.store(CAP_UNRESOLVED, std::memory_order_relaxed);
}

void cap_probe(CapProbe point) noexcept {
    if (CapProbeHook hook = g_cap_probe.load(std::memory_order_acquire))
        hook(point);
}

void fail_next_map() noexcept {
    g_fail_map.store(true, std::memory_order_release);
}

bool take_map_failure() noexcept {
    return g_fail_map.exchange(false, std::memory_order_acq_rel);
}
#endif

std::size_t map_budget() noexcept {
    return g_map_budget.load(std::memory_order_relaxed);
}

void set_map_budget(std::size_t bytes) noexcept {
    g_map_budget.store(bytes, std::memory_order_relaxed);
}

AttribCache& attrib_local() {
    switch (backend()) {
        case Backend::PageHeap:
            return page_attrib();
        case Backend::System:
            return system_attrib();
    }
    abort_with("dftracer-utils memory: unknown backend\n");
}

AttribCache& attrib_local(std::size_t request) {
    switch (backend()) {
        case Backend::PageHeap:
            return page_attrib(request);
        case Backend::System:
            return system_attrib(request);
    }
    abort_with("dftracer-utils memory: unknown backend\n");
}

AttribCache* try_attrib_local() noexcept {
    switch (backend()) {
        case Backend::PageHeap:
            return page_try_attrib();
        case Backend::System:
            return system_try_attrib();
    }
    abort_with("dftracer-utils memory: unknown backend\n");
}

namespace {

// `what` goes right after "out of memory". The cap is the one the refused
// backing read, not a new read, and only when the cap was the cause.
[[noreturn]] void end_out_of_memory(std::string_view what) noexcept {
    char message[320];
    const int what_size = static_cast<int>(what.size());
    const std::size_t cap = last_refused_cap();
    if (cap != 0) {
        std::snprintf(
            message, sizeof(message),
            "dftracer-utils memory: out of memory%.*s; the hard limit "
            "%s is %zu bytes, with %zu bytes backed\n",
            what_size, what.data(), constants::HARD_LIMIT_ENV, cap,
            g_backed.load(std::memory_order_relaxed));
    } else {
        std::snprintf(message, sizeof(message),
                      "dftracer-utils memory: out of memory%.*s\n", what_size,
                      what.data());
    }
    abort_with(message);
}

}  // namespace

void out_of_memory(std::size_t size) noexcept {
    char what[64];
    std::snprintf(what, sizeof(what), " allocating %zu bytes", size);
    end_out_of_memory(what);
}

void out_of_memory(std::string_view why) noexcept {
    char what[160];
    const std::size_t size = std::min(why.size(), sizeof(what) - 3);
    std::snprintf(what, sizeof(what), ": %.*s", static_cast<int>(size),
                  why.data());
    end_out_of_memory(what);
}

bool try_charge_mapped(std::size_t bytes) noexcept {
    BackCharge charge;
    return charge_backing(bytes, limit_for(true), charge);
}

void uncharge_mapped(std::size_t bytes) noexcept { uncharge_backed(bytes); }

void size_overflow() noexcept {
    abort_with("dftracer-utils memory: allocation size overflows\n");
}

void* allocate(std::size_t size, std::size_t align) {
    if (size >= BlockAhead::LEAST)
        if (void* const block = BlockAhead::take(size, align)) return block;
    is_admitted<true>(size);
    switch (static_cast<Dispatch>(g_dispatch.load(std::memory_order_acquire))) {
        case Dispatch::PageHeap:
            return page_allocate(size, align);
        case Dispatch::System:
            return system_allocate(size, align);
        default:
            return allocate_other<true>(size, align,
                                        __builtin_return_address(0));
    }
}

namespace {

template <bool Fatal>
void* allocate_at_in(std::size_t size, std::size_t align, Pool& pool,
                     void* site) {
    if (!is_admitted<Fatal>(size)) return nullptr;
    switch (static_cast<Dispatch>(g_dispatch.load(std::memory_order_acquire))) {
        case Dispatch::PageHeap:
            if constexpr (Fatal) {
                return page_allocate_to(size, align,
                                        detail::PoolAccess::id(pool));
            }
            return page_try_allocate_to(size, align,
                                        detail::PoolAccess::id(pool));
        default:
            break;
    }
    // The cache a cold thread attaches and the block meet one cap read.
    const CapSnapshot snapshot;
    AttribCache* cache = nullptr;
    if constexpr (Fatal) {
        cache = &attrib_local(size);
    } else {
        cache = try_attrib_local();
        if (cache == nullptr) return nullptr;
    }
    ScopeOverride scope{*cache, detail::PoolAccess::id(pool)};
    return allocate_other<Fatal>(size, align, site);
}

}  // namespace

void* allocate_at(std::size_t size, std::size_t align, Pool& pool, void* site) {
    return allocate_at_in<true>(size, align, pool, site);
}

void* allocate(std::size_t size, std::size_t align, Pool& pool) {
    return allocate_at(size, align, pool, __builtin_return_address(0));
}

EndingScope::EndingScope(bool is_ending) noexcept
    : is_open_(t_is_ending), outer_(std::exchange(is_open_, is_ending)) {}

EndingScope::~EndingScope() { is_open_ = outer_; }

bool EndingScope::is_open() noexcept { return t_is_ending; }

GrantedScope::GrantedScope(bool is_granted) noexcept
    : outer_(std::exchange(t_is_granted, t_is_granted || is_granted)) {}

GrantedScope::~GrantedScope() { t_is_granted = outer_; }

bool GrantedScope::is_open() noexcept { return t_is_granted; }

Limit block_limit(bool fallible) noexcept {
    return limit_for(fallible && !t_is_granted);
}

void* try_allocate(std::size_t size, std::size_t align) noexcept {
    if (t_is_ending) return allocate(size, align);
    if (!is_admitted<false>(size)) return nullptr;
    return allocate_other<false>(size, align, __builtin_return_address(0));
}

BlockAhead::BlockAhead(std::size_t size, std::size_t align) noexcept
    : size_(size),
      align_(align),
      block_(size == 0 ? nullptr : try_allocate(size, align)),
      has_room_(size == 0 || block_ != nullptr),
      outer_(std::exchange(t_ahead, this)) {
    if (size < LEAST) deallocate(std::exchange(block_, nullptr), size);
}

BlockAhead::~BlockAhead() {
    t_ahead = outer_;
    deallocate(block_, size_);
}

void* BlockAhead::take(std::size_t size, std::size_t align) noexcept {
    for (BlockAhead* a = t_ahead; a != nullptr; a = a->outer_)
        if (a->block_ != nullptr && a->size_ == size && a->align_ == align)
            return std::exchange(a->block_, nullptr);
    return nullptr;
}

void* try_allocate_kept(std::size_t size, std::size_t align) noexcept {
    return allocate_other<false, true>(size, align,
                                       __builtin_return_address(0));
}

void* try_allocate_at(std::size_t size, std::size_t align, Pool& pool,
                      void* site) noexcept {
    if (t_is_ending) return allocate_at_in<true>(size, align, pool, site);
    return allocate_at_in<false>(size, align, pool, site);
}

void* try_allocate_at(std::size_t size, std::size_t align, Pool& pool,
                      void* site, Status& refusal) noexcept {
    void* p = try_allocate_at(size, align, pool, site);
    if (p == nullptr)
        refusal = last_refused() == Refused::Cap ? Status::OverCap
                                                 : Status::OverBudget;
    return p;
}

void deallocate(void* p) noexcept {
    switch (static_cast<Dispatch>(g_dispatch.load(std::memory_order_acquire))) {
        case Dispatch::PageHeap:
            page_deallocate(p);
            return;
        case Dispatch::System:
            system_deallocate(p);
            return;
        default:
            deallocate_other(p, 0, false);
            return;
    }
}

void deallocate(void* p, std::size_t size) noexcept {
    switch (static_cast<Dispatch>(g_dispatch.load(std::memory_order_acquire))) {
        case Dispatch::PageHeap:
            page_deallocate(p, size);
            return;
        case Dispatch::System:
            system_deallocate(p, size);
            return;
        default:
            deallocate_other(p, size, true);
            return;
    }
}

void deallocate_retained(void* p, std::size_t size) noexcept {
    switch (static_cast<Dispatch>(g_dispatch.load(std::memory_order_acquire))) {
        case Dispatch::PageHeap:
            page_deallocate(p, size);
            return;
        case Dispatch::System:
            system_deallocate(p, size);
            return;
        default:
            if (p != nullptr && debug_enabled()) {
                debug_retain(p, size);
                return;
            }
            deallocate_other(p, size, true);
            return;
    }
}

namespace {

template <bool Fatal>
void* reallocate_in(void* p, std::size_t old_size, std::size_t new_size,
                    std::size_t align, void* site) {
    if (!is_admitted<Fatal>(new_size)) return nullptr;
    switch (dispatch()) {
        case Dispatch::PageHeap:
            if constexpr (Fatal)
                return page_reallocate(p, old_size, new_size, align);
            return page_try_reallocate(p, old_size, new_size, align);
        case Dispatch::System:
            if constexpr (Fatal)
                return system_reallocate(p, old_size, new_size, align);
            return system_try_reallocate(p, old_size, new_size, align);
        case Dispatch::DebugPageHeap:
        case Dispatch::DebugSystem: {
            void* moved =
                debug_reallocate(p, old_size, new_size, align, site, Fatal);
            if constexpr (Fatal) {
                if (moved == nullptr) out_of_memory(new_size);
            }
            return moved;
        }
        case Dispatch::Unresolved:
            break;
    }
    abort_with("dftracer-utils memory: unknown backend\n");
}

}  // namespace

void* reallocate(void* p, std::size_t old_size, std::size_t new_size,
                 std::size_t align) {
    return reallocate_in<true>(p, old_size, new_size, align,
                               __builtin_return_address(0));
}

void* try_reallocate(void* p, std::size_t old_size, std::size_t new_size,
                     std::size_t align) noexcept {
    if (t_is_ending) return reallocate(p, old_size, new_size, align);
    return reallocate_in<false>(p, old_size, new_size, align,
                                __builtin_return_address(0));
}

void trim(Mode mode) noexcept {
    switch (backend()) {
        case Backend::PageHeap:
            page_trim(mode);
            return;
        case Backend::System:
            if (mode == Mode::All) system_return_credit();
            return;
    }
}

bool trim_for_room(bool can_wait, CapTry is_refused, void* context) noexcept {
    if (backend() == Backend::PageHeap)
        return page_trim_for_room(can_wait, is_refused, context);
    trim(Mode::All);
    return !is_refused(context);
}

void* c_malloc(std::size_t size) noexcept {
    return try_allocate(size, alignof(std::max_align_t));
}

void* c_malloc_required(std::size_t size) noexcept {
    return allocate(size, alignof(std::max_align_t));
}

void c_free(void* p) noexcept {
    if (p != nullptr) deallocate(p);
}

void trim_thread() noexcept {
    switch (backend()) {
        case Backend::PageHeap:
            page_trim_thread();
            return;
        case Backend::System:
            system_return_credit();
            return;
    }
}

void return_thread_credit() noexcept { system_return_credit(); }

LentHeap::LentHeap(bool should_lend) noexcept
    : has_lent_(should_lend && backend() == Backend::PageHeap &&
                page_lend_heap()) {}

LentHeap::~LentHeap() {
    if (has_lent_) page_take_back_heap();
}

}  // namespace dftracer::utils::memory::detail

namespace dftracer::utils::memory {

std::size_t explicit_hard_cap() noexcept {
    const std::size_t cap = detail::configured_hard_cap();
    return cap == NO_HARD_CAP ? 0 : cap;
}

}  // namespace dftracer::utils::memory
