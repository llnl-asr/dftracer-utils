// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_SETTINGS_H
#define DFTRACER_UTILS_MEMORY_SETTINGS_H

#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::memory::detail {

// Nondecreasing in @p total, which the update with no lock inside one step
// relies on.
constexpr std::size_t quantize(std::size_t total) noexcept {
    constexpr std::size_t MIB = std::size_t{1} << 20;
    if (total == 0) return 0;
    const std::size_t q = total < 16 * MIB   ? MIB
                          : total < 64 * MIB ? 4 * MIB
                                             : RESERVE_QUANTUM_MAX;
    // Rounds up to the power-of-two step with no sum past the result, so a
    // total at the bound is safe.
    return ((total - 1) | (q - 1)) + 1;
}

/// The settings the allocator itself reads. config() resolves the manager as
/// well and must not run on an allocation path.
Backend active_backend() noexcept;
std::uint32_t decay_ms() noexcept;

/// True when constants::DEBUG_ENV selected the debug wrapper.
bool debug_enabled() noexcept;
/// The constants::EXIT_CHECK_ENV value, read once.
bool exit_check_env() noexcept;

/// The hard cap in force, in bytes. Zero is no cap. The first read resolves
/// the default cap when no caller set one yet.
std::size_t hard_cap() noexcept;
/// Enforce @p bytes as the cap a caller set, zero for none. It applies to the
/// backings that start after it and to each thread's next credit draw; one in
/// flight keeps the cap it read.
void set_hard_cap(std::size_t bytes) noexcept;
/// Enforce the default cap @p bytes; config() then reports zero.
void set_default_hard_cap(std::size_t bytes) noexcept;
/// Record the hard_cap value a caller passed to configure(), for config().
void set_configured_hard_cap(std::size_t value) noexcept;
/// The hard_cap value config() reports: zero for the default, NO_HARD_CAP
/// for off, else the cap a caller set.
std::size_t configured_hard_cap() noexcept;
/// The default cap: DEFAULT_HARD_CAP_PERCENT of the process limit.
std::size_t default_hard_cap() noexcept;

/// The cap a fallible allocation meets: the hard cap less a reserve, so a
/// fallible request is refused while the fatal ones around it still fit.
/// Read only under a hard cap: zero then refuses every fallible request.
std::size_t fallible_cap() noexcept;
/// fallible_cap() for the hard cap @p hard, which is not zero.
std::size_t fallible_cap_for(std::size_t hard) noexcept;

/// Raise the thread heaps the fallible cap keeps room for before they exist,
/// so data admitted early leaves room for the threads a pool starts later.
/// A thread pool calls it with the threads it may run. Thread safe.
void expect_heaps(std::size_t heaps) noexcept;

/// The budget the page heap keeps its backed bytes under when it maps. Zero
/// until the manager has resolved its budget.
std::size_t map_budget() noexcept;
/// What process_budget() gives: the budget as it was asked for, 0 for none.
void set_process_budget(std::size_t bytes) noexcept;
void set_map_budget(std::size_t bytes) noexcept;

/// No hard cap: a limit no charge ever meets.
inline constexpr std::size_t NO_CAP = ~std::size_t{0};

/// The room a reservation meets, read once: the fallible cap under a hard
/// cap, else NO_CAP. A request past it fits no release.
std::size_t reservation_cap() noexcept;

/**
 * @brief The ceilings one backing meets, read once when it starts.
 *
 * backed_total() stays within @ref hard, and within @ref fallible for a
 * fallible backing, so the fatal allocations around it still fit.
 */
struct Limit {
    /// The hard cap; zero is none, and then nothing is checked.
    std::size_t hard = 0;
    /// The fallible cap of a fallible backing; NO_CAP for an infallible one.
    std::size_t fallible = NO_CAP;
};

/**
 * @brief One limit for every backing of one allocation.
 *
 * The first limit_for() inside the scope reads the hard cap and fixes the
 * fallible cap with it; the later ones reuse both, so a bookkeeping page, a
 * span header and the block they were mapped for meet the same limit. A scope
 * inside another one is the same allocation and uses the outer read.
 */
class CapSnapshot {
   public:
    CapSnapshot() noexcept;
    /// Fixes the hard cap that an earlier read of the operation gave.
    explicit CapSnapshot(std::size_t hard) noexcept;
    ~CapSnapshot();
    /// Gives the open scope, if any, the hard cap of now when that is higher
    /// than its own. For an allocation that waits, so that it does not end the
    /// process at a cap that is gone.
    static void raise() noexcept;
    CapSnapshot(const CapSnapshot&) = delete;
    CapSnapshot& operator=(const CapSnapshot&) = delete;

   private:
    friend Limit limit_for(bool fallible) noexcept;
    void fix(std::size_t hard) const noexcept;

    // Written through the pointer to the open scope, which is const where it is
    // declared.
    mutable std::size_t hard_ = 0;
    mutable std::size_t fallible_ = 0;
    mutable bool taken_ = false;
    bool nested_ = false;
};

/// The hard cap for the operation that calls it: the open CapSnapshot's read,
/// or a new read when none is open.
std::size_t read_hard_cap() noexcept;
/// The limit of a fallible or an infallible backing under the hard cap
/// @p hard.
Limit limit_of(std::size_t hard, bool fallible) noexcept;
/// limit_of() of read_hard_cap().
Limit limit_for(bool fallible) noexcept;
/// About how many bytes the heap must give back before @p bytes more fit
/// @p limit; zero when they fit. A hint for a purge, not a check.
std::size_t past_limit(std::size_t bytes, const Limit& limit) noexcept;

/**
 * @brief The bytes the heap backs: the one counter the hard cap meets.
 *
 * The page heap counts a page until it purges or unmaps it. The system backend
 * counts each block with its header and alignment prefix, and each thread
 * cache page, and the unused credit of each thread, at most two chunks, until
 * the thread gives it back at trim_thread(), trim(Mode::All) or its exit. A cap
 * read after this call is not older than the cap those bytes were let in by.
 */
std::size_t backed_total() noexcept;

/// What charge_backing() took, for refund_backing().
struct BackCharge {
    std::size_t bytes = 0;
};

/**
 * @brief Charge @p bytes the heap is about to back.
 *
 * The bytes go to backed_total() within @p limit's hard cap, and within its
 * fallible cap when it has one. False changes nothing and records the cap
 * that refused for the abort message.
 */
bool charge_backing(std::size_t bytes, const Limit& limit,
                    BackCharge& out) noexcept;
/// Undo a charge_backing() whose backing failed.
void refund_backing(const BackCharge& charge) noexcept;
/// Remove purged, unmapped or freed bytes from backed_total().
void uncharge_backed(std::size_t bytes) noexcept;

/// Trims all that trim(Mode::All) does and tries again a request that the hard
/// cap refused. With @p can_wait it repeats both for a short time while other
/// threads give back pages that no trim finds. True once it is not refused.
bool trim_for_room(bool can_wait, CapTry is_refused, void* context) noexcept;

/// True while the reservation at the head of the queue waits for cap room. The
/// memory layer wakes no one when backing goes back to the cap, so the owner of
/// a wait calls retry_cap_wait() from time to time until the wait ends.
bool cap_wait_parked() noexcept;
/// True while a reservation or a fatal request waits for cap room, so a thread
/// about to sit idle gives its freed pages back with trim_thread() first.
bool cap_room_wanted() noexcept;
/// wake_reservations() while cap_wait_parked(), and at most once in
/// constants::CAP_RETRY_MIN_MS for the whole process, so many waiters that
/// call it cost no more passes than one.
void retry_cap_wait() noexcept;
/// Grants what fits now and refuses what no release can fit; nothing before
/// the manager. A head listed for constants::CAP_STALL_MS in which no call
/// found an open reservation is refused with OverCap when it does not fit
/// beside the backed bytes. Call it with no lock held.
void wake_reservations() noexcept;
/// True when this thread's last failed blocking reservation was a cap refusal
/// a release can end, which Pool::reserve reports as Pending.
bool last_reserve_cap_wait() noexcept;

/// Why the calling thread's last backing returned null.
enum class Refused : std::uint8_t {
    /// It did not: the last backing passed.
    No,
    /// The hard cap refused its charge.
    Cap,
    /// The operating system or the C library refused the memory.
    Map,
    /// The size overflows the address space.
    Size,
};
/// Record why a backing failed. Each null return of a backing path records
/// its own cause, so a reader after a null never sees an earlier one.
void note_refused(Refused why) noexcept;
/// The cause of the calling thread's last failed backing, and the cap that
/// refused it when the cause is Refused::Cap.
Refused last_refused() noexcept;
std::size_t last_refused_cap() noexcept;

/// While one is open, a request of this thread that can be refused is made as
/// one that cannot: its caller would end the process for the refusal, and so
/// the request may use the room that is kept for those. The threads of a
/// parallel_for do not see it: they are refused at the limit, and the caller
/// then ends the process.
class EndingScope {
   public:
    /// With @p is_ending false, for a request inside one that the caller can do
    /// without: that one is refused as it is with no scope open.
    explicit EndingScope(bool is_ending = true) noexcept;
    ~EndingScope();
    EndingScope(const EndingScope&) = delete;
    EndingScope& operator=(const EndingScope&) = delete;

    static bool is_open() noexcept;

   private:
    // The thread's own, kept as each lookup of a thread local costs a call.
    bool& is_open_;
    bool outer_;
};

/// While one is open, a request of this thread that can be refused may use the
/// room that is kept for those that cannot. For the blocks of work whose bytes
/// were asked for before: the heap takes them by the page, which is a little
/// more. A reservation does not see it. The tasks of a parallel_for inside one
/// have it too.
class GrantedScope {
   public:
    /// With @p is_granted false, the one outside stays as it is.
    explicit GrantedScope(bool is_granted = true) noexcept;
    ~GrantedScope();
    GrantedScope(const GrantedScope&) = delete;
    GrantedScope& operator=(const GrantedScope&) = delete;

    static bool is_open() noexcept;

   private:
    bool outer_;
};
/// limit_for() of a block that the heap backs for this thread.
Limit block_limit(bool fallible) noexcept;

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
/// Points inside a cap check where a test runs code to force a schedule.
enum class CapProbe : std::uint8_t {
    /// A backing read backed_total() and has not swapped it yet.
    BackRead,
    /// The heap charged bytes it is about to back and has not backed them.
    BackChecked,
    /// A reservation's check or a backing read the hard cap and has not used
    /// it yet.
    CapRead,
    /// A credit return took a thread's credit and has not given it to the
    /// counter.
    CreditTaken,
    /// A chunk draw charged the counter and has not published the credit.
    CreditDrawn,
    /// An exiting thread is about to take the fork lock for its last credit
    /// return.
    CreditExit,
    /// A fork holds the fork lock and raised its flag, and has not waited for
    /// the moves in flight yet.
    ForkLocked,
    /// A fork found a credit move in flight and waits for it.
    ForkSawMove,
    /// A fork waited for every move in flight and has not forked yet.
    ForkScanned,
    /// A credit move flagged its cache and has not read the fork flag yet.
    MoveFlagged,
    /// A thread read the default cap and has not published it yet.
    CapResolve,
    /// A growth holds its pool's lock, passed the pool's own limit and has
    /// not asked the parent for the rounded change yet.
    PoolAdmit,
    /// The parent admitted a growth's rounded change and the pool has not
    /// committed the growth yet.
    PoolCharged,
    /// A pool update found the pool's lock held and waits for it.
    PoolLockWait,
    /// A pool update inside its rounding committed with no lock.
    PoolFast,
    /// A reaper found a closed pool reapable and has not taken its lock yet.
    ReapChecked,
    /// A reaper holds a closed pool's lock and has not taken the slot yet.
    ReapLocked,
    /// A reaper took a closed slot and has not freed it for reuse yet.
    ReapTaken,
    /// A claim took a closed slot and has not set it up yet.
    SlotTaken,
    /// The first use published the manager and has not returned it yet.
    ManagerMade,
    /// A settings change stored the budget and not the headrooms yet.
    SettingsBudget,
    /// A settings read found no budget resolved and resolves it next.
    BudgetUnset,
    /// A pass over the wait queue begins.
    GrantPass,
    /// The pass read that a request still waits and has not charged for it yet.
    WaitSeen,
    /// The pass charged for a waiter and has not granted it yet.
    WaitCharged,
    /// That pass ended.
    GrantPassed,
    /// The head's stall window ended and its last try comes next.
    CapStalled,
    /// A reservation that may ask the holders was refused and its caller does
    /// not know it yet.
    ReserveRefused,
    /// A release gave its bytes back and has not woken the waiters yet.
    Released,
    /// A thread is about to give back backed bytes that no list shows.
    GiveBack,
    /// A decay pass took the young entries of a cache and has not listed them
    /// as old yet.
    AgeMove,
    /// A purged cache entry is in a list again, so any thread can take it.
    Relisted,
    /// A refused backing looked through the warm lists and has not read yet who
    /// gave bytes back meanwhile.
    RoomScan,
    /// A request that asked for room was refused again and has not read yet who
    /// gave bytes back meanwhile.
    RoomMissed,
    /// A request that asked for room was refused again and has not looked yet
    /// whether another thread can give some.
    RoomRefused,
    /// A refused backing waits for the bytes other threads give back.
    RoomWait,
    /// A trim waits for the trim of a lent heap that another thread runs.
    TrimWait,
    /// A thread that woke waits for the end of a trim of its lent heap.
    HeapWanted,
    /// A thread moves its count of a pool to another place and is halfway.
    CountMoving,
    /// A reader of the counts read one place and goes on to the next.
    CountRead,
    /// A read of the pool statistics found a pool open and has not made its row
    /// yet.
    StatsRow,
    /// A holder found that a request has room now and has not dropped it yet.
    RequestChecked,
};
/// Sees each request for heap memory before the heap does, on the thread that
/// makes it. @p is_fallible is false when a refusal ends the process. False
/// refuses a request that can be refused and is not read for any other.
using RequestHook = bool (*)(std::size_t bytes, bool is_fallible) noexcept;
/// Null removes the hook.
void set_request_probe(RequestHook hook) noexcept;
using EndingHook = void (*)() noexcept;
/// Sees each @ref note_ending, on its thread. Null removes the hook.
void set_ending_probe(EndingHook hook) noexcept;
/// The caller opens an @ref EndingScope around code that could say no.
void note_ending() noexcept;
using CapProbeHook = void (*)(CapProbe point) noexcept;
/// Null removes the hook.
void set_cap_probe(CapProbeHook hook) noexcept;
void cap_probe(CapProbe point) noexcept;
/// The rounded charge @p pool holds in its parent.
std::ptrdiff_t pool_charged(const Pool& pool) noexcept;
/// The next map from the operating system fails, once.
void fail_next_map() noexcept;
/// The cap is unresolved again, as at process start, and config() reports
/// the default.
void unresolve_hard_cap() noexcept;
bool take_map_failure() noexcept;
/// Replace constants::CAP_STALL_MS; zero restores it.
void set_cap_stall_ms(std::uint64_t ms) noexcept;
/// The exact bytes of the reservations the cap admitted and has not released.
std::size_t admitted_reservations() noexcept;
#else
inline void note_ending() noexcept {}
#endif

}  // namespace dftracer::utils::memory::detail

#endif  // DFTRACER_UTILS_MEMORY_SETTINGS_H
