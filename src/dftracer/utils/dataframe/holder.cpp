// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <atomic>
#include <utility>

namespace dftracer::utils::dataframe {

using memory::detail::Admit;
using memory::detail::AdmitMode;
using memory::detail::make_cap_room;
using memory::detail::PoolAccess;

namespace {

constexpr std::uint64_t MIB = std::uint64_t{1} << 20;
// The part of a bound that the state may always take, or pass it by while the
// others give back.
constexpr std::uint64_t SMALL_PART = 8;
// Below this a run is so short that the merges cost more than the memory.
constexpr std::uint64_t FLOOR_MIN = Holder::LEAST_FLOOR;
constexpr std::uint64_t FLOOR_MAX = Holder::MOST_FLOOR;
constexpr std::uint64_t STEP_MIN = MIB;
constexpr std::uint64_t STEP_MAX = 4 * MIB;
constexpr int USELESS_SPILLS = 3;

// The query that logged the last warning.
std::atomic<std::uint64_t> g_warned_query{0};

std::uint64_t left(std::uint64_t of, std::uint64_t used) {
    return of > used ? of - used : 0;
}

}  // namespace

Holder::Holder(dstd::StringView name, std::uint64_t budget, CanSpill probe)
    : name_(name),
      budget_(budget),
      probe_(probe),
      is_capped_(lazy_internal::has_cap(budget)),
      leaves_room_(asks_room(nullptr)) {
    pool_ = run_.child(name);
    promise_ = PoolAccess::reserve(run_, 0);
    slot_ = PoolAccess::attach(run_, *this, is_capped_);
}

std::uint64_t Holder::bound() const noexcept {
    std::uint64_t least = memory::detail::reservation_cap();
    if (!is_capped_) return least;
    least = std::min(
        {least, budget_,
         static_cast<std::uint64_t>(memory::detail::Manager::get().budget())});
    if (const std::uint64_t limit = run_.limit(); limit != 0)
        least = std::min(least, limit);
    return least;
}

std::uint64_t Holder::floor_of(std::uint64_t bound) noexcept {
    return std::clamp(bound / SMALL_PART, FLOOR_MIN, FLOOR_MAX);
}

// How far ahead a promise grows, so small steps do not each ask.
std::uint64_t Holder::step(std::uint64_t bound) const noexcept {
    return std::min(std::clamp(room_.resident / 4, STEP_MIN, STEP_MAX),
                    bound / SMALL_PART);
}

std::uint64_t Holder::credit() const noexcept {
    return left(promise_.bytes(), room_.work);
}

bool Holder::can_spill() noexcept {
    if (!can_spill_) can_spill_ = probe_();
    if (!*can_spill_ && room_.spillable != 0) {
        room_.spillable = 0;
        slot_.set_reclaimable(0);
    }
    return *can_spill_;
}

// The floor stays, so requests never cut the state down to single rows.
void Holder::offer(std::uint64_t floor) noexcept {
    slot_.set_reclaimable(left(room_.spillable, floor));
}

Holder::Refusal Holder::try_add(std::uint64_t bytes,
                                bool past_budget) noexcept {
    // What is promised already stays so, also past a limit that fell.
    if (bytes == 0) return {};
    if (is_capped_ && !past_budget) {
        const std::uint64_t all = dstd::bits::add_sat(this->bytes(), bytes);
        if (all > budget_)
            return {{memory::Status::OverBudget, all - budget_}, true};
    }
    return {PoolAccess::try_once(promise_, bytes,
                                 past_budget ? AdmitMode::PastBudget : mode())};
}

// What it holds less the data that no spill frees, such as rows in hand.
std::uint64_t Holder::taken() const noexcept {
    return room_.spillable + promise_.bytes();
}

// The other steps of the plan ask for room of their own under a hard cap that
// the user set, and end the query when they get none. So this one takes no more
// than it leaves free.
std::uint64_t Holder::share_of_free() const noexcept {
    if (!leaves_room_) return UINT64_MAX;
    return left(PoolAccess::free_room(mode()), taken()) / 2;
}

// The free room with which share_of_free() gives `more`.
std::uint64_t Holder::room_for_share(std::uint64_t more) const noexcept {
    return dstd::bits::add_sat(taken(),
                               dstd::bits::mul_sat<std::uint64_t>(more, 2));
}

// Lets the caches give room for `want`, or for `least` when the hard limit can
// never hold `want`. With `is_share` it is room for what stays free too, when
// the limit can hold that.
void Holder::clear_caches(std::uint64_t least, std::uint64_t want,
                          bool is_share) const noexcept {
    for (const std::uint64_t size : {want, least}) {
        const std::uint64_t more = left(size, credit());
        if (make_cap_room(is_share ? room_for_share(more) : more)) return;
    }
    if (is_share) make_cap_room(left(least, credit()));
}

// The most of `want` and `ahead` more that fits and that is at most `most`,
// halved down to `least`. A refusal is the one of `want`.
Holder::Refusal Holder::grow_within(std::uint64_t least, std::uint64_t want,
                                    std::uint64_t ahead,
                                    std::uint64_t most) noexcept {
    const std::uint64_t has = credit();
    Refusal of_want{};
    for (std::uint64_t size = dstd::bits::add_sat(want, ahead);;) {
        const std::uint64_t more = left(size, has);
        const Refusal no =
            more > most
                ? Refusal{{memory::Status::OverBudget, more - most}, true, true}
                : try_add(more, false);
        if (no.admit.status == memory::Status::Ok) return no;
        if (size == want) of_want = no;
        if (size > want) {
            size = want;
        } else if (size > least) {
            size = std::max(least, size / 2);
        } else {
            // A request that the whole limit cannot hold names no shortfall.
            return of_want.admit.transient || of_want.admit.shortfall != 0
                       ? of_want
                       : no;
        }
    }
}

// How much of `want` to take past the budget after `no`, zero to spill. With
// `can_ask` the other holders are asked for the shortfall.
Holder::Excess Holder::past_budget(const Refusal& no, std::uint64_t least,
                                   std::uint64_t want, std::uint64_t bound,
                                   bool can_ask) noexcept {
    const std::uint64_t used = room_.spillable + room_.work;
    const std::uint64_t floor = floor_of(bound);
    if (dstd::bits::add_sat(used, least) <= floor)
        return {std::min(want, floor - used)};
    if (!no.is_own) {
        if (can_ask)
            asked_ +=
                PoolAccess::ask_others(promise_, no.admit, left(want, credit()),
                                       slot_, left(room_.spillable, floor));
        const std::uint64_t most = std::min(asked_, bound / SMALL_PART);
        if (dstd::bits::add_sat(past_, least) <= most)
            return {std::min(want, most - past_)};
    }
    if (has_spill()) return {};
    return {can_spill() ? least : want, true};
}

Reply Holder::grant(std::uint64_t want) noexcept {
    const std::uint64_t bytes = std::min(want, credit());
    room_.work += bytes;
    orders_ = 0;
    return {Answer::Yes, bytes};
}

Reply Holder::order_spill(std::uint64_t least) noexcept {
    const bool has_progress =
        orders_ == 0 || room_.spillable < ordered_at_.spillable ||
        dstd::bits::add_sat(room_.resident, last_least_) <=
            ordered_at_.resident;
    last_least_ = std::max<std::uint64_t>(least, 1);
    orders_ = has_progress ? 1 : orders_ + 1;
    if (orders_ > USELESS_SPILLS) return {Answer::Refused, 0};
    ordered_at_ = room_;
    return {Answer::Spill, room_.spillable};
}

bool Holder::has_request() noexcept {
    const std::uint64_t floor = floor_of(bound());
    return room_.spillable > floor &&
           slot_.valid_request(room_.spillable - floor) != 0;
}

Reply Holder::ask(std::uint64_t least, std::uint64_t want) noexcept {
    if (should_stop()) return {Answer::Refused, 0};
    want = std::max(want, least);
    const std::uint64_t bound = this->bound();
    const std::uint64_t floor = floor_of(bound);
    if (ordered_ != 0) {
        // No spill followed the last request, so another holder must help.
        slot_.answer(std::exchange(ordered_, 0));
    } else if (room_.spillable > floor) {
        ordered_ = slot_.valid_request(room_.spillable - floor);
        if (ordered_ != 0 && can_spill()) return {Answer::Spill, ordered_};
        slot_.answer(std::exchange(ordered_, 0));
    }
    if (credit() >= want) {
        // Data that came in may have taken the room of the others.
        if (room_.spillable <= floor || share_of_free() != 0)
            return grant(want);
        make_cap_room(room_for_share(1));
        if (share_of_free() != 0 || !can_spill()) return grant(want);
        return order_spill(least);
    }
    bool can_ask = true;
    bool is_transient = false;
    for (const bool has_trimmed : {false, true}) {
        const std::uint64_t most = share_of_free();
        Refusal no = grow_within(least, want, step(bound), most);
        if (no.is_share && !has_trimmed) {
            clear_caches(least, want, true);
            continue;
        }
        // With nothing to spill it takes what it cannot do without.
        if (no.is_share && !has_spill())
            no = grow_within(least, least, 0, UINT64_MAX);
        if (no.admit.status == memory::Status::Ok) {
            asked_ = past_ = 0;
            const std::uint64_t used = room_.spillable + room_.work + credit();
            if (credit() < want && used < floor)
                static_cast<void>(
                    try_add(std::min(want - credit(), floor - used), true));
            return grant(want);
        }
        if (no.admit.status != memory::Status::OverCap) {
            auto [size, is_last_way] =
                past_budget(no, least, want, bound, can_ask);
            can_ask = can_ask && no.is_own;
            if (size == 0) return order_spill(least);
            while (true) {
                const std::uint64_t more = left(size, credit());
                no = try_add(more, true);
                if (no.admit.status == memory::Status::Ok) {
                    past_ += more;
                    if (is_last_way) warn(more);
                    return grant(size);
                }
                if (size <= least) break;
                size = std::max(least, size / 2);
            }
        }
        is_transient = no.admit.transient;
        if (has_trimmed) {
            const std::uint64_t whole =
                want <= memory::detail::reservation_cap() ? want : least;
            PoolAccess::ask_others(promise_, no.admit, left(whole, credit()),
                                   slot_, left(room_.spillable, floor));
        } else {
            clear_caches(least, want, false);
        }
    }
    last_least_ = least;
    if (has_spill()) return order_spill(least);
    const bool can_wait =
        is_transient && query_ &&
        query_->others_hold(PoolAccess::shortage(left(least, credit())));
    return {can_wait ? Answer::Wait : Answer::Refused, 0};
}

bool Holder::add_spare(std::uint64_t bytes) noexcept {
    const std::uint64_t more = left(bytes, credit());
    if (PoolAccess::free_room(AdmitMode::Budget) / 2 < more ||
        try_add(more, false).admit.status != memory::Status::Ok)
        return false;
    grant(bytes);
    return true;
}

void Holder::drop_spare(std::uint64_t bytes) noexcept {
    bytes = std::min({bytes, room_.work, std::uint64_t{promise_.bytes()}});
    room_.work -= bytes;
    memory::Reservation rest;
    PoolAccess::take_from(rest, promise_, bytes);
}

coro::CoroTask<WaitEnd> Holder::wait(std::uint64_t bytes, std::uint64_t least,
                                     WaitTimes times) {
    if (!query_) co_return WaitEnd::Refused;
    auto waiting = query_->wait(run_, promise_, left(bytes, credit()),
                                left(least, credit()), times);
    co_return co_await std::move(waiting);
}

void Holder::hold(Room now) noexcept {
    now.spillable = std::min(now.spillable, now.resident);
    if (can_spill_ && !*can_spill_) now.spillable = 0;
    const std::uint64_t freed = left(room_.spillable, now.spillable);
    const std::uint64_t done = left(room_.work, now.work);
    room_ = now;
    const std::uint64_t bound = this->bound();
    const bool can_grow = is_growing_ && (now.resident != 0 || now.work != 0);
    const std::uint64_t keep = now.work + (can_grow ? step(bound) : 0);
    const std::uint64_t held = held_.bytes();
    // Data takes the promise of the work that made it, so its bytes are never
    // free in between. Data that came in leaves the step for the next ask.
    if (now.resident > held) {
        const std::uint64_t over =
            std::max(std::min<std::uint64_t>(done, promise_.bytes()),
                     left(promise_.bytes(), keep));
        PoolAccess::to_held(held_, promise_,
                            std::min(now.resident - held, over));
        PoolAccess::charge_held(held_, run_, now.resident - held_.bytes());
    }
    // Before the bytes go: who sees them free also sees them off the offer.
    offer(floor_of(bound));
    if (freed != 0) slot_.answer(std::max(std::exchange(ordered_, 0), freed));
    if (now.resident < held) PoolAccess::give_back(held_, held - now.resident);
    if (promise_.bytes() > keep) {
        memory::Reservation rest;
        PoolAccess::take_from(rest, promise_, promise_.bytes() - keep);
    }
}

dstd::Error Holder::refused(dstd::StringView what) const {
    return refused(what, last_least_);
}

dstd::Error Holder::refused(dstd::StringView what, std::uint64_t bytes) const {
    if (query_ && query_->is_stopped()) return query_->stop_error(name_);
    return dstd::Error::from_format<"{}: no memory for {} bytes to {}">(
        dstd::Condition::OutOfMemory, name_, bytes, what);
}

void Holder::warn(std::uint64_t bytes) noexcept {
    if (std::exchange(has_warned_, true)) return;
    const std::uint64_t query =
        (std::uint64_t{PoolAccess::generation(run_)} << 16) |
        PoolAccess::id(run_);
    if (PoolAccess::id(run_) != 0 &&
        g_warned_query.exchange(query, std::memory_order_relaxed) == query)
        return;
    DFTRACER_UTILS_LOG_WARN(
        "{}: takes {} bytes past the memory budget, as nothing is left to "
        "spill",
        name_, bytes);
}

bool asks_room(const memory::Reservation* promise) noexcept {
    return promise || memory::explicit_hard_cap() != 0;
}

dstd::Optional<memory::Reservation> room_beside(
    const memory::Reservation* promise, std::size_t need) noexcept {
    if (promise) return room_past(promise->bytes(), need);
    memory::Reservation room = memory::detail::current_pool().try_reserve(need);
    if (!room) return dstd::nullopt;
    return room;
}

dstd::Optional<memory::Reservation> room_past(std::uint64_t has,
                                              std::size_t need) noexcept {
    memory::Reservation room =
        PoolAccess::reserve(memory::detail::current_pool(), 0);
    const auto more = static_cast<std::size_t>(left(need, has));
    if (more == 0) return room;
    for (const bool has_trimmed : {false, true}) {
        if (PoolAccess::try_once(room, more, AdmitMode::PastBudget).status ==
            memory::Status::Ok)
            return room;
        if (!has_trimmed) make_cap_room(more);
    }
    return dstd::nullopt;
}

}  // namespace dftracer::utils::dataframe
