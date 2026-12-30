// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/detail/parked.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/store/writer_extents.h>

#include <algorithm>

namespace dftracer::utils::store::engine {

WriterExtents::WriterExtents(std::uint64_t quota_bytes,
                             memory::Pool& pool) noexcept
    : pool_(&pool), quota_(quota_bytes) {}

WriterExtents::~WriterExtents() { reservation_.release(); }

memory::Status WriterExtents::grow(std::uint64_t bytes) noexcept {
    if (reservation_)
        return memory::detail::PoolAccess::try_grow(reservation_, bytes);
    reservation_ = pool_->try_reserve(bytes);
    return reservation_.status();
}

// A cap refusal that other requests hold is Pending from the pool. It is
// still the cap's refusal: no wait under the lock and no charge, so the
// commit fails and can be tried again.
memory::Status WriterExtents::grow_forced(std::uint64_t bytes) noexcept {
    memory::Status status = memory::Status::Ok;
    if (reservation_) {
        status = memory::detail::PoolAccess::grow(reservation_, bytes);
    } else {
        reservation_ = memory::detail::PoolAccess::reserve(*pool_, bytes);
        status = reservation_.status();
    }
    if (status == memory::Status::Pending &&
        memory::detail::last_reserve_cap_wait()) {
        return memory::Status::OverCap;
    }
    return status;
}

void WriterExtents::charge(std::uint64_t bytes) noexcept {
    held_ += bytes;
    if (held_ > peak_held_) peak_held_ = held_;
}

WriterExtents::Take WriterExtents::take(std::uint64_t bytes, Claim* claim) {
    std::lock_guard<std::mutex> lock(mutex_);
    const bool first = first_in_line_locked(claim);
    if (first && held_ + bytes <= quota_) {
        const memory::Status grown = grow(bytes);
        if (grown == memory::Status::Ok) {
            charge(bytes);
            if (claim != nullptr) leave_locked(*claim);
            return Take::Taken;
        }
        // A release need not make room under the cap, so no retry waits.
        if (grown == memory::Status::OverCap) return Take::OverCap;
    }
    if (!first || held_ != 0) {
        ++busy_count_;
        if (claim != nullptr && !claim->in_line_ && bytes > quota_) {
            claim->in_line_ = true;
            coro::detail::fifo_push<&Claim::next_>(first_claim_, last_claim_,
                                                   claim);
        }
        return Take::Busy;
    }
    // Nothing is held, so no write can free room. Charge past the quota and ask
    // the pool anyway, so a manager under pressure sees the request. The hard
    // cap's refusal charges nothing.
    if (grow_forced(bytes) == memory::Status::OverCap) return Take::OverCap;
    charge(bytes);
    // A waiter behind this claim waits for the release of these bytes.
    if (claim != nullptr) leave_locked(*claim);
    ++over_quota_count_;
    return Take::TakenOverQuota;
}

bool WriterExtents::leave_locked(Claim& claim) noexcept {
    if (!claim.in_line_) return false;
    const bool first = first_claim_ == &claim;
    coro::detail::fifo_remove<&Claim::next_>(first_claim_, last_claim_, &claim);
    claim.in_line_ = false;
    return first;
}

void WriterExtents::leave(Claim& claim) noexcept {
    WaitRound::Event ended;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (leave_locked(claim)) ended = round_.end();
    }
    if (ended) ended->set();
}

void WriterExtents::release(std::uint64_t bytes) noexcept {
    WaitRound::Event ended;
    memory::Reservation freed;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (bytes > held_) {
            over_released_ += bytes - held_;
            bytes = held_;
        }
        if (bytes != 0) {
            held_ -= bytes;
            const std::uint64_t charged = std::min(
                bytes, static_cast<std::uint64_t>(reservation_.bytes()));
            if (charged != 0)
                memory::detail::PoolAccess::take_from(freed, reservation_,
                                                      charged);
            ended = round_.end();
        }
    }
    // Past the lock: the bytes leave the pool here.
    freed.release();
    if (ended) ended->set();
}

void WriterExtents::latch() noexcept {
    if (latched_.exchange(true, std::memory_order_acq_rel)) return;
    WaitRound::Event ended;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ended = round_.end();
    }
    if (ended) ended->set();
}

void WriterExtents::nudge() noexcept {
    WaitRound::Event ended;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ended = round_.end();
    }
    if (ended) ended->set();
}

WriterExtents::WaitAnnounce::WaitAnnounce(WriterExtents& extents,
                                          const Claim* claim)
    : extents_(&extents), claim_(claim) {
    extents_->waits_.fetch_add(1, std::memory_order_seq_cst);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    std::lock_guard<std::mutex> lock(extents_->mutex_);
    // A latch that came before the lock ends no later round.
    if (!extents_->latched()) event_ = extents_->round_.join();
}

coro::AsyncEvent* WriterExtents::WaitAnnounce::event() {
    if (!event_) return nullptr;
    std::lock_guard<std::mutex> lock(extents_->mutex_);
    if (extents_->held_ == 0 && extents_->first_in_line_locked(claim_)) {
        return nullptr;
    }
    if (!counted_) ++extents_->waiters_;
    counted_ = true;
    return event_.get();
}

WriterExtents::WaitAnnounce::~WaitAnnounce() {
    if (counted_) {
        std::lock_guard<std::mutex> lock(extents_->mutex_);
        --extents_->waiters_;
    }
    extents_->waits_.fetch_sub(1, std::memory_order_relaxed);
}

bool WriterExtents::waiting() const noexcept {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    return waits_.load(std::memory_order_relaxed) != 0;
}

WriterExtentsCounters WriterExtents::counters() const {
    std::lock_guard<std::mutex> lock(mutex_);
    WriterExtentsCounters out;
    out.quota = quota_;
    out.held = held_;
    out.peak_held = peak_held_;
    out.busy = busy_count_;
    out.over_quota = over_quota_count_;
    out.over_released = over_released_;
    out.waiters = waiters_;
    out.reservation = static_cast<std::uint64_t>(reservation_.bytes());
    out.reserved =
        pool_ != nullptr ? static_cast<std::uint64_t>(pool_->reserved()) : 0;
    return out;
}

}  // namespace dftracer::utils::store::engine
