// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_STORE_WRITER_EXTENTS_H
#define DFTRACER_UTILS_STORE_WRITER_EXTENTS_H

#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/store/wait_round.h>

#include <atomic>
#include <cstdint>
#include <mutex>

namespace dftracer::utils::store::engine {

/// What a writer holds now, the most it ever held, and how its takes went.
struct WriterExtentsCounters {
    std::uint64_t quota = 0;
    std::uint64_t held = 0;
    std::uint64_t peak_held = 0;
    std::uint64_t busy = 0;
    std::uint64_t over_quota = 0;
    /// Bytes release() was asked to give back beyond what was held. Always
    /// zero unless the same bytes are released twice.
    std::uint64_t over_released = 0;
    std::uint64_t reservation = 0;
    std::uint64_t reserved = 0;
    /// The announced waits that had to wait for a release.
    std::uint64_t waiters = 0;
};

/// The segment bytes one writer holds, charged as a reservation of `pool`.
/// take() refuses with Busy while earlier bytes are not written, except when
/// nothing is held. A writer that sees a failed extent write must latch(),
/// since discarded bytes are never released. Thread safe.
class WriterExtents {
   public:
    class Claim;

    enum class Take : std::uint8_t {
        Taken,           ///< charged, and the reservation holds them
        TakenOverQuota,  ///< charged past the quota; the reservation may not
                         ///< hold them
        Busy,     ///< nothing charged: earlier bytes are not written yet,
                  ///< or a claim of another caller is first in line
        OverCap,  ///< nothing charged: the hard cap refused
    };

    /// @p quota_bytes is the most take() charges while anything is held. It
    /// must not be zero.
    WriterExtents(std::uint64_t quota_bytes, memory::Pool& pool) noexcept;
    ~WriterExtents();
    WriterExtents(const WriterExtents&) = delete;
    WriterExtents& operator=(const WriterExtents&) = delete;
    WriterExtents(WriterExtents&&) = delete;
    WriterExtents& operator=(WriterExtents&&) = delete;

    /// Charges @p bytes, or refuses them. Never blocks and never waits for
    /// the pool: a refused reservation past the quota is taken anyway, unless
    /// the hard cap refused it. A take larger than the quota that is refused
    /// puts @p claim in line.
    Take take(std::uint64_t bytes, Claim* claim = nullptr);
    /// Lowers `held` by @p bytes, up to what it holds, and resumes every
    /// waiter of this count. Runs on the thread that completed the write.
    void release(std::uint64_t bytes) noexcept;
    /// Ends every wait of this count at once, now and later. Runs from any
    /// thread that observed an error the writer cannot recover from.
    void latch() noexcept;
    /// Counts as a release of no bytes: resumes every waiter, so a waiter that
    /// saw a write in flight and did not seal looks again once that write is
    /// done.
    void nudge() noexcept;
    bool latched() const noexcept {
        return latched_.load(std::memory_order_acquire);
    }

    /**
     * @brief The place in line of a caller that retries a take. A take larger
     * than the quota joins the line when it is refused, and no other caller
     * gets bytes while one is in line. The place ends when its take is charged
     * or when this object is destroyed, so a caller that fails, gives up or is
     * stopped holds back nobody.
     */
    class Claim {
       public:
        explicit Claim(WriterExtents& extents) noexcept : extents_(&extents) {}
        Claim(const Claim&) = delete;
        Claim& operator=(const Claim&) = delete;
        ~Claim() {
            if (in_line_) extents_->leave(*this);
        }

        /// True while the caller waits for its turn. For the caller only.
        bool in_line() const noexcept { return in_line_; }

       private:
        friend class WriterExtents;

        WriterExtents* extents_;
        /// Guarded by the mutex of the extents.
        Claim* next_ = nullptr;
        /// Only the calls of the claim's own caller change it.
        bool in_line_ = false;
    };

    /**
     * @brief An announced wait, ended when it is destroyed. Create it before
     * the waiter seals, so an appender sees it or the seal sees the appender's
     * bytes. A release after it was made sets its event.
     */
    class WaitAnnounce {
       public:
        /// For the caller that retries with @p claim, or with none.
        explicit WaitAnnounce(WriterExtents& extents,
                              const Claim* claim = nullptr);
        WaitAnnounce(const WaitAnnounce&) = delete;
        WaitAnnounce& operator=(const WaitAnnounce&) = delete;
        ~WaitAnnounce();

        /// What to wait for, or null when a retry can succeed now: nothing is
        /// held and no other claim is first in line, or latched.
        coro::AsyncEvent* event();

       private:
        WriterExtents* extents_;
        const Claim* claim_;
        dstd::SharedPtr<coro::AsyncEvent> event_;
        bool counted_ = false;
    };

    bool waiting() const noexcept;

    std::uint64_t quota() const noexcept { return quota_; }

    WriterExtentsCounters counters() const;

   private:
    /// The caller holds the mutex.
    bool first_in_line_locked(const Claim* claim) const noexcept {
        return first_claim_ == nullptr || first_claim_ == claim;
    }
    /// Takes the claim out of the line. True when it was the first. The caller
    /// holds the mutex.
    bool leave_locked(Claim& claim) noexcept;
    void leave(Claim& claim) noexcept;
    memory::Status grow(std::uint64_t bytes) noexcept;
    memory::Status grow_forced(std::uint64_t bytes) noexcept;
    void charge(std::uint64_t bytes) noexcept;

    mutable std::mutex mutex_;
    memory::Reservation reservation_;
    /// Ends with the next release, nudge or latch.
    WaitRound round_;
    Claim* first_claim_ = nullptr;
    Claim* last_claim_ = nullptr;
    memory::Pool* pool_ = nullptr;
    std::uint64_t quota_ = 0;
    std::uint64_t held_ = 0;
    std::uint64_t waiters_ = 0;
    std::uint64_t peak_held_ = 0;
    std::uint64_t busy_count_ = 0;
    std::uint64_t over_quota_count_ = 0;
    std::uint64_t over_released_ = 0;
    std::atomic<bool> latched_{false};
    std::atomic<std::uint64_t> waits_{0};
};

}  // namespace dftracer::utils::store::engine

#endif  // DFTRACER_UTILS_STORE_WRITER_EXTENTS_H
