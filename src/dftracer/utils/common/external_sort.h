// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_EXTERNAL_SORT_H
#define DFTRACER_UTILS_COMMON_EXTERNAL_SORT_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>

namespace dftracer::utils::common {

/// The `Join` of an @ref ExternalSorter that gives each record it took.
struct NoJoin {};

/// Sorts fixed-size records that do not fit in memory: a full buffer becomes a
/// sorted run in a @ref SpillFile, and drain() or next() merges the runs. Runs
/// too many for one merge are merged with their neighbours first, in files of
/// at most twice the record bytes. Input that fits the budget uses no disk.
///
/// `Less` must be a strict total order for a deterministic result; equal
/// records come out run by run. A `Join` with `operator()(Rec& into, const Rec&
/// next)` makes one record of those that are equal in order, in any order and
/// grouping, before they go to disk where it can. Not thread-safe. Errors are
/// @ref SpillFile's and those of the stop check, and each read after one gives
/// it again.
template <class Rec, class Less, class Join = NoJoin>
class ExternalSorter {
    static_assert(std::is_trivially_copyable_v<Rec>);
    static_assert(std::has_unique_object_representations_v<Rec>,
                  "records go to disk as raw bytes, so they must have no "
                  "padding; add an explicit zeroed pad member");

   public:
    /// Asked before each run that add() writes and each read of a merge, but
    /// not by add_run(). Its error ends the sort.
    using StopCheck = dstd::Function<dstd::Result<void>()>;

    /// A merge holds the list of runs, a window of at least 64 records for each
    /// run that is read and the block that a pass writes, all in the budget. A
    /// budget below least_bytes() counts as that, and a list that leaves less
    /// has that much beside it.
    ExternalSorter(Less less, std::uint64_t budget_bytes, StopCheck stop = {})
        : less_(std::move(less)),
          stop_(std::move(stop)),
          budget_(std::max(budget_bytes, least_bytes())),
          cap_(static_cast<std::size_t>(budget_ / sizeof(Rec))) {}

    /// The least budget: a merge of two runs into a third.
    static constexpr std::uint64_t least_bytes() noexcept {
        return 2 * LEAST_WAY_BYTES + MIN_CHUNK * sizeof(Rec) + JOIN_BYTES;
    }

    dstd::Result<void> add(const Rec& r) {
        if (buf_.size() == buf_.capacity())
            buf_.reserve(std::min(
                cap_, std::max<std::size_t>(1024, buf_.capacity() * 2)));
        buf_.push_back(r);
        if (buf_.size() >= cap_) return flush();
        return {};
    }

    /// Sorts `run` and writes it as a run of its own, then clears it, for a
    /// caller that fills buffers on several threads. Calls of add_run() may
    /// overlap each other, not add() or drain().
    dstd::Result<void> add_run(dstd::Vector<Rec>& run) {
        sort(run);
        SpillFile* file = nullptr;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (!file_) {
                auto created = SpillFile::create();
                if (!created) return dstd::Unexpected(created.error());
                file_ = std::move(*created);
            }
            file = file_.get();
        }
        auto at = file->append(run.data(), run.size() * sizeof(Rec));
        if (!at) return dstd::Unexpected(at.error());
        {
            std::lock_guard<std::mutex> lock(mu_);
            runs_.push_back({*at, run.size()});
        }
        run.clear();
        return {};
    }

    /// The runs that the records were written in, before any pass.
    std::size_t runs() const noexcept { return runs_.size() + merged_; }

    /// The bytes that the sorter holds now, in each phase.
    std::uint64_t held_bytes() const noexcept {
        return (buf_.capacity() + windows_.capacity() + block_.capacity()) *
                   sizeof(Rec) +
               readers_.capacity() * sizeof(Reader) +
               heap_.capacity() * sizeof(std::size_t) +
               (waiting_ ? sizeof(Rec) : 0) + list_bytes();
    }

    /// The part of held_bytes() for the list of runs, which grows with them.
    std::uint64_t list_bytes() const noexcept {
        return runs_.capacity() * sizeof(Run);
    }

    /// Calls `f(const Rec&)` for every record in order. One-shot.
    template <class F>
    dstd::Result<void> drain(F&& f) {
        auto done = advance([&](const Rec& r) {
            f(r);
            return true;
        });
        dstd::Vector<Rec>().swap(buf_);
        return done;
    }

    /// Writes the next records in order to `out` and returns how many, fewer
    /// than it holds only after the last one. No add() may follow the first
    /// call.
    dstd::Result<std::size_t> next(dstd::Span<Rec> out) {
        std::size_t n = 0;
        if (out.empty()) return n;
        auto done = advance([&](const Rec& r) {
            out[n++] = r;
            return n < out.size();
        });
        if (!done) return dstd::Unexpected(done.error());
        return n;
    }

   private:
    static constexpr std::size_t MIN_CHUNK = 64;
    static constexpr bool HAS_JOIN = !std::is_same_v<Join, NoJoin>;
    // A merge with a join keeps one record until it sees the next.
    static constexpr std::uint64_t JOIN_BYTES = HAS_JOIN ? sizeof(Rec) : 0;

    struct Run {
        std::uint64_t offset;
        std::uint64_t count;
    };

    // A run in a merge: what its window has left, and its part on disk.
    struct Reader {
        const Rec* at;
        const Rec* end;
        std::uint64_t offset;
        std::uint64_t left;
    };

    // What each run of a merge takes besides its window, and with the least.
    static constexpr std::uint64_t WAY_BYTES =
        sizeof(Reader) + sizeof(std::size_t);
    static constexpr std::uint64_t LEAST_WAY_BYTES =
        MIN_CHUNK * sizeof(Rec) + WAY_BYTES;

    struct After {
        const ExternalSorter* s;
        bool operator()(std::size_t a, std::size_t b) const {
            const Rec& x = *s->readers_[a].at;
            const Rec& y = *s->readers_[b].at;
            if (s->less_(x, y)) return false;
            if (s->less_(y, x)) return true;
            return a > b;
        }
    };

    dstd::Result<void> check_stop() const {
        return stop_ ? stop_() : dstd::Result<void>{};
    }

    void sort(dstd::Vector<Rec>& run) {
        std::sort(run.begin(), run.end(), less_);
        if constexpr (HAS_JOIN) {
            if (run.empty()) return;
            auto last = run.begin();
            for (auto it = last + 1; it != run.end(); ++it)
                if (less_(*last, *it))
                    *++last = *it;
                else
                    join_(*last, *it);
            run.erase(last + 1, run.end());
        }
    }

    dstd::Result<void> flush() {
        if (auto stopped = check_stop(); !stopped) return stopped;
        sort(buf_);
        if (!file_) {
            auto created = SpillFile::create();
            if (!created) return dstd::Unexpected(created.error());
            file_ = std::move(*created);
        }
        auto at = file_->append(buf_.data(), buf_.size() * sizeof(Rec));
        if (!at) return dstd::Unexpected(at.error());
        runs_.push_back({*at, buf_.size()});
        buf_.clear();
        return {};
    }

    // What a merge may hold beside the list of runs and the record that waits.
    std::uint64_t merge_bytes() const noexcept {
        return std::max(dstd::bits::sub_sat(budget_, list_bytes()),
                        least_bytes()) -
               JOIN_BYTES;
    }

    // False at the end of the run.
    dstd::Result<bool> refill(std::size_t i) {
        Reader& rd = readers_[i];
        if (rd.left == 0) return false;
        if (auto stopped = check_stop(); !stopped)
            return dstd::Unexpected(stopped.error());
        const auto n =
            static_cast<std::size_t>(std::min<std::uint64_t>(window_, rd.left));
        Rec* const to = windows_.data() + i * window_;
        auto got = file_->read(rd.offset, to, n * sizeof(Rec));
        if (!got) return dstd::Unexpected(got.error());
        rd.at = to;
        rd.end = to + n;
        rd.offset += n * sizeof(Rec);
        rd.left -= n;
        return true;
    }

    // Reads the first records of `runs` into windows that share `bytes`.
    dstd::Result<void> open_merge(dstd::Span<const Run> runs,
                                  std::uint64_t bytes) {
        std::uint64_t longest = 0;
        for (const Run& run : runs) longest = std::max(longest, run.count);
        const std::uint64_t each =
            dstd::bits::sub_sat(bytes / runs.size(), WAY_BYTES) / sizeof(Rec);
        window_ = static_cast<std::size_t>(
            std::min(longest, std::max<std::uint64_t>(each, MIN_CHUNK)));
        if (windows_.size() != runs.size() * window_ ||
            readers_.capacity() != runs.size()) {
            close_merge();
            windows_.resize(runs.size() * window_);
        }
        readers_.clear();
        readers_.reserve(runs.size());
        heap_.clear();
        heap_.reserve(runs.size());
        for (std::size_t i = 0; i < runs.size(); ++i) {
            readers_.push_back(
                {nullptr, nullptr, runs[i].offset, runs[i].count});
            auto more = refill(i);
            if (!more.has_value()) return dstd::Unexpected(more.error());
            if (!*more) continue;
            heap_.push_back(i);
            std::push_heap(heap_.begin(), heap_.end(), After{this});
        }
        return {};
    }

    void close_merge() noexcept {
        dstd::NoFillVector<Rec>().swap(windows_);
        dstd::Vector<Reader>().swap(readers_);
        dstd::Vector<std::size_t>().swap(heap_);
    }

    // Gives `f` the next records of the open merge until it returns false.
    template <class F>
    dstd::Result<void> merge(F&& f) {
        const auto give = [&](const Rec& r) {
            if constexpr (!HAS_JOIN) {
                return f(r);
            } else if (!waiting_) {
                waiting_ = r;
                return true;
            } else if (less_(*waiting_, r)) {
                const Rec done = std::exchange(*waiting_, r);
                return f(done);
            } else {
                join_(*waiting_, r);
                return true;
            }
        };
        bool wanted = true;
        while (wanted && !heap_.empty()) {
            std::pop_heap(heap_.begin(), heap_.end(), After{this});
            const std::size_t i = heap_.back();
            Reader& rd = readers_[i];
            wanted = give(*rd.at);
            if (++rd.at == rd.end) {
                auto more = refill(i);
                if (!more.has_value()) return dstd::Unexpected(more.error());
                if (!*more) {
                    heap_.pop_back();
                    continue;
                }
            }
            std::push_heap(heap_.begin(), heap_.end(), After{this});
        }
        if constexpr (HAS_JOIN)
            if (wanted && waiting_) {
                f(std::as_const(*waiting_));
                waiting_.reset();
            }
        return {};
    }

    // Merges `runs` into one at the end of `to`, in blocks of `block` records.
    dstd::Result<Run> merge_into(SpillFile& to, dstd::Span<const Run> runs,
                                 std::uint64_t bytes, std::size_t block) {
        Run out{to.size(), 0};
        block_.reserve(block);
        block_.clear();
        dstd::Result<void> wrote;
        const auto write = [&] {
            out.count += block_.size();
            auto at = to.append(block_.data(), block_.size() * sizeof(Rec));
            if (!at) wrote = dstd::Unexpected(at.error());
            block_.clear();
            return wrote.has_value();
        };
        auto done = open_merge(runs, bytes);
        if (done)
            done = merge([&](const Rec& r) {
                block_.push_back(r);
                return block_.size() < block || write();
            });
        if (!done) return dstd::Unexpected(done.error());
        if (wrote && !block_.empty()) write();
        if (!wrote) return dstd::Unexpected(wrote.error());
        return out;
    }

    // Merges neighbours until one merge of `bytes` bytes takes the runs, or
    // each run once. The runs of a whole pass go to a new file, as only a file
    // that goes gives its space back.
    dstd::Result<void> pass(std::uint64_t bytes) {
        const std::size_t count = runs_.size();
        const auto most = static_cast<std::size_t>(bytes / LEAST_WAY_BYTES);
        const std::size_t block =
            std::max<std::size_t>(MIN_CHUNK, bytes / 8 / sizeof(Rec));
        const std::uint64_t windows = bytes - block * sizeof(Rec);
        const auto ways = static_cast<std::size_t>(windows / LEAST_WAY_BYTES);
        const bool is_whole = (count + ways - 1) / ways > most;
        dstd::UniquePtr<SpillFile> fresh;
        if (is_whole) {
            auto created = SpillFile::create();
            if (!created) return dstd::Unexpected(created.error());
            fresh = std::move(*created);
        }
        std::size_t extra = is_whole ? count : count - most;
        std::size_t kept = 0;
        for (std::size_t at = 0; at < count;) {
            const std::size_t n = std::min({ways, extra + 1, count - at});
            if (n == 1 && !is_whole) {
                runs_[kept++] = runs_[at++];
                continue;
            }
            auto merged = merge_into(
                fresh ? *fresh : *file_,
                dstd::Span<const Run>(runs_).subspan(at, n), windows, block);
            if (!merged) return dstd::Unexpected(merged.error());
            runs_[kept++] = *merged;
            extra -= n - 1;
            at += n;
        }
        runs_.resize(kept);
        merged_ += count - kept;
        if (fresh) file_ = std::move(fresh);
        return {};
    }

    dstd::Result<void> open() {
        if (runs_.empty()) {
            sort(buf_);
            return {};
        }
        if (!buf_.empty()) {
            auto flushed = flush();
            if (!flushed) return flushed;
        }
        dstd::Vector<Rec>().swap(buf_);
        const std::uint64_t bytes = merge_bytes();
        while (runs_.size() > bytes / LEAST_WAY_BYTES) {
            auto passed = pass(bytes);
            if (!passed) return passed;
        }
        dstd::Vector<Rec>().swap(block_);
        return open_merge(runs_, bytes);
    }

    /// Gives `f` the next records in order until it returns false.
    template <class F>
    dstd::Result<void> advance(F&& f) {
        if (failed_) return dstd::Unexpected(*failed_);
        dstd::Result<void> done;
        if (!std::exchange(opened_, true)) done = open();
        if (done && runs_.empty()) {
            while (at_ < buf_.size() && f(std::as_const(buf_[at_++]))) {
            }
            return done;
        }
        if (done) done = merge(f);
        if (!done) failed_ = done.error();
        if (!done || heap_.empty()) close_merge();
        return done;
    }

    Less less_;
    [[no_unique_address]] Join join_;
    StopCheck stop_;
    std::uint64_t budget_;
    std::size_t cap_;
    dstd::Vector<Rec> buf_;
    dstd::Vector<Run> runs_;
    std::size_t merged_ = 0;  // the runs that passes took away
    // The open merge: a window of `window_` records for each run, and a heap of
    // those with a record left, the least one on top.
    dstd::NoFillVector<Rec> windows_;
    std::size_t window_ = 0;
    dstd::Vector<Reader> readers_;
    dstd::Vector<std::size_t> heap_;
    dstd::Optional<Rec> waiting_;  // what the join of a merge may still change
    dstd::Vector<Rec> block_;      // the records that a pass writes next
    std::size_t at_ = 0;
    bool opened_ = false;
    dstd::Optional<dstd::Error> failed_;
    dstd::UniquePtr<SpillFile> file_;
    std::mutex mu_;
};

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_EXTERNAL_SORT_H
