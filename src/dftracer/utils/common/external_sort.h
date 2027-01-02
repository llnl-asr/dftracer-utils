// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_EXTERNAL_SORT_H
#define DFTRACER_UTILS_COMMON_EXTERNAL_SORT_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>

namespace dftracer::utils::common {

/// The `Join` of an @ref ExternalSorter that gives each record it took.
struct NoJoin {};

/// A record of an @ref ExternalSorter and the text behind it, of
/// `record.text_bytes` bytes. The sorter owns the text.
template <class Rec>
struct Texted {
    Rec record;
    const char* data;

    dstd::StringView text() const noexcept {
        return {data, static_cast<std::size_t>(record.text_bytes)};
    }
    /// Its bytes on disk.
    std::size_t bytes() const noexcept {
        return sizeof(Rec) + static_cast<std::size_t>(record.text_bytes);
    }
};

/// Records and their texts in one block: the texts from its front on, in the
/// order they came, and the records from its back on.
template <class Rec>
class TextedBuffer {
   public:
    using Item = Texted<Rec>;

    bool empty() const noexcept { return size_ == 0; }
    std::size_t size() const noexcept { return size_; }
    std::size_t capacity() const noexcept { return block_.capacity(); }
    /// Whether one more record with a text of `bytes` bytes has room.
    bool has_room(std::size_t bytes) const noexcept {
        const std::size_t room = first_ * sizeof(Item) - text_bytes_;
        return room >= sizeof(Item) && room - sizeof(Item) >= bytes;
    }
    void reserve(std::size_t items) {
        dstd::NoFillVector<Item> wider(items);
        std::copy_n(chars(), text_bytes_,
                    reinterpret_cast<char*>(wider.data()));
        const std::size_t first = items - size_;
        std::copy_n(block_.data() + first_, size_, wider.data() + first);
        first_ = first;
        block_.swap(wider);
    }
    /// It must have the room.
    void push_back(Rec r, dstd::StringView text) {
        r.text_bytes = text.size();
        std::copy_n(text.data(), text.size(), chars() + text_bytes_);
        text_bytes_ += text.size();
        block_[--first_] = {r, nullptr};
        ++size_;
    }
    /// The records, the last one first, each with its text. They are valid
    /// until the next change.
    dstd::Span<Item> items() noexcept {
        const char* text = chars();
        for (std::size_t i = first_ + size_; i-- > first_;) {
            block_[i].data = text;
            text += block_[i].record.text_bytes;
        }
        return {block_.data() + first_, size_};
    }
    /// Keeps the first `n` of items(), for a reader of them.
    void keep(std::size_t n) noexcept { size_ = n; }
    const Item& operator[](std::size_t i) const noexcept {
        return block_[first_ + i];
    }
    void clear() noexcept {
        first_ = block_.size();
        size_ = 0;
        text_bytes_ = 0;
    }

   private:
    char* chars() noexcept { return reinterpret_cast<char*>(block_.data()); }

    dstd::NoFillVector<Item> block_;
    std::size_t first_ = 0;
    std::size_t size_ = 0;
    std::size_t text_bytes_ = 0;
};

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
///
/// A record with a member `text_bytes` has that many bytes of text behind it,
/// in memory and on disk. Its `Less` and the callbacks get a @ref Texted, whose
/// text is valid in that call alone. Its `Join` is `bool operator()(const Item&
/// kept, const Item& next)`, which says whether `next` goes. Runs are read in
/// windows that hold the longest record, in place of 64 records.
template <class Rec, class Less, class Join = NoJoin>
class ExternalSorter {
    static constexpr bool HAS_TEXT = requires(const Rec& of) { of.text_bytes; };
    static_assert(std::is_trivially_copyable_v<Rec>);
    static_assert(std::has_unique_object_representations_v<Rec>,
                  "records go to disk as raw bytes, so they must have no "
                  "padding; add an explicit zeroed pad member");

   public:
    /// Asked before each run that add() writes and each read of a merge, but
    /// not by add_run(). Its error ends the sort.
    using StopCheck = dstd::Function<dstd::Result<void>()>;
    /// What is sorted.
    using Item = std::conditional_t<HAS_TEXT, Texted<Rec>, Rec>;

    /// A merge holds the list of runs, a window of at least 64 records for each
    /// run that is read and the block that a pass writes, all in the budget. A
    /// budget below least_bytes() counts as that, and a list that leaves less
    /// has that much beside it.
    ExternalSorter(Less less, std::uint64_t budget_bytes, StopCheck stop = {})
        : less_(std::move(less)),
          stop_(std::move(stop)),
          budget_(std::max(budget_bytes, least_bytes())),
          cap_(static_cast<std::size_t>((budget_ - write_bytes()) /
                                        sizeof(Item))) {}

    /// The least budget: a merge of two runs into a third.
    static constexpr std::uint64_t least_bytes() noexcept {
        return merge_floor(MIN_CHUNK);
    }
    /// The same for the records that it has, as a merge holds two of the
    /// longest.
    std::uint64_t floor_bytes() const noexcept {
        return merge_floor(least_window());
    }

    dstd::Result<void> add(const Rec& r)
        requires(!HAS_TEXT)
    {
        if (buf_.size() == buf_.capacity())
            buf_.reserve(std::min(
                cap_, std::max<std::size_t>(1024, buf_.capacity() * 2)));
        buf_.push_back(r);
        if (buf_.size() >= cap_) return flush();
        return {};
    }

    /// The same for a record and its text, whose size it sets.
    dstd::Result<void> add(const Rec& r, dstd::StringView text)
        requires HAS_TEXT
    {
        longest_ = std::max(longest_, sizeof(Rec) + text.size());
        while (!buf_.has_room(text.size())) {
            if (buf_.capacity() < cap_) {
                buf_.reserve(std::min(
                    cap_, std::max<std::size_t>(64, buf_.capacity() * 2)));
            } else if (!buf_.empty()) {
                if (auto flushed = flush(); !flushed) return flushed;
            } else {
                return write_alone(r, text);
            }
        }
        buf_.push_back(r, text);
        return {};
    }

    /// Sorts `run` and writes it as a run of its own, then clears it, for a
    /// caller that fills buffers on several threads. Calls of add_run() may
    /// overlap each other, not add() or drain().
    dstd::Result<void> add_run(dstd::Vector<Rec>& run)
        requires(!HAS_TEXT)
    {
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
        return buf_.capacity() * sizeof(Item) +
               (windows_.capacity() + block_.capacity()) * sizeof(Cell) +
               readers_.capacity() * sizeof(Reader) +
               heap_.capacity() * sizeof(std::size_t) +
               (waiting_ ? sizeof(Rec) : 0) + list_bytes();
    }

    /// The part of held_bytes() for the list of runs, which grows with them.
    std::uint64_t list_bytes() const noexcept {
        return runs_.capacity() * sizeof(Run);
    }

    /// Calls `f(const Item&)` for every record in order. One-shot.
    template <class F>
    dstd::Result<void> drain(F&& f) {
        auto done = read_while([&](const Item& r) {
            f(r);
            return true;
        });
        buf_ = Buffer();
        return done;
    }

    /// Writes the next records in order to `out` and returns how many, fewer
    /// than it holds only after the last one. No add() may follow the first
    /// call.
    dstd::Result<std::size_t> next(dstd::Span<Rec> out)
        requires(!HAS_TEXT)
    {
        std::size_t n = 0;
        if (out.empty()) return n;
        auto done = read_while([&](const Rec& r) {
            out[n++] = r;
            return n < out.size();
        });
        if (!done) return dstd::Unexpected(done.error());
        return n;
    }

    /// Gives `f` the next records in order until it returns false.
    /// As next(), no add() may follow the first call.
    template <class F>
    dstd::Result<void> read_while(F&& f) {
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

   private:
    // Windows, blocks and runs are counted in these: whole records, or the
    // bytes of records and texts with no gap.
    using Cell = std::conditional_t<HAS_TEXT, char, Rec>;
    using Buffer =
        std::conditional_t<HAS_TEXT, TextedBuffer<Rec>, dstd::Vector<Rec>>;
    static constexpr std::size_t MIN_CHUNK = HAS_TEXT ? 4096 : 64;
    // A flush gathers records and their texts in a block of this many bytes at
    // most.
    static constexpr std::uint64_t MOST_WRITE_BYTES = std::uint64_t{64} << 10;
    static constexpr bool HAS_JOIN = !std::is_same_v<Join, NoJoin>;
    // A merge with a join keeps one record until it sees the next. It compares
    // texts where they are.
    static constexpr std::uint64_t JOIN_BYTES =
        HAS_JOIN && !HAS_TEXT ? sizeof(Rec) : 0;

    struct Run {
        std::uint64_t offset;
        std::uint64_t count;
    };

    // A run in a merge: what its window has left, and its part on disk.
    struct Reader {
        const Cell* at;
        const Cell* end;
        std::uint64_t offset;
        std::uint64_t left;
    };

    // What each run of a merge takes besides its window, and with the least.
    static constexpr std::uint64_t WAY_BYTES =
        sizeof(Reader) + sizeof(std::size_t);
    static constexpr std::uint64_t least_way(std::size_t window) noexcept {
        return window * sizeof(Cell) + WAY_BYTES;
    }
    static constexpr std::uint64_t merge_floor(std::size_t window) noexcept {
        return 2 * least_way(window) + MIN_CHUNK * sizeof(Cell) + JOIN_BYTES;
    }
    std::size_t least_window() const noexcept {
        return std::max(MIN_CHUNK, longest_);
    }
    std::uint64_t write_bytes() const noexcept {
        if constexpr (HAS_TEXT)
            return std::clamp<std::uint64_t>(budget_ / 8, MIN_CHUNK,
                                             MOST_WRITE_BYTES);
        else
            return 0;
    }

    static decltype(auto) item_at(const Cell* at) noexcept {
        if constexpr (HAS_TEXT) {
            Item out;
            std::memcpy(&out.record, at, sizeof(Rec));
            out.data = at + sizeof(Rec);
            return out;
        } else {
            return (*at);
        }
    }
    // Whether the window of `rd` has its next record whole.
    static bool has_record(const Reader& rd) noexcept {
        const auto left = static_cast<std::size_t>(rd.end - rd.at);
        if constexpr (HAS_TEXT)
            return left >= sizeof(Rec) &&
                   item_at(rd.at).record.text_bytes <= left - sizeof(Rec);
        else
            return left != 0;
    }

    struct After {
        const ExternalSorter* s;
        bool operator()(std::size_t a, std::size_t b) const {
            const Item& x = item_at(s->readers_[a].at);
            const Item& y = item_at(s->readers_[b].at);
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

    void sort(TextedBuffer<Rec>& run) {
        const dstd::Span<Item> items = run.items();
        std::sort(items.begin(), items.end(), less_);
        if constexpr (HAS_JOIN) {
            std::size_t kept = 0;
            for (const Item& next : items)
                if (kept == 0 || less_(items[kept - 1], next) ||
                    !join_(std::as_const(items[kept - 1]), next))
                    items[kept++] = next;
            run.keep(kept);
        }
    }

    dstd::Result<void> open_file() {
        if (file_) return {};
        auto created = SpillFile::create();
        if (!created) return dstd::Unexpected(created.error());
        file_ = std::move(*created);
        return {};
    }

    dstd::Result<void> flush() {
        if (auto stopped = check_stop(); !stopped) return stopped;
        sort(buf_);
        if (auto opened = open_file(); !opened) return opened;
        if constexpr (HAS_TEXT) {
            RunWriter out(*this, *file_,
                          static_cast<std::size_t>(write_bytes()));
            for (std::size_t i = 0; i < buf_.size() && out.put(buf_[i]); ++i) {
            }
            auto run = out.finish();
            if (!run) return dstd::Unexpected(run.error());
            runs_.push_back(*run);
        } else {
            auto at = file_->append(buf_.data(), buf_.size() * sizeof(Rec));
            if (!at) return dstd::Unexpected(at.error());
            runs_.push_back({*at, buf_.size()});
        }
        buf_.clear();
        return {};
    }

    // A record that is longer than the buffer is a run.
    dstd::Result<void> write_alone(Rec r, dstd::StringView text) {
        if (auto stopped = check_stop(); !stopped) return stopped;
        if (auto opened = open_file(); !opened) return opened;
        r.text_bytes = text.size();
        RunWriter out(*this, *file_, 0);
        out.put({r, text.data()});
        auto run = out.finish();
        if (!run) return dstd::Unexpected(run.error());
        runs_.push_back(*run);
        return {};
    }

    // Writes sorted records as one run at the end of `to`, in blocks of `block`
    // cells. put() is false after an error, which finish() gives.
    class RunWriter {
       public:
        RunWriter(ExternalSorter& of, SpillFile& to, std::size_t block)
            : cells_(of.block_), to_(to), block_(block), out_{to.size(), 0} {
            cells_.reserve(block);
            cells_.clear();
        }
        bool put(const Item& r) {
            if constexpr (!HAS_TEXT) {
                cells_.push_back(r);
                return cells_.size() < block_ || write();
            } else {
                const std::size_t bytes = r.bytes();
                if (bytes > block_ - cells_.size() && !write()) return false;
                const auto* const head =
                    reinterpret_cast<const char*>(&r.record);
                if (bytes > block_) {
                    const dstd::ByteView parts[] = {{head, sizeof(Rec)},
                                                    r.text()};
                    return wrote(to_.append_blocks(parts), bytes);
                }
                cells_.insert(cells_.end(), head, head + sizeof(Rec));
                cells_.insert(cells_.end(), r.data,
                              r.data + r.record.text_bytes);
                return true;
            }
        }
        dstd::Result<Run> finish() {
            if (done_) write();
            if (!done_) return dstd::Unexpected(done_.error());
            return out_;
        }

       private:
        bool write() {
            if (cells_.empty()) return true;
            const bool is_done =
                wrote(to_.append(cells_.data(), cells_.size() * sizeof(Cell)),
                      cells_.size());
            cells_.clear();
            return is_done;
        }
        bool wrote(const dstd::Result<std::uint64_t>& at, std::size_t count) {
            if (!at) done_ = dstd::Unexpected(at.error());
            out_.count += count;
            return done_.has_value();
        }

        dstd::Vector<Cell>& cells_;
        SpillFile& to_;
        std::size_t block_;
        Run out_;
        dstd::Result<void> done_;
    };

    // What a merge may hold beside the list of runs and the record that waits.
    std::uint64_t merge_bytes() const noexcept {
        return std::max(dstd::bits::sub_sat(budget_, list_bytes()),
                        floor_bytes()) -
               JOIN_BYTES;
    }

    // Reads on behind the start of a record that the window has. False at the
    // end of the run.
    dstd::Result<bool> refill(std::size_t i) {
        Reader& rd = readers_[i];
        const auto held = static_cast<std::size_t>(rd.end - rd.at);
        if (rd.left == 0 && held == 0) return false;
        if (auto stopped = check_stop(); !stopped)
            return dstd::Unexpected(stopped.error());
        const auto n = static_cast<std::size_t>(
            std::min<std::uint64_t>(window_ - held, rd.left));
        Cell* const to = windows_.data() + i * window_;
        if (held != 0) std::memmove(to, rd.at, held * sizeof(Cell));
        auto got = file_->read(rd.offset, to + held, n * sizeof(Cell));
        if (!got) return dstd::Unexpected(got.error());
        rd.at = to;
        rd.end = to + held + n;
        rd.offset += n * sizeof(Cell);
        rd.left -= n;
        if (!has_record(rd))
            return make_error<"sort: a record on disk is cut">(ErrorCode::Io);
        return true;
    }

    // Reads the first records of `runs` into windows that share `bytes`.
    dstd::Result<void> open_merge(dstd::Span<const Run> runs,
                                  std::uint64_t bytes) {
        std::uint64_t longest = 0;
        for (const Run& run : runs) longest = std::max(longest, run.count);
        const std::uint64_t each =
            dstd::bits::sub_sat(bytes / runs.size(), WAY_BYTES) / sizeof(Cell);
        window_ = static_cast<std::size_t>(
            std::min(longest, std::max<std::uint64_t>(each, least_window())));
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
        dstd::NoFillVector<Cell>().swap(windows_);
        dstd::Vector<Reader>().swap(readers_);
        dstd::Vector<std::size_t>().swap(heap_);
    }

    // Goes to the next record of run `i`. False at the end of the run.
    dstd::Result<bool> step(std::size_t i) {
        Reader& rd = readers_[i];
        if constexpr (HAS_TEXT)
            rd.at += item_at(rd.at).bytes();
        else
            ++rd.at;
        if (has_record(rd)) return true;
        return refill(i);
    }

    // Gives `f` the next records of the open merge until it returns false. The
    // other runs give up what joins the least record while that is in its
    // window.
    template <class F>
    dstd::Result<void> merge_texts(F&& f) {
        const auto take_least = [&] {
            std::pop_heap(heap_.begin(), heap_.end(), After{this});
            const std::size_t i = heap_.back();
            heap_.pop_back();
            return i;
        };
        const auto put_back = [&](std::size_t i) -> dstd::Result<void> {
            auto more = step(i);
            if (!more.has_value()) return dstd::Unexpected(more.error());
            if (!*more) return {};
            heap_.push_back(i);
            std::push_heap(heap_.begin(), heap_.end(), After{this});
            return {};
        };
        bool wanted = true;
        while (wanted && !heap_.empty()) {
            const std::size_t i = take_least();
            const Item least = item_at(readers_[i].at);
            if constexpr (HAS_JOIN)
                while (!heap_.empty()) {
                    const Item next = item_at(readers_[heap_.front()].at);
                    if (less_(least, next) || !join_(least, next)) break;
                    if (auto put = put_back(take_least()); !put) return put;
                }
            wanted = f(least);
            if (auto put = put_back(i); !put) return put;
        }
        return {};
    }

    template <class F>
    dstd::Result<void> merge(F&& f) {
        if constexpr (HAS_TEXT)
            return merge_texts(std::forward<F>(f));
        else
            return merge_records(std::forward<F>(f));
    }

    template <class F>
    dstd::Result<void> merge_records(F&& f) {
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

    // Merges `runs` into one at the end of `to`, in blocks of `block` cells.
    dstd::Result<Run> merge_into(SpillFile& to, dstd::Span<const Run> runs,
                                 std::uint64_t bytes, std::size_t block) {
        RunWriter out(*this, to, block);
        auto done = open_merge(runs, bytes);
        if (done) done = merge([&](const Item& r) { return out.put(r); });
        if (!done) return dstd::Unexpected(done.error());
        return out.finish();
    }

    // Merges neighbours until one merge of `bytes` bytes takes the runs, or
    // each run once. The runs of a whole pass go to a new file, as only a file
    // that goes gives its space back.
    dstd::Result<void> pass(std::uint64_t bytes) {
        const std::size_t count = runs_.size();
        const std::uint64_t way = least_way(least_window());
        const auto most = static_cast<std::size_t>(bytes / way);
        const std::size_t block = std::max<std::size_t>(
            MIN_CHUNK, std::min(bytes / 8, bytes - 2 * way) / sizeof(Cell));
        const std::uint64_t windows = bytes - block * sizeof(Cell);
        const auto ways = static_cast<std::size_t>(windows / way);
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
        buf_ = Buffer();
        dstd::Vector<Cell>().swap(block_);
        const std::uint64_t bytes = merge_bytes();
        while (runs_.size() > bytes / least_way(least_window())) {
            auto passed = pass(bytes);
            if (!passed) return passed;
        }
        dstd::Vector<Cell>().swap(block_);
        return open_merge(runs_, bytes);
    }

    Less less_;
    [[no_unique_address]] Join join_;
    StopCheck stop_;
    std::uint64_t budget_;
    std::size_t cap_;
    Buffer buf_;
    std::size_t longest_ = 0;  // the bytes of the longest record with a text
    dstd::Vector<Run> runs_;
    std::size_t merged_ = 0;   // the runs that passes took away
    // The open merge: a window of `window_` records for each run, and a heap of
    // those with a record left, the least one on top.
    dstd::NoFillVector<Cell> windows_;
    std::size_t window_ = 0;
    dstd::Vector<Reader> readers_;
    dstd::Vector<std::size_t> heap_;
    dstd::Optional<Rec> waiting_;  // what the join of a merge may still change
    dstd::Vector<Cell> block_;     // the records that a pass writes next
    std::size_t at_ = 0;
    bool opened_ = false;
    dstd::Optional<dstd::Error> failed_;
    dstd::UniquePtr<SpillFile> file_;
    std::mutex mu_;
};

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_EXTERNAL_SORT_H
