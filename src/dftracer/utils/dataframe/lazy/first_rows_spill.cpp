// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/internal/radix_dedup.h>
#include <dftracer/utils/dataframe/internal/row_keys.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dataframe/internal/value_key.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazy/hash_arena.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/queue.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <memory>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// Writes the pending ids as one morsel and empties `ids`.
dstd::Result<void> write_ids(spill::Spool& out,
                             dstd::RawBuffer<std::int64_t>& ids) {
    if (ids.empty()) return {};
    const auto n = static_cast<std::int64_t>(ids.size());
    DFTRACER_UTILS_TRY(
        BufferView cells,
        try_copy_buffer(ids.data(), ids.size() * sizeof(std::int64_t)));
    dstd::Vector<Series> cols;
    cols.push_back(flat_over(TypeId::Int64, std::move(cells), n));
    ids.clear();
    return out.add(std::move(cols), n);
}

// Fan-out width for the partitioned first-seen dedup below.
constexpr std::size_t DEDUP_PARTITIONS = 32;

// What one distinct key counts beside its own bytes in the size of the keys
// that sends the rest of the input to disk.
constexpr std::size_t DEDUP_ENTRY_OVERHEAD = 48;

// Grace-hash-distinct spill fan-out and recursion bound (unique() below): a
// partition that still exceeds budget after fanning out is re-partitioned
// with a depth-salted hash, capped so a single hot key (which always lands in
// the same partition, however deep) cannot recurse forever.
constexpr int UNIQUE_SPILL_FANOUT = 16;

constexpr int UNIQUE_SPILL_MAX_DEPTH = 3;

constexpr std::int64_t UNIQUE_SPILL_MIN_LEAF_ROWS = 64;

constexpr std::size_t SURVIVOR_CHUNK = 512;

// Survivor lists read at once while the spool is replayed, each a chunk at a
// time; more lists are merged into longer ones first, so the memory does not
// grow with the number of hash leaves.
constexpr std::size_t MAX_READ_SURVIVORS = 64;

// The value key of each row of a morsel, and its hash.
struct HashedKeys {
    RowKeyTexts texts;
    Scratch<std::uint64_t> hashes;

    dstd::StringView key(std::int64_t row) const {
        return texts.keys[static_cast<std::size_t>(row)];
    }
    std::uint64_t hash(std::int64_t row) const {
        return hashes[static_cast<std::size_t>(row)];
    }
};

dstd::Result<HashedKeys> hashed_keys(dstd::Span<const Series> cols,
                                     std::int64_t rows) {
    HashedKeys out;
    DFTRACER_UTILS_TRY(out.hashes, Scratch<std::uint64_t>::try_make(
                                       static_cast<std::size_t>(rows)));
    DFTRACER_UTILS_TRY(
        out.texts,
        row_keys(rows, [&](std::int64_t i, PartKey& key, KeyRefusal& refusal) {
            for (const Series& c : cols) append_value_key(key, c, i, refusal);
            out.hashes[static_cast<std::size_t>(i)] =
                dstd::hash::xxh3_64(key.row());
        }));
    return out;
}

// How many rows each key had so far, up to `most`.
class KeyCounts {
   public:
    enum class Added : std::uint8_t {
        Counted,  // one of the first `most` rows of its key
        Past,     // the key had `most` rows before
        Refused,  // no memory, and nothing changed
    };

    KeyCounts(memory::Pool& pool, std::int64_t most)
        : pool_(&pool), keys_(pool), most_(most) {}

    // One more row of `key`, which had `before()` rows when it is new here.
    template <class Before>
    Added add(std::uint64_t hash, dstd::StringView key, Before&& before) {
        // A key with one row to keep needs no count.
        if (most_ > 1 && !has_free_count()) return Added::Refused;
        const std::int32_t id = keys_.insert(hash, key);
        if (id == HashArena::REFUSED) return Added::Refused;
        if (id == HashArena::NEW) {
            key_bytes_ += key.size();
            const std::int64_t had = before();
            if (most_ > 1) counts_.push_back(std::min(had + 1, most_));
            return had < most_ ? Added::Counted : Added::Past;
        }
        if (most_ == 1) return Added::Past;
        std::int64_t& count = counts_[static_cast<std::size_t>(id)];
        if (count == most_) return Added::Past;
        ++count;
        return Added::Counted;
    }

    std::int64_t count(std::uint64_t hash, dstd::StringView key) const {
        const std::int32_t id = keys_.find(hash, key);
        if (id < 0) return 0;
        return most_ == 1 ? 1 : counts_[static_cast<std::size_t>(id)];
    }

    std::uint64_t bytes() const {
        return keys_.bytes() + counts_.capacity() * sizeof(std::int64_t);
    }
    // At most what bytes() gives after `keys` more rows with `key_bytes` of
    // key, none longer than `key_max`.
    std::uint64_t bytes_after(std::size_t keys, std::size_t key_bytes,
                              std::size_t key_max) const {
        std::size_t room = counts_.capacity();
        if (most_ > 1 && counts_.size() + keys > room)
            room = std::max(2 * room, 2 * (counts_.size() + keys));
        return keys_.bytes_after(keys, key_bytes, key_max) +
               room * sizeof(std::int64_t);
    }
    // The size that counts against the budget.
    std::uint64_t state_bytes() const {
        return key_bytes_ + keys_.size() * DEDUP_ENTRY_OVERHEAD;
    }

   private:
    bool has_free_count() {
        const std::size_t n = counts_.size();
        if (n < counts_.capacity()) return true;
        const memory::detail::Scope scope(*pool_);
        return counts_.try_reserve(std::max<std::size_t>(2 * n, 64))
            .has_value();
    }

    memory::Pool* pool_;
    HashArena keys_;
    std::int64_t most_;
    dstd::RawBuffer<std::int64_t> counts_;
    std::uint64_t key_bytes_ = 0;
};

// The part of "keep the first `keep` rows of each key" that runs past the
// memory budget. The rows still to come are spooled in order; only their
// (row id, key) pairs are hash-partitioned to disk, so a partition holds ids in
// ascending order and the first `keep` it sees per key are the survivors, which
// come out already sorted. An oversized partition is split again with a
// salted hash. The spool is then replayed and only the surviving rows are
// emitted, so no row data is merged and every list is read in sequence.
class FirstRowsSpill {
   public:
    // The rows of a key, by its hash and text, before the first row here.
    using Already =
        dstd::Function<std::int64_t(std::uint64_t, dstd::StringView)>;

    // `gov` is the owning cursor's. `held` is what that cursor keeps in memory
    // beside the spool.
    FirstRowsSpill(std::uint64_t budget, std::int64_t keep,
                   std::int64_t first_id, Already already, Governor& gov,
                   std::uint64_t held)
        : gov_(gov),
          held_(held),
          budget_(budget),
          keep_(keep),
          next_id_(first_id),
          replay_id_(first_id),
          already_(std::move(already)),
          spool_(budget / share::SPOOL),
          parts_(spill::make_part_spools(UNIQUE_SPILL_FANOUT, budget)) {}

    dstd::Result<void> add(Morsel&& m, const HashedKeys& keys) {
        const std::int64_t n = m.rows;
        DFTRACER_UTILS_TRY(
            const PartRows rows,
            rows_by_part(
                n, UNIQUE_SPILL_FANOUT, [&](std::int64_t i) -> std::size_t {
                    const std::uint64_t hash = keys.hash(i);
                    if (already_(hash, keys.key(i)) >= keep_)
                        return PartRows::NONE;
                    return dstd::hash::partition_of(hash, UNIQUE_SPILL_FANOUT);
                }));
        for (std::size_t p = 0; p < UNIQUE_SPILL_FANOUT; ++p) {
            if (rows.of(p).empty()) continue;
            DFTRACER_UTILS_TRY_VOID(add_ids(*parts_[p], rows.of(p), keys));
        }
        next_id_ += n;
        auto added = spool_.add(std::move(m.columns), n);
        if (!added) return added;
        if (!has_cap(budget_)) return {};
        std::uint64_t held = held_;
        for (const auto& part : parts_) held += part->memory_bytes();
        if (gov_.check(held + spool_.memory_bytes(), spool_.memory_bytes()) !=
            0) {
            auto spilled = spool_.spill();
            if (!spilled) return spilled.error();
            gov_.spilled(held + spool_.memory_bytes(), spool_.memory_bytes());
        }
        return {};
    }

    // What the spool holds in memory.
    std::uint64_t memory_bytes() const noexcept {
        return spool_.memory_bytes();
    }

    // Asks `already` for the last time.
    coro::CoroTask<dstd::Result<void>> finish() {
        gov_.settle();
        survivors_out_ = make_lists();
        for (dstd::UniquePtr<spill::Spool>& part : parts_) {
            auto settling = settle(std::move(part), 0);
            auto settled = co_await std::move(settling);
            if (!settled) co_return settled;
        }
        while (survivors_.size() > MAX_READ_SURVIVORS) {
            // The lists of this round are read, so the next ones need a file of
            // their own.
            survivors_out_ = make_lists();
            Lists merged;
            for (std::size_t at = 0; at < survivors_.size();
                 at += MAX_READ_SURVIVORS) {
                const std::size_t end =
                    std::min(survivors_.size(), at + MAX_READ_SURVIVORS);
                if (end - at == 1) {
                    merged.push_back(std::move(survivors_[at]));
                    continue;
                }
                Lists group;
                for (std::size_t i = at; i < end; ++i)
                    group.push_back(std::move(survivors_[i]));
                auto merging = merge_survivors(std::move(group));
                auto list = co_await std::move(merging);
                if (!list) co_return list.error();
                merged.push_back(std::move(*list));
            }
            survivors_ = std::move(merged);
        }
        for (dstd::UniquePtr<spill::Spool>& list : survivors_) {
            auto run = open_list(std::move(list));
            if (!run) co_return run.error();
            runs_.push_back(std::move(*run));
        }
        survivors_.clear();
        auto replay = spool_.reader();
        if (!replay) co_return replay.error();
        replay_ = std::move(*replay);
        co_return dstd::Result<void>{};
    }

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) {
        if (runs_.empty()) co_return MorselResult(dstd::nullopt);
        for (;;) {
            auto replay_task = replay_->next(max_rows);
            auto m = co_await std::move(replay_task).or_fail();
            if (!m) break;
            const std::int64_t lo = replay_id_;
            const std::int64_t hi = lo + m->rows;
            replay_id_ = hi;
            // Each row is on one list only.
            dstd::RawBuffer<std::int64_t> keep;
            auto room = keep.try_reserve(static_cast<std::size_t>(m->rows));
            if (!room) co_return room.error();
            for (Run& r : runs_) {
                while (!r.done) {
                    if (!r.cur || r.pos >= r.cur->rows) {
                        auto run_task = r.reader->next(SURVIVOR_CHUNK);
                        r.cur = co_await std::move(run_task).or_fail();
                        r.pos = 0;
                        if (!r.cur) {
                            r.done = true;
                            break;
                        }
                    }
                    const std::int64_t id =
                        r.cur->columns[0].data<std::int64_t>()[r.pos];
                    if (id >= hi) break;
                    keep.push_back(id - lo);
                    ++r.pos;
                }
            }
            if (keep.empty()) continue;
            std::sort(keep.begin(), keep.end());
            const auto kept =
                try_take({}, frame_of(std::move(m->columns)), keep);
            if (!kept) co_return kept.error();
            co_return morsel_of({}, *kept);
        }
        co_return MorselResult(dstd::nullopt);
    }

   private:
    using Lists = dstd::Vector<dstd::UniquePtr<spill::Spool>>;

    struct Run {
        dstd::UniquePtr<spill::Spool> list;
        // Reads `list`, so it goes first.
        dstd::UniquePtr<Cursor> reader;
        dstd::Optional<Morsel> cur;
        std::int64_t pos = 0;
        bool done = false;
    };

    static dstd::Result<Run> open_list(dstd::UniquePtr<spill::Spool> list) {
        auto reader = list->reader();
        if (!reader) return reader.error();
        Run run;
        run.list = std::move(list);
        run.reader = std::move(*reader);
        return run;
    }

    // Adds the ids and the keys of `rows` to `part`.
    dstd::Result<void> add_ids(spill::Spool& part,
                               dstd::Span<const std::int64_t> rows,
                               const HashedKeys& keys) {
        std::size_t text = 0;
        for (const std::int64_t row : rows) text += keys.key(row).size();
        DFTRACER_UTILS_TRY(
            TextWriter texts,
            TextWriter::try_make(TypeId::String, rows.size(), text));
        DFTRACER_UTILS_TRY(BufferView cells,
                           try_make_buffer(rows.size() * sizeof(std::int64_t)));
        auto* ids = reinterpret_cast<std::int64_t*>(writable(cells));
        for (const std::int64_t row : rows) {
            *ids++ = next_id_ + row;
            texts.append(keys.key(row));
            texts.end_row();
        }
        const auto count = static_cast<std::int64_t>(rows.size());
        dstd::Vector<Series> cols;
        cols.push_back(flat_over(TypeId::Int64, std::move(cells), count));
        cols.push_back(std::move(texts).finish());
        return part.add(std::move(cols), count);
    }

    // The file of the lists that are written now.
    dstd::SharedPtr<spill::RunFiles> make_lists() const {
        return dstd::make_shared<spill::RunFiles>(std::size_t{1},
                                                  std::uint64_t{0});
    }

    // The sorted row ids of several survivor lists as one sorted list.
    coro::CoroTask<dstd::Result<dstd::UniquePtr<spill::Spool>>> merge_survivors(
        Lists lists) {
        dstd::Vector<Run> heads;
        heads.reserve(lists.size());
        for (dstd::UniquePtr<spill::Spool>& list : lists) {
            auto run = open_list(std::move(list));
            if (!run) co_return run.error();
            heads.push_back(std::move(*run));
        }
        using Entry = dstd::Pair<std::int64_t, std::size_t>;
        dstd::PriorityQueue<Entry, std::greater<Entry>> heap;
        const auto load =
            [&](std::size_t k) -> coro::CoroTask<dstd::Result<void>> {
            Run& r = heads[k];
            auto task = r.reader->next(SURVIVOR_CHUNK);
            r.cur = co_await std::move(task).or_fail();
            r.pos = 0;
            if (r.cur)
                heap.emplace(r.cur->columns[0].data<std::int64_t>()[0], k);
            co_return dstd::Result<void>{};
        };
        for (std::size_t k = 0; k < heads.size(); ++k) {
            auto loading = load(k);
            auto loaded = co_await std::move(loading);
            if (!loaded) co_return loaded.error();
        }
        auto out =
            dstd::make_unique<spill::Spool>(std::uint64_t{0}, survivors_out_);
        dstd::RawBuffer<std::int64_t> ids;
        auto room = ids.try_reserve(SURVIVOR_CHUNK);
        if (!room) co_return room.error();
        const auto flush = [&]() { return write_ids(*out, ids); };
        while (!heap.empty()) {
            const std::size_t k = heap.top().second;
            heap.pop();
            Run& r = heads[k];
            ids.push_back(r.cur->columns[0].data<std::int64_t>()[r.pos]);
            if (ids.size() == SURVIVOR_CHUNK) {
                auto flushed = flush();
                if (!flushed) co_return flushed.error();
            }
            if (++r.pos < r.cur->rows) {
                heap.emplace(r.cur->columns[0].data<std::int64_t>()[r.pos], k);
            } else {
                auto loading = load(k);
                auto loaded = co_await std::move(loading);
                if (!loaded) co_return loaded.error();
            }
        }
        auto flushed = flush();
        if (!flushed) co_return flushed.error();
        co_return std::move(out);
    }

    // A partition that fits a fraction of the budget is counted in memory; a
    // larger one is split again (until the depth limit or too few rows).
    coro::CoroTask<dstd::Result<void>> settle(
        dstd::UniquePtr<spill::Spool> rows, int depth) {
        auto opened = rows->reader();
        if (!opened) co_return opened.error();
        auto reader = std::move(*opened);
        if (depth < UNIQUE_SPILL_MAX_DEPTH &&
            rows->total_bytes() > budget_ / share::SMALL &&
            rows->rows() > UNIQUE_SPILL_MIN_LEAF_ROWS) {
            auto sub = spill::make_part_spools(UNIQUE_SPILL_FANOUT, budget_);
            for (;;) {
                auto task = reader->next(DEFAULT_BATCH_SIZE);
                auto m = co_await std::move(task).or_fail();
                if (!m) break;
                const Series& keys = m->columns[1];
                const auto pick = rows_by_part(
                    m->rows, UNIQUE_SPILL_FANOUT, [&](std::int64_t i) {
                        return dstd::hash::partition_of(
                            keys.string_at(i), UNIQUE_SPILL_FANOUT, depth + 1);
                    });
                if (!pick) co_return pick.error();
                const DataFrame mf = frame_of(std::move(m->columns));
                for (std::size_t p = 0; p < UNIQUE_SPILL_FANOUT; ++p) {
                    if (pick->of(p).empty()) continue;
                    auto part = try_take({}, mf, pick->of(p));
                    if (!part) co_return part.error();
                    const std::int64_t count = part->num_rows();
                    auto wrote = sub[p]->add(std::move(part->columns), count);
                    if (!wrote) co_return wrote;
                }
            }
            reader.reset();
            rows.reset();
            for (dstd::UniquePtr<spill::Spool>& part : sub) {
                auto settling = settle(std::move(part), depth + 1);
                auto settled = co_await std::move(settling);
                if (!settled) co_return settled;
            }
            co_return dstd::Result<void>{};
        }
        KeyCounts emitted(memory::detail::current_pool(), keep_);
        auto out =
            dstd::make_unique<spill::Spool>(std::uint64_t{0}, survivors_out_);
        dstd::RawBuffer<std::int64_t> ids;
        auto room = ids.try_reserve(SURVIVOR_CHUNK);
        if (!room) co_return room.error();
        const auto flush = [&]() { return write_ids(*out, ids); };
        for (;;) {
            auto task = reader->next(DEFAULT_BATCH_SIZE);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const std::int64_t* row_ids = m->columns[0].data<std::int64_t>();
            for (std::int64_t i = 0; i < m->rows; ++i) {
                const dstd::StringView key = m->columns[1].string_at(i);
                const std::uint64_t hash = dstd::hash::xxh3_64(key);
                const auto added =
                    emitted.add(hash, key, [&] { return already_(hash, key); });
                if (added == KeyCounts::Added::Refused)
                    co_return dstd::no_memory(key.size());
                if (added == KeyCounts::Added::Past) continue;
                ids.push_back(row_ids[i]);
                if (ids.size() == SURVIVOR_CHUNK) {
                    auto flushed = flush();
                    if (!flushed) co_return flushed;
                }
            }
        }
        auto flushed = flush();
        if (!flushed) co_return flushed;
        if (out->rows() > 0) survivors_.push_back(std::move(out));
        co_return dstd::Result<void>{};
    }

    Governor& gov_;
    std::uint64_t held_;
    std::uint64_t budget_;
    std::int64_t keep_;
    std::int64_t next_id_;
    std::int64_t replay_id_;
    Already already_;
    spill::Spool spool_;
    Lists parts_;
    // Takes the lists that are written now.
    dstd::SharedPtr<spill::RunFiles> survivors_out_;
    Lists survivors_;
    dstd::Vector<Run> runs_;
    dstd::UniquePtr<Cursor> replay_;
};

// The first `keep` rows of each distinct key, in input order. A null key is a
// key of its own. The fast path holds only the distinct keys and streams input
// and output morsel by morsel. When those keys outgrow half of the budget, the
// rest of the input goes through FirstRowsSpill.
class FirstRowsCursor : public EndingCursor {
   public:
    // `key_idx` names the key columns, or none for every column. `is_ordered`
    // says that the rows keep the order that the input claims.
    FirstRowsCursor(dstd::UniquePtr<Cursor> in, dstd::StringView name,
                    dstd::Optional<dstd::Vector<std::int64_t>> key_idx,
                    dstd::Vector<dstd::String> key_names, std::int64_t keep,
                    bool is_ordered, std::uint64_t budget)
        : in_(std::move(in)),
          name_(name),
          key_idx_(std::move(key_idx)),
          key_names_(std::move(key_names)),
          keep_(keep),
          is_ordered_(is_ordered),
          budget_(budget),
          gov_(name) {
        // The keys never leave the cursor, so they live in its Scratch pool.
        memory::Pool& pool =
            gov_.pool() ? *gov_.pool() : memory::detail::current_pool();
        const std::size_t parts =
            parallel_backend_installed() ? DEDUP_PARTITIONS : 1;
        seen_.reserve(parts);
        while (seen_.size() < parts)
            seen_.push_back(dstd::make_unique<KeyCounts>(pool, keep));
    }

    std::uint64_t resident_bytes() const override { return gov_.reserved(); }

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        if (keep_ <= 0) co_return MorselResult(dstd::nullopt);
        while (!spilling_) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) co_return MorselResult(dstd::nullopt);
            MorselResult out = named(name_, first_rows(std::move(*m)));
            if (!out || *out) co_return out;
        }
        if (!external_) {
            auto spilling = spill_rest(max_rows);
            auto spilled = co_await std::move(spilling);
            spilled = named(name_, std::move(spilled));
            if (!spilled) co_return spilled.error();
        }
        auto replaying = external_->next(max_rows);
        auto rows = co_await std::move(replaying);
        co_return named(name_, std::move(rows));
    }

    void close() override {
        in_.reset();
        external_.reset();
        seen_.clear();
        gov_.spilled(0);
    }

   private:
    KeyCounts& seen_of(std::uint64_t hash) const {
        return *seen_[dstd::hash::partition_of(hash, seen_.size())];
    }

    dstd::Result<HashedKeys> keys_of(const Morsel& m) {
        dstd::Vector<Series> cols;
        if (key_idx_) {
            for (const std::int64_t k : *key_idx_)
                cols.push_back(m.columns[static_cast<std::size_t>(k)].share());
        } else {
            for (const Series& c : m.columns) cols.push_back(c.share());
        }
        // Refuses columns whose values the rows so far key in another form.
        for (std::size_t k = 0; k < cols.size(); ++k)
            DFTRACER_UTILS_TRY_VOID(forms_.add(k, cols[k]));
        DFTRACER_UTILS_TRY_VOID(forms_.check_keys(name_, key_names_));
        return hashed_keys(cols, m.rows);
    }

    // The rows of `m` that are among the first of their key, if any.
    MorselResult first_rows(Morsel&& m) {
        DFTRACER_UTILS_TRY(const HashedKeys keys, keys_of(m));
        DFTRACER_UTILS_TRY(
            const PartRows parts,
            rows_by_part(m.rows, seen_.size(), [&](std::int64_t i) {
                return dstd::hash::partition_of(keys.hash(i), seen_.size());
            }));
        // The keys cannot leave memory, so a request from another holder frees
        // nothing and only a refused grow sends the rest of the input to disk.
        if (has_cap(budget_) &&
            gov_.check(key_bytes_after(keys, parts), 0) != 0)
            spilling_ = true;
        DFTRACER_UTILS_TRY(auto is_kept, Scratch<std::uint8_t>::try_make(
                                             static_cast<std::size_t>(m.rows)));
        TaskRefusals no_memory;
        parallel_for(static_cast<std::int64_t>(seen_.size()), 1,
                     [&](std::int64_t b, std::int64_t e) {
                         for (auto p = static_cast<std::size_t>(b);
                              p < static_cast<std::size_t>(e); ++p)
                             for (const std::int64_t row : parts.of(p)) {
                                 const auto added = seen_[p]->add(
                                     keys.hash(row), keys.key(row),
                                     [] { return std::int64_t{0}; });
                                 if (added == KeyCounts::Added::Refused) {
                                     no_memory.keep(
                                         dstd::no_memory(keys.key(row).size()));
                                     return;
                                 }
                                 is_kept[static_cast<std::size_t>(row)] =
                                     added == KeyCounts::Added::Counted;
                             }
                     });
        DFTRACER_UTILS_TRY_VOID(no_memory.result());
        rows_read_ += m.rows;
        std::uint64_t held = 0;
        for (const auto& part : seen_) held += part->state_bytes();
        if (budget_ > 0 && held > budget_ / share::SPILL_STATE)
            spilling_ = true;

        dstd::RawBuffer<std::int64_t> kept;
        DFTRACER_UTILS_TRY_VOID(kept.try_reserve(is_kept.size()));
        for (std::int64_t i = 0; i < m.rows; ++i)
            if (is_kept[static_cast<std::size_t>(i)] != 0) kept.push_back(i);
        if (kept.empty()) return MorselResult(dstd::nullopt);
        DataFrame rows = frame_of(std::move(m.columns));
        if (kept.size() < is_kept.size()) {
            DFTRACER_UTILS_TRY(rows, try_take({}, rows, kept));
        }
        MorselResult out = morsel_of({}, rows);
        if (!out || !is_ordered_) return out;
        (*out)->ordering = m.ordering;
        (*out)->ordered_column = m.ordered_column;
        (*out)->ordered_descending = m.ordered_descending;
        return out;
    }

    // What the keys would hold if every key of a morsel were new.
    std::uint64_t key_bytes_after(const HashedKeys& keys,
                                  const PartRows& parts) const {
        std::uint64_t total = 0;
        for (std::size_t p = 0; p < seen_.size(); ++p) {
            std::size_t bytes = 0;
            std::size_t longest = 0;
            for (const std::int64_t row : parts.of(p)) {
                bytes += keys.key(row).size();
                longest = std::max(longest, keys.key(row).size());
            }
            total += seen_[p]->bytes_after(parts.of(p).size(), bytes, longest);
        }
        return total;
    }

    // Reads the rest of the input into the spill. The keys go once the spill
    // has asked them.
    coro::CoroTask<dstd::Result<void>> spill_rest(std::int64_t max_rows) {
        std::uint64_t held = 0;
        for (const auto& part : seen_) held += part->bytes();
        external_ = dstd::make_unique<FirstRowsSpill>(
            budget_, keep_, rows_read_,
            [this](std::uint64_t hash, dstd::StringView key) {
                return seen_of(hash).count(hash, key);
            },
            gov_, held);
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const auto keys = keys_of(*m);
            if (!keys) co_return keys.error();
            auto added = external_->add(std::move(*m), *keys);
            if (!added) co_return added;
        }
        in_.reset();
        auto finishing = external_->finish();
        auto finished = co_await std::move(finishing);
        if (!finished) co_return finished;
        seen_.clear();
        // The spool is read from here on, so no spill can free its rows.
        gov_.spilled(external_->memory_bytes(), 0);
        co_return dstd::Result<void>{};
    }

    dstd::UniquePtr<Cursor> in_;
    dstd::StringView name_;
    dstd::Optional<dstd::Vector<std::int64_t>> key_idx_;
    dstd::Vector<dstd::String> key_names_;
    std::int64_t keep_;
    bool is_ordered_;
    std::uint64_t budget_;
    // Its pool closes after the keys free.
    Governor gov_;
    // Each part has the keys of its hashes, so tasks fill the parts apart.
    dstd::Vector<dstd::UniquePtr<KeyCounts>> seen_;
    dstd::UniquePtr<FirstRowsSpill> external_;
    PartForms forms_{PartForms::Meet::Value};
    std::int64_t rows_read_ = 0;
    bool spilling_ = false;
};

}  // namespace

namespace lazy_internal {

CursorResult make_head_by(dstd::UniquePtr<Cursor> in,
                          dstd::Vector<std::int64_t> key_idx,
                          dstd::Vector<dstd::String> key_names, std::int64_t n,
                          std::uint64_t budget) {
    return dstd::make_unique<FirstRowsCursor>(
        std::move(in), "head_by", std::move(key_idx), std::move(key_names), n,
        true, budget);
}

CursorResult make_unique_rows(dstd::UniquePtr<Cursor> in,
                              dstd::Vector<dstd::String> sch,
                              dstd::Vector<std::int64_t> key_idx,
                              std::uint64_t budget) {
    dstd::Optional<dstd::Vector<std::int64_t>> keys;
    dstd::Vector<dstd::String> names = std::move(sch);
    if (!key_idx.empty()) {
        dstd::Vector<dstd::String> some;
        for (const std::int64_t k : key_idx)
            some.push_back(names[static_cast<std::size_t>(k)]);
        names = std::move(some);
        keys = std::move(key_idx);
    }
    return dstd::make_unique<FirstRowsCursor>(std::move(in), "unique",
                                              std::move(keys), std::move(names),
                                              1, false, budget);
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
