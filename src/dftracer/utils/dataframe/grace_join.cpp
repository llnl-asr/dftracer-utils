// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/grace_join.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/key_view.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/radix_dedup.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/lazy/hash_arena.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/big_endian.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash/partition.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/lookup.h>
#include <dftracer/utils/json/line.h>
#include <dftracer/utils/memory/config.h>

#include <algorithm>
#include <atomic>
#include <functional>
#include <limits>
#include <stdexcept>
#include <utility>

namespace dftracer::utils::dataframe {

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<std::uint64_t> g_grace_rows_read{0};
std::atomic<std::uint64_t> g_grace_disk_part_count{0};
std::atomic<std::uint64_t> g_grace_split_count{0};
std::atomic<std::uint64_t> g_grace_index_count{0};
std::atomic<std::uint64_t> g_grace_mark_page_bytes{0};
std::atomic<std::uint64_t> g_grace_mark_writes{0};
#endif

namespace {

constexpr std::size_t MIN_PARTS = 2;
constexpr std::size_t MIN_FIRST_PARTS = 32;
constexpr std::size_t MAX_PARTS = 256;
constexpr std::size_t UNMATCHABLE_PARTS = 2;
constexpr int MAX_LEVEL = 4;
// Left rows probed before the first probe has shown how many a row makes.
constexpr std::int64_t FIRST_PROBE_ROWS = 8;
constexpr std::size_t NEST_BUCKETS = 1024;
// To find the group of a row once more costs about what a write of this many
// bytes does. A run of narrow rows is thus written to a file a group, and one
// of wide rows is read again for each group while there are few.
constexpr std::uint64_t ROW_COST_BYTES = 64;
constexpr std::uint32_t MOST_REREADS = 20;
// The columns of a morsel read from disk, and the stored bytes they came from.
constexpr std::uint64_t READ_COPIES = 2;
// The work that an error names.
constexpr dstd::StringView SPLIT_ROWS = "split its rows";
constexpr dstd::StringView READ_ROWS = "read its rows from disk";
constexpr dstd::StringView MARK_ROWS = "mark its left rows";

std::atomic<std::uint64_t> g_blocks{0};

// The joins whose left rows that no block matched leave once, at the end.
bool defers_left(JoinHow how) {
    return how == JoinHow::Left || how == JoinHow::Outer ||
           how == JoinHow::Nest;
}

dstd::Result<std::size_t> index_of(dstd::Span<const dstd::String> names,
                                   dstd::StringView name) {
    const auto it = std::find(names.begin(), names.end(), name);
    if (it == names.end()) return not_found<"join: no column named {}">(name);
    return static_cast<std::size_t>(it - names.begin());
}

dstd::Vector<dstd::SharedString> shared_names(
    dstd::Span<const dstd::String> names) {
    dstd::Vector<dstd::SharedString> out;
    out.reserve(names.size());
    for (const dstd::String& n : names) out.emplace_back(dstd::StringView{n});
    return out;
}

// The most parts of one split: as many as gather writes of the full size for
// both sides in an eighth of the budget.
std::size_t most_parts(std::uint64_t budget) {
    const std::uint64_t fit =
        budget / share::SMALL / (2 * spill::spool_write_bytes());
    std::size_t n = MIN_FIRST_PARTS;
    while (n < MAX_PARTS && 2 * n <= fit) n *= 2;
    return n;
}

// How many parts, at most `most`, leave about `target` of `bytes` in each.
std::size_t parts_for(std::uint64_t bytes, std::uint64_t target,
                      std::size_t most) {
    target = std::max<std::uint64_t>(target, 1);
    std::size_t n = MIN_PARTS;
    while (n < most && static_cast<std::uint64_t>(n) * target < bytes) n *= 2;
    return n;
}

dstd::Result<Series> flat(const Series& c) {
    return c.is_flat() ? dstd::Result<Series>(c.share())
                       : try_materialize(*c.handle());
}

std::uint64_t block_bytes(std::uint64_t budget) {
    return std::max<std::uint64_t>(budget / share::SPILL_STATE / 4, 1);
}

dstd::Result<dstd::Vector<Series>> flat_keys(
    const DataFrame& f, dstd::Span<const std::size_t> key) {
    dstd::Vector<Series> out;
    out.reserve(key.size());
    for (const std::size_t k : key) {
        DFTRACER_UTILS_TRY(Series column, flat(f.columns[k]));
        out.push_back(std::move(column));
    }
    return out;
}

// Whether `text` can be a JSON string, number or bool, by how it starts.
bool starts_as_scalar(dstd::StringView text) {
    const dstd::StringView from = json::trim_space(text);
    if (from.empty()) return false;
    return from[0] == '"' || from[0] == '-' ||
           (from[0] >= '0' && from[0] <= '9') || from.starts_with("true") ||
           from.starts_with("false");
}

// Appends the key that splits a text cell, JSON or not. A probe can compare it
// by its bytes, by its JSON value, or as a JSON string of it, so all cells that
// one of these finds equal get one key: the value inside of the quotes.
dstd::Result<void> append_text_key(dstd::String& out, dstd::StringView cell) {
    // The key of the string that holds `cell`, and the one read from it.
    dstd::String held;
    dstd::String key;
    while (starts_as_scalar(cell)) {
        key.clear();
        DFTRACER_UTILS_TRY(const bool has_key,
                           dataframe::query::try_append_json_key(key, cell));
        if (!has_key) break;
        if (!duql::string_key_text(key)) {
            DFTRACER_UTILS_TRY_VOID(dataframe::query::reserve_key_part(out, 0));
            duql::append_rounded_key(out, key);
            return {};
        }
        std::swap(held, key);
        cell = *duql::string_key_text(held);
    }
    // A probe reads the text of a JSON cell without the white space around it.
    cell = json::trim_space(cell);
    DFTRACER_UTILS_TRY_VOID(
        dataframe::query::reserve_key_part(out, cell.size()));
    duql::append_string_key(out, cell);
    return {};
}

// The keys of a side's rows, equal where a probe finds two rows equal: a probe
// of two columns of one type compares the values, any other one the value keys.
class RowKeys {
   public:
    // `columns` are FLAT. With `nulls_match` a null is a key of its own.
    explicit RowKeys(dstd::Vector<Series> columns, bool nulls_match = false)
        : columns_(std::move(columns)), nulls_match_(nulls_match) {
        for (const Series& c : columns_) {
            const TypeId t = c.type();
            types_.push_back(t);
            const bool is_float = t == TypeId::Float16 ||
                                  t == TypeId::Float32 || t == TypeId::Float64;
            views_.push_back(is_orderable_type(t) && !is_float
                                 ? dstd::Optional<KeyView>(KeyView(c))
                                 : dstd::nullopt);
        }
    }
    // The hash of the key of row `r`; none for a row that no key matches.
    dstd::Result<dstd::Optional<std::uint64_t>> hash(std::int64_t r) {
        DFTRACER_UTILS_TRY(const bool has_key, put(r, false));
        if (!has_key) return dstd::nullopt;
        return dstd::Optional<std::uint64_t>(dstd::hash::xxh3_64(text_));
    }
    // The key of row `r` as text; null for a row that no key matches.
    dstd::Result<const dstd::String*> text(std::int64_t r) {
        DFTRACER_UTILS_TRY(const bool has_key, put(r, true));
        return has_key ? &text_ : nullptr;
    }
    // Puts each of the `n` rows in the part that `part_of(row, hash)` gives.
    template <class Row = std::int64_t, class PartOf>
    dstd::Result<PartRowsOf<Row>> split(std::int64_t n, std::size_t parts,
                                        PartOf&& part_of) {
        TaskRefusals refused;
        auto out = rows_by_part<Row>(n, parts, [&](std::int64_t r) {
            const auto key = hash(r);
            if (key.has_value()) return part_of(r, *key);
            refused.keep(key.error());
            return PartRows::NONE;
        });
        DFTRACER_UTILS_TRY_VOID(refused.result());
        return out;
    }

   private:
    // A value without a value key (a time, bytes, a JSON object or array) gives
    // its bytes, or for long ones their hash when not `whole`.
    dstd::Result<bool> put(std::int64_t r, bool whole) {
        text_.clear();
        for (std::size_t c = 0; c < columns_.size(); ++c) {
            const TypeId t = types_[c];
            const auto& view = views_[c];
            const bool is_null =
                view ? view->is_null(r) : columns_[c].is_null(r);
            const bool is_text =
                (t == TypeId::String || t == TypeId::LargeString) && !is_null;
            if (is_text && !whole) {
                DFTRACER_UTILS_TRY_VOID(append_text_key(text_, view->bytes(r)));
                continue;
            }
            // An integer meets a float as a double, so all integers of one
            // double go to one part, also those in a text.
            if (!whole && !is_null && is_wide_int(t)) {
                DFTRACER_UTILS_TRY_VOID(
                    dataframe::query::reserve_key_part(text_, 0));
                duql::append_double_key(
                    text_, t == TypeId::Uint64
                               ? static_cast<double>(
                                     columns_[c].data<std::uint64_t>()[r])
                               : static_cast<double>(
                                     columns_[c].data<std::int64_t>()[r]));
                continue;
            }
            // JSON values that are equal can have different texts.
            const bool is_exact = is_text && columns_[c].is_json();
            if (!is_exact) {
                DFTRACER_UTILS_TRY(const bool has_key,
                                   dataframe::query::try_append_cell_key(
                                       text_, columns_[c], r));
                if (has_key) continue;
            }
            if (nulls_match_ && is_null) {
                DFTRACER_UTILS_TRY_VOID(
                    dataframe::query::reserve_key_part(text_, 0));
                text_ += "null:";
                continue;
            }
            if (!view || is_null) return false;
            const bool fixed = view->kind == KeyView::Fixed;
            const dstd::StringView cell =
                fixed ? dstd::StringView(
                            reinterpret_cast<const char*>(view->data) +
                                static_cast<std::size_t>(r) * view->width,
                            view->width)
                      : view->bytes(r);
            const bool keeps_cell =
                whole || cell.size() <= sizeof(std::uint64_t);
            DFTRACER_UTILS_TRY_VOID(dataframe::query::reserve_key_part(
                text_, keeps_cell ? cell.size() : sizeof(std::uint64_t)));
            text_ += is_exact ? 'j' : 'b';
            dstd::append_u64_be(text_, cell.size());
            if (keeps_cell) {
                text_ += cell;
            } else {
                const std::uint64_t h = dstd::hash::xxh3_64(cell);
                text_.append(reinterpret_cast<const char*>(&h), sizeof(h));
            }
        }
        return true;
    }

    dstd::Vector<Series> columns_;
    dstd::Vector<TypeId> types_;
    bool nulls_match_;
    dstd::Vector<dstd::Optional<KeyView>> views_;
    dstd::String text_;
};

DataFrame morsel_rows(dstd::Span<const dstd::SharedString> names, Morsel&& m) {
    DataFrame f;
    f.names.assign(names.begin(), names.end());
    f.columns = std::move(m.columns);
    return f;
}

// The rows `picks`, which rise, of `columns`: shared when they are all the
// rows, else a copy. try_take_all() can give a slice, which keeps every row in
// memory.
dstd::Result<dstd::Vector<Series>> take_rows(
    dstd::Span<const Series> columns, dstd::Span<const std::int64_t> picks) {
    dstd::Vector<Series> out;
    out.reserve(columns.size());
    if (!columns.empty() &&
        static_cast<std::int64_t>(picks.size()) == columns.front().length()) {
        for (const Series& c : columns) out.push_back(c.share());
        return out;
    }
    for (const Series& c : columns) {
        DFTRACER_UTILS_TRY(Series rows, try_take(*c.handle(), picks));
        out.push_back(std::move(rows));
    }
    return out;
}

// As merge_morsels. Parts of the same types lose each column once it is joined,
// so the rows are not in memory twice.
dstd::Result<DataFrame> join_rows(dstd::Vector<DataFrame>& parts) {
    if (parts.size() < 2 || concat_how_for(parts) != ConcatHow::Vertical)
        return merge_morsels(parts);
    DataFrame out;
    out.names = parts.front().names;
    for (std::size_t c = 0; c < out.names.size(); ++c) {
        dstd::Vector<Series> chunks;
        dstd::Vector<const Series*> ptrs;
        chunks.reserve(parts.size());
        for (DataFrame& p : parts) chunks.push_back(std::move(p.columns[c]));
        for (const Series& chunk : chunks) ptrs.push_back(&chunk);
        auto column = concat_columns(ptrs);
        if (!column) return column.error();
        out.columns.push_back(std::move(*column));
    }
    return out;
}

std::uint64_t bytes_of(dstd::Span<const DataFrame> frames) {
    std::uint64_t bytes = 0;
    for (const DataFrame& f : frames) bytes += spill::columns_bytes(f.columns);
    return bytes;
}

// Right rows as they are read. A split writes small pieces, and the columns of
// one share heap pages, so join_rows() would free no page before the last
// column. Pieces are thus joined until each column has pages of its own, when
// that takes little of the `room` that was asked for.
class RowGather {
   public:
    explicit RowGather(std::uint64_t room) : room_(room) {}

    void add(DataFrame rows) {
        const std::uint64_t most = rows.columns.size() * COLUMN_BYTES;
        const std::uint64_t bytes = spill::columns_bytes(rows.columns);
        can_join_ = most <= room_ / share::SMALL;
        if (small_bytes_ + bytes > most) join_small();
        bytes_ += bytes;
        small_bytes_ += bytes;
        parts_.push_back(std::move(rows));
    }
    std::uint64_t bytes() const noexcept { return bytes_; }
    dstd::Vector<DataFrame> take() && {
        join_small();
        return std::move(parts_);
    }

   private:
    // Two heap pages. A column just over one page would waste most of a second.
    static constexpr std::uint64_t COLUMN_BYTES = std::uint64_t{128} << 10;

    // With no room for the copy the pieces stay as they are.
    void join_small() {
        small_bytes_ = 0;
        const std::size_t from = std::exchange(joined_, parts_.size());
        const auto small = dstd::Span<const DataFrame>(parts_).subspan(from);
        if (!can_join_ || small.size() < 2 ||
            concat_how_for(small) != ConcatHow::Vertical)
            return;
        dstd::Vector<const DataFrame*> ptrs;
        ptrs.reserve(small.size());
        for (const DataFrame& f : small) ptrs.push_back(&f);
        auto one = concat(ptrs, ConcatHow::Vertical);
        if (!one) return;
        parts_.resize(from);
        parts_.push_back(std::move(*one));
        joined_ = parts_.size();
    }

    std::uint64_t room_;
    std::uint64_t bytes_ = 0;
    std::uint64_t small_bytes_ = 0;
    bool can_join_ = false;
    // The parts before this one stay as they are.
    std::size_t joined_ = 0;
    dstd::Vector<DataFrame> parts_;
};

// `rows` rows of `frames` from row `at` on, shared.
dstd::Result<dstd::Vector<DataFrame>> rows_from(
    dstd::Span<const DataFrame> frames, std::int64_t at, std::int64_t rows) {
    dstd::Vector<DataFrame> out;
    for (const DataFrame& f : frames) {
        const std::int64_t n = f.num_rows();
        if (at < n && rows > 0) {
            const std::int64_t some = std::min(rows, n - at);
            DFTRACER_UTILS_TRY(DataFrame part, try_slice("join", f, at, some));
            out.push_back(std::move(part));
            rows -= some;
        }
        at = std::max<std::int64_t>(at - n, 0);
    }
    return out;
}

void count_read_rows([[maybe_unused]] std::int64_t rows) {
#if DFTRACER_UTILS_TEST_PROBES
    g_grace_rows_read.fetch_add(static_cast<std::uint64_t>(rows),
                                std::memory_order_relaxed);
#endif
}

bool is_no_memory(const dstd::Error& error) {
    return error.is(dstd::Condition::OutOfMemory);
}

}  // namespace

std::uint64_t grace_join_blocks() {
    return g_blocks.load(std::memory_order_relaxed);
}

dstd::Result<DataFrame> merge_morsels(dstd::Vector<DataFrame>& parts) {
    if (parts.empty()) return DataFrame{};
    if (parts.size() == 1) return std::move(parts[0]);
    dstd::Vector<const DataFrame*> ptrs;
    ptrs.reserve(parts.size());
    for (const DataFrame& p : parts) ptrs.push_back(&p);
    return concat(ptrs, concat_how_for(parts));
}

GraceJoin::GraceJoin(dstd::Vector<dstd::String> left_names,
                     dstd::Vector<dstd::String> right_names,
                     dstd::Vector<dstd::String> left_on,
                     dstd::Vector<dstd::String> right_on, JoinHow how,
                     dstd::String suffix, std::uint64_t budget,
                     bool nulls_equal, std::uint64_t right_bytes,
                     dstd::Vector<std::size_t> left_key,
                     dstd::Vector<std::size_t> right_key, StepLoop* loop)
    : left_names_(shared_names(left_names)),
      right_names_(shared_names(right_names)),
      left_on_(std::move(left_on)),
      right_on_(std::move(right_on)),
      left_key_(std::move(left_key)),
      right_key_(std::move(right_key)),
      how_(how),
      suffix_(std::move(suffix)),
      nulls_equal_(nulls_equal),
      right_bytes_(right_bytes),
      budget_(std::max<std::uint64_t>(budget, 1)),
      loop_(loop ? *loop : own_loop_.emplace("join", budget_, *this, true)) {}

dstd::Result<dstd::UniquePtr<GraceJoin>> GraceJoin::make(
    dstd::Vector<dstd::String> left_names,
    dstd::Vector<dstd::String> right_names, dstd::Vector<dstd::String> left_on,
    dstd::Vector<dstd::String> right_on, JoinHow how, dstd::String suffix,
    std::uint64_t budget, bool nulls_equal, std::uint64_t right_bytes,
    StepLoop* loop) {
    if (left_on.size() != right_on.size() || left_on.empty())
        return invalid_argument<"join: uneven or empty key list">();
    dstd::Vector<std::size_t> left_key;
    for (const auto& n : left_on) {
        auto at = index_of(left_names, n);
        if (!at) return at.error();
        left_key.push_back(*at);
    }
    dstd::Vector<std::size_t> right_key;
    for (const auto& n : right_on) {
        auto at = index_of(right_names, n);
        if (!at) return at.error();
        right_key.push_back(*at);
    }
    return dstd::make_unique<GraceJoin>(
        std::move(left_names), std::move(right_names), std::move(left_on),
        std::move(right_on), how, std::move(suffix), budget, nulls_equal,
        right_bytes, std::move(left_key), std::move(right_key), loop);
}

std::uint64_t GraceJoin::waiting_bytes() const noexcept {
    std::uint64_t bytes = 0;
    for (const auto& files : levels_) bytes += files->waiting_bytes();
    return bytes;
}

dstd::Result<void> GraceJoin::write_waiting() {
    if (failure_) return *failure_;
    auto wrote = named("join", spill());
    if (!wrote) fail(wrote.error());
    loop_.hold();
    return wrote;
}

dstd::Result<void> GraceJoin::spill() {
    for (const auto& files : levels_)
        DFTRACER_UTILS_TRY_VOID(files->write_waiting());
    return {};
}

Holder::Room GraceJoin::held() const noexcept {
    std::uint64_t resident = in_hand_ + frame_bytes_;
    for (const auto& files : levels_) resident += files->resident_bytes();
    if (cur_) {
        for (const NestRun& run : cur_->runs)
            if (run.rows) resident += run.rows->resident_bytes();
        if (cur_->run.rows) resident += cur_->run.rows->resident_bytes();
        resident += cur_->marks.resident_bytes() + cur_->matched.capacity() +
                    cur_->place.kept.key_bytes;
    }
    return {resident, waiting_bytes(), work_};
}

void GraceJoin::keep(std::uint64_t in_hand, std::uint64_t work) noexcept {
    in_hand_ = in_hand;
    work_ = work;
    loop_.hold();
}

void GraceJoin::fail(const dstd::Error& error) noexcept {
    failure_ = error;
    cur_.reset();
    queue_.clear();
    top_.clear();
    levels_.clear();
    frame_bytes_ = 0;
    keep(0);
}

std::uint64_t GraceJoin::most_room() const noexcept {
    return std::max(bound(), Holder::LEAST_FLOOR);
}

dstd::SharedPtr<spill::RunFiles> GraceJoin::make_files(std::size_t spools) {
    auto files = dstd::make_shared<spill::RunFiles>(
        std::size_t{1}, std::uint64_t{0}, bound(), spools);
    files->set_promise(&loop_.promise());
    return levels_.emplace_back(std::move(files));
}

// One file for all parts, so a split opens one however many it has.
GraceJoin::Parts GraceJoin::make_parts(std::size_t n) {
    const auto files = make_files(2 * n);
    Parts out;
    out.reserve(n);
    for (std::size_t i = 0; i < n; ++i)
        out.push_back(dstd::make_unique<Part>(files));
    return out;
}

// The way of some rows to the spools of their parts. It asks for the list that
// has the part of each row, then for the rows of one part after the other. Rows
// that find no room at once go in pieces.
template <class PartOf, class SpoolOf>
class GraceJoin::Splitter {
   public:
    // `part_of(hash)` gives one of `count` parts or PartRows::NONE, and
    // `spool_of(part)` the spool of a part. `rows` must outlive it.
    Splitter(GraceJoin& join, const DataFrame& rows,
             dstd::Span<const std::size_t> key, bool nulls_equal,
             std::size_t count, PartOf part_of, SpoolOf spool_of)
        : join_(join),
          rows_(rows),
          key_(key),
          nulls_equal_(nulls_equal),
          count_(count),
          part_of_(std::move(part_of)),
          spool_of_(std::move(spool_of)),
          part_(count) {
        for (const Series& c : rows.columns)
            if (!c.is_flat()) coded_.push_back(c.share());
        fit_.emplace(coded_);
    }

    // Gives false when it must wait, to go on from there at the next call.
    dstd::Result<bool> go_on(bool has_waited) {
        for (;;) {
            if (part_ < count_) {
                DFTRACER_UTILS_TRY(const bool is_added, add_some(has_waited));
                if (!is_added) return false;
            } else {
                sizes_ = {};
                flats_.clear();
                picks_ = {};
                join_.keep(join_.in_hand_ - std::exchange(held_, 0),
                           join_.work_);
                if (at_ == rows_.num_rows()) return true;
                DFTRACER_UTILS_TRY(const bool is_listed, list(has_waited));
                if (!is_listed) return false;
            }
            has_waited = false;
        }
    }

   private:
    // The picked rows, the joined copy of those that wait and the buffer of
    // their write.
    static constexpr std::uint64_t COPIES = 3;
    using Row = std::int32_t;
    static constexpr std::uint64_t LIST_BYTES =
        sizeof(std::uint16_t) + sizeof(Row);

    // Makes the next rows FLAT and lists them by part. That leaves a quarter of
    // the room or more for their copies.
    dstd::Result<bool> list(bool has_waited) {
        constexpr auto ALL = std::numeric_limits<std::uint64_t>::max();
        std::uint64_t left = ALL;
        fit_->count(at_, at_ + 1, LIST_BYTES, left);
        const std::uint64_t first = ALL - left;
        const std::uint64_t most = std::max(
            join_.most_room() - join_.most_room() / share::CHUNK, first);
        left = most;
        std::int64_t n = fit_->count(
            at_,
            std::min<std::int64_t>(rows_.num_rows(),
                                   at_ + std::numeric_limits<Row>::max()),
            LIST_BYTES, left);
        const std::uint64_t want = most - left;
        const std::uint64_t least =
            std::min(want, std::max(first, spill::spool_write_bytes()));
        DFTRACER_UTILS_TRY(
            const auto got,
            join_.loop_.room(least, want, SPLIT_ROWS, has_waited));
        if (!got) return false;
        if (*got < want) {
            left = *got;
            n = std::max<std::int64_t>(
                fit_->count(at_, at_ + n, LIST_BYTES, left), 1);
        }
        DFTRACER_UTILS_TRY(const DataFrame some,
                           try_slice("join", rows_, at_, n));
        for (const Series& c : some.columns) {
            DFTRACER_UTILS_TRY(Series column, flat(c));
            flats_.push_back(std::move(column));
        }
        sizes_ = RowBytes(flats_, n);
        bytes_.assign(count_, 0);
        dstd::Vector<Series> key_columns;
        for (const std::size_t k : key_)
            key_columns.push_back(flats_[k].share());
        RowKeys keys(std::move(key_columns), nulls_equal_);
        const bool varies = !sizes_.is_fixed();
        DFTRACER_UTILS_TRY(
            picks_, keys.split<Row>(n, count_,
                                    [&](std::int64_t r,
                                        dstd::Optional<std::uint64_t> hash) {
                                        const std::uint16_t p = part_of_(hash);
                                        if (varies && p != PartRows::NONE)
                                            bytes_[p] += sizes_[r];
                                        return p;
                                    }));
        at_ += n;
        part_ = 0;
        done_ = 0;
        held_ = std::min(want, *got);
        join_.keep(join_.in_hand_ + held_, join_.work_);
        return true;
    }

    // Adds the next rows of the current part to its spool.
    dstd::Result<bool> add_some(bool has_waited) {
        const auto left = picks_.of(part_).subspan(done_);
        if (left.empty()) {
            ++part_;
            done_ = 0;
            return true;
        }
        const std::uint64_t first = sizes_[left[0]];
        const std::uint64_t all =
            sizes_.is_fixed() ? left.size() * first : bytes_[part_];
        // A reader has a whole morsel beside the index of the part.
        const std::uint64_t bytes =
            std::min(all, std::max(first, block_bytes(join_.most_room())));
        const std::uint64_t least =
            std::min(bytes, std::max(first, spill::spool_write_bytes()));
        DFTRACER_UTILS_TRY(const auto got,
                           join_.loop_.room(COPIES * least, COPIES * bytes,
                                            SPLIT_ROWS, has_waited));
        if (!got) return false;
        std::size_t n = left.size();
        std::uint64_t room = std::min(bytes, *got / COPIES);
        if (room < all) {
            for (n = 0; n < left.size(); ++n) {
                const std::uint64_t row = sizes_[left[n]];
                if (n > 0 && row > room) break;
                room = dstd::bits::sub_sat(room, row);
                if (!sizes_.is_fixed()) bytes_[part_] -= row;
            }
        }
        DFTRACER_UTILS_TRY(
            auto columns, try_take_all_ascending(flats_, left.data(),
                                                 static_cast<std::int64_t>(n)));
        DFTRACER_UTILS_TRY_VOID(spool_of_(part_).add(
            std::move(columns), static_cast<std::int64_t>(n)));
        done_ += n;
        join_.loop_.hold();
        return true;
    }

    GraceJoin& join_;
    const DataFrame& rows_;
    dstd::Span<const std::size_t> key_;
    bool nulls_equal_;
    std::size_t count_;
    PartOf part_of_;
    SpoolOf spool_of_;
    dstd::Vector<Series> coded_;  // the columns that are not FLAT
    dstd::Optional<RowsThatFit> fit_;
    std::int64_t at_ = 0;         // the first row that is not listed
    std::uint64_t held_ = 0;      // what the list and the FLAT columns take
    dstd::Vector<Series> flats_;
    RowBytes sizes_;
    PartRowsOf<Row> picks_;
    dstd::Vector<std::uint64_t> bytes_;  // per part, when rows differ
    std::size_t part_;
    std::size_t done_ = 0;               // the rows of it that are added
};

// Splits `rows` by the hash of their value keys into `into`.
auto GraceJoin::splitter(const DataFrame& rows, bool right_side, int level,
                         Parts& into) {
    static_assert(MAX_PARTS + UNMATCHABLE_PARTS < PartRows::NONE);
    // The last two first partitions hold the rows that no key matches, one
    // side in each, so that these rows never meet.
    const std::size_t hashed_count =
        level == 0 ? into.size() - UNMATCHABLE_PARTS : into.size();
    const std::size_t unmatchable =
        level == 0 ? hashed_count + (right_side ? 1 : 0) : 0;
    const std::uint16_t without_key =
        right_side && !keeps_unmatched_right(how_)
            ? PartRows::NONE
            : static_cast<std::uint16_t>(unmatchable);
    const auto part_of = [=, &into](dstd::Optional<std::uint64_t> hash) {
        if (!hash) return without_key;
        const auto part = static_cast<std::uint16_t>(
            dstd::hash::partition_of(*hash, hashed_count, level));
        if (right_side) {
            Part& p = *into[part];
            p.least_hash = std::min(p.least_hash, *hash);
            p.most_hash = std::max(p.most_hash, *hash);
        }
        return part;
    };
    const auto spool_of = [=, &into](std::size_t part) -> spill::Spool& {
        return right_side ? into[part]->right : into[part]->left;
    };
    return Splitter(*this, rows, right_side ? right_key_ : left_key_,
                    nulls_equal_, into.size(), part_of, spool_of);
}

dstd::Result<void> GraceJoin::add_right(const DataFrame& right) {
    return add(right, true);
}

dstd::Result<void> GraceJoin::add_left(const DataFrame& left) {
    return add(left, false);
}

coro::CoroTask<dstd::Result<void>> GraceJoin::take_right(
    const DataFrame& right) {
    return take(right, true);
}

coro::CoroTask<dstd::Result<void>> GraceJoin::take_left(const DataFrame& left) {
    return take(left, false);
}

dstd::Result<void> GraceJoin::start_add(const DataFrame& rows,
                                        bool right_side) {
    if (failure_) return *failure_;
    return right_side ? prepare_right(rows) : check_left(rows);
}

dstd::Result<void> GraceJoin::end_add(dstd::Result<void> added) {
    added = named("join", std::move(added));
    // The rows are missing, or some parts have theirs.
    if (!added && !failure_) fail(added.error());
    return added;
}

dstd::Result<void> GraceJoin::add(const DataFrame& rows, bool right_side) {
    auto started = start_add(rows, right_side);
    if (!started) return end_add(std::move(started));
    auto splitting = splitter(rows, right_side, 0, top_);
    for (;;) {
        // It cannot wait, so a wait ends in the error of the next call.
        const auto done = splitting.go_on(true);
        if (!done.has_value()) return end_add(done.error());
        if (*done) return end_add({});
    }
}

coro::CoroTask<dstd::Result<void>> GraceJoin::take(const DataFrame& rows,
                                                   bool right_side) {
    auto added = start_add(rows, right_side);
    if (added) {
        auto splitting = split(rows, right_side, 0, top_);
        added = co_await std::move(splitting);
    }
    co_return end_add(std::move(added));
}

coro::CoroTask<dstd::Result<void>> GraceJoin::split(const DataFrame& rows,
                                                    bool right_side, int level,
                                                    Parts& into) {
    auto rows_to_parts = splitter(rows, right_side, level, into);
    const auto go_on = [&](bool has_waited) {
        return rows_to_parts.go_on(has_waited);
    };
    auto splitting = loop_.run(go_on);
    co_return co_await std::move(splitting);
}

dstd::Result<void> GraceJoin::prepare_right(const DataFrame& right) {
    if (right.names != right_names_)
        return invalid_argument<
            "join: a right side whose columns change between morsels cannot "
            "spill">();
    if (top_.empty()) {
        std::size_t n = most_parts(bound());
        const std::uint64_t bytes = spill::columns_bytes(right.columns);
        if (right_bytes_ != 0 && bytes != 0) {
            const std::uint64_t rows = dstd::bits::mul_sat(
                right_bytes_, static_cast<std::uint64_t>(right.num_rows()));
            DFTRACER_UTILS_TRY(
                n, part_count(right, rows / bytes, MIN_FIRST_PARTS));
        }
        top_ = make_parts(n + UNMATCHABLE_PARTS);
    }
    for (const std::size_t k : right_key_)
        DFTRACER_UTILS_TRY_VOID(check_join_key(right.columns[k].type()));
    if (!right_template_) {
        DataFrame t;
        t.names = right_names_;
        for (const Series& c : right.columns) {
            DFTRACER_UTILS_TRY(
                Series none,
                try_take(*c.handle(), dstd::Span<const std::int64_t>{}));
            t.columns.push_back(std::move(none));
        }
        right_template_ = std::move(t);
    }
    return {};
}

// An error of the first left rows whose keys cannot meet the right ones. A
// partition with no row on one side makes no probe that would find it.
dstd::Result<void> GraceJoin::check_left(const DataFrame& left) {
    if (!right_template_)
        return invalid_argument<"join: the left rows came before the right">();
    dstd::Vector<DataType> types;
    for (const std::size_t k : left_key_)
        types.push_back(left.columns[k].data_type());
    if (types == checked_left_) return {};
    DFTRACER_UTILS_TRY(DataFrame none, try_slice("join", left, 0, 0));
    none.names = left_names_;
    DFTRACER_UTILS_TRY(HashJoin join,
                       HashJoin::make(empty_right(), left_on_, right_on_, how_,
                                      suffix_, nulls_equal_));
    DFTRACER_UTILS_TRY_VOID(join.probe(none));
    checked_left_ = std::move(types);
    return {};
}

void GraceJoin::start(dstd::Vector<Series> left_templates) {
    left_templates_ = std::move(left_templates);
    for (std::size_t i = 0; i < left_key_.size(); ++i)
        left_fields_.push_back(Field{
            left_on_[i], left_templates_[left_key_[i]].data_type(), true});
#if DFTRACER_UTILS_TEST_PROBES
    for (const auto& p : top_)
        if (p->left.total_bytes() > p->left.memory_bytes() ||
            p->right.total_bytes() > p->right.memory_bytes())
            g_grace_disk_part_count.fetch_add(1, std::memory_order_relaxed);
#endif
    for (auto& p : top_) queue_.push_back(Work{std::move(p), 0});
    top_.clear();
    loop_.hold();
}

std::size_t GraceJoin::build_peak(dstd::Span<const DataFrame> parts,
                                  std::uint64_t bytes, JoinIndex& index) const {
    // Until the left side is known, its keys count as the right ones.
    dstd::Vector<Field> same;
    for (std::size_t i = 0; left_fields_.empty() && i < right_key_.size(); ++i)
        same.push_back(Field{
            left_on_[i], parts[0].columns[right_key_[i]].data_type(), true});
    JoinBuildPrice price(same.empty() ? left_fields_ : same, left_on_,
                         right_on_, how_, nulls_equal_, true);
    for (const DataFrame& part : parts) price.add(part);
    index = price.index();
    return price.peak(bytes);
}

// The next morsel of `from`, whose morsels have at most `largest` bytes, or
// none at its end. It counts until the next call.
coro::CoroTask<FrameResult> GraceJoin::next_frame(
    Cursor& from, std::uint64_t largest,
    dstd::Span<const dstd::SharedString> names, std::int64_t max_rows) {
    frame_bytes_ = 0;
    loop_.hold();
    // The stored bytes stay beside the columns made of them.
    const std::uint64_t need = READ_COPIES * largest;
    auto asking = loop_.take(need, need, READ_ROWS);
    const auto asked = co_await std::move(asking);
    if (!asked) co_return asked.error();
    auto task = from.next(max_rows);
    auto m = co_await std::move(task).or_fail();
    frame_bytes_ = m ? need : 0;
    loop_.hold();
    if (!m) co_return dstd::nullopt;
    count_read_rows(m->rows);
    co_return dstd::Optional<DataFrame>(morsel_rows(names, std::move(*m)));
}

// All rows of `from`, for which the caller has asked `room` bytes. The heap
// counts the rows that came, so they leave the promise.
coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> GraceJoin::read_right(
    spill::Spool& from, std::int64_t max_rows, std::uint64_t room) {
    auto reader = from.reader();
    if (!reader) co_return reader.error();
    RowGather out(room);
    for (;;) {
        auto task = (*reader)->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) break;
        count_read_rows(m->rows);
        out.add(morsel_rows(right_names_, std::move(*m)));
        keep(out.bytes(), dstd::bits::sub_sat(room, out.bytes()));
    }
    co_return std::move(out).take();
}

DataFrame GraceJoin::empty_right() const {
    DataFrame t;
    t.names = right_template_->names;
    for (const Series& c : right_template_->columns)
        t.columns.push_back(c.share());
    return t;
}

// At least `least` parts for `rows` right rows that are as `some`. Small writes
// cost less than one more split, so a part that gets its share of the rows fits
// beside its probe, when as many parts as can be do that.
dstd::Result<std::size_t> GraceJoin::part_count(const DataFrame& some,
                                                std::uint64_t rows,
                                                std::size_t least) const {
    const auto have = static_cast<std::uint64_t>(some.num_rows());
    const std::uint64_t bound = this->bound();
    const std::uint64_t bytes = spill::columns_bytes(some.columns);
    if (have == 0 || rows == 0) return least;
    const std::uint64_t all =
        dstd::bits::mul_sat(dstd::bits::div_ceil(bytes, have), rows);
    const std::size_t few = std::max(
        least, parts_for(all, bound / share::SMALL, most_parts(bound)));
    JoinIndex index;
    for (std::size_t n = few; n <= MAX_PARTS; n *= 2) {
        // No split is even.
        std::uint64_t each = dstd::bits::div_ceil<std::uint64_t>(rows, n);
        each += each / 32;
        // Two morsels, as the price has their joined copy.
        const auto half = static_cast<std::int64_t>(
            dstd::bits::div_ceil<std::uint64_t>(std::min(each, have), 2));
        DFTRACER_UTILS_TRY(DataFrame piece, try_slice("join", some, 0, half));
        const std::uint64_t half_bytes = spill::columns_bytes(piece.columns);
        const DataFrame halves[] = {piece.share(), std::move(piece)};
        const std::uint64_t peak = dstd::bits::mul_sat<std::uint64_t>(
            build_peak(halves, 2 * half_bytes, index),
            std::max<std::uint64_t>(
                each / (2 * static_cast<std::uint64_t>(half)), 1));
        const std::uint64_t batch = std::min(block_bytes(bound), bytes / n);
        if (peak + READ_COPIES * batch +
                lazy_internal::least_output_piece(bound) <=
            bound)
            return n;
    }
    return few;
}

// Splits one side of `part` into `into`, whose parts are made from the first
// rows.
coro::CoroTask<dstd::Result<void>> GraceJoin::split_side(
    Part& part, bool right_side, int level, Parts& into,
    std::int64_t max_rows) {
    spill::Spool& from = right_side ? part.right : part.left;
    auto reader = from.reader();
    if (!reader) co_return reader.error();
    for (;;) {
        auto reading =
            next_frame(**reader, from.largest_bytes(),
                       right_side ? right_names_ : left_names_, max_rows);
        const auto frame = co_await std::move(reading).or_fail();
        if (!frame) break;
        if (into.empty()) {
            const auto n = part_count(
                *frame, static_cast<std::uint64_t>(part.right.rows()),
                MIN_PARTS);
            if (!n) co_return n.error();
            into = make_parts(*n);
        }
        auto splitting = split(*frame, right_side, level, into);
        auto done = co_await std::move(splitting);
        if (!done) co_return done;
    }
    co_return dstd::Result<void>{};
}

// Splits a partition that does not fit again, with the seed of the next level,
// and queues its parts first.
coro::CoroTask<dstd::Result<void>> GraceJoin::split_part(
    Work work, std::int64_t max_rows) {
#if DFTRACER_UTILS_TEST_PROBES
    g_grace_split_count.fetch_add(1, std::memory_order_relaxed);
#endif
    Parts subs;
    const int level = work.level + 1;
    for (const bool right_side : {true, false}) {
        auto splitting =
            split_side(*work.part, right_side, level, subs, max_rows);
        auto done = co_await std::move(splitting);
        if (!done) co_return done;
    }
    auto wrote = levels_.back()->write_waiting();
    if (!wrote) co_return wrote;
    // One key holds the rows when a split leaves them all in one part: that
    // part goes block by block instead of being split again.
    const std::int64_t rows = work.part->right.rows();
    for (auto it = subs.rbegin(); it != subs.rend(); ++it) {
        const bool uncut = (*it)->right.rows() == rows;
        queue_.push_front(Work{std::move(*it), level, uncut});
    }
    loop_.hold();
    co_return dstd::Result<void>{};
}

// The next block of the right side of the current partition, about a quarter
// of the budget share or what there is room for; nothing when it is used up.
coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> GraceJoin::right_block(
    std::int64_t max_rows) {
    const std::uint64_t one = READ_COPIES * cur_->part->right.largest_bytes();
    auto asking = loop_.take(one, one + block_bytes(bound()), READ_ROWS);
    const auto got = co_await std::move(asking);
    if (!got) co_return got.error();
    const std::uint64_t limit = dstd::bits::sub_sat(*got, one);
    dstd::Vector<DataFrame> parts;
    std::uint64_t bytes = 0;
    while (parts.empty() || bytes < limit) {
        auto task = cur_->right->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) break;
        bytes += spill::columns_bytes(m->columns);
        parts.push_back(morsel_rows(right_names_, std::move(*m)));
    }
    if (!parts.empty()) g_blocks.fetch_add(1, std::memory_order_relaxed);
    co_return parts;
}

// Whether one right row of each key gives the join.
bool GraceJoin::reads_heads() const {
    return how_ == JoinHow::Lookup || how_ == JoinHow::Semi ||
           how_ == JoinHow::Anti;
}

struct GraceJoin::Heads {
    struct Head {
        std::size_t frame;
        std::int64_t row;
    };
    // What a key takes besides its text and its row. A list that grows can
    // have twice the places that it fills.
    static constexpr std::uint64_t KEY_BYTES =
        2 * (sizeof(Head) + 2 * sizeof(std::int64_t));

    lazy_internal::HashArena keys;
    dstd::RawBuffer<Head> heads;
    // Per key: the first value column in which a later row differs from the
    // first one, as the in-memory join finds it, or -1.
    RowVector conflicts;
    dstd::Vector<DataFrame> frames;  // the first rows, by first appearance
    std::uint64_t frame_bytes = 0;

    std::uint64_t bytes() const {
        return keys.bytes() + heads.size() * KEY_BYTES + frame_bytes;
    }
};

// Adds the first rows and the conflicts of `rows` to `h`.
coro::CoroTask<dstd::Result<void>> GraceJoin::add_heads(Heads& h,
                                                        const DataFrame& rows) {
    auto key_columns = flat_keys(rows, right_key_);
    if (!key_columns) co_return key_columns.error();
    RowKeys keys(std::move(*key_columns), nulls_equal_);
    const std::int64_t n = rows.num_rows();
    const std::size_t frame = h.frames.size();
    // The refusals of the loops over the rows.
    TaskRefusals refused;
    RowVector picks;
    // The head of each row, -1 for a row that no key matches.
    IdVector at;
    auto sized = at.try_assign(static_cast<std::size_t>(n), -1);
    if (!sized) co_return sized.error();
    RowBytes row_bytes(rows.columns, n);
    std::uint64_t given = 0;
    std::int64_t r = 0;
    // Gives false when it must wait for the room of the key of row `r`.
    const auto add_keys = [&](bool has_waited) -> dstd::Result<bool> {
        for (; r < n; ++r) {
            DFTRACER_UTILS_TRY(const dstd::String* const text, keys.text(r));
            if (text == nullptr) continue;
            const dstd::StringView key = *text;
            const std::uint64_t hash = dstd::hash::xxh3_64(key);
            std::int32_t id = h.keys.find(hash, key);
            if (id < 0) {
                const std::uint64_t need = h.keys.bytes_after(1, key.size()) -
                                           h.keys.bytes() + Heads::KEY_BYTES +
                                           row_bytes[r];
                if (need > given) {
                    DFTRACER_UTILS_TRY(
                        const auto got,
                        loop_.room(need,
                                   std::max<std::uint64_t>(
                                       need, spill::spool_write_bytes()),
                                   "keep the first row of each key",
                                   has_waited));
                    if (!got) return false;
                    has_waited = false;
                    given += *got;
                }
                given = dstd::bits::sub_sat(given, need);
                if (h.keys.insert(hash, key) != h.keys.NEW)
                    return dstd::no_memory(key.size());
                id = static_cast<std::int32_t>(h.keys.size() - 1);
                const Heads::Head head{frame,
                                       static_cast<std::int64_t>(picks.size())};
                if (!refused.push(h.heads, head) || !refused.push(picks, r) ||
                    !refused.push(h.conflicts, std::int64_t{-1}))
                    return refused.result().error();
            }
            at[static_cast<std::size_t>(r)] = id;
        }
        return true;
    };
    auto adding = loop_.run(add_keys);
    auto added = co_await std::move(adding);
    if (!added) co_return added;
    if (!picks.empty()) {
        auto first = take_rows(rows.columns, picks);
        if (!first) co_return first.error();
        h.frame_bytes += spill::columns_bytes(*first);
        DataFrame f;
        f.names = right_names_;
        f.columns = std::move(*first);
        h.frames.push_back(std::move(f));
    }
    if (how_ != JoinHow::Lookup) co_return dstd::Result<void>{};
    for (r = 0; r < n; ++r) {
        const std::int32_t i = at[static_cast<std::size_t>(r)];
        if (i < 0 || h.conflicts[static_cast<std::size_t>(i)] >= 0) continue;
        const Heads::Head& head = h.heads[static_cast<std::size_t>(i)];
        if (head.frame == frame &&
            picks[static_cast<std::size_t>(head.row)] == r)
            continue;
        const DataFrame& first = h.frames[head.frame];
        for (std::size_t c = 0; c < right_names_.size(); ++c) {
            if (std::ranges::find(right_key_, c) != right_key_.end()) continue;
            const auto is_same = dataframe::query::same_cell(
                first.columns[c], head.row, rows.columns[c], r);
            if (!is_same.has_value()) co_return is_same.error();
            if (*is_same) continue;
            h.conflicts[static_cast<std::size_t>(i)] =
                static_cast<std::int64_t>(c);
            break;
        }
    }
    co_return dstd::Result<void>{};
}

// For reads_heads(): joins the left part with the first right row of each key,
// so it gives the rows and the error of the in-memory join. A part that no
// split cuts has few keys. Their rows can pass the budget, but not the hard
// limit.
coro::CoroTask<dstd::Result<void>> GraceJoin::start_heads(
    std::int64_t max_rows) {
    auto reader = cur_->part->right.reader();
    if (!reader) co_return reader.error();
    cur_->right = std::move(*reader);
    dstd::Optional<Heads> h;
    h.emplace();
    for (;;) {
        auto reading = right_block(max_rows);
        const auto block = co_await std::move(reading);
        if (!block) co_return block.error();
        if (block->empty()) break;
        const std::uint64_t bytes = bytes_of(*block);
        for (const DataFrame& rows : *block) {
            keep(bytes + h->bytes());
            auto adding = add_heads(*h, rows);
            auto added = co_await std::move(adding);
            if (!added) co_return added;
        }
        keep(bytes + h->bytes());
    }
    cur_->right.reset();
    dstd::Vector<DataFrame> frames = std::move(h->frames);
    const RowVector conflicts = std::move(h->conflicts);
    const std::uint64_t bytes = h->frame_bytes;
    h.reset();
    keep(bytes);
    auto building = build(std::move(frames), false);
    const auto built = co_await std::move(building);
    if (!built.has_value()) co_return built.error();
    if (how_ != JoinHow::Lookup) co_return dstd::Result<void>{};
    co_return cur_->join->set_lookup_conflicts(conflicts);
}

void GraceJoin::NestGroups::reset(int seed) {
    level = seed;
    rows = 0;
    bytes = 0;
    buckets.assign(NEST_BUCKETS, Bucket{});
    mixed.clear();
    sizes.clear();
}

void GraceJoin::NestGroups::add(std::uint64_t hash, std::uint64_t row_bytes) {
    ++rows;
    bytes += row_bytes;
    Bucket& b = buckets[dstd::hash::partition_of(hash, NEST_BUCKETS, level)];
    b.bytes += row_bytes;
    if (b.hash == hash) {
        b.votes += row_bytes;
    } else if (b.votes >= row_bytes) {
        b.votes -= row_bytes;
    } else {
        b.hash = hash;
        b.votes = row_bytes - b.votes;
    }
}

void GraceJoin::NestGroups::pack(std::uint64_t limit) {
    std::uint32_t open = NONE;
    std::uint64_t used = 0;
    const auto new_group = [this](bool is_mixed, std::uint64_t most) {
        mixed.push_back(is_mixed);
        sizes.push_back(most);
        return count() - 1;
    };
    for (Bucket& b : buckets) {
        std::uint64_t rest = b.bytes;
        if (b.bytes > limit && b.votes >= limit) {
            b.alone = new_group(false, b.bytes);
            rest -= b.votes;
        }
        if (rest == 0) continue;
        if (rest > limit) {
            b.group = new_group(true, rest);
            continue;
        }
        if (open == NONE || used + rest > limit) {
            open = new_group(false, 0);
            used = 0;
        }
        used += rest;
        sizes[open] = used;
        b.group = open;
    }
}

bool GraceJoin::NestGroups::is_reread() const {
    if (std::find(mixed.begin(), mixed.end(), 1) != mixed.end()) return false;
    const std::uint32_t n = count();
    return n < 2 ||
           (n <= MOST_REREADS && (n - 1) * ROW_COST_BYTES * rows <= bytes);
}

std::uint32_t GraceJoin::NestGroups::of(std::uint64_t hash) const {
    const Bucket& b =
        buckets[dstd::hash::partition_of(hash, NEST_BUCKETS, level)];
    return b.alone != NONE && b.hash == hash ? b.alone : b.group;
}

spill::Spool& GraceJoin::run_rows() const {
    return cur_->run.rows ? *cur_->run.rows : cur_->part->right;
}

// Reads the current run once and packs its keys into groups. A row with a
// null key is in no list, so it has no group.
coro::CoroTask<dstd::Result<void>> GraceJoin::assign_groups(
    std::int64_t max_rows) {
    Current& c = *cur_;
    c.groups.reset(c.run.level);
    c.group = 0;
    const auto add = [&](const DataFrame& f) -> dstd::Result<void> {
        const std::int64_t n = f.num_rows();
        RowBytes bytes(f.columns, n);
        DFTRACER_UTILS_TRY(auto key_columns, flat_keys(f, right_key_));
        RowKeys keys(std::move(key_columns));
        for (std::int64_t r = 0; r < n; ++r) {
            DFTRACER_UTILS_TRY(const auto hash, keys.hash(r));
            if (hash) c.groups.add(*hash, bytes[r]);
        }
        return {};
    };
    auto reader = run_rows().reader();
    if (!reader) co_return reader.error();
    for (;;) {
        auto reading = next_frame(**reader, run_rows().largest_bytes(),
                                  right_names_, max_rows);
        const auto frame = co_await std::move(reading).or_fail();
        if (!frame) break;
        auto added = add(*frame);
        if (!added) co_return added;
    }
    c.groups.pack(block_bytes(bound()));
    co_return dstd::Result<void>{};
}

// Writes the rows of the current run to parts that hold one group each, or some
// groups that follow each other when there are more groups than parts, and
// makes the parts the next runs.
coro::CoroTask<dstd::Result<void>> GraceJoin::write_groups(
    std::int64_t max_rows) {
    Current& c = *cur_;
    const std::size_t groups = c.groups.count();
    const std::size_t count = std::min(groups, most_parts(bound()));
    auto out = spill::make_part_spools(count, make_files(count));
    const auto part_of = [&](dstd::Optional<std::uint64_t> hash) {
        if (!hash) return PartRows::NONE;
        return static_cast<std::uint16_t>(c.groups.of(*hash) * count / groups);
    };
    const auto spool_of = [&](std::size_t part) -> spill::Spool& {
        return *out[part];
    };
    auto reader = run_rows().reader();
    if (!reader) co_return reader.error();
    for (;;) {
        auto reading = next_frame(**reader, run_rows().largest_bytes(),
                                  right_names_, max_rows);
        const auto frame = co_await std::move(reading).or_fail();
        if (!frame) break;
        Splitter splitter(*this, *frame, right_key_, false, count, part_of,
                          spool_of);
        const auto go_on = [&](bool has_waited) {
            return splitter.go_on(has_waited);
        };
        auto writing = loop_.run(go_on);
        auto wrote = co_await std::move(writing);
        if (!wrote) co_return wrote;
    }
    auto wrote = levels_.back()->write_waiting();
    if (!wrote) co_return wrote;
    levels_.pop_back();
    std::size_t end = groups;
    for (std::size_t p = count; p-- > 0;) {
        std::size_t first = end;
        while (first > 0 && (first - 1) * count / groups == p) --first;
        const bool is_group = end - first == 1 && !c.groups.mixed[first];
        c.runs.push_back(NestRun{std::move(out[p]), c.run.level + 1, is_group});
        end = first;
    }
    loop_.hold();
    co_return dstd::Result<void>{};
}

// The rows of `group` of the current run, or all of them for NONE, in right
// order. One key can pass the budget, as a list cell holds all of its rows, but
// not the hard limit.
coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> GraceJoin::read_group(
    std::uint32_t group, std::int64_t max_rows) {
    const NestGroups& groups = cur_->groups;
    spill::Spool& run = run_rows();
    const bool is_all = group == NestGroups::NONE;
    const std::uint64_t size =
        is_all ? run.total_bytes() + run.largest_bytes() : groups.sizes[group];
    auto asking = loop_.take(size, size, "gather the lists of a key");
    const auto asked = co_await std::move(asking);
    if (!asked) co_return asked.error();
    if (is_all) {
        auto reading = read_right(run, max_rows, size);
        co_return co_await std::move(reading);
    }
    keep(0, size);
    RowGather rows(size);
    const auto pick = [&](DataFrame f) -> dstd::Result<void> {
        DFTRACER_UTILS_TRY(auto key_columns, flat_keys(f, right_key_));
        RowKeys keys(std::move(key_columns));
        DFTRACER_UTILS_TRY(
            const PartRows in_group,
            keys.split(f.num_rows(), 1,
                       [&](std::int64_t, dstd::Optional<std::uint64_t> hash) {
                           const bool is_in = hash && groups.of(*hash) == group;
                           return is_in ? std::uint16_t{0} : PartRows::NONE;
                       }));
        const auto picks = in_group.of(0);
        if (picks.empty()) return {};
        DFTRACER_UTILS_TRY(f.columns, take_rows(f.columns, picks));
        rows.add(std::move(f));
        keep(rows.bytes(), dstd::bits::sub_sat(size, rows.bytes()));
        return {};
    };
    auto reader = run.reader();
    if (!reader) co_return reader.error();
    for (;;) {
        auto reading =
            next_frame(**reader, run.largest_bytes(), right_names_, max_rows);
        auto frame = co_await std::move(reading).or_fail();
        if (!frame) break;
        auto picked = pick(std::move(*frame));
        if (!picked) co_return picked.error();
    }
    co_return std::move(rows).take();
}

// Reads the right rows of the next key group of a nest into `rows`. False after
// the last one.
coro::CoroTask<dstd::Result<bool>> GraceJoin::next_group(
    dstd::Vector<DataFrame>& rows, std::int64_t max_rows) {
    Current& c = *cur_;
    for (;;) {
        std::uint32_t group = NestGroups::NONE;
        if (c.group < c.groups.count()) {
            group = c.group++;
        } else {
            c.run = {};
            if (c.runs.empty()) co_return false;
            c.run = std::move(c.runs.back());
            c.runs.pop_back();
            c.groups.mixed.clear();
        }
        if (group != NestGroups::NONE || c.run.is_group) {
            g_blocks.fetch_add(1, std::memory_order_relaxed);
            auto reading = read_group(group, max_rows);
            auto read = co_await std::move(reading);
            if (!read) co_return read.error();
            rows = std::move(*read);
            keep(bytes_of(rows));
            co_return true;
        }
        auto assigning = assign_groups(max_rows);
        auto assigned = co_await std::move(assigning);
        if (!assigned) co_return assigned.error();
        if (!c.groups.is_reread()) {
            auto writing = write_groups(max_rows);
            auto wrote = co_await std::move(writing);
            if (!wrote) co_return wrote.error();
            c.groups.mixed.clear();
        }
    }
}

std::uint64_t GraceJoin::probe_share() const {
    return lazy_internal::output_share(bound());
}

void GraceJoin::drop_join() noexcept {
    Current& c = *cur_;
    c.join.reset();
    c.left.reset();
    c.left_rows.reset();
    c.piece.reset();
    keep(c.block_at < c.block_end ? bytes_of(c.block) : 0);
}

// Joins `parts`, which are in hand, once there is room for their index, a left
// morsel and an output piece. Without that it gives false when `can_cut`, as a
// smaller form is left, and else an error.
coro::CoroTask<dstd::Result<bool>> GraceJoin::build(
    dstd::Vector<DataFrame> parts, bool can_cut) {
    Current& c = *cur_;
    if (parts.empty()) parts.push_back(empty_right());
    const std::uint64_t bytes = bytes_of(parts);
    JoinIndex index;
    const std::uint64_t peak = build_peak(parts, bytes, index);
    const std::uint64_t share = probe_share();
    const std::uint64_t piece = lazy_internal::least_output_piece(bound());
    const std::uint64_t batch = READ_COPIES * c.part->left.largest_bytes();
    const std::uint64_t price =
        dstd::bits::add_sat(dstd::bits::add_sat(peak, batch), piece);
    // The joined copy of some parts is made beside the block that they share.
    const std::uint64_t own = c.block.size() > 1 ? 0 : bytes;
    const std::uint64_t beside = dstd::bits::sub_sat(in_hand_, own);
    const std::uint64_t most = dstd::bits::sub_sat(most_room(), beside);
    if (can_cut && (peak > bound() || price > most)) co_return false;
    const std::uint64_t least = dstd::bits::sub_sat(price, own);
    const std::uint64_t spare = dstd::bits::sub_sat(most, price);
    auto asking = loop_.take(least, least + std::min(spare, share - piece),
                             "join its right rows");
    const auto got = co_await std::move(asking);
    if (!got) {
        if (!can_cut || !is_no_memory(got.error())) co_return got.error();
        loop_.hold();
        co_return false;
    }
    c.share = piece + dstd::bits::sub_sat(*got, least);
    auto rows = join_rows(parts);
    auto made =
        rows ? HashJoin::make(std::move(*rows), left_on_, right_on_, how_,
                              suffix_, nulls_equal_, index, &loop_.promise())
             : dstd::Result<HashJoin>(rows.error());
    if (!made) {
        if (!can_cut || !is_no_memory(made.error())) co_return made.error();
        loop_.hold();
        co_return false;
    }
#if DFTRACER_UTILS_TEST_PROBES
    if (made->right().num_rows() != 0)
        g_grace_index_count.fetch_add(1, std::memory_order_relaxed);
#endif
    c.join.emplace(std::move(*made));
    keep(beside + peak, batch + c.share);
    auto left = c.part->left.reader();
    if (!left) co_return left.error();
    c.left = std::move(*left);
    c.left_at = 0;
    c.left_base = 0;
    c.flushed = {};
    co_return true;
}

// Joins the next right rows of a partition joined block by block, as many as
// find room. False when they are used up.
coro::CoroTask<dstd::Result<bool>> GraceJoin::next_right_block(
    std::int64_t max_rows) {
    Current& c = *cur_;
    if (c.block_at >= c.block_end) {
        c.block.clear();
        auto reading = right_block(max_rows);
        auto block = co_await std::move(reading);
        if (!block) co_return block.error();
        c.block = std::move(*block);
        if (c.block.empty()) co_return false;
        c.block_at = 0;
        c.block_end = 0;
        for (const DataFrame& f : c.block) c.block_end += f.num_rows();
        c.block_step = c.block_end;
        keep(bytes_of(c.block));
    }
    std::int64_t rows = std::min(c.block_step, c.block_end - c.block_at);
    for (;;) {
        auto parts = rows_from(c.block, c.block_at, rows);
        if (!parts) co_return parts.error();
        auto building = build(std::move(*parts), rows > 1);
        const auto built = co_await std::move(building);
        if (!built.has_value()) co_return built.error();
        if (built.value()) break;
        rows = (rows + 1) / 2;
    }
    c.block_at += rows;
    c.block_step = rows;
    if (c.block_at >= c.block_end) {
        const std::uint64_t beside = c.block.size() > 1 ? bytes_of(c.block) : 0;
        c.block.clear();
        keep(in_hand_ - beside, work_);
    }
    co_return true;
}

// The next right rows of a partition with no left row, to be given as unmatched
// without an index. False when they are used up.
coro::CoroTask<dstd::Result<bool>> GraceJoin::next_unmatched(
    std::int64_t max_rows) {
    Current& c = *cur_;
    auto reading = next_frame(*c.right, c.part->right.largest_bytes(),
                              right_names_, max_rows);
    auto rows = co_await std::move(reading).or_fail();
    if (!rows) co_return false;
    const auto marks = static_cast<std::uint64_t>(rows->num_rows());
    auto asking = loop_.take(marks + lazy_internal::least_output_piece(bound()),
                             marks + probe_share(), "give its right rows");
    const auto got = co_await std::move(asking);
    if (!got) co_return got.error();
    c.share = *got - marks;
    auto made =
        HashJoin::make_unprobed(std::move(*rows), left_on_, right_on_, how_,
                                suffix_, nulls_equal_, &loop_.promise());
    if (!made) co_return made.error();
    c.join.emplace(std::move(*made));
    c.flushed = {};
    keep(marks, c.share);
    co_return true;
}

// Joins the next part of the right side of a partition joined block by block;
// the left partition is then read again from the start. False when the right
// side is used up.
coro::CoroTask<dstd::Result<bool>> GraceJoin::next_block(
    std::int64_t max_rows) {
    // The last block is not held while the next one is read.
    drop_join();
    if (cur_->right_only) {
        auto task = next_unmatched(max_rows);
        co_return co_await std::move(task);
    }
    if (how_ != JoinHow::Nest) {
        auto task = next_right_block(max_rows);
        co_return co_await std::move(task);
    }
    dstd::Vector<DataFrame> rows;
    auto reading = next_group(rows, max_rows);
    const bool has_group = co_await std::move(reading).or_fail();
    if (!has_group) co_return false;
    auto building = build(std::move(rows), false);
    co_return co_await std::move(building);
}

std::uint64_t GraceJoin::LeftMarks::page_bytes() noexcept {
#if DFTRACER_UTILS_TEST_PROBES
    if (const auto bytes = g_grace_mark_page_bytes.load()) return bytes;
#endif
    return std::uint64_t{64} << 10;
}

std::uint64_t GraceJoin::LeftMarks::bytes_for(std::int64_t rows) noexcept {
    return dstd::bits::div_ceil(static_cast<std::uint64_t>(rows), 8);
}

dstd::Result<void> GraceJoin::LeftMarks::start(std::int64_t rows,
                                               bool on_disk) {
    bytes_ = bytes_for(rows);
    page_rows_ =
        static_cast<std::int64_t>(8 * (on_disk ? page_bytes() : bytes_));
    if (on_disk) {
        coro::BlockingRegion blocking;
        for (auto* file : {&last_, &next_}) {
            DFTRACER_UTILS_TRY(*file, common::SpillFile::create(
                                          common::SpillFile::Name::Kept));
        }
    }
    return bits_.try_assign(held_bytes(), 0);
}

std::uint64_t GraceJoin::LeftMarks::held_bytes() const noexcept {
    const auto page = static_cast<std::uint64_t>(page_rows_ / 8);
    return std::min(page, bytes_ - static_cast<std::uint64_t>(page_) * page);
}

std::int64_t GraceJoin::LeftMarks::in_page(std::int64_t row,
                                           std::int64_t n) const noexcept {
    return std::min(n, page_rows_ - row % page_rows_);
}

dstd::Result<void> GraceJoin::LeftMarks::write_page() {
    if (!next_) return {};
#if DFTRACER_UTILS_TEST_PROBES
    g_grace_mark_writes.fetch_add(1, std::memory_order_relaxed);
#endif
    coro::BlockingRegion blocking;
    DFTRACER_UTILS_TRY_VOID(next_->append(bits_.data(), held_bytes()));
    return {};
}

dstd::Result<void> GraceJoin::LeftMarks::read_page() {
    // The last page is short, and bits_ keeps the size of a whole one.
    const auto page = static_cast<std::uint64_t>(page_rows_ / 8);
    if (last_->size() == 0) return bits_.try_assign(page, 0);
    coro::BlockingRegion blocking;
    return last_->read(static_cast<std::uint64_t>(page_) * page, bits_.data(),
                       held_bytes());
}

dstd::Result<void> GraceJoin::LeftMarks::turn_to(std::int64_t row) {
    const std::int64_t page = row / page_rows_;
    if (page == page_) return {};
    DFTRACER_UTILS_TRY_VOID(write_page());
    page_ = page;
    return read_page();
}

void GraceJoin::LeftMarks::set(std::int64_t row,
                               dstd::Span<const std::uint8_t> matched) {
    std::int64_t bit = row % page_rows_;
    for (const std::uint8_t is_matched : matched) {
        if (is_matched)
            bits_[static_cast<std::size_t>(bit >> 3)] |=
                static_cast<std::uint8_t>(1U << (bit & 7));
        ++bit;
    }
}

bool GraceJoin::LeftMarks::is_set(std::int64_t row) const noexcept {
    return bit_at(bits_.data(), row % page_rows_);
}

dstd::Result<void> GraceJoin::LeftMarks::end_pass() {
    if (!next_) return {};
    DFTRACER_UTILS_TRY_VOID(write_page());
    DFTRACER_UTILS_TRY_VOID(next_->close());
    std::swap(last_, next_);
    next_->rewind(0);
    page_ = 0;
    return read_page();
}

// Makes the marks of the left rows of the current partition. They go to disk
// when they are over their share of the budget or find no room, and are more
// than the page that stays in memory.
coro::CoroTask<dstd::Result<void>> GraceJoin::start_marks() {
    Current& c = *cur_;
    const std::int64_t rows = c.part->left.rows();
    const std::uint64_t all = LeftMarks::bytes_for(rows);
    const std::uint64_t page = LeftMarks::page_bytes();
    if (all <= std::max(page, bound() / share::SMALL)) {
        auto asking = loop_.take(all, all, MARK_ROWS);
        const auto asked = co_await std::move(asking);
        const auto started = asked ? c.marks.start(rows, false)
                                   : dstd::Result<void>(asked.error());
        loop_.hold();
        if (started || all <= page || !is_no_memory(started.error()))
            co_return started;
    }
    auto asking = loop_.take(page, page, MARK_ROWS);
    const auto asked = co_await std::move(asking);
    if (!asked) co_return asked.error();
    auto started = c.marks.start(rows, true);
    loop_.hold();
    co_return started;
}

// Makes the list that the probes of a left morsel of `rows` rows mark.
coro::CoroTask<dstd::Result<void>> GraceJoin::start_matched(std::int64_t rows) {
    Current& c = *cur_;
    const auto n = static_cast<std::size_t>(rows);
    c.matched.release();
    loop_.hold();
    auto asking = loop_.take(n, n, MARK_ROWS);
    const auto asked = co_await std::move(asking);
    if (!asked) co_return asked.error();
    auto sized = c.matched.try_reserve(n);
    loop_.hold();
    co_return sized;
}

// Whether the left morsel in hand has rows left.
bool GraceJoin::has_left_rows() const {
    return cur_->left_rows && cur_->left_at < cur_->left_rows->num_rows();
}

// Reads the next left morsel with rows. False when the left side is read.
coro::CoroTask<dstd::Result<bool>> GraceJoin::next_left_rows(
    std::int64_t max_rows) {
    Current& c = *cur_;
    do {
        if (c.left_rows) c.left_base += c.left_rows->num_rows();
        auto task = c.left->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) {
            c.left_rows.reset();
            co_return false;
        }
        DataFrame f = morsel_rows(left_names_, std::move(*m));
        c.left_rows = std::move(f);
        c.left_at = 0;
    } while (!has_left_rows());
    co_return true;
}

// The next probe of the current join: as many left rows as the output share
// allows from what the last probes made, or the rest of the matches of the
// last ones. Nothing once the left side is read.
coro::CoroTask<FrameResult> GraceJoin::probe_left(std::int64_t max_rows) {
    Current& c = *cur_;
    const bool has_marks = c.blocks && defers_left(how_);
    if (!has_left_rows()) {
        auto reading = next_left_rows(max_rows);
        const auto read = co_await std::move(reading);
        if (!read.has_value()) co_return read.error();
        if (!read.value()) {
            if (has_marks) {
                auto ended = c.marks.end_pass();
                if (!ended) co_return ended.error();
            }
            co_return dstd::nullopt;
        }
    }
    const std::int64_t row = c.left_base + c.left_at;
    if (!c.piece) {
        std::int64_t left = c.left_rows->num_rows() - c.left_at;
        if (has_marks) left = c.marks.in_page(row, left);
        std::int64_t k = c.out_row_bytes == 0
                             ? std::min(left, FIRST_PROBE_ROWS)
                             : lazy_internal::rows_within(
                                   c.share,
                                   static_cast<std::uint64_t>(
                                       static_cast<double>(c.out_row_bytes) *
                                       std::max(c.expansion, 1.0)),
                                   left);
        // A few rows with many matches each leave a last small piece. Rows for
        // many shares do so less often, and take no longer list of pairs.
        if (k < FIRST_PROBE_ROWS && c.expansion > FIRST_PROBE_ROWS)
            k = lazy_internal::rows_within(c.share, c.out_row_bytes, left);
        auto piece = try_slice("join", *c.left_rows, c.left_at, k);
        if (!piece) co_return piece.error();
        c.piece = std::move(*piece);
        c.place = {};
        if (has_marks) {
            const std::int64_t rows = c.left_rows->num_rows();
            if (c.matched.capacity() < static_cast<std::size_t>(rows)) {
                auto starting = start_matched(rows);
                const auto started = co_await std::move(starting);
                if (!started) co_return started.error();
            }
            auto sized = c.matched.try_assign(static_cast<std::size_t>(k), 0);
            if (!sized) co_return sized.error();
            auto turned = c.marks.turn_to(row);
            if (!turned) co_return turned.error();
        }
    }
    const std::int64_t from = c.place.left;
    const std::uint64_t key_bytes = c.place.kept.key_bytes;
    auto probed = c.join->probe_some(*c.piece, c.place, c.share, c.matched);
    if (!probed) co_return probed.error();
    if (c.place.kept.key_bytes != key_bytes) loop_.hold();
    DataFrame out = std::move(*probed);
    const std::int64_t k = std::max<std::int64_t>(c.place.left - from, 1);
    if (c.place.left >= c.piece->num_rows()) {
        if (has_marks) c.marks.set(row, c.matched);
        c.left_at += c.piece->num_rows();
        c.piece.reset();
    }
    const std::int64_t made = out.num_rows();
    const double e = static_cast<double>(made) / static_cast<double>(k);
    c.expansion = std::max(e, c.expansion * 0.5);
    if (made > 0)
        c.out_row_bytes =
            std::max<std::uint64_t>(spill::columns_bytes(out.columns) /
                                        static_cast<std::uint64_t>(made),
                                    1);
    co_return dstd::Optional<DataFrame>(std::move(out));
}

// After the last block: the left rows with no match in any block, one left
// morsel at a time, joined against an empty right side for the join's output
// layout.
coro::CoroTask<FrameResult> GraceJoin::deferred_left(std::int64_t max_rows) {
    Current& c = *cur_;
    for (;;) {
        if (!has_left_rows()) {
            auto reading = next_left_rows(max_rows);
            const auto read = co_await std::move(reading);
            if (!read.has_value()) co_return read.error();
            if (!read.value()) co_return dstd::nullopt;
        }
        const std::int64_t from = c.left_at;
        auto turned = c.marks.turn_to(c.left_base + from);
        if (!turned) co_return turned.error();
        c.left_at +=
            c.marks.in_page(c.left_base + from, c.left_rows->num_rows() - from);
        RowVector picks;
        auto sized =
            picks.try_reserve(static_cast<std::size_t>(c.left_at - from));
        if (!sized) co_return sized.error();
        for (std::int64_t i = from; i < c.left_at; ++i)
            if (!c.marks.is_set(c.left_base + i)) picks.push_back(i);
        if (picks.empty()) continue;
        auto rows = take_rows(c.left_rows->columns, picks);
        if (!rows) co_return rows.error();
        auto probed = c.join->probe(DataFrame{left_names_, std::move(*rows)});
        if (!probed) co_return probed.error();
        co_return dstd::Optional<DataFrame>(std::move(*probed));
    }
}

// An empty right side gives the output layout: every row a probe sees is
// unmatched.
coro::CoroTask<dstd::Result<void>> GraceJoin::start_deferred() {
    auto building = build({}, false);
    const auto built = co_await std::move(building);
    if (!built.has_value()) co_return built.error();
    cur_->last_pass = true;
    cur_->marks.stop_writing();
    cur_->matched.release();
    loop_.hold();
    co_return dstd::Result<void>{};
}

coro::CoroTask<FrameResult> GraceJoin::next(std::int64_t max_rows) {
    if (failure_) co_return *failure_;
    auto step = next_rows(max_rows);
    auto made = co_await std::move(step);
    auto out = named("join", std::move(made));
    if (!out) fail(out.error());
    co_return out;
}

// Whether the join of `part` can have a row.
bool GraceJoin::gives_rows(const Part& part) const {
    if (part.left.rows() == 0)
        return part.right.rows() != 0 && keeps_unmatched_right(how_);
    return part.right.rows() != 0 ||
           (how_ != JoinHow::Inner && how_ != JoinHow::Right &&
            how_ != JoinHow::Semi);
}

// Joins the current partition at once. False when it does not fit beside its
// probe and can be cut.
coro::CoroTask<dstd::Result<bool>> GraceJoin::start_whole(
    std::int64_t max_rows) {
    Part& p = *cur_->part;
    const bool can_cut = p.right.rows() > 1;
    const std::uint64_t bytes = p.right.total_bytes();
    // The stored bytes of one morsel are beside the rows.
    const std::uint64_t need = bytes + p.right.largest_bytes();
    if (can_cut && (bytes > bound() || need > most_room())) co_return false;
    auto asking = loop_.take(need, need, READ_ROWS);
    const auto asked = co_await std::move(asking);
    dstd::Result<dstd::Vector<DataFrame>> rows;
    if (asked) {
        auto reading = read_right(p.right, max_rows, need);
        rows = co_await std::move(reading);
    } else {
        rows = asked.error();
    }
    if (!rows) {
        if (!can_cut || !is_no_memory(rows.error())) co_return rows.error();
        keep(0);
        co_return false;
    }
    keep(bytes_of(*rows));
    auto building = build(std::move(*rows), can_cut);
    const auto built = co_await std::move(building);
    if (built.has_value() && !built.value()) keep(0);
    co_return built;
}

// Starts the join of a partition, or queues its parts.
coro::CoroTask<dstd::Result<void>> GraceJoin::start_part(
    Work work, std::int64_t max_rows) {
    // Clang 18 does not see that Current needs no argument.
    cur_.emplace(Current{});
    Current& c = *cur_;
    c.part = std::move(work.part);
    Part& p = *c.part;
    c.right_only = p.left.rows() == 0;
    if (!c.right_only) {
        auto starting = start_whole(max_rows);
        const auto fits = co_await std::move(starting);
        if (!fits.has_value()) co_return fits.error();
        if (fits.value()) co_return dstd::Result<void>{};
        // Equal hashes stay together in every split.
        const bool is_one_hash = p.least_hash == p.most_hash;
        if (!work.blocks && !is_one_hash && work.level < MAX_LEVEL) {
            work.part = std::move(c.part);
            cur_.reset();
            auto splitting = split_part(std::move(work), max_rows);
            co_return co_await std::move(splitting);
        }
        if (reads_heads()) {
            auto heads = start_heads(max_rows);
            co_return co_await std::move(heads);
        }
    }
    c.blocks = true;
    auto right = p.right.reader();
    if (!right) co_return right.error();
    c.right = std::move(*right);
    if (c.right_only) co_return dstd::Result<void>{};
    if (defers_left(how_)) {
        auto starting = start_marks();
        const auto started = co_await std::move(starting);
        if (!started) co_return started.error();
    }
    if (how_ == JoinHow::Nest)
        c.runs.push_back(NestRun{{}, MAX_LEVEL + 1, false});
    co_return dstd::Result<void>{};
}

// The files of a split go with the last of its parts.
void GraceJoin::finish_part() noexcept {
    cur_.reset();
    levels_.resize(queue_.empty()
                       ? 0
                       : static_cast<std::size_t>(queue_.front().level) + 1);
    frame_bytes_ = 0;
    keep(0);
}

coro::CoroTask<FrameResult> GraceJoin::next_rows(std::int64_t max_rows) {
    for (;;) {
        if (!cur_) {
            if (queue_.empty()) co_return dstd::nullopt;
            Work work = std::move(queue_.front());
            queue_.pop_front();
            if (!gives_rows(*work.part)) {
                work.part.reset();
                finish_part();
                continue;
            }
            auto starting = start_part(std::move(work), max_rows);
            const auto started = co_await std::move(starting);
            if (!started) co_return started.error();
            continue;
        }
        Current& c = *cur_;
        if (!c.join) {
            auto block_task = next_block(max_rows);
            const bool has_block = co_await std::move(block_task).or_fail();
            if (has_block) continue;
            if (c.right_only || !defers_left(how_)) {
                finish_part();
                continue;
            }
            auto starting = start_deferred();
            const auto started = co_await std::move(starting);
            if (!started) co_return started.error();
        }
        if (c.last_pass) {
            auto deferred_task = deferred_left(max_rows);
            auto out = co_await std::move(deferred_task).or_fail();
            if (out) co_return dstd::Optional<DataFrame>(std::move(*out));
            finish_part();
            continue;
        }
        if (c.left) {
            auto probe_task = probe_left(max_rows);
            auto out = co_await std::move(probe_task).or_fail();
            if (out) {
                if (out->num_rows() > 0)
                    co_return dstd::Optional<DataFrame>(std::move(*out));
                continue;
            }
            c.left.reset();
        }
        auto rest = c.join->flush_some(left_names_, left_templates_, c.flushed,
                                       c.share);
        if (!rest) co_return rest.error();
        if (rest->num_rows() > 0)
            co_return dstd::Optional<DataFrame>(std::move(*rest));
        if (c.blocks)
            c.join.reset();
        else
            finish_part();
    }
}

}  // namespace dftracer::utils::dataframe
