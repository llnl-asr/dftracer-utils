// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/grace_join.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/key_view.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/radix_dedup.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/lazy/hash_arena.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/big_endian.h>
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
    // Puts each of the `n` rows in the part that `part_of(hash)` gives.
    template <class PartOf>
    dstd::Result<PartRows> split(std::int64_t n, std::size_t parts,
                                 PartOf&& part_of) {
        TaskRefusals refused;
        auto out = rows_by_part(n, parts, [&](std::int64_t r) {
            const auto key = hash(r);
            if (key.has_value()) return part_of(*key);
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
            const TypeId t = columns_[c].type();
            const bool is_text =
                (t == TypeId::String || t == TypeId::LargeString) &&
                !columns_[c].is_null(r);
            if (is_text && !whole) {
                DFTRACER_UTILS_TRY_VOID(
                    append_text_key(text_, columns_[c].string_at(r)));
                continue;
            }
            // An integer meets a float as a double, so all integers of one
            // double go to one part, also those in a text.
            if (!whole && !columns_[c].is_null(r) &&
                (t == TypeId::Int64 || t == TypeId::Uint64)) {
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
            if (nulls_match_ && columns_[c].is_null(r)) {
                DFTRACER_UTILS_TRY_VOID(
                    dataframe::query::reserve_key_part(text_, 0));
                text_ += "null:";
                continue;
            }
            const auto& view = views_[c];
            if (!view || view->is_null(r)) return false;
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

// Reads the rows of `opened`, calls `body(frame)` on each morsel named
// `names`, and stops at the first error `body` gives.
template <class Body>
coro::CoroTask<dstd::Result<void>> for_each_morsel(
    dstd::Result<dstd::UniquePtr<Cursor>> opened,
    dstd::Span<const dstd::SharedString> names, std::int64_t max_rows,
    Body body) {
    if (!opened) co_return opened.error();
    auto reader = std::move(*opened);
    for (;;) {
        auto task = reader->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) break;
#if DFTRACER_UTILS_TEST_PROBES
        g_grace_rows_read.fetch_add(static_cast<std::uint64_t>(m->rows),
                                    std::memory_order_relaxed);
#endif
        auto each = body(morsel_rows(names, std::move(*m)));
        if (!each) co_return each.error();
    }
    co_return dstd::Result<void>{};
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
                     dstd::Vector<std::size_t> right_key)
    : left_names_(shared_names(left_names)),
      right_names_(shared_names(right_names)),
      left_on_(std::move(left_on)),
      right_on_(std::move(right_on)),
      left_key_(std::move(left_key)),
      right_key_(std::move(right_key)),
      how_(how),
      suffix_(std::move(suffix)),
      budget_(budget),
      nulls_equal_(nulls_equal),
      right_bytes_(right_bytes) {}

dstd::Result<dstd::UniquePtr<GraceJoin>> GraceJoin::make(
    dstd::Vector<dstd::String> left_names,
    dstd::Vector<dstd::String> right_names, dstd::Vector<dstd::String> left_on,
    dstd::Vector<dstd::String> right_on, JoinHow how, dstd::String suffix,
    std::uint64_t budget, bool nulls_equal, std::uint64_t right_bytes) {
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
        right_bytes, std::move(left_key), std::move(right_key));
}

GraceJoin::Parts GraceJoin::make_parts(std::size_t n) const {
    // One file for all parts, so a join opens one however many it has. The
    // first morsel of each side stays in memory.
    const auto files = dstd::make_shared<spill::RunFiles>(
        std::size_t{1}, std::numeric_limits<std::uint64_t>::max(), budget_,
        2 * n);
    Parts out;
    out.reserve(n);
    for (std::size_t i = 0; i < n; ++i)
        out.push_back(dstd::make_unique<Part>(files));
    return out;
}

// Splits `rows` by the hash of their value keys into `into`.
dstd::Result<void> GraceJoin::split(const DataFrame& rows, bool right_side,
                                    int level, Parts& into) {
    const std::int64_t n = rows.num_rows();
    if (n == 0) return {};
    const dstd::Vector<std::size_t>& key = right_side ? right_key_ : left_key_;
    dstd::Vector<Series> flats;
    flats.reserve(rows.columns.size());
    for (const Series& c : rows.columns) {
        DFTRACER_UTILS_TRY(Series column, flat(c));
        flats.push_back(std::move(column));
    }
    static_assert(MAX_PARTS + UNMATCHABLE_PARTS < PartRows::NONE);
    const bool drops_unmatchable = right_side && !keeps_unmatched_right(how_);
    // The last two first partitions hold the rows that no key matches, one
    // side in each, so that these rows never meet.
    const bool is_first = level == 0;
    const std::size_t hashed_count =
        is_first ? into.size() - UNMATCHABLE_PARTS : into.size();
    const std::size_t unmatchable =
        is_first ? hashed_count + (right_side ? 1 : 0) : 0;
    dstd::Vector<Series> key_columns;
    for (const std::size_t k : key) key_columns.push_back(flats[k].share());
    RowKeys keys(std::move(key_columns), nulls_equal_);
    DFTRACER_UTILS_TRY(
        const PartRows picks,
        keys.split(n, into.size(), [&](dstd::Optional<std::uint64_t> hash) {
            if (!hash && drops_unmatchable) return PartRows::NONE;
            return static_cast<std::uint16_t>(
                hash ? dstd::hash::partition_of(*hash, hashed_count, level)
                     : unmatchable);
        }));
    for (std::size_t p = 0; p < into.size(); ++p) {
        const auto of_part = picks.of(p);
        if (of_part.empty()) continue;
        DFTRACER_UTILS_TRY(dstd::Vector<Series> cols,
                           take_rows(flats, of_part));
        const auto count = static_cast<std::int64_t>(of_part.size());
        if (right_side) {
            auto added = into[p]->right.add(std::move(cols), count);
            if (!added) return added;
            into[p]->right_rows += count;
        } else {
            auto added = into[p]->left.add(std::move(cols), count);
            if (!added) return added;
            into[p]->left_rows += count;
        }
    }
    return {};
}

dstd::Result<void> GraceJoin::add_right(const DataFrame& right) {
    return add(right, true);
}

dstd::Result<void> GraceJoin::add_left(const DataFrame& left) {
    return add(left, false);
}

dstd::Result<void> GraceJoin::add(const DataFrame& rows, bool right_side) {
    if (failure_) return *failure_;
    dstd::Result<void> added;
    if (right_side) added = prepare_right(rows);
    if (added) added = split(rows, right_side, 0, top_);
    added = named("join", std::move(added));
    // The rows are missing, or some parts have theirs.
    if (!added) failure_ = added.error();
    return added;
}

dstd::Result<void> GraceJoin::prepare_right(const DataFrame& right) {
    if (right.names != right_names_)
        return invalid_argument<
            "join: a right side whose columns change between morsels cannot "
            "spill">();
    if (top_.empty()) {
        std::size_t n = most_parts(budget_);
        // The index and the joined copy of a part take room beside its rows.
        if (right_bytes_ != 0)
            n = std::max(MIN_FIRST_PARTS,
                         parts_for(right_bytes_, budget_ / share::SMALL, n));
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
}

coro::CoroTask<FrameResult> GraceJoin::right_rows(Part& part,
                                                  std::int64_t max_rows,
                                                  JoinIndex& index) {
    const auto bytes = part.right.total_bytes();
    if (part.right_rows > 1 && bytes > budget_) co_return dstd::nullopt;
    dstd::Vector<DataFrame> parts;
    auto collect = [&](DataFrame f) -> dstd::Result<void> {
        parts.push_back(std::move(f));
        return {};
    };
    auto reading =
        for_each_morsel(part.right.reader(), right_names_, max_rows, collect);
    auto read_ok = co_await std::move(reading);
    if (!read_ok) co_return read_ok.error();
    if (parts.empty()) co_return dstd::Optional<DataFrame>(empty_right());
    const auto peak = join_build_peak(parts, bytes, left_fields_, left_on_,
                                      right_on_, how_, nulls_equal_, index);
    if (part.right_rows > 1 && peak > budget_) co_return dstd::nullopt;
    auto joined = join_rows(parts);
    if (!joined) co_return joined.error();
    co_return dstd::Optional<DataFrame>(std::move(*joined));
}

DataFrame GraceJoin::empty_right() const {
    DataFrame t;
    t.names = right_template_->names;
    for (const Series& c : right_template_->columns)
        t.columns.push_back(c.share());
    return t;
}

// Splits a partition whose right side is over the budget again, with the
// seed of the next level, and queues its parts first.
coro::CoroTask<dstd::Result<void>> GraceJoin::split_part(
    Work work, std::int64_t max_rows) {
    const std::size_t n =
        parts_for(work.part->right.total_bytes(), budget_ / share::SMALL,
                  most_parts(budget_));
    Parts subs = make_parts(n);
    const int level = work.level + 1;
    auto split_right = [&](DataFrame f) { return split(f, true, level, subs); };
    auto split_left = [&](DataFrame f) { return split(f, false, level, subs); };
    auto right_task = for_each_morsel(work.part->right.reader(), right_names_,
                                      max_rows, split_right);
    auto right_ok = co_await std::move(right_task);
    if (!right_ok) co_return right_ok;
    auto left_task = for_each_morsel(work.part->left.reader(), left_names_,
                                     max_rows, split_left);
    auto left_ok = co_await std::move(left_task);
    if (!left_ok) co_return left_ok;
    // One key holds the rows when a split leaves them all in one part: that
    // part goes block by block instead of being split again.
    const std::int64_t rows = work.part->right_rows;
    for (auto it = subs.rbegin(); it != subs.rend(); ++it) {
        const bool uncut = (*it)->right_rows == rows;
        queue_.push_front(Work{std::move(*it), level, uncut});
    }
    co_return dstd::Result<void>{};
}

// The next block of the right side of the current partition, about a quarter
// of the budget share; nothing when it is used up.
coro::CoroTask<FrameResult> GraceJoin::right_block(std::int64_t max_rows) {
    dstd::Vector<DataFrame> parts;
    std::uint64_t bytes = 0;
    const std::uint64_t limit = block_bytes(budget_);
    while (bytes < limit) {
        auto task = cur_->right->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) break;
        bytes += spill::columns_bytes(m->columns);
        DataFrame f = morsel_rows(right_names_, std::move(*m));
        parts.push_back(std::move(f));
    }
    if (parts.empty()) co_return dstd::nullopt;
    g_blocks.fetch_add(1, std::memory_order_relaxed);
    auto merged = merge_morsels(parts);
    if (!merged) co_return merged.error();
    co_return dstd::Optional<DataFrame>(std::move(*merged));
}

// Whether one right row of each key gives the join.
bool GraceJoin::reads_heads() const {
    return how_ == JoinHow::Lookup || how_ == JoinHow::Semi ||
           how_ == JoinHow::Anti;
}

// For reads_heads(): the first right row of each key, as one frame in order of
// first appearance, and in `conflicts` per row of it the first value column in
// which a later row of its key differs (-1 for none), found across blocks as
// the in-memory join finds it.
coro::CoroTask<dstd::Result<DataFrame>> GraceJoin::lookup_heads(
    RowVector& conflicts, std::int64_t max_rows) {
    struct Head {
        std::size_t part;
        std::int64_t row;
    };
    lazy_internal::HashArena index;
    dstd::RawBuffer<Head> heads;
    // The refusals of the loops over the rows.
    TaskRefusals refused;
    dstd::Vector<DataFrame> frames;
    dstd::Vector<std::size_t> values;
    for (std::size_t c = 0; c < right_names_.size(); ++c)
        if (std::find(right_key_.begin(), right_key_.end(), c) ==
            right_key_.end())
            values.push_back(c);
    for (;;) {
        auto block_task = right_block(max_rows);
        auto block = co_await std::move(block_task).or_fail();
        if (!block) break;
        auto key_columns = flat_keys(*block, right_key_);
        if (!key_columns) co_return key_columns.error();
        RowKeys keys(std::move(*key_columns), nulls_equal_);
        const std::int64_t n = block->num_rows();
        const std::size_t part = frames.size();
        RowVector picks;
        // The head of each row, -1 for a row that no key matches.
        IdVector at;
        auto sized = at.try_assign(static_cast<std::size_t>(n), -1);
        if (!sized) co_return sized.error();
        for (std::int64_t r = 0; r < n; ++r) {
            const auto text = keys.text(r);
            if (!text) co_return text.error();
            if (*text == nullptr) continue;
            const dstd::StringView key = **text;
            std::int32_t id = index.insert(dstd::hash::xxh3_64(key), key);
            if (id == index.REFUSED) co_return dstd::no_memory(key.size());
            if (id == index.NEW) {
                id = static_cast<std::int32_t>(index.size() - 1);
                const Head head{part, static_cast<std::int64_t>(picks.size())};
                if (!refused.push(heads, head) || !refused.push(picks, r) ||
                    !refused.push(conflicts, std::int64_t{-1}))
                    co_return refused.result().error();
            }
            at[static_cast<std::size_t>(r)] = id;
        }
        if (!picks.empty()) {
            DataFrame f;
            f.names = right_names_;
            auto rows = take_rows(block->columns, picks);
            if (!rows) co_return rows.error();
            f.columns = std::move(*rows);
            frames.push_back(std::move(f));
        }
        for (std::int64_t r = 0; r < n; ++r) {
            const std::int32_t i = at[static_cast<std::size_t>(r)];
            if (i < 0 || conflicts[static_cast<std::size_t>(i)] >= 0) continue;
            const Head& h = heads[static_cast<std::size_t>(i)];
            if (h.part == part && picks[static_cast<std::size_t>(h.row)] == r)
                continue;
            const DataFrame& head = frames[h.part];
            for (const std::size_t c : values) {
                const auto is_same = dataframe::query::same_cell(
                    head.columns[c], h.row, block->columns[c], r);
                if (!is_same.has_value()) co_return is_same.error();
                if (*is_same) continue;
                conflicts[static_cast<std::size_t>(i)] =
                    static_cast<std::int64_t>(c);
                break;
            }
        }
    }
    if (frames.empty()) co_return empty_right();
    co_return merge_morsels(frames);
}

void GraceJoin::NestGroups::reset(int seed) {
    level = seed;
    rows = 0;
    bytes = 0;
    buckets.assign(NEST_BUCKETS, Bucket{});
    mixed.clear();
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
    const auto new_group = [this](bool is_mixed) {
        mixed.push_back(is_mixed);
        return count() - 1;
    };
    for (Bucket& b : buckets) {
        std::uint64_t rest = b.bytes;
        if (b.bytes > limit && b.votes >= limit) {
            b.alone = new_group(false);
            rest -= b.votes;
        }
        if (rest == 0) continue;
        if (rest > limit) {
            b.group = new_group(true);
            continue;
        }
        if (open == NONE || used + rest > limit) {
            open = new_group(false);
            used = 0;
        }
        used += rest;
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

dstd::Result<dstd::UniquePtr<Cursor>> GraceJoin::open_run() const {
    return cur_->run.rows ? cur_->run.rows->reader()
                          : cur_->part->right.reader();
}

// Reads the current run once and packs its keys into groups. A row with a
// null key is in no list, so it has no group.
coro::CoroTask<dstd::Result<void>> GraceJoin::assign_groups(
    std::int64_t max_rows) {
    Current& c = *cur_;
    c.groups.reset(c.run.level);
    c.group = 0;
    auto add = [&](DataFrame f) -> dstd::Result<void> {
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
    auto reading = for_each_morsel(open_run(), right_names_, max_rows, add);
    auto read_ok = co_await std::move(reading);
    if (!read_ok) co_return read_ok.error();
    c.groups.pack(block_bytes(budget_));
    co_return dstd::Result<void>{};
}

// Writes the rows of the current run to parts that hold one group each, or some
// groups that follow each other when there are more groups than parts, and
// makes the parts the next runs.
coro::CoroTask<dstd::Result<void>> GraceJoin::write_groups(
    std::int64_t max_rows) {
    Current& c = *cur_;
    const std::size_t groups = c.groups.count();
    const std::size_t count = std::min(groups, most_parts(budget_));
    auto out = spill::make_part_spools(count, budget_);
    auto write = [&](const DataFrame& f) -> dstd::Result<void> {
        DFTRACER_UTILS_TRY(auto key_columns, flat_keys(f, right_key_));
        RowKeys keys(std::move(key_columns));
        DFTRACER_UTILS_TRY(
            const PartRows picks,
            keys.split(
                f.num_rows(), count, [&](dstd::Optional<std::uint64_t> hash) {
                    if (!hash) return PartRows::NONE;
                    return static_cast<std::uint16_t>(c.groups.of(*hash) *
                                                      count / groups);
                }));
        for (std::size_t p = 0; p < count; ++p) {
            const auto of_part = picks.of(p);
            if (of_part.empty()) continue;
            DFTRACER_UTILS_TRY(auto rows, take_rows(f.columns, of_part));
            DFTRACER_UTILS_TRY_VOID(out[p]->add(
                std::move(rows), static_cast<std::int64_t>(of_part.size())));
        }
        return {};
    };
    auto reading = for_each_morsel(open_run(), right_names_, max_rows, write);
    auto read_ok = co_await std::move(reading);
    if (!read_ok) co_return read_ok.error();
    std::size_t end = groups;
    for (std::size_t p = count; p-- > 0;) {
        std::size_t first = end;
        while (first > 0 && (first - 1) * count / groups == p) --first;
        const bool is_group = end - first == 1 && !c.groups.mixed[first];
        c.runs.push_back(NestRun{std::move(out[p]), c.run.level + 1, is_group});
        end = first;
    }
    co_return dstd::Result<void>{};
}

// The rows of `group` of the current run, or all of them for NONE, in right
// order.
coro::CoroTask<dstd::Result<DataFrame>> GraceJoin::read_group(
    std::uint32_t group, std::int64_t max_rows) {
    const NestGroups& groups = cur_->groups;
    dstd::Vector<DataFrame> parts;
    auto pick = [&](DataFrame f) -> dstd::Result<void> {
        if (group == NestGroups::NONE) {
            parts.push_back(std::move(f));
            return {};
        }
        const std::int64_t n = f.num_rows();
        DFTRACER_UTILS_TRY(auto key_columns, flat_keys(f, right_key_));
        RowKeys keys(std::move(key_columns));
        DFTRACER_UTILS_TRY(
            const PartRows in_group,
            keys.split(n, 1, [&](dstd::Optional<std::uint64_t> hash) {
                const bool is_in = hash && groups.of(*hash) == group;
                return is_in ? std::uint16_t{0} : PartRows::NONE;
            }));
        const auto picks = in_group.of(0);
        if (picks.empty()) return {};
        if (static_cast<std::int64_t>(picks.size()) == n) {
            parts.push_back(std::move(f));
            return {};
        }
        DFTRACER_UTILS_TRY(f.columns, take_rows(f.columns, picks));
        parts.push_back(std::move(f));
        return {};
    };
    auto reading = for_each_morsel(open_run(), right_names_, max_rows, pick);
    auto read_ok = co_await std::move(reading);
    if (!read_ok) co_return read_ok.error();
    co_return join_rows(parts);
}

// The right rows of the next key group of a nest; nothing after the last one.
coro::CoroTask<FrameResult> GraceJoin::next_group(std::int64_t max_rows) {
    Current& c = *cur_;
    for (;;) {
        std::uint32_t group = NestGroups::NONE;
        if (c.group < c.groups.count()) {
            group = c.group++;
        } else {
            c.run = {};
            if (c.runs.empty()) co_return dstd::nullopt;
            c.run = std::move(c.runs.back());
            c.runs.pop_back();
            c.groups.mixed.clear();
        }
        if (group != NestGroups::NONE || c.run.is_group) {
            g_blocks.fetch_add(1, std::memory_order_relaxed);
            auto reading = read_group(group, max_rows);
            DataFrame rows = co_await std::move(reading).or_fail();
            co_return dstd::Optional<DataFrame>(std::move(rows));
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
    return lazy_internal::output_share(lazy_internal::within_hard_cap(budget_));
}

dstd::Result<void> GraceJoin::start_join(DataFrame right,
                                         dstd::Optional<JoinIndex> index) {
    cur_->join.reset();
    cur_->promise.release();
    auto joined = HashJoin::make(std::move(right), left_on_, right_on_, how_,
                                 suffix_, nulls_equal_, index, &cur_->promise);
    if (!joined) return joined.error();
    cur_->join.emplace(std::move(*joined));
    // Most pieces then ask for nothing. Without it each one asks.
    if (auto piece = room_beside(&cur_->promise, probe_share()))
        cur_->promise = std::move(*piece);
    auto left = cur_->part->left.reader();
    if (!left) return left.error();
    cur_->left = std::move(*left);
    cur_->left_rows.reset();
    cur_->piece.reset();
    cur_->left_at = 0;
    cur_->left_base = 0;
    cur_->flushed = {};
    return dstd::Result<void>{};
}

// Reads the next block of the right side of a partition joined block by
// block (for Nest, the next key group) and builds its join; the left
// partition is then read again from the start. False when the right side is
// used up.
coro::CoroTask<dstd::Result<bool>> GraceJoin::next_block(
    std::int64_t max_rows) {
    // The last block is not held while the next one is read.
    cur_->join.reset();
    cur_->promise.release();
    dstd::Optional<DataFrame> block;
    if (how_ == JoinHow::Nest) {
        auto group_task = next_group(max_rows);
        block = co_await std::move(group_task).or_fail();
    } else {
        auto block_task = right_block(max_rows);
        block = co_await std::move(block_task).or_fail();
    }
    if (!block) co_return false;
    auto started = start_join(std::move(*block));
    if (!started) co_return started.error();
    co_return true;
}

// The next probe of the current join: as many left rows as the output share
// allows from what the last probes made, or the rest of the matches of the
// last ones. Nothing once the left side is read.
coro::CoroTask<FrameResult> GraceJoin::probe_left(std::int64_t max_rows) {
    Current& c = *cur_;
    while (!c.left_rows || c.left_at >= c.left_rows->num_rows()) {
        if (c.left_rows) c.left_base += c.left_rows->num_rows();
        auto task = c.left->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) {
            c.left_rows.reset();
            co_return dstd::nullopt;
        }
        DataFrame f = morsel_rows(left_names_, std::move(*m));
        c.left_rows = std::move(f);
        c.left_at = 0;
    }
    const std::uint64_t share = probe_share();
    if (!c.piece) {
        const std::int64_t left = c.left_rows->num_rows() - c.left_at;
        const std::int64_t k =
            c.out_row_bytes == 0
                ? std::min(left, FIRST_PROBE_ROWS)
                : lazy_internal::rows_within(
                      share,
                      static_cast<std::uint64_t>(
                          static_cast<double>(c.out_row_bytes) *
                          std::max(c.expansion, 1.0)),
                      left);
        auto piece = try_slice("join", *c.left_rows, c.left_at, k);
        if (!piece) co_return piece.error();
        c.piece = std::move(*piece);
        c.place = {};
    }
    const std::int64_t from = c.place.left;
    dstd::Span<std::uint8_t> matched;
    if (c.blocks && defers_left(how_))
        matched = dstd::Span<std::uint8_t>(c.matched).subspan(
            static_cast<std::size_t>(c.left_base + c.left_at));
    auto probed = c.join->probe_some(*c.piece, c.place, share, matched);
    if (!probed) co_return probed.error();
    DataFrame out = std::move(*probed);
    const std::int64_t k = std::max<std::int64_t>(c.place.left - from, 1);
    if (c.place.left >= c.piece->num_rows()) {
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
        auto task = c.left->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) break;
        DataFrame f = morsel_rows(left_names_, std::move(*m));
        const std::int64_t n = f.num_rows();
        const auto flags = dstd::Span<const std::uint8_t>(c.matched).subspan(
            static_cast<std::size_t>(c.left_base), static_cast<std::size_t>(n));
        c.left_base += n;
        const auto kept =
            static_cast<std::size_t>(std::count(flags.begin(), flags.end(), 0));
        if (kept == 0) continue;
        RowVector picks;
        auto sized = picks.try_reserve(kept);
        if (!sized) co_return sized.error();
        for (std::int64_t i = 0; i < n; ++i)
            if (flags[static_cast<std::size_t>(i)] == 0) picks.push_back(i);
        auto rows = take_rows(f.columns, picks);
        if (!rows) co_return rows.error();
        f.columns = std::move(*rows);
        auto probed = c.join->probe(f);
        if (!probed) co_return probed.error();
        co_return dstd::Optional<DataFrame>(std::move(*probed));
    }
    co_return dstd::nullopt;
}

// An empty right side gives the output layout: every row a probe sees is
// unmatched.
dstd::Result<void> GraceJoin::start_deferred() {
    auto started = start_join(empty_right());
    if (!started) return started.error();
    cur_->last_pass = true;
    return {};
}

coro::CoroTask<FrameResult> GraceJoin::next(std::int64_t max_rows) {
    if (failure_) co_return *failure_;
    auto step = next_rows(max_rows);
    auto made = co_await std::move(step);
    auto out = named("join", std::move(made));
    if (!out) {
        failure_ = out.error();
        cur_.reset();
    }
    co_return out;
}

coro::CoroTask<FrameResult> GraceJoin::next_rows(std::int64_t max_rows) {
    for (;;) {
        if (!cur_) {
            if (queue_.empty()) co_return dstd::nullopt;
            Work work = std::move(queue_.front());
            queue_.pop_front();
            Part& p = *work.part;
            if (p.right_rows == 0 && p.left_rows == 0) continue;
            JoinIndex index;
            auto right_task = right_rows(p, max_rows, index);
            auto ready = co_await std::move(right_task).or_fail();
            cur_.emplace(Current{});
            cur_->part = std::move(work.part);
            bool over = !ready;
            if (ready) {
                auto started = start_join(std::move(*ready), index);
                // No row has left, so the part can still go on as one that does
                // not fit.
                over = !started && cur_->part->right_rows > 1 &&
                       started.error().is(dstd::Condition::OutOfMemory);
                if (!started && !over) co_return started.error();
            }
            if (over && !work.blocks && work.level < MAX_LEVEL) {
                work.part = std::move(cur_->part);
                cur_.reset();
                auto splitting = split_part(std::move(work), max_rows);
                auto split_ok = co_await std::move(splitting);
                if (!split_ok) co_return split_ok.error();
                continue;
            }
            if (over && reads_heads()) {
                auto right = cur_->part->right.reader();
                if (!right) co_return right.error();
                cur_->right = std::move(*right);
                RowVector conflicts;
                auto heads_task = lookup_heads(conflicts, max_rows);
                DataFrame heads = co_await std::move(heads_task).or_fail();
                auto started = start_join(std::move(heads));
                if (!started) co_return started.error();
                if (how_ == JoinHow::Lookup) {
                    auto held = cur_->join->set_lookup_conflicts(conflicts);
                    if (!held) co_return held.error();
                }
            } else if (over) {
                cur_->blocks = true;
                auto right = cur_->part->right.reader();
                if (!right) co_return right.error();
                cur_->right = std::move(*right);
                if (defers_left(how_)) {
                    const auto rows =
                        static_cast<std::size_t>(cur_->part->left_rows);
                    auto sized = cur_->matched.try_assign(rows, 0);
                    if (!sized) co_return sized.error();
                }
                if (how_ == JoinHow::Nest)
                    cur_->runs.push_back(NestRun{{}, MAX_LEVEL + 1, false});
                auto block_task = next_block(max_rows);
                auto next_block_ok = co_await std::move(block_task);
                if (!next_block_ok.has_value()) co_return next_block_ok.error();
                if (!next_block_ok.value()) {
                    auto deferred = start_deferred();
                    if (!deferred) co_return deferred.error();
                }
            }
        }
        if (cur_->last_pass) {
            auto deferred_task = deferred_left(max_rows);
            auto out = co_await std::move(deferred_task).or_fail();
            if (out) {
                co_return dstd::Optional<DataFrame>(std::move(*out));
            }
            cur_.reset();
            continue;
        }
        if (cur_->left) {
            auto probe_task = probe_left(max_rows);
            auto out = co_await std::move(probe_task).or_fail();
            if (out) {
                if (out->num_rows() > 0)
                    co_return dstd::Optional<DataFrame>(std::move(*out));
                continue;
            }
            cur_->left.reset();
        }
        auto rest = cur_->join->flush_some(left_names_, left_templates_,
                                           cur_->flushed, probe_share());
        if (!rest) co_return rest.error();
        if (rest->num_rows() > 0)
            co_return dstd::Optional<DataFrame>(std::move(*rest));
        bool exhausted = false;
        if (cur_->blocks) {
            auto block_task = next_block(max_rows);
            auto more = co_await std::move(block_task);
            if (!more.has_value()) co_return more.error();
            exhausted = !more.value();
        }
        if (exhausted) {
            if (defers_left(how_)) {
                auto deferred = start_deferred();
                if (!deferred) co_return deferred.error();
            } else {
                cur_.reset();
            }
        } else if (!cur_->blocks) {
            cur_.reset();
        }
    }
}

}  // namespace dftracer::utils::dataframe
