// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/common/platform_compat.h>  // hardware_concurrency
#include <dftracer/utils/dataframe/agg/computed.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/batch_ops.h>     // concat, take
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/column_data.h>  // dftu_series
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/decimal_text.h>
#include <dftracer/utils/dataframe/internal/expr_handle.h>
#include <dftracer/utils/dataframe/internal/expr_windows.h>
#include <dftracer/utils/dataframe/internal/key_view.h>
#include <dftracer/utils/dataframe/internal/nested_view.h>
#include <dftracer/utils/dataframe/internal/reduce_simd.h>
#include <dftracer/utils/dataframe/internal/reshape.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>  // SHORT_TEXT_BYTES
#include <dftracer/utils/dataframe/internal/type_promotion.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/join.h>                    // gathered_bytes
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/field_stat.h>
#include <dftracer/utils/dataframe/kernels/filter.h>  // try_take_all_ascending
#include <dftracer/utils/dataframe/kernels/reduce.h>  // sum
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/kernels/sort.h>    // argsort
#include <dftracer/utils/dataframe/kernels/stats.h>   // quantile
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>        // parallel_for
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/concurrent_queue.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>  // row hashing
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {
std::atomic<std::uint64_t> in_place_finalizes{0};
std::atomic<std::uint64_t> lane_starts{0};
std::atomic<std::uint64_t> packed_runs{0};
std::atomic<std::size_t> packed_pages{0};
}  // namespace

std::uint64_t agg_in_place_finalizes() {
    return in_place_finalizes.load(std::memory_order_relaxed);
}

std::uint64_t agg_lane_starts() {
    return lane_starts.load(std::memory_order_relaxed);
}

std::uint64_t agg_packed_runs() {
    return packed_runs.load(std::memory_order_relaxed);
}

std::size_t agg_packed_pages() {
    return packed_pages.load(std::memory_order_relaxed);
}

#if DFTRACER_UTILS_TEST_PROBES
AggWindowProbe& agg_window_probe() {
    static AggWindowProbe probe;
    return probe;
}

AggSizeProbe& agg_size_probe() {
    static AggSizeProbe probe;
    return probe;
}
#endif

// No route folds in fixed lanes by id now; the count stays for callers.
std::uint64_t agg_lane_folds(LaneRoute) { return 0; }

namespace {
constexpr std::int64_t AGG_GRAIN = 1 << 16;
// Rows from which the by-ids driver takes a group-by.
constexpr std::int64_t BY_IDS_ROWS = std::int64_t{1} << 17;
// Groups in a probe of the first rows from which a partitioned driver pays off.
constexpr std::int64_t MANY_GROUPS = 2048;
// Rows the by-key driver folds to decide whether the groups are many; in a
// frame the lanes can hold, the lanes win until the groups reach
// LANE_MANY_GROUPS, which a probe of LANE_ROUTE_PROBE rows estimates.
constexpr std::int64_t LANE_MANY_GROUPS = 8000;
// The fixed lanes of the fallback fold, each holding every group.
constexpr std::int64_t LANES = 16;
constexpr std::int64_t LANE_ROUTE_PROBE = AGG_GRAIN / 16;
constexpr std::int64_t ROUTE_PROBE = AGG_GRAIN / 4;
}  // namespace

namespace {
bool by_ref(const Series& c) {
    const Encoding e = c.encoding();
    const TypeId t = narrow_varwidth_type(c.type());
    return (e == Encoding::Dictionary || e == Encoding::View) &&
           (t == TypeId::String || t == TypeId::Binary);
}

}  // namespace

bool in_place_keep(const Series& c) {
    return c.encoding() == Encoding::Flat || by_ref(c);
}

namespace {

// A column group_agg_impl hands the drivers as it is: a chunked column, folded
// a window at a time, or one in place. Every driver reads a value FLAT, so a
// value is made FLAT once, before them, under one reservation.
bool stays_whole(const Series* c, bool key) {
    return !c || c->encoding() == Encoding::Chunked ||
           (key ? in_place_keep(*c) : c->encoding() == Encoding::Flat);
}

// The bytes a row of a SELECTION that view_rows keeps by reference gathers:
// a 16-byte view; 0 for any other column.
std::size_t ref_row_bytes(const Series& c) {
    const dftu_series& h = *c.handle();
    const dftu_series* child = h.child().get();
    return h.encoding == Encoding::Selection && !h.validity.block() && child &&
                   child->encoding == Encoding::View
               ? 16
               : 0;
}

bool byte_text(TypeId t) {
    return t == TypeId::String || t == TypeId::Binary ||
           t == TypeId::LargeString || t == TypeId::LargeBinary;
}

bool large_text(TypeId t) {
    return t == TypeId::LargeString || t == TypeId::LargeBinary;
}

// The row lengths of a FLAT or VIEW text column; `ok` is false for any other.
struct TextRows {
    const std::int32_t* off32 = nullptr;
    const std::int64_t* off64 = nullptr;
    const std::uint8_t* views = nullptr;
    std::int64_t length = 0;
    bool ok = false;

    std::size_t at(std::int64_t r) const {
        if (r < 0 || r >= length) return 0;
        const auto i = static_cast<std::size_t>(r);
        if (off64) return static_cast<std::size_t>(off64[i + 1] - off64[i]);
        if (off32) return static_cast<std::size_t>(off32[i + 1] - off32[i]);
        constexpr std::size_t VIEW_BYTES = 16;
        std::int32_t len = 0;
        std::memcpy(&len, views + i * VIEW_BYTES, sizeof(len));
        return len > 0 ? static_cast<std::size_t>(len) : 0;
    }
};

TextRows text_rows(const dftu_series& h) {
    TextRows t;
    if (!byte_text(h.type)) return t;
    t.length = h.length;
    if (h.encoding == Encoding::View) {
        if (h.length > 0 && !h.data.block()) return t;
        t.views = h.data.data();
    } else if (h.encoding == Encoding::Flat && h.offsets.block()) {
        if (large_text(h.type))
            t.off64 = reinterpret_cast<const std::int64_t*>(h.offsets.data());
        else
            t.off32 = reinterpret_cast<const std::int32_t*>(h.offsets.data());
    } else {
        return t;
    }
    t.ok = true;
    return t;
}

// The widest gap between two neighbouring entries of the offsets of `h` (a
// text, list or map column with an offsets buffer): its longest row.
std::size_t widest_offset_gap(const dftu_series& h) {
    std::size_t most = 0;
    auto scan = [&](const auto* off, std::size_t n) {
        for (std::size_t r = 0; r + 1 < n; ++r)
            if (off[r + 1] > off[r])
                most = std::max(most, static_cast<std::size_t>(off[r + 1]) -
                                          static_cast<std::size_t>(off[r]));
    };
    if (is_wide_offset_type(h.type))
        scan(reinterpret_cast<const std::int64_t*>(h.offsets.data()),
             h.offsets.size() / sizeof(std::int64_t));
    else
        scan(reinterpret_cast<const std::int32_t*>(h.offsets.data()),
             h.offsets.size() / sizeof(std::int32_t));
    return most;
}

// The longest of rows `at` of a FLAT or VIEW text column.
template <typename Idx>
std::size_t longest_of(const TextRows& leaf, const Idx* at, std::int64_t n) {
    std::size_t most = 0;
    for (std::int64_t i = 0; i < n; ++i)
        most = std::max(most, leaf.at(static_cast<std::int64_t>(at[i])));
    return most;
}

// The longest value of a text column: the most one row expands to.
std::size_t longest_text(const dftu_series& h) {
    if (h.encoding == Encoding::Chunked) {
        std::size_t most = 0;
        for (const dftu_nested& part : h.nested)
            if (part.series) most = std::max(most, longest_text(*part.series));
        return most;
    }
    if (h.encoding == Encoding::View) {
        const TextRows t = text_rows(h);
        std::size_t most = 0;
        for (std::int64_t r = 0; t.ok && r < t.length; ++r)
            most = std::max(most, t.at(r));
        return t.ok ? most : h.data.size();
    }
    // A few rows of a long column read their own values alone.
    if (h.child() && h.data.block() && h.length < h.child()->length) {
        const TextRows leaf = text_rows(*h.child());
        if (leaf.ok && h.encoding == Encoding::Selection)
            return longest_of(
                leaf, reinterpret_cast<const std::int64_t*>(h.data.data()),
                h.length);
        if (leaf.ok && h.encoding == Encoding::Dictionary)
            return longest_of(
                leaf, reinterpret_cast<const std::int32_t*>(h.data.data()),
                h.length);
    }
    if (h.encoding == Encoding::Dictionary ||
        h.encoding == Encoding::Selection || !h.offsets.block())
        return h.child() ? longest_text(*h.child()) : h.data.size();
    // FLAT or CONSTANT: every entry of the offsets.
    return widest_offset_gap(h);
}

// The text of rows `at` of a FLAT or VIEW text column; a row out of range is
// null.
template <typename Idx>
std::size_t rows_text(const TextRows& leaf, const Idx* at, std::int64_t n) {
    std::size_t text = 0;
    for (std::int64_t i = 0; i < n; ++i)
        text += leaf.at(static_cast<std::int64_t>(at[i]));
    return text;
}

// The text a materialize of `h` writes, at most: a dictionary or selection
// repeats its values once a row.
std::size_t expanded_text(const dftu_series& h) {
    if (h.encoding == Encoding::Chunked) {
        std::size_t text = 0;
        for (const dftu_nested& part : h.nested)
            if (part.series) text += expanded_text(*part.series);
        return text;
    }
    if (const TextRows own = text_rows(h); own.ok) {
        std::size_t text = 0;
        for (std::int64_t r = 0; r < own.length; ++r) text += own.at(r);
        return text;
    }
    if ((h.encoding == Encoding::Dictionary ||
         h.encoding == Encoding::Selection) &&
        h.child() && (h.length == 0 || h.data.block())) {
        const TextRows leaf = text_rows(*h.child());
        if (leaf.ok)
            return h.encoding == Encoding::Dictionary
                       ? rows_text(leaf,
                                   reinterpret_cast<const std::int32_t*>(
                                       h.data.data()),
                                   h.length)
                       : rows_text(leaf,
                                   reinterpret_cast<const std::int64_t*>(
                                       h.data.data()),
                                   h.length);
    }
    const auto rows = static_cast<std::size_t>(h.length);
    const std::size_t most = longest_text(h);
    return most != 0 && rows > std::numeric_limits<std::size_t>::max() / most
               ? std::numeric_limits<std::size_t>::max()
               : rows * most;
}

// The text of rows [b, b + len) of a column once FLAT: exact over FLAT, VIEW,
// a selection or dictionary of one, and the chunks a chunked column holds
// there, else the rows times the longest value.
std::size_t range_text(const dftu_series& h, std::int64_t b, std::int64_t len) {
    if (len <= 0) return 0;
    if (h.encoding == Encoding::Chunked) {
        std::size_t text = 0;
        std::int64_t start = 0;
        for (const dftu_nested& part : h.nested) {
            if (!part.series) continue;
            const std::int64_t n = part.series->length;
            const std::int64_t from = std::max(b, start);
            const std::int64_t to = std::min(b + len, start + n);
            if (from < to)
                text += range_text(*part.series, from - start, to - from);
            start += n;
            if (start >= b + len) break;
        }
        return text;
    }
    if (const TextRows t = text_rows(h); t.ok) {
        if (t.off64)
            return static_cast<std::size_t>(t.off64[b + len] - t.off64[b]);
        if (t.off32)
            return static_cast<std::size_t>(t.off32[b + len] - t.off32[b]);
        std::size_t text = 0;
        for (std::int64_t r = b; r < b + len; ++r) text += t.at(r);
        return text;
    }
    if (h.child() && h.data.block()) {
        const TextRows leaf = text_rows(*h.child());
        if (leaf.ok && h.encoding == Encoding::Selection)
            return rows_text(
                leaf, reinterpret_cast<const std::int64_t*>(h.data.data()) + b,
                len);
        if (leaf.ok && h.encoding == Encoding::Dictionary)
            return rows_text(
                leaf, reinterpret_cast<const std::int32_t*>(h.data.data()) + b,
                len);
    }
    const std::size_t most = longest_text(h);
    const auto rows = static_cast<std::size_t>(len);
    return most != 0 && rows > std::numeric_limits<std::size_t>::max() / most
               ? std::numeric_limits<std::size_t>::max()
               : rows * most;
}

// What making `c` FLAT (or, for a key, kept by reference) allocates, at most.
std::size_t gather_bytes(const Series& c, bool key) {
    const auto rows = static_cast<std::size_t>(c.length());
    const std::size_t bits = (rows + 7) / 8;
    if (const std::size_t ref = key ? ref_row_bytes(c) : 0)
        return rows * ref + bits;
    // A materialize also holds a row index while it gathers, and a value's
    // selection over views first gathers the 16-byte views.
    // A selection over any other layout first makes its whole child FLAT.
    const dftu_series& e = *c.handle();
    const bool sel = e.encoding == Encoding::Selection && e.child();
    const Encoding under = sel ? e.child()->encoding : Encoding::Flat;
    // The text bound saturates, so it is added without wrapping.
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    const std::size_t temp = add_sat(
        (e.encoding != Encoding::Flat ? rows * 8 : 0) +
            (!key && under == Encoding::View ? rows * 16 : 0),
        sel && under != Encoding::Flat && under != Encoding::View
            ? gather_bytes(Series{dftu_series_share(e.child().get())}, false)
            : std::size_t{0});
    if (const dstd::Optional<std::size_t> w =
            byte_width(c.type(), e.fixed_size()))
        return add_sat(mul_sat(rows, *w), add_sat(bits, temp));
    if (byte_text(c.type()))
        return add_sat(
            add_sat(mul_sat<std::size_t>(rows, 8), add_sat(bits, temp)),
            expanded_text(e));
    // Other nested values: a dictionary may repeat its whole child a row; a
    // filter's selection picks each row once, at most what the column holds.
    const dftu_series& h = *c.handle();
    if (h.encoding == Encoding::Constant)
        return add_sat(mul_sat(rows, add_sat(held_bytes(c), std::size_t{8})),
                       bits);
    if (h.encoding == Encoding::Dictionary && h.child()) {
        constexpr std::size_t MOST = std::numeric_limits<std::size_t>::max();
        const std::size_t row =
            held_bytes(Series{dftu_series_share(h.child().get())}) + 8;
        return rows > (MOST - bits) / row ? MOST : rows * row + bits;
    }
    return add_sat(add_sat(mul_sat<std::size_t>(rows, 8), add_sat(bits, temp)),
                   held_bytes(c));
}

// The Float64 copies of the Decimal values read as numbers, which a fold
// makes before it reads them, and the flat copy a cast of another layout
// reads. With `gathered`, the caller makes all but a chunked column FLAT
// first and counts that copy itself.
std::size_t decimal_cast_bytes(dstd::Span<const AggSpec> specs,
                               dstd::Span<const Series* const> values,
                               bool gathered, const spill::RowSpan& of = {}) {
    using dstd::bits::add_sat;
    std::size_t out = 0;
    for (std::size_t i = 0; i < values.size(); ++i) {
        const Series* c = values[i];
        if (c == nullptr ||
            !agg_decimal_as_f64(specs, static_cast<std::int32_t>(i), c->type()))
            continue;
        out =
            add_sat(out, dstd::bits::mul_sat(of.rows(*c), sizeof(double) + 1));
        if (gathered ? c->encoding() == Encoding::Chunked
                     : c->encoding() != Encoding::Flat)
            out = add_sat(out, of.flat_bytes(*c));
    }
    return out;
}

}  // namespace

dstd::Result<Series> flat_or_ref(const Series& in, bool key) {
    // A frame filter's view of VIEW text first becomes that VIEW's rows.
    DFTRACER_UTILS_TRY(Series c, try_view_rows(in));
    if (c.encoding() == Encoding::Flat || (key && by_ref(c))) return c;
    return try_materialize(*c.handle());
}

namespace {

// A whole input column as a driver holds it: a chunked column stays as it is,
// and the driver folds it a window at a time (see load_window), so no call
// joins its chunks.
dstd::Result<Series> held_input(const Series& c, bool key) {
    if (c.encoding() == Encoding::Chunked) return c.share();
    return flat_or_ref(c, key);
}

// held_input of each column, null for a null one. The rows stay in `owned`,
// which has room for all of them, as the result points into it.
dstd::Result<dstd::Vector<const Series*>> held_inputs(
    dstd::Span<const Series* const> cols, bool key,
    dstd::Vector<Series>& owned) {
    dstd::Vector<const Series*> out;
    out.reserve(cols.size());
    for (const Series* c : cols) {
        if (c == nullptr) {
            out.push_back(nullptr);
            continue;
        }
        DFTRACER_UTILS_TRY(Series one, held_input(*c, key));
        owned.push_back(std::move(one));
        out.push_back(&owned.back());
    }
    return out;
}

// A SELECTION with no bitmap of its own over a FLAT column: its rows are the
// base's rows at its indices.
bool gathers_with_base(const Series* c) {
    if (c == nullptr) return false;
    const dftu_series& h = *c->handle();
    return h.encoding == Encoding::Selection && h.child() &&
           h.child()->encoding == Encoding::Flat && !h.validity.block() &&
           (h.length == 0 || h.data.block());
}

// Whether a gather of `h` in any order can first join a column below it whole:
// one in chunks, or one that is not FLAT and has columns or a base below it.
bool joins_below(const dftu_series& h) {
    return std::any_of(
        h.nested.begin(), h.nested.end(), [](const dftu_nested& part) {
            if (!part.series) return false;
            const dftu_series& c = *part.series;
            return c.is_chunked() || c.encoding == Encoding::Selection ||
                   (is_nested(c.type) && c.encoding != Encoding::Flat) ||
                   (is_nested(c.type) && joins_below(c));
        });
}

// What one missing row takes once gathered: `bytes` of values, offsets and
// child indices, and `bits` of validity, which every row then has.
struct MissingRow {
    std::size_t bytes = 0;
    std::size_t bits = 1;
};
MissingRow missing_row(const dftu_series& h) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    // An offset in the gather and one in its output.
    constexpr std::size_t OFFSETS = 2 * sizeof(std::int64_t);
    MissingRow row;
    if (h.type == TypeId::Struct) {
        for (const dftu_nested& f : h.nested) {
            if (!f.series) continue;
            const MissingRow field = missing_row(*f.series);
            row.bytes = add_sat(row.bytes, field.bytes);
            row.bits = add_sat(row.bits, field.bits);
        }
    } else if (h.type == TypeId::FixedSizeList && h.child()) {
        const MissingRow child = missing_row(*h.child());
        const auto size = static_cast<std::size_t>(std::max(h.fixed_size(), 0));
        row.bytes = mul_sat(size, add_sat(sizeof(std::int64_t), child.bytes));
        row.bits = add_sat(row.bits, mul_sat(size, child.bits));
    } else {
        row.bytes = byte_width(h.type, h.fixed_size()).value_or(OFFSETS);
        // A dictionary gathers codes, and a constant indexes its one value.
        if (h.encoding != Encoding::Flat)
            row.bytes = add_sat(row.bytes, sizeof(std::int64_t));
    }
    return row;
}

// What a gather of the rows [first, first + count) of `h`, a SELECTION over a
// FLAT nested column, copies: each run of neighbouring rows on its own.
std::size_t picked_nested_bytes(const dftu_series& h, std::int64_t first,
                                std::int64_t count) {
    if (joins_below(*h.child()))
        return spill::take_bytes(Series{dftu_series_share(&h)},
                                 static_cast<std::size_t>(count),
                                 static_cast<std::size_t>(h.length));
    const Series base{dftu_series_share(h.child().get())};
    const auto* idx =
        reinterpret_cast<const std::int64_t*>(h.data.data()) + first;
    std::size_t bytes = static_cast<std::size_t>(count) * 16;
    std::size_t missing = 0;
    for (std::int64_t i = 0; i < count;) {
        std::int64_t e = i + 1;
        // A null row, -1, is no part of the run that starts at row 0.
        if (idx[i] < 0) {
            ++missing;
            i = e;
            continue;
        }
        while (e < count && idx[e] == idx[e - 1] + 1) ++e;
        bytes = dstd::bits::add_sat(
            bytes, spill::range_gather_bytes(base, idx[i], e - i));
        i = e;
    }
    if (missing == 0) return bytes;
    const MissingRow row = missing_row(*h.child());
    return dstd::bits::add_sat(
        bytes,
        dstd::bits::add_sat(
            dstd::bits::mul_sat(missing, row.bytes),
            dstd::bits::mul_sat(static_cast<std::size_t>(count), row.bits) / 8 +
                row.bits));
}

// Whether a window of `c`, neither FLAT nor chunked, is made FLAT from the
// window's rows alone. A view over any other layout joins its whole child.
bool windowed_view(const Series& c) {
    const dftu_series& h = *c.handle();
    const dftu_series* child = h.child().get();
    switch (h.encoding) {
        case Encoding::View:
        case Encoding::Constant:
            return true;
        case Encoding::Dictionary:
            return child != nullptr && child->encoding == Encoding::Flat;
        case Encoding::Selection:
            return child != nullptr &&
                   (child->encoding == Encoding::Flat ||
                    (child->encoding == Encoding::View && !h.validity.block()));
        default:
            return false;
    }
}

// What the rows [b, b + len) of `c` copy as one flat column, `s` their slice:
// nothing for a flat slice, else a row index, the 16-byte views a gather
// joins first, offsets, bits and the text, a size class over; at most the
// whole column for one slice() refuses.
std::size_t window_bytes(const Series& c, const Series& s, std::int64_t b,
                         std::int64_t len) {
    if (s.valid() && s.encoding() == Encoding::Flat) return 0;
    const auto rows = static_cast<std::size_t>(len);
    if (c.encoding() == Encoding::Constant)
        return dstd::bits::mul_sat(
            rows, dstd::bits::add_sat(held_bytes(c), std::size_t{16}));
    if (byte_text(c.type()))
        return dstd::bits::add_sat(
            rows * 32 + (rows + 7) / 8,
            dstd::bits::mul_sat(range_text(*c.handle(), b, len) / 4,
                                std::size_t{5}));
    if (s.valid() && is_nested(c.type()) && gathers_with_base(&s))
        return picked_nested_bytes(*s.handle(), 0, len);
    if (!s.valid() && c.encoding() == Encoding::Flat)
        return dstd::bits::add_sat(rows * 24,
                                   spill::range_gather_bytes(c, b, len));
    return !s.valid() ? rows * 8 + held_bytes(c) : gather_bytes(s, false);
}

// The rows [b, b + len) of `c`, whose slice is `s`, as one flat column: a
// view when they sit in one chunk. slice() refuses a constant column, also
// below a nested one, which is gathered instead.
dstd::Result<Series> window_rows(const Series& c, const Series& s,
                                 std::int64_t b, std::int64_t len) {
    if (s.valid()) return flat_or_ref(s, false);
    DFTRACER_UTILS_TRY(const auto rows, run_of_rows(b, len));
    DFTRACER_UTILS_TRY(const Series picked, try_take(*c.handle(), rows));
    return flat_or_ref(picked, false);
}

dstd::Unexpected<dstd::Error> window_out_of_memory(std::size_t bytes) {
    return dstd::Unexpected(
        dstd::Error::from_format<"group by: no memory for {} bytes of a row "
                                 "window">(dstd::Condition::OutOfMemory,
                                           bytes));
}

// Whether the slice `s` of a text key stays by reference in its window, so
// text that many rows share is not copied a row. The accumulator makes a view
// of each entry of a dictionary once a window, so one longer than the window is
// gathered when the text of the rows takes less than those views.
bool window_by_ref(const Series& s) {
    if (!s.valid()) return false;
    if (ref_row_bytes(s) != 0) return true;
    if (!by_ref(s)) return false;
    if (s.encoding() == Encoding::View || !s.handle()->child()) return true;
    const std::int64_t entries = s.handle()->child()->length;
    return entries <= s.length() ||
           range_text(*s.handle(), 0, s.length()) >
               static_cast<std::size_t>(entries) * sizeof(dstd::StringView);
}

// As window_rows, and a `key` may stay by reference. Under a hard cap a gather
// is admitted first; the heap counts it once made.
dstd::Result<Series> window_slice(const Series& c, std::int64_t b,
                                  std::int64_t len, bool key = false) {
    DFTRACER_UTILS_TRY(const Series s, try_slice(*c.handle(), b, len));
    const bool ref = key && window_by_ref(s);
#if DFTRACER_UTILS_TEST_PROBES
    if (ref) agg_window_probe().ref_keys.fetch_add(1);
#endif
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        const std::size_t need =
            ref ? static_cast<std::size_t>(len) * ref_row_bytes(s)
                : window_bytes(c, s, b, len);
        room = memory::detail::current_pool().try_reserve(need);
        if (!room) return window_out_of_memory(need);
    }
    return ref ? flat_or_ref(s, true) : window_rows(c, s, b, len);
}

// SELECTION inputs over one index buffer (the columns of one frame filter),
// two at least: they are gathered together, the indices scanned once.
using IndexGroups = dstd::Vector<dstd::Vector<const Series*>>;

// The index groups of the inputs. With `views`, a value that is a SELECTION
// over views joins them; such a key stays by reference (see window_slice).
IndexGroups index_groups(dstd::Span<const Series* const> keys,
                         dstd::Span<const Series* const> values, bool views) {
    dstd::Vector<const Series*> sel;
    auto add = [&](dstd::Span<const Series* const> in, bool refs) {
        for (const Series* c : in)
            if ((gathers_with_base(c) || (refs && c && ref_row_bytes(*c))) &&
                std::find(sel.begin(), sel.end(), c) == sel.end())
                sel.push_back(c);
    };
    add(keys, false);
    add(values, views);
    IndexGroups out;
    dstd::Vector<bool> done(sel.size(), false);
    for (std::size_t i = 0; i < sel.size(); ++i) {
        if (done[i]) continue;
        const dftu_series& h = *sel[i]->handle();
        dstd::Vector<const Series*> group;
        for (std::size_t j = i; j < sel.size(); ++j) {
            const dftu_series& o = *sel[j]->handle();
            if (done[j] || o.data.data() != h.data.data() ||
                o.length != h.length)
                continue;
            done[j] = true;
            group.push_back(sel[j]);
        }
        if (group.size() > 1) out.push_back(std::move(group));
    }
    return out;
}

// Inputs gathered together: rows[i] holds the rows of cols[i].
struct Picked {
    dstd::Vector<const Series*> cols;
    dstd::Vector<Series> rows;

    // The gathered rows of `c`, or null when no group held it.
    const Series* find(const Series* c) const {
        const auto at = std::find(cols.begin(), cols.end(), c);
        return at == cols.end()
                   ? nullptr
                   : &rows[static_cast<std::size_t>(at - cols.begin())];
    }

    // The rows [b, b + len) of an index group, made FLAT.
    dstd::Result<void> take(dstd::Span<const Series* const> group,
                            std::int64_t b, std::int64_t len) {
        dstd::Vector<Series> bases;
        for (const Series* c : group)
            bases.emplace_back(dftu_series_share(c->handle()->child().get()));
        DFTRACER_UTILS_TRY(
            dstd::Vector<Series> got,
            try_take_all(bases,
                         reinterpret_cast<const std::int64_t*>(
                             group.front()->handle()->data.data()) +
                             b,
                         len));
        for (std::size_t g = 0; g < group.size(); ++g) {
            if (got[g].valid() && got[g].encoding() == Encoding::View) {
                got[g].handle()->params = group[g]->handle()->params;
                DFTRACER_UTILS_TRY(got[g], try_materialize(*got[g].handle()));
            }
            cols.push_back(group[g]);
            rows.push_back(std::move(got[g]));
        }
        return {};
    }
};

// The rows `rows` of each column, which rise with no null slot (a partition's
// rows of a morsel), so the gather skips the scan of the row list.
dstd::Result<dstd::Vector<Series>> rows_of(
    dstd::Span<const Series> columns, dstd::Span<const std::int64_t> rows) {
    return try_take_all_ascending(columns, rows.data(),
                                  static_cast<std::int64_t>(rows.size()));
}

bool any_chunked(dstd::Span<const Series* const> cols) {
    return std::any_of(cols.begin(), cols.end(), [](const Series* c) {
        return c != nullptr && c->encoding() == Encoding::Chunked;
    });
}

// How many groups n rows hold, from how often a probe of them saw each one
// (Chao1: the groups seen plus those that singletons suggest).
std::size_t estimate_groups(double seen, double once, double twice,
                            std::int64_t n) {
    return static_cast<std::size_t>(std::min(
        static_cast<double>(n), seen + once * once / (2.0 * (twice + 1))));
}

std::size_t estimate_groups(const AggState& probe, std::int64_t n) {
    double f1 = 0, f2 = 0;
    for (const std::uint64_t c : probe.counts) {
        f1 += c == 1;
        f2 += c == 2;
    }
    return estimate_groups(static_cast<double>(probe.ngroups()), f1, f2, n);
}

// The groups `rows` of the frame are expected to show when it holds `groups`
// in all (uniformly drawn, with a margin).
std::size_t lane_groups(std::size_t groups, std::int64_t rows) {
    const auto all = std::max(static_cast<double>(groups), 1.0);
    const double seen =
        all * (1.0 - std::exp(-static_cast<double>(rows) / all));
    return static_cast<std::size_t>(seen * 1.05) + 16;
}

// The parts (partitions, windows) a parallel route splits its work into. The
// work sets the count (`want`, at least `min_rounds` rounds); the threads only
// round it up to whole rounds, so no thread takes a last part alone. At most
// `most`, rounded down to whole rounds; a `most` below one round wins.
std::size_t work_parts(std::size_t want, std::size_t threads,
                       std::size_t min_rounds, std::size_t most) {
    threads = std::max<std::size_t>(threads, 1);
    if (most < threads) return std::max<std::size_t>(most, 1);
    const std::size_t rounds =
        std::max(min_rounds, (want + threads - 1) / threads);
    return std::min(rounds, most / threads) * threads;
}

// The partitions of a group-by by hash, from its work alone: one per `budget`
// bytes of group state, from `lo` to `hi`.
struct PartitionRule {
    std::size_t budget;
    std::size_t lo;
    std::size_t hi;
};
// The packed driver fills a page a partition on every packer, so the pages
// in flight are the packers times the partitions: past PACKED_PAGES_IN_FLIGHT
// they cost more than smaller tables save.
constexpr PartitionRule PACKED_PARTITIONS{std::size_t{64} << 10, 16, 96};
constexpr std::size_t PACKED_PAGES_IN_FLIGHT = 384;
// The by-key driver gathers a text key's piece of every morsel into a text
// column of its own, which costs more than smaller tables save, so a text key
// takes few, large partitions.
constexpr PartitionRule BY_KEY_TEXT_PARTITIONS{std::size_t{256} << 10, 1, 128};

// The bytes of one group's state in a partition's table: the specs' arrays,
// the group's count, first row, chain link and hash slot, and its keys.
std::size_t group_state_bytes(dstd::Span<const AggSpec> specs,
                              dstd::Span<const Series* const> keys) {
    std::size_t bytes = agg_group_bytes(specs) + GROUP_KEY_BYTES;
    for (const Series* k : keys)
        bytes += byte_text(k->type()) ? KEY_CELL_BYTES : sizeof(std::int64_t);
    return bytes;
}

// The threads only round the rule's count up to whole rounds, `min_rounds` at
// least, and at most `most` (see work_parts).
std::size_t group_partitions(
    std::size_t groups, std::size_t group_bytes, const PartitionRule& rule,
    std::size_t threads, std::size_t min_rounds,
    std::size_t most = std::numeric_limits<std::size_t>::max()) {
    const std::size_t bytes =
        dstd::bits::mul_sat<std::size_t>(groups, group_bytes);
    const std::size_t want = std::clamp(
        bytes / rule.budget + (bytes % rule.budget != 0), rule.lo, rule.hi);
    return work_parts(want, threads, min_rounds, most);
}

// The first error a parallel pass reports; the rest are dropped.
struct FirstError {
    std::mutex mutex;
    dstd::Optional<dstd::Error> error;
    void note(dstd::Result<void>&& r) {
        if (r.has_value()) return;
        const std::lock_guard<std::mutex> lock(mutex);
        if (!error) error = r.error();
    }
};

std::int64_t computed_rows(const AggComputed& c) {
    return c.rows >= 0 ? c.rows : c.inputs.empty() ? 0 : c.inputs[0]->length();
}

}  // namespace

dstd::Result<Computed> compile_computed(const AggComputed* c) {
    Computed out;
    if (c == nullptr) return out;
    out.rows = computed_rows(*c);
    dstd::Vector<Expr> roots;
    for (std::size_t i = 0; i < c->roots.size(); ++i)
        if (c->roots[i].valid()) {
            roots.push_back(c->roots[i]);
            out.slots.push_back(i);
        }
    if (roots.empty()) return out;
    dstd::Result<ExprWindows> w = ExprWindows::compile(roots, c->inputs);
    if (!w) return w.error();
    out.windows.emplace(std::move(*w));
    return out;
}

std::int64_t fold_rows(dstd::Span<const Series* const> keys,
                       dstd::Span<const Series* const> values,
                       const Computed* cw) {
    if (!keys.empty()) return keys[0]->length();
    for (const Series* v : values)
        if (v != nullptr) return v->length();
    return cw != nullptr ? cw->rows : 0;
}

namespace {

// The windows of a group-by with no computed values.
const Computed NO_COMPUTED{};

// Rows [b, e) of the keys and values as flat columns of e - b rows, the
// computed values evaluated for those rows alone.
struct Window {
    dstd::Vector<Series> owned;
    Picked picked;
    dstd::Vector<const Series*> keys;
    dstd::Vector<const Series*> values;
};

dstd::Result<void> load_window(dstd::Span<const Series* const> keys,
                               dstd::Span<const Series* const> values,
                               const Computed& cw, std::int64_t b,
                               std::int64_t e, Window& w,
                               const IndexGroups& groups = {}) {
    // The last window's columns go first, so they hold no room meanwhile.
    w.owned.clear();
    w.picked = {};
    w.keys.clear();
    w.values.clear();
    dstd::Vector<Series> made;
    if (cw.any()) {
        dstd::Result<dstd::Vector<Series>> eval =
            cw.windows->eval_admitted(b, e - b);
        if (!eval) return eval.error();
        made = std::move(*eval);
    }
    for (const dstd::Vector<const Series*>& group : groups) {
        memory::Reservation room;
        if (memory::explicit_hard_cap() != 0) {
            std::size_t need = 0;
            for (const Series* c : group) {
                DFTRACER_UTILS_TRY(const Series s,
                                   try_slice(*c->handle(), b, e - b));
                need = dstd::bits::add_sat(need, window_bytes(*c, s, b, e - b));
            }
            room = memory::detail::current_pool().try_reserve(need);
            if (!room) return window_out_of_memory(need);
        }
        DFTRACER_UTILS_TRY_VOID(w.picked.take(group, b, e - b));
#if DFTRACER_UTILS_TEST_PROBES
        agg_window_probe().shared_takes.fetch_add(1);
#endif
    }
    w.owned.reserve(keys.size() + values.size());
    w.values.assign(values.size(), nullptr);
    for (const Series* k : keys) {
        if (const Series* rows = w.picked.find(k)) {
            w.keys.push_back(rows);
            continue;
        }
        dstd::Result<Series> k_rows = window_slice(*k, b, e - b, true);
        if (!k_rows) return k_rows.error();
        w.owned.push_back(std::move(*k_rows));
        w.keys.push_back(&w.owned.back());
    }
    for (std::size_t j = 0; j < cw.slots.size(); ++j) {
        DFTRACER_UTILS_TRY(Series rows, flat_or_ref(made[j], false));
        w.owned.push_back(std::move(rows));
        w.values[cw.slots[j]] = &w.owned.back();
    }
    for (std::size_t i = 0; i < values.size(); ++i)
        if (w.values[i] == nullptr && values[i] != nullptr) {
            if (const Series* rows = w.picked.find(values[i])) {
                w.values[i] = rows;
                continue;
            }
            dstd::Result<Series> v_rows = window_slice(*values[i], b, e - b);
            if (!v_rows) return v_rows.error();
            w.owned.push_back(std::move(*v_rows));
            w.values[i] = &w.owned.back();
        }
    return {};
}

dstd::Unexpected<dstd::Error> table_out_of_memory(std::size_t bytes) {
    return dstd::Unexpected(
        dstd::Error::from_format<"group by: no memory for {} bytes of group "
                                 "tables">(dstd::Condition::OutOfMemory,
                                           bytes));
}

// Under a hard cap, room for `bytes` of group tables before they grow; with no
// cap, an empty room.
dstd::Result<memory::Reservation> admit_tables(std::size_t bytes) {
    if (memory::explicit_hard_cap() == 0) return memory::Reservation{};
    memory::Reservation room =
        memory::detail::current_pool().try_reserve(bytes);
    if (!room) return table_out_of_memory(bytes);
    return room;
}

// The small blocks a fold by window makes and no window counts: the objects of
// each column and spec.
std::size_t object_bytes(dstd::Span<const Series* const> keys,
                         dstd::Span<const Series* const> values,
                         dstd::Span<const AggSpec> specs) {
    constexpr std::size_t OBJECT_BYTES = std::size_t{4} << 10;
    return (keys.size() + values.size() + specs.size()) * OBJECT_BYTES;
}

// Room to fold a window of `rows` rows into `st`: a table that grows holds its
// old and new arrays at once, and a dictionary key gets a view, a group and a
// null byte for each of its entries.
std::size_t fold_room(const AggState& st, std::int64_t rows, const Window& w) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    constexpr std::size_t ENTRY_BYTES =
        sizeof(dstd::StringView) + sizeof(std::int32_t) + 1;
    std::size_t entries = 0;
    for (const Series* k : w.keys)
        if (k->encoding() == Encoding::Dictionary && k->handle()->child())
            entries += static_cast<std::size_t>(k->handle()->child()->length);
    return add_sat(add_sat(spill::fold_bytes(st, rows, w.keys, w.values, 0, 0),
                           mul_sat(agg_approx_bytes(st), std::size_t{2})),
                   mul_sat(entries, ENTRY_BYTES));
}

// A lane whose windows are admitted one by one: its state, its next row and
// the most rows of a window.
struct AdmittedLane {
    AggStatePtr st;
    std::int64_t row = 0;
    std::int64_t step = AGG_GRAIN;
};

// Folds the rest of a lane, which takes every `lanes`-th chunk. A refused
// window has changed no state: the lane then stops at its row, or with
// `in_turn` halves its window down to one row.
dstd::Result<void> fold_admitted(AdmittedLane& lane,
                                 dstd::Span<const Series* const> keys,
                                 dstd::Span<const Series* const> values,
                                 const IndexGroups& groups, std::int64_t n,
                                 std::int64_t lanes, bool in_turn) {
    using dstd::bits::add_sat;
    Window w;
    while (lane.row < n) {
        const std::int64_t chunk_end =
            std::min(n, (lane.row / AGG_GRAIN + 1) * AGG_GRAIN);
        const std::int64_t e = std::min(chunk_end, lane.row + lane.step);
        const std::int64_t rows = e - lane.row;
        memory::Reservation room;
        dstd::Result<void> ready =
            load_window(keys, values, NO_COMPUTED, lane.row, e, w, groups);
        if (ready) {
            dstd::Result<memory::Reservation> admitted =
                admit_tables(fold_room(*lane.st, rows, w));
            if (admitted)
                room = std::move(*admitted);
            else
                ready = admitted.error();
        }
        if (!ready) {
            if (ready.error().condition() != dstd::Condition::OutOfMemory ||
                (in_turn && rows < 2))
                return ready.error();
#if DFTRACER_UTILS_TEST_PROBES
            (in_turn ? agg_window_probe().halvings
                     : agg_window_probe().stopped_lanes)
                .fetch_add(1);
#endif
            if (!in_turn) return {};
            w = {};
            lane.step = rows / 2;
            continue;
        }
        agg_set_row_base(*lane.st, lane.row);
        if (dstd::Result<void> done =
                agg_accumulate(*lane.st, w.keys, w.values);
            !done)
            return done.error();
        lane.row = e == chunk_end ? e + (lanes - 1) * AGG_GRAIN : e;
    }
    agg_set_row_base(*lane.st, 0);
    return {};
}

// The lanes of group_agg_lanes under a hard cap, with room for their merge:
// all at once, then the lanes a refusal stopped one after the other.
dstd::Result<dstd::Vector<AggStatePtr>> fold_lanes_admitted(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Span<const AggSpec> specs,
    const IndexGroups& groups, std::int64_t n, std::int64_t lanes,
    memory::Reservation& merge_room) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    const auto count = static_cast<std::size_t>(lanes);
    const dstd::Result<memory::Reservation> state_room =
        admit_tables(mul_sat(agg_empty_bytes(specs), count));
    if (!state_room) return state_room.error();
    dstd::Vector<AdmittedLane> work(count);
    for (std::size_t l = 0; l < work.size(); ++l) {
        work[l].st = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
        work[l].row = static_cast<std::int64_t>(l) * AGG_GRAIN;
    }
    const std::size_t threads = std::min(count, parallel_threads());
    if (threads > 1) {
        // A thread's own heap takes a page for each block size it uses.
        constexpr std::size_t THREAD_PAGE_BYTES = std::size_t{2} << 20;
        const dstd::Result<memory::Reservation> side_by_side = admit_tables(
            mul_sat(THREAD_PAGE_BYTES + object_bytes(keys, values, specs),
                    threads));
        FirstError failed;
        if (side_by_side)
            parallel_for(lanes, 1, [&](std::int64_t l0, std::int64_t l1) {
                for (std::int64_t l = l0; l < l1; ++l)
                    failed.note(fold_admitted(work[static_cast<std::size_t>(l)],
                                              keys, values, groups, n, lanes,
                                              false));
            });
        if (failed.error) return *failed.error;
    }
    // A merge holds the tables of the lanes, and grows its own twice over. It
    // is asked after each lane, as the next ones only add to it.
    constexpr std::size_t MERGE_COPIES = 4;
    dstd::Vector<AggStatePtr> out;
    std::size_t bytes = 0;
    for (AdmittedLane& lane : work) {
        merge_room.release();
        if (dstd::Result<void> done =
                fold_admitted(lane, keys, values, groups, n, lanes, true);
            !done)
            return done.error();
        bytes = add_sat(
            bytes, add_sat(mul_sat(agg_approx_bytes(*lane.st), MERGE_COPIES),
                           agg_sketch_growth_bytes(*lane.st)));
        out.push_back(std::move(lane.st));
        if (lanes == 1) break;
        dstd::Result<memory::Reservation> admitted = admit_tables(bytes);
        if (!admitted) return admitted.error();
        merge_room = std::move(*admitted);
    }
    return out;
}
}  // namespace

// With `by_window`, a view that windowed_view takes is not gathered here: each
// window makes its own rows of it FLAT, and a hard cap admits each window.
static dstd::Result<AggStatePtr> group_agg_lanes(
    dstd::Span<const Series* const> in_keys,
    dstd::Span<const Series* const> in_values, dstd::Vector<AggSpec> specs,
    const Computed* cw = nullptr, bool by_window = false) {
    const memory::detail::GrantedScope granted;
    // The accumulator reads FLAT columns and text keys held by reference (a
    // dictionary or views); any other layout is materialized once here.
    dstd::Vector<Series> owned;
    owned.reserve(in_keys.size() + in_values.size());
    auto kept = [by_window](const Series* c, bool key) {
        return c == nullptr || c->encoding() == Encoding::Flat ||
               c->encoding() == Encoding::Chunked || (key && by_ref(*c)) ||
               (by_window && windowed_view(*c));
    };
    // The bound reads each row of a text column, so it runs under a cap only.
    memory::Reservation gather_room;
    if (memory::explicit_hard_cap() != 0) {
        std::size_t need = 0;
        for (const Series* c : in_keys)
            if (!kept(c, true))
                need = dstd::bits::add_sat(need, gather_bytes(*c, true));
        for (const Series* c : in_values)
            if (!kept(c, false))
                need = dstd::bits::add_sat(need, gather_bytes(*c, false));
        if (!by_window)
            need = dstd::bits::add_sat(
                need, decimal_cast_bytes(specs, in_values, true));
        if (need != 0) {
            gather_room = memory::detail::current_pool().try_reserve(need);
            if (!gather_room)
                return dstd::Unexpected(
                    dstd::Error::from_format<"group by: no memory for {} bytes "
                                             "of gathered columns">(
                        dstd::Condition::OutOfMemory, need));
        }
    }
    auto flat = [&](dstd::Span<const Series* const> cols,
                    bool key) -> dstd::Result<dstd::Vector<const Series*>> {
        dstd::Vector<const Series*> out;
        out.reserve(cols.size());
        for (const Series* c : cols) {
            if (kept(c, key)) {
                out.push_back(c);
            } else {
                DFTRACER_UTILS_TRY(Series one,
                                   key ? flat_or_ref(*c, true)
                                       : try_materialize(*c->handle()));
                owned.push_back(std::move(one));
                out.push_back(&owned.back());
            }
        }
        return out;
    };
    DFTRACER_UTILS_TRY(const dstd::Vector<const Series*> keys,
                       flat(in_keys, true));
    DFTRACER_UTILS_TRY(dstd::Vector<const Series*> values,
                       flat(in_values, false));
    // Cast once here, not in each piece the lanes fold; by window, the
    // accumulator casts the window's rows.
    dstd::Vector<Series> as_f64;
    as_f64.reserve(values.size());
    for (std::size_t i = 0; !by_window && i < values.size(); ++i)
        if (values[i] != nullptr &&
            agg_decimal_as_f64(specs, static_cast<std::int32_t>(i),
                               values[i]->type())) {
            DFTRACER_UTILS_TRY(Series wide,
                               try_cast(*values[i], TypeId::Float64));
            as_f64.push_back(std::move(wide));
            values[i] = &as_f64.back();
        }
    gather_room.release();
    // Computed values and chunked columns are folded a window at a time.
    const bool computed = by_window || (cw != nullptr && cw->any()) ||
                          any_chunked(keys) || any_chunked(values);
    const Computed& windows = cw != nullptr ? *cw : NO_COMPUTED;
    const std::int64_t n = fold_rows(keys, values, cw);
    const IndexGroups groups =
        by_window ? index_groups(keys, values, true) : IndexGroups{};
    if (by_window && memory::explicit_hard_cap() != 0) {
        const std::int64_t lanes =
            agg_specs_serial(specs)
                ? 1
                : std::min(LANES, (n + AGG_GRAIN - 1) / AGG_GRAIN);
        memory::Reservation merge_room;
        dstd::Result<dstd::Vector<AggStatePtr>> folded = fold_lanes_admitted(
            keys, values, specs, groups, n, lanes, merge_room);
        if (!folded) return folded.error();
        DFTRACER_UTILS_TRY(AggStatePtr merged,
                           agg_merge_many(std::move(*folded)));
        return agg_in_first_seen_order(std::move(merged));
    }
    // A UDAF that two threads must not feed at once takes this single state.
    if (n <= AGG_GRAIN || agg_specs_serial(specs)) {
        auto st = agg_new(std::move(specs));
        if (!computed) {
            dstd::Result<void> done = agg_accumulate(*st, keys, values, 0, n);
            if (!done) return done.error();
            return st;
        }
        // One chunk of computed values at a time, in row order.
        Window w;
        std::int64_t b = 0;
        do {
            const std::int64_t e = std::min(n, b + AGG_GRAIN);
            if (dstd::Result<void> ok =
                    load_window(keys, values, windows, b, e, w, groups);
                !ok)
                return ok.error();
            agg_set_row_base(*st, b);
            if (dstd::Result<void> done = agg_accumulate(*st, w.keys, w.values);
                !done)
                return done.error();
            b = e;
        } while (b < n);
        agg_set_row_base(*st, 0);
        return st;
    }
    // Fixed lanes, not a partial per thread: lane l folds chunks l, l+LANES,
    // ... in row order and the lanes merge in an order fixed by the frame
    // (agg_merge_many starts from the widest lane), so the association of a
    // float sum is the same on every run and for every thread count.
    // Every lane re-discovers every group, as the per-thread partials did.
    constexpr std::int64_t LANE_PROBE = AGG_GRAIN / 8;
    const std::int64_t chunks = (n + AGG_GRAIN - 1) / AGG_GRAIN;
    const std::int64_t nl = std::min(LANES, chunks);
    dstd::Vector<AggStatePtr> lanes(static_cast<std::size_t>(nl));
    lane_starts.fetch_add(1, std::memory_order_relaxed);
    FirstError failed;
    parallel_for(nl, 1, [&](std::int64_t l0, std::int64_t l1) {
        for (std::int64_t l = l0; l < l1; ++l) {
            AggStatePtr st = agg_new(specs);
            st->rows_hint = AGG_GRAIN;
            std::int64_t lane_rows = 0;
            for (std::int64_t c = l; c < chunks; c += nl)
                lane_rows += std::min(n, (c + 1) * AGG_GRAIN) - c * AGG_GRAIN;
            Window w;
            for (std::int64_t c = l; c < chunks; c += nl) {
                std::int64_t b = c * AGG_GRAIN;
                const std::int64_t e = std::min(n, (c + 1) * AGG_GRAIN);
                // Computed values exist for this chunk's rows alone, which
                // the state then counts from its first row.
                const std::int64_t at = computed ? b : 0;
                if (computed) {
                    dstd::Result<void> ok =
                        load_window(keys, values, windows, b, e, w, groups);
                    if (!ok) {
                        failed.note(std::move(ok));
                        return;
                    }
                    agg_set_row_base(*st, b);
                }
                // The lane's first rows size its tables, so they are
                // allocated once and not regrown (and freed) as the groups
                // come in.
                const bool first = c == l;
                while (b < e) {
                    const std::int64_t pe = first && b == c * AGG_GRAIN
                                                ? std::min(e, b + LANE_PROBE)
                                                : e;
                    dstd::Result<void> done =
                        computed ? agg_accumulate(*st, w.keys, w.values, b - at,
                                                  pe - at)
                                 : agg_accumulate(*st, keys, values, b, pe);
                    if (!done) {
                        failed.note(std::move(done));
                        return;
                    }
                    if (first && b == c * AGG_GRAIN) {
                        const std::size_t all = estimate_groups(*st, n);
                        if (all >= static_cast<std::size_t>(MANY_GROUPS))
                            failed.note(st->reserve_groups(
                                lane_groups(all, lane_rows)));
                    }
                    b = pe;
                }
            }
            agg_set_row_base(*st, 0);
            lanes[static_cast<std::size_t>(l)] = std::move(st);
        }
    });
    if (failed.error) return *failed.error;
    // The merged groups go back into the order the frame first shows them.
    DFTRACER_UTILS_TRY(AggStatePtr merged, agg_merge_many(std::move(lanes)));
    if (!merged) return agg_new(std::move(specs));
    return agg_in_first_seen_order(std::move(merged));
}

dstd::Result<AggStatePtr> group_agg_state(
    dstd::Span<const Series* const> in_keys,
    dstd::Span<const Series* const> in_values, dstd::Vector<AggSpec> specs) {
    return group_agg_lanes(in_keys, in_values, std::move(specs));
}

namespace {

/// Frees the capacity past the size, or keeps it when the copy is refused.
template <class T>
void shrink_if_room(dstd::Vector<T>& v) {
    if (v.capacity() == v.size()) return;
    const memory::detail::BlockAhead copy(v.size() * sizeof(T), alignof(T));
    if (copy.has_room()) dstd::shrink_to_fit(v);
}

dstd::Unexpected<dstd::Error> by_ids_out_of_memory(std::size_t bytes) {
    return dstd::Unexpected(
        dstd::Error::from_format<"group by: no memory for {} bytes of group "
                                 "ids">(dstd::Condition::OutOfMemory, bytes));
}

// Partition results (disjoint groups) joined, the groups back in the order the
// frame first shows them; `first[p]` holds the original first row of each of
// partition p's groups. Nullopt when no partition has a group.
dstd::Result<dstd::Optional<DataFrame>> stitch_in_first_seen_order(
    dstd::Vector<DataFrame>& parts,
    dstd::Vector<dstd::Vector<std::int64_t>>& first, std::size_t drop_keys) {
    // A pass whose caller already has the key columns leaves them out: they
    // are not joined and put in order only to be thrown away.
    if (drop_keys != 0)
        for (DataFrame& d : parts)
            if (d.columns.size() >= drop_keys) {
                d.names.erase(
                    d.names.begin(),
                    d.names.begin() + static_cast<std::ptrdiff_t>(drop_keys));
                d.columns.erase(
                    d.columns.begin(),
                    d.columns.begin() + static_cast<std::ptrdiff_t>(drop_keys));
            }
    dstd::Vector<std::size_t> live;
    dstd::Vector<std::int64_t> first_all;
    for (std::size_t p = 0; p < parts.size(); ++p) {
        if (parts[p].columns.empty()) continue;
        live.push_back(p);
        first_all.insert(first_all.end(), first[p].begin(), first[p].end());
    }
    if (live.empty()) return dstd::nullopt;
    const Series first_col = Series::flat_i64(
        first_all.data(), static_cast<std::int64_t>(first_all.size()));
    first.clear();
    dstd::Vector<std::int64_t>().swap(first_all);
    const Series order = argsort(first_col, false);
    // One column at a time: the partitions' copies of it joined and put in
    // order, then dropped, so what is held beside the result is a column or
    // two and not a second and third copy of the whole output.
    DataFrame out;
    const std::size_t ncols = parts[live[0]].columns.size();
    for (std::size_t c = 0; c < ncols; ++c) {
        dstd::Vector<DataFrame> ones;
        ones.reserve(live.size());
        for (const std::size_t p : live) {
            DataFrame one;
            one.names.push_back(parts[p].names[c]);
            one.columns.push_back(std::move(parts[p].columns[c]));
            ones.push_back(std::move(one));
        }
        dstd::Vector<const DataFrame*> ptrs;
        ptrs.reserve(ones.size());
        for (const DataFrame& one : ones) ptrs.push_back(&one);
        // A text join gives a String view; Large text keeps its type, as
        // the schema says, joined flat.
        const TypeId t = ones.front().columns.front().type();
        DataFrame cat;
        if (t == TypeId::LargeString || t == TypeId::LargeBinary) {
            dstd::Vector<const Series*> cols;
            cols.reserve(ones.size());
            for (const DataFrame& one : ones)
                cols.push_back(&one.columns.front());
            dstd::Result<Series> flat = concat_flat_columns(cols);
            if (!flat) return flat.error();
            cat.names.push_back(ones.front().names.front());
            cat.columns.push_back(std::move(*flat));
        } else {
            auto joined = concat(ptrs, ConcatHow::Vertical);
            if (!joined) return joined.error();
            cat = std::move(*joined);
        }
        ones.clear();
        DataFrame ordered = take(cat, order);
        out.names.push_back(std::move(ordered.names[0]));
        out.columns.push_back(std::move(ordered.columns[0]));
    }
    return out;
}

// The bytes of one cell of a flat numeric column the in-place finalize can
// copy by width; 0 for a type it leaves to the stitch path.
std::size_t scatter_width(TypeId t) {
    switch (t) {
        case TypeId::Int8:
        case TypeId::Uint8:
            return 1;
        case TypeId::Int16:
        case TypeId::Uint16:
            return 2;
        case TypeId::Int32:
        case TypeId::Uint32:
        case TypeId::Float32:
            return 4;
        case TypeId::Int64:
        case TypeId::Uint64:
        case TypeId::Float64:
            return 8;
        default:
            return 0;
    }
}

// A key column the in-place finalize writes from the states: text, or an
// integer that finalize writes as Int64 or Uint64. Other keys (temporal,
// decimal, binary, json) take the stitch path.
enum class KeyKind { None, Str, LargeStr, I64, U64 };

bool is_text_key(KeyKind k) {
    return k == KeyKind::Str || k == KeyKind::LargeStr;
}

KeyKind key_kind(const AggState& st, std::size_t k) {
    if (st.key_is_bytes[k]) {
        const TypeId kt =
            k < st.key_type.size() ? st.key_type[k] : TypeId::String;
        const bool json = k < st.key_json.size() && st.key_json[k];
        if (json) return KeyKind::None;
        if (kt == TypeId::LargeString) return KeyKind::LargeStr;
        return kt == TypeId::String ? KeyKind::Str : KeyKind::None;
    }
    const FieldStatDomain kd =
        k < st.key_domain.size() ? st.key_domain[k] : FieldStatDomain::I64;
    const TypeId kt = k < st.key_type.size() ? st.key_type[k] : TypeId::Int64;
    if (kd == FieldStatDomain::U64) return KeyKind::U64;
    if (kd == FieldStatDomain::I64 &&
        (kt == TypeId::Int8 || kt == TypeId::Int16 || kt == TypeId::Int32 ||
         kt == TypeId::Int64))
        return KeyKind::I64;
    return KeyKind::None;
}

constexpr std::size_t GROUP_BOOK_BYTES = 4 * sizeof(std::int64_t);

// Each piece finishes one group of one spec at a time. Histogram columns
// stay live across pieces, but only simultaneous pieces need scratch. `output`
// has the text of each spec.
dstd::Result<memory::Reservation> admit_finish(
    dstd::Span<const AggStatePtr> states, std::size_t output,
    std::size_t order = 0, std::size_t minimum = 0) {
    if (!memory::explicit_hard_cap()) return memory::Reservation{};
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    std::size_t largest = 0, total = 0;
    for (const auto& part : states) {
        if (!part || !part->ngroups()) continue;
        AggOutputBytes more(*part);
        more.add_all();
        output = add_sat(output, more.unseen());
        largest = std::max(largest, more.scratch());
        total = add_sat(total, more.scratch());
    }
    const auto scratch = std::min(total, mul_sat(largest, parallel_threads()));
    return admit_tables(
        add_sat(order, std::max(minimum, add_sat(output, scratch))));
}

// The partition results written straight into the output. Every partition
// holds disjoint groups, so once all have folded, each group's final row is
// known (its rank by first row); the output columns are allocated once at full
// size and each partition's cells are copied to their rows as it is finalized.
// What is held beside the output is one partition's small columns per thread,
// not every partition's columns at once, and there is no concat or reorder
// copy. The values are the ones finalize writes: a partition's columns come
// from the same code, only their destination differs. Nullopt, with the
// states untouched, for a shape it does not write: a key that is not text
// or a plain integer, a column that is not a flat number, dynamic columns.
dstd::Result<dstd::Optional<DataFrame>> finalize_in_place(
    dstd::Vector<AggStatePtr>& states, dstd::Span<const dstd::String> key_names,
    std::size_t drop_keys) {
    if constexpr (std::endian::native != std::endian::little)
        return dstd::nullopt;  // the validity words are written as words
    if (common::Env::get("DFTRACER_UTILS_GROUPBY_STITCH"))
        return dstd::nullopt;  // a test switch: the stitch path as the oracle

    dstd::Vector<std::size_t> live;   // partitions that hold groups
    dstd::Vector<std::int64_t> base;  // first group index of each live one
    std::int64_t G = 0;
    for (std::size_t p = 0; p < states.size(); ++p) {
        const AggState* st = states[p].get();
        if (st == nullptr || st->ngroups() == 0) continue;
        if (st->has_dyn || st->has_udaf || !agg_first_rows_known(*st))
            return dstd::nullopt;
        live.push_back(p);
        base.push_back(G);
        G += st->ngroups();
    }
    if (live.empty() || G > INT32_MAX) return dstd::nullopt;
    const AggState& s0 = *states[live[0]];
    if (s0.has_sketch)
        for (const auto& spec : s0.specs)
            if (spec.op == AggOp::Hist) return dstd::nullopt;

    // Keys: the same kind in every partition, and a string column's bytes
    // must fit 32-bit offsets.
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    std::size_t text = 0;
    dstd::Vector<KeyKind> kinds;
    if (drop_keys == 0) {
        if (s0.nkeys != key_names.size()) return dstd::nullopt;
        for (std::size_t k = 0; k < s0.nkeys; ++k) {
            const KeyKind kk = key_kind(s0, k);
            if (kk == KeyKind::None) return dstd::nullopt;
            std::uint64_t bytes = 0;
            for (const std::size_t p : live) {
                const AggState& st = *states[p];
                if (st.nkeys != s0.nkeys || key_kind(st, k) != kk)
                    return dstd::nullopt;
                if (is_text_key(kk))
                    for (const dstd::String& v : st.skey_cols[k])
                        bytes += v.size();
            }
            if (bytes > static_cast<std::uint64_t>(INT32_MAX))
                return dstd::nullopt;
            text = add_sat(text, static_cast<std::size_t>(bytes));
            kinds.push_back(kk);
        }
    }

    // The first rows, partition ids, order and two packed sort buffers.
    const bool capped = memory::explicit_hard_cap() != 0;
    const auto groups = static_cast<std::size_t>(G);
    auto sort_room = admit_finish(
        {&states[live[0]], 1}, 0, mul_sat(groups, GROUP_BOOK_BYTES),
        capped ? std::max(mul_sat(FINALIZE_COPIES, agg_approx_bytes(s0)),
                          agg_output_bytes(
                              s0.nspecs(), 0,
                              static_cast<std::size_t>(s0.ngroups()), 0))
               : 0);
    if (!sort_room) return sort_room.error();
    const dstd::Vector<TypeId> key_types(
        s0.key_type.begin(),
        s0.key_type.begin() + static_cast<std::ptrdiff_t>(kinds.size()));
    // The aggregate columns' schema, from the first partition's cells.
    const memory::detail::GrantedScope granted;
    DFTRACER_UTILS_TRY(DataFrame piece0, agg_finalize_values(s0));
    const std::size_t ncols = piece0.columns.size();
    dstd::Vector<std::size_t> width(ncols);
    dstd::Vector<TypeId> ctype(ncols);
    for (std::size_t c = 0; c < ncols; ++c) {
        const dftu_series* h = piece0.columns[c].handle();
        width[c] = scatter_width(h->type);
        if (width[c] == 0 || h->encoding != Encoding::Flat ||
            h->offsets.block() || !h->nested.empty())
            return dstd::nullopt;
        ctype[c] = h->type;
    }

    // Each group's final row: the rank of its first row among all groups.
    dstd::RawBuffer<std::int64_t> first_all;
    DFTRACER_UTILS_TRY_VOID(first_all.try_reserve(groups));
    DFTRACER_UTILS_TRY(Scratch<std::uint16_t> li_of,
                       Scratch<std::uint16_t>::try_make(groups));
    for (std::size_t li = 0; li < live.size(); ++li) {
        const AggState& st = *states[live[li]];
        for (const std::int64_t row : st.group_first_row)
            first_all.push_back(row);
        std::fill_n(li_of.data() + base[li], st.ngroups(),
                    static_cast<std::uint16_t>(li));
    }
    DFTRACER_UTILS_TRY(Scratch<std::int32_t> order,
                       Scratch<std::int32_t>::try_make(groups));
    const std::int64_t last_first =
        first_all.empty()
            ? 0
            : *std::max_element(first_all.begin(), first_all.end());
    if (last_first <= static_cast<std::int64_t>(UINT32_MAX)) {
        // Each group's first row and index in one word, sorted in parallel:
        // first rows are distinct, so the words sort by first row.
        DFTRACER_UTILS_TRY(Scratch<std::uint64_t> packed,
                           Scratch<std::uint64_t>::try_make(groups));
        parallel_for(G, std::int64_t{1} << 16,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t i = b; i < e; ++i)
                             packed[static_cast<std::size_t>(i)] =
                                 (static_cast<std::uint64_t>(
                                      first_all[static_cast<std::size_t>(i)])
                                  << 32) |
                                 static_cast<std::uint64_t>(i);
                     });
        parallel_packed_sort(
            packed.data(), packed.size(),
            [](std::uint64_t a, std::uint64_t b) { return a < b; });
        parallel_for(G, std::int64_t{1} << 16,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t i = b; i < e; ++i)
                             order[static_cast<std::size_t>(i)] =
                                 static_cast<std::int32_t>(
                                     packed[static_cast<std::size_t>(i)] &
                                     0xFFFFFFFFULL);
                     });
    } else {
        std::iota(order.data(), order.data() + groups, 0);
        std::sort(order.data(), order.data() + groups,
                  [&](std::int32_t a, std::int32_t b) {
                      return first_all[static_cast<std::size_t>(a)] <
                             first_all[static_cast<std::size_t>(b)];
                  });
    }
    DFTRACER_UTILS_TRY(Scratch<std::int32_t> rank,
                       Scratch<std::int32_t>::try_make(groups));
    for (std::int64_t i = 0; i < G; ++i)
        rank[static_cast<std::size_t>(order[static_cast<std::size_t>(i)])] =
            static_cast<std::int32_t>(i);
    first_all.release();
    sort_room->release();

    // The fold reserved each partition's cells from a group estimate; give
    // back the rows no group took before the output columns are allocated.
    parallel_for(
        static_cast<std::int64_t>(live.size()), 1,
        [&](std::int64_t l0, std::int64_t l1) {
            for (std::int64_t li = l0; li < l1; ++li) {
                AggState& st = *states[live[li]];
                memory::Reservation copy;
                if (capped) {
                    const auto bytes =
                        std::max(st.light.size() * sizeof(std::uint64_t),
                                 st.fstats.size() * sizeof(FieldStat));
                    copy = memory::detail::current_pool().try_reserve(bytes);
                    if (!copy) continue;
                }
                shrink_if_room(st.light);
                shrink_if_room(st.fstats);
            }
        });

    // The heap now counts the order and the first piece. Ask for the keys,
    // values and validity of the result and the pieces still to be made.
    const auto words = static_cast<std::size_t>((G + 63) / 64);
    // Without a key column the two copies leave no room for the
    // temporary values that are copied into each piece.
    const auto extra = drop_keys ? sizeof(double) : 0;
    const std::size_t need = add_sat(
        text, add_sat(agg_output_bytes(ncols, kinds.size(), groups + words, 0),
                      mul_sat(groups + words, extra)));
    const auto output_room = admit_finish(
        dstd::Span<const AggStatePtr>(states).subspan(live[0] + 1), need);
    if (!output_room) return output_room.error();

    DataFrame out;
    // A validity bitmap for output rows, all valid, with `clear` marking nulls.
    const auto validity_bytes = static_cast<std::size_t>((G + 7) / 8);
    // Key columns, from the states, in output order.
    for (std::size_t k = 0; k < kinds.size(); ++k) {
        auto* h = new dftu_series();
        Series col{h};
        h->length = G;
        std::uint8_t* null_row = nullptr;
        std::int64_t nulls = 0;
        auto resolve = [&](std::int64_t i, const AggState*& st,
                           std::int64_t& g) {
            const std::int32_t idx = order[static_cast<std::size_t>(i)];
            const std::size_t li = li_of[static_cast<std::size_t>(idx)];
            st = states[live[li]].get();
            g = idx - base[li];
        };
        if (is_text_key(kinds[k])) {
            h->type = TypeId::String;
            h->offsets = try_new_buffer((groups + 1) * sizeof(std::int32_t));
            if (!h->offsets.block()) return table_out_of_memory(need);
            auto* off = reinterpret_cast<std::int32_t*>(writable(h->offsets));
            std::int64_t total = 0;
            off[0] = 0;
            for (std::int64_t i = 0; i < G; ++i) {
                const AggState* st;
                std::int64_t g;
                resolve(i, st, g);
                total += static_cast<std::int64_t>(
                    st->skey_cols[k][static_cast<std::size_t>(g)].size());
                Series::check_string_bytes(static_cast<std::size_t>(total));
                off[i + 1] = static_cast<std::int32_t>(total);
            }
            h->data = try_new_buffer(static_cast<std::size_t>(total));
            if (!h->data.block()) return table_out_of_memory(need);
            std::uint8_t* bytes = writable(h->data);
            parallel_for(G, 1 << 14, [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t i = b; i < e; ++i) {
                    const AggState* st;
                    std::int64_t g;
                    resolve(i, st, g);
                    const dstd::String& v =
                        st->skey_cols[k][static_cast<std::size_t>(g)];
                    if (!v.empty())
                        std::memcpy(bytes + off[i], v.data(), v.size());
                }
            });
        } else {
            h->type = kinds[k] == KeyKind::U64 ? TypeId::Uint64 : TypeId::Int64;
            h->data = try_new_buffer(groups * 8);
            if (!h->data.block()) return table_out_of_memory(need);
            auto* dst = reinterpret_cast<std::int64_t*>(writable(h->data));
            parallel_for(G, 1 << 14, [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t i = b; i < e; ++i) {
                    const AggState* st;
                    std::int64_t g;
                    resolve(i, st, g);
                    dst[i] = st->ikey_cols[k][static_cast<std::size_t>(g)];
                }
            });
        }
        // Null key groups, as finalize marks them.
        for (std::int64_t i = 0; i < G; ++i) {
            const AggState* st;
            std::int64_t g;
            resolve(i, st, g);
            if (st->nkey_cols[k][static_cast<std::size_t>(g)] == 0) continue;
            if (!null_row) {
                h->validity = try_new_buffer(validity_bytes);
                if (!h->validity.block()) return table_out_of_memory(need);
                null_row = writable(h->validity);
                std::memset(null_row, 0xFF, validity_bytes);
            }
            null_row[static_cast<std::size_t>(i >> 3)] &=
                static_cast<std::uint8_t>(~(1u << (i & 7)));
            ++nulls;
        }
        h->null_count = nulls;
        out.names.push_back(dstd::SharedString{key_names[k]});
        if (kinds[k] == KeyKind::LargeStr) {
            DFTRACER_UTILS_TRY(col, try_cast(col, TypeId::LargeString));
        }
        out.columns.push_back(std::move(col));
    }

    // Aggregate columns: allocated once, filled partition by partition.
    dstd::Vector<dftu_series*> handle(ncols);
    dstd::Vector<std::uint8_t*> dst(ncols);
    dstd::Vector<std::atomic<std::uint64_t*>> vbits(ncols);
    dstd::Vector<std::mutex> vmu(ncols);
    dstd::Vector<std::atomic<std::int64_t>> nulls_of(ncols);
    for (std::size_t c = 0; c < ncols; ++c) {
        auto* h = new dftu_series();
        Series col{h};
        h->type = ctype[c];
        h->length = G;
        h->data = try_new_buffer(groups * width[c]);
        if (!h->data.block()) return table_out_of_memory(need);
        handle[c] = h;
        dst[c] = writable(h->data);
        vbits[c].store(nullptr);
        nulls_of[c].store(0);
        out.names.push_back(piece0.names[c]);
        out.columns.push_back(std::move(col));
    }
    TaskRefusals refusals;
    auto validity_of = [&](std::size_t c) {
        std::uint64_t* b = vbits[c].load(std::memory_order_acquire);
        if (b != nullptr) return b;
        const std::lock_guard<std::mutex> lock(vmu[c]);
        b = vbits[c].load(std::memory_order_relaxed);
        if (b == nullptr) {
            handle[c]->validity = try_new_buffer(words * 8);
            if (!handle[c]->validity.block()) {
                refusals.keep(table_out_of_memory(need).error());
                return b;
            }
            std::memset(writable(handle[c]->validity), 0xFF, words * 8);
            b = reinterpret_cast<std::uint64_t*>(writable(handle[c]->validity));
            vbits[c].store(b, std::memory_order_release);
        }
        return b;
    };
    auto scatter = [&](std::size_t li, DataFrame& piece) {
        const std::int64_t at = base[li];
        const std::int64_t ng = states[live[li]]->ngroups();
        if (piece.columns.size() != ncols)
            dstd::fatal("group_by: partition columns differ");
        for (std::size_t c = 0; c < ncols; ++c) {
            const dftu_series* ph = piece.columns[c].handle();
            if (ph->type != ctype[c] || ph->length != ng ||
                ph->encoding != Encoding::Flat || ph->offsets.block())
                dstd::fatal("group_by: partition columns differ");
            const std::size_t w = width[c];
            const std::uint8_t* src =
                ph->data.block() ? ph->data.data() : nullptr;
            std::uint8_t* out_c = dst[c];
            if (w == 8) {
                for (std::int64_t g = 0; g < ng; ++g)
                    std::memcpy(
                        out_c + static_cast<std::size_t>(
                                    rank[static_cast<std::size_t>(at + g)]) *
                                    8,
                        src + static_cast<std::size_t>(g) * 8, 8);
            } else {
                for (std::int64_t g = 0; g < ng; ++g)
                    std::memcpy(
                        out_c + static_cast<std::size_t>(
                                    rank[static_cast<std::size_t>(at + g)]) *
                                    w,
                        src + static_cast<std::size_t>(g) * w, w);
            }
            if (!ph->validity.block()) continue;
            std::uint64_t* bits = validity_of(c);
            if (!bits) return;
            const std::uint8_t* pv = ph->validity.data();
            std::int64_t nulls = 0;
            for (std::int64_t g = 0; g < ng; ++g) {
                if ((pv[g >> 3] >> (g & 7)) & 1) continue;
                const auto r = static_cast<std::uint64_t>(
                    rank[static_cast<std::size_t>(at + g)]);
                // The builtin, not std::atomic_ref: Apple's libc++ of the
                // wheel toolchain does not have it.
                __atomic_fetch_and(&bits[r >> 6],
                                   ~(std::uint64_t{1} << (r & 63)),
                                   __ATOMIC_RELAXED);
                ++nulls;
            }
            nulls_of[c].fetch_add(nulls, std::memory_order_relaxed);
        }
    };
    scatter(0, piece0);
    DFTRACER_UTILS_TRY_VOID(refusals.result());
    piece0 = DataFrame{};
    states[live[0]].reset();  // frees the settled moments
    parallel_for(static_cast<std::int64_t>(live.size()), 1,
                 [&](std::int64_t l0, std::int64_t l1) {
                     for (std::int64_t li = l0; li < l1; ++li) {
                         if (li == 0) continue;
                         if (refusals.is_set()) return;
                         const memory::detail::GrantedScope in_room;
                         dstd::Result<DataFrame> piece =
                             agg_finalize_values(*states[live[li]]);
                         if (!piece) return refusals.keep(piece.error());
                         scatter(static_cast<std::size_t>(li), *piece);
                         states[live[li]].reset();
                     }
                 });
    DFTRACER_UTILS_TRY_VOID(refusals.result());
    for (std::size_t c = 0; c < ncols; ++c) {
        const std::int64_t nulls = nulls_of[c].load();
        if (nulls == 0)
            handle[c]->validity = {};  // a bitmap with no null in it
        handle[c]->null_count = nulls;
    }
    in_place_finalizes.fetch_add(1, std::memory_order_relaxed);
    DFTRACER_UTILS_TRY_VOID(narrow_group_keys(key_types, out));
    return out;
}

// Aggregates whose bits do not depend on the order rows reach a group: count,
// min, max and an integer sum or mean. The packed driver's pages arrive in no
// fixed order, so it takes only these; a float sum or mean goes to a driver
// whose bits are the same on every run.
bool order_free(dstd::Span<const AggSpec> specs,
                dstd::Span<const Series* const> values) {
    for (const AggSpec& sp : specs) {
        switch (sp.op) {
            case AggOp::Count:
            case AggOp::CountValid:
            case AggOp::Min:
            case AggOp::Max:
                break;
            // An integer mean is its exact sum over its count.
            case AggOp::Sum:
            case AggOp::Mean:
                if (sp.value_col < 0) return false;
                switch (
                    values[static_cast<std::size_t>(sp.value_col)]->type()) {
                    case TypeId::Int8:
                    case TypeId::Int16:
                    case TypeId::Int32:
                    case TypeId::Int64:
                    case TypeId::Uint8:
                    case TypeId::Uint16:
                    case TypeId::Uint32:
                    case TypeId::Uint64:
                        break;
                    default:
                        return false;
                }
                break;
            default:
                return false;
        }
    }
    return true;
}

// Whether the by-key driver can take these keys and aggregates: keys whose
// equality is the equality of their bytes, and no state that depends on the
// order of rows (a tie, a bounded counter), which would change with the order
// the morsels reach a partition.
bool by_key_eligible(dstd::Span<const Series* const> in_keys,
                     dstd::Span<const AggSpec> specs) {
    for (const Series* c : in_keys) {
        switch (c->type()) {
            case TypeId::String:
            case TypeId::LargeString:
            case TypeId::Int8:
            case TypeId::Int16:
            case TypeId::Int32:
            case TypeId::Int64:
            case TypeId::Uint8:
            case TypeId::Uint16:
            case TypeId::Uint32:
            case TypeId::Uint64:
                break;
            default:
                return false;
        }
    }
    AggStatePtr probe =
        agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    return !(probe->has_arg || probe->has_apos || probe->has_lst ||
             probe->has_ss);
}

// Aggregates whose state per group is a few words.
bool small_state_op(AggOp op) {
    switch (op) {
        case AggOp::Count:
        case AggOp::CountValid:
        case AggOp::Sum:
        case AggOp::Mean:
        case AggOp::Min:
        case AggOp::Max:
            return true;
        default:
            return false;
    }
}

// What a probe of the keys' first `rows` rows saw: the groups, how many of
// them showed once and twice, and the rows of the largest. A group-by that
// folds the same keys in batches probes them once.
struct KeyProbe {
    std::int64_t rows = 0;
    std::size_t seen = 0;
    double once = 0;
    double twice = 0;
    std::uint64_t top = 0;
};

// The hash of a null key cell.
constexpr std::uint64_t NULL_KEY = dftracer::utils::dstd::hash::GOLDEN_RATIO;

std::size_t text_key_bytes(dstd::Span<const Series* const> keys,
                           const spill::RowSpan& of = {});

// The groups the first `rows` rows of flat keys show, counted from the keys'
// hashes in a table of the hashes: no state, and no value read.
dstd::Result<KeyProbe> hash_probe(dstd::Span<const KeyView> views,
                                  dstd::Span<const std::uint8_t> nullable,
                                  std::int64_t rows) {
    KeyProbe out;
    out.rows = rows;
    const std::size_t cap = std::bit_ceil(static_cast<std::size_t>(rows) * 2);
    const unsigned shift = 64U - static_cast<unsigned>(std::countr_zero(cap));
    DFTRACER_UTILS_TRY(Scratch<std::uint64_t> slot,
                       Scratch<std::uint64_t>::try_make(cap, 0));
    DFTRACER_UTILS_TRY(Scratch<std::uint32_t> times,
                       Scratch<std::uint32_t>::try_make(cap, 0));
    for (std::int64_t i = 0; i < rows; ++i) {
        std::uint64_t h = 0;
        for (std::size_t j = 0; j < views.size(); ++j) {
            const std::uint64_t v = nullable[j] && views[j].is_null(i)
                                        ? NULL_KEY
                                        : views[j].hash(i);
            h = dftracer::utils::dstd::hash::splitmix64(h ^ v);
        }
        h |= 1;
        std::size_t at = static_cast<std::size_t>(h >> shift);
        while (slot[at] != 0 && slot[at] != h) at = (at + 1) & (cap - 1);
        if (slot[at] == 0) {
            slot[at] = h;
            ++out.seen;
        }
        ++times[at];
    }
    for (const std::uint32_t c : times) {
        out.once += c == 1;
        out.twice += c == 2;
        out.top = std::max<std::uint64_t>(out.top, c);
    }
    return out;
}

// A key the hash reads in place: a flat column, or text held as views.
bool hashes_in_place(const Series& c) {
    return c.encoding() == Encoding::Flat ||
           (c.encoding() == Encoding::View && byte_text(c.type()));
}

// What a probe of the keys' first `rows` rows holds: at most four slots a
// row (a hash and a count each), and a flat copy of those rows of each key
// the hash cannot read in place.
dstd::Result<std::size_t> probe_bytes(dstd::Span<const Series* const> keys,
                                      std::int64_t rows) {
    constexpr std::size_t HASH_ROW_BYTES =
        4 * (sizeof(std::uint64_t) + sizeof(std::uint32_t));
    std::size_t bytes = static_cast<std::size_t>(rows) * HASH_ROW_BYTES;
    for (const Series* k : keys) {
        if (hashes_in_place(*k)) continue;
        DFTRACER_UTILS_TRY(const Series s, try_slice(*k->handle(), 0, rows));
        bytes = dstd::bits::add_sat(bytes, window_bytes(*k, s, 0, rows));
    }
    return bytes;
}

// The groups the first `rows` rows of the keys show, from the keys alone:
// their hashes, with no state and no value read. Nullopt for a key of a type
// no group takes, which the driver that runs next reports. Under a hard cap
// the probe is admitted before it runs.
dstd::Result<dstd::Optional<KeyProbe>> probe_keys(
    dstd::Span<const Series* const> keys, std::int64_t rows) {
    for (const Series* c : keys)
        if (!is_orderable_type(c->type())) return dstd::Optional<KeyProbe>();
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        DFTRACER_UTILS_TRY(const std::size_t need, probe_bytes(keys, rows));
        room = memory::detail::current_pool().try_reserve(need);
        if (!room) return by_ids_out_of_memory(need);
    }
    const memory::detail::GrantedScope granted;
    dstd::Vector<Series> owned;
    owned.reserve(keys.size());
    dstd::Vector<KeyView> views;
    views.reserve(keys.size());
    dstd::Vector<std::uint8_t> nullable;
    for (const Series* c : keys) {
        if (!hashes_in_place(*c)) {
            DFTRACER_UTILS_TRY(const Series s,
                               try_slice(*c->handle(), 0, rows));
            DFTRACER_UTILS_TRY(Series flat, window_rows(*c, s, 0, rows));
            owned.push_back(std::move(flat));
            c = &owned.back();
        }
        views.emplace_back(*c);
        nullable.push_back(c->null_count() > 0 ? 1 : 0);
    }
    DFTRACER_UTILS_TRY(const KeyProbe seen, hash_probe(views, nullable, rows));
    return dstd::Optional<KeyProbe>(seen);
}

// Whether the specs take the layout of the columns: a state of them folds
// zero rows of each, or the first row when values are computed, as a window
// of no rows is evaluated with no admission. A rejected layout is reported by
// the driver that runs next. Under a hard cap the state is admitted first.
dstd::Result<bool> layout_ok(dstd::Span<const Series* const> keys,
                             dstd::Span<const Series* const> values,
                             const Computed& cw,
                             dstd::Span<const AggSpec> specs) {
    const std::int64_t rows = cw.any() ? 1 : 0;
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        const std::size_t need =
            agg_empty_bytes(specs) +
            static_cast<std::size_t>(rows) * agg_group_bytes(specs);
        room = memory::detail::current_pool().try_reserve(need);
        if (!room) return by_ids_out_of_memory(need);
    }
    Window w;
    if (dstd::Result<void> loaded = load_window(keys, values, cw, 0, rows, w);
        !loaded)
        return loaded.error();
    AggStatePtr st = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    return agg_accumulate(*st, w.keys, w.values).has_value();
}

// A group in a table: the specs' arrays, its count, first row, chain link and
// hash slot and a key cell a key, as the arrays hold them while they grow,
// and a growing sketch's store at its full size, which moves, not copies.
std::size_t table_group_bytes(dstd::Span<const AggSpec> specs, std::size_t keys,
                              dstd::Span<const Series* const> values) {
    return dstd::bits::add_sat(
        AGG_GROWTH_COPIES *
            (agg_group_bytes(specs) + GROUP_KEY_BYTES + KEY_CELL_BYTES * keys),
        agg_full_sketch_bytes(specs, values));
}

// The pages a packed run holds at once: a partial page a partition on each
// packer, and the full pages queued for the partitions, at most as many.
std::size_t packed_page_bytes(std::size_t packers, std::size_t partitions) {
    constexpr std::size_t PAGE_BYTES =
        AggPages::PAGE_WORDS * sizeof(std::uint64_t);
    return dstd::bits::mul_sat(dstd::bits::mul_sat(packers, partitions),
                               2 * PAGE_BYTES);
}

// The by-key driver's window: its row numbers, partitions and hashes, and the
// computed values of its rows.
std::size_t window_room(std::size_t rows, std::size_t made_cols) {
    constexpr std::size_t WINDOW_ROW_BYTES = 16;
    return dstd::bits::mul_sat(rows,
                               WINDOW_ROW_BYTES + sizeof(double) * made_cols);
}

// The room a group-by admits under a hard cap, by part. fold() builds it once
// a call; each route admits the sum of the parts it holds through by_key(),
// packed() or lanes(), so a part has one formula and is counted once.
struct RoomPlan {
    std::size_t rows = 0;
    std::size_t keys = 0;
    // The product of the keys' values where one look shows them, else the
    // largest size_t.
    std::size_t groups_most = std::numeric_limits<std::size_t>::max();
    std::size_t table_group = 0;
    std::size_t spec_count = 0;
    // A fresh state's own bytes, with the table of each UDAF spec.
    std::size_t state = 0;
    std::size_t key_text = 0;
    std::size_t kept = 0;
    // The values of exact quantiles and the points of intervals, as their
    // arrays grow and the lanes merge. No output has them.
    std::size_t items = 0;

    // The heap already counts the tables when the result is made.
    std::size_t output(std::size_t count) const {
        using dstd::bits::add_sat;
        using dstd::bits::mul_sat;
        return agg_output_bytes(spec_count, keys, count,
                                add_sat(key_text, kept));
    }

    // The groups a route holds: a group a row unless the keys bound them, as
    // a late burst of keys can pass a probe's estimate.
    std::size_t groups() const { return std::min(rows, groups_most); }

    // `tables` groups in the tables of `states` states and the output of
    // `out` groups, with the text they copy.
    std::size_t held(std::size_t tables, std::size_t states,
                     std::size_t out) const {
        using dstd::bits::add_sat;
        using dstd::bits::mul_sat;
        // The fold keeps one copy of each value and up to one and a half
        // copies of the key text while the lanes merge.
        const auto text = add_sat(kept, add_sat(key_text, key_text / 2));
        return add_sat(
            add_sat(mul_sat(tables, table_group), mul_sat(states, state)),
            add_sat(add_sat(output(out), text), items));
    }

    std::size_t by_key(std::size_t groups_seen, std::size_t partitions,
                       std::size_t window) const {
        const std::size_t g = std::max(groups_seen, groups());
        return dstd::bits::add_sat(held(g, partitions, g), window);
    }

    // The partitions' states and the one that reads the layout.
    std::size_t packed(std::size_t partitions, std::size_t packers) const {
        return dstd::bits::add_sat(held(groups(), partitions + 1, groups()),
                                   packed_page_bytes(packers, partitions));
    }

    // Each lane holds every group it sees, at most a group a row, in a table
    // of at least LANE_TABLE_CELLS cells, and the merge keeps a row id a row.
    std::size_t lanes() const {
        using dstd::bits::add_sat;
        using dstd::bits::mul_sat;
        constexpr std::size_t LANE_TABLE_CELLS = std::size_t{1} << 16;
        constexpr std::size_t LANE_TABLE_ROWS_PER_CELL = 16;
        constexpr std::size_t LANE_CELL_BYTES = 40;
        constexpr std::size_t ROW_ID_BYTES = 8;
        const std::size_t lanes =
            std::min<std::size_t>(LANES, (rows + AGG_GRAIN - 1) / AGG_GRAIN);
        const std::size_t lane_groups =
            std::min(rows, mul_sat(groups_most, lanes));
        const std::size_t cells =
            std::min(rows, std::max({lane_groups, LANE_TABLE_CELLS,
                                     rows / LANE_TABLE_ROWS_PER_CELL}));
        return add_sat(add_sat(held(lane_groups, lanes + 1, groups()),
                               mul_sat(cells, LANE_CELL_BYTES)),
                       mul_sat(rows, ROW_ID_BYTES));
    }

    // This plan for `specs` over `values`: the parts of the keys stay.
    dstd::Result<RoomPlan> with_specs(dstd::Span<const AggSpec> specs,
                                      dstd::Span<const Series* const> values,
                                      const AggComputed* computed) const;
};

// Under a hard cap, `bytes` admitted before what they count is made; with no
// cap, an empty room.
dstd::Result<memory::Reservation> admit(std::size_t bytes) {
    if (memory::explicit_hard_cap() == 0) return memory::Reservation{};
    memory::Reservation room =
        memory::detail::current_pool().try_reserve(bytes);
    if (!room) return by_ids_out_of_memory(bytes);
    return room;
}

dstd::Result<dstd::Optional<DataFrame>> finalize_partitions(
    dstd::Vector<AggStatePtr>& states, dstd::Span<const dstd::String> key_names,
    std::size_t drop_keys, const RoomPlan* plan) {
    auto out = finalize_in_place(states, key_names, drop_keys);
    if (!out || *out) return out;
    std::size_t groups = 0;
    for (const auto& st : states) {
        if (!st->inited || st->ngroups() == 0) continue;
        if (!agg_first_rows_known(*st)) return dstd::nullopt;
        groups += static_cast<std::size_t>(st->ngroups());
    }
    // First rows, two packed sort arrays and bucket indices.
    constexpr std::size_t STITCH_BYTES = 6 * sizeof(std::int64_t);
    const auto room = admit_finish(states, plan ? plan->output(groups) : 0,
                                   dstd::bits::mul_sat(groups, STITCH_BYTES));
    if (!room) return room.error();
    FirstError failed;
    dstd::Vector<DataFrame> parts(states.size());
    dstd::Vector<dstd::Vector<std::int64_t>> first(states.size());
    parallel_for(
        static_cast<std::int64_t>(states.size()), 1,
        [&](std::int64_t p0, std::int64_t p1) {
            for (std::int64_t p = p0; p < p1; ++p) {
                const auto pi = static_cast<std::size_t>(p);
                AggState& st = *states[pi];
                if (!st.inited || st.ngroups() == 0) continue;
                const memory::detail::GrantedScope granted;
                first[pi].swap(st.group_first_row);
                failed.note(
                    agg_finalize(st, key_names).transform([&](DataFrame part) {
                        parts[pi] = std::move(part);
                    }));
                states[pi].reset();  // frees the settled moments
            }
        });
    if (failed.error) return *failed.error;
    return stitch_in_first_seen_order(parts, first, drop_keys);
}

// Many groups on a string key: packers scatter rows by hash into a page per
// partition and queue full pages for the partition's holder to fold. A packer
// holds a page a partition and as many wait queued. The groups keep first-seen
// order. Nullopt when it does not pack, the groups are few or no room admits.
dstd::Result<dstd::Optional<DataFrame>> group_agg_partitioned(
    dstd::Span<const Series* const> in_keys,
    dstd::Span<const Series* const> in_values, dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::String> key_names, std::size_t drop_keys,
    const RoomPlan* plan) {
    const std::int64_t n = in_keys.empty() ? 0 : in_keys[0]->length();
    if (n <= 16 * AGG_GRAIN) return dstd::nullopt;
    if (!order_free(specs, in_values)) return dstd::nullopt;
    // It packs rows of whole columns; chunked ones go to the windowed drivers.
    if (any_chunked(in_keys) || any_chunked(in_values)) return dstd::nullopt;
    if (std::none_of(in_keys.begin(), in_keys.end(), [](const Series* c) {
            switch (c->type()) {
                case TypeId::String:
                case TypeId::Binary:
                case TypeId::LargeString:
                case TypeId::LargeBinary:
                    return true;
                default:
                    return false;
            }
        }))
        return dstd::nullopt;
    dstd::Vector<Series> owned;
    owned.reserve(in_keys.size() + in_values.size());
    DFTRACER_UTILS_TRY(const dstd::Vector<const Series*> keys,
                       held_inputs(in_keys, true, owned));
    DFTRACER_UTILS_TRY(const dstd::Vector<const Series*> values,
                       held_inputs(in_values, false, owned));
    // A state of the specs over zero rows reads the layout the pages take. A
    // rejected layout is reported by the plain driver, which runs next.
    auto layout_room = admit(agg_empty_bytes(specs));
    if (!layout_room) return dstd::nullopt;
    AggPacked shape;
    AggStatePtr layout =
        agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    // Integer keys have the direct table, which the scatter cannot beat.
    if (!agg_pack_shape(*layout, keys, values, shape) || !shape.strings)
        return dstd::nullopt;
    layout_room->release();
    const dstd::Result<dstd::Optional<KeyProbe>> probed =
        probe_keys(keys, AGG_GRAIN / 4);
    if (!probed || !*probed ||
        (*probed)->seen < static_cast<std::size_t>(MANY_GROUPS))
        return dstd::nullopt;
    const KeyProbe& seen = **probed;
    // Each packer holds a page a partition, so the partitions are at most
    // PACKED_PAGES_IN_FLIGHT over the packers.
    const std::size_t packers = std::max<std::size_t>(1, parallel_threads());
    const std::size_t threads = std::max<std::size_t>(2, packers);
    const std::size_t PARTITIONS = group_partitions(
        estimate_groups(static_cast<double>(seen.seen), seen.once, seen.twice,
                        n),
        group_state_bytes(specs, keys), PACKED_PARTITIONS, threads, 1,
        std::max<std::size_t>(1, PACKED_PAGES_IN_FLIGHT / packers));
    // A packed row holds text of up to SHORT_TEXT_BYTES, a view's too. The
    // lengths are read before any row is packed, so a long value late in the
    // column refuses here and not after the rows before it were packed and
    // dropped. A dictionary's values are read in place of its rows.
    for (const Series* k : keys) {
        if (!byte_text(k->type())) continue;
        const dftu_series& h = *k->handle();
        const dftu_series* text =
            h.encoding == Encoding::Dictionary ? h.child().get() : &h;
        if (text == nullptr ||
            !all_short_text(*text, text->length, SHORT_TEXT_BYTES))
            return dstd::nullopt;
    }
    memory::Reservation room;
    if (plan != nullptr) {
        dstd::Result<memory::Reservation> admitted =
            admit(plan->packed(PARTITIONS, packers));
        if (!admitted) return dstd::nullopt;
        room = std::move(*admitted);
    }
    packed_pages.store(packers * PARTITIONS, std::memory_order_relaxed);
    packed_runs.fetch_add(1, std::memory_order_relaxed);

    // No barriers: a packer packs its chunks into a page per partition and,
    // when a page fills, queues it on the partition and drains that queue
    // into the partition's state if no one else holds it (else the holder
    // will). `queued` counts the pages queued or being folded.
    struct Partition {
        std::atomic<bool> held{false};  // the state's owner
        dstd::ConcurrentQueue<dstd::UniquePtr<std::uint64_t[]>> queue;
        AggStatePtr state;
    };
    dstd::Vector<Partition> partitions(PARTITIONS);
    for (Partition& part : partitions)
        part.state = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    const std::size_t per_page = AggPages::PAGE_WORDS / shape.stride;
    std::atomic<std::size_t> queued{0};
    FirstError failed;
    auto drain = [&](std::size_t p) {
        const memory::detail::GrantedScope granted;
        Partition& part = partitions[p];
        if (part.held.exchange(true, std::memory_order_acquire)) return;
        for (;;) {
            AggPages view;
            view.open(shape.stride);
            view.pages.resize(64);
            const std::size_t got =
                part.queue.try_dequeue_bulk(view.pages.begin(), 64);
            if (got == 0) break;
            view.pages.resize(got);
            view.count = got * per_page;
            failed.note(
                agg_accumulate_packed(*part.state, keys, values, shape, view));
            view.pages.clear();
            queued.fetch_sub(got, std::memory_order_relaxed);
        }
        part.held.store(false, std::memory_order_release);
    };
    using Pages = dstd::Vector<AggPages>;
    const std::int64_t chunks = (n + AGG_GRAIN - 1) / AGG_GRAIN;
    const std::size_t queued_most = packers * PARTITIONS;
    std::atomic<std::int64_t> next{0};
    std::atomic<bool> packed{true};
    dstd::Vector<dstd::UniquePtr<Pages>> pool(packers);
    parallel_for(static_cast<std::int64_t>(packers), 1,
                 [&](std::int64_t a0, std::int64_t a1) {
                     for (std::int64_t a = a0; a < a1; ++a) {
                         dstd::UniquePtr<Pages>& own =
                             pool[static_cast<std::size_t>(a)];
                         own = dstd::make_unique<Pages>(PARTITIONS);
                         Pages& pages = *own;
                         auto full = [&](std::size_t p) {
                             for (auto& page : pages[p].release()) {
                                 partitions[p].queue.enqueue(std::move(page));
                                 queued.fetch_add(1, std::memory_order_relaxed);
                             }
                             drain(p);
                             // Past the bound, this packer folds what it can
                             // hold and waits for the holders before it packs
                             // on.
                             while (queued.load(std::memory_order_relaxed) >
                                    queued_most) {
                                 for (std::size_t q = 0; q < PARTITIONS; ++q)
                                     drain(q);
                                 if (queued.load(std::memory_order_relaxed) >
                                     queued_most)
                                     std::this_thread::yield();
                             }
                         };
                         for (;;) {
                             if (!packed.load(std::memory_order_relaxed))
                                 return;
                             const std::int64_t c =
                                 next.fetch_add(1, std::memory_order_relaxed);
                             if (c >= chunks) break;
                             const std::int64_t b = c * AGG_GRAIN;
                             if (!agg_pack(*layout, keys, values, b,
                                           std::min(n, b + AGG_GRAIN), shape,
                                           pages, full)) {
                                 packed.store(false, std::memory_order_relaxed);
                                 return;
                             }
                         }
                     }
                 });
    if (!packed.load()) return dstd::nullopt;
    // The partial pages and whatever is still queued, one partition per
    // task, no holder to wait for.
    dstd::Vector<AggStatePtr> states(PARTITIONS);
    parallel_for(
        static_cast<std::int64_t>(PARTITIONS), 1,
        [&](std::int64_t p0, std::int64_t p1) {
            for (std::int64_t p = p0; p < p1; ++p) {
                const auto pi = static_cast<std::size_t>(p);
                drain(pi);
                for (const dstd::UniquePtr<Pages>& pages : pool) {
                    if (!pages) continue;
                    AggPages& rest = (*pages)[pi];
                    if (rest.count > 0)
                        failed.note(agg_accumulate_packed(
                            *partitions[pi].state, keys, values, shape, rest));
                    rest.pages.clear();
                }
                states[pi] = std::move(partitions[pi].state);
            }
        });
    pool.clear();
    if (failed.error) return *failed.error;
    room.release();
    return finalize_partitions(states, key_names, drop_keys, plan);
}

// Many groups on a key the packed driver cannot hold: each row goes by its
// key's hash to one partition's state, so each group is held once and nothing
// merges, and keeps its row number for First, Last and the group order.
// Nullopt for float, decimal or list keys, row-order state or few groups.
dstd::Result<dstd::Optional<DataFrame>> group_agg_by_key_hash(
    dstd::Span<const Series* const> in_keys,
    dstd::Span<const Series* const> in_values, dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::String> key_names, std::size_t drop_keys = 0,
    const Computed* cw = nullptr, const KeyProbe* known = nullptr,
    const RoomPlan* plan = nullptr) {
    using Maybe = dstd::Result<dstd::Optional<DataFrame>>;
    auto none = [] { return Maybe(dstd::Optional<DataFrame>()); };
    // Threshold set from benchmarks/groupby_analyzer_bench.py; below it the
    // single state wins. Up to 4 * AGG_GRAIN rows the lanes win until the
    // groups are estimated at LANE_MANY_GROUPS; above, until a probe shows
    // MANY_GROUPS.
    constexpr std::int64_t MIN_ROWS = AGG_GRAIN;
    const std::int64_t n = in_keys.empty() ? 0 : in_keys[0]->length();
    if (n <= MIN_ROWS || agg_specs_serial(specs)) return none();
    if (!by_key_eligible(in_keys, specs)) return none();
    dstd::Vector<Series> owned;
    owned.reserve(in_keys.size() + in_values.size());
    DFTRACER_UTILS_TRY(const dstd::Vector<const Series*> keys,
                       held_inputs(in_keys, true, owned));
    DFTRACER_UTILS_TRY(const dstd::Vector<const Series*> values,
                       held_inputs(in_values, false, owned));
    const bool computed = cw != nullptr && cw->any();
    const Computed& windows = cw != nullptr ? *cw : NO_COMPUTED;
    dstd::Vector<std::uint8_t> nullable(keys.size());
    for (std::size_t j = 0; j < keys.size(); ++j)
        nullable[j] = keys[j]->null_count() > 0 ? 1 : 0;
    // Keys hash from their buffers, a column at a time. A key that is not one
    // flat buffer (chunked, or text held by reference) is read through the
    // morsel's own flat slice.
    const bool flat_keys = std::all_of(
        keys.begin(), keys.end(),
        [](const Series* c) { return c->encoding() == Encoding::Flat; });
    dstd::Vector<KeyView> views;
    if (flat_keys)
        for (const Series* c : keys) views.emplace_back(*c);
    const auto threads = std::max<std::size_t>(2, parallel_threads());
    std::size_t groups_hint = 0;
    bool heavy = false;
    {
        const bool lane_range = n <= 4 * AGG_GRAIN;
        const std::int64_t rows =
            std::min(n, lane_range ? LANE_ROUTE_PROBE : ROUTE_PROBE);
        // The groups the keys of the first rows show, how many of them show
        // once and twice, and the rows of the largest: from the keys alone,
        // so no value is read before the route is set.
        KeyProbe now;
        if (known != nullptr && known->rows == rows) {
            now = *known;
        } else {
            const dstd::Result<dstd::Optional<KeyProbe>> probed =
                probe_keys(keys, rows);
            if (!probed) return probed.error();
            if (!*probed) return none();
            now = **probed;
        }
        const std::size_t estimate = estimate_groups(
            static_cast<double>(now.seen), now.once, now.twice, n);
        // A key with the rows of more than half a thread folds unevenly in
        // one partition, so it sets the partitions below.
        heavy = now.top * 2 * threads >= static_cast<std::uint64_t>(rows);
        const bool few =
            lane_range ? estimate < static_cast<std::size_t>(LANE_MANY_GROUPS)
                       : now.seen < static_cast<std::size_t>(MANY_GROUPS);
        if (few) return none();
        const dstd::Result<bool> layout =
            layout_ok(keys, values, windows, specs);
        if (!layout.has_value()) return layout.error();
        if (!*layout) return none();
        groups_hint = estimate;
    }
    // Text keys take the partitions their work sets, four rounds at least for
    // a heavy key or larger states. Other keys take four partitions a hardware
    // thread, each of at least MIN_PARTITION_GROUPS groups, as a partition's
    // own specs and reserve outweigh a few hundred groups.
    const bool text_keys =
        std::any_of(keys.begin(), keys.end(),
                    [](const Series* c) { return byte_text(c->type()); });
    std::size_t PARTITIONS = 0;
    if (text_keys) {
        const bool small_states = std::all_of(
            specs.begin(), specs.end(),
            [](const AggSpec& sp) { return small_state_op(sp.op); });
        PARTITIONS = group_partitions(
            groups_hint, group_state_bytes(specs, keys), BY_KEY_TEXT_PARTITIONS,
            threads, heavy || !small_states ? 4 : 1);
    } else {
        constexpr std::size_t MIN_PARTITION_GROUPS = 1024;
        const auto hw =
            std::max<std::size_t>(2, common::hardware_concurrency());
        PARTITIONS = std::clamp(groups_hint / MIN_PARTITION_GROUPS, hw, 4 * hw);
    }

    // The key and value columns, shared, not copied. A computed value is not
    // in it: each morsel evaluates its rows into `made`.
    DataFrame src;
    for (const Series* c : keys) {
        src.names.push_back(
            dstd::SharedString{dstd::fmt<"k{}">(src.columns.size())});
        src.columns.push_back(c->share());
    }
    dstd::Vector<std::size_t> src_at(values.size(), 0);
    for (std::size_t j = 0; j < values.size(); ++j) {
        if (values[j] == nullptr) continue;
        src_at[j] = src.columns.size();
        src.names.push_back(
            dstd::SharedString{dstd::fmt<"v{}">(src.columns.size())});
        src.columns.push_back(values[j]->share());
    }
    dstd::Vector<std::size_t> made_at(values.size(), 0);
    if (computed)
        for (std::size_t j = 0; j < cw->slots.size(); ++j)
            made_at[cw->slots[j]] = j;
    // Morsels go through in windows. A window's morsels are hashed together,
    // each into its rows in order of partition, then every partition folds
    // its rows from the window's morsels in morsel order, so a group sees its
    // rows in row order whatever the threads do: the same bits on every run
    // and for every thread count. What is held at once is one window's row
    // numbers and the few thousand rows a partition gathers, not the frame.
    // A window gives each thread WINDOW_MORSELS morsels, as the build of 28
    // November did on one thread. Its row numbers (4 bytes a row) and computed
    // values (8 bytes each) stay under WINDOW_BYTES, four morsels always
    // allowed: whole rounds of the threads never take it past that bound.
    constexpr std::int64_t WINDOW_MORSELS = 4;
    constexpr std::int64_t WINDOW_BYTES = std::int64_t{8} << 20;
    std::int64_t window_most =
        std::max<std::int64_t>(4, WINDOW_BYTES / (AGG_GRAIN * 4));
    if (computed) {
        const auto per_morsel =
            AGG_GRAIN * 8 * static_cast<std::int64_t>(cw->slots.size());
        window_most = std::min(
            window_most, std::max<std::int64_t>(4, WINDOW_BYTES / per_morsel));
    }
    const std::int64_t nmorsels = (n + AGG_GRAIN - 1) / AGG_GRAIN;
    const auto window_cap =
        std::min(nmorsels, static_cast<std::int64_t>(work_parts(
                               WINDOW_MORSELS * threads, threads, 1,
                               static_cast<std::size_t>(window_most))));
    // The windows are of an equal size, so that the last one does not leave
    // the threads idle.
    const std::int64_t window_count =
        (nmorsels + std::max<std::int64_t>(1, window_cap) - 1) /
        std::max<std::int64_t>(1, window_cap);
    const std::int64_t WINDOW =
        std::max<std::int64_t>(1, (nmorsels + window_count - 1) / window_count);
    // Under a hard cap the tables, states, text and output of its groups and
    // a window's rows are admitted first.
    memory::Reservation table_room;
    if (plan != nullptr) {
        const std::size_t foreseen = std::min(
            groups_hint * 6 / 5 + 16 * PARTITIONS, static_cast<std::size_t>(n));
        dstd::Result<memory::Reservation> admitted = admit(plan->by_key(
            foreseen, PARTITIONS,
            window_room(static_cast<std::size_t>(WINDOW * AGG_GRAIN),
                        computed ? cw->slots.size() : 0)));
        if (!admitted) return admitted.error();
        table_room = std::move(*admitted);
    }
    const memory::detail::GrantedScope granted;
    dstd::Vector<AggStatePtr> states(PARTITIONS);
    for (AggStatePtr& st : states) {
        st = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
        // An equal share, and a fifth over for the partitions a hash makes
        // larger than the mean.
        st->groups_hint = groups_hint / PARTITIONS * 6 / 5 + 16;
    }
    struct Bucketed {
        Scratch<std::uint32_t> rows;     // row - morsel start, by partition
        dstd::Vector<std::int64_t> off;  // PARTITIONS + 1 offsets into rows
    };
    dstd::Vector<Bucketed> win(static_cast<std::size_t>(WINDOW));
    // The computed values of each morsel in the window, its rows from 0.
    dstd::Vector<DataFrame> made(static_cast<std::size_t>(WINDOW));
    // A chunked input is read through each morsel's flat slice of it, so a
    // partition's gather never spans chunks.
    const bool chunked_src = std::any_of(
        src.columns.begin(), src.columns.end(),
        [](const Series& c) { return c.encoding() == Encoding::Chunked; });
    dstd::Vector<DataFrame> held(
        static_cast<std::size_t>(chunked_src ? WINDOW : 0));
    auto bucket_morsel = [&](std::int64_t m,
                             Bucketed& out) -> dstd::Result<void> {
        const std::int64_t b = m * AGG_GRAIN;
        const std::int64_t e = std::min(n, b + AGG_GRAIN);
        const auto count = static_cast<std::size_t>(e - b);
        DFTRACER_UTILS_TRY(Scratch<std::int32_t> bucket,
                           Scratch<std::int32_t>::try_make(count));
        DFTRACER_UTILS_TRY(Scratch<std::uint64_t> hs,
                           Scratch<std::uint64_t>::try_make(count, 0));
        out.off.assign(PARTITIONS + 1, 0);
        dstd::Vector<Series> sliced;
        dstd::Vector<KeyView> local;
        std::int64_t at = 0;
        if (!flat_keys) {
            sliced.reserve(keys.size());
            local.reserve(keys.size());
            for (const Series* c : keys) {
                dstd::Result<Series> k_rows = window_slice(*c, b, e - b);
                if (!k_rows) return k_rows.error();
                sliced.push_back(std::move(*k_rows));
                local.emplace_back(sliced.back());
            }
            at = b;
        }
        const dstd::Vector<KeyView>& kvs = flat_keys ? views : local;
        for (std::size_t j = 0; j < kvs.size(); ++j) {
            const KeyView& kv = kvs[j];
            for (std::int64_t i = b; i < e; ++i) {
                const std::uint64_t v = nullable[j] && kv.is_null(i - at)
                                            ? NULL_KEY
                                            : kv.hash(i - at);
                std::uint64_t& h = hs[static_cast<std::size_t>(i - b)];
                h = dftracer::utils::dstd::hash::splitmix64(h ^ v);
            }
        }
        for (std::int64_t i = b; i < e; ++i) {
            const std::uint64_t h = hs[static_cast<std::size_t>(i - b)];
            const auto p =
                static_cast<std::int32_t>(((h >> 32) * PARTITIONS) >> 32);
            bucket[static_cast<std::size_t>(i - b)] = p;
            ++out.off[static_cast<std::size_t>(p) + 1];
        }
        for (std::size_t p = 0; p < PARTITIONS; ++p)
            out.off[p + 1] += out.off[p];
        if (out.rows.size() < count)
            DFTRACER_UTILS_TRY_VOID(
                Scratch<std::uint32_t>::try_make(count).transform(
                    [&](Scratch<std::uint32_t> rows) {
                        out.rows = std::move(rows);
                    }));
        dstd::Vector<std::int64_t> cur(out.off.begin(), out.off.end() - 1);
        for (std::int64_t i = b; i < e; ++i)
            out.rows[static_cast<std::size_t>(cur[static_cast<std::size_t>(
                bucket[static_cast<std::size_t>(i - b)])]++)] =
                static_cast<std::uint32_t>(i - b);
        return {};
    };
    // The rows of partition `p` in morsel `m` of the window from `w0`.
    auto fold_part = [&](std::size_t p, std::int64_t w0,
                         std::int64_t m) -> dstd::Result<void> {
        const auto mi = static_cast<std::size_t>(m);
        const Bucketed& bk = win[mi];
        const auto from = static_cast<std::size_t>(bk.off[p]);
        const auto count = static_cast<std::size_t>(bk.off[p + 1]) - from;
        if (count == 0) return {};
        const std::int64_t at = (w0 + m) * AGG_GRAIN;
        DFTRACER_UTILS_TRY(Scratch<std::int64_t> mine,
                           Scratch<std::int64_t>::try_make(count));
        for (std::size_t i = 0; i < count; ++i)
            mine[i] = at + bk.rows[from + i];
        Scratch<std::int64_t> local;
        if (computed || chunked_src) {
            DFTRACER_UTILS_TRY(local, Scratch<std::int64_t>::try_make(count));
            std::copy_n(bk.rows.data() + from, count, local.data());
        }
        DFTRACER_UTILS_TRY(const dstd::Vector<Series> sub,
                           chunked_src ? rows_of(held[mi].columns, local)
                                       : rows_of(src.columns, mine));
        dstd::Vector<Series> sub_made;
        if (computed) {
            DFTRACER_UTILS_TRY(sub_made, rows_of(made[mi].columns, local));
        }
        dstd::Vector<const Series*> sk, sv;
        for (std::size_t j = 0; j < keys.size(); ++j) sk.push_back(&sub[j]);
        for (std::size_t j = 0; j < values.size(); ++j)
            sv.push_back(values[j] != nullptr ? &sub[src_at[j]]
                                              : &sub_made[made_at[j]]);
        AggState& st = *states[p];
        st.row_ids = mine.data();
        dstd::Result<void> done = agg_accumulate(st, sk, sv);
        st.row_ids = nullptr;
        return done;
    };
    FirstError failed;
    for (std::int64_t w0 = 0; w0 < nmorsels; w0 += WINDOW) {
        const std::int64_t wn = std::min(WINDOW, nmorsels - w0);
        parallel_for(wn, 1, [&](std::int64_t m0, std::int64_t m1) {
            for (std::int64_t m = m0; m < m1; ++m) {
                dstd::Result<void> bucketed =
                    bucket_morsel(w0 + m, win[static_cast<std::size_t>(m)]);
                if (!bucketed) {
                    failed.note(std::move(bucketed));
                    continue;
                }
                const std::int64_t b = (w0 + m) * AGG_GRAIN;
                if (chunked_src) {
                    const std::int64_t len = std::min(n, b + AGG_GRAIN) - b;
                    DataFrame& h = held[static_cast<std::size_t>(m)];
                    h = DataFrame{};
                    h.names = src.names;
                    for (const Series& c : src.columns) {
                        dstd::Result<Series> rows = window_slice(c, b, len);
                        if (!rows) {
                            failed.note(dstd::Result<void>(rows.error()));
                            break;
                        }
                        h.columns.push_back(std::move(*rows));
                    }
                }
                if (!computed) continue;
                dstd::Result<dstd::Vector<Series>> cols =
                    cw->windows->eval_admitted(b,
                                               std::min(n, b + AGG_GRAIN) - b);
                if (!cols) {
                    failed.note(dstd::Result<void>(cols.error()));
                    continue;
                }
                DataFrame& out = made[static_cast<std::size_t>(m)];
                out = DataFrame{};
                for (Series& c : *cols) {
                    out.names.push_back(dstd::SharedString{
                        dstd::fmt<"c{}">(out.columns.size())});
                    dstd::Result<Series> rows = flat_or_ref(c, false);
                    if (!rows) {
                        failed.note(dstd::Result<void>(rows.error()));
                        break;
                    }
                    out.columns.push_back(std::move(*rows));
                }
            }
        });
        if (failed.error) return *failed.error;
        parallel_for(static_cast<std::int64_t>(PARTITIONS), 1,
                     [&](std::int64_t p0, std::int64_t p1) {
                         for (std::int64_t p = p0; p < p1; ++p)
                             for (std::int64_t m = 0; m < wn; ++m) {
                                 dstd::Result<void> done = fold_part(
                                     static_cast<std::size_t>(p), w0, m);
                                 if (!done) {
                                     failed.note(std::move(done));
                                     return;
                                 }
                             }
                     });
        if (failed.error) return *failed.error;
    }
    win.clear();
    made.clear();
    held.clear();
    table_room.release();
    return finalize_partitions(states, key_names, drop_keys, plan);
}

// `drop_keys` leaves the first columns (the keys) out of the result: a column
// batch after the first has them already.
dstd::Result<DataFrame> group_agg_whole(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::String> key_names, std::size_t drop_keys = 0,
    const AggComputed* computed = nullptr, const KeyProbe* known = nullptr,
    const RoomPlan* plan = nullptr) {
    dstd::Result<Computed> compiled = compile_computed(computed);
    if (!compiled) return compiled.error();
    const Computed& cw = *compiled;
    // The packed driver reads whole columns; computed values go to the
    // drivers below, which evaluate them a window at a time. Each driver
    // admits its own room from the plan.
    if (!cw.any()) {
        auto packed = group_agg_partitioned(keys, values, specs, key_names,
                                            drop_keys, plan);
        if (!packed) return packed.error();
        if (*packed) return std::move(**packed);
    }
    // A frame the lanes can hold folds in lanes when the keys of its first
    // rows show few groups; many go to the by-key driver with those counts.
    // The keys alone decide, so no fold starts that is then dropped.
    const std::int64_t n = keys.empty() ? 0 : keys[0]->length();
    KeyProbe first_keys;
    bool lanes_now = false;
    if (n > AGG_GRAIN && n <= 4 * AGG_GRAIN && !agg_specs_serial(specs) &&
        by_key_eligible(keys, specs)) {
        const dstd::Result<dstd::Optional<KeyProbe>> probed =
            probe_keys(keys, std::min(n, LANE_ROUTE_PROBE));
        if (!probed) return probed.error();
        const dstd::Optional<KeyProbe>& got = *probed;
        lanes_now = !got || estimate_groups(static_cast<double>(got->seen),
                                            got->once, got->twice, n) <
                                static_cast<std::size_t>(LANE_MANY_GROUPS);
        if (got) {
            first_keys = *got;
            known = &first_keys;
        }
    }
    if (!lanes_now) {
        dstd::Result<dstd::Optional<DataFrame>> hashed = group_agg_by_key_hash(
            keys, values, specs, key_names, drop_keys, &cw, known, plan);
        if (!hashed) return hashed.error();
        if (*hashed) return std::move(**hashed);
    }
    memory::Reservation lane_room;
    if (plan != nullptr) {
        dstd::Result<memory::Reservation> admitted = admit(plan->lanes());
        if (!admitted) return admitted.error();
        lane_room = std::move(*admitted);
    }
    dstd::Result<AggStatePtr> state =
        group_agg_lanes(keys, values, std::move(specs), &cw);
    if (!state) return state.error();
    lane_room.release();
    const auto out_room = admit_finish(
        {&*state, 1},
        plan ? plan->output(static_cast<std::size_t>((*state)->ngroups())) : 0);
    if (!out_room) return out_room.error();
    const memory::detail::GrantedScope granted;
    DFTRACER_UTILS_TRY(DataFrame whole, agg_finalize(**state, key_names));
    if (drop_keys != 0 && whole.columns.size() >= drop_keys) {
        whole.names.erase(
            whole.names.begin(),
            whole.names.begin() + static_cast<std::ptrdiff_t>(drop_keys));
        whole.columns.erase(
            whole.columns.begin(),
            whole.columns.begin() + static_cast<std::ptrdiff_t>(drop_keys));
    }
    return whole;
}

// Aggregates whose state is a FieldStat of one value column and nothing else.
bool one_column_state(AggOp op) {
    switch (op) {
        case AggOp::Count:
        case AggOp::CountValid:
        case AggOp::Sum:
        case AggOp::Min:
        case AggOp::Max:
        case AggOp::Mean:
        case AggOp::Var:
        case AggOp::Std:
        case AggOp::Skew:
        case AggOp::Kurt:
        case AggOp::SkewUnbiased:
        case AggOp::KurtUnbiased:
        case AggOp::SumSq:
            return true;
        default:
            return false;
    }
}

// Bytes of one (column, group) cell of state for the aggregates over it: a
// light row's words (count, then sum, min, max as asked, and the three moment
// words of a variance or standard deviation), or a whole FieldStat when a
// skew, a kurtosis or a sum of squares needs its higher moments.
std::int64_t cell_bytes(dstd::Span<const AggSpec> specs, std::int32_t col) {
    bool sum = false, min = false, max = false, mom = false;
    for (const AggSpec& sp : specs) {
        if (sp.value_col != col) continue;
        switch (sp.op) {
            case AggOp::Count:
            case AggOp::CountValid:
                break;
            case AggOp::Sum:
            case AggOp::Mean:
                sum = true;
                break;
            case AggOp::Min:
                min = true;
                break;
            case AggOp::Max:
                max = true;
                break;
            case AggOp::Var:
            case AggOp::Std:
                mom = true;
                break;
            default:
                return static_cast<std::int64_t>(sizeof(FieldStat));
        }
    }
    if (!mom) return 32;  // the count, sum, min and max cells
    return static_cast<std::int64_t>(8 * (1 + 3 + static_cast<int>(sum) +
                                          static_cast<int>(min) +
                                          static_cast<int>(max)));
}

// Many groups over many value columns: the state of every (column, group)
// cell would be held at once. The columns are aggregated a few at a time
// instead, each batch its own pass over the keys, so the state held is that of
// the batch, and the groups come out in first-seen order in every pass.
// Nullopt when the aggregates, or the number of groups, do not call for it.
dstd::Result<dstd::Optional<DataFrame>> group_agg_in_batches(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::String> key_names, const AggComputed* computed,
    const RoomPlan* plan = nullptr) {
    using Maybe = dstd::Result<dstd::Optional<DataFrame>>;
    auto none = [] { return Maybe(dstd::Optional<DataFrame>()); };
    // The state one batch may hold. The passes over the keys grow as columns /
    // batch width.
    constexpr std::int64_t BATCH_STATE_BYTES = 8 << 20;
    constexpr std::size_t FIRST_BATCH = 1;
    const std::int64_t n = keys.empty() ? 0 : keys[0]->length();
    if (n <= 4 * AGG_GRAIN) return none();
    for (const AggSpec& sp : specs)
        if (!one_column_state(sp.op)) return none();
    // The value columns the aggregates read, in order of first use.
    dstd::Vector<std::int32_t> used;
    for (const AggSpec& sp : specs)
        if (sp.value_col >= 0 &&
            std::find(used.begin(), used.end(), sp.value_col) == used.end())
            used.push_back(sp.value_col);
    if (used.size() <= FIRST_BATCH) return none();
    // The count, sum, min and max cells are small next to the output; it is
    // the moments (a FieldStat a cell) that a batch bounds.
    if (std::none_of(used.begin(), used.end(),
                     [&](std::int32_t c) { return cell_bytes(specs, c) > 32; }))
        return none();
    // The keys' first rows, read once: each batch's by-key driver takes
    // these counts in place of a probe of its own. The values wait for the
    // batches.
    const dstd::Result<dstd::Optional<KeyProbe>> probed =
        probe_keys(keys, ROUTE_PROBE);
    if (!probed) return probed.error();
    const dstd::Optional<KeyProbe>& known = *probed;
    if (!known || known->seen < static_cast<std::size_t>(MANY_GROUPS))
        return none();
    // One batch: the aggregates over `cols`, reading a values list of those
    // columns alone. Count (no column) rides with the first batch.
    auto run = [&](std::size_t from, std::size_t count,
                   bool with_counts) -> dstd::Result<DataFrame> {
        const dstd::Vector<std::int32_t> cols(used.begin() + from,
                                              used.begin() + from + count);
        dstd::Vector<AggSpec> sub;
        for (const AggSpec& sp : specs) {
            AggSpec s = sp;
            if (sp.value_col < 0) {
                if (!with_counts) continue;
            } else {
                const auto at =
                    std::find(cols.begin(), cols.end(), sp.value_col);
                if (at == cols.end()) continue;
                s.value_col = static_cast<std::int32_t>(at - cols.begin());
            }
            sub.push_back(std::move(s));
        }
        dstd::Vector<const Series*> vs;
        dstd::Vector<Expr> roots;
        for (const std::int32_t c : cols) {
            vs.push_back(values[static_cast<std::size_t>(c)]);
            if (computed != nullptr)
                roots.push_back(computed->roots[static_cast<std::size_t>(c)]);
        }
        const AggComputed part{roots, computed != nullptr
                                          ? computed->inputs
                                          : dstd::Span<const Series* const>()};
        const AggComputed* batch_computed =
            computed != nullptr ? &part : nullptr;
        // Each batch admits the room of its own specs.
        dstd::Optional<RoomPlan> batch_plan;
        if (plan != nullptr) {
            dstd::Result<RoomPlan> made =
                plan->with_specs(sub, vs, batch_computed);
            if (!made) return dstd::Result<DataFrame>(made.error());
            batch_plan = std::move(*made);
        }
        return group_agg_whole(keys, vs, std::move(sub), key_names,
                               from == 0 ? 0 : keys.size(), batch_computed,
                               &*known, batch_plan ? &*batch_plan : nullptr);
    };
    dstd::Vector<dstd::SharedString> made_names;
    dstd::Vector<Series> made;
    dstd::Vector<Series> key_cols;
    auto keep = [&](DataFrame& df, bool first) {
        for (std::size_t j = 0; j < df.columns.size(); ++j) {
            if (first && j < keys.size()) {
                key_cols.push_back(std::move(df.columns[j]));
            } else {
                made_names.push_back(df.names[j]);
                made.push_back(std::move(df.columns[j]));
            }
        }
    };
    dstd::Result<DataFrame> head_run = run(0, FIRST_BATCH, true);
    if (!head_run) return head_run.error();
    DataFrame head = std::move(*head_run);
    const std::int64_t groups =
        head.columns.empty() ? 0 : head.columns[0].length();
    keep(head, true);
    std::int64_t widest = 0;
    for (const std::int32_t c : used)
        widest = std::max(widest, cell_bytes(specs, c));
    const std::int64_t width = std::max<std::int64_t>(
        1, BATCH_STATE_BYTES / std::max<std::int64_t>(1, groups * widest));
    for (std::size_t at = FIRST_BATCH; at < used.size();) {
        const std::size_t count =
            static_cast<std::size_t>(std::min<std::int64_t>(
                width, static_cast<std::int64_t>(used.size() - at)));
        dstd::Result<DataFrame> next_run = run(at, count, false);
        if (!next_run) return next_run.error();
        DataFrame next = std::move(*next_run);
        keep(next, false);
        at += count;
    }
    // The columns back in the order the aggregates were asked for.
    DataFrame out;
    for (std::size_t k = 0; k < keys.size(); ++k) {
        out.names.push_back(dstd::SharedString{key_names[k]});
        out.columns.push_back(std::move(key_cols[k]));
    }
    for (const AggSpec& sp : specs)
        for (std::size_t j = 0; j < made.size(); ++j)
            if (made_names[j] == sp.out) {
                out.names.push_back(made_names[j]);
                out.columns.push_back(std::move(made[j]));
                break;
            }
    return Maybe(std::move(out));
}

}  // namespace

namespace {

// The sum of a FLAT Float64 column in the fixed pairwise order. The fold
// starts at -0.0, so a zero total is -0.0 when every value is -0.0.
dstd::Optional<double> keyless_float_sum(const Series& v) {
    const dstd::Result<dftu_scalar> total = sum(v);
    if (!total || total->kind != DFTU_SCALAR_TAG_F64) return dstd::nullopt;
    if (total->value.d != 0.0) return total->value.d;
    if (v.count() == 0) return dstd::nullopt;
    const double* x = v.data<double>();
    for (std::int64_t i = 0; i < v.length(); ++i)
        if (!v.is_null(i) && !std::signbit(x[i])) return 0.0;
    return -0.0;
}

// The sum of a FLAT Int64 column when its bounds rule out a sum past the
// int64 range, where the fold gives null. A null-free column takes one pass
// for the sum and the bounds.
dstd::Optional<std::int64_t> keyless_int_sum(const Series& v) {
    std::int64_t lo = 0, hi = 0, total = 0;
    if (v.null_count() == 0 && v.handle()->data.block()) {
        struct Bounds {
            std::int64_t lo, hi;
            std::uint64_t sum;
        };
        const std::int64_t* x = v.data<std::int64_t>();
        const Bounds b = parallel_reduce<Bounds>(
            v.length(), std::int64_t{1} << 16, Bounds{INT64_MAX, INT64_MIN, 0},
            [&](std::int64_t begin, std::int64_t end) {
                Bounds r{INT64_MAX, INT64_MIN, 0};
                for (std::int64_t i = begin; i < end; ++i) {
                    r.lo = x[i] < r.lo ? x[i] : r.lo;
                    r.hi = x[i] > r.hi ? x[i] : r.hi;
                    r.sum += static_cast<std::uint64_t>(x[i]);
                }
                return r;
            },
            [](const Bounds& l, const Bounds& r) {
                return Bounds{l.lo < r.lo ? l.lo : r.lo,
                              l.hi > r.hi ? l.hi : r.hi, l.sum + r.sum};
            });
        lo = b.lo;
        hi = b.hi;
        total = static_cast<std::int64_t>(b.sum);
    } else {
        const dstd::Result<dftu_scalar> a = min(v);
        const dstd::Result<dftu_scalar> z = max(v);
        if (!a || !z) return dstd::nullopt;
        if (a->kind != DFTU_SCALAR_TAG_I64 || z->kind != DFTU_SCALAR_TAG_I64) {
            // No valid row: the sum of nothing.
            const dstd::Result<dftu_scalar> s = sum(v);
            if (!s || s->kind != DFTU_SCALAR_TAG_I64) return dstd::nullopt;
            return s->value.i;
        }
        lo = a->value.i;
        hi = z->value.i;
        const dstd::Result<dftu_scalar> s = sum(v);
        if (!s || s->kind != DFTU_SCALAR_TAG_I64) return dstd::nullopt;
        total = s->value.i;
    }
    if (lo == INT64_MIN) return dstd::nullopt;
    const std::int64_t bound = std::max(lo < 0 ? -lo : lo, hi < 0 ? -hi : hi);
    if (bound != 0 && v.count() > INT64_MAX / bound) return dstd::nullopt;
    return total;
}

bool quantile_key(const Series& c);

// A reduction with no keys that one column kernel answers as the group fold
// does: the fold would push every value into one group's state and sort it,
// where the kernel selects. A float sum, mean, var or std adds in a fixed
// pairwise order, so it can differ from the serial fold in the last bits.
// Null when the spec needs the fold.
dstd::Optional<Series> keyless_reduce(const AggSpec& spec,
                                      dstd::Span<const Series* const> values,
                                      std::int64_t rows) {
    if (spec.op == AggOp::Count) {
        const std::int64_t n = rows;
        return Series::flat_i64(&n, 1);
    }
    if (spec.value_col < 0 ||
        static_cast<std::size_t>(spec.value_col) >= values.size())
        return dstd::nullopt;
    const Series* v = values[static_cast<std::size_t>(spec.value_col)];
    if (v != nullptr && spec.op == AggOp::Distinct && quantile_key(*v)) {
        // The sketch keeps k values and is exact below k; there the exact
        // count is the same number.
        const std::int64_t distinct = v->nunique();
        if (distinct >= static_cast<std::int64_t>(
                            agg_param_k(spec.param, AGG_DISTINCT_DEFAULT_K)))
            return dstd::nullopt;
        return Series::flat_i64(&distinct, 1);
    }
    if (v == nullptr || v->encoding() != Encoding::Flat) return dstd::nullopt;
    const TypeId t = v->type();
    switch (spec.op) {
        case AggOp::CountValid: {
            const std::int64_t n = v->count();
            return Series::flat_i64(&n, 1);
        }
        case AggOp::Sum: {
            if (t == TypeId::Float64) {
                const dstd::Optional<double> total = keyless_float_sum(*v);
                if (!total) return dstd::nullopt;
                return Series::flat_f64(&*total, 1);
            }
            if (t != TypeId::Int64) return dstd::nullopt;
            const dstd::Optional<std::int64_t> total = keyless_int_sum(*v);
            if (!total) return dstd::nullopt;
            return Series::flat_i64(&*total, 1);
        }
        case AggOp::Mean: {
            if (t != TypeId::Float64 && t != TypeId::Int64)
                return dstd::nullopt;
            const std::int64_t n = v->count();
            if (n == 0) return Series::nulls(TypeId::Float64, 1);
            double mean = 0.0;
            if (t == TypeId::Float64) {
                const dstd::Optional<double> s = keyless_float_sum(*v);
                if (!s) return dstd::nullopt;
                mean = *s / static_cast<double>(n);
            } else {
                const dstd::Optional<std::int64_t> s = keyless_int_sum(*v);
                if (!s) return dstd::nullopt;
                mean = rounded_mean(*s, static_cast<std::uint64_t>(n));
            }
            return Series::flat_f64(&mean, 1);
        }
        case AggOp::Var:
        case AggOp::Std: {
            if (t != TypeId::Float64 && t != TypeId::Int64)
                return dstd::nullopt;
            // The fold's own moments, reduced over the whole column at once;
            // below two values the cell is null, as the fold has it.
            const FieldStat fs = field_stat_reduce(*v, 0, v->length());
            if (fs.n < 2) return Series::nulls(TypeId::Float64, 1);
            const double r =
                spec.op == AggOp::Var ? fs.variance(true) : fs.stddev(true);
            return Series::flat_f64(&r, 1);
        }
        case AggOp::Min:
        case AggOp::Max: {
            // The fold widens a narrow integer to 64 bits.
            if (t != TypeId::Int64 && t != TypeId::Uint64 &&
                t != TypeId::Float64)
                return dstd::nullopt;
            if (t == TypeId::Float64) {
                // Series.min and max fold as the keyed routes do: -0.0 for
                // the min, +0.0 for the max and one NaN for all NaN. The
                // first row equal to the extreme can hold the other zero.
                if (v->count() == 0) return Series::nulls(t, 1);
                const dstd::Result<Scalar> r =
                    spec.op == AggOp::Min ? v->min() : v->max();
                if (!r) {
                    if (r.error().is(dstd::Condition::OutOfMemory))
                        keep_refusal(r.error());
                    return dstd::nullopt;
                }
                const double x = r->f64();
                return Series::flat_f64(&x, 1);
            }
            const std::int64_t at =
                spec.op == AggOp::Min ? v->arg_min() : v->arg_max();
            if (at < 0) return Series::nulls(t, 1);
            const std::int64_t row[] = {at};
            return or_empty(try_take(*v->handle(), row));
        }
        case AggOp::Quantile: {
            // A level outside [0, 1] or NaN goes to the fold, which reports it.
            if (!is_arithmetic_type(t) || !(spec.param >= 0.0) ||
                !(spec.param <= 1.0))
                return dstd::nullopt;
            if (v->count() == 0) return Series::nulls(TypeId::Float64, 1);
            const double q = quantile(*v, spec.param, spec.interp, spec.form);
            return Series::flat_f64(&q, 1);
        }
        default:
            return dstd::nullopt;
    }
}

// One cell per spec; a spec the kernels cannot answer gets an invalid
// Series, for the fold to fill. An exact distinct count is a full pass that
// the fold redoes as a sketch, so it runs only when every other spec is done.
dstd::Result<DataFrame> keyless_agg(dstd::Span<const Series* const> values,
                                    dstd::Span<const AggSpec> specs,
                                    std::int64_t rows) {
    const auto reduce = [&](const AggSpec& spec) {
        return try_value([&] { return keyless_reduce(spec, values, rows); });
    };
    DataFrame out;
    out.names.reserve(specs.size());
    out.columns.resize(specs.size());
    bool all = true;
    for (std::size_t i = 0; i < specs.size(); ++i) {
        out.names.push_back(dstd::SharedString{specs[i].out});
        if (specs[i].op == AggOp::Distinct) continue;
        DFTRACER_UTILS_TRY(dstd::Optional<Series> one, reduce(specs[i]));
        if (one) out.columns[i] = std::move(*one);
        all = all && one.has_value();
    }
    if (all)
        for (std::size_t i = 0; i < specs.size(); ++i)
            if (specs[i].op == AggOp::Distinct) {
                DFTRACER_UTILS_TRY(dstd::Optional<Series> one,
                                   reduce(specs[i]));
                if (one) out.columns[i] = std::move(*one);
            }
    return out;
}

bool quantile_key(const Series& c) {
    if (c.encoding() != Encoding::Flat && c.encoding() != Encoding::View)
        return false;
    switch (c.type()) {
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return true;
        default:
            return false;
    }
}

// A key the by-id route takes: what quantile_key takes, or an integer
// SELECTION over a FLAT column, read through its indices.
bool by_ids_key(const Series& c) {
    if (c.encoding() != Encoding::Selection) return quantile_key(c);
    switch (c.type()) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return flat_rows(*c.handle()).base != nullptr;
        default:
            return false;
    }
}

bool quantile_value(const Series& c) {
    if (!flat_rows(*c.handle()).base) return false;
    switch (c.type()) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
        case TypeId::Float32:
        case TypeId::Float64:
            return true;
        default:
            return false;
    }
}

bool bit_set(const std::uint8_t* m, std::int64_t r) {
    return !m || ((m[r >> 3] >> (r & 7)) & 1);
}

template <class T>
void scatter_values(const void* data, const std::uint8_t* validity,
                    const std::int64_t* idx, const std::uint8_t* also,
                    const std::int32_t* gid, std::int64_t b, std::int64_t e,
                    std::int64_t* pos, double* out) {
    const T* v = static_cast<const T*>(data);
    if (idx) {
        for (std::int64_t r = b; r < e; ++r) {
            const std::int64_t j = idx[r];
            if (j < 0 || !bit_set(validity, j) || !bit_set(also, r)) continue;
            out[pos[gid[r]]++] = static_cast<double>(v[j]);
        }
        return;
    }
    for (std::int64_t r = b; r < e; ++r) {
        if (!bit_set(validity, r) || !bit_set(also, r)) continue;
        out[pos[gid[r]]++] = static_cast<double>(v[r]);
    }
}

// Whether row `r` of `rows` holds a value.
bool row_present(const FlatRows& rows, const std::uint8_t* m, std::int64_t r) {
    const std::int64_t j = rows.idx ? rows.idx[r] : r;
    return j >= 0 && bit_set(m, j);
}

// The present cells of rows `b` .. `e` of `c` (where `also`, a validity
// bitmap or null, is set too) into `out` at `pos` of each row's group.
void scatter_column(const Series& c, const std::uint8_t* also,
                    const std::int32_t* gid, std::int64_t b, std::int64_t e,
                    std::int64_t* pos, double* out) {
    const FlatRows rows = flat_rows(*c.handle());
    const dftu_series& h = *rows.base;
    const void* d = h.data.data();
    const std::int64_t* x = rows.idx;
    const std::uint8_t* m = h.validity.block() ? h.validity.data() : nullptr;
    switch (c.type()) {
        case TypeId::Int8:
            return scatter_values<std::int8_t>(d, m, x, also, gid, b, e, pos,
                                               out);
        case TypeId::Int16:
            return scatter_values<std::int16_t>(d, m, x, also, gid, b, e, pos,
                                                out);
        case TypeId::Int32:
            return scatter_values<std::int32_t>(d, m, x, also, gid, b, e, pos,
                                                out);
        case TypeId::Int64:
            return scatter_values<std::int64_t>(d, m, x, also, gid, b, e, pos,
                                                out);
        case TypeId::Uint8:
            return scatter_values<std::uint8_t>(d, m, x, also, gid, b, e, pos,
                                                out);
        case TypeId::Uint16:
            return scatter_values<std::uint16_t>(d, m, x, also, gid, b, e, pos,
                                                 out);
        case TypeId::Uint32:
            return scatter_values<std::uint32_t>(d, m, x, also, gid, b, e, pos,
                                                 out);
        case TypeId::Uint64:
            return scatter_values<std::uint64_t>(d, m, x, also, gid, b, e, pos,
                                                 out);
        case TypeId::Float32:
            return scatter_values<float>(d, m, x, also, gid, b, e, pos, out);
        default:
            return scatter_values<double>(d, m, x, also, gid, b, e, pos, out);
    }
}

constexpr dstd::StringView BY_IDS_ID = "__dftu_by_ids_id";

dstd::Result<DataFrame> group_agg_impl(dstd::Span<const Series* const> keys,
                                       dstd::Span<const Series* const> values,
                                       dstd::Vector<AggSpec> specs,
                                       dstd::Span<const dstd::String> key_names,
                                       const AggComputed* computed);

// The output groups of the by-id path: their ids, and the first row of each,
// in the order of the output rows.
struct IdGroups {
    dstd::Vector<std::int32_t> id;
    RowVector first;
};

template <class T>
void co_accumulate_typed(const dftu_series& y, const dftu_series& x,
                         const std::int32_t* gid, std::int64_t b,
                         std::int64_t e, CoStat* st) {
    const T* vy = reinterpret_cast<const T*>(y.data.data());
    const T* vx = reinterpret_cast<const T*>(x.data.data());
    const std::uint8_t* my = y.validity.block() ? y.validity.data() : nullptr;
    const std::uint8_t* mx = x.validity.block() ? x.validity.data() : nullptr;
    for (std::int64_t r = b; r < e; ++r)
        if (bit_set(my, r) && bit_set(mx, r))
            st[gid[r]].add(static_cast<double>(vx[r]),
                           static_cast<double>(vy[r]));
}

// Two columns of one type the direct co-moment pass reads.
bool co_direct_type(const Series& y, const Series& x) {
    return y.type() == x.type() &&
           (y.type() == TypeId::Int64 || y.type() == TypeId::Int32 ||
            y.type() == TypeId::Float64);
}

// Rows `b` .. `e` of the pairs (x, y) into the co-moments `st` of each
// row's group; the columns pass co_direct_type.
void co_accumulate(const Series& y, const Series& x, const std::int32_t* gid,
                   std::int64_t b, std::int64_t e, CoStat* st) {
    switch (y.type()) {
        case TypeId::Int64:
            return co_accumulate_typed<std::int64_t>(*y.handle(), *x.handle(),
                                                     gid, b, e, st);
        case TypeId::Int32:
            return co_accumulate_typed<std::int32_t>(*y.handle(), *x.handle(),
                                                     gid, b, e, st);
        default:
            return co_accumulate_typed<double>(*y.handle(), *x.handle(), gid, b,
                                               e, st);
    }
}

// A key column as the drivers give it: integers widened to 64 bits, text
// views as flat text.
dstd::Result<Series> group_key_column(Series c) {
    switch (c.type()) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
            return try_cast(c, TypeId::Int64);
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
            return try_cast(c, TypeId::Uint64);
        default:
            if (c.encoding() == Encoding::View)
                return try_materialize(*c.handle());
            return c;
    }
}

bool co_op(AggOp op) {
    switch (op) {
        case AggOp::Corr:
        case AggOp::CovarPop:
        case AggOp::CovarSamp:
        case AggOp::RegrSlope:
        case AggOp::RegrIntercept:
        case AggOp::RegrR2:
            return true;
        default:
            return false;
    }
}

bool by_ids_op(AggOp op) { return op == AggOp::Quantile || co_op(op); }

// The values a key of n rows can hold, its null included, where one look
// shows them: a bool's, a dictionary's, or an integer key's short range,
// whose scan is parallel and stops at a chunk past the range. 0 where only
// the rows bound them.
std::size_t key_values_most(const Series& k, std::int64_t n) {
    const dftu_series& h = *k.handle();
    if (k.type() == TypeId::Bool) return 3;
    if (h.encoding == Encoding::Dictionary)
        return h.child() ? static_cast<std::size_t>(h.child()->length) + 1 : 0;
    KeyRange range;
    return key_range(h, n, std::numeric_limits<std::size_t>::max(), range)
               ? range.width
               : 0;
}

// The bytes of the keys that are not fixed width, whole: an upper bound on
// what their first rows copy out.
std::size_t text_key_bytes(dstd::Span<const Series* const> keys,
                           const spill::RowSpan& of) {
    std::size_t bytes = 0;
    for (const Series* k : keys) {
        if (!k || byte_width(k->type())) continue;
        if (of.is_part(*k)) {
            bytes = dstd::bits::add_sat(bytes, of.flat_bytes(*k));
            continue;
        }
        // One key's groups copy each distinct value once: at most the text a
        // FLAT column holds, or a dictionary's values. Next to other keys a
        // value can head many groups, so a row's own text bounds it, as it
        // does for views, whose distinct values may overlap. A slice holds
        // the buffers of its whole column, so its own rows' text bounds it
        // too.
        const dftu_series& h = *k->handle();
        if (h.encoding == Encoding::Flat)
            bytes = dstd::bits::add_sat(
                bytes, byte_text(k->type())
                           ? std::min(held_bytes(*k), expanded_text(h))
                           : held_bytes(*k));
        else if (keys.size() == 1 && h.encoding == Encoding::Dictionary &&
                 h.child())
            bytes = dstd::bits::add_sat(
                bytes,
                std::min(held_bytes(Series{dftu_series_share(h.child().get())}),
                         gather_bytes(*k, false)));
        else
            bytes = dstd::bits::add_sat(bytes, gather_bytes(*k, false));
    }
    return bytes;
}

// The text one row of a value column takes as a group's kept copy: its own
// text, the decimal text of a number (fixed notation: sign, digits, point,
// six places), nothing for a nested cell (its elements count on their own).
std::size_t repr_row_bytes(const Series& v) {
    constexpr std::size_t INT_TEXT = 24;
    constexpr std::size_t FIXED_PLACES = 8;
    constexpr std::size_t MOST_DIGITS = 309;
    if (byte_text(v.type()) || is_nested(v.type())) return 0;
    if (v.type() == TypeId::FixedSizeBinary)
        return static_cast<std::size_t>(v.data_type().fixed_size());
    if (v.type() == TypeId::Decimal128 || v.type() == TypeId::Decimal256)
        return decimal_text_bytes(v.type() == TypeId::Decimal256,
                                  v.data_type().decimal_scale());
    if (col_domain(v.type()) != FieldStatDomain::F64) return INT_TEXT;
    const dftu_series& h = *v.handle();
    if (h.encoding != Encoding::Flat || !h.data.block() ||
        (v.type() != TypeId::Float64 && v.type() != TypeId::Float32))
        return MOST_DIGITS + FIXED_PLACES;
    double most = 0;
    for (std::int64_t r = 0; r < h.length; ++r) {
        const double x =
            v.type() == TypeId::Float64
                ? reinterpret_cast<const double*>(h.data.data())[r]
                : static_cast<double>(
                      reinterpret_cast<const float*>(h.data.data())[r]);
        if (std::isfinite(x)) most = std::max(most, std::fabs(x));
    }
    std::size_t digits = 1;
    for (double p = 10; p <= most && digits < MOST_DIGITS; p *= 10) ++digits;
    return digits + FIXED_PLACES;
}

// A kept value's own entry past its text: the string object and its hash set
// slot, at the set's lowest load.
constexpr std::size_t KEPT_ENTRY_BYTES = 64;

// An end of an interval in a state, with a link and a bucket.
constexpr std::size_t POINT_BYTES = 4 * sizeof(std::uint64_t);

// What a row brings to a group that keeps all its values or its points, 0 for
// other aggregates.
std::size_t row_items_bytes(AggOp op) {
    if (op == AggOp::Quantile) return sizeof(double);
    return agg_is_occupancy(op) ? 2 * POINT_BYTES : 0;
}

// What a set union keeps of `count` rows of a list from `first` on: each
// element, as text.
std::size_t list_element_bytes(const dftu_series& h, std::int64_t first,
                               std::int64_t count) {
    using dstd::bits::add_sat;
    if ((h.type != TypeId::List && h.type != TypeId::LargeList) || count <= 0)
        return 0;
    std::size_t bytes = 0;
    if (h.encoding == Encoding::Chunked) {
        const auto* starts =
            reinterpret_cast<const std::int64_t*>(h.data.data());
        const auto* end = starts + h.nested.size();
        const std::int64_t stop = first + count;
        for (auto k = static_cast<std::size_t>(
                 std::upper_bound(starts, end, first) - starts - 1);
             k < h.nested.size() && starts[k] < stop; ++k) {
            const std::int64_t lo = std::max(first, starts[k]);
            bytes = add_sat(
                bytes, list_element_bytes(*h.nested[k].series, lo - starts[k],
                                          std::min(stop, starts[k + 1]) - lo));
        }
        return bytes;
    }
    if (h.encoding == Encoding::Selection && h.child()) {
        const auto* at =
            reinterpret_cast<const std::int64_t*>(h.data.data()) + first;
        for (std::int64_t i = 0, end = 0; i < count; i = end) {
            for (end = i + 1; end < count && at[end] == at[end - 1] + 1;) ++end;
            // A null row is -1, before the run that starts at row 0.
            const std::int64_t nulls = at[i] < 0 ? 1 : 0;
            bytes = add_sat(bytes, list_element_bytes(*h.child(), at[i] + nulls,
                                                      end - i - nulls));
        }
        return bytes;
    }
    if (!h.child()) return 0;
    const Series all{dftu_series_share(h.child().get())};
    std::int64_t lo = 0;
    std::int64_t hi = all.length();
    if (h.encoding == Encoding::Flat) {
        const auto lists = nested_whole(h);
        if (!lists) return 0;
        lo = lists->values_of(first).lo;
        hi = lists->values_of(first + count - 1).hi;
    }
    // With no memory for the slice the count is that of all items, no less.
    const dstd::Result<Series> some = try_slice(*all.handle(), lo, hi - lo);
    const Series& items = some && some->valid() ? *some : all;
    bytes = add_sat(byte_text(items.type()) ? gather_bytes(items, false) : 0,
                    static_cast<std::size_t>(hi - lo) *
                        (repr_row_bytes(items) + KEPT_ENTRY_BYTES));
    // A Constant repeats its one row.
    return h.encoding == Encoding::Flat
               ? bytes
               : dstd::bits::mul_sat(bytes, static_cast<std::size_t>(count));
}

// The values a group keeps a copy of: first and last keep a text value; the
// ops that read a value as text keep it, a number as its decimal text, each
// in an entry of its own. Each spec writes its own output, so two specs of one
// column and op count twice.
std::size_t kept_value_bytes(dstd::Span<const AggSpec> specs,
                             dstd::Span<const Series* const> values,
                             const spill::RowSpan& of = {}) {
    std::size_t bytes = 0;
    for (const AggSpec& sp : specs) {
        // A UDAF reads its arguments FLAT, so a column in another layout is
        // copied.
        if (sp.op == AggOp::Udaf) {
            for (const std::int32_t a : AggState::udaf_arg_cols(sp)) {
                if (a < 0 || static_cast<std::size_t>(a) >= values.size())
                    continue;
                const Series* arg = values[static_cast<std::size_t>(a)];
                if (arg && arg->encoding() != Encoding::Flat)
                    bytes = dstd::bits::add_sat(bytes, of.flat_bytes(*arg));
            }
            continue;
        }
        if (sp.value_col < 0 ||
            static_cast<std::size_t>(sp.value_col) >= values.size())
            continue;
        const Series* v = values[static_cast<std::size_t>(sp.value_col)];
        if (!v) continue;
        const std::size_t rows = of.rows(*v);
        const std::size_t text = byte_text(v->type()) ? of.flat_bytes(*v) : 0;
        if (sp.op == AggOp::First || sp.op == AggOp::Last) {
            bytes = dstd::bits::add_sat(bytes, text);
        } else if (agg_uses_raw_value(sp.op)) {
            bytes = dstd::bits::add_sat(
                bytes,
                dstd::bits::add_sat(
                    dstd::bits::add_sat(
                        text, rows * (repr_row_bytes(*v) + KEPT_ENTRY_BYTES)),
                    list_element_bytes(*v->handle(), of.start(*v),
                                       static_cast<std::int64_t>(rows))));
        }
    }
    return bytes;
}

// The kept_value_bytes of the computed values the specs keep: an expression's
// text has no bound before it runs, so each window is evaluated once on the
// pool and its text counted. A value with no text keeps nothing, which its
// type shows with no evaluation.
dstd::Result<std::size_t> computed_kept_bytes(
    dstd::Span<const AggSpec> specs, dstd::Span<const Series* const> values,
    const AggComputed* computed) {
    if (computed == nullptr) return std::size_t{0};
    auto kept_computed = [&](const AggSpec& sp) {
        const auto vc = static_cast<std::size_t>(sp.value_col);
        return sp.value_col >= 0 && vc < values.size() &&
               values[vc] == nullptr && vc < computed->roots.size() &&
               computed->roots[vc].valid() &&
               (sp.op == AggOp::First || sp.op == AggOp::Last ||
                agg_uses_raw_value(sp.op));
    };
    if (std::none_of(specs.begin(), specs.end(), kept_computed))
        return std::size_t{0};
    dstd::Result<Computed> cw = compile_computed(computed);
    if (!cw) return cw.error();
    if (!cw->any()) return std::size_t{0};
    const dstd::Span<const TypeId> types = cw->windows->types();
    dstd::Vector<AggSpec> measured;
    for (const AggSpec& sp : specs) {
        if (!kept_computed(sp)) continue;
        if (sp.op == AggOp::First || sp.op == AggOp::Last) {
            const auto at = std::find(cw->slots.begin(), cw->slots.end(),
                                      static_cast<std::size_t>(sp.value_col));
            const TypeId t =
                at == cw->slots.end()
                    ? TypeId::Unknown
                    : types[static_cast<std::size_t>(at - cw->slots.begin())];
            if (t != TypeId::Unknown && !byte_text(t) && !is_nested(t))
                continue;
        }
        measured.push_back(sp);
    }
    if (measured.empty()) return std::size_t{0};
    const std::int64_t windows = (cw->rows + AGG_GRAIN - 1) / AGG_GRAIN;
    std::atomic<std::size_t> bytes{0};
    FirstError failed;
    parallel_for(windows, 1, [&](std::int64_t w0, std::int64_t w1) {
        // Only the computed slots: the plain columns count on their own.
        dstd::Vector<const Series*> window(values.size(), nullptr);
        for (std::int64_t w = w0; w < w1; ++w) {
            const std::int64_t b = w * AGG_GRAIN;
            dstd::Result<dstd::Vector<Series>> made =
                cw->windows->eval_admitted(b,
                                           std::min(AGG_GRAIN, cw->rows - b));
            if (!made) {
                failed.note(dstd::Result<void>(made.error()));
                return;
            }
            for (std::size_t j = 0; j < cw->slots.size(); ++j)
                window[cw->slots[j]] = &(*made)[j];
            bytes.fetch_add(kept_value_bytes(measured, window),
                            std::memory_order_relaxed);
            for (std::size_t j = 0; j < cw->slots.size(); ++j)
                window[cw->slots[j]] = nullptr;
        }
    });
    if (failed.error) return *failed.error;
    return bytes.load(std::memory_order_relaxed);
}

dstd::Result<RoomPlan> RoomPlan::with_specs(
    dstd::Span<const AggSpec> specs, dstd::Span<const Series* const> values,
    const AggComputed* computed) const {
    const dstd::Result<std::size_t> made =
        computed_kept_bytes(specs, values, computed);
    if (!made) return made.error();
    RoomPlan out = *this;
    out.table_group = table_group_bytes(specs, keys, values);
    out.spec_count = specs.size();
    out.state = agg_empty_bytes(specs);
    out.kept = dstd::bits::add_sat(kept_value_bytes(specs, values), *made);
    out.items = 0;
    for (const AggSpec& sp : specs) {
        const std::size_t row = row_items_bytes(sp.op);
        if (row == 0 || sp.value_col < 0) continue;
        const Series* v = values[static_cast<std::size_t>(sp.value_col)];
        const std::int64_t count = v != nullptr ? v->length()
                                   : computed != nullptr
                                       ? computed_rows(*computed)
                                       : 0;
        out.items = dstd::bits::add_sat(
            out.items, dstd::bits::mul_sat(static_cast<std::size_t>(count),
                                           row * (AGG_GROWTH_COPIES + 1)));
    }
    return out;
}

// The room plan of a group-by of `specs` over these keys and values.
dstd::Result<RoomPlan> room_plan(dstd::Span<const Series* const> keys,
                                 dstd::Span<const Series* const> values,
                                 dstd::Span<const AggSpec> specs,
                                 const AggComputed* computed) {
    RoomPlan p;
    p.keys = keys.size();
    p.rows = !keys.empty() && keys.front()
                 ? static_cast<std::size_t>(keys.front()->length())
                 : 0;
    std::size_t most = 1;
    for (const Series* k : keys) {
        const std::size_t values_of =
            k ? key_values_most(*k, static_cast<std::int64_t>(p.rows)) : 0;
        most = values_of == 0 ? std::numeric_limits<std::size_t>::max()
                              : dstd::bits::mul_sat(most, values_of);
    }
    p.groups_most = most;
    p.key_text = text_key_bytes(keys);
    return p.with_specs(specs, values, computed);
}

// What a take of `rows` of the key `k` copies: the rows' own text for a
// flat text column, the codes alone for a dictionary, else the whole
// column, and the offsets and bits.
std::size_t take_text_bytes(const Series& k,
                            dstd::Span<const std::int64_t> rows) {
    if (byte_width(k.type())) return 0;
    const dftu_series& h = *k.handle();
    const std::size_t index = rows.size() * 9 + 64;
    // A take of a dictionary keeps its values and takes only its codes.
    if (h.encoding == Encoding::Dictionary) return index;
    const TypeId t = k.type();
    const bool large = t == TypeId::LargeString || t == TypeId::LargeBinary;
    const bool bytes = large || t == TypeId::String || t == TypeId::Binary;
    if (!bytes) return held_bytes(k) + index;
    // A take of views or of a selection writes each row's text in full.
    if (h.encoding != Encoding::Flat || !h.offsets.block()) {
        const TextRows leaf = text_rows(h);
        std::size_t text = rows.size() * 8;
        if (leaf.ok) {
            for (const std::int64_t r : rows) text += leaf.at(r);
            return text + index;
        }
        constexpr std::size_t MOST = std::numeric_limits<std::size_t>::max();
        const std::size_t most = longest_text(h);
        return most != 0 && rows.size() > (MOST - text - index) / most
                   ? MOST
                   : text + rows.size() * most + index;
    }
    std::size_t text = 0;
    auto add = [&](const auto* off) {
        for (const std::int64_t r : rows)
            if (r >= 0) text += static_cast<std::size_t>(off[r + 1] - off[r]);
    };
    if (large)
        add(reinterpret_cast<const std::int64_t*>(h.offsets.data()));
    else
        add(reinterpret_cast<const std::int32_t*>(h.offsets.data()));
    return text + index;
}

// The specs this route folds. A row count comes along with them; alone it
// stays on the drivers.
bool by_ids_takes(const AggSpec& sp) {
    return by_ids_op(sp.op) || sp.op == AggOp::Count;
}

// What the by-id route holds for its own specs past the ids: their output,
// each group's first row and id, and one column's scratch at a time: its
// cells grouped by id (two columns for a co-moment) and a table of the groups
// a chunk.
std::size_t by_ids_room(std::size_t rows, std::size_t groups,
                        std::size_t chunks, std::size_t own_specs,
                        std::size_t keys) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    constexpr std::size_t TABLE_CELL_BYTES =
        2 * sizeof(std::int64_t) + sizeof(CoStat);
    return add_sat(
        add_sat(agg_output_bytes(own_specs, keys, groups, 0),
                mul_sat(groups, GROUP_BOOK_BYTES)),
        add_sat(mul_sat(rows, 2 * sizeof(double)),
                mul_sat(mul_sat(chunks + 1, groups), TABLE_CELL_BYTES)));
}

// Each group's row count. Many groups: the rows add in parallel; few: each
// chunk counts into its own table, at most n cells in all.
dstd::Vector<std::int64_t> group_row_counts(const std::int32_t* gid,
                                            std::int64_t n, std::size_t G,
                                            std::int64_t chunks,
                                            std::int64_t step) {
    dstd::Vector<std::int64_t> cnt(G, 0);
    if (chunks < 2) {
        std::int64_t* c = cnt.data();
        parallel_for(
            n, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t r = b; r < e; ++r)
                    __atomic_fetch_add(&c[gid[static_cast<std::size_t>(r)]], 1,
                                       __ATOMIC_RELAXED);
            });
        return cnt;
    }
    dstd::Vector<std::int64_t> part(static_cast<std::size_t>(chunks) * G, 0);
    parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
        for (std::int64_t c = c0; c < c1; ++c) {
            std::int64_t* t = part.data() + static_cast<std::size_t>(c) * G;
            const std::int64_t e = std::min(n, (c + 1) * step);
            for (std::int64_t r = c * step; r < e; ++r)
                ++t[gid[static_cast<std::size_t>(r)]];
        }
    });
    parallel_for(static_cast<std::int64_t>(G), std::int64_t{1} << 12,
                 [&](std::int64_t g0, std::int64_t g1) {
                     for (std::int64_t g = g0; g < g1; ++g)
                         for (std::int64_t c = 0; c < chunks; ++c)
                             cnt[static_cast<std::size_t>(g)] +=
                                 part[static_cast<std::size_t>(c) * G +
                                      static_cast<std::size_t>(g)];
                 });
    return cnt;
}

// The present cells of value columns grouped by row id: `buf` holds group
// g's cells at start[g] .. start[g + 1], in row order.
struct Grouped {
    dstd::Vector<std::int64_t> start;
    // The parallel scatter writes every cell first: no zero fill.
    Scratch<double> x, y;
};

// Exact quantiles and co-moments by group: each row gets a group id, and each
// group's present cells are read in parallel, grouped by id in row order. The
// groups come in first-seen order; the drivers fold other specs keyed by the
// ids. Nullopt when the shape does not fit.
dstd::Result<dstd::Optional<DataFrame>> group_agg_by_ids(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::String> key_names) {
    using Maybe = dstd::Result<dstd::Optional<DataFrame>>;
    const std::int64_t n = keys.empty() ? 0 : keys[0]->length();
    if (n < BY_IDS_ROWS || n > std::numeric_limits<std::int32_t>::max() ||
        !parallel_backend_installed())
        return Maybe(dstd::nullopt);
    // Only a quantile or a co-moment comes here; the drivers fold the rest.
    if (std::none_of(specs.begin(), specs.end(),
                     [](const AggSpec& sp) { return by_ids_op(sp.op); }))
        return Maybe(dstd::nullopt);
    if (key_names.size() != keys.size()) return Maybe(dstd::nullopt);
    for (const Series* k : keys)
        if (!by_ids_key(*k) || k->length() != n) return Maybe(dstd::nullopt);
    auto numeric = [&](std::int32_t c) {
        return c >= 0 && static_cast<std::size_t>(c) < values.size() &&
               quantile_value(*values[static_cast<std::size_t>(c)]) &&
               values[static_cast<std::size_t>(c)]->length() == n;
    };
    bool only_own = true;
    for (const AggSpec& sp : specs) {
        if (!by_ids_takes(sp)) {
            only_own = false;
            continue;
        }
        if (sp.op == AggOp::Count) continue;
        if (!numeric(sp.value_col)) return Maybe(dstd::nullopt);
        if (co_op(sp.op) && !numeric(sp.by_col)) return Maybe(dstd::nullopt);
        // The co-moments read their columns row by row, not through indices.
        if (co_op(sp.op) &&
            (values[static_cast<std::size_t>(sp.value_col)]->encoding() !=
                 Encoding::Flat ||
             values[static_cast<std::size_t>(sp.by_col)]->encoding() !=
                 Encoding::Flat))
            return Maybe(dstd::nullopt);
        // A bad level, interpolation or form is the drivers' error to give.
        if (sp.op == AggOp::Quantile &&
            (!(sp.param >= 0.0 && sp.param <= 1.0) ||
             sp.interp < Interpolation::Linear ||
             sp.interp > Interpolation::Midpoint ||
             (sp.form != QuantileForm::PandasGroup &&
              sp.form != QuantileForm::Numpy)))
            return Maybe(dstd::nullopt);
    }
    // The drivers would gather a selection for the other specs and this
    // route would read it again: mixed specs take the gathered inputs.
    auto selection = [](const Series* c) {
        return c && c->encoding() == Encoding::Selection;
    };
    if (!only_own && (std::any_of(keys.begin(), keys.end(), selection) ||
                      std::any_of(values.begin(), values.end(), selection)))
        return Maybe(dstd::nullopt);
    // The output columns are found by name, so every name must be distinct.
    for (const dstd::String& k : key_names)
        if (k == BY_IDS_ID) return Maybe(dstd::nullopt);
    for (std::size_t s = 0; s < specs.size(); ++s) {
        if (specs[s].out == BY_IDS_ID) return Maybe(dstd::nullopt);
        for (const dstd::String& k : key_names)
            if (k == specs[s].out) return Maybe(dstd::nullopt);
        for (std::size_t t = s + 1; t < specs.size(); ++t)
            if (specs[t].out == specs[s].out) return Maybe(dstd::nullopt);
    }

    const auto threads =
        static_cast<std::int64_t>(std::max<std::size_t>(1, parallel_threads()));
    std::size_t groups = 0;
    IdVector gid;
    RowVector dense_first;
    const bool capped = memory::explicit_hard_cap() != 0;
    {
        // The numbering's parts, keys, local and global ids, row lists and
        // first rows, at most this many bytes a row, are admitted first. Its
        // tables are a part's rows each, one part a thread at a time.
        constexpr std::size_t ID_BYTES = 64;
        const std::size_t need = static_cast<std::size_t>(n) * ID_BYTES;
        memory::Reservation ids_room;
        if (capped) {
            ids_room = memory::detail::current_pool().try_reserve(need);
            if (!ids_room) return by_ids_out_of_memory(need);
        }
        dstd::Vector<const dftu_series*> handles;
        for (const Series* k : keys) handles.push_back(k->handle());
        DFTRACER_UTILS_TRY(
            const bool is_numbered,
            key_group_ids(handles, n, gid, groups, &dense_first, true));
        if (!is_numbered) return Maybe(dstd::nullopt);
    }
    const auto G = groups;
    // Per-chunk tables of groups cost chunks * groups words; at most n. The
    // count does not depend on the threads, so the co-moments that merge
    // chunk by chunk have the same bits for every thread count.
    constexpr std::int64_t MAX_CHUNKS = 64;
    constexpr std::int64_t MIN_DIRECT = 16;
    std::int64_t chunks = std::min<std::int64_t>(
        MAX_CHUNKS, (n + (std::int64_t{1} << 16) - 1) >> 16);
    chunks = std::max<std::int64_t>(
        1, std::min<std::int64_t>(
               chunks,
               n / std::max<std::int64_t>(1, static_cast<std::int64_t>(G))));
    const std::int64_t step = (n + chunks - 1) / chunks;
    // This route's own specs' room, admitted once the ids are made and, with
    // other specs, once the drivers folded those: the drivers admit theirs.
    memory::Reservation own_room;
    auto admit_own = [&]() -> dstd::Result<void> {
        const std::size_t own = static_cast<std::size_t>(
            std::count_if(specs.begin(), specs.end(), by_ids_takes));
        dstd::Result<memory::Reservation> admitted = admit(
            by_ids_room(static_cast<std::size_t>(n), G,
                        static_cast<std::size_t>(chunks), own, keys.size()));
        if (!admitted) return admitted.error();
        own_room = std::move(*admitted);
        return {};
    };
    DataFrame out;
    IdGroups og;
    DataFrame leftover;
    if (only_own) {
        if (dstd::Result<void> admitted = admit_own(); !admitted)
            return admitted.error();
        og.first = std::move(dense_first);
        if (og.first.empty()) {
            DFTRACER_UTILS_TRY(og.first, first_rows_of_ids(gid, G));
        }
    } else {
        // The drivers fold the other specs by the ids, one key column of
        // them over the ids' own buffer, so the keys are not hashed a second
        // time. The drivers' groups come in their own order; each id names
        // its first row.
        auto* id_handle = new dftu_series();
        id_handle->type = TypeId::Int32;
        id_handle->encoding = Encoding::Flat;
        id_handle->length = n;
        id_handle->data = borrow_buffer(
            gid.data(), static_cast<std::size_t>(n) * sizeof(std::int32_t),
            dstd::SharedPtr<const void>{});
        const Series id_col{id_handle};
        const dstd::Vector<const Series*> id_keys{&id_col};
        const dstd::String id_name{BY_IDS_ID};
        dstd::Vector<AggSpec> rest;
        for (const AggSpec& sp : specs)
            if (!by_ids_takes(sp)) rest.push_back(sp);
        // The drivers get only the columns their specs name: the columns
        // this route reads by id stay out of their gathers.
        dstd::Vector<std::int32_t> moved(values.size(), -1);
        dstd::Vector<const Series*> named;
        auto name_col = [&](std::int32_t& c) {
            if (c < 0) return;
            std::int32_t& at = moved[static_cast<std::size_t>(c)];
            if (at < 0) {
                at = static_cast<std::int32_t>(named.size());
                named.push_back(values[static_cast<std::size_t>(c)]);
            }
            c = at;
        };
        for (AggSpec& sp : rest) {
            name_col(sp.value_col);
            name_col(sp.by_col);
            for (std::int32_t& a : sp.args) name_col(a);
        }
        dstd::Result<DataFrame> folded = group_agg_impl(
            id_keys, named, std::move(rest),
            dstd::Span<const dstd::String>(&id_name, 1), nullptr);
        if (!folded) return folded.error();
        leftover = std::move(*folded);
        if (dstd::Result<void> admitted = admit_own(); !admitted)
            return admitted.error();
        const Series& ids = leftover.columns.front();
        // The folds key a narrow number by its 64-bit form, the others by its
        // own type.
        const bool wide_ids = ids.type() == TypeId::Int64;
        if ((!wide_ids && ids.type() != TypeId::Int32) ||
            ids.encoding() != Encoding::Flat)
            return Maybe(dstd::nullopt);
        if (dense_first.empty()) {
            DFTRACER_UTILS_TRY(dense_first, first_rows_of_ids(gid, G));
        }
        dstd::Vector<std::int64_t> first_of(G, -1);
        for (const std::int64_t r : dense_first)
            first_of[static_cast<std::size_t>(
                gid[static_cast<std::size_t>(r)])] = r;
        og.first.resize(static_cast<std::size_t>(ids.length()));
        for (std::size_t j = 0; j < og.first.size(); ++j) {
            const auto id = wide_ids ? ids.data<std::int64_t>()[j]
                                     : ids.data<std::int32_t>()[j];
            og.first[j] = first_of[static_cast<std::size_t>(id)];
            if (og.first[j] < 0) return Maybe(dstd::nullopt);
        }
    }
    for (std::size_t k = 0; k < keys.size(); ++k) {
        out.names.push_back(dstd::SharedString{key_names[k]});
        const std::size_t text = take_text_bytes(*keys[k], og.first);
        memory::Reservation text_room;
        if (capped && text != 0) {
            text_room = memory::detail::current_pool().try_reserve(text);
            if (!text_room) return by_ids_out_of_memory(text);
        }
        Series key = take_view_text(*keys[k], og.first);
        if (!key.valid()) {
            DFTRACER_UTILS_TRY(key, try_take(*keys[k]->handle(), og.first));
        }
        if (key.encoding() == Encoding::Selection) {
            DFTRACER_UTILS_TRY(key, try_materialize(*key.handle()));
        }
        DFTRACER_UTILS_TRY(Series column, group_key_column(std::move(key)));
        out.columns.push_back(std::move(column));
    }
    // A column a spec in order: the drivers' own, or a place for what the
    // ids give below.
    std::size_t next = 1;
    for (const AggSpec& sp : specs) {
        if (only_own || by_ids_takes(sp)) {
            out.names.push_back(dstd::SharedString{sp.out});
            out.columns.push_back(Series{});
            continue;
        }
        out.names.push_back(std::move(leftover.names[next]));
        out.columns.push_back(std::move(leftover.columns[next]));
        ++next;
    }
    og.id.resize(og.first.size());
    parallel_for(static_cast<std::int64_t>(og.first.size()),
                 std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
                     for (std::int64_t j = b; j < e; ++j)
                         og.id[static_cast<std::size_t>(j)] =
                             gid[static_cast<std::size_t>(
                                 og.first[static_cast<std::size_t>(j)])];
                 });
    const auto ng = static_cast<std::int64_t>(og.id.size());
    const std::int64_t grain = std::max<std::int64_t>(1, ng / (16 * threads));
    auto column_of = [&](dstd::StringView name) -> std::int64_t {
        for (std::size_t c = 0; c < out.names.size(); ++c)
            if (out.names[c] == name) return static_cast<std::int64_t>(c);
        return -1;
    };
    auto validity_of = [](const dftu_series& h) -> const std::uint8_t* {
        return h.validity.block() ? h.validity.data() : nullptr;
    };

    // The present cells of `vc` (and of `bc`, when given, as pairs on the
    // rows where both are present), grouped by id in row order.
    auto group_cells = [&](const Series& vc, const Series* bc) {
        const FlatRows rv = flat_rows(*vc.handle());
        const std::uint8_t* mv = validity_of(*rv.base);
        // A pair's columns are FLAT (co ops refuse a SELECTION), so `mv`
        // and `mb` are read by row.
        const std::uint8_t* mb = bc ? validity_of(*bc->handle()) : nullptr;
        // pos[c * G + g]: where chunk c writes its next cell of group g.
        dstd::Vector<std::int64_t> pos(static_cast<std::size_t>(chunks) * G, 0);
        parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
            for (std::int64_t c = c0; c < c1; ++c) {
                std::int64_t* cnt =
                    pos.data() + static_cast<std::size_t>(c) * G;
                const std::int64_t e = std::min(n, (c + 1) * step);
                for (std::int64_t r = c * step; r < e; ++r)
                    if (row_present(rv, mv, r) && bit_set(mb, r))
                        ++cnt[gid[static_cast<std::size_t>(r)]];
            }
        });
        Grouped out_cells;
        out_cells.start.assign(G + 1, 0);
        std::int64_t total = 0;
        for (std::size_t g = 0; g < G; ++g) {
            out_cells.start[g] = total;
            for (std::int64_t c = 0; c < chunks; ++c) {
                std::int64_t& p = pos[static_cast<std::size_t>(c) * G + g];
                const std::int64_t k = p;
                p = total;
                total += k;
            }
        }
        out_cells.start[G] = total;
        out_cells.y.resize(static_cast<std::size_t>(total));
        if (bc) out_cells.x.resize(static_cast<std::size_t>(total));
        // The pairs' second scatter starts from the same places.
        dstd::Vector<std::int64_t> pos_x;
        if (bc) pos_x = pos;
        parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
            for (std::int64_t c = c0; c < c1; ++c) {
                const std::int64_t b = c * step;
                const std::int64_t e = std::min(n, (c + 1) * step);
                const auto at = static_cast<std::size_t>(c) * G;
                scatter_column(vc, mb, gid.data(), b, e, pos.data() + at,
                               out_cells.y.data());
                if (bc)
                    scatter_column(*bc, mv, gid.data(), b, e, pos_x.data() + at,
                                   out_cells.x.data());
            }
        });
        return out_cells;
    };

    dstd::Vector<std::int32_t> done_cols;
    for (const AggSpec& sp : specs) {
        if (sp.op != AggOp::Quantile) continue;
        if (std::find(done_cols.begin(), done_cols.end(), sp.value_col) !=
            done_cols.end())
            continue;
        done_cols.push_back(sp.value_col);
        Grouped cells = group_cells(
            *values[static_cast<std::size_t>(sp.value_col)], nullptr);
        // Each output group's quantiles, for every spec on this column.
        for (const AggSpec& q : specs) {
            if (q.op != AggOp::Quantile || q.value_col != sp.value_col)
                continue;
            const std::int64_t oc = column_of(q.out);
            if (oc < 0) return Maybe(dstd::nullopt);
            dstd::Vector<double> v(static_cast<std::size_t>(ng), 0.0);
            dstd::Vector<std::uint8_t> valid(
                (static_cast<std::size_t>(ng) + 7) / 8, 0);
            parallel_for(ng, grain, [&](std::int64_t g0, std::int64_t g1) {
                for (std::int64_t r = g0; r < g1; ++r) {
                    const auto g = static_cast<std::size_t>(
                        og.id[static_cast<std::size_t>(r)]);
                    const std::int64_t at = cells.start[g];
                    const std::int64_t len = cells.start[g + 1] - at;
                    if (len == 0) continue;
                    v[static_cast<std::size_t>(r)] = select_quantile(
                        dstd::Span<double>(cells.y.data() + at,
                                           static_cast<std::size_t>(len)),
                        q.param, q.interp, q.form);
                }
            });
            for (std::int64_t r = 0; r < ng; ++r) {
                const auto g = static_cast<std::size_t>(
                    og.id[static_cast<std::size_t>(r)]);
                if (cells.start[g + 1] > cells.start[g])
                    valid[static_cast<std::size_t>(r) >> 3] |=
                        static_cast<std::uint8_t>(1u << (r & 7));
            }
            out.columns[static_cast<std::size_t>(oc)] =
                Series::flat_f64(v.data(), ng, valid.data());
        }
    }

    const bool counting =
        std::any_of(specs.begin(), specs.end(),
                    [](const AggSpec& sp) { return sp.op == AggOp::Count; });
    if (counting) {
        const dstd::Vector<std::int64_t> rows =
            group_row_counts(gid.data(), n, G, chunks, step);
        const auto rows_of = [&](std::int64_t r) {
            return rows[static_cast<std::size_t>(
                og.id[static_cast<std::size_t>(r)])];
        };
        DFTRACER_UTILS_TRY(const Series counts, try_entry([&] {
                               return dftu_int64_column(ng, rows_of);
                           }));
        for (const AggSpec& q : specs) {
            if (q.op != AggOp::Count) continue;
            const std::int64_t oc = column_of(q.out);
            if (oc < 0) return Maybe(dstd::nullopt);
            out.columns[static_cast<std::size_t>(oc)] =
                Series{dftu_series_share(counts.handle())};
        }
    }

    dstd::Vector<dstd::Pair<std::int32_t, std::int32_t>> done_pairs;
    for (const AggSpec& sp : specs) {
        if (!co_op(sp.op)) continue;
        const dstd::Pair<std::int32_t, std::int32_t> key{sp.value_col,
                                                         sp.by_col};
        if (std::find(done_pairs.begin(), done_pairs.end(), key) !=
            done_pairs.end())
            continue;
        done_pairs.push_back(key);
        // x is the by column and y the value column, as the CoStat slots.
        const Series& yc = *values[static_cast<std::size_t>(sp.value_col)];
        const Series& xc = *values[static_cast<std::size_t>(sp.by_col)];
        dstd::Vector<CoStat> stats(static_cast<std::size_t>(ng));
        auto per_group = [&](auto fill) {
            parallel_for(ng, grain, [&](std::int64_t g0, std::int64_t g1) {
                for (std::int64_t r = g0; r < g1; ++r)
                    fill(stats[static_cast<std::size_t>(r)],
                         static_cast<std::size_t>(
                             og.id[static_cast<std::size_t>(r)]));
            });
        };
        // Few groups: each chunk adds its rows into its own co-moments and
        // the chunks merge in row order, with no grouped buffer. A table of
        // co-moments per chunk is 8 words a group, at most n words in all.
        const std::int64_t direct = std::min<std::int64_t>(
            chunks,
            n / std::max<std::int64_t>(1, 8 * static_cast<std::int64_t>(G)));
        if (direct >= std::min<std::int64_t>(MIN_DIRECT, chunks) &&
            co_direct_type(yc, xc)) {
            const std::int64_t dstep = (n + direct - 1) / direct;
            dstd::Vector<CoStat> part(static_cast<std::size_t>(direct) * G);
            parallel_for(direct, 1, [&](std::int64_t c0, std::int64_t c1) {
                for (std::int64_t c = c0; c < c1; ++c)
                    co_accumulate(
                        yc, xc, gid.data(), c * dstep,
                        std::min(n, (c + 1) * dstep),
                        part.data() + static_cast<std::size_t>(c) * G);
            });
            per_group([&](CoStat& c, std::size_t g) {
                for (std::int64_t ch = 0; ch < direct; ++ch)
                    c.merge(part[static_cast<std::size_t>(ch) * G + g]);
            });
        } else {
            Grouped cells = group_cells(yc, &xc);
            per_group([&](CoStat& c, std::size_t g) {
                for (std::int64_t i = cells.start[g]; i < cells.start[g + 1];
                     ++i)
                    c.add(cells.x[static_cast<std::size_t>(i)],
                          cells.y[static_cast<std::size_t>(i)]);
            });
        }
        for (const AggSpec& q : specs) {
            if (!co_op(q.op) || q.value_col != sp.value_col ||
                q.by_col != sp.by_col)
                continue;
            const std::int64_t oc = column_of(q.out);
            if (oc < 0) return Maybe(dstd::nullopt);
            dstd::Vector<double> v(static_cast<std::size_t>(ng), 0.0);
            for (std::int64_t r = 0; r < ng; ++r)
                v[static_cast<std::size_t>(r)] =
                    co_readout(q.op, stats[static_cast<std::size_t>(r)]);
            out.columns[static_cast<std::size_t>(oc)] =
                Series::flat_f64(v.data(), ng);
        }
    }
    return Maybe(std::move(out));
}

// The bytes `c` made FLAT takes, about: from the mean row of what it reads,
// with no row read.
double flat_estimate(const Series& c) {
    const dftu_series& h = *c.handle();
    const auto rows = static_cast<double>(h.length);
    if (const dstd::Optional<std::size_t> w =
            byte_width(h.type, h.fixed_size()))
        return rows * static_cast<double>(*w);
    if (h.encoding == Encoding::Constant)
        return rows * static_cast<double>(held_bytes(c));
    const dftu_series& from = h.child() ? *h.child() : h;
    return rows *
           static_cast<double>(held_bytes(Series{dftu_series_share(&from)})) /
           static_cast<double>(std::max<std::int64_t>(from.length, 1));
}

// The flat copies of a group-by's inputs past this many bytes are made a
// window at a time.
std::uint64_t whole_copy_limit() {
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::uint64_t set = agg_window_probe().copy_limit.load())
        return set;
#endif
    return memory::resolve_spill_budget(0) / share::SPILL_STATE;
}

// The rows a sample of a frame folds.
constexpr std::int64_t PROBE_ROWS = AGG_GRAIN / 8;

// The bytes that `lanes` folds of a group-by of `n` rows hold in all, about,
// from a fold of rows all over the frame. It takes more rows while its state
// keeps to a share of the budget. Nothing when a few hundred rows do not, and 0
// when the rows give an error, which the group-by itself then reports.
dstd::Optional<double> state_estimate(dstd::Span<const Series* const> keys,
                                      dstd::Span<const Series* const> values,
                                      dstd::Span<const AggSpec> specs,
                                      const AggComputed* computed,
                                      std::int64_t n, std::int64_t lanes) {
    constexpr std::int64_t FIRST_ROWS = 16;
    constexpr std::int64_t FEW_ROWS = 256;
    constexpr double FEW_PAIRS = 8;
    const std::uint64_t most = memory::resolve_spill_budget(0) / share::CHUNK;
    const dstd::Result<memory::Reservation> object_room =
        admit_tables(object_bytes(keys, values, specs));
    if (!object_room) return dstd::nullopt;
    const dstd::Result<memory::Reservation> state_room =
        admit_tables(agg_empty_bytes(specs));
    if (!state_room) return dstd::nullopt;

    // The keys, the values and the inputs of the roots. The fold reads those
    // in `taken`, each once.
    const auto roots =
        computed != nullptr ? computed->roots : dstd::Span<const Expr>{};
    dstd::Vector<const Series*> columns(keys.begin(), keys.end());
    columns.insert(columns.end(), values.begin(), values.end());
    const std::size_t first_input = columns.size();
    if (computed != nullptr)
        columns.insert(columns.end(), computed->inputs.begin(),
                       computed->inputs.end());
    dstd::Vector<const Series*> taken;
    dstd::Vector<Series> read;
    for (std::size_t i = 0; i < columns.size(); ++i) {
        const auto reads = [&](const Expr& e) {
            return expr_references(e,
                                   static_cast<std::int32_t>(i - first_input));
        };
        if (columns[i] == nullptr ||
            (i >= first_input &&
             std::none_of(roots.begin(), roots.end(), reads)) ||
            std::find(taken.begin(), taken.end(), columns[i]) != taken.end())
            continue;
        taken.push_back(columns[i]);
        read.push_back(columns[i]->share());
    }

    // Drawn at random, as estimate_groups expects: rows at even steps meet each
    // run of a sorted key once, which looks like keys that never repeat.
    const auto hash = [](std::int64_t i) {
        return dstd::hash::splitmix64(static_cast<std::uint64_t>(i));
    };
    dstd::Vector<std::int64_t> at(
        static_cast<std::size_t>(std::min(n, PROBE_ROWS)));
    std::iota(at.begin(), at.end(), std::int64_t{0});
    if (n > PROBE_ROWS)
        for (std::int64_t& row : at)
            row = static_cast<std::int64_t>(hash(row) %
                                            static_cast<std::uint64_t>(n));
    else
        std::sort(at.begin(), at.end(), [&](std::int64_t a, std::int64_t b) {
            return hash(a) < hash(b);
        });

    AggStatePtr st = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    const auto fold = [&](dstd::Span<const std::int64_t> rows,
                          std::int64_t base,
                          std::size_t bytes) -> dstd::Result<void> {
        dstd::Vector<Series> picked;
        picked.reserve(read.size());
        {
            const dstd::Result<memory::Reservation> room = admit_tables(bytes);
            if (!room) return room.error();
            for (const Series& c : read) {
                DFTRACER_UTILS_TRY(Series some_rows,
                                   try_take(*c.handle(), rows));
                if (!some_rows.valid()) return table_out_of_memory(bytes);
                picked.push_back(std::move(some_rows));
            }
        }
        dstd::Vector<const Series*> some = columns;
        for (const Series*& c : some) {
            const auto it = std::find(taken.begin(), taken.end(), c);
            if (it != taken.end())
                c = &picked[static_cast<std::size_t>(it - taken.begin())];
        }
        const auto from = dstd::Span<const Series* const>(some);
        const auto count = static_cast<std::int64_t>(rows.size());
        const AggComputed part{roots, from.subspan(first_input), count};
        const auto windows = compile_computed(&part);
        if (!windows) return windows.error();
        Window w;
        const dstd::Result<void> loaded = load_window(
            from.first(keys.size()), from.subspan(keys.size(), values.size()),
            *windows, 0, count, w);
        if (!loaded) return loaded.error();
        const dstd::Result<memory::Reservation> room =
            admit_tables(fold_room(*st, count, w));
        if (!room) return room.error();
        const memory::detail::GrantedScope granted;
        agg_set_row_base(*st, base);
        return agg_accumulate(*st, w.keys, w.values);
    };
    // As many rows again each time, for which the state grows as much again.
    std::int64_t picks = 0;
    double grown = 0;
    const auto probes = static_cast<std::int64_t>(at.size());
    while (picks < probes && agg_approx_bytes(*st) <= most / 2) {
        const std::int64_t rows =
            std::min(std::max(picks, FIRST_ROWS), probes - picks);
        const auto part = dstd::Span<std::int64_t>(at).subspan(
            static_cast<std::size_t>(picks), static_cast<std::size_t>(rows));
        // A take of rows that ascend joins no chunks.
        std::sort(part.begin(), part.end());
        const std::size_t bytes = gathered_bytes(read, part);
        if (bytes > most) break;
        const std::size_t items = agg_item_bytes(*st);
        const dstd::Result<void> folded = fold(part, picks, bytes);
        if (!folded) {
            // The state can hold some groups of the part already.
            if (folded.error().condition() == dstd::Condition::OutOfMemory)
                return dstd::nullopt;
            return 0.0;
        }
        // A top value can leave for a shorter one.
        grown =
            static_cast<double>(std::max(agg_item_bytes(*st), items) - items) /
            static_cast<double>(rows);
        picks += rows;
    }
    if (picks < std::min(probes, FEW_ROWS)) return dstd::nullopt;
    const std::size_t items = agg_item_bytes(*st);
    std::size_t ranked = 0;
    for (const dstd::Vector<double>& v : st->qv)
        ranked += v.capacity() * sizeof(double);
    const double group =
        static_cast<double>(agg_approx_bytes(*st) - items - ranked) /
        static_cast<double>(st->ngroups());
    std::size_t seen = st->ngroups();
    if (picks < n) {
        const auto groups_of = [&](std::uint64_t rows) {
            return static_cast<double>(
                std::count(st->counts.begin(), st->counts.end(), rows));
        };
        const double once = groups_of(1);
        const double twice = groups_of(2);
        seen = estimate_groups(static_cast<double>(seen), once, twice, n);
        // Few pairs say little: one common key can hide keys that never
        // repeat. A row then brings a new group as often as a row of the sample
        // is alone in its group.
        if (twice < FEW_PAIRS)
            seen = std::max(seen, static_cast<std::size_t>(
                                      once / static_cast<double>(picks) *
                                      static_cast<double>(n)));
    }
    const auto groups = static_cast<double>(
        lanes == 1 ? seen : lanes * lane_groups(seen, n / lanes));
    // An exact quantile keeps each row's value, in arrays up to twice as long.
    const double kept = 2.0 * sizeof(double) * static_cast<double>(st->n_qv) *
                        static_cast<double>(n);
    // Lists go on as the last rows of the sample did, and a set that has all
    // its values stays as it is.
    return groups * group + kept + static_cast<double>(items) +
           grown * static_cast<double>(n - picks);
}

// Whether windows are worth it over a flat copy of `copy` bytes. A copy that
// fits the budget is the faster way, so the lanes must hold less than half of
// it.
bool windows_pay(dstd::Span<const Series* const> keys,
                 dstd::Span<const Series* const> values,
                 dstd::Span<const AggSpec> specs, double copy) {
#if DFTRACER_UTILS_TEST_PROBES
    if (agg_window_probe().any_state.load()) return true;
#endif
    const bool fits =
        copy <= static_cast<double>(memory::resolve_spill_budget(0));
    // A view that no window can cut joins its whole child at each window.
    auto whole_child = [](const Series* c) {
        return c != nullptr && c->encoding() != Encoding::Flat &&
               c->encoding() != Encoding::Chunked && !windowed_view(*c);
    };
    if (std::any_of(keys.begin(), keys.end(), whole_child) ||
        std::any_of(values.begin(), values.end(), whole_child))
        return false;
    // An exact quantile sends every column of a window through the row loop.
    if (fits && std::any_of(specs.begin(), specs.end(), [](const AggSpec& s) {
            return s.op == AggOp::Quantile;
        }))
        return false;
    if (keys.front()->length() <= PROBE_ROWS || agg_specs_serial(specs))
        return true;
    const dstd::Optional<double> state = state_estimate(
        keys, values, specs, nullptr, keys.front()->length(), LANES);
    return !state || *state < (fits ? copy / 2 : copy);
}

// The group-by in the lanes, the views made FLAT a window at a time.
dstd::Result<DataFrame> group_agg_by_window(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::String> key_names) {
#if DFTRACER_UTILS_TEST_PROBES
    agg_window_probe().runs.fetch_add(1);
#endif
    const dstd::Result<memory::Reservation> object_room =
        admit_tables(object_bytes(keys, values, specs));
    if (!object_room) return object_room.error();
    dstd::Result<AggStatePtr> state = group_agg_lanes(
        keys, values, dstd::Vector<AggSpec>(specs.begin(), specs.end()),
        nullptr, true);
    if (!state) return state.error();
    dstd::Result<memory::Reservation> room{memory::Reservation{}};
    if (memory::explicit_hard_cap() != 0) {
        AggOutputBytes output(**state, key_names);
        output.add_all();
        room = admit_tables(output.bytes());
        if (!room) return room.error();
    }
    const memory::detail::GrantedScope granted;
    return agg_finalize(**state, key_names);
}

dstd::Result<DataFrame> group_agg_impl(dstd::Span<const Series* const> keys,
                                       dstd::Span<const Series* const> values,
                                       dstd::Vector<AggSpec> specs,
                                       dstd::Span<const dstd::String> key_names,
                                       const AggComputed* computed) {
    // The by-id route reads a SELECTION over a FLAT column through its
    // indices, so a frame filter's columns go there with no gather. It is
    // the first route the fold below tries, so the route does not change.
    const bool no_roots =
        computed == nullptr ||
        std::none_of(computed->roots.begin(), computed->roots.end(),
                     [](const Expr& e) { return e.valid(); });
    auto selection = [](const Series* c) {
        return c && c->encoding() == Encoding::Selection;
    };
    if (no_roots && !keys.empty() &&
        (std::any_of(keys.begin(), keys.end(), selection) ||
         std::any_of(values.begin(), values.end(), selection))) {
        dstd::Result<dstd::Optional<DataFrame>> q =
            group_agg_by_ids(keys, values, specs, key_names);
        if (!q) return q.error();
        if (*q) return std::move(**q);
    }
    // The views gathered below are admitted first. Copies that are large, or
    // that a hard cap refuses, are made a window at a time where they can be.
    bool can_window = false;
    double about = 0;
    auto each_view = [&](auto&& visit) {
        for (const Series* c : keys)
            if (!stays_whole(c, true)) visit(*c, true);
        for (const Series* c : values)
            if (!stays_whole(c, false)) visit(*c, false);
    };
    auto gathered = [&] {
        std::size_t need = 0;
        each_view([&](const Series& c, bool key) {
            need = dstd::bits::add_sat(need, gather_bytes(c, key));
        });
        return need;
    };
    if (no_roots && !keys.empty() && keys.front()->length() > 0)
        each_view([&](const Series& c, bool key) {
            can_window = can_window || windowed_view(c);
            const std::size_t ref = key ? ref_row_bytes(c) : 0;
            about += ref != 0 ? static_cast<double>(c.length()) *
                                    static_cast<double>(ref)
                              : flat_estimate(c);
        });
    const bool capped = memory::explicit_hard_cap() != 0;
    auto large = [&] {
        const std::uint64_t limit = whole_copy_limit();
        return about > static_cast<double>(limit) && gathered() > limit &&
               windows_pay(keys, values, specs, about);
    };
    if (can_window && large()) {
        dstd::Result<DataFrame> out =
            group_agg_by_window(keys, values, specs, key_names);
        // Many groups can take more in the lanes than the copy does.
        if (out || !capped ||
            out.error().condition() != dstd::Condition::OutOfMemory)
            return out;
#if DFTRACER_UTILS_TEST_PROBES
        agg_window_probe().fallbacks.fetch_add(1);
#endif
        can_window = false;
    }
    memory::Reservation gather_room;
    if (capped) {
        const std::size_t need = dstd::bits::add_sat(
            gathered(), decimal_cast_bytes(specs, values, true));
        gather_room = memory::detail::current_pool().try_reserve(need);
        if (!gather_room)
            return can_window
                       ? group_agg_by_window(keys, values, specs, key_names)
                       : by_ids_out_of_memory(need);
    }
    dstd::Vector<Series> joined;
    joined.reserve(keys.size() + values.size());
    Picked picked;
    for (const dstd::Vector<const Series*>& group :
         index_groups(keys, values, false))
        DFTRACER_UTILS_TRY_VOID(
            named("group_by", picked.take(group, 0, group.front()->length())));
    auto flat = [&](dstd::Span<const Series* const> in,
                    bool key) -> dstd::Result<dstd::Vector<const Series*>> {
        dstd::Vector<const Series*> out;
        out.reserve(in.size());
        for (const Series* c : in) {
            if (const Series* rows = picked.find(c)) {
                out.push_back(rows);
                continue;
            }
            // A chunked column stays in its chunks: the drivers fold it a
            // window at a time. Any other view is gathered once here, in
            // place of once per driver below: the accumulator reads FLAT
            // columns, and keys held by reference.
            if (!stays_whole(c, key)) {
                DFTRACER_UTILS_TRY(Series one,
                                   named("group_by", flat_or_ref(*c, key)));
                joined.push_back(std::move(one));
                c = &joined.back();
            }
            out.push_back(c);
        }
        return out;
    };
    const dstd::Result<dstd::Vector<const Series*>> keys_flat =
        flat(keys, true);
    if (!keys_flat) return keys_flat.error();
    dstd::Result<dstd::Vector<const Series*>> values_flat = flat(values, false);
    if (!values_flat) return values_flat.error();
    // Cast once here, not in each window the accumulator folds.
    dstd::Vector<Series> as_f64;
    as_f64.reserve(values_flat->size());
    for (std::size_t i = 0; i < values_flat->size(); ++i) {
        const Series*& c = (*values_flat)[i];
        if (c != nullptr &&
            agg_decimal_as_f64(specs, static_cast<std::int32_t>(i),
                               c->type())) {
            DFTRACER_UTILS_TRY(
                Series one, named("group_by", try_cast(*c, TypeId::Float64)));
            as_f64.push_back(std::move(one));
            c = &as_f64.back();
        }
    }
    // The gathers and casts are made: the heap counts them now.
    gather_room.release();
    const dstd::Vector<const Series*>& flat_keys = *keys_flat;
    const dstd::Vector<const Series*>& flat_values = *values_flat;
    const bool none_computed = no_roots;
    // The drivers that fold row by row, fastest first.
    auto fold = [&](dstd::Vector<AggSpec> todo) -> dstd::Result<DataFrame> {
        if (none_computed) {
            dstd::Result<dstd::Optional<DataFrame>> q =
                group_agg_by_ids(flat_keys, flat_values, todo, key_names);
            if (!q) return q.error();
            if (*q) return std::move(**q);
        }
        // Under a hard cap each route below admits its room from one plan
        // before it runs.
        dstd::Optional<RoomPlan> plan;
        if (memory::explicit_hard_cap() != 0) {
            dstd::Result<RoomPlan> made =
                room_plan(flat_keys, flat_values, todo, computed);
            if (!made) return made.error();
            plan = std::move(*made);
        }
        const RoomPlan* room = plan ? &*plan : nullptr;
        dstd::Result<dstd::Optional<DataFrame>> batched = group_agg_in_batches(
            flat_keys, flat_values, todo, key_names, computed, room);
        if (!batched) return batched.error();
        if (*batched) return std::move(**batched);
        return group_agg_whole(flat_keys, flat_values, std::move(todo),
                               key_names, 0, computed, nullptr, room);
    };
    if (flat_keys.empty() && none_computed && !flat_values.empty() &&
        flat_values.front() != nullptr && flat_values.front()->length() > 0) {
        DFTRACER_UTILS_TRY(
            DataFrame whole,
            keyless_agg(flat_values, specs, flat_values.front()->length()));
        dstd::Vector<AggSpec> rest;
        for (std::size_t i = 0; i < specs.size(); ++i)
            if (!whole.columns[i].valid()) rest.push_back(specs[i]);
        if (rest.empty()) return whole;
        if (rest.size() < specs.size()) {
            // The fold answers only the specs the kernels could not.
            dstd::Result<DataFrame> folded = fold(std::move(rest));
            if (!folded) return folded.error();
            std::size_t next = 0;
            for (Series& c : whole.columns)
                if (!c.valid()) c = std::move(folded->columns[next++]);
            return whole;
        }
    }
    return fold(std::move(specs));
}

// The by-id and lane folds key a narrow number by its 64-bit form too. Each
// key column keeps its input type, as polars does and the plan schema says.
dstd::Result<DataFrame> keep_key_types(dstd::Span<const Series* const> keys,
                                       dstd::Result<DataFrame> out) {
    if (!out) return out;
    dstd::Vector<TypeId> types;
    for (const Series* k : keys)
        types.push_back(k == nullptr ? TypeId::Unknown : k->type());
    DFTRACER_UTILS_TRY_VOID(narrow_group_keys(types, *out));
    return out;
}

// A partial sum can pass the largest double where the rows in order do not
// (1e308 twice, then -1e308 twice). An inf or NaN result over finite cells is
// summed again in two exact parts, the cells under a limit and the others
// times 2**-64, then joined, so no partial passes the largest double.
struct FloatSum {
    std::size_t spec;  // its place among the specs, and in the result
    AggOp op;
    std::int32_t value_col;
};

bool is_f64_column(dstd::Span<const Series* const> values, std::int32_t col) {
    if (col < 0 || static_cast<std::size_t>(col) >= values.size()) return false;
    const Series* v = values[static_cast<std::size_t>(col)];
    return v != nullptr && v->valid() && v->type() == TypeId::Float64;
}

// The sums and means over a Float64 column, or over a computed value, whose
// type is known once it is made.
dstd::Vector<FloatSum> float_sums(dstd::Span<const AggSpec> specs,
                                  dstd::Span<const Series* const> values,
                                  const AggComputed* computed = nullptr) {
    dstd::Vector<FloatSum> out;
    for (std::size_t i = 0; i < specs.size(); ++i) {
        const AggSpec& sp = specs[i];
        if ((sp.op != AggOp::Sum && sp.op != AggOp::Mean) || sp.value_col < 0 ||
            static_cast<std::size_t>(sp.value_col) >= values.size())
            continue;
        const auto col = static_cast<std::size_t>(sp.value_col);
        const bool made = values[col] == nullptr && computed != nullptr &&
                          col < computed->roots.size() &&
                          computed->roots[col].valid();
        if (made || is_f64_column(values, sp.value_col))
            out.push_back(FloatSum{i, sp.op, sp.value_col});
    }
    return out;
}

// The largest finite magnitude among the valid cells of a Float64 column, each
// read in place whatever the layout: no column is built.
double finite_peak(const dftu_series& v) {
    if (v.is_chunked()) {
        double peak = 0.0;
        for (const dftu_nested& c : v.nested)
            peak = std::max(peak, finite_peak(*c.series));
        return peak;
    }
    if (v.encoding != Encoding::Flat) {
        const ColumnCells<double> rows(v);
        return rows.read([&](auto at) {
            double peak = 0.0;
            for (std::int64_t i = 0; i < v.length; ++i) {
                if (!rows.valid(i)) continue;
                const double magnitude = std::fabs(at(i));
                if (std::isfinite(magnitude) && magnitude > peak)
                    peak = magnitude;
            }
            return peak;
        });
    }
    const auto* cells = reinterpret_cast<const double*>(v.data.data());
    // The vector kernel costs more to call than to run on a few cells.
    constexpr std::int64_t SCALAR_CELLS = 32;
    if (v.length > SCALAR_CELLS) return finite_abs_max(cells, v.length);
    double peak = 0.0;
    for (std::int64_t i = 0; i < v.length; ++i) {
        const double magnitude = std::fabs(cells[i]);
        if (std::isfinite(magnitude) && magnitude > peak) peak = magnitude;
    }
    return peak;
}

// The bits that the magnitudes of a column of 64-bit integers have. A null cell
// can count too.
template <class T>
std::uint64_t int_bits(const dftu_series& v) {
    std::uint64_t bits = 0;
    if (v.is_chunked()) {
        for (const dftu_nested& c : v.nested) bits |= int_bits<T>(*c.series);
        return bits;
    }
    const ColumnCells<T> rows(v);
    return rows.read([&](auto at) {
        for (std::int64_t i = 0; i < v.length; ++i)
            bits |= static_cast<std::uint64_t>(at(i));
        if (std::is_unsigned_v<T> || bits >> 63 == 0) return bits;
        // The bits of a negative value are those of its complement.
        bits = 0;
        for (std::int64_t i = 0; i < v.length; ++i)
            bits |= static_cast<std::uint64_t>(at(i) ^ (at(i) >> 63));
        return bits;
    });
}

// A cell at or over this magnitude goes to the scaled part. No count of rows
// takes the sum of the cells under it past the largest double, and the limit is
// one for all folds, so a sum does not depend on where its rows were parted.
constexpr double SPLIT_LIMIT =
    std::numeric_limits<double>::max() * SUM_SCALE_DOWN;

dstd::Unexpected<dstd::Error> split_out_of_memory(std::size_t bytes) {
    return dstd::Unexpected(
        dstd::Error::from_format<"group by: no memory for {} bytes to sum a "
                                 "float column in two parts">(
            dstd::Condition::OutOfMemory, bytes));
}

// A Float64 column that owns `cells`, with no second copy.
Series own_f64(dstd::Vector<double> cells, const std::uint8_t* validity) {
    const auto n = static_cast<std::int64_t>(cells.size());
    if (n == 0) return Series::flat_f64(nullptr, 0, nullptr);
    const double* data = cells.data();
    return Series::from_borrowed(TypeId::Float64, data, n, std::move(cells),
                                 validity);
}

// One part of a Float64 column: the cells under SPLIT_LIMIT in magnitude (and
// NaN) with the others 0, or, for `high`, the others scaled by 2**-64 with
// the rest 0. A null stays null. Under a hard cap the part is asked first, but
// for one `asked` before.
dstd::Result<Series> wide_part(const Series& v, bool high, bool asked) {
    const std::int64_t n = v.length();
    const auto rows = static_cast<std::size_t>(n);
    memory::Reservation room;
    if (!asked && memory::explicit_hard_cap() != 0) {
        const std::size_t need = agg_wide_part_bytes(v);
        room = memory::detail::current_pool().try_reserve(need);
        if (!room) return split_out_of_memory(need);
    }
    Series flat;
    const Series* src = &v;
    if (!v.is_flat()) {
        DFTRACER_UTILS_TRY(flat, try_materialize(*v.handle()));
        src = &flat;
        if (!src->valid() || !src->is_flat())
            return common::make_error<
                "group by: a float column is not read in place">(
                common::ErrorCode::Internal);
    }
    const dftu_series& h = *src->handle();
    const auto* x = reinterpret_cast<const double*>(h.data.data());
    dstd::Vector<double> cells(rows);
    double* to = cells.data();
    auto split = [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t i = b; i < e; ++i) {
            const bool big = std::fabs(x[i]) >= SPLIT_LIMIT;
            to[i] =
                high ? (big ? x[i] * SUM_SCALE_DOWN : 0.0) : (big ? 0.0 : x[i]);
        }
    };
    // Under a hard cap the split stays on this thread: fanned out, it left
    // the next part's reservation refused at caps the serial split passes.
    if (memory::explicit_hard_cap() != 0)
        split(0, n);
    else
        parallel_for(n, AGG_GRAIN, split);
    Series part = own_f64(std::move(cells),
                          h.validity.block() ? h.validity.data() : nullptr);
    if (!part.valid())
        return common::make_error<
            "group by: no column for a part of a float sum">(
            common::ErrorCode::Internal);
    return part;
}

// Whether a column of `out` has a cell that is not finite.
bool has_unfinite(const Series& c) {
    if (!c.valid() || !c.is_flat() || c.type() != TypeId::Float64) return false;
    const dftu_series& h = *c.handle();
    const auto* cells = reinterpret_cast<const double*>(h.data.data());
    for (std::int64_t i = 0; i < h.length; ++i)
        if (!std::isfinite(cells[i])) return true;
    return false;
}

// `rerun(values, specs)` runs the group-by again in the same row order over
// other values: the keys and those sums, or none. For a computed value,
// `growth(col)` is its finite peak times its rows (none if not Float64), and
// `load(col)` its cells, asked only when the peak calls for the redo.
template <class Rerun, class Growth, class Load>
dstd::Result<void> repair_float_sums(DataFrame& out, std::size_t key_count,
                                     dstd::Span<const FloatSum> sums,
                                     dstd::Span<const Series* const> values,
                                     Rerun rerun, Growth growth, Load load) {
    // The columns to redo, each with the sums that read it: a result cell that
    // is not finite, over a column with a finite cell big enough to make it
    // so.
    dstd::Vector<dstd::Optional<Series>> made(values.size());
    dstd::Vector<double> grown(values.size(), -1.0);
    dstd::Vector<std::int32_t> cols;
    dstd::Vector<dstd::Vector<const FloatSum*>> readers;
    for (const FloatSum& f : sums) {
        const std::size_t at = key_count + f.spec;
        if (at >= out.columns.size() || !has_unfinite(out.columns[at]))
            continue;
        const auto col = static_cast<std::size_t>(f.value_col);
        if (grown[col] < 0.0) {
            const Series* v = values[col];
            if (v != nullptr) {
                grown[col] = finite_peak(*v->handle()) *
                             static_cast<double>(v->length());
            } else {
                dstd::Result<dstd::Optional<double>> got = growth(f.value_col);
                if (!got) return got.error();
                grown[col] = *got ? **got : std::nan("");
            }
        }
        if (std::isnan(grown[col]) ||
            grown[col] < std::numeric_limits<double>::max())
            continue;
        const auto at_col = std::find(cols.begin(), cols.end(), f.value_col);
        if (at_col == cols.end()) {
            cols.push_back(f.value_col);
            readers.emplace_back();
            readers.back().push_back(&f);
        } else {
            readers[static_cast<std::size_t>(at_col - cols.begin())].push_back(
                &f);
        }
    }
    for (std::size_t c = 0; c < cols.size(); ++c) {
        const auto col = static_cast<std::size_t>(cols[c]);
        if (values[col] == nullptr) {
            dstd::Result<dstd::Optional<Series>> got = load(cols[c]);
            if (!got) return got.error();
            if (!*got) continue;
            made[col] = std::move(**got);
        }
        const Series& v = values[col] != nullptr ? *values[col] : *made[col];
        const dstd::Vector<const FloatSum*>& redo = readers[c];
        dstd::Vector<DataFrame> parts;
        for (int pass = 0; pass < 2; ++pass) {
            dstd::Result<Series> part = wide_part(v, pass == 1, false);
            if (!part) return part.error();
            dstd::Vector<const Series*> values2(values.begin(), values.end());
            values2[col] = &*part;
            dstd::Vector<AggSpec> specs2;
            for (const FloatSum* f : redo) {
                AggSpec sp;
                sp.op = f->op;
                sp.value_col = f->value_col;
                sp.out = dstd::String(
                    dstd::StringView(out.names[key_count + f->spec]));
                specs2.push_back(std::move(sp));
            }
            dstd::Result<dstd::Optional<DataFrame>> again = rerun(
                dstd::Span<const Series* const>(values2), std::move(specs2));
            if (!again) return again.error();
            if (!*again) return {};
            DataFrame& r = **again;
            if (r.columns.size() != key_count + redo.size() ||
                r.num_rows() != out.num_rows())
                return {};
            parts.push_back(std::move(r));
        }
        // The cells of the result columns made again, and the two parts of a
        // result that is not flat, are the groups' rows: asked first under a
        // hard cap.
        memory::Reservation join_room;
        if (memory::explicit_hard_cap() != 0) {
            const std::size_t need = static_cast<std::size_t>(out.num_rows()) *
                                     sizeof(double) * (1 + 2 * redo.size());
            join_room = memory::detail::current_pool().try_reserve(need);
            if (!join_room) return split_out_of_memory(need);
        }
        for (std::size_t k = 0; k < redo.size(); ++k) {
            Series& cell_col = out.columns[key_count + redo[k]->spec];
            Series low_held, high_held;
            const Series* low = &parts[0].columns[key_count + k];
            const Series* high = &parts[1].columns[key_count + k];
            if (!low->is_flat()) {
                DFTRACER_UTILS_TRY(low_held, try_materialize(*low->handle()));
                low = &low_held;
            }
            if (!high->is_flat()) {
                DFTRACER_UTILS_TRY(high_held, try_materialize(*high->handle()));
                high = &high_held;
            }
            if (!low->valid() || !low->is_flat() ||
                low->type() != TypeId::Float64 || !high->valid() ||
                !high->is_flat() || high->type() != TypeId::Float64 ||
                low->length() != cell_col.length() ||
                high->length() != cell_col.length())
                continue;
            const dftu_series& oh = *cell_col.handle();
            const auto* before =
                reinterpret_cast<const double*>(oh.data.data());
            const auto* lo =
                reinterpret_cast<const double*>(low->handle()->data.data());
            const auto* hi =
                reinterpret_cast<const double*>(high->handle()->data.data());
            dstd::Vector<double> cells(static_cast<std::size_t>(oh.length));
            for (std::size_t i = 0; i < cells.size(); ++i)
                cells[i] = std::isfinite(before[i]) ? before[i]
                                                    : join_wide(lo[i], hi[i]);
            Series fixed =
                own_f64(std::move(cells),
                        oh.validity.block() ? oh.validity.data() : nullptr);
            if (!fixed.valid()) continue;
            fixed.handle()->name = oh.name;
            cell_col = std::move(fixed);
        }
    }
    return {};
}

dstd::Result<dstd::Optional<Series>> no_columns(std::int32_t) {
    return dstd::Optional<Series>{};
}

dstd::Result<dstd::Optional<double>> no_growth(std::int32_t) {
    return dstd::Optional<double>{};
}

// The finite peak of computed value `col` times the rows, from windows of the
// expression that are not held, or none when the value is not Float64.
dstd::Result<dstd::Optional<double>> computed_growth(const AggComputed& c,
                                                     std::int32_t col) {
    using Peak = dstd::Optional<double>;
    const Expr& root = c.roots[static_cast<std::size_t>(col)];
    dstd::Result<ExprWindows> w =
        ExprWindows::compile(dstd::Span<const Expr>(&root, 1), c.inputs);
    if (!w) return w.error();
    if (w->types().size() != 1 || w->types()[0] != TypeId::Float64)
        return Peak{};
    const std::int64_t rows = computed_rows(c);
    std::atomic<double> peak{0.0};
    FirstError failed;
    parallel_for(
        (rows + AGG_GRAIN - 1) / AGG_GRAIN, 1,
        [&](std::int64_t w0, std::int64_t w1) {
            double local = 0.0;
            for (std::int64_t i = w0; i < w1; ++i) {
                const std::int64_t b = i * AGG_GRAIN;
                dstd::Result<dstd::Vector<Series>> made =
                    w->eval_admitted(b, std::min(AGG_GRAIN, rows - b));
                if (!made) {
                    failed.note(dstd::Result<void>(made.error()));
                    return;
                }
                if (made->empty() || !(*made)[0].valid()) continue;
                local = std::max(local, finite_peak(*(*made)[0].handle()));
            }
            double seen = peak.load();
            while (local > seen && !peak.compare_exchange_weak(seen, local)) {
            }
        });
    if (failed.error) return *failed.error;
    return Peak(peak.load() * static_cast<double>(rows));
}

}  // namespace

dstd::Vector<std::int32_t> agg_float_sum_columns(
    dstd::Span<const AggSpec> specs) {
    dstd::Vector<std::int32_t> out;
    for (const AggSpec& sp : specs)
        if ((sp.op == AggOp::Sum || sp.op == AggOp::Mean) &&
            sp.value_col >= 0 &&
            std::find(out.begin(), out.end(), sp.value_col) == out.end())
            out.push_back(sp.value_col);
    return out;
}

std::size_t agg_wide_part_bytes(const Series& column) {
    return static_cast<std::size_t>(column.length()) * sizeof(double) *
           (column.is_flat() ? 1u : 2u);
}

double agg_int_peak(const Series& column) {
    if (!column.valid() || byte_width(column.type()) != sizeof(std::int64_t))
        return 0.0;
    switch (col_domain(column.type())) {
        case FieldStatDomain::I64:
            return std::ldexp(1.0,
                              static_cast<int>(std::bit_width(
                                  int_bits<std::int64_t>(*column.handle()))));
        case FieldStatDomain::U64:
            return std::ldexp(1.0,
                              static_cast<int>(std::bit_width(
                                  int_bits<std::uint64_t>(*column.handle()))));
        case FieldStatDomain::F64:
            return 0.0;
    }
    return 0.0;
}

double agg_float_sum_growth(const Series& column, std::int64_t rows) {
    if (rows <= 0 || !column.valid() || column.type() != TypeId::Float64)
        return 0.0;
    const double growth =
        finite_peak(*column.handle()) * static_cast<double>(rows);
    return growth < SPLIT_LIMIT ? growth : std::numeric_limits<double>::max();
}

double agg_float_sum_growth(dstd::Span<const std::int32_t> columns,
                            dstd::Span<const Series* const> values,
                            std::int64_t rows) {
    double growth = 0.0;
    for (const std::int32_t c : columns)
        if (is_f64_column(values, c))
            growth = std::max(growth,
                              agg_float_sum_growth(
                                  *values[static_cast<std::size_t>(c)], rows));
    return growth;
}

dstd::Result<void> agg_wide_values(dstd::Span<const std::int32_t> columns,
                                   dstd::Span<const Series* const> values,
                                   bool high, bool asked, AggWideValues& out) {
    out.owned.clear();
    out.owned.reserve(columns.size());
    out.scaled.clear();
    out.values.assign(values.begin(), values.end());
    for (const std::int32_t c : columns) {
        if (!is_f64_column(values, c)) continue;
        dstd::Result<Series> part =
            wide_part(*values[static_cast<std::size_t>(c)], high, asked);
        if (!part) return part.error();
        out.owned.push_back(std::move(*part));
        out.values[static_cast<std::size_t>(c)] = &out.owned.back();
        out.scaled.push_back(c);
    }
    return {};
}

namespace {

bool has_dyn_sums(const AggState& st) {
    for (const AggDynSpec& d : st.dyn_specs)
        if (d.op == AggOp::Sum || d.op == AggOp::Mean) return true;
    return false;
}

dstd::Result<void> fold_into(AggState& into,
                             dstd::Span<const Series* const> keys,
                             dstd::Span<const Series* const> values,
                             dstd::Span<const AggDynInput> dyn,
                             std::int64_t rows) {
    if (into.dyn_specs.empty())
        return agg_accumulate(into, keys, values, 0, rows);
    return agg_accumulate(into, keys, values, dyn, 0, rows);
}

// `part`, which holds no group, ready for the rows that `st` takes now.
AggStatePtr for_rows_of(const AggState& st, AggStatePtr part) {
    part->row_base = st.row_base;
    part->row_ids = st.row_ids;
    part->parts_asked = st.parts_asked;
    return part;
}

// A state of the sums and means of `st` alone.
AggStatePtr sums_of(const AggState& st) {
    const auto sums = [](const auto& specs) {
        auto out = specs;
        std::erase_if(out, [](const auto& sp) {
            return sp.op != AggOp::Sum && sp.op != AggOp::Mean;
        });
        return out;
    };
    return for_rows_of(st, agg_new(sums(st.specs), sums(st.dyn_specs)));
}

}  // namespace

double agg_dyn_sum_growth(dstd::Span<const AggDynInput> dyn,
                          std::int64_t rows) {
    dstd::Vector<const Series*> cols;
    dstd::Vector<std::int32_t> at;
    cols.reserve(dyn.size());
    at.reserve(dyn.size());
    for (const AggDynInput& d : dyn) {
        at.push_back(static_cast<std::int32_t>(cols.size()));
        cols.push_back(d.col);
    }
    return agg_float_sum_growth(at, cols, rows);
}

namespace {

// Gives the float sums of `st`, which folded the rows, in two parts.
dstd::Result<void> fold_sum_parts(AggState& st,
                                  dstd::Span<const Series* const> keys,
                                  dstd::Span<const Series* const> values,
                                  dstd::Span<const AggDynInput> dyn,
                                  std::int64_t rows) {
    const dstd::Vector<std::int32_t> columns = agg_float_sum_columns(st.specs);
    const bool split_dyn = has_dyn_sums(st) && !dyn.empty();
    AggStatePtr parts[2];
    // What the parts replaced, the same in both: a patch takes the sums of
    // these columns and dyn names only.
    dstd::Vector<std::int32_t> scaled;
    dstd::Vector<dstd::StringView> scaled_names;
    for (int high = 0; high < 2; ++high) {
        AggWideValues wide;
        auto made =
            agg_wide_values(columns, values, high != 0, st.parts_asked, wide);
        if (!made) return made;
        AggWideValues dyn_wide;
        dstd::Vector<AggDynInput> inputs(dyn.begin(), dyn.end());
        if (split_dyn) {
            dstd::Vector<const Series*> cols;
            dstd::Vector<std::int32_t> at;
            for (const AggDynInput& d : dyn) {
                at.push_back(static_cast<std::int32_t>(cols.size()));
                cols.push_back(d.col);
            }
            auto dyn_made =
                agg_wide_values(at, cols, high != 0, st.parts_asked, dyn_wide);
            if (!dyn_made) return dyn_made;
            for (std::size_t i = 0; i < inputs.size(); ++i)
                inputs[i].col = dyn_wide.values[i];
        }
        if (high == 0) {
            scaled = wide.scaled;
            for (const std::int32_t i : dyn_wide.scaled) {
                const dstd::StringView name =
                    dyn[static_cast<std::size_t>(i)].name;
                scaled_names.push_back(
                    dstd::StringView(name.data(), name.size()));
            }
        }
        parts[high] = sums_of(st);
        auto folded = fold_into(*parts[high], keys, wide.values, inputs, rows);
        if (!folded) return folded;
    }
    return agg_patch_wide(st, *parts[0], *parts[1], scaled, scaled_names);
}

}  // namespace

dstd::Result<void> agg_fold_wide(AggState& st,
                                 dstd::Span<const Series* const> keys,
                                 dstd::Span<const Series* const> values,
                                 dstd::Span<const AggDynInput> dyn,
                                 std::int64_t rows) {
    DFTRACER_UTILS_TRY_VOID(fold_into(st, keys, values, dyn, rows));
    return st.ended(fold_sum_parts(st, keys, values, dyn, rows));
}

dstd::Result<void> agg_accumulate_exact(AggState& st,
                                        dstd::Span<const Series* const> keys,
                                        dstd::Span<const Series* const> values,
                                        dstd::Span<const AggDynInput> dyn,
                                        std::int64_t rows) {
    const memory::detail::GrantedScope granted;
    constexpr double LIMIT = std::numeric_limits<double>::max();
    if (!st.float_cols_known) {
        st.float_cols = agg_float_sum_columns(st.specs);
        st.float_cols_known = true;
    }
    double growth = agg_float_sum_growth(st.float_cols, values, rows);
    if (has_dyn_sums(st))
        growth = std::max(growth, agg_dyn_sum_growth(dyn, rows));
    if (st.float_bound + growth < LIMIT) {
        auto folded = fold_into(st, keys, values, dyn, rows);
        if (!folded) return folded;
        st.float_bound += growth;
        return {};
    }
    AggStatePtr part = for_rows_of(st, agg_new_like(st));
    auto folded = growth >= LIMIT
                      ? agg_fold_wide(*part, keys, values, dyn, rows)
                      : fold_into(*part, keys, values, dyn, rows);
    if (!folded) return folded;
    DFTRACER_UTILS_TRY_VOID(agg_merge(st, *part));
    st.float_bound = LIMIT;
    return {};
}

dstd::Result<DataFrame> group_agg_in_memory(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::String> key_names) {
    const dstd::Vector<FloatSum> sums = float_sums(specs, values);
    dstd::Result<DataFrame> out = keep_key_types(
        keys,
        group_agg_impl(keys, values, std::move(specs), key_names, nullptr));
    if (!out || sums.empty()) return out;
    dstd::Result<void> fixed = repair_float_sums(
        *out, keys.size(), sums, values,
        [&](dstd::Span<const Series* const> v, dstd::Vector<AggSpec> todo)
            -> dstd::Result<dstd::Optional<DataFrame>> {
            dstd::Result<DataFrame> r =
                group_agg_impl(keys, v, std::move(todo), key_names, nullptr);
            if (!r) return r.error();
            return dstd::Optional<DataFrame>(std::move(*r));
        },
        no_growth, no_columns);
    if (!fixed) return fixed.error();
    return out;
}

namespace {

// Refuses a key, an input of the roots or the value column of a spec that is
// not there, and a column with fewer rows than the fold reads. A root makes the
// value column that it stands for.
dstd::Result<std::int64_t> check_columns(dstd::Span<const Series* const> keys,
                                         dstd::Span<const Series* const> values,
                                         dstd::Span<const AggSpec> specs,
                                         const AggComputed* computed) {
    const auto has_root = [&](std::size_t v) {
        return computed != nullptr && v < computed->roots.size() &&
               computed->roots[v].valid();
    };
    const auto inputs = computed != nullptr ? computed->inputs
                                            : dstd::Span<const Series* const>{};
    if (std::any_of(keys.begin(), keys.end(), is_missing) ||
        std::any_of(inputs.begin(), inputs.end(), is_missing) ||
        std::any_of(values.begin(), values.end(), [](const Series* c) {
            return c != nullptr && is_missing(c);
        }))
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  "group_by: a key or an input is not there");
    Computed drawn;
    if (computed != nullptr) drawn.rows = computed_rows(*computed);
    const std::int64_t rows = fold_rows(keys, values, &drawn);
    const auto is_short = [&](const Series* c) {
        return c != nullptr && c->length() < rows;
    };
    if (std::any_of(keys.begin(), keys.end(), is_short) ||
        std::any_of(values.begin(), values.end(), is_short) ||
        std::any_of(inputs.begin(), inputs.end(), is_short))
        return common::make_error(
            common::ErrorCode::InvalidArgument,
            "group_by: a column has fewer rows than the first one");
    for (const AggSpec& sp : specs) {
        const auto missing = [&](std::int32_t col) {
            const auto v = static_cast<std::size_t>(col);
            return col >= 0 && (v >= values.size() ||
                                (values[v] == nullptr && !has_root(v)));
        };
        if ((sp.op != AggOp::Count && missing(sp.value_col)) ||
            (agg_uses_by_col(sp.op) && missing(sp.by_col)) ||
            std::any_of(sp.args.begin(), sp.args.end(), missing))
            return dstd::Error::from_format<
                "group_by: aggregate '{}' names a value column that is not "
                "there">(dstd::Condition::InvalidArgument, sp.out);
    }
    return rows;
}

// The most bytes the keys and the values that a group-by keeps take, about. It
// reads no row.
double most_kept(dstd::Span<const Series* const> keys,
                 dstd::Span<const Series* const> values,
                 dstd::Span<const AggSpec> specs, std::int64_t row_count) {
    // A list or set keeps each number as a text of its own.
    constexpr double ITEM_COPIES =
        static_cast<double>(KEPT_ENTRY_BYTES) / sizeof(std::int64_t);
    const auto rows = static_cast<double>(row_count);
    double bytes = 0;
    for (const Series* k : keys) bytes += flat_estimate(*k);
    for (const AggSpec& sp : specs) {
        bytes += 2.0 * static_cast<double>(row_items_bytes(sp.op)) * rows;
        if (sp.op != AggOp::First && sp.op != AggOp::Last &&
            !agg_uses_raw_value(sp.op))
            continue;
        bytes += 2.0 * static_cast<double>(KEPT_ENTRY_BYTES) * rows;
        if (sp.value_col < 0) continue;
        const Series* v = values[static_cast<std::size_t>(sp.value_col)];
        // The size of a computed value shows only once it is made.
        if (v == nullptr) return std::numeric_limits<double>::infinity();
        bytes += ITEM_COPIES * flat_estimate(*v);
    }
    return bytes;
}

// Whether a state gets smaller on disk. That of one group does for the values
// of an exact quantile and the points in time of intervals.
bool can_shrink(dstd::Span<const Series* const> keys,
                dstd::Span<const AggSpec> specs) {
    return !keys.empty() ||
           std::any_of(specs.begin(), specs.end(), [](const AggSpec& sp) {
               return row_items_bytes(sp.op) != 0;
           });
}

// Whether the state of a group-by of `rows` rows passes `budget` in memory, as
// far as a sample shows. It does when no sample can be made. Specs that must
// read the rows in turn may run user code, which a sample must not, and a
// volatile root runs once a row.
bool past_budget(dstd::Span<const Series* const> keys,
                 dstd::Span<const Series* const> values,
                 dstd::Span<const AggSpec> specs, const AggComputed* computed,
                 std::int64_t rows, std::uint64_t budget) {
    if (rows == 0) return false;
    if (computed != nullptr &&
        std::any_of(computed->roots.begin(), computed->roots.end(),
                    expr_is_volatile))
        return false;
    const auto most = static_cast<double>(budget);
    const double kept = most_kept(keys, values, specs, rows);
    const auto most_groups = static_cast<double>(keys.empty() ? 1 : rows);
    // With each row a group of its own. The exact bytes of a group take a state
    // to measure, which a small frame does not pay for.
    const auto fits = [&](std::size_t group) {
        return kept + most_groups * static_cast<double>(group) <= most;
    };
    // A UDAF sets the size of its own state, which can pass object_bytes.
    const bool has_udaf =
        std::any_of(specs.begin(), specs.end(),
                    [](const AggSpec& sp) { return sp.op == AggOp::Udaf; });
    if ((!has_udaf && fits(object_bytes(keys, values, specs))) ||
        fits(table_group_bytes(specs, keys.size(), values)) ||
        agg_specs_serial(specs))
        return false;
    const dstd::Optional<double> state =
        state_estimate(keys, values, specs, computed, rows, 1);
    return !state || *state > most;
}

// The answer of `in_memory(specs)`, or of a run through disk when the state
// passes the budget or a hard cap refuses it.
template <class InMemory>
dstd::Result<DataFrame> group_agg_within_cap(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::String> key_names, const AggComputed* computed,
    InMemory in_memory) {
    DFTRACER_UTILS_TRY(const std::int64_t rows,
                       check_columns(keys, values, specs, computed));
    if (key_names.size() > keys.size())
        return dstd::Error::from_format<"group_by: {} names for {} keys">(
            dstd::Condition::InvalidArgument, key_names.size(), keys.size());
    dstd::Vector<dstd::String> names;
    if (key_names.size() < keys.size()) {
        names.assign(key_names.begin(), key_names.end());
        while (names.size() < keys.size())
            names.push_back(dstd::fmt<"key{}">(names.size()));
        key_names = names;
    }
    bool can_spill = can_shrink(keys, specs);
    for (std::size_t i = 0; i < values.size(); ++i)
        can_spill &= values[i] != nullptr ||
                     (computed != nullptr && i < computed->roots.size() &&
                      computed->roots[i].valid());
    if (auto known = common::configure_memory_from_env(); !known)
        return known.error();
    const std::size_t cap = memory::explicit_hard_cap();
    const std::uint64_t budget = memory::resolve_spill_budget(0);
    if (can_spill && (cap == 0 || budget < cap) &&
        past_budget(keys, values, specs, computed, rows, budget)) {
        dstd::Result<DataFrame> out = keep_key_types(
            keys, ops::group_columns(keys, values, specs, key_names, computed,
                                     budget));
        if (out || out.error().condition() != dstd::Condition::OutOfMemory)
            return out;
    }
    if (cap == 0) return in_memory(std::move(specs), key_names);
    dstd::Result<DataFrame> out = in_memory(specs, key_names);
    if (out || out.error().condition() != dstd::Condition::OutOfMemory ||
        !can_spill)
        return out;
#if DFTRACER_UTILS_TEST_PROBES
    if (ops::group_by_probe().no_disk.load()) return out;
#endif
    // The operator keeps a sum that passes the largest double on the way, so
    // its result takes no float repair, which reads the groups in row order.
    return keep_key_types(
        keys, ops::group_columns(keys, values, std::move(specs), key_names,
                                 computed));
}

}  // namespace

dstd::Result<DataFrame> group_agg(dstd::Span<const Series* const> keys,
                                  dstd::Span<const Series* const> values,
                                  dstd::Vector<AggSpec> specs,
                                  dstd::Span<const dstd::String> key_names) {
    return named_bare(
        "group_by",
        group_agg_within_cap(keys, values, std::move(specs), key_names, nullptr,
                             [&](dstd::Vector<AggSpec> todo,
                                 dstd::Span<const dstd::String> names) {
                                 return group_agg_in_memory(
                                     keys, values, std::move(todo), names);
                             }));
}

// No route folds over kept rows now: the caller filters, then groups.
dstd::Result<dstd::Optional<DataFrame>> group_agg_kept(
    dstd::Span<const Series* const>, dstd::Span<const Series* const>,
    dstd::Vector<AggSpec>, dstd::Span<const dstd::String>, const Series&) {
    return dstd::Optional<DataFrame>{};
}

dstd::Result<DataFrame> group_agg_computed_in_memory(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::String> key_names, const AggComputed& computed) {
    const dstd::Vector<FloatSum> sums = float_sums(specs, values, &computed);
    dstd::Result<DataFrame> out = keep_key_types(
        keys,
        group_agg_impl(keys, values, std::move(specs), key_names, &computed));
    if (!out || sums.empty()) return out;
    dstd::Result<void> fixed = repair_float_sums(
        *out, keys.size(), sums, values,
        [&](dstd::Span<const Series* const> v, dstd::Vector<AggSpec> todo)
            -> dstd::Result<dstd::Optional<DataFrame>> {
            // A value made in the repair is a plain column in the rerun.
            dstd::Vector<Expr> roots(computed.roots.begin(),
                                     computed.roots.end());
            for (std::size_t i = 0; i < roots.size() && i < v.size(); ++i)
                if (v[i] != nullptr) roots[i] = Expr{};
            const AggComputed again{roots, computed.inputs, computed.rows};
            dstd::Result<DataFrame> r =
                group_agg_impl(keys, v, std::move(todo), key_names, &again);
            if (!r) return r.error();
            return dstd::Optional<DataFrame>(std::move(*r));
        },
        [&](std::int32_t col) { return computed_growth(computed, col); },
        [&](std::int32_t col) -> dstd::Result<dstd::Optional<Series>> {
            const std::int64_t rows = computed_rows(computed);
            memory::Reservation room;
            if (memory::explicit_hard_cap() != 0) {
                const std::size_t need =
                    static_cast<std::size_t>(rows) * sizeof(double) * 2;
                room = memory::detail::current_pool().try_reserve(need);
                if (!room) return split_out_of_memory(need);
            }
            dstd::Result<Series> made = eval(
                computed.roots[static_cast<std::size_t>(col)], computed.inputs);
            if (!made) return made.error();
            if (!made->valid() || made->type() != TypeId::Float64)
                return dstd::Optional<Series>{};
            return dstd::Optional<Series>(std::move(*made));
        });
    if (!fixed) return fixed.error();
    return out;
}

dstd::Result<DataFrame> group_agg_computed(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::String> key_names, const AggComputed& computed) {
    return named_bare(
        "group_by", group_agg_within_cap(
                        keys, values, std::move(specs), key_names, &computed,
                        [&](dstd::Vector<AggSpec> todo,
                            dstd::Span<const dstd::String> names) {
                            return group_agg_computed_in_memory(
                                keys, values, std::move(todo), names, computed);
                        }));
}

dstd::Result<DataFrame> group_agg(const Series& key,
                                  dstd::Span<const Series* const> values,
                                  dstd::Vector<AggSpec> specs,
                                  dstd::StringView key_name) {
    const Series* const key_ptr = &key;
    const dstd::Span<const Series* const> keys(&key_ptr, 1);
    if (auto known = check_columns(keys, values, specs, nullptr);
        !known.has_value())
        return known.error();
    const dstd::String name(key_name);
    return named_bare(
        "group_by",
        group_agg_in_memory(keys, values, std::move(specs),
                            dstd::Span<const dstd::String>(&name, 1)));
}

dstd::Result<dstd::Optional<GroupDistinct>> group_distinct_counts(
    dstd::Span<const Series> keys, const Series& value) {
    const std::int64_t n = value.length();
    if (keys.empty() || n > std::numeric_limits<std::int32_t>::max())
        return dstd::nullopt;
    const TypeId vt = value.type();
    if (value_domain(vt) == ValueDomain::None || vt == TypeId::Float16 ||
        vt == TypeId::Float32 || vt == TypeId::Float64)
        return dstd::nullopt;
    // Every key is checked here: the numbering stops at a key that already
    // tells every row apart and would not read the rest.
    dstd::Vector<const dftu_series*> handles;
    for (const Series& k : keys) {
        if (k.length() != n || value_domain(k.type()) == ValueDomain::None ||
            !by_ids_key(k))
            return dstd::nullopt;
        handles.push_back(k.handle());
    }
    IdVector gid;
    std::size_t groups = 0;
    RowVector first;
    DFTRACER_UTILS_TRY(const bool has_ids,
                       key_group_ids(handles, n, gid, groups, &first, false));
    if (!has_ids) return dstd::nullopt;
    if (first.empty() && n > 0)
        DFTRACER_UTILS_TRY_VOID(
            first_rows_of_ids(gid, groups).transform([&](RowVector rows) {
                first = std::move(rows);
            }));
    const dftu_series* vh = value.handle();
    IdVector vid;
    std::size_t width = 0;
    DFTRACER_UTILS_TRY(
        const bool has_values,
        key_group_ids(dstd::Span<const dftu_series* const>(&vh, 1), n, vid,
                      width, nullptr, false));
    if (!has_values) return dstd::nullopt;
    // Every null row has the id of the first one.
    std::int32_t null_id = -1;
    if (cell_null_count(*vh) > 0) {
        std::int64_t r = 0;
        // A flat column skips whole bytes of present rows.
        if (vh->encoding == Encoding::Flat && vh->validity.block()) {
            const std::uint8_t* m = vh->validity.data();
            while (r + 8 <= n && m[r >> 3] == 0xFF) r += 8;
        }
        for (; r < n; ++r)
            if (cell_is_null(vh, r)) {
                null_id = vid[static_cast<std::size_t>(r)];
                break;
            }
    }
    DFTRACER_UTILS_TRY(Scratch<std::int64_t> counts,
                       Scratch<std::int64_t>::try_make(groups, 0));
    const std::size_t words = (width + 63) / 64;
    if (groups * words <= static_cast<std::size_t>(n) / 8 + 1024) {
        // One bit per (group, value): read first and set once, so a hot word
        // is mostly read and not written by every thread.
        DFTRACER_UTILS_TRY(Scratch<std::uint64_t> bits,
                           Scratch<std::uint64_t>::try_make(groups * words, 0));
        parallel_for(
            n, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t r = b; r < e; ++r) {
                    const std::int32_t v = vid[static_cast<std::size_t>(r)];
                    if (v == null_id) continue;
                    std::uint64_t* w =
                        &bits[static_cast<std::size_t>(
                                  gid[static_cast<std::size_t>(r)]) *
                                  words +
                              static_cast<std::size_t>(v >> 6)];
                    const std::uint64_t bit = std::uint64_t{1} << (v & 63);
                    if (!(__atomic_load_n(w, __ATOMIC_RELAXED) & bit))
                        __atomic_fetch_or(w, bit, __ATOMIC_RELAXED);
                }
            });
        parallel_for(static_cast<std::int64_t>(groups), 64,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t g = b; g < e; ++g) {
                             std::int64_t c = 0;
                             const std::uint64_t* w =
                                 &bits[static_cast<std::size_t>(g) * words];
                             for (std::size_t i = 0; i < words; ++i)
                                 c += std::popcount(w[i]);
                             counts[static_cast<std::size_t>(g)] = c;
                         }
                     });
    } else {
        // Many (group, value) pairs: number the pairs of the two id columns,
        // then each pair of a present value adds one to its group.
        IdVector pid;
        DFTRACER_UTILS_TRY_VOID(pid.try_resize(gid.size()));
        std::copy(gid.begin(), gid.end(), pid.begin());
        RowVector pfirst;
        DFTRACER_UTILS_TRY_VOID(pfirst.try_resize(first.size()));
        std::copy(first.begin(), first.end(), pfirst.begin());
        DFTRACER_UTILS_TRY_VOID(combine_value_ids(pid, vid, pfirst, false));
        parallel_for(static_cast<std::int64_t>(pfirst.size()),
                     std::int64_t{1} << 16,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t p = b; p < e; ++p) {
                             const auto r = static_cast<std::size_t>(
                                 pfirst[static_cast<std::size_t>(p)]);
                             if (vid[r] == null_id) continue;
                             __atomic_fetch_add(
                                 &counts[static_cast<std::size_t>(gid[r])], 1,
                                 __ATOMIC_RELAXED);
                         }
                     });
    }
    const auto ng = static_cast<std::int64_t>(first.size());
    GroupDistinct out;
    // Each key keeps its input type, as the other group folds give it.
    DataFrame narrowed;
    dstd::Vector<TypeId> types;
    for (const Series& k : keys) {
        DFTRACER_UTILS_TRY(Series firsts, try_take(*k.handle(), first));
        DFTRACER_UTILS_TRY(Series key, group_key_column(std::move(firsts)));
        narrowed.columns.push_back(std::move(key));
        types.push_back(k.type());
    }
    DFTRACER_UTILS_TRY_VOID(narrow_group_keys(types, narrowed));
    for (Series& k : narrowed.columns) out.keys.push_back(std::move(k));
    const auto rows_of = [&](std::int64_t j) {
        return counts[static_cast<std::size_t>(
            gid[static_cast<std::size_t>(first[static_cast<std::size_t>(j)])])];
    };
    DFTRACER_UTILS_TRY(
        out.count, try_entry([&] { return dftu_int64_column(ng, rows_of); }));
    return out;
}

namespace spill {
std::size_t flat_bytes(const Series& c) { return gather_bytes(c, false); }

std::size_t null_rows_bytes(const Series& like, std::size_t rows) {
    const MissingRow row = missing_row(*like.handle());
    return dstd::bits::add_sat(
        dstd::bits::mul_sat(rows, row.bytes),
        dstd::bits::mul_sat(rows, row.bits) / 8 + row.bits);
}

namespace {
// The most one row of `h` takes once gathered FLAT: its value and validity
// bit, a text row's offset, view and longest value, and for a list each child
// row it spans with that child's gather index.
std::size_t max_row_bytes(const dftu_series& h) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    constexpr std::size_t TEXT_ROW_INDEX = 8 + 16;
    // A list row's offset in the gather and in its output, and its bit.
    constexpr std::size_t LIST_ROW_BYTES = 8 + 8 + 1;
    if (h.is_chunked()) {
        std::size_t most = 0;
        for (const dftu_nested& part : h.nested)
            if (part.series) most = std::max(most, max_row_bytes(*part.series));
        return most;
    }
    // A Constant list or struct holds its one row like a FLAT one. A
    // selection resolves an index to its base row, and other layouts are
    // counted the same way to stay safe.
    const bool flat_like =
        h.encoding == Encoding::Flat || h.encoding == Encoding::Constant;
    const std::size_t resolve = flat_like ? 0 : sizeof(std::int64_t);
    if (const auto w = byte_width(h.type, h.fixed_size()))
        return add_sat(*w + 1, resolve);
    if (byte_text(h.type))
        return add_sat(add_sat(longest_text(h), TEXT_ROW_INDEX), resolve);
    if (!flat_like || h.type == TypeId::Struct) {
        if (flat_like && h.type == TypeId::Struct) {
            std::size_t row = 1;
            for (const dftu_nested& f : h.nested)
                if (f.series) row = add_sat(row, max_row_bytes(*f.series));
            return row;
        }
        if (h.child()) return add_sat(max_row_bytes(*h.child()), resolve);
        return held_bytes(Series{dftu_series_share(&h)});
    }
    const std::size_t child =
        h.child() ? add_sat(max_row_bytes(*h.child()), sizeof(std::int64_t))
                  : 0;
    if (h.type == TypeId::FixedSizeList)
        return add_sat(
            mul_sat(static_cast<std::size_t>(std::max(h.fixed_size(), 0)),
                    child),
            std::size_t{1});
    // A list or map row spans the child rows between two offsets.
    const std::size_t span = h.offsets.block() ? widest_offset_gap(h)
                             : h.child()
                                 ? static_cast<std::size_t>(h.child()->length)
                                 : 0;
    return add_sat(mul_sat(span, child), LIST_ROW_BYTES);
}
}  // namespace

std::size_t max_row_bytes(const Series& c) {
    return max_row_bytes(*c.handle());
}

std::size_t RowSpan::flat_bytes(const Series& c) const {
    if (!is_part(c)) return gather_bytes(c, false);
    return is_nested(c.type()) ? nested_gather_bytes(c, first, count)
                               : range_gather_bytes(c, first, count);
}

std::size_t RowSpan::max_row_bytes(const Series& c) const {
    const std::size_t most = spill::max_row_bytes(c);
    if (!is_part(c)) return most;
    return std::min(most, dstd::bits::add_sat(flat_bytes(c),
                                              rows(c) * sizeof(std::int64_t)));
}

namespace {
// The FLAT size of every value below `h`, each child joined whole.
std::size_t children_flat_bytes(const dftu_series& h) {
    std::size_t n = 0;
    for (const dftu_nested& part : h.nested)
        if (part.series)
            n = dstd::bits::add_sat(
                n, dstd::bits::add_sat(
                       flat_bytes(Series{dftu_series_share(part.series.get())}),
                       children_flat_bytes(*part.series)));
    return n;
}
}  // namespace

std::size_t take_bytes(const Series& c, std::size_t n, std::size_t rows) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    const std::size_t part = part_flat_bytes(c, n, rows);
    if (n == 0 || rows == 0) return part;
    // A repeated nested row copies its children each time, and the gather
    // may first join a chunked child whole, Constant chunks expanded.
    if (is_nested(c.type()))
        return add_sat(add_sat(part, mul_sat(max_row_bytes(*c.handle()), n)),
                       children_flat_bytes(*c.handle()));
    // A text row: its offset, a view and the longest value, and for a
    // selection its resolved index. A fixed-width row's share of flat_bytes
    // already holds that index.
    constexpr std::size_t ROW_INDEX = 8 + 16;
    const std::size_t resolve =
        c.encoding() == Encoding::Selection ? sizeof(std::int64_t) : 0;
    const std::size_t each =
        byte_text(c.type())
            ? add_sat(add_sat(longest_text(*c.handle()), ROW_INDEX), resolve)
            : flat_bytes(c) / rows + 1;
    return std::max(part, add_sat(mul_sat(each, n), (n + 7) / 8));
}

namespace {
std::size_t values_below(const dftu_series& h) {
    std::size_t n = 0;
    for (const dftu_nested& part : h.nested)
        if (part.series)
            n = dstd::bits::add_sat(
                n, dstd::bits::add_sat(
                       static_cast<std::size_t>(part.series->length),
                       values_below(*part.series)));
    return n;
}
}  // namespace

std::size_t child_index_bytes(const Series& c) {
    if (!is_nested(c.type())) return 0;
    return dstd::bits::mul_sat(values_below(*c.handle()), sizeof(std::int64_t));
}

std::size_t range_gather_bytes(const Series& c, std::int64_t first,
                               std::int64_t count) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    if (count == 0) return 0;
    const auto rows = static_cast<std::size_t>(count);
    const auto& h = *c.handle();
    if (h.encoding != Encoding::Flat && byte_text(h.type)) {
        // The offset, view and index of a row, as in take_bytes, and its text.
        constexpr std::size_t ROW_INDEX = 8 + 16 + 8;
        return add_sat(add_sat(mul_sat(rows + 1, ROW_INDEX), (rows + 7) / 8),
                       range_text(h, first, count));
    }
    if (h.encoding != Encoding::Flat)
        return take_bytes(c, rows, static_cast<std::size_t>(h.length));
    const auto bitmap = (rows + 7) / 8;
    std::size_t bytes = h.validity.block() ? bitmap : 0;
    if (h.type == TypeId::Bool) return add_sat(bytes, bitmap);
    if (const auto width = byte_width(h.type, h.fixed_size()))
        return add_sat(bytes, mul_sat(rows, *width));
    const auto offsets = mul_sat(rows + 1, sizeof(std::int64_t));
    if (byte_text(h.type))
        return add_sat(bytes, add_sat(offsets, range_text(h, first, count)));
    if (h.type == TypeId::Struct) {
        for (std::int64_t field = 0; field < c.num_children(); ++field)
            bytes = add_sat(bytes,
                            range_gather_bytes(c.child(field), first, count));
        return bytes;
    }
    if (!is_nested(h.type)) return flat_bytes(c);
    auto piece = nested_whole(h);
    if (!piece) return flat_bytes(c);
    const auto start = piece->values_of(first).lo;
    const auto stop = piece->values_of(first + count - 1).hi;
    const auto children = static_cast<std::size_t>(stop - start);
    if (h.type != TypeId::FixedSizeList)
        bytes = add_sat(bytes, mul_sat(offsets, std::size_t{2}));
    return add_sat(
        bytes, add_sat(mul_sat(children, sizeof(std::int64_t)),
                       range_gather_bytes(c.child(0), start, stop - start)));
}

std::size_t text_bytes(const dftu_series& h, std::int64_t first,
                       std::int64_t count) {
    return range_text(h, first, count);
}

std::size_t nested_gather_bytes(const Series& c, std::int64_t first,
                                std::int64_t count) {
    const dftu_series& h = *c.handle();
    if (h.is_chunked()) {
        const auto* starts =
            reinterpret_cast<const std::int64_t*>(h.data.data());
        std::size_t total = 0;
        std::size_t spanned = 0;
        for (std::size_t k = 0; k < h.nested.size(); ++k) {
            const std::int64_t lo = std::max(first, starts[k]);
            const std::int64_t hi = std::min(first + count, starts[k + 1]);
            if (hi <= lo) continue;
            const Series part{dftu_series_share(h.nested[k].series.get())};
            total = dstd::bits::add_sat(
                total, nested_gather_bytes(part, lo - starts[k], hi - lo));
            ++spanned;
        }
        return spanned > 1 ? dstd::bits::mul_sat(total, std::size_t{2}) : total;
    }
    return gathers_with_base(&c)
               ? picked_nested_bytes(*c.handle(), first, count)
               : range_gather_bytes(c, first, count);
}

std::size_t null_child_index_bytes(const dftu_series& h) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    if (h.type == TypeId::FixedSizeList && h.child())
        return mul_sat(
            static_cast<std::size_t>(h.fixed_size()),
            add_sat(sizeof(std::int64_t), null_child_index_bytes(*h.child())));
    std::size_t bytes = 0;
    if (h.type == TypeId::Struct)
        for (const auto& field : h.nested)
            bytes = add_sat(bytes, null_child_index_bytes(*field.series));
    return bytes;
}

std::size_t max_key_bytes(const dftu_series& h) {
    using dstd::bits::add_sat;
    constexpr std::size_t MARK = 1;
    constexpr std::size_t LENGTH = sizeof(std::int32_t);
    if (h.type == TypeId::Struct) {
        std::size_t bytes = 2 * MARK;
        for (const auto& field : h.nested) {
            bytes = add_sat(bytes, add_sat(LENGTH, field.name.size()));
            bytes = add_sat(bytes, max_key_bytes(*field.series));
        }
        return bytes;
    }
    if (byte_text(h.type)) return add_sat(MARK + LENGTH, longest_text(h));
    return add_sat(MARK + LENGTH,
                   byte_width(h.type, h.fixed_size()).value_or(1));
}

std::size_t part_flat_bytes(const Series& c, std::size_t part,
                            std::size_t rows) {
    if (part == 0) return 0;
    const std::size_t flat = flat_bytes(c);
    const TypeId t = c.type();
    const Encoding e = c.encoding();
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    // A text dictionary or view keeps a long value in any row, so each row
    // counts the longest value, its offset and a view, at most.
    if (byte_text(t) && (e == Encoding::Dictionary || e == Encoding::View)) {
        constexpr std::size_t ROW_INDEX = 8 + 16;
        return std::min(flat,
                        add_sat(mul_sat(part, add_sat(longest_text(*c.handle()),
                                                      ROW_INDEX)),
                                (part + 7) / 8));
    }
    // A selection made FLAT can gather from its whole child first. Other text
    // and nested values can hold all their bytes in a few rows.
    const bool per_row =
        e != Encoding::Selection &&
        ((!byte_text(t) && !is_nested(t)) || e == Encoding::Constant);
    if (!per_row || rows == 0) return flat;
    return std::min(flat, mul_sat(flat / rows + 1, part));
}

std::size_t cast_bytes(const AggState& state,
                       dstd::Span<const Series* const> values) {
    return decimal_cast_bytes(state.specs, values, false);
}

namespace {
// A group's key copy, and a first or last's two copies of a kept value, each
// rounded up to the heap's size classes.
constexpr std::size_t KEY_COPIES = 2;
constexpr std::size_t KEPT_COPIES = 4;

// Raises the keys of `use` by those of the values in rows [first, end) of `v`,
// whose cells are of type T.
template <class T>
void add_keys(AggSketchUse& use, const dftu_series& v, std::int64_t first,
              std::int64_t end) {
    const ColumnCells<T> rows(v);
    const bool has_nulls = rows.maybe_null();
    // The bits of two magnitudes compare as the magnitudes do, and a loop over
    // whole numbers takes several cells at a time.
    constexpr std::uint64_t NO_CELL = std::numeric_limits<std::uint64_t>::max();
    constexpr std::uint64_t MAGNITUDE = NO_CELL >> 1;
    constexpr auto INFINITE =
        std::bit_cast<std::uint64_t>(std::numeric_limits<double>::infinity());
    std::uint64_t below_least = NO_CELL;
    std::uint64_t most_bits = 0;
    std::uint64_t extra = 0;
    rows.read([&](auto at) {
        for (std::int64_t i = first; i < end; ++i) {
            if (has_nulls && !rows.valid(i)) continue;
            const auto bits =
                std::bit_cast<std::uint64_t>(static_cast<double>(at(i)));
            const std::uint64_t size = bits & MAGNITUDE;
            const bool is_finite = size < INFINITE;
            extra |= static_cast<std::uint64_t>(!is_finite) |
                     static_cast<std::uint64_t>(bits > MAGNITUDE + 1);
            // One less, so that a zero is the largest and never the least.
            below_least = std::min(below_least, is_finite ? size - 1 : NO_CELL);
            most_bits = std::max(most_bits, is_finite ? size : 0);
        }
    });
    use.has_extra |= extra != 0;
    if (most_bits == 0) return;
    const auto least = std::bit_cast<double>(below_least + 1);
    const auto most = std::bit_cast<double>(most_bits);
    if (least < std::numeric_limits<double>::min())
        return use.add(AggSketchUse::unknown());
    // The vector logarithm can give the key beside the right one.
    static const double LOG_GAMMA = DDSketch{}.log_gamma();
    const auto key = [](double size) {
        return static_cast<int>(std::ceil(std::log(size) / LOG_GAMMA));
    };
    use.least = std::min(use.least, key(least) - 1);
    use.most = std::max(use.most, key(most) + 1);
}

void add_keys(AggSketchUse& use, const dftu_series& v, std::int64_t first,
              std::int64_t end) {
    if (v.is_chunked()) {
        for (const dftu_nested& c : v.nested) {
            const std::int64_t rows = c.series->length;
            if (first < rows && end > 0)
                add_keys(use, *c.series, std::max<std::int64_t>(first, 0),
                         std::min(end, rows));
            first -= rows;
            end -= rows;
        }
        return;
    }
    switch (physical_type(v.type)) {
        case TypeId::Int8:
            return add_keys<std::int8_t>(use, v, first, end);
        case TypeId::Int16:
            return add_keys<std::int16_t>(use, v, first, end);
        case TypeId::Int32:
            return add_keys<std::int32_t>(use, v, first, end);
        case TypeId::Int64:
            return add_keys<std::int64_t>(use, v, first, end);
        case TypeId::Uint8:
            return add_keys<std::uint8_t>(use, v, first, end);
        case TypeId::Uint16:
            return add_keys<std::uint16_t>(use, v, first, end);
        case TypeId::Uint32:
            return add_keys<std::uint32_t>(use, v, first, end);
        case TypeId::Uint64:
            return add_keys<std::uint64_t>(use, v, first, end);
        case TypeId::Float32:
            return add_keys<float>(use, v, first, end);
        case TypeId::Float64:
            return add_keys<double>(use, v, first, end);
        default:
            use.add(AggSketchUse::unknown());
    }
}

// Whether a stored sketch in those rows of `v` can hold more than positive
// numbers.
bool has_extra_sketch(const Series& v, std::int64_t first, std::int64_t end) {
    if (!v.is_flat() ||
        (v.type() != TypeId::String && v.type() != TypeId::LargeString))
        return true;
    dstd::String scratch;
    for (std::int64_t i = first; i < end; ++i)
        if (!v.is_null(i) &&
            sketch_may_have_negative_bins(v.string_at(i), scratch))
            return true;
    return false;
}

// What `groups` groups that get all the rows gain outside their cells: one of
// them, or as many as there are rows.
std::size_t gain_bytes(const AggState& state, std::int64_t rows,
                       dstd::Span<const Series* const> keys,
                       dstd::Span<const Series* const> values,
                       std::size_t dyn_names, const RowSpan& of,
                       std::size_t groups) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    std::size_t key = 0;
    if (groups > 1) key = text_key_bytes(keys, of);
    for (const Series* k : keys)
        if (groups == 1 && k && !byte_width(k->type()))
            key = add_sat(key, of.max_row_bytes(*k));
    std::size_t text = 0;
    for (const AggSpec& sp : state.specs) {
        const bool one =
            groups == 1 && (sp.op == AggOp::First || sp.op == AggOp::Last ||
                            sp.op == AggOp::ArgMax || sp.op == AggOp::ArgMin);
        const auto at = static_cast<std::size_t>(sp.value_col);
        const Series* v =
            sp.value_col >= 0 && at < values.size() ? values[at] : nullptr;
        // Such a group keeps one row, and the others the text of all.
        text = add_sat(
            text, one && v ? of.max_row_bytes(*v) + repr_row_bytes(*v)
                           : kept_value_bytes(dstd::Span<const AggSpec>(&sp, 1),
                                              values, of));
    }
    const std::size_t kept =
        mul_sat(static_cast<std::size_t>(rows),
                AGG_GROWTH_COPIES * state.n_qv * sizeof(double));
    std::size_t name = 0;
    if (state.has_dyn) {
        name = AGG_GROWTH_COPIES * sizeof(DynCell);
        if (state.dyn_has_sketch)
            name += AGG_GROWTH_COPIES * sizeof(DynSketchCell);
    }
    return add_sat(
        add_sat(mul_sat(key, KEY_COPIES), mul_sat(text, KEPT_COPIES)),
        add_sat(kept, mul_sat(groups, mul_sat(dyn_names, name))));
}
}  // namespace

AggSketches sketches_of(const AggState& state,
                        dstd::Span<const Series* const> values,
                        std::size_t fresh, std::size_t fed,
                        std::size_t dyn_names, const RowSpan& of) {
    constexpr std::uint64_t ANY = std::numeric_limits<std::uint64_t>::max();
    AggSketches out;
    const std::size_t stored = state.n_sketch;
    if (stored + state.n_msk == 0 && !state.dyn_has_sketch) return out;
    out.slots.resize(stored + state.n_msk + (state.dyn_has_sketch ? 1 : 0));
    const auto column = [&](std::int32_t at) {
        const auto i = static_cast<std::size_t>(at);
        const Series* v = i < values.size() ? values[i] : nullptr;
        return v && v->valid() ? v : nullptr;
    };
    for (std::size_t f = 0; f < state.field_sketch.size(); ++f) {
        if (state.field_sketch[f] < 0) continue;
        AggSketchUse& use =
            out.slots[static_cast<std::size_t>(state.field_sketch[f])];
        use.count = fresh;
        if (const Series* v = column(state.field_vc[f])) {
            const std::int64_t first = of.start(*v);
            use.values = of.rows(*v);
            add_keys(use, *v->handle(), first,
                     first + static_cast<std::int64_t>(use.values));
        } else {
            use.add(AggSketchUse::unknown());
            use.values = ANY;
        }
    }
    for (std::size_t i = 0; i < state.n_msk; ++i) {
        AggSketchUse& use = out.slots[stored + i];
        // A row has a whole sketch, which can open the bins of both signs.
        use = AggSketchUse::unknown();
        use.count = fresh;
        use.opened = std::numeric_limits<std::size_t>::max();
        if (const Series* v = column(state.msk_val_col[i])) {
            const std::int64_t first = of.start(*v);
            use.opened = of.rows(*v);
            use.has_extra = has_extra_sketch(
                *v, first, first + static_cast<std::int64_t>(use.opened));
        }
    }
    if (state.dyn_has_sketch && dyn_names != 0) {
        AggSketchUse& use = out.slots.back();
        use = AggSketchUse::unknown();
        use.count = dstd::bits::mul_sat(fed, dyn_names);
        use.each = dyn_names;
        use.values = ANY;
    }
    return out;
}

std::size_t group_gain_bytes(const AggState& state, std::int64_t rows,
                             dstd::Span<const Series* const> keys,
                             dstd::Span<const Series* const> values,
                             std::size_t dyn_names, const RowSpan& of) {
    return gain_bytes(state, rows, keys, values, dyn_names, of, 1);
}

std::size_t groups_gain_bytes(const AggState& state, std::int64_t rows,
                              dstd::Span<const Series* const> keys,
                              dstd::Span<const Series* const> values,
                              std::size_t dyn_names) {
    return gain_bytes(state, rows, keys, values, dyn_names, {},
                      static_cast<std::size_t>(rows));
}

std::size_t fold_bytes(const AggState& state, std::int64_t rows,
                       dstd::Span<const Series* const> keys,
                       dstd::Span<const Series* const> values,
                       std::size_t dyn_names, std::size_t dyn_name_bytes) {
    const auto most = static_cast<std::size_t>(rows);
    return dstd::bits::add_sat(
        fold_bytes(state, agg_spec_bytes(state.specs), rows, rows, keys, values,
                   dyn_names, dyn_name_bytes),
        agg_sketch_bytes(agg_sketches(state),
                         sketches_of(state, values, most, most, dyn_names)));
}

std::size_t fold_bytes(const AggState& state, const AggSpecBytes& each,
                       std::int64_t rows, std::int64_t groups,
                       dstd::Span<const Series* const> keys,
                       dstd::Span<const Series* const> values,
                       std::size_t dyn_names, std::size_t dyn_name_bytes,
                       const RowSpan& of, bool has_cells) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    std::size_t group = each.objects;
    if (!has_cells) {
        group += each.group + GROUP_KEY_BYTES + KEY_CELL_BYTES * keys.size();
        if (state.has_dyn)
            group += sizeof(dstd::Vector<DynCell>) + sizeof(DynLightCells) +
                     sizeof(dstd::Vector<DynSketchCell>);
    }
    // A dyn name holds a cell a group, and a sketch cell beside it for a
    // named percentile.
    if (state.has_dyn)
        group = add_sat(
            group,
            mul_sat(dyn_names, sizeof(DynCell) + (state.dyn_has_sketch
                                                      ? sizeof(DynSketchCell)
                                                      : std::size_t{0})));
    std::size_t text = add_sat(
        add_sat(
            mul_sat(text_key_bytes(keys, of), KEY_COPIES),
            mul_sat(kept_value_bytes(state.specs, values, of), KEPT_COPIES)),
        decimal_cast_bytes(state.specs, values, false, of));
    // The name table that the state interns: each name is kept twice, in the
    // list and as the index key, beside its id, domain and cell lists, in
    // arrays that grow as the groups' do.
    if (state.has_dyn) {
        constexpr std::size_t NAME_ENTRY =
            sizeof(dstd::String) + sizeof(FieldStatDomain) +
            sizeof(dstd::Pair<dstd::String, std::uint32_t>) +
            sizeof(std::uint32_t) + sizeof(dstd::Vector<DynCell>) +
            sizeof(DynLightCells) + sizeof(dstd::Vector<DynSketchCell>);
        text = add_sat(
            text,
            add_sat(
                mul_sat(dyn_names, mul_sat(NAME_ENTRY, AGG_GROWTH_COPIES)),
                mul_sat(add_sat(dyn_name_bytes, dyn_names), std::size_t{2})));
    }
    // A row in a group that is there brings its values for the quantiles and
    // the two ends of its time.
    const std::size_t row =
        state.n_qv * sizeof(double) + state.n_occ * 2 * POINT_BYTES;
    const auto fresh = static_cast<std::size_t>(groups);
    return add_sat(add_sat(mul_sat(fresh, mul_sat(group, AGG_GROWTH_COPIES)),
                           mul_sat(static_cast<std::size_t>(rows),
                                   mul_sat(row, AGG_GROWTH_COPIES))),
                   has_cells ? text : add_sat(text, each.empty));
}
}  // namespace spill

}  // namespace dftracer::utils::dataframe
