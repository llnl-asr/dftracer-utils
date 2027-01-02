// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/computed.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/containment.h>
#include <dftracer/utils/dataframe/exec/eager.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>  // shared cell helpers
#include <dftracer/utils/dataframe/internal/column_data.h>  // dftu_series, BufferView
#include <dftracer/utils/dataframe/internal/column_read.h>  // read_u64
#include <dftracer/utils/dataframe/internal/decimal_arith.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/float_key.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/internal/nested_view.h>
#include <dftracer/utils/dataframe/internal/numeric_dispatch.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/radix_dedup.h>  // parallel dedup
#include <dftracer/utils/dataframe/internal/reshape.h>      // dictionary_of
#include <dftracer/utils/dataframe/internal/rest_column.h>  // struct_of_length
#include <dftracer/utils/dataframe/internal/row_keys.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/temporal_arith.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/internal/wrapping.h>
#include <dftracer/utils/dataframe/join.h>  // gathered_bytes
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/kernels/field_stat.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/group_by.h>
#include <dftracer/utils/dataframe/kernels/nan_rows.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/kernels/sort.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>  // row/cell hashing
#include <dftracer/utils/dstd/hash/xxh3.h>        // string cell hashing
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/try_reserve.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/fmt.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/json/line.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <numeric>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <type_traits>

dftu_series* dftu_chunk_results(
    dftracer::utils::dstd::Vector<dftu_series*>& parts) {
    dftracer::utils::dstd::Vector<dftracer::utils::dataframe::Series> owned;
    owned.reserve(parts.size());
    for (dftu_series* p : parts) owned.emplace_back(p);
    return dftracer::utils::dataframe::or_null(
        dftracer::utils::dataframe::chunked_column(std::move(owned)));
}

namespace dftracer::utils::dataframe {

namespace {

std::int64_t index_of(const DataFrame& b, dstd::StringView name) {
    for (std::size_t i = 0; i < b.names.size(); ++i)
        if (b.names[i] == name) return static_cast<std::int64_t>(i);
    return -1;
}

// The index of column `name`; a missing one is the NotFound error of op `who`.
dstd::Result<std::int64_t> require_index(const DataFrame& b,
                                         dstd::StringView name,
                                         dstd::StringView who) {
    const std::int64_t i = index_of(b, name);
    if (i < 0) return not_found<"{}: no column named {}">(who, name);
    return i;
}

dstd::Result<AggOp> agg_op_of(dstd::StringView op) {
#define DFTU_AGG_OP(id, code, str) \
    if (op == str) return AggOp::id;
#include <dftracer/utils/dataframe/agg_ops.def>
#undef DFTU_AGG_OP
    return not_found<"group_by: unknown aggregate op {}">(op);
}

}  // namespace

const char* to_string(Agg agg) noexcept {
    switch (agg) {
#define DFTU_AGG_OP(id, code, str) \
    case Agg::id:                  \
        return str;
#include <dftracer/utils/dataframe/agg_ops.def>
#undef DFTU_AGG_OP
    }
    return "count";
}

dstd::Result<Agg> agg_from_string(dstd::StringView name) {
#define DFTU_AGG_OP(id, code, str) \
    if (name == str) return Agg::id;
#include <dftracer/utils/dataframe/agg_ops.def>
#undef DFTU_AGG_OP
    return not_found<"agg_from_string: unknown aggregate op {}">(name);
}

namespace {

// Whether `col` is FLAT, or CHUNKED over FLAT chunks.
bool flat_or_flat_chunks(const dftu_series& col) {
    if (!col.is_chunked()) return col.encoding == Encoding::Flat;
    return std::all_of(col.nested.begin(), col.nested.end(),
                       [](const dftu_nested& n) {
                           return n.series->encoding == Encoding::Flat;
                       });
}

// An invalid Series stands for a part that could not be converted.
dstd::Result<void> all_converted(dstd::Span<const Series> parts) {
    for (const Series& p : parts)
        if (!p.valid())
            return invalid_argument<
                "concat: a dictionary part has a code out of range, or a part "
                "does not fit the type of the column">();
    return {};
}

// Whether the column of `parts`, one of `type`, is untyped: a part is, and no
// part has a type of its own. Nulls beside weak lists have none.
bool are_untyped(dstd::Span<const Series* const> parts, TypeId type);

}  // namespace

// The parts of one column as a CHUNKED column, or joined when they do not
// share one type and parameters. Nested parts stay chunks when their whole
// types (children and field names included) are equal, and every chunk of a
// nested column is FLAT; concat reconciles the rest. The chunks are untyped
// only when the column is.
dstd::Result<Series> chunked_column(dstd::Vector<Series> parts) {
    if (auto ok = all_converted(parts); !ok) return ok.error();
    if (parts.size() == 1) return std::move(parts.front());
    for (Series& p : parts) {
        if (!is_nested(p.type()) || flat_or_flat_chunks(*p.handle())) continue;
        // A SELECTION or DICTIONARY over a nested column is made FLAT first (a
        // copy of its rows), so its real nested type is compared and chunked.
        DFTRACER_UTILS_TRY(Series flat, try_materialize(*p.handle()));
        if (!flat.valid())
            return invalid_argument<
                "chunked_column: a nested part cannot be made flat">();
        p = std::move(flat);
    }
    const dstd::Vector<const Series*> ptrs = lazy_internal::column_ptrs(parts);
    const dftu_series& first = *parts.front().handle();
    const bool nested = is_nested(first.type);
    const DataType whole = nested ? parts.front().data_type() : DataType{};
    for (Series& p : parts) {
        const dftu_series* h = p.handle();
        if (h->type != first.type || !h->params.same(h->type, first.params) ||
            (nested && p.data_type() != whole))
            return concat_columns(ptrs);
    }
    const bool is_untyped = are_untyped(ptrs, first.type);
    dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
    chunks.reserve(parts.size());
    const auto add = [&](dstd::SharedPtr<dftu_series> chunk) {
        if (chunk->params.is_untyped(chunk->type) != is_untyped) {
            // Another column can hold this chunk too.
            chunk = adopt_series(new dftu_series(*chunk));
            chunk->params.set_untyped(chunk->type, is_untyped);
        }
        chunks.push_back(std::move(chunk));
    };
    for (Series& p : parts) {
        if (p.length() == 0) continue;
        dftu_series* h = p.release();
        if (h->is_chunked()) {
            for (const dftu_nested& n : h->nested) add(n.series);
            dftu_series_free(h);
        } else {
            add(adopt_series(h));
        }
    }
    if (chunks.empty()) add(adopt_series(parts.front().release()));
    if (chunks.size() == 1) return Series{new dftu_series(*chunks.front())};
    return Series{make_chunked(std::move(chunks))};
}

const dftu_series& flat_base(const dftu_series& c) {
    const dftu_series* base = &c;
    while (base->is_chunked() || ((base->encoding == Encoding::Selection ||
                                   base->encoding == Encoding::Dictionary) &&
                                  base->child()))
        base = base->nested.front().series.get();
    return *base;
}

dstd::Result<Series> try_nulls(TypeId type, std::int64_t n) {
    // A type with parameters of its own needs a column to take them from.
    const TypeId narrow = narrow_varwidth_type(type);
    if (!byte_width(type) && narrow != TypeId::String &&
        narrow != TypeId::Binary)
        return Series{};
    Series like{new dftu_series()};
    like.handle()->type = type;
    return try_null_column_like(like, n);
}

// `bytes` zero bytes.
static dstd::Result<BufferView> try_zeros(std::size_t bytes) {
    DFTRACER_UTILS_TRY(BufferView zeros, try_make_buffer(bytes));
    if (bytes != 0) std::memset(writable(zeros), 0, bytes);
    return zeros;
}

dstd::Result<Series> try_null_column_like(const Series& like, std::int64_t n) {
    const dftu_series& h = flat_base(*like.handle());
    const TypeId t = h.type;
    n = std::max<std::int64_t>(n, 0);
    Series made{new dftu_series()};
    dftu_series& out = *made.handle();
    adopt_type_from(out, h);
    out.encoding = Encoding::Flat;
    out.length = n;
    if (n != 0) {
        DFTRACER_UTILS_TRY(out.validity, try_make_bitmap(n));
        out.null_count = n;
    }
    if (t == TypeId::Struct) {
        for (const dftu_nested& f : h.nested) {
            DFTRACER_UTILS_TRY(
                Series field,
                try_null_column_like(Series{dftu_series_share(f.series.get())},
                                     n));
            if (!field.valid()) return Series{};
            out.nested.push_back({adopt_series(field.release()), f.name});
        }
        return made;
    }
    if (t == TypeId::List || t == TypeId::LargeList || t == TypeId::Map ||
        t == TypeId::FixedSizeList) {
        if (!h.child()) return Series{};
        const bool fixed = t == TypeId::FixedSizeList;
        DFTRACER_UTILS_TRY(
            Series child,
            try_null_column_like(Series{dftu_series_share(h.child().get())},
                                 fixed ? n * h.fixed_size() : 0));
        if (!child.valid()) return Series{};
        if (!fixed) {
            DFTRACER_UTILS_TRY(out.offsets, try_zeros(offsets_bytes(t, n)));
        }
        out.set_child(adopt_series(child.release()));
        return made;
    }
    if (narrow_varwidth_type(t) == TypeId::String ||
        narrow_varwidth_type(t) == TypeId::Binary) {
        DFTRACER_UTILS_TRY(out.offsets, try_zeros(offsets_bytes(t, n)));
        DFTRACER_UTILS_TRY(out.data, try_zeros(0));
        return made;
    }
    if (!byte_width(t, h.fixed_size())) return Series{};
    DFTRACER_UTILS_TRY(
        out.data, try_zeros(t == TypeId::FixedSizeBinary
                                ? static_cast<std::size_t>(n) *
                                      static_cast<std::size_t>(h.fixed_size())
                                : buffer_bytes(t, n)));
    return made;
}

dstd::Result<Series> join_chunks(const Series& c) {
    if (c.encoding() != Encoding::Chunked) return c.share();
    dstd::Vector<Series> owned;
    owned.reserve(c.handle()->nested.size());
    dstd::Vector<const Series*> parts;
    parts.reserve(c.handle()->nested.size());
    for (const dftu_nested& n : c.handle()->nested) {
        // The text join reads no CONSTANT layer, so such a chunk is expanded.
        if (has_constant_layer(*n.series)) {
            DFTRACER_UTILS_TRY(Series flat, try_materialize(*n.series));
            owned.push_back(std::move(flat));
        } else {
            owned.emplace_back(dftu_series_share(n.series.get()));
        }
        if (!owned.back().valid())
            return invalid_argument<"concat: a chunk cannot be expanded">();
        parts.push_back(&owned.back());
    }
    return concat_columns(parts);
}

// One gather per column, each fanning out over its rows. The result is
// FLAT, so a frame that is filtered once and read many times pays the gather
// once; a run of rising indices is a slice of each column instead.
static dstd::Result<DataFrame> take_raw(
    const DataFrame& b, dstd::Span<const std::int64_t> indices) {
    DataFrame out;
    out.names = b.names;
    DFTRACER_UTILS_TRY(out.columns,
                       try_take_all(b.columns, indices.data(),
                                    static_cast<std::int64_t>(indices.size())));
    return out;
}

// The rows an argsort gives, an Int64 column of its own.
static dstd::Span<const std::int64_t> index_span(const Series& rows) {
    return {rows.data<std::int64_t>(), static_cast<std::size_t>(rows.length())};
}

// A filter keeping at least a quarter of a frame of this many rows or more
// hands out SELECTION views over the kept positions, so a column that is
// never read is never gathered. A smaller share would keep a parent many
// times the result's size alive.
constexpr std::int64_t DEFER_MIN_ROWS = std::int64_t{1} << 16;

// Whether any buffer under `c` is memory a caller may still write.
static bool has_lent(const dftu_series& c) {
    if (is_lent(c.data) || is_lent(c.offsets) || is_lent(c.validity))
        return true;
    if (c.blobs)
        for (const BufferView& b : *c.blobs)
            if (is_lent(b)) return true;
    for (const dftu_nested& n : c.nested)
        if (n.series && has_lent(*n.series)) return true;
    return false;
}

// Whether a view of `count` of `rows` rows over `data` keeps alive at most
// `times` the bytes of those rows: `data` can be a slice of a larger block.
static bool keeps_little(const BufferView& data, std::int64_t count,
                         std::int64_t rows, double times = 4.0) {
    if (!data.block() || rows == 0) return true;
    const double kept = static_cast<double>(data.size()) *
                        static_cast<double>(count) / static_cast<double>(rows);
    return static_cast<double>(data.block().size()) <= times * kept;
}

// How many data and validity buffers of the columns under `h` sit in the
// block of `v` (offsets and blobs are not counted). A copy of a handle
// copies its own buffers but shares the columns under it, so each of these
// is one reference however many copies hold it: `seen` keeps each once.
static std::uint32_t nested_uses(const BufferView& v, const dftu_series& h,
                                 dstd::Vector<const dftu_series*>& seen) {
    std::uint32_t n = 0;
    auto add = [&](const dftu_series& c) {
        if (std::find(seen.begin(), seen.end(), &c) != seen.end()) return;
        seen.push_back(&c);
        n += (c.data.block() == v.block()) + (c.validity.block() == v.block()) +
             nested_uses(v, c, seen);
    };
    for (const dftu_nested& c : h.nested)
        if (c.series) add(*c.series);
    if (h.labels)
        for (const dftu_nested& c : h.labels->levels)
            if (c.series) add(*c.series);
    return n;
}

// Whether something outside the caller holds the block of `v`. The caller
// holds `held` copies of each column and of the mask, each with its own
// references to their buffers, and one reference per use below them. The
// count is a snapshot; the other holder can drop it later, so the views
// this allows still keep a bounded share alive (VIEW_HELD_SHARE).
static bool held_elsewhere(const BufferView& v, const DataFrame& b,
                           const dftu_series& m, std::uint32_t held) {
    if (!v.block()) return true;
    std::uint32_t own = 0;
    dstd::Vector<const dftu_series*> seen;
    auto add = [&](const dftu_series& h) {
        own += held * ((h.data.block() == v.block()) +
                       (h.validity.block() == v.block())) +
               nested_uses(v, h, seen);
    };
    add(m);
    for (const Series& c : b.columns) add(*c.handle());
    return v.block().use_count() > own;
}

// A filter keeping under a quarter but at least this share of the rows
// views a column held elsewhere: such a view keeps at most this many times
// its rows' bytes alive if the other holder lets go.
constexpr std::int64_t VIEW_HELD_SHARE = 16;
constexpr double HELD_TIMES = static_cast<double>(VIEW_HELD_SHARE);

// The rows of `columns` at the ascending positions `idx`, gathered.
static dstd::Result<dstd::Vector<Series>> gather_rows(
    dstd::Span<const Series> columns, const dftu_series& m, std::int64_t n,
    const std::int64_t* idx, std::int64_t count) {
    // A FLAT Bool mask of the frame's length with no nulls is its own bitmap.
    if (!m.is_chunked() && m.encoding == Encoding::Flat &&
        m.type == TypeId::Bool && m.length == n && !m.validity.block())
        return try_filter_all(columns, m.data.data(), m.length, idx, count);
    return try_take_all_ascending(columns, idx, count);
}

// Which columns of `b` a filter keeping `count` rows by `m` hands out as
// views; empty when it gathers them all.
static dstd::Vector<bool> view_columns(const DataFrame& b, const dftu_series& m,
                                       std::int64_t count, std::uint32_t held) {
    const std::int64_t rows = b.num_rows();
    const bool quarter = count * 4 >= rows;
    const bool sparse_views =
        held > 0 && count > 0 && !quarter && count * VIEW_HELD_SHARE >= rows;
    const bool defer =
        rows >= DEFER_MIN_ROWS && m.length == rows &&
        (quarter || sparse_views) &&
        std::none_of(b.columns.begin(), b.columns.end(),
                     [](const Series& c) { return has_lent(*c.handle()); });
    if (!defer) return {};
    // FLAT columns of fixed-width values and VIEW columns become views; the
    // rest are gathered. FLAT text is gathered: a view of it could keep the
    // long strings it dropped, which the share of rows does not bound. A
    // VIEW column's strings sit in blobs that its gather shares too, so a
    // view of it keeps no more text alive than the copy would.
    dstd::Vector<bool> is_flat(b.columns.size(), false);
    bool any_view = false;
    for (std::size_t i = 0; i < b.columns.size(); ++i) {
        const dftu_series& h = *b.columns[i].handle();
        if (!((h.encoding == Encoding::Flat &&
               byte_width(h.type).has_value()) ||
              h.encoding == Encoding::View))
            continue;
        is_flat[i] =
            quarter ? keeps_little(h.data, count, rows) &&
                          keeps_little(h.validity, count, rows)
                    : is_owned(h.data) && is_owned(h.validity) &&
                          keeps_little(h.data, count, rows, HELD_TIMES) &&
                          keeps_little(h.validity, count, rows, HELD_TIMES) &&
                          held_elsewhere(h.data, b, m, held) &&
                          held_elsewhere(h.validity, b, m, held);
        any_view = any_view || is_flat[i];
    }
    if (!any_view) return {};
    return is_flat;
}

// The rows `mask` keeps, or all of them when it has nulls or another layout.
static std::int64_t kept_rows(const Series& mask) {
    const dftu_series& m = *mask.handle();
    const std::int64_t n = mask.length();
    if (n <= 0 || m.is_chunked() || m.encoding != Encoding::Flat ||
        m.type != TypeId::Bool || m.validity.block() || !m.data.block())
        return n;
    const std::uint8_t* bits = m.data.data();
    std::int64_t count = 0;
    const std::int64_t whole = n / 8;
    for (std::int64_t i = 0; i < whole; ++i) count += std::popcount(bits[i]);
    for (std::int64_t r = whole * 8; r < n; ++r)
        count += (bits[r >> 3] >> (r & 7)) & 1;
    return count;
}

// The rows of `b` that `mask` keeps, with no index rule applied.
static dstd::Result<DataFrame> kept_raw(const DataFrame& b, const Series& mask,
                                        Series& positions, std::uint32_t held) {
    DFTRACER_UTILS_TRY(positions, try_mask_index_column(mask));
    const auto* idx = positions.data<std::int64_t>();
    const std::int64_t count = positions.length();
    const dftu_series& m = *mask.handle();
    const std::int64_t rows = b.num_rows();
    DataFrame out;
    out.names = b.names;
    const dstd::Vector<bool> is_flat = view_columns(b, m, count, held);
    dstd::Vector<Series> flat;
    dstd::Vector<Series> rest;
    if (!is_flat.empty())
        for (std::size_t i = 0; i < b.columns.size(); ++i)
            (is_flat[i] ? flat : rest).push_back(b.columns[i].share());
    const dstd::Span<const Series> gathered =
        is_flat.empty() ? dstd::Span<const Series>(b.columns) : rest;
    DFTRACER_UTILS_TRY(dstd::Vector<Series> copies,
                       gather_rows(gathered, m, rows, idx, count));
    if (is_flat.empty()) {
        out.columns = std::move(copies);
        return out;
    }
    DFTRACER_UTILS_TRY(dstd::Vector<Series> views,
                       try_select_rows(flat, positions));
    out.columns.reserve(b.columns.size());
    std::size_t v = 0;
    std::size_t c = 0;
    for (std::size_t i = 0; i < b.columns.size(); ++i)
        out.columns.push_back(std::move(is_flat[i] ? views[v++] : copies[c++]));
    return out;
}

dstd::Result<DataFrame> try_filter_raw(dstd::StringView who, const DataFrame& b,
                                       const Series& mask, Series& positions,
                                       std::uint32_t held) {
    return named(who, kept_raw(b, mask, positions, held));
}

// The bytes of every buffer under `h`, a gather's bound for any column.
static std::size_t column_bytes(const dftu_series& h) {
    std::size_t bytes = h.data.size() + h.validity.size() + h.offsets.size();
    if (h.blobs)
        for (const BufferView& b : *h.blobs) bytes += b.size();
    for (const dftu_nested& c : h.nested)
        if (c.series) bytes += column_bytes(*c.series);
    return bytes;
}

std::size_t held_bytes(const Series& s) {
    return s.valid() ? column_bytes(*s.handle()) : 0;
}

std::size_t filter_bytes(const DataFrame& b, const Series& mask,
                         std::uint32_t held) {
    const dftu_series& m = *mask.handle();
    const std::int64_t n = mask.length();
    if (n <= 0) return 0;
    const std::int64_t count = kept_rows(mask);
    const dstd::Vector<bool> is_flat = view_columns(b, m, count, held);
    // A fixed-width column gathers its share of rows. Text can keep most of
    // its bytes in a few rows, so it counts whole.
    double gathered = 0.0;
    std::size_t whole = 0;
    for (std::size_t i = 0; i < b.columns.size(); ++i) {
        if (!is_flat.empty() && is_flat[i]) continue;
        const dftu_series& h = *b.columns[i].handle();
        if (h.encoding == Encoding::Flat && byte_width(h.type).has_value()) {
            gathered += static_cast<double>(h.data.size() + h.validity.size());
            continue;
        }
        whole += column_bytes(h);
    }
    return static_cast<std::size_t>(count) * sizeof(std::int64_t) + whole +
           static_cast<std::size_t>(gathered * static_cast<double>(count) /
                                    static_cast<double>(n));
}

static dstd::Result<DataFrame> slice_raw(const DataFrame& b,
                                         std::int64_t offset,
                                         std::int64_t len) {
    const std::int64_t nrows = b.num_rows();
    offset = std::clamp<std::int64_t>(offset, 0, nrows);
    len = std::clamp<std::int64_t>(len, 0, nrows - offset);
    if (offset == 0 && len == nrows) {
        DataFrame out;
        out.names = b.names;
        out.columns.reserve(b.columns.size());
        for (const Series& c : b.columns) out.columns.push_back(c.share());
        return out;
    }
    DataFrame out;
    out.names = b.names;
    out.columns.reserve(b.columns.size());
    dstd::RawBuffer<std::int64_t> indices;
    for (const Series& c : b.columns) {
        DFTRACER_UTILS_TRY(Series rows,
                           try_run(*c.handle(), offset, len, indices));
        out.columns.push_back(std::move(rows));
    }
    return out;
}

DataFrame head(const DataFrame& b, std::int64_t n) { return slice(b, 0, n); }

static dstd::Result<DataFrame> select_raw(
    const DataFrame& b, dstd::Span<const dstd::String> names) {
    DataFrame out;
    out.names.reserve(names.size());
    out.columns.reserve(names.size());
    for (const dstd::String& name : names) {
        const dstd::Result<std::int64_t> i = require_index(b, name, "select");
        if (!i) return i.error();
        out.names.push_back(b.names[static_cast<std::size_t>(*i)]);
        out.columns.push_back(b.columns[static_cast<std::size_t>(*i)].share());
    }
    return out;
}

static dstd::Result<DataFrame> rename_raw(
    const DataFrame& b, dstd::Span<const dstd::String> new_names) {
    if (new_names.size() != b.columns.size())
        return invalid_argument<"rename: name count must match columns">();
    DataFrame out;
    out.names.reserve(new_names.size());
    for (const dstd::String& n : new_names)
        out.names.push_back(dstd::SharedString{n});
    out.columns.reserve(b.columns.size());
    for (const Series& c : b.columns) out.columns.push_back(c.share());
    return out;
}

// Whether `col` can stand as `name` beside `others` columns of `b`.
static dstd::Result<void> check_length(const DataFrame& b,
                                       dstd::StringView name, const Series& col,
                                       std::size_t others) {
    if (others > 0 && col.length() != b.num_rows())
        return invalid_argument<
            "with_column: column {} has length {} but the frame has {} "
            "rows">(name, col.length(), b.num_rows());
    return {};
}

static dstd::Result<DataFrame> with_columns_at_raw(
    const DataFrame& b, dstd::Span<const std::int64_t> places,
    dstd::Span<const Series> columns) {
    DataFrame out;
    out.names = b.names;
    out.columns.reserve(b.columns.size());
    for (const Series& c : b.columns) out.columns.push_back(c.share());
    for (std::size_t k = 0; k < places.size(); ++k) {
        if (places[k] < 0 || places[k] >= std::ssize(b.columns))
            return invalid_argument<"with_column: no column at place {}">(
                places[k]);
        const auto place = static_cast<std::size_t>(places[k]);
        auto fits =
            check_length(b, b.names[place], columns[k], b.columns.size() - 1);
        if (!fits) return fits.error();
        out.columns[place] = columns[k].share();
    }
    return out;
}

static dstd::Result<DataFrame> with_column_raw(const DataFrame& b,
                                               dstd::StringView name,
                                               const Series& col) {
    const std::int64_t i = index_of(b, name);
    if (i >= 0) return with_columns_at_raw(b, {&i, 1}, {&col, 1});
    auto fits = check_length(b, name, col, b.columns.size());
    if (!fits) return fits.error();
    DataFrame out = b.share();
    out.names.push_back(dstd::SharedString{name});
    out.columns.push_back(col.share());
    return out;
}

namespace {

// What a gather of every row of `c` allocates. The values of a dictionary and
// the text of views stay shared.
std::size_t gathered_bytes(const Series& c) {
    const dftu_series& h = *c.handle();
    const bool is_selection = h.encoding == Encoding::Selection && h.child();
    const Encoding from = is_selection ? h.child()->encoding : h.encoding;
    if (from == Encoding::Dictionary || from == Encoding::View) {
        constexpr std::size_t VIEW_BYTES = 16;
        return dstd::bits::mul_sat(
            static_cast<std::size_t>(h.length),
            1 + (from == Encoding::View ? VIEW_BYTES : sizeof(std::int32_t)));
    }
    if (is_selection) return spill::flat_bytes(c);
    // Chunks over different dictionaries join into a new one.
    if (!h.is_chunked() || is_nested(h.type) ||
        std::any_of(h.nested.begin(), h.nested.end(), [&](const auto& chunk) {
            const auto& first = h.nested.front().series->child();
            return chunk.series->encoding == Encoding::Dictionary &&
                   (!first ||
                    !keeps_dictionary(*first, *chunk.series->child()));
        }))
        return spill::columns_bytes({&c, 1});
    std::size_t bytes = 0;
    for (const dftu_nested& chunk : h.nested)
        bytes = dstd::bits::add_sat(
            bytes,
            gathered_bytes(Series{dftu_series_share(chunk.series.get())}));
    return bytes;
}

bool has_codes(const dftu_series& h) {
    return h.encoding == Encoding::Dictionary && h.data.block();
}

// Compares text by entry rank, a rank a row when that takes fewer ranks.
dstd::Result<Series> dictionary_key(const Series& column, const Series& codes) {
    const dftu_series& h = *column.handle();
    Series values{dftu_series_dictionary_values(&h)};
    if (!is_string_column(h)) return dictionary_of(codes, values);
    if (h.length >= values.length()) {
        DFTRACER_UTILS_TRY(const Series ranked, try_series([&] {
                               return values.rank(RankMethod::Dense);
                           }));
        return dictionary_of(codes, ranked);
    }
    IdVector ranks;
    std::int32_t rank_count = 0;
    DFTRACER_UTILS_TRY_VOID(dictionary_ranks(&h, ranks, rank_count));
    DFTRACER_UTILS_TRY(auto out,
                       MarkedColumn<std::int32_t>::try_make(h.length));
    for (std::int64_t i = 0; i < h.length; ++i) {
        out[i] = ranks[static_cast<std::size_t>(i)];
        if (out[i] >= 0) out.mark(i);
    }
    return std::move(out).finish(TypeId::Int32);
}

}  // namespace

std::size_t sort_peak_bytes(const DataFrame& frame, std::size_t key_count) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    const auto order = mul_sat(static_cast<std::size_t>(frame.num_rows()),
                               sizeof(std::int64_t));
    // The output gather keeps the permutation after the scratch is gone.
    // Two packed keys per row during a merge, plus the key passes.
    constexpr std::size_t PACKED_WORDS = 4;
    std::size_t gather = order;
    for (const Series& column : frame.columns) {
        gather = add_sat(gather, gathered_bytes(column));
        if (is_nested(column.type()))
            gather = add_sat(gather, spill::child_index_bytes(column));
    }
    return std::max(mul_sat(order, PACKED_WORDS + key_count), gather);
}

namespace {

std::uint64_t sort_spill_budget(const DataFrame& frame, std::size_t key_count) {
    if (frame.num_rows() < 2 || key_count == 0) return 0;
    using dstd::bits::add_sat;
    const auto rows = static_cast<std::size_t>(frame.num_rows());
    std::size_t bytes = 0;
    for (const Series& column : frame.columns)
        bytes = add_sat(bytes, gathered_bytes(column));
    const std::size_t need = sort_peak_bytes(frame, key_count);
    // What the runs of a spill hold.
    std::size_t flat = 0;
    for (const Series& column : frame.columns)
        flat = add_sat(flat, column.encoding() == Encoding::Dictionary
                                 ? gathered_bytes(column)
                                 : spill::flat_bytes(column));
    auto budget = memory::detail::Manager::get().budget();
    const auto cap = memory::explicit_hard_cap();
    if (cap != 0) {
        const auto limit = memory::detail::limit_of(cap, true);
        if (memory::detail::past_limit(need, limit))
            memory::detail::Manager::get().trim();
        const auto backed = memory::detail::backed_total();
        budget =
            std::min(budget, limit.fallible - std::min(limit.fallible, backed));
    }
    if (need <= budget) return 0;
    // A write of a run asks for up to six copies of a whole row. Where the
    // gather shares text that makes them pass the budget, the sort in memory
    // takes less.
    constexpr std::size_t WRITE_COPIES = 6;
    if (flat > bytes && flat / rows > budget / WRITE_COPIES) return 0;
    // The merge and the collected result coexist.
    return std::max<std::uint64_t>(
        1, budget / (cap ? share::OUTPUT : share::SPILL_STATE));
}

// Whether two dictionary value columns are one column: the same object, or
// views over the same buffers (slices of one Arrow dictionary array import as
// separate objects over them).
bool same_values(const dftu_series& a, const dftu_series& b) {
    if (a.encoding != Encoding::Flat) return false;
    if (&a == &b) return true;
    return a.type == b.type && a.params.same(a.type, b.params) &&
           b.encoding == Encoding::Flat && a.length == b.length &&
           a.data.block() && a.data.data() == b.data.data() &&
           a.offsets.data() == b.offsets.data() &&
           a.validity.data() == b.validity.data();
}

// Whether `h` is chunks that all are dictionaries.
bool is_all_dictionaries(const dftu_series& h) {
    return h.is_chunked() &&
           std::all_of(h.nested.begin(), h.nested.end(), [](const auto& chunk) {
               return chunk.series->encoding == Encoding::Dictionary;
           });
}

dstd::Vector<Series> chunks_of(const Series& c) {
    dstd::Vector<Series> parts;
    if (!c.handle()->is_chunked() || c.handle()->nested.empty()) {
        parts.push_back(c.share());
        return parts;
    }
    for (const dftu_nested& chunk : c.handle()->nested)
        parts.emplace_back(dftu_series_share(chunk.series.get()));
    return parts;
}

template <class Off>
dstd::Result<void> trim_list_child(Series& column, Series& child,
                                   dstd::Span<const Off> offsets);

// Whether the rows of `list` show every row of its child. True for a column
// that is no list.
bool has_whole_child(const Series& list) {
    const auto is_whole = [&](const auto& offsets) {
        const auto rows = list.handle()->child()->length;
        return offsets.empty() ? rows == 0
                               : offsets.back() - offsets.front() == rows;
    };
    if (list.type() == TypeId::LargeList)
        return is_whole(list.offsets64_span());
    if (list.type() == TypeId::List || list.type() == TypeId::Map)
        return is_whole(list.offsets_span());
    return true;
}

// Whether `h` is chunks, or holds a field that is, at any depth.
bool has_chunks(const dftu_series& h) {
    return h.is_chunked() || (h.encoding == Encoding::Flat &&
                              std::any_of(h.nested.begin(), h.nested.end(),
                                          [](const dftu_nested& n) {
                                              return has_chunks(*n.series);
                                          }));
}

// Whether all of `parts`, dictionary columns, are over one dictionary.
bool has_one_dictionary(dstd::Span<const Series> parts) {
    const auto& values = parts.front().handle()->child();
    return std::all_of(parts.begin(), parts.end(), [&](const Series& part) {
        const auto& other = part.handle()->child();
        return other == values || same_values(*other, *values);
    });
}

// The rows of `parts` over one dictionary; invalid when they do not join.
dstd::Result<Series> join_codes(dstd::Span<const Series> parts) {
    const bool is_one = has_one_dictionary(parts);
    dstd::Vector<Series> codes;
    if (is_one)
        for (const Series& part : parts)
            codes.emplace_back(dftu_series_dictionary_codes(part.handle()));
    dstd::Vector<const Series*> each;
    for (const Series& part : is_one ? dstd::Span<const Series>(codes) : parts)
        each.push_back(&part);
    if (!is_one) return concat_dictionaries(each);
    auto joined = concat_columns(each);
    if (joined && joined->valid())
        spill::restore_shared(*joined->handle(), *parts.front().handle());
    return joined;
}

// Gives the chunks `parts` of one column one dictionary at each place, at any
// depth, where they have dictionaries that join. Only codes are copied, and
// none below a list of nested values that has rows no list shows. The result
// is the first chunk with these dictionaries, and with an empty column at
// every other place.
dstd::Result<Series> share_dictionaries(dstd::Vector<Series>& parts) {
    for (Series& part : parts) {
        if (!is_all_dictionaries(*part.handle())) continue;
        auto joined = join_codes(chunks_of(part));
        if (!joined) return joined.error();
        if (joined->valid()) part = std::move(*joined);
    }
    const dftu_series& first = *parts.front().handle();
    const auto all = [&](auto is_fit) {
        return std::all_of(parts.begin(), parts.end(), [&](const Series& part) {
            return is_fit(*part.handle());
        });
    };
    if (all([](const dftu_series& h) { return has_codes(h); })) {
        if (!has_one_dictionary(parts)) {
            auto joined = join_codes(parts);
            if (!joined) return joined.error();
            if (!joined->valid()) return Series::flat_i64(nullptr, 0);
            std::int64_t at = 0;
            for (Series& part : parts) {
                const std::int64_t rows = part.length();
                DFTRACER_UTILS_TRY(part,
                                   try_slice(*joined->handle(), at, rows));
                at += rows;
            }
        }
        return parts.front().share();
    }
    const std::size_t fields = first.nested.size();
    if (fields == 0 || !all([&](const dftu_series& h) {
            return h.encoding == Encoding::Flat && h.nested.size() == fields;
        }))
        return Series::flat_i64(nullptr, 0);
    dstd::Vector<Series> out;
    for (const Series& part : parts)
        out.emplace_back(new dftu_series(*part.handle()));
    Series shape{new dftu_series(first)};
    for (std::size_t i = 0; i < fields; ++i) {
        const auto can_slice = [i](const Series& part) {
            const dftu_series& child = *part.handle()->nested[i].series;
            return has_codes(child) || is_all_dictionaries(child);
        };
        const bool is_joined =
            out.size() > 1 || has_chunks(*first.nested[i].series);
        // Decided for all chunks before any of them changes.
        const bool can_share =
            !is_joined ||
            std::all_of(out.begin(), out.end(), [&](const Series& part) {
                return can_slice(part) || has_whole_child(part);
            });
        if (!can_share) {
            shape.handle()->nested[i].series =
                adopt_series(Series::flat_i64(nullptr, 0).release());
            continue;
        }
        dstd::Vector<Series> children;
        for (Series& part : out) {
            Series child{
                dftu_series_share(part.handle()->nested[i].series.get())};
            if (is_joined && can_slice(part)) {
                if (part.type() == TypeId::LargeList) {
                    DFTRACER_UTILS_TRY_VOID(
                        trim_list_child(part, child, part.offsets64_span()));
                } else if (part.type() == TypeId::List ||
                           part.type() == TypeId::Map) {
                    DFTRACER_UTILS_TRY_VOID(
                        trim_list_child(part, child, part.offsets_span()));
                }
            }
            children.push_back(std::move(child));
        }
        auto shared = share_dictionaries(children);
        if (!shared) return shared.error();
        shape.handle()->nested[i].series = adopt_series(shared->release());
        for (std::size_t k = 0; k < out.size(); ++k)
            out[k].handle()->nested[i].series =
                adopt_series(children[k].release());
    }
    parts = std::move(out);
    return shape;
}

// `c` with the codes of each dictionary that `shape` has in its place.
Series codes_of(const Series& c, const dftu_series& shape) {
    const dftu_series& h = *c.handle();
    if (has_codes(shape)) return Series{dftu_series_dictionary_codes(&h)};
    if (shape.encoding != Encoding::Flat || shape.nested.empty())
        return c.share();
    auto* out = new dftu_series(h);
    for (std::size_t i = 0; i < out->nested.size(); ++i) {
        dftu_nested& n = out->nested[i];
        n.series =
            adopt_series(codes_of(Series{dftu_series_share(n.series.get())},
                                  *shape.nested[i].series)
                             .release());
    }
    return Series{out};
}

// Gives the codes in `out`, sorted rows of codes_of() with the shape
// `original`, their dictionaries.
void restore_dictionaries(dftu_series& out, const dftu_series& original) {
    if (has_codes(original)) return spill::restore_shared(out, original);
    if (original.encoding != Encoding::Flat || original.nested.empty()) return;
    if (!out.is_chunked() && out.encoding != Encoding::Flat)
        dstd::fatal("sort: a nested column did not leave the spill flat");
    for (std::size_t i = 0; i < out.nested.size(); ++i)
        restore_dictionaries(
            *out.nested[i].series,
            out.is_chunked() ? original : *original.nested[i].series);
}

dstd::Result<DataFrame> spill_sort(const DataFrame& frame,
                                   dstd::Span<const Series* const> keys,
                                   dstd::Vector<bool> descending,
                                   dstd::Vector<bool> nulls_last,
                                   std::uint64_t budget) {
    DataFrame input;
    dstd::Vector<Series> columns;
    for (const Series& c : frame.columns) {
        const bool is_split = is_all_dictionaries(*c.handle());
        auto one = is_split ? join_chunks(c) : c.share();
        if (!one) return one.error();
        if (!is_nested(c.type())) {
            input.columns.push_back(codes_of(*one, *one->handle()));
            columns.push_back(std::move(*one));
            continue;
        }
        dstd::Vector<Series> parts = chunks_of(*one);
        auto shape = share_dictionaries(parts);
        if (!shape) return shape.error();
        for (Series& part : parts) part = codes_of(part, *shape->handle());
        columns.push_back(std::move(*shape));
        auto codes = chunked_column(std::move(parts));
        if (!codes) return codes.error();
        input.columns.push_back(std::move(*codes));
    }
    dstd::Vector<dstd::String> by;
    for (const Series* key : keys) {
        auto at = static_cast<std::size_t>(key - frame.columns.data());
        const Series& column = columns[at];
        if (column.encoding() == Encoding::Dictionary) {
            // The original codes stay for the output.
            auto ranked = dictionary_key(column, input.columns[at]);
            if (!ranked) return ranked.error();
            at = input.columns.size();
            input.columns.push_back(std::move(*ranked));
        }
        by.push_back(dstd::fmt<"{}">(at));
    }
    for (std::size_t i = 0; i < input.columns.size(); ++i)
        input.names.emplace_back(dstd::fmt<"{}">(i));
    const auto rows = static_cast<std::size_t>(frame.num_rows());
    // A run is written flat, one batch at a time.
    std::size_t flat = 0;
    for (const Series& c : input.columns)
        flat = dstd::bits::add_sat(flat, spill::flat_bytes(c));
    const auto batch = std::min(
        lazy_internal::rows_within(budget, flat / rows,
                                   lazy_internal::DEFAULT_BATCH_SIZE),
        lazy_internal::rows_within(budget / share::SMALL,
                                   spill::columns_bytes(input.columns) / rows,
                                   lazy_internal::DEFAULT_BATCH_SIZE));
    DFTRACER_UTILS_TRY(
        DataFrame out,
        exec::run_streamed(
            lazy(std::move(input))
                .sort_by_multi(std::move(by), std::move(descending),
                               std::move(nulls_last))
                .memory_budget(budget),
            batch));
    out.names = frame.names;
    out.columns.resize(columns.size());
    for (std::size_t i = 0; i < columns.size(); ++i)
        restore_dictionaries(*out.columns[i].handle(), *columns[i].handle());
    return out;
}

}  // namespace

static dstd::Result<DataFrame> sort_by_raw(const DataFrame& b,
                                           dstd::StringView name,
                                           bool descending, bool nulls_last) {
    const dstd::Result<std::int64_t> k = require_index(b, name, "sort_by");
    if (!k) return k.error();
    if (auto known = common::configure_memory_from_env(); !known)
        return known.error();
    const auto at = static_cast<std::size_t>(*k);
    if (is_orderable_type(b.columns[at].type()))
        if (const auto budget = sort_spill_budget(b, 1)) {
            const Series* keys[] = {&b.columns[at]};
            return spill_sort(b, keys, {descending}, {nulls_last}, budget);
        }
    return sort_in_memory(b, at, descending, nulls_last, nullptr, "sort");
}

dstd::Result<DataFrame> sort_in_memory(const DataFrame& b, std::size_t at,
                                       bool descending, bool nulls_last,
                                       RowVector* rows, dstd::StringView who) {
    const Series& key = b.columns[at];
    DFTRACER_UTILS_TRY(const Series order,
                       named(who, try_argsort(key, descending, nulls_last)));
    if (!order.valid())
        return invalid_argument<
            "sort_by: column {} has no order (nested type)">(
            b.names[at].view());
    if (rows) {
        const auto picked = order.values<std::int64_t>();
        DFTRACER_UTILS_TRY_VOID(named(who, rows->try_resize(picked.size())));
        std::copy(picked.begin(), picked.end(), rows->begin());
    }
    dstd::Result<DataFrame> taken = take_raw(b, index_span(order));
    if (taken || !taken.error().is(dstd::Condition::OutOfMemory)) return taken;
    // With no room for a copy, the rows are a view of `b` in this order, unless
    // a caller may still write the memory of `b`.
    for (const Series& c : b.columns)
        if (has_lent(*c.handle())) return named(who, std::move(taken));
    DataFrame out;
    out.names = b.names;
    DFTRACER_UTILS_TRY(out.columns,
                       named(who, try_select_rows(b.columns, order)));
    return out;
}

static dstd::Result<DataFrame> topk_raw(const DataFrame& b,
                                        dstd::StringView name, std::int64_t k,
                                        bool largest) {
    const dstd::Result<std::int64_t> j = require_index(b, name, "topk");
    if (!j) return j.error();
    DFTRACER_UTILS_TRY(
        const Series ind,
        named("topk", try_topk_indices(b.columns[static_cast<std::size_t>(*j)],
                                       k, largest)));
    if (!ind.valid())
        return invalid_argument<"topk: column {} has no order (nested type)">(
            name);
    return named("topk", take_raw(b, index_span(ind)));
}

namespace {

bool has_values(const Series& c) {
    const Encoding e = c.encoding();
    if (e != Encoding::Selection && e != Encoding::Dictionary)
        return c.null_count() < c.length();
    // These count their nulls row by row, and most have a value near the top.
    for (std::int64_t i = 0; i < c.length(); ++i)
        if (!c.is_null(i)) return true;
    return false;
}

// Whether `c` has no say in the type of a column with values beside it.
bool is_as_nulls(const Series& c) { return is_weak_list(c) || !has_values(c); }

// The number type that number columns of several types meet in.
struct NumberMeet {
    bool has_ints = false;
    bool has_others = false;
    bool has_negative = false;
    bool is_past_i64 = false;

    void add(const Series& c) {
        if (has_others || (c.length() > 0 && is_as_nulls(c))) return;
        if (c.type() != TypeId::Int64 && c.type() != TypeId::Uint64) {
            has_others = true;
            return;
        }
        has_ints = true;
        bool& has_top = c.type() == TypeId::Uint64 ? is_past_i64 : has_negative;
        has_top = has_top || int_top_bit(c);
    }

    TypeId type() const {
        if (has_others || !has_ints) return TypeId::Float64;
        return meet_int_types(has_negative, is_past_i64)
            .value_or(TypeId::Float64);
    }
};

}  // namespace

bool has_value(const Series& c) { return has_values(c); }

TypeId meet_number_types(dstd::Span<const Series* const> parts) {
    NumberMeet meet;
    // The integers are read only when no other number decides.
    for (const bool is_int : {false, true})
        for (const Series* c : parts)
            if (is_int ==
                (c->type() == TypeId::Int64 || c->type() == TypeId::Uint64))
                meet.add(*c);
    return meet.type();
}

dstd::Result<Series> concat_struct_by_name(
    dstd::Span<const Series> mats, JoinLabels labels = JoinLabels::Always);
// `child` gives a flat column, for one inside a nested column.
dstd::Result<Series> concat_parts(dstd::Span<const Series* const> parts,
                                  bool child,
                                  JoinLabels labels = JoinLabels::Always);

bool is_open_type(const DataType& t) {
    return t.id == TypeId::Unknown ||
           std::any_of(t.fields.begin(), t.fields.end(),
                       [](const Field& f) { return is_open_type(f.type); });
}

namespace {

// What two types meet in when one of them has no fields.
dstd::Optional<DataType> meet_flat_types(DataType a, const DataType& b) {
    if (a == b) return a;
    if (a.id == TypeId::Unknown || b.id == TypeId::Unknown)
        return a.id == TypeId::Unknown ? b : std::move(a);
    const auto unit = finer_unit(a.time_unit(), b.time_unit());
    const auto is_time = [](TypeId t) {
        return t == TypeId::Time32 || t == TypeId::Time64;
    };
    if (is_time(a.id) && is_time(b.id)) return time_of(unit);
    if (a.id != b.id || a.timezone_id() != b.timezone_id())
        return dstd::nullopt;
    if (a.id == TypeId::Timestamp || a.id == TypeId::Duration)
        return a.set_time_unit(unit);
    if (a.id == TypeId::Decimal128 || a.id == TypeId::Decimal256) {
        const auto scale = std::max(a.decimal_scale(), b.decimal_scale());
        const auto digits = [scale](const DataType& t) {
            return std::int64_t{scale} - t.decimal_scale() +
                   t.decimal_precision();
        };
        const auto limit = a.id == TypeId::Decimal128
                               ? DECIMAL128_MAX_PRECISION
                               : DECIMAL256_MAX_PRECISION;
        return a.set_decimal(static_cast<std::int32_t>(std::min<std::int64_t>(
                                 limit, std::max(digits(a), digits(b)))),
                             scale);
    }
    return dstd::nullopt;
}

// `is_open` when no cast makes the column one type: a member then has a type of
// its own only when both sides have that type.
dstd::Optional<DataType> meet_types(DataType a, const DataType& b,
                                    bool is_open) {
    if (!is_nested(a.id) || a.id != b.id) {
        const bool is_same = a == b;
        auto met = meet_flat_types(std::move(a), b);
        if (met && is_open && !is_same) return scalar(TypeId::Unknown);
        return met;
    }
    if (a.fixed_size() != b.fixed_size() || a.fields.size() != b.fields.size())
        return dstd::nullopt;
    for (std::size_t i = 0; i < a.fields.size(); ++i) {
        auto& f = a.fields[i];
        if (f.name != b.fields[i].name) return dstd::nullopt;
        auto child = meet_types(std::move(f.type), b.fields[i].type, is_open);
        if (!child) return dstd::nullopt;
        // Series::data_type() cannot preserve Arrow's required field flag.
        f.nullable = true;
        f.type = std::move(*child);
    }
    return a;
}

}  // namespace

dstd::Optional<DataType> concat_type(DataType a, const DataType& b) {
    const bool is_open = is_open_type(a) || is_open_type(b);
    return meet_types(std::move(a), b, is_open);
}

namespace {

dstd::Result<Series> child_rows(const Series& child, std::int64_t first,
                                std::int64_t count);

// The type that parts of one family meet in: times of the finest unit, decimals
// of the largest scale. The first part with values gives the time zone.
struct ParamJoin {
    DataType type;
    bool has_zone = false;
    bool is_clash = false;

    void add(DataType part, bool part_has_values) {
        if (type.id == TypeId::Unknown) {
            type = std::move(part);
            has_zone = part_has_values;
            return;
        }
        const bool sets_zone =
            !has_zone && (part_has_values || type.timezone_id() == 0);
        if (sets_zone)
            type.set_timezone(part.timezone());
        else if (!part_has_values)
            part.set_timezone(type.timezone());
        has_zone = has_zone || part_has_values;
        if (auto met = concat_type(type, part))
            type = std::move(*met);
        else
            is_clash = true;
    }
};

bool concat_types_differ(const dftu_series& a, const dftu_series& b) {
    return a.type != b.type || a.time_unit() != b.time_unit() ||
           a.params.timezone_id(a.type) != b.params.timezone_id(b.type) ||
           a.decimal_scale() != b.decimal_scale() ||
           a.decimal_precision() != b.decimal_precision();
}

dstd::Result<void> mask_concat_nulls(Series& column) {
    if (!column.null_count()) return {};
    DFTRACER_UTILS_TRY(auto rows, run_of_rows(0, column.length()));
    for (std::int64_t& row : rows)
        if (column.is_null(row)) row = -1;
    DFTRACER_UTILS_TRY(column, try_take(*column.handle(), rows));
    if (!column.valid())
        return invalid_argument<"concat: cannot gather nested rows">();
    return {};
}

// `part`, the values below a nested column, with a null in each row that
// `hidden` marks. Every other value keeps its type and place.
dstd::Result<Series> hide_rows(const Series& part,
                               const Scratch<std::uint8_t>& hidden) {
    if (!part.valid()) return Series{};
    DFTRACER_UTILS_TRY(Series out, try_materialize(*part.handle()));
    if (!out.valid()) return out;
    const std::int64_t rows = out.length();
    DFTRACER_UTILS_TRY(BufferView validity, try_make_bitmap(rows));
    std::uint8_t* bits = writable(validity);
    std::int64_t nulls = 0;
    for (std::int64_t i = 0; i < rows; ++i) {
        if (hidden[static_cast<std::size_t>(i)] || out.is_null(i))
            ++nulls;
        else
            bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
    out.handle()->validity = std::move(validity);
    out.handle()->null_count = nulls;
    return out;
}

// Whether the values below a nested column join once those under its null
// rows, which no row shows, are left out.
bool can_hide_rows(const dstd::Result<Series>& joined,
                   dstd::Span<const Series> parents) {
    return !joined && !joined.error().is(dstd::Condition::OutOfMemory) &&
           std::any_of(parents.begin(), parents.end(),
                       [](const Series& m) { return m.null_count() > 0; });
}

template <class Off>
dstd::Result<void> trim_list_child(Series& column, Series& child,
                                   dstd::Span<const Off> offsets) {
    const Off first = offsets.empty() ? 0 : offsets.front();
    const Off last = offsets.empty() ? 0 : offsets.back();
    if (first == 0 && last == child.length()) return {};
    DFTRACER_UTILS_TRY(child, child_rows(child, first, last - first));
    if (first == 0) return {};
    DFTRACER_UTILS_TRY(
        column.handle()->offsets,
        offsets_from_zero(offsets.data(),
                          static_cast<std::int64_t>(offsets.size()) - 1));
    return {};
}

}  // namespace

dstd::Result<void> cast_concat(Series& column, const DataType& target) {
    const auto from = column.data_type();
    if (from == target) return {};
    if (concat_type(from, target) != target)
        return invalid_argument<"concat: incompatible batch type">();
    const auto overflow = [] {
        return invalid_argument<
            "concat: value does not fit the finer unit or scale">();
    };
    if (target.id == TypeId::Timestamp || target.id == TypeId::Duration) {
        DFTRACER_UTILS_TRY(column, try_series([&] {
                               return column.dt_as_unit(target.time_unit());
                           }));
        if (!column.valid()) return overflow();
        return {};
    }
    DFTRACER_UTILS_TRY(column, try_materialize(*column.handle()));
    if (!column.valid())
        return invalid_argument<"concat: cannot materialize column">();
    if (is_nested(target.id)) {
        DFTRACER_UTILS_TRY_VOID(mask_concat_nulls(column));
        for (std::size_t i = 0; i < target.fields.size(); ++i) {
            auto& field = column.handle()->nested[i];
            Series child{dftu_series_share(field.series.get())};
            if (target.id == TypeId::LargeList)
                DFTRACER_UTILS_TRY_VOID(
                    trim_list_child(column, child, column.offsets64_span()));
            else if (target.id == TypeId::List || target.id == TypeId::Map)
                DFTRACER_UTILS_TRY_VOID(
                    trim_list_child(column, child, column.offsets_span()));
            if (!child.valid())
                return invalid_argument<"concat: cannot slice list child">();
            DFTRACER_UTILS_TRY_VOID(cast_concat(child, target.fields[i].type));
            field.series = adopt_series(child.release());
        }
        return {};
    }
    if (from.id == target.id &&
        from.decimal_scale() == target.decimal_scale() &&
        from.time_unit() == target.time_unit()) {
        column.handle()->params = target.params;
        return {};
    }
    DFTRACER_UTILS_TRY(Series out, try_entry([&] {
                           return new_flat_like(
                               *column.handle(), target.id,
                               buffer_bytes(target.id, column.length()));
                       }));
    out.handle()->params = target.params;
    const auto width = byte_width(target.id).value();
    auto* data = writable(out.handle()->data);
    const auto scale = target.decimal_scale();
    const auto delta = std::int64_t{scale} - from.decimal_scale();
    const auto ratio =
        nanos_per_unit(from.time_unit()) / nanos_per_unit(target.time_unit());
    for (std::int64_t i = 0; i < column.length(); ++i) {
        const auto at = static_cast<std::size_t>(i) * width;
        auto* dst = data + at;
        if (column.is_null(i)) {
            std::memset(dst, 0, width);
            continue;
        }
        if (target.id == TypeId::Decimal128) {
            const auto value = load_i128(column.data<char>() + at);
            if (delta > DECIMAL128_MAX_PRECISION && value != 0)
                return overflow();
            auto v = rescale_up_i128(value, from.decimal_scale(), scale);
            if (!v || !i128_fits_precision(*v, target.decimal_precision()))
                return overflow();
            store_i128(dst, *v);
        } else if (target.id == TypeId::Decimal256) {
            const auto value = load_limbs256(column.data<char>() + at);
            if (delta > DECIMAL256_MAX_PRECISION) {
                if (value != Limbs256{}) return overflow();
                store_limbs256(dst, value);
                continue;
            }
            auto v = rescale_up_256(value, from.decimal_scale(), scale);
            if (!v || !limbs256_fits_precision(*v, target.decimal_precision()))
                return overflow();
            store_limbs256(dst, *v);
        } else {
            std::int64_t v;
            if (dstd::bits::mul_overflow(read_i64(column, i), ratio, &v))
                return overflow();
            if (target.id == TypeId::Time32) {
                if (v < INT32_MIN || v > INT32_MAX) return overflow();
                *reinterpret_cast<std::int32_t*>(dst) =
                    static_cast<std::int32_t>(v);
            } else
                std::memcpy(dst, &v, sizeof(v));
        }
    }
    column = std::move(out);
    return {};
}

namespace {

// A scalar type whose value has a JSON form, so a clash among such types can
// fall back to a JSON column. Fixed-size binary, temporal and decimal types do
// not.
bool has_json_form(TypeId t) {
    return t == TypeId::String || t == TypeId::LargeString ||
           t == TypeId::Bool || is_numeric(t);
}

// The type the same-named column takes across parts. Same type stays; a mix of
// numeric types widens to Float64, a mix of binary widths to LargeBinary; a
// scalar clash of text with a number or bool, or with a JSON part, is JSON, so
// each value keeps its JSON type (a row frame's column type is inferred per
// batch); a nested/scalar clash has no common type and is an error.
struct ColumnKind {
    TypeId type = TypeId::Unknown;
    bool json = false;
};

bool widens_to_double(TypeId t) {
    return is_numeric(t) || t == TypeId::Float16;
}

// The wide type of two that differ only in it: String and LargeString are one
// family, Binary and LargeBinary another.
dstd::Optional<ColumnKind> wide_type_of(ColumnKind a, ColumnKind b) {
    if (a.json || b.json) return dstd::nullopt;
    const auto differ_in = [&](TypeId narrow, TypeId wide) {
        return (a.type == narrow && b.type == wide) ||
               (a.type == wide && b.type == narrow);
    };
    if (differ_in(TypeId::String, TypeId::LargeString))
        return ColumnKind{TypeId::LargeString, false};
    if (differ_in(TypeId::Binary, TypeId::LargeBinary))
        return ColumnKind{TypeId::LargeBinary, false};
    if (differ_in(TypeId::Time32, TypeId::Time64))
        return ColumnKind{TypeId::Time64, false};
    return dstd::nullopt;
}

dstd::Optional<ColumnKind> promote_type(ColumnKind a, ColumnKind b) {
    if (a.type == b.type && a.json == b.json) return a;
    if (const auto wide = wide_type_of(a, b)) return wide;
    if (!a.json && !b.json && widens_to_double(a.type) &&
        widens_to_double(b.type))
        return ColumnKind{TypeId::Float64, false};
    const bool a_json = a.json || has_json_form(a.type);
    const bool b_json = b.json || has_json_form(b.type);
    if (a_json && b_json) return ColumnKind{TypeId::String, true};
    return dstd::nullopt;
}

// The rows `[first, first + count)` of `child`: the child itself when they
// are all of it, a slice that shares its buffers where the type has one, else
// a gather. An invalid Series for a type that has neither.
dstd::Result<Series> child_rows(const Series& child, std::int64_t first,
                                std::int64_t count) {
    if (first == 0 && count == child.length()) return child.share();
    DFTRACER_UTILS_TRY(Series part, try_slice(*child.handle(), first, count));
    if (part.valid()) return part;
    DFTRACER_UTILS_TRY(const auto rows, run_of_rows(first, count));
    return try_take(*child.handle(), rows);
}

bool has_item_join(TypeId t) {
    return t == TypeId::List || t == TypeId::LargeList;
}

// Empties the null rows of `lists`, a flat List or LargeList column, that have
// items, since an item no row shows has no say in the type. Whether one had.
dstd::Result<bool> drop_hidden_items(Series& lists) {
    const auto hides = [&](const auto* offsets) {
        for (std::int64_t i = 0; i < lists.length(); ++i)
            if (offsets[i + 1] > offsets[i] && lists.is_null(i)) return true;
        return false;
    };
    // Structs under a null row still meet field by field.
    if (lists.null_count() == 0 || is_nested(lists.child(0).type()))
        return false;
    const bool is_wide = lists.type() == TypeId::LargeList;
    if (!(is_wide ? hides(lists.offsets64_span().data())
                  : hides(lists.offsets_span().data())))
        return false;
    DFTRACER_UTILS_TRY_VOID(mask_concat_nulls(lists));
    return true;
}

// A List, LargeList, Map or FixedSizeList concat: offsets rebased (none for
// FixedSizeList, whose parts must share one size) and children concatenated;
// `validity` (empty: every row present) is the joined bitmap. The joined
// offsets must fit `Off`.
template <class Off>
dstd::Result<Series> concat_list_family(dstd::Span<const Series> mats,
                                        std::int64_t total, BufferView validity,
                                        std::int64_t null_count,
                                        JoinLabels labels) {
    const TypeId t = mats.front().type();
    const bool fixed = t == TypeId::FixedSizeList;
    const std::int32_t size = mats.front().handle()->fixed_size();
    if (has_item_join(t) && std::ranges::any_of(mats, [&](const Series& m) {
            return m.data_type() != mats.front().data_type();
        })) {
        dstd::Vector<Series> shown;
        bool is_changed = false;
        for (const Series& m : mats) {
            shown.push_back(m.share());
            auto dropped = drop_hidden_items(shown.back());
            if (!dropped.has_value()) return dropped.error();
            is_changed |= *dropped;
        }
        if (is_changed)
            return concat_list_family<Off>(shown, total, validity, null_count,
                                           labels);
    }
    if (!fixed) {
        std::uint64_t run = 0;
        for (const Series& m : mats) {
            if (m.length() == 0) continue;
            const auto* o =
                reinterpret_cast<const Off*>(m.handle()->offsets.data());
            run += static_cast<std::uint64_t>(o[m.length()] - o[0]);
            if (run >
                static_cast<std::uint64_t>(std::numeric_limits<Off>::max()))
                return invalid_argument<
                    "concat: the joined offsets of a nested column pass what "
                    "its type holds">();
        }
    }
    BufferView offsets;
    Off* off = nullptr;
    if (!fixed) {
        DFTRACER_UTILS_TRY(
            offsets,
            try_make_buffer(static_cast<std::size_t>(total + 1) * sizeof(Off)));
        off = reinterpret_cast<Off*>(writable(offsets));
        *off = 0;
    }
    dstd::Vector<Series> kids;
    kids.reserve(mats.size());
    for (const Series& m : mats) {
        const dftu_series* h = m.handle();
        if (!h->child())
            return invalid_argument<"concat: a nested column has no child">();
        const Series child{dftu_series_share(h->child().get())};
        if (fixed) {
            if (h->fixed_size() != size)
                return invalid_argument<
                    "concat: fixed_size_list parts of sizes {} and {}">(
                    size, h->fixed_size());
            DFTRACER_UTILS_TRY(Series part,
                               child_rows(child, 0, m.length() * size));
            kids.push_back(std::move(part));
            continue;
        }
        if (m.length() == 0) {
            DFTRACER_UTILS_TRY(Series part, child_rows(child, 0, 0));
            kids.push_back(std::move(part));
            continue;
        }
        const auto* o = reinterpret_cast<const Off*>(h->offsets.data());
        for (std::int64_t i = 0; i < m.length(); ++i, ++off)
            off[1] = off[0] + (o[i + 1] - o[i]);
        DFTRACER_UTILS_TRY(
            Series part,
            child_rows(child, static_cast<std::int64_t>(o[0]),
                       static_cast<std::int64_t>(o[m.length()] - o[0])));
        kids.push_back(std::move(part));
    }
    dstd::Vector<const Series*> ptrs;
    // The item type of null lists has no say beside that of an empty one.
    for (std::size_t p = 0; p < mats.size(); ++p)
        if (!has_item_join(t) || kids[p].length() > 0 ||
            is_nested(kids[p].type()) || has_values(mats[p]))
            ptrs.push_back(&kids[p]);
    if (ptrs.empty())
        for (const Series& k : kids) ptrs.push_back(&k);
    dstd::Result<Series> child = concat_parts(ptrs, true, labels);
    const bool has_hidden = can_hide_rows(child, mats);
    if (has_hidden) {
        for (std::size_t p = 0; p < mats.size(); ++p) {
            const Series& m = mats[p];
            if (m.null_count() == 0 || !kids[p].valid()) continue;
            const auto* o =
                reinterpret_cast<const Off*>(m.handle()->offsets.data());
            DFTRACER_UTILS_TRY(auto hidden,
                               Scratch<std::uint8_t>::try_make(
                                   static_cast<std::size_t>(kids[p].length())));
            std::uint8_t* to = hidden.data();
            for (std::int64_t i = 0; i < m.length(); ++i)
                to = std::fill_n(to, fixed ? size : o[i + 1] - o[i],
                                 m.is_null(i) ? 1 : 0);
            DFTRACER_UTILS_TRY(kids[p], hide_rows(kids[p], hidden));
        }
        child = concat_parts(ptrs, true, labels);
    }
    if (!child) return child.error();
    auto* col = new dftu_series();
    col->type = t;
    col->encoding = Encoding::Flat;
    col->length = total;
    if (fixed) {
        col->set_fixed_size(size);
    } else {
        col->offsets = std::move(offsets);
    }
    if (validity.block()) {
        col->validity = std::move(validity);
        col->null_count = null_count;
    }
    col->set_child(adopt_series(child->release()));
    Series out{col};
    // The hidden items are nulls now, which an entry of a map cannot be.
    if (has_hidden) DFTRACER_UTILS_TRY_VOID(mask_concat_nulls(out));
    return out;
}

// A Struct concat: the fields joined by name, then the null rows gathered as
// nulls.
dstd::Result<Series> concat_struct(dstd::Span<const Series> mats,
                                   std::int64_t total, bool any_null,
                                   JoinLabels labels) {
    dstd::Result<Series> fields = concat_struct_by_name(mats, labels);
    if (!fields) return fields.error();
    Series out = std::move(*fields);
    if (!any_null) return out;
    DFTRACER_UTILS_TRY(auto rows, run_of_rows(0, total));
    std::int64_t* row = rows.data();
    for (const Series& m : mats)
        for (std::int64_t i = 0; i < m.length(); ++i, ++row)
            if (m.is_null(i)) *row = -1;
    return try_take(*out.handle(), rows);
}

}  // namespace

// One part of a text concatenation: its rows copied into the shared result
// buffers. Offsets are rebased with one add per row; a part without nulls
// copies its bytes with a single memcpy, a part with nulls copies the bytes of
// its valid rows only (a null row holds no bytes in the result, whatever its
// own offset range spans).
template <class OffIn>
std::int64_t text_part_bytes(const OffIn* off, const std::uint8_t* valid,
                             bool has_null, std::int64_t rows) {
    if (rows == 0) return 0;
    if (!has_null) return static_cast<std::int64_t>(off[rows] - off[0]);
    std::int64_t bytes = 0;
    for (std::int64_t i = 0; i < rows; ++i)
        if ((valid[i >> 3] >> (i & 7)) & 1)
            bytes += static_cast<std::int64_t>(off[i + 1] - off[i]);
    return bytes;
}

template <class OffIn, class OffOut>
void text_part_fill(const OffIn* off, dstd::StringView data,
                    const std::uint8_t* valid, bool has_null, std::int64_t rows,
                    std::int64_t row0, std::int64_t byte0, OffOut* out_off,
                    char* out_data) {
    if (rows == 0) return;
    if (!has_null) {
        const OffIn base = off[0];
        for (std::int64_t i = 0; i < rows; ++i)
            out_off[row0 + i + 1] = static_cast<OffOut>(
                byte0 + static_cast<std::int64_t>(off[i + 1] - base));
        const std::size_t bytes = static_cast<std::size_t>(off[rows] - base);
        if (bytes != 0 && data.data() != nullptr)
            std::memcpy(out_data + byte0, data.data() + base, bytes);
        return;
    }
    std::int64_t at = byte0;
    for (std::int64_t i = 0; i < rows; ++i) {
        if ((valid[i >> 3] >> (i & 7)) & 1) {
            const std::size_t len =
                static_cast<std::size_t>(off[i + 1] - off[i]);
            if (len != 0 && data.data() != nullptr)
                std::memcpy(out_data + at, data.data() + off[i], len);
            at += static_cast<std::int64_t>(len);
        }
        out_off[row0 + i + 1] = static_cast<OffOut>(at);
    }
}

bool fits_view(const dftu_series& c) {
    switch (c.encoding) {
        case Encoding::Flat:
            return !c.data.block() ||
                   c.data.size() <=
                       static_cast<std::size_t>(
                           std::numeric_limits<std::int32_t>::max());
        case Encoding::Dictionary:
        case Encoding::Selection:
            return !c.child() || fits_view(*c.child());
        case Encoding::Chunked:
            return std::all_of(
                c.nested.begin(), c.nested.end(),
                [](const dftu_nested& n) { return fits_view(*n.series); });
        case Encoding::Constant:
        case Encoding::View:
        default:
            return true;
    }
}

namespace {

// Whether join_dictionaries takes the parts: dictionaries of text, or of any
// type when all of them are over one dictionary.
bool can_join_dictionaries(dstd::Span<const Series* const> parts) {
    const auto is_text = [](TypeId t) {
        return t == TypeId::String || t == TypeId::LargeString;
    };
    const auto all = [&](auto is_fit) {
        return std::all_of(parts.begin(), parts.end(), [&](const Series* p) {
            const auto& c = p->handle()->child();
            return !p->is_json() && p->encoding() == Encoding::Dictionary &&
                   c && is_fit(*p, *c);
        });
    };
    return all([&](const Series& p, const dftu_series& c) {
               return is_text(p.type()) && is_text(c.type);
           }) ||
           all([&](const Series&, const dftu_series& c) {
               return keeps_dictionary(*parts.front()->handle()->child(), c);
           });
}

// Dictionary parts over text join into one dictionary: the distinct values are
// merged, the codes remapped into a new codes buffer, and a row on a null
// entry becomes a null row. The values are LargeString when any part is. At
// the top level narrow values stay a view column over the buffers of the
// parts, so a long value is not copied; `child` joins the children of nested
// parts, whose values keep the value type of the parts. A column with no
// value at all joins into a dictionary of one null entry. An invalid Series
// means the parts need the flat path (too many values, or more than `labels`
// takes); a code out of range is an error. Parts over one dictionary keep it,
// and only their codes copy.
dstd::Result<Series> join_dictionaries(dstd::Span<const Series* const> parts,
                                       std::int64_t total, bool child,
                                       JoinLabels labels = JoinLabels::Always) {
    constexpr std::int32_t NULL_ENTRY = -1;
    // The new codes of each dictionary, at the first part over it.
    dstd::Vector<Scratch<std::int32_t>> remaps(parts.size());
    dstd::Vector<std::size_t> remap_of(parts.size());
    const bool wide = std::any_of(
        parts.begin(), parts.end(),
        [](const Series* p) { return p->type() == TypeId::LargeString; });
    const bool as_view = !child && !wide;
    // One dictionary under every part (and no null entry to fold into the
    // rows) is kept as it is: only the codes are copied.
    const dftu_series* const one = parts[0]->handle()->child().get();
    const bool shared =
        std::all_of(parts.begin(), parts.end(), [one](const Series* p) {
            return keeps_dictionary(*one, *p->handle()->child());
        });
    if (!shared && labels == JoinLabels::OfManyRows) {
        // What an entry takes in the map and the lists fits beside a few rows.
        constexpr std::int64_t ROWS_PER_ENTRY = 4;
        const std::int64_t most = total / ROWS_PER_ENTRY;
        std::int64_t entries = 0;
        const dftu_series* last = nullptr;
        for (const Series* p : parts) {
            const dftu_series* const values = p->handle()->child().get();
            if (std::exchange(last, values) != values)
                entries += values->length;
            if (entries > most) return Series{};
        }
    }
    KeyTable<dstd::StringView> seen;
    std::int32_t merged = 0;
    std::size_t merged_bytes = 0;
    for (std::size_t i = 0; !shared && i < parts.size(); ++i) {
        const dftu_series* ch = parts[i]->handle()->child().get();
        while (parts[remap_of[i]]->handle()->child().get() != ch) ++remap_of[i];
        if (remap_of[i] != i) continue;
        const auto entries = static_cast<std::size_t>(ch->length);
        DFTRACER_UTILS_TRY(remaps[i], Scratch<std::int32_t>::try_make(entries));
        if (i == 0) DFTRACER_UTILS_TRY_VOID(seen.try_reserve(entries));
        for (std::int64_t k = 0; k < ch->length; ++k) {
            std::int32_t& to = remaps[i][static_cast<std::size_t>(k)];
            if (dftu_series_is_null(ch, k)) {
                to = NULL_ENTRY;
                continue;
            }
            std::int64_t n = 0;
            const char* d = dftu_series_string_at(ch, k, &n);
            const dstd::StringView v(d, static_cast<std::size_t>(n));
            to = seen.try_find_or_add(v, merged);
            if (to == seen.REFUSED) return seen.refusal();
            if (to != seen.NEW) continue;
            if (merged == std::numeric_limits<std::int32_t>::max())
                return Series{};
            to = merged++;
            merged_bytes += v.size();
        }
    }
    if (!wide && merged_bytes > static_cast<std::size_t>(
                                    std::numeric_limits<std::int32_t>::max()))
        return Series{};
    // A code under a null row may hold any value, so only valid rows are
    // remapped.
    DFTRACER_UTILS_TRY(auto codes, MarkedColumn<std::int32_t>::try_make(total));
    std::int64_t at = 0;
    // The marks of up to eight rows, as a store for each row waits for the
    // last.
    unsigned marks = 0;
    for (std::size_t i = 0; i < parts.size(); ++i) {
        const dftu_series* h = parts[i]->handle();
        const auto* src = reinterpret_cast<const std::int32_t*>(h->data.data());
        const std::int64_t size = h->child()->length;
        const std::int32_t* const remap = remaps[remap_of[i]].data();
        for (std::int64_t r = 0; r < h->length; ++r) {
            const bool row_null =
                h->validity.block() &&
                !((h->validity.data()[r >> 3] >> (r & 7)) & 1);
            std::int32_t code = NULL_ENTRY;
            if (!row_null) {
                if (src[r] < 0 || src[r] >= size)
                    return invalid_argument<
                        "concat: a dictionary part has a code out of range">();
                code = shared ? src[r] : remap[src[r]];
            }
            const bool has_value = code != NULL_ENTRY;
            codes[at] = has_value ? code : 0;
            marks |= static_cast<unsigned>(has_value) << (at & 7);
            if ((++at & 7) != 0) continue;
            codes.bits()[(at >> 3) - 1] = static_cast<std::uint8_t>(marks);
            marks = 0;
        }
    }
    if ((at & 7) != 0) codes.bits()[at >> 3] = static_cast<std::uint8_t>(marks);
    Series code_column = std::move(codes).finish(TypeId::Int32);
    if (shared)
        return dictionary_of(code_column, Series{dftu_series_share(one)});
    // The entries in the order of their codes: each stands where its code
    // came first.
    const auto each_entry = [&](auto&& add) {
        std::int32_t next = 0;
        for (std::size_t i = 0; i < parts.size(); ++i)
            for (std::size_t k = 0; k < remaps[i].size(); ++k)
                if (remaps[i][k] == next) {
                    add(*parts[i]->handle()->child(),
                        static_cast<std::int64_t>(k));
                    ++next;
                }
    };
    if (as_view && merged > 0) {
        ViewBuilder builder;
        DFTRACER_UTILS_TRY_VOID(builder.try_reserve(merged));
        bool has_room = true;
        each_entry([&](const dftu_series& from, std::int64_t k) {
            has_room = has_room && builder.append_row(from, k);
        });
        if (!has_room) return builder.refusal();
        return dictionary_from_codes(std::move(code_column),
                                     builder.finish(TypeId::String, false));
    }
    DFTRACER_UTILS_TRY(
        TextWriter values,
        TextWriter::try_make(wide ? TypeId::LargeString : TypeId::String,
                             static_cast<std::size_t>(merged), merged_bytes));
    each_entry([&](const dftu_series& from, std::int64_t k) {
        std::int64_t n = 0;
        const char* d = dftu_series_string_at(&from, k, &n);
        values.append(dstd::StringView(d, static_cast<std::size_t>(n)));
        values.end_row();
    });
    return dictionary_of(code_column, std::move(values).finish());
}

// Text parts (String/LargeString, or Binary/LargeBinary) concatenate into a
// view column over the parts' buffers, or into one dictionary when every part
// is a dictionary. The result has the Large type when any part has it. An
// invalid Series means the parts need the flat path.
dstd::Result<Series> concat_text_views(dstd::Span<const Series* const> parts,
                                       JoinLabels labels) {
    auto family = [](TypeId x) {
        return x == TypeId::String || x == TypeId::LargeString ? TypeId::String
               : x == TypeId::Binary || x == TypeId::LargeBinary
                   ? TypeId::Binary
                   : TypeId::Int64;
    };
    const TypeId fam = family(parts.front()->type());
    if (fam == TypeId::Int64) return Series{};
    const bool json = std::any_of(parts.begin(), parts.end(),
                                  [](const Series* p) { return p->is_json(); });
    std::int64_t total = 0;
    TypeId type = fam;
    for (const Series* p : parts) {
        if (family(p->type()) != fam || (json && !p->is_json()) ||
            !fits_view(*p->handle()))
            return Series{};
        if (is_wide_offset_type(p->type())) type = p->type();
        total += p->length();
    }

    if (!json && fam == TypeId::String && can_join_dictionaries(parts)) {
        dstd::Result<Series> joined =
            join_dictionaries(parts, total, false, labels);
        if (!joined || joined->valid()) return joined;
    }
    ViewBuilder builder;
    DFTRACER_UTILS_TRY_VOID(builder.try_reserve(total));
    for (const Series* p : parts)
        DFTRACER_UTILS_TRY_VOID(builder.try_append_column(*p->handle()));
    Series out = builder.finish(type, json);
    // Imported text joined with imported or flat plain text exports as plain
    // text too.
    const bool plain =
        std::any_of(
            parts.begin(), parts.end(),
            [](const Series* p) { return p->handle()->view_of_plain(); }) &&
        std::all_of(parts.begin(), parts.end(), [](const Series* p) {
            const dftu_series& h = *p->handle();
            return h.view_of_plain() ||
                   (h.encoding == Encoding::Flat &&
                    (h.type == TypeId::String || h.type == TypeId::Binary));
        });
    if (plain && out.valid())
        out.handle()->params.set_view_of_plain(out.handle()->type, true);
    return out;
}

}  // namespace

dstd::Result<Series> try_untyped_nulls(std::int64_t rows, TypeId type) {
    DFTRACER_UTILS_TRY(Series out, try_nulls(type, rows));
    out.handle()->params.set_untyped(type, true);
    return out;
}

bool is_weak_list(const Series& c) {
    return c.type() == TypeId::List && c.handle()->params.is_untyped(c.type());
}

Series weak_lists(Series lists) {
    lists.handle()->params.set_untyped(lists.type(), true);
    return lists;
}

namespace {

bool are_untyped(dstd::Span<const Series* const> parts, TypeId type) {
    const auto is_untyped = [](const Series* p) {
        return p->handle()->params.is_untyped(p->type());
    };
    return std::ranges::any_of(parts, is_untyped) &&
           std::ranges::all_of(parts, [&](const Series* p) {
               return p->length() == 0 || is_untyped(p) ||
                      (type == TypeId::List && !has_values(*p));
           });
}

// `out`, the concat of `parts`, with their mark.
Series untyped_as(Series out, dstd::Span<const Series* const> parts) {
    out.handle()->params.set_untyped(out.type(),
                                     are_untyped(parts, out.type()));
    return out;
}

}  // namespace

dstd::Result<Series> concat_columns(dstd::Span<const Series* const> parts,
                                    JoinLabels labels) {
    return concat_parts(parts, false, labels);
}

dstd::Result<Series> join_parts(dstd::Span<const Series* const> parts) {
    auto out = concat_columns(parts);
    if (out || !out.error().is(dstd::Condition::InvalidArgument) ||
        !std::ranges::all_of(parts, &Series::valid) ||
        std::ranges::all_of(parts, [&](const Series* p) {
            return p->data_type() == parts.front()->data_type();
        }))
        return out;
    JoinedColumn joined;
    for (const Series* p : parts) DFTRACER_UTILS_TRY_VOID(joined.add(*p));
    dstd::Vector<Series> cells;
    cells.reserve(parts.size());
    for (const Series* p : parts) {
        auto part = joined.cells(*p);
        if (!part) return out;
        cells.push_back(std::move(*part));
    }
    auto exact = concat_parts(lazy_internal::column_ptrs(cells), false);
    if (!exact) return exact;
    return untyped_as(std::move(*exact), parts);
}

dstd::Result<Series> concat_flat_columns(
    dstd::Span<const Series* const> parts) {
    return concat_parts(parts, true);
}

bool keeps_dictionary(const dftu_series& one, const dftu_series& other) {
    const bool has_nulls = one.null_count != 0 || one.validity.block();
    return !(has_nulls && is_string_column(one)) && same_values(one, other);
}

dstd::Result<Series> concat_dictionaries(
    dstd::Span<const Series* const> parts) {
    if (parts.empty()) return Series{};
    for (const Series* p : parts)
        if (!p->valid()) return Series{};
    if (std::any_of(parts.begin(), parts.end(),
                    [](const Series* p) { return p->is_json(); }) ||
        !can_join_dictionaries(parts))
        return Series{};
    std::int64_t rows = 0;
    for (const Series* p : parts) rows += p->length();
    return join_dictionaries(parts, rows, true);
}

namespace {

bool is_text(TypeId t) {
    return t == TypeId::String || t == TypeId::LargeString;
}

bool codes_in_range(const dftu_series& h) {
    if (h.is_chunked())
        return std::all_of(
            h.nested.begin(), h.nested.end(),
            [](const dftu_nested& n) { return codes_in_range(*n.series); });
    if (h.encoding == Encoding::Selection && h.child())
        return codes_in_range(*h.child());
    return h.encoding != Encoding::Dictionary ||
           dftu_dictionary_codes_in_range(h);
}

constexpr std::size_t JSON_QUOTES = 2;

std::size_t json_text_bytes(const Series& s) {
    std::size_t bytes = 0;
    for (std::int64_t i = 0; i < s.length(); ++i)
        if (!s.is_null(i))
            bytes += JSON_QUOTES + json::escaped_json_size(s.string_at(i));
    return bytes;
}

std::size_t offset_bytes(std::int64_t rows) {
    return (static_cast<std::size_t>(rows) + 1) * sizeof(std::int32_t);
}

// The text column `s` as JSON, written once into `data`, a new buffer of its
// json_text_bytes, and `offsets`, one of its offset_bytes.
dstd::Result<Series> json_text(const Series& s, BufferView data,
                               BufferView offsets) {
    const std::int64_t n = s.length();
    Series made = flat_over(TypeId::String, std::move(data), n);
    dftu_series* const col = made.handle();
    col->offsets = std::move(offsets);
    char* const begin = reinterpret_cast<char*>(writable(col->data));
    auto* off = reinterpret_cast<std::int32_t*>(writable(col->offsets));
    char* at = begin;
    off[0] = 0;
    for (std::int64_t i = 0; i < n; ++i) {
        if (!s.is_null(i)) {
            *at++ = '"';
            at = json::escape_json_to(at, s.string_at(i));
            *at++ = '"';
        }
        off[i + 1] = static_cast<std::int32_t>(at - begin);
    }
    if (const std::int64_t nulls = s.null_count(); nulls > 0) {
        DFTRACER_UTILS_TRY(col->validity, try_make_bitmap(n));
        col->null_count = nulls;
        std::uint8_t* bits = writable(col->validity);
        for (std::int64_t i = 0; i < n; ++i)
            if (!s.is_null(i))
                bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
    return std::move(made).as_json();
}

dstd::Unexpected<dstd::Error> no_room_for_json(std::size_t bytes) {
    return dstd::Unexpected(
        dstd::Error::from_format<"no memory for {} bytes of JSON">(
            dstd::Condition::OutOfMemory, bytes));
}

}  // namespace

// `child`: the parts are the children of nested parts. Their text then stays
// flat (a copy of the bytes), since the parent's Arrow type names its
// children's. Children that are all views stay views, so their shared bytes
// are not copied for each view. The untyped flag is that of the first part.
static dstd::Result<Series> concat_cells(dstd::Span<const Series* const> parts,
                                         bool child, JoinLabels labels) {
    if (parts.empty()) return Series{};
    for (const Series* p : parts)
        if (!p->valid())
            return invalid_argument<
                "concat: a part has rows that the type of the column cannot "
                "slice, gather or hold">();
    // A part of a child column with no items has no say in the type beside a
    // part with items. One of the same nested type may still hold a field.
    const auto held =
        std::find_if(parts.begin(), parts.end(),
                     [](const Series* p) { return p->length() > 0; });
    if (child && held != parts.end()) {
        const TypeId type = (*held)->type();
        dstd::Vector<const Series*> kept;
        for (const Series* p : parts)
            if (p->length() > 0 || (is_nested(type) && p->type() == type))
                kept.push_back(p);
        if (kept.size() < parts.size()) return concat_parts(kept, true, labels);
    }
    const bool child_views =
        child && std::all_of(parts.begin(), parts.end(), [](const Series* p) {
            return p->encoding() == Encoding::View;
        });
    if (!child || child_views) {
        dstd::Result<Series> views = concat_text_views(parts, labels);
        if (!views) return views.error();
        if (views->valid()) return views;
    }
    // Materialize each part to FLAT so the value buffers are contiguous; concat
    // is a merge, so it copies (a single-buffer column can't alias many
    // inputs).
    // A JSON part makes the whole column JSON, its text parts quoted.
    const bool json = std::any_of(parts.begin(), parts.end(),
                                  [](const Series* p) { return p->is_json(); });
    if (child && !json && can_join_dictionaries(parts)) {
        std::int64_t rows = 0;
        for (const Series* p : parts) rows += p->length();
        dstd::Result<Series> joined =
            join_dictionaries(parts, rows, true, labels);
        if (!joined || joined->valid()) return joined;
    }
    dstd::Vector<Series> mats;
    mats.reserve(parts.size());
    for (const Series* p : parts) {
        dstd::Result<Series> m = json ? to_json_series(*p) : p->share();
        if (!m) return m.error();
        DFTRACER_UTILS_TRY(Series flat, try_materialize(*m->handle()));
        mats.push_back(std::move(flat));
    }
    if (auto ok = all_converted(mats); !ok) return ok.error();

    // A part with no values takes the type of the parts that have some. When no
    // part has one, a part of no type gives way first and text next, since a
    // caller can name no type but text for a column of nulls.
    // The items of lists take no nested type, as JoinedColumn has it.
    auto all_null = [](const Series& m) {
        return m.length() > 0 && m.null_count() == m.length();
    };
    const bool none_valued = std::all_of(mats.begin(), mats.end(), all_null);
    const auto rank = [](const Series& m) {
        if (m.data_type().is_untyped()) return 0;
        return is_text(m.type()) ? 1 : 2;
    };
    const int best = std::ranges::max(mats | std::views::transform(rank));
    const auto gives_way = [&](const Series& m) {
        return all_null(m) && (!none_valued || rank(m) < best);
    };
    // Parts of different number types meet as in the diagonal concat; any
    // other mix of types stays an error.
    {
        bool numbers = true;
        bool differ = false;
        const Series* first = nullptr;
        for (const Series& m : mats) {
            if (gives_way(m)) continue;
            numbers = numbers && !m.is_json() && widens_to_double(m.type());
            if (first && m.type() != first->type()) differ = true;
            if (!first) first = &m;
        }
        if (differ && numbers) {
            dstd::Vector<const Series*> cells;
            for (const Series& m : mats) cells.push_back(&m);
            const TypeId wide = meet_number_types(cells);
            dstd::Vector<Series> widened;
            for (const Series& m : mats) {
                DFTRACER_UTILS_TRY(Series one, try_cast(m, wide));
                widened.push_back(std::move(one));
            }
            dstd::Vector<const Series*> ptrs;
            for (const Series& w : widened) ptrs.push_back(&w);
            return concat_columns(ptrs, labels);
        }
    }
    const auto typed =
        std::find_if(mats.begin(), mats.end(),
                     [&](const Series& m) { return !gives_way(m); });
    const Series& like = typed == mats.end() ? mats.front() : *typed;
    TypeId t = like.type();
    const bool nested = is_nested(t);
    if (!like.is_json())
        for (Series& m : mats)
            if (m.type() != t && all_null(m) && !(nested && child) &&
                !wide_type_of({m.type(), m.is_json()}, {t, false})) {
                DFTRACER_UTILS_TRY(m, try_null_column_like(like, m.length()));
                if (!m.valid())
                    return invalid_argument<
                        "concat: column type '{}' is unsupported">(
                        type_name(t));
            }
    const auto differs = [&](const Series& m) {
        return concat_types_differ(*mats.front().handle(), *m.handle());
    };
    if ((is_temporal_type(t) || t == TypeId::Decimal128 ||
         t == TypeId::Decimal256) &&
        std::any_of(mats.begin() + 1, mats.end(), differs)) {
        ParamJoin params;
        for (const Series& m : mats) params.add(m.data_type(), has_values(m));
        if (params.is_clash)
            return invalid_argument<
                "concat: incompatible types or time zones">();
        const DataType& target = params.type;
        for (Series& m : mats) {
            if (m.type() == TypeId::Timestamp && !has_values(m))
                m.handle()->set_timezone(target.timezone());
            DFTRACER_UTILS_TRY_VOID(cast_concat(m, target));
        }
        t = target.id;
    }
    // String and LargeString (64-bit offsets, as Dask writes its strings) are
    // one family: a column may hold either, alone or mixed. Binary and
    // LargeBinary are the other one.
    auto is_binary = [](TypeId x) {
        return x == TypeId::Binary || x == TypeId::LargeBinary;
    };
    const bool text = is_text(t);
    const bool varwidth = text || is_binary(t);
    const bool fixed_binary = t == TypeId::FixedSizeBinary;
    std::int64_t total = 0;
    bool any_null = false;
    for (const Series& m : mats) {
        if (m.type() != t && !(text && is_text(m.type())) &&
            !(is_binary(t) && is_binary(m.type())))
            return invalid_argument<"concat: columns must share a type">();
        if (fixed_binary &&
            m.handle()->fixed_size() != mats.front().handle()->fixed_size())
            return invalid_argument<
                "concat: fixed_size_binary parts of widths {} and {}">(
                mats.front().handle()->fixed_size(), m.handle()->fixed_size());
        // Every other branch below has an offset-aware path (text, binary) or
        // memcpy's byte width per row; refuse anything with neither.
        if (!varwidth && t != TypeId::Bool && !nested && !fixed_binary &&
            !byte_width(t))
            return invalid_argument<"concat: column type '{}' is unsupported">(
                type_name(t));
        total += m.length();
        any_null |= m.null_count() > 0;
    }

    // Row offsets of the parts. A part that starts on a byte boundary and
    // is the last one or a whole number of bytes long copies its bitmaps
    // (validity, Bool data) byte-wise; only an unaligned part sets bits.
    dstd::Vector<std::int64_t> starts(mats.size() + 1, 0);
    for (std::size_t i = 0; i < mats.size(); ++i)
        starts[i + 1] = starts[i] + mats[i].length();
    auto copy_bits = [&](std::uint8_t* dst, std::size_t part,
                         const std::uint8_t* src, bool src_set_means_one) {
        const std::int64_t off = starts[part];
        const std::int64_t len = mats[part].length();
        if (off % 8 == 0 && (len % 8 == 0 || part + 1 == mats.size())) {
            std::memcpy(dst + (off >> 3), src,
                        static_cast<std::size_t>((len + 7) / 8));
            return;
        }
        for (std::int64_t i = 0; i < len; ++i) {
            const bool on = (src[i >> 3] >> (i & 7)) & 1;
            const std::int64_t r = off + i;
            if (on == src_set_means_one)
                dst[r >> 3] |= static_cast<std::uint8_t>(1u << (r & 7));
            else
                dst[r >> 3] &= static_cast<std::uint8_t>(~(1u << (r & 7)));
        }
    };

    BufferView validity;
    if (any_null) {
        DFTRACER_UTILS_TRY(
            validity,
            try_make_buffer(static_cast<std::size_t>((total + 7) / 8)));
        std::memset(writable(validity), 0xFF, validity.size());
        // Serial: two unaligned neighbours share a byte at their seam, so
        // the parts cannot write concurrently; a bitmap is small anyway.
        for (std::size_t i = 0; i < mats.size(); ++i) {
            const dftu_series* h = mats[i].handle();
            // No bitmap: every row present; an unaligned part leaves the
            // 0xFF fill as is.
            if (!h->validity.block()) continue;
            copy_bits(writable(validity), i, h->validity.data(), true);
        }
    }
    std::int64_t nulls = 0;
    for (const Series& m : mats) nulls += m.null_count();
    if (nested) {
        if (t == TypeId::Struct)
            return concat_struct(mats, total, any_null, labels);
        return t == TypeId::LargeList
                   ? concat_list_family<std::int64_t>(
                         mats, total, std::move(validity), nulls, labels)
                   : concat_list_family<std::int32_t>(
                         mats, total, std::move(validity), nulls, labels);
    }

    if (varwidth) {
        // Each part's raw buffers; a text or binary part is Flat here
        // (materialized above).
        struct TextPart {
            const std::int32_t* off32 = nullptr;
            const std::int64_t* off64 = nullptr;
            dstd::StringView data;
            const std::uint8_t* valid = nullptr;  // null: every row present
            bool has_null = false;
        };
        dstd::Vector<TextPart> tp(mats.size());
        bool any_wide = false;
        dstd::Vector<std::int64_t> byte_starts(mats.size() + 1, 0);
        for (std::size_t i = 0; i < mats.size(); ++i) {
            const dftu_series* h = mats[i].handle();
            TextPart& q = tp[i];
            if (h->data.block())
                q.data = dstd::StringView(
                    reinterpret_cast<const char*>(h->data.data()),
                    h->data.size());
            q.valid = h->validity.block() ? h->validity.data() : nullptr;
            q.has_null = q.valid != nullptr && mats[i].null_count() > 0;
            const bool wide_part = is_wide_offset_type(mats[i].type());
            any_wide |= wide_part;
            if (mats[i].length() > 0) {
                if (wide_part)
                    q.off64 = dftu_series_offsets64(h);
                else
                    q.off32 = dftu_series_offsets(h);
            }
            std::int64_t part_bytes = 0;
            if (mats[i].length() > 0) {
                part_bytes =
                    wide_part
                        ? text_part_bytes<std::int64_t>(
                              q.off64, q.valid, q.has_null, mats[i].length())
                        : text_part_bytes<std::int32_t>(
                              q.off32, q.valid, q.has_null, mats[i].length());
            }
            byte_starts[i + 1] = byte_starts[i] + part_bytes;
        }
        const std::uint64_t bytes =
            static_cast<std::uint64_t>(byte_starts.back());
        // The result is LargeString when any part is, or when the bytes pass
        // what 32-bit offsets address; otherwise String.
        const bool wide =
            any_wide || bytes > std::numeric_limits<std::int32_t>::max();
        if (json && wide)
            return invalid_argument<
                "concat: {} bytes of JSON do not fit one column">(bytes);
        const std::size_t offset_size =
            (static_cast<std::size_t>(total) + 1) *
            (wide ? sizeof(std::int64_t) : sizeof(std::int32_t));
        BufferView offsets = try_new_buffer(offset_size);
        BufferView values = try_new_buffer(bytes);
        if (!offsets.block() || !values.block()) {
            if (json) return no_room_for_json(bytes);
            return dstd::no_memory(offset_size + bytes);
        }
        auto* w = new dftu_series();
        w->type = text ? (wide ? TypeId::LargeString : TypeId::String)
                       : (wide ? TypeId::LargeBinary : TypeId::Binary);
        w->encoding = Encoding::Flat;
        w->length = total;
        w->offsets = std::move(offsets);
        w->data = std::move(values);
        char* out_data = reinterpret_cast<char*>(writable(w->data));
        auto* out32 = reinterpret_cast<std::int32_t*>(writable(w->offsets));
        auto* out64 = reinterpret_cast<std::int64_t*>(writable(w->offsets));
        if (wide)
            out64[0] = 0;
        else
            out32[0] = 0;
        // One task per part: the row ranges and byte ranges are disjoint.
        parallel_for(
            static_cast<std::int64_t>(mats.size()), 1,
            [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t k = b; k < e; ++k) {
                    const std::size_t i = static_cast<std::size_t>(k);
                    const TextPart& q = tp[i];
                    const std::int64_t rows = mats[i].length();
                    const std::int64_t row0 = starts[i];
                    const std::int64_t byte0 = byte_starts[i];
                    if (q.off64 != nullptr) {
                        if (wide)
                            text_part_fill(q.off64, q.data, q.valid, q.has_null,
                                           rows, row0, byte0, out64, out_data);
                        else
                            text_part_fill(q.off64, q.data, q.valid, q.has_null,
                                           rows, row0, byte0, out32, out_data);
                    } else if (wide) {
                        text_part_fill(q.off32, q.data, q.valid, q.has_null,
                                       rows, row0, byte0, out64, out_data);
                    } else {
                        text_part_fill(q.off32, q.data, q.valid, q.has_null,
                                       rows, row0, byte0, out32, out_data);
                    }
                }
            });
        w->validity = std::move(validity);
        w->null_count = nulls;
        Series out{w};
        if (json) return out.as_json();
        return out;
    }

    // The value buffer is built in place, by ranges of output rows, and adopted
    // by the result rather than copied into it a second time.
    Series made{new dftu_series()};
    dftu_series* const out = made.handle();
    dftracer::utils::dataframe::adopt_type_from(*out, *mats.front().handle());
    out->encoding = Encoding::Flat;
    out->length = total;
    out->validity = std::move(validity);
    out->null_count = nulls;

    if (t == TypeId::Bool) {
        DFTRACER_UTILS_TRY(out->data, try_make_bitmap(total));
        std::uint8_t* bits = writable(out->data);
        for (std::size_t i = 0; i < mats.size(); ++i)
            copy_bits(bits, i, mats[i].data<std::uint8_t>(), true);
        return made;
    }

    const std::size_t w =
        fixed_binary
            ? static_cast<std::size_t>(mats.front().handle()->fixed_size())
            : byte_width(t).value_or(0);
    DFTRACER_UTILS_TRY(out->data, try_make_buffer(dstd::bits::mul_sat(
                                      static_cast<std::size_t>(total), w)));
    std::uint8_t* buf = writable(out->data);
    // Ranges of output rows, so one long part copies on many threads.
    parallel_for(
        total, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
            std::size_t i = static_cast<std::size_t>(
                std::upper_bound(starts.begin(), starts.end(), b) -
                starts.begin() - 1);
            for (std::int64_t r = b; r < e; ++i) {
                const std::int64_t part_end = std::min(e, starts[i + 1]);
                if (part_end > r)
                    std::memcpy(buf + static_cast<std::size_t>(r) * w,
                                mats[i].data<std::uint8_t>() +
                                    static_cast<std::size_t>(r - starts[i]) * w,
                                static_cast<std::size_t>(part_end - r) * w);
                r = part_end;
            }
        });
    return made;
}

dstd::Result<Series> concat_parts(dstd::Span<const Series* const> parts,
                                  bool child, JoinLabels labels) {
    auto out = concat_cells(parts, child, labels);
    if (!out || !out->valid()) return out;
    return untyped_as(std::move(*out), parts);
}

static dstd::Result<DataFrame> group_by_raw(const DataFrame& b,
                                            dstd::Span<const dstd::String> keys,
                                            dstd::Span<const GroupAgg> aggs,
                                            bool in_memory) {
    dstd::Vector<const Series*> key_cols;
    key_cols.reserve(keys.size());
    for (const dstd::String& key : keys) {
        const dstd::Result<std::int64_t> ki = require_index(b, key, "group_by");
        if (!ki) return ki.error();
        key_cols.push_back(&b.columns[static_cast<std::size_t>(*ki)]);
    }

    // Lower to the fused aggregation engine: value columns referenced by index
    // (deduped), all aggregates computed in one parallel pass over the batch.
    dstd::Vector<const Series*> values;
    auto specs = lower_group_aggs_with(
        aggs, [&](dstd::StringView name) -> dstd::Result<std::int32_t> {
            const dstd::Result<std::int64_t> vi =
                require_index(b, name, "group_by");
            if (!vi) return vi.error();
            values.push_back(&b.columns[static_cast<std::size_t>(*vi)]);
            return static_cast<std::int32_t>(values.size() - 1);
        });
    if (!specs) return specs.error();
    // A row count alone has no column to read the rows from.
    if (key_cols.empty()) {
        AggComputed whole;
        whole.rows = b.num_rows();
        return in_memory ? group_agg_computed_in_memory(
                               key_cols, values, std::move(*specs), keys, whole)
                         : group_agg_computed(key_cols, values,
                                              std::move(*specs), keys, whole);
    }
    return in_memory
               ? group_agg_in_memory(key_cols, values, std::move(*specs), keys)
               : group_agg(key_cols, values, std::move(*specs), keys);
}

dstd::Result<DataFrame> group_by(const DataFrame& b, dstd::StringView key,
                                 dstd::Span<const GroupAgg> aggs) {
    const dstd::String name(key);
    return group_by(b, dstd::Span<const dstd::String>(&name, 1), aggs);
}

namespace {

using dftracer::utils::dstd::hash::splitmix64;

// Folds the hash of the cells from row `begin` into `rows`. A null folds as 0
// whatever value sits under it.
template <class Hash>
void fold_cells(const Series& c, std::int64_t begin,
                dstd::Span<std::uint64_t> rows, Hash hash) {
    const bool is_flat = c.is_flat();
    const std::uint8_t* valid = is_flat && c.handle()->validity.block()
                                    ? c.handle()->validity.data()
                                    : nullptr;
    for (std::size_t j = 0; j < rows.size(); ++j) {
        const std::int64_t i = begin + static_cast<std::int64_t>(j);
        const bool is_null =
            is_flat ? valid && !bit_at(valid, i) : c.is_null(i);
        rows[j] = splitmix64(rows[j] ^ (is_null ? 0 : hash(i)));
    }
}

// A number hashes as its double, so equal numbers of two types go together.
template <class T>
void fold_numbers(const Series& c, std::int64_t begin,
                  dstd::Span<std::uint64_t> rows) {
    fold_cells(c, begin, rows, [d = c.data<T>()](std::int64_t i) {
        const auto bits =
            std::bit_cast<std::uint64_t>(static_cast<double>(d[i]));
        if constexpr (std::is_integral_v<T>)
            return splitmix64(bits);
        else
            return splitmix64(canonical_f64_bits(bits));
    });
}

// The hash is stable, so the same value gets the same part on every node.
void fold_column(const Series& c, std::int64_t begin,
                 dstd::Span<std::uint64_t> rows) {
    switch (c.type()) {
        case TypeId::String:
        case TypeId::LargeString:
        case TypeId::Binary:
        case TypeId::LargeBinary:
            fold_cells(c, begin, rows, [&](std::int64_t i) {
                return dstd::hash::xxh3_64(c.string_at(i));
            });
            break;
        case TypeId::Float16:
            fold_cells(c, begin, rows, [&](std::int64_t i) {
                return splitmix64(canonical_f64_bits(
                    std::bit_cast<std::uint64_t>(read_f64(c, i))));
            });
            break;
        // As nanoseconds, so equal times of two units go together. A product
        // that wraps is the same in every unit.
        case TypeId::Time32:
        case TypeId::Time64:
        case TypeId::Timestamp:
        case TypeId::Duration: {
            const auto tick = static_cast<std::uint64_t>(
                tick_nanos(c.type(), c.data_type().time_unit()));
            fold_cells(c, begin, rows, [&](std::int64_t i) {
                return splitmix64(read_u64(c, i) * tick);
            });
            break;
        }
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
            DFTRACER_UTILS_NUMERIC_DISPATCH(c.type(), fold_numbers, c, begin,
                                            rows)
            break;
        default:
            fold_cells(c, begin, rows, [&](std::int64_t i) {
                return splitmix64(read_u64(c, i));
            });
    }
}

// Whether fold_column reads the values of a column of type `t` through its data
// pointer. Of a type that is neither this nor text it reads only the nulls.
bool folds_data(TypeId t) {
    return t == TypeId::Bool || t == TypeId::Float16 ||
           is_numeric_dispatchable(physical_type(t));
}

dstd::Result<Series> part_of_each_row(const DataFrame& b,
                                      dstd::Span<const dstd::String> keys,
                                      std::int64_t n_parts) {
    if (keys.empty()) return invalid_argument<"partition_id: no keys">();
    if (n_parts < 1) return invalid_argument<"partition_id: n_parts < 1">();
    const std::int64_t n = b.num_rows();

    dstd::Vector<const Series*> key_cols;
    dstd::Vector<Series> joined;
    joined.reserve(keys.size());
    for (const dstd::String& k : keys) {
        const dstd::Result<std::int64_t> ki =
            require_index(b, k, "partition_id");
        if (!ki) return ki.error();
        const Series& c = b.columns[static_cast<std::size_t>(*ki)];
        const Encoding layout = c.encoding();
        const bool needs_flat = folds_data(c.type())
                                    ? layout != Encoding::Flat
                                    : is_text_field_type(c.type()) &&
                                          (layout == Encoding::Selection ||
                                           layout == Encoding::Constant ||
                                           (layout == Encoding::Chunked &&
                                            c.type() != TypeId::String));
        if (needs_flat) {
            DFTRACER_UTILS_TRY(Series flat, try_materialize(*c.handle()));
            joined.push_back(std::move(flat));
            key_cols.push_back(&joined.back());
        } else {
            key_cols.push_back(&c);
        }
    }

    // Bucket id per row is independent of every other row, so it fans out
    // through parallel_for; the scatter into per-bucket index lists then runs
    // as one pass per thread over private buckets, merged at the end (rows
    // within a bucket need not keep their original order - only co-location).
    DFTRACER_UTILS_TRY(
        BufferView cells,
        try_make_buffer(static_cast<std::size_t>(n) * sizeof(std::int32_t)));
    auto* const bucket_of = reinterpret_cast<std::int32_t*>(writable(cells));
    constexpr std::int64_t GRAIN = 1 << 15;
    auto compute_bucket = [&](std::int64_t b0, std::int64_t e0) {
        std::array<std::uint64_t, 1024> hashes;
        constexpr auto BLOCK = static_cast<std::int64_t>(hashes.size());
        for (std::int64_t at = b0; at < e0; at += BLOCK) {
            const dstd::Span<std::uint64_t> rows(
                hashes.data(),
                static_cast<std::size_t>(std::min(BLOCK, e0 - at)));
            std::fill(rows.begin(), rows.end(),
                      dstd::hash::FNV1A_OFFSET_BASIS_LEGACY);
            for (const Series* c : key_cols) fold_column(*c, at, rows);
            for (std::size_t j = 0; j < rows.size(); ++j)
                bucket_of[at + static_cast<std::int64_t>(j)] =
                    static_cast<std::int32_t>(
                        rows[j] % static_cast<std::uint64_t>(n_parts));
        }
    };
    if (parallel_backend_installed() && n > GRAIN) {
        parallel_for(n, GRAIN, compute_bucket);
    } else {
        compute_bucket(0, n);
    }
    return flat_over(TypeId::Int32, std::move(cells), n);
}

}  // namespace

dstd::Result<Series> partition_id(const DataFrame& b,
                                  dstd::Span<const dstd::String> keys,
                                  std::int64_t n_parts) {
    return named("partition_id", part_of_each_row(b, keys, n_parts));
}

dstd::Result<dstd::Vector<DataFrame>> hash_partition(
    const DataFrame& b, dstd::Span<const dstd::String> keys,
    std::int64_t n_parts) {
    const std::int64_t n = b.num_rows();
    dstd::Result<Series> ids =
        named("hash_partition", part_of_each_row(b, keys, n_parts));
    if (!ids) return ids.error();
    const std::int32_t* bucket_of = ids->data<std::int32_t>();

    dstd::Vector<std::size_t> sizes(static_cast<std::size_t>(n_parts), 0);
    for (std::int64_t i = 0; i < n; ++i)
        ++sizes[static_cast<std::size_t>(bucket_of[i])];
    dstd::Vector<RowVector> buckets(sizes.size());
    for (std::size_t p = 0; p < sizes.size(); ++p)
        DFTRACER_UTILS_TRY_VOID(
            named("hash_partition", buckets[p].try_reserve(sizes[p])));
    for (std::int64_t i = 0; i < n; ++i)
        buckets[static_cast<std::size_t>(bucket_of[i])].push_back(i);

    dstd::Vector<DataFrame> parts;
    parts.reserve(buckets.size());
    for (const auto& rows : buckets) {
        DFTRACER_UTILS_TRY(DataFrame part, try_take("hash_partition", b, rows));
        parts.push_back(std::move(part));
    }
    return parts;
}

namespace {

// One row of a scalar (numeric/bool) column rendered as text, matching
// build_row_frame's own stringification of numbers.
dstd::String scalar_cell_to_string(const Series& s, std::int64_t i) {
    switch (s.type()) {
        case TypeId::Bool:
            return s.data<std::uint8_t>()
                       ? (((s.data<std::uint8_t>()[i >> 3] >> (i & 7)) & 1)
                              ? "true"
                              : "false")
                       : "false";
        case TypeId::Int8:
            return dstd::int_text(s.data<std::int8_t>()[i]);
        case TypeId::Int16:
            return dstd::int_text(s.data<std::int16_t>()[i]);
        case TypeId::Int32:
            return dstd::int_text(s.data<std::int32_t>()[i]);
        case TypeId::Int64:
            return dstd::int_text(s.data<std::int64_t>()[i]);
        case TypeId::Uint8:
            return dstd::int_text(s.data<std::uint8_t>()[i]);
        case TypeId::Uint16:
            return dstd::int_text(s.data<std::uint16_t>()[i]);
        case TypeId::Uint32:
            return dstd::int_text(s.data<std::uint32_t>()[i]);
        case TypeId::Uint64:
            return dstd::int_text(s.data<std::uint64_t>()[i]);
        case TypeId::Float32:
            return dftracer::utils::dstd::float_text(s.data<float>()[i]);
        case TypeId::Float64:
            return dftracer::utils::dstd::double_text(s.data<double>()[i]);
        case TypeId::String:
        case TypeId::Binary:
            return dstd::String(s.string_at(i));
        case TypeId::Float16:
            return dstd::double_text(
                static_cast<double>(half_to_float(s.data<std::uint16_t>()[i])));
        case TypeId::Date32:
        case TypeId::Time32:
            return dstd::int_text(s.data<std::int32_t>()[i]);
        case TypeId::Date64:
        case TypeId::Time64:
        case TypeId::Timestamp:
        case TypeId::Duration:
            return dstd::int_text(s.data<std::int64_t>()[i]);
        case TypeId::List:
        case TypeId::LargeList:
        case TypeId::FixedSizeList:
        case TypeId::Struct:
        case TypeId::Map:
        case TypeId::Decimal128:
        case TypeId::Decimal256:
        case TypeId::FixedSizeBinary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
            return {};
        case TypeId::Unknown:
            break;  // schema-only marker, never a real Series' type
    }
    return {};
}

dstd::Result<void> fits_one_column(std::size_t text_bytes) {
    if (text_bytes >
        static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()))
        return invalid_argument<"{} bytes of text do not fit one column">(
            text_bytes);
    return {};
}

// A String column of `n` rows. `fill(i, cell)` writes row `i` into `cell` and
// returns false for a null row.
template <class Fill>
dstd::Result<Series> build_string_series(std::int64_t n, Fill&& fill) {
    const auto rows = static_cast<std::size_t>(n);
    std::size_t bytes = 0;
    DFTRACER_UTILS_TRY(Series made, try_entry([&] {
                           GrowingText out(rows, rows * sizeof(std::int64_t));
                           dstd::String cell;
                           for (std::int64_t i = 0; i < n; ++i) {
                               cell.clear();
                               const bool has_text = fill(i, cell);
                               if (has_text) bytes += cell.size();
                               if (!(has_text ? out.add(cell) : out.add_null()))
                                   break;
                           }
                           return std::move(out).finish().release();
                       }));
    if (auto ok = fits_one_column(bytes); !ok) return ok.error();
    return made;
}

// Render a scalar/bool column as a String column, preserving per-row validity.
// Diagonal concat uses this where a column's type varies across parts and one
// part is String: dftu_series_cast has no numeric->String path, so the numeric
// parts are stringified here (numbers as text) to unify the column on String.
dstd::Result<Series> to_string_series(const Series& s) {
    // The cells are read through the data pointer of a FLAT column.
    DFTRACER_UTILS_TRY(const Series flat, try_materialize(*s.handle()));
    return build_string_series(flat.length(),
                               [&](std::int64_t i, dstd::String& cell) {
                                   if (flat.is_null(i)) return false;
                                   cell = scalar_cell_to_string(flat, i);
                                   return true;
                               });
}

}  // namespace

bool has_json_text(TypeId t) {
    return has_json_form(t) || t == TypeId::Float16;
}

dstd::Result<Series> to_json_series(const Series& s) {
    if (s.is_json()) return s.share();
    if (!has_json_text(s.type())) {
        // A part with no values takes the type of the others.
        if (s.null_count() == s.length()) {
            DFTRACER_UTILS_TRY(const Series nulls,
                               try_nulls(TypeId::String, s.length()));
            return nulls.as_json();
        }
        return invalid_argument<
            "a column of type '{}' has no JSON form, cast it to text first">(
            type_name(s.type()));
    }
    if (is_text(s.type())) {
        if (!codes_in_range(*s.handle()))
            return invalid_argument<
                "a dictionary column has a code out of range">();
        const std::size_t bytes = json_text_bytes(s);
        if (auto ok = fits_one_column(bytes); !ok) return ok.error();
        BufferView data = try_new_buffer(bytes);
        BufferView offsets = try_new_buffer(offset_bytes(s.length()));
        if (!data.block() || !offsets.block()) return no_room_for_json(bytes);
        return json_text(s, std::move(data), std::move(offsets));
    }
    // As a double, so that a value has one text in both widths.
    if (s.type() == TypeId::Float32) {
        DFTRACER_UTILS_TRY(const Series wide, try_cast(s, TypeId::Float64));
        return to_json_series(wide);
    }
    DFTRACER_UTILS_TRY(const Series flat, try_materialize(*s.handle()));
    const TypeId t = flat.type();
    const std::int64_t n = flat.length();
    dstd::Result<Series> text =
        build_string_series(n, [&](std::int64_t i, dstd::String& cell) {
            if (flat.is_null(i)) return false;
            if (is_float_id(t)) {
                const double v = cell_f64(flat.handle(), i);
                if (std::isnan(v)) return false;
                cell = json::double_text(v);
                return true;
            }
            cell = scalar_cell_to_string(flat, i);
            return true;
        });
    if (!text) return text;
    return text->as_json();
}

dstd::Result<Series> to_plain_text(const Series& s) {
    std::size_t total = 0;
    for (std::int64_t i = 0; i < s.length(); ++i)
        if (!s.is_null(i)) total += s.string_at(i).size();
    // The text of a JSON string is shorter than the string.
    DFTRACER_UTILS_TRY(
        TextWriter out,
        TextWriter::try_make(s.type(), static_cast<std::size_t>(s.length()),
                             total));
    for (std::int64_t i = 0; i < s.length(); ++i) {
        if (!s.is_null(i)) {
            const dstd::StringView cell = json::trim_space(s.string_at(i));
            if (const auto size = json::detail::write_string(cell, out.next()))
                out.wrote(*size);
            else
                out.append(cell);
        }
        out.end_row();
    }
    Series column = std::move(out).finish();
    column.handle()->validity = s.handle()->validity;
    column.handle()->null_count = s.handle()->null_count;
    return column;
}

namespace {

struct DiagonalSchema {
    dstd::Vector<dstd::SharedString> names;
    dstd::Vector<TypeId> types;
    dstd::Vector<bool> json;
};

// How much a part says about the type of a column.
enum class Say : std::uint8_t { NoRows, Untyped, Nulls, WeakLists, Values };

bool is_nulls(Say say) { return say == Say::Untyped || say == Say::Nulls; }

Say say_of(const Series& c) {
    if (!is_as_nulls(c)) return Say::Values;
    if (has_values(c)) return Say::WeakLists;
    return c.data_type().is_untyped() ? Say::Untyped : Say::Nulls;
}

// The kind that the parts of one column join to, found a part at a time. The
// parts that say most decide it, but a wide one keeps text or binary wide.
class KindJoin {
   public:
    void add(ColumnKind part, Say say) {
        for (std::size_t w = 0; w < std::size(WIDE); ++w)
            has_wide_[w] |= part.type == WIDE[w] && !part.json;
        has_json_ |= part.type == TypeId::String && part.json;
        if (say < loudest_) return;
        if (say > loudest_ || is_nulls(say) || kind_.type == TypeId::Unknown) {
            loudest_ = say;
            kind_ = part;
            is_clash_ = false;
        } else if (const auto joined = promote_type(kind_, part)) {
            kind_ = *joined;
        } else {
            is_clash_ = true;
        }
    }

    ColumnKind kind() const {
        ColumnKind out = kind_;
        for (std::size_t w = 0; w < std::size(WIDE); ++w)
            if (has_wide_[w])
                out = wide_type_of(out, {WIDE[w], false}).value_or(out);
        // One JSON part makes a text column JSON, also one of nulls.
        out.json |= has_json_ && out.type == TypeId::String;
        return out;
    }
    Say loudest() const { return loudest_; }
    bool is_clash() const { return is_clash_; }

   private:
    static constexpr TypeId WIDE[] = {TypeId::LargeString, TypeId::LargeBinary,
                                      TypeId::Time64};

    ColumnKind kind_;
    Say loudest_ = Say::NoRows;
    bool is_clash_ = false;
    bool has_wide_[std::size(WIDE)] = {};
    bool has_json_ = false;
};

// `rows`, the row counts of the parts of a struct, says that a part with no
// rows decides less than one of nulls.
dstd::Result<DiagonalSchema> diagonal_schema(
    dstd::Span<const DataFrame* const> parts,
    const dstd::Vector<std::int64_t>* rows = nullptr) {
    dstd::Vector<KindJoin> joins;
    dstd::Vector<std::size_t> clashes;
    dstd::Vector<std::size_t> last_part;
    DiagonalSchema out;
    dstd::HashMap<dstd::SharedString, std::size_t> idx;
    const auto say = [&](const Series& col) {
        if (col.length() == 0) return rows ? Say::NoRows : Say::Values;
        return say_of(col);
    };
    for (std::size_t part = 0; part < parts.size(); ++part) {
        const DataFrame* p = parts[part];
        for (std::size_t c = 0; c < p->names.size(); ++c) {
            const Series& col = p->columns[c];
            const auto [it, is_new] =
                idx.emplace(p->names[c], out.names.size());
            if (is_new) {
                out.names.push_back(p->names[c]);
                joins.emplace_back();
                last_part.push_back(parts.size());
            }
            if (last_part[it->second] == part && !rows)
                return invalid_argument<
                    "concat(diagonal): a part has more than one column '{}'; "
                    "rename one first">(p->names[c].view());
            last_part[it->second] = part;
            KindJoin& join = joins[it->second];
            join.add({col.type(), col.is_json()}, say(col));
            if (join.is_clash()) clashes.push_back(it->second);
        }
    }
    for (const std::size_t at : clashes)
        if (joins[at].is_clash())
            return invalid_argument<
                "concat(diagonal): column '{}' has incompatible types across "
                "parts">(out.names[at].view());
    for (std::size_t at = 0; at < joins.size(); ++at) {
        ColumnKind kind = joins[at].kind();
        // type_rows() sees the values of a column, not of its fields.
        if (!rows && kind.type == TypeId::Float64) {
            dstd::Vector<const Series*> cells;
            for (const DataFrame* p : parts)
                for (std::size_t c = 0; c < p->names.size(); ++c)
                    if (p->names[c] == out.names[at])
                        cells.push_back(&p->columns[c]);
            kind.type = meet_number_types(cells);
        }
        out.types.push_back(kind.type);
        out.json.push_back(kind.json);
    }
    return out;
}

// `n` rows of nulls in a column of the type `target`. `like`, when there is
// one, gives the type its parameters and fields.
dstd::Result<Series> nulls_in(TypeId target, bool json, const Series* like,
                              std::int64_t n) {
    if (like && !json) return try_null_column_like(*like, n);
    DFTRACER_UTILS_TRY(Series nulls, try_nulls(target, n));
    return json ? nulls.as_json() : std::move(nulls);
}

// The cells of the part `src` in a column of the type `target`. A narrow text,
// binary or time stays narrow. `is_field` as for `rows` in diagonal_schema.
dstd::Result<Series> part_in(const Series& src, TypeId target, bool json,
                             const Series* like, bool is_field) {
    if ((src.length() > 0 || is_field) && src.type() != target &&
        is_as_nulls(src))
        return nulls_in(target, json, like, src.length());
    if (json) return to_json_series(src);
    if (src.type() == target ||
        wide_type_of({src.type(), src.is_json()}, {target, false}))
        return src.share();
    if (target == TypeId::String) return to_string_series(src);
    return try_cast(src, target);
}

dstd::Result<dstd::Vector<Series>> diagonal_parts(
    dstd::Span<const DataFrame* const> parts, dstd::StringView name,
    TypeId target, bool json,
    const dstd::Vector<std::int64_t>* rows = nullptr) {
    dstd::Vector<Series> owned;
    owned.reserve(parts.size());
    // A part that has the column with the target type gives the null rows of
    // the others their type parameters and child types.
    const Series* like = nullptr;
    for (const DataFrame* p : parts)
        for (std::size_t j = 0; j < p->names.size() && !like; ++j)
            if (p->names[j] == name && p->columns[j].type() == target)
                like = &p->columns[j];
    for (std::size_t pi = 0; pi < parts.size(); ++pi) {
        const DataFrame* p = parts[pi];
        std::int64_t at = -1;
        for (std::size_t j = 0; j < p->names.size(); ++j)
            if (p->names[j] == name) {
                at = static_cast<std::int64_t>(j);
                break;
            }
        if (at < 0) {
            DFTRACER_UTILS_TRY(Series nulls,
                               nulls_in(target, json, like,
                                        rows ? (*rows)[pi] : p->num_rows()));
            owned.push_back(std::move(nulls));
            continue;
        }
        dstd::Result<Series> part =
            part_in(p->columns[static_cast<std::size_t>(at)], target, json,
                    like, rows != nullptr);
        if (!part) return part.error();
        owned.push_back(std::move(*part));
    }
    return owned;
}

dstd::Result<Series> concat_fields(dstd::Span<const Series> owned,
                                   JoinLabels labels) {
    dstd::Vector<const Series*> cols;
    cols.reserve(owned.size());
    for (const Series& s : owned) cols.push_back(&s);
    return concat_parts(cols, true, labels);
}

}  // namespace

// Struct parts join by field name, in first-seen order, or by position when
// they share one list of names that repeats a name. A field a part lacks is
// nulls, and a field with different types widens as the diagonal concat does.
dstd::Result<Series> concat_struct_by_name(dstd::Span<const Series> mats,
                                           JoinLabels labels) {
    dstd::Vector<DataFrame> frames(mats.size());
    dstd::Vector<const DataFrame*> parts;
    dstd::Vector<std::int64_t> rows;
    std::int64_t total = 0;
    for (std::size_t i = 0; i < mats.size(); ++i) {
        for (std::int64_t f = 0; f < mats[i].num_children(); ++f) {
            frames[i].names.push_back(
                dstd::SharedString{mats[i].field_name(f)});
            frames[i].columns.push_back(mats[i].child(f));
        }
        parts.push_back(&frames[i]);
        rows.push_back(mats[i].length());
        total += mats[i].length();
    }
    const dstd::Vector<dstd::SharedString> names = frames.front().names;
    const dstd::HashSet<dstd::SharedString> distinct(names.begin(),
                                                     names.end());
    const bool is_by_position =
        distinct.size() < names.size() &&
        std::all_of(
            frames.begin(), frames.end(),
            [&](const DataFrame& f) { return f.names == names; });
    if (is_by_position)
        for (DataFrame& frame : frames)
            for (std::size_t f = 0; f < names.size(); ++f)
                frame.names[f] = dstd::SharedString{dstd::fmt<"{}">(f)};
    dstd::Result<DiagonalSchema> found = diagonal_schema(parts, &rows);
    if (!found) return found.error();
    DiagonalSchema schema = std::move(*found);
    dstd::Vector<Series> fields;
    for (std::size_t c = 0; c < schema.names.size(); ++c) {
        auto owned = diagonal_parts(parts, schema.names[c], schema.types[c],
                                    schema.json[c], &rows);
        if (!owned) return owned.error();
        dstd::Result<Series> field = concat_fields(*owned, labels);
        if (can_hide_rows(field, mats)) {
            for (std::size_t i = 0; i < mats.size(); ++i) {
                if (mats[i].null_count() == 0) continue;
                DFTRACER_UTILS_TRY(auto hidden,
                                   Scratch<std::uint8_t>::try_make(
                                       static_cast<std::size_t>(rows[i])));
                for (std::int64_t r = 0; r < rows[i]; ++r)
                    hidden[static_cast<std::size_t>(r)] =
                        mats[i].is_null(r) ? 1 : 0;
                DFTRACER_UTILS_TRY((*owned)[i], hide_rows((*owned)[i], hidden));
            }
            field = concat_fields(*owned, labels);
        }
        if (!field) return field.error();
        fields.push_back(std::move(*field));
    }
    if (is_by_position) schema.names = names;
    return struct_of_length(std::move(schema.names), std::move(fields), total);
}

ConcatHow concat_how_for(dstd::Span<const DataFrame> parts) {
    for (std::size_t i = 1; i < parts.size(); ++i) {
        if (parts[i].names != parts[0].names ||
            parts[i].columns.size() != parts[0].columns.size())
            return ConcatHow::Diagonal;
        for (std::size_t c = 0; c < parts[0].columns.size(); ++c)
            if (parts[i].columns[c].type() != parts[0].columns[c].type() ||
                parts[i].columns[c].is_json() != parts[0].columns[c].is_json())
                return ConcatHow::Diagonal;
    }
    return ConcatHow::Vertical;
}

namespace {

bool is_list(TypeId t) { return is_nested(t) && t != TypeId::Struct; }

// Whether a row of the list column `c` has items, also one under a null of the
// base of `c`. Each row of fixed size counts, because its width is part of the
// type.
bool has_items(const Series& c) {
    if (c.type() == TypeId::FixedSizeList) return c.length() > 0;
    if (c.is_flat()) return c.child(0).length() > 0;
    for (std::int64_t i = 0; i < c.length(); ++i) {
        const dftu_series* at = c.handle();
        std::int64_t row = i;
        if (!find_row(at, row)) continue;
        const auto next = static_cast<std::size_t>(row) + 1;
        const auto is_filled = [&](const auto* offsets) {
            return offsets[next] > offsets[next - 1];
        };
        if (at->wide_offsets()
                ? is_filled(
                      reinterpret_cast<const std::int64_t*>(at->offsets.data()))
                : is_filled(reinterpret_cast<const std::int32_t*>(
                      at->offsets.data())))
            return true;
    }
    return false;
}

}  // namespace

Series field_rows(const dftu_series& c, std::size_t f) {
    if (c.encoding == Encoding::Flat)
        return Series{dftu_series_share(c.nested[f].series.get())};
    if (c.is_chunked()) {
        dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
        for (const dftu_nested& chunk : c.nested)
            chunks.push_back(
                adopt_series(field_rows(*chunk.series, f).release()));
        return Series{make_chunked(std::move(chunks))};
    }
    Series base = field_rows(*c.child(), f);
    Series out{dftu_series_share(&c)};
    adopt_type_from(*out.handle(), *base.handle());
    out.handle()->set_child(adopt_series(base.release()));
    return out;
}

namespace {

// The lists of a flat column on `items` in place of its own.
Series on_items(const Series& lists, Series items) {
    Series out = lists.share();
    out.handle()->set_child(adopt_series(items.release()));
    return out;
}

// The items of `lists`, a flat column whose offsets then start at zero.
dstd::Result<Series> trim_items(Series& lists) {
    Series items = lists.child(0);
    DFTRACER_UTILS_TRY_VOID(
        lists.type() == TypeId::LargeList
            ? trim_list_child(lists, items, lists.offsets64_span())
            : trim_list_child(lists, items, lists.offsets_span()));
    return items;
}

}  // namespace

dstd::Result<Series> flat_rows(const Series& c) {
    if (c.is_flat()) return c.share();
    const dftu_series& h = *c.handle();
    if (h.encoding != Encoding::Selection && h.encoding != Encoding::Dictionary)
        return try_materialize(h);
    DFTRACER_UTILS_TRY(const Series base,
                       flat_rows(Series{dftu_series_share(h.child().get())}));
    if (!base.valid()) return Series{};
    const BaseRows base_row(h);
    DFTRACER_UTILS_TRY(auto at, Scratch<std::int64_t>::try_make(
                                    static_cast<std::size_t>(h.length)));
    for (std::int64_t i = 0; i < h.length; ++i)
        at[static_cast<std::size_t>(i)] = base_row(i);
    return try_take(*base.handle(), {at.data(), at.size()});
}

dstd::Result<Series> used_rows(const Series& c) {
    Series base = c.share();
    RowVector rows;
    bool is_whole = true;
    for (;;) {
        const dftu_series& h = *base.handle();
        if (h.encoding != Encoding::Selection &&
            h.encoding != Encoding::Dictionary)
            break;
        const BaseRows base_row(h);
        Series below{dftu_series_share(h.child().get())};
        DFTRACER_UTILS_TRY(auto is_used,
                           Scratch<std::uint8_t>::try_make(
                               static_cast<std::size_t>(below.length()), 0));
        const std::int64_t n = is_whole ? h.length : std::ssize(rows);
        for (std::int64_t i = 0; i < n; ++i) {
            const std::int64_t at =
                base_row(is_whole ? i : rows[static_cast<std::size_t>(i)]);
            if (at >= 0) is_used[static_cast<std::size_t>(at)] = 1;
        }
        const auto used = static_cast<std::size_t>(
            std::count(is_used.data(), is_used.data() + is_used.size(), 1));
        rows.clear();
        DFTRACER_UTILS_TRY_VOID(rows.try_reserve(used));
        for (std::size_t i = 0; i < is_used.size(); ++i)
            if (is_used[i]) rows.push_back(static_cast<std::int64_t>(i));
        is_whole = used == is_used.size();
        base = std::move(below);
    }
    DFTRACER_UTILS_TRY(base, flat_rows(base));
    if (is_whole || !base.valid()) return base;
    return try_take(*base.handle(), rows);
}

dstd::Result<Series> shown_items(const Series& lists) {
    DFTRACER_UTILS_TRY(Series rows, used_rows(lists));
    // Rows that cannot be gathered keep the items below their nulls.
    if (const auto dropped = drop_hidden_items(rows);
        !dropped.has_value() &&
        dropped.error().is(dstd::Condition::OutOfMemory))
        return dropped.error();
    return trim_items(rows);
}

namespace {

// Lists of one type. The items of List and LargeList join as the parts of a
// column do; maps and lists of fixed size of two item types do not join.
struct ListJoin {
    Series like;
    Say loudest = Say::NoRows;
    bool is_clash = false;
    dstd::UniquePtr<ColumnJoin> items;

    dstd::Result<void> add(const Series& part, Say say);

   private:
    // What decides the type of the items: empty lists only where no list has
    // items, and those of no type last.
    enum class Holds : std::uint8_t { Nothing, Untyped, Empty, Items };
    Holds holds_ = Holds::Nothing;

    dstd::Result<void> add_items(const Series& part);
};

// The place in `joins` for what `add` takes next.
template <class T>
T& place_in(dstd::Vector<T>& joins, const T* at) {
    return at ? joins[static_cast<std::size_t>(at - joins.data())]
              : joins.emplace_back();
}

}  // namespace

// What the parts of a column, of a field of a struct column or of the items of
// a list column say about the joined one.
struct ColumnJoin {
    // What one more part does to the joined type.
    struct Change {
        bool is_new_type = false;
        // It changed for values of an earlier part.
        bool is_moved = false;

        void merge(Change o) {
            is_new_type |= o.is_new_type;
            is_moved |= o.is_moved;
        }
    };

    KindJoin kinds;
    NumberMeet numbers;
    // One for each type with parameters and for each type of list.
    dstd::Vector<ParamJoin> params;
    dstd::Vector<ListJoin> lists;
    dstd::HashMap<dstd::String, std::size_t> places;
    dstd::Vector<dstd::String> names;
    dstd::Vector<ColumnJoin> fields;
    // No rows of the first struct part and of the joined column.
    Series first_struct, like;

    dstd::Result<Change> add(const Series& part, bool is_field);
    // Whether no type holds all parts.
    bool is_clash() const;
    dstd::Result<Series> cells(const Series& part) const;

   private:
    dstd::Result<Change> add_fields(const Series& part);
    const ParamJoin* params_of(TypeId type) const;
    const ListJoin* lists_of(TypeId type) const;
    dstd::Result<bool> retype(ColumnKind kind);
    dstd::Result<Series> struct_cells(const Series& part) const;
};

namespace {

dstd::Result<void> ListJoin::add(const Series& part, Say say) {
    const bool has_join = has_item_join(part.type());
    // Items under a null map or list of fixed size have a say too.
    if (!has_join && is_nulls(say) && has_items(part)) say = Say::Values;
    const bool is_louder = say > loudest;
    loudest = std::max(loudest, say);
    if (has_join) {
        if (is_louder && !items) {
            DFTRACER_UTILS_TRY(like, try_null_column_like(part, 0));
        }
        if (say >= Say::WeakLists || is_nested(like.child(0).type()))
            return add_items(part);
        return {};
    }
    if (is_louder) {
        is_clash = false;
        DFTRACER_UTILS_TRY(like, try_null_column_like(part, 0));
    } else if (say == loudest) {
        is_clash |= like.data_type() != part.data_type();
    }
    return {};
}

dstd::Result<void> ListJoin::add_items(const Series& part) {
    if (part.handle()->is_chunked()) {
        for (const dftu_nested& chunk : part.handle()->nested)
            DFTRACER_UTILS_TRY_VOID(
                add_items(Series{dftu_series_share(chunk.series.get())}));
        return {};
    }
    DFTRACER_UTILS_TRY(const Series own, shown_items(part));
    const DataType type = own.data_type();
    const Holds holds = own.length() > 0    ? Holds::Items
                        : type.is_untyped() ? Holds::Untyped
                                            : Holds::Empty;
    const bool decides = holds > holds_ || holds == Holds::Items;
    const bool is_met = items && items->like.data_type() == type;
    if (!decides && (holds < holds_ || is_met)) return {};
    Series met;
    if (!decides) {
        // With no item in any list the known types meet as in a concat.
        const Series* const both[] = {&items->like, &own};
        auto joined = concat_parts(both, true);
        if (!joined && joined.error().is(dstd::Condition::OutOfMemory))
            return joined.error();
        if (!joined || joined->data_type() == items->like.data_type())
            return {};
        met = std::move(*joined);
        items = dstd::make_unique<ColumnJoin>();
    }
    if (holds > holds_ && !(holds_ == Holds::Empty && is_nested(type.id) &&
                            items->like.type() == type.id))
        items = dstd::make_unique<ColumnJoin>();
    holds_ = std::max(holds_, holds);
    DFTRACER_UTILS_TRY_VOID(items->add(met.valid() ? met : own, false));
    is_clash = items->is_clash();
    if (like.child(0).data_type() != items->like.data_type())
        like = on_items(like, items->like.share());
    return {};
}

// The type with parameters that `t` joins to; Unknown when it has none.
TypeId param_family(TypeId t) {
    if (t == TypeId::Time32) return TypeId::Time64;
    const bool has_params = t == TypeId::Time64 || t == TypeId::Timestamp ||
                            t == TypeId::Duration || t == TypeId::Decimal128 ||
                            t == TypeId::Decimal256 ||
                            t == TypeId::FixedSizeBinary;
    return has_params ? t : TypeId::Unknown;
}

dstd::Result<Series> no_rows(TypeId type, const TypeParams& params) {
    Series like{new dftu_series()};
    like.handle()->type = type;
    like.handle()->params = params;
    return try_null_column_like(like, 0);
}

dstd::Unexpected<dstd::Error> types_differ() {
    return invalid_argument<"concat: a part has another type">();
}

dstd::Unexpected<dstd::Error> code_out_of_range() {
    return invalid_argument<"concat: a part has a code out of range">();
}

}  // namespace

const ParamJoin* ColumnJoin::params_of(TypeId type) const {
    const TypeId family = param_family(type);
    for (const ParamJoin& p : params)
        if (param_family(p.type.id) == family) return &p;
    return nullptr;
}

const ListJoin* ColumnJoin::lists_of(TypeId type) const {
    for (const ListJoin& l : lists)
        if (l.like.type() == type) return &l;
    return nullptr;
}

bool ColumnJoin::is_clash() const {
    const TypeId type = like.type();
    const ParamJoin* own = params_of(type);
    const ListJoin* items = lists_of(type);
    return kinds.is_clash() || (own && own->is_clash) ||
           (items && items->is_clash) ||
           (type == TypeId::Struct &&
            std::ranges::any_of(fields, &ColumnJoin::is_clash));
}

dstd::Result<ColumnJoin::Change> ColumnJoin::add(const Series& part,
                                                 bool is_field) {
    const TypeId type = part.type();
    const Say say = say_of(part);
    const bool had_values = kinds.loudest() >= Say::WeakLists;
    kinds.add({type, part.is_json()}, say);
    if (!is_field) numbers.add(part);
    if (param_family(type) != TypeId::Unknown)
        place_in(params, params_of(type))
            .add(part.data_type(), has_values(part));
    if (is_list(type))
        DFTRACER_UTILS_TRY_VOID(place_in(lists, lists_of(type)).add(part, say));
    Change change;
    if (type == TypeId::Struct) {
        if (!first_struct.valid()) {
            DFTRACER_UTILS_TRY(first_struct, try_null_column_like(part, 0));
        }
        DFTRACER_UTILS_TRY(change, add_fields(part));
    } else if (is_nulls(say) && first_struct.valid()) {
        // A concat gives these nulls the fields of the first struct.
        DFTRACER_UTILS_TRY(const Series nulls,
                           try_null_column_like(first_struct, 1));
        DFTRACER_UTILS_TRY(change, add_fields(nulls));
    }
    ColumnKind kind = kinds.kind();
    if (!is_field && kind.type == TypeId::Float64) kind.type = numbers.type();
    if (kind.type != TypeId::Struct) change = {};
    DFTRACER_UTILS_TRY(const bool is_retyped, retype(kind));
    if (is_retyped || change.is_new_type) {
        change.is_new_type = true;
        if (kind.type == TypeId::Struct) {
            dstd::Vector<Series> columns;
            for (const ColumnJoin& f : fields)
                columns.push_back(f.like.share());
            like = struct_of_length(names, std::move(columns), 0);
        } else {
            change.is_moved = had_values;
        }
    }
    return change;
}

// Gives `like` the type `kind` and its parameters. Whether it had another.
dstd::Result<bool> ColumnJoin::retype(ColumnKind kind) {
    const ParamJoin* own = params_of(kind.type);
    const bool has_kind =
        like.valid() && like.type() == kind.type && like.is_json() == kind.json;
    if (is_list(kind.type)) {
        const Series& own_list = lists_of(kind.type)->like;
        if (has_kind && like.data_type() == own_list.data_type()) return false;
        like = own_list.share();
        return true;
    }
    if (has_kind &&
        (!own || own->type.params.same(kind.type, like.handle()->params)))
        return false;
    if (kind.type == TypeId::Struct) return true;
    DFTRACER_UTILS_TRY(
        like, no_rows(kind.type, own ? own->type.params : TypeParams{}));
    if (kind.json) like = like.as_json();
    return true;
}

dstd::Result<ColumnJoin::Change> ColumnJoin::add_fields(const Series& part) {
    Change change;
    dstd::Vector<bool> has(fields.size(), false);
    for (std::int64_t f = 0; f < part.num_children(); ++f) {
        const auto [it, is_new] =
            places.emplace(part.field_name(f), names.size());
        if (is_new) {
            names.push_back(it->first);
            fields.emplace_back();
            has.push_back(false);
        }
        has[it->second] = true;
        DFTRACER_UTILS_TRY(
            const Change own,
            fields[it->second].add(
                field_rows(*part.handle(), static_cast<std::size_t>(f)), true));
        change.merge(own);
    }
    for (std::size_t f = 0; f < fields.size(); ++f) {
        if (has[f] || !fields[f].first_struct.valid()) continue;
        DFTRACER_UTILS_TRY(const Series nulls,
                           try_null_column_like(fields[f].first_struct, 1));
        DFTRACER_UTILS_TRY(const Change own, fields[f].add_fields(nulls));
        change.merge(own);
    }
    return change;
}

dstd::Result<Series> ColumnJoin::struct_cells(const Series& part) const {
    DFTRACER_UTILS_TRY(const Series rows, flat_rows(part));
    if (!rows.valid()) return code_out_of_range();
    dstd::Vector<Series> columns(fields.size());
    for (std::int64_t f = 0; f < rows.num_children(); ++f) {
        const auto at = places.find(rows.field_name(f));
        // Two fields of one name.
        if (at == places.end() || columns[at->second].valid())
            return types_differ();
        auto field = fields[at->second].cells(rows.child(f));
        if (!field) return field.error();
        DFTRACER_UTILS_TRY(columns[at->second],
                           try_materialize(*field->handle()));
    }
    for (std::size_t f = 0; f < fields.size(); ++f)
        if (!columns[f].valid()) {
            DFTRACER_UTILS_TRY(columns[f], try_null_column_like(fields[f].like,
                                                                rows.length()));
        }
    Series out = struct_of_length(names, std::move(columns), rows.length());
    if (rows.null_count() > 0) {
        out.handle()->validity = rows.handle()->validity;
        out.handle()->null_count = rows.null_count();
        DFTRACER_UTILS_TRY_VOID(mask_concat_nulls(out));
    }
    return out;
}

dstd::Result<Series> ColumnJoin::cells(const Series& part) const {
    if (part.data_type() == like.data_type()) return part.share();
    const TypeId type = like.type();
    if (is_clash()) return types_differ();
    if (!has_values(part) || (is_weak_list(part) && type != part.type()))
        return try_null_column_like(like, part.length());
    if (type == TypeId::Struct) return struct_cells(part);
    if (const ListJoin* join = lists_of(type);
        join && join->items && part.type() == type) {
        DFTRACER_UTILS_TRY(Series rows, flat_rows(part));
        if (!rows.valid()) return code_out_of_range();
        if (auto shown = drop_hidden_items(rows); !shown.has_value())
            return shown.error();
        DFTRACER_UTILS_TRY(const Series own, trim_items(rows));
        DFTRACER_UTILS_TRY(const Series items, join->items->cells(own));
        DFTRACER_UTILS_TRY(Series flat, try_materialize(*items.handle()));
        return on_items(rows, std::move(flat));
    }
    auto own = part_in(part, type, like.is_json(), &like, false);
    if (!own || own->data_type() == like.data_type()) return own;
    // The parameters and the width come from the concat of the cells.
    const Series* both[] = {&like, &*own};
    return concat_parts(both, false);
}

dstd::Result<bool> JoinedColumn::add(const Series& part) {
    if (part.length() == 0) return false;
    DataType type = part.data_type();
    const bool is_first = !join_;
    if (is_first) {
        DFTRACER_UTILS_TRY(like_, try_null_column_like(part, 0));
        join_ = dstd::make_shared<ColumnJoin>();
        first_ = type;
    }
    const bool is_first_other = !varies_ && type != first_;
    varies_ |= is_first_other;
    const bool is_untyped = part.handle()->params.is_untyped(type.id);
    has_untyped_ |= is_untyped;
    has_typed_values_ |= !is_untyped && has_values(part);
    has_typed_nulls_ |= !is_untyped && !has_values(part);
    has_views_ |=
        part.encoding() == Encoding::View && !part.handle()->view_of_plain();
    has_flat_ |= part.is_flat() && !part.is_json() &&
                 (type.id == TypeId::String || type.id == TypeId::Binary);
    if (has_values(part)) {
        if (valued_.id == TypeId::Unknown)
            valued_ = std::move(type);
        else
            valued_vary_ |= type != valued_;
    }
    DFTRACER_UTILS_TRY(const ColumnJoin::Change change,
                       join_->add(part, false));
    if (is_first_other || (varies_ && change.is_new_type))
        like_ = join_->like.share();
    if (has_untyped_ && is_typed())
        like_.handle()->params.set_untyped(like_.type(), false);
    // Parts of one type need no join.
    if (!varies_) return false;
    const bool is_clash = join_->is_clash();
    if (!is_clash || clash_ == TypeId::Unknown)
        clash_ = is_clash ? part.type() : TypeId::Unknown;
    return change.is_moved;
}

dstd::Result<void> JoinedColumn::check(bool is_last) const {
    const bool has_only_nulls = valued_.id == TypeId::Unknown;
    if (clash_ == TypeId::Unknown || (has_only_nulls && !is_last)) return {};
    return invalid_argument<
        "column '{}' holds {} in one part of the input and {} in another "
        "that no type joins, cast it to one type">(
        name_, type_name(has_only_nulls ? like_.type() : valued_.id),
        type_name(clash_));
}

bool JoinedColumn::meets() const {
    return valued_vary_ || (varies_ && valued_.id != TypeId::Unknown &&
                            valued_ != like_.data_type());
}

bool JoinedColumn::is_typed() const {
    // Nulls beside weak lists have no type (see untyped_as).
    return has_typed_values_ ||
           (has_typed_nulls_ && like_.type() != TypeId::List);
}

dstd::Result<Series> JoinedColumn::cells(const Series& part) const {
    if (!varies()) return part.share();
    if (part.length() == 0) return like_.share();
    auto out = varies_ ? join_->cells(part) : part.share();
    if (out && is_typed())
        out->handle()->params.set_untyped(out->type(), false);
    if (out && has_views_ && out->is_flat())
        if (Series views = text_views(*out); views.valid()) {
            // An Arrow stream has the layout of its first batch.
            views.handle()->params.set_view_of_plain(views.type(), false);
            return views;
        }
    if (out || !out.error().is(dstd::Condition::InvalidArgument)) return out;
    return invalid_argument<
        "column '{}' cannot join its parts, cast it to one type: {}">(
        name_, out.error().message());
}

dstd::Result<ConcatPlan> ConcatPlan::make(
    dstd::Span<const DataFrame* const> parts, ConcatHow how) {
    ConcatPlan plan(parts);
    if (parts.empty()) return plan;
    if (parts.size() == 1) {
        plan.names_ = parts.front()->names;
        return plan;
    }
    if (how == ConcatHow::Diagonal) {
        plan.diagonal_ = true;
        dstd::Result<DiagonalSchema> schema = diagonal_schema(parts);
        if (!schema) return schema.error();
        plan.names_ = std::move(schema->names);
        plan.types_ = std::move(schema->types);
        plan.json_ = std::move(schema->json);
        return plan;
    }
    plan.names_ = parts.front()->names;
    for (const DataFrame* p : parts)
        if (p->names != plan.names_)
            return invalid_argument<"concat: batches must share a schema">();
    return plan;
}

dstd::Result<Series> ConcatPlan::column(std::size_t c) const {
    if (parts_.size() == 1) return parts_.front()->columns[c].share();
    if (!diagonal_) {
        dstd::Vector<const Series*> cols;
        cols.reserve(parts_.size());
        for (const DataFrame* p : parts_) cols.push_back(&p->columns[c]);
        return concat_parts(cols, false);
    }
    const auto owned = chunks(c);
    if (!owned) return owned.error();
    dstd::Vector<const Series*> cols;
    cols.reserve(owned->size());
    for (const Series& s : *owned) cols.push_back(&s);
    return join_parts(cols);
}

dstd::Result<dstd::Vector<Series>> ConcatPlan::chunks(std::size_t c) const {
    if (diagonal_)
        return diagonal_parts(parts_, names_[c], types_[c], json_[c]);
    dstd::Vector<Series> out;
    out.reserve(parts_.size());
    for (const DataFrame* p : parts_) out.push_back(p->columns[c].share());
    return out;
}

static dstd::Result<DataFrame> concat_raw(
    dstd::StringView who, dstd::Span<const DataFrame* const> parts,
    ConcatHow how) {
    DataFrame out;
    if (parts.empty()) return out;
    // Parts of one index may store its columns at other places.
    const DataFrame& first = *parts.front();
    dstd::Vector<const DataFrame*> aligned(parts.begin(), parts.end());
    dstd::Vector<DataFrame> moved;
    moved.reserve(parts.size());
    if (how == ConcatHow::Vertical && first.row_index)
        for (const DataFrame*& p : aligned) {
            if (p->names == first.names ||
                !index_same(p->index_names(), first.index_names()))
                continue;
            const auto places =
                places_beside_index<dstd::SharedString, dstd::SharedString>(
                    p->names, first.names, first.index_names());
            if (!places) continue;
            DFTRACER_UTILS_TRY(DataFrame same, select_at(*p, *places));
            p = &moved.emplace_back(std::move(same));
        }
    const dstd::Result<ConcatPlan> plan = ConcatPlan::make(aligned, how);
    if (!plan) return plan.error();
    out.names = plan->names();
    out.columns.reserve(out.names.size());
    for (std::size_t c = 0; c < out.names.size(); ++c) {
        dstd::Result<Series> column = named(who, plan->column(c));
        if (!column) return column.error();
        out.columns.push_back(std::move(*column));
    }
    return out;
}

namespace {

dstd::StringView row_mask_name(bool want_unique) {
    return want_unique ? "is_unique" : "is_duplicated";
}

dstd::Result<Series> row_mask(const DataFrame& b, bool want_unique) {
    const std::int64_t n = b.num_rows();
    // FLAT, so the cell accessors below can read the value buffers.
    dstd::Vector<Series> cols;
    cols.reserve(b.columns.size());
    for (const Series& c : b.columns) {
        DFTRACER_UTILS_TRY(Series flat, try_materialize(*c.handle()));
        cols.push_back(std::move(flat));
    }
    DFTRACER_UTILS_TRY(
        const RowKeyTexts found,
        row_keys(n, [&](std::int64_t i, PartKey& key, KeyRefusal& refusal) {
            TypeId refused = TypeId::Unknown;
            if (!try_row_key(cols, i, key, refused)) refusal.set(refused);
        }));
    const dstd::StringView* const keys = found.keys.data();
    DFTRACER_UTILS_TRY(const auto counts,
                       radix_counts_by<dstd::StringView>(
                           n, [&](std::int64_t j) { return keys[j]; }));
    const std::int64_t nbytes = (n + 7) / 8;
    DFTRACER_UTILS_TRY(BufferView made, try_make_bitmap(n));
    std::uint8_t* const bits = writable(made);
    parallel_for(
        nbytes, std::int64_t{1} << 10, [&](std::int64_t bb, std::int64_t be) {
            for (std::int64_t byte = bb; byte < be; ++byte) {
                const std::int64_t base = byte * 8;
                const std::int64_t lim = std::min(base + 8, n);
                std::uint8_t v = 0;
                for (std::int64_t i = base; i < lim; ++i) {
                    bool unique = counts[static_cast<std::size_t>(i)] == 1;
                    if (want_unique == unique)
                        v |= static_cast<std::uint8_t>(1u << (i - base));
                }
                bits[static_cast<std::size_t>(byte)] = v;
            }
        });
    return flat_over(TypeId::Bool, std::move(made), n);
}

}  // namespace

static dstd::Result<DataFrame> drop_nulls_raw(const DataFrame& b) {
    const std::int64_t n = b.num_rows();
    dstd::RawBuffer<std::int64_t> rows;
    DFTRACER_UTILS_TRY_VOID(rows.try_resize(static_cast<std::size_t>(n)));
    std::size_t k = 0;
    for (std::int64_t i = 0; i < n; ++i)
        if (std::none_of(b.columns.begin(), b.columns.end(),
                         [i](const Series& c) { return c.is_null(i); }))
            rows[k++] = i;
    rows.resize(k);
    return take_raw(b, rows);
}

// `b` with each column replaced by `fill(column)`, or shared when `fill`
// leaves it invalid.
template <class Fill>
static dstd::Result<DataFrame> fill_columns(const DataFrame& b, Fill fill) {
    DataFrame out;
    out.names = b.names;
    out.columns.reserve(b.columns.size());
    for (const Series& c : b.columns) {
        DFTRACER_UTILS_TRY(Series f,
                           try_entry([&] { return fill(c).release(); }));
        out.columns.push_back(f.valid() ? std::move(f) : c.share());
    }
    return out;
}

static dstd::Result<DataFrame> fill_null_raw(const DataFrame& b,
                                             dftu_scalar value) {
    return fill_columns(b, [&](const Series& c) { return c.fillna(value); });
}

static dstd::Result<DataFrame> drop_nans_raw(const DataFrame& b) {
    Series keep;
    for (const Series& c : b.columns) {
        if (!is_float_id(c.type())) continue;
        std::int64_t nans = 0;
        DFTRACER_UTILS_TRY(Series ok, try_keep_non_nan(c, &nans));
        if (nans < 0)
            return invalid_argument<
                "drop_nans: a float column cannot be read">();
        if (nans == 0) continue;
        if (!keep.valid()) {
            keep = std::move(ok);
            continue;
        }
        // Both masks are made here, FLAT with no nulls.
        std::uint8_t* const kept = writable(keep.handle()->data);
        const std::uint8_t* const more = ok.handle()->data.data();
        for (std::size_t i = 0; i < keep.handle()->data.size(); ++i)
            kept[i] &= more[i];
    }
    if (!keep.valid()) return b.share();
    Series positions;
    return kept_raw(b, keep, positions, 0);
}

static dstd::Result<DataFrame> fill_nan_raw(const DataFrame& b,
                                            dftu_scalar value) {
    return fill_columns(b, [&](const Series& c) { return c.fill_nan(value); });
}

// The first row of each distinct key on `subset` (every column when empty),
// ascending.
// The first row of each distinct key of a few flat null-free Int64 or Int32
// columns whose value ranges multiply to a small table, ascending: each of a
// fixed count of row chunks marks the first row of each key it meets, and the
// chunks merge in row order. Nullopt for any other shape.
static dstd::Optional<RowVector> dense_first_rows(
    dstd::Span<const Series* const> cols, std::int64_t n) {
    constexpr std::size_t MAX_KEYS = 4;
    constexpr std::int64_t MAX_CELLS = std::int64_t{1} << 14;
    constexpr std::int64_t MAX_CHUNKS = 64;
    constexpr std::int64_t MIN_CHUNK_ROWS = std::int64_t{1} << 16;
    if (cols.empty() || cols.size() > MAX_KEYS || n < MIN_CHUNK_ROWS)
        return dstd::nullopt;
    struct Key {
        const std::int64_t* i64 = nullptr;
        const std::int32_t* i32 = nullptr;
        std::int64_t lo = 0, stride = 1;
    };
    struct Range {
        std::int64_t lo, hi;
    };
    dstd::Vector<Key> keys(cols.size());
    std::int64_t cells = 1;
    for (std::size_t k = 0; k < cols.size(); ++k) {
        const Series& c = *cols[k];
        if (c.encoding() != Encoding::Flat || c.null_count() != 0 ||
            !c.handle()->data.block())
            return dstd::nullopt;
        if (c.type() == TypeId::Int64)
            keys[k].i64 = c.data<std::int64_t>();
        else if (c.type() == TypeId::Int32)
            keys[k].i32 = c.data<std::int32_t>();
        else
            return dstd::nullopt;
        const Key& key = keys[k];
        const Range r = parallel_reduce<Range>(
            n, std::int64_t{1} << 16, Range{INT64_MAX, INT64_MIN},
            [&](std::int64_t b, std::int64_t e) {
                Range out{INT64_MAX, INT64_MIN};
                for (std::int64_t i = b; i < e; ++i) {
                    const std::int64_t x = key.i64 ? key.i64[i] : key.i32[i];
                    out.lo = x < out.lo ? x : out.lo;
                    out.hi = x > out.hi ? x : out.hi;
                }
                return out;
            },
            [](const Range& l, const Range& r2) {
                return Range{l.lo < r2.lo ? l.lo : r2.lo,
                             l.hi > r2.hi ? l.hi : r2.hi};
            });
        // hi >= lo, so the unsigned difference is the exact span.
        const std::uint64_t span =
            static_cast<std::uint64_t>(r.hi) - static_cast<std::uint64_t>(r.lo);
        if (span >= static_cast<std::uint64_t>(MAX_CELLS)) return dstd::nullopt;
        keys[k].lo = r.lo;
        keys[k].stride = cells;
        cells *= static_cast<std::int64_t>(span) + 1;
        if (cells > MAX_CELLS) return dstd::nullopt;
    }
    const std::int64_t chunks =
        std::min(MAX_CHUNKS, (n + MIN_CHUNK_ROWS - 1) / MIN_CHUNK_ROWS);
    const std::int64_t per = (n + chunks - 1) / chunks;
    const auto places = static_cast<std::size_t>(chunks * cells);
    // With no room for the table the caller takes the ids of the keys.
    auto made = Scratch<std::int64_t>::try_make(places, INT64_MAX);
    RowVector out;
    if (!made || !out.try_reserve(static_cast<std::size_t>(cells)))
        return dstd::nullopt;
    Scratch<std::int64_t>& first = *made;
    parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
        for (std::int64_t c = c0; c < c1; ++c) {
            std::int64_t* row = first.data() + c * cells;
            const std::int64_t end = std::min(n, (c + 1) * per);
            for (std::int64_t i = c * per; i < end; ++i) {
                std::int64_t code = 0;
                for (const Key& key : keys)
                    code += ((key.i64 ? key.i64[i] : key.i32[i]) - key.lo) *
                            key.stride;
                if (row[code] == INT64_MAX) row[code] = i;
            }
        }
    });
    for (std::int64_t code = 0; code < cells; ++code)
        for (std::int64_t c = 0; c < chunks; ++c)
            if (const std::int64_t at =
                    first[static_cast<std::size_t>(c * cells + code)];
                at != INT64_MAX) {
                out.push_back(at);
                break;
            }
    std::sort(out.begin(), out.end());
    return out;
}

static dstd::Result<RowVector> unique_positions(
    const DataFrame& b, dstd::Span<const dstd::String> subset) {
    const std::int64_t n = b.num_rows();
    dstd::Vector<const Series*> cols;
    if (subset.empty()) {
        for (const Series& c : b.columns) cols.push_back(&c);
    } else {
        for (const dstd::String& s : subset) {
            const dstd::Result<std::int64_t> k = require_index(b, s, "unique");
            if (!k) return k.error();
            for (auto i = static_cast<std::size_t>(*k); i < b.names.size(); ++i)
                if (b.names[i] == s) cols.push_back(&b.columns[i]);
        }
    }
    RowVector idx;
    if (n > 0 && cols.empty()) DFTRACER_UTILS_TRY_VOID(idx.try_push_back(0));
    for (const Series* col : cols)
        if (value_domain(col->type()) == ValueDomain::None)
            return cell_key_error(col->type());
    if (dstd::Optional<RowVector> few = dense_first_rows(cols, n))
        return std::move(*few);
    dstd::Vector<const dftu_series*> handles;
    for (const Series* col : cols) handles.push_back(col->handle());
    // Row numbers past int32 take the column-by-column ids.
    if (n > std::numeric_limits<std::int32_t>::max()) {
        IdVector comb;
        for (std::size_t c = 0; c < cols.size(); ++c) {
            DFTRACER_UTILS_TRY(
                const bool is_each_row,
                add_value_ids_column(*cols[c]->handle(), c, n, comb, idx));
            if (is_each_row) break;
        }
        return idx;
    }
    if (n > 0 && !cols.empty()) {
        IdVector gid;
        std::size_t groups = 0;
        DFTRACER_UTILS_TRY_VOID(key_group_ids(handles, n, gid, groups, &idx));
        if (idx.empty()) {
            DFTRACER_UTILS_TRY(idx, first_rows_of_ids(gid, groups));
        }
    }
    return idx;
}

static dstd::Result<DataFrame> unique_raw(
    const DataFrame& b, dstd::Span<const dstd::String> subset) {
    DFTRACER_UTILS_TRY(const RowVector idx,
                       named("unique", unique_positions(b, subset)));
    return named("unique", take_raw(b, idx));
}

dstd::Result<Series> unique_rows(const DataFrame& b,
                                 dstd::Span<const dstd::String> subset) {
    DFTRACER_UTILS_TRY(const RowVector idx,
                       named("unique", unique_positions(b, subset)));
    return named("unique", try_entry([&] {
                     return dftu_int64_column(
                         static_cast<std::int64_t>(idx.size()),
                         [&](std::int64_t i) {
                             return idx[static_cast<std::size_t>(i)];
                         });
                 }));
}

namespace {

// Parallel stable sort of `order` by `less`: chunks are stable_sort'd in
// parallel, then merged bottom-up (std::merge is itself stable), so the
// overall result matches a single std::stable_sort over the whole range.
// Falls back to one std::stable_sort when no backend is installed or `n` is
// small.
template <class Less>
dstd::Result<void> parallel_stable_sort_indices(dstd::Span<std::int64_t> order,
                                                Less less) {
    const std::int64_t n = static_cast<std::int64_t>(order.size());
    constexpr std::int64_t RUN = 1 << 16;
    if (!parallel_backend_installed() || n <= RUN)
        return dstd::try_stable_sort(order.begin(), order.end(), less);
    const std::int64_t nruns = (n + RUN - 1) / RUN;
    TaskRefusals refused;
    parallel_for(nruns, 1, [&](std::int64_t c0, std::int64_t c1) {
        for (std::int64_t c = c0; c < c1; ++c) {
            const std::int64_t lo = c * RUN;
            const std::int64_t hi = std::min(n, lo + RUN);
            if (refused.is_set() ||
                !refused.granted(dstd::try_stable_sort(
                    order.data() + lo, order.data() + hi, less)))
                return;
        }
    });
    DFTRACER_UTILS_TRY_VOID(refused.result());
    DFTRACER_UTILS_TRY(auto scratch, Scratch<std::int64_t>::try_make(
                                         static_cast<std::size_t>(n)));
    std::int64_t* src = order.data();
    std::int64_t* dst = scratch.data();
    for (std::int64_t width = RUN; width < n; width *= 2) {
        const std::int64_t step = width * 2;
        const std::int64_t npairs = (n + step - 1) / step;
        parallel_for(npairs, 1, [&](std::int64_t p0, std::int64_t p1) {
            for (std::int64_t p = p0; p < p1; ++p) {
                const std::int64_t lo = p * step;
                const std::int64_t mid = std::min(n, lo + width);
                const std::int64_t hi = std::min(n, lo + step);
                std::merge(src + lo, src + mid, src + mid, src + hi, dst + lo,
                           less);
            }
        });
        std::swap(src, dst);
    }
    if (src != order.data()) std::copy(src, src + n, order.data());
    return {};
}

dstd::Result<bool> permutation_order(const Series& c, bool descending,
                                     std::int64_t n,
                                     dstd::Span<std::int64_t> order) {
    if (!c.is_flat() || c.null_count() != 0) return false;
    bool sign = false;
    switch (c.type()) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
            sign = true;
            break;
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            break;
        default:
            return false;
    }
    DFTRACER_UTILS_TRY(BufferView bits, try_make_bitmap(n));
    std::uint8_t* const seen = writable(bits);
    for (std::int64_t i = 0; i < n; ++i) {
        std::uint64_t v;
        if (sign) {
            const std::int64_t x = read_i64(c, i);
            if (x < 0) return false;
            v = static_cast<std::uint64_t>(x);
        } else {
            v = read_u64(c, i);
        }
        if (v >= static_cast<std::uint64_t>(n)) return false;
        const auto bit = static_cast<std::uint8_t>(1u << (v & 7));
        if (seen[v >> 3] & bit) return false;
        seen[v >> 3] |= bit;
    }
    for (std::int64_t i = 0; i < n; ++i) {
        const auto v =
            static_cast<std::int64_t>(sign ? read_i64(c, i) : read_u64(c, i));
        order[static_cast<std::size_t>(descending ? n - 1 - v : v)] = i;
    }
    return true;
}

template <class F>
bool with_int_data(const Series& c, F&& f) {
    if (!c.is_flat()) return false;
    switch (c.type()) {
        case TypeId::Int8:
            return f(c.data<std::int8_t>());
        case TypeId::Int16:
            return f(c.data<std::int16_t>());
        case TypeId::Int32:
            return f(c.data<std::int32_t>());
        case TypeId::Int64:
            return f(c.data<std::int64_t>());
        case TypeId::Uint8:
            return f(c.data<std::uint8_t>());
        case TypeId::Uint16:
            return f(c.data<std::uint16_t>());
        case TypeId::Uint32:
            return f(c.data<std::uint32_t>());
        case TypeId::Uint64:
            return f(c.data<std::uint64_t>());
        default:
            return false;
    }
}

// The ranks of a text sort key, computed once by the caller: `ranks` null
// when none were computed, and `tried` with null `ranks` when the key has too
// many distinct values to rank.
struct KeyRanks {
    const IdVector* ranks = nullptr;
    bool tried = false;
};

// The row order of a multi-key sort of integer keys whose value ranges fit
// together in 64 bits: each key becomes its offset from the end it sorts from
// (a null one step past the end it goes to), the offsets pack first key
// highest, and one stable argsort of the packed codes is the order.
dstd::Result<bool> packed_order(dstd::Span<const Series* const> keys,
                                dstd::Span<const std::uint8_t> desc,
                                dstd::Span<const std::uint8_t> nulls_last,
                                std::int64_t n, RowVector& order,
                                dstd::Span<const KeyRanks> text) {
    if (keys.size() < 2 || n == 0) return false;
    const auto code_bytes = static_cast<std::size_t>(n) * sizeof(std::uint64_t);
    DFTRACER_UTILS_TRY(BufferView codes, try_zeros(code_bytes));
    auto* const cells = reinterpret_cast<std::uint64_t*>(writable(codes));
    unsigned used = 0;
    for (std::size_t k = 0; k < keys.size(); ++k) {
        const Series& c = *keys[k];
        const KeyRanks* ranked =
            k < text.size() && text[k].ranks ? &text[k] : nullptr;
        const bool has_nulls = c.null_count() > 0;
        const bool down = desc[k] != 0;
        const bool null_high = nulls_last[k] != 0;
        // A text key packs its ranks, a null rank being negative.
        auto is_null = [&](std::int64_t i) {
            return ranked ? (*ranked->ranks)[static_cast<std::size_t>(i)] < 0
                          : c.is_null(i);
        };
        auto pack = [&](const auto* p) {
            using T = std::remove_cv_t<std::remove_pointer_t<decltype(p)>>;
            bool any = false;
            T lo{};
            T hi{};
            for (std::int64_t i = 0; i < n; ++i) {
                if (has_nulls && is_null(i)) continue;
                if (!any || p[i] < lo) lo = p[i];
                if (!any || p[i] > hi) hi = p[i];
                any = true;
            }
            const std::uint64_t span =
                static_cast<std::uint64_t>(hi) - static_cast<std::uint64_t>(lo);
            if (has_nulls && span == std::numeric_limits<std::uint64_t>::max())
                return false;
            const std::uint64_t top = span + (has_nulls ? 1 : 0);
            const unsigned width = static_cast<unsigned>(std::bit_width(top));
            if (used + width > 64) return false;
            used += width;
            const std::uint64_t shift_values = has_nulls && !null_high ? 1 : 0;
            const std::uint64_t null_code = null_high ? top : 0;
            for (std::int64_t i = 0; i < n; ++i) {
                std::uint64_t code;
                if (has_nulls && is_null(i)) {
                    code = null_code;
                } else {
                    const auto v = static_cast<std::uint64_t>(p[i]);
                    code = (down ? static_cast<std::uint64_t>(hi) - v
                                 : v - static_cast<std::uint64_t>(lo)) +
                           shift_values;
                }
                std::uint64_t& out = cells[i];
                out = width == 64 ? code : (out << width) | code;
            }
            return true;
        };
        const bool ok =
            ranked ? pack(ranked->ranks->data()) : with_int_data(c, pack);
        if (!ok) return false;
    }
    const Series packed = flat_over(TypeId::Uint64, std::move(codes), n);
    DFTRACER_UTILS_TRY(const Series perm, try_argsort(packed, false));
    const std::int64_t* p = perm.data<std::int64_t>();
    std::copy(p, p + n, order.begin());
    return true;
}

// The row order of a multi-key sort as one stable argsort per key, last key
// first: each pass sorts the key as the previous passes left it, so ties keep
// the order the later keys gave. A pass uses the single-key argsort, which is
// the radix/SIMD kernel for numbers. Integer, Bool and dictionary-ranked text
// keys qualify, floats too (NaN is one value above infinity and -0.0 equals
// +0.0); false means a key does not, and `order` is then unusable.
dstd::Result<bool> radix_order(dstd::Span<const Series* const> keys,
                               dstd::Span<const std::uint8_t> desc,
                               dstd::Span<const std::uint8_t> nulls_last,
                               std::int64_t n, RowVector& order,
                               dstd::Span<const KeyRanks> text) {
    for (std::size_t i = 0; i < keys.size(); ++i)
        if (i < text.size() && text[i].tried && !text[i].ranks) return false;
    DFTRACER_UTILS_TRY(const bool is_packed,
                       packed_order(keys, desc, nulls_last, n, order, text));
    if (is_packed) return true;
    dstd::Vector<Series> passes(keys.size());
    for (std::size_t i = 0; i < keys.size(); ++i) {
        const Series& c = *keys[i];
        if (is_string_column(*c.handle())) {
            IdVector own;
            std::int32_t nranks = 0;
            const bool is_known = i < text.size() && text[i].ranks;
            if (!is_known) {
                DFTRACER_UTILS_TRY(const bool is_ranked,
                                   string_ranks(c.handle(), own, nranks));
                if (!is_ranked) return false;
            }
            const IdVector& ranks = is_known ? *text[i].ranks : own;
            // A descending pass negates the rank, so the extreme that ends
            // last ascending ends first descending.
            const bool high = (nulls_last[i] != 0) != (desc[i] != 0);
            const std::int32_t null_rank =
                high ? std::numeric_limits<std::int32_t>::max()
                     : std::numeric_limits<std::int32_t>::min();
            DFTRACER_UTILS_TRY(
                passes[i], try_entry([&] {
                    return dftu_fixed_column<std::int32_t>(
                        TypeId::Int32, n, [&](std::int64_t row) {
                            const std::int32_t r =
                                ranks[static_cast<std::size_t>(row)];
                            return r < 0 ? null_rank : r;
                        });
                }));
            continue;
        }
        switch (physical_type(c.type())) {
            case TypeId::Bool:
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
                break;
            default:
                return false;
        }
        passes[i] = c.share();
    }
    std::iota(order.begin(), order.end(), std::int64_t{0});
    RowVector next;
    DFTRACER_UTILS_TRY_VOID(next.try_resize(order.size()));
    for (std::size_t i = keys.size(); i-- > 0;) {
        DFTRACER_UTILS_TRY(const Series gathered,
                           try_take(*passes[i].handle(), order));
        DFTRACER_UTILS_TRY(
            const Series perm,
            try_argsort(gathered, desc[i] != 0, nulls_last[i] != 0));
        const std::int64_t* p = perm.data<std::int64_t>();
        for (std::int64_t j = 0; j < n; ++j)
            next[static_cast<std::size_t>(j)] =
                order[static_cast<std::size_t>(p[j])];
        std::swap(order, next);
    }
    return true;
}

}  // namespace

static dstd::Result<DataFrame> sort_by_multi_raw(
    const DataFrame& b, dstd::Span<const dstd::String> names,
    dstd::Span<const std::uint8_t> descending,
    dstd::Span<const std::uint8_t> nulls_last) {
    if (descending.size() > 1 && descending.size() != names.size())
        return invalid_argument<
            "sort_by_multi: descending must be empty, have size 1 or match "
            "names.size()">();
    if (nulls_last.size() > 1 && nulls_last.size() != names.size())
        return invalid_argument<
            "sort_by_multi: nulls_last must be empty, have size 1 or match "
            "names.size()">();
    dstd::Vector<const Series*> keys;
    keys.reserve(names.size());
    for (const auto& name : names) {
        auto k = require_index(b, name, "sort_by_multi");
        if (!k) return k.error();
        keys.push_back(&b.columns[static_cast<std::size_t>(*k)]);
    }
    if (auto known = common::configure_memory_from_env(); !known)
        return known.error();
    if (const auto budget = sort_spill_budget(b, names.size()))
        if (std::all_of(keys.begin(), keys.end(), [](const Series* k) {
                return is_orderable_type(k->type());
            }))
            return spill_sort(
                b, keys,
                dstd::Vector<bool>(descending.begin(), descending.end()),
                dstd::Vector<bool>(nulls_last.begin(), nulls_last.end()),
                budget);
    return sort_in_memory(b, std::move(keys), descending, nulls_last, nullptr,
                          "sort");
}

dstd::Result<DataFrame> sort_in_memory(
    const DataFrame& b, dstd::Vector<const Series*> keys,
    dstd::Span<const std::uint8_t> descending,
    dstd::Span<const std::uint8_t> nulls_last, RowVector* rows,
    dstd::StringView who) {
    const auto name = [&](std::size_t i) {
        return b.names[static_cast<std::size_t>(keys[i] - b.columns.data())]
            .view();
    };
    for (std::size_t i = 0; i < keys.size(); ++i)
        if (!is_orderable_type(keys[i]->type()))
            return invalid_argument<
                "sort_by_multi: column '{}' has type '{}' with no per-row "
                "order">(name(i), type_name(keys[i]->type()));
    // An empty span is every key ascending, nulls last; one flag broadcasts.
    const auto desc_of = [&](std::size_t i) {
        return descending.empty()       ? false
               : descending.size() == 1 ? descending[0] != 0
                                        : descending[i] != 0;
    };
    const auto last_of = [&](std::size_t i) {
        return nulls_last.empty()       ? true
               : nulls_last.size() == 1 ? nulls_last[0] != 0
                                        : nulls_last[i] != 0;
    };
    dstd::Vector<Series> joined;
    joined.reserve(keys.size());
    for (std::size_t i = 0; i < keys.size(); ++i) {
        const Series& key = *keys[i];
        if (key.encoding() == Encoding::Chunked) {
            DFTRACER_UTILS_TRY(Series one, named(who, join_chunks(key)));
            joined.push_back(std::move(one));
            keys[i] = &joined.back();
        } else if (key.encoding() != Encoding::Flat &&
                   !is_string_column(*key.handle())) {
            // The row compare below reads a number key's data pointer.
            DFTRACER_UTILS_TRY(Series flat,
                               named(who, try_materialize(*key.handle())));
            if (!flat.valid())
                return invalid_argument<
                    "sort_by_multi: cannot read key column '{}'">(name(i));
            joined.push_back(std::move(flat));
            keys[i] = &joined.back();
        }
    }
    const std::int64_t n = b.num_rows();
    RowVector order;
    DFTRACER_UTILS_TRY_VOID(
        named(who, order.try_resize(static_cast<std::size_t>(n))));
    const auto give = [&] {
        dstd::Result<DataFrame> sorted = named(who, take_raw(b, order));
        if (rows) *rows = std::move(order);
        return sorted;
    };
    if (keys.size() == 1) {
        DFTRACER_UTILS_TRY(
            const bool is_placed,
            named(who, permutation_order(*keys[0], desc_of(0), n, order)));
        if (is_placed) return give();
    }
    struct KeyRead {
        const dftu_series* h;
        bool desc;
        bool nulls_last;
        bool text;
        IdVector ranks;
        std::int32_t nranks = 0;
    };
    dstd::Vector<KeyRead> reads(keys.size());
    for (std::size_t i = 0; i < keys.size(); ++i) {
        KeyRead& kr = reads[i];
        kr.h = keys[i]->handle();
        kr.desc = desc_of(i);
        kr.nulls_last = last_of(i);
        kr.text = is_string_column(*kr.h);
        if (kr.text)
            DFTRACER_UTILS_TRY_VOID(
                named(who, string_ranks(kr.h, kr.ranks, kr.nranks)));
    }
    if (reads.size() == 1 && !reads[0].ranks.empty()) {
        DFTRACER_UTILS_TRY_VOID(named(
            who, counting_order(reads[0].ranks, reads[0].nranks, reads[0].desc,
                                order.data(), reads[0].nulls_last)));
        return give();
    }
    {
        dstd::Vector<std::uint8_t> desc(keys.size());
        dstd::Vector<std::uint8_t> last(keys.size());
        for (std::size_t i = 0; i < keys.size(); ++i) {
            desc[i] = reads[i].desc ? 1 : 0;
            last[i] = reads[i].nulls_last ? 1 : 0;
        }
        dstd::Vector<KeyRanks> text(keys.size());
        for (std::size_t i = 0; i < keys.size(); ++i) {
            text[i].tried = reads[i].text;
            if (!reads[i].ranks.empty()) text[i].ranks = &reads[i].ranks;
        }
        DFTRACER_UTILS_TRY(
            const bool is_ordered,
            named(who, radix_order(keys, desc, last, n, order, text)));
        if (is_ordered) return give();
    }
    for (std::int64_t i = 0; i < n; ++i) order[static_cast<std::size_t>(i)] = i;
    const auto is_before = [&](std::int64_t a, std::int64_t bb) {
        for (std::size_t i = 0; i < keys.size(); ++i) {
            const KeyRead& kr = reads[i];
            int r;
            if (!kr.ranks.empty()) {
                const std::int32_t ra = kr.ranks[static_cast<std::size_t>(a)];
                const std::int32_t rb = kr.ranks[static_cast<std::size_t>(bb)];
                if (ra < 0 || rb < 0) {
                    if (ra < 0 && rb < 0) continue;
                    return kr.nulls_last ? rb < 0 : ra < 0;
                }
                r = ra < rb ? -1 : (ra > rb ? 1 : 0);
            } else if (kr.text) {
                dstd::StringView x, y;
                const bool va = str_at(kr.h, a, x);
                const bool vb = str_at(kr.h, bb, y);
                if (!va || !vb) {
                    if (!va && !vb) continue;
                    return kr.nulls_last ? va : vb;
                }
                const int c = x.compare(y);
                r = c < 0 ? -1 : (c > 0 ? 1 : 0);
            } else {
                const Series* c = keys[i];
                const bool na = c->is_null(a);
                const bool nb = c->is_null(bb);
                if (na || nb) {
                    if (na && nb) continue;
                    return kr.nulls_last ? !na : na;
                }
                r = compare_rows(*c, a, bb);
            }
            if (kr.desc) r = -r;
            if (r != 0) return r < 0;
        }
        return false;
    };
    DFTRACER_UTILS_TRY_VOID(
        named(who, parallel_stable_sort_indices(order, is_before)));
    return give();
}

dstd::Result<DataFrame> sort_by_multi(const DataFrame& b,
                                      dstd::Span<const dstd::String> names,
                                      bool descending, bool nulls_last) {
    const std::uint8_t desc = descending ? 1 : 0;
    const std::uint8_t last = nulls_last ? 1 : 0;
    return sort_by_multi(b, names, dstd::Span<const std::uint8_t>(&desc, 1),
                         dstd::Span<const std::uint8_t>(&last, 1));
}

static dstd::Result<DataFrame> tail_raw(const DataFrame& b, std::int64_t n) {
    const std::int64_t len = b.num_rows();
    n = std::clamp<std::int64_t>(n, 0, len);
    return slice_raw(b, len - n, n);
}

static dstd::Result<DataFrame> reverse_raw(const DataFrame& b) {
    DFTRACER_UTILS_TRY(const auto rows, reversed_rows(b.num_rows()));
    return take_raw(b, rows);
}

static dstd::Result<DataFrame> sample_raw(const DataFrame& b, std::int64_t n,
                                          std::uint64_t seed) {
    DFTRACER_UTILS_TRY(const auto rows, sampled_rows(b.num_rows(), n, seed));
    return take_raw(b, rows);
}

static dstd::Result<DataFrame> with_row_index_raw(const DataFrame& b,
                                                  dstd::StringView name) {
    DFTRACER_UTILS_TRY(Series ids, row_numbers(0, b.num_rows()));
    DataFrame out;
    out.names.reserve(b.names.size() + 1);
    out.columns.reserve(b.columns.size() + 1);
    out.names.push_back(dstd::SharedString{name});
    out.columns.push_back(std::move(ids));
    for (std::size_t i = 0; i < b.columns.size(); ++i) {
        out.names.push_back(b.names[i]);
        out.columns.push_back(b.columns[i].share());
    }
    return out;
}

static DataFrame describe_raw(const DataFrame& b) {
    const dstd::Vector<dstd::String> stat_names = {
        "count", "null_count", "mean", "std", "min", "max"};
    DataFrame out;
    out.names.push_back(dstd::SharedString{"statistic"});
    out.columns.push_back(Series::strings(stat_names));
    const std::int64_t n = b.num_rows();
    for (std::size_t i = 0; i < b.columns.size(); ++i) {
        const Series& c = b.columns[i];
        if (!is_numeric(c.type())) continue;
        const FieldStat fs = field_stat_reduce(c);
        double vals[6];
        vals[0] = static_cast<double>(fs.n);
        vals[1] = static_cast<double>(n - static_cast<std::int64_t>(fs.n));
        vals[2] = fs.mean();
        vals[3] = fs.stddev();
        vals[4] = fs.n ? fs.min : 0.0;
        vals[5] = fs.n ? fs.max : 0.0;
        out.names.push_back(b.names[i]);
        out.columns.push_back(Series::flat_f64(vals, 6));
    }
    return out;
}

static DataFrame null_count_raw(const DataFrame& b) {
    DataFrame out;
    out.names = b.names;
    out.columns.reserve(b.columns.size());
    for (const Series& c : b.columns) {
        std::int64_t nc = c.null_count();
        out.columns.push_back(Series::flat_i64(&nc, 1));
    }
    return out;
}

// The per-column reductions a whole-frame broadcast makes sense for: one
// value column, no `by`, no `param`. Anything else (corr, pct, topk, ...) is
// a group_by with no key and an explicit spec: reduce(b, aggs).
bool reduce_broadcasts(Agg agg) noexcept {
    switch (agg) {
        case Agg::Sum:
        case Agg::Min:
        case Agg::Max:
        case Agg::CountValid:
        case Agg::Mean:
        case Agg::Var:
        case Agg::Std:
        case Agg::Skew:
        case Agg::Kurt:
        case Agg::SkewUnbiased:
        case Agg::KurtUnbiased:
        case Agg::SumSq:
        case Agg::First:
        case Agg::Last:
        case Agg::BitOr:
        case Agg::Prod:
        case Agg::ArgMaxPos:
        case Agg::ArgMinPos:
            return true;
        case Agg::Count:
        case Agg::Pct:
        case Agg::Quantile:
        case Agg::SketchQuantile:
        case Agg::Hist:
        case Agg::ArgMax:
        case Agg::SetUnion:
        case Agg::Busy:
        case Agg::Concurrency:
        case Agg::Utilization:
        case Agg::Active:
        case Agg::ArgMin:
        case Agg::Distinct:
        case Agg::ListSorted:
        case Agg::TopK:
        case Agg::BottomK:
        case Agg::ApproxTopK:
        case Agg::Sample:
        case Agg::Corr:
        case Agg::CovarPop:
        case Agg::CovarSamp:
        case Agg::RegrSlope:
        case Agg::RegrIntercept:
        case Agg::RegrR2:
        case Agg::BitwiseAnd:
        case Agg::BitwiseOr:
        case Agg::BitwiseXor:
        case Agg::Udaf:
            return false;
    }
    return false;
}

namespace {
// The temporal columns a reduction keeps in their own type (agg_output_type):
// min and max of any of them, the sum of a Duration, the mean of a Timestamp
// or a Duration.
bool reduces_temporal(Agg agg, TypeId t) noexcept {
    const bool instant = is_temporal_type(t);
    switch (agg) {
        case Agg::Min:
        case Agg::Max:
            return instant;
        case Agg::Sum:
            return t == TypeId::Duration;
        case Agg::Mean:
            return t == TypeId::Timestamp || t == TypeId::Duration;
        default:
            return false;
    }
}

template <class Name>
dstd::Result<dstd::Vector<GroupAgg>> reduce_specs_of(
    dstd::Span<const Name> names, dstd::Span<const TypeId> types, Agg agg,
    dstd::Span<const dstd::String> keys) {
    if (!reduce_broadcasts(agg))
        return invalid_argument<
            "reduce: '{}' takes a second column or a parameter; give it as a "
            "spec">(to_string(agg));
    const bool any_type =
        agg == Agg::CountValid || agg == Agg::First || agg == Agg::Last;
    dstd::Vector<GroupAgg> out;
    for (std::size_t i = 0; i < names.size(); ++i) {
        const dstd::String name{dstd::StringView{names[i]}};
        if (std::find(keys.begin(), keys.end(), name) != keys.end()) continue;
        if (any_type || types[i] == TypeId::Unknown ||
            is_numeric_dispatchable(types[i]) ||
            reduces_temporal(agg, types[i]))
            out.push_back(GroupAgg{agg, name, name});
    }
    return out;
}
}  // namespace

dstd::Result<dstd::Vector<GroupAgg>> reduce_specs(
    dstd::Span<const dstd::String> names, dstd::Span<const TypeId> types,
    Agg agg, dstd::Span<const dstd::String> keys) {
    return reduce_specs_of<dstd::String>(names, types, agg, keys);
}

dstd::Result<dstd::Vector<GroupAgg>> reduce_specs(
    dstd::Span<const dstd::SharedString> names, dstd::Span<const TypeId> types,
    Agg agg, dstd::Span<const dstd::String> keys) {
    return reduce_specs_of<dstd::SharedString>(names, types, agg, keys);
}

static dstd::Result<DataFrame> reduce_raw(const DataFrame& b,
                                          dstd::Span<const GroupAgg> aggs) {
    return group_by(b, dstd::Vector<dstd::String>{}, aggs);
}

dstd::Result<dstd::Vector<GroupAgg>> reduce_specs(
    const DataFrame& b, Agg agg, dstd::Span<const dstd::String> keys) {
    dstd::Vector<TypeId> types;
    types.reserve(b.columns.size());
    for (const Series& c : b.columns) types.push_back(c.type());
    return reduce_specs(b.names, types, agg, keys);
}

dstd::Result<DataFrame> reduce(const DataFrame& b, Agg agg) {
    const dstd::Result<dstd::Vector<GroupAgg>> specs = reduce_specs(b, agg, {});
    if (!specs) return specs.error();
    return reduce(b, *specs);
}

dstd::Result<Series> is_duplicated(const DataFrame& b) {
    return named(row_mask_name(false), row_mask(b, false));
}
dstd::Result<Series> is_unique(const DataFrame& b) {
    return named(row_mask_name(true), row_mask(b, true));
}

static dstd::Result<DataFrame> value_counts_raw(const Series& v) {
    if (!is_orderable_type(v.type()))
        return invalid_argument<
            "value_counts: type '{}' has no per-row value to count">(
            type_name(v.type()));
    ValueIds ids;
    DFTRACER_UTILS_TRY_VOID(need_value_ids(*v.handle(), ids));
    RowVector& first_index = ids.first;
    DFTRACER_UTILS_TRY(auto counts,
                       Scratch<std::int64_t>::try_make(first_index.size(), 0));
    for (std::int32_t id : ids.ids) ++counts[static_cast<std::size_t>(id)];
    // The null is no value: the ones after it move up.
    std::size_t distinct = 0;
    for (std::size_t id = 0; id < counts.size(); ++id)
        if (static_cast<std::int32_t>(id) != ids.null_id) {
            first_index[distinct] = first_index[id];
            counts[distinct++] = counts[id];
        }
    // Most frequent first, ties by first appearance: a stable counting sort
    // of the distinct values by count, descending. The counts from `top` up
    // share one bucket, so the buckets follow the distinct values, not the
    // rows.
    const dstd::Span<const std::int64_t> kept(counts.data(), distinct);
    std::int64_t most = 0;
    for (std::int64_t c : kept) most = c > most ? c : most;
    const std::int64_t top =
        std::min(most, 4 * static_cast<std::int64_t>(distinct));
    DFTRACER_UTILS_TRY(auto start, Scratch<std::int64_t>::try_make(
                                       static_cast<std::size_t>(top) + 2, 0));
    for (std::int64_t c : kept)
        ++start[static_cast<std::size_t>(top - std::min(c, top)) + 1];
    for (std::size_t c = 1; c < start.size(); ++c) start[c] += start[c - 1];
    RowVector ordered_first;
    DFTRACER_UTILS_TRY_VOID(ordered_first.try_resize(distinct));
    DFTRACER_UTILS_TRY(BufferView count_values,
                       try_make_buffer(distinct * sizeof(std::int64_t)));
    auto* const ordered_counts =
        reinterpret_cast<std::int64_t*>(writable(count_values));
    for (std::size_t j = 0; j < distinct; ++j) {
        const auto at = static_cast<std::size_t>(
            start[static_cast<std::size_t>(top - std::min(counts[j], top))]++);
        ordered_first[at] = first_index[j];
        ordered_counts[at] = counts[j];
    }
    if (most > top) {
        // start[0] is now the end of the shared bucket, which holds at most
        // rows / top values.
        struct Counted {
            std::int64_t first, second;
        };
        DFTRACER_UTILS_TRY(auto head, Scratch<Counted>::try_make(
                                          static_cast<std::size_t>(start[0])));
        for (std::size_t j = 0; j < head.size(); ++j)
            head[j] = {ordered_counts[j], ordered_first[j]};
        // The first row breaks a tie, so no sort that needs a buffer.
        dstd::sort(head.data(), head.data() + head.size(),
                   [](const Counted& a, const Counted& b) {
                       return a.first != b.first ? a.first > b.first
                                                 : a.second < b.second;
                   });
        for (std::size_t j = 0; j < head.size(); ++j) {
            ordered_counts[j] = head[j].first;
            ordered_first[j] = head[j].second;
        }
    }
    DataFrame df;
    df.names.push_back(dstd::SharedString{"value"});
    df.names.push_back(dstd::SharedString{"count"});
    DFTRACER_UTILS_TRY(Series values,
                       try_take_flat(*v.handle(), ordered_first));
    df.columns.push_back(std::move(values));
    df.columns.push_back(flat_over(TypeId::Int64, std::move(count_values),
                                   static_cast<std::int64_t>(distinct)));
    return df;
}

dstd::Result<DataFrame> value_counts(const Series& v) {
    return named("value_counts", value_counts_raw(v));
}

namespace {

// The most the rows of `columns` take made FLAT.
std::size_t flat_total(dstd::Span<const Series> columns) {
    std::size_t bytes = 0;
    for (const Series& c : columns)
        bytes = dstd::bits::add_sat(bytes, spill::flat_bytes(c));
    return bytes;
}

bool is_float_type(TypeId t) {
    return t == TypeId::Float32 || t == TypeId::Float64;
}

}  // namespace

static dstd::Result<DataFrame> unpivot_raw(
    const DataFrame& b, dstd::Span<const dstd::String> id_vars,
    dstd::Span<const dstd::String> value_vars, std::uint64_t budget) {
    if (value_vars.empty())
        return invalid_argument<"unpivot: value_vars must be non-empty">();

    for (const dstd::String& name : id_vars) {
        const dstd::Result<std::int64_t> i = require_index(b, name, "unpivot");
        if (!i) return i.error();
    }
    dstd::Vector<std::int64_t> val_idx;
    val_idx.reserve(value_vars.size());
    for (const dstd::String& name : value_vars) {
        const dstd::Result<std::int64_t> i = require_index(b, name, "unpivot");
        if (!i) return i.error();
        val_idx.push_back(*i);
    }

    dstd::Vector<Series> cells;
    for (const std::int64_t at : val_idx)
        cells.push_back(b.columns[static_cast<std::size_t>(at)].share());
    // A column of nulls takes the type of the others.
    const auto typed = std::ranges::find_if_not(cells, is_as_nulls);
    DFTRACER_UTILS_TRY(
        const Series like,
        try_null_column_like(typed == cells.end() ? cells.front() : *typed, 0));
    bool all_same = true, any_float = false, all_numeric = true;
    for (Series& c : cells) {
        if (is_as_nulls(c) && c.type() != like.type()) {
            DFTRACER_UTILS_TRY(c, try_null_column_like(like, c.length()));
        }
        all_same = all_same && c.type() == like.type();
        any_float = any_float || is_float_type(c.type());
        all_numeric = all_numeric && is_numeric(c.type());
    }
    TypeId common = like.type();
    if (!all_same && all_numeric && any_float) {
        common = TypeId::Float64;
    } else if (!all_same && all_numeric) {
        for (Series& c : cells)
            if (c.type() != TypeId::Uint64) {
                DFTRACER_UTILS_TRY(c, try_cast(c, TypeId::Int64));
            }
        common = meet_number_types(lazy_internal::column_ptrs(cells));
    } else if (!all_same) {
        return invalid_argument<
            "unpivot: value_vars must share a type or all be numeric">();
    }

    const std::int64_t n = b.num_rows();
    dstd::Result<DataFrame> selected = select(b, id_vars);
    if (!selected) return selected.error();
    const DataFrame id_df = std::move(*selected);
    // The rows [from, from + rows) of value column `j`.
    auto block = [&](std::size_t j, std::int64_t from,
                     std::int64_t rows) -> dstd::Result<DataFrame> {
        const dstd::StringView name = value_vars[j];
        DFTRACER_UTILS_TRY(
            TextWriter names,
            TextWriter::try_make(
                TypeId::String, static_cast<std::size_t>(rows),
                dstd::bits::mul_sat(static_cast<std::size_t>(rows),
                                    name.size())));
        for (std::int64_t i = 0; i < rows; ++i) {
            names.append(name);
            names.end_row();
        }
        DFTRACER_UTILS_TRY(const DataFrame ids,
                           try_slice({}, id_df, from, rows));
        dstd::Result<DataFrame> with_variable =
            with_column(ids, "variable", std::move(names).finish());
        if (!with_variable) return with_variable.error();
        // The slice of a frame also cuts a nested or a constant column.
        DataFrame one;
        one.names.emplace_back("value");
        one.columns.push_back(cells[j].share());
        DFTRACER_UTILS_TRY(const DataFrame part,
                           try_slice({}, one, from, rows));
        DFTRACER_UTILS_TRY(Series values,
                           try_materialize(*part.columns.front().handle()));
        DFTRACER_UTILS_TRY(values, try_cast(values, common));
        return with_column(*with_variable, "value", values);
    };

    const auto found_budget = lazy_internal::eager_budget(budget);
    if (!found_budget) return found_budget.error();
    budget = *found_budget;
    dstd::Vector<std::size_t> sizes;
    std::size_t bytes = 0;
    if (budget != memory::NO_SPILL_BUDGET && n > 0) {
        const auto rows = static_cast<std::size_t>(n);
        const std::size_t ids = flat_total(id_df.columns);
        for (std::size_t j = 0; j < value_vars.size(); ++j) {
            const Series& src = cells[j];
            const std::size_t made =
                src.type() == common
                    ? spill::flat_bytes(src)
                    : dstd::bits::mul_sat(rows, byte_width(common).value_or(0));
            const std::size_t names = dstd::bits::mul_sat(
                rows, value_vars[j].size() + sizeof(std::int32_t));
            sizes.push_back(
                dstd::bits::add_sat(ids, dstd::bits::add_sat(made, names)));
            bytes = dstd::bits::add_sat(bytes, sizes.back());
        }
    }
    if (bytes > budget) {
        const std::uint64_t share = lazy_internal::output_share(budget);
        exec::PartHolder parts(budget);
        for (std::size_t j = 0; j < value_vars.size(); ++j) {
            // The columns whose rows differ in size.
            dstd::Vector<Series> uneven;
            const auto add_uneven = [&](const Series& c) {
                if (!byte_width(c.type(), c.handle()->fixed_size()))
                    uneven.push_back(c.share());
            };
            for (const Series& c : id_df.columns) add_uneven(c);
            add_uneven(cells[j]);
            const std::int64_t most = lazy_internal::rows_within(
                share, sizes[j] / static_cast<std::size_t>(n), n);
            auto added = exec::add_slices(
                parts, n, most, {},
                [&](std::int64_t from, std::int64_t rows)
                    -> dstd::Result<dstd::Optional<DataFrame>> {
                    if (rows > 1 && !uneven.empty()) {
                        DFTRACER_UTILS_TRY(const auto at,
                                           run_of_rows(from, rows));
                        // Twice the share, as short text counts more here than
                        // in the mean.
                        if (gathered_bytes(uneven, at) / 2 > share)
                            return dstd::Optional<DataFrame>{};
                    }
                    auto one = block(j, from, rows);
                    if (!one) return one.error();
                    return dstd::Optional<DataFrame>(std::move(*one));
                });
            if (!added) return added.error();
        }
        return exec::join_held(std::move(parts), {});
    }

    dstd::Vector<DataFrame> blocks;
    blocks.reserve(value_vars.size());
    for (std::size_t j = 0; j < value_vars.size(); ++j) {
        auto one = block(j, 0, n);
        if (!one) return one.error();
        blocks.push_back(std::move(*one));
    }
    dstd::Vector<const DataFrame*> parts;
    parts.reserve(blocks.size());
    for (const DataFrame& blk : blocks) parts.push_back(&blk);
    return concat(parts);
}

namespace {

dstd::Result<DataFrame> explode_impl(const DataFrame& b,
                                     dstd::StringView column, bool keep_empty,
                                     bool flatten_struct, dstd::StringView who,
                                     std::uint64_t budget,
                                     dstd::Optional<ListPart> part) {
    std::int64_t ci = index_of(b, column);
    if (ci < 0) return not_found<"{}: no column named {}">(who, column);
    const Series& lists = b.columns[static_cast<std::size_t>(ci)];
    if (lists.type() != TypeId::List && lists.type() != TypeId::LargeList)
        return invalid_argument<"{}: {} is not a List column">(who, column);
    // The output rows that read row rep_idx[i] of the other columns and value
    // child_idx[i] of `child`.
    const auto gathered =
        [&](const Series& child, dstd::Span<const std::int64_t> rep_idx,
            dstd::Span<std::int64_t> child_idx) -> dstd::Result<DataFrame> {
        const bool flatten = flatten_struct && child.type() == TypeId::Struct;
        // A null struct has no fields, whatever its columns hold under it.
        if (flatten && child.null_count() > 0)
            for (std::int64_t& at : child_idx)
                if (at >= 0 && child.is_null(at)) at = -1;
        DataFrame out;
        out.names.reserve(b.names.size());
        out.columns.reserve(b.columns.size());
        for (std::size_t k = 0; k < b.columns.size(); ++k) {
            if (static_cast<std::int64_t>(k) != ci) {
                out.names.push_back(b.names[k]);
                DFTRACER_UTILS_TRY(Series repeated,
                                   try_take(*b.columns[k].handle(), rep_idx));
                out.columns.push_back(std::move(repeated));
            } else if (flatten) {
                // The structs first: an encoded child is made FLAT to read a
                // field.
                DFTRACER_UTILS_TRY(const Series picked,
                                   try_take_flat(*child.handle(), child_idx));
                const std::int64_t nf = picked.num_children();
                for (std::int64_t f = 0; f < nf; ++f) {
                    dstd::String name = picked.field_name(f);
                    // A column name is read back as a C string, which ends at a
                    // NUL.
                    if (std::memchr(name.data(), 0, name.size()) != nullptr)
                        return invalid_argument<
                            "{}: a field of {} holds a NUL byte in its name, "
                            "which a column name cannot hold">(who, column);
                    out.names.emplace_back(std::move(name));
                    out.columns.push_back(picked.child(f));
                }
            } else {
                out.names.push_back(b.names[k]);
                DFTRACER_UTILS_TRY(Series values,
                                   try_take(*child.handle(), child_idx));
                out.columns.push_back(std::move(values));
            }
        }
        return out;
    };

    if (part) {
        const ListCell cell = list_cell(*lists.handle(), part->row);
        // A null row of an encoded list has no child, which leaves the type.
        const Series child{new dftu_series(
            cell.child ? *cell.child : *type_source(lists.handle())->child())};
        const bool is_empty = cell.values.lo == cell.values.hi;
        // An empty list that is kept reads no value: row -1.
        DFTRACER_UTILS_TRY(auto child_idx,
                           is_empty ? run_of_rows(-1, keep_empty ? 1 : 0)
                                    : run_of_rows(cell.values.lo + part->first,
                                                  part->last - part->first));
        RowVector rep_idx;
        DFTRACER_UTILS_TRY_VOID(
            rep_idx.try_assign(child_idx.size(), part->row));
        return gathered(child, rep_idx, child_idx);
    }

    DFTRACER_UTILS_TRY(Series lst, try_materialize(*lists.handle()));
    if (lst.type() == TypeId::LargeList) {
        DFTRACER_UTILS_TRY(lst, try_entry(narrow_large_list, lst.handle()));
        if (!lst.valid())
            return invalid_argument<"{}: {} has more than 2^31 list items">(
                who, column);
    }
    const std::int64_t n = lst.length();
    const std::int32_t* offs = lst.offsets();
    Series child = lst.child(0);
    const bool has_nulls = lst.null_count() > 0;

    dstd::Vector<Series> others;
    for (std::size_t k = 0; k < b.columns.size(); ++k)
        if (static_cast<std::int64_t>(k) != ci)
            others.push_back(b.columns[k].share());

    // The output rows of input row `i`. A null list may still span child items,
    // which are not its values.
    const auto made_by = [&](std::int64_t i) -> std::size_t {
        const std::int32_t items =
            has_nulls && lst.is_null(i) ? 0 : offs[i + 1] - offs[i];
        return static_cast<std::size_t>(items > 0 ? items : keep_empty);
    };
    // The row of each input that an output row reads.
    constexpr std::size_t PLACE_BYTES = 2 * sizeof(std::int64_t);
    // The output of the input rows [from, from + rows), or nothing when more
    // than one of them takes more than `share` bytes.
    auto piece =
        [&](std::int64_t from, std::int64_t rows,
            std::uint64_t share) -> dstd::Result<dstd::Optional<DataFrame>> {
        std::size_t made = 0;
        for (std::int64_t i = from; i < from + rows; ++i) made += made_by(i);
        const bool cuts = share != memory::NO_SPILL_BUDGET && rows > 1;
        if (cuts && made * PLACE_BYTES > share)
            return dstd::Optional<DataFrame>{};
        RowVector rep_idx;
        RowVector child_idx;
        DFTRACER_UTILS_TRY_VOID(rep_idx.try_resize(made));
        DFTRACER_UTILS_TRY_VOID(child_idx.try_resize(made));
        std::size_t at = 0;
        for (std::int64_t i = from; i < from + rows; ++i) {
            std::int32_t s = offs[i];
            std::int32_t e = offs[i + 1];
            if (e == s || (has_nulls && lst.is_null(i))) {
                if (!keep_empty) continue;
                rep_idx[at] = i;
                child_idx[at++] = -1;
            } else {
                for (std::int32_t j = s; j < e; ++j) {
                    rep_idx[at] = i;
                    child_idx[at++] = j;
                }
            }
        }
        if (cuts && gathered_bytes(others, rep_idx) +
                            gathered_bytes(dstd::Span<const Series>(&child, 1),
                                           child_idx) >
                        share)
            return dstd::Optional<DataFrame>{};
        auto out = gathered(child, rep_idx, child_idx);
        if (!out) return out.error();
        return dstd::Optional<DataFrame>(std::move(*out));
    };

    const auto found_budget = lazy_internal::eager_budget(budget);
    if (!found_budget) return found_budget.error();
    budget = *found_budget;
    if (budget != memory::NO_SPILL_BUDGET && n > 0) {
        std::size_t longest = 1;
        std::size_t made = 0;
        for (std::int64_t i = 0; i < n; ++i) {
            const std::size_t one = made_by(i);
            longest = std::max(longest, one);
            made += one;
        }
        const std::size_t each = flat_total(others);
        using dstd::bits::add_sat;
        using dstd::bits::mul_sat;
        const std::size_t items =
            add_sat(flat_total(dstd::Span<const Series>(&child, 1)),
                    mul_sat(made, PLACE_BYTES));
        if (add_sat(mul_sat(each, longest), items) > budget) {
            const auto rows = static_cast<std::size_t>(n);
            const std::uint64_t share = lazy_internal::output_share(budget);
            exec::PartHolder parts(budget);
            auto added = exec::add_slices(
                parts, n,
                lazy_internal::rows_within(
                    share,
                    add_sat(mul_sat(each / rows, made / rows + 1),
                            items / rows),
                    n),
                {}, [&](std::int64_t from, std::int64_t count) {
                    return piece(from, count, share);
                });
            if (!added) return added.error();
            return exec::join_held(std::move(parts), {});
        }
    }
    auto whole = piece(0, n, memory::NO_SPILL_BUDGET);
    if (!whole) return whole.error();
    return std::move(**whole);
}

}  // namespace

static dstd::Result<DataFrame> explode_raw(const DataFrame& b,
                                           dstd::StringView column,
                                           std::uint64_t budget,
                                           dstd::Optional<ListPart> part) {
    return explode_impl(b, column, true, false, "explode", budget, part);
}

static dstd::Result<DataFrame> unnest_raw(const DataFrame& b,
                                          dstd::StringView column,
                                          bool keep_empty, std::uint64_t budget,
                                          dstd::Optional<ListPart> part) {
    return explode_impl(b, column, keep_empty, true, "unnest", budget, part);
}

// The distinct values of `values`, a FLAT column, ascending and with no null.
// `places` gets the place of each row's value in them, or -1 for a null.
static dstd::Result<Series> numbered_values(const Series& values,
                                            IdVector& places) {
    ValueIds found;
    DFTRACER_UTILS_TRY_VOID(need_value_ids(*values.handle(), found));
    // The rows that give the values, and the id of each: a null is no value.
    RowVector& firsts = found.first;
    const std::size_t ids = firsts.size();
    std::size_t distinct = 0;
    for (std::size_t id = 0; id < ids; ++id)
        if (static_cast<std::int32_t>(id) != found.null_id)
            firsts[distinct++] = firsts[id];
    firsts.resize(distinct);
    DFTRACER_UTILS_TRY(const Series present,
                       try_take_flat(*values.handle(), firsts));
    DFTRACER_UTILS_TRY(const Series order, try_argsort(present, false));
    const dstd::Span<const std::int64_t> sorted(order.data<std::int64_t>(),
                                                distinct);
    DFTRACER_UTILS_TRY(auto place_of, Scratch<std::int32_t>::try_make(ids, -1));
    for (std::size_t p = 0; p < distinct; ++p) {
        const auto at = static_cast<std::size_t>(sorted[p]);
        const bool is_past_null =
            found.null_id >= 0 && sorted[p] >= found.null_id;
        place_of[at + (is_past_null ? 1 : 0)] = static_cast<std::int32_t>(p);
    }
    places = std::move(found.ids);
    for (std::int32_t& id : places) id = place_of[static_cast<std::size_t>(id)];
    return try_take_flat(*present.handle(), sorted);
}

static dstd::Result<DataFrame> to_dummies_raw(const DataFrame& b,
                                              dstd::StringView column) {
    const dstd::Result<std::int64_t> col =
        require_index(b, column, "to_dummies");
    if (!col) return col.error();
    const std::int64_t ci = *col;
    const std::int64_t n = b.num_rows();
    // Distinct non-null values, ascending, for a deterministic column order.
    IdVector places;
    DFTRACER_UTILS_TRY(
        const Series mat,
        try_materialize(*b.columns[static_cast<std::size_t>(ci)].handle()));
    if (!is_orderable_type(mat.type()))
        return invalid_argument<
            "to_dummies: column '{}' has type '{}' with no per-row value to "
            "key on">(column, type_name(mat.type()));
    DFTRACER_UTILS_TRY(const Series uniq, numbered_values(mat, places));
    const std::int64_t d = uniq.length();

    // The rows of each value, one value after the other: those of value `u` are
    // [starts[u], starts[u + 1]) once each row is in its place.
    DFTRACER_UTILS_TRY(auto starts, Scratch<std::int64_t>::try_make(
                                        static_cast<std::size_t>(d) + 2, 0));
    for (const std::int32_t at : places)
        if (at >= 0) ++starts[static_cast<std::size_t>(at) + 2];
    std::partial_sum(starts.data(), starts.data() + starts.size(),
                     starts.data());
    DFTRACER_UTILS_TRY(auto rows_of,
                       Scratch<std::int64_t>::try_make(static_cast<std::size_t>(
                           starts[static_cast<std::size_t>(d) + 1])));
    for (std::int64_t i = 0; i < n; ++i)
        if (const std::int32_t at = places[static_cast<std::size_t>(i)];
            at >= 0)
            rows_of[static_cast<std::size_t>(
                starts[static_cast<std::size_t>(at) + 1]++)] = i;
    places.release();

    // Whole columns go to the holder, some at once.
    const auto found_budget = lazy_internal::eager_budget(0);
    if (!found_budget) return found_budget.error();
    const std::uint64_t budget = *found_budget;
    const std::int64_t most =
        lazy_internal::rows_within(lazy_internal::output_share(budget),
                                   static_cast<std::uint64_t>(n), d + 1);
    exec::PartHolder parts(budget);
    for (std::int64_t from = 0; from < d; from += most) {
        DataFrame some;
        for (std::int64_t u = from; u < std::min(d, from + most); ++u) {
            DFTRACER_UTILS_TRY(BufferView flags,
                               try_make_buffer(static_cast<std::size_t>(n)));
            std::uint8_t* const cells = writable(flags);
            std::memset(cells, 0, flags.size());
            for (std::int64_t k = starts[static_cast<std::size_t>(u)];
                 k < starts[static_cast<std::size_t>(u) + 1]; ++k)
                cells[rows_of[static_cast<std::size_t>(k)]] = 1;
            some.names.push_back(dstd::SharedString{
                dstd::fmt<"{}_{}">(column, cell_to_string(uniq, u))});
            some.columns.push_back(
                flat_over(TypeId::Int8, std::move(flags), n));
        }
        auto added = parts.add(std::move(some));
        if (!added) return added.error();
    }
    dstd::Vector<DataFrame> made = parts.take();

    DataFrame out;
    out.names.reserve(b.names.size() + static_cast<std::size_t>(d) - 1);
    out.columns.reserve(out.names.capacity());
    for (std::size_t k = 0; k < b.columns.size(); ++k) {
        if (static_cast<std::int64_t>(k) != ci) {
            out.names.push_back(b.names[k]);
            out.columns.push_back(b.columns[k].share());
            continue;
        }
        for (DataFrame& some : made)
            for (std::size_t u = 0; u < some.columns.size(); ++u) {
                out.names.push_back(std::move(some.names[u]));
                out.columns.push_back(std::move(some.columns[u]));
            }
    }
    return out;
}

namespace {

enum class PivotMode { First, Last, Reduce };

dstd::Result<PivotMode> pivot_mode_of(dstd::StringView agg, AggOp& op) {
    if (agg == "first") return PivotMode::First;
    if (agg == "last") return PivotMode::Last;
    const dstd::Result<AggOp> found =
        agg_op_of(agg);  // sum|min|max|mean (and the other AggOps)
    if (!found) return found.error();
    op = *found;
    return PivotMode::Reduce;
}

}  // namespace

static dstd::Result<DataFrame> pivot_raw(const DataFrame& b,
                                         dstd::StringView index_name,
                                         dstd::StringView columns_name,
                                         dstd::StringView values_name,
                                         dstd::StringView agg) {
    const dstd::Result<std::int64_t> index_col =
        require_index(b, index_name, "pivot");
    if (!index_col) return index_col.error();
    const dstd::Result<std::int64_t> columns_col =
        require_index(b, columns_name, "pivot");
    if (!columns_col) return columns_col.error();
    const dstd::Result<std::int64_t> values_col =
        require_index(b, values_name, "pivot");
    if (!values_col) return values_col.error();
    const std::int64_t ii = *index_col;
    const std::int64_t ci = *columns_col;
    const std::int64_t vi = *values_col;

    AggOp reduce_op = AggOp::Sum;
    const dstd::Result<PivotMode> found_mode = pivot_mode_of(agg, reduce_op);
    if (!found_mode) return found_mode.error();
    const PivotMode mode = *found_mode;

    const auto flat_column = [&](std::int64_t i) {
        return try_materialize(
            *b.columns[static_cast<std::size_t>(i)].handle());
    };
    DFTRACER_UTILS_TRY(Series idx_col, flat_column(ii));
    DFTRACER_UTILS_TRY(Series col_col, flat_column(ci));
    DFTRACER_UTILS_TRY(Series val_col, flat_column(vi));
    if (!is_orderable_type(idx_col.type()))
        return invalid_argument<
            "pivot: index column '{}' has type '{}' with no per-row value to "
            "key on">(index_name, type_name(idx_col.type()));
    if (!is_orderable_type(col_col.type()))
        return invalid_argument<
            "pivot: columns column '{}' has type '{}' with no per-row value to "
            "key on">(columns_name, type_name(col_col.type()));
    const std::int64_t n = idx_col.length();

    // Output rows = distinct index values (sorted asc, non-null); output value
    // columns = distinct column values (sorted asc, non-null).
    IdVector row_of;
    IdVector col_of;
    DFTRACER_UTILS_TRY(const Series uniq_idx, numbered_values(idx_col, row_of));
    DFTRACER_UTILS_TRY(const Series uniq_col, numbered_values(col_col, col_of));
    const std::int64_t R = uniq_idx.length();
    const std::int64_t C = uniq_col.length();
    // The output cell of row `i`, or -1 for a row with a null key.
    const auto cell_of = [&](std::int64_t i) {
        const std::int64_t r = row_of[static_cast<std::size_t>(i)];
        const std::int64_t c = col_of[static_cast<std::size_t>(i)];
        return r < 0 || c < 0 ? -1 : r * C + c;
    };

    // For each output cell (r, c), the source row into `source` (or -1 = absent
    // -> null). first/last take a present row of `val_col`; the numeric modes
    // aggregate via group_agg, then take a row of the aggregate result. Both
    // reduce to a type-generic gather.
    Series source;
    DFTRACER_UTILS_TRY(auto cell_src, Scratch<std::int64_t>::try_make(
                                          static_cast<std::size_t>(R * C), -1));

    if (mode == PivotMode::Reduce) {
        // Key each valid row by its flattened cell id; invalid (null-key) rows
        // go to a sentinel bucket that is dropped after aggregation.
        const std::int64_t sentinel = R * C;
        DFTRACER_UTILS_TRY(const Series keyc, try_entry([&] {
                               return dftu_int64_column(n, [&](std::int64_t i) {
                                   const std::int64_t cell = cell_of(i);
                                   return cell < 0 ? sentinel : cell;
                               });
                           }));
        row_of.release();
        col_of.release();
        dstd::Vector<const Series*> values{&val_col};
        dstd::Vector<AggSpec> specs;
        specs.push_back(AggSpec{reduce_op, 0, "v"});
        dstd::Result<DataFrame> aggregated =
            group_agg(keyc, values, std::move(specs), "cell");
        if (!aggregated) return aggregated.error();
        DataFrame agg_res = std::move(*aggregated);
        source = agg_res.column("v");
        Series cells_col = agg_res.column("cell");
        const std::int64_t m = cells_col.length();
        const std::int64_t* cells = cells_col.data<std::int64_t>();
        for (std::int64_t p = 0; p < m; ++p) {
            std::int64_t cell = cells[p];
            if (cell == sentinel) continue;
            cell_src[static_cast<std::size_t>(cell)] = p;
        }
    } else {
        source = val_col.share();
        for (std::int64_t i = 0; i < n; ++i) {
            const std::int64_t cell = cell_of(i);
            if (cell < 0 || val_col.is_null(i)) continue;
            std::int64_t& slot = cell_src[static_cast<std::size_t>(cell)];
            if (mode == PivotMode::First) {
                if (slot < 0) slot = i;
            } else {
                slot = i;  // last wins
            }
        }
    }

    DataFrame out;
    out.names.reserve(static_cast<std::size_t>(C) + 1);
    out.columns.reserve(static_cast<std::size_t>(C) + 1);
    out.names.push_back(dstd::SharedString{index_name});
    out.columns.push_back(uniq_idx.share());
    dstd::HashSet<dstd::String> seen;
    DFTRACER_UTILS_TRY(auto take_idx, Scratch<std::int64_t>::try_make(
                                          static_cast<std::size_t>(R)));
    for (std::int64_t c = 0; c < C; ++c) {
        for (std::int64_t r = 0; r < R; ++r)
            take_idx[static_cast<std::size_t>(r)] =
                cell_src[static_cast<std::size_t>(r * C + c)];
        dstd::String label = cell_to_string(uniq_col, c);
        if (dstd::StringView(label) == index_name)
            return invalid_argument<
                "pivot: the value '{}' of column '{}' clashes with the index "
                "column of that name">(index_name, columns_name);
        if (!seen.insert(label).second)
            return invalid_argument<
                "pivot: two values of column '{}' give the same column name "
                "'{}'">(columns_name, label);
        out.names.push_back(dstd::SharedString{std::move(label)});
        DFTRACER_UTILS_TRY(
            Series taken,
            try_take(*source.handle(), dstd::Span<const std::int64_t>(
                                           take_idx.data(), take_idx.size())));
        out.columns.push_back(std::move(taken));
    }
    return out;
}

static dstd::Unexpected<dstd::Error> windows_out_of_memory(std::size_t bytes) {
    return dstd::Unexpected(
        dstd::Error::from_format<"group_by_dynamic: no memory for {} bytes "
                                 "of windows">(dstd::Condition::OutOfMemory,
                                               bytes));
}

static dstd::Result<DataFrame> group_by_dynamic_raw(
    const DataFrame& b, dstd::StringView time_col, std::int64_t every,
    std::int64_t period, dstd::Span<const GroupAgg> aggs, std::int64_t origin,
    bool origin_min) {
    if (every <= 0)
        return invalid_argument<"group_by_dynamic: every must be > 0">();
    for (const GroupAgg& a : aggs)
        if (a.out == time_col)
            return invalid_argument<
                "group_by_dynamic: the aggregate {} has the time column's "
                "name">(a.out);
    if (period <= 0) period = every;

    const dstd::Result<std::int64_t> time_index =
        require_index(b, time_col, "group_by_dynamic");
    if (!time_index) return time_index.error();
    DFTRACER_UTILS_TRY(
        Series tcol,
        try_materialize(
            *b.columns[static_cast<std::size_t>(*time_index)].handle()));
    if (tcol.type() != TypeId::Int64)
        return invalid_argument<"group_by_dynamic: {} must be an Int64 column">(
            time_col);
    const std::int64_t n = tcol.length();
    const std::int64_t* t = tcol.data<std::int64_t>();
    // The grid is anchored on the first time, so a time below the one before
    // would fall before the first window or into the wrong one.
    bool descends = true;
    if (tcol.null_count() == 0) {
        std::atomic<bool> bad{false};
        parallel_for(n, std::int64_t{1} << 16,
                     [&](std::int64_t lo, std::int64_t hi) {
                         bool down = false;
                         for (std::int64_t i = lo > 0 ? lo : 1; i < hi; ++i)
                             down |= t[i] < t[i - 1];
                         if (down) bad.store(true, std::memory_order_relaxed);
                     });
        descends = bad.load(std::memory_order_relaxed);
    }
    if (descends) {
        bool seen = false;
        std::int64_t last = 0;
        for (std::int64_t i = 0; i < n; ++i) {
            if (tcol.is_null(i)) continue;
            if (seen && t[i] < last)
                return invalid_argument<
                    "group_by_dynamic: {} must ascend, {} follows {}">(
                    time_col, t[i], last);
            last = t[i];
            seen = true;
        }
    }

    // `origin_min` aligns the grid to the minimum time value (buckets begin
    // exactly at min ts), the frame-native analogue of time_bucket("min").
    if (origin_min) {
        bool seen = false;
        for (std::int64_t i = 0; i < n; ++i)
            if (!tcol.is_null(i)) {
                if (!seen || t[i] < origin) origin = t[i];
                seen = true;
            }
        if (!seen) origin = 0;
    }

    // The window grid is `origin + k*every`; the first non-null time picks the
    // first window (origin defaults to 0 = the classic ts-floored grid).
    WindowGrid grid;
    bool have_anchor = false;
    for (std::int64_t i = 0; i < n; ++i)
        if (!tcol.is_null(i)) {
            grid = WindowGrid(t[i], origin, every, period);
            have_anchor = true;
            break;
        }

    // Tumbling windows over a null-free time column: every row is in
    // exactly one window, so the window start is a key column computed in
    // parallel and the value columns are the frame's own, no pair list and
    // no gather. Two windows of a grid that wraps can have one start, which
    // makes them one group.
    if (have_anchor && !grid.wraps && period == every &&
        tcol.null_count() == 0) {
        // The window number, dense from 0, folds in fixed lanes by value;
        // the window starts are put back on the few output rows.
        const auto window = [&](std::int64_t i) {
            return static_cast<std::int64_t>(grid.number_of(t[i]));
        };
        DFTRACER_UTILS_TRY(const Series keyc, try_entry([&] {
                               return dftu_int64_column(n, window);
                           }));
        dstd::Vector<const Series*> values;
        auto specs = lower_group_aggs_with(
            aggs, [&](dstd::StringView name) -> dstd::Result<std::int32_t> {
                const dstd::Result<std::int64_t> vidx =
                    require_index(b, name, "group_by_dynamic");
                if (!vidx) return vidx.error();
                values.push_back(&b.columns[static_cast<std::size_t>(*vidx)]);
                return static_cast<std::int32_t>(values.size() - 1);
            });
        if (!specs) return specs.error();
        dstd::Result<DataFrame> res =
            group_agg(keyc, values, std::move(*specs), time_col);
        if (!res) return res.error();
        const dstd::Result<std::int64_t> out_index =
            require_index(*res, time_col, "group_by_dynamic");
        if (!out_index) return out_index.error();
        Series& wcol = res->columns[static_cast<std::size_t>(*out_index)];
        DFTRACER_UTILS_TRY(const Series wflat, try_materialize(*wcol.handle()));
        assert(wflat.type() == TypeId::Int64);
        const std::int64_t windows = wflat.length();
        const std::int64_t* w = wflat.data<std::int64_t>();
        DFTRACER_UTILS_TRY(
            wcol, try_entry([&] {
                return dftu_int64_column(windows, [&](std::int64_t i) {
                    return grid.start_of(static_cast<std::uint64_t>(w[i]));
                });
            }));
        return sort_by(*res, time_col, false);
    }

    // (window start, source row) pairs: a row belongs to every window whose
    // start S = grid.start + k*every satisfies S <= t < S + period. Under a
    // hard cap the pairs are counted, then admitted before they are listed, and
    // each value column before it is gathered; with no room the caller gets
    // OutOfMemory, and a lazy plan streams the windows instead.
    const bool capped = memory::explicit_hard_cap() != 0;
    const auto for_each_pair = [&](auto&& emit) {
        for (std::int64_t i = 0; i < n; ++i) {
            if (tcol.is_null(i)) continue;
            const TimeWindows w = grid.windows_at(t[i]);
            for (std::uint64_t k = w.count; k-- > 0;)
                emit(grid.start_of(w.first + k), i);
        }
    };
    std::size_t pair_count = 0;
    if (capped && have_anchor)
        for_each_pair([&](std::int64_t, std::int64_t) { ++pair_count; });
    // A row is in at most this many windows.
    const auto row_windows =
        static_cast<std::size_t>((period - 1) / every + 1) + 1;
    memory::Reservation list_room;
    if (capped) {
        const std::size_t need = dstd::bits::mul_sat<std::size_t>(
            pair_count, 3 * sizeof(std::int64_t));
        list_room = memory::detail::current_pool().try_reserve(need);
        if (!list_room) return windows_out_of_memory(need);
    }
    dstd::Vector<std::int64_t> keyv;
    dstd::Vector<std::int64_t> rowsv;
    keyv.reserve(pair_count);
    rowsv.reserve(pair_count);
    if (have_anchor)
        for_each_pair([&](std::int64_t s, std::int64_t i) {
            keyv.push_back(s);
            rowsv.push_back(i);
        });
    const std::int64_t pairs = static_cast<std::int64_t>(keyv.size());
    Series keyc = Series::flat_i64(keyv.data(), pairs);
    // The lists and the key column are made: the heap counts them now.
    list_room.release();

    // Lower aggs to specs + deduped value columns, gathered at the emitted rows
    // (mirrors dfops::group_by's lowering).
    dstd::Vector<Series> gathered;
    auto specs = lower_group_aggs_with(
        aggs, [&](dstd::StringView name) -> dstd::Result<std::int32_t> {
            const dstd::Result<std::int64_t> vidx =
                require_index(b, name, "group_by_dynamic");
            if (!vidx) return vidx.error();
            const Series& src = b.columns[static_cast<std::size_t>(*vidx)];
            memory::Reservation take_room;
            if (capped) {
                const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                    spill::flat_bytes(src), row_windows);
                take_room = memory::detail::current_pool().try_reserve(need);
                if (!take_room) return windows_out_of_memory(need);
            }
            gathered.push_back(src.take(rowsv));
            return static_cast<std::int32_t>(gathered.size() - 1);
        });
    if (!specs) return specs.error();
    dstd::Vector<const Series*> values;
    values.reserve(gathered.size());
    for (const Series& g : gathered) values.push_back(&g);

    dstd::Result<DataFrame> res =
        group_agg(keyc, values, std::move(*specs), time_col);
    if (!res) return res.error();
    return sort_by(*res, time_col, false);
}

// The row-index rules (frame_op_index_rules.def) apply in these wrappers: each
// public frame op runs its `_raw` body, then sets the result's index.

// `out` of the op with the row labels that it keeps of `in`.
template <dstd::FixedString OP>
static dstd::Result<DataFrame> index_kept(const DataFrame& in,
                                          dstd::Result<DataFrame> out) {
    if (out) index_keep<OP>(in, *out);
    return out;
}

DataFrame take(const DataFrame& b, dstd::Span<const std::int64_t> indices) {
    return or_end([&] { return try_take({}, b, indices); });
}

DataFrame take(const DataFrame& b, const Series& indices) {
    return or_end([&]() -> dstd::Result<DataFrame> {
        DFTRACER_UTILS_TRY(const Series flat,
                           try_materialize(*indices.handle()));
        return try_take({}, b, index_span(flat));
    });
}

dstd::Result<DataFrame> try_take(dstd::StringView who, const DataFrame& b,
                                 dstd::Span<const std::int64_t> indices) {
    return named(who, index_kept<"take">(b, take_raw(b, indices)));
}

DataFrame filter(const DataFrame& b, const Series& mask, std::uint32_t held) {
    return or_end([&] {
        Series positions;
        return try_filter({}, b, mask, positions, held);
    });
}

dstd::Result<DataFrame> try_filter(dstd::StringView who, const DataFrame& b,
                                   const Series& mask, Series& positions,
                                   std::uint32_t held) {
    return named(who,
                 index_kept<"take">(b, kept_raw(b, mask, positions, held)));
}

DataFrame slice(const DataFrame& b, std::int64_t offset, std::int64_t len) {
    return or_end([&] { return try_slice({}, b, offset, len); });
}

dstd::Result<DataFrame> try_slice(dstd::StringView who, const DataFrame& b,
                                  std::int64_t offset, std::int64_t len) {
    return named(who, index_kept<"slice">(b, slice_raw(b, offset, len)));
}

dstd::Result<DataFrame> select(const DataFrame& b,
                               dstd::Span<const dstd::String> names) {
    dstd::Result<DataFrame> out = select_raw(b, names);
    if (out) index_keep<"select">(b, *out);
    return out;
}

dstd::Result<DataFrame> select_at(const DataFrame& b,
                                  dstd::Span<const std::int64_t> places) {
    DataFrame out;
    out.names.reserve(places.size());
    out.columns.reserve(places.size());
    for (const std::int64_t place : places) {
        if (place < 0 || place >= std::ssize(b.columns))
            return invalid_argument<"select: no column at place {}">(place);
        out.names.push_back(b.names[static_cast<std::size_t>(place)]);
        out.columns.push_back(
            b.columns[static_cast<std::size_t>(place)].share());
    }
    index_keep<"select">(b, out);
    return out;
}

dstd::Result<DataFrame> rename(const DataFrame& b,
                               dstd::Span<const dstd::String> new_names) {
    dstd::Result<DataFrame> out = rename_raw(b, new_names);
    if (out) index_renamed<"rename">(b, *out);
    return out;
}

dstd::Result<DataFrame> with_column(const DataFrame& b, dstd::StringView name,
                                    const Series& col) {
    dstd::Result<DataFrame> out = with_column_raw(b, name, col);
    if (out) index_keep<"with_column">(b, *out);
    return out;
}

dstd::Result<DataFrame> with_columns_at(const DataFrame& b,
                                        dstd::Span<const std::int64_t> places,
                                        dstd::Span<const Series> columns) {
    dstd::Result<DataFrame> out = with_columns_at_raw(b, places, columns);
    if (out) index_keep<"with_column">(b, *out);
    return out;
}

dstd::Result<DataFrame> sort_by(const DataFrame& b, dstd::StringView name,
                                bool descending, bool nulls_last) {
    dstd::Result<DataFrame> out = sort_by_raw(b, name, descending, nulls_last);
    if (out) index_keep<"sort_by">(b, *out);
    return out;
}

dstd::Result<DataFrame> topk(const DataFrame& b, dstd::StringView name,
                             std::int64_t k, bool largest) {
    dstd::Result<DataFrame> out = topk_raw(b, name, k, largest);
    if (out) index_keep<"topk">(b, *out);
    return out;
}

dstd::Result<DataFrame> group_by(const DataFrame& b,
                                 dstd::Span<const dstd::String> keys,
                                 dstd::Span<const GroupAgg> aggs) {
    dstd::Result<DataFrame> out = group_by_raw(b, keys, aggs, false);
    if (out) index_keys<"group_by">(b, keys, *out);
    return out;
}

dstd::Result<DataFrame> group_by_in_memory(const DataFrame& b,
                                           dstd::Span<const dstd::String> keys,
                                           dstd::Span<const GroupAgg> aggs) {
    dstd::Result<DataFrame> out = group_by_raw(b, keys, aggs, true);
    if (out) index_keys<"group_by">(b, keys, *out);
    return out;
}

dstd::Result<DataFrame> concat(dstd::Span<const DataFrame* const> parts,
                               ConcatHow how) {
    return try_concat({}, parts, how);
}

dstd::Result<DataFrame> try_concat(dstd::StringView who,
                                   dstd::Span<const DataFrame* const> parts,
                                   ConcatHow how) {
    dstd::Result<DataFrame> out = concat_raw(who, parts, how);
    if (out) index_concat<"concat">(parts, *out);
    return out;
}

DataFrame drop_nulls(const DataFrame& b) {
    return or_end([&] { return try_drop_nulls({}, b); });
}

dstd::Result<DataFrame> try_drop_nulls(dstd::StringView who,
                                       const DataFrame& b) {
    return named(who, index_kept<"drop_nulls">(b, drop_nulls_raw(b)));
}

DataFrame fill_null(const DataFrame& b, dftu_scalar value) {
    return or_end([&] { return try_fill_null({}, b, value); });
}

dstd::Result<DataFrame> try_fill_null(dstd::StringView who, const DataFrame& b,
                                      dftu_scalar value) {
    return named(who, index_kept<"fill_null">(b, fill_null_raw(b, value)));
}

dstd::Result<DataFrame> drop_nans(const DataFrame& b) {
    return named("drop_nans", index_kept<"drop_nans">(b, drop_nans_raw(b)));
}

dstd::Result<DataFrame> fill_nan(const DataFrame& b, dftu_scalar value) {
    if (value.kind == DFTU_SCALAR_TAG_STR || value.kind == DFTU_SCALAR_TAG_ERR)
        return invalid_argument<"fill_nan: a NaN takes a number or null">();
    return named("fill_nan", index_kept<"fill_nan">(b, fill_nan_raw(b, value)));
}

dstd::Result<DataFrame> unique(const DataFrame& b,
                               dstd::Span<const dstd::String> subset) {
    dstd::Result<DataFrame> out = unique_raw(b, subset);
    if (out) index_keep<"unique">(b, *out);
    return out;
}

dstd::Result<DataFrame> sort_by_multi(
    const DataFrame& b, dstd::Span<const dstd::String> names,
    dstd::Span<const std::uint8_t> descending,
    dstd::Span<const std::uint8_t> nulls_last) {
    dstd::Result<DataFrame> out =
        sort_by_multi_raw(b, names, descending, nulls_last);
    if (out) index_keep<"sort_by_multi">(b, *out);
    return out;
}

DataFrame tail(const DataFrame& b, std::int64_t n) {
    return or_end([&] { return try_tail({}, b, n); });
}

dstd::Result<DataFrame> try_tail(dstd::StringView who, const DataFrame& b,
                                 std::int64_t n) {
    return named(who, index_kept<"tail">(b, tail_raw(b, n)));
}

DataFrame reverse(const DataFrame& b) {
    return or_end([&] { return try_reverse({}, b); });
}

dstd::Result<DataFrame> try_reverse(dstd::StringView who, const DataFrame& b) {
    return named(who, index_kept<"reverse">(b, reverse_raw(b)));
}

DataFrame sample(const DataFrame& b, std::int64_t n, std::uint64_t seed) {
    return or_end([&] { return try_sample({}, b, n, seed); });
}

dstd::Result<DataFrame> try_sample(dstd::StringView who, const DataFrame& b,
                                   std::int64_t n, std::uint64_t seed) {
    return named(who, index_kept<"sample">(b, sample_raw(b, n, seed)));
}

DataFrame with_row_index(const DataFrame& b, dstd::StringView name) {
    return or_end([&] { return try_with_row_index({}, b, name); });
}

dstd::Result<DataFrame> try_with_row_index(dstd::StringView who,
                                           const DataFrame& b,
                                           dstd::StringView name) {
    DFTRACER_UTILS_TRY(DataFrame out, named(who, with_row_index_raw(b, name)));
    index_drop<"with_row_index">(b, out);
    return out;
}

DataFrame describe(const DataFrame& b) {
    DataFrame out = describe_raw(b);
    index_drop<"describe">(out);
    return out;
}

DataFrame null_count(const DataFrame& b) {
    DataFrame out = null_count_raw(b);
    index_drop<"null_count">(b, out);
    return out;
}

dstd::Result<DataFrame> reduce(const DataFrame& b,
                               dstd::Span<const GroupAgg> aggs) {
    dstd::Result<DataFrame> out = reduce_raw(b, aggs);
    if (out) index_drop<"reduce">(*out);
    return out;
}

dstd::Result<DataFrame> unpivot(const DataFrame& b,
                                dstd::Span<const dstd::String> id_vars,
                                dstd::Span<const dstd::String> value_vars,
                                std::uint64_t budget) {
    dstd::Result<DataFrame> out =
        named("unpivot", unpivot_raw(b, id_vars, value_vars, budget));
    if (out) index_drop<"unpivot">(*out);
    return out;
}

dstd::Result<DataFrame> explode(const DataFrame& b, dstd::StringView column,
                                std::uint64_t budget,
                                dstd::Optional<ListPart> part) {
    dstd::Result<DataFrame> out =
        named("explode", explode_raw(b, column, budget, part));
    if (out) index_keep<"explode">(b, *out);
    return out;
}

dstd::Result<DataFrame> unnest(const DataFrame& b, dstd::StringView column,
                               bool keep_empty, std::uint64_t budget,
                               dstd::Optional<ListPart> part) {
    dstd::Result<DataFrame> out =
        named("unnest", unnest_raw(b, column, keep_empty, budget, part));
    if (out) index_keep<"unnest">(b, *out);
    return out;
}

dstd::Result<DataFrame> to_dummies(const DataFrame& b,
                                   dstd::StringView column) {
    dstd::Result<DataFrame> out =
        named("to_dummies", to_dummies_raw(b, column));
    if (out) index_keep<"to_dummies">(b, *out);
    return out;
}

dstd::Result<DataFrame> pivot(const DataFrame& b, dstd::StringView index_name,
                              dstd::StringView columns_name,
                              dstd::StringView values_name,
                              dstd::StringView agg) {
    dstd::Result<DataFrame> out = named(
        "pivot", pivot_raw(b, index_name, columns_name, values_name, agg));
    if (out) {
        const dstd::String key(index_name);
        index_keys<"pivot">(b, dstd::Span<const dstd::String>(&key, 1), *out);
    }
    return out;
}

dstd::Result<DataFrame> group_by_dynamic(const DataFrame& b,
                                         dstd::StringView time_col,
                                         std::int64_t every,
                                         std::int64_t period,
                                         dstd::Span<const GroupAgg> aggs,
                                         std::int64_t origin, bool origin_min) {
    dstd::Result<DataFrame> out = group_by_dynamic_raw(
        b, time_col, every, period, aggs, origin, origin_min);
    if (out) {
        const dstd::String key(time_col);
        index_keys<"group_by_dynamic">(
            b, dstd::Span<const dstd::String>(&key, 1), *out);
    }
    return out;
}

}  // namespace dftracer::utils::dataframe
