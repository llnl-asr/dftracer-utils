// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/label_index.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/nan_rows.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/kernels/sort.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstdint>
#include <numeric>
#include <utility>

// The row labels of a Series: the accessors, the row-selecting methods that
// move the labels with the rows, the alignment of two labelled columns, and
// reindex and align by label for a Series and a DataFrame.
namespace dftracer::utils::dataframe {

namespace {

struct Level {
    dstd::String name;
    Series column;
};

dstd::String default_level_name(std::int32_t i) {
    return dstd::fmt<"__index_level_{}__">(i);
}

// The labels of `s`; a positional column is 0 .. length-1 under the default
// name, as the pandas RangeIndex.
dstd::Result<dstd::Vector<Level>> levels_of(const Series& s) {
    dstd::Vector<Level> out;
    const std::int32_t n = s.index_count();
    if (n == 0) {
        DFTRACER_UTILS_TRY(Series rows, row_numbers(0, s.length()));
        out.push_back({default_level_name(0), std::move(rows)});
        return out;
    }
    out.reserve(static_cast<std::size_t>(n));
    for (std::int32_t i = 0; i < n; ++i)
        out.push_back({dstd::String(s.index_name(i)), s.index_level(i)});
    return out;
}

// Equal row by row, a null equal to a null: the pandas index treats NaN
// labels as equal, so two columns labelled by one NaN are the same rows. The
// comparison is null where either side is, so it has as many nulls as each
// side exactly when they are null in the same rows.
dstd::Result<bool> same_values(const Series& a, const Series& b) {
    if (a.type() != b.type() || a.length() != b.length()) return false;
    if (a.null_count() != b.null_count()) return false;
    // The columns of one frame share the buffers of its index columns.
    const dftu_series& x = *a.handle();
    const dftu_series& y = *b.handle();
    if (x.encoding == Encoding::Flat && y.encoding == Encoding::Flat &&
        x.data.data() != nullptr && x.data.data() == y.data.data() &&
        x.offsets.data() == y.offsets.data() &&
        x.validity.data() == y.validity.data())
        return true;
    DFTRACER_UTILS_TRY(const Series eq,
                       try_entry(dftu_series_compare_series, a.handle(),
                                 b.handle(), DFTU_CMP_EQ));
    if (!eq.valid() || eq.null_count() != a.null_count()) return false;
    if (a.null_count() == 0) return eq.all();
    DFTRACER_UTILS_TRY(const Series settled,
                       try_entry([&eq] { return eq.fillna(true).release(); }));
    return settled.valid() && settled.all();
}

dstd::Result<bool> same_levels(dstd::Span<const Level> a,
                               dstd::Span<const Level> b) {
    if (a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        DFTRACER_UTILS_TRY(const bool is_same,
                           same_values(a[i].column, b[i].column));
        if (!is_same) return false;
    }
    return true;
}

bool is_integer_number(TypeId t) {
    return is_signed_int_id(t) || is_unsigned_int_id(t);
}

int integer_bits(TypeId t) {
    switch (t) {
        case TypeId::Int8:
        case TypeId::Uint8:
            return 8;
        case TypeId::Int16:
        case TypeId::Uint16:
            return 16;
        case TypeId::Int32:
        case TypeId::Uint32:
            return 32;
        default:
            return 64;
    }
}

TypeId signed_of_bits(int bits) {
    switch (bits) {
        case 8:
            return TypeId::Int8;
        case 16:
            return TypeId::Int16;
        case 32:
            return TypeId::Int32;
        default:
            return TypeId::Int64;
    }
}

// The type numeric labels of types `a` and `b` meet in, as numpy promotes the
// pandas index: the wider integer, the smallest signed type that holds a
// signed and an unsigned one, Float64 for any other mix with a float. Unknown
// when either is not a plain number (a string never meets a number).
TypeId common_label_type(TypeId a, TypeId b) {
    if (a == b) return a;
    const bool float_a = a == TypeId::Float32 || a == TypeId::Float64;
    const bool float_b = b == TypeId::Float32 || b == TypeId::Float64;
    const bool num_a = float_a || is_integer_number(a);
    const bool num_b = float_b || is_integer_number(b);
    if (!num_a || !num_b) return TypeId::Unknown;
    if (float_a || float_b) return TypeId::Float64;
    const bool same_sign = is_signed_int_id(a) == is_signed_int_id(b);
    const int bits_a = integer_bits(a);
    const int bits_b = integer_bits(b);
    if (same_sign) {
        const int bits = bits_a > bits_b ? bits_a : bits_b;
        return is_signed_int_id(a) ? signed_of_bits(bits)
                                   : (bits == 8    ? TypeId::Uint8
                                      : bits == 16 ? TypeId::Uint16
                                      : bits == 32 ? TypeId::Uint32
                                                   : TypeId::Uint64);
    }
    const int signed_bits = is_signed_int_id(a) ? bits_a : bits_b;
    const int unsigned_bits = is_unsigned_int_id(a) ? bits_a : bits_b;
    if (unsigned_bits < signed_bits) return signed_of_bits(signed_bits);
    if (unsigned_bits >= 64) return TypeId::Float64;
    return signed_of_bits(unsigned_bits * 2);
}

// Casts the label levels of two columns to one numeric type where their types
// differ. False when a pair of levels cannot meet; `bad` is that level.
dstd::Result<bool> promote_levels(dstd::Vector<Level>& a,
                                  dstd::Vector<Level>& b, std::size_t& bad) {
    for (std::size_t i = 0; i < a.size(); ++i) {
        const TypeId ta = a[i].column.type();
        const TypeId tb = b[i].column.type();
        if (ta == tb) continue;
        const TypeId common = common_label_type(ta, tb);
        bad = i;
        if (common == TypeId::Unknown) return false;
        DFTRACER_UTILS_TRY(a[i].column, try_cast(a[i].column, common));
        DFTRACER_UTILS_TRY(b[i].column, try_cast(b[i].column, common));
        if (!a[i].column.valid() || !b[i].column.valid()) return false;
    }
    return true;
}

// A Bool column of `n` rows, every row `value`.
dstd::Result<Series> bool_column(std::int64_t n, bool value) {
    DFTRACER_UTILS_TRY(BufferView bits, try_make_bitmap(n));
    if (value) std::memset(writable(bits), 0xFF, bits.size());
    return flat_over(TypeId::Bool, std::move(bits), n);
}

// A repeated label can copy an existing null. Carry a presence bit
// when the result's validity alone cannot identify missing rows.
bool needs_presence(const Series& s) {
    return s.type() == TypeId::Bool ||
           (is_integer_number(s.type()) && s.null_count() != 0);
}

// `joined` is `original` plus the rows the other side had alone, which are
// null: an integer column becomes Float64. A Bool column takes false in those
// rows only (the pandas logical ops), found by `present`, a column that is
// non-null on every row `original` had and null elsewhere; a null the column
// already held stays null.
dstd::Result<Series> fill_missing(Series joined, const Series& original,
                                  const Series& present) {
    if (!joined.valid() ||
        (present.valid() ? present.null_count() : joined.null_count()) == 0)
        return joined;
    if (original.type() == TypeId::Bool) {
        DFTRACER_UTILS_TRY(const Series no,
                           bool_column(joined.length(), false));
        DFTRACER_UTILS_TRY(const Series gained,
                           try_entry(dftu_series_null_mask, present.handle()));
        return try_entry(dftu_series_where, gained.handle(), no.handle(),
                         joined.handle());
    }
    if (is_integer_number(original.type()))
        return try_cast(joined, TypeId::Float64);
    return joined;
}

// The values and the labels of a column as one frame, so a frame op moves them
// together. `op` maps that frame to a Result<DataFrame>.
template <class Op>
dstd::Result<Series> through_frame(const Series& s, Op op) {
    DataFrame f;
    f.names.emplace_back("v");
    f.columns.push_back(s.without_index());
    const std::int32_t n = s.index_count();
    for (std::int32_t i = 0; i < n; ++i) {
        f.names.emplace_back(dstd::fmt<"l{}">(i));
        f.columns.push_back(s.index_level(i));
    }
    DFTRACER_UTILS_TRY(DataFrame out, op(static_cast<const DataFrame&>(f)));
    dstd::Vector<dstd::String> names;
    dstd::Vector<dstd::StringView> views;
    dstd::Vector<Series> levels;
    names.reserve(static_cast<std::size_t>(n));
    for (std::int32_t i = 0; i < n; ++i) {
        names.emplace_back(s.index_name(i));
        levels.push_back(
            std::move(out.columns[static_cast<std::size_t>(i) + 1]));
    }
    for (const dstd::String& name : names) views.emplace_back(name);
    return out.columns.front()
        .rename(s.handle()->name)
        .with_index(views, levels);
}

// The rows that `op` made of `s`, which has no labels.
dstd::Result<Series> unlabelled(dstd::StringView op, const Series& s,
                                dstd::Result<Series> made) {
    if (made && made->valid()) made->handle()->name = s.handle()->name;
    return named(op, std::move(made));
}

/// The Series method `op`: `kernel` gives the rows of a column with no labels,
/// and `frame` those of a frame of the values and the labels.
template <class Kernel, class Frame>
dstd::Result<Series> keep_rows(dstd::StringView op, const Series& s,
                               Kernel kernel, Frame frame) {
    if (!s.valid()) return Series{};
    if (!s.has_index()) return unlabelled(op, s, kernel(*s.handle()));
    return through_frame(s, frame);
}

dstd::Result<DataFrame> filter_frame(dstd::StringView op, const DataFrame& f,
                                     const Series& mask) {
    Series positions;
    return try_filter(op, f, mask, positions);
}

}  // namespace

Series Series::with_index(dstd::Span<const dstd::StringView> names,
                          dstd::Span<const Series> levels) const {
    if (names.size() != levels.size()) return Series{};
    dstd::Vector<const char*> pointers;
    dstd::Vector<std::size_t> lengths;
    dstd::Vector<const dftu_series*> handles;
    pointers.reserve(names.size());
    lengths.reserve(names.size());
    handles.reserve(names.size());
    for (std::size_t i = 0; i < names.size(); ++i) {
        pointers.push_back(names[i].data());
        lengths.push_back(names[i].size());
        handles.push_back(levels[i].handle());
    }
    return Series{dftu_series_with_index(
        handle_, pointers.data(), lengths.data(), handles.data(),
        static_cast<std::int32_t>(names.size()))};
}

Series Series::without_index() const {
    return Series{
        dftu_series_with_index(handle_, nullptr, nullptr, nullptr, 0)};
}

Series Series::with_index_of(const Series& source) const {
    Series out = share();
    if (out.valid() && source.valid() && source.has_index() &&
        source.length() == length())
        out.handle()->labels = source.handle()->labels;
    return out;
}

DataFrame Series::index_frame() const {
    DataFrame f;
    const std::int32_t n = index_count();
    dstd::Vector<dstd::StringView> views;
    for (std::int32_t i = 0; i < n; ++i) {
        f.names.emplace_back(index_name(i));
        f.columns.push_back(index_level(i));
        views.emplace_back(f.names.back());
    }
    if (n == 0) return f;
    return std::move(*f.with_index(views));
}

namespace {

dstd::Vector<Series> label_levels(const Series& s) {
    dstd::Vector<Series> levels;
    const std::int32_t n = s.index_count();
    levels.reserve(static_cast<std::size_t>(n));
    for (std::int32_t i = 0; i < n; ++i) levels.push_back(s.index_level(i));
    return levels;
}

}  // namespace

dstd::Result<Located> Series::locate(dstd::Span<const Series> keys) const {
    const dstd::Vector<Series> levels = label_levels(*this);
    return named(
        "locate",
        locate_labels(handle_->labels ? &handle_->labels->cache : nullptr,
                      levels, length(), keys));
}

dstd::Result<LabelSpan> Series::locate_range(
    dstd::Span<const Series> start, dstd::Span<const Series> stop) const {
    const dstd::Vector<Series> levels = label_levels(*this);
    return named(
        "locate_range",
        locate_label_range(handle_->labels ? &handle_->labels->cache : nullptr,
                           levels, length(), start, stop));
}

Series Series::derived(dftu_series* result) const {
    if (result != nullptr && handle_ != nullptr) {
        result->name = handle_->name;
        result->labels =
            result->length == handle_->length ? handle_->labels : nullptr;
    }
    return Series{result};
}

Series Series::derived(dftu_series* result, const Series& other) const {
    if (result == nullptr) return Series{};
    if (handle_ != nullptr && other.handle_ != nullptr &&
        name() == other.name())
        result->name = handle_->name;
    else
        result->name = {};
    const dftu_series* from = handle_ != nullptr && handle_->labels ? handle_
                              : other.handle_ != nullptr ? other.handle_
                                                         : nullptr;
    result->labels = from != nullptr && result->length == from->length
                         ? from->labels
                         : nullptr;
    return Series{result};
}

Series Series::sort(bool descending, bool nulls_last) const {
    if (!has_index())
        return derived(entry(dftu_series_sort_nulls, handle_,
                             descending ? 1 : 0, nulls_last ? 1 : 0));
    return or_invalid([&] {
        return through_frame(*this, [&](const DataFrame& f) {
            return f.sort_by("v", descending, nulls_last);
        });
    });
}

Series Series::head(std::int64_t n) const {
    return or_end([&] { return try_head(*this, n); });
}

Series Series::tail(std::int64_t n) const {
    return or_end([&] { return try_tail(*this, n); });
}

Series Series::reverse() const {
    return or_end([&] { return try_reverse(*this); });
}

Series Series::top_k(std::int64_t k) const {
    if (!has_index()) return derived(entry(dftu_series_top_k, handle_, k));
    return or_invalid([&] {
        return through_frame(
            *this, [&](const DataFrame& f) { return f.topk("v", k, true); });
    });
}

Series Series::bottom_k(std::int64_t k) const {
    if (!has_index()) return derived(entry(dftu_series_bottom_k, handle_, k));
    return or_invalid([&] {
        return through_frame(
            *this, [&](const DataFrame& f) { return f.topk("v", k, false); });
    });
}

Series Series::sample(std::int64_t n, std::uint64_t seed) const {
    return or_end([&] { return try_sample(*this, n, seed); });
}

Series Series::take(dstd::Span<const std::int64_t> indices) const {
    return or_end([&] { return try_take(*this, indices); });
}

Series Series::filter(const Series& mask) const {
    return or_end([&] { return try_filter(*this, mask); });
}

Series Series::arg_true() const {
    if (!valid() || type() != TypeId::Bool) return Series{};
    if (has_index()) return mask_index_column(without_index());
    return mask_index_column(*this);
}

Series Series::arg_topk(std::int64_t k, bool largest) const {
    if (!valid()) return Series{};
    return or_invalid([&] {
        return has_index() ? try_topk_indices(without_index(), k, largest)
                           : try_topk_indices(*this, k, largest);
    });
}

Series Series::drop_nulls() const {
    return or_end([&] { return try_drop_nulls(*this); });
}

Series Series::drop_nans() const {
    return or_end([&] { return try_drop_nans(*this); });
}

Series Series::slice(std::int64_t offset, std::int64_t len) const noexcept {
    if (!valid()) return Series{};
    return or_end([&] { return dataframe::try_slice(*handle_, offset, len); });
}

dstd::Result<Series> try_head(const Series& s, std::int64_t n) {
    return keep_rows(
        "head", s, [&](const dftu_series& v) { return try_head(v, n); },
        [&](const DataFrame& f) { return try_slice("head", f, 0, n); });
}

dstd::Result<Series> try_tail(const Series& s, std::int64_t n) {
    return keep_rows(
        "tail", s, [&](const dftu_series& v) { return try_tail(v, n); },
        [&](const DataFrame& f) { return try_tail("tail", f, n); });
}

dstd::Result<Series> try_reverse(const Series& s) {
    return keep_rows(
        "reverse", s, [](const dftu_series& v) { return try_reverse(v); },
        [](const DataFrame& f) { return try_reverse("reverse", f); });
}

dstd::Result<Series> try_sample(const Series& s, std::int64_t n,
                                std::uint64_t seed) {
    return keep_rows(
        "sample", s,
        [&](const dftu_series& v) { return try_sample(v, n, seed); },
        [&](const DataFrame& f) { return try_sample("sample", f, n, seed); });
}

dstd::Result<Series> try_take(const Series& s,
                              dstd::Span<const std::int64_t> indices) {
    if (s.valid() && s.has_index())
        for (const std::int64_t i : indices)
            if (i >= s.length()) return Series{};
    return keep_rows(
        "take", s, [&](const dftu_series& v) { return try_take(v, indices); },
        [&](const DataFrame& f) { return try_take("take", f, indices); });
}

dstd::Result<Series> try_filter(const Series& s, const Series& mask) {
    if (!s.valid() || !mask.valid() || mask.type() != TypeId::Bool ||
        mask.length() != s.length())
        return Series{};
    return keep_rows(
        "filter", s,
        [&](const dftu_series& v) { return try_filter(v, *mask.handle()); },
        [&](const DataFrame& f) { return filter_frame("filter", f, mask); });
}

dstd::Result<Series> try_drop_nulls(const Series& s) {
    return keep_rows(
        "drop_nulls", s, [](const dftu_series& v) { return try_drop_nulls(v); },
        [&](const DataFrame& f) -> dstd::Result<DataFrame> {
            DFTRACER_UTILS_TRY(const Series keep,
                               named("drop_nulls", try_has_value(*s.handle())));
            return filter_frame("drop_nulls", f, keep);
        });
}

dstd::Result<Series> try_drop_nans(const Series& s) {
    if (!s.valid()) return Series{};
    if (!s.has_index())
        return unlabelled("drop_nans", s, try_drop_nans(*s.handle()));
    std::int64_t nans = 0;
    DFTRACER_UTILS_TRY(
        const Series keep,
        named("drop_nans", try_keep_non_nan(s.without_index(), &nans)));
    if (nans < 0) return Series{};
    if (nans == 0) return s.share();
    return through_frame(s, [&](const DataFrame& f) {
        return filter_frame("drop_nans", f, keep);
    });
}

Series Series::unique(bool maintain_order) const {
    Series out = derived(
        entry(dftu_series_unique_nulls, handle_, maintain_order ? 1 : 0));
    return out.has_index() ? out.without_index() : std::move(out);
}

dstd::Result<bool> try_same_labels(const Series& a, const Series& b) {
    if (a.has_index() && b.has_index() &&
        a.handle()->labels == b.handle()->labels)
        return true;
    DFTRACER_UTILS_TRY(dstd::Vector<Level> la, levels_of(a));
    DFTRACER_UTILS_TRY(dstd::Vector<Level> lb, levels_of(b));
    if (la.size() != lb.size()) return false;
    std::size_t bad = 0;
    DFTRACER_UTILS_TRY(const bool can_meet, promote_levels(la, lb, bad));
    if (!can_meet) return false;
    return same_levels(la, lb);
}

bool same_labels(const Series& a, const Series& b) {
    return or_value(false, [&] { return try_same_labels(a, b); });
}

namespace {

// The label columns of both sides as the join keys l0, l1, ... of `left` and
// `right`; `keys` gets their names.
void add_label_keys(dstd::Span<const Level> la, dstd::Span<const Level> lb,
                    dstd::Vector<dstd::String>& keys, DataFrame& left,
                    DataFrame& right) {
    for (std::size_t i = 0; i < la.size(); ++i) {
        keys.push_back(dstd::fmt<"l{}">(i));
        left.names.emplace_back(keys.back());
        left.columns.push_back(la[i].column.share());
        right.names.emplace_back(keys.back());
        right.columns.push_back(lb[i].column.share());
    }
}

}  // namespace

dstd::Result<AlignedSeries> align_labels(const Series& a, const Series& b) {
    if (!a.has_index() && !b.has_index())
        return AlignedSeries{a.share(), b.share()};
    if (a.has_index() && b.has_index() &&
        a.handle()->labels == b.handle()->labels)
        return AlignedSeries{a.share(), b.with_index_of(a)};
    DFTRACER_UTILS_TRY(dstd::Vector<Level> la, levels_of(a));
    DFTRACER_UTILS_TRY(dstd::Vector<Level> lb, levels_of(b));
    if (la.size() != lb.size())
        return invalid_argument<
            "cannot align a row index of {} levels with one of {}">(la.size(),
                                                                    lb.size());
    std::size_t bad = 0;
    DFTRACER_UTILS_TRY(const bool can_meet, promote_levels(la, lb, bad));
    if (!can_meet)
        return invalid_argument<
            "cannot align row labels of type {} with labels of type {}">(
            type_name(a.has_index()
                          ? a.index_level(static_cast<std::int32_t>(bad)).type()
                          : TypeId::Int64),
            type_name(b.has_index()
                          ? b.index_level(static_cast<std::int32_t>(bad)).type()
                          : TypeId::Int64));
    DFTRACER_UTILS_TRY(const bool is_same, same_levels(la, lb));
    if (is_same)
        return a.has_index() ? AlignedSeries{a.share(), b.with_index_of(a)}
                             : AlignedSeries{a.share(), b.without_index()};

    const std::size_t k = la.size();
    dstd::Vector<dstd::String> keys;
    DataFrame left;
    DataFrame right;
    add_label_keys(la, lb, keys, left, right);
    left.names.emplace_back("va");
    left.columns.push_back(a.without_index());
    const bool track_a = needs_presence(a);
    const bool track_b = needs_presence(b);
    if (track_a) {
        left.names.emplace_back("pa");
        DFTRACER_UTILS_TRY(Series all, bool_column(a.length(), true));
        left.columns.push_back(std::move(all));
    }
    right.names.emplace_back("vb");
    right.columns.push_back(b.without_index());
    if (track_b) {
        right.names.emplace_back("pb");
        DFTRACER_UTILS_TRY(Series all, bool_column(b.length(), true));
        right.columns.push_back(std::move(all));
    }
    auto joined = left.join(right, keys, JoinHow::Outer, "_right", true);
    if (!joined) return joined.error();
    auto sorted = joined->sort_by_multi(keys, false, true);
    if (!sorted) return sorted.error();

    dstd::Vector<dstd::String> names;
    dstd::Vector<dstd::StringView> views;
    dstd::Vector<Series> levels;
    for (std::size_t i = 0; i < k; ++i) {
        names.push_back(la[i].name);
        levels.push_back(sorted->columns[i].share());
    }
    for (const dstd::String& name : names) views.emplace_back(name);

    std::size_t next = k;
    Series va = sorted->columns[next++].share();
    const Series pa = track_a ? sorted->columns[next++].share() : Series{};
    Series vb = sorted->columns[next++].share();
    const Series pb = track_b ? sorted->columns[next++].share() : Series{};
    DFTRACER_UTILS_TRY(va, fill_missing(std::move(va), a, pa));
    DFTRACER_UTILS_TRY(vb, fill_missing(std::move(vb), b, pb));
    if (!va.valid() || !vb.valid())
        return invalid_argument<"cannot align: widening to Float64 failed">();
    return AlignedSeries{va.rename(a.handle()->name).with_index(views, levels),
                         vb.rename(b.handle()->name).with_index(views, levels)};
}

namespace {

// The range of an integer type: a signed one holds [lo, hi], an unsigned one
// [0, hi].
void integer_range(TypeId t, std::int64_t& lo, std::uint64_t& hi) {
    const int bits = integer_bits(t);
    if (is_signed_int_id(t)) {
        hi = bits == 64 ? static_cast<std::uint64_t>(INT64_MAX)
                        : (std::uint64_t{1} << (bits - 1)) - 1;
        lo = -static_cast<std::int64_t>(hi) - 1;
    } else {
        lo = 0;
        hi = bits == 64 ? UINT64_MAX : (std::uint64_t{1} << bits) - 1;
    }
}

// Whether the one value of `cell` converts to a column of type `to` without
// loss, as a pandas reindex fill keeps the dtype.
bool fill_fits(TypeId to, TypeId own, const CellColumn& cell) {
    const bool float_to =
        to == TypeId::Float32 || to == TypeId::Float64 || to == TypeId::Float16;
    switch (cell.kind(0)) {
        case CellKind::Int: {
            if (float_to) return true;
            if (!is_integer_number(to)) return false;
            std::int64_t lo = 0;
            std::uint64_t hi = 0;
            integer_range(to, lo, hi);
            const auto v = static_cast<std::int64_t>(cell.bits(0));
            return v >= lo && (v < 0 || static_cast<std::uint64_t>(v) <= hi);
        }
        case CellKind::Uint: {
            if (float_to) return true;
            if (!is_integer_number(to)) return false;
            std::int64_t lo = 0;
            std::uint64_t hi = 0;
            integer_range(to, lo, hi);
            return cell.bits(0) <= hi;
        }
        case CellKind::Float:
            return float_to;
        case CellKind::Bool:
            return to == TypeId::Bool;
        case CellKind::Text:
            return to == TypeId::String || to == TypeId::LargeString;
        case CellKind::Blob:
            return to == TypeId::Binary || to == TypeId::LargeBinary;
        case CellKind::Null:
            return false;
        default:
            return to == own;
    }
}

// A Bool column, bit i set where `pos[i]` names a row.
dstd::Result<Series> found_mask(dstd::Span<const std::int64_t> pos) {
    const auto n = static_cast<std::int64_t>(pos.size());
    DFTRACER_UTILS_TRY(BufferView made, try_make_bitmap(n));
    std::uint8_t* const bits = writable(made);
    for (std::size_t i = 0; i < pos.size(); ++i)
        if (pos[i] >= 0)
            bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    return flat_over(TypeId::Bool, std::move(made), n);
}

// `taken`, a column gathered at `pos` (-1 is a null row): where `pos` has a -1
// the null stays, or becomes the one value of `fill` (a one-row column) as
// `reindex` fills it. Without a fill an integer column that gained nulls is
// Float64, as pandas. `what` names the column in an error.
dstd::Result<Series> fill_rows(Series taken, dstd::Span<const std::int64_t> pos,
                               const Series& fill, dstd::StringView what) {
    if (!taken.valid())
        return invalid_argument<"{}: the rows cannot be gathered">(what);
    if (taken.null_count() == 0) return taken;
    bool added = false;
    for (const std::int64_t p : pos)
        if (p < 0) {
            added = true;
            break;
        }
    if (!added) return taken;
    const TypeId type = taken.type();
    dstd::Optional<CellColumn> cell;
    if (fill.valid() && fill.length() == 1) {
        auto made = CellColumn::make(fill);
        if (!made) return dstd::Unexpected<dstd::Error>(made.error());
        if (made->kind(0) != CellKind::Null) cell = std::move(*made);
    }
    if (!cell) {
        if (!is_integer_number(type)) return taken;
        DFTRACER_UTILS_TRY(Series wide, try_cast(taken, TypeId::Float64));
        if (!wide.valid())
            return invalid_argument<"{}: widening to Float64 failed">(what);
        return wide;
    }
    TypeId target = type;
    if (!fill_fits(type, fill.type(), *cell)) {
        const TypeId common =
            is_integer_number(type) && cell->kind(0) != CellKind::Bool
                ? common_label_type(type, fill.type())
                : TypeId::Unknown;
        if (common == TypeId::Unknown || (cell->kind(0) != CellKind::Int &&
                                          cell->kind(0) != CellKind::Uint &&
                                          cell->kind(0) != CellKind::Float))
            return invalid_argument<
                "{}: a fill value of type {} does not fit a column of type "
                "{}">(what, type_name(fill.type()), type_name(type));
        target = common;
    }
    DFTRACER_UTILS_TRY(const Series base, try_cast(taken, target));
    DFTRACER_UTILS_TRY(const Series value, try_cast(fill, target));
    if (!base.valid() || !value.valid())
        return invalid_argument<"{}: the fill value cannot be converted">(what);
    // A column with no nulls of its own gained exactly the -1 rows, so
    // filling its nulls is the same one pass, with no mask and no spread.
    std::int64_t missing = 0;
    for (const std::int64_t p : pos) missing += p < 0 ? 1 : 0;
    if (base.null_count() == missing && base.type() == value.type()) {
        DFTRACER_UTILS_TRY(
            Series quick, try_series([&] {
                if (base.type() == TypeId::Int64)
                    return base.fillna(cell_i64(value.handle(), 0));
                if (base.type() == TypeId::Float64)
                    return base.fillna(cell_f64(value.handle(), 0));
                return Series{};
            }));
        if (quick.valid() && quick.type() == base.type()) return quick;
    }
    dstd::RawBuffer<std::int64_t> zeros;
    DFTRACER_UTILS_TRY_VOID(zeros.try_resize(pos.size()));
    std::fill_n(zeros.data(), zeros.size(), std::int64_t{0});
    DFTRACER_UTILS_TRY(const Series spread, try_take(*value.handle(), zeros));
    DFTRACER_UTILS_TRY(const Series found, found_mask(pos));
    DFTRACER_UTILS_TRY(Series out,
                       try_series([&] { return base.where(found, spread); }));
    if (!out.valid())
        return invalid_argument<"{}: the fill cannot be applied">(what);
    return out;
}

dstd::Result<dstd::RawBuffer<std::int64_t>> positions_of(const Series& column) {
    dstd::RawBuffer<std::int64_t> out;
    DFTRACER_UTILS_TRY_VOID(
        out.try_resize(static_cast<std::size_t>(column.length())));
    for (std::int64_t i = 0; i < column.length(); ++i)
        out[static_cast<std::size_t>(i)] =
            column.is_null(i) ? -1 : cell_i64(column.handle(), i);
    return out;
}

struct LabelJoin {
    dstd::Vector<dstd::String> names;
    dstd::Vector<Series> levels;
    dstd::RawBuffer<std::int64_t> left;   // row of the left side, or -1
    dstd::RawBuffer<std::int64_t> right;  // row of the right side, or -1
    bool same = false;                    // the labels are equal, rows stay put
    bool left_whole = false;              // `left` is every row in order
};

// The join of two strictly increasing Int64 label columns without nulls by
// one walk over both, or no value when either is not such a column. Outer
// is sorted, Inner and Left keep the order of `a`.
dstd::Result<dstd::Optional<LabelJoin>> merge_join_int64(const Level& la,
                                                         const Level& lb,
                                                         JoinHow how) {
    const Series a = la.column.share();
    const Series b = lb.column.share();
    if (a.type() != TypeId::Int64 || b.type() != TypeId::Int64 ||
        dftracer::utils::dataframe::cell_null_count(*a.handle()) > 0 ||
        dftracer::utils::dataframe::cell_null_count(*b.handle()) > 0)
        return dstd::Optional<LabelJoin>{};
    const std::int64_t na = a.length();
    const std::int64_t nb = b.length();
    auto x = [&](std::int64_t i) {
        return dftracer::utils::dataframe::cell_i64(a.handle(), i);
    };
    auto y = [&](std::int64_t j) {
        return dftracer::utils::dataframe::cell_i64(b.handle(), j);
    };
    for (std::int64_t i = 1; i < na; ++i)
        if (x(i - 1) >= x(i)) return dstd::Optional<LabelJoin>{};
    for (std::int64_t j = 1; j < nb; ++j)
        if (y(j - 1) >= y(j)) return dstd::Optional<LabelJoin>{};
    LabelJoin out;
    dstd::RawBuffer<std::int64_t> labels;
    std::int64_t i = 0;
    std::int64_t j = 0;
    if (how == JoinHow::Left) {
        out.left_whole = true;
        DFTRACER_UTILS_TRY(out.left, run_of_rows(0, na));
        DFTRACER_UTILS_TRY_VOID(
            out.right.try_resize(static_cast<std::size_t>(na)));
        for (; i < na; ++i) {
            while (j < nb && y(j) < x(i)) ++j;
            out.right[static_cast<std::size_t>(i)] =
                j < nb && y(j) == x(i) ? j : -1;
        }
        out.levels.push_back(a.share());
        return dstd::Optional<LabelJoin>(std::move(out));
    }
    const bool outer = how == JoinHow::Outer;
    while (i < na || j < nb) {
        if (labels.size() == labels.capacity()) {
            constexpr std::size_t LEAST = 1024;
            const std::size_t room = std::max(LEAST, 2 * labels.size());
            DFTRACER_UTILS_TRY_VOID(out.left.try_reserve(room));
            DFTRACER_UTILS_TRY_VOID(out.right.try_reserve(room));
            DFTRACER_UTILS_TRY_VOID(labels.try_reserve(room));
        }
        if (j >= nb || (i < na && x(i) < y(j))) {
            if (outer) {
                labels.push_back(x(i));
                out.left.push_back(i);
                out.right.push_back(-1);
            }
            ++i;
        } else if (i >= na || y(j) < x(i)) {
            if (outer) {
                labels.push_back(y(j));
                out.left.push_back(-1);
                out.right.push_back(j);
            }
            ++j;
        } else {
            labels.push_back(x(i));
            out.left.push_back(i);
            out.right.push_back(j);
            ++i;
            ++j;
        }
    }
    DFTRACER_UTILS_TRY(
        BufferView cells,
        try_copy_buffer(labels.data(), labels.size() * sizeof(std::int64_t)));
    out.levels.push_back(flat_over(TypeId::Int64, std::move(cells),
                                   static_cast<std::int64_t>(labels.size())));
    return dstd::Optional<LabelJoin>(std::move(out));
}

// The join of two label sets on their rows: Outer (sorted, nulls last), Inner
// or Left (in the order of `la`). `levels` are the joined label columns.
dstd::Result<LabelJoin> join_rows(dstd::Span<const Level> la,
                                  dstd::Span<const Level> lb, JoinHow how) {
    const std::size_t k = la.size();
    if (k == 1 && (how == JoinHow::Left || how == JoinHow::Inner ||
                   how == JoinHow::Outer)) {
        DFTRACER_UTILS_TRY(auto merged,
                           merge_join_int64(la.front(), lb.front(), how));
        if (merged) return std::move(*merged);
    }
    dstd::Vector<dstd::String> keys;
    DataFrame left;
    DataFrame right;
    add_label_keys(la, lb, keys, left, right);
    DFTRACER_UTILS_TRY(Series rows_a,
                       row_numbers(0, la.front().column.length()));
    DFTRACER_UTILS_TRY(Series rows_b,
                       row_numbers(0, lb.front().column.length()));
    left.names.emplace_back("pa");
    left.columns.push_back(std::move(rows_a));
    right.names.emplace_back("pb");
    right.columns.push_back(std::move(rows_b));
    auto joined = left.join(right, keys, how, "_right", true);
    if (!joined) return joined.error();
    DataFrame result = std::move(*joined);
    if (how == JoinHow::Outer) {
        auto sorted = result.sort_by_multi(keys, false, true);
        if (!sorted) return sorted.error();
        result = std::move(*sorted);
    }
    LabelJoin out;
    for (std::size_t i = 0; i < k; ++i)
        out.levels.push_back(result.columns[i].share());
    DFTRACER_UTILS_TRY(out.left, positions_of(result.columns[k]));
    DFTRACER_UTILS_TRY(out.right, positions_of(result.columns[k + 1]));
    if (how == JoinHow::Left && static_cast<std::int64_t>(out.left.size()) ==
                                    la.front().column.length()) {
        out.left_whole = true;
        for (std::size_t i = 0; i < out.left.size(); ++i)
            if (out.left[i] != static_cast<std::int64_t>(i)) {
                out.left_whole = false;
                break;
            }
    }
    return out;
}

// Joins two label sets as `Series.align(join=how)`: the shared prefix of
// align_labels (the level counts, the common numeric type) and the join.
dstd::Result<LabelJoin> join_labels(dstd::Vector<Level> la,
                                    dstd::Vector<Level> lb, JoinHow how) {
    if (how != JoinHow::Inner && how != JoinHow::Left &&
        how != JoinHow::Right && how != JoinHow::Outer)
        return invalid_argument<
            "align: join must be inner, left, right or outer">();
    if (la.size() != lb.size())
        return invalid_argument<
            "cannot align a row index of {} levels with one of {}">(la.size(),
                                                                    lb.size());
    // A left join keeps the labels of the left side as they are and a right
    // join those of the right side, as pandas 3.1 does. An inner join of
    // several levels keeps the left side's too: pandas takes them from the left
    // index, as its tuple labels have one type. The rest take the common type.
    const bool keep_left =
        how == JoinHow::Left || (how == JoinHow::Inner && la.size() > 1);
    dstd::Vector<Series> kept;
    if (keep_left || how == JoinHow::Right)
        for (const Level& l : keep_left ? la : lb)
            kept.push_back(l.column.share());
    std::size_t bad = 0;
    DFTRACER_UTILS_TRY(const bool can_meet, promote_levels(la, lb, bad));
    if (!can_meet)
        return invalid_argument<
            "cannot align row labels of type {} with labels of type {}">(
            type_name(la[bad].column.type()), type_name(lb[bad].column.type()));
    LabelJoin out;
    for (const Level& l : la) out.names.push_back(l.name);
    DFTRACER_UTILS_TRY(const bool is_same, same_levels(la, lb));
    if (is_same) {
        out.same = true;
        return out;
    }
    auto joined = how == JoinHow::Right ? join_rows(lb, la, JoinHow::Left)
                                        : join_rows(la, lb, how);
    if (!joined) return joined.error();
    joined->names = std::move(out.names);
    if (how == JoinHow::Right) {
        std::swap(joined->left, joined->right);
        joined->left_whole = false;
    }
    const dstd::RawBuffer<std::int64_t>& rows =
        keep_left ? joined->left : joined->right;
    for (std::size_t i = 0; i < kept.size(); ++i) {
        if (joined->levels[i].type() == kept[i].type()) continue;
        if (joined->left_whole) {
            joined->levels[i] = std::move(kept[i]);
            continue;
        }
        DFTRACER_UTILS_TRY(joined->levels[i],
                           try_take(*kept[i].handle(), rows));
        if (!joined->levels[i].valid())
            return invalid_argument<
                "cannot align: the labels cannot be gathered">();
    }
    return joined;
}

dstd::Result<dstd::Vector<Level>> frame_levels(const DataFrame& f) {
    dstd::Vector<Level> out;
    const dstd::Span<const dstd::SharedString> names = f.index_names();
    if (names.empty()) {
        DFTRACER_UTILS_TRY(Series rows, row_numbers(0, f.num_rows()));
        out.push_back({default_level_name(0), std::move(rows)});
        return out;
    }
    for (const dstd::SharedString& n : names)
        out.push_back({dstd::String(dstd::StringView(n)), f.column(n)});
    return out;
}

// The frame `f` on the rows `pos` (-1 a null row), its index columns replaced
// by `levels` named `names`. A level is the first column of its name, so the
// levels go in front when a column of `f` shares the name of one.
dstd::Result<DataFrame> gathered_frame(const DataFrame& f,
                                       dstd::Span<const std::int64_t> pos,
                                       dstd::Span<const dstd::String> names,
                                       dstd::Span<const Series> levels,
                                       const Series& fill) {
    const dstd::Span<const dstd::SharedString> own = f.index_names();
    dstd::Vector<Series> data;
    dstd::Vector<dstd::StringView> data_names;
    dstd::Vector<bool> has_level(own.size(), false);
    for (std::size_t i = 0; i < f.columns.size(); ++i) {
        const auto level = static_cast<std::size_t>(
            std::ranges::find(own, f.names[i]) - own.begin());
        if (level < own.size() && !has_level[level]) {
            has_level[level] = true;
            continue;
        }
        data.push_back(f.columns[i].share());
        data_names.emplace_back(f.names[i]);
    }
    bool is_shared = false;
    for (const dstd::String& n : names) {
        const dstd::StringView name(n);
        if (std::ranges::find(data_names, name) == data_names.end()) continue;
        if (std::ranges::find(own, name) == own.end())
            return invalid_argument<
                "the index column {} is also a column of the frame">(n);
        is_shared = true;
    }
    DFTRACER_UTILS_TRY(
        const dstd::Vector<Series> taken,
        try_take_all(data, pos.data(), static_cast<std::int64_t>(pos.size())));
    DataFrame out;
    dstd::Vector<dstd::StringView> views;
    const auto add_levels = [&] {
        for (std::size_t i = 0; i < names.size(); ++i) {
            out.names.emplace_back(dstd::StringView(names[i]));
            out.columns.push_back(levels[i].share());
            views.emplace_back(names[i]);
        }
    };
    if (is_shared) add_levels();
    for (std::size_t i = 0; i < data.size(); ++i) {
        auto filled = fill_rows(taken[i].share(), pos, fill, data_names[i]);
        if (!filled) return dstd::Unexpected<dstd::Error>(filled.error());
        out.names.emplace_back(data_names[i]);
        out.columns.push_back(std::move(*filled));
    }
    if (!is_shared) add_levels();
    return out.with_index(views);
}

}  // namespace

dstd::Result<Series> Series::reindex(dstd::Span<const Series> keys,
                                     const ReindexOptions& options) const {
    return reindex(keys, options, Series{});
}

dstd::Result<Series> Series::reindex(dstd::Span<const Series> keys,
                                     const ReindexOptions& options,
                                     const Series& fill) const {
    const dstd::Vector<Series> levels = label_levels(*this);
    auto pos = named(
        "reindex",
        reindex_labels(handle_->labels ? &handle_->labels->cache : nullptr,
                       levels, length(), keys, options));
    if (!pos) return pos.error();
    DFTRACER_UTILS_TRY(
        Series taken,
        named("reindex", try_take(*without_index().handle(), *pos)));
    DFTRACER_UTILS_TRY(
        const Series filled,
        named("reindex", fill_rows(std::move(taken), *pos, fill, "reindex")));
    dstd::Vector<dstd::String> names;
    dstd::Vector<dstd::StringView> views;
    const std::int32_t count = static_cast<std::int32_t>(keys.size());
    for (std::int32_t i = 0; i < count; ++i)
        names.push_back(has_index() ? dstd::String(index_name(i))
                                    : default_level_name(i));
    for (const dstd::String& name : names) views.emplace_back(name);
    Series out = filled.rename(handle_->name).with_index(views, keys);
    if (!out.valid())
        return invalid_argument<"reindex: the keys cannot be row labels">();
    return out;
}

dstd::Result<DataFrame> DataFrame::reindex(dstd::Span<const Series> keys,
                                           const ReindexOptions& options,
                                           const Series& fill) const {
    dstd::Vector<Series> levels;
    for (const dstd::SharedString& n : index_names())
        levels.push_back(column(n));
    auto pos = named(
        "reindex", reindex_labels(row_index ? row_index->cache.get() : nullptr,
                                  levels, num_rows(), keys, options));
    if (!pos) return pos.error();
    dstd::Vector<dstd::String> level_names;
    for (std::size_t i = 0; i < keys.size(); ++i)
        level_names.push_back(
            row_index ? dstd::String(dstd::StringView(row_index->names[i]))
                      : default_level_name(static_cast<std::int32_t>(i)));
    return named("reindex",
                 gathered_frame(*this, *pos, level_names, keys, fill));
}

dstd::Result<AlignedSeries> align_labels(const Series& a, const Series& b,
                                         JoinHow how) {
    DFTRACER_UTILS_TRY(dstd::Vector<Level> own, levels_of(a));
    DFTRACER_UTILS_TRY(dstd::Vector<Level> others, levels_of(b));
    const auto joined = join_labels(std::move(own), std::move(others), how);
    if (!joined) return joined.error();
    if (joined->same) {
        // Equal labels of other types stay as each side has them, as in pandas.
        const dstd::Vector<Series> la = label_levels(a);
        const dstd::Vector<Series> lb = label_levels(b);
        for (std::size_t i = 0; i < la.size() && la.size() == lb.size(); ++i)
            if (la[i].type() != lb[i].type())
                return AlignedSeries{a.share(), b.share()};
        return a.has_index() ? AlignedSeries{a.share(), b.with_index_of(a)}
                             : AlignedSeries{a.share(), b.without_index()};
    }
    dstd::Vector<dstd::StringView> views;
    for (const dstd::String& name : joined->names) views.emplace_back(name);
    const auto gathered =
        [&](const Series& s,
            dstd::Span<const std::int64_t> at) -> dstd::Result<Series> {
        DFTRACER_UTILS_TRY(Series taken,
                           try_take(*s.without_index().handle(), at));
        return fill_rows(std::move(taken), at, {}, "align");
    };
    Series left = a.without_index();
    if (!joined->left_whole) {
        DFTRACER_UTILS_TRY(left, gathered(a, joined->left));
    }
    DFTRACER_UTILS_TRY(Series right, gathered(b, joined->right));
    left = left.rename(a.handle()->name).with_index(views, joined->levels);
    right = right.rename(b.handle()->name).with_index(views, joined->levels);
    if (!left.valid() || !right.valid())
        return invalid_argument<"cannot align: the rows cannot be gathered">();
    return AlignedSeries{std::move(left), std::move(right)};
}

namespace {

// A left align of `a` on `b` when both have labels of one type and no null
// label: the rows of `b` for the labels of `a`, through the cached hash of `b`,
// with `a` as it is. No value when it does not apply, or when `b` repeats a
// label (the join meets every row of a repeated label).
dstd::Result<dstd::Optional<AlignedFrames>> left_by_reindex(
    const DataFrame& a, const DataFrame& b, const Series& fill) {
    using Found = dstd::Optional<AlignedFrames>;
    if (a.index_names().empty() || b.index_names().empty()) return Found{};
    DFTRACER_UTILS_TRY(const dstd::Vector<Level> la, frame_levels(a));
    DFTRACER_UTILS_TRY(const dstd::Vector<Level> lb, frame_levels(b));
    if (la.size() != lb.size()) return Found{};
    dstd::Vector<Series> keys;
    dstd::Vector<Series> levels;
    dstd::Vector<dstd::String> names;
    for (std::size_t i = 0; i < la.size(); ++i) {
        if (la[i].column.type() != lb[i].column.type() ||
            la[i].column.null_count() > 0 || lb[i].column.null_count() > 0)
            return Found{};
        keys.push_back(la[i].column.share());
        levels.push_back(lb[i].column.share());
        names.push_back(la[i].name);
    }
    DFTRACER_UTILS_TRY(const bool is_same, same_levels(la, lb));
    if (is_same) return Found{AlignedFrames{a.share(), b.share()}};
    // The join gives the error of another kind.
    const auto not_here = [](const dstd::Error& error) -> dstd::Result<Found> {
        if (error.is(dstd::Condition::OutOfMemory))
            return dstd::Unexpected(error);
        return Found{};
    };
    auto pos = reindex_labels(b.row_index ? b.row_index->cache.get() : nullptr,
                              levels, b.num_rows(), keys, ReindexOptions{});
    if (!pos) return not_here(pos.error());
    auto right = gathered_frame(b, *pos, names, keys, fill);
    if (!right) return not_here(right.error());
    return Found{AlignedFrames{a.share(), std::move(*right)}};
}

}  // namespace

dstd::Result<AlignedFrames> align_rows(const DataFrame& a, const DataFrame& b,
                                       JoinHow how, const Series& fill) {
    if (how == JoinHow::Left) {
        DFTRACER_UTILS_TRY(auto fast, left_by_reindex(a, b, fill));
        if (fast) return std::move(*fast);
    } else if (how == JoinHow::Right) {
        DFTRACER_UTILS_TRY(auto fast, left_by_reindex(b, a, fill));
        if (fast)
            return AlignedFrames{std::move(fast->right), std::move(fast->left)};
    }
    DFTRACER_UTILS_TRY(dstd::Vector<Level> own, frame_levels(a));
    DFTRACER_UTILS_TRY(dstd::Vector<Level> others, frame_levels(b));
    const auto joined = join_labels(std::move(own), std::move(others), how);
    if (!joined) return joined.error();
    if (joined->same) return AlignedFrames{a.share(), b.share()};
    auto right =
        gathered_frame(b, joined->right, joined->names, joined->levels, fill);
    if (!right) return dstd::Unexpected<dstd::Error>(right.error());
    // A left join that kept every row of `a` in order leaves `a` as it is.
    if (joined->left_whole && !a.index_names().empty())
        return AlignedFrames{a.share(), std::move(*right)};
    auto left =
        gathered_frame(a, joined->left, joined->names, joined->levels, fill);
    if (!left) return dstd::Unexpected<dstd::Error>(left.error());
    return AlignedFrames{std::move(*left), std::move(*right)};
}

}  // namespace dftracer::utils::dataframe
