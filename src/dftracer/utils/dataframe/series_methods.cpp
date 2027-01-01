// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/reduce.h>
#include <dftracer/utils/dataframe/kernels/stats.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>

// Out-of-line Series methods over the dftu_series_* C ABI.
namespace dftracer::utils::dataframe {

namespace {

dftu_series* padded(const dftu_series* v, std::int64_t width,
                    dftu_str_side side, dstd::StringView fill) {
    return entry(dftu_series_str_pad, v, width, side, fill.data(),
                 static_cast<std::int32_t>(fill.size()));
}

// The column that the C entry `fn` builds, for a caller that uses it at once:
// a refusal ends the process here, also with a RefusalScope open. It copies
// cells that the caller holds, which are few as a rule.
template <class Entry, class... Args>
Series built(Entry fn, Args... args) {
    const memory::detail::EndingScope ending;
    return Series{fn(args...)};
}

}  // namespace

Series Series::flat(TypeId type, const void* data, std::int64_t n,
                    const std::uint8_t* validity) {
    return built(dftu_series_new_flat, static_cast<dftu_dtype>(type), data, n,
                 validity);
}

Series Series::nulls(TypeId type, std::int64_t n) {
    return or_end([&] { return try_nulls(type, n); });
}

template <class Text>
Series Series::fill_strings(dstd::Span<const Text> values,
                            const std::uint8_t* validity) {
    std::size_t total = 0;
    for (const auto& v : values) total += v.size();
    check_string_bytes(total);
    std::int32_t* offsets = nullptr;
    void* data = nullptr;
    Series out = built(
        dftu_series_new_string_uninit, static_cast<dftu_dtype>(TypeId::String),
        static_cast<std::int64_t>(values.size()),
        static_cast<std::int64_t>(total), validity, &offsets, &data);
    if (!out.valid()) dstd::fatal("String column could not be made");
    auto* bytes = static_cast<char*>(data);
    std::size_t at = 0;
    offsets[0] = 0;
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (!values[i].empty())
            std::memcpy(bytes + at, values[i].data(), values[i].size());
        at += values[i].size();
        offsets[i + 1] = static_cast<std::int32_t>(at);
    }
    return out;
}
template Series Series::fill_strings(dstd::Span<const dstd::String>,
                                     const std::uint8_t*);
template Series Series::fill_strings(dstd::Span<const dstd::StringView>,
                                     const std::uint8_t*);

Series Series::rename(const dstd::SharedString& name) const {
    dftu_series* out = dftu_series_share(handle_);
    if (out != nullptr) out->name = name;
    return Series{out};
}

template <class Op, class... Args>
Series Series::mapped(Op op, Args... args) const {
    return derived(entry(op, handle_, args...));
}

template <class Op>
Series Series::paired(const Series& other, Op op) const {
    if (!has_index() && !other.has_index())
        return derived(entry(op, handle_, other.handle_), other);
    return or_invalid([&]() -> dstd::Result<Series> {
        DFTRACER_UTILS_TRY(const AlignedSeries both,
                           align_labels(*this, other));
        DFTRACER_UTILS_TRY(
            Series out, try_entry(op, both.left.handle_, both.right.handle_));
        return both.left.derived(out.release(), both.right);
    });
}

Series Series::structs_from(dstd::Span<const char* const> names,
                            const std::size_t* lens,
                            dstd::Vector<Series> columns) {
    dstd::Vector<dftu_series*> handles;
    handles.reserve(columns.size());
    for (Series& c : columns) handles.push_back(c.release());
    return Series{
        dftu_series_new_struct(handles.data(), names.data(), lens,
                               static_cast<std::int32_t>(handles.size()))};
}

Series Series::structs(dstd::Span<const dstd::String> names,
                       dstd::Vector<Series> columns) {
    dstd::Vector<const char*> cnames;
    dstd::Vector<std::size_t> lens;
    cnames.reserve(names.size());
    lens.reserve(names.size());
    for (const dstd::String& s : names) {
        cnames.push_back(s.data());
        lens.push_back(s.size());
    }
    return structs_from(cnames, lens.data(), std::move(columns));
}

Series Series::structs(dstd::Span<const dstd::SharedString> names,
                       dstd::Vector<Series> columns) {
    dstd::Vector<const char*> cnames;
    dstd::Vector<std::size_t> lens;
    cnames.reserve(names.size());
    lens.reserve(names.size());
    for (const dstd::SharedString& s : names) {
        cnames.push_back(s.data());
        lens.push_back(s.size());
    }
    return structs_from(cnames, lens.data(), std::move(columns));
}

Series Series::structs(std::initializer_list<const char*> names,
                       dstd::Vector<Series> columns) {
    return structs_from(
        dstd::Span<const char* const>(names.begin(), names.size()), nullptr,
        std::move(columns));
}

DataType Series::data_type() const {
    // A CHUNKED column's chunks and a SELECTION or DICTIONARY's base hold
    // the column's whole type.
    const Encoding e = handle_->encoding;
    if ((e == Encoding::Chunked || e == Encoding::Selection ||
         e == Encoding::Dictionary) &&
        !handle_->nested.empty())
        return Series{new dftu_series(*handle_->nested.front().series)}
            .data_type();
    // The one row of a CONSTANT, so that no other is made for its children.
    if (e == Encoding::Constant)
        return Series{new dftu_series(constant_row(*handle_))}.data_type();
    DataType dt;
    dt.id = type();
    dt.set_time_unit(static_cast<TimeUnit>(dftu_series_time_unit(handle_)));
    const char* tz = dftu_series_timezone(handle_);
    dt.set_timezone(tz ? tz : "");
    dt.set_decimal(dftu_series_decimal_precision(handle_),
                   dftu_series_decimal_scale(handle_));
    dt.set_fixed_size(dftu_series_fixed_size(handle_));
    dt.set_json(dftu_series_is_json(handle_) != 0);
    dt.set_untyped(handle_->params.is_untyped(dt.id) &&
                   null_count() == length());
    const std::int64_t n = num_children();
    for (std::int64_t i = 0; i < n; ++i) {
        Series c = child(i);
        // A struct field name is read whole, as it may hold a NUL byte.
        if (dt.id == TypeId::Struct) {
            dt.fields.push_back(
                Field{handle_->nested[static_cast<std::size_t>(i)].name,
                      c.data_type(), true});
            continue;
        }
        bool default_named =
            dt.id == TypeId::List || dt.id == TypeId::LargeList ||
            dt.id == TypeId::FixedSizeList || dt.id == TypeId::Map;
        dt.fields.push_back(
            Field{default_named ? "item" : "", c.data_type(), true});
    }
    return dt;
}

Series Series::add(const Series& o) const { return paired(o, dftu_series_add); }
Series Series::sub(const Series& o) const { return paired(o, dftu_series_sub); }
Series Series::mul(const Series& o) const { return paired(o, dftu_series_mul); }
Series Series::div(const Series& o) const { return paired(o, dftu_series_div); }

dstd::Result<Scalar> Series::sum() const {
    const dstd::Result<dftu_scalar> r =
        reduction_result(dftu_series_reduce(handle_, DFTU_REDUCE_SUM));
    if (!r) return r.error();
    return Scalar{*r};
}
// The refusal of a type comes first; a column with no valid row then has no
// extreme to give.
static dstd::Result<Scalar> extreme(const Series& s, dftu_series* handle,
                                    dftu_reduce_op op) {
    const dstd::Result<dftu_scalar> r =
        reduction_result(dftu_series_reduce(handle, op));
    if (!r) return r.error();
    if (s.count() == 0) {
        dftu_scalar none{};
        none.kind = DFTU_SCALAR_TAG_NULL;
        return Scalar{none};
    }
    return Scalar{*r};
}
dstd::Result<Scalar> Series::min() const {
    return extreme(*this, handle_, DFTU_REDUCE_MIN);
}
dstd::Result<Scalar> Series::max() const {
    return extreme(*this, handle_, DFTU_REDUCE_MAX);
}
Scalar Series::product() const { return dftu_series_product(handle_); }
Scalar Series::mode() const { return dftu_series_mode(handle_); }
bool Series::all() const { return dftu_series_all(handle_) != 0; }
bool Series::any() const { return dftu_series_any(handle_) != 0; }
std::int64_t Series::arg_min() const { return dftu_series_arg_min(handle_); }
std::int64_t Series::arg_max() const { return dftu_series_arg_max(handle_); }
std::int64_t Series::count() const { return dftu_series_count(handle_); }
dstd::Result<double> Series::mean() const {
    return mean_or(*this, std::nan(""));
}
double Series::variance(bool sample) const {
    return dftu_series_variance(handle_, sample ? 1 : 0);
}
double Series::stddev(bool sample) const {
    return dftu_series_stddev(handle_, sample ? 1 : 0);
}
double Series::skewness() const { return dftu_series_skewness(handle_); }
double Series::kurtosis() const { return dftu_series_kurtosis(handle_); }
double Series::skewness_unbiased() const {
    return dftu_series_skewness_unbiased(handle_);
}
double Series::kurtosis_unbiased() const {
    return dftu_series_kurtosis_unbiased(handle_);
}
double Series::quantile(double q) const {
    return dftu_series_quantile(handle_, q);
}
double Series::quantile(double q, Interpolation interp) const {
    return dftu_series_quantile_interp(handle_, q,
                                       static_cast<dftu_interpolation>(interp));
}
double Series::median() const { return dataframe::median(*this); }
std::int64_t Series::nunique() const { return dftu_series_nunique(handle_); }

Series Series::rank(RankMethod method, bool descending, bool pct) const {
    return mapped(dftu_series_rank, static_cast<dftu_rank_method>(method),
                  (descending ? DFTU_RANK_FLAG_DESCENDING : 0) |
                      (pct ? DFTU_RANK_FLAG_PCT : 0));
}
Series Series::rolling(RollingOp op, std::int64_t window) const {
    return mapped(dftu_series_rolling, window,
                  static_cast<dftu_rolling_op>(op));
}
Series Series::rolling_var(std::int64_t window) const {
    return mapped(dftu_series_rolling_var, window);
}
Series Series::rolling_std(std::int64_t window) const {
    return mapped(dftu_series_rolling_std, window);
}
Series Series::rolling_median(std::int64_t window) const {
    return mapped(dftu_series_rolling_median, window);
}
Series Series::rolling_quantile(std::int64_t window, double q) const {
    return mapped(dftu_series_rolling_quantile, window, q);
}
Series Series::ewm_mean(double alpha) const {
    return mapped(dftu_series_ewm_mean, alpha);
}
Series Series::ewm_std(double alpha) const {
    return mapped(dftu_series_ewm_std, alpha);
}
Series Series::cut(const Series& breaks, std::int32_t flags) const {
    return mapped(dftu_series_cut, breaks.handle_, flags);
}
Series Series::qcut(std::int32_t q) const {
    return mapped(dftu_series_qcut, q);
}
Series Series::search_sorted(const Series& values, bool right) const {
    return Series{entry(dftu_series_search_sorted_side, handle_, values.handle_,
                        right ? 1 : 0)};
}
Series Series::interpolate() const { return mapped(dftu_series_interpolate); }
Scalar Series::dot(const Series& other) const {
    return dftu_series_dot(handle_, other.handle_);
}

Series Series::cast(TypeId target) const {
    return mapped(dftu_series_cast, static_cast<dftu_dtype>(target));
}
Series Series::prim(PrimOp op) const {
    return mapped(dftu_series_prim, static_cast<dftu_prim_op>(op));
}
Series Series::abs() const { return mapped(dftu_series_abs); }
Series Series::clip(Scalar lo, Scalar hi) const {
    return mapped(dftu_series_clip, lo, hi);
}
Series Series::round() const { return mapped(dftu_series_round); }
Series Series::fillna(Scalar fill) const {
    return mapped(dftu_series_fillna, fill);
}
Series Series::fill_nan(Scalar fill) const {
    return mapped(dftu_series_fill_nan, fill);
}
Series Series::cumsum() const { return mapped(dftu_series_cumsum); }
Series Series::cummax() const { return mapped(dftu_series_cummax); }
Series Series::cummin() const { return mapped(dftu_series_cummin); }
Series Series::cum_prod() const { return mapped(dftu_series_cum_prod); }
Series Series::cum_count() const { return mapped(dftu_series_cum_count); }
Series Series::ceil() const { return mapped(dftu_series_ceil); }
Series Series::floor() const { return mapped(dftu_series_floor); }
Series Series::trunc() const { return mapped(dftu_series_trunc); }
Series Series::sign() const { return mapped(dftu_series_sign); }
Series Series::negate() const { return mapped(dftu_series_negate); }
Series Series::diff() const { return mapped(dftu_series_diff); }
Series Series::pct_change() const { return mapped(dftu_series_pct_change); }
Series Series::sqrt() const { return mapped(dftu_series_sqrt); }
Series Series::exp() const { return mapped(dftu_series_exp); }
Series Series::log() const { return mapped(dftu_series_log); }
Series Series::log1p() const { return mapped(dftu_series_log1p); }
Series Series::expm1() const { return mapped(dftu_series_expm1); }
Series Series::sin() const { return mapped(dftu_series_sin); }
Series Series::cos() const { return mapped(dftu_series_cos); }
Series Series::tan() const { return mapped(dftu_series_tan); }
Series Series::cot() const { return mapped(dftu_series_cot); }
Series Series::arcsin() const { return mapped(dftu_series_arcsin); }
Series Series::arccos() const { return mapped(dftu_series_arccos); }
Series Series::arctan() const { return mapped(dftu_series_arctan); }
Series Series::sinh() const { return mapped(dftu_series_sinh); }
Series Series::cosh() const { return mapped(dftu_series_cosh); }
Series Series::tanh() const { return mapped(dftu_series_tanh); }
Series Series::arcsinh() const { return mapped(dftu_series_arcsinh); }
Series Series::arccosh() const { return mapped(dftu_series_arccosh); }
Series Series::arctanh() const { return mapped(dftu_series_arctanh); }
Series Series::cbrt() const { return mapped(dftu_series_cbrt); }
Series Series::log10() const { return mapped(dftu_series_log10); }
Series Series::erf() const { return mapped(dftu_series_erf); }
Series Series::erfc() const { return mapped(dftu_series_erfc); }
Series Series::bitwise_count_ones() const {
    return mapped(dftu_series_bitwise_count_ones);
}
Series Series::bitwise_count_zeros() const {
    return mapped(dftu_series_bitwise_count_zeros);
}
Series Series::bitwise_leading_ones() const {
    return mapped(dftu_series_bitwise_leading_ones);
}
Series Series::bitwise_leading_zeros() const {
    return mapped(dftu_series_bitwise_leading_zeros);
}
Series Series::bitwise_trailing_ones() const {
    return mapped(dftu_series_bitwise_trailing_ones);
}
Series Series::bitwise_trailing_zeros() const {
    return mapped(dftu_series_bitwise_trailing_zeros);
}
Scalar Series::bitwise_and() const { return dftu_series_bitwise_and(handle_); }
Scalar Series::bitwise_or() const { return dftu_series_bitwise_or(handle_); }
Scalar Series::bitwise_xor() const { return dftu_series_bitwise_xor(handle_); }
Series Series::dictionary_encode() const {
    return mapped(dftu_series_dictionary_encode);
}
Series Series::null_mask() const { return mapped(dftu_series_null_mask); }
Series Series::valid_mask() const { return mapped(dftu_series_valid_mask); }
Series Series::na_mask() const { return mapped(dftu_series_na_mask); }
Series Series::notna_mask() const { return mapped(dftu_series_notna_mask); }
Series Series::is_nan() const { return mapped(dftu_series_is_nan); }
Series Series::is_finite() const { return mapped(dftu_series_is_finite); }
Series Series::is_infinite() const { return mapped(dftu_series_is_infinite); }
Series Series::is_unique() const { return mapped(dftu_series_is_unique); }
Series Series::duplicated(std::int32_t keep) const {
    return mapped(dftu_series_duplicated, keep);
}
Series Series::is_duplicated() const {
    return mapped(dftu_series_is_duplicated);
}
bool Series::is_sorted(bool descending) const {
    return dftu_series_is_sorted(handle_, descending ? 1 : 0) != 0;
}
Series Series::is_in(const Series& values) const {
    return mapped(dftu_series_is_in, values.handle_);
}
Series Series::shift(std::int64_t n) const {
    return mapped(dftu_series_shift, n);
}
Series Series::argsort(bool descending, bool nulls_last) const {
    return mapped(dftu_series_argsort_nulls, descending ? 1 : 0,
                  nulls_last ? 1 : 0);
}
Series Series::materialize() const {
    if (!valid()) return Series{};
    return derived(
        or_invalid([&] { return try_materialize(*handle_); }).release());
}
Series Series::where(const Series& mask, const Series& other) const {
    const EntryName entry_name("where");
    if ((has_index() && other.has_index() && !same_labels(*this, other)) ||
        (mask.has_index() && has_index() && !same_labels(*this, mask)) ||
        (mask.has_index() && other.has_index() && !same_labels(other, mask)))
        return Series{};
    // Text of both widths meets at the wide one, as in concat.
    const TypeId kind = narrow_varwidth_type(type());
    if (type() != other.type() && kind == narrow_varwidth_type(other.type()) &&
        (kind == TypeId::String || kind == TypeId::Binary)) {
        if (type() == kind) {
            const Series wide = cast(other.type());
            return wide.valid() ? wide.where(mask, other) : Series{};
        }
        const Series wide = other.cast(type());
        return wide.valid() ? where(mask, wide) : Series{};
    }
    Series out =
        derived(entry(dftu_series_where, mask.handle_, handle_, other.handle_));
    if (out.valid() && !out.has_index()) {
        if (other.has_index())
            out = out.with_index_of(other);
        else if (mask.has_index())
            out = out.with_index_of(mask);
    }
    return out;
}

Series Series::str_eq(dstd::StringView rhs) const {
    return derived(text_entry(dftu_series_str_eq, handle_, rhs));
}
Series Series::str_contains(dstd::StringView needle) const {
    return derived(text_entry(dftu_series_str_contains, handle_, needle));
}
Series Series::str_starts_with(dstd::StringView prefix) const {
    return derived(text_entry(dftu_series_str_starts_with, handle_, prefix));
}
Series Series::str_ends_with(dstd::StringView suffix) const {
    return derived(text_entry(dftu_series_str_ends_with, handle_, suffix));
}
Series Series::str_matches(dstd::StringView pattern) const {
    return derived(text_entry(dftu_series_str_matches, handle_, pattern));
}
Series Series::str_search(dstd::StringView pattern) const {
    return derived(text_entry(dftu_series_str_search, handle_, pattern));
}
Series Series::str_like(dstd::StringView pattern) const {
    return derived(text_entry(dftu_series_str_like, handle_, pattern));
}
Series Series::str_len_bytes() const {
    return mapped(dftu_series_str_len_bytes);
}
Series Series::str_len_chars() const {
    return mapped(dftu_series_str_len_chars);
}
Series Series::str_find(dstd::StringView needle) const {
    return derived(text_entry(dftu_series_str_find, handle_, needle));
}
Series Series::fnv1a() const { return mapped(dftu_series_fnv1a); }
Series Series::hex64_parse() const { return mapped(dftu_series_hex64_parse); }
Series Series::hex64_format() const { return mapped(dftu_series_hex64_format); }
Series Series::to_lowercase() const { return mapped(dftu_series_to_lowercase); }
Series Series::to_uppercase() const { return mapped(dftu_series_to_uppercase); }
Series Series::str_strip() const { return mapped(dftu_series_str_strip); }
Series Series::str_lstrip() const { return mapped(dftu_series_str_lstrip); }
Series Series::str_rstrip() const { return mapped(dftu_series_str_rstrip); }
Series Series::str_replace(dstd::StringView pat, dstd::StringView repl) const {
    return derived(text_entry(dftu_series_str_replace, handle_, pat, repl));
}
Series Series::str_replace_all(dstd::StringView pat,
                               dstd::StringView repl) const {
    return derived(text_entry(dftu_series_str_replace_all, handle_, pat, repl));
}
Series Series::str_slice(std::int64_t start, std::int64_t length) const {
    return mapped(dftu_series_str_slice, start, length);
}
Series Series::str_slice_stop(std::int64_t start, std::int64_t stop) const {
    return mapped(dftu_series_str_slice_stop, start, stop);
}
Series Series::str_pad_start(std::int64_t width, dstd::StringView fill) const {
    return derived(padded(handle_, width, DFTU_STR_SIDE_START, fill));
}
Series Series::str_pad_end(std::int64_t width, dstd::StringView fill) const {
    return derived(padded(handle_, width, DFTU_STR_SIDE_END, fill));
}
Series Series::str_zfill(std::int64_t width) const {
    return mapped(dftu_series_str_zfill, width);
}
Series Series::str_split(dstd::StringView sep, std::int64_t max_splits,
                         bool from_right) const {
    return derived(text_entry(dftu_series_str_split_n, handle_, sep, max_splits,
                              from_right ? 1 : 0));
}
Series Series::str_extract(dstd::StringView pattern, std::int64_t group) const {
    return derived(
        text_entry(dftu_series_str_extract, handle_, pattern, group));
}
Series Series::str_regex_replace(dstd::StringView pattern,
                                 dstd::StringView to) const {
    return derived(
        text_entry(dftu_series_str_regex_replace, handle_, pattern, to));
}
Series Series::list_size() const { return mapped(dftu_series_list_len); }
Series Series::list_get(std::int64_t index) const {
    return mapped(dftu_series_list_get, index);
}
Series Series::list_join(dstd::StringView sep) const {
    return derived(text_entry(dftu_series_list_join, handle_, sep));
}
Series Series::str_case(std::int32_t op) const {
    return mapped(dftu_series_str_case, op);
}
Series Series::str_is(std::int32_t cls) const {
    return mapped(dftu_series_str_is, cls);
}
Series Series::str_count(dstd::StringView pat) const {
    return derived(text_entry(dftu_series_str_count, handle_, pat));
}
Series Series::str_count_matches(dstd::StringView pattern) const {
    return derived(text_entry(dftu_series_str_count_matches, handle_, pattern));
}
Series Series::str_rfind(dstd::StringView needle) const {
    return derived(text_entry(dftu_series_str_rfind, handle_, needle));
}
Series Series::str_remove_prefix(dstd::StringView prefix) const {
    return derived(text_entry(dftu_series_str_remove_prefix, handle_, prefix));
}
Series Series::str_remove_suffix(dstd::StringView suffix) const {
    return derived(text_entry(dftu_series_str_remove_suffix, handle_, suffix));
}
Series Series::str_repeat(std::int64_t n) const {
    return mapped(dftu_series_str_repeat, n);
}
Series Series::str_center(std::int64_t width, dstd::StringView fill) const {
    return derived(padded(handle_, width, DFTU_STR_SIDE_BOTH, fill));
}
Series Series::str_cat(const Series& other) const {
    const EntryName entry_name("str_cat");
    if (has_index() && other.has_index() && !same_labels(*this, other))
        return Series{};
    Series out = mapped(dftu_series_str_cat, other.handle_);
    if (out.valid() && !out.has_index() && other.has_index())
        out = out.with_index_of(other);
    return out;
}
Series Series::str_findall(dstd::StringView pattern, std::int64_t group) const {
    return derived(
        text_entry(dftu_series_str_findall_group, handle_, pattern, group));
}
Series Series::str_partition(dstd::StringView sep, bool from_right) const {
    return derived(text_entry(dftu_series_str_partition, handle_, sep,
                              from_right ? 1 : 0));
}
Series Series::str_normalize(std::int32_t form) const {
    return mapped(dftu_series_str_normalize, form);
}
Series Series::str_translate(const Series& from, const Series& to) const {
    return mapped(dftu_series_str_translate, from.handle_, to.handle_);
}
Series Series::str_wrap(std::int64_t width, std::int32_t flags) const {
    return mapped(dftu_series_str_wrap, width, flags);
}
Series Series::dt_part(std::int32_t part, std::int32_t unit) const {
    return mapped(dftu_series_dt_part, part, unit);
}
Series Series::dt_round(std::int64_t every, std::int32_t mode) const {
    return mapped(dftu_series_dt_round, every, mode);
}
Series Series::dt_format(dstd::StringView fmt, TimeUnit unit) const {
    return derived(text_entry(dftu_series_dt_format, handle_, fmt,
                              static_cast<std::int32_t>(unit)));
}
Series Series::dt_as_unit(TimeUnit unit, std::int32_t mode) const {
    return mapped(dftu_series_dt_as_unit, static_cast<std::int32_t>(unit),
                  mode);
}
Series Series::dt_date() const { return mapped(dftu_series_dt_date); }
Series Series::dt_time() const { return mapped(dftu_series_dt_time); }
Series Series::with_timezone(dstd::StringView tz) const {
    return derived(text_entry(dftu_series_with_timezone, handle_, tz));
}
Series Series::tz_localize(dstd::StringView tz, std::int32_t ambiguous,
                           std::int32_t nonexistent, std::int64_t shift) const {
    return derived(text_entry(dftu_series_tz_localize, handle_, tz, ambiguous,
                              nonexistent, shift));
}
Series Series::floordiv(const Series& other) const {
    return paired(other, dftu_series_floordiv);
}
Series Series::mod(const Series& other) const {
    return paired(other, dftu_series_mod);
}
Series Series::pow(const Series& other) const {
    return paired(other, dftu_series_pow);
}
Series Series::ffill() const { return mapped(dftu_series_ffill); }
Series Series::bfill() const { return mapped(dftu_series_bfill); }

Series Series::logical_and(const Series& o) const {
    return paired(o, [](const dftu_series* a, const dftu_series* b) {
        return dftu_series_logical(a, b, DFTU_LOGICAL_AND);
    });
}
Series Series::logical_or(const Series& o) const {
    return paired(o, [](const dftu_series* a, const dftu_series* b) {
        return dftu_series_logical(a, b, DFTU_LOGICAL_OR);
    });
}
Series Series::logical_not() const { return mapped(dftu_series_logical_not); }

}  // namespace dftracer::utils::dataframe
