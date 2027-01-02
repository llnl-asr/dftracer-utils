// SPDX-License-Identifier: MIT
// Selection / reshape and hash-predicate Series ops that compose the existing
// SIMD primitives (argsort, topk_indices, take, filter) or a single hash pass:
// is_unique/is_duplicated/is_sorted/is_in, drop_nulls, sort, head/tail,
// reverse, shift, top_k/bottom_k, sample. None is a lane kernel: the numeric
// heavy lifting is delegated to argsort/topk_indices (SIMD) and take/filter.

#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/borrowed_inputs.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/compare_simd.h>  // pack_flags
#include <dftracer/utils/dataframe/internal/exact_cells.h>
#include <dftracer/utils/dataframe/internal/float_key.h>
#include <dftracer/utils/dataframe/internal/key_table.h>
#include <dftracer/utils/dataframe/internal/one_tick.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/radix_dedup.h>  // parallel dedup
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/kernels/sort.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <numeric>

namespace dftracer::utils::dataframe {

namespace {

// A bit-packed Bool column from per-row flags (no validity).
dstd::Result<Series> bool_from_flags(const Scratch<char>& flags) {
    const auto n = static_cast<std::int64_t>(flags.size());
    DFTRACER_UTILS_TRY(BufferView packed, try_make_bitmap(n));
    pack_flags({flags.data(), flags.size()}, writable(packed));
    return flat_over(TypeId::Bool, std::move(packed), n);
}

// radix_counts_by over the keys of `m` rows. A view walks its layers on every
// read and the count reads each key three times, so a view's keys are first
// read, in parallel, into one array.
template <class Key, class KeyOf>
dstd::Result<Scratch<std::int64_t>> key_counts(std::int64_t m, bool view,
                                               KeyOf key) {
    if (!view) return radix_counts_by<Key>(m, key);
    DFTRACER_UTILS_TRY(auto keys,
                       Scratch<Key>::try_make(static_cast<std::size_t>(m)));
    parallel_for(m, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t j = b; j < e; ++j)
            keys[static_cast<std::size_t>(j)] = key(j);
    });
    return radix_counts_by<Key>(
        m, [&](std::int64_t j) { return keys[static_cast<std::size_t>(j)]; });
}

// Per-row occurrence count of each row's own value, keyed in the column's
// domain (nulls all share one group, counted separately). Radix-partitioned
// over the non-null rows, mirroring the eager DataFrame dedup helpers.
dstd::Result<Scratch<std::int64_t>> count_values(const Series& v) {
    const std::int64_t n = v.length();
    const dftu_series* h = v.handle();
    const bool is_bytes = value_domain(v.type()) == ValueDomain::Bytes;
    const std::int64_t nullc = cell_null_count(*h);
    const bool has_nulls = nullc > 0;

    dstd::RawBuffer<std::int64_t> nonnull_idx;
    if (has_nulls) {
        DFTRACER_UTILS_TRY_VOID(
            nonnull_idx.try_reserve(static_cast<std::size_t>(n - nullc)));
        for (std::int64_t i = 0; i < n; ++i)
            if (!cell_is_null(h, i)) nonnull_idx.push_back(i);
    }
    const std::int64_t m =
        has_nulls ? static_cast<std::int64_t>(nonnull_idx.size()) : n;
    auto idx_at = [&](std::int64_t j) {
        return has_nulls ? nonnull_idx[static_cast<std::size_t>(j)] : j;
    };

    const bool view = v.encoding() != Encoding::Flat;
    DFTRACER_UTILS_TRY(
        auto sub_counts,
        is_bytes ? key_counts<dstd::StringView>(
                       m, view,
                       [&](std::int64_t j) { return cell_bytes(h, idx_at(j)); })
        : int_kind(physical_type(v.type())) != IntKind::None
            ? key_counts<std::uint64_t>(
                  m, view,
                  [&](std::int64_t j) { return cell_u64(h, idx_at(j)); })
            : key_counts<std::uint64_t>(m, view, [&](std::int64_t j) {
                  // Every NaN is one value and -0.0 is +0.0 (Polars).
                  const double d = cell_f64(h, idx_at(j));
                  if (d != d) return std::uint64_t{0x7ff8000000000000ULL};
                  return std::bit_cast<std::uint64_t>(d == 0.0 ? 0.0 : d);
              }));
    if (!has_nulls) return sub_counts;

    DFTRACER_UTILS_TRY(auto counts, Scratch<std::int64_t>::try_make(
                                        static_cast<std::size_t>(n)));
    const std::int64_t* present = sub_counts.data();
    for (std::int64_t i = 0; i < n; ++i)
        counts[static_cast<std::size_t>(i)] =
            cell_is_null(h, i) ? nullc : *present++;
    return counts;
}

// keep_when_unique: true builds is_unique, false builds is_duplicated.
dstd::Result<Series> occurrence_mask(const Series& v, bool keep_when_unique) {
    if (refuse_nested_value(keep_when_unique ? "is_unique" : "is_duplicated",
                            v.type()))
        return Series{};
    DFTRACER_UTILS_TRY(const auto counts, count_values(v));
    const std::int64_t n = v.length();
    DFTRACER_UTILS_TRY(auto flags,
                       Scratch<char>::try_make(static_cast<std::size_t>(n)));
    parallel_for(n, std::int64_t{1} << 15, [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t i = b; i < e; ++i) {
            const bool unique = counts[static_cast<std::size_t>(i)] == 1;
            flags[static_cast<std::size_t>(i)] =
                (keep_when_unique ? unique : !unique) ? 1 : 0;
        }
    });
    return bool_from_flags(flags);
}

// keep 0: mark every repeat of a value but its first row; 1: but its last row;
// otherwise every row of a repeated value (is_duplicated). A null is one value.
dstd::Result<Series> duplicated_keep(const Series& v, std::int32_t keep) {
    if (keep != 0 && keep != 1) return occurrence_mask(v, false);
    if (refuse_nested_value("duplicated", v.type())) return Series{};
    ValueIds ids;
    const Encoding encoding = v.encoding();
    const dftu_series& h = *v.handle();
    Series flat;
    if (has_constant_layer(h) ||
        ((encoding == Encoding::Selection || encoding == Encoding::Chunked) &&
         !is_string_column(h))) {
        // One copy: value_ids reads no CONSTANT layer and numbers only a FLAT
        // column of numbers in parallel.
        DFTRACER_UTILS_TRY(flat, try_materialize(h));
        if (!flat.valid()) return Series{};
    }
    DFTRACER_UTILS_TRY(const bool has_ids,
                       value_ids(flat.valid() ? *flat.handle() : h, ids));
    if (!has_ids) return Series{};
    const std::int64_t n = v.length();
    RowVector last;
    if (keep == 1) {
        DFTRACER_UTILS_TRY_VOID(last.try_resize(ids.first.size()));
        for (std::int64_t i = 0; i < n; ++i)
            last[static_cast<std::size_t>(
                ids.ids[static_cast<std::size_t>(i)])] = i;
    }
    const RowVector& kept = keep == 0 ? ids.first : last;
    DFTRACER_UTILS_TRY(auto flags,
                       Scratch<char>::try_make(static_cast<std::size_t>(n)));
    for (std::int64_t i = 0; i < n; ++i)
        flags[static_cast<std::size_t>(i)] =
            kept[static_cast<std::size_t>(
                ids.ids[static_cast<std::size_t>(i)])] != i;
    return bool_from_flags(flags);
}

dstd::Result<bool> is_sorted_impl(const Series& v, bool descending) {
    const std::int64_t n = v.length();
    if (n < 2) return true;
    if (refuse_nested_value("is_sorted", v.type())) return false;
    bool simd = false;
    if (v.encoding() == Encoding::Chunked) {
        DFTRACER_UTILS_TRY(const Series flat, try_materialize(*v.handle()));
        return is_sorted_impl(flat, descending);
    }
    if (is_sorted_numeric(*v.handle(), descending, &simd)) return simd;
    // Nulls come last, as argsort puts them; the value under a null is never
    // compared.
    bool null_seen = false;
    for (std::int64_t i = 0; i < n; ++i) {
        if (v.is_null(i)) {
            null_seen = true;
            continue;
        }
        if (null_seen) return false;
        if (i == 0) continue;
        const int cmp = compare_rows(v, i - 1, i);
        if (descending ? cmp < 0 : cmp > 0) return false;
    }
    return true;
}

// Puts `key` into `set`, whose ids do not count.
template <class Key>
dstd::Result<void> add_needle(KeyTable<Key>& set, const Key& key) {
    if (set.try_find_or_add(key, 0) == set.REFUSED) return set.refusal();
    return {};
}

dstd::Result<Series> is_in_strings(const dftu_series& v,
                                   const dftu_series& values) {
    KeyTable<dstd::StringView> set;
    dstd::StringView s;
    for (std::int64_t j = 0; j < values.length; ++j)
        if (str_at(&values, j, s)) DFTRACER_UTILS_TRY_VOID(add_needle(set, s));
    const std::int64_t n = v.length;
    DFTRACER_UTILS_TRY(auto flags,
                       Scratch<char>::try_make(static_cast<std::size_t>(n)));
    Scratch<char> entry_hit;
    DictionaryEntries entries;
    const bool dict = v.encoding == Encoding::Dictionary && v.child();
    if (dict) {
        DFTRACER_UTILS_TRY(entries, dictionary_entries(v));
        DFTRACER_UTILS_TRY(
            entry_hit,
            Scratch<char>::try_make(static_cast<std::size_t>(entries.size), 0));
        entries.for_each_text(*v.child(), 0, entries.size,
                              [&](std::size_t j, dstd::StringView text) {
                                  entry_hit[j] = set.contains(text);
                              });
    }
    constexpr std::int64_t GRAIN = 1 << 15;
    auto probe = [&](std::int64_t b, std::int64_t e) {
        dstd::StringView t;
        const std::int32_t* const codes = entries.codes;
        const dstd::Span<const char> hits(entry_hit.data(), entry_hit.size());
        for (std::int64_t i = b; i < e; ++i) {
            bool hit;
            if (dict) {
                const auto code = static_cast<std::uint32_t>(codes[i]);
                hit = code < hits.size() && hits[code] &&
                      (!v.validity.block() ||
                       ((v.validity.data()[i >> 3] >> (i & 7)) & 1));
            } else {
                hit = str_at(&v, i, t) && set.contains(t);
            }
            flags[static_cast<std::size_t>(i)] = hit ? 1 : 0;
        }
    };
    if (parallel_backend_installed() && n > GRAIN)
        parallel_for(n, GRAIN, probe);
    else
        probe(0, n);
    return bool_from_flags(flags);
}

// One flag per row of `vh`, set where `hit` holds for the row's leaf cell.
template <class Hit>
dstd::Result<Series> leaf_flags(const dftu_series* vh, std::int64_t n,
                                Hit hit) {
    DFTRACER_UTILS_TRY(auto flags,
                       Scratch<char>::try_make(static_cast<std::size_t>(n)));
    char* const out = flags.data();
    constexpr std::int64_t GRAIN = 1 << 15;
    auto probe = [out, vh, &hit](std::int64_t b, std::int64_t e) {
        for (std::int64_t i = b; i < e; ++i) {
            const dftu_series* leaf = vh;
            std::int64_t j = i;
            out[i] = find_leaf(leaf, j) && hit(leaf, j) ? 1 : 0;
        }
    };
    if (parallel_backend_installed() && n > GRAIN)
        parallel_for(n, GRAIN, probe);
    else
        probe(0, n);
    return bool_from_flags(flags);
}

// A number as an is_in key: -0.0 is 0.0 and every NaN is one value.
std::uint64_t number_key(double x) {
    return canonical_f64_bits(std::bit_cast<std::uint64_t>(x));
}

bool is_float_type(TypeId t) {
    return t == TypeId::Float32 || t == TypeId::Float64;
}

// 2^63 and 2^64 as doubles, the ends of the int64 and uint64 ranges.
constexpr double TWO_POW_63 = 9223372036854775808.0;
constexpr double TWO_POW_64 = 18446744073709551616.0;

// Integers on both sides compare exactly: a double key would merge values
// above 2^53, such as 2^63 and 2^63 + 1 in a Uint64 column. A float needle
// against an integer column matches only the integer it equals exactly.
dstd::Result<Series> is_in_integers(const Series& v, const Series& values) {
    KeyTable<std::uint64_t> non_negative;
    KeyTable<std::int64_t> negative;
    const bool v_unsigned = int_kind(v.type()) == IntKind::Unsigned;
    const bool vals_unsigned = int_kind(values.type()) == IntKind::Unsigned;
    const bool vals_float = is_float_type(values.type());
    const dftu_series* vh = v.handle();
    const dftu_series* mh = values.handle();
    for (std::int64_t j = 0; j < values.length(); ++j) {
        if (cell_is_null(mh, j)) continue;
        if (vals_float) {
            const double d = cell_f64(mh, j);
            if (!(d >= -TWO_POW_63 && d < TWO_POW_64) || std::floor(d) != d)
                continue;
            DFTRACER_UTILS_TRY_VOID(
                d < 0
                    ? add_needle(negative, static_cast<std::int64_t>(d))
                    : add_needle(non_negative, static_cast<std::uint64_t>(d)));
            continue;
        }
        if (vals_unsigned) {
            DFTRACER_UTILS_TRY_VOID(add_needle(non_negative, cell_u64(mh, j)));
            continue;
        }
        const std::int64_t x = cell_i64(mh, j);
        DFTRACER_UTILS_TRY_VOID(
            x < 0 ? add_needle(negative, x)
                  : add_needle(non_negative, static_cast<std::uint64_t>(x)));
    }
    return leaf_flags(
        vh, v.length(), [&](const dftu_series* leaf, std::int64_t j) {
            if (v_unsigned) return non_negative.contains(cell_u64(leaf, j));
            const std::int64_t x = cell_i64(leaf, j);
            return x < 0 ? negative.contains(x)
                         : non_negative.contains(static_cast<std::uint64_t>(x));
        });
}

dstd::Result<Series> is_in_impl(const Series& v, const Series& values) {
    if (refuse_nested_value("is_in", v.type())) return Series{};
    // FLAT Float64 with a small needle set: SIMD broadcast-compare.
    {
        const std::int64_t n = v.length();
        DFTRACER_UTILS_TRY(BufferView packed, try_make_bitmap(n));
        if (is_in_f64_simd(*v.handle(), *values.handle(), writable(packed)))
            return flat_over(TypeId::Bool, std::move(packed), n);
    }
    // is_in_strings reads through str_at, which reads no CONSTANT layer; the
    // byte path below does.
    if (is_string_column(*v.handle()) && is_string_column(*values.handle()) &&
        !has_constant_layer(*v.handle()) &&
        !has_constant_layer(*values.handle()))
        return is_in_strings(*v.handle(), *values.handle());
    // A time is its tick, an integer.
    const IntKind v_int = int_kind(physical_type(v.type()));
    const IntKind vals_int = int_kind(physical_type(values.type()));
    if (v_int != IntKind::None &&
        (vals_int != IntKind::None || is_float_type(values.type())))
        return is_in_integers(v, values);
    const bool is_bytes = value_domain(v.type()) == ValueDomain::Bytes;
    const bool v_float = is_float_type(v.type());
    const dftu_series* vh = v.handle();
    const dftu_series* mh = values.handle();
    KeyTable<std::uint64_t> num_set;
    KeyTable<dstd::StringView> str_set;  // views into `values`
    const std::int64_t m = values.length();
    const ValueDomain vals_domain = value_domain(values.type());
    // A fixed-width byte row only means the same value in a needle column of
    // the same type and width.
    const bool vals_bytes = vals_domain == ValueDomain::Bytes &&
                            (narrow_varwidth_type(v.type()) == TypeId::String ||
                             narrow_varwidth_type(v.type()) == TypeId::Binary ||
                             values.data_type() == v.data_type());
    for (std::int64_t j = 0; j < m; ++j) {
        if (cell_is_null(mh, j)) continue;
        if (is_bytes) {
            if (vals_bytes)
                DFTRACER_UTILS_TRY_VOID(add_needle(str_set, cell_bytes(mh, j)));
        } else if (v_float && vals_int == IntKind::Unsigned) {
            // An integer needle matches a float row only when the double
            // holds it exactly.
            const std::uint64_t x = cell_u64(mh, j);
            const double d = static_cast<double>(x);
            if (d < TWO_POW_64 && static_cast<std::uint64_t>(d) == x)
                DFTRACER_UTILS_TRY_VOID(add_needle(num_set, number_key(d)));
        } else if (v_float && vals_int == IntKind::Signed) {
            const std::int64_t x = cell_i64(mh, j);
            const double d = static_cast<double>(x);
            if (d < TWO_POW_63 && static_cast<std::int64_t>(d) == x)
                DFTRACER_UTILS_TRY_VOID(add_needle(num_set, number_key(d)));
        } else if (vals_domain == ValueDomain::Numeric) {
            DFTRACER_UTILS_TRY_VOID(
                add_needle(num_set, number_key(cell_f64(mh, j))));
        }
    }
    return leaf_flags(
        vh, v.length(), [&](const dftu_series* leaf, std::int64_t j) {
            return is_bytes ? str_set.contains(cell_bytes(leaf, j))
                            : num_set.contains(number_key(cell_f64(leaf, j)));
        });
}

std::int64_t clamp_n(std::int64_t n, std::int64_t len) {
    return n < 0 ? 0 : (n > len ? len : n);
}

// A negative source index gathers a null (take's OUTER-fill), so vacated rows
// become null for any column type.
dstd::Result<Series> shift_impl(const Series& v, std::int64_t n) {
    const std::int64_t len = v.length();
    // A fixed-width column shifts as a run of nulls and a slice, joined once:
    // one copy of the values and no list of row numbers.
    if (n != 0 && len > 0 &&
        (is_arithmetic_type(v.type()) || is_temporal_type(v.type()))) {
        // Past either end every row is null; this also keeps -n defined.
        const bool far = n >= len || n <= -len;
        const std::int64_t k = far ? len : (n < 0 ? -n : n);
        DFTRACER_UTILS_TRY(const Series nulls, try_null_column_like(v, k));
        DFTRACER_UTILS_TRY(const Series kept,
                           try_slice(*v.handle(), n > 0 ? 0 : k, len - k));
        if (nulls.valid() && kept.valid()) {
            const Series* parts[2] = {n > 0 ? &nulls : &kept,
                                      n > 0 ? &kept : &nulls};
            dstd::Result<Series> joined = concat_columns(parts);
            if (joined ? joined->encoding() == Encoding::Flat
                       : joined.error().is(dstd::Condition::OutOfMemory))
                return joined;
        }
    }
    const bool far = n >= len || n <= -len;
    dstd::RawBuffer<std::int64_t> idx;
    DFTRACER_UTILS_TRY_VOID(idx.try_resize(static_cast<std::size_t>(len)));
    for (std::int64_t i = 0; i < len; ++i) {
        const std::int64_t s = far ? -1 : i - n;
        idx[static_cast<std::size_t>(i)] = (s >= 0 && s < len) ? s : -1;
    }
    return try_take(*v.handle(), idx);
}

}  // namespace

dstd::Result<dstd::RawBuffer<std::int64_t>> run_of_rows(std::int64_t first,
                                                        std::int64_t n) {
    dstd::RawBuffer<std::int64_t> rows;
    DFTRACER_UTILS_TRY_VOID(rows.try_resize(static_cast<std::size_t>(n)));
    std::iota(rows.begin(), rows.end(), first);
    return rows;
}

dstd::Result<Series> row_numbers(std::int64_t first, std::int64_t n) {
    return try_entry([&] {
        return dftu_int64_column(n, [&](std::int64_t i) { return first + i; });
    });
}

dstd::Result<dstd::RawBuffer<std::int64_t>> reversed_rows(std::int64_t n) {
    dstd::RawBuffer<std::int64_t> rows;
    DFTRACER_UTILS_TRY_VOID(rows.try_resize(static_cast<std::size_t>(n)));
    for (std::int64_t i = 0; i < n; ++i)
        rows[static_cast<std::size_t>(i)] = n - 1 - i;
    return rows;
}

dstd::Result<dstd::RawBuffer<std::int64_t>> sampled_rows(std::int64_t rows,
                                                         std::int64_t n,
                                                         std::uint64_t seed) {
    n = clamp_n(n, rows);
    DFTRACER_UTILS_TRY(auto order, run_of_rows(0, rows));
    auto key = [seed](std::int64_t i) {
        return dstd::hash::splitmix64(static_cast<std::uint64_t>(i) + seed);
    };
    // The n smallest-hash rows are the sample; nth_element partitions in
    // O(rows).
    if (n < rows)
        std::nth_element(
            order.begin(), order.begin() + n, order.end(),
            [&](std::int64_t a, std::int64_t b) { return key(a) < key(b); });
    order.resize(static_cast<std::size_t>(n));
    std::sort(order.begin(), order.end());
    return order;
}

dstd::Result<Series> try_run(const dftu_series& v, std::int64_t first,
                             std::int64_t n,
                             dstd::RawBuffer<std::int64_t>& rows) {
    DFTRACER_UTILS_TRY(Series run, try_slice(v, first, n));
    if (run.valid()) return run;
    if (rows.empty()) {
        DFTRACER_UTILS_TRY(rows, run_of_rows(first, n));
    }
    return try_take(v, rows);
}

// As try_run, with the rows of a SELECTION in the layout of its base.
static dstd::Result<Series> gathered_run(const dftu_series& v,
                                         std::int64_t first, std::int64_t n) {
    dstd::RawBuffer<std::int64_t> rows;
    if (v.encoding != Encoding::Selection) return try_run(v, first, n, rows);
    DFTRACER_UTILS_TRY(rows, run_of_rows(first, n));
    return try_take(v, rows);
}

dstd::Result<Series> try_head(const dftu_series& v, std::int64_t n) {
    return gathered_run(v, 0, clamp_n(n, v.length));
}

dstd::Result<Series> try_tail(const dftu_series& v, std::int64_t n) {
    n = clamp_n(n, v.length);
    return gathered_run(v, v.length - n, n);
}

dstd::Result<Series> try_reverse(const dftu_series& v) {
    DFTRACER_UTILS_TRY(const auto rows, reversed_rows(v.length));
    return try_take(v, rows);
}

dstd::Result<Series> try_sample(const dftu_series& v, std::int64_t n,
                                std::uint64_t seed) {
    if (v.encoding != Encoding::Flat) {
        DFTRACER_UTILS_TRY(const Series flat, try_materialize(v));
        if (!flat.valid()) return Series{};
        return try_sample(*flat.handle(), n, seed);
    }
    DFTRACER_UTILS_TRY(const auto rows, sampled_rows(v.length, n, seed));
    return try_take(v, rows);
}

dstd::Result<Series> try_has_value(const dftu_series& v) {
    const bool by_row = v.rowwise_nulls();
    if (v.validity.block() && !by_row)
        return flat_over(TypeId::Bool, v.validity, v.length);
    DFTRACER_UTILS_TRY(BufferView bits, try_make_bitmap(v.length));
    std::uint8_t* const out = writable(bits);
    if (!by_row) {
        std::memset(out, 0xFF, bits.size());
    } else {
        for (std::int64_t i = 0; i < v.length; ++i)
            if (!dftu_series_is_null(&v, i))
                out[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
    return flat_over(TypeId::Bool, std::move(bits), v.length);
}

dstd::Result<Series> try_drop_nulls(const dftu_series& v) {
    DFTRACER_UTILS_TRY(const Series keep, try_has_value(v));
    return try_filter(v, *keep.handle());
}

static dstd::Result<Series> try_extremes(const Series& v, std::int64_t k,
                                         bool largest) {
    DFTRACER_UTILS_TRY(const Series order, try_topk_indices(v, k, largest));
    if (!order.valid()) return Series{};
    DFTRACER_UTILS_TRY(const Series rows, try_materialize(*order.handle()));
    return try_take(*v.handle(), dstd::Span<const std::int64_t>(
                                     rows.data<std::int64_t>(),
                                     static_cast<std::size_t>(rows.length())));
}

static dstd::Result<Series> try_sort(const Series& v, bool descending,
                                     bool nulls_last) {
    DFTRACER_UTILS_TRY(const Series order,
                       try_argsort(v, descending, nulls_last));
    if (!order.valid()) return Series{};
    return try_take(*v.handle(), dstd::Span<const std::int64_t>(
                                     order.data<std::int64_t>(),
                                     static_cast<std::size_t>(order.length())));
}
}  // namespace dftracer::utils::dataframe

using namespace dftracer::utils::dataframe;

dftu_series* dftu_series_is_unique(const dftu_series* v) {
    return series_entry("is_unique", v, occurrence_mask, true);
}
dftu_series* dftu_series_is_duplicated(const dftu_series* v) {
    return series_entry("is_duplicated", v, occurrence_mask, false);
}
dftu_series* dftu_series_duplicated(const dftu_series* v, std::int32_t keep) {
    return series_entry("duplicated", v, duplicated_keep, keep);
}
std::int32_t dftu_series_is_sorted(const dftu_series* v,
                                   std::int32_t descending) {
    const EntryName entry_name("is_sorted");
    if (!v) return 0;
    DFTU_FLAT_INPUT(v, dftu_series_is_sorted, descending);
    return with_borrowed(v, [&](Series& c) {
        const bool is_sorted =
            or_value(false, [&] { return is_sorted_impl(c, descending != 0); });
        return is_sorted ? 1 : 0;
    });
}
dftu_series* dftu_series_drop_nulls(const dftu_series* v) {
    const EntryName entry_name("drop_nulls");
    if (!v) return nullptr;
    return or_null(try_drop_nulls(*v));
}
dftu_series* dftu_series_is_in(const dftu_series* v,
                               const dftu_series* values) {
    const EntryName entry_name("is_in");
    if (!v || !values || two_kinds_of_time(v->type, values->type))
        return nullptr;
    if (ticks_differ(*v, *values))
        return in_one_tick(*v, *values, dftu_series_is_in);
    DFTU_PER_CHUNK(v, dftu_series_is_in, values);
    return with_borrowed(v, [&](Series& c) {
        return with_borrowed(
            values, [&](Series& cv) { return or_null(is_in_impl(c, cv)); });
    });
}
dftu_series* dftu_series_sort(const dftu_series* v, std::int32_t descending) {
    const EntryName entry_name("sort");
    return dftu_series_sort_nulls(v, descending, 1);
}
dftu_series* dftu_series_sort_nulls(const dftu_series* v,
                                    std::int32_t descending,
                                    std::int32_t nulls_last) {
    const EntryName entry_name("sort");
    if (!v) return nullptr;
    DFTU_FLAT_INPUT(v, dftu_series_sort_nulls, descending, nulls_last);
    return on_borrowed(v, try_sort, descending != 0, nulls_last != 0);
}
dftu_series* dftu_series_head(const dftu_series* v, std::int64_t n) {
    const EntryName entry_name("head");
    if (!v) return nullptr;
    return or_null(try_head(*v, n));
}
dftu_series* dftu_series_tail(const dftu_series* v, std::int64_t n) {
    const EntryName entry_name("tail");
    if (!v) return nullptr;
    return or_null(try_tail(*v, n));
}
dftu_series* dftu_series_reverse(const dftu_series* v) {
    const EntryName entry_name("reverse");
    if (!v) return nullptr;
    return or_null(try_reverse(*v));
}
dftu_series* dftu_series_shift(const dftu_series* v, std::int64_t n) {
    return series_entry("shift", v, shift_impl, n);
}
dftu_series* dftu_series_top_k(const dftu_series* v, std::int64_t k) {
    const EntryName entry_name("top_k");
    if (!v) return nullptr;
    DFTU_FLAT_INPUT(v, dftu_series_top_k, k);
    return on_borrowed(v, try_extremes, k, true);
}
dftu_series* dftu_series_bottom_k(const dftu_series* v, std::int64_t k) {
    const EntryName entry_name("bottom_k");
    if (!v) return nullptr;
    DFTU_FLAT_INPUT(v, dftu_series_bottom_k, k);
    return on_borrowed(v, try_extremes, k, false);
}
dftu_series* dftu_series_sample(const dftu_series* v, std::int64_t n,
                                std::uint64_t seed) {
    const EntryName entry_name("sample");
    if (!v) return nullptr;
    return or_null(try_sample(*v, n, seed));
}
