// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/c_api.h>                 // dftu_series_data
#include <dftracer/utils/dataframe/field_stat.h>            // FieldStat
#include <dftracer/utils/dataframe/internal/borrowed_inputs.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>  // read_f64
#include <dftracer/utils/dataframe/internal/exact_cells.h>
#include <dftracer/utils/dataframe/internal/numeric_dispatch.h>
#include <dftracer/utils/dataframe/internal/one_tick.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/quantile_lerp.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>  // is_string_column
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/kernels/cast.h>            // cast_simd
#include <dftracer/utils/dataframe/kernels/field_stat.h>  // field_stat_reduce
#include <dftracer/utils/dataframe/kernels/filter.h>      // take
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/kernels/running.h>
#include <dftracer/utils/dataframe/kernels/sort.h>  // argsort, parallel_packed_sort
#include <dftracer/utils/dataframe/kernels/stats.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/numbers.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

// Every cell of `c`, a column with no null, as a double into `dst`.
void fill_dense(const dftu_series& c, double* dst) {
    const std::int64_t len = c.length;
    if (c.encoding == Encoding::Flat && c.data.block()) {
        if (c.type == TypeId::Float64) {
            std::memcpy(dst, c.data.data(),
                        static_cast<std::size_t>(len) * sizeof(double));
            return;
        }
        if (cast_simd(static_cast<std::int32_t>(c.type),
                      static_cast<std::int32_t>(TypeId::Float64), c.data.data(),
                      dst, static_cast<std::size_t>(len)))
            return;
    }
    for (std::int64_t i = 0; i < len; ++i) dst[i] = cell_f64(&c, i);
}

// Every cell of `h`, a non-FLAT column with no null, as a double into `dst`:
// chunks fill their own slices in parallel, other layers in row ranges.
void fill_dense_parallel(const dftu_series& h, double* dst) {
    if (h.is_chunked()) {
        const auto* starts =
            reinterpret_cast<const std::int64_t*>(h.data.data());
        parallel_for(static_cast<std::int64_t>(h.nested.size()), 1,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t k = b; k < e; ++k)
                             fill_dense(
                                 *h.nested[static_cast<std::size_t>(k)].series,
                                 dst + starts[k]);
                     });
        return;
    }
    parallel_for(h.length, std::int64_t{1} << 16,
                 [&](std::int64_t b, std::int64_t e) {
                     for (std::int64_t i = b; i < e; ++i)
                         dst[i] = cell_f64(&h, i);
                 });
}

// Non-null values as doubles (moment/quantile stats are numeric). The dense
// (no-null, FLAT) case is a straight widen-to-double over a contiguous buffer,
// so it goes through the SIMD cast fast path (memcpy for Float64, one
// Convert/Promote for Float32/Int32/Int64); only the null-skipping compaction
// path stays scalar.
dstd::Result<dstd::RawBuffer<double>> nonnull_values(const Series& v) {
    const std::int64_t n = v.length();
    const dftu_series& h = *v.handle();
    dstd::RawBuffer<double> out;
    if (n > 0 && v.encoding() == Encoding::Flat && v.null_count() == 0) {
        DFTRACER_UTILS_TRY_VOID(out.try_resize(static_cast<std::size_t>(n)));
        fill_dense(h, out.data());
        return out;
    }
    if (v.encoding() == Encoding::Chunked) {
        // Each chunk takes the fast path of its own encoding; a per-cell walk
        // would search the chunk starts for every row.
        const std::int64_t nulls = cell_null_count(h);
        DFTRACER_UTILS_TRY_VOID(
            out.try_resize(static_cast<std::size_t>(n - nulls)));
        if (nulls == 0) {
            fill_dense_parallel(h, out.data());
            return out;
        }
        double* at = out.data();
        for (const auto& piece : h.nested) {
            const Series chunk{dftu_series_share(piece.series.get())};
            DFTRACER_UTILS_TRY(const auto part, nonnull_values(chunk));
            at = std::copy(part.begin(), part.end(), at);
        }
        return out;
    }
    if (v.encoding() == Encoding::Constant) {
        const std::int64_t present = n - cell_null_count(h);
        if (present == 0) return out;
        std::int64_t first = 0;
        while (cell_is_null(&h, first)) ++first;
        DFTRACER_UTILS_TRY_VOID(
            out.try_resize(static_cast<std::size_t>(present)));
        std::fill(out.begin(), out.end(), cell_f64(&h, first));
        return out;
    }
    // Nulls, or a view: compact per chunk in parallel, then stitch. A flat
    // Float64 / Int64 column reads its buffers directly; the rest goes
    // through the generic cell readers.
    const bool layered = v.encoding() != Encoding::Flat;
    const bool has_nulls = !layered && v.null_count() > 0;
    constexpr std::int64_t GRAIN = std::int64_t{1} << 16;
    const std::int64_t chunks = (n + GRAIN - 1) / GRAIN;
    dstd::Vector<dstd::RawBuffer<double>> parts(
        static_cast<std::size_t>(chunks));
    TaskRefusals refused;
    const std::uint8_t* valid =
        h.encoding == Encoding::Flat && h.validity.block() ? h.validity.data()
                                                           : nullptr;
    const bool flat64 =
        h.encoding == Encoding::Flat && h.data.block() &&
        (v.type() == TypeId::Float64 || v.type() == TypeId::Int64);
    parallel_for(n, GRAIN, [&](std::int64_t b, std::int64_t e) {
        dstd::RawBuffer<double>& part =
            parts[static_cast<std::size_t>(b / GRAIN)];
        // Room for every row, so no push below grows it.
        if (refused.is_set() ||
            !refused.granted(part.try_reserve(static_cast<std::size_t>(e - b))))
            return;
        if (flat64) {
            const auto* d =
                reinterpret_cast<const std::uint8_t*>(h.data.data());
            const bool is_f = v.type() == TypeId::Float64;
            for (std::int64_t i = b; i < e; ++i) {
                if (valid && !((valid[i >> 3] >> (i & 7)) & 1)) continue;
                std::uint64_t bits;
                std::memcpy(&bits, d + static_cast<std::size_t>(i) * 8, 8);
                part.push_back(is_f ? std::bit_cast<double>(bits)
                                    : static_cast<double>(
                                          std::bit_cast<std::int64_t>(bits)));
            }
            return;
        }
        for (std::int64_t i = b; i < e; ++i) {
            if (layered) {
                double x = 0.0;
                if (try_cell_f64(&h, i, x)) part.push_back(x);
            } else if (!has_nulls || !v.is_null(i)) {
                part.push_back(read_f64(v, i));
            }
        }
    });
    DFTRACER_UTILS_TRY_VOID(refused.result());
    dstd::Vector<std::size_t> at(parts.size() + 1, 0);
    for (std::size_t c = 0; c < parts.size(); ++c)
        at[c + 1] = at[c] + parts[c].size();
    DFTRACER_UTILS_TRY_VOID(out.try_resize(at.back()));
    parallel_for(
        static_cast<std::int64_t>(parts.size()), 1,
        [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t c = b; c < e; ++c)
                std::copy(parts[static_cast<std::size_t>(c)].begin(),
                          parts[static_cast<std::size_t>(c)].end(),
                          out.begin() + static_cast<std::ptrdiff_t>(
                                            at[static_cast<std::size_t>(c)]));
        });
    return out;
}

// A reader of `v` for a serial scan: row `i` into `x`, false for a null row. A
// FLAT column tests its bitmap only when it holds a null, and any other layout
// is walked once per row.
auto present_rows(const Series& v) {
    const bool flat = v.encoding() == Encoding::Flat;
    const bool has_nulls = flat && v.null_count() > 0;
    return [&v, h = v.handle(), flat, has_nulls](std::int64_t i, double& x) {
        if (!flat) return try_cell_f64(h, i, x);
        if (has_nulls && v.is_null(i)) return false;
        x = cell_f64(h, i);
        return true;
    };
}

// Whether a type's cells are whole numbers. Two of 64 bits can round to one
// double, so they compare as integers.
bool has_whole_cells(TypeId t) {
    return value_domain(t) == ValueDomain::Numeric && !is_double_decoded(t);
}

// `whole` is has_whole_cells() of the type of `v`, taken once per column.
bool equal_at(const Series& v, bool whole, std::int64_t a, std::int64_t b) {
    const dftu_series* h = v.handle();
    if (whole) return cell_u64(h, a) == cell_u64(h, b);
    switch (value_domain(v.type())) {
        case ValueDomain::Bytes:
            return cell_bytes(h, a) == cell_bytes(h, b);
        case ValueDomain::Numeric:
            return cell_f64(h, a) == cell_f64(h, b);
        case ValueDomain::None:
            dstd::fatal(
                dstd::fmt<"column type '{}' has no comparable per-row value "
                          "(nested type)">(type_name(v.type()))
                    .c_str());
    }
    return false;
}

bool refuse_non_numeric(dstd::StringView op, TypeId t) {
    if (has_numbers(t)) return false;
    DFTRACER_UTILS_LOG_ERROR("{}: no numeric value for type '{}'", op,
                             type_name(t));
    return true;
}

// Whether `v`, reduced to `fs`, has too few valid rows for a variance. The
// rows are counted only below two values, as a count walks a view again.
bool too_few_for_spread(const Series& v, const FieldStat& fs, bool sample) {
    if (fs.n >= 2) return false;
    const std::int64_t n = v.length() - cell_null_count(*v.handle());
    return n == 0 || (sample && n < 2);
}

double spread(const Series& v, dstd::StringView op, bool sample,
              double (FieldStat::*read)(bool) const) {
    if (refuse_non_numeric(op, v.type())) return std::nan("");
    const FieldStat fs = field_stat_reduce(v, 0, v.length());
    if (too_few_for_spread(v, fs, sample)) return std::nan("");
    return (fs.*read)(sample);
}

double shape(const Series& v, dstd::StringView op,
             double (FieldStat::*read)() const) {
    if (refuse_non_numeric(op, v.type())) return std::nan("");
    return (field_stat_reduce(v, 0, v.length()).*read)();
}

}  // namespace

// Decimal128/256 are ValueDomain::Bytes (exact compare needs the scaled
// integer) but read_f64 decodes them to a real number, so they window like
// Float16; every other Bytes/None type has no numeric magnitude to widen.
bool has_numbers(TypeId t) noexcept {
    return value_domain(t) == ValueDomain::Numeric || t == TypeId::Decimal128 ||
           t == TypeId::Decimal256;
}

double variance(const Series& v, bool sample) {
    return spread(v, "variance", sample, &FieldStat::variance);
}

double stddev(const Series& v, bool sample) {
    return spread(v, "stddev", sample, &FieldStat::stddev);
}

double skewness(const Series& v) {
    return shape(v, "skewness", &FieldStat::skewness);
}

double kurtosis(const Series& v) {
    return shape(v, "kurtosis", &FieldStat::kurtosis);
}

double skewness_unbiased(const Series& v) {
    return shape(v, "skewness", &FieldStat::skewness_unbiased);
}

double kurtosis_unbiased(const Series& v) {
    return shape(v, "kurtosis", &FieldStat::kurtosis_unbiased);
}

namespace {

// The values at sorted positions `lo` and `lo + 1` of the non-null cells of
// `x`, found from a sample: the sample's ranks around `lo` give a value range
// that holds both positions with high odds; one pass counts the cells below
// and inside it, and only the inside cells are selected. NaN cells compare
// false, so they fall in neither count and rank above both. False when the
// range misses either position.
// The bracket of sample ranks follows Floyd and Rivest, Algorithm 489 (1975).
template <class T>
bool bracket_order_statistics(const T* x, std::size_t n,
                              const std::uint8_t* validity, std::size_t lo,
                              dstd::Pair<double, double>& out) {
    constexpr std::size_t SAMPLE = 8192;
    constexpr std::int64_t GRAIN = std::int64_t{1} << 16;
    auto valid = [&](std::size_t i) {
        return !validity || ((validity[i >> 3] >> (i & 7)) & 1);
    };
    std::size_t present = n;
    if (validity) {
        present = 0;
        std::size_t i = 0;
        for (; i + 64 <= n; i += 64) {
            std::uint64_t w = 0;
            std::memcpy(&w, validity + (i >> 3), 8);
            present += static_cast<std::size_t>(dstd::bits::popcount_u64(w));
        }
        for (; i < n; ++i) present += valid(i);
    }
    if (lo >= present || present < 2 * SAMPLE) return false;
    dstd::Vector<T> sample;
    sample.reserve(SAMPLE);
    for (std::size_t i = 0; sample.size() < SAMPLE && i < 4 * SAMPLE; ++i) {
        const std::size_t at = dftracer::utils::dstd::hash::splitmix64(i) % n;
        if (!valid(at)) continue;
        if constexpr (std::is_floating_point_v<T>) {
            if (std::isnan(x[at])) return false;
        }
        sample.push_back(x[at]);
    }
    const std::size_t m = sample.size();
    if (m < SAMPLE / 2) return false;
    std::sort(sample.begin(), sample.end());
    const double q =
        (static_cast<double>(lo) + 0.5) / static_cast<double>(present);
    const double margin =
        4.0 * std::sqrt(static_cast<double>(m) * q * (1.0 - q)) + 4.0;
    const double r = q * static_cast<double>(m);
    const auto il = static_cast<std::size_t>(std::max(0.0, r - margin));
    const auto ih = static_cast<std::size_t>(
        std::min(static_cast<double>(m - 1), r + 1.0 + margin));
    const T low = il == 0 ? std::numeric_limits<T>::lowest() : sample[il];
    const T high = ih == m - 1 ? std::numeric_limits<T>::max() : sample[ih];
    const std::size_t chunks = (n + static_cast<std::size_t>(GRAIN) - 1) /
                               static_cast<std::size_t>(GRAIN);
    dstd::Vector<std::size_t> below(chunks, 0), inside(chunks, 0);
    parallel_for(static_cast<std::int64_t>(n), GRAIN,
                 [&](std::int64_t b, std::int64_t e) {
                     std::size_t lt = 0, in = 0;
                     if (!validity) {
                         for (std::int64_t i = b; i < e; ++i) {
                             const T v = x[i];
                             lt += v < low;
                             in += (v >= low) & (v <= high);
                         }
                     } else {
                         for (std::int64_t i = b; i < e; ++i) {
                             const auto si = static_cast<std::size_t>(i);
                             const T v = x[si];
                             const bool ok = valid(si);
                             lt += ok & (v < low);
                             in += ok & (v >= low) & (v <= high);
                         }
                     }
                     const auto c = static_cast<std::size_t>(b) / GRAIN;
                     below[c] = lt;
                     inside[c] = in;
                 });
    std::size_t lt = 0, in = 0;
    for (std::size_t c = 0; c < chunks; ++c) {
        lt += below[c];
        in += inside[c];
    }
    const std::size_t hi = std::min(lo + 1, present - 1);
    if (lt > lo || hi >= lt + in) return false;
    if (low == high) {
        out = {static_cast<double>(low), static_cast<double>(low)};
        return true;
    }
    // With no room the caller takes another way.
    dstd::RawBuffer<T> held;
    if (!held.try_resize(in)) return false;
    dstd::Vector<T*> starts(chunks);
    T* start = held.data();
    for (std::size_t c = 0; c < chunks; ++c) {
        starts[c] = start;
        start += inside[c];
    }
    parallel_for(static_cast<std::int64_t>(n), GRAIN,
                 [&](std::int64_t b, std::int64_t e) {
                     T* to = starts[static_cast<std::size_t>(b) / GRAIN];
                     for (std::int64_t i = b; i < e; ++i) {
                         const auto si = static_cast<std::size_t>(i);
                         const T v = x[si];
                         if (valid(si) && v >= low && v <= high) *to++ = v;
                     }
                 });
    const std::size_t at = lo - lt;
    const auto nth = held.begin() + static_cast<std::ptrdiff_t>(at);
    std::nth_element(held.begin(), nth, held.end());
    const T first = *nth;
    const T second = hi > lo ? *std::min_element(nth + 1, held.end()) : first;
    out = {static_cast<double>(first), static_cast<double>(second)};
    return true;
}

// The values at sorted positions `lo` and `lo + 1` of the non-null cells
// of `x` (`validity` the bitmap, null for none; `lo` counted over non-null
// cells), without sorting: sampled splitters cut the key range into
// buckets, one parallel histogram places the two positions, and only the
// bucket (or two) that holds them is collected and sorted. Falls back to
// a full sort (NaN) when the keys crowd one bucket, or when either position
// ranks among the NaN cells of a float column.
template <class T, class KeyFn>
dstd::Pair<double, double> two_order_statistics(const T* x, std::size_t n,
                                                const std::uint8_t* validity,
                                                std::size_t lo, KeyFn key) {
    if (dstd::Pair<double, double> found;
        bracket_order_statistics(x, n, validity, lo, found))
        return found;
    constexpr std::size_t BUCKETS = 256, OVERSAMPLE = 16;
    constexpr std::int64_t GRAIN = std::int64_t{1} << 16;
    constexpr std::uint16_t NONE = 0xFFFF;
    auto is_null = [&](std::size_t i) {
        return validity && !((validity[i >> 3] >> (i & 7)) & 1);
    };
    dstd::Vector<std::uint64_t> sample;
    sample.reserve(BUCKETS * OVERSAMPLE);
    for (std::size_t i = 0; sample.size() < BUCKETS * OVERSAMPLE; ++i) {
        if (i >= BUCKETS * OVERSAMPLE * 4) return {std::nan(""), std::nan("")};
        const std::size_t at = dftracer::utils::dstd::hash::splitmix64(i) % n;
        if (!is_null(at)) sample.push_back(key(x[at]));
    }
    std::sort(sample.begin(), sample.end());
    dstd::Vector<std::uint64_t> splitters;
    splitters.reserve(BUCKETS - 1);
    for (std::size_t k = 1; k < BUCKETS; ++k)
        splitters.push_back(sample[k * OVERSAMPLE]);
    auto bucket_of = [&](T v) {
        return static_cast<std::size_t>(
            std::upper_bound(splitters.begin(), splitters.end(), key(v)) -
            splitters.begin());
    };
    const std::size_t chunks = (n + static_cast<std::size_t>(GRAIN) - 1) /
                               static_cast<std::size_t>(GRAIN);
    dstd::Vector<std::size_t> hist(chunks * BUCKETS, 0);
    // Each value's bucket, found once. With no room the caller sorts.
    auto buckets = Scratch<std::uint16_t>::try_make(n);
    if (!buckets) return {std::nan(""), std::nan("")};
    Scratch<std::uint16_t>& which = *buckets;
    parallel_for(
        static_cast<std::int64_t>(n), GRAIN,
        [&](std::int64_t b, std::int64_t e) {
            std::size_t* h =
                hist.data() + (static_cast<std::size_t>(b) / GRAIN) * BUCKETS;
            for (std::int64_t i = b; i < e; ++i) {
                const auto si = static_cast<std::size_t>(i);
                if (is_null(si)) {
                    which[si] = NONE;
                    continue;
                }
                const auto w = static_cast<std::uint16_t>(bucket_of(x[si]));
                which[si] = w;
                ++h[w];
            }
        });
    dstd::Vector<std::size_t> start(BUCKETS + 1, 0);
    for (std::size_t k = 0; k < BUCKETS; ++k) {
        std::size_t total = 0;
        for (std::size_t c = 0; c < chunks; ++c) total += hist[c * BUCKETS + k];
        start[k + 1] = start[k] + total;
    }
    const std::size_t present = start[BUCKETS];
    if (lo >= present) return {std::nan(""), std::nan("")};
    // The bucket holding `lo` and the one holding `lo + 1`, which may lie
    // past empty buckets.
    std::size_t b0 = 0;
    while (start[b0 + 1] <= lo) ++b0;
    std::size_t b1 = b0;
    if (lo + 1 < present)
        while (start[b1 + 1] <= lo + 1) ++b1;
    if (start[b1 + 1] - start[b0] > n / 4) return {std::nan(""), std::nan("")};
    dstd::Vector<dstd::RawBuffer<T>> parts(chunks);
    TaskRefusals refused;
    parallel_for(static_cast<std::int64_t>(n), GRAIN,
                 [&](std::int64_t b, std::int64_t e) {
                     dstd::RawBuffer<T>& out =
                         parts[static_cast<std::size_t>(b) / GRAIN];
                     for (std::int64_t i = b; i < e; ++i) {
                         const std::size_t k =
                             which[static_cast<std::size_t>(i)];
                         if (k < b0 || k > b1) continue;
                         const T v = x[static_cast<std::size_t>(i)];
                         if constexpr (std::is_floating_point_v<T>) {
                             if (std::isnan(v)) continue;
                         }
                         if (!refused.push(out, v)) return;
                     }
                 });
    std::size_t values = 0;
    for (const auto& p : parts) values += p.size();
    dstd::RawBuffer<T> held;
    if (refused.is_set() || !held.try_resize(values))
        return {std::nan(""), std::nan("")};
    T* to = held.data();
    for (const auto& p : parts) to = std::copy(p.begin(), p.end(), to);
    std::sort(held.begin(), held.end());
    const std::size_t at = lo - start[b0];
    const std::size_t in_range = start[b1 + 1] - start[b0];
    if (at >= held.size() || (at + 1 < in_range && at + 1 >= held.size()))
        return {std::nan(""), std::nan("")};
    return {
        static_cast<double>(held[at]),
        static_cast<double>(at + 1 < held.size() ? held[at + 1] : held[at])};
}

std::uint64_t sortable_i64(std::int64_t v) {
    return static_cast<std::uint64_t>(v) ^ 0x8000000000000000ULL;
}

}  // namespace

double quantile(const Series& v, double q) {
    return quantile(v, q, Interpolation::Linear);
}

namespace {

dstd::Result<double> quantile_by_rank(const Series& v, double q,
                                      Interpolation interp, QuantileForm form) {
    if (refuse_non_numeric("quantile", v.type()) || std::isnan(q))
        return std::nan("");
    const std::int64_t nulls = cell_null_count(*v.handle());
    const auto n = static_cast<std::size_t>(v.length() - nulls);
    if (n == 0) return std::nan("");
    const QuantileSlot slot = quantile_slot(n, q, interp, form);
    const std::size_t at = slot.one.value_or(slot.lo);
    auto picked = [&](double a, double b) {
        return slot_value(slot, a, slot.lo + 1 < n ? b : a, interp, form);
    };
    // A flat Float64 / Int64 column is read in place, nulls skipped by the
    // bitmap; the bucket pass copies only the bucket the position falls in.
    if (n > (std::size_t{1} << 18) && parallel_backend_installed() &&
        v.encoding() == Encoding::Flat &&
        (v.type() == TypeId::Float64 || v.type() == TypeId::Int64)) {
        const auto total = static_cast<std::size_t>(v.length());
        const std::uint8_t* validity = v.handle()->validity.block()
                                           ? v.handle()->validity.data()
                                           : nullptr;
        auto [a, b] = v.type() == TypeId::Float64
                          ? two_order_statistics(v.data<double>(), total,
                                                 validity, at, sortable_key)
                          : two_order_statistics(v.data<std::int64_t>(), total,
                                                 validity, at, sortable_i64);
        if (!std::isnan(a)) return picked(a, b);
    }
    // The bucket pass and the select need one flat working array, so a column
    // read in place still gets one buffer of its non-null values; with no
    // nulls it is filled in parallel with no zero fill first.
    if (n > (std::size_t{1} << 18) && parallel_backend_installed() &&
        nulls == 0 && v.encoding() != Encoding::Flat) {
        DFTRACER_UTILS_TRY(auto dense, Scratch<double>::try_make(n));
        fill_dense_parallel(*v.handle(), dense.data());
        auto [a, b] =
            two_order_statistics(dense.data(), n, nullptr, at, sortable_key);
        if (!std::isnan(a)) return picked(a, b);
    }
    DFTRACER_UTILS_TRY(auto x, nonnull_values(v));
    const bool is_float = v.type() == TypeId::Float64 ||
                          v.type() == TypeId::Float32 ||
                          v.type() == TypeId::Float16;
    return quantile_of(x, q, interp, is_float, form);
}

}  // namespace

double quantile(const Series& v, double q, Interpolation interp,
                QuantileForm form) {
    return positive_zero(or_value(
        std::nan(""), [&] { return quantile_by_rank(v, q, interp, form); }));
}

namespace {

double quantile_ranked(dstd::Span<double> x, double q, Interpolation interp,
                       bool may_have_nan, QuantileForm form) {
    const std::size_t n = x.size();
    if (n == 0 || std::isnan(q)) return std::nan("");
    const QuantileSlot slot = quantile_slot(n, q, interp, form);
    const std::size_t at = slot.one.value_or(slot.lo);
    // The selection keys a NaN above every number and gives up when a rank
    // falls among the NaN cells, so it needs no scan for one.
    memory::Reservation room;
    if (n > (std::size_t{1} << 18) && parallel_backend_installed()) {
        // It can hold every value twice, and the sample. The sort after it
        // holds one more copy.
        if (memory::explicit_hard_cap() != 0) {
            room = memory::detail::current_pool().try_reserve(
                dstd::bits::mul_sat(n, 3 * sizeof(double)));
            if (!room) return select_quantile(x, q, interp, form);
        }
        auto [a, b] =
            two_order_statistics(x.data(), n, nullptr, at, sortable_key);
        if (!std::isnan(a))
            return slot_value(slot, a, slot.lo + 1 < n ? b : a, interp, form);
    }
    // NaN ranks above every number: sort the numbers and let the ranks past
    // them read NaN, so the sort never compares a NaN.
    const auto is_nan = [](double d) { return d != d; };
    const std::size_t numbers =
        may_have_nan && std::any_of(x.begin(), x.end(), is_nan)
            ? static_cast<std::size_t>(
                  std::partition(x.begin(), x.end(),
                                 [&](double d) { return !is_nan(d); }) -
                  x.begin())
            : n;
    parallel_packed_sort(x.data(), numbers,
                         [](double a, double b) { return a < b; });
    const auto rank = [&](std::size_t i) {
        return i < numbers ? x[i] : std::nan("");
    };
    return slot_value(slot, rank(at), rank(std::min(slot.lo + 1, n - 1)),
                      interp, form);
}

}  // namespace

double quantile_of(dstd::Span<double> x, double q, Interpolation interp,
                   bool may_have_nan, QuantileForm form) {
    return positive_zero(quantile_ranked(x, q, interp, may_have_nan, form));
}

namespace {

// Ranks `t` and, when `two`, `t + 1` of the `m` numbers at `b` (no NaN) into
// `a` and `c`, leaving `b` reordered. A sample brackets the ranks, one pass
// counts the values below the bracket and keeps the few inside it, and only
// those are selected; a bracket that misses the ranks selects in place. Under a
// hard cap the kept values stay within the room they asked for.
void select_ranks(double* b, std::size_t m, std::size_t t, bool two, double& a,
                  double& c) {
    constexpr std::size_t SMALL = 2048, SAMPLE = 256, REACH = 8;
    const std::size_t kept = m / 8 + 64;
    const bool is_capped = memory::explicit_hard_cap() != 0;
    memory::Reservation room;
    if (m >= SMALL && is_capped)
        room =
            memory::detail::current_pool().try_reserve(kept * sizeof(double));
    if (m >= SMALL && (room || !is_capped)) {
        std::array<double, SAMPLE> sample;
        for (std::size_t i = 0; i < SAMPLE; ++i)
            sample[i] = b[i * (m / SAMPLE)];
        std::sort(sample.begin(), sample.end());
        const std::size_t at = t * SAMPLE / m;
        const double low = sample[at > REACH ? at - REACH : 0];
        const double high = sample[std::min(SAMPLE - 1, at + REACH)];
        dstd::Vector<double> inside;
        inside.reserve(kept);
        std::size_t below = 0;
        bool fits = true;
        for (std::size_t i = 0; i < m; ++i) {
            const double v = b[i];
            below += v < low;
            if (v < low || v > high) continue;
            fits = !is_capped || inside.size() < kept;
            if (!fits) break;
            inside.push_back(v);
        }
        const std::size_t last = t + (two ? 1 : 0);
        if (fits && below <= t && last < below + inside.size()) {
            double* const h = inside.data();
            const std::size_t k = t - below;
            std::nth_element(h, h + k, h + inside.size());
            a = h[k];
            c = two ? *std::min_element(h + k + 1, h + inside.size()) : a;
            return;
        }
    }
    std::nth_element(b, b + t, b + m);
    a = b[t];
    c = two ? *std::min_element(b + t + 1, b + m) : a;
}

}  // namespace

double select_quantile(dstd::Span<double> x, double q, Interpolation interp,
                       QuantileForm form) {
    const std::size_t n = x.size();
    if (n == 0 || std::isnan(q)) return std::nan("");
    const QuantileSlot slot = quantile_slot(n, q, interp, form);
    double* const b = x.data();
    // NaN ranks above every number, as in the sorted path.
    const auto numbers = static_cast<std::size_t>(
        std::partition(b, b + n, [](double d) { return d == d; }) - b);
    const std::size_t t = slot.one.value_or(slot.lo);
    if (t >= numbers) return std::nan("");
    const std::size_t hi = std::min(slot.lo + 1, n - 1);
    // The second rank is read only for the two-rank forms; past the numbers
    // it is NaN.
    const bool two = !slot.one && hi != slot.lo && hi < numbers;
    double a = 0.0, c = 0.0;
    select_ranks(b, numbers, t, two, a, c);
    if (hi == slot.lo)
        c = a;
    else if (hi >= numbers)
        c = std::nan("");
    return positive_zero(slot_value(slot, a, c, interp, form));
}

double median(const Series& v) {
    return quantile(v, 0.5, Interpolation::Midpoint, QuantileForm::PandasGroup);
}

std::int64_t nunique(const Series& v) {
    return or_end([&] { return try_nunique(v); });
}

dstd::Result<std::int64_t> try_nunique(const Series& v) {
    if (v.length() == 0) return 0;
    if (refuse_nested_value("nunique", v.type())) return 0;
    // One null counts once: a null dictionary entry is a null row too.
    const std::int64_t null_one = cell_null_count(*v.handle()) > 0 ? 1 : 0;
    std::size_t count = 0;
    DFTRACER_UTILS_TRY(const bool is_short,
                       short_text_distinct(*v.handle(), count));
    if (is_short) return static_cast<std::int64_t>(count) - null_one;
    DFTRACER_UTILS_TRY(const Series f, try_materialize(*v.handle()));
    ValueIds ids;
    DFTRACER_UTILS_TRY_VOID(need_value_ids(*f.handle(), ids));
    return static_cast<std::int64_t>(ids.first.size()) - null_one;
}

// The first row of every distinct value, ascending: one null row stands for
// all the nulls. Every type compares as value_ids does, so a float's -0.0 is
// 0.0 and every NaN is one value (as pandas and Polars key a float).
static dstd::Result<RowVector> distinct_first_rows(const Series& f) {
    ValueIds ids;
    DFTRACER_UTILS_TRY_VOID(need_value_ids(*f.handle(), ids));
    return std::move(ids.first);
}

Series unique(const Series& v, bool maintain_order) {
    return or_end([&] { return try_unique(v, maintain_order); });
}

dstd::Result<Series> try_unique(const Series& v, bool maintain_order) {
    if (refuse_nested_value("unique", v.type())) return Series{};
    DFTRACER_UTILS_TRY(const Series f, try_materialize(*v.handle()));
    DFTRACER_UTILS_TRY(const RowVector firsts, distinct_first_rows(f));
    auto d = try_take_flat(*f.handle(), firsts);
    if (!d || maintain_order) return d;
    return try_series([&] { return d->sort(false, false); });
}

dstd::Result<Series> rank(const Series& v, RankMethod method, bool descending,
                          bool pct) {
    const std::int64_t n = v.length();
    if (refuse_nested_value("rank", v.type())) return Series{};
    const Encoding encoding = v.encoding();
    if (encoding != Encoding::Flat &&
        (encoding == Encoding::Chunked || !is_string_column(*v.handle()) ||
         has_constant_layer(*v.handle()))) {
        // One copy: argsort sorts a flat buffer, so the ties read it too.
        DFTRACER_UTILS_TRY(const Series flat, try_materialize(*v.handle()));
        if (!flat.valid()) return Series{};
        return rank(flat, method, descending, pct);
    }
    const dftu_series* h = v.handle();
    const std::int64_t nulls = cell_null_count(*h);
    const bool has_nulls = nulls > 0;
    // A float NaN is missing like a null: rank the present rows alone (so the
    // pct divisor counts neither) and give the missing rows a null rank.
    if (v.type() == TypeId::Float64 || v.type() == TypeId::Float32 ||
        v.type() == TypeId::Float16) {
        // Room for every row, so no push below grows it.
        RowVector keep;
        DFTRACER_UTILS_TRY_VOID(keep.try_reserve(static_cast<std::size_t>(n)));
        bool has_nan = false;
        for (std::int64_t i = 0; i < n; ++i) {
            if (has_nulls && cell_is_null(h, i)) continue;
            if (std::isnan(cell_f64(h, i))) {
                has_nan = true;
                continue;
            }
            keep.push_back(i);
        }
        if (has_nan) {
            DFTRACER_UTILS_TRY(const Series kept, try_take(*h, keep));
            DFTRACER_UTILS_TRY(const Series ranked,
                               rank(kept, method, descending, pct));
            const double* r = ranked.data<double>();
            DFTRACER_UTILS_TRY(auto out,
                               MarkedColumn<double>::try_make(n, std::nan("")));
            for (std::size_t t = 0; t < keep.size(); ++t) {
                out[keep[t]] = r[t];
                out.mark(keep[t]);
            }
            return std::move(out).finish(TypeId::Float64);
        }
    }
    DFTRACER_UTILS_TRY(auto ranks,
                       MarkedColumn<double>::try_make(n, std::nan("")));
    // Nulls sort last.
    DFTRACER_UTILS_TRY(const Series order, try_argsort(v, descending));
    const std::int64_t* idx = order.data<std::int64_t>();
    const bool whole = has_whole_cells(v.type());
    std::int64_t k = 0, dense = 0;
    while (k < n) {
        std::int64_t i = idx[k];
        if (has_nulls && cell_is_null(h, i)) break;  // nulls keep a NaN rank
        std::int64_t j = k + 1;
        while (j < n) {
            std::int64_t ij = idx[j];
            if (has_nulls && cell_is_null(h, ij)) break;
            if (!equal_at(v, whole, i, ij)) break;
            ++j;
        }
        ++dense;
        for (std::int64_t t = k; t < j; ++t) {
            double r = 0.0;
            switch (method) {
                case RankMethod::Ordinal:
                    r = static_cast<double>(t + 1);
                    break;
                case RankMethod::Min:
                    r = static_cast<double>(k + 1);
                    break;
                case RankMethod::Max:
                    r = static_cast<double>(j);
                    break;
                case RankMethod::Dense:
                    r = static_cast<double>(dense);
                    break;
                case RankMethod::Average:
                    r = static_cast<double>(k + 1 + j) / 2.0;
                    break;
            }
            // A null value has a null rank (pandas and polars both), not a NaN.
            ranks[idx[t]] = r;
            ranks.mark(idx[t]);
        }
        k = j;
    }
    if (pct) {
        // pandas divides a dense rank by the number of distinct values (its
        // largest rank), every other method by the non-null count; either way
        // the largest value ranks 1.0.
        const double divisor = method == RankMethod::Dense
                                   ? static_cast<double>(dense)
                                   : static_cast<double>(n - nulls);
        for (std::int64_t i = 0; i < n; ++i)
            if (!has_nulls || !cell_is_null(h, i)) ranks[i] /= divisor;
    }
    return std::move(ranks).finish(TypeId::Float64);
}

namespace {

// pandas min_periods = window: a window holding a null gives a null. Clears
// the valid bit of every row within `window` of a null input.
void null_windows(const Series& v, std::int64_t nulls, std::int64_t window,
                  std::uint8_t* valid) {
    if (nulls == 0) return;
    const std::int64_t n = v.length();
    // A longer window is as full as this one: never.
    window = std::min(window, n + 1);
    std::int64_t last_null = -window;
    for (std::int64_t i = 0; i < n; ++i) {
        if (cell_is_null(v.handle(), i)) last_null = i;
        if (i - last_null < window)
            valid[i >> 3] &= static_cast<std::uint8_t>(~(1u << (i & 7)));
    }
}

// Every row of `v` as a double, with `nulls` set to its null rows: one copy,
// as the windows index a plain array. A null row is 0, since a NaN or an inf
// under it would stay in a running sum past its window.
dstd::Result<Scratch<double>> window_values(const Series& v,
                                            std::int64_t& nulls) {
    const dftu_series& h = *v.handle();
    DFTRACER_UTILS_TRY(auto out, Scratch<double>::try_make(
                                     static_cast<std::size_t>(h.length)));
    const bool bulk = h.encoding == Encoding::Flat || h.is_chunked();
    if (bulk) {
        nulls = cell_null_count(h);
        if (nulls == 0) {
            if (h.is_chunked())
                fill_dense_parallel(h, out.data());
            else
                fill_dense(h, out.data());
            return out;
        }
    }
    nulls = parallel_reduce<std::int64_t>(
        h.length, std::int64_t{1} << 16, 0,
        [&](std::int64_t b, std::int64_t e) {
            std::int64_t missing = 0;
            for (std::int64_t i = b; i < e; ++i) {
                double x = 0.0;
                missing += !try_cell_f64(&h, i, x);
                out[static_cast<std::size_t>(i)] = x;
            }
            return missing;
        },
        [](std::int64_t a, std::int64_t b) { return a + b; });
    return out;
}

}  // namespace

// Marks every full window (rows [window-1, n)) in `valid`, the bitmap of a
// rolling result with every bit 0. The interior is set a byte at a time.
static void mark_full_windows(std::uint8_t* valid, std::int64_t n,
                              std::int64_t window) {
    const auto set = [&](std::int64_t i) {
        valid[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    };
    std::int64_t i = std::max<std::int64_t>(window - 1, 0);
    for (; i < n && (i & 7); ++i) set(i);
    const std::int64_t full_end = n & ~std::int64_t{7};
    if (i < full_end) {
        std::memset(valid + (i >> 3), 0xFF,
                    static_cast<std::size_t>((full_end - i) / 8));
        i = full_end;
    }
    for (; i < n; ++i) set(i);
}

namespace {

constexpr std::int64_t ROLLING_GRAIN = std::int64_t{1} << 16;

std::int64_t rolling_grain(std::int64_t n, std::int64_t window) {
    return std::max(ROLLING_GRAIN, std::min(window, n) * 4);
}

// Calls emit(i, state) for each full window that ends at a row i, with the
// state that steps::FrameFold gives for its doubles: a stretch ends at each
// multiple of `window`, so the chunks do not change an answer.
template <class State, class Emit>
dstd::Result<void> rolling_fold(const double* p, std::int64_t n,
                                std::int64_t window, Emit&& emit) {
    TaskRefusals refused;
    parallel_for(n, rolling_grain(n, window),
                 [&](std::int64_t b, std::int64_t e) {
                     auto tail = Scratch<State>::try_make(
                         static_cast<std::size_t>(std::min(window, n)));
                     if (!tail) return refused.keep(tail.error());
                     State* const tails = tail->data();
                     for (std::int64_t end = b - b % window; end < e;) {
                         const std::int64_t first =
                             std::max<std::int64_t>(0, end - window + 1);
                         State back;
                         for (std::int64_t i = end; i >= first; --i) {
                             back.add(p[i]);
                             tails[i - first] = back;
                         }
                         if (end >= b && end >= window - 1) emit(end, back);
                         const std::int64_t stop = std::min(e, end + window);
                         State head;
                         for (std::int64_t i = end + 1; i < stop; ++i) {
                             head.add(p[i]);
                             if (i < b || i < window - 1) continue;
                             State all = tails[i - window + 1 - first];
                             all.merge(head);
                             emit(i, all);
                         }
                         end += window;
                     }
                 });
    return refused.result();
}

// The best value of each full window, by the order of the column's values.
template <class T, class Out>
dstd::Result<void> rolling_extreme(const T* p, std::int64_t n,
                                   std::int64_t window, bool smallest,
                                   Out* out) {
    const auto keeps = [&](T back, T x) {
        if constexpr (std::is_same_v<T, double>)
            return steps::beats(back, x, smallest);
        else
            return smallest ? back < x : back > x;
    };
    TaskRefusals refused;
    parallel_for(
        n, rolling_grain(n, window), [&](std::int64_t b, std::int64_t e) {
            steps::SlidingExtreme best;
            for (std::int64_t i = std::max<std::int64_t>(0, b - window + 1);
                 i < e; ++i) {
                best.enter(i, refused, [&](std::int64_t back) {
                    return !keeps(p[back], p[i]);
                });
                best.drop_before(i - window + 1);
                if (best.empty()) return;
                if (i >= b && i >= window - 1) out[i] = p[best.best()];
            }
        });
    return refused.result();
}

// The sum of each full window of integers that ends in [b, e), in 128 bits:
// emit(i, sum).
template <class T, class Emit>
void integer_windows(const T* p, std::int64_t b, std::int64_t e,
                     std::int64_t window, Emit&& emit) {
    const std::int64_t first = std::max<std::int64_t>(0, b - window + 1);
    steps::Wide sum = 0;
    for (std::int64_t i = first; i < e; ++i) {
        sum += static_cast<steps::Wide>(p[i]);
        if (i - window >= first) sum -= static_cast<steps::Wide>(p[i - window]);
        if (i >= b && i >= window - 1) emit(i, sum);
    }
}

// The column that a rolling kernel writes from row `window - 1` on, with a null
// for each row whose window is not full or holds one of the `nulls` of `v`.
template <class T>
dstd::Result<MarkedColumn<T>> rolling_output(const Series& v,
                                             std::int64_t nulls,
                                             std::int64_t window) {
    const std::int64_t n = v.length();
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<T>::try_make(n));
    std::fill_n(out.cells(), std::min(window - 1, n), T{});
    mark_full_windows(out.bits(), n, window);
    null_windows(v, nulls, window, out.bits());
    return out;
}

// The dispatch also builds the float types, which never run here.
template <class T>
    requires std::is_floating_point_v<T>
dstd::Result<Series> rolling_whole(const Series&, std::int64_t, RollingOp) {
    return Series{};
}

// A rolling reduction of an integer column. A sum is an Int64 or a Uint64, and
// one that leaves it is null, as in FRAME_SUM.
template <class T>
    requires std::is_integral_v<T>
dstd::Result<Series> rolling_whole(const Series& v, std::int64_t window,
                                   RollingOp op) {
    const std::int64_t n = v.length();
    const std::int64_t nulls = v.null_count();
    const T* p = v.data<T>();
    if (op == RollingOp::Min || op == RollingOp::Max) {
        DFTRACER_UTILS_TRY(auto out, rolling_output<T>(v, nulls, window));
        DFTRACER_UTILS_TRY_VOID(
            rolling_extreme(p, n, window, op == RollingOp::Min, out.cells()));
        return std::move(out).finish(v.type());
    }
    if (op == RollingOp::Mean) {
        DFTRACER_UTILS_TRY(auto out, rolling_output<double>(v, nulls, window));
        double* const to = out.cells();
        parallel_for(
            n, rolling_grain(n, window), [&](std::int64_t b, std::int64_t e) {
                integer_windows(
                    p, b, e, window, [&](std::int64_t i, steps::Wide sum) {
                        to[i] = rounded_mean(
                            sum, static_cast<std::uint64_t>(window));
                    });
            });
        return std::move(out).finish(TypeId::Float64);
    }
    using Sum =
        std::conditional_t<std::is_signed_v<T>, std::int64_t, std::uint64_t>;
    constexpr bool IS_SIGNED = std::is_signed_v<T>;
    const auto fits = [](steps::Wide sum) {
        return IS_SIGNED ? steps::fits_int64(sum) : steps::fits_uint64(sum);
    };
    DFTRACER_UTILS_TRY(auto out, rolling_output<Sum>(v, nulls, window));
    Sum* const to = out.cells();
    std::uint8_t* const valid = out.bits();
    std::atomic<bool> overflowed{false};
    parallel_for(
        n, rolling_grain(n, window), [&](std::int64_t b, std::int64_t e) {
            integer_windows(
                p, b, e, window, [&](std::int64_t i, steps::Wide sum) {
                    to[i] = static_cast<Sum>(sum);
                    if (!fits(sum) && bit_at(valid, i)) [[unlikely]]
                        overflowed.store(true, std::memory_order_relaxed);
                });
        });
    // On one thread, as rows of one byte of the bitmap can be on two.
    if (overflowed.load(std::memory_order_relaxed))
        integer_windows(p, 0, n, window, [&](std::int64_t i, steps::Wide sum) {
            if (!fits(sum))
                valid[i >> 3] &= static_cast<std::uint8_t>(~(1U << (i & 7)));
        });
    return std::move(out).finish(IS_SIGNED ? TypeId::Int64 : TypeId::Uint64);
}

template <class T>
void rolling_whole_to(const Series& v, std::int64_t window, RollingOp op,
                      dstd::Result<Series>& out) {
    out = rolling_whole<T>(v, window, op);
}

}  // namespace

dstd::Result<Series> rolling(const Series& v, std::int64_t window,
                             RollingOp op) {
    if (refuse_non_numeric("rolling", v.type())) return Series{};
    const std::int64_t n = v.length();
    if (window < 1) window = 1;
    if (is_numeric_dispatchable(v.type()) && !is_float_id(v.type())) {
        Series flat = v.share();
        if (v.encoding() != Encoding::Flat) {
            DFTRACER_UTILS_TRY(flat, try_materialize(*v.handle()));
        }
        if (!flat.valid()) return Series{};
        dstd::Result<Series> out = Series{};
        DFTRACER_UTILS_NUMERIC_DISPATCH(v.type(), rolling_whole_to, flat,
                                        window, op, out)
        return out;
    }

    // A dense FLAT Float64 column is read in place.
    std::int64_t nulls = 0;
    Scratch<double> vals;
    const double* p = nullptr;
    if (n > 0 && v.encoding() == Encoding::Flat &&
        v.type() == TypeId::Float64 && v.null_count() == 0) {
        p = v.data<double>();
    } else {
        DFTRACER_UTILS_TRY(vals, window_values(v, nulls));
        p = vals.data();
    }
    DFTRACER_UTILS_TRY(auto result, rolling_output<double>(v, nulls, window));
    double* const out = result.cells();
    switch (op) {
        case RollingOp::Sum:
            DFTRACER_UTILS_TRY_VOID(rolling_fold<steps::FrameSum>(
                p, n, window, [&](std::int64_t i, const steps::FrameSum& s) {
                    out[i] = s.total();
                }));
            break;
        case RollingOp::Mean:
            DFTRACER_UTILS_TRY_VOID(rolling_fold<steps::FrameSum>(
                p, n, window, [&](std::int64_t i, const steps::FrameSum& s) {
                    out[i] = s.mean(window);
                }));
            break;
        default:
            DFTRACER_UTILS_TRY_VOID(
                rolling_extreme(p, n, window, op == RollingOp::Min, out));
            break;
    }
    return std::move(result).finish(TypeId::Float64);
}

namespace {

// Quantile (linear interpolation between the two nearest ranks) of a scratch
// vector; the caller may leave it unsorted (this sorts in place). NaN if empty.
double quantile_sorted(dstd::Span<double> x, double q) {
    const std::size_t n = x.size();
    if (n == 0) return std::nan("");
    std::sort(x.begin(), x.end());
    if (q <= 0.0) return x.front();
    if (q >= 1.0) return x.back();
    double pos = q * static_cast<double>(n - 1);
    std::size_t lo = static_cast<std::size_t>(pos);
    double frac = pos - static_cast<double>(lo);
    if (lo + 1 >= n) return x[lo];
    return quantile_lerp(x[lo], x[lo + 1], frac);
}

// Materialize each trailing `window` as a scratch vector and reduce it with
// `agg`; the first window-1 rows and every window holding a null are null. Rows
// are independent (each reads only its own trailing window), so above a size
// threshold and with a backend installed the row range fans out through
// parallel_for; the valid mask is filled in bulk first so worker threads only
// ever touch their own disjoint `out` slots.
template <class Agg>
dstd::Result<Series> rolling_window(const Series& v, std::int64_t window,
                                    Agg agg, dstd::StringView op_name) {
    if (refuse_non_numeric(op_name, v.type())) return Series{};
    const std::int64_t n = v.length();
    if (window < 1) window = 1;
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<double>::try_make(n, 0.0));

    std::int64_t nulls = 0;
    DFTRACER_UTILS_TRY(const auto vals, window_values(v, nulls));
    const double* p = vals.data();

    const std::int64_t begin = std::min<std::int64_t>(window - 1, n);
    const std::int64_t rows = n - begin;
    constexpr std::int64_t GRAIN = 1 << 12;
    TaskRefusals refused;
    parallel_for(rows, GRAIN, [&](std::int64_t b, std::int64_t e) {
        if (b >= e || refused.is_set()) return;
        const auto width = static_cast<std::size_t>(window);
        auto held = Scratch<double>::try_make(width);
        if (!held) return refused.keep(held.error());
        for (std::int64_t i = begin + b; i < begin + e; ++i) {
            std::copy_n(p + (i - window + 1), width, held->data());
            out[i] = agg(dstd::Span<double>(held->data(), width));
        }
    });
    DFTRACER_UTILS_TRY_VOID(refused.result());
    mark_full_windows(out.bits(), n, window);
    null_windows(v, nulls, window, out.bits());
    return std::move(out).finish(TypeId::Float64);
}

}  // namespace

namespace {

dstd::Result<Series> rolling_spread(const Series& v, std::int64_t window,
                                    bool root) {
    if (refuse_non_numeric(root ? "rolling_std" : "rolling_var", v.type()))
        return Series{};
    const std::int64_t n = v.length();
    // A window too short for the statistic is null, as polars (pandas: NaN).
    if (window < 2) {
        DFTRACER_UTILS_TRY(auto none, MarkedColumn<double>::try_make(n, 0.0));
        return std::move(none).finish(TypeId::Float64);
    }
    std::int64_t nulls = 0;
    DFTRACER_UTILS_TRY(const auto vals, window_values(v, nulls));
    DFTRACER_UTILS_TRY(auto result, rolling_output<double>(v, nulls, window));
    double* const out = result.cells();
    DFTRACER_UTILS_TRY_VOID(rolling_fold<steps::Spread>(
        vals.data(), n, window, [&](std::int64_t i, const steps::Spread& s) {
            out[i] = root ? std::sqrt(s.variance()) : s.variance();
        }));
    return std::move(result).finish(TypeId::Float64);
}

}  // namespace

dstd::Result<Series> rolling_var(const Series& v, std::int64_t window) {
    return rolling_spread(v, window, false);
}

dstd::Result<Series> rolling_std(const Series& v, std::int64_t window) {
    return rolling_spread(v, window, true);
}

dstd::Result<Series> rolling_median(const Series& v, std::int64_t window) {
    return rolling_window(
        v, window,
        [](dstd::Span<double> w) {
            return quantile_of(w, 0.5, Interpolation::Midpoint, true,
                               QuantileForm::PandasGroup);
        },
        "rolling_median");
}

dstd::Result<Series> rolling_quantile(const Series& v, std::int64_t window,
                                      double q) {
    return rolling_window(
        v, window,
        [q](dstd::Span<double> w) {
            return positive_zero(quantile_sorted(w, q));
        },
        "rolling_quantile");
}

// Two chunk-transform composers shared by the EWM family: `y -> a*y + c`
// applied first, then `y -> a*y + c` applied second, composes to
// `y -> (a1*a2)*y + (a2*c1 + c2)`.
using AffineT = dstd::Pair<double, double>;

static AffineT affine_compose(AffineT lhs, AffineT rhs) {
    return AffineT{lhs.first * rhs.first, rhs.first * lhs.second + rhs.second};
}

// out[i] = a(i)*out[i-1] + c(i), out[0] = c(0), on one thread.
template <class A, class C>
void affine_serial(std::int64_t n, A&& a, C&& c, double* out) {
    double y = c(0);
    out[0] = y;
    for (std::int64_t i = 1; i < n; ++i) {
        y = a(i) * y + c(i);
        out[i] = y;
    }
}

// Starts the scan of the chunk that begins at `b`: `y` is c(0) in the first
// chunk, which also writes out[0], and 0 in any other. Returns the first index
// the chunk still has to scan.
template <class C>
std::int64_t affine_chunk_start(std::int64_t b, C&& c, double* out, double& y) {
    y = (b == 0) ? c(0) : 0.0;
    if (b == 0) out[0] = y;
    return (b == 0) ? 1 : b;
}

// Parallel prefix scan for out[i] = a*out[i-1] + c(i), out[0] = c(0), where
// the coefficient `a` is the same at every step (ewm_mean's recurrence, and
// ewm_std's variance recurrence). Chunks scan locally from seed 0, then a
// single a^k correction folds in the true entering value - cheap because `a`
// never changes within a chunk. A chunk containing index 0 needs no
// correction: c(0) fixes the true value outright, independent of any seed.
template <class C>
void affine_scan_const_a(std::int64_t n, std::int64_t grain, double a, C&& c,
                         double* out) {
    if (n == 0) return;
    if (!parallel_backend_installed() || n <= grain) {
        affine_serial(n, [a](std::int64_t) { return a; }, c, out);
        return;
    }
    parallel_prefix_scan<AffineT>(
        n, grain, AffineT{1.0, 0.0},
        [&](std::int64_t b, std::int64_t e) -> AffineT {
            double y;
            const std::int64_t i0 = affine_chunk_start(b, c, out, y);
            for (std::int64_t i = i0; i < e; ++i) {
                y = a * y + c(i);
                out[i] = y;
            }
            if (b == 0) return AffineT{0.0, y};
            return AffineT{std::pow(a, e - b), y};
        },
        [&](std::int64_t b, std::int64_t e, AffineT offset) {
            if (b == 0) return;
            const double v_pre = offset.second;
            double p = a;
            for (std::int64_t i = b; i < e; ++i) {
                out[i] += p * v_pre;
                p *= a;
            }
        },
        affine_compose);
}

// Parallel prefix scan for out[i] = a(i)*out[i-1] + c(i), out[0] = c(0),
// where the coefficient may vary by index but is known independent of any
// other row's value (ewm_std's running mean, whose coefficient depends only
// on the precomputed cumulative weight). Unlike the constant-a case, a
// single a^k correction does not exist, so each chunk records its per-index
// cumulative product of a(i) in `aprod` for the later correction pass to
// multiply against the true entering value.
template <class A, class C>
void affine_scan_var_a(std::int64_t n, std::int64_t grain, A&& a, C&& c,
                       double* out, double* aprod) {
    if (n == 0) return;
    if (!parallel_backend_installed() || n <= grain) {
        affine_serial(n, a, c, out);
        return;
    }
    parallel_prefix_scan<AffineT>(
        n, grain, AffineT{1.0, 0.0},
        [&](std::int64_t b, std::int64_t e) -> AffineT {
            double y;
            const std::int64_t i0 = affine_chunk_start(b, c, out, y);
            double aacc = 1.0;
            for (std::int64_t i = i0; i < e; ++i) {
                const double ai = a(i);
                y = ai * y + c(i);
                out[i] = y;
                aacc *= ai;
                aprod[i] = aacc;
            }
            if (b == 0) return AffineT{0.0, y};
            return AffineT{aacc, y};
        },
        [&](std::int64_t b, std::int64_t e, AffineT offset) {
            if (b == 0) return;
            const double v_pre = offset.second;
            for (std::int64_t i = b; i < e; ++i) out[i] += aprod[i] * v_pre;
        },
        affine_compose);
}

namespace {

using EwmFill = dstd::Result<void> (*)(const Series& v, double alpha,
                                       MarkedColumn<double>& out);

// The Float64 column of the ewm op `op`, whose rows `fill` sets; they start as
// null.
dstd::Result<Series> ewm_column(dstd::StringView op, const Series& v,
                                double alpha, EwmFill fill) {
    if (refuse_non_numeric(op, v.type())) return Series{};
    DFTRACER_UTILS_TRY(auto out,
                       MarkedColumn<double>::try_make(v.length(), 0.0));
    if (v.length() != 0) DFTRACER_UTILS_TRY_VOID(fill(v, alpha, out));
    return std::move(out).finish(TypeId::Float64);
}

// pandas ewm(adjust=True, ignore_na=False): at row i observation j carries
// weight decay^(i-j) whether or not the rows between were null; a null row
// adds no observation and repeats the previous value; a Float64 column.
dstd::Result<void> fill_ewm_mean(const Series& v, double alpha,
                                 MarkedColumn<double>& out) {
    const std::int64_t n = v.length();
    const auto rows = static_cast<std::size_t>(n);
    const double decay = 1.0 - alpha;
    constexpr std::int64_t GRAIN = 1 << 14;
    const dftu_series* h = v.handle();
    if (parallel_backend_installed() && n > GRAIN && alpha > 0.0 &&
        cell_null_count(*h) == 0) {
        // w_sum[i] = sum_{k=0}^{i} decay^k, a closed form per index, so
        // mean[i] = mean[i-1] * (1 - 1 / w_sum[i]) + x[i] / w_sum[i] is an
        // affine scan with an index-only coefficient.
        DFTRACER_UTILS_TRY(auto w_sum, Scratch<double>::try_make(rows, 1.0));
        parallel_for(n, GRAIN, [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t i = std::max<std::int64_t>(b, 1); i < e; ++i)
                w_sum[static_cast<std::size_t>(i)] =
                    (1.0 - std::pow(decay, i + 1)) / (1.0 - decay);
        });
        DFTRACER_UTILS_TRY(auto aprod, Scratch<double>::try_make(rows, 0.0));
        affine_scan_var_a(
            n, GRAIN,
            [&](std::int64_t i) {
                return 1.0 - 1.0 / w_sum[static_cast<std::size_t>(i)];
            },
            [&](std::int64_t i) {
                return i == 0 ? cell_f64(h, 0)
                              : cell_f64(h, i) /
                                    w_sum[static_cast<std::size_t>(i)];
            },
            out.cells(), aprod.data());
        mark_full_windows(out.bits(), n, 1);
        return {};
    }
    const auto read = present_rows(v);
    double w_sum = 0.0, mean = 0.0;
    for (std::int64_t i = 0; i < n; ++i) {
        w_sum *= decay;
        double x = 0.0;
        if (read(i, x)) {
            w_sum += 1.0;
            mean = w_sum == 1.0 ? x : mean + (x - mean) / w_sum;
        }
        if (w_sum > 0.0) {
            out[i] = mean;
            out.mark(i);
        }
    }
    return {};
}

dstd::Result<void> fill_ewm_std(const Series& v, double alpha,
                                MarkedColumn<double>& out) {
    const std::int64_t n = v.length();
    const auto rows = static_cast<std::size_t>(n);
    // The variance is unchanged by a shift, so run the recurrences on the
    // values minus the first valid one: a running mean of values near 1e9 would
    // lose the digits of a spread of 1 in a single double.
    const dftu_series* h = v.handle();
    const auto read = present_rows(v);
    double x0 = 0.0;
    for (std::int64_t i = 0; i < n; ++i)
        if (read(i, x0)) break;
    // Incremental reliability-weight EW variance: at step i observation j
    // carries weight decay^(i-j). w_sum tracks the total weight, w2_sum the
    // sum of squared weights, and s the weighted sum of squared deviations;
    // the debiased sample variance is s / (w_sum - w2_sum / w_sum).
    const double decay = 1.0 - alpha;
    constexpr std::int64_t GRAIN = 1 << 14;
    // decay == 1 (alpha == 0) breaks the closed-form geometric sum below
    // (division by 1 - decay); that case is rare enough to just run serial.
    if (parallel_backend_installed() && n > GRAIN && alpha > 0.0 &&
        cell_null_count(*h) == 0) {
        // w_sum[i] and w2_sum[i] solve the same two recurrences as below but
        // depend only on i, not on any row's value, so each index is a
        // closed-form geometric sum computable independently in parallel:
        // w_sum[i] = sum_{k=0}^{i} decay^k, w2_sum[i] = sum_{k=0}^{i} decay^2k.
        DFTRACER_UTILS_TRY(auto w_sum, Scratch<double>::try_make(rows, 1.0));
        DFTRACER_UTILS_TRY(auto w2_sum, Scratch<double>::try_make(rows, 1.0));
        const double decay2 = decay * decay;
        parallel_for(n, GRAIN, [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t i = std::max<std::int64_t>(b, 1); i < e; ++i) {
                w_sum[static_cast<std::size_t>(i)] =
                    (1.0 - std::pow(decay, i + 1)) / (1.0 - decay);
                w2_sum[static_cast<std::size_t>(i)] =
                    (1.0 - std::pow(decay2, i + 1)) / (1.0 - decay2);
            }
        });

        // mean[i] = mean[i-1]*(1 - 1/w_sum[i]) + x[i]/w_sum[i]: an affine
        // scan whose coefficient depends only on i (via w_sum), so it runs
        // through the variable-coefficient scan above.
        DFTRACER_UTILS_TRY(auto mean, Scratch<double>::try_make(rows, 0.0));
        DFTRACER_UTILS_TRY(auto aprod, Scratch<double>::try_make(rows, 0.0));
        affine_scan_var_a(
            n, GRAIN,
            [&](std::int64_t i) {
                return 1.0 - 1.0 / w_sum[static_cast<std::size_t>(i)];
            },
            [&](std::int64_t i) {
                return i == 0 ? (cell_f64(h, 0) - x0)
                              : (cell_f64(h, i) - x0) /
                                    w_sum[static_cast<std::size_t>(i)];
            },
            mean.data(), aprod.data());

        // s[i] = decay*s[i-1] + delta*(x[i]-mean[i]), delta = x[i]-mean[i-1]:
        // constant coefficient `decay`, so it reuses the ewm_mean-style scan.
        affine_scan_const_a(
            n, GRAIN, decay,
            [&](std::int64_t i) {
                if (i == 0) return 0.0;
                const double x = (cell_f64(h, i) - x0);
                const double delta = x - mean[static_cast<std::size_t>(i - 1)];
                return delta * (x - mean[static_cast<std::size_t>(i)]);
            },
            out.cells());

        parallel_for(n, GRAIN, [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t i = std::max<std::int64_t>(b, 1); i < e; ++i) {
                const std::size_t ui = static_cast<std::size_t>(i);
                const double denom = w_sum[ui] - w2_sum[ui] / w_sum[ui];
                if (denom > 0.0) {
                    out[i] = std::sqrt(out[i] / denom);
                    out.mark(i);
                } else {
                    out[i] = 0.0;
                }
            }
        });
        return {};
    }
    // The serial scan, null-aware: a null row decays the weights, adds no
    // observation and repeats the previous std.
    double w_sum = 0.0, w2_sum = 0.0, mean = 0.0, s = 0.0;
    bool have = false;
    for (std::int64_t i = 0; i < n; ++i) {
        w_sum *= decay;
        w2_sum *= decay * decay;
        double x = 0.0;
        if (read(i, x)) {
            x -= x0;
            w_sum += 1.0;
            w2_sum += 1.0;
            if (w_sum == 1.0) {
                mean = x;
            } else {
                const double delta = x - mean;
                mean += delta / w_sum;
                s = decay * s + delta * (x - mean);
            }
        }
        const double denom = w_sum - (w_sum > 0.0 ? w2_sum / w_sum : 0.0);
        if (denom > 0.0) {
            out[i] = std::sqrt(s / denom);
            have = true;
        }
        if (have) out.mark(i);
        if (have && denom <= 0.0) out[i] = out[i - 1];
    }
    return {};
}

}  // namespace

dstd::Result<Series> ewm_mean(const Series& v, double alpha) {
    return ewm_column("ewm_mean", v, alpha, fill_ewm_mean);
}

dstd::Result<Series> ewm_std(const Series& v, double alpha) {
    return ewm_column("ewm_std", v, alpha, fill_ewm_std);
}

namespace {

// Whether `a` is less than `b`, exact between an integer and a double; false
// when either is NaN.
template <class A, class B>
bool below(A a, B b) {
    if constexpr (std::is_same_v<A, B>) {
        return a < b;
    } else {
        const auto order = duql::compare_numbers(a, b);
        return order && *order < 0;
    }
}

// The bin of each value: the count of breaks below it (right-closed) or at or
// below it. Values that arrive in ascending order walk one pointer along the
// sorted edges; a value below its predecessor falls back to a binary search.
template <class T, class Edge, class Read>
dstd::Result<Series> cut_with(std::int64_t n, dstd::Span<const Edge> edges,
                              bool right, bool inner, Read read) {
    const std::int64_t nb = static_cast<std::int64_t>(edges.size());
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<std::int32_t>::try_make(n, -1));
    std::int64_t at = 0;
    bool have_prev = false;
    T prev{};
    for (std::int64_t i = 0; i < n; ++i) {
        T x{};
        if (read(i, x)) {
            if (have_prev && x >= prev) {
                if (right)
                    while (at < nb &&
                           below(edges[static_cast<std::size_t>(at)], x))
                        ++at;
                else
                    while (at < nb &&
                           !below(x, edges[static_cast<std::size_t>(at)]))
                        ++at;
            } else {
                auto it = right
                              ? std::lower_bound(edges.begin(), edges.end(), x,
                                                 [](Edge edge, T value) {
                                                     return below(edge, value);
                                                 })
                              : std::upper_bound(edges.begin(), edges.end(), x,
                                                 [](T value, Edge edge) {
                                                     return below(value, edge);
                                                 });
                at = it - edges.begin();
            }
            prev = x;
            have_prev = true;
            std::int32_t bin = static_cast<std::int32_t>(at);
            bool in_range = true;
            if (inner) {
                in_range = bin >= 1 && bin < static_cast<std::int32_t>(nb);
                --bin;
            }
            if (in_range) {
                out[i] = bin;
                out.mark(i);
            }
        }
    }
    return std::move(out).finish(TypeId::Int32);
}

}  // namespace

dstd::Result<Series> cut(const Series& v, const Series& breaks,
                         std::int32_t flags) {
    if (refuse_non_numeric("cut", v.type())) return Series{};
    if ((flags & ~(DFTU_CUT_RIGHT | DFTU_CUT_INNER)) != 0) return Series{};
    const bool right = (flags & DFTU_CUT_RIGHT) != 0;
    const bool inner = (flags & DFTU_CUT_INNER) != 0;
    const std::int64_t nb = breaks.length();
    const dftu_series* h = v.handle();
    const dftu_series* bh = breaks.handle();
    // pandas takes only increasing edges, so a null edge is refused.
    if (cell_null_count(*bh) > 0) {
        DFTRACER_UTILS_LOG_ERROR("cut: a break is null");
        return Series{};
    }
    const std::int64_t n = v.length();
    return with_exact_cells(
        *bh, [&]<class Edge>(Edge, auto read_break) -> dstd::Result<Series> {
            // A copy of the breaks: the binary search needs them sorted.
            DFTRACER_UTILS_TRY(auto edges, Scratch<Edge>::try_make(
                                               static_cast<std::size_t>(nb)));
            for (std::int64_t k = 0; k < nb; ++k)
                read_break(k, edges[static_cast<std::size_t>(k)]);
            std::sort(edges.data(), edges.data() + edges.size());
            const dstd::Span<const Edge> span(edges.data(), edges.size());
            return with_exact_cells(*h, [&]<class T>(T, auto read) {
                return cut_with<T>(n, span, right, inner, read);
            });
        });
}

dstd::Result<Series> qcut(const Series& v, std::int32_t q) {
    if (refuse_non_numeric("qcut", v.type())) return Series{};
    if (q < 1) q = 1;
    DFTRACER_UTILS_TRY(auto vals, nonnull_values(v));
    dstd::RawBuffer<double> edges;
    DFTRACER_UTILS_TRY_VOID(edges.try_reserve(static_cast<std::size_t>(q - 1)));
    for (std::int32_t k = 1; k < q; ++k)
        edges.push_back(quantile_sorted(
            vals, static_cast<double>(k) / static_cast<double>(q)));
    // nonnull_values order does not matter to quantile_sorted (it sorts a
    // copy's contents in place, so successive edges stay consistent).
    std::sort(edges.begin(), edges.end());
    const std::int64_t n = v.length();
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<std::int32_t>::try_make(n, -1));
    const dftu_series* h = v.handle();
    for (std::int64_t i = 0; i < n; ++i) {
        double x = 0.0;
        if (!try_cell_f64(h, i, x)) continue;
        auto it = std::upper_bound(edges.begin(), edges.end(), x);
        out[i] = static_cast<std::int32_t>(it - edges.begin());
        out.mark(i);
    }
    return std::move(out).finish(TypeId::Int32);
}

namespace {

// A cell in sort order: the numbers (rank 0), then NaN, then the nulls, whose
// value is never read.
template <class T>
struct SortKey {
    T value{};
    std::int32_t rank = 0;
};

template <class A, class B>
bool sorts_before(const SortKey<A>& a, const SortKey<B>& b) {
    if (a.rank != b.rank) return a.rank < b.rank;
    return a.rank == 0 && below(a.value, b.value);
}

template <class T, class Read>
SortKey<T> sort_key(Read read, std::int64_t i) {
    SortKey<T> key;
    if (!read(i, key.value))
        key.rank = 2;
    else if (key.value != key.value)
        key.rank = 1;
    return key;
}

}  // namespace

dstd::Result<Series> search_sorted(const Series& v, const Series& values,
                                   bool right) {
    if (refuse_non_numeric("search_sorted", v.type())) return Series{};
    if (refuse_non_numeric("search_sorted", values.type())) return Series{};
    const std::int64_t n = v.length();
    const std::int64_t m = values.length();
    return with_exact_cells(
        *v.handle(), [&]<class T>(T, auto read) -> dstd::Result<Series> {
            // A copy of `v` as keys: the binary searches index one plain array.
            DFTRACER_UTILS_TRY(auto keys, Scratch<SortKey<T>>::try_make(
                                              static_cast<std::size_t>(n)));
            const dstd::Span<SortKey<T>> self(keys.data(), keys.size());
            for (std::int64_t i = 0; i < n; ++i)
                self[static_cast<std::size_t>(i)] = sort_key<T>(read, i);
            return with_exact_cells(
                *values.handle(),
                [&]<class Q>(Q, auto read_needle) -> dstd::Result<Series> {
                    DFTRACER_UTILS_TRY(
                        BufferView cells,
                        try_make_buffer(static_cast<std::size_t>(m) *
                                        sizeof(std::int64_t)));
                    auto* const out =
                        reinterpret_cast<std::int64_t*>(writable(cells));
                    for (std::int64_t k = 0; k < m; ++k) {
                        const SortKey<Q> needle = sort_key<Q>(read_needle, k);
                        const auto it =
                            right
                                ? std::upper_bound(self.begin(), self.end(),
                                                   needle, sorts_before<Q, T>)
                                : std::lower_bound(self.begin(), self.end(),
                                                   needle, sorts_before<T, Q>);
                        out[k] = static_cast<std::int64_t>(it - self.begin());
                    }
                    return flat_over(TypeId::Int64, std::move(cells), m);
                });
        });
}

dstd::Result<Series> interpolate(const Series& v) {
    if (refuse_non_numeric("interpolate", v.type())) return Series{};
    const std::int64_t n = v.length();
    const dftu_series* h = v.handle();
    // Fast path: no nulls -> a plain widening copy.
    if (cell_null_count(*h) == 0) {
        DFTRACER_UTILS_TRY(
            BufferView cells,
            try_make_buffer(static_cast<std::size_t>(n) * sizeof(double)));
        auto* const widened = reinterpret_cast<double*>(writable(cells));
        if (v.is_flat())
            fill_dense(*h, widened);
        else
            fill_dense_parallel(*h, widened);
        return flat_over(TypeId::Float64, std::move(cells), n);
    }
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<double>::try_make(n, 0.0));
    // Collect anchors (non-null rows) first; the null runs between
    // consecutive anchors are then independent of each other, so they can be
    // filled in parallel once the anchor list (and its values) is known.
    RowVector anchors;
    for (std::int64_t i = 0; i < n; ++i) {
        double x = 0.0;
        if (!try_cell_f64(h, i, x)) continue;
        out[i] = x;
        out.mark(i);
        DFTRACER_UTILS_TRY_VOID(anchors.try_push_back(i));
    }
    constexpr std::int64_t INTERPOLATE_GRAIN = 1 << 16;
    const std::int64_t npairs = static_cast<std::int64_t>(anchors.size()) - 1;
    // Fills the null runs of the anchor pairs [b, e), calling mark_row(j) for
    // each row it fills.
    auto fill_pairs = [&](std::int64_t b, std::int64_t e, auto&& mark_row) {
        for (std::int64_t k = b; k < e; ++k) {
            const std::int64_t i0 = anchors[static_cast<std::size_t>(k)];
            const std::int64_t i1 = anchors[static_cast<std::size_t>(k) + 1];
            if (i1 - i0 <= 1) continue;
            const double a = out[i0];
            const double cur = out[i1];
            const double span = static_cast<double>(i1 - i0);
            for (std::int64_t j = i0 + 1; j < i1; ++j) {
                const double t = static_cast<double>(j - i0) / span;
                out[j] = a + (cur - a) * t;
                mark_row(j);
            }
        }
    };
    if (parallel_backend_installed() && npairs > INTERPOLATE_GRAIN) {
        // Two threads filling adjacent runs can land bits in the same
        // validity byte, so bit-sets here must be atomic (a plain `|=` would
        // race).
        std::uint8_t* const bits = out.bits();
        auto amark = [&](std::int64_t i) {
            dstd::bits::set_shared_bits(
                bits[i >> 3], static_cast<std::uint8_t>(1u << (i & 7)));
        };
        parallel_for(
            npairs, INTERPOLATE_GRAIN,
            [&](std::int64_t b, std::int64_t e) { fill_pairs(b, e, amark); });
    } else {
        fill_pairs(0, npairs, [&](std::int64_t i) { out.mark(i); });
    }
    return std::move(out).finish(TypeId::Float64);
}

}  // namespace dftracer::utils::dataframe

using dftracer::utils::dataframe::or_empty;
using dftracer::utils::dataframe::or_null;
using dftracer::utils::dataframe::Series;
using dftracer::utils::dataframe::with_borrowed;

namespace {

// `kernel` on two columns, in one tick first when their units differ. `entry`
// is the C function that called.
template <class Arg>
dftu_series* on_two(
    const dftu_series* v, const dftu_series* other, std::int32_t arg,
    dftu_series* (*entry)(const dftu_series*, const dftu_series*, std::int32_t),
    dftracer::utils::dstd::Result<Series> (*kernel)(const Series&,
                                                    const Series&, Arg)) {
    if (!v || !other) return nullptr;
    if (dftracer::utils::dataframe::ticks_differ(*v, *other))
        return dftracer::utils::dataframe::in_one_tick(*v, *other, entry, arg);
    return with_borrowed(v, [&](const Series& c) {
        return with_borrowed(other, [&](const Series& o) {
            return or_null(kernel(c, o, static_cast<Arg>(arg)));
        });
    });
}

}  // namespace

double dftu_series_variance(const dftu_series* v, std::int32_t sample) {
    if (!v) return 0.0;
    dftracer::utils::dataframe::Series c{const_cast<dftu_series*>(v)};
    double r = dftracer::utils::dataframe::variance(c, sample != 0);
    c.release();
    return r;
}
double dftu_series_stddev(const dftu_series* v, std::int32_t sample) {
    if (!v) return 0.0;
    dftracer::utils::dataframe::Series c{const_cast<dftu_series*>(v)};
    double r = dftracer::utils::dataframe::stddev(c, sample != 0);
    c.release();
    return r;
}
double dftu_series_skewness(const dftu_series* v) {
    if (!v) return 0.0;
    dftracer::utils::dataframe::Series c{const_cast<dftu_series*>(v)};
    double r = dftracer::utils::dataframe::skewness(c);
    c.release();
    return r;
}
double dftu_series_kurtosis(const dftu_series* v) {
    if (!v) return 0.0;
    dftracer::utils::dataframe::Series c{const_cast<dftu_series*>(v)};
    double r = dftracer::utils::dataframe::kurtosis(c);
    c.release();
    return r;
}
double dftu_series_skewness_unbiased(const dftu_series* v) {
    if (!v) return 0.0;
    dftracer::utils::dataframe::Series c{const_cast<dftu_series*>(v)};
    double r = dftracer::utils::dataframe::skewness_unbiased(c);
    c.release();
    return r;
}
double dftu_series_kurtosis_unbiased(const dftu_series* v) {
    if (!v) return 0.0;
    dftracer::utils::dataframe::Series c{const_cast<dftu_series*>(v)};
    double r = dftracer::utils::dataframe::kurtosis_unbiased(c);
    c.release();
    return r;
}
double dftu_series_quantile(const dftu_series* v, double q) {
    const dftracer::utils::dataframe::EntryName entry_name("quantile");
    if (!v) return 0.0;
    dftracer::utils::dataframe::Series c{const_cast<dftu_series*>(v)};
    double r = dftracer::utils::dataframe::quantile(c, q);
    c.release();
    return r;
}
double dftu_series_quantile_interp(const dftu_series* v, double q,
                                   dftu_interpolation interp) {
    const dftracer::utils::dataframe::EntryName entry_name("quantile");
    if (!v) return 0.0;
    if (interp < DFTU_INTERP_LINEAR || interp > DFTU_INTERP_MIDPOINT)
        return std::nan("");
    dftracer::utils::dataframe::Series c{const_cast<dftu_series*>(v)};
    double r = dftracer::utils::dataframe::quantile(
        c, q, static_cast<dftracer::utils::dataframe::Interpolation>(interp));
    c.release();
    return r;
}
std::int64_t dftu_series_nunique(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("nunique");
    if (!v) return 0;
    return with_borrowed(v, [](const Series& c) {
        return dftracer::utils::dataframe::or_value(std::int64_t{0}, [&] {
            return dftracer::utils::dataframe::try_nunique(c);
        });
    });
}
dftu_series* dftu_series_unique(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("unique");
    if (!v) return nullptr;
    const Series present =
        or_empty(dftracer::utils::dataframe::try_drop_nulls(*v));
    if (!present.valid()) return nullptr;
    return or_null(dftracer::utils::dataframe::try_unique(present, false));
}
dftu_series* dftu_series_unique_nulls(const dftu_series* v,
                                      std::int32_t maintain_order) {
    return series_entry("unique", v, dftracer::utils::dataframe::try_unique,
                        maintain_order != 0);
}
dftu_series* dftu_series_rank(const dftu_series* v, dftu_rank_method method,
                              std::int32_t flags) {
    return series_entry(
        "rank", v, dftracer::utils::dataframe::rank,
        static_cast<dftracer::utils::dataframe::RankMethod>(method),
        (flags & DFTU_RANK_FLAG_DESCENDING) != 0,
        (flags & DFTU_RANK_FLAG_PCT) != 0);
}
dftu_series* dftu_series_rolling(const dftu_series* v, std::int64_t window,
                                 dftu_rolling_op op) {
    return series_entry("rolling", v, dftracer::utils::dataframe::rolling,
                        window,
                        static_cast<dftracer::utils::dataframe::RollingOp>(op));
}
dftu_series* dftu_series_rolling_var(const dftu_series* v,
                                     std::int64_t window) {
    return series_entry("rolling_var", v,
                        dftracer::utils::dataframe::rolling_var, window);
}
dftu_series* dftu_series_rolling_std(const dftu_series* v,
                                     std::int64_t window) {
    return series_entry("rolling_std", v,
                        dftracer::utils::dataframe::rolling_std, window);
}
dftu_series* dftu_series_rolling_median(const dftu_series* v,
                                        std::int64_t window) {
    return series_entry("rolling_median", v,
                        dftracer::utils::dataframe::rolling_median, window);
}
dftu_series* dftu_series_rolling_quantile(const dftu_series* v,
                                          std::int64_t window, double q) {
    return series_entry("rolling_quantile", v,
                        dftracer::utils::dataframe::rolling_quantile, window,
                        q);
}
dftu_series* dftu_series_ewm_mean(const dftu_series* v, double alpha) {
    return series_entry("ewm_mean", v, dftracer::utils::dataframe::ewm_mean,
                        alpha);
}
dftu_series* dftu_series_ewm_std(const dftu_series* v, double alpha) {
    return series_entry("ewm_std", v, dftracer::utils::dataframe::ewm_std,
                        alpha);
}
dftu_series* dftu_series_cut(const dftu_series* v, const dftu_series* breaks,
                             std::int32_t flags) {
    const dftracer::utils::dataframe::EntryName entry_name("cut");
    return on_two(v, breaks, flags, dftu_series_cut,
                  dftracer::utils::dataframe::cut);
}
dftu_series* dftu_series_qcut(const dftu_series* v, std::int32_t q) {
    return series_entry("qcut", v, dftracer::utils::dataframe::qcut, q);
}
dftu_series* dftu_series_search_sorted(const dftu_series* v,
                                       const dftu_series* values) {
    const dftracer::utils::dataframe::EntryName entry_name("search_sorted");
    return dftu_series_search_sorted_side(v, values, 0);
}
dftu_series* dftu_series_search_sorted_side(const dftu_series* v,
                                            const dftu_series* values,
                                            std::int32_t right) {
    const dftracer::utils::dataframe::EntryName entry_name("search_sorted");
    return on_two(v, values, right, dftu_series_search_sorted_side,
                  dftracer::utils::dataframe::search_sorted);
}
dftu_series* dftu_series_interpolate(const dftu_series* v) {
    return series_entry("interpolate", v,
                        dftracer::utils::dataframe::interpolate);
}
