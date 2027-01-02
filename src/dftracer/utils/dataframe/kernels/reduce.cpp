// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/c_api_error.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/key_table.h>
#include <dftracer/utils/dataframe/internal/numeric_dispatch.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/pairwise_sum.h>
#include <dftracer/utils/dataframe/internal/radix_dedup.h>  // parallel dedup
#include <dftracer/utils/dataframe/internal/reduce_simd.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/type_promotion.h>
#include <dftracer/utils/dataframe/internal/wrapping.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/reduce.h>
#include <dftracer/utils/dataframe/kernels/running.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <type_traits>

namespace dftracer::utils::dataframe {

dstd::Result<dftu_scalar> sum(const Series& v) {
    return reduction_result(dftu_series_reduce(v.handle(), DFTU_REDUCE_SUM));
}
dstd::Result<dftu_scalar> min(const Series& v) {
    return reduction_result(dftu_series_reduce(v.handle(), DFTU_REDUCE_MIN));
}
dstd::Result<dftu_scalar> max(const Series& v) {
    return reduction_result(dftu_series_reduce(v.handle(), DFTU_REDUCE_MAX));
}
std::int64_t count(const Series& v) { return dftu_series_count(v.handle()); }

namespace {

// The exact sum of `n` cells. The high 32 bits add apart and cannot wrap within
// a block. What they leave of the sum is below 2^62, so its low 64 bits give
// it. Two halves of a block add side by side, which reads memory faster than
// one.
template <class T, class At, class Valid>
dstd::int128_t split_sum(At at, Valid valid, std::int64_t n) {
    constexpr std::int64_t BLOCK = std::int64_t{1} << 30;
    dstd::int128_t total = 0;
    for (std::int64_t b = 0; b < n; b += BLOCK) {
        const std::int64_t e = std::min(n, b + BLOCK);
        const std::int64_t half = (e - b) / 2;
        std::uint64_t wrapped[2] = {0, 0};
        T high[2] = {0, 0};
        const auto add = [&](int side, std::int64_t i) {
            const T x = valid(i) ? at(i) : T{0};
            wrapped[side] += static_cast<std::uint64_t>(x);
            high[side] += x >> 32;
        };
        for (std::int64_t i = b; i < b + half; ++i) {
            add(0, i);
            add(1, i + half);
        }
        if (b + 2 * half < e) add(0, e - 1);
        const T upper = high[0] + high[1];
        const std::uint64_t rest =
            wrapped[0] + wrapped[1] - (static_cast<std::uint64_t>(upper) << 32);
        total +=
            static_cast<dstd::int128_t>(upper) * (dstd::int128_t{1} << 32) +
            static_cast<dstd::int128_t>(rest);
    }
    return total;
}

// The exact sum of the valid integer cells, including carries across chunks.
template <class T>
dstd::int128_t exact_sum(const dftu_series& v) {
    using Acc =
        std::conditional_t<std::is_unsigned_v<T>, std::uint64_t, std::int64_t>;
    if (v.length == v.null_count) return 0;
    if (v.encoding == Encoding::Constant)
        return static_cast<dstd::int128_t>(
                   *reinterpret_cast<const T*>(v.data.data())) *
               (v.length - v.null_count);
    if (v.is_chunked()) {
        dstd::int128_t total = 0;
        for (const auto& chunk : v.nested)
            if (chunk.series) total += exact_sum<T>(*chunk.series);
        return total;
    }
    const auto add = [](dstd::int128_t a, dstd::int128_t b) { return a + b; };
    if (v.encoding != Encoding::Flat) {
        const RowBlock<T> block(v);
        if (block.usable())
            return each_block<T>(
                block, 0, v.length, dstd::int128_t{0},
                [](dstd::int128_t& acc, std::int64_t, std::int64_t count,
                   const T* buf, const std::uint8_t* valid, std::int64_t) {
                    acc += split_sum<Acc>(
                        [&](std::int64_t i) { return buf[i]; },
                        [&](std::int64_t i) {
                            return ((valid[i >> 3] >> (i & 7)) & 1) != 0;
                        },
                        count);
                },
                add);
    }
    const ColumnCells<T> rows(v);
    const bool has_null = rows.maybe_null();
    return rows.read([&](auto at) {
        return parallel_reduce<dstd::int128_t>(
            v.length, std::int64_t{1} << 16, 0,
            [&](std::int64_t b, std::int64_t e) {
                const auto cell = [&](std::int64_t i) { return at(b + i); };
                if (!has_null)
                    return split_sum<Acc>(
                        cell, [](std::int64_t) { return true; }, e - b);
                return split_sum<Acc>(
                    cell, [&](std::int64_t i) { return rows.valid(b + i); },
                    e - b);
            },
            add);
    });
}

// The mean of a Float64 column whose sum passed the largest double.
double wide_mean(const Series& v, std::int64_t count) {
    const ColumnCells<double> rows(*v.handle());
    return rows.read([&](auto at) {
        steps::SumF64 sum;
        for (std::int64_t i = 0; i < v.length(); ++i)
            if (rows.valid(i)) sum.add(at(i));
        return sum.mean(count);
    });
}

bool needs_wide_sum(const dftu_series& v) {
    // Up to 2^32 narrow integers always fit a 64-bit total of the same sign.
    return v.type == TypeId::Int64 || v.type == TypeId::Uint64 ||
           v.type == TypeId::Duration ||
           (v.length > (std::int64_t{1} << 32) &&
            (is_signed_int_id(v.type) || is_unsigned_int_id(v.type)));
}

dstd::int128_t integer_sum(const dftu_series& v) {
    switch (v.type) {
        case TypeId::Int8:
            return exact_sum<std::int8_t>(v);
        case TypeId::Int16:
            return exact_sum<std::int16_t>(v);
        case TypeId::Int32:
            return exact_sum<std::int32_t>(v);
        case TypeId::Uint8:
            return exact_sum<std::uint8_t>(v);
        case TypeId::Uint16:
            return exact_sum<std::uint16_t>(v);
        case TypeId::Uint32:
            return exact_sum<std::uint32_t>(v);
        case TypeId::Uint64:
            return exact_sum<std::uint64_t>(v);
        default:
            return exact_sum<std::int64_t>(v);
    }
}

}  // namespace

dstd::Result<double> mean_or(const Series& v, double empty) {
    if (needs_wide_sum(*v.handle())) {
        const std::int64_t n = count(v);
        if (n == 0) return empty;
        return rounded_mean(integer_sum(*v.handle()),
                            static_cast<std::uint64_t>(n));
    }
    // sum() first: a column type that has no sum (a string) is refused even
    // when it has no valid value.
    const dstd::Result<dftu_scalar> total_sum = sum(v);
    if (!total_sum) return total_sum.error();
    const std::int64_t n = count(v);
    if (n == 0) return empty;
    // An integer sum divides as it is, so the mean is rounded once.
    if (total_sum->kind == DFTU_SCALAR_TAG_I64)
        return rounded_mean(static_cast<dstd::int128_t>(total_sum->value.i),
                            static_cast<std::uint64_t>(n));
    if (total_sum->kind == DFTU_SCALAR_TAG_U64)
        return rounded_mean(static_cast<dstd::int128_t>(total_sum->value.u),
                            static_cast<std::uint64_t>(n));
    double total = scalar_value<double>(*total_sum);
    // pandas divides a float32 sum by a float32 count. A float32 sum that
    // passed the largest float is added again in doubles, so a mean that fits
    // a float is not inf.
    if (v.type() == TypeId::Float32) {
        if (!std::isfinite(total)) total = float32_wide_sum(v);
        return static_cast<double>(
            float32_mean(total, static_cast<std::uint64_t>(n)));
    }
    if (!std::isfinite(total) && v.type() == TypeId::Float64)
        return wide_mean(v, n);
    return total / static_cast<double>(n);
}
dstd::Result<double> mean(const Series& v) { return mean_or(v, 0.0); }

dftu_scalar product(const Series& v) { return dftu_series_product(v.handle()); }
bool all(const Series& v) { return dftu_series_all(v.handle()) != 0; }
bool any(const Series& v) { return dftu_series_any(v.handle()) != 0; }
std::int64_t arg_min(const Series& v) {
    return dftu_series_arg_min(v.handle());
}
std::int64_t arg_max(const Series& v) {
    return dftu_series_arg_max(v.handle());
}
dftu_scalar mode(const Series& v) { return dftu_series_mode(v.handle()); }

}  // namespace dftracer::utils::dataframe

namespace {

using dftracer::utils::dataframe::own_valid;

template <class T>
void store_domain(dftu_scalar& out, T value) {
    if constexpr (std::is_floating_point_v<T>) {
        out.kind = DFTU_SCALAR_TAG_F64;
        out.value.d = static_cast<double>(value);
    } else if constexpr (std::is_unsigned_v<T>) {
        out.kind = DFTU_SCALAR_TAG_U64;
        out.value.u = static_cast<std::uint64_t>(value);
    } else {
        out.kind = DFTU_SCALAR_TAG_I64;
        out.value.i = static_cast<std::int64_t>(value);
    }
}

dftu_scalar refuse(dftracer::utils::dstd::StringView message) {
    return dftracer::utils::dataframe::refused_reduction(
        dftracer::utils::dstd::Error(
            dftracer::utils::dstd::Condition::Unsupported, message));
}

void store_domain(dftu_scalar& out, dftracer::utils::dstd::StringView value) {
    constexpr std::size_t LONGEST = std::numeric_limits<std::uint32_t>::max();
    if (value.size() > LONGEST) {
        out = refuse(
            dftracer::utils::dstd::fmt<
                "reduce: a text of {} bytes is longer than a scalar holds ({} "
                "bytes)">(value.size(), LONGEST));
        return;
    }
    out.kind = DFTU_SCALAR_TAG_STR;
    out.len = static_cast<std::uint32_t>(value.size());
    out.value.s = value.data() != nullptr ? value.data() : "";
}

// Integer sums accumulate in the widest same-signedness type (no overflow of a
// narrow input); a float sum adds in its own type, as numpy and pandas do.
template <class T>
using sum_acc_t = std::conditional_t<
    std::is_floating_point_v<T>, T,
    std::conditional_t<std::is_unsigned_v<T>, std::uint64_t, std::int64_t>>;

// The sum of the valid cells of a float column, added in `Acc`.
template <class Acc, class T, class At>
double float_sum(const dftracer::utils::dataframe::ColumnCells<T>& rows, At at,
                 std::int64_t n) {
    const auto value = [&](std::int64_t i) { return static_cast<Acc>(at(i)); };
    // The 0 makes a sum of -0.0 cells 0.0, as in numpy.
    if (!rows.maybe_null())
        return static_cast<double>(
            Acc{0} +
            dftracer::utils::dataframe::pairwise_sum<Acc>(value, 0, n));
    // Each run between two nulls is one pairwise sum, added from the left, as
    // numpy sums with `where=` (pandas on a Float64 column; a numpy float64
    // column with NaN sums zeros in their place).
    Acc total = 0;
    for (std::int64_t i = 0; i < n;) {
        if (!rows.valid(i)) {
            ++i;
            continue;
        }
        std::int64_t end = i + 1;
        while (end < n && rows.valid(end)) ++end;
        total +=
            dftracer::utils::dataframe::pairwise_sum<Acc>(value, i, end - i);
        i = end;
    }
    return static_cast<double>(total);
}

template <class T, class At>
void reduce_rows(const dftracer::utils::dataframe::ColumnCells<T>& rows, At at,
                 std::int64_t n, std::int32_t op, dftu_scalar& out) {
    // A validity bitmap forces a per-element branch that blocks the compiler
    // from vectorizing the reduction; the far more common no-null column runs a
    // branch-free loop that auto-vectorizes.
    const bool has_null = rows.maybe_null();

    if constexpr (std::is_floating_point_v<T>) {
        if (op == DFTU_REDUCE_SUM) {
            out.kind = DFTU_SCALAR_TAG_F64;
            out.value.d = float_sum<sum_acc_t<T>>(rows, at, n);
            return;
        }
    }
    if constexpr (!std::is_floating_point_v<T>) {
        if (op == DFTU_REDUCE_SUM) {
            sum_acc_t<T> acc = 0;
            if (has_null) {
                for (std::int64_t i = 0; i < n; ++i)
                    if (rows.valid(i))
                        acc = dftracer::utils::dataframe::wrap_add(
                            acc, static_cast<sum_acc_t<T>>(at(i)));
            } else {
                for (std::int64_t i = 0; i < n; ++i)
                    acc = dftracer::utils::dataframe::wrap_add(
                        acc, static_cast<sum_acc_t<T>>(at(i)));
            }
            if constexpr (std::is_unsigned_v<T>) {
                out.kind = DFTU_SCALAR_TAG_U64;
                out.value.u = acc;
            } else {
                out.kind = DFTU_SCALAR_TAG_I64;
                out.value.i = acc;
            }
            return;
        }
    }

    // A float folds as the group-by does (fold_min, fold_max): NaN is
    // skipped, the min keeps -0.0 and the max +0.0, and all NaN gives the NaN
    // with the smallest bits, so the result does not depend on the row order.
    if constexpr (std::is_floating_point_v<T>) {
        const bool to_min = op == DFTU_REDUCE_MIN;
        bool found = false;
        T best{};
        for (std::int64_t i = 0; i < n; ++i) {
            if (has_null && !rows.valid(i)) continue;
            const T x = at(i);
            if (!found) {
                best = x;
                found = true;
            } else if (to_min) {
                dftracer::utils::dataframe::fold_min(best, x);
            } else {
                dftracer::utils::dataframe::fold_max(best, x);
            }
        }
        store_domain<T>(out, best);
        return;
    }
    const bool is_min = (op == DFTU_REDUCE_MIN);
    T best{};
    if (has_null) {
        bool found = false;
        for (std::int64_t i = 0; i < n; ++i) {
            if (!rows.valid(i)) continue;
            const T x = at(i);
            if (!found) {
                best = x;
                found = true;
            } else if (is_min) {
                if (x < best) best = x;
            } else if (x > best) {
                best = x;
            }
        }
    } else if (n > 0) {
        // op hoisted out of the loop so each stays a branch-free min/max
        // reduction the compiler can vectorize.
        best = at(0);
        if (is_min) {
            for (std::int64_t i = 1; i < n; ++i)
                if (at(i) < best) best = at(i);
        } else {
            for (std::int64_t i = 1; i < n; ++i)
                if (at(i) > best) best = at(i);
        }
    }
    store_domain<T>(out, best);
}

template <class T>
void reduce_one(const dftu_series& v, std::int32_t op, dftu_scalar& out) {
    const dftracer::utils::dataframe::ColumnCells<T> rows(v);
    rows.read([&](auto at) { reduce_rows<T>(rows, at, v.length, op, out); });
}

// Product accumulates in the column's wide domain, skipping nulls (identity 1).
template <class T>
void product_one(const dftu_series& v, dftu_scalar& out) {
    const dftracer::utils::dataframe::ColumnCells<T> rows(v);
    const std::int64_t n = v.length;
    const bool has_null = rows.maybe_null();
    // Integers multiply in uint64, which wraps; a signed product would
    // overflow.
    using Acc =
        std::conditional_t<std::is_floating_point_v<T>, double, std::uint64_t>;
    Acc acc = 1;
    rows.read([&](auto at) {
        const auto cell = [&](std::int64_t i) {
            return static_cast<Acc>(static_cast<sum_acc_t<T>>(at(i)));
        };
        std::int64_t i = 0;
        if (has_null) {
            for (; i < n; ++i)
                if (rows.valid(i)) acc *= cell(i);
            return;
        }
        // A wrapped product has the same bits in any order, so four run at
        // once. A float product keeps the order of the rows.
        if constexpr (!std::is_floating_point_v<T>) {
            Acc part[4] = {1, 1, 1, 1};
            for (; n - i >= 4; i += 4)
                for (std::int64_t k = 0; k < 4; ++k) part[k] *= cell(i + k);
            acc = part[0] * part[1] * part[2] * part[3];
        }
        for (; i < n; ++i) acc *= cell(i);
    });
    if constexpr (std::is_floating_point_v<T>) {
        out.kind = DFTU_SCALAR_TAG_F64;
        out.value.d = acc;
    } else if constexpr (std::is_unsigned_v<T>) {
        out.kind = DFTU_SCALAR_TAG_U64;
        out.value.u = acc;
    } else {
        out.kind = DFTU_SCALAR_TAG_I64;
        out.value.i = static_cast<std::int64_t>(acc);
    }
}

// The bitwise reduction `op` (0 AND, 1 OR, 2 XOR) over the valid values of an
// integer column; a column with no valid value gives the NULL scalar. A signed
// column gives I64 (sign-extended from its width), an unsigned one U64.
template <class T>
void bitwise_one(const dftu_series& v, int op, dftu_scalar& out) {
    const dftracer::utils::dataframe::ColumnCells<T> rows(v);
    const bool has_null = rows.maybe_null();
    bool seen = false;
    T acc{};
    for (std::int64_t i = 0; i < v.length; ++i) {
        if (has_null && !rows.valid(i)) continue;
        const T x = rows.at(i);
        if (!seen) {
            acc = x;
            seen = true;
        } else if (op == 0) {
            acc = static_cast<T>(acc & x);
        } else if (op == 1) {
            acc = static_cast<T>(acc | x);
        } else {
            acc = static_cast<T>(acc ^ x);
        }
    }
    if (!seen) {
        out.kind = DFTU_SCALAR_TAG_NULL;
        out.value.i = 0;
    } else if constexpr (std::is_unsigned_v<T>) {
        out.kind = DFTU_SCALAR_TAG_U64;
        out.value.u = static_cast<std::uint64_t>(acc);
    } else {
        out.kind = DFTU_SCALAR_TAG_I64;
        out.value.i = static_cast<std::int64_t>(acc);
    }
}

// All/any and the bool bitwise ops over blocks of a non-FLAT Bool column: the
// gathered bytes are 0/1, so each fold gives the answer the bit scan gives.
struct BitFold {
    bool seen = false;
    bool value = false;
};

template <class Partial, class Fold, class Merge>
bool bool_blocks(const dftu_series& v, Partial identity, Fold&& fold,
                 Merge&& merge, Partial& out) {
    using dftracer::utils::dataframe::each_block;
    using dftracer::utils::dataframe::RowBlock;
    const RowBlock<std::uint8_t> block(v, true);
    if (!block.usable()) return false;
    out = each_block<std::uint8_t, Partial>(
        block, 0, v.length, identity,
        [&](Partial& acc, std::int64_t, std::int64_t count, std::uint8_t* buf,
            std::uint8_t* valid, std::int64_t) {
            for (std::int64_t k = 0; k < count; ++k)
                if (((valid[k >> 3] >> (k & 7)) & 1) != 0)
                    acc = fold(acc, buf[k] != 0);
        },
        merge);
    return true;
}

// The same over a bit-packed Bool column: an I64 scalar of 0 or 1.
void bitwise_bool(const dftu_series& v, int op, dftu_scalar& out) {
    BitFold folded;
    if (v.encoding != dftracer::utils::dataframe::Encoding::Flat &&
        bool_blocks<BitFold>(
            v, BitFold{},
            [op](BitFold a, bool bit) {
                if (!a.seen) {
                    a.seen = true;
                    a.value = bit;
                } else if (op == 0) {
                    a.value = a.value && bit;
                } else if (op == 1) {
                    a.value = a.value || bit;
                } else {
                    a.value = a.value != bit;
                }
                return a;
            },
            [op](BitFold a, const BitFold& b) {
                if (!b.seen) return a;
                if (!a.seen) return b;
                if (op == 0) {
                    a.value = a.value && b.value;
                } else if (op == 1) {
                    a.value = a.value || b.value;
                } else {
                    a.value = a.value != b.value;
                }
                return a;
            },
            folded)) {
        out.kind = folded.seen ? DFTU_SCALAR_TAG_I64 : DFTU_SCALAR_TAG_NULL;
        out.value.i = folded.seen && folded.value ? 1 : 0;
        return;
    }
    const dftracer::utils::dataframe::ColumnCells<std::uint8_t> rows(v);
    const bool has_null = rows.maybe_null();
    bool seen = false;
    bool acc = false;
    for (std::int64_t i = 0; i < v.length; ++i) {
        if (has_null && !rows.valid(i)) continue;
        const bool bit = rows.bool_at(i);
        if (!seen)
            acc = bit;
        else if (op == 0)
            acc = acc && bit;
        else if (op == 1)
            acc = acc || bit;
        else
            acc = acc != bit;
        seen = true;
    }
    out.kind = seen ? DFTU_SCALAR_TAG_I64 : DFTU_SCALAR_TAG_NULL;
    out.value.i = seen && acc ? 1 : 0;
}

template <class T>
void argextreme_one(const dftu_series& v, bool is_min, std::int64_t& out_idx) {
    const dftracer::utils::dataframe::ColumnCells<T> rows(v);
    const std::int64_t n = v.length;
    const bool has_null = rows.maybe_null();
    // NaN is skipped, as polars does; all NaN gives the first valid row.
    out_idx = -1;
    std::int64_t first_nan = -1;
    T best{};
    for (std::int64_t i = 0; i < n; ++i) {
        if (has_null && !rows.valid(i)) continue;
        const T x = rows.at(i);
        if constexpr (std::is_floating_point_v<T>) {
            if (std::isnan(x)) {
                if (first_nan < 0) first_nan = i;
                continue;
            }
        }
        if (out_idx < 0) {
            best = x;
            out_idx = i;
        } else if (is_min ? (x < best) : (x > best)) {
            best = x;
            out_idx = i;
        }
    }
    if (out_idx < 0) out_idx = first_nan;
}

// Serial fallback (and reference algorithm): strictly-greater keeps the value
// that first reached the top count, so ties resolve to whichever value's
// count first attains the eventual maximum. `distinct` is how many values there
// are, 0 when that is not known.
template <class T>
dftracer::utils::dstd::Result<void> mode_serial(
    dftracer::utils::dstd::Span<const T> vals, std::size_t distinct,
    dftu_scalar& out) {
    dftracer::utils::dataframe::KeyTable<T> known;
    DFTRACER_UTILS_TRY_VOID(known.try_reserve(distinct));
    dftracer::utils::dstd::RawBuffer<std::int64_t> counts;
    T best{};
    std::int64_t best_count = 0;
    for (const T x : vals) {
        const auto next = static_cast<std::int32_t>(counts.size());
        std::int32_t id = known.try_find_or_add(x, next);
        if (id < 0) {
            if (id == known.REFUSED) return known.refusal();
            id = next;
            DFTRACER_UTILS_TRY_VOID(counts.try_push_back(0));
        }
        const std::int64_t c = ++counts[static_cast<std::size_t>(id)];
        if (c > best_count) {
            best_count = c;
            best = x;
        }
    }
    store_domain(out, best);
    return {};
}

// The valid values of `v` in row order, each chunk of a CHUNKED column read
// through its own cells. A float NaN is missing, as in pandas' mode, and -0.0
// is 0.0: a zero is counted with its sign dropped.
template <class T>
void collect_mode_values(const dftu_series& v,
                         dftracer::utils::dstd::RawBuffer<T>& vals) {
    using dftracer::utils::dataframe::ColumnCells;
    if (v.is_chunked()) {
        for (const auto& chunk : v.nested)
            if (chunk.series) collect_mode_values<T>(*chunk.series, vals);
        return;
    }
    const ColumnCells<T> cells(v);
    const bool has_null = cells.maybe_null();
    for (std::int64_t i = 0; i < v.length; ++i) {
        if (has_null && !cells.valid(i)) continue;
        T x = cells.at(i);
        if constexpr (std::is_floating_point_v<T>) {
            if (x != x) continue;
            if (x == T{}) x = T{};
        }
        vals.push_back(x);
    }
}

template <class T>
dftracer::utils::dstd::Result<void> mode_of(const dftu_series& v,
                                            dftu_scalar& out) {
    using dftracer::utils::dataframe::KeyTable;
    using dftracer::utils::dataframe::radix_counts_by;
    dftracer::utils::dstd::RawBuffer<T> vals;
    DFTRACER_UTILS_TRY_VOID(
        vals.try_reserve(static_cast<std::size_t>(v.length)));
    collect_mode_values<T>(v, vals);
    const std::int64_t m = static_cast<std::int64_t>(vals.size());

    if (m == 0) {
        out.kind = DFTU_SCALAR_TAG_NULL;
        return {};
    }
    if (!dftracer::utils::dataframe::parallel_backend_installed() ||
        m < dftracer::utils::dataframe::RADIX_DEDUP_MIN_ROWS)
        return mode_serial<T>(vals, 0, out);

    // Frequency of each valid position's value, radix-partitioned and merged
    // (the same shape as group_agg Count). A unique highest-frequency value
    // wins outright; a tie in the final count falls back to a bounded serial
    // rescan restricted to the tied candidates, to reproduce the sequential
    // "first-reaching-top" tie-break exactly (the last event on the winning
    // path can only ever be caused by a value at the eventual maximum count,
    // so skipping non-candidate rows cannot change the outcome).
    DFTRACER_UTILS_TRY(const auto found,
                       radix_counts_by<T>(m, [&](std::int64_t j) {
                           return vals[static_cast<std::size_t>(j)];
                       }));
    const dftracer::utils::dstd::Span<const std::int64_t> counts(found.data(),
                                                                 found.size());
    std::int64_t best_count = 0;
    for (std::int64_t c : counts) best_count = std::max(best_count, c);

    // No value comes twice, so the first one reached the top count first.
    if (best_count == 1) {
        store_domain(out, vals[0]);
        return {};
    }
    std::size_t rows = 0;
    for (std::int64_t c : counts) rows += c == best_count;
    const std::size_t values = rows / static_cast<std::size_t>(best_count);

    dftracer::utils::dataframe::KeyTable<T> candidates;
    DFTRACER_UTILS_TRY_VOID(candidates.try_reserve(values));
    T top{};
    for (std::int64_t j = 0; j < m; ++j)
        if (counts[static_cast<std::size_t>(j)] == best_count) {
            top = vals[static_cast<std::size_t>(j)];
            if (candidates.try_find_or_add(top, 0) == candidates.REFUSED)
                return candidates.refusal();
        }

    if (candidates.size() == 1) {
        store_domain(out, top);
        return {};
    }

    dftracer::utils::dstd::RawBuffer<T> tied;
    DFTRACER_UTILS_TRY_VOID(tied.try_reserve(rows));
    for (const T x : vals)
        if (candidates.find(x) >= 0) tied.push_back(x);
    return mode_serial<T>(tied, values, out);
}

template <class T>
void mode_one(
    const dftu_series& v, dftu_scalar& out,
    dftracer::utils::dstd::Optional<dftracer::utils::dstd::Error>& refused) {
    if (const auto made = mode_of<T>(v, out); !made)
        refused.emplace(made.error());
}

void collect_mode_texts(
    const dftu_series& v,
    dftracer::utils::dstd::RawBuffer<dftracer::utils::dstd::StringView>& vals) {
    if (v.is_chunked()) {
        for (const auto& chunk : v.nested)
            if (chunk.series) collect_mode_texts(*chunk.series, vals);
        return;
    }
    dftracer::utils::dstd::StringView cur;
    for (std::int64_t i = 0; i < v.length; ++i)
        if (dftracer::utils::dataframe::str_at(&v, i, cur)) vals.push_back(cur);
}

// The mode of a text column, borrowed from it.
dftracer::utils::dstd::Result<dftu_scalar> mode_text(const dftu_series& v) {
    dftracer::utils::dstd::RawBuffer<dftracer::utils::dstd::StringView> vals;
    DFTRACER_UTILS_TRY_VOID(
        vals.try_reserve(static_cast<std::size_t>(v.length)));
    collect_mode_texts(v, vals);
    dftu_scalar out{};
    out.kind = DFTU_SCALAR_TAG_NULL;
    if (!vals.empty())
        DFTRACER_UTILS_TRY_VOID(
            mode_serial<dftracer::utils::dstd::StringView>(vals, 0, out));
    return out;
}

// The mode of a Bool column as 0 or 1; the value whose count first reaches the
// top wins a tie, as in mode_serial.
dftu_scalar mode_bool(const dftu_series& v) {
    dftu_scalar out{};
    out.kind = DFTU_SCALAR_TAG_NULL;
    const dftracer::utils::dataframe::Series column{dftu_series_share(&v)};
    std::int64_t counts[2] = {0, 0};
    std::int64_t best = 0;
    for (std::int64_t i = 0; i < v.length; ++i) {
        if (dftu_series_is_null(&v, i)) continue;
        const bool bit = dftracer::utils::dataframe::read_i64(column, i) != 0;
        if (++counts[bit] <= best) continue;
        best = counts[bit];
        store_domain(out, std::int64_t{bit});
    }
    return out;
}

const char* reduce_op_name(std::int32_t op) {
    switch (op) {
        case DFTU_REDUCE_SUM:
            return "sum";
        case DFTU_REDUCE_MIN:
            return "min";
        case DFTU_REDUCE_MAX:
            return "max";
        case DFTU_REDUCE_COUNT:
            return "count";
        case DFTU_REDUCE_MEAN:
            return "mean";
    }
    return "op";
}

dftu_scalar refuse_type(std::int32_t op, dftracer::utils::dataframe::TypeId t) {
    return dftracer::utils::dataframe::refused_reduction(reduce_op_name(op), t);
}

// Smallest (MIN) or largest (MAX) valid value of a String or LargeString
// column, bytewise. The STR scalar borrows the value from the column; a column
// with no valid value gives the empty string, as a numeric column gives 0.
// Folds the valid rows of one non-CHUNKED string column into `best`, bytewise.
void scan_string(const dftu_series& v, bool is_min, bool& found,
                 dftracer::utils::dstd::StringView& best) {
    if (v.encoding != dftracer::utils::dataframe::Encoding::Flat) {
        dftracer::utils::dstd::StringView cur;
        for (std::int64_t i = 0; i < v.length; ++i) {
            if (!dftracer::utils::dataframe::str_at(&v, i, cur)) continue;
            if (!found || (is_min ? cur < best : cur > best)) {
                best = cur;
                found = true;
            }
        }
        return;
    }
    const char* base = static_cast<const char*>(dftu_series_data(&v));
    const bool wide = dftracer::utils::dataframe::is_wide_offset_type(v.type);
    const std::int32_t* off32 = wide ? nullptr : dftu_series_offsets(&v);
    const std::int64_t* off64 = wide ? dftu_series_offsets64(&v) : nullptr;
    if (base == nullptr || (off32 == nullptr && off64 == nullptr)) return;
    for (std::int64_t i = 0; i < v.length; ++i) {
        if (!own_valid(v, i)) continue;
        const std::int64_t lo = wide ? off64[i] : off32[i];
        const std::int64_t hi = wide ? off64[i + 1] : off32[i + 1];
        const dftracer::utils::dstd::StringView cur(
            base + lo, static_cast<std::size_t>(hi - lo));
        if (!found || (is_min ? cur < best : cur > best)) {
            best = cur;
            found = true;
        }
    }
}

dftu_scalar reduce_string(const dftu_series& v, std::int32_t op) {
    dftu_scalar out{};
    out.kind = DFTU_SCALAR_TAG_STR;
    out.len = 0;
    out.value.s = "";

    const bool is_min = op == DFTU_REDUCE_MIN;
    bool found = false;
    dftracer::utils::dstd::StringView best;
    if (v.encoding == dftracer::utils::dataframe::Encoding::Chunked) {
        for (const auto& chunk : v.nested)
            if (chunk.series) scan_string(*chunk.series, is_min, found, best);
    } else {
        scan_string(v, is_min, found, best);
    }
    if (found) store_domain(out, best);
    return out;
}

bool scalar_less(const dftu_scalar& a, const dftu_scalar& b) {
    if (a.kind == b.kind) {
        switch (a.kind) {
            case DFTU_SCALAR_TAG_U64:
                return a.value.u < b.value.u;
            case DFTU_SCALAR_TAG_F64:
                return a.value.d < b.value.d;
            default:
                return a.value.i < b.value.i;
        }
    }
    return dftracer::utils::dataframe::scalar_as<double>(a) <
           dftracer::utils::dataframe::scalar_as<double>(b);
}

// The SUM or the MIN/MAX of two reduced scalars (the chunks of a CHUNKED
// column). Chunks of one column share a type, so the kinds match; a mismatch
// (a U64 chunk against an I64 one) combines as double.

dftu_scalar combine_scalar(dftu_scalar acc, const dftu_scalar& r, int op) {
    if ((op == DFTU_REDUCE_MIN || op == DFTU_REDUCE_MAX) &&
        acc.kind == DFTU_SCALAR_TAG_F64 && r.kind == DFTU_SCALAR_TAG_F64) {
        if (op == DFTU_REDUCE_MIN)
            dftracer::utils::dataframe::fold_min(acc.value.d, r.value.d);
        else
            dftracer::utils::dataframe::fold_max(acc.value.d, r.value.d);
        return acc;
    }
    if (op == DFTU_REDUCE_MIN) return scalar_less(r, acc) ? r : acc;
    if (op == DFTU_REDUCE_MAX) return scalar_less(acc, r) ? r : acc;
    if (acc.kind != r.kind) {
        acc.kind = DFTU_SCALAR_TAG_F64;
        acc.value.d = dftracer::utils::dataframe::scalar_as<double>(acc) +
                      dftracer::utils::dataframe::scalar_as<double>(r);
        return acc;
    }
    switch (acc.kind) {
        case DFTU_SCALAR_TAG_U64:
            acc.value.u += r.value.u;
            break;
        case DFTU_SCALAR_TAG_F64:
            acc.value.d += r.value.d;
            break;
        default:
            acc.value.i = static_cast<std::int64_t>(
                static_cast<std::uint64_t>(acc.value.i) +
                static_cast<std::uint64_t>(r.value.i));
    }
    return acc;
}

// What a range of blocks folds to, and one column handle over the buffers that
// each_block fills again for each block of the range.
template <class T, class Value>
struct RangeFold {
    Value value{};
    dftracer::utils::dstd::SharedPtr<dftu_series> column;
    dftracer::utils::dataframe::BufferView validity;

    // The handle, set to the `n` rows of the block. The first block of a range
    // is the longest.
    const dftu_series* over(const dftu_series& v, const T* buf,
                            const std::uint8_t* valid, std::int64_t n,
                            std::int64_t nvalid) {
        if (!column) {
            column = adopt_series(dftu_series_new_flat_borrowed(
                static_cast<dftu_dtype>(physical_type(v.type)), buf, n, valid,
                nullptr, nullptr));
            validity = column->validity;
        }
        column->length = n;
        column->null_count = n - nvalid;
        column->validity =
            nvalid == n ? dftracer::utils::dataframe::BufferView{} : validity;
        return column.get();
    }
};

dftu_scalar null_scalar() noexcept {
    dftu_scalar out{};
    out.kind = DFTU_SCALAR_TAG_NULL;
    return out;
}

// True for a physical type whose FLAT kernel is one serial pass over a whole
// contiguous buffer: splitting it into blocks changes the bits.
bool serial_only_layout(dftracer::utils::dataframe::TypeId t) noexcept {
    using dftracer::utils::dataframe::TypeId;
    return t == TypeId::Float32 || t == TypeId::Float64;
}

// `fn` (a FLAT kernel returning a scalar) on no rows of `v`'s physical type.
template <class Fn>
dftu_scalar on_no_rows(const dftu_series& v, Fn fn) {
    dftu_series none;
    none.type = physical_type(v.type);
    return fn(&none);
}

// A non-FLAT column folded to one scalar a range of blocks at a time:
// RowBlock gathers CAPACITY rows (a bounded copy) and the same FLAT kernel
// `fn` runs on the block, the ranges fanned out over the parallel backend and
// merged by `combine`. Sum, min, max, product and the bitwise ops fold over
// ranges exactly as over rows, so the result matches the materialized column.
// A block with no valid row is skipped when `skip_empty`. False when the layer
// chain cannot be resolved (a CHUNKED column is reduced chunk by chunk
// instead) or the type must stay serial.
template <class T, class Fn, class Combine>
bool scalar_blocks(const dftu_series& v, bool skip_empty, Fn fn,
                   Combine combine, dftu_scalar& out, bool& handled) {
    using dftracer::utils::dataframe::each_block;
    using dftracer::utils::dataframe::RowBlock;
    if constexpr (std::is_floating_point_v<T>) {
        return false;
    } else {
        const RowBlock<T> block(v);
        if (!block.usable()) return false;
        handled = true;
        using Fold = RangeFold<T, dftu_scalar>;
        const Fold folded = each_block<T>(
            block, 0, v.length, Fold{null_scalar(), {}, {}},
            [&](Fold& range, std::int64_t, std::int64_t count, T* buf,
                std::uint8_t* valid, std::int64_t nvalid) {
                dftu_scalar& acc = range.value;
                if (acc.kind == DFTU_SCALAR_TAG_ERR) return;
                if (skip_empty && nvalid == 0) return;
                const dftu_scalar r =
                    fn(range.over(v, buf, valid, count, nvalid));
                if (r.kind == DFTU_SCALAR_TAG_ERR) {
                    acc = r;
                    return;
                }
                if (r.kind == DFTU_SCALAR_TAG_NULL) return;
                acc = acc.kind == DFTU_SCALAR_TAG_NULL ? r : combine(acc, r);
            },
            [combine](Fold a, const Fold& b) {
                if (a.value.kind == DFTU_SCALAR_TAG_ERR) return a;
                if (b.value.kind == DFTU_SCALAR_TAG_ERR) return b;
                if (b.value.kind == DFTU_SCALAR_TAG_NULL) return a;
                if (a.value.kind == DFTU_SCALAR_TAG_NULL) return b;
                a.value = combine(a.value, b.value);
                return a;
            });
        out = folded.value;
        return true;
    }
}

template <class T>
bool reduce_blocks(const dftu_series& v, std::int32_t op, dftu_scalar& out,
                   bool& handled) {
    const auto fn = [op](const dftu_series* part) {
        return dftu_series_reduce(part, op);
    };
    const bool ok = scalar_blocks<T>(
        v, op != DFTU_REDUCE_SUM, fn,
        [op](const dftu_scalar& a, const dftu_scalar& b) {
            return combine_scalar(a, b, op);
        },
        out, handled);
    if (ok && out.kind == DFTU_SCALAR_TAG_NULL) out = on_no_rows(v, fn);
    return ok;
}

// The same, dispatched on the column's physical type.
inline bool reduce_in_blocks(const dftu_series& v, std::int32_t op,
                             dftu_scalar& out) {
    bool handled = false;
    DFTRACER_UTILS_NUMERIC_DISPATCH(physical_type(v.type), reduce_blocks, v, op,
                                    out, handled);
    return handled;
}

// Two scalars merged in the wide domain, which is the value the row fold
// reaches: a narrow type's fold is exact there, and a bitwise op on the sign
// or zero extension equals the extension of the narrow result (the top bit of
// AND/OR/XOR is the op of the narrow top bits). `f` takes two uint64.
template <class F>
dftu_scalar combine_wide(dftu_scalar a, const dftu_scalar& b, F f) {
    if (a.kind == DFTU_SCALAR_TAG_NULL) return b;
    if (b.kind == DFTU_SCALAR_TAG_NULL) return a;
    const std::uint64_t x = a.kind == DFTU_SCALAR_TAG_U64
                                ? a.value.u
                                : static_cast<std::uint64_t>(a.value.i);
    const std::uint64_t y = b.kind == DFTU_SCALAR_TAG_U64
                                ? b.value.u
                                : static_cast<std::uint64_t>(b.value.i);
    dftu_scalar out = a;
    if (a.kind == DFTU_SCALAR_TAG_U64 || b.kind == DFTU_SCALAR_TAG_U64) {
        out.kind = DFTU_SCALAR_TAG_U64;
        out.value.u = f(x, y);
    } else {
        out.kind = DFTU_SCALAR_TAG_I64;
        out.value.i = static_cast<std::int64_t>(f(x, y));
    }
    return out;
}

dftu_scalar combine_product(dftu_scalar a, const dftu_scalar& b) {
    return combine_wide(std::move(a), b,
                        [](std::uint64_t x, std::uint64_t y) { return x * y; });
}

// Bitwise ranges merge by `op`: 0 AND, 1 OR, 2 XOR.
dftu_scalar combine_bits(dftu_scalar a, const dftu_scalar& b, int op) {
    return combine_wide(
        std::move(a), b, [op](std::uint64_t x, std::uint64_t y) {
            return op == 0 ? (x & y) : op == 1 ? (x | y) : (x ^ y);
        });
}

// A non-FLAT integer column's product over blocks; false to stay serial.
template <class T>
bool product_blocks(const dftu_series& v, dftu_scalar& out, bool& handled) {
    const auto fn = [](const dftu_series* part) {
        return dftu_series_product(part);
    };
    const bool ok =
        scalar_blocks<T>(v, false, fn, combine_product, out, handled);
    if (ok && out.kind == DFTU_SCALAR_TAG_NULL) out = on_no_rows(v, fn);
    return ok;
}

// The product of a CHUNKED integer column: each chunk runs its own kernel and
// the products multiply in uint64, which wraps as the row fold does.
dftu_scalar product_by_chunk(const dftu_series& v) {
    dftu_scalar acc = null_scalar();
    for (const auto& chunk : v.nested)
        if (chunk.series)
            acc = combine_product(acc, dftu_series_product(chunk.series.get()));
    if (acc.kind != DFTU_SCALAR_TAG_NULL) return acc;
    return on_no_rows(
        v, [](const dftu_series* part) { return dftu_series_product(part); });
}

inline bool product_in_blocks(const dftu_series& v, dftu_scalar& out) {
    bool handled = false;
    DFTRACER_UTILS_NUMERIC_DISPATCH(physical_type(v.type), product_blocks, v,
                                    out, handled);
    return handled;
}

template <class T>
bool bitwise_blocks(const dftu_series& v, int op, dftu_scalar& out,
                    bool& handled) {
    return scalar_blocks<T>(
        v, false,
        [op](const dftu_series* part) {
            return op == 0   ? dftu_series_bitwise_and(part)
                   : op == 1 ? dftu_series_bitwise_or(part)
                             : dftu_series_bitwise_xor(part);
        },
        [op](const dftu_scalar& a, const dftu_scalar& b) {
            return combine_bits(a, b, op);
        },
        out, handled);
}

inline bool bitwise_in_blocks(const dftu_series& v, int op, dftu_scalar& out) {
    bool handled = false;
    DFTRACER_UTILS_NUMERIC_DISPATCH(physical_type(v.type), bitwise_blocks, v,
                                    op, out, handled);
    return handled;
}

// The extreme of one block: its value and its index in the column, -1 when the
// block has no valid row.
template <class T>
struct ArgExtreme {
    T value{};
    std::int64_t idx = -1;
};

// A non-FLAT integer column's arg_min/arg_max over blocks. The ranges merge in
// row order and a tie keeps the earlier range, so the earliest extreme wins as
// in the row fold.
template <class T>
bool arg_blocks(const dftu_series& v, bool is_min, std::int64_t& out,
                bool& handled) {
    using dftracer::utils::dataframe::each_block;
    using dftracer::utils::dataframe::RowBlock;
    if constexpr (std::is_floating_point_v<T>) {
        return false;
    } else {
        const RowBlock<T> block(v);
        if (!block.usable()) return false;
        handled = true;
        using Fold = RangeFold<T, ArgExtreme<T>>;
        const Fold folded = each_block<T>(
            block, 0, v.length, Fold{},
            [&](Fold& range, std::int64_t from, std::int64_t count, T* buf,
                std::uint8_t* valid, std::int64_t nvalid) {
                if (nvalid == 0) return;
                ArgExtreme<T>& a = range.value;
                const dftu_series* const part =
                    range.over(v, buf, valid, count, nvalid);
                const std::int64_t local = is_min ? dftu_series_arg_min(part)
                                                  : dftu_series_arg_max(part);
                if (local < 0) return;
                const T x = buf[local];
                if (a.idx < 0) {
                    a.value = x;
                    a.idx = from + local;
                    return;
                }
                if (is_min ? (x < a.value) : (x > a.value)) {
                    a.value = x;
                    a.idx = from + local;
                }
            },
            [is_min](Fold a, const Fold& b) {
                if (b.value.idx < 0) return a;
                if (a.value.idx < 0 || (is_min ? b.value.value < a.value.value
                                               : b.value.value > a.value.value))
                    return b;
                return a;
            });
        out = folded.value.idx;
        return true;
    }
}

inline bool arg_in_blocks(const dftu_series& v, bool is_min,
                          std::int64_t& out) {
    bool handled = false;
    DFTRACER_UTILS_NUMERIC_DISPATCH(physical_type(v.type), arg_blocks, v,
                                    is_min, out, handled);
    return handled;
}

// arg_min/arg_max of a CHUNKED integer or temporal column: each chunk runs its
// own kernel and the winners merge in chunk order, a tie keeping the earlier
// chunk, so the lowest index of the extreme wins as in the row fold.
std::int64_t arg_by_chunk(const dftu_series& v, bool is_min) {
    using dftracer::utils::dataframe::cell_i64;
    using dftracer::utils::dataframe::cell_u64;
    const auto* starts = reinterpret_cast<const std::int64_t*>(v.data.data());
    using dftracer::utils::dataframe::TypeId;
    const bool is_unsigned =
        v.type == TypeId::Uint8 || v.type == TypeId::Uint16 ||
        v.type == TypeId::Uint32 || v.type == TypeId::Uint64;
    std::int64_t best_at = -1;
    std::int64_t best_i = 0;
    std::uint64_t best_u = 0;
    for (std::size_t k = 0; k < v.nested.size(); ++k) {
        const dftu_series* part = v.nested[k].series.get();
        if (part == nullptr) continue;
        const std::int64_t local =
            is_min ? dftu_series_arg_min(part) : dftu_series_arg_max(part);
        if (local < 0) continue;
        bool better = best_at < 0;
        if (is_unsigned) {
            const std::uint64_t x = cell_u64(part, local);
            better = better || (is_min ? x < best_u : x > best_u);
            if (better) best_u = x;
        } else {
            const std::int64_t x = cell_i64(part, local);
            better = better || (is_min ? x < best_i : x > best_i);
            if (better) best_i = x;
        }
        if (better) best_at = starts[k] + local;
    }
    return best_at;
}

}  // namespace

namespace dftracer::utils::dataframe {

double float32_wide_sum(const Series& v) {
    const dftu_series& h = *v.handle();
    const ColumnCells<float> rows(h);
    return rows.read(
        [&](auto at) { return float_sum<double>(rows, at, h.length); });
}

// The error and its text live in thread-local storage, as dftu_error borrows
// its message.
dftu_scalar refused_reduction(const dstd::Error& error) {
    static thread_local dstd::String text;
    static thread_local dftu_error err;
    text = error.message();
    err.domain = error.domain().id;
    err.code = error.code();
    err.status = common::to_status(error.condition());
    err.message = text.c_str();
    dftu_scalar out{};
    out.kind = DFTU_SCALAR_TAG_ERR;
    out.value.err = &err;
    return out;
}

dftu_scalar refused_reduction(dstd::StringView name, TypeId t) {
    return refuse(dstd::fmt<"reduce: {} is not defined for type '{}'">(
        name, type_name(t)));
}

dftu_scalar refused_memory(dstd::StringView name, const dstd::Error& error) {
    return refused_reduction(named_refusal(name, error));
}

}  // namespace dftracer::utils::dataframe

dftu_scalar dftu_series_reduce(const dftu_series* v, dftu_reduce_op op) {
    using namespace dftracer::utils::dataframe;
    dftu_scalar out{};
    out.kind = DFTU_SCALAR_TAG_I64;

    // One column, one SUM/MIN/MAX flag: COUNT and MEAN are group_by flags, and
    // any other code is not an operation. The numeric kernel below treats every
    // code that is not SUM or MIN as MAX, so refuse them here.
    if (op != DFTU_REDUCE_SUM && op != DFTU_REDUCE_MIN && op != DFTU_REDUCE_MAX)
        return refuse(
            dftracer::utils::dstd::fmt<
                "reduce: {} is not a single-column reduction (sum, min "
                "or max)">(reduce_op_name(static_cast<std::int32_t>(op))));

    // Check only the final total. A chunk can overflow and a later
    // chunk can bring the sum back into range.
    if (op == DFTU_REDUCE_SUM &&
        dftracer::utils::dataframe::needs_wide_sum(*v)) {
        const auto total = dftracer::utils::dataframe::integer_sum(*v);
        out.kind = DFTU_SCALAR_TAG_NULL;
        if (dftracer::utils::dataframe::is_unsigned_int_id(v->type)) {
            if (dftracer::utils::dataframe::steps::fits_uint64(total))
                store_domain(out, static_cast<std::uint64_t>(total));
        } else if (dftracer::utils::dataframe::steps::fits_int64(total)) {
            store_domain(out, static_cast<std::int64_t>(total));
        }
        return out;
    }

    // A CHUNKED column reduces chunk by chunk: every chunk is read by the same
    // dispatch below, so a FLAT chunk keeps the SIMD path and no copy of the
    // whole column is made. The per-chunk scalars are combined here, a chunk
    // with no valid row left out. A float column joins its chunks first: the
    // kernel is one serial pass, so merged partials would change the bits and
    // the NaN rule.
    if (v->encoding == Encoding::Chunked) {
        const bool string_column =
            v->type == TypeId::String || v->type == TypeId::LargeString;
        if (!string_column &&
            dftracer::utils::dataframe::is_double_decoded(v->type)) {
            const auto flat = try_materialize(*v);
            if (!flat) return refused_memory(reduce_op_name(op), flat.error());
            if (!flat->valid()) return refuse_type(op, v->type);
            return dftu_series_reduce(flat->handle(), op);
        }
        if (!string_column) {
            dftu_scalar acc{};
            acc.kind = DFTU_SCALAR_TAG_NULL;
            dftu_scalar first{};
            first.kind = DFTU_SCALAR_TAG_NULL;
            const std::int32_t nchunks = dftu_series_chunk_count(v);
            for (std::int32_t c = 0; c < nchunks; ++c) {
                dftu_series* part = dftu_series_chunk(v, c);
                if (part == nullptr) continue;
                const bool has_valid = dftu_series_count(part) > 0;
                const dftu_scalar r = dftu_series_reduce(part, op);
                dftu_series_free(part);
                if (r.kind == DFTU_SCALAR_TAG_ERR) return r;
                if (first.kind == DFTU_SCALAR_TAG_NULL) first = r;
                if (!has_valid || r.kind == DFTU_SCALAR_TAG_NULL) continue;
                acc = acc.kind == DFTU_SCALAR_TAG_NULL
                          ? r
                          : combine_scalar(acc, r, op);
            }
            if (acc.kind != DFTU_SCALAR_TAG_NULL) return acc;
            if (first.kind != DFTU_SCALAR_TAG_NULL) return first;
            return on_no_rows(*v, [op](const dftu_series* part) {
                return dftu_series_reduce(part, op);
            });
        }
    }

    // MIN/MAX on any temporal column dispatch on its physical Int32/Int64
    // layout. Only Duration has a sum, handled above.
    if (is_temporal_type(v->type)) {
        if (op == DFTU_REDUCE_SUM) return refuse_type(op, v->type);
        DFTRACER_UTILS_NUMERIC_DISPATCH(physical_type(v->type), reduce_one, *v,
                                        op, out)
        return out;
    }

    // A bool counts true as 1, as the group-by engine does: reduce it as int64.
    if (v->type == TypeId::Bool) {
        const auto as_int = try_entry(dftu_series_cast, v, DFTU_TYPE_INT64);
        if (!as_int) return refused_memory(reduce_op_name(op), as_int.error());
        if (!as_int->valid()) return refuse_type(op, v->type);
        return dftu_series_reduce(as_int->handle(), op);
    }

    if (v->type == TypeId::String || v->type == TypeId::LargeString) {
        if (op == DFTU_REDUCE_SUM) return refuse_type(op, v->type);
        return reduce_string(*v, op);
    }

    if (!is_arithmetic_type(v->type)) return refuse_type(op, v->type);

    // Float16 has no reduction kernel; Decimal128/256 have no exact one. Both
    // promote here, once, before any dispatch below sees them.
    // A Float32 sum adds in float32, but pandas sums Float16 in float64.
    const bool is_half_sum =
        v->type == TypeId::Float16 && op == DFTU_REDUCE_SUM;
    const auto promoted =
        is_half_sum ? try_entry(dftu_series_cast, v, DFTU_TYPE_FLOAT64)
                    : promote_for_arithmetic(v);
    if (!promoted) return refused_memory(reduce_op_name(op), promoted.error());
    if (is_half_sum) v = promoted->handle();

    if (v->encoding == Encoding::Flat) {
        if (dftracer::utils::dataframe::reduce(*v, op, out)) return out;
        DFTRACER_UTILS_NUMERIC_DISPATCH(v->type, reduce_one, *v, op, out)
        return out;
    }
    // A float kernel is one serial pass over a contiguous buffer, so only the
    // materialized column reproduces its bits block for block: copy it once,
    // as the pre-block path did, and keep the parallel gather's speed.
    if (serial_only_layout(v->type)) {
        const auto flat = try_materialize(*v);
        if (!flat) return refused_memory(reduce_op_name(op), flat.error());
        if (flat->valid()) return dftu_series_reduce(flat->handle(), op);
    }
    // A non-FLAT column gathers a block of rows and runs the same FLAT reduce
    // on it, so the SIMD path stays and no copy of the column is made.
    if (reduce_in_blocks(*v, op, out)) return out;
    DFTRACER_UTILS_NUMERIC_DISPATCH(v->type, reduce_one, *v, op, out)
    return out;
}

std::int64_t dftu_series_count(const dftu_series* v) {
    if (v->rowwise_nulls()) {
        std::int64_t n = 0;
        for (std::int64_t i = 0; i < v->length; ++i)
            n += !dftu_series_is_null(v, i);
        return n;
    }
    return v->length - v->null_count;
}

dftu_scalar dftu_series_product(const dftu_series* v) {
    using dftracer::utils::dataframe::is_arithmetic_type;
    using dftracer::utils::dataframe::is_temporal_type;
    using dftracer::utils::dataframe::promote_for_arithmetic;
    dftu_scalar out{};
    out.kind = DFTU_SCALAR_TAG_I64;
    // True counts as 1, as in sum: the product is 1 unless a cell is false.
    if (v->type == dftracer::utils::dataframe::TypeId::Bool) {
        out.value.i = dftu_series_all(v);
        return out;
    }
    if (is_temporal_type(v->type) || !is_arithmetic_type(v->type))
        return dftracer::utils::dataframe::refused_reduction("product",
                                                             v->type);
    const auto promoted = promote_for_arithmetic(v);
    if (!promoted)
        return dftracer::utils::dataframe::refused_memory("product",
                                                          promoted.error());
    // Floats stay on the materialized column, as reduce does above.
    if (v->encoding != dftracer::utils::dataframe::Encoding::Flat &&
        serial_only_layout(v->type)) {
        const auto flat = dftracer::utils::dataframe::try_materialize(*v);
        if (!flat)
            return dftracer::utils::dataframe::refused_memory("product",
                                                              flat.error());
        if (flat->valid()) return dftu_series_product(flat->handle());
    }
    if (v->is_chunked()) return product_by_chunk(*v);
    if (v->encoding != dftracer::utils::dataframe::Encoding::Flat &&
        product_in_blocks(*v, out))
        return out;
    DFTRACER_UTILS_NUMERIC_DISPATCH(v->type, product_one, *v, out)
    return out;
}

namespace {

dftu_scalar bitwise_reduce(const dftu_series& v, int op,
                           dftracer::utils::dstd::StringView name) {
    using dftracer::utils::dataframe::TypeId;
    dftu_scalar out{};
    switch (v.type) {
        case TypeId::Bool:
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
            return refuse(dftracer::utils::dstd::fmt<
                          "{}: the column must be an integer or a bool">(name));
    }
    // A CHUNKED column folds each chunk through this same reduction.
    if (v.is_chunked()) {
        dftu_scalar acc = null_scalar();
        for (const auto& chunk : v.nested) {
            if (!chunk.series) continue;
            const dftu_scalar r = bitwise_reduce(*chunk.series, op, name);
            if (r.kind == DFTU_SCALAR_TAG_ERR) return r;
            acc = combine_bits(acc, r, op);
        }
        return acc;
    }
    // A non-FLAT integer column reduces over gathered blocks; a Bool column
    // folds its gathered bytes in bitwise_bool.
    if (v.encoding != dftracer::utils::dataframe::Encoding::Flat &&
        v.type != TypeId::Bool && bitwise_in_blocks(v, op, out))
        return out;
    switch (v.type) {
        case TypeId::Bool:
            bitwise_bool(v, op, out);
            return out;
        case TypeId::Int8:
            bitwise_one<std::int8_t>(v, op, out);
            return out;
        case TypeId::Int16:
            bitwise_one<std::int16_t>(v, op, out);
            return out;
        case TypeId::Int32:
            bitwise_one<std::int32_t>(v, op, out);
            return out;
        case TypeId::Int64:
            bitwise_one<std::int64_t>(v, op, out);
            return out;
        case TypeId::Uint8:
            bitwise_one<std::uint8_t>(v, op, out);
            return out;
        case TypeId::Uint16:
            bitwise_one<std::uint16_t>(v, op, out);
            return out;
        case TypeId::Uint32:
            bitwise_one<std::uint32_t>(v, op, out);
            return out;
        case TypeId::Uint64:
            bitwise_one<std::uint64_t>(v, op, out);
            return out;
        default:
            break;
    }
    return refuse(dftracer::utils::dstd::fmt<
                  "{}: the column must be an integer or a bool">(name));
}

}  // namespace

dftu_scalar dftu_series_bitwise_and(const dftu_series* v) {
    return bitwise_reduce(*v, 0, "bitwise_and");
}

dftu_scalar dftu_series_bitwise_or(const dftu_series* v) {
    return bitwise_reduce(*v, 1, "bitwise_or");
}

dftu_scalar dftu_series_bitwise_xor(const dftu_series* v) {
    return bitwise_reduce(*v, 2, "bitwise_xor");
}

std::int32_t dftu_series_all(const dftu_series* v) {
    using dftracer::utils::dataframe::TypeId;
    if (v->type != TypeId::Bool) return 1;
    if (v->is_chunked()) {
        for (const auto& chunk : v->nested)
            if (chunk.series && !dftu_series_all(chunk.series.get())) return 0;
        return 1;
    }
    if (v->encoding == dftracer::utils::dataframe::Encoding::Flat)
        return dftracer::utils::dataframe::all_bits(*v) ? 1 : 0;
    std::uint8_t all = 1;
    if (bool_blocks<std::uint8_t>(
            *v, std::uint8_t{1},
            [](std::uint8_t a, bool bit) -> std::uint8_t {
                return bit ? a : 0;
            },
            [](std::uint8_t a, std::uint8_t b) -> std::uint8_t {
                return a & b;
            },
            all))
        return all != 0 ? 1 : 0;
    const dftracer::utils::dataframe::ColumnCells<std::uint8_t> rows(*v);
    for (std::int64_t i = 0; i < v->length; ++i)
        if (rows.valid(i) && !rows.bool_at(i)) return 0;
    return 1;
}

std::int32_t dftu_series_any(const dftu_series* v) {
    using dftracer::utils::dataframe::TypeId;
    if (v->type != TypeId::Bool) return 0;
    if (v->is_chunked()) {
        for (const auto& chunk : v->nested)
            if (chunk.series && dftu_series_any(chunk.series.get())) return 1;
        return 0;
    }
    if (v->encoding == dftracer::utils::dataframe::Encoding::Flat)
        return dftracer::utils::dataframe::any_bits(*v) ? 1 : 0;
    std::uint8_t any = 0;
    if (bool_blocks<std::uint8_t>(
            *v, std::uint8_t{0},
            [](std::uint8_t a, bool bit) -> std::uint8_t {
                return bit ? std::uint8_t{1} : a;
            },
            [](std::uint8_t a, std::uint8_t b) -> std::uint8_t {
                return a | b;
            },
            any))
        return any != 0 ? 1 : 0;
    const dftracer::utils::dataframe::ColumnCells<std::uint8_t> rows(*v);
    for (std::int64_t i = 0; i < v->length; ++i)
        if (rows.valid(i) && rows.bool_at(i)) return 1;
    return 0;
}

static dftracer::utils::dstd::Result<std::int64_t> arg_extreme(
    const dftu_series* v, bool is_min) {
    using dftracer::utils::dataframe::is_arithmetic_type;
    using dftracer::utils::dataframe::is_temporal_type;
    using dftracer::utils::dataframe::physical_type;
    using dftracer::utils::dataframe::promote_for_arithmetic;
    using dftracer::utils::dataframe::type_name;
    if (is_temporal_type(v->type)) {
        std::int64_t idx = -1;
        if (v->is_chunked()) return arg_by_chunk(*v, is_min);
        DFTRACER_UTILS_NUMERIC_DISPATCH(physical_type(v->type), argextreme_one,
                                        *v, is_min, idx)
        return idx;
    }
    if (!is_arithmetic_type(v->type)) {
        DFTRACER_UTILS_LOG_ERROR("{}: no meaning for type '{}'",
                                 is_min ? "arg_min" : "arg_max",
                                 type_name(v->type));
        return -1;
    }
    DFTRACER_UTILS_TRY(const auto promoted, promote_for_arithmetic(v));
    std::int64_t idx = -1;
    if (v->encoding != dftracer::utils::dataframe::Encoding::Flat) {
        // Floats stay on the materialized column, as reduce does.
        if (serial_only_layout(v->type)) {
            DFTRACER_UTILS_TRY(const auto flat,
                               dftracer::utils::dataframe::try_materialize(*v));
            if (flat.valid()) return arg_extreme(flat.handle(), is_min);
        } else if (v->is_chunked()) {
            return arg_by_chunk(*v, is_min);
        } else if (arg_in_blocks(*v, is_min, idx)) {
            return idx;
        }
    }
    if (v->encoding != dftracer::utils::dataframe::Encoding::Flat ||
        !dftracer::utils::dataframe::arg_extreme_simd(*v, is_min, idx))
        DFTRACER_UTILS_NUMERIC_DISPATCH(v->type, argextreme_one, *v, is_min,
                                        idx)
    return idx;
}

std::int64_t dftu_series_arg_min(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("arg_min");
    return dftracer::utils::dataframe::or_value(
        std::int64_t{-1}, [&] { return arg_extreme(v, true); });
}

std::int64_t dftu_series_arg_max(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("arg_max");
    return dftracer::utils::dataframe::or_value(
        std::int64_t{-1}, [&] { return arg_extreme(v, false); });
}

dftu_scalar dftu_series_mode(const dftu_series* v) {
    const auto made = dftracer::utils::dataframe::named(
        "mode", dftracer::utils::dataframe::try_mode(*v));
    return made ? *made
                : dftracer::utils::dataframe::refused_reduction(made.error());
}

dftracer::utils::dstd::Result<dftu_scalar> dftracer::utils::dataframe::try_mode(
    const dftu_series& column) {
    const dftu_series* v = &column;
    dftu_scalar out{};
    out.kind = DFTU_SCALAR_TAG_I64;
    if (v->type == TypeId::String || v->type == TypeId::LargeString)
        return mode_text(*v);
    if (v->type == TypeId::Bool) return mode_bool(*v);
    dstd::Optional<dstd::Error> refused;
    if (is_temporal_type(v->type)) {
        DFTRACER_UTILS_NUMERIC_DISPATCH(physical_type(v->type), mode_one, *v,
                                        out, refused)
        if (refused) return *refused;
        return out;
    }
    if (!is_arithmetic_type(v->type)) return refused_reduction("mode", v->type);
    DFTRACER_UTILS_TRY(const auto promoted, promote_for_arithmetic(v));
    DFTRACER_UTILS_NUMERIC_DISPATCH(v->type, mode_one, *v, out, refused)
    if (refused) return *refused;
    return out;
}
