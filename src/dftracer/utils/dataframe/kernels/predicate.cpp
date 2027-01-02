// SPDX-License-Identifier: MIT
// IEEE-class predicate masks (is_nan / is_finite / is_infinite) as a Highway
// dataframe kernel over a FLAT float column, producing a bit-packed Bool
// column. Integer columns never carry NaN/Inf, so those are filled without a
// kernel.

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/nan_rows.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/bits.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>

#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "dftracer/utils/dataframe/kernels/predicate.cpp"
#include <hwy/foreach_target.h>  // must precede highway.h
#include <hwy/highway.h>
// clang-format off
#include <dftracer/utils/dataframe/internal/simd_loops-inl.h>
// clang-format on

HWY_BEFORE_NAMESPACE();
namespace dftracer::utils::dataframe {
namespace HWY_NAMESPACE {

// mode: 0 = is_nan, 1 = is_finite, 2 = is_infinite. Bits are built 64 at a time
// so every block store lands on a byte boundary regardless of the lane count;
// the shorter tail is packed scalar. Mirrors compare_simd's compare_bits.
template <class T>
void pred_bits(const T* p, std::int64_t n, std::int32_t mode,
               std::uint8_t* out) {
    const hwy::HWY_NAMESPACE::ScalableTag<T> d;
    std::int64_t i =
        pack_mask_blocks(d, n, out, [&](std::int64_t row) HWY_ATTR {
            const auto v = hwy::HWY_NAMESPACE::LoadU(d, p + row);
            return mode == 0   ? hwy::HWY_NAMESPACE::IsNaN(v)
                   : mode == 1 ? hwy::HWY_NAMESPACE::IsFinite(v)
                               : hwy::HWY_NAMESPACE::IsInf(v);
        });
    for (; i < n; ++i) {
        const bool r = mode == 0   ? std::isnan(p[i])
                       : mode == 1 ? std::isfinite(p[i])
                                   : std::isinf(p[i]);
        if (r) out[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
}

// The class of a half is in its bits past the sign: an exponent of all ones is
// infinite with no fraction and NaN with one.
void PredF16(const void* p, std::int64_t n, std::int32_t mode,
             std::uint8_t* out) {
    const auto* cells = static_cast<const std::uint16_t*>(p);
    const hwy::HWY_NAMESPACE::ScalableTag<std::uint16_t> d;
    const auto magnitude = hwy::HWY_NAMESPACE::Set(d, HALF_MAGNITUDE);
    const auto infinity = hwy::HWY_NAMESPACE::Set(d, HALF_INFINITY);
    std::int64_t i =
        pack_mask_blocks(d, n, out, [&](std::int64_t row) HWY_ATTR {
            const auto v = hwy::HWY_NAMESPACE::And(
                hwy::HWY_NAMESPACE::LoadU(d, cells + row), magnitude);
            return mode == 0   ? hwy::HWY_NAMESPACE::Gt(v, infinity)
                   : mode == 1 ? hwy::HWY_NAMESPACE::Lt(v, infinity)
                               : hwy::HWY_NAMESPACE::Eq(v, infinity);
        });
    for (; i < n; ++i) {
        const unsigned v = cells[i] & HALF_MAGNITUDE;
        const bool r = mode == 0   ? v > HALF_INFINITY
                       : mode == 1 ? v < HALF_INFINITY
                                   : v == HALF_INFINITY;
        if (r) out[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
}
void PredF32(const void* p, std::int64_t n, std::int32_t mode,
             std::uint8_t* out) {
    pred_bits<float>(static_cast<const float*>(p), n, mode, out);
}
void PredF64(const void* p, std::int64_t n, std::int32_t mode,
             std::uint8_t* out) {
    pred_bits<double>(static_cast<const double*>(p), n, mode, out);
}

}  // namespace HWY_NAMESPACE
}  // namespace dftracer::utils::dataframe
HWY_AFTER_NAMESPACE();

#if HWY_ONCE
namespace dftracer::utils::dataframe {

HWY_EXPORT(PredF16);
HWY_EXPORT(PredF32);
HWY_EXPORT(PredF64);

namespace {

// The types whose rows are numbers or ticks, so that a row is never NaN or
// infinite unless it is a float. Text, bytes and nested columns hold none.
bool is_numeric(TypeId t) {
    return value_domain(t) == ValueDomain::Numeric || t == TypeId::Decimal128 ||
           t == TypeId::Decimal256;
}

// mode: 0 = is_nan, 1 = is_finite, 2 = is_infinite.
dstd::Result<Series> try_predicate_mask(const dftu_series* v,
                                        std::int32_t mode) {
    if (v->encoding != Encoding::Flat || !is_numeric(v->type)) return Series{};
    DFTRACER_UTILS_TRY(BufferView bits, try_make_bitmap(v->length));
    Series made = flat_over(TypeId::Bool, std::move(bits), v->length);
    dftu_series* const out = made.handle();
    const auto run = [&](auto kernel) {
        kernel(v->data.data(), v->length, mode, writable(out->data));
    };
    if (v->type == TypeId::Float16) {
        run(HWY_DYNAMIC_DISPATCH(PredF16));
    } else if (v->type == TypeId::Float32) {
        run(HWY_DYNAMIC_DISPATCH(PredF32));
    } else if (v->type == TypeId::Float64) {
        run(HWY_DYNAMIC_DISPATCH(PredF64));
    } else if (mode == 1) {
        // Integer/Bool columns are all-finite (never NaN/Inf); trailing bits of
        // the last byte are ignored by the length.
        std::memset(writable(out->data), 0xFF, out->data.size());
    }
    // mode 0/2 on an integer column: all false, already zeroed.
    // A null value has a null answer, as every elementwise op.
    out->validity = v->validity;
    out->null_count = v->null_count;
    return made;
}

dftu_series* predicate_mask(const dftu_series* v, std::int32_t mode) {
    return or_null(try_predicate_mask(v, mode));
}

bool is_float(TypeId t) {
    return t == TypeId::Float16 || t == TypeId::Float32 || t == TypeId::Float64;
}

bool is_nan_cell(float x) { return x != x; }
bool is_nan_cell(double x) { return x != x; }
bool is_nan_cell(std::uint16_t half) {
    return (half & HALF_MAGNITUDE) > HALF_INFINITY;
}

// `fn(cells)` with the cells of the FLAT float column `v`; those of a Float16
// column are its half bits.
template <class Fn>
auto with_float_cells(const dftu_series& v, Fn&& fn) {
    const std::uint8_t* const cells = v.data.data();
    if (v.type == TypeId::Float16)
        return fn(reinterpret_cast<const std::uint16_t*>(cells));
    if (v.type == TypeId::Float32)
        return fn(reinterpret_cast<const float*>(cells));
    return fn(reinterpret_cast<const double*>(cells));
}

// A Bool column of the rows that are present and NaN, for a FLAT float column,
// or null for a refusal.
dftu_series* nan_rows(const dftu_series* v) {
    dftu_series* out = predicate_mask(v, 0);
    if (!out) return nullptr;
    out->validity = BufferView{};
    out->null_count = 0;
    if (v->validity.block()) {
        std::uint8_t* dst = writable(out->data);
        const std::uint8_t* valid = v->validity.data();
        const std::size_t bytes =
            std::min(buffer_bytes(TypeId::Bool, v->length), v->validity.size());
        for (std::size_t i = 0; i < bytes; ++i) dst[i] &= valid[i];
    }
    return out;
}

// The Bool mask of the rows that are not a present NaN of a FLAT float column,
// in one pass over the packed bits; `*nan_count` counts the rows that are.
dstd::Result<Series> keep_non_nan_flat(const dftu_series* v,
                                       std::int64_t* nan_count) {
    DFTRACER_UTILS_TRY(Series made, try_predicate_mask(v, 0));
    dftu_series* const out = made.handle();
    out->validity = BufferView{};
    out->null_count = 0;
    std::uint8_t* bits = writable(out->data);
    const std::uint8_t* valid =
        v->validity.block() ? v->validity.data() : nullptr;
    std::size_t bytes = std::min(buffer_bytes(TypeId::Bool, v->length),
                                 static_cast<std::size_t>(out->data.size()));
    if (valid)
        bytes = std::min(bytes, static_cast<std::size_t>(v->validity.size()));
    std::int64_t nans = 0;
    for (std::size_t i = 0; i < bytes; ++i) {
        const std::uint8_t m =
            valid ? static_cast<std::uint8_t>(bits[i] & valid[i]) : bits[i];
        nans += std::popcount(m);
        bits[i] = static_cast<std::uint8_t>(~m);
    }
    *nan_count = nans;
    return made;
}

// Whether a FLAT float column has a NaN in a row that is not null.
bool any_present_nan_flat(const dftu_series* v) {
    const auto n = static_cast<std::size_t>(v->length);
    const std::uint8_t* valid =
        v->validity.block() ? v->validity.data() : nullptr;
    return with_float_cells(*v, [&](const auto* in) {
        for (std::size_t i = 0; i < n; ++i)
            if (is_nan_cell(in[i]) &&
                (!valid || ((valid[i >> 3] >> (i & 7)) & 1)))
                return true;
        return false;
    });
}

}  // namespace

// Whether a float column may have a NaN in a row that is not null, read in
// place. A layout other than FLAT, CHUNKED or a SELECTION over a FLAT base
// answers yes without looking.
bool may_have_present_nan(const dftu_series* v) {
    if (v->encoding == Encoding::Flat) return any_present_nan_flat(v);
    if (v->is_chunked()) {
        for (const auto& c : v->nested)
            if (may_have_present_nan(c.series.get())) return true;
        return false;
    }
    const dftu_series* base = v->child().get();
    if (v->encoding != Encoding::Selection || !base ||
        base->encoding != Encoding::Flat)
        return true;
    const auto* idx = reinterpret_cast<const std::int64_t*>(v->data.data());
    return with_float_cells(*base, [&](const auto* cells) {
        for (std::int64_t i = 0; i < v->length; ++i)
            if (idx[i] >= 0 && is_nan_cell(cells[idx[i]]) &&
                !dftu_series_is_null(v, i))
                return true;
        return false;
    });
}

namespace {

// NaN of a FLAT float column replaced by `fv`, or by a null. A column with no
// NaN is shared, not copied.
template <class T>
dftu_series* fill_nan_flat(const dftu_series* v, T fv, bool to_null) {
    const T* in = reinterpret_cast<const T*>(v->data.data());
    const auto n = static_cast<std::size_t>(v->length);
    if (!any_present_nan_flat(v)) return dftu_series_share(v);
    Series made{new_flat_like(*v, v->type, buffer_bytes(v->type, v->length))};
    if (!made.valid()) return nullptr;
    dftu_series* const out = made.handle();
    T* dst = reinterpret_cast<T*>(writable(out->data));
    if (!to_null) {
        for (std::size_t i = 0; i < n; ++i)
            dst[i] = is_nan_cell(in[i]) ? fv : in[i];
        return made.release();
    }
    if (n) std::memcpy(dst, in, n * sizeof(T));
    BufferView bitmap = or_empty(try_make_bitmap(v->length));
    if (!bitmap.block()) return nullptr;
    std::uint8_t* bits = writable(bitmap);
    const std::uint8_t* valid =
        v->validity.block() ? v->validity.data() : nullptr;
    for (std::size_t i = 0; i < n; ++i) {
        const bool present = !valid || ((valid[i >> 3] >> (i & 7)) & 1);
        if (present && !is_nan_cell(in[i]))
            bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
    out->null_count =
        v->length - static_cast<std::int64_t>(
                        dstd::bits::popcount_bytes(bits, bitmap.size()));
    out->validity = std::move(bitmap);
    return made.release();
}

}  // namespace

}  // namespace dftracer::utils::dataframe

using namespace dftracer::utils::dataframe;

namespace {

dftu_series* float_class_mask(const dftu_series* v,
                              dftu_series* (*self)(const dftu_series*),
                              std::int32_t mode) {
    if (!v) return nullptr;
    DFTU_DICTIONARY_ELEMENTWISE(v, self);
    DFTU_FLAT_OPERAND(v, flat_v, self(flat_v));
    return predicate_mask(v, mode);
}

}  // namespace

dftu_series* dftu_series_is_nan(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("is_nan");
    return float_class_mask(v, dftu_series_is_nan, 0);
}
dftu_series* dftu_series_is_finite(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("is_finite");
    return float_class_mask(v, dftu_series_is_finite, 1);
}
dftu_series* dftu_series_is_infinite(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("is_infinite");
    return float_class_mask(v, dftu_series_is_infinite, 2);
}

namespace {

// The validity bitmap as a Bool column (inverted for null_mask). A SELECTION,
// and a DICTIONARY with null entries, is read row by row through is_null; on
// every other layout validity is per row. A column with no bitmap has no
// nulls.
dftu_series* validity_mask(const dftu_series* v,
                           dftu_series* (*self)(const dftu_series*),
                           bool valid) {
    if (!v) return nullptr;
    DFTU_PER_CHUNK(v, self);
    dftu_series* out = new_bool_series(v->length);
    if (!out) return nullptr;
    if (v->rowwise_nulls()) {
        std::uint8_t* dst = writable(out->data);
        for (std::int64_t i = 0; i < v->length; ++i)
            if (dftu_series_is_null(v, i) != valid)
                dst[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        return out;
    }
    if (!v->validity.block()) {
        if (valid) std::memset(writable(out->data), 0xFF, out->data.size());
        return out;
    }
    const std::uint8_t* bm = v->validity.data();
    std::uint8_t* dst = writable(out->data);
    const std::size_t bytes =
        std::min(buffer_bytes(TypeId::Bool, v->length), v->validity.size());
    if (valid) {
        std::memcpy(dst, bm, bytes);
    } else {
        for (std::size_t i = 0; i < bytes; ++i)
            dst[i] = static_cast<std::uint8_t>(~bm[i]);
    }
    return out;
}

}  // namespace

dftu_series* dftu_series_valid_mask(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("valid_mask");
    return validity_mask(v, dftu_series_valid_mask, true);
}

dftu_series* dftu_series_null_mask(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("null_mask");
    return validity_mask(v, dftu_series_null_mask, false);
}

namespace {

// A null mask or valid mask, combined with the NaN rows of a float column:
// null or NaN (`na`), or neither. A column that is not a float has no NaN, so
// the answer is the plain mask.
dftu_series* nan_aware_mask(const dftu_series* v,
                            dftu_series* (*self)(const dftu_series*),
                            dftu_series* (*mask)(const dftu_series*), bool na) {
    if (!v) return nullptr;
    if (!is_float(v->type)) return mask(v);
    DFTU_FLAT_OPERAND(v, flat_v, self(flat_v));
    Series out{mask(v)};
    if (!out.valid()) return nullptr;
    const Series nan{nan_rows(v)};
    if (!nan.valid()) return nullptr;
    std::uint8_t* dst = writable(out.handle()->data);
    const std::uint8_t* src = nan.handle()->data.data();
    const std::size_t bytes = out.handle()->data.size();
    if (na) {
        for (std::size_t i = 0; i < bytes; ++i)
            dst[i] = static_cast<std::uint8_t>(dst[i] | src[i]);
    } else {
        for (std::size_t i = 0; i < bytes; ++i)
            dst[i] = static_cast<std::uint8_t>(dst[i] & ~src[i]);
    }
    return out.release();
}

}  // namespace

dftu_series* dftu_series_na_mask(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("na_mask");
    return nan_aware_mask(v, dftu_series_na_mask, dftu_series_null_mask, true);
}

dftu_series* dftu_series_notna_mask(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("notna_mask");
    return nan_aware_mask(v, dftu_series_notna_mask, dftu_series_valid_mask,
                          false);
}

dftu_series* dftu_series_fill_nan(const dftu_series* v, dftu_scalar fill) {
    const dftracer::utils::dataframe::EntryName entry_name("fill_nan");
    if (!v) return nullptr;
    if (!is_float(v->type)) return dftu_series_share(v);
    if (fill.kind == DFTU_SCALAR_TAG_STR || fill.kind == DFTU_SCALAR_TAG_ERR)
        return nullptr;
    if (v->encoding != Encoding::Flat && !may_have_present_nan(v))
        return dftu_series_share(v);
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_fill_nan(flat_v, fill));
    const bool to_null = fill.kind == DFTU_SCALAR_TAG_NULL;
    // The fill rounds to half once, not through Float32 first.
    if (v->type == TypeId::Float16)
        return fill_nan_flat<std::uint16_t>(
            v, float_to_half(scalar_value<float>(scalar_as_half(fill))),
            to_null);
    if (v->type == TypeId::Float32)
        return fill_nan_flat<float>(v, scalar_value<float>(fill), to_null);
    return fill_nan_flat<double>(v, scalar_value<double>(fill), to_null);
}

dftu_series* dftu_series_drop_nans(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("drop_nans");
    if (!v) return nullptr;
    return or_null(try_drop_nans(*v));
}

namespace dftracer::utils::dataframe {

// A null is not a NaN, so the null rows stay.
dstd::Result<Series> try_drop_nans(const dftu_series& v) {
    if (!is_float(v.type) ||
        (v.encoding != Encoding::Flat && !may_have_present_nan(&v)))
        return Series{dftu_series_share(&v)};
    if (v.encoding != Encoding::Flat) {
        DFTRACER_UTILS_TRY(const Series flat, try_materialize(v));
        if (!flat.valid()) return Series{};
        return try_drop_nans(*flat.handle());
    }
    std::int64_t nans = 0;
    DFTRACER_UTILS_TRY(const Series keep, keep_non_nan_flat(&v, &nans));
    if (nans == 0) return Series{dftu_series_share(&v)};
    return try_filter(v, *keep.handle());
}

dstd::Result<Series> try_keep_non_nan(const Series& c,
                                      std::int64_t* nan_count) {
    *nan_count = 0;
    if (!c.valid() || !is_float(c.type())) return Series{};
    if (c.is_flat()) return keep_non_nan_flat(c.handle(), nan_count);
    if (!may_have_present_nan(c.handle())) return Series{};
    DFTRACER_UTILS_TRY(const Series flat, try_materialize(*c.handle()));
    if (!flat.valid()) {
        *nan_count = -1;
        return Series{};
    }
    return keep_non_nan_flat(flat.handle(), nan_count);
}

}  // namespace dftracer::utils::dataframe

#endif  // HWY_ONCE
