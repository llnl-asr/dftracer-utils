// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/kernels/logical.h>
#include <dftracer/utils/dstd/bits.h>

#include <cstddef>
#include <cstdint>

#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "dftracer/utils/dataframe/kernels/logical.cpp"
#include <hwy/foreach_target.h>  // must precede highway.h
#include <hwy/highway.h>
// clang-format off
#include <dftracer/utils/dataframe/internal/simd_loops-inl.h>
// clang-format on

HWY_BEFORE_NAMESPACE();
namespace dftracer::utils::dataframe {
namespace HWY_NAMESPACE {

// Bitwise AND/OR/NOT over the packed bool bitmap, one u8 vector at a time; the
// trailing bytes are handled scalar. Output bytes are identical to the scalar
// byte loop, so tail-bit handling stays with the caller (NOT still masks).
// AND and OR differ only in the operator, so one template spells both.
template <bool IsOr>
void BytesOp(const std::uint8_t* a, const std::uint8_t* b, std::uint8_t* o,
             std::size_t n) {
    const hwy::HWY_NAMESPACE::ScalableTag<std::uint8_t> d;
    std::size_t i = for_each_vector(d, n, [&](std::size_t k) HWY_ATTR {
        const auto va = hwy::HWY_NAMESPACE::LoadU(d, a + k);
        const auto vb = hwy::HWY_NAMESPACE::LoadU(d, b + k);
        if constexpr (IsOr)
            hwy::HWY_NAMESPACE::StoreU(hwy::HWY_NAMESPACE::Or(va, vb), d,
                                       o + k);
        else
            hwy::HWY_NAMESPACE::StoreU(hwy::HWY_NAMESPACE::And(va, vb), d,
                                       o + k);
    });
    for (; i < n; ++i)
        o[i] = IsOr ? static_cast<std::uint8_t>(a[i] | b[i])
                    : static_cast<std::uint8_t>(a[i] & b[i]);
}

void AndBytes(const std::uint8_t* a, const std::uint8_t* b, std::uint8_t* o,
              std::size_t n) {
    BytesOp<false>(a, b, o, n);
}

void OrBytes(const std::uint8_t* a, const std::uint8_t* b, std::uint8_t* o,
             std::size_t n) {
    BytesOp<true>(a, b, o, n);
}

void NotBytes(const std::uint8_t* a, std::uint8_t* o, std::size_t n) {
    const hwy::HWY_NAMESPACE::ScalableTag<std::uint8_t> d;
    std::size_t i = for_each_vector(d, n, [&](std::size_t k) HWY_ATTR {
        hwy::HWY_NAMESPACE::StoreU(
            hwy::HWY_NAMESPACE::Not(hwy::HWY_NAMESPACE::LoadU(d, a + k)), d,
            o + k);
    });
    for (; i < n; ++i) o[i] = static_cast<std::uint8_t>(~a[i]);
}

}  // namespace HWY_NAMESPACE
}  // namespace dftracer::utils::dataframe
HWY_AFTER_NAMESPACE();

#if HWY_ONCE
namespace dftracer::utils::dataframe {

HWY_EXPORT(AndBytes);
HWY_EXPORT(OrBytes);
HWY_EXPORT(NotBytes);

Series logical_and(const Series& a, const Series& b) {
    return Series{
        entry(dftu_series_logical, a.handle(), b.handle(), DFTU_LOGICAL_AND)};
}
Series logical_or(const Series& a, const Series& b) {
    return Series{
        entry(dftu_series_logical, a.handle(), b.handle(), DFTU_LOGICAL_OR)};
}
Series logical_not(const Series& a) {
    return Series{entry(dftu_series_logical_not, a.handle())};
}

}  // namespace dftracer::utils::dataframe

namespace {

// Clear bits beyond `length` in the final byte so unused high bits stay 0.
void mask_tail(std::uint8_t* bits, std::int64_t length) {
    std::int64_t rem = length & 7;
    if (rem != 0)
        bits[length >> 3] &=
            static_cast<std::uint8_t>((1u << static_cast<unsigned>(rem)) - 1);
}

// Store `valid` as out's validity, or drop it when every row is valid.
void set_validity(dftu_series* out,
                  dftracer::utils::dataframe::BufferView valid,
                  std::size_t bytes) {
    mask_tail(dftracer::utils::dataframe::writable(valid), out->length);
    const auto set = static_cast<std::int64_t>(
        dftracer::utils::dstd::bits::popcount_bytes(valid.data(), bytes));
    out->null_count = out->length - set;
    if (out->null_count != 0) out->validity = std::move(valid);
}

// Kleene AND/OR: a row is known when either side decides it (a valid NO for
// AND, a valid YES for OR) or both are valid. A null row stores data 0, so a
// selection over data bits alone never keeps it.
// False when there is no memory for the validity.
bool kleene(const dftu_series* a, const dftu_series* b, bool is_and,
            dftu_series* out, std::size_t bytes) {
    using dftracer::utils::dataframe::writable;
    const std::uint8_t* pa = a->data.data();
    const std::uint8_t* pb = b->data.data();
    const std::uint8_t* va = a->validity.block() ? a->validity.data() : nullptr;
    const std::uint8_t* vb = b->validity.block() ? b->validity.data() : nullptr;
    auto valid = dftracer::utils::dataframe::or_empty(
        dftracer::utils::dataframe::try_make_buffer(bytes));
    if (!valid.block()) return false;
    std::uint8_t* po = writable(out->data);
    std::uint8_t* pv = writable(valid);
    for (std::size_t i = 0; i < bytes; ++i) {
        const std::uint8_t ma = va ? va[i] : 0xFF;
        const std::uint8_t mb = vb ? vb[i] : 0xFF;
        const unsigned ta = pa[i] & ma, fa = ~pa[i] & ma;
        const unsigned tb = pb[i] & mb, fb = ~pb[i] & mb;
        const unsigned t = is_and ? ta & tb : ta | tb;
        const unsigned f = is_and ? fa | fb : fa & fb;
        po[i] = static_cast<std::uint8_t>(t);
        pv[i] = static_cast<std::uint8_t>(t | f);
    }
    mask_tail(po, out->length);
    set_validity(out, std::move(valid), bytes);
    return true;
}

}  // namespace

dftu_series* dftu_series_logical(const dftu_series* a, const dftu_series* b,
                                 dftu_logical_op op) {
    const dftracer::utils::dataframe::EntryName entry_name("logical");
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_logical(flat_a, b, op));
    DFTU_FLAT_OPERAND(b, flat_b, dftu_series_logical(a, flat_b, op));

    using namespace dftracer::utils::dataframe;
    using dftracer::utils::dataframe::buffer_bytes;
    using dftracer::utils::dataframe::Encoding;
    using dftracer::utils::dataframe::LogicalOp;
    using dftracer::utils::dataframe::TypeId;
    using dftracer::utils::dataframe::writable;
    if (a->encoding != Encoding::Flat || b->encoding != Encoding::Flat)
        return nullptr;
    if (a->type != TypeId::Bool || b->type != TypeId::Bool) return nullptr;
    if (a->length != b->length) return nullptr;
    if (op < static_cast<std::int32_t>(LogicalOp::And) ||
        op > static_cast<std::int32_t>(LogicalOp::Or))
        return nullptr;

    const std::size_t bytes = buffer_bytes(TypeId::Bool, a->length);
    Series made{new_flat(TypeId::Bool, a->length, bytes)};
    if (!made.valid()) return nullptr;
    dftu_series* const out = made.handle();

    if (a->validity.block() || b->validity.block())
        return kleene(a, b, op == static_cast<std::int32_t>(LogicalOp::And),
                      out, bytes)
                   ? made.release()
                   : nullptr;
    const std::uint8_t* pa = a->data.data();
    const std::uint8_t* pb = b->data.data();
    std::uint8_t* po = writable(out->data);
    switch (static_cast<LogicalOp>(op)) {
        case LogicalOp::And:
            HWY_DYNAMIC_DISPATCH(AndBytes)(pa, pb, po, bytes);
            break;
        case LogicalOp::Or:
            HWY_DYNAMIC_DISPATCH(OrBytes)(pa, pb, po, bytes);
            break;
    }
    return made.release();
}

dftu_series* dftu_series_logical_not(const dftu_series* a) {
    const dftracer::utils::dataframe::EntryName entry_name("logical_not");
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_logical_not(flat_a));

    using namespace dftracer::utils::dataframe;
    using dftracer::utils::dataframe::buffer_bytes;
    using dftracer::utils::dataframe::Encoding;
    using dftracer::utils::dataframe::TypeId;
    using dftracer::utils::dataframe::writable;
    if (a->encoding != Encoding::Flat || a->type != TypeId::Bool)
        return nullptr;

    const std::size_t bytes = buffer_bytes(TypeId::Bool, a->length);
    dftu_series* const out = new_flat(TypeId::Bool, a->length, bytes);
    if (!out) return nullptr;

    const std::uint8_t* pa = a->data.data();
    std::uint8_t* po = writable(out->data);
    HWY_DYNAMIC_DISPATCH(NotBytes)(pa, po, bytes);
    if (a->validity.block()) {
        const std::uint8_t* va = a->validity.data();
        for (std::size_t i = 0; i < bytes; ++i)
            po[i] = static_cast<std::uint8_t>(po[i] & va[i]);
        out->validity = a->validity;
        out->null_count = a->null_count;
    }
    mask_tail(po, a->length);
    return out;
}

#endif  // HWY_ONCE
