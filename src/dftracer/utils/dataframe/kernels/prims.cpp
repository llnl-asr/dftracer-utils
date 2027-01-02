// SPDX-License-Identifier: MIT
// Unary numeric primitives (ilog2/mix64/popcount/...) as a hand-written Highway
// dataframe kernel over an Int64/Uint64 column, producing an Int64 column. The
// scalar tail reuses the core bit/hash primitives so the SIMD body and the tail
// stay in agreement with the JIT/plugin path (the plugin prims header mirrors
// them).

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/kernels/prims.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>

#include <cstddef>
#include <cstdint>

// Highway runtime dispatch: recompile this TU once per ISA, pick the best at
// load time.
#undef HWY_TARGET_INCLUDE
#define HWY_TARGET_INCLUDE "dftracer/utils/dataframe/kernels/prims.cpp"
#include <hwy/foreach_target.h>  // must precede highway.h
#include <hwy/highway.h>
// clang-format off
#include <dftracer/utils/dataframe/internal/simd_loops-inl.h>
// clang-format on

HWY_BEFORE_NAMESPACE();
namespace dftracer::utils::dataframe {
namespace HWY_NAMESPACE {

// out[k] = vec_op(a[k]) a vector at a time, then scalar_op(a[k]) for the tail.
template <class VecOp, class ScalarOp>
void MapU64(const std::uint64_t* a, std::uint64_t* out, std::size_t n,
            VecOp vec_op, ScalarOp scalar_op) {
    const hwy::HWY_NAMESPACE::ScalableTag<std::uint64_t> d;
    std::size_t i = for_each_vector(d, n, [&](std::size_t k) HWY_ATTR {
        hwy::HWY_NAMESPACE::StoreU(
            vec_op(d, hwy::HWY_NAMESPACE::LoadU(d, a + k)), d, out + k);
    });
    for (; i < n; ++i) out[i] = static_cast<std::uint64_t>(scalar_op(a[i]));
}

// `top` minus the leading zero count, or 0 for a zero lane.
template <class D, class V>
HWY_INLINE V ZeroOrTopMinusClz(D d, V x, std::uint64_t top) {
    const auto r =
        hwy::HWY_NAMESPACE::Sub(hwy::HWY_NAMESPACE::Set(d, top),
                                hwy::HWY_NAMESPACE::LeadingZeroCount(x));
    return hwy::HWY_NAMESPACE::IfThenElseZero(
        hwy::HWY_NAMESPACE::Ne(x, hwy::HWY_NAMESPACE::Zero(d)), r);
}

void PrimImpl(std::int32_t op, const std::uint64_t* a, std::int64_t* out_i64,
              std::size_t n) {
    auto* out = reinterpret_cast<std::uint64_t*>(out_i64);
    switch (static_cast<Prim>(op)) {
        case Prim::Ilog2:
            MapU64(
                a, out, n,
                [](auto d, auto x)
                    HWY_ATTR { return ZeroOrTopMinusClz(d, x, 63); },
                [](std::uint64_t x) {
                    return dftracer::utils::dstd::bits::ilog2_u64(x);
                });
            break;
        case Prim::BitWidth:
            MapU64(
                a, out, n,
                [](auto d, auto x)
                    HWY_ATTR { return ZeroOrTopMinusClz(d, x, 64); },
                [](std::uint64_t x) {
                    return dftracer::utils::dstd::bits::bit_width_u64(x);
                });
            break;
        case Prim::Popcount:
            MapU64(
                a, out, n,
                [](auto, auto x)
                    HWY_ATTR { return hwy::HWY_NAMESPACE::PopulationCount(x); },
                [](std::uint64_t x) {
                    return dftracer::utils::dstd::bits::popcount_u64(x);
                });
            break;
        case Prim::Clz:
            MapU64(
                a, out, n,
                [](auto, auto x) HWY_ATTR {
                    return hwy::HWY_NAMESPACE::LeadingZeroCount(x);
                },
                [](std::uint64_t x) {
                    return dftracer::utils::dstd::bits::clz_u64(x);
                });
            break;
        case Prim::Ctz:
            MapU64(
                a, out, n,
                [](auto, auto x) HWY_ATTR {
                    return hwy::HWY_NAMESPACE::TrailingZeroCount(x);
                },
                [](std::uint64_t x) {
                    return dftracer::utils::dstd::bits::ctz_u64(x);
                });
            break;
        case Prim::Mix64:
            MapU64(
                a, out, n,
                [](auto d, auto v) HWY_ATTR {
                    auto x = hwy::HWY_NAMESPACE::Add(
                        v, hwy::HWY_NAMESPACE::Set(
                               d, dftracer::utils::dstd::hash::GOLDEN_RATIO));
                    x = hwy::HWY_NAMESPACE::Mul(
                        hwy::HWY_NAMESPACE::Xor(
                            x, hwy::HWY_NAMESPACE::ShiftRight<30>(x)),
                        hwy::HWY_NAMESPACE::Set(
                            d, dftracer::utils::dstd::hash::SPLITMIX64_MUL1));
                    x = hwy::HWY_NAMESPACE::Mul(
                        hwy::HWY_NAMESPACE::Xor(
                            x, hwy::HWY_NAMESPACE::ShiftRight<27>(x)),
                        hwy::HWY_NAMESPACE::Set(
                            d, dftracer::utils::dstd::hash::SPLITMIX64_MUL2));
                    return hwy::HWY_NAMESPACE::Xor(
                        x, hwy::HWY_NAMESPACE::ShiftRight<31>(x));
                },
                [](std::uint64_t x) {
                    return dftracer::utils::dstd::hash::splitmix64(x);
                });
            break;
        default:
            for (std::size_t i = 0; i < n; ++i) out[i] = 0;
    }
}

}  // namespace HWY_NAMESPACE
}  // namespace dftracer::utils::dataframe
HWY_AFTER_NAMESPACE();

#if HWY_ONCE
namespace dftracer::utils::dataframe {

HWY_EXPORT(PrimImpl);

namespace {

dftu_series* prim_col(const dftu_series* a, std::int32_t op) {
    if (a == nullptr || a->encoding != Encoding::Flat) return nullptr;
    if (a->type != TypeId::Int64 && a->type != TypeId::Uint64) return nullptr;

    auto* out = new_flat_like(
        *a, TypeId::Int64,
        static_cast<std::size_t>(a->length) * sizeof(std::int64_t));
    if (!out) return nullptr;

    const auto* in = reinterpret_cast<const std::uint64_t*>(a->data.data());
    auto* o = reinterpret_cast<std::int64_t*>(writable(out->data));
    HWY_DYNAMIC_DISPATCH(PrimImpl)(op, in, o,
                                   static_cast<std::size_t>(a->length));
    return out;
}

}  // namespace

Series prim(const Series& a, Prim op) {
    return Series{
        entry(dftu_series_prim, a.handle(), static_cast<dftu_prim_op>(op))};
}

}  // namespace dftracer::utils::dataframe

dftu_series* dftu_series_prim(const dftu_series* a, dftu_prim_op op) {
    const dftracer::utils::dataframe::EntryName entry_name("prim");
    DFTU_FLAT_OPERAND(a, flat_a, dftu_series_prim(flat_a, op));

    return dftracer::utils::dataframe::prim_col(a, op);
}

#endif  // HWY_ONCE
