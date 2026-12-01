// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_TEMPORAL_ARITH_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_TEMPORAL_ARITH_H

#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <optional>

namespace dftracer::utils::dataframe {

enum class TemporalOp : std::int32_t { Add, Sub, Mul, Div };

/// Nanoseconds per tick of `unit`, used to compare and rescale between
/// TimeUnit granularities.
constexpr std::int64_t nanos_per_unit(TimeUnit unit) noexcept {
    switch (unit) {
        case TimeUnit::Second:
            return 1'000'000'000LL;
        case TimeUnit::Milli:
            return 1'000'000LL;
        case TimeUnit::Micro:
            return 1'000LL;
        case TimeUnit::Nano:
            return 1LL;
    }
    return 1LL;
}

/// The finer (higher-resolution, smaller tick) of `a` and `b`.
constexpr TimeUnit finer_unit(TimeUnit a, TimeUnit b) noexcept {
    return nanos_per_unit(a) <= nanos_per_unit(b) ? a : b;
}

/// Nanoseconds one tick of `t` spans: a Date32 counts days of 86400 seconds
/// and a Date64 milliseconds, the units their own type has no room for.
constexpr std::int64_t tick_nanos(TypeId t, TimeUnit unit) noexcept {
    if (t == TypeId::Date32) return 86'400'000'000'000LL;
    if (t == TypeId::Date64) return 1'000'000LL;
    return nanos_per_unit(unit);
}

/// The unit a Date32/Date64/Time32 difference carries: seconds for a Date32
/// (a day is 86400 of them), milliseconds for a Date64, and the Time32's own.
constexpr TimeUnit date_diff_unit(TypeId t, TimeUnit unit) noexcept {
    if (t == TypeId::Date32) return TimeUnit::Second;
    if (t == TypeId::Date64) return TimeUnit::Milli;
    return unit;
}

/// The result type of a temporal column-column arithmetic op.
struct TemporalResult {
    TypeId id;
    TimeUnit unit;
    /// Timestamp only; empty means naive (no timezone).
    dstd::String timezone;
};

/// Result of a Timestamp/Duration/Time64 column-column arithmetic op; see
/// the Timestamp/Duration/Time64 TypeId docs (types.h) for the full rule
/// table. The result unit is the finer of the two operand units - the
/// coarser side rescales up exactly, never down (which would truncate).
/// `Timestamp - Timestamp` additionally refuses a timezone mismatch,
/// including naive-vs-aware, rather than guessing which one wins.
/// Date32/Date64/Time32 operands are taken by a Sub of the same type, which
/// is the Duration a diff gives: a Date32's day is 86400 seconds, a Date64
/// counts milliseconds and two Time32 the finer unit. Their Int32 storage is
/// widened to Int64 before the subtraction. Every other op refuses them:
/// Date32/64 have no TimeUnit to reconcile against a Duration tick, and a
/// Time32 with a Duration or Timestamp needs a rescale this pass lacks.
inline dstd::Optional<TemporalResult> temporal_binop_result(
    TypeId a_id, TimeUnit a_unit, dstd::StringView a_tz, TypeId b_id,
    TimeUnit b_unit, dstd::StringView b_tz, TemporalOp op) {
    auto is_ts = [](TypeId t) { return t == TypeId::Timestamp; };
    auto is_dur = [](TypeId t) { return t == TypeId::Duration; };
    auto is_time64 = [](TypeId t) { return t == TypeId::Time64; };
    auto date_diff = [](TypeId t) {
        return t == TypeId::Date32 || t == TypeId::Date64 ||
               t == TypeId::Time32;
    };

    // Two Time32 units meet at the finer one, as pandas gives.
    if (op == TemporalOp::Sub && a_id == b_id && date_diff(a_id))
        return TemporalResult{TypeId::Duration,
                              a_id == TypeId::Time32
                                  ? finer_unit(a_unit, b_unit)
                                  : date_diff_unit(a_id, a_unit),
                              ""};

    if (!((is_ts(a_id) || is_dur(a_id) || is_time64(a_id)) &&
          (is_ts(b_id) || is_dur(b_id) || is_time64(b_id))))
        return dstd::nullopt;

    const TimeUnit unit = finer_unit(a_unit, b_unit);

    if (op == TemporalOp::Add) {
        if (is_ts(a_id) && is_dur(b_id))
            return TemporalResult{TypeId::Timestamp, unit, dstd::String(a_tz)};
        if (is_dur(a_id) && is_ts(b_id))
            return TemporalResult{TypeId::Timestamp, unit, dstd::String(b_tz)};
        if (is_dur(a_id) && is_dur(b_id))
            return TemporalResult{TypeId::Duration, unit, ""};
        if (is_time64(a_id) && is_dur(b_id))
            return TemporalResult{TypeId::Time64, unit, ""};
        if (is_dur(a_id) && is_time64(b_id))
            return TemporalResult{TypeId::Time64, unit, ""};
        return dstd::nullopt;
    }
    if (op == TemporalOp::Sub) {
        if (is_ts(a_id) && is_ts(b_id)) {
            if (a_tz != b_tz) return dstd::nullopt;
            return TemporalResult{TypeId::Duration, unit, ""};
        }
        if (is_ts(a_id) && is_dur(b_id))
            return TemporalResult{TypeId::Timestamp, unit, dstd::String(a_tz)};
        if (is_time64(a_id) && is_time64(b_id))
            return TemporalResult{TypeId::Duration, unit, ""};
        if (is_time64(a_id) && is_dur(b_id))
            return TemporalResult{TypeId::Time64, unit, ""};
        if (is_dur(a_id) && is_dur(b_id))
            return TemporalResult{TypeId::Duration, unit, ""};
        return dstd::nullopt;
    }
    return dstd::nullopt;
}

/// Result of a Duration-by-scalar Mul/Div (the only defined temporal-scalar
/// op): the unit is unchanged, since scaling a tick count by a dimensionless
/// number does not change what a tick means. Timestamp and Time64 stay
/// refused for every scalar op (Add/Sub included): a bare scalar carries no
/// unit, so "timestamp + 5" cannot mean anything without guessing one.
inline dstd::Optional<TemporalResult> temporal_scalarop_result(TypeId a_id,
                                                               TimeUnit a_unit,
                                                               TemporalOp op) {
    if (a_id == TypeId::Duration &&
        (op == TemporalOp::Mul || op == TemporalOp::Div))
        return TemporalResult{TypeId::Duration, a_unit, ""};
    return dstd::nullopt;
}

/// Rescales `n` int64 ticks in `from` up to the finer `to` (multiplying by
/// the exact integer ratio between the two granularities), checked for
/// int64 overflow. Only called when `from != to`, coarse-to-fine (see
/// finer_unit): the caller never asks this to divide, which would truncate.
inline dstd::Optional<dstd::Vector<std::int64_t>> rescale_ticks_up(
    const std::int64_t* p, std::size_t n, TimeUnit from, TimeUnit to) {
    const std::int64_t ratio = nanos_per_unit(from) / nanos_per_unit(to);
    dstd::Vector<std::int64_t> out(n);
    for (std::size_t i = 0; i < n; ++i) {
        std::int64_t r;
        if (dstd::bits::mul_overflow(p[i], ratio, &r)) return dstd::nullopt;
        out[i] = r;
    }
    return out;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_TEMPORAL_ARITH_H
