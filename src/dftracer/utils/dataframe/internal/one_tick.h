// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_ONE_TICK_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_ONE_TICK_H

#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/temporal_arith.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstdint>

namespace dftracer::utils::dataframe {

/// Whether `a` and `b` count the same kind of time (two instants, two
/// durations or two times of day) in ticks of different length, so their
/// stored integers do not compare.
inline bool ticks_differ(const dftu_series& a, const dftu_series& b) noexcept {
    const auto kind = [](TypeId t) {
        switch (t) {
            case TypeId::Date32:
            case TypeId::Date64:
            case TypeId::Timestamp:
                return 1;
            case TypeId::Duration:
                return 2;
            case TypeId::Time32:
            case TypeId::Time64:
                return 3;
            default:
                return 0;
        }
    };
    return kind(a.type) != 0 && kind(a.type) == kind(b.type) &&
           tick_nanos(a.type, a.time_unit()) !=
               tick_nanos(b.type, b.time_unit());
}

/// Each tick of `c` times `ratio` as Int64, a null row kept; an invalid Series
/// when one does not fit.
inline Series ticks_times(const dftu_series& c, std::int64_t ratio) {
    const std::int64_t n = c.length;
    dstd::Vector<std::int64_t> out(static_cast<std::size_t>(n), 0);
    dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>((n + 7) / 8), 0);
    for (std::int64_t i = 0; i < n; ++i) {
        std::int64_t tick = 0;
        if (!try_cell_i64(&c, i, tick)) continue;
        if (dstd::bits::mul_overflow(tick, ratio,
                                     &out[static_cast<std::size_t>(i)]))
            return Series{};
        valid[static_cast<std::size_t>(i >> 3)] |=
            static_cast<std::uint8_t>(1u << (i & 7));
    }
    return Series::flat(TypeId::Int64, out.data(), n, valid.data());
}

/// `fn(a, b, rest...)` on the two columns of @ref ticks_differ as Int64 counts
/// of the shorter tick. Null, with the reason logged, when a value does not fit
/// 64 bits in it.
template <class Fn, class... Rest>
dftu_series* in_one_tick(const dftu_series& a, const dftu_series& b, Fn fn,
                         Rest... rest) {
    const std::int64_t of_a = tick_nanos(a.type, a.time_unit());
    const std::int64_t of_b = tick_nanos(b.type, b.time_unit());
    const std::int64_t tick = std::min(of_a, of_b);
    const Series x = ticks_times(a, of_a / tick);
    const Series y = ticks_times(b, of_b / tick);
    if (!x.valid() || !y.valid()) {
        DFTRACER_UTILS_LOG_ERROR(
            "a time value of type '{}' or '{}' does not fit 64 bits in the "
            "finer unit of the two",
            type_name(a.type), type_name(b.type));
        return nullptr;
    }
    return fn(x.handle(), y.handle(), rest...);
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_ONE_TICK_H
