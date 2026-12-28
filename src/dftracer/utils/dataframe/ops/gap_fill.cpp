// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/calendar.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/ops/ops_common.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <limits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

constexpr std::int64_t GRID_MAX_POINTS = 10'000'000;

bool is_integer_time(TypeId t) {
    switch (t) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return true;
        default:
            return false;
    }
}

// `f(T{})` with the C++ type T of the time type `type`.
template <class F>
auto with_time_type(TypeId type, F f) {
    switch (type) {
        case TypeId::Int8:
            return f(std::int8_t{});
        case TypeId::Int16:
            return f(std::int16_t{});
        case TypeId::Int32:
            return f(std::int32_t{});
        case TypeId::Int64:
            return f(std::int64_t{});
        case TypeId::Uint8:
            return f(std::uint8_t{});
        case TypeId::Uint16:
            return f(std::uint16_t{});
        case TypeId::Uint32:
            return f(std::uint32_t{});
        default:
            return f(std::uint64_t{});
    }
}

// A grid index or a time of either signedness, also the grid point below or
// above the range of the column.
using Wide = dstd::int128_t;

// `time` and `bucket` are the low 64 bits; the time type says how to read them.
struct Real {
    std::int64_t row;
    std::uint64_t time;
    std::uint64_t bucket;
};

}  // namespace

static dstd::Result<DataFrame> gap_fill_raw(
    const DataFrame& df, dstd::Span<const dstd::String> partition_by,
    dstd::StringView time, std::int64_t bucket,
    dstd::Span<const dstd::String> values, GapFillMode mode,
    dstd::Optional<dstd::Pair<std::int64_t, std::int64_t>> range) {
    if (bucket <= 0)
        return invalid_argument<"gap_fill: bucket_width must be positive">();
    const dstd::Result<std::size_t> time_col =
        ops::column_named(df, time, "gap_fill");
    if (!time_col) return time_col.error();
    const std::size_t time_at = *time_col;
    const TypeId time_type = df.columns[time_at].type();
    if (!is_integer_time(time_type))
        return invalid_argument<"gap_fill: time column must be integer">();
    dstd::Vector<std::size_t> part_at;
    dstd::Vector<std::size_t> value_at;
    for (const dstd::String& n : partition_by) {
        const dstd::Result<std::size_t> at =
            ops::column_named(df, n, "gap_fill");
        if (!at) return at.error();
        part_at.push_back(*at);
    }
    for (const dstd::String& n : values) {
        const dstd::Result<std::size_t> found =
            ops::column_named(df, n, "gap_fill");
        if (!found) return found.error();
        const std::size_t at = *found;
        if (mode == GapFillMode::Linear &&
            value_domain(df.columns[at].type()) != ValueDomain::Numeric)
            return invalid_argument<
                "gap_fill: LINEAR fill over a non-numeric column">();
        value_at.push_back(at);
    }

    dstd::Result<dstd::Vector<ColumnReader>> part_views =
        ops::views_of(df, partition_by, "gap_fill");
    if (!part_views) return part_views.error();
    const dstd::Vector<ColumnReader> parts = std::move(*part_views);
    dstd::Vector<ColumnReader> keys = parts;
    keys.emplace_back(df.columns[time_at]);
    const ColumnReader& times = keys.back();
    dstd::Vector<ColumnReader> linear;
    if (mode == GapFillMode::Linear)
        for (const std::size_t at : value_at)
            linear.emplace_back(df.columns[at]);
    const bool unsigned_time = times.kind() == ColumnReader::Kind::Unsigned;
    const auto width = static_cast<std::uint64_t>(bucket);
    // The bucket is floor(time / width); its grid point is bucket * width.
    const auto read_real = [&](std::int64_t row) -> Real {
        if (unsigned_time) {
            const std::uint64_t t = times.get_uint(row);
            return {row, t, t / width};
        }
        const std::int64_t t = times.get_int(row);
        return {row, static_cast<std::uint64_t>(t),
                static_cast<std::uint64_t>(common::floor_div(t, bucket))};
    };
    const auto widen = [&](std::uint64_t bits) -> Wide {
        return unsigned_time ? Wide{bits}
                             : Wide{static_cast<std::int64_t>(bits)};
    };
    const auto [time_min, time_max] = with_time_type(time_type, []<class T>(T) {
        return dstd::Pair<Wide, Wide>{std::numeric_limits<T>::min(),
                                      std::numeric_limits<T>::max()};
    });

    const std::int64_t n = df.num_rows();
    const dstd::Vector<std::int64_t> order = order_rows(keys, n);

    // Per output row: its own row (-1 generated), its partition's row, the
    // last real row before it (Locf) and the low 64 bits of its time.
    dstd::Vector<std::int64_t> src;
    dstd::Vector<std::int64_t> part_src;
    dstd::Vector<std::int64_t> carried;
    dstd::Vector<std::uint64_t> time_out;
    dstd::Vector<dstd::Vector<double>> lin_value(linear.size());
    dstd::Vector<dstd::Vector<std::uint8_t>> lin_valid(linear.size());

    dstd::Vector<Real> reals;
    for (std::int64_t p = 0; p < n;) {
        const std::int64_t q = parts.empty() ? n : run_end(parts, order, p);
        reals.clear();
        for (std::int64_t r = p; r < q; ++r) {
            const std::int64_t g = order[static_cast<std::size_t>(r)];
            if (times.is_null(g)) continue;
            const Real real = read_real(g);
            if (!reals.empty() && reals.back().bucket == real.bucket) continue;
            reals.push_back(real);
        }
        if (!reals.empty()) {
            const Wide start =
                range ? Wide{common::floor_div(range->first, bucket)}
                      : widen(reals.front().bucket);
            const Wide end =
                range ? Wide{common::floor_div(range->second, bucket)}
                      : widen(reals.back().bucket);
            if (end >= start) {
                if (end - start >= GRID_MAX_POINTS)
                    return invalid_argument<
                        "gap_fill: grid exceeds 10,000,000 points; narrow the "
                        "range or widen the bucket">();
                const std::int64_t rep = reals.front().row;
                std::int64_t j = 0;
                const auto count = static_cast<std::int64_t>(reals.size());
                while (j < count &&
                       widen(reals[static_cast<std::size_t>(j)].bucket) < start)
                    ++j;
                const bool starts_real =
                    j < count &&
                    widen(reals[static_cast<std::size_t>(j)].bucket) == start;
                // Grid times rise, so the ends stand for all of them, and the
                // low bits below are exact.
                if ((!starts_real && start * bucket < time_min) ||
                    end * bucket > time_max)
                    return invalid_argument<
                        "gap_fill: a grid time does not fit the time column "
                        "'{}' of type '{}'; narrow the range">(
                        time, type_name(time_type));
                const auto points = static_cast<std::uint64_t>(end - start) + 1;
                for (std::uint64_t step = 0; step < points; ++step) {
                    const std::uint64_t k =
                        static_cast<std::uint64_t>(start) + step;
                    const bool has_real =
                        j < count &&
                        reals[static_cast<std::size_t>(j)].bucket == k;
                    const std::uint64_t grid =
                        has_real ? reals[static_cast<std::size_t>(j)].time
                                 : k * width;
                    time_out.push_back(grid);
                    const std::int64_t prev = j - 1;
                    const std::int64_t next = j < count ? j : -1;
                    part_src.push_back(rep);
                    if (has_real) {
                        const Real& r = reals[static_cast<std::size_t>(j)];
                        src.push_back(r.row);
                        carried.push_back(r.row);
                    } else {
                        src.push_back(-1);
                        carried.push_back(
                            prev >= 0
                                ? reals[static_cast<std::size_t>(prev)].row
                                : -1);
                    }
                    for (std::size_t v = 0; v < linear.size(); ++v) {
                        const ColumnReader& col = linear[v];
                        double out = 0.0;
                        bool valid = false;
                        if (has_real) {
                            const std::int64_t row =
                                reals[static_cast<std::size_t>(j)].row;
                            if (!col.is_null(row)) {
                                out = col.get_double(row);
                                valid = true;
                            }
                        } else if (prev >= 0 && next >= 0) {
                            const Real& lo =
                                reals[static_cast<std::size_t>(prev)];
                            const Real& hi =
                                reals[static_cast<std::size_t>(next)];
                            if (!col.is_null(lo.row) && !col.is_null(hi.row)) {
                                const double v0 = col.get_double(lo.row);
                                const double v1 = col.get_double(hi.row);
                                const auto done =
                                    static_cast<double>(grid - lo.time);
                                const auto whole =
                                    static_cast<double>(hi.time - lo.time);
                                out = v0 + (v1 - v0) * done / whole;
                                valid = true;
                            }
                        }
                        lin_value[v].push_back(out);
                        lin_valid[v].push_back(valid ? 1 : 0);
                    }
                    if (has_real) ++j;
                }
            }
        }
        p = q;
    }

    DataFrame out;
    out.names = df.names;
    for (std::size_t c = 0; c < df.columns.size(); ++c) {
        const Series& col = df.columns[c];
        if (c == time_at) {
            out.columns.push_back(with_time_type(time_type, [&]<class T>(T) {
                dstd::Vector<T> narrow(time_out.size());
                for (std::size_t i = 0; i < time_out.size(); ++i)
                    narrow[i] = static_cast<T>(time_out[i]);
                return Series::flat(time_type, narrow.data(),
                                    static_cast<std::int64_t>(narrow.size()));
            }));
            continue;
        }
        if (std::find(part_at.begin(), part_at.end(), c) != part_at.end()) {
            out.columns.push_back(col.take(part_src));
            continue;
        }
        const auto v = std::find(value_at.begin(), value_at.end(), c);
        if (v == value_at.end()) {
            out.columns.push_back(col.take(src));
        } else if (mode == GapFillMode::Locf) {
            out.columns.push_back(col.take(carried));
        } else if (mode == GapFillMode::Linear) {
            const auto at = static_cast<std::size_t>(v - value_at.begin());
            dstd::Vector<std::uint8_t> bits =
                ops::valid_bits(lin_value[at].size());
            for (std::size_t i = 0; i < lin_valid[at].size(); ++i)
                if (!lin_valid[at][i]) ops::set_null(bits, i);
            out.columns.push_back(Series::flat_f64(
                lin_value[at].data(),
                static_cast<std::int64_t>(lin_value[at].size()), bits.data()));
        } else {
            out.columns.push_back(col.take(src));
        }
    }
    return out;
}

dstd::Result<DataFrame> gap_fill(
    const DataFrame& df, dstd::Span<const dstd::String> partition_by,
    dstd::StringView time, std::int64_t bucket,
    dstd::Span<const dstd::String> values, GapFillMode mode,
    dstd::Optional<dstd::Pair<std::int64_t, std::int64_t>> range) {
    dstd::Result<DataFrame> out =
        gap_fill_raw(without_hidden_index_columns(df), partition_by, time,
                     bucket, values, mode, range);
    if (out) index_drop<"gap_fill">(*out);
    return out;
}
}  // namespace dftracer::utils::dataframe
