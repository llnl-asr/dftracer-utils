// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/quantile_lerp.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/kernels/running.h>
#include <dftracer/utils/dataframe/ops/ops_common.h>
#include <dftracer/utils/dataframe/udaf_registry.h>
#include <dftracer/utils/dataframe/udaf_states.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <optional>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

using Kind = ColumnReader::Kind;

// The sorted positions [begin, end) of one partition.
struct Part {
    std::int64_t begin;
    std::int64_t end;
};

// The rows in (partition, order) sorted order and the partitions in it.
struct Layout {
    std::int64_t n = 0;
    RowVector idx;
    dstd::RawBuffer<Part> parts;
    const dstd::Vector<ColumnReader>* order_keys = nullptr;

    // Whether the rows at sorted positions `a` and `b` tie on the order keys.
    bool tie(std::int64_t a, std::int64_t b) const {
        return same_keys(*order_keys, idx[static_cast<std::size_t>(a)],
                         idx[static_cast<std::size_t>(b)]);
    }
    std::int64_t row(std::int64_t pos) const {
        return idx[static_cast<std::size_t>(pos)];
    }
    // Calls fn(r, g, prev) for each position r of each partition: g is its
    // source row, prev the source row before it in the partition, -1 for the
    // first.
    template <class Fn>
    void for_each_with_prev(Fn&& fn) const {
        for (const auto& [p, q] : parts)
            for (std::int64_t r = p; r < q; ++r)
                fn(r, row(r), r > p ? row(r - 1) : std::int64_t{-1});
    }
};

dstd::Result<void> numeric(const ColumnReader& v, dstd::StringView what) {
    if (v.is_bytes())
        return invalid_argument<"window: {} over a non-numeric column">(what);
    return {};
}

dstd::Result<ColumnReader> view_of(const Series& column,
                                   dstd::StringView what) {
    if (!ColumnReader::supports(column.type()))
        return invalid_argument<"window: {} over an unsupported column type">(
            what);
    return ColumnReader(column);
}

// The view of a column that must hold numbers.
dstd::Result<ColumnReader> numeric_view(const Series& column,
                                        dstd::StringView what) {
    DFTRACER_UTILS_TRY(ColumnReader v, view_of(column, what));
    DFTRACER_UTILS_TRY_VOID(numeric(v, what));
    return v;
}

dstd::Result<const Series*> value_column(const DataFrame& df,
                                         const WindowColumn& w) {
    if (!w.value())
        return invalid_argument<"window: '{}' needs a value column">(w.out);
    const dstd::Result<std::size_t> at =
        ops::column_named(df, *w.value(), "window");
    if (!at) return at.error();
    return &df.columns[*at];
}

dstd::Result<const Series*> named_column(const DataFrame& df,
                                         const dstd::String* name,
                                         const WindowColumn& w,
                                         dstd::StringView role) {
    if (!name)
        return invalid_argument<"window: '{}' needs a {} column">(w.out, role);
    const dstd::Result<std::size_t> at = ops::column_named(df, *name, "window");
    if (!at) return at.error();
    return &df.columns[*at];
}

// The extreme (min when `smallest`) present row of a running or frame scan.
bool better(const ColumnReader& v, std::int64_t candidate, std::int64_t current,
            bool smallest) {
    const int c = v.compare(candidate, current);
    return smallest ? c < 0 : c > 0;
}

dstd::Result<Series> ranking(const Layout& lay, WindowFunc func) {
    if (func == WindowFunc::PercentRank || func == WindowFunc::CumeDist) {
        DFTRACER_UTILS_TRY(auto out, MarkedColumn<double>::try_make(lay.n, 0));
        for (const auto& [p, q] : lay.parts) {
            const std::int64_t sz = q - p;
            std::int64_t rank = 0;
            std::int64_t peer_end = 0;
            for (std::int64_t r = p; r < q; ++r) {
                const std::int64_t local = r - p;
                if (func == WindowFunc::PercentRank) {
                    if (local == 0 || !lay.tie(r, r - 1)) rank = local + 1;
                    out.set(r, sz > 1 ? static_cast<double>(rank - 1) /
                                            static_cast<double>(sz - 1)
                                      : 0.0);
                } else {
                    if (local >= peer_end) {
                        std::int64_t e = r + 1;
                        while (e < q && lay.tie(r, e)) ++e;
                        peer_end = e - p;
                    }
                    out.set(r, static_cast<double>(peer_end) /
                                   static_cast<double>(sz));
                }
            }
        }
        return std::move(out).finish(TypeId::Float64);
    }
    DFTRACER_UTILS_TRY(auto out,
                       MarkedColumn<std::int64_t>::try_make(lay.n, 0));
    for (const auto& [p, q] : lay.parts) {
        std::int64_t rank = 0;
        for (std::int64_t r = p; r < q; ++r) {
            const std::int64_t local = r - p;
            switch (func) {
                case WindowFunc::Rank:
                    if (local == 0 || !lay.tie(r, r - 1)) rank = local + 1;
                    out.set(r, rank);
                    break;
                case WindowFunc::DenseRank:
                    if (local == 0)
                        rank = 1;
                    else if (!lay.tie(r, r - 1))
                        ++rank;
                    out.set(r, rank);
                    break;
                default:  // RowNumber, RunningCount
                    out.set(r, local + 1);
                    break;
            }
        }
    }
    return std::move(out).finish(TypeId::Int64);
}

dstd::Result<Series> ntile(const Layout& lay, std::int64_t buckets) {
    DFTRACER_UTILS_TRY(auto out,
                       MarkedColumn<std::int64_t>::try_make(lay.n, 0));
    for (const auto& [p, q] : lay.parts) {
        const std::int64_t sz = q - p;
        for (std::int64_t r = p; r < q; ++r) {
            if (buckets <= 0) continue;
            const std::int64_t local = r - p;
            const std::int64_t base = sz / buckets;
            const std::int64_t rem = sz % buckets;
            const std::int64_t big = rem * (base + 1);
            out.set(r, local < big ? local / (base + 1) + 1
                                   : rem + (local - big) / base + 1);
        }
    }
    return std::move(out).finish(TypeId::Int64);
}

// Lag, Lead, FirstValue, LastValue, NthValue and FillForward: the value of
// another row of the partition, so the output is a gather of the column.
dstd::Result<Series> positional(const Layout& lay, const Series& column,
                                const WindowColumn& w) {
    RowVector source;
    DFTRACER_UTILS_TRY_VOID(
        source.try_assign(static_cast<std::size_t>(lay.n), -1));
    std::int64_t longest = 0;
    for (const auto& [p, q] : lay.parts) longest = std::max(longest, q - p);
    Scratch<std::int64_t> ring;
    if (w.func == WindowFunc::Lag && w.params.offset >= 0 &&
        w.params.offset < longest) {
        DFTRACER_UTILS_TRY(ring,
                           Scratch<std::int64_t>::try_make(
                               static_cast<std::size_t>(w.params.offset)));
    }
    for (const auto& [p, q] : lay.parts) {
        steps::FillForward<std::int64_t> fill;
        steps::Lag<std::int64_t> lag{ring.data()};
        for (std::int64_t r = p; r < q; ++r) {
            const std::int64_t local = r - p;
            std::int64_t from = -1;
            switch (w.func) {
                case WindowFunc::Lag:
                case WindowFunc::Lead: {
                    const std::int64_t offset = w.params.offset;
                    if (w.func == WindowFunc::Lag && offset >= 0) {
                        // A lag past the partition has no row to read; the
                        // ring would only hold rows that never come back.
                        std::int64_t back = -1;
                        if (offset < q - p &&
                            lag.step(offset, lay.row(r), back))
                            from = back;
                        break;
                    }
                    const std::int64_t at = steps::offset_position(
                        local, q - p,
                        w.func == WindowFunc::Lag ? -offset : offset);
                    if (at >= 0) from = lay.row(p + at);
                    break;
                }
                case WindowFunc::FirstValue:
                    from = lay.row(p);
                    break;
                case WindowFunc::LastValue:
                    from = lay.row(q - 1);
                    break;
                case WindowFunc::NthValue: {
                    const std::int64_t k = w.params.offset;
                    if (k >= 1 && k <= q - p) from = lay.row(p + k - 1);
                    break;
                }
                default: {  // FillForward
                    const std::int64_t g = lay.row(r);
                    fill.step(!cell_is_null(column.handle(), g), g, from);
                    break;
                }
            }
            source[static_cast<std::size_t>(r)] = from;
        }
    }
    return try_take(*column.handle(), source);
}

// One pass per partition with a fresh `Step`: `feed(step, g)` takes the value
// of each non-null source row `g`, and what the step has so far is written for
// every row; it is null before the first value.
template <class Step, class T, class Feed>
void running_pass(const Layout& lay, const ColumnReader& v,
                  MarkedColumn<T>& out, Feed&& feed) {
    for (const auto& [p, q] : lay.parts) {
        Step step;
        std::int64_t r = p;
        while (r < q && v.is_null(lay.row(r))) ++r;
        for (; r < q; ++r) {
            const std::int64_t g = lay.row(r);
            if (!v.is_null(g)) feed(step, g);
            if (steps::has_value_of(step)) [[likely]]
                out.set(r, static_cast<T>(steps::value_of(step)));
        }
    }
}

// A float running pass writes the column's own width. A Float32 column steps
// in float32 (Step32), as pandas groupby does, so a row after an overflow
// stays infinite.
template <class Step64, class Step32, class Feed>
dstd::Result<Series> float_running(const Layout& lay, const Series& column,
                                   const ColumnReader& v, Feed&& feed) {
    if (column.type() == TypeId::Float32) {
        DFTRACER_UTILS_TRY(auto out, MarkedColumn<float>::try_make(lay.n, 0));
        running_pass<Step32>(lay, v, out, feed);
        return std::move(out).finish(TypeId::Float32);
    }
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<double>::try_make(lay.n, 0));
    running_pass<Step64>(lay, v, out, feed);
    return std::move(out).finish(TypeId::Float64);
}

// The rows of the layout differenced into a column of `T`: the difference of
// two 64-bit cells is exact in 128 bits and rounded once here. An Int64 one
// (a temporal column's ticks) sets `overflowed` where it leaves Int64.
template <class T>
dstd::Result<Series> delta_column(const Layout& lay, const ColumnReader& v,
                                  TypeId out, bool& overflowed) {
    DFTRACER_UTILS_TRY(auto res, MarkedColumn<T>::try_make(lay.n, 0));
    const auto put = [&](std::int64_t r, steps::Wide d) {
        if constexpr (std::is_same_v<T, std::int64_t>)
            overflowed |= !steps::fits_int64(d);
        res.set(r, dstd::int128_cast<T>(d));
    };
    const bool floating = v.kind() == Kind::Float;
    const bool uns = v.kind() == Kind::Unsigned;
    lay.for_each_with_prev(
        [&](std::int64_t r, std::int64_t g, std::int64_t prev) {
            if (prev < 0 || v.is_null(g) || v.is_null(prev)) return;
            if (floating)
                res.set(r, static_cast<T>(steps::delta_f64(
                               v.get_double(g), v.get_double(prev))));
            else if (uns)
                put(r, steps::delta_exact(v.get_uint(g), v.get_uint(prev)));
            else
                put(r, steps::delta_exact(v.get_int(g), v.get_int(prev)));
        });
    return std::move(res).finish(out);
}

// The running sum or product of a column of numbers: a float keeps its width,
// an unsigned integer gives Uint64 and a signed one `signed_type`.
// `add(step, value)` takes one value in.
template <class F64, class F32, class U64, class I64, class Add>
dstd::Result<Series> running_total(const Layout& lay, const Series& column,
                                   const ColumnReader& v, TypeId signed_type,
                                   Add add) {
    DFTRACER_UTILS_TRY_VOID(numeric(v, "running aggregate"));
    if (v.kind() == Kind::Float)
        return float_running<F64, F32>(
            lay, column, v,
            [&](auto& s, std::int64_t g) { add(s, v.get_double(g)); });
    if (v.kind() == Kind::Unsigned) {
        DFTRACER_UTILS_TRY(auto out,
                           MarkedColumn<std::uint64_t>::try_make(lay.n, 0));
        running_pass<U64>(lay, v, out, [&](U64& s, std::int64_t g) {
            add(s, v.get_uint(g));
        });
        return std::move(out).finish(TypeId::Uint64);
    }
    DFTRACER_UTILS_TRY(auto out,
                       MarkedColumn<std::int64_t>::try_make(lay.n, 0));
    running_pass<I64>(lay, v, out,
                      [&](I64& s, std::int64_t g) { add(s, v.get_int(g)); });
    return std::move(out).finish(signed_type);
}

dstd::Result<Series> running(const Layout& lay, const Series& column,
                             const WindowColumn& w) {
    const dstd::Result<ColumnReader> view =
        view_of(column, "running aggregate");
    if (!view) return view.error();
    const ColumnReader& v = *view;
    switch (w.func) {
        case WindowFunc::RunningSum: {
            // A Duration sums its ticks and stays a Duration of its unit.
            const bool is_duration = column.type() == TypeId::Duration;
            DFTRACER_UTILS_TRY(
                Series sum, (running_total<steps::SumF64, steps::SumF32,
                                           steps::SumU64, steps::SumI64>(
                                lay, column, v,
                                is_duration ? TypeId::Duration : TypeId::Int64,
                                [](auto& s, auto x) { s.add(x); })));
            if (is_duration)
                sum.handle()->set_time_unit(column.handle()->time_unit());
            return sum;
        }
        case WindowFunc::RunningProd:
            return running_total<steps::Prod, steps::ProdF32, steps::ProdU64,
                                 steps::ProdI64>(
                lay, column, v, TypeId::Int64,
                [](auto& s, auto x) { s.mul(x); });
        default: {  // RunningMin, RunningMax
            RowVector source;
            DFTRACER_UTILS_TRY_VOID(
                source.try_assign(static_cast<std::size_t>(lay.n), -1));
            const bool smallest = w.func == WindowFunc::RunningMin;
            // The kind of the column is chosen once; each row is then one call.
            const auto scan = [&](auto&& offer) {
                for (const auto& [p, q] : lay.parts) {
                    steps::Extreme ext;
                    std::int64_t best = -1;
                    for (std::int64_t r = p; r < q; ++r) {
                        const std::int64_t g = lay.row(r);
                        if (!v.is_null(g) && offer(ext, g, best)) best = g;
                        source[static_cast<std::size_t>(r)] = best;
                    }
                }
            };
            switch (v.kind()) {
                case Kind::Signed:
                    scan([&](steps::Extreme& e, std::int64_t g, std::int64_t) {
                        return e.offer_i(v.get_int(g), smallest);
                    });
                    break;
                case Kind::Unsigned:
                    scan([&](steps::Extreme& e, std::int64_t g, std::int64_t) {
                        return e.offer_u(v.get_uint(g), smallest);
                    });
                    break;
                case Kind::Float:
                    scan([&](steps::Extreme& e, std::int64_t g, std::int64_t) {
                        return e.offer_f(v.get_double(g), smallest);
                    });
                    break;
                default:
                    scan([&](steps::Extreme&, std::int64_t g,
                             std::int64_t best) {
                        return best < 0 || better(v, g, best, smallest);
                    });
                    break;
            }
            return try_take(*column.handle(), source);
        }
    }
}

dstd::Result<Series> delta(const Layout& lay, const Series& column) {
    DFTRACER_UTILS_TRY(const ColumnReader v,
                       numeric_view(column, "DELTA/RATE"));
    // A difference is the column's difference type: Float32 for int8 and int16,
    // Float64 for every other integer, a float its own width and a temporal
    // column's ticks as Int64. A number is exact in 128 bits and rounded once
    // by the output width; ticks past Int64 are an error.
    const TypeId out = diff_type(column.type());
    bool overflowed = false;
    if (out == TypeId::Float32)
        return delta_column<float>(lay, v, out, overflowed);
    if (out == TypeId::Float64)
        return delta_column<double>(lay, v, out, overflowed);
    DFTRACER_UTILS_TRY(Series ticks,
                       delta_column<std::int64_t>(lay, v, out, overflowed));
    if (overflowed) return invalid_argument<"window: DELTA overflows int64">();
    return ticks;
}

dstd::Result<ColumnReader> time_reader(const Series& time) {
    dstd::Result<ColumnReader> view = view_of(time, "RATE/SESSIONIZE");
    if (view && view->is_bytes())
        return invalid_argument<
            "window: RATE/SESSIONIZE over a non-numeric time column">();
    return view;
}

dstd::Result<Series> rate(const Layout& lay, const Series& column,
                          const Series& time, bool counter) {
    DFTRACER_UTILS_TRY(const ColumnReader v,
                       numeric_view(column, "DELTA/RATE"));
    const dstd::Result<ColumnReader> time_view = time_reader(time);
    if (!time_view) return time_view.error();
    const ColumnReader& t = *time_view;
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<double>::try_make(lay.n, 0));
    lay.for_each_with_prev(
        [&](std::int64_t r, std::int64_t g, std::int64_t prev) {
            if (prev < 0 || v.is_null(g) || v.is_null(prev) || t.is_null(g) ||
                t.is_null(prev))
                return;
            const double dt = t.get_double(g) - t.get_double(prev);
            if (dt == 0.0) return;
            const double cur = v.get_double(g);
            const double pv = v.get_double(prev);
            const double dv = (counter && cur < pv) ? cur : cur - pv;
            out.set(r, dv / dt);
        });
    return std::move(out).finish(TypeId::Float64);
}

dstd::Result<Series> sessionize(const Layout& lay, const Series& time,
                                const Series* end_column, double gap,
                                double span) {
    if (!(gap >= 0.0) || !(span >= 0.0))
        return invalid_argument<
            "window: SESSIONIZE gap and span must not be negative">();
    const dstd::Result<ColumnReader> time_view = time_reader(time);
    if (!time_view) return time_view.error();
    const ColumnReader& t = *time_view;
    dstd::Optional<ColumnReader> e;
    if (end_column != nullptr) {
        dstd::Result<ColumnReader> end_view =
            view_of(*end_column, "SESSIONIZE");
        if (!end_view) return end_view.error();
        e.emplace(std::move(*end_view));
        if (e->is_bytes())
            return invalid_argument<
                "window: SESSIONIZE over a non-numeric end column">();
    }
    DFTRACER_UTILS_TRY(auto out,
                       MarkedColumn<std::int64_t>::try_make(lay.n, 0));
    for (const auto& [p, q] : lay.parts) {
        std::int64_t id = 0;
        double first = 0.0;
        double session_end = 0.0;
        for (std::int64_t r = p; r < q; ++r) {
            const std::int64_t g = lay.row(r);
            if (t.is_null(g)) continue;
            const double at = t.get_double(g);
            double end = at;
            if (e && !e->is_null(g)) end = std::max(at, e->get_double(g));
            if (id == 0 || at - session_end > gap ||
                (span > 0.0 && at - first > span)) {
                ++id;
                first = at;
                session_end = end;
            } else {
                session_end = std::max(session_end, end);
            }
            out.set(r, id);
        }
    }
    return std::move(out).finish(TypeId::Int64);
}

struct FrameCtx {
    const Layout& lay;
    const WindowParams::Frame& f;
    bool range;
};

dstd::Result<FrameCtx> frame_context(const Layout& lay, const WindowColumn& w) {
    const WindowParams::Frame& f = w.params.frame;
    if ((f.preceding < 0 && f.preceding != WINDOW_UNBOUNDED) ||
        (f.following < 0 && f.following != WINDOW_UNBOUNDED) || f.min_count < 0)
        return invalid_argument<
            "window: frame bounds and min_count must not be negative">();
    const bool range = f.mode == WindowFrameMode::Range;
    const dstd::Vector<ColumnReader>& order = *lay.order_keys;
    if (range && (order.size() != 1 || order[0].is_bytes()))
        return invalid_argument<
            "window: RANGE frame needs exactly one numeric order column">();
    return FrameCtx{lay, f, range};
}

// Visits each row of the partition [p, q) with its frame [lo, hi] (partition
// local positions), calling enter and leave for the positions that join and
// leave the frame first. The bounds are those of frame().
template <class Enter, class Leave, class Emit>
void walk_frame(const FrameCtx& c, std::int64_t p, std::int64_t q,
                Enter&& enter, Leave&& leave, Emit&& emit) {
    const Layout& lay = c.lay;
    const WindowParams::Frame& f = c.f;
    const dstd::Vector<ColumnReader>& order = *lay.order_keys;
    const std::int64_t sz = q - p;
    std::int64_t win_lo = 0, win_hi = -1, first_missing = -1;
    for (std::int64_t r = p; r < q; ++r) {
        const std::int64_t local = r - p;
        std::int64_t lo, hi;
        if (!c.range) {
            lo = f.preceding == WINDOW_UNBOUNDED
                     ? 0
                     : std::max<std::int64_t>(0, local - f.preceding);
            hi = f.following == WINDOW_UNBOUNDED
                     ? sz - 1
                     : std::min<std::int64_t>(sz - 1, local + f.following);
        } else if (order[0].is_missing(lay.row(r))) {
            if (first_missing < 0) {
                first_missing = r - p;
                while (first_missing > 0 &&
                       order[0].is_missing(lay.row(p + first_missing - 1)))
                    --first_missing;
            }
            lo = std::max(win_lo, first_missing);
            hi = sz - 1;
        } else {
            const double ov = order[0].get_double(lay.row(r));
            const double inf = std::numeric_limits<double>::infinity();
            const double lo_val = f.preceding == WINDOW_UNBOUNDED
                                      ? -inf
                                      : ov - static_cast<double>(f.preceding);
            const double hi_val = f.following == WINDOW_UNBOUNDED
                                      ? inf
                                      : ov + static_cast<double>(f.following);
            const auto od = [&](std::int64_t pos) {
                return order[0].get_double(lay.row(p + pos));
            };
            lo = win_lo;
            while (lo < sz && !order[0].is_missing(lay.row(p + lo)) &&
                   od(lo) < lo_val)
                ++lo;
            hi = std::max(win_hi, local);
            while (hi + 1 < sz && !order[0].is_missing(lay.row(p + hi + 1)) &&
                   od(hi + 1) <= hi_val)
                ++hi;
        }
        for (std::int64_t pos = win_hi + 1; pos <= hi; ++pos) enter(pos);
        for (std::int64_t pos = win_lo; pos < lo; ++pos) leave(pos);
        win_lo = lo;
        win_hi = hi;
        emit(r, lo, hi);
    }
}

// The rows of a numeric result as Float64, Uint64 or Int64. Only the column of
// that type has them; a row that is not set is null.
struct NumberRows {
    TypeId type = TypeId::Int64;
    MarkedColumn<double> doubles;
    MarkedColumn<std::uint64_t> uints;
    MarkedColumn<std::int64_t> ints;

    dstd::Result<void> make(std::int64_t n, bool is_double, bool is_unsigned) {
        if (is_double) {
            type = TypeId::Float64;
            DFTRACER_UTILS_TRY(doubles, MarkedColumn<double>::try_make(n, 0));
        } else if (is_unsigned) {
            type = TypeId::Uint64;
            DFTRACER_UTILS_TRY(uints,
                               MarkedColumn<std::uint64_t>::try_make(n, 0));
        } else {
            DFTRACER_UTILS_TRY(ints,
                               MarkedColumn<std::int64_t>::try_make(n, 0));
        }
        return {};
    }
    Series finish() && {
        if (type == TypeId::Float64) return std::move(doubles).finish(type);
        if (type == TypeId::Uint64) return std::move(uints).finish(type);
        return std::move(ints).finish(type);
    }
};

dstd::Result<Series> frame(const Layout& lay, const Series& column,
                           const WindowColumn& w) {
    const dstd::Result<FrameCtx> ctx = frame_context(lay, w);
    if (!ctx) return ctx.error();
    const WindowParams::Frame& f = ctx->f;

    const bool counting = w.func == WindowFunc::FrameCount;
    dstd::Optional<ColumnReader> vv;
    if (!counting) {
        dstd::Result<ColumnReader> value_view =
            view_of(column, "frame aggregate");
        if (!value_view) return value_view.error();
        vv.emplace(std::move(*value_view));
        if ((w.func == WindowFunc::FrameSum ||
             w.func == WindowFunc::FrameMean) &&
            vv->is_bytes())
            return invalid_argument<
                "window: FRAME_SUM/FRAME_MEAN over a non-numeric column">();
    }
    const bool min_max =
        w.func == WindowFunc::FrameMin || w.func == WindowFunc::FrameMax;
    const bool smallest = w.func == WindowFunc::FrameMin;
    const bool floating = !counting && vv->kind() == Kind::Float;
    const bool sum_double = w.func == WindowFunc::FrameSum && floating;
    const bool fold =
        sum_double || (w.func == WindowFunc::FrameMean && floating);
    const auto present = [&](std::int64_t g) {
        return counting ? !column.is_null(g) : !vv->is_null(g);
    };

    const bool as_double = w.func == WindowFunc::FrameMean || sum_double;
    const bool unsigned_sum =
        w.func == WindowFunc::FrameSum && vv->kind() == Kind::Unsigned;
    // The one of these that the function fills has the rows.
    RowVector source;
    NumberRows numbers;
    if (min_max) {
        DFTRACER_UTILS_TRY_VOID(
            source.try_assign(static_cast<std::size_t>(lay.n), -1));
    } else {
        DFTRACER_UTILS_TRY_VOID(numbers.make(lay.n, as_double, unsigned_sum));
    }
    steps::FrameFold<steps::FrameSum> sum_d(f.preceding == WINDOW_UNBOUNDED);

    steps::SlidingExtreme dq;
    TaskRefusals refused;
    for (const auto& [p, q] : lay.parts) {
        std::int64_t count = 0;
        steps::FrameSumInt sum_i;
        sum_d.clear();
        dq.clear();
        const auto position_row = [&](std::int64_t pos) {
            return lay.row(p + pos);
        };
        const auto enter = [&](std::int64_t pos) {
            const std::int64_t g = position_row(pos);
            if (!present(g)) return;
            ++count;
            if (counting) return;
            if (min_max) {
                dq.enter(pos, refused, [&](std::int64_t back) {
                    return !steps::beats(*vv, position_row(back), *vv, g,
                                         smallest);
                });
            } else if (fold) {
                return;
            } else if (vv->kind() == Kind::Unsigned) {
                sum_i.enter_u(vv->get_uint(g));
            } else {
                sum_i.enter_i(vv->get_int(g));
            }
        };
        const auto leave = [&](std::int64_t pos) {
            const std::int64_t g = position_row(pos);
            if (!present(g)) return;
            --count;
            if (counting || min_max || fold) return;
            if (vv->kind() == Kind::Unsigned)
                sum_i.leave_u(vv->get_uint(g));
            else
                sum_i.leave_i(vv->get_int(g));
        };
        const auto read = [&](auto& s, std::int64_t pos) {
            const std::int64_t g = position_row(pos);
            if (!vv->is_null(g)) s.add(vv->get_double(g));
        };
        walk_frame(*ctx, p, q, enter, leave,
                   [&](std::int64_t r, std::int64_t lo, std::int64_t hi) {
                       dq.drop_before(lo);
                       steps::FrameSum sum;
                       if (fold) sum = sum_d.move(lo, hi, refused, read);

                       if (counting) {
                           numbers.ints.set(r, count);
                       } else if (min_max) {
                           if (dq.empty() || count < f.min_count)
                               source[static_cast<std::size_t>(r)] = -1;
                           else
                               source[static_cast<std::size_t>(r)] =
                                   position_row(dq.best());
                       } else if (count == 0 || count < f.min_count) {
                           return;
                       } else if (w.func == WindowFunc::FrameMean) {
                           numbers.doubles.set(
                               r, floating
                                      ? sum.mean(count)
                                      : rounded_mean(
                                            sum_i.sum,
                                            static_cast<std::uint64_t>(count)));
                       } else if (sum_double) {
                           numbers.doubles.set(r, sum.total());
                       } else if (unsigned_sum) {
                           if (sum_i.fits_u64())
                               numbers.uints.set(r, sum_i.u64());
                       } else {
                           if (sum_i.fits_i64())
                               numbers.ints.set(r, sum_i.i64());
                       }
                   });
    }
    DFTRACER_UTILS_TRY_VOID(refused.result());
    if (min_max) return try_take(*column.handle(), source);
    return std::move(numbers).finish();
}

constexpr std::int64_t WINDOW_COLLECT_MAX_ELEMENTS = std::int64_t{1} << 27;

// Dense ranks of a partition's present values: equal values share a rank.
struct Ranks {
    IdVector of;
    IdVector scratch;
    dstd::RawBuffer<double> value;
    std::int32_t count = 0;

    dstd::Result<void> build(const Layout& lay, const ColumnReader& v,
                             std::int64_t p, std::int64_t q, bool keep_values) {
        const std::int64_t sz = q - p;
        DFTRACER_UTILS_TRY_VOID(
            of.try_assign(static_cast<std::size_t>(sz), -1));
        DFTRACER_UTILS_TRY_VOID(
            scratch.try_reserve(static_cast<std::size_t>(sz)));
        scratch.clear();
        value.clear();
        count = 0;
        for (std::int64_t i = 0; i < sz; ++i)
            if (!v.is_null(lay.row(p + i)))
                scratch.push_back(static_cast<std::int32_t>(i));
        if (keep_values)
            DFTRACER_UTILS_TRY_VOID(value.try_reserve(scratch.size()));
        std::sort(scratch.begin(), scratch.end(),
                  [&](std::int32_t a, std::int32_t b) {
                      return v.compare(lay.row(p + a), lay.row(p + b)) < 0;
                  });
        for (std::size_t i = 0; i < scratch.size(); ++i) {
            const std::int64_t g = lay.row(p + scratch[i]);
            if (i == 0 || v.compare(lay.row(p + scratch[i - 1]), g) != 0) {
                ++count;
                if (keep_values) value.push_back(v.get_double(g));
            }
            of[static_cast<std::size_t>(scratch[i])] = count - 1;
        }
        return {};
    }

    // Zeros of both signs are one value, and so are all NaN. The sort leaves
    // any of their rows first, so take the bits of the first row in order.
    void first_row_bits(const Layout& lay, const ColumnReader& v,
                        std::int64_t p) {
        if (v.kind() != Kind::Float || value.empty()) return;
        const auto zero = std::lower_bound(
            value.begin(), value.end(), 0.0,
            [](double a, double b) { return compare_doubles(a, b) < 0; });
        if (zero != value.end() && *zero == 0.0)
            *zero = first_of(lay, v, p, zero - value.begin());
        double& last = value[value.size() - 1];
        if (std::isnan(last)) last = first_of(lay, v, p, count - 1);
    }

    // The value of the first row of rank `k`.
    double first_of(const Layout& lay, const ColumnReader& v, std::int64_t p,
                    std::int64_t k) const {
        const auto rank = [&](std::int32_t at) {
            return of[static_cast<std::size_t>(at)];
        };
        // `scratch` holds the rows by rank.
        auto at = std::lower_bound(
            scratch.begin(), scratch.end(), k,
            [&](std::int32_t row, std::int64_t r) { return rank(row) < r; });
        // Looks from the first row on too, and stops where either ends.
        std::int32_t first = *at;
        for (std::int32_t row = 0; at != scratch.end() && rank(*at) == k;
             ++at, ++row) {
            if (rank(row) == k) {
                first = row;
                break;
            }
            first = std::min(first, *at);
        }
        return v.get_double(lay.row(p + first));
    }
};

struct Fenwick {
    IdVector tree;
    std::int32_t n = 0;

    dstd::Result<void> reset(std::int32_t size) {
        n = size;
        return tree.try_assign(static_cast<std::size_t>(size) + 1, 0);
    }
    void add(std::int32_t at, std::int32_t delta) {
        for (std::int32_t i = at + 1; i <= n; i += i & -i)
            tree[static_cast<std::size_t>(i)] += delta;
    }
    // The 0-based rank holding the k-th (1-based) counted element.
    std::int32_t kth(std::int32_t k) const {
        std::int32_t pos = 0;
        std::int32_t pw = 1;
        while ((pw << 1) <= n) pw <<= 1;
        for (; pw > 0; pw >>= 1) {
            const std::int32_t next = pos + pw;
            if (next <= n && tree[static_cast<std::size_t>(next)] < k) {
                pos = next;
                k -= tree[static_cast<std::size_t>(next)];
            }
        }
        return pos;
    }
};

dstd::Result<Series> frame_variance(const FrameCtx& c, const Series& column,
                                    bool root, std::int64_t min_count) {
    DFTRACER_UTILS_TRY(const ColumnReader v,
                       numeric_view(column, "FRAME_VAR/FRAME_STD"));
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<double>::try_make(c.lay.n, 0));
    steps::FrameFold<steps::Spread> fold(c.f.preceding == WINDOW_UNBOUNDED);
    TaskRefusals refused;
    for (const auto& [p, q] : c.lay.parts) {
        fold.clear();
        walk_frame(
            c, p, q, [](std::int64_t) {}, [](std::int64_t) {},
            [&](std::int64_t r, std::int64_t lo, std::int64_t hi) {
                const steps::Spread s = fold.move(
                    lo, hi, refused, [&](steps::Spread& to, std::int64_t pos) {
                        const std::int64_t g = c.lay.row(p + pos);
                        if (!v.is_null(g)) to.add(v.get_double(g));
                    });
                if (s.n < 2 || s.n < min_count) return;
                out.set(r, root ? std::sqrt(s.variance()) : s.variance());
            });
    }
    DFTRACER_UTILS_TRY_VOID(refused.result());
    return std::move(out).finish(TypeId::Float64);
}

dstd::Result<Series> frame_quantile(const FrameCtx& c, const Series& column,
                                    double level, std::int64_t min_count) {
    if (!(level >= 0.0 && level <= 1.0))
        return invalid_argument<
            "window: FRAME_QUANTILE level must be in [0, 1]">();
    DFTRACER_UTILS_TRY(const ColumnReader v,
                       numeric_view(column, "FRAME_QUANTILE"));
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<double>::try_make(c.lay.n, 0));
    Ranks ranks;
    Fenwick fen;
    for (const auto& [p, q] : c.lay.parts) {
        DFTRACER_UTILS_TRY_VOID(ranks.build(c.lay, v, p, q, true));
        ranks.first_row_bits(c.lay, v, p);
        DFTRACER_UTILS_TRY_VOID(fen.reset(ranks.count));
        std::int32_t n = 0;
        const auto at = [&](std::int32_t k) {
            return ranks.value[static_cast<std::size_t>(fen.kth(k))];
        };
        walk_frame(
            c, p, q,
            [&](std::int64_t pos) {
                const std::int32_t k = ranks.of[static_cast<std::size_t>(pos)];
                if (k < 0) return;
                ++n;
                fen.add(k, 1);
            },
            [&](std::int64_t pos) {
                const std::int32_t k = ranks.of[static_cast<std::size_t>(pos)];
                if (k < 0) return;
                --n;
                fen.add(k, -1);
            },
            [&](std::int64_t r, std::int64_t, std::int64_t) {
                if (n == 0 || n < min_count) return;
                if (level <= 0.0) {
                    out.set(r, at(1));
                } else if (level >= 1.0) {
                    out.set(r, at(n));
                } else {
                    const double pos = level * static_cast<double>(n - 1);
                    const std::int32_t lo = static_cast<std::int32_t>(pos);
                    const double frac = pos - static_cast<double>(lo);
                    out.set(r, lo + 1 >= n ? at(lo + 1)
                                           : quantile_lerp(at(lo + 1),
                                                           at(lo + 2), frac));
                }
            });
    }
    return std::move(out).finish(TypeId::Float64);
}

dstd::Result<Series> frame_count_distinct(const FrameCtx& c,
                                          const Series& column) {
    const dstd::Result<ColumnReader> view =
        view_of(column, "FRAME_COUNT_DISTINCT");
    if (!view) return view.error();
    const ColumnReader& v = *view;
    DFTRACER_UTILS_TRY(auto out,
                       MarkedColumn<std::int64_t>::try_make(c.lay.n, 0));
    Ranks ranks;
    IdVector freq;
    for (const auto& [p, q] : c.lay.parts) {
        DFTRACER_UTILS_TRY_VOID(ranks.build(c.lay, v, p, q, false));
        DFTRACER_UTILS_TRY_VOID(
            freq.try_assign(static_cast<std::size_t>(ranks.count), 0));
        std::int64_t distinct = 0;
        walk_frame(
            c, p, q,
            [&](std::int64_t pos) {
                const std::int32_t k = ranks.of[static_cast<std::size_t>(pos)];
                if (k >= 0 && freq[static_cast<std::size_t>(k)]++ == 0)
                    ++distinct;
            },
            [&](std::int64_t pos) {
                const std::int32_t k = ranks.of[static_cast<std::size_t>(pos)];
                if (k >= 0 && --freq[static_cast<std::size_t>(k)] == 0)
                    --distinct;
            },
            [&](std::int64_t r, std::int64_t, std::int64_t) {
                out.set(r, distinct);
            });
    }
    return std::move(out).finish(TypeId::Int64);
}

dstd::Result<Series> frame_arg(const FrameCtx& c, const Series& column,
                               const Series& by, bool smallest,
                               std::int64_t min_count) {
    const dstd::Result<ColumnReader> by_view =
        view_of(by, "FRAME_ARG_MAX/FRAME_ARG_MIN");
    if (!by_view) return by_view.error();
    const ColumnReader& b = *by_view;
    RowVector source;
    DFTRACER_UTILS_TRY_VOID(
        source.try_assign(static_cast<std::size_t>(c.lay.n), -1));
    steps::SlidingExtreme dq;
    TaskRefusals refused;
    for (const auto& [p, q] : c.lay.parts) {
        dq.clear();
        std::int64_t n = 0;
        walk_frame(
            c, p, q,
            [&](std::int64_t pos) {
                const std::int64_t g = c.lay.row(p + pos);
                if (b.is_null(g)) return;
                ++n;
                dq.enter(pos, refused, [&](std::int64_t back) {
                    const int cmp = b.compare(g, c.lay.row(p + back));
                    return smallest ? cmp < 0 : cmp > 0;
                });
            },
            [&](std::int64_t pos) {
                if (!b.is_null(c.lay.row(p + pos))) --n;
            },
            [&](std::int64_t r, std::int64_t lo, std::int64_t) {
                dq.drop_before(lo);
                if (!dq.empty() && n >= min_count)
                    source[static_cast<std::size_t>(r)] =
                        c.lay.row(p + dq.best());
            });
    }
    DFTRACER_UTILS_TRY_VOID(refused.result());
    return try_take(*column.handle(), source);
}

dstd::Result<Series> frame_collect(const FrameCtx& c, const Series& column) {
    const std::size_t n = static_cast<std::size_t>(c.lay.n);
    RowVector lows, highs;
    DFTRACER_UTILS_TRY_VOID(lows.try_resize(n));
    DFTRACER_UTILS_TRY_VOID(highs.try_resize(n));
    std::int64_t total = 0;
    bool too_many = false;
    for (const auto& [p, q] : c.lay.parts) {
        std::int64_t count = 0;
        walk_frame(
            c, p, q,
            [&](std::int64_t pos) {
                if (!column.is_null(c.lay.row(p + pos))) ++count;
            },
            [&](std::int64_t pos) {
                if (!column.is_null(c.lay.row(p + pos))) --count;
            },
            [&](std::int64_t r, std::int64_t lo, std::int64_t hi) {
                total += count;
                if (total > WINDOW_COLLECT_MAX_ELEMENTS) too_many = true;
                lows[static_cast<std::size_t>(r)] = p + lo;
                highs[static_cast<std::size_t>(r)] = p + hi;
            });
    }
    if (too_many)
        return common::make_error<
            "window: FRAME_COLLECT frames hold more than 2^27 values in all">(
            common::ErrorCode::InvalidArgument);
    DFTRACER_UTILS_TRY(BufferView ends,
                       try_make_buffer((n + 1) * sizeof(std::int32_t)));
    auto* const offsets = reinterpret_cast<std::int32_t*>(writable(ends));
    offsets[0] = 0;
    RowVector source;
    DFTRACER_UTILS_TRY_VOID(
        source.try_reserve(static_cast<std::size_t>(total)));
    for (std::size_t r = 0; r < n; ++r) {
        for (std::int64_t pos = lows[r]; pos <= highs[r]; ++pos) {
            const std::int64_t g = c.lay.row(pos);
            if (!column.is_null(g)) source.push_back(g);
        }
        offsets[r + 1] = static_cast<std::int32_t>(source.size());
    }
    DFTRACER_UTILS_TRY(Series values, try_take(*column.handle(), source));
    return list_over(std::move(ends), std::move(values), c.lay.n);
}

dstd::Result<Series> frame_stats(const Layout& lay, const Series& column,
                                 const Series* by, const WindowColumn& w) {
    const dstd::Result<FrameCtx> ctx = frame_context(lay, w);
    if (!ctx) return ctx.error();
    const FrameCtx& c = *ctx;
    const std::int64_t min_count = w.params.frame.min_count;
    switch (w.func) {
        case WindowFunc::FrameVar:
        case WindowFunc::FrameStd:
            return frame_variance(c, column, w.func == WindowFunc::FrameStd,
                                  min_count);
        case WindowFunc::FrameQuantile:
            return frame_quantile(c, column, w.params.frame.q, min_count);
        case WindowFunc::FrameCountDistinct:
            return frame_count_distinct(c, column);
        case WindowFunc::FrameArgMax:
        case WindowFunc::FrameArgMin:
            return frame_arg(c, column, *by, w.func == WindowFunc::FrameArgMin,
                             min_count);
        default:
            return frame_collect(c, column);
    }
}

constexpr std::int64_t UDAF_FEED_CHUNK = std::int64_t{1} << 18;

// What the UDAF of a FrameUdaf spec reads: the bound UDAF, its argument columns
// in original row order and in sorted order, and whether each sorted position
// is fed to the UDAF.
struct UdafWindow {
    dstd::SharedPtr<const UdafBinding> binding;
    dstd::Vector<const Series*> original;
    dstd::Vector<Series> sorted;
    dstd::RawBuffer<std::uint8_t> present;
};

dstd::Result<UdafWindow> udaf_window(const Layout& lay, const DataFrame& df,
                                     const WindowColumn& w) {
    UdafWindow u;
    if (!w.udaf())
        return invalid_argument<"window: '{}' needs an aggregate name">(w.out);
    dstd::SharedPtr<const UdafRecord> record = find_udaf(*w.udaf());
    if (!record) return not_found<"window: unknown aggregate '{}'">(*w.udaf());
    dstd::Vector<DataType> types;
    for (std::size_t k = 0; k < w.udaf_arg_count(); ++k) {
        const dstd::Result<std::size_t> at =
            ops::column_named(df, w.udaf_arg(k), "window");
        if (!at) return at.error();
        u.original.push_back(&df.columns[*at]);
        types.push_back(scalar(df.columns[*at].type()));
    }
    dstd::Result<UdafBinding> bound =
        bind_udaf(std::move(record),
                  dstd::Span<const DataType>(types.data(), types.size()), {});
    if (!bound) return dstd::Unexpected(std::move(bound.error()));
    u.binding = dstd::make_shared<const UdafBinding>(std::move(*bound));
    const bool null_aware = u.binding->udaf().is_null_aware();
    DFTRACER_UTILS_TRY_VOID(
        u.present.try_assign(static_cast<std::size_t>(lay.n), 1));
    for (const Series* col : u.original) {
        DFTRACER_UTILS_TRY(Series sorted, try_take(*col->handle(), lay.idx));
        u.sorted.push_back(std::move(sorted));
        if (null_aware || col->null_count() == 0) continue;
        for (std::int64_t r = 0; r < lay.n; ++r)
            if (col->is_null(lay.row(r)))
                u.present[static_cast<std::size_t>(r)] = 0;
    }
    return u;
}

// The frame of every row as [lo, hi] in sorted positions; hi < lo is an empty
// frame. Both bounds never decrease inside a partition.
struct UdafFrames {
    RowVector lo;
    RowVector hi;
};

dstd::Result<UdafFrames> udaf_frames(const FrameCtx& c) {
    const std::size_t n = static_cast<std::size_t>(c.lay.n);
    UdafFrames b;
    DFTRACER_UTILS_TRY_VOID(b.lo.try_resize(n));
    DFTRACER_UTILS_TRY_VOID(b.hi.try_resize(n));
    for (const auto& [p, q] : c.lay.parts)
        walk_frame(
            c, p, q, [](std::int64_t) {}, [](std::int64_t) {},
            [&](std::int64_t r, std::int64_t lo, std::int64_t hi) {
                b.lo[static_cast<std::size_t>(r)] = p + lo;
                b.hi[static_cast<std::size_t>(r)] = p + hi;
            });
    return b;
}

// Present rows of every prefix of the sorted rows.
dstd::Result<RowVector> present_prefix(const UdafWindow& u) {
    RowVector prefix;
    DFTRACER_UTILS_TRY_VOID(prefix.try_resize(u.present.size() + 1));
    prefix[0] = 0;
    for (std::size_t r = 0; r < u.present.size(); ++r)
        prefix[r + 1] = prefix[r] + u.present[r];
    return prefix;
}

std::int64_t present_in(dstd::Span<const std::int64_t> prefix, std::int64_t lo,
                        std::int64_t hi) {
    return hi < lo ? 0
                   : prefix[static_cast<std::size_t>(hi + 1)] -
                         prefix[static_cast<std::size_t>(lo)];
}

// A slice of consecutive rows of one partition, slid through by one state. The
// first row's frame is fed whole, so a segment costs about one frame of rows
// on top of its own steps.
struct Segment {
    std::int64_t first;
    std::int64_t end;
};

constexpr std::int64_t SEGMENT_MIN_ROWS = 1024;

// Cuts each partition where the next frame is no longer than the rows since the
// last cut, so a running frame stays one segment while a short frame gives a
// segment per SEGMENT_MIN_ROWS rows or more.
dstd::Result<dstd::RawBuffer<Segment>> frame_segments(
    const Layout& lay, const UdafFrames& bounds) {
    dstd::RawBuffer<Segment> segments;
    for (const auto& [p, q] : lay.parts) {
        std::int64_t last = p;
        for (std::int64_t r = p + SEGMENT_MIN_ROWS; r < q; ++r) {
            if (r - last < SEGMENT_MIN_ROWS) continue;
            const std::size_t at = static_cast<std::size_t>(r);
            if (bounds.hi[at] - bounds.lo[at] + 1 > r - last) continue;
            DFTRACER_UTILS_TRY_VOID(segments.try_push_back({last, r}));
            last = r;
        }
        DFTRACER_UTILS_TRY_VOID(segments.try_push_back({last, q}));
    }
    return segments;
}

// The columns `args` of a UDAF at `rows`.
dstd::Result<dstd::Vector<Series>> rows_of(dstd::Span<const Series* const> args,
                                           const RowVector& rows) {
    dstd::Vector<Series> out;
    for (const Series* col : args) {
        DFTRACER_UTILS_TRY(Series part, try_take(*col->handle(), rows));
        out.push_back(std::move(part));
    }
    return out;
}

dstd::Vector<const Series*> pointers_to(dstd::Span<const Series> columns) {
    dstd::Vector<const Series*> out;
    for (const Series& col : columns) out.push_back(&col);
    return out;
}

// The bytes of a text result in the list of all of them.
struct TextAt {
    std::size_t first;
    std::size_t size;
};

// One state per segment. Every step moves each segment that has a row left by
// one row, so rows that join the frames are updated in and rows that leave
// them are retracted for all the segments in one call, and value reads each
// frame's result.
dstd::Result<Series> frame_udaf_slide(const FrameCtx& c, const UdafWindow& u,
                                      std::int64_t min_count) {
    const Layout& lay = c.lay;
    const TypeId id = u.binding->result_type().id;
    const bool text = id == TypeId::String;
    const bool floating = id == TypeId::Float32 || id == TypeId::Float64;
    const bool unsigned_int = id == TypeId::Uint8 || id == TypeId::Uint16 ||
                              id == TypeId::Uint32 || id == TypeId::Uint64;
    const std::size_t n = static_cast<std::size_t>(lay.n);
    DFTRACER_UTILS_TRY(const UdafFrames bounds, udaf_frames(c));
    DFTRACER_UTILS_TRY(const RowVector prefix, present_prefix(u));
    DFTRACER_UTILS_TRY(const dstd::RawBuffer<Segment> segments,
                       frame_segments(lay, bounds));
    UdafStates states(u.binding);
    dstd::Result<void> status =
        states.grow(static_cast<std::int64_t>(segments.size()));
    if (!status) return dstd::Unexpected(std::move(status.error()));

    // One of these has the rows. A row that is not set is null.
    NumberRows numbers;
    MarkedColumn<TextAt> texts;
    dstd::RawBuffer<char> text_bytes;
    if (text) {
        DFTRACER_UTILS_TRY(texts, MarkedColumn<TextAt>::try_make(lay.n, {}));
    } else {
        DFTRACER_UTILS_TRY_VOID(numbers.make(lay.n, floating, unsigned_int));
    }

    TaskRefusals refused;
    RowVector enter_gids, enter_rows, leave_gids, leave_rows;
    const dstd::Vector<const Series*> sorted = pointers_to(u.sorted);
    const auto feed = [&](RowVector& gids, RowVector& rows,
                          bool take_out) -> dstd::Result<void> {
        DFTRACER_UTILS_TRY_VOID(refused.result());
        if (gids.empty()) return {};
        DFTRACER_UTILS_TRY(const dstd::Vector<Series> batch,
                           rows_of(sorted, rows));
        const dstd::Vector<const Series*> args = pointers_to(batch);
        dstd::Result<void> fed =
            take_out ? states.retract(gids, args) : states.update(gids, args);
        gids.clear();
        rows.clear();
        return fed;
    };
    dstd::String bad_text;
    const auto store = [&](std::int64_t r, const dftu_scalar& sc) {
        const bool is_int =
            sc.kind == DFTU_SCALAR_TAG_I64 || sc.kind == DFTU_SCALAR_TAG_U64;
        if (text && sc.kind == DFTU_SCALAR_TAG_STR) {
            const std::size_t first = text_bytes.size();
            const std::size_t size = sc.len;
            if (!refused.granted(text_bytes.try_resize(first + size)))
                return true;
            std::copy_n(sc.value.s, size, text_bytes.data() + first);
            texts.set(r, {first, size});
        } else if (floating && (is_int || sc.kind == DFTU_SCALAR_TAG_F64)) {
            numbers.doubles.set(r, sc.kind == DFTU_SCALAR_TAG_F64 ? sc.value.d
                                   : sc.kind == DFTU_SCALAR_TAG_I64
                                       ? static_cast<double>(sc.value.i)
                                       : static_cast<double>(sc.value.u));
        } else if (!text && !floating && is_int) {
            const bool negative =
                sc.kind == DFTU_SCALAR_TAG_I64 && sc.value.i < 0;
            const bool too_big =
                sc.kind == DFTU_SCALAR_TAG_U64 &&
                sc.value.u > static_cast<std::uint64_t>(
                                 std::numeric_limits<std::int64_t>::max());
            if (unsigned_int ? negative : too_big) return false;
            if (unsigned_int)
                numbers.uints.set(r, sc.value.u);
            else
                numbers.ints.set(r, sc.value.i);
        } else {
            if (sc.kind == DFTU_SCALAR_TAG_ERR && sc.value.err &&
                sc.value.err->message)
                bad_text = sc.value.err->message;
            return false;
        }
        return true;
    };

    const auto put = [&](RowVector& gids, RowVector& rows, std::int64_t gid,
                         std::int64_t from, std::int64_t to) {
        for (std::int64_t pos = from; pos <= to; ++pos)
            if (!refused.push(gids, gid) || !refused.push(rows, pos)) return;
    };
    for (std::size_t s = 0; s < segments.size() && status; ++s) {
        const std::size_t at = static_cast<std::size_t>(segments[s].first);
        for (std::int64_t pos = bounds.lo[at]; pos <= bounds.hi[at] && status;
             ++pos) {
            put(enter_gids, enter_rows, static_cast<std::int64_t>(s), pos, pos);
            if (refused.is_set() ||
                static_cast<std::int64_t>(enter_gids.size()) >= UDAF_FEED_CHUNK)
                status = feed(enter_gids, enter_rows, false);
        }
    }
    if (status) status = feed(enter_gids, enter_rows, false);

    bool bad_scalar = false;
    dstd::RawBuffer<std::size_t> active;
    DFTRACER_UTILS_TRY_VOID(active.try_resize(segments.size()));
    for (std::size_t s = 0; s < active.size(); ++s) active[s] = s;
    for (std::int64_t step = 0; status && !bad_scalar && !active.empty();
         ++step) {
        std::size_t kept = 0;
        for (const std::size_t s : active) {
            const std::int64_t r = segments[s].first + step;
            const std::size_t at = static_cast<std::size_t>(r);
            const std::int64_t count =
                present_in(prefix, bounds.lo[at], bounds.hi[at]);
            if (count != 0 && count >= min_count) {
                dftu_scalar sc{};
                status = states.value(static_cast<std::int64_t>(s), sc);
                if (!status) break;
                if (!store(r, sc)) {
                    bad_scalar = true;
                    break;
                }
            }
            if (r + 1 >= segments[s].end) continue;
            active[kept++] = s;
            put(enter_gids, enter_rows, static_cast<std::int64_t>(s),
                bounds.hi[at] + 1, bounds.hi[at + 1]);
            put(leave_gids, leave_rows, static_cast<std::int64_t>(s),
                bounds.lo[at], bounds.lo[at + 1] - 1);
        }
        if (!status || bad_scalar) break;
        active.resize(kept);
        status = feed(enter_gids, enter_rows, false);
        if (status) status = feed(leave_gids, leave_rows, true);
    }
    if (!status) return dstd::Unexpected(std::move(status.error()));
    DFTRACER_UTILS_TRY_VOID(refused.result());
    if (bad_scalar) {
        if (!bad_text.empty())
            return invalid_argument<"window: udaf '{}' value failed: {}">(
                u.binding->udaf().name(), bad_text.c_str());
        return invalid_argument<
            "window: udaf '{}' value gave a scalar that does not fit its "
            "result type {}">(u.binding->udaf().name(), type_name(id));
    }
    if (text) {
        dstd::RawBuffer<dstd::StringView> views;
        DFTRACER_UTILS_TRY_VOID(views.try_reserve(n));
        for (std::int64_t r = 0; r < lay.n; ++r)
            views.push_back(
                {text_bytes.data() + texts[r].first, texts[r].size});
        return try_text_column<dstd::StringView>(TypeId::String, views,
                                                 texts.bits());
    }
    const TypeId made = numbers.type;
    Series out = std::move(numbers).finish();
    if (id == made) return out;
    return try_series([&] { return out.cast(id); });
}

// A callback gives no column when a request of its own was refused.
dstd::Result<Series> finalized(UdafStates& states) {
    return try_series([&] { return states.finalize(); });
}

// Without retract, each output row gets a state of its own, fed the rows of
// its frame, and finalize gives the column at once. Frames are fed in chunks
// of about UDAF_FEED_CHUNK rows to bound the gathered columns.
dstd::Result<Series> frame_udaf_recompute(const FrameCtx& c,
                                          const UdafWindow& u,
                                          std::int64_t min_count) {
    const Layout& lay = c.lay;
    const std::size_t n = static_cast<std::size_t>(lay.n);
    UdafStates states(u.binding);
    dstd::Result<void> status = states.grow(lay.n);
    if (!status) return dstd::Unexpected(std::move(status.error()));

    RowVector source;
    DFTRACER_UTILS_TRY_VOID(source.try_assign(n, -1));
    TaskRefusals refused;
    RowVector gids, rows;
    const auto flush = [&]() -> dstd::Result<void> {
        DFTRACER_UTILS_TRY_VOID(refused.result());
        if (gids.empty()) return {};
        DFTRACER_UTILS_TRY(const dstd::Vector<Series> batch,
                           rows_of(u.original, rows));
        dstd::Result<void> fed = states.update(gids, pointers_to(batch));
        gids.clear();
        rows.clear();
        return fed;
    };

    DFTRACER_UTILS_TRY(const RowVector prefix, present_prefix(u));
    for (const auto& [p, q] : lay.parts) {
        walk_frame(
            c, p, q, [](std::int64_t) {}, [](std::int64_t) {},
            [&](std::int64_t r, std::int64_t lo, std::int64_t hi) {
                if (!status) return;
                const std::int64_t present = present_in(prefix, p + lo, p + hi);
                if (present == 0 || present < min_count) return;
                source[static_cast<std::size_t>(r)] = r;
                for (std::int64_t pos = lo; pos <= hi; ++pos) {
                    refused.push(gids, r);
                    refused.push(rows, lay.row(p + pos));
                }
                if (refused.is_set() ||
                    static_cast<std::int64_t>(gids.size()) >= UDAF_FEED_CHUNK)
                    status = flush();
            });
        if (!status) break;
    }
    if (status) status = flush();
    if (!status) return dstd::Unexpected(std::move(status.error()));
    dstd::Result<Series> out = finalized(states);
    if (!out) return out.error();
    return try_take(*out->handle(), source);
}

// Frames of at most this many rows are recomputed: its feed is cheaper than
// the combines of a tree.
constexpr std::int64_t UDAF_RECOMPUTE_MAX_FRAME = 8;

// The partition [p, q) as a segment tree of states: level k holds a node for
// each full block of 2^k consecutive rows, the node of a block merges its two
// half blocks, and a frame is the O(log) nodes that tile it, left to right.
// Only levels up to the one of the longest frame are built, as a frame never
// takes a node larger than itself.
// Segment tree window aggregation after V. Leis, K. Kundhikanchana, A. Kemper
// and T. Neumann, "Efficient Processing of Window Functions in Analytical SQL
// Queries", PVLDB 8(10), 2015, https://www.vldb.org/pvldb/vol8/p1058-leis.pdf
struct FrameTree {
    dstd::Vector<std::int64_t> offset;
    std::int64_t total = 0;

    FrameTree(std::int64_t size, std::int64_t longest_frame) {
        const std::int64_t top =
            dstd::bits::ilog2_u64(static_cast<std::uint64_t>(
                std::max<std::int64_t>(longest_frame, 1)));
        for (std::int64_t k = 0; k <= top && (size >> k) >= 1; ++k) {
            offset.push_back(total);
            total += size >> k;
        }
    }
    std::int64_t node(std::int64_t level, std::int64_t index) const {
        return offset[static_cast<std::size_t>(level)] + index;
    }
    // Appends the nodes that tile the local positions [lo, hi] to `out`.
    dstd::Result<void> cover(std::int64_t lo, std::int64_t hi,
                             RowVector& out) const {
        const std::int64_t end = hi + 1;
        for (std::int64_t x = lo; x < end;) {
            const int fit =
                dstd::bits::ilog2_u64(static_cast<std::uint64_t>(end - x));
            const int aligned =
                x == 0 ? fit
                       : dstd::bits::ctz_u64(static_cast<std::uint64_t>(x));
            const int level = std::min(fit, aligned);
            DFTRACER_UTILS_TRY_VOID(out.try_push_back(node(level, x >> level)));
            x += std::int64_t{1} << level;
        }
        return {};
    }
};

constexpr std::int64_t TREE_COMBINE_CHUNK = std::int64_t{1} << 16;

// Builds the tree of the rows [p, p + size): a leaf per row, then each level
// merged from the one below. A node is never changed after it is built, so a
// frame merges nodes into a state of its own.
dstd::Result<void> build_tree(const UdafWindow& u, const FrameTree& tree,
                              UdafStates& states, std::int64_t p,
                              std::int64_t size) {
    dstd::Result<void> status = states.grow(tree.total);
    if (!status) return status;
    RowVector gids;
    dstd::Vector<Series> batch;
    for (std::int64_t first = 0; first < size; first += UDAF_FEED_CHUNK) {
        const std::int64_t len = std::min(UDAF_FEED_CHUNK, size - first);
        DFTRACER_UTILS_TRY_VOID(gids.try_resize(static_cast<std::size_t>(len)));
        for (std::int64_t i = 0; i < len; ++i)
            gids[static_cast<std::size_t>(i)] = tree.node(0, first + i);
        batch.clear();
        for (const Series& col : u.sorted) {
            DFTRACER_UTILS_TRY(Series part,
                               try_slice(*col.handle(), p + first, len));
            batch.push_back(std::move(part));
        }
        status = states.update(gids, pointers_to(batch));
        if (!status) return status;
    }
    const auto merges =
        static_cast<std::size_t>(std::min(TREE_COMBINE_CHUNK, size / 2));
    RowVector into, from;
    DFTRACER_UTILS_TRY_VOID(into.try_reserve(merges));
    DFTRACER_UTILS_TRY_VOID(from.try_reserve(merges));
    for (std::size_t level = 1; level < tree.offset.size(); ++level) {
        const std::int64_t level_size = size >> level;
        for (std::int64_t half = 0; half < 2; ++half) {
            for (std::int64_t first = 0; first < level_size;
                 first += TREE_COMBINE_CHUNK) {
                const std::int64_t last =
                    std::min(level_size, first + TREE_COMBINE_CHUNK);
                into.clear();
                from.clear();
                for (std::int64_t j = first; j < last; ++j) {
                    into.push_back(
                        tree.node(static_cast<std::int64_t>(level), j));
                    from.push_back(tree.node(
                        static_cast<std::int64_t>(level) - 1, 2 * j + half));
                }
                status = states.combine_within(into, from);
                if (!status) return status;
            }
        }
    }
    return {};
}

// Without retract, each frame is a fresh state that merges the nodes of a
// segment tree over its partition, so a row costs O(log frame) merges in place
// of a feed of the whole frame. The frames are finalized in chunks that hold
// about UDAF_FEED_CHUNK nodes of rows, which bounds the states of a UDAF whose
// state grows with its rows.
dstd::Result<Series> frame_udaf_tree(const FrameCtx& c, const UdafWindow& u,
                                     std::int64_t min_count) {
    const Layout& lay = c.lay;
    const std::size_t n = static_cast<std::size_t>(lay.n);
    DFTRACER_UTILS_TRY(const UdafFrames bounds, udaf_frames(c));
    DFTRACER_UTILS_TRY(const RowVector prefix, present_prefix(u));
    const bool pod = u.binding->udaf().is_pod();
    RowVector source;
    DFTRACER_UTILS_TRY_VOID(source.try_assign(n, -1));
    dstd::Vector<Series> parts;
    std::int64_t emitted = 0;

    for (const auto& [p, q] : lay.parts) {
        std::int64_t longest = 1;
        for (std::int64_t r = p; r < q; ++r) {
            const std::size_t at = static_cast<std::size_t>(r);
            longest = std::max(longest, bounds.hi[at] - bounds.lo[at] + 1);
        }
        const FrameTree tree(q - p, longest);
        UdafStates nodes(u.binding);
        bool built = false;
        std::int64_t r = p;
        while (r < q) {
            RowVector rows, cover, starts;
            DFTRACER_UTILS_TRY_VOID(starts.try_push_back(0));
            std::int64_t weight = 0;
            for (; r < q; ++r) {
                const std::size_t at = static_cast<std::size_t>(r);
                const std::int64_t count =
                    present_in(prefix, bounds.lo[at], bounds.hi[at]);
                if (count == 0 || count < min_count) continue;
                if (!rows.empty() && (pod ? static_cast<std::int64_t>(
                                                rows.size()) >= UDAF_FEED_CHUNK
                                          : weight >= UDAF_FEED_CHUNK))
                    break;
                DFTRACER_UTILS_TRY_VOID(rows.try_push_back(r));
                weight += bounds.hi[at] - bounds.lo[at] + 1;
                DFTRACER_UTILS_TRY_VOID(
                    tree.cover(bounds.lo[at] - p, bounds.hi[at] - p, cover));
                DFTRACER_UTILS_TRY_VOID(starts.try_push_back(
                    static_cast<std::int64_t>(cover.size())));
            }
            if (rows.empty()) break;
            if (!built) {
                dstd::Result<void> status =
                    build_tree(u, tree, nodes, p, q - p);
                if (!status) return dstd::Unexpected(std::move(status.error()));
                built = true;
            }
            UdafStates acc(u.binding);
            dstd::Result<void> status =
                acc.grow(static_cast<std::int64_t>(rows.size()));
            if (!status) return dstd::Unexpected(std::move(status.error()));
            RowVector into, from;
            DFTRACER_UTILS_TRY_VOID(into.try_reserve(rows.size()));
            DFTRACER_UTILS_TRY_VOID(from.try_reserve(rows.size()));
            for (std::size_t round = 0;; ++round) {
                into.clear();
                from.clear();
                for (std::size_t i = 0; i < rows.size(); ++i) {
                    if (starts[i] + static_cast<std::int64_t>(round) >=
                        starts[i + 1])
                        continue;
                    into.push_back(static_cast<std::int64_t>(i));
                    from.push_back(
                        cover[static_cast<std::size_t>(starts[i]) + round]);
                }
                if (into.empty()) break;
                status = acc.combine_pairs(nodes, into, from);
                if (!status) return dstd::Unexpected(std::move(status.error()));
            }
            dstd::Result<Series> out = finalized(acc);
            if (!out) return out.error();
            parts.push_back(std::move(*out));
            for (const std::int64_t row : rows)
                source[static_cast<std::size_t>(row)] = emitted++;
        }
    }
    if (parts.empty()) {
        UdafStates none(u.binding);
        dstd::Result<Series> out = finalized(none);
        if (!out) return out.error();
        return try_take(*out->handle(), source);
    }
    dstd::Result<Series> chunked = chunked_column(std::move(parts));
    if (!chunked) return chunked.error();
    dstd::Result<Series> joined = join_chunks(*chunked);
    if (!joined) return joined.error();
    return try_take(*joined->handle(), source);
}

dstd::Result<Series> frame_udaf(const Layout& lay, const DataFrame& df,
                                const WindowColumn& w) {
    const dstd::Result<FrameCtx> ctx = frame_context(lay, w);
    if (!ctx) return ctx.error();
    const dstd::Result<UdafWindow> u = udaf_window(lay, df, w);
    if (!u) return u.error();
    const std::int64_t min_count = w.params.frame.min_count;
    if (u->binding->udaf().can_slide())
        return frame_udaf_slide(*ctx, *u, min_count);
    const WindowParams::Frame& f = ctx->f;
    const bool short_frame =
        !ctx->range && f.preceding != WINDOW_UNBOUNDED &&
        f.following != WINDOW_UNBOUNDED &&
        f.preceding + f.following + 1 <= UDAF_RECOMPUTE_MAX_FRAME;
    return short_frame ? frame_udaf_recompute(*ctx, *u, min_count)
                       : frame_udaf_tree(*ctx, *u, min_count);
}

}  // namespace

WindowColumn window_column(const dftu_window_spec& s) {
    WindowColumn c;
    c.func = static_cast<WindowFunc>(s.func);
    if (s.value) c.set_value(s.value);
    c.out = s.out ? s.out : "";
    if (is_frame_func(c.func)) {
        const bool is_udaf = c.func == WindowFunc::FrameUdaf;
        c.params.frame = {s.param.frame.min_count, s.param.frame.preceding,
                          s.param.frame.following,
                          static_cast<WindowFrameMode>(s.param.frame.mode),
                          is_udaf ? 0.0 : s.param.frame.q};
        if (!is_udaf && s.param.frame.by) c.set_by(s.param.frame.by);
        if (is_udaf) {
            dstd::Vector<dstd::String> args;
            for (std::int32_t i = 0; i < s.param.udaf.arg_count; ++i)
                args.emplace_back(s.param.udaf.args[i]);
            c.set_udaf(s.param.udaf.name ? s.param.udaf.name : "",
                       std::move(args));
        }
    } else if (is_offset_func(c.func)) {
        c.params.offset = s.param.offset;
    } else if (c.func == WindowFunc::Rate) {
        if (s.param.rate.time) c.set_time(s.param.rate.time);
        c.params.rate = {s.param.rate.counter != 0};
    } else if (c.func == WindowFunc::Sessionize) {
        if (s.param.session.time) c.set_time(s.param.session.time);
        if (s.param.session.end) c.set_end(s.param.session.end);
        c.params.session = {s.param.session.gap, s.param.session.span};
    }
    return c;
}

static dstd::Result<DataFrame> window_raw(
    const DataFrame& df, dstd::Span<const dstd::String> partition_by,
    dstd::Span<const dstd::String> order_by,
    dstd::Span<const WindowColumn> specs) {
    dstd::Result<dstd::Vector<ColumnReader>> part_views =
        ops::views_of(df, partition_by, "window");
    if (!part_views) return part_views.error();
    dstd::Result<dstd::Vector<ColumnReader>> order_views =
        ops::views_of(df, order_by, "window");
    if (!order_views) return order_views.error();
    dstd::Vector<ColumnReader> parts = std::move(*part_views);
    dstd::Vector<ColumnReader> order = std::move(*order_views);
    dstd::Vector<ColumnReader> keys = parts;
    keys.insert(keys.end(), order.begin(), order.end());

    Layout lay;
    lay.n = df.num_rows();
    DFTRACER_UTILS_TRY(lay.idx, named("window", order_rows(keys, lay.n)));
    lay.order_keys = &order;
    for (std::int64_t p = 0; p < lay.n;) {
        const std::int64_t q =
            parts.empty() ? lay.n : run_end(parts, lay.idx, p);
        DFTRACER_UTILS_TRY_VOID(
            named("window", lay.parts.try_push_back({p, q})));
        p = q;
    }

    DataFrame out;
    for (std::size_t c = 0; c < df.columns.size(); ++c) {
        out.names.push_back(df.names[c]);
        DFTRACER_UTILS_TRY(
            Series column,
            named("window", try_take(*df.columns[c].handle(), lay.idx)));
        out.columns.push_back(std::move(column));
    }
    for (const WindowColumn& w : specs) {
        dstd::Result<Series> column = Series{};
        switch (w.func) {
            case WindowFunc::RowNumber:
            case WindowFunc::Rank:
            case WindowFunc::DenseRank:
            case WindowFunc::RunningCount:
            case WindowFunc::PercentRank:
            case WindowFunc::CumeDist:
                column = ranking(lay, w.func);
                break;
            case WindowFunc::Ntile:
                column = ntile(lay, w.params.offset);
                break;
            case WindowFunc::Lag:
            case WindowFunc::Lead:
            case WindowFunc::FirstValue:
            case WindowFunc::LastValue:
            case WindowFunc::NthValue:
            case WindowFunc::FillForward: {
                const dstd::Result<const Series*> value = value_column(df, w);
                if (!value) return value.error();
                column = positional(lay, **value, w);
                break;
            }
            case WindowFunc::RunningSum:
            case WindowFunc::RunningMin:
            case WindowFunc::RunningMax:
            case WindowFunc::RunningProd: {
                const dstd::Result<const Series*> value = value_column(df, w);
                if (!value) return value.error();
                column = running(lay, **value, w);
                break;
            }
            case WindowFunc::Delta: {
                const dstd::Result<const Series*> value = value_column(df, w);
                if (!value) return value.error();
                column = delta(lay, **value);
                break;
            }
            case WindowFunc::Rate: {
                const dstd::Result<const Series*> value = value_column(df, w);
                if (!value) return value.error();
                const dstd::Result<const Series*> time =
                    named_column(df, w.time(), w, "time");
                if (!time) return time.error();
                column = rate(lay, **value, **time, w.params.rate.counter);
                break;
            }
            case WindowFunc::Sessionize: {
                const Series* end = nullptr;
                if (w.end()) {
                    const dstd::Result<const Series*> end_column =
                        named_column(df, w.end(), w, "end");
                    if (!end_column) return end_column.error();
                    end = *end_column;
                }
                const dstd::Result<const Series*> time =
                    named_column(df, w.time(), w, "time");
                if (!time) return time.error();
                column = sessionize(lay, **time, end, w.params.session.gap,
                                    w.params.session.span);
                break;
            }
            case WindowFunc::FrameSum:
            case WindowFunc::FrameMin:
            case WindowFunc::FrameMax:
            case WindowFunc::FrameCount:
            case WindowFunc::FrameMean: {
                const dstd::Result<const Series*> value = value_column(df, w);
                if (!value) return value.error();
                column = frame(lay, **value, w);
                break;
            }
            case WindowFunc::FrameVar:
            case WindowFunc::FrameStd:
            case WindowFunc::FrameQuantile:
            case WindowFunc::FrameCountDistinct:
            case WindowFunc::FrameCollect: {
                const dstd::Result<const Series*> value = value_column(df, w);
                if (!value) return value.error();
                column = frame_stats(lay, **value, nullptr, w);
                break;
            }
            case WindowFunc::FrameUdaf:
                column = frame_udaf(lay, df, w);
                break;
            case WindowFunc::FrameArgMax:
            case WindowFunc::FrameArgMin: {
                const dstd::Result<const Series*> by =
                    named_column(df, w.by(), w, "by");
                if (!by) return by.error();
                const dstd::Result<const Series*> value = value_column(df, w);
                if (!value) return value.error();
                column = frame_stats(lay, **value, *by, w);
                break;
            }
        }
        column = named("window", std::move(column));
        if (!column) return column.error();
        out.names.push_back(dstd::SharedString{w.out});
        out.columns.push_back(std::move(*column));
    }
    return out;
}

DataType window_output_type(dstd::Span<const Field> in,
                            const dftu_window_spec& s) {
    const DataType unknown = scalar(TypeId::Unknown);
    const auto type_of = [&](dstd::StringView name) -> const DataType& {
        const auto at = std::ranges::find(in, name, &Field::name);
        return at == in.end() ? unknown : at->type;
    };
    const DataType& value = type_of(s.value ? s.value : "");
    const TypeId t = value.id;
    const bool is_refused = !ColumnReader::supports(t) || is_bytes_type(t);
    switch (static_cast<WindowFunc>(s.func)) {
        case WindowFunc::RowNumber:
        case WindowFunc::Rank:
        case WindowFunc::DenseRank:
        case WindowFunc::Ntile:
        case WindowFunc::RunningCount:
        case WindowFunc::Sessionize:
        case WindowFunc::FrameCount:
        case WindowFunc::FrameCountDistinct:
            return scalar(TypeId::Int64);
        case WindowFunc::PercentRank:
        case WindowFunc::CumeDist:
        case WindowFunc::Rate:
        case WindowFunc::FrameMean:
        case WindowFunc::FrameVar:
        case WindowFunc::FrameStd:
        case WindowFunc::FrameQuantile:
            return scalar(TypeId::Float64);
        case WindowFunc::Lag:
        case WindowFunc::Lead:
        case WindowFunc::FirstValue:
        case WindowFunc::LastValue:
        case WindowFunc::NthValue:
        case WindowFunc::FillForward:
        case WindowFunc::RunningMin:
        case WindowFunc::RunningMax:
        case WindowFunc::FrameMin:
        case WindowFunc::FrameMax:
        case WindowFunc::FrameArgMax:
        case WindowFunc::FrameArgMin:
            return value;
        case WindowFunc::RunningSum:
        case WindowFunc::RunningProd:
        case WindowFunc::FrameSum: {
            const auto func = static_cast<WindowFunc>(s.func);
            if (is_refused) return unknown;
            if (is_unsigned_int_id(t)) return scalar(TypeId::Uint64);
            if (is_float_id(t))
                return scalar(func != WindowFunc::FrameSum &&
                                      t == TypeId::Float32
                                  ? t
                                  : TypeId::Float64);
            return func == WindowFunc::RunningSum && t == TypeId::Duration
                       ? value
                       : scalar(TypeId::Int64);
        }
        case WindowFunc::Delta:
            return is_refused ? unknown : scalar(diff_type(t));
        case WindowFunc::FrameCollect:
            return t == TypeId::Unknown ? unknown : list_of(value);
        case WindowFunc::FrameUdaf: {
            dstd::Vector<DataType> args;
            for (std::int32_t i = 0; i < s.param.udaf.arg_count; ++i)
                args.push_back(scalar(type_of(s.param.udaf.args[i]).id));
            return udaf_result_type(s.param.udaf.name, args);
        }
    }
    return unknown;
}

dstd::Result<DataFrame> window_checked(
    const DataFrame& df, dstd::Span<const char* const> partition_by,
    dstd::Span<const char* const> order_by,
    dstd::Span<const dftu_window_spec> specs) {
    const auto names =
        [](dstd::Span<const char* const> items,
           dstd::StringView what) -> dstd::Result<dstd::Vector<dstd::String>> {
        dstd::Vector<dstd::String> out;
        for (const char* item : items) {
            if (!item) return invalid_argument<"window: NULL {} name">(what);
            out.emplace_back(item);
        }
        return out;
    };
    dstd::Result<dstd::Vector<dstd::String>> parts =
        names(partition_by, "partition");
    if (!parts) return parts.error();
    dstd::Result<dstd::Vector<dstd::String>> order = names(order_by, "order");
    if (!order) return order.error();
    dstd::Vector<WindowColumn> cols;
    cols.reserve(specs.size());
    for (const dftu_window_spec& s : specs) {
        if (s.func < DFTU_WINDOW_ROW_NUMBER ||
            s.func > DFTU_WINDOW_FRAME_UDAF || !s.out)
            return invalid_argument<"window: bad function or output name">();
        if (s.func == DFTU_WINDOW_FRAME_UDAF) {
            const auto& u = s.param.udaf;
            if (!u.name)
                return invalid_argument<"window: udaf spec without a name">();
            if (u.arg_count < 0 || (u.arg_count > 0 && !u.args))
                return invalid_argument<
                    "window: udaf '{}' has a bad argument list">(u.name);
            for (std::int32_t k = 0; k < u.arg_count; ++k)
                if (!u.args[k])
                    return invalid_argument<
                        "window: udaf '{}' has a NULL argument name">(u.name);
        }
        cols.push_back(window_column(s));
    }
    return window(df, *parts, *order, cols);
}

dstd::Result<DataFrame> window(const DataFrame& df,
                               dstd::Span<const dstd::String> partition_by,
                               dstd::Span<const dstd::String> order_by,
                               dstd::Span<const WindowColumn> specs) {
    dstd::Result<DataFrame> out = window_raw(df, partition_by, order_by, specs);
    if (out) index_keep<"window">(df, *out);
    return out;
}
}  // namespace dftracer::utils::dataframe
