// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/native_transform.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>

#include <algorithm>
#include <cstdint>
#include <string>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

constexpr const char* ROW = "__dftu_row__";

// `name` is a column the plan's own schema produced or a temporary column the
// transform has just added, so a miss is a broken transform.
std::int32_t index_of(const LazyFrame& plan, dstd::StringView name) {
    const dstd::Vector<dstd::String> sch = plan.schema();
    auto it = std::find(sch.begin(), sch.end(), name);
    if (it == sch.end())
        dstd::fatal("group_by transform: a column of its own plan is missing",
                    dstd::String(name).c_str());
    return static_cast<std::int32_t>(it - sch.begin());
}

Expr ref(const LazyFrame& plan, dstd::StringView name) {
    return expr_col(index_of(plan, name));
}

dftu_window_spec spec(dftu_window_func func,
                      dstd::Optional<dstd::CStringView> value,
                      dstd::CStringView out, std::int64_t offset = 0) {
    dftu_window_spec s{};
    s.func = func;
    s.value = value ? value->c_str() : nullptr;
    s.out = out.c_str();
    if (func >= DFTU_WINDOW_FRAME_SUM && func <= DFTU_WINDOW_FRAME_MEAN)
        s.param.frame = {offset,
                         DFTU_WINDOW_UNBOUNDED,
                         DFTU_WINDOW_UNBOUNDED,
                         DFTU_WINDOW_FRAME_ROWS,
                         0.0,
                         nullptr};
    else
        s.param.offset = offset;
    return s;
}

LazyFrame window(const LazyFrame& plan, dstd::Span<const dstd::String> part,
                 dstd::Span<const dstd::String> order,
                 dstd::Span<const dftu_window_spec> specs) {
    dstd::Vector<const char*> pc;
    dstd::Vector<const char*> oc;
    for (const dstd::String& s : part) pc.push_back(s.c_str());
    for (const dstd::String& s : order) oc.push_back(s.c_str());
    OpArgs a;
    a.strlist(1, pc).strlist(2, oc).winlist(3, specs);
    dstd::Vector<dstd::String> names = plan.schema();
    for (const dftu_window_spec& s : specs) names.emplace_back(s.out);
    return plan.frame_op("dftu.frame.window", a, {}, std::move(names));
}

// A single-spec list for window(); the spec's value column is unset.
struct OneSpec {
    dftu_window_spec spec_;
    operator dstd::Span<const dftu_window_spec>() const { return {&spec_, 1}; }
};

OneSpec one_spec(dftu_window_func func, dstd::CStringView out) {
    return {spec(func, dstd::nullopt, out)};
}

dstd::Result<dstd::Vector<dstd::String>> value_columns(
    const LazyFrame& plan, dstd::Span<const dstd::String> keys, Agg agg) {
    auto specs = plan.reduce_specs(agg, keys);
    if (!specs) return specs.error();
    dstd::Vector<dstd::String> out;
    for (const GroupAgg& g : *specs) out.push_back(g.column);
    if (out.empty())
        return invalid_argument<"group_by transform: no eligible columns">();
    return out;
}

dstd::String tmp(dstd::StringView stem, std::size_t i) {
    return dstd::fmt<"__dftu_{}_{}__">(stem, i);
}

bool is_temporal_column(const LazyFrame& p, dstd::StringView c) {
    for (const Field& f : p.output_schema().fields)
        if (f.name == c) return is_temporal_type(f.type.id);
    return false;
}

// `c - c`: zero (NaN for an infinite or NaN float) where `c` is present and
// null where it is not, as `to` when `c` is temporal (its difference is a
// Duration, which a number column cannot take).
Expr zero_or_null(const LazyFrame& p, dstd::StringView c, TypeId to) {
    const Expr zero = ref(p, c) - ref(p, c);
    return is_temporal_column(p, c) ? expr_cast(to, zero) : zero;
}

// The running extremes keep the column's type, so `out + (c - c)` adds a
// Duration to a Duration or a Timestamp.
Expr keep_null(const LazyFrame& p, dstd::StringView c, dstd::StringView out) {
    return ref(p, out) + (ref(p, c) - ref(p, c));
}

// The running sum and product of a temporal column are Int64 ticks.
Expr keep_null_ticks(const LazyFrame& p, dstd::StringView c,
                     dstd::StringView out) {
    return ref(p, out) + zero_or_null(p, c, TypeId::Int64);
}

// One window column per value column, then the rows back in input order and
// `post` under the column's own name.
template <class Spec, class Post>
LazyFrame per_column(const LazyFrame& plan, dstd::Span<const dstd::String> keys,
                     dstd::Span<const dstd::String> columns, Spec make_spec,
                     Post post) {
    LazyFrame out = plan.with_row_index(ROW);
    dstd::Vector<dstd::String> outs;
    dstd::Vector<dftu_window_spec> specs;
    for (std::size_t i = 0; i < columns.size(); ++i)
        outs.push_back(tmp("w", i));
    for (std::size_t i = 0; i < columns.size(); ++i)
        specs.push_back(make_spec(columns[i], outs[i]));
    const dstd::String row = ROW;
    out = window(out, keys, dstd::Span<const dstd::String>(&row, 1), specs)
              .sort_by(ROW);
    for (std::size_t i = 0; i < columns.size(); ++i)
        out = out.with_column(columns[i], post(out, columns[i], outs[i]));
    return out.select(
        dstd::Vector<dstd::String>(columns.begin(), columns.end()));
}

// per_column over the value columns `agg` broadcasts to.
template <class Spec, class Post>
dstd::Result<LazyFrame> per_value_column(const LazyFrame& plan,
                                         dstd::Span<const dstd::String> keys,
                                         Agg agg, Spec make_spec, Post post) {
    const dstd::Result<dstd::Vector<dstd::String>> columns =
        value_columns(plan, keys, agg);
    if (!columns) return columns.error();
    return per_column(plan, keys, *columns, make_spec, post);
}

dstd::Result<LazyFrame> ranked(const LazyFrame& plan,
                               dstd::Span<const dstd::String> keys,
                               RankMethod method, bool ascending) {
    const dstd::Result<dstd::Vector<dstd::String>> found =
        value_columns(plan, keys, Agg::Sum);
    if (!found) return found.error();
    const dstd::Vector<dstd::String>& columns = *found;
    LazyFrame out = plan.with_row_index(ROW);
    for (std::size_t i = 0; i < columns.size(); ++i) {
        const dstd::String& c = columns[i];
        dstd::String key = c;
        if (!ascending) {
            key = tmp("neg", i);
            out = out.with_column(key, ref(out, c) * lit(std::int64_t{-1}));
        }
        const dstd::String rk = tmp("rk", i);
        Expr value = expr_col(0);
        switch (method) {
            // Ties share a rank only when the row index is not part of the
            // order, so Min and Dense order by the value alone.
            case RankMethod::Dense:
                out = window(out, keys, dstd::Span<const dstd::String>(&key, 1),
                             one_spec(DFTU_WINDOW_DENSE_RANK, rk));
                value = ref(out, rk);
                break;
            case RankMethod::Ordinal: {
                const dstd::String order[] = {key, ROW};
                out = window(out, keys, order,
                             one_spec(DFTU_WINDOW_ROW_NUMBER, rk));
            }
                value = ref(out, rk);
                break;
            case RankMethod::Min:
                out = window(out, keys, dstd::Span<const dstd::String>(&key, 1),
                             one_spec(DFTU_WINDOW_RANK, rk));
                value = ref(out, rk);
                break;
            case RankMethod::Max:
            case RankMethod::Average: {
                // The max rank is the min rank in the opposite order, mirrored
                // through the group's count of present values; average is the
                // mean of the two.
                const dstd::String rev = tmp("rev", i);
                const dstd::String cnt = tmp("n", i);
                const dstd::String rk2 = tmp("rk2", i);
                out =
                    out.with_column(rev, ref(out, key) * lit(std::int64_t{-1}));
                const dftu_window_spec rank_specs[] = {
                    spec(DFTU_WINDOW_RANK, dstd::nullopt, rk),
                    spec(DFTU_WINDOW_FRAME_COUNT, c, cnt)};
                out = window(out, keys, dstd::Span<const dstd::String>(&key, 1),
                             rank_specs);
                out = window(out, keys, dstd::Span<const dstd::String>(&rev, 1),
                             one_spec(DFTU_WINDOW_RANK, rk2));
                Expr max_rank =
                    ref(out, cnt) + lit(std::int64_t{1}) - ref(out, rk2);
                value = method == RankMethod::Max
                            ? max_rank
                            : (ref(out, rk) + max_rank) / lit(std::int64_t{2});
                break;
            }
        }
        out = out.with_column(tmp("res", i),
                              expr_cast(TypeId::Float64, value) +
                                  zero_or_null(out, c, TypeId::Float64));
    }
    out = out.sort_by(ROW);
    for (std::size_t i = 0; i < columns.size(); ++i)
        out = out.with_column(columns[i], ref(out, tmp("res", i)));
    return out.select(columns);
}

LazyFrame counter(const LazyFrame& plan, dstd::Span<const dstd::String> part,
                  dstd::Span<const dstd::String> order, dftu_window_func func,
                  dstd::StringView out_name) {
    const dstd::String w = "__dftu_rn__";
    LazyFrame out = plan.with_row_index(ROW);
    out = window(out, part, order, one_spec(func, w)).sort_by(ROW);
    out = out.with_column(dstd::String(out_name),
                          ref(out, w) - lit(std::int64_t{1}));
    return out.select({dstd::String(out_name)});
}

// The nearest present value before (or, over the reversed row order, after)
// each row within its group.
dstd::Result<LazyFrame> filled(const LazyFrame& plan,
                               dstd::Span<const dstd::String> keys,
                               bool backward) {
    const dstd::Result<dstd::Vector<dstd::String>> found =
        value_columns(plan, keys, Agg::First);
    if (!found) return found.error();
    const dstd::Vector<dstd::String>& columns = *found;
    LazyFrame out = plan.with_row_index(ROW);
    dstd::String order = ROW;
    if (backward) {
        order = "__dftu_rev_row__";
        out = out.with_column(order, ref(out, ROW) * lit(std::int64_t{-1}));
    }
    dstd::Vector<dstd::String> outs;
    dstd::Vector<dftu_window_spec> specs;
    for (std::size_t i = 0; i < columns.size(); ++i)
        outs.push_back(tmp("w", i));
    for (std::size_t i = 0; i < columns.size(); ++i)
        specs.push_back(spec(DFTU_WINDOW_FILL_FORWARD, columns[i], outs[i]));
    out = window(out, keys, dstd::Span<const dstd::String>(&order, 1), specs)
              .sort_by(ROW);
    for (std::size_t i = 0; i < columns.size(); ++i)
        out = out.with_column(columns[i], ref(out, outs[i]));
    return out.select(columns);
}

// A trailing frame of `n` rows within the group, null until it holds `n`
// present values (the FRAME_* minimum count).
dstd::Result<LazyFrame> rolling(const LazyFrame& plan,
                                dstd::Span<const dstd::String> keys,
                                dftu_window_func func, std::int64_t n) {
    if (n < 1)
        return invalid_argument<"rolling: the window must be at least 1">();
    return per_value_column(
        plan, keys, Agg::Sum,
        [func, n](dstd::CStringView c, dstd::CStringView o) {
            dftu_window_spec s = spec(func, c, o, n);
            s.param.frame.preceding = n - 1;
            s.param.frame.following = 0;
            return s;
        },
        [](const LazyFrame& p, dstd::StringView, dstd::StringView o) {
            return ref(p, o);
        });
}

LazyFrame positional(const LazyFrame& plan, dstd::Span<const dstd::String> keys,
                     CmpOp cmp, std::int64_t rn, bool from_end) {
    const dstd::Vector<dstd::String> input = plan.schema();
    LazyFrame out = plan.with_row_index(ROW);
    dstd::String order = ROW;
    if (from_end) {
        order = "__dftu_rev_row__";
        out = out.with_column(order, ref(out, ROW) * lit(std::int64_t{-1}));
    }
    const dstd::String w = "__dftu_rn__";
    out = window(out, keys, dstd::Span<const dstd::String>(&order, 1),
                 one_spec(DFTU_WINDOW_ROW_NUMBER, w));
    out = out.filter(
                 expr_cmp(cmp, ref(out, w), Scalar{detail::expr_scalar_i(rn)}))
              .sort_by(ROW);
    return out.select(input);
}

}  // namespace

namespace {

// The window plan of a group-wise transform. The parameters carry the names
// of the LazyGroupBy members the cases below read.
dstd::Result<LazyFrame> composed_transform(const LazyFrame& plan,
                                           dstd::Span<const dstd::String> keys,
                                           GroupwiseOp kind, std::int64_t n,
                                           RankMethod method, bool ascending) {
    switch (kind) {
        case GroupwiseOp::CumSum:
            return per_value_column(
                plan, keys, Agg::Sum,
                [](dstd::CStringView c, dstd::CStringView o) {
                    return spec(DFTU_WINDOW_RUNNING_SUM, c, o);
                },
                keep_null_ticks);
        case GroupwiseOp::CumProd:
            return per_value_column(
                plan, keys, Agg::Sum,
                [](dstd::CStringView c, dstd::CStringView o) {
                    return spec(DFTU_WINDOW_RUNNING_PROD, c, o);
                },
                keep_null_ticks);
        case GroupwiseOp::CumMax:
            return per_value_column(
                plan, keys, Agg::Max,
                [](dstd::CStringView c, dstd::CStringView o) {
                    return spec(DFTU_WINDOW_RUNNING_MAX, c, o);
                },
                keep_null);
        case GroupwiseOp::CumMin:
            return per_value_column(
                plan, keys, Agg::Min,
                [](dstd::CStringView c, dstd::CStringView o) {
                    return spec(DFTU_WINDOW_RUNNING_MIN, c, o);
                },
                keep_null);
        case GroupwiseOp::CumCount: {
            const dstd::String row = ROW;
            return counter(plan, keys, dstd::Span<const dstd::String>(&row, 1),
                           DFTU_WINDOW_ROW_NUMBER, "cumcount");
        }
        case GroupwiseOp::Shift: {
            const dftu_window_func func =
                n >= 0 ? DFTU_WINDOW_LAG : DFTU_WINDOW_LEAD;
            const std::int64_t offset = n >= 0 ? n : -n;
            return per_value_column(
                plan, keys, Agg::First,
                [func, offset](dstd::CStringView c, dstd::CStringView o) {
                    return spec(func, c, o, offset);
                },
                [](const LazyFrame& p, dstd::StringView, dstd::StringView o) {
                    return ref(p, o);
                });
        }
        case GroupwiseOp::Diff:
            return per_value_column(
                plan, keys, Agg::Sum,
                [](dstd::CStringView c, dstd::CStringView o) {
                    return spec(DFTU_WINDOW_DELTA, c, o);
                },
                [](const LazyFrame& p, dstd::StringView, dstd::StringView o) {
                    return ref(p, o);
                });
        case GroupwiseOp::PctChange:
            return per_value_column(
                plan, keys, Agg::Sum,
                [](dstd::CStringView c, dstd::CStringView o) {
                    return spec(DFTU_WINDOW_LAG, c, o, 1);
                },
                [](const LazyFrame& p, dstd::StringView c, dstd::StringView o) {
                    // c / o - 1, rounded as pandas rounds it. A Duration
                    // over a Duration is refused; its change is the tick
                    // ratio.
                    if (is_temporal_column(p, c))
                        return expr_cast(TypeId::Float64, ref(p, c)) /
                                   expr_cast(TypeId::Float64, ref(p, o)) -
                               lit(1.0);
                    return ref(p, c) / ref(p, o) - lit(1.0);
                });
        case GroupwiseOp::Rank:
            return ranked(plan, keys, method, ascending);
        case GroupwiseOp::NGroup:
            if (keys.empty())
                return invalid_argument<"ngroup: the group-by has no keys">();
            return counter(plan, {}, keys, DFTU_WINDOW_DENSE_RANK, "ngroup");
        case GroupwiseOp::Head:
            return positional(plan, keys, CmpOp::Le, n, false);
        case GroupwiseOp::Tail:
            return positional(plan, keys, CmpOp::Le, n, true);
        case GroupwiseOp::Nth:
            return n >= 0 ? positional(plan, keys, CmpOp::Eq, n + 1, false)
                          : positional(plan, keys, CmpOp::Eq, -n, true);
        case GroupwiseOp::FFill:
            return filled(plan, keys, false);
        case GroupwiseOp::BFill:
            return filled(plan, keys, true);
        case GroupwiseOp::RollingSum:
            return rolling(plan, keys, DFTU_WINDOW_FRAME_SUM, n);
        case GroupwiseOp::RollingMean:
            return rolling(plan, keys, DFTU_WINDOW_FRAME_MEAN, n);
        case GroupwiseOp::RollingMin:
            return rolling(plan, keys, DFTU_WINDOW_FRAME_MIN, n);
        case GroupwiseOp::RollingMax:
            return rolling(plan, keys, DFTU_WINDOW_FRAME_MAX, n);
    }
    dstd::fatal("group_by transform: unknown transform");
}

}  // namespace

dstd::Result<LazyFrame> composed_group_transform(
    const LazyFrame& plan, dstd::Span<const dstd::String> keys,
    GroupwiseOp kind, std::int64_t n, RankMethod method, bool ascending) {
    return composed_transform(plan, keys, kind, n, method, ascending);
}

dstd::Result<LazyFrame> LazyGroupBy::transform(GroupwiseOp kind, std::int64_t n,
                                               RankMethod method,
                                               bool ascending) const {
    dstd::Result<LazyFrame> composed =
        composed_transform(plan_, keys_, kind, n, method, ascending);
    if (!composed) return composed.error();
    if (auto native = native_group_transform(plan_, keys_, kind, n,
                                             composed->output_schema()))
        return std::move(*native);
    return composed;
}

dstd::Result<DataFrame> GroupBy::transform(GroupwiseOp kind, std::int64_t n,
                                           RankMethod method,
                                           bool ascending) const {
    for (const dstd::String& k : keys_)
        if (frame_.column_index(k) < 0)
            return not_found<"group_by: no column named {}">(k);
    dstd::Result<LazyFrame> plan =
        LazyGroupBy(frame_.lazy(), keys_).transform(kind, n, method, ascending);
    if (!plan) return plan.error();
    return dftracer::utils::default_runtime().submit(plan->collect()).get();
}

}  // namespace dftracer::utils::dataframe
