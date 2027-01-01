// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_PLAN_INPUTS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_PLAN_INPUTS_H

// A plan for each kind of step that reads a stream, over the table of
// op_inputs.h. It has no plan of group code.

#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe::op_inputs {

struct PlanCase {
    dstd::StringView name;
    LazyFrame (*make)(const DataFrame& table);
};

inline LazyFrame column_op_plan(const DataFrame& table, dstd::StringView op,
                                std::int64_t option) {
    OpArgs args;
    args.str(1, "id").str(2, op).str(3, "");
    args.scalar(4, to_scalar(option)).scalar(5, to_scalar(std::int64_t{0}));
    args.str(6, "");
    return table.lazy().frame_op("dftu.frame.column_op", args, {},
                                 dstd::to_strings(table.names));
}

/// The window function `func` over "id" in the order of "ts", over the whole
/// table or in each part of "k".
template <WindowFunc FUNC, bool IS_KEYED>
LazyFrame window_plan(const DataFrame& table) {
    const char* const part[] = {"k"};
    const char* const order[] = {"ts"};
    dftu_window_spec spec{};
    spec.func = static_cast<int>(FUNC);
    spec.value = "id";
    spec.out = "w";
    if constexpr (is_frame_func(FUNC)) {
        spec.param.frame.preceding = 40;
        spec.param.frame.q = 0.5;
    } else if constexpr (is_offset_func(FUNC)) {
        spec.param.offset = 2;
    } else if constexpr (FUNC == WindowFunc::Sessionize) {
        spec.param.session.time = "ts";
        spec.param.session.gap = 15;
    }
    OpArgs args;
    args.strlist(1, {}).strlist(2, order).winlist(3, {&spec, 1});
    if constexpr (IS_KEYED) args.strlist(1, part);
    dstd::Vector<dstd::String> names = dstd::to_strings(table.names);
    names.emplace_back("w");
    return table.lazy().frame_op("dftu.frame.window", args, {},
                                 std::move(names));
}

template <JoinHow HOW>
LazyFrame join_plan(const DataFrame& table) {
    const LazyFrame right = table.lazy()
                                .select({"k", "few", "x"})
                                .rename({"k", "few_r", "x_r"})
                                .unique({"k"});
    if constexpr (HOW == JoinHow::Cross)
        return table.lazy().join(try_slice({}, table, 0, 3)->lazy(),
                                 dstd::Vector<dstd::String>{}, HOW);
    return table.lazy().join(right, {"k"}, HOW,
                             HOW == JoinHow::Nest ? "m" : "_right");
}

inline constexpr PlanCase PLANS[] = {
    {"scan", [](const DataFrame& t) { return t.lazy(); }},
    {"filter",
     [](const DataFrame& t) {
         return t.lazy()
             .filter(col(2) > std::int64_t{2})
             .with_column("z", col(0) + col(1));
     }},
    {"drop_nulls", [](const DataFrame& t) { return t.lazy().drop_nulls(); }},
    {"slice", [](const DataFrame& t) { return t.lazy().slice(3, 1L << 40); }},
    {"tail",
     [](const DataFrame& t) { return t.lazy().tail(t.num_rows() * 3 / 4); }},
    {"reverse", [](const DataFrame& t) { return t.lazy().reverse(); }},
    {"take",
     [](const DataFrame& t) {
         dstd::Vector<std::int64_t> rows;
         for (std::int64_t i = t.num_rows() - 1; i >= 0; i -= 2)
             rows.push_back(i);
         return t.lazy().take(rows);
     }},
    {"sample",
     [](const DataFrame& t) {
         return t.lazy().sample(t.num_rows() * 3 / 4, 7);
     }},
    {"sort", [](const DataFrame& t) { return t.lazy().sort_by("id"); }},
    {"sort_x", [](const DataFrame& t) { return t.lazy().sort_by("x"); }},
    {"sort_multi",
     [](const DataFrame& t) { return t.lazy().sort_by_multi({"few", "k"}); }},
    {"topk",
     [](const DataFrame& t) {
         return t.lazy().topk("id", t.num_rows() * 3 / 4);
     }},
    {"unique", [](const DataFrame& t) { return t.lazy().unique({"id"}); }},
    {"head_by", [](const DataFrame& t) { return t.lazy().head_by({"k"}, 2); }},
    {"is_unique", [](const DataFrame& t) { return t.lazy().is_unique(); }},
    {"unpivot",
     [](const DataFrame& t) {
         return t.lazy().unpivot({"id", "x"}, {"k", "few"});
     }},
    {"concat", [](const DataFrame& t) { return t.lazy().concat(t.lazy()); }},
    {"to_dummies",
     [](const DataFrame& t) { return t.lazy().to_dummies("few"); }},
    {"inner_join", join_plan<JoinHow::Inner>},
    {"left_join", join_plan<JoinHow::Left>},
    {"right_join", join_plan<JoinHow::Right>},
    {"outer_join", join_plan<JoinHow::Outer>},
    {"semi_join", join_plan<JoinHow::Semi>},
    {"anti_join", join_plan<JoinHow::Anti>},
    {"cross_join", join_plan<JoinHow::Cross>},
    {"lookup_join", join_plan<JoinHow::Lookup>},
    {"nest_join", join_plan<JoinHow::Nest>},
    {"compare_agg",
     [](const DataFrame& t) {
         const LazyFrame one = t.lazy().select({"id", "k", "few"});
         return one.compare_agg(one, 1);
     }},
    {"asof",
     [](const DataFrame& t) {
         return t.lazy().asof(t.lazy(), "ts", {}, AsofDirection::Backward);
     }},
    {"asof_by",
     [](const DataFrame& t) {
         return t.lazy().asof(t.lazy(), "ts", {"k"}, AsofDirection::Forward);
     }},
    {"interval",
     [](const DataFrame& t) {
         return t.lazy().interval(t.lazy().select({"ts", "end", "x"}), "ts",
                                  "ts", "end", {});
     }},
    {"cumsum",
     [](const DataFrame& t) {
         return column_op_plan(t, "dftu.series.cumsum", 0);
     }},
    {"shift",
     [](const DataFrame& t) {
         return column_op_plan(t, "dftu.series.shift", 5);
     }},
    {"with_column",
     [](const DataFrame& t) {
         OpArgs args;
         args.str(1, "few").series(2, t.columns.back().handle());
         return t.lazy().frame_op("dftu.frame.with_column", args, {},
                                  dstd::to_strings(t.names));
     }},
    {"window_row_number", window_plan<WindowFunc::RowNumber, false>},
    {"window_lag", window_plan<WindowFunc::Lag, false>},
    {"window_lead", window_plan<WindowFunc::Lead, false>},
    {"window_running_sum", window_plan<WindowFunc::RunningSum, false>},
    {"window_frame_sum", window_plan<WindowFunc::FrameSum, false>},
    {"window_frame_min", window_plan<WindowFunc::FrameMin, false>},
    {"window_frame_quantile", window_plan<WindowFunc::FrameQuantile, false>},
    {"window_frame_collect", window_plan<WindowFunc::FrameCollect, false>},
    {"window_first_value", window_plan<WindowFunc::FirstValue, false>},
    {"window_nth_value", window_plan<WindowFunc::NthValue, false>},
    {"window_fill_forward", window_plan<WindowFunc::FillForward, false>},
    {"window_ntile", window_plan<WindowFunc::Ntile, false>},
    {"window_cume_dist", window_plan<WindowFunc::CumeDist, false>},
    {"window_sessionize", window_plan<WindowFunc::Sessionize, false>},
    {"window_lag_by", window_plan<WindowFunc::Lag, true>},
    {"window_lead_by", window_plan<WindowFunc::Lead, true>},
    {"window_running_max_by", window_plan<WindowFunc::RunningMax, true>},
    {"window_frame_mean_by", window_plan<WindowFunc::FrameMean, true>},
    {"window_frame_max_by", window_plan<WindowFunc::FrameMax, true>},
    {"window_rank_by", window_plan<WindowFunc::Rank, true>},
    {"window_last_value_by", window_plan<WindowFunc::LastValue, true>},
    {"window_fill_forward_by", window_plan<WindowFunc::FillForward, true>},
    {"window_ntile_by", window_plan<WindowFunc::Ntile, true>},
    {"window_sessionize_by", window_plan<WindowFunc::Sessionize, true>},
};

}  // namespace dftracer::utils::dataframe::op_inputs

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_PLAN_INPUTS_H
