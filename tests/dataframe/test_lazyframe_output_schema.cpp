// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>
#include <initializer_list>
#include <utility>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

DataFrame run(dftracer::utils::coro::CoroTask<dstd::Result<DataFrame>> t) {
    return dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
}

// The strongest oracle: what collect() actually produced, as a Schema, so it
// can be compared field-for-field against output_schema()'s claim.
Schema collected_schema(const DataFrame& df) {
    Schema s;
    s.fields.reserve(df.columns.size());
    for (std::size_t i = 0; i < df.columns.size(); ++i)
        s.fields.push_back(Field{dstd::String{df.names[i].view()},
                                 df.columns[i].data_type(), true});
    return s;
}

void check_matches_collect(const LazyFrame& lf) {
    Schema claimed = lf.output_schema();
    DataFrame collected = run(lf.collect());
    Schema actual = collected_schema(collected);
    REQUIRE(claimed.fields.size() == actual.fields.size());
    for (std::size_t i = 0; i < claimed.fields.size(); ++i) {
        CAPTURE(i);
        CAPTURE(claimed.fields[i].name);
        CHECK(claimed.fields[i].name == actual.fields[i].name);
        CHECK(claimed.fields[i].type == actual.fields[i].type);
    }
}

// Fields first, first + 1, ... of `s` are Nullable scalars of these names and
// types.
void check_scalar_fields(
    const Schema& s, std::size_t first,
    std::initializer_list<dstd::Pair<const char*, TypeId>> want) {
    std::size_t at = first;
    for (const auto& [name, type] : want) {
        CHECK(s.fields[at] == Field{name, scalar(type), true});
        ++at;
    }
}

Series i64(dstd::Vector<std::int64_t> v) {
    return Series::flat_i64(v.data(), static_cast<std::int64_t>(v.size()));
}
Series f64(dstd::Vector<double> v) {
    return Series::flat_f64(v.data(), static_cast<std::int64_t>(v.size()));
}

dstd::SharedPtr<const Source> src(DataFrame df) {
    return dstd::make_shared<const InMemorySource>(std::move(df));
}

DataFrame basic_frame() {
    DataFrame df = test_types::frame(
        {"a", "b", "cat"}, i64({1, 2, 3, 4, 5}), f64({1.5, 2.5, 3.5, 4.5, 5.5}),
        Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"x", "y", "x", "z", "y"})));
    return df;
}

// Two groups of three rows, wide enough to exercise every AggOp: a numeric
// value column, a by-column linearly related to it (co-moment/argmax/list
// ops), a raw-repr string column, and a ts/dur pair for occupancy.
DataFrame mixed_frame() {
    DataFrame df = test_types::frame(
        {"cat", "a", "b", "s", "ts", "dur"},
        Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"x", "x", "x", "y", "y", "y"})),
        i64({1, 2, 3, 10, 20, 30}), f64({1.5, 2.5, 3.5, 10.5, 20.5, 30.5}),
        Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"p", "q", "r", "m", "n", "o"})),
        i64({100, 150, 200, 1000, 1050, 1100}), i64({10, 20, 15, 5, 25, 10}));
    return df;
}

// The columns "cat" (x, x, y, y), "ts" and "d32", four rows each.
void add_cat_ts_d32(DataFrame& df) {
    df.columns.push_back(Series::strings(
        dftu_utils_test::span_of<dstd::StringView>({"x", "x", "y", "y"})));
    df.columns.push_back(
        make_timestamp(dftu_utils_test::span_of<std::int64_t>({1, 2, 3, 4}),
                       TimeUnit::Nano, "UTC"));
    df.columns.push_back(
        make_date32(dftu_utils_test::span_of<std::int32_t>({1, 2, 3, 4})));
}

}  // namespace

TEST_SUITE("LazyFrame output_schema") {
    TEST_CASE("select subsets in order, types preserved") {
        LazyFrame lf = LazyFrame::scan(src(basic_frame())).select({"cat", "a"});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 2);
        check_scalar_fields(s, 0,
                            {{"cat", TypeId::String}, {"a", TypeId::Int64}});
        check_matches_collect(lf);
    }

    TEST_CASE("rename keeps types, renames positionally") {
        LazyFrame lf =
            LazyFrame::scan(src(basic_frame())).rename({"x", "y", "z"});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 3);
        CHECK(s.fields[0].name == "x");
        CHECK(s.fields[0].type == scalar(TypeId::Int64));
        check_matches_collect(lf);
    }

    TEST_CASE(
        "filter/sort_by/head/tail/slice/reverse/unique/drop_nulls keep types") {
        LazyFrame base = LazyFrame::scan(src(basic_frame()));
        check_matches_collect(base.filter(col(0) > std::int64_t{1}));
        check_matches_collect(base.sort_by("a"));
        check_matches_collect(base.head(2));
        check_matches_collect(base.tail(2));
        check_matches_collect(base.slice(1, 2));
        check_matches_collect(base.reverse());
        check_matches_collect(base.unique());
        check_matches_collect(base.drop_duplicates());
        check_matches_collect(base.drop_nulls());
    }

    TEST_CASE("with_column types the new column from its Expr") {
        LazyFrame lf = LazyFrame::scan(src(basic_frame()))
                           .with_column("d", col(0) + col(1));
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 4);
        CHECK(s.fields[3] == Field{"d", scalar(TypeId::Float64), true});
        check_matches_collect(lf);
    }

    TEST_CASE("with_column replacing an existing name keeps its position") {
        LazyFrame lf = LazyFrame::scan(src(basic_frame()))
                           .with_column("a", col(0) > std::int64_t{1});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 3);
        CHECK(s.fields[0] == Field{"a", scalar(TypeId::Bool), true});
        check_matches_collect(lf);
    }

    TEST_CASE("with_row_index prepends an Int64 field") {
        LazyFrame lf =
            LazyFrame::scan(src(basic_frame())).with_row_index("idx");
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 4);
        CHECK(s.fields[0] == Field{"idx", scalar(TypeId::Int64), true});
        check_matches_collect(lf);
    }

    TEST_CASE("explode reports the List element type") {
        DataFrame df = test_types::frame({"k", "vals"}, i64({1, 2}));
        dstd::Vector<std::int32_t> off{0, 2, 3};
        df.columns.push_back(Series::list(off, i64({10, 20, 30})));
        LazyFrame lf = LazyFrame::scan(src(std::move(df))).explode("vals");
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 2);
        CHECK(s.fields[1] == Field{"vals", scalar(TypeId::Int64), true});
        check_matches_collect(lf);
    }

    TEST_CASE("fill_null keeps the column's type") {
        LazyFrame lf =
            LazyFrame::scan(src(basic_frame())).fill_null(std::int64_t{0});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 3);
        CHECK(s.fields[0].type == scalar(TypeId::Int64));
        CHECK(s.fields[1].type == scalar(TypeId::Float64));
        check_matches_collect(lf);
    }

    TEST_CASE(
        "fill_null leaves a Timestamp column (and its timezone) untouched") {
        // dftu_series_fillna only runs on a numeric-dispatchable column, so a
        // Timestamp column is passed through unchanged, tz included.
        DataFrame df = test_types::frame(
            {"ts"},
            make_timestamp(dftu_utils_test::span_of<std::int64_t>({1, 2, 3}),
                           TimeUnit::Micro, "America/Chicago"));
        LazyFrame lf =
            LazyFrame::scan(src(std::move(df))).fill_null(std::int64_t{0});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 1);
        CHECK(s.fields[0].type ==
              timestamp(TimeUnit::Micro, "America/Chicago"));
        check_matches_collect(lf);
    }

    TEST_CASE(
        "select/rename/filter/sort_by preserve a Timestamp's tz and a "
        "Decimal128's precision/scale") {
        DataFrame df = test_types::frame(
            {"ts", "dec", "n"},
            make_timestamp(dftu_utils_test::span_of<std::int64_t>({1, 2, 3}),
                           TimeUnit::Nano, "UTC"),
            make_decimal128(dftu_utils_test::span_of<std::int64_t>({1, 2, 3}),
                            38, 9),
            i64({3, 1, 2}));

        LazyFrame lf = LazyFrame::scan(src(std::move(df)))
                           .select({"ts", "dec", "n"})
                           .rename({"ts2", "dec2", "n2"})
                           .filter(col(2) > std::int64_t{0})
                           .sort_by("n2");
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 3);
        CHECK(s.fields[0] ==
              Field{"ts2", timestamp(TimeUnit::Nano, "UTC"), true});
        CHECK(s.fields[1] == Field{"dec2", decimal128(38, 9), true});
        check_matches_collect(lf);
    }

    TEST_CASE("group_by types Count/Sum/Mean/Min/Max from the value column") {
        LazyFrame lf = LazyFrame::scan(src(basic_frame()))
                           .group_by("cat", {GroupAgg{Agg::Count, "", "n"},
                                             GroupAgg{Agg::Sum, "a", "sum_a"},
                                             GroupAgg{Agg::Mean, "a", "mean_a"},
                                             GroupAgg{Agg::Min, "b", "min_b"},
                                             GroupAgg{Agg::Max, "b", "max_b"}});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 6);
        check_scalar_fields(s, 0,
                            {{"cat", TypeId::String},
                             {"n", TypeId::Int64},
                             {"sum_a", TypeId::Int64},
                             {"mean_a", TypeId::Float64},
                             {"min_b", TypeId::Float64},
                             {"max_b", TypeId::Float64}});
        check_matches_collect(lf);
    }

    TEST_CASE("data-dependent ops report an empty schema, not a guess") {
        LazyFrame base = LazyFrame::scan(src(basic_frame()));
        CHECK(base.pivot("cat", "cat", "a").output_schema().fields.empty());
        CHECK(base.to_dummies("cat").output_schema().fields.empty());
        CHECK(base.describe().output_schema().fields.empty());
    }

    TEST_CASE("output_schema over a chain still matches collect()") {
        LazyFrame lf = LazyFrame::scan(src(basic_frame()))
                           .filter(col(0) > std::int64_t{0})
                           .with_column("d", col(0) * col(1))
                           .sort_by("d", true)
                           .head(3);
        check_matches_collect(lf);
    }

    TEST_CASE(
        "group_by types Var/Std/Skew/Kurt/SumSq/CountValid/Pct/Hist as "
        "Float64/Int64/nested") {
        LazyFrame lf =
            LazyFrame::scan(src(mixed_frame()))
                .group_by("cat", {GroupAgg{Agg::Var, "a", "var_a"},
                                  GroupAgg{Agg::Std, "a", "std_a"},
                                  GroupAgg{Agg::Skew, "a", "skew_a"},
                                  GroupAgg{Agg::Kurt, "a", "kurt_a"},
                                  GroupAgg{Agg::SumSq, "a", "sumsq_a"},
                                  GroupAgg{Agg::CountValid, "a", "cv_a"},
                                  GroupAgg{Agg::Pct, "a", "p50_a", 0.5},
                                  GroupAgg{Agg::Hist, "a", "hist_a"}});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 9);
        check_scalar_fields(s, 1,
                            {{"var_a", TypeId::Float64},
                             {"std_a", TypeId::Float64},
                             {"skew_a", TypeId::Float64},
                             {"kurt_a", TypeId::Float64},
                             {"sumsq_a", TypeId::Float64},
                             {"cv_a", TypeId::Int64},
                             {"p50_a", TypeId::Float64}});
        CHECK(s.fields[8] ==
              Field{"hist_a",
                    list_of(struct_of(
                        {Field{"lo", scalar(TypeId::Float64), true},
                         Field{"hi", scalar(TypeId::Float64), true},
                         Field{"count", scalar(TypeId::Uint64), true}})),
                    true});
        check_matches_collect(lf);
    }

    TEST_CASE(
        "group_by types First/Last from the value column, Int64 widened and "
        "String passed through") {
        LazyFrame lf =
            LazyFrame::scan(src(mixed_frame()))
                .group_by("cat", {GroupAgg{Agg::First, "a", "first_a"},
                                  GroupAgg{Agg::Last, "a", "last_a"},
                                  GroupAgg{Agg::First, "s", "first_s"},
                                  GroupAgg{Agg::Last, "s", "last_s"}});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 5);
        check_scalar_fields(s, 1,
                            {{"first_a", TypeId::Int64},
                             {"last_a", TypeId::Int64},
                             {"first_s", TypeId::String},
                             {"last_s", TypeId::String}});
        check_matches_collect(lf);
    }

    TEST_CASE("group_by types ArgMax/ArgMin/BitOr/Distinct/SetUnion") {
        LazyFrame lf =
            LazyFrame::scan(src(mixed_frame()))
                .group_by("cat",
                          {GroupAgg{Agg::ArgMax, "s", "argmax_s", 0, "b"},
                           GroupAgg{Agg::ArgMin, "s", "argmin_s", 0, "b"},
                           GroupAgg{Agg::BitOr, "a", "bitor_a"},
                           GroupAgg{Agg::Distinct, "s", "distinct_s", 4},
                           GroupAgg{Agg::SetUnion, "s", "setunion_s"}});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 6);
        check_scalar_fields(s, 1,
                            {{"argmax_s", TypeId::String},
                             {"argmin_s", TypeId::String},
                             {"bitor_a", TypeId::Uint64},
                             {"distinct_s", TypeId::Int64},
                             {"setunion_s", TypeId::String}});
        check_matches_collect(lf);
    }

    TEST_CASE(
        "group_by types the list-valued aggregates ListSorted/TopK/BottomK/"
        "ApproxTopK/Sample") {
        LazyFrame lf =
            LazyFrame::scan(src(mixed_frame()))
                .group_by("cat",
                          {GroupAgg{Agg::ListSorted, "s", "list_s", 0, "b"},
                           GroupAgg{Agg::TopK, "s", "topk_s", 2, "b"},
                           GroupAgg{Agg::BottomK, "s", "bottomk_s", 2, "b"},
                           GroupAgg{Agg::ApproxTopK, "s", "approxtopk_s", 3},
                           GroupAgg{Agg::Sample, "s", "sample_s", 2}});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 6);
        CHECK(s.fields[1] ==
              Field{"list_s", list_of(scalar(TypeId::String)), true});
        CHECK(s.fields[2] ==
              Field{"topk_s", list_of(scalar(TypeId::String)), true});
        CHECK(s.fields[3] ==
              Field{"bottomk_s", list_of(scalar(TypeId::String)), true});
        CHECK(s.fields[4] ==
              Field{"approxtopk_s",
                    list_of(struct_of(
                        {Field{"value", scalar(TypeId::String), true},
                         Field{"count", scalar(TypeId::Uint64), true}})),
                    true});
        CHECK(s.fields[5] ==
              Field{"sample_s", list_of(scalar(TypeId::String)), true});
        check_matches_collect(lf);
    }

    TEST_CASE("a set_union of a column with no type claims none") {
        const DataFrame parts[] = {
            test_types::frame({"k", "v"}, i64({1, 2}), untyped_nulls(2)),
            test_types::frame({"k", "v"}, i64({1, 2}), f64({0.5, 1.5}))};
        const LazyFrame lf =
            LazyFrame::scan(
                dstd::make_shared<test_types::UntypedSource>(parts, 2))
                .group_by("k", {GroupAgg{Agg::SetUnion, "v", "s", 1}});
        CHECK(lf.output_schema().fields[1].type == scalar(TypeId::Unknown));
        const DataFrame got = dftu_utils_test::ok(lf.collect().get());
        CHECK(got.columns[1].data_type() == list_of(scalar(TypeId::Float64)));
    }

    TEST_CASE("a window and an ordered join type what they append") {
        const DataFrame df = basic_frame();
        const dstd::Vector<dstd::String> by{"cat"};
        const LazyFrame lf = LazyFrame::scan(src(basic_frame()));
        for (const char* v : {"a", "b"})
            for (const dftu_window_func f :
                 {DFTU_WINDOW_ROW_NUMBER, DFTU_WINDOW_PERCENT_RANK,
                  DFTU_WINDOW_LAG, DFTU_WINDOW_RUNNING_SUM, DFTU_WINDOW_DELTA,
                  DFTU_WINDOW_FRAME_SUM, DFTU_WINDOW_FRAME_MIN,
                  DFTU_WINDOW_FRAME_MEAN, DFTU_WINDOW_FRAME_COUNT}) {
                CAPTURE(static_cast<int>(f));
                dftu_window_spec s{};
                s.func = f;
                s.value = v;
                s.out = "out";
                if (f == DFTU_WINDOW_LAG) s.param.offset = 1;
                const char* part[] = {"cat"};
                const char* order[] = {"a"};
                OpArgs args;
                args.strlist(1, part)
                    .strlist(2, dstd::Span<const char* const>(order))
                    .winlist(3, dstd::Span<const dftu_window_spec>(&s, 1));
                const LazyFrame plan = lf.frame_op(
                    "dftu.frame.window", args, {},
                    dstd::Vector<dstd::String>{"a", "b", "cat", "out"});
                CHECK(plan.output_schema().fields[3].type.id !=
                      TypeId::Unknown);
                check_matches_collect(plan);
            }
    }

    TEST_CASE("group_by types the co-moment aggregates as Float64") {
        LazyFrame lf =
            LazyFrame::scan(src(mixed_frame()))
                .group_by(
                    "cat",
                    {GroupAgg{Agg::Corr, "b", "corr_ab", 0, "a"},
                     GroupAgg{Agg::CovarPop, "b", "covpop_ab", 0, "a"},
                     GroupAgg{Agg::CovarSamp, "b", "covsamp_ab", 0, "a"},
                     GroupAgg{Agg::RegrSlope, "b", "slope_ab", 0, "a"},
                     GroupAgg{Agg::RegrIntercept, "b", "intercept_ab", 0, "a"},
                     GroupAgg{Agg::RegrR2, "b", "r2_ab", 0, "a"}});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 7);
        for (std::size_t i = 1; i < s.fields.size(); ++i)
            CHECK(s.fields[i].type == scalar(TypeId::Float64));
        check_matches_collect(lf);
    }

    TEST_CASE("group_by types the occupancy aggregates as Float64") {
        LazyFrame lf =
            LazyFrame::scan(src(mixed_frame()))
                .group_by("cat",
                          {GroupAgg{Agg::Busy, "ts", "busy", 0, "dur"},
                           GroupAgg{Agg::Concurrency, "ts", "conc", 0, "dur"},
                           GroupAgg{Agg::Utilization, "ts", "util", 0, "dur"},
                           GroupAgg{Agg::Active, "ts", "active", 0, "dur"}});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 5);
        for (std::size_t i = 1; i < s.fields.size(); ++i)
            CHECK(s.fields[i].type == scalar(TypeId::Float64));
        check_matches_collect(lf);
    }

    TEST_CASE(
        "group_by reads a Decimal128 value as Float64 and widens a Timestamp "
        "sum to Int64") {
        DataFrame df = test_types::frame(
            {"cat", "dec", "ts"},
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"x", "x", "y"})),
            make_decimal128(
                dftu_utils_test::span_of<std::int64_t>({100, 200, 300}), 38, 9),
            make_timestamp(dftu_utils_test::span_of<std::int64_t>({1, 2, 3}),
                           TimeUnit::Micro, "America/Chicago"));
        LazyFrame lf =
            LazyFrame::scan(src(std::move(df)))
                .group_by("cat", {GroupAgg{Agg::Sum, "dec", "sum_dec"},
                                  GroupAgg{Agg::First, "dec", "first_dec"},
                                  GroupAgg{Agg::Sum, "ts", "sum_ts"},
                                  GroupAgg{Agg::First, "ts", "first_ts"}});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 5);
        // A Decimal128 is folded as Float64, as a Series reduction promotes
        // it; a Timestamp keeps its unit and zone under First and widens to
        // Int64 under Sum.
        check_scalar_fields(s, 1,
                            {{"sum_dec", TypeId::Float64},
                             {"first_dec", TypeId::Float64},
                             {"sum_ts", TypeId::Int64}});
        CHECK(s.fields[4] ==
              Field{"first_ts", timestamp(TimeUnit::Micro, "America/Chicago"),
                    true});
        check_matches_collect(lf);
    }

    TEST_CASE(
        "group_by keeps a temporal column's type under min/max/first/last") {
        DataFrame df;
        df.names =
            dstd::make_shared_strings({"cat", "ts", "d32", "d64", "dur"});
        add_cat_ts_d32(df);
        df.columns.push_back(
            make_date64(dftu_utils_test::span_of<std::int64_t>({1, 2, 3, 4})));
        df.columns.push_back(
            make_duration(dftu_utils_test::span_of<std::int64_t>({1, 2, 3, 4}),
                          TimeUnit::Milli));
        LazyFrame lf =
            LazyFrame::scan(src(std::move(df)))
                .group_by("cat", {GroupAgg{Agg::Max, "ts", "max_ts"},
                                  GroupAgg{Agg::Min, "d32", "min_d32"},
                                  GroupAgg{Agg::First, "d64", "first_d64"},
                                  GroupAgg{Agg::Last, "dur", "last_dur"},
                                  GroupAgg{Agg::Sum, "dur", "sum_dur"},
                                  GroupAgg{Agg::Mean, "ts", "mean_ts"},
                                  GroupAgg{Agg::Count, "", "n"}});
        Schema s = lf.output_schema();
        REQUIRE(s.fields.size() == 8);
        CHECK(s.fields[0] == Field{"cat", scalar(TypeId::String), true});
        CHECK(s.fields[1].type == timestamp(TimeUnit::Nano, "UTC"));
        CHECK(s.fields[2].type == scalar(TypeId::Date32));
        CHECK(s.fields[3].type == scalar(TypeId::Date64));
        CHECK(s.fields[4].type == duration_of(TimeUnit::Milli));
        CHECK(s.fields[5].type == duration_of(TimeUnit::Milli));
        CHECK(s.fields[6].type == timestamp(TimeUnit::Nano, "UTC"));
        CHECK(s.fields[7].type == scalar(TypeId::Int64));
        check_matches_collect(lf);
    }

    TEST_CASE(
        "the reduce shortcut takes the temporal columns an aggregate "
        "keeps in their type") {
        DataFrame df;
        df.names = dstd::make_shared_strings({"cat", "ts", "d32", "dur", "s"});
        add_cat_ts_d32(df);
        df.columns.push_back(
            make_duration(dftu_utils_test::span_of<std::int64_t>({1, 2, 3, 4}),
                          TimeUnit::Milli));
        df.columns.push_back(Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"a", "b", "c", "d"})));
        LazyFrame lf = LazyFrame::scan(src(std::move(df)));
        auto names = [&](Agg agg) {
            dstd::Vector<dstd::String> out;
            for (const GroupAgg& a : dftu_utils_test::ok(
                     lf.reduce_specs(agg, dstd::Vector<dstd::String>{"cat"})))
                out.push_back(a.out);
            return out;
        };
        using Names = dstd::Vector<dstd::String>;
        CHECK(names(Agg::Max) == Names{"ts", "d32", "dur"});
        CHECK(names(Agg::Min) == Names{"ts", "d32", "dur"});
        CHECK(names(Agg::Sum) == Names{"dur"});
        CHECK(names(Agg::Mean) == Names{"ts", "dur"});
        CHECK(names(Agg::First) == Names{"ts", "d32", "dur", "s"});
        check_matches_collect(lf.group_by(
            "cat",
            dftu_utils_test::ok(lf.reduce_specs(
                Agg::Max, dftu_utils_test::span_of<dstd::String>({"cat"})))));
    }
}

TEST_CASE("names_repeat: whether the output of a plan has a name twice") {
    using Names = dstd::Vector<dstd::String>;
    const LazyFrame lf = LazyFrame::scan(src(basic_frame()));
    CHECK_FALSE(lf.names_repeat());
    CHECK_FALSE(lf.head(2).drop({"b"}).names_repeat());
    const LazyFrame twice = lf.rename(Names{"a", "a", "cat"});
    CHECK(twice.names_repeat());
    CHECK(twice.head(2).with_row_index("m").names_repeat());
    CHECK(twice.reverse().slice(0, 1).names_repeat());
    CHECK_FALSE(twice.drop({"a"}).names_repeat());
    CHECK_FALSE(twice.select(Names{"cat", "a"}).names_repeat());
    CHECK(twice.select(Names{"cat", "cat"}).names_repeat());
    CHECK_FALSE(twice.rename(Names{"a", "b", "cat"}).names_repeat());
    const LazyFrame joined = lf.join(lf, {"a"}, {"a"});
    CHECK_FALSE(joined.names_repeat());
    CHECK(joined.join(lf, {"a"}, {"a"}).tail(1).names_repeat());

    // The first look settles a plan, and the steps after it start from there.
    const LazyFrame settled = joined.head(2);
    CHECK_FALSE(settled.names_repeat());
    CHECK_FALSE(settled.names_repeat());
    CHECK_FALSE(settled.tail(1).names_repeat());
    CHECK(settled.rename(Names{"a", "a", "b", "c", "d"}).names_repeat());
    CHECK(settled.join(lf, {"a"}, {"a"}).names_repeat());
    CHECK(settled.with_row_index("a").names_repeat());

    const LazyFrame source = LazyFrame::scan(
        src(test_types::frame({"a", "a"}, i64({1, 2}), i64({3, 4}))));
    CHECK(source.names_repeat());
    CHECK(source.tail(1).names_repeat());
    CHECK_FALSE(source.drop({"a"}).names_repeat());
}
