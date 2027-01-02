// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/expr_ok.h>
#include <dataframe/frame_values.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>

#include <cstdint>
#include <stdexcept>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;
using test_types::untyped_nulls;

namespace {

// infer_type must agree with what dftu_utils_test::eval_ok() actually produces,
// for every op it covers: build one input column per `input_types` (values are
// irrelevant), evaluate `root` for real, and compare its DataType to
// infer_type's answer.
void check_matches_eval(const Expr& root, dstd::Vector<DataType> input_types) {
    dstd::Vector<Series> cols;
    cols.reserve(input_types.size());
    for (const DataType& dt : input_types) {
        switch (dt.id) {
            case TypeId::Int64:
                cols.push_back(Series::flat_i64(
                    dstd::Vector<std::int64_t>{1, 2, 3}.data(), 3));
                break;
            case TypeId::Float64:
                cols.push_back(Series::flat_f64(
                    dstd::Vector<double>{1.0, 2.0, 3.0}.data(), 3));
                break;
            case TypeId::String:
                cols.push_back(
                    Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                        {"Ab", "Cd", "Ef"})));
                break;
            case TypeId::Bool: {
                dstd::Vector<std::uint8_t> bits{0b101};
                cols.push_back(Series::flat(TypeId::Bool, bits.data(), 3));
                break;
            }
            case TypeId::Decimal128:
            case TypeId::Decimal256:
                cols.push_back(test_types::make_decimal(
                    dt.id, dftu_utils_test::span_of<std::int64_t>({1, 2, 3}),
                    38, 0));
                break;
            default:
                if (!is_arithmetic_type(dt.id))
                    FAIL("unsupported type in check_matches_eval helper");
                cols.push_back(
                    Series::flat_i64(dstd::Vector<std::int64_t>{1, 2, 3}.data(),
                                     3)
                        .cast(dt.id));
                break;
        }
    }
    dstd::Vector<const Series*> ptrs;
    for (const Series& c : cols) ptrs.push_back(&c);

    DataType inferred = dftu_utils_test::infer_type_ok(root, input_types);
    Series result = dftu_utils_test::eval_ok(root, ptrs);
    CHECK(inferred == result.data_type());
}

}  // namespace

TEST_SUITE("expr infer_type") {
    TEST_CASE("bare column reference reports the full input DataType") {
        DataType ts = timestamp(TimeUnit::Micro, "UTC");
        DataType out = dftu_utils_test::infer_type_ok(
            col(0),
            dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                {ts}));
        CHECK(out == ts);

        DataType dec = decimal128(38, 9);
        CHECK(
            dftu_utils_test::infer_type_ok(
                col(0),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {dec})) == dec);
    }

    TEST_CASE("arithmetic: int+int stays Int64, any float widens to Float64") {
        check_matches_eval(col(0) + col(1),
                           {scalar(TypeId::Int64), scalar(TypeId::Int64)});
        check_matches_eval(col(0) + col(1),
                           {scalar(TypeId::Int64), scalar(TypeId::Float64)});
        check_matches_eval(col(0) / col(1),
                           {scalar(TypeId::Int64), scalar(TypeId::Int64)});
    }

    TEST_CASE("comparison and logical ops report Bool") {
        check_matches_eval(col(0) > std::int64_t{1}, {scalar(TypeId::Int64)});
        check_matches_eval(
            (col(0) > std::int64_t{1}) & (col(0) < std::int64_t{3}),
            {scalar(TypeId::Int64)});
        check_matches_eval(~(col(0) > std::int64_t{1}),
                           {scalar(TypeId::Int64)});
    }

    TEST_CASE("cast reports the requested target type") {
        DataType out = dftu_utils_test::infer_type_ok(
            expr_cast(TypeId::Float64, col(0)),
            dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                {scalar(TypeId::Int64)}));
        CHECK(out == scalar(TypeId::Float64));
        check_matches_eval(expr_cast(TypeId::Float64, col(0)),
                           {scalar(TypeId::Int64)});
    }

    TEST_CASE("lower reports String") {
        check_matches_eval(expr_lower(col(0)), {scalar(TypeId::String)});
    }

    TEST_CASE(
        "prim reports Int64, unary keeps or widens as "
        "dftu_utils_test::eval_ok() does") {
        check_matches_eval(expr_prim(PrimOp::Ilog2, col(0)),
                           {scalar(TypeId::Int64)});
        check_matches_eval(expr_unary(UnaryOp::Abs, col(0)),
                           {scalar(TypeId::Int64)});
        check_matches_eval(expr_unary(UnaryOp::Sqrt, col(0)),
                           {scalar(TypeId::Int64)});
        check_matches_eval(expr_unary(UnaryOp::IsNan, col(0)),
                           {scalar(TypeId::Float64)});
    }

    TEST_CASE("clip and fillna keep the TypeId but not nested parameters") {
        // alloc_like() (elementwise.cpp) copies only the TypeId, so these
        // kernels drop a Duration's time_unit; infer_type matches that.
        DataType dur = duration_of(TimeUnit::Nano);
        Scalar lo = to_scalar(std::int64_t{0});
        Scalar hi = to_scalar(std::int64_t{100});
        CHECK(
            dftu_utils_test::infer_type_ok(
                expr_clip(col(0), lo, hi),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {dur})) == scalar(TypeId::Duration));
        CHECK(
            dftu_utils_test::infer_type_ok(
                expr_fillna(col(0), lo),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {dur})) == scalar(TypeId::Duration));
    }

    TEST_CASE("an Unknown input column propagates Unknown, not a guess") {
        DataType unk = scalar(TypeId::Unknown);
        CHECK(
            dftu_utils_test::infer_type_ok(
                col(0),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {unk}))
                .id == TypeId::Unknown);
        CHECK(
            dftu_utils_test::infer_type_ok(
                col(0) + col(1),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {scalar(TypeId::Int64), unk}))
                .id == TypeId::Unknown);
        CHECK(
            dftu_utils_test::infer_type_ok(
                expr_str_replace_col(col(0), col(1), col(2)),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {scalar(TypeId::String), scalar(TypeId::String), unk}))
                .id == TypeId::Unknown);
        CHECK(
            dftu_utils_test::infer_type_ok(
                col(0) > std::int64_t{1},
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {unk}))
                .id == TypeId::Unknown);
        CHECK(
            dftu_utils_test::infer_type_ok(
                expr_lower(col(0)),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {unk}))
                .id == TypeId::Unknown);
    }

    TEST_CASE("a constant is a column of its type") {
        CHECK(
            dftu_utils_test::infer_type_ok(
                lit(std::int64_t{1}),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {scalar(TypeId::Int64)}))
                .id == TypeId::Int64);
        CHECK(
            dftu_utils_test::infer_type_ok(
                lit(2.5),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {scalar(TypeId::Int64)}))
                .id == TypeId::Float64);
    }

    TEST_CASE("malformed expressions are refused, matching eval()'s contract") {
        CHECK(
            dftu_utils_test::is_invalid(dftracer::utils::dataframe::infer_type(
                col(5),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {scalar(TypeId::Int64)}))));
        CHECK(
            dftu_utils_test::is_invalid(dftracer::utils::dataframe::infer_type(
                expr_lower(col(0)),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {scalar(TypeId::Int64)}))));
    }

    TEST_CASE("an int literal past the column's range is refused") {
        CHECK(
            dftu_utils_test::is_invalid(dftracer::utils::dataframe::infer_type(
                col(0) + lit(std::int64_t{4294967296}),
                dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
                    {scalar(TypeId::Uint32)}))));
    }

    TEST_CASE("arithmetic declares the type the kernel gives") {
        const auto t = [](TypeId id) { return scalar(id); };
        check_matches_eval(col(0) + lit(std::int64_t{1}), {t(TypeId::Bool)});
        check_matches_eval(col(0) * lit(std::int64_t{2}), {t(TypeId::Bool)});
        check_matches_eval(lit(std::int64_t{1}) - col(0), {t(TypeId::Bool)});
        check_matches_eval(col(0) + lit(std::int64_t{1}),
                           {t(TypeId::Decimal128)});
        check_matches_eval(col(0) * col(1),
                           {t(TypeId::Decimal256), t(TypeId::Decimal256)});
        struct Pair {
            bool div;
            TypeId a;
            TypeId b;
        };
        const Pair pairs[] = {{false, TypeId::Int8, TypeId::Int16},
                              {false, TypeId::Int8, TypeId::Float32},
                              {false, TypeId::Uint64, TypeId::Int64},
                              {true, TypeId::Float32, TypeId::Int8},
                              {true, TypeId::Int8, TypeId::Int8},
                              {false, TypeId::Bool, TypeId::Bool}};
        for (const Pair& p : pairs)
            check_matches_eval(p.div ? col(0) / col(1) : col(0) + col(1),
                               {t(p.a), t(p.b)});
        check_matches_eval(col(0) + lit(0.5), {t(TypeId::Int8)});
        CHECK(dftu_utils_test::infer_type_ok(
                  col(0) + col(1), dftu_utils_test::span_of<DataType>(
                                       {t(TypeId::Int8), t(TypeId::Int16)}))
                  .id == TypeId::Int16);
        CHECK(dftu_utils_test::infer_type_ok(
                  col(0) + col(1), dftu_utils_test::span_of<DataType>(
                                       {t(TypeId::Uint64), t(TypeId::Int64)}))
                  .id == TypeId::Float64);
    }

    TEST_CASE("a cast to the column's own temporal type keeps its unit") {
        const DataType ns = timestamp(TimeUnit::Nano, "UTC");
        CHECK(dftu_utils_test::infer_type_ok(
                  expr_cast(TypeId::Timestamp, col(0)),
                  dftu_utils_test::span_of<DataType>({ns})) == ns);
        const DataType d = duration_of(TimeUnit::Nano);
        CHECK(dftu_utils_test::infer_type_ok(
                  expr_cast(TypeId::Timestamp, col(0)) + col(1),
                  dftu_utils_test::span_of<DataType>({ns, d})) == ns);
    }

    TEST_CASE("coalesce takes temporal operands of one unit and timezone") {
        const DataType us = timestamp(TimeUnit::Micro, "UTC");
        const DataType ns = timestamp(TimeUnit::Nano, "UTC");
        const auto types = [](std::initializer_list<DataType> t) {
            return dstd::Vector<DataType>(t);
        };
        const Expr both[] = {col(0), col(1)};
        const dstd::Vector<DataType> same = types({us, us});
        CHECK(dftu_utils_test::infer_type_ok(expr_coalesce(both), same) == us);
        for (const dstd::Vector<DataType>& bad :
             {types({us, ns}), types({us, timestamp(TimeUnit::Micro)}),
              types({us, scalar(TypeId::Int64)})})
            CHECK_FALSE(infer_type(expr_coalesce(both), bad).has_value());
    }

    TEST_CASE("select refuses a temporal arm with a float arm") {
        const DataType us = timestamp(TimeUnit::Micro, "UTC");
        const dstd::Vector<DataType> types = {scalar(TypeId::Bool), us,
                                              scalar(TypeId::Float64)};
        CHECK_FALSE(
            infer_type(expr_select(col(0), col(1), col(2)), types).has_value());
        CHECK_FALSE(infer_type(expr_select(col(0), col(1), lit(2.5)), types)
                        .has_value());
        CHECK(dftu_utils_test::infer_type_ok(
                  expr_select(col(0), col(1), col(1)), types) == us);
    }

    TEST_CASE("a default over a block of nulls is read as a column") {
        const Series nulls = untyped_nulls(3);
        const Series* const in[] = {&nulls};
        const Expr parts[] = {col(0), expr_lit(std::int64_t{5})};
        const auto check = [&](const Expr& root, TypeId type,
                               std::int64_t want) {
            const Series out = dftu_utils_test::eval_ok(root, in);
            REQUIRE(out.type() == type);
            REQUIRE(out.length() == 3);
            const Series ints = out.cast(TypeId::Int64);
            for (std::int64_t r = 0; r < 3; ++r) {
                CHECK_FALSE(ints.is_null(r));
                CHECK(ints.data<std::int64_t>()[r] == want);
            }
        };
        // A query over such a block folds the default to its literal.
        for (const Expr& five : {expr_coalesce(parts), parts[1]}) {
            check(five, TypeId::Int64, 5);
            check(five > std::int64_t{3}, TypeId::Bool, 1);
            check(expr_is_null(five), TypeId::Bool, 0);
            check(expr_is_null(five, false), TypeId::Bool, 1);
            check(five + expr_lit(std::int64_t{1}), TypeId::Int64, 6);
            check((five > std::int64_t{3}) & (five < std::int64_t{9}),
                  TypeId::Bool, 1);
            check(expr_select(five > std::int64_t{3}, five, col(0)),
                  TypeId::Int64, 5);
        }
    }
}
