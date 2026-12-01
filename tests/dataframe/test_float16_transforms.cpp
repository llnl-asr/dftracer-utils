// SPDX-License-Identifier: MIT
// A Float16 column through the running scans and the group transforms: the
// Series scans round each step to binary16, as numpy's float16 accumulate
// does, and a group transform keeps the width pandas keeps.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

// A Float16 column holding the half value of each number in `f`.
Series halves(dstd::Span<const float> f) {
    dstd::Vector<std::uint16_t> bits(f.size());
    for (std::size_t i = 0; i < f.size(); ++i) bits[i] = float_to_half(f[i]);
    return Series::flat(TypeId::Float16, bits.data(),
                        static_cast<std::int64_t>(bits.size()));
}

std::uint16_t bits_at(const Series& s, std::int64_t i) {
    return s.data<std::uint16_t>()[i];
}

float half_at(const Series& s, std::int64_t i) {
    return half_to_float(bits_at(s, i));
}

DataFrame transform(const DataFrame& df, GroupwiseOp op,
                    RankMethod method = RankMethod::Average,
                    bool ascending = true) {
    const dstd::Vector<dstd::String> keys = {"g"};
    auto plan = df.lazy().group_by(keys).transform(op, 0, method, ascending);
    REQUIRE(plan);
    return test_types::run(plan->collect());
}

}  // namespace

TEST_CASE("a Float16 running sum rounds each step to binary16") {
    // 2048 + 1 rounds back to 2048 at every step; a sum carried in a wider
    // float and rounded once at the end gives 2050 and 2052 instead.
    const float values[] = {2048.0f, 1.0f, 1.0f, 1.0f};
    const Series s = halves(values);
    const Series out = s.cumsum();
    REQUIRE(out.type() == TypeId::Float16);
    for (std::int64_t i = 0; i < 4; ++i) CHECK(half_at(out, i) == 2048.0f);
    CHECK(out.null_count() == 0);
}

TEST_CASE("a Float16 running product rounds each step to binary16") {
    // The carried product is 21.25 in float32 and 21.234375 rounded each step.
    const float values[] = {2.046875f, 3.802734375f, 0.57666015625f,
                            3.794921875f, 1.2470703125f};
    const Series s = halves(values);
    const Series out = s.cum_prod();
    REQUIRE(out.type() == TypeId::Float16);
    CHECK(half_at(out, 3) == 17.03125f);
    CHECK(half_at(out, 4) == 21.234375f);
}

TEST_CASE("a Float16 running extreme orders by value, not by bit pattern") {
    // -2 has the larger bit pattern, so a compare of the raw halves takes it as
    // the maximum.
    const float values[] = {-2.0f, 1.0f, -0.5f};
    const Series s = halves(values);
    const Series hi = s.cummax();
    const Series lo = s.cummin();
    REQUIRE(hi.type() == TypeId::Float16);
    REQUIRE(lo.type() == TypeId::Float16);
    CHECK(half_at(hi, 0) == -2.0f);
    CHECK(half_at(hi, 1) == 1.0f);
    CHECK(half_at(hi, 2) == 1.0f);
    CHECK(half_at(lo, 0) == -2.0f);
    CHECK(half_at(lo, 1) == -2.0f);
    CHECK(half_at(lo, 2) == -2.0f);
}

TEST_CASE("a Float16 running scan skips a null and keeps the row null") {
    const std::uint16_t bits[3] = {float_to_half(1.0f), 0, float_to_half(4.0f)};
    // Rows 0 and 2 are present, row 1 is null.
    const dstd::Vector<std::uint8_t> valid = {0b101};
    const Series s = Series::flat(TypeId::Float16, bits, 3, valid.data());
    const Series out = s.cumsum();
    REQUIRE(out.type() == TypeId::Float16);
    CHECK(half_at(out, 0) == 1.0f);
    CHECK(out.is_null(1));
    CHECK(half_at(out, 2) == 5.0f);
    CHECK(out.null_count() == 1);
}

TEST_CASE("a Float16 diff rounds its one subtraction to binary16") {
    const float exact_values[] = {2048.0f, 1.0f, 0.0f};
    const Series out = halves(exact_values).diff();
    REQUIRE(out.type() == TypeId::Float16);
    CHECK(out.is_null(0));
    CHECK(half_at(out, 1) == -2047.0f);
    CHECK(half_at(out, 2) == -1.0f);
    CHECK(out.null_count() == 1);
    // 0.0001 - 1024 is -1023.9999, which binary16 rounds to -1024.
    const float rounds_values[] = {1024.0f, 0.0001f};
    const Series rounds = halves(rounds_values);
    CHECK(half_at(rounds.diff(), 1) == -1024.0f);
}

TEST_CASE("a Float16 pct change rounds the ratio and its minus one") {
    // c / o rounds to binary16 first: 1/3 is 0.33325, and 0.33325 - 1 rounds to
    // -0.666992. A ratio carried in float32 gives -0.666504 instead.
    const float values[] = {3.0f, 1.0f, 7.0f};
    const Series s = halves(values);
    const Series out = s.pct_change();
    REQUIRE(out.type() == TypeId::Float16);
    CHECK(out.is_null(0));
    CHECK(bits_at(out, 1) == float_to_half(-0.6669921875f));
    CHECK(half_at(out, 2) == 6.0f);
}

TEST_CASE("every group transform takes a Float16 column") {
    const float values[] = {1.0f, 2.0f, 4.0f, 8.0f};
    const dstd::Vector<std::int64_t> g = {1, 1, 2, 2};
    const DataFrame df = test_types::frame(
        {"g", "v"}, Series::flat_i64(g.data(), 4), halves(values));

    // pandas sums and multiplies in float32 and keeps float32 where float16
    // would change a value, so those two give Float32 here.
    const struct {
        GroupwiseOp op;
        TypeId type;
        dstd::Optional<float> want[4];
    } cases[] = {
        {GroupwiseOp::CumSum, TypeId::Float32, {1.0f, 3.0f, 4.0f, 12.0f}},
        {GroupwiseOp::CumProd, TypeId::Float32, {1.0f, 2.0f, 4.0f, 32.0f}},
        {GroupwiseOp::CumMax, TypeId::Float16, {1.0f, 2.0f, 4.0f, 8.0f}},
        {GroupwiseOp::CumMin, TypeId::Float16, {1.0f, 1.0f, 4.0f, 4.0f}},
        {GroupwiseOp::Diff,
         TypeId::Float16,
         {dstd::nullopt, 1.0f, dstd::nullopt, 4.0f}},
        {GroupwiseOp::PctChange,
         TypeId::Float16,
         {dstd::nullopt, 1.0f, dstd::nullopt, 1.0f}},
    };
    for (const auto& c : cases) {
        INFO("op " << static_cast<int>(c.op));
        const DataFrame frame = transform(df, c.op);
        const Series& out = frame.columns[0];
        REQUIRE(out.type() == c.type);
        for (std::int64_t i = 0; i < 4; ++i) {
            if (!c.want[i])
                CHECK(out.is_null(i));
            else if (c.type == TypeId::Float32)
                CHECK(out.data<float>()[i] == *c.want[i]);
            else
                CHECK(half_at(out, i) == *c.want[i]);
        }
    }

    // pandas ranks a float16 column as float64.
    const DataFrame ranked = transform(df, GroupwiseOp::Rank);
    const Series& r = ranked.columns[0];
    REQUIRE(r.type() == TypeId::Float64);
    CHECK(r.data<double>()[0] == 1.0);
    CHECK(r.data<double>()[1] == 2.0);
    CHECK(r.data<double>()[2] == 1.0);
    CHECK(r.data<double>()[3] == 2.0);
}

TEST_CASE("a group transform keeps the Float16 column beside an Int64 one") {
    const float values[] = {1.5f, 2.5f, 3.5f, 4.5f};
    const dstd::Vector<std::int64_t> g = {1, 1, 2, 2};
    const dstd::Vector<std::int64_t> i = {1, 2, 3, 4};
    const DataFrame df =
        test_types::frame({"g", "f", "i"}, Series::flat_i64(g.data(), 4),
                          halves(values), Series::flat_i64(i.data(), 4));

    const DataFrame out = transform(df, GroupwiseOp::CumMax);
    REQUIRE(out.columns.size() == 2);
    CHECK(dstd::StringView(out.names[0]) == "f");
    CHECK(dstd::StringView(out.names[1]) == "i");
    CHECK(out.columns[0].type() == TypeId::Float16);
    CHECK(out.columns[1].type() == TypeId::Int64);
    CHECK(half_at(out.columns[0], 3) == 4.5f);
    CHECK(out.columns[1].data<std::int64_t>()[3] == 4);
}
