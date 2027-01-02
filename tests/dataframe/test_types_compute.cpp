// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/group_key_cases.h>
#include <dataframe/series_bit.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/decimal_text.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cmath>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <stdexcept>

// Confirms the new logical types compute, not just round-trip: Float16
// arithmetic computes in Float32 and keeps Float16, reductions promote to
// Float32,
// FixedSizeBinary/Decimal128 compare/sort/group_by/is_in on their exact
// bytes, and Decimal128 arithmetic goes through the documented (lossy)
// Float64 cast.

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

template <class T>
Series column(TypeId type, std::initializer_list<T> values) {
    const dstd::Vector<T> v(values);
    return Series::flat(type, v.data(), static_cast<std::int64_t>(v.size()));
}

void check_float16_group_counts(const std::int64_t* n,
                                const std::uint16_t* bits) {
    int seen_one = 0, seen_zero = 0, seen_nan = 0;
    for (std::int64_t r = 0; r < 3; ++r) {
        const float f = dataframe::half_to_float(bits[r]);
        if (std::isnan(f)) {
            ++seen_nan;
            CHECK(n[r] == 1);
        } else if (f == 0.0f) {
            ++seen_zero;
            CHECK(n[r] == 3);
        } else if (f == 1.0f) {
            ++seen_one;
            CHECK(n[r] == 2);
        } else {
            FAIL("unexpected Float16 group key bits: " << bits[r]);
        }
    }
    CHECK(seen_one == 1);
    CHECK(seen_zero == 1);
    CHECK(seen_nan == 1);
}

Series decimal128_cell(std::int64_t raw, std::int32_t precision,
                       std::int32_t scale) {
    return make_decimal128(dftu_utils_test::span_of<std::int64_t>({raw}),
                           precision, scale);
}

Series decimal256_cell(std::int64_t raw, std::int32_t precision,
                       std::int32_t scale) {
    return make_decimal256(dftu_utils_test::span_of<std::int64_t>({raw}),
                           precision, scale);
}

std::int64_t low_word(const Series& s) {
    std::int64_t v;
    std::memcpy(&v, s.data<std::uint8_t>(), 8);
    return v;
}

void check_decimal_cell(const Series& r, TypeId type, std::int32_t scale,
                        std::int64_t raw) {
    REQUIRE(r.valid());
    CHECK(r.type() == type);
    CHECK(r.data_type().decimal_scale() == scale);
    CHECK(low_word(r) == raw);
}

void check_time_result(const Series& r, TypeId type, TimeUnit unit,
                       std::int64_t first) {
    REQUIRE(r.valid());
    CHECK(r.type() == type);
    CHECK(r.data_type().time_unit() == unit);
    CHECK(r.data<std::int64_t>()[0] == first);
}

struct DecimalOp {
    std::int64_t a_raw;
    std::int32_t a_scale;
    std::int64_t b_raw;
    std::int32_t b_scale;
    std::int32_t precision;
    std::int32_t result_scale;
    std::int64_t result_raw;
};

enum class Arith { Add, Sub, Mul, Div };

Series arith(Arith op, const Series& a, const Series& b) {
    switch (op) {
        case Arith::Add:
            return a.add(b);
        case Arith::Sub:
            return a.sub(b);
        case Arith::Mul:
            return a.mul(b);
        case Arith::Div:
            return a.div(b);
    }
    return Series{};
}

void check_decimal_refused(Arith op, std::int64_t a_raw, std::int32_t a_scale,
                           std::int64_t b_raw, std::int32_t b_scale,
                           std::int32_t precision) {
    const Series a = decimal128_cell(a_raw, precision, a_scale);
    const Series b = decimal128_cell(b_raw, precision, b_scale);
    CHECK_FALSE(arith(op, a, b).valid());
}

void check_decimal_op(TypeId type, Arith op, const DecimalOp& c) {
    const auto cell = [&](std::int64_t raw, std::int32_t scale) {
        return type == TypeId::Decimal128
                   ? decimal128_cell(raw, c.precision, scale)
                   : decimal256_cell(raw, c.precision, scale);
    };
    const Series a = cell(c.a_raw, c.a_scale);
    const Series b = cell(c.b_raw, c.b_scale);
    REQUIRE(a.valid());
    REQUIRE(b.valid());
    check_decimal_cell(arith(op, a, b), type, c.result_scale, c.result_raw);
}

Series decimal_keys(TypeId type, dstd::Span<const std::int64_t> raw,
                    std::int32_t precision, std::int32_t scale) {
    return type == TypeId::Decimal128 ? make_decimal128(raw, precision, scale)
                                      : make_decimal256(raw, precision, scale);
}

void check_decimal_group_by(TypeId type, dstd::StringView what,
                            std::int64_t width, std::int32_t precision,
                            std::int32_t scale) {
    Series keys = decimal_keys(
        type,
        dftu_utils_test::span_of<std::int64_t>({100, 300, 100, 500, 300, 100}),
        precision, scale);
    DataFrame grouped = count_by_key_of_type(keys, 3, type);
    check_decimal_group_counts(grouped, what, width, precision, scale,
                               {{100, 3}, {300, 2}, {500, 1}});
}

void check_decimal_merge(TypeId type, dstd::StringView what, std::int64_t width,
                         std::int32_t precision, std::int32_t scale) {
    Series k1 = decimal_keys(
        type, dftu_utils_test::span_of<std::int64_t>({100, 300, 100}),
        precision, scale);
    Series k2 = decimal_keys(
        type, dftu_utils_test::span_of<std::int64_t>({500, 300, 100}),
        precision, scale);
    DataFrame out = merged_spilled_counts(k1, k2, 3, type);
    check_decimal_group_counts(out, what, width, precision, scale,
                               {{100, 3}, {300, 2}, {500, 1}});
}

Series binary_keys(TypeId type, Cells values) {
    return type == TypeId::Binary ? make_binary(values)
                                  : make_large_binary(values);
}

void check_binary_group_by(TypeId type, dstd::StringView what) {
    Series keys =
        binary_keys(type, {"aaaa", "bbbb", "aaaa", "cccc", "bbbb", "aaaa"});
    DataFrame grouped = count_by_key_of_type(keys, 3, type);
    check_text_group_counts(grouped, what,
                            {{"aaaa", 3}, {"bbbb", 2}, {"cccc", 1}});
}

void check_binary_merge(TypeId type, dstd::StringView what) {
    Series k1 = binary_keys(type, {"aaaa", "bbbb", "aaaa"});
    Series k2 = binary_keys(type, {"cccc", "bbbb", "aaaa"});
    DataFrame out = merged_spilled_counts(k1, k2, 3, type);
    check_text_group_counts(out, what, {{"aaaa", 3}, {"bbbb", 2}, {"cccc", 1}});
}

}  // namespace

TEST_SUITE("dataframe_types_compute") {
    TEST_CASE("decimal text round trips at every scale sign") {
        const auto text_of = [](I128 v, std::int32_t scale) {
            dstd::String out;
            append_decimal128(out, v, scale);
            return out;
        };
        const auto wide_text = [](const Limbs256& v, std::int32_t scale) {
            dstd::String out;
            append_decimal256(out, v, scale);
            CHECK(out.size() <= decimal_text_bytes(true, scale));
            // The library may round a capacity up by a few bytes.
            CHECK(out.capacity() < decimal_text_bytes(true, scale) + 16);
            return out;
        };
        const Limbs256 lowest{0, 0, 0, std::uint64_t{1} << 63};
        const dstd::String digits =
            "5789604461865809771178549250434395392663"
            "4992332820282019728792003956564819968";
        CHECK(wide_text(lowest, 0) == "-" + digits);
        CHECK(wide_text(lowest, -3) == "-" + digits + "000");
        CHECK(wide_text(lowest, 77) == "-0." + digits);
        CHECK(wide_text(lowest, 79) == "-0.00" + digits);
        CHECK(wide_text(Limbs256{}, -1000000).capacity() < 100);
        const I128 max38 = static_cast<I128>(pow10_u128(38) - 1);
        const struct {
            I128 v;
            std::int32_t precision;
            std::int32_t scale;
            const char* text;
        } cases[] = {
            {-1230, 5, 2, "-12.30"},
            {5, 5, 2, "0.05"},
            {0, 5, 2, "0.00"},
            {12, 5, -2, "1200"},
            {0, 5, -2, "0"},
            {-7, 5, 0, "-7"},
            {max38, 38, 0, "99999999999999999999999999999999999999"},
            {-max38, 38, 38, "-0.99999999999999999999999999999999999999"}};
        for (const auto& c : cases) {
            CAPTURE(dstd::StringView(c.text));
            CHECK(text_of(c.v, c.scale) == c.text);
            const auto low = static_cast<U128>(c.v);
            const std::uint64_t sign = c.v < 0 ? ~std::uint64_t{0} : 0;
            CHECK(wide_text({static_cast<std::uint64_t>(low),
                             static_cast<std::uint64_t>(low >> 64), sign, sign},
                            c.scale) == c.text);
            const auto back = parse_decimal128(c.text, c.precision, c.scale);
            REQUIRE(back.has_value());
            CHECK(*back == c.v);
        }
        const struct {
            const char* text;
            std::int32_t scale;
            dstd::Optional<I128> value;
        } parses[] = {{"0.000", -2, I128{0}},       {"1.50", 1, I128{15}},
                      {"1250", -2, dstd::nullopt},  {"1.25", 1, dstd::nullopt},
                      {"100000", 0, dstd::nullopt}, {"1e3", 0, dstd::nullopt},
                      {"+1", 0, dstd::nullopt},     {".5", 1, dstd::nullopt},
                      {"5.", 1, dstd::nullopt}};
        for (const auto& c : parses) {
            CAPTURE(dstd::StringView(c.text));
            CHECK(parse_decimal128(c.text, 5, c.scale) == c.value);
        }
        CHECK(
            text_of(static_cast<I128>(static_cast<U128>(1) << 127), 0).size() ==
            40);
    }

    TEST_CASE("a double narrows to float16 with one rounding") {
        const double tie = 1.0 + std::ldexp(1.0, -11);
        const double nudge = std::ldexp(1.0, -40);
        CHECK(double_to_half(tie) == 0x3C00);
        CHECK(double_to_half(tie + nudge) == 0x3C01);
        CHECK(double_to_half(tie - nudge) == 0x3C00);
        CHECK(double_to_half(-(tie + nudge)) == 0xBC01);
        CHECK(double_to_half(65504.0) == 0x7BFF);
        CHECK(double_to_half(1e300) == 0x7C00);
        CHECK(double_to_half(1.5) == 0x3E00);
    }

    TEST_CASE("Float16 arithmetic computes in Float32 and keeps Float16") {
        Series a =
            make_float16(dftu_utils_test::span_of<float>({1.5f, 2.5f, -3.0f}));
        Series b =
            make_float16(dftu_utils_test::span_of<float>({1.0f, 1.0f, 1.0f}));
        REQUIRE(a.valid());
        REQUIRE(b.valid());

        Series sum = a.add(b);
        REQUIRE(sum.valid());
        CHECK(sum.type() == TypeId::Float16);
        const std::uint16_t* d = sum.data<std::uint16_t>();
        REQUIRE(d != nullptr);
        CHECK(half_to_float(d[0]) == 2.5f);
        CHECK(half_to_float(d[1]) == 3.5f);
        CHECK(half_to_float(d[2]) == -2.0f);
    }

    TEST_CASE("arithmetic takes numpy's result type") {
        const auto type_of = [](TypeId a, TypeId b) {
            Series x = column<std::int64_t>(TypeId::Int64, {1, 2}).cast(a);
            Series y = column<std::int64_t>(TypeId::Int64, {3, 4}).cast(b);
            return x.add(y).type();
        };
        using T = TypeId;
        const T rows[][3] = {{T::Int8, T::Uint8, T::Int16},
                             {T::Int32, T::Uint32, T::Int64},
                             {T::Int64, T::Uint64, T::Float64},
                             {T::Float32, T::Int16, T::Float32},
                             {T::Float32, T::Int32, T::Float64},
                             {T::Float16, T::Int8, T::Float16},
                             {T::Float16, T::Uint16, T::Float32},
                             {T::Bool, T::Int8, T::Int8},
                             {T::Bool, T::Bool, T::Bool}};
        for (const auto& r : rows) {
            INFO("a=" << static_cast<int>(r[0])
                      << " b=" << static_cast<int>(r[1]));
            CHECK(type_of(r[0], r[1]) == r[2]);
        }
    }

    TEST_CASE("integer division of the minimum by -1 wraps as numpy") {
        Series a = column<std::int64_t>(TypeId::Int64, {INT64_MIN, 7, -7});
        Series q = Series{dftu_series_div_scalar(a.handle(), i64(-1))};
        REQUIRE(q.valid());
        CHECK(q.data<std::int64_t>()[0] == INT64_MIN);
        CHECK(q.data<std::int64_t>()[1] == -7);
        Series f = Series{dftu_series_floordiv_scalar(a.handle(), i64(-1), 0)};
        REQUIRE(f.valid());
        CHECK(f.data<std::int64_t>()[0] == INT64_MIN);
        CHECK(f.data<std::int64_t>()[2] == 7);
        Series m = Series{dftu_series_mod_scalar(a.handle(), i64(-1), 0)};
        REQUIRE(m.valid());
        CHECK(m.data<std::int64_t>()[0] == 0);
    }

    TEST_CASE("floordiv, mod and pow keep a narrow column's type and wrap") {
        Series a =
            column<std::int64_t>(TypeId::Int64, {100, -128}).cast(TypeId::Int8);
        Series p = Series{dftu_series_pow_scalar(a.handle(), i64(3), 0)};
        REQUIRE(p.valid());
        CHECK(p.type() == TypeId::Int8);
        CHECK(p.data<std::int8_t>()[0] == 64);  // 1000000 mod 256, as numpy
        Series f = Series{dftu_series_floordiv_scalar(a.handle(), i64(-1), 0)};
        REQUIRE(f.valid());
        CHECK(f.type() == TypeId::Int8);
        CHECK(f.data<std::int8_t>()[1] == -128);
        Series u = column<std::uint64_t>(TypeId::Uint64, {2, 3});
        Series up = Series{dftu_series_pow_scalar(u.handle(), u64(64), 0)};
        REQUIRE(up.valid());
        CHECK(up.type() == TypeId::Uint64);
        CHECK(up.data<std::uint64_t>()[0] == 0);
        Series uq = Series{dftu_series_floordiv_scalar(
            u.handle(), u64(std::uint64_t{1} << 63), 0)};
        REQUIRE(uq.valid());
        CHECK(uq.data<std::uint64_t>()[1] == 0);
    }

    TEST_CASE("negating a float flips its sign bit, zero and NaN included") {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        Series a = column<double>(TypeId::Float64, {0.0, -0.0, nan});
        Series neg = Series{dftu_series_negate(a.handle())};
        REQUIRE(neg.valid());
        CHECK(std::signbit(neg.data<double>()[0]));
        CHECK_FALSE(std::signbit(neg.data<double>()[1]));
        CHECK(std::signbit(neg.data<double>()[2]) != std::signbit(nan));
    }

    TEST_CASE("a float remainder of zero takes the divisor's sign") {
        Series a = column<double>(TypeId::Float64, {-2.0, 2.0});
        Series m = Series{dftu_series_mod_scalar(a.handle(), f64(-1.0), 0)};
        REQUIRE(m.valid());
        CHECK(std::signbit(m.data<double>()[0]));
        CHECK(std::signbit(m.data<double>()[1]));
        Series f32 = Series{dftu_series_mod_scalar(
            a.cast(TypeId::Float32).handle(), f64(1.5), 0)};
        REQUIRE(f32.valid());
        CHECK(f32.type() == TypeId::Float32);
    }

    TEST_CASE("Float16 reduction (sum) promotes to Float32 and computes") {
        Series a =
            make_float16(dftu_utils_test::span_of<float>({1.0f, 2.0f, 3.0f}));
        REQUIRE(a.valid());
        Scalar total = dftu_utils_test::ok(a.sum());
        CHECK(total.f64() == doctest::Approx(6.0));
    }

    TEST_CASE("FixedSizeBinary sorts by exact byte order") {
        Series s =
            make_fixed_size_binary(dftu_utils_test::span_of<dstd::String>(
                                       {"bbbb", "aaaa", "cccc", "aaaa"}),
                                   4);
        REQUIRE(s.valid());
        Series sorted = s.sort(false);
        REQUIRE(sorted.valid());
        REQUIRE(sorted.length() == 4);
        const char* d = sorted.data<char>();
        REQUIRE(d != nullptr);
        CHECK(dstd::String(d, 4) == "aaaa");
        CHECK(dstd::String(d + 4, 4) == "aaaa");
        CHECK(dstd::String(d + 8, 4) == "bbbb");
        CHECK(dstd::String(d + 12, 4) == "cccc");
    }

    TEST_CASE("FixedSizeBinary of width 0 is sliced and taken") {
        const Series s = make_fixed_size_binary(
            dftu_utils_test::span_of<dstd::String>({"", "", "", ""}), 0);
        REQUIRE(s.valid());
        const auto check = [&](const Series& got, std::int64_t rows) {
            REQUIRE(got.valid());
            CHECK(got.length() == rows);
            CHECK(got.data_type() == s.data_type());
            CHECK(got.null_count() == 0);
        };
        check(s.slice(1, 2), 2);
        const std::int64_t rows[] = {3, 0, 0};
        check(s.take(rows), 3);
        check(s.head(1), 1);
        // One that came from outside can have no buffer.
        Series bare = s.slice(0, 4);
        bare.handle()->data = {};
        check(bare.take(rows), 3);
        const std::int64_t run[] = {1, 2};
        check(bare.take(run), 2);
    }

    TEST_CASE("FixedSizeBinary is_in matches on exact bytes") {
        Series s = make_fixed_size_binary(
            dftu_utils_test::span_of<dstd::String>({"aaaa", "bbbb", "cccc"}),
            4);
        Series needles = make_fixed_size_binary(
            dftu_utils_test::span_of<dstd::String>({"bbbb"}), 4);
        REQUIRE(s.valid());
        REQUIRE(needles.valid());
        Series mask = s.is_in(needles);
        REQUIRE(mask.valid());
        REQUIRE(mask.length() == 3);
        CHECK(mask.is_null(0) == false);
        REQUIRE(mask.data<void>() != nullptr);
        CHECK(bit(mask, 0) == false);
        CHECK(bit(mask, 1) == true);
        CHECK(bit(mask, 2) == false);
    }

    TEST_CASE("FixedSizeBinary groups by exact byte equality") {
        Series keys = make_fixed_size_binary(
            dftu_utils_test::span_of<dstd::String>(
                {"aaaa", "bbbb", "aaaa", "cccc", "bbbb", "aaaa"}),
            4);
        check_abi_group_counts(keys, {3, 2, 1});
    }

    TEST_CASE("Decimal128 sorts by exact numeric order, not byte order") {
        // -1 and 300 both have a nonzero low byte; only a signed 128-bit
        // compare (not memcmp) orders them correctly.
        Series s = make_decimal128(
            dftu_utils_test::span_of<std::int64_t>({300, -1, 100}));
        REQUIRE(s.valid());
        Series sorted = s.sort(false);
        REQUIRE(sorted.valid());
        REQUIRE(sorted.length() == 3);
        const std::uint8_t* d = sorted.data<std::uint8_t>();
        REQUIRE(d != nullptr);
        std::int64_t v0, v1, v2;
        std::memcpy(&v0, d, 8);
        std::memcpy(&v1, d + 16, 8);
        std::memcpy(&v2, d + 32, 8);
        CHECK(v0 == -1);
        CHECK(v1 == 100);
        CHECK(v2 == 300);
    }

    TEST_CASE("Decimal128 groups by exact value") {
        Series keys = make_decimal128(
            dftu_utils_test::span_of<std::int64_t>({100, 300, 100}));
        check_abi_group_counts(keys, {2, 1});
    }

    TEST_CASE("Decimal128 + Decimal128 same scale is exact, not Float64") {
        Series a = make_decimal128(
            dftu_utils_test::span_of<std::int64_t>({100, 200}));  // scale 0
        Series b =
            make_decimal128(dftu_utils_test::span_of<std::int64_t>({1, 1}));
        REQUIRE(a.valid());
        Series sum = a.add(b);
        REQUIRE(sum.valid());
        CHECK(sum.type() == TypeId::Decimal128);
        CHECK(sum.data_type().decimal_scale() == 0);
        const std::uint8_t* d = sum.data<std::uint8_t>();
        REQUIRE(d != nullptr);
        std::int64_t v0, v1;
        std::memcpy(&v0, d, 8);
        std::memcpy(&v1, d + 16, 8);
        CHECK(v0 == 101);
        CHECK(v1 == 201);
    }

    TEST_CASE(
        "Decimal128 arithmetic against a plain scalar still converts "
        "to Float64 (documented precision loss)") {
        Series a =
            make_decimal128(dftu_utils_test::span_of<std::int64_t>({100, 200}));
        dftu_scalar one{};
        one.kind = DFTU_SCALAR_TAG_I64;
        one.value.i = 1;
        dftu_series* sum_raw = dftu_series_add_scalar(a.handle(), one);
        REQUIRE(sum_raw != nullptr);
        Series sum{sum_raw};
        CHECK(sum.type() == TypeId::Float64);
        const double* d = sum.data<double>();
        REQUIRE(d != nullptr);
        CHECK(d[0] == doctest::Approx(101.0));
        CHECK(d[1] == doctest::Approx(201.0));
    }

    TEST_CASE("Decimal128 add rescales the lower-scale operand exactly") {
        // 1.50 (scale 2) + 1.5 (scale 1) = 3.00 (scale 2): the scale-1
        // operand's 15 must become 150, not just be added as 15.
        check_decimal_op(TypeId::Decimal128, Arith::Add,
                         {150, 2, 15, 1, 10, 2, 300});  // 3.00
    }

    TEST_CASE("Decimal128 subtract rescales and computes exactly") {
        // 5.00 (scale 2) - 1.5 (scale 1) = 3.50 (scale 2).
        check_decimal_op(TypeId::Decimal128, Arith::Sub,
                         {500, 2, 15, 1, 10, 2, 350});  // 3.50
    }

    TEST_CASE("Decimal128 subtract takes 38 decimals from one") {
        const Series one = decimal128_cell(1, 1, 0);
        const Series least = decimal128_cell(1, 38, 38);
        const Series out{dftu_series_sub(one.handle(), least.handle())};
        REQUIRE(out.valid());
        I128 raw = 0;
        std::memcpy(&raw, dftu_series_data(out.handle()), sizeof(raw));
        dstd::String text;
        append_decimal128(text, raw, 38);
        CHECK(text == "0.99999999999999999999999999999999999999");
    }

    TEST_CASE("Decimal128 multiply adds the scales exactly") {
        // 1.25 (scale 2) * 2.0 (scale 1) = 2.500 (scale 3).
        check_decimal_op(TypeId::Decimal128, Arith::Mul,
                         {125, 2, 20, 1, 10, 3, 2500});  // 2.500
    }

    TEST_CASE("Decimal128 divide truncates at the fixed scale increment") {
        // 10.00 (scale 2) / 3.0 (scale 1), 4-digit scale increment:
        // result scale = 2 + 4 = 6; 10 / 3 = 3.333333... truncated to
        // 3.333333 -> raw 3333333.
        check_decimal_op(TypeId::Decimal128, Arith::Div,
                         {1000, 2, 30, 1, 20, 6, 3333333});
    }

    TEST_CASE(
        "Decimal128 add overflowing its declared precision refuses "
        "loudly, not a wrapped value") {
        // A raw value already far past what "precision 3" can hold (the
        // engine trusts the caller's declared precision, same as Arrow).
        check_decimal_refused(Arith::Add, 999999999999LL, 0, 999999999999LL, 0,
                              3);
    }

    TEST_CASE(
        "Decimal128 multiply overflowing its declared precision "
        "refuses loudly") {
        check_decimal_refused(Arith::Mul, 999999999LL, 0, 999999999LL, 0, 4);
    }

    TEST_CASE(
        "Decimal128 add refuses loudly when the scale mismatch "
        "overflows the 128-bit container itself") {
        check_decimal_refused(Arith::Add, 999999999999999999LL, 0,
                              999999999999999999LL, 30, 38);
    }

    TEST_CASE("Decimal256 + Decimal256 same scale is exact") {
        Series a = make_decimal256(
            dftu_utils_test::span_of<std::int64_t>({100, 200}), 40, 0);
        Series b = make_decimal256(
            dftu_utils_test::span_of<std::int64_t>({1, 1}), 40, 0);
        REQUIRE(a.valid());
        Series sum = a.add(b);
        REQUIRE(sum.valid());
        CHECK(sum.type() == TypeId::Decimal256);
        CHECK(sum.data_type().decimal_scale() == 0);
        std::int64_t v0, v1;
        std::memcpy(&v0, sum.data<std::uint8_t>(), 8);
        std::memcpy(&v1, sum.data<std::uint8_t>() + 32, 8);
        CHECK(v0 == 101);
        CHECK(v1 == 201);
    }

    TEST_CASE("Decimal256 subtract rescales exactly") {
        check_decimal_op(TypeId::Decimal256, Arith::Sub,
                         {500, 2, 15, 1, 40, 2, 350});  // 3.50
    }

    TEST_CASE(
        "Decimal256 multiply/divide still fall back to Float64 "
        "(no exact 512-bit path here)") {
        Series a = make_decimal256(
            dftu_utils_test::span_of<std::int64_t>({100, 200}), 40, 0);
        Series b = make_decimal256(
            dftu_utils_test::span_of<std::int64_t>({2, 2}), 40, 0);
        Series prod = a.mul(b);
        REQUIRE(prod.valid());
        CHECK(prod.type() == TypeId::Float64);
        const double* d = prod.data<double>();
        REQUIRE(d != nullptr);
        CHECK(d[0] == doctest::Approx(200.0));
        CHECK(d[1] == doctest::Approx(400.0));
    }

    TEST_CASE("Casting INTO a decimal type is refused, not silently wrong") {
        dstd::Vector<double> vals = {1.5, 2.5};
        Series a = Series::flat_f64(vals.data(), 2);
        Series casted = a.cast(TypeId::Decimal128);
        CHECK_FALSE(casted.valid());
    }

    TEST_CASE("Timestamp sorts on its exact physical Int64 value") {
        Series s = make_timestamp(
            dftu_utils_test::span_of<std::int64_t>({300, -1, 100}));
        REQUIRE(s.valid());
        Series sorted = s.sort(false);
        REQUIRE(sorted.valid());
        REQUIRE(sorted.type() ==
                TypeId::Timestamp);  // stays Timestamp, not Int64
        const std::int64_t* d = sorted.data<std::int64_t>();
        REQUIRE(d != nullptr);
        CHECK(d[0] == -1);
        CHECK(d[1] == 100);
        CHECK(d[2] == 300);
    }

    TEST_CASE("Timestamp min/max compute on the exact value") {
        Series s = make_timestamp(
            dftu_utils_test::span_of<std::int64_t>({300, -1, 100}));
        REQUIRE(s.valid());
        Scalar mn = dftu_utils_test::ok(s.min());
        Scalar mx = dftu_utils_test::ok(s.max());
        CHECK(mn.i64() == -1);
        CHECK(mx.i64() == 300);
    }

    TEST_CASE("Timestamp comparison works against a scalar threshold") {
        Series s = make_timestamp(
            dftu_utils_test::span_of<std::int64_t>({300, -1, 100}));
        REQUIRE(s.valid());
        dftu_scalar rhs{};
        rhs.kind = DFTU_SCALAR_TAG_I64;
        rhs.value.i = 100;
        dftu_series* mask = dftu_series_compare(s.handle(), DFTU_CMP_GT, rhs);
        REQUIRE(mask != nullptr);
        Series m{mask};
        REQUIRE(m.length() == 3);
        const std::uint8_t* bits = m.data<std::uint8_t>();
        REQUIRE(bits != nullptr);
        auto bit = [&](std::int64_t i) {
            return ((bits[i >> 3] >> (i & 7)) & 1) != 0;
        };
        CHECK(bit(0) == true);   // 300 > 100
        CHECK(bit(1) == false);  // -1 > 100
        CHECK(bit(2) == false);  // 100 > 100
    }

    TEST_CASE("Timestamp is_in matches on the exact value") {
        Series s = make_timestamp(
            dftu_utils_test::span_of<std::int64_t>({300, -1, 100}));
        Series needles =
            make_timestamp(dftu_utils_test::span_of<std::int64_t>({100}));
        REQUIRE(s.valid());
        Series mask = s.is_in(needles);
        REQUIRE(mask.valid());
        REQUIRE(mask.length() == 3);
        REQUIRE(mask.data<void>() != nullptr);
        CHECK(bit(mask, 0) == false);
        CHECK(bit(mask, 1) == false);
        CHECK(bit(mask, 2) == true);
    }

    TEST_CASE("Timestamp groups on the exact value, via both group_by paths") {
        Series keys = make_timestamp(
            dftu_utils_test::span_of<std::int64_t>({100, 300, 100}));
        // Low-level ABI primitive (kernels/group_by.cpp).
        check_abi_group_counts(keys, {2, 1});

        // DataFrame::group_by (AggState/group_agg engine).
        DataFrame df;
        df.names = dstd::make_shared_strings({"ts", "v"});
        df.columns.push_back(keys.share());
        df.columns.push_back(ones_column(3));
        DataFrame grouped = dftu_utils_test::ok(df.group_by(
            "ts",
            dftu_utils_test::span_of<dftracer::utils::dataframe::GroupAgg>(
                {GroupAgg{Agg::Count, "v", "n"}})));
        REQUIRE(grouped.num_rows() == 2);
        Series gkeys = grouped.column("ts");
        Series gn = grouped.column("n");
        REQUIRE(gkeys.type() == TypeId::Timestamp);
        const std::int64_t* kp = gkeys.data<std::int64_t>();
        const std::int64_t* np = gn.data<std::int64_t>();
        REQUIRE(kp != nullptr);
        REQUIRE(np != nullptr);
        for (std::int64_t i = 0; i < 2; ++i) {
            if (kp[i] == 100)
                CHECK(np[i] == 2);
            else if (kp[i] == 300)
                CHECK(np[i] == 1);
            else
                FAIL("unexpected group key");
        }
    }

    TEST_CASE("Timestamp + Timestamp is refused, not silently an integer") {
        Series a =
            make_timestamp(dftu_utils_test::span_of<std::int64_t>({100, 200}));
        Series b =
            make_timestamp(dftu_utils_test::span_of<std::int64_t>({1, 1}));
        REQUIRE(a.valid());
        Series sum = a.add(b);
        CHECK_FALSE(sum.valid());
    }

    TEST_CASE("Timestamp - Timestamp is an exact Duration at the finer unit") {
        Series a =
            make_timestamp(dftu_utils_test::span_of<std::int64_t>({5000, 9000}),
                           TimeUnit::Milli, "UTC");
        Series b = make_timestamp(
            dftu_utils_test::span_of<std::int64_t>({1000000, 2000000}),
            TimeUnit::Micro,
            "UTC");  // 1s, 2s in micros
        REQUIRE(a.valid());
        REQUIRE(b.valid());
        Series diff = a.sub(b);
        REQUIRE(diff.valid());
        CHECK(diff.type() == TypeId::Duration);
        CHECK(diff.data_type().time_unit() ==
              dftracer::utils::dataframe::TimeUnit::Micro);
        const std::int64_t* d = diff.data<std::int64_t>();
        REQUIRE(d != nullptr);
        // 5000ms=5,000,000us - 1,000,000us = 4,000,000us
        CHECK(d[0] == 4000000);
        // 9000ms=9,000,000us - 2,000,000us = 7,000,000us
        CHECK(d[1] == 7000000);
    }

    TEST_CASE(
        "Timestamp - Timestamp with mismatched timezones is refused, "
        "not silently naive-vs-aware") {
        Series a = make_timestamp(dftu_utils_test::span_of<std::int64_t>({100}),
                                  TimeUnit::Micro, "UTC");
        Series b = make_timestamp(dftu_utils_test::span_of<std::int64_t>({50}),
                                  TimeUnit::Micro, "America/Denver");
        Series diff = a.sub(b);
        CHECK_FALSE(diff.valid());

        Series naive = make_timestamp(
            dftu_utils_test::span_of<std::int64_t>({50}), TimeUnit::Micro, "");
        Series diff2 = a.sub(naive);
        CHECK_FALSE(diff2.valid());
    }

    TEST_CASE(
        "Timestamp + Duration is an exact Timestamp keeping the "
        "timezone, at the finer unit") {
        Series ts =
            make_timestamp(dftu_utils_test::span_of<std::int64_t>({10, 20}),
                           TimeUnit::Second, "UTC");
        Series dur =
            make_duration(dftu_utils_test::span_of<std::int64_t>({500, 1500}),
                          TimeUnit::Milli);
        Series sum = ts.add(dur);
        REQUIRE(sum.valid());
        CHECK(sum.type() == TypeId::Timestamp);
        CHECK(sum.data_type().time_unit() ==
              dftracer::utils::dataframe::TimeUnit::Milli);
        CHECK(sum.data_type().timezone() == "UTC");
        const std::int64_t* d = sum.data<std::int64_t>();
        REQUIRE(d != nullptr);
        CHECK(d[0] == 10500);       // 10s + 500ms
        CHECK(d[1] == 21500);       // 20s + 1500ms

        Series sum2 = dur.add(ts);  // Duration + Timestamp, same result
        REQUIRE(sum2.valid());
        CHECK(sum2.type() == TypeId::Timestamp);
        const std::int64_t* d2 = sum2.data<std::int64_t>();
        CHECK(d2[0] == 10500);
    }

    TEST_CASE("Timestamp - Duration is an exact Timestamp") {
        Series ts = make_timestamp(dftu_utils_test::span_of<std::int64_t>({10}),
                                   TimeUnit::Second, "UTC");
        Series dur = make_duration(dftu_utils_test::span_of<std::int64_t>({3}),
                                   TimeUnit::Second);
        Series diff = ts.sub(dur);
        REQUIRE(diff.valid());
        CHECK(diff.type() == TypeId::Timestamp);
        CHECK(diff.data<std::int64_t>()[0] == 7);
    }

    TEST_CASE("Duration - Timestamp is refused (wrong order)") {
        Series ts =
            make_timestamp(dftu_utils_test::span_of<std::int64_t>({10}));
        Series dur = make_duration(dftu_utils_test::span_of<std::int64_t>({3}),
                                   TimeUnit::Micro);
        Series diff = dur.sub(ts);
        CHECK_FALSE(diff.valid());
    }

    TEST_CASE("Duration +/- Duration is exact at the finer unit") {
        Series a = make_duration(dftu_utils_test::span_of<std::int64_t>({2}),
                                 TimeUnit::Second);
        Series b = make_duration(dftu_utils_test::span_of<std::int64_t>({500}),
                                 TimeUnit::Milli);
        Series sum = a.add(b);
        check_time_result(sum, TypeId::Duration, TimeUnit::Milli, 2500);

        Series diff = a.sub(b);
        REQUIRE(diff.valid());
        CHECK(diff.data<std::int64_t>()[0] == 1500);
    }

    TEST_CASE(
        "Duration * scalar and Duration / scalar stay Duration, "
        "unit unchanged") {
        Series d =
            make_duration(dftu_utils_test::span_of<std::int64_t>({100, 200}),
                          TimeUnit::Milli);
        dftu_scalar three{};
        three.kind = DFTU_SCALAR_TAG_I64;
        three.value.i = 3;
        dftu_series* prod_raw = dftu_series_mul_scalar(d.handle(), three);
        REQUIRE(prod_raw != nullptr);
        Series prod{prod_raw};
        CHECK(prod.type() == TypeId::Duration);
        CHECK(prod.data_type().time_unit() ==
              dftracer::utils::dataframe::TimeUnit::Milli);
        CHECK(prod.data<std::int64_t>()[0] == 300);
        CHECK(prod.data<std::int64_t>()[1] == 600);

        dftu_series* quot_raw = dftu_series_div_scalar(d.handle(), three);
        REQUIRE(quot_raw != nullptr);
        Series quot{quot_raw};
        CHECK(quot.type() == TypeId::Duration);
        CHECK(quot.data<std::int64_t>()[0] == 33);  // truncating int divide
    }

    TEST_CASE(
        "Timestamp +/- a plain scalar is refused: a scalar has no "
        "unit") {
        Series ts =
            make_timestamp(dftu_utils_test::span_of<std::int64_t>({100}));
        dftu_scalar one{};
        one.kind = DFTU_SCALAR_TAG_I64;
        one.value.i = 1;
        dftu_series* sum_raw = dftu_series_add_scalar(ts.handle(), one);
        CHECK(sum_raw == nullptr);
    }

    TEST_CASE(
        "Duration SUM reduces to a Duration total; PRODUCT stays "
        "refused") {
        Series d =
            make_duration(dftu_utils_test::span_of<std::int64_t>({10, 20, 30}),
                          TimeUnit::Micro);
        REQUIRE(d.valid());
        Scalar total = dftu_utils_test::ok(d.sum());
        CHECK(total.i64() == 60);

        dftu_scalar prod = dftu_series_product(d.handle());
        REQUIRE(prod.kind == DFTU_SCALAR_TAG_ERR);
        CHECK(dstd::StringView(prod.value.err->message).find("'duration'") !=
              dstd::StringView::npos);
    }

    TEST_CASE(
        "Time64 - Time64 is an exact Duration; Time64 + Time64 is "
        "refused") {
        Series a =
            make_time64(dftu_utils_test::span_of<std::int64_t>({5000, 9000}),
                        TimeUnit::Micro);
        Series b =
            make_time64(dftu_utils_test::span_of<std::int64_t>({1000, 2000}),
                        TimeUnit::Micro);
        Series diff = a.sub(b);
        REQUIRE(diff.valid());
        CHECK(diff.type() == TypeId::Duration);
        CHECK(diff.data<std::int64_t>()[0] == 4000);
        CHECK(diff.data<std::int64_t>()[1] == 7000);

        Series sum = a.add(b);
        CHECK_FALSE(sum.valid());
    }

    TEST_CASE("Time64 +/- Duration is an exact Time64 at the finer unit") {
        Series t = make_time64(dftu_utils_test::span_of<std::int64_t>({5000}),
                               TimeUnit::Micro);
        Series dur = make_duration(
            dftu_utils_test::span_of<std::int64_t>({2000}), TimeUnit::Nano);
        Series sum = t.add(dur);
        check_time_result(sum, TypeId::Time64, TimeUnit::Nano,
                          5002000);  // 5000us + 2000ns
    }

    TEST_CASE(
        "Time64 + a coarser (Second) Duration still resolves to "
        "Time64's own finer unit") {
        Series t = make_time64(dftu_utils_test::span_of<std::int64_t>({5000}),
                               TimeUnit::Micro);
        Series dur = make_duration(dftu_utils_test::span_of<std::int64_t>({1}),
                                   TimeUnit::Second);
        Series sum = t.add(dur);
        check_time_result(sum, TypeId::Time64, TimeUnit::Micro,
                          1005000);  // 5000us + 1,000,000us
    }

    TEST_CASE(
        "Date32 arithmetic: a sum stays refused, its diff is a Duration in "
        "seconds") {
        dstd::Vector<std::int32_t> days = {100, 200};
        Series a = Series::flat(TypeId::Date32, days.data(), 2);
        Series b = Series::flat(TypeId::Date32, days.data(), 2);
        REQUIRE(a.valid());
        Series sum = a.add(b);
        CHECK_FALSE(sum.valid());
        Series diff = a.sub(b);
        REQUIRE(diff.valid());
        check_time_result(diff, TypeId::Duration, TimeUnit::Second, 0);
    }

    TEST_CASE(
        "DataFrame::group_by groups a FixedSizeBinary key by exact byte "
        "equality, keeping the width") {
        Series keys = make_fixed_size_binary(
            dftu_utils_test::span_of<dstd::String>(
                {"aaaa", "bbbb", "aaaa", "cccc", "bbbb", "aaaa"}),
            4);
        DataFrame grouped = count_by_key(keys, 3);
        Series gk = grouped.column("k");
        REQUIRE(gk.type() == TypeId::FixedSizeBinary);
        CHECK(gk.data_type().fixed_size() == 4);
        const char* d = gk.data<char>();
        REQUIRE(d != nullptr);
        check_group_counts<dstd::String>(
            grouped, "FixedSizeBinary",
            [&](std::int64_t r) {
                const dstd::String key(d + r * 4, 4);
                return key;
            },
            {{"aaaa", 3}, {"bbbb", 2}, {"cccc", 1}});
    }

    TEST_CASE(
        "FixedSizeBinary group keys merge correctly across two partial "
        "AggStates") {
        Series k1 = make_fixed_size_binary(
            dftu_utils_test::span_of<dstd::String>({"aaaa", "bbbb", "aaaa"}),
            4);
        Series k2 = make_fixed_size_binary(
            dftu_utils_test::span_of<dstd::String>({"cccc", "bbbb", "aaaa"}),
            4);
        AggStatePtr st1 = merged_count_state(k1, k2, 3);

        DataFrame out = dftu_utils_test::ok(dataframe::agg_finalize(*st1, "k"));
        REQUIRE(out.num_rows() == 3);
        CHECK(out.column("k").type() == TypeId::FixedSizeBinary);
        CHECK(out.column("k").data_type().fixed_size() == 4);
        check_state_key_counts(out, *st1, "FixedSizeBinary",
                               {{"aaaa", 3}, {"bbbb", 2}, {"cccc", 1}});
    }

    TEST_CASE(
        "FixedSizeBinary group state survives a serialize/deserialize "
        "(spill) round trip") {
        Series keys = make_fixed_size_binary(
            dftu_utils_test::span_of<dstd::String>(
                {"aaaa", "bbbb", "aaaa", "cccc", "bbbb", "aaaa"}),
            4);
        dstd::Vector<std::int64_t> ones(6, 1);
        Series values = Series::flat_i64(ones.data(), 6);

        AggStatePtr st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}});
        dftu_utils_test::ok(
            dataframe::agg_accumulate(*st, dstd::Vector<const Series*>{&keys},
                                      dstd::Vector<const Series*>{&values}));
        const dstd::String blob =
            dftu_utils_test::ok(dataframe::agg_serialize(*st));
        AggStatePtr back =
            dftu_utils_test::ok(dataframe::agg_deserialize(blob));

        REQUIRE(dataframe::agg_group_count(*back) == 3);
        DataFrame out =
            dftu_utils_test::ok(dataframe::agg_finalize(*back, "k"));
        REQUIRE(out.num_rows() == 3);
        CHECK(out.column("k").type() == TypeId::FixedSizeBinary);
        CHECK(out.column("k").data_type().fixed_size() == 4);
        const char* d = out.column("k").data<char>();
        check_group_counts<dstd::String>(
            out, "FixedSizeBinary",
            [&](std::int64_t r) {
                const dstd::String key(d + r * 4, 4);
                return key;
            },
            {{"aaaa", 3}, {"bbbb", 2}, {"cccc", 1}});
    }

    TEST_CASE(
        "DataFrame::group_by groups a Decimal128(38, 9) key by exact "
        "value, keeping precision and scale") {
        check_decimal_group_by(TypeId::Decimal128, "Decimal128", 16, 38, 9);
    }

    TEST_CASE(
        "Decimal128 group keys merge correctly across two partial "
        "AggStates and survive a spill round trip") {
        check_decimal_merge(TypeId::Decimal128, "Decimal128", 16, 38, 9);
    }

    TEST_CASE(
        "DataFrame::group_by groups a Decimal256 key by exact value, "
        "keeping precision and scale") {
        check_decimal_group_by(TypeId::Decimal256, "Decimal256", 32, 50, 20);
    }

    TEST_CASE(
        "Decimal256 group keys merge correctly across two partial "
        "AggStates and survive a spill round trip") {
        check_decimal_merge(TypeId::Decimal256, "Decimal256", 32, 50, 20);
    }

    TEST_CASE(
        "DataFrame::group_by groups a Binary key by exact byte equality") {
        check_binary_group_by(TypeId::Binary, "Binary");
    }

    TEST_CASE(
        "Binary group keys merge correctly across two partial AggStates and "
        "survive a spill round trip") {
        check_binary_merge(TypeId::Binary, "Binary");
    }

    TEST_CASE(
        "DataFrame::group_by groups a LargeBinary key by exact byte "
        "equality") {
        check_binary_group_by(TypeId::LargeBinary, "LargeBinary");
    }

    TEST_CASE(
        "LargeBinary group keys merge correctly across two partial "
        "AggStates and survive a spill round trip") {
        check_binary_merge(TypeId::LargeBinary, "LargeBinary");
    }

    TEST_CASE(
        "DataFrame::group_by groups a Float16 key with -0.0 equal to +0.0 "
        "and NaN equal to itself") {
        // rows: 1.0, -0.0, 1.0, +0.0, NaN, -0.0 -> three groups: {1.0}x2,
        // {0.0}x3, {NaN}x1, as pandas and Polars key a float.
        Series keys = make_float16(dftu_utils_test::span_of<float>(
            {1.0f, -0.0f, 1.0f, 0.0f, std::nanf(""), -0.0f}));
        DataFrame grouped = count_by_key(keys, 3);
        Series gk = grouped.column("k");
        REQUIRE(gk.type() == TypeId::Float16);
        const std::uint16_t* bits = gk.data<std::uint16_t>();
        REQUIRE(bits != nullptr);
        const std::int64_t* n = grouped.column("n").data<std::int64_t>();
        REQUIRE(n != nullptr);
        check_float16_group_counts(n, bits);
    }

    TEST_CASE(
        "Float16 group keys merge correctly across two partial AggStates "
        "and survive a spill round trip") {
        Series k1 = make_float16(
            dftu_utils_test::span_of<float>({1.0f, -0.0f, std::nanf("")}));
        Series k2 =
            make_float16(dftu_utils_test::span_of<float>({0.0f, -0.0f, 1.0f}));
        AggStatePtr st1 = merged_count_state(k1, k2, 3);
        // {1.0}x2, {0.0}x3, {NaN}x1

        AggStatePtr back = spill_round_trip(*st1, 3);
        DataFrame out = finalized_counts(*back, 3);
        CHECK(out.column("k").type() == TypeId::Float16);
        const std::uint16_t* bits = out.column("k").data<std::uint16_t>();
        REQUIRE(bits != nullptr);
        const std::int64_t* n = out.column("n").data<std::int64_t>();
        check_float16_group_counts(n, bits);
    }
}
