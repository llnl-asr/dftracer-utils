// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/field_stat.h>
#include <doctest/doctest.h>

#include <bit>
#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <limits>

using namespace dftracer::utils;

TEST_SUITE("FieldStat") {
    TEST_CASE("int64 sum/min/max stay exact past 2^53") {
        // Epoch-ns timestamps exceed 2^53, so a double sum/min/max would round.
        const std::int64_t base = 1700000000000000001LL;  // > 2^53
        dataframe::FieldStat fs;
        fs.add(base);
        fs.add(base + 4);
        fs.add(base + 2);
        CHECK(fs.domain == dataframe::FieldStatDomain::I64);
        CHECK(fs.n == 3);
        CHECK(fs.emin == base);
        CHECK(fs.emax == base + 4);
        CHECK(fs.esum == 3 * base + 6);
        // The double sum would have lost the low bits.
        CHECK(static_cast<std::int64_t>(fs.sum) != fs.esum);
    }

    TEST_CASE("uint64 domain via bit-cast storage") {
        const std::uint64_t big = 18000000000000000000ULL;  // > int64 max
        dataframe::FieldStat fs;
        fs.add(big);
        fs.add(big + 10);
        CHECK(fs.domain == dataframe::FieldStatDomain::U64);
        CHECK(std::bit_cast<std::uint64_t>(fs.emin) == big);
        CHECK(std::bit_cast<std::uint64_t>(fs.emax) == big + 10);
        CHECK(std::bit_cast<std::uint64_t>(fs.esum) == big + big + 10);
    }

    TEST_CASE("a float value demotes the field to F64") {
        dataframe::FieldStat fs;
        fs.add(std::int64_t{5});
        CHECK(fs.domain == dataframe::FieldStatDomain::I64);
        fs.add(2.5);  // a real value: field is no longer integral
        CHECK(fs.domain == dataframe::FieldStatDomain::F64);
        CHECK(fs.sum == doctest::Approx(7.5));
        // Mixed signedness also demotes.
        dataframe::FieldStat mixed;
        mixed.add(std::int64_t{1});
        mixed.add(std::uint64_t{2});
        CHECK(mixed.domain == dataframe::FieldStatDomain::F64);
    }

    TEST_CASE("merge preserves the exact integer domain") {
        const std::int64_t base = 1700000000000000001LL;
        dataframe::FieldStat a, b;
        a.add(base);
        a.add(base + 6);
        b.add(base + 2);
        b.add(base + 4);
        a.merge(b);
        CHECK(a.domain == dataframe::FieldStatDomain::I64);
        CHECK(a.n == 4);
        CHECK(a.emin == base);
        CHECK(a.emax == base + 6);
        CHECK(a.esum == 4 * base + 12);
    }

    TEST_CASE("merge of different domains demotes to F64") {
        dataframe::FieldStat a, b;
        a.add(std::int64_t{10});
        b.add(2.5);  // F64
        a.merge(b);
        CHECK(a.domain == dataframe::FieldStatDomain::F64);
        CHECK(a.n == 2);
        CHECK(a.sum == doctest::Approx(12.5));
    }

    TEST_CASE("merge into an empty stat adopts the other's domain") {
        dataframe::FieldStat a, b;
        b.add(std::int64_t{7});
        a.merge(b);
        CHECK(a.domain == dataframe::FieldStatDomain::I64);
        CHECK(a.esum == 7);
    }

    TEST_CASE("an infinite value makes the variance NaN, as pandas") {
        const double inf = std::numeric_limits<double>::infinity();
        dataframe::FieldStat one;
        one.add(inf);
        CHECK(std::isnan(one.variance(false)));
        CHECK(std::isnan(one.variance(true)));
        dataframe::FieldStat two;
        two.add(1.0);
        two.add(-inf);
        CHECK(std::isnan(two.variance(true)));
        CHECK(std::isnan(two.stddev(true)));
    }

    TEST_CASE("a merge with an infinite value gives a NaN variance") {
        // numpy.var of any split of [1, inf, 2, 3] or [inf, -inf] is NaN.
        const double inf = std::numeric_limits<double>::infinity();
        const auto merged = [](std::initializer_list<double> l,
                               std::initializer_list<double> r) {
            dataframe::FieldStat a, b;
            for (double x : l) a.add(x);
            for (double x : r) b.add(x);
            a.merge(b);
            return a;
        };
        for (const auto& s :
             {merged({1.0, inf}, {2.0, 3.0}), merged({1.0, 2.0}, {inf, 3.0}),
              merged({inf}, {-inf}), merged({1.0}, {inf})}) {
            CHECK(std::isnan(s.variance(true)));
            CHECK(std::isnan(s.variance(false)));
            CHECK(std::isnan(s.skewness()));
            CHECK(std::isnan(s.kurtosis()));
        }
    }
}
