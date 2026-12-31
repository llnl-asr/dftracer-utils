// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <cmath>
#include <limits>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;

namespace {

// 1..33, 34..66 and 67..100, one range to each sketch.
void fill_thirds(DDSketch& a, DDSketch& b, DDSketch& c) {
    for (int i = 1; i <= 33; ++i) a.add(static_cast<double>(i));
    for (int i = 34; i <= 66; ++i) b.add(static_cast<double>(i));
    for (int i = 67; i <= 100; ++i) c.add(static_cast<double>(i));
}

}  // namespace

TEST_SUITE("DDSketch") {
    TEST_CASE("DDSketch - Empty sketch") {
        DDSketch sketch;
        CHECK(sketch.empty());
        CHECK(sketch.count() == 0);
        CHECK(std::isnan(sketch.quantile(0.5)));
    }

    TEST_CASE("DDSketch - Single value") {
        DDSketch sketch;
        sketch.add(42.0);

        CHECK_FALSE(sketch.empty());
        CHECK(sketch.count() == 1);
        CHECK(sketch.min() == 42.0);
        CHECK(sketch.max() == 42.0);

        // All quantiles should return the bin midpoint containing 42.0
        double p50 = sketch.quantile(0.5);
        CHECK(p50 == doctest::Approx(42.0).epsilon(0.02));
    }

    TEST_CASE("DDSketch - Uniform values 1..100") {
        DDSketch sketch(0.01);
        for (int i = 1; i <= 100; ++i) {
            sketch.add(static_cast<double>(i));
        }

        CHECK(sketch.count() == 100);
        CHECK(sketch.min() == 1.0);
        CHECK(sketch.max() == 100.0);

        SUBCASE("p50 ~ 50") {
            double p50 = sketch.quantile(0.5);
            CHECK(p50 == doctest::Approx(50.0).epsilon(0.05));
        }

        SUBCASE("p25 ~ 25") {
            double p25 = sketch.quantile(0.25);
            CHECK(p25 == doctest::Approx(25.0).epsilon(0.05));
        }

        SUBCASE("p75 ~ 75") {
            double p75 = sketch.quantile(0.75);
            CHECK(p75 == doctest::Approx(75.0).epsilon(0.05));
        }
    }

    TEST_CASE("DDSketch - Zero values") {
        DDSketch sketch;

        SUBCASE("All zeros") {
            for (int i = 0; i < 100; ++i) {
                sketch.add(0.0);
            }
            CHECK(sketch.count() == 100);
            CHECK(sketch.quantile(0.5) == 0.0);
        }

        SUBCASE("Mix of zeros and positives") {
            for (int i = 0; i < 50; ++i) {
                sketch.add(0.0);
            }
            for (int i = 1; i <= 50; ++i) {
                sketch.add(static_cast<double>(i));
            }
            CHECK(sketch.count() == 100);
            // p25 should be 0 (first quarter is all zeros)
            CHECK(sketch.quantile(0.25) == 0.0);
        }
    }

    TEST_CASE("DDSketch - Negative values rank by signed value") {
        DDSketch sketch;
        for (int i = 0; i < 50; ++i) sketch.add(-5.0);
        for (int i = 0; i < 50; ++i) sketch.add(-10.0);

        CHECK(sketch.count() == 100);
        CHECK(sketch.min() == -10.0);
        CHECK(sketch.max() == -5.0);
        CHECK(std::abs(sketch.quantile(0.5) + 10) <= 0.1);
        CHECK(std::abs(sketch.quantile(0.51) + 5) <= 0.05);
        CHECK_FALSE(sketch.empty());
    }

    TEST_CASE("DDSketch - wide signed ranges survive merge and storage") {
        DDSketch left, right;
        left.add(1, 2);
        left.add(1000);
        CHECK(std::abs(left.quantile(0.5) - 1) <= 0.01);
        right.add(-3, 3);
        CHECK(std::abs(right.quantile(0.5) + 3) <= 0.03);
        right.add(-1e16);
        right.add(0);
        left.merge(right);
        const auto bytes = left.serialize();
        auto back = DDSketch::deserialize(bytes.data(), bytes.size());
        CHECK(back.count() == 8);
        CHECK(back.min() == -1e16);
        CHECK(back.max() == 1000);
        CHECK(std::abs(back.quantile(0.125) + 1e16) <= 1e14);
        CHECK(std::abs(back.quantile(0.5) + 3) <= 0.03);
        CHECK(back.quantile(0.625) == 0);
        CHECK(std::abs(back.quantile(0.75) - 1) <= 0.01);
        const auto bins = back.bins();
        REQUIRE(bins.size() == 5);
        CHECK(back.occupied_bins() == 5);
        CHECK(left.occupied_bins() == 5);
        // The keys of 1 and of 1e16.
        CHECK(back.key_range() == left.key_range());
        CHECK(back.key_range().first == 0);
        CHECK(back.key_range().second > 1800);
        CHECK(bins[1].count == 3);
        CHECK(bins[1].lower <= -3);
        CHECK(bins[1].upper >= -3);
        for (std::size_t i = 1; i < bins.size(); ++i)
            CHECK(bins[i - 1].upper <= bins[i].lower);
        auto copy = back;
        back.add(-3);
        CHECK(copy.serialize() == bytes);
        copy.reset();
        CHECK(copy.empty());
        CHECK(copy.bins().empty());
        CHECK(copy.memory_usage() == sizeof(DDSketch));
        for (std::size_t n = 0; n < bytes.size(); ++n)
            CHECK(DDSketch::deserialize(bytes.data(), n).empty());
    }

    TEST_CASE("DDSketch - small integers beside the int64 limits") {
        for (double sign : {1.0, -1.0}) {
            DDSketch sketch;
            sketch.add(sign * 7);
            sketch.add(sign * 7);
            sketch.add(sign * std::ldexp(1.0, 63));
            CHECK(std::abs(sketch.quantile(0.5) - sign * 7) <= 0.07);
            const auto bins = sketch.bins();
            REQUIRE(bins.size() == 2);
            const auto& closest = sign > 0 ? bins.front() : bins.back();
            CHECK(closest.lower <= sign * 7);
            CHECK(closest.upper >= sign * 7);
        }
    }

    TEST_CASE("DDSketch - nonfinite inputs have no logarithmic key") {
        const auto inf = std::numeric_limits<double>::infinity();
        const double values[] = {-inf, inf, std::nan(""),
                                 -inf, inf, std::nan(""),
                                 -inf, inf, std::nan("")};
        DDSketch one, bulk;
        std::int32_t keys[9];
        sketch_bucket_keys(values, 9, one.log_gamma(), keys);
        for (int i = 0; i < 9; ++i) {
            one.add(values[i]);
            bulk.add_key(keys[i], values[i]);
        }
        CHECK(one.count() == 9);
        CHECK(one.min() == -inf);
        CHECK(one.max() == inf);
        CHECK(one.quantile(0.5) == inf);
        CHECK(one.serialize() == bulk.serialize());
    }

    TEST_CASE("DDSketch - saturated bins rank by stored weights") {
        DDSketch s;
        s.add(1, UINT32_MAX);
        s.add(1, UINT32_MAX);
        s.add(1000);
        const auto bytes = s.serialize();
        const auto back = DDSketch::deserialize(bytes.data(), bytes.size());
        const DDSketch* sketches[] = {&s, &back};
        for (const auto* x : sketches) {
            CHECK(x->count() == 2ULL * UINT32_MAX + 1);
            CHECK(x->quantile(0.5) == 1);
        }
    }

    TEST_CASE("DDSketch - unit ranks past double precision") {
        DDSketch s;
        s.add(0);
        for (int i = 0; i < 53; ++i) s.merge(s);
        for (int i = 1; i <= 10; ++i) s.add(i);
        CHECK(s.count() == (1ULL << 53) + 10);
        CHECK(s.quantile(std::nextafter(1.0, 0.0)) ==
              doctest::Approx(9.0).epsilon(0.01));
        DDSketch small;
        for (int i = 1; i <= 10; ++i) small.add(i);
        CHECK(small.quantile(0.1) == 1.0);
    }

    TEST_CASE("DDSketch - nonfinite ranks survive merging and storage") {
        const auto inf = std::numeric_limits<double>::infinity();
        const auto nan = std::nan("");
        DDSketch s, other;
        s.add(nan);
        CHECK(std::isnan(s.min()));
        CHECK(std::isnan(s.max()));
        CHECK(std::isnan(s.quantile(0.5)));
        const auto all_nan = s.serialize();
        auto recovered = DDSketch::deserialize(all_nan.data(), all_nan.size());
        REQUIRE(recovered.count() == 1);
        CHECK(std::isnan(recovered.min()));
        CHECK(std::isnan(recovered.max()));
        other.add(inf, 2);
        other.add(1);
        CHECK(other.quantile(0.5) == inf);
        other.add(-inf, 2);
        other.add(0);
        s.merge(other);
        const auto bytes = s.serialize();
        const auto back = DDSketch::deserialize(bytes.data(), bytes.size());
        CHECK(back.count() == 7);
        CHECK(back.quantile(0.2) == -inf);
        CHECK(back.quantile(0.4) == 0);
        CHECK(back.quantile(0.5) == doctest::Approx(1).epsilon(0.01));
        CHECK(back.quantile(0.8) == inf);
        CHECK(std::isnan(back.quantile(1)));
        CHECK(std::isnan(back.quantile(nan)));
        CHECK(back.occupied_bins() == back.bins().size());
        const auto bins = back.bins();
        REQUIRE(bins.size() == 5);
        CHECK(bins[0].lower == -inf);
        CHECK(bins[0].upper == -inf);
        CHECK(bins[3].lower == inf);
        CHECK(bins[3].upper == inf);
        CHECK(std::isnan(bins[4].lower));
        CHECK(std::isnan(bins[4].upper));
    }

    TEST_CASE("DDSketch - reserve changes no occupied range") {
        DDSketch s;
        const auto empty = s.serialize();
        s.reserve_keys(0, 10);
        CHECK(s.serialize() == empty);
        s.add(1e30);
        DDSketch one;
        one.add(1e30);
        CHECK(s.serialize() == one.serialize());
        CHECK(s.quantile(0.5) == 1e30);
        s.reserve_keys(3400, 3500);
        CHECK(s.serialize() == one.serialize());
        CHECK(std::isnan(s.quantile(std::nan(""))));
    }

    TEST_CASE("DDSketch - overflowing keys agree across a batch") {
        double values[33];
        std::int32_t keys[33];
        for (double& v : values) v = 2;
        sketch_bucket_keys(values, 33, 1e-12, keys);
        for (auto key : keys) CHECK(key == INT32_MAX);
    }

    TEST_CASE("DDSketch - Weighted add") {
        DDSketch sketch_weighted;
        sketch_weighted.add(10.0, 5.0);

        DDSketch sketch_repeated;
        for (int i = 0; i < 5; ++i) {
            sketch_repeated.add(10.0);
        }

        CHECK(sketch_weighted.count() == sketch_repeated.count());
        CHECK(sketch_weighted.quantile(0.5) ==
              doctest::Approx(sketch_repeated.quantile(0.5)).epsilon(0.001));
    }

    TEST_CASE("DDSketch - Merge commutativity") {
        DDSketch a, b;
        for (int i = 1; i <= 50; ++i) a.add(static_cast<double>(i));
        for (int i = 51; i <= 100; ++i) b.add(static_cast<double>(i));

        DDSketch ab(a), ba(b);
        ab.merge(b);
        ba.merge(a);

        CHECK(ab.count() == ba.count());
        CHECK(ab.min() == ba.min());
        CHECK(ab.max() == ba.max());
        CHECK(ab.quantile(0.5) ==
              doctest::Approx(ba.quantile(0.5)).epsilon(0.001));
        CHECK(ab.quantile(0.25) ==
              doctest::Approx(ba.quantile(0.25)).epsilon(0.001));
        CHECK(ab.quantile(0.75) ==
              doctest::Approx(ba.quantile(0.75)).epsilon(0.001));
    }

    TEST_CASE("DDSketch - Merge associativity") {
        DDSketch a, b, c;
        fill_thirds(a, b, c);

        // (A+B)+C
        DDSketch ab(a);
        ab.merge(b);
        DDSketch abc(ab);
        abc.merge(c);

        // A+(B+C)
        DDSketch bc(b);
        bc.merge(c);
        DDSketch a_bc(a);
        a_bc.merge(bc);

        CHECK(abc.count() == a_bc.count());
        CHECK(abc.quantile(0.5) ==
              doctest::Approx(a_bc.quantile(0.5)).epsilon(0.001));
    }

    TEST_CASE("DDSketch - Merge determinism") {
        // Merging in different orders should produce identical bin vectors
        DDSketch a, b, c;
        fill_thirds(a, b, c);

        // Order 1: A+B+C
        DDSketch s1(a);
        s1.merge(b);
        s1.merge(c);

        // Order 2: C+B+A
        DDSketch s2(c);
        s2.merge(b);
        s2.merge(a);

        CHECK(s1.count() == s2.count());
        CHECK(s1.memory_usage() == s2.memory_usage());
        // Same quantiles at all tested percentiles
        for (double q : {0.1, 0.25, 0.5, 0.75, 0.9}) {
            CHECK(s1.quantile(q) ==
                  doctest::Approx(s2.quantile(q)).epsilon(0.001));
        }
    }

    TEST_CASE("DDSketch - Gap interpolation") {
        DDSketch sketch;
        // Bimodal: cluster at 10, cluster at 1000
        for (int i = 0; i < 50; ++i) sketch.add(10.0);
        for (int i = 0; i < 50; ++i) sketch.add(1000.0);

        double p50 = sketch.quantile(0.5);
        // p50 should fall between the two clusters
        CHECK(p50 > 10.0);
        CHECK(p50 < 1000.0);
    }

    TEST_CASE("DDSketch - Reset") {
        DDSketch sketch;
        for (int i = 1; i <= 100; ++i) sketch.add(static_cast<double>(i));
        CHECK_FALSE(sketch.empty());

        sketch.reset();
        CHECK(sketch.empty());
        CHECK(sketch.count() == 0);
        CHECK(std::isnan(sketch.quantile(0.5)));
    }

    TEST_CASE("DDSketch - repeated values keep a sparse group small") {
        DDSketch sketch;
        for (int i = 0; i < 1000; ++i)
            for (int j = 0; j < 10; ++j) sketch.add(std::pow(10.0, j));
        CHECK(sketch.memory_usage() < 512);
        const auto bins = sketch.bins();
        REQUIRE(bins.size() == 10);
        for (const auto& bin : bins) CHECK(bin.count == 1000);
        sketch.add(1, 65000);
        const auto grown = sketch.bins();
        REQUIRE(grown.size() == 10);
        CHECK(grown.front().count == 66000);
        CHECK(sketch.count() == 75000);
    }

    TEST_CASE("DDSketch - sparse groups grow without changing their bins") {
        DDSketch group;
        for (int i = 9; i >= 0; --i) group.add(std::pow(10, i));
        CHECK(group.memory_usage() < 512);
        const auto bytes = group.serialize();
        auto dense = DDSketch::deserialize(bytes.data(), bytes.size());
        CHECK(dense.serialize() == bytes);
        for (int i = 0; i < 40; ++i) {
            group.add(i);
            dense.add(i);
            CHECK(group.serialize() == dense.serialize());
        }
        const auto before = group.count();
        group.merge(group);
        CHECK(group.count() == before * 2);
        CHECK(group.quantile(0.5) == dense.quantile(0.5));
    }

    TEST_CASE("DDSketch - Memory usage") {
        DDSketch sketch;
        std::size_t base = sketch.memory_usage();
        CHECK(base == sizeof(DDSketch));

        for (int i = 1; i <= 1000; ++i) sketch.add(static_cast<double>(i));
        CHECK(sketch.memory_usage() > base);
        CHECK(sketch.memory_usage() ==
              base + sketch.store_bins() * sizeof(std::uint32_t));
        const auto positive = sketch.memory_usage();
        for (int i = 1; i <= 1000; ++i) sketch.add(-i);
        CHECK(sketch.memory_usage() >= positive + (positive - base));
        sketch.reset();
        CHECK(sketch.memory_usage() == base);
    }

    TEST_CASE("DDSketch - a large store holds only the bins in use") {
        using Big = dftracer::utils::dataframe::BasicDDSketch<2048>;
        Big narrow(0.01);
        CHECK(narrow.store_bins() == 0);
        for (int i = 0; i < 1000; ++i) narrow.add(100.0 + i % 10);
        CHECK(narrow.store_bins() < 64);
        CHECK(narrow.memory_usage() < sizeof(Big) + 64 * sizeof(std::uint32_t));
    }

    TEST_CASE("DDSketch - a large store grows the same way up and down") {
        using Big = dftracer::utils::dataframe::BasicDDSketch<2048>;
        // Up grows the store at its end, down shifts it at its start; both
        // must hold the same bins, also after a merge and a round trip.
        Big up(0.01), down(0.01), half_a(0.01), half_b(0.01);
        dstd::Vector<double> v;
        for (int i = 1; i <= 3000; ++i) v.push_back(i * 0.37);
        for (double x : v) up.add(x);
        for (auto it = v.rbegin(); it != v.rend(); ++it) down.add(*it);
        for (std::size_t i = 0; i < v.size(); ++i)
            (i % 2 ? half_a : half_b).add(v[i]);
        half_a.merge(half_b);
        const auto bytes = up.serialize();
        const Big back = Big::deserialize(bytes.data(), bytes.size());
        const auto want = up.bins();
        CHECK(want.size() > 100);
        for (const Big* s : dstd::Vector<const Big*>{&down, &half_a, &back}) {
            const auto got = s->bins();
            REQUIRE(got.size() == want.size());
            for (std::size_t i = 0; i < want.size(); ++i)
                CHECK(got[i].count == want[i].count);
            CHECK(s->quantile(0.5) == up.quantile(0.5));
        }
        CHECK(down.serialize() == bytes);
    }

    TEST_CASE("DDSketch - a large store collapses past its bin limit") {
        using Big = dftracer::utils::dataframe::BasicDDSketch<2048>;
        Big wide(0.001);
        for (int e = -40; e <= 40; ++e) wide.add(std::pow(10.0, e));
        CHECK(wide.store_bins() == 2048);
        CHECK(wide.count() == 81);
        CHECK(wide.quantile(0.99) > 1e30);
    }

    TEST_CASE("DDSketch - a low value after a collapse keeps its own bin") {
        // A value far below the first collapses the store; a value in reach
        // of the highest key then gets its own bin, not the highest one.
        DDSketch sketch(0.01);
        sketch.add(100.0);
        sketch.add(1e-30);
        sketch.add(50.0);
        CHECK(std::abs(sketch.quantile(0.5) - 50.0) < 0.02 * 50.0);

        // So a merge of two parts ranks as one sketch of every value.
        DDSketch all(0.01), low(0.01), high(0.01);
        for (const double v : {0.85, 0.0147, 0.685, 0.768, 0.341}) {
            all.add(v);
            (v > 0.8 || v < 0.1 ? high : low).add(v);
        }
        high.merge(low);
        CHECK(high.quantile(0.6) == all.quantile(0.6));
        CHECK(std::abs(all.quantile(0.6) - 0.685) < 0.02 * 0.685);

        // The same for the store that grows.
        MergeSketch grows(0.01);
        grows.add(1e10);
        grows.add(1e-300);
        grows.add(5e9);
        CHECK(std::abs(grows.quantile(0.5) - 5e9) < 0.02 * 5e9);
    }

    TEST_CASE("DDSketch - Relative accuracy") {
        double accuracy = 0.01;
        DDSketch sketch(accuracy);
        for (int i = 1; i <= 10000; ++i) {
            sketch.add(static_cast<double>(i));
        }

        // Check that all tested quantiles are within relative error
        for (double q : {0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99}) {
            double expected = q * 10000.0;
            double actual = sketch.quantile(q);
            double rel_error = std::abs(actual - expected) / expected;
            CHECK(rel_error < 0.05);  // Allow some slack beyond pure bin error
        }
    }
}
