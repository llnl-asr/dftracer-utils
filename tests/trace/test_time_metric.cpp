// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/time_metric.h>
#include <dftracer/utils/trace/time_metric_event.h>
#include <doctest/doctest.h>

#include <cmath>
#include <cstdint>
#include <type_traits>

using namespace dftracer::utils;

using namespace dftracer::utils::trace;

namespace {

template <class Fn, class Row, std::size_t N>
void check_each(Fn fn, const Row (&rows)[N]) {
    for (const auto& [key, expected] : rows) {
        CAPTURE(key);
        CHECK(fn(key) == expected);
    }
}

static_assert(std::is_convertible_v<std::uint64_t, TimeBound>);
static_assert(std::is_convertible_v<double, TimeBound>);
static_assert(!std::is_constructible_v<TimeBound, bool>);
static_assert(TimeBound(UINT64_MAX).first() == UINT64_MAX);
static_assert(TimeBound(UINT64_MAX - 1) < TimeBound(UINT64_MAX));
static_assert(TimeBound(7) == TimeBound(std::uint64_t{7}));

}  // namespace

TEST_SUITE("TimeMetric") {
    TEST_CASE("two edges are equal when they bound the same times") {
        constexpr std::uint64_t ODD = (std::uint64_t{1} << 53) + 1;
        CHECK(TimeBound(7) == TimeBound(7.0));
        CHECK(TimeBound(7) != TimeBound(7.5));
        CHECK(TimeBound(ODD) != TimeBound(ODD - 1));
        CHECK(TimeBound(ODD - 1) == TimeBound(0x1p53));
        CHECK(TimeBound(UINT64_MAX) != TimeBound(0x1p64));
        CHECK(TimeBound(-1) != TimeBound(0));
    }

    TEST_CASE("an edge of a window keeps each digit of a whole number") {
        constexpr std::uint64_t ODD = (std::uint64_t{1} << 53) + 1;
        CHECK(TimeBound(ODD).first() == ODD);
        CHECK(TimeBound(ODD).is_rounded());
        CHECK(TimeBound(ODD - 1) < TimeBound(ODD));
        CHECK_FALSE(TimeBound(ODD) < TimeBound(ODD - 1));
        CHECK(TimeBound(ODD).is_after(ODD - 1));
        CHECK_FALSE(TimeBound(ODD).is_after(ODD));
        CHECK(TimeBound(ODD).is_before(ODD + 1));
        CHECK(TimeBound(UINT64_MAX).first() == UINT64_MAX);
        CHECK(TimeBound(1.5).first() == 2);
        CHECK(TimeBound(-3).first() == 0);
        CHECK(TimeBound(-0.5).first() == 0);
        CHECK_FALSE(TimeBound(0x1p64).first().has_value());
        CHECK_FALSE(TimeBound(std::nan("")).first().has_value());
    }

    TEST_CASE("parse and to_string round-trip") {
        const dstd::Pair<const char*, TimeMetric> parsed[] = {
            {"NS", TimeMetric::Ns}, {"US", TimeMetric::Us},
            {"MS", TimeMetric::Ms}, {"SEC", TimeMetric::Sec},
            {"", TimeMetric::Us},   {"bogus", TimeMetric::Us}};
        check_each(parse_time_metric, parsed);
        const dstd::Pair<TimeMetric, const char*> named[] = {
            {TimeMetric::Ns, "NS"},
            {TimeMetric::Sec, "SEC"},
            {TimeMetric::Us, "US"}};
        check_each(time_metric_to_string, named);
    }

    TEST_CASE("scale_to_us") {
        CHECK(scale_to_us(TimeMetric::Us, 5) == 5);
        CHECK(scale_to_us(TimeMetric::Ns, 5000000000ULL) == 5000000ULL);
        CHECK(scale_to_us(TimeMetric::Ms, 5) == 5000ULL);
        CHECK(scale_to_us(TimeMetric::Sec, 5) == 5000000ULL);
    }

    TEST_CASE("scale_between arbitrary units") {
        // The last row downscales and truncates sub-unit precision.
        const struct {
            TimeMetric from;
            TimeMetric to;
            std::uint64_t value;
            std::uint64_t expected;
        } rows[] = {
            {TimeMetric::Ns, TimeMetric::Us, 5000, 5},
            {TimeMetric::Ns, TimeMetric::Ms, 5000000, 5},
            {TimeMetric::Sec, TimeMetric::Ns, 2, 2000000000ULL},
            {TimeMetric::Ms, TimeMetric::Us, 3, 3000},
            {TimeMetric::Us, TimeMetric::Us, 42, 42},
            {TimeMetric::Ns, TimeMetric::Us, 1500, 1},
        };
        for (const auto& row : rows) {
            CAPTURE(row.value);
            CHECK(scale_between(row.from, row.to, row.value) == row.expected);
        }
    }

    TEST_CASE("extract_time_metric from CM event") {
        DFTracerEvent ev;
        ev.phase = RecordPhase::Metadata;
        ev.name = "CM";
        ev.args.set_valid(true);
        ev.args.insert("name", dstd::String("time_metric"));
        ev.args.insert("value", dstd::String("NS"));
        TimeMetric out = TimeMetric::Us;
        CHECK(extract_time_metric(ev, out));
        CHECK(out == TimeMetric::Ns);
    }

    TEST_CASE("extract_time_metric ignores non-CM events") {
        DFTracerEvent ev;
        ev.phase = RecordPhase::Complete;
        ev.name = "read";
        TimeMetric out = TimeMetric::Us;
        CHECK_FALSE(extract_time_metric(ev, out));
        CHECK(out == TimeMetric::Us);
    }
}
