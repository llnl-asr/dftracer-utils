// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/time_metric_event.h>
#include <doctest/doctest.h>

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

}  // namespace

TEST_SUITE("TimeMetric") {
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
