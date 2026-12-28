// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/analysis/statistics/statistics_query_utility.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <simdjson.h>
#include <task_result.h>

using namespace dftracer::utils;

using namespace dftracer::utils::domains::analysis::statistics;

static TraceStatistics make_test_stats() {
    TraceStatistics ts;
    ts.success = true;
    ts.chunk_count = 2;
    ts.file_path = dstd::Path("/test/file.pfw.gz");
    ts.index_path = dstd::Path("/test/file.pfw.gz.idx");

    // Simulate a variety of events
    ts.merged.update_from_event("read", "POSIX", 1, 1, 1000, 100);
    ts.merged.update_from_event("read", "POSIX", 1, 1, 2000, 200);
    ts.merged.update_from_event("write", "POSIX", 1, 2, 3000, 300);
    ts.merged.update_from_event("open", "storage", 2, 1, 4000, 50);
    ts.merged.update_from_event("close", "storage", 2, 1, 5000, 10);

    return ts;
}

// Runs `type` over the test stats, with `top_n` kept for the top-N queries.
static auto run_query(StatisticsQueryType type, std::size_t top_n = 0) {
    StatisticsQueryInput input;
    input.stats = make_test_stats();
    input.query_type = type;
    if (top_n > 0) input.top_n = top_n;
    StatisticsQueryUtility query;
    return dftu_utils_test::ok(query(input).get());
}

TEST_SUITE("StatisticsQueryUtility") {
    TEST_CASE("Query - SUMMARY populates all fields") {
        auto output = run_query(StatisticsQueryType::Summary);

        CHECK(output.total_events == 5);
        CHECK(output.query_type_name == "summary");
        CHECK(!output.results.empty());
        CHECK(output.duration_count == 5);
        CHECK(output.duration_mean_us == doctest::Approx(132.0));
        CHECK(output.time_span_seconds > 0.0);
    }

    TEST_CASE("Query - CATEGORIES returns sorted desc") {
        auto output = run_query(StatisticsQueryType::Categories);

        CHECK(output.results.size() == 2);
        // POSIX has 3 events, storage has 2
        CHECK(output.results[0].first == "POSIX");
        CHECK(output.results[0].second == 3);
        CHECK(output.results[1].first == "storage");
        CHECK(output.results[1].second == 2);
    }

    TEST_CASE("Query - NAMES returns sorted desc") {
        auto output = run_query(StatisticsQueryType::Names);

        CHECK(output.results.size() == 4);
        // read=2, write=1, open=1, close=1
        CHECK(output.results[0].first == "read");
        CHECK(output.results[0].second == 2);
    }

    TEST_CASE("Query - PID_TIDS") {
        auto output = run_query(StatisticsQueryType::PidTids);

        CHECK(!output.results.empty());
        // 1:1=2, 1:2=1, 2:1=2
        bool found_1_1 = false;
        for (const auto& [name, count] : output.results) {
            if (name == "1:1") {
                CHECK(count == 2);
                found_1_1 = true;
            }
        }
        CHECK(found_1_1);
    }

    TEST_CASE("Query - TIME_RANGE") {
        auto output = run_query(StatisticsQueryType::TimeRange);

        CHECK(output.min_timestamp_us == 1000);
        CHECK(output.max_timestamp_us == 5010);  // 5000 + 10
        CHECK(output.time_span_seconds > 0.0);
        simdjson::dom::parser parser;
        const simdjson::padded_string json(dstd::String(output.to_json()));
        const auto range = parser.parse(json)["time_range"];
        std::int64_t last = 0;
        CHECK(range["max_timestamp_us"].get(last) == simdjson::SUCCESS);
        CHECK(last == 5010);
        CHECK(range["time_span_seconds"].error() == simdjson::SUCCESS);
    }

    TEST_CASE("Query - DURATION_STATS") {
        auto output = run_query(StatisticsQueryType::DurationStats);

        CHECK(output.duration_count == 5);
        CHECK(output.duration_mean_us == doctest::Approx(132.0));
        CHECK(output.duration_stddev_us > 0.0);
        CHECK(output.duration_min_us == 10);
        CHECK(output.duration_max_us == 300);
    }

    TEST_CASE("Query - TOP_N_NAMES") {
        auto output = run_query(StatisticsQueryType::TopNNames, 2);

        CHECK(output.results.size() == 2);
        // Top 2: read=2, then one of write/open/close=1
        CHECK(output.results[0].first == "read");
        CHECK(output.results[0].second == 2);
        CHECK(output.results[1].second == 1);
    }

    TEST_CASE("Query - TOP_N_CATEGORIES") {
        auto output = run_query(StatisticsQueryType::TopNCategories, 1);

        CHECK(output.results.size() == 1);
        CHECK(output.results[0].first == "POSIX");
        CHECK(output.results[0].second == 3);
    }

    TEST_CASE("Query - to_json produces valid JSON for each query type") {
        auto stats = make_test_stats();

        StatisticsQueryType types[] = {
            StatisticsQueryType::Summary,       StatisticsQueryType::Categories,
            StatisticsQueryType::Names,         StatisticsQueryType::TimeRange,
            StatisticsQueryType::DurationStats, StatisticsQueryType::TopNNames,
        };

        StatisticsQueryUtility query;

        for (auto qt : types) {
            StatisticsQueryInput input;
            input.stats = stats;
            input.query_type = qt;
            input.top_n = 5;

            auto output = dftu_utils_test::ok(query(input).get());
            dstd::String json = dstd::String(output.to_json());

            simdjson::dom::parser parser;
            auto result = parser.parse(simdjson::padded_string(json));
            REQUIRE(!result.error());

            auto root = result.value_unsafe();
            REQUIRE(root.is_object());

            // query_type field should always be present
            CHECK(!root["query_type"].error());
            CHECK(!root["total_events"].error());
        }
    }
}
