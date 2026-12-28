// SPDX-License-Identifier: MIT
// The traced run: each process's span from its dftracer start record to its
// end record, or to its last event when the end record is missing.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz/scan.h>
#include <dftracer/utils/domains/server/viz_api.h>
#include <dftracer/utils/domains/server/viz_summary.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <doctest/doctest.h>
#include <domains/server/viz_serve.h>
#include <simdjson.h>
#include <testing_utilities.h>

#include <cmath>
#include <limits>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;
using namespace dftracer::utils::domains::server::viz_test;

namespace {

dstd::String start_event(long ts, long pid) {
    return "{\"name\":\"start\",\"cat\":\"dftracer\",\"ts\":" +
           dstd::to_string(ts) +
           ",\"dur\":0,\"ph\":1,\"pid\":" + dstd::to_string(pid) +
           ",\"tid\":1,\"args\":{\"ppid\":1}}\n";
}

dstd::String event(long ts, long pid, int ph = 1) {
    return "{\"name\":\"read\",\"cat\":\"POSIX\",\"ts\":" +
           dstd::to_string(ts) + ",\"dur\":40,\"ph\":" + dstd::to_string(ph) +
           ",\"pid\":" + dstd::to_string(pid) + ",\"tid\":1}\n";
}

dstd::String end_record(long ts, long pid) {
    return "{\"name\":\"end\",\"cat\":\"dftracer\",\"ts\":" +
           dstd::to_string(ts) +
           ",\"dur\":0,\"ph\":1,\"pid\":" + dstd::to_string(pid) +
           ",\"tid\":1,\"args\":{\"num_events\":3}}\n";
}

// Two processes start at 1000000 and 1000500 and write no end record. Two
// records of process 7 carry times far before any start. Process 9 ends inside
// the run and has one record far after it.
dstd::String open_trace() {
    dstd::String t = "[\n";
    t += event(100, 7);
    t += event(200, 7);
    t += start_event(1000000, 7);
    t += start_event(1000500, 8);
    for (int i = 0; i < 50; ++i) {
        t += event(1000100 + i * 100, 7);
        t += event(1000600 + i * 100, 8);
    }
    t += start_event(1001000, 9);
    t += event(1001100, 9);
    t += end_record(1002000, 9);
    t += event(9000000, 9);
    t += "]\n";
    return t;
}

// Two processes run from 1000000 to 1006000 with end records. One record of
// each lies far outside the run.
dstd::String closed_trace() {
    dstd::String t = "[\n";
    t += event(100, 7);
    t += start_event(1000000, 7);
    t += start_event(1000000, 8);
    for (int i = 0; i < 50; ++i) {
        t += event(1000100 + i * 100, 7);
        t += event(1000100 + i * 100, 8);
    }
    t += end_record(1006000, 7);
    t += end_record(1006000, 8);
    t += event(9000000, 8);
    t += "]\n";
    return t;
}

// Events in the density view of [begin, end]: read spans and folded blocks.
// App spans do not count; their start and end records fold into blocks.
double events_in(Router& router, long begin, long end) {
    const dstd::String body =
        get_body(router, "/api/viz/density?begin=" + dstd::to_string(begin) +
                             "&end=" + dstd::to_string(end) +
                             "&width=1000&ts_normalize=0&summary=2");
    simdjson::dom::parser parser;
    auto root = parser.parse(simdjson::padded_string(body));
    REQUIRE(!root.error());
    double n = 0;
    for (auto e : root.value()["events"].get_array()) {
        auto name = e["name"];
        if (!name.error() && name.get_string().value_unsafe() == "read") ++n;
    }
    for (auto b : root.value()["density"].get_array())
        n += b["count"].get_double().value_unsafe();
    return n;
}

// I/O ops in the counter view of [begin, end].
double ops_in(Router& router, long begin, long end) {
    const dstd::String body =
        get_body(router, "/api/viz/counters?begin=" + dstd::to_string(begin) +
                             "&end=" + dstd::to_string(end) +
                             "&buckets=100&ts_normalize=0");
    simdjson::dom::parser parser;
    auto root = parser.parse(simdjson::padded_string(body));
    REQUIRE(!root.error());
    double n = 0;
    for (auto v : root.value()["ops"].get_array())
        n += v.get_double().value_unsafe();
    return n;
}

}  // namespace

TEST_SUITE("viz_run") {
    TEST_CASE("a process with no end record spans to its last event") {
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_open");
        auto index = build_index(open_trace(), dir);
        Router router;
        register_viz_api(router, *index);
        get_body(router, "/api/viz/breaks?ts_normalize=0");
        const VizSummary* s = index->viz_summary();
        REQUIRE(s != nullptr);
        REQUIRE(s->app_spans.size() == 3);
        for (const auto& sp : s->app_spans) {
            if (sp.pid == 9) {
                CHECK(sp.begin == 1001000);
                CHECK(sp.end == 1002000);
            } else if (sp.pid == 7) {
                CHECK(sp.begin == 1000000);
                CHECK(sp.end == 1000100 + 49 * 100 + 40);
            } else {
                CHECK(sp.pid == 8);
                CHECK(sp.begin == 1000500);
                CHECK(sp.end == 1000600 + 49 * 100 + 40);
            }
        }
    }

    TEST_CASE("an app span shows the command its hash record names") {
        const dstd::String t =
            "[\n"
            "{\"name\":\"SH\",\"cat\":\"dftracer\",\"ph\":4,\"pid\":3,"
            "\"tid\":1,\"args\":{\"name\":\"/bin/train\",\"value\":\"h1\"}}\n"
            "{\"name\":\"start\",\"cat\":\"dftracer\",\"ts\":1000,"
            "\"dur\":0,\"ph\":1,\"pid\":3,\"tid\":1,"
            "\"args\":{\"exec_hash\":\"h1\"}}\n" +
            event(1100, 3) + end_record(2000, 3) + "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_app");
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body = get_body(
            router,
            "/api/viz/events?begin=0&end=10000&summary=1&ts_normalize=0");
        CHECK(body.find(R"("app":"/bin/train")") != dstd::String::npos);
    }

    TEST_CASE("the process tree counts the bytes and calls of I/O") {
        const auto call = [](dstd::StringView name, dstd::StringView cat,
                             int ret) {
            return dstd::fmt<
                "{\"name\":\"{}\",\"cat\":\"{}\",\"ts\":1000,\"dur\":5,"
                "\"ph\":1,\"pid\":5,\"tid\":1,\"args\":{\"ret\":{}}}\n">(
                name, cat, ret);
        };
        const dstd::String t =
            "[\n" + call("open", "POSIX", 3) + call("read", "POSIX", 100) +
            call("fwrite", "STDIO", 20) + event(9000, 5) + "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_tree");
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router, "/api/viz/proctree?ts_normalize=0");
        const auto holds = [&](dstd::StringView member) {
            const std::size_t at = body.find(member);
            return at != dstd::String::npos &&
                   dstd::StringView(",}").find(body[at + member.size()]) !=
                       dstd::StringView::npos;
        };
        CHECK(holds(R"("bytes":120)"));
        CHECK(holds(R"("io_ops":4)"));
    }

    TEST_CASE("the process tree takes a rank written in another file") {
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_rank");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        gzip_member_helpers::write_single_member(
            dir / "a.pfw.gz", "[\n" + event(1000, 5) + event(2000, 5) + "]\n");
        gzip_member_helpers::write_single_member(
            dir / "b.pfw.gz",
            "[\n{\"name\":\"PR\",\"cat\":\"dftracer\",\"ph\":4,\"pid\":5,"
            "\"tid\":1,\"args\":{\"name\":\"rank\",\"value\":\"7\"}}\n]\n");
        auto index = index_over(dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router, "/api/viz/proctree?ts_normalize=0");
        CHECK(body.find(R"("rank":"7")") != dstd::String::npos);
    }

    TEST_CASE("a zoomed out window leaves out long events after its end") {
        dstd::String t = closed_trace();
        t.resize(t.size() - 2);
        const auto wide = [](dstd::StringView name, long ts) {
            return dstd::fmt<
                "{\"name\":\"{}\",\"cat\":\"POSIX\",\"ts\":{},\"dur\":1000,"
                "\"ph\":1,\"pid\":7,\"tid\":1}\n">(name, ts);
        };
        t += wide("inside", 1002000) + wide("after", 1090000) + "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_after");
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body = get_body(
            router,
            "/api/viz/events?begin=1000000&end=1080000&width=320&summary=1"
            "&ts_normalize=0");
        CHECK(body.find(R"("inside")") != dstd::String::npos);
        CHECK(body.find(R"("after")") == dstd::String::npos);
    }

    TEST_CASE("the coarsest level with cells fine enough answers") {
        VizSummary s;
        s.levels.resize(2);
        s.levels[0].bucket_us = 4;
        s.levels[1].bucket_us = 1;
        const VizSummary::Level* level = s.level_for(32);
        REQUIRE(level != nullptr);
        CHECK(level->bucket_us == 4);
    }

    TEST_CASE("breaks give the run window and the events outside it") {
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_breaks");
        auto index = build_index(open_trace(), dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router, "/api/viz/breaks?ts_normalize=0");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        REQUIRE(!root.error());
        auto run = root.value()["run"];
        REQUIRE(!run.error());
        CHECK(run["begin"].get_double().value_unsafe() == 1000000);
        CHECK(run["end"].get_double().value_unsafe() ==
              1000600 + 49 * 100 + 40);
        CHECK(root.value()["outside"].get_uint64().value_unsafe() == 3);
        CHECK_FALSE(root.value()["multi_run"].get_bool().value_unsafe());
    }

    // Counters and aggregates carry no dur but still end an open span.
    TEST_CASE("a counter or an aggregate ends an open span") {
        dstd::String t = "[\n";
        t += start_event(1000, 3);
        t += event(1100, 3);
        t += "{\"name\":\"mem\",\"cat\":\"sys\",\"ts\":5000,\"ph\":2,"
             "\"pid\":3,\"tid\":1,\"args\":{\"v\":1}}\n";
        t += start_event(1000, 4);
        t += event(1100, 4);
        t += "{\"name\":\"r\",\"cat\":\"POSIX\",\"ts\":6000,\"ph\":3,"
             "\"pid\":4,\"tid\":1,\"args\":{\"dftu_cnt\":2,\"dur_sum\":3}}\n";
        t += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_counter");
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        get_body(router, "/api/viz/breaks?ts_normalize=0");
        const VizSummary* s = index->viz_summary();
        REQUIRE(s != nullptr);
        REQUIRE(s->app_spans.size() == 2);
        for (const auto& sp : s->app_spans)
            CHECK(sp.end == (sp.pid == 3 ? 5000u : 6000u));
    }

    // A process with no event after its start record has no span to draw.
    TEST_CASE("an open process with nothing after its start gets no span") {
        dstd::String t = "[\n";
        t += event(500, 2);
        t += start_event(1000, 2);
        t += start_event(1000, 3);
        t += event(1100, 3);
        t += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_empty");
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        get_body(router, "/api/viz/breaks?ts_normalize=0");
        const VizSummary* s = index->viz_summary();
        REQUIRE(s != nullptr);
        REQUIRE(s->app_spans.size() == 1);
        CHECK(s->app_spans.front().pid == 3);
    }

    // The index skips a file whose first time is 0 when it takes the global
    // minimum, so a start at 0 lies before it.
    TEST_CASE("a run that starts at 0 normalizes to 0") {
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_zero");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        gzip_member_helpers::write_single_member(
            dir / "a.pfw.gz",
            "[\n" + start_event(0, 5) + event(100, 5) + "]\n");
        gzip_member_helpers::write_single_member(
            dir / "b.pfw.gz", "[\n" + event(1000, 6) + "]\n");
        auto index = index_over(dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body = get_body(router, "/api/viz/breaks");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        REQUIRE(!root.error());
        auto run = root.value()["run"];
        REQUIRE(!run.error());
        CHECK(run["begin"].get_double().value_unsafe() == 0);
        CHECK(run["end"].get_double().value_unsafe() < 1000);
        CHECK(root.value()["outside"].get_uint64().value_unsafe() == 1);
    }

    TEST_CASE("breaks give no run window without start records") {
        dstd::String t = "[\n";
        for (int i = 0; i < 10; ++i) t += event(1000 + i * 100, 1);
        t += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_none");
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body =
            get_body(router, "/api/viz/breaks?ts_normalize=0");
        simdjson::dom::parser parser;
        auto root = parser.parse(
            simdjson::padded_string(simdjson::padded_string(body)));
        REQUIRE(!root.error());
        CHECK(root.value()["run"].error());
    }

    TEST_CASE("a pid or tid past the int64 range saturates") {
        CHECK(saturate_i64(std::nan("")) == 0);
        CHECK(saturate_i64(1e30) == std::numeric_limits<std::int64_t>::max());
        CHECK(saturate_i64(-1e30) == std::numeric_limits<std::int64_t>::min());
        CHECK(saturate_i64(9223372036854775808.0) ==
              std::numeric_limits<std::int64_t>::max());
        CHECK(saturate_i64(-42.9) == -42);
    }

    TEST_CASE("the levels cover the run and keep records outside it whole") {
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_levels");
        auto index = build_index(closed_trace(), dir);
        Router router;
        register_viz_api(router, *index);
        CHECK(events_in(router, 0, 9100000) == doctest::Approx(106));
        const VizSummary* s = index->viz_summary();
        REQUIRE(s != nullptr);
        CHECK(s->t_begin == 1000000);
        CHECK(s->t_end == 1006001);
        dstd::Vector<std::uint64_t> outside;
        for (const auto& sp : s->long_events)
            if (sp.begin < s->t_begin || sp.begin >= s->t_end)
                outside.push_back(sp.begin);
        std::sort(outside.begin(), outside.end());
        CHECK(outside == dstd::Vector<std::uint64_t>{100, 9000000});
        CHECK(events_in(router, 0, 500000) == doctest::Approx(1));
        CHECK(events_in(router, 999000, 1007000) == doctest::Approx(104));
        CHECK(events_in(router, 8000000, 9100000) == doctest::Approx(1));
        // The two end records at the run's last time.
        CHECK(events_in(router, 1006000, 1007000) == doctest::Approx(2));
    }

    TEST_CASE("i/o records outside the run count at their own time") {
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_ops");
        auto index = build_index(closed_trace(), dir);
        Router router;
        register_viz_api(router, *index);
        CHECK(ops_in(router, 0, 9100000) == doctest::Approx(102));
        CHECK(ops_in(router, 0, 500000) == doctest::Approx(1));
        CHECK(ops_in(router, 999000, 1007000) == doctest::Approx(100));
        CHECK(ops_in(router, 8000000, 9100000) == doctest::Approx(1));
    }

    TEST_CASE("a record of no length at the window start is in the window") {
        dstd::String t = "[\n";
        t += "{\"name\":\"stat\",\"cat\":\"POSIX\",\"ts\":100,\"dur\":0,"
             "\"ph\":1,\"pid\":7,\"tid\":1}\n";
        t += start_event(1000000, 7);
        for (int i = 0; i < 10; ++i) t += event(1000100 + i * 100, 7);
        t += end_record(1002000, 7);
        t += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_point");
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String body = get_body(
            router,
            "/api/viz/density?begin=100&end=500000&width=1000&ts_normalize=0"
            "&summary=2");
        simdjson::dom::parser parser;
        auto root = parser.parse(simdjson::padded_string(body));
        REQUIRE(!root.error());
        double n = 0;
        for (auto b : root.value()["density"].get_array())
            n += b["count"].get_double().value_unsafe();
        CHECK(n == doctest::Approx(1));
    }

    // Pid 7 ends and starts again with no second end record.
    TEST_CASE("a start after the end record keeps the run open") {
        dstd::String t = "[\n";
        t += event(100, 7);
        t += start_event(1000000, 7);
        t += event(1000100, 7);
        t += end_record(1002000, 7);
        t += start_event(1003000, 7);
        for (int i = 0; i < 10; ++i) t += event(1003100 + i * 100, 7);
        t += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_restart");
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        get_body(router, "/api/viz/breaks?ts_normalize=0");
        const VizSummary* s = index->viz_summary();
        REQUIRE(s != nullptr);
        CHECK(s->t_begin == 1000000);
        CHECK(s->t_end == 1004000 + 40 + 1);
    }

    // The index leaves time 0 out of its minimum.
    TEST_CASE("a record at time 0 before the run is kept") {
        dstd::String t = "[\n";
        t += event(0, 7);
        t += start_event(1000000, 7);
        for (int i = 0; i < 10; ++i) t += event(1000100 + i * 100, 7);
        t += end_record(1002000, 7);
        t += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_at_zero");
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        CHECK(ops_in(router, 0, 500000) == doctest::Approx(1));
        const VizSummary* s = index->viz_summary();
        REQUIRE(s != nullptr);
        CHECK(s->t_begin == 1000000);
        bool kept = false;
        for (const auto& sp : s->long_events) kept = kept || sp.begin == 0;
        CHECK(kept);
    }

    // A time just past the run's end rounds down into the last cell.
    TEST_CASE("a fractional time at the run end is counted once") {
        dstd::String t = "[\n";
        t += start_event(1000000, 7);
        t += event(1000100, 7);
        t += end_record(1002000, 7);
        t += "{\"name\":\"read\",\"cat\":\"POSIX\",\"ts\":1002000.5,"
             "\"dur\":0,\"ph\":1,\"pid\":7,\"tid\":1}\n";
        t += event(9000000, 7);
        t += "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_frac");
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        CHECK(ops_in(router, 0, 9100000) == doctest::Approx(3));
        CHECK(ops_in(router, 1001000, 1003000) == doctest::Approx(1));
    }
}
