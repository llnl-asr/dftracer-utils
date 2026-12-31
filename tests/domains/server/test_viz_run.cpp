// SPDX-License-Identifier: MIT
// The traced run: each process's span from its dftracer start record to its
// end record, or to its last event when the end record is missing.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <budget_guard.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz/internal.h>
#include <dftracer/utils/domains/server/viz/scan.h>
#include <dftracer/utils/domains/server/viz_api.h>
#include <dftracer/utils/domains/server/viz_summary.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/pair.h>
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

dstd::String start_event(std::int64_t ts, long pid) {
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

dstd::String end_record(std::int64_t ts, long pid) {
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

constexpr std::size_t LARGE_BUDGET = std::size_t{3} << 30;
constexpr std::size_t SMALL_BUDGET = std::size_t{64} << 20;

struct Totals {
    std::uint64_t count = 0;
    std::uint64_t busy = 0;
    double ops = 0;
};

Totals totals_of(const VizSummary::Level& level) {
    Totals out;
    for (const auto& lane : level.lanes)
        for (const auto& cell : lane.cells) {
            out.count += cell.count;
            out.busy += cell.total;
        }
    for (double n : level.ops) out.ops += n;
    return out;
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
double events_of(dstd::StringView body) {
    simdjson::dom::parser parser;
    auto root = parser.parse(simdjson::padded_string(body));
    REQUIRE(!root.error());
    double n = 0;
    for (auto e : root.value()["events"].get_array()) {
        auto name = e["name"];
        if (!name.error() && name.get_string().value_unsafe() == "read") ++n;
    }
    // The events route has no blocks.
    if (auto blocks = root.value()["density"]; !blocks.error())
        for (auto b : blocks.get_array())
            n += b["count"].get_double().value_unsafe();
    return n;
}

double events_in(Router& router, long begin, long end) {
    return events_of(
        get_body(router, "/api/viz/density?begin=" + dstd::to_string(begin) +
                             "&end=" + dstd::to_string(end) +
                             "&width=1000&ts_normalize=0&summary=2"));
}

// The "read" calls of a stats answer.
double calls_of(dstd::StringView body) {
    simdjson::dom::parser parser;
    auto root = parser.parse(simdjson::padded_string(body));
    REQUIRE(!root.error());
    double n = 0;
    for (auto row : root.value()["names"].get_array())
        if (row["name"].get_string().value_unsafe() == "read")
            n += row["count"].get_double().value_unsafe();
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

    TEST_CASE("the saved counters hold a call with no duration") {
        const auto call = [](long ts, dstd::StringView name, int ret,
                             dstd::StringView dur) {
            return dstd::fmt<
                "{\"name\":\"{}\",\"cat\":\"POSIX\",\"ts\":{},{}\"ph\":1,"
                "\"pid\":7,\"tid\":1,\"args\":{\"ret\":{}}}\n">(name, ts, dur,
                                                                ret);
        };
        // Two calls of each kind lie outside the traced run.
        const dstd::StringView has = "\"dur\":5,";
        const dstd::String t =
            "[\n" + start_event(1000000, 7) + call(100, "read", 1, "") +
            call(200, "read", 2, has) + call(1000500, "read", 10, "") +
            call(1000600, "write", 20, "") + call(1000700, "read", 40, has) +
            call(1006000, "read", 0, has) + call(3000000, "write", 100, "") +
            call(3000100, "read", 200, has) + end_record(1006000, 7) + "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_no_dur");
        auto index = build_index(t, dir);
        const auto check = [&](TraceIndex& served) {
            Router router;
            register_viz_api(router, served);
            const dstd::String file =
                "&file=" + dstd::String((dir / "trace.pfw.gz").str());
            const struct {
                const char* window;
                double read, write, ops;
            } windows[] = {
                {"begin=0&end=4000000", 253, 120, 8},
                {"begin=1000000&end=1006000", 50, 20, 3},
                {"begin=0&end=500000", 3, 0, 2},
                {"begin=2000000&end=4000000", 200, 100, 2},
                // The run ends where this window starts.
                {"begin=1006001&end=4000000", 200, 100, 2},
            };
            for (const auto& w : windows) {
                // The first answer is from the summary, the other from a scan.
                for (const dstd::String& from : {dstd::String(), file}) {
                    CAPTURE(w.window);
                    CAPTURE(from);
                    simdjson::dom::parser parser;
                    const dstd::String body = get_body(
                        router, "/api/viz/counters?buckets=16&ts_normalize=0&" +
                                    dstd::String(w.window) + from);
                    auto root = parser.parse(simdjson::padded_string(body));
                    REQUIRE(!root.error());
                    const auto sum = [&](dstd::StringView key) {
                        double total = 0;
                        for (auto v : root.value()[key].get_array())
                            total += v.get_double().value_unsafe();
                        return total;
                    };
                    CHECK(sum("read_bytes") == w.read);
                    CHECK(sum("write_bytes") == w.write);
                    CHECK(sum("ops") == w.ops);
                }
            }
            const auto tree = [&](dstd::StringView from) {
                return get_body(
                    router,
                    dstd::fmt<"/api/viz/proctree?ts_normalize=0{}">(from));
            };
            CHECK(tree("").find("\"bytes\":373") != dstd::String::npos);
            CHECK(tree("") == tree(file));
        };
        check(*index);
        CHECK(index->viz_summary()->t_begin == 1000000);
        CHECK(index->viz_summary()->t_end == 1006001);
        // The next server takes the summary that this one stored.
        index.reset();
        auto again = index_over(dir);
        REQUIRE(again->viz_summary() != nullptr);
        check(*again);
    }

    TEST_CASE("many calls at time 0 stay out of the run") {
        const auto read = [](long ts) {
            return dstd::fmt<
                "{\"name\":\"read\",\"cat\":\"POSIX\",\"ts\":{},\"dur\":5,"
                "\"ph\":1,\"pid\":7,\"tid\":1,\"args\":{\"ret\":2}}\n">(ts);
        };
        const auto at_zero = VizSummary::MAX_LONG_EVENTS / 4 + 10;
        dstd::String t = "[\n";
        for (std::size_t i = 0; i < at_zero; ++i) t += read(0);
        t += read(1000) + read(9000) + "]\n";
        auto dir = dftu_utils_test::make_unique_test_path("viz_run_zero");
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        CHECK(ops_in(router, 0, 10000) == static_cast<double>(at_zero + 2));
        CHECK(ops_in(router, 900, 10000) == 2);
        REQUIRE(index->viz_summary() != nullptr);
        CHECK(index->viz_summary()->t_begin == 1000);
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

    TEST_CASE("a pid or tid past 2^53 is its own lane") {
        const auto dir = dftu_utils_test::make_unique_test_path("viz_big_ids");
        const std::uint64_t ids[] = {9007199254740992u, 9007199254740993u,
                                     9223372036854775807u, 9223372036854775808u,
                                     18446744073709551613u};
        dstd::String t = "[\n";
        for (const std::uint64_t id : ids)
            dstd::fmt_append<
                R"({"name":"read","cat":"POSIX","ts":1000,"dur":4,"ph":1,)"
                R"("pid":{},"tid":{}})"
                "\n">(t, id, id);
        t += "]\n";
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        for (const dstd::StringView view :
             {"/api/viz/density?width=1000", "/api/viz/events?summary=1"}) {
            const auto ask = [&](dstd::StringView more) {
                return events_of(get_body(
                    router, dstd::fmt<"{}&begin=0&end=2000&ts_normalize=0{}">(
                                view, more)));
            };
            CAPTURE(view);
            CHECK(ask("") == 5);
            for (const std::uint64_t id : ids) {
                CHECK(ask(dstd::fmt<"&pid={}">(id)) == 1);
                CHECK(ask(dstd::fmt<"&pid={}&tid={}">(id, id)) == 1);
            }
        }
        const auto tree =
            get_body(router, "/api/viz/proctree?begin=0&end=2000");
        CHECK(tree.find("9007199254740992") != dstd::String::npos);
        CHECK(tree.find("9007199254740993") != dstd::String::npos);
    }

    TEST_CASE("the largest id is not the id of an event that has none") {
        constexpr std::uint64_t TOP = std::numeric_limits<std::uint64_t>::max();
        const auto dir = dftu_utils_test::make_unique_test_path("viz_top_id");
        dstd::String t = "[\n";
        const auto add = [&t](std::uint64_t ts, dstd::StringView ids) {
            dstd::fmt_append<
                R"({"name":"read","cat":"POSIX","ts":{},"dur":4,"ph":1{}})"
                "\n">(t, ts, ids);
        };
        add(1000, "");
        add(1000, R"(,"pid":null,"tid":1)");
        add(1000, R"(,"pid":18446744073709551615,"tid":18446744073709551615)");
        add(1000, R"(,"pid":18446744073709551615,"tid":1)");
        add(1000, R"(,"pid":18446744073709551614,"tid":1)");
        add(1000, R"(,"pid":1,"tid":1)");
        t += "]\n";
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        // The summary answers the first one and a scan the others.
        for (const dstd::StringView view :
             {"/api/viz/density?width=1000",
              "/api/viz/density?width=1000&duql=dur%20%3E%200",
              "/api/viz/events?summary=1"}) {
            const auto ask = [&](dstd::StringView more) {
                return events_of(get_body(
                    router, dstd::fmt<"{}&begin=0&end=2000&ts_normalize=0{}">(
                                view, more)));
            };
            CAPTURE(view);
            CHECK(ask("") == 6);
            CHECK(ask("&pid=-1") == 2);
            CHECK(ask("&tid=-1") == 1);
            CHECK(ask(dstd::fmt<"&pid={}">(TOP)) == 2);
            CHECK(ask(dstd::fmt<"&pid={}">(TOP - 1)) == 1);
            CHECK(ask(dstd::fmt<"&pid={}&tid={}">(TOP, TOP)) == 1);
            CHECK(ask(dstd::fmt<"&pid={}&tid=1">(TOP)) == 1);
            for (const dstd::StringView none :
                 {"-1abc", "1abc", "-2", "18446744073709551616"})
                CHECK(ask(dstd::fmt<"&pid={}">(none)) == 0);
            for (const auto& [clause, want] :
                 {dstd::Pair<dstd::StringView, double>{
                      R"(lanes=[{"field":"pid","value":{}}])", 2},
                  {R"(filters=[{"field":"pid","op":"=","value":{}}])", 2},
                  {R"(filters=[{"field":"ts","op":">=","value":{}}])", 0},
                  {R"(filters=[{"field":"ts","op":"<","value":{}}])", 6}}) {
                dstd::String more(clause);
                more.replace(more.find("{}"), 2, dstd::to_string(TOP));
                CHECK(ask(dstd::fmt<"&{}">(more)) == want);
            }
        }
        // Six events at one time in five lanes.
        simdjson::dom::parser parser;
        const auto body = get_body(
            router,
            "/api/viz/density?width=1000&begin=0&end=9000000&ts_normalize=0");
        auto root = parser.parse(simdjson::padded_string(body));
        REQUIRE(!root.error());
        dstd::Map<dstd::String, std::uint64_t> lanes;
        for (auto block : root.value()["density"].get_array())
            lanes[dstd::fmt<"{} {}">(
                dstd::StringView(simdjson::minify(block["pid"].value())),
                dstd::StringView(simdjson::minify(block["tid"].value())))] +=
                block["count"].get_uint64().value();
        CHECK(lanes == dstd::Map<dstd::String, std::uint64_t>{
                           {"-1 -1", 1},
                           {"-1 1", 1},
                           {"1 1", 1},
                           {"18446744073709551614 1", 1},
                           {"18446744073709551615 1", 1},
                           {"18446744073709551615 18446744073709551615", 1}});
    }

    TEST_CASE("a time filter keeps each digit of a time past int64") {
        const auto dir = dftu_utils_test::make_unique_test_path("viz_top_ts");
        dstd::String trace = "[\n";
        for (const std::uint64_t ts : {UINT64_MAX, UINT64_MAX - 1})
            dstd::fmt_append<R"({"name":"read","cat":"POSIX","ts":{},"ph":1,)"
                             R"("dur":1000000000000000000,"pid":1,"tid":1})"
                             "\n">(trace, ts);
        auto index = build_index(trace + "]\n", dir);
        Router router;
        register_viz_api(router, *index);
        for (const auto& [filter, want] :
             {dstd::Pair<dstd::StringView, double>{
                  R"("op":">=","value":18446744073709551615)", 1},
              {R"("op":">=","value":"18446744073709551615")", 1},
              {R"("op":">","value":18446744073709551614)", 1},
              {R"("op":"=","value":18446744073709551614)", 1},
              {R"("op":">=","value":18446744073709551614)", 2},
              {R"("op":">","value":18446744073709551615)", 0}}) {
            CAPTURE(filter);
            for (const dstd::StringView view :
                 {"density?width=1000", "events?summary=1"})
                CHECK(events_of(get_body(
                          router,
                          dstd::fmt<"/api/viz/{}&begin=0&end=2e19&"
                                    "ts_normalize=0&filters=[{\"field\":"
                                    "\"ts\",{}}]">(view, filter))) == want);
            simdjson::dom::parser parser;
            const auto stats = parser.parse(simdjson::padded_string(
                get_body(router, dstd::fmt<"/api/viz/stats?begin=0&end=2e19&"
                                           "ts_normalize=0&filters=[{\"field\":"
                                           "\"ts\",{}}]">(filter))));
            CHECK(stats["count"].get_double().value() == want);
        }
    }

    TEST_CASE("a value that makes no filter shows no event") {
        const auto dir =
            dftu_utils_test::make_unique_test_path("viz_no_filter");
        auto index = build_index(closed_trace(), dir);
        Router router;
        register_viz_api(router, *index);
        const auto ask = [&](dstd::StringView more) {
            return events_of(get_body(
                router, dstd::fmt<"/api/viz/events?begin=999000&end=1007000"
                                  "&summary=1&ts_normalize=0&{}">(more)));
        };
        CHECK(ask(R"(filters=[{"field":"dur","op":">=","value":"40"}])") ==
              100);
        CHECK(ask(R"(filters=[{"field":"dur","op":">=","value":"40k"}])") == 0);
    }

    TEST_CASE("a duration of 2^64-1 keeps its size") {
        const auto dir = dftu_utils_test::make_unique_test_path("viz_top_dur");
        auto index = build_index(
            "[\n"
            R"({"name":"read","cat":"POSIX","ts":5,"dur":18446744073709551615,"ph":1,"pid":1,"tid":1})"
            "\n"
            R"({"name":"read","cat":"POSIX","ts":9,"dur":3,"ph":1,"pid":1,"tid":1})"
            "\n]\n",
            dir);
        Router router;
        register_viz_api(router, *index);
        CHECK(events_in(router, 0, 100) == 2);
        const VizSummary* s = index->viz_summary();
        REQUIRE(s != nullptr);
        CHECK(s->max_dur == std::numeric_limits<std::uint64_t>::max());
    }

    TEST_CASE("only the time of the event itself moves") {
        using TM = TraceIndex::TimeMetric;
        const auto moved = [](dstd::StringView event, TM metric) {
            return normalize_event_ts(dstd::String(event), 1000, metric);
        };
        CHECK(moved(R"({"args":{"ts":5000,"dur":8},"ts": 3000 ,"dur":7})",
                    TM::Us) ==
              R"({"args":{"ts":5000,"dur":8},"ts": 2000 ,"dur":7})");
        CHECK(moved(R"( {"dur":9000,"args":{"ts":5},"ts":51000,"ts":7})",
                    TM::Ns) == R"( {"dur":9,"args":{"ts":5},"ts":50,"ts":7})");
        CHECK(moved(R"({"\u0074s":3000,"args":{"ts":1}})", TM::Us) ==
              R"({"\u0074s":2000,"args":{"ts":1}})");
        CHECK(moved(R"({"args":{"ts":5000}})", TM::Us) ==
              R"({"args":{"ts":5000}})");
        CHECK(moved(R"({"ts":9007199254741993})", TM::Us) ==
              R"({"ts":9007199254740993})");
    }

    TEST_CASE("a lane and a filter of the id -1 find the events with none") {
        const auto dir = dftu_utils_test::make_unique_test_path("viz_no_id");
        const dstd::String t =
            "[\n"
            R"({"name":"read","cat":"POSIX","ts":10,"dur":4,"ph":1,"tid":1})"
            "\n"
            R"({"name":"read","cat":"POSIX","ts":20,"dur":4,"ph":1,"pid":7})"
            "\n"
            R"({"name":"read","cat":"POSIX","ts":30,"dur":4,"ph":1,"pid":null,"tid":null})"
            "\n"
            R"({"name":"read","cat":"POSIX","ts":40,"dur":4,"ph":1,"pid":7,"tid":1})"
            "\n]\n";
        auto index = build_index(t, dir);
        Router router;
        register_viz_api(router, *index);
        const auto ask = [&](dstd::StringView more) {
            return events_of(get_body(
                router, dstd::fmt<"/api/viz/events?begin=0&end=99&summary=1"
                                  "&ts_normalize=0&{}">(more)));
        };
        CHECK(ask("pid=-1") == 2);
        CHECK(ask(R"(lanes=[{"field":"pid","value":-1}])") == 2);
        CHECK(ask(R"(lanes={"field":"tid","value":"-1"})") == 2);
        CHECK(ask(R"(lanes=[{"field":"pid","value":-1},)"
                  R"({"field":"tid","value":-1}])") == 1);
        CHECK(ask(R"(filters=[{"field":"pid","op":"=","value":-1}])") == 2);
        CHECK(ask(R"(filters=[{"field":"tid","op":"=","value":"-1"}])") == 2);
        CHECK(ask(R"(lanes=[{"field":"pid","value":7}])") == 2);
        CHECK(ask(R"(filters=[{"field":"pid","op":"=","value":7}])") == 2);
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

    // One dense and one sparse file, so the workers coarsen by different steps.
    TEST_CASE("a small memory budget gives wider buckets and loses nothing") {
        constexpr int DENSE = 60'000;
        constexpr int SPARSE = 500;
        constexpr long END = 1000000 + DENSE * 7;
        dstd::String dense = "[\n" + start_event(1000000, 7);
        for (int i = 0; i < DENSE; ++i)
            dense += event(1000000 + i * 7, 7 + i % 3);
        dense += end_record(END, 7) + "]\n";
        dstd::String sparse = "[\n";
        for (int i = 0; i < SPARSE; ++i) sparse += event(1000000 + i * 800, 7);
        sparse += "]\n";
        const auto dir = dftu_utils_test::make_unique_test_path("viz_budget");
        const auto summary_at = [&](std::size_t budget, dstd::StringView name) {
            const dftu_utils_test::BudgetGuard guard(budget);
            REQUIRE(dstd::fs::create_directories(dir / name).has_value());
            gzip_member_helpers::write_single_member(
                dir / name / "dense.pfw.gz", dense);
            gzip_member_helpers::write_single_member(
                dir / name / "sparse.pfw.gz", sparse);
            auto index = index_over(dir / name);
            Router router;
            register_viz_api(router, *index);
            CHECK(events_in(router, 1000000, END) ==
                  doctest::Approx(DENSE + SPARSE + 2));
            return *index->viz_summary();
        };
        const VizSummary full = summary_at(LARGE_BUDGET, "full");
        const VizSummary small = summary_at(SMALL_BUDGET, "small");
        CHECK(full.levels.size() == VizSummary::EXTRA_LEVELS + 1);
        // Fewer than the budget allows, so a worker had to coarsen.
        CHECK(small.levels.size() == 1);
        CHECK(small.levels.back().nbuckets < full.levels.back().nbuckets);
        CHECK(small.levels.front().nbuckets >=
              VizSummary::MIN_BUCKETS_PER_LANE);
        const Totals want = totals_of(full.levels.back());
        for (const auto& level : small.levels) {
            const Totals got = totals_of(level);
            CHECK(got.count == want.count);
            CHECK(got.busy == want.busy);
            CHECK(got.ops == doctest::Approx(want.ops));
        }
    }

    TEST_CASE("a deep zoom finds the long events the summary had no room for") {
        constexpr int LONG_EVENTS = 40'000;
        const auto dir = dftu_utils_test::make_unique_test_path("viz_long");
        // The first events are the widest, so each list keeps them.
        constexpr int WIDEST = 100;
        dstd::String t = "[\n";
        for (int i = 0; i < LONG_EVENTS; ++i)
            t += "{\"name\":\"read\",\"cat\":\"POSIX\",\"ts\":" +
                 dstd::to_string(1000000 + i) + ",\"dur\":" +
                 dstd::to_string(i < WIDEST ? 200000 : 100000 + i % 1000) +
                 ",\"ph\":1,\"pid\":7,\"tid\":1}\n";
        t += "]\n";
        const dstd::String run = "[\n" + start_event(1000000, 7) +
                                 end_record(1000000 + 3 * LONG_EVENTS, 7) +
                                 "]\n";
        struct Answers {
            double density = 0;
            double stats = 0;
            double late = 0;
            double wide = 0;
            std::size_t listed = 0;
        };
        // Each worker lists its part of the cap, so many workers list less.
        const auto answers_with = [&](std::size_t workers,
                                      dstd::StringView name) {
            REQUIRE(dstd::fs::create_directories(dir / name).has_value());
            gzip_member_helpers::write_single_member(
                dir / name / "events.pfw.gz", t);
            auto index = build_index(run, dir / name, workers);
            Router router;
            register_viz_api(router, *index);
            const auto window = [](long lo, long length) {
                return "begin=" + dstd::to_string(lo) +
                       "&end=" + dstd::to_string(lo + length) +
                       "&ts_normalize=0";
            };
            const long all_open = 1000000 + 2 * LONG_EVENTS;
            Answers out;
            out.density = events_of(get_body(
                router, "/api/viz/density?" + window(all_open, 10) +
                            "&width=1000&summary=2&limit=0&lookback=200000"));
            out.stats = calls_of(
                get_body(router, "/api/viz/stats?" + window(all_open, 10)));
            // Only the widest events are still open here.
            out.late = calls_of(
                get_body(router, "/api/viz/stats?" + window(1190000, 10)));
            // The shortest event drawn is longer than the build's threshold for
            // the list and shorter than all events.
            out.wide = events_of(
                get_body(router, "/api/viz/events?" + window(100000, 2000000) +
                                     "&summary=1&width=320&limit=0"));
            out.listed = index->viz_summary()->long_events.size();
            return out;
        };
        const Answers full = answers_with(8, "full");
        const Answers cut = answers_with(256, "cut");
        CHECK(full.listed == LONG_EVENTS);
        CHECK(cut.listed < LONG_EVENTS);
        CHECK(full.density == doctest::Approx(LONG_EVENTS));
        CHECK(cut.density == full.density);
        CHECK(full.stats == doctest::Approx(LONG_EVENTS));
        CHECK(cut.stats == full.stats);
        CHECK(full.late == doctest::Approx(WIDEST));
        CHECK(cut.late == full.late);
        CHECK(full.wide == doctest::Approx(LONG_EVENTS));
        CHECK(cut.wide == full.wide);
    }

    TEST_CASE("a listed event reads a time that is a text") {
        const auto dir =
            dftu_utils_test::make_unique_test_path("viz_list_frac");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        gzip_member_helpers::write_single_member(
            dir / "events.pfw.gz",
            "[\n{\"name\":\"read\",\"cat\":\"POSIX\",\"ts\":\"1000\","
            "\"dur\":102.0,\"ph\":1,\"pid\":7,\"tid\":1}\n]\n");
        auto index = build_index(
            "[\n" + start_event(1000, 7) + end_record(4200, 7) + "]\n", dir);
        Router router;
        register_viz_api(router, *index);
        const auto at = [&](dstd::StringView route) {
            return get_body(router, route);
        };
        // It is open until 1102.
        CHECK(events_of(at("/api/viz/density?begin=1101&end=1112&summary=2"
                           "&width=1000&lookback=200&ts_normalize=0")) == 1);
        CHECK(calls_of(at("/api/viz/stats?begin=1101&end=1112"
                          "&ts_normalize=0")) == 1);
        // A window this wide is drawn from the summary.
        CHECK(events_of(at("/api/viz/density?begin=1101&end=1202&summary=2"
                           "&width=1000&ts_normalize=0")) == 1);
        // An empty or a reversed window holds none of it.
        CHECK(calls_of(at("/api/viz/stats?begin=1101&end=1101"
                          "&ts_normalize=0")) == 0);
        CHECK(calls_of(at("/api/viz/stats?begin=1101&end=1050"
                          "&ts_normalize=0")) == 0);
        // It and the start record start inside this window, so the list must
        // not add it again.
        CHECK(events_of(at("/api/viz/density?begin=1000&end=1010.5&summary=2"
                           "&width=1000&lookback=200&ts_normalize=0")) == 2);
        REQUIRE(index->viz_summary()->long_events.size() == 1);
        CHECK(index->viz_summary()->long_threshold_us < 101);
        // The shortest event drawn is 101 long, then 102, then 103.
        CHECK(events_of(at("/api/viz/events?begin=0&end=32320&summary=1"
                           "&width=320&ts_normalize=0")) == 1);
        CHECK(events_of(at("/api/viz/events?begin=0&end=32560&summary=1"
                           "&width=320&ts_normalize=0")) == 1);
        CHECK(events_of(at("/api/viz/events?begin=0&end=32640&summary=1"
                           "&width=320&ts_normalize=0")) == 1);
        CHECK(events_of(at("/api/viz/events?begin=0&end=32960&summary=1"
                           "&width=320&ts_normalize=0")) == 0);
        // The client gets numbers.
        const auto shown = at("/api/viz/events?begin=0&end=2000&summary=1");
        CHECK(shown.find(R"("ts":0,)") != dstd::String::npos);
        CHECK(shown.find(R"("dur":102,)") != dstd::String::npos);
    }

    // A time with a fraction is no time, for the summary and for a scan.
    TEST_CASE("an event whose time has a fraction is in no view") {
        const auto dir = dftu_utils_test::make_unique_test_path("viz_fraction");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        gzip_member_helpers::write_single_member(
            dir / "events.pfw.gz",
            "[\n{\"name\":\"read\",\"cat\":\"POSIX\",\"ts\":1000.75,"
            "\"dur\":101,\"ph\":1,\"pid\":7,\"tid\":1}\n"
            "{\"name\":\"read\",\"cat\":\"POSIX\",\"ts\":1000,"
            "\"dur\":101.5,\"ph\":1,\"pid\":7,\"tid\":1}\n]\n");
        auto index = build_index(
            "[\n" + start_event(1000, 7) + end_record(4200, 7) + "]\n", dir);
        Router router;
        register_viz_api(router, *index);
        CHECK(events_of(
                  get_body(router,
                           "/api/viz/density?begin=1050&end=1060&summary=2"
                           "&width=1000&lookback=200&ts_normalize=0")) == 0);
        CHECK(
            events_of(get_body(router,
                               "/api/viz/density?begin=1050&end=1150&summary=2"
                               "&width=1000&ts_normalize=0")) == 0);
        CHECK(calls_of(get_body(router,
                                "/api/viz/stats?begin=1050&end=1150"
                                "&ts_normalize=0")) == 0);
        CHECK(index->viz_summary()->long_events.empty());
    }

    TEST_CASE("a short event just before a fractional window is found") {
        const auto dir =
            dftu_utils_test::make_unique_test_path("viz_short_frac");
        auto index =
            build_index("[\n" + start_event(1000, 7) +
                            "{\"name\":\"read\",\"cat\":\"POSIX\",\"ts\":1000,"
                            "\"dur\":50,\"ph\":1,\"pid\":7,\"tid\":1}\n" +
                            end_record(4200, 7) + "]\n",
                        dir);
        Router router;
        register_viz_api(router, *index);
        CHECK(events_of(
                  get_body(router,
                           "/api/viz/density?begin=1000.5&end=1010.5&summary=2"
                           "&width=1000&lookback=200&ts_normalize=0")) == 1);
    }

    TEST_CASE("one file keeps to a window with fractional bounds") {
        const auto dir =
            dftu_utils_test::make_unique_test_path("viz_file_frac");
        const auto read = [](dstd::StringView ts) {
            return dstd::fmt<R"({"name":"read","cat":"POSIX","ts":{},"dur":2,)"
                             R"("ph":1,"pid":7,"tid":1})"
                             "\n">(ts);
        };
        auto index =
            build_index("[\n" + start_event(900, 7) + read("0") + read("1000") +
                            read("1005") + read("1010.75") + read("1011") +
                            end_record(4200, 7) + "]\n",
                        dir);
        Router router;
        register_viz_api(router, *index);
        const dstd::String file(index->files()[0].path.str());
        for (const dstd::StringView route : {"density", "events"}) {
            CAPTURE(route);
            CHECK(events_of(get_body(
                      router,
                      dstd::fmt<"/api/viz/{}?begin=1000.5&end=1010.5&summary=1"
                                "&width=1000&lookback=200&ts_normalize=0"
                                "&file={}">(route, file))) == 2);
            // Bounds no int64 holds and bounds below 0 still cut the window.
            for (const dstd::StringView window :
                 {"begin=9223372036854775808&end=1e19", "begin=1e19&end=1.5e19",
                  "begin=1e200&end=1e300", "begin=-10&end=-1",
                  "begin=-5.5&end=-1.5"})
                CHECK(events_of(get_body(
                          router, dstd::fmt<"/api/viz/{}?{}&summary=1&width="
                                            "1000&ts_normalize=0&file={}">(
                                      route, window, file))) == 0);
        }
    }

    TEST_CASE("only an event that its listed times do not settle is parsed") {
        const auto in = [](dstd::StringView json, double begin, double end,
                           double min_dur) {
            const VizSummary::AppSpan sp{1000, 1101, 7,
                                         1,    0,    dstd::String(json)};
            return long_event_in(sp, begin, end, min_dur);
        };
        // This record is not at the listed times, so an answer by the listed
        // times shows that it was not parsed.
        const dstd::StringView other = R"({"ts":5000,"dur":1})";
        const dstd::StringView longer = R"({"ts":1050,"dur":250})";
        const dstd::StringView earlier = R"({"ts":500,"dur":1})";
        CHECK(in(other, 1000, 2000, 0));
        CHECK(in(other, 1050, 1060, 50));
        CHECK(!in(other, 5000, 5001, 0));
        CHECK(!in(longer, 1050, 1060, 200));
        CHECK(!in(earlier, 400, 600, 0));
        const dstd::StringView own = R"({"ts":1000,"dur":102})";
        CHECK(in(own, 1101.5, 1200, 0));
        CHECK(!in(own, 1102, 1200, 0));
        CHECK(!in(own, 900, 1000, 0));
        CHECK(in(own, 1050, 1060, 102));
        CHECK(!in(own, 1050, 1060, 102.5));
    }

    TEST_CASE("a record of negative length is one with no length") {
        for (const char* dur : {R"(,"dur":-10)", ""}) {
            CAPTURE(dur);
            const auto dir =
                dftu_utils_test::make_unique_test_path("viz_negative");
            REQUIRE(dstd::fs::create_directories(dir).has_value());
            gzip_member_helpers::write_single_member(
                dir / "events.pfw.gz",
                dstd::fmt<"[\n{}\n]\n">(
                    dstd::fmt<
                        R"({"name":"read","cat":"POSIX","ts":500{},"ph":1,)"
                        R"("pid":7,"tid":1})">(dur)));
            auto index = build_index(
                "[\n" + start_event(1000, 7) + end_record(4200, 7) + "]\n",
                dir);
            Router router;
            register_viz_api(router, *index);
            CHECK(events_in(router, 400, 600) == 0);
            CHECK(index->viz_summary()->long_events.empty());
        }
    }

    // A double steps by 256 here, so the list keeps the end 88 too early.
    TEST_CASE("a listed event keeps its length at an epoch time in ns") {
        const std::int64_t at = 1770000000000000000;
        const auto dir = dftu_utils_test::make_unique_test_path("viz_epoch_ns");
        auto index = build_index(
            "[\n" + start_event(at, 7) +
                dstd::fmt<R"({"name":"read","cat":"POSIX","ts":{},"dur":600,)"
                          R"("ph":1,"pid":7,"tid":1})"
                          "\n">(at) +
                end_record(at + 17600, 7) + "]\n",
            dir);
        Router router;
        register_viz_api(router, *index);
        // The shortest event drawn is 560 long.
        CHECK(events_of(get_body(
                  router, dstd::fmt<"/api/viz/events?begin={}&end={}&summary=1"
                                    "&width=320&ts_normalize=0">(
                              at, at + 320 * 560))) == 1);
        // The summary answers, and draws it: one pixel is 560 here too.
        const dstd::String body = get_body(
            router, dstd::fmt<"/api/viz/density?begin={}&end={}&summary=2"
                              "&width=320&ts_normalize=0">(at, at + 640 * 560));
        CHECK(body.find("\"dur\":600") != dstd::String::npos);
        CHECK(index->viz_summary()->long_threshold_us > 512);
    }

    TEST_CASE("a deep zoom finds every long event that starts at time 0") {
        constexpr int EVENTS = VizSummary::MAX_LONG_EVENTS / 4 + 100;
        dstd::String t = "[\n";
        for (int i = 0; i < EVENTS; ++i)
            t +=
                "{\"name\":\"read\",\"cat\":\"POSIX\",\"ts\":0,\"dur\":1500000,"
                "\"ph\":1,\"pid\":7,\"tid\":1}\n";
        t += start_event(1000000, 7) + end_record(2000000, 7) + "]\n";
        auto index = build_index(
            t, dftu_utils_test::make_unique_test_path("viz_long_zero"));
        Router router;
        register_viz_api(router, *index);
        const dstd::String stats = get_body(
            router, "/api/viz/stats?begin=1200000&end=1200010&ts_normalize=0");
        CHECK(calls_of(stats) == doctest::Approx(EVENTS));
        CHECK(index->viz_summary()->long_events.size() < EVENTS);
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

    // The run's end is in the last cell.
    TEST_CASE("an event at the run end is counted once") {
        dstd::String t = "[\n";
        t += start_event(1000000, 7);
        t += event(1000100, 7);
        t += end_record(1002000, 7);
        t += "{\"name\":\"read\",\"cat\":\"POSIX\",\"ts\":1002000,"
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
