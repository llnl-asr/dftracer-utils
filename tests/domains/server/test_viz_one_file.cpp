// SPDX-License-Identifier: MIT
// A view of one file of a folder: its time starts at the file's first event,
// not at the first event of the folder.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/trace_api.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz_api.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <domains/server/viz_serve.h>
#include <simdjson.h>
#include <testing_utilities.h>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;
using namespace dftracer::utils::domains::server::viz_test;

namespace {

constexpr long EARLY = 1'000'000;
constexpr long LATE = 9'000'000;

// A process that runs for 1000 from `begin`, with a read of 40 in the middle.
dstd::String run_of(long begin, int pid) {
    return dstd::fmt<
        "[\n"
        R"({"name":"start","cat":"dftracer","ts":{},"dur":0,"ph":1,)"
        R"("pid":{},"tid":1,"args":{"ppid":1}})"
        "\n"
        R"({"name":"read","cat":"POSIX","ts":{},"dur":40,"ph":1,"pid":{},)"
        R"("tid":1,"args":{"ret":8}})"
        "\n"
        R"({"name":"end","cat":"dftracer","ts":{},"dur":0,"ph":1,)"
        R"("pid":{},"tid":1,"args":{"num_events":3}})"
        "\n]\n">(begin, pid, begin + 500, pid, begin + 1000, pid);
}

// An early and a late file in one folder, with nothing between them.
struct Folder {
    dftu_utils_test::ScopedTestDir dir{"viz_one_file"};
    dstd::String late = path("late.pfw.gz");
    dstd::UniquePtr<TraceIndex> index;
    Router router;
    simdjson::dom::parser parser;

    Folder() {
        write("early.pfw.gz", run_of(EARLY, 7));
        write("late.pfw.gz", run_of(LATE, 8));
        serve();
    }

    dstd::String path(dstd::StringView name) const {
        return dstd::String((dir.path() / name).str());
    }
    void write(dstd::StringView name, dstd::StringView content) {
        gzip_member_helpers::write_single_member(dir.path() / name, content);
    }
    void serve() {
        router = Router();
        index = index_over(dir.path());
        register_trace_api(router, *index);
        register_viz_api(router, *index);
    }

    simdjson::dom::element get(dstd::StringView route) {
        auto root =
            parser.parse(simdjson::padded_string(get_body(router, route)));
        REQUIRE(!root.error());
        return root.value();
    }
};

double num(simdjson::simdjson_result<simdjson::dom::element> v) {
    REQUIRE(!v.error());
    return v.get_double().value_unsafe();
}

dstd::String event(dstd::StringView name, long ts, long dur) {
    return dstd::fmt<
        "[\n"
        R"({"name":"{}","cat":"POSIX","ts":{},"dur":{},"ph":1,)"
        R"("pid":7,"tid":1,"args":{"ret":8}})"
        "\n]\n">(name, ts, dur);
}

dstd::String with_arg(dstd::StringView key) {
    return dstd::fmt<
        "[\n"
        R"({"name":"read","cat":"POSIX","ts":2000000,"dur":4,"ph":1,)"
        R"("pid":7,"tid":1,"args":{"{}":1}})"
        "\n]\n">(key);
}

// The time of the one read in `events`, or -1.
double read_time(simdjson::dom::element body) {
    double ts = -1;
    for (auto e : body["events"].get_array())
        if (e["name"].get_string().value_unsafe() == "read") {
            CHECK(ts == -1);
            ts = num(e["ts"]);
        }
    return ts;
}

}  // namespace

TEST_SUITE("viz_one_file") {
    TEST_CASE("the info of one file has the time range of that file") {
        Folder f;
        const auto all = f.get("/api/info");
        CHECK(num(all["time_range"]["min_timestamp_us"]) == EARLY);
        CHECK(num(all["time_range"]["max_timestamp_us"]) == LATE + 1000);
        const auto one = f.get("/api/info?file=" + f.late);
        CHECK(num(one["time_range"]["min_timestamp_us"]) == LATE);
        CHECK(num(one["time_range"]["max_timestamp_us"]) == LATE + 1000);
        CHECK(num(one["file_count"]) == 1);
        CHECK(one["files"].get_array().size() == 1);
        CHECK(num(f.get("/api/info?file=missing")["file_count"]) == 0);
    }

    TEST_CASE("time 0 of a view of one file is its first event") {
        Folder f;
        for (const dstd::StringView route :
             {"/api/viz/density", "/api/viz/events"}) {
            CAPTURE(route);
            const dstd::String window =
                dstd::fmt<"{}?begin=0&end=1000&summary=1&width=1000">(route);
            const auto one = f.get(window + "&file=" + f.late);
            CHECK(read_time(one) == 500);
            CHECK(num(one["metadata"]["global_min_timestamp_us"]) == LATE);
            const auto all = f.get(window);
            CHECK(read_time(all) == 500);
            CHECK(num(all["metadata"]["global_min_timestamp_us"]) == EARLY);
        }
        // Absolute times do not move.
        const auto raw = f.get(
            dstd::fmt<"/api/viz/density?begin={}&end={}&summary=1&width=1000"
                      "&ts_normalize=0&file={}">(LATE, LATE + 1000, f.late));
        CHECK(read_time(raw) == LATE + 500);
    }

    TEST_CASE("the counters and the process of one file start at time 0") {
        Folder f;
        const auto counters =
            f.get("/api/viz/counters?begin=0&end=1000&file=" + f.late);
        double bytes = 0;
        for (auto v : counters["read_bytes"].get_array())
            bytes += v.get_double().value_unsafe();
        CHECK(bytes == 8);
        const auto tree = f.get("/api/viz/proctree?file=" + f.late);
        std::size_t nodes = 0;
        for (auto n : tree["nodes"].get_array()) {
            ++nodes;
            CHECK(num(n["pid"]) == 8);
            CHECK(num(n["first_ts"]) == 0);
        }
        CHECK(nodes == 1);
    }

    TEST_CASE("the breaks of one file are the ones inside it") {
        Folder f;
        const auto all = f.get("/api/viz/breaks");
        CHECK(all["multi_run"].get_bool().value_unsafe());
        CHECK(num(all["run"]["end"]) == LATE + 1000 - EARLY);
        const auto one = f.get("/api/viz/breaks?file=" + f.late);
        CHECK(!one["multi_run"].get_bool().value_unsafe());
        CHECK(one["gaps"].get_array().size() == 0);
        CHECK(num(one["run"]["begin"]) == 0);
        CHECK(num(one["run"]["end"]) == 1000);
        CHECK(num(one["outside"]) == 0);
        const auto none = f.get("/api/viz/breaks?file=missing");
        CHECK(!none["multi_run"].get_bool().value_unsafe());
        CHECK(none["gaps"].get_array().size() == 0);
        CHECK(bool(none["run"].error()));
    }

    TEST_CASE("a file with no run of its own has no gap") {
        Folder f;
        f.write("middle.pfw.gz", event("read", EARLY + LATE / 2, 40));
        f.serve();
        const auto one =
            f.get("/api/viz/breaks?file=" + f.path("middle.pfw.gz"));
        CHECK(!one["multi_run"].get_bool().value_unsafe());
        CHECK(bool(one["run"].error()));
    }

    TEST_CASE("one file without process records has no gap of the folder") {
        Folder f;
        // The event of the early file cuts the idle time of the late one.
        f.write("early.pfw.gz", event("read", 5 * EARLY, 100));
        dstd::String late = event("read", EARLY, 100);
        late.resize(late.size() - 2);
        f.write("late.pfw.gz", late + event("read", LATE, 100).substr(2));
        f.serve();
        CHECK(f.get("/api/viz/breaks")["gaps"].get_array().size() == 2);
        for (const dstd::StringView normalize : {"0", "1"}) {
            CAPTURE(normalize);
            const auto one =
                f.get(dstd::fmt<"/api/viz/breaks?ts_normalize={}&file={}">(
                    normalize, f.late));
            CHECK(!one["multi_run"].get_bool().value_unsafe());
            CHECK(one["gaps"].get_array().size() == 0);
        }
    }

    TEST_CASE("a record with a bad clock is outside the run of its file") {
        Folder f;
        dstd::String late = run_of(LATE, 8);
        late.insert(2, R"({"name":"read","cat":"POSIX","ts":2000000,"dur":4,)"
                       R"("ph":1,"pid":8,"tid":1,"args":{"ret":8}})"
                       "\n");
        f.write("late.pfw.gz", late);
        // The run of another file lies between the two.
        f.write("middle.pfw.gz", run_of(5 * EARLY, 9));
        f.serve();
        const auto one = f.get("/api/viz/breaks?file=" + f.late);
        CHECK(num(one["run"]["begin"]) == LATE - 2 * EARLY);
        CHECK(num(one["run"]["end"]) == LATE + 1000 - 2 * EARLY);
        CHECK(num(one["outside"]) == 1);
        CHECK(!one["multi_run"].get_bool().value_unsafe());
    }

    TEST_CASE("times before the first nonzero time do not wrap") {
        Folder f;
        const auto at_zero = [](dstd::StringView name, dstd::StringView cat,
                                long dur, dstd::StringView args) {
            return dstd::fmt<
                R"({"name":"{}","cat":"{}","ts":0,"dur":{},"ph":1,"pid":7,)"
                R"("tid":1,"args":{}})"
                "\n">(name, cat, dur, args);
        };
        f.write("early.pfw.gz",
                "[\n" + at_zero("start", "dftracer", 0, R"({"ppid":1})") +
                    at_zero("fork", "POSIX", 40, R"({"ret":8})") + "]\n");
        f.serve();
        // The gap from 40 to the first nonzero time lies before time 0.
        const auto breaks = f.get("/api/viz/breaks");
        CHECK(breaks["gaps"].get_array().size() == 0);
        const auto tree = f.get("/api/viz/proctree");
        std::size_t children = 0;
        for (auto n : tree["nodes"].get_array()) {
            CHECK(num(n["spawn_ts"]) == 0);
            children += num(n["parent"]) == 7 ? 1 : 0;
        }
        CHECK(children == 1);
    }

    TEST_CASE("a file with one moment has its process") {
        Folder f;
        f.write("late.pfw.gz", event("read", LATE, 0));
        f.serve();
        const auto tree = f.get("/api/viz/proctree?file=" + f.late);
        CHECK(tree["nodes"].get_array().size() == 1);
    }

    TEST_CASE("the file counts are those of one file") {
        Folder f;
        const auto touch = [](dstd::StringView hash) {
            return dstd::fmt<
                "[\n"
                R"({"name":"FH","ph":4,"pid":7,"tid":1,"args":)"
                R"({"name":"/data/{}","value":"{}"}})"
                "\n"
                R"({"name":"read","cat":"POSIX","ts":2000000,"dur":4,"ph":1,)"
                R"("pid":7,"tid":1,"args":{"ret":8,"fhash":"{}"}})"
                "\n]\n">(hash, hash, hash);
        };
        f.write("early.pfw.gz", touch("aa"));
        f.write("late.pfw.gz", touch("bb"));
        f.serve();
        const auto all = f.get("/api/viz/layers");
        CHECK(num(all["total_files"]) == 2);
        CHECK(num(all["io_files"]) == 2);
        const auto one = f.get("/api/viz/layers?file=" + f.late);
        CHECK(num(one["total_files"]) == 1);
        CHECK(num(one["io_files"]) == 1);
        // None of these counts: a name record with no name, a name counter,
        // reads with no time or a time before 0, a counter and an aggregate.
        dstd::String odd_records =
            R"({"name":"FH","ph":4,"pid":7,"tid":1,"args":{"value":"cc"}})"
            "\n"
            R"({"name":"FH","ph":2,"ts":1,"pid":7,"tid":1,"args":)"
            R"({"name":"/data/cc","value":"cc"}})"
            "\n";
        for (const dstd::StringView times :
             {R"("ph":1,"dur":4)", R"("ph":1,"ts":-1,"dur":4)",
              R"("ph":2,"ts":2000000,"dur":4)",
              R"("ph":3,"ts":2000000,"dur":4)"})
            odd_records +=
                dstd::fmt<R"({"name":"read","cat":"POSIX",{},"pid":7,)"
                          R"("tid":1,"args":{"ret":8,"fhash":"cc"}})"
                          "\n">(times);
        // Enough whole records to keep the schema of the file.
        for (int i = 0; i < 100; ++i) odd_records += run_of(LATE, 8).substr(2);
        f.write("late.pfw.gz", odd_records);
        f.serve();
        const auto odd = f.get("/api/viz/layers?file=" + f.late);
        CHECK(num(odd["total_files"]) == 0);
        CHECK(num(odd["io_files"]) == 0);
        const auto rest = f.get("/api/viz/layers");
        CHECK(num(rest["total_files"]) == 1);
        CHECK(num(rest["io_files"]) == 1);
        // A read with no duration counts.
        odd_records +=
            R"({"name":"read","cat":"POSIX","ph":1,"ts":2000000,"pid":7,)"
            R"("tid":1,"args":{"ret":8,"fhash":"dd"}})"
            "\n";
        f.write("late.pfw.gz", odd_records);
        f.serve();
        CHECK(num(f.get("/api/viz/layers?file=" + f.late)["io_files"]) == 1);
        CHECK(num(f.get("/api/viz/layers")["io_files"]) == 2);
    }

    TEST_CASE("the columns are those of one file") {
        Folder f;
        f.write("early.pfw.gz", with_arg("only_early"));
        f.write("late.pfw.gz", with_arg("only_late"));
        f.serve();
        const dstd::String columns =
            get_body(f.router, "/api/viz/columns?file=" + f.late);
        CHECK(columns.find("only_late") != dstd::String::npos);
        CHECK(columns.find("only_early") == dstd::String::npos);
    }

    TEST_CASE("the time range of a trace in ns holds its last event") {
        Folder f;
        // The unit of the trace is the one its first file names.
        for (const dstd::StringView name : {"early.pfw.gz", "late.pfw.gz"})
            f.write(name,
                    "[\n"
                    R"({"name":"CM","cat":"dftracer","ts":1,"ph":4,"pid":7,)"
                    R"("tid":1,"args":{"name":"time_metric","value":"NS"}})"
                    "\n" +
                        event("read", 1100, 1800).substr(2));
        f.serve();
        const auto one = f.get("/api/info?file=" + f.late);
        CHECK(num(one["time_range"]["min_timestamp_us"]) == 1);
        CHECK(num(one["time_range"]["max_timestamp_us"]) == 3);
        CHECK(num(one["files"].at(0)["max_timestamp_us"]) == 3);
    }

    TEST_CASE("the stats of one file count no event of another file") {
        Folder f;
        f.write("early.pfw.gz", event("read", EARLY, 2 * LATE));
        f.write("late.pfw.gz", event("write", LATE, 1000));
        f.serve();
        const dstd::String one = get_body(
            f.router, "/api/viz/stats?begin=100&end=900&file=" + f.late);
        CHECK(one.find("write") != dstd::String::npos);
        CHECK(one.find("read") == dstd::String::npos);
    }
}
