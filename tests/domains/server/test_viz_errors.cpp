// SPDX-License-Identifier: MIT
// How a failure inside a viz handler reaches the client: a bad query is a 400
// with its text, every other failure a 500 with its message.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz/scan.h>
#include <dftracer/utils/domains/server/viz_api.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/errc.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <domains/server/viz_serve.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cmath>
#include <cstdint>
#include <limits>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;
using namespace dftracer::utils::domains::server::viz_test;

namespace {

dstd::UniquePtr<Served> serve(dstd::StringView name) {
    dstd::String content = "[\n";
    for (int i = 0; i < 6; ++i)
        content += R"({"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)" +
                   dstd::to_string(1000 + i * 10) +
                   R"(,"dur":100,"ph":1,"args":{"ret":4096}})" + "\n";
    content += "]\n";
    return viz_test::serve(name, content);
}

// `text` as a query-string value: everything but an unreserved byte escaped.
dstd::String encode(dstd::StringView text) {
    static const char kHex[] = "0123456789ABCDEF";
    dstd::String out;
    for (const char c : text) {
        const auto byte = static_cast<unsigned char>(c);
        if ((byte >= 'a' && byte <= 'z') || (byte >= 'A' && byte <= 'Z') ||
            (byte >= '0' && byte <= '9') || byte == '-' || byte == '_' ||
            byte == '.' || byte == '~') {
            out += c;
        } else {
            out += '%';
            out += kHex[byte >> 4];
            out += kHex[byte & 0xF];
        }
    }
    return out;
}

}  // namespace

TEST_SUITE("viz_errors") {
    TEST_CASE("an invalid argument is a 400 with its message") {
        const auto resp = HttpResponse::from_error(
            dstd::Error{common::ErrorCode::InvalidArgument, "bad window"});
        CHECK(resp.status_code == 400);
        CHECK(resp.body == "bad window");
    }

    TEST_CASE("a duql parse error is a 400 with its text") {
        const auto resp = HttpResponse::from_error(
            dstd::Error{duql::DuqlErrc::Parse, "line 1:\n  x ==\n  ^\n  oops"});
        CHECK(resp.status_code == 400);
        CHECK(resp.body == "line 1:\n  x ==\n  ^\n  oops");
    }

    TEST_CASE("any other error is a 500 with its message") {
        for (const auto code :
             {common::ErrorCode::Io, common::ErrorCode::Internal,
              common::ErrorCode::Parse, common::ErrorCode::NotFound}) {
            const auto resp =
                HttpResponse::from_error(dstd::Error{code, "it broke"});
            CHECK(resp.status_code == 500);
            CHECK(resp.body == "it broke");
        }
    }

    TEST_CASE("a query that does not parse is a 400 on density and events") {
        auto s = serve("viz_errors_query");
        for (const char* endpoint :
             {"/api/viz/density?begin=0&end=100000&width=1000&summary=0",
              "/api/viz/events?begin=0&end=100000&summary=0",
              "/api/viz/untimed?limit=10"}) {
            const auto resp =
                respond(s->router,
                        dstd::String(endpoint) + "&duql=name%20%3D%3D%20%28");
            CHECK_MESSAGE(resp.status_code == 400, endpoint, ": ", resp.body);
            CHECK_MESSAGE(resp.body.find("Invalid duql") != dstd::String::npos,
                          endpoint, ": ", resp.body);
        }
    }

    TEST_CASE("a window bound that is not a finite number is a 400") {
        auto s = serve("viz_errors_window");
        for (const char* endpoint :
             {"/api/viz/density?begin=nan&end=100000&width=1000&summary=0",
              "/api/viz/density?begin=0&end=inf&width=1000&summary=0",
              "/api/viz/events?begin=-inf&end=100000&summary=0",
              "/api/viz/events?begin=0&end=nan&summary=0",
              "/api/viz/density?begin=-1e308&end=1e308&width=1000&summary=1"}) {
            const auto resp = respond(s->router, endpoint);
            CHECK_MESSAGE(resp.status_code == 400, endpoint, ": ", resp.body);
        }
    }

    // A fork that wrote no event leaves an empty trace file. A window that
    // holds no event of the other files still answers.
    TEST_CASE("an empty trace file beside the data keeps a window answering") {
        dftu_utils_test::ScopedTestDir dir("viz_errors_empty_file");
        dstd::String content = "[\n";
        for (int i = 0; i < 6; ++i)
            content += R"({"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)" +
                       dstd::to_string(1000 + i * 10) +
                       R"(,"dur":100,"ph":1,"args":{"ret":4096}})" + "\n";
        content += "]\n";
        gzip_member_helpers::write_single_member(dir.path() / "a.pfw.gz",
                                                 content);
        REQUIRE(dstd::fs::write_file(dir.path() / "b.pfw.gz", "").has_value());
        auto index = index_over(dir.path());
        Router router;
        register_viz_api(router, *index);
        for (const char* endpoint :
             {"/api/viz/density?begin=500000&end=600000&width=1000&summary=0",
              "/api/viz/density?begin=500000&end=600000&width=1000",
              "/api/viz/events?begin=500000&end=600000&summary=0",
              "/api/viz/density?begin=0&end=100000&width=1000&summary=0"}) {
            const auto resp = respond(router, endpoint);
            CHECK_MESSAGE(resp.status_code == 200, endpoint, ": ", resp.body);
        }
    }

    // On a millisecond trace the native span of huge bounds is finite but the
    // span the client sent is not.
    TEST_CASE("huge bounds on a millisecond trace are a 400") {
        dftu_utils_test::ScopedTestDir dir("viz_errors_ms_span");
        dstd::String content =
            "[\n"
            R"({"name":"CM","cat":"dftracer","pid":1,"tid":1,"ts":1,"ph":4,"args":{"name":"time_metric","value":"MS"}})"
            "\n";
        for (int i = 0; i < 6; ++i)
            content += R"({"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)" +
                       dstd::to_string(1000 + i * 10) +
                       R"(,"dur":5,"ph":1,"args":{"ret":4096}})" + "\n";
        content += "]\n";
        gzip_member_helpers::write_single_member(dir.path() / "a.pfw.gz",
                                                 content);
        auto index = index_over(dir.path());
        REQUIRE(index->time_metric() == TraceIndex::TimeMetric::Ms);
        Router router;
        register_viz_api(router, *index);
        for (const char* endpoint :
             {"/api/viz/stats?begin=-1e308&end=1e308&summary=1",
              "/api/viz/density?begin=-1e308&end=1e308&width=1000&summary=1"}) {
            const auto resp = respond(router, endpoint);
            CHECK_MESSAGE(resp.status_code == 400, endpoint, ": ", resp.body);
        }
    }

    TEST_CASE("request bounds convert without an out-of-range cast") {
        CHECK(saturate_u64(std::nan("")) == 0);
        CHECK(saturate_u64(-5) == 0);
        CHECK(saturate_u64(42.9) == 42);
        CHECK(saturate_u64(1e300) == std::numeric_limits<std::uint64_t>::max());

        auto s = serve("viz_errors_bounds");
        CHECK(us_to_native_value(*s->index, -100.5) == -100.5);
        CHECK(us_to_native_value(*s->index, 1e300) == 1e300);
        const auto resp = respond(
            s->router,
            "/api/viz/density?begin=-1e300&end=1e300&width=1000&summary=0");
        CHECK_MESSAGE(resp.status_code == 200, resp.body);
    }

    TEST_CASE("a duql param that ends in a sink is a 400 and writes nothing") {
        auto s = serve("viz_errors_sink");
        const dstd::String out(s->dir.file("sink_out.csv").str());
        const dstd::String query =
            dstd::fmt<"cat == \"POSIX\" | sink \"csv.write\" path \"{}\"">(out);
        const auto resp =
            respond(s->router,
                    "/api/viz/density?begin=0&end=100000&width=1000&summary=0"
                    "&duql=" +
                        encode(query));
        CHECK_MESSAGE(resp.status_code == 400, resp.body);
        // The refusal names the stage, so it is the sink guard that fired.
        CHECK(resp.body.find("stages such as 'sink'") != dstd::String::npos);
        const auto written = dstd::fs::exists(dstd::PathView(out));
        REQUIRE(written.has_value());
        CHECK_FALSE(*written);
    }

    TEST_CASE("a scan that fails is a 500") {
        auto s = serve("viz_errors_scan");
        dstd::fs::remove(dstd::PathView(s->dir.file("trace.pfw.gz"))).discard();
        dstd::fs::remove_all(dstd::PathView(s->dir.file("idx"))).discard();
        for (const char* endpoint :
             {"/api/viz/density?begin=0&end=100000&width=1000&summary=0",
              "/api/viz/events?begin=0&end=100000&summary=0",
              "/api/viz/stats?begin=0&end=100000&summary=0",
              "/api/viz/counters?begin=0&end=100000&summary=0",
              "/api/viz/histogram?begin=0&end=100000&summary=0"}) {
            const auto resp = respond(s->router, endpoint);
            INFO(endpoint, ": ", resp.body);
            CHECK(resp.status_code == 500);
            CHECK_FALSE(resp.body.empty());
        }
    }

    TEST_CASE("the cancel body format is valid JSON") {
        // The route itself touches the CancelRegistry singleton, which a test
        // binary's exit check reports as live memory.
        CHECK(dstd::fmt<"{\"cancelled\":{}}">(true) == R"({"cancelled":true})");
        CHECK(dstd::fmt<"{\"cancelled\":{}}">(false) ==
              R"({"cancelled":false})");
    }
}

namespace {

// `count` events of 4 ms with `pad` bytes of text, on `lanes` threads.
dstd::UniquePtr<Served> serve_padded(dstd::StringView name, int count,
                                     int lanes, std::size_t pad) {
    dstd::String trace = "[\n";
    const dstd::String text(pad, 'x');
    for (int i = 0; i < count; ++i)
        dstd::fmt_append<
            "{\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,\"tid\":{},"
            "\"ts\":{},\"dur\":4000,\"ph\":1,\"args\":{\"pad\":\"{}\"}}\n">(
            trace, i % lanes, 1000 + i / lanes * 4000, text);
    return viz_test::serve(name, trace, true);
}

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr dstd::StringView ALL_EVENTS =
    "/api/viz/events?begin=0&end=100000&summary=1&width=4000";
// A pixel of 3000 us is wider than the summary's shortest listed event, so the
// answer copies its events from that list.
constexpr dstd::StringView WIDE_EVENTS =
    "/api/viz/events?begin=0&end=3000000&summary=1&width=1000";

}  // namespace

TEST_CASE("events that get no memory are an error") {
    auto s = serve_padded("viz_memory_events", 6000, 375, 16 << 10);
    CHECK(get(*s, ALL_EVENTS).size() > 90 * MIB);
    check_refused(*s, ALL_EVENTS, 96 * MIB, "events of the answer");
    CHECK(get(*s, WIDE_EVENTS).size() > 90 * MIB);
    check_refused(*s, WIDE_EVENTS, 64 * MIB, "wide events of the answer");
}

TEST_CASE("events that the heap rounds up get no memory") {
    // Only there a text of 33 KiB takes a block of 64 KiB.
    if (memory::config().backend != memory::Backend::PageHeap) return;
    auto s = serve_padded("viz_memory_rounded", 2000, 125, 33 << 10);
    CHECK(get(*s, WIDE_EVENTS).size() > 60 * MIB);
    check_refused(*s, WIDE_EVENTS, 96 * MIB, "wide events of the answer");
    check_refused(*s, ALL_EVENTS, 96 * MIB, "events of the answer");
}
