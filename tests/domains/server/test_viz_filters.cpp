// SPDX-License-Identifier: MIT
// The filters of a request: each value keeps its type, and one that makes no
// filter shows nothing.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/viz_api.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <domains/server/viz_serve.h>
#include <simdjson.h>
#include <testing_utilities.h>

#include <algorithm>
#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;
using namespace dftracer::utils::domains::server::viz_test;

namespace {

using Found = dstd::Vector<std::int64_t>;

constexpr std::int64_t FIRST_TS = 1000;

// What each event has besides its time and its duration of 40 + k.
constexpr dstd::StringView EVENTS[] = {
    R"("name":"4k_read","cat":"POSIX","pid":1,"tid":1,"args":{"fhash":"0abc1234"})",
    R"("name":"0001.h5","cat":"POSIX","pid":2,"tid":1,"args":{"fhash":"77"})",
    R"("name":5,"cat":"POSIX","pid":3,"tid":1,"args":{"n":5})",
    R"("name":"5","cat":"POSIX","pid":3,"tid":2,"args":{"n":"5"})",
    R"("name":"a\"b\\c","cat":"x\"y\\z","pid":3,"tid":3,"args":{"n":"0005"})",
    R"("name":"top","cat":"POSIX","pid":18446744073709551615,"tid":1,"args":{"n":18446744073709551615})",
    R"("name":"near","cat":"POSIX","pid":18446744073709551614,"tid":1,"args":{"n":18446744073709551614})",
    R"("name":"low","cat":"POSIX","pid":4,"tid":1,"args":{"n":-9223372036854775808})",
    R"("name":"flag","cat":"POSIX","pid":4,"tid":1,"args":{"n":true})",
    R"("name":"none","cat":"POSIX","tid":1,"args":{"n":5.5})",
    R"("name":"hash","cat":"POSIX","pid":4,"tid":1,"args":{"fhash":77})",
};

simdjson::dom::element parsed(Served& s, dstd::StringView target) {
    thread_local simdjson::dom::parser parser;
    auto root = parser.parse(simdjson::padded_string(get(s, target)));
    REQUIRE(!root.error());
    return root.value_unsafe();
}

dstd::String typed_trace() {
    dstd::String out = "[\n";
    std::int64_t k = 0;
    for (const dstd::StringView more : EVENTS) {
        dstd::fmt_append<"{\"ts\":{},\"dur\":{},\"ph\":1,{}}\n">(
            out, FIRST_TS + 100 * k, 40 + k, more);
        ++k;
    }
    return out + "]\n";
}

// The events that `more` keeps, by their place in EVENTS. Each view of the
// window must show the same number of them.
Found ask(Served& s, dstd::StringView more) {
    const dstd::String window =
        dstd::fmt<"begin=0&end=4000&ts_normalize=0&{}">(more);
    Found out;
    for (auto e :
         parsed(s, dstd::fmt<"/api/viz/events?summary=1&{}">(window))["events"]
             .get_array())
        out.push_back((e["ts"].get_int64().value() - FIRST_TS) / 100);
    std::sort(out.begin(), out.end());

    const auto count = static_cast<double>(out.size());
    for (const dstd::StringView path :
         {"density?width=1000", "density?width=1000&duql=ph%20==%201"}) {
        CAPTURE(path);
        const auto root = parsed(s, dstd::fmt<"/api/viz/{}&{}">(path, window));
        double n = static_cast<double>(root["events"].get_array().size());
        for (auto block : root["density"].get_array())
            n += block["count"].get_double().value();
        CHECK(n == count);
    }
    CHECK(parsed(s, dstd::fmt<"/api/viz/stats?{}">(window))["count"]
              .get_double()
              .value() == count);
    return out;
}

Found all_events() {
    Found out;
    for (std::int64_t k = 0; k < static_cast<std::int64_t>(std::size(EVENTS));
         ++k)
        out.push_back(k);
    return out;
}

}  // namespace

TEST_SUITE("viz_filters") {
    TEST_CASE("a value of a filter keeps its type") {
        const auto served = serve("viz_filter_types", typed_trace());
        Served& s = *served;
        CHECK(ask(s, "") == all_events());
        CHECK(ask(s, "filters=[]") == all_events());
        const dstd::Pair<dstd::StringView, Found> cases[] = {
            {R"({"field":"fhash","op":"=","value":"0abc1234"})", {0}},
            {R"({"field":"fhash","op":"=","value":"77"})", {1, 10}},
            {R"({"field":"fhash","op":"=","value":77})", {1, 10}},
            {R"({"field":"name","op":"=","value":"4k_read"})", {0}},
            {R"({"field":"name","op":"=","value":"0001.h5"})", {1}},
            {R"({"field":"name","op":"=","value":"5"})", {2, 3}},
            {R"({"field":"name","op":"=","value":5})", {2, 3}},
            {R"({"field":"name","op":"=","value":"a\"b\\c"})", {4}},
            {R"({"field":"cat","op":"=","value":"x\"y\\z"})", {4}},
            {R"({"field":"dur","op":"<","value":40.5})", {0}},
            {R"({"field":"dur","op":"<","value":"40.5"})", {0}},
            {R"({"field":"duration","op":"<=","value":41.0})", {0, 1}},
            {R"({"field":"dur","op":"=","value":"4.1e1"})", {1}},
            {R"({"field":"end","op":"<=","value":"1100"})", {0, 1}},
            {R"({"field":"begin","op":">","value":1900})", {10}},
            {R"({"field":"pid","op":"=","value":"2"})", {1}},
            {R"({"field":"pid","op":"=","value":2.0})", {1}},
            {R"({"field":"pid","op":"=","value":-1})", {9}},
            {R"({"field":"pid","op":"=","value":"-01"})", {9}},
            {R"({"field":"pid","op":">=","value":18446744073709551615})", {5}},
            {R"({"field":"pid","op":">","value":"18446744073709551613"})",
             {5, 6}},
            {R"({"field":"args.n","op":"=","value":5})", {2}},
            {R"({"field":"args.n","op":"=","value":"5"})", {2, 3}},
            {R"({"field":"args.n","op":"=","value":"0005"})", {2, 4}},
            {R"({"field":"args.n","op":">=","value":"6"})", {5, 6}},
            {R"({"field":"args.n","op":">","value":18446744073709551614})",
             {5}},
            {R"({"field":"args.n","op":"=","value":-9223372036854775808})",
             {7}},
            {R"({"field":"args.n","op":"<=","value":-9223372036854775808})",
             {7}},
            {R"({"field":"args.n","op":"=","value":5.5})", {9}},
            {R"({"field":"args.n","op":"=","value":true})", {8}},
            {R"({"field":"dur","op":">=","value":99999999999999999999})", {}},
            {R"({"field":"dur","op":"<","value":99999999999999999999})",
             all_events()},
        };
        for (const auto& [filter, want] : cases) {
            CAPTURE(filter);
            CHECK(ask(s, dstd::fmt<"filters=[{}]">(filter)) == want);
        }
        CHECK(ask(s, R"(filters=[{"field":"pid","op":"=","value":3},)"
                     R"({"field":"name","op":"=","value":"5"},)"
                     R"({"field":"dur","op":">","value":42.5}])") == Found{3});
    }

    TEST_CASE("a lane and a request parameter keep the type of their value") {
        const auto served = serve("viz_lane_types", typed_trace());
        Served& s = *served;
        const dstd::Pair<dstd::StringView, Found> cases[] = {
            {R"(lanes=[{"field":"name","value":"5"}])", {2, 3}},
            {R"(lanes={"field":"name","value":5})", {2, 3}},
            {R"(lanes=[{"field":"name","value":"4k_read"}])", {0}},
            {R"(lanes=[{"field":"pid","value":"2"}])", {1}},
            {R"(lanes=[{"field":"pid","value":-1}])", {9}},
            {R"(lanes=[{"field":"args.n","value":"5"}])", {2, 3}},
            {R"(lanes=[{"field":"args.n","value":18446744073709551615}])", {5}},
            {R"(lanes=[{"field":"fhash","value":"0abc1234"}])", {0}},
            {R"(cat=x"y\z)", {4}},
            {"pid=2", {1}},
            {"pid=02", {1}},
            {"pid=2.0", {1}},
            {"pid=-1", {9}},
            {"pid=-01", {9}},
            {"pid=3&tid=2", {3}},
            {"pid=18446744073709551615", {5}},
        };
        for (const auto& [request, want] : cases) {
            CAPTURE(request);
            CHECK(ask(s, request) == want);
        }
    }

    TEST_CASE("a value with no use in its filter shows no event") {
        const auto served = serve("viz_filter_unusable", typed_trace());
        Served& s = *served;
        for (const dstd::StringView request :
             {R"(filters=[{"field":"dur","op":">=","value":{"a":1}}])",
              R"(filters=[{"field":"dur","op":">=","value":[1]}])",
              R"(filters=[{"field":"dur","op":">=","value":null}])",
              R"(filters=[{"field":"dur","op":">=","value":true}])",
              R"(filters=[{"field":"dur","op":">=","value":"40k"}])",
              R"(filters=[{"field":"dur","op":">=","value":""}])",
              R"(filters=[{"field":"dur","op":">=","value":"nan"}])",
              R"(filters=[{"field":"dur","op":">=","value":"1 or 1 == 1"}])",
              R"(filters=[{"field":"dur","op":"!=","value":1}])",
              R"(filters=[{"field":"dur","op":">="}])",
              R"(filters=[{"field":"dur","value":1}])",
              R"(filters=[{"op":">=","value":1}])",
              R"(filters=[{"field":5,"op":">=","value":1}])",
              R"(filters=[{"field":"","op":">=","value":1}])",
              R"(filters=[5])",
              R"(filters=5)",
              R"(filters=[{"field")",
              R"(lanes=[{"field":"pid","value":null}])",
              R"(lanes=[{"field":"pid","value":"abc"}])",
              R"(lanes=[{"field":"pid"}])",
              R"(lanes="pid")",
              "pid=abc",
              "pid=1.5",
              "pid=1.00000000000000001",
              "pid=0x2",
              "tid=1abc",
              "pid=18446744073709551616"}) {
            CAPTURE(request);
            CHECK(ask(s, request) == Found{});
        }
    }

    TEST_CASE("the duql of a request holds next to its filters") {
        const auto served = serve("viz_filter_duql", typed_trace());
        Served& s = *served;
        for (const dstd::StringView duql :
             {"pid%20==%203", "where%20pid%20==%203",
              "pid%20==%203%20%23%20three", "pid%20==%203%20or%20pid%20==%203"})
            for (const dstd::Pair<dstd::StringView, Found>& more :
                 {dstd::Pair<dstd::StringView, Found>{"", {2, 3, 4}},
                  {R"(&filters=[{"field":"name","op":"=","value":"5"}])",
                   {2, 3}}}) {
                CAPTURE(duql);
                CAPTURE(more.first);
                Found out;
                for (auto e :
                     parsed(s, dstd::fmt<"/api/viz/events?summary=1&begin=0&"
                                         "end=4000&ts_normalize=0&duql={}{}">(
                                   duql, more.first))["events"]
                         .get_array())
                    out.push_back((e["ts"].get_int64().value() - FIRST_TS) /
                                  100);
                std::sort(out.begin(), out.end());
                CHECK(out == more.second);
            }
    }

    TEST_CASE("the duql of a request holds for the events with no time") {
        const auto served = serve(
            "viz_untimed_duql",
            "[\n"
            R"({"name":"a","cat":"GPU","pid":1,"tid":1,"ts":0,"dur":7,"ph":1})"
            "\n"
            R"({"name":"b","cat":"GPU","pid":2,"tid":1,"ts":0,"dur":7,"ph":1})"
            "\n"
            R"({"name":"c","cat":"GPU","pid":2,"tid":1,"ts":9,"dur":7,"ph":1})"
            "\n]\n");
        for (const auto& [duql, want] :
             {dstd::Pair<dstd::StringView, std::int64_t>{"", 2},
              {"pid%20==%202", 1},
              {"where%20pid%20==%202", 1},
              {"pid%20==%202%20%23%20two", 1},
              {"pid%20==%201%20or%20pid%20==%202", 2}}) {
            CAPTURE(duql);
            CHECK(parsed(*served,
                         dstd::fmt<"/api/viz/untimed?duql={}">(duql))["count"]
                      .get_int64()
                      .value() == want);
        }
    }

    TEST_CASE("the counters keep to the process of the request") {
        dstd::String trace = "[\n";
        for (int i = 0; i < 40; ++i) {
            const int pid = i % 4 == 0 ? 1 : 2;
            const int tid = i % 2;
            dstd::fmt_append<
                R"({"name":"read","cat":"POSIX","pid":{},"tid":{},"ts":{},)"
                R"("dur":5,"ph":1,"args":{"ret":10}})"
                "\n"
                R"({"name":"mem","cat":"sys","pid":{},"tid":{},"ts":{},)"
                R"("ph":2,"args":{"free":7}})"
                "\n">(trace, pid, tid, 1000 + i * 100, pid, tid,
                      1050 + i * 100);
        }
        const auto served = serve("viz_counter_process", trace + "]\n");
        Served& s = *served;
        const auto bytes = [&](dstd::StringView more) {
            double n = 0;
            for (auto v :
                 parsed(s, dstd::fmt<"/api/viz/counters?begin=0&end=6000&"
                                     "buckets=16&ts_normalize=0{}">(
                               more))["read_bytes"]
                     .get_array())
                n += v.get_double().value();
            return n;
        };
        const auto samples = [&](dstd::StringView more) {
            dstd::Pair<double, double> out{0, 0};
            for (auto block :
                 parsed(s,
                        dstd::fmt<"/api/viz/density?begin=0&end=6000&width=300"
                                  "&ts_normalize=0{}">(more))["density"]
                     .get_array()) {
                if (block["counter"].error()) continue;
                const double n = block["count"].get_double().value();
                out.first += n;
                if (block["pid"].get_int64().value() != 1) out.second += n;
            }
            return out;
        };
        using Samples = dstd::Pair<double, double>;
        // The second form goes past the summary to a scan.
        for (const dstd::StringView scan : {"", "&duql=tid%20%3E=%200"}) {
            CAPTURE(scan);
            CHECK(bytes(scan) == 400);
            CHECK(bytes(dstd::fmt<"{}&pid=1">(scan)) == 100);
            CHECK(bytes(dstd::fmt<"{}&tid=1">(scan)) == 200);
            CHECK(bytes(dstd::fmt<"{}&pid=2&tid=0">(scan)) == 100);
            CHECK(bytes(dstd::fmt<"{}&pid=3">(scan)) == 0);
            CHECK(samples(scan) == Samples{40, 30});
            CHECK(samples(dstd::fmt<"{}&pid=1">(scan)) == Samples{10, 0});
            CHECK(samples(dstd::fmt<"{}&pid=2&tid=0">(scan)) ==
                  Samples{10, 10});
            CHECK(samples(dstd::fmt<"{}&pid=3">(scan)) == Samples{0, 0});
        }
    }
}
