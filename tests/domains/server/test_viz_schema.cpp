// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/trace_api.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz_api.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_rechunker.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <doctest/doctest.h>
#include <domains/server/viz_serve.h>
#include <simdjson.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cmath>
#include <cstdint>
#include <fstream>
#include <memory>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;
using namespace dftracer::utils::domains::server::viz_test;

namespace {

// A web access log: float seconds for time and duration, a text client as
// the entity, and a hosts row set naming each client's server. Records
// without a time are untimed.
constexpr const char* WEBLOG_SCHEMA = R"(id: srv_weblog
fields:
  t: {type: float, role: time, unit: s, optional: true}
  took: {type: float, role: duration, unit: s}
  client: {type: string, role: entity}
  req: {type: string}
  status: {type: int}
  host: {type: string}
source: "hosts = select client, name = host | distinct"
)";

// OpenTelemetry-like spans: nested fields and nanosecond times.
constexpr const char* OTEL_SCHEMA = R"(id: srv_otel
fields:
  name: {type: string}
  start: {type: int, path: span.start_ns, role: time, unit: ns}
  length: {type: int, path: span.dur_ns, role: duration, unit: ns}
  service: {type: string, path: resource.service, role: entity}
)";

// The parity twin: dftracer's pid, ts, dur and name under other names.
constexpr const char* TWIN_SCHEMA = R"(id: srv_twin
fields:
  op: {type: string}
  at: {type: int, role: time, unit: us}
  len: {type: int, role: duration, unit: us}
  who: {type: int, role: entity}
)";

// Records with an "args" object of their own, which holds the entity.
constexpr const char* ARGS_SCHEMA = R"(id: srv_args
fields:
  job: {type: string}
  begin: {type: int, role: time, unit: us}
  span: {type: int, role: duration, unit: us}
  who: {type: int, path: args.who, role: entity}
)";

// A key with a bracket beside a list of the same name.
constexpr const char* BRACKET_SCHEMA = R"(id: srv_bracket
fields:
  step: {type: string}
  from: {type: int, role: time, unit: us}
  lasts: {type: int, role: duration, unit: us}
  worker: {type: string, path: "worker[0]", role: entity}
)";

// The records name the entity by numbers with a fraction, whatever the type.
constexpr const char* FLOAT_SCHEMA = R"(id: srv_float
fields:
  phase: {type: string}
  since: {type: int, role: time, unit: us}
  took_us: {type: int, role: duration, unit: us}
  zone: {type: int, role: entity}
)";

void register_schemas() {
    for (const char* spec : {WEBLOG_SCHEMA, OTEL_SCHEMA, TWIN_SCHEMA,
                             ARGS_SCHEMA, BRACKET_SCHEMA, FLOAT_SCHEMA})
        dftu_utils_test::ok_ref(
            trace::index::register_schema(spec, "test_viz_schema"));
}

dstd::String file_of(Served& s) {
    return dstd::String(s.index->files().front().path.str());
}

constexpr int WEB_RECORDS = 300;
constexpr int WEB_UNTIMED = 3;
constexpr double WEB_T0 = 1700000000.5;

dstd::String weblog() {
    dstd::String out;
    for (int i = 0; i < WEB_RECORDS; ++i) {
        out += R"({"t":)" + dstd::to_string(WEB_T0 + i * 0.01);
        out += R"(,"took":)" + dstd::to_string(0.002 + (i % 5) * 0.001);
        out += R"(,"client":"10.0.0.)" + dstd::to_string(i % 3) + '"';
        out += R"(,"req":")" + dstd::String(i % 2 ? "GET /a" : "POST /b") + '"';
        out +=
            R"(,"status":200,"host":"web-)" + dstd::to_string(i % 3) + "\"}\n";
    }
    for (int i = 0; i < WEB_UNTIMED; ++i)
        out += R"({"took":0.5,"client":"10.0.0.9","req":"GET /late",)"
               R"("status":504,"host":"web-9"})"
               "\n";
    return out;
}

constexpr int OTEL_REQUESTS = 50;
constexpr std::int64_t OTEL_T0 = 1700000000000000000;

dstd::String otel() {
    dstd::String out;
    auto span = [&](dstd::StringView name, dstd::CStringView service,
                    std::int64_t start, std::int64_t dur) {
        out += R"({"name":")" + dstd::String(name) +
               R"(","span":{"start_ns":)" + dstd::to_string(start) +
               R"(,"dur_ns":)" + dstd::to_string(dur) +
               R"(},"resource":{"service":")" + service.c_str() + "\"}}\n";
    };
    for (int i = 0; i < OTEL_REQUESTS; ++i) {
        const std::int64_t t = OTEL_T0 + i * 20'000'000LL;
        span("handle", "api", t, 10'000'000);
        span("db.query", "api", t + 1'000'000, 2'000'000);
        span("render", "api", t + 4'000'000, 5'000'000);
        span("exec", "db", t + 1'100'000, 1'500'000);
    }
    return out;
}

// One process per pid, each running open > (read, write) per step.
struct TwinEvent {
    const char* name;
    std::int64_t pid;
    std::int64_t ts;
    std::int64_t dur;
};

dstd::Vector<TwinEvent> twin_events() {
    dstd::Vector<TwinEvent> out;
    for (std::int64_t pid : {101, 102})
        for (std::int64_t i = 0; i < 200; ++i) {
            const std::int64_t t = 1'000'000 + i * 1000 + (pid - 101) * 7;
            out.push_back({"open", pid, t, 800});
            out.push_back({"read", pid, t + 100, 300});
            out.push_back({"write", pid, t + 450, 200});
        }
    return out;
}

dstd::String twin_dftracer() {
    dstd::String out = "[\n";
    for (const auto& e : twin_events())
        out += R"({"name":")" + dstd::String(e.name) +
               R"(","cat":"POSIX","ph":1,"pid":)" + dstd::to_string(e.pid) +
               R"(,"tid":)" + dstd::to_string(e.pid) + R"(,"ts":)" +
               dstd::to_string(e.ts) + R"(,"dur":)" + dstd::to_string(e.dur) +
               "}\n";
    return out + "]\n";
}

dstd::String twin_generic() {
    dstd::String out;
    for (const auto& e : twin_events())
        out += R"({"op":")" + dstd::String(e.name) + R"(","who":)" +
               dstd::to_string(e.pid) + R"(,"at":)" + dstd::to_string(e.ts) +
               R"(,"len":)" + dstd::to_string(e.dur) + "}\n";
    return out;
}

// Events and density blocks of a density body: how many and their summed
// durations, which any bucketing of the same events preserves.
struct DensityTotals {
    double count = 0;
    double total = 0;
};

DensityTotals density_totals(dstd::StringView body) {
    simdjson::dom::parser p;
    auto root = p.parse(simdjson::padded_string(body)).value();
    DensityTotals t;
    for (auto e : root["events"].get_array()) {
        t.count += 1;
        t.total += e["dur"].get_double().value();
    }
    for (auto b : root["density"].get_array()) {
        t.count += b["count"].get_double().value();
        t.total += b["total"].get_double().value();
    }
    return t;
}

// name -> (count, total) of a stats body.
dstd::Map<dstd::String, dstd::Pair<std::uint64_t, double>> stat_rows(
    dstd::StringView body) {
    simdjson::dom::parser p;
    auto root = p.parse(simdjson::padded_string(body)).value();
    dstd::Map<dstd::String, dstd::Pair<std::uint64_t, double>> out;
    for (auto r : root["names"].get_array())
        out[dstd::String(r["name"].get_string().value())] = {
            r["count"].get_uint64().value(), r["total"].get_double().value()};
    return out;
}

// Whether the summary answered: only a scan reports the time a row covers.
bool from_summary(dstd::StringView body) {
    simdjson::dom::parser p;
    auto root = p.parse(simdjson::padded_string(body)).value();
    for (auto r : root["names"].get_array())
        if (r["coverage"].get_double().value() != 0) return false;
    return true;
}

}  // namespace

TEST_SUITE("viz_schema") {
    TEST_CASE("a web log serves through its record schema") {
        register_schemas();
        auto s = serve("viz_schema_web", weblog(), true);
        CHECK(s->index->record_schema().id == "srv_weblog");

        simdjson::dom::parser p;
        // Bounds: the time role's zonemap, seconds to microseconds.
        auto info =
            p.parse(simdjson::padded_string(get(*s, "/api/info"))).value();
        const auto t0 = static_cast<std::int64_t>(std::llround(WEB_T0 * 1e6));
        CHECK(info["time_range"]["min_timestamp_us"].get_int64().value() == t0);
        CHECK(info["time_range"]["max_timestamp_us"].get_int64().value() >=
              t0 + (WEB_RECORDS - 1) * 10000);
        CHECK(dstd::String(info["schema"]["decoder"].get_string().value()) ==
              "path");
        CHECK(dstd::String(
                  info["schema"]["fields"]["entity"].get_string().value()) ==
              "client");
        CHECK(dstd::String(
                  info["schema"]["fields"]["label"].get_string().value()) ==
              "req");

        const dstd::String window = "begin=0&end=10000000";
        // Density: every timed record, whether folded or drawn.
        for (const dstd::String& extra :
             {dstd::String(), "&file=" + file_of(*s)}) {
            const auto t = density_totals(
                get(*s, "/api/viz/density?" + window + "&width=200" + extra));
            CHECK(t.count == doctest::Approx(WEB_RECORDS));
        }

        // Events carry the label, a numeric lane id and microsecond times.
        auto events = p.parse(simdjson::padded_string(
                                  get(*s, "/api/viz/events?" + window +
                                              "&summary=1&width=100000")))
                          .value();
        dstd::Set<dstd::String> names;
        std::size_t n = 0;
        for (auto e : events["events"].get_array()) {
            ++n;
            names.insert(dstd::String(e["name"].get_string().value()));
            CHECK(e["pid"].is_int64());
            CHECK(e["dur"].get_int64().value() >= 2000);
        }
        CHECK(n == WEB_RECORDS);
        CHECK(names == dstd::Set<dstd::String>{"GET /a", "POST /b"});

        auto untimed = p.parse(simdjson::padded_string(
                                   get(*s, "/api/viz/untimed?limit=10")))
                           .value();
        CHECK(untimed["count"].get_uint64().value() == WEB_UNTIMED);
        for (auto e : untimed["events"].get_array()) {
            CHECK(dstd::String(e["name"].get_string().value()) == "GET /late");
            CHECK(e["dur"].get_int64().value() == 500000);
        }

        // Analyze: per label and per entity value, summary and live alike.
        for (const dstd::String& extra :
             {dstd::String(), "&file=" + file_of(*s)}) {
            const auto by_name = stat_rows(
                get(*s, "/api/viz/stats?begin=0&end=10000000" + extra));
            REQUIRE(by_name.size() == 2);
            CHECK(by_name.at("GET /a").first == WEB_RECORDS / 2);
            const auto by_pid = stat_rows(get(
                *s, "/api/viz/stats?begin=0&end=10000000&group=pid" + extra));
            CHECK(by_pid.size() == 3);
            CHECK(by_pid.count("10.0.0.1") == 1);
        }

        // Process tree: one node per client, named, on its host.
        auto tree =
            p.parse(simdjson::padded_string(get(*s, "/api/viz/proctree")))
                .value();
        dstd::Map<dstd::String, dstd::String> host_of;
        for (auto node : tree["nodes"].get_array())
            host_of[dstd::String(node["label"].get_string().value())] =
                dstd::String(node["host"].get_string().value());
        CHECK(host_of ==
              dstd::Map<dstd::String, dstd::String>{{"10.0.0.0", "web-0"},
                                                    {"10.0.0.1", "web-1"},
                                                    {"10.0.0.2", "web-2"}});

        // Columns: the record's fields; the time and duration axes are not
        // group options, the entity is.
        auto cols =
            p.parse(simdjson::padded_string(get(*s, "/api/viz/columns")))
                .value();
        dstd::Set<dstd::String> col_names;
        for (auto c : cols["columns"].get_array())
            col_names.insert(dstd::String(c.get_string().value()));
        CHECK(col_names.count("client") == 1);
        CHECK(col_names.count("status") == 1);
        CHECK(col_names.count("t") == 0);
        CHECK(col_names.count("took") == 0);

        // A user filter names the record's own fields.
        const auto filtered = density_totals(
            get(*s, "/api/viz/density?" + window +
                        "&width=200&duql=client%20%3D%3D%20%2210.0.0.1%22"));
        CHECK(filtered.count == doctest::Approx(WEB_RECORDS / 3));
    }

    TEST_CASE("nested nanosecond spans serve through their record schema") {
        register_schemas();
        auto s = serve("viz_schema_otel", otel(), true);
        CHECK(s->index->record_schema().id == "srv_otel");

        simdjson::dom::parser p;
        auto info =
            p.parse(simdjson::padded_string(get(*s, "/api/info"))).value();
        CHECK(info["time_range"]["min_timestamp_us"].get_int64().value() ==
              OTEL_T0 / 1000);

        const auto t = density_totals(
            get(*s, "/api/viz/density?begin=0&end=10000000&width=300"));
        CHECK(t.count == doctest::Approx(OTEL_REQUESTS * 4));
        CHECK(t.total == doctest::Approx(OTEL_REQUESTS * 18500.0));

        auto untimed =
            p.parse(simdjson::padded_string(get(*s, "/api/viz/untimed")))
                .value();
        CHECK(untimed["count"].get_uint64().value() == 0);

        // No hosts row set: every service is a root with no host.
        auto tree_nodes =
            p.parse(simdjson::padded_string(get(*s, "/api/viz/proctree")))
                .value();
        dstd::Set<dstd::String> services;
        for (auto node : tree_nodes["nodes"].get_array()) {
            services.insert(dstd::String(node["label"].get_string().value()));
            CHECK(dstd::String(node["host"].get_string().value()).empty());
            CHECK(node["parent"].get_int64().value() == -1);
        }
        CHECK(services == dstd::Set<dstd::String>{"api", "db"});
    }

    // One key of each record holds the dots that the schema's paths spell.
    TEST_CASE("role fields whose key holds a dot serve as nested ones") {
        register_schemas();
        dstd::String trace;
        for (int i = 0; i < 100; ++i)
            trace += dstd::fmt<
                R"({"name":"handle","span.start_ns":{},"span.dur_ns":5000,"resource.service":"api"}
)">(OTEL_T0 + i * 1000000LL);
        auto s = serve("viz_schema_flat", trace);
        CHECK(s->index->record_schema().id == "srv_otel");

        const auto t = density_totals(
            get(*s, "/api/viz/density?begin=0&end=10000000&width=300"));
        CHECK(t.count == doctest::Approx(100));
        CHECK(t.total == doctest::Approx(500));
        // The summary answers the first, a scan the second.
        for (const dstd::StringView extra :
             {"", "&duql=name%20%3D%3D%20%22handle%22"}) {
            INFO("extra " << extra);
            const dstd::String body = get(
                *s,
                dstd::fmt<"/api/viz/stats?begin=0&end=10000000&group=pid{}">(
                    extra));
            CHECK(from_summary(body) == extra.empty());
            const auto rows = stat_rows(body);
            CHECK(rows.size() == 1);
            CHECK(rows.count("api") == 1);
        }
    }

    TEST_CASE("a role path with a bracket names a key, not an item") {
        register_schemas();
        dstd::String trace;
        for (int i = 0; i < 100; ++i)
            trace += dstd::fmt<
                R"({"step":"s","from":{},"lasts":5,"worker":["list"],"worker[0]":"key"}
)">(1000 + i * 10);
        auto s = serve("viz_schema_bracket", trace);
        CHECK(s->index->record_schema().id == "srv_bracket");
        // The summary answers the first, a scan the second.
        for (const dstd::StringView extra :
             {"", "&duql=step%20%3D%3D%20%22s%22"}) {
            INFO("extra " << extra);
            const dstd::String body = get(
                *s, dstd::fmt<"/api/viz/stats?begin=0&end=10000&ts_normalize=0"
                              "&group=pid{}">(extra));
            CHECK(from_summary(body) == extra.empty());
            const auto rows = stat_rows(body);
            CHECK(rows.size() == 1);
            CHECK(rows.count("key") == 1);
        }
    }

    TEST_CASE("a float entity is one group of the summary and of a scan") {
        register_schemas();
        dstd::String trace;
        for (int i = 0; i < 100; ++i)
            trace += dstd::fmt<
                R"({"phase":"s","since":{},"took_us":5,"zone":{}}
)">(1000 + i * 10, i % 2 ? "7.0" : "1.25");
        auto s = serve("viz_schema_float", trace);
        CHECK(s->index->record_schema().id == "srv_float");
        // The summary answers the first, a scan the second.
        for (const dstd::StringView extra :
             {"", "&duql=phase%20%3D%3D%20%22s%22"}) {
            INFO("extra " << extra);
            const dstd::String body = get(
                *s, dstd::fmt<"/api/viz/stats?begin=0&end=10000&ts_normalize=0"
                              "&group=pid{}">(extra));
            CHECK(from_summary(body) == extra.empty());
            const auto rows = stat_rows(body);
            CHECK(rows.size() == 2);
            CHECK(rows.count("7") == 1);
            CHECK(rows.count("1.25") == 1);
        }
    }

    TEST_CASE("a fraction has its own lane beside its text and a near one") {
        register_schemas();
        dstd::String trace;
        for (int i = 0; i < 100; ++i) {
            const dstd::StringView zone[] = {"1.25", R"("1.25")", "0.1234567",
                                             "0.1234568"};
            trace += dstd::fmt<
                R"({"phase":"s","since":{},"took_us":5,"zone":{}}
)">(1000 + i * 10, zone[i % 4]);
        }
        auto s = serve("viz_schema_lanes", trace);
        simdjson::dom::parser p;
        const auto doc =
            p.parse(simdjson::padded_string(
                        get(*s,
                            "/api/viz/events?begin=0&end=10000&ts_normalize=0"
                            "&summary=1&width=100000")))
                .value();
        dstd::Set<std::int64_t> lanes;
        for (auto e : doc["events"].get_array())
            lanes.insert(e["pid"].get_int64().value());
        CHECK(lanes.size() == 4);
    }

    TEST_CASE("a duration bound under a microsecond stays apart from zero") {
        register_schemas();
        dstd::String trace;
        for (int i = 0; i < 100; ++i)
            trace += dstd::fmt<
                R"({"t":{},"took":{},"client":"a","req":"{}","status":1,"host":"h"}
)">(i, i % 2 ? "2e-7" : "5e-7", i % 2 ? "short" : "long");
        auto s = serve("viz_schema_bound", trace);
        CHECK(s->index->record_schema().id == "srv_weblog");
        // filters=[{"field":"duration","op":">","value":"0.4"}]
        const auto rows = stat_rows(
            get(*s,
                "/api/viz/stats?begin=0&end=200000000&ts_normalize=0&filters="
                "%5B%7B%22field%22%3A%22duration%22%2C%22op%22%3A%22%3E%22%2C"
                "%22value%22%3A%220.4%22%7D%5D"));
        REQUIRE(rows.size() == 1);
        CHECK(rows.at("long").first == 50);
    }

    TEST_CASE("a duration bound meets the event that has just that duration") {
        register_schemas();
        dstd::String seconds;
        dstd::String nanos;
        // 0.05 / 1e6 is above 5e-8, and 1.001 / 1e-3 is below 1001.
        const dstd::StringView took[] = {"4e-8", "5e-8", "6e-8"};
        const dstd::StringView names[] = {"below", "at", "above"};
        for (int i = 0; i < 99; ++i) {
            seconds += dstd::fmt<
                R"({"t":{},"took":{},"client":"a","req":"{}","status":1,"host":"h"}
)">(i, took[i % 3], names[i % 3]);
            nanos += dstd::fmt<
                R"({"name":"{}","span":{"start_ns":{},"dur_ns":{}},"resource":{"service":"a"}}
)">(names[i % 3], OTEL_T0 + i, 1000 + i % 3);
        }
        auto web = serve("viz_schema_bound_s", seconds);
        CHECK(web->index->record_schema().id == "srv_weblog");
        auto spans = serve("viz_schema_bound_ns", nanos);
        // filters=[{"field":"duration","op":"...","value":"..."}]
        const auto rows_of = [](Served& s, dstd::StringView op,
                                dstd::StringView value) {
            return stat_rows(get(
                s, dstd::fmt<"/api/viz/stats?begin=0&end=2000000000000000&"
                             "ts_normalize=0&filters=%5B%7B%22field%22%3A%22"
                             "duration%22%2C%22op%22%3A%22{}%22%2C%22value%22"
                             "%3A%22{}%22%7D%5D">(op, value)));
        };
        for (const dstd::StringView op : {"%3E%3D", "%3C%3D", "%3D"}) {
            CAPTURE(op);
            const auto web_rows = rows_of(*web, op, "0.05");
            CHECK(web_rows.count("at") == 1);
            CHECK(web_rows.size() == (op == "%3D" ? 1 : 2));
            const auto span_rows = rows_of(*spans, op, "1.001");
            CHECK(span_rows.count("at") == 1);
            CHECK(span_rows.size() == (op == "%3D" ? 1 : 2));
        }
    }

    TEST_CASE("a schema field at another path groups by its own name") {
        register_schemas();
        auto s = serve("viz_schema_renamed", otel());
        using Groups = dstd::Set<dstd::String>;
        auto groups = [&s](dstd::StringView column) {
            return block_groups(
                get(*s, dstd::fmt<"/api/viz/density?begin=0&end=10000000"
                                  "&width=300&group_by={}">(column)));
        };
        CHECK(groups("resource.service") == Groups{"api", "db"});
        CHECK(groups("service") == Groups{"api", "db"});
        CHECK(groups("name,service") == Groups{"handle\x1f"
                                               "api",
                                               "db.query\x1f"
                                               "api",
                                               "render\x1f"
                                               "api",
                                               "exec\x1f"
                                               "db"});
        // Only the args key of that name, which no record has.
        CHECK(groups("args.service") == Groups{""});
    }

    TEST_CASE("the stats of a window name a file as those of the trace do") {
        dstd::String trace = "[\n";
        for (const char* file : {"A", "B"})
            trace += dstd::fmt<
                R"({"name":"FH","cat":"dftracer","ph":"M","pid":1,"tid":1,"args":{"name":"/f/{}","value":"{}"}}
)">(file, file);
        // No record names the file of C, and the last event has no file.
        const char* const args[] = {R"({"fhash":"A"})", R"({"fhash":"B"})",
                                    R"({"fhash":"C"})", "{}"};
        for (int i = 0; i < 200; ++i)
            trace += dstd::fmt<
                R"({"name":"r","cat":"POSIX","ph":1,"pid":1,"tid":1,"ts":{},"dur":5,"args":{}}
)">(1000 + i * 10, args[i % 4]);
        auto s = serve("viz_stats_files", trace + "]\n");
        using Rows = decltype(stat_rows(""));
        const auto stats = [&s](dstd::StringView window, bool is_summary) {
            const dstd::String body =
                get(*s, dstd::fmt<"/api/viz/stats?{}&ts_normalize=0"
                                  "&group=fhash">(window));
            CHECK(from_summary(body) == is_summary);
            return stat_rows(body);
        };
        const Rows all = {
            {"/f/A", {50, 250.0}}, {"/f/B", {50, 250.0}}, {"C", {50, 250.0}}};
        CHECK(stats("begin=0&end=100000", true) == all);
        CHECK(stats("begin=0&end=100000&duql=dur%20%3E%201", false) == all);
        CHECK(stats("begin=1000&end=1398", false) == Rows{{"/f/A", {10, 50.0}},
                                                          {"/f/B", {10, 50.0}},
                                                          {"C", {10, 50.0}}});
    }

    TEST_CASE("nested nanosecond spans nest into a call tree") {
        register_schemas();
        auto s = serve("viz_schema_otel_tree", otel(), true);
        simdjson::dom::parser p;
        auto tree = p.parse(simdjson::padded_string(get(
                                *s, "/api/viz/calltree?begin=0&end=10000000")))
                        .value();
        dstd::Map<dstd::String, double> top;
        dstd::Map<dstd::String, double> under_handle;
        for (auto c : tree["tree"]["children"].get_array()) {
            const dstd::String name(c["name"].get_string().value());
            top[name] = c["total"].get_double().value();
            if (name == "handle")
                for (auto k : c["children"].get_array())
                    under_handle[dstd::String(k["name"].get_string().value())] =
                        k["total"].get_double().value();
        }
        CHECK(top["handle"] == doctest::Approx(OTEL_REQUESTS * 10000.0));
        CHECK(top["exec"] == doctest::Approx(OTEL_REQUESTS * 1500.0));
        CHECK(under_handle["db.query"] ==
              doctest::Approx(OTEL_REQUESTS * 2000.0));
        CHECK(under_handle["render"] ==
              doctest::Approx(OTEL_REQUESTS * 5000.0));
        const auto histogram =
            p.parse(simdjson::padded_string(
                        get(*s, "/api/viz/histogram?begin=0&end=10000000")))
                .value();
        CHECK(histogram["max"].get_double().value() ==
              doctest::Approx(10000.0));
    }

    TEST_CASE("durations in seconds show as microseconds in the call tree") {
        register_schemas();
        auto s = serve("viz_schema_web_tree", weblog());
        simdjson::dom::parser p;
        const auto tree =
            p.parse(simdjson::padded_string(
                        get(*s, "/api/viz/calltree?begin=0&end=10000000")))
                .value();
        // 60 records of each of 2, 3, 4, 5 and 6 ms.
        CHECK(tree["tree"]["total"].get_double().value() ==
              doctest::Approx(60 * 20000.0));
    }

    TEST_CASE("the columns endpoint refuses files of two record schemas") {
        register_schemas();
        auto s = dstd::make_unique<Served>("viz_schema_mixed");
        gzip_member_helpers::write_single_member(s->dir.path() / "a.pfw.gz",
                                                 twin_dftracer());
        gzip_member_helpers::write_single_member(s->dir.path() / "b.pfw.gz",
                                                 twin_generic());
        s->index = index_over(s->dir.path());
        REQUIRE(s->index->file_count() == 2);
        register_viz_api(s->router, *s->index);

        const HttpResponse resp = respond(s->router, "/api/viz/columns");
        CHECK(resp.status_code == 400);
        CHECK(resp.body.find("one record schema") != dstd::String::npos);
    }

    TEST_CASE("a trace served as dftracer and as generic records agree") {
        register_schemas();
        auto dft = serve("viz_schema_dft", twin_dftracer(), true);
        auto gen = serve("viz_schema_gen", twin_generic(), true);
        CHECK(dft->index->record_schema().id == "dftracer");
        CHECK(gen->index->record_schema().id == "srv_twin");
        CHECK(dft->index->global_min_timestamp_us() ==
              gen->index->global_min_timestamp_us());

        const dstd::String window = "begin=0&end=10000000";
        for (const dstd::String& extra :
             {dstd::String(), dstd::String("&file=")}) {
            auto target = [&](Served& s) {
                return "/api/viz/density?" + window + "&width=250" + extra +
                       (extra.empty() ? "" : file_of(s));
            };
            const auto a = density_totals(get(*dft, target(*dft)));
            const auto b = density_totals(get(*gen, target(*gen)));
            CHECK(a.count ==
                  doctest::Approx(static_cast<double>(twin_events().size())));
            CHECK(b.count == doctest::Approx(a.count));
            CHECK(b.total == doctest::Approx(a.total));
        }

        for (const dstd::String& extra :
             {dstd::String(), dstd::String("&file=")}) {
            auto target = [&](Served& s) {
                return "/api/viz/stats?" + window + extra +
                       (extra.empty() ? "" : file_of(s));
            };
            const auto a = stat_rows(get(*dft, target(*dft)));
            const auto b = stat_rows(get(*gen, target(*gen)));
            CHECK(a.size() == 3);
            CHECK(a == b);
        }

        const dstd::String tree = get(*dft, "/api/viz/calltree?" + window);
        CHECK(tree.find(R"("name":"read","total":120000.0)") !=
              dstd::String::npos);
        CHECK(tree == get(*gen, "/api/viz/calltree?" + window));
        CHECK(get(*dft, "/api/viz/calltree?" + window + "&group=pid") ==
              get(*gen, "/api/viz/calltree?" + window + "&group=pid"));
        CHECK(get(*dft, "/api/viz/histogram?" + window) ==
              get(*gen, "/api/viz/histogram?" + window));
    }

    TEST_CASE("a path record's own args object is grouped by its full name") {
        register_schemas();
        dstd::String trace;
        for (int i = 0; i < 200; ++i)
            trace += dstd::fmt<
                R"({"job":"j","begin":{},"span":5,"who":3,"b":1,"args":{"who":7,"b":9}}
)">(1000 + i * 10);
        auto s = serve("viz_schema_args", trace);
        CHECK(s->index->record_schema().id == "srv_args");

        const dstd::StringView window = "begin=0&end=10000&ts_normalize=0";
        const dstd::StringView columns[][2] = {
            {"b", "1"}, {"args.b", "1"}, {"args.args.b", "9"}};
        for (const auto& [column, group] : columns) {
            INFO("group_by=" << column);
            const dstd::String body =
                get(*s, dstd::fmt<"/api/viz/density?{}&width=100&group_by={}">(
                            window, column));
            CHECK(block_groups(body) ==
                  dstd::Set<dstd::String>{dstd::String(group)});
        }

        // The summary answers the first, a scan the second.
        for (const dstd::StringView extra : {"", "&duql=b%20%3D%3D%201"}) {
            INFO("extra " << extra);
            const dstd::String body = get(
                *s, dstd::fmt<"/api/viz/stats?{}&group=pid{}">(window, extra));
            CHECK(from_summary(body) == extra.empty());
            const auto rows = stat_rows(body);
            CHECK(rows.size() == 1);
            CHECK(rows.count("7") == 1);
        }
    }

    TEST_CASE("a bare name does not reach into a path record's args object") {
        register_schemas();
        dstd::String trace =
            R"({"job":"long","begin":1000,"span":500000,"args":{"who":7,"c":5}}
)";
        for (int i = 0; i < 200; ++i)
            trace += dstd::fmt<
                R"({"job":"j","begin":{},"span":5,"args":{"who":7,"c":5}}
)">(1000 + i * 1000);
        auto s = serve("viz_schema_bare", trace);
        CHECK(s->index->record_schema().id == "srv_args");

        // The long record opens before the window, so the summary gives it.
        const dstd::StringView window =
            "/api/viz/stats?begin=100000&end=110000&ts_normalize=0&group=name";
        const auto rows = [&](dstd::StringView filter) {
            return stat_rows(get(*s, dstd::fmt<"{}&duql={}">(window, filter)));
        };
        CHECK(rows("c%20%3D%3D%205").empty());
        CHECK(rows("args.c%20%3D%3D%205").count("long") == 1);
    }

    TEST_CASE("a request names a process or thread by the id it shows") {
        register_schemas();
        dstd::String lines = R"({"op":"a","who":0,"at":1000,"len":5}
{"op":"b","at":1010,"len":5}
{"op":"d","who":"7","at":1020,"len":5}
)";
        for (int i = 0; i < 57; ++i)
            dstd::fmt_append<R"({"op":"c","who":7,"at":{},"len":5})"
                             "\n">(lines, 1030 + i * 10);
        auto s = serve("viz_schema_no_id", lines);
        CHECK(s->index->record_schema().id == "srv_twin");
        for (const auto& [ids, want] :
             {dstd::Pair<dstd::StringView, double>{"pid=0", 2},
              {"pid=7", 58},
              {"pid=8", 0},
              {"tid=0", 60},
              {"tid=0&pid=7", 58},
              {"tid=7", 0}}) {
            CAPTURE(ids);
            const dstd::String body =
                get(*s, dstd::fmt<"/api/viz/density?begin=0&end=10000&"
                                  "ts_normalize=0&width=100&{}">(ids));
            CHECK(density_totals(body).count == want);
        }
    }

    TEST_CASE("a request id equals each spelling that shows as it") {
        register_schemas();
        dstd::String lines;
        for (const dstd::StringView id : {R"("007")",
                                          "7",
                                          R"("7")",
                                          R"("-07")",
                                          "-7",
                                          R"("-0")",
                                          "0",
                                          R"("000")",
                                          R"("77")",
                                          R"("7x")",
                                          R"("7\n")",
                                          "1",
                                          R"("1")",
                                          R"("9007199254740993")",
                                          "9007199254740993",
                                          R"("09007199254740992")",
                                          "9223372036854775808",
                                          R"("9223372036854775808")",
                                          R"("-9223372036854775808")",
                                          "9223372036854775807"})
            dstd::fmt_append<R"({"op":"read","who":{},"at":1000,"len":5})"
                             "\n">(lines, id);
        auto s = serve("viz_schema_spelled_ids", lines);
        for (const auto& [id, want] :
             {dstd::Pair<dstd::StringView, double>{"7", 3},
              {"007", 3},
              {"7.0", 3},
              {"-7", 2},
              {"-07", 2},
              {"0", 3},
              {"-0", 3},
              {"77", 1},
              {"1", 2},
              {"1.00000000000000001", 0},
              {"0.5", 0},
              {"9007199254740993", 2},
              {"9007199254740992", 1},
              {"9223372036854775808", 1},
              {"9223372036854775807", 1},
              {"-9223372036854775808", 1}}) {
            CAPTURE(id);
            CHECK(
                density_totals(
                    get(*s, dstd::fmt<"/api/viz/density?begin=0&end=2000"
                                      "&width=100&ts_normalize=0&pid={}">(id)))
                    .count == want);
        }
    }

    TEST_CASE("an entity of any whole number is its own process") {
        register_schemas();
        dstd::String lines;
        const dstd::StringView ids[] = {"-1", "-9223372036854775808",
                                        "9223372036854775808",
                                        "18446744073709551615", "7"};
        for (const auto id : ids)
            dstd::fmt_append<R"({"op":"read","who":{},"at":1000,"len":5})"
                             "\n">(lines, id);
        auto s = serve("viz_schema_ids", lines);
        for (const auto id : ids) {
            CAPTURE(id);
            CHECK(
                density_totals(
                    get(*s, dstd::fmt<"/api/viz/density?begin=0&end=2000"
                                      "&width=100&ts_normalize=0&pid={}">(id)))
                    .count == 1);
        }
        const dstd::String body = get(*s,
                                      "/api/viz/density?begin=0&end=2000"
                                      "&width=10&ts_normalize=0");
        for (const auto id : ids)
            CHECK(body.find(dstd::fmt<"\"pid\":{},">(id)) !=
                  dstd::String::npos);
    }
}
