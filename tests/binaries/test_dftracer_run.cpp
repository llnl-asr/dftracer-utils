// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <binaries/tool_fixture.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>
#include <zlib.h>

#include <cstdlib>
#include <regex>
#include <string>

using namespace dftracer::utils;
using dftu_utils_test::first_capture;

namespace {

// Run the binary and capture its stderr, where host->log and the run summary
// land.
dftu_utils_test::ProcessResult run_capture_stderr(
    dstd::CStringView binary, dstd::Vector<dstd::String> args) {
    return dftu_utils_test::run_tool_result(binary, args,
                                            dftu_utils_test::Capture::Stderr);
}

bool read_gzip_text(dstd::CStringView path, dstd::String& out) {
    gzFile gz = gzopen(path.c_str(), "rb");
    if (gz == nullptr) return false;
    char buf[4096];
    int n;
    while ((n = gzread(gz, buf, sizeof(buf))) > 0)
        out.append(buf, static_cast<std::size_t>(n));
    return gzclose(gz) == Z_OK && n == 0;
}

// The run tool with the one plugin found through `var`, over a trace of
// `events` events.
dftu_utils_test::ToolFixture run_with_plugin(dstd::CStringView var,
                                             dstd::StringView name,
                                             int events) {
    return dftu_utils_test::ToolFixture(
        {{"DFTRACER_UTILS_RUN_PATH", "dftracer_run"}, {var, name}}, events);
}

// What the first group of `pattern` captured over `text` adds up to, and how
// many captures there were.
struct CaptureSum {
    long total = 0;
    int count = 0;
};

CaptureSum summed_captures(dstd::StringView text, const std::regex& pattern) {
    CaptureSum out;
    for (std::regex_iterator<dstd::StringView::const_iterator>
             it(text.cbegin(), text.cend(), pattern),
         end;
         it != end; ++it) {
        out.total += dftu_utils_test::to_number<long>(
            dstd::String((*it)[1].first, (*it)[1].second));
        ++out.count;
    }
    return out;
}

// The stderr of the case's tool run over its trace with its plugins, the run
// having to succeed. `extra` goes last.
dstd::String run_ok(dftu_utils_test::ToolFixture& f,
                    dstd::Vector<dstd::String> extra = {}) {
    dftu_utils_test::ProcessResult r = f.run_with_plugins(std::move(extra));
    CHECK(r.exit_code == 0);
    return r.text;
}

// run_ok of a producer/consumer pair, which must also report `wired`, the
// consumer's line saying its port was filled.
dstd::String run_wired(dftu_utils_test::ToolFixture& f,
                       dstd::StringView wired) {
    const dstd::String text = run_ok(f);
    CHECK(dftu_utils_test::has(text, wired));
    return text;
}

// A consumer plugin whose producer is not loaded must fail before it scans,
// naming the value it consumes.
void check_consumer_alone_fails(dstd::CStringView plugin_var,
                                dstd::StringView plugin_name,
                                dstd::StringView value_name) {
    dftu_utils_test::ToolFixture f({{"DFTRACER_UTILS_RUN_PATH", "dftracer_run"},
                                    {plugin_var, plugin_name}},
                                   20);
    if (!f.is_ready()) return;

    dftu_utils_test::ProcessResult r = f.run_with_plugins();
    CHECK(r.exit_code != 0);
    CHECK(dftu_utils_test::has(r.text, value_name));
    CHECK(dftu_utils_test::has(r.text, "no loaded plugin provides"));
    MESSAGE("unmet: " << r.text);
}

}  // namespace

TEST_SUITE("DFTracerRun") {
    TEST_CASE("event_counter plugin (C ABI) counts every scanned event") {
        auto f = run_with_plugin("DFTRACER_UTILS_EVENT_COUNTER_PLUGIN_PATH",
                                 "event_counter.so", 50);
        if (!f.is_ready()) return;

        const dstd::String text = run_ok(f);
        CHECK(first_capture(text, "events=([0-9]+)") == 50);
        CHECK(first_capture(text, "with_dur=([0-9]+)") == 50);
        MESSAGE("event_counter: " << text);
    }

    TEST_CASE("a folder and files are scanned, each file once") {
        auto f = run_with_plugin("DFTRACER_UTILS_EVENT_COUNTER_PLUGIN_PATH",
                                 "event_counter.so", 50);
        if (!f.is_ready()) return;

        dftu_utils_test::OneTrace other(7);
        const dstd::String text = run_ok(
            f, {dftu_utils_test::cli_arg(f.trace()), other.trace, other.trace});
        CAPTURE(text);
        CHECK(first_capture(text, "events=([0-9]+)") == 57);
    }

    TEST_CASE("a run stops at a file that an index refuses, in each run") {
        auto f = run_with_plugin("DFTRACER_UTILS_EVENT_COUNTER_PLUGIN_PATH",
                                 "event_counter.so", 0);
        if (!f.is_ready()) return;

        dftu_utils_test::check_stops_at_refused_file(
            f.tool(), {"--plugin", f.at(1)}, "events=([0-9]+)");
    }

    TEST_CASE("duration_histogram plugin (C++ ABI) bins every event") {
        auto f =
            run_with_plugin("DFTRACER_UTILS_DURATION_HISTOGRAM_PLUGIN_PATH",
                            "duration_histogram.so", 40);
        if (!f.is_ready()) return;

        const CaptureSum bins =
            summed_captures(run_ok(f), std::regex("2\\^[0-9]+ us: ([0-9]+)"));
        CHECK(bins.count >= 1);
        // Every generated event carries a duration.
        CHECK(bins.total == 40);
        MESSAGE("duration_histogram: bins=" << bins.count
                                            << " total=" << bins.total);
    }

    TEST_CASE("duration_report plugin writes its report through fileio") {
        auto f = run_with_plugin("DFTRACER_UTILS_DURATION_REPORT_PLUGIN_PATH",
                                 "duration_report.so", 40);
        if (!f.is_ready()) return;

        dstd::Path out_dir = f.env().dir() / "out";
        REQUIRE(dstd::fs::create_directories(out_dir).has_value());
        dstd::Path report = out_dir / "report.jsonl.gz";

        const dstd::String text =
            run_ok(f, {"--parg", "out=" + dstd::String(report.str())});
        const long lines =
            first_capture(text, "duration_report: lines=([0-9]+)");
        CHECK(lines >= 1);

        dstd::String report_text;
        REQUIRE(read_gzip_text(report, report_text));
        const CaptureSum rows = summed_captures(
            report_text,
            std::regex("\\{\"log2_us\":[0-9]+,\"count\":([0-9]+)\\}\\n"));
        CHECK(rows.count == lines);
        CHECK(rows.total == 40);
    }

    TEST_CASE("query_filter plugin (C++ SDK, F builder, no query-lib link)") {
        auto f = run_with_plugin("DFTRACER_UTILS_QUERY_FILTER_PLUGIN_PATH",
                                 "query_filter.so", 50);
        if (!f.is_ready()) return;

        // Generator durations are 100 + i*10 for i in 1..N, so `dur > 300`
        // matches i > 20. With N=50 that is 30 of 50 events: proof the plugin's
        // F("dur") > 300 predicate was rendered, parsed host-side, and applied.
        const dstd::String text = run_ok(f);
        CHECK(first_capture(text, "total=([0-9]+)") == 50);
        CHECK(first_capture(text, "matched=([0-9]+)") == 30);
        MESSAGE("query_filter: " << text);
    }

    TEST_CASE("consumer reads the producer's per-batch value over a port") {
        const int N = 30;
        dftu_utils_test::ToolFixture f(
            {{"DFTRACER_UTILS_RUN_PATH", "dftracer_run"},
             {"DFTRACER_UTILS_PERBATCH_CONSUMER_PLUGIN_PATH",
              "perbatch_consumer.so"},
             {"DFTRACER_UTILS_PERBATCH_PRODUCER_PLUGIN_PATH",
              "perbatch_producer.so"}},
            N);
        if (!f.is_ready()) return;

        // Consumer first on the command line: the fold order comes from the
        // declared provides/consumes, so the producer still runs first.
        const dstd::String text = run_wired(f, "perbatch_consumer: WIRED");
        // Every generated event carries a duration, so the producer's summed
        // per-batch counts equal the event total; a value only the producer's
        // publishes could have supplied.
        CHECK(first_capture(text, "total=([0-9]+)") == N);
        MESSAGE("perbatch wired: " << text);
    }

    TEST_CASE("consumer alone fails before scanning (no producer)") {
        check_consumer_alone_fails(
            "DFTRACER_UTILS_PERBATCH_CONSUMER_PLUGIN_PATH",
            "perbatch_consumer.so", "com.example.perbatch_dur");
    }

    TEST_CASE("consumer reads producer's cross-worker-merged accumulator") {
        const int N = 60;
        dftu_utils_test::ToolFixture f(
            {{"DFTRACER_UTILS_RUN_PATH", "dftracer_run"},
             {"DFTRACER_UTILS_DUR_STATS_CONSUMER_PLUGIN_PATH",
              "dur_stats_consumer.so"},
             {"DFTRACER_UTILS_DUR_STATS_PRODUCER_PLUGIN_PATH",
              "dur_stats_producer.so"}},
            N);
        if (!f.is_ready()) return;

        // Consumer first on the command line: agg_result still finds the
        // producer's merged accumulator because the fold order is derived.
        const dstd::String text = run_wired(f, "dur_stats_consumer: WIRED");
        // The merged count equals the whole-scan event count only if every
        // worker slice's accumulator was folded into one; a per-slice count
        // could not reach it. The max is the largest duration, so it is
        // positive.
        CHECK(first_capture(text, "count=([0-9]+)") == N);
        std::match_results<dstd::String::const_iterator> m;
        REQUIRE(std::regex_search(text, m, std::regex("max=([0-9.]+)")));
        CHECK(dftu_utils_test::to_number<double>(
                  dstd::String(m[1].first, m[1].second)) > 0.0);
        MESSAGE("dur_stats wired: " << text);
    }

    TEST_CASE("dur_stats consumer alone fails before scanning") {
        check_consumer_alone_fails(
            "DFTRACER_UTILS_DUR_STATS_CONSUMER_PLUGIN_PATH",
            "dur_stats_consumer.so", "com.example.dur_stats");
    }

    TEST_CASE("--describe prints provides/consumes without a trace") {
        dftu_utils_test::ToolFixture f(
            {{"DFTRACER_UTILS_RUN_PATH", "dftracer_run"},
             {"DFTRACER_UTILS_DUR_STATS_PRODUCER_PLUGIN_PATH",
              "dur_stats_producer.so"},
             {"DFTRACER_UTILS_DUR_STATS_CONSUMER_PLUGIN_PATH",
              "dur_stats_consumer.so"}},
            0);
        if (!f.is_ready()) return;

        // No input path at all: --describe must not require a trace, an
        // index, or a directory argument.
        dftu_utils_test::ProcessResult r = f.describe();
        CHECK(r.exit_code == 0);
        dftu_utils_test::check_all(
            r.text, {"plugin: " + f.at(1), "plugin: " + f.at(2),
                     "provides: com.example.dur_stats",
                     "consumes: com.example.dur_stats",
                     // Neither dur_stats plugin registers an op, so the line
                     // is present and reads none rather than being omitted.
                     "ops: (none)",
                     // Neither declares its config keys, so describe says so
                     // rather than implying an empty but declared set.
                     "config: (undeclared)"});
        MESSAGE("describe: " << r.text);
    }

    TEST_CASE("--describe lists an example plugin's udfs and fold state") {
        dftu_utils_test::ToolFixture f(
            {{"DFTRACER_UTILS_RUN_PATH", "dftracer_run"},
             {"DFTRACER_UTILS_DURATION_UDFS_PLUGIN_PATH", "duration_udfs.so"}},
            0);
        if (!f.is_ready()) return;

        const auto r = f.describe();
        CHECK(r.exit_code == 0);
        dftu_utils_test::check_all(r.text,
                                   {"udfs: ", "to_ms",
                                    // The kind lines exist for every kind, even
                                    // the ones this plugin registers none of,
                                    // so a reader sees the whole list.
                                    "sinks: (none)", "providers: (none)"});
        MESSAGE("describe: " << r.text);
    }

    TEST_CASE("--describe on a plugin that fails to load reports the error") {
        dftu_utils_test::ToolFixture f(
            {{"DFTRACER_UTILS_RUN_PATH", "dftracer_run"}}, 0);
        if (!f.is_ready()) return;

        dftu_utils_test::ProcessResult r = run_capture_stderr(
            f.tool(), {"--describe", "--plugin", "/no/such/plugin.so"});
        CHECK(r.exit_code != 0);
        CHECK(!r.text.empty());
    }

    TEST_CASE("missing plugin path fails cleanly") {
        dftu_utils_test::ToolFixture f(
            {{"DFTRACER_UTILS_RUN_PATH", "dftracer_run"}}, 10);
        if (!f.is_ready()) return;

        dftu_utils_test::ProcessResult r =
            f.run_with_plugins({"--plugin", "/no/such/plugin.so"});
        CHECK(r.exit_code != 0);
    }
}
