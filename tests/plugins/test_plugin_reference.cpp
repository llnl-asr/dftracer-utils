// SPDX-License-Identifier: MIT
// Loads reference_plugin.c - a real MODULE .so that touches every dftu.svc.*
// service from C - through the real Plugins/View pipeline (dlopen, a real
// scan, a real fold), and reads back its self-report. One worker: the
// service checks race-free writes into the plugin's own status table.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/fmt.h>
#include <dftracer/utils/plugins/host/config.h>
#include <dftracer/utils/plugins/host/plugins.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <plugins/test_plugin_common.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cstdint>
#include <cstring>

using namespace dftracer::utils;

using View = dftracer::utils::trace::views::View;
using ViewFile = dftracer::utils::trace::views::ViewFile;

namespace {

constexpr int EVENTS = 16;

ViewFile make_trace(dftu_utils_test::TestEnvironment& env) {
    return test_plugin_common::indexed_events(env, "reference_trace", EVENTS);
}

// One worker: the plugin's checks write into a process-global status table
// that is not synchronized, since every worker would compute the same
// deterministic value for a given check.
plugins::host::PluginRun run_single(const plugins::host::Plugins& set,
                                    const View& view) {
    plugins::host::PluginRun out;
    Runtime rt(1);
    auto task = coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
        auto run = co_await set.run(view);
        REQUIRE(run.has_value());
        out = std::move(*run);
        co_return;
    });
    dftu_utils_test::ok(rt.submit(std::move(task), "reference-plugin").wait());
    rt.shutdown();
    return out;
}

std::int32_t reference_ok(plugins::host::PluginRun& run) {
    return test_plugin_common::result_pod<std::int32_t>(run, "reference_ok");
}

// The reference plugin's tier-2 register_state result: dur summed across
// every event by the plugin's own dur_sum_update/dur_sum_merge, finalized on
// the merged master fold.
std::uint64_t reference_dur_sum(plugins::host::PluginRun& run) {
    return test_plugin_common::result_pod<std::uint64_t>(
        run, "reference_plugin.dur_sum");
}

// Independent of the plugin: dur == 10 + i for i in [0, EVENTS), matching
// make_trace.
std::uint64_t expected_dur_sum() {
    std::uint64_t total = 0;
    for (int i = 0; i < EVENTS; ++i)
        total += static_cast<std::uint64_t>(10 + i);
    return total;
}

plugins::host::ConfigTree config_of(dstd::StringView json) {
    auto tree = plugins::host::ConfigTree::from_json_string(json);
    REQUIRE(tree.has_value());
    return std::move(*tree);
}

// The reference plugin loaded with `env` as its work directory; `extra` adds
// config members.
dstd::Result<plugins::host::Plugins> load_reference(
    const dftu_utils_test::TestEnvironment& env, dstd::StringView extra = {}) {
    auto set = plugins::host::Plugins::builder()
                   .add(dstd::Path(REFERENCE_PLUGIN_PATH),
                        config_of(json::fmt<R"({"workdir": "{}"{}})">(
                            env.dir(), dstd::fmt_detail::RawText{extra})))
                   .build();
    INFO((set.has_value() ? dstd::String{}
                          : dstd::String(set.error().message())));
    REQUIRE(set.has_value());
    return set;
}

// The run of `set` over one trace in `env`.
plugins::host::PluginRun run_trace(dftu_utils_test::TestEnvironment& env,
                                   const plugins::host::Plugins& set) {
    return run_single(set, View::from_files({make_trace(env)}));
}

}  // namespace

TEST_CASE("reference_plugin: every service reports OK") {
    dftu_utils_test::TestEnvironment env(0);
    REQUIRE(env.is_valid());

    auto set = load_reference(env);
    plugins::host::PluginRun run = run_trace(env, *set);

    const dstd::String report =
        test_plugin_common::result_text(run, "reference_report");
    INFO(report);
    CHECK(reference_ok(run) == 1);
    CHECK(report.find("FAIL") == dstd::String::npos);
    CHECK(report.find("MISSING") == dstd::String::npos);
    CHECK(reference_dur_sum(run) == expected_dur_sum());
}

TEST_CASE("reference_plugin: a forced-missing service fails loudly") {
    dftu_utils_test::TestEnvironment env(0);
    REQUIRE(env.is_valid());

    auto set = load_reference(env, R"(, "force_missing": "dftu.svc.agg")");
    plugins::host::PluginRun run = run_trace(env, *set);

    const dstd::String report =
        test_plugin_common::result_text(run, "reference_report");
    INFO(report);
    CHECK(reference_ok(run) == 0);
    CHECK(report.find("agg: MISSING") != dstd::String::npos);
    CHECK(report.find("agg_state: MISSING") != dstd::String::npos);
}
