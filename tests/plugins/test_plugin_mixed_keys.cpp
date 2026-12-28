// SPDX-License-Identifier: MIT
// A plugin's aggregate by an arg that changes type inside the trace: at any
// memory budget it gives one row a key, or an error that names the column.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/plugins/abi.h>
#include <doctest/doctest.h>
#include <plugins/slice_callbacks.h>
#include <plugins/test_plugin_common.h>

#include <cstdint>
#include <variant>

using namespace dftracer::utils;
using dftu_utils_test::ok;

namespace {

constexpr int HALF = 100000;
constexpr const char* COUNTS = "key_count";

dftu_status count_keys(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                       const dftu_plugin_host* host) {
    const auto* agg = static_cast<const dftu_svc_agg*>(
        host->get_service(host->h, DFTU_SVC_AGG));
    const char* const keys[1] = {"args.k"};
    const dftu_agg_col specs[1] = {
        {DFTU_AGG_COUNT, nullptr, "n", 0.0, nullptr}};
    dftu_agg* a = nullptr;
    const dftu_status st =
        agg->agg_new(ctx, host->h, COUNTS, keys, 1, specs, 1, &a);
    if (st < 0) return st;
    return agg->agg_accumulate(ctx, host->h, a, df);
}

// Integers, then `then` on every 50th row and integers between.
trace::views::ViewFile mixed_trace(const dftu_utils_test::TestEnvironment& env,
                                   dstd::StringView then) {
    dstd::String rows;
    for (int i = 0; i < 2 * HALF; ++i) {
        const int k = i % HALF;
        dstd::String text = dstd::to_string(k);
        if (i >= HALF && k % 50 == 0)
            text =
                then == "text" ? dstd::fmt<"\"x{}\"">(k) : dstd::fmt<"{}.5">(k);
        dstd::fmt_append<
            "{\"ph\":1,\"name\":\"r\",\"cat\":\"c\",\"pid\":1,\"tid\":1,"
            "\"ts\":{},\"dur\":1,\"args\":{\"k\":{}}}\n">(rows, i, text);
    }
    return test_plugin_common::index_trace(
        dftu_utils_test::write_gz_trace(env.dir() / "t.pfw.gz", rows));
}

dstd::Result<plugins::host::PluginRun> counted(
    const trace::views::ViewFile& file, std::uint64_t budget) {
    dftu_plugin p = dftracer::utils::plugin_test::make_bare_plugin();
    p.on_batch = count_keys;
    auto set = ok(plugins::host::build_injected_plugins({&p}));
    dstd::Vector<trace::views::ViewFile> files;
    files.push_back(file);
    const trace::views::View view =
        trace::views::View::from_files(std::move(files)).memory_budget(budget);
    return default_runtime().block_on(set.run(view));
}

}  // namespace

TEST_CASE("a plugin counts a key that changes type once or reports it") {
    for (const dstd::StringView then : {"float", "text"})
        for (const std::uint64_t budget :
             {std::uint64_t{1} << 34, std::uint64_t{1} << 20}) {
            CAPTURE(then);
            CAPTURE(budget);
            const dftu_utils_test::TestEnvironment env(10);
            auto run = counted(mixed_trace(env, then), budget);
            if (!run) {
                CHECK(budget == std::uint64_t{1} << 20);
                CHECK(dstd::String(run.error().message()).find("'args.k'") !=
                      dstd::String::npos);
                continue;
            }
            const plugins::OwnedDataFrame* counts = nullptr;
            for (const auto& [name, result] : run->results.results())
                if (name == COUNTS)
                    counts = std::get_if<plugins::OwnedDataFrame>(&result);
            REQUIRE(counts != nullptr);
            CHECK(dftu_dataframe_num_rows(counts->get()) == HALF + HALF / 50);
        }
}
