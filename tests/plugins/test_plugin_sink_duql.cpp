// SPDX-License-Identifier: MIT
// A duql pipeline that ends in `sink`: the executor binds the plugin sink,
// writes every row the plan streams, and returns the totals as a one-row frame
// with the columns `rows` and `batches`.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/host/plugins.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <dlfcn.h>
#include <doctest/doctest.h>
#include <plugins/duql_trace.h>
#include <plugins/plugin_load.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

#ifndef TOY_SINK_PLUGIN_PATH
#error "TOY_SINK_PLUGIN_PATH must be defined by CMake"
#endif

namespace {

using plugin_test::try_load;

// A trace file of `rows` events, indexed, ready for a View.
ViewFile file_of(dftu_utils_test::TestEnvironment& env, int rows) {
    return plugin_test::op_trace((env.dir() / "f").str(), 0, rows, 3);
}

// The counters the toy sink plugin exports, read from the loaded library.
const std::int64_t* toy_stats(void* handle, std::int64_t* values) {
    using Getter = void (*)(std::int64_t*);
    auto getter = reinterpret_cast<Getter>(dlsym(handle, "toy_sink_stats"));
    if (getter == nullptr) return nullptr;
    getter(values);
    return values;
}

// The library the run loads, already resident.
void* toy_handle() {
    return ::dlopen(TOY_SINK_PLUGIN_PATH, RTLD_LAZY | RTLD_NOLOAD);
}

// The first Int64 value of column `name`.
std::int64_t cell(const dataframe::DataFrame& df, dstd::StringView name) {
    const dataframe::Series* s = nullptr;
    for (std::size_t i = 0; i < df.names.size(); ++i)
        if (dstd::StringView(df.names[i]) == name) s = &df.columns[i];
    if (s == nullptr || s->length() < 1) return -1;
    return s->data<std::int64_t>()[0];
}

// `rows` toy events as a View over a fresh environment.
struct Scan {
    dftu_utils_test::TestEnvironment env{0};
    View view;

    explicit Scan(int rows) : view(make_view(env, rows)) {}

    static View make_view(dftu_utils_test::TestEnvironment& env, int rows) {
        REQUIRE(env.is_valid());
        return View::from_files({file_of(env, rows)});
    }
};

// The message a pipeline that must fail collects with.
dstd::String failure_of(const View& q) {
    auto got = default_runtime().submit(q.collect()).get();
    REQUIRE_FALSE(got.has_value());
    return dstd::String(got.error().c_str());
}

bool says(dstd::StringView message, dstd::StringView text) {
    return message.find(text) != dstd::StringView::npos;
}

}  // namespace

TEST_CASE(
    "a duql pipeline that ends in sink writes the rows and returns the "
    "totals") {
    dstd::Optional<plugins::host::Plugins> plugins =
        try_load(TOY_SINK_PLUGIN_PATH);
    if (!plugins) return;

    const Scan scan(12);

    const View q =
        scan.view.duql(R"(where dur > 0 | sink "toy_sink.out" path "e2e.csv")");
    auto got = default_runtime().submit(q.collect()).get();
    REQUIRE(got.has_value());
    const dataframe::DataFrame& totals = *got;
    REQUIRE(totals.num_rows() == 1);
    CHECK(cell(totals, "rows") == 12);
    CHECK(cell(totals, "batches") >= 1);
    void* handle = toy_handle();
    REQUIRE(handle != nullptr);
    std::int64_t values[8] = {0};
    CHECK(toy_stats(handle, values) != nullptr);
    CHECK(values[2] >= 1);  // the writer took at least one frame
}

TEST_CASE("a duql pipeline that ends in sink counts each run on its own") {
    dstd::Optional<plugins::host::Plugins> plugins =
        try_load(TOY_SINK_PLUGIN_PATH);
    if (!plugins) return;

    const Scan scan(6);
    const View q = scan.view.duql(
        R"(where dur > 0 | sink "toy_sink.out" path "again.csv")");

    void* handle = toy_handle();
    REQUIRE(handle != nullptr);
    std::int64_t before[8] = {0};
    const std::int64_t* stats = toy_stats(handle, before);
    REQUIRE(stats != nullptr);
    const std::int64_t writers_before = stats[0];
    for (int run = 0; run < 2; ++run) {
        auto got = default_runtime().submit(q.collect()).get();
        REQUIRE(got.has_value());
        // The second run writes again and reports its own 6 rows, not 12.
        CHECK(cell(*got, "rows") == 6);
        CHECK(cell(*got, "batches") >= 1);
    }
    std::int64_t after[8] = {0};
    const std::int64_t* later = toy_stats(handle, after);
    REQUIRE(later != nullptr);
    CHECK(later[0] - writers_before == 2);  // one bind per run
}

TEST_CASE("duql refuses a stage after sink") {
    dstd::Optional<plugins::host::Plugins> plugins =
        try_load(TOY_SINK_PLUGIN_PATH);
    if (!plugins) return;

    const Scan scan(4);

    const View q =
        scan.view.duql(R"(where dur > 0 | sink "toy_sink.out" | take 1)");
    CHECK(says(failure_of(q), "sink"));
}

TEST_CASE("a duql sink no plugin registered fails with the registered list") {
    dstd::Optional<plugins::host::Plugins> plugins =
        try_load(TOY_SINK_PLUGIN_PATH);
    if (!plugins) return;

    const Scan scan(4);

    const View q =
        scan.view.duql(R"(where dur > 0 | sink "nope.out" path "x.csv")");
    const dstd::String message = failure_of(q);
    CHECK(says(message, "no sink named 'nope.out'"));
    CHECK(says(message, "toy_sink.out"));
}
