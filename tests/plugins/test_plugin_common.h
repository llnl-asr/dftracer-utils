// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGIN_COMMON_H
#define DFTRACER_UTILS_TESTS_PLUGIN_COMMON_H
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/host/plugins.h>
#include <dftracer/utils/plugins/host/plugins_internal.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <plugins/test_abi_ctx.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>

#include <cstring>
#include <variant>

namespace test_plugin_common {

// Builds the index of an already-written gzip trace and returns its ViewFile,
// reading no event of the trace.
inline dftracer::utils::trace::views::ViewFile build_index(
    dftracer::utils::dstd::PathView gz) {
    using ViewFile = dftracer::utils::trace::views::ViewFile;

    dftu_utils_test::ok(
        dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                {dftracer::utils::dstd::String(gz.str())}))
            .build());
    return ViewFile{dftracer::utils::dstd::Path(gz),
                    dftracer::utils::trace::internal::determine_index_path(gz)};
}

// Indexes an already-written gzip trace, discarding the export output; the
// caller only needs the resulting ViewFile.
inline dftracer::utils::trace::views::ViewFile index_trace(
    dftracer::utils::dstd::PathView gz) {
    using View = dftracer::utils::trace::views::View;
    using ViewFile = dftracer::utils::trace::views::ViewFile;
    using ExportSink = dftracer::utils::trace::views::ExportSink;

    const dftracer::utils::dstd::Path idx =
        dftracer::utils::trace::internal::determine_index_path(gz);
    struct Sink : ExportSink {
        void write(dftracer::utils::dstd::StringView) override {}
    } sink;
    dftu_utils_test::ok(View::from_file(dftracer::utils::dstd::Path(gz), idx)
                            .sink_json(sink)
                            .get());
    return ViewFile{dftracer::utils::dstd::Path(gz), idx};
}

// Runs a built plugin set over `view` to completion and returns the result.
// `tag` is the runtime submit tag, surfaced in runtime logs.
inline dftracer::utils::plugins::host::PluginRun run_set(
    const dftracer::utils::plugins::host::Plugins& set,
    const dftracer::utils::trace::views::View& view,
    dftracer::utils::dstd::StringView tag = "plugin-run",
    std::size_t threads = 2) {
    dftracer::utils::plugins::host::PluginRun out;
    dftracer::utils::Runtime rt(threads);
    auto task = dftracer::utils::coro::with_scope(
        [&](dftracer::utils::coro::Scope&)
            -> dftracer::utils::coro::CoroTask<void> {
            auto run = co_await set.run(view);
            REQUIRE(run.has_value());
            out = std::move(*run);
            co_return;
        });
    dftu_utils_test::ok(rt.submit(std::move(task), tag).wait());
    rt.shutdown();
    return out;
}

// A gzip trace of `n` events under the new directory `env`/`tag`: ts 1000 +
// 100 i, dur 10 + i, tid 1 and pid i % pids + 1. Each trace gets its own
// directory, since the index root is keyed off the parent directory.
inline dftracer::utils::dstd::String write_events_trace(
    dftu_utils_test::TestEnvironment& env,
    dftracer::utils::dstd::CStringView tag, int n,
    dftracer::utils::dstd::StringView name = "read",
    dftracer::utils::dstd::StringView cat = "POSIX", int pids = 1) {
    const dftracer::utils::dstd::Path dir = env.dir() / tag.c_str();
    REQUIRE(dftracer::utils::dstd::fs::create_directories(dir).has_value());
    const dftracer::utils::dstd::Path pfw = dir / "trace.pfw";
    dftracer::utils::dstd::String ofs;
    for (int i = 0; i < n; ++i)
        dftracer::utils::dstd::fmt_append<
            "{\"ph\":1,\"name\":\"{}\",\"cat\":\"{}\",\"pid\":{},"
            "\"tid\":1,\"ts\":{},\"dur\":{}{}\n">(
            ofs, name, cat, (i % pids + 1), (1000 + i * 100), (10 + i),
            R"(,"args":{}})");
    dftracer::utils::dstd::fs::write_file(pfw, ofs).discard();
    const dftracer::utils::dstd::String gz =
        dftracer::utils::dstd::String(pfw.str()) + ".gz";
    dftu_utils_test::compress_file_to_gzip(pfw.str(), gz);
    dftracer::utils::dstd::fs::remove(pfw).discard();
    return gz;
}

// Collects `plan` to completion on a private runtime.
inline void collect_on_runtime(dftracer::utils::dataframe::LazyFrame& plan,
                               dftracer::utils::dstd::StringView tag) {
    dftu_utils_test::run_coro(
        [&](dftracer::utils::coro::Scope&)
            -> dftracer::utils::coro::CoroTask<void> {
            dftu_utils_test::ok(co_await plan.collect());
            co_return;
        },
        tag);
}

// Runs the injected `plugins` over `files`, failing the test case on an error.
inline void run_injected(
    dftracer::utils::dstd::Vector<dftu_plugin*> plugins,
    dftracer::utils::dstd::Vector<dftracer::utils::trace::views::ViewFile>
        files,
    dftracer::utils::dstd::StringView tag) {
    auto set = dftracer::utils::plugins::host::build_injected_plugins(
        std::move(plugins));
    REQUIRE(set.has_value());
    run_set(*set,
            dftracer::utils::trace::views::View::from_files(std::move(files)),
            tag, 4);
}

// Requires the built `set`, then runs it over the one trace `make` writes into
// a new environment.
template <class MakeTrace>
dftracer::utils::plugins::host::PluginRun require_run(
    dftracer::utils::dstd::Result<dftracer::utils::plugins::host::Plugins>& set,
    MakeTrace make, dftracer::utils::dstd::StringView tag) {
    INFO((set.has_value()
              ? dftracer::utils::dstd::String{}
              : dftracer::utils::dstd::String(set.error().message())));
    REQUIRE(set.has_value());
    dftu_utils_test::TestEnvironment env(0);
    REQUIRE(env.is_valid());
    const auto view =
        dftracer::utils::trace::views::View::from_files({make(env)});
    return run_set(*set, view, tag);
}

// An indexed trace of `n` read events under `env`/`tag`.
inline dftracer::utils::trace::views::ViewFile indexed_events(
    dftu_utils_test::TestEnvironment& env,
    dftracer::utils::dstd::CStringView tag, int n) {
    return index_trace(write_events_trace(env, tag, n));
}

// The bytes of the named result read as a T, failing the test case when there
// is no such result of that size.
template <class T>
T result_pod(dftracer::utils::plugins::host::PluginRun& run,
             dftracer::utils::dstd::StringView name) {
    INFO("result " << dftracer::utils::dstd::String(name).c_str());
    auto it = run.results.results().find(name);
    REQUIRE(it != run.results.results().end());
    const auto& bytes =
        std::get<dftracer::utils::dstd::Vector<std::byte>>(it->second);
    REQUIRE(bytes.size() == sizeof(T));
    T value{};
    std::memcpy(&value, bytes.data(), sizeof(value));
    return value;
}

// Indexes `gz_files` whole, statistics included, as a View on them would
// rebuild a stale index.
inline dftracer::utils::dstd::Vector<dftracer::utils::trace::views::ViewFile>
build_indexes(
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path> gz_files) {
    dftracer::utils::trace::index::build::ResolveAndBuildInput in;
    for (const auto& gz : gz_files) in.files.emplace_back(gz);
    in.require_checkpoints = true;
    dftracer::utils::Runtime rt(2);
    auto task = dftracer::utils::coro::with_scope(
        [&](dftracer::utils::coro::Scope&)
            -> dftracer::utils::coro::CoroTask<void> {
            dftu_utils_test::ok(co_await dftracer::utils::trace::index::build::
                                    resolve_and_build_index(std::move(in)));
            co_return;
        });
    dftu_utils_test::ok(rt.submit(std::move(task), "plugin-test-index").wait());
    rt.shutdown();
    dftracer::utils::dstd::Vector<dftracer::utils::trace::views::ViewFile>
        files;
    for (const auto& gz : gz_files) {
        files.push_back(dftracer::utils::trace::views::ViewFile{
            gz, dftracer::utils::trace::internal::determine_index_path(gz)});
    }
    return files;
}

// Text bytes of a named result, or "(missing)" if `name` is not present.
inline dftracer::utils::dstd::String result_text(
    dftracer::utils::plugins::host::PluginRun& run,
    dftracer::utils::dstd::StringView name) {
    auto it = run.results.results().find(name);
    if (it == run.results.results().end()) return "(missing)";
    const auto& bytes =
        std::get<dftracer::utils::dstd::Vector<std::byte>>(it->second);
    return dftracer::utils::dstd::String(
        reinterpret_cast<const char*>(bytes.data()), bytes.size());
}

}  // namespace test_plugin_common

#endif  // DFTRACER_UTILS_TESTS_PLUGIN_COMMON_H
