// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/runtime/fs/fs_probes.h>
#include <dftracer/utils/runtime/fs/inputs.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/resolver.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_executor.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <sys/stat.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/trace_index_helpers.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdio>
#include <exception>
#include <iterator>
#include <utility>

using namespace dftracer::utils;
using trace_index_helpers::write_small_trace;

namespace {

constexpr int SCAN_FILES = 200;
constexpr int NESTED_FILES = 10;
constexpr std::size_t WORKERS = 8;
constexpr int VIEW_FILES = 12;
constexpr std::size_t VIEW_WORKERS = 4;
constexpr int SMALL_EVENTS = 40;

void write_sized_file(dstd::PathView path, std::size_t bytes) {
    dstd::fs::write_file(path, dstd::String(bytes, 'x')).discard();
}

runtime::fs::FindOptions input_options(bool with_stat) {
    runtime::fs::FindOptions options;
    options.patterns =
        runtime::fs::names_of(common::constants::indexer::INPUT_FILE_PATTERNS);
    options.with_stat = with_stat;
    return options;
}

dstd::Vector<runtime::fs::FoundFile> scan_dir(dstd::PathView dir) {
    dstd::Vector<runtime::fs::FoundFile> entries;
    Runtime rt(4);
    auto task =
        coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
            runtime::fs::FindOptions options = input_options(true);
            auto found =
                co_await runtime::fs::find_all(scope, dir, std::move(options));
            REQUIRE(found.has_value());
            entries = std::move(*found);
        });
    dftu_utils_test::ok(rt.submit(std::move(task), "scan-dir").wait());
    rt.shutdown();
    return entries;
}

// The scan as the CLIs run it, from a coroutine that get() drives on the main
// thread.
coro::CoroTask<dstd::Vector<runtime::fs::FoundFile>> cli_scan_task(
    dstd::Path dir) {
    auto found = runtime::fs::expand_inputs_on_pool(
        WORKERS, 2, dstd::Span<const dstd::Path>(&dir, 1), {.with_stat = true});
    REQUIRE(found.has_value());
    co_return std::move(found->files);
}

dstd::Vector<runtime::fs::FoundFile> cli_scan(dstd::PathView dir) {
    return dftu_utils_test::ok(cli_scan_task(dstd::Path(dir)).get());
}

dstd::Vector<dstd::Path> write_view_traces(dstd::PathView dir, int count) {
    dstd::Vector<dstd::Path> files;
    for (int i = 0; i < count; ++i) files.push_back(write_small_trace(dir, i));
    return files;
}

dstd::Path write_corrupt_trace(dstd::PathView dir, int n) {
    const dstd::Path path = dir / dstd::fmt<"t{:04}.pfw.gz">(n);
    dstd::fs::write_file(path, dstd::String(4096, 'x')).discard();
    return path;
}

dstd::Path view_index_root(dstd::PathView file, dstd::PathView index_dir) {
    return trace::internal::determine_index_path(file, index_dir);
}

dstd::Vector<trace::views::ViewFile> files_to_view(
    dstd::Span<const dstd::Path> files, dstd::PathView index_dir) {
    dstd::Vector<trace::views::ViewFile> view_files;
    for (const auto& f : files) {
        trace::views::ViewFile vf;
        vf.file_path = f;
        vf.index_path = view_index_root(f, index_dir);
        view_files.push_back(std::move(vf));
    }
    return view_files;
}

// Whether the first pass over `files` counts their events by name. It alone
// runs here: after it fails, a query can index files on another path.
bool is_counted_by_first_pass(dstd::Span<const dstd::Path> files,
                              dstd::PathView index_dir) {
    trace::views::detail::ViewPlan plan;
    plan.files = files_to_view(files, index_dir);
    plan.group_by = {trace::views::GroupKey::name()};
    plan.agg = {{trace::views::AggOp::Count, "", "n"}};
    REQUIRE(trace::views::detail::collect_bootstrap_eligible(plan));
    trace::views::detail::ensure_schema(plan);
    dataframe::AggStatePtr state;
    const auto served = default_runtime().block_on(coro::named(
        "serial-stages-first-pass",
        trace::views::detail::try_serve_aggregate_no_scan(plan, state)));
    return served.has_value() && *served;
}

// The events of `files` by name, over an index in `index_dir`.
dstd::Result<dataframe::DataFrame> count_by_name(
    dstd::Span<const dstd::Path> files, dstd::PathView index_dir) {
    const auto view =
        trace::views::View::from_files(files_to_view(files, index_dir))
            .group_by({trace::views::GroupKey::name()})
            .agg({{trace::views::AggOp::Count, "", "n"}});
    return default_runtime().block_on(
        coro::named("serial-stages-view", view.collect()));
}

// The paths the resolver lists for `input`, in its order.
dstd::Vector<dstd::Path> resolved_files(
    const trace::index::build::ResolverInput& input) {
    const trace::index::build::Resolver resolver;
    auto result = dftu_utils_test::ok(default_runtime().block_on(
        coro::named("serial-stages-resolve", resolver(input))));
    REQUIRE(result.all_file_sizes.size() == result.all_files.size());
    REQUIRE(result.all_file_mtimes.size() == result.all_files.size());
    for (std::size_t i = 0; i < result.all_files.size(); ++i)
        CHECK(result.all_file_sizes[i] ==
              dstd::fs::file_size(result.all_files[i]).value());
    return std::move(result.all_files);
}

// Written once and shared by the cases that read it.
struct ViewRun {
    ViewRun() : env(10) {
        files = write_view_traces(env.dir(), VIEW_FILES);
        configure_default_runtime({.threads = VIEW_WORKERS, .eager = true});
    }

    dftu_utils_test::TestEnvironment env;
    dstd::Vector<dstd::Path> files;
};

ViewRun& view_run() {
    static ViewRun run;
    return run;
}

}  // namespace

TEST_SUITE("SerialStages") {
    TEST_CASE("a directory scan stats its files in parallel batches") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path dir = env.dir() / "scan";
        REQUIRE(dstd::fs::create_directories(dir / "sub").has_value());
        for (int i = 0; i < SCAN_FILES; ++i)
            write_sized_file(
                dir / (dstd::String("f") + dstd::to_string(i) + ".pfw.gz"),
                static_cast<std::size_t>(i) * 7 + 1);
        for (int i = 0; i < NESTED_FILES; ++i)
            write_sized_file(
                dir / "sub" /
                    (dstd::String("n") + dstd::to_string(i) + ".pfw.gz"),
                static_cast<std::size_t>(i) + 100);
        write_sized_file(dir / "skip.txt", 5);

        dstd::Vector<dstd::String> expected;
        for (const auto& e : dftu_utils_test::list_dir(dir))
            if ((e.kind == dstd::fs::FileKind::File) &&
                e.path.view().extension() == ".gz")
                expected.push_back(dstd::String(e.path.str()));
        for (const auto& e : dftu_utils_test::list_dir(dir / "sub"))
            expected.push_back(dstd::String(e.path.str()));
        std::sort(expected.begin(), expected.end());

        const auto before = runtime::fs::stat_batch_count();
        const auto entries = scan_dir(dir.str());
        const auto batches = runtime::fs::stat_batch_count() - before;

        REQUIRE(entries.size() == expected.size());
        CHECK(entries.size() == SCAN_FILES + NESTED_FILES);
        for (std::size_t i = 0; i < entries.size(); ++i) {
            CHECK(entries[i].path.str() == expected[i]);
            CHECK(entries[i].size ==
                  dstd::fs::file_size(entries[i].path.c_str()).value());
            CHECK(entries[i].mtime_ns > 0);
        }
        CHECK(batches > 2);
    }

    TEST_CASE("a CLI scan stats its files on the pool, not the main thread") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path dir = env.dir() / "cli_scan";
        REQUIRE(dstd::fs::create_directories(dir / "a").has_value());
        REQUIRE(dstd::fs::create_directories(dir / "b").has_value());
        for (int i = 0; i < SCAN_FILES; ++i)
            write_sized_file(
                dir / (i % 2 ? "a" : "b") / dstd::fmt<"f{}.pfw.gz">(i),
                static_cast<std::size_t>(i) + 1);

        runtime::fs::reset_stat_threads();
        // A CLI drives its run coroutine with get() on the main thread, with
        // no executor running there but the main run loop.
        const auto entries = cli_scan(dir.str());

        CHECK(entries.size() == SCAN_FILES);
        CHECK(runtime::fs::stat_thread_count() >= 1);
        CHECK_FALSE(runtime::fs::has_run_stat_batch());
    }

    TEST_CASE("the resolver reads all of its inputs, each named one once") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path dir = env.dir() / "resolve";
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        const dstd::Path inside = write_small_trace(dir, 0);
        const dstd::Path beside = write_small_trace(env.dir(), 1);
        const dstd::Path listed = write_small_trace(env.dir(), 2);
        const dstd::Path scanned = write_small_trace(env.dir(), 3);

        trace::index::build::ResolverInput input;
        input.index_dir = env.dir() / "resolve_index";
        input.inputs = {beside, dir, inside, beside};
        CHECK(resolved_files(input) ==
              dstd::Vector<dstd::Path>{beside, inside});

        input.files = {listed, listed};
        input.entries = scan_dir(env.dir());
        std::erase_if(input.entries, [&](const runtime::fs::FoundFile& file) {
            return file.path != scanned;
        });
        REQUIRE(input.entries.size() == 1);
        CHECK(resolved_files(input) == dstd::Vector<dstd::Path>{scanned, beside,
                                                                inside, listed,
                                                                listed});
    }

    TEST_CASE("a bootstrap that fails midway marks only complete files") {
        const auto& run = view_run();
        auto files = run.files;
        files.push_back(write_corrupt_trace(run.env.dir(), VIEW_FILES));
        const auto index_dir = run.env.dir() / "failed";
        configure_default_runtime({.threads = 2, .eager = true});
        REQUIRE_FALSE(is_counted_by_first_pass(files, index_dir));

        const auto root = view_index_root(files.front(), index_dir);
        const auto snapshot = dftu_utils_test::index_snapshot(root);
        std::size_t marked = 0;
        for (const auto& f : files) {
            const auto file = dftu_utils_test::find_indexed_file(snapshot, f);
            if (!file) continue;
            ++marked;
            INFO("file " << f.str());
            CHECK(dftracer::utils::trace::index::extension_current(
                snapshot, *file, trace::index::store::IndexExtension::Members));
            const auto meta = dftu_utils_test::index_take(
                dftracer::utils::trace::index::file_metadata(snapshot, *file));
            REQUIRE(meta.has_value());
            CHECK(meta->line_count > 0);
            CHECK_FALSE(
                dftu_utils_test::index_take(
                    dftracer::utils::trace::index::members(snapshot, *file))
                    .empty());
            CHECK(dftu_utils_test::pruning_tier_current(snapshot, *file));
            CHECK(dftracer::utils::trace::index::extension_state(
                      snapshot, *file,
                      trace::index::store::IndexExtension::Profile)
                      .has_value());
        }
        MESSAGE("marked " << marked << " of " << files.size());
        REQUIRE(marked > 0);
        CHECK(marked < files.size());
        CHECK_FALSE(dftu_utils_test::find_indexed_file(snapshot, files.back())
                        .has_value());

        const dstd::String error = dstd::fmt<
            "failed to index {}: Indexer: {} is not gzip; an index "
            "reads gzip traces only. Gzip it first">(files.back(),
                                                     files.back());
        for (const auto& dir : {index_dir, run.env.dir() / "fresh"}) {
            const auto stopped = count_by_name(files, dir);
            REQUIRE_FALSE(stopped.has_value());
            CHECK(stopped.error().message() == error);
        }
        const auto counted =
            dftu_utils_test::ok(count_by_name(run.files, index_dir));
        REQUIRE(counted.num_rows() == 1);
        CHECK(counted.columns[counted.column_index("n")]
                  .values<std::int64_t>()[0] == VIEW_FILES * SMALL_EVENTS);
    }
}
