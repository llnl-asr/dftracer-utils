// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/build/resolver.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/views/view_executor.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <fstream>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;

using namespace test_view_common;

namespace {

// One gzip member: the trace is a single chunk.
constexpr int OLD_EVENTS = 2000;
constexpr int NEW_EVENTS = 1500;
// A line is about 80 bytes, so these events fill about 7 members.
constexpr std::size_t MEMBER_BYTES = 64 * 1024;
constexpr int MEMBER_EVENTS = 6000;

void write_events(dstd::PathView gz, dstd::StringView cat, int n,
                  std::size_t member_bytes, dstd::StringView odd_cat = {}) {
    const dstd::Path plain = dftu_utils_test::with_suffix(gz, ".plain");
    {
        dftu_utils_test::FileOut ofs(plain);
        ofs << "[\n";
        for (int i = 0; i < n; ++i) {
            const dstd::StringView c =
                (!odd_cat.empty() && i >= n - 3) ? odd_cat : cat;
            ofs << R"({"id":)" << i << R"(,"name":"read","cat":")" << c
                << R"(","pid":1,"tid":1,"ts":)" << (1000 + i)
                << R"(,"dur":5,"ph":1})" << "\n";
        }
    }
    if (member_bytes)
        REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(
            plain, dstd::Path(gz), member_bytes));
    else
        REQUIRE(dftu_utils_test::compress_file_to_gzip(plain, dstd::Path(gz)));
    dstd::fs::remove(plain).discard();
}

void rewrite_events(dstd::PathView gz, dstd::StringView cat, int n,
                    std::size_t member_bytes = 0) {
    const auto before = dstd::fs::mtime_ns(gz).value();
    write_events(gz, cat, n, member_bytes);
    REQUIRE(dstd::fs::set_mtime_ns(gz, before + 10'000'000'000ULL).has_value());
}

coro::CoroTask<void> build_tier(dstd::Path gz, dstd::Path index_dir = {}) {
    dftracer::utils::trace::index::build::ResolveAndBuildInput in;
    in.files.push_back(gz);
    in.index_dir = std::move(index_dir);
    in.require_checkpoints = true;
    co_await coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
        dftu_utils_test::ok(co_await dftracer::utils::trace::index::build::
                                resolve_and_build_index(std::move(in)));
    });
}

coro::CoroTask<void> build_files(dstd::Vector<dstd::String> files) {
    dftracer::utils::trace::index::build::ResolveAndBuildInput in;
    for (const auto& file : files) in.files.emplace_back(file);
    in.require_checkpoints = true;
    co_await coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
        dftu_utils_test::ok(co_await dftracer::utils::trace::index::build::
                                resolve_and_build_index(std::move(in)));
    });
}

coro::CoroTask<dftracer::utils::trace::index::build::ResolverResult>
resolve_files(dstd::Vector<dstd::String> files) {
    dftracer::utils::trace::index::build::ResolverInput in;
    for (const auto& file : files) in.files.emplace_back(file);
    in.require_checkpoints = true;
    dftracer::utils::trace::index::build::ResolverResult result;
    co_await coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
        dftracer::utils::trace::index::build::Resolver resolver;
        auto op = resolver(scope, in);
        result = dftu_utils_test::ok(co_await op);
    });
    co_return result;
}

std::size_t rows(const View& v, dstd::StringView q) {
    return dftu_utils_test::ok(v.duql(q).collect().get()).num_rows();
}

View dir_view(dstd::PathView dir, dstd::PathView root = "") {
    return run(View::from_directory(dstd::Path(dir), dstd::Path(root)));
}

std::int64_t count_by(const dataframe::DataFrame& df, dstd::StringView cat) {
    for (std::int64_t i = 0; i < df.num_rows(); ++i)
        if (bstr(df, i, "cat") == cat)
            return static_cast<std::int64_t>(bnum(df, i, "n"));
    return 0;
}

dataframe::DataFrame by_cat(const View& v) {
    return dftu_utils_test::ok(v.group_by({GroupKey::cat()})
                                   .agg({{AggOp::Count, "", "n"}})
                                   .collect()
                                   .get());
}

struct NullSink : ExportSink {
    void write(dstd::StringView) override {}
};

}  // namespace

TEST_SUITE("ViewIndexFreshness") {
    TEST_CASE("the bucket origin skips indexed metadata") {
        TestEnvironment env(10);
        const auto plain = env.dir() / "meta.pfw";
        {
            FileOut out(plain);
            out << R"({"name":"CM","ph":4,"pid":0,"tid":0,"ts":0,"args":{"name":"time_metric","value":"NS"}})"
                << "\n";
        }
        const auto meta = gzip_pfw(plain.str());
        const auto data = env.dir() / "data.pfw.gz";
        write_events(data, "A", 8, 0);
        run(build_files({dstd::String(meta.str()), dstd::String(data.str())}));
        const auto counter = dstd::make_shared<ScanCounter>();
        const auto files =
            run(trace::views::detail::scan::from_directory(env.dir()));
        const auto plan = trace::views::detail::scan::time_bucket_min(
            trace::views::detail::scan::count_scans(files, counter), 700);
        // A scan would now fail. The index has both answers.
        REQUIRE(dstd::fs::rename(meta, env.dir() / "away").has_value());
        auto resolved = ok(trace::views::detail::resolve_bucket_origin(*plan));
        CHECK(resolved.bucket_origin_us == 1000);
        CHECK(counter->chunks_scanned.load() == 0);
    }

    TEST_CASE("a cancelled cold query stops before choosing an origin") {
        TestEnvironment env(10);
        const auto data = env.dir() / "data.pfw.gz";
        write_events(data, "A", 8, 0);
        const auto counter = dstd::make_shared<ScanCounter>();
        auto polls = dstd::make_shared<std::atomic<int>>(0);
        int stop_after = 0;
        SUBCASE("before the first file") {}
        SUBCASE("during the minimum scan") { stop_after = 2; }
        auto query = View::from_file(data, determine_index_path(data))
                         .count_scans(counter)
                         .cancel_when([polls, stop_after] {
                             return ++*polls > stop_after;
                         })
                         .time_bucket_min(700)
                         .agg({{AggOp::Count, "", "n"}});
        auto result = query.collect().get();
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().is(dstd::Condition::Cancelled));
        CHECK(counter->chunks_scanned.load() == 0);
    }

    TEST_CASE("a copy that lost the fractional second keeps its index") {
        TestEnvironment env(10);
        const auto data = env.dir() / "data.pfw.gz";
        write_events(data, "A", 8, 0);
        constexpr std::uint64_t NS = 1'700'000'000'000'000'000;
        constexpr std::uint64_t PART = 125'000'000;
        REQUIRE(dstd::fs::set_mtime_ns(data, NS + PART).has_value());
        run(build_tier(data));
        REQUIRE(dstd::fs::set_mtime_ns(data, NS).has_value());
        auto result = run(resolve_files({dstd::String(data.str())}));
        CHECK_FALSE(result.stale_detected);
        CHECK(rows(dir_view(env.dir()), R"(cat == "A")") == 8);
        const auto snapshot = index_snapshot(determine_index_path(data));
        CHECK(require_indexed_file(snapshot, data.str()).stat().mtime ==
              NS + PART);
    }

    TEST_CASE("a rewritten trace gives the rows of its new content") {
        TestEnvironment env(10);
        REQUIRE(env.is_valid());
        const dstd::Path gz = env.dir() / "t.pfw.gz";
        write_events(gz, "A", OLD_EVENTS, 0);
        (void)run(dir_view(env.dir()).agg({{AggOp::Count, "", "n"}}).collect());
        CHECK(rows(dir_view(env.dir()), R"(cat == "A")") == OLD_EVENTS);
        CHECK(rows(dir_view(env.dir()), R"(cat == "B")") == 0);

        rewrite_events(gz, "B", NEW_EVENTS);
        (void)run(dir_view(env.dir()).agg({{AggOp::Count, "", "n"}}).collect());
        CHECK(rows(dir_view(env.dir()), R"(cat == "B")") == NEW_EVENTS);
        CHECK(rows(dir_view(env.dir()), R"(cat == "A")") == 0);
    }

    TEST_CASE("an aggregation after a rewrite counts the new content") {
        TestEnvironment env(10);
        REQUIRE(env.is_valid());
        const dstd::Path gz = env.dir() / "t.pfw.gz";
        write_events(gz, "A", OLD_EVENTS, 0);
        run(build_tier(gz));
        const auto first = by_cat(dir_view(env.dir()));
        CHECK(count_by(first, "a") == OLD_EVENTS);

        rewrite_events(gz, "B", NEW_EVENTS);
        const auto second = by_cat(dir_view(env.dir()));
        CHECK(count_by(second, "b") == NEW_EVENTS);
        CHECK(count_by(second, "a") == 0);
    }

    TEST_CASE(
        "an identical rewrite is rebuilt and then served from the index") {
        TestEnvironment env(10);
        REQUIRE(env.is_valid());
        const dstd::Path gz = env.dir() / "t.pfw.gz";
        write_events(gz, "A", MEMBER_EVENTS, MEMBER_BYTES);
        CHECK(rows(dir_view(env.dir()), R"(cat == "A")") == MEMBER_EVENTS);

        const auto before = dstd::fs::mtime_ns(gz).value();
        REQUIRE(
            dstd::fs::set_mtime_ns(gz, before + 10'000'000'000ULL).has_value());
        const auto want = dstd::fs::mtime_ns(gz).value();

        CHECK(rows(dir_view(env.dir()), R"(cat == "A")") == MEMBER_EVENTS);
        const auto snapshot =
            dftu_utils_test::index_snapshot(determine_index_path(gz));
        const auto file =
            dftu_utils_test::require_indexed_file(snapshot, gz.str());
        CHECK(file.stat().mtime == want);
        CHECK(rows(dir_view(env.dir()), R"(cat == "B")") == 0);
    }

    TEST_CASE("a rebuild leaves the other directories of a shared root alone") {
        TestEnvironment env(10);
        REQUIRE(env.is_valid());
        const dstd::Path d1 = env.dir() / "d1";
        const dstd::Path d2 = env.dir() / "d2";
        const dstd::Path root = env.dir() / "shared";
        REQUIRE(dstd::fs::create_directories(d1).has_value());
        REQUIRE(dstd::fs::create_directories(d2).has_value());
        const dstd::Path f1 = d1 / "a.pfw.gz";
        const dstd::Path f2 = d2 / "b.pfw.gz";
        write_events(f1, "A", OLD_EVENTS, 0);
        write_events(f2, "C", MEMBER_EVENTS, MEMBER_BYTES);
        run(build_tier(f1, root));
        run(build_tier(f2, root));
        CHECK(rows(dir_view(d1, root), R"(cat == "A")") == OLD_EVENTS);
        CHECK(rows(dir_view(d2, root), R"(cat == "C")") == MEMBER_EVENTS);

        const auto idx = determine_index_path(f1, root.str());

        rewrite_events(f1, "B", NEW_EVENTS);
        CHECK(rows(dir_view(d1, root), R"(cat == "B")") == NEW_EVENTS);

        const auto snapshot = dftu_utils_test::index_snapshot(idx);
        const auto other =
            dftu_utils_test::require_indexed_file(snapshot, f2.str());
        CHECK(other.stat().mtime == dstd::fs::mtime_ns(f2).value());
        CHECK(rows(dir_view(d2, root), R"(cat == "C")") == MEMBER_EVENTS);
        CHECK(count_by(by_cat(dir_view(d2, root)), "c") == MEMBER_EVENTS);
    }

    TEST_CASE("the fresh check of many files flags exactly the changed ones") {
        TestEnvironment env(10);
        REQUIRE(env.is_valid());
        constexpr int FILES = 40;
        dstd::Vector<dstd::String> files;
        for (int i = 0; i < FILES; ++i) {
            const dstd::Path gz =
                env.dir() /
                (dstd::String("t") + dstd::to_string(100 + i) + ".pfw.gz");
            write_events(gz, "A", 50, 0);
            files.push_back(dstd::String(gz.str()));
        }
        run(build_files(files));
        const dstd::Set<int> rewritten = {3, 17, 38};
        for (const int i : rewritten) rewrite_events(files[i], "B", 60);
        for (int i = FILES; i < FILES + 2; ++i) {
            const dstd::Path gz =
                env.dir() /
                (dstd::String("t") + dstd::to_string(100 + i) + ".pfw.gz");
            write_events(gz, "A", 50, 0);
            files.push_back(dstd::String(gz.str()));
        }

        const auto result = run(resolve_files(files));
        CHECK(result.stale_detected);
        dstd::Set<std::size_t> flagged;
        for (const auto& item : result.needs_checkpoint)
            flagged.insert(item.file_index);
        const dstd::Set<std::size_t> expected = {3, 17, 38, FILES, FILES + 1};
        CHECK(flagged == expected);
        REQUIRE(result.cached.size() == FILES - rewritten.size());
        std::size_t last = 0;
        for (std::size_t i = 0; i < result.cached.size(); ++i) {
            const auto& cached = result.cached[i];
            CHECK(expected.count(cached.file_index) == 0);
            CHECK(cached.file_path ==
                  dstd::StringView(files[cached.file_index]));
            if (i > 0) CHECK(cached.file_index > last);
            last = cached.file_index;
        }
    }

    TEST_CASE("from_file without an index path prunes with the default index") {
        TestEnvironment env(10);
        REQUIRE(env.is_valid());
        const dstd::Path gz = env.dir() / "t.pfw.gz";
        write_events(gz, "A", MEMBER_EVENTS, MEMBER_BYTES, "RARE");
        REQUIRE(dftu_utils_test::build_index(gz));

        NullSink sink;
        const auto stats = dftu_utils_test::ok(
            View::from_file(gz).duql(R"(cat == "RARE")").sink_json(sink).get());
        CHECK(stats.events_matched == 3);
        CHECK(stats.chunks_skipped > 0);
    }
}
