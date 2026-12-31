// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/columns_match.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/domains/analysis/statistics/stats_view.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <domains/analysis/statistics/mixed_trace_fixture.h>
#include <sys/stat.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>
#include <unix_process.h>

#include <algorithm>
#include <fstream>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;

using namespace test_view_common;
using namespace dftracer::utils::trace;
using dftracer::utils::dataframe::test_types::required_column;

// Run a StatsView collection on a Runtime (StatsView is async - no blocking).
static domains::analysis::statistics::ViewStats run_stats(
    const domains::analysis::statistics::StatsView& sv,
    domains::analysis::statistics::StatNeeds needs = {}) {
    dftracer::utils::Runtime rt;
    domains::analysis::statistics::ViewStats result;
    dftu_utils_test::ok(rt.block_on(coro::named(
        "stats", coro::with_scope([&](coro::Scope&)
                                      -> dftracer::utils::coro::CoroTask<void> {
            auto collected = co_await sv.collect(needs);
            REQUIRE(collected.has_value());
            result = std::move(*collected);
        }))));
    return result;
}

static domains::analysis::statistics::ViewStats stats_of(dstd::PathView gz,
                                                         dstd::PathView idx) {
    return run_stats(domains::analysis::statistics::StatsView::from_file(
        dstd::Path(gz), dstd::Path(idx)));
}

// Leaves @p gz with its size and time but no trace in it: a scan of it fails.
static void blank_in_place(const dstd::Path& gz) {
    const auto stamp = dstd::fs::mtime_ns(gz).value();
    const auto size = dstd::fs::file_size(gz).value();
    REQUIRE(dstd::fs::write_file(gz, dstd::String(size, 'x')).has_value());
    REQUIRE(dstd::fs::set_mtime_ns(gz, stamp).has_value());
}

// One scan that materializes the category and the name rollups.
static void materialize_cat_and_name(dftracer::utils::Runtime& rt,
                                     dstd::PathView gz, dstd::PathView idx) {
    dftu_utils_test::ok(rt.block_on(coro::named(
        "materialize",
        coro::with_scope(
            [&](coro::Scope&) -> dftracer::utils::coro::CoroTask<void> {
                dataframe::LazyFrame plan =
                    View::from_file(dstd::Path(gz), dstd::Path(idx))
                        .branch([](ViewSession& s) {
                            s.materialize({GroupKey::cat()},
                                          {{AggOp::Count, "", "n"}});
                            s.materialize({GroupKey::name()},
                                          {{AggOp::Count, "", "n"}});
                            return dstd::Function<void(const ExportStats&)>(
                                [](const ExportStats&) {});
                        });
                dftu_utils_test::ok(co_await plan.collect());
            }))));
}

namespace {

// Sum an integer count column regardless of its stored width.
std::int64_t sum_i64(const dataframe::DataFrame& b, dstd::CStringView name) {
    const dataframe::Series& c = b.columns[required_column(b, name)];
    std::int64_t s = 0;
    const std::int64_t* p = c.data<std::int64_t>();
    for (std::int64_t i = 0; i < b.num_rows(); ++i) s += p[i];
    return s;
}

// The fixture's events grouped by `keys`, one count column "n" per group.
dataframe::DataFrame counts_by(const dftu_utils_test::MixedTraceFixture& f,
                               dstd::Vector<GroupKey> keys) {
    return dftu_utils_test::ok(
        View::from_file(dstd::Path(f.gz), dstd::Path(f.idx))
            .group_by(std::move(keys))
            .agg(dstd::Vector<AggSpec>{{AggOp::Count, "", "n"}})
            .collect()
            .get());
}

}  // namespace

// The stats dftracer_stats reports (category/name/pid_tid counts, duration
// stats, time range) are all View group-by aggregates. This proves View
// produces them, so the bespoke stats readers can migrate onto StatsView.
TEST_SUITE("stats via View") {
    TEST_CASE("category counts + total events") {
        dftu_utils_test::MixedTraceFixture f;

        dataframe::DataFrame cats = counts_by(f, {GroupKey::cat()});

        // category_count == distinct groups; total events == sum of counts.
        CHECK(cats.num_rows() == 2);      // posix, stdio
        CHECK(sum_i64(cats, "n") == 50);  // 30 + 20
    }

    TEST_CASE("name and pid/tid group counts") {
        dftu_utils_test::MixedTraceFixture f;

        dataframe::DataFrame names = counts_by(f, {GroupKey::name()});
        CHECK(names.num_rows() > 0);  // unique_name_count
        CHECK(sum_i64(names, "n") == 50);

        dataframe::DataFrame pt =
            counts_by(f, {GroupKey::pid(), GroupKey::tid()});
        CHECK(pt.num_rows() > 0);  // pid_tid_count
        CHECK(sum_i64(pt, "n") == 50);
    }

    TEST_CASE("StatsView::stats fills the full stats struct") {
        dftu_utils_test::MixedTraceFixture f;

        domains::analysis::statistics::ViewStats s = stats_of(f.gz, f.idx);

        CHECK(s.total_events == 50);
        CHECK(s.category_counts.size() == 2);
        std::uint64_t cat_sum = 0;
        for (auto& [k, v] : s.category_counts) cat_sum += v;
        CHECK(cat_sum == 50);

        CHECK(s.name_counts.size() > 0);
        CHECK(s.pid_tid_counts.size() > 0);
        std::uint64_t pt_sum = 0;
        for (auto& [k, v] : s.pid_tid_counts) pt_sum += v;
        CHECK(pt_sum == 50);

        CHECK(s.max_timestamp_us >= s.min_timestamp_us);
        CHECK(s.duration_max_us >= s.duration_min_us);
        CHECK(s.duration_mean() >= 0.0);
        CHECK(s.duration_m2 >= 0.0);  // Welford M2 is non-negative
    }

    TEST_CASE("fill_chunk_statistics populates the report model") {
        dftu_utils_test::MixedTraceFixture f;

        domains::analysis::statistics::ViewStats s = stats_of(f.gz, f.idx);
        dftracer::utils::trace::index::schemas::dft::ChunkStatistics cs;
        domains::analysis::statistics::fill_chunk_statistics(cs, s);

        CHECK(cs.total_events == 50);
        CHECK(cs.category_counts.size() == 2);
        CHECK(cs.name_counts.size() > 0);
        CHECK(cs.pid_tid_counts.size() > 0);
        CHECK(cs.duration_mean() >= 0.0);
        CHECK(cs.max_timestamp_us >= cs.min_timestamp_us);
        // interned keys survive the source ViewStats going away
        std::uint64_t sum = 0;
        for (const auto& kv : cs.category_counts) sum += kv.second;
        CHECK(sum == 50);
    }

    TEST_CASE("collect after materialize reads the saved totals") {
        using domains::analysis::statistics::StatNeeds;
        using domains::analysis::statistics::StatsView;
        using domains::analysis::statistics::ViewStats;
        const StatNeeds categories{false, false};
        StatNeeds needs;
        bool categories_first = false;
        SUBCASE("all counts") {}
        SUBCASE("categories only") { needs = categories; }
        SUBCASE("names saved after the categories") {
            needs = {true, false};
            categories_first = true;
        }
        dftu_utils_test::MixedTraceFixture f;
        const auto stats = StatsView::from_file(f.gz, f.idx);
        const auto save = [&](StatNeeds what) {
            dftracer::utils::Runtime rt;
            dftu_utils_test::ok(rt.block_on(stats.materialize(what)));
        };

        const ViewStats cold = run_stats(stats, needs);
        if (categories_first) save(categories);
        save(needs);

        blank_in_place(f.gz);
        const ViewStats warm = run_stats(stats, needs);
        const auto sorted = [](auto counts) {
            std::sort(counts.begin(), counts.end());
            return counts;
        };
        CHECK(warm.total_events == 50);
        CHECK(sorted(warm.category_counts) == sorted(cold.category_counts));
        CHECK(sorted(warm.name_counts) == sorted(cold.name_counts));
        CHECK(sorted(warm.pid_tid_counts) == sorted(cold.pid_tid_counts));
        CHECK(warm.min_timestamp_us == cold.min_timestamp_us);
        CHECK(warm.max_timestamp_us == cold.max_timestamp_us);
        CHECK(warm.duration_sum_us == cold.duration_sum_us);
        CHECK(warm.duration_min_us == cold.duration_min_us);
        CHECK(warm.duration_max_us == cold.duration_max_us);
        CHECK(warm.duration_m2 == doctest::Approx(cold.duration_m2));
    }

    TEST_CASE("materialize does not scan when the totals cannot be kept") {
        if (::geteuid() == 0) return;  // root writes to every folder
        dftu_utils_test::MixedTraceFixture f;
        const auto stats =
            domains::analysis::statistics::StatsView::from_file(f.gz, f.idx);
        run_stats(stats);
        blank_in_place(f.gz);
        REQUIRE(::chmod(f.idx.c_str(), 0555) == 0);
        dftracer::utils::Runtime rt;
        CHECK(rt.block_on(stats.materialize()).has_value());
        ::chmod(f.idx.c_str(), 0755);
    }

    TEST_CASE("one partition scan materializes several rollups") {
        dftu_utils_test::MixedTraceFixture f;

        dftracer::utils::Runtime rt;
        materialize_cat_and_name(rt, f.gz, f.idx);

        // Both rollups are now reconstructable with no scan.
        auto cat = View::from_file(dstd::Path(f.gz), dstd::Path(f.idx))
                       .group_by({GroupKey::cat()})
                       .agg({{AggOp::Count, "", "n"}})
                       .reconstruct_if_cached();
        auto name = View::from_file(dstd::Path(f.gz), dstd::Path(f.idx))
                        .group_by({GroupKey::name()})
                        .agg({{AggOp::Count, "", "n"}})
                        .reconstruct_if_cached();
        const auto cat_rows = dftu_utils_test::ok(std::move(cat));
        const auto name_rows = dftu_utils_test::ok(std::move(name));
        REQUIRE(cat_rows.has_value());
        REQUIRE(name_rows.has_value());
        CHECK(sum_i64(*cat_rows, "n") == 50);
        CHECK(sum_i64(*name_rows, "n") == 50);
    }

    TEST_CASE("execute() serves materialized branches without scanning") {
        dftu_utils_test::MixedTraceFixture f;

        dftracer::utils::Runtime rt;
        materialize_cat_and_name(rt, f.gz, f.idx);

        ExportStats stats;
        std::int64_t cat_sum = 0;
        dftu_utils_test::ok(rt.block_on(coro::named(
            "collect",
            coro::with_scope(
                [&](coro::Scope&) -> dftracer::utils::coro::CoroTask<void> {
                    dataframe::LazyFrame plan =
                        View::from_file(dstd::Path(f.gz), f.idx)
                            .branch([&](ViewSession& s) {
                                auto cat = s.collect({GroupKey::cat()},
                                                     {{AggOp::Count, "", "n"}});
                                auto name =
                                    s.collect({GroupKey::name()},
                                              {{AggOp::Count, "", "n"}});
                                return dstd::Function<void(const ExportStats&)>(
                                    [&, cat](const ExportStats& st) {
                                        stats = st;
                                        cat_sum = sum_i64(cat.get(), "n");
                                    });
                            });
                    dftu_utils_test::ok(co_await plan.collect());
                }))));

        // Both branches were served from rollups, so nothing was scanned.
        CHECK(stats.chunks_scanned == 0);
        CHECK(stats.events_scanned == 0);
        CHECK(cat_sum == 50);
    }

    TEST_CASE("session aggregation spills under a tiny memory budget") {
        dftu_utils_test::MixedTraceFixture f;

        // A 1-byte budget forces the AggFold to spill every group to a sorted
        // run and k-way merge them back; the result must still be exact.
        dataframe::DataFrame cats;
        dftracer::utils::Runtime rt;
        dftu_utils_test::ok(rt.block_on(coro::named(
            "spill",
            coro::with_scope(
                [&](coro::Scope&) -> dftracer::utils::coro::CoroTask<void> {
                    dataframe::LazyFrame plan =
                        View::from_file(dstd::Path(f.gz), f.idx)
                            .memory_budget(1)
                            .branch([&](ViewSession& s) {
                                auto c = s.collect({GroupKey::cat()},
                                                   {{AggOp::Count, "", "n"}});
                                return dstd::Function<void(const ExportStats&)>(
                                    [&, c](const ExportStats&) {
                                        cats = std::move(c.get());
                                    });
                            });
                    dftu_utils_test::ok(co_await plan.collect());
                }))));
        CHECK(cats.num_rows() == 2);
        CHECK(sum_i64(cats, "n") == 50);
    }

    TEST_CASE("pid/tid counts carry the real pid:tid keys") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Distinct pid/tid groups: pid/tid are String group columns, so reading
        // them as int64 would yield garbage keys.
        dstd::String gz = dftu_utils_test::gzip_events(
            env, "pt.pfw", [](dftu_utils_test::FileOut& ofs) {
                for (int i = 0; i < 10; ++i)
                    ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1000,)"
                           R"("tid":5000,"ts":)"
                        << (1000 + i * 10) << R"(,"dur":10,"args":{}})" << "\n";
                for (int i = 0; i < 6; ++i)
                    ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1001,)"
                           R"("tid":5001,"ts":)"
                        << (2000 + i * 10) << R"(,"dur":10,"args":{}})" << "\n";
            });
        dstd::Path idx = determine_index_path(gz);

        domains::analysis::statistics::ViewStats s = stats_of(gz, idx);
        dstd::Map<dstd::String, std::uint64_t> m;
        for (auto& [k, v] : s.pid_tid_counts) m[dstd::String(k)] = v;
        CHECK(m.count("1000:5000") == 1);
        CHECK(m.count("1001:5001") == 1);
        CHECK(m["1000:5000"] == 10);
        CHECK(m["1001:5001"] == 6);
    }

    TEST_CASE("duration stats and time range") {
        dftu_utils_test::MixedTraceFixture f;

        dataframe::DataFrame d =
            dftu_utils_test::ok(View::from_file(dstd::Path(f.gz), f.idx)
                                    .group_by({GroupKey::cat()})
                                    .agg({{AggOp::Mean, "dur", "mean"},
                                          {AggOp::Min, "dur", "dmin"},
                                          {AggOp::Max, "dur", "dmax"},
                                          {AggOp::Min, "ts", "tmin"},
                                          {AggOp::Max, "ts", "tmax"}})
                                    .collect()
                                    .get());
        REQUIRE(d.num_rows() == 2);
        const double* mean =
            d.columns[required_column(d, "mean")].data<double>();
        const std::int64_t* dmin =
            d.columns[required_column(d, "dmin")].data<std::int64_t>();
        const std::int64_t* dmax =
            d.columns[required_column(d, "dmax")].data<std::int64_t>();
        for (std::int64_t i = 0; i < d.num_rows(); ++i) {
            CHECK(dmax[i] >= dmin[i]);
            CHECK(mean[i] >= 0.0);
        }
    }
}
