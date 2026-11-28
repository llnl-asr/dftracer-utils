// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/agg_parity_common.h>
#include <trace/views/test_view_common.h>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;
using namespace aggparity;

using namespace dftracer::utils::trace;

TEST_SUITE("View") {
    TEST_CASE("View - occupancy engine path matches the GroupMap path") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Overlapping intervals per name group: same-name events are 150 us
        // apart but each lasts 200 us, so pairs overlap (busy < sum(dur), peak
        // depth 2) while a third never joins them.
        dstd::String pfw = env.dir() + "/occ_engine.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            const char* names[] = {"read", "write", "open"};
            int ts = 1000;
            for (int i = 0; i < 90; ++i) {
                ofs << R"({"ph":1,"name":")" << names[i % 3]
                    << R"(","cat":"POSIX","pid":1,"tid":10,"ts":)" << ts
                    << R"(,"dur":200,"args":{}})" << "\n";
                ts += 50;
            }
        }
        dstd::String gz = test_view_common::gzip_pfw(pfw);
        dstd::String idx = dstd::String(determine_index_path(gz, ""));

        auto run_both = [&](std::uint64_t occ_cell, std::uint64_t mem_budget) {
            auto build = [&] {
                views::detail::scan::ScanPlan v =
                    aggparity::budgeted_plan(gz, idx, mem_budget);
                if (occ_cell) v = views::detail::scan::occ_cell(v, occ_cell);
                return views::detail::scan::agg(
                    views::detail::scan::group_by(v, {GroupKey::name()}),
                    {
                        {AggOp::Sum, "dur", "sum_dur"},
                        {AggOp::Busy, "", "busy"},
                        {AggOp::Concurrency, "", "concurrency"},
                        {AggOp::Utilization, "", "utilization"},
                        {AggOp::Active, "", "active"},
                    });
            };
            REQUIRE(!views::detail::scan::is_row_query(build()));
            dataframe::DataFrame legacy = collect_groupmap_plan(build());
            dataframe::DataFrame engine = collect_engine_plan(build());
            check_match(legacy, engine, "name");
            // Overlap invariants on the exact-union engine result: busy is
            // strictly below sum(dur) and the peak overlap depth is 2.
            if (occ_cell == 0)
                for (std::int64_t r = 0; r < engine.num_rows(); ++r) {
                    CHECK(bnum(engine, r, "busy") < bnum(engine, r, "sum_dur"));
                    CHECK(bnum(engine, r, "active") == doctest::Approx(2.0));
                }
        };

        SUBCASE("group_by name, exact union") { run_both(0, 0); }
        SUBCASE("group_by name, exact union, forced spill") {
            run_both(0, 128);
        }
        SUBCASE("group_by name, occ_cell tolerance") { run_both(64, 0); }
        SUBCASE("group_by name, occ_cell tolerance, forced spill") {
            run_both(64, 128);
        }

        // Occupancy alongside a scaled value agg under a non-identity
        // time_scale: occupancy reads RAW ts/dur (a time-native reduction)
        // while Sum/Mean(dur) get the unrounded scaled value - per-column, not
        // a global switch. Both paths must agree.
        auto run_both_scaled = [&](std::uint64_t mem_budget) {
            auto build = [&] {
                views::detail::scan::ScanPlan v =
                    aggparity::budgeted_plan(gz, idx, mem_budget);
                return views::detail::scan::agg(
                    views::detail::scan::group_by(
                        views::detail::scan::time_scale(v, 0.001),
                        {GroupKey::name()}),
                    {
                        {AggOp::Busy, "", "busy"},
                        {AggOp::Active, "", "active"},
                        {AggOp::Sum, "dur", "sum_dur"},
                        {AggOp::Mean, "dur", "mean_dur"},
                    });
            };
            REQUIRE(!views::detail::scan::is_row_query(build()));
            check_match(collect_groupmap_plan(build()),
                        collect_engine_plan(build()), "name");
        };
        SUBCASE("occupancy + scaled value agg under time_scale") {
            run_both_scaled(0);
        }
        SUBCASE("occupancy + scaled value agg under time_scale, forced spill") {
            run_both_scaled(128);
        }
    }

    TEST_CASE("View - global aggregation (no group_by) matches GroupMap") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::String pfw = env.dir() + "/agg_global.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            const char* names[] = {"read", "write", "open"};
            const char* cats[] = {"POSIX", "STDIO"};
            int ts = 1000;
            for (int i = 0; i < 90; ++i) {
                ofs << R"({"ph":1,"name":")" << names[i % 3] << R"(","cat":")"
                    << cats[i % 2] << R"(","pid":1,"tid":10,"ts":)" << ts
                    << R"(,"dur":)" << (5 + (i % 17)) << R"(,"args":{"bytes":)"
                    << (i % 13) << R"(}})" << "\n";
                ts += 100;
            }
        }
        dstd::String gz = test_view_common::gzip_pfw(pfw);
        dstd::String idx = dstd::String(determine_index_path(gz, ""));

        auto build = [&](std::uint64_t mem) {
            views::detail::scan::ScanPlan v = views::detail::scan::from_file(
                dstd::String(gz), dstd::String(idx));
            if (mem) v = views::detail::scan::memory_budget(v, mem);
            return views::detail::scan::agg(v, standard_agg_specs());
        };
        // A global result is a single keyless row, so pair the one row
        // directly.
        auto cmp_one = [](const dataframe::DataFrame& a,
                          const dataframe::DataFrame& b) {
            REQUIRE(a.names.size() == b.names.size());
            REQUIRE(a.num_rows() == 1);
            REQUIRE(b.num_rows() == 1);
            for (std::size_t i = 0; i < a.names.size(); ++i) {
                CHECK(a.names[i] == b.names[i]);
                CHECK(a.columns[i].type() == b.columns[i].type());
                check_same_cell(a, 0, b, 0, a.names[i].view());
            }
        };
        SUBCASE("in-memory") {
            cmp_one(gmoracle::groupmap_oracle(build(0)),
                    collect_engine_plan(build(0)));
        }
        SUBCASE("forced spill") {
            cmp_one(gmoracle::groupmap_oracle(build(128)),
                    collect_engine_plan(build(128)));
        }
        // A bare .agg() with no explicit specs is a global count.
        SUBCASE("bare count") {
            auto q = [&] {
                return views::detail::scan::agg(
                    views::detail::scan::from_file(dstd::String(gz),
                                                   dstd::String(idx)),
                    dstd::Vector<AggSpec>{});
            };
            cmp_one(gmoracle::groupmap_oracle(q()), collect_engine_plan(q()));
        }
        SUBCASE("global histogram") {
            auto q = [&] {
                return views::detail::scan::agg(
                    views::detail::scan::from_file(dstd::String(gz),
                                                   dstd::String(idx)),
                    {{AggOp::Hist, "dur", "h"}});
            };
            dataframe::DataFrame a = gmoracle::groupmap_oracle(q());
            dataframe::DataFrame b = collect_engine_plan(q());
            REQUIRE(a.num_rows() == 1);
            REQUIRE(b.num_rows() == 1);
            check_hist_cell(a, 0, b, 0, "h");
        }
        // auto_numeric_metrics discovers "bytes" (and the io-cat "size")
        // through the name-collecting fold; the engine must emit the same dyn
        // columns.
        SUBCASE("global auto numeric metrics") {
            auto q = [&] {
                return views::detail::scan::agg_numeric_args(
                    views::detail::scan::from_file(dstd::String(gz),
                                                   dstd::String(idx)));
            };
            frames_equal(gmoracle::groupmap_oracle(q()),
                         collect_engine_plan(q()), {});
        }
    }

    TEST_CASE("View - session collect matches a fresh engine scan") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::String gz = create_mixed_trace(env, 30, 20);
        dstd::String idx = dstd::String(determine_index_path(gz, ""));
        View base = View::from_file(dstd::String(gz), dstd::String(idx));
        const dstd::Vector<AggSpec> specs = {
            {AggOp::Count, "", "n"},
            {AggOp::Sum, "dur", "sum_dur"},
            {AggOp::Mean, "dur", "mean_dur"},
            {AggOp::Pct, "dur", "p90_dur", "", 0.9},
            {AggOp::ArgMax, "name", "top_name", "dur"},
            {AggOp::SetUnion, "cat", "cats"}};

        auto q = [&] {
            return base.group_by({GroupKey::cat(), GroupKey::name()})
                .agg(specs);
        };
        const dataframe::DataFrame fresh =
            collect_engine_plan(views::detail::scan::agg(
                views::detail::scan::group_by(
                    views::detail::scan::from_file(dstd::String(gz),
                                                   dstd::String(idx)),
                    {GroupKey::cat(), GroupKey::name()}),
                specs));

        // Lone aggregation branch: run_session routes it through the engine.
        SUBCASE("lone branch") {
            auto run = base.session();
            auto d = run.collect(q().lazy());
            dftu_utils_test::ok(run.execute().get());
            frames_equal(*d, fresh, {"cat", "name"});
        }
        // A second collect branch forces the fused multi-branch scan (AggFold +
        // to_batch); each branch must still match a fresh scan.
        SUBCASE("two branches over the shared scan") {
            auto run = base.session();
            auto d = run.collect(q().lazy());
            auto d2 = run.collect(base.group_by({GroupKey::pid()})
                                      .agg({{AggOp::Count, "", "n"}})
                                      .lazy());
            dftu_utils_test::ok(run.execute().get());
            frames_equal(*d, fresh, {"cat", "name"});
            frames_equal(*d2,
                         collect_engine_plan(views::detail::scan::agg(
                             views::detail::scan::group_by(
                                 views::detail::scan::from_file(
                                     dstd::String(gz), dstd::String(idx)),
                                 {GroupKey::pid()}),
                             {{AggOp::Count, "", "n"}})),
                         {"pid"});
        }
    }

    TEST_CASE("View - rank harvest resolves identically to the GroupMap path") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::String pfw = env.dir() + "/agg_rank.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            for (int pid : {1, 2, 3})
                ofs << R"({"name":"PR","cat":"dftracer","pid":)" << pid
                    << R"(,"tid":1,"ph":4,"args":{"name":"rank","value":")"
                    << (pid * 10) << R"("}})" << "\n";
            int ts = 1000;
            for (int i = 0; i < 60; ++i) {
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":)"
                    << (1 + i % 3) << R"(,"tid":10,"ts":)" << ts << R"(,"dur":)"
                    << (5 + i % 9) << R"(,"args":{}})" << "\n";
                ts += 100;
            }
        }
        dstd::String gz = test_view_common::gzip_pfw(pfw);
        dstd::String idx = dstd::String(determine_index_path(gz, ""));

        auto q = [&] {
            return views::detail::scan::agg(
                views::detail::scan::group_by(
                    views::detail::scan::from_file(dstd::String(gz),
                                                   dstd::String(idx)),
                    {GroupKey::rank()}),
                {{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "sum_dur"}});
        };
        frames_equal(gmoracle::groupmap_oracle(q()), collect_engine_plan(q()),
                     {"rank"});
    }
}
