// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <task_result.h>
#include <trace/views/agg_parity_common.h>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;
using namespace aggparity;

using namespace dftracer::utils::trace;

namespace {

struct RollupTrace {
    TestEnvironment env{200};
    dstd::String gz;
    dstd::String idx;

    RollupTrace() {
        REQUIRE(env.is_valid());
        gz = write_agg_engine_trace(env.dir());
        idx = dstd::String(determine_index_path(gz, ""));
    }

    views::detail::scan::ScanPlan agg(dstd::Vector<GroupKey> keys,
                                      dstd::Vector<AggSpec> specs) const {
        return views::detail::scan::agg(
            views::detail::scan::group_by(
                views::detail::scan::from_file(dstd::String(gz),
                                               dstd::String(idx)),
                std::move(keys)),
            std::move(specs));
    }
};

void check_cat_match(const dataframe::DataFrame& expect,
                     const dataframe::DataFrame& got) {
    check_match(expect, got, "cat");
}

void check_hist(const dataframe::DataFrame& expect,
                const dataframe::DataFrame& got) {
    REQUIRE(expect.num_rows() == got.num_rows());
    for (std::int64_t lr = 0; lr < expect.num_rows(); ++lr) {
        const dstd::String cat = bstr(expect, lr, "cat");
        std::int64_t er = -1;
        for (std::int64_t r = 0; r < got.num_rows(); ++r)
            if (bstr(got, r, "cat") == cat) {
                er = r;
                break;
            }
        REQUIRE(er >= 0);
        check_hist_cell(expect, lr, got, er, "h");
    }
}

// The scan of the `fine` grouping materializes a rollup; the `coarse` query
// served by the engine must equal the GroupMap answer taken before it.
template <class Check>
void check_rollup(const RollupTrace& rt, dstd::Vector<GroupKey> fine,
                  dstd::Vector<GroupKey> coarse, dstd::Vector<AggSpec> specs,
                  Check&& check) {
    dataframe::DataFrame expect = collect_groupmap_plan(rt.agg(coarse, specs));
    dftu_utils_test::ok(views::detail::scan::run(rt.agg(fine, specs)).get());
    check(expect, collect_engine_plan(rt.agg(coarse, specs)));
}

template <class Check>
void check_rollup_both_grains(const RollupTrace& rt,
                              dstd::Vector<AggSpec> specs, Check&& check) {
    check_rollup(rt, {GroupKey::cat()}, {GroupKey::cat()}, specs, check);
    check_rollup(rt, {GroupKey::cat(), GroupKey::name()}, {GroupKey::cat()},
                 specs, check);
}

}  // namespace

TEST_SUITE("View") {
    TEST_CASE("View - agg engine path matches the GroupMap path") {
        REQUIRE(parity_env().is_valid());
        const dstd::String gz = write_agg_engine_trace(parity_sub("base"));
        const dstd::String idx = dstd::String(determine_index_path(gz, ""));
        auto run_both = [&](const GroupKey& gk, dstd::StringView key_col,
                            std::uint64_t mem_budget) {
            run_both_file(gz, idx, gk, key_col, mem_budget);
        };

        // io_cat is a computed key: the event name maps to the dfanalyzer I/O
        // category enum (read -> READ, write -> WRITE, open -> METADATA), so
        // both paths must derive and label the same integer categories.
        // acc_pat is a stub key: the GroupMap fold emits the constant "0" for
        // every event, so both paths must collapse to a single group whose
        // "acc_pat" value is "0".
        const struct {
            const char* name;
            GroupKey key;
            const char* column;
            std::uint64_t mem_budget;
        } keys[] = {
            {"group_by name", GroupKey::name(), "name", 0},
            {"group_by pid", GroupKey::pid(), "pid", 0},
            {"group_by tid", GroupKey::tid(), "tid", 0},
            {"group_by name, forced spill", GroupKey::name(), "name", 128},
            {"group_by io_cat", GroupKey::io_cat(), "io_cat", 0},
            {"group_by io_cat, forced spill", GroupKey::io_cat(), "io_cat",
             128},
            {"group_by acc_pat", GroupKey::acc_pat(), "acc_pat", 0},
            {"group_by acc_pat, forced spill", GroupKey::acc_pat(), "acc_pat",
             128},
        };
        for (const auto& row : keys) {
            SUBCASE(row.name) { run_both(row.key, row.column, row.mem_budget); }
        }

        // The engine path must try the no-scan tier/rollup fast path before
        // scanning: materialize a finer (cat, name) rollup via the legacy
        // path, then run the coarser (cat) query through the engine. A hit
        // re-aggregates the persisted rollup (find_subsuming_rollup), never
        // rescanning the trace, and must match a fresh (pre-rollup) scan.
        SUBCASE("engine path is served by a subsuming rollup, not a rescan") {
            const RollupTrace rt;
            const dstd::Vector<AggSpec> specs{{AggOp::Count, "", "n"},
                                              {AggOp::Sum, "dur", "sum_dur"}};
            check_rollup(rt, {GroupKey::cat(), GroupKey::name()},
                         {GroupKey::cat()}, specs, check_cat_match);
        }

        // A same-grain rollup must serve every reduction, the DDSketch (Pct),
        // SetUnion and ArgMax byte-for-byte (agg_regroup identity), matching a
        // fresh scan.
        SUBCASE("subsuming rollup: same-grain full vocab matches a scan") {
            const RollupTrace rt;
            check_rollup(rt, {GroupKey::cat()}, {GroupKey::cat()},
                         standard_agg_specs(), check_cat_match);
        }

        // Coarsening a finer rollup must re-aggregate the sketch (Pct) and the
        // distinct-value set (SetUnion) exactly (ArgMax is excluded: its
        // representative on a by-value tie is order-dependent across a merge).
        SUBCASE("subsuming rollup: coarsening Pct/SetUnion matches a scan") {
            const RollupTrace rt;
            const dstd::Vector<AggSpec> specs{
                {AggOp::Count, "", "n"},
                {AggOp::Sum, "dur", "sum_dur"},
                {AggOp::Mean, "dur", "mean_dur"},
                {AggOp::Var, "dur", "var_dur"},
                {AggOp::Pct, "dur", "p90_dur", "", 0.9},
                {AggOp::SetUnion, "name", "names"}};
            check_rollup(rt, {GroupKey::cat(), GroupKey::name()},
                         {GroupKey::cat()}, specs, check_cat_match);
        }

        // Occupancy (busy/active) must stay exact through the rollup: the
        // per-group +1/-1 delta-map serializes, and coarsening merges
        // delta-maps key-wise so the interval union and peak depth match a
        // fresh scan.
        SUBCASE("subsuming rollup: occupancy exact same-grain and coarsening") {
            const RollupTrace rt;
            const dstd::Vector<AggSpec> specs{{AggOp::Busy, "", "busy"},
                                              {AggOp::Active, "", "active"}};
            check_rollup_both_grains(rt, specs, check_cat_match);
        }

        // Hist (a DDSketch list<struct> per group) must survive the rollup and
        // coarsening bin for bin.
        SUBCASE("subsuming rollup: Hist same-grain and coarsening") {
            const RollupTrace rt;
            const dstd::Vector<AggSpec> specs{{AggOp::Count, "", "n"},
                                              {AggOp::Hist, "dur", "h"}};
            check_rollup_both_grains(rt, specs, check_hist);
        }
    }
}
