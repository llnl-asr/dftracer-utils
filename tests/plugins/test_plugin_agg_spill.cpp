// SPDX-License-Identifier: MIT
// A plugin accumulator whose group cardinality dwarfs the scan's memory budget
// must spill to disk instead of growing an unbounded group map, and must come
// back with exactly the aggregate an unbudgeted run produces.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/plugin.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <doctest/doctest.h>
#include <plugins/fold_harness.h>
#include <plugins/test_abi_ctx.h>
#include <task_result.h>

#include <cstdint>
#include <variant>

using namespace dftracer::utils;

namespace {

using plugin_test::accumulate_raw;
using plugin_test::feed_agg;
using plugin_test::finalize_now;
using plugin_test::list_at;
using plugin_test::make_event;
using plugin_test::num_at;
using plugin_test::result_frame;
using plugin_test::run_slices;
using plugin_test::stateless_plugin;
using plugin_test::str_at;

constexpr const char* ACC_NAME = "by_name";
// Above the drain's per-chunk group bound, so the flat case also
// exercises the chunked finalize + concat, not just one final merge.
constexpr int GROUPS = 5000;
constexpr int BATCH = 250;
// Small enough that a few hundred groups blow past it, so the spill engages
// several times over the batches below.
constexpr std::uint64_t TINY_BUDGET = 4096;

// One key column (the per-event name, so the key cardinality is the event
// count) and a spread of ops: FieldStat-derived, sketch-derived, and a
// String-repr op, all of which have to survive a serialize/merge round trip.
dftu_status spill_columns(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                          const dftu_plugin_host* host) {
    plugins::Host h = plugins::detail::host_from_raw(host, ctx);
    const auto acc =
        h.agg(ACC_NAME, {"name"},
              {plugins::agg::count("n"), plugins::agg::sum("dur", "sum_dur"),
               plugins::agg::mean("dur", "mean_dur"),
               plugins::agg::pct("dur", "p50_dur", 0.5),
               plugins::agg::argmax("cat", "cat_at_max", "dur")});
    return feed_agg(acc, df);
}

// A nested-output op (list<string>) alongside a flat one: drain cannot
// vertically concat a List column, so this exercises the single-finalize path
// through the same spilled runs.
dftu_status spill_nested_columns(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                                 const dftu_plugin_host* host) {
    const dftu_agg_col specs[] = {
        {DFTU_AGG_SUM, "dur", "sum_dur", 0.0, nullptr},
        {DFTU_AGG_TOPK, "cat", "top_cat", 2.0, "dur"},
    };
    return accumulate_raw(ctx, host, ACC_NAME, "name", specs, df);
}

trace::views::detail::FoldEvent evt(dstd::StringIntern& intern,
                                    dstd::StringView cat, dstd::StringView name,
                                    std::uint64_t dur) {
    return make_event(intern, cat, name, 1, 1, dur, dur);
}

// GROUPS distinct keys, each seen twice (in two different slices) so every
// group's aggregate depends on the cross-slice merge as well as on the spill.
dstd::Vector<dstd::Vector<trace::views::detail::FoldEvent>> wide_slices(
    dstd::StringIntern& intern) {
    dstd::Vector<trace::views::detail::FoldEvent> a, b;
    a.reserve(GROUPS);
    b.reserve(GROUPS);
    for (int i = 0; i < GROUPS; ++i) {
        const dstd::String name = "op_" + dstd::to_string(i);
        a.push_back(
            evt(intern, "POSIX", name, static_cast<std::uint64_t>(i + 1)));
        b.push_back(evt(intern, "STDIO", name,
                        static_cast<std::uint64_t>(2 * (i + 1))));
    }
    return {std::move(a), std::move(b)};
}

// One row of the finalized accumulator, keyed by the group so the two runs
// compare regardless of row order (spill emits key-sorted rows, the in-memory
// path emits accumulate-order rows).
struct Row {
    double n = 0;
    double sum = 0;
    double mean = 0;
    double p50 = 0;
    dstd::String cat_at_max;
    dstd::Vector<dstd::String> top_cat;
};

// Run the plugin over `wide_slices` with `budget`, returning the finalized
// rows by key and, through `runs`, the number of spill runs the master's
// accumulator wrote.
dstd::Map<dstd::String, Row> run_with_budget(dftu_plugin& p,
                                             std::uint64_t budget,
                                             std::size_t* runs, bool nested) {
    dstd::StringIntern intern;
    plugins::NamedResultRegistry named;
    plugins::host::PluginFold master(&p, intern, nullptr, &named, "spill_test",
                                     budget);
    run_slices(master, wide_slices(intern), BATCH);
    *runs = master.agg_spill_runs(ACC_NAME);
    finalize_now(master);

    dstd::Map<dstd::String, Row> out;
    dftu_dataframe* frame = result_frame(named, ACC_NAME);
    REQUIRE(frame != nullptr);
    dftu_series* key = dftu_dataframe_column(frame, "name");
    REQUIRE(key != nullptr);
    dftu_series* sum = dftu_dataframe_column(frame, "sum_dur");
    REQUIRE(sum != nullptr);
    dftu_series* n = nested ? nullptr : dftu_dataframe_column(frame, "n");
    dftu_series* mean =
        nested ? nullptr : dftu_dataframe_column(frame, "mean_dur");
    dftu_series* p50 =
        nested ? nullptr : dftu_dataframe_column(frame, "p50_dur");
    dftu_series* cat =
        nested ? nullptr : dftu_dataframe_column(frame, "cat_at_max");
    dftu_series* top =
        nested ? dftu_dataframe_column(frame, "top_cat") : nullptr;
    for (std::int64_t r = 0; r < dftu_series_length(key); ++r) {
        Row row;
        row.sum = num_at(sum, r);
        if (!nested) {
            row.n = num_at(n, r);
            row.mean = num_at(mean, r);
            row.p50 = num_at(p50, r);
            row.cat_at_max = str_at(cat, r);
        } else {
            row.top_cat = list_at(top, r);
        }
        out.emplace(str_at(key, r), std::move(row));
    }
    dftu_series_free(key);
    dftu_series_free(sum);
    if (n) dftu_series_free(n);
    if (mean) dftu_series_free(mean);
    if (p50) dftu_series_free(p50);
    if (cat) dftu_series_free(cat);
    if (top) dftu_series_free(top);
    return out;
}

struct SpillRuns {
    dstd::Map<dstd::String, Row> want;
    dstd::Map<dstd::String, Row> got;
};

// The plugin's result without a budget and with a tiny one. The spill run
// count shows the mechanism: a budget that is silently ignored would still
// produce the right numbers.
SpillRuns run_unbounded_and_spilled(dftu_plugin& p, bool nested) {
    SpillRuns r;
    std::size_t unbounded_runs = 0;
    r.want = run_with_budget(p, dftracer::utils::memory::NO_SPILL_BUDGET,
                             &unbounded_runs, nested);
    CHECK(unbounded_runs == 0);

    std::size_t spill_runs = 0;
    r.got = run_with_budget(p, TINY_BUDGET, &spill_runs, nested);
    CHECK(spill_runs > 0);
    REQUIRE(r.got.size() == r.want.size());
    return r;
}

const Row& row_for(const dstd::Map<dstd::String, Row>& rows,
                   dstd::StringView key) {
    auto it = rows.find(dstd::String(key));
    REQUIRE_MESSAGE(it != rows.end(), key);
    return it->second;
}

}  // namespace

TEST_CASE("plugin accumulator spills past the memory budget, same result") {
    dftu_plugin p = stateless_plugin(spill_columns);

    const SpillRuns runs = run_unbounded_and_spilled(p, false);
    REQUIRE(runs.want.size() == static_cast<std::size_t>(GROUPS));
    for (const auto& [key, exp] : runs.want) {
        const Row& got = row_for(runs.got, key);
        CHECK(got.n == doctest::Approx(exp.n));
        CHECK(got.sum == doctest::Approx(exp.sum));
        CHECK(got.mean == doctest::Approx(exp.mean));
        CHECK(got.p50 == doctest::Approx(exp.p50));
        CHECK(got.cat_at_max == exp.cat_at_max);
    }
}

TEST_CASE("plugin accumulator spill keeps a nested (list) output column") {
    dftu_plugin p = stateless_plugin(spill_nested_columns);

    const SpillRuns runs = run_unbounded_and_spilled(p, true);
    for (const auto& [key, exp] : runs.want) {
        const Row& got = row_for(runs.got, key);
        CHECK(got.sum == doctest::Approx(exp.sum));
        CHECK(got.top_cat == exp.top_cat);
    }
}
