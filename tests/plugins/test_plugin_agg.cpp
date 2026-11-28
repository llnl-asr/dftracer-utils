// SPDX-License-Identifier: MIT
// DFTU_SVC_AGG: a columnar fold accumulates each batch's key + value columns
// into the dataframe engine's cross-batch AggState, merged across worker slices
// and finalized to a native dataframe result (no Arrow hop).

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dataframe/agg_op_codes.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/plugin.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <doctest/doctest.h>
#include <plugins/fold_harness.h>
#include <plugins/series_cols.h>
#include <plugins/test_abi_ctx.h>
#include <task_result.h>

#include <cstdint>
#include <utility>
#include <variant>

using namespace dftracer::utils;

namespace {

using plugin_test::accumulate_raw;
using plugin_test::feed_agg;
using plugin_test::finalize_now;
using plugin_test::list_at;
using plugin_test::make_event;
using plugin_test::no_finalize;
using plugin_test::num_at;
using plugin_test::require_frame;
using plugin_test::run_slices;
using plugin_test::SeriesCols;
using plugin_test::stateless_plugin;
using plugin_test::str_at;

trace::views::detail::FoldEvent evt(dstd::StringIntern& intern,
                                    dstd::StringView cat, dstd::StringView name,
                                    std::uint64_t dur) {
    return make_event(intern, cat, name, 0, 0, 1, dur);
}

// A raw columnar plugin: on_batch builds one dft.ext.agg accumulator
// keyed by "cat" with sum(dur), p50(dur) and set_union(name), and folds each
// batch's columns into it. The host merges and finalizes it to a native
// dataframe named "by_cat".
dftu_status agg_on_batch(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                         const dftu_plugin_host* host) {
    const dftu_agg_col specs[] = {
        {DFTU_AGG_SUM, "dur", "sum_dur", 0.0, nullptr},
        {DFTU_AGG_PCT, "dur", "p50_dur", 0.5, nullptr},
        {DFTU_AGG_SET_UNION, "name", "names", 0.0, nullptr},
    };
    return accumulate_raw(ctx, host, "by_cat", "cat", specs, df);
}

// Same accumulator, built through the agg:: factories + Host::agg instead of
// raw dftu_agg_col structs, proving each factory produces the same wire spec.
dftu_status agg_factory_on_batch(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                                 const dftu_plugin_host* host) {
    plugins::Host h = plugins::detail::host_from_raw(host, ctx);
    const auto acc = h.agg("by_cat_factory", {"cat"},
                           {plugins::agg::mean("dur", "mean_dur"),
                            plugins::agg::pct("dur", "p50_dur", 0.5)});
    return feed_agg(acc, df);
}

// Row `r` of an APPROX_TOPK result column: a list<struct{value, count}>, so the
// list child is a struct whose two fields are read side by side.
dstd::Vector<dstd::Pair<dstd::String, double>> heavy_at(const dftu_series* col,
                                                        std::int64_t r) {
    dstd::Vector<dstd::Pair<dstd::String, double>> out;
    const std::int32_t* lo = dftu_series_offsets(col);
    dftu_series* rows = dftu_series_child(col, 0);
    if (!lo || !rows) {
        if (rows) dftu_series_free(rows);
        return out;
    }
    dftu_series* value = dftu_series_child(rows, 0);
    dftu_series* count = dftu_series_child(rows, 1);
    if (value && count)
        for (std::int32_t i = lo[r]; i < lo[r + 1]; ++i)
            out.emplace_back(str_at(value, i), num_at(count, i));
    if (value) dftu_series_free(value);
    if (count) dftu_series_free(count);
    dftu_series_free(rows);
    return out;
}

// Group rows come back in accumulate order, not key order, so every assertion
// looks its group up by key.
std::int64_t row_of(const dftu_series* keycol, dstd::StringView key) {
    for (std::int64_t r = 0; r < dftu_series_length(keycol); ++r)
        if (str_at(keycol, r) == key) return r;
    return -1;
}

// The columnar seam materializes cat/name/pid/tid/ts/dur, so every op's value
// and `by` column comes straight off the batch frame.
// Two worker slices over one dataset, so every case below also exercises the
// cross-slice merge. POSIX/pid 1: (ts, dur) = (1,10) (2,20) (3,30), an exact
// line dur = 10*ts. STDIO/pid 2: (1,5) (2,7), the line dur = 2*ts + 3.
dstd::Vector<dstd::Vector<trace::views::detail::FoldEvent>> sample_slices(
    dstd::StringIntern& intern) {
    return {
        {make_event(intern, "POSIX", "read", 1, 100, 1, 10),
         make_event(intern, "POSIX", "write", 1, 200, 2, 20),
         make_event(intern, "STDIO", "open", 2, 50, 1, 5)},
        {make_event(intern, "POSIX", "read", 1, 300, 3, 30),
         make_event(intern, "STDIO", "close", 2, 70, 2, 7)},
    };
}

// Two slices (two workers), each one batch.
dstd::Vector<dstd::Vector<trace::views::detail::FoldEvent>> by_cat_slices(
    dstd::StringIntern& intern) {
    return {
        {evt(intern, "POSIX", "read", 10), evt(intern, "POSIX", "write", 20),
         evt(intern, "STDIO", "open", 5)},
        {evt(intern, "POSIX", "read", 30), evt(intern, "STDIO", "close", 7)},
    };
}

dftu_status no_columns(dftu_ctx*, void*, const dftu_dataframe*,
                       const dftu_plugin_host*) {
    return DFTU_OK;
}

// A keyed accumulator with two key columns and six aggregates.
dftu_status multi_key_columns(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                              const dftu_plugin_host* host) {
    plugins::Host h = plugins::detail::host_from_raw(host, ctx);
    const auto acc =
        h.agg("by_cat_pid", {"cat", "pid"},
              {plugins::agg::count("n"), plugins::agg::sum("dur", "sum_dur"),
               plugins::agg::min("dur", "min_dur"),
               plugins::agg::max("dur", "max_dur"),
               plugins::agg::mean("dur", "mean_dur"),
               plugins::agg::count_valid("dur", "n_dur")});
    return feed_agg(acc, df);
}

// Zero key columns: the scalar-handle case, one whole-scan row.
dftu_status scalar_columns(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                           const dftu_plugin_host* host) {
    plugins::Host h = plugins::detail::host_from_raw(host, ctx);
    const auto acc =
        h.agg("whole_scan", {},
              {plugins::agg::count("n"), plugins::agg::sum("dur", "sum_dur"),
               plugins::agg::min("dur", "min_dur"),
               plugins::agg::max("dur", "max_dur")});
    return feed_agg(acc, df);
}

// Every op appended after DFTU_AGG_COUNT_VALID, built as raw dftu_agg_col
// structs so the test binds the DFTU_AGG_* codes themselves. The two ARGMIN
// specs share the `dur` ordering column, so they must resolve to one row.
dftu_status appended_ops_columns(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                                 const dftu_plugin_host* host) {
    const dftu_agg_col specs[] = {
        {DFTU_AGG_ARGMIN, "name", "name_at_min", 0.0, "dur"},
        {DFTU_AGG_ARGMIN, "tid", "tid_at_min", 0.0, "dur"},
        {DFTU_AGG_BIT_OR, "tid", "tid_bits", 0.0, nullptr},
        {DFTU_AGG_DISTINCT, "name", "n_names", 1024.0, nullptr},
        {DFTU_AGG_LIST_SORTED, "name", "names_by_dur", 0.0, "dur"},
        {DFTU_AGG_TOPK, "name", "top2", 2.0, "dur"},
        {DFTU_AGG_BOTTOMK, "name", "bottom2", 2.0, "dur"},
        {DFTU_AGG_APPROX_TOPK, "name", "heavy", 64.0, nullptr},
        {DFTU_AGG_SAMPLE, "name", "name_sample", 16.0, nullptr},
        {DFTU_AGG_CORR, "dur", "corr", 0.0, "ts"},
        {DFTU_AGG_COVAR_POP, "dur", "covar_pop", 0.0, "ts"},
        {DFTU_AGG_COVAR_SAMP, "dur", "covar_samp", 0.0, "ts"},
        {DFTU_AGG_REGR_SLOPE, "dur", "slope", 0.0, "ts"},
        {DFTU_AGG_REGR_INTERCEPT, "dur", "intercept", 0.0, "ts"},
        {DFTU_AGG_REGR_R2, "dur", "r2", 0.0, "ts"},
    };
    return accumulate_raw(ctx, host, "appended_ops", "cat", specs, df);
}

// What the consumer plugin below saw when it read the producer's accumulator.
std::int64_t g_seen_rows = -1;
double g_seen_sum = -1.0;
bool g_unknown_is_null = false;

dftu_status read_other_agg(dftu_ctx* ctx, void*, const dftu_plugin_host* host,
                           dftu_task**) {
    plugins::Host h = plugins::detail::host_from_raw(host, ctx);
    const dstd::Result<plugins::OwnedDataFrame> other =
        h.agg_result("whole_scan");
    if (!other.has_value()) return plugins::status_of(other.error());
    if (other->get()) {
        g_seen_rows = dftu_dataframe_num_rows(other->get());
        if (dftu_series* s = dftu_dataframe_column(other->get(), "sum_dur")) {
            g_seen_sum = num_at(s, 0);
            dftu_series_free(s);
        }
    }
    const dstd::Result<plugins::OwnedDataFrame> unknown =
        h.agg_result("no_such_accumulator");
    if (!unknown.has_value()) return plugins::status_of(unknown.error());
    g_unknown_is_null = unknown->get() == nullptr;
    return DFTU_OK;
}

using FoldSlices =
    dstd::Span<const dstd::Vector<trace::views::detail::FoldEvent>>;

// Folds `slices` through `p`, finalizes, and returns the frame published as
// `name`, which must have `rows` rows. `named` owns the frame.
dftu_dataframe* run_to_frame(dftu_plugin& p, dstd::StringIntern& intern,
                             plugins::NamedResultRegistry& named,
                             FoldSlices slices, dstd::StringView name,
                             std::int64_t rows) {
    plugins::host::PluginFold master(&p, intern, nullptr, &named);
    run_slices(master, slices);
    finalize_now(master);
    dftu_dataframe* out = require_frame(named, name);
    REQUIRE(dftu_dataframe_num_rows(out) == rows);
    return out;
}

// Column `value` by the string key column `key`.
dstd::Map<dstd::String, double> num_by_key(SeriesCols& cols,
                                           dstd::CStringView key,
                                           dstd::CStringView value) {
    dstd::Map<dstd::String, double> out;
    for (std::int64_t r = 0; r < dftu_series_length(cols[key]); ++r)
        out[str_at(cols[key], r)] = num_at(cols[value], r);
    return out;
}

// Pct is a mergeable DDSketch quantile: near the true median of POSIX durs
// {10, 20, 30} (relative accuracy, not exact), inside the range of STDIO's
// {5, 7}.
void check_by_cat_p50(dstd::Map<dstd::String, double>& p50) {
    CHECK(p50["POSIX"] == doctest::Approx(20.0).epsilon(0.05));
    CHECK(p50["STDIO"] >= 5.0);
    CHECK(p50["STDIO"] <= 7.0);
}

// One numeric cell per key of the POSIX/STDIO frames.
void check_num_pair(SeriesCols& cols, dstd::CStringView name,
                    std::int64_t posix, double posix_want, std::int64_t stdio,
                    double stdio_want) {
    INFO("column " << name.c_str());
    CHECK(num_at(cols[name], posix) == doctest::Approx(posix_want));
    CHECK(num_at(cols[name], stdio) == doctest::Approx(stdio_want));
}

// One list cell per key of the POSIX/STDIO frames.
void check_list_pair(SeriesCols& cols, dstd::CStringView name,
                     std::int64_t posix, dstd::Vector<dstd::String> posix_want,
                     std::int64_t stdio,
                     dstd::Vector<dstd::String> stdio_want) {
    INFO("column " << name.c_str());
    CHECK(list_at(cols[name], posix) == posix_want);
    CHECK(list_at(cols[name], stdio) == stdio_want);
}

}  // namespace

TEST_CASE("DFTU_SVC_AGG: cross-batch grouped aggregation, engine-backed") {
    dstd::StringIntern intern;
    dftu_plugin p = stateless_plugin(agg_on_batch);
    plugins::NamedResultRegistry named;
    dftu_dataframe* out =
        run_to_frame(p, intern, named, by_cat_slices(intern), "by_cat", 2);

    SeriesCols cols(out, {"cat", "sum_dur", "p50_dur", "names"});

    dstd::Map<dstd::String, double> got_sum =
        num_by_key(cols, "cat", "sum_dur");
    dstd::Map<dstd::String, double> got_p50 =
        num_by_key(cols, "cat", "p50_dur");
    dstd::Map<dstd::String, dstd::String> got_names;
    for (std::int64_t r = 0; r < dftu_dataframe_num_rows(out); ++r)
        got_names[str_at(cols["cat"], r)] = str_at(cols["names"], r);

    // Sums are exact across the merged slices.
    CHECK(got_sum["POSIX"] == doctest::Approx(60.0));  // 10 + 20 + 30
    CHECK(got_sum["STDIO"] == doctest::Approx(12.0));  // 5 + 7

    check_by_cat_p50(got_p50);

    // SetUnion is the distinct value set the map path could not express.
    CHECK(got_names["POSIX"].find("read") != dstd::String::npos);
    CHECK(got_names["POSIX"].find("write") != dstd::String::npos);
    CHECK(got_names["STDIO"].find("open") != dstd::String::npos);
    CHECK(got_names["STDIO"].find("close") != dstd::String::npos);

    // Parity: the same grouped sum via the dftu_series_group_by primitive,
    // over the concatenated rows.
    const char* cats[] = {"POSIX", "POSIX", "STDIO", "POSIX", "STDIO"};
    const std::uint64_t durs[] = {10, 20, 5, 30, 7};
    dstd::Vector<std::int32_t> offs;
    dstd::String blob;
    offs.push_back(0);
    for (const char* c : cats) {
        blob += c;
        offs.push_back(static_cast<std::int32_t>(blob.size()));
    }
    dftu_series* keycol = dftu_series_new_string(DFTU_TYPE_STRING, offs.data(),
                                                 blob.data(), 5, nullptr);
    dftu_series* valcol =
        dftu_series_new_flat(DFTU_TYPE_UINT64, durs, 5, nullptr);
    dftu_series* gk = nullptr;
    dftu_series* gv[1] = {nullptr};
    std::int32_t nout =
        dftu_series_group_by(keycol, valcol, DFTU_REDUCE_SUM, &gk, gv, 1);
    REQUIRE(nout == 1);
    REQUIRE(gk);
    REQUIRE(gv[0]);
    dstd::Map<dstd::String, double> ref_sum;
    for (std::int64_t r = 0; r < dftu_series_length(gk); ++r)
        ref_sum[str_at(gk, r)] = num_at(gv[0], r);
    CHECK(ref_sum["POSIX"] == doctest::Approx(got_sum["POSIX"]));
    CHECK(ref_sum["STDIO"] == doctest::Approx(got_sum["STDIO"]));

    dftu_series_free(keycol);
    dftu_series_free(valcol);
    dftu_series_free(gk);
    dftu_series_free(gv[0]);
}

TEST_CASE(
    "agg:: factories build the same dftu_agg_col wire fields as the raw "
    "builder") {
    const plugins::AggCol mean_c = plugins::agg::mean("dur", "mean_dur");
    const dftu_agg_col mean_raw = plugins::detail::agg_col_raw(mean_c);
    CHECK(mean_raw.op == DFTU_AGG_MEAN);
    CHECK(dstd::String(mean_raw.value) == "dur");
    CHECK(dstd::String(mean_raw.out) == "mean_dur");
    CHECK(mean_raw.by == nullptr);

    const dftu_agg_col pct_raw =
        plugins::detail::agg_col_raw(plugins::agg::pct("dur", "p50_dur", 0.5));
    CHECK(pct_raw.op == DFTU_AGG_PCT);
    CHECK(dstd::String(pct_raw.value) == "dur");
    CHECK(pct_raw.param == doctest::Approx(0.5));
    CHECK(pct_raw.by == nullptr);

    const dftu_agg_col count_raw =
        plugins::detail::agg_col_raw(plugins::agg::count("n"));
    CHECK(count_raw.op == DFTU_AGG_COUNT);
    CHECK(count_raw.value == nullptr);
    CHECK(dstd::String(count_raw.out) == "n");

    const dftu_agg_col argmax_raw = plugins::detail::agg_col_raw(
        plugins::agg::argmax("name", "name_at_max", "dur"));
    CHECK(argmax_raw.op == DFTU_AGG_ARGMAX);
    CHECK(dstd::String(argmax_raw.value) == "name");
    CHECK(dstd::String(argmax_raw.by) == "dur");

    const dftu_agg_col busy_raw = plugins::detail::agg_col_raw(
        plugins::agg::busy("ts", "dur", "busy_us", 2.0));
    CHECK(busy_raw.op == DFTU_AGG_BUSY);
    CHECK(dstd::String(busy_raw.value) == "ts");
    CHECK(dstd::String(busy_raw.by) == "dur");
    CHECK(busy_raw.param == doctest::Approx(2.0));
}

TEST_CASE(
    "agg:: factories through Host::agg accumulate the same as raw dftu_agg_col "
    "specs") {
    dstd::StringIntern intern;
    dftu_plugin p = stateless_plugin(agg_factory_on_batch);
    plugins::NamedResultRegistry named;
    dftu_dataframe* out = run_to_frame(p, intern, named, by_cat_slices(intern),
                                       "by_cat_factory", 2);

    SeriesCols cols(out, {"cat", "mean_dur", "p50_dur"});

    dstd::Map<dstd::String, double> got_mean =
        num_by_key(cols, "cat", "mean_dur");
    dstd::Map<dstd::String, double> got_p50 =
        num_by_key(cols, "cat", "p50_dur");

    // POSIX: durs {10, 20, 30}; STDIO: durs {5, 7}.
    CHECK(got_mean["POSIX"] == doctest::Approx(20.0));
    CHECK(got_mean["STDIO"] == doctest::Approx(6.0));
    check_by_cat_p50(got_p50);
}

TEST_CASE("DFTU_SVC_AGG: several key columns and several aggregates") {
    dstd::StringIntern intern;
    dftu_plugin p = stateless_plugin(multi_key_columns);
    plugins::NamedResultRegistry named;
    dftu_dataframe* out =
        run_to_frame(p, intern, named, sample_slices(intern), "by_cat_pid", 2);

    SeriesCols cols(out, {"cat", "pid", "n", "sum_dur", "min_dur", "max_dur",
                          "mean_dur", "n_dur"});

    // The second key column carries its own value, not a flattened composite.
    const std::int64_t posix = row_of(cols["cat"], "POSIX");
    const std::int64_t stdio = row_of(cols["cat"], "STDIO");
    REQUIRE(posix >= 0);
    REQUIRE(stdio >= 0);
    CHECK(num_at(cols["pid"], posix) == doctest::Approx(1.0));
    CHECK(num_at(cols["pid"], stdio) == doctest::Approx(2.0));

    // Per key: n, sum, min, max, mean, n_dur.
    const struct {
        std::int64_t row;
        const char* name;
        double want[6];
    } rows[] = {{posix, "POSIX", {3.0, 60.0, 10.0, 30.0, 20.0, 3.0}},
                {stdio, "STDIO", {2.0, 12.0, 5.0, 7.0, 6.0, 2.0}}};
    const char* const names[] = {"n",       "sum_dur",  "min_dur",
                                 "max_dur", "mean_dur", "n_dur"};
    for (const auto& row : rows) {
        for (int i = 0; i < 6; ++i) {
            INFO(row.name << " " << names[i]);
            CHECK(num_at(cols[names[i]], row.row) ==
                  doctest::Approx(row.want[i]));
        }
    }
}

TEST_CASE("DFTU_SVC_AGG: a zero-key accumulator is one whole-scan row") {
    dstd::StringIntern intern;
    dftu_plugin p = stateless_plugin(scalar_columns);
    plugins::NamedResultRegistry named;
    dftu_dataframe* out =
        run_to_frame(p, intern, named, sample_slices(intern), "whole_scan", 1);

    SeriesCols cols(out, {"n", "sum_dur", "min_dur", "max_dur"});

    // Both slices' five rows reduced to a single group.
    CHECK(num_at(cols["n"], 0) == doctest::Approx(5.0));
    CHECK(num_at(cols["sum_dur"], 0) == doctest::Approx(72.0));
    CHECK(num_at(cols["min_dur"], 0) == doctest::Approx(5.0));
    CHECK(num_at(cols["max_dur"], 0) == doctest::Approx(30.0));
}

TEST_CASE("DFTU_SVC_AGG: the appended op codes reduce across merged slices") {
    dstd::StringIntern intern;
    dftu_plugin p = stateless_plugin(appended_ops_columns);
    plugins::NamedResultRegistry named;
    dftu_dataframe* out = run_to_frame(p, intern, named, sample_slices(intern),
                                       "appended_ops", 2);

    SeriesCols cols(
        out, {"cat", "name_at_min", "tid_at_min", "tid_bits", "n_names",
              "names_by_dur", "top2", "bottom2", "heavy", "name_sample", "corr",
              "covar_pop", "covar_samp", "slope", "intercept", "r2"});
    const std::int64_t posix = row_of(cols["cat"], "POSIX");
    const std::int64_t stdio = row_of(cols["cat"], "STDIO");
    REQUIRE(posix >= 0);
    REQUIRE(stdio >= 0);

    // ARGMIN: the String repr of `value` at the row minimizing `by`.
    CHECK(str_at(cols["name_at_min"], posix) == "read");  // dur 10
    CHECK(str_at(cols["name_at_min"], stdio) == "open");  // dur 5
    // Both ARGMIN specs share the `dur` ordering column, so they report the
    // SAME row: POSIX's dur-10 row is (read, tid 100), never the other "read"
    // row at tid 300.
    CHECK(str_at(cols["tid_at_min"], posix) == "100");
    CHECK(str_at(cols["tid_at_min"], stdio) == "50");

    // BIT_OR reads `value` as u64: 100|200|300 and 50|70.
    check_num_pair(cols, "tid_bits", posix, 492.0, stdio, 118.0);

    // DISTINCT is a KMV estimate, exact below k: {read, write} and
    // {open, close}.
    check_num_pair(cols, "n_names", posix, 2.0, stdio, 2.0);

    // LIST_SORTED keeps every repr ordered by `by` ascending, duplicates
    // included.
    check_list_pair(cols, "names_by_dur", posix, {"read", "write", "read"},
                    stdio, {"open", "close"});

    // TOPK is descending by `by`, BOTTOMK ascending, both capped at k = 2.
    check_list_pair(cols, "top2", posix, {"read", "write"}, stdio,
                    {"close", "open"});
    check_list_pair(cols, "bottom2", posix, {"read", "write"}, stdio,
                    {"open", "close"});

    // APPROX_TOPK is exact while the distinct count stays under the counter
    // capacity; POSIX saw "read" twice and "write" once.
    const auto posix_heavy = heavy_at(cols["heavy"], posix);
    REQUIRE(posix_heavy.size() == 2);
    CHECK(posix_heavy[0].first == "read");
    CHECK(posix_heavy[0].second == doctest::Approx(2.0));
    CHECK(posix_heavy[1].first == "write");
    CHECK(posix_heavy[1].second == doctest::Approx(1.0));
    CHECK(heavy_at(cols["heavy"], stdio).size() == 2);

    // SAMPLE is the sorted distinct repr set once k exceeds the distinct count.
    check_list_pair(cols, "name_sample", posix, {"read", "write"}, stdio,
                    {"close", "open"});

    // Co-moments over (x = ts, y = dur). POSIX is dur = 10*ts, STDIO is
    // dur = 2*ts + 3, so both correlate perfectly.
    check_num_pair(cols, "corr", posix, 1.0, stdio, 1.0);
    check_num_pair(cols, "covar_pop", posix, 20.0 / 3.0, stdio, 0.5);
    check_num_pair(cols, "covar_samp", posix, 10.0, stdio, 1.0);
    check_num_pair(cols, "slope", posix, 10.0, stdio, 2.0);
    check_num_pair(cols, "intercept", posix, 0.0, stdio, 3.0);
    check_num_pair(cols, "r2", posix, 1.0, stdio, 1.0);
}

TEST_CASE("DFTU_SVC_AGG: agg_result reads another plugin's merged result") {
    dstd::StringIntern intern;
    plugins::host::SharedResultRegistry shared;
    plugins::NamedResultRegistry named;

    dftu_plugin producer = stateless_plugin(scalar_columns);
    dftu_plugin consumer = stateless_plugin(no_columns, read_other_agg);
    plugins::host::PluginFold prod(&producer, intern, &shared, &named);
    plugins::host::PluginFold cons(&consumer, intern, &shared, &named);

    g_seen_rows = -1;
    g_seen_sum = -1.0;
    g_unknown_is_null = false;

    run_slices(prod, sample_slices(intern));
    // The producer must finalize first: that is when it publishes its merged
    // accumulators for a later plugin to read.
    finalize_now(prod);
    finalize_now(cons);

    CHECK(g_seen_rows == 1);
    CHECK(g_seen_sum == doctest::Approx(72.0));
    // An unknown name yields a null frame, not an empty one.
    CHECK(g_unknown_is_null);
}
