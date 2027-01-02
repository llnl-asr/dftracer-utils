// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/cache/rollup_store.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/views/aggfold.h>
#include <dftracer/utils/trace/views/compare_view.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/result_join.h>
#include <dftracer/utils/trace/views/view_agg_engine.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_executor.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/agg_parity_common.h>
#include <trace/views/groupmap_oracle.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <fstream>
#include <limits>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

namespace {

using test_view_common::full_scan_frame;

using aggparity::collect_engine_plan;
using aggparity::CountFold;
using aggparity::frames_equal;
using aggparity::hist_bins;
using aggparity::HistBin;

using namespace dftracer::utils::trace;

// Build the aggregation tier every build makes, so the chunk partials can
// answer without a scan.
void build_tier_index(dstd::PathView gz) {
    dftracer::utils::trace::index::IndexerOptions options;
    dftu_utils_test::ok(
        dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                {dstd::String(dstd::StringView(gz))}, options))
            .build());
}

// A trace with a numeric arg ("level") and overlapping durations, so one trace
// exercises numeric reductions, per-arg dyn, sketches (Pct/Hist), SetUnion, and
// occupancy at once. Two names per cat make SetUnion(name) non-trivial.
dstd::Path write_agg_trace(TestEnvironment& env) {
    dstd::Path pfw = env.dir() / "agg_parity.pfw";
    {
        dftu_utils_test::FileOut ofs(pfw);
        for (int i = 0; i < 30; ++i)
            ofs << R"({"ph":1,"name":")" << (i % 2 ? "pread" : "read")
                << R"(","cat":"POSIX","pid":1,"tid":1,"ts":)" << (1000 + i)
                << R"(,"dur":500,"args":{"level":)" << i << R"(}})" << "\n";
        for (int i = 0; i < 20; ++i)
            ofs << R"({"ph":1,"name":"fwrite","cat":"STDIO","pid":2,"tid":2,"ts":)"
                << (2000 + i * 5) << R"(,"dur":300,"args":{"level":)"
                << (100 + i) << R"(}})" << "\n";
    }
    dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
    return gz;
}

// The largest `busy` cell `f` holds. An occupancy answer taken from the tier
// would be zero here.
double max_busy(const dataframe::DataFrame& f) {
    double m = 0;
    for (std::int64_t r = 0; r < f.num_rows(); ++r)
        m = std::max(m, bnum(f, r, "busy"));
    return m;
}

struct MixedTrace {
    TestEnvironment env{200};
    dstd::Path gz;
    dstd::Path idx;

    // A view over the trace at its index.
    dftracer::utils::trace::views::View view() const {
        return dftracer::utils::trace::views::View::from_file(gz, idx);
    }

    MixedTrace(int posix_n, int stdio_n) {
        REQUIRE(env.is_valid());
        gz = create_mixed_trace(env, posix_n, stdio_n);
        idx = determine_index_path(gz);
    }
};

dstd::Map<dstd::String, double> group_counts(dstd::PathView gz,
                                             dstd::PathView idx,
                                             dstd::StringView col,
                                             const GroupKey& gk) {
    dataframe::DataFrame b =
        dftu_utils_test::ok(View::from_file(dstd::Path(gz), dstd::Path(idx))
                                .group_by({gk})
                                .agg({{AggOp::Count, "", "n"}})
                                .collect()
                                .get());
    dstd::Map<dstd::String, double> m =
        test_view_common::number_by_key(b, col, "n");
    return m;
}

struct CounterShardLines {
    dstd::Vector<dstd::String> merged;
    dstd::Vector<dstd::String> single;
};

// Two counter shards aggregated alone and merged, and both at once, as
// sorted lines.
CounterShardLines counter_shard_lines(TestEnvironment& env) {
    dstd::Path a = create_counter_file(env, "a", {40, 40});
    dstd::Path b = create_counter_file(env, "b", {80, 80});
    dstd::Path ia = determine_index_path(a);
    dstd::Path ib = determine_index_path(b);
    auto view = [](dstd::Vector<ViewFile> files) {
        return View::from_files(std::move(files))
            .phase(Phase::Counters)
            .group_by({GroupKey::name()})
            .agg_numeric_args();
    };
    dstd::String pa = dftu_utils_test::ok(
        view({{a, ia}}).aggregate_partial().collect().get());
    dstd::String pb = dftu_utils_test::ok(
        view({{b, ib}}).aggregate_partial().collect().get());
    StringSink merged;
    dftu_utils_test::ok(view({}).merge_counter_partials(
        test_view_common::partial_views(pa, pb), merged));
    StringSink single;
    dftu_utils_test::ok(view({{a, ia}, {b, ib}}).sink_counters(single).get());
    CounterShardLines out{merged.lines(), single.lines()};
    std::sort(out.merged.begin(), out.merged.end());
    std::sort(out.single.begin(), out.single.end());
    return out;
}

}  // namespace

TEST_SUITE("View") {
    TEST_CASE(
        "View - sort_by/topk match the vec kernels applied post-collect") {
        MixedTrace mixed(30, 20);  // posix=30, stdio=20
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;
        auto make = [&] {
            return View::from_file(dstd::Path(gz), dstd::Path(idx))
                .group_by({GroupKey::cat()})
                .agg({{AggOp::Count, "", "n"}});
        };

        dataframe::DataFrame base = dftu_utils_test::ok(make().collect().get());

        // sort_by(n desc): the View plan must equal dataframe::sort_by on the
        // batch.
        dataframe::DataFrame on_view =
            dftu_utils_test::ok(make().sort_by("n", true).collect().get());
        dataframe::DataFrame on_vec =
            dftu_utils_test::ok(dataframe::sort_by(base, "n", true));
        REQUIRE(on_view.num_rows() == on_vec.num_rows());
        for (std::int64_t i = 0; i < on_view.num_rows(); ++i) {
            CHECK(bnum(on_view, i, "n") == bnum(on_vec, i, "n"));
            CHECK(bstr(on_view, i, "cat") == bstr(on_vec, i, "cat"));
        }
        CHECK(bnum(on_view, 0, "n") == 30);  // posix first, descending

        // topk(n, 1): the single largest-count group.
        dataframe::DataFrame tk_view =
            dftu_utils_test::ok(make().topk("n", 1).collect().get());
        dataframe::DataFrame tk_vec =
            dftu_utils_test::ok(dataframe::topk(base, "n", 1, true));
        REQUIRE(tk_view.num_rows() == 1);
        CHECK(bnum(tk_view, 0, "n") == bnum(tk_vec, 0, "n"));
        CHECK(bstr(tk_view, 0, "cat") == "posix");
    }

    TEST_CASE(
        "View - session collect applies each branch's full plan over one "
        "scan") {
        MixedTrace mixed(30, 20);  // posix=30, stdio=20
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;
        View base = View::from_file(dstd::Path(gz), dstd::Path(idx));

        auto run = base.session();
        auto a = run.collect(base.group_by({GroupKey::cat()})
                                 .agg({{AggOp::Count, "", "n"}})
                                 .sort_by("n", true)
                                 .lazy());
        auto b = run.collect(
            base.filter(Query::from_string(R"(cat == "POSIX")").value())
                .group_by({GroupKey::cat()})
                .agg({{AggOp::Count, "", "n"}})
                .lazy());
        dftu_utils_test::ok(run.execute().get());

        REQUIRE(a->num_rows() == 2);
        CHECK(bstr(*a, 0, "cat") == "posix");  // count desc: 30 before 20
        CHECK(bnum(*a, 0, "n") == 30);
        CHECK(bnum(*a, 1, "n") == 20);

        REQUIRE(b->num_rows() == 1);  // per-branch filter is independent
        CHECK(bstr(*b, 0, "cat") == "posix");
        CHECK(bnum(*b, 0, "n") == 30);
    }

    TEST_CASE(
        "View - session fold factory rides the shared scan with a collect") {
        MixedTrace mixed(30, 20);  // 50 events
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;
        View base = View::from_file(dstd::Path(gz), dstd::Path(idx));

        auto total = dstd::make_shared<std::atomic<std::uint64_t>>(0);
        dataframe::LazyResult<dataframe::DataFrame> plan =
            base.branch<dataframe::DataFrame>([total](ViewSession& s) {
                s.attach_fold_factory(
                    [total](dstd::StringIntern&)
                        -> dstd::UniquePtr<
                            dftracer::utils::trace::views::detail::Fold> {
                        return dstd::make_unique<CountFold>(total);
                    },
                    []() { return dstd::Result<void>{}; });
                return s.collect({GroupKey::cat()}, {{AggOp::Count, "", "n"}});
            });
        dataframe::DataFrame cat = dftu_utils_test::ok(plan.collect().get());

        // The factory fold counted every event over the same scan the collect
        // aggregated (posix 30 + stdio 20).
        CHECK(total->load() == 50);
        REQUIRE(cat.num_rows() == 2);
    }

    TEST_CASE("View - attached folds read the events that one of them wants") {
        MixedTrace mixed(30, 20);
        const View base = View::from_file(mixed.gz, mixed.idx);
        using Wants = dstd::SharedPtr<const Query>;
        const auto filter = [](dstd::StringView text) {
            return Wants(dstd::make_shared<const Query>(
                Query::from_string(text).value()));
        };
        const Wants posix = filter(R"(cat == "POSIX")");
        using Counts = dstd::Pair<std::uint64_t, std::uint64_t>;
        // The events that reach each of two folds that ride one scan.
        const auto seen = [&](const Wants& first, const Wants& second) {
            dstd::Vector<dstd::SharedPtr<std::atomic<std::uint64_t>>> totals;
            dstd::Vector<dataframe::LazyFrame> plans;
            for (const Wants& wants : {first, second}) {
                auto total = dstd::make_shared<std::atomic<std::uint64_t>>(0);
                plans.push_back(base.branch([total, wants](ViewSession& s) {
                    s.attach_fold_factory(
                        [total](dstd::StringIntern&)
                            -> dstd::UniquePtr<trace::views::detail::Fold> {
                            return dstd::make_unique<CountFold>(total);
                        },
                        []() { return dstd::Result<void>{}; }, wants);
                    return dstd::Function<void(const ExportStats&)>(
                        [](const ExportStats&) {});
                }));
                totals.push_back(std::move(total));
            }
            dftu_utils_test::ok(
                default_runtime().block_on(dataframe::collect_all(plans)));
            return Counts(totals[0]->load(), totals[1]->load());
        };
        CHECK(seen(posix, posix) == Counts(30, 30));
        CHECK(seen(posix, filter(R"(cat == "POSIX")")) == Counts(30, 30));
        CHECK(seen(posix, filter(R"(cat == "NONE")")) == Counts(30, 30));
        CHECK(seen(posix, filter(R"(cat == "STDIO")")) == Counts(50, 50));
        CHECK(seen(posix, nullptr) == Counts(50, 50));
        CHECK(seen(nullptr, posix) == Counts(50, 50));
        // One text, and only the second filter keeps the events.
        const auto joined = [](dstd::StringView text) {
            return Wants(dstd::make_shared<const Query>(
                duql::conjoin(Query::from_string(text).value(),
                              Query::from_string("dur >= 0").value())));
        };
        const Wants computed = joined("xs[(0)] is missing");
        const Wants plain = joined("xs[0] is missing");
        REQUIRE(computed->source() == plain->source());
        CHECK(seen(computed, computed) == Counts(0, 0));
        CHECK(seen(plain, plain) == Counts(50, 50));
        CHECK(seen(computed, plain) == Counts(50, 50));
    }

    TEST_CASE(
        "View - session join/compare combine two branches over the one scan") {
        MixedTrace mixed(30, 20);  // posix=30, stdio=20
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;
        View base = View::from_file(dstd::Path(gz), dstd::Path(idx));
        Query posix = Query::from_string(R"(cat == "POSIX")").value();
        auto by_cat = [] { return dstd::Vector<GroupKey>{GroupKey::cat()}; };
        auto count = [] {
            return dstd::Vector<AggSpec>{{AggOp::Count, "", "n"}};
        };

        auto j = dstd::make_shared<dataframe::DataFrame>();
        auto c = dstd::make_shared<dataframe::DataFrame>();
        dataframe::LazyFrame plan = base.branch([=](ViewSession& s) {
            auto a = s.collect(by_cat(), count());
            auto b = s.collect(posix, by_cat(), count());
            auto jh = s.join(a, b, JoinType::Inner);  // n_key inferred (1)
            auto ch = s.compare(a, b);
            return dstd::Function<void(const ExportStats&)>(
                [j, c, jh, ch](const ExportStats&) {
                    *j = std::move(jh.get());
                    *c = std::move(ch.get());
                });
        });
        dftu_utils_test::ok(plan.collect().get());

        // Reference: collect both branches standalone, combine with the same
        // primitives the session ops wrap. The session must match exactly.
        auto ra =
            dftu_utils_test::ok(View::from_file(dstd::Path(gz), dstd::Path(idx))
                                    .group_by(by_cat())
                                    .agg(count())
                                    .collect()
                                    .get());
        auto rb =
            dftu_utils_test::ok(View::from_file(dstd::Path(gz), dstd::Path(idx))
                                    .filter(posix)
                                    .group_by(by_cat())
                                    .agg(count())
                                    .collect()
                                    .get());
        auto rj = dftu_utils_test::ok(join_batches(ra, rb, 1, JoinType::Inner));
        auto rc = dftu_utils_test::ok(
            trace::views::CompareView::compare_batches(ra, rb, 1));

        // INNER join keeps only cat=posix (b is posix-only).
        REQUIRE(j->num_rows() == rj.num_rows());
        REQUIRE(j->num_rows() == 1);
        CHECK(bstr(*j, 0, "cat") == "posix");
        CHECK(bnum(*j, 0, "l_n") == 30);
        CHECK(bnum(*j, 0, "r_n") == 30);

        // compare is a FULL join with delta_/pct_ appended: both cats present.
        REQUIRE(c->num_rows() == rc.num_rows());
        REQUIRE(c->num_rows() == 2);
        CHECK(bcol(*c, "delta_n") >= 0);
        CHECK(bcol(*c, "pct_n") >= 0);
    }

    TEST_CASE("View - session join rejects a foreign handle") {
        MixedTrace mixed(30, 20);
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;
        View base = View::from_file(dstd::Path(gz), dstd::Path(idx));

        auto foreign = dstd::make_shared<Deferred<dataframe::DataFrame>>();
        dataframe::LazyResult<dataframe::DataFrame> other =
            base.branch<dataframe::DataFrame>([foreign](ViewSession& s) {
                *foreign =
                    s.collect({GroupKey::cat()}, {{AggOp::Count, "", "n"}});
                return *foreign;
            });
        dftu_utils_test::ok(other.collect().get());
        dataframe::LazyResult<dataframe::DataFrame> joined =
            base.branch<dataframe::DataFrame>([foreign](ViewSession& s) {
                auto a =
                    s.collect({GroupKey::cat()}, {{AggOp::Count, "", "n"}});
                return s.join(a, *foreign, JoinType::Inner);
            });
        const auto refused = joined.collect().get();
        REQUIRE_FALSE(refused.has_value());
        CHECK(dstd::StringView(refused.error().c_str())
                  .find("both handles must be collect() results") !=
              dstd::StringView::npos);
    }

    TEST_CASE("View - agg accepts unified F field expressions") {
        const auto& F = dataframe::field::F;
        MixedTrace mixed(30, 20);
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;

        // Named field aggregates lower to the matching AggSpec, so the F form
        // and the AggSpec form produce the same table (same default col names).
        auto by_expr = dftu_utils_test::ok(
            View::from_file(dstd::Path(gz), dstd::Path(idx))
                .group_by({GroupKey::cat()})
                .agg(dstd::Vector<dataframe::field::FieldAggExpr>{
                    F("dur").sum(), F("dur").mean(), F.any.count()})
                .collect()
                .get());
        auto by_spec = dftu_utils_test::ok(
            View::from_file(dstd::Path(gz), idx)
                .group_by({GroupKey::cat()})
                .agg(
                    {{AggOp::Sum, "dur"}, {AggOp::Mean, "dur"}, {AggOp::Count}})
                .collect()
                .get());
        REQUIRE(by_expr.num_rows() == by_spec.num_rows());
        REQUIRE(bhas(by_expr, "sum_dur"));
        REQUIRE(bhas(by_expr, "mean_dur"));
        REQUIRE(bhas(by_expr, "count"));
        dstd::Map<dstd::String, std::array<double, 3>> em, sm;
        for (std::int64_t i = 0; i < by_expr.num_rows(); ++i)
            em[bstr(by_expr, i, "cat")] = {bnum(by_expr, i, "sum_dur"),
                                           bnum(by_expr, i, "mean_dur"),
                                           bnum(by_expr, i, "count")};
        for (std::int64_t i = 0; i < by_spec.num_rows(); ++i)
            sm[bstr(by_spec, i, "cat")] = {bnum(by_spec, i, "sum_dur"),
                                           bnum(by_spec, i, "mean_dur"),
                                           bnum(by_spec, i, "count")};
        CHECK(em == sm);
    }

    TEST_CASE("View - an integer sum that overflows is null") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path pfw = env.dir() / "overflow.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            auto event = [&](dstd::StringView name, int ts, std::uint64_t dur) {
                ofs << R"({"ph":1,"name":")" << name
                    << R"(","cat":"POSIX","pid":1,"tid":1,"ts":)" << ts
                    << R"(,"dur":)" << dur << R"(,"args":{}})" << "\n";
            };
            const std::uint64_t big = std::numeric_limits<std::int64_t>::max();
            for (int i = 0; i < 3; ++i) event("big", 1000 + i, big);
            event("ok", 2000, 5);
            event("ok", 2001, 7);
        }
        const dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        const dstd::Path idx = determine_index_path(gz);
        auto out = dftu_utils_test::ok(View::from_file(gz, idx)
                                           .group_by({GroupKey::name()})
                                           .agg({{AggOp::Sum, "dur", "t"}})
                                           .collect()
                                           .get());
        REQUIRE(out.num_rows() == 2);
        const dataframe::Series t = out.column("t").materialize();
        CHECK(t.type() == dataframe::TypeId::Uint64);
        for (std::int64_t i = 0; i < out.num_rows(); ++i) {
            CAPTURE(bstr(out, i, "name"));
            if (bstr(out, i, "name") == "big") {
                CHECK(t.is_null(i));
            } else {
                REQUIRE_FALSE(t.is_null(i));
                CHECK(bnum(out, i, "t") == 12);
            }
        }
    }

    TEST_CASE("View - F.any wildcard aggregates numeric args (mean)") {
        const auto& F = dataframe::field::F;
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Two cats, each with a numeric arg "level"; mean over the wildcard
        // path must match the mean the AggSpec form computes for that field.
        dstd::Path pfw = env.dir() / "args.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            for (int i = 0; i < 10; ++i)
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
                    << (1000 + i * 10) << R"(,"dur":5,"args":{"level":)" << i
                    << R"(}})" << "\n";
            for (int i = 0; i < 4; ++i)
                ofs << R"({"ph":1,"name":"seek","cat":"STDIO","pid":1,"tid":1,"ts":)"
                    << (5000 + i * 10) << R"(,"dur":5,"args":{"level":)"
                    << (100 + i) << R"(}})" << "\n";
        }
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        dstd::Path idx = determine_index_path(gz);

        auto any = dftu_utils_test::ok(
            View::from_file(gz, idx)
                .group_by({GroupKey::cat()})
                .agg(dstd::Vector<dataframe::field::FieldAggExpr>{
                    F.any.mean(), F.any.count()})
                .collect()
                .get());
        REQUIRE(
            bhas(any, "level"));  // discovered numeric arg -> per-group mean
        REQUIRE(bhas(any, "count"));
        dstd::Map<dstd::String, double> level, count;
        for (std::int64_t i = 0; i < any.num_rows(); ++i) {
            level[bstr(any, i, "cat")] = bnum(any, i, "level");
            count[bstr(any, i, "cat")] = bnum(any, i, "count");
        }
        CHECK(count["posix"] == 10);
        CHECK(count["stdio"] == 4);
        CHECK(level["posix"] == doctest::Approx(4.5));    // mean 0..9
        CHECK(level["stdio"] == doctest::Approx(101.5));  // mean 100..103

        // F.any.sum() applies a sum to every numeric arg (one sum_<arg>).
        auto anysum = dftu_utils_test::ok(
            View::from_file(gz, idx)
                .group_by({GroupKey::cat()})
                .agg(dstd::Vector<dataframe::field::FieldAggExpr>{F.any.sum()})
                .collect()
                .get());
        REQUIRE(bhas(anysum, "sum_level"));
        dstd::Map<dstd::String, double> slevel =
            test_view_common::number_by_key(anysum, "cat", "sum_level");
        CHECK(slevel["posix"] == doctest::Approx(45));   // sum 0..9
        CHECK(slevel["stdio"] == doctest::Approx(406));  // sum 100..103

        // A per-arg percentile collects a per-arg sketch (p90 of posix level
        // 0..9 is ~9; DDSketch is approximate, so allow a small band).
        auto anypct = dftu_utils_test::ok(
            View::from_file(gz, idx)
                .group_by({GroupKey::cat()})
                .agg_numeric_args({AggSpec(AggOp::Pct, "", "p90", "", 0.9)})
                .collect()
                .get());
        REQUIRE(bhas(anypct, "p90_level"));
        dstd::Map<dstd::String, double> plevel =
            test_view_common::number_by_key(anypct, "cat", "p90_level");
        CHECK(plevel["posix"] >= 7.0);
        CHECK(plevel["posix"] <= 9.0);

        // An op with no per-arg support (Hist) is still rejected on the dyn
        // path (only FieldStat/sketch-derivable reductions are allowed).
        dftu_utils_test::expect_error(
            View::from_file(gz, idx)
                .group_by({GroupKey::cat()})
                .agg_numeric_args({AggSpec(AggOp::Hist, "level")})
                .status(),
            dftracer::utils::common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("View - set_union collects distinct field values per group") {
        MixedTrace mixed(30, 20);  // read/POSIX, fwrite/STDIO

        // Per-cat distinct names: each cat has exactly one name here.
        auto t =
            dftu_utils_test::ok(mixed.view()
                                    .group_by({GroupKey::cat()})
                                    .agg({{AggOp::Count, "", "n"},
                                          {AggOp::SetUnion, "name", "names"}})
                                    .collect()
                                    .get());
        CHECK(bhas(t, "names"));
        dstd::Map<dstd::String, dstd::String> got =
            test_view_common::text_by_key(t, "cat", "names");
        CHECK(got["posix"] == "read");
        CHECK(got["stdio"] == "fwrite");

        // No grouping: one row unioning both names, sorted + SET_SEP-joined.
        auto whole =
            dftu_utils_test::ok(mixed.view()
                                    .agg({{AggOp::SetUnion, "name", "names"}})
                                    .collect()
                                    .get());
        REQUIRE(whole.num_rows() == 1);
        const dstd::String joined = bstr(whole, 0, "names");
        dstd::Set<dstd::String> vals;
        for (std::size_t s = 0, i = 0; i <= joined.size(); ++i)
            if (i == joined.size() || joined[i] == '\x1e') {
                vals.insert(joined.substr(s, i - s));
                s = i + 1;
            }
        CHECK(vals == dstd::Set<dstd::String>{"read", "fwrite"});

        // Distributed partial + merge preserves the union.
        dstd::String p =
            dftu_utils_test::ok((mixed.view()
                                     .agg({{AggOp::SetUnion, "name", "names"}})
                                     .aggregate_partial()
                                     .collect()
                                     .get()));
        auto merged = dftu_utils_test::ok(
            mixed.view()
                .agg({{AggOp::SetUnion, "name", "names"}})
                .merge_partials(test_view_common::partial_views(p)));
        REQUIRE(merged.num_rows() == 1);
        CHECK(bstr(merged, 0, "names") == joined);

        // Rollup round-trip: materialize persists the set, a repeat reads it
        // back.
        auto make = [&]() {
            return mixed.view()
                .group_by({GroupKey::cat()})
                .agg({{AggOp::SetUnion, "name", "names"}});
        };
        dftu_utils_test::ok(make().materialize().get());
        auto back = dftu_utils_test::ok(make().collect().get());
        dstd::Map<dstd::String, dstd::String> rb =
            test_view_common::text_by_key(back, "cat", "names");
        CHECK(rb["posix"] == "read");
        CHECK(rb["stdio"] == "fwrite");
    }

    TEST_CASE("View - export_counters out-of-core spill matches in-memory") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_bulk_counters(env, 400);
        dstd::Path idx = determine_index_path(gz);

        auto run = [&](std::uint64_t budget) {
            StringSink s;
            dftu_utils_test::ok(View::from_file(gz, idx)
                                    .phase(Phase::Counters)
                                    .group_by({GroupKey::name()})
                                    .agg_numeric_args()
                                    .memory_budget(budget)
                                    .sink_counters(s)
                                    .get());
            auto l = s.lines();
            std::sort(l.begin(), l.end());
            return l;
        };

        auto in_mem = run(0);       // pure in-memory
        auto spilled = run(1);      // budget 1 -> spill after every batch
        CHECK(in_mem.size() == 2);  // cpu, gpu
        CHECK(in_mem == spilled);   // spill + k-way merge == in-memory result

        // A large budget runs the spill path but only flushes the final run:
        // still identical output.
        StringSink sa;
        dftu_utils_test::ok(
            views::detail::scan::export_counters(
                views::detail::scan::memory_budget(
                    views::detail::scan::agg_numeric_args(
                        views::detail::scan::group_by(
                            views::detail::scan::phase(
                                views::detail::scan::from_file(gz, idx),
                                Phase::Counters),
                            {GroupKey::name()})),
                    std::uint64_t{1} << 30),
                sa)
                .get());
        auto autos = sa.lines();
        std::sort(autos.begin(), autos.end());
        CHECK(autos == in_mem);
    }

    TEST_CASE("View - Var/Std match closed-form and survive spill") {
        MixedTrace mixed(200, 0);
        // 200 POSIX events, dur = 10..209 (one cat group). Var/Std are the
        // SAMPLE convention (matches the dataframe engine and pandas): sample
        // variance of 200 consecutive ints is n(n+1)/12 = 200*201/12 = 3350;
        // mean 109.5.

        auto row = [&](std::uint64_t budget) {
            auto t = dftu_utils_test::ok(mixed.view()
                                             .group_by({GroupKey::cat()})
                                             .agg({{AggOp::Mean, "dur", "m"},
                                                   {AggOp::Var, "dur", "v"},
                                                   {AggOp::Std, "dur", "s"},
                                                   {AggOp::Skew, "dur", "sk"},
                                                   {AggOp::Kurt, "dur", "ku"}})
                                             .memory_budget(budget)
                                             .collect()
                                             .get());
            REQUIRE(t.num_rows() == 1);
            return dstd::Vector<double>{bnum(t, 0, "m"), bnum(t, 0, "v"),
                                        bnum(t, 0, "s"), bnum(t, 0, "sk"),
                                        bnum(t, 0, "ku")};
        };

        auto in_mem = row(0);
        CHECK(in_mem[0] == doctest::Approx(109.5));
        CHECK(in_mem[1] == doctest::Approx(3350.0));    // sample variance
        CHECK(in_mem[2] == doctest::Approx(57.87918));  // sqrt(3350)
        // 200 consecutive ints: symmetric (skew 0), platykurtic (excess ~
        // -1.2).
        CHECK(in_mem[3] == doctest::Approx(0.0).epsilon(1e-6));
        CHECK(in_mem[4] == doctest::Approx(-1.2).epsilon(0.01));
        CHECK(row(1) == in_mem);  // spill + k-way merge (m3/m4) is identical
    }

    TEST_CASE("View - integer field Min/Max/Sum are exact integer columns") {
        MixedTrace mixed(200, 0);
        // 200 POSIX events, dur = 10..209 (one cat group).

        auto t = dftu_utils_test::ok(mixed.view()
                                         .group_by({GroupKey::cat()})
                                         .agg({{AggOp::Min, "dur", "mn"},
                                               {AggOp::Max, "dur", "mx"},
                                               {AggOp::Sum, "dur", "sm"}})
                                         .collect()
                                         .get());
        REQUIRE(t.num_rows() == 1);
        // dur is a non-negative integer field, so the aggregates come back as
        // an exact Uint64 column, not a Float64 rounded through a double.
        CHECK(t.columns[static_cast<std::size_t>(bcol(t, "mn"))].type() ==
              dataframe::TypeId::Uint64);
        CHECK(t.columns[static_cast<std::size_t>(bcol(t, "sm"))].type() ==
              dataframe::TypeId::Uint64);
        CHECK(bnum(t, 0, "mn") == 10);
        CHECK(bnum(t, 0, "mx") == 209);
        CHECK(bnum(t, 0, "sm") == 21900);  // sum(10..209)
    }

    TEST_CASE(
        "View - partial/merge preserves the integer domain of the direct "
        "collect path") {
        MixedTrace mixed(200, 0);

        auto make = [&] {
            return mixed.view()
                .group_by({GroupKey::cat()})
                .agg({{AggOp::Min, "dur", "mn"},
                      {AggOp::Max, "dur", "mx"},
                      {AggOp::Sum, "dur", "sm"}});
        };

        // Direct fold path.
        dataframe::DataFrame direct =
            dftu_utils_test::ok(make().collect().get());
        // Partial + merge path (serializes the accumulator and back).
        dstd::String p =
            dftu_utils_test::ok(make().aggregate_partial().collect().get());
        dataframe::DataFrame merged = dftu_utils_test::ok(
            make().merge_partials(test_view_common::partial_views(p)));

        REQUIRE(direct.num_rows() == 1);
        REQUIRE(merged.num_rows() == 1);

        // The round-trip must not demote the integer field to Float64: both
        // paths yield the same column TypeId and the same exact values.
        for (const char* col : {"mn", "mx", "sm"}) {
            const auto dt =
                direct.columns[static_cast<std::size_t>(bcol(direct, col))]
                    .type();
            const auto mt =
                merged.columns[static_cast<std::size_t>(bcol(merged, col))]
                    .type();
            CHECK(dt == dataframe::TypeId::Uint64);
            CHECK(mt == dataframe::TypeId::Uint64);
            CHECK(dt == mt);
            CHECK(bnum(direct, 0, col) == bnum(merged, 0, col));
        }
        CHECK(bnum(merged, 0, "mn") == 10);
        CHECK(bnum(merged, 0, "mx") == 209);
        CHECK(bnum(merged, 0, "sm") == 21900);
    }

    TEST_CASE("View - percentiles survive spill (DDSketch round-trips)") {
        MixedTrace mixed(200, 0);
        // 200 POSIX events, dur = 10..209.

        auto p99 = [&](std::uint64_t budget) {
            auto t = dftu_utils_test::ok(
                mixed.view()
                    .group_by({GroupKey::cat()})
                    .agg({{AggOp::Pct, "dur", "p99", "", 0.99}})
                    .memory_budget(budget)
                    .collect()
                    .get());
            REQUIRE(t.num_rows() == 1);
            return bnum(t, 0, "p99");
        };

        const double in_mem = p99(0);
        // p99 of 10..209 is ~207, within DDSketch's 1% relative error.
        CHECK(in_mem == doctest::Approx(207).epsilon(0.02));
        // Spilling serializes + k-way merges the sketch; result is identical.
        CHECK(p99(1) == doctest::Approx(in_mem));
    }

    TEST_CASE("View - histogram buckets cover every event and survive spill") {
        MixedTrace mixed(200, 0);
        // 200 POSIX events, dur = 10..209.

        auto hist = [&](std::uint64_t budget) {
            auto t = dftu_utils_test::ok(mixed.view()
                                             .group_by({GroupKey::cat()})
                                             .agg({{AggOp::Hist, "dur", "h"}})
                                             .memory_budget(budget)
                                             .collect()
                                             .get());
            REQUIRE(t.num_rows() == 1);
            REQUIRE(bhas(t, "h"));
            return hist_bins(t, 0, "h");
        };

        const auto in_mem = hist(0);
        std::uint64_t total = 0;
        for (const auto& b : in_mem) {
            CHECK(b.lower <= b.upper);
            total += b.count;
        }
        CHECK(total == 200);  // every event lands in exactly one bucket

        // Spilling serializes + k-way merges the sketch; the histogram is
        // identical.
        const auto spilled = hist(1);
        REQUIRE(spilled.size() == in_mem.size());
        std::uint64_t spilled_total = 0;
        for (const auto& b : spilled) spilled_total += b.count;
        CHECK(spilled_total == 200);
    }

    TEST_CASE("View - collect out-of-core spill matches in-memory") {
        MixedTrace mixed(200, 0);
        // 200 POSIX events at ts 1000,1100,..; 100us buckets -> ~200 groups,
        // enough that a 1-byte budget spills after nearly every batch.

        auto run = [&](std::uint64_t budget) {
            auto t =
                dftu_utils_test::ok(mixed.view()
                                        .group_by({GroupKey::cat()})
                                        .time_bucket(100)
                                        .agg({{AggOp::Count, "", "n"},
                                              {AggOp::Sum, "dur", "total"}})
                                        .memory_budget(budget)
                                        .collect()
                                        .get());
            dstd::Vector<dstd::String> rows;
            for (std::int64_t i = 0; i < t.num_rows(); ++i) {
                dstd::String s;
                s += bstr(t, i, "time_bucket") + "|";
                s += bstr(t, i, "cat") + "|";
                s += dstd::to_string(bnum(t, i, "n")) + "|";
                s += dstd::to_string(bnum(t, i, "total")) + "|";
                rows.push_back(std::move(s));
            }
            std::sort(rows.begin(), rows.end());
            return rows;
        };

        auto in_mem = run(0);
        auto spilled = run(1);
        CHECK(in_mem.size() >= 3);
        CHECK(in_mem == spilled);  // spill + k-way merge == in-memory result
    }

    TEST_CASE("trace scan - a transformed-key rollup serves only that key") {
        MixedTrace mixed(30, 20);
        TestEnvironment& env = mixed.env;
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;
        StringSink sink;
        dftu_utils_test::ok(mixed.view().sink_json(sink).get());
        views::detail::scan::ScanPlan base = views::detail::scan::rollup_root(
            views::detail::scan::from_file(gz, idx), (env.dir() / "rollups"));

        GroupKey bucketed = GroupKey::name();
        bucketed.transform = GroupKey::Transform::Bucket;
        bucketed.transform_args = {"rea"};
        auto names_of = [](const dataframe::DataFrame& df) {
            dstd::Vector<dstd::String> out;
            for (std::int64_t i = 0; i < df.num_rows(); ++i)
                out.push_back(bstr(df, i, "name"));
            std::sort(out.begin(), out.end());
            return out;
        };
        auto count_by = [&](GroupKey gk) {
            return views::detail::scan::agg(
                views::detail::scan::group_by(base, {std::move(gk)}),
                {{AggOp::Count, "", "n"}});
        };
        const auto bucketed_first =
            names_of(run(views::detail::scan::collect_frame(
                views::detail::scan::materialize(count_by(bucketed), 0, 0))));

        // Same kind and field, no transform: a different key.
        CHECK(names_of(run(views::detail::scan::collect_frame(
                  count_by(GroupKey::name())))) ==
              dstd::Vector<dstd::String>{"fwrite", "read"});
        // The transformed key itself is still served, with the same groups.
        CHECK(names_of(run(views::detail::scan::collect_frame(
                  count_by(bucketed)))) == bucketed_first);
    }

    TEST_CASE(
        "trace scan - a materialize plan persists a rollup a repeat query "
        "reads") {
        MixedTrace mixed(200, 60);
        const dstd::Path& gz = mixed.gz;
        const dstd::Path& idx = mixed.idx;

        // A per-event predicate (dur is not a tier key) forces the real scan
        // path where the materialize hook lives, independent of tier state.
        auto make = [&]() {
            return views::detail::scan::agg(
                views::detail::scan::group_by(
                    views::detail::scan::filter(
                        views::detail::scan::from_file(gz, idx),
                        dftu_utils_test::ok(
                            duql::Query::from_string("dur >= 0"))),
                    {GroupKey::cat()}),
                {{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "total"}});
        };

        auto expect =
            canon_rows(run(views::detail::scan::collect_frame(make())));
        REQUIRE(expect.size() >= 1);

        // A materialize plan persists the result into the rollup store of the
        // index root as a byproduct of answering it.
        CHECK(canon_rows(run(views::detail::scan::collect_frame(
                  views::detail::scan::materialize(make(), 0, 0)))) == expect);
        {
            auto db = dftracer::utils::trace::index::cache::open_rollup_db(
                dftracer::utils::trace::index::rollups_dir(idx),
                dftracer::utils::trace::index::cache::CacheStore::Mode::
                    ReadOnly);
            REQUIRE(db);
            CHECK_FALSE(dftu_utils_test::ok(db->usage())
                            .empty());  // the store holds the materialized view
        }

        // A repeat query - even without materialize - reads the rollup back.
        CHECK(canon_rows(run(views::detail::scan::collect_frame(make()))) ==
              expect);
    }

    TEST_CASE("View - materialize() builds the rollup without a table") {
        MixedTrace mixed(200, 60);
        const dstd::Path& idx = mixed.idx;

        auto make = [&]() {
            return mixed.view()
                .duql("dur >= 0")
                .group_by({GroupKey::cat()})
                .agg({{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "total"}});
        };

        auto expect = canon_rows(dftu_utils_test::ok(
            make().collect().get()));  // fresh, no rollup yet
        REQUIRE(expect.size() >= 1);

        dftu_utils_test::ok(
            make()
                .materialize()
                .get());  // build-only terminal: materialize the rollup
        {
            auto db = dftracer::utils::trace::index::cache::open_rollup_db(
                dftracer::utils::trace::index::rollups_dir(idx),
                dftracer::utils::trace::index::cache::CacheStore::Mode::
                    ReadOnly);
            REQUIRE(db);
            CHECK_FALSE(dftu_utils_test::ok(db->usage()).empty());
        }
        CHECK(canon_rows(dftu_utils_test::ok(make().collect().get())) ==
              expect);  // now reads the rollup
    }

    TEST_CASE("View - a coarser query is served by rolling up a finer view") {
        MixedTrace mixed(200, 60);

        // Finer and coarser views differ only in grouping (same filter + aggs),
        // so the coarser is the finer rolled up over `name`.
        auto fine = [&]() {
            return mixed.view()
                .duql("dur >= 0")
                .group_by({GroupKey::cat(), GroupKey::name()})
                .agg({{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "total"}});
        };
        auto coarse = [&]() {
            return mixed.view()
                .duql("dur >= 0")
                .group_by({GroupKey::cat()})
                .agg({{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "total"}});
        };

        auto expect = canon_rows(
            dftu_utils_test::ok(coarse().collect().get()));  // fresh, no rollup
        REQUIRE(expect.size() >= 1);

        dftu_utils_test::ok(
            fine().materialize().get());  // materialize only the finer rollup

        // The coarse query is answered by re-aggregating the finer rollup.
        CHECK(canon_rows(dftu_utils_test::ok(coarse().collect().get())) ==
              expect);
    }

    TEST_CASE(
        "View - a coarser time bucket is served by re-bucketing a finer one") {
        MixedTrace mixed(200, 60);

        // Same grouping and aggs, differing only in time grain. 1000 is a
        // multiple of 100, so the coarse view is the fine one re-bucketed.
        auto at_bucket = [&](std::uint64_t b) {
            return mixed.view()
                .duql("dur >= 0")
                .time_bucket(b)
                .group_by({GroupKey::cat()})
                .agg({{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "total"}});
        };

        // Baselines from fresh scans, before any rollup exists.
        auto expect_coarse =
            canon_rows(dftu_utils_test::ok(at_bucket(1000).collect().get()));
        auto expect_fine =
            canon_rows(dftu_utils_test::ok(at_bucket(100).collect().get()));
        REQUIRE(expect_coarse.size() >= 1);
        REQUIRE(expect_coarse.size() <= expect_fine.size());  // coarser folds

        dftu_utils_test::ok(at_bucket(100)
                                .materialize()
                                .get());  // materialize only the finer grain

        // The coarse query re-buckets the finer rollup; the fine query reads it
        // back exactly.
        CHECK(canon_rows(dftu_utils_test::ok(
                  at_bucket(1000).collect().get())) == expect_coarse);
        CHECK(canon_rows(dftu_utils_test::ok(at_bucket(100).collect().get())) ==
              expect_fine);
    }

    TEST_CASE(
        "View - distributed materialize builds the rollup from partials") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Two shards sharing one aggregation index (as the tier requires), so
        // the cross-shard rollup has a single anchor.
        dstd::Path a = create_mixed_trace(env, 100, 30);
        dstd::Path b = create_mixed_trace(env, 100, 30);
        dstd::Path shared = env.dir() / "shared_idx";

        auto view = [&](dstd::Vector<ViewFile> files) {
            return View::from_files(std::move(files))
                .group_by({GroupKey::cat()})
                .agg({{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "total"}});
        };
        const dstd::Vector<ViewFile> both{{a, shared}, {b, shared}};

        auto expect = canon_rows(dftu_utils_test::ok(
            view(both).collect().get()));  // single-node baseline
        REQUIRE(expect.size() >= 1);

        // Each rank aggregates its shard; the coordinator reduces +
        // materializes.
        dstd::String pa = dftu_utils_test::ok(
            view({{a, shared}}).aggregate_partial().collect().get());
        dstd::String pb = dftu_utils_test::ok(
            view({{b, shared}}).aggregate_partial().collect().get());
        dftu_utils_test::ok(view(both).materialize_partials({pa, pb}).get());

        // The full query now reads the distributed-built rollup.
        CHECK(canon_rows(dftu_utils_test::ok(view(both).collect().get())) ==
              expect);
    }

    TEST_CASE("View - distributed partials merge like a single aggregation") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Two shards ("ranks"): user_pct {40,40} and {80,80} -> merged mean 60.
        const CounterShardLines lines = counter_shard_lines(env);
        const auto& ml = lines.merged;
        const auto& sl = lines.single;
        CHECK(ml == sl);
        REQUIRE(ml.size() == 1);
        CHECK(ml[0].find(R"("user_pct":60)") != dstd::String::npos);
    }

    TEST_CASE(
        "View - fused multi-branch session collect matches per-branch engine "
        "scan") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = write_agg_trace(env);
        dstd::Path idx = determine_index_path(gz);
        View base = View::from_file(dstd::Path(gz), idx);
        views::detail::scan::ScanPlan plan =
            views::detail::scan::from_file(dstd::Path(gz), idx);

        // Mixed keys/ops over one shared scan: numeric + a sketch + SetUnion,
        // an auto-numeric dyn branch, and an occupancy branch.
        const dstd::Vector<AggSpec> aggs_a{{AggOp::Count, "", "n"},
                                           {AggOp::Mean, "dur", "md"},
                                           {AggOp::Pct, "dur", "p90", "", 0.9},
                                           {AggOp::SetUnion, "name", "names"}};
        const dstd::Vector<AggSpec> aggs_b{{AggOp::Count, "", "n"}};
        const dstd::Vector<AggSpec> aggs_c{{AggOp::Sum, "dur", "sd"},
                                           {AggOp::Busy, "", "busy"},
                                           {AggOp::Active, "", "active"}};
        View va = base.group_by({GroupKey::cat()}).agg(aggs_a);
        View vb =
            base.group_by({GroupKey::name()}).agg(aggs_b).agg_numeric_args();
        View vc = base.group_by({GroupKey::cat()}).agg(aggs_c);
        views::detail::scan::ScanPlan pa = views::detail::scan::agg(
            views::detail::scan::group_by(plan, {GroupKey::cat()}), aggs_a);
        views::detail::scan::ScanPlan pb =
            views::detail::scan::agg_numeric_args(views::detail::scan::agg(
                views::detail::scan::group_by(plan, {GroupKey::name()}),
                aggs_b));
        views::detail::scan::ScanPlan pc = views::detail::scan::agg(
            views::detail::scan::group_by(plan, {GroupKey::cat()}), aggs_c);

        auto run = base.session();
        auto a = run.collect(va.lazy());
        auto b = run.collect(vb.lazy());
        auto c = run.collect(vc.lazy());
        dftu_utils_test::ok(run.execute().get());

        frames_equal(*a, collect_engine_plan(pa), {"cat"});
        frames_equal(*b, collect_engine_plan(pb), {"name"});
        frames_equal(*c, collect_engine_plan(pc), {"cat"});
    }

    TEST_CASE(
        "trace scan - distributed AggState partial round-trip matches a single "
        "scan") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = write_agg_trace(env);
        dstd::Path idx = determine_index_path(gz);
        views::detail::scan::ScanPlan base =
            views::detail::scan::from_file(dstd::Path(gz), idx);
        auto by = [&](GroupKey gk, dstd::Vector<AggSpec> specs) {
            return views::detail::scan::agg(
                views::detail::scan::group_by(base, {std::move(gk)}),
                std::move(specs));
        };

        auto check = [&](const views::detail::scan::ScanPlan& v,
                         dstd::Vector<dstd::String> keys) {
            dstd::String p = run(views::detail::scan::aggregate_partial(v));
            dataframe::DataFrame merged = dftu_utils_test::ok(
                views::detail::scan::merge_partials_to_table(
                    v, test_view_common::partial_views(p)));
            frames_equal(merged, collect_engine_plan(v), keys);
        };
        // Numeric reductions, a percentile sketch, and SetUnion survive the
        // serialize/merge/finalize round-trip.
        check(by(GroupKey::cat(), {{AggOp::Sum, "dur", "s"},
                                   {AggOp::Mean, "dur", "m"},
                                   {AggOp::Pct, "dur", "p90", "", 0.9},
                                   {AggOp::SetUnion, "name", "names"}}),
              {"cat"});
        // Occupancy delta-map survives the wire.
        check(by(GroupKey::cat(),
                 {{AggOp::Busy, "", "busy"}, {AggOp::Active, "", "act"}}),
              {"cat"});
        // Auto-numeric dyn survives the name-union across the round-trip.
        check(views::detail::scan::agg_numeric_args(
                  by(GroupKey::name(), {{AggOp::Count, "", "n"}})),
              {"name"});

        // Hist (a list<struct> column) round-trips bin for bin.
        views::detail::scan::ScanPlan vh =
            by(GroupKey::cat(), {{AggOp::Hist, "dur", "h"}});
        dataframe::DataFrame mh =
            dftu_utils_test::ok(views::detail::scan::merge_partials_to_table(
                vh, test_view_common::partial_views(
                        run(views::detail::scan::aggregate_partial(vh)))));
        dataframe::DataFrame eh = collect_engine_plan(vh);
        REQUIRE(mh.num_rows() == eh.num_rows());
        dstd::Map<dstd::String, std::int64_t> mrow, erow;
        for (std::int64_t r = 0; r < mh.num_rows(); ++r)
            mrow[bstr(mh, r, "cat")] = r;
        for (std::int64_t r = 0; r < eh.num_rows(); ++r)
            erow[bstr(eh, r, "cat")] = r;
        for (const auto& [cat, r] : mrow) {
            auto mb = hist_bins(mh, r, "h");
            auto eb = hist_bins(eh, erow[cat], "h");
            aggparity::check_hist_bins(mb, eb);
        }
    }

    TEST_CASE("View - partials that saw no row add no group to a merge") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path gz = write_agg_trace(env);
        const View all =
            View::from_file(dstd::Path(gz), determine_index_path(gz));
        const View none = all.filter(Query::from_string("ts < 0").value());
        const auto by = [](const View& v, dstd::Vector<GroupKey> keys) {
            return v.group_by(std::move(keys))
                .agg({{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "s"}});
        };
        const auto partial = [](const View& v) {
            return dftu_utils_test::ok(v.aggregate_partial().collect().get());
        };
        for (const GroupKey& key :
             {GroupKey::name(), GroupKey::pid(), GroupKey::of_arg("level")}) {
            const View some = by(all, {key});
            const View empty = by(none, {key});
            const dstd::String full = partial(some);
            const dstd::String bare = partial(empty);
            const dataframe::DataFrame nothing =
                dftu_utils_test::ok(empty.merge_partials(
                    test_view_common::partial_views(bare, bare)));
            CHECK(nothing.num_rows() == 0);
            const dataframe::DataFrame want = dftu_utils_test::ok(
                some.merge_partials(test_view_common::partial_views(full)));
            REQUIRE(want.num_rows() > 0);
            const dataframe::DataFrame got =
                dftu_utils_test::ok(some.merge_partials(
                    test_view_common::partial_views(bare, full, bare)));
            frames_equal(got, want, {dstd::String(want.names.front())});
        }
        const View whole = by(none, {});
        const dstd::String bare = partial(whole);
        const dataframe::DataFrame one = dftu_utils_test::ok(
            whole.merge_partials(test_view_common::partial_views(bare, bare)));
        REQUIRE(one.num_rows() == 1);
        CHECK(one.column("n").data<std::int64_t>()[0] == 0);
    }

    TEST_CASE(
        "View - counter AggState partial merge matches a single-scan export") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const CounterShardLines lines = counter_shard_lines(env);
        const auto& ml = lines.merged;
        const auto& sl = lines.single;
        CHECK(ml == sl);
    }

    TEST_CASE("View - an aggregate partial with a bad wire tag is rejected") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = write_agg_trace(env);
        dstd::Path idx = determine_index_path(gz);
        View v = View::from_file(dstd::Path(gz), idx)
                     .group_by({GroupKey::cat()})
                     .agg({{AggOp::Count, "", "n"}});

        dstd::String good =
            dftu_utils_test::ok(v.aggregate_partial().collect().get());
        REQUIRE(!good.empty());
        dstd::String bad = good;
        bad[0] = static_cast<char>(0x7e);  // wrong version tag
        dftu_utils_test::expect_error(
            v.merge_partials(test_view_common::partial_views(bad)),
            dftracer::utils::common::ErrorCode::Aggregation);
        // The tag of the previous blob layout is refused as well.
        dstd::String old_layout = good;
        old_layout[0] = static_cast<char>(2);
        dftu_utils_test::expect_error(
            v.merge_partials(test_view_common::partial_views(old_layout)),
            dftracer::utils::common::ErrorCode::Aggregation);
        // A present-but-empty partial (no tag byte) is also rejected loudly.
        dftu_utils_test::expect_error(
            v.merge_partials(
                test_view_common::partial_views(dstd::StringView())),
            dftracer::utils::common::ErrorCode::Aggregation);
    }

    TEST_CASE("View - group_by + time_bucket yields per-interval rows") {
        MixedTrace mixed(30, 0);
        // POSIX ts = 1000,1100,..,3900 (span 2900us). 1000us buckets -> 4
        // buckets.

        auto table = dftu_utils_test::ok(mixed.view()
                                             .group_by({GroupKey::cat()})
                                             .time_bucket(1000)
                                             .agg({{AggOp::Count, "", "n"}})
                                             .collect()
                                             .get());

        REQUIRE(table.num_columns() == 3);  // time_bucket, cat, n
        CHECK(table.names[0] == "time_bucket");
        CHECK(table.names[1] == "cat");
        // buckets 1000,2000,3000 (10 each) + 4000 (ts 4000? no, max 3900) ->
        // rows across buckets, all cat POSIX, counts sum to 30.
        double total = 0;
        for (std::int64_t i = 0; i < table.num_rows(); ++i)
            total += bnum(table, i, "n");
        CHECK(total == doctest::Approx(30));
        CHECK(table.num_rows() >= 3);
    }

    TEST_CASE("View - time_bucket origin/min alignment shifts boundaries") {
        MixedTrace mixed(30, 0);
        // POSIX ts = 1000,1100,..,3900; trace min ts = 1000. Width 700 does not
        // divide 1000, so absolute vs min alignment land the first bucket
        // differently.

        auto first_bucket = [&](View v) {
            auto t = dftu_utils_test::ok(
                v.agg({{AggOp::Count, "", "n"}}).collect().get());
            std::int64_t lo = std::numeric_limits<std::int64_t>::max();
            for (std::int64_t i = 0; i < t.num_rows(); ++i)
                lo = std::min<std::int64_t>(
                    lo, dftu_utils_test::to_number<long long>(
                            bstr(t, i, "time_bucket")));
            return lo;
        };

        // Absolute (aligned to 0): floor(1000/700)*700 = 700.
        CHECK(first_bucket(
                  mixed.view().group_by({GroupKey::cat()}).time_bucket(700)) ==
              700);
        // Min-aligned: first bucket starts at the trace min ts (1000).
        CHECK(first_bucket(mixed.view()
                               .group_by({GroupKey::cat()})
                               .time_bucket_min(700)) == 1000);
        // Explicit origin 500: floor((1000-500)/700)*700 + 500 = 500.
        CHECK(first_bucket(mixed.view()
                               .group_by({GroupKey::cat()})
                               .time_bucket(700, 500)) == 500);
    }

    TEST_CASE("View - collect with no group_by folds whole set into one row") {
        MixedTrace mixed(30, 20);

        auto table = dftu_utils_test::ok(
            mixed.view().agg({{AggOp::Count, "", "n"}}).collect().get());

        REQUIRE(table.num_rows() == 1);
        CHECK(bnum(table, 0, "n") == doctest::Approx(50));
    }

    TEST_CASE("View - ArgMax(name, dur) returns the longest event's name") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // POSIX: read(10), write(99), read(20). The longest is "write".
        dstd::Path pfw = env.dir() / "am.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":10,"args":{}})"
                << "\n"
                << R"({"ph":1,"name":"write","cat":"POSIX","pid":1,"tid":1,"ts":1100,"dur":99,"args":{}})"
                << "\n"
                << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1200,"dur":20,"args":{}})"
                << "\n";
        }
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        dstd::Path idx = determine_index_path(gz);

        auto table = dftu_utils_test::ok(
            View::from_file(dstd::Path(gz), idx)
                .group_by({GroupKey::cat()})
                .agg({{AggOp::Max, "dur", "max_dur"},
                      {AggOp::ArgMax, "name", "longest", "dur"}})
                .collect()
                .get());

        REQUIRE(table.num_rows() == 1);
        CHECK(bhas(table, "longest"));
        CHECK(bstr(table, 0, "longest") == "write");
        CHECK(bnum(table, 0, "max_dur") == doctest::Approx(99));  // max_dur
    }

    TEST_CASE("View - group_by rank resolves pid via PR metadata") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Two processes, each declared once by a PR metadata record mapping
        // pid -> rank. Grouping by rank harvests that map during the scan and
        // relabels the pid groups to "0"/"1" at the resolver, like host_name.
        dstd::Path pfw = env.dir() / "rank.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            ofs << R"({"ph":4,"name":"PR","cat":"dftracer","pid":100,"tid":0,"args":{"name":"rank","value":"0"}})"
                << "\n"
                << R"({"ph":4,"name":"PR","cat":"dftracer","pid":200,"tid":0,"args":{"name":"rank","value":"1"}})"
                << "\n";
            for (int i = 0; i < 3; ++i)
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":100,"tid":1,"ts":)"
                    << (1000 + i * 10) << R"(,"dur":5,"args":{}})" << "\n";
            for (int i = 0; i < 2; ++i)
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":200,"tid":1,"ts":)"
                    << (2000 + i * 10) << R"(,"dur":5,"args":{}})" << "\n";
        }
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        dstd::Path idx = determine_index_path(gz);

        auto table = dftu_utils_test::ok(View::from_file(gz, idx)
                                             .group_by({GroupKey::rank()})
                                             .agg({{AggOp::Count, "", "n"}})
                                             .collect()
                                             .get());

        REQUIRE(bhas(table, "rank"));
        dstd::Map<dstd::String, double> n =
            test_view_common::number_by_key(table, "rank", "n");
        CHECK(n["0"] == doctest::Approx(3));
        CHECK(n["1"] == doctest::Approx(2));
    }

    TEST_CASE(
        "View - map_batches folds a custom partial over the scan and reduces "
        "it") {
        MixedTrace mixed(30, 20);
        // POSIX dur 10..39 (30), STDIO dur 20..39 (20). The custom fold splits
        // small (dur < 25) from big and keeps the big lines aside - the density
        // shape the built-in agg cannot express in one pass.

        struct Acc {
            std::size_t small = 0;
            double small_sum = 0;
            dstd::Vector<dstd::String> big;
        };
        auto dur_of = [](dstd::StringView e) {
            auto p = e.find("\"dur\":");
            return p == dstd::StringView::npos
                       ? 0.0
                       : std::strtod(dstd::String(e.substr(p + 6)).c_str(),
                                     nullptr);
        };
        auto res = dftu_utils_test::ok(
            mixed.view()
                .map_batches<Acc>(
                    [&](Acc& a, dstd::Span<const dstd::StringView> evs) {
                        for (auto e : evs) {
                            double d = dur_of(e);
                            if (d < 25) {
                                ++a.small;
                                a.small_sum += d;
                            } else {
                                a.big.emplace_back(e);
                            }
                        }
                    },
                    [](Acc&& x, Acc&& y) {
                        x.small += y.small;
                        x.small_sum += y.small_sum;
                        for (auto& b : y.big) x.big.emplace_back(std::move(b));
                        return std::move(x);
                    },
                    /*slot_count=*/4)
                .get());

        // small: POSIX 10..24 (15) + STDIO 20..24 (5) = 20; sum 255 + 110.
        CHECK(res.value.small == 20);
        CHECK(res.value.small_sum == doctest::Approx(365));
        // big: the other 30 events, none below the threshold.
        CHECK(res.value.big.size() == 30);
        for (const auto& l : res.value.big) CHECK(dur_of(l) >= 25);
        CHECK(res.stats.events_matched == 50);  // one scan over all events
        CHECK(res.stats.truncated == false);
    }

    TEST_CASE("View - map_batches honors the event limit (truncates)") {
        MixedTrace mixed(30, 20);

        struct Cnt {
            std::size_t n = 0;
        };
        auto res = dftu_utils_test::ok(
            mixed.view()
                .map_batches<Cnt>(
                    [](Cnt& c, dstd::Span<const dstd::StringView> e) {
                        c.n += e.size();
                    },
                    [](Cnt&& a, Cnt&& b) {
                        a.n += b.n;
                        return std::move(a);
                    },
                    /*slot_count=*/2, /*limit=*/10)
                .get());

        CHECK(res.stats.truncated == true);
        CHECK(res.value.n >= 10);  // cap is checked per batch, may overshoot
        CHECK(res.value.n <= 50);
    }

    TEST_CASE(
        "View - fused partition drives heterogeneous branches in one scan") {
        MixedTrace mixed(30, 20);
        // POSIX dur 10..39 (30), STDIO dur 20..39 (20).

        struct Small {
            std::size_t n = 0;
            double sum = 0;
        };

        StringSink big;
        Deferred<Small> small;
        Deferred<ExportStats> big_stats;
        Deferred<dataframe::DataFrame> posix;
        ExportStats stats;
        dataframe::LazyFrame plan = mixed.view().branch([&](ViewSession& run) {
            // custom fold: small events (dur < 25), reusing the parsed
            // event.
            small = run.fold<Small>(
                Query::from_string("dur < 25").value(),
                [](Small& s, json::Value& jv, dstd::StringView) {
                    ++s.n;
                    auto dur = jv.find("dur");
                    s.sum += dur ? dur->as_double().value_or(0) : 0;
                },
                [](Small&& a, Small&& b) {
                    a.n += b.n;
                    a.sum += b.sum;
                    return std::move(a);
                });
            // raw passthrough: big events (dur >= 25).
            big_stats =
                run.export_json(Query::from_string("dur >= 25").value(), big);
            // built-in agg: POSIX count/sum over the same scan.
            posix = run.collect(
                Query::from_string(R"(cat == "POSIX")").value(),
                {GroupKey::cat()},
                {{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "sum_dur"}});
            return dstd::Function<void(const ExportStats&)>(
                [&stats](const ExportStats& st) { stats = st; });
        });
        dftu_utils_test::ok(plan.collect().get());

        // small: POSIX 10..24 (15) + STDIO 20..24 (5) = 20; sum 255 + 110.
        CHECK(small->n == 20);
        CHECK(small->sum == doctest::Approx(365));
        // big: the other 30 events, all dur >= 25.
        auto lines = big.lines();
        CHECK(lines.size() == 30);
        CHECK(big_stats->events_matched == 30);
        REQUIRE_FALSE(lines.empty());
        CHECK(lines[0].find("\"dur\"") != dstd::String::npos);
        // POSIX branch: 30 events, dur 10..39. cat | n (count) | sum_dur.
        REQUIRE(posix->num_rows() == 1);
        const dataframe::Series& nc = posix->columns[1];
        const dataframe::Series& sc = posix->columns[2];
        CHECK(nc.data<std::int64_t>()[0] == 30);
        const double sd = sc.type() == dataframe::TypeId::Uint64
                              ? static_cast<double>(sc.data<std::uint64_t>()[0])
                          : sc.type() == dataframe::TypeId::Int64
                              ? static_cast<double>(sc.data<std::int64_t>()[0])
                              : sc.data<double>()[0];
        CHECK(sd == doctest::Approx(30 * 24.5));
        // One scan fed all three branches.
        CHECK(stats.events_matched == 50);
        CHECK(stats.truncated == false);
    }

    TEST_CASE(
        "View - phase(Events) vs phase(Counters) separate ph=1 and ph=2") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_trace_with_counters(env);
        dstd::Path idx = determine_index_path(gz);

        // Events: the 10 ph=1 reads, no counters.
        StringSink ev;
        dftu_utils_test::ok(View::from_file(dstd::Path(gz), idx)
                                .phase(Phase::Events)
                                .sink_json(ev)
                                .get());
        CHECK(ev.lines().size() == 10);
        CHECK(count_containing(ev.lines(), R"("ph":2)") == 0);

        // Counters: the 2 ph=2 events only.
        StringSink ct;
        dftu_utils_test::ok(View::from_file(dstd::Path(gz), idx)
                                .phase(Phase::Counters)
                                .sink_json(ct)
                                .get());
        CHECK(ct.lines().size() == 2);
        CHECK(count_containing(ct.lines(), "cpu") == 2);
    }

    TEST_CASE(
        "View - export_counters emits re-parseable ph=2 aggregate trace") {
        MixedTrace mixed(30, 0);
        // 30 POSIX reads, ts 1000..3900, dur 10..39.
        TestEnvironment& env = mixed.env;

        StringSink sink;
        dftu_utils_test::ok(mixed.view()
                                .group_by({GroupKey::cat()})
                                .time_bucket(1000)
                                .agg({{AggOp::Count, "", "count"},
                                      {AggOp::Sum, "dur", "total_dur"}})
                                .sink_counters(sink)
                                .get());

        auto lines = sink.lines();
        CHECK(lines.size() >= 3);  // one counter event per interval
        // Every emitted line is a ph=2 (COUNTER) event carrying the agg args.
        CHECK(count_containing(lines, R"("ph":2)") == lines.size());
        CHECK(count_containing(lines, R"("name":"posix")") == lines.size());
        CHECK(count_containing(lines, "count") == lines.size());
        CHECK(count_containing(lines, "total_dur") == lines.size());

        // Re-read the emitted counter trace as a View: phase(Counters) sees
        // them.
        dstd::Path out = env.dir() / "agg.pfw.gz";
        dftu_utils_test::write_gz_trace(out, sink.buffer);
        dstd::Path out_idx = determine_index_path(out);
        StringSink reread;
        dftu_utils_test::ok(View::from_file(out, out_idx)
                                .phase(Phase::Counters)
                                .sink_json(reread)
                                .get());
        CHECK(reread.lines().size() == lines.size());
    }

    TEST_CASE(
        "View - occupancy busy holds its invariants and honors occ_cell") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // "overlap" has two overlapping intervals (exact union 150 < sum
        // 200); "serial" has two disjoint ones (union == sum(dur)).
        dstd::Path pfw = env.dir() / "occ.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            auto ev = [&](dstd::StringView name, long ts, long dur) {
                ofs << R"({"ph":1,"name":")" << name
                    << R"(","cat":"POSIX","pid":1,"tid":1,"ts":)" << ts
                    << R"(,"dur":)" << dur << R"(,"args":{}})" << "\n";
            };
            ev("overlap", 1000, 100);
            ev("overlap", 1050, 100);
            ev("serial", 1000, 100);
            ev("serial", 2000, 100);
        }
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        dstd::Path idx = determine_index_path(gz);
        dataframe::DataFrame b = dftu_utils_test::ok(
            View::from_file(dstd::Path(gz), idx)
                .time_range(900, 2200)
                .resolution(5)
                .group_by({GroupKey::name()})
                .agg({{AggOp::Count, "", "n"},
                      {AggOp::Sum, "dur", "sum_dur"},
                      {AggOp::Busy, "", "busy"},
                      {AggOp::Concurrency, "", "concurrency"},
                      {AggOp::Utilization, "", "utilization"}})
                .collect()
                .get());

        REQUIRE(bhas(b, "busy_cell_us"));
        auto row_of = [&](dstd::StringView nm) {
            for (std::int64_t i = 0; i < b.num_rows(); ++i)
                if (bstr(b, i, "name") == nm) return i;
            return static_cast<std::int64_t>(-1);
        };
        const std::int64_t ov = row_of("overlap");
        const std::int64_t se = row_of("serial");
        REQUIRE(ov >= 0);
        REQUIRE(se >= 0);

        CHECK(bnum(b, ov, "busy_cell_us") == 5);
        // overlap: exact union == 150 (< sum(dur) == 200); the old bitmap
        // regression drifted this toward 200 as input grew.
        CHECK(bnum(b, ov, "sum_dur") == 200);
        CHECK(bnum(b, ov, "busy") == 150);
        CHECK(bnum(b, ov, "concurrency") == doctest::Approx(200.0 / 150.0));
        // Utilization divides by the window, [900, 2200).
        CHECK(bnum(b, ov, "utilization") == doctest::Approx(150.0 / 1300.0));
        // serial: disjoint, so busy == sum(dur) and concurrency == 1.
        CHECK(bnum(b, se, "busy") == 200);
        CHECK(bnum(b, se, "concurrency") == doctest::Approx(1.0));

        for (std::int64_t i = 0; i < b.num_rows(); ++i) {
            CHECK(bnum(b, i, "busy") <= bnum(b, i, "sum_dur"));
            CHECK(bnum(b, i, "concurrency") >= 1.0 - 1e-9);
            CHECK(bnum(b, i, "utilization") <= 1.0 + 1e-9);
        }
    }

    // Exact interval union of half-open [ts, ts+dur) events.
    static std::uint64_t exact_union(
        dstd::Span<const dstd::Pair<long, long>> iv) {
        dstd::Vector<dstd::Pair<long, long>> spans;
        for (const auto& [ts, dur] : iv) spans.emplace_back(ts, ts + dur);
        std::sort(spans.begin(), spans.end());
        std::uint64_t total = 0;
        long cur_s = 0, cur_e = 0;
        bool open = false;
        for (const auto& [s, e] : spans) {
            if (!open) {
                cur_s = s;
                cur_e = e;
                open = true;
            } else if (s <= cur_e) {
                if (e > cur_e) cur_e = e;
            } else {
                total += static_cast<std::uint64_t>(cur_e - cur_s);
                cur_s = s;
                cur_e = e;
            }
        }
        if (open) total += static_cast<std::uint64_t>(cur_e - cur_s);
        return total;
    }

    static void write_occ_trace(dstd::PathView pfw,
                                dstd::Span<const dstd::Pair<long, long>> iv,
                                dstd::StringView name = "e") {
        dftu_utils_test::FileOut ofs(pfw);
        for (const auto& [ts, dur] : iv) {
            ofs << R"({"ph":1,"name":")" << name
                << R"(","cat":"POSIX","pid":1,"tid":1,"ts":)" << ts
                << R"(,"dur":)" << dur << R"(,"args":{}})" << "\n";
        }
    }

    static View occ_view(TestEnvironment & env, dstd::StringView name,
                         dstd::Span<const dstd::Pair<long, long>> iv) {
        const dstd::Path pfw = env.dir() / (dstd::String(name) + ".pfw");
        write_occ_trace(pfw.str(), iv);
        const dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        return View::from_file(gz, determine_index_path(gz));
    }

    TEST_CASE("View - occupancy busy is the exact union, not sum(dur)") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Heavy overlap: many events over the same window; the old per-bucket
        // coverage bitmap coarsened cells on a wide window and drifted busy
        // toward sum(dur). The exact delta-map sweep must not.
        dstd::Vector<dstd::Pair<long, long>> iv;
        for (int i = 0; i < 50; ++i) iv.emplace_back(1000 + i, 500);
        const std::uint64_t expect_union = exact_union(iv);
        std::uint64_t sum_dur = 0;
        for (const auto& [s, d] : iv) sum_dur += static_cast<std::uint64_t>(d);
        REQUIRE(expect_union < sum_dur);

        dataframe::DataFrame b =
            dftu_utils_test::ok(occ_view(env, "occ_dense", iv)
                                    .time_range(0, 1000000)
                                    .group_by({GroupKey::name()})
                                    .agg({{AggOp::Sum, "dur", "sum_dur"},
                                          {AggOp::Busy, "", "busy"}})
                                    .collect()
                                    .get());
        REQUIRE(b.num_rows() == 1);
        CHECK(bnum(b, 0, "sum_dur") == static_cast<double>(sum_dur));
        CHECK(bnum(b, 0, "busy") == static_cast<double>(expect_union));
        CHECK(bnum(b, 0, "busy") < bnum(b, 0, "sum_dur"));
    }

    TEST_CASE("View - occupancy active is the exact peak concurrency") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // 4 events all overlapping at t=1150: peak depth is exactly 4.
        dstd::Vector<dstd::Pair<long, long>> iv = {
            {1000, 300}, {1050, 300}, {1100, 300}, {1149, 300}};
        const std::uint64_t expect_union = exact_union(iv);

        dataframe::DataFrame b = dftu_utils_test::ok(
            occ_view(env, "occ_peak", iv)
                .time_range(0, 1000000)
                .group_by({GroupKey::name()})
                .agg({{AggOp::Busy, "", "busy"}, {AggOp::Active, "", "active"}})
                .collect()
                .get());
        REQUIRE(b.num_rows() == 1);
        CHECK(bnum(b, 0, "busy") == static_cast<double>(expect_union));
        CHECK(bnum(b, 0, "active") == 4.0);
    }

    TEST_CASE(
        "View - occupancy on non-overlapping intervals is exact and serial") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Vector<dstd::Pair<long, long>> iv = {
            {1000, 100}, {2000, 100}, {3000, 100}};
        std::uint64_t sum_dur = 300;

        dataframe::DataFrame b =
            dftu_utils_test::ok(occ_view(env, "occ_serial", iv)
                                    .time_range(0, 1000000)
                                    .group_by({GroupKey::name()})
                                    .agg({{AggOp::Sum, "dur", "sum_dur"},
                                          {AggOp::Busy, "", "busy"},
                                          {AggOp::Active, "", "active"}})
                                    .collect()
                                    .get());
        REQUIRE(b.num_rows() == 1);
        CHECK(bnum(b, 0, "sum_dur") == static_cast<double>(sum_dur));
        CHECK(bnum(b, 0, "busy") == static_cast<double>(sum_dur));
        CHECK(bnum(b, 0, "active") == 1.0);
    }

    TEST_CASE("View - occ_cell tolerance bounds busy over the exact union") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Two intervals with a small gap; a coarse cell can merge them into
        // one covered span, so busy sits in [exact, exact + cell].
        dstd::Vector<dstd::Pair<long, long>> iv = {{1000, 90}, {1100, 90}};
        const std::uint64_t expect_exact = exact_union(iv);

        dstd::Path pfw = env.dir() / "occ_tol.pfw";
        write_occ_trace(pfw.str(), iv);
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        dstd::Path idx = determine_index_path(gz);

        {
            dataframe::DataFrame b0 =
                dftu_utils_test::ok(View::from_file(dstd::Path(gz), idx)
                                        .time_range(0, 1000000)
                                        .group_by({GroupKey::name()})
                                        .agg({{AggOp::Busy, "", "busy"}})
                                        .collect()
                                        .get());
            REQUIRE(bhas(b0, "busy_cell_us"));
            CHECK(bnum(b0, 0, "busy_cell_us") == 0);
            CHECK(bnum(b0, 0, "busy") == static_cast<double>(expect_exact));
        }
        {
            const std::uint64_t cell = 50;
            dataframe::DataFrame b1 =
                dftu_utils_test::ok(View::from_file(dstd::Path(gz), idx)
                                        .time_range(0, 1000000)
                                        .resolution(cell)
                                        .group_by({GroupKey::name()})
                                        .agg({{AggOp::Busy, "", "busy"}})
                                        .collect()
                                        .get());
            REQUIRE(bhas(b1, "busy_cell_us"));
            CHECK(bnum(b1, 0, "busy_cell_us") == static_cast<double>(cell));
            CHECK(bnum(b1, 0, "busy") >= static_cast<double>(expect_exact));
            CHECK(bnum(b1, 0, "busy") <=
                  static_cast<double>(expect_exact + 2 * cell));
        }
    }

    TEST_CASE(
        "trace scan - occupancy over a built tier declines the tier and "
        "matches the "
        "scan") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = write_agg_trace(env);
        dstd::Path idx = determine_index_path(gz);
        build_tier_index(gz);  // an EVENT tier answerable() would try

        auto make = [&] {
            return views::detail::scan::agg(
                views::detail::scan::group_by(
                    views::detail::scan::from_file(gz, idx), {GroupKey::cat()}),
                {{AggOp::Busy, "", "busy"},
                 {AggOp::Active, "", "active"},
                 {AggOp::Count, "", "n"}});
        };
        // No time_range: answerable() would previously serve occupancy from the
        // tier's per-key stats, which carry no per-event intervals -> zeros.
        dataframe::DataFrame tier = collect_engine_plan(make());
        dataframe::DataFrame scanned = full_scan_frame(make());
        frames_equal(tier, scanned, {"cat"});
        CHECK(max_busy(tier) > 0);  // a tier-zeroed answer would fail here
    }

    TEST_CASE(
        "View - session occupancy branch declines the tier and matches the "
        "scan") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = write_agg_trace(env);
        dstd::Path idx = determine_index_path(gz);
        build_tier_index(gz);
        const dstd::Vector<AggSpec> occ{{AggOp::Busy, "", "busy"},
                                        {AggOp::Active, "", "active"},
                                        {AggOp::Count, "", "n"}};
        View base = View::from_file(dstd::Path(gz), idx);
        auto run = base.session();
        auto got =
            run.collect(base.group_by({GroupKey::cat()}).agg(occ).lazy());
        dftu_utils_test::ok(run.execute().get());

        dataframe::DataFrame scanned = full_scan_frame(views::detail::scan::agg(
            views::detail::scan::group_by(
                views::detail::scan::from_file(gz, idx), {GroupKey::cat()}),
            occ));
        frames_equal(*got, scanned, {"cat"});
        CHECK(max_busy(*got) > 0);
    }

    TEST_CASE(
        "trace scan - a scaled-field tier agg declines so time_scale matches "
        "the "
        "scan") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = write_agg_trace(env);
        dstd::Path idx = determine_index_path(gz);
        build_tier_index(gz);

        auto make = [&] {
            return views::detail::scan::agg(
                views::detail::scan::group_by(
                    views::detail::scan::time_scale(
                        views::detail::scan::from_file(gz, idx), 0.001),
                    {GroupKey::cat()}),
                {{AggOp::Sum, "dur", "total"},
                 {AggOp::Mean, "dur", "avg"},
                 {AggOp::Count, "", "n"}});
        };
        // The tier stores raw dur; without declining it would answer an
        // unscaled Sum/Mean while the scan scales dur by time_scale.
        dataframe::DataFrame tier = collect_engine_plan(make());
        dataframe::DataFrame scanned = full_scan_frame(make());
        frames_equal(tier, scanned, {"cat"});
        CHECK(bnum(tier, 0, "total") ==
              doctest::Approx(bnum(scanned, 0, "total")));
    }

    TEST_CASE("View - group_by resolves any field, top-level and nested") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path pfw = env.dir() / "schemaless.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            auto ev = [&](dstd::StringView type, dstd::StringView host,
                          dstd::StringView tag0, int v, long ts) {
                ofs << R"({"ph":1,"name":"op","cat":"POSIX","type":")" << type
                    << R"(","pid":1,"tid":1,"ts":)" << ts
                    << R"(,"dur":10,"args":{"meta":{"host":")" << host
                    << R"("},"tags":[")" << tag0 << R"(","y"],"n":{"v":)" << v
                    << R"(}}})" << "\n";
            };
            ev("c_app", "A", "x", 7, 1000);
            ev("c_app", "A", "x", 7, 1100);
            ev("posix", "B", "z", 9, 1200);
            ev("posix", "B", "z", 9, 1300);
        }
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        dstd::Path idx = determine_index_path(gz);
        auto counts = [&](dstd::StringView col, const GroupKey& gk) {
            return group_counts(gz, idx, col, gk);
        };

        // Top-level "type" is not a POD scalar; it resolves to the raw string.
        auto by_type = counts("type", GroupKey::field("type"));
        CHECK(by_type["c_app"] == 2);
        CHECK(by_type["posix"] == 2);

        auto by_host =
            counts("args.meta.host", GroupKey::field("args.meta.host"));
        CHECK(by_host["A"] == 2);
        CHECK(by_host["B"] == 2);

        // Bracket and dot-numeric array index agree.
        for (const char* p : {"args.tags[0]", "args.tags.0"}) {
            auto by_tag = counts(p, GroupKey::field(p));
            CHECK(by_tag["x"] == 2);
            CHECK(by_tag["z"] == 2);
        }

        dataframe::DataFrame b = dftu_utils_test::ok(
            View::from_file(dstd::Path(gz), idx)
                .group_by({GroupKey::field("args.meta.host")})
                .agg({{AggOp::Mean, "args.n.v", "mv"}})
                .collect()
                .get());
        dstd::Map<dstd::String, double> mv =
            test_view_common::number_by_key(b, "args.meta.host", "mv");
        CHECK(mv["A"] == doctest::Approx(7.0));
        CHECK(mv["B"] == doctest::Approx(9.0));
    }

    TEST_CASE(
        "View - a same-named arg never shadows a top-level schema field") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path pfw = env.dir() / "shadow.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            // Top-level type "mpi" on every record; four also carry an
            // unrelated args.type parameter (the shadowing trap).
            for (int i = 0; i < 4; ++i)
                ofs << R"({"ph":1,"name":"kv","cat":"MPI","type":"mpi","pid":1,"tid":1,"ts":)"
                    << (1000 + i) << R"(,"dur":5,"args":{"type":)" << (i + 1)
                    << R"(}})" << "\n";
            for (int i = 0; i < 6; ++i)
                ofs << R"({"ph":1,"name":"send","cat":"MPI","type":"mpi","pid":1,"tid":1,"ts":)"
                    << (2000 + i) << R"(,"dur":5,"args":{"count":10}})" << "\n";
        }
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        dstd::Path idx = determine_index_path(gz);
        auto counts = [&](dstd::StringView col, const GroupKey& gk) {
            return group_counts(gz, idx, col, gk);
        };

        // Bare "type" is the top-level field for every record, not the param.
        auto by_type = counts("type", GroupKey::field("type"));
        CHECK(by_type["mpi"] == 10);
        CHECK(by_type.count("1") == 0);

        // The args parameter stays reachable through the explicit paths.
        auto by_args_type = counts("args.type", GroupKey::field("args.type"));
        CHECK(by_args_type["1"] == 1);
        CHECK(by_args_type["4"] == 1);
        auto by_arg = counts("type", GroupKey::of_arg("type"));
        CHECK(by_arg["1"] == 1);
        CHECK(by_arg.count("mpi") == 0);
    }

    TEST_CASE("View - time_metric reads the CM record, no scan") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path pfw = env.dir() / "time_metric.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            ofs << R"({"name":"CM","ph":4,"cat":"dftracer","pid":0,"tid":0,)"
                   R"("args":{"name":"time_metric","value":"NS"}})"
                << "\n";
            int ts = 1000;
            for (int i = 0; i < 20; ++i) {
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                       R"("tid":10,"ts":)"
                    << ts << R"(,"dur":5,"args":{}})" << "\n";
                ts += 100;
            }
        }
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        dstd::Path idx = determine_index_path(gz);

        CHECK(ok(View::from_file(dstd::Path(gz), idx).time_metric()) ==
              trace::TimeMetric::Ns);
    }

    TEST_CASE("View - the tier after a grow matches a full scan") {
        TestEnvironment env(10);
        REQUIRE(env.is_valid());
        const dstd::Path gz = env.dir() / "grow.pfw.gz";
        const auto append_member = [&](int first, dstd::StringView name,
                                       dstd::StringView cat, int ts_base) {
            const dstd::Path plain = env.dir() / "part.txt";
            const dstd::Path part = env.dir() / "part.txt.gz";
            {
                dftu_utils_test::FileOut ofs(plain);
                if (first == 0) ofs << "[\n";
                for (int i = first; i < first + 200; ++i)
                    ofs << R"({"id":)" << i << R"(,"ph":1,"name":")" << name
                        << R"(","cat":")" << cat << R"(","pid":1,"tid":1,"ts":)"
                        << (ts_base + i * 100)
                        << R"(,"dur":50,"args":{"level":)" << i << "}}\n";
            }
            REQUIRE(dftu_utils_test::compress_file_to_gzip(plain, part));
            auto in = dstd::File::open(part, {});
            REQUIRE(in.has_value());
            dstd::String bytes(in->size().value(), '\0');
            REQUIRE(in->read_exact_at(
                          0, dstd::Span<std::uint8_t>(
                                 reinterpret_cast<std::uint8_t*>(bytes.data()),
                                 bytes.size()))
                        .has_value());
            dstd::OpenOptions options;
            options.access = dstd::Access::Write;
            options.creation = dstd::Creation::IfNeeded;
            auto out = dstd::File::open(gz, options);
            REQUIRE(out.has_value());
            const auto size = dstd::fs::file_size(gz);
            REQUIRE(
                out->write_all_at(size ? *size : 0,
                                  dstd::ByteView(bytes.data(), bytes.size()))
                    .has_value());
        };
        append_member(0, "read", "POSIX", 1000000);
        build_tier_index(gz);
        dstd::Path idx = determine_index_path(gz);
        const auto check = [&] {
            const dstd::Vector<AggSpec> aggs{{AggOp::Count, "", "n"},
                                             {AggOp::Sum, "dur", "total"},
                                             {AggOp::Max, "dur", "longest"}};
            const auto scan_plan = views::detail::scan::from_file(gz, idx);
            const auto same = [&](dstd::Vector<GroupKey> keys,
                                  dstd::Vector<dstd::String> names) {
                const auto answer = dftu_utils_test::ok(View::from_file(gz, idx)
                                                            .group_by(keys)
                                                            .agg(aggs)
                                                            .collect()
                                                            .get());
                frames_equal(
                    answer,
                    full_scan_frame(views::detail::scan::agg(
                        views::detail::scan::group_by(scan_plan, keys), aggs)),
                    names);
            };
            same({GroupKey::cat()}, {"cat"});
            same({GroupKey::cat(), GroupKey::name()}, {"cat", "name"});
            const auto by_bucket =
                dftu_utils_test::ok(View::from_file(gz, idx)
                                        .group_by({GroupKey::cat()})
                                        .time_bucket(1000000)
                                        .agg(aggs)
                                        .collect()
                                        .get());
            frames_equal(by_bucket,
                         full_scan_frame(views::detail::scan::agg(
                             views::detail::scan::time_bucket(
                                 views::detail::scan::group_by(
                                     scan_plan, {GroupKey::cat()}),
                                 1000000),
                             aggs)),
                         {"cat", "time_bucket"});
        };
        check();
        append_member(200, "write", "STDIO", 50000000);
        build_tier_index(gz);
        check();
        append_member(400, "read", "POSIX", 90000000);
        build_tier_index(gz);
        check();
        const auto counter = dstd::make_shared<ScanCounter>();
        const auto totals =
            dftu_utils_test::ok(View::from_file(gz, idx)
                                    .count_scans(counter)
                                    .group_by({GroupKey::cat()})
                                    .agg({{AggOp::Count, "", "n"},
                                          {AggOp::Sum, "dur", "total"},
                                          {AggOp::Max, "ts", "last"}})
                                    .collect()
                                    .get());
        // The tier answers, so no chunk is read.
        CHECK(counter->chunks_scanned.load() == 0);
        REQUIRE(totals.num_rows() == 2);
        for (std::int64_t r = 0; r < totals.num_rows(); ++r) {
            const bool is_posix = bstr(totals, r, "cat") == "posix";
            CHECK(bnum(totals, r, "n") == (is_posix ? 400 : 200));
            CHECK(bnum(totals, r, "total") == (is_posix ? 400 : 200) * 50);
            CHECK(bnum(totals, r, "last") ==
                  (is_posix ? 90000000 + 599 * 100 : 50000000 + 399 * 100));
        }
    }
}
