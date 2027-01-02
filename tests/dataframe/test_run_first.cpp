// SPDX-License-Identifier: MIT
// An op after columns that the data names runs on the frame its input
// collects to, once the plan runs: the plan reads each input once per
// collect, building it reads none, and a frame past the memory budget gives a
// clean error.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dataframe/hooked_source.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/file_format_registry.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using test_types::frame;
using test_types::HookedSource;
using test_types::i64s;
using test_types::ints;
using test_types::materialized;

namespace {

constexpr std::int64_t ROWS = 12;

std::int64_t long_cell(std::int64_t column, std::int64_t row) {
    if (column == 0) return row % 4;
    if (column == 1) return row % 3;
    return row;
}

// Columns k, on, w of a long table, and how often it was read.
LazyFrame long_table(std::int64_t* scans) {
    return LazyFrame::scan(dstd::make_shared<HookedSource>(
        1, ROWS, std::initializer_list<dstd::StringView>{"k", "on", "w"},
        long_cell, [scans](std::int64_t at) {
            if (at == 0) ++*scans;
        }));
}

dstd::Result<DataFrame> collect(const LazyFrame& plan) {
    return default_runtime().submit(plan.collect()).get();
}

// Keeps the names an output is bound to and those of each frame it takes.
class NamesSink final : public SinkFactory {
   public:
    dstd::Vector<dstd::String> bound;
    dstd::Vector<dstd::Vector<dstd::String>> frames;
    int finalized = 0;
    int aborted = 0;

    dstd::StringView name() const override { return "test.names"; }

    dstd::Result<dstd::UniquePtr<SinkWriter>> bind(
        dstd::Span<const dstd::String> names, dstd::Span<const TypeId> types,
        dstd::Span<const dstd::Pair<dstd::String, dstd::String>>) override {
        CHECK(names.size() == types.size());
        bound.assign(names.begin(), names.end());
        return dstd::UniquePtr<SinkWriter>(dstd::make_unique<Writer>(*this));
    }

   private:
    struct Writer final : SinkWriter {
        explicit Writer(NamesSink& to) : to_(to) {}
        dstd::Result<void> write(const DataFrame& batch) override {
            to_.frames.push_back(dstd::to_strings(batch.names));
            return {};
        }
        dstd::Result<void> finalize() override {
            ++to_.finalized;
            return {};
        }
        void abort() override { ++to_.aborted; }
        NamesSink& to_;
    };
};

// Declares the columns of its first part and streams them all, each part with
// the columns it has.
class PartsSource final : public Source {
   public:
    explicit PartsSource(dstd::Vector<DataFrame> parts)
        : parts_(dstd::make_shared<const dstd::Vector<DataFrame>>(
              std::move(parts))) {}

    Schema schema() const override {
        Schema s;
        const DataFrame& first = parts_->front();
        for (std::size_t c = 0; c < first.columns.size(); ++c)
            s.fields.push_back(Field{dstd::String(first.names[c]),
                                     first.columns[c].data_type(), true});
        return s;
    }
    bool undeclared_columns() const override { return true; }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.filters.assign(req.filters.size(), Pushed::No);
        r.cursor = dstd::make_unique<test_types::FramePartsCursor>(parts_);
        return r;
    }

   private:
    dstd::SharedPtr<const dstd::Vector<DataFrame>> parts_;
};

DataFrame collected(const LazyFrame& plan) {
    return dftu_utils_test::ok(collect(plan));
}

dstd::Vector<dstd::String> names_of(const DataFrame& df) {
    return dstd::to_strings(df.names);
}

// A plan over two Int64 columns held in memory.
LazyFrame table(dstd::StringView a, dstd::Vector<std::int64_t> av,
                dstd::StringView b, dstd::Vector<std::int64_t> bv) {
    return lazy(frame({dstd::String(a), dstd::String(b)}, i64s(std::move(av)),
                      i64s(std::move(bv))));
}

dstd::Result<DataFrame> collect_at(const LazyFrame& plan,
                                   std::int64_t batch_size) {
    return default_runtime().submit(plan.collect(batch_size)).get();
}

constexpr std::int64_t BATCHES[] = {0, 1, 4096};

/// Checks that the best time of `deep` is under 20 times that of `shallow`,
/// plus 20 ms. The runs take turns, as a run on a busy machine waits for
/// threads, which the plan does not cost. A burst of load ends, so more runs
/// follow while the bound does not hold.
template <class Shallow, class Deep>
void check_growth(Shallow shallow_once, Deep deep_once) {
    std::uint64_t shallow = UINT64_MAX;
    std::uint64_t deep = UINT64_MAX;
    const auto holds = [&] { return deep < 20 * shallow + 20'000'000; };
    for (int run = 0; run < 5 || (run < 100 && !holds()); ++run) {
        shallow = std::min(shallow, shallow_once());
        deep = std::min(deep, deep_once());
    }
    CAPTURE(shallow);
    CAPTURE(deep);
    CHECK(holds());
}

}  // namespace

TEST_SUITE("run_first") {
    TEST_CASE("building a plan with a waiting op reads no input") {
        std::int64_t scans = 0;
        LazyFrame plan = long_table(&scans)
                             .pivot("k", "on", "w", "sum")
                             .tail(2)
                             .describe()
                             .unique();
        CHECK(scans == 0);
        (void)plan.schema();
        (void)plan.has_undeclared_columns();
        CHECK(scans == 0);
    }

    TEST_CASE(
        "each collect of a plan with a waiting op reads its input as the pivot "
        "does") {
        std::int64_t base_scans = 0;
        const LazyFrame pivot =
            long_table(&base_scans).pivot("k", "on", "w", "sum");
        const DataFrame whole = collected(pivot);
        const std::int64_t once = base_scans;
        REQUIRE(once > 0);

        std::int64_t scans = 0;
        LazyFrame tail =
            long_table(&scans).pivot("k", "on", "w", "sum").tail(2);
        const DataFrame two = collected(tail);
        CHECK(scans == once);
        CHECK(two.num_rows() == 2);
        CHECK(names_of(two) == names_of(whole));
        collected(tail);
        CHECK(scans == 2 * once);
    }

    TEST_CASE(
        "a join of a plan with a waiting op reads each input once per "
        "collect") {
        std::int64_t left_scans = 0;
        std::int64_t right_scans = 0;
        std::int64_t pivot_scans = 0;
        (void)collected(long_table(&pivot_scans).pivot("k", "on", "w", "sum"));
        const std::int64_t pivot_reads = pivot_scans;

        left_scans = right_scans = 0;
        LazyFrame left = long_table(&left_scans).select({"k", "w"});
        LazyFrame right =
            long_table(&right_scans).pivot("k", "on", "w", "sum").head(3);
        const DataFrame joined =
            collected(left.join(right, {"k"}, {"k"}, JoinHow::Left));
        CHECK(left_scans == 1);
        CHECK(right_scans == pivot_reads);
        CHECK(joined.num_rows() > 0);
    }

    TEST_CASE(
        "a frame past the memory budget gives the error that says what to do") {
        std::int64_t scans = 0;
        LazyFrame plan = long_table(&scans)
                             .pivot("k", "on", "w", "sum")
                             .tail(1)
                             .memory_budget(1);
        dstd::Result<DataFrame> got = collect(plan);
        REQUIRE(!got);
        const dstd::String message(got.error().message());
        CHECK(message.find("collect() first or raise the budget") !=
              dstd::String::npos);
        CHECK(message.find("tail") != dstd::String::npos);
    }

    TEST_CASE("a plan with no data-named column does not wait") {
        std::int64_t scans = 0;
        LazyFrame plan = long_table(&scans).tail(2).memory_budget(1);
        CHECK(collect(plan));
        CHECK(scans == 1);
    }

    TEST_CASE(
        "a deferred op builds its plan from the frame its input collects to") {
        std::int64_t scans = 0;
        dstd::Vector<dstd::String> seen;
        std::int64_t rows_seen = -1;
        LazyFrame plan =
            defer(long_table(&scans).pivot("k", "on", "w", "sum"), "keep_k",
                  [&](LazyFrame in) -> dstd::Result<LazyFrame> {
                      seen = in.schema().empty()
                                 ? dstd::Vector<dstd::String>{}
                                 : dstd::Vector<dstd::String>{"known"};
                      rows_seen = collected(in).num_rows();
                      return in.select({"k"});
                  });
        CHECK(scans == 0);
        const DataFrame out = collected(plan);
        CHECK(names_of(out) == dstd::Vector<dstd::String>{"k"});
        CHECK(rows_seen == 4);
        CHECK(seen == dstd::Vector<dstd::String>{"known"});
    }

    TEST_CASE(
        "a frame step gets the frame its input collects to and gives its "
        "result") {
        std::int64_t scans = 0;
        std::int64_t rows_seen = -1;
        LazyFrame plan = defer_frame(
            long_table(&scans).pivot("k", "on", "w", "sum"), "first_two",
            [&](DataFrame in) -> dstd::Result<DataFrame> {
                rows_seen = in.num_rows();
                return in.head(2);
            });
        CHECK(scans == 0);
        const DataFrame out = collected(plan);
        CHECK(rows_seen == 4);
        CHECK(out.num_rows() == 2);
        CHECK(scans == 1);
    }

    TEST_CASE("a frame step runs after the deferred op before it") {
        std::int64_t scans = 0;
        dstd::Vector<dstd::String> seen;
        LazyFrame later =
            defer(long_table(&scans).pivot("k", "on", "w", "sum"), "keep_k",
                  [](LazyFrame in) -> dstd::Result<LazyFrame> {
                      return in.select({"k"});
                  });
        LazyFrame plan =
            defer_frame(std::move(later), "read_names",
                        [&](DataFrame in) -> dstd::Result<DataFrame> {
                            seen = dstd::to_strings(in.names);
                            return in;
                        });
        const DataFrame out = collected(plan);
        CHECK(seen == dstd::Vector<dstd::String>{"k"});
        CHECK(names_of(out) == dstd::Vector<dstd::String>{"k"});
    }

    TEST_CASE("a frame step that fails ends the plan with its error") {
        std::int64_t scans = 0;
        LazyFrame plan =
            defer_frame(long_table(&scans).pivot("k", "on", "w", "sum"),
                        "refuse", [](DataFrame) -> dstd::Result<DataFrame> {
                            return common::make_error<"the step refused">(
                                common::ErrorCode::InvalidArgument);
                        });
        auto out = collect(plan);
        REQUIRE_FALSE(out);
        CHECK(dstd::String(out.error().message()).find("the step refused") !=
              dstd::String::npos);
    }

    TEST_CASE(
        "a replayed op that fails to build ends the plan with its error") {
        std::int64_t scans = 0;
        const LazyFrame plain = table("a", {1, 2}, "b", {3, 4});
        const dstd::Vector<dstd::String> missing = {"zz"};
        LazyFrame bad =
            defer(long_table(&scans).pivot("k", "on", "w", "sum"), "join",
                  [&](LazyFrame in) -> dstd::Result<LazyFrame> {
                      return in.join(plain, missing);
                  });
        for (const std::int64_t batch : BATCHES) {
            INFO("batch " << batch);
            auto out = collect_at(bad, batch);
            REQUIRE_FALSE(out);
            CHECK(dstd::String(out.error().message())
                      .find("no right column named zz") != dstd::String::npos);
        }
        LazyFrame later = defer(
            std::move(bad), "head",
            [](LazyFrame in) -> dstd::Result<LazyFrame> { return in.head(1); });
        auto out = collect(later);
        REQUIRE_FALSE(out);
        CHECK(dstd::String(out.error().message())
                  .find("no right column named zz") != dstd::String::npos);
    }

    TEST_CASE(
        "the analysis of a waiting plan reports the rows that collect gives") {
        std::int64_t scans = 0;
        LazyFrame plan =
            defer(long_table(&scans).pivot("k", "on", "w", "sum").head(0),
                  "count", [](LazyFrame in) -> dstd::Result<LazyFrame> {
                      return in.reduce(Agg::CountValid);
                  });
        const DataFrame out = collected(plan);
        REQUIRE(out.num_rows() == 1);
        auto analyzed = default_runtime().submit(plan.explain_analyze()).get();
        REQUIRE(analyzed);
        const std::size_t none = analyzed->rfind("rows out 0,");
        const std::size_t one = analyzed->rfind("rows out 1,");
        REQUIRE(none != dstd::String::npos);
        REQUIRE(one != dstd::String::npos);
        CHECK(none < one);
    }

    TEST_CASE("the analysis of a plan with a waiting operand collects it") {
        std::int64_t scans = 0;
        const LazyFrame counted =
            defer(long_table(&scans).pivot("k", "on", "w", "sum").head(0),
                  "count", [](LazyFrame in) -> dstd::Result<LazyFrame> {
                      return in.reduce(Agg::CountValid);
                  });
        LazyFrame plan =
            defer(long_table(&scans).pivot("k", "on", "w", "sum"), "concat",
                  [&](LazyFrame in) -> dstd::Result<LazyFrame> {
                      return in.concat(counted);
                  });
        const DataFrame out = collected(plan);
        auto analyzed = default_runtime().submit(plan.explain_analyze()).get();
        REQUIRE(analyzed);
        const dstd::String want = dstd::fmt<"rows out {},">(out.num_rows());
        const std::size_t last = analyzed->rfind("rows out ");
        REQUIRE(last != dstd::String::npos);
        CHECK(analyzed->rfind(want) == last);
    }

    TEST_CASE("a describe of a pivot with no rows is the eager describe") {
        std::int64_t scans = 0;
        LazyFrame plan =
            long_table(&scans).pivot("k", "on", "w", "sum").head(0).describe();
        const DataFrame got = collected(plan);
        const DataFrame want =
            collected(long_table(&scans).pivot("k", "on", "w", "sum").head(0))
                .describe();
        CHECK(names_of(got) == names_of(want));
        CHECK(names_of(got).size() > 1);
    }

    TEST_CASE(
        "a join after a pivot or dummies plan with no rows is the eager join "
        "at each join kind and batch size") {
        std::int64_t scans = 0;
        const LazyFrame plain = table("k", {0, 1, 2, 3}, "v", {10, 20, 30, 40});
        struct Case {
            JoinHow how;
            std::int64_t rows;
        };
        const Case cases[] = {{JoinHow::Left, 0},
                              {JoinHow::Inner, 0},
                              {JoinHow::Right, 4},
                              {JoinHow::Outer, 4}};
        for (const Case& c : cases) {
            for (const std::int64_t batch : BATCHES) {
                CAPTURE(static_cast<int>(c.how));
                CAPTURE(batch);
                LazyFrame empty = long_table(&scans).to_dummies("on").head(0);
                const DataFrame got = dftu_utils_test::ok(
                    collect_at(empty.join(plain, {"k"}, {"k"}, c.how), batch));
                CHECK(got.num_rows() == c.rows);
                CHECK(names_of(got).size() == 6);
            }
        }
    }

    TEST_CASE(
        "a filter and a with_column after a second join read the columns "
        "they name, not the ones that sit in their place once the pivot "
        "names its columns") {
        std::int64_t scans = 0;
        const LazyFrame left = table("k", {0, 1, 2, 3}, "v", {10, 20, 30, 40});
        const LazyFrame zs = table("k", {0, 1, 2, 3}, "z", {0, 1, 0, 1});
        const LazyFrame joined =
            left.join(long_table(&scans).pivot("k", "on", "w", "sum"), {"k"},
                      {"k"}, JoinHow::Left)
                .join(zs, {"k"}, {"k"}, JoinHow::Left);
        const dstd::Vector<dstd::String> planned = joined.schema();
        REQUIRE(planned.size() == 3);
        REQUIRE(planned[2] == "z");
        for (const std::int64_t batch : BATCHES) {
            CAPTURE(batch);
            const DataFrame kept = dftu_utils_test::ok(collect_at(
                joined.filter(expr_col(2) > std::int64_t{0}), batch));
            CHECK(ints(materialized(kept, "k")) ==
                  dstd::Vector<std::int64_t>{1, 3});
            CHECK(ints(materialized(kept, "z")) ==
                  dstd::Vector<std::int64_t>{1, 1});

            const DataFrame summed = dftu_utils_test::ok(collect_at(
                joined.with_column(
                    "y", expr_binary(BinaryOp::Add, expr_col(2), expr_col(1))),
                batch));
            CHECK(ints(materialized(summed, "y")) ==
                  dstd::Vector<std::int64_t>{10, 21, 30, 41});
        }
    }

    TEST_CASE(
        "an expression step after a frame step with declared names reads the "
        "frame the step gives") {
        std::int64_t scans = 0;
        const LazyFrame left = table("k", {0, 1, 2, 3}, "v", {10, 20, 30, 40});
        const LazyFrame joined =
            left.join(long_table(&scans).pivot("k", "on", "w", "sum"), {"k"},
                      {"k"}, JoinHow::Left);
        const dstd::Vector<dstd::String> pick = {"k", "v"};
        const LazyFrame stepped = defer_frame(
            joined, "pick",
            [pick](DataFrame in) -> dstd::Result<DataFrame> {
                return in.select(pick);
            },
            dstd::Vector<dstd::String>{"k", "v"});
        REQUIRE(stepped.schema() == pick);
        for (const std::int64_t batch : BATCHES) {
            CAPTURE(batch);
            const DataFrame kept = dftu_utils_test::ok(collect_at(
                stepped.filter(expr_col(1) > std::int64_t{15}), batch));
            CHECK(ints(materialized(kept, "k")) ==
                  dstd::Vector<std::int64_t>{1, 2, 3});
            const DataFrame summed = dftu_utils_test::ok(collect_at(
                stepped.with_column(
                    "y", expr_binary(BinaryOp::Add, expr_col(0), expr_col(1))),
                batch));
            CHECK(ints(materialized(summed, "y")) ==
                  dstd::Vector<std::int64_t>{10, 21, 32, 43});
        }
    }

    TEST_CASE("to_dummies of a plan with no rows gives no dummy column") {
        std::int64_t scans = 0;
        const LazyFrame none =
            long_table(&scans).filter(expr_col(2) > std::int64_t{1000});
        const dstd::Vector<dstd::String> want = {"k", "w"};
        const DataFrame eager =
            dftu_utils_test::ok(collected(none).to_dummies("on"));
        CHECK(names_of(eager) == want);
        CHECK(eager.num_rows() == 0);
        for (const std::int64_t batch : BATCHES) {
            CAPTURE(batch);
            const DataFrame got =
                dftu_utils_test::ok(collect_at(none.to_dummies("on"), batch));
            CHECK(names_of(got) == want);
            CHECK(got.num_rows() == 0);
        }
    }

    TEST_CASE(
        "to_dummies of a plan with no rows replaces only the first of repeated "
        "names, as the eager frame does") {
        for (const std::int64_t rows : {std::int64_t{0}, std::int64_t{2}}) {
            CAPTURE(rows);
            dstd::Vector<std::int64_t> first(static_cast<std::size_t>(rows));
            dstd::Vector<std::int64_t> second(static_cast<std::size_t>(rows));
            for (std::int64_t r = 0; r < rows; ++r) {
                first[static_cast<std::size_t>(r)] = r + 1;
                second[static_cast<std::size_t>(r)] = r + 7;
            }
            const DataFrame repeated =
                frame({"a", "a", "v"}, i64s(first), i64s(second), i64s(first));
            const DataFrame eager =
                dftu_utils_test::ok(repeated.to_dummies("a"));
            for (const std::int64_t batch : BATCHES) {
                CAPTURE(batch);
                const DataFrame got = dftu_utils_test::ok(
                    collect_at(lazy(repeated.share()).to_dummies("a"), batch));
                CHECK(names_of(got) == names_of(eager));
                CHECK(got.num_rows() == rows);
            }
        }
    }

    TEST_CASE(
        "to_dummies of a list column is refused with no row as it is with "
        "rows") {
        for (const std::int64_t rows : {std::int64_t{0}, std::int64_t{2}}) {
            CAPTURE(rows);
            const dstd::Vector<std::int32_t> offsets =
                rows == 0 ? dstd::Vector<std::int32_t>{0}
                          : dstd::Vector<std::int32_t>{0, 1, 3};
            const dstd::Vector<std::int64_t> children =
                rows == 0 ? dstd::Vector<std::int64_t>{}
                          : dstd::Vector<std::int64_t>{1, 2, 3};
            DataFrame listed =
                frame({"v"}, i64s(dstd::Vector<std::int64_t>(
                                 static_cast<std::size_t>(rows), 0)));
            listed.names.push_back(dstd::SharedString("q"));
            listed.columns.push_back(Series::list(
                offsets,
                Series::flat_i64(children.data(),
                                 static_cast<std::int64_t>(children.size()))));
            const auto eager = listed.to_dummies("q");
            REQUIRE(!eager);
            const dstd::String want(eager.error().message());
            CHECK(want.find("column 'q' has type 'list'") !=
                  dstd::String::npos);
            for (const std::int64_t batch : BATCHES) {
                CAPTURE(batch);
                const auto got =
                    collect_at(lazy(listed.share()).to_dummies("q"), batch);
                REQUIRE(!got);
                CHECK(dstd::String(got.error().message()) == want);
            }
        }
    }

    TEST_CASE(
        "a plan lists a column without its type only after a data-named op "
        "and a step that lists names") {
        std::int64_t scans = 0;
        const LazyFrame described = long_table(&scans).describe();
        CHECK_FALSE(described.holds_untyped_columns());
        CHECK(described.select({"statistic", "w"}).holds_untyped_columns());
        CHECK(long_table(&scans)
                  .pivot("k", "on", "w", "sum")
                  .select({"k"})
                  .holds_untyped_columns());
        CHECK_FALSE(
            long_table(&scans).select({"k", "w"}).holds_untyped_columns());
        const dstd::Vector<dstd::String> pick = {"k", "w"};
        const auto keep = [pick](DataFrame in) -> dstd::Result<DataFrame> {
            return in.select(pick);
        };
        const LazyFrame named =
            defer_frame(long_table(&scans), "pick", keep,
                        dstd::Vector<dstd::String>{"k", "w"});
        CHECK(named.schema() == pick);
        CHECK_FALSE(named.holds_untyped_columns());
        CHECK(defer_frame(described, "pick", keep,
                          dstd::Vector<dstd::String>{"k", "w"})
                  .holds_untyped_columns());
    }

    TEST_CASE("a plan that reads no data-named column never waits") {
        // The same chain at two depths: a cost that grows faster than the plan
        // does shows in the ratio of the times, whatever else the machine is
        // running. The wall time of one run is not a fair test under ctest -j.
        const LazyFrame leaf = table("k", {0, 1, 2}, "v", {1, 2, 3});
        auto right_nested = [&](int depth, bool join) {
            LazyFrame plan = leaf;
            for (int level = 1; level <= depth; ++level)
                plan = join ? leaf.join(plan, {"k"}, {"k"}, JoinHow::Inner,
                                        dstd::fmt<"_{}">(level))
                            : leaf.concat(plan);
            return plan;
        };
        auto time_once = [&](const LazyFrame& plan, std::int64_t rows) {
            const std::uint64_t start = dstd::steady_now_ns();
            const DataFrame got =
                dftu_utils_test::ok(collect(plan.memory_budget(1)));
            const std::uint64_t took = dstd::steady_now_ns() - start;
            CHECK(got.num_rows() == rows);
            return took;
        };
        for (const bool join : {false, true}) {
            CAPTURE(join);
            const LazyFrame shallow_plan = right_nested(20, join);
            const LazyFrame deep_plan = right_nested(60, join);
            // Three times the depth: linear is 3 times the time, and 20 times
            // is far beyond any growth that is slower than cubic.
            check_growth([&] { return time_once(shallow_plan, join ? 3 : 63); },
                         [&] { return time_once(deep_plan, join ? 3 : 183); });
        }
    }

    TEST_CASE(
        "a join that collects the pivot beside it holds it to the memory "
        "budget as the pivot on the left does") {
        std::int64_t scans = 0;
        const LazyFrame plain = table("k", {0, 1, 2, 3}, "v", {10, 20, 30, 40});
        const LazyFrame pivot = long_table(&scans).pivot("k", "on", "w", "sum");
        for (const LazyFrame& plan :
             {plain.join(pivot, {"k"}, {"k"}, JoinHow::Inner),
              pivot.join(plain, {"k"}, {"k"}, JoinHow::Inner)}) {
            dstd::Result<DataFrame> got = collect(plan.memory_budget(1));
            REQUIRE(!got);
            const dstd::String message(got.error().message());
            CHECK(message.find("collect() first or raise the budget") !=
                  dstd::String::npos);
            CHECK(message.find("memory budget of 1 byte,") !=
                  dstd::String::npos);
        }
        CHECK(collect(plain.join(pivot, {"k"}, {"k"}, JoinHow::Inner)));
    }

    TEST_CASE(
        "a concat of a projection of a pivot and a plain plan is the union "
        "of their columns") {
        std::int64_t scans = 0;
        const LazyFrame plan =
            long_table(&scans)
                .pivot("k", "on", "w", "sum")
                .select({"k"})
                .concat(table("v", {7, 8}, "k", {1, 2}).select({"v"}));
        REQUIRE(plan.status());
        const DataFrame got = collected(plan);
        CHECK(names_of(got) == dstd::Vector<dstd::String>{"k", "v"});
        CHECK(got.num_rows() == 4 + 2);
    }
    TEST_CASE(
        "a concat after a semi or anti join of a pivot is the union of the "
        "columns, whichever side the join is on") {
        std::int64_t scans = 0;
        const LazyFrame pivot = long_table(&scans).pivot("k", "on", "w", "sum");
        const LazyFrame left = table("k", {1, 2, 3}, "v", {10, 20, 30});
        const LazyFrame other = table("k", {4}, "u", {40});
        for (const JoinHow how : {JoinHow::Semi, JoinHow::Anti}) {
            CAPTURE(how);
            const LazyFrame joined = left.join(pivot, {"k"}, {"k"}, how);
            const dstd::Vector<std::int64_t> kept =
                how == JoinHow::Semi ? dstd::Vector<std::int64_t>{1, 2, 3}
                                     : dstd::Vector<std::int64_t>{};
            for (const std::int64_t batch : BATCHES) {
                CAPTURE(batch);
                const DataFrame first = dftu_utils_test::ok(
                    collect_at(joined.concat(other), batch));
                CHECK(names_of(first) ==
                      dstd::Vector<dstd::String>{"k", "v", "u"});
                dstd::Vector<std::int64_t> first_keys = kept;
                first_keys.push_back(4);
                CHECK(ints(materialized(first, "k")) == first_keys);

                const DataFrame second = dftu_utils_test::ok(
                    collect_at(other.concat(joined), batch));
                CHECK(names_of(second) ==
                      dstd::Vector<dstd::String>{"k", "u", "v"});
                dstd::Vector<std::int64_t> second_keys{4};
                for (const std::int64_t k : kept) second_keys.push_back(k);
                CHECK(ints(materialized(second, "k")) == second_keys);
            }
        }
    }

    TEST_CASE(
        "a plan that concatenates itself level on level builds in step "
        "with its size") {
        // Each level reads the plan below it once, however many paths reach
        // it. The ratio of the times of two depths, each the best of runs
        // taken in turn, shows a cost that doubles with each level, whatever
        // else the machine is running.
        const LazyFrame leaf = table("k", {0, 1, 2}, "v", {1, 2, 3});
        const LazyFrame pivot =
            table("k", {0, 1}, "on", {5, 6}).pivot("k", "on", "k", "sum");
        auto build_once = [](const LazyFrame& leaf_plan, int depth) {
            LazyFrame plan = leaf_plan;
            const std::uint64_t start = dstd::steady_now_ns();
            for (int level = 0; level < depth; ++level)
                plan = plan.concat(plan);
            const std::uint64_t took = dstd::steady_now_ns() - start;
            CHECK(plan.status());
            return took;
        };
        for (const LazyFrame& base : {leaf, pivot}) {
            // Eight more levels: a doubling cost is 256 times the time.
            check_growth([&] { return build_once(base, 16); },
                         [&] { return build_once(base, 24); });
        }
    }

    TEST_CASE("each step after a numbered pivot does as on its frame") {
        // Columns n, k and, named by the data, "0" and "1".
        const LazyFrame numbered =
            lazy(frame({"k", "on", "w"}, i64s({0, 0, 1, 1, 2, 2}),
                       i64s({0, 1, 0, 1, 0, 1}), i64s({5, 6, 7, 8, 9, 5})))
                .pivot("k", "on", "w", "sum")
                .with_row_index("n");
        const LazyFrame lists =
            lazy(frame({"k", "on", "w"}, i64s({0, 1}), i64s({0, 0}),
                       Series::list(dstd::Vector<std::int32_t>{0, 2, 3},
                                    i64s({4, 5, 6}))))
                .pivot("k", "on", "w", "first")
                .with_row_index("n");
        const LazyFrame other =
            lazy(frame({"0", "lo", "hi", "z"}, i64s({5, 7, 9}), i64s({4, 6, 8}),
                       i64s({6, 7, 9}), i64s({1, 2, 3})));
        const LazyFrame right =
            lazy(frame({"n", "0"}, i64s({7, 8}), i64s({1, 2})));

        struct Step {
            const char* name;
            LazyFrame (*run)(const LazyFrame& in, const LazyFrame& other);
        };
        static const dstd::Vector<GroupAgg> totals{{Agg::Sum, "0", "t"}};
        const Step steps[] = {
            {"select", [](auto& in, auto&) { return in.select({"0", "n"}); }},
            {"drop", [](auto& in, auto&) { return in.drop({"0"}); }},
            {"rename_columns",
             [](auto& in, auto&) { return in.rename_columns({"0"}, {"a"}); }},
            {"slice", [](auto& in, auto&) { return in.slice(1, 1); }},
            {"tail", [](auto& in, auto&) { return in.tail(1); }},
            {"drop_nulls", [](auto& in, auto&) { return in.drop_nulls(); }},
            {"take",
             [](auto& in, auto&) {
                 return in.take(dftu_utils_test::span_of<std::int64_t>({2, 0}));
             }},
            {"reverse", [](auto& in, auto&) { return in.reverse(); }},
            {"with_row_index",
             [](auto& in, auto&) { return in.with_row_index("m"); }},
            {"null_count", [](auto& in, auto&) { return in.null_count(); }},
            {"unpivot",
             [](auto& in, auto&) { return in.unpivot({"n"}, {"0", "1"}); }},
            {"topk", [](auto& in, auto&) { return in.topk("0", 2); }},
            {"group_by",
             [](auto& in, auto&) { return in.group_by("1", totals); }},
            {"grouped sum",
             [](auto& in, auto&) { return in.group_by({"1"}).sum(); }},
            {"grouped sum by a listed key",
             [](auto& in, auto&) { return in.group_by({"n"}).sum(); }},
            {"reduce", [](auto& in, auto&) { return in.reduce(Agg::Sum); }},
            {"sort_by", [](auto& in, auto&) { return in.sort_by("0", true); }},
            {"sort_by_multi",
             [](auto& in, auto&) { return in.sort_by_multi({"1", "0"}); }},
            {"unique", [](auto& in, auto&) { return in.unique({"1"}); }},
            {"drop_duplicates",
             [](auto& in, auto&) { return in.drop_duplicates({"1"}); }},
            {"to_front", [](auto& in, auto&) { return in.to_front({"0"}); }},
            {"sample", [](auto& in, auto&) { return in.sample(2); }},
            {"head_by", [](auto& in, auto&) { return in.head_by({"1"}, 1); }},
            {"is_duplicated",
             [](auto& in, auto&) { return in.is_duplicated(); }},
            {"group_by_dynamic",
             [](auto& in, auto&) {
                 return in.group_by_dynamic("0", 2, 2, totals);
             }},
            {"join", [](auto& in,
                        auto& o) { return in.join(o, {"0"}, JoinHow::Outer); }},
            {"join on the right",
             [](auto& in, auto& o) { return o.join(in, {"0"}); }},
            {"concat", [](auto& in, auto&) { return in.concat(in); }},
            {"compare_agg",
             [](auto& in, auto&) { return in.compare_agg(in, 2); }},
            {"compare_agg of a listed key",
             [](auto& in, auto&) { return in.compare_agg(in, 1); }},
            {"asof",
             [](auto& in, auto& o) {
                 return in.asof(o, "0", {}, AsofDirection::Backward);
             }},
            {"asof on the right",
             [](auto& in, auto& o) {
                 return o.asof(in, "0", {}, AsofDirection::Backward);
             }},
            {"interval",
             [](auto& in, auto& o) {
                 return in.interval(o, "0", "lo", "hi", {});
             }},
            {"interval on the right",
             [](auto& in, auto& o) {
                 return o.interval(in, "0", "0", "1", {}, true);
             }},
            {"pivot",
             [](auto& in, auto&) { return in.pivot("n", "0", "1", "sum"); }},
            {"to_dummies", [](auto& in, auto&) { return in.to_dummies("0"); }},
            {"describe", [](auto& in, auto&) { return in.describe(); }},
            {"frame_op",
             [](auto& in, auto&) {
                 return in.frame_op("dftu.frame.reverse", OpArgs{});
             }},
            {"unnest", [](auto& in, auto&) { return in.unnest("0"); }},
            {"explode", [](auto& in, auto&) { return in.explode("0"); }},
        };
        for (const Step& step : steps) {
            const dstd::StringView name(step.name);
            CAPTURE(name);
            const LazyFrame& in =
                name == "unnest" || name == "explode" ? lists : numbered;
            const LazyFrame held = lazy(collected(in));
            const auto want = collect(step.run(held, other));
            REQUIRE(want);
            for (const std::uint64_t budget :
                 {memory::NO_SPILL_BUDGET, std::uint64_t{1} << 20}) {
                CAPTURE(budget);
                const auto got =
                    collect(step.run(in, other).memory_budget(budget));
                const dstd::String error(got ? dstd::StringView{}
                                             : got.error().message());
                CAPTURE(error);
                CHECK(got);
                if (!got) continue;
                CHECK(names_of(*got) == names_of(*want));
                test_types::check_cell_texts(*got, *want);
            }
        }
        // A name that neither the plan nor its data has is an error still.
        CHECK(!collect(numbered.unnest("none")));
        CHECK(!collect(
            numbered.asof(right, "none", {}, AsofDirection::Backward)));
    }

    TEST_CASE("a sink is bound to the columns the data names") {
        const LazyFrame rows = lazy(frame({"k", "on", "w"}, i64s({0, 0, 1}),
                                          i64s({0, 1, 0}), i64s({5, 6, 7})));
        const LazyFrame numbered =
            rows.pivot("k", "on", "w", "sum").with_row_index("n");
        auto sink = dstd::make_shared<NamesSink>();
        REQUIRE(register_sink(sink));
        for (const LazyFrame& plan : {rows, numbered, numbered.slice(9, 1)}) {
            sink->frames.clear();
            const auto wrote =
                default_runtime().submit(plan.sink("test.names", {}, 0)).get();
            CHECK(wrote);
            CHECK(sink->bound == names_of(collected(plan)));
            for (const auto& names : sink->frames) CHECK(names == sink->bound);
        }
        CHECK(unregister_sink("test.names"));
    }

    TEST_CASE("a sink refuses a frame with other columns than its output") {
        auto sink = dstd::make_shared<NamesSink>();
        REQUIRE(register_sink(sink));
        const auto a = [] { return frame({"a"}, i64s({1, 2})); };
        const auto ab = [] { return frame({"a", "b"}, i64s({3}), i64s({4})); };
        const auto run = [&](const LazyFrame& plan) {
            sink->frames.clear();
            sink->finalized = sink->aborted = 0;
            return default_runtime().submit(plan.sink("test.names", {})).get();
        };
        const auto scan = [](DataFrame first, DataFrame second) {
            dstd::Vector<DataFrame> parts;
            parts.push_back(std::move(first));
            parts.push_back(std::move(second));
            return LazyFrame::scan(
                dstd::make_shared<PartsSource>(std::move(parts)));
        };

        CHECK(run(scan(ab(), ab())));
        CHECK(sink->frames.size() == 2);
        CHECK(sink->finalized == 1);

        const auto wrote = run(scan(a(), ab()));
        REQUIRE(!wrote);
        const dstd::String error(wrote.error().message());
        CAPTURE(error);
        CHECK(error.find("'b'") != dstd::String::npos);
        CHECK(error.find("select the columns") != dstd::String::npos);
        CHECK(sink->frames.size() == 1);
        CHECK(sink->finalized == 0);
        CHECK(sink->aborted == 1);

        CHECK(run(scan(a(), ab()).select({"a"})));
        CHECK(sink->bound == dstd::Vector<dstd::String>{"a"});
        CHECK(sink->frames.size() == 2);
        CHECK(unregister_sink("test.names"));
    }

    TEST_CASE("a sink over no rows runs its plan once") {
        auto sink = dstd::make_shared<NamesSink>();
        REQUIRE(register_sink(sink));
        int runs = 0;
        std::int64_t rows = 0;
        const auto counter = dstd::make_shared<dataframe::detail::Tap>();
        counter->open = [&] {
            ++runs;
            return dataframe::detail::TapRun{
                [&](const DataFrame& df, std::int64_t) -> dstd::Result<void> {
                    rows += df.num_rows();
                    return {};
                },
                [] { return dstd::Result<void>{}; }};
        };
        const LazyFrame table = dataframe::detail::tap(
            lazy(frame({"k", "on", "w"}, i64s({0, 0, 1}), i64s({0, 1, 0}),
                       i64s({5, 6, 7}))),
            counter);
        const LazyFrame numbered =
            table.pivot("k", "on", "w", "sum").with_row_index("n");
        const LazyFrame plans[] = {
            numbered.slice(9, 1),
            numbered.filter(col(0) > std::int64_t{9}),
            table.filter(col(0) > std::int64_t{9}),
        };
        for (const LazyFrame& plan : plans) {
            const dstd::Vector<dstd::String> want = names_of(collected(plan));
            runs = 0;
            rows = 0;
            sink->finalized = 0;
            sink->frames.clear();
            const auto wrote =
                default_runtime().submit(plan.sink("test.names", {})).get();
            REQUIRE(wrote);
            CHECK(wrote->rows == 0);
            CHECK(wrote->batches == 0);
            CHECK(sink->frames.empty());
            CHECK(sink->finalized == 1);
            CHECK(sink->bound == want);
            CHECK(runs == 1);
            CHECK(rows == 3);
        }
        CHECK(unregister_sink("test.names"));
    }
}
