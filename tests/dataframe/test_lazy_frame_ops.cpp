// SPDX-License-Identifier: MIT
// Lazy unnest, compare_agg and the generic frame_op plan step: schema, explain,
// parity with the eager op under morsels, the C ABI and the registry rows.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/nested_cells.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dataframe/udf.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

void check_pct_same(const DataFrame& got, const DataFrame& want) {
    const Series pct = got.column("pct_n").materialize();
    const Series expected = want.column("pct_n").materialize();
    REQUIRE(pct.length() == expected.length());
    for (std::int64_t r = 0; r < pct.length(); ++r) {
        REQUIRE(pct.is_null(r) == expected.is_null(r));
        if (!pct.is_null(r))
            CHECK(pct.data<double>()[r] == expected.data<double>()[r]);
    }
}

// pid = [1, 2, 3], tk = [[{read, 5}, {write, 7}], [], [{open, 9}]]
DataFrame make_nested() {
    std::int64_t counts[3] = {5, 7, 9};
    dstd::Vector<Series> fields;
    fields.push_back(Series::strings(
        dftu_utils_test::span_of<dstd::StringView>({"read", "write", "open"})));
    fields.push_back(Series::flat_i64(counts, 3));
    DataFrame df = test_types::frame(
        {"pid", "tk"}, i64s({1, 2, 3}),
        Series::list(dftu_utils_test::span_of<std::int32_t>({0, 2, 2, 3}),
                     Series::structs({"value", "count"}, std::move(fields))));
    return df;
}

DataFrame make_base() {
    DataFrame df = test_types::frame({"k", "n"}, i64s({2, 1}), i64s({10, 20}));
    return df;
}

DataFrame make_variant() {
    DataFrame df = test_types::frame({"k", "n"}, i64s({1, 3}), i64s({15, 7}));
    return df;
}

std::int64_t rows_via_lazy_op(const dftu_op_desc* op,
                              const dftu_lazyframe* const* in, std::uint32_t n,
                              const OpArgs& args) {
    dftu_lazyframe* via = dftu_op_run_lazy(op, in, n, args);
    REQUIRE(via);
    dftu_dataframe* out = dftu_lazyframe_collect(via, 0);
    REQUIRE(out);
    const std::int64_t rows = dftu_dataframe_num_rows(out);
    dftu_dataframe_free(out);
    dftu_lazyframe_free(via);
    return rows;
}

LazyFrame scan(DataFrame df) {
    return LazyFrame::scan(dstd::make_shared<InMemorySource>(std::move(df)));
}

// A plan step whose columns are only known once it runs: a registry op with no
// native lazy twin (a frame op that has one runs as that op, with a schema).
// It adds the column "rn", the row number.
LazyFrame row_numbered(DataFrame df) {
    dstd::Vector<dftu_window_spec> specs(1);
    specs[0] = dftu_window_spec{};
    specs[0].func = DFTU_WINDOW_ROW_NUMBER;
    specs[0].out = "rn";
    OpArgs args;
    args.strlist(1, {}).strlist(2, {}).winlist(3, specs);
    return scan(std::move(df)).frame_op("dftu.frame.window", args);
}

DataFrame row_numbered_eager(const DataFrame& df) {
    dftracer::utils::dataframe::WindowColumn w{};
    w.func = dftracer::utils::dataframe::WindowFunc::RowNumber;
    w.out = "rn";
    return dftu_utils_test::ok(dftracer::utils::dataframe::window(
        df, {}, {},
        dftu_utils_test::span_of<dftracer::utils::dataframe::WindowColumn>(
            {w})));
}

dstd::Vector<DataFrame> list_of(DataFrame a, DataFrame b) {
    dstd::Vector<DataFrame> out;
    out.push_back(std::move(a));
    out.push_back(std::move(b));
    return out;
}

// One morsel for each frame, also when it has no rows.
class MorselsCursor : public Cursor {
   public:
    explicit MorselsCursor(dstd::Span<const DataFrame> frames) {
        for (const DataFrame& f : frames) frames_.push_back(f.share());
    }
    dftracer::utils::coro::CoroTask<MorselResult> next(std::int64_t) override {
        if (at_ == frames_.size()) co_return dstd::nullopt;
        Morsel m;
        m.rows = frames_[at_].num_rows();
        m.columns = std::move(frames_[at_++].columns);
        co_return dstd::Optional<Morsel>(std::move(m));
    }

   private:
    dstd::Vector<DataFrame> frames_;
    std::size_t at_ = 0;
};

dstd::Vector<dstd::Pair<dstd::String, TypeId>> columns_of(const DataFrame& df) {
    dstd::Vector<dstd::Pair<dstd::String, TypeId>> out;
    for (std::size_t c = 0; c < df.names.size(); ++c)
        out.emplace_back(dstd::String(df.names[c].view()),
                         df.columns[c].type());
    return out;
}

LazyFrame windowed(const LazyFrame& plan, dftu_window_func func) {
    dstd::Vector<dftu_window_spec> specs(1);
    specs[0] = dftu_window_spec{};
    specs[0].func = func;
    specs[0].value = "n";
    specs[0].out = "w";
    const char* const partition[] = {"k"};
    const char* const order[] = {"n"};
    OpArgs args;
    args.strlist(1, partition).strlist(2, order).winlist(3, specs);
    return plan.frame_op("dftu.frame.window", args, {}, {"k", "n", "w"});
}

// The first `rows` rows of make_nested in one morsel, or the given ones, with
// the list first and its type left out of the schema.
class UnknownListSource : public Source {
   public:
    explicit UnknownListSource(std::int64_t rows = 3) {
        const DataFrame df = make_nested().head(rows);
        frames_.push_back(test_types::frame(
            {"tk", "pid"}, df.columns[1].share(), df.columns[0].share()));
    }
    explicit UnknownListSource(dstd::Vector<DataFrame> frames)
        : frames_(std::move(frames)) {}
    dftracer::utils::dataframe::Schema schema() const override {
        dftracer::utils::dataframe::Schema out;
        out.fields = {
            {"tk", dftracer::utils::dataframe::scalar(TypeId::Unknown), true},
            {"pid", dftracer::utils::dataframe::scalar(TypeId::Int64), true}};
        return out;
    }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult out;
        out.cursor = dstd::make_unique<MorselsCursor>(frames_);
        out.filters.assign(req.filters.size(), Pushed::No);
        return out;
    }

   private:
    dstd::Vector<DataFrame> frames_;
};

int g_bind_count = 0;

// A function and an aggregate that count how often they are bound.
struct CountedPlus {
    static constexpr const char* NAME = "lazy_ops_counted_plus";
    static dstd::Result<dstd::UniquePtr<CountedPlus>> bind(UdfBind& bind) {
        ++g_bind_count;
        bind.result(TypeId::Int64);
        return dstd::make_unique<CountedPlus>();
    }
    dstd::Result<Column> exec(UdfBatch& batch) const {
        dstd::Vector<std::int64_t> out;
        const auto values = batch.arg(0).values<std::int64_t>();
        for (const std::int64_t v : values) out.push_back(v + 1);
        return Column::from_int64(std::move(out));
    }
};

struct CountedSum {
    static constexpr const char* NAME = "lazy_ops_counted_sum";
    struct State {
        std::int64_t total = 0;
    };
    static dstd::Result<dstd::UniquePtr<CountedSum>> bind(UdfBind& bind) {
        ++g_bind_count;
        bind.result(TypeId::Int64);
        return dstd::make_unique<CountedSum>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch& batch) const {
        const auto in = batch.arg(0).values<std::int64_t>();
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i])
                s->total += in[static_cast<std::size_t>(i)];
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.total += from.total;
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->total);
        return Column::from_int64(std::move(out));
    }
};

int g_keep_alive_destroyed = 0;

struct KeepAlive {
    ~KeepAlive() { ++g_keep_alive_destroyed; }
};

bool g_reentered = false;

// Calls back into the registry when it drops, as a plugin's destroy may.
struct ReenteringKeepAlive {
    ~ReenteringKeepAlive() {
        g_reentered = dftu_op_find("mymod.taken") != nullptr;
    }
};

// A user frame op with no native lazy twin: the first row of its input.
dftu_dataframe* first_row(const dftu_dataframe* df) {
    return dftu_dataframe_head(df, 1);
}

dstd::Optional<DataFrame> shape_of(const LazyFrame& plan) {
    return dftu_utils_test::ok(plan.no_rows().get());
}

int g_counted_calls = 0;

// User ops that give their input and count their calls.
dftu_dataframe* counted_copy(const dftu_dataframe* df) {
    ++g_counted_calls;
    return dftu_dataframe_head(df, dftu_dataframe_num_rows(df));
}
dftu_series* counted_series(const dftu_series* c) {
    ++g_counted_calls;
    return dftu_series_share(c);
}

// `column` through the column op `op`, which reads that column only.
LazyFrame with_series_op(const DataFrame& df, dstd::StringView column,
                         dstd::StringView op) {
    dftu_scalar zero{};
    zero.kind = DFTU_SCALAR_TAG_I64;
    OpArgs args;
    args.str(1, column)
        .str(2, op)
        .str(3, "")
        .scalar(4, Scalar{zero})
        .scalar(5, Scalar{zero})
        .str(6, "");
    return scan(df.share())
        .frame_op("dftu.frame.column_op", args, {}, dstd::to_strings(df.names));
}

}  // namespace

TEST_SUITE("lazy frame ops") {
    TEST_CASE("a step after an unnest of unknown type keeps the names") {
        const LazyFrame plan =
            LazyFrame::scan(dstd::make_shared<UnknownListSource>())
                .unnest("tk");
        const dstd::Vector<dstd::String> names{"value", "count", "pid"};
        const DataFrame first = run(plan.head(2).collect(8));
        CHECK(first.num_rows() == 2);
        CHECK(dstd::to_strings(first.names) == names);
        const dstd::Vector<I> pids = i64_col(run(plan.collect()), "pid");
        REQUIRE(pids.size() > 2);
        CHECK(i64_col(first, "pid") == dstd::Vector<I>{pids[0], pids[1]});
        CHECK(i64_col(run(plan.sort_by({"pid"}).collect(1)), "pid").size() ==
              pids.size());
    }

    TEST_CASE("an unnest of unknown type names the fields of no rows") {
        for (const std::uint64_t budget : {0, 1 << 20}) {
            CAPTURE(budget);
            LazyFrame none =
                LazyFrame::scan(dstd::make_shared<UnknownListSource>(0));
            if (budget > 0) none = none.memory_budget(budget);
            const DataFrame out = run(none.unnest("tk").collect());
            CHECK(out.num_rows() == 0);
            CHECK(dstd::to_strings(out.names) ==
                  dstd::Vector<dstd::String>{"value", "count", "pid"});
        }
    }

    TEST_CASE("unnest gives null fields for a null struct") {
        const std::int32_t offs[] = {0, 3};
        const std::uint8_t valid = 0b101;
        const DataFrame df = test_types::frame(
            {"tk"},
            Series::list(
                offs, test_types::with_nulls(
                          test_types::one_field("a", i64s({5, 7, 9})), valid)));
        const dstd::Vector<I> want{5, NI, 9};
        CHECK(i64_col(dftu_utils_test::ok(df.unnest("tk")), "a") == want);
        CHECK(i64_col(run(scan(df.share()).unnest("tk").collect()), "a") ==
              want);
        // A budget of a few bytes lets each value leave alone.
        const auto parts = test_types::morsels(
            scan(df.share()).memory_budget(64).unnest("tk"));
        REQUIRE(parts.size() == 3);
        for (std::size_t i = 0; i < parts.size(); ++i)
            CHECK(i64_col(parts[i], "a") == dstd::Vector<I>{want[i]});
    }

    TEST_CASE("unnest reads the structs of a dictionary") {
        const std::int32_t offs[] = {0, 3};
        const dstd::Vector<std::int32_t> codes{1, 0, 1};
        Series structs = dictionary_from_codes(
            codes, test_types::one_field("a", i64s({5, 7})), nullptr);
        structs.handle()->type = TypeId::Struct;
        const DataFrame df =
            test_types::frame({"tk"}, Series::list(offs, std::move(structs)));
        const dstd::Vector<I> want{7, 5, 7};
        CHECK(i64_col(dftu_utils_test::ok(df.unnest("tk")), "a") == want);
        const auto parts = test_types::morsels(
            scan(df.share()).memory_budget(64).unnest("tk"));
        REQUIRE(parts.size() == 3);
        for (std::size_t i = 0; i < parts.size(); ++i)
            CHECK(i64_col(parts[i], "a") == dstd::Vector<I>{want[i]});
    }

    TEST_CASE("an unnest names each batch by its own fields") {
        const auto batch = [](dstd::StringView field, std::int64_t value) {
            const std::int32_t offs[] = {0, 1};
            return test_types::frame(
                {"tk", "pid"},
                Series::list(offs, test_types::one_field(field, i64s({value}))),
                i64s({0}));
        };
        for (const std::uint64_t budget : {0, 1 << 20}) {
            CAPTURE(budget);
            LazyFrame plan =
                LazyFrame::scan(dstd::make_shared<UnknownListSource>(
                    list_of(batch("a", 1), batch("b", 2))));
            if (budget > 0) plan = plan.memory_budget(budget);
            const auto parts = test_types::morsels(plan.unnest("tk"));
            REQUIRE(parts.size() == 2);
            CHECK(i64_col(parts[0], "a") == dstd::Vector<I>{1});
            CHECK(i64_col(parts[1], "b") == dstd::Vector<I>{2});
        }
    }

    TEST_CASE("an op over no rows gives the columns it gives over rows") {
        const auto same = [](const auto& op) {
            const auto want = columns_of(
                dftu_utils_test::ok(default_runtime()
                                        .submit(op(scan(make_base())).collect())
                                        .get()));
            const LazyFrame none =
                scan(make_base()).filter(col(0) > std::int64_t{9});
            for (const auto budget : {std::uint64_t{0}, std::uint64_t{1} << 20})
                for (const std::int64_t batch : {0, 1, 64}) {
                    CAPTURE(budget);
                    CAPTURE(batch);
                    const DataFrame got = dftu_utils_test::ok(
                        default_runtime()
                            .submit(
                                op(budget ? none.memory_budget(budget) : none)
                                    .collect(batch))
                            .get());
                    CHECK(got.num_rows() == 0);
                    CHECK(columns_of(got) == want);
                }
        };
        for (const dftu_window_func func :
             {DFTU_WINDOW_ROW_NUMBER, DFTU_WINDOW_RUNNING_SUM,
              DFTU_WINDOW_DELTA, DFTU_WINDOW_FIRST_VALUE,
              DFTU_WINDOW_FILL_FORWARD}) {
            CAPTURE(static_cast<int>(func));
            same([&](const LazyFrame& lf) { return windowed(lf, func); });
            same([&](const LazyFrame& lf) {
                return windowed(lf, func)
                    .filter(col(0) > std::int64_t{9})
                    .sort_by("w");
            });
        }
        same([](const LazyFrame& lf) {
            return lf.asof(scan(make_variant()), "n", {},
                           AsofDirection::Backward);
        });
        same([](const LazyFrame& lf) {
            return lf.asof(scan(make_variant()), "n", {"k"},
                           AsofDirection::Nearest);
        });
        same([](const LazyFrame& lf) {
            return dataframe::detail::concat_by_values(
                lf, lf.with_column("n", lit(0.5)));
        });
        for (const JoinHow how : {JoinHow::Inner, JoinHow::Left})
            same([&](const LazyFrame& lf) {
                return lf.join(
                    windowed(
                        scan(make_variant()).filter(col(0) > std::int64_t{9}),
                        DFTU_WINDOW_RUNNING_SUM),
                    dstd::Vector<dstd::String>{"k"}, how);
            });
    }

    TEST_CASE("unnest: schema names the struct fields, streams per morsel") {
        LazyFrame plan = scan(make_nested()).unnest("tk");
        CHECK(plan.schema() ==
              dstd::Vector<dstd::String>{"pid", "value", "count"});
        Schema s = plan.output_schema();
        REQUIRE(s.fields.size() == 3);
        CHECK(s.fields[1].type.id == TypeId::String);
        CHECK(s.fields[2].type.id == TypeId::Int64);
        CHECK(plan.explain().find("unnest tk") != dstd::String::npos);
        DataFrame eager = dftu_utils_test::ok(make_nested().unnest("tk"));
        for (std::int64_t morsel : dstd::Vector<std::int64_t>{0, 1}) {
            DataFrame out =
                run(scan(make_nested()).unnest("tk").collect(morsel));
            CHECK(out.names == eager.names);
            CHECK(i64_col(out, "pid") == i64_col(eager, "pid"));
            CHECK(i64_col(out, "count") == i64_col(eager, "count"));
        }
        DataFrame kept = run(scan(make_nested()).unnest("tk", true).collect(1));
        CHECK(i64_col(kept, "pid") == dstd::Vector<I>{1, 1, 2, 3});
        CHECK(i64_col(kept, "count") == dstd::Vector<I>{5, 7, NI, 9});
        // A filter on a flattened field resolves by the unnest's schema.
        DataFrame big = run(scan(make_nested())
                                .unnest("tk")
                                .filter(col(2) > std::int64_t{6})
                                .collect());
        CHECK(i64_col(big, "count") == dstd::Vector<I>{7, 9});
        dftu_utils_test::expect_error(
            scan(make_nested()).unnest("nope").status(),
            dftracer::utils::common::ErrorCode::NotFound);
        dftu_utils_test::expect_error(
            scan(make_nested()).unnest("pid").status(),
            dftracer::utils::common::ErrorCode::InvalidArgument);
    }

    TEST_CASE(
        "compare_agg: a typed plan joins, sorts and matches the eager op") {
        LazyFrame plan = scan(make_base()).compare_agg(scan(make_variant()), 1);
        CHECK(plan.schema() == dstd::Vector<dstd::String>{"k", "l_n", "r_n",
                                                          "delta_n", "pct_n"});
        CHECK(plan.explain().find("frame_op") == dstd::String::npos);
        DataFrame eager =
            dftu_utils_test::ok(make_base().compare_agg(make_variant(), 1));
        for (std::int64_t morsel : dstd::Vector<std::int64_t>{0, 1}) {
            DataFrame out = run(plan.collect(morsel));
            CHECK(out.names == eager.names);
            CHECK(i64_col(out, "k") == dstd::Vector<I>{1, 2, 3});
            CHECK(i64_col(out, "delta_n") == dstd::Vector<I>{-5, NI, NI});
            check_pct_same(out, eager);
        }
        DataFrame spilled = run(plan.memory_budget(1).collect(1));
        CHECK(spilled.names == eager.names);
        CHECK(i64_col(spilled, "delta_n") == dstd::Vector<I>{-5, NI, NI});
        dftu_utils_test::expect_error(
            scan(make_base()).compare_agg(scan(make_variant()), 0).status(),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        dftu_utils_test::expect_error(
            scan(make_base())
                .compare_agg(
                    scan(dftu_utils_test::ok(make_variant().rename(
                        dftu_utils_test::span_of<dstd::String>({"j", "n"})))),
                    1)
                .status(),
            dftracer::utils::common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("compare_agg: frames of only keys give the union of the keys") {
        const DataFrame a = dftu_utils_test::ok(
            make_base().select(dftu_utils_test::span_of<dstd::String>({"k"})));
        const DataFrame b = dftu_utils_test::ok(make_variant().select(
            dftu_utils_test::span_of<dstd::String>({"k"})));
        const DataFrame out =
            run(scan(a.share()).compare_agg(scan(b.share()), 1).collect());
        CHECK(out.num_columns() == 1);
        CHECK(i64_col(out, "k") == dstd::Vector<I>{1, 2, 3});
    }

    TEST_CASE("compare_agg: a plan with unknown columns is collected") {
        LazyFrame wide = row_numbered(make_base());
        CHECK(wide.schema().empty());
        LazyFrame plan = wide.compare_agg(row_numbered(make_variant()), 1);
        CHECK(plan.schema().empty());
        CHECK(plan.explain().find("frame_op dftu.frame.compare_agg") !=
              dstd::String::npos);
        DataFrame out = run(plan.collect(1));
        DataFrame eager = dftu_utils_test::ok(
            row_numbered_eager(make_base())
                .compare_agg(row_numbered_eager(make_variant()), 1));
        CHECK(out.names == eager.names);
        CHECK(i64_col(out, "k") == i64_col(eager, "k"));
        CHECK(i64_col(out, "delta_n") == i64_col(eager, "delta_n"));
        // Under a budget the same plan runs as a spilled join over two
        // spools, with the names and types read off them.
        DataFrame spilled = run(plan.memory_budget(1).collect(1));
        CHECK(spilled.names == eager.names);
        CHECK(i64_col(spilled, "k") == i64_col(eager, "k"));
        CHECK(i64_col(spilled, "l_n") == i64_col(eager, "l_n"));
        CHECK(i64_col(spilled, "r_n") == i64_col(eager, "r_n"));
        CHECK(i64_col(spilled, "delta_n") == i64_col(eager, "delta_n"));
        check_pct_same(spilled, eager);
    }

    TEST_CASE(
        "frame_op: any registry table op as a plan step, operands "
        "owned") {
        // The operands go out of scope before the plan runs: the plan must
        // hold its own copies.
        LazyFrame plan = [] {
            dstd::String out = "rn";
            dstd::Vector<dftu_window_spec> specs(1);
            specs[0] = dftu_window_spec{};
            specs[0].func = DFTU_WINDOW_ROW_NUMBER;
            specs[0].out = out.c_str();
            dstd::Vector<const char*> order = {"n"};
            OpArgs args;
            args.strlist(1, {}).strlist(2, {order.data(), 1}).winlist(3, specs);
            return scan(make_base()).frame_op("dftu.frame.window", args);
        }();
        CHECK(plan.explain().find("frame_op dftu.frame.window") !=
              dstd::String::npos);
        DataFrame out = run(plan.collect(1));
        dstd::Vector<I> rn = i64_col(out, "rn");
        std::sort(rn.begin(), rn.end());
        CHECK(rn == dstd::Vector<I>{1, 2});

        // A frame op that has a native lazy twin runs as that op.
        OpArgs topk;
        topk.str(1, "n").i64(2, 1).i32(3, 1);
        LazyFrame native = scan(make_base()).frame_op("dftu.frame.topk", topk);
        CHECK(native.explain().find("frame_op") == dstd::String::npos);
        CHECK(i64_col(run(native.collect(1)), "n") == dstd::Vector<I>{20});

        OpArgs none;
        dftu_utils_test::expect_error(
            scan(make_base()).frame_op("dftu.frame.nope", none).status(),
            dftracer::utils::common::ErrorCode::InvalidArgument,
            "lazy frame op 'dftu.frame.nope': no op "
            "registered under this name");
        dftu_utils_test::expect_error(
            scan(make_base()).frame_op("dftu.series.add", none).status(),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        dftu_utils_test::expect_error(
            scan(make_base()).frame_op("dftu.frame.union", none).status(),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        dftu_utils_test::expect_error(
            scan(make_base())
                .frame_op("dftu.frame.union", none,
                          {scan(make_variant()), scan(make_variant())})
                .status(),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        DataFrame u =
            run(scan(make_base())
                    .frame_op("dftu.frame.union", none, {scan(make_variant())})
                    .collect());
        CHECK(u.num_rows() == 4);
    }

    TEST_CASE(
        "reduce: one aggregate over every eligible column, whole frame "
        "or per key") {
        DataFrame df;
        df.names = dstd::make_shared_strings({"k", "s", "a", "b"});
        double b[4] = {2.0, 4.0, 6.5, 1.5};
        df.columns.push_back(Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"x", "y", "x", "y"})));
        df.columns.push_back(Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"p", "q", "r", "s"})));
        df.columns.push_back(i64s({1, 2, 3, 4}));
        df.columns.push_back(Series::flat_f64(b, 4));

        DataFrame sum = dftu_utils_test::ok(df.reduce(Agg::Sum));
        CHECK(dstd::to_strings(sum.names) ==
              dstd::Vector<dstd::String>{"a", "b"});
        REQUIRE(sum.num_rows() == 1);
        CHECK(i64_col(sum, "a") == dstd::Vector<I>{10});
        CHECK(sum.column("b").materialize().data<double>()[0] ==
              doctest::Approx(14.0));
        DataFrame present = dftu_utils_test::ok(df.reduce(Agg::CountValid));
        CHECK(dstd::to_strings(present.names) ==
              dstd::Vector<dstd::String>{"k", "s", "a", "b"});
        CHECK(i64_col(present, "s") == dstd::Vector<I>{4});
        // The grouped broadcast lives on the group-by object.
        DataFrame by_k = dftu_utils_test::ok(df.group_by({"k"}).max());
        CHECK(dstd::to_strings(by_k.names) ==
              dstd::Vector<dstd::String>{"k", "a", "b"});
        CHECK(i64_col(by_k, "a") == dstd::Vector<I>{3, 4});
        DataFrame size = dftu_utils_test::ok(df.group_by({"k"}).size());
        CHECK(dstd::to_strings(size.names) ==
              dstd::Vector<dstd::String>{"k", "size"});
        CHECK(i64_col(size, "size") == dstd::Vector<I>{2, 2});
        dftu_utils_test::expect_error(
            df.reduce(Agg::Corr),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        dftu_utils_test::expect_error(
            df.group_by({"k"}).reduce(Agg::Corr),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        dftu_utils_test::expect_error(
            df.group_by({"nope"}).size(),
            dftracer::utils::common::ErrorCode::NotFound);

        // The general form: any spec, one row, or per group.
        dstd::Vector<GroupAgg> specs;
        specs.push_back(GroupAgg{Agg::Corr, "b", "c", 0.0, "a"});
        specs.push_back(GroupAgg{Agg::Count, "", "n"});
        DataFrame gen = dftu_utils_test::ok(df.reduce(specs));
        CHECK(dstd::to_strings(gen.names) ==
              dstd::Vector<dstd::String>{"c", "n"});
        CHECK(i64_col(gen, "n") == dstd::Vector<I>{4});
        CHECK(i64_col(dftu_utils_test::ok(df.group_by().agg(specs)), "n") ==
              dstd::Vector<I>{4});
        CHECK(i64_col(dftu_utils_test::ok(df.group_by({"k"}).agg(specs)),
                      "n") == dstd::Vector<I>{2, 2});

        // Lazy: a streaming group-by with the same broadcast.
        auto scan_df = [&] {
            DataFrame c;
            c.names = df.names;
            for (const Series& s : df.columns) c.columns.push_back(s.share());
            return scan(std::move(c));
        };
        LazyFrame plan = scan_df().reduce(Agg::Sum);
        CHECK(plan.schema() == dstd::Vector<dstd::String>{"a", "b"});
        CHECK(plan.explain().find("group_by") != dstd::String::npos);
        DataFrame lz = run(plan.collect(1));
        CHECK(i64_col(lz, "a") == dstd::Vector<I>{10});
        DataFrame lz_k = run(scan_df().group_by({"k"}).max().collect(1));
        CHECK(dstd::to_strings(lz_k.names) ==
              dstd::Vector<dstd::String>{"k", "a", "b"});
        CHECK(i64_col(lz_k, "a") == dstd::Vector<I>{3, 4});
        DataFrame lz_size = run(scan_df().group_by({"k"}).size().collect(1));
        CHECK(i64_col(lz_size, "size") == dstd::Vector<I>{2, 2});
        dftu_utils_test::expect_error(
            scan_df().group_by({"nope"}).sum().status(),
            dftracer::utils::common::ErrorCode::NotFound);
        dftu_utils_test::expect_error(
            scan_df().reduce_specs(
                Agg::Sum, dftu_utils_test::span_of<dstd::String>({"nope"})),
            dftracer::utils::common::ErrorCode::NotFound);

        dftu_dataframe* h = to_abi(df);
        REQUIRE(h);
        dftu_dataframe* eager = dftu_dataframe_reduce(h, DFTU_AGG_MAX);
        REQUIRE(eager);
        CHECK(dftu_dataframe_num_rows(eager) == 1);
        CHECK(dftu_dataframe_num_columns(eager) == 2);
        CHECK(dftu_dataframe_reduce(h, DFTU_AGG_CORR) == nullptr);
        CHECK(dftu_dataframe_reduce(h, 999) == nullptr);
        const dftu_dataframe* fin[1] = {h};
        OpArgs arg;
        arg.i32(1, DFTU_AGG_SUM);
        dftu_dataframe* via_op =
            dftu_op_run_frame(dftu_op_find("dftu.frame.reduce"), fin, 1, arg);
        REQUIRE(via_op);
        CHECK(dftu_dataframe_num_rows(via_op) == 1);
        CHECK(dftu_dataframe_num_columns(via_op) == 2);
        dftu_lazyframe* lh = dftu_dataframe_lazy(h);
        const dftu_lazyframe* lin[1] = {lh};
        OpArgs larg;
        larg.i32(1, DFTU_AGG_MAX);
        dftu_lazyframe* lazy_op =
            dftu_op_run_lazy(dftu_op_find("dftu.lazy.reduce"), lin, 1, larg);
        REQUIRE(lazy_op);
        dftu_dataframe* lazy_out = dftu_lazyframe_collect(lazy_op, 0);
        REQUIRE(lazy_out);
        CHECK(dftu_dataframe_num_rows(lazy_out) == 1);
        CHECK(dftu_dataframe_num_columns(lazy_out) == 2);
        dftu_dataframe_free(lazy_out);
        dftu_lazyframe_free(lazy_op);
        dftu_lazyframe_free(lh);
        dftu_dataframe_free(via_op);
        dftu_dataframe_free(eager);
        dftu_dataframe_free(h);
    }

    TEST_CASE("a group with no present value has no min, max or moment") {
        // k = [x, y, x], a = [1, null, 3]: group y has no value of a.
        const std::int64_t av[3] = {1, 0, 3};
        const std::uint8_t valid[1] = {0x05};
        DataFrame df = test_types::frame(
            {"k", "a"},
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"x", "y", "x"})),
            Series::flat_i64(av, 3, valid));
        CHECK(i64_col(dftu_utils_test::ok(df.group_by({"k"}).min()), "a") ==
              dstd::Vector<I>{1, NI});
        CHECK(i64_col(dftu_utils_test::ok(df.group_by({"k"}).max()), "a") ==
              dstd::Vector<I>{3, NI});
        CHECK(i64_col(dftu_utils_test::ok(df.group_by({"k"}).sum()), "a") ==
              dstd::Vector<I>{4, 0});
        CHECK(i64_col(dftu_utils_test::ok(df.group_by({"k"}).count()), "a") ==
              dstd::Vector<I>{2, 0});
        Series mean = dftu_utils_test::ok(df.group_by({"k"}).mean())
                          .column("a")
                          .materialize();
        CHECK(mean.data<double>()[0] == doctest::Approx(2.0));
        CHECK(mean.is_null(1));
        // A sample variance needs two values: x has them, y has none.
        Series var = dftu_utils_test::ok(df.group_by({"k"}).var())
                         .column("a")
                         .materialize();
        CHECK(var.data<double>()[0] == doctest::Approx(2.0));
        CHECK(var.is_null(1));
        // A Bool column casts to 0 / 1.
        Series present = df.column("a").materialize();
        Series bits = Series{dftu_series_valid_mask(present.handle())};
        Series ones = bits.cast(TypeId::Int64);
        REQUIRE(ones.valid());
        CHECK(i64_col(DataFrame{dstd::make_shared_strings({"o"}),
                                [&] {
                                    dstd::Vector<Series> c;
                                    c.push_back(std::move(ones));
                                    return c;
                                }()},
                      "o") == dstd::Vector<I>{1, 0, 1});
    }

    TEST_CASE("unique(subset): keyed on the named columns, first row kept") {
        DataFrame df = test_types::frame({"k", "v"}, i64s({1, 1, 2, 2, 3}),
                                         i64s({1, 2, 3, 3, 4}));
        DataFrame all = dftu_utils_test::ok(df.unique());
        CHECK(i64_col(all, "v") == dstd::Vector<I>{1, 2, 3, 4});
        DataFrame by_k = dftu_utils_test::ok(
            df.unique(dftu_utils_test::span_of<dstd::String>({"k"})));
        CHECK(i64_col(by_k, "k") == dstd::Vector<I>{1, 2, 3});
        CHECK(i64_col(by_k, "v") == dstd::Vector<I>{1, 3, 4});
        dftu_utils_test::expect_error(
            df.unique(dftu_utils_test::span_of<dstd::String>({"nope"})),
            dftracer::utils::common::ErrorCode::NotFound);

        auto scan_df = [&] {
            DataFrame c;
            c.names = df.names;
            for (const Series& s : df.columns) c.columns.push_back(s.share());
            return scan(std::move(c));
        };
        LazyFrame plan = scan_df().unique({"k"});
        CHECK(plan.explain().find("unique [k]") != dstd::String::npos);
        for (std::int64_t morsel : dstd::Vector<std::int64_t>{0, 1, 2}) {
            DataFrame out = run(scan_df().unique({"k"}).collect(morsel));
            CHECK(i64_col(out, "k") == dstd::Vector<I>{1, 2, 3});
            CHECK(i64_col(out, "v") == dstd::Vector<I>{1, 3, 4});
        }
        // A tiny budget forces the spill path; the keys still honour the
        // subset.
        DataFrame spilled =
            run(scan_df().memory_budget(1).unique({"k"}).collect(1));
        CHECK(i64_col(spilled, "k") == dstd::Vector<I>{1, 2, 3});
        CHECK(i64_col(spilled, "v") == dstd::Vector<I>{1, 3, 4});
        dftu_utils_test::expect_error(
            scan_df().unique({"nope"}).status(),
            dftracer::utils::common::ErrorCode::NotFound);

        dftu_dataframe* h = to_abi(df);
        REQUIRE(h);
        const char* keys[1] = {"k"};
        dftu_dataframe* eager = dftu_dataframe_unique_by(h, keys, 1);
        REQUIRE(eager);
        CHECK(dftu_dataframe_num_rows(eager) == 3);
        CHECK(dftu_dataframe_unique_by(h, keys, 0) == nullptr);
        dftu_lazyframe* lh = dftu_dataframe_lazy(h);
        dftu_lazyframe* lazy = dftu_lazyframe_unique_by(lh, keys, 1);
        REQUIRE(lazy);
        dftu_dataframe* lazy_out = dftu_lazyframe_collect(lazy, 0);
        REQUIRE(lazy_out);
        CHECK(dftu_dataframe_num_rows(lazy_out) == 3);
        const dftu_lazyframe* in1[1] = {lh};
        OpArgs arg;
        arg.strlist(1, {keys, 1});
        dftu_lazyframe* via_op =
            dftu_op_run_lazy(dftu_op_find("dftu.lazy.unique_by"), in1, 1, arg);
        REQUIRE(via_op);
        const dftu_dataframe* fin[1] = {h};
        dftu_dataframe* via_frame_op = dftu_op_run_frame(
            dftu_op_find("dftu.frame.unique_by"), fin, 1, arg);
        REQUIRE(via_frame_op);
        CHECK(dftu_dataframe_num_rows(via_frame_op) == 3);
        dftu_dataframe_free(via_frame_op);
        dftu_lazyframe_free(via_op);
        dftu_dataframe_free(lazy_out);
        dftu_lazyframe_free(lazy);
        dftu_lazyframe_free(lh);
        dftu_dataframe_free(eager);
        dftu_dataframe_free(h);
    }

    TEST_CASE("an Int64 sum that overflows is null, in Int64") {
        constexpr std::int64_t BIG = std::numeric_limits<std::int64_t>::max();
        // Group x overflows upward and y downward; z wraps and wraps back, so
        // its sum fits.
        const std::int64_t v[7] = {BIG, 1, -BIG, -2, BIG, 1, -1};
        auto frame = [&] {
            DataFrame df = test_types::frame(
                {"k", "v"},
                Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                    {"x", "x", "y", "y", "z", "z", "z"})),
                Series::flat_i64(v, 7));
            return df;
        };
        const dstd::Vector<I> want{NI, NI, BIG};
        DataFrame eager = dftu_utils_test::ok(frame().group_by({"k"}).sum());
        CHECK(eager.column("v").type() == TypeId::Int64);
        CHECK(i64_col(eager, "v") == want);
        const dstd::Vector<GroupAgg> aggs{GroupAgg{Agg::Sum, "v", "s"},
                                          GroupAgg{Agg::Max, "v", "m"}};
        for (std::int64_t morsel : dstd::Vector<std::int64_t>{0, 1, 2}) {
            DataFrame out =
                run(scan(frame())
                        .group_by(dstd::Vector<dstd::String>{"k"}, aggs)
                        .sort_by("k")
                        .collect(morsel));
            CHECK(out.column("s").type() == TypeId::Int64);
            CHECK(i64_col(out, "s") == want);
            CHECK(i64_col(out, "m") == dstd::Vector<I>{BIG, -2, BIG});
        }
        DataFrame spilled =
            run(scan(frame())
                    .memory_budget(1)
                    .group_by(dstd::Vector<dstd::String>{"k"}, aggs)
                    .sort_by("k")
                    .collect(1));
        CHECK(i64_col(spilled, "s") == want);
    }

    TEST_CASE("head_by and unique give the same rows past the budget") {
        constexpr int N = 3000;
        dstd::Vector<std::int64_t> k(N), j(N), v(N);
        dstd::Vector<std::uint8_t> valid((N + 7) / 8, 0xFF);
        for (int i = 0; i < N; ++i) {
            k[i] = (i * 7919) % 211;
            j[i] = i % 3;
            v[i] = i;
            if (i % 11 == 0)
                valid[i / 8] &= static_cast<std::uint8_t>(~(1u << (i % 8)));
        }
        auto frame = [&] {
            DataFrame df = test_types::frame(
                {"k", "j", "v"}, Series::flat_i64(k.data(), N, valid.data()),
                Series::flat_i64(j.data(), N), Series::flat_i64(v.data(), N));
            return df;
        };
        auto reference = [&](bool use_j, int keep) {
            dstd::Map<dstd::Pair<std::int64_t, std::int64_t>, int> seen;
            dstd::Vector<I> out;
            for (int i = 0; i < N; ++i) {
                const bool null = i % 11 == 0;
                const dstd::Pair<std::int64_t, std::int64_t> key{
                    null ? -1 : k[i], use_j ? j[i] : std::int64_t{0}};
                if (seen[key]++ < keep) out.push_back(v[i]);
            }
            return out;
        };
        for (std::int64_t morsel : dstd::Vector<std::int64_t>{7, 64, 1000}) {
            CAPTURE(morsel);
            for (int keep : {1, 3}) {
                CAPTURE(keep);
                CHECK(i64_col(run(scan(frame())
                                      .memory_budget(1)
                                      .head_by({"k"}, keep)
                                      .collect(morsel)),
                              "v") == reference(false, keep));
                CHECK(i64_col(run(scan(frame())
                                      .memory_budget(1)
                                      .head_by({"k", "j"}, keep)
                                      .collect(morsel)),
                              "v") == reference(true, keep));
            }
            CHECK(i64_col(run(scan(frame())
                                  .memory_budget(1)
                                  .unique({"k", "j"})
                                  .collect(morsel)),
                          "v") == reference(true, 1));
        }
    }

    TEST_CASE("head_by: first n rows per key, in input order") {
        // k = [a, b, a, null, a, b, null, c], v = 0..7
        const std::int64_t kv[8] = {1, 2, 1, 0, 1, 2, 0, 3};
        const std::uint8_t kvalid[1] = {0xB7};
        auto frame = [&] {
            DataFrame df = test_types::frame(
                {"k", "j", "v"}, Series::flat_i64(kv, 8, kvalid),
                i64s({0, 0, 1, 0, 0, 1, 0, 0}), i64s({0, 1, 2, 3, 4, 5, 6, 7}));
            return df;
        };
        CHECK(scan(frame()).head_by({"k"}, 2).explain().find("head_by [k] 2") !=
              dstd::String::npos);
        for (std::int64_t morsel : dstd::Vector<std::int64_t>{0, 1, 3}) {
            CAPTURE(morsel);
            DataFrame two =
                run(scan(frame()).head_by({"k"}, 2).collect(morsel));
            CHECK(i64_col(two, "v") == dstd::Vector<I>{0, 1, 2, 3, 5, 6, 7});
            CHECK(i64_col(two, "k") == dstd::Vector<I>{1, 2, 1, NI, 2, NI, 3});
            DataFrame one =
                run(scan(frame()).head_by({"k"}, 1).collect(morsel));
            CHECK(i64_col(one, "v") == dstd::Vector<I>{0, 1, 3, 7});
            DataFrame multi =
                run(scan(frame()).head_by({"k", "j"}, 1).collect(morsel));
            CHECK(i64_col(multi, "v") == dstd::Vector<I>{0, 1, 2, 3, 5, 7});
            CHECK(run(scan(frame()).head_by({"k"}, 0).collect(morsel))
                      .num_rows() == 0);
            CHECK(i64_col(run(scan(frame()).head_by({}, 3).collect(morsel)),
                          "v") == dstd::Vector<I>{0, 1, 2});
        }
        dftu_utils_test::expect_error(
            scan(frame()).head_by({"nope"}, 1).status(),
            dftracer::utils::common::ErrorCode::NotFound);

        // Equal numbers are one key: 0.0 and -0.0, and every NaN.
        const double fv[5] = {0.0, -0.0, std::nan(""), -std::nan(""), 1.5};
        DataFrame fdf = test_types::frame({"f", "v"}, Series::flat_f64(fv, 5),
                                          i64s({0, 1, 2, 3, 4}));
        CHECK(i64_col(run(scan(std::move(fdf)).head_by({"f"}, 1).collect(1)),
                      "v") == dstd::Vector<I>{0, 2, 4});

        dftu_dataframe* h = to_abi(frame());
        REQUIRE(h);
        dftu_lazyframe* lh = dftu_dataframe_lazy(h);
        const char* keys[1] = {"k"};
        dftu_lazyframe* lazy = dftu_lazyframe_head_by(lh, keys, 1, 2);
        REQUIRE(lazy);
        dftu_dataframe* lazy_out = dftu_lazyframe_collect(lazy, 0);
        REQUIRE(lazy_out);
        CHECK(dftu_dataframe_num_rows(lazy_out) == 7);
        CHECK(dftu_lazyframe_head_by(nullptr, keys, 1, 2) == nullptr);
        CHECK(dftu_lazyframe_head_by(lh, nullptr, 1, 2) == nullptr);
        const char* bad[1] = {"nope"};
        CHECK(dftu_lazyframe_head_by(lh, bad, 1, 2) == nullptr);
        const dftu_lazyframe* in1[1] = {lh};
        OpArgs arg;
        arg.strlist(1, {keys, 1});
        arg.i64(2, 1);
        CHECK(rows_via_lazy_op(dftu_op_find("dftu.lazy.head_by"), in1, 1,
                               arg) == 4);
        dftu_dataframe_free(lazy_out);
        dftu_lazyframe_free(lazy);
        dftu_lazyframe_free(lh);
        dftu_dataframe_free(h);
    }

    TEST_CASE("C ABI and registry rows") {
        dftu_dataframe* b = to_abi(make_base());
        dftu_dataframe* v = to_abi(make_variant());
        dftu_dataframe* n = to_abi(make_nested());
        REQUIRE(b);
        REQUIRE(v);
        REQUIRE(n);
        dftu_lazyframe* lb = dftu_dataframe_lazy(b);
        dftu_lazyframe* lv = dftu_dataframe_lazy(v);
        dftu_lazyframe* ln = dftu_dataframe_lazy(n);

        dftu_lazyframe* un = dftu_lazyframe_unnest(ln, "tk", 1);
        REQUIRE(un);
        dftu_dataframe* un_out = dftu_lazyframe_collect(un, 0);
        REQUIRE(un_out);
        CHECK(dftu_dataframe_num_rows(un_out) == 4);
        CHECK(dftu_dataframe_num_columns(un_out) == 3);
        CHECK(dftu_lazyframe_unnest(ln, "pid", 0) == nullptr);
        dftu_dataframe_free(un_out);
        dftu_lazyframe_free(un);

        dftu_lazyframe* ca = dftu_lazyframe_compare_agg(lb, lv, 1);
        REQUIRE(ca);
        dftu_dataframe* ca_out = dftu_lazyframe_collect(ca, 0);
        REQUIRE(ca_out);
        CHECK(dftu_dataframe_num_rows(ca_out) == 3);
        CHECK(dstd::String(dftu_dataframe_column_name(ca_out, 4)) == "pct_n");
        CHECK(dftu_lazyframe_compare_agg(lb, lv, 0) == nullptr);
        dftu_dataframe_free(ca_out);
        dftu_lazyframe_free(ca);

        const dftu_lazyframe* others[1] = {lv};
        const char* names[2] = {"k", "n"};
        dftu_lazyframe* fo = dftu_lazyframe_frame_op(
            lb, "dftu.frame.union", others, 1, nullptr, names, 2);
        REQUIRE(fo);
        char* fo_plan = dftu_lazyframe_explain(fo);
        REQUIRE(fo_plan);
        dftu_duql_string_free(fo_plan);
        // With the names given, a later op resolves them before collect.
        dftu_lazyframe* sorted = dftu_lazyframe_sort_by(fo, "n", 0);
        REQUIRE(sorted);
        dftu_dataframe* fo_out = dftu_lazyframe_collect(sorted, 0);
        REQUIRE(fo_out);
        CHECK(dftu_dataframe_num_rows(fo_out) == 4);
        CHECK(dstd::String(dftu_dataframe_column_name(fo_out, 1)) == "n");
        dftu_lazyframe_free(sorted);
        CHECK(dftu_lazyframe_frame_op(lb, "dftu.frame.union", nullptr, 0,
                                      nullptr, nullptr, 0) == nullptr);
        dftu_dataframe_free(fo_out);
        dftu_lazyframe_free(fo);

        const dftu_lazyframe* in1[1] = {ln};
        OpArgs uarg;
        uarg.str(1, "tk").i32(2, 0);
        CHECK(rows_via_lazy_op(dftu_op_find("dftu.lazy.unnest"), in1, 1,
                               uarg) == 3);

        const dftu_lazyframe* in2[2] = {lb, lv};
        OpArgs carg;
        carg.i64(2, 1);
        CHECK(rows_via_lazy_op(dftu_op_find("dftu.lazy.compare_agg"), in2, 2,
                               carg) == 3);

        dftu_lazyframe_free(ln);
        dftu_lazyframe_free(lv);
        dftu_lazyframe_free(lb);
        dftu_dataframe_free(n);
        dftu_dataframe_free(v);
        dftu_dataframe_free(b);
    }

    // k = [x, y, x, y, x], a = [3, 1, null, 2, 3], b = [1, 5, 2, 5, 0.5].
    // Every expected value is pandas 2.x groupby("k").<transform>() over the
    // same frame (pct_change with fill_method=None).
    static DataFrame make_groups() {
        const std::int64_t av[5] = {3, 1, 0, 2, 3};
        const std::uint8_t valid[1] = {0x1b};
        const double bv[5] = {1.0, 5.0, 2.0, 5.0, 0.5};
        DataFrame df = test_types::frame(
            {"k", "a", "b"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"x", "y", "x", "y", "x"})),
            Series::flat_i64(av, 5, valid), Series::flat_f64(bv, 5));
        return df;
    }

    using D = dstd::Optional<double>;
    const D ND = dstd::nullopt;

    TEST_CASE("group-wise transforms: eager and lazy, pandas values") {
        const DataFrame df = make_groups();
        GroupBy g = df.group_by({"k"});

        DataFrame cs = dftu_utils_test::ok(g.cumsum());
        CHECK(dstd::to_strings(cs.names) ==
              dstd::Vector<dstd::String>{"a", "b"});
        CHECK(i64_col(cs, "a") == dstd::Vector<I>{3, 1, NI, 3, 6});
        CHECK(f64_col(cs, "b") == dstd::Vector<D>{1.0, 5.0, 3.0, 10.0, 3.5});
        CHECK(i64_col(dftu_utils_test::ok(g.cummax()), "a") ==
              dstd::Vector<I>{3, 1, NI, 2, 3});
        CHECK(f64_col(dftu_utils_test::ok(g.cummax()), "b") ==
              dstd::Vector<D>{1.0, 5.0, 2.0, 5.0, 2.0});
        CHECK(i64_col(dftu_utils_test::ok(g.cummin()), "a") ==
              dstd::Vector<I>{3, 1, NI, 1, 3});
        CHECK(f64_col(dftu_utils_test::ok(g.cummin()), "b") ==
              dstd::Vector<D>{1.0, 5.0, 1.0, 5.0, 0.5});
        DataFrame cc = dftu_utils_test::ok(g.cumcount());
        CHECK(dstd::to_strings(cc.names) ==
              dstd::Vector<dstd::String>{"cumcount"});
        CHECK(i64_col(cc, "cumcount") == dstd::Vector<I>{0, 0, 1, 1, 2});
        CHECK(i64_col(dftu_utils_test::ok(g.ngroup()), "ngroup") ==
              dstd::Vector<I>{0, 1, 0, 1, 0});

        DataFrame sh = dftu_utils_test::ok(g.shift());
        CHECK(dstd::to_strings(sh.names) ==
              dstd::Vector<dstd::String>{"a", "b"});
        CHECK(i64_col(sh, "a") == dstd::Vector<I>{NI, NI, 3, 1, NI});
        CHECK(f64_col(sh, "b") == dstd::Vector<D>{ND, ND, 1.0, 5.0, 2.0});
        CHECK(i64_col(dftu_utils_test::ok(g.shift(-1)), "a") ==
              dstd::Vector<I>{NI, 2, 3, NI, NI});
        CHECK(f64_col(dftu_utils_test::ok(g.shift(-1)), "b") ==
              dstd::Vector<D>{2.0, 5.0, 0.5, ND, ND});
        CHECK(f64_col(dftu_utils_test::ok(g.diff()), "a") ==
              dstd::Vector<D>{ND, ND, ND, 1.0, ND});
        CHECK(f64_col(dftu_utils_test::ok(g.diff()), "b") ==
              dstd::Vector<D>{ND, ND, 1.0, 0.0, -1.5});
        CHECK(f64_col(dftu_utils_test::ok(g.pct_change()), "b") ==
              dstd::Vector<D>{ND, ND, 1.0, 0.0, -0.75});

        CHECK(f64_col(dftu_utils_test::ok(g.rank()), "a") ==
              dstd::Vector<D>{1.5, 1.0, ND, 2.0, 1.5});
        CHECK(f64_col(dftu_utils_test::ok(g.rank()), "b") ==
              dstd::Vector<D>{2.0, 1.5, 3.0, 1.5, 1.0});
        CHECK(f64_col(dftu_utils_test::ok(g.rank(RankMethod::Average, false)),
                      "b") == dstd::Vector<D>{2.0, 1.5, 1.0, 1.5, 3.0});
        CHECK(f64_col(dftu_utils_test::ok(g.rank(RankMethod::Min)), "b") ==
              dstd::Vector<D>{2.0, 1.0, 3.0, 1.0, 1.0});
        CHECK(f64_col(dftu_utils_test::ok(g.rank(RankMethod::Dense)), "a") ==
              dstd::Vector<D>{1.0, 1.0, ND, 2.0, 1.0});
        CHECK(f64_col(dftu_utils_test::ok(g.rank(RankMethod::Ordinal)), "a") ==
              dstd::Vector<D>{1.0, 1.0, ND, 2.0, 2.0});
        CHECK(f64_col(dftu_utils_test::ok(g.rank(RankMethod::Ordinal, false)),
                      "b") == dstd::Vector<D>{2.0, 1.0, 1.0, 2.0, 3.0});
        CHECK(f64_col(dftu_utils_test::ok(g.rank(RankMethod::Max)), "b") ==
              dstd::Vector<D>{2.0, 2.0, 3.0, 2.0, 1.0});
        CHECK(f64_col(dftu_utils_test::ok(g.rank(RankMethod::Max, false)),
                      "b") == dstd::Vector<D>{2.0, 2.0, 1.0, 2.0, 3.0});
        CHECK(f64_col(dftu_utils_test::ok(g.rank(RankMethod::Max)), "a") ==
              dstd::Vector<D>{2.0, 1.0, ND, 2.0, 2.0});

        DataFrame h2 = dftu_utils_test::ok(g.head(2));
        CHECK(dstd::to_strings(h2.names) ==
              dstd::Vector<dstd::String>{"k", "a", "b"});
        CHECK(f64_col(h2, "b") == dstd::Vector<D>{1.0, 5.0, 2.0, 5.0});
        CHECK(f64_col(dftu_utils_test::ok(g.tail(1)), "b") ==
              dstd::Vector<D>{5.0, 0.5});
        CHECK(f64_col(dftu_utils_test::ok(g.nth(1)), "b") ==
              dstd::Vector<D>{2.0, 5.0});
        CHECK(f64_col(dftu_utils_test::ok(g.nth(-1)), "b") ==
              dstd::Vector<D>{5.0, 0.5});

        // A trailing window within the group, null until it holds `n`
        // present values (a null inside the window counts for nothing).
        CHECK(f64_col(dftu_utils_test::ok(g.rolling_sum(2)), "b") ==
              dstd::Vector<D>{ND, ND, 3.0, 10.0, 2.5});
        CHECK(i64_col(dftu_utils_test::ok(g.rolling_sum(2)), "a") ==
              dstd::Vector<I>{NI, NI, NI, 3, NI});
        CHECK(f64_col(dftu_utils_test::ok(g.rolling_mean(2)), "b") ==
              dstd::Vector<D>{ND, ND, 1.5, 5.0, 1.25});
        CHECK(f64_col(dftu_utils_test::ok(g.rolling_max(2)), "b") ==
              dstd::Vector<D>{ND, ND, 2.0, 5.0, 2.0});
        CHECK(f64_col(dftu_utils_test::ok(g.rolling_min(2)), "b") ==
              dstd::Vector<D>{ND, ND, 1.0, 5.0, 0.5});
        CHECK(i64_col(dftu_utils_test::ok(g.rolling_sum(1)), "a") ==
              dstd::Vector<I>{3, 1, NI, 2, 3});
        dftu_utils_test::expect_error(
            g.rolling_sum(0),
            dftracer::utils::common::ErrorCode::InvalidArgument);

        // The group-wise fills: a null before the group's first present value
        // stays null under ffill, after its last under bfill.
        DataFrame holes = test_types::frame(
            {"k", "a"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"x", "y", "x", "x", "y"})));
        const std::int64_t hv[5] = {0, 1, 2, 0, 0};
        const std::uint8_t hvalid[1] = {0x06};
        holes.columns.push_back(Series::flat_i64(hv, 5, hvalid));
        GroupBy hg = holes.group_by({"k"});
        CHECK(i64_col(dftu_utils_test::ok(hg.ffill()), "a") ==
              dstd::Vector<I>{NI, 1, 2, 2, 1});
        CHECK(i64_col(dftu_utils_test::ok(hg.bfill()), "a") ==
              dstd::Vector<I>{2, 1, 2, NI, NI});

        // A float NaN is a present value that pandas fills over: the group
        // fills it, and a NaN with nothing before it in its group stays one.
        constexpr double NAN_V = std::numeric_limits<double>::quiet_NaN();
        DataFrame holes_f = test_types::frame(
            {"k", "b"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"x", "y", "x", "x", "y"})));
        const double fv[5] = {NAN_V, NAN_V, 2.0, NAN_V, 3.0};
        holes_f.columns.push_back(
            Series::flat_f64(fv, 5, static_cast<const std::uint8_t*>(nullptr)));
        GroupBy fg = holes_f.group_by({"k"});
        const dstd::Vector<D> filled =
            f64_col(dftu_utils_test::ok(fg.ffill()), "b");
        REQUIRE(filled.size() == 5);
        const bool nan0 = filled[0].has_value() && std::isnan(*filled[0]);
        const bool nan1 = filled[1].has_value() && std::isnan(*filled[1]);
        CHECK(nan0);
        CHECK(nan1);
        CHECK(filled[2] == 2.0);
        CHECK(filled[3] == 2.0);
        CHECK(filled[4] == 3.0);

        // A tiny budget cuts the stream inside the group: the fill carries
        // across the cut, and a NaN before the group's first value stays one.
        constexpr std::int64_t N = 300;
        dstd::Vector<std::int64_t> nk;
        dstd::Vector<double> nv;
        for (std::int64_t i = 0; i < N; ++i) {
            nk.push_back(0);
            nv.push_back(i % 7 == 3 ? NAN_V : static_cast<double>(i));
        }
        nv[0] = NAN_V;
        const DataFrame stream =
            test_types::frame({"k", "v"}, Series::flat_i64(nk.data(), N),
                              Series::flat_f64(nv.data(), N));
        dstd::Vector<D> want_stream;
        bool have = false;
        double cur = 0.0;
        for (std::int64_t i = 0; i < N; ++i) {
            const double x = nv[static_cast<std::size_t>(i)];
            if (!std::isnan(x)) {
                have = true;
                cur = x;
            }
            want_stream.push_back(have ? D(cur) : D(NAN_V));
        }
        const dstd::Vector<D> cut = f64_col(
            run(dftu_utils_test::ok(
                    stream.lazy().memory_budget(1).group_by({"k"}).ffill())
                    .collect(7)),
            "v");
        REQUIRE(cut.size() == static_cast<std::size_t>(N));
        std::size_t differs = 0;
        for (std::size_t i = 0; i < cut.size(); ++i) {
            const bool same =
                want_stream[i].has_value() == cut[i].has_value() &&
                (!cut[i].has_value() ||
                 (std::isnan(*want_stream[i]) ? std::isnan(*cut[i])
                                              : *want_stream[i] == *cut[i]));
            if (!same) ++differs;
        }
        CHECK(differs == 0);

        // The lazy object builds the same plan; the eager one collects it.
        LazyGroupBy lg = df.lazy().group_by({"k"});
        CHECK(i64_col(run(dftu_utils_test::ok(lg.cumsum()).collect()), "a") ==
              dstd::Vector<I>{3, 1, NI, 3, 6});
        CHECK(f64_col(run(dftu_utils_test::ok(lg.rolling_mean(2)).collect()),
                      "b") == dstd::Vector<D>{ND, ND, 1.5, 5.0, 1.25});
        CHECK(i64_col(
                  run(dftu_utils_test::ok(holes.lazy().group_by({"k"}).ffill())
                          .collect()),
                  "a") == dstd::Vector<I>{NI, 1, 2, 2, 1});
        CHECK(f64_col(run(dftu_utils_test::ok(lg.rank()).collect()), "a") ==
              dstd::Vector<D>{1.5, 1.0, ND, 2.0, 1.5});
        CHECK(f64_col(run(dftu_utils_test::ok(lg.tail(1)).collect()), "b") ==
              dstd::Vector<D>{5.0, 0.5});
        CHECK(run(dftu_utils_test::ok(lg.transform(GroupwiseOp::Head, 2))
                      .collect())
                  .num_rows() == 4);

        // No keys: the whole frame is one group; ngroup has nothing to number.
        CHECK(i64_col(dftu_utils_test::ok(df.group_by({}).cumsum()), "a") ==
              dstd::Vector<I>{3, 4, NI, 6, 9});
        dftu_utils_test::expect_error(
            df.group_by({}).ngroup(),
            dftracer::utils::common::ErrorCode::InvalidArgument);
        DataFrame keys_only = test_types::frame(
            {"k"}, Series::strings(
                       dftu_utils_test::span_of<dstd::StringView>({"x", "y"})));
        dftu_utils_test::expect_error(
            keys_only.group_by({"k"}).cumsum(),
            dftracer::utils::common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("column_op: a registered column op over one column") {
        const DataFrame df = make_groups();
        dftu_dataframe* h = to_abi(df);
        REQUIRE(h);
        dftu_scalar zero{};
        zero.kind = DFTU_SCALAR_TAG_I64;
        dftu_scalar two = zero;
        two.value.i = 2;
        // cumsum over b: the other columns pass through.
        dftu_dataframe* cs = dftu_dataframe_column_op(
            h, "b", "dftu.series.cumsum", nullptr, zero, zero, nullptr);
        REQUIRE(cs);
        CHECK(dftu_dataframe_num_columns(cs) == 3);
        dftu_series* b = dftu_dataframe_column(cs, "b");
        REQUIRE(b);
        CHECK(reinterpret_cast<const double*>(dftu_series_data(b))[4] ==
              doctest::Approx(13.5));
        dftu_series_free(b);
        dftu_dataframe_free(cs);
        // A second column operand and the scalar operands in signature order.
        dftu_dataframe* add = dftu_dataframe_column_op(
            h, "b", "dftu.series.add", "b", zero, zero, nullptr);
        REQUIRE(add);
        dftu_series* bb = dftu_dataframe_column(add, "b");
        CHECK(reinterpret_cast<const double*>(dftu_series_data(bb))[1] ==
              doctest::Approx(10.0));
        dftu_series_free(bb);
        dftu_dataframe_free(add);
        dftu_scalar one = zero;
        one.value.i = 1;
        dftu_dataframe* roll = dftu_dataframe_column_op(
            h, "b", "dftu.series.rolling", nullptr, two, one, nullptr);
        REQUIRE(roll);
        dftu_series* rb = dftu_dataframe_column(roll, "b");
        CHECK(dftu_series_is_null(rb, 0));
        CHECK(reinterpret_cast<const double*>(dftu_series_data(rb))[1] ==
              doctest::Approx(3.0));
        dftu_series_free(rb);
        dftu_dataframe_free(roll);
        // Refusals: an absent column or op, an op that is not column ->
        // column, an operand without a source, a length-changing op.
        CHECK(dftu_dataframe_column_op(h, "zz", "dftu.series.cumsum", nullptr,
                                       zero, zero, nullptr) == nullptr);
        CHECK(dftu_dataframe_column_op(h, "b", "dftu.series.nope", nullptr,
                                       zero, zero, nullptr) == nullptr);
        CHECK(dftu_dataframe_column_op(h, "b", "dftu.series.sum", nullptr, zero,
                                       zero, nullptr) == nullptr);
        CHECK(dftu_dataframe_column_op(h, "b", "dftu.series.add", nullptr, zero,
                                       zero, nullptr) == nullptr);
        CHECK(dftu_dataframe_column_op(h, "b", "dftu.series.unique", nullptr,
                                       zero, zero, nullptr) == nullptr);
        dftu_dataframe_free(h);

        // The same as a plan step through the registry row.
        OpArgs a;
        a.str(1, "b").str(2, "dftu.series.cumsum").str(3, "");
        a.scalar(4, dftracer::utils::dataframe::Scalar{zero})
            .scalar(5, dftracer::utils::dataframe::Scalar{zero})
            .str(6, "");
        LazyFrame lazy = df.lazy().frame_op("dftu.frame.column_op", a, {},
                                            dstd::to_strings(df.names));
        DataFrame out = run(lazy.collect());
        CHECK(f64_col(out, "b") == dstd::Vector<D>{1.0, 6.0, 8.0, 13.0, 13.5});
    }

    TEST_CASE("group-wise transforms: C ABI and registry rows") {
        dftu_dataframe* h = to_abi(make_groups());
        REQUIRE(h);
        const char* keys[1] = {"k"};
        dftu_dataframe* cs = dftu_dataframe_group_transform(
            h, keys, 1, DFTU_GROUPWISE_CUMSUM, 0, DFTU_RANK_AVERAGE, 1);
        REQUIRE(cs);
        CHECK(dftu_dataframe_num_rows(cs) == 5);
        CHECK(dftu_dataframe_num_columns(cs) == 2);
        dftu_dataframe_free(cs);
        CHECK(dftu_dataframe_group_transform(h, keys, 1, 99, 0, 0, 1) ==
              nullptr);
        CHECK(dftu_dataframe_group_transform(h, keys, 1, DFTU_GROUPWISE_RANK, 0,
                                             7, 1) == nullptr);
        const char* bad[1] = {"nope"};
        CHECK(dftu_dataframe_group_transform(h, bad, 1, DFTU_GROUPWISE_CUMSUM,
                                             0, 0, 1) == nullptr);

        dftu_lazyframe* lf = dftu_dataframe_lazy(h);
        dftu_lazyframe* sh = dftu_lazyframe_group_transform(
            lf, keys, 1, DFTU_GROUPWISE_SHIFT, -1, DFTU_RANK_AVERAGE, 1);
        REQUIRE(sh);
        dftu_dataframe* sh_out = dftu_lazyframe_collect(sh, 0);
        REQUIRE(sh_out);
        CHECK(dftu_dataframe_num_rows(sh_out) == 5);
        CHECK(dstd::String(dftu_dataframe_column_name(sh_out, 0)) == "a");
        dftu_dataframe_free(sh_out);
        dftu_lazyframe_free(sh);
        CHECK(dftu_lazyframe_group_transform(lf, keys, 1, -1, 0, 0, 1) ==
              nullptr);

        const dftu_op_desc* fop = dftu_op_find("dftu.frame.group_transform");
        const dftu_op_desc* lop = dftu_op_find("dftu.lazy.group_transform");
        REQUIRE(fop);
        REQUIRE(lop);
        OpArgs a;
        a.strlist(1, {keys, 1})
            .i32(2, DFTU_GROUPWISE_TAIL)
            .i64(3, 1)
            .i32(4, DFTU_RANK_AVERAGE)
            .i32(5, 1);
        const dftu_dataframe* fin[1] = {h};
        dftu_dataframe* via_f = dftu_op_run_frame(fop, fin, 1, a);
        REQUIRE(via_f);
        CHECK(dftu_dataframe_num_rows(via_f) == 2);
        dftu_dataframe_free(via_f);
        const dftu_lazyframe* lin[1] = {lf};
        CHECK(rows_via_lazy_op(lop, lin, 1, a) == 2);
        dftu_lazyframe_free(lf);
        dftu_dataframe_free(h);
    }

    TEST_CASE("a plan keeps a user op that is unregistered after it is built") {
        const dftu_op_desc desc{
            "mymod.first_row", DFTU_OP_SIG(FRAME, FRAME, NONE, NONE),
            reinterpret_cast<dftu_op_generic_fn>(&first_row)};
        g_keep_alive_destroyed = 0;
        REQUIRE(register_op(desc, dstd::make_shared<KeepAlive>()));
        {
            LazyFrame plan = scan(make_base()).frame_op("mymod.first_row", {});
            REQUIRE(static_cast<bool>(plan.status()));
            REQUIRE(dftu_op_unregister("mymod.first_row") == 0);

            CHECK_FALSE(find_op("mymod.first_row").has_value());
            CHECK(dftu_op_find("mymod.first_row") == nullptr);
            CHECK(g_keep_alive_destroyed == 0);

            DataFrame out = run(plan.collect(1));
            CHECK(out.num_rows() == 1);
            CHECK(i64_col(out, "n") == dstd::Vector<I>{I(10)});

            LazyFrame again = scan(make_base()).frame_op("mymod.first_row", {});
            CHECK_FALSE(static_cast<bool>(again.status()));
        }
        CHECK(g_keep_alive_destroyed == 1);
    }

    TEST_CASE("a refused registration drops its keep-alive after the lock") {
        const dftu_op_desc desc{
            "mymod.taken", DFTU_OP_SIG(FRAME, FRAME, NONE, NONE),
            reinterpret_cast<dftu_op_generic_fn>(&first_row)};
        REQUIRE(register_op(desc, nullptr));
        g_reentered = false;
        CHECK_FALSE(
            register_op(desc, dstd::make_shared<ReenteringKeepAlive>()));
        CHECK(g_reentered);
        REQUIRE(dftu_op_unregister("mymod.taken") == 0);
    }

    TEST_CASE("a user op does not run to find the columns of no rows") {
        const dftu_op_desc desc{
            "mymod.counted", DFTU_OP_SIG(FRAME, FRAME, NONE, NONE),
            reinterpret_cast<dftu_op_generic_fn>(&counted_copy)};
        REQUIRE(register_op(desc, nullptr));
        DataFrame one = make_base().slice(0, 1);
        const LazyFrame none = scan(one.share())
                                   .frame_op("mymod.counted", {})
                                   .filter(col(1) < std::int64_t{0});
        g_counted_calls = 0;
        const DataFrame out = run(none.collect(1));
        CHECK(out.num_rows() == 0);
        CHECK(out.names.size() == one.names.size());
        CHECK(g_counted_calls == 1);

        g_counted_calls = 0;
        shape_of(scan(one.slice(0, 0)).frame_op("mymod.counted", {}));
        CHECK(g_counted_calls == 0);
        // The op may give "n" another type, so the names alone say too little.
        CHECK_FALSE(
            shape_of(
                scan(one.share()).frame_op("mymod.counted", {}, {}, {"k", "n"}))
                .has_value());
        REQUIRE(dftu_op_unregister("mymod.counted") == 0);
    }

    TEST_CASE("a user op with the name of a built-in one does not run either") {
        REQUIRE(register_op(
            {"dftu.frame.counted", DFTU_OP_SIG(FRAME, FRAME, NONE, NONE),
             reinterpret_cast<dftu_op_generic_fn>(&counted_copy)},
            nullptr));
        REQUIRE(register_op(
            {"dftu.series.counted", DFTU_OP_SIG(SERIES, SERIES, NONE, NONE),
             reinterpret_cast<dftu_op_generic_fn>(&counted_series)},
            nullptr));
        g_counted_calls = 0;
        CHECK_FALSE(
            shape_of(scan(make_base()).frame_op("dftu.frame.counted", {}))
                .has_value());
        CHECK_FALSE(
            shape_of(with_series_op(make_base(), "n", "dftu.series.counted"))
                .has_value());
        CHECK(g_counted_calls == 0);
        // The library's own column op does run.
        CHECK(shape_of(with_series_op(make_base(), "n", "dftu.series.abs"))
                  .has_value());
        REQUIRE(dftu_op_unregister("dftu.frame.counted") == 0);
        REQUIRE(dftu_op_unregister("dftu.series.counted") == 0);
    }

    TEST_CASE("no_rows of a plan that failed gives its error") {
        const LazyFrame bad = scan(make_base()).frame_op("mymod.none", {});
        REQUIRE_FALSE(bad.status().has_value());
        const auto shape = bad.no_rows().get();
        REQUIRE_FALSE(shape.has_value());
        CHECK(shape.error().message() == bad.status().error().message());
    }

    TEST_CASE("an answer with no rows lets its input go") {
        const auto free =
            +[](void* freed) { *static_cast<bool*>(freed) = true; };
        const dstd::Vector<std::int64_t> cells(1000, 7);
        const auto is_freed = [&](const auto& answer_of) {
            bool freed = false;
            dstd::Optional<DataFrame> answer;
            {
                DataFrame in;
                in.names.emplace_back("v");
                in.columns.push_back(Series::from_borrowed(
                    TypeId::Int64, cells.data(), 1000, nullptr, free, &freed));
                answer = answer_of(scan(std::move(in)));
            }
            REQUIRE(answer.has_value());
            CHECK(answer->num_rows() == 0);
            REQUIRE(answer->columns.size() == 1);
            CHECK(answer->columns[0].type() == TypeId::Int64);
            return freed;
        };
        CHECK(is_freed([](const LazyFrame& lf) { return shape_of(lf); }));
        CHECK(is_freed([](const LazyFrame& lf) {
            return dstd::Optional<DataFrame>(
                run(lf.filter(col(0) < std::int64_t{0}).collect(64)));
        }));
        CHECK(is_freed([](const LazyFrame& lf) {
            return shape_of(lf.sort_by("v").with_column("v", col(0)));
        }));
    }

    TEST_CASE("an answer with no rows holds no value of a wide type") {
        constexpr std::int32_t WIDTH = 1 << 20;
        const auto wide = [] {
            const dstd::String cell(WIDTH, 'x');
            return test_types::frame({"v", "b"}, i64s({1}),
                                     make_fixed_size_binary({&cell, 1}, WIDTH));
        };
        const auto check = [&](const DataFrame& none) {
            CHECK(none.num_rows() == 0);
            REQUIRE(none.columns.size() == 2);
            CHECK(none.columns[1].data_type() == wide().columns[1].data_type());
            const auto& block = none.columns[1].handle()->data.block();
            CHECK((!block || block.size() < WIDTH));
        };
        const auto none = shape_of(scan(wide()));
        REQUIRE(none.has_value());
        check(*none);
        check(run(scan(wide()).head(0).collect(1)));
        check(run(scan(wide()).filter(col(0) < std::int64_t{0}).collect(1)));
        check(run(scan(wide())
                      .filter(col(0) > std::int64_t{0})
                      .filter(col(0) < std::int64_t{0})
                      .sort_by("v")
                      .collect(1)));
    }

    TEST_CASE("a query with rows binds no function for the shape of no rows") {
        const auto plus = make_udf<CountedPlus>();
        REQUIRE(plus);
        const auto total = make_udaf<CountedSum>();
        REQUIRE(total);
        GroupAgg sum{Agg::Udaf, "n", "n"};
        sum.fn = CountedSum::NAME;
        const auto base = [] { return scan(make_base()); };
        const auto plused = [&] {
            return base().with_column("n", (*plus)(col(1)));
        };
        const auto summed = [&] {
            return base().group_by(dstd::Vector<dstd::String>{"k"}, {sum});
        };
        // The binds that a run adds to those of building its plan.
        const auto binds = [](const LazyFrame& plan) {
            g_bind_count = 0;
            CHECK(run(plan.collect(1)).num_rows() > 0);
            return g_bind_count;
        };
        // A scalar function is bound to run and to size its column, and a join
        // asks its side for the types once.
        CHECK(binds(plused()) == 2);
        CHECK(binds(plused().filter(col(1) > std::int64_t{0}).sort_by("k")) ==
              2);
        CHECK(binds(base().concat(plused())) == 2);
        CHECK(binds(plused().concat(base())) == 2);
        CHECK(binds(base().join(plused(), {"k"})) == 3);
        CHECK(binds(summed()) == 1);
        CHECK(binds(base().concat(summed())) == 1);
    }

    TEST_CASE("the columns of an answer with no rows have their names") {
        const auto check = [](const DataFrame& none) {
            CHECK(none.num_rows() == 0);
            REQUIRE(none.columns.size() == 2);
            for (std::size_t i = 0; i < none.columns.size(); ++i)
                CHECK(none.columns[i].name() == none.names[i].view());
        };
        const auto none_in = [](const LazyFrame& lf) {
            return lf.filter(col(1) < std::int64_t{-100});
        };
        const auto total = make_udaf<CountedSum>();
        REQUIRE(total);
        GroupAgg sum{Agg::Udaf, "n", "n"};
        sum.fn = CountedSum::NAME;
        // Of a frame that is read, and of the types that a function declares.
        for (const LazyFrame& plan :
             {scan(make_base()).select({"n", "k"}),
              scan(make_base())
                  .group_by(dstd::Vector<dstd::String>{"k"}, {sum})}) {
            const auto shape = shape_of(plan);
            REQUIRE(shape.has_value());
            check(*shape);
        }
        check(run(none_in(scan(make_base()).select({"k", "n"})).collect(64)));
        const auto renamed =
            shape_of(make_base().lazy().select({"k", "n"}).rename({"a", "b"}));
        REQUIRE(renamed.has_value());
        check(*renamed);
    }

    TEST_CASE("no_rows owns its plan and never has a row") {
        auto task = make_base().lazy().no_rows();
        const auto shape = dftu_utils_test::ok(task.get());
        REQUIRE(shape.has_value());
        CHECK(shape->num_rows() == 0);
        CHECK(shape->names.size() == make_base().names.size());

        const dstd::Vector<GroupAgg> count{{Agg::Count, "n", "c", 0.0}};
        const auto counted = shape_of(
            make_base().lazy().group_by(dstd::Vector<dstd::String>{}, count));
        REQUIRE(counted.has_value());
        CHECK(counted->num_rows() == 0);
    }

    TEST_CASE("each step after one that lists no column names its columns") {
        const auto numbers = [](std::int64_t rows) {
            return test_types::frame({"k", "n"}, i64s({2, 1, 3}),
                                     i64s({10, 20, 30}))
                .head(rows);
        };
        const auto prefixed = [] {
            const dstd::Vector<GroupAgg> aggs{{Agg::Count, "", "c", 0.0}};
            const dstd::Vector<AggDynSpec> dyn{{AggOp::Max, 0.0, ""}};
            return scan(test_types::frame(
                            {"k", "arg.n", "arg.z"}, i64s({2, 1, 2, 3}),
                            i64s({10, 20, 7, 5}), i64s({4, 5, 6, 7})))
                .group_by({"k"}, aggs, dyn, "arg.");
        };
        const auto spread = [&](std::int64_t rows) {
            return scan(numbers(rows))
                .asof(scan(test_types::frame(
                               {"k", "p", "v"}, i64s({1, 1, 2}),
                               Series::strings(
                                   dftu_utils_test::span_of<dstd::StringView>(
                                       {"n", "z", "n"})),
                               i64s({10, 20, 30})))
                          .pivot("k", "p", "v", "sum"),
                      "k", {}, AsofDirection::Backward);
        };
        using Step = LazyFrame (*)(const LazyFrame&);
        struct Named {
            const char* name;
            Step step;
        };
        const Named steps[] = {
            {"with_row_index",
             [](const LazyFrame& f) { return f.with_row_index("i"); }},
            {"with_column",
             [](const LazyFrame& f) {
                 return f.with_column("q", lit(std::int64_t{1}));
             }},
            {"with_column of a column",
             [](const LazyFrame& f) {
                 return f.with_column("q",
                                      dataframe::col(1) + lit(std::int64_t{1}));
             }},
            {"drop", [](const LazyFrame& f) { return f.drop({"n"}); }},
            {"select", [](const LazyFrame& f) { return f.select({"n", "k"}); }},
            {"to_front", [](const LazyFrame& f) { return f.to_front({"n"}); }},
            {"rename_columns",
             [](const LazyFrame& f) { return f.rename_columns({"n"}, {"m"}); }},
            {"null_count", [](const LazyFrame& f) { return f.null_count(); }},
            {"null_count, with_row_index",
             [](const LazyFrame& f) {
                 return f.null_count().with_row_index("i");
             }},
            {"slice", [](const LazyFrame& f) { return f.slice(1, 1); }},
            {"tail", [](const LazyFrame& f) { return f.tail(1); }},
            {"reverse", [](const LazyFrame& f) { return f.reverse(); }},
            {"take",
             [](const LazyFrame& f) {
                 return f.take(dftu_utils_test::span_of<std::int64_t>({1, 0}));
             }},
            {"filter",
             [](const LazyFrame& f) {
                 return f.filter(dataframe::col(0) > std::int64_t{1});
             }},
            {"filter_mask",
             [](const LazyFrame& f) {
                 const dstd::Vector<int> keep = {1, 0, 1};
                 return f.filter_mask(bool_column(keep));
             }},
            {"drop_nulls", [](const LazyFrame& f) { return f.drop_nulls(); }},
            {"fill_null",
             [](const LazyFrame& f) { return f.fill_null(std::int64_t{3}); }},
            {"drop_nans", [](const LazyFrame& f) { return f.drop_nans(); }},
            {"fill_nan", [](const LazyFrame& f) { return f.fill_nan(3.0); }},
            {"sort_by", [](const LazyFrame& f) { return f.sort_by("n"); }},
            {"sort_by_multi",
             [](const LazyFrame& f) { return f.sort_by_multi({"n", "k"}); }},
            {"topk", [](const LazyFrame& f) { return f.topk("n", 1); }},
            {"unique", [](const LazyFrame& f) { return f.unique(); }},
            {"unique of k", [](const LazyFrame& f) { return f.unique({"k"}); }},
            {"head_by", [](const LazyFrame& f) { return f.head_by({"k"}, 1); }},
            {"sample", [](const LazyFrame& f) { return f.sample(1, 7); }},
            {"is_duplicated",
             [](const LazyFrame& f) { return f.is_duplicated(); }},
            {"unpivot",
             [](const LazyFrame& f) { return f.unpivot({"k"}, {"n"}); }},
            {"group_by",
             [](const LazyFrame& f) {
                 return f.group_by("k", {{Agg::Sum, "n", "s", 0.0}});
             }},
            {"reduce", [](const LazyFrame& f) { return f.reduce(Agg::Sum); }},
            {"describe", [](const LazyFrame& f) { return f.describe(); }},
            {"join",
             [](const LazyFrame& f) {
                 return f.join(scan(make_variant()), {"k"}, JoinHow::Left);
             }},
            {"concat", [](const LazyFrame& f) { return f.concat(f); }},
            {"compare_agg",
             [](const LazyFrame& f) {
                 return f.select({"k", "n"})
                     .compare_agg(scan(make_variant()), 1);
             }},
            {"add to a column",
             [](const LazyFrame& f) {
                 OpArgs args;
                 args.str(1, "n")
                     .str(2, "dftu.series.add")
                     .str(3, "n")
                     .str(6, "n");
                 return f.frame_op("dftu.frame.column_op", args);
             }},
            {"join on the right",
             [](const LazyFrame& f) {
                 return scan(make_base()).join(f, {"k"}, JoinHow::Left);
             }},
            {"join on the right, with_row_index",
             [](const LazyFrame& f) {
                 return scan(make_base())
                     .join(f, {"k"}, JoinHow::Left)
                     .with_row_index("i");
             }},
            {"nest join on the right",
             [](const LazyFrame& f) {
                 return scan(make_base()).join(f, {"k"}, JoinHow::Nest, "all");
             }},
            {"nest join on the right, with_row_index",
             [](const LazyFrame& f) {
                 return scan(make_base())
                     .join(f, {"k"}, JoinHow::Nest, "all")
                     .with_row_index("i");
             }},
            {"nest join of to_dummies, with_row_index",
             [](const LazyFrame& f) {
                 return f
                     .join(scan(test_types::frame(
                                    {"k", "p", "v"}, i64s({1, 1, 2}),
                                    i64s({5, 6, 5}), i64s({10, 20, 30})))
                               .to_dummies("p"),
                           {"k"}, JoinHow::Nest, "all")
                     .with_row_index("i");
             }},
            {"semi join on the right",
             [](const LazyFrame& f) {
                 return scan(make_base()).join(f, {"k"}, JoinHow::Semi);
             }},
            {"compare_agg of the start",
             [](const LazyFrame& f) { return f.compare_agg(f, 1); }},
            {"asof of the start",
             [](const LazyFrame& f) {
                 return f.asof(scan(test_types::frame({"k", "w"}, i64s({1, 3}),
                                                      i64s({15, 7}))),
                               "k", {}, AsofDirection::Backward);
             }},
            {"asof",
             [](const LazyFrame& f) {
                 return f.sort_by("k").asof(
                     scan(test_types::frame({"k", "w"}, i64s({1, 3}),
                                            i64s({15, 7}))),
                     "k", {}, AsofDirection::Backward);
             }},
        };
        const dstd::Pair<const char*, LazyFrame> heads[] = {
            {"frame op", row_numbered(numbers(3))},
            {"group by of a prefix", prefixed()},
            {"asof of a pivot", spread(3)},
            {"frame op of no rows", row_numbered(numbers(0))},
            {"asof of a pivot of no rows", spread(0)},
        };
        for (const auto& [head_name, head] : heads) {
            CAPTURE(head_name);
            CHECK(head.schema().empty());
            const DataFrame whole = run(head.collect());
            for (const Named& s : steps) {
                CAPTURE(s.name);
                const auto want =
                    default_runtime()
                        .submit(s.step(lazy(whole.share())).collect())
                        .get();
                for (const std::uint64_t budget : {0, 1 << 20}) {
                    CAPTURE(budget);
                    LazyFrame plan = s.step(head);
                    if (budget > 0) plan = plan.memory_budget(budget);
                    const auto got =
                        default_runtime().submit(plan.collect(2)).get();
                    if (!got.has_value() && !want.has_value()) {
                        CHECK(got.error().code() == want.error().code());
                        continue;
                    }
                    if (!got.has_value() || !want.has_value()) {
                        CHECK_MESSAGE(false,
                                      (got ? want : got).error().message());
                        continue;
                    }
                    CHECK(dstd::to_strings(got->names) ==
                          dstd::to_strings(want->names));
                    if (got->columns.size() == want->columns.size())
                        check_cell_texts(*got, *want);
                }
            }
        }
    }

    TEST_CASE("concat takes the columns of a right side that lists none") {
        for (const std::uint64_t budget : {0, 1 << 20}) {
            CAPTURE(budget);
            const auto both = [&](DataFrame left) {
                LazyFrame plan =
                    scan(std::move(left)).concat(row_numbered(make_base()));
                if (budget > 0) plan = plan.memory_budget(budget);
                return run(plan.collect(2));
            };
            const DataFrame same = both(test_types::frame(
                {"k", "n", "rn"}, i64s({7}), i64s({8}), i64s({9})));
            CHECK(i64_col(same, "k") == dstd::Vector<I>{7, 2, 1});
            CHECK(i64_col(same, "rn") == dstd::Vector<I>{9, 1, 2});
            const DataFrame others = both(test_types::frame(
                {"a", "b", "k"}, i64s({7}), i64s({8}), i64s({9})));
            CHECK(dstd::to_strings(others.names) ==
                  dstd::Vector<dstd::String>{"a", "b", "k", "n", "rn"});
            CHECK(i64_col(others, "a") == dstd::Vector<I>{7, NI, NI});
            CHECK(i64_col(others, "k") == dstd::Vector<I>{9, 2, 1});
        }
    }

    TEST_CASE(
        "a rename after a step that lists no column refuses a name twice") {
        const LazyFrame plan = row_numbered(make_base());
        const auto got =
            default_runtime()
                .submit(plan.rename_columns({"n"}, {"k"}).collect(1))
                .get();
        REQUIRE_FALSE(got.has_value());
        CHECK(got.error().message().find("used by two columns") !=
              dstd::String::npos);
        const DataFrame swapped =
            run(plan.rename_columns({"n", "k"}, {"k", "n"}).collect(1));
        CHECK(i64_col(swapped, "k") == dstd::Vector<I>{10, 20});
    }
}
