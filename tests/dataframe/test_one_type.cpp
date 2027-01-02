// SPDX-License-Identifier: MIT
// A step that keeps rows between the blocks of a plan with no known types has
// one type for each column, in the memory it may use.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/cap_guard.h>
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/peak_sampler.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::ok;
using test_types::frame;
using test_types::untyped_nulls;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::int64_t BLOCK_ROWS = 1024;
constexpr std::size_t WIDTH = 1000;

Series text_nulls(std::int64_t rows) {
    return Series::nulls(TypeId::String, rows);
}

bool is_untyped(const Series& c) { return c.data_type().is_untyped(); }

// Makes `blocks` blocks of about a megabyte each as they are read: `v`, the
// row number, an integer but in the last block a double, and a wide text.
struct WideSource : Source {
    explicit WideSource(std::int64_t count) : blocks(count) {}

    Schema schema() const override {
        Schema s;
        for (const char* name : {"v", "text"})
            s.fields.push_back(
                Field{dstd::String(name), scalar(TypeId::Unknown), true});
        return s;
    }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<Blocks>(blocks);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

    struct Blocks : Cursor {
        explicit Blocks(std::int64_t count) : left(count) {}

        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (left == 0) co_return MorselResult(dstd::nullopt);
            --left;
            dstd::Vector<std::int64_t> ints(BLOCK_ROWS);
            std::iota(ints.begin(), ints.end(), first);
            first += BLOCK_ROWS;
            const Series v = Series::flat_i64(ints.data(), BLOCK_ROWS);
            const dstd::Vector<dstd::String> text(BLOCK_ROWS,
                                                  dstd::String(WIDTH, '.'));
            Morsel m;
            m.rows = BLOCK_ROWS;
            m.columns.push_back(left == 0 ? v.cast(TypeId::Float64)
                                          : v.share());
            m.columns.push_back(Series::strings(text));
            co_return MorselResult(std::move(m));
        }

        std::int64_t left;
        std::int64_t first = 0;
    };

    std::int64_t blocks;
};

// Declares its first column only.
struct OpenParts : test_types::PartsSource {
    explicit OpenParts(dstd::Span<const DataFrame> parts)
        : PartsSource(parts, 1) {}
    bool undeclared_columns() const override { return true; }
};

// Counts how often a plan over it asks for its columns and for their types, and
// how often it is read. Its types are in `typed`, which it gives once for each
// of the first `faults` asks that fail.
struct AskedSource : test_types::UntypedSource {
    AskedSource(dstd::Span<const DataFrame> parts, bool has_open,
                int fault_count = 0)
        : UntypedSource(parts, parts.front().columns.size()),
          is_open(has_open),
          faults(fault_count) {
        if (has_open) typed = dstd::make_shared<AskedSource>(parts, false);
    }
    bool has_open_columns() const override {
        ++opens;
        return is_open;
    }
    bool can_learn_types() const override { return true; }
    coro::CoroTask<dstd::Result<dstd::SharedPtr<const Source>>> with_types()
        const override {
        if (reads++ < faults)
            co_return common::make_error<"the read {} failed">(
                common::ErrorCode::Io, reads.load());
        co_return dstd::SharedPtr<const Source>(typed);
    }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ++scans;
        return UntypedSource::scan(req);
    }

    bool is_open;
    int faults;
    dstd::SharedPtr<const AskedSource> typed;
    mutable std::atomic<int> scans{0};
    mutable std::atomic<int> opens{0};
    mutable std::atomic<int> reads{0};
};

// A plan that reads `source` in 1 << DOUBLINGS places.
constexpr int DOUBLINGS = 10;
LazyFrame doubled(dstd::SharedPtr<const Source> source) {
    LazyFrame plan = LazyFrame::scan(std::move(source));
    for (int i = 0; i < DOUBLINGS; ++i) plan = plan.concat(plan);
    return plan;
}

// 7 and a text, a block each.
dstd::Vector<DataFrame> number_and_text() {
    const std::int64_t seven[] = {7};
    dstd::Vector<DataFrame> parts;
    parts.push_back(frame({"v"}, Series::flat_i64(seven, 1)));
    parts.push_back(frame(
        {"v"}, Series::strings(dstd::Vector<dstd::String>{dstd::String("x")})));
    return parts;
}

}  // namespace

TEST_CASE("joined nulls have no type only when no part has one") {
    for (const bool untyped_first : {false, true}) {
        CAPTURE(untyped_first);
        const Series none = untyped_nulls(1), typed = text_nulls(2);
        const Series* const both[] = {untyped_first ? &none : &typed,
                                      untyped_first ? &typed : &none};
        const Series out = ok(join_parts(both));
        CHECK(out.type() == TypeId::String);
        CHECK(out.null_count() == 3);
        CHECK_FALSE(is_untyped(out));
    }
    const Series a = untyped_nulls(1), b = untyped_nulls(2),
                 empty = text_nulls(0);
    const Series* const none[] = {&a, &b};
    CHECK(is_untyped(ok(join_parts(none))));
    const Series* const with_empty[] = {&empty, &a};
    CHECK(is_untyped(ok(join_parts(with_empty))));
}

TEST_CASE("a list function reads a column of no type as nulls") {
    const Series none = untyped_nulls(2);
    const Series* const in[] = {&none};
    const Expr v = expr_col(0);
    dftu_scalar one{};
    one.kind = DFTU_SCALAR_TAG_I64;
    one.value.i = 1;
    for (const Expr& e : {expr_list_size(v), expr_list_get(v, 0),
                          expr_list_sum(v), expr_list_contains(v, one)})
        CHECK(ok(eval(e, in)).null_count() == 2);
}

TEST_CASE("a choice of an untyped column and a text has the type text") {
    const Series none = untyped_nulls(2, TypeId::String), text = text_nulls(2);
    const Series* const in[] = {&none, &text};
    const Expr args[] = {expr_col(0), expr_col(1)};
    const Series out = ok(eval(expr_coalesce(args), in));
    CHECK(out.type() == TypeId::String);
    CHECK_FALSE(is_untyped(out));
}

TEST_CASE("the types of a view come from each row below it once") {
    constexpr std::int32_t LISTS = 4, ITEMS = 4096;
    constexpr std::int64_t ROWS = 8192;
    dstd::Vector<std::int64_t> items(LISTS * ITEMS, 1);
    items.back() = -1;
    dstd::Vector<std::int32_t> offsets;
    for (std::int32_t l = 0; l <= LISTS; ++l) offsets.push_back(l * ITEMS);
    dstd::Vector<std::int64_t> rows(ROWS);
    for (std::int64_t r = 0; r < ROWS; ++r)
        rows[static_cast<std::size_t>(r)] = r % LISTS;
    const DataFrame views = frame(
        {"v"},
        selection_over(Series::list(offsets, Series::flat_i64(items.data(),
                                                              LISTS * ITEMS)),
                       rows));
    DataFrame types;
    // Each row on its own would take 256 MiB.
    CHECK(dftu_utils_test::peak_of([&] {
              types = dftu_utils_test::ok(type_rows(views));
          }) < 16 * MIB);
    const Series& lists = types.columns.front();
    REQUIRE(lists.type() == TypeId::List);
    const Series kinds = lists.child(0);
    REQUIRE(kinds.length() > 0);
    CHECK(kinds.data<std::int64_t>()[0] == -1);
}

TEST_CASE("rows that wait for their type go to disk under a cap alone") {
    constexpr std::int64_t BLOCKS = 96;
    const LazyFrame plan =
        LazyFrame::scan(dstd::make_shared<WideSource>(BLOCKS));
    const std::int64_t rows = BLOCKS * BLOCK_ROWS;
    const auto check = [&](const LazyFrame& step, dstd::StringView name) {
        CAPTURE(name);
        const std::size_t cap = cap_with(48 * MIB);
        DataFrame out;
        {
            const CapGuard guard(cap);
            out = ok(default_runtime().submit(step.collect()).get());
        }
        REQUIRE(out.num_rows() == 1);
        CHECK(out.columns.front().type() == TypeId::Float64);
        CHECK(out.columns.front().data<double>()[0] ==
              static_cast<double>(rows - 1));
    };
    check(plan.topk("v", 1), "topk");
    check(plan.sort_by("v", true).head(1), "sort");
}

TEST_CASE("a fill of an undeclared field has the type of all its blocks") {
    const std::int64_t whole[] = {1, 2, 3};
    const std::uint8_t last_is_null[] = {0b011};
    const double half[] = {0.5};
    dstd::Vector<DataFrame> parts;
    parts.push_back(frame({"a", "x"}, Series::flat_i64(whole, 3),
                          Series::flat_i64(whole, 3, last_is_null)));
    parts.push_back(frame({"a", "x"}, Series::flat_i64(whole, 1),
                          Series::flat_f64(half, 1)));
    parts.push_back(frame({"a"}, Series::flat_i64(whole, 1)));
    const LazyFrame plan = LazyFrame::scan(dstd::make_shared<OpenParts>(parts));
    const DataFrame out =
        ok(default_runtime().submit(plan.fill_null(0.25).collect()).get());
    REQUIRE(out.num_rows() == 5);
    const Series x = out.columns.back().materialize();
    REQUIRE(x.type() == TypeId::Float64);
    CHECK(x.data<double>()[2] == 0.25);
    CHECK(x.data<double>()[3] == 0.5);
    // The last block does not have the field.
    CHECK(x.data<double>()[4] == 0.25);
}

TEST_CASE("a group state of a plan with no step reads blocks of one type") {
    // As floats the first two are one key.
    const std::int64_t whole[] = {std::int64_t{1} << 53,
                                  (std::int64_t{1} << 53) + 1};
    const double half[] = {0.5};
    dstd::Vector<DataFrame> parts;
    parts.push_back(frame({"v"}, Series::flat_i64(whole, 2)));
    parts.push_back(frame({"v"}, Series::flat_f64(half, 1)));
    const LazyFrame plan =
        LazyFrame::scan(dstd::make_shared<test_types::UntypedSource>(parts, 1));
    const auto state = ok(default_runtime()
                              .submit(plan.collect_group_state(
                                  {"v"}, {GroupAgg{Agg::Count, "v", "n"}}))
                              .get());
    const DataFrame out = dftu_utils_test::ok(
        agg_finalize(*state, dstd::Vector<dstd::String>{"v"}));
    CHECK(out.num_rows() == 2);
    CHECK(out.columns.front().type() == TypeId::Float64);
}

TEST_CASE("a plan that reads a source in many places asks it once") {
    const auto open = dstd::make_shared<AskedSource>(number_and_text(), true);
    const DataFrame out = ok(
        default_runtime().submit(doubled(open).sort_by("v").collect()).get());
    REQUIRE(out.num_rows() == 2 << DOUBLINGS);
    const Series v = out.columns.front().materialize();
    CHECK(v.type() == TypeId::String);
    // A text beside a number is JSON.
    CHECK(v.string_at(0) == "\"x\"");
    CHECK(v.string_at(out.num_rows() - 1) == "7");
    CHECK(open->reads.load() == 1);
    // Each place reads the source with the types.
    CHECK(open->scans.load() == 0);
    CHECK(open->typed->scans.load() == 1 << DOUBLINGS);

    const auto closed =
        dstd::make_shared<AskedSource>(number_and_text(), false);
    const auto rows = doubled(closed).stream();
    CHECK(closed->opens.load() < 1 << DOUBLINGS);
    CHECK(closed->reads.load() == 0);
}

TEST_CASE("a cursor gives the first error of its types at its first pull") {
    const LazyFrame plan = LazyFrame::scan(dstd::make_shared<AskedSource>(
                                               number_and_text(), true, 1))
                               .sort_by("v");
    const auto cursor = ok(plan.open_cursor());
    const bool is_narrowed =
        ok(default_runtime()
               .submit(cursor->narrow(col(0) > std::int64_t{1}))
               .get());
    CHECK_FALSE(is_narrowed);
    for (int i = 0; i < 2; ++i) {
        CAPTURE(i);
        const auto m = default_runtime().submit(cursor->next(64)).get();
        REQUIRE_FALSE(m.has_value());
        CHECK(m.error().message().find("the read 1 failed") !=
              dstd::StringView::npos);
    }
}

TEST_CASE("a cursor that learned its types names its columns at its end") {
    const auto source = dstd::make_shared<AskedSource>(number_and_text(), true);
    const auto cursor =
        ok(LazyFrame::scan(source).to_dummies("v").open_cursor());
    for (;;) {
        const auto m = ok(default_runtime().submit(cursor->next(64)).get());
        if (!m) break;
    }
    CHECK(source->reads.load() == 1);
    const auto names = cursor->out_names();
    REQUIRE(names);
    CHECK(*names == dstd::Vector<dstd::String>{"v_\"x\"", "v_7"});
}

TEST_CASE("rows that wait for their type keep the row ids that they have") {
    const std::int64_t key[] = {1}, whole[] = {3};
    const double half[] = {0.5};
    dstd::Vector<DataFrame> parts;
    for (const bool is_whole : {true, true, false})
        parts.push_back(frame(
            {"k", "v"}, Series::flat_i64(key, 1),
            is_whole ? Series::flat_i64(whole, 1) : Series::flat_f64(half, 1)));
    // The last row by its id comes before the one at the end.
    const LazyFrame plan =
        LazyFrame::scan(dstd::make_shared<test_types::UntypedSource>(
            parts, 2, dstd::Vector<std::int64_t>{-1, 20, 10}));
    const DataFrame out =
        ok(default_runtime()
               .submit(plan.group_by(dstd::Vector<dstd::String>{"k"},
                                     {GroupAgg{Agg::Last, "v", "v"}})
                           .collect())
               .get());
    REQUIRE(out.num_rows() == 1);
    const Series v = out.columns.back().materialize();
    REQUIRE(v.type() == TypeId::Float64);
    CHECK(v.data<double>()[0] == 3.0);
}
