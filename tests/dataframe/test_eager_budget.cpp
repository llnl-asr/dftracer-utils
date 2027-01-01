// SPDX-License-Identifier: MIT
// An operation on a table in memory follows the budget of the process: past it
// the state and the result go to disk, and the rows, their order and their
// types are those of a run with no budget.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/cap_guard.h>
#include <dataframe/disk_room.h>
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/peak_sampler.h>
#include <dataframe/spill_slot.h>
#include <dataframe/total_udaf.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/computed.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dataframe/udf.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <numeric>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;
using dftu_utils_test::check_full;
using dftu_utils_test::DiskRoom;
using dftu_utils_test::ok;
using dftu_utils_test::SpillDir;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::size_t BUDGET = MIB / 2;

using Names = dstd::Vector<dstd::String>;

struct BudgetGuard : ConfigGuard {
    explicit BudgetGuard(std::size_t budget, std::size_t cap = 0)
        : ConfigGuard(CapGuard::with(cap, budget)) {}
};

// `rows` rows: k has `keys` values and a null in each 97 rows, v has nulls, s
// is a text of `keys` values with nulls, and l is a list of `items` values, or
// an empty or null one.
DataFrame input(std::int64_t rows, std::int64_t keys, std::int64_t items = 1) {
    dstd::Vector<I> k;
    dstd::Vector<dstd::Optional<double>> v;
    dstd::Vector<dstd::String> s;
    dstd::Vector<std::int32_t> offsets{0};
    dstd::Vector<std::int64_t> list;
    dstd::Vector<bool> has_text;
    for (std::int64_t i = 0; i < rows; ++i) {
        const std::int64_t key = i * 7919 % keys;
        k.push_back(i % 97 == 5 ? NI : I(key));
        v.push_back(i % 11 == 3 ? dstd::nullopt
                                : dstd::Optional<double>(
                                      static_cast<double>(i % 997) * 0.5));
        s.push_back(dstd::fmt<"a name of some length {}">(key));
        has_text.push_back(i % 89 != 7);
        if (i % 13 != 0)
            for (std::int64_t j = 0; j < items; ++j) list.push_back(i * 10 + j);
        offsets.push_back(static_cast<std::int32_t>(list.size()));
    }
    dstd::Vector<std::int64_t> ks;
    dstd::Vector<double> vs;
    for (const I& x : k) ks.push_back(x.value_or(0));
    for (const auto& x : v) vs.push_back(x.value_or(0.0));
    const auto text_bits = bits_of(std::move(has_text));
    dstd::Vector<dstd::StringView> views(s.begin(), s.end());
    return frame({"k", "v", "s", "l"}, i64s(ks, validity_of(k)),
                 f64s(vs, validity_of(v)),
                 Series::strings(views, text_bits.data()),
                 Series::list(offsets, i64s(std::move(list))));
}

void check_same(const DataFrame& got, const DataFrame& want) {
    CHECK(dstd::to_strings(got.names) == dstd::to_strings(want.names));
    REQUIRE(got.columns.size() == want.columns.size());
    for (std::size_t c = 0; c < want.columns.size(); ++c)
        CHECK(got.columns[c].data_type() == want.columns[c].data_type());
    CHECK(dstd::to_strings(got.index_names()) ==
          dstd::to_strings(want.index_names()));
    check_cell_texts(got, want);
}

// `op` under `budget` gives what it gives with none, writes to disk on the way
// and leaves no file, also when a write fails.
template <class Op>
void check_spills(Op&& op, std::size_t budget = BUDGET) {
    const DataFrame want = ok(op());
    const SpillDir dir;
    const BudgetGuard guard(budget);
    {
        const DiskRoom none(0);
        const auto full = op();
        REQUIRE_FALSE(full.has_value());
        check_full(full.error(), dir);
        CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
    }
    CHECK(spill_slot_bytes() == 0);
    check_same(ok(op()), want);
    CHECK(spill_slot_bytes() == 0);
    CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
}

GroupAgg agg(Agg op, dstd::StringView column, dstd::StringView out,
             double param = 0.0, dstd::StringView by = {}) {
    return GroupAgg{op, dstd::String(column), dstd::String(out), param,
                    dstd::String(by)};
}

// `rows` rows whose sorted key k changes after each `run` rows, and a value v.
DataFrame sorted_input(std::int64_t rows, std::int64_t run) {
    dstd::Vector<std::int64_t> k;
    dstd::Vector<double> v;
    for (std::int64_t i = 0; i < rows; ++i) {
        k.push_back(i / run);
        v.push_back(static_cast<double>(i % 997) * 0.5);
    }
    return frame({"k", "v"}, i64s(k), f64s(v));
}

// `op` under `budget` gives what it gives with none and writes nothing.
template <class Op>
void check_stays(Op&& op, std::size_t budget = BUDGET) {
    const DataFrame want = ok(op());
    const BudgetGuard guard(budget);
    const DiskRoom none(0);
    check_same(ok(op()), want);
}

}  // namespace

TEST_CASE("a join past the budget keeps its rows and their order") {
    const DataFrame left = input(3'000, 200);
    const DataFrame right = input(2'000, 220);
    const Names on{"k"};
    for (const JoinHow how :
         {JoinHow::Inner, JoinHow::Left, JoinHow::Right, JoinHow::Outer}) {
        CAPTURE(static_cast<int>(how));
        for (const bool nulls_equal : {false, true})
            check_spills([&] {
                return left.join(right, on, on, how, "_right", nulls_equal);
            });
    }
    const DataFrame few = ok(right.select(Names{"v", "s"})).slice(0, 40);
    check_spills(
        [&] { return left.join(few, Names{}, Names{}, JoinHow::Cross); });
}

TEST_CASE("a filtering join past the budget keeps its rows") {
    const DataFrame left = input(20'000, 5'000);
    const DataFrame right = input(2'500, 2'500);
    const Names on{"k"};
    for (const JoinHow how : {JoinHow::Semi, JoinHow::Anti}) {
        CAPTURE(static_cast<int>(how));
        check_spills([&] { return left.join(right, on, on, how); }, MIB / 8);
    }
}

TEST_CASE("a lookup past the budget keeps its rows and their order") {
    constexpr std::int64_t KEYS = 5'000;
    const DataFrame left = input(20'000, 2 * KEYS);
    dstd::Vector<std::int64_t> k;
    dstd::Vector<dstd::String> name;
    for (std::int64_t i = 0; i < KEYS; ++i) {
        k.push_back(i);
        name.push_back(dstd::fmt<"the name of {}">(i));
    }
    const DataFrame right =
        frame({"k", "name", "n"}, i64s(k), Series::strings(name), i64s(k));
    const Names on{"k"};
    check_spills([&] { return left.join(right, on, on, JoinHow::Lookup); },
                 MIB / 8);
}

TEST_CASE("the unmatched right rows of a join past the budget leave in order") {
    const DataFrame left = input(50, 7);
    DataFrame right = input(20'000, 20'000);
    const Names on{"s"};
    check_spills([&] { return left.join(right, on, on, JoinHow::Right); });
}

TEST_CASE("a join with many matches keeps the heap near the budget") {
    constexpr std::int64_t ROWS = 6'000;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<std::int64_t> v;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        k.push_back(i % 60);
        v.push_back(i);
    }
    const DataFrame left = frame({"k", "a"}, i64s(k), i64s(v));
    const DataFrame right = frame({"k", "b"}, i64s(k), i64s(v));
    const Names on{"k"};
    // 600'000 rows of 24 bytes.
    const SpillDir dir;
    // Its start sets the budget from the environment, so it goes first.
    default_runtime().wait_all();
    const BudgetGuard guard(MIB);
    std::int64_t rows = 0;
    const std::size_t peak = dftu_utils_test::peak_of(
        [&] { rows = ok(left.join(right, on, on)).num_rows(); });
    CHECK(rows == 600'000);
    CHECK(peak < 6 * MIB);
}

TEST_CASE("a lookup of many rows keeps the heap near the budget") {
    constexpr std::int64_t ROWS = 400'000;
    constexpr std::int64_t KEYS = 1'000;
    dstd::Vector<std::int64_t> lk;
    dstd::Vector<std::int64_t> rk;
    for (std::int64_t i = 0; i < ROWS; ++i) lk.push_back(i % KEYS);
    for (std::int64_t i = 0; i < KEYS; ++i) rk.push_back(i);
    const DataFrame left = frame({"k"}, i64s(lk));
    const DataFrame right = frame({"k", "a", "b", "c", "d"}, i64s(rk), i64s(rk),
                                  i64s(rk), i64s(rk), i64s(rk));
    const Names on{"k"};
    const SpillDir dir;
    default_runtime().wait_all();
    // The values of the right side take 12.8 MB.
    const BudgetGuard guard(MIB);
    std::int64_t rows = 0;
    const std::size_t peak = dftu_utils_test::peak_of([&] {
        rows = ok(left.join(right, on, on, JoinHow::Lookup)).num_rows();
    });
    CHECK(rows == ROWS);
    CAPTURE(peak);
    CHECK(peak < 6 * MIB);
}

TEST_CASE("the ops that make rows go past the budget to disk") {
    const DataFrame df = input(4'000, 300, 12);
    check_spills([&] { return df.explode("l"); });
    check_spills([&] { return df.unnest("l"); });
    check_spills([&] { return df.unnest("l", true); });
    const DataFrame wide = input(12'000, 12'000);
    check_spills([&] { return wide.unpivot(Names{"s"}, Names{"k", "v"}); });
    check_spills([&] { return wide.unpivot(Names{"s"}, Names{"l"}); });
    const DataFrame many = input(6'000, 400);
    check_spills([&] { return many.to_dummies("k"); });
    check_spills([&] { return many.to_dummies("s"); });
}

TEST_CASE("a list of structs past the budget leaves as columns") {
    constexpr std::int64_t ROWS = 3'000;
    dstd::Vector<std::int32_t> offsets{0};
    dstd::Vector<std::int64_t> a;
    dstd::Vector<dstd::String> b;
    dstd::Vector<std::int64_t> id;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        id.push_back(i);
        for (std::int64_t j = 0; j < i % 23; ++j) {
            a.push_back(i * j);
            b.push_back(dstd::fmt<"item {} of row {}">(j, i));
        }
        offsets.push_back(static_cast<std::int32_t>(a.size()));
    }
    dstd::Vector<Series> fields;
    fields.push_back(i64s(std::move(a)));
    fields.push_back(Series::strings(b));
    const DataFrame df = frame(
        {"id", "l"}, i64s(id),
        Series::list(offsets,
                     Series::structs(Names{"a", "b"}, std::move(fields))));
    check_spills([&] { return df.unnest("l"); });
    check_spills([&] { return df.explode("l"); });
}

TEST_CASE("one long list among short ones is cut out of its slice") {
    dstd::Vector<std::int32_t> offsets{0};
    dstd::Vector<std::int64_t> items;
    dstd::Vector<dstd::String> text;
    for (std::int64_t i = 0; i < 2'000; ++i) {
        const std::int64_t n = i == 777 ? 40'000 : 1;
        for (std::int64_t j = 0; j < n; ++j) items.push_back(i + j);
        offsets.push_back(static_cast<std::int32_t>(items.size()));
        text.push_back(dstd::fmt<"row {}">(i));
    }
    const DataFrame df = frame({"s", "l"}, Series::strings(text),
                               Series::list(offsets, i64s(std::move(items))));
    check_spills([&] { return df.explode("l"); });
}

TEST_CASE("an op whose result fits the budget writes nothing") {
    const DataFrame df = input(300, 50, 2);
    const Names on{"k"};
    check_stays([&] { return df.join(df, on, on); });
    check_stays([&] { return df.explode("l"); });
    check_stays([&] { return df.unnest("l"); });
    check_stays([&] { return df.unpivot(Names{"s"}, Names{"k", "v"}); });
    check_stays([&] { return df.to_dummies("k"); });
}

TEST_CASE("a plan with no budget of its own process stays in memory") {
    const DataFrame df = input(4'000, 300, 12);
    const auto each = [&](const LazyFrame& plan) {
        const DataFrame want = run(plan.collect());
        const BudgetGuard guard(BUDGET);
        const DiskRoom none(0);
        check_same(run(plan.memory_budget(memory::NO_SPILL_BUDGET).collect()),
                   want);
    };
    each(df.lazy().explode("l"));
    each(df.lazy().unnest("l"));
    each(df.lazy().unpivot({"s"}, {"k", "v"}));
    // The columns of a pivot are known once it runs.
    const DataFrame wide = input(4'000, 100).select(Names{"k", "v"}).value();
    const DataFrame first = input(100, 100);
    const auto named_late = [&] {
        return wide.lazy().join(
            first.lazy().pivot("k", "k", "v", "sum").select({"k"}), {"k"});
    };
    each(named_late().compare_agg(wide.lazy(), 1));
}

TEST_CASE("a grouping that ends a plan follows the budget of the process") {
    const DataFrame df = input(6'000, 6'000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "sum"),
                                      agg(Agg::Count, "", "n"),
                                      agg(Agg::Quantile, "v", "median", 0.5)};
    const DataFrame small = df.select(Names{"k", "v"}).value();
    check_spills([&] {
        return small.lazy().group_by(Names{"k"}, aggs).collect().get();
    });
}

TEST_CASE("the first call of a process reads its budget" * doctest::skip()) {
    fresh_process::announce();
    const dftu_utils_test::ScopedEnv budget("DFTRACER_UTILS_MEM_BUDGET",
                                            "512KiB");
    const SpillDir dir;
    const DataFrame df = input(4'000, 300, 40);
    const DiskRoom none(0);
    const auto full = df.explode("l");
    REQUIRE_FALSE(full.has_value());
    check_full(full.error(), dir);
}

TEST_CASE("the first join of a process reads its hard limit" *
          doctest::skip()) {
    fresh_process::announce();
    const dftu_utils_test::ScopedEnv limit("DFTRACER_UTILS_MEM_HARD_LIMIT",
                                           "48MiB");
    dstd::Vector<std::int64_t> k(2'000'000);
    std::iota(k.begin(), k.end(), std::int64_t{0});
    const DataFrame df = frame({"k"}, i64s(std::move(k)));
    const Names on{"k"};
    for (const JoinHow how : {JoinHow::Inner, JoinHow::Lookup}) {
        const auto refused = df.join(df, on, on, how);
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().is(dstd::Condition::OutOfMemory));
        const dstd::String text(refused.error().message());
        CAPTURE(text);
        CHECK(text.find("to index the right rows") != dstd::String::npos);
    }
}

TEST_CASE("a direct call before any runtime reads the memory settings") {
    CHECK(fresh_process::run("the first call of a process reads its budget")
              .ok());
    CHECK(fresh_process::run("the first join of a process reads its hard limit")
              .ok());
}

TEST_CASE("a group by of many keys past the budget is in first-seen order") {
    const DataFrame df = input(12'000, 12'000);
    const dstd::Vector<GroupAgg> aggs{
        agg(Agg::Count, "", "n"),
        agg(Agg::Sum, "v", "sum"),
        agg(Agg::First, "s", "first"),
        agg(Agg::Last, "k", "last"),
        agg(Agg::Quantile, "v", "median", 0.5),
        agg(Agg::ListSorted, "s", "list", 0.0, "v"),
    };
    check_spills([&] { return df.group_by(Names{"k"}, aggs); });
    check_spills([&] { return df.group_by(Names{"s"}, aggs); });
    check_spills([&] { return df.group_by(Names{"s", "k"}, aggs); });
}

TEST_CASE("a group by past the budget keeps a column with any name") {
    const DataFrame df = input(12'000, 12'000);
    const DataFrame named =
        ok(df.rename(Names{"first row", "first row_", "s", "l"}));
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "first row_", "first row_"),
                                      agg(Agg::First, "s", "s")};
    check_spills([&] { return named.group_by(Names{"first row"}, aggs); });
}

TEST_CASE("the values that few groups keep count for the budget") {
    const DataFrame df = input(60'000, 7);
    const dstd::Vector<GroupAgg> median{agg(Agg::Quantile, "v", "median", 0.5)};
    check_spills([&] { return df.group_by(Names{"k"}, median); });
    const dstd::Vector<GroupAgg> list{
        agg(Agg::ListSorted, "s", "list", 0.0, "v")};
    check_spills([&] { return df.group_by(Names{"k"}, list); });
}

TEST_CASE("a group by of expressions past the budget keeps its groups") {
    const DataFrame df = input(12'000, 12'000);
    const dstd::Vector<Expr> keys{col(0)};
    const dstd::Vector<AggExprSpec> aggs{
        {AggOp::Sum, col(1) * lit(2.0), "twice"}, {AggOp::Count, {}, "n"}};
    check_spills([&] { return df.group_by(keys, aggs); });
}

TEST_CASE("a group by of few groups in many rows writes nothing") {
    const DataFrame df = input(60'000, 10);
    const dstd::Vector<GroupAgg> aggs{
        agg(Agg::Count, "", "n"), agg(Agg::Sum, "v", "sum"),
        agg(Agg::SetUnion, "s", "names"), agg(Agg::Last, "v", "last")};
    const std::uint64_t runs = ops::group_columns_runs();
    check_stays([&] { return df.group_by(Names{"k"}, aggs); });
    check_stays([&] { return df.group_by(Names{"s", "k"}, aggs); });
    CHECK(ops::group_columns_runs() == runs);
}

TEST_CASE("sorted keys count for the budget as they are") {
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "sum")};
    const DataFrame pairs = sorted_input(100'000, 2);
    check_spills([&] { return pairs.group_by(Names{"k"}, aggs); }, MIB);
    // As many runs as a sample has rows.
    const DataFrame runs = sorted_input(8'192 * 20, 20);
    check_stays([&] { return runs.group_by(Names{"k"}, aggs); }, MIB);
}

TEST_CASE("a key that no window can cut counts for the budget") {
    const DataFrame df = input(12'000, 12'000);
    const Series head = df.columns[2].slice(0, 6'000);
    const Series tail = df.columns[2].slice(6'000, 6'000);
    const Series* const parts[] = {&head, &tail};
    const Series words = ok(concat_columns(parts));
    REQUIRE(words.encoding() == Encoding::View);
    // A dictionary of joined text.
    dstd::Vector<std::int32_t> codes(12'000);
    std::iota(codes.begin(), codes.end(), 0);
    auto* key = new dftu_series();
    key->type = words.type();
    key->encoding = Encoding::Dictionary;
    key->length = words.length();
    key->data = new_buffer(codes.size() * sizeof(std::int32_t));
    std::memcpy(writable(key->data), codes.data(), key->data.size());
    key->set_child(dstd::make_shared<dftu_series>(*words.handle()));
    const DataFrame kept =
        frame({"k", "v"}, Series{key}, df.columns[1].share());
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "sum")};
    check_spills([&] { return kept.group_by(Names{"k"}, aggs); });
}

namespace {

struct WideCell {
    std::int64_t total = 0;
    char rest[32'760] = {};
};
struct WideState : TotalUdaf<WideState, WideCell> {
    static constexpr const char* NAME = "eager_budget_wide_state";
};

}  // namespace

TEST_CASE("a large state of a UDAF counts for the budget") {
    const auto registered = make_udaf<WideState>();
    REQUIRE(registered.has_value());
    const DataFrame df = sorted_input(40, 1);
    GroupAgg wide = agg(Agg::Udaf, "k", "wide");
    wide.fn = WideState::NAME;
    const dstd::Vector<GroupAgg> aggs{wide};
    check_spills([&] { return df.group_by(Names{"k"}, aggs); });
}

TEST_CASE("a computed text that groups keep counts for the budget") {
    constexpr std::int64_t ROWS = 300;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<dstd::String> s;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        k.push_back(i);
        s.push_back(dstd::fmt<"{}{}">(i, dstd::String(2'000, 'x')));
    }
    const DataFrame df = frame({"k", "s"}, i64s(k), Series::strings(s));
    const dstd::Vector<Expr> twice{col(1), col(1)};
    const dstd::Vector<Expr> keys{col(0)};
    const dstd::Vector<AggExprSpec> aggs{
        {AggOp::First, expr_concat(twice), "twice"}};
    check_spills([&] { return df.group_by(keys, aggs); });
}

TEST_CASE("the values of an exact quantile count once") {
    const DataFrame df = input(27'000, 7);
    const dstd::Vector<GroupAgg> median{agg(Agg::Quantile, "v", "median", 0.5)};
    check_stays([&] { return df.group_by(Names{"k"}, median); });
}

TEST_CASE("a group by past the budget names the keys that have no name") {
    const DataFrame df = input(12'000, 12'000);
    const Series* const keys[] = {&df.columns[0], &df.columns[2]};
    const Series* const values[] = {&df.columns[1]};
    const Names one{"k"};
    for (const dstd::Span<const dstd::String> names :
         {dstd::Span<const dstd::String>{},
          dstd::Span<const dstd::String>(one)})
        check_spills([&] {
            return group_agg(keys, values, {AggSpec{AggOp::Sum, 0, "sum"}},
                             names);
        });
}

TEST_CASE("an op on a table with no row takes any budget") {
    const DataFrame df = input(0, 7);
    const auto each = [&] {
        check_stays([&] { return df.unpivot(Names{"s"}, Names{"k", "v"}); }, 1);
        check_stays([&] { return df.explode("l"); }, 1);
        check_stays([&] { return df.unnest("l"); }, 1);
        check_stays([&] { return df.to_dummies("k"); }, 1);
        check_stays([&] { return df.join(df, Names{"k"}, Names{"k"}); }, 1);
    };
    each();
}

TEST_CASE("an unpivot counts its values in their common type") {
    constexpr std::int64_t ROWS = 14'000;
    const dstd::Vector<std::int8_t> small(ROWS, 3);
    const dstd::Vector<std::int64_t> large(ROWS, 5);
    const auto bytes = [&] {
        return Series::flat(TypeId::Int8, small.data(), ROWS);
    };
    const DataFrame df =
        frame({"a", "b", "c", "d"}, bytes(), bytes(), bytes(), i64s(large));
    check_spills(
        [&] { return df.unpivot(Names{}, Names{"a", "b", "c", "d"}); });
}

TEST_CASE("an explode of empty lists counts the rows it makes") {
    constexpr std::int64_t ROWS = 200'000;
    const dstd::Vector<std::int32_t> offsets(ROWS + 1, 0);
    const DataFrame df = frame({"l"}, Series::list(offsets, i64s({})));
    check_spills([&] { return df.explode("l"); });
}

TEST_CASE("an explode of uneven lists cuts its pieces by the rows they make") {
    constexpr std::int64_t ROWS = 4'000;
    dstd::Vector<std::int32_t> offsets{0};
    // All items are in the last tenth of the rows.
    for (std::int64_t i = 0; i < ROWS; ++i)
        offsets.push_back(offsets.back() + (i < ROWS * 9 / 10 ? 0 : 5'000));
    const dstd::Vector<std::int8_t> items(
        static_cast<std::size_t>(offsets.back()), 1);
    const DataFrame df = frame(
        {"l"}, Series::list(offsets, Series::flat(TypeId::Int8, items.data(),
                                                  offsets.back())));
    const SpillDir dir;
    default_runtime().wait_all();
    const BudgetGuard guard(MIB);
    std::int64_t rows = 0;
    const std::size_t peak = dftu_utils_test::peak_of(
        [&] { rows = ok(df.explode("l")).num_rows(); });
    CHECK(rows == 2'003'600);
    CAPTURE(peak);
    CHECK(peak < 4 * MIB);
}

TEST_CASE("the dummies of many values stay whole columns") {
    constexpr std::int64_t ROWS = 2'000;
    const DataFrame df = input(ROWS, ROWS);
    const DataFrame want = ok(df.to_dummies("k"));
    const SpillDir dir;
    const BudgetGuard guard(BUDGET);
    {
        const DataFrame got = ok(df.to_dummies("k"));
        CHECK(spill_slot_bytes() > 0);
        REQUIRE(dstd::to_strings(got.names) == dstd::to_strings(want.names));
        bool are_same = true;
        for (std::size_t c = 0; c < got.columns.size(); ++c) {
            if (got.names[c].view().starts_with("k_"))
                are_same &=
                    got.columns[c].encoding() == Encoding::Flat &&
                    std::equal(got.columns[c].data<std::int8_t>(),
                               got.columns[c].data<std::int8_t>() + ROWS,
                               want.columns[c].data<std::int8_t>());
        }
        CHECK(are_same);
    }
    CHECK(spill_slot_bytes() == 0);
}

TEST_CASE("a join lets its hash table go before it joins the pieces") {
    constexpr std::int64_t ROWS = 400'000;
    dstd::Vector<std::int64_t> k;
    for (std::int64_t i = 0; i < ROWS; ++i) k.push_back(i * 1'000'003);
    const DataFrame left = frame({"k", "a"}, i64s(k), i64s(k));
    const DataFrame right = frame({"k", "b"}, i64s(k), i64s(k));
    const Names on{"k"};
    default_runtime().wait_all();
    // The result has 9.6 MB and stays in memory.
    const BudgetGuard guard(16 * MIB);
    const std::size_t peak = dftu_utils_test::peak_of(
        [&] { CHECK(ok(left.join(right, on, on)).num_rows() == ROWS); });
    CAPTURE(peak);
    CHECK(peak < 30'000'000);
}

TEST_CASE("a group by with more names than keys is refused") {
    const Names names{"k", "extra"};
    const dstd::Vector<Expr> keys{col(0)};
    const auto each = [&](const DataFrame& df) {
        const Series* const inputs[] = {&df.columns[0], &df.columns[1]};
        const auto key = dstd::Span<const Series* const>(inputs, 1);
        for (const Expr& value : {col(1), col(1) * lit(2.0)}) {
            const dstd::Vector<AggExprSpec> aggs{{AggOp::Sum, value, "sum"}};
            const auto got = group_agg_expr(keys, aggs, inputs, names);
            REQUIRE_FALSE(got.has_value());
            CHECK(got.error().condition() == dstd::Condition::InvalidArgument);
        }
        const auto got =
            group_agg(key, key, {AggSpec{AggOp::Sum, 0, "sum"}}, names);
        REQUIRE_FALSE(got.has_value());
        CHECK(got.error().condition() == dstd::Condition::InvalidArgument);
    };
    each(input(20, 5));
    const SpillDir dir;
    const BudgetGuard guard(BUDGET);
    each(input(12'000, 12'000));
}

namespace {

// `rows` rows: k has `keys` values, v is a number and s a text of `width`
// bytes.
DataFrame wide_input(std::int64_t rows, std::int64_t keys, std::size_t width) {
    dstd::Vector<std::int64_t> k;
    dstd::Vector<double> v;
    dstd::Vector<dstd::String> s;
    for (std::int64_t i = 0; i < rows; ++i) {
        k.push_back(i % keys);
        v.push_back(static_cast<double>(i));
        s.push_back(dstd::fmt<"{}{}">(i, dstd::String(width, 'x')));
    }
    return frame({"k", "v", "s"}, i64s(k), f64s(v), Series::strings(s));
}

}  // namespace

TEST_CASE("a sample of a wide table keeps to a share of the budget") {
    // 4 MB of text in the rows that a sample can take.
    const DataFrame df = wide_input(20'000, 10, 500);
    const dstd::Vector<Expr> keys{col(0)};
    const SpillDir dir;
    default_runtime().wait_all();
    const BudgetGuard guard(MIB);
    const DiskRoom none(0);
    for (const Expr& value :
         {col(1) * lit(2.0), expr_str_size(col(2), false)}) {
        const dstd::Vector<AggExprSpec> aggs{{AggOp::Sum, value, "sum"}};
        const std::size_t peak = dftu_utils_test::peak_of(
            [&] { CHECK(ok(df.group_by(keys, aggs)).num_rows() == 10); });
        CAPTURE(peak);
        CHECK(peak < 2 * MIB);
    }
}

TEST_CASE("a sample of a column in chunks does not join it") {
    // 8 MB of text with 64-bit offsets, of which each group keeps a row.
    const DataFrame df = wide_input(8'000, 8'000, 1'000);
    const Series wide = df.columns[2].cast(TypeId::LargeString);
    dstd::Vector<Series> parts;
    for (std::int64_t from = 0; from < 8'000; from += 500)
        parts.push_back(wide.slice(from, 500));
    const DataFrame chunked = frame({"k", "s"}, df.columns[0].share(),
                                    ok(chunked_column(std::move(parts))));
    REQUIRE(chunked.columns[1].encoding() == Encoding::Chunked);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::First, "s", "first")};
    const SpillDir dir;
    default_runtime().wait_all();
    const BudgetGuard guard(MIB);
    const std::size_t peak = dftu_utils_test::peak_of([&] {
        CHECK(ok(chunked.group_by(Names{"k"}, aggs)).num_rows() == 8'000);
    });
    CAPTURE(peak);
    CHECK(peak < 6 * MIB);
}

TEST_CASE("a group by of rows too wide to sample goes to disk") {
    const DataFrame df = wide_input(1'000, 3, 2'000);
    const dstd::Vector<Expr> keys{col(0)};
    const dstd::Vector<AggExprSpec> aggs{
        {AggOp::Sum, expr_str_size(col(2), false), "sum"}};
    const DataFrame want = ok(df.group_by(keys, aggs));
    const SpillDir dir;
    const BudgetGuard guard(MIB / 8);
    const std::uint64_t runs = ops::group_columns_runs();
    check_same(ok(df.group_by(keys, aggs)), want);
    CHECK(ops::group_columns_runs() == runs + 1);
}

TEST_CASE("a group by with no folder for its files gives rows or an error") {
    const DataFrame df = input(200'000, 200'000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "sum")};
    const DataFrame want = ok(df.group_by(Names{"k"}, aggs));
    const SpillDir dir;
    // A file stands where the folder should be.
    const dstd::Path taken = dir.dir.path() / "taken";
    ok(dstd::fs::write_file(taken, "x"));
    const dftu_utils_test::ScopedEnv none("DFTRACER_UTILS_SPILL_DIR",
                                          (taken / "spill").c_str());
    check_same(ok(df.group_by(Names{"k"}, aggs)), want);
    bool has_rows = false;
    bool has_error = false;
    for (std::size_t room = 2 * MIB; room <= 128 * MIB; room *= 2) {
        CAPTURE(room);
        const CapGuard guard(cap_with(room));
        const auto got = df.group_by(Names{"k"}, aggs);
        if (got) {
            check_same(*got, want);
            has_rows = true;
        } else {
            CHECK(!got.error().message().empty());
            has_error = true;
        }
    }
    CHECK(has_rows);
    if (memory::config().backend != memory::Backend::System) CHECK(has_error);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a sample that memory refuses sends the group by to disk") {
    const DataFrame df = input(12'000, 12'000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "sum")};
    const SpillDir dir;
    const BudgetGuard guard(BUDGET, std::size_t{512} * MIB);
    auto pool = memory::detail::current_pool().child(
        "small", memory::PoolKind::Scratch, memory::Limits{4096});
    REQUIRE(pool);
    const memory::detail::Scope scope{*pool};
    // Only the choice before the run may take the disk way.
    ops::group_by_probe().no_disk = true;
    const std::uint64_t runs = ops::group_columns_runs();
    (void)df.group_by(Names{"k"}, aggs);
    ops::group_by_probe().no_disk = false;
    CHECK(ops::group_columns_runs() == runs + 1);
}
#endif

TEST_CASE("a list whose items get shorter keeps a small group by in memory") {
    constexpr std::int64_t ROWS = 10'000;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<std::int64_t> v;
    dstd::Vector<dstd::String> s;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        k.push_back(i % 20);
        v.push_back(i);
        s.push_back(
            dstd::String(static_cast<std::size_t>(100 + (ROWS - i) / 10), 'x'));
    }
    const DataFrame df =
        frame({"k", "v", "s"}, i64s(k), i64s(v), Series::strings(s));
    const dstd::Vector<GroupAgg> aggs{agg(Agg::TopK, "s", "top", 1.0, "v")};
    check_stays([&] { return df.group_by(Names{"k"}, aggs); }, MIB);
}

TEST_CASE("an unpivot of uneven text cuts its pieces by their bytes") {
    constexpr std::int64_t ROWS = 20'000;
    dstd::Vector<std::int64_t> id;
    dstd::Vector<dstd::String> s;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        id.push_back(i);
        // The first rows hold nearly all the text.
        s.push_back(dstd::String(i < 200 ? 40'000 : 3, 'x'));
    }
    const Series flat = Series::strings(s);
    const Series head = flat.slice(0, ROWS / 2);
    const Series tail = flat.slice(ROWS / 2, ROWS / 2);
    const Series* const parts[] = {&head, &tail};
    // A piece of a column of views copies its text.
    const DataFrame df =
        frame({"id", "s"}, i64s(id), ok(concat_columns(parts)));
    REQUIRE(df.columns[1].encoding() == Encoding::View);
    const DataFrame want = ok(df.unpivot(Names{"id"}, Names{"s"}));
    const SpillDir dir;
    default_runtime().wait_all();
    const BudgetGuard guard(MIB);
    dstd::Optional<DataFrame> got;
    const std::size_t peak = dftu_utils_test::peak_of(
        [&] { got = ok(df.unpivot(Names{"id"}, Names{"s"})); });
    CAPTURE(peak);
    CHECK(peak < 2 * MIB);
    check_same(*got, want);
}

TEST_CASE("the dummies of a long column hold few bytes a row beside them") {
    constexpr std::int64_t ROWS = 1'000'000;
    dstd::Vector<std::int8_t> k;
    for (std::int64_t i = 0; i < ROWS; ++i)
        k.push_back(static_cast<std::int8_t>(i % 2));
    const DataFrame df =
        frame({"k"}, Series::flat(TypeId::Int8, k.data(), ROWS));
    default_runtime().wait_all();
    const std::size_t peak = dftu_utils_test::peak_of(
        [&] { CHECK(ok(df.to_dummies("k")).columns.size() == 2); });
    CAPTURE(peak);
    // The numbers of the rows take 8, and the result two.
    CHECK(peak < 14 * static_cast<std::size_t>(ROWS));
}

TEST_CASE("the dummies of long texts hold one copy of them") {
    const dstd::Vector<dstd::String> words{dstd::String(16'384, 'x'),
                                           dstd::String(16'384, 'y')};
    dstd::Vector<dstd::StringView> rows;
    for (std::size_t i = 0; i < 1'024; ++i) rows.push_back(words[i % 2]);
    const DataFrame df = frame({"s"}, Series::strings(rows));
    default_runtime().wait_all();
    const std::size_t peak = dftu_utils_test::peak_of(
        [&] { CHECK(ok(df.to_dummies("s")).columns.size() == 2); });
    CAPTURE(peak);
    CHECK(peak < 8 * MIB);
}

namespace {

GroupAgg wide_state(dstd::StringView column) {
    GroupAgg wide = agg(Agg::Udaf, column, "wide");
    wide.fn = WideState::NAME;
    return wide;
}

// A text of `width` bytes in each of `rows` rows, which it takes once.
Series same_text(std::int64_t rows, std::size_t width) {
    const dstd::Vector<dstd::String> word{dstd::String(width, 'x')};
    auto* out = new dftu_series();
    out->type = TypeId::String;
    out->encoding = Encoding::Dictionary;
    out->length = rows;
    out->data =
        new_buffer(static_cast<std::size_t>(rows) * sizeof(std::int32_t));
    std::memset(writable(out->data), 0, out->data.size());
    out->set_child(
        dstd::make_shared<dftu_series>(*Series::strings(word).handle()));
    return Series{out};
}

// Whether `op` goes the disk way under `budget`. With no room on the disk it
// ends at its first write.
template <class Op>
bool takes_disk(Op&& op, std::size_t budget) {
    const SpillDir dir;
    const BudgetGuard guard(budget);
    const DiskRoom none(0);
    const std::uint64_t runs = ops::group_columns_runs();
    (void)op();
    return ops::group_columns_runs() != runs;
}

std::atomic<std::int64_t> g_drawn{0};

struct Drawn {
    static constexpr const char* NAME = "eager_budget_drawn";
    static constexpr UdfFlag FLAGS = UdfFlag::Volatile;
    static dstd::Result<dstd::UniquePtr<Drawn>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<Drawn>();
    }
    dstd::Result<Column> exec(UdfBatch& batch) const {
        g_drawn += static_cast<std::int64_t>(batch.rows());
        return Column::from_int64(dstd::Vector<std::int64_t>(
            static_cast<std::size_t>(batch.rows()), 1));
    }
};

}  // namespace

TEST_CASE("a sample stops when its own state passes a share of the budget") {
    const auto registered = make_udaf<WideState>();
    REQUIRE(registered.has_value());
    // States of 32 KiB.
    const DataFrame df = sorted_input(8'192, 1);
    const dstd::Vector<GroupAgg> aggs{wide_state("k")};
    default_runtime().wait_all();
    const std::size_t peak = dftu_utils_test::peak_of([&] {
        CHECK(takes_disk([&] { return df.group_by(Names{"k"}, aggs); }, MIB));
    });
    CAPTURE(peak);
    // The disk way folds 1,024 rows at first, for any count of rows. The states
    // of all rows take 256 MiB.
    CHECK(peak < 128 * MIB);
}

TEST_CASE("a frame of one row counts for the budget") {
    const auto registered = make_udaf<WideState>();
    REQUIRE(registered.has_value());
    const dstd::Vector<GroupAgg> aggs{wide_state("k")};
    const auto grouped = [&](std::int64_t rows) {
        const DataFrame df = sorted_input(rows, 1);
        return takes_disk([&] { return df.group_by(Names{"k"}, aggs); }, 1'024);
    };
    CHECK(grouped(1));
    CHECK_FALSE(grouped(0));
}

TEST_CASE("a short sample of keys that never repeat counts them all") {
    constexpr std::int64_t ROWS = 200'000;
    // 256 rows of random keys show at most 33'024 groups. One common key makes
    // repeats and hides the others.
    for (const std::int64_t common : {ROWS, std::int64_t{30}}) {
        CAPTURE(common);
        dstd::Vector<std::int64_t> k;
        for (std::int64_t i = 0; i < ROWS; ++i)
            k.push_back(i % common == 0 ? 0 : i);
        const DataFrame df = frame({"k", "s"}, i64s(k), same_text(ROWS, 5'000));
        const dstd::Vector<Expr> keys{col(0)};
        const dstd::Vector<AggExprSpec> aggs{
            {AggOp::Sum, expr_str_size(col(1), false), "sum"}};
        CHECK(takes_disk([&] { return df.group_by(keys, aggs); }, 6 * MIB));
    }
}

TEST_CASE("a volatile function runs once for each row of a group by") {
    const auto drawn = make_udf<Drawn>();
    REQUIRE(drawn.has_value());
    constexpr std::int64_t ROWS = 12'000;
    const DataFrame df = input(ROWS, ROWS);
    const Series* const inputs[] = {&df.columns[0], &df.columns[1]};
    const dstd::Vector<Expr> roots{(*drawn)(col(1))};
    const dstd::Vector<Expr> keys{col(0)};
    const dstd::Vector<AggExprSpec> aggs{{AggOp::Sum, roots[0], "sum"}};
    const SpillDir dir;
    const BudgetGuard guard(BUDGET);
    g_drawn = 0;
    REQUIRE(df.group_by(keys, aggs).has_value());
    CHECK(g_drawn == ROWS);
    // The disk way.
    const Series* const none[] = {nullptr};
    const AggComputed computed{roots, inputs};
    g_drawn = 0;
    REQUIRE(ops::group_columns(dstd::Span<const Series* const>(inputs, 1), none,
                               {AggSpec{AggOp::Sum, 0, "sum"}}, Names{"k"},
                               &computed, BUDGET)
                .has_value());
    CHECK(g_drawn == ROWS);
}

TEST_CASE("a group by of a column that is not there is refused") {
    const DataFrame df = input(20, 5);
    const Series* const all[] = {&df.columns[0], nullptr, &df.columns[1]};
    const auto columns = dstd::Span<const Series* const>(all);
    const dstd::Vector<AggSpec> sum{AggSpec{AggOp::Sum, 0, "sum"}};
    const dstd::Vector<Expr> roots{col(0) * lit(2.0)};
    const AggComputed computed{roots, columns};
    const auto each = [&] {
        for (const auto& got :
             {group_agg(columns.first(2), columns.last(1), sum, {}),
              group_agg(columns.last(2), columns.last(1), sum, {}),
              group_agg(columns.first(1), columns.subspan(1, 1), sum, {}),
              group_agg_computed(columns.first(1), columns.subspan(1, 1), sum,
                                 {}, computed)}) {
            REQUIRE_FALSE(got.has_value());
            CHECK(got.error().condition() == dstd::Condition::InvalidArgument);
        }
    };
    each();
    const BudgetGuard guard(1);
    each();
}

TEST_CASE("a sample takes a column that is read two ways once") {
    const DataFrame df = wide_input(1'000, 5, 130);
    const dstd::Vector<Expr> keys{col(0)};
    const dstd::Vector<AggExprSpec> aggs{
        {AggOp::Sum, expr_str_size(col(2), false), "sum"},
        {AggOp::Max, col(2), "top"}};
    CHECK_FALSE(takes_disk([&] { return df.group_by(keys, aggs); }, MIB / 8));
}

TEST_CASE("a sample of the whole frame counts its groups") {
    const auto registered = make_udaf<WideState>();
    REQUIRE(registered.has_value());
    const DataFrame df = sorted_input(5, 5);
    const dstd::Vector<GroupAgg> aggs{wide_state("k")};
    CHECK_FALSE(
        takes_disk([&] { return df.group_by(Names{"k"}, aggs); }, MIB / 16));
}

TEST_CASE("a computed key of an input that is not there is refused") {
    const Series empty;
    const dstd::Vector<Expr> keys{col(0) + lit(1.0)};
    const dstd::Vector<AggExprSpec> aggs{agg_count("n")};
    for (const std::size_t cap : {std::size_t{0}, 512 * MIB})
        for (const Series* const none :
             {static_cast<const Series*>(nullptr), &empty}) {
            const BudgetGuard guard(BUDGET, cap);
            const auto got = group_agg_expr(
                keys, aggs, dstd::Span<const Series* const>(&none, 1),
                Names{"k"});
            REQUIRE_FALSE(got.has_value());
            CHECK(got.error().condition() == dstd::Condition::InvalidArgument);
        }
}

TEST_CASE("a column that is short or not there is refused") {
    const DataFrame df = input(12'000, 12'000);
    const Series part = df.columns[1].slice(0, 6'000);
    const Series empty;
    const Series* const all[] = {&df.columns[0], &part, &empty};
    const auto columns = dstd::Span<const Series* const>(all);
    const dstd::Vector<AggSpec> sum{AggSpec{AggOp::Sum, 0, "sum"}};
    const dstd::Vector<AggSpec> sums{AggSpec{AggOp::Sum, 0, "a"},
                                     AggSpec{AggOp::Sum, 1, "b"}};
    const Series* const no_value[] = {nullptr};
    const dstd::Vector<Expr> roots{col(0) + col(1)};
    const AggComputed computed{roots, columns.first(2)};
    const auto check = [&] {
        for (const auto& got :
             {group_agg_computed({}, no_value, sum, {}, computed),
              group_agg(columns.first(1), columns.subspan(1, 1), sum, {}),
              group_agg(columns.first(2), columns.first(1), sum, {}),
              group_agg(columns.first(0), columns.first(2), sums, {}),
              group_agg(columns.first(1), columns.last(1), sum, {}),
              group_agg(df.columns[0], columns.subspan(1, 1), sum, "k"),
              group_agg(df.columns[0], columns.last(1), sum, "k")}) {
            REQUIRE_FALSE(got.has_value());
            CHECK(got.error().condition() == dstd::Condition::InvalidArgument);
        }
    };
    check();
    const BudgetGuard guard(BUDGET);
    check();
}

TEST_CASE("a sample whose copy is refused sends the group by to disk") {
    // Chunks of two types, which no operation makes: a take of them gives
    // nothing, like one that memory refuses.
    constexpr std::int64_t ROWS = 12'000;
    dstd::Vector<std::int32_t> offsets(static_cast<std::size_t>(ROWS / 2) + 1);
    std::iota(offsets.begin(), offsets.end(), 0);
    const DataFrame df = sorted_input(ROWS, 1);
    const Series list = Series::list(offsets, df.columns[0].slice(0, ROWS / 2));
    dstd::Vector<dstd::SharedPtr<dftu_series>> chunks{
        dstd::make_shared<dftu_series>(*list.handle()),
        dstd::make_shared<dftu_series>(*list.cast(TypeId::LargeList).handle())};
    const DataFrame mixed = frame({"k", "l"}, df.columns[0].share(),
                                  Series{make_chunked(std::move(chunks))});
    const dstd::Vector<GroupAgg> aggs{agg(Agg::CountValid, "l", "n")};
    CHECK(takes_disk([&] { return mixed.group_by(Names{"k"}, aggs); }, BUDGET));
}

namespace {

std::atomic<int> g_updates{0};

struct SumCell {
    std::int64_t total = 0;
};
// Gives no memory for its sixth batch, which the sample folds after 256 rows.
struct RefusedOnce : TotalUdaf<RefusedOnce, SumCell> {
    static constexpr const char* NAME = "eager_budget_refused_once";
    dstd::Result<void> update(UdafStateSet<SumCell>& states,
                              const UdfBatch& batch) const {
        if (++g_updates == 6)
            return dstd::Error(dstd::Condition::OutOfMemory, "no memory");
        return TotalUdaf::update(states, batch);
    }
};

}  // namespace

TEST_CASE("a sample that ends in the middle of a fold is no answer") {
    const auto registered = make_udaf<RefusedOnce>();
    REQUIRE(registered.has_value());
    // The 512 groups that it holds then stand for 131,584.
    const DataFrame df = sorted_input(400'000, 1);
    GroupAgg sum = agg(Agg::Udaf, "k", "sum");
    sum.fn = RefusedOnce::NAME;
    const dstd::Vector<GroupAgg> aggs{sum};
    g_updates = 0;
    CHECK(takes_disk([&] { return df.group_by(Names{"k"}, aggs); }, 32 * MIB));
    CHECK(g_updates >= 6);
}
