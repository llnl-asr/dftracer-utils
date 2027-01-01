// SPDX-License-Identifier: MIT
// A group-by hears each refusal of the heap: it gives an OutOfMemory error,
// never a table with an empty column, and never ends the process.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/builders_types.h>
#include <dataframe/cap_guard.h>
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/group_by_runs.h>
#include <dataframe/op_inputs.h>
#include <dataframe/refuse_steps.h>
#include <dataframe/total_udaf.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg_spill.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/reshape.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <memory/fallible_full.h>
#include <memory/fresh_process.h>
#include <task_result.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <numeric>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::op_inputs;

namespace {

struct Total {
    std::int64_t total = 0;
};
struct RefusedTotal : test_types::TotalUdaf<RefusedTotal, Total> {
    static constexpr const char* NAME = "test_group_refused.total";
};

/// The columns that the aggregates read, by their place.
enum Value : std::int32_t {
    Int,
    Float,
    Text,
    By,
    Bool,
    Time,
    Duration,
    Huge,
    Count
};

/// Each aggregate that @ref agg_finalize writes in a way of its own.
dstd::Vector<AggSpec> every_spec() {
    dstd::Vector<AggSpec> out;
    const auto add = [&](AggOp op, Value value, double param = 0.0,
                         std::int32_t by = -1) {
        AggSpec spec{op, value, dstd::fmt<"c{}">(out.size()), param, by};
        if (op == AggOp::Udaf) spec.fn = RefusedTotal::NAME;
        out.push_back(std::move(spec));
    };
    for (const AggOp op :
         {AggOp::Sum, AggOp::Min, AggOp::Max, AggOp::Mean, AggOp::Var,
          AggOp::Skew, AggOp::KurtUnbiased, AggOp::SumSq, AggOp::First,
          AggOp::CountValid, AggOp::Prod, AggOp::ArgMaxPos})
        for (const Value v : {Int, Float}) add(op, v);
    for (const AggOp op : {AggOp::First, AggOp::Min, AggOp::Max})
        for (const Value v : {Time, Duration}) add(op, v);
    for (const Value v : {Time, Duration}) add(AggOp::Mean, v);
    for (const AggOp op : {AggOp::Count, AggOp::BitOr, AggOp::Udaf})
        add(op, Int);
    for (const Value v : {Int, Bool}) add(AggOp::BitwiseXor, v);
    add(AggOp::Last, Text);
    for (const AggOp op : {AggOp::Pct, AggOp::Hist, AggOp::Quantile})
        add(op, Float, 0.5);
    for (const double typed : {0.0, 1.0})
        for (const Value v : {Int, Float, Text, Bool})
            add(AggOp::SetUnion, v, typed);
    add(AggOp::SetUnion, Time, 1.0);
    for (const AggOp op : {AggOp::Distinct, AggOp::Sample, AggOp::ApproxTopK})
        add(op, Text, 64.0);
    for (const AggOp op :
         {AggOp::ListSorted, AggOp::TopK, AggOp::BottomK, AggOp::ArgMin})
        add(op, Text, 8.0, By);
    for (const AggOp op : {AggOp::Corr, AggOp::CovarPop, AggOp::RegrR2})
        add(op, Float, 0.0, By);
    for (const AggOp op :
         {AggOp::Busy, AggOp::Concurrency, AggOp::Utilization, AggOp::Active})
        add(op, Int, 1.0, By);
    return out;
}

dstd::Vector<AggDynSpec> every_dyn() {
    dstd::Vector<AggDynSpec> out;
    for (const AggOp op : {AggOp::Count, AggOp::Sum, AggOp::Mean, AggOp::Skew})
        out.push_back({op, 0.0, dstd::fmt<"{}.">(static_cast<int>(op))});
    out.push_back({AggOp::Pct, 0.5, "pct."});
    return out;
}

const dstd::Vector<dstd::String> KEY_NAMES = {"k", "k2"};

/// A selection of the rows of few integers, the last one first.
Series picked_ints(std::int64_t rows) {
    dstd::Vector<std::int64_t> order(static_cast<std::size_t>(rows));
    std::iota(order.rbegin(), order.rend(), std::int64_t{0});
    return select_rows(few_ints(rows), order);
}

/// The values of `rows` rows and the states over them.
class Folded {
   public:
    explicit Folded(std::int64_t rows) {
        columns_.resize(Count);
        columns_[Int] = ints(rows);
        columns_[Float] = floats_with_nulls(rows);
        columns_[Text] = texts(rows);
        columns_[By] = few_ints(rows);
        columns_[Bool] = bools(rows);
        columns_[Time] = times(rows);
        dstd::Vector<std::int64_t> spans(static_cast<std::size_t>(rows), 7);
        columns_[Duration] = test_types::make_duration(spans);
        // Two of them pass the largest double.
        columns_[Huge] = test_types::f64s(
            dstd::Vector<double>(static_cast<std::size_t>(rows), 1e308));
        for (const Series& c : columns_) values_.push_back(&c);
    }

    dstd::Result<AggStatePtr> state(dstd::Span<const Series* const> keys,
                                    dstd::Vector<AggSpec> specs,
                                    dstd::Vector<AggDynSpec> dyn = {}) const {
        const bool has_dyn = !dyn.empty();
        AggStatePtr out = agg_new(std::move(specs), std::move(dyn));
        auto folded = agg_accumulate(*out, keys, values_, inputs(has_dyn));
        if (!folded) return folded.error();
        return out;
    }

    /// Folds the rows once more into `state`, with its float sums in range.
    /// The values of column Int are those of `number`, when there is one.
    dstd::Result<void> add(AggState& state,
                           dstd::Span<const Series* const> keys,
                           const Series* number, bool has_dyn) const {
        dstd::Vector<const Series*> values = values_;
        if (number != nullptr) values[Int] = number;
        return agg_accumulate_exact(state, keys, values, inputs(has_dyn),
                                    columns_[Int].length());
    }

    /// Two partials of `specs` meet, and their groups are sorted, stored and
    /// read back.
    dstd::Result<DataFrame> stored(dstd::Span<const Series* const> keys,
                                   dstd::Vector<AggSpec> specs,
                                   dstd::Vector<AggDynSpec> dyn = {}) const {
        DFTRACER_UTILS_TRY(AggStatePtr all, state(keys, specs, dyn));
        DFTRACER_UTILS_TRY(const AggStatePtr more,
                           state(keys, std::move(specs), std::move(dyn)));
        DFTRACER_UTILS_TRY_VOID(agg_merge(*all, *more));
        DFTRACER_UTILS_TRY_VOID(agg_sort_groups(*all));
        dstd::Vector<std::int64_t> ids(
            static_cast<std::size_t>(agg_group_count(*all)));
        std::iota(ids.begin(), ids.end(), std::int64_t{0});
        DFTRACER_UTILS_TRY(const AggStatePtr some,
                           agg_extract_groups(*all, ids));
        DFTRACER_UTILS_TRY(const dstd::String blob, agg_serialize(*some, true));
        DFTRACER_UTILS_TRY(const AggStatePtr back, agg_deserialize(blob, true));
        return agg_finalize(*back, KEY_NAMES);
    }

   private:
    dstd::Vector<AggDynInput> inputs(bool has_dyn) const {
        if (!has_dyn) return {};
        return {{"i", &columns_[Int]}, {"f", &columns_[Float]}};
    }

    Udaf total_ = dftu_utils_test::ok(make_udaf<RefusedTotal>());
    dstd::Vector<Series> columns_;
    dstd::Vector<const Series*> values_;
};

/// The bytes that blocks of `step()` take with no request that could be refused
/// before them, at the worst moment. Small blocks share such a request.
template <class Step>
std::size_t not_asked(Step step) {
    constexpr std::size_t MOST_SHARED = std::size_t{64} << 10;
    static std::atomic<std::int64_t> room{0}, least{0};
    room = 0;
    least = 0;
    memory::detail::set_request_probe(
        [](std::size_t bytes, bool is_fallible) noexcept {
            const auto size = static_cast<std::int64_t>(bytes);
            if (!is_fallible)
                least = std::min(least.load(), room -= size);
            else if (bytes <= MOST_SHARED)
                room += size;
            return true;
        });
    step();
    memory::detail::set_request_probe(nullptr);
    return static_cast<std::size_t>(-least.load());
}

/// A state that is stored and read back.
struct StoredCase {
    dstd::StringView name;
    dstd::Vector<AggSpec> specs;
    dstd::Vector<AggDynSpec> dyn = {};
    bool has_text_key = false;
    /// The sums pass the largest int64.
    bool is_wrapped = false;
};

dstd::Vector<StoredCase> stored_cases() {
    AggSpec udaf{AggOp::Udaf, Int, "udaf"};
    udaf.fn = RefusedTotal::NAME;
    return {
        {"light form", {{AggOp::Sum, Int, "s"}, {AggOp::Min, Float, "m"}}},
        {"light form, wrapped", {{AggOp::Sum, Int, "s"}}, {}, false, true},
        {"field stats", {{AggOp::Skew, Float, "s"}}},
        {"text key", {{AggOp::Count, -1, "n"}}, {}, true},
        {"first, last", {{AggOp::First, Text, "f"}, {AggOp::Last, Int, "l"}}},
        {"sketches",
         {{AggOp::Pct, Float, "p", 0.5},
          {AggOp::SketchQuantile, Text, "q", 0.5}}},
        {"arg", {{AggOp::ArgMin, Text, "a", 0.0, By}}},
        {"arg position", {{AggOp::ArgMaxPos, Int, "a"}}},
        {"sets",
         {{AggOp::SetUnion, Text, "t"}, {AggOp::SetUnion, Int, "i", 1.0}}},
        {"occupancy", {{AggOp::Busy, Int, "b", 1.0, By}}},
        {"dyn light", {}, {{AggOp::Sum, 0.0, "s."}, {AggOp::Count, 0.0, "n."}}},
        {"dyn", {}, {{AggOp::Skew, 0.0, "s."}}},
        {"dyn sketch", {}, {{AggOp::Pct, 0.5, "p."}}},
        {"udaf", {udaf}},
        {"bits",
         {{AggOp::BitOr, Int, "o"},
          {AggOp::BitwiseXor, Int, "x"},
          {AggOp::Prod, Int, "p"}}},
        {"values", {{AggOp::Quantile, Float, "q", 0.5}}},
        {"hashes", {{AggOp::Distinct, Text, "d", 64.0}}},
        {"list", {{AggOp::ListSorted, Text, "l", 8.0, By}}},
        {"top", {{AggOp::ApproxTopK, Text, "t", 64.0}}},
        {"pairs", {{AggOp::Corr, Float, "c", 0.0, By}}},
    };
}

/// The state of `c`, which has a group for each row.
AggStatePtr state_of(const Folded& folded, const StoredCase& c,
                     std::int64_t rows) {
    const Series key = c.has_text_key ? long_texts(rows) : ints(rows);
    const Series* const keys[] = {&key};
    if (!c.is_wrapped)
        return dftu_utils_test::ok(folded.state(keys, c.specs, c.dyn));
    const Series big = test_types::i64s(
        dstd::Vector<std::int64_t>(static_cast<std::size_t>(rows),
                                   std::numeric_limits<std::int64_t>::max()));
    AggStatePtr out = agg_new(c.specs);
    for (int i = 0; i < 3; ++i)
        dftu_utils_test::ok(folded.add(*out, keys, &big, false));
    return out;
}

dstd::String table_text(const AggState& state) {
    dstd::String out;
    append_rows(out, dftu_utils_test::ok(agg_finalize(state, KEY_NAMES)));
    return out;
}

}  // namespace

TEST_CASE("a refused read of a stored state gives its error") {
    constexpr std::int64_t ROWS = 60;
    const Folded folded(ROWS);
    for (const StoredCase& c : stored_cases()) {
        CAPTURE(c.name);
        const AggStatePtr state = state_of(folded, c, ROWS);
        const dstd::String want = table_text(*state);
        for (const bool compact : {false, true}) {
            CAPTURE(compact);
            const dstd::String blob =
                dftu_utils_test::ok(agg_serialize(*state, compact));
            int nth = 0;
            for (;; ++nth) {
                CAPTURE(nth);
                dstd::Result<AggStatePtr> back = AggStatePtr();
                bool was_refused = false;
                {
                    const RefuseNth hook(nth);
                    back = agg_deserialize(blob, compact);
                    was_refused = hook.was_refused();
                }
                REQUIRE(back.has_value() != was_refused);
                if (!was_refused) {
                    CHECK(table_text(**back) == want);
                    break;
                }
                CHECK(back.error().is(dstd::Condition::OutOfMemory));
            }
            CHECK(nth > 0);
        }
    }
}

TEST_CASE("a stored state asks for each block before it is written or read") {
    constexpr std::int64_t ROWS = 9'000;
    // The blocks that do not grow with the groups.
    constexpr std::size_t FIXED = std::size_t{16} << 10;
    const Folded folded(ROWS);
    for (const StoredCase& c : stored_cases()) {
        CAPTURE(c.name);
        const AggStatePtr state = state_of(folded, c, ROWS);
        const dstd::String blob = dftu_utils_test::ok(agg_serialize(*state));
        CHECK(not_asked([&] { dftu_utils_test::ok(agg_deserialize(blob)); }) <
              FIXED);
    }
}

namespace {

/// A state whose key or field turns into JSON text with the next batch.
struct TurnCase {
    dstd::StringView name;
    Series key;
    Series next;
    bool is_field = false;
};

dstd::Vector<TurnCase> turn_cases(std::int64_t rows) {
    const dstd::Vector<dstd::String> json = {"[1]"};
    const Series one = Series::strings(json).as_json();
    dstd::Vector<TurnCase> out;
    out.push_back({"int key", ints(rows), one.share()});
    out.push_back({"text key", long_texts(rows), one.share()});
    out.push_back({"float key, NaN",
                   test_types::f64s(each_row<double>(
                       rows,
                       [](auto i) {
                           return i % 2 != 0
                                      ? std::numeric_limits<double>::quiet_NaN()
                                      : static_cast<double>(i);
                       })),
                   one.share()});
    out.push_back({"int key past 2^53",
                   test_types::i64s(each_row<std::int64_t>(
                       rows,
                       [](std::int64_t i) {
                           return (std::int64_t{1} << 54) + 4 * i + 1;
                       })),
                   test_types::f64s({0.5})});
    out.push_back({"int field", ints(rows), one.share(), true});
    return out;
}

/// A state of each row of `c`, before the batch that turns it.
AggStatePtr before_turn(const Folded& folded, const TurnCase& c) {
    const Series* const keys[] = {&c.key};
    return dftu_utils_test::ok(folded.state(
        keys, {{c.is_field ? AggOp::First : AggOp::Sum, Int, "v"}}));
}

dstd::Result<void> turn(AggState& state, const TurnCase& c) {
    const Series number = test_types::i64s({1});
    const Series* const keys[] = {c.is_field ? &number : &c.next};
    const Series* const values[] = {c.is_field ? &c.next : &number};
    return agg_accumulate(state, keys, values);
}

}  // namespace

TEST_CASE("a key or a field that turns into JSON text asks for its lists") {
    constexpr std::int64_t ROWS = 20'000;
    constexpr std::size_t ONE_LIST = ROWS * sizeof(std::int64_t);
    const Folded folded(ROWS);
    for (const TurnCase& c : turn_cases(ROWS)) {
        CAPTURE(c.name);
        const AggStatePtr state = before_turn(folded, c);
        memory::detail::PlainBlocks blocks;
        dftu_utils_test::ok(turn(*state, c));
        blocks.stop();
        for (const memory::detail::PlainSite& s : blocks.sites())
            if (s.largest >= ONE_LIST) FAIL_CHECK(memory::detail::describe(s));
    }
}

TEST_CASE("a refused turn of a key or a field into JSON text gives its error") {
    constexpr std::int64_t ROWS = 60;
    const Folded folded(ROWS);
    for (const TurnCase& c : turn_cases(ROWS)) {
        CAPTURE(c.name);
        dstd::String want;
        {
            const AggStatePtr state = before_turn(folded, c);
            dftu_utils_test::ok(turn(*state, c));
            want = table_text(*state);
        }
        int refused = 0;
        for (int nth = 0;; ++nth) {
            CAPTURE(nth);
            const AggStatePtr state = before_turn(folded, c);
            dstd::Result<void> turned;
            bool was_refused = false;
            {
                const RefuseNth hook(nth);
                turned = turn(*state, c);
                was_refused = hook.was_refused();
            }
            // A text keeps its block when a smaller one is refused.
            if (turned)
                CHECK(table_text(*state) == want);
            else
                CHECK(turned.error().is(dstd::Condition::OutOfMemory));
            refused += !turned;
            if (!was_refused) break;
        }
        CHECK(refused > 0);
    }
}

TEST_CASE("the kept texts of a state ask for their blocks in a new form") {
    constexpr std::int64_t ROWS = 9'000;
    constexpr std::size_t FIXED = std::size_t{16} << 10;
    const dstd::Vector<dstd::String> json = {"[1]"};
    const dstd::Vector<std::int64_t> ones(ROWS, 1);
    const Series number = ints(ROWS), text = long_texts(ROWS);
    const Series one_group = test_types::i64s(ones),
                 one = test_types::i64s({1});
    const struct {
        dstd::StringView name;
        const Series* key;
        const Series* value;
        Series next;
    } cases[] = {
        {"floats", &number, &number, test_types::f64s({0.5})},
        {"floats, one group", &one_group, &number, test_types::f64s({0.5})},
        {"JSON", &number, &text, Series::strings(json).as_json()},
        {"JSON, one group", &one_group, &text, Series::strings(json).as_json()},
    };
    for (const auto& c : cases)
        for (const AggSpec& spec :
             {AggSpec{AggOp::SetUnion, 0, "set"},
              AggSpec{AggOp::Distinct, 0, "distinct", 64.0},
              AggSpec{AggOp::ApproxTopK, 0, "top", 64.0},
              AggSpec{AggOp::ListSorted, 0, "list", 8.0, 1},
              AggSpec{AggOp::ArgMin, 0, "arg", 0.0, 1}}) {
            CAPTURE(c.name);
            CAPTURE(static_cast<int>(spec.op));
            // A full sketch cannot turn.
            if (spec.op == AggOp::Distinct && c.key == &one_group) continue;
            const auto before = [&] {
                AggStatePtr state = agg_new({spec});
                const Series* const keys[] = {c.key};
                const Series* const values[] = {c.value, &number};
                dftu_utils_test::ok(agg_accumulate(*state, keys, values));
                return state;
            };
            const auto turn = [&](AggState& state) {
                const Series* const keys[] = {&one};
                const Series* const values[] = {&c.next, &one};
                return agg_accumulate(state, keys, values);
            };
            AggStatePtr state = before();
            CHECK(not_asked([&] { dftu_utils_test::ok(turn(*state)); }) <
                  FIXED);
            const dstd::String want = table_text(*state);
            state = before();
            const RefuseNth hook(0);
            const dstd::Result<void> turned = turn(*state);
            REQUIRE(!turned);
            CHECK(turned.error().is(dstd::Condition::OutOfMemory));
            CHECK(!want.empty());
        }
}

TEST_CASE("a refused request of the finish of a state gives its error") {
    constexpr std::int64_t ROWS = 200;
    const Folded folded(ROWS);
    int refused = 0;
    SUBCASE("each aggregate") {
        const Series key = few_ints(ROWS);
        const Series* const keys[] = {&key};
        for (const AggSpec& spec : every_spec()) {
            CAPTURE(static_cast<int>(spec.op));
            CAPTURE(spec.value_col);
            const auto state = dftu_utils_test::ok(folded.state(keys, {spec}));
            refused += refuse_steps([&]() -> dstd::Result<DataFrame> {
                return agg_finalize(*state, KEY_NAMES);
            });
        }
    }
    SUBCASE("each dyn aggregate") {
        const Series key = few_ints(ROWS);
        const Series* const keys[] = {&key};
        for (const AggDynSpec& dyn : every_dyn()) {
            CAPTURE(static_cast<int>(dyn.op));
            const auto state =
                dftu_utils_test::ok(folded.state(keys, {}, {dyn}));
            refused += refuse_steps([&]() -> dstd::Result<DataFrame> {
                return agg_finalize(*state, KEY_NAMES);
            });
        }
    }
    SUBCASE("time ranges that run through buckets with no row") {
        constexpr std::int64_t WIDTH = 10;
        constexpr std::int64_t END = WIDTH * ROWS * 10;
        dstd::Vector<std::int64_t> starts, lengths;
        for (std::int64_t i = 0; i < ROWS; ++i) {
            starts.push_back(i * WIDTH);
            lengths.push_back(END - i * WIDTH);
        }
        const Series start = Series::flat_i64(starts.data(), ROWS);
        const Series length = Series::flat_i64(lengths.data(), ROWS);
        const Series* const keys[] = {&start};
        const Series* const values[] = {&start, &length};
        const dstd::Vector<AggSpec> specs{
            AggSpec{AggOp::Busy, 0, "busy", 0.0, 1}};
        const auto state =
            dftu_utils_test::ok(group_agg_state(keys, values, specs));
        refused += refuse_steps([&]() -> dstd::Result<DataFrame> {
            DFTRACER_UTILS_TRY(const AggStatePtr clipped,
                               agg_clip_occupancy(*state, 0, END, WIDTH));
            return agg_finalize(
                *clipped, dstd::Span<const dstd::String>(KEY_NAMES).first(1));
        });
    }
    SUBCASE("keys of each layout") {
        for (const Kind& kind : KINDS) {
            CAPTURE(kind.name);
            const Series key = kind.make(ROWS);
            const Series second = few_ints(ROWS);
            const Series* const keys[] = {&key, &second};
            auto state = folded.state(keys, {{AggOp::Count, -1, "n"}});
            if (!state) continue;  // no group takes such a key
            refused += refuse_steps([&]() -> dstd::Result<DataFrame> {
                return agg_finalize(**state, KEY_NAMES);
            });
        }
    }
    CHECK(refused > 10);
}

TEST_CASE("a refused request on the way to the groups gives its error") {
    constexpr std::int64_t ROWS = 400;
    const Folded folded(ROWS);
    int refused = 0;
    SUBCASE("each aggregate of many groups") {
        const Series key = ints(ROWS);
        const Series* const keys[] = {&key};
        for (const AggSpec& spec : every_spec()) {
            CAPTURE(static_cast<int>(spec.op));
            CAPTURE(spec.value_col);
            refused +=
                refuse_steps([&] { return folded.stored(keys, {spec}); });
        }
    }
    SUBCASE("each dyn aggregate") {
        const Series key = ints(ROWS);
        const Series* const keys[] = {&key};
        for (const AggDynSpec& dyn : every_dyn()) {
            CAPTURE(static_cast<int>(dyn.op));
            refused +=
                refuse_steps([&] { return folded.stored(keys, {}, {dyn}); });
        }
    }
    SUBCASE("keys of each layout") {
        for (const Kind& kind : KINDS) {
            CAPTURE(kind.name);
            const Series key = kind.make(ROWS);
            const Series second = few_ints(ROWS);
            const Series* const keys[] = {&key, &second};
            const dstd::Vector<AggSpec> count = {{AggOp::Count, -1, "n"}};
            if (!folded.state(keys, count)) continue;
            refused += refuse_steps([&] { return folded.stored(keys, count); });
        }
    }
    SUBCASE("a coarser key") {
        const Series key = few_ints(ROWS), second = ints(ROWS);
        const Series* const keys[] = {&second, &key};
        const std::int32_t keep[] = {1};
        for (const AggSpec& spec : every_spec()) {
            CAPTURE(static_cast<int>(spec.op));
            CAPTURE(spec.value_col);
            const auto fine = dftu_utils_test::ok(folded.state(keys, {spec}));
            refused += refuse_steps([&]() -> dstd::Result<DataFrame> {
                DFTRACER_UTILS_TRY(const AggStatePtr coarse,
                                   agg_regroup(*fine, keep));
                return agg_finalize(
                    *coarse,
                    dstd::Span<const dstd::String>(KEY_NAMES).first(1));
            });
        }
    }
    CHECK(refused > 10);
}

TEST_CASE("a refused merge beside groups on disk gives its error") {
    constexpr std::int64_t ROWS = 40;
    const Folded folded(ROWS);
    const Series key = ints(ROWS);
    const Series* const keys[] = {&key};
    int refused = 0;
    for (const AggSpec& spec :
         {AggSpec{AggOp::Sum, Int, "sum"},
          AggSpec{AggOp::SetUnion, Text, "texts", 1.0},
          AggSpec{AggOp::ListSorted, Text, "list", 8.0, By}}) {
        CAPTURE(static_cast<int>(spec.op));
        refused += refuse_steps([&]() -> dstd::Result<DataFrame> {
            DFTRACER_UTILS_TRY(AggStatePtr live, folded.state(keys, {spec}));
            DFTRACER_UTILS_TRY(const AggStatePtr more,
                               folded.state(keys, {spec}));
            AggSpiller spiller(1);
            DFTRACER_UTILS_TRY(const bool spilled, spiller.maybe_spill(live));
            REQUIRE(spilled);
            DFTRACER_UTILS_TRY_VOID(agg_merge(*live, *more));
            return spiller.drain(*live, KEY_NAMES);
        });
    }
    CHECK(refused > 10);
}

TEST_CASE("group states with no fallible room" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::int64_t ROWS = 400;
    const Folded folded(ROWS);
    const Series key = ints(ROWS);
    const Series* const keys[] = {&key};
    const std::int32_t keep[] = {0};
    const FallibleRefused scarce(std::size_t{64} << 20);
    REQUIRE(FallibleRefused::holds());
    for (const AggSpec& spec : every_spec()) {
        CAPTURE(static_cast<int>(spec.op));
        // A stored user-defined state reserves its room, which can be refused.
        if (spec.op != AggOp::Udaf)
            CHECK(dftu_utils_test::ok(folded.stored(keys, {spec})).num_rows() ==
                  ROWS);
        const auto fine = dftu_utils_test::ok(folded.state(keys, {spec}));
        const AggStatePtr coarse =
            dftu_utils_test::ok(agg_regroup(*fine, keep));
        CHECK(agg_group_count(*coarse) == ROWS);
    }
    for (const AggDynSpec& dyn : every_dyn()) {
        CAPTURE(static_cast<int>(dyn.op));
        CHECK(dftu_utils_test::ok(folded.stored(keys, {}, {dyn})).num_rows() ==
              ROWS);
    }
}

TEST_CASE("the work on a group state can use the fatal room") {
    const auto child =
        fresh_process::run("group states with no fallible room", 60'000);
    CHECK_MESSAGE(child.ok(), child.output);
}

TEST_CASE("a refused request of a group-by of a table gives its error") {
    const auto aggs = [] {
        dstd::Vector<GroupAgg> out;
        for (const Agg op : {Agg::Sum, Agg::Mean, Agg::Max, Agg::Count,
                             Agg::Distinct, Agg::Quantile, Agg::SetUnion}) {
            GroupAgg a;
            a.op = op;
            a.column = "few";
            a.out = dstd::fmt<"a{}">(out.size());
            out.push_back(std::move(a));
        }
        return out;
    }();
    int refused = 0;
    for (const std::int64_t rows : {600, 200'000}) {
        CAPTURE(rows);
        const DataFrame table = table_of(few_texts(rows));
        for (const dstd::Vector<dstd::String>& keys :
             {dstd::Vector<dstd::String>{}, dstd::Vector<dstd::String>{"k"},
              dstd::Vector<dstd::String>{"x", "few"}}) {
            CAPTURE(keys.size());
            // 10'000 groups ask for a block about 2'800 times.
            const int step = rows == 600 ? 1 : keys.size() == 1 ? 31 : 7;
            for (const GroupAgg& agg : aggs) {
                CAPTURE(static_cast<int>(agg.op));
                const auto run = [&] {
                    return table.group_by(keys, {&agg, 1});
                };
                refused += refuse_steps(run, RefuseNth::Which::One, {}, step);
            }
        }
        const auto distinct = [&]() -> dstd::Result<DataFrame> {
            DFTRACER_UTILS_TRY(auto got,
                               group_distinct_counts({&table.columns[1], 1},
                                                     table.columns[5]));
            REQUIRE(got.has_value());
            DataFrame out;
            out.names =
                dstd::make_shared_strings(dstd::Vector<dstd::String>{"k", "n"});
            out.columns.push_back(std::move(got->keys.front()));
            out.columns.push_back(std::move(got->count));
            return out;
        };
        refused += refuse_steps(distinct);
    }
    CHECK(refused > 100);
}

namespace {

constexpr std::int64_t CHAIN_ROWS = 24;

/// Three batches of one key column and how their groups are kept. With no key
/// column the rows are one group.
struct Batches {
    dstd::StringView name;
    std::array<const Series*, 3> keys;
    dstd::Vector<AggSpec> specs = {{AggOp::Sum, Int, "sum"}};
    dstd::Vector<AggDynSpec> dyn = {};
    bool keeps_first_rows = false;
    /// The values of column Int in each batch, when they are not integers.
    std::array<const Series*, 3> numbers = {};
};

/// Folds, merges, sorts, cuts, stores and finishes the groups of one case, each
/// step on the states that the steps before it left. A step that is refused is
/// called again: then a state is whole and gives the rows of a run with room,
/// or it is failed and each step that reads it gives the error.
class Chain {
   public:
    Chain(const Folded& folded, const Batches& batches)
        : folded_(folded),
          batches_(batches),
          second_(few_ints(CHAIN_ROWS)),
          key_count_(batches.keys[0] == nullptr ? 0 : 2) {}

   private:
    struct State {
        AggStatePtr groups;
        bool is_failed = false;
        /// A failed partial did not join it, so it has fewer rows.
        bool is_short = false;
    };

    /// Calls `step`, and again when it was refused.
    template <class Step>
    auto twice(bool is_failed, Step step) {
        auto done = step();
        if (!done.has_value()) {
            CHECK(done.error().is(dstd::Condition::OutOfMemory));
            done = step();
        }
        if (!done.has_value())
            CHECK(done.error().is(dstd::Condition::OutOfMemory));
        if (is_failed) CHECK_FALSE(done.has_value());
        return done;
    }

   public:
    /// The rows of each table, in the order of the steps, and no text for the
    /// table of a failed state.
    dstd::Vector<dstd::String> run() {
        tables_.clear();
        State all = made(), other = made(), first = made();
        fold(all, 0);
        fold(all, 1);
        table(all);
        fold(other, 1);
        fold(other, 2);
        table(other);
        fold(first, 0);
        merge(first, other);
        table(first);
        sort(first);
        table(first);
        store(first);
        cut(first);
        merge(all, first);
        table(all);
        meet();
        return std::exchange(tables_, {});
    }

    /// Groups on disk meet later ones.
    dstd::Vector<dstd::String> spill() {
        tables_.clear();
        State live = made(), more = made();
        fold(live, 0);
        fold(more, 1);
        AggSpiller spiller(1);
        const auto spilled = twice(
            live.is_failed, [&] { return spiller.maybe_spill(live.groups); });
        live.is_failed = !spilled.has_value();
        if (!live.is_failed) CHECK(*spilled);
        fold(live, 1);
        merge(live, more);
        // A drain reads its runs one time.
        add(spiller.drain(*live.groups, names()), live.is_short);
        return std::exchange(tables_, {});
    }

   private:
    dstd::Span<const dstd::String> names() const {
        return dstd::Span<const dstd::String>(KEY_NAMES).first(key_count_);
    }

    State made() const {
        State out{agg_new(batches_.specs, batches_.dyn)};
        return out;
    }

    void fold(State& into, std::size_t batch) {
        const Series* const columns[] = {batches_.keys[batch], &second_};
        const auto keys =
            dstd::Span<const Series* const>(columns).first(key_count_);
        if (batches_.keeps_first_rows)
            agg_set_row_base(*into.groups, static_cast<std::int64_t>(batch) *
                                               second_.length());
        const auto done = twice(into.is_failed, [&] {
            return folded_.add(*into.groups, keys, batches_.numbers[batch],
                               !batches_.dyn.empty());
        });
        into.is_failed = !done;
    }

    void merge(State& into, const State& from) {
        const auto done = twice(into.is_failed || from.is_failed, [&] {
            return agg_merge(*into.groups, *from.groups);
        });
        // A failed partial leaves the state it would join as it was.
        if (!done) into.is_failed = !agg_check(*into.groups);
        into.is_short =
            into.is_short || from.is_short || (!done && !into.is_failed);
    }

    void sort(State& state) {
        const auto done = twice(state.is_failed,
                                [&] { return agg_sort_groups(*state.groups); });
        CHECK(done.has_value() == !state.is_failed);
    }

    void add(const dstd::Result<DataFrame>& table, bool is_short) {
        dstd::String rows;
        if (table) {
            dstd::fmt_append<"{} rows ">(rows, table->num_rows());
            append_rows(rows, *table);
        } else {
            CHECK(table.error().is(dstd::Condition::OutOfMemory));
        }
        if (is_short) rows.clear();
        tables_.push_back(std::move(rows));
    }

    void table(const State& state) {
        const auto out = twice(state.is_failed, [&] {
            return agg_finalize(*state.groups, names());
        });
        CHECK(out.has_value() == !state.is_failed);
        add(out, state.is_short);
    }

    /// The table of the state that `step` makes from `all`, unchanged.
    template <class Step>
    void table_of(const State& all, Step step) {
        auto out = twice(all.is_failed, step);
        CHECK(out.has_value() == !all.is_failed);
        if (out)
            table(State{std::move(*out), false, all.is_short});
        else
            tables_.emplace_back();
    }

    void store(const State& all) {
        dstd::Vector<std::int64_t> ids(
            static_cast<std::size_t>(agg_group_count(*all.groups)) / 2);
        std::iota(ids.begin(), ids.end(), std::int64_t{0});
        table_of(all, [&] { return agg_extract_groups(*all.groups, ids); });
        const std::int32_t second[] = {1};
        const auto keep =
            dstd::Span<const std::int32_t>(second).first(key_count_ / 2);
        table_of(all, [&] { return agg_regroup(*all.groups, keep); });
        for (const bool compact : {false, true})
            table_of(all, [&]() -> dstd::Result<AggStatePtr> {
                DFTRACER_UTILS_TRY(const dstd::String blob,
                                   agg_serialize(*all.groups, compact));
                return agg_deserialize(blob, compact);
            });
    }

    void cut(State& all) {
        const auto n = static_cast<std::size_t>(agg_group_count(*all.groups));
        auto out = twice(all.is_failed,
                         [&] { return agg_take_front(*all.groups, n / 2); });
        all.is_failed = !out;
        if (out)
            table(State{std::move(*out), false, all.is_short});
        else
            tables_.emplace_back();
        table(all);
    }

    void meet() {
        dstd::Vector<AggStatePtr> parts;
        bool is_failed = false;
        for (std::size_t i = 0; i < 3; ++i) {
            State part = made();
            fold(part, i);
            is_failed = is_failed || part.is_failed;
            parts.push_back(std::move(part.groups));
        }
        auto all = agg_merge_many(std::move(parts));
        if (is_failed) CHECK_FALSE(all.has_value());
        if (all) {
            table(State{std::move(*all)});
        } else {
            CHECK(all.error().is(dstd::Condition::OutOfMemory));
            tables_.emplace_back();
        }
    }

    const Folded& folded_;
    const Batches& batches_;
    Series second_;
    std::size_t key_count_;
    dstd::Vector<dstd::String> tables_;
};

/// Runs the steps of a chain over `batches` once for each request that can be
/// refused, and gives the number of these. With `in_scope` the caller waits for
/// the refusal of a C entry, and the steps must give theirs all the same.
int refuse_chain(const Folded& folded, const Batches& batches,
                 dstd::Vector<dstd::String> (Chain::*steps)(),
                 bool in_scope = false) {
    const dstd::Vector<dstd::String> want = (Chain(folded, batches).*steps)();
    for (const dstd::String& table : want) CHECK_FALSE(table.empty());
    for (int nth = 0;; ++nth) {
        CAPTURE(nth);
        Chain chain(folded, batches);
        dstd::Optional<RefusalScope> scope;
        if (in_scope) scope.emplace();
        const RefuseNth hook(nth);
        const dstd::Vector<dstd::String> got = (chain.*steps)();
        REQUIRE(got.size() == want.size());
        for (std::size_t i = 0; i < want.size(); ++i) {
            CAPTURE(i);
            if (!got[i].empty()) CHECK(got[i] == want[i]);
        }
        if (!hook.was_refused()) return nth;
    }
}

}  // namespace

TEST_CASE("after a refusal groups of each key layout are right or failed") {
    const Folded folded(CHAIN_ROWS);
    int refused = 0;
    for (const Kind& kind : KINDS) {
        CAPTURE(kind.name);
        const Series key = kind.make(CHAIN_ROWS);
        const Series second = few_ints(CHAIN_ROWS);
        const Series* const keys[] = {&key, &second};
        if (!folded.state(keys, {{AggOp::Sum, Int, "sum"}})) continue;
        refused +=
            refuse_chain(folded, {kind.name, {&key, &key, &key}}, &Chain::run);
    }
    CHECK(refused > 100);
}

TEST_CASE("after a refusal keys that change their form are right or failed") {
    const Folded folded(CHAIN_ROWS);
    const dstd::Vector<dstd::String> cells(CHAIN_ROWS,
                                           "[1, \"a long cell of a key\"]");
    const Series number = ints(CHAIN_ROWS);
    const Series real = floats_with_nulls(CHAIN_ROWS);
    const Series text = texts(CHAIN_ROWS);
    const Series long_text = long_texts(CHAIN_ROWS);
    const Series text_json = text.as_json();
    const Series json = Series::strings(cells).as_json();
    const Series null = Series::nulls(TypeId::Int64, CHAIN_ROWS);
    const Batches cases[] = {{"int, text", {&number, &json, &number}},
                             {"text, int", {&text_json, &number, &json}},
                             {"int, float", {&number, &real, &number}},
                             {"blank, text", {&null, &text, &long_text}},
                             {"blank, int", {&null, &number, &null}},
                             {"text, blank", {&long_text, &null, &text}}};
    int refused = 0;
    for (const Batches& batches : cases) {
        CAPTURE(batches.name);
        refused += refuse_chain(folded, batches, &Chain::run);
    }
    CHECK(refused > 100);
}

TEST_CASE("after a refusal each kind of cell is right or failed") {
    const Folded folded(CHAIN_ROWS);
    const Series key = ints(CHAIN_ROWS), text = texts(CHAIN_ROWS);
    const Series json = text.as_json();
    AggSpec udaf{AggOp::Udaf, Int, "udaf"};
    udaf.fn = RefusedTotal::NAME;
    const dstd::Vector<AggSpec> few = {{AggOp::Min, Float, "min"},
                                       {AggOp::SetUnion, Text, "set", 1.0},
                                       {AggOp::Last, Text, "last"}};
    const Batches cases[] = {
        {"first rows", {&key, &json, &key}, few, {}, true},
        {"udaf", {&key, &key, &key}, {udaf}},
        {"udaf and first rows", {&text, &text, &text}, {udaf}, {}, true},
        {"sums past the largest double",
         {&key, &json, &key},
         {{AggOp::Sum, Huge, "sum"}}},
        {"dyn", {&key, &key, &json}, {}, {{AggOp::Sum, 0.0, "sum."}}},
    };
    int refused = 0;
    for (const Batches& batches : cases) {
        CAPTURE(batches.name);
        refused += refuse_chain(folded, batches, &Chain::run);
    }
    CHECK(refused > 100);
}

TEST_CASE("after a refusal keys of a batch of another type are right") {
    const Folded folded(CHAIN_ROWS);
    const Series number = ints(CHAIN_ROWS), flag = bools(CHAIN_ROWS);
    const Series real = floats_with_nulls(CHAIN_ROWS), text = texts(CHAIN_ROWS);
    const Series json = long_texts(CHAIN_ROWS).as_json();
    const Series coded = dictionary(CHAIN_ROWS);
    const Series picked = picked_ints(CHAIN_ROWS);
    const Series chunks = chunked_ints(CHAIN_ROWS);
    const Series text_chunks = chunked_texts(CHAIN_ROWS);
    const Batches cases[] = {
        {"float, int", {&real, &number, &real}},
        {"float, bool", {&real, &flag, &real}},
        {"int, float", {&number, &real, &number}},
        {"text, JSON", {&text, &json, &text}},
        {"float, chunks, selection", {&real, &chunks, &picked}},
        {"dictionary, JSON", {&coded, &json, &text_chunks}},
    };
    int refused = 0;
    for (const Batches& batches : cases) {
        CAPTURE(batches.name);
        const int alone = refuse_chain(folded, batches, &Chain::run);
        // A request that ends the process with no scope is not counted alone.
        CHECK(refuse_chain(folded, batches, &Chain::run, true) == alone);
        refused += alone;
    }
    CHECK(refused > 100);
}

TEST_CASE("after a refusal values of a batch of another type are right") {
    const Folded folded(CHAIN_ROWS);
    const Series key = few_ints(CHAIN_ROWS);
    const Series number = ints(CHAIN_ROWS), flag = bools(CHAIN_ROWS);
    const Series real = floats_with_nulls(CHAIN_ROWS), text = texts(CHAIN_ROWS);
    const Series json = long_texts(CHAIN_ROWS).as_json();
    const Series coded = dictionary(CHAIN_ROWS);
    const Series picked = picked_ints(CHAIN_ROWS);
    const Series chunks = chunked_ints(CHAIN_ROWS);
    const dstd::Vector<AggSpec> texts_read = {
        {AggOp::First, Int, "first"},
        {AggOp::SetUnion, Int, "set"},
        {AggOp::Distinct, Int, "n", 64.0}};
    dstd::Vector<AggSpec> numbers_read = texts_read;
    numbers_read.push_back({AggOp::Sum, Int, "sum"});
    const auto with = [&](dstd::StringView name, dstd::Vector<AggSpec> specs,
                          std::array<const Series*, 3> numbers) {
        Batches out{name, {&key, &key, &key}, std::move(specs)};
        out.numbers = numbers;
        return out;
    };
    const Batches cases[] = {
        with("float, int", numbers_read, {&real, &number, &real}),
        with("float, bool", numbers_read, {&real, &flag, &real}),
        with("int, float", numbers_read, {&number, &real, &number}),
        with("text, JSON", texts_read, {&text, &json, &text}),
        with("JSON, int", texts_read, {&json, &number, &json}),
        with("float, chunks, selection", numbers_read,
             {&real, &chunks, &picked}),
        with("dictionary, JSON", texts_read, {&coded, &json, &coded}),
    };
    int refused = 0;
    for (const Batches& batches : cases) {
        CAPTURE(batches.name);
        const int alone = refuse_chain(folded, batches, &Chain::run);
        // A request that ends the process with no scope is not counted alone.
        CHECK(refuse_chain(folded, batches, &Chain::run, true) == alone);
        refused += alone;
    }
    CHECK(refused > 100);
}

TEST_CASE("after a refusal the one group of no key is right or failed") {
    const Folded folded(CHAIN_ROWS);
    const Batches batches{"no key",
                          {nullptr, nullptr, nullptr},
                          {{AggOp::Sum, Int, "sum"}, {AggOp::Last, Text, "t"}}};
    CHECK(refuse_chain(folded, batches, &Chain::run) > 10);
}

TEST_CASE("after a refusal groups on disk are right or failed") {
    const Folded folded(CHAIN_ROWS);
    const Series text = texts(CHAIN_ROWS);
    const Series null = Series::nulls(TypeId::Int64, CHAIN_ROWS);
    const Batches cases[] = {{"text", {&text, &text, &text}},
                             {"blank, text", {&null, &text, &text}}};
    int refused = 0;
    for (const Batches& batches : cases) {
        CAPTURE(batches.name);
        refused += refuse_chain(folded, batches, &Chain::spill);
    }
    CHECK(refused > 20);
}

TEST_CASE("a merge gives the error of a failed side before it asks for room") {
    const Folded folded(CHAIN_ROWS);
    const Series key = ints(CHAIN_ROWS);
    const Series* const keys[] = {&key};
    const dstd::Vector<AggSpec> specs = {{AggOp::Mean, Int, "mean"}};
    const AggStatePtr good = dftu_utils_test::ok(folded.state(keys, specs));
    const AggStatePtr bad = dftu_utils_test::ok(folded.state(keys, specs));
    bad->fail(dstd::Error(dstd::Condition::InvalidArgument, "a fold failed"));
    for (const bool is_into : {false, true}) {
        CAPTURE(is_into);
        const RefuseNth hook(0);
        const auto merged =
            is_into ? agg_merge(*bad, *good) : agg_merge(*good, *bad);
        REQUIRE_FALSE(merged.has_value());
        CHECK(merged.error().is(dstd::Condition::InvalidArgument));
        CHECK_FALSE(hook.was_refused());
    }
}

TEST_CASE("the lists of a change of all groups can be refused") {
    constexpr std::int64_t ROWS = 20'000;
    const Folded folded(ROWS);
    const Series key = ints(ROWS), real = key.cast(TypeId::Float64);
    const Series* const keys[] = {&key};
    const Series* const real_keys[] = {&real};
    AggSpec udaf{AggOp::Udaf, Int, "udaf"};
    udaf.fn = RefusedTotal::NAME;
    const auto most_plain = [](auto step) {
        memory::detail::PlainBlocks blocks;
        step();
        blocks.stop();
        return blocks.largest();
    };
    constexpr std::size_t ONE_LIST = ROWS * sizeof(std::int64_t);
    const AggStatePtr sorted = dftu_utils_test::ok(folded.state(keys, {udaf}));
    CHECK(most_plain([&] { dftu_utils_test::ok(agg_sort_groups(*sorted)); }) <
          ONE_LIST);
    const auto with_first_rows = [&](dstd::Span<const Series* const> by) {
        AggStatePtr out = agg_new({{AggOp::Sum, Int, "sum"}});
        agg_set_row_base(*out, 0);
        dftu_utils_test::ok(folded.add(*out, by, nullptr, false));
        return out;
    };
    const AggStatePtr into = with_first_rows(keys);
    const AggStatePtr other = with_first_rows(real_keys);
    REQUIRE(agg_first_rows_known(*other));
    memory::detail::PlainBlocks blocks;
    dftu_utils_test::ok(agg_merge(*into, *other));
    blocks.stop();
    // The text of the copy of `other` is asked for and then made. A build that
    // keeps no function names cannot tell it from a list.
    bool has_names = false;
    for (const memory::detail::PlainSite& s : blocks.sites())
        has_names = has_names || is_within(s, "try_reserve");
    if (!has_names) {
        MESSAGE("no function names in this build: the merge is not checked");
        return;
    }
    for (const memory::detail::PlainSite& s : blocks.sites())
        if (s.largest >= ONE_LIST && !is_within(s, "try_reserve"))
            FAIL_CHECK(memory::detail::describe(s));
}

TEST_CASE("the price of a sort covers what it asks for") {
    constexpr std::int64_t ROWS = 20'000;
    const Folded folded(ROWS);
    const Series key = ints(ROWS);
    const Series* const keys[] = {&key};
    const AggStatePtr state = agg_new({{AggOp::Count, -1, "n"}});
    dftu_utils_test::ok(folded.add(*state, keys, nullptr, false));
    const std::size_t price = agg_permute_bytes(*state, 0);
    static std::atomic<std::size_t> asked{0};
    asked = 0;
    memory::detail::set_request_probe([](std::size_t bytes, bool) noexcept {
        asked += bytes;
        return true;
    });
    dftu_utils_test::ok(agg_sort_groups(*state));
    memory::detail::set_request_probe(nullptr);
    // The price leaves out the head of each block.
    constexpr std::size_t HEADS = 1024;
    CHECK(asked.load() > 0);
    CHECK(asked.load() <= price + HEADS);
}

TEST_CASE("is_duplicated of three morsels hears a refusal in each of them") {
    constexpr std::int64_t MORSEL = 32;
    int refused = 0;
    for (const Kind& kind :
         {Kind{"text", &texts}, Kind{"few_ints", &few_ints}}) {
        CAPTURE(kind.name);
        DataFrame frame;
        frame.names = dstd::make_shared_strings({"k"});
        frame.columns.push_back(kind.make(3 * MORSEL));
        for (const auto which :
             {RefuseNth::Which::One, RefuseNth::Which::AndLater})
            refused += refuse_steps(
                [&] {
                    auto flags =
                        group_runs::scan(frame, {MORSEL}).is_duplicated();
                    return default_runtime().submit(flags.collect()).get();
                },
                which);
    }
    CHECK(refused > 20);
}

TEST_CASE("a batch that folds in halves keeps the error of its first half") {
    constexpr std::int64_t ROWS = 200;
    dstd::Vector<DataFrame> parts;
    // The first batch holds two parts, so the four with rows are the second.
    for (const std::int64_t rows : {0, 0, 1, 1, 1, 1}) {
        DataFrame part;
        part.names = dstd::make_shared_strings({"k"});
        part.columns.push_back(ints(rows * ROWS));
        parts.push_back(std::move(part));
    }
    const auto shared_parts =
        dstd::make_shared<const dstd::Vector<DataFrame>>(std::move(parts));
    const CapGuard guard(cap_for(std::size_t{256} << 20));
    const auto made = [] { return agg_new({{AggOp::Count, -1, "n"}}); };
    const auto run = [&]() -> dstd::Result<DataFrame> {
        test_types::FramePartsCursor in(shared_parts);
        AggStatePtr state = made();
        const auto fold = [](AggState& into, const Morsel& m, std::int64_t) {
            const Series* const keys[] = {&m.columns[0]};
            return agg_accumulate(into, keys, {});
        };
        const auto after = [](dstd::Vector<Morsel>&, AggStatePtr&) {
            return dstd::Result<void>();
        };
        // No room for four parts at once, nor for the last two.
        int asked = 0;
        const auto need = [&](const AggState&, const Morsel&) -> std::size_t {
            ++asked;
            const bool is_refused =
                (asked > 2 && asked <= 6) || (asked > 8 && asked <= 10);
            return is_refused ? std::size_t{1} << 40 : 1024;
        };
        auto folding = lazy_internal::accumulate_batches(
            in, ROWS, std::uint64_t{1} << 30, state, made, fold, after,
            [] { return true; }, [](dstd::Span<const Morsel>) { return false; },
            [](const AggState&) -> dstd::Result<bool> { return false; }, need,
            [](const Morsel&) { return 0.0; }, fold);
        DFTRACER_UTILS_TRY_VOID(
            default_runtime().submit(std::move(folding)).get());
        CHECK(asked == 12);
        return agg_finalize(*state,
                            dstd::Span<const dstd::String>(KEY_NAMES).first(1));
    };
    if (memory::config().backend == memory::Backend::System) return;
    // The two merges of the first half are refused, and the rest is not.
    for (const auto which : {RefuseNth::Which::One, RefuseNth::Which::AndNext})
        CHECK(refuse_steps(run, which) > 2);
}
