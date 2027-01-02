// SPDX-License-Identifier: MIT
// What a group-by takes while its rows come in: the states, the rows in hand
// and the room for a write stay in its budget, and a step with no room is a
// spill, a wait or an error.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <capture_log.h>
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/group_by_runs.h>
#include <dataframe/hooked_source.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/peak_sampler.h>
#include <dataframe/query_waits.h>
#include <dftracer/utils/dataframe/agg/group_sample.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dataframe/udaf_adapter.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <spill_folders.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::group_runs;
using dftu_utils_test::ok;

namespace {

bool in_ram() { return false; }

// A column whose name starts so feeds a dynamic sum.
constexpr const char* DYN = "d.";

// The operator beside its memory, fed as a plan feeds it.
struct Fed {
    Fed(const DataFrame& in, dstd::Vector<GroupAgg> aggs, std::uint64_t budget,
        Holder::CanSpill can_spill = common::detail::has_spill_disk)
        : Fed(in, std::move(aggs), budget,
              dstd::make_shared<ops::GroupMemory>(budget, false, can_spill)) {}
    // Beside the other operators of `shared`.
    Fed(const DataFrame& in, dstd::Vector<GroupAgg> aggs, std::uint64_t budget,
        dstd::SharedPtr<ops::GroupMemory> shared,
        dstd::Vector<dstd::String> keys = by_k())
        : memory(std::move(shared)) {
        ops::GroupBySpec spec;
        for (const dstd::SharedString& name : in.names)
            spec.columns.emplace_back(name.view());
        spec.keys = std::move(keys);
        spec.aggs = std::move(aggs);
        if (spec.columns.back().starts_with(DYN)) {
            spec.dyn = {{AggOp::Sum, 0.0, "s_"}};
            spec.dyn_prefix = DYN;
        }
        op = ok(ops::GroupByOp::bind(std::move(spec), budget, memory));
    }

    dstd::Result<void> fold() {
        const auto done = op->advance(false);
        most = std::max(most, memory->bytes());
        if (!done.has_value()) return done.error();
        CHECK(*done);
        return {};
    }
    dstd::Result<void> give(const DataFrame& rows) {
        if (op->take(flat_morsel(rows.share()))) return {};
        return fold();
    }
    // All rows of `in`, `morsel` at a time.
    dstd::Result<void> give_all(const DataFrame& in, std::int64_t morsel) {
        for (std::int64_t at = 0; at < in.num_rows(); at += morsel) {
            auto given =
                give(in.slice(at, std::min(morsel, in.num_rows() - at)));
            if (!given) return given;
        }
        return fold();
    }
    // Leaves a state whose write has no room in the promise.
    void fold_with_no_write(const DataFrame& in) {
        memory->remove(*op);
        ok(give_all(in, in.num_rows()));
        memory->add(*op);
    }
    dstd::Result<dstd::Vector<DataFrame>> pieces() {
        dstd::Vector<DataFrame> parts;
        while (true) {
            auto part = op->finish_next();
            if (!part) return part.error();
            if (!*part) return parts;
            parts.push_back(std::move(**part));
        }
    }
    dstd::Result<DataFrame> groups() {
        const auto parts = pieces();
        if (!parts) return parts.error();
        return joined(*parts);
    }
    static DataFrame joined(dstd::Span<const DataFrame> parts) {
        dstd::Vector<const DataFrame*> all;
        for (const DataFrame& part : parts) {
            all.push_back(&part);
            // A column has one type in all pieces.
            for (std::size_t c = 0; c < part.columns.size(); ++c)
                CHECK(part.columns[c].type() ==
                      parts.front().columns[c].type());
        }
        return by_key(ok(concat(all)));
    }

    dstd::SharedPtr<ops::GroupMemory> memory;
    dstd::UniquePtr<ops::GroupByOp> op;
    // The most that the states and the promise took after a step.
    std::uint64_t most = 0;
};

// `rows` rows of the `groups` keys in no order.
DataFrame numbers(std::int64_t rows, std::int64_t groups) {
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(rows));
    dstd::Vector<double> v(k.size());
    for (std::int64_t r = 0; r < rows; ++r) {
        k[static_cast<std::size_t>(r)] = r * 7919 % groups;
        v[static_cast<std::size_t>(r)] = static_cast<double>(r % 1009);
    }
    return test_types::frame({"k", "v"}, Series::flat_i64(k.data(), rows),
                             Series::flat_f64(v.data(), rows));
}

// The keys of `of` beside eight columns of its values.
DataFrame eight_values(const DataFrame& of) {
    DataFrame out;
    out.names.emplace_back("k");
    out.columns.push_back(of.columns[0].share());
    for (int c = 0; c < 8; ++c) {
        out.names.emplace_back(dstd::fmt<"v{}">(c));
        out.columns.push_back(of.columns[1].share());
    }
    return out;
}

// A wide state for each group of eight_values().
dstd::Vector<GroupAgg> skews() {
    dstd::Vector<GroupAgg> out;
    for (int c = 0; c < 8; ++c)
        out.push_back(agg(Agg::Skew, dstd::fmt<"v{}">(c), dstd::fmt<"w{}">(c)));
    return out;
}

DataFrame texts(dstd::Span<const dstd::String> k) {
    const dstd::Vector<double> v(k.size(), 1.0);
    return test_types::frame(
        {"k", "v"}, Series::strings(k),
        Series::flat_f64(v.data(), static_cast<std::int64_t>(v.size())));
}

// A list of `items` doubles in each row.
Series lists(std::int64_t rows, std::int32_t items) {
    dstd::Vector<std::int32_t> offsets(static_cast<std::size_t>(rows) + 1);
    for (std::size_t r = 0; r < offsets.size(); ++r)
        offsets[r] = static_cast<std::int32_t>(r) * items;
    const std::int64_t values = rows * items;
    const dstd::Vector<double> v(static_cast<std::size_t>(values));
    return Series::list(offsets, Series::flat_f64(v.data(), values));
}

dstd::Vector<GroupAgg> sums() {
    return {agg(Agg::Sum, "v", "s"), agg(Agg::Count, "", "n")};
}

// A sum in a state of 64 bytes.
struct WideSum {
    static constexpr const char* NAME = "group_memory_wide_sum";
    struct State {
        std::int64_t total[8] = {};
    };
    static dstd::Result<dstd::UniquePtr<WideSum>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<WideSum>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch& batch) const {
        const auto in = batch.arg(0).values<std::int64_t>();
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i])
                s->total[0] += in[static_cast<std::size_t>(i)];
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.total[0] += from.total[0];
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->total[0]);
        return Column::from_int64(std::move(out));
    }
};

// A count that has no result.
struct NoResult {
    static constexpr const char* NAME = "group_memory_no_result";
    struct State {
        std::int64_t rows = 0;
    };
    static dstd::Result<dstd::UniquePtr<NoResult>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<NoResult>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch&) const {
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i]) ++s->rows;
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.rows += from.rows;
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>&) const {
        return dstd::Unexpected(dstd::Error::from_format<"no result">(
            dstd::Condition::InvalidArgument));
    }
};

// The largest value of a group, but an error when that is negative.
struct NoNegative {
    static constexpr const char* NAME = "group_memory_no_negative";
    struct State {
        std::int64_t most = -1;
    };
    static dstd::Result<dstd::UniquePtr<NoNegative>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<NoNegative>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch& batch) const {
        const auto in = batch.arg(0).values<std::int64_t>();
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i])
                s->most = std::max(s->most, in[static_cast<std::size_t>(i)]);
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.most = std::max(into.most, from.most);
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i) {
            out.push_back(states[i]->most);
            if (out.back() < 0)
                return dstd::Unexpected(dstd::Error::from_format<"negative">(
                    dstd::Condition::InvalidArgument));
        }
        return Column::from_int64(std::move(out));
    }
};

// `keys[r % keys.size()]` with one value in each of `rows` rows.
DataFrame values_of(dstd::Span<const std::int64_t> keys, std::int64_t rows) {
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(rows));
    dstd::Vector<double> v(k.size());
    for (std::size_t r = 0; r < k.size(); ++r) {
        k[r] = keys[r % keys.size()];
        v[r] = static_cast<double>(r * 7919 % 1'000'003);
    }
    return test_types::frame({"k", "v"}, Series::flat_i64(k.data(), rows),
                             Series::flat_f64(v.data(), rows));
}

dstd::Vector<GroupAgg> medians() {
    dstd::Vector<GroupAgg> out = sums();
    out.push_back(agg(Agg::Quantile, "v", "q", 0.5));
    return out;
}

std::atomic<std::int64_t> g_combined{0};

// A count that says how often two of its states joined.
struct CountedJoins {
    static constexpr const char* NAME = "group_memory_counted_joins";
    struct State {
        std::int64_t rows = 0;
    };
    static dstd::Result<dstd::UniquePtr<CountedJoins>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<CountedJoins>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch&) const {
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i]) ++s->rows;
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        ++g_combined;
        into.rows += from.rows;
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->rows);
        return Column::from_int64(std::move(out));
    }
};

// `rows` equal texts of `bytes` bytes: the first one flat, the others a
// constant, which has no slice.
Series one_flat_text(std::int64_t rows, std::size_t bytes) {
    const dstd::String text[] = {dstd::String(bytes, 'v')};
    Series same = Series::strings(text);
    same.handle()->encoding = Encoding::Constant;
    same.handle()->length = rows - 1;
    dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
    chunks.push_back(adopt_series(Series::strings(text).release()));
    chunks.push_back(adopt_series(same.release()));
    return Series{make_chunked(std::move(chunks))};
}

DataFrame answer(const DataFrame& in, dstd::Span<const GroupAgg> aggs) {
    return by_key(ok(in.group_by(by_k(), aggs)));
}

}  // namespace

TEST_CASE("the peak while rows come in is the budget and a quarter at most") {
    constexpr std::int64_t MORSEL = 65536;
    constexpr std::int64_t MORSELS = 16;
    const SpillDir dir;
    for (const std::size_t threads : {std::size_t{1}, std::size_t{8}})
        for (const std::size_t mib : {4, 32, 64}) {
            CAPTURE(threads);
            CAPTURE(mib);
            const Threads pool(threads);
            dstd::Optional<dftu_utils_test::PeakSampler> sampler;
            std::size_t before = 0;
            std::size_t most = 0;
            const LazyFrame rows =
                LazyFrame::scan(dstd::make_shared<test_types::HookedSource>(
                    MORSELS, MORSEL,
                    std::initializer_list<dstd::StringView>{"k", "v"},
                    [](std::int64_t c, std::int64_t r) {
                        return c == 0 ? r * 7919 % (MORSEL * MORSELS) : r % 9;
                    },
                    [&](std::int64_t i) {
                        if (i == 0) {
                            before = dftu_utils_test::live();
                            sampler.emplace();
                        }
                        if (i == MORSELS - 1) most = sampler->stop();
                    }));
            const Counts at;
            const DataFrame got =
                ok(collected(rows.group_by(by_k(), {agg(Agg::Sum, "v", "s")})
                                 .memory_budget(mib * MIB),
                             MORSEL));
            CHECK(got.num_rows() == MORSEL * MORSELS);
            CHECK(at.since().rows == MORSEL * MORSELS);
            CHECK(at.since().spills > 0);
            CHECK(most - before <= mib * MIB * 5 / 4);
        }
}

TEST_CASE("the peak while groups leave is the budget and a quarter at most") {
    constexpr std::int64_t MORSEL = 65536;
    constexpr std::int64_t MORSELS = 16;
    constexpr std::size_t BUDGET = 64 * MIB;
    const SpillDir dir;
    dstd::Optional<dftu_utils_test::PeakSampler> sampler;
    std::size_t before = 0;
    const LazyFrame rows =
        LazyFrame::scan(dstd::make_shared<test_types::HookedSource>(
            MORSELS, MORSEL, std::initializer_list<dstd::StringView>{"k", "v"},
            [](std::int64_t c, std::int64_t r) {
                return c == 0 ? r * 7919 % (MORSEL * MORSELS) : r % 9;
            },
            [&](std::int64_t i) {
                if (i == 0) before = dftu_utils_test::live();
                if (i == MORSELS - 1) sampler.emplace();
            }));
    const auto count = [](LazyFrame lazy)
        -> coro::CoroTask<dstd::Pair<std::int64_t, std::int64_t>> {
        std::int64_t all = 0;
        std::int64_t most = 0;
        auto parts = lazy.stream(MORSEL);
        while (true) {
            auto part = co_await parts.next();
            if (!part) break;
            const std::int64_t given = ok(std::move(*part)).num_rows();
            all += given;
            most = std::max(most, given);
        }
        co_return dstd::make_pair(all, most);
    };
    const LazyFrame plan = rows.group_by(by_k(), {agg(Agg::Sum, "v", "s"),
                                                  agg(Agg::Mean, "v", "m"),
                                                  agg(Agg::Max, "v", "x")})
                               .memory_budget(BUDGET);
    const auto [groups, largest] =
        ok(default_runtime().submit(count(plan)).get());
    CHECK(sampler->stop() - before <= BUDGET * 5 / 4);
    CHECK(groups == MORSEL * MORSELS);
    CHECK(largest < groups);
}

TEST_CASE("a state that fits the budget leaves and writes no file") {
    const DataFrame in = numbers(200'000, 200'000);
    const SpillDir dir;
    Fed run(in, sums(), 32 * MIB);
    run.fold_with_no_write(in);
    CHECK(run.op->held_bytes() > 16 * MIB);
    CHECK(run.op->held_bytes() < 24 * MIB);
    const Counts before;
    const auto parts = ok(run.pieces());
    CHECK(before.since().spills == 0);
    check_same(Fed::joined(parts), answer(in, sums()));
}

TEST_CASE("each slice of a result has all columns and their types") {
    constexpr std::int32_t GROUPS = 4096;
    constexpr std::int32_t NULLS = GROUPS / 2;
    dstd::Vector<std::int32_t> k;
    dstd::Vector<double> v;
    test_types::Cells t;
    for (std::int32_t g = 0; g < GROUPS; ++g) {
        k.push_back(g);
        v.push_back(g);
        t.emplace_back();
        if (g >= NULLS) t.back() = dstd::String(100, 't');
    }
    const dstd::Vector<std::uint8_t> validity = test_types::cells_validity(t);
    const DataFrame in = test_types::frame(
        {"k", "v", "t", "d.a", "d.b"},
        test_types::make_fixed<std::int32_t>(TypeId::Int32, k),
        test_types::make_fixed<double>(TypeId::Float64, v, validity.data()),
        test_types::make_string(t),
        test_types::make_fixed<double>(TypeId::Float64, v),
        test_types::make_fixed<double>(TypeId::Float64, v, validity.data()));
    const dstd::Vector<GroupAgg> aggs{
        agg(Agg::Sum, "v", "sum"), agg(Agg::First, "t", "text"),
        agg(Agg::Quantile, "v", "q", 0.5), agg(Agg::SetUnion, "t", "set"),
        agg(Agg::ArgMax, "t", "arg", 0.0, "v")};
    const SpillDir dir;
    const Forced forced;
    Fed whole(in, aggs, 64 * MIB);
    ok(whole.give_all(in, GROUPS));
    const DataFrame want = ok(whole.groups());
    // Too little room for all groups at once cuts the result.
    ops::group_by_probe().piece_limit = 64 << 10;
    Fed run(in, aggs, 64 * MIB);
    ok(run.give_all(in, GROUPS));
    const Counts before;
    const CapGuard guard(cap_with(2 * MIB));
    if (!cap_holds()) return;
    const auto parts = ok(run.pieces());
    CHECK(before.since().spills == 0);
    REQUIRE(parts.size() > 1);
    for (const std::size_t c : {2, 3})
        CHECK(parts.front().columns[c].null_count() ==
              parts.front().num_rows());
    for (const DataFrame& part : parts) {
        CHECK(part.names == want.names);
        CHECK(part.columns.front().type() == TypeId::Int32);
    }
    check_same(Fed::joined(parts), want);
}

TEST_CASE("windows ascend across the slices of a result") {
    constexpr std::int64_t WINDOWS = 200'000;
    const DataFrame in = numbers(WINDOWS, WINDOWS);
    const SpillDir dir;
    for (const bool on_disk : {false, true}) {
        CAPTURE(on_disk);
        auto op = group_op(in, sums(), 16 * MIB, ops::KeyRange{1, 1});
        const Morsel m = flat_morsel(in.share());
        const std::int64_t at = 0;
        ok(fold_rows(*op, {&m, 1}, {&at, 1}));
        if (on_disk) static_cast<void>(ok(op->spill()));
        std::int64_t next = 0;
        std::size_t parts = 0;
        while (const auto part = ok(op->finish_next())) {
            ++parts;
            const Series flat = part->columns[0].materialize();
            const auto* const window = flat.data<std::int64_t>();
            std::int64_t in_place = 0;
            for (std::int64_t r = 0; r < part->num_rows(); ++r)
                in_place += window[r] == next++ ? 1 : 0;
            CHECK(in_place == part->num_rows());
        }
        CHECK(parts > 1);
        CHECK(next == WINDOWS);
    }
}

TEST_CASE("groups with no room for a slice are written and given") {
    const DataFrame in = numbers(200'000, 200'000);
    const SpillDir dir;
    const Forced forced;
    Fed run(in, sums(), 64 * MIB);
    ok(run.give_all(in, 65536));
    ops::group_by_probe().refused_outputs = 1;
    const Counts before;
    const DataFrame got = ok(run.groups());
    CHECK(before.since().spills == 1);
    check_same(got, answer(in, sums()));
}

TEST_CASE("the states and the promise stay within the budget") {
    const SpillDir dir;
    dstd::Vector<GroupAgg> medians = sums();
    medians.push_back(agg(Agg::Quantile, "v", "q", 0.5));
    for (const std::int64_t groups : {10, 20'000, 400'000})
        for (const std::size_t mib : {8, 32}) {
            CAPTURE(groups);
            CAPTURE(mib);
            const DataFrame in = numbers(400'000, groups);
            Fed run(in, medians, mib * MIB);
            ok(run.give_all(in, 16'384));
            CHECK(run.most <= mib * MIB);
            check_same(ok(run.groups()), answer(in, medians));
        }
}

TEST_CASE("many rows of few groups write no file") {
    const DataFrame in = numbers(2'000'020, 1000);
    const SpillDir dir;
    const Counts before;
    // The last morsel has 20 rows.
    const DataFrame got = ok(collected(
        scan(in, {50'000}).group_by(by_k(), sums()).memory_budget(16 * MIB),
        65536));
    check_same(by_key(got), answer(in, sums()));
    CHECK(before.since().written == 0);
}

TEST_CASE("sums that leave their light form stay within the budget") {
    constexpr std::int64_t GROUPS = 100'000;
    // Only the last value takes a sum past the largest double.
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(GROUPS) + 1);
    std::iota(k.begin(), k.end(), 0);
    k.back() = 0;
    dstd::Vector<double> v(k.size(), 1.0);
    v.front() = v.back() = 1e308;
    const DataFrame in =
        test_types::frame({"k", "v"}, Series::flat_i64(k.data(), GROUPS + 1),
                          Series::flat_f64(v.data(), GROUPS + 1));
    const DataFrame want = answer(in, sums());
    const SpillDir dir;
    for (const std::size_t mib : {16, 24, 32, 64}) {
        CAPTURE(mib);
        Fed run(in, sums(), mib * MIB);
        ok(run.give(in.slice(0, 1)));
        ok(run.give_all(in.slice(1, GROUPS - 1), 16'384));
        ok(run.give(in.slice(GROUPS, 1)));
        ok(run.fold());
        CHECK(run.most <= mib * MIB);
        check_same(ok(run.groups()), want);
    }
}

TEST_CASE("rows wider than the budget still fold many at a time") {
    constexpr std::int64_t ROWS = 16'384;
    const DataFrame in = test_types::frame(
        {"k", "v"}, numbers(ROWS, 100).columns[0].share(),
        Series::strings(dstd::Vector<dstd::String>(
            static_cast<std::size_t>(ROWS), dstd::String(400, 'v'))));
    const dstd::Vector<GroupAgg> aggs{agg(Agg::CountValid, "v", "n")};
    Fed run(in, aggs, 4 * MIB);
    const Counts before;
    ok(run.give_all(in, ROWS));
    CHECK(run.op->row_bytes() == 0);
    CHECK(before.since().written == 0);
    CHECK(before.since().folds <= 16);
    check_same(ok(run.groups()), answer(in, aggs));
}

TEST_CASE("rows that are groups of their own fold with no partials") {
    const SpillDir dir;
    const DataFrame apart = numbers(500'000, 500'000);
    const DataFrame shared = numbers(500'000, 500);
    const auto partials_of = [&](const DataFrame& in, std::size_t budget) {
        const Counts before;
        const DataFrame got = ok(collected(
            scan(in, {65536}).group_by(by_k(), sums()).memory_budget(budget),
            65536));
        check_same(by_key(got), answer(in, sums()));
        return before.since().partials;
    };
    CHECK(partials_of(apart, 32 * MIB) == 0);
    CHECK(partials_of(apart, 4096 * MIB) > 0);
    CHECK(partials_of(shared, 32 * MIB) > 0);
}

TEST_CASE("a long key beside a large state gets its whole room") {
    constexpr std::size_t LONG = 5 * MIB;
    dstd::Vector<dstd::String> k;
    for (std::int64_t r = 0; r < 120'000; ++r)
        k.push_back(dstd::fmt<"a key that is on the heap {}">(r));
    const DataFrame many = texts(k);
    k.push_back(dstd::String(LONG, 'x'));
    const DataFrame in = texts(k);
    const SpillDir dir;
    Fed run(in, sums(), 32 * MIB);
    ok(run.give_all(many, 20'000));
    REQUIRE(run.op->held_bytes() > 6 * MIB);
    ok(run.give(in.slice(many.num_rows(), 1)));
    const std::uint64_t before = run.memory->bytes();
    const std::size_t peak = dftu_utils_test::peak_of([&] { ok(run.fold()); });
    CHECK(before + peak <= 40 * MIB);
    CHECK(run.most <= 32 * MIB);
    check_same(ok(run.groups()), answer(in, sums()));
}

TEST_CASE("a step past the hard limit is an error with no disk") {
    // The last morsel of each needs much more than the ones before.
    struct Late {
        const char* name;
        DataFrame first;
        DataFrame last;
        dstd::Vector<GroupAgg> aggs;
    };
    constexpr std::int64_t GROUPS = 1 << 16;
    const DataFrame ints = numbers(GROUPS, GROUPS);
    const auto with = [](Series k, Series v) {
        return test_types::frame({"k", "v"}, std::move(k), std::move(v));
    };
    const auto dynamic = [&](std::int64_t rows, const Series& v) {
        return test_types::frame({"k", "v", "d.a", "d.b", "d.c", "d.e"},
                                 ints.columns[0].slice(0, rows),
                                 ints.columns[1].slice(0, rows), v.share(),
                                 v.share(), v.share(), v.share());
    };
    const std::int64_t one_key[] = {1};
    const double half[] = {0.5};
    const dstd::String word[] = {dstd::String("a word")};
    const Series whole = ints.columns[1].cast(TypeId::Int64);
    const dstd::Vector<std::int64_t> same(std::size_t{1} << 19, 1);
    const auto same_rows = static_cast<std::int64_t>(same.size());
    const DataFrame full = with(Series::flat_i64(same.data(), same_rows),
                                Series::flat_i64(same.data(), same_rows));
    dstd::Vector<dstd::String> controls;
    for (std::int64_t r = 0; r < GROUPS / 2; ++r)
        controls.push_back(dstd::String(32, '\x01') + dstd::to_string(r));
    const Series zeros = Series::flat_i64(
        dstd::Vector<std::int64_t>(controls.size(), 0).data(), GROUPS / 2);
    dstd::Vector<Late> cases;
    cases.push_back({"one value more in a full median",
                     full.share(),
                     full.slice(0, 1),
                     {agg(Agg::Quantile, "v", "q", 0.5)}});
    cases.push_back({"one item more in a full list",
                     full.share(),
                     full.slice(0, 1),
                     {agg(Agg::ListSorted, "v", "l", 1e6, "v")}});
    cases.push_back({"a late text key",
                     with(ints.columns[0].share(), whole.share()),
                     with(Series::strings(word), whole.slice(0, 1)), sums()});
    cases.push_back(
        {"a late float in a light state",
         with(ints.columns[0].share(), whole.share()),
         with(Series::flat_i64(one_key, 1), Series::flat_f64(half, 1)),
         sums()});
    cases.push_back({"a number among keys of control bytes",
                     with(Series::strings(controls), zeros.share()),
                     with(Series::flat_i64(one_key, 1), whole.slice(0, 1)),
                     sums()});
    cases.push_back({"a late float in dynamic sums", dynamic(GROUPS, whole),
                     dynamic(1, Series::flat_f64(half, 1)), sums()});
    for (const Late& late : cases) {
        CAPTURE(late.name);
        std::size_t held = 0;
        {
            Fed run(late.first, late.aggs, memory::NO_SPILL_BUDGET);
            ok(run.give_all(late.first, late.first.num_rows()));
            held = run.op->held_bytes();
        }
        int refused = 0;
        int answered = 0;
        for (std::size_t eighths = 1; eighths <= 256 && answered < 3;
             eighths += 3) {
            CAPTURE(eighths);
            Fed run(late.first, late.aggs, memory::NO_SPILL_BUDGET, in_ram);
            ok(run.give_all(late.first, late.first.num_rows()));
            const CapGuard guard(cap_with(held * eighths / 8));
            if (!cap_holds()) return;
            auto folded = run.give(late.last);
            if (folded) folded = run.fold();
            if (folded) {
                ++answered;
                continue;
            }
            ++refused;
            CHECK(folded.error().is(dstd::Condition::OutOfMemory));
        }
        CHECK(refused > 0);
        CHECK(answered > 0);
    }
}

TEST_CASE("a query that finds no disk goes on in memory") {
    constexpr std::int64_t GROUPS = 100'000;
    const DataFrame in = numbers(4 * GROUPS, GROUPS);
    const DataFrame want = answer(in, sums());
    Fed run(in, sums(), 8 * MIB, in_ram);
    const Counts before;
    ok(run.give_all(in, 8192));
    // The states pass the budget, and no part of it waits for a write.
    CHECK(run.most > 8 * MIB);
    CHECK_FALSE(run.memory->pays_writes());
    CHECK(before.since().written == 0);
    CHECK(before.since().rows == static_cast<std::uint64_t>(in.num_rows()));
    check_same(ok(run.groups()), want);
}

TEST_CASE("no disk found at the hard limit frees the room of the write") {
    constexpr std::int64_t GROUPS = 100'000;
    const DataFrame in = numbers(2 * GROUPS, 2 * GROUPS);
    const DataFrame want = answer(in, sums());
    int went_on = 0;
    for (const std::size_t mib : {2, 4, 6, 8, 10, 12, 14, 16, 18, 20}) {
        CAPTURE(mib);
        Fed run(in, sums(), memory::NO_SPILL_BUDGET, in_ram);
        dstd::Result<void> given;
        {
            const CapGuard roomy(cap_with(256 * MIB));
            if (!cap_holds()) return;
            ok(run.give_all(in.slice(0, GROUPS), 8192));
            REQUIRE(run.memory->pays_writes());
            const CapGuard guard(cap_with(mib * MIB));
            given = run.give_all(in.slice(GROUPS, GROUPS), 8192);
        }
        if (!given) {
            CHECK(given.error().is(dstd::Condition::OutOfMemory));
            continue;
        }
        went_on += run.memory->pays_writes() ? 0 : 1;
        check_same(ok(run.groups()), want);
    }
    CHECK(went_on > 0);
}

TEST_CASE("one row in front asks no room for the rows behind it") {
    constexpr std::int64_t ROWS = 1 << 17;
    const DataFrame in = numbers(ROWS, ROWS);
    Fed run(in, sums(), memory::NO_SPILL_BUDGET, in_ram);
    const Counts before;
    {
        const CapGuard guard(cap_with(32 * MIB));
        if (!cap_holds()) return;
        ok(run.give(in.slice(0, 1)));
        ok(run.give(in.slice(1, ROWS - 1)));
        ok(run.fold());
    }
    CHECK(before.since().rows == static_cast<std::uint64_t>(ROWS));
    check_same(ok(run.groups()), answer(in, sums()));
}

TEST_CASE("a fold with little room folds each row one time") {
    const DataFrame in = numbers(120'000, 60'000);
    const DataFrame want = answer(in, sums());
    const SpillDir dir;
    const Threads pool(1);
    for (const std::size_t kib : {1, 256, 1024}) {
        CAPTURE(kib);
        Fed run(in, sums(), kib * MIB / 1024);
        const Counts before;
        ok(run.give_all(in, 30'000));
        const Counts did = before.since();
        CHECK(did.rows == static_cast<std::uint64_t>(in.num_rows()));
        CHECK(did.splits > 0);
        CHECK(did.spills > 0);
        // A spill is worth more than many small folds.
        CHECK(did.folds <= 8 * did.spills);
        check_same(ok(run.groups()), want);
    }
}

TEST_CASE("a write asks for a small part of a large state") {
    const DataFrame in = numbers(20'000, 20'000);
    Fed run(in, sums(), 256 * MIB);
    ok(run.give_all(in, in.num_rows()));
    const std::uint64_t held = run.op->held_bytes();
    REQUIRE(held > MIB);
    // The promise of it is not for the state.
    CHECK(run.op->write_work() < held / 4);
}

TEST_CASE("a fold that has no room for all its rows is cut") {
    // Far less than this part of the limit is free.
    constexpr std::size_t CAP = 256 * MIB;
    const DataFrame in = numbers(4096, 4096);
    const SpillDir dir;
    for (const std::size_t kib : {512, 1024}) {
        CAPTURE(kib);
        Fed run(in, sums(), memory::NO_SPILL_BUDGET);
        const Counts before;
        {
            const CapGuard guard(cap_with(CAP));
            if (!cap_holds()) return;
            const memory::Reservation most = query_waits::take_all_but(
                memory::detail::current_pool(), kib * MIB / 1024);
            ok(run.give_all(in, in.num_rows()));
        }
        CHECK(before.since().splits > 0);
        check_same(ok(run.groups()), answer(in, sums()));
    }
}

TEST_CASE("rows of windows that are there cost no new window") {
    constexpr std::int64_t WINDOWS = 512;
    constexpr std::int64_t ROWS = 1 << 16;
    const DataFrame in = numbers(ROWS, WINDOWS);
    const DataFrame want = answer(in, sums());
    const SpillDir dir;
    // A grid of windows says how many there can be.
    auto op = group_op(in, sums(), MIB / 2, ops::KeyRange{1, 1});
    const Counts before;
    for (std::int64_t at = 0; at < ROWS; at += ROWS / 8) {
        const Morsel m = flat_morsel(in.slice(at, ROWS / 8));
        ok(fold_rows(*op, {&m, 1}, {&at, 1}));
    }
    CHECK(before.since().folds == 8);
    CHECK(before.since().written == 0);
    const auto got = ok(op->finish_next());
    REQUIRE(got);
    check_same(by_key(*got), want);
}

TEST_CASE("few windows far apart ask for the table that finds them") {
    constexpr std::int64_t ROWS = 1 << 16;
    constexpr std::int64_t STEP = 20'000;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(ROWS));
    for (std::int64_t r = 0; r < ROWS; ++r)
        k[static_cast<std::size_t>(r)] = r % 10 * STEP;
    const DataFrame in =
        test_types::frame({"k", "v"}, Series::flat_i64(k.data(), ROWS),
                          Series::flat_i64(k.data(), ROWS));
    auto op = group_op(in, sums(), 64 * MIB, ops::KeyRange{STEP, STEP});
    const Morsel m = flat_morsel(in.share());
    const std::size_t need = op->need({&m, 1});
    const std::int64_t at = 0;
    ok(fold_rows(*op, {&m, 1}, {&at, 1}));
    CHECK(op->held_bytes() > MIB);
    CHECK(op->held_bytes() <= need);
    const auto got = ok(op->finish_next());
    REQUIRE(got);
    check_same(by_key(*got), answer(in, sums()));
}

TEST_CASE("the price of rows that are cut reads their own keys") {
    constexpr std::int64_t HALF = 1000;
    // One window in the first half, and one for each row in the other.
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(2 * HALF), 0);
    std::iota(k.begin() + HALF, k.end(), 1);
    const DataFrame in =
        test_types::frame({"k", "v"}, Series::flat_i64(k.data(), 2 * HALF),
                          Series::flat_i64(k.data(), 2 * HALF));
    const auto op = group_op(in, sums(), 64 * MIB, ops::KeyRange{1, 1});
    const Morsel part = flat_morsel(in.slice(HALF / 2, HALF / 2));
    Morsel whole = flat_morsel(in.share());
    whole.rows = HALF / 2;
    const std::size_t one = op->need({&part, 1});
    CHECK(op->need({&part, 1}, HALF / 2) == one);
    CHECK(op->need({&whole, 1}, HALF / 2) == one);
    CHECK(op->need({&whole, 1}, HALF) > 2 * one);
}

TEST_CASE("windows of rows that are cut find their own keys") {
    constexpr std::int64_t ROWS = 20'000;
    const DataFrame plain = numbers(ROWS, ROWS / 2);
    // The key is cut, and the list has no slice.
    const DataFrame in =
        test_types::frame({"k", "v", "l"}, plain.columns[0].share(),
                          plain.columns[1].share(), lists(ROWS, 50));
    dstd::Vector<GroupAgg> aggs = sums();
    aggs.push_back(agg(Agg::Count, "l", "c"));
    const DataFrame want = answer(in, aggs);
    const SpillDir dir;
    auto op = group_op(in, aggs, MIB / 2, ops::KeyRange{1, 1});
    const Counts before;
    const Morsel m = flat_morsel(in.share());
    const std::int64_t at = 0;
    ok(fold_rows(*op, {&m, 1}, {&at, 1}));
    CHECK(before.since().splits > 0);
    dstd::Vector<DataFrame> parts;
    while (true) {
        auto part = ok(op->finish_next());
        if (!part) break;
        parts.push_back(std::move(*part));
    }
    dstd::Vector<const DataFrame*> all;
    for (const DataFrame& part : parts) all.push_back(&part);
    check_same(by_key(ok(concat(all))), want);
}

TEST_CASE("a column with no slice folds each row one time") {
    constexpr std::int64_t ROWS = 40'000;
    constexpr std::int32_t ITEMS = 50;
    const DataFrame plain = numbers(ROWS, ROWS / 2);
    const DataFrame in =
        test_types::frame({"k", "v", "l"}, plain.columns[0].share(),
                          plain.columns[1].share(), lists(ROWS, ITEMS));
    dstd::Vector<GroupAgg> aggs = sums();
    aggs.push_back(agg(Agg::Count, "l", "c"));
    const DataFrame want = answer(in, aggs);
    const SpillDir dir;
    Fed run(in, aggs, MIB);
    const Counts before;
    // The rows that stay are never copied.
    const std::size_t peak =
        dftu_utils_test::peak_of([&] { ok(run.give_all(in, ROWS)); });
    CHECK(peak <= 4 * MIB);
    CHECK(before.since().rows == static_cast<std::uint64_t>(ROWS));
    CHECK(before.since().splits > 0);
    check_same(ok(run.groups()), want);
}

TEST_CASE("the last rows of a column with no slice ask for their own room") {
    constexpr std::int64_t ROWS = 65'536;
    const DataFrame plain = numbers(ROWS, 100);
    // Far apart, so that their range does not bound the groups.
    dstd::Vector<std::int64_t> far(static_cast<std::size_t>(ROWS));
    for (std::int64_t r = 0; r < ROWS; ++r)
        far[static_cast<std::size_t>(r)] = (r * 7919 % 100) << 40;
    dstd::Vector<std::int64_t> every(static_cast<std::size_t>(ROWS));
    std::iota(every.begin(), every.end(), 0);
    const Series flat = lists(ROWS, 1);
    // A filter gives its rows as a selection.
    const Series picked = select_rows(lists(ROWS, 16), every);
    dstd::Vector<GroupAgg> aggs = sums();
    aggs.push_back(agg(Agg::CountValid, "l", "c"));
    const SpillDir dir;
    for (const Series* l : {&flat, &picked}) {
        const DataFrame in = test_types::frame(
            {"k", "v", "l"}, Series::flat_i64(far.data(), ROWS),
            plain.columns[1].share(), l->share());
        CAPTURE(l == &flat);
        const DataFrame want = answer(in, aggs);
        Fed run(in, aggs, memory::NO_SPILL_BUDGET);
        const Counts before;
        {
            const CapGuard guard(cap_with(8 * MIB));
            if (!cap_holds()) return;
            ok(run.give_all(in, ROWS));
        }
        CHECK(before.since().rows == static_cast<std::uint64_t>(ROWS));
        CHECK(before.since().splits > 0);
        check_same(ok(run.groups()), want);
    }
}

TEST_CASE("an eager group-by copies the lists of a few rows at a time") {
    // A column of a part stays below a heap page of its own, so that the sort
    // of the whole result has room for a second one.
    constexpr std::int64_t ROWS = 120'000;
    const DataFrame plain = numbers(ROWS, ROWS);
    const Series l = lists(ROWS, 128);
    const SpillDir dir;
    AggSpec count{AggOp::CountValid, 0, "n"};
    const dstd::String names[] = {dstd::String("k")};
    const Series* const keys[] = {&plain.columns[0]};
    const Series* const values[] = {&l};
    const auto peak_with = [&](std::uint64_t budget) {
        return dftu_utils_test::peak_of([&] {
            const DataFrame got = ok(ops::group_columns(
                keys, values, {count}, names, nullptr, budget));
            CHECK(got.num_rows() == ROWS);
        });
    };
    CHECK(peak_with(8 * MIB) <= 16 * MIB);
    for (const std::size_t cap : {8 * MIB, 24 * MIB}) {
        CAPTURE(cap);
        const CapGuard guard(cap_with(cap));
        if (!cap_holds()) return;
        // The pages that are there have room for some more blocks.
        const std::size_t spare =
            memory::detail::backed_total() - dftu_utils_test::live();
        CHECK(peak_with(memory::NO_SPILL_BUDGET) <= cap + spare);
    }
}

TEST_CASE("a first fold with no disk asks no room for a write") {
    constexpr std::size_t LONG = 4 * MIB;
    const std::int64_t key[] = {1};
    const dstd::String text[] = {dstd::String(LONG, 'x')};
    const DataFrame in = test_types::frame({"k", "v"}, Series::flat_i64(key, 1),
                                           Series::strings(text));
    const dstd::Vector<GroupAgg> aggs{agg(Agg::First, "v", "f")};
    const DataFrame want = answer(in, aggs);
    Fed run(in, aggs, memory::NO_SPILL_BUDGET, in_ram);
    {
        const CapGuard guard(cap_with(36 * MIB));
        if (!cap_holds()) return;
        ok(run.give_all(in, 1));
    }
    CHECK_FALSE(run.memory->pays_writes());
    check_same(ok(run.groups()), want);
}

TEST_CASE("the write of large groups asks one time for what it lacks") {
    constexpr std::size_t LONG = 2 * MIB;
    constexpr std::size_t KEYS = 6;
    dstd::Vector<dstd::String> k(KEYS);
    for (std::size_t i = 0; i < KEYS; ++i)
        k[i] = dstd::String(LONG, static_cast<char>('a' + i));
    const DataFrame in = texts(k);
    const SpillDir dir;
    int wrote = 0;
    // From too little room to enough.
    for (std::size_t kib = 2048; kib <= 16384 && wrote < 3; kib += 256) {
        CAPTURE(kib);
        Fed run(in, sums(), MIB);
        run.fold_with_no_write(in);
        const CapGuard guard(cap_with(kib * MIB / 1024));
        if (!cap_holds()) return;
        const Counts before;
        const auto done = run.op->spill();
        if (done.has_value()) {
            ++wrote;
            continue;
        }
        // A write that starts has all its room.
        CHECK(done.error().is(dstd::Condition::OutOfMemory));
        CHECK(before.since().written == 0);
    }
    CHECK(wrote == 3);
}

TEST_CASE("the rows in hand of a filter are the ones it keeps") {
    constexpr std::int64_t ROWS = 400'000;
    const DataFrame all = numbers(ROWS, ROWS);
    const dstd::Vector<std::int64_t> few{5, 70'000, 399'999};
    Morsel kept;
    kept.rows = 3;
    kept.columns = select_rows(all.columns, Series::flat_i64(few.data(), 3));
    Fed run(all, sums(), 4 * MIB);
    CHECK(run.op->take(std::move(kept)));
    CHECK(run.op->row_bytes() < 4096);
    // Its own rows count whole.
    static_cast<void>(run.op->take(flat_morsel(all.share())));
    CHECK(run.op->row_bytes() > static_cast<std::uint64_t>(ROWS) * 16);
}

TEST_CASE("one group larger than the promise asks for what its write lacks") {
    constexpr std::size_t LONG = 2 * MIB;
    dstd::Vector<dstd::String> k(3);
    for (std::size_t i = 0; i < k.size(); ++i)
        k[i] = dstd::String(LONG, static_cast<char>('a' + i));
    const DataFrame in = texts(k);
    const SpillDir dir;
    Fed run(in, sums(), MIB);
    ok(run.give_all(in, 1));
    CHECK(run.op->spilled());
    check_same(ok(run.groups()), answer(in, sums()));
}

TEST_CASE("a fold asks for what the promise of the write lacks") {
    constexpr std::int64_t GROUPS = 50'000;
    const DataFrame in = numbers(GROUPS, GROUPS);
    Fed run(in, sums(), 64 * MIB);
    run.fold_with_no_write(in);
    REQUIRE(run.memory->promise().bytes() < run.op->write_work());
    ok(run.give(in.slice(0, 1)));
    ok(run.fold());
    CHECK(run.memory->promise().bytes() >= run.op->write_work());
}

TEST_CASE("a first fold leaves the room of a write") {
    constexpr std::size_t KIB = 1024;
    const DataFrame in = numbers(1, 1);
    const SpillDir dir;
    int folded = 0;
    for (std::size_t room = 8 * KIB; room <= 64 * KIB; room += KIB) {
        CAPTURE(room);
        const CapGuard guard(cap_with(8 * MIB));
        if (!cap_holds()) return;
        Fed run(in, sums(), memory::NO_SPILL_BUDGET);
        const memory::Reservation most =
            query_waits::take_all_but(memory::detail::current_pool(), room);
        if (!run.give_all(in, 1)) continue;
        ++folded;
        CHECK(run.memory->promise().bytes() >= run.op->write_work());
    }
    CHECK(folded > 0);
}

TEST_CASE("another query that asks first finds a write with a short promise") {
    // The last morsel has texts far longer than the first ones foretell.
    constexpr std::int64_t MORSEL = 4096;
    constexpr std::size_t LONG = 2 * MIB;
    const ConfigGuard guard([] {
        memory::Config config;
        config.budget = 64 * MIB;
        return config;
    }());
    dstd::Vector<dstd::String> k;
    for (std::int64_t r = 0; r < 4 * MORSEL; ++r)
        k.push_back(dstd::fmt<"key {}">(r));
    for (const char c : {'a', 'b', 'c'}) k.push_back(dstd::String(LONG, c));
    const DataFrame in = texts(k);
    const SpillDir dir;
    Fed run(in, sums(), 32 * MIB);
    Holder other("other", 60 * MIB);
    ok(run.give_all(in, MORSEL));
    const std::uint64_t held = run.op->held_bytes();
    REQUIRE(held > 3 * LONG);
    const Counts before;
    static_cast<void>(other.ask(56 * MIB, 56 * MIB));
    // The request ends the batch.
    CHECK_FALSE(run.op->take(flat_morsel(in.slice(0, 1))));
    ok(run.fold());
    CHECK(before.since().written == 1);
    CHECK(run.op->held_bytes() < held / 4);
    other.hold({});
    const DataFrame got = ok(run.groups());
    CHECK(got.num_rows() == in.num_rows());
}

TEST_CASE("a query that reads no rows for long still gives its room away") {
    const ConfigGuard guard([] {
        memory::Config config;
        config.budget = 64 * MIB;
        return config;
    }());
    const DataFrame in = numbers(200'000, 200'000);
    const SpillDir dir;
    Fed run(in, sums(), 48 * MIB);
    ok(run.give_all(in, 65536));
    const Counts before;
    Holder other("other", 60 * MIB);
    static_cast<void>(other.ask(56 * MIB, 56 * MIB));
    // An Arrow stream gives each of its empty batches.
    ok(run.give(in.slice(0, 0)));
    CHECK(before.since().written == 1);
    CHECK(run.op->held_bytes() < MIB);
    other.hold({});
    check_same(ok(run.groups()), answer(in, sums()));
}

TEST_CASE("the merge of states with new groups has its room") {
    // The first rows show few groups, so the next ones make large partials.
    constexpr std::int64_t ROWS = 65536;
    const SpillDir dir;
    const Threads threads(4);
    const dstd::Vector<GroupAgg> aggs = skews();
    const DataFrame few = eight_values(numbers(ROWS, 100));
    constexpr std::size_t BUDGET = 40 * MIB;
    for (const std::int64_t groups : {10000, 16000, 17000, 24000}) {
        CAPTURE(groups);
        const DataFrame many = eight_values(numbers(2 * ROWS, groups));
        Fed run(few, aggs, BUDGET);
        ok(run.give(few));
        ok(run.fold());
        const std::uint64_t held = run.memory->bytes();
        const std::size_t peak = dftu_utils_test::peak_of([&] {
            ok(run.give(many.slice(0, ROWS)));
            ok(run.give(many.slice(ROWS, ROWS)));
            ok(run.fold());
        });
        CHECK(held + peak <= BUDGET + BUDGET / 5);
    }
}

TEST_CASE("morsels whose rows are all groups keep the budget after others") {
    constexpr std::int64_t ROWS = 8192;
    constexpr std::int64_t MORSELS = 12;
    constexpr std::size_t BUDGET = 16 * MIB;
    const SpillDir dir;
    const DataFrame few = numbers(MORSELS * ROWS, 100);
    const DataFrame many = numbers(MORSELS * ROWS, MORSELS * ROWS);
    const DataFrame* const parts[] = {&few, &many};
    const DataFrame in = eight_values(ok(concat(parts)));
    // The sums are exact in any order.
    dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v0", "s"),
                                agg(Agg::Count, "", "n")};
    const DataFrame want = answer(in, aggs);
    const dstd::Vector<dstd::String> want_names{"k", "s", "n"};
    for (GroupAgg& each : skews()) aggs.push_back(std::move(each));
    for (const std::size_t count : {std::size_t{8}, std::size_t{16}}) {
        CAPTURE(count);
        const Threads threads(count);
        Fed run(in, aggs, BUDGET);
        const Counts before;
        const std::size_t peak =
            dftu_utils_test::peak_of([&] { ok(run.give_all(in, ROWS)); });
        CHECK(peak <= BUDGET + BUDGET / 4);
        CHECK(before.since().partials >= MORSELS - 1);
        CHECK(before.since().spills > 0);
        check_same(ok(ok(run.groups()).select(want_names)), want);
    }
}

TEST_CASE("busy keys do not hide the new ones of a morsel") {
    // Of the later rows half are in 2048 keys and each other one is a group.
    constexpr std::int64_t ROWS = 65536;
    constexpr std::int64_t ALL = 3 * ROWS;
    // The state of one such morsel takes about 90 MB while it grows.
    constexpr std::size_t BUDGET = 80 * MIB;
    dstd::Vector<std::int64_t> keys;
    for (std::int64_t i = 0; i < ALL; ++i)
        keys.push_back(i < ROWS     ? i % 100
                       : i % 2 == 0 ? i * 7919 % 4096
                                    : 4096 + i);
    DataFrame in = numbers(ALL, 1);
    in.columns[0] = Series::flat_i64(keys.data(), ALL);
    in = eight_values(in);
    const SpillDir dir;
    const Threads threads(8);
    Fed run(in, skews(), BUDGET);
    const std::size_t peak =
        dftu_utils_test::peak_of([&] { ok(run.give_all(in, ROWS)); });
    CHECK(peak <= BUDGET + BUDGET / 4);
}

TEST_CASE("morsels of few groups fold side by side in a small budget") {
    constexpr std::int64_t ROWS = 8192;
    constexpr std::int64_t MORSELS = 24;
    const SpillDir dir;
    const Threads threads(8);
    const DataFrame in = eight_values(numbers(MORSELS * ROWS, 100));
    Fed run(in, skews(), 16 * MIB);
    const Counts before;
    ok(run.give_all(in, ROWS));
    // The first one folds alone and shows the groups.
    CHECK(before.since().partials == MORSELS - 1);
    CHECK(before.since().spills == 0);
}

TEST_CASE("the keys of a row stay together in a sample of a morsel") {
    // A key that is read in place beside one that is not, 100 pairs in all.
    constexpr std::int64_t ROWS = 8192;
    constexpr std::int64_t MORSELS = 24;
    const SpillDir dir;
    const Threads threads(8);
    DataFrame in = eight_values(numbers(MORSELS * ROWS, 100));
    dstd::Vector<dstd::String> texts;
    for (const std::int64_t k : in.columns[0].values<std::int64_t>())
        texts.push_back(dstd::fmt<"key {}">(k));
    in.names.emplace_back("t");
    in.columns.push_back(Series::strings(texts).dictionary_encode());
    constexpr std::size_t BUDGET = 16 * MIB;
    Fed run(in, skews(), BUDGET,
            dstd::make_shared<ops::GroupMemory>(BUDGET, false), {"k", "t"});
    const auto give = [&](std::int64_t at) {
        Morsel m = flat_morsel(in.slice(at, ROWS));
        m.columns.back() = in.columns.back().slice(at, ROWS);
        if (!run.op->take(std::move(m))) ok(run.fold());
    };
    give(0);
    ok(run.fold());
    const Counts before;
    for (std::int64_t z = 1; z < MORSELS; ++z) give(z * ROWS);
    ok(run.fold());
    CHECK(before.since().partials == MORSELS - 1);
    CHECK(ok(run.groups()).num_rows() == 100);
}

TEST_CASE("samples of dictionary keys keep to a hard limit") {
    // The first rows show few groups, and each later row has a new long text.
    constexpr std::int64_t MORSEL = 16384;
    constexpr std::int64_t ROWS = 9 * MORSEL;
    dstd::Vector<dstd::String> k;
    for (std::int64_t r = 0; r < ROWS; ++r)
        k.push_back(dstd::fmt<"{} {}">(r < MORSEL ? r % 16 : r,
                                       dstd::String(200, 't')));
    DataFrame in = texts(k);
    in.columns[0] = in.columns[0].dictionary_encode();
    const DataFrame want = answer(in, sums());
    const SpillDir dir;
    const Threads threads(8);
    int answers = 0;
    for (std::size_t room = 8; room <= 128; room += 8) {
        CAPTURE(room);
        const std::size_t cap = cap_with(room * MIB);
        const dstd::Result<DataFrame> got = [&] {
            const CapGuard guard(cap);
            return collected(scan(in, {MORSEL}).group_by(by_k(), sums()),
                             MORSEL);
        }();
        if (got) {
            ++answers;
            check_same(by_key(*got), want);
        } else {
            CHECK(got.error().is(dstd::Condition::OutOfMemory));
        }
    }
    CHECK(answers > 0);
}

// Folds the rows of `in`, `rows` at a time and the first ones alone. Their
// columns keep their encoding.
static dstd::Result<void> give_slices(Fed& run, const DataFrame& in,
                                      std::int64_t rows) {
    for (std::int64_t at = 0; at < in.num_rows(); at += rows) {
        Morsel m;
        m.rows = rows;
        for (const Series& c : in.columns)
            m.columns.push_back(c.slice(at, rows));
        if (run.op->take(std::move(m)) && at != 0) continue;
        DFTRACER_UTILS_TRY_VOID(run.fold());
    }
    return run.fold();
}

TEST_CASE("samples of long texts in a dictionary keep to the budget") {
    // The sampled rows take 16 KiB each once they are gathered.
    constexpr std::int64_t ROWS = 8192;
    constexpr std::int64_t MORSELS = 9;
    constexpr int TEXTS = 200;
    constexpr std::size_t BUDGET = 32 * MIB;
    DataFrame in = eight_values(numbers(MORSELS * ROWS, 1));
    dstd::Vector<dstd::String> entries;
    for (int i = 0; i < TEXTS; ++i)
        entries.push_back(dstd::fmt<"{} {}">(i, dstd::String(16 * 1024, 't')));
    dstd::Vector<std::int32_t> codes;
    for (std::int32_t r = 0; r < MORSELS * ROWS; ++r)
        codes.push_back(r < ROWS ? r % 2 : r % TEXTS);
    in.columns[0] =
        dictionary_from_codes(codes, Series::strings(entries), nullptr);
    const SpillDir dir;
    const Threads threads(8);
    Fed run(in, skews(), BUDGET);
    const std::size_t peak =
        dftu_utils_test::peak_of([&] { ok(give_slices(run, in, ROWS)); });
    CHECK(peak <= BUDGET + BUDGET / 4);
    CHECK(ok(run.groups()).num_rows() == TEXTS);
}

// `rows` rows of 100 keys in a dictionary of numbers, with the code `bad` in
// some rows from `from` on.
static DataFrame with_bad_code(std::int64_t rows, std::int64_t from,
                               std::int32_t bad) {
    DataFrame out = eight_values(numbers(rows, 100));
    dstd::Vector<std::int64_t> entries(100);
    std::iota(entries.begin(), entries.end(), std::int64_t{1000});
    dstd::Vector<std::int32_t> codes;
    for (const std::int64_t k : out.columns[0].values<std::int64_t>())
        codes.push_back(static_cast<std::int32_t>(k));
    for (auto r = static_cast<std::size_t>(from); r < codes.size(); r += 3)
        codes[r] = bad;
    out.columns[0] = dictionary_from_codes(
        codes, Series::flat_i64(entries.data(), 100), nullptr);
    out.columns[0].handle()->type = TypeId::Int64;
    return out;
}

TEST_CASE("a bad code of a dictionary key is an error and no crash") {
    constexpr std::int64_t MORSEL = 8192;
    constexpr std::int64_t ROWS = 9 * MORSEL;
    const SpillDir dir;
    for (const std::int32_t bad : {100, -7}) {
        CAPTURE(bad);
        const DataFrame in = with_bad_code(ROWS, MORSEL, bad);
        const auto error_of = [&](std::size_t count) {
            const Threads threads(count);
            Fed run(in, skews(), 32 * MIB);
            const auto got = give_slices(run, in, MORSEL);
            REQUIRE_FALSE(got.has_value());
            return got.error().format();
        };
        CHECK(error_of(8) == error_of(1));
    }
}

TEST_CASE("a bad code of a dictionary key is an error of a frame too") {
    // The row counts take the routes that probe the keys.
    const SpillDir dir;
    for (const std::int64_t rows : {100000, 200000})
        for (const std::int32_t bad : {100, -7})
            for (const std::size_t count : {1, 8}) {
                CAPTURE(rows);
                CAPTURE(bad);
                CAPTURE(count);
                const Threads threads(count);
                CHECK_FALSE(with_bad_code(rows, 0, bad)
                                .group_by(by_k(), skews())
                                .has_value());
            }
}

TEST_CASE("a sample of no rows shows no groups") {
    for (const bool is_most : {false, true})
        CHECK(estimate_hidden_groups({}, 1000, is_most) == 0);
}

TEST_CASE("morsels with no room for a sample fold one at a time") {
    constexpr std::int64_t ROWS = 65536;
    constexpr std::int64_t MORSELS = 6;
    const SpillDir dir;
    const Threads threads(8);
    const DataFrame few = numbers(ROWS, 100);
    // Each later morsel has 2000 groups of its own.
    DataFrame many = numbers((MORSELS - 1) * ROWS, 2000);
    {
        const auto k = many.columns[0].values<std::int64_t>();
        dstd::Vector<std::int64_t> fresh(k.begin(), k.end());
        for (std::size_t r = 0; r < fresh.size(); ++r)
            fresh[r] += 2000 * static_cast<std::int64_t>(r / ROWS);
        many.columns[0] = Series::flat_i64(
            fresh.data(), static_cast<std::int64_t>(fresh.size()));
    }
    const DataFrame* const parts[] = {&few, &many};
    const DataFrame in = eight_values(ok(concat(parts)));
    // The sums are exact in any order.
    dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v0", "s"),
                                agg(Agg::Count, "", "n")};
    const DataFrame want = answer(in, aggs);
    const dstd::Vector<dstd::String> want_names{"k", "s", "n"};
    for (GroupAgg& each : skews()) aggs.push_back(std::move(each));
    for (const bool is_refused : {false, true}) {
        CAPTURE(is_refused);
        const Forced forced;
        Fed run(in, aggs, 40 * MIB);
        ok(run.give(in.slice(0, ROWS)));
        ok(run.fold());
        if (is_refused) ops::group_by_probe().refused_samples = 1000;
        const Counts before;
        ok(run.give_all(in.slice(ROWS, (MORSELS - 1) * ROWS), ROWS));
        CHECK((before.since().partials == 0) == is_refused);
        check_same(ok(ok(run.groups()).select(want_names)), want);
    }
}

TEST_CASE("known keys of a dictionary need no sample") {
    constexpr std::int64_t ROWS = 65536;
    DataFrame in = eight_values(numbers(6 * ROWS, 1));
    dstd::Vector<dstd::String> entries;
    for (int i = 0; i < 1999; ++i)
        entries.push_back(dstd::fmt<"a longer text key {}">(i));
    dstd::Vector<std::int32_t> codes;
    for (std::int32_t r = 0; r < 6 * ROWS; ++r) codes.push_back(r % 1999);
    const dstd::Vector<std::uint8_t> valid(6 * ROWS / 8, 0x7f);
    in.columns[0] =
        dictionary_from_codes(codes, Series::strings(entries), valid.data());
    const SpillDir dir;
    const Threads threads(8);
    const Forced forced;
    ops::group_by_probe().refused_samples = 1000;
    const Counts before;
    Fed run(in, skews(), 64 * MIB);
    ok(give_slices(run, in, ROWS));
    CHECK(ops::group_by_probe().refused_samples == 1000);
    CHECK(before.since().partials > 0);
    CHECK(ok(run.groups()).num_rows() == 2000);
}

TEST_CASE("a small budget folds the values of a median many rows at a time") {
    constexpr std::int64_t MORSELS = 16;
    const DataFrame in = numbers(MORSELS * 65536, 1000);
    const SpillDir dir;
    const Threads threads(8);
    const Counts before;
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Quantile, "v", "m", 0.5)};
    const DataFrame got = ok(collected(
        scan(in, {65536}).group_by(by_k(), aggs).memory_budget(8 * MIB),
        65536));
    const Counts done = before.since();
    CHECK(done.splits <= 10 * MORSELS);
    CHECK(done.partials > 0);
    check_same(by_key(got), answer(in, aggs));
}

TEST_CASE("a fold that fails leaves none of its states") {
    const DataFrame in = numbers(4 * 65536, 60'000);
    const SpillDir dir;
    const Threads threads(4);
    Fed run(in, sums(), 512 * MIB);
    ok(run.give(in.slice(0, 65536)));
    ok(run.fold());
    const std::size_t held = dftu_utils_test::live();
    ok(run.give(in.slice(65536, 65536)));
    ok(run.give(test_types::frame({"k", "v"}, in.columns[0].slice(0, 65536),
                                  lists(65536, 1))));
    CHECK_FALSE(run.fold().has_value());
    CHECK(dftu_utils_test::live() < held + MIB);
}

TEST_CASE("groups that cannot be read back leave none of their states") {
    const DataFrame in = numbers(100'000, 100'000);
    const SpillDir dir;
    Fed run(in, sums(), 32 * MIB);
    for (const std::int64_t at : {0, 50'000}) {
        ok(run.give_all(in.slice(at, 50'000), 50'000));
        static_cast<void>(ok(run.op->spill()));
    }
    for (const auto& e : dftu_utils_test::walk_dir(dir.dir.path())) {
        if (e.kind != dstd::fs::FileKind::File) continue;
        // The groups of the second write are damaged, those of the first good.
        dstd::String bytes = ok(dstd::fs::read_file(dstd::PathView(e.path)));
        std::fill(bytes.begin() + static_cast<std::ptrdiff_t>(bytes.size() / 2),
                  bytes.end(), '\xff');
        ok(dstd::fs::write_file(dstd::PathView(e.path), bytes));
    }
    CHECK_FALSE(run.op->finish_next().has_value());
    run.memory->hold();
    CHECK(run.memory->bytes() == 0);
}

TEST_CASE("a stream that is dropped leaves no file and no promise") {
    const DataFrame in = numbers(300'000, 300'000);
    const SpillDir dir;
    const std::size_t admitted = memory::detail::admitted_reservations();
    const Counts before;
    dstd::Vector<DataFrame> got;
    {
        auto stream = scan(in, {16'384})
                          .group_by(by_k(), sums())
                          .memory_budget(4 * MIB)
                          .open_cursor();
        REQUIRE(stream.has_value());
        const auto first = default_runtime().submit((*stream)->next(100)).get();
        REQUIRE(first.has_value());
        REQUIRE(first->has_value());
        CHECK(before.since().spills > 0);
    }
    CHECK(dir.empty());
    CHECK(memory::detail::admitted_reservations() == admitted);
}

TEST_CASE("a spill goes to the second folder when the first one is full") {
    const DataFrame in = numbers(300'000, 300'000);
    const DataFrame want = answer(in, sums());
    const LazyFrame plan =
        scan(in, {16'384}).group_by(by_k(), sums()).memory_budget(4 * MIB);
    {
        dftu_utils_test::SpillFolders folders;
        folders.first.room = 3 * MIB;
        check_same(by_key(ok(collected(plan, 65536))), want);
        CHECK(folders.first.refused.load() > 0);
        CHECK(folders.second.writes.load() > 0);
    }
    const dftu_utils_test::ScopedEnv none("DFTRACER_UTILS_SPILL_DIR",
                                          "/dev/null/no-folder");
    const auto got = collected(plan, 65536);
    REQUIRE_FALSE(got.has_value());
    CHECK(dstd::StringView(got.error().c_str()).find("no-folder") !=
          dstd::StringView::npos);
}

TEST_CASE("two group-bys of one memory stay within its budget") {
    constexpr std::size_t BUDGET = 16 * MIB;
    constexpr std::int64_t MORSEL = 8192;
    const DataFrame large = numbers(400'000, 400'000);
    const DataFrame small = numbers(100'000, 100'000);
    const SpillDir dir;
    const auto memory = dstd::make_shared<ops::GroupMemory>(BUDGET, false);
    Fed first(large, sums(), BUDGET, memory);
    Fed second(small, sums(), BUDGET, memory);
    for (std::int64_t at = 0; at < large.num_rows(); at += MORSEL) {
        ok(first.give_all(large.slice(at, MORSEL), MORSEL));
        if (at < small.num_rows())
            ok(second.give_all(small.slice(at, MORSEL), MORSEL));
    }
    CHECK(first.op->spilled());
    CHECK(std::max(first.most, second.most) <= BUDGET);
    check_same(ok(first.groups()), answer(large, sums()));
    check_same(ok(second.groups()), answer(small, sums()));
}

TEST_CASE("a group-by that gives its result leaves the other one its promise") {
    constexpr std::size_t BUDGET = 16 * MIB;
    const DataFrame in = numbers(50'000, 50'000);
    const SpillDir dir;
    const auto memory = dstd::make_shared<ops::GroupMemory>(BUDGET, false);
    Fed first(in, sums(), BUDGET, memory);
    Fed second(in, sums(), BUDGET, memory);
    ok(first.give_all(in, 8192));
    ok(second.give_all(in, 8192));
    static_cast<void>(ok(first.op->spill()));
    REQUIRE(first.op->spilled());
    REQUIRE(second.op->write_work() > 0);
    std::int64_t rows = 0;
    while (const auto part = ok(first.op->finish_next(1000))) {
        rows += part->num_rows();
        CHECK(memory->promise().bytes() >= second.op->write_work());
    }
    CHECK(rows == in.num_rows());
    check_same(ok(second.groups()), answer(in, sums()));
}

TEST_CASE("groups that close with no room write the larger state beside them") {
    constexpr std::int64_t FEW = 20'000;
    constexpr std::int64_t MANY = 200'000;
    constexpr std::size_t BUDGET = 128 * MIB;
    const DataFrame few = numbers(FEW, FEW);
    const DataFrame many = numbers(MANY, MANY);
    const SpillDir dir;
    const CapGuard guard(cap_with(256 * MIB));
    if (!cap_holds()) return;
    const auto memory = dstd::make_shared<ops::GroupMemory>(BUDGET, false);
    Fed closing(few, sums(), BUDGET, memory);
    Fed beside(many, sums(), BUDGET, memory);
    ok(closing.give_all(few, 8192));
    ok(beside.give_all(many, 8192));
    REQUIRE(beside.op->held_bytes() > closing.op->held_bytes());
    const Counts before;
    closing.op->close_through(FEW / 2 - 1);
    {
        const memory::Reservation others =
            query_waits::take_all_but(memory::detail::current_pool(), MIB / 2);
        ok(closing.fold());
    }
    CHECK(before.since().written == 1);
    CHECK(beside.op->spilled());
    CHECK_FALSE(closing.op->spilled());
    const auto closed = closing.op->take_closed();
    REQUIRE(closed.has_value());
    const DataFrame want = answer(few, sums());
    check_same(by_key(*closed), want.slice(0, FEW / 2));
    CHECK_FALSE(closing.op->take_closed().has_value());
    check_same(ok(closing.groups()), want.slice(FEW / 2, FEW / 2));
    check_same(ok(beside.groups()), answer(many, sums()));
}

TEST_CASE("one group of many that closes has the room of all UDAF states") {
    auto own = make_udaf<WideSum>();
    REQUIRE(own.has_value());
    constexpr std::int64_t GROUPS = 1 << 20;
    dstd::Vector<GroupAgg> aggs{agg(Agg::Udaf, "v", "s")};
    aggs.front().fn = WideSum::NAME;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(GROUPS));
    std::iota(k.begin(), k.end(), 0);
    bool ascends = true;
    SUBCASE("in order") {}
    SUBCASE("in no order") {
        ascends = false;
        std::reverse(k.begin(), k.end());
    }
    CAPTURE(ascends);
    const DataFrame in =
        test_types::frame({"k", "v"}, Series::flat_i64(k.data(), GROUPS),
                          Series::flat_i64(k.data(), GROUPS));
    const SpillDir dir;
    const auto close = [&](std::size_t room) {
        Fed run(in, aggs, memory::NO_SPILL_BUDGET);
        {
            const CapGuard roomy(cap_with(1024 * MIB));
            run.fold_with_no_write(in);
        }
        const CapGuard guard(cap_with(room));
        run.op->close_through(0);
        const std::size_t peak =
            dftu_utils_test::peak_of([&] { ok(run.fold()); });
        const auto closed = run.op->take_closed();
        CHECK(closed.has_value() != run.op->spilled());
        const DataFrame rest = ok(run.groups());
        CHECK(rest.num_rows() == GROUPS - (closed ? 1 : 0));
        const auto keys = rest.columns[0].materialize();
        const auto totals = rest.columns[1].materialize();
        CHECK(std::equal(keys.values<std::int64_t>().begin(),
                         keys.values<std::int64_t>().end(),
                         totals.values<std::int64_t>().begin()));
        return dstd::Pair<bool, std::size_t>{closed.has_value(), peak};
    };
    {
        const CapGuard roomy(cap_with(1024 * MIB));
        if (!cap_holds()) return;
    }
    const auto [has_closed, need] = close(1024 * MIB);
    CHECK(has_closed);
    // The states of all groups move, and the first one alone leaves.
    REQUIRE(need > GROUPS * sizeof(WideSum::State));
    CHECK_FALSE(close(need - MIB).first);
}

TEST_CASE("a state that gave its groups does not count any more") {
    const DataFrame in = numbers(200'000, 200'000);
    const SpillDir dir;
    for (const bool on_disk : {false, true}) {
        CAPTURE(on_disk);
        Fed run(in, sums(), 128 * MIB);
        ok(run.give_all(in, 65536));
        REQUIRE(run.op->held_bytes() > 8 * MIB);
        if (on_disk) static_cast<void>(ok(run.op->spill()));
        std::int64_t rows = 0;
        while (const auto part = ok(run.op->finish_next())) {
            rows += part->num_rows();
            CHECK(run.op->held_bytes() == 0);
            CHECK(run.memory->bytes() < MIB);
        }
        CHECK(rows == in.num_rows());
    }
}

TEST_CASE("a state that gave an error does not count any more") {
    auto own = make_udaf<NoResult>();
    REQUIRE(own.has_value());
    dstd::Vector<GroupAgg> aggs{agg(Agg::Udaf, "k", "n")};
    aggs.front().fn = NoResult::NAME;
    const DataFrame in = numbers(20'000, 20'000);
    const SpillDir dir;
    Fed run(in, aggs, 128 * MIB);
    ok(run.give_all(in, 65536));
    static_cast<void>(ok(run.op->spill()));
    CHECK_FALSE(run.op->finish_next().has_value());
    CHECK(run.op->held_bytes() == 0);
}

TEST_CASE("a part with no room for its groups is not read again") {
    const DataFrame in = numbers(400'000, 64);
    const SpillDir dir;
    for (const int depth : {0, 3}) {
        CAPTURE(depth);
        const Forced forced;
        ops::group_by_probe().max_depth = depth;
        ops::group_by_probe().sort_bytes = 16 << 10;
        Fed run(in, medians(), 128 * MIB);
        const Counts before;
        ok(run.give_all(in, 65536));
        static_cast<void>(ok(run.op->spill()));
        const CapGuard guard(cap_with(256 * MIB));
        if (!cap_holds()) return;
        ops::group_by_probe().refused_outputs = 1;
        check_same(ok(run.groups()), answer(in, medians()));
        // Its values are sorted, or its groups split.
        CHECK(before.since().sorted == (depth == 0 ? 1 : 0));
        CHECK(before.since().blobs_read == before.since().blobs_written);
    }
}

TEST_CASE("each blob of a group-by is read one time") {
    const DataFrame in = numbers(80'000, 20'000);
    const DataFrame want = answer(in, sums());
    const SpillDir dir;
    for (const std::size_t budget : {std::size_t{1}, 4 * MIB, 16 * MIB}) {
        CAPTURE(budget);
        const Counts before;
        Fed run(in, sums(), budget);
        ok(run.give_all(in, 16384));
        static_cast<void>(ok(run.op->spill()));
        const std::uint64_t states = before.since().written;
        check_same(ok(run.groups()), want);
        // The smallest budget splits its parts.
        CHECK((before.since().written > states) == (budget == 1));
        CHECK(before.since().blobs_written > 0);
        CHECK(before.since().blobs_read == before.since().blobs_written);
    }
}

TEST_CASE("parts with a few groups past a power of two do not split again") {
    // 64 parts, of about 4,200 groups each.
    constexpr std::int64_t GROUPS = 64 * 4200;
    const DataFrame in = numbers(GROUPS, GROUPS);
    const DataFrame want = answer(in, sums());
    const SpillDir dir;
    for (const std::size_t budget : {2 * MIB, 3 * MIB}) {
        CAPTURE(budget);
        const Counts before;
        Fed run(in, sums(), budget);
        ok(run.give_all(in, 16384));
        static_cast<void>(ok(run.op->spill()));
        const std::uint64_t states = before.since().written;
        check_same(ok(run.groups()), want);
        CHECK(before.since().written == states);
    }
}

TEST_CASE("the parts of a small budget split a few times") {
    const DataFrame in = numbers(60'000, 60'000);
    const SpillDir dir;
    const Counts before;
    Fed run(in, sums(), 256 << 10);
    ok(run.give_all(in, 16384));
    static_cast<void>(ok(run.op->spill()));
    const std::uint64_t states = before.since().written;
    CHECK(ok(run.groups()).num_rows() == 60'000);
    // 64 parts, and some more for those that split.
    CHECK(before.since().written - states < 10 * 64);
}

TEST_CASE("a key of another type in the last blob changes all groups") {
    constexpr std::int64_t GROUPS = 50'000;
    dstd::Vector<std::int64_t> whole(static_cast<std::size_t>(GROUPS));
    std::iota(whole.begin(), whole.end(), std::int64_t{0});
    dstd::Vector<double> all(whole.begin(), whole.end());
    all.push_back(0.5);
    const Series whole_keys = Series::flat_i64(whole.data(), GROUPS);
    const Series floats = Series::flat_f64(all.data(), GROUPS + 1);
    const DataFrame ints =
        test_types::frame({"k", "v"}, whole_keys.share(), whole_keys.share());
    const DataFrame last = test_types::frame(
        {"k", "v"}, floats.slice(GROUPS, 1), floats.slice(GROUPS, 1));
    const DataFrame in =
        test_types::frame({"k", "v"}, floats.share(), floats.share());
    dstd::Vector<GroupAgg> aggs = sums();
    aggs.push_back(agg(Agg::Max, "v", "most"));
    const DataFrame want = answer(in, aggs);
    const SpillDir dir;
    int fit = 0;
    for (const std::size_t mib : {1, 2, 4, 8, 16, 64}) {
        CAPTURE(mib);
        Fed run(ints, aggs, memory::NO_SPILL_BUDGET);
        const CapGuard guard(cap_with(256 * MIB));
        if (!cap_holds()) return;
        ok(run.give_all(ints, GROUPS));
        static_cast<void>(ok(run.op->spill()));
        ok(run.give_all(last, 1));
        static_cast<void>(ok(run.op->spill()));
        const auto taken = leave_only(mib * MIB);
        const auto got = run.groups();
        if (!got) {
            CHECK(got.error().is(dstd::Condition::OutOfMemory));
            continue;
        }
        ++fit;
        check_same(*got, want);
    }
    CHECK(fit > 3);
}

TEST_CASE("blobs of many light groups come back within the room") {
    constexpr std::int64_t GROUPS = 400'000;
    DataFrame in = numbers(GROUPS, GROUPS);
    in.names.emplace_back("none");
    in.columns.push_back(Series::nulls(TypeId::Int64, GROUPS));
    // A group with no value takes its cells in memory and next to nothing in
    // a blob.
    dstd::Vector<GroupAgg> aggs = sums();
    SUBCASE("sums") {}
    SUBCASE("cells with no value")
    for (const Agg op : {Agg::SetUnion, Agg::First, Agg::Last})
        aggs.push_back(agg(op, "none", dstd::to_string(aggs.size())));
    const DataFrame want = answer(in, aggs);
    const SpillDir dir;
    int fit = 0;
    const std::uint64_t before = ops::group_by_probe().reads_past_price;
    for (const std::size_t mib : {1, 2, 3, 4, 6, 8, 12, 24, 48, 96}) {
        CAPTURE(mib);
        Fed run(in, aggs, memory::NO_SPILL_BUDGET);
        const CapGuard guard(cap_with(512 * MIB));
        if (!cap_holds()) return;
        ok(run.give_all(in, GROUPS));
        static_cast<void>(ok(run.op->spill()));
        heap_base();
        dstd::Vector<DataFrame> parts;
        dstd::Optional<dstd::Error> failed;
        {
            const auto taken = leave_only(mib * MIB);
            // Rows that left take their room from others.
            while (parts.size() < 4 && !failed) {
                auto part = run.op->finish_next(1);
                if (!part)
                    failed = part.error();
                else
                    parts.push_back(std::move(**part));
            }
        }
        if (failed) {
            CHECK(failed->is(dstd::Condition::OutOfMemory));
            continue;
        }
        ++fit;
        parts.push_back(ok(run.groups()));
        dstd::Vector<const DataFrame*> all;
        for (const DataFrame& part : parts) all.push_back(&part);
        check_same(by_key(ok(concat(all))), want);
    }
    CHECK(fit > 3);
    CHECK(ops::group_by_probe().reads_past_price == before);
}

TEST_CASE("the pieces of a write go to the file many at a time") {
    constexpr std::int64_t GROUPS = 100'000;
    dstd::Vector<dstd::String> names;
    for (std::int64_t r = 0; r < GROUPS; ++r)
        names.push_back(dstd::fmt<"a key {}">(r));
    const DataFrame frames[] = {numbers(GROUPS, GROUPS), texts(names)};
    for (const DataFrame& in : frames) {
        CAPTURE(&in == &frames[1]);
        const DataFrame want = answer(in, sums());
        const dftu_utils_test::SpillFolders folders;
        const Counts before;
        Fed run(in, sums(), 2 * MIB);
        ok(run.give_all(in, 16384));
        static_cast<void>(ok(run.op->spill()));
        const Counts did = before.since();
        CHECK(did.blobs_written >= 64 * did.written);
        CHECK(static_cast<std::uint64_t>(folders.first.writes.load()) <=
              did.blobs_written / 3);
        check_same(ok(run.groups()), want);
    }
}

TEST_CASE("pieces that go together stay in the room of their write") {
    // One long key makes each part look as large as its group.
    dstd::Vector<dstd::String> names;
    for (std::int64_t r = 0; r < 64; ++r)
        names.push_back(dstd::fmt<"a key {}">(r));
    names.front() = dstd::String(4000, 'x');
    const DataFrame in = texts(names);
    const DataFrame want = answer(in, sums());
    const SpillDir dir;
    ops::GroupByProbe& probe = ops::group_by_probe();
    probe.batch_price = 0;
    Fed run(in, sums(), 16 * MIB);
    ok(run.give_all(in, 64));
    static_cast<void>(ok(run.op->spill()));
    CHECK(probe.batch_price.load() > 0);
    CHECK(probe.batch_price.load() <= probe.batch_room.load());
    check_same(ok(run.groups()), want);
}

TEST_CASE("a budget below the floor of a group-by writes few states") {
    const DataFrame in = numbers(60'000, 60'000);
    const DataFrame want = answer(in, sums());
    const SpillDir dir;
    Fed run(in, sums(), 1);
    ok(run.give_all(in, 16384));
    static_cast<void>(ok(run.op->spill()));
    const Counts before;
    check_same(ok(run.groups()), want);
    // A state of a part holds a group for each part of the next split.
    CHECK(before.since().written < 60'000 / 20);
}

TEST_CASE("a part whose light cells fit does not split again") {
    // A part has about 4,000 groups, which fit twice in the light form and not
    // once with full cells.
    DataFrame in = numbers(260'000, 260'000);
    dstd::Vector<GroupAgg> aggs;
    for (int c = 0; c < 6; ++c) {
        in.names.emplace_back(dstd::fmt<"v{}">(c));
        in.columns.push_back(in.columns[1].share());
        aggs.push_back(
            agg(Agg::Sum, in.names.back().view(), dstd::fmt<"s{}">(c)));
    }
    const DataFrame want = answer(in, aggs);
    const SpillDir dir;
    Fed run(in, aggs, 2 * MIB);
    ok(run.give_all(in, 65'536));
    static_cast<void>(ok(run.op->spill()));
    const Counts before;
    check_same(ok(run.groups()), want);
    CHECK(before.since().written == 0);
}

TEST_CASE("a group of many values is cut beside pieces of small groups") {
    // One group with half of the rows.
    constexpr std::int64_t ROWS = 400'000;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<double> v;
    for (std::int64_t r = 0; r < ROWS; ++r) {
        k.push_back(r % 2 == 0 ? 0 : 1 + r % 4001);
        v.push_back(static_cast<double>(r * 7919 % 1'000'003));
    }
    const DataFrame in =
        test_types::frame({"k", "v"}, Series::flat_i64(k.data(), ROWS),
                          Series::flat_f64(v.data(), ROWS));
    const DataFrame want = answer(in, medians());
    const SpillDir dir;
    const Forced forced;
    ops::group_by_probe().sort_bytes = 256 << 10;
    const Counts before;
    Fed run(in, medians(), 16 * MIB);
    ok(run.give_all(in, 65536));
    static_cast<void>(ok(run.op->spill()));
    const Counts did = before.since();
    // Only the one group is in slices.
    CHECK(did.sliced == did.written);
    CHECK(did.slices >= 2 * did.sliced);
    CHECK(did.blobs_written > 32 * did.written + did.slices);
    check_same(ok(run.groups()), want);
}

TEST_CASE("two large groups of one part leave in a part each") {
    constexpr std::int64_t EACH = 3 * MIB / sizeof(double);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Quantile, "v", "q", 0.5)};
    const SpillDir dir;
    const std::int64_t keys[] = {0, key_beside_zero()};
    const DataFrame in = values_of(keys, 2 * EACH);
    Fed run(in, aggs, 16 * MIB);
    ok(run.give_all(in, 65536));
    static_cast<void>(ok(run.op->spill()));
    const Counts before;
    const DataFrame first = std::move(*ok(run.op->finish_next(1)));
    CHECK(first.num_rows() == 1);
    CHECK(before.since().written > 0);
    CHECK(before.since().sorted == 0);
    const DataFrame rest = ok(run.groups());
    const DataFrame* const both[] = {&first, &rest};
    check_same(by_key(ok(concat(both))), answer(in, aggs));
}

TEST_CASE("the slices of one group beside another key are one row") {
    constexpr std::int64_t SLICES = 20;
    constexpr std::int64_t VALUES = 1024;
    const SpillDir dir;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(SLICES * VALUES), 0);
    k.front() = key_beside_zero();
    dstd::Vector<double> v(k.size());
    std::iota(v.begin(), v.end(), 0.0);
    const auto rows = static_cast<std::int64_t>(k.size());
    const DataFrame in =
        test_types::frame({"k", "v"}, Series::flat_i64(k.data(), rows),
                          Series::flat_f64(v.data(), rows));
    dstd::Vector<GroupAgg> aggs = sums();
    aggs.push_back(agg(Agg::Quantile, "v", "q", 0.5));
    const DataFrame want = answer(in, aggs);
    for (const bool splits : {false, true}) {
        CAPTURE(splits);
        const Forced forced;
        ops::group_by_probe().piece_limit = VALUES * sizeof(double);
        const CapGuard guard(cap_with(256 * MIB));
        if (!cap_holds()) return;
        Fed run(in, aggs, 64 * MIB);
        // With no room for its output, a part splits.
        ops::group_by_probe().refused_outputs = splits ? 1 : 0;
        const Counts before;
        ok(run.give_all(in, rows));
        static_cast<void>(ok(run.op->spill()));
        CHECK(before.since().slices >= static_cast<std::uint64_t>(SLICES) - 1);
        check_same(ok(run.groups()), want);
    }
}

TEST_CASE("a group-by that drains writes the state beside it for room") {
    constexpr std::size_t BUDGET = 256 * MIB;
    const DataFrame in = numbers(200'000, 200'000);
    const DataFrame want = answer(in, sums());
    const SpillDir dir;
    const CapGuard guard(cap_with(512 * MIB));
    if (!cap_holds()) return;
    const auto memory = dstd::make_shared<ops::GroupMemory>(BUDGET, false);
    Fed first(in, sums(), BUDGET, memory);
    Fed second(in, sums(), BUDGET, memory);
    ok(first.give_all(in, 65536));
    static_cast<void>(ok(first.op->spill()));
    ok(second.give_all(in, 65536));
    REQUIRE_FALSE(second.op->spilled());
    dstd::Optional<DataFrame> piece;
    {
        const memory::Reservation others =
            query_waits::take_all_but(memory::detail::current_pool(), 64 << 10);
        piece = ok(first.op->finish_next(1));
    }
    CHECK(second.op->spilled());
    REQUIRE(piece.has_value());
    const DataFrame rest = ok(first.groups());
    const DataFrame* const both[] = {&*piece, &rest};
    check_same(by_key(ok(concat(both))), want);
    check_same(ok(second.groups()), want);
}

TEST_CASE("one large group goes from its part to a sort without a split") {
    constexpr std::int64_t ROWS = 32 * MIB / sizeof(double);
    const std::int64_t key[] = {7};
    const DataFrame in = values_of(key, ROWS);
    const SpillDir dir;
    const Counts before;
    Fed run(in, medians(), 8 * MIB);
    ok(run.give_all(in, 65536));
    static_cast<void>(ok(run.op->spill()));
    const std::uint64_t written = before.since().written;
    check_same(ok(run.groups()), answer(in, medians()));
    CHECK(before.since().sorted == 1);
    CHECK(before.since().written == written);
    CHECK(before.since().blobs_read == before.since().blobs_written);
}

TEST_CASE("a large budget does not keep a large group from its sort") {
    constexpr std::int64_t ROWS = 32 * MIB / sizeof(double);
    const std::int64_t key[] = {7};
    const DataFrame in = values_of(key, ROWS);
    const DataFrame want = answer(in, medians());
    const SpillDir dir;
    // The sort of so large a budget could hold all the values.
    Fed run(in, medians(), 1024 * MIB);
    const CapGuard guard(cap_with(512 * MIB));
    if (!cap_holds()) return;
    ok(run.give_all(in, 65536));
    static_cast<void>(ok(run.op->spill()));
    heap_base();
    const auto taken = leave_only(40 * MIB);
    const Counts before;
    check_same(ok(run.groups()), want);
    CHECK(before.since().sorted == 1);
}

TEST_CASE("a part that is sorted has the room of all its quantiles") {
    const SpillDir dir;
    // About 1024 keys of one part.
    const DataFrame many = numbers(65536, 65536);
    Fed part(many, sums(), 16 * MIB);
    ok(part.give_all(many, 65536));
    static_cast<void>(ok(part.op->spill()));
    const Series keys = std::move(ok(part.op->finish_next(1))->columns.front());
    const std::int64_t ROWS = 32 * keys.length();
    const DataFrame in = values_of(
        {keys.data<std::int64_t>(), static_cast<std::size_t>(keys.length())},
        ROWS);
    dstd::Vector<GroupAgg> aggs;
    for (int i = 0; i < 257; ++i)
        aggs.push_back(agg(Agg::Quantile, "v", dstd::fmt<"q{}">(i),
                           static_cast<double>(i) / 256.0));
    const DataFrame want = answer(in, aggs);
    const Forced forced;
    ops::group_by_probe().max_depth = 0;
    ops::group_by_probe().sort_bytes = 64 << 10;
    dstd::Optional<dstd::Vector<DataFrame>> got;
    for (std::size_t room = 2 * MIB; room <= 64 * MIB && !got;
         room += room / 4) {
        CAPTURE(room);
        Fed run(in, aggs, memory::NO_SPILL_BUDGET);
        ok(run.give_all(in, ROWS));
        static_cast<void>(ok(run.op->spill()));
        const Counts before;
        const CapGuard guard(cap_with(room));
        if (!cap_holds()) return;
        // With no room for its groups their values go to the sort.
        ops::group_by_probe().refused_outputs = 1;
        dstd::Result<dstd::Vector<DataFrame>> made{dstd::Vector<DataFrame>{}};
        const std::size_t peak =
            dftu_utils_test::peak_of([&] { made = run.pieces(); });
        if (!made) {
            CHECK(made.error().is(dstd::Condition::OutOfMemory));
            continue;
        }
        CHECK(peak <= room);
        got = std::move(*made);
        CHECK(before.since().sorted == 1);
    }
    REQUIRE(got.has_value());
    check_same(Fed::joined(*got), want);
}

TEST_CASE("a sort leaves the room of the step that waits for it") {
    constexpr std::int64_t ROWS = 16 * MIB / sizeof(double);
    const std::int64_t key[] = {7};
    const DataFrame in = values_of(key, ROWS);
    const DataFrame want = answer(in, medians());
    const SpillDir dir;
    bool had_room = false;
    for (std::size_t room = 3 * MIB; room <= 24 * MIB; room += MIB) {
        CAPTURE(room);
        Fed run(in, medians(), 1024 * MIB);
        ok(run.give_all(in, 65536));
        static_cast<void>(ok(run.op->spill()));
        const CapGuard guard(cap_with(512 * MIB));
        if (!cap_holds()) return;
        heap_base();
        const auto taken = leave_only(room);
        const auto got = run.groups();
        if (!got) {
            CHECK(got.error().is(dstd::Condition::OutOfMemory));
            // More room is never too little.
            CHECK_FALSE(had_room);
            continue;
        }
        had_room = true;
        check_same(*got, want);
    }
    CHECK(had_room);
}

TEST_CASE("a sort takes the keys that come after it has begun") {
    constexpr std::int64_t ROWS = 4 * MIB / sizeof(double);
    const std::int64_t hot[] = {1};
    const std::int64_t late[] = {2, 1, 3};
    const DataFrame first = values_of(hot, ROWS);
    const DataFrame second = values_of(late, ROWS);
    const DataFrame* const both[] = {&first, &second};
    const DataFrame in = ok(concat(both));
    const DataFrame want = answer(in, medians());
    const SpillDir dir;
    // With no split all keys are in one part.
    for (const int depth : {0, 1}) {
        CAPTURE(depth);
        const Forced forced;
        ops::group_by_probe().max_depth = depth;
        ops::group_by_probe().sort_bytes = 256 << 10;
        const Counts before;
        Fed run(in, medians(), 2 * MIB);
        ok(run.give_all(in, 65536));
        check_same(ok(run.groups()), want);
        CHECK(before.since().sorted > 0);
        CHECK(before.since().blobs_read == before.since().blobs_written);
    }
}

TEST_CASE("groups that become one key join before their values are sorted") {
    constexpr std::int64_t ROWS = 2 * MIB / sizeof(double);
    dstd::Vector<double> keys(static_cast<std::size_t>(ROWS));
    dstd::Vector<std::uint8_t> valid(keys.size() / 8, 0);
    for (std::size_t r = 0; r < keys.size(); ++r) {
        keys[r] = r % 3 == 1 ? std::numeric_limits<double>::quiet_NaN() : 3.5;
        if (r % 3 != 0)
            valid[r >> 3] |= static_cast<std::uint8_t>(1U << (r & 7));
    }
    const std::int64_t any[] = {0};
    const DataFrame floats = test_types::frame(
        {"k", "v"}, Series::flat_f64(keys.data(), ROWS, valid.data()),
        values_of(any, ROWS).columns[1].share());
    // Beside a text the keys are JSON, where NaN is null. A slice of the null
    // group alone gets that type too.
    const dstd::String names[] = {"x"};
    const double one = 1.0;
    const DataFrame text = test_types::frame({"k", "v"}, Series::strings(names),
                                             Series::flat_f64(&one, 1));
    const auto run = [&](std::uint64_t budget, bool spills) {
        Fed fed(floats, medians(), budget);
        ok(fed.give_all(floats, 65536));
        if (spills) static_cast<void>(ok(fed.op->spill()));
        ok(fed.give_all(text, 1));
        return ok(fed.groups());
    };
    const DataFrame want = run(1024 * MIB, false);
    REQUIRE(want.num_rows() == 3);
    const SpillDir dir;
    const Forced forced;
    ops::group_by_probe().max_depth = 0;
    ops::group_by_probe().sort_bytes = 256 << 10;
    const Counts before;
    check_same(run(2 * MIB, true), want);
    CHECK(before.since().sorted == 2);
}

// The groups of `parts`, each written apart when `spills`.
static DataFrame groups_of(dstd::Span<const DataFrame> parts,
                           dstd::Span<const GroupAgg> aggs, bool spills) {
    Fed run(parts.front(), dstd::Vector<GroupAgg>(aggs.begin(), aggs.end()),
            (spills ? 2 : 1024) * MIB);
    for (const DataFrame& part : parts) {
        ok(run.give_all(part, 65536));
        if (spills) static_cast<void>(ok(run.op->spill()));
    }
    return ok(run.groups());
}

TEST_CASE("the parts of a result have the types of one state") {
    const auto text = [](dstd::StringView v) {
        const dstd::String one[] = {dstd::String(v)};
        return Series::strings(one);
    };
    const auto real = [](double v) { return Series::flat_f64(&v, 1); };
    const auto whole = [](std::int64_t v) { return Series::flat_i64(&v, 1); };
    const auto none = [](TypeId type) { return Series::nulls(type, 1); };
    const double half_or_null[] = {1.5, 0.0};
    const std::uint8_t first_only[] = {1};
    dstd::Vector<dstd::Vector<Series>> cases(8);
    cases[0].push_back(none(TypeId::String));
    cases[0].push_back(whole(1));
    cases[0].push_back(Series::flat_f64(half_or_null, 2, first_only));
    cases[1].push_back(none(TypeId::Int64));
    cases[1].push_back(text("a"));
    cases[2].push_back(none(TypeId::String));
    cases[2].push_back(real(1.5));
    cases[3].push_back(none(TypeId::Float64));
    cases[3].push_back(text("a"));
    cases[3].push_back(whole(7));
    cases[4].push_back(none(TypeId::String));
    cases[4].push_back(whole(-1));
    cases[4].push_back(whole(5).cast(TypeId::Uint64));
    cases[5].push_back(real(1.5).cast(TypeId::Float32));
    cases[5].push_back(real(2.5));
    cases[6].push_back(whole(1).cast(TypeId::Int32));
    cases[6].push_back(whole(std::int64_t{1} << 40));
    cases[7].push_back(none(TypeId::String));
    const std::int32_t day = 3;
    cases[7].push_back(Series::flat(TypeId::Date32, &day, 1));
    const SpillDir dir;
    for (std::size_t at = 0; at < cases.size(); ++at) {
        dstd::Vector<Series>& keys = cases[at];
        for (std::size_t turn = 0; turn < keys.size(); ++turn) {
            CAPTURE(at);
            CAPTURE(turn);
            dstd::Vector<DataFrame> parts;
            for (const Series& k : keys)
                parts.push_back(test_types::frame(
                    {"k", "v"}, k.share(),
                    Series::flat_f64(half_or_null, k.length())));
            const DataFrame want = groups_of(parts, medians(), false);
            const DataFrame got = groups_of(parts, medians(), true);
            CHECK(got.columns.front().type() == want.columns.front().type());
            check_same(got, want);
            std::rotate(keys.begin(), keys.begin() + 1, keys.end());
        }
    }
}

TEST_CASE("the values in the parts of a result have the types of one state") {
    const std::int64_t key[] = {1, 2, 3, 4, 5, 6, 7, 8};
    const std::int64_t whole[] = {1, 2, 3, 4, 5, 6, 7, 8};
    const double real[] = {0.5, 1.5, 2.5, 3.5, 4.5, 5.5, 6.5, 7.5};
    const auto rows = [&](std::int64_t from, Series v) {
        const std::int64_t n = v.length();
        return test_types::frame({"k", "v"}, Series::flat_i64(key + from, n),
                                 std::move(v));
    };
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "s"),
                                      agg(Agg::Max, "v", "m"),
                                      agg(Agg::First, "v", "f")};
    dstd::Vector<dstd::Vector<DataFrame>> cases(4);
    cases[0].push_back(rows(0, Series::flat_i64(whole, 4)));
    cases[0].push_back(rows(4, Series::flat_f64(real, 4)));
    cases[1].push_back(rows(0, Series::nulls(TypeId::Int64, 4)));
    cases[1].push_back(rows(4, Series::flat_f64(real, 4)));
    cases[2].push_back(
        rows(0, Series::flat_f64(real, 4).cast(TypeId::Float32)));
    cases[2].push_back(rows(4, Series::flat_f64(real, 4)));
    cases[3].push_back(rows(0, Series::nulls(TypeId::Float64, 4)));
    cases[3].push_back(
        rows(4, Series::flat_i64(whole, 4).cast(TypeId::Uint64)));
    const SpillDir dir;
    for (dstd::Vector<DataFrame>& parts : cases)
        for (int turn = 0; turn < 2; ++turn) {
            CAPTURE(&parts - cases.data());
            CAPTURE(turn);
            const DataFrame want = groups_of(parts, aggs, false);
            const DataFrame got = groups_of(parts, aggs, true);
            for (std::size_t c = 0; c < want.columns.size(); ++c)
                CHECK(got.columns[c].type() == want.columns[c].type());
            check_same(got, want);
            std::swap(parts.front(), parts.back());
        }
}

// The two frames folded in turn into one state, one partial each, or each one
// written apart. An error when the columns do not meet.
enum class Way : std::uint8_t { InTurn, Partials, Parts };
static dstd::Result<DataFrame> met(const DataFrame& a, const DataFrame& b,
                                   dstd::Span<const GroupAgg> aggs, Way way) {
    const Threads pool(way == Way::Partials ? 4 : 1);
    Fed run(a, dstd::Vector<GroupAgg>(aggs.begin(), aggs.end()), 1024 * MIB);
    const Counts before;
    for (const DataFrame* part : {&a, &b}) {
        if (auto given = run.give(*part); !given) return given.error();
        if (way == Way::Partials) continue;
        if (auto folded = run.fold(); !folded) return folded.error();
        if (way == Way::InTurn) continue;
        if (auto wrote = run.op->spill(); !wrote.has_value())
            return wrote.error();
    }
    if (auto folded = run.fold(); !folded) return folded.error();
    CHECK(before.since().partials == (way == Way::Partials ? 2 : 0));
    return run.groups();
}

TEST_CASE("two types of a column meet in one, however they come") {
    struct Kind {
        dstd::String name;
        Series cells;
    };
    dstd::Vector<Kind> kinds;
    const auto ints = [&](dstd::StringView name, TypeId type, auto least,
                          auto most) {
        const decltype(least) cells[] = {least, most};
        kinds.push_back({dstd::String(name), Series::flat(type, cells, 2)});
    };
    const auto edges = [&]<class T>(dstd::StringView name, TypeId type, T) {
        ints(name, type, std::numeric_limits<T>::min(),
             std::numeric_limits<T>::max());
    };
    edges("Int8", TypeId::Int8, std::int8_t{});
    edges("Int16", TypeId::Int16, std::int16_t{});
    edges("Int32", TypeId::Int32, std::int32_t{});
    edges("Int64", TypeId::Int64, std::int64_t{});
    edges("Uint8", TypeId::Uint8, std::uint8_t{});
    edges("Uint16", TypeId::Uint16, std::uint16_t{});
    edges("Uint32", TypeId::Uint32, std::uint32_t{});
    edges("Uint64", TypeId::Uint64, std::uint64_t{});
    ints("Uint64 below 2^63", TypeId::Uint64, std::uint64_t{1} << 40,
         (std::uint64_t{1} << 63) - 1);
    const double reals[] = {-0.5, 1e300};
    const float halves[] = {-0.5F, 1e30F};
    const std::uint8_t bits[] = {2};
    const std::int32_t days[] = {-3, 3};
    const dstd::String words[] = {"a", "b"};
    kinds.push_back({"Float64", Series::flat_f64(reals, 2)});
    kinds.push_back({"Float32", Series::flat(TypeId::Float32, halves, 2)});
    kinds.push_back({"Bool", Series::flat(TypeId::Bool, bits, 2)});
    kinds.push_back({"Date32", Series::flat(TypeId::Date32, days, 2)});
    kinds.push_back({"String", Series::strings(words)});
    const std::size_t valued = kinds.size();
    for (const TypeId type :
         {TypeId::Int32, TypeId::Int64, TypeId::Uint64, TypeId::Float32,
          TypeId::Float64, TypeId::Bool, TypeId::Date32, TypeId::String})
        kinds.push_back({type_name(type), Series::nulls(type, 2)});
    const std::int64_t rows[] = {1, 2, 3, 4};
    const Series ids = Series::flat_i64(rows, 4);
    // Of values and nulls in `v`.
    const dstd::Vector<GroupAgg> aggs[] = {
        {agg(Agg::First, "v", "f"), agg(Agg::Last, "v", "l"),
         agg(Agg::CountValid, "v", "n")},
        {agg(Agg::Sum, "v", "s"), agg(Agg::Min, "v", "lo"),
         agg(Agg::Max, "v", "hi"), agg(Agg::Mean, "v", "m")},
        {agg(Agg::SetUnion, "v", "set", 1.0)},
        {agg(Agg::BitwiseOr, "v", "or")},
    };
    const SpillDir dir;
    const auto compare = [&](const DataFrame& a, const DataFrame& b,
                             dstd::Span<const GroupAgg> of) {
        auto want = met(a, b, of, Way::InTurn);
        for (const Way way : {Way::Partials, Way::Parts}) {
            CAPTURE(static_cast<int>(way));
            const auto got = met(a, b, of, way);
            CHECK(got.has_value() == want.has_value());
            if (!got || !want) continue;
            for (std::size_t c = 0; c < want->columns.size(); ++c)
                CHECK(got->columns[c].data_type() ==
                      want->columns[c].data_type());
            check_same(*got, *want);
        }
        return want;
    };
    for (std::size_t x = 0; x < kinds.size(); ++x)
        for (std::size_t y = 0; y < kinds.size(); ++y) {
            const Series& first = kinds[x].cells;
            const Series& second = kinds[y].cells;
            INFO(kinds[x].name.c_str()
                 << (x < valued ? "" : " blank") << " then "
                 << kinds[y].name.c_str() << (y < valued ? "" : " blank"));
            for (const auto& of : aggs) {
                // A sum refuses a text column, also one with no value.
                if (&of == aggs + 1 && (first.type() == TypeId::String ||
                                        second.type() == TypeId::String))
                    continue;
                INFO("aggregate " << of.front().out.c_str());
                static_cast<void>(
                    compare(test_types::frame({"k", "v"}, ids.slice(0, 2),
                                              first.share()),
                            test_types::frame({"k", "v"}, ids.slice(2, 2),
                                              second.share()),
                            of));
            }
            const auto keyed = compare(
                test_types::frame({"k", "v"}, first.share(), ids.slice(0, 2)),
                test_types::frame({"k", "v"}, second.share(), ids.slice(2, 2)),
                sums());
            if (!keyed) continue;
            // Each value is still a key, or the double next to it is.
            const Series& keys = keyed->columns.front();
            if (keys.is_json()) continue;
            const auto out = cell_texts(keys);
            for (const Series* const side : {&first, &second}) {
                if (side->null_count() != 0) continue;
                for (const auto& cell : cell_texts(side->cast(keys.type())))
                    CHECK(std::find(out.begin(), out.end(), cell) != out.end());
            }
        }
}

TEST_CASE("a text key with no value joins the floats of a sort") {
    constexpr std::int64_t ROWS = 2 * MIB / sizeof(double);
    const dstd::Vector<double> nan(static_cast<std::size_t>(ROWS),
                                   std::numeric_limits<double>::quiet_NaN());
    const std::int64_t any[] = {7};
    const DataFrame whole = values_of(any, ROWS / 8);
    dstd::Vector<DataFrame> parts;
    parts.push_back(test_types::frame({"k", "v"},
                                      Series::nulls(TypeId::String, ROWS / 8),
                                      whole.columns[1].share()));
    parts.push_back(test_types::frame({"k", "v"},
                                      Series::flat_f64(nan.data(), ROWS),
                                      values_of(any, ROWS).columns[1].share()));
    parts.push_back(whole.share());
    const DataFrame want = groups_of(parts, medians(), false);
    REQUIRE(want.num_rows() == 3);
    const SpillDir dir;
    const Forced forced;
    ops::group_by_probe().max_depth = 0;
    ops::group_by_probe().sort_bytes = 256 << 10;
    const Counts before;
    check_same(groups_of(parts, medians(), true), want);
    CHECK(before.since().sorted > 0);
}

TEST_CASE("a hot key that only a split leaves alone is sorted") {
    constexpr std::int64_t ROWS = 8 * MIB / sizeof(double);
    // Enough other keys that each part of the first split has some.
    dstd::Vector<std::int64_t> keys(4096, 0);
    for (std::size_t i = 0; i < keys.size(); i += 2)
        keys[i] = static_cast<std::int64_t>(i);
    const DataFrame in = values_of(keys, ROWS);
    const SpillDir dir;
    const Counts before;
    Fed run(in, medians(), 2 * MIB);
    ok(run.give_all(in, 65536));
    static_cast<void>(ok(run.op->spill()));
    const std::uint64_t written = before.since().written;
    check_same(ok(run.groups()), answer(in, medians()));
    CHECK(before.since().written > written);
    CHECK(before.since().sorted == 1);
    CHECK(before.since().blobs_read == before.since().blobs_written);
}

TEST_CASE("a median on disk merges the states beside it one time") {
    constexpr std::int64_t ROWS = 16 * MIB / sizeof(double);
    auto own = make_udaf<CountedJoins>();
    REQUIRE(own.has_value());
    dstd::Vector<GroupAgg> aggs = medians();
    aggs.push_back(agg(Agg::Udaf, "k", "u"));
    aggs.back().fn = CountedJoins::NAME;
    const std::int64_t key[] = {7};
    const DataFrame in = values_of(key, ROWS);
    const DataFrame want = answer(in, aggs);
    const SpillDir dir;
    const Counts before;
    Fed run(in, aggs, 4 * MIB);
    ok(run.give_all(in, 65536));
    static_cast<void>(ok(run.op->spill()));
    const auto states = static_cast<std::int64_t>(before.since().written);
    g_combined = 0;
    check_same(ok(run.groups()), want);
    CHECK(before.since().sorted == 1);
    // Each slice of a group past the first one has an empty state.
    CHECK(g_combined <=
          static_cast<std::int64_t>(before.since().blobs_written));
    CHECK(g_combined >= states - 1);
}

TEST_CASE("the values of blobs that are read go to a sort that opens") {
    constexpr std::int64_t ROWS = 8 * MIB / sizeof(double);
    const std::int64_t keys[] = {1, 2, 1};
    const DataFrame in = values_of(keys, ROWS);
    const SpillDir dir;
    const Forced forced;
    ops::group_by_probe().max_depth = 0;
    ops::group_by_probe().sort_bytes = 256 << 10;
    // Pieces far below a batch of blobs, so several are in hand.
    ops::group_by_probe().piece_limit = 16 << 10;
    const Counts before;
    Fed run(in, medians(), 2 * MIB);
    ok(run.give_all(in, 65536));
    check_same(ok(run.groups()), answer(in, medians()));
    // One for each key.
    CHECK(before.since().sorted == 2);
    CHECK(before.since().blobs_read == before.since().blobs_written);
}

TEST_CASE("a group of a list past the budget gives its rows and one warning") {
    constexpr std::int64_t ROWS = 4 * MIB / sizeof(double);
    const std::int64_t key[] = {7};
    const DataFrame in = values_of(key, ROWS);
    const dstd::Vector<GroupAgg> aggs{
        agg(Agg::TopK, "v", "l", static_cast<double>(ROWS), "v")};
    const DataFrame want = answer(in, aggs);
    const dstd::Vector<GroupAgg> whole{
        agg(Agg::ListSorted, "v", "l", 0.0, "v")};
    const DataFrame want_whole = answer(in, whole);
    const SpillDir dir;
    {
        // A query warns one time, and other cases ran in the pool of this one.
        memory::PoolHandle query =
            memory::root_pool().child("query", memory::PoolKind::Results);
        const memory::detail::Scope in_query(*query);
        Fed run(in, aggs, 2 * MIB);
        ok(run.give_all(in, 16384));
        dstd::Optional<DataFrame> got;
        const dstd::String log =
            dftu_utils_test::capture_log({}, [&] { got = ok(run.groups()); });
        check_same(*got, want);
        std::size_t warnings = 0;
        for (std::size_t at = log.find("past the memory budget");
             at != dstd::String::npos;
             at = log.find("past the memory budget", at + 1))
            ++warnings;
        CHECK(warnings == 1);
    }
    Fed run(in, aggs, 2 * MIB);
    ok(run.give_all(in, 16384));
    static_cast<void>(ok(run.op->spill()));
    Fed on_disk(in, whole, 2 * MIB);
    ok(on_disk.give_all(in, 16384));
    static_cast<void>(ok(on_disk.op->spill()));
    dstd::Optional<DataFrame> got;
    {
        const CapGuard guard(cap_with(3 * MIB));
        if (!cap_holds()) return;
        const auto refused = run.groups();
        dftu_utils_test::expect_condition(refused,
                                          dstd::Condition::OutOfMemory);
        // A list with no bound is sorted on disk.
        got = ok(on_disk.groups());
    }
    check_same(*got, want_whole);
}

// One key with a number and a text of each row that no other row has.
static DataFrame one_large_group(std::int64_t rows) {
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(rows), 7);
    dstd::Vector<std::int64_t> at, dur;
    dstd::Vector<double> v;
    dstd::Vector<dstd::String> t;
    for (std::int64_t r = 0; r < rows; ++r) {
        at.push_back(r * 7919 % rows * 10);
        dur.push_back(1 + r % 6);
        v.push_back(static_cast<double>(r * 104729 % 1'000'003) / 4);
        t.push_back(dstd::fmt<"text of {}">(r * 31 % rows));
    }
    return test_types::frame(
        {"k", "at", "dur", "v", "t"}, Series::flat_i64(k.data(), rows),
        Series::flat_i64(at.data(), rows), Series::flat_i64(dur.data(), rows),
        Series::flat_f64(v.data(), rows), Series::strings(t));
}

TEST_CASE("one group of 20 times the budget needs no second copy to leave") {
    constexpr std::int64_t ROWS = 160'000;
    constexpr std::size_t BUDGET = 2 * MIB;
    const DataFrame in = one_large_group(ROWS);
    dstd::Vector<GroupAgg> aggs = medians();
    aggs.push_back(agg(Agg::ListSorted, "t", "list", 0.0, "v"));
    aggs.push_back(agg(Agg::SetUnion, "t", "texts"));
    aggs.push_back(agg(Agg::SetUnion, "at", "times", 1.0));
    aggs.push_back(agg(Agg::Busy, "at", "busy", 0.0, "dur"));
    const DataFrame want = answer(in, aggs);
    const SpillDir dir;
    Fed run(in, aggs, BUDGET);
    const Counts before;
    const std::size_t peak = dftu_utils_test::peak_of([&] {
        ok(run.give_all(in, 16384));
        static_cast<void>(ok(run.op->spill()));
    });
    CHECK(peak <= BUDGET * 5 / 4);
    const Counts did = before.since();
    CHECK(did.sliced == did.written);
    // The states that left were 20 times the budget.
    CHECK(did.written >= 20);
    check_same(ok(run.groups()), want);
}

TEST_CASE("one text longer than the limit of a slice leaves between others") {
    constexpr std::int64_t ROWS = 30'000;
    const DataFrame some = one_large_group(ROWS);
    dstd::Vector<dstd::String> t;
    for (std::int64_t r = 0; r < ROWS; ++r)
        t.push_back(r == ROWS / 2 ? dstd::String(MIB, 'x')
                                  : dstd::fmt<"text {}">(r % 9000));
    const DataFrame in =
        test_types::frame({"k", "v", "t"}, some.columns[0].share(),
                          some.columns[3].share(), Series::strings(t));
    dstd::Vector<GroupAgg> aggs = sums();
    aggs.push_back(agg(Agg::ListSorted, "t", "list", 0.0, "v"));
    aggs.push_back(agg(Agg::SetUnion, "t", "texts"));
    aggs.push_back(agg(Agg::SetUnion, "t", "list_of_texts", 1.0));
    const DataFrame want = answer(in, aggs);
    const SpillDir dir;
    const Forced forced;
    ops::group_by_probe().piece_limit = 64 << 10;
    Fed run(in, aggs, 64 * MIB);
    ok(run.give_all(in, ROWS));
    const Counts before;
    const std::size_t peak = dftu_utils_test::peak_of(
        [&] { static_cast<void>(ok(run.op->spill())); });
    // The long text and its blob, one slot after another.
    CHECK(peak < 3 * MIB);
    CHECK(before.since().slices > 3 * 9);
    check_same(ok(run.groups()), want);
}

TEST_CASE("a column with no slice behind its first row is copied in parts") {
    constexpr std::int64_t ROWS = 1 << 17;
    constexpr std::size_t BUDGET = 8 * MIB;
    const DataFrame in =
        test_types::frame({"k", "v"}, numbers(ROWS, ROWS).columns[0].share(),
                          one_flat_text(ROWS, 1024));
    const SpillDir dir;
    AggSpec count{AggOp::CountValid, 0, "n"};
    const dstd::String names[] = {dstd::String("k")};
    const Series* const keys[] = {&in.columns[0]};
    const Series* const values[] = {&in.columns[1]};
    CHECK(dftu_utils_test::peak_of([&] {
              const DataFrame got = ok(ops::group_columns(
                  keys, values, {count}, names, nullptr, BUDGET));
              CHECK(got.num_rows() == ROWS);
          }) <= 2 * BUDGET);
    Fed run(in, {agg(Agg::CountValid, "v", "n")}, BUDGET);
    Morsel rows;
    rows.rows = ROWS;
    for (const Series& c : in.columns) rows.columns.push_back(c.share());
    CHECK(dftu_utils_test::peak_of([&] {
              static_cast<void>(run.op->take(std::move(rows)));
              ok(run.fold());
          }) <= 2 * BUDGET);
    CHECK(ok(run.groups()).num_rows() == ROWS);
}

TEST_CASE("groups that finalize to more than their state have the room") {
    constexpr std::int64_t GROUPS = 512;
    constexpr std::int64_t EACH = 128;
    constexpr std::int64_t ROWS = GROUPS * EACH;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<double> v;
    dstd::Vector<dstd::String> t;
    for (std::int64_t r = 0; r < ROWS; ++r) {
        k.push_back(r / EACH);
        // Each value of a group is in a bin of its own.
        v.push_back(std::pow(1.0203, static_cast<double>(r % EACH)));
        t.push_back(dstd::String(r % EACH == 0 ? 8192 : 1, 't'));
    }
    const DataFrame in =
        test_types::frame({"k", "v", "t"}, Series::flat_i64(k.data(), ROWS),
                          Series::flat_f64(v.data(), ROWS), Series::strings(t));
    dstd::Vector<GroupAgg> aggs;
    SUBCASE("a histogram") { aggs = {agg(Agg::Hist, "v", "h")}; }
    SUBCASE("two histograms of one sketch") {
        aggs = {agg(Agg::Hist, "v", "h"), agg(Agg::Hist, "v", "h2")};
    }
    SUBCASE("texts of one value") {
        for (int i = 0; i < 6; ++i)
            aggs.push_back(agg(Agg::First, "t", dstd::fmt<"f{}">(i)));
    }
    SUBCASE("sets and lists of the values") {
        aggs = {agg(Agg::SetUnion, "t", "set"),
                agg(Agg::ListSorted, "v", "list", 0.0, "v")};
    }
    SUBCASE("the text of the largest value") {
        aggs = {agg(Agg::ArgMax, "t", "arg", 0.0, "v")};
    }
    SUBCASE("many quantiles of one list of values") {
        for (int i = 0; i < 1025; ++i)
            aggs.push_back(agg(Agg::Quantile, "v", dstd::fmt<"q{}">(i),
                               static_cast<double>(i) / 1024.0));
    }
    const DataFrame want = answer(in, aggs);
    const SpillDir dir;
    // `work` with more and more room, until its groups need no disk.
    using Pieces = dstd::Result<dstd::Vector<DataFrame>>;
    const auto check = [&](const DataFrame& expected, auto&& work) {
        dstd::Optional<dstd::Vector<DataFrame>> got;
        for (std::size_t room = MIB; room <= 128 * MIB && !got;
             room += room / 4) {
            CAPTURE(room);
            Fed run(in, aggs, memory::NO_SPILL_BUDGET);
            run.fold_with_no_write(in);
            const CapGuard guard(cap_with(room));
            if (!cap_holds()) return;
            Pieces made{dstd::Vector<DataFrame>{}};
            const std::size_t peak =
                dftu_utils_test::peak_of([&] { made = work(run); });
            if (!made) {
                CHECK(made.error().is(dstd::Condition::OutOfMemory));
                continue;
            }
            if (run.op->spilled()) continue;
            CHECK(peak <= room);
            got = std::move(*made);
        }
        REQUIRE(got.has_value());
        check_same(Fed::joined(*got), expected);
    };
    check(want.slice(0, GROUPS - 1), [](Fed& run) -> Pieces {
        run.op->close_through(GROUPS - 2);
        if (auto folded = run.fold(); !folded) return folded.error();
        dstd::Vector<DataFrame> closed;
        if (auto groups = run.op->take_closed())
            closed.push_back(std::move(*groups));
        return closed;
    });
    check(want, [](Fed& run) { return run.pieces(); });
}

TEST_CASE("the size of the slices changes no row of a group-by") {
    constexpr std::int64_t ROWS = 96;
    // Most texts are in their cell, and some fill a slice.
    dstd::Vector<std::int64_t> at, k;
    dstd::Vector<double> v, few;
    dstd::Vector<dstd::String> t;
    dstd::Vector<std::uint8_t> has(ROWS / 8, 0);
    std::uint64_t random = 88172645463325252;
    for (std::int64_t r = 0; r < ROWS; ++r) {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        at.push_back(r);
        k.push_back(r * 37 % 48);
        v.push_back(static_cast<double>(random % 1000));
        // The last slice is a large one behind a small one.
        const bool is_large = r + 2 < ROWS ? random % 3 == 0 : r + 1 == ROWS;
        t.push_back(dstd::String(is_large ? 96 << 10 : 1 + r % 9,
                                 static_cast<char>('a' + r % 26)));
        if (r % 16 == 3) has[r / 8] |= static_cast<std::uint8_t>(1U << (r % 8));
    }
    const DataFrame in = test_types::frame(
        {"k", "at", "v", "t", "d.all", "d.few"},
        Series::flat_i64(k.data(), ROWS), Series::flat_i64(at.data(), ROWS),
        Series::flat_f64(v.data(), ROWS), Series::strings(t),
        Series::flat_f64(v.data(), ROWS),
        Series::flat_f64(v.data(), ROWS, has.data()));
    const dstd::Vector<GroupAgg> aggs = {
        agg(Agg::First, "t", "f"), agg(Agg::Sum, "v", "s"),
        agg(Agg::ListSorted, "v", "l", 0.0, "at")};
    dstd::Vector<GroupAgg> sorted = aggs;
    sorted.push_back(agg(Agg::Quantile, "v", "q", 0.5));
    const LazyFrame rows = scan(in, {16});
    const auto windows = [&](std::int64_t every, std::int64_t period) {
        return rows.group_by_dynamic("at", every, period, aggs);
    };
    struct Case {
        const char* name;
        LazyFrame plan;
        bool has_order = true;
    };
    const Case cases[] = {
        {"keys", rows.group_by(by_k(), aggs), false},
        {"windows", windows(2, 2)},
        {"windows of many rows", windows(4, 16)},
        {"windows of one row and all", windows(1, 64)},
        {"dynamic columns",
         rows.group_by(by_k(), aggs, {{AggOp::Sum, 0.0, "s_"}}, DYN), false},
        {"values that are sorted", rows.group_by(by_k(), sorted), false}};
    const SpillDir dir;
    ops::GroupByProbe& probe = ops::group_by_probe();
    const std::size_t admitted = memory::detail::admitted_reservations();
    for (const Case& c : cases) {
        INFO("case " << c.name);
        const LazyFrame plan = c.plan.memory_budget(256 * MIB);
        const DataFrame want = ok(collected(plan, 16));
        for (const bool on_disk : {false, true})
            for (const std::uint64_t piece : {1, 16 << 10, 64 << 10})
                for (const std::uint64_t room : {1, 8 << 10, 100 << 10}) {
                    CAPTURE(on_disk);
                    CAPTURE(piece);
                    CAPTURE(room);
                    const Forced forced;
                    if (on_disk) probe.spill_at = 1;
                    probe.piece_limit = piece;
                    probe.output_room = room;
                    const DataFrame got = ok(collected(plan, 16));
                    if (on_disk && !c.has_order)
                        check_same(by_key(got), by_key(want));
                    else
                        check_same(got, want);
                    const std::uint64_t left = probe.left_bytes;
                    {
                        auto stream = plan.open_cursor();
                        REQUIRE(stream.has_value());
                        const auto first =
                            default_runtime().submit((*stream)->next(1)).get();
                        REQUIRE(first.has_value());
                    }
                    CHECK(probe.left_bytes == left);
                    CHECK(memory::detail::admitted_reservations() == admitted);
                    CHECK(dir.empty());
                }
    }
}

TEST_CASE("an error behind the last small slice comes out") {
    auto reg = make_udaf<NoNegative>();
    REQUIRE(reg.has_value());
    // Only the last window has no value above zero. The first ones make the
    // state larger than what its write takes.
    constexpr std::int64_t ROWS = 16;
    dstd::Vector<std::int64_t> times, values;
    dstd::Vector<dstd::String> texts;
    for (std::int64_t r = 0; r < ROWS; ++r) {
        times.push_back(r);
        values.push_back(r + 1 < ROWS ? 1 : -1);
        texts.emplace_back(r < ROWS / 2 ? 96 << 10 : 1, 'a');
    }
    GroupAgg own = agg(Agg::Udaf, "v", "u");
    own.fn = NoNegative::NAME;
    const LazyFrame plan =
        test_types::frame(
            {"at", "v", "t"}, Series::flat_i64(times.data(), ROWS),
            Series::flat_i64(values.data(), ROWS), Series::strings(texts))
            .lazy()
            .group_by_dynamic("at", 1, 64, {agg(Agg::First, "t", "f"), own});
    const Forced forced;
    ops::group_by_probe().piece_limit = 1;
    ops::group_by_probe().output_room = 1;
    dftu_utils_test::expect_error(collected(plan, 0),
                                  common::ErrorCode::InvalidArgument);
}

TEST_CASE("a small group before a large one leaves with room for both") {
    constexpr std::int64_t LARGE = 1 << 19;
    dstd::Vector<GroupAgg> aggs;
    SUBCASE("quantiles") { aggs = {agg(Agg::Quantile, "v", "q", 0.5)}; }
    SUBCASE("sorted lists") {
        aggs = {agg(Agg::ListSorted, "v", "l", 0.0, "v")};
    }
    SUBCASE("histograms") { aggs = {agg(Agg::Hist, "v", "h")}; }
    SUBCASE("first texts") { aggs = {agg(Agg::First, "t", "f")}; }
    const bool is_long = aggs.front().op == Agg::First;
    const bool is_hist = aggs.front().op == Agg::Hist;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<double> v;
    dstd::Vector<dstd::String> t;
    const std::int64_t sizes[] = {1, LARGE, LARGE / 4};
    for (std::int64_t g = 0; g < 3; ++g)
        for (std::int64_t r = 0; r < (is_long ? 1 : sizes[g]); ++r) {
            k.push_back(g);
            v.push_back(is_hist ? std::pow(1.02, static_cast<double>(r % 9000))
                                : static_cast<double>(r * 7919 % 1'000'003));
            t.push_back(dstd::String(
                is_long ? static_cast<std::size_t>(sizes[g]) * 4 : 1, 't'));
        }
    const auto rows = static_cast<std::int64_t>(k.size());
    const DataFrame in =
        test_types::frame({"k", "v", "t"}, Series::flat_i64(k.data(), rows),
                          Series::flat_f64(v.data(), rows), Series::strings(t));
    const DataFrame want = answer(in, aggs);
    const SpillDir dir;
    const Threads one(1);
    // The room beside the state and the promise of its write.
    bool passed = false;
    for (std::size_t room = MIB / 4; room <= 128 * MIB; room += room / 4) {
        CAPTURE(room);
        Fed run(in, aggs, memory::NO_SPILL_BUDGET);
        ok(run.give_all(in, 65536));
        dstd::Vector<DataFrame> parts;
        dstd::Optional<dstd::Error> failed;
        {
            std::size_t cap = cap_with(run.memory->promise().bytes() + room);
            const CapGuard guard(cap);
            if (!cap_holds()) return;
            while (!failed) {
                auto part = run.op->finish_next();
                if (!part) {
                    failed = part.error();
                } else if (*part) {
                    parts.push_back(std::move(**part));
                    // The reader has memory of its own.
                    cap += 2 * spill::columns_bytes(parts.back().columns);
                    memory::configure(CapGuard::with(cap, cap));
                } else {
                    break;
                }
            }
        }
        // More room never takes an answer away.
        if (failed) {
            INFO(failed->c_str());
            // A state that gives one group in memory gives all of them.
            CHECK((parts.empty() || run.op->spilled()));
            CHECK_FALSE(passed);
            continue;
        }
        passed = true;
        check_same(Fed::joined(parts), want);
        if (!run.op->spilled()) break;
    }
    CHECK(passed);
}

namespace {

// One row for each group, all with `value`.
DataFrame same_value(std::int64_t groups, double value) {
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(groups));
    std::iota(k.begin(), k.end(), std::int64_t{0});
    const dstd::Vector<double> v(k.size(), value);
    return test_types::frame({"k", "v"}, Series::flat_i64(k.data(), groups),
                             Series::flat_f64(v.data(), groups));
}

// The states take no more for `parts`, one batch, than its price.
void check_batch_price(ops::GroupByOp& op, dstd::Span<const DataFrame> parts,
                       std::size_t least) {
    dstd::Vector<Morsel> batch;
    dstd::Vector<std::int64_t> row_base;
    for (const DataFrame& part : parts) {
        batch.push_back(flat_morsel(part.share()));
        row_base.push_back(0);
    }
    const std::uint64_t before = op.held_bytes();
    const std::size_t need = op.need(batch);
    ok(fold_rows(op, batch, row_base));
    const std::uint64_t took = op.held_bytes() - before;
    CHECK(took >= least);
    CHECK(took <= need);
}

}  // namespace

TEST_CASE("the morsels of a batch open the bins of a sketch together") {
    constexpr std::int64_t GROUPS = 2000;
    // The first two bins of a sketch that are this far apart open all others.
    constexpr std::size_t OPEN = DDSketch::MAX_BINS * sizeof(std::uint32_t);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Pct, "v", "p", 0.5)};
    const DataFrame parts[] = {same_value(GROUPS, 1.0),
                               same_value(GROUPS, 1e30)};
    for (const bool has_base : {false, true}) {
        CAPTURE(has_base);
        Fed run(parts[0], aggs, memory::NO_SPILL_BUDGET);
        if (has_base) ok(run.give_all(same_value(GROUPS, 0.0), GROUPS));
        check_batch_price(*run.op, parts, GROUPS * OPEN);
    }
}

TEST_CASE("a partial that becomes the base brings what its groups hold") {
    constexpr std::int64_t GROUPS = 2000;
    constexpr std::size_t OPEN = DDSketch::MAX_BINS * sizeof(std::uint32_t);
    const SpillDir dir;
    const Forced forced;
    const DataFrame first = same_value(GROUPS, 1.0);
    const DataFrame last = same_value(GROUPS, 1e30);
    Fed run(first, {agg(Agg::Pct, "v", "p", 0.5)}, 1024 * MIB);
    const Counts before;
    ops::group_by_probe().refused_merges = 1;
    ok(run.give(first));
    ok(run.give(first));
    ok(run.fold());
    REQUIRE(before.since().partials == 2);
    REQUIRE(before.since().written == 1);
    REQUIRE(run.op->held_bytes() != 0);
    check_batch_price(*run.op, {&last, 1}, GROUPS * OPEN);
}
