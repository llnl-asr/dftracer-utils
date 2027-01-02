// SPDX-License-Identifier: MIT
// A group too large for the budget that no split makes smaller: the points of
// its intervals and the values of its quantiles go to a sort on disk, with keys
// and with none, and the rows are those of a run in memory.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dataframe/group_by_runs.h>
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <spill_folders.h>
#include <sys/wait.h>
#include <task_result.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::group_runs;
using dftu_utils_test::ok;

namespace {

constexpr std::uint64_t SMALL = 64 << 10;
constexpr std::int64_t HOT_ROWS = 60'000;
constexpr std::int64_t SMALL_GROUPS = 50;

// Key 0 has `hot` rows in no order, and then come `groups` small groups, one of
// them with the null key. Each third small group has no interval at all.
// Intervals overlap, and many end where others start.
DataFrame intervals(std::int64_t hot, std::int64_t groups) {
    const std::int64_t rows = hot + groups * 7;
    dstd::Vector<std::int64_t> k, at, dur, late;
    dstd::Vector<double> v;
    dstd::Vector<bool> has_key, has_time;
    for (std::int64_t i = 0; i < rows; ++i) {
        // The small groups are spread over the rows of the hot one.
        const std::int64_t r = i * 7919 % rows;
        const std::int64_t g = r < hot ? 0 : 1 + (r - hot) % groups;
        k.push_back(g);
        has_key.push_back(g != 1);
        has_time.push_back(g == 0 || g % 3 != 0);
        at.push_back(r * 10);
        dur.push_back(r % 5 == 0 ? 10 : r * 31 % 97);
        late.push_back(r / 50 * 1000);
        v.push_back(static_cast<double>(r * 104'729 % 1'000'003) / 4);
    }
    return test_types::frame(
        {"k", "at", "dur", "late", "v"},
        test_types::i64s(k, test_types::bits_of(has_key)),
        test_types::i64s(at, test_types::bits_of(has_time)),
        test_types::i64s(dur), test_types::i64s(late), test_types::f64s(v));
}

dstd::Vector<GroupAgg> busy_family() {
    return {agg(Agg::Busy, "at", "busy", 0.0, "dur"),
            agg(Agg::Concurrency, "at", "conc", 0.0, "dur"),
            agg(Agg::Utilization, "at", "util", 0.0, "dur"),
            agg(Agg::Active, "at", "active", 0.0, "dur"),
            // A slot of its own, and one that few times share.
            agg(Agg::Busy, "late", "late", 0.0, "dur"),
            agg(Agg::Active, "at", "coarse", 64.0, "dur")};
}

dstd::Vector<GroupAgg> medians() {
    return {agg(Agg::Quantile, "v", "median", 0.5),
            agg(Agg::Quantile, "dur", "p90", 0.9)};
}

dstd::Vector<GroupAgg> all_kinds() {
    dstd::Vector<GroupAgg> out{agg(Agg::Sum, "v", "sum"),
                               agg(Agg::Count, "", "n")};
    for (GroupAgg& a : busy_family()) out.push_back(std::move(a));
    for (GroupAgg& a : medians()) out.push_back(std::move(a));
    out.push_back(agg(Agg::Min, "at", "first"));
    return out;
}

// A part never splits, and its sort has the least room that it can go with.
struct OneLevel : Forced {
    explicit OneLevel(std::uint64_t sort_bytes = 1) {
        ops::group_by_probe().max_depth = 0;
        ops::group_by_probe().sort_bytes = sort_bytes;
    }
};

// The groups of a plan in the order of their keys.
dstd::Result<DataFrame> run(const DataFrame& in,
                            dstd::Span<const dstd::String> keys,
                            dstd::Vector<GroupAgg> aggs, std::uint64_t budget) {
    const LazyFrame rows = scan(in, {4096});
    dstd::Vector<dstd::String> by(keys.begin(), keys.end());
    auto got = collected(
        rows.group_by(std::move(by), std::move(aggs)).memory_budget(budget),
        4096);
    if (!got || keys.empty()) return got;
    return by_key(*got);
}

DataFrame in_memory(const DataFrame& in, dstd::Span<const dstd::String> keys,
                    dstd::Span<const GroupAgg> aggs) {
    return keys.empty() ? ok(in.reduce(aggs))
                        : by_key(ok(in.group_by(keys, aggs)));
}

const dstd::Vector<dstd::String> NO_KEYS{};

// Sets the budget of the process for the operations on whole tables.
struct ProcessBudget : ConfigGuard {
    explicit ProcessBudget(std::size_t budget)
        : ConfigGuard(CapGuard::with(0, budget)) {}
};

// Busy time and medians of `in` where each value is an expression.
dstd::Result<DataFrame> computed(const DataFrame& in) {
    dstd::Vector<AggExprSpec> specs;
    const Expr at = col(1) + lit(std::int64_t{5});
    const Expr dur = col(2) + lit(std::int64_t{1});
    for (const AggOp op : {AggOp::Busy, AggOp::Active, AggOp::Concurrency}) {
        AggExprSpec spec;
        spec.op = op;
        spec.value = at;
        spec.by = dur;
        spec.out = dstd::fmt<"o{}">(specs.size());
        specs.push_back(std::move(spec));
    }
    specs.push_back(ok(agg_quantile(col(4) * lit(2.0), 0.5)));
    return group_agg_expr(dstd::Span<const Expr>{}, specs,
                          lazy_internal::column_ptrs(in.columns), {});
}

}  // namespace

TEST_CASE("the time of intervals of one large group is swept from disk") {
    const DataFrame in = intervals(HOT_ROWS / 3, SMALL_GROUPS);
    const SpillDir dir;
    const OneLevel forced;
    dstd::Vector<dstd::Vector<GroupAgg>> shapes{medians(), all_kinds()};
    for (const GroupAgg& a : busy_family()) shapes.push_back({a});
    for (const auto& aggs : shapes)
        for (const dstd::Vector<dstd::String>& keys : {by_k(), NO_KEYS}) {
            CAPTURE(aggs.front().out);
            CAPTURE(keys.size());
            const Counts before;
            check_same(ok(run(in, keys, aggs, SMALL)),
                       in_memory(in, keys, aggs));
            CHECK(before.since().sorted > 0);
            CHECK(before.since().sort_runs > 2);
            CHECK(dir.empty());
        }
}

TEST_CASE("a reduction of a table in memory goes to disk past the budget") {
    const DataFrame in = intervals(HOT_ROWS, SMALL_GROUPS);
    const DataFrame want = ok(in.reduce(all_kinds()));
    const DataFrame want_computed = ok(computed(in));
    const SpillDir dir;
    const ProcessBudget guard(MIB);
    const Counts before;
    check_same(ok(in.reduce(all_kinds())), want);
    CHECK(before.since().sorted == 1);
    check_same(ok(computed(in)), want_computed);
    CHECK(before.since().sorted == 2);
    CHECK(dir.empty());
    // The state of these is as large on disk.
    const Counts again;
    static_cast<void>(ok(in.reduce(dstd::Vector<GroupAgg>{
        agg(Agg::Sum, "v", "s"), agg(Agg::SetUnion, "v", "set")})));
    CHECK(again.since().runs == 0);
}

TEST_CASE("a fold that memory refuses goes to disk") {
    const DataFrame in = intervals(150'000, 1);
    const SpillDir dir;
    for (const dstd::Vector<dstd::String>& keys : {by_k(), NO_KEYS}) {
        CAPTURE(keys.size());
        const DataFrame want = in_memory(in, keys, all_kinds());
        const CapGuard guard(cap_with(6 * MIB));
        if (!cap_holds()) return;
        const Counts before;
        check_same(in_memory(in, keys, all_kinds()), want);
        CHECK(before.since().sorted == 1);
        CHECK(dir.empty());
    }
}

TEST_CASE("a large busy group with a key goes to disk past the budget") {
    const DataFrame in = intervals(HOT_ROWS, SMALL_GROUPS);
    const dstd::Vector<GroupAgg> aggs = busy_family();
    const DataFrame want = ok(in.group_by(by_k(), aggs));
    const SpillDir dir;
    const ProcessBudget guard(MIB);
    const Counts before;
    check_same(ok(in.group_by(by_k(), aggs)), want);
    CHECK(before.since().sorted > 0);
}

TEST_CASE("groups of intervals that fit open no sort") {
    const DataFrame in = intervals(0, 300);
    const SpillDir dir;
    const Forced forced;
    ops::group_by_probe().spill_at = ops::GroupByProbe::EVERY;
    for (const dstd::Vector<dstd::String>& keys : {by_k(), NO_KEYS}) {
        const Counts before;
        check_same(ok(run(in, keys, all_kinds(), 4 * MIB)),
                   in_memory(in, keys, all_kinds()));
        CHECK(before.since().written > 0);
        CHECK(before.since().sorted == 0);
    }
}

TEST_CASE("one busy group of 20 times the budget keeps to it until it leaves") {
    constexpr std::size_t BUDGET = 1 * MIB;
    constexpr std::int64_t ROWS = 200'000;
    constexpr std::int64_t MORSEL = 4096;
    const DataFrame in = intervals(ROWS - 7, 1);
    for (const bool has_median : {false, true}) {
        CAPTURE(has_median);
        // The points alone take 48 bytes a row, and twice that in a table.
        const dstd::Vector<GroupAgg> aggs =
            has_median ? all_kinds() : busy_family();
        const DataFrame want = in_memory(in, NO_KEYS, aggs);
        const SpillDir dir;
        std::size_t start = 0;
        dstd::Optional<dftu_utils_test::PeakSampler> sampler;
        const LazyFrame plan = scan(in, {MORSEL},
                                    [&](std::int64_t i) -> dstd::Result<void> {
                                        if (i == 0) {
                                            start = dftu_utils_test::live();
                                            sampler.emplace();
                                        }
                                        return {};
                                    })
                                   .group_by(NO_KEYS, aggs)
                                   .memory_budget(BUDGET);
        const Counts before;
        const DataFrame got = ok(collected(plan, MORSEL));
        const std::size_t most = sampler->stop() - start;
        CAPTURE(most);
        CHECK(most <= BUDGET * 5 / 4);
        CHECK(before.since().sorted == 1);
        check_same(got, want);
    }
}

TEST_CASE("blobs that come after a sort has begun change no answer") {
    constexpr std::int64_t N = 20'000;
    const auto rows_from = [](std::int64_t first, std::int64_t key,
                              Series keys) {
        dstd::Vector<std::int64_t> at, dur;
        for (std::int64_t i = first; i < first + N; ++i) {
            at.push_back(i * 7919 % (4 * N) * 3);
            dur.push_back(1 + (i + key) % 11);
        }
        const Series v = test_types::i64s(dur);
        return test_types::frame({"k", "at", "dur", "v"}, std::move(keys),
                                 test_types::i64s(at), v.share(), v.share());
    };
    enum class Late { NewGroup, WideKey, JsonKey, FloatValue };
    const SpillDir dir;
    for (const Late late :
         {Late::NewGroup, Late::WideKey, Late::JsonKey, Late::FloatValue}) {
        CAPTURE(static_cast<int>(late));
        dstd::Vector<std::int32_t> ones(N, 1);
        const DataFrame early = rows_from(
            0, 1, test_types::make_fixed<std::int32_t>(TypeId::Int32, ones));
        const auto late_keys = [&]() -> Series {
            if (late == Late::JsonKey)
                return Series::strings(dstd::Vector<dstd::StringView>(
                                           static_cast<std::size_t>(N), "1"))
                    .as_json();
            return test_types::i64s(dstd::Vector<std::int64_t>(
                static_cast<std::size_t>(N), late == Late::NewGroup ? 2 : 1));
        };
        DataFrame then = rows_from(N, 2, late_keys());
        if (late == Late::FloatValue)
            then.columns[3] = then.columns[3].cast(TypeId::Float64);
        const auto rows_of = [&](bool spills) {
            dstd::Vector<GroupAgg> aggs{
                agg(Agg::Busy, "at", "busy", 0.0, "dur"),
                agg(Agg::Active, "at", "active", 0.0, "dur"),
                agg(Agg::Quantile, "v", "median", 0.5)};
            const auto op =
                group_op(early, std::move(aggs), spills ? SMALL : 64 * MIB);
            std::int64_t at = 0;
            for (const DataFrame* part : {&early, &std::as_const(then)}) {
                const Morsel m = flat_morsel(part->share());
                ok(fold_rows(*op, {&m, 1}, {&at, 1}));
                at += N;
                if (spills) static_cast<void>(ok(op->spill()));
            }
            dstd::Vector<dstd::String> rows;
            while (const auto part = ok(op->finish_next()))
                for (std::int64_t r = 0; r < part->num_rows(); ++r)
                    rows.push_back(dstd::fmt<"{} {} {} {}">(
                        late == Late::JsonKey
                            ? dstd::String(part->columns[0].string_at(r))
                            : dstd::fmt<"{}">(part->columns[0]
                                                  .cast(TypeId::Int64)
                                                  .data<std::int64_t>()[r]),
                        part->column("busy").data<double>()[r],
                        part->column("active").data<double>()[r],
                        part->column("median").data<double>()[r]));
            std::sort(rows.begin(), rows.end());
            return rows;
        };
        const auto want = rows_of(false);
        const OneLevel forced;
        const Counts before;
        CHECK(rows_of(true) == want);
        CHECK(before.since().sorted > 0);
    }
}

TEST_CASE("lists of integers and lists of floats do not meet in a sort") {
    constexpr std::int64_t N = 100'000;
    dstd::Vector<std::int64_t> starts, ones(N, 1);
    for (std::int64_t i = 0; i <= N; ++i) starts.push_back(i);
    const Series items = test_types::i64s(ones);
    const auto rows_of = [&](const Series& item) {
        return test_types::frame(
            {"k", "v", "l"}, test_types::i64s(ones), test_types::i64s(ones),
            test_types::make_large_list(starts, item.share()));
    };
    const DataFrame ints = rows_of(items);
    const DataFrame floats = rows_of(items.cast(TypeId::Float64));
    const SpillDir dir;
    const OneLevel forced;
    const auto fails = [&](const DataFrame& last, bool spills) {
        const auto op = group_op(ints,
                                 {agg(Agg::SetUnion, "l", "set", 1.0),
                                  agg(Agg::Busy, "v", "busy", 0.0, "v"),
                                  agg(Agg::Quantile, "v", "median", 0.5)},
                                 spills ? SMALL : 64 * MIB);
        std::int64_t at = 0;
        for (const DataFrame* part : {&ints, &last}) {
            const Morsel m = flat_morsel(part->share());
            if (!fold_rows(*op, {&m, 1}, {&at, 1})) return true;
            at += N;
            if (spills && !op->spill().has_value()) return true;
        }
        while (true) {
            const auto part = op->finish_next();
            if (!part) return true;
            if (!*part) return false;
        }
    };
    for (const bool spills : {false, true}) {
        CAPTURE(spills);
        const Counts before;
        CHECK_FALSE(fails(ints, spills));
        CHECK(before.since().sorted == (spills ? 1 : 0));
        CHECK(fails(floats, spills));
    }
}

TEST_CASE("each request for room of a sort that is refused ends well") {
    const DataFrame in = intervals(1'500, 3);
    const SpillDir dir;
    const OneLevel forced;
    for (const dstd::Vector<dstd::String>& keys : {by_k(), NO_KEYS}) {
        const DataFrame want = in_memory(in, keys, all_kinds());
        int refused = 0;
        int sorted = 0;
        for (int nth = 1;; ++nth) {
            CAPTURE(nth);
            const Counts before;
            g_refused_ask = nth;
            const auto got = run(in, keys, all_kinds(), SMALL);
            const bool is_past = g_refused_ask.exchange(0) != 0;
            sorted += before.since().sorted > 0;
            CHECK(dir.empty());
            if (got)
                check_same(*got, want);
            else {
                ++refused;
                CHECK(got.error().is(dstd::Condition::OutOfMemory));
                CHECK(dstd::StringView(got.error().c_str())
                          .starts_with("group_by: no memory for "));
            }
            if (is_past) break;
        }
        CAPTURE(refused);
        CHECK(sorted > 0);
    }
}

TEST_CASE("a sort under a hard limit gives the rows or a clear error") {
    const DataFrame in = intervals(40'000, 3);
    const DataFrame want = in_memory(in, by_k(), all_kinds());
    const SpillDir dir;
    const OneLevel forced(MIB);
    bool has_rows = false;
    for (const std::size_t room : {MIB / 4, MIB, 2 * MIB, 8 * MIB}) {
        CAPTURE(room);
        const auto op = group_op(in, all_kinds(), 2 * MIB);
        const Morsel m = flat_morsel(in.share());
        const std::int64_t at = 0;
        ok(fold_rows(*op, {&m, 1}, {&at, 1}));
        static_cast<void>(ok(op->spill()));
        const CapGuard guard(cap_with(room));
        if (!cap_holds()) return;
        dstd::Vector<DataFrame> parts;
        dstd::Optional<dstd::Error> failed;
        while (!failed) {
            auto part = op->finish_next();
            if (!part)
                failed = part.error();
            else if (*part)
                parts.push_back(std::move(**part));
            else
                break;
        }
        has_rows = !failed;
        if (failed) {
            CHECK(failed->is(dstd::Condition::OutOfMemory));
            continue;
        }
        dstd::Vector<const DataFrame*> all;
        for (const DataFrame& part : parts) all.push_back(&part);
        check_same(by_key(ok(concat(all))), want);
    }
    CHECK(has_rows);
}

TEST_CASE("a sort of intervals with no disk is an error and leaves no file") {
    const DataFrame in = intervals(HOT_ROWS, 3);
    const DataFrame want = in_memory(in, NO_KEYS, all_kinds());
    const OneLevel forced;
    dftu_utils_test::SpillFolders folders;
    // A full folder sends the files to the next one.
    folders.first.room = 16 << 10;
    check_same(ok(run(in, NO_KEYS, all_kinds(), SMALL)), want);
    CHECK(folders.first.refused > 0);
    folders.second.error = EIO;
    for (const bool fails_in_sort : {false, true}) {
        CAPTURE(fails_in_sort);
        const Counts before;
        folders.second.room = fails_in_sort ? -1 : 0;
        folders.on_create = [&] {
            if (before.since().sorted > 0) folders.second.room = 0;
        };
        const auto got = run(in, NO_KEYS, all_kinds(), SMALL);
        REQUIRE_FALSE(got.has_value());
        dftu_utils_test::expect_error(got, common::ErrorCode::Io);
        CHECK(before.since().sorted == (fails_in_sort ? 1 : 0));
        for (const auto* folder : {&folders.first, &folders.second})
            CHECK(dftu_utils_test::list_dir(folder->path).empty());
    }
}

TEST_CASE("two queries that sort at once give their own rows") {
    const DataFrame in = intervals(HOT_ROWS, SMALL_GROUPS);
    const DataFrame want = in_memory(in, by_k(), all_kinds());
    const DataFrame whole = in_memory(in, NO_KEYS, all_kinds());
    const SpillDir dir;
    const OneLevel forced;
    dstd::Optional<DataFrame> got;
    dstd::Thread other([&] { got = ok(run(in, by_k(), all_kinds(), SMALL)); });
    const DataFrame mine = ok(run(in, NO_KEYS, all_kinds(), SMALL));
    other.join();
    check_same(mine, whole);
    REQUIRE(got.has_value());
    check_same(*got, want);
    CHECK(dir.empty());
}

TEST_CASE("a forked child leaves the sort of its parent as it is") {
    const DataFrame in = intervals(HOT_ROWS, 3);
    const DataFrame want = in_memory(in, by_k(), all_kinds());
    const SpillDir dir;
    const OneLevel forced;
    auto op = group_op(in, all_kinds(), SMALL);
    const Morsel m = flat_morsel(in.share());
    const std::int64_t at = 0;
    ok(fold_rows(*op, {&m, 1}, {&at, 1}));
    static_cast<void>(ok(op->spill()));
    dstd::Vector<DataFrame> parts;
    parts.push_back(std::move(*ok(op->finish_next(1))));
    CHECK_FALSE(dir.empty());
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        op.reset();
        ::_exit(0);
    }
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    CHECK(status == 0);
    while (auto part = ok(op->finish_next())) parts.push_back(std::move(*part));
    dstd::Vector<const DataFrame*> all;
    for (const DataFrame& part : parts) all.push_back(&part);
    check_same(by_key(ok(concat(all))), want);
    op.reset();
    CHECK(dir.empty());
}
