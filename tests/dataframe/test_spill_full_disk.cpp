// SPDX-License-Identifier: MIT
// Each step that writes temporary files, on a disk that fills up at any point
// and with files that something else cut: the caller gets the reason and never
// a result with rows missing.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/disk_room.h>
#include <dataframe/frame_values.h>
#include <dataframe/morsel_stream.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg_spill.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <disk_room.h>
#include <doctest/doctest.h>
#include <file_faults.h>
#include <memory/fresh_process.h>
#include <scoped_env.h>
#include <signal.h>
#include <small_files.h>
#include <spill_folders.h>
#include <sys/wait.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::check_full;
using dftu_utils_test::DiskRoom;
using dftu_utils_test::ok;
using dftu_utils_test::SpillDir;
using dftu_utils_test::SpillFolders;

namespace {

constexpr std::int64_t ROWS = 8'000;
constexpr std::int64_t MORSEL = 200;
constexpr std::uint64_t BUDGET = 32 << 10;

DataFrame input() {
    dstd::Vector<std::int64_t> ts;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<std::int64_t> part;
    dstd::Vector<std::int64_t> end;
    dstd::Vector<double> v;
    dstd::Vector<dstd::String> text;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        ts.push_back(i);
        k.push_back(i * 7919 % ROWS);
        part.push_back(0);
        end.push_back(i + 1000);
        v.push_back(static_cast<double>(i % 997) * 0.5);
        text.push_back(dstd::fmt<"name-{}">(i));
    }
    return test_types::frame(
        {"ts", "k", "part", "end", "v", "text"},
        Series::flat_i64(ts.data(), ROWS), Series::flat_i64(k.data(), ROWS),
        Series::flat_i64(part.data(), ROWS), Series::flat_i64(end.data(), ROWS),
        Series::flat_f64(v.data(), ROWS), Series::strings(text));
}

LazyFrame running_median(const LazyFrame& in) {
    const char* part[] = {"part"};
    const char* order[] = {"ts"};
    dftu_window_spec median{};
    median.func = DFTU_WINDOW_FRAME_QUANTILE;
    median.value = "v";
    median.out = "median";
    median.param.frame = {
        1, DFTU_WINDOW_UNBOUNDED, 0, DFTU_WINDOW_FRAME_ROWS, 0.5, nullptr};
    OpArgs args;
    args.strlist(1, part).strlist(2, order).winlist(3, {&median, 1});
    return in.frame_op("dftu.frame.window", args, {},
                       {"ts", "k", "part", "end", "v", "text", "median"});
}

// The ranges that hold each point, of which each lies in 1000: more than BUDGET
// holds.
LazyFrame interval_join(const LazyFrame& points, const LazyFrame& ranges) {
    return points.interval(ranges.select({"v", "text", "ts", "end"}), "ts",
                           "ts", "end", {}, false);
}

struct Step {
    dstd::StringView name;
    LazyFrame (*plan)(const DataFrame&, std::uint64_t budget);
};

LazyFrame scan(const DataFrame& df, std::uint64_t budget) {
    return df.lazy().memory_budget(budget);
}

const Step STEPS[] = {
    {"sort",
     [](const DataFrame& df, std::uint64_t budget) {
         return scan(df, budget).sort_by("k");
     }},
    {"join",
     [](const DataFrame& df, std::uint64_t budget) {
         return scan(df, budget).join(df.lazy().select({"k", "text"}), {"k"});
     }},
    {"group by",
     [](const DataFrame& df, std::uint64_t budget) {
         return scan(df, budget).group_by("k", {GroupAgg{Agg::Sum, "v", "s"}});
     }},
    {"sliding windows",
     [](const DataFrame& df, std::uint64_t budget) {
         return scan(df, budget)
             .slice(0, ROWS / 4)
             .group_by_dynamic("ts", 1, 1000, {GroupAgg{Agg::Sum, "v", "s"}});
     }},
    {"unique",
     [](const DataFrame& df, std::uint64_t budget) {
         return scan(df, budget).unique({"text"});
     }},
    {"large window partition",
     [](const DataFrame& df, std::uint64_t budget) {
         return running_median(scan(df, budget));
     }},
    {"interval join",
     [](const DataFrame& df, std::uint64_t budget) {
         const LazyFrame all = scan(df, budget);
         return interval_join(all.slice(ROWS / 2, 16), all);
     }},
};

dstd::Vector<dstd::String> rows_of(dstd::Span<const DataFrame> parts) {
    dstd::Vector<dstd::String> rows;
    for (const DataFrame& part : parts) {
        dstd::Vector<Series> cols;
        for (const Series& c : part.columns) cols.push_back(c.materialize());
        for (std::int64_t r = 0; r < part.num_rows(); ++r) {
            KeyRefusal refusal;
            rows.push_back(row_key(cols, r, refusal));
        }
    }
    return rows;
}

dstd::Vector<dstd::String> sorted_rows(dstd::Span<const DataFrame> parts) {
    auto rows = rows_of(parts);
    std::sort(rows.begin(), rows.end());
    return rows;
}

using Morsels = dstd::Vector<DataFrame>;

void cut_files(const SpillDir& dir) {
    for (const auto& e : dftu_utils_test::walk_dir(dir.dir.path()))
        if (e.kind == dstd::fs::FileKind::File)
            REQUIRE(dstd::fs::resize_file(e.path, 0).has_value());
}

// The morsels of `plan`. With `cut`, each file in it is emptied once `after`
// of them came out.
coro::CoroTask<dstd::Result<Morsels>> drain(LazyFrame plan,
                                            const SpillDir* cut = nullptr,
                                            std::size_t after = 0) {
    Morsels out;
    auto stream = plan.stream(MORSEL);
    while (true) {
        auto part = co_await stream.next();
        if (!part) break;
        if (!*part) co_return part->error();
        out.push_back(std::move(**part));
        if (cut != nullptr && out.size() == after) cut_files(*cut);
    }
    co_return out;
}

template <class T>
dstd::Result<T> run(coro::CoroTask<dstd::Result<T>> task) {
    return default_runtime().submit(std::move(task)).get();
}

// Gives `read` a little more room until it works, and returns how often the
// disk was full.
template <class Read>
int fill_disk(const SpillDir& dir, Read&& read) {
    int full_count = 0;
    for (std::int64_t room = 0;; room = room == 0 ? 512 : room * 4) {
        CAPTURE(room);
        REQUIRE(room < std::int64_t{1} << 32);
        const auto got = [&] {
            const DiskRoom guard(room);
            return read();
        }();
        CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
        if (got) return full_count;
        check_full(got.error(), dir);
        ++full_count;
    }
}

// Ends this process with `signal` once a sort gave its first rows, which it
// reads from its run files.
void end_in_a_sort(int signal) {
    // doctest has a handler of its own.
    ::signal(signal, SIG_DFL);
    const DataFrame df = input();
    const auto sort =
        [&](LazyFrame plan) -> coro::CoroTask<dstd::Result<Morsels>> {
        auto stream = plan.stream(MORSEL);
        const auto first = co_await stream.next();
        // No announcement, so the parent takes a kill by its timeout for no
        // success.
        if (!first || !*first || (*first)->num_rows() == 0) ::_exit(2);
        fresh_process::announce();
        ::kill(::getpid(), signal);
        ::pause();
        co_return Morsels();
    };
    run(sort(scan(df, BUDGET).sort_by("k"))).discard();
}

}  // namespace

TEST_CASE("a full disk is the error of each step that spills") {
    const DataFrame df = input();
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        const SpillDir dir;
        const LazyFrame plan = step.plan(df, BUDGET);
        const int full_count = fill_disk(dir, [&] { return run(drain(plan)); });
        CHECK(full_count > 1);
        // The same plan has every row once there is room.
        const auto want =
            sorted_rows(ok(run(drain(step.plan(df, memory::NO_SPILL_BUDGET)))));
        CHECK(sorted_rows(ok(run(drain(plan)))) == want);
    }
}

TEST_CASE("each step that spills goes on in the next folder") {
    const DataFrame df = input();
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        const auto want =
            rows_of(ok(run(drain(step.plan(df, memory::NO_SPILL_BUDGET)))));
        int both_count = 0;
        for (const std::int64_t room : {0, 4 << 10, 16 << 10, 64 << 10}) {
            CAPTURE(room);
            SpillFolders folders;
            folders.first.room = room;
            const std::uint64_t before = common::spill_bytes().live;
            auto got = rows_of(ok(run(drain(step.plan(df, BUDGET)))));
            CHECK(folders.first.refused > 0);
            CHECK(folders.second.writes > 0);
            both_count += folders.first.writes > folders.first.refused;
            if (step.name != "sort") {
                std::sort(got.begin(), got.end());
                auto sorted = want;
                std::sort(sorted.begin(), sorted.end());
                CHECK(got == sorted);
            } else {
                CHECK(got == want);
            }
            CHECK(common::spill_bytes().live == before);
            for (const auto* folder : {&folders.first, &folders.second})
                CHECK(dftu_utils_test::list_dir(folder->path).empty());
        }
        CHECK(both_count > 0);
    }
}

TEST_CASE("each kind of join on disk goes on in the next folder") {
    const DataFrame df = input();
    const DataFrame left = df.slice(0, ROWS / 2);
    const dstd::String names[] = {dstd::String("k"), dstd::String("v")};
    DataFrame right = ok(df.slice(ROWS / 4, ROWS / 2).select(names));
    right.names[1] = dstd::SharedString{"w"};
    for (const JoinHow how :
         {JoinHow::Inner, JoinHow::Left, JoinHow::Right, JoinHow::Outer,
          JoinHow::Semi, JoinHow::Anti, JoinHow::Lookup, JoinHow::Nest}) {
        CAPTURE(static_cast<int>(how));
        const auto joined = [&](std::uint64_t budget) {
            return rows_of(ok(run(drain(left.lazy().memory_budget(budget).join(
                right.lazy(), {"k"}, how)))));
        };
        auto want = joined(memory::NO_SPILL_BUDGET);
        std::sort(want.begin(), want.end());
        int both_count = 0;
        for (const std::int64_t room : {0, 4 << 10, 16 << 10}) {
            CAPTURE(room);
            SpillFolders folders;
            folders.first.room = room;
            const std::uint64_t before = common::spill_bytes().live;
            auto got = joined(BUDGET);
            std::sort(got.begin(), got.end());
            const bool is_same = got == want;
            CHECK(is_same);
            CHECK(folders.first.refused > 0);
            CHECK(folders.second.writes > 0);
            both_count += folders.first.writes > folders.first.refused;
            CHECK(common::spill_bytes().live == before);
            for (const auto* folder : {&folders.first, &folders.second})
                CHECK(dftu_utils_test::list_dir(folder->path).empty());
        }
        CHECK(both_count > 0);
    }
}

TEST_CASE("a step names each folder when all are full") {
    const DataFrame df = input();
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        SpillFolders folders;
        folders.first.room = 0;
        folders.second.room = 0;
        const std::uint64_t before = common::spill_bytes().live;
        const auto got = run(drain(step.plan(df, BUDGET)));
        REQUIRE_FALSE(got.has_value());
        CHECK(got.error().is(dstd::Condition::NoSpace));
        const dstd::String text(got.error().message());
        INFO("error " << dstd::StringView(text));
        for (const auto* folder : {&folders.first, &folders.second}) {
            CHECK(text.find(folder->path.str()) != dstd::String::npos);
            CHECK(dftu_utils_test::list_dir(folder->path).empty());
        }
        CHECK(common::spill_bytes().live == before);
    }
}

TEST_CASE("a step that is dropped half way leaves no file") {
    const DataFrame df = input();
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        SpillFolders folders;
        folders.first.room = 1 << 10;
        const std::uint64_t before = common::spill_bytes().live;
        // Whether the plan had a part left once it wrote to both folders.
        const auto take_some =
            [](LazyFrame plan,
               const SpillFolders& at) -> coro::CoroTask<dstd::Result<bool>> {
            auto stream = plan.stream(MORSEL);
            while (true) {
                auto part = co_await stream.next();
                if (!part) co_return false;
                if (!*part) co_return part->error();
                if (at.second.writes > 0) co_return true;
            }
        };
        CHECK(ok(run(take_some(step.plan(df, BUDGET), folders))));
        CHECK(folders.second.writes > 0);
        CHECK(common::spill_bytes().live == before);
        for (const auto* folder : {&folders.first, &folders.second})
            CHECK(dftu_utils_test::list_dir(folder->path).empty());
    }
}

TEST_CASE("the close of a run that fails is the error of each step") {
    const DataFrame df = input();
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        SpillFolders folders;
        folders.first.close_error = EIO;
        const auto got = run(drain(step.plan(df, BUDGET)));
        REQUIRE_FALSE(got.has_value());
        CHECK(common::errorcode_of(got.error()) == common::ErrorCode::Io);
        CHECK(dstd::StringView(got.error().message())
                  .find(folders.first.path.str()) != dstd::StringView::npos);
    }
}

TEST_CASE("the close of the run of an interval join is its error") {
    const DataFrame df = input();
    // Far apart, so the join writes pages for each of them.
    const dstd::Vector<std::int64_t> ts{2000, 4000, 6000};
    const DataFrame points =
        test_types::frame({"ts"}, Series::flat_i64(ts.data(), 3));
    SpillFolders folders;
    // The sorts of both sides are done once the join writes a page.
    const auto drain_failing =
        [](LazyFrame plan,
           SpillFolders& at) -> coro::CoroTask<dstd::Result<bool>> {
        const std::uint64_t pages =
            lazy_internal::g_interval_pages_written.load();
        auto stream = plan.stream(MORSEL);
        while (true) {
            auto part = co_await stream.next();
            if (!part) co_return true;
            if (!*part) co_return part->error();
            if (lazy_internal::g_interval_pages_written.load() > pages)
                at.first.close_error = EIO;
        }
    };
    const auto got = run(drain_failing(
        interval_join(scan(points, BUDGET), scan(df, BUDGET)), folders));
    REQUIRE_FALSE(got.has_value());
    CHECK(folders.first.close_error == EIO);
    CHECK(common::errorcode_of(got.error()) == common::ErrorCode::Io);
    CHECK(dstd::StringView(got.error().message())
              .find(folders.first.path.str()) != dstd::StringView::npos);
}

TEST_CASE("the spill limit is the error of each step that spills") {
    const DataFrame df = input();
    const auto check = [](const dstd::Error& error, const SpillDir& dir) {
        const dstd::String text(error.message());
        INFO("error " << dstd::StringView(text));
        CHECK(error.is(dstd::Condition::NoSpace));
        CHECK(text.find("DFTRACER_UTILS_SPILL_LIMIT=4KB") !=
              dstd::String::npos);
        CHECK(text.find(dir.dir.path().str()) != dstd::String::npos);
        CHECK(text.find(common::constants::SPILL_DIR_ENV) !=
              dstd::String::npos);
        CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
    };
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        const SpillDir dir;
        const LazyFrame plan = step.plan(df, BUDGET);
        {
            const dftu_utils_test::ScopedEnv limit(
                common::constants::SPILL_LIMIT_ENV, "4KB");
            const auto got = run(drain(plan));
            REQUIRE_FALSE(got.has_value());
            check(got.error(), dir);
            const auto small = ok(run(drain(df.lazy().slice(0, 10))));
            CHECK(sorted_rows(small).size() == 10);
        }
        CHECK(run(drain(plan)).has_value());
    }
    const SpillDir dir;
    const dftu_utils_test::ScopedEnv limit(common::constants::SPILL_LIMIT_ENV,
                                           "4KB");
    const auto whole = run(scan(df, BUDGET).collect(MORSEL));
    REQUIRE_FALSE(whole.has_value());
    check(whole.error(), dir);
}

TEST_CASE("the spill limit stops an aggregation run and a copy of runs") {
    const std::int64_t values[] = {1, 2, 3};
    const Series keys = Series::flat_i64(values, 3);
    const auto spilled = [&](AggSpiller& to) {
        AggStatePtr state = agg_new({AggSpec{AggOp::Count, -1, "n"}});
        ok(agg_accumulate(*state, dstd::Vector<const Series*>{&keys},
                          dstd::Vector<const Series*>{&keys}));
        return to.maybe_spill(state);
    };
    const SpillDir dir;
    std::uint64_t run_bytes = 0;
    {
        AggSpiller one(1);
        CHECK(ok(spilled(one)));
        for (const auto& e : dftu_utils_test::walk_dir(dir.dir.path()))
            if (e.kind == dstd::fs::FileKind::File)
                run_bytes = ok(dstd::fs::file_size(e.path));
        REQUIRE(run_bytes > 0);
    }
    // The runs of more spillers than one keeps files of are copied.
    constexpr std::uint64_t SPILLERS = 17;
    const dftu_utils_test::ScopedEnv limit(
        common::constants::SPILL_LIMIT_ENV,
        dstd::fmt<"{}">(SPILLERS * run_bytes + run_bytes / 2));
    dstd::Vector<AggSpiller> others;
    for (std::uint64_t i = 0; i < SPILLERS; ++i) {
        others.emplace_back(1);
        CHECK(ok(spilled(others.back())));
    }
    {
        AggSpiller past(1);
        CHECK(spilled(past).error().is(dstd::Condition::NoSpace));
    }
    AggSpiller into(1);
    for (std::uint64_t i = 0; i + 1 < SPILLERS; ++i) ok(into.adopt(others[i]));
    const std::uint64_t held = common::spill_bytes().live;
    CHECK(into.adopt(others.back()).error().is(dstd::Condition::NoSpace));
    CHECK(common::spill_bytes().live == held);
    CHECK(into.runs() == SPILLERS - 1);
}

TEST_CASE("the runs of an aggregation go on in the next folder") {
    constexpr std::int64_t GROUPS = 3'000;
    constexpr std::int64_t RUNS = 5;
    const auto folded = [&](std::int64_t first) {
        dstd::Vector<std::int64_t> keys;
        for (std::int64_t i = 0; i < GROUPS; ++i) keys.push_back(first + i);
        const Series k = Series::flat_i64(keys.data(), GROUPS);
        AggStatePtr state = agg_new({AggSpec{AggOp::Count, -1, "n"}});
        ok(agg_accumulate(*state, dstd::Vector<const Series*>{&k},
                          dstd::Vector<const Series*>{&k}));
        return state;
    };
    const auto check = [&](const AggSpiller& spiller, std::int64_t runs) {
        const DataFrame got =
            ok(spiller.drain(*folded(0), dstd::Vector<dstd::String>{"k"}));
        REQUIRE(got.num_rows() == GROUPS + runs);
        std::int64_t wrong = 0;
        for (std::int64_t i = 0; i < GROUPS + runs; ++i) {
            // Run r holds the keys from r on, and the live state those from 0.
            const std::int64_t want = std::min(i, runs) + 1 -
                                      std::max<std::int64_t>(0, i - GROUPS + 1);
            wrong += got.columns[0].data<std::int64_t>()[i] != i ||
                     got.columns[1].data<std::int64_t>()[i] != want;
        }
        CHECK(wrong == 0);
    };
    SpillFolders folders;
    const std::uint64_t before = common::spill_bytes().live;
    {
        AggSpiller spiller(1);
        const auto spill = [&](std::int64_t first) {
            AggStatePtr state = folded(first);
            return spiller.maybe_spill(state);
        };
        CHECK(ok(spill(1)));
        const auto run_bytes =
            static_cast<std::int64_t>(common::spill_bytes().live - before);
        // More than one block of a run.
        REQUIRE(run_bytes > 80 << 10);
        // The third run starts in the first folder and ends in the second.
        folders.first.room = 2 * run_bytes + (70 << 10);
        for (std::int64_t r = 2; r <= RUNS; ++r) CHECK(ok(spill(r)));
        CHECK(folders.first.refused == 1);
        CHECK(folders.second.writes > 0);
        check(spiller, RUNS);

        // A run whose first block fits is undone whole.
        folders.first.room = 0;
        folders.second.room = (RUNS - 2) * run_bytes;
        const std::uint64_t held = common::spill_bytes().live;
        CHECK(spill(RUNS + 1).error().is(dstd::Condition::NoSpace));
        CHECK(common::spill_bytes().live == held);
        CHECK(spiller.runs() == RUNS);
        folders.second.room = -1;
        folders.first.close_error = EIO;
        folders.second.close_error = EIO;
        CHECK(common::errorcode_of(spill(RUNS + 1).error()) ==
              common::ErrorCode::Io);
        CHECK(common::spill_bytes().live == held);
        folders.first.close_error = 0;
        folders.second.close_error = 0;
        CHECK(ok(spill(RUNS + 1)));
        check(spiller, RUNS + 1);
    }
    CHECK(common::spill_bytes().live == before);
    for (const auto* folder : {&folders.first, &folders.second})
        CHECK(dftu_utils_test::list_dir(folder->path).empty());
}

TEST_CASE("a copy of runs that fails after two good blocks leaves no byte") {
    constexpr std::int64_t GROUPS = 12'000;
    constexpr std::int64_t SPILLERS = 16;  // the most that keep their files
    const auto spilled = [](AggSpiller& to, std::int64_t groups) {
        dstd::Vector<std::int64_t> keys;
        for (std::int64_t i = 0; i < groups; ++i) keys.push_back(i);
        const Series k = Series::flat_i64(keys.data(), groups);
        AggStatePtr state = agg_new({AggSpec{AggOp::Count, -1, "n"}});
        ok(agg_accumulate(*state, dstd::Vector<const Series*>{&k},
                          dstd::Vector<const Series*>{&k}));
        CHECK(ok(to.maybe_spill(state)));
    };
    SpillFolders folders;
    AggSpiller into(1);
    for (std::int64_t i = 0; i < SPILLERS; ++i) {
        AggSpiller one(1);
        spilled(one, 1);
        ok(into.adopt(one));
    }
    AggSpiller large(1);
    const std::uint64_t small_bytes = common::spill_bytes().live;
    spilled(large, GROUPS);
    const std::uint64_t held = common::spill_bytes().live;
    REQUIRE(held - small_bytes > 200 << 10);
    folders.first.room = 150 << 10;
    folders.second.room = 0;
    const int writes = folders.first.writes;
    CHECK(into.adopt(large).error().is(dstd::Condition::NoSpace));
    CHECK(folders.first.writes - writes == 3);
    CHECK(common::spill_bytes().live == held);
    CHECK(into.runs() == static_cast<std::size_t>(SPILLERS));
    CHECK(large.runs() == 1);
    // The copy goes on in the next folder.
    folders.second.room = -1;
    ok(into.adopt(large));
    CHECK(common::spill_bytes().live == held);
    const AggStatePtr live = agg_new({AggSpec{AggOp::Count, -1, "n"}});
    const DataFrame got =
        ok(into.drain(*live, dstd::Vector<dstd::String>{"k"}));
    REQUIRE(got.num_rows() == GROUPS);
    CHECK(got.columns[1].data<std::int64_t>()[0] == SPILLERS + 1);
    CHECK(got.columns[1].data<std::int64_t>()[GROUPS - 1] == 1);
}

TEST_CASE("a run asks again whether to compress in its next folder") {
    const DataFrame df = input();
    SpillFolders folders;
    const dftu_utils_test::ScopedEnv off(common::constants::SPILL_COMPRESS_ENV,
                                         "off");
    auto writer = ok(spill::Writer::create());
    const dftu_utils_test::ScopedEnv on(common::constants::SPILL_COMPRESS_ENV,
                                        "on");
    ok(writer.write(df.columns, ROWS));
    folders.first.room = 0;
    // Made for the first folder.
    ok(writer.write(df.columns, ROWS));
    CHECK(folders.second.writes == 1);
    CHECK(writer.max_compressed_bytes() == 0);
    ok(writer.write(df.columns, ROWS));
    CHECK(writer.max_compressed_bytes() > 0);
    ok(writer.close());
    const auto reader = ok(spill::Reader::open(writer.file()));
    const auto want = rows_of({&df, 1});
    for (int i = 0; i < 3; ++i) {
        auto morsel = ok(default_runtime().submit(reader->next(0)).get());
        REQUIRE(morsel);
        DataFrame got;
        got.columns = std::move(morsel->columns);
        CHECK(rows_of({&got, 1}) == want);
    }
}

TEST_CASE("child: spilled data outlives the shutdown" * doctest::skip()) {
    fresh_process::announce();
    const DataFrame df = input();
    const dstd::Path dir = ok(common::spill_dir());
    DataFrame got = ok(run(scan(df, BUDGET).collect(MORSEL)));
    AggSpiller spiller(1);
    const std::int64_t values[] = {1, 2, 3};
    const Series keys = Series::flat_i64(values, 3);
    AggStatePtr state = agg_new({AggSpec{AggOp::Count, -1, "n"}});
    ok(agg_accumulate(*state, dstd::Vector<const Series*>{&keys},
                      dstd::Vector<const Series*>{&keys}));
    REQUIRE(ok(spiller.maybe_spill(state)));
    dstd::shutdown();
    CHECK(sorted_rows({&got, 1}) == sorted_rows({&df, 1}));
    CHECK(
        ok(spiller.drain(*state, dstd::Vector<dstd::String>{"k"})).num_rows() ==
        3);
    got = DataFrame{};
    {
        const AggSpiller gone = std::move(spiller);
    }
    CHECK(dftu_utils_test::list_dir(dir).empty());
    CHECK(common::spill_bytes().live == 0);
}

TEST_CASE("a result and a run outlive the shutdown") {
    const SpillDir dir;
    CHECK(fresh_process::run("child: spilled data outlives*").ok());
    CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
}

TEST_CASE("a forked child leaves the run files of its parent") {
    const SpillDir dir;
    const DataFrame df = input();
    dstd::Optional<spill::Writer> writer = ok(spill::Writer::create());
    ok(writer->write(df.columns, ROWS));
    const dstd::Path path = writer->file()->place(0).part->path;
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        ::alarm(20);
        writer.reset();
        ::_exit(0);
    }
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
    CHECK(dstd::fs::exists(path).value());
    writer.reset();
    CHECK_FALSE(dstd::fs::exists(path).value());
}

TEST_CASE("a copy of runs asks for its space part by part") {
    const SpillDir dir;
    const auto kept = [] {
        return ok(common::SpillFile::create(common::SpillFile::Name::Kept));
    };
    const dstd::SharedPtr<common::SpillFile> from = dstd::to_shared_ptr(kept());
    const auto to = kept();
    const dstd::String bytes(200000, 'x');
    ok(from->append(bytes.data(), bytes.size()));
    ok(to->append("0123456789", 10));
    const common::SpillBytes before = common::spill_bytes();
    {
        const dftu_utils_test::ScopedEnv limit(
            common::constants::SPILL_LIMIT_ENV,
            dstd::fmt<"{}">(before.live + 150000));
        const auto small = kept();
        ok(small->append("0123456789", 10));
        const auto copied = spill::append_agg_runs(from, *small);
        REQUIRE_FALSE(copied.has_value());
        CHECK(copied.error().is(dstd::Condition::NoSpace));
        CHECK(small->size() == 10);
        CHECK(ok(dstd::fs::file_size(small->place(0).part->path)) == 10);
        const common::SpillBytes after = common::spill_bytes();
        // It wrote some parts and gave them back.
        CHECK(after.written > before.written);
        CHECK(after.written < before.written + 200000);
        CHECK(after.live == before.live + 10);
    }
    ok(spill::append_agg_runs(from, *to));
    CHECK(common::spill_bytes().live == before.live + 200000);
    CHECK(ok(dstd::fs::file_size(to->place(0).part->path)) == 200010);
}

TEST_CASE("a file size limit is an error and not the end of the process") {
    const DataFrame df = input();
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        const SpillDir dir;
        const LazyFrame plan = step.plan(df, BUDGET);
        const auto got = [&] {
            // Less than one block.
            const dftu_utils_test::SmallFiles small(16);
            // A write past the limit ends the process, as in a tool.
            ::signal(SIGXFSZ, SIG_DFL);
            return run(drain(plan));
        }();
        REQUIRE_FALSE(got.has_value());
        const dstd::String text(got.error().message());
        INFO("error " << dstd::StringView(text));
        CHECK(common::errorcode_of(got.error()) == common::ErrorCode::Io);
        CHECK(text.find("File too large: the limit of this process is 16.0 B; "
                        "raise it with ulimit -f") != dstd::String::npos);
        CHECK(text.find(dir.dir.path().str()) != dstd::String::npos);
        CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
        const auto want = sorted_rows(ok(run(drain(plan))));
        // Room for each block and not for each file, which goes on in a new
        // one.
        const dftu_utils_test::SmallFiles small(64 << 10);
        CHECK(sorted_rows(ok(run(drain(plan)))) == want);
    }
}

TEST_CASE("interrupted and short writes of a spill change no result") {
    const DataFrame df = input();
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        const SpillDir dir;
        const auto want =
            sorted_rows(ok(run(drain(step.plan(df, memory::NO_SPILL_BUDGET)))));
        dftu_utils_test::CutWrites cut;
        CHECK(sorted_rows(ok(run(drain(step.plan(df, BUDGET))))) == want);
        CHECK(cut.end() > 0);
        CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
    }
}

TEST_CASE("child: SIGTERM ends a sort" * doctest::skip()) {
    end_in_a_sort(SIGTERM);
}

TEST_CASE("child: SIGKILL ends a sort" * doctest::skip()) {
    end_in_a_sort(SIGKILL);
}

TEST_CASE("the next spill removes the files of a killed process") {
    const DataFrame df = input();
    const auto want = sorted_rows({&df, 1});
    for (const bool is_kill : {false, true}) {
        CAPTURE(is_kill);
        const SpillDir dir;
        const auto child = fresh_process::run(
            is_kill ? "child: SIGKILL ends*" : "child: SIGTERM ends*", 60000);
        REQUIRE(child.announced);
        // The macros of macOS cast away a const.
        int status = child.status;
        REQUIRE(WIFSIGNALED(status));
        CHECK(WTERMSIG(status) == (is_kill ? SIGKILL : SIGTERM));
        const auto left = dftu_utils_test::walk_dir(dir.dir.path());
        CHECK(std::any_of(left.begin(), left.end(), [](const auto& entry) {
            return entry.kind == dstd::fs::FileKind::File;
        }));
        const auto got = ok(run(drain(scan(df, BUDGET).sort_by("k"))));
        CHECK(sorted_rows(got) == want);
        CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
    }
}

TEST_CASE("a full disk is the error of a collect past its budget") {
    const DataFrame df = input();
    const SpillDir dir;
    const LazyFrame plan = scan(df, BUDGET);
    CHECK(fill_disk(dir, [&] { return run(plan.collect(MORSEL)); }) > 1);
    CHECK(ok(run(plan.collect(MORSEL))).num_rows() == ROWS);
}

TEST_CASE("a collected frame holds its spill bytes until it is destroyed") {
    const DataFrame df = input();
    const SpillDir dir;
    const LazyFrame plan = scan(df, BUDGET);
    const auto live = [] { return common::spill_bytes().live; };
    const std::uint64_t before = live();
    std::uint64_t bytes = 0;
    {
        const DataFrame got = ok(run(plan.collect(MORSEL)));
        bytes = live() - before;
        REQUIRE(bytes > 0);
    }
    CHECK(live() == before);
    // Each result takes 60% of the limit.
    const dftu_utils_test::ScopedEnv limit(
        common::constants::SPILL_LIMIT_ENV,
        dstd::fmt<"{}">(before + bytes * 10 / 6));
    {
        const DataFrame first = ok(run(plan.collect(MORSEL)));
        const std::uint64_t held = live();
        const auto second = run(plan.collect(MORSEL));
        REQUIRE_FALSE(second.has_value());
        CHECK(second.error().is(dstd::Condition::NoSpace));
        CHECK(live() == held);
        CHECK(first.num_rows() == ROWS);
    }
    CHECK(ok(run(plan.collect(MORSEL))).num_rows() == ROWS);
    CHECK(live() == before);
}

TEST_CASE("a failed part holds only what it wrote while an older one lives") {
    // More than one mapping holds, so the part needs a mapping of its own.
    constexpr std::int64_t MANY = 1 << 20;
    const dstd::Vector<std::int64_t> values(MANY, 7);
    const Series large[] = {Series::flat_i64(values.data(), MANY)};
    const DataFrame df = input();
    const SpillDir dir;
    auto made = ok(common::SpillFile::create());
    common::SpillFile& file = *made;
    spill::PartFile parts(std::move(made));
    const auto older = ok(parts.append(df.columns));
    const std::uint64_t live = common::spill_bytes().live;
    const std::uint64_t size = file.size();
    {
        const DiskRoom none(0);
        CHECK_FALSE(parts.append(df.columns).has_value());
    }
    CHECK(common::spill_bytes().live == live);
    CHECK(file.size() == size);
    {
        // It takes each write and cannot be mapped to read.
        auto closed =
            ok(dstd::File::open(dir.dir.path() / "write_only",
                                {.access = dstd::Access::Write,
                                 .creation = dstd::Creation::AlwaysNew}));
        const int fd = file.place(0).part->file.native_handle();
        const int saved = ::dup(fd);
        REQUIRE(saved >= 0);
        REQUIRE(::dup2(closed.native_handle(), fd) == fd);
        const auto failed = parts.append(large);
        REQUIRE(::dup2(saved, fd) == fd);
        ::close(saved);
        REQUIRE_FALSE(failed.has_value());
        CHECK(
            dstd::StringView(failed.error().message()).find("map a file in") !=
            dstd::StringView::npos);
    }
    CHECK(file.size() - size >= MANY * sizeof(std::int64_t));
    CHECK(common::spill_bytes().live - live == file.size() - size);
    const auto newer = ok(parts.append(large));
    CHECK(newer[0].data<std::int64_t>()[MANY - 1] == 7);
    for (std::int64_t i = 0; i < ROWS; ++i)
        REQUIRE(older[5].string_at(i) == df.columns[5].string_at(i));
}

TEST_CASE("a collect goes on in the next folder and keeps what it needs") {
    const DataFrame df = input();
    dftu_utils_test::SpillFolders folders;
    folders.first.room = 200 << 10;
    const std::uint64_t before = common::spill_bytes().live;
    const auto want = sorted_rows({&df, 1});
    {
        DataFrame got = ok(run(scan(df, BUDGET).collect(MORSEL)));
        CHECK(folders.first.refused == 1);
        CHECK(folders.second.writes > 0);
        CHECK(sorted_rows({&got, 1}) == want);
        const Series last = got.columns[5].slice(ROWS - 1, 1);
        const std::uint64_t held = common::spill_bytes().live - before;
        got = DataFrame{};
        // The part in the first folder is let go, the one in the second not.
        const std::uint64_t left = common::spill_bytes().live - before;
        CHECK(left > 0);
        CHECK(left < held);
        CHECK(last.string_at(0) == df.columns[5].string_at(ROWS - 1));
    }
    CHECK(common::spill_bytes().live == before);
}

TEST_CASE("parts of a frame are right after a refused one") {
    const DataFrame df = input();
    dftu_utils_test::SpillFolders folders;
    auto parts = ok(spill::PartFile::create());
    const auto first = ok(parts->append(df.columns));
    folders.first.room = 0;
    folders.second.room = 0;
    CHECK_FALSE(parts->append(df.columns).has_value());
    folders.first.room = -1;
    const auto second = ok(parts->append(df.columns));
    folders.first.room = 0;
    folders.second.room = -1;
    const auto third = ok(parts->append(df.columns));
    for (const auto* cols : {&first, &second, &third})
        for (std::int64_t i = 0; i < ROWS; ++i) {
            REQUIRE((*cols)[0].data<std::int64_t>()[i] == i);
            REQUIRE((*cols)[5].string_at(i) == df.columns[5].string_at(i));
        }
}

TEST_CASE("a failed write names the directory of its file after a change") {
    const DataFrame df = input();
    const SpillDir used;
    auto writer = ok(spill::Writer::create());
    auto parts = ok(spill::PartFile::create());
    const SpillDir later;
    const DiskRoom none(0);
    const auto wrote = writer.write(df.columns, ROWS);
    REQUIRE_FALSE(wrote.has_value());
    check_full(wrote.error(), used);
    const auto added = parts->append(df.columns);
    REQUIRE_FALSE(added.has_value());
    check_full(added.error(), used);
}

TEST_CASE("files emptied by something else never lose rows without an error") {
    const DataFrame df = input();
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        const SpillDir dir;
        const LazyFrame plan = step.plan(df, BUDGET);
        const auto want = sorted_rows(ok(run(drain(plan))));
        int error_count = 0;
        // A cut that comes too late to matter leaves every row.
        for (const std::size_t after : {1, 4, 16, 28}) {
            CAPTURE(after);
            const auto got = run(drain(plan, &dir, after));
            CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
            if (got) {
                CHECK(sorted_rows(*got) == want);
            } else {
                // A file emptied while it is written gets a hole of zeros.
                const auto code = common::errorcode_of(got.error());
                CHECK((code == common::ErrorCode::Io ||
                       code == common::ErrorCode::Parse));
                ++error_count;
            }
        }
        CHECK(error_count > 0);
    }
}
