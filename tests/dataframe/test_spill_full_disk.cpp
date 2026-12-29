// SPDX-License-Identifier: MIT
// Each step that writes temporary files, on a disk that fills up at any point
// and with files that something else cut: the caller gets the reason and never
// a result with rows missing.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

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
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <disk_room.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <small_files.h>
#include <sys/wait.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::DiskRoom;
using dftu_utils_test::ok;

namespace {

constexpr std::int64_t ROWS = 8'000;
constexpr std::int64_t MORSEL = 200;
constexpr std::uint64_t BUDGET = 32 << 10;

struct SpillDir {
    dstd::TempDir dir;
    dftu_utils_test::ScopedEnv var;
    SpillDir()
        : dir(dftu_utils_test::make_temp_dir("dftu_full_disk_",
                                             dstd::fs::temp_directory())),
          var(common::constants::SPILL_DIR_ENV, dir.path()) {}
    SpillDir(const SpillDir&) = delete;
    SpillDir& operator=(const SpillDir&) = delete;
};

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
             .group_by_dynamic("ts", 1, 200, {GroupAgg{Agg::Sum, "v", "s"}});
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
         return scan(df, budget)
             .slice(ROWS / 2, 16)
             .interval(df.lazy().select({"v", "ts", "end"}), "ts", "ts", "end",
                       {}, false);
     }},
};

dstd::Vector<dstd::String> sorted_rows(dstd::Span<const DataFrame> parts) {
    dstd::Vector<dstd::String> rows;
    for (const DataFrame& part : parts) {
        dstd::Vector<Series> cols;
        for (const Series& c : part.columns) cols.push_back(c.materialize());
        for (std::int64_t r = 0; r < part.num_rows(); ++r) {
            KeyRefusal refusal;
            rows.push_back(row_key(cols, r, refusal));
        }
    }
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

void check_full(const dstd::Error& error, const SpillDir& dir) {
    const dstd::String text(error.message());
    INFO("error " << dstd::StringView(text));
    CHECK(error.is(dstd::Condition::NoSpace));
    CHECK(text.find("No space left on device") != dstd::String::npos);
    CHECK(text.find(dir.dir.path().str()) != dstd::String::npos);
    CHECK(text.find(common::constants::SPILL_DIR_ENV) != dstd::String::npos);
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

TEST_CASE("a forked child leaves the run files of its parent") {
    const SpillDir dir;
    const auto runs = ok(spill::Dir::create());
    const dstd::Path path = runs->run_path(runs->next_run());
    dftu_utils_test::FileOut(path) << "0123456789";
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        runs->remove_run(path);
        ::_exit(0);
    }
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    CHECK(dstd::fs::exists(path).value());
    runs->remove_run(path);
    CHECK_FALSE(dstd::fs::exists(path).value());
}

TEST_CASE("a copy of runs asks for its space part by part") {
    const SpillDir dir;
    const auto sub = ok(common::ScopedSpillSubdir::create("dftu_copy"));
    const dstd::Path from = sub.path() / "from";
    const dstd::Path to = sub.path() / "to";
    const dstd::String bytes(200000, 'x');
    dftu_utils_test::FileOut(from) << bytes;
    dftu_utils_test::FileOut(to) << "0123456789";
    REQUIRE(sub.charge().admit(10, 10).has_value());
    const common::SpillBytes before = common::spill_bytes();
    {
        const dftu_utils_test::ScopedEnv limit(
            common::constants::SPILL_LIMIT_ENV, "150000");
        const auto limited =
            ok(common::ScopedSpillSubdir::create("dftu_copy_limited"));
        const dstd::Path small = limited.path() / "to";
        dftu_utils_test::FileOut(small) << "0123456789";
        const auto copied = spill::append_agg_runs(from, 200000, small, 10);
        REQUIRE_FALSE(copied.has_value());
        CHECK(copied.error().is(dstd::Condition::NoSpace));
        CHECK(ok(dstd::fs::file_size(small)) == 10);
        const common::SpillBytes after = common::spill_bytes();
        // It wrote some parts and gave them back.
        CHECK(after.written > before.written);
        CHECK(after.written < before.written + 200000);
        CHECK(after.live == before.live);
    }
    ok(spill::append_agg_runs(from, 200000, to, 10));
    CHECK(common::spill_bytes().live == before.live + 200000);
    CHECK(ok(dstd::fs::file_size(to)) == 200010);
}

TEST_CASE("a file size limit is an error and not the end of the process") {
    const DataFrame df = input();
    for (const Step& step : STEPS) {
        INFO("step " << step.name);
        const SpillDir dir;
        const LazyFrame plan = step.plan(df, BUDGET);
        const auto got = [&] {
            const dftu_utils_test::SmallFiles small(512);
            // A write past the limit ends the process, as in a tool.
            ::signal(SIGXFSZ, SIG_DFL);
            return run(drain(plan));
        }();
        REQUIRE_FALSE(got.has_value());
        const dstd::String text(got.error().message());
        INFO("error " << dstd::StringView(text));
        CHECK(common::errorcode_of(got.error()) == common::ErrorCode::Io);
        CHECK(text.find("File too large: the limit of this process is 512.0 B; "
                        "raise it with ulimit -f") != dstd::String::npos);
        CHECK(text.find(dir.dir.path().str()) != dstd::String::npos);
        CHECK(dftu_utils_test::list_dir(dir.dir.path()).empty());
        CHECK(run(drain(plan)).has_value());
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
        const int fd = file.file().native_handle();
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

TEST_CASE("a failed write names the directory of its file after a change") {
    const DataFrame df = input();
    const SpillDir used;
    auto run_dir = ok(spill::Dir::create());
    auto writer = ok(spill::Writer::open(run_dir->run_path(0)));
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
