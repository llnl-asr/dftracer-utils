// SPDX-License-Identifier: MIT
// A plan with a step that needs the types of its columns reads the catalog of
// each file once, before its first row, and no other plan reads one.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/trace_index_helpers.h>
#include <trace/views/test_view_common.h>

#include <atomic>
#include <cstdint>
#include <limits>

using namespace dftracer::utils;
using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::views;
using dataframe::LazyFrame;
using dataframe::TypeId;
using dftu_utils_test::TestEnvironment;
using views::detail::ScanPlan;

namespace {

constexpr std::uint64_t ROWS = 400;

// `args.v` is an integer, but `last` in the last of ROWS rows.
dstd::String body_of(std::uint64_t rows, dstd::StringView last = "0.5") {
    dstd::String body = "[\n";
    for (std::uint64_t i = 0; i < rows; ++i)
        dstd::fmt_append<
            "{\"ph\":1,\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,\"tid\":"
            "1,\"dur\":5,\"ts\":{},\"args\":{\"r\":{},\"v\":{}}}\n">(
            body, i, i, i + 1 == ROWS ? last : "7");
    return body;
}

// A plan over `gz` that counts the events its scans read.
dstd::SharedPtr<views::detail::ViewPlan> counted(dstd::PathView gz,
                                                 dstd::PathView index) {
    auto plan = dstd::make_shared<views::detail::ViewPlan>(
        *views::detail::scan::from_file(dstd::Path(gz), dstd::Path(index)));
    plan->scan_counter = dstd::make_shared<ScanCounter>();
    return plan;
}

std::uint64_t taken(const ScanPlan& plan) {
    return plan->scan_counter->events_scanned.exchange(0);
}

LazyFrame fields(const ScanPlan& plan) {
    return views::detail::scan::collect(
        views::detail::scan::select(plan, {"args.r", "args.v"}));
}

TypeId type_of(const dataframe::DataFrame& f, dstd::StringView name) {
    const std::int64_t at = f.column_index(name);
    return at < 0 ? TypeId::Unknown
                  : f.columns[static_cast<std::size_t>(at)].type();
}

struct Trace {
    dstd::StringView last = "0.5";
    TestEnvironment env{10};
    dstd::Path gz = trace_index_helpers::write_multimember_gz(
        env.dir(), "t.pfw", body_of(ROWS, last), 4096);
    dstd::Path index = dstd::PathView(env.dir()) / "idx";
    dstd::SharedPtr<views::detail::ViewPlan> plan = counted(gz, index);
};

}  // namespace

TEST_CASE("a plan that passes its blocks asks for no type") {
    const auto check = [](dstd::StringView name, auto make) {
        CAPTURE(name);
        Trace t;
        test_view_common::run(make(fields(t.plan)).collect());
        CHECK(taken(t.plan) < 2 * ROWS);
    };
    check("select", [](LazyFrame z) { return z; });
    check("rename", [](LazyFrame z) { return z.rename({"r", "v"}); });
    check("head", [](LazyFrame z) { return z.head(3); });
    check("sort of a head",
          [](LazyFrame z) { return z.head(3).sort_by("args.v"); });
    check("filter of the scan", [](LazyFrame z) {
        return z.filter(dataframe::col(1) > std::int64_t{1});
    });
}

TEST_CASE("the types of a file are read once") {
    Trace t;
    for (const std::uint64_t scans : {2, 1, 1}) {
        const auto out =
            test_view_common::run(fields(t.plan).sort_by("args.v").collect());
        CHECK(out.num_rows() == ROWS);
        CHECK(type_of(out, "args.v") == TypeId::Float64);
        CHECK(taken(t.plan) == scans * ROWS);
    }
    // One plan reads the file on two sides.
    Trace own;
    const LazyFrame side = fields(own.plan);
    test_view_common::run(
        side.join(side.rename({"r", "v"}), {"args.v"}, {"v"}).collect());
    CHECK(taken(own.plan) == 2 * ROWS);
}

TEST_CASE("a stream that is dropped before its first row reads nothing") {
    Trace t;
    {
        auto rows = fields(t.plan).sort_by("args.v").stream();
    }
    CHECK(taken(t.plan) == 0);
}

TEST_CASE("a cursor reads the types at its first pull") {
    Trace t;
    const auto cursor =
        dftu_utils_test::ok(fields(t.plan).sort_by("args.v").open_cursor());
    CHECK(taken(t.plan) == 0);
    std::int64_t rows = 0;
    for (;;) {
        const auto m = test_view_common::run(cursor->next(64));
        if (!m) break;
        rows += m->rows;
        CHECK(m->columns.back().type() == TypeId::Float64);
    }
    CHECK(rows == ROWS);
    CHECK(taken(t.plan) == 2 * ROWS);
}

TEST_CASE("a slice with no end is no limit") {
    Trace t;
    const auto out = test_view_common::run(
        fields(t.plan)
            .slice(1, std::numeric_limits<std::int64_t>::max())
            .sort_by("args.v")
            .collect());
    CHECK(out.num_rows() == ROWS - 1);
    CHECK(taken(t.plan) == 2 * ROWS);
}

TEST_CASE("a side that a limit leaves out is asked for no type") {
    Trace left, right;
    const auto out = test_view_common::run(fields(left.plan)
                                               .concat(fields(right.plan))
                                               .head(1)
                                               .sort_by("args.v")
                                               .collect());
    CHECK(out.num_rows() == 1);
    CHECK(taken(right.plan) == 0);
}

TEST_CASE("an analyzed plan reads the types that its run reads") {
    const std::int64_t row[] = {0};
    dataframe::DataFrame keys;
    keys.names =
        dstd::make_shared_strings(dstd::Vector<dstd::String>{"r", "k", "w"});
    for (int c = 0; c < 3; ++c)
        keys.columns.push_back(dataframe::Series::flat_i64(row, 1));
    const auto plan = [&](const Trace& t) {
        return keys.lazy()
            .pivot("r", "k", "w")
            .join(fields(t.plan).sort_by("args.v"), {"r"}, {"args.r"});
    };
    Trace ran, analyzed;
    test_view_common::run(plan(ran).collect());
    test_view_common::run(plan(analyzed).explain_analyze());
    CHECK(taken(analyzed.plan) == taken(ran.plan));
}

TEST_CASE("a read-only index keeps the types in the plan") {
    Trace t;
    dftu_utils_test::ok(
        dftu_utils_test::ok(trace::index::Indexer::open(
                                {dstd::String(dstd::PathView(t.gz))}, {}))
            .build());
    trace_index_helpers::drop_extension(
        t.gz, trace::index::store::IndexExtension::Catalog);
    const trace_index_helpers::ReadOnlyIndex index(t.gz);
    if (!index.locked) return;
    const ScanPlan plan =
        counted(t.gz, trace::internal::determine_index_path(t.gz));
    for (const std::uint64_t scans : {2, 1}) {
        const auto out =
            test_view_common::run(fields(plan).sort_by("args.v").collect());
        CHECK(out.num_rows() == ROWS);
        CHECK(type_of(out, "args.v") == TypeId::Float64);
        CHECK(taken(plan) == scans * ROWS);
    }
}

TEST_CASE("a file with no place for an index has its types in the answer") {
    Trace t;
    t.plan->files.front().index_path = dstd::Path();
    const auto out =
        test_view_common::run(fields(t.plan).sort_by("args.v").collect());
    CHECK(type_of(out, "args.v") == TypeId::Float64);
    CHECK(taken(t.plan) == ROWS);
}

TEST_CASE("a pinned file has the types of the rows before its pin") {
    Trace t;
    test_view_common::run(fields(t.plan).collect());
    const auto pinned = dstd::make_shared<views::detail::ViewPlan>(*t.plan);
    // The file grew after the plan was made.
    pinned->files.front().pinned_c_end = 1;
    pinned->files.front().pinned_uc_end = body_of(ROWS / 2).size();
    taken(t.plan);
    const auto out =
        test_view_common::run(fields(pinned).sort_by("args.v").collect());
    CHECK(out.num_rows() == ROWS / 2);
    CHECK(type_of(out, "args.v") == TypeId::Int64);
    CHECK(taken(t.plan) < 2 * ROWS);
}

TEST_CASE("a value past the pin changes no value before it") {
    for (const dstd::StringView last : {"\"x\"", "9223372036854775808"}) {
        CAPTURE(last);
        Trace t{last};
        test_view_common::run(fields(t.plan).collect());
        const auto pinned = dstd::make_shared<views::detail::ViewPlan>(*t.plan);
        pinned->files.front().pinned_c_end = 1;
        pinned->files.front().pinned_uc_end = body_of(ROWS / 2).size();
        const auto out = test_view_common::run(fields(pinned).collect());
        CHECK(out.num_rows() == ROWS / 2);
        CHECK(type_of(out, "args.v") == TypeId::Int64);
    }
}

TEST_CASE("a cancelled read of the types ends the query and keeps nothing") {
    Trace t;
    const auto is_cancelled = dstd::make_shared<std::atomic<bool>>(true);
    t.plan->cancelled = dstd::make_shared<dstd::Function<bool()>>(
        [is_cancelled] { return is_cancelled->load(); });
    CHECK_FALSE(default_runtime()
                    .submit(fields(t.plan).sort_by("args.v").collect())
                    .get()
                    .has_value());
    is_cancelled->store(false);
    taken(t.plan);
    test_view_common::run(fields(t.plan).sort_by("args.v").collect());
    CHECK(taken(t.plan) == 2 * ROWS);
}

TEST_CASE("a field no record holds is a column before and after a scan") {
    Trace t;
    const LazyFrame both = views::detail::scan::collect(
        views::detail::scan::select(t.plan, {"args.r", "args.none"}));
    for (int scan = 0; scan < 2; ++scan) {
        const auto none = test_view_common::run(
            both.filter(dataframe::col(0) > std::int64_t{100000}).collect());
        CHECK(none.num_rows() == 0);
        REQUIRE(none.columns.size() == 2);
        CHECK(none.names[1] == dstd::SharedString("args.none"));
        CHECK(test_view_common::run(
                  both.filter(dataframe::col(1) > std::int64_t{5}).collect())
                  .num_rows() == 0);
        CHECK(test_view_common::run(
                  both.filter(dataframe::expr_is_null(dataframe::col(1)))
                      .collect())
                  .num_rows() == ROWS);
    }
}
