// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_source.h>
#include <doctest/doctest.h>
#include <few_files.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;
using dataframe::LazyFrame;
using dftu_utils_test::ok;

namespace {

constexpr int EVENTS = 20;
constexpr std::uint64_t TIGHT_BUDGET = 1;

// A trace with no index, so its columns are read with a scan.
struct NewTrace {
    dftu_utils_test::ScopedTestDir dir{"unreadable_columns"};
    dstd::Path path = dir.path() / "t.pfw.gz";

    NewTrace() {
        dftu_utils_test::TextOut text;
        text << "[\n";
        for (int i = 0; i < EVENTS; ++i)
            text << R"({"id":)" << i << R"(,"name":"read","cat":"POSIX")"
                 << R"(,"pid":1,"tid":1,"ph":"X","ts":)" << i * 10
                 << R"(,"dur":5,"args":{"size":)" << i << "}}\n";
        dftu_utils_test::write_gz_trace(path, text.str());
    }

    LazyFrame lazy() const { return View::from_file(path).lazy(); }
};

#ifndef _WIN32  // which has no limit on open files
// The columns of an event start with name, cat, pid, tid, ts, dur.
constexpr int DUR = 5;

template <class Build>
auto without_files(Build&& build) {
    dftu_utils_test::FewFiles few;
    few.leave(0);
    return build();
}

void check_cause(const dstd::Result<void>& status) {
    REQUIRE_FALSE(status);
    const dstd::String text = status.error().format();
    CAPTURE(text);
    CHECK(text.find("Too many open files") != dstd::String::npos);
}

#endif

// The scan of a plan that ended with `error`.
ViewSource failed_scan(dstd::Error error) {
    auto plan = dstd::make_shared<detail::ViewPlan>();
    plan->error = dstd::make_shared<const dstd::Error>(std::move(error));
    return ViewSource(std::move(plan));
}

std::int64_t row_count(const LazyFrame& plan) {
    return ok(plan.collect().get()).num_rows();
}

}  // namespace

TEST_SUITE("UnreadableColumns") {
#ifndef _WIN32
    TEST_CASE("a plan builds again when files can open again" *
              doctest::skip(dftu_utils_test::NO_FILES_BLIND_UBSAN)) {
        const NewTrace trace;
        const LazyFrame plan = trace.lazy();
        const auto rename = [&] {
            return plan.rename_columns({"name"}, {"label"});
        };
        check_cause(without_files(rename).status());
        const LazyFrame again = rename();
        CHECK_MESSAGE(again.status(), "the first op after the lack fails");
        CHECK(row_count(again) == EVENTS);
    }

    TEST_CASE("a view tells no answer about ops it cannot place" *
              doctest::skip(dftu_utils_test::NO_FILES_BLIND_UBSAN)) {
        const NewTrace trace;
        const View view = View::from_file(trace.path);
        const View filtered = view.with_lazy(
            view.lazy().filter(dataframe::col(DUR) > std::int64_t{1}));
        const auto ask = [&] { return filtered.aggregates(); };
        const auto refused = without_files(ask);
        REQUIRE_FALSE(refused.has_value());
        check_cause(refused.error());
        const auto answer = ask();
        REQUIRE(answer.has_value());
        CHECK_FALSE(*answer);
    }

    TEST_CASE("a view that failed does not say if it aggregates" *
              doctest::skip(dftu_utils_test::NO_FILES_BLIND_UBSAN)) {
        const NewTrace trace;
        const View failed =
            without_files([&] { return View::from_file(trace.path); });
        const auto answer = failed.aggregates();
        REQUIRE_FALSE(answer.has_value());
        check_cause(answer.error());
    }
#endif

    TEST_CASE("a view with a tight memory budget builds and runs its plans") {
        const NewTrace trace, other;
        const View view =
            View::from_file(trace.path).memory_budget(TIGHT_BUDGET);
        const LazyFrame plan = view.lazy();
        CHECK(row_count(plan) == EVENTS);
        CHECK(row_count(plan.rename_columns({"name"}, {"label"})) == EVENTS);
        CHECK(row_count(plan.join(other.lazy(), {"ts"})) == EVENTS);
        const LazyFrame names = plan.select({"name"});
        CHECK(row_count(names.concat(other.lazy().select({"name"}))) ==
              2 * EVENTS);
        CHECK(row_count(view.duql("dur > 1").lazy()) == EVENTS);
    }

    TEST_CASE("a full memory budget is not a lack of the system") {
        const ViewSource budget =
            failed_scan(common::make_error<"the budget is full">(
                            common::ErrorCode::MemoryBudgetExceeded)
                            .error());
        CHECK(budget.load_schema());
        const auto names = budget.held_names();
        REQUIRE(names);
        CHECK_FALSE(names->has_value());

        const ViewSource files =
            failed_scan(dstd::Error::from_format<"no descriptor is left">(
                dstd::OsError::TooManyOpenFiles));
        CHECK_FALSE(files.load_schema());
        CHECK_FALSE(files.held_names());
    }
}
