// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/cache/plan_inputs.h>
#include <dftracer/utils/trace/index/cache/rollup_store.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index::cache;

namespace {

struct File {
    dstd::Path index_path;
};

// An index root that holds no store where one belongs.
dstd::Path broken_index(dftu_utils_test::TestEnvironment& env) {
    const dstd::Path root = env.dir() / ".dftindex";
    REQUIRE(dstd::fs::create_directories(root).has_value());
    REQUIRE(
        dstd::fs::write_file(
            dstd::PathView(trace::index::store_dir(root.str())), "not a store")
            .has_value());
    return root;
}

}  // namespace

TEST_CASE("PlanSnapshots: a file without an index path has no snapshot") {
    PlanSnapshots snaps;
    CHECK(dftu_utils_test::ok(snaps.open(File{})) == nullptr);
}

TEST_CASE("PlanSnapshots: an index that cannot be opened is an error") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    PlanSnapshots snaps;
    const File broken{broken_index(env)};
    CHECK_FALSE(snaps.open(broken).has_value());
    CHECK_FALSE(snaps.open(broken).has_value());
}

TEST_CASE("a file whose index cannot be opened is unsettled") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    trace::views::detail::ViewPlan plan;
    auto& file = plan.files.emplace_back();
    file.file_path = env.dir() / "t.pfw.gz";
    CHECK_FALSE(has_unsettled_file(plan));
    file.index_path = env.dir() / "no_index";
    CHECK_FALSE(has_unsettled_file(plan));
    file.index_path = broken_index(env);
    CHECK(has_unsettled_file(plan));
}
