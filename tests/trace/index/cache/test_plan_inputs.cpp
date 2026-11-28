// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/cache/plan_inputs.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index::cache;

namespace {

struct File {
    dstd::String index_path;
};

}  // namespace

TEST_CASE("PlanSnapshots: a file without an index path has no snapshot") {
    PlanSnapshots snaps;
    CHECK(snaps.open(File{}) == nullptr);
}

TEST_CASE("PlanSnapshots: an index that cannot be opened stays null") {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    const dstd::String root = env.dir() + "/.dftindex";
    REQUIRE(dstd::fs::create_directories(dstd::PathView(root)).has_value());
    REQUIRE(dstd::fs::write_file(dstd::PathView(trace::index::store_dir(root)),
                                 "not a store")
                .has_value());
    PlanSnapshots snaps;
    const File broken{root};
    CHECK(snaps.open(broken) == nullptr);
    CHECK(snaps.open(broken) == nullptr);
}
