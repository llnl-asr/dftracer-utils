// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>

#include <cstdint>

// A binary of its own, because the debug mode it needs maps a 4 GiB table that
// makes the forked child of a test_fs case too slow to exit under Valgrind.

using namespace dftracer::utils;

namespace {

dstd::Path in(const dftu_utils_test::ScopedTestDir& dir,
              dstd::StringView name) {
    return dstd::Path(dir.file(name));
}

}  // namespace

TEST_CASE("walk and remove_all do not allocate once per entry") {
    constexpr std::size_t ENTRY_COUNT = 256;
    dftu_utils_test::ScopedTestDir dir("dstd_fs_walk_allocations");
    for (std::size_t i = 0; i < ENTRY_COUNT; ++i) {
        dir.create_file(
            dstd::fmt<"root/a_long_entry_name_past_the_short_string_buffer_{}">(
                i),
            "x");
    }
    const dstd::Path root = in(dir, "root");
    const auto count = [] {
        return dftracer::utils::memory::detail::debug_allocation_count();
    };

    std::uint64_t before = count();
    REQUIRE(before > 0);
    const auto walked =
        dstd::fs::walk(root.view(), [](dstd::PathView, dstd::fs::FileKind) {
            return dstd::fs::WalkAction::Continue;
        });
    const std::uint64_t walk_allocations = count() - before;
    REQUIRE(walked.has_value());
    CHECK(*walked == ENTRY_COUNT + 1);
    CHECK(walk_allocations < ENTRY_COUNT / 4);

    before = count();
    const auto removed = dstd::fs::remove_all(root.view());
    const std::uint64_t remove_allocations = count() - before;
    REQUIRE(removed.has_value());
    CHECK(*removed == ENTRY_COUNT + 1);
    CHECK(remove_allocations < ENTRY_COUNT / 4);
}
