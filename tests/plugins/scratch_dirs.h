// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_SCRATCH_DIRS_H
#define DFTRACER_UTILS_TESTS_PLUGINS_SCRATCH_DIRS_H

#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>

namespace dftracer::utils::plugin_test {

// A data and an index directory under a new temporary root named by `tag`.
struct Scratch {
    dstd::Path root;
    dstd::String data;
    dstd::String index;

    explicit Scratch(dstd::StringView tag)
        : root(dftu_utils_test::make_unique_test_path(tag)),
          data((root / "data").str()),
          index((root / "index").str()) {
        REQUIRE(dstd::fs::create_directories(dstd::PathView(data)).has_value());
        REQUIRE(
            dstd::fs::create_directories(dstd::PathView(index)).has_value());
    }
};

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_SCRATCH_DIRS_H
