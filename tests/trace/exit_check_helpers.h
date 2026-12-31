// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_EXIT_CHECK_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_EXIT_CHECK_HELPERS_H
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <testing_utilities.h>
#include <unix_process.h>

#include <cstdlib>

namespace exit_check_helpers {

// Runs the doctest case `child_case` in a fresh process with the memory exit
// check on and `dir_env` pointing at a scratch directory, and expects a clean
// exit with no exit check failure.
inline void expect_clean_exit(dftracer::utils::dstd::CStringView dir_env,
                              dftracer::utils::dstd::StringView dir_name,
                              dftracer::utils::dstd::StringView child_case) {
    dftu_utils_test::ScopedTestDir dir(dir_name);
    ::setenv(dir_env.c_str(), dir.path().c_str(), 1);
    ::setenv("DFTRACER_UTILS_MEMORY_EXIT_CHECK", "1", 1);

    const auto result = fresh_process::run(child_case);

    ::unsetenv("DFTRACER_UTILS_MEMORY_EXIT_CHECK");
    ::unsetenv(dir_env.c_str());

    REQUIRE(result.announced);
    CHECK(result.output.find("exit check failed") ==
          dftracer::utils::dstd::String::npos);
    int status = result.status;
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}

}  // namespace exit_check_helpers

#endif
