// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_COMM_CLEAN_ENVIRONMENT_H
#define DFTRACER_UTILS_TESTS_COMM_CLEAN_ENVIRONMENT_H

#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <unix_process.h>

#include <cstddef>

namespace dftu_comm_test {

/// Clears every environment variable in the array `Names` for a test case, and
/// puts each back after it. An empty value counts as unset, as in Env::get.
template <const auto& Names>
struct CleanEnvironment {
    CleanEnvironment() {
        for (const char* name : NAMES) {
            const auto value = dftracer::utils::common::Env::get(name);
            saved.emplace_back();
            if (value) saved.back().emplace(*value);
            ::unsetenv(name);
        }
    }
    ~CleanEnvironment() {
        std::size_t at = 0;
        for (const char* name : NAMES) {
            if (saved[at])
                ::setenv(name, saved[at]->c_str(), 1);
            else
                ::unsetenv(name);
            ++at;
        }
    }
    CleanEnvironment(const CleanEnvironment&) = delete;
    CleanEnvironment& operator=(const CleanEnvironment&) = delete;

    // cl takes no range-for over a template argument.
    static constexpr dftracer::utils::dstd::Span<const char* const> NAMES{
        Names};
    dftracer::utils::dstd::Vector<
        dftracer::utils::dstd::Optional<dftracer::utils::dstd::String>>
        saved;
};

}  // namespace dftu_comm_test

#endif  // DFTRACER_UTILS_TESTS_COMM_CLEAN_ENVIRONMENT_H
