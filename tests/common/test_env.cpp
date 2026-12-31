// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>

using namespace dftracer::utils;

namespace {

constexpr dstd::CStringView NAME = "DFTRACER_UTILS_TEST_VALUE";

}  // namespace

TEST_CASE("a variable keeps every letter") {
    // No code page of Windows has all of them.
    constexpr dstd::CStringView VALUE = "tr\xC3\xA4ger-\xE6\x97\xA5";
    dstd::internal::set_environment(NAME, VALUE);
    const auto value = common::Env::get(NAME);
    REQUIRE(value.has_value());
    CHECK(*value == VALUE);
}

TEST_CASE("a long value is whole") {
    const dstd::String long_value(5000, 'x');
    dstd::internal::set_environment(NAME, long_value);
    CHECK(common::Env::get(NAME).value_or("") == long_value);
}

TEST_CASE("an empty value and a missing variable are the same") {
    dstd::internal::set_environment(NAME, "");
    CHECK_FALSE(common::Env::get(NAME).has_value());
    CHECK_FALSE(
        common::Env::get("DFTRACER_UTILS_TEST_NO_SUCH_NAME").has_value());
}

TEST_CASE("a number is read as one") {
    dstd::internal::set_environment(NAME, "42");
    CHECK(common::Env::get<int>(NAME).value_or(0) == 42);
}
