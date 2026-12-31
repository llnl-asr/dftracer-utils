// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/shared_library.h>
#include <doctest/doctest.h>
#include <working_directory.h>

#include <utility>

#if !defined(_WIN32)
#include <dlfcn.h>
#endif

using namespace dftracer::utils;

namespace {

constexpr dstd::CStringView FIXTURE = SHARED_LIBRARY_FIXTURE_PATH;
[[maybe_unused]] constexpr dstd::CStringView KEPT_FIXTURE =
    SHARED_LIBRARY_KEPT_FIXTURE_PATH;

using Count = int (*)();

dstd::SharedLibrary open_fixture() {
    auto opened = dstd::SharedLibrary::open(FIXTURE);
    REQUIRE(opened.has_value());
    return std::move(*opened);
}

}  // namespace

TEST_CASE("a shared library gives its functions and closes with its owner") {
    REQUIRE_FALSE(dstd::SharedLibrary::find_open(FIXTURE).is_open());
    {
        dstd::SharedLibrary library = open_fixture();
        const auto count = library.function<Count>("fixture_count");
        REQUIRE(count != nullptr);
        CHECK(count() == 1);
        CHECK(library.symbol("no_such_function") == nullptr);

        // The second one shares the state of the first and keeps it alive.
        const dstd::SharedLibrary again = open_fixture();
        library = dstd::SharedLibrary();
        CHECK_FALSE(library.is_open());
        CHECK(again.function<Count>("fixture_count")() == 2);
        CHECK(dstd::SharedLibrary::find_open(FIXTURE).is_open());
    }
    CHECK_FALSE(dstd::SharedLibrary::find_open(FIXTURE).is_open());
}

TEST_CASE("a file that is no library gives an error with a reason") {
    const auto missing = dstd::SharedLibrary::open("/no/such/library");
    REQUIRE_FALSE(missing.has_value());
    CHECK_FALSE(missing.error().message().empty());
    CHECK(dstd::SharedLibrary().symbol("printf") == nullptr);
}

TEST_CASE("an address shows the file that holds it") {
    const dstd::SharedLibrary library = open_fixture();
    const void* const count = library.symbol("fixture_count");
    CHECK(dstd::module_path(count).view().filename() ==
          dstd::PathView(FIXTURE.view()).filename());
    CHECK(dstd::module_base(count) != nullptr);

    const auto here = reinterpret_cast<const void*>(&open_fixture);
    CHECK(dstd::module_path(here).view().filename().find(
              "test_shared_library") != dstd::StringView::npos);
    CHECK(dstd::module_base(here) != dstd::module_base(count));

    const int on_the_stack = 0;
    CHECK(dstd::module_base(&on_the_stack) == nullptr);
    CHECK(dstd::module_path(&on_the_stack).empty());
}

TEST_CASE("a library in a folder below the current one opens by that path") {
    const dstd::PathView file(FIXTURE.view());
    const dftu_utils_test::WorkingDirectory above(
        dstd::Path(file.parent().parent()));
    const dstd::Path below =
        dstd::Path(file.parent().filename()) / file.filename();
    const auto opened = dstd::SharedLibrary::open(below.c_str());
    REQUIRE(opened.has_value());
    CHECK(opened->symbol("fixture_count") != nullptr);
    CHECK(dstd::SharedLibrary::find_open(below.c_str()).is_open());
}

#if !defined(_WIN32)
TEST_CASE("a shared library shows its symbols once they are shared") {
    const auto opened = dstd::SharedLibrary::open(KEPT_FIXTURE);
    REQUIRE(opened.has_value());
    const void* const count = opened->symbol("fixture_count");
    CHECK(::dlsym(RTLD_DEFAULT, "fixture_count") == nullptr);
    dstd::share_symbols(count);
    CHECK(::dlsym(RTLD_DEFAULT, "fixture_count") == count);
}
#endif
