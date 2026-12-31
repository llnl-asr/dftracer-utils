// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/memory/detail/constants.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <unix_process.h>

#include <cstdint>
#include <string>
#include <string_view>

using namespace dftracer::utils::memory::detail;

namespace {

constexpr const char* REPORT = "exit check failed";

/// Our DLL, as a program loads it that was not linked with it.
struct Library {
    HMODULE module = ::LoadLibraryA(DFTRACER_UTILS_TEST_DLL);
    decltype(&dftu_series_new_flat) new_flat =
        as<decltype(&dftu_series_new_flat)>(
            ::GetProcAddress(module, "dftu_series_new_flat"));
    decltype(&dftu_series_free) free = as<decltype(&dftu_series_free)>(
        ::GetProcAddress(module, "dftu_series_free"));

    dftu_series* series() const {
        constexpr std::int64_t VALUES[] = {1, 2, 3};
        return new_flat(DFTU_TYPE_INT64, VALUES, 3, nullptr);
    }

   private:
    template <class Function>
    static Function as(FARPROC found) {
        REQUIRE(found != nullptr);
        return reinterpret_cast<Function>(reinterpret_cast<void*>(found));
    }
};

DWORD WINAPI make_and_free(void* raw) {
    const auto& library = *static_cast<const Library*>(raw);
    dftu_series* series = library.series();
    library.free(series);
    return series != nullptr ? 0 : 1;
}

/// Runs @p test_case in a new process per backend and exit check.
template <class Check>
void run_each(std::string_view test_case, Check check) {
    for (const char* backend : {"page_heap", "system"}) {
        for (const bool is_checked : {false, true}) {
            CAPTURE(backend);
            CAPTURE(is_checked);
            ::setenv(constants::MEMORY_BACKEND_ENV, backend, 1);
            ::setenv(constants::EXIT_CHECK_ENV, is_checked ? "1" : "0", 1);
            const auto result = fresh_process::run(test_case, 60000);
            REQUIRE(result.announced);
            REQUIRE(WIFEXITED(result.status));
            const bool has_report =
                result.output.find(REPORT) != std::string::npos;
            check(WEXITSTATUS(result.status), has_report, is_checked);
        }
    }
}

}  // namespace

TEST_CASE("two threads free all and the library goes" * doctest::skip()) {
    fresh_process::announce();
    Library library;
    CHECK(make_and_free(&library) == 0);
    const HANDLE thread =
        ::CreateThread(nullptr, 0, make_and_free, &library, 0, nullptr);
    REQUIRE(thread != nullptr);
    CHECK(::WaitForSingleObject(thread, INFINITE) == WAIT_OBJECT_0);
    DWORD code = 1;
    CHECK(::GetExitCodeThread(thread, &code) != 0);
    CHECK(code == 0);
    CHECK(::CloseHandle(thread) != 0);
    CHECK(::FreeLibrary(library.module) != 0);
}

TEST_CASE("a series is never freed" * doctest::skip()) {
    fresh_process::announce();
    const Library library;
    REQUIRE(library.series() != nullptr);
}

TEST_CASE("a series is never freed before _exit" * doctest::skip()) {
    fresh_process::announce();
    const Library library;
    REQUIRE(library.series() != nullptr);
    ::_exit(0);
}

TEST_CASE("a process that frees all ends clean") {
    run_each("two threads free all and the library goes",
             [](int code, bool has_report, bool) {
                 CHECK(code == 0);
                 CHECK_FALSE(has_report);
             });
}

TEST_CASE("the exit check reports a leak in the DLL") {
    run_each("a series is never freed",
             [](int code, bool has_report, bool is_checked) {
                 CHECK(code == (is_checked ? constants::EXIT_CHECK_STATUS : 0));
                 CHECK(has_report == is_checked);
             });
}

TEST_CASE("an end by _exit has no exit check") {
    run_each("a series is never freed before _exit",
             [](int code, bool has_report, bool) {
                 CHECK(code == 0);
                 CHECK_FALSE(has_report);
             });
}
