// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <scoped_env.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <system_error>

using namespace dftracer::utils;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr const char* PREFIX = "dftracer-utils memory: peak=";

bool read_peak(dstd::StringView output, std::size_t& peak) {
    std::size_t at = output.find(PREFIX);
    if (at == output.npos) return false;
    const dstd::StringView number = output.substr(at + std::strlen(PREFIX));
    unsigned long long value = 0;
    if (dstd::from_chars(number, value).ec != std::errc{}) {
        return false;
    }
    peak = static_cast<std::size_t>(value);
    return true;
}

// A cache that keeps a spill file until shutdown.
dstd::UniquePtr<common::SpillFile>& cached() {
    static dstd::NoDestructor<dstd::UniquePtr<common::SpillFile>> file;
    return *file;
}

}  // namespace

TEST_CASE("child: hold a block and exit" * doctest::skip()) {
    fresh_process::announce();
    REQUIRE(common::configure_memory_from_env());
    constexpr std::size_t BYTES = 64 * MIB;
    auto* block = static_cast<char*>(memory::detail::allocate(BYTES, 64));
    REQUIRE(block != nullptr);
    for (std::size_t i = 0; i < BYTES; i += 4096) block[i] = 1;
    CHECK(memory::detail::Manager::get().stats().live >= BYTES);
    memory::detail::deallocate(block, BYTES);
}

TEST_CASE("child: spill and exit" * doctest::skip()) {
    fresh_process::announce();
    REQUIRE(common::configure_memory_from_env());
    const auto file = common::SpillFile::create();
    REQUIRE(file.has_value());
    REQUIRE((*file)->append("0123456789", 10).has_value());
}

TEST_CASE("child: a cache with a spill file and a reporter" * doctest::skip()) {
    fresh_process::announce();
    dstd::add_shutdown_hook(dstd::ShutdownStage::FreeCaches,
                            []() noexcept { cached().reset(); });
    REQUIRE(common::configure_memory_from_env());
    memory::detail::set_reporter([](dstd::StringView text) noexcept {
        std::fprintf(stderr, "reporter: %.*s", static_cast<int>(text.size()),
                     text.data());
    });
    cached() = common::SpillFile::create().value();
    REQUIRE(cached()->append("0123456789", 10).has_value());
}

TEST_CASE("the reporter gets the spill line after the caches are gone") {
    const dftu_utils_test::ScopedEnv report(
        common::constants::memory_settings::REPORT_ENV, "1");
    const auto result = fresh_process::run("child: a cache with a spill file*");
    REQUIRE(result.ok());
    CHECK(result.output.find("reporter: dftracer-utils memory: spill live=0 "
                             "written=10\n") != dstd::String::npos);
}

TEST_CASE("the report shows the bytes spilled to files that are gone") {
    const dftu_utils_test::ScopedEnv report(
        common::constants::memory_settings::REPORT_ENV, "1");
    const auto result = fresh_process::run("child: spill and exit");
    REQUIRE(result.ok());
    CHECK(result.output.find(
              "dftracer-utils memory: spill live=0 written=10\n") !=
          dstd::String::npos);
}

TEST_CASE("the report shows a peak at least as large as a block held") {
    ::setenv(common::constants::memory_settings::REPORT_ENV, "1", 1);
    auto result = fresh_process::run("child: hold a block and exit");
    ::unsetenv(common::constants::memory_settings::REPORT_ENV);
    REQUIRE(result.ok());
    std::size_t peak = 0;
    REQUIRE(read_peak(result.output, peak));
    CHECK(peak >= 64 * MIB);
    CHECK(result.output.find(" live=") != dstd::String::npos);
    CHECK(result.output.find(" measured=") != dstd::String::npos);
    CHECK(result.output.find(" limit=") != dstd::String::npos);
    std::size_t at = result.output.find(" heap_peak=");
    REQUIRE(at != dstd::String::npos);
    unsigned long long heap_peak = 0;
    REQUIRE(std::sscanf(result.output.c_str() + at, " heap_peak=%llu",
                        &heap_peak) == 1);
    if (memory::detail::active_backend() == memory::Backend::PageHeap) {
        CHECK(heap_peak >= 64 * MIB);
    }
}

TEST_CASE("no report without the variable") {
    ::unsetenv(common::constants::memory_settings::REPORT_ENV);
    auto result = fresh_process::run("child: hold a block and exit");
    REQUIRE(result.ok());
    CHECK(result.output.find("dftracer-utils memory:") == dstd::String::npos);
}
