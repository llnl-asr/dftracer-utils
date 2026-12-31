// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <doctest/doctest.h>
#include <unix_process.h>

using namespace dftracer::utils;

namespace {

// More than the one write of a short message holds.
constexpr std::size_t LONG_SIZE = 10000;

dstd::CStringView g_program = "";

dstd::internal::ProgramResult die(dstd::CStringView detail) {
    const dstd::CStringView args[] = {"die", detail};
    auto ran = dstd::internal::run_program(g_program, args);
    REQUIRE(ran.has_value());
    return *std::move(ran);
}

}  // namespace

TEST_CASE("fatal writes the whole message, then ends the process") {
    for (const dstd::String& detail :
         {dstd::String("no disk"), dstd::String(LONG_SIZE, 'x')}) {
        CAPTURE(detail.size());
        const auto ran = die(detail);
        CHECK((ran.end == dstd::internal::ProgramEnd::Killed || ran.code != 0));
        CHECK(ran.output.starts_with(
            dstd::fmt<"dftracer-utils fatal: test: {}\n">(detail)));
    }
}

TEST_CASE("fatal without a detail writes no empty part") {
    CHECK(die("").output.starts_with("dftracer-utils fatal: test\n"));
}

int main(int argc, char** argv) {
    if (argc == 3 && dstd::StringView(argv[1]) == "die") {
        unix_process::default_abort();
        dstd::fatal("test", argv[2]);
    }
    g_program = argv[0];
    return doctest::Context(argc, argv).run();
}
