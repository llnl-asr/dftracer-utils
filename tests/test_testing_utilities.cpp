// SPDX-License-Identifier: MIT
// The shared test helpers themselves. They are used by every other test, so a
// defect here reads as a failure somewhere unrelated.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <testing_runtime.h>
#include <testing_utilities.h>

#include <fstream>

using namespace dftracer::utils;

using namespace dftu_utils_test;

namespace {

#ifdef _WIN32
constexpr const char* SHELL = "cmd.exe";
constexpr const char* SHELL_FLAG = "/c";
constexpr const char* TWO_STREAMS = "echo out&echo err 1>&2";
constexpr const char* MANY_LINES =
    "for /L %i in (1,1,40000) do @echo abcdefghij";
#else
constexpr const char* SHELL = "/bin/sh";
constexpr const char* SHELL_FLAG = "-c";
constexpr const char* TWO_STREAMS = "echo out; echo err 1>&2";
constexpr const char* MANY_LINES = "yes abcdefghij | head -n 40000";
#endif

}  // namespace

TEST_SUITE("testing utilities") {
    TEST_CASE("a failed check prints the text of a character pointer") {
        char text[] = "why";
        const char* reason = text;
        CHECK(doctest::toString(reason) == "why");
        CHECK(doctest::toString(&text[0]) == "why");
        reason = nullptr;
        CHECK(doctest::toString(reason) == "nullptr");
    }

    TEST_CASE("make_unique_test_path never repeats, and carries the pid") {
        const auto a = make_unique_test_path("probe");
        const auto b = make_unique_test_path("probe");
        CHECK(a.str() != b.str());
        // The pid is the component that keeps concurrent test PROCESSES apart,
        // which is the failure this path shape exists to prevent.
        const dstd::String pid = dstd::to_string(::getpid());
        CHECK(a.view().filename().find("probe_" + pid + "_") == 0);
    }

    TEST_CASE(
        "ScopedTestDir creates on construction and removes on scope exit") {
        dstd::Path kept;
        {
            ScopedTestDir dir("scoped_probe");
            kept = dir.path();
            REQUIRE(dstd::fs::exists(kept).value());
            dftu_utils_test::FileOut(dir.file("inner.txt")) << "x";
            CHECK(dstd::fs::exists(dir.file("inner.txt")).value());
        }
        CHECK_FALSE(dstd::fs::exists(kept).value());
    }

    TEST_CASE("ScopedTestDir removes its tree when the scope ends early") {
        dstd::Path kept;
        const auto leave_early = [&kept] {
            ScopedTestDir dir("early_probe");
            kept = dir.path();
            REQUIRE(dstd::fs::exists(kept).value());
            if (!kept.empty()) return;
            CHECK(false);
        };
        leave_early();
        CHECK_FALSE(dstd::fs::exists(kept).value());
    }

    TEST_CASE("run_process reports the child's exit code") {
        CHECK(run_process(SHELL,
                          span_of<dstd::String>({SHELL_FLAG, "exit 0"})) == 0);
        CHECK(run_process(SHELL,
                          span_of<dstd::String>({SHELL_FLAG, "exit 7"})) == 7);
        CHECK(run_process("/nonexistent/binary", {}) == 127);
    }

    TEST_CASE("run_process_capture reads stdout, and stderr only when asked") {
        int rc = -99;
        CHECK(run_process_capture(
                  SHELL, span_of<dstd::String>({SHELL_FLAG, TWO_STREAMS}),
                  false, &rc) == "out\n");
        CHECK(rc == 0);

        const dstd::String both = run_process_capture(
            SHELL, span_of<dstd::String>({SHELL_FLAG, TWO_STREAMS}), true, &rc);
        CHECK(both.find("out") != dstd::String::npos);
        CHECK(both.find("err") != dstd::String::npos);
        CHECK(rc == 0);

        run_process_capture(
            SHELL, span_of<dstd::String>({SHELL_FLAG, "exit 3"}), false, &rc);
        CHECK(rc == 3);
    }

    TEST_CASE("run_process_capture drains more than one pipe buffer") {
        // A child writing past the pipe capacity blocks until it is read, so
        // waiting before draining would deadlock rather than fail.
        int rc = -99;
        const dstd::String out = run_process_capture(
            SHELL, span_of<dstd::String>({SHELL_FLAG, MANY_LINES}), false, &rc);
        CHECK(rc == 0);
        CHECK(out.size() == 40000 * 11);
    }

    TEST_CASE("gz_first_line returns the first non-empty line") {
        ScopedTestDir dir("gzline_probe");
        const dstd::Path plain = dir.file("in.txt");
        {
            dftu_utils_test::FileOut ofs(plain);
            ofs << "\n\nfirst real line\nsecond\n";
        }
        const dstd::Path gz = dir.file("in.txt.gz");
        REQUIRE(compress_file_to_gzip(plain, gz));
        CHECK(gz_first_line(gz) == "first real line");
        CHECK(gz_first_line(dir.file("absent.gz")).empty());
    }

    TEST_CASE("run_coro runs the body and shuts the runtime down") {
        int ran = 0;
        run_coro([&ran](dftracer::utils::coro::Scope&)
                     -> dftracer::utils::coro::CoroTask<void> {
            ran = 1;
            co_return;
        });
        CHECK(ran == 1);
    }
}
