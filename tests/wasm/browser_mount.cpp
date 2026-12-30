// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/browser_storage.h>
#include <doctest/doctest.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

namespace {

// Puts the temporary files of a test program in the storage of the browser.
struct MountListener : doctest::IReporter {
    explicit MountListener(const doctest::ContextOptions&) {}
    void test_run_start() override {
        const auto mounted =
            dftracer::utils::dstd::mount_browser_storage("/storage");
        if (!mounted) {
            fprintf(stderr, "%s\n", mounted.error().c_str());
            abort();
        }
        ::setenv("TMPDIR", "/storage", 1);
        if (::chdir("/storage") != 0) abort();
    }
    void test_run_end(const doctest::TestRunStats&) override {}
    void report_query(const doctest::QueryData&) override {}
    void test_case_start(const doctest::TestCaseData&) override {}
    void test_case_reenter(const doctest::TestCaseData&) override {}
    void test_case_end(const doctest::CurrentTestCaseStats&) override {}
    void test_case_exception(const doctest::TestCaseException&) override {}
    void subcase_start(const doctest::SubcaseSignature&) override {}
    void subcase_end() override {}
    void log_assert(const doctest::AssertData&) override {}
    void log_message(const doctest::MessageData&) override {}
    void test_case_skipped(const doctest::TestCaseData&) override {}
};

DOCTEST_REGISTER_LISTENER("browser_mount", 0, MountListener);

}  // namespace
