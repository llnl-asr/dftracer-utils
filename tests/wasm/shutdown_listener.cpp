// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/shutdown.h>
#include <doctest/doctest.h>

namespace {

// Emscripten runs the exit handlers on the main thread, which also serves the
// file calls of every other thread. A store that closes there waits for a
// thread that waits for it, so the hooks run here, on the thread of main().
struct ShutdownListener : doctest::IReporter {
    explicit ShutdownListener(const doctest::ContextOptions&) {}
    void test_run_end(const doctest::TestRunStats&) override {
        dftracer::utils::dstd::shutdown();
    }
    void report_query(const doctest::QueryData&) override {}
    void test_run_start() override {}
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

DOCTEST_REGISTER_LISTENER("shutdown", 1, ShutdownListener);

}  // namespace
