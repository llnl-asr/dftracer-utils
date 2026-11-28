// SPDX-License-Identifier: MIT
// The same fixture as test_plugin_frame_check, with DFTRACER_UTILS_PLUGIN_CHECK
// unset: the host validates nothing, so a broken frame reaches the caller
// unchanged. That is the contract the check has to earn - off costs nothing
// and changes no answer - and this file is the proof that the case above fails
// because of the check, not because the fixture cannot produce rows.

#define DOCTEST_CONFIG_IMPLEMENT
#include <plugins/frame_check.h>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

using plugin_test::BadOpCall;
using plugin_test::check_passed;
using plugin_test::eval_bad_udf;
using plugin_test::finalize_bad_udaf;
using plugin_test::load_fixture;
using plugin_test::transform_error;
using plugin_test::write_sample;

auto load_fixture_ok() {
    auto set = load_fixture();
    REQUIRE(set.has_value());
    return set;
}

void check_plan_passes(const LazyFrame& plan) {
    auto got = default_runtime().submit(plan.collect()).get();
    check_passed(got);
}

// A Series result that the check would have refused arrives with `length`.
template <class Got>
void check_series_passes(Got&& got, dstd::StringView what,
                         std::int64_t length) {
    if (!got) MESSAGE(what << ": " << got.error().message());
    REQUIRE(got.has_value());
    CHECK(got->length() == length);
}

}  // namespace

TEST_CASE("with check mode off the broken provider frame is passed through") {
    auto set = load_fixture_ok();
    auto factory = find_provider("broken_frame.bad_column");
    REQUIRE(factory != nullptr);
    check_plan_passes(LazyFrame::scan(factory->make_source()));
}

TEST_CASE("with check mode off the broken UDF result is passed through") {
    auto set = load_fixture_ok();
    check_series_passes(eval_bad_udf(), "the UDF failed", 3);
}

TEST_CASE("with check mode off the broken node frame is passed through") {
    auto set = load_fixture_ok();
    auto factory = find_provider("broken_frame.good_column");
    REQUIRE(factory != nullptr);
    check_plan_passes(LazyFrame::scan(factory->make_source())
                          .op("broken_frame.bad_node", OpArgs()));
}

TEST_CASE("with check mode off the broken format frame is passed through") {
    auto set = load_fixture_ok();
    const dstd::String path = write_sample("broken_frame_sample_off.bfr");

    auto got =
        default_runtime().submit(LazyFrame::scan_file(path).collect()).get();
    std::remove(path.c_str());
    check_passed(got);
}

TEST_CASE("with check mode off the broken UDAF result is passed through") {
    auto set = load_fixture_ok();
    check_series_passes(finalize_bad_udaf(), "finalize failed", 1);
}

TEST_CASE("with check mode off the broken op result is passed through") {
    auto set = load_fixture_ok();
    BadOpCall call;

    dftu_series* got = dftu_op_run(call.op, call.ins, 1, nullptr);
    REQUIRE(got != nullptr);
    CHECK(dftu_series_length(got) == 3);
    dftu_series_free(got);
    CHECK(op_check_error().empty());
}

TEST_CASE("with check mode off the broken transform output is passed on") {
    auto set = load_fixture_ok();
    const dstd::String why = transform_error(*set, "plugin-check-off");
    if (!why.empty()) MESSAGE("the scan failed: " << why);
    CHECK(why.empty());
}

int main(int argc, char** argv) {
    ::unsetenv(common::constants::plugins::CHECK_ENV);
    doctest::Context ctx;
    ctx.applyCommandLine(argc, argv);
    return ctx.run();
}
