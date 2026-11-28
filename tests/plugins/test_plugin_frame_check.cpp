// SPDX-License-Identifier: MIT
// With DFTRACER_UTILS_PLUGIN_CHECK on, the host validates every frame and
// column a plugin hands back and fails the run naming the plugin, the callback
// and the rule. This file drives a fixture that returns a broken column from a
// provider cursor, a UDF exec, a node cursor, a file format cursor, a UDAF
// finalize, a column op and a fold transform. The flag is read once and cached,
// so it is set in main, before the first read; test_plugin_frame_check_off runs
// the same fixture with the flag unset.

#define DOCTEST_CONFIG_IMPLEMENT
#include <plugins/frame_check.h>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

using plugin_test::BadOpCall;
using plugin_test::check_broken;
using plugin_test::eval_bad_udf;
using plugin_test::finalize_bad_udaf;
using plugin_test::load_fixture;
using plugin_test::says;
using plugin_test::transform_error;
using plugin_test::write_sample;

// The plan over a provider the fixture registers, or none. `name` picks a good
// one, for a test that needs a sound input under a broken stage.
dstd::Optional<LazyFrame> provider_plan(dstd::StringView name) {
    auto factory = find_provider(name);
    if (!factory) {
        MESSAGE("the fixture registered no " << name << " provider");
        return dstd::nullopt;
    }
    return LazyFrame::scan(factory->make_source());
}

}  // namespace

TEST_CASE("a broken provider frame fails the scan naming plugin, callback") {
    auto set = load_fixture();
    REQUIRE(set.has_value());
    auto plan = provider_plan("broken_frame.bad_column");
    REQUIRE(plan.has_value());

    auto got = default_runtime().submit(plan->collect()).get();
    check_broken(got, "the scan of a broken frame succeeded",
                 "broken_frame.bad_column", "next returned a broken frame");
    CHECK(says(got.error().message(), "column 'name'"));
}

TEST_CASE("a broken UDF result fails the query naming plugin, callback") {
    auto set = load_fixture();
    REQUIRE(set.has_value());
    auto got = eval_bad_udf();
    check_broken(got, "the UDF over a broken result succeeded",
                 "broken_frame.bad_udf", "exec returned a broken column");
}

TEST_CASE("a broken node frame fails the scan naming node, callback, rule") {
    auto set = load_fixture();
    REQUIRE(set.has_value());
    auto base = provider_plan("broken_frame.good_column");
    REQUIRE(base.has_value());
    LazyFrame plan = base->op("broken_frame.bad_node", OpArgs());

    auto got = default_runtime().submit(plan.collect()).get();
    check_broken(got, "the scan over a broken node frame succeeded",
                 "broken_frame.bad_node", "next returned a broken frame");
}

TEST_CASE("a broken file format frame fails the scan naming the format") {
    auto set = load_fixture();
    REQUIRE(set.has_value());
    const dstd::String path = write_sample("broken_frame_sample.bfr");

    auto got =
        default_runtime().submit(LazyFrame::scan_file(path).collect()).get();
    std::remove(path.c_str());
    check_broken(got, "the scan over a broken format frame succeeded",
                 "broken_frame.bad_format", "next returned a broken frame");
}

TEST_CASE("a broken UDAF finalize result fails naming the aggregate") {
    auto set = load_fixture();
    REQUIRE(set.has_value());
    auto got = finalize_bad_udaf();
    check_broken(got, "the broken finalize result was accepted",
                 "broken_frame.bad_udaf", "finalize returned a broken column");
}

TEST_CASE("a broken plugin op result is refused naming the op and the rule") {
    auto set = load_fixture();
    REQUIRE(set.has_value());
    BadOpCall call;

    CHECK(dftu_op_run(call.op, call.ins, 1, nullptr) == nullptr);
    const dstd::StringView why = op_check_error();
    MESSAGE("error: " << why);
    CHECK(says(why, "op 'broken_frame.bad_op'"));
    CHECK(says(why, "returned a broken column"));
    CHECK(says(why, "nulls but no validity bitmap"));
}

TEST_CASE("a broken transform output fails the scan naming plugin, callback") {
    auto set = load_fixture();
    REQUIRE(set.has_value());
    const dstd::String why = transform_error(*set, "plugin-frame-check");
    if (why.empty())
        MESSAGE("the scan over a broken transform output succeeded");
    REQUIRE_FALSE(why.empty());
    MESSAGE("error: " << why);
    CHECK(says(why, "plugin 'broken_frame_plugin'"));
    CHECK(says(why, "transform"));
    CHECK(says(why, "nulls but no validity bitmap"));
}

int main(int argc, char** argv) {
    ::setenv(common::constants::plugins::CHECK_ENV, "1", 1);
    doctest::Context ctx;
    ctx.applyCommandLine(argc, argv);
    return ctx.run();
}
