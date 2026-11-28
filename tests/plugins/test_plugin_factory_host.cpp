// SPDX-License-Identifier: MIT
// The factory is the plugin's init: it receives a host and may register with
// it. What it may do there is enforced, not documented - the build-phase host
// answers only the registration groups, and a factory that reaches past them
// fails the load instead of running on a host that is not there.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/host/plugins.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <plugins/test_plugin_common.h>
#include <testing_utilities.h>

#include <cstdint>
#include <cstdlib>
#include <cstring>

using namespace dftracer::utils;

namespace {

dstd::String destroy_marks(dstd::StringView marker) {
    auto text = dstd::fs::read_file(marker);
    return text ? dstd::String(*text) : dstd::String();
}

}  // namespace

TEST_CASE("a plugin the host rejects after its factory is destroyed") {
    dftu_utils_test::TestEnvironment env;
    const dstd::Path marker = env.dir() / "reject_destroy.marker";
    ::setenv("REJECT_DESTROY_MARKER", marker.c_str(), 1);

    SUBCASE("a config violation") {
        ::unsetenv("REJECT_DESTROY_PLAN");
        auto set = plugins::host::Plugins::builder()
                       .add(dstd::Path(REJECT_DESTROY_PLUGIN_PATH))
                       .build();
        REQUIRE_FALSE(set.has_value());
        CHECK(destroy_marks(marker.str()) == "d");
    }

    SUBCASE("a plan_duql that does not parse") {
        ::setenv("REJECT_DESTROY_PLAN", "this is ((( not a query", 1);
        auto set = plugins::host::Plugins::builder()
                       .add(dstd::Path(REJECT_DESTROY_PLUGIN_PATH),
                            dstd::String("{\"n\": 1}"))
                       .build();
        REQUIRE_FALSE(set.has_value());
        CHECK(set.error().message().find("does not parse") !=
              dstd::String::npos);
        CHECK(destroy_marks(marker.str()) == "d");
    }
    ::unsetenv("REJECT_DESTROY_PLAN");
    ::unsetenv("REJECT_DESTROY_MARKER");
}

using View = dftracer::utils::trace::views::View;
using ViewFile = dftracer::utils::trace::views::ViewFile;

#ifndef FACTORY_REGISTERS_OP_PLUGIN_PATH
#error "FACTORY_REGISTERS_OP_PLUGIN_PATH must be defined by CMake"
#endif
#ifndef FACTORY_ESCAPES_PLUGIN_PATH
#error "FACTORY_ESCAPES_PLUGIN_PATH must be defined by CMake"
#endif
#ifndef BUILDER_PLUGIN_PATH
#error "BUILDER_PLUGIN_PATH must be defined by CMake"
#endif
#ifndef REJECT_DESTROY_PLUGIN_PATH
#error "REJECT_DESTROY_PLUGIN_PATH must be defined by CMake"
#endif

namespace {

constexpr int EVENTS = 64;

ViewFile make_trace(dftu_utils_test::TestEnvironment& env,
                    dstd::CStringView tag) {
    return test_plugin_common::indexed_events(env, tag, EVENTS);
}

}  // namespace

TEST_CASE("an op registered by the factory is live before the scan") {
    auto set = plugins::host::Plugins::builder()
                   .add(dstd::Path(FACTORY_REGISTERS_OP_PLUGIN_PATH))
                   .build();
    INFO((set.has_value() ? dstd::String{}
                          : dstd::String(set.error().message())));
    REQUIRE(set.has_value());

    // Registration happened at load, so the op resolves before any batch has
    // been produced. That is the whole point of handing the factory a host.
    const dftu_op_desc* op = dftu_op_find("factory_registers_op.double_rows");
    REQUIRE(op != nullptr);

    dftu_utils_test::TestEnvironment env(0);
    REQUIRE(env.is_valid());
    View view = View::from_files({make_trace(env, "regop")});
    plugins::host::PluginRun run =
        test_plugin_common::run_set(*set, view, "factory-host");

    const auto total =
        test_plugin_common::result_pod<std::int64_t>(run, "doubled_rows");
    CHECK(total == 2 * EVENTS);
}

TEST_CASE("describe() lists the ops a plugin's factory registered") {
    auto set = plugins::host::Plugins::builder()
                   .add(dstd::Path(FACTORY_REGISTERS_OP_PLUGIN_PATH))
                   .build();
    INFO((set.has_value() ? dstd::String{}
                          : dstd::String(set.error().message())));
    REQUIRE(set.has_value());

    auto info = set->describe();
    REQUIRE(info.size() == 1);
    // The signature comes from the registry, not from the plugin: an author
    // reading --describe needs to know how to call the op, not just that it
    // is there.
    REQUIRE(info[0].ops.size() == 1);
    // series in, scalar out, so the registry classes it as an aggregate.
    CHECK(info[0].ops[0] ==
          "factory_registers_op.double_rows(series) -> i64 [aggregate]");
}

TEST_CASE(
    "an op registered by a destroyed plugin is gone from the registry, and "
    "the plugin can be reloaded") {
    {
        auto set = plugins::host::Plugins::builder()
                       .add(dstd::Path(FACTORY_REGISTERS_OP_PLUGIN_PATH))
                       .build();
        INFO((set.has_value() ? dstd::String{}
                              : dstd::String(set.error().message())));
        REQUIRE(set.has_value());
        REQUIRE(dftu_op_find("factory_registers_op.double_rows") != nullptr);
    }  // `set` destructs here: destroy() then dlclose unmaps the plugin.

    // A lookup after unload must come back NULL, not strcmp a name that lived
    // in the now-unmapped .so.
    CHECK(dftu_op_find("factory_registers_op.double_rows") == nullptr);

    // Reloading the same plugin must not be refused as an existing
    // registration (a stale entry would otherwise trip "no silent
    // shadowing").
    auto set2 = plugins::host::Plugins::builder()
                    .add(dstd::Path(FACTORY_REGISTERS_OP_PLUGIN_PATH))
                    .build();
    INFO((set2.has_value() ? dstd::String{}
                           : dstd::String(set2.error().message())));
    REQUIRE(set2.has_value());
    CHECK(dftu_op_find("factory_registers_op.double_rows") != nullptr);
}

TEST_CASE("the scan-time host refuses to register an op") {
    auto set = plugins::host::Plugins::builder()
                   .add(dstd::Path(SCAN_REGISTERS_OP_PLUGIN_PATH))
                   .build();
    plugins::host::PluginRun run = test_plugin_common::require_run(
        set, [](auto& env) { return make_trace(env, "scanreg"); },
        "factory-host");

    // The plugin records whether register_op said no from on_batch.
    const auto refused = test_plugin_common::result_pod<std::int64_t>(
        run, "scan_register_refused");
    CHECK(refused == 1);

    // And nothing reached the registry, so no dangling entry survives the set.
    CHECK(dftu_op_find("scan_registers_op.late") == nullptr);
}

TEST_CASE("the C++ builder registers a fold, an op and a state at once") {
    auto set = plugins::host::Plugins::builder()
                   .add(dstd::Path(BUILDER_PLUGIN_PATH))
                   .build();
    INFO((set.has_value() ? dstd::String{}
                          : dstd::String(set.error().message())));
    REQUIRE(set.has_value());

    CHECK(dftu_op_find("builder_plugin.double_rows") != nullptr);

    dftu_utils_test::TestEnvironment env(0);
    REQUIRE(env.is_valid());
    View view = View::from_files({make_trace(env, "builder")});
    plugins::host::PluginRun run =
        test_plugin_common::run_set(*set, view, "factory-host");

    // The fold half and the registered-state half of the same factory.
    CHECK(test_plugin_common::result_text(run, "builder_plugin.rows") ==
          dstd::to_string(EVENTS));
    std::uint64_t want_dur = 0;
    for (int i = 0; i < EVENTS; ++i)
        want_dur += static_cast<std::uint64_t>(10 + i);
    CHECK(test_plugin_common::result_text(run, "builder_plugin.total_dur") ==
          dstd::to_string(want_dur));
}

TEST_CASE("a factory reaching past the registration surface fails the load") {
    auto set = plugins::host::Plugins::builder()
                   .add(dstd::Path(FACTORY_ESCAPES_PLUGIN_PATH))
                   .build();

    REQUIRE_FALSE(set.has_value());
    CHECK(set.error().message().find(DFTU_SVC_IO) != dstd::String::npos);
    CHECK(set.error().message().find("build-phase host") != dstd::String::npos);
    CHECK(set.error().message().find(FACTORY_ESCAPES_PLUGIN_PATH) !=
          dstd::String::npos);
}
