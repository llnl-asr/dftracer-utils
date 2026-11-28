// SPDX-License-Identifier: MIT
// A column a plugin builds borrows the plugin's buffer and carries a release
// callback that lives in the plugin library. The host unloads the plugin while
// the frame that holds that column is still alive, so the library must stay
// mapped until the last borrowed column is freed, and the release callback must
// run before the library closes.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/plugins/host/plugins.h>
#include <dlfcn.h>
#include <doctest/doctest.h>
#include <plugins/plugin_marker.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>

using namespace dftracer::utils;

#ifndef BORROWED_FRAME_PLUGIN_PATH
#error "BORROWED_FRAME_PLUGIN_PATH must be defined by CMake"
#endif

namespace {

bool library_mapped() {
    return plugin_test::library_mapped(BORROWED_FRAME_PLUGIN_PATH);
}

// The marker file the plugin appends to ('r' per release, 'p' at its destroy).
struct Marker : plugin_test::Marker {
    Marker()
        : plugin_test::Marker("/tmp/dftu_borrowed_XXXXXX",
                              "BORROWED_FRAME_PLUGIN_MARKER") {}
};

dftu_dataframe* input_frame() {
    const std::int64_t ids[] = {1, 2};
    const char* names[] = {"id"};
    dftu_series* column =
        dftu_series_new_flat(DFTU_TYPE_INT64, ids, 2, nullptr);
    if (column == nullptr) return nullptr;
    return dftu_dataframe_new(names, &column, 1);
}

dstd::Result<plugins::host::Plugins> load_plugin() {
    return plugins::host::Plugins::Builder()
        .add(dstd::Path(BORROWED_FRAME_PLUGIN_PATH))
        .build();
}

// The loaded plugin set.
dstd::Optional<plugins::host::Plugins> require_loaded() {
    auto built = load_plugin();
    REQUIRE(built.has_value());
    return std::move(built).value();
}

// The frame the plugin op `name` gives for the input frame.
dftu_dataframe* require_op_frame(dstd::CStringView name) {
    INFO("op " << name.c_str());
    const dftu_op_desc* op = dftu_op_find(name.c_str());
    REQUIRE(op != nullptr);
    dftu_dataframe* in = input_frame();
    REQUIRE(in != nullptr);
    const dftu_dataframe* operands[] = {in};
    dftu_dataframe* out = dftu_op_run_frame(op, operands, 1, nullptr);
    dftu_dataframe_free(in);
    REQUIRE(out != nullptr);
    return out;
}

// The "value" column of `out` reads as {a, a + 1, a + 2}.
void check_values(const dftu_dataframe* out, std::int64_t a) {
    dftu_series* value = dftu_dataframe_column(out, "value");
    REQUIRE(value != nullptr);
    const auto* bytes =
        static_cast<const std::int64_t*>(dftu_series_data(value));
    REQUIRE(bytes != nullptr);
    CHECK(bytes[0] == a);
    CHECK(bytes[1] == a + 1);
    CHECK(bytes[2] == a + 2);
    dftu_series_free(value);
}

// Drops the plugin set while the frame of op `name` is alive: the frame keeps
// the library mapped, and freeing it runs the release callbacks that leave
// `released` in the marker, then the plugin's destroy, then the close.
void check_borrow_outlives_plugin(dstd::CStringView name, std::int64_t first,
                                  dstd::StringView released) {
    INFO("op " << name.c_str());
    Marker marker;
    REQUIRE(marker.ok());

    dstd::Optional<plugins::host::Plugins> loaded = require_loaded();
    dftu_dataframe* out = require_op_frame(name);

    loaded.reset();
    CHECK(marker.text().empty());
    CHECK(library_mapped());

    check_values(out, first);

    dftu_dataframe_free(out);
    CHECK(marker.text() == released);
    CHECK_FALSE(library_mapped());
}

}  // namespace

TEST_CASE("a column borrowed through the C ABI outlives the plugin library") {
    // The release callback runs once, then the plugin's destroy.
    check_borrow_outlives_plugin("borrowed_frame_plugin.abi", 7, "rp");
}

TEST_CASE("a column the SDK builder borrows outlives the plugin library") {
    // The SDK's release callback keeps no marker; only the destroy shows.
    check_borrow_outlives_plugin("borrowed_frame_plugin.sdk", 4, "p");
}

TEST_CASE(
    "a second load of the same library does not drop the first one's pin") {
    Marker marker;
    REQUIRE(marker.ok());

    dstd::Optional<plugins::host::Plugins> loaded = require_loaded();
    {
        // The same file again: it maps at the same base and fails on the names
        // the first set already registered, so its library dies at once.
        auto again = load_plugin();
        CHECK_FALSE(again.has_value());
    }

    dftu_dataframe* out = require_op_frame("borrowed_frame_plugin.abi");

    loaded.reset();
    CHECK(library_mapped());

    dftu_dataframe_free(out);
    CHECK_FALSE(library_mapped());
}
