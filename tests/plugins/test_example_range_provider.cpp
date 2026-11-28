// SPDX-License-Identifier: MIT
// The examples/plugins/range_provider.cpp provider, reached the way any C
// caller reaches a provider: dftu_lazyframe_from_provider. The table is built
// in code, so this proves the example's scan, its projection and its `rows`
// config key, none of which a golden .test file can reach.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/host/plugins.h>
#include <doctest/doctest.h>
#include <plugins/c_frame_values.h>

#include <cstdint>
#include <initializer_list>

using namespace dftracer::utils;

#ifndef RANGE_PROVIDER_PLUGIN_PATH
#error "RANGE_PROVIDER_PLUGIN_PATH must be defined by CMake"
#endif

namespace {

dstd::Result<plugins::host::Plugins> load(dstd::StringView config_json = {}) {
    auto builder = plugins::host::Plugins::builder();
    if (config_json.empty())
        return builder.add(dstd::Path(RANGE_PROVIDER_PLUGIN_PATH)).build();
    return builder
        .add(dstd::Path(RANGE_PROVIDER_PLUGIN_PATH), dstd::String(config_json))
        .build();
}

dstd::Vector<std::int64_t> i64_column(const dftu_dataframe* df,
                                      dstd::CStringView name) {
    return plugin_test::c_i64_column(df, name, true);
}

// The plan and its collected table; both are freed with the struct.
struct Collected {
    dftu_lazyframe* plan;
    dftu_dataframe* out;

    Collected(dftu_lazyframe* p, dftu_dataframe* o) : plan(p), out(o) {}
    Collected(const Collected&) = delete;
    Collected& operator=(const Collected&) = delete;
    ~Collected() {
        dftu_dataframe_free(out);
        dftu_lazyframe_free(plan);
    }
};

// The numbers table, projected to `names` when there are any, and collected.
Collected collect_numbers(std::initializer_list<dstd::CStringView> names) {
    dftu_lazyframe* frame =
        dftu_lazyframe_from_provider("range_provider.numbers");
    REQUIRE(frame);
    dftu_lazyframe* plan = frame;
    if (names.size() != 0) {
        dstd::Vector<const char*> columns;
        for (const dstd::CStringView& name : names)
            columns.push_back(name.c_str());
        plan = dftu_lazyframe_select(frame, columns.data(),
                                     static_cast<std::int32_t>(columns.size()));
        dftu_lazyframe_free(frame);
        REQUIRE(plan);
    }
    dftu_dataframe* out = dftu_lazyframe_collect(plan, -1);
    REQUIRE(out);
    if (names.size() != 0)
        REQUIRE(dftu_dataframe_num_columns(out) ==
                static_cast<std::int32_t>(names.size()));
    return Collected(plan, out);
}

dstd::Vector<std::int64_t> indexes() { return {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}; }

dstd::Vector<std::int64_t> squares() {
    return {0, 1, 4, 9, 16, 25, 36, 49, 64, 81};
}

}  // namespace

TEST_CASE("the example provider builds a table of squares") {
    auto plugins = load();
    REQUIRE(plugins.has_value());

    const Collected table = collect_numbers({});
    CHECK(dftu_dataframe_num_columns(table.out) == 2);
    CHECK(i64_column(table.out, "i") == indexes());
    CHECK(i64_column(table.out, "square") == squares());
}

TEST_CASE("the rows config key sets the table size") {
    auto plugins = load(R"({"rows": 4})");
    REQUIRE(plugins.has_value());

    const Collected table = collect_numbers({});
    CHECK(dftu_dataframe_num_rows(table.out) == 4);
    CHECK(i64_column(table.out, "square") ==
          dstd::Vector<std::int64_t>{0, 1, 4, 9});
}

TEST_CASE("a projection keeps exactly the columns it names, in its order") {
    auto plugins = load();
    REQUIRE(plugins.has_value());
    const Collected table = collect_numbers({"square", "i"});
    CHECK(dstd::String(dftu_dataframe_column_name(table.out, 0)) == "square");
    CHECK(dstd::String(dftu_dataframe_column_name(table.out, 1)) == "i");
    CHECK(i64_column(table.out, "square") == squares());
    CHECK(i64_column(table.out, "i") == indexes());
}

TEST_CASE("a repeated projection name gives the column twice") {
    auto plugins = load();
    REQUIRE(plugins.has_value());
    const Collected table = collect_numbers({"i", "i"});
    CHECK(dstd::String(dftu_dataframe_column_name(table.out, 0)) == "i");
    CHECK(dstd::String(dftu_dataframe_column_name(table.out, 1)) == "i");
    CHECK(i64_column(table.out, "i") == indexes());
}

TEST_CASE("a projection keeps only the column it names") {
    auto plugins = load();
    REQUIRE(plugins.has_value());

    const Collected table = collect_numbers({"square"});
    CHECK(dstd::String(dftu_dataframe_column_name(table.out, 0)) == "square");
    CHECK(i64_column(table.out, "square") == squares());
}
