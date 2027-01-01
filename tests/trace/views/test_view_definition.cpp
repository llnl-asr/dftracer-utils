// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/types.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <doctest/doctest.h>

#include <cmath>
#include <cstdint>
#include <limits>

using namespace dftracer::utils;

using namespace dftracer::utils::trace::views;

TEST_SUITE("ViewDefinition") {
    TEST_CASE("ViewDefinition - Fluent builders") {
        ViewDefinition view;
        view.with_name("test_view")
            .with_description("A test view")
            .with_query(R"(cat == "POSIX")");

        CHECK(view.name == "test_view");
        CHECK(view.description == "A test view");
        CHECK(view.query.has_value());
    }

    TEST_CASE("ViewDefinition - metadata records are left out by default") {
        ViewDefinition view;
        CHECK_FALSE(view.include_metadata);
    }

    TEST_CASE("ViewDefinition - a parameter shows in the source") {
        constexpr double INF = std::numeric_limits<double>::infinity();
        const duql::LiteralValue values[] = {std::int64_t{5},
                                             5.5,
                                             dstd::String("5"),
                                             true,
                                             "a\"b\\c",
                                             std::uint64_t{UINT64_MAX},
                                             0x1p64,
                                             INF,
                                             -INF,
                                             std::nan("")};
        dstd::Set<dstd::String> sources;
        for (const auto& value : values) {
            duql::Params params;
            params.insert_or_assign("v0", duql::ParamValue{value});
            ViewDefinition view;
            view.with_query("size > $v0", params);
            REQUIRE(view.query.has_value());
            CAPTURE(view.query->source());
            CHECK(sources.insert(dstd::String(view.query->source())).second);
        }
        ViewDefinition view;
        view.with_query("size > $v0", {});
        CHECK_FALSE(view.query.has_value());
    }

    TEST_CASE("ViewDefinition - Predefined io_view") {
        auto view = ViewDefinition::io_view();
        CHECK(view.name == "io");
        CHECK(view.query.has_value());
    }

    TEST_CASE("ViewDefinition - Predefined compute_view") {
        auto view = ViewDefinition::compute_view();
        CHECK(view.name == "compute");
        CHECK(view.query.has_value());
    }

    TEST_CASE("ViewDefinition - Predefined dlio_view") {
        auto view = ViewDefinition::dlio_view();
        CHECK(view.name == "dlio");
        CHECK(view.query.has_value());
    }

    TEST_CASE("ViewDefinition - JSON round-trip") {
        ViewDefinition original;
        original.with_name("test_roundtrip")
            .with_description("Round-trip test")
            .with_query(R"(cat in ["POSIX", "STDIO"] and dur >= 10)");
        original.include_metadata = true;
        original.metadata_records = true;

        dstd::String json = dstd::String(original.to_json());
        CHECK(!json.empty());

        auto restored = ViewDefinition::from_json(dstd::String(json));
        CHECK(restored.name == "test_roundtrip");
        CHECK(restored.description == "Round-trip test");
        CHECK(restored.query.has_value());
        CHECK(restored.include_metadata);
        CHECK(restored.metadata_records);
    }

    TEST_CASE("ViewDefinition - JSON round-trip with no query") {
        ViewDefinition original;
        original.with_name("empty").with_description("No query");

        dstd::String json = dstd::String(original.to_json());
        auto restored = ViewDefinition::from_json(dstd::String(json));

        CHECK(restored.name == "empty");
        CHECK_FALSE(restored.query.has_value());
        CHECK_FALSE(restored.metadata_records);
    }
}
