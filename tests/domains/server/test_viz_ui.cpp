// SPDX-License-Identifier: MIT
// Only the server program holds viz/ui.cpp, so this test builds the file too.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/server/trace_api.h>
#include <dftracer/utils/domains/server/viz_api.h>
#include <dftracer/utils/domains/server/viz_ui.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <domains/server/viz_serve.h>
#include <simdjson.h>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;
using namespace dftracer::utils::domains::server::viz_test;

namespace dftracer::utils::domains::server {
// The built pages, which the server embeds.
dstd::StringView viz_index_html() { return "<p>viewer</p>"; }
dstd::StringView viz_api_page_html() { return "<p>explorer</p>"; }
}  // namespace dftracer::utils::domains::server

namespace {

dstd::String text(simdjson::simdjson_result<simdjson::dom::element> v) {
    dstd::StringView out;
    REQUIRE(v.get(out) == simdjson::SUCCESS);
    return dstd::String(out);
}

dstd::String content_type(const HttpResponse& answer) {
    for (const auto& [name, value] : answer.headers)
        if (name == "Content-Type") return value;
    return {};
}

}  // namespace

TEST_CASE("the OpenAPI document names each route once") {
    const auto s = serve("viz_ui", make_trace(10), /*with_trace_api=*/true);
    register_viz_ui(s->router);
    // A route with text that JSON must escape.
    s->router.post(
        "/api/\"odd\"",
        [](const HttpRequest&, const QueryParams&)
            -> coro::CoroTask<HttpResponse> { co_return HttpResponse::ok(""); },
        RouteDoc{"Line\nand \"quote\" \\.",
                 "T\"ag",
                 {{"a\"b", "", true, "\"x\""}},
                 ""});

    const HttpResponse answer = respond(s->router, "/api/openapi.json");
    CHECK(answer.status_code == 200);
    CHECK(content_type(answer) == "application/json");
    simdjson::dom::parser parser;
    simdjson::dom::element root;
    REQUIRE(parser.parse(simdjson::padded_string(answer.body)).get(root) ==
            simdjson::SUCCESS);
    CHECK(text(root["openapi"]) == "3.1.0");
    CHECK(!text(root["info"]["title"]).empty());
    CHECK(!text(root["info"]["version"]).empty());

    simdjson::dom::object paths;
    REQUIRE(root["paths"].get(paths) == simdjson::SUCCESS);
    dstd::Set<dstd::String> named, path_names, route_params;
    for (const auto [path, item] : paths) {
        simdjson::dom::object methods;
        REQUIRE(item.get(methods) == simdjson::SUCCESS);
        CHECK(methods.size() > 0);
        CHECK(path_names.insert(dstd::String(path)).second);
        for (const auto [method, operation] : methods) {
            const dstd::String route = dstd::fmt<"{} {}">(method, path);
            CAPTURE(route);
            CHECK(named.insert(route).second);
            CHECK(!text(operation["summary"]).empty());
            CHECK(!text(operation["tags"].at(0)).empty());
            CHECK(!text(operation["responses"]["200"]["description"]).empty());
            simdjson::dom::array params;
            REQUIRE(operation["parameters"].get(params) == simdjson::SUCCESS);
            dstd::Set<dstd::String> names;
            for (const simdjson::dom::element p : params) {
                CHECK(names.insert(text(p["name"])).second);
                route_params.insert(dstd::fmt<"{} {}">(path, text(p["name"])));
                CHECK(text(p["in"]) == "query");
                CHECK(p["required"].is_bool());
                CHECK(text(p["schema"]["type"]) == "string");
            }
        }
    }

    // The two pages are no part of the API.
    dstd::Set<dstd::String> expected;
    for (const auto& route : s->router.routes())
        if (route.path != "/" && route.path != "/index.html")
            expected.insert(dstd::fmt<"{} {}">(
                route.method == "GET" ? "get" : "post", route.path));
    CHECK(named == expected);
    CHECK(named.count("get /api/viz/proctree") == 1);
    CHECK(named.count("post /api/cancel") == 1);
    CHECK(route_params.count("/api/viz/proctree ts_normalize") == 1);
    CHECK(route_params.count("/api/viz/untimed file") == 1);

    simdjson::dom::element odd;
    REQUIRE(paths["/api/\"odd\""]["post"].get(odd) == simdjson::SUCCESS);
    CHECK(text(odd["summary"]) == "Line\nand \"quote\" \\.");
    CHECK(text(odd["parameters"].at(0)["schema"]["default"]) == "\"x\"");
}

TEST_CASE("the pages answer with HTML") {
    Router router;
    register_viz_ui(router);
    for (const char* path : {"/", "/index.html", "/api"}) {
        CAPTURE(path);
        const auto answer = respond(router, path);
        CHECK(answer.status_code == 200);
        CHECK(content_type(answer) == "text/html; charset=utf-8");
        CHECK(answer.body == (dstd::StringView(path) == "/api"
                                  ? viz_api_page_html()
                                  : viz_index_html()));
    }
}

TEST_CASE("a long text is escaped whole") {
    dstd::String summary;
    for (int i = 0; i < 9000; ++i) summary += dstd::fmt<"{}\"\\\n\x01">(i);
    Router router;
    register_viz_ui(router);
    router.get(
        "/long",
        [](const HttpRequest&, const QueryParams&)
            -> coro::CoroTask<HttpResponse> { co_return HttpResponse::ok(); },
        RouteDoc{summary, "Meta", {}, ""});
    const dstd::String body = get_body(router, "/api/openapi.json");
    simdjson::dom::parser parser;
    simdjson::dom::element root;
    REQUIRE(parser.parse(simdjson::padded_string(body)).get(root) ==
            simdjson::SUCCESS);
    CHECK(text(root["paths"]["/long"]["get"]["summary"]) == summary);
}

TEST_CASE("an answer text that gets no memory is an error") {
    constexpr std::size_t MIB = std::size_t{1} << 20;
    auto s = serve("viz_ui_memory", make_trace(10), /*with_trace_api=*/true);
    register_viz_ui(s->router);
    for (int i = 0; i < 16; ++i) {
        RouteDoc doc;
        doc.summary = "large";
        doc.response_example = '"' + dstd::String(MIB, 'x') + '"';
        s->router.get(
            "/large/" + dstd::to_string(i),
            [](const HttpRequest&,
               const QueryParams&) -> coro::CoroTask<HttpResponse> {
                co_return HttpResponse::ok();
            },
            std::move(doc));
    }
    check_refused(*s, "/api/openapi.json", 8 * MIB, "json answer");
}
