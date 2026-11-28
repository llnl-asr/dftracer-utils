// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>

using namespace dftracer::utils;

using namespace dftracer::utils::domains::server;

namespace {

// A plain-text answer: its status, its text, its body and one text/plain
// header.
void check_text_response(const HttpResponse& resp, int code,
                         dstd::StringView status_text, dstd::StringView body) {
    CHECK(resp.status_code == code);
    CHECK(resp.status_text == status_text);
    CHECK(resp.body == body);
    REQUIRE(resp.headers.size() == 1);
    CHECK(resp.headers[0].second == "text/plain");
}

}  // namespace

// ============================================================================
// Factory methods
// ============================================================================

TEST_CASE("HttpResponse - ok() empty body") {
    auto resp = HttpResponse::ok();

    CHECK(resp.status_code == 200);
    CHECK(resp.status_text == "OK");
    CHECK(resp.body.empty());
    CHECK(resp.headers.empty());
}

TEST_CASE("HttpResponse - ok() with JSON body") {
    auto resp = HttpResponse::ok("{\"count\":42}", "application/json");

    CHECK(resp.status_code == 200);
    CHECK(resp.status_text == "OK");
    CHECK(resp.body == "{\"count\":42}");
    REQUIRE(resp.headers.size() == 1);
    CHECK(resp.headers[0].first == "Content-Type");
    CHECK(resp.headers[0].second == "application/json");
}

TEST_CASE("HttpResponse - ok() with custom content type") {
    auto resp = HttpResponse::ok("hello", "text/plain");

    CHECK(resp.status_code == 200);
    REQUIRE(resp.headers.size() == 1);
    CHECK(resp.headers[0].second == "text/plain");
}

TEST_CASE("HttpResponse - not_found()") {
    auto resp = HttpResponse::not_found();

    check_text_response(resp, 404, "Not Found", "Not Found");
    CHECK(resp.headers[0].first == "Content-Type");
}

TEST_CASE("HttpResponse - bad_request()") {
    auto resp = HttpResponse::bad_request("missing 'file' parameter");

    check_text_response(resp, 400, "Bad Request", "missing 'file' parameter");
}

TEST_CASE("HttpResponse - internal_error()") {
    auto resp = HttpResponse::internal_error("something went wrong");

    check_text_response(resp, 500, "Internal Server Error",
                        "something went wrong");
}

// ============================================================================
// Serialization
// ============================================================================

TEST_CASE("HttpResponse - serialize_headers adds Content-Length") {
    auto resp = HttpResponse::ok("{}", "application/json");
    auto headers = resp.serialize_headers();

    CHECK(headers.find("HTTP/1.1 200 OK\r\n") != dstd::String::npos);
    CHECK(headers.find("Content-Type: application/json\r\n") !=
          dstd::String::npos);
    CHECK(headers.find("Content-Length: 2\r\n") != dstd::String::npos);
    // Ends with blank line
    CHECK(headers.size() >= 4);
    CHECK(headers.ends_with("\r\n"));
}

TEST_CASE(
    "HttpResponse - serialize_headers omits Content-Length for empty "
    "body") {
    auto resp = HttpResponse::ok();
    auto headers = resp.serialize_headers();

    CHECK(headers.find("Content-Length") == dstd::String::npos);
}

TEST_CASE(
    "HttpResponse - serialize_headers does not duplicate Content-Length") {
    HttpResponse resp;
    resp.status_code = 200;
    resp.status_text = "OK";
    resp.headers = {{"Content-Length", "5"}};
    resp.body = "hello";

    auto headers = resp.serialize_headers();

    // Should only have one Content-Length header
    auto first = headers.find("Content-Length");
    auto second = headers.find("Content-Length", first + 1);
    CHECK(first != dstd::String::npos);
    CHECK(second == dstd::String::npos);
}

TEST_CASE("HttpResponse - full serialize") {
    auto resp = HttpResponse::ok("test body", "text/plain");
    auto full = resp.serialize();

    CHECK(full.find("HTTP/1.1 200 OK\r\n") == 0);
    CHECK(full.find("Content-Type: text/plain\r\n") != dstd::String::npos);
    CHECK(full.find("Content-Length: 9\r\n") != dstd::String::npos);
    // Body comes after \r\n\r\n
    auto body_start = full.find("\r\n\r\n");
    REQUIRE(body_start != dstd::String::npos);
    CHECK(full.substr(body_start + 4) == "test body");
}

TEST_CASE("HttpResponse - serialize 404") {
    auto resp = HttpResponse::not_found();
    auto full = resp.serialize();

    CHECK(full.find("HTTP/1.1 404 Not Found\r\n") == 0);
    auto body_start = full.find("\r\n\r\n");
    REQUIRE(body_start != dstd::String::npos);
    CHECK(full.substr(body_start + 4) == "Not Found");
}

// ============================================================================
// Custom response construction
// ============================================================================

TEST_CASE("HttpResponse - custom headers") {
    HttpResponse resp;
    resp.status_code = 200;
    resp.status_text = "OK";
    resp.headers = {
        {"Content-Type", "application/x-ndjson"},
        {"Transfer-Encoding", "chunked"},
        {"X-Custom", "value"},
    };
    resp.body = "";

    auto headers = resp.serialize_headers();
    CHECK(headers.find("Content-Type: application/x-ndjson\r\n") !=
          dstd::String::npos);
    CHECK(headers.find("Transfer-Encoding: chunked\r\n") != dstd::String::npos);
    CHECK(headers.find("X-Custom: value\r\n") != dstd::String::npos);
    // No Content-Length since body is empty
    CHECK(headers.find("Content-Length") == dstd::String::npos);
}
