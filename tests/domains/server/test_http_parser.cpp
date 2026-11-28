// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/server/http_parser.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>

#include <cstring>

using namespace dftracer::utils;

using namespace dftracer::utils::domains::server::parser;

namespace {

// Parses a complete request; the byte count it used goes to `consumed`.
ParsedRequest parse_ok(dstd::StringView raw, int* consumed = nullptr) {
    ParsedRequest req;
    const int used = parse_request(raw, req);
    REQUIRE(used > 0);
    if (consumed) *consumed = used;
    return req;
}

int parse_status(dstd::StringView raw) {
    ParsedRequest req;
    return parse_request(raw, req);
}

void check_header(const ParsedRequest& req, std::size_t index,
                  dstd::StringView name, dstd::StringView value) {
    INFO("header " << index);
    CHECK(req.headers[index].name == name);
    CHECK(req.headers[index].value == value);
}

}  // namespace

// ============================================================================
// Valid GET requests
// ============================================================================

TEST_CASE("HttpParser - simple GET request") {
    dstd::String raw =
        "GET /api/files HTTP/1.1\r\n"
        "Host: localhost\r\n"
        "\r\n";

    int consumed = 0;
    ParsedRequest req = parse_ok(raw, &consumed);
    CHECK(consumed == static_cast<int>(raw.size()));
    CHECK(req.method == "GET");
    CHECK(req.path == "/api/files");
    CHECK(req.minor_version == 1);
    REQUIRE(req.headers.size() == 1);
    check_header(req, 0, "Host", "localhost");
}

TEST_CASE("HttpParser - GET with query string") {
    dstd::String raw =
        "GET /api/events?limit=100&file=test.pfw.gz HTTP/1.1\r\n"
        "Host: localhost:8080\r\n"
        "Accept: application/json\r\n"
        "\r\n";

    ParsedRequest req = parse_ok(raw);
    CHECK(req.method == "GET");
    CHECK(req.path == "/api/events?limit=100&file=test.pfw.gz");
    CHECK(req.minor_version == 1);
    REQUIRE(req.headers.size() == 2);
    check_header(req, 0, "Host", "localhost:8080");
    check_header(req, 1, "Accept", "application/json");
}

TEST_CASE("HttpParser - multiple headers") {
    dstd::String raw =
        "GET / HTTP/1.1\r\n"
        "Host: example.com\r\n"
        "User-Agent: test/1.0\r\n"
        "Accept: */*\r\n"
        "Connection: keep-alive\r\n"
        "\r\n";

    ParsedRequest req = parse_ok(raw);
    CHECK(req.method == "GET");
    CHECK(req.path == "/");
    REQUIRE(req.headers.size() == 4);
    CHECK(req.headers[0].name == "Host");
    CHECK(req.headers[1].name == "User-Agent");
    CHECK(req.headers[2].name == "Accept");
    check_header(req, 3, "Connection", "keep-alive");
}

TEST_CASE("HttpParser - HTTP/1.0") {
    dstd::String raw =
        "GET /index.html HTTP/1.0\r\n"
        "Host: localhost\r\n"
        "\r\n";

    ParsedRequest req = parse_ok(raw);
    CHECK(req.method == "GET");
    CHECK(req.path == "/index.html");
    CHECK(req.minor_version == 0);
}

TEST_CASE("HttpParser - no headers") {
    dstd::String raw =
        "GET /path HTTP/1.1\r\n"
        "\r\n";

    ParsedRequest req = parse_ok(raw);
    CHECK(req.method == "GET");
    CHECK(req.path == "/path");
    CHECK(req.headers.empty());
}

// ============================================================================
// POST requests
// ============================================================================

TEST_CASE("HttpParser - POST request with body indication") {
    dstd::String raw =
        "POST /api/data HTTP/1.1\r\n"
        "Host: localhost\r\n"
        "Content-Length: 13\r\n"
        "Content-Type: text/plain\r\n"
        "\r\n"
        "Hello, World!";

    // Parser only parses headers, not body.
    // consumed should point to end of headers.
    ParsedRequest req = parse_ok(raw);
    CHECK(req.method == "POST");
    CHECK(req.path == "/api/data");
    REQUIRE(req.headers.size() == 3);
    check_header(req, 1, "Content-Length", "13");
}

// ============================================================================
// Bare LF line endings (tolerated)
// ============================================================================

TEST_CASE("HttpParser - bare LF line endings") {
    dstd::String raw =
        "GET /path HTTP/1.1\n"
        "Host: localhost\n"
        "\n";

    ParsedRequest req = parse_ok(raw);
    CHECK(req.method == "GET");
    CHECK(req.path == "/path");
    REQUIRE(req.headers.size() == 1);
    CHECK(req.headers[0].name == "Host");
}

// ============================================================================
// Header value trimming
// ============================================================================

TEST_CASE("HttpParser - header value with leading/trailing whitespace") {
    dstd::String raw =
        "GET / HTTP/1.1\r\n"
        "Host:   localhost   \r\n"
        "\r\n";

    ParsedRequest req = parse_ok(raw);
    REQUIRE(req.headers.size() == 1);
    // Leading OWS after colon is consumed by parser, trailing
    // whitespace trimmed.
    CHECK(req.headers[0].value == "localhost");
}

// ============================================================================
// Incomplete requests (returns -2)
// ============================================================================

TEST_CASE("HttpParser - incomplete request (no terminating CRLF)") {
    dstd::String raw =
        "GET /api/files HTTP/1.1\r\n"
        "Host: localhost\r\n";

    CHECK(parse_status(raw) == -2);
}

TEST_CASE("HttpParser - empty buffer") {
    ParsedRequest req;
    int result = parse_request(dstd::StringView(), req);
    CHECK(result == -2);
}

TEST_CASE("HttpParser - partial request line") {
    dstd::String raw = "GET /path";

    CHECK(parse_status(raw) == -2);
}

// ============================================================================
// Malformed requests (returns -1)
// ============================================================================

TEST_CASE("HttpParser - missing HTTP version") {
    dstd::String raw =
        "GET /path\r\n"
        "\r\n";

    CHECK(parse_status(raw) == -1);
}

TEST_CASE("HttpParser - bad HTTP version string") {
    dstd::String raw =
        "GET /path HTPP/1.1\r\n"
        "\r\n";

    CHECK(parse_status(raw) == -1);
}

TEST_CASE("HttpParser - control character in path") {
    dstd::String raw =
        "GET /path\x01more HTTP/1.1\r\n"
        "\r\n";

    CHECK(parse_status(raw) == -1);
}

// ============================================================================
// Edge cases
// ============================================================================

TEST_CASE("HttpParser - leading CRLF before request") {
    // Some clients send a leading CRLF after POST body.
    // Parser should tolerate it.
    dstd::String raw =
        "\r\n"
        "GET /api HTTP/1.1\r\n"
        "Host: localhost\r\n"
        "\r\n";

    ParsedRequest req = parse_ok(raw);
    CHECK(req.method == "GET");
    CHECK(req.path == "/api");
}

TEST_CASE("HttpParser - path with encoded characters") {
    dstd::String raw =
        "GET /api/files/info?file=%2Ftmp%2Ftest.pfw.gz HTTP/1.1\r\n"
        "Host: localhost\r\n"
        "\r\n";

    ParsedRequest req = parse_ok(raw);
    CHECK(req.method == "GET");
    // Parser does NOT decode percent-encoding; it preserves raw path.
    CHECK(req.path == "/api/files/info?file=%2Ftmp%2Ftest.pfw.gz");
}

TEST_CASE("HttpParser - extra data after headers is not consumed") {
    dstd::String raw =
        "GET / HTTP/1.1\r\n"
        "Host: localhost\r\n"
        "\r\n"
        "extra data here";

    int consumed = 0;
    ParsedRequest req = parse_ok(raw, &consumed);
    // consumed should NOT include the extra data
    CHECK(consumed < static_cast<int>(raw.size()));
    CHECK(req.method == "GET");
}
