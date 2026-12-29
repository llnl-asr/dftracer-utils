// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/origin_policy.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <testing_runtime.h>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;

namespace {

OriginPolicy policy_with(dstd::StringView pattern) {
    OriginPolicy policy;
    REQUIRE(policy.allow(pattern).has_value());
    return policy;
}

HttpResponse ask(OriginPolicy policy, dstd::StringView headers,
                 dstd::StringView token = {}, dstd::StringView method = "GET",
                 dstd::StringView path = "/a") {
    Router router;
    router.set_auth_token(dstd::String(token));
    router.set_origin_policy(std::move(policy));
    router.get(dstd::String(path),
               [](const HttpRequest&,
                  const QueryParams&) -> coro::CoroTask<HttpResponse> {
                   co_return HttpResponse::ok("a");
               });
    const auto text =
        dstd::fmt<"{} {} HTTP/1.1\r\n{}\r\n">(method, path, headers);
    HttpRequest req;
    REQUIRE(req.parse(text) > 0);
    return dftu_utils_test::run_here(router.handle(req));
}

dstd::String header_of(const HttpResponse& resp, dstd::StringView name) {
    for (const auto& [key, value] : resp.headers)
        if (key == name) return value;
    return {};
}

constexpr dstd::StringView ALLOW = "Access-Control-Allow-Origin";
constexpr dstd::StringView VARY = "Origin, Sec-Fetch-Site, Sec-Fetch-Dest";

}  // namespace

TEST_CASE("only the server's own page and VS Code read it by default") {
    const OriginPolicy policy;
    CHECK(policy.allows_origin("http://localhost:8080", "localhost:8080"));
    CHECK(policy.allows_origin("https://127.0.0.1", "127.0.0.1"));
    CHECK(policy.allows_origin("vscode-webview://0a1b", "localhost:8080"));
    CHECK_FALSE(
        policy.allows_origin("http://localhost:3000", "localhost:8080"));
    CHECK_FALSE(policy.allows_origin("https://evil.example", "localhost:8080"));
    CHECK_FALSE(policy.allows_origin("null", "localhost:8080"));
    CHECK_FALSE(policy.allows_origin("http://", ""));
}

TEST_CASE("a pattern allows its origins and no other") {
    const auto exact = policy_with("https://my.site");
    CHECK(exact.allows_origin("https://MY.site", "localhost"));
    CHECK_FALSE(
        exact.allows_origin("https://my.site.evil.example", "localhost"));
    CHECK_FALSE(exact.allows_origin("http://my.site", "localhost"));

    const auto any_port = policy_with("http://localhost:*");
    CHECK(any_port.allows_origin("http://localhost:5173", "localhost:8080"));
    CHECK_FALSE(any_port.allows_origin("http://localhost.evil.example:80",
                                       "localhost:8080"));

    const auto subdomain = policy_with("https://*.my.site");
    CHECK(subdomain.allows_origin("https://a.my.site", "localhost"));
    CHECK_FALSE(subdomain.allows_origin("https://notmy.site", "localhost"));

    CHECK(policy_with("*").allows_origin("https://any.example", "localhost"));
}

TEST_CASE("a text that is no origin is refused") {
    OriginPolicy policy;
    for (const char* bad : {"", "my.site", "https://", "://my.site",
                            "https://my.site/", "https://*.my.site:*"}) {
        CAPTURE(bad);
        CHECK_FALSE(policy.allow(bad).has_value());
    }
}

TEST_CASE("a host name that a website can own is not answered") {
    OriginPolicy policy = policy_with("https://proxy.my.site");
    policy.allow_host_name("node12");
    for (const char* good :
         {"localhost", "localhost:8080", "a.localhost:80", "127.0.0.1:8080",
          "10.1.2.3", "[::1]:8080", "node12:8080", "proxy.my.site",
          "proxy.my.site:8443"}) {
        CAPTURE(good);
        CHECK(policy.allows_host(good));
    }
    for (const char* bad : {"evil.example:8080", "127.0.0.1.evil.example",
                            "localhost.evil.example", "node12.evil.example"}) {
        CAPTURE(bad);
        CHECK_FALSE(policy.allows_host(bad));
    }

    CHECK(policy_with("http://my.site:8080").allows_host("my.site"));
    CHECK(policy_with("https://*.my.site").allows_host("a.my.site:80"));
    CHECK(policy_with("*").allows_host("any.example"));
    CHECK_FALSE(policy_with("vscode-webview://a*").allows_host("a.example"));
}

TEST_CASE("the router names the allowed page in its answer") {
    const auto resp =
        ask({}, "Host: localhost\r\nOrigin: vscode-webview://x\r\n");
    CHECK(resp.status_code == 200);
    CHECK(header_of(resp, ALLOW) == "vscode-webview://x");
    CHECK(header_of(resp, "Vary") == VARY);

    const auto preflight =
        ask({}, "Host: localhost\r\nOrigin: vscode-webview://x\r\n", "secret",
            "OPTIONS");
    CHECK(preflight.status_code == 204);
    CHECK(header_of(preflight, ALLOW) == "vscode-webview://x");

    const auto denied =
        ask({}, "Host: localhost\r\nOrigin: vscode-webview://x\r\n", "secret");
    CHECK(denied.status_code == 401);
    CHECK(header_of(denied, ALLOW) == "vscode-webview://x");
}

TEST_CASE("the own page is answered for a browser with no fetch headers") {
    CHECK(ask({}, "Host: 10.1.2.3:80\r\nOrigin: http://10.1.2.3:80\r\n")
              .status_code == 200);
}

TEST_CASE("the router refuses another website") {
    const auto foreign =
        ask({}, "Host: localhost\r\nOrigin: https://evil.example\r\n");
    CHECK(foreign.status_code == 403);
    CHECK(header_of(foreign, ALLOW).empty());
    CHECK(header_of(foreign, "Vary") == VARY);

    CHECK(ask({}, "Host: evil.example\r\n").status_code == 403);
    CHECK(ask({}, "Host: evil.example\r\nOrigin: http://evil.example\r\n")
              .status_code == 403);
}

TEST_CASE("another website cannot start work with a load that has no origin") {
    const dstd::StringView image =
        "Host: localhost\r\nSec-Fetch-Site: cross-site\r\n"
        "Sec-Fetch-Mode: no-cors\r\nSec-Fetch-Dest: image\r\n";
    CHECK(ask({}, image, {}, "GET", "/api/a").status_code == 403);
    CHECK(ask({}, image).status_code == 200);

    CHECK(ask({},
              "Host: localhost\r\nSec-Fetch-Site: cross-site\r\n"
              "Sec-Fetch-Mode: navigate\r\nSec-Fetch-Dest: document\r\n",
              {}, "GET", "/api/a")
              .status_code == 200);
    CHECK(ask({}, "Host: localhost\r\nSec-Fetch-Site: same-origin\r\n", {},
              "GET", "/api/a")
              .status_code == 200);
}

TEST_CASE("the own page is answered behind a proxy that changes the host") {
    CHECK(ask({},
              "Host: localhost:8080\r\nOrigin: http://localhost:5173\r\n"
              "Sec-Fetch-Site: same-origin\r\n")
              .status_code == 200);
    CHECK(ask({},
              "Host: localhost:8080\r\nOrigin: http://localhost:5173\r\n"
              "Sec-Fetch-Site: same-site\r\n")
              .status_code == 403);
}

TEST_CASE("a page of the same name without TLS cannot read behind a proxy") {
    const auto policy = policy_with("https://my.site");
    CHECK(ask(policy,
              "Host: my.site\r\nOrigin: http://my.site\r\n"
              "Sec-Fetch-Site: same-site\r\n")
              .status_code == 403);
}

TEST_CASE("curl and a proxy with a token are answered") {
    const auto plain = ask({}, "Host: localhost\r\n");
    CHECK(plain.status_code == 200);
    CHECK(header_of(plain, ALLOW).empty());
    CHECK(ask({}, "").status_code == 200);
    CHECK(ask({}, "Host: proxy.my.site\r\nAuthorization: Bearer secret\r\n",
              "secret")
              .status_code == 200);
}
