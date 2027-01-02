// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_HTTP_RESPONSE_H
#define DFTRACER_UTILS_DOMAINS_SERVER_HTTP_RESPONSE_H

#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <utility>

namespace dftracer::utils::domains::server {

struct HttpResponse {
    int status_code = 200;
    dstd::String status_text = "OK";
    dstd::Vector<dstd::Pair<dstd::String, dstd::String>> headers;
    dstd::String body;

    struct StreamChunk {
        dstd::Span<const dstd::StringView> views;
    };

    using StreamGenerator = coro::AsyncGenerator<StreamChunk>;
    dstd::UniquePtr<StreamGenerator> stream = {};

    bool is_streaming() const { return stream != nullptr; }

    /// Serialize HTTP response headers to string
    /// (CRLF-terminated). Automatically adds Content-Length
    /// if body is non-empty and not already set.
    dstd::String serialize_headers() const;

    /// Full response (headers + body).
    dstd::String serialize() const;

    static HttpResponse ok();
    static HttpResponse ok(dstd::String body,
                           dstd::String content_type = "application/json");
    /// `body` as JSON, or from_error() of the error in its place.
    static HttpResponse from_body(dstd::Result<dstd::String> body);
    static HttpResponse not_found();
    static HttpResponse forbidden(dstd::String msg);
    static HttpResponse bad_request(dstd::String msg);
    static HttpResponse internal_error(dstd::String msg);

    /// The response an error stands for, with its message as the body: 400
    /// for a bad argument (the InvalidArgument code of @ref common::ErrorCode,
    /// or a duql parse error), 500 for every other error.
    static HttpResponse from_error(const dstd::Error &error);

    static HttpResponse streaming(
        dstd::UniquePtr<StreamGenerator> gen,
        dstd::String content_type = "application/x-ndjson");
};

}  // namespace dftracer::utils::domains::server

#endif
