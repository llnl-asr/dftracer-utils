// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/errc.h>

#include <algorithm>

namespace dftracer::utils::domains::server {

namespace {

bool icase_equal(dstd::StringView a, dstd::StringView b) {
    return ::dftracer::utils::dstd::ascii_iequals(a, b);
}

bool has_content_length(
    dstd::Span<const dstd::Pair<dstd::String, dstd::String>> headers) {
    return std::any_of(headers.begin(), headers.end(), [](const auto &h) {
        return icase_equal(h.first, "Content-Length");
    });
}

}  // namespace

dstd::String HttpResponse::serialize_headers() const {
    dstd::String out;
    out.reserve(256);

    out += "HTTP/1.1 ";
    out += dstd::to_string(status_code);
    out += ' ';
    out += status_text;
    out += "\r\n";

    for (const auto &[name, value] : headers) {
        out += name;
        out += ": ";
        out += value;
        out += "\r\n";
    }

    if (!body.empty() && !has_content_length(headers)) {
        out += "Content-Length: ";
        out += dstd::to_string(body.size());
        out += "\r\n";
    }

    out += "\r\n";
    return out;
}

dstd::String HttpResponse::serialize() const {
    auto out = serialize_headers();
    out += body;
    return out;
}

HttpResponse HttpResponse::ok() {
    return HttpResponse{
        .status_code = 200, .status_text = "OK", .headers = {}, .body = {}};
}

HttpResponse HttpResponse::ok(dstd::String body, dstd::String content_type) {
    return HttpResponse{.status_code = 200,
                        .status_text = "OK",
                        .headers = {{"Content-Type", std::move(content_type)}},
                        .body = std::move(body)};
}

HttpResponse HttpResponse::from_body(dstd::Result<dstd::String> body) {
    if (!body) return from_error(body.error());
    return ok(std::move(*body));
}

static HttpResponse plain_text(int code, dstd::String status,
                               dstd::String msg) {
    return HttpResponse{.status_code = code,
                        .status_text = std::move(status),
                        .headers = {{"Content-Type", "text/plain"}},
                        .body = std::move(msg)};
}

HttpResponse HttpResponse::not_found() {
    return plain_text(404, "Not Found", "Not Found");
}

HttpResponse HttpResponse::forbidden(dstd::String msg) {
    return plain_text(403, "Forbidden", std::move(msg));
}

HttpResponse HttpResponse::bad_request(dstd::String msg) {
    return plain_text(400, "Bad Request", std::move(msg));
}

HttpResponse HttpResponse::internal_error(dstd::String msg) {
    return plain_text(500, "Internal Server Error", std::move(msg));
}

HttpResponse HttpResponse::from_error(const dstd::Error &error) {
    dstd::String message(error.message());
    if (common::errorcode_of(error) == common::ErrorCode::InvalidArgument ||
        error.is_code(duql::DuqlErrc::Parse))
        return bad_request(std::move(message));
    return internal_error(std::move(message));
}

HttpResponse HttpResponse::streaming(dstd::UniquePtr<StreamGenerator> gen,
                                     dstd::String content_type) {
    HttpResponse resp;
    resp.status_code = 200;
    resp.status_text = "OK";
    resp.headers = {{"Content-Type", std::move(content_type)},
                    {"Transfer-Encoding", "chunked"}};
    resp.stream = std::move(gen);
    return resp;
}

}  // namespace dftracer::utils::domains::server
