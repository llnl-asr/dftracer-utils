// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/domains/analysis/statistics/statistics_query_utility.h>
#include <dftracer/utils/domains/server/cursor.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/json_builder.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/trace_api.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz/record_event.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/json/json_doc_guard.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/trace/index/build/resolver.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <dftracer/utils/trace/views/view_planner_utility.h>
#include <dftracer/utils/trace/views/view_scanner_utility.h>
#include <simdjson.h>

#include <cstddef>
#include <iterator>
#include <limits>

namespace dftracer::utils::domains::server {

using namespace dftracer::utils::trace;

using namespace dftracer::utils::domains::analysis::statistics;
using namespace dftracer::utils::trace::views;

static void append_file_flags(simdjson::builder::string_builder& b,
                              const TraceIndex::FileInfo& f) {
    append_members(b, "path", f.path.str(), "has_bloom_data", f.has_bloom_data,
                   "has_checkpoint_index", f.has_checkpoint_index);
    if (f.error.empty()) return;
    b.append_comma();
    append_members(b, "error", dstd::StringView(f.error));
}

// --- GET /api/files ---
static coro::CoroTask<HttpResponse> handle_files(const HttpRequest& /*req*/,
                                                 const QueryParams& /*params*/,
                                                 TraceIndex& index) {
    auto& b = scratch_json_builder();
    b.start_object();
    append_key(b, "files");
    b.start_array();
    append_each(b, index.files(), [&b](const auto& f) {
        b.start_object();
        append_file_flags(b, f);
        b.end_object();
    });
    b.end_array();
    b.append_comma();
    b.append_key_value("count", static_cast<std::int64_t>(index.file_count()));
    b.end_object();
    co_return HttpResponse::ok(json_string(b));
}

// --- GET /api/files/info ---
static coro::CoroTask<HttpResponse> handle_file_info(const HttpRequest& /*req*/,
                                                     const QueryParams& params,
                                                     TraceIndex& index) {
    auto file_param = params.get("file");
    if (file_param.empty()) {
        co_return HttpResponse::bad_request("Missing required parameter: file");
    }

    dstd::String file_path(file_param);
    auto* info = index.find_file(file_path);
    if (!info) {
        co_return HttpResponse::not_found();
    }

    auto& b = scratch_json_builder();
    b.start_object();
    append_file_flags(b, *info);
    b.append_comma();
    append_members(
        b, "size_mb", info->size_mb, "compressed_size",
        static_cast<std::int64_t>(info->compressed_size), "num_lines",
        static_cast<std::int64_t>(info->line_count), "num_checkpoints",
        static_cast<std::int64_t>(info->checkpoint_count), "uncompressed_size",
        static_cast<std::int64_t>(info->uncompressed_size));
    b.end_object();
    co_return HttpResponse::ok(json_string(b));
}

// --- GET /api/info ---
static coro::CoroTask<HttpResponse> handle_info(const HttpRequest& /*req*/,
                                                const QueryParams& params,
                                                TraceIndex& index) {
    const auto shown = index.shown_range(params);
    const dstd::StringView file = params.get("file");
    dstd::Vector<const TraceIndex::FileInfo*> files;
    if (const auto* one = file.empty() ? nullptr : index.find_file(file))
        files.push_back(one);
    if (file.empty())
        for (const auto& f : index.files()) files.push_back(&f);

    auto& b = scratch_json_builder();
    b.start_object();
    b.append_key_value("file_count", static_cast<std::int64_t>(files.size()));

    // The trace fields the viewer's filters name: dftracer's own, or the
    // record schema's roles and label; empty when the schema binds none.
    const TraceFields fields(index.record_schema());
    b.append_comma();
    append_key(b, "schema");
    b.start_object();
    append_members(b, "id", dstd::StringView(index.record_schema().id),
                   "decoder", fields.by_path ? "path" : "dftracer");
    b.append_comma();
    append_key(b, "fields");
    b.start_object();
    const dstd::Pair<const char*, const dstd::String*> named[] = {
        {"time", &fields.time},     {"duration", &fields.duration},
        {"entity", &fields.entity}, {"lane", &fields.lane},
        {"label", &fields.label},   {"entity_name", &fields.entity_name}};
    append_each(b, named, [&b](const auto& field) {
        b.append_key_value(field.first, dstd::StringView(*field.second));
    });
    b.end_object();
    b.end_object();

    // Rounded up, so a range holds its last event.
    const auto last_us = [&index](std::uint64_t native) {
        const std::uint64_t us = index.native_to_us(native);
        return static_cast<std::int64_t>(
            index.us_to_native(us) < native ? us + 1 : us);
    };
    if (shown.valid) {
        b.append_comma();
        append_key(b, "time_range");
        b.start_object();
        append_members(b, "min_timestamp_us",
                       static_cast<std::int64_t>(
                           index.native_to_us(shown.min_timestamp_us)),
                       "max_timestamp_us", last_us(shown.max_timestamp_us));
        b.end_object();
    }

    b.append_comma();
    append_key(b, "files");
    b.start_array();
    append_each(b, files, [&](const TraceIndex::FileInfo* f) {
        b.start_object();
        append_file_flags(b, *f);
        if (f->min_timestamp_us > 0 || f->max_timestamp_us > 0) {
            b.append_comma();
            append_members(b, "min_timestamp_us",
                           static_cast<std::int64_t>(
                               index.native_to_us(f->min_timestamp_us)),
                           "max_timestamp_us", last_us(f->max_timestamp_us));
        }
        b.end_object();
    });
    b.end_array();
    b.end_object();
    co_return HttpResponse::ok(json_string(b));
}

void register_trace_api(Router& router, TraceIndex& index) {
    auto* index_ptr = &index;

    router.get(
        "/api/files",
        [index_ptr](const HttpRequest& req,
                    const QueryParams& params) -> coro::CoroTask<HttpResponse> {
            co_return co_await handle_files(req, params, *index_ptr);
        },
        RouteDoc{
            "List the indexed trace files.",
            "Trace data",
            {},
            R"({"files":[{"path":"trace-0.pfw.gz","has_bloom_data":true}],)"
            R"("count":1})"});

    router.get(
        "/api/files/info",
        [index_ptr](const HttpRequest& req,
                    const QueryParams& params) -> coro::CoroTask<HttpResponse> {
            co_return co_await handle_file_info(req, params, *index_ptr);
        },
        RouteDoc{"Metadata for one trace file.",
                 "Trace data",
                 {{"file", "Trace file path", true, ""}},
                 R"({"path":"trace-0.pfw.gz","has_bloom_data":true})"});

    router.get(
        "/api/info",
        [index_ptr](const HttpRequest& req,
                    const QueryParams& params) -> coro::CoroTask<HttpResponse> {
            co_return co_await handle_info(req, params, *index_ptr);
        },
        RouteDoc{"Global summary: file count and time bounds.",
                 "Trace data",
                 {{"file", "Limit to one trace file", false, ""}},
                 R"({"file_count":2,"time_range":{"min_timestamp_us":1000000,)"
                 R"("max_timestamp_us":6999732}})"});

    router.get(
        "/api/rowset",
        [index_ptr](const HttpRequest& /*req*/,
                    const QueryParams& params) -> coro::CoroTask<HttpResponse> {
            const dstd::String name(params.get("name"));
            const dstd::String key(params.get("key"));
            const dstd::String value(params.get("value"));
            const dstd::String keys(params.get("keys"));
            if (name.empty() || key.empty() || value.empty() || keys.empty())
                co_return HttpResponse::bad_request(
                    "Missing parameter: name, key, value and keys are "
                    "required");
            auto& b = scratch_json_builder();
            b.start_object();
            b.escape_and_append_with_quotes("names");
            b.append_colon();
            b.start_object();
            bool first = true;
            std::size_t start = 0;
            // Comma-separated so one click can resolve several keys at once;
            // a key with no row is absent from the reply.
            while (start <= keys.size()) {
                auto end = keys.find(',', start);
                if (end == dstd::String::npos) end = keys.size();
                dstd::String one = keys.substr(start, end - start);
                start = end + 1;
                if (one.empty()) continue;
                auto found = index_ptr->resolve(name, key, value, one);
                if (found.empty()) continue;
                if (!first) b.append_comma();
                first = false;
                b.escape_and_append_with_quotes(one);
                b.append_colon();
                b.escape_and_append_with_quotes(found);
            }
            b.end_object();
            b.end_object();
            co_return HttpResponse::ok(json_string(b));
        },
        RouteDoc{"Values of a source row set, by key: column `value` of the "
                 "rows whose column `key` is one of `keys`.",
                 "Control",
                 {{"name", "Row set, such as files or hosts", true, ""},
                  {"key", "Key column, such as fhash", true, ""},
                  {"value", "Value column, such as path", true, ""},
                  {"keys", "Key, or several separated by commas", true, ""}},
                 R"({"names":{"314c1a1cdb22a136":"/data/train/img_0.npz"}})"});

    router.post(
        "/api/cancel",
        [](const HttpRequest& /*req*/,
           const QueryParams& params) -> coro::CoroTask<HttpResponse> {
            dstd::String id(params.get("id"));
            bool found = CancelRegistry::instance().cancel(id);
            co_return HttpResponse::ok(dstd::fmt<"{\"cancelled\":{}}">(found));
        },
        RouteDoc{"Cancel an in-flight request by its X-Request-Id.",
                 "Control",
                 {{"id", "Request id to cancel", true, ""}},
                 R"({"cancelled":true})"});
}

}  // namespace dftracer::utils::domains::server
