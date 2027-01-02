// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/parser.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <simdjson.h>

#include <cstdlib>
#include <utility>

namespace dftracer::utils::trace::views {

using json::escape_json_string;

ViewDefinition& ViewDefinition::with_name(dstd::StringView n) {
    name = n;
    return *this;
}

ViewDefinition& ViewDefinition::with_description(dstd::StringView d) {
    description = d;
    return *this;
}

ViewDefinition& ViewDefinition::with_query(dstd::StringView query_str) {
    if (!query_str.empty()) {
        auto result = Query::from_string(query_str);
        if (result) query = std::move(*result);
    }
    return *this;
}

ViewDefinition& ViewDefinition::with_query(dstd::StringView query_str,
                                           const duql::Params& params) {
    auto root = duql::parse(query_str, params);
    if (root) query = duql::detail::QueryAccess::from_node(std::move(*root));
    return *this;
}

ViewDefinition& ViewDefinition::with_query(Query q) {
    query = std::move(q);
    return *this;
}

dstd::String ViewDefinition::to_json() const {
    dstd::String out;
    out += "{\n";
    out += "  \"name\": \"";
    internal::append_value(out, escape_json_string(name));
    out += "\",\n";
    out += "  \"description\": \"";
    internal::append_value(out, escape_json_string(description));
    out += "\"";

    if (query) {
        out += ",\n  \"duql\": \"";
        internal::append_value(out, escape_json_string(query->source()));
        out += "\"";
    }

    out += ",\n  \"all\": ";
    internal::append_value(out, (metadata_records ? "true" : "false"));
    out += "\n";
    out += "}";
    return out;
}

ViewDefinition ViewDefinition::from_json(dstd::StringView json) {
    ViewDefinition view_def;

    simdjson::dom::parser parser;
    auto result = parser.parse(json.data(), json.size());
    if (result.error()) {
        return view_def;
    }

    auto root = result.value_unsafe();
    if (!root.is_object()) {
        return view_def;
    }

    const auto text_of =
        [&](dstd::StringView key) -> dstd::Optional<dstd::String> {
        auto member = root[key];
        if (member.error() || !member.value_unsafe().is_string())
            return dstd::nullopt;
        return dstd::String(member.value_unsafe().get_string().value_unsafe());
    };
    if (auto name = text_of("name")) view_def.name = std::move(*name);
    if (auto description = text_of("description"))
        view_def.description = std::move(*description);
    if (auto query = text_of("duql")) view_def.with_query(std::move(*query));

    auto all_result = root["all"];
    if (!all_result.error() && all_result.value_unsafe().is_bool()) {
        view_def.metadata_records =
            all_result.value_unsafe().get_bool().value_unsafe();
        view_def.include_metadata = view_def.metadata_records;
    }

    return view_def;
}

ViewDefinition ViewDefinition::io_view() {
    ViewDefinition view;
    view.name = "io";
    view.description = "POSIX, STDIO I/O operations";
    view.with_query(
        R"(cat in ["POSIX", "STDIO"] and name in ["read", "write", "open", "close", "pread", "pwrite", "pread64", "pwrite64", "readv", "writev", "fopen", "fclose", "fread", "fwrite", "lseek", "stat", "fstat", "lseek64", "fstat64"])");
    return view;
}

ViewDefinition ViewDefinition::compute_view() {
    ViewDefinition view;
    view.name = "compute";
    view.description = "AI/HPC compute and framework operations";
    view.with_query(
        R"(cat in ["compute", "comm", "device", "ai_framework", "ai_root"])");
    return view;
}

ViewDefinition ViewDefinition::dlio_view() {
    ViewDefinition view;
    view.name = "dlio";
    view.description = "DLIO benchmark operations";
    view.with_query(
        R"(cat in ["compute", "data", "dataloader", "comm", "device", "checkpoint", "pipeline", "ai_framework", "ai_root", "dlio_benchmark", "reader", "storage", "config", "data_loader"])");
    return view;
}

}  // namespace dftracer::utils::trace::views
