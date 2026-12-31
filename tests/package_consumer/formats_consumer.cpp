// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/analysis/provenance/provenance_graph.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/errc.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/writer.h>
#include <dftracer/utils/runtime/io/socket.h>
#include <dftracer/utils/yaml/document.h>
#include <dftracer/utils/yaml/records.h>
#include <dftracer/utils/yaml/writer.h>

#include <cstdint>

using namespace dftracer::utils;

template <class Writer>
dstd::String write_demo() {
    dstd::String out;
    Writer w(out);
    w.begin_object();
    w.member("name", "a \"b\"");
    w.key("sizes");
    w.begin_array();
    w.value(std::int64_t{1});
    w.value(2.5);
    w.end_array();
    w.end_object();
    return out;
}

int main() {
    json::Document reader;
    auto json_root = reader.parse(write_demo<json::Writer>());
    if (!json_root) return 1;
    if ((*json_root)["name"].as_string() != "a \"b\"") return 2;
    const auto json_size = json_root->find_path("sizes.0");
    if (!json_size || json_root->is_malformed()) return 2;

    auto yaml = yaml::Document::parse(write_demo<yaml::Writer>(), "demo");
    if (!yaml) return 3;
    if (yaml->root()["name"].as_string() != "a \"b\"") return 4;

    auto records = yaml::Records::from_text("- a\n- b\n", "demo");
    int count = 0;
    for (;;) {
        auto record = records.next();
        if (!record) return 5;
        if (!record->has_value()) break;
        ++count;
    }
    if (count != 2) return 6;

    const dstd::String graph =
        domains::analysis::provenance::ProvenanceGraph{}.to_json();
    if (!reader.parse(graph)) return 7;

    if (duql::first_stage_after_filter("a == 1 | take 2") != "take") return 8;
    const auto query = duql::Query::from_string("size == 1");
    auto record = reader.parse(R"({"args":{"size":1}})");
    if (!query || !record || query->matches(*record, duql::ArgsFallback::Off))
        return 9;
#ifndef __EMSCRIPTEN__
    if (!runtime::io::listen_tcp("127.0.0.1", 0)) return 10;
#endif
    return 0;
}
