// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/analysis/comparator/comparison_config.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <simdjson.h>

namespace dftracer::utils::domains::analysis::comparator {

namespace {

dstd::Vector<dstd::String> split_csv(dstd::StringView s) {
    dstd::Vector<dstd::String> result;
    while (!s.empty()) {
        const std::size_t comma = s.find(',');
        const dstd::StringView token = s.substr(0, comma);
        s = comma == dstd::StringView::npos ? dstd::StringView{}
                                            : s.substr(comma + 1);
        auto start = token.find_first_not_of(" \t");
        auto end = token.find_last_not_of(" \t");
        if (start != dstd::StringView::npos) {
            result.emplace_back(token.substr(start, end - start + 1));
        }
    }
    return result;
}

bool is_number(simdjson::dom::element v) {
    return v.is_double() || v.is_int64() || v.is_uint64();
}

bool member_string(simdjson::dom::element obj, dstd::StringView key,
                   dstd::String& out) {
    auto r = obj[key];
    if (r.error() || !r.value_unsafe().is_string()) return false;
    out = dstd::String(r.value_unsafe().get_string().value_unsafe());
    return true;
}

bool member_number(simdjson::dom::element obj, dstd::StringView key,
                   double& out) {
    auto r = obj[key];
    if (r.error() || !is_number(r.value_unsafe())) return false;
    out = r.value_unsafe().get_double().value_unsafe();
    return true;
}

bool member_array(simdjson::dom::element obj, dstd::StringView key,
                  simdjson::dom::array& out) {
    auto r = obj[key];
    if (r.error() || !r.value_unsafe().is_array()) return false;
    out = r.value_unsafe().get_array().value_unsafe();
    return true;
}

dstd::Vector<dstd::String> strings_of(simdjson::dom::array items) {
    dstd::Vector<dstd::String> out;
    for (auto elem : items) {
        if (elem.is_string())
            out.push_back(dstd::String(elem.get_string().value_unsafe()));
    }
    return out;
}

dstd::Vector<double> numbers_of(simdjson::dom::array items) {
    dstd::Vector<double> out;
    for (auto elem : items) {
        if (is_number(elem)) out.push_back(elem.get_double().value_unsafe());
    }
    return out;
}

}  // namespace

// static
bool ComparisonConfig::parse_node(simdjson::dom::element val,
                                  ComparisonNode& node, dstd::String& error) {
    if (!val.is_object()) {
        error = "node must be a JSON object";
        return false;
    }

    if (!member_string(val, "name", node.name)) {
        error = "node missing required string field 'name'";
        return false;
    }

    member_string(val, "duql", node.query);

    simdjson::dom::array items;
    if (member_array(val, "group_by", items)) {
        for (auto elem : items) {
            if (elem.is_string()) {
                node.group_by.push_back(
                    dstd::String(elem.get_string().value_unsafe()));
            }
        }
    }

    if (member_array(val, "metrics", items)) node.metrics = strings_of(items);
    if (member_array(val, "percentiles", items))
        node.percentiles = numbers_of(items);

    double threshold = 0;
    if (member_number(val, "threshold_pct", threshold))
        node.threshold_pct = threshold;

    dstd::String sort_by;
    if (member_string(val, "sort_by", sort_by))
        node.sort_by = std::move(sort_by);

    if (member_array(val, "children", items)) {
        for (auto child_elem : items) {
            ComparisonNode child;
            if (!parse_node(child_elem, child, error)) return false;
            node.children.push_back(std::move(child));
        }
    }

    return true;
}

// static
dstd::Optional<ComparisonConfig> ComparisonConfig::from_json_file(
    dstd::PathView path, dstd::String& error) {
    auto loaded = dstd::fs::read_file(path);
    if (!loaded) {
        error = dstd::fmt<"failed to read or parse JSON file: {}">(path);
        return dstd::nullopt;
    }
    const dstd::String& content = *loaded;

    simdjson::dom::parser parser;
    auto result = parser.parse(content.data(), content.size());
    if (result.error()) {
        error = dstd::fmt<"failed to parse JSON file: {}">(path);
        return dstd::nullopt;
    }

    auto root = result.value_unsafe();
    if (!root.is_object()) {
        error = "JSON root must be an object";
        return dstd::nullopt;
    }

    ComparisonConfig cfg;

    dstd::String baseline_text;
    if (!member_string(root, "baseline", baseline_text)) {
        error = "missing required string field 'baseline'";
        return dstd::nullopt;
    }

    cfg.baseline = dstd::Path(baseline_text);
    dstd::String variant_text;
    if (!member_string(root, "variant", variant_text)) {
        error = "missing required string field 'variant'";
        return dstd::nullopt;
    }
    cfg.variant = dstd::Path(variant_text);

    auto defaults_result = root["defaults"];
    if (!defaults_result.error() &&
        defaults_result.value_unsafe().is_object()) {
        auto defaults_val = defaults_result.value_unsafe();

        simdjson::dom::array items;
        if (member_array(defaults_val, "metrics", items))
            cfg.defaults.metrics = strings_of(items);
        if (member_array(defaults_val, "percentiles", items))
            cfg.defaults.percentiles = numbers_of(items);
        member_number(defaults_val, "threshold_pct",
                      cfg.defaults.threshold_pct);
        member_number(defaults_val, "time_interval_ms",
                      cfg.defaults.time_interval_ms);
        member_string(defaults_val, "sort_by", cfg.defaults.sort_by);
    }

    simdjson::dom::array nodes;
    if (member_array(root, "nodes", nodes)) {
        for (auto node_elem : nodes) {
            ComparisonNode node;
            if (!parse_node(node_elem, node, error)) {
                return dstd::nullopt;
            }
            cfg.nodes.push_back(std::move(node));
        }
    }

    return cfg;
}

// static
ComparisonConfig ComparisonConfig::from_cli(dstd::Path baseline,
                                            dstd::Path variant,
                                            dstd::String query,
                                            dstd::StringView group_by_str) {
    ComparisonConfig cfg;
    cfg.baseline = std::move(baseline);
    cfg.variant = std::move(variant);

    ComparisonNode node;
    node.name = "root";
    // Empty query compares every event; an app category (FUNCTION-mode traces
    // use cat like "dynamo", not POSIX/STDIO) is only applied when the caller
    // passes one. Defaulting to a POSIX/STDIO filter silently matched zero
    // events on non-IO traces.
    node.query = std::move(query);
    node.group_by =
        group_by_str.empty() ? split_csv("cat,name") : split_csv(group_by_str);

    cfg.nodes.push_back(std::move(node));
    return cfg;
}

void ComparisonConfig::resolve_node(
    ComparisonNode& node, dstd::StringView parent_query,
    dstd::Span<const dstd::String> parent_metrics,
    dstd::Span<const double> parent_percentiles, double parent_threshold,
    dstd::StringView parent_sort_by) {
    if (node.query.empty()) {
        node.composed_query = dstd::String(parent_query);
    } else if (parent_query.empty()) {
        node.composed_query = node.query;
    } else {
        node.composed_query =
            dstd::fmt<"({}) AND ({})">(parent_query, node.query);
    }

    node.resolved_metrics =
        node.metrics ? *node.metrics
                     : dstd::Vector<dstd::String>(parent_metrics.begin(),
                                                  parent_metrics.end());
    node.resolved_percentiles =
        node.percentiles ? *node.percentiles
                         : dstd::Vector<double>(parent_percentiles.begin(),
                                                parent_percentiles.end());
    node.resolved_threshold_pct = node.threshold_pct.value_or(parent_threshold);
    node.resolved_sort_by =
        node.sort_by ? *node.sort_by : dstd::String(parent_sort_by);

    for (auto& child : node.children) {
        resolve_node(child, node.composed_query, node.resolved_metrics,
                     node.resolved_percentiles, node.resolved_threshold_pct,
                     node.resolved_sort_by);
    }
}

void ComparisonConfig::resolve() {
    for (auto& node : nodes) {
        resolve_node(node, "", defaults.metrics, defaults.percentiles,
                     defaults.threshold_pct, defaults.sort_by);
    }
}

// static
dstd::Optional<ComparisonConfig> ComparisonConfig::from_preset(
    dstd::StringView preset, dstd::Path baseline, dstd::Path variant) {
    if (preset != "dlio") return dstd::nullopt;

    ComparisonConfig cfg;
    cfg.baseline = std::move(baseline);
    cfg.variant = std::move(variant);

    auto node = [](dstd::String name, dstd::String query,
                   dstd::Vector<ComparisonNode> children = {}) {
        ComparisonNode n;
        n.name = std::move(name);
        n.query = std::move(query);
        n.group_by = {"cat", "name"};
        n.children = std::move(children);
        return n;
    };

    cfg.nodes.push_back(node("Pipeline", R"(cat == "pipeline")",
                             {
                                 node("Epoch", R"(name == "epoch")"),
                                 node("Train", R"(name == "train")"),
                                 node("Evaluate", R"(name == "evaluate")"),
                                 node("Test", R"(name == "test")"),
                             }));

    cfg.nodes.push_back(node(
        "Data Ingestion",
        R"(cat in ["data", "dataloader", "data_loader", "reader", "generator"])",
        {
            node("Item Loading",
                 R"(cat == "data" AND name in ["item", "preprocess"])"),
            node("Batch Fetch", R"(cat == "dataloader" AND name == "fetch")"),
            node("Reader", R"(cat == "reader")"),
            node("DataLoader", R"(cat == "data_loader")"),
            node("Generator", R"(cat == "generator")"),
        }));

    cfg.nodes.push_back(
        node("Checkpointing", R"(cat == "checkpoint")",
             {
                 node("Save", R"(name in ["save_checkpoint", "capture",
                                     "checkpoint", "save_state"])"),
                 node("Load", R"(name in ["load_checkpoint", "restart",
                                     "get_tensor", "get_tensor_core"])"),
             }));

    cfg.nodes.push_back(
        node("Compute", R"(cat in ["compute", "ai_framework", "device"])",
             {
                 node("Forward/Backward",
                      R"(cat == "compute" AND name in ["forward", "backward",
                                                   "step"])"),
                 node("Framework", R"(cat == "ai_framework")"),
                 node("Device Transfer", R"(cat == "device")"),
             }));

    cfg.nodes.push_back(
        node("Storage", R"(cat == "storage")",
             {
                 node("Read",
                      R"(name in ["get_data", "get_node", "list_objects",
                              "walk_node", "isfile"])"),
                 node("Write",
                      R"(name in ["put_data", "create_node", "delete_node",
                              "create_namespace"])"),
             }));

    cfg.nodes.push_back(
        node("POSIX/STDIO I/O", R"(cat in ["POSIX", "STDIO"])",
             {
                 node("Read", trace::internal::posix_ops::name_in_query(
                                  trace::internal::posix_ops::READ)),
                 node("Write", trace::internal::posix_ops::name_in_query(
                                   trace::internal::posix_ops::WRITE)),
                 node("Metadata", trace::internal::posix_ops::name_in_query(
                                      trace::internal::posix_ops::METADATA)),
                 node("Sync", trace::internal::posix_ops::name_in_query(
                                  trace::internal::posix_ops::SYNC)),
             }));

    cfg.nodes.push_back(node("Communication", R"(cat == "comm")"));

    cfg.nodes.push_back(
        node("Benchmark", R"(cat in ["dlio_benchmark", "config"])",
             {
                 node("Lifecycle",
                      R"(cat == "dlio_benchmark" AND name in ["initialize",
                                                          "finalize"])"),
                 node("Checkpoint I/O",
                      R"(cat == "dlio_benchmark" AND name in ["_checkpoint",
                    "_checkpoint_read", "_checkpoint_write"])"),
                 node("Config", R"(cat == "config")"),
             }));

    return cfg;
}

}  // namespace dftracer::utils::domains::analysis::comparator
