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

#include <algorithm>
#include <cmath>
#include <iterator>
#include <utility>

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

constexpr dstd::StringView METRICS[] = {"count", "duration", "size",
                                        "transfer_size", "bandwidth"};
constexpr dstd::StringView SORT_ORDERS[] = {"regression"};
constexpr dstd::StringView GROUP_KEYS[] = {"cat", "name"};

// Reads the values of a config file. `where` names the value that is read, such
// as `nodes[0].children[1].duql`, for the error of a value that does not fit.
// Each function returns false after it wrote the error.
class ConfigReader {
   public:
    explicit ConfigReader(dstd::String& error) : error_(error) {}

    bool root(simdjson::dom::element value, ComparisonConfig& cfg) {
        dstd::Optional<dstd::String> baseline, variant;
        if (!members(
                value, "",
                [&](dstd::StringView key, auto item, dstd::StringView where) {
                    if (key == "baseline") return path(item, where, baseline);
                    if (key == "variant") return path(item, where, variant);
                    if (key == "defaults")
                        return defaults(item, where, cfg.defaults);
                    if (key == "nodes") return nodes(item, where, cfg.nodes);
                    return unknown(where);
                }))
            return false;
        if (!baseline) return fail("baseline", "is missing");
        if (!variant) return fail("variant", "is missing");
        cfg.baseline = dstd::Path(*baseline);
        cfg.variant = dstd::Path(*variant);
        return true;
    }

   private:
    bool fail(dstd::StringView where, dstd::StringView what) {
        error_ = dstd::fmt<"'{}' {}">(where, what);
        return false;
    }

    bool unknown(dstd::StringView where) {
        return fail(where, "is not a known key");
    }

    template <class Read>
    bool members(simdjson::dom::element value, dstd::StringView where,
                 Read&& read) {
        simdjson::dom::object object;
        if (value.get(object) != simdjson::SUCCESS) {
            if (!where.empty()) return fail(where, "must be a JSON object");
            error_ = "the config must be a JSON object";
            return false;
        }
        for (const auto [key, item] : object) {
            const dstd::String name =
                dstd::fmt<"{}{}{}">(where, where.empty() ? "" : ".", key);
            if (!read(dstd::StringView(key), item, name)) return false;
        }
        return true;
    }

    template <class Read>
    bool items(simdjson::dom::element value, dstd::StringView where,
               Read&& read) {
        simdjson::dom::array array;
        if (value.get(array) != simdjson::SUCCESS)
            return fail(where, "must be an array");
        std::size_t at = 0;
        for (const auto item : array)
            if (!read(item, dstd::fmt<"{}[{}]">(where, at++))) return false;
        return true;
    }

    template <class Out>
    bool string(simdjson::dom::element value, dstd::StringView where,
                Out& out) {
        dstd::StringView text;
        if (value.get(text) != simdjson::SUCCESS)
            return fail(where, "must be a string");
        out = dstd::String(text);
        return true;
    }

    bool path(simdjson::dom::element value, dstd::StringView where,
              dstd::Optional<dstd::String>& out) {
        if (!string(value, where, out)) return false;
        return !out->empty() || fail(where, "must not be empty");
    }

    template <class Out>
    bool number(simdjson::dom::element value, dstd::StringView where,
                double least, double most, Out& out) {
        double number = 0;
        if (value.get(number) != simdjson::SUCCESS)
            return fail(where, "must be a number");
        if (number < least)
            return fail(where, dstd::fmt<"must be at least {}">(least));
        if (number > most)
            return fail(where, dstd::fmt<"must be at most {}">(most));
        out = number;
        return true;
    }

    // One of the names of `known`.
    template <std::size_t N, class Out>
    bool choice(simdjson::dom::element value, dstd::StringView where,
                const dstd::StringView (&known)[N], Out& out) {
        dstd::String text;
        if (!string(value, where, text)) return false;
        if (std::find(std::begin(known), std::end(known), text) ==
            std::end(known)) {
            dstd::String what =
                dstd::fmt<"is '{}', which is not one of ">(text);
            dstd::fmt_append_join<", ">(what, known);
            return fail(where, what);
        }
        out = std::move(text);
        return true;
    }

    template <std::size_t N, class Out>
    bool choices(simdjson::dom::element value, dstd::StringView where,
                 const dstd::StringView (&known)[N], Out& out) {
        dstd::Vector<dstd::String> names;
        if (!items(value, where, [&](auto item, dstd::StringView at) {
                return choice(item, at, known, names.emplace_back());
            }))
            return false;
        out = std::move(names);
        return true;
    }

    template <class Out>
    bool percentiles(simdjson::dom::element value, dstd::StringView where,
                     Out& out) {
        dstd::Vector<double> read;
        if (!items(value, where, [&](auto item, dstd::StringView at) {
                return number(item, at, 0.0, 1.0, read.emplace_back());
            }))
            return false;
        out = std::move(read);
        return true;
    }

    // The settings that the defaults and a node share.
    template <class Settings>
    bool setting(dstd::StringView key, simdjson::dom::element item,
                 dstd::StringView where, Settings& out) {
        if (key == "metrics") return choices(item, where, METRICS, out.metrics);
        if (key == "percentiles")
            return percentiles(item, where, out.percentiles);
        if (key == "threshold_pct")
            return number(item, where, 0.0, HUGE_VAL, out.threshold_pct);
        if (key == "sort_by")
            return choice(item, where, SORT_ORDERS, out.sort_by);
        return unknown(where);
    }

    bool defaults(simdjson::dom::element value, dstd::StringView where,
                  ComparisonDefaults& out) {
        return members(
            value, where,
            [&](dstd::StringView key, auto item, dstd::StringView at) {
                if (key == "time_interval_ms")
                    return number(item, at,
                                  ComparisonDefaults::MIN_TIME_INTERVAL_MS,
                                  ComparisonDefaults::MAX_TIME_INTERVAL_MS,
                                  out.time_interval_ms);
                return setting(key, item, at, out);
            });
    }

    bool nodes(simdjson::dom::element value, dstd::StringView where,
               dstd::Vector<ComparisonNode>& out) {
        return items(value, where, [&](auto item, dstd::StringView at) {
            return node(item, at, out.emplace_back());
        });
    }

    bool node(simdjson::dom::element value, dstd::StringView where,
              ComparisonNode& out) {
        dstd::Optional<dstd::String> name, filter;
        if (!members(value, where,
                     [&](dstd::StringView key, auto item, dstd::StringView at) {
                         if (key == "name") return string(item, at, name);
                         // Files from before duql call the filter `query`.
                         if (key == "duql" || key == "query") {
                             if (filter) return fail(at, "is a second filter");
                             return string(item, at, filter);
                         }
                         if (key == "group_by")
                             return choices(item, at, GROUP_KEYS, out.group_by);
                         if (key == "children")
                             return nodes(item, at, out.children);
                         return setting(key, item, at, out);
                     }))
            return false;
        if (!name) return fail(dstd::fmt<"{}.name">(where), "is missing");
        out.name = std::move(*name);
        if (filter) out.query = std::move(*filter);
        return true;
    }

    dstd::String& error_;
};

ComparisonNode root_node() {
    ComparisonNode node;
    node.name = "root";
    node.group_by = {"cat", "name"};
    return node;
}

}  // namespace

// static
dstd::Optional<ComparisonConfig> ComparisonConfig::from_json_file(
    dstd::PathView path, dstd::String& error) {
    const auto content = dstd::fs::read_file(path);
    if (!content) {
        error =
            dstd::fmt<"cannot read {}: {}">(path, content.error().message());
        return dstd::nullopt;
    }
    simdjson::dom::parser parser;
    simdjson::dom::element root;
    if (const auto refused =
            parser.parse(content->data(), content->size()).get(root)) {
        error = dstd::fmt<"{} is not valid JSON: {}">(
            path, simdjson::error_message(refused));
        return dstd::nullopt;
    }
    ComparisonConfig cfg;
    dstd::String what;
    if (!ConfigReader(what).root(root, cfg)) {
        error = dstd::fmt<"{}: {}">(path, what);
        return dstd::nullopt;
    }
    if (cfg.nodes.empty()) cfg.nodes.push_back(root_node());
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

    ComparisonNode node = root_node();
    // Empty query compares every event; an app category (FUNCTION-mode traces
    // use cat like "dynamo", not POSIX/STDIO) is only applied when the caller
    // passes one. Defaulting to a POSIX/STDIO filter silently matched zero
    // events on non-IO traces.
    node.query = std::move(query);
    if (!group_by_str.empty()) node.group_by = split_csv(group_by_str);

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
