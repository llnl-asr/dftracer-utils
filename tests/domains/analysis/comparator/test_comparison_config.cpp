// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/analysis/comparator/comparison_config.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>

using namespace dftracer::utils;

using namespace dftracer::utils::domains::analysis::comparator;

TEST_SUITE("ComparisonConfig") {
    TEST_CASE("from_cli - default query and group_by") {
        auto cfg = ComparisonConfig::from_cli(dstd::Path("base/"),
                                              dstd::Path("var/"), "", "");
        REQUIRE(cfg.nodes.size() == 1);
        const auto& node = cfg.nodes[0];
        // No query given means compare every event (not an IO-only default).
        CHECK(node.query.empty());
        // Default group_by is cat,name
        REQUIRE(node.group_by.size() == 2);
        CHECK(node.group_by[0] == "cat");
        CHECK(node.group_by[1] == "name");
    }

    TEST_CASE("from_cli - custom query") {
        auto cfg = ComparisonConfig::from_cli(
            dstd::Path("base/"), dstd::Path("var/"), R"(cat == "POSIX")", "");
        REQUIRE(cfg.nodes.size() == 1);
        CHECK(cfg.nodes[0].query == R"(cat == "POSIX")");
    }

    TEST_CASE("from_cli - custom group_by") {
        auto cfg = ComparisonConfig::from_cli(
            dstd::Path("base/"), dstd::Path("var/"), "", "cat,name,pid");
        REQUIRE(cfg.nodes.size() == 1);
        const auto& gb = cfg.nodes[0].group_by;
        REQUIRE(gb.size() == 3);
        CHECK(gb[0] == "cat");
        CHECK(gb[1] == "name");
        CHECK(gb[2] == "pid");
    }

    TEST_CASE("resolve - inherits defaults") {
        ComparisonConfig cfg;
        cfg.defaults.metrics = {"count", "duration"};
        cfg.defaults.percentiles = {0.50, 0.99};
        cfg.defaults.threshold_pct = 5.0;
        cfg.defaults.sort_by = "regression";

        ComparisonNode node;
        node.name = "root";
        node.query = "cat == \"POSIX\"";
        cfg.nodes.push_back(node);

        cfg.resolve();

        const auto& resolved = cfg.nodes[0];
        REQUIRE(resolved.resolved_metrics.size() == 2);
        CHECK(resolved.resolved_metrics[0] == "count");
        CHECK(resolved.resolved_metrics[1] == "duration");
        REQUIRE(resolved.resolved_percentiles.size() == 2);
        CHECK(resolved.resolved_percentiles[0] ==
              doctest::Approx(0.50).epsilon(1e-9));
        CHECK(resolved.resolved_threshold_pct ==
              doctest::Approx(5.0).epsilon(1e-9));
        CHECK(resolved.resolved_sort_by == "regression");
    }

    TEST_CASE("resolve - node overrides") {
        ComparisonConfig cfg;
        cfg.defaults.metrics = {"count", "duration", "size"};

        ComparisonNode node;
        node.name = "root";
        node.query = "cat == \"POSIX\"";
        node.metrics = dstd::Vector<dstd::String>{"count"};
        cfg.nodes.push_back(node);

        cfg.resolve();

        const auto& resolved = cfg.nodes[0];
        REQUIRE(resolved.resolved_metrics.size() == 1);
        CHECK(resolved.resolved_metrics[0] == "count");
    }

    TEST_CASE("resolve - composed query") {
        ComparisonConfig cfg;

        ComparisonNode parent;
        parent.name = "parent";
        parent.query = "cat == \"POSIX\"";

        ComparisonNode child;
        child.name = "child";
        child.query = "name == \"read\"";
        parent.children.push_back(child);

        cfg.nodes.push_back(parent);
        cfg.resolve();

        const auto& resolved_child = cfg.nodes[0].children[0];
        // composed = "(parent_query) AND (child_query)"
        CHECK(resolved_child.composed_query.find("POSIX") !=
              dstd::String::npos);
        CHECK(resolved_child.composed_query.find("read") != dstd::String::npos);
        CHECK(resolved_child.composed_query.find("AND") != dstd::String::npos);
    }

    TEST_CASE("resolve - empty child query inherits parent") {
        ComparisonConfig cfg;

        ComparisonNode parent;
        parent.name = "parent";
        parent.query = "cat == \"POSIX\"";

        ComparisonNode child;
        child.name = "child";
        child.query = "";  // empty -> inherits parent's composed
        parent.children.push_back(child);

        cfg.nodes.push_back(parent);
        cfg.resolve();

        const auto& resolved_parent = cfg.nodes[0];
        const auto& resolved_child = resolved_parent.children[0];
        CHECK(resolved_child.composed_query == resolved_parent.composed_query);
    }

    TEST_CASE("defaults - default values") {
        ComparisonDefaults d;
        REQUIRE(d.metrics.size() == 5);
        CHECK(d.metrics[0] == "count");
        CHECK(d.metrics[1] == "duration");
        CHECK(d.metrics[2] == "size");
        CHECK(d.metrics[3] == "transfer_size");
        CHECK(d.metrics[4] == "bandwidth");

        REQUIRE(d.percentiles.size() == 3);
        CHECK(d.percentiles[0] == doctest::Approx(0.50).epsilon(1e-9));
        CHECK(d.percentiles[1] == doctest::Approx(0.95).epsilon(1e-9));
        CHECK(d.percentiles[2] == doctest::Approx(0.99).epsilon(1e-9));

        CHECK(d.threshold_pct == doctest::Approx(0.0).epsilon(1e-9));
        CHECK(d.time_interval_ms == doctest::Approx(5000.0).epsilon(1e-9));
    }
}

TEST_SUITE("ComparisonConfigPreset") {
    TEST_CASE("from_preset - unknown preset returns nullopt") {
        auto cfg = ComparisonConfig::from_preset("unknown", dstd::Path("base/"),
                                                 dstd::Path("var/"));
        CHECK(!cfg.has_value());
    }

    TEST_CASE("from_preset - dlio has 8 top-level nodes") {
        auto cfg = ComparisonConfig::from_preset("dlio", dstd::Path("base/"),
                                                 dstd::Path("var/"));
        REQUIRE(cfg.has_value());
        CHECK(cfg->baseline == "base/");
        CHECK(cfg->variant == "var/");
        CHECK(cfg->nodes.size() == 8);
    }

    TEST_CASE("from_preset - dlio node names") {
        auto cfg = ComparisonConfig::from_preset("dlio", dstd::Path("b"),
                                                 dstd::Path("v"));
        REQUIRE(cfg.has_value());
        const auto& nodes = cfg->nodes;
        REQUIRE(nodes.size() == 8);
        CHECK(nodes[0].name == "Pipeline");
        CHECK(nodes[1].name == "Data Ingestion");
        CHECK(nodes[2].name == "Checkpointing");
        CHECK(nodes[3].name == "Compute");
        CHECK(nodes[4].name == "Storage");
        CHECK(nodes[5].name == "POSIX/STDIO I/O");
        CHECK(nodes[6].name == "Communication");
        CHECK(nodes[7].name == "Benchmark");
    }

    TEST_CASE("from_preset - dlio every node has a non-empty query") {
        auto cfg = ComparisonConfig::from_preset("dlio", dstd::Path("b"),
                                                 dstd::Path("v"));
        REQUIRE(cfg.has_value());
        for (const auto& n : cfg->nodes) {
            CHECK_FALSE(n.query.empty());
        }
    }

    TEST_CASE("from_preset - dlio Pipeline has 4 children") {
        auto cfg = ComparisonConfig::from_preset("dlio", dstd::Path("b"),
                                                 dstd::Path("v"));
        REQUIRE(cfg.has_value());
        const auto& pipeline = cfg->nodes[0];
        REQUIRE(pipeline.children.size() == 4);
        CHECK(pipeline.children[0].name == "Epoch");
        CHECK(pipeline.children[1].name == "Train");
        CHECK(pipeline.children[2].name == "Evaluate");
        CHECK(pipeline.children[3].name == "Test");
    }

    TEST_CASE("from_preset - dlio POSIX/STDIO I/O has 4 children") {
        auto cfg = ComparisonConfig::from_preset("dlio", dstd::Path("b"),
                                                 dstd::Path("v"));
        REQUIRE(cfg.has_value());
        const auto& posix = cfg->nodes[5];
        REQUIRE(posix.children.size() == 4);
        CHECK(posix.children[0].name == "Read");
        CHECK(posix.children[1].name == "Write");
        CHECK(posix.children[2].name == "Metadata");
        CHECK(posix.children[3].name == "Sync");
    }

    TEST_CASE(
        "from_preset - dlio POSIX/STDIO I/O children have non-empty queries") {
        auto cfg = ComparisonConfig::from_preset("dlio", dstd::Path("b"),
                                                 dstd::Path("v"));
        REQUIRE(cfg.has_value());
        for (const auto& child : cfg->nodes[5].children) {
            CHECK_FALSE(child.query.empty());
        }
    }

    TEST_CASE("from_preset - dlio POSIX/STDIO query covers both cats") {
        auto cfg = ComparisonConfig::from_preset("dlio", dstd::Path("b"),
                                                 dstd::Path("v"));
        REQUIRE(cfg.has_value());
        const auto& q = cfg->nodes[5].query;
        CHECK(q.find("POSIX") != dstd::String::npos);
        CHECK(q.find("STDIO") != dstd::String::npos);
    }
}

namespace {

struct Parsed {
    dstd::Optional<ComparisonConfig> config;
    dstd::String error;
};

Parsed parse(dstd::StringView json) {
    dftu_utils_test::ScopedTestDir dir("comparison_config");
    const auto path = dir.file("config.json");
    REQUIRE(dstd::fs::write_file(path, json).has_value());
    Parsed out;
    out.config = ComparisonConfig::from_json_file(path, out.error);
    return out;
}

// The config of both paths and `members`.
Parsed parse_with(dstd::StringView members) {
    return parse(dstd::fmt<R"({"baseline":"b","variant":"v"{}{}})">(
        members.empty() ? "" : ",", members));
}

}  // namespace

TEST_SUITE("ComparisonConfigFile") {
    TEST_CASE("every field is read") {
        const auto [cfg, error] = parse(R"({
            "baseline": "./b", "variant": "./v",
            "defaults": {"metrics": ["count", "size"],
                         "percentiles": [0, 0.5, 1],
                         "threshold_pct": 2, "time_interval_ms": 250.5,
                         "sort_by": "regression"},
            "nodes": [
                {"name": "io", "duql": "cat == \"POSIX\"",
                 "group_by": ["cat", "name"],
                 "children": [
                    {"name": "reads", "duql": "name == \"read\"",
                     "metrics": ["bandwidth"], "percentiles": [],
                     "threshold_pct": 7.5, "sort_by": "regression"},
                    {"name": "all"}]},
                {"name": ""}]})");
        CAPTURE(error);
        REQUIRE(cfg.has_value());
        CHECK(cfg->baseline == "./b");
        CHECK(cfg->variant == "./v");
        CHECK(cfg->defaults.metrics ==
              dstd::Vector<dstd::String>{"count", "size"});
        CHECK(cfg->defaults.percentiles == dstd::Vector<double>{0, 0.5, 1});
        CHECK(cfg->defaults.threshold_pct == 2);
        CHECK(cfg->defaults.time_interval_ms == 250.5);
        REQUIRE(cfg->nodes.size() == 2);
        const auto& io = cfg->nodes[0];
        CHECK(io.name == "io");
        CHECK(io.query == "cat == \"POSIX\"");
        CHECK(io.group_by == dstd::Vector<dstd::String>{"cat", "name"});
        CHECK(!io.metrics.has_value());
        REQUIRE(io.children.size() == 2);

        ComparisonConfig resolved = *cfg;
        resolved.resolve();
        const auto& reads = resolved.nodes[0].children[0];
        CHECK(reads.composed_query ==
              "(cat == \"POSIX\") AND (name == \"read\")");
        CHECK(reads.resolved_metrics ==
              dstd::Vector<dstd::String>{"bandwidth"});
        CHECK(reads.resolved_percentiles.empty());
        CHECK(reads.resolved_threshold_pct == 7.5);
        const auto& all = resolved.nodes[0].children[1];
        CHECK(all.composed_query == "cat == \"POSIX\"");
        CHECK(all.resolved_metrics.size() == 2);
        CHECK(all.resolved_threshold_pct == 2);
    }

    TEST_CASE("a node of an older file names its filter query") {
        const auto [cfg, error] =
            parse_with(R"("nodes":[{"name":"x","query":"name == \"read\""}])");
        CAPTURE(error);
        REQUIRE(cfg.has_value());
        CHECK(cfg->nodes[0].query == "name == \"read\"");
    }

    TEST_CASE("a config without nodes compares every event") {
        for (const char* members : {"", R"("nodes":[])"}) {
            const auto [cfg, error] = parse_with(members);
            CAPTURE(error);
            REQUIRE(cfg.has_value());
            CHECK(cfg->defaults.metrics.size() == 5);
            CHECK(cfg->defaults.time_interval_ms == 5000);
            REQUIRE(cfg->nodes.size() == 1);
            CHECK(cfg->nodes[0].name == "root");
            CHECK(cfg->nodes[0].query.empty());
        }
    }

    TEST_CASE("a value that does not fit is an error that names it") {
        const struct {
            const char* members;
            const char* where;
            const char* what;
        } cases[] = {
            {R"("defaults":[])", "'defaults'", "object"},
            {R"("defaults":{"metrics":"count"})", "'defaults.metrics'",
             "array"},
            {R"("defaults":{"metrics":["count",5]})", "'defaults.metrics[1]'",
             "string"},
            {R"("defaults":{"metrics":["counts"]})", "'defaults.metrics[0]'",
             "counts"},
            {R"("defaults":{"percentiles":[0.5,"0.9"]})",
             "'defaults.percentiles[1]'", "number"},
            {R"("defaults":{"percentiles":[95]})", "'defaults.percentiles[0]'",
             "at most 1"},
            {R"("defaults":{"threshold_pct":"5"})", "'defaults.threshold_pct'",
             "number"},
            {R"("defaults":{"threshold_pct":-1})", "'defaults.threshold_pct'",
             "at least 0"},
            {R"("defaults":{"time_interval_ms":0})",
             "'defaults.time_interval_ms'", "at least 0.001"},
            {R"("defaults":{"time_interval_ms":1e20})",
             "'defaults.time_interval_ms'", "at most 1e+12"},
            {R"("defaults":{"time_interval_ms":null})",
             "'defaults.time_interval_ms'", "number"},
            {R"("defaults":{"sort_by":"name"})", "'defaults.sort_by'", "name"},
            {R"("defaults":{"threshold":5})", "'defaults.threshold'", "known"},
            {R"("node":[])", "'node'", "known"},
            {R"("nodes":{})", "'nodes'", "array"},
            {R"("nodes":["x"])", "'nodes[0]'", "object"},
            {R"("nodes":[{"duql":"a"}])", "'nodes[0].name'", "missing"},
            {R"("nodes":[{"name":5}])", "'nodes[0].name'", "string"},
            {R"("nodes":[{"name":"x","filter":"a"}])", "'nodes[0].filter'",
             "known"},
            {R"("nodes":[{"name":"x","query":"a","duql":"b"}])",
             "'nodes[0].duql'", "second filter"},
            {R"("nodes":[{"name":"x","duql":5}])", "'nodes[0].duql'", "string"},
            {R"("nodes":[{"name":"x","group_by":"cat"}])",
             "'nodes[0].group_by'", "array"},
            {R"("nodes":[{"name":"x","group_by":["pid"]}])",
             "'nodes[0].group_by[0]'", "pid"},
            {R"("nodes":[{"name":"x","children":{}}])", "'nodes[0].children'",
             "array"},
            {R"("nodes":[{"name":"x","children":[{"name":"y"},)"
             R"({"name":"z","threshold_pct":true}]}])",
             "'nodes[0].children[1].threshold_pct'", "number"},
            {R"("nodes":[{"name":"x","time_interval_ms":5}])",
             "'nodes[0].time_interval_ms'", "known"},
        };
        for (const auto& c : cases) {
            CAPTURE(c.members);
            const auto [cfg, error] = parse_with(c.members);
            CAPTURE(error);
            CHECK(!cfg.has_value());
            CHECK(error.find(c.where) != dstd::String::npos);
            CHECK(error.find(c.what) != dstd::String::npos);
            CHECK(error.find("config.json") != dstd::String::npos);
        }
    }

    TEST_CASE("a config needs both paths") {
        const struct {
            const char* json;
            const char* text;
        } cases[] = {
            {R"({"variant":"v"})", "'baseline' is missing"},
            {R"({"baseline":"b"})", "'variant' is missing"},
            {R"({"baseline":"b","variant":["v"]})", "'variant' must be a str"},
            {R"({"baseline":"","variant":"v"})",
             "'baseline' must not be empty"},
            {R"(["b","v"])", "must be a JSON object"},
            {R"({"baseline":"b",})", "not valid JSON"},
            {"", "not valid JSON"},
        };
        for (const auto& c : cases) {
            CAPTURE(c.json);
            const auto [cfg, error] = parse(c.json);
            CAPTURE(error);
            CHECK(!cfg.has_value());
            CHECK(error.find(c.text) != dstd::String::npos);
        }
    }

    TEST_CASE("a file that is not there is an error with its reason") {
        dstd::String error;
        CHECK(!ComparisonConfig::from_json_file("/no/such/config.json", error));
        CHECK(error.find("cannot read /no/such/config.json") !=
              dstd::String::npos);
        CHECK(error.find("No such file") != dstd::String::npos);
    }
}
