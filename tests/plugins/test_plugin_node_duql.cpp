// SPDX-License-Identifier: MIT
// A duql `call` stage that names a registered plan node: the pipeline runs the
// node table to table, so the node's input is the columns the plan carries at
// that point (after a scan, after one select, after several) and its output is
// the schema the node declares.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/host/plugins.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <plugins/duql_trace.h>
#include <plugins/plugin_load.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cstdint>
#include <string>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

#ifndef TOY_NODE_PLUGIN_PATH
#error "TOY_NODE_PLUGIN_PATH must be defined by CMake"
#endif

namespace {

using plugin_test::try_load;

constexpr int EVENTS = 3;

// A trace file of `rows` events, indexed, ready for a View.
ViewFile file_of(dftu_utils_test::TestEnvironment& env, int rows) {
    return plugin_test::op_trace((env.dir() / "f").str(), 0, rows, 3);
}

// "toy_node.dup" is also a node; a `call` naming it must reach this op.
dftu_dataframe* toy_dup(const dftu_dataframe* df, std::int64_t n) {
    return dftu_dataframe_head(df, n);
}

struct DupOp {
    DupOp() {
        const dftu_op_desc op{"toy_node.dup",
                              DFTU_OP_SIG(FRAME, FRAME, I64, NONE),
                              reinterpret_cast<dftu_op_generic_fn>(&toy_dup)};
        REQUIRE(dftu_op_register(&op) == 0);
    }
    ~DupOp() { dftu_op_unregister("toy_node.dup"); }
};

// The frame a pipeline gives, or the message it fails with, at build time or
// while it runs.
struct Ran {
    dstd::Optional<dataframe::DataFrame> frame;
    dstd::String message;
};

Ran run(const View& v) {
    Ran out;
    if (auto kept = v.status(); !kept.has_value()) {
        out.message = kept.error().c_str();
        return out;
    }
    auto got = default_runtime().submit(v.collect()).get();
    if (!got.has_value()) {
        out.message = got.error().c_str();
        return out;
    }
    for (dataframe::Series& c : got->columns) c = c.materialize();
    out.frame = std::move(*got);
    return out;
}

// The frame's column names, comma separated, in order.
dstd::String joined_names(const dataframe::DataFrame& df) {
    dstd::String out;
    for (const dstd::SharedString& n : df.names) {
        if (!out.empty()) out += ",";
        out += dstd::String(n.view());
    }
    return out;
}

// The Int64 values of column `name`, comma separated, in row order.
dstd::String ints(const dataframe::DataFrame& df, dstd::StringView name) {
    dstd::String out;
    for (std::size_t i = 0; i < df.names.size(); ++i) {
        if (dstd::StringView(df.names[i]) != name) continue;
        const dataframe::Series& s = df.columns[i];
        for (std::int64_t r = 0; r < s.length(); ++r) {
            if (!out.empty()) out += ",";
            out += dstd::to_string(s.data<std::int64_t>()[r]);
        }
    }
    return out;
}

bool says(dstd::StringView message, dstd::StringView text) {
    return dstd::StringView(message).find(text) != dstd::StringView::npos;
}

// The toy trace of EVENTS rows, as a View over a fresh environment.
struct Scan {
    dftu_utils_test::TestEnvironment env{0};
    View view;

    Scan() : view(make_view(env)) {}

    static View make_view(dftu_utils_test::TestEnvironment& env) {
        REQUIRE(env.is_valid());
        return View::from_files({file_of(env, EVENTS)});
    }
};

// A pass-through after selects: the columns are name and dur, rows untouched.
void check_selected(const Ran& ran) {
    INFO(ran.message.c_str());
    REQUIRE(ran.frame.has_value());
    CHECK(joined_names(*ran.frame) == "name,dur");
    CHECK(ints(*ran.frame, "dur") == "10,11,12");
}

void check_refused(const Ran& ran, dstd::StringView first,
                   dstd::StringView second) {
    CHECK_FALSE(ran.frame.has_value());
    CHECK(says(ran.message, first));
    CHECK(says(ran.message, second));
}

// A `call` after the given selects pass-through the node with name and dur.
void check_selected_after(dstd::StringView query) {
    auto plugins = try_load(TOY_NODE_PLUGIN_PATH);
    if (!plugins) return;
    const Scan scan;
    check_selected(run(scan.view.duql(query)));
}

void check_call_refused(dstd::StringView query, dstd::StringView first,
                        dstd::StringView second) {
    auto plugins = try_load(TOY_NODE_PLUGIN_PATH);
    if (!plugins) return;
    const Scan scan;
    check_refused(run(scan.view.duql(query)), first, second);
}

}  // namespace

TEST_SUITE("View duql plugin node") {
    TEST_CASE("a call names a node right after the scan") {
        auto plugins = try_load(TOY_NODE_PLUGIN_PATH);
        if (!plugins) return;

        const Scan scan;

        Ran ran = run(scan.view.duql("call toy_node.pass()"));
        REQUIRE(ran.frame.has_value());
        // The node's input is the columns the plan carries: the scan's own,
        // not a projection a stage narrowed to.
        CHECK(ran.frame->num_rows() == EVENTS);
        CHECK(ran.frame->names.size() > 2);
        CHECK(ints(*ran.frame, "dur") == "10,11,12");
    }

    TEST_CASE("a call names a node after one select") {
        check_selected_after("select name, dur | call toy_node.pass()");
    }

    TEST_CASE("a call names a node after two selects") {
        check_selected_after(
            "select name, dur | select name, dur | call toy_node.pass()");
    }

    TEST_CASE("a call with an argument is refused: a node has no signature") {
        check_call_refused("select name, dur | call toy_node.pass(1)",
                           "takes no arguments", "toy_node.pass");
    }

    TEST_CASE("a call naming no node and no op is refused") {
        check_call_refused("call toy_node.nope()", "toy_node.nope",
                           "Unknown function");
    }

    TEST_CASE("an op of the same name wins over the node") {
        auto plugins = try_load(TOY_NODE_PLUGIN_PATH);
        if (!plugins) return;
        DupOp dup;

        const Scan scan;

        Ran ran = run(scan.view.duql("call toy_node.dup(1)"));
        INFO(ran.message.c_str());
        REQUIRE(ran.frame.has_value());
        CHECK(ran.frame->num_rows() == 1);

        // The op's own signature is what an argument-less call meets, not the
        // node's "takes no arguments".
        const Ran bare = run(scan.view.duql("call toy_node.dup()"));
        CHECK_FALSE(bare.frame.has_value());
        CHECK(says(bare.message, "too few arguments"));
        CHECK_FALSE(says(bare.message, "takes no arguments"));
    }
}
