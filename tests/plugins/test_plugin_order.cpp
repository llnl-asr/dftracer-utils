// SPDX-License-Identifier: MIT
// Fold ordering from the plugins' declared provides/consumes: a consumer
// registered before its producer still reads the producer's whole-scan
// accumulator, and the three graph faults (missing provider, duplicate
// provider, cycle) fail at build instead of after a wasted scan.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/abi.h>
#include <doctest/doctest.h>
#include <plugins/slice_callbacks.h>
#include <plugins/test_plugin_common.h>

#include <atomic>
#include <cstdint>

using namespace dftracer::utils;

using View = dftracer::utils::trace::views::View;
using ViewFile = dftracer::utils::trace::views::ViewFile;

namespace {

using plugin_test::make_bare_plugin;

constexpr const char* STATS_NAME = "com.example.order_stats";

// A plugin whose provides/consumes come from `self`, for the graph checks.
struct NameLists {
    dstd::Vector<const char*> provides{nullptr};
    dstd::Vector<const char*> consumes{nullptr};
};

const char* const* names_provides(void* self) {
    return static_cast<NameLists*>(self)->provides.data();
}
const char* const* names_consumes(void* self) {
    return static_cast<NameLists*>(self)->consumes.data();
}

dftu_plugin make_graph_plugin(NameLists* st) {
    dftu_plugin p = make_bare_plugin(st);
    p.provides = names_provides;
    p.consumes = names_consumes;
    return p;
}

// The producer: one zero-key accumulator over the whole scan, named
// STATS_NAME, which the consumer reads back by that name.
dftu_status producer_on_batch(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                              const dftu_plugin_host* host) {
    const auto* agg = static_cast<const dftu_svc_agg*>(
        host->get_service(host->h, DFTU_SVC_AGG));
    if (!agg || !agg->agg_new) return DFTU_OK;
    const dftu_agg_col specs[1] = {
        {DFTU_AGG_COUNT, nullptr, "count", 0.0, nullptr}};
    dftu_agg* a = nullptr;
    const dftu_status st =
        agg->agg_new(ctx, host->h, STATS_NAME, nullptr, 0, specs, 1, &a);
    if (st < 0) return st;
    return agg->agg_accumulate(ctx, host->h, a, df);
}

const char* const g_produced[2] = {STATS_NAME, nullptr};
const char* const* producer_provides(void*) { return g_produced; }

dftu_plugin make_producer() {
    dftu_plugin p = make_bare_plugin();
    p.on_batch = producer_on_batch;
    p.provides = producer_provides;
    return p;
}

// The consumer: at finalize it fetches the producer's merged accumulator and
// records the row count it found. Zero means it ran first and saw nothing.
std::atomic<std::int64_t> g_seen_rows{-1};

dftu_status consumer_on_finalize(dftu_ctx* ctx, void*,
                                 const dftu_plugin_host* host, dftu_task**) {
    const auto* agg = static_cast<const dftu_svc_agg*>(
        host->get_service(host->h, DFTU_SVC_AGG));
    dftu_dataframe* res = nullptr;
    if (agg && agg->agg_result) {
        const dftu_status st = agg->agg_result(ctx, host->h, STATS_NAME, &res);
        if (st < 0) return st;
    }
    g_seen_rows.store(
        res ? static_cast<std::int64_t>(dftu_dataframe_num_rows(res)) : 0);
    if (res) dftu_dataframe_free(res);
    return DFTU_OK;
}

dftu_status consumer_on_batch(dftu_ctx*, void*, const dftu_dataframe*,
                              const dftu_plugin_host*) {
    return DFTU_OK;
}

const char* const g_consumed[2] = {STATS_NAME, nullptr};
const char* const* consumer_consumes(void*) { return g_consumed; }

dftu_plugin make_consumer() {
    dftu_plugin p = make_bare_plugin();
    p.on_batch = consumer_on_batch;
    p.on_finalize = consumer_on_finalize;
    p.consumes = consumer_consumes;
    return p;
}

void run_host(dstd::Vector<dftu_plugin*> plugins,
              dstd::Vector<ViewFile> files) {
    test_plugin_common::run_injected(std::move(plugins), std::move(files),
                                     "plugin-order");
}

void check_fold_order(dstd::Vector<dftu_plugin*> plugins, std::size_t first,
                      std::size_t second) {
    auto set = plugins::host::build_injected_plugins(std::move(plugins));
    REQUIRE(set.has_value());
    dstd::Vector<std::size_t> order = plugins::host::fold_order(*set);
    REQUIRE(order.size() == 2);
    CHECK(order[0] == first);
    CHECK(order[1] == second);
}

void check_build_refused(dstd::Vector<dftu_plugin*> plugins,
                         dstd::StringView named, dstd::StringView reason) {
    INFO("named: ", named);
    auto set = plugins::host::build_injected_plugins(std::move(plugins));
    REQUIRE_FALSE(set.has_value());
    CHECK(set.error().message().find(named) != dstd::StringView::npos);
    CHECK(set.error().message().find(reason) != dstd::StringView::npos);
}

}  // namespace

TEST_SUITE("PluginFoldOrder") {
    TEST_CASE("a consumer registered first still reads its producer") {
        dftu_utils_test::TestEnvironment env(40);
        ViewFile file = test_plugin_common::index_trace(
            test_plugin_common::write_events_trace(env, "t", 40));

        dftu_plugin consumer = make_consumer();
        dftu_plugin producer = make_producer();

        // Deliberately the wrong order: the consumer is given first, as a
        // "--plugin consumer --plugin producer" command line would.
        g_seen_rows.store(-1);
        run_host({&consumer, &producer}, {file});
        CHECK(g_seen_rows.load() == 1);

        // The natural order must agree.
        g_seen_rows.store(-1);
        run_host({&producer, &consumer}, {file});
        CHECK(g_seen_rows.load() == 1);
    }

    TEST_CASE("the provider is ordered before its consumer") {
        dftu_plugin consumer = make_consumer();
        dftu_plugin producer = make_producer();
        check_fold_order({&consumer, &producer}, 1, 0);
    }

    TEST_CASE("independent plugins keep their registration order") {
        NameLists a, b;
        dftu_plugin pa = make_graph_plugin(&a);
        dftu_plugin pb = make_graph_plugin(&b);
        check_fold_order({&pa, &pb}, 0, 1);
    }

    TEST_CASE("a consumed name no plugin provides fails the build") {
        NameLists consumer;
        consumer.consumes = {"com.example.absent", nullptr};
        dftu_plugin p = make_graph_plugin(&consumer);
        check_build_refused({&p}, "com.example.absent",
                            "no loaded plugin provides");
    }

    TEST_CASE("two plugins providing the same name fail the build") {
        NameLists a, b;
        a.provides = {"com.example.dup", nullptr};
        b.provides = {"com.example.dup", nullptr};
        dftu_plugin pa = make_graph_plugin(&a);
        dftu_plugin pb = make_graph_plugin(&b);
        check_build_refused({&pa, &pb}, "com.example.dup", "both provide");
    }

    TEST_CASE("a provides/consumes cycle fails the build") {
        NameLists a, b;
        a.provides = {"com.example.a", nullptr};
        a.consumes = {"com.example.b", nullptr};
        b.provides = {"com.example.b", nullptr};
        b.consumes = {"com.example.a", nullptr};
        dftu_plugin pa = make_graph_plugin(&a);
        dftu_plugin pb = make_graph_plugin(&b);
        // The message names each plugin and the name that links it to the next.
        check_build_refused({&pa, &pb}, "cycle",
                            "plugin 1 -[com.example.b]-> plugin "
                            "0 -[com.example.a]-> plugin 1");
    }

    TEST_CASE("a dftu.-prefixed provided name fails the build") {
        NameLists a;
        a.provides = {"dftu.hash.fnv1a", nullptr};
        dftu_plugin pa = make_graph_plugin(&a);
        check_build_refused({&pa}, "dftu.hash.fnv1a", "belongs to the host");
    }

    TEST_CASE("a dftu.-prefixed consumed name fails the build") {
        NameLists a;
        a.consumes = {"dftu.svc.agg", nullptr};
        dftu_plugin pa = make_graph_plugin(&a);
        check_build_refused({&pa}, "dftu.svc.agg", "belongs to the host");
    }

    TEST_CASE("a plugin consuming its own name is not a cycle") {
        NameLists a;
        a.provides = {"com.example.self", nullptr};
        a.consumes = {"com.example.self", nullptr};
        dftu_plugin pa = make_graph_plugin(&a);
        auto set = plugins::host::build_injected_plugins({&pa});
        REQUIRE(set.has_value());
        CHECK(plugins::host::fold_order(*set).size() == 1);
    }
}
