// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz_api.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_rechunker.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <domains/server/viz_serve.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/gzip_member_helpers.h>

#include <fstream>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;
using namespace dftracer::utils::domains::server::viz_test;

namespace {

dstd::String without_coverage(dstd::StringView body) {
    constexpr dstd::StringView KEY = ",\"coverage\":";
    dstd::String out;
    for (;;) {
        const auto at = body.find(KEY);
        out += body.substr(0, at);
        if (at == dstd::StringView::npos) return out;
        body.remove_prefix(body.find_first_of(",}", at + KEY.size()));
    }
}

}  // namespace

TEST_SUITE("viz_stats_fastpath") {
    // A filter that keeps every event forces the live scan. Its rows must equal
    // those of the unfiltered request but for the coverage, which the summary
    // does not hold.
    TEST_CASE("fast path equals live scan over a multi-member trace") {
        const int n = 3000;
        // Not a .gz file: TraceIndex scans the dir and must see only the trace.
        const auto at = gzip_member_helpers::make_rechunk_case(
            "viz_stats_fast", "src.raw", make_trace(n));
        const dstd::Path& src = at.src;
        const dstd::Path& gz = at.gz;

        TraceIndex index(at.dir, at.index_dir);
        {
            // Rechunk into many small members, then build the index; both need
            // a runtime. Members are the atomic decode/aggregate unit, so
            // several must sit fully inside a window for the fast path to skip
            // decodes.
            Runtime rt(4);
            auto task = coro::with_scope(
                [&](coro::Scope&) -> coro::CoroTask<dstd::Result<void>> {
                    auto rechunking = fileio::compress::gzip_rechunk_to_members(
                        src, gz, /*member_size=*/4096, /*level=*/6);
                    auto rechunked = co_await rechunking;
                    if (!rechunked) co_return rechunked.error();
                    co_return co_await index.initialize();
                });
            dftu_utils_test::ok(rt.submit(std::move(task), "setup").wait());
            rt.shutdown();
        }
        REQUIRE(index.file_count() == 1);

        Router router;
        register_viz_api(router, index);

        // ts_normalize=0 keeps begin/end in the trace's own units (ts=1000+i).
        struct Window {
            long begin;
            long end;
        };
        const dstd::Vector<Window> windows = {
            {0, 1000000},                // whole trace
            {1500, 3500},                // many fully-covered interior members
            {2000, 4000}, {2345, 4111},  // off-boundary edges
            {2000, 2100},                // narrow: falls inside a single member
            {3900, 4100},                // near the tail
        };

        // Every fast-path group (name/cat/pid) must match its live scan.
        const char* groups[] = {"name", "cat", "pid"};
        for (const auto& w : windows) {
            for (const char* g : groups) {
                dstd::String q =
                    "/api/viz/stats?begin=" + dstd::to_string(w.begin) +
                    "&end=" + dstd::to_string(w.end) +
                    "&summary=1&ts_normalize=0&group=" + g;
                dstd::String fast = get_body(router, q);
                dstd::String live = get_body(router, q + "&duql=dur%3E%3D0");
                INFO("group=" << g << " window [" << w.begin << ", " << w.end
                              << "]");
                CHECK(fast.find("\"count\"") != dstd::String::npos);
                CHECK(without_coverage(fast) == without_coverage(live));
            }
        }
    }

    TEST_CASE("rows with equal totals come in the order of their names") {
        const char* names[] = {"write", "stat", "read",
                               "open",  "mmap", "close"};
        dstd::String trace = "[\n";
        for (int i = 0; i < 60; ++i)
            trace += dstd::fmt<
                "{\"id\":{},\"name\":\"{}\",\"cat\":\"c{}\",\"pid\":1,\"tid\":"
                "1,"
                "\"ts\":{},\"dur\":10,\"ph\":1}\n">(
                i, names[i % 6], names[i % 6], 1000 + 20 * i);
        const auto served = serve("viz_stats_ties", trace);

        const auto in_order = [](dstd::StringView body,
                                 dstd::StringView prefix) {
            std::size_t last = 0;
            for (const char* name :
                 {"close", "mmap", "open", "read", "stat", "write"}) {
                const auto at =
                    body.find(dstd::fmt<"\"{}{}\"">(prefix, name), last);
                if (at == dstd::StringView::npos) return false;
                last = at;
            }
            return true;
        };
        const dstd::StringView all = "begin=0&end=1000000";
        const dstd::StringView part = "begin=0&end=595";
        for (const auto window : {all, part}) {
            CAPTURE(window);
            const auto stats =
                get(*served, dstd::fmt<"/api/viz/stats?{}&summary=1">(window));
            CHECK_MESSAGE(in_order(stats, ""), stats);
            // Only a live scan knows the coverage.
            CHECK((stats.find("\"coverage\":0") == dstd::String::npos) ==
                  (window == part));
            const auto cats =
                get(*served,
                    dstd::fmt<"/api/viz/stats?{}&summary=1&group=cat">(window));
            CHECK_MESSAGE(in_order(cats, "c"), cats);
            const auto tree = get(
                *served, dstd::fmt<"/api/viz/calltree?{}&summary=1">(window));
            CHECK_MESSAGE(in_order(tree, ""), tree);
        }
    }
}
