// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz_api.h>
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

namespace {}  // namespace

TEST_SUITE("viz_stats_fastpath") {
    // The stored-aggregate fast path must produce byte-identical output to a
    // full live decode (nofast=1) for every unfiltered group-by-name window.
    TEST_CASE("fast path equals live scan over a multi-member trace") {
        const int n = 3000;
        // Not a .gz file: TraceIndex scans the dir and must see only the trace.
        const auto at = gzip_member_helpers::make_rechunk_case(
            "viz_stats_fast", "src.raw", make_trace(n));
        const dstd::String& src = at.src;
        const dstd::String& gz = at.gz;

        TraceIndex index(dstd::String(at.dir.str()),
                         dstd::String(at.index_dir));
        {
            // Rechunk into many small members, then build the index; both need
            // a runtime. Members are the atomic decode/aggregate unit, so
            // several must sit fully inside a window for the fast path to skip
            // decodes.
            Runtime rt(4);
            auto task = coro::with_scope(
                [&](coro::Scope&) -> coro::CoroTask<dstd::Result<void>> {
                    auto rechunked =
                        co_await fileio::compress::gzip_rechunk_to_members(
                            dstd::String(src), dstd::String(gz),
                            /*member_size=*/4096,
                            /*level=*/6);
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
                dstd::String live = get_body(router, q + "&nofast=1");
                INFO("group=" << g << " window [" << w.begin << ", " << w.end
                              << "]");
                CHECK(fast == live);
            }
        }
    }
}
