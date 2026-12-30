// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <atomic>
#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;

namespace {

constexpr int FILES = 8;

dstd::String line(int r, dstd::StringView l) {
    return dstd::fmt<
        R"({"id":{},"name":"n","cat":"C","pid":1,"tid":1,"ts":{},"dur":1,)"
        R"("ph":"X","args":{"r":{},"l":{}}})"
        "\n">(r, r, r, l);
}

// A new trace whose files hold a list or a number at `args.l`, by turns, the
// last one with a wrong checksum if `is_broken`.
View new_trace(const TestEnvironment& env, int at, bool is_broken = false) {
    const dstd::Path dir = env.dir() / dstd::fmt<"t{}">(at);
    ok(dstd::fs::create_directories(dir));
    for (int f = 0; f < FILES; ++f) {
        dstd::Vector<std::uint8_t> bytes;
        for (int b = 0; b < 4; ++b)
            test_view_common::append_gzip_member(
                bytes, line(f, f % 2 ? dstd::fmt<"{}">(f)
                                     : dstd::fmt<"[{}, {}]">(f, f + 1)));
        if (is_broken && f == FILES - 1)
            std::fill_n(bytes.end() - 8, 4, std::uint8_t{0});
        ok(dstd::fs::write_file(
            dir / dstd::fmt<"{}.pfw.gz">(f),
            {reinterpret_cast<const char*>(bytes.data()), bytes.size()}));
    }
    return ok(default_runtime().block_on(View::from_directory(dir)));
}

}  // namespace

TEST_SUITE("OpenLists") {
    TEST_CASE("a cancel at any point of the read ends it with no abort") {
        const TestEnvironment env(1);
        int cancelled = 0;
        bool is_whole = false;
        for (int at = 1; at < 400 && !is_whole; at += at < 40 ? 1 : 7) {
            auto polls = dstd::make_shared<std::atomic<int>>(0);
            const auto rows =
                new_trace(env, at)
                    .cancel_when([polls, at] { return ++*polls > at; })
                    .duql("select args.r, args.l")
                    .collect()
                    .get();
            if (rows) {
                is_whole = polls->load() <= at;
                if (is_whole) CHECK(rows->num_rows() == FILES * 4);
            } else {
                expect_condition(rows, dstd::Condition::Cancelled);
            }
            cancelled += !is_whole;
        }
        CHECK(is_whole);
        CHECK(cancelled > 10);
    }

    TEST_CASE("a stream closed after its first rows stops with no abort") {
        const TestEnvironment env(1);
        for (int round = 0; round < 40; ++round) {
            const View view = new_trace(env, round)
                                  .memory_budget(round % 2 ? 4096 : 0)
                                  .duql("select args.r, args.l");
            const auto rows =
                ok(default_runtime()
                       .submit([](View v) -> coro::CoroTask<std::int64_t> {
                           auto gen = v.stream(1);
                           std::int64_t n = 0;
                           while (n == 0) {
                               auto chunk = co_await gen.next();
                               if (!chunk) break;
                               n = ok(std::move(*chunk)).num_rows();
                           }
                           co_return n;
                       }(view))
                       .get());
            CHECK(rows > 0);
        }
    }

    TEST_CASE("the error of the scan for the lists reaches the caller") {
        const TestEnvironment env(1);
        for (int round = 0; round < 40; ++round) {
            const auto rows = new_trace(env, round, true)
                                  .duql("select args.r, args.l")
                                  .collect()
                                  .get();
            REQUIRE_FALSE(rows.has_value());
            CHECK(rows.error().message().find("is damaged") !=
                  dstd::StringView::npos);
        }
    }

    TEST_CASE("files that go bad during the read end it with their error") {
        const TestEnvironment env(1);
        int failed = 0;
        bool is_whole = false;
        for (int at = 1; at < 400 && !is_whole; at += at < 40 ? 1 : 7) {
            auto polls = dstd::make_shared<std::atomic<int>>(0);
            const dstd::Path dir = env.dir() / dstd::fmt<"t{}">(at);
            const auto rows =
                new_trace(env, at)
                    .cancel_when([polls, at, dir] {
                        if (++*polls == at)
                            for (int f = 0; f < FILES; ++f)
                                dstd::fs::write_file(
                                    dir / dstd::fmt<"{}.pfw.gz">(f), "bad")
                                    .discard();
                        return false;
                    })
                    .duql("select args.r, args.l")
                    .collect()
                    .get();
            if (rows)
                is_whole = polls->load() < at;
            else
                CHECK_FALSE(rows.error().is(dstd::Condition::Cancelled));
            failed += !rows.has_value();
        }
        CHECK(is_whole);
        CHECK(failed > 10);
    }
}
