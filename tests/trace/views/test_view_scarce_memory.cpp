// SPDX-License-Identifier: MIT
// A read whose state must come from the heap gets the room the hard cap keeps
// for such state, and never gives fewer rows because a request was refused.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/fileio/compress/gzip_member_reader.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/parse_inflated.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <generator_ok.h>
#include <memory/fallible_full.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/bootstrap_test_common.h>

#include <cstdint>
#include <cstdlib>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

namespace {

constexpr int EVENTS = 6000;
// Enough for more than one part of rows.
constexpr int MANY_EVENTS = 10 * EVENTS;
constexpr int RARE_EVERY = 100;
constexpr std::size_t FATAL_ROOM = std::size_t{192} << 20;
constexpr int CHILD_TIMEOUT_MS = 300000;
constexpr const char* TRACE_ENV = "DFTRACER_UTILS_TEST_TRACE";

dstd::Path trace_path() {
    const auto path = common::Env::get(TRACE_ENV);
    REQUIRE(path.has_value());
    return dstd::Path(*path);
}

View open_view() { return View::from_file(trace_path(), {}); }

// A trace of @p events, with its index unless @p should_index is false, read
// by @p test_case in a new process.
void check_in_child(dstd::StringView test_case, int events = EVENTS,
                    bool should_index = true) {
    dftu_utils_test::TestEnvironment env;
    REQUIRE(env.is_valid());
    dstd::String text = "[\n";
    for (int i = 0; i < events; ++i)
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"{}\",\"cat\":\"POSIX\","
            "\"pid\":1,\"tid\":1,\"ph\":\"X\",\"ts\":{},"
            "\"dur\":5,\"args\":{\"ret\":{}}}\n">(
            text, i, i % RARE_EVERY == 0 ? "rare" : "read", i * 10, i);
    const dstd::Path trace = env.dir() / "t.pfw.gz";
    dftu_utils_test::write_gz_trace(trace, text);
    if (should_index)
        REQUIRE(dftu_utils_test::ok(View::from_file(trace, {})
                                        .duql(R"(name == "rare")")
                                        .collect()
                                        .get())
                    .num_rows() == events / RARE_EVERY);
    ::setenv(TRACE_ENV, trace.c_str(), 1);
    const auto child = fresh_process::run(test_case, CHILD_TIMEOUT_MS);
    ::unsetenv(TRACE_ENV);
    CHECK_MESSAGE(child.ok(), child.output);
}

// The threads of the runtime start before the cap, so their heaps are cold
// while the calling thread waits.
struct Scarce {
    Scarce() {
        default_runtime();
        refused.emplace(FATAL_ROOM);
        REQUIRE(FallibleRefused::holds());
    }
    dstd::Optional<FallibleRefused> refused;
};

}  // namespace

TEST_SUITE("scarce memory") {
    TEST_CASE("filtered rows with no fallible room" * doctest::skip()) {
        fresh_process::announce();
        const Scarce scarce;
        const auto rows = dftu_utils_test::ok(
            open_view().duql(R"(name == "rare")").collect().get());
        CHECK(rows.num_rows() == MANY_EVENTS / RARE_EVERY);
    }
    TEST_CASE("a filter keeps the chunks whose counts need the fatal room") {
        check_in_child("filtered rows with no fallible room", MANY_EVENTS);
    }

    TEST_CASE("scanned rows with no fallible room" * doctest::skip()) {
        fresh_process::announce();
        const Scarce scarce;
        const auto rows = dftu_utils_test::ok(
            open_view().duql("args.ret >= 0").collect().get());
        CHECK(rows.num_rows() == MANY_EVENTS);
    }
    TEST_CASE("a scan reads every line in the fatal room") {
        check_in_child("scanned rows with no fallible room", MANY_EVENTS);
    }

    TEST_CASE("first query with no fallible room" * doctest::skip()) {
        fresh_process::announce();
        const Scarce scarce;
        const auto rows = open_view().duql("args.ret >= 0").collect().get();
        if (rows)
            CHECK(rows->num_rows() == EVENTS);
        else
            CHECK_MESSAGE(rows.error().is(dstd::Condition::OutOfMemory),
                          rows.error().message());
    }
    TEST_CASE("a query that builds its index in no fallible room ends") {
        check_in_child("first query with no fallible room", EVENTS, false);
    }

    TEST_CASE("counted events with no fallible room" * doctest::skip()) {
        fresh_process::announce();
        const Scarce scarce;
        const auto table =
            dftu_utils_test::ok(open_view()
                                    .group_by({GroupKey::name()})
                                    .agg({{AggOp::Count, "", "n"}})
                                    .collect()
                                    .get());
        std::int64_t total = 0;
        for (const auto& [name, n] : bootstrap_test::counts(table)) total += n;
        CHECK(total == EVENTS);
    }
    TEST_CASE("a grouped count takes every event in the fatal room") {
        check_in_child("counted events with no fallible room");
    }

    // As dftracer_event_count counts a file with no index.
    TEST_CASE("streamed lines with no fallible room" * doctest::skip()) {
        fresh_process::announce();
        const dstd::Path trace = trace_path();
        const dstd::File file =
            dftu_utils_test::ok(dstd::File::open(trace, {}));
        const dstd::NativeHandle fd = file.native_handle();
        const std::uint64_t size = dftu_utils_test::ok(file.stat()).size;
        const Scarce scarce;
        int parsed = 0;
        int refused = 0;
        dftu_utils_test::ok(
            default_runtime().block_on([&]() -> coro::CoroTask<void> {
                auto members = dftu_utils_test::ok_items(
                    fileio::compress::decode_gzip_members(fd, size));
                simdjson::dom::parser parser;
                while (true) {
                    auto text = co_await members.next();
                    if (!text) break;
                    dstd::String lines(*text);
                    trace::strip_array_delimiters(lines.data(), lines.size());
                    const std::size_t length = lines.size();
                    lines.resize(length + simdjson::SIMDJSON_PADDING, '\0');
                    trace::parse_lines(
                        parser, dstd::StringView(lines.data(), length),
                        [&](simdjson::dom::element, dstd::StringView) {
                            ++parsed;
                        },
                        [&](dstd::StringView, std::size_t) { ++refused; });
                }
            }()));
        CHECK(parsed == EVENTS);
        CHECK(refused == 0);
    }
    TEST_CASE("a streamed member gives every line in the fatal room") {
        check_in_child("streamed lines with no fallible room");
    }
}
