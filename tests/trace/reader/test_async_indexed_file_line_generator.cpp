// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <checkpoint_indexer_helpers.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer_factory.h>
#include <dftracer/utils/trace/reader/async_indexed_file_line_generator.h>
#include <dftracer/utils/trace/reader/internal/reader_factory.h>
#include <doctest/doctest.h>
#include <generator_ok.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/reader/built_indexer.h>

using namespace dftracer::utils::trace::reader;
using namespace dftracer::utils::fileio::lines;
using namespace dftracer::utils;
using namespace dftracer::utils::coro;
using namespace dftracer::utils::trace::index::gzip;
using namespace dftracer::utils::trace::reader::internal;
using namespace dftu_utils_test;

// The first item of a generator of Results.
static CoroTask<dstd::Result<Line>> first_item(
    AsyncGenerator<dstd::Result<Line>> gen) {
    auto item = co_await gen.next();
    if (!item) {
        co_return common::make_error(common::ErrorCode::Unknown,
                                     "the generator ended without an item");
    }
    co_return std::move(*item);
}

// Helper: consume an AsyncGenerator<Line> into a vector of strings
static CoroTask<dstd::Vector<dstd::String>> collect_lines(
    AsyncGenerator<Line> gen) {
    dstd::Vector<dstd::String> result;
    while (true) {
        auto line = co_await gen.next();
        if (!line) break;
        result.push_back(dstd::String(line->content));
    }
    co_return result;
}

// Helper: consume an AsyncGenerator<Line> into a vector of Line copies
struct LineCopy {
    dstd::String content;
    std::size_t line_number;
};

static CoroTask<dstd::Vector<LineCopy>> collect_line_copies(
    AsyncGenerator<Line> gen) {
    dstd::Vector<LineCopy> result;
    while (true) {
        auto line = co_await gen.next();
        if (!line) break;
        result.push_back(
            LineCopy{dstd::String(line->content), line->line_number});
    }
    co_return result;
}

static void build_test_index(dstd::PathView gz_path,
                             std::size_t checkpoint_size) {
    auto indexer = built_indexer_helpers::built_indexer(gz_path, "",
                                                        checkpoint_size, true);
}

static dftracer::utils::trace::reader::IndexedFileLineIteratorConfig
line_range_config(dstd::PathView gz_path, std::size_t start, std::size_t end) {
    return dftracer::utils::trace::reader::IndexedFileLineIteratorConfig()
        .with_file(gz_path, dstd::fmt<"{}.idx">(gz_path))
        .with_line_range(start, end);
}

static dstd::Vector<dstd::String> read_lines(
    const dftracer::utils::trace::reader::IndexedFileLineIteratorConfig&
        config) {
    auto gen = dftu_utils_test::ok_items(async_indexed_file_lines(config));
    auto task = collect_lines(std::move(gen));
    return dftu_utils_test::ok(task.get());
}

static dstd::Vector<LineCopy> read_line_copies(
    const dftracer::utils::trace::reader::IndexedFileLineIteratorConfig&
        config) {
    auto gen = dftu_utils_test::ok_items(async_indexed_file_lines(config));
    auto task = collect_line_copies(std::move(gen));
    return dftu_utils_test::ok(task.get());
}

struct IndexedTestFile {
    TestEnvironment env;
    dstd::Path gz_path;

    IndexedTestFile(std::size_t lines, std::size_t checkpoint_size)
        : env(lines), gz_path(dstd::String(env.create_test_gzip_file().str())) {
        build_test_index(gz_path, checkpoint_size);
    }
};

static dstd::String test_line(int id) {
    return dstd::fmt<"{\"id\": {}, \"message\": \"Test message {}\"}">(id, id);
}

// `lines` is `count` lines that run from test line `first` to `last`.
static void check_lines(dstd::Span<const dstd::String> lines, std::size_t count,
                        int first, int last) {
    REQUIRE(lines.size() == count);
    CHECK(lines[0] == test_line(first));
    CHECK(lines[count - 1] == test_line(last));
}

static void check_line_range(std::size_t total, std::size_t start,
                             std::size_t end, std::size_t count, int first,
                             int last) {
    IndexedTestFile file(total, 1024);
    check_lines(read_lines(line_range_config(file.gz_path, start, end)), count,
                first, last);
}

TEST_SUITE("AsyncIndexedFileLineGenerator") {
    TEST_CASE("Basic Operations with Line Range" * doctest::test_suite("vg")) {
        SUBCASE("Read entire indexed file") {
            check_line_range(10, 1, 10, 10, 1, 10);
        }

        SUBCASE("Read partial line range") {
            check_line_range(20, 5, 10, 6, 5, 10);
        }

        SUBCASE("Read single line") {
            IndexedTestFile file(10, 1024);
            const dstd::Path& gz_path = file.gz_path;

            auto config = line_range_config(gz_path, 7, 7);

            auto lines = read_line_copies(config);

            REQUIRE(lines.size() == 1);
            CHECK(lines[0].content == test_line(7));
            CHECK(lines[0].line_number == 7);
        }

        SUBCASE("A last line that no newline ends") {
            TestEnvironment env(0);
            const dstd::Path plain = env.dir() / "open.txt";
            const dstd::Path gz_path = env.dir() / "open.txt.gz";
            ok(dstd::fs::write_file(plain, "one\ntwo\nthree"));
            REQUIRE(compress_file_to_gzip(plain, gz_path));
            build_test_index(gz_path, 1024);
            const auto lines =
                read_line_copies(line_range_config(gz_path, 2, 0));
            REQUIRE(lines.size() == 2);
            CHECK(lines[0].content == "two");
            CHECK(lines[1].content == "three");
            CHECK(lines[1].line_number == 3);
        }

        SUBCASE("A line longer than the buffer") {
            TestEnvironment env(0);
            const dstd::Path plain = env.dir() / "long.txt";
            const dstd::Path gz_path = env.dir() / "long.txt.gz";
            ok(dstd::fs::write_file(plain, "a\nabcdef\n\nabcdefgh"));
            REQUIRE(compress_file_to_gzip(plain, gz_path));
            build_test_index(gz_path, 1024);
            const auto check = [&](IndexedFileLineIteratorConfig config,
                                   std::size_t first) {
                const auto lines = read_line_copies(config.with_buffer_size(3));
                REQUIRE(lines.size() == 3);
                CHECK(lines[0].content == "abcdef");
                CHECK(lines[1].content == "");
                CHECK(lines[2].content == "abcdefgh");
                for (std::size_t i = 0; i < 3; ++i)
                    CHECK(lines[i].line_number == first + i);
            };
            check(line_range_config(gz_path, 2, 0), 2);
            check(line_range_config(gz_path, 2, 0).with_byte_range(2, 18), 2);
        }

        SUBCASE("Auto-detect end line") {
            // end=0 should auto-detect total lines: lines 10-15
            check_line_range(15, 10, 0, 6, 10, 15);
        }
    }

    TEST_CASE("Configuration with Reader") {
        SUBCASE("Use existing reader") {
            IndexedTestFile file(5, 1024);
            const dstd::Path& gz_path = file.gz_path;

            auto reader = dftu_utils_test::ok(
                ReaderFactory::create(gz_path, dstd::fmt<"{}.idx">(gz_path)));
            REQUIRE(reader != nullptr);

            auto config =
                dftracer::utils::trace::reader::IndexedFileLineIteratorConfig()
                    .with_reader(reader)
                    .with_line_range(2, 4)
                    .with_buffer_size(4096);

            check_lines(read_lines(config), 3, 2, 4);  // Lines 2, 3, 4
        }
    }

    TEST_CASE("Byte Range") {
        SUBCASE("Read with byte range") {
            IndexedTestFile file(10, 1024);
            const dstd::Path& gz_path = file.gz_path;

            auto config =
                dftracer::utils::trace::reader::IndexedFileLineIteratorConfig()
                    .with_file(gz_path, dstd::fmt<"{}.idx">(gz_path))
                    .with_byte_range(0, 200);

            auto lines = read_lines(config);

            CHECK(lines.size() > 0);
        }
    }

    TEST_CASE("Line Number Tracking") {
        SUBCASE("Line numbers match expected positions") {
            IndexedTestFile file(10, 1024);
            const dstd::Path& gz_path = file.gz_path;

            auto config = line_range_config(gz_path, 3, 7);

            auto lines = read_line_copies(config);

            REQUIRE(lines.size() == 5);
            CHECK(lines[0].line_number == 3);
            CHECK(lines[1].line_number == 4);
            CHECK(lines[2].line_number == 5);
            CHECK(lines[3].line_number == 6);
            CHECK(lines[4].line_number == 7);
        }
    }

    TEST_CASE("Error Handling") {
        SUBCASE("Null reader is an error item") {
            auto config =
                dftracer::utils::trace::reader::IndexedFileLineIteratorConfig()
                    .with_line_range(1, 10);

            auto task = first_item(async_indexed_file_lines(config));

            dftu_utils_test::expect_error(task.get(),
                                          common::ErrorCode::InvalidArgument,
                                          "Reader cannot be null");
        }

        SUBCASE("Non-existent file is an error item") {
            auto config =
                dftracer::utils::trace::reader::IndexedFileLineIteratorConfig()
                    .with_file("non_existent.gz", "non_existent.gz.idx");
            REQUIRE(config.error().has_value());

            auto task = first_item(async_indexed_file_lines(config));
            auto first = task.get();
            REQUIRE(!first.has_value());
            CHECK(dstd::StringView(first.error().c_str())
                      .find("does not exist") != dstd::StringView::npos);
        }
    }

    TEST_CASE("Large Files") {
        SUBCASE("Large line range") {
            TestEnvironment env(valgrind_scale(1000, 4));
            dstd::Path gz_path = env.create_test_gzip_file();

            build_test_index(gz_path, 4096);

            auto config =
                dftracer::utils::trace::reader::IndexedFileLineIteratorConfig()
                    .with_file(gz_path, dstd::fmt<"{}.idx">(gz_path))
                    .with_line_range(100, 200)
                    .with_buffer_size(16384);

            auto lines = read_lines(config);

            REQUIRE(lines.size() == 101);  // Lines 100-200 inclusive
            CHECK(lines[0] == test_line(100));
            CHECK(lines[100] == test_line(200));
        }
    }

    TEST_CASE("Generator Lifecycle" * doctest::test_suite("vg")) {
        SUBCASE("Generator done() after exhaustion") {
            IndexedTestFile file(3, 1024);
            const dstd::Path& gz_path = file.gz_path;

            auto config = line_range_config(gz_path, 1, 3);

            auto gen =
                dftu_utils_test::ok_items(async_indexed_file_lines(config));

            auto task = [](AsyncGenerator<Line> g) -> CoroTask<void> {
                // Consume all lines
                auto val1 = co_await g.next();
                CHECK(val1.has_value());

                auto val2 = co_await g.next();
                CHECK(val2.has_value());

                auto val3 = co_await g.next();
                CHECK(val3.has_value());

                // Should be done now
                auto val4 = co_await g.next();
                CHECK(!val4.has_value());

                CHECK(g.done());
                co_return;
            }(std::move(gen));

            dftu_utils_test::ok(task.get());
        }

        SUBCASE("Move semantics") {
            IndexedTestFile file(5, 1024);
            const dstd::Path& gz_path = file.gz_path;

            auto config = line_range_config(gz_path, 1, 5);

            auto gen1 =
                dftu_utils_test::ok_items(async_indexed_file_lines(config));
            auto gen2 = std::move(gen1);  // Move construct

            auto task = collect_lines(std::move(gen2));
            auto lines = dftu_utils_test::ok(task.get());

            REQUIRE(lines.size() == 5);
        }
    }
}
