// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <checkpoint_indexer_helpers.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer_factory.h>
#include <dftracer/utils/trace/reader/internal/reader.h>
#include <dftracer/utils/trace/reader/internal/reader_factory.h>
#include <dftracer/utils/trace/reader/internal/stream.h>
#include <dftracer/utils/trace/reader/internal/stream_type.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/reader/built_indexer.h>
#include <trace/reader/stream_helpers.h>

#include <climits>
#include <string>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index::gzip;
using namespace dftracer::utils::trace::reader::internal;
using namespace dftu_utils_test;

namespace {

struct ReaderFixture {
    TestEnvironment env;
    dstd::Path gz_file;
    dstd::Path idx_file;
    dstd::SharedPtr<Reader> reader;

    template <class... Args>
    explicit ReaderFixture(Args... args) : env(args...) {
        REQUIRE(env.is_valid());
        gz_file = env.create_test_gzip_file().str();
        REQUIRE(!gz_file.empty());
        idx_file = env.get_index_path(gz_file);
        {
            auto indexer = built_indexer_helpers::built_indexer(
                gz_file, idx_file, mb_to_b(0.5));
        }
        reader = dftu_utils_test::ok(ReaderFactory::create(gz_file, idx_file));
        REQUIRE(reader != nullptr);
    }

    bool has_lines(dstd::StringView tests) const {
        if (reader->line_count() != 0) return true;
        MESSAGE("Skipping " << tests << " tests - no line data available");
        return false;
    }
};

using stream_helpers::open_stream;
using stream_helpers::read_to_end;

// Hands each non-empty read of `stream` to `on_read` until it is done, empty
// or `on_read` returns false.
template <class OnRead>
void each_read(ReaderStream& stream, std::size_t chunk, OnRead on_read) {
    dstd::Vector<char> buffer(chunk);
    while (!stream.done()) {
        const std::size_t bytes_read =
            dftu_utils_test::ok(stream.read(buffer.data(), buffer.size()));
        if (bytes_read == 0) break;
        if (!on_read(dstd::StringView(buffer.data(), bytes_read))) break;
    }
}

struct ReadTotals {
    int read_count = 0;
    std::size_t total = 0;
};

// The reads of the first thousand bytes of `type`, with `measure` of each read
// summed.
template <class Measure>
ReadTotals first_kb_totals(Reader& reader, StreamType type, std::size_t chunk,
                           Measure measure) {
    auto stream = open_stream(reader, type, RangeType::ByteRange, 0, 1000);
    REQUIRE(stream != nullptr);
    ReadTotals totals;
    each_read(*stream, chunk, [&](dstd::StringView data) {
        totals.read_count++;
        totals.total += measure(data);
        return true;
    });
    return totals;
}

int count_reads(ReaderStream& stream, int max_reads) {
    int reads = 0;
    each_read(stream, 1024, [&](dstd::StringView) {
        reads++;
        return reads < max_reads;
    });
    return reads;
}

// A line range of about ten lines reads at most eleven times.
void check_line_range_reads(Reader& reader, StreamType type, std::size_t from,
                            std::size_t to, int max_reads) {
    auto stream = open_stream(reader, type, RangeType::LineRange, from, to);
    REQUIRE(stream != nullptr);
    const int line_count = count_reads(*stream, max_reads);
    CHECK(line_count > 0);
    CHECK(line_count <= 11);
}

std::size_t newlines_read(Reader& reader, StreamType type, RangeType range,
                          std::size_t from, std::size_t to) {
    auto stream = open_stream(reader, type, range, from, to);
    REQUIRE(stream != nullptr);
    std::size_t total = 0;
    each_read(*stream, 512, [&](dstd::StringView data) {
        total += stream_helpers::newline_count(data);
        return true;
    });
    return total;
}

dstd::String bytes_with_buffer(Reader& reader, std::size_t to,
                               std::size_t buffer_size) {
    auto stream =
        dftu_utils_test::ok(reader.stream(StreamConfig()
                                              .stream_type(StreamType::Bytes)
                                              .range_type(RangeType::ByteRange)
                                              .from(0)
                                              .to(to)
                                              .buffer_size(buffer_size)));
    return read_to_end(*stream, 512 * 1024);
}

dstd::Vector<dstd::String> line_reads_with_buffer(Reader& reader,
                                                  std::size_t buffer_size) {
    auto stream =
        dftu_utils_test::ok(reader.stream(StreamConfig()
                                              .stream_type(StreamType::Line)
                                              .range_type(RangeType::LineRange)
                                              .from(1)
                                              .to(50)
                                              .buffer_size(buffer_size)));
    dstd::Vector<dstd::String> lines;
    char buffer[4096];
    while (!stream->done()) {
        std::size_t bytes_read =
            dftu_utils_test::ok(stream->read(buffer, sizeof(buffer) - 1));
        if (bytes_read > 0) {
            buffer[bytes_read] = '\0';
            lines.push_back(dstd::String(buffer, bytes_read));
        }
    }
    return lines;
}

dstd::Vector<dstd::String> multi_lines_with_buffer(Reader& reader,
                                                   std::size_t buffer_size) {
    auto stream = dftu_utils_test::ok(
        reader.stream(StreamConfig()
                          .stream_type(StreamType::MultiLines)
                          .range_type(RangeType::LineRange)
                          .from(1)
                          .to(50)
                          .buffer_size(buffer_size)));
    const dstd::String content = read_to_end(*stream, 64 * 1024);
    dstd::Vector<dstd::String> lines;
    dftu_utils_test::LineStream ss(content);
    dstd::String line;
    while (ss.next(line)) {
        if (!line.empty()) {
            lines.push_back(line);
        }
    }
    return lines;
}

// The default buffer (0) gives the reference every buffer size must match.
template <class Read>
void check_buffer_sizes(dstd::StringView stream,
                        dstd::Span<const std::size_t> buffer_sizes, Read read) {
    const auto reference = read(std::size_t{0});
    for (std::size_t buf_size : buffer_sizes) {
        INFO("Testing ", stream, " stream with buffer size: ", buf_size);
        const auto got = read(buf_size);
        CHECK(got.size() == reference.size());
        CHECK(got == reference);
    }
}

}  // namespace

TEST_CASE("C++ Reader Streaming API - BYTES stream" *
          doctest::test_suite("vg")) {
    ReaderFixture fx(valgrind_scale(1000, 10));
    auto& reader = fx.reader;
    REQUIRE(reader->is_valid());

    SUBCASE("BYTES + BYTE_RANGE - Raw bytes in exact range") {
        auto stream = open_stream(*reader, StreamType::Bytes,
                                  RangeType::ByteRange, 0, 100);
        REQUIRE(stream != nullptr);

        const dstd::String result = read_to_end(*stream, 1024);

        CHECK(result.size() <= 100);
        CHECK(!result.empty());
    }

    SUBCASE("BYTES + BYTE_RANGE - Multiple reads") {
        auto stream = open_stream(*reader, StreamType::Bytes,
                                  RangeType::ByteRange, 0, 500);
        REQUIRE(stream != nullptr);

        char buffer[128];
        std::size_t total_read = 0;
        int read_count = 0;

        while (!stream->done()) {
            std::size_t bytes_read =
                dftu_utils_test::ok(stream->read(buffer, sizeof(buffer)));
            total_read += bytes_read;
            read_count++;

            if (bytes_read == 0) {
                break;
            }
        }

        CHECK(total_read <= 500);
        CHECK(read_count > 1);  // Should have multiple reads
    }

    SUBCASE("BYTES + LINE_RANGE - Raw bytes covering line range") {
        if (reader->line_count() == 0) {
            MESSAGE("Skipping LINE_RANGE test - no line data available");
            return;
        }

        auto stream = open_stream(*reader, StreamType::Bytes,
                                  RangeType::LineRange, 1, 10);
        REQUIRE(stream != nullptr);

        const dstd::String result = read_to_end(*stream, 1024);

        CHECK(!result.empty());
    }

    SUBCASE("Stream reset workaround - recreate stream") {
        // NOTE: reset() has a known limitation - it clears all state including
        // file paths, making it impossible to reinitialize. The workaround is
        // to create a new stream instead of calling reset().

        char buffer[128];
        dstd::String first_read;

        // First stream
        {
            auto stream1 = open_stream(*reader, StreamType::Bytes,
                                       RangeType::ByteRange, 0, 100);
            REQUIRE(stream1 != nullptr);

            std::size_t bytes =
                dftu_utils_test::ok(stream1->read(buffer, sizeof(buffer)));
            if (bytes > 0) {
                first_read.append(buffer, bytes);
            }
        }

        // Second stream (equivalent to reset)
        {
            auto stream2 = open_stream(*reader, StreamType::Bytes,
                                       RangeType::ByteRange, 0, 100);
            REQUIRE(stream2 != nullptr);

            dstd::String second_read;
            std::size_t bytes =
                dftu_utils_test::ok(stream2->read(buffer, sizeof(buffer)));
            if (bytes > 0) {
                second_read.append(buffer, bytes);
            }

            // Should get same data from recreated stream
            CHECK(first_read == second_read);
        }
    }
}

TEST_CASE("C++ Reader Streaming API - LINE_BYTES stream") {
    ReaderFixture fx(valgrind_scale(1000, 10));
    auto& reader = fx.reader;

    if (!fx.has_lines("LINE_BYTES")) return;

    SUBCASE("LINE_BYTES + BYTE_RANGE - Single line-aligned bytes per read") {
        auto stream = open_stream(*reader, StreamType::LineBytes,
                                  RangeType::ByteRange, 0, 500);
        REQUIRE(stream != nullptr);

        int line_count = 0;
        each_read(*stream, 1024, [&](dstd::StringView data) {
            line_count++;
            // Each read should end with newline (except possibly
            // last)
            if (!stream->done()) {
                CHECK(data[data.size() - 1] == '\n');
            }
            return true;
        });

        CHECK(line_count > 0);
    }

    SUBCASE("LINE_BYTES + LINE_RANGE - Single line per read in line range") {
        check_line_range_reads(*reader, StreamType::LineBytes, 1, 10, 20);
    }
}

TEST_CASE("C++ Reader Streaming API - MULTI_LINES_BYTES stream" *
          doctest::test_suite("vg")) {
    ReaderFixture fx(valgrind_scale(1000, 10));
    auto& reader = fx.reader;

    if (!fx.has_lines("MULTI_LINES_BYTES")) return;

    SUBCASE("MULTI_LINES_BYTES + BYTE_RANGE - Multiple lines per read") {
        const auto totals =
            first_kb_totals(*reader, StreamType::MultiLinesBytes, 256,
                            [](dstd::StringView data) { return data.size(); });

        CHECK(totals.total <= 1000);
        CHECK(totals.read_count > 0);
    }

    SUBCASE(
        "MULTI_LINES_BYTES + LINE_RANGE - Multiple lines per read in line "
        "range") {
        const std::size_t total_lines = newlines_read(
            *reader, StreamType::MultiLinesBytes, RangeType::LineRange, 1, 20);

        CHECK(total_lines > 0);
        // Note: LINE_RANGE with MULTI_LINES_BYTES may read more lines than
        // requested due to implementation details. This is acceptable behavior.
        MESSAGE("Total lines read: ", total_lines);
    }
}

TEST_CASE("C++ Reader Streaming API - LINE stream") {
    ReaderFixture fx(valgrind_scale(1000, 10));
    auto& reader = fx.reader;

    if (!fx.has_lines("LINE")) return;

    SUBCASE("LINE + BYTE_RANGE - Single parsed line per read") {
        auto stream = open_stream(*reader, StreamType::Line,
                                  RangeType::ByteRange, 0, 500);
        REQUIRE(stream != nullptr);

        int line_count = 0;
        dstd::Vector<dstd::String> lines;
        each_read(*stream, 1024, [&](dstd::StringView data) {
            line_count++;
            lines.emplace_back(data);
            return true;
        });

        CHECK(line_count > 0);
        CHECK(!lines.empty());

        // Each line should be properly parsed
        for (const auto& line : lines) {
            CHECK(!line.empty());
        }
    }

    SUBCASE("LINE + LINE_RANGE - Single parsed line per read in line range") {
        check_line_range_reads(*reader, StreamType::Line, 6, 15, INT_MAX);
    }
}

TEST_CASE("C++ Reader Streaming API - MULTI_LINES stream" *
          doctest::test_suite("vg")) {
    ReaderFixture fx(valgrind_scale(1000, 10));
    auto& reader = fx.reader;

    if (!fx.has_lines("MULTI_LINES")) return;

    SUBCASE("MULTI_LINES + BYTE_RANGE - Multiple parsed lines per read") {
        const auto totals = first_kb_totals(*reader, StreamType::MultiLines,
                                            512, stream_helpers::newline_count);

        CHECK(totals.read_count > 0);
        CHECK(totals.total > 0);
    }

    SUBCASE(
        "MULTI_LINES + LINE_RANGE - Multiple parsed lines per read in line "
        "range") {
        const std::size_t total_line_count = newlines_read(
            *reader, StreamType::MultiLines, RangeType::LineRange, 11, 30);

        CHECK(total_line_count > 0);
        CHECK(total_line_count <= 21);  // Allow slight overflow
    }
}

TEST_CASE("C++ Reader Streaming API - Edge cases") {
    ReaderFixture fx(100);
    auto& reader = fx.reader;

    SUBCASE("Empty range - start equals end") {
        auto stream = open_stream(*reader, StreamType::Bytes,
                                  RangeType::ByteRange, 100, 100);
        REQUIRE(stream != nullptr);

        char buffer[128];
        std::size_t bytes_read =
            dftu_utils_test::ok(stream->read(buffer, sizeof(buffer)));
        CHECK(bytes_read == 0);
        CHECK(stream->done());
    }

    SUBCASE("Range beyond file size") {
        std::size_t max_bytes = reader->max_bytes();
        auto stream =
            open_stream(*reader, StreamType::Bytes, RangeType::ByteRange,
                        max_bytes + 1000, max_bytes + 2000);
        REQUIRE(stream != nullptr);

        char buffer[128];
        std::size_t bytes_read =
            dftu_utils_test::ok(stream->read(buffer, sizeof(buffer)));
        CHECK(bytes_read == 0);
        CHECK(stream->done());
    }

    SUBCASE("Very small buffer") {
        auto stream = open_stream(*reader, StreamType::Bytes,
                                  RangeType::ByteRange, 0, 100);
        REQUIRE(stream != nullptr);

        char buffer[1];
        std::size_t total = 0;

        while (!stream->done()) {
            std::size_t bytes_read =
                dftu_utils_test::ok(stream->read(buffer, sizeof(buffer)));
            total += bytes_read;
            if (bytes_read == 0) {
                break;
            }
        }

        CHECK(total <= 100);
    }

    SUBCASE("Multiple stream recreations") {
        // NOTE: reset() has a known limitation. Test recreating streams
        // instead.

        char buffer[128];
        std::size_t first_bytes = 0;

        // First stream to establish baseline
        {
            auto stream = open_stream(*reader, StreamType::Bytes,
                                      RangeType::ByteRange, 0, 50);
            REQUIRE(stream != nullptr);
            first_bytes =
                dftu_utils_test::ok(stream->read(buffer, sizeof(buffer)));
            CHECK(first_bytes > 0);
        }

        // Recreate stream multiple times and verify consistency
        for (int i = 0; i < 5; i++) {
            auto stream = open_stream(*reader, StreamType::Bytes,
                                      RangeType::ByteRange, 0, 50);
            REQUIRE(stream != nullptr);
            CHECK_FALSE(stream->done());

            std::size_t bytes =
                dftu_utils_test::ok(stream->read(buffer, sizeof(buffer)));
            CHECK(bytes == first_bytes);  // Should read same amount each time
        }
    }
}

TEST_CASE("C++ Reader Streaming API - Format identification") {
    ReaderFixture fx;
    auto& reader = fx.reader;

    SUBCASE("Check format name") {
        dstd::String format = reader->format_name();
        CHECK(!format.empty());
        MESSAGE("Format: ", format);
    }

    SUBCASE("Verify metadata access") {
        CHECK(dstd::StringView(reader->archive_path()) == fx.gz_file);
        CHECK(dstd::StringView(reader->index_path()) == fx.idx_file);
        CHECK(reader->max_bytes() > 0);
    }
}

TEST_CASE("C++ Reader Streaming API - Buffer Size Tests") {
    ReaderFixture fx;
    auto& reader = fx.reader;
    std::size_t max_bytes = reader->max_bytes();

    dstd::Vector<std::size_t> buffer_sizes = {
        32 * 1024,        // 32KB
        64 * 1024,        // 64KB (default)
        256 * 1024,       // 256KB
        1 * 1024 * 1024,  // 1MB
        4 * 1024 * 1024,  // 4MB
        8 * 1024 * 1024   // 8MB
    };

    SUBCASE("BYTES stream with different buffer sizes") {
        check_buffer_sizes("BYTES", buffer_sizes, [&](std::size_t buf_size) {
            return bytes_with_buffer(*reader, max_bytes, buf_size);
        });
    }

    SUBCASE("LINE stream with different buffer sizes") {
        check_buffer_sizes("LINE", buffer_sizes, [&](std::size_t buf_size) {
            return line_reads_with_buffer(*reader, buf_size);
        });
    }

    SUBCASE("MULTI_LINES stream with different buffer sizes") {
        check_buffer_sizes(
            "MULTI_LINES", buffer_sizes, [&](std::size_t buf_size) {
                return multi_lines_with_buffer(*reader, buf_size);
            });
    }
}
