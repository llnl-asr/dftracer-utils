// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <doctest/doctest.h>
#include <trace/reader/byte_stream_cases.h>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::reader::internal;
using namespace dftu_utils_test;

namespace {

const byte_stream_test::Flavor FX{StreamType::LineBytes, "variable_lines", 42};

}  // namespace

TEST_CASE("LINE_BYTES Stream - Sequential Read Tests") {
    SUBCASE("Complete file read - single chunk") {
        byte_stream_test::complete_file_read(FX);
    }

    SUBCASE("Boundary alignment - 4MB chunks") {
        byte_stream_test::halves_do_not_overlap(FX);
    }

    SUBCASE("Adjacent chunks concatenation equals full read") {
        byte_stream_test::halves_equal_full_read(FX);
    }

    SUBCASE("Multiple small chunks - no gaps or overlaps") {
        byte_stream_test::small_chunks_have_no_gaps(FX);
    }
}

TEST_CASE("LINE_BYTES Stream - Parallel/Threaded Read Tests" *
          doctest::test_suite("vg")) {
    SUBCASE("Parallel read with 4 threads") {
        byte_stream_test::parallel_chunks(FX);
    }

    SUBCASE("Parallel read with 16 threads - stress test") {
        byte_stream_test::parallel_stress(FX);
    }

    SUBCASE("Concurrent reads of same range - thread safety") {
        byte_stream_test::IndexedFile file(FX, valgrind_scale(5000, 50), 50,
                                           500, 1.0);

        const int thread_count = valgrind_threads(8);
        const dstd::Vector<byte_stream_test::ByteRange> ranges(
            thread_count, byte_stream_test::ByteRange{0, file.max_bytes()});
        byte_stream_test::ParallelRead run =
            byte_stream_test::read_parallel(file, FX.type, ranges, 512 * 1024);

        CHECK(run.errors == 0);

        for (const auto& result : run.outputs) {
            CHECK(!result.empty());
        }

        dstd::Vector<dstd::Vector<dstd::String>> sorted_results;
        for (const auto& result : run.outputs) {
            sorted_results.push_back(byte_stream_test::sorted_lines_of(result));
        }

        for (std::size_t i = 1; i < sorted_results.size(); ++i) {
            CHECK(sorted_results[0].size() == sorted_results[i].size());
            if (sorted_results[0].size() == sorted_results[i].size()) {
                CHECK(sorted_results[0] == sorted_results[i]);
            }
        }
    }
}

TEST_CASE("LINE_BYTES Stream - Edge Cases") {
    SUBCASE("Very small file") {
        byte_stream_test::IndexedFile file(FX, 10, 50, 500, 0.1);
        auto reader = file.open_reader();

        dstd::String result = byte_stream_test::read_stream(
            *reader,
            byte_stream_test::byte_range(FX.type, 0, reader->max_bytes()),
            1024);

        CHECK(!result.empty());

        std::size_t line_count = stream_helpers::newline_count(result);
        CHECK(line_count > 0);
        CHECK(line_count <= 10);
    }

    SUBCASE("Chunk boundary at exact line boundary") {
        byte_stream_test::IndexedFile file(100);

        dstd::Path txt_file = file.env().dir() / "uniform.txt";
        dstd::Path gz_file = file.env().dir() / "uniform.gz";

        dftu_utils_test::FileOut f(txt_file);
        for (int i = 1; i <= 100; ++i) {
            f << "{\"id\":" << i << ",\"fixed\":\"XXXXXXXXXXXXXXXXXXXX\"}\n";
        }
        f.close();

        compress_file_to_gzip(txt_file.str(), gz_file);
        dstd::fs::remove(txt_file).discard();

        file.set_gz_file(gz_file);
        file.build_index(0.5);
        auto reader = file.open_reader();

        std::size_t max_bytes = reader->max_bytes();
        std::size_t mid = max_bytes / 2;

        auto stream1 = stream_helpers::open_stream(
            *reader, FX.type, RangeType::ByteRange, 0, mid);
        auto stream2 = stream_helpers::open_stream(
            *reader, FX.type, RangeType::ByteRange, mid, max_bytes);

        dstd::String chunk1 = stream_helpers::read_to_end(*stream1, 1024);
        dstd::String chunk2 = stream_helpers::read_to_end(*stream2, 1024);

        CHECK(!chunk1.empty());
        CHECK(!chunk2.empty());

        CHECK(chunk1.back() == '\n');
        CHECK(chunk2.back() == '\n');
    }

    SUBCASE("Empty range returns no data") {
        byte_stream_test::IndexedFile file(FX, 100, 50, 500, 0.5);
        auto reader = file.open_reader();

        auto stream = stream_helpers::open_stream(
            *reader, FX.type, RangeType::ByteRange, 100, 100);
        REQUIRE(stream != nullptr);

        dstd::Vector<char> buffer(1024);
        dstd::String result;

        while (!stream->done()) {
            std::size_t bytes_read =
                dftu_utils_test::ok(stream->read(buffer.data(), buffer.size()));
            if (bytes_read > 0) {
                result.append(buffer.data(), bytes_read);
            }
            if (bytes_read == 0) {
                break;
            }
        }

        CHECK(result.size() == 0);
    }
}

TEST_CASE("LINE_BYTES Stream - Arbitrary Boundary Tests" *
          doctest::test_suite("vg")) {
    SUBCASE("Specific boundary: 4MB (4194304 bytes)") {
        byte_stream_test::boundary_4mb(FX, false);
    }

    SUBCASE("Prime number boundary") { byte_stream_test::prime_boundary(FX); }

    SUBCASE("Off-by-one boundary variations") {
        byte_stream_test::IndexedFile file(FX, valgrind_scale(5000, 50), 50,
                                           500, 1.0);
        auto reader = file.open_reader();

        std::size_t max_bytes = reader->max_bytes();
        std::size_t mid = max_bytes / 2;

        for (int offset = -1; offset <= 1; ++offset) {
            std::size_t boundary = mid + offset;
            if (boundary == 0 || boundary >= max_bytes) continue;

            auto s1 = stream_helpers::open_stream(
                *reader, FX.type, RangeType::ByteRange, 0, boundary);
            auto s2 = stream_helpers::open_stream(
                *reader, FX.type, RangeType::ByteRange, boundary, max_bytes);
            dstd::String c1 = stream_helpers::read_to_end(*s1, 256 * 1024);
            dstd::String c2 = stream_helpers::read_to_end(*s2, 256 * 1024);

            dstd::Vector<dstd::String> all_lines =
                byte_stream_test::lines_of(c1 + c2);

            INFO("Offset: ", offset, ", Boundary: ", boundary);
            CHECK(byte_stream_test::unique_line_count(all_lines) ==
                  all_lines.size());
        }
    }
}

TEST_CASE("LINE_BYTES Stream - Multiple Worker Counts") {
    SUBCASE("Variable worker counts (2, 4, 8, 16)") {
        byte_stream_test::variable_worker_counts(FX);
    }
}

TEST_CASE("LINE_BYTES Stream - Event Ordering Verification") {
    SUBCASE("Ordering differences are acceptable but data is complete") {
        byte_stream_test::IndexedFile file(FX, valgrind_scale(8000, 80), 100,
                                           300, 2.0);
        auto reader = file.open_reader();

        std::size_t max_bytes = reader->max_bytes();

        dstd::Vector<dstd::String> chunks;
        for (const auto& range : byte_stream_test::chunk_ranges(max_bytes, 8)) {
            chunks.push_back(byte_stream_test::read_stream(
                *reader,
                byte_stream_test::byte_range(FX.type, range.from, range.to),
                256 * 1024));
        }

        dstd::String sequential = byte_stream_test::read_stream(
            *reader, byte_stream_test::byte_range(FX.type, 0, max_bytes),
            256 * 1024);

        dstd::Vector<dstd::String> chunked_lines =
            byte_stream_test::lines_of_all(chunks);
        std::sort(chunked_lines.begin(), chunked_lines.end());
        dstd::Vector<dstd::String> sequential_lines =
            byte_stream_test::sorted_lines_of(sequential);

        CHECK(chunked_lines.size() == sequential_lines.size());
        CHECK(chunked_lines == sequential_lines);

        dstd::String concatenated;
        for (const auto& chunk : chunks) {
            concatenated += chunk;
        }

        INFO("Concatenated size: ", concatenated.size());
        INFO("Sequential size: ", sequential.size());
        INFO(
            "Byte sizes may differ due to line ordering, but sorted lines "
            "match");
    }
}

TEST_CASE("LINE_BYTES Stream - Buffer Size Tests") {
    SUBCASE("Test with different buffer sizes") {
        byte_stream_test::buffer_sizes_match_reference(FX);
    }

    SUBCASE("Test chunked reads with different buffer sizes") {
        byte_stream_test::chunked_reads_with_buffer_sizes(FX);
    }
}
