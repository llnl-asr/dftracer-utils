// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <doctest/doctest.h>
#include <trace/reader/byte_stream_cases.h>

namespace {

const byte_stream_test::Flavor FX{
    dftracer::utils::trace::reader::internal::StreamType::MultiLinesBytes,
    "variable_lines_multi", 12345};

}  // namespace

TEST_CASE("MULTI_LINES_BYTES Stream - Sequential Read Tests") {
    SUBCASE("Complete file read - single chunk") {
        byte_stream_test::complete_file_read(FX);
    }

    SUBCASE("Adjacent chunks no overlap") {
        byte_stream_test::halves_do_not_overlap(FX);
    }

    SUBCASE("Adjacent chunks concatenation equals full read") {
        byte_stream_test::halves_equal_full_read(FX);
    }

    SUBCASE("Multiple small chunks - no gaps or overlaps") {
        byte_stream_test::small_chunks_have_no_gaps(FX);
    }
}

TEST_CASE("MULTI_LINES_BYTES Stream - Parallel/Threaded Tests" *
          doctest::test_suite("vg")) {
    SUBCASE("Parallel read with 4 threads") {
        byte_stream_test::parallel_chunks(FX);
    }

    SUBCASE("Parallel read with 16 threads - stress test") {
        byte_stream_test::parallel_stress(FX);
    }
}

TEST_CASE("MULTI_LINES_BYTES Stream - Specific Boundary Tests" *
          doctest::test_suite("vg")) {
    SUBCASE("4MB boundary (4194304 bytes) - the original issue") {
        byte_stream_test::boundary_4mb(FX, true);
    }

    SUBCASE("Prime number boundary") { byte_stream_test::prime_boundary(FX); }
}

TEST_CASE("MULTI_LINES_BYTES Stream - Variable Worker Counts") {
    SUBCASE("Test with 2, 4, 8, 16 workers") {
        byte_stream_test::variable_worker_counts(FX);
    }
}

TEST_CASE("MULTI_LINES_BYTES Stream - Buffer Size Tests") {
    SUBCASE("Test with different buffer sizes") {
        byte_stream_test::buffer_sizes_match_reference(FX);
    }

    SUBCASE("Test chunked reads with different buffer sizes") {
        byte_stream_test::chunked_reads_with_buffer_sizes(FX);
    }
}
