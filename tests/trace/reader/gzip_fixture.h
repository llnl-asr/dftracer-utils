// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_READER_GZIP_FIXTURE_H
#define DFTRACER_UTILS_TESTS_TRACE_READER_GZIP_FIXTURE_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer.h>
#include <dftracer/utils/trace/reader/internal/reader.h>
#include <dftracer/utils/trace/reader/internal/reader_factory.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/reader/built_indexer.h>

#include <cstddef>

namespace reader_fixture {

inline dftracer::utils::dstd::SharedPtr<
    dftracer::utils::trace::reader::internal::Reader>
open_reader(dftracer::utils::dstd::CStringView gz_file,
            dftracer::utils::dstd::CStringView idx_file,
            std::size_t index_ckpt_size = dftracer::utils::trace::index::gzip::
                CheckpointIndexer::DEFAULT_CHECKPOINT_SIZE) {
    auto reader = dftu_utils_test::ok(
        dftracer::utils::trace::reader::internal::ReaderFactory::create(
            gz_file, idx_file, index_ckpt_size));
    REQUIRE(reader != nullptr);
    return reader;
}

namespace detail {

template <class Read>
dftracer::utils::dstd::String read_until(std::size_t from, std::size_t to,
                                         std::size_t buffer_size, Read read) {
    dftracer::utils::dstd::Vector<char> buffer(buffer_size);
    dftracer::utils::dstd::String content;
    std::size_t bytes_read = 0;
    while (from < to && (bytes_read = dftu_utils_test::ok(read(
                             from, to, buffer.data(), buffer.size()))) > 0) {
        content.append(buffer.data(), bytes_read);
        from += bytes_read;
    }
    return content;
}

}  // namespace detail

// The bytes [from, to) that Reader::read gives, `buffer_size` at a time.
inline dftracer::utils::dstd::String read_range(
    dftracer::utils::trace::reader::internal::Reader& reader, std::size_t from,
    std::size_t to, std::size_t buffer_size) {
    return detail::read_until(from, to, buffer_size, [&](auto... args) {
        return reader.read(args...);
    });
}

// Likewise with Reader::read_line_bytes.
inline dftracer::utils::dstd::String read_line_bytes_range(
    dftracer::utils::trace::reader::internal::Reader& reader, std::size_t from,
    std::size_t to, std::size_t buffer_size) {
    return detail::read_until(from, to, buffer_size, [&](auto... args) {
        return reader.read_line_bytes(args...);
    });
}

// A byte range that is empty or reversed is an error for Reader::read.
inline void check_invalid_byte_ranges(
    dftracer::utils::trace::reader::internal::Reader& reader) {
    char buffer[1024];
    dftu_utils_test::expect_error(reader.read(100, 50, buffer, sizeof(buffer)),
                                  dftracer::utils::common::ErrorCode::Reader);
    dftu_utils_test::expect_error(reader.read(50, 50, buffer, sizeof(buffer)),
                                  dftracer::utils::common::ErrorCode::Reader);
}

// A scratch environment with its gzip trace file and the path of its index.
struct GzipFixture {
    dftu_utils_test::TestEnvironment env;
    dftracer::utils::dstd::String gz_file;
    dftracer::utils::dstd::String idx_file;

    explicit GzipFixture(std::size_t lines = 100) : env(lines) {
        REQUIRE(env.is_valid());
        gz_file = env.create_test_gzip_file();
        REQUIRE(!gz_file.empty());
        idx_file = env.get_index_path(gz_file);
    }

    void build_index(double checkpoint_mb = 0.5) const {
        auto indexer = built_indexer_helpers::built_indexer(
            gz_file, idx_file, mb_to_b(checkpoint_mb));
    }

    dftracer::utils::dstd::SharedPtr<
        dftracer::utils::trace::reader::internal::Reader>
    open_reader() const {
        return reader_fixture::open_reader(gz_file, idx_file);
    }
};

}  // namespace reader_fixture

#endif
