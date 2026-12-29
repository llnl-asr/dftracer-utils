// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_READER_INTERNAL_GZIP_READER_H
#define DFTRACER_UTILS_TRACE_READER_INTERNAL_GZIP_READER_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer.h>
#include <dftracer/utils/trace/reader/internal/line_processor.h>
#include <dftracer/utils/trace/reader/internal/reader.h>
#include <dftracer/utils/trace/reader/internal/reader_stream_cache.h>

#include <cstddef>

namespace dftracer::utils::trace::reader::internal {
class GzipReader : public Reader {
   public:
    /// @p indexer must not be null.
    explicit GzipReader(
        dstd::SharedPtr<dftracer::utils::trace::index::gzip::CheckpointIndexer>
            indexer);
    ~GzipReader();

    // Disable copy constructor and copy assignment
    GzipReader(const GzipReader &) = delete;
    GzipReader &operator=(const GzipReader &) = delete;
    GzipReader(GzipReader &&other) noexcept;
    GzipReader &operator=(GzipReader &&other) noexcept;

    // Reader interface implementation
    std::size_t max_bytes() const override;
    std::size_t line_count() const override;
    bool has_damage() const override;
    dstd::PathView archive_path() const override;
    dstd::PathView index_path() const override;
    void set_buffer_size(std::size_t size) override;

    coro::CoroTask<dstd::Result<std::size_t>> read_async(
        std::size_t start_bytes, std::size_t end_bytes, char *buffer,
        std::size_t buffer_size) override;
    coro::CoroTask<dstd::Result<std::size_t>> read_line_bytes_async(
        std::size_t start_bytes, std::size_t end_bytes, char *buffer,
        std::size_t buffer_size) override;
    coro::CoroTask<dstd::Result<dstd::String>> read_lines_async(
        std::size_t start, std::size_t end) override;
    coro::CoroTask<dstd::Result<void>> read_lines_with_processor_async(
        std::size_t start, std::size_t end, LineProcessor &processor) override;
    coro::CoroTask<dstd::Result<void>> read_line_bytes_with_processor_async(
        std::size_t start_bytes, std::size_t end_bytes,
        LineProcessor &processor) override;

    dstd::Result<dstd::UniquePtr<ReaderStream>> stream(
        const StreamConfig &config) override;

    void reset() override;
    bool is_valid() const override;
    dstd::String format_name() const override;

   private:
    /// Gives @p error back. The stream that failed is lost: its position is
    /// not that of its last bytes.
    dstd::Error drop_stream(dstd::Error error);

    dstd::Result<void> use_stream(StreamType type, RangeType range,
                                  std::size_t from, std::size_t to);

    /// Feeds the stream of @p config to @p processor, which sees the range
    /// first and the end last. A line stream loses each trailing newline and
    /// stops when the processor refuses a line.
    coro::CoroTask<dstd::Result<void>> process_range(StreamConfig config,
                                                     LineProcessor &processor);

    dstd::Path gz_path_;
    dstd::Path index_path_;
    bool is_open_;
    std::size_t default_buffer_size_;
    dstd::SharedPtr<dftracer::utils::trace::index::gzip::CheckpointIndexer>
        indexer_;
    ReaderStreamCache stream_cache_;
};

}  // namespace dftracer::utils::trace::reader::internal

#endif  // DFTRACER_UTILS_TRACE_READER_INTERNAL_GZIP_READER_H
