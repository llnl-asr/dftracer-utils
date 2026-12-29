// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_READER_ASYNC_INDEXED_FILE_LINE_GENERATOR_H
#define DFTRACER_UTILS_TRACE_READER_ASYNC_INDEXED_FILE_LINE_GENERATOR_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/fileio/lines/line_types.h>
#include <dftracer/utils/trace/reader/indexed_file_line_iterator.h>
#include <dftracer/utils/trace/reader/internal/reader.h>
#include <dftracer/utils/trace/reader/internal/stream.h>
#include <dftracer/utils/trace/reader/internal/stream_type.h>

namespace dftracer::utils::trace::reader {

/**
 * @brief Async generator that yields lines from indexed archive files.
 *
 * Uses co_await on ReaderStream::read_async() for non-blocking I/O,
 * and co_yield to produce Line objects lazily. A line is a view that is valid
 * until the next one, however long it is.
 *
 * Usage:
 * @code
 * auto config = IndexedFileLineIteratorConfig()
 *     .with_file("file.gz", "file.gz.idx")
 *     .with_line_range(1, 100);
 *
 * auto gen = async_indexed_file_lines(config);
 * for (;;) {
 *     auto line = co_await gen.next();
 *     if (!line) break;
 *     if (!*line) return handle(line->error());
 *     process(**line);
 * }
 * @endcode
 *
 * A configuration that holds an error, a null reader or a failed read is
 * yielded as an error item, after which the generator ends.
 */
inline coro::AsyncGenerator<dstd::Result<fileio::lines::Line>>
async_indexed_file_lines(IndexedFileLineIteratorConfig config) {
    if (config.error()) {
        co_yield dstd::Result<fileio::lines::Line>(*config.error());
        co_return;
    }
    if (!config.reader()) {
        co_yield dstd::Result<fileio::lines::Line>(common::make_error(
            common::ErrorCode::InvalidArgument, "Reader cannot be null"));
        co_return;
    }

    // Build stream config
    reader::internal::StreamConfig stream_config;
    if (config.range_type() == reader::internal::RangeType::LineRange) {
        stream_config.stream_type(reader::internal::StreamType::Line)
            .range_type(reader::internal::RangeType::LineRange)
            .from(config.start())
            .to(config.end());
    } else {
        stream_config.stream_type(reader::internal::StreamType::LineBytes)
            .range_type(reader::internal::RangeType::ByteRange)
            .from(config.start())
            .to(config.end());
    }

    stream_config.buffer_size(config.buffer_size());

    auto opened = config.reader()->stream(stream_config);
    if (!opened.has_value()) {
        co_yield dstd::Result<fileio::lines::Line>(opened.error());
        co_return;
    }
    auto stream = std::move(*opened);

    std::size_t current_position = config.start();
    const bool is_line_range =
        config.range_type() == reader::internal::RangeType::LineRange;

    while (!stream->done() && (!is_line_range || config.end() == 0 ||
                               current_position <= config.end())) {
        auto read = co_await stream->read_async();
        if (!read.has_value()) {
            co_yield dstd::Result<fileio::lines::Line>(read.error());
            co_return;
        }
        dstd::StringView text(read->data(), read->size());
        if (text.empty()) break;
        const bool is_open = text.back() != '\n';
        if (!is_open) text.remove_suffix(1);
        co_yield fileio::lines::Line(text, current_position, is_open);
        current_position++;
    }
}

}  // namespace dftracer::utils::trace::reader

#endif
