// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_READER_STREAM_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_READER_STREAM_HELPERS_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/reader/internal/reader.h>
#include <dftracer/utils/trace/reader/internal/stream.h>
#include <dftracer/utils/trace/reader/internal/stream_config.h>
#include <dftracer/utils/trace/reader/internal/stream_type.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <algorithm>
#include <cstddef>

namespace stream_helpers {

inline dftracer::utils::dstd::UniquePtr<
    dftracer::utils::trace::reader::internal::ReaderStream>
open_stream(dftracer::utils::trace::reader::internal::Reader& reader,
            dftracer::utils::trace::reader::internal::StreamType type,
            dftracer::utils::trace::reader::internal::RangeType range,
            std::size_t from, std::size_t to) {
    return dftu_utils_test::ok(
        reader.stream(dftracer::utils::trace::reader::internal::StreamConfig()
                          .stream_type(type)
                          .range_type(range)
                          .from(from)
                          .to(to)));
}

inline dftracer::utils::dstd::String read_to_end(
    dftracer::utils::trace::reader::internal::ReaderStream& stream,
    std::size_t chunk) {
    dftracer::utils::dstd::Vector<char> buffer(chunk);
    dftracer::utils::dstd::String result;
    while (!stream.done()) {
        std::size_t bytes_read =
            dftu_utils_test::ok(stream.read(buffer.data(), buffer.size()));
        if (bytes_read > 0) {
            result.append(buffer.data(), bytes_read);
        }
    }
    return result;
}

inline std::size_t newline_count(dftracer::utils::dstd::StringView text) {
    return static_cast<std::size_t>(std::count(text.begin(), text.end(), '\n'));
}

}  // namespace stream_helpers

#endif
