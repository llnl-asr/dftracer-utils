// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_STREAMING_FILE_WRITER_UTILITY_H
#define DFTRACER_UTILS_FILEIO_STREAMING_FILE_WRITER_UTILITY_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/fileio/types/streaming.h>

#include <cstddef>
#include <utility>

namespace dftracer::utils::fileio {

/**
 * @brief Streaming file writer that accepts @ref
 * dftracer::utils::dstd::ByteView "ByteView" chunks.
 *
 * Usage:
 * @code
 * auto writer = StreamingFileWriterUtility::open("/output.gz");
 * if (!writer) return writer.error();
 * co_await writer->process(ByteView(data, len));
 * return writer->close();
 * @endcode
 */
class StreamingFileWriterUtility {
   public:
    /**
     * @brief Open file for streaming write.
     *
     * @param path Output file path
     * @param append Append to existing file (default: false)
     * @param create_dirs Create parent directories (default: true)
     * @return The writer, a NotFound error when the parent directory is
     * missing and `create_dirs` is false, or an Io error when the file cannot
     * be opened.
     */
    static dstd::Result<StreamingFileWriterUtility> open(
        dstd::PathView path, bool append = false, bool create_dirs = true) {
        StreamingFileWriterUtility writer(path);
        const dstd::PathView parent = writer.path_.view().parent();
        if (!parent.empty()) {
            const auto found = dstd::fs::exists(parent);
            if (!found.has_value()) return found.error();
            if (!*found) {
                if (!create_dirs) {
                    return common::make_error<
                        "Parent directory does not exist: {}">(
                        common::ErrorCode::NotFound, parent.str());
                }
                const auto made = dstd::fs::create_directories(parent);
                if (!made.has_value()) return made.error();
            }
        }

        auto file = dstd::File::open(
            writer.path_, {.access = dstd::Access::Append,
                           .creation = append ? dstd::Creation::IfNeeded
                                              : dstd::Creation::AlwaysNew,
                           .mode = 0666});
        if (!file) return file.error();
        writer.file_ = std::move(*file);
        return writer;
    }

    ~StreamingFileWriterUtility() = default;

    /// Non-copyable
    StreamingFileWriterUtility(const StreamingFileWriterUtility&) = delete;
    StreamingFileWriterUtility& operator=(const StreamingFileWriterUtility&) =
        delete;

    StreamingFileWriterUtility(StreamingFileWriterUtility&&) noexcept = default;

    StreamingFileWriterUtility& operator=(StreamingFileWriterUtility&&) =
        delete;

    /**
     * @brief Write a single chunk immediately.
     *
     * @param chunk Data chunk to write
     * @return @ref StreamWriteResult with current write status, or an Io error
     * when the file is closed or the write fails.
     */
    coro::CoroTask<dstd::Result<StreamWriteResult>> process(
        dstd::ByteView chunk) {
        if (is_closed()) {
            co_return common::make_error(common::ErrorCode::Io,
                                         "Cannot write to closed file");
        }

        if (chunk.empty()) {
            co_return StreamWriteResult::success_result(path_, total_bytes_,
                                                        total_chunks_);
        }

        dstd::ByteView left = chunk;
        while (!left.empty()) {
            const auto wrote = file_.append(left);
            if (!wrote)
                co_return file_error(wrote.error(), "Error writing to file");
            if (*wrote == 0)
                co_return file_error(
                    dstd::Error(dstd::Condition::Io, "wrote 0 bytes"),
                    "Error writing to file");
            left = left.subspan(*wrote);
        }

        total_bytes_ += chunk.size();
        total_chunks_++;

        co_return StreamWriteResult::success_result(path_, total_bytes_,
                                                    total_chunks_);
    }

    /**
     * @brief Close the file, reporting a write that failed late.
     */
    dstd::Result<void> close() {
        if (is_closed()) return {};
        const auto closed = file_.close();
        if (!closed) return file_error(closed.error(), "Cannot finish file");
        return {};
    }

    std::size_t total_bytes() const { return total_bytes_; }
    std::size_t total_chunks() const { return total_chunks_; }
    const dstd::Path& path() const { return path_; }
    bool is_closed() const { return !file_.is_open(); }

   private:
    explicit StreamingFileWriterUtility(dstd::PathView path)
        : path_(path.str()) {}

    dstd::Error file_error(const dstd::Error& cause,
                           dstd::StringView what) const {
        return dstd::reword_error<"{}: {}: {}">(cause, cause.condition(), what,
                                                path_.str(), cause.message());
    }

    dstd::File file_;
    dstd::Path path_;
    std::size_t total_bytes_ = 0;
    std::size_t total_chunks_ = 0;
};

}  // namespace dftracer::utils::fileio

#endif  // DFTRACER_UTILS_FILEIO_STREAMING_FILE_WRITER_UTILITY_H
