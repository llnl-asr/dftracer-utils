// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_FILE_COMPRESSOR_UTILITY_H
#define DFTRACER_UTILS_FILEIO_FILE_COMPRESSOR_UTILITY_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/fileio/binary_file_reader_utility.h>
#include <dftracer/utils/fileio/file_utility_error.h>
#include <dftracer/utils/fileio/gzip_line_writer.h>

#include <cstdint>

namespace dftracer::utils::fileio {

/**
 * @brief Input for file compression workflow.
 */
struct FileCompressionUtilityInput {
    dstd::Path input_path;   ///< Input file path
    dstd::Path output_path;  ///< Output .gz file path (empty = auto-generate)
    int compression_level;   ///< libdeflate level (0-12)
    /// Uncompressed bytes per gzip member; the output is multi-member so it can
    /// be inflated/indexed in parallel.
    std::size_t member_size;

    /**
     * @brief Create input with auto-generated output path.
     */
    static FileCompressionUtilityInput from_file(
        dstd::Path input_path, int compression_level = 6,
        std::size_t member_size =
            common::constants::indexer::DEFAULT_CHECKPOINT_SIZE) {
        dstd::Path output(dstd::fmt<"{}.gz">(input_path.str()));
        return FileCompressionUtilityInput{std::move(input_path),
                                           std::move(output), compression_level,
                                           member_size};
    }

    /**
     * @brief Set output path.
     */
    FileCompressionUtilityInput& with_output(dstd::Path path) {
        output_path = std::move(path);
        return *this;
    }

    /**
     * @brief Set compression level.
     */
    FileCompressionUtilityInput& with_compression_level(int level) {
        compression_level = level;
        return *this;
    }

    /**
     * @brief Set the uncompressed bytes per gzip member.
     */
    FileCompressionUtilityInput& with_member_size(std::size_t size) {
        member_size = size;
        return *this;
    }
};

/**
 * @brief Success payload from file compression workflow.
 *
 * Failures are reported via dstd::Result<FileCompressionUtilityOutput>, so this
 * struct carries only the successful-result data.
 */
struct FileCompressionUtilityOutput {
    dstd::Path input_path;        ///< Original input file path
    dstd::Path output_path;       ///< Compressed output file path
    std::size_t original_size;    ///< Original file size (bytes)
    std::size_t compressed_size;  ///< Compressed file size (bytes)

    /**
     * @brief Get compression ratio (compressed / original).
     */
    double compression_ratio() const {
        if (original_size == 0) return 0.0;
        return static_cast<double>(compressed_size) /
               static_cast<double>(original_size);
    }
};

/**
 * @brief Workflow for compressing files using streaming gzip compression.
 *
 * This workflow:
 * 1. Reads input file in chunks using StreamingFileReader
 * 2. Compresses each chunk using StreamingCompressor
 * 3. Writes compressed data to .gz file using StreamingFileWriter
 *
 * Usage:
 * @code
 * // Single file compression
 * auto compressor = dstd::make_shared<FileCompressor>();
 * auto input = FileCompressionInput::from_file("large_file.txt")
 *                  .with_compression_level(9);
 * auto result = compressor->process(input);
 *
 * // Parallel batch compression
 * auto batch_compressor = dstd::make_shared<
 *     BatchProcessor<FileCompressionUtilityInput,
 * FileCompressionUtilityOutput>>( [compressor](const
 * FileCompressionUtilityInput& input, coro::Scope& ctx) { return
 * compressor->process(input);
 *         }
 * );
 *
 * dstd::Vector<FileCompressionInput> files = { ... };
 * auto results = batch_compressor->process(files);
 * @endcode
 */
class FileCompressorUtility {
   public:
    /**
     * @brief Compress a file using streaming gzip compression.
     *
     * @param input Compression configuration
     * @return Compression payload, or an error on failure.
     */
    coro::CoroTask<dstd::Result<FileCompressionUtilityOutput>> operator()(
        const FileCompressionUtilityInput& input) const {
        if (auto missing =
                detail::missing_input_error<"Compression failed: {}">(
                    input.input_path, input.output_path))
            co_return dstd::Unexpected(std::move(*missing));

        const auto original = dstd::fs::file_size(input.input_path);
        if (!original) co_return failed(input, original.error());

        auto written = co_await write_gzip(input);
        if (!written) co_return failed(input, written.error());

        const auto compressed = dstd::fs::file_size(input.output_path);
        if (!compressed) co_return failed(input, compressed.error());

        FileCompressionUtilityOutput payload;
        payload.input_path = input.input_path;
        payload.output_path = input.output_path;
        payload.original_size = static_cast<std::size_t>(*original);
        payload.compressed_size = static_cast<std::size_t>(*compressed);
        co_return payload;
    }

   private:
    static dstd::Unexpected<dstd::Error> failed(
        const FileCompressionUtilityInput& input, const dstd::Error& cause) {
        return detail::fail_and_remove<"Compression failed: {}">(
            input.output_path, cause);
    }

    static coro::CoroTask<dstd::Result<void>> write_gzip(
        const FileCompressionUtilityInput& input) {
        const int level =
            input.compression_level < 0 ? 6 : input.compression_level;
        const std::size_t member_size =
            input.member_size > 0
                ? input.member_size
                : common::constants::indexer::DEFAULT_CHECKPOINT_SIZE;

        GzipWriterOptions opts;
        opts.member_size = member_size;
        opts.level = level;
        auto opened =
            co_await GzipLineWriter::open(input.output_path, std::move(opts));
        if (!opened) co_return opened.error();
        auto writer = std::move(*opened);

        dstd::String carry;
        auto gen = fileio::read_binary_file(input.input_path, member_size);
        for (;;) {
            auto chunk = co_await gen.next();
            if (!chunk) break;
            if (!*chunk) {
                auto aborting = writer.abort(chunk->error());
                co_return co_await std::move(aborting);
            }
            dstd::StringView block((*chunk)->as<char>(), (*chunk)->size());
            const auto nl = block.rfind('\n');
            if (nl == dstd::StringView::npos) {
                carry.append(block);
                continue;
            }
            carry.append(block.substr(0, nl + 1));
            auto appended = co_await writer.append(carry);
            if (!appended) co_return appended.error();
            carry.assign(block.substr(nl + 1));
        }
        auto closed = co_await writer.close(carry);
        if (!closed) co_return closed.error();
        co_return dstd::Result<void>{};
    }
};

}  // namespace dftracer::utils::fileio

#endif  // DFTRACER_UTILS_FILEIO_FILE_COMPRESSOR_UTILITY_H
