// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/format_detector.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/reader/error.h>
#include <dftracer/utils/trace/reader/internal/gzip_reader.h>
#include <dftracer/utils/trace/reader/internal/reader_factory.h>

namespace dftracer::utils::trace::reader::internal {

dstd::Result<dstd::SharedPtr<Reader>> ReaderFactory::create(
    dstd::PathView archive_path, dstd::PathView index_path,
    std::size_t index_ckpt_size) {
    const auto detected = common::FormatDetector::detect(archive_path);
    if (!detected) return detected.error();
    const common::ArchiveFormat format = *detected;

    DFTRACER_UTILS_LOG_DEBUG(
        "ReaderFactory::create_reader - detected format: {} for file: {}",
        static_cast<int>(format), archive_path.str());

    switch (format) {
        case common::ArchiveFormat::Gzip: {
            dstd::SharedPtr<
                dftracer::utils::trace::index::gzip::CheckpointIndexer>
                indexer;
            auto created = dftracer::utils::trace::index::gzip::
                CheckpointIndexerFactory::try_create(archive_path, index_path,
                                                     index_ckpt_size, false);
            if (!created) {
                return reader_error<ReaderErrorType::InitializationError,
                                    "Failed to initialize reader with "
                                    "indexer: {}">(created.error().message());
            }
            indexer = std::move(*created);
            if (!indexer) {
                return reader_error(ReaderErrorType::InitializationError,
                                    "Failed to initialize reader with "
                                    "indexer: no indexer for the file");
            }
            return create(std::move(indexer));
        }

        default:
            return reader_error<ReaderErrorType::InvalidArgument,
                                "Unsupported archive format for file: {}">(
                archive_path.str());
    }
}

dstd::Result<dstd::SharedPtr<Reader>> ReaderFactory::create(
    dstd::SharedPtr<dftracer::utils::trace::index::gzip::CheckpointIndexer>
        indexer) {
    if (!indexer) {
        return reader_error(ReaderErrorType::InvalidArgument,
                            "Indexer cannot be null");
    }

    if (const auto loaded = indexer->load(); !loaded) {
        return reader_error<ReaderErrorType::InitializationError,
                            "Failed to initialize reader with indexer: {}">(
            loaded.error().message());
    }
    // A reader over it would give no bytes, as for an empty file.
    if (!indexer->is_indexed()) {
        return reader_error<ReaderErrorType::InitializationError,
                            "Failed to initialize reader with indexer: the "
                            "index {} does not hold {}">(
            indexer->index_path(), indexer->archive_path());
    }
    return dstd::SharedPtr<Reader>(
        dstd::make_shared<GzipReader>(std::move(indexer)));
}

}  // namespace dftracer::utils::trace::reader::internal
