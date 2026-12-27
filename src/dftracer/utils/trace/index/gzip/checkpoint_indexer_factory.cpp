// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/format_detector.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer_factory.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/internal/utils.h>

namespace dftracer::utils::trace::index::gzip {

dstd::Result<dstd::SharedPtr<CheckpointIndexer>>
CheckpointIndexerFactory::try_create(dstd::PathView archive_path,
                                     dstd::PathView index_path,
                                     std::uint64_t checkpoint_size,
                                     bool force) {
    const auto detected = common::FormatDetector::detect(archive_path);
    if (!detected) return detected.error();
    const common::ArchiveFormat format = *detected;
    dstd::Path final_idx_path = index_path.empty()
                                    ? generate_index_path(archive_path, format)
                                    : dstd::Path(index_path);

    switch (format) {
        case common::ArchiveFormat::Gzip: {
            dstd::Path path(archive_path);
            auto checked = GzipIndexer::check_arguments(path, checkpoint_size);
            if (!checked) return checked.error();
            return dstd::SharedPtr<CheckpointIndexer>(
                dstd::make_shared<trace::index::gzip::GzipIndexer>(
                    std::move(path), std::move(final_idx_path), checkpoint_size,
                    force));
        }

        case common::ArchiveFormat::Unknown:
        default:
            DFTRACER_UTILS_LOG_DEBUG(
                "Unsupported or unrecognized archive format for file: {}",
                archive_path.str());
            return dstd::SharedPtr<CheckpointIndexer>();
    }
}

dstd::Result<common::ArchiveFormat> CheckpointIndexerFactory::detect_format(
    dstd::PathView archive_path) {
    return common::FormatDetector::detect(archive_path);
}

dstd::Path CheckpointIndexerFactory::generate_index_path(
    dstd::PathView archive_path, common::ArchiveFormat format) {
    if (format == common::ArchiveFormat::Unknown) {
        const auto detected = common::FormatDetector::detect(archive_path);
        if (detected) format = *detected;
    }

    switch (format) {
        case common::ArchiveFormat::Gzip:
            return trace::internal::determine_index_path(archive_path, "");

        case common::ArchiveFormat::Unknown:
        default:
            DFTRACER_UTILS_LOG_WARN(
                "Unknown format for {}, using root-local .dftindex",
                archive_path.str());
            return trace::internal::determine_index_path(archive_path, "");
    }
}

}  // namespace dftracer::utils::trace::index::gzip
