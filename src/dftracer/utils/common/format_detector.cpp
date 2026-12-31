// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/format_detector.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/os_error.h>

#include <cstdint>

namespace dftracer::utils::common {

dstd::Result<ArchiveFormat> FormatDetector::detect(dstd::PathView file_path) {
    const dstd::StringView path = file_path.str();
    if (path.ends_with(".gz") || path.ends_with(".gzip"))
        return ArchiveFormat::Gzip;

    const auto file = dstd::File::open(file_path, {});
    if (!file) {
        if (dstd::is_out_of_resources(file.error())) return file.error();
        DFTRACER_UTILS_LOG_ERROR("Failed to open file for format detection: {}",
                                 path);
        return ArchiveFormat::Unknown;
    }
    std::uint8_t magic[2];
    const bool is_gzip = file->read_exact_at(0, magic) &&
                         magic[0] == constants::indexer::GZIP_MAGIC_BYTE_0 &&
                         magic[1] == constants::indexer::GZIP_MAGIC_BYTE_1;
    return is_gzip ? ArchiveFormat::Gzip : ArchiveFormat::Unknown;
}

}  // namespace dftracer::utils::common
