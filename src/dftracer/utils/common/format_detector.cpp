// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/format_detector.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/scoped_fd.h>

#include <cerrno>

namespace dftracer::utils::common {

dstd::Result<ArchiveFormat> FormatDetector::detect(dstd::PathView file_path) {
    const dstd::StringView bytes = file_path.str();
    if (bytes.size() >= 3 && bytes.ends_with(".gz")) {
        return ArchiveFormat::Gzip;
    } else if (bytes.size() >= 5 && bytes.ends_with(".gzip")) {
        return ArchiveFormat::Gzip;
    }

    const dstd::internal::PathCString path(bytes);
    dstd::ScopedFile file(std::fopen(path.c_str(), "rb"));
    if (!file) {
        const auto error = dstd::internal::errno_error(errno, bytes);
        if (dstd::is_out_of_resources(error)) return error;
        DFTRACER_UTILS_LOG_ERROR("Failed to open file for format detection: {}",
                                 bytes);
        return ArchiveFormat::Unknown;
    }

    return detect_from_content(file.get());
}

ArchiveFormat FormatDetector::detect_from_content(FILE* file) {
    return has_gzip_magic(file) ? ArchiveFormat::Gzip : ArchiveFormat::Unknown;
}

bool FormatDetector::is_gzip(FILE* file) {
    return detect_from_content(file) == ArchiveFormat::Gzip;
}

bool FormatDetector::has_gzip_magic(FILE* file) {
    if (fseeko(file, 0, SEEK_SET) != 0) {
        return false;
    }

    unsigned char magic[2];
    if (fread(magic, 1, 2, file) != 2) {
        return false;
    }

    return magic[0] == constants::indexer::GZIP_MAGIC_BYTE_0 &&
           magic[1] == constants::indexer::GZIP_MAGIC_BYTE_1;
}

}  // namespace dftracer::utils::common
