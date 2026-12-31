// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_FILESYSTEM_INFO_INTERNAL_H
#define DFTRACER_UTILS_COMMON_FILESYSTEM_INFO_INTERNAL_H

#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::common::detail {

/// The kind of a file system that the OS names @p name, such as "ext4".
FilesystemKind kind_of_name(dstd::StringView name) noexcept;

/// The kind of the file system that holds the existing file or folder @p path.
FilesystemKind kind_of_existing(const dstd::Path& path) noexcept;

}  // namespace dftracer::utils::common::detail

#endif  // DFTRACER_UTILS_COMMON_FILESYSTEM_INFO_INTERNAL_H
