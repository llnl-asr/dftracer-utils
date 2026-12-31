// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_STAT_POSIX_H
#define DFTRACER_UTILS_DSTD_STAT_POSIX_H

#include <dftracer/utils/dstd/fs.h>
#include <sys/stat.h>

namespace dftracer::utils::dstd::internal {

fs::FileStat make_file_stat(const struct stat& info) noexcept;

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_STAT_POSIX_H
