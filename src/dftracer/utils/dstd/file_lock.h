// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_FILE_LOCK_H
#define DFTRACER_UTILS_DSTD_FILE_LOCK_H

namespace dftracer::utils::dstd::internal {

/// flock. In WebAssembly, where flock does nothing, the lock holds between the
/// open files of the process.
int lock_file(int fd, int operation) noexcept;

/// close, which gives back a lock of @ref lock_file.
int close_file(int fd) noexcept;

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_FILE_LOCK_H
