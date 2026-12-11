// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_TEMP_FILE_H
#define DFTRACER_UTILS_DSTD_TEMP_FILE_H
#include <dftracer/utils/dstd/file.h>

namespace dftracer::utils::dstd {
/// An unnamed file that closes when its owner goes out of scope.
class TempFile {
   public:
    static Expected<TempFile, Error> create(
        PathView dir = fs::temp_directory());
    File& file() noexcept { return file_; }
    const File& file() const noexcept { return file_; }

   private:
    explicit TempFile(File file) : file_(std::move(file)) {}
    File file_;
};
}  // namespace dftracer::utils::dstd
#endif
