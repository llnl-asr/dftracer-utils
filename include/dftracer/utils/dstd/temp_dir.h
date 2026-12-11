// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_TEMP_DIR_H
#define DFTRACER_UTILS_DSTD_TEMP_DIR_H
#include <dftracer/utils/dstd/dir.h>

namespace dftracer::utils::dstd {
/// Removes the directory tree on destruction unless @ref release transfers it.
class TempDir {
   public:
    static Expected<TempDir, Error> create(
        StringView prefix, PathView parent = fs::temp_directory());
    ~TempDir();
    TempDir(TempDir&& other) noexcept;
    TempDir& operator=(TempDir&& other) noexcept;
    const Path& path() const noexcept { return path_; }
    Expected<Dir, Error> open() const { return Dir::open(path_); }
    Path release() noexcept { return std::exchange(path_, Path{}); }

   private:
    explicit TempDir(Path path) : path_(std::move(path)) {}
    Path path_;
};
}  // namespace dftracer::utils::dstd
#endif
