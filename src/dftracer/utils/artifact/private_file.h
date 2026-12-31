// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_PRIVATE_FILE_H
#define DFTRACER_UTILS_ARTIFACT_PRIVATE_FILE_H

#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/result.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// 64 random bits as an id. Ids of all processes and hosts differ.
std::uint64_t new_id();

/// A new file that no other writer knows. Its end removes it, unless
/// @ref keep was called, but not in a child process that fork made.
class PrivateFile {
   public:
    /// An error when the name is taken.
    static dstd::Result<PrivateFile> make(dstd::Path path, std::uint32_t mode);

    PrivateFile(PrivateFile&& other) noexcept;
    PrivateFile& operator=(PrivateFile&& other) noexcept;
    PrivateFile(const PrivateFile&) = delete;
    PrivateFile& operator=(const PrivateFile&) = delete;
    ~PrivateFile() { remove(); }

    dstd::File& file() { return file_; }
    const dstd::File& file() const { return file_; }
    const dstd::Path& path() const { return path_; }

    /// Closes the file and gives it the name @p to, or false when something
    /// has that name. A file system can refuse to rename a file that is open.
    dstd::Result<bool> rename_new(dstd::Path to);

    /// Leaves the file where it is.
    void keep() { path_ = dstd::Path(); }

   private:
    PrivateFile(dstd::Path path, dstd::File file)
        : path_(std::move(path)),
          file_(std::move(file)),
          maker_(dstd::internal::process_id()) {}
    void remove();

    /// Empty when there is nothing to remove.
    dstd::Path path_;
    dstd::File file_;
    std::uint64_t maker_ = 0;
};

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_PRIVATE_FILE_H
