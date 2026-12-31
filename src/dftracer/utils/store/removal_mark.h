// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_STORE_REMOVAL_MARK_H
#define DFTRACER_UTILS_STORE_REMOVAL_MARK_H

#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/open_dirs.h>
#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::store::detail {

/// The file that says that its root is being removed. A removal that cannot
/// rename a root out of its path makes this file first and deletes it last, so
/// each root with it is gone for every reader and writer. Only a file with the
/// text of a mark is one, so a file of someone else marks nothing.
inline constexpr dstd::StringView REMOVAL_MARK = "store.removing";

/// True when a removal deletes a root at its path. No root has a mark
/// otherwise.
inline bool removes_in_place() noexcept {
    return !dstd::internal::can_move_open_dirs();
}

/// Whether the open root `root` is being removed. An error when the file system
/// does not tell.
dstd::Expected<bool, dstd::Error> has_removal_mark(const dstd::File& root);
dstd::Expected<bool, dstd::Error> has_removal_mark(const dstd::Dir& root);

/// Marks the open root `root`. A mark that is there already stays. After an
/// error the root has no mark.
dstd::Expected<void, dstd::Error> make_removal_mark(const dstd::Dir& root);

/// Tells whether a removal took files out of a root while a view of it was
/// read. The root must outlive it.
class RemovalWatch {
   public:
    explicit RemovalWatch(const dstd::Dir& root);

    /// True when the root was marked at the start, or is marked or emptied now.
    /// An error when the file system does not tell.
    dstd::Expected<bool, dstd::Error> is_removed() const;

   private:
    const dstd::Dir& root_;
    dstd::Expected<bool, dstd::Error> marked_ = false;
    bool locked_ = false;
    bool named_ = false;
};

}  // namespace dftracer::utils::store::detail

#endif  // DFTRACER_UTILS_STORE_REMOVAL_MARK_H
