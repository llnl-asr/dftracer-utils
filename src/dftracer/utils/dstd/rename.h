// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_RENAME_H
#define DFTRACER_UTILS_DSTD_RENAME_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file_probe.h>

namespace dftracer::utils::dstd::internal {

/// renameat that fails with EEXIST when the target exists. 0, or -1 with
/// errno: EINVAL, ENOSYS or ENOTSUP when the system or the file system cannot
/// do it.
int rename_exclusive(int from_dir, CStringView from, int to_dir,
                     CStringView to) noexcept;

/// renameat: 0, or -1 with errno. Every rename goes through it, because in
/// WebAssembly a plain one can block a lookup in another thread for good.
int rename_at(int from_dir, CStringView from, int to_dir,
              CStringView to) noexcept;

/// Swaps two entries in one step, with the errors of @ref rename_exclusive.
int rename_swap(CStringView a, CStringView b) noexcept;

/// `rename` with these names, or the fault that a test planned for a rename.
inline int probed_rename(decltype(rename_at)& rename, int from_dir,
                         CStringView from, int to_dir, CStringView to) {
    return static_cast<int>(detail::probed(
        detail::FileCall::Rename, 0,
        [&](std::size_t) { return rename(from_dir, from, to_dir, to); }));
}

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_RENAME_H
