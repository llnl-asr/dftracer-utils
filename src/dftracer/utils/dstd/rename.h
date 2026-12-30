// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_RENAME_H
#define DFTRACER_UTILS_DSTD_RENAME_H

#include <dftracer/utils/dstd/cstring_view.h>

namespace dftracer::utils::dstd::internal {

/// renameat that fails with EEXIST when the target exists. 0, or -1 with
/// errno: EINVAL, ENOSYS or ENOTSUP when the system or the file system cannot
/// do it.
int rename_exclusive(int from_dir, CStringView from, int to_dir,
                     CStringView to) noexcept;

/// Swaps two entries in one step, with the errors of @ref rename_exclusive.
int rename_swap(CStringView a, CStringView b) noexcept;

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_RENAME_H
