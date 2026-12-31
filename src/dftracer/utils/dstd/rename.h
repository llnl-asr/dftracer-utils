// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_RENAME_H
#define DFTRACER_UTILS_DSTD_RENAME_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>

namespace dftracer::utils::dstd::internal {

/// renameat that fails with EEXIST when the target exists. 0, or -1 with
/// errno: EINVAL, ENOSYS or ENOTSUP when the system or the file system cannot
/// do it.
int rename_exclusive(int from_dir, CStringView from, int to_dir,
                     CStringView to) noexcept;

/// @ref rename_exclusive with the result of @ref fs::rename_no_replace.
Expected<bool, Error> rename_new(int from_dir, StringView from, int to_dir,
                                 StringView to);

/// renameat: 0, or -1 with errno. Every rename goes through it, because in
/// WebAssembly a plain one can block a lookup in another thread for good.
int rename_at(int from_dir, CStringView from, int to_dir,
              CStringView to) noexcept;

/// @ref rename_at with the result of @ref fs::rename.
Expected<void, Error> rename_over(int from_dir, StringView from, int to_dir,
                                  StringView to);

/// Swaps two entries in one step, with the errors of @ref rename_exclusive.
int rename_swap(CStringView a, CStringView b) noexcept;

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_RENAME_H
