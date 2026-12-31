// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_FS_INTERNAL_H
#define DFTRACER_UTILS_DSTD_FS_INTERNAL_H

#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::dstd::internal {

/// The path without trailing separators, so that a symlink is named itself and
/// not its target. A bare root keeps its separator.
StringView strip_trailing_separators(StringView path) noexcept;

/// What @ref fs::create_directory gives for a @p path that exists: false for a
/// directory, else an error.
Expected<bool, Error> accept_directory(PathView path);

/// Makes a folder with the Unix @p mode, which Windows ignores. False when the
/// name is taken.
Expected<bool, Error> make_directory(PathView path, int mode);

struct Symlink {
    String target;
    /// Windows keeps it in the link. Unset elsewhere.
    bool to_directory = false;
};

/// The link at @p path itself, whether its target is there or not.
Expected<Symlink, Error> read_symlink(PathView path);

/// Makes @p link at @p path. False when the name is taken.
Expected<bool, Error> make_symlink(const Symlink& link, PathView path);

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_FS_INTERNAL_H
