// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_FILES_WITH_EXTENSION_H
#define DFTRACER_UTILS_DSTD_FILES_WITH_EXTENSION_H

#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/vector.h>

namespace dftracer::utils::dstd::fs {

/// The regular files of `dir`, a symlink followed, whose name has the extension
/// `extension` (such as ".pfw"), as `dir / name` in listing order. An entry
/// that cannot be stat'ed is left out; a directory that cannot be listed is an
/// error.
inline Expected<Vector<Path>, Error> files_with_extension(
    PathView dir, StringView extension) {
    auto opened = Dir::open(dir);
    if (!opened) return Unexpected(opened.error());
    auto listing = opened->entries();
    if (!listing) return Unexpected(listing.error());
    Vector<Path> files;
    for (const DirEntry& entry : *listing) {
        if (PathView(entry.name).extension() != extension) continue;
        const auto st = opened->stat(entry.name);
        if (st && st->kind == FileKind::File) files.push_back(dir / entry.name);
    }
    return files;
}

}  // namespace dftracer::utils::dstd::fs

#endif  // DFTRACER_UTILS_DSTD_FILES_WITH_EXTENSION_H
