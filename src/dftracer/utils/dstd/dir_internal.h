// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_DIR_INTERNAL_H
#define DFTRACER_UTILS_DSTD_DIR_INTERNAL_H

#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/string.h>

#include <cerrno>

namespace dftracer::utils::dstd::internal {

/// Reads the next entry of the open @p listing other than "." and ".." into
/// @p out, whose name lives until the next call. Leaves @p out alone at the
/// end. Returns 0 or an errno value.
int next_entry(void* listing, DirEntry& out);

void close_listing(void* listing) noexcept;

/// @p prefix and six random letters.
String unique_name(StringView prefix);

/// Calls `make(name)` with one @ref unique_name after another until it gives
/// true, not false for a name that is taken, and returns that name.
template <class Make>
Expected<String, Error> make_unique(StringView prefix, Make make) {
    static constexpr int ATTEMPTS = 128;
    for (int attempt = 0; attempt < ATTEMPTS; ++attempt) {
        String name = unique_name(prefix);
        const Expected<bool, Error> made = make(StringView(name));
        if (!made.has_value()) return Unexpected(made.error());
        if (*made) return name;
    }
    return Unexpected(errno_error(EEXIST, prefix));
}

/// @ref Dir::open that fails on a symlink at @p path.
Expected<Dir, Error> open_dir_nofollow(PathView path);

/// Opens the file @p name of @p dir for reads. Fails on a symlink, and does not
/// wait for the other end of a named pipe.
Expected<File, Error> open_file_nofollow(const Dir& dir, StringView name);

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_DIR_INTERNAL_H
