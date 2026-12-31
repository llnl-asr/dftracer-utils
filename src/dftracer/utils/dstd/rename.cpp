// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/rename.h>
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>

#include <cerrno>
#include <mutex>

namespace dftracer::utils::dstd::internal {

#if defined(__EMSCRIPTEN__)

// Emscripten has no renameat2 and no hard links. An empty file that takes the
// name first would be atomic, but a reader could open it, so this checks under
// a lock that every exclusive rename of the process takes.
int rename_exclusive(int from_dir, CStringView from, int to_dir,
                     CStringView to) noexcept {
    static constinit std::mutex mu;
    std::lock_guard<std::mutex> lock(mu);
    struct stat st;
    if (::fstatat(from_dir, from.c_str(), &st, AT_SYMLINK_NOFOLLOW) != 0)
        return -1;
    if (::fstatat(to_dir, to.c_str(), &st, AT_SYMLINK_NOFOLLOW) == 0) {
        errno = EEXIST;
        return -1;
    }
    if (errno != ENOENT) return -1;
    return ::renameat(from_dir, from.c_str(), to_dir, to.c_str());
}

int rename_swap(CStringView, CStringView) noexcept {
    errno = ENOSYS;
    return -1;
}

#elif defined(__APPLE__)

int rename_exclusive(int from_dir, CStringView from, int to_dir,
                     CStringView to) noexcept {
    return ::renameatx_np(from_dir, from.c_str(), to_dir, to.c_str(),
                          RENAME_EXCL);
}

int rename_swap(CStringView a, CStringView b) noexcept {
    return ::renamex_np(a.c_str(), b.c_str(), RENAME_SWAP);
}

#else

int rename_exclusive(int from_dir, CStringView from, int to_dir,
                     CStringView to) noexcept {
    return ::renameat2(from_dir, from.c_str(), to_dir, to.c_str(),
                       RENAME_NOREPLACE);
}

int rename_swap(CStringView a, CStringView b) noexcept {
    return ::renameat2(AT_FDCWD, a.c_str(), AT_FDCWD, b.c_str(),
                       RENAME_EXCHANGE);
}

#endif

}  // namespace dftracer::utils::dstd::internal
