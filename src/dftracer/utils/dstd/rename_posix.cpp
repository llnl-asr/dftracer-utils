// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/rename.h>
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>

#include <cerrno>

namespace dftracer::utils::dstd::internal {

int rename_at(int from_dir, CStringView from, int to_dir,
              CStringView to) noexcept {
    return ::renameat(from_dir, from.c_str(), to_dir, to.c_str());
}

#if defined(__APPLE__)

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
