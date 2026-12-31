// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/rename.h>
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>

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

#else

int rename_exclusive(int from_dir, CStringView from, int to_dir,
                     CStringView to) noexcept {
    return ::renameat2(from_dir, from.c_str(), to_dir, to.c_str(),
                       RENAME_NOREPLACE);
}

#endif

}  // namespace dftracer::utils::dstd::internal
