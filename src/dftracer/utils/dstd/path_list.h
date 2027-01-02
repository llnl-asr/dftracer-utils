// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_PATH_LIST_H
#define DFTRACER_UTILS_DSTD_PATH_LIST_H

#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstddef>

namespace dftracer::utils::dstd {

/// What stands between two paths in one text, as in PATH. On Windows a path
/// may hold a ':' after its drive letter.
inline constexpr char PATH_LIST_SEPARATOR =
    HOST_PATH_STYLE == PathStyle::Windows ? ';' : ':';

/// The paths of @p list in order, as views of it. Leaves out the empty ones.
inline Vector<StringView> split_path_list(StringView list) {
    Vector<StringView> paths;
    while (!list.empty()) {
        const std::size_t end =
            std::min(list.find(PATH_LIST_SEPARATOR), list.size());
        if (end != 0) paths.push_back(list.substr(0, end));
        list.remove_prefix(std::min(end + 1, list.size()));
    }
    return paths;
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_PATH_LIST_H
