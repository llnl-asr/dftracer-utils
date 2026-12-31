// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_PATH_PARTS_H
#define DFTRACER_UTILS_DSTD_PATH_PARTS_H

#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>

namespace dftracer::utils::dstd::internal {

/// The first separator of `path` at or after `from`, or npos.
constexpr std::size_t find_separator(StringView path,
                                     std::size_t from = 0) noexcept {
    for (; from < path.size(); ++from) {
        if (path_detail::is_separator(path[from], HOST_PATH_STYLE)) return from;
    }
    return StringView::npos;
}

/// The first component of `rest`, which then starts after it. Empty when none
/// is left.
constexpr StringView take_component(StringView& rest) noexcept {
    while (!rest.empty() &&
           path_detail::is_separator(rest.front(), HOST_PATH_STYLE))
        rest.remove_prefix(1);
    const std::size_t cut = find_separator(rest);
    const StringView component = rest.substr(0, cut);
    rest.remove_prefix(component.size());
    return component;
}

/// The part of `path` below the folder `base`, or empty when `path` is that
/// folder or lies elsewhere. It compares the text, so both have to be
/// normalized.
constexpr StringView part_below(PathView path, PathView base) noexcept {
    const StringView folder = base.str();
    StringView rest = path.str();
    if (folder.empty() || !rest.starts_with(folder)) return {};
    rest.remove_prefix(folder.size());
    if (!path_detail::is_separator(folder.back(), HOST_PATH_STYLE) &&
        (rest.empty() ||
         !path_detail::is_separator(rest.front(), HOST_PATH_STYLE)))
        return {};
    while (!rest.empty() &&
           path_detail::is_separator(rest.front(), HOST_PATH_STYLE))
        rest.remove_prefix(1);
    return rest;
}

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_PATH_PARTS_H
