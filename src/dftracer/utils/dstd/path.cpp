// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/path.h>

#include <cstddef>
#include <utility>

namespace dftracer::utils::dstd {

namespace {

// A drive root without a separator ("C:") is relative to that drive's
// current folder, so the first component follows it with no separator.
void append_component(String& out, StringView component, std::size_t root,
                      PathStyle style) {
    if (!out.empty() && !path_detail::is_separator(out.back(), style) &&
        !(out.size() == root && out.back() == ':')) {
        out.push_back(path_detail::preferred_separator(style));
    }
    out.append(component);
}

bool same_root(StringView a, StringView b, PathStyle style) {
    if (a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (a[i] == b[i]) continue;
        if (!path_detail::is_separator(a[i], style) ||
            !path_detail::is_separator(b[i], style)) {
            return false;
        }
    }
    return true;
}

StringView tail_component(StringView path, std::size_t root, PathStyle style) {
    std::size_t end = path.size();
    while (end > root && path_detail::is_separator(path[end - 1], style)) --end;
    std::size_t begin = end;
    while (begin > root && !path_detail::is_separator(path[begin - 1], style))
        --begin;
    return path.substr(begin, end - begin);
}

// The next component of `path` at or after `at`, with `at` moved past it.
// Empty when no component is left.
StringView next_component(StringView path, std::size_t& at, PathStyle style) {
    while (at < path.size() && path_detail::is_separator(path[at], style)) ++at;
    const std::size_t begin = at;
    while (at < path.size() && !path_detail::is_separator(path[at], style)) {
        ++at;
    }
    return path.substr(begin, at - begin);
}

}  // namespace

Path Path::from_string(String path) noexcept {
    Path out;
    out.path_ = std::move(path);
    return out;
}

Path operator/(PathView base, StringView child) {
    Path joined;
    joined.path_.reserve(base.str().size() + 1 + child.size());
    joined.path_.append(base.str());
    joined /= child;
    return joined;
}

Path& Path::operator/=(StringView rhs) {
    if (rhs.empty()) return *this;
    if (path_detail::is_absolute(rhs, HOST_PATH_STYLE) || path_.empty()) {
        path_.assign(rhs);
        return *this;
    }
    // "C:" names the current folder of the drive, not its root.
    const bool is_drive =
        path_detail::root_size(path_, HOST_PATH_STYLE) == path_.size() &&
        !path_detail::is_absolute(path_, HOST_PATH_STYLE);
    if (!path_detail::is_separator(path_.back(), HOST_PATH_STYLE) &&
        !is_drive) {
        path_.push_back(PATH_SEPARATOR);
    }
    path_.append(rhs);
    return *this;
}

Path& Path::replace_extension(StringView replacement) {
    const path_detail::ComponentRange range =
        path_detail::filename_range(path_, HOST_PATH_STYLE);
    const std::size_t keep =
        range.end - path_detail::extension(path_, HOST_PATH_STYLE).size();
    path_.resize(keep);
    if (replacement.empty()) return *this;
    if (replacement[0] != '.') path_.push_back('.');
    path_.append(replacement);
    return *this;
}

Path normalize(PathView path, PathStyle style) {
    const StringView bytes = path.str();
    const std::size_t root = path_detail::root_size(bytes, style);
    String out;
    out.reserve(bytes.size() + 1);
    for (const char c : bytes.substr(0, root)) {
        out.push_back(path_detail::is_separator(c, style)
                          ? path_detail::preferred_separator(style)
                          : c);
    }
    std::size_t at = root;
    for (StringView component = next_component(bytes, at, style);
         !component.empty(); component = next_component(bytes, at, style)) {
        if (component == ".") continue;
        if (component == "..") {
            const StringView tail = tail_component(out, root, style);
            if (!tail.empty() && tail != "..") {
                out.resize(out.size() - tail.size());
                while (out.size() > root &&
                       path_detail::is_separator(out.back(), style)) {
                    out.pop_back();
                }
            } else if (!path_detail::is_absolute(bytes, style)) {
                append_component(out, component, root, style);
            }
            continue;
        }
        append_component(out, component, root, style);
    }
    if (out.empty() && !bytes.empty()) out.push_back('.');
    return Path::from_string(std::move(out));
}

Path relative(PathView path, PathView base, PathStyle style) {
    const StringView bytes = path.str();
    const StringView base_bytes = base.str();
    const StringView root = path_detail::root(bytes, style);
    if (!same_root(root, path_detail::root(base_bytes, style), style)) {
        return Path();
    }
    std::size_t leaf_at = root.size();
    std::size_t base_at = root.size();
    StringView leaf = next_component(bytes, leaf_at, style);
    StringView up = next_component(base_bytes, base_at, style);
    while (!leaf.empty() && !up.empty() && leaf == up) {
        leaf = next_component(bytes, leaf_at, style);
        up = next_component(base_bytes, base_at, style);
    }
    // Each base component left becomes at most "../", which is no longer
    // than three bytes per byte of it.
    const std::size_t up_bytes =
        up.empty() ? 0 : base_bytes.size() - (up.data() - base_bytes.data());
    const std::size_t leaf_bytes =
        leaf.empty() ? 0 : bytes.size() - (leaf.data() - bytes.data());
    String out;
    out.reserve(3 * up_bytes + leaf_bytes + 1);
    for (; !up.empty(); up = next_component(base_bytes, base_at, style)) {
        append_component(out, StringView(".."), 0, style);
    }
    for (; !leaf.empty(); leaf = next_component(bytes, leaf_at, style)) {
        append_component(out, leaf, 0, style);
    }
    if (out.empty()) out.push_back('.');
    return Path::from_string(std::move(out));
}

}  // namespace dftracer::utils::dstd
