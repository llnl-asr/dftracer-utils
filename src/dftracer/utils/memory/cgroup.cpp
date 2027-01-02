// SPDX-License-Identifier: MIT
#include <dftracer/utils/memory/cgroup.h>
#include <dftracer/utils/memory/text_file.h>

#include <algorithm>
#include <cstdlib>

namespace dftracer::utils::memory {

CgroupPaths parse_cgroup_paths(std::string_view listing,
                               std::string_view v1_controller) {
    CgroupPaths out;
    std::size_t pos = 0;
    while (pos < listing.size()) {
        std::size_t eol = listing.find('\n', pos);
        if (eol == std::string_view::npos) eol = listing.size();
        std::string_view line = listing.substr(pos, eol - pos);
        pos = eol + 1;
        while (!line.empty() && line.back() == '\r') line.remove_suffix(1);
        if (line.size() >= 3 && line.starts_with("0::")) {
            out.v2 = std::string(line.substr(3));
            continue;
        }
        const std::size_t first = line.find(':');
        if (first == std::string_view::npos) continue;
        const std::size_t second = line.find(':', first + 1);
        if (second == std::string_view::npos) continue;
        const std::string_view controllers =
            line.substr(first + 1, second - first - 1);
        std::size_t start = 0;
        while (start <= controllers.size()) {
            std::size_t comma = controllers.find(',', start);
            std::size_t end =
                comma == std::string_view::npos ? controllers.size() : comma;
            if (controllers.substr(start, end - start) == v1_controller) {
                out.v1 = std::string(line.substr(second + 1));
                break;
            }
            if (comma == std::string_view::npos) break;
            start = comma + 1;
        }
    }
    return out;
}

CgroupPaths read_self_cgroup_paths(std::string_view proc_file,
                                   std::string_view v1_controller) {
    detail::TextFile file(proc_file);
    std::string listing;
    char buf[1024];
    while (const std::size_t n = file.read(buf)) listing.append(buf, n);
    return parse_cgroup_paths(listing, v1_controller);
}

std::string read_cgroup_file(std::string_view dir, std::string_view leaf) {
    char buf[255];
    std::string text(buf, detail::TextFile(dir, leaf).read(buf));
    while (!text.empty() && (text.back() == '\n' || text.back() == '\r' ||
                             text.back() == ' ' || text.back() == '\t'))
        text.pop_back();
    return text;
}

namespace {

// Empty when the file cannot be read or holds "max".
std::optional<std::size_t> read_size_at(std::string_view dir,
                                        std::string_view leaf) {
    const std::string text = read_cgroup_file(dir, leaf);
    char *end = nullptr;
    const unsigned long long val = std::strtoull(text.c_str(), &end, 10);
    if (end == text.c_str()) return std::nullopt;
    return static_cast<std::size_t>(val);
}

// The file cache in `dir`, which the kernel drops before it refuses memory.
std::size_t file_cache_at(std::string_view dir, bool v2) {
    detail::TextFile file(dir, "/memory.stat");
    const std::string_view active = v2 ? "active_file " : "total_active_file ";
    const std::string_view inactive =
        v2 ? "inactive_file " : "total_inactive_file ";
    std::size_t total = 0;
    char line[256];
    std::string_view text;
    while (file.next_line(line, text)) {
        for (const std::string_view key : {active, inactive})
            if (text.starts_with(key))
                total += static_cast<std::size_t>(
                    std::strtoull(line + key.size(), nullptr, 10));
    }
    return total;
}

std::optional<std::size_t> cgroup_room_at(std::string_view root,
                                          std::string_view cg_path, bool v2) {
    const std::string_view limit_leaf =
        v2 ? "/memory.max" : "/memory.limit_in_bytes";
    const std::string_view usage_leaf =
        v2 ? "/memory.current" : "/memory.usage_in_bytes";
    std::optional<std::size_t> room;
    if (cg_path == "/") cg_path = {};
    // A parent group can be tighter than the group of the process.
    for_each_cgroup_dir(root, cg_path, [&](std::string_view dir) {
        const auto limit = read_size_at(dir, limit_leaf);
        if (!limit || *limit >= CGROUP_NO_LIMIT) return false;
        // The cache first: what comes between the two reads counts as used.
        const std::size_t cache = file_cache_at(dir, v2);
        const auto usage = read_size_at(dir, usage_leaf);
        if (!usage) return false;
        const std::size_t used = *usage - std::min(*usage, cache);
        const std::size_t here = used >= *limit ? 0 : *limit - used;
        room = room ? std::min(*room, here) : here;
        return false;
    });
    return room;
}

}  // namespace

std::optional<std::size_t> read_cgroup_room(std::string_view proc_file,
                                            std::string_view root) {
    const CgroupPaths paths = read_self_cgroup_paths(proc_file, "memory");
    if (const auto room = cgroup_room_at(root, paths.v2, true)) return room;
    std::string v1_root(root);
    v1_root.append("/memory");
    return cgroup_room_at(v1_root, paths.v1, false);
}

}  // namespace dftracer::utils::memory
