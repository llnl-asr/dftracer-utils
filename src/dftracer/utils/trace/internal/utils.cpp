// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/internal/utils.h>

namespace dftracer::utils::trace::internal {

namespace {

bool is_input_file_name(dstd::PathView path) {
    const dstd::StringView name = path.filename();
    for (const char* pattern :
         dftracer::utils::common::constants::indexer::INPUT_FILE_PATTERNS) {
        if (dstd::fs::match_name(pattern, name)) return true;
    }
    return false;
}

// The name of a trace file gets no stat here, only the one a run has kept.
bool is_directory_input(dstd::PathView path) {
    dftracer::utils::common::InputFileStat st;
    const bool is_known = is_input_file_name(path)
                              ? dftracer::utils::common::cached_input(path, st)
                              : dftracer::utils::common::stat_input(path, st);
    return is_known && st.is_directory;
}

}  // namespace

dstd::Path determine_index_path(dstd::PathView input,
                                dstd::PathView index_dir) {
    if (!index_dir.empty()) return index::index_root_in(index_dir);
    const dstd::StringView path = input.str();
    const bool is_slashed =
        !path.empty() &&
        dstd::path_detail::is_separator(path.back(), dstd::HOST_PATH_STYLE);
    if (is_slashed || is_directory_input(input))
        return index::index_root_in(input);
    return index::index_root_in(input.parent());
}

dstd::String io_category_duql() {
    dstd::String out = "case(";
    const auto add = [&out](const auto& names, IOCategory category) {
        dstd::fmt_append<"{}, {}, ">(out, posix_ops::name_in_query(names),
                                     static_cast<int>(category));
    };
    add(posix_ops::FILE_READ, IOCategory::Read);
    add(posix_ops::FILE_WRITE, IOCategory::Write);
    add(posix_ops::SYNC, IOCategory::Sync);
    add(posix_ops::METADATA, IOCategory::Metadata);
    add(posix_ops::PCTL, IOCategory::Pctl);
    add(posix_ops::IPC, IOCategory::Ipc);
    dstd::fmt_append<"{})">(out, static_cast<int>(IOCategory::Other));
    return out;
}

dstd::StringView to_lower_ascii(dstd::StringView s, dstd::String& storage) {
    bool has_upper = false;
    for (char c : s) {
        if (dstd::is_ascii_upper(c)) {
            has_upper = true;
            break;
        }
    }
    if (!has_upper) return s;
    storage.assign(s);
    ::dftracer::utils::common::detail::lower_ascii(storage);
    return storage;
}

bool is_data_transfer_op(dstd::StringView cat, dstd::StringView name) {
    if (!dstd::ascii_iequals(cat, "posix") &&
        !dstd::ascii_iequals(cat, "stdio")) {
        return false;
    }
    auto eq = [](dstd::StringView a, dstd::StringView b) { return a == b; };
    for (auto op : posix_ops::READ)
        if (eq(op, name)) return true;
    for (auto op : posix_ops::WRITE)
        if (eq(op, name)) return true;
    return false;
}

IndexGroups group_by_index_root(dstd::Span<const dstd::Path> files,
                                dstd::PathView index_dir) {
    IndexGroups groups;
    for (std::size_t i = 0; i < files.size();) {
        const auto parent = files[i].view().parent().str();
        auto& positions = groups[determine_index_path(files[i], index_dir)];
        do {
            positions.push_back(i++);
        } while (
            i < files.size() &&
            (!index_dir.empty() || files[i].view().parent().str() == parent));
    }
    return groups;
}

}  // namespace dftracer::utils::trace::internal
