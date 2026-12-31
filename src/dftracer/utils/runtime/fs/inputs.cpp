// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/runtime/fs/inputs.h>

#include <algorithm>
#include <iterator>
#include <utility>

namespace dftracer::utils::runtime::fs {

namespace {

using FileKind = dstd::fs::FileKind;
using Failure = dstd::Unexpected<dstd::Error>;
using Files = dstd::Expected<dstd::Vector<FoundFile>, dstd::Error>;

constexpr const char* ANY_DEPTH = "**";

bool is_staging(dstd::StringView name) {
    return dstd::fs::match_name(".*.tmp-*", name) ||
           dstd::fs::match_name(".*.old-*", name);
}

bool is_skipped(dstd::StringView name) {
    for (const char* pattern : common::constants::indexer::SCAN_SKIP_DIRS)
        if (dstd::fs::match_name(pattern, name)) return true;
    return false;
}

// False before a stat, and on a file system that numbers no file.
bool has_file_number(const FoundFile& file) {
    return file.id.ino != 0 || file.id.ino_high != 0;
}

FindOptions scan_options(InputOptions options) {
    FindOptions scan;
    scan.patterns = std::move(options.patterns);
    scan.skip_dirs = names_of(common::constants::indexer::SCAN_SKIP_DIRS);
    scan.recursive = options.recursive;
    scan.with_stat = options.with_stat;
    scan.skip_unreadable = options.recursive;
    return scan;
}

// The files below a directory, sorted by path.
coro::CoroTask<Files> scan_directory(coro::Scope& scope, dstd::Path dir,
                                     FindOptions options) {
    auto scanning = find_all(scope, dir, std::move(options));
    auto found = co_await std::move(scanning);
    if (found)
        std::erase_if(*found, [](const FoundFile& file) {
            return is_staging(file.path.view().filename());
        });
    co_return found;
}

enum class Kind { Missing, Directory, File };

Kind kind_of(dstd::PathView path, FileKind reported) {
    if (reported == FileKind::Directory) return Kind::Directory;
    if (reported == FileKind::File) return Kind::File;
    if (reported == FileKind::Other) return Kind::Missing;
    const auto dir = dstd::fs::is_directory(path);
    if (dir.has_value() && *dir) return Kind::Directory;
    const auto file = dstd::fs::is_regular_file(path);
    return file.has_value() && *file ? Kind::File : Kind::Missing;
}

struct Step {
    dstd::Path dir;
    std::size_t at = 0;
};

// The files of every path that matches `pattern`, sorted by path. Directories
// are scanned with `scan`.
coro::CoroTask<Files> expand_glob(coro::Scope& scope, dstd::StringView pattern,
                                  const FindOptions& scan) {
    dstd::Vector<dstd::String> parts;
    {
        dstd::StringView rest = pattern;
        while (!rest.empty()) {
            const std::size_t cut = rest.find('/');
            const dstd::StringView head = rest.substr(0, cut);
            if (!head.empty()) parts.emplace_back(head);
            rest.remove_prefix(cut == dstd::StringView::npos ? rest.size()
                                                             : cut + 1);
        }
    }
    const bool rooted = !pattern.empty() && pattern.front() == '/';
    std::size_t literal = 0;
    while (literal < parts.size() && !dstd::fs::has_glob_chars(parts[literal]))
        ++literal;

    dstd::Path root = rooted ? dstd::Path("/") : dstd::Path();
    for (std::size_t i = 0; i < literal; ++i) root /= parts[i];

    dstd::Vector<FoundFile> matched;
    const auto add = [&matched](dstd::Vector<FoundFile>& files) {
        matched.insert(matched.end(), std::make_move_iterator(files.begin()),
                       std::make_move_iterator(files.end()));
    };
    dstd::Vector<Step> work;
    work.push_back(Step{std::move(root), literal});
    while (!work.empty()) {
        Step step = std::move(work.back());
        work.pop_back();
        const dstd::StringView part = parts[step.at];
        const bool last = step.at + 1 == parts.size();
        const bool every_depth = part == ANY_DEPTH;
        const dstd::Path where = step.dir.empty() ? dstd::Path(".") : step.dir;

        if (every_depth && last) {
            if (kind_of(where, FileKind::Unknown) == Kind::Directory) {
                FindOptions every_file = scan;
                every_file.patterns.clear();
                auto scanning =
                    scan_directory(scope, where, std::move(every_file));
                auto found = co_await std::move(scanning);
                if (!found) co_return Failure(found.error());
                add(*found);
            }
            continue;
        }
        if (every_depth) work.push_back(Step{step.dir, step.at + 1});

        if (!every_depth && !dstd::fs::has_glob_chars(part)) {
            const dstd::Path child = step.dir / part;
            if (!last) {
                work.push_back(Step{child, step.at + 1});
                continue;
            }
            const Kind kind = kind_of(child, FileKind::Unknown);
            if (kind == Kind::Directory) {
                auto scanning = scan_directory(scope, child, scan);
                auto found = co_await std::move(scanning);
                if (!found) co_return Failure(found.error());
                add(*found);
            } else if (kind == Kind::File) {
                matched.push_back(FoundFile{child});
            }
            continue;
        }

        auto listing = list_dir(where);
        auto entries = co_await std::move(listing);
        if (!entries) {
            if (dstd::is_out_of_resources(entries.error()))
                co_return Failure(entries.error());
            // An unreadable or missing directory is left out, as in a scan.
            continue;
        }
        for (const Entry& entry : *entries) {
            const dstd::StringView name = entry.path.view().filename();
            if (is_staging(name) || dstd::fs::match_name(".dftindex*", name))
                continue;
            const dstd::Path child = step.dir / name;
            if (every_depth) {
                if (entry.kind == FileKind::Directory && !is_skipped(name))
                    work.push_back(Step{child, step.at});
                continue;
            }
            if (!dstd::fs::glob_match_name(part, name)) continue;
            const Kind kind = kind_of(child, entry.kind);
            if (!last) {
                if (kind == Kind::Directory)
                    work.push_back(Step{child, step.at + 1});
            } else if (kind == Kind::Directory) {
                auto scanning = scan_directory(scope, child, scan);
                auto found = co_await std::move(scanning);
                if (!found) co_return Failure(found.error());
                add(*found);
            } else if (kind == Kind::File) {
                matched.push_back(FoundFile{child});
            }
        }
    }
    std::sort(matched.begin(), matched.end(),
              [](const FoundFile& a, const FoundFile& b) {
                  return a.path.str() < b.path.str();
              });
    matched.erase(std::unique(matched.begin(), matched.end(),
                              [](const FoundFile& a, const FoundFile& b) {
                                  return a.path.str() == b.path.str();
                              }),
                  matched.end());
    if (!scan.with_stat) co_return matched;

    // A scan stats what it finds, so only the files matched by name are left.
    dstd::Vector<dstd::Path> named;
    for (const FoundFile& file : matched)
        if (!has_file_number(file)) named.push_back(file.path);
    auto statting = stat_inputs(named);
    const auto stats = co_await std::move(statting);
    std::size_t next = 0;
    for (FoundFile& file : matched)
        if (!has_file_number(file))
            file = found_input(file.path, stats[next++]);
    co_return matched;
}

}  // namespace

coro::CoroTask<dstd::Vector<dstd::Expected<common::InputFileStat, dstd::Error>>>
stat_inputs(dstd::Span<const dstd::Path> paths) {
    dstd::Vector<dstd::Expected<common::InputFileStat, dstd::Error>> stats;
    stats.reserve(paths.size());
    dstd::Vector<dstd::Path> unread;
    dstd::Vector<std::size_t> unread_at;
    for (std::size_t i = 0; i < paths.size(); ++i) {
        common::InputFileStat kept;
        if (!common::cached_input(paths[i], kept)) {
            unread.push_back(paths[i]);
            unread_at.push_back(i);
        }
        stats.push_back(kept);
    }
    auto statting = stat_many(unread);
    const auto read = co_await std::move(statting);
    for (std::size_t i = 0; i < read.size(); ++i) {
        auto& stat = stats[unread_at[i]];
        if (read[i])
            stat = common::input_stat_of(*read[i]);
        else
            stat = Failure(read[i].error());
    }
    co_return stats;
}

FoundFile found_input(
    dstd::PathView path,
    const dstd::Expected<common::InputFileStat, dstd::Error>& stat) {
    FoundFile file{dstd::Path(path)};
    if (!stat) return file;
    file.id = stat->id;
    if (!stat->is_regular_file) return file;
    file.size = stat->size;
    file.mtime_ns = static_cast<std::uint64_t>(stat->mtime_ns);
    return file;
}

coro::CoroTask<dstd::Expected<ExpandedInputs, dstd::Error>> expand_inputs(
    coro::Scope& scope, dstd::Span<const dstd::Path> inputs,
    InputOptions options) {
    // One input names no file twice, except through links, which are read as
    // many times as they are named; only several inputs are checked.
    const bool check_overlap = inputs.size() > 1;
    const bool globs = options.globs;
    options.with_stat = options.with_stat || check_overlap;
    const FindOptions scan = scan_options(std::move(options));

    ExpandedInputs out;
    dstd::HashSet<dstd::Tuple<std::uint64_t, std::uint64_t, std::uint64_t>>
        seen;
    // The paths with no stat.
    dstd::HashSet<dstd::String> seen_paths;
    const auto is_new = [&](const FoundFile& file) {
        if (!check_overlap) return true;
        if (!has_file_number(file))
            return seen_paths.insert(dstd::String(file.path.str())).second;
        return seen.insert({file.id.dev, file.id.ino, file.id.ino_high}).second;
    };

    auto statting = stat_inputs(inputs);
    const auto stats = co_await std::move(statting);
    out.sources.resize(inputs.size());
    for (std::size_t i = 0; i < inputs.size(); ++i) {
        const dstd::Path& input = inputs[i];
        auto& source = out.sources[i];
        const auto add = [&](FoundFile& file) {
            const bool is_kept = is_new(file);
            if (is_kept) out.files.push_back(std::move(file));
            ++(is_kept ? source.file_count : source.repeat_count);
            return is_kept;
        };
        const auto& stat = stats[i];
        const bool gone = !stat && stat.error().is(dstd::Condition::NotFound);
        const bool is_glob =
            !stat && globs && dstd::fs::has_glob_chars(input.str());
        if (!is_glob && !(stat && stat->is_directory)) {
            FoundFile file = found_input(input, stat);
            if (add(file) && gone) out.missing.push_back(input);
            continue;
        }
        auto reading = is_glob ? expand_glob(scope, input.str(), scan)
                               : scan_directory(scope, input, scan);
        auto found = co_await std::move(reading);
        if (!found) {
            // The stats of the inputs after this one are not read.
            for (const auto& later : stats) later.discard();
            co_return Failure(found.error());
        }
        if (!check_overlap) {
            out.files = std::move(*found);
            source.file_count = out.files.size();
            break;
        }
        for (FoundFile& file : *found) add(file);
    }
    co_return out;
}

}  // namespace dftracer::utils::runtime::fs
