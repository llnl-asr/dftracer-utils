// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/dir_internal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/fs_internal.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/vector.h>

#include <cerrno>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dstd {

StringView internal::strip_trailing_separators(StringView path) noexcept {
    const std::size_t root = path_detail::root_size(path, HOST_PATH_STYLE);
    std::size_t end = path.size();
    while (end > root && end > 1 &&
           path_detail::is_separator(path[end - 1], HOST_PATH_STYLE)) {
        --end;
    }
    return path.substr(0, end);
}

Expected<bool, Error> internal::accept_directory(PathView path) {
    const Expected<fs::FileStat, Error> found = fs::stat(path);
    if (!found) return Unexpected(found.error());
    if (found->kind == fs::FileKind::Directory) return false;
    return Unexpected(
        Error(Condition::Io,
              make_message(path.str(), {}, "exists and is not a directory")));
}

}  // namespace dftracer::utils::dstd

namespace dftracer::utils::dstd::fs {

using internal::errno_error;
using internal::make_message;
using internal::strip_trailing_separators;

namespace {

struct NamedEntry {
    std::size_t offset;
    std::size_t size;
    FileKind kind;
};

/// Entry names of one directory, packed in one buffer.
struct Listing {
    String names;
    Vector<NamedEntry> entries;

    StringView name(const NamedEntry& entry) const {
        return StringView(names).substr(entry.offset, entry.size);
    }
};

/// The error of a call on an entry of the directory shown as @p parent, with
/// the whole path of the entry.
Error child_error(const Error& error, StringView parent) {
    return reword_error<"{}{}{}">(error, error.condition(), parent,
                                  PATH_SEPARATOR, error.message());
}

/// Reads every entry of dir into out and closes the listing, so a caller
/// that descends holds one handle per level.
Expected<void, Error> list_entries(const Dir& dir, StringView shown,
                                   Listing& out) {
    Expected<DirEntries, Error> entries = dir.entries();
    if (!entries) return Unexpected(entries.error());
    for (const DirEntry& entry : *entries) {
        out.entries.push_back(
            NamedEntry{out.names.size(), entry.name.size(), entry.kind});
        out.names.append(entry.name);
    }
    if (entries->error() != 0) {
        return Unexpected(errno_error(entries->error(), shown));
    }
    return {};
}

struct WalkState {
    FunctionRef<WalkAction(PathView, FileKind)> fn;
    String* path;
    std::uint64_t count = 0;
    bool stopped = false;
    /// A child that is gone between the listing and its stat is an error.
    bool strict = false;
};

Expected<void, Error> walk_children(const Dir& dir, WalkState& state) {
    const std::size_t parent_size = state.path->size();
    Listing listing;
    const Expected<void, Error> listed =
        list_entries(dir, StringView(*state.path), listing);
    if (!listed) return listed;
    for (const NamedEntry& entry : listing.entries) {
        if (state.stopped) break;
        const StringView name = listing.name(entry);
        FileKind kind = entry.kind;
        if (kind == FileKind::Unknown) {
            const Expected<FileStat, Error> found = dir.lstat(name);
            if (!found) {
                if (found.error().is(Condition::NotFound) && !state.strict) {
                    continue;
                }
                return Unexpected(child_error(found.error(), *state.path));
            }
            kind = found->kind;
        }
        state.path->push_back(PATH_SEPARATOR);
        state.path->append(name);
        ++state.count;
        const WalkAction action = state.fn(PathView(*state.path), kind);
        if (action == WalkAction::Stop) {
            state.stopped = true;
        } else if (kind == FileKind::Directory &&
                   action != WalkAction::SkipDir) {
            Expected<Dir, Error> child = dir.open_dir_nofollow(name);
            if (!child) {
                state.path->resize(parent_size);
                return Unexpected(child_error(child.error(), *state.path));
            }
            const Expected<void, Error> below = walk_children(*child, state);
            if (!below) return below;
        }
        state.path->resize(parent_size);
    }
    return {};
}

/// Removes everything below dir by name relative to the held directory, so a
/// subdirectory swapped for a symlink during the run is never followed. shown
/// is the path of dir.
Expected<std::uint64_t, Error> remove_children(const Dir& dir, String& shown) {
    Listing listing;
    const Expected<void, Error> listed =
        list_entries(dir, StringView(shown), listing);
    if (!listed) return Unexpected(listed.error());
    std::uint64_t count = 0;
    const std::size_t parent_size = shown.size();
    for (const NamedEntry& entry : listing.entries) {
        const StringView name = listing.name(entry);
        const Expected<FileStat, Error> found = dir.lstat(name);
        if (!found) {
            if (found.error().is(Condition::NotFound)) continue;
            return Unexpected(child_error(found.error(), shown));
        }
        if (found->kind == FileKind::Directory) {
            {
                const Expected<Dir, Error> child = dir.open_dir_nofollow(name);
                if (!child)
                    return Unexpected(child_error(child.error(), shown));
                shown.push_back(PATH_SEPARATOR);
                shown.append(name);
                const Expected<std::uint64_t, Error> below =
                    remove_children(*child, shown);
                if (!below) return below;
                count += *below;
                shown.resize(parent_size);
            }
            const Expected<bool, Error> removed = dir.remove_dir(name);
            if (!removed.has_value()) {
                if (!removed.error().is(Condition::NotFound))
                    return Unexpected(child_error(removed.error(), shown));
            } else if (!*removed) {
                return Unexpected(
                    child_error(errno_error(ENOTEMPTY, name), shown));
            }
        } else {
            const Expected<void, Error> removed = dir.unlink(name);
            if (!removed && !removed.error().is(Condition::NotFound))
                return Unexpected(child_error(removed.error(), shown));
        }
        ++count;
    }
    return count;
}

Expected<void, Error> copy_link(PathView from, PathView to, CopyMode mode) {
    const Expected<internal::Symlink, Error> link =
        internal::read_symlink(from);
    if (!link) return Unexpected(link.error());
    Expected<bool, Error> made = internal::make_symlink(*link, to);
    if (made.has_value() && !*made && mode == CopyMode::Overwrite) {
        const internal::PathCString name(to.str());
        const int error = internal::remove_file(name.view());
        if (error != 0 && error != ENOENT)
            return Unexpected(errno_error(error, to.str()));
        made = internal::make_symlink(*link, to);
    }
    if (!made.has_value()) return Unexpected(made.error());
    if (!*made) return Unexpected(errno_error(EEXIST, to.str(), link->target));
    return {};
}

Expected<void, Error> copy_entry(PathView from, PathView to, CopyMode mode) {
    const Expected<FileStat, Error> found = lstat(from);
    if (!found) return Unexpected(found.error());
    if (found->kind == FileKind::Symlink) return copy_link(from, to, mode);
    if (found->kind != FileKind::Directory) return copy_file(from, to, mode);
    const Expected<bool, Error> made = mode == CopyMode::FailIfExists
                                           ? internal::make_directory(to, 0777)
                                           : create_directory(to);
    if (!made.has_value()) return Unexpected(made.error());
    if (!*made && mode == CopyMode::FailIfExists)
        return Unexpected(errno_error(EEXIST, to.str()));
    const Expected<Dir, Error> dir = Dir::open(from);
    if (!dir) return Unexpected(dir.error());
    Expected<DirEntries, Error> listing = dir->entries();
    if (!listing) return Unexpected(listing.error());
    for (const DirEntry& entry : *listing) {
        const Path child_from = from / entry.name;
        const Path child_to = to / entry.name;
        const Expected<void, Error> copied =
            copy_entry(child_from.view(), child_to.view(), mode);
        if (!copied) return copied;
    }
    if (listing->error() != 0)
        return Unexpected(errno_error(listing->error(), from.str()));
    return set_permissions(to, found->mode & 07777);
}

Expected<bool, Error> is_kind(PathView path, FileKind kind) {
    const Expected<FileStat, Error> found = stat(path);
    if (found) return found->kind == kind;
    if (found.error().is(Condition::NotFound)) return false;
    return Unexpected(found.error());
}

}  // namespace

Expected<bool, Error> is_directory(PathView path) {
    return is_kind(path, FileKind::Directory);
}

Expected<bool, Error> is_regular_file(PathView path) {
    return is_kind(path, FileKind::File);
}

Expected<bool, Error> create_directories(PathView path) {
    const StringView bytes = path.str();
    if (bytes.empty()) {
        return Unexpected(Error(Condition::InvalidArgument,
                                "empty path, no directory to create"));
    }
    const std::size_t root = path_detail::root_size(bytes, HOST_PATH_STYLE);
    std::size_t end = bytes.size();
    while (end > root &&
           path_detail::is_separator(bytes[end - 1], HOST_PATH_STYLE)) {
        --end;
    }
    bool created = false;
    for (std::size_t at = root + 1; at <= end; ++at) {
        if (at < end &&
            !path_detail::is_separator(bytes[at], HOST_PATH_STYLE)) {
            continue;
        }
        const StringView prefix = bytes.substr(0, at);
        if (prefix.size() <= root) continue;
        const Expected<bool, Error> made = create_directory(PathView(prefix));
        if (!made.has_value()) return Unexpected(made.error());
        created = created || *made;
    }
    return created;
}

Expected<std::uint64_t, Error> remove_all(PathView path) {
    const PathView named(strip_trailing_separators(path.str()));
    const Expected<FileStat, Error> found = lstat(named);
    if (!found) {
        if (found.error().is(Condition::NotFound)) return std::uint64_t{0};
        return Unexpected(found.error());
    }
    if (found->kind == FileKind::Directory) {
        std::uint64_t below = 0;
        // Closed before the removal: some file systems of Windows keep the name
        // of an open folder.
        {
            const Expected<Dir, Error> dir = internal::open_dir_nofollow(named);
            if (!dir) {
                if (dir.error().is(Condition::NotFound))
                    return std::uint64_t{0};
                return Unexpected(dir.error());
            }
            String shown(named.str());
            const Expected<std::uint64_t, Error> removed =
                remove_children(*dir, shown);
            if (!removed) return removed;
            below = *removed;
        }
        const internal::PathCString name(named.str());
        const int error = internal::remove_empty_directory(name.view());
        if (error == ENOENT) return below;
        if (error != 0) return Unexpected(errno_error(error, named.str()));
        return below + 1;
    }
    const Expected<bool, Error> removed = remove(named);
    if (!removed.has_value()) return Unexpected(removed.error());
    return std::uint64_t{*removed ? 1U : 0U};
}

Expected<void, Error> copy_tree(PathView from, PathView to, CopyMode mode) {
    return copy_entry(from, to, mode);
}

Expected<std::uint64_t, Error> file_size(PathView path) {
    const Expected<FileStat, Error> found = stat(path);
    if (!found) return Unexpected(found.error());
    return found->size;
}

Expected<std::uint64_t, Error> mtime_ns(PathView path) {
    const Expected<FileStat, Error> found = stat(path);
    if (!found) return Unexpected(found.error());
    return found->mtime_ns;
}

Expected<Path, Error> weakly_canonical(PathView path) {
    if (path.empty()) return Path();
    StringView head = strip_trailing_separators(path.str());
    String tail;
    for (;;) {
        const Expected<Path, Error> resolved = canonical(PathView(head));
        if (resolved) {
            Path joined = *resolved;
            if (!tail.empty()) joined /= StringView(tail);
            return normalize(joined.view());
        }
        if (!resolved.error().is(Condition::NotFound)) {
            return Unexpected(resolved.error());
        }
        const PathView view{head};
        const StringView name = view.filename();
        // "." is the current directory, so a failure there ends the climb.
        if (name.empty() || name == ".") return Unexpected(resolved.error());
        tail = tail.empty() ? String(name) : fmt<"{}/{}">(name, tail);
        head = view.parent().str();
        if (head.empty()) head = ".";
    }
}

bool match_name(StringView pattern, StringView name) noexcept {
    std::size_t at = 0;
    std::size_t in = 0;
    std::size_t star = StringView::npos;
    std::size_t resume = 0;
    while (in < name.size()) {
        if (at < pattern.size() && pattern[at] == '*') {
            star = at++;
            resume = in;
        } else if (at < pattern.size() && name[in] != '/' &&
                   (pattern[at] == '?' || pattern[at] == name[in])) {
            ++at;
            ++in;
        } else if (at < pattern.size() && pattern[at] == '/' &&
                   name[in] == '/') {
            ++at;
            ++in;
        } else if (star != StringView::npos && name[resume] != '/') {
            at = star + 1;
            in = ++resume;
        } else {
            return false;
        }
    }
    while (at < pattern.size() && pattern[at] == '*') ++at;
    return at == pattern.size();
}

bool has_glob_chars(StringView pattern) noexcept {
    for (const char c : pattern)
        if (c == '*' || c == '?' || c == '[') return true;
    return false;
}

namespace {

// Matches one class that starts at pattern[at] == '[' against ch. Sets `next`
// to the index after its ']' and returns false in `closed` when there is none.
bool match_class(StringView pattern, std::size_t at, char ch, bool& closed,
                 std::size_t& next) noexcept {
    std::size_t i = at + 1;
    const bool negate =
        i < pattern.size() && (pattern[i] == '!' || pattern[i] == '^');
    if (negate) ++i;
    const std::size_t first = i;
    bool hit = false;
    for (; i < pattern.size(); ++i) {
        if (pattern[i] == ']' && i > first) {
            closed = true;
            next = i + 1;
            return hit != negate;
        }
        if (i + 2 < pattern.size() && pattern[i + 1] == '-' &&
            pattern[i + 2] != ']') {
            if (static_cast<unsigned char>(pattern[i]) <=
                    static_cast<unsigned char>(ch) &&
                static_cast<unsigned char>(ch) <=
                    static_cast<unsigned char>(pattern[i + 2]))
                hit = true;
            i += 2;
        } else if (pattern[i] == ch) {
            hit = true;
        }
    }
    closed = false;
    return false;
}

}  // namespace

bool glob_match_name(StringView pattern, StringView name) noexcept {
    std::size_t at = 0;
    std::size_t in = 0;
    std::size_t star = StringView::npos;
    std::size_t resume = 0;
    for (;;) {
        if (in < name.size() || at < pattern.size()) {
            if (at < pattern.size() && pattern[at] == '*') {
                star = at++;
                resume = in;
                continue;
            }
            if (in < name.size() && at < pattern.size()) {
                const char ch = name[in];
                if (pattern[at] == '[') {
                    bool closed = false;
                    std::size_t next = 0;
                    const bool hit = match_class(pattern, at, ch, closed, next);
                    if (closed) {
                        if (hit && ch != '/') {
                            at = next;
                            ++in;
                            continue;
                        }
                    } else if (ch == '[') {
                        ++at;
                        ++in;
                        continue;
                    }
                } else if (pattern[at] == '?' ? ch != '/' : pattern[at] == ch) {
                    ++at;
                    ++in;
                    continue;
                }
            }
            if (star != StringView::npos && resume < name.size() &&
                name[resume] != '/') {
                at = star + 1;
                in = ++resume;
                continue;
            }
            return false;
        }
        return true;
    }
}

Expected<std::uint64_t, Error> walk(
    PathView root, FunctionRef<WalkAction(PathView path, FileKind kind)> fn) {
    const StringView bytes = strip_trailing_separators(root.str());
    const Expected<FileStat, Error> found = lstat(PathView(bytes));
    if (!found) return Unexpected(found.error());
    String path(bytes);
    WalkState state{fn, &path, 0, false};
    ++state.count;
    const WalkAction action = state.fn(PathView(path), found->kind);
    if (action == WalkAction::Stop) return state.count;
    if (found->kind != FileKind::Directory) return state.count;
    if (action == WalkAction::SkipDir) return state.count;
    Expected<Dir, Error> dir = internal::open_dir_nofollow(PathView(bytes));
    if (!dir) return Unexpected(dir.error());
    const Expected<void, Error> below = walk_children(*dir, state);
    if (!below) return Unexpected(below.error());
    return state.count;
}

Expected<std::uint64_t, Error> walk_strict(
    const Dir& dir, PathView shown,
    FunctionRef<WalkAction(PathView path, FileKind kind)> fn) {
    String path(strip_trailing_separators(shown.str()));
    WalkState state{fn, &path, 0, false, true};
    const Expected<void, Error> below = walk_children(dir, state);
    if (!below) return Unexpected(below.error());
    return state.count;
}

}  // namespace dftracer::utils::dstd::fs
