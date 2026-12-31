// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <windows.h>

#include <algorithm>
#include <cwchar>

namespace dftracer::utils::dstd::fs {

using internal::to_system;
using internal::WidePath;
using internal::windows_error;

namespace {

constexpr std::uint32_t PERMISSION_BITS = 017777;
constexpr std::uint32_t OWNER_WRITE_BIT = 0200;

enum class Links : std::uint8_t { Follow, Keep };

/// Opens the entry at @p path, which can be a directory.
Expected<File, Error> open_entry(PathView path, DWORD access, Links links) {
    StringView text = path.str();
    // The system follows a link whose name has a separator at its end.
    if (links == Links::Keep) {
        const std::size_t root = path_detail::root_size(text, HOST_PATH_STYLE);
        while (text.size() > root &&
               path_detail::is_separator(text.back(), HOST_PATH_STYLE))
            text.remove_suffix(1);
    }
    const WidePath name(text);
    if (name.error() != 0)
        return Unexpected(windows_error(name.error(), path.str()));
    HANDLE handle = ::CreateFileW(
        name.c_str(), access, internal::SHARE_ALL, nullptr, OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS |
            (links == Links::Keep ? FILE_FLAG_OPEN_REPARSE_POINT : 0),
        nullptr);
    if (handle == INVALID_HANDLE_VALUE)
        return Unexpected(windows_error(::GetLastError(), path.str()));
    return File::from_native_handle(internal::from_system(handle));
}

Expected<FileStat, Error> stat_path(PathView path, Links links) {
    auto entry = open_entry(path, FILE_READ_ATTRIBUTES, links);
    if (!entry) return Unexpected(entry.error());
    return internal::stat_handle(to_system(entry->native_handle()), path.str());
}

/// Gives the text that @p call(buffer, room) writes. The call returns the size
/// it wrote, the room it needs, or 0 after an error.
template <class Call>
Expected<Vector<wchar_t>, Error> read_text(StringView name, Call call) {
    Vector<wchar_t> text(MAX_PATH);
    for (;;) {
        const auto room = static_cast<DWORD>(text.size());
        const DWORD size = call(text.data(), room);
        if (size == 0) return Unexpected(windows_error(::GetLastError(), name));
        text.resize(size);
        if (size < room) return text;
    }
}

Expected<bool, Error> rename_path(PathView from, PathView to, bool replace) {
    auto entry = open_entry(from, DELETE | SYNCHRONIZE, Links::Keep);
    if (!entry) return Unexpected(entry.error());
    const DWORD error = internal::rename_open(to_system(entry->native_handle()),
                                              nullptr, to.str(), replace);
    if (error == 0) return true;
    if (!replace &&
        (error == ERROR_ALREADY_EXISTS || error == ERROR_FILE_EXISTS))
        return false;
    return Unexpected(windows_error(error, from.str(), to.str()));
}

/// Calls @p write(done, left) until all of @p data is written.
template <class Write>
Expected<void, Error> write_all(StringView data, PathView path, Write write) {
    const ByteView all(reinterpret_cast<const std::byte*>(data.data()),
                       data.size());
    std::size_t done = 0;
    while (done < all.size()) {
        auto wrote = write(done, all.subspan(done));
        if (!wrote) return Unexpected(wrote.error());
        if (*wrote == 0)
            return Unexpected(windows_error(ERROR_WRITE_FAULT, path.str()));
        done += *wrote;
    }
    return {};
}

}  // namespace

Expected<FileStat, Error> stat(PathView path) {
    return stat_path(path, Links::Follow);
}

Expected<FileStat, Error> lstat(PathView path) {
    return stat_path(path, Links::Keep);
}

// Asks for the attributes by name first, which opens no handle.
Expected<bool, Error> exists(PathView path) {
    const WidePath name(path.str());
    if (name.error() != 0)
        return Unexpected(windows_error(name.error(), path.str()));
    const DWORD attributes = ::GetFileAttributesW(name.c_str());
    if (attributes == INVALID_FILE_ATTRIBUTES) {
        const DWORD error = ::GetLastError();
        if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND)
            return false;
    } else if ((attributes & FILE_ATTRIBUTE_REPARSE_POINT) == 0) {
        return true;
    }
    const auto found = stat(path);
    if (found) return true;
    if (found.error().is(Condition::NotFound)) return false;
    return Unexpected(found.error());
}

Expected<bool, Error> create_directory(PathView path) {
    const WidePath name(path.str());
    if (name.error() != 0)
        return Unexpected(windows_error(name.error(), path.str()));
    if (::CreateDirectoryW(name.c_str(), nullptr)) return true;
    const DWORD error = ::GetLastError();
    // The root of a drive refuses the call with another error.
    if (error != ERROR_ALREADY_EXISTS && error != ERROR_ACCESS_DENIED)
        return Unexpected(windows_error(error, path.str()));
    const auto found = stat(path);
    if (!found)
        return Unexpected(error == ERROR_ACCESS_DENIED
                              ? windows_error(error, path.str())
                              : found.error());
    if (found->kind != FileKind::Directory)
        return Unexpected(
            Error(Condition::Io,
                  internal::make_message(path.str(), {},
                                         "exists and is not a directory")));
    return false;
}

Expected<bool, Error> remove(PathView path) {
    auto entry = open_entry(path, DELETE | SYNCHRONIZE, Links::Keep);
    if (!entry) {
        if (entry.error().is(Condition::NotFound)) return false;
        return Unexpected(entry.error());
    }
    const DWORD error =
        internal::remove_open(to_system(entry->native_handle()));
    if (error != 0) return Unexpected(windows_error(error, path.str()));
    return true;
}

Expected<void, Error> rename(PathView from, PathView to) {
    auto renamed = rename_path(from, to, /*replace=*/true);
    if (!renamed.has_value()) return Unexpected(renamed.error());
    return {};
}

Expected<bool, Error> rename_no_replace(PathView from, PathView to) {
    return rename_path(from, to, /*replace=*/false);
}

// The system's copy moves whole blocks and shares them where the file system
// can. It also takes over the time of the source, so that is set after it.
Expected<void, Error> copy_file(PathView from, PathView to, CopyMode mode) {
    const WidePath source(from.str());
    const WidePath target(to.str());
    if (source.error() != 0)
        return Unexpected(windows_error(source.error(), from.str()));
    if (target.error() != 0)
        return Unexpected(windows_error(target.error(), to.str()));
    if (mode == CopyMode::Overwrite) {
        const auto old = stat(from);
        const auto now = stat(to);
        if (old && now && old->dev == now->dev && old->ino == now->ino)
            return Unexpected(Error(Condition::InvalidArgument,
                                    "source and target are the same file"));
    }
    // The system's copy makes the file that a link at `to` names.
    if (mode == CopyMode::FailIfExists &&
        ::GetFileAttributesW(target.c_str()) != INVALID_FILE_ATTRIBUTES)
        return Unexpected(
            windows_error(ERROR_FILE_EXISTS, from.str(), to.str()));
    if (!::CopyFileExW(
            source.c_str(), target.c_str(), nullptr, nullptr, nullptr,
            mode == CopyMode::FailIfExists ? COPY_FILE_FAIL_IF_EXISTS : 0))
        return Unexpected(
            windows_error(::GetLastError(), from.str(), to.str()));
    return set_mtime_ns(to, system_now_ns());
}

Expected<void, Error> set_permissions(PathView path, std::uint32_t mode) {
    if ((mode & ~PERMISSION_BITS) != 0)
        return Unexpected(
            Error(Condition::InvalidArgument, "mode has a bit above 017777"));
    const auto entry = open_entry(
        path, FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES, Links::Follow);
    if (!entry) return Unexpected(entry.error());
    HANDLE handle = to_system(entry->native_handle());
    FILE_BASIC_INFO info;
    if (!::GetFileInformationByHandleEx(handle, FileBasicInfo, &info,
                                        sizeof(info)))
        return Unexpected(windows_error(::GetLastError(), path.str()));
    // The bit has another meaning for a directory.
    if ((info.FileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0) return {};
    const DWORD wanted =
        (mode & OWNER_WRITE_BIT) != 0
            ? info.FileAttributes & ~DWORD{FILE_ATTRIBUTE_READONLY}
            : info.FileAttributes | FILE_ATTRIBUTE_READONLY;
    if (wanted == info.FileAttributes) return {};
    // A 0 leaves a field as it is.
    info = {};
    info.FileAttributes = wanted != 0 ? wanted : FILE_ATTRIBUTE_NORMAL;
    if (!::SetFileInformationByHandle(handle, FileBasicInfo, &info,
                                      sizeof(info)))
        return Unexpected(windows_error(::GetLastError(), path.str()));
    return {};
}

Expected<void, Error> create_symlink(PathView target, PathView link) {
    Vector<wchar_t> to;
    const DWORD wrong = internal::widen(target.str(), to);
    if (wrong != 0) return Unexpected(windows_error(wrong, target.str()));
    // The system follows no '/' in a stored target.
    std::replace(to.begin(), to.end(), L'/', L'\\');
    const WidePath from(link.str());
    if (from.error() != 0)
        return Unexpected(windows_error(from.error(), link.str()));
    // The link says itself whether it names a directory.
    const auto named = stat(link.parent() / target.str());
    const DWORD kind = named && named->kind == FileKind::Directory
                           ? SYMBOLIC_LINK_FLAG_DIRECTORY
                           : 0;
    if (!::CreateSymbolicLinkW(
            from.c_str(), to.data(),
            kind | SYMBOLIC_LINK_FLAG_ALLOW_UNPRIVILEGED_CREATE))
        return Unexpected(
            windows_error(::GetLastError(), link.str(), target.str()));
    return {};
}

Expected<Path, Error> absolute(PathView path) {
    const StringView text = path.str();
    const std::size_t root = path_detail::root_size(text, HOST_PATH_STYLE);
    // "C:name" starts in the current directory of that drive, and "\\name" at
    // the root of the current drive.
    if (path.is_absolute() && root != 1) return Path(path);
    if (root != 0) {
        const WidePath name(text.substr(0, root));
        if (name.error() != 0)
            return Unexpected(windows_error(name.error(), text));
        auto full = read_text(text, [&](wchar_t* out, DWORD room) {
            return ::GetFullPathNameW(name.c_str(), room, out, nullptr);
        });
        if (!full) return Unexpected(full.error());
        return Path(internal::narrow(full->data(), full->size())).view() /
               text.substr(root);
    }
    auto current = current_path();
    if (!current) return current;
    return current->view() / text;
}

Expected<Path, Error> canonical(PathView path) {
    auto entry = open_entry(path, FILE_READ_ATTRIBUTES, Links::Follow);
    if (!entry) return Unexpected(entry.error());
    auto full = read_text(path.str(), [&](wchar_t* out, DWORD room) {
        return ::GetFinalPathNameByHandleW(to_system(entry->native_handle()),
                                           out, room, VOLUME_NAME_DOS);
    });
    if (!full) return Unexpected(full.error());
    // Without the prefix that WidePath adds where a path needs it.
    const String text = internal::narrow(full->data(), full->size());
    constexpr StringView NETWORK = "\\\\?\\UNC\\";
    constexpr StringView LOCAL = "\\\\?\\";
    if (text.starts_with(NETWORK)) {
        String share("\\\\");
        share.append(StringView(text).substr(NETWORK.size()));
        return Path(std::move(share));
    }
    if (text.starts_with(LOCAL))
        return Path(StringView(text).substr(LOCAL.size()));
    return Path(text);
}

Expected<String, Error> read_file(PathView path) {
    auto file = File::open(path, OpenOptions{});
    if (!file) return Unexpected(file.error());
    const auto size = file->size();
    if (!size) return Unexpected(size.error());
    constexpr std::size_t MORE = 4096;
    String out;
    std::size_t used = 0;
    // One byte more than the size shows the end in the first read.
    out.resize(static_cast<std::size_t>(*size) + 1);
    for (;;) {
        auto* const at = reinterpret_cast<std::uint8_t*>(out.data()) + used;
        auto got =
            file->read_at(used, Span<std::uint8_t>(at, out.size() - used));
        if (!got) return Unexpected(got.error());
        used += *got;
        if (*got == 0) break;
        if (used == out.size()) out.resize(out.size() + MORE);
    }
    out.resize(used);
    return out;
}

Expected<void, Error> write_file(PathView path, StringView data) {
    auto file = File::open(
        path, {.access = Access::Write, .creation = Creation::AlwaysNew});
    if (!file) return Unexpected(file.error());
    return write_all(data, path, [&](std::uint64_t done, ByteView left) {
        return file->write_at(done, left);
    });
}

Expected<void, Error> append_file(PathView path, StringView data) {
    auto file = File::open(
        path, {.access = Access::Append, .creation = Creation::IfNeeded});
    if (!file) return Unexpected(file.error());
    return write_all(data, path, [&](std::uint64_t, ByteView left) {
        return file->append(left);
    });
}

Path temp_directory() {
    auto text = read_text("TMPDIR", [](wchar_t* out, DWORD room) {
        return ::GetEnvironmentVariableW(L"TMPDIR", out, room);
    });
    if (!text)
        text = read_text("temporary directory", [](wchar_t* out, DWORD room) {
            return ::GetTempPathW(room, out);
        });
    if (!text) return Path("C:\\Windows\\Temp");
    return Path(internal::narrow(text->data(), text->size()));
}

Expected<Path, Error> current_path() {
    auto text = read_text("current directory", [](wchar_t* out, DWORD room) {
        return ::GetCurrentDirectoryW(room, out);
    });
    if (!text) return Unexpected(text.error());
    return Path(internal::narrow(text->data(), text->size()));
}

Expected<SpaceInfo, Error> space(PathView path) {
    ULARGE_INTEGER available;
    ULARGE_INTEGER capacity;
    ULARGE_INTEGER free;
    const auto ask = [&](PathView at) -> DWORD {
        const WidePath name(at.str());
        if (name.error() != 0) return name.error();
        return ::GetDiskFreeSpaceExW(name.c_str(), &available, &capacity, &free)
                   ? 0
                   : ::GetLastError();
    };
    DWORD error = ask(path);
    // The call takes only a directory.
    if (error == ERROR_DIRECTORY) {
        const PathView parent = path.parent();
        error = ask(parent.empty() ? PathView(".") : parent);
    }
    if (error != 0) return Unexpected(windows_error(error, path.str()));
    return SpaceInfo{capacity.QuadPart, free.QuadPart, available.QuadPart};
}

Expected<void, Error> resize_file(PathView path, std::uint64_t size) {
    auto file = File::open(path, {.access = Access::Write});
    if (!file) return Unexpected(file.error());
    return file->resize(size);
}

Expected<void, Error> set_mtime_ns(PathView path, std::uint64_t ns) {
    auto entry = open_entry(path, FILE_WRITE_ATTRIBUTES, Links::Follow);
    if (!entry) return Unexpected(entry.error());
    const DWORD error =
        internal::set_mtime(to_system(entry->native_handle()), ns);
    if (error != 0) return Unexpected(windows_error(error, path.str()));
    return {};
}

}  // namespace dftracer::utils::dstd::fs
