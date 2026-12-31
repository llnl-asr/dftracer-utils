// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/dir_internal.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <windows.h>
#include <winternl.h>

#include <cstddef>
#include <cwchar>

namespace dftracer::utils::dstd {

using internal::from_system;
using internal::to_system;
using internal::windows_error;

namespace {

/// One listing in blocks of many entries, so a big directory takes few calls.
struct Listing {
    explicit Listing(HANDLE listed) noexcept : dir(listed) {}

    HANDLE dir;
    /// Null before the first block and after each used one.
    const FILE_FULL_DIR_INFO* next = nullptr;
    bool is_started = false;
    String name;
    alignas(FILE_FULL_DIR_INFO) std::byte block[64 * 1024];
};

bool is_dots(const FILE_FULL_DIR_INFO& entry) noexcept {
    const std::size_t size = entry.FileNameLength / sizeof(wchar_t);
    return size != 0 && size <= 2 &&
           std::wmemcmp(entry.FileName, L"..", size) == 0;
}

/// Opens the directory @p name of the directory @p root.
Expected<Dir, Error> open_below(HANDLE root, StringView name, ULONG options) {
    HANDLE handle = INVALID_HANDLE_VALUE;
    const DWORD error = internal::open_relative(
        root, name,
        {FILE_GENERIC_READ, FILE_OPEN,
         FILE_DIRECTORY_FILE | FILE_OPEN_FOR_BACKUP_INTENT | options},
        handle);
    if (error != 0) return Unexpected(windows_error(error, name));
    return Dir(File::from_native_handle(from_system(handle)));
}

/// @p file as a Dir when it holds a directory and no link to one.
Expected<Dir, Error> as_dir(File file, StringView shown) {
    const auto found = file.stat();
    if (!found) return Unexpected(found.error());
    if (found->kind == fs::FileKind::Directory) return Dir(std::move(file));
    return Unexpected(windows_error(found->kind == fs::FileKind::Symlink
                                        ? ERROR_CANT_RESOLVE_FILENAME
                                        : ERROR_DIRECTORY,
                                    shown));
}

}  // namespace

void internal::close_listing(void* listing) noexcept {
    const UniquePtr<Listing> owner(static_cast<Listing*>(listing));
    (void)::CloseHandle(owner->dir);
}

int internal::next_entry(void* listing, DirEntry& out) {
    Listing& state = *static_cast<Listing*>(listing);
    for (;;) {
        if (state.next == nullptr) {
            const bool is_first = !state.is_started;
            state.is_started = true;
            if (!::GetFileInformationByHandleEx(
                    state.dir,
                    is_first ? FileFullDirectoryRestartInfo
                             : FileFullDirectoryInfo,
                    state.block, sizeof(state.block))) {
                const DWORD error = ::GetLastError();
                // An empty root of a FAT disk has not even "." in it.
                const bool is_end = error == ERROR_NO_MORE_FILES ||
                                    (is_first && error == ERROR_FILE_NOT_FOUND);
                return is_end ? 0 : errno_from_windows(error);
            }
            state.next =
                reinterpret_cast<const FILE_FULL_DIR_INFO*>(state.block);
        }
        const FILE_FULL_DIR_INFO& entry = *state.next;
        state.next = entry.NextEntryOffset == 0
                         ? nullptr
                         : reinterpret_cast<const FILE_FULL_DIR_INFO*>(
                               reinterpret_cast<const std::byte*>(&entry) +
                               entry.NextEntryOffset);
        if (is_dots(entry)) continue;
        const std::size_t units = entry.FileNameLength / sizeof(wchar_t);
        // As narrow, but it keeps the memory of the last name.
        state.name.resize(units * 3);
        state.name.resize(static_cast<std::size_t>(::WideCharToMultiByte(
            CP_UTF8, 0, entry.FileName, static_cast<int>(units),
            state.name.data(), static_cast<int>(state.name.size()), nullptr,
            nullptr)));
        // This field has the tag of a reparse point.
        out = {state.name, kind_of(entry.FileAttributes, entry.EaSize)};
        return 0;
    }
}

Expected<Dir, Error> internal::open_dir_nofollow(PathView path) {
    const WidePath name(path.str());
    if (name.error() != 0)
        return Unexpected(windows_error(name.error(), path.str()));
    HANDLE handle = ::CreateFileW(
        name.c_str(), FILE_GENERIC_READ, SHARE_ALL, nullptr, OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (handle == INVALID_HANDLE_VALUE)
        return Unexpected(windows_error(::GetLastError(), path.str()));
    return as_dir(File::from_native_handle(from_system(handle)), path.str());
}

Expected<File, Error> internal::open_file_nofollow(const Dir& dir,
                                                   StringView name) {
    auto file =
        open_entry(to_system(dir.native_handle()), name, FILE_GENERIC_READ);
    if (!file) return file;
    const auto stat = file->stat();
    if (!stat) return Unexpected(stat.error());
    if (stat->kind == fs::FileKind::Symlink)
        return Unexpected(windows_error(ERROR_CANT_ACCESS_FILE, name));
    return file;
}

Expected<Dir, Error> Dir::open(PathView path) {
    auto file = File::open(path, OpenOptions{});
    if (!file) return Unexpected(file.error());
    return as_dir(std::move(*file), path.str());
}

Expected<Dir, Error> Dir::open_handle(NativeHandle handle) {
    return open_below(to_system(handle), ".", 0);
}

Expected<fs::FileStat, Error> Dir::stat(StringView name) const {
    HANDLE handle = INVALID_HANDLE_VALUE;
    const DWORD error =
        internal::open_relative(to_system(native_handle()), name,
                                {FILE_READ_ATTRIBUTES | SYNCHRONIZE, FILE_OPEN,
                                 FILE_OPEN_FOR_BACKUP_INTENT},
                                handle);
    if (error != 0) return Unexpected(windows_error(error, name));
    const File entry = File::from_native_handle(from_system(handle));
    return internal::stat_handle(handle, name);
}

Expected<Dir, Error> Dir::open_dir(StringView name) const {
    return open_below(to_system(native_handle()), name, 0);
}

Expected<Dir, Error> Dir::open_dir_nofollow(StringView name) const {
    auto dir =
        open_below(to_system(native_handle()), name, FILE_OPEN_REPARSE_POINT);
    if (!dir) return dir;
    return as_dir(std::move(dir->file_), name);
}

Expected<bool, Error> Dir::make_dir(StringView name, int /*mode*/) const {
    HANDLE handle = INVALID_HANDLE_VALUE;
    const DWORD error = internal::open_relative(
        to_system(native_handle()), name,
        {FILE_READ_ATTRIBUTES | SYNCHRONIZE, FILE_CREATE, FILE_DIRECTORY_FILE},
        handle);
    if (error == 0) {
        (void)::CloseHandle(handle);
        return true;
    }
    if (error == ERROR_ALREADY_EXISTS || error == ERROR_FILE_EXISTS)
        return false;
    return Unexpected(windows_error(error, name));
}

namespace {

Expected<bool, Error> move_entry(HANDLE from, StringView name, HANDLE to,
                                 StringView to_name, bool replace) {
    const auto entry = internal::open_entry(from, name, DELETE);
    if (!entry) return Unexpected(entry.error());
    const DWORD error = internal::rename_open(to_system(entry->native_handle()),
                                              to, to_name, replace);
    if (error == 0) return true;
    if (!replace &&
        (error == ERROR_ALREADY_EXISTS || error == ERROR_FILE_EXISTS))
        return false;
    return Unexpected(windows_error(error, name, to_name));
}

}  // namespace

Expected<void, Error> Dir::rename(StringView name, const Dir& to,
                                  StringView to_name) const {
    auto moved =
        move_entry(to_system(native_handle()), name,
                   to_system(to.native_handle()), to_name, /*replace=*/true);
    if (!moved.has_value()) return Unexpected(moved.error());
    return {};
}

Expected<bool, Error> Dir::rename_no_replace(StringView name, const Dir& to,
                                             StringView to_name) const {
    return move_entry(to_system(native_handle()), name,
                      to_system(to.native_handle()), to_name,
                      /*replace=*/false);
}

Expected<bool, Error> Dir::link(StringView name, const Dir& to,
                                StringView to_name) const {
    const auto entry = internal::open_entry(to_system(native_handle()), name,
                                            FILE_WRITE_ATTRIBUTES);
    if (!entry) return Unexpected(entry.error());
    const DWORD error =
        internal::link_open(to_system(entry->native_handle()),
                            to_system(to.native_handle()), to_name);
    switch (error) {
        case 0:
            return true;
        case ERROR_ALREADY_EXISTS:
        case ERROR_FILE_EXISTS:
            return false;
        case ERROR_INVALID_FUNCTION:
        case ERROR_NOT_SUPPORTED:
        case ERROR_NOT_SAME_DEVICE:
        case ERROR_TOO_MANY_LINKS:
            return Unexpected(
                Error(Condition::Unsupported,
                      internal::make_message(name, to_name,
                                             "the file system cannot link the "
                                             "file")));
        default:
            return Unexpected(windows_error(error, name, to_name));
    }
}

Expected<bool, Error> Dir::remove_dir(StringView name) const {
    const auto entry = internal::open_entry(to_system(native_handle()), name,
                                            DELETE | FILE_READ_ATTRIBUTES);
    if (!entry) return Unexpected(entry.error());
    const auto found = entry->stat();
    if (!found) return Unexpected(found.error());
    const DWORD error =
        found->kind == fs::FileKind::Directory
            ? internal::remove_open(to_system(entry->native_handle()))
            : ERROR_DIRECTORY;
    if (error == 0) return true;
    if (error == ERROR_DIR_NOT_EMPTY) return false;
    return Unexpected(windows_error(error, name));
}

Expected<DirEntries, Error> Dir::entries() const {
    HANDLE handle = INVALID_HANDLE_VALUE;
    // A listing keeps its place in the handle, so it takes one of its own.
    const DWORD error = internal::open_relative(
        to_system(native_handle()), ".",
        {FILE_LIST_DIRECTORY | SYNCHRONIZE, FILE_OPEN,
         FILE_DIRECTORY_FILE | FILE_OPEN_FOR_BACKUP_INTENT |
             FILE_SYNCHRONOUS_IO_NONALERT},
        handle);
    if (error != 0) return Unexpected(windows_error(error, "list directory"));
    return DirEntries(make_unique<Listing>(handle).release());
}

}  // namespace dftracer::utils::dstd
