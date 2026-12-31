// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/file_probe.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <windows.h>
#include <winioctl.h>
#include <winternl.h>

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <limits>

namespace dftracer::utils::dstd {

using internal::to_system;
using internal::windows_error;

namespace {

constexpr std::uint64_t MAX_OFFSET =
    static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());

// A lock here stops the reads and writes of others, so it covers one byte that
// no file has.
constexpr std::uint64_t LOCK_OFFSET = MAX_OFFSET - 1;

constexpr std::uint32_t DIRECT_DEFAULT_ALIGN = 4096;

constexpr std::uint32_t OWNER_WRITE_BIT = 0200;

Error too_far(StringView what) {
    return Error(
        Condition::InvalidArgument,
        internal::make_message(what, {}, "offset past the largest file"));
}

bool is_past_end(std::uint64_t offset, std::uint64_t length) noexcept {
    return offset > MAX_OFFSET || length > MAX_OFFSET - offset;
}

// The event that the blocking calls of this thread wait on. This part has no
// destructor, so a call that runs while the thread or the process ends can
// still read it.
struct EventCache {
    HANDLE event = nullptr;
    bool is_closed = false;
};
constinit thread_local EventCache t_cache;

struct EventCloser {
    ~EventCloser() {
        (void)::CloseHandle(t_cache.event);
        t_cache = {nullptr, true};
    }
};

/// What one blocking call waits on.
class CallEvent {
   public:
    CallEvent() noexcept : event_(t_cache.event) {
        if (event_ != nullptr) return;
        event_ = ::CreateEventW(nullptr, TRUE, FALSE, nullptr);
        if (event_ == nullptr || t_cache.is_closed) return;
        t_cache.event = event_;
        thread_local const EventCloser t_closer;
        (void)t_closer;
    }
    CallEvent(const CallEvent&) = delete;
    CallEvent& operator=(const CallEvent&) = delete;
    ~CallEvent() {
        if (event_ != nullptr && t_cache.is_closed) (void)::CloseHandle(event_);
    }
    HANDLE get() const noexcept { return event_; }

   private:
    HANDLE event_;
};

/// Runs one overlapped call and waits for it. @p start gives the BOOL of the
/// call. Returns 0 or a GetLastError code.
template <class Start>
DWORD run_blocking(HANDLE file, std::uint64_t offset, DWORD& moved,
                   Start start) {
    const CallEvent event;
    if (event.get() == nullptr) return ::GetLastError();
    OVERLAPPED request{};
    request.Offset = static_cast<DWORD>(offset);
    request.OffsetHigh = static_cast<DWORD>(offset >> 32);
    // The low bit keeps the completion out of the port of the I/O backend.
    request.hEvent = reinterpret_cast<HANDLE>(
        reinterpret_cast<std::uintptr_t>(event.get()) | std::uintptr_t{1});
    if (!start(&request)) {
        const DWORD error = ::GetLastError();
        if (error != ERROR_IO_PENDING) return error;
        // Asked only here, as it would slow each read of cached data. A pipe
        // has no offsets, and its peer may never act.
        if (!internal::has_offsets(internal::from_system(file))) {
            (void)::CancelIoEx(file, &request);
            return ::GetOverlappedResult(file, &request, &moved, TRUE)
                       ? 0
                       : ERROR_SEEK_ON_DEVICE;
        }
    }
    if (!::GetOverlappedResult(file, &request, &moved, TRUE))
        return ::GetLastError();
    return 0;
}

Expected<std::size_t, Error> read_piece(HANDLE file, std::uint64_t offset,
                                        Span<std::uint8_t> out) {
    if (is_past_end(offset, out.size())) return Unexpected(too_far("read"));
    const auto size =
        static_cast<DWORD>(std::min(out.size(), File::MAX_IO_BYTES));
    DWORD moved = 0;
    const DWORD error =
        run_blocking(file, offset, moved, [&](OVERLAPPED* request) {
            return ::ReadFile(file, out.data(), size, nullptr, request);
        });
    if (error == ERROR_HANDLE_EOF || error == ERROR_BROKEN_PIPE)
        return std::size_t{0};
    if (error != 0) return Unexpected(windows_error(error, "read"));
    return static_cast<std::size_t>(moved);
}

Expected<std::size_t, Error> write_piece(HANDLE file, std::uint64_t offset,
                                         ByteView data) {
    const std::size_t wanted = std::min(data.size(), File::MAX_IO_BYTES);
    if (!detail::take_disk_room(wanted))
        return Unexpected(windows_error(ERROR_DISK_FULL, "write"));
    const std::int64_t allowed = detail::probed(
        detail::FileCall::Write, wanted,
        [](std::size_t size) { return static_cast<std::int64_t>(size); });
    if (allowed < 0 && errno == EINTR) return write_piece(file, offset, data);
    if (allowed < 0) return Unexpected(internal::errno_error(errno, "write"));
    const auto size = static_cast<DWORD>(allowed);
    DWORD moved = 0;
    const DWORD error =
        run_blocking(file, offset, moved, [&](OVERLAPPED* request) {
            return ::WriteFile(file, data.data(), size, nullptr, request);
        });
    if (error != 0) return Unexpected(windows_error(error, "write"));
    return static_cast<std::size_t>(moved);
}

/// Calls @p move(offset, piece) for each piece until one comes up short. An
/// error after the first moved byte shows in the next call.
template <class Piece, class Move>
Expected<std::size_t, Error> move_pieces(std::uint64_t offset,
                                         Span<const Piece> pieces, Move move) {
    std::size_t total = 0;
    const std::size_t count =
        std::min(pieces.size(), File::MAX_VECTORED_BUFFERS);
    for (std::size_t i = 0; i < count && total < File::MAX_IO_BYTES; ++i) {
        if (pieces[i].empty()) continue;
        const Piece piece = pieces[i].subspan(
            0, std::min(pieces[i].size(), File::MAX_IO_BYTES - total));
        auto moved = move(offset + total, piece);
        if (!moved) {
            if (total == 0) return moved;
            break;
        }
        total += *moved;
        if (*moved < piece.size()) break;
    }
    return total;
}

struct OpenWords {
    ACCESS_MASK access;
    DWORD creation;
    ULONG disposition;
    DWORD attributes;
};

OpenWords open_words(const OpenOptions& options) noexcept {
    OpenWords words{};
    switch (options.access) {
        case Access::Read:
            words.access = FILE_GENERIC_READ;
            break;
        case Access::Write:
            words.access = FILE_GENERIC_WRITE | FILE_READ_ATTRIBUTES;
            break;
        case Access::ReadWrite:
            words.access = FILE_GENERIC_READ | FILE_GENERIC_WRITE;
            break;
        case Access::Append:
            words.access = FILE_APPEND_DATA | FILE_WRITE_ATTRIBUTES |
                           FILE_READ_ATTRIBUTES | SYNCHRONIZE;
            break;
    }
    switch (options.creation) {
        case Creation::OpenExisting:
        case Creation::TruncateExisting:
            words.creation = OPEN_EXISTING;
            words.disposition = FILE_OPEN;
            break;
        case Creation::IfNeeded:
        case Creation::AlwaysNew:
            words.creation = OPEN_ALWAYS;
            words.disposition = FILE_OPEN_IF;
            break;
        case Creation::OnlyIfNew:
            words.creation = CREATE_NEW;
            words.disposition = FILE_CREATE;
            break;
    }
    words.attributes = (options.mode & OWNER_WRITE_BIT) != 0
                           ? FILE_ATTRIBUTE_NORMAL
                           : FILE_ATTRIBUTE_READONLY;
    return words;
}

/// Cuts a file that was just opened to 0 bytes when @p options ask for it. The
/// call that opens and cuts at once refuses a hidden file and an append handle.
Expected<File, Error> cut_if_asked(File file, const OpenOptions& options,
                                   StringView name) {
    if (options.creation != Creation::TruncateExisting &&
        options.creation != Creation::AlwaysNew)
        return file;
    File writer;
    if (options.access == Access::Append) {
        HANDLE handle =
            ::ReOpenFile(to_system(file.native_handle()), GENERIC_WRITE,
                         internal::SHARE_ALL, FILE_FLAG_OVERLAPPED);
        if (handle == INVALID_HANDLE_VALUE)
            return Unexpected(windows_error(::GetLastError(), name));
        writer = File::from_native_handle(internal::from_system(handle));
    }
    auto cut = (writer.is_open() ? writer : file).resize(0);
    if (!cut) return Unexpected(cut.error());
    return file;
}

}  // namespace

void internal::drop_handle(NativeHandle handle) noexcept {
    (void)::CloseHandle(to_system(handle));
}

Expected<int, Error> File::native_open_flags(OpenOptions options) {
    if (options.creation != Creation::OpenExisting &&
        options.access == Access::Read) {
        return Unexpected(Error(Condition::InvalidArgument,
                                "open: creating or truncating needs write"));
    }
    return 0;
}

// Overlapped, because a handle without the flag runs one request at a time.
// The backup flag is what opens a directory, which takes no write.
Expected<File, Error> File::open(PathView path, OpenOptions options) {
    const auto flags = native_open_flags(options);
    if (!flags) return Unexpected(flags.error());
    const internal::WidePath name(path.str());
    if (name.error() != 0)
        return Unexpected(windows_error(name.error(), path.str()));
    const OpenWords words = open_words(options);
    DWORD open_flags = FILE_FLAG_OVERLAPPED;
    if (options.access == Access::Read)
        open_flags |= FILE_FLAG_BACKUP_SEMANTICS;
    if (options.caching == Caching::Bypass)
        open_flags |= FILE_FLAG_NO_BUFFERING;
    HANDLE handle =
        ::CreateFileW(name.c_str(), words.access, internal::SHARE_ALL, nullptr,
                      words.creation, words.attributes | open_flags, nullptr);
    if (handle == INVALID_HANDLE_VALUE) {
        DWORD error = ::GetLastError();
        if (error == ERROR_ACCESS_DENIED && options.access != Access::Read) {
            const DWORD found = ::GetFileAttributesW(name.c_str());
            if (found != INVALID_FILE_ATTRIBUTES &&
                (found & FILE_ATTRIBUTE_DIRECTORY) != 0)
                error = ERROR_DIRECTORY_NOT_SUPPORTED;
            // A caller can read it there.
            ::SetLastError(error);
        }
        if (options.caching == Caching::Bypass &&
            error == ERROR_INVALID_PARAMETER) {
            return Unexpected(internal::direct_refused(path.str()));
        }
        return Unexpected(windows_error(error, path.str()));
    }
    const bool is_new = words.creation == OPEN_ALWAYS &&
                        ::GetLastError() != ERROR_ALREADY_EXISTS;
    File file(internal::from_system(handle));
    if (is_new) return file;
    return cut_if_asked(std::move(file), options, path.str());
}

Expected<File, Error> File::open_at(const File& dir, StringView name,
                                    OpenOptions options) {
    if (options.caching == Caching::Bypass) {
        return Unexpected(Error(Condition::Unsupported,
                                "open_at: no cache bypass relative to a "
                                "directory"));
    }
    const auto flags = native_open_flags(options);
    if (!flags) return Unexpected(flags.error());
    const OpenWords words = open_words(options);
    HANDLE handle = INVALID_HANDLE_VALUE;
    bool is_new = false;
    const DWORD error = internal::open_relative(
        to_system(dir.handle_), name,
        {words.access, words.disposition,
         options.access == Access::Read ? ULONG{FILE_OPEN_FOR_BACKUP_INTENT}
                                        : ULONG{FILE_NON_DIRECTORY_FILE},
         words.attributes},
        handle, &is_new);
    if (error != 0) return Unexpected(windows_error(error, name));
    File file(internal::from_system(handle));
    if (is_new) return file;
    return cut_if_asked(std::move(file), options, name);
}

std::uint32_t File::direct_alignment(PathView path) {
    auto file = open(path, OpenOptions{});
    FILE_STORAGE_INFO info{};
    if (!file ||
        !::GetFileInformationByHandleEx(to_system(file->handle_),
                                        FileStorageInfo, &info, sizeof(info)))
        return DIRECT_DEFAULT_ALIGN;
    return std::max<std::uint32_t>(
        info.FileSystemEffectivePhysicalBytesPerSectorForAtomicity,
        DIRECT_DEFAULT_ALIGN);
}

Expected<void, Error> File::close() noexcept {
    if (!is_open()) return {};
    HANDLE handle = to_system(handle_);
    handle_ = INVALID_HANDLE;
    if (!::CloseHandle(handle))
        return Unexpected(windows_error(::GetLastError(), "close"));
    if (detail::probed(detail::FileCall::Close, 0,
                       [](std::size_t) { return 0; }) < 0 &&
        errno != EINTR)
        return Unexpected(internal::errno_error(errno, "close"));
    return {};
}

Expected<std::size_t, Error> File::read_at(std::uint64_t offset,
                                           Span<std::uint8_t> out) const {
    return read_piece(to_system(handle_), offset, out);
}

Expected<std::size_t, Error> File::write_at(std::uint64_t offset,
                                            ByteView data) const {
    if (is_past_end(offset, data.size())) return Unexpected(too_far("write"));
    return write_piece(to_system(handle_), offset, data);
}

Expected<std::size_t, Error> File::read_vectored_at(
    std::uint64_t offset, Span<const Span<std::uint8_t>> buffers) const {
    return move_pieces(offset, buffers,
                       [&](std::uint64_t at, Span<std::uint8_t> piece) {
                           return read_at(at, piece);
                       });
}

Expected<std::size_t, Error> File::write_vectored_at(
    std::uint64_t offset, Span<const ByteView> data) const {
    return move_pieces(offset, data, [&](std::uint64_t at, ByteView piece) {
        return write_at(at, piece);
    });
}

Expected<std::size_t, Error> File::append(ByteView data) const {
    // This offset is the end of the file, taken as part of the write.
    constexpr std::uint64_t AT_THE_END = ~std::uint64_t{0};
    return write_piece(to_system(handle_), AT_THE_END, data);
}

Expected<fs::FileStat, Error> File::stat_of(NativeHandle handle) {
    return internal::stat_handle(to_system(handle), "stat");
}

Expected<fs::FileStat, Error> File::stat_at(StringView name) const {
    auto entry =
        internal::open_entry(to_system(handle_), name, FILE_READ_ATTRIBUTES);
    if (!entry) return Unexpected(entry.error());
    return internal::stat_handle(to_system(entry->handle_), name);
}

Expected<std::uint64_t, Error> File::link_count() const {
    FILE_STANDARD_INFO info;
    if (!::GetFileInformationByHandleEx(to_system(handle_), FileStandardInfo,
                                        &info, sizeof(info)))
        return Unexpected(windows_error(::GetLastError(), "link count"));
    return info.DeletePending ? 0 : std::uint64_t{info.NumberOfLinks};
}

Expected<void, Error> File::remove_at(StringView name) const {
    auto entry = internal::open_entry(to_system(handle_), name,
                                      DELETE | FILE_READ_ATTRIBUTES);
    if (!entry) return Unexpected(entry.error());
    const auto found = entry->stat();
    if (!found) return Unexpected(found.error());
    const DWORD error = found->kind == fs::FileKind::Directory
                            ? ERROR_DIRECTORY_NOT_SUPPORTED
                            : internal::remove_open(to_system(entry->handle_));
    if (error != 0) return Unexpected(windows_error(error, name));
    return {};
}

Expected<void, Error> File::rename_at(StringView from, StringView to) const {
    auto entry = internal::open_entry(to_system(handle_), from, DELETE);
    if (!entry) return Unexpected(entry.error());
    const DWORD error = internal::rename_open(
        to_system(entry->handle_), to_system(handle_), to, /*replace=*/true);
    if (error != 0) return Unexpected(windows_error(error, from, to));
    return {};
}

// The system reads ahead on its own and takes no hint for an open file.
Expected<void, Error> File::advise(Advice, std::uint64_t offset,
                                   std::uint64_t length) const {
    if (is_past_end(offset, length)) return Unexpected(too_far("advise"));
    return {};
}

// The system's call sets the allocation of the whole file and cuts the file
// there, so it would lose what another writer appends at the same time.
Expected<void, Error> File::preallocate(std::uint64_t offset,
                                        std::uint64_t length) const {
    if (is_past_end(offset, length)) return Unexpected(too_far("preallocate"));
    return Unexpected(windows_error(ERROR_NOT_SUPPORTED, "preallocate"));
}

Expected<void, Error> File::punch_hole(std::uint64_t offset,
                                       std::uint64_t length) const {
    if (is_past_end(offset, length)) return Unexpected(too_far("punch hole"));
    if (length == 0) return {};
    HANDLE file = to_system(handle_);
    FILE_ZERO_DATA_INFORMATION range;
    range.FileOffset.QuadPart = static_cast<std::int64_t>(offset);
    range.BeyondFinalZero.QuadPart = static_cast<std::int64_t>(offset + length);
    DWORD moved = 0;
    DWORD error = run_blocking(file, 0, moved, [&](OVERLAPPED* request) {
        return ::DeviceIoControl(file, FSCTL_SET_SPARSE, nullptr, 0, nullptr, 0,
                                 nullptr, request);
    });
    if (error == 0)
        error = run_blocking(file, 0, moved, [&](OVERLAPPED* request) {
            return ::DeviceIoControl(file, FSCTL_SET_ZERO_DATA, &range,
                                     sizeof(range), nullptr, 0, nullptr,
                                     request);
        });
    if (error != 0) return Unexpected(windows_error(error, "punch hole"));
    return {};
}

namespace {

/// Returns 0, also when there is no lock, or a GetLastError code.
DWORD unlock_file(HANDLE file) {
    DWORD moved = 0;
    const DWORD error =
        run_blocking(file, LOCK_OFFSET, moved, [&](OVERLAPPED* request) {
            return ::UnlockFileEx(file, 0, 1, 0, request);
        });
    return error == ERROR_NOT_LOCKED ? 0 : error;
}

/// Takes the lock with LockFileEx's @p flags. As flock does, a second lock of
/// the same file gives up the first.
DWORD lock_file(HANDLE file, DWORD flags) {
    const DWORD error = unlock_file(file);
    if (error != 0) return error;
    DWORD moved = 0;
    return run_blocking(file, LOCK_OFFSET, moved, [&](OVERLAPPED* request) {
        return ::LockFileEx(file, flags, 0, 1, 0, request);
    });
}

Expected<bool, Error> try_lock_file(HANDLE file, DWORD flags) {
    const DWORD error = lock_file(file, flags | LOCKFILE_FAIL_IMMEDIATELY);
    if (error == ERROR_LOCK_VIOLATION) return false;
    if (error != 0) return Unexpected(windows_error(error, "lock"));
    return true;
}

}  // namespace

Expected<bool, Error> File::try_lock() const {
    return try_lock_file(to_system(handle_), LOCKFILE_EXCLUSIVE_LOCK);
}

Expected<bool, Error> File::try_lock_shared() const {
    return try_lock_file(to_system(handle_), 0);
}

Expected<void, Error> File::lock() const {
    const DWORD error = lock_file(to_system(handle_), LOCKFILE_EXCLUSIVE_LOCK);
    if (error != 0) return Unexpected(windows_error(error, "lock"));
    return {};
}

Expected<void, Error> File::unlock() const {
    const DWORD error = unlock_file(to_system(handle_));
    if (error != 0) return Unexpected(windows_error(error, "unlock"));
    return {};
}

Expected<std::uint64_t, Error> File::size() const {
    LARGE_INTEGER size;
    if (!::GetFileSizeEx(to_system(handle_), &size))
        return Unexpected(windows_error(::GetLastError(), "size"));
    return static_cast<std::uint64_t>(size.QuadPart);
}

Expected<void, Error> File::resize(std::uint64_t size) const {
    if (size > MAX_OFFSET) return Unexpected(too_far("resize"));
    FILE_END_OF_FILE_INFO end;
    end.EndOfFile.QuadPart = static_cast<std::int64_t>(size);
    if (!::SetFileInformationByHandle(to_system(handle_), FileEndOfFileInfo,
                                      &end, sizeof(end)))
        return Unexpected(windows_error(::GetLastError(), "resize"));
    return {};
}

Expected<void, Error> File::touch() const {
    const std::uint64_t now = system_now_ns();
    DWORD error = internal::set_mtime(to_system(handle_), now);
    if (error == ERROR_ACCESS_DENIED) {
        // A file that is open for reads only.
        HANDLE writer =
            ::ReOpenFile(to_system(handle_), FILE_WRITE_ATTRIBUTES,
                         internal::SHARE_ALL, FILE_FLAG_BACKUP_SEMANTICS);
        error = writer == INVALID_HANDLE_VALUE
                    ? ::GetLastError()
                    : internal::set_mtime(writer, now);
        if (writer != INVALID_HANDLE_VALUE) (void)::CloseHandle(writer);
    }
    if (error != 0) return Unexpected(windows_error(error, "touch"));
    return {};
}

Expected<void, Error> File::sync(SyncMode) const {
    if (::FlushFileBuffers(to_system(handle_))) return {};
    DWORD error = ::GetLastError();
    if (error == ERROR_ACCESS_DENIED) {
        // The flush needs write access, which a directory opened to be read
        // does not have, and ReOpenFile opens no directory.
        HANDLE writer = INVALID_HANDLE_VALUE;
        error = internal::open_relative(
            to_system(handle_), ".",
            {FILE_GENERIC_WRITE, FILE_OPEN, FILE_OPEN_FOR_BACKUP_INTENT},
            writer);
        if (error == 0) {
            error = ::FlushFileBuffers(writer) ? 0 : ::GetLastError();
            (void)::CloseHandle(writer);
        }
    }
    if (error != 0) return Unexpected(windows_error(error, "sync"));
    return {};
}

}  // namespace dftracer::utils::dstd
