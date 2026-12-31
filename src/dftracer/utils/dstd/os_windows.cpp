// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file_probe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <io.h>
#include <sys/stat.h>
#include <windows.h>
#include <winternl.h>

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iterator>
#include <limits>
#include <mutex>
#include <utility>

namespace dftracer::utils::dstd::internal {

namespace {

constexpr std::size_t PREFIX_FROM = 240;  // a new folder needs room for a file

bool is_separator(wchar_t c) noexcept { return c == L'\\' || c == L'/'; }

/// A name that NtCreateFile takes: only it knows no '/' and no ".", and an
/// empty name is the directory itself.
DWORD widen_relative(StringView name, Vector<wchar_t>& out) {
    if (name.empty()) return ERROR_FILE_NOT_FOUND;
    if (name == ".") name = {};
    const DWORD error = widen(name, out);
    if (error == 0) std::replace(out.begin(), out.end(), L'/', L'\\');
    return error;
}

/// Turns the ASCII @p name into what widen_relative gives, with no allocation.
/// Gives false for another name, for one that is long and for an empty one.
bool widen_short(StringView name, Span<wchar_t> out) noexcept {
    if (name.empty() || name == "." || name.size() > out.size()) return false;
    for (std::size_t i = 0; i < name.size(); ++i) {
        const char c = name[i];
        if (c <= 0) return false;
        out[i] = c == '/' ? L'\\' : static_cast<wchar_t>(c);
    }
    return true;
}

/// The file system does not know the flags of a newer call.
bool is_unknown_call(DWORD error) noexcept {
    return error == ERROR_INVALID_PARAMETER || error == ERROR_NOT_SUPPORTED ||
           error == ERROR_INVALID_FUNCTION;
}

using SetInformation = NTSTATUS(NTAPI*)(HANDLE, PIO_STATUS_BLOCK, PVOID, ULONG,
                                        ULONG);

// No header of the SDK declares it.
SetInformation set_information() noexcept {
    static const auto call = reinterpret_cast<SetInformation>(
        reinterpret_cast<void*>(::GetProcAddress(
            ::GetModuleHandleW(L"ntdll.dll"), "NtSetInformationFile")));
    return call;
}

/// The mode bits a Unix program expects: Windows keeps only "read only".
std::uint32_t mode_of(fs::FileKind kind, DWORD attributes) noexcept {
    constexpr std::uint32_t LINK_TYPE = 0120000;
    if (kind == fs::FileKind::Directory) return _S_IFDIR | 0755;
    if (kind == fs::FileKind::Symlink) return LINK_TYPE | 0777;
    return _S_IFREG |
           ((attributes & FILE_ATTRIBUTE_READONLY) != 0 ? 0444 : 0644);
}

/// The name a rename or a hard link gives, as the system takes it for both: in
/// the directory @p root, or a path when it is null.
class NewName {
   public:
    NewName(HANDLE root, StringView name) {
        Vector<wchar_t> relative;
        const WidePath path(root == nullptr ? name : StringView());
        const wchar_t* text = path.c_str();
        std::size_t units = path.size();
        error_ = path.error();
        if (root != nullptr) {
            error_ = widen_relative(name, relative);
            text = relative.data();
            units = relative.size() - 1;
        }
        if (error_ != 0) return;
        const std::size_t bytes = units * sizeof(wchar_t);
        size_ = static_cast<DWORD>(sizeof(FILE_RENAME_INFO) + bytes);
        storage_.resize(size_ / sizeof(std::uint64_t) + 1);
        info()->RootDirectory = root;
        info()->FileNameLength = static_cast<DWORD>(bytes);
        std::memcpy(info()->FileName, text, bytes);
    }

    DWORD error() const noexcept { return error_; }
    FILE_RENAME_INFO* info() noexcept {
        return reinterpret_cast<FILE_RENAME_INFO*>(storage_.data());
    }
    DWORD size() const noexcept { return size_; }

    /// Gives the name to the open @p entry with the call of the driver, because
    /// SetFileInformationByHandle refuses a name relative to a directory.
    DWORD set(HANDLE entry, ULONG information) noexcept {
        if (set_information() == nullptr) return ERROR_CALL_NOT_IMPLEMENTED;
        IO_STATUS_BLOCK status;
        const NTSTATUS result =
            set_information()(entry, &status, info(), size_, information);
        return result < 0 ? ::RtlNtStatusToDosError(result) : 0;
    }

   private:
    Vector<std::uint64_t> storage_;
    DWORD size_ = 0;
    DWORD error_ = 0;
};

std::uint64_t join(DWORD high, DWORD low) noexcept {
    return static_cast<std::uint64_t>(high) << 32 | low;
}

/// STATUS_DELETE_PENDING of ntstatus.h, which redefines names of windows.h.
constexpr NTSTATUS DELETE_PENDING = static_cast<NTSTATUS>(0xC0000056);
/// STATUS_FILE_IS_A_DIRECTORY.
constexpr NTSTATUS IS_A_DIRECTORY = static_cast<NTSTATUS>(0xC00000BA);

/// 1970 in steps of 100 ns since 1601.
constexpr std::uint64_t UNIX_EPOCH = 116444736000000000ULL;

std::uint64_t unix_ns(const FILETIME& time) noexcept {
    const std::uint64_t steps = join(time.dwHighDateTime, time.dwLowDateTime);
    return steps > UNIX_EPOCH ? (steps - UNIX_EPOCH) * 100 : 0;
}

}  // namespace

fs::FileKind kind_of(DWORD attributes, DWORD reparse_tag) noexcept {
    if ((attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 &&
        (reparse_tag == IO_REPARSE_TAG_SYMLINK ||
         reparse_tag == IO_REPARSE_TAG_MOUNT_POINT))
        return fs::FileKind::Symlink;
    return (attributes & FILE_ATTRIBUTE_DIRECTORY) != 0
               ? fs::FileKind::Directory
               : fs::FileKind::File;
}

HANDLE descriptor_handle(int fd) noexcept {
    if (fd < 0) return INVALID_HANDLE_VALUE;
    const auto before = ::_set_thread_local_invalid_parameter_handler(
        [](const wchar_t*, const wchar_t*, const wchar_t*, unsigned,
           std::uintptr_t) {});
    const std::intptr_t handle = ::_get_osfhandle(fd);
    (void)::_set_thread_local_invalid_parameter_handler(before);
    constexpr std::intptr_t NO_STREAM = -2;
    return handle == NO_STREAM ? INVALID_HANDLE_VALUE
                               : reinterpret_cast<HANDLE>(handle);
}

DWORD widen(StringView text, Vector<wchar_t>& out) {
    if (text.find('\0') != StringView::npos) return ERROR_INVALID_PARAMETER;
    if (text.size() > INT_MAX) return ERROR_FILENAME_EXCED_RANGE;
    // UTF-16 never has more units than UTF-8 has bytes.
    out.resize(text.size() + 1);
    if (text.empty()) {
        out[0] = L'\0';
        return 0;
    }
    const int size =
        ::MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, text.data(),
                              static_cast<int>(text.size()), out.data(),
                              static_cast<int>(out.size()));
    if (size == 0) return ::GetLastError();
    out[static_cast<std::size_t>(size)] = L'\0';
    out.resize(static_cast<std::size_t>(size) + 1);
    return 0;
}

int errno_from_windows(DWORD error) noexcept {
    switch (error) {
        case 0:
            return 0;
        case ERROR_FILE_NOT_FOUND:
        case ERROR_PATH_NOT_FOUND:
        case ERROR_INVALID_DRIVE:
        case ERROR_INVALID_NAME:
        case ERROR_BAD_PATHNAME:
        case ERROR_BAD_NETPATH:
        case ERROR_BAD_NET_NAME:
        case ERROR_DELETE_PENDING:
            return ENOENT;
        case ERROR_ACCESS_DENIED:
            return EACCES;
        case ERROR_PRIVILEGE_NOT_HELD:
            return EPERM;
        case ERROR_SHARING_VIOLATION:
        case ERROR_LOCK_VIOLATION:
        case ERROR_USER_MAPPED_FILE:
        case ERROR_BUSY:
            return EBUSY;
        case ERROR_FILE_EXISTS:
        case ERROR_ALREADY_EXISTS:
            return EEXIST;
        case ERROR_DIR_NOT_EMPTY:
            return ENOTEMPTY;
        case ERROR_DIRECTORY:
            return ENOTDIR;
        case ERROR_DIRECTORY_NOT_SUPPORTED:
            return EISDIR;
        case ERROR_CANT_RESOLVE_FILENAME:
            return ELOOP;
        case ERROR_FILENAME_EXCED_RANGE:
            return ENAMETOOLONG;
        case ERROR_NOT_SAME_DEVICE:
            return EXDEV;
        case ERROR_TOO_MANY_LINKS:
            return EMLINK;
        case ERROR_WRITE_PROTECT:
            return EROFS;
        case ERROR_DISK_FULL:
        case ERROR_HANDLE_DISK_FULL:
        case ERROR_DISK_QUOTA_EXCEEDED:
            return ENOSPC;
        case ERROR_FILE_TOO_LARGE:
            return EFBIG;
        case ERROR_SEEK_ON_DEVICE:
            return ESPIPE;
        case ERROR_TOO_MANY_OPEN_FILES:
            return EMFILE;
        case ERROR_NOT_ENOUGH_MEMORY:
        case ERROR_OUTOFMEMORY:
        case ERROR_NO_SYSTEM_RESOURCES:
        case ERROR_COMMITMENT_LIMIT:
        case ERROR_NOT_ENOUGH_QUOTA:
            return ENOMEM;
        case ERROR_INVALID_PARAMETER:
        case ERROR_NEGATIVE_SEEK:
        case ERROR_NO_UNICODE_TRANSLATION:
            return EINVAL;
        case ERROR_NOT_SUPPORTED:
        case ERROR_INVALID_FUNCTION:
        case ERROR_CALL_NOT_IMPLEMENTED:
            return ENOTSUP;
        case ERROR_INVALID_HANDLE:
            return EBADF;
        case ERROR_BROKEN_PIPE:
        case ERROR_NO_DATA:
        case ERROR_PIPE_NOT_CONNECTED:
            return EPIPE;
        case ERROR_OPERATION_ABORTED:
            return ECANCELED;
        case ERROR_SEM_TIMEOUT:
        case WAIT_TIMEOUT:
        case WSAETIMEDOUT:
            return ETIMEDOUT;
        // A socket that is closed gives it too, and Unix has EBADF for that.
        case WSAENOTSOCK:
        case WSAEBADF:
            return EBADF;
        case WSAEINTR:
            return EINTR;
        case WSAEACCES:
            return EACCES;
        case WSAEFAULT:
            return EFAULT;
        case WSAEINVAL:
            return EINVAL;
        case WSAEMFILE:
            return EMFILE;
        case WSAEWOULDBLOCK:
            return EAGAIN;
        case WSAEINPROGRESS:
            return EINPROGRESS;
        case WSAEALREADY:
            return EALREADY;
        case WSAEDESTADDRREQ:
            return EDESTADDRREQ;
        case WSAEMSGSIZE:
        case ERROR_MORE_DATA:
            return EMSGSIZE;
        case WSAEPROTOTYPE:
            return EPROTOTYPE;
        case WSAENOPROTOOPT:
            return ENOPROTOOPT;
        case WSAEPROTONOSUPPORT:
        case WSAESOCKTNOSUPPORT:
            return EPROTONOSUPPORT;
        case WSAEOPNOTSUPP:
            return EOPNOTSUPP;
        case WSAEAFNOSUPPORT:
        case WSAEPFNOSUPPORT:
            return EAFNOSUPPORT;
        case WSAEADDRINUSE:
        case ERROR_ADDRESS_ALREADY_ASSOCIATED:
            return EADDRINUSE;
        case WSAEADDRNOTAVAIL:
            return EADDRNOTAVAIL;
        case WSAENETDOWN:
        case WSASYSNOTREADY:
            return ENETDOWN;
        case WSAENETUNREACH:
        case ERROR_NETWORK_UNREACHABLE:
            return ENETUNREACH;
        case WSAEHOSTUNREACH:
        case WSAEHOSTDOWN:
        case ERROR_HOST_UNREACHABLE:
            return EHOSTUNREACH;
        case WSAENETRESET:
            return ENETRESET;
        case WSAECONNABORTED:
        case ERROR_CONNECTION_ABORTED:
            return ECONNABORTED;
        case WSAECONNRESET:
        case ERROR_NETNAME_DELETED:
            return ECONNRESET;
        case WSAECONNREFUSED:
        case ERROR_CONNECTION_REFUSED:
        case ERROR_PORT_UNREACHABLE:
            return ECONNREFUSED;
        case WSAENOBUFS:
            return ENOBUFS;
        case WSAEISCONN:
        case ERROR_CONNECTION_ACTIVE:
            return EISCONN;
        case WSAENOTCONN:
        case ERROR_CONNECTION_INVALID:
            return ENOTCONN;
        case WSAESHUTDOWN:
        case ERROR_GRACEFUL_DISCONNECT:
            return EPIPE;
        default:
            return EIO;
    }
}

Error windows_error(DWORD error, StringView first, StringView second) {
    const int number = errno_from_windows(error);
    const String text = make_message(
        first, second, fmt<"{} (Windows error {})">(errno_text(number), error));
    ::SetLastError(error);
    // The C runtime has no errno for these, or shares one with other errors.
    switch (error) {
        case ERROR_DISK_QUOTA_EXCEEDED:
            return Error(OsError::QuotaReached, text);
        case ERROR_OPERATION_ABORTED:
            return Error(Condition::Cancelled, text);
        case ERROR_SEM_TIMEOUT:
        case WAIT_TIMEOUT:
            return Error(Condition::Timeout, text);
        default:
            return error_with_text(number, text);
    }
}

namespace {

/// What GetFileInformationByName gives, which Windows 11 24H2 and later have.
/// The headers show it only to a program for those.
struct NamedStat {
    LARGE_INTEGER file_id;
    LARGE_INTEGER creation_time;
    LARGE_INTEGER access_time;
    FILETIME write_time;
    LARGE_INTEGER change_time;
    LARGE_INTEGER allocation_size;
    LARGE_INTEGER end_of_file;
    ULONG attributes;
    ULONG reparse_tag;
    ULONG links;
    ULONG device_type;
    ULONG device_characteristics;
    ULONG reserved;
    ULONGLONG volume;
    std::uint64_t id[2];
};
static_assert(sizeof(NamedStat) == 104);

using StatByName = BOOL(WINAPI*)(PCWSTR, int, PVOID, ULONG);

StatByName stat_by_name_call() noexcept {
    static const auto call =
        reinterpret_cast<StatByName>(reinterpret_cast<void*>(
            ::GetProcAddress(::GetModuleHandleW(L"kernelbase.dll"),
                             "GetFileInformationByName")));
    return call;
}

}  // namespace

DWORD stat_name(const wchar_t* name, fs::FileStat& out) {
    constexpr int BASIC_STAT = 3;
    constexpr ULONG DISK = 7;
    const StatByName call = stat_by_name_call();
    if (call == nullptr) return ERROR_CALL_NOT_IMPLEMENTED;
    NamedStat found{};
    if (!call(name, BASIC_STAT, &found, sizeof(found))) return ::GetLastError();
    const bool has_id =
        found.volume != 0 && (found.id[0] != 0 || found.id[1] != 0);
    if ((found.attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 ||
        found.device_type != DISK || !has_id)
        return ERROR_NOT_SUPPORTED;
    out.size = static_cast<std::uint64_t>(found.end_of_file.QuadPart);
    out.mtime_ns = unix_ns(found.write_time);
    out.id = {found.volume, found.id[0], found.id[1]};
    out.kind = kind_of(found.attributes, 0);
    out.mode = mode_of(out.kind, found.attributes);
    return 0;
}

Expected<fs::FileStat, Error> stat_handle(HANDLE handle, StringView name) {
    BY_HANDLE_FILE_INFORMATION info;
    if (!::GetFileInformationByHandle(handle, &info))
        return Unexpected(windows_error(::GetLastError(), name));
    DWORD tag = 0;
    if ((info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0) {
        FILE_ATTRIBUTE_TAG_INFO found;
        if (!::GetFileInformationByHandleEx(handle, FileAttributeTagInfo,
                                            &found, sizeof(found)))
            return Unexpected(windows_error(::GetLastError(), name));
        tag = found.ReparseTag;
    }
    fs::FileStat out;
    out.size = join(info.nFileSizeHigh, info.nFileSizeLow);
    out.mtime_ns = unix_ns(info.ftLastWriteTime);
    // Only this call gives the whole id. FAT does not know it, but another
    // failure must not name the file by another id than the last time.
    FILE_ID_INFO id;
    if (::GetFileInformationByHandleEx(handle, FileIdInfo, &id, sizeof(id))) {
        static_assert(sizeof(id.FileId) == 2 * sizeof(std::uint64_t));
        std::uint64_t halves[2];
        std::memcpy(halves, &id.FileId, sizeof(halves));
        out.id = {id.VolumeSerialNumber, halves[0], halves[1]};
    } else if (const DWORD error = ::GetLastError(); !is_unknown_call(error)) {
        return Unexpected(windows_error(error, name));
    } else {
        out.id = {info.dwVolumeSerialNumber,
                  join(info.nFileIndexHigh, info.nFileIndexLow)};
    }
    out.kind = kind_of(info.dwFileAttributes, tag);
    out.mode = mode_of(out.kind, info.dwFileAttributes);
    return out;
}

DWORD set_mtime(HANDLE handle, std::uint64_t ns) noexcept {
    const std::uint64_t steps = ns / 100 + UNIX_EPOCH;
    const FILETIME time{static_cast<DWORD>(steps),
                        static_cast<DWORD>(steps >> 32)};
    return ::SetFileTime(handle, nullptr, nullptr, &time) ? 0
                                                          : ::GetLastError();
}

String narrow(const wchar_t* text, std::size_t size) {
    String out;
    // UTF-8 has at most three bytes for each unit of UTF-16.
    out.resize(size * 3);
    const int bytes =
        size == 0 ? 0
                  : ::WideCharToMultiByte(
                        CP_UTF8, 0, text, static_cast<int>(size), out.data(),
                        static_cast<int>(out.size()), nullptr, nullptr);
    out.resize(static_cast<std::size_t>(bytes));
    return out;
}

String module_file(HMODULE module) {
    Vector<wchar_t> name(MAX_PATH);
    for (;;) {
        const DWORD size = ::GetModuleFileNameW(
            module, name.data(), static_cast<DWORD>(name.size()));
        if (size == 0) return {};
        // A name that is cut fills the buffer.
        if (size < name.size()) return narrow(name.data(), size);
        name.resize(name.size() * 2);
    }
}

WidePath::WidePath(StringView path) {
    if (path.find('\0') != StringView::npos) {
        error_ = ERROR_INVALID_PARAMETER;
    } else if (path.size() < std::size(stack_)) {
        const int size = path.empty()
                             ? 0
                             : ::MultiByteToWideChar(
                                   CP_UTF8, MB_ERR_INVALID_CHARS, path.data(),
                                   static_cast<int>(path.size()), stack_,
                                   static_cast<int>(std::size(stack_)));
        if (size == 0 && !path.empty()) error_ = ::GetLastError();
        size_ = static_cast<std::size_t>(size);
    } else {
        error_ = widen(path, heap_);
        size_ = heap_.size() - 1;
    }
    if (error_ != 0) {
        heap_.clear();
        size_ = 0;
    }
    if (heap_.empty()) stack_[size_] = L'\0';
    if (size_ >= PREFIX_FROM) add_long_prefix();
}

void WidePath::add_long_prefix() {
    const StringView prefix("\\\\?\\");
    const wchar_t* path = c_str();
    const auto starts_with = [&](StringView text) {
        return std::equal(text.begin(), text.end(), path);
    };
    if (starts_with(prefix) || starts_with("\\\\.\\")) return;
    // The prefix turns off what makes a path absolute and drops "..", so that
    // comes first.
    const StringView network("\\\\?\\UNC");
    Vector<wchar_t> full;
    DWORD room = 0;
    DWORD size = ::GetFullPathNameW(path, 0, nullptr, nullptr);
    // The current directory can become longer between two calls.
    while (size >= room && size != 0) {
        room = size;
        full.resize(network.size() + room);
        size = ::GetFullPathNameW(path, room, full.data() + network.size(),
                                  nullptr);
    }
    if (size == 0) {
        error_ = ::GetLastError();
        return;
    }
    // A network path keeps one of its two leading separators.
    const auto first = full.begin() + network.size();
    const bool is_network = is_separator(first[0]) && is_separator(first[1]);
    const StringView added = is_network ? network : prefix;
    const auto begin = first + (is_network ? 1 : 0) - added.size();
    std::copy(added.begin(), added.end(), begin);
    full.erase(full.begin(), begin);
    size_ = added.size() + size - (is_network ? 1 : 0);
    heap_ = std::move(full);
}

DWORD open_relative(HANDLE root, StringView name, const RelativeOpen& how,
                    HANDLE& out, bool* is_new) {
    // A removal of a tree comes here for each entry.
    wchar_t small[256];
    Vector<wchar_t> wide;
    const bool is_short = widen_short(name, small);
    const DWORD error = is_short ? 0 : widen_relative(name, wide);
    if (error != 0) return error;
    const std::size_t bytes =
        (is_short ? name.size() : wide.size() - 1) * sizeof(wchar_t);
    if (bytes > USHRT_MAX) return ERROR_FILENAME_EXCED_RANGE;
    UNICODE_STRING text{static_cast<USHORT>(bytes), static_cast<USHORT>(bytes),
                        is_short ? small : wide.data()};
    OBJECT_ATTRIBUTES entry;
    InitializeObjectAttributes(&entry, &text, OBJ_CASE_INSENSITIVE, root,
                               nullptr);
    IO_STATUS_BLOCK status;
    const NTSTATUS result = ::NtCreateFile(
        &out, how.access, &entry, &status, nullptr, how.attributes, SHARE_ALL,
        how.disposition, how.options, nullptr, 0);
    // The entry, or the directory that `root` holds open, was removed. The code
    // of the system for it is "access denied".
    if (result == DELETE_PENDING) return ERROR_FILE_NOT_FOUND;
    if (result == IS_A_DIRECTORY) return ERROR_DIRECTORY_NOT_SUPPORTED;
    if (result < 0) return ::RtlNtStatusToDosError(result);
    if (is_new != nullptr) *is_new = status.Information == FILE_CREATED;
    return 0;
}

Expected<File, Error> open_entry(HANDLE root, StringView name,
                                 ACCESS_MASK access) {
    HANDLE handle = INVALID_HANDLE_VALUE;
    const DWORD error =
        open_relative(root, name,
                      {access | SYNCHRONIZE, FILE_OPEN,
                       FILE_OPEN_REPARSE_POINT | FILE_OPEN_FOR_BACKUP_INTENT},
                      handle);
    if (error != 0) return Unexpected(windows_error(error, name));
    return File::from_native_handle(from_system(handle));
}

DWORD remove_open(HANDLE entry) noexcept {
    FILE_DISPOSITION_INFO_EX at_once{
        FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS |
        FILE_DISPOSITION_FLAG_IGNORE_READONLY_ATTRIBUTE};
    if (::SetFileInformationByHandle(entry, FileDispositionInfoEx, &at_once,
                                     sizeof(at_once)))
        return 0;
    const DWORD error = ::GetLastError();
    if (!is_unknown_call(error)) return error;
    FILE_DISPOSITION_INFO when_closed{TRUE};
    return ::SetFileInformationByHandle(entry, FileDispositionInfo,
                                        &when_closed, sizeof(when_closed))
               ? 0
               : ::GetLastError();
}

DWORD remove_entry(StringView path, bool wants_directory) {
    const WidePath name(path);
    if (name.error() != 0) return name.error();
    HANDLE entry = ::CreateFileW(
        name.c_str(), DELETE | FILE_READ_ATTRIBUTES, SHARE_ALL, nullptr,
        OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (entry == INVALID_HANDLE_VALUE) return ::GetLastError();
    DWORD error = 0;
    FILE_ATTRIBUTE_TAG_INFO info;
    if (!::GetFileInformationByHandleEx(entry, FileAttributeTagInfo, &info,
                                        sizeof(info))) {
        error = ::GetLastError();
    } else {
        const bool is_directory =
            kind_of(info.FileAttributes, info.ReparseTag) ==
            fs::FileKind::Directory;
        if (is_directory == wants_directory)
            error = remove_open(entry);
        else
            error =
                is_directory ? ERROR_DIRECTORY_NOT_SUPPORTED : ERROR_DIRECTORY;
    }
    (void)::CloseHandle(entry);
    return error;
}

DWORD rename_open(HANDLE entry, HANDLE root, StringView name, bool replace) {
    // The numbers of the driver headers.
    constexpr DWORD IGNORE_READONLY = 0x40;
    constexpr ULONG RENAME_INFORMATION = 10;
    constexpr ULONG RENAME_INFORMATION_EX = 65;
    NewName target(root, name);
    if (target.error() != 0) return target.error();
    if (detail::probed(detail::FileCall::Rename, 0,
                       [](std::size_t) { return 0; }) < 0)
        return errno == EIO ? ERROR_IO_DEVICE : ERROR_NOT_SUPPORTED;
    const auto set = [&](FILE_INFO_BY_HANDLE_CLASS by_path, ULONG by_root) {
        if (root != nullptr) return target.set(entry, by_root);
        return ::SetFileInformationByHandle(entry, by_path, target.info(),
                                            target.size())
                   ? 0
                   : ::GetLastError();
    };
    target.info()->Flags = FILE_RENAME_FLAG_POSIX_SEMANTICS | IGNORE_READONLY |
                           (replace ? FILE_RENAME_FLAG_REPLACE_IF_EXISTS : 0);
    const DWORD error = set(FileRenameInfoEx, RENAME_INFORMATION_EX);
    if (!is_unknown_call(error)) return error;
    target.info()->Flags = 0;
    target.info()->ReplaceIfExists = replace ? TRUE : FALSE;
    return set(FileRenameInfo, RENAME_INFORMATION);
}

DWORD link_open(HANDLE entry, HANDLE root, StringView name) {
    constexpr ULONG LINK_INFORMATION = 11;
    NewName target(root, name);
    if (target.error() != 0) return target.error();
    return target.set(entry, LINK_INFORMATION);
}

// The files here are handles, which have no limit but memory.
std::size_t open_file_limit() noexcept {
    return std::numeric_limits<std::size_t>::max();
}

std::size_t free_files(std::size_t enough) noexcept { return enough; }

int write_all(int fd, StringView text) noexcept {
    // _write locks the descriptor and turns each '\n' into two bytes.
    HANDLE file = descriptor_handle(fd);
    // A console refuses a bigger write.
    constexpr std::size_t MAX_WRITE_BYTES = 32 * 1024;
    while (!text.empty()) {
        DWORD wrote = 0;
        const auto size =
            static_cast<DWORD>(std::min(text.size(), MAX_WRITE_BYTES));
        if (!::WriteFile(file, text.data(), size, &wrote, nullptr))
            return errno_from_windows(::GetLastError());
        if (wrote == 0) return EIO;
        text.remove_prefix(wrote);
    }
    return 0;
}

// The file and the offset in it, which a debugger turns into a line. The
// library that names functions is not safe to call from a broken process.
void write_backtrace(int fd) noexcept {
    constexpr DWORD FRAME_LIMIT = 62;
    void* frames[FRAME_LIMIT];
    const USHORT count =
        ::RtlCaptureStackBackTrace(0, FRAME_LIMIT, frames, nullptr);
    for (USHORT i = 0; i < count; ++i) {
        const auto address = reinterpret_cast<std::uintptr_t>(frames[i]);
        HMODULE module = nullptr;
        char file[1024];
        DWORD size = 0;
        if (::GetModuleHandleExW(
                GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS |
                    GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
                static_cast<const wchar_t*>(frames[i]), &module) != 0)
            size = ::GetModuleFileNameA(module, file, sizeof(file));
        // The whole address says more than an offset in a file with no name.
        if (size == 0 || size == sizeof(file)) {
            size = 0;
            module = nullptr;
        }
        char line[sizeof(file) + 32];
        const FmtResult text = fmt_to<"{}+0x{:x}\n">(
            line, sizeof(line), StringView(file, size),
            address - reinterpret_cast<std::uintptr_t>(module));
        (void)write_all(fd, StringView(line, text.size));
    }
}

Path large_temp_directory() { return fs::temp_directory(); }

Expected<void, Error> check_can_add_files(CStringView dir) {
    const WidePath name(dir);
    DWORD error = name.error();
    if (error == 0) {
        // Only an open asks the access rules of the folder.
        const HANDLE opened = ::CreateFileW(
            name.c_str(), FILE_ADD_FILE | FILE_ADD_SUBDIRECTORY, SHARE_ALL,
            nullptr, OPEN_EXISTING, FILE_FLAG_BACKUP_SEMANTICS, nullptr);
        if (opened != INVALID_HANDLE_VALUE) {
            (void)::CloseHandle(opened);
            return {};
        }
        error = ::GetLastError();
    }
    return Unexpected(windows_error(error, {}));
}

int remove_empty_directory(CStringView path) noexcept {
    return errno_from_windows(remove_entry(path, /*wants_directory=*/true));
}

int remove_file(CStringView path) noexcept {
    return errno_from_windows(remove_entry(path, /*wants_directory=*/false));
}

bool has_offsets(NativeHandle file) noexcept {
    return ::GetFileType(to_system(file)) == FILE_TYPE_DISK;
}

bool keeps_position(NativeHandle file) noexcept { return !has_offsets(file); }

std::FILE* open_stream(CStringView path, bool appends) noexcept {
    const WidePath wide(path);
    if (wide.error() != 0) {
        errno = errno_from_windows(wide.error());
        return nullptr;
    }
    return ::_wfopen(wide.c_str(), appends ? L"ab" : L"wb");
}

bool is_terminal(std::FILE* file) noexcept {
    HANDLE console = descriptor_handle(::_fileno(file));
    DWORD mode = 0;
    // An old console shows color codes as text until it is told not to.
    return ::GetConsoleMode(console, &mode) &&
           ::SetConsoleMode(console, mode | ENABLE_VIRTUAL_TERMINAL_PROCESSING);
}

bool has_lost_reader(std::FILE* file) noexcept {
    HANDLE handle = descriptor_handle(::_fileno(file));
    DWORD written = 0;
    // An empty write puts nothing in a pipe, but fails when nobody can read it.
    return ::GetFileType(handle) == FILE_TYPE_PIPE &&
           !::WriteFile(handle, "", 0, &written, nullptr) &&
           errno_from_windows(::GetLastError()) == EPIPE;
}

std::tm local_time(std::time_t time) noexcept {
    std::tm out{};
    (void)::localtime_s(&out, &time);
    return out;
}

StringView environment_value(CStringView name) {
    // getenv gives the text in the code page of the user, with '?' for what
    // that one does not have.
    Vector<wchar_t> key;
    if (widen(name, key) != 0) return {};
    Vector<wchar_t> value(256);
    DWORD size = 0;
    while ((size = ::GetEnvironmentVariableW(
                key.data(), value.data(), static_cast<DWORD>(value.size()))) >=
           value.size())
        value.resize(size);
    if (size == 0) return {};

    struct Values {
        std::mutex mutex;
        Set<String, std::less<>> seen;
    };
    static NoDestructor<Values> values;
    const String text = narrow(value.data(), size);
    const std::lock_guard<std::mutex> lock(values->mutex);
    auto known = values->seen.find(text);
    if (known == values->seen.end()) {
        auto keep = [&] { known = values->seen.emplace(text).first; };
        // The callers have views of it, so it stays and is no leak.
        memory::detail::run_for_process(
            [](void* raw) { (*static_cast<decltype(keep)*>(raw))(); }, &keep);
    }
    return *known;
}

void set_environment(CStringView name, CStringView value) noexcept {
    Vector<wchar_t> wide_name;
    Vector<wchar_t> wide_value;
    if (widen(name, wide_name) == 0 && widen(value, wide_value) == 0)
        (void)::_wputenv_s(wide_name.data(), wide_value.data());
}

String errno_text(int error) {
    char buffer[256] = {};
    if (::strerror_s(buffer, sizeof(buffer), error) != 0)
        return String("unknown error");
    return String(buffer);
}

}  // namespace dftracer::utils::dstd::internal
