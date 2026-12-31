// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_OS_WINDOWS_H
#define DFTRACER_UTILS_DSTD_OS_WINDOWS_H

#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <windows.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dstd::internal {

/// Every open file lets others read, write, rename and delete it, as on Unix.
inline constexpr DWORD SHARE_ALL =
    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;

inline HANDLE to_system(NativeHandle handle) noexcept {
    return reinterpret_cast<HANDLE>(handle);
}

inline NativeHandle from_system(HANDLE handle) noexcept {
    return reinterpret_cast<NativeHandle>(handle);
}

/// The handle behind a descriptor of the C runtime, or INVALID_HANDLE_VALUE for
/// one that is not open, for which the runtime ends the process.
HANDLE descriptor_handle(int fd) noexcept;

/// The errno value closest to the GetLastError code @p error.
int errno_from_windows(DWORD error) noexcept;

/// An error with the condition of @p error, its text and its number. Also sets
/// what GetLastError gives, as some calls that fail do not.
Error windows_error(DWORD error, StringView first, StringView second = {});

/// The kind of an entry with these attributes. The tag counts only for a
/// reparse point.
fs::FileKind kind_of(DWORD attributes, DWORD reparse_tag) noexcept;

/// What is known of the open @p handle. A symlink or junction shows as itself
/// when the handle holds it. @p name goes in an error.
Expected<fs::FileStat, Error> stat_handle(HANDLE handle, StringView name);

/// Fills @p out for the file or directory @p name without opening it. Returns 0
/// or a GetLastError code. ERROR_FILE_NOT_FOUND and ERROR_PATH_NOT_FOUND are
/// final. After another one the caller has to open it: it is a link, or this
/// Windows or this disk does not know the call.
DWORD stat_name(const wchar_t* name, fs::FileStat& out);

/// Sets the time of the last write to @p ns nanoseconds since the Unix epoch.
/// Returns 0 or a GetLastError code.
DWORD set_mtime(HANDLE handle, std::uint64_t ns) noexcept;

/// Turns UTF-8 into UTF-16 that ends with a '\0'. Returns 0, or a GetLastError
/// code for text that is no UTF-8 or holds a '\0' of its own.
DWORD widen(StringView text, Vector<wchar_t>& out);

/// The UTF-8 text of @p size units of UTF-16.
String narrow(const wchar_t* text, std::size_t size);

/// The file of @p module, or of the program when it is null. Empty when it is
/// not known.
String module_file(HMODULE module);

/// A UTF-8 path as the wide calls need it. Short paths stay on the stack. A
/// path near the old limit of 260 characters gets the prefix that lifts it.
class WidePath {
   public:
    explicit WidePath(StringView path);

    /// 0, or why the path cannot name a file: it is no UTF-8 or holds a '\0'.
    DWORD error() const noexcept { return error_; }
    const wchar_t* c_str() const noexcept {
        return heap_.empty() ? stack_ : heap_.data();
    }
    /// Without the final '\0'.
    std::size_t size() const noexcept { return size_; }

   private:
    void add_long_prefix();

    Vector<wchar_t> heap_;
    std::size_t size_ = 0;
    DWORD error_ = 0;
    wchar_t stack_[256];
};

/// How @ref open_relative opens an entry, in the words of NtCreateFile.
struct RelativeOpen {
    ACCESS_MASK access;
    ULONG disposition;
    ULONG options = 0;
    ULONG attributes = FILE_ATTRIBUTE_NORMAL;
};

/// Opens @p name in the open directory @p root into @p out, for overlapped
/// calls. "." is the directory itself. Stores in @p is_new whether the call
/// made the file. Returns 0 or a GetLastError code.
DWORD open_relative(HANDLE root, StringView name, const RelativeOpen& how,
                    HANDLE& out, bool* is_new = nullptr);

/// Opens the entry @p name of the open directory @p root itself, whatever its
/// kind. A link is not followed.
Expected<File, Error> open_entry(HANDLE root, StringView name,
                                 ACCESS_MASK access);

/// Removes the entry that @p entry holds open, which needs DELETE access. The
/// name is gone at once where the file system can do that, also while others
/// have the file open. Returns 0 or a GetLastError code.
DWORD remove_open(HANDLE entry) noexcept;

/// Removes the entry at @p path when it is an empty directory, or with
/// @p wants_directory false when it is none. A link counts as none and is not
/// followed. Returns 0 or a GetLastError code: ERROR_DIRECTORY or
/// ERROR_DIRECTORY_NOT_SUPPORTED for an entry of the other kind.
DWORD remove_entry(StringView path, bool wants_directory);

/// Renames the entry that @p entry holds open, which needs DELETE access, to
/// @p name in the directory @p root, or to the path @p name when @p root is
/// null. Returns 0 or a GetLastError code: ERROR_ALREADY_EXISTS without
/// @p replace when the name is taken.
DWORD rename_open(HANDLE entry, HANDLE root, StringView name, bool replace);

/// Makes @p name in the directory @p root a hard link to the file that
/// @p entry holds open. Returns 0 or a GetLastError code:
/// ERROR_ALREADY_EXISTS when the name is taken.
DWORD link_open(HANDLE entry, HANDLE root, StringView name);

/// Appends @p arg to a command line so that the C runtime of the program reads
/// it back as it is.
void append_quoted(String& line, StringView arg);

/// The standard streams of a new program. It has none where the handle is null.
struct ProgramStreams {
    HANDLE input = nullptr;
    HANDLE output = nullptr;
    HANDLE error = nullptr;
};

/// Starts a program as CreateProcessW does. It gets @p streams, which must be
/// inheritable, and no other handle of this process. Returns 0 or a
/// GetLastError code.
DWORD start_program(const wchar_t* path, wchar_t* line, wchar_t* environment,
                    DWORD flags, const ProgramStreams& streams,
                    PROCESS_INFORMATION& started);

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_OS_WINDOWS_H
