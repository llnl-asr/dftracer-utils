// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_OS_H
#define DFTRACER_UTILS_DSTD_OS_H

#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstdio>
#include <cstring>
#include <ctime>

namespace dftracer::utils::dstd::internal {

/// Maps OS errors to portable conditions.
Condition condition_from_errno(int error) noexcept;

/// "first -> second: text", with the arrow part only when @p second is set, and
/// the text alone when @p first is empty.
String make_message(StringView first, StringView second, StringView text);

/// The system's text for @p error, safe to call from several threads.
String errno_text(int error);

/// An error with the condition of @p error and its system text.
Error errno_error(int error, StringView first, StringView second = {});

/// An error with the condition of the errno value @p error and this text.
Error error_with_text(int error, StringView text);

/// The error of a file system that refuses direct I/O.
Error direct_refused(StringView path);

/// The error of an unlink that failed on the new temporary file at @p path.
/// Closes @p file and tries once more to remove the path. The result is the
/// first unlink error, also when the second removal fails.
Error unlink_failed(File file, StringView path, int error);

/// Drops the leading buffers of @p data that @p bytes covers whole. @p bytes
/// is left as the count already taken from the first buffer that remains.
Span<const ByteView> skip_written(Span<const ByteView> data,
                                  std::size_t& bytes) noexcept;

/// Appends all that is left to read in @p fd to @p out. Returns 0, or the errno
/// of the read that failed.
int read_to_end(int fd, String& out);

/// The files this process may have open at once; the largest count when the
/// system sets no limit or does not say.
std::size_t open_file_limit() noexcept;

/// The files this process can still open, counted up to @p enough.
std::size_t free_files(std::size_t enough) noexcept;

/// Whether a process may keep very many files open. Windows has no low limit,
/// and an open of a changed file waits there for the virus scanner.
#ifdef _WIN32
inline constexpr bool CAN_KEEP_FILES_OPEN = true;
#else
inline constexpr bool CAN_KEEP_FILES_OPEN = false;
#endif

/// The descriptor of standard error.
inline constexpr int STDERR_DESCRIPTOR = 2;

/// Writes all of @p text to @p fd with no lock and no buffer of the C library.
/// Returns 0, or the errno of the write that failed.
int write_all(int fd, StringView text) noexcept;

/// Writes the calls that led here to @p fd, or nothing where the system cannot
/// tell them. Allocates nothing.
void write_backtrace(int fd) noexcept;

/// The folder of the system for temporary files that can be large: /var/tmp,
/// and on Windows the one for all temporary files of the user.
Path large_temp_directory();

/// The error of a process that may not make files and folders in the folder @p
/// dir, without the name of the folder.
Expected<void, Error> check_can_add_files(CStringView dir);

/// Removes the empty folder at @p path, but no file and no link that took its
/// place. Returns 0 or an errno value.
int remove_empty_directory(CStringView path) noexcept;

/// Removes the file or the link itself at @p path, never a directory, and gives
/// an errno value, or 0.
int remove_file(CStringView path) noexcept;

/// Closes the open @p handle, which gives back its lock, and drops an error.
void drop_handle(NativeHandle handle) noexcept;

/// Whether reads and writes of @p file take an offset. A pipe and a terminal
/// have none. Does no I/O.
bool has_offsets(NativeHandle file) noexcept;

/// Whether the system keeps the position of @p file, as Unix does. On Windows
/// it keeps none for a regular file that @ref File opened, so the caller counts
/// the offset.
bool keeps_position(NativeHandle file) noexcept;

/// Opens the file at the UTF-8 @p path to write bytes to it, and makes it when
/// it is not there. Its content goes unless @p appends. Null with errno set on
/// a failure.
std::FILE* open_stream(CStringView path, bool appends) noexcept;

/// True when what is written to @p file shows on a terminal.
bool is_terminal(std::FILE* file) noexcept;

/// True when @p file is a pipe or a socket whose other end is closed. A reader
/// of a message pipe of Windows gets an empty message.
bool has_lost_reader(std::FILE* file) noexcept;

std::tm local_time(std::time_t time) noexcept;

/// The UTF-8 value of a variable of this process, empty when there is none. It
/// stays valid until the variable changes.
StringView environment_value(CStringView name);

/// Sets a variable of this process, for its own later reads too. Call it before
/// other threads read the environment.
void set_environment(CStringView name, CStringView value) noexcept;

/// A path as a syscall needs it, '\0'-terminated. A PathView promises no
/// terminator, so short paths are copied into one stack buffer and long ones
/// into one dstd::String.
class PathCString {
   public:
    explicit PathCString(StringView path) noexcept : size_(path.size()) {
        if (path.size() < sizeof(stack_)) {
            if (!path.empty()) std::memcpy(stack_, path.data(), path.size());
            stack_[path.size()] = '\0';
        } else {
            heap_.assign(path);
        }
    }

    const char* c_str() const noexcept {
        return heap_.empty() ? stack_ : heap_.c_str();
    }

    CStringView view() const noexcept {
        return CStringView::unchecked(StringView(c_str(), size_));
    }

   private:
    String heap_;
    std::size_t size_;
    char stack_[1024];
};

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_OS_H
