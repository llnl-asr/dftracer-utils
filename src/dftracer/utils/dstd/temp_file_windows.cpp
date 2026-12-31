// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/random.h>
#include <dftracer/utils/dstd/temp_file.h>

namespace dftracer::utils::dstd {

// Deleting an open file takes its name away and leaves the file. The flag for a
// delete on close covers a crash before that. The system writes a temporary
// file to disk only when it needs the memory.
Expected<TempFile, Error> TempFile::create(PathView dir) {
    using internal::windows_error;
    if (dir.empty() || dir.str().find('\0') != StringView::npos)
        return Unexpected(
            windows_error(ERROR_INVALID_PARAMETER, "temporary file directory"));
    constexpr int ATTEMPTS = 16;
    DWORD error = 0;
    for (int attempt = 0; attempt < ATTEMPTS; ++attempt) {
        const Path path = dir / fmt<"dstd-{:016x}.tmp">(unique_bits());
        const internal::WidePath name(path.view().str());
        if (name.error() != 0)
            return Unexpected(windows_error(name.error(), dir.str()));
        HANDLE handle =
            ::CreateFileW(name.c_str(), GENERIC_READ | GENERIC_WRITE | DELETE,
                          internal::SHARE_ALL, nullptr, CREATE_NEW,
                          FILE_ATTRIBUTE_TEMPORARY | FILE_FLAG_DELETE_ON_CLOSE |
                              FILE_FLAG_OVERLAPPED,
                          nullptr);
        if (handle != INVALID_HANDLE_VALUE) {
            File file = File::from_native_handle(internal::from_system(handle));
            HANDLE name_holder =
                ::ReOpenFile(handle, DELETE, internal::SHARE_ALL, 0);
            if (name_holder == INVALID_HANDLE_VALUE)
                return Unexpected(windows_error(::GetLastError(), dir.str()));
            // The name goes when this handle closes.
            error = internal::remove_open(name_holder);
            (void)::CloseHandle(name_holder);
            if (error != 0) return Unexpected(windows_error(error, dir.str()));
            return TempFile(std::move(file));
        }
        error = ::GetLastError();
        if (error != ERROR_FILE_EXISTS) break;
    }
    return Unexpected(windows_error(error, dir.str()));
}

}  // namespace dftracer::utils::dstd
