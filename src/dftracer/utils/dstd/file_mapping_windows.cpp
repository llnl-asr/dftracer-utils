// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file_mapping.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <windows.h>

namespace dftracer::utils::dstd {

FileMapping::~FileMapping() {
    if (!bytes_.empty()) (void)::UnmapViewOfFile(bytes_.data());
}

Expected<FileMapping, Error> FileMapping::open(const File& file,
                                               std::size_t size) {
    return open_part(file, 0, size);
}

Expected<FileMapping, Error> FileMapping::open_part(const File& file,
                                                    std::uint64_t offset,
                                                    std::size_t size) {
    // A view of no bytes would be one of the whole file.
    if (size == 0)
        return Unexpected(internal::windows_error(ERROR_INVALID_PARAMETER,
                                                  "cannot map the file"));
    const HANDLE mapping =
        ::CreateFileMappingW(internal::to_system(file.native_handle()), nullptr,
                             PAGE_READONLY, 0, 0, nullptr);
    DWORD error = ::GetLastError();
    const void* start = nullptr;
    if (mapping != nullptr) {
        start = ::MapViewOfFile(mapping, FILE_MAP_READ,
                                static_cast<DWORD>(offset >> 32),
                                static_cast<DWORD>(offset), size);
        error = ::GetLastError();
        // The view keeps what it needs.
        (void)::CloseHandle(mapping);
    }
    if (start == nullptr)
        return Unexpected(
            internal::windows_error(error, "cannot map the file"));
    return FileMapping({static_cast<const std::uint8_t*>(start), size});
}

std::size_t FileMapping::alignment() noexcept {
    static const DWORD granularity = [] {
        SYSTEM_INFO info;
        ::GetSystemInfo(&info);
        return info.dwAllocationGranularity;
    }();
    return granularity;
}

}  // namespace dftracer::utils::dstd
