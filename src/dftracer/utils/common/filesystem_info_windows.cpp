// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/filesystem_info_internal.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/vector.h>

namespace dftracer::utils::common {

namespace {

// `root` ends with a separator. Does not ask the server of a network drive.
FilesystemKind kind_of_volume(const wchar_t* root) noexcept {
    switch (::GetDriveTypeW(root)) {
        case DRIVE_FIXED:
        case DRIVE_REMOVABLE:
            return FilesystemKind::Local;
        case DRIVE_RAMDISK:
            return FilesystemKind::Tmpfs;
        case DRIVE_REMOTE:
            return FilesystemKind::NetworkShare;
        default:
            return FilesystemKind::Unknown;
    }
}

}  // namespace

FilesystemKind detail::kind_of_existing(const dstd::Path& path) noexcept {
    // Follows the links. That fails on a disk with no drive letter.
    auto full = dstd::fs::canonical(path);
    if (!full) full = dstd::fs::absolute(path);
    if (!full) return FilesystemKind::Unknown;
    const dstd::internal::WidePath wide(full->str());
    if (wide.error() != 0) return FilesystemKind::Unknown;
    // The root is no longer than the path, or than a drive and a separator.
    dstd::Vector<wchar_t> root(wide.size() + MAX_PATH);
    if (::GetVolumePathNameW(wide.c_str(), root.data(),
                             static_cast<DWORD>(root.size())) == 0)
        return FilesystemKind::Unknown;
    return kind_of_volume(root.data());
}

dstd::Vector<MountInfo> list_mounts() noexcept {
    dstd::Vector<MountInfo> mounts;
    const DWORD drives = ::GetLogicalDrives();
    for (int i = 0; i < 26; ++i) {
        if ((drives >> i & 1) == 0) continue;
        const char letter = static_cast<char>('A' + i);
        const wchar_t wide[] = {static_cast<wchar_t>(letter), L':', L'\\',
                                L'\0'};
        const char root[] = {letter, ':', '\\'};
        mounts.push_back({dstd::Path(dstd::StringView(root, sizeof(root))),
                          kind_of_volume(wide), dstd::String()});
    }
    return mounts;
}

}  // namespace dftracer::utils::common
