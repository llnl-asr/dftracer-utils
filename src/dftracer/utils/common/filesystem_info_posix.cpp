// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/filesystem_info_internal.h>
#include <dftracer/utils/dstd/fs.h>

#ifdef __linux__
#include <sys/vfs.h>
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__)
#include <sys/mount.h>
#include <sys/param.h>
#endif

namespace dftracer::utils::common {

namespace detail {

#ifdef __linux__
namespace {

// From linux/magic.h; inlined to avoid a hard kernel-header dep.
constexpr unsigned long TMPFS_MAGIC = 0x01021994;
constexpr unsigned long RAMFS_MAGIC = 0x858458f6;
constexpr unsigned long NFS_MAGIC = 0x6969;
constexpr unsigned long LUSTRE_MAGIC = 0x0BD00BD0;
constexpr unsigned long GPFS_MAGIC = 0x47504653;  // "GPFS"
constexpr unsigned long BEEGFS_MAGIC = 0x19830326;

FilesystemKind classify_magic(unsigned long magic) noexcept {
    switch (magic) {
        case TMPFS_MAGIC:
        case RAMFS_MAGIC:
            return FilesystemKind::Tmpfs;
        case NFS_MAGIC:
            return FilesystemKind::Nfs;
        case LUSTRE_MAGIC:
            return FilesystemKind::Lustre;
        case GPFS_MAGIC:
            return FilesystemKind::Gpfs;
        case BEEGFS_MAGIC:
            return FilesystemKind::Beegfs;
        default:
            return FilesystemKind::Local;
    }
}

}  // namespace
#endif

FilesystemKind kind_of_existing(
    [[maybe_unused]] const dstd::Path& path) noexcept {
#if defined(__linux__)
    struct statfs st{};
    if (::statfs(path.c_str(), &st) != 0) return FilesystemKind::Unknown;
    return classify_magic(static_cast<unsigned long>(st.f_type));
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__)
    struct statfs st{};
    if (::statfs(path.c_str(), &st) != 0) return FilesystemKind::Unknown;
    return detail::kind_of_name(st.f_fstypename);
#elif defined(__EMSCRIPTEN__)
    // Its files belong to this one process, on whatever disk.
    return FilesystemKind::Local;
#else
    return FilesystemKind::Unknown;
#endif
}

}  // namespace detail

dstd::Vector<MountInfo> list_mounts() noexcept {
    dstd::Vector<MountInfo> mounts;
#if defined(__linux__)
    const auto table = dstd::fs::read_file(dstd::PathView("/proc/mounts"));
    if (table) mounts = parse_mount_table(*table);
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__)
    struct statfs* buf = nullptr;
    const int n = ::getmntinfo(&buf, MNT_NOWAIT);
    for (int i = 0; i < n; ++i)
        mounts.push_back({dstd::Path(buf[i].f_mntonname),
                          detail::kind_of_name(buf[i].f_fstypename),
                          dstd::String()});
#elif defined(__EMSCRIPTEN__)
    mounts.push_back({dstd::Path("/"), FilesystemKind::Local, dstd::String()});
#endif
    return mounts;
}

}  // namespace dftracer::utils::common
