// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/dir_internal.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/rename.h>
#include <dftracer/utils/dstd/stat_posix.h>
#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>

namespace dftracer::utils::dstd {

using internal::errno_error;
using internal::PathCString;

namespace {

fs::FileKind kind_from_dtype(unsigned char type) noexcept {
    switch (type) {
        case DT_REG:
            return fs::FileKind::File;
        case DT_DIR:
            return fs::FileKind::Directory;
        case DT_LNK:
            return fs::FileKind::Symlink;
        case DT_UNKNOWN:
            return fs::FileKind::Unknown;
        default:
            return fs::FileKind::Other;
    }
}

Expected<Dir, Error> open_with(int parent, StringView name, int flags,
                               StringView shown) {
    const PathCString relative(name);
    const int fd = ::openat(parent, relative.c_str(),
                            O_RDONLY | O_CLOEXEC | O_DIRECTORY | flags);
    if (fd < 0) return Unexpected(errno_error(errno, shown));
    return Dir(File::from_native_handle(fd));
}

}  // namespace

void internal::close_listing(void* listing) noexcept {
    (void)::closedir(static_cast<DIR*>(listing));
}

int internal::next_entry(void* listing, DirEntry& out) {
    for (;;) {
        errno = 0;
        const struct dirent* entry = ::readdir(static_cast<DIR*>(listing));
        if (entry == nullptr) return errno;
        const StringView name(entry->d_name);
        if (name == "." || name == "..") continue;
        out = {name, kind_from_dtype(entry->d_type)};
        return 0;
    }
}

Expected<Dir, Error> internal::open_dir_nofollow(PathView path) {
    return open_with(AT_FDCWD, path.str(), O_NOFOLLOW, path.str());
}

Expected<File, Error> internal::open_file_nofollow(const Dir& dir,
                                                   StringView name) {
    const PathCString relative(name);
    const int fd = ::openat(dir.native_handle(), relative.c_str(),
                            O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) return Unexpected(errno_error(errno, name));
    return File::from_native_handle(fd);
}

Expected<Dir, Error> Dir::open(PathView path) {
    return open_with(AT_FDCWD, path.str(), 0, path.str());
}

Expected<Dir, Error> Dir::open_handle(NativeHandle handle) {
    return open_with(handle, ".", 0, "openat");
}

Expected<Dir, Error> Dir::open_dir(StringView name) const {
    return open_with(native_handle(), name, 0, name);
}

Expected<Dir, Error> Dir::open_dir_nofollow(StringView name) const {
    return open_with(native_handle(), name, O_NOFOLLOW, name);
}

Expected<fs::FileStat, Error> Dir::stat(StringView name) const {
    const PathCString relative(name);
    struct stat info;
    if (::fstatat(native_handle(), relative.c_str(), &info, 0) != 0) {
        return Unexpected(errno_error(errno, name));
    }
    return internal::make_file_stat(info);
}

Expected<bool, Error> Dir::make_dir(StringView name, int mode) const {
    const PathCString relative(name);
    if (::mkdirat(native_handle(), relative.c_str(),
                  static_cast<mode_t>(mode)) == 0) {
        return true;
    }
    if (errno == EEXIST) return false;
    return Unexpected(errno_error(errno, name));
}

Expected<void, Error> Dir::rename(StringView name, const Dir& to,
                                  StringView to_name) const {
    return internal::rename_over(native_handle(), name, to.native_handle(),
                                 to_name);
}

Expected<bool, Error> Dir::rename_no_replace(StringView name, const Dir& to,
                                             StringView to_name) const {
    return internal::rename_new(native_handle(), name, to.native_handle(),
                                to_name);
}

Expected<bool, Error> Dir::link(StringView name, const Dir& to,
                                StringView to_name) const {
    const PathCString from(name);
    const PathCString target(to_name);
    if (::linkat(native_handle(), from.c_str(), to.native_handle(),
                 target.c_str(), 0) == 0) {
        return true;
    }
    const int error = errno;
    if (error == EEXIST) return false;
    if (error == EPERM || error == ENOTSUP || error == EOPNOTSUPP ||
        error == EXDEV || error == EMLINK || error == ENOSYS) {
        return Unexpected(
            Error(Condition::Unsupported,
                  internal::make_message(
                      name, to_name, "the file system cannot link the file")));
    }
    return Unexpected(errno_error(error, name, to_name));
}

Expected<bool, Error> Dir::remove_dir(StringView name) const {
    const PathCString relative(name);
    if (::unlinkat(native_handle(), relative.c_str(), AT_REMOVEDIR) == 0)
        return true;
    if (errno == ENOTEMPTY || errno == EEXIST) return false;
    return Unexpected(errno_error(errno, name));
}

Expected<DirEntries, Error> Dir::entries() const {
    const int copy =
        ::openat(native_handle(), ".", O_RDONLY | O_CLOEXEC | O_DIRECTORY);
    if (copy < 0) return Unexpected(errno_error(errno, "openat"));
    DIR* dir = ::fdopendir(copy);
    if (dir == nullptr) {
        const int error = errno;
        ::close(copy);
        return Unexpected(errno_error(error, "fdopendir"));
    }
    return DirEntries(static_cast<void*>(dir));
}

}  // namespace dftracer::utils::dstd
