// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/os.h>
#include <dirent.h>
#include <fcntl.h>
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

}  // namespace
DirEntries::DirEntries(void* listing) noexcept : listing_(listing) {
    advance();
}

DirEntries::DirEntries(DirEntries&& other) noexcept
    : listing_(other.listing_), current_(other.current_), error_(other.error_) {
    other.listing_ = nullptr;
    other.current_ = {};
}

DirEntries& DirEntries::operator=(DirEntries&& other) noexcept {
    if (this != &other) {
        if (listing_ != nullptr) ::closedir(static_cast<DIR*>(listing_));
        listing_ = other.listing_;
        current_ = other.current_;
        error_ = other.error_;
        other.listing_ = nullptr;
        other.current_ = {};
    }
    return *this;
}

DirEntries::~DirEntries() {
    if (listing_ != nullptr) ::closedir(static_cast<DIR*>(listing_));
}

void DirEntries::advance() {
    current_ = {};
    error_ = 0;
    if (listing_ == nullptr) return;
    DIR* dir = static_cast<DIR*>(listing_);
    for (;;) {
        errno = 0;
        const struct dirent* entry = ::readdir(dir);
        if (entry == nullptr) {
            error_ = errno;
            return;
        }
        const StringView name(entry->d_name);
        if (name == "." || name == "..") continue;
        current_.name = name;
        current_.kind = kind_from_dtype(entry->d_type);
        return;
    }
}

DirEntries::iterator& DirEntries::iterator::operator++() {
    owner_->advance();
    if (owner_->current_.name.data() == nullptr) owner_ = nullptr;
    return *this;
}

DirEntries::iterator DirEntries::begin() {
    if (current_.name.data() == nullptr) return end();
    return iterator(this);
}

DirEntries::iterator DirEntries::end() noexcept { return iterator(); }

Expected<Dir, Error> Dir::open(PathView path) {
    const PathCString name(path.str());
    const int fd = ::open(name.c_str(), O_RDONLY | O_CLOEXEC | O_DIRECTORY);
    if (fd < 0) return Unexpected(errno_error(errno, path.str()));
    return Dir(ScopedFd(fd));
}

Expected<fs::FileStat, Error> Dir::stat(StringView name) const {
    const PathCString relative(name);
    struct stat info;
    if (::fstatat(fd_.get(), relative.c_str(), &info, 0) != 0) {
        return Unexpected(errno_error(errno, name));
    }
    return internal::make_file_stat(info);
}

Expected<fs::FileStat, Error> Dir::lstat(StringView name) const {
    const PathCString relative(name);
    struct stat info;
    if (::fstatat(fd_.get(), relative.c_str(), &info, AT_SYMLINK_NOFOLLOW) !=
        0) {
        return Unexpected(errno_error(errno, name));
    }
    return internal::make_file_stat(info);
}

Expected<Dir, Error> Dir::open_dir(StringView name) const {
    const PathCString relative(name);
    const int fd = ::openat(fd_.get(), relative.c_str(),
                            O_RDONLY | O_CLOEXEC | O_DIRECTORY);
    if (fd < 0) return Unexpected(errno_error(errno, name));
    return Dir(ScopedFd(fd));
}

Expected<ScopedFd, Error> Dir::open_file(StringView name, int flags,
                                         int mode) const {
    const PathCString relative(name);
    const int fd =
        ::openat(fd_.get(), relative.c_str(), flags | O_CLOEXEC, mode);
    if (fd < 0) return Unexpected(errno_error(errno, name));
    return ScopedFd(fd);
}

Expected<DirEntries, Error> Dir::entries() const {
    const int copy =
        ::openat(fd_.get(), ".", O_RDONLY | O_CLOEXEC | O_DIRECTORY);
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
