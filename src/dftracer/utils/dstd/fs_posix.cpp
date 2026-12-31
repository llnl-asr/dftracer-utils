// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file_probe.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/fs_internal.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/rename.h>
#include <dftracer/utils/dstd/scoped_fd.h>
#include <dftracer/utils/dstd/stat_posix.h>
#include <fcntl.h>
#include <limits.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <cerrno>
#include <cstdlib>
#include <ctime>

namespace dftracer::utils::dstd {

Expected<bool, Error> internal::make_directory(PathView path, int mode) {
    const PathCString name(path.str());
    if (::mkdir(name.c_str(), static_cast<mode_t>(mode)) == 0) return true;
    if (errno == EEXIST) return false;
    return Unexpected(errno_error(errno, path.str()));
}

Expected<internal::Symlink, Error> internal::read_symlink(PathView path) {
    const PathCString name(path.str());
    char target[PATH_MAX];
    const ssize_t size = ::readlink(name.c_str(), target, sizeof(target));
    if (size < 0) return Unexpected(errno_error(errno, path.str()));
    return Symlink{String(target, static_cast<std::size_t>(size))};
}

Expected<bool, Error> internal::make_symlink(const Symlink& link,
                                             PathView path) {
    const PathCString name(path.str());
    if (::symlink(link.target.c_str(), name.c_str()) == 0) return true;
    if (errno == EEXIST) return false;
    return Unexpected(errno_error(errno, path.str(), link.target));
}

Expected<void, Error> internal::rename_over(int from_dir, StringView from,
                                            int to_dir, StringView to) {
    const PathCString source(from);
    const PathCString target(to);
    if (detail::probed(detail::FileCall::Rename, 0, [&](std::size_t) {
            return rename_at(from_dir, source.view(), to_dir, target.view());
        }) != 0)
        return Unexpected(errno_error(errno, from, to));
    return {};
}

Expected<bool, Error> internal::rename_new(int from_dir, StringView from,
                                           int to_dir, StringView to) {
    const PathCString source(from);
    const PathCString target(to);
    if (detail::probed(detail::FileCall::Rename, 0, [&](std::size_t) {
            return rename_exclusive(from_dir, source.view(), to_dir,
                                    target.view());
        }) == 0)
        return true;
    const int error = errno;
    if (error == EEXIST) return false;
    if (error == EINVAL || error == ENOSYS || error == ENOTSUP ||
        error == EOPNOTSUPP) {
        return Unexpected(Error(
            Condition::Unsupported,
            make_message(from, to,
                         "the file system cannot rename without replacing")));
    }
    return Unexpected(errno_error(error, from, to));
}

}  // namespace dftracer::utils::dstd

namespace dftracer::utils::dstd::fs {

using internal::errno_error;
using internal::make_message;
using internal::PathCString;

namespace {

constexpr std::uint64_t NANOSECONDS_PER_SECOND = 1000000000ULL;
constexpr std::size_t COPY_BUFFER_SIZE = 64 * 1024;
constexpr std::uint32_t PERMISSION_BITS = 017777;

Error invalid_error(StringView what) {
    return Error(Condition::InvalidArgument, what);
}

}  // namespace

Expected<FileStat, Error> stat(PathView path) {
    const PathCString name(path.str());
    struct stat info;
    if (::stat(name.c_str(), &info) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return internal::make_file_stat(info);
}

Expected<FileStat, Error> lstat(PathView path) {
    const PathCString name(path.str());
    struct stat info;
    if (::lstat(name.c_str(), &info) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return internal::make_file_stat(info);
}

Expected<bool, Error> exists(PathView path) {
    const PathCString name(path.str());
    struct stat info;
    if (::stat(name.c_str(), &info) == 0) return true;
    const int error = errno;
    if (error == ENOENT || error == ENOTDIR) return false;
    return Unexpected(errno_error(error, path.str()));
}

Expected<bool, Error> create_directory(PathView path) {
    const Expected<bool, Error> made = internal::make_directory(path, 0777);
    if (!made.has_value() || *made) return made;
    return internal::accept_directory(path);
}

Expected<bool, Error> remove(PathView path) {
    const StringView bytes = internal::strip_trailing_separators(path.str());
    const Expected<FileStat, Error> found = lstat(PathView(bytes));
    if (!found) {
        if (found.error().is(Condition::NotFound)) return false;
        return Unexpected(found.error());
    }
    const PathCString name(bytes);
    const int failed =
        ::unlinkat(AT_FDCWD, name.c_str(),
                   found->kind == FileKind::Directory ? AT_REMOVEDIR : 0);
    if (failed == 0) return true;
    const int error = errno;
    if (error == ENOENT || error == ENOTDIR) return false;
    return Unexpected(errno_error(error, path.str()));
}

Expected<void, Error> rename(PathView from, PathView to) {
    return internal::rename_over(AT_FDCWD, from.str(), AT_FDCWD, to.str());
}

Expected<bool, Error> rename_no_replace(PathView from, PathView to) {
    return internal::rename_new(AT_FDCWD, from.str(), AT_FDCWD, to.str());
}

Expected<void, Error> rename_exchange(PathView a, PathView b) {
    const PathCString first(a.str());
    const PathCString second(b.str());
    if (internal::rename_swap(first.view(), second.view()) == 0) return {};
    const int error = errno;
    if (error == EINVAL || error == ENOSYS || error == ENOTSUP ||
        error == EOPNOTSUPP) {
        return Unexpected(
            Error(Condition::Unsupported,
                  make_message(a.str(), b.str(),
                               "the file system cannot swap two entries")));
    }
    return Unexpected(errno_error(error, a.str(), b.str()));
}

namespace {

ScopedFd open_fd(const PathCString& path, int flags) {
    ssize_t fd = -1;
    do {
        fd = detail::probed(detail::FileCall::Open, 0, [&](std::size_t) {
            return ::open(path.c_str(), flags | O_CLOEXEC, 0644);
        });
    } while (fd < 0 && errno == EINTR);
    return ScopedFd(static_cast<int>(fd));
}

Expected<void, Error> write_all(const ScopedFd& fd, StringView data,
                                PathView path) {
    while (!data.empty()) {
        const ssize_t put = detail::probed(
            detail::FileCall::Write, data.size(), [&](std::size_t size) {
                return ::write(fd.get(), data.data(), size);
            });
        if (put < 0 && errno == EINTR) continue;
        if (put <= 0)
            return Unexpected(errno_error(put < 0 ? errno : EIO, path.str()));
        data.remove_prefix(static_cast<std::size_t>(put));
    }
    return {};
}

/// A network disk can report a full disk only here.
Expected<void, Error> close_written(ScopedFd fd, PathView path) {
    const ssize_t status =
        detail::probed(detail::FileCall::Close, 0,
                       [&](std::size_t) { return ::close(fd.release()); });
    if (status != 0 && errno != EINTR)
        return Unexpected(errno_error(errno, path.str()));
    return {};
}

}  // namespace

Expected<void, Error> copy_file(PathView from, PathView to, CopyMode mode) {
    const PathCString source(from.str());
    const PathCString target(to.str());
    const ScopedFd in = open_fd(source, O_RDONLY);
    if (!in.valid()) return Unexpected(errno_error(errno, from.str()));
    bool created = true;
    ScopedFd out;
    if (mode == CopyMode::FailIfExists) {
        out = open_fd(target, O_WRONLY | O_CREAT | O_EXCL);
    } else {
        out = open_fd(target, O_WRONLY);
        created = false;
        if (!out.valid() && errno == ENOENT) {
            out = open_fd(target, O_WRONLY | O_CREAT | O_EXCL);
            created = true;
        }
    }
    if (!out.valid()) return Unexpected(errno_error(errno, to.str()));
    const auto fail = [&](Error error) -> Expected<void, Error> {
        if (created) ::unlink(target.c_str());
        return Unexpected(std::move(error));
    };
    struct stat in_info;
    struct stat out_info;
    if (::fstat(in.get(), &in_info) != 0) {
        return fail(errno_error(errno, from.str()));
    }
    if (::fstat(out.get(), &out_info) != 0) {
        return fail(errno_error(errno, to.str()));
    }
    if (in_info.st_dev == out_info.st_dev &&
        in_info.st_ino == out_info.st_ino) {
        return fail(invalid_error("source and target are the same file"));
    }
    if (::fchmod(out.get(), in_info.st_mode & 07777) != 0) {
        return fail(errno_error(errno, to.str()));
    }
    if (!created && ::ftruncate(out.get(), 0) != 0) {
        return fail(errno_error(errno, to.str()));
    }
    char buffer[COPY_BUFFER_SIZE];
    for (;;) {
        const ssize_t got = ::read(in.get(), buffer, sizeof buffer);
        if (got < 0) {
            if (errno == EINTR) continue;
            return fail(errno_error(errno, from.str()));
        }
        if (got == 0) break;
        const StringView read(buffer, static_cast<std::size_t>(got));
        if (auto wrote = write_all(out, read, to); !wrote)
            return fail(std::move(wrote.error()));
    }
    if (auto closed = close_written(std::move(out), to); !closed)
        return fail(std::move(closed.error()));
    return {};
}

Expected<void, Error> set_permissions(PathView path, std::uint32_t mode) {
    if ((mode & ~PERMISSION_BITS) != 0) {
        return Unexpected(invalid_error("mode has a bit above 017777"));
    }
    const PathCString name(path.str());
    if (::chmod(name.c_str(), static_cast<mode_t>(mode)) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return {};
}

Expected<void, Error> create_symlink(PathView target, PathView link) {
    const PathCString to(target.str());
    const PathCString from(link.str());
    if (::symlink(to.c_str(), from.c_str()) != 0) {
        return Unexpected(errno_error(errno, link.str(), target.str()));
    }
    return {};
}

Expected<Path, Error> absolute(PathView path) {
    if (path_detail::is_absolute(path.str(), HOST_PATH_STYLE)) {
        return Path(path);
    }
    char cwd[PATH_MAX];
    if (::getcwd(cwd, sizeof cwd) == nullptr) {
        return Unexpected(errno_error(errno, "getcwd"));
    }
    return PathView(StringView(cwd)) / path.str();
}

Expected<Path, Error> canonical(PathView path) {
    const PathCString name(path.str());
    // Not a null buffer: in a forked child under TSan, realpath is the oldest
    // one of glibc, which refuses it.
    char resolved[PATH_MAX];
    if (::realpath(name.c_str(), resolved) == nullptr) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return Path(resolved);
}

Expected<String, Error> read_file(PathView path) {
    const PathCString name(path.str());
    const ScopedFd fd = open_fd(name, O_RDONLY);
    if (!fd.valid()) return Unexpected(errno_error(errno, path.str()));
    String out;
    const int error = internal::read_to_end(fd.get(), out);
    if (error != 0) return Unexpected(errno_error(error, path.str()));
    return out;
}

namespace {

Expected<void, Error> write_with_flags(PathView path, StringView data,
                                       int flags) {
    const PathCString name(path.str());
    ScopedFd fd = open_fd(name, flags | O_WRONLY | O_CREAT);
    if (!fd.valid()) return Unexpected(errno_error(errno, path.str()));
    if (auto wrote = write_all(fd, data, path); !wrote) return wrote;
    return close_written(std::move(fd), path);
}

}  // namespace

Expected<void, Error> write_file(PathView path, StringView data) {
    return write_with_flags(path, data, O_TRUNC);
}

Expected<void, Error> append_file(PathView path, StringView data) {
    return write_with_flags(path, data, O_APPEND);
}

Expected<void, Error> sync_directory(PathView path) {
    const Expected<Dir, Error> dir = Dir::open(path);
    if (!dir) return Unexpected(dir.error());
    int error = 0;
    do {
        error = ::fsync(dir->native_handle()) == 0 ? 0 : errno;
    } while (error == EINTR);
    if (error == 0 || error == EINVAL || error == ENOTSUP ||
        error == EOPNOTSUPP)
        return {};
    return Unexpected(errno_error(error, path.str()));
}

Path temp_directory() {
    // dstd sits below common, so TMPDIR is read here and not through Env.
    const char* dir = std::getenv("TMPDIR");
    if (dir != nullptr && dir[0] != '\0') return Path(StringView(dir));
    return Path(StringView("/tmp"));
}

Expected<Path, Error> current_path() {
    char buffer[PATH_MAX];
    if (::getcwd(buffer, sizeof buffer) == nullptr) {
        return Unexpected(errno_error(errno, "getcwd"));
    }
    return Path(StringView(buffer));
}

Expected<SpaceInfo, Error> space(PathView path) {
    const PathCString name(path.str());
    struct statvfs info;
    if (::statvfs(name.c_str(), &info) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    const std::uint64_t unit =
        info.f_frsize != 0 ? info.f_frsize : info.f_bsize;
    SpaceInfo out;
    out.capacity = static_cast<std::uint64_t>(info.f_blocks) * unit;
    out.free = static_cast<std::uint64_t>(info.f_bfree) * unit;
    out.available = static_cast<std::uint64_t>(info.f_bavail) * unit;
    return out;
}

Expected<void, Error> resize_file(PathView path, std::uint64_t size) {
    const PathCString name(path.str());
    if (::truncate(name.c_str(), static_cast<off_t>(size)) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return {};
}

Expected<void, Error> set_mtime_ns(PathView path, std::uint64_t ns) {
    const PathCString name(path.str());
    struct timespec times[2];
    times[0].tv_sec = 0;
    times[0].tv_nsec = UTIME_OMIT;
    times[1].tv_sec = static_cast<time_t>(ns / NANOSECONDS_PER_SECOND);
    times[1].tv_nsec = static_cast<long>(ns % NANOSECONDS_PER_SECOND);
    if (::utimensat(AT_FDCWD, name.c_str(), times, 0) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return {};
}

}  // namespace dftracer::utils::dstd::fs
