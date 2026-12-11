// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/os.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <limits>

namespace dftracer::utils::dstd {

namespace {

constexpr std::uint64_t MAX_OFFSET =
    static_cast<std::uint64_t>(std::numeric_limits<off_t>::max());

Expected<off_t, Error> to_offset(std::uint64_t offset, std::size_t len,
                                 StringView what) {
    if (offset > MAX_OFFSET || len > MAX_OFFSET - offset) {
        return Unexpected(Error(
            Condition::InvalidArgument,
            internal::make_message(what, {}, "offset past the largest file")));
    }
    return static_cast<off_t>(offset);
}

constexpr std::uint32_t DIRECT_DEFAULT_ALIGN = 4096;

bool refuses_direct(int error) noexcept {
    return error == EINVAL || error == EOPNOTSUPP || error == ENOTSUP;
}

Error direct_refused(StringView path) {
    return Error(Condition::Unsupported,
                 internal::make_message(path, {}, "no direct I/O here"));
}

}  // namespace

File::~File() {
    if (handle_ >= 0) ::close(handle_);
}

File::File(File&& other) noexcept : handle_(other.handle_) {
    other.handle_ = -1;
}

File& File::operator=(File&& other) noexcept {
    if (this != &other) {
        if (handle_ >= 0) ::close(handle_);
        handle_ = other.handle_;
        other.handle_ = -1;
    }
    return *this;
}

Expected<int, Error> File::native_open_flags(OpenOptions options) {
    int flags = O_CLOEXEC;
    switch (options.access) {
        case Access::Read:
            flags |= O_RDONLY;
            break;
        case Access::Write:
            flags |= O_WRONLY;
            break;
        case Access::ReadWrite:
            flags |= O_RDWR;
            break;
        case Access::Append:
            flags |= O_WRONLY | O_APPEND;
            break;
    }
    if (options.caching == Caching::Bypass) {
#if defined(O_DIRECT)
        flags |= O_DIRECT;
#else
        return Unexpected(Error(Condition::Unsupported,
                                "open: no O_DIRECT flag on this system"));
#endif
    }
    if (options.creation != Creation::OpenExisting &&
        options.access == Access::Read) {
        return Unexpected(Error(Condition::InvalidArgument,
                                "open: creating or truncating needs write"));
    }
    switch (options.creation) {
        case Creation::OpenExisting:
            break;
        case Creation::IfNeeded:
            flags |= O_CREAT;
            break;
        case Creation::OnlyIfNew:
            flags |= O_CREAT | O_EXCL;
            break;
        case Creation::TruncateExisting:
            flags |= O_TRUNC;
            break;
        case Creation::AlwaysNew:
            flags |= O_CREAT | O_TRUNC;
            break;
    }
    return flags;
}

Expected<File, Error> File::open(PathView path, OpenOptions options) {
    const bool bypass = options.caching == Caching::Bypass;
#if defined(__APPLE__)
    // F_NOCACHE is set on the open file, not passed as an open flag.
    options.caching = Caching::Normal;
#endif
    auto flags = native_open_flags(options);
    if (!flags) return Unexpected(flags.error());
    const internal::PathCString c_path(path.str());
    int fd = -1;
    do {
        fd = ::open(c_path.c_str(), *flags, static_cast<mode_t>(options.mode));
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) {
        if (bypass && refuses_direct(errno)) {
            return Unexpected(direct_refused(path.str()));
        }
        return Unexpected(internal::errno_error(errno, path.str()));
    }
    File file(fd);
#if defined(__APPLE__)
    if (bypass && ::fcntl(fd, F_NOCACHE, 1) != 0) {
        const int error = errno;
        if (refuses_direct(error)) {
            return Unexpected(direct_refused(path.str()));
        }
        return Unexpected(internal::errno_error(error, path.str()));
    }
#else
    static_cast<void>(bypass);
#endif
    return file;
}

std::uint32_t File::direct_alignment(PathView path) {
#if defined(__linux__) && defined(STATX_DIOALIGN)
    const internal::PathCString c_path(path.str());
    struct statx info{};
    // A refused statx leaves the decision to the open.
    if (::statx(AT_FDCWD, c_path.c_str(), 0, STATX_DIOALIGN, &info) != 0 ||
        (info.stx_mask & STATX_DIOALIGN) == 0) {
        return DIRECT_DEFAULT_ALIGN;
    }
    if (info.stx_dio_offset_align == 0) return 0;
    return std::max(info.stx_dio_offset_align, info.stx_dio_mem_align);
#else
    static_cast<void>(path);
    return DIRECT_DEFAULT_ALIGN;
#endif
}

Expected<void, Error> File::close() noexcept {
    if (handle_ < 0) return {};
    const int fd = handle_;
    handle_ = -1;
    if (::close(fd) != 0 && errno != EINTR) {
        return Unexpected(internal::errno_error(errno, "close"));
    }
    return {};
}

namespace {

template <typename Io>
Expected<std::size_t, Error> io_at(std::uint64_t offset, std::size_t size,
                                   StringView what, Io io) {
    auto at = to_offset(offset, size, what);
    if (!at) return Unexpected(at.error());
    ssize_t n = -1;
    do {
        n = io(*at);
    } while (n < 0 && errno == EINTR);
    if (n < 0) return Unexpected(internal::errno_error(errno, what));
    return static_cast<std::size_t>(n);
}

}  // namespace

Expected<std::size_t, Error> File::read_at(std::uint64_t offset,
                                           Span<std::uint8_t> out) const {
    return io_at(offset, out.size(), "pread", [&](off_t at) {
        return ::pread(handle_, out.data(), out.size(), at);
    });
}

Expected<std::size_t, Error> File::write_at(std::uint64_t offset,
                                            ByteView data) const {
    return io_at(offset, data.size(), "pwrite", [&](off_t at) {
        return ::pwrite(handle_, data.data(), data.size(), at);
    });
}

Expected<void, Error> File::read_exact_at(std::uint64_t offset,
                                          Span<std::uint8_t> out) const {
    std::size_t done = 0;
    while (done < out.size()) {
        auto n = read_at(offset + done, out.subspan(done));
        if (!n) return Unexpected(n.error());
        if (*n == 0) {
            return Unexpected(
                Error(Condition::Io, "pread: end of file before the request"));
        }
        done += *n;
    }
    return {};
}

Expected<void, Error> File::write_all_at(std::uint64_t offset,
                                         ByteView data) const {
    std::size_t done = 0;
    while (done < data.size()) {
        auto n = write_at(offset + done,
                          ByteView(data.data() + done, data.size() - done));
        if (!n) return Unexpected(n.error());
        if (*n == 0) {
            return Unexpected(Error(Condition::Io, "pwrite: wrote 0 bytes"));
        }
        done += *n;
    }
    return {};
}

Expected<std::size_t, Error> File::read_vectored_at(
    std::uint64_t offset, Span<const Span<std::uint8_t>> buffers) const {
    struct iovec vecs[MAX_VECTORED_BUFFERS];
    const std::size_t count = std::min(buffers.size(), MAX_VECTORED_BUFFERS);
    std::size_t bytes = 0;
    for (std::size_t i = 0; i < count; ++i) {
        vecs[i].iov_base = buffers[i].data();
        vecs[i].iov_len = buffers[i].size();
        bytes += buffers[i].size();
    }
    auto at = to_offset(offset, bytes, "preadv");
    if (!at) return Unexpected(at.error());
    ssize_t n = -1;
    do {
        n = ::preadv(handle_, vecs, static_cast<int>(count), *at);
    } while (n < 0 && errno == EINTR);
    if (n < 0) return Unexpected(internal::errno_error(errno, "preadv"));
    return static_cast<std::size_t>(n);
}

Expected<std::size_t, Error> File::append(ByteView data) const {
    ssize_t n = -1;
    do {
        n = ::write(handle_, data.data(), data.size());
    } while (n < 0 && errno == EINTR);
    if (n < 0) return Unexpected(internal::errno_error(errno, "write"));
    return static_cast<std::size_t>(n);
}

Expected<fs::FileStat, Error> File::stat() const { return stat_of(handle_); }

Expected<fs::FileStat, Error> File::stat_of(NativeHandle handle) {
    struct stat st{};
    if (::fstat(handle, &st) != 0) {
        return Unexpected(internal::errno_error(errno, "fstat"));
    }
    return internal::make_file_stat(st);
}

Expected<std::size_t, Error> File::write_vectored_at(
    std::uint64_t offset, Span<const ByteView> data) const {
    struct iovec vecs[MAX_VECTORED_BUFFERS];
    const auto count = std::min(data.size(), MAX_VECTORED_BUFFERS);
    std::size_t bytes = 0;
    for (std::size_t i = 0; i < count; ++i) {
        if (data[i].size() > MAX_OFFSET - bytes)
            return Unexpected(internal::errno_error(EINVAL, "pwritev size"));
        vecs[i] = {const_cast<std::byte*>(data[i].data()), data[i].size()};
        bytes += data[i].size();
    }
    if (!bytes) return std::size_t{0};
    return io_at(offset, bytes, "pwritev", [&](off_t at) {
        return ::pwritev(handle_, vecs, static_cast<int>(count), at);
    });
}
Expected<void, Error> File::write_all_vectored_at(
    std::uint64_t offset, Span<const ByteView> data) const {
    while (true) {
        std::size_t done = 0;
        data = internal::skip_written(data, done);
        if (data.empty()) return {};
        auto n = write_vectored_at(offset, data);
        if (!n) return Unexpected(n.error());
        if (!*n)
            return Unexpected(Error(Condition::Io, "pwritev wrote zero bytes"));
        offset += *n;
        done = *n;
        data = internal::skip_written(data, done);
        if (!done) continue;
        const auto tail = data.front().subspan(done);
        auto result = write_all_at(offset, tail);
        if (!result) return result;
        offset += tail.size();
        data = data.subspan(1);
    }
}
Expected<void, Error> File::advise(Advice advice) const {
    return advise(advice, 0, 0);
}

Expected<void, Error> File::advise(Advice advice, std::uint64_t offset,
                                   std::uint64_t length) const {
    auto at = to_offset(offset, length, "advise");
    if (!at) return Unexpected(at.error());
#if defined(__linux__)
    int hint = POSIX_FADV_NORMAL;
    switch (advice) {
        case Advice::Normal:
            break;
        case Advice::Sequential:
            hint = POSIX_FADV_SEQUENTIAL;
            break;
        case Advice::Random:
            hint = POSIX_FADV_RANDOM;
            break;
        case Advice::WillNeed:
            hint = POSIX_FADV_WILLNEED;
            break;
        case Advice::DontNeed:
            hint = POSIX_FADV_DONTNEED;
            break;
    }
    int rc = ::posix_fadvise(handle_, *at, static_cast<off_t>(length), hint);
    if (rc) return Unexpected(internal::errno_error(rc, "posix_fadvise"));
#elif defined(__APPLE__)
    if (advice == Advice::DontNeed) return {};
    if (advice == Advice::WillNeed) {
        if (!length) {
            auto end = size();
            if (!end) return Unexpected(end.error());
            length = *end > offset ? *end - offset : 0;
        }
        struct radvisory range{*at,
                               static_cast<int>(std::min<std::uint64_t>(
                                   length, std::numeric_limits<int>::max()))};
        if (::fcntl(handle_, F_RDADVISE, &range) < 0)
            return Unexpected(internal::errno_error(errno, "F_RDADVISE"));
    } else if (::fcntl(handle_, F_RDAHEAD, advice != Advice::Random) < 0)
        return Unexpected(internal::errno_error(errno, "F_RDAHEAD"));
#else
    (void)advice;
    return Unexpected(internal::errno_error(ENOTSUP, "advise"));
#endif
    return {};
}
Expected<void, Error> File::preallocate(std::uint64_t offset,
                                        std::uint64_t length) const {
    auto at = to_offset(offset, length, "preallocate");
    if (!at) return Unexpected(at.error());
    if (!length) return {};
#if defined(__linux__)
    if (::fallocate(handle_, FALLOC_FL_KEEP_SIZE, *at,
                    static_cast<off_t>(length)) < 0)
        return Unexpected(internal::errno_error(errno, "fallocate"));
#elif defined(__APPLE__)
    // F_PEOFPOSMODE extends allocation from the physical end of the file.
    struct stat st{};
    if (::fstat(handle_, &st) < 0)
        return Unexpected(internal::errno_error(errno, "fstat"));
    constexpr std::uint64_t STAT_BLOCK_BYTES = 512;
    auto allocated =
        static_cast<std::uint64_t>(st.st_blocks) * STAT_BLOCK_BYTES;
    if (offset + length <= allocated) return {};
    fstore_t store{};
    store.fst_flags = F_ALLOCATECONTIG | F_ALLOCATEALL;
    store.fst_posmode = F_PEOFPOSMODE;
    store.fst_length = static_cast<off_t>(offset + length - allocated);
    if (::fcntl(handle_, F_PREALLOCATE, &store) < 0) {
        store.fst_flags = F_ALLOCATEALL;
        if (::fcntl(handle_, F_PREALLOCATE, &store) < 0)
            return Unexpected(internal::errno_error(errno, "F_PREALLOCATE"));
    }
#else
    return Unexpected(internal::errno_error(ENOTSUP, "preallocate"));
#endif
    return {};
}
Expected<void, Error> File::punch_hole(std::uint64_t offset,
                                       std::uint64_t length) const {
    auto at = to_offset(offset, length, "punch hole");
    if (!at) return Unexpected(at.error());
    if (!length) return {};
#if defined(__linux__)
    if (::fallocate(handle_, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, *at,
                    static_cast<off_t>(length)) < 0)
        return Unexpected(internal::errno_error(errno, "punch hole"));
#elif defined(__APPLE__)
    struct stat st{};
    if (::fstat(handle_, &st) < 0)
        return Unexpected(internal::errno_error(errno, "fstat"));
    auto block = static_cast<std::uint64_t>(st.st_blksize);
    auto end = offset + length;
    auto begin = offset + (block - offset % block) % block;
    end -= end % block;
    if (end <= begin) return {};
    fpunchhole_t hole{};
    hole.fp_offset = static_cast<off_t>(begin);
    hole.fp_length = static_cast<off_t>(end - begin);
    if (::fcntl(handle_, F_PUNCHHOLE, &hole) < 0)
        return Unexpected(internal::errno_error(errno, "F_PUNCHHOLE"));
#else
    return Unexpected(internal::errno_error(ENOTSUP, "punch hole"));
#endif
    return {};
}

Expected<bool, Error> File::try_lock() const {
    int rc = -1;
    do {
        rc = ::flock(handle_, LOCK_EX | LOCK_NB);
    } while (rc != 0 && errno == EINTR);
    if (rc == 0) return true;
    if (errno == EWOULDBLOCK) return false;
    return Unexpected(internal::errno_error(errno, "flock"));
}

Expected<void, Error> File::unlock() const {
    int rc = -1;
    do {
        rc = ::flock(handle_, LOCK_UN);
    } while (rc != 0 && errno == EINTR);
    if (rc != 0) return Unexpected(internal::errno_error(errno, "flock"));
    return {};
}

Expected<std::uint64_t, Error> File::size() const {
    struct stat st{};
    if (::fstat(handle_, &st) != 0) {
        return Unexpected(internal::errno_error(errno, "fstat"));
    }
    return static_cast<std::uint64_t>(st.st_size);
}

Expected<void, Error> File::resize(std::uint64_t size) const {
    auto length = to_offset(size, 0, "ftruncate");
    if (!length) return Unexpected(length.error());
    int rc = -1;
    do {
        rc = ::ftruncate(handle_, *length);
    } while (rc != 0 && errno == EINTR);
    if (rc != 0) return Unexpected(internal::errno_error(errno, "ftruncate"));
    return {};
}

Expected<void, Error> File::sync(SyncMode mode) const {
    int rc = -1;
    do {
#if defined(__APPLE__)
        rc = ::fsync(handle_);
#else
        rc = mode == SyncMode::Data ? ::fdatasync(handle_) : ::fsync(handle_);
#endif
    } while (rc != 0 && errno == EINTR);
    if (rc != 0) {
        return Unexpected(internal::errno_error(
            errno, mode == SyncMode::Data ? "fdatasync" : "fsync"));
    }
    return {};
}

}  // namespace dftracer::utils::dstd
