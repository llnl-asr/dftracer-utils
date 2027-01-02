// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/file_lock.h>
#include <dftracer/utils/dstd/file_probe.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/rename.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <limits>
#include <mutex>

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

/// The error of a space call, where a file system that cannot do it is
/// Unsupported.
[[maybe_unused]] Error space_error(int error, StringView what) {
    if (error == EINVAL || error == ENOTSUP || error == EOPNOTSUPP)
        return Error(
            Condition::Unsupported,
            internal::make_message(what, {}, internal::errno_text(error)));
    return internal::errno_error(error, what);
}

/// Runs a space call until a signal no longer stops it.
template <class Call>
Expected<void, Error> space_call(StringView what, Call call) {
    int rc = -1;
    do {
        rc = call();
    } while (rc < 0 && errno == EINTR);
    if (rc < 0) return Unexpected(space_error(errno, what));
    return {};
}

#if defined(__linux__)
/// fallocate with @p mode over @p length bytes from @p offset.
Expected<void, Error> fallocate_range(int fd, int mode, std::uint64_t offset,
                                      std::uint64_t length, StringView what) {
    auto at = to_offset(offset, length, what);
    if (!at) return Unexpected(at.error());
    if (!length) return {};
    return space_call(what, [&] {
        return ::fallocate(fd, mode, *at, static_cast<off_t>(length));
    });
}
#endif

}  // namespace

File::~File() {
    if (is_open()) internal::close_file(handle_);
}

File::File(File&& other) noexcept : handle_(other.handle_) {
    other.handle_ = INVALID_HANDLE;
}

File& File::operator=(File&& other) noexcept {
    if (this != &other) {
        if (is_open()) internal::close_file(handle_);
        handle_ = other.handle_;
        other.handle_ = INVALID_HANDLE;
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

Expected<File, Error> File::open_at(const File& dir, StringView name,
                                    OpenOptions options) {
    if (options.caching == Caching::Bypass) {
        return Unexpected(Error(Condition::Unsupported,
                                "open_at: no cache bypass relative to a "
                                "directory"));
    }
    auto flags = native_open_flags(options);
    if (!flags) return Unexpected(flags.error());
    const internal::PathCString c_name(name);
    int fd = -1;
    do {
        fd = ::openat(dir.handle_, c_name.c_str(), *flags,
                      static_cast<mode_t>(options.mode));
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) return Unexpected(internal::errno_error(errno, name));
    return File(fd);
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
    if (!is_open()) return {};
    const int fd = handle_;
    handle_ = INVALID_HANDLE;
    const ssize_t status =
        detail::probed(detail::FileCall::Close, 0,
                       [fd](std::size_t) { return internal::close_file(fd); });
    if (status != 0 && errno != EINTR) {
        return Unexpected(internal::errno_error(errno, "close"));
    }
    return {};
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
namespace {
std::atomic<std::int64_t> g_disk_room{-1};

bool take_disk_room(std::size_t bytes) noexcept {
    const auto need = static_cast<std::int64_t>(bytes);
    std::int64_t room = g_disk_room.load(std::memory_order_relaxed);
    while (room >= 0) {
        if (need > room) {
            errno = ENOSPC;
            return false;
        }
        if (g_disk_room.compare_exchange_weak(room, room - need,
                                              std::memory_order_relaxed))
            break;
    }
    return true;
}

struct FaultPlan {
    /// The calls up to and with the one that takes the fault. The mutex guards
    /// every change of a plan.
    std::atomic<std::uint32_t> left{0};
    detail::FileFault fault = detail::FileFault::None;
    void (*before)() = nullptr;
};
std::mutex g_fault_mutex;
FaultPlan g_fault_plans[static_cast<std::size_t>(detail::FileCall::IoOp) + 1];
std::atomic<bool> g_cuts_writes{false};
std::atomic<std::uint32_t> g_cut_calls{0};
std::atomic<std::uint32_t> g_short_writes{0};
}  // namespace

void detail::set_disk_room(std::int64_t bytes) noexcept {
    g_disk_room.store(bytes, std::memory_order_relaxed);
}

void detail::plan_file_fault(FileCall call, FileFault fault, std::uint32_t skip,
                             void (*before)()) noexcept {
    FaultPlan& plan = g_fault_plans[static_cast<std::size_t>(call)];
    const std::lock_guard<std::mutex> lock(g_fault_mutex);
    plan.fault = fault;
    plan.before = before;
    plan.left.store(skip + 1);
}

bool detail::drop_file_fault(FileCall call) noexcept {
    const std::lock_guard<std::mutex> lock(g_fault_mutex);
    return g_fault_plans[static_cast<std::size_t>(call)].left.exchange(0) == 0;
}

std::uint32_t detail::cut_writes(bool is_on) noexcept {
    if (is_on) g_short_writes.store(0);
    g_cuts_writes.store(is_on);
    return g_short_writes.load();
}

detail::FileFault detail::take_file_fault(FileCall call) noexcept {
    FaultPlan& plan = g_fault_plans[static_cast<std::size_t>(call)];
    if (plan.left.load() != 0) {
        std::unique_lock<std::mutex> lock(g_fault_mutex);
        if (plan.left.load() != 0 && plan.left.fetch_sub(1) == 1) {
            const FileFault fault = plan.fault;
            void (*const before)() = plan.before;
            lock.unlock();
            if (before != nullptr) before();
            return fault;
        }
    }
    if (call != FileCall::Write || !g_cuts_writes.load())
        return FileFault::None;
    switch (g_cut_calls.fetch_add(1) % 3) {
        case 0:
            return FileFault::Interrupted;
        case 1:
            g_short_writes.fetch_add(1);
            return FileFault::Short;
        default:
            return FileFault::None;
    }
}
#endif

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

/// One pwritev of @p data with the first @p skip bytes left out.
Expected<std::size_t, Error> pwritev_skip(int handle, std::uint64_t offset,
                                          std::size_t skip,
                                          Span<const ByteView> data) {
    struct iovec vecs[File::MAX_VECTORED_BUFFERS];
    const auto most = std::min(data.size(), File::MAX_VECTORED_BUFFERS);
    std::size_t bytes = 0;
    std::size_t count = 0;
    for (; count < most && bytes < File::MAX_IO_BYTES; ++count) {
        const std::size_t i = count;
        ByteView part = i == 0 ? data[i].subspan(skip) : data[i];
        part =
            part.subspan(0, std::min(part.size(), File::MAX_IO_BYTES - bytes));
        vecs[i] = {const_cast<std::byte*>(part.data()), part.size()};
        bytes += part.size();
    }
    if (!bytes) return std::size_t{0};
    return io_at(offset, bytes, "pwritev", [&](off_t at) {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        if (!take_disk_room(bytes)) return ssize_t{-1};
#endif
        return detail::probed(
            detail::FileCall::Write, bytes, [&](std::size_t size) {
                if (size == bytes)
                    return ::pwritev(handle, vecs, static_cast<int>(count), at);
                // Only a probe asks for less.
                std::size_t i = 0;
                while (vecs[i].iov_len == 0) ++i;
                return ::pwrite(handle, vecs[i].iov_base,
                                std::min(size, vecs[i].iov_len), at);
            });
    });
}

}  // namespace

Expected<std::size_t, Error> File::read_at(std::uint64_t offset,
                                           Span<std::uint8_t> out) const {
    out = out.first(std::min(out.size(), MAX_IO_BYTES));
    return io_at(offset, out.size(), "pread", [&](off_t at) {
        return ::pread(handle_, out.data(), out.size(), at);
    });
}

Expected<std::size_t, Error> File::write_at(std::uint64_t offset,
                                            ByteView data) const {
    data = data.subspan(0, std::min(data.size(), MAX_IO_BYTES));
    return io_at(offset, data.size(), "pwrite", [&](off_t at) {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        if (!take_disk_room(data.size())) return ssize_t{-1};
#endif
        return detail::probed(
            detail::FileCall::Write, data.size(), [&](std::size_t size) {
                return ::pwrite(handle_, data.data(), size, at);
            });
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
    const std::size_t most = std::min(buffers.size(), MAX_VECTORED_BUFFERS);
    std::size_t bytes = 0;
    std::size_t count = 0;
    for (; count < most && bytes < MAX_IO_BYTES; ++count) {
        const std::size_t size =
            std::min(buffers[count].size(), MAX_IO_BYTES - bytes);
        vecs[count] = {buffers[count].data(), size};
        bytes += size;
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
        n = detail::probed(detail::FileCall::Write, data.size(),
                           [&](std::size_t size) {
                               return ::write(handle_, data.data(), size);
                           });
    } while (n < 0 && errno == EINTR);
    if (n < 0) return Unexpected(internal::errno_error(errno, "write"));
    return static_cast<std::size_t>(n);
}

Expected<fs::FileStat, Error> File::stat() const { return stat_of(handle_); }

Expected<fs::FileStat, Error> File::stat_at(StringView name) const {
    const internal::PathCString c_name(name);
    struct stat st{};
    if (::fstatat(handle_, c_name.c_str(), &st, AT_SYMLINK_NOFOLLOW) != 0) {
        return Unexpected(internal::errno_error(errno, name));
    }
    return internal::make_file_stat(st);
}

Expected<std::uint64_t, Error> File::link_count() const {
    struct stat st{};
    if (::fstat(handle_, &st) != 0) {
        return Unexpected(internal::errno_error(errno, "fstat"));
    }
    return static_cast<std::uint64_t>(st.st_nlink);
}

Expected<void, Error> File::remove_at(StringView name) const {
    const internal::PathCString c_name(name);
    if (::unlinkat(handle_, c_name.c_str(), 0) != 0) {
        return Unexpected(internal::errno_error(errno, name));
    }
    return {};
}

Expected<void, Error> File::rename_at(StringView from, StringView to) const {
    const internal::PathCString c_from(from);
    const internal::PathCString c_to(to);
    const int status = internal::probed_rename(
        internal::rename_at, handle_, c_from.view(), handle_, c_to.view());
    if (status != 0) {
        return Unexpected(internal::errno_error(errno, from));
    }
    return {};
}

Expected<fs::FileStat, Error> File::stat_of(NativeHandle handle) {
    struct stat st{};
    if (::fstat(handle, &st) != 0) {
        return Unexpected(internal::errno_error(errno, "fstat"));
    }
    return internal::make_file_stat(st);
}

Expected<std::size_t, Error> File::write_vectored_at(
    std::uint64_t offset, Span<const ByteView> data) const {
    return pwritev_skip(handle_, offset, 0, data);
}
Expected<void, Error> File::write_all_vectored_at(
    std::uint64_t offset, Span<const ByteView> data) const {
    std::size_t skip = 0;
    while (true) {
        data = internal::skip_written(data, skip);
        if (data.empty()) return {};
        auto n = pwritev_skip(handle_, offset, skip, data);
        if (!n) return Unexpected(n.error());
        if (!*n)
            return Unexpected(Error(Condition::Io, "pwritev wrote zero bytes"));
        offset += *n;
        skip += *n;
    }
}
Expected<void, Error> File::advise(Advice advice) const {
    return advise(advice, 0, 0);
}

Expected<void, Error> File::advise(Advice advice, std::uint64_t offset,
                                   std::uint64_t length) const {
    auto at = to_offset(offset, length, "advise");
    if (!at) return Unexpected(at.error());
#if defined(__linux__) || defined(__EMSCRIPTEN__)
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
#if defined(__linux__)
    return fallocate_range(handle_, FALLOC_FL_KEEP_SIZE, offset, length,
                           "preallocate");
#elif defined(__APPLE__)
    auto at = to_offset(offset, length, "preallocate");
    if (!at) return Unexpected(at.error());
    if (!length) return {};
    // F_PEOFPOSMODE counts from the physical end of the file, which is what
    // st_blocks measures. Holes and earlier reservations are both in it.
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
    const auto allocate = [&](std::uint32_t flags) {
        store.fst_flags = flags;
        return space_call("F_PREALLOCATE", [&] {
            return ::fcntl(handle_, F_PREALLOCATE, &store);
        });
    };
    if (allocate(F_ALLOCATECONTIG | F_ALLOCATEALL)) return {};
    return allocate(F_ALLOCATEALL);
#else
    (void)offset;
    (void)length;
    return Unexpected(internal::errno_error(ENOTSUP, "preallocate"));
#endif
}
Expected<void, Error> File::punch_hole(std::uint64_t offset,
                                       std::uint64_t length) const {
#if defined(__linux__)
    return fallocate_range(handle_, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE,
                           offset, length, "punch hole");
#elif defined(__APPLE__)
    auto at = to_offset(offset, length, "punch hole");
    if (!at) return Unexpected(at.error());
    if (!length) return {};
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
    return space_call("F_PUNCHHOLE",
                      [&] { return ::fcntl(handle_, F_PUNCHHOLE, &hole); });
#else
    (void)offset;
    (void)length;
    return Unexpected(internal::errno_error(ENOTSUP, "punch hole"));
#endif
}

namespace {

Expected<bool, Error> try_flock(NativeHandle handle, int mode) {
    int rc = -1;
    do {
        rc = internal::lock_file(handle, mode | LOCK_NB);
    } while (rc != 0 && errno == EINTR);
    if (rc == 0) return true;
    if (errno == EWOULDBLOCK) return false;
    return Unexpected(internal::errno_error(errno, "flock"));
}

}  // namespace

Expected<bool, Error> File::try_lock() const {
    return try_flock(handle_, LOCK_EX);
}

Expected<bool, Error> File::try_lock_shared() const {
    return try_flock(handle_, LOCK_SH);
}

Expected<void, Error> File::lock() const {
    int rc = -1;
    do {
        rc = internal::lock_file(handle_, LOCK_EX);
    } while (rc != 0 && errno == EINTR);
    if (rc != 0) return Unexpected(internal::errno_error(errno, "flock"));
    return {};
}

Expected<void, Error> File::unlock() const {
    int rc = -1;
    do {
        rc = internal::lock_file(handle_, LOCK_UN);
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

Expected<void, Error> File::touch() const {
    if (::futimens(handle_, nullptr) != 0)
        return Unexpected(internal::errno_error(errno, "futimens"));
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
