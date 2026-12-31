// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/stat_posix.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <limits>

#if __has_include(<execinfo.h>)
#include <execinfo.h>
#define DFTRACER_UTILS_DSTD_HAS_BACKTRACE 1
#endif

namespace dftracer::utils::dstd::internal {

namespace {

constexpr std::uint64_t NANOSECONDS_PER_SECOND = 1000000000ULL;

fs::FileKind kind_from_mode(std::uint32_t mode) noexcept {
    if (S_ISREG(mode)) return fs::FileKind::File;
    if (S_ISDIR(mode)) return fs::FileKind::Directory;
    if (S_ISLNK(mode)) return fs::FileKind::Symlink;
    return fs::FileKind::Other;
}

std::uint64_t mtime_nanoseconds(const struct stat& info) noexcept {
#if defined(__APPLE__)
    const auto& time = info.st_mtimespec;
#else
    const auto& time = info.st_mtim;
#endif
    return static_cast<std::uint64_t>(time.tv_sec) * NANOSECONDS_PER_SECOND +
           static_cast<std::uint64_t>(time.tv_nsec);
}

// strerror_r returns the text in glibc and a status in POSIX.
[[maybe_unused]] StringView error_text(StringView text, StringView) {
    return text;
}
[[maybe_unused]] StringView error_text(int status, StringView buffer) {
    return status == 0 ? buffer : StringView("unknown error");
}

}  // namespace

std::size_t open_file_limit() noexcept {
    constexpr std::size_t MOST = std::numeric_limits<std::size_t>::max();
    rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) return MOST;
    return static_cast<std::size_t>(std::min<rlim_t>(limit.rlim_cur, MOST));
}

std::size_t free_files(std::size_t enough) noexcept {
    constexpr std::size_t MOST = std::numeric_limits<int>::max();
    std::size_t free = 0;
    // A new file takes the lowest free number, so the high ones are free.
    for (std::size_t fd = std::min(open_file_limit(), MOST);
         fd > 0 && free < enough; --fd)
        if (::fcntl(static_cast<int>(fd - 1), F_GETFD) == -1) ++free;
    return free;
}

int write_all(int fd, StringView text) noexcept {
    while (!text.empty()) {
        const ssize_t wrote = ::write(fd, text.data(), text.size());
        if (wrote < 0 && errno == EINTR) continue;
        if (wrote <= 0) return wrote < 0 ? errno : EIO;
        text.remove_prefix(static_cast<std::size_t>(wrote));
    }
    return 0;
}

void write_backtrace([[maybe_unused]] int fd) noexcept {
#ifdef DFTRACER_UTILS_DSTD_HAS_BACKTRACE
    constexpr int FRAME_LIMIT = 64;
    void* frames[FRAME_LIMIT];
    const int count = ::backtrace(frames, FRAME_LIMIT);
    ::backtrace_symbols_fd(frames, count, fd);
#endif
}

Path large_temp_directory() { return Path("/var/tmp"); }

Expected<void, Error> check_can_add_files(CStringView dir) {
    if (::access(dir.c_str(), W_OK | X_OK) == 0) return {};
    const int error = errno;
    return Unexpected(error_with_text(error, errno_text(error)));
}

int remove_empty_directory(CStringView path) noexcept {
    return ::rmdir(path.c_str()) == 0 ? 0 : errno;
}

int remove_file(CStringView path) noexcept {
    return ::unlink(path.c_str()) == 0 ? 0 : errno;
}

bool has_offsets(NativeHandle file) noexcept {
    return ::lseek(file, 0, SEEK_CUR) >= 0;
}

bool keeps_position(NativeHandle /*file*/) noexcept { return true; }

std::FILE* open_stream(CStringView path, bool appends) noexcept {
    return std::fopen(path.c_str(), appends ? "ab" : "wb");
}

bool is_terminal(std::FILE* file) noexcept {
    return ::isatty(::fileno(file)) != 0;
}

bool has_lost_reader(std::FILE* file) noexcept {
    struct pollfd state{::fileno(file), POLLOUT, 0};
    return ::poll(&state, 1, 0) > 0 &&
           (state.revents & (POLLERR | POLLHUP)) != 0;
}

fs::FileStat make_file_stat(const struct stat& info) noexcept {
    fs::FileStat out;
    out.size = static_cast<std::uint64_t>(info.st_size);
    out.mtime_ns = mtime_nanoseconds(info);
    out.id.dev = static_cast<std::uint64_t>(info.st_dev);
    out.id.ino = static_cast<std::uint64_t>(info.st_ino);
    out.mode = static_cast<std::uint32_t>(info.st_mode);
    out.kind = kind_from_mode(out.mode);
    return out;
}

std::tm local_time(std::time_t time) noexcept {
    std::tm out{};
    ::localtime_r(&time, &out);
    return out;
}

StringView environment_value(CStringView name) {
    const char* value = std::getenv(name.c_str());
    return value == nullptr ? StringView() : StringView(value);
}

void set_environment(CStringView name, CStringView value) noexcept {
    (void)::setenv(name.c_str(), value.c_str(), 1);
}

String errno_text(int error) {
    char buffer[256] = {};
    // The call fills the buffer, so its result comes before the view of it.
    const auto result = ::strerror_r(error, buffer, sizeof(buffer));
    return String(error_text(result, buffer));
}

int read_to_end(int fd, String& out) {
    char chunk[64 * 1024];
    for (;;) {
        const ssize_t got = ::read(fd, chunk, sizeof(chunk));
        if (got == 0) return 0;
        if (got > 0)
            out.append(chunk, static_cast<std::size_t>(got));
        else if (errno != EINTR)
            return errno;
    }
}

}  // namespace dftracer::utils::dstd::internal
