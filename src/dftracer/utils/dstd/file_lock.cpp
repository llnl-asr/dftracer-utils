// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file_lock.h>
#include <sys/file.h>
#include <unistd.h>

#if defined(__EMSCRIPTEN__)
#include <dftracer/utils/dstd/no_destructor.h>
#include <sys/stat.h>

#include <algorithm>
#include <cerrno>
#include <condition_variable>
#include <mutex>
#include <vector>
#endif

namespace dftracer::utils::dstd::internal {

#if defined(__EMSCRIPTEN__)

namespace {

struct HeldLock {
    dev_t device;
    ino_t inode;
    int fd;
    bool is_shared;
};

struct LockTable {
    std::mutex mu;
    std::condition_variable freed;
    // Not a dstd::Vector, which charges the pool of whoever locks first.
    std::vector<HeldLock> held;

    void drop(int fd) {
        const auto end =
            std::remove_if(held.begin(), held.end(),
                           [&](const HeldLock& lock) { return lock.fd == fd; });
        if (end == held.end()) return;
        held.erase(end, held.end());
        freed.notify_all();
    }
};

LockTable& lock_table() {
    static NoDestructor<LockTable> table;
    return *table;
}

}  // namespace

int lock_file(int fd, int operation) noexcept {
    struct stat st;
    if (::fstat(fd, &st) != 0) return -1;
    const bool is_shared = (operation & LOCK_SH) != 0;
    LockTable& table = lock_table();
    std::unique_lock<std::mutex> guard(table.mu);
    // As flock does, a change of mode gives up the old lock first.
    table.drop(fd);
    if ((operation & LOCK_UN) != 0) return 0;
    const auto is_busy = [&] {
        return std::any_of(
            table.held.begin(), table.held.end(), [&](const HeldLock& lock) {
                return lock.device == st.st_dev && lock.inode == st.st_ino &&
                       !(is_shared && lock.is_shared);
            });
    };
    while (is_busy()) {
        if ((operation & LOCK_NB) != 0) {
            errno = EWOULDBLOCK;
            return -1;
        }
        table.freed.wait(guard);
    }
    table.held.push_back({st.st_dev, st.st_ino, fd, is_shared});
    return 0;
}

int close_file(int fd) noexcept {
    {
        LockTable& table = lock_table();
        const std::lock_guard<std::mutex> guard(table.mu);
        table.drop(fd);
    }
    return ::close(fd);
}

#else

int lock_file(int fd, int operation) noexcept { return ::flock(fd, operation); }

int close_file(int fd) noexcept { return ::close(fd); }

#endif

}  // namespace dftracer::utils::dstd::internal
