// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/rename.h>
#include <dftracer/utils/dstd/vector.h>
#include <fcntl.h>
#include <file.h>
#include <paths.h>
#include <stdio.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstddef>
#include <memory>
#include <mutex>
#include <string_view>
#include <utility>

// Null in a program without WasmFS, where one thread runs every file call.
namespace wasmfs::path {
__attribute__((weak)) ParsedParent parseParent(std::string_view,
                                               __wasi_fd_t basefd);
}

namespace dftracer::utils::dstd::internal {

namespace {

using Folder = std::shared_ptr<wasmfs::Directory>;

// A lookup in WasmFS locks a folder and then its child, but a rename locks a
// folder and then the folders above it, so the two can block each other. This
// takes every lock of a rename before it, from the root down.
class RenameLocks {
   public:
    RenameLocks(int from_dir, CStringView from, int to_dir, CStringView to)
        : one_rename_(mu_) {
        if (&wasmfs::path::parseParent == nullptr) return;
        for (;;) {
            const Folder source = folder_of(from_dir, from);
            if (!source) return;
            const Folder target = folder_of(to_dir, to);
            if (!target) return;
            lock_from_root(source);
            lock_from_root(target);
            // Another thread can replace a folder before its lock is taken.
            if (folder_of(from_dir, from) == source &&
                folder_of(to_dir, to) == target)
                return;
            locks_.clear();
            folders_.clear();
        }
    }

    /// The errno of a path whose folder is not there, else 0.
    int error() const { return error_; }

   private:
    Folder folder_of(int dir, CStringView name) {
        auto parsed = wasmfs::path::parseParent(name.c_str(), dir);
        error_ = static_cast<int>(-parsed.getError());
        return error_ != 0 ? nullptr : parsed.getParentChild().first;
    }

    void lock_from_root(Folder at) {
        const std::size_t first = folders_.size();
        // The root is its own parent, and a removed folder has none.
        for (Folder below; at && at != below;) {
            folders_.push_back(at);
            below = std::exchange(at, at->locked().getParent());
        }
        for (std::size_t i = folders_.size(); i-- > first;) {
            locks_.push_back(folders_[i]->locked());
        }
    }

    static constinit std::mutex mu_;
    std::lock_guard<std::mutex> one_rename_;
    Vector<Folder> folders_;
    Vector<wasmfs::Directory::Handle> locks_;
    int error_ = 0;
};

constinit std::mutex RenameLocks::mu_;

int rename_locked(const RenameLocks& locks, int from_dir, CStringView from,
                  int to_dir, CStringView to) noexcept {
    if (locks.error() != 0) {
        errno = locks.error();
        return -1;
    }
    // WasmFS crashes on a target folder that lost its name. It finds no "."
    // in it, so this fails with ENOENT.
    struct stat st;
    if (to.c_str()[0] != '/' && ::fstatat(to_dir, ".", &st, 0) != 0) return -1;
    return ::renameat(from_dir, from.c_str(), to_dir, to.c_str());
}

}  // namespace

int rename_at(int from_dir, CStringView from, int to_dir,
              CStringView to) noexcept {
    const RenameLocks locks(from_dir, from, to_dir, to);
    return rename_locked(locks, from_dir, from, to_dir, to);
}

// Emscripten has no renameat2 and no hard links. An empty file that takes the
// name first would be atomic, but a reader could open it, so this checks under
// a lock that every exclusive rename of the process takes.
int rename_exclusive(int from_dir, CStringView from, int to_dir,
                     CStringView to) noexcept {
    const RenameLocks locks(from_dir, from, to_dir, to);
    struct stat st;
    if (::fstatat(from_dir, from.c_str(), &st, AT_SYMLINK_NOFOLLOW) != 0)
        return -1;
    if (::fstatat(to_dir, to.c_str(), &st, AT_SYMLINK_NOFOLLOW) == 0) {
        errno = EEXIST;
        return -1;
    }
    if (errno != ENOENT) return -1;
    return rename_locked(locks, from_dir, from, to_dir, to);
}

int rename_swap(CStringView, CStringView) noexcept {
    errno = ENOSYS;
    return -1;
}

}  // namespace dftracer::utils::dstd::internal
