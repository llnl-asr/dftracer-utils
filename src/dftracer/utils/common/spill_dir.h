// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_SPILL_DIR_H
#define DFTRACER_UTILS_COMMON_SPILL_DIR_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <unistd.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftracer::utils::common {

/// The directory every spill file goes to: DFTRACER_UTILS_SPILL_DIR when set,
/// else the first of these that is writable and not RAM-backed: FLUX_JOB_TMPDIR
/// and TMPDIR (not /tmp or the one macOS sets itself), local_spill_root(), the
/// system temp directory, detail::spill_fallbacks(). Created if missing, and
/// always absolute. A set
/// variable that cannot be used is an IO error naming the directory and the
/// variable, with no fallback; so is no directory off RAM. A bad
/// DFTRACER_UTILS_SPILL_LIMIT is the error of spill_limit().
dstd::Result<dstd::Path> spill_dir();

/// True when `dir` is on a RAM-backed file system (tmpfs). Decided once per
/// directory. The first such directory logs one warning per process naming it
/// and DFTRACER_UTILS_SPILL_DIR. Thread safe.
bool spill_dir_in_memory(dstd::PathView dir);

/// The error of a failed operation on a temporary file or directory: what
/// could not be done ("write a file in"), `dir`, the reason of `cause` and how
/// to go on. A full disk stays NoSpace, and a path that is missing or not valid
/// is an Io error, since no argument of the caller is at fault.
dstd::Unexpected<dstd::Error> spill_error(dstd::StringView what,
                                          dstd::PathView dir,
                                          const dstd::Error& cause);

/// A temporary file that is complete, with the bytes written to it.
struct RunFile {
    dstd::Path path;
    std::uint64_t bytes = 0;
};

/// An Io error when the file at `path` is shorter than the `written` bytes that
/// went to it: a cut after a whole record would else read as its end.
dstd::Result<void> check_spill_size(dstd::PathView path, std::uint64_t written,
                                    std::uint64_t size);

/// What DFTRACER_UTILS_SPILL_LIMIT asks for. Both at zero is no limit.
struct SpillLimit {
    /// The part that may go, in percent, of the space that was free when the
    /// process began to spill to the directory with no spill byte held in it.
    /// Writes that run at the same moment can pass it by their own bytes.
    double percent = 0;
    /// The live spill bytes this process may have.
    std::uint64_t bytes = 0;
};

/// The limit that is set, else DEFAULT_SPILL_LIMIT. An InvalidArgument error
/// that names the variable when its value is no limit.
dstd::Result<SpillLimit> spill_limit();

struct SpillFolder;

/// Live bytes of spill files, added to the process-wide @ref
/// memory::detail::ExternalSlot named "spill" and taken back on destruction.
/// They count toward the memory budget only when the directory is RAM-backed
/// (see spill_dir_in_memory()). admit() and release() are thread safe and take
/// no lock.
class SpillCharge {
   public:
    /// For files in `dir`, which spill_dir() gave, under the limit now set.
    explicit SpillCharge(dstd::PathView dir);
    ~SpillCharge();
    SpillCharge(const SpillCharge&) = delete;
    SpillCharge& operator=(const SpillCharge&) = delete;

    /// Charges `bytes` that the caller is about to write to a file, up to its
    /// offset `end`. Past the @ref SpillLimit it charges nothing and gives a
    /// NoSpace error, and past the file size limit of the process, where the
    /// write would raise SIGXFSZ, an Io error. Reads the free space once in a
    /// while, so call it where a write may block.
    dstd::Result<void> admit(std::uint64_t bytes, std::uint64_t end);
    /// Take back `bytes`, or what is charged when that is less.
    void release(std::uint64_t bytes) noexcept;
    std::uint64_t bytes() const noexcept {
        return bytes_.load(std::memory_order_relaxed);
    }

   private:
    void show(std::ptrdiff_t delta) noexcept;

    dstd::SharedPtr<SpillFolder> folder_;
    SpillLimit limit_;
    std::uint64_t file_limit_;
    std::atomic<std::uint64_t> bytes_{0};
};

/// The bytes of the spill files of this process.
struct SpillBytes {
    std::uint64_t live = 0;
    /// Every byte that a write got room for so far, also of files that are
    /// gone and of writes that failed. Never falls, and starts at zero in a
    /// forked child.
    std::uint64_t written = 0;
};
SpillBytes spill_bytes() noexcept;

/// A directory under spill_dir() that one owner fills with its spill files,
/// named by detail::owned_prefix() and removed with everything in it on
/// destruction, by the process that made it only. The first one a process makes
/// for a prefix also removes the directories of that prefix left by processes
/// that are gone (a crash or a kill never runs a destructor), so they do not
/// pile up. The bytes charged to it are released when it is removed, not when
/// one of its files is.
class ScopedSpillSubdir {
   public:
    static dstd::Result<ScopedSpillSubdir> create(dstd::StringView prefix);

    ScopedSpillSubdir(ScopedSpillSubdir&& other) noexcept;
    ScopedSpillSubdir& operator=(ScopedSpillSubdir&& other) noexcept;
    ScopedSpillSubdir(const ScopedSpillSubdir&) = delete;
    ScopedSpillSubdir& operator=(const ScopedSpillSubdir&) = delete;
    ~ScopedSpillSubdir();

    const dstd::Path& path() const noexcept { return path_; }

    SpillCharge& charge() const noexcept { return *charge_; }

    /// False in a forked child, whose parent removes what is in the directory.
    bool is_maker() const noexcept { return maker_ == ::getpid(); }

    /// The charge of the live @ref ScopedSpillSubdir that holds `file`, for a
    /// writer that knows only the path. Null when no such directory is open.
    /// Takes a lock, so call it once per file, not per write.
    static dstd::SharedPtr<SpillCharge> charge_for(dstd::PathView file);

   private:
    ScopedSpillSubdir(dstd::Path path, dstd::SharedPtr<SpillCharge> charge)
        : path_(std::move(path)),
          charge_(std::move(charge)),
          maker_(::getpid()) {}
    void remove() noexcept;

    dstd::Path path_;
    dstd::SharedPtr<SpillCharge> charge_;
    pid_t maker_;
};

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_SPILL_DIR_H
