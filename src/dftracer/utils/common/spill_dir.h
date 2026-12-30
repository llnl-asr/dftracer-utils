// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_SPILL_DIR_H
#define DFTRACER_UTILS_COMMON_SPILL_DIR_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::common {

/// The first directory that new spill files go to, made when missing and always
/// absolute. DFTRACER_UTILS_SPILL_DIR names one or more, with ':' between them,
/// used in order; one that cannot be used is passed over with one warning. When
/// it is unset the directories are those that are writable and not RAM-backed
/// of: FLUX_JOB_TMPDIR and TMPDIR (not /tmp or the one macOS sets itself),
/// local_spill_roots(), the system temp directory, detail::spill_fallbacks().
/// One that was full comes after the others while spill files are held. No
/// usable directory is an error that names each one and its cause. A bad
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

/// What DFTRACER_UTILS_SPILL_LIMIT asks for. Both at zero is no limit.
struct SpillLimit {
    /// The part that may go, in percent, of the space that was free when the
    /// process began to spill to the disk with no spill byte held on it.
    double percent = 0;
    /// The live spill bytes this process may have.
    std::uint64_t bytes = 0;
};

/// The limit that is set, else DEFAULT_SPILL_LIMIT. An InvalidArgument error
/// that names the variable when its value is no limit.
dstd::Result<SpillLimit> spill_limit();

struct SpillFolder;

/// Why a @ref SpillCharge has no room.
enum class SpillStop : std::uint8_t {
    /// The share of the disk is taken, so it is for each folder on it.
    Share,
    /// The bytes that the whole process may have are taken.
    Bytes,
    /// The file would pass the file size limit of the process.
    FileSize,
};
struct SpillRefusal {
    SpillStop stop;
    dstd::Error cause;
};

/// Live bytes of spill files, added to the process-wide @ref
/// memory::detail::ExternalSlot named "spill" and taken back on destruction.
/// They count toward the memory budget only when the directory is RAM-backed
/// (see spill_dir_in_memory()). take() and release() are thread safe and take
/// no lock.
class SpillCharge {
   public:
    /// For files in `dir`, which spill_dir() gave, under the limit now set.
    explicit SpillCharge(dstd::PathView dir);
    ~SpillCharge();
    SpillCharge(const SpillCharge&) = delete;
    SpillCharge& operator=(const SpillCharge&) = delete;

    /// Charges `bytes` that the caller is about to write to a file, up to its
    /// offset `end`. They also count as missing from the free space until the
    /// caller calls written(). It charges nothing and tells what stopped it
    /// past the @ref SpillLimit, with a NoSpace error, and past the file size
    /// limit of the process, where the write would raise SIGXFSZ, with an Io
    /// one. Reads the free space once in a while, so call it where a write may
    /// block.
    dstd::Optional<SpillRefusal> take(std::uint64_t bytes, std::uint64_t end);
    /// The write of `bytes` that take() let in is done or undone.
    void written(std::uint64_t bytes) noexcept;
    /// Take back `bytes`, or what is charged when that is less.
    void release(std::uint64_t bytes) noexcept;
    std::uint64_t bytes() const noexcept {
        return bytes_.load(std::memory_order_relaxed);
    }
    SpillFolder& folder() const noexcept { return *folder_; }
    /// The largest file of the process when this was made.
    std::uint64_t file_limit() const noexcept { return file_limit_; }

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

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_SPILL_DIR_H
