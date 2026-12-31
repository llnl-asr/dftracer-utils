// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_LOCK_FILE_H
#define DFTRACER_UTILS_ARTIFACT_LOCK_FILE_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>

#include <chrono>
#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// How long a writer waits for a lock that shows no sign of life.
inline constexpr std::chrono::milliseconds LOCK_WAIT{30'000};
/// How long it waits in all.
inline constexpr std::chrono::milliseconds LONGEST_LOCK_WAIT{3'600'000};
/// How often a holder gives its lock file a new time.
inline constexpr std::chrono::milliseconds LOCK_SIGN{2'000};

/// The lock of one artifact file: `<file>.lock`, put in place in one step that
/// fails when it is there. That works on shared file systems where flock does
/// not reach other hosts. Its text is a JSON object with the holder and an id
/// that is new each time the lock is taken, and the lock belongs to the process
/// whose text it holds.
class LockFile {
   public:
    /// Waits while the lock is there, up to @p wait with no change of its text
    /// or its time and @p longest in all, then fails with ArtifactError::Busy.
    /// A holder of this host, since its last start, whose process is gone is
    /// replaced, but first the names in the folder are made durable, which that
    /// process may not have done. A lock that names no holder never is. While
    /// the lock is held, a thread gives it a new time every @p sign.
    static dstd::Result<LockFile> take(
        dstd::PathView target, std::chrono::milliseconds wait = LOCK_WAIT,
        std::chrono::milliseconds longest = LONGEST_LOCK_WAIT,
        std::chrono::milliseconds sign = LOCK_SIGN);

    LockFile() noexcept;
    LockFile(LockFile&& other) noexcept;
    LockFile& operator=(LockFile&& other) noexcept;
    ~LockFile();

    /// The time of the file system that holds the lock file, in microseconds
    /// since 1970 UTC.
    dstd::Result<std::int64_t> now_us() const;

    /// Removes the lock file, unless it is not the one of this process any
    /// more. A second call does nothing.
    void release();

   private:
    struct Held;
    explicit LockFile(dstd::UniquePtr<Held> held) noexcept;

    /// Null when this holds nothing.
    dstd::UniquePtr<Held> held_;
};

/// Whether @p name is that of a record which waits to become the lock of the
/// file @p target, or which takes a lock over. A crash can leave one.
bool is_lock_record_name(dstd::StringView name, dstd::StringView target);

/// Whether @p name is that of the lock of any file, or of a record for one.
bool is_lock_name(dstd::StringView name);

/// Test only: no @ref LockFile::take waits longer than @p wait for a lock that
/// shows no sign of life.
void limit_wait_for_test(std::chrono::milliseconds wait);

/// `dstd::steady_now_ns`, for the time since a sign of life.
std::uint64_t steady_ns();

/// Test only: adds @p us to what @ref LockFile::now_us and @ref steady_ns give.
void shift_clock_for_test(std::int64_t us);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_LOCK_FILE_H
