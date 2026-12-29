// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_SPILL_DIR_INTERNAL_H
#define DFTRACER_UTILS_COMMON_SPILL_DIR_INTERNAL_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <atomic>
#include <cstdint>
#include <utility>

namespace dftracer::utils::common::detail {

/// Where a test can run code in the middle of a function.
enum class SpillPoint : std::uint8_t {
    /// Between making a directory and checking it.
    DirMade,
    /// Before the free bytes are read.
    FreeRead,
};
#if DFTRACER_UTILS_TEST_PROBES
inline std::atomic<void (*)(SpillPoint)> g_spill_hook{nullptr};
/// Acts as a system that does not tell the pid namespace.
inline std::atomic<bool> g_no_pid_space{false};
#endif
inline void reach([[maybe_unused]] SpillPoint point) {
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* hook = g_spill_hook.load()) hook(point);
#endif
}

/// spill_dir() with its inputs given: `env` is DFTRACER_UTILS_SPILL_DIR (empty
/// when unset), `local_root` is local_spill_root(), and `fallbacks` are tried
/// in order when both are empty. A fallback on a RAM-backed file system is
/// never used; a network one is.
dstd::Result<dstd::Path> choose_spill_dir(
    dstd::StringView env, const dstd::Path& local_root,
    dstd::Span<const dstd::Path> fallbacks);

/// Whether `dir` is there, made when missing, and new files can go in it.
bool usable_dir(dstd::PathView dir);

/// The spill directory in a working directory on a network file system.
inline constexpr dstd::StringView WORK_SPILL_DIR = ".dftracer-utils-spill";

/// What comes after the job directories and the local disk: `temp`, the
/// @ref WORK_SPILL_DIR of `work` when that is on a network file system, and
/// ~/.cache last, since a home directory has a quota. An empty path is left
/// out.
dstd::Vector<dstd::Path> spill_fallbacks(dstd::PathView temp,
                                         dstd::PathView work,
                                         FilesystemKind work_kind,
                                         dstd::StringView home);

/// choose_spill_dir() with no variable set and the spill_fallbacks() of the
/// other arguments. A @ref WORK_SPILL_DIR that it gives is removed at the end
/// of the process when it is empty.
dstd::Result<dstd::Path> choose_own_dir(const dstd::Path& local_root,
                                        dstd::PathView temp,
                                        dstd::PathView work,
                                        FilesystemKind work_kind,
                                        dstd::StringView home);

/// What `make` puts in spill_dir(), which goes to `dir`, or the @ref
/// spill_error that it could not `what`. Another process may remove an empty
/// @ref WORK_SPILL_DIR in between, so a missing one is chosen again.
template <class Make>
auto make_in_spill_dir(dstd::StringView what, dstd::Path& dir, Make make)
    -> decltype(make(dir.view())) {
    constexpr int RETRIES = 8;
    for (int left = RETRIES;; --left) {
        auto chosen = spill_dir();
        if (!chosen) return dstd::Unexpected(std::move(chosen).error());
        dir = std::move(*chosen);
        auto made = make(dir.view());
        if (made) return made;
        if (left == 0 || !made.error().is(dstd::Condition::NotFound))
            return spill_error(what, dir, made.error());
    }
}

/// `<prefix>_<host>_<pid>_`, the start of a directory name that sweep_stale()
/// knows the owner of. On Linux the host part ends with the pid namespace.
dstd::String owned_prefix(dstd::StringView prefix);

/// Removes the directories in `root` named by owned_prefix() of `prefix` whose
/// process ran on this host and is gone. Removes nothing when Linux does not
/// tell the pid namespace.
void sweep_stale(dstd::PathView root, dstd::StringView prefix);

/// The @ref SpillLimit that `text` names, or the error of spill_limit().
dstd::Result<SpillLimit> parse_spill_limit(dstd::StringView text);

/// The bytes that may still go to a disk with `free_now` bytes left before
/// `percent` of the `free_at_start` bytes are taken.
std::uint64_t spill_room(std::uint64_t free_at_start, std::uint64_t free_now,
                         double percent);

#if DFTRACER_UTILS_TEST_PROBES
/// Stands in for the free bytes of a spill directory: -1 reads the real ones
/// and -2 is a read that fails.
inline std::atomic<std::int64_t> g_spill_free{-1};
/// How often the free bytes were read.
inline std::atomic<std::uint64_t> g_spill_free_reads{0};
#endif

/// A writable local directory that can hold spill files, with its free bytes.
struct SpillBase {
    dstd::Path dir;
    std::uint64_t available = 0;
};

/// The base of local_spill_root(): the one with the most free bytes, the
/// first on a tie; empty when `bases` is.
dstd::Path pick_spill_base(dstd::Span<const SpillBase> bases);

}  // namespace dftracer::utils::common::detail

#endif  // DFTRACER_UTILS_COMMON_SPILL_DIR_INTERNAL_H
