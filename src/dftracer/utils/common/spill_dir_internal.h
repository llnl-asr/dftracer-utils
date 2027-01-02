// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_SPILL_DIR_INTERNAL_H
#define DFTRACER_UTILS_COMMON_SPILL_DIR_INTERNAL_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <utility>

namespace dftracer::utils::common {

namespace detail {

/// Where a test can run code in the middle of a function.
enum class SpillPoint : std::uint8_t {
    /// Between making a directory and checking it.
    DirMade,
    /// Before the free bytes are read.
    FreeRead,
};
/// The calls on a spill file, besides its writes, that a test can fail.
enum class SpillStep : std::uint8_t { Create, Cut, Close, Map };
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

/// Makes `dir` when missing. The error when new files cannot go in it.
dstd::Result<void> make_usable(dstd::PathView dir);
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

/// The spill directories in order, absolute and each one once.
struct SpillDirs {
    dstd::Vector<dstd::Path> dirs;
    /// The @ref WORK_SPILL_DIR in `dirs`, which is removed at the end of the
    /// process when it is empty.
    dstd::Path work;
    /// DFTRACER_UTILS_SPILL_DIR names them. The others are passed over in
    /// silence when they cannot be used, or when they are RAM-backed.
    bool is_named = false;
};

/// The directories that `env` names, or an empty list.
SpillDirs named_spill_dirs(dstd::StringView env);
/// Those of spill_dir(). The first call that sees a named one also makes it,
/// and warns when it cannot be used.
dstd::Result<SpillDirs> spill_dirs();
/// Whether a new spill file can leave memory: DFTRACER_UTILS_SPILL_DIR names
/// the directories, or one that is found is not RAM-backed. Reads the file
/// systems, so keep the answer.
bool has_spill_disk();

/// One disk of this process, shared by the spill directories on it.
struct SpillDisk {
    explicit SpillDisk(dstd::Optional<std::uint64_t> free)
        : free_at_start(free) {}
    /// Adds `bytes` to `live` and `pending` when they leave what `percent`
    /// keeps free, as last read. The free space is read again after
    /// MAX_UNCHECKED new bytes, or an eighth of the room when that is less.
    bool take(dstd::PathView dir, std::uint64_t bytes, double percent);
    dstd::Optional<std::uint64_t> start() const;

    /// What take() let in and nobody gave back. Leaves zero only under the
    /// lock.
    std::atomic<std::uint64_t> live{0};
    /// The part of `live` that the free space does not show yet.
    std::atomic<std::uint64_t> pending{0};
    std::atomic<std::uint64_t> written{0};
    /// The `written` up to which the free space is not read again.
    std::atomic<std::uint64_t> next_check{0};
    std::atomic<bool> is_full{false};
    /// Guarded by the lock of the folders. Nothing until it can be read.
    dstd::Optional<std::uint64_t> free_at_start;
};

}  // namespace detail

/// One spill directory of this process, shared by the charges of its files.
struct SpillFolder {
    SpillFolder(dstd::PathView at, dstd::SharedPtr<detail::SpillDisk> on);
    SpillFolder(const SpillFolder&) = delete;
    SpillFolder& operator=(const SpillFolder&) = delete;
    ~SpillFolder();

    bool is_full() const noexcept {
        return is_over_quota.load(std::memory_order_relaxed) ||
               disk->is_full.load(std::memory_order_relaxed);
    }
    /// Puts the folder behind the others after `cause`, a NoSpace error of the
    /// system: a quota counts for the folder, a full disk for all on it.
    void mark_full(const dstd::Error& cause) noexcept;
    void clear_full() noexcept;
    /// `cause` with the free space and what this process has in the folder.
    dstd::Error with_room(const dstd::Error& cause) const;

    dstd::Path dir;
    dstd::SharedPtr<detail::SpillDisk> disk;
    bool in_memory;
    /// Made by us in the working directory, so ours to remove, in the process
    /// that saw it first.
    std::atomic<bool> is_ours{false};
    const pid_t maker = ::getpid();
    std::atomic<bool> is_over_quota{false};
    /// The bytes charged to it.
    std::atomic<std::uint64_t> held{0};
};

/// An Io error when the file at `path` is shorter than the `written` bytes that
/// went to it: a cut after a whole record would else read as its end.
dstd::Result<void> check_spill_size(dstd::PathView path, std::uint64_t written,
                                    std::uint64_t size);

/// A directory in a spill directory for the named files of a @ref SpillFile,
/// named by detail::owned_prefix() and removed with everything in it on
/// destruction, by the process that made it only. The first one a process makes
/// for a prefix in a spill directory also removes the directories of that
/// prefix left by processes that are gone (a crash or a kill never runs a
/// destructor), so they do not pile up.
class ScopedSpillSubdir {
   public:
    /// One in the spill directory `root`, with the plain error of the system.
    static dstd::Result<ScopedSpillSubdir> create_in(dstd::PathView root,
                                                     dstd::StringView prefix);

    ScopedSpillSubdir(ScopedSpillSubdir&& other) noexcept;
    ScopedSpillSubdir& operator=(ScopedSpillSubdir&& other) noexcept;
    ScopedSpillSubdir(const ScopedSpillSubdir&) = delete;
    ScopedSpillSubdir& operator=(const ScopedSpillSubdir&) = delete;
    ~ScopedSpillSubdir();

    const dstd::Path& path() const noexcept { return path_; }

    /// False in a forked child, whose parent removes what is in the directory.
    bool is_maker() const noexcept { return maker_ == ::getpid(); }

   private:
    explicit ScopedSpillSubdir(dstd::Path path)
        : path_(std::move(path)), maker_(::getpid()) {}
    void remove() noexcept;

    dstd::Path path_;
    pid_t maker_;
};

namespace detail {

/// A spill directory that an operation could not use.
struct SpillTry {
    dstd::Path dir;
    /// What could not be done, as in spill_error().
    dstd::StringView what;
    dstd::Error cause;
    /// Set when no other directory on this disk has room either.
    dstd::SharedPtr<SpillDisk> full_disk;
};

/// Runs `make` in the directories of `all` that are not in `tried` until one
/// works: in order, but those that were full last. Each one that fails goes to
/// `tried`, and with none left the error names them all. Another process may
/// remove an empty directory in between, so a missing one is made again.
dstd::Result<void> make_in_spill_dirs(
    const SpillDirs& all, dstd::Vector<SpillTry>& tried, dstd::StringView what,
    dstd::FunctionRef<dstd::Result<void>(dstd::PathView)> make);

/// The directory in the spill directory `root` for the named spill files of
/// this process. The last holder removes it.
dstd::Result<dstd::SharedPtr<ScopedSpillSubdir>> private_dir(
    dstd::PathView root);
/// Lets the next private_dir() of `root` make a new one, since something
/// removed the one there.
void forget_private_dir(dstd::PathView root);

/// The name of this host, as the system says it.
dstd::String host_name();

/// What the kernel calls this start of the host, empty when it does not tell.
dstd::String boot_id();

/// The pid namespace that the ids of this process belong to, empty where the
/// system has one alone. Nothing when it cannot be read, and then no pid of
/// another process may be taken for one of this host.
dstd::Optional<dstd::String> pid_space();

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
/// Acts as a system with no disk for spill files.
inline std::atomic<bool> g_no_spill_disk{false};
/// How often the free bytes were read.
inline std::atomic<std::uint64_t> g_spill_free_reads{0};
/// Answers in place of the system, by the spill directory. Null asks it.
struct SpillFakes {
    /// The free bytes, as g_spill_free.
    std::int64_t (*free)(dstd::PathView dir) = nullptr;
    /// The st_dev.
    std::uint64_t (*disk)(dstd::PathView dir) = nullptr;
    /// The errno of a write that has just filled a file up to `end`, or 0.
    int (*write)(dstd::PathView dir, std::uint64_t end) = nullptr;
    /// The errno of another call that has just worked, or 0.
    int (*step)(SpillStep step, dstd::PathView dir) = nullptr;
};
inline std::atomic<const SpillFakes*> g_spill_fakes{nullptr};
#endif
/// The errno that a test wants for a `step` in `dir` that worked, or 0.
inline int fake_errno([[maybe_unused]] SpillStep step,
                      [[maybe_unused]] dstd::PathView dir) {
#if DFTRACER_UTILS_TEST_PROBES
    const auto* fakes = g_spill_fakes.load();
    if (fakes && fakes->step) return fakes->step(step, dir);
#endif
    return 0;
}

/// A writable local directory that can hold spill files, with its free bytes.
struct SpillBase {
    dstd::Path dir;
    std::uint64_t available = 0;
};

/// The order of local_spill_roots(): the most free bytes first, else as given.
void sort_spill_bases(dstd::Span<SpillBase> bases);

}  // namespace detail

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_SPILL_DIR_INTERNAL_H
