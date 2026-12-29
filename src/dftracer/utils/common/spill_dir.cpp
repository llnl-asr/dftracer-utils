// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/scratch.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/shutdown_singleton.h>
#include <dftracer/utils/dstd/singleton.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <limits.h>
#include <signal.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <limits>
#include <mutex>
#include <new>

namespace dftracer::utils::common {

namespace detail {

bool usable_dir(dstd::PathView dir) {
    const dstd::Path path(dir);
    const auto is_usable = [&] {
        if (!dstd::fs::create_directories(dir).has_value()) {
            errno = 0;
            return false;
        }
        reach(SpillPoint::DirMade);
        return ::access(path.c_str(), W_OK | X_OK) == 0;
    };
    // Another process can remove an empty folder before the check.
    return is_usable() || (errno == ENOENT && is_usable());
}

dstd::Vector<dstd::Path> spill_fallbacks(dstd::PathView temp,
                                         dstd::PathView work,
                                         FilesystemKind work_kind,
                                         dstd::StringView home) {
    dstd::Vector<dstd::Path> dirs;
    if (!temp.empty()) dirs.emplace_back(temp);
    if (!work.empty() && is_network_filesystem(work_kind))
        dirs.push_back(work / WORK_SPILL_DIR);
    if (!home.empty())
        dirs.push_back(dstd::PathView(home) / ".cache" / "dftracer-utils" /
                       "spill");
    return dirs;
}

dstd::Result<dstd::Path> choose_spill_dir(
    dstd::StringView env, const dstd::Path& local_root,
    dstd::Span<const dstd::Path> fallbacks) {
    if (!env.empty()) {
        constexpr dstd::StringView USE = "use spill directory";
        const dstd::Path env_path{env};
        const auto made = dstd::fs::create_directories(env_path.view());
        if (!made.has_value()) return spill_error(USE, env_path, made.error());
        if (::access(env_path.c_str(), W_OK | X_OK) != 0)
            return spill_error(
                USE, env_path,
                dstd::Error(dstd::Condition::Io, "Permission denied"));
        return env_path;
    }
    // The root is found once, so check it again: a cleaner may have removed it
    // since.
    if (!local_root.empty() && usable_dir(local_root)) return local_root;
    // Spilled bytes on a RAM-backed file system stay in memory, which is what
    // spilling is meant to avoid, so such a directory is never chosen; a
    // network file system is slower but holds them outside memory.
    for (const auto& dir : fallbacks) {
        if (dir.empty()) continue;
        const dstd::PathView parent = dir.view().parent();
        const auto present = dstd::fs::exists(dir.view());
        const dstd::Path probe =
            (present.has_value() && *present) || parent.empty()
                ? dir
                : dstd::Path(parent);
        if (is_memory_filesystem(filesystem_kind(probe))) continue;
        if (usable_dir(dir)) return dir;
    }
    return make_error<
        "spill: no spill directory off RAM (no writable local disk, and the "
        "temp and cache directories are RAM-backed or not writable); set {} "
        "to a directory on a disk or a parallel file system">(
        ErrorCode::Io, constants::SPILL_DIR_ENV);
}

namespace {

// A spill root on a shared file system holds the directories of other hosts,
// whose pids mean nothing here. Nor do those of another container, which can
// have the same host name but has its own pid namespace. Nothing
// when that cannot be read, as then no pid can be trusted.
dstd::Optional<dstd::String> pid_space() {
#if DFTRACER_UTILS_TEST_PROBES
    if (g_no_pid_space.load(std::memory_order_relaxed)) return dstd::nullopt;
#endif
#if defined(__linux__)
    const auto pids = dstd::fs::stat("/proc/self/ns/pid");
    if (!pids) return dstd::nullopt;
    return dstd::fmt<"-{}">(pids->ino);
#else
    return dstd::String();
#endif
}

dstd::String host_name() {
    char host[256] = {};
    ::gethostname(host, sizeof(host) - 1);
    dstd::String tag(host);
    for (char& c : tag)
        if (c == '/' || c == '_') c = '-';
    return tag;
}

}  // namespace

dstd::String owned_prefix(dstd::StringView prefix) {
    return dstd::fmt<"{}_{}{}_{}_">(
        prefix, host_name(), pid_space().value_or(dstd::String()), ::getpid());
}

void sweep_stale(dstd::PathView root, dstd::StringView prefix) {
    const auto pids = pid_space();
    if (!pids) return;
    const auto dir = dstd::Dir::open(root);
    if (!dir) return;
    auto listing = dir->entries();
    if (!listing) return;
    const dstd::String tag = dstd::fmt<"{}{}_">(host_name(), *pids);
    for (const dstd::DirEntry& entry : *listing) {
        const dstd::StringView name = entry.name;
        if (name.size() <= prefix.size() + 1 || !name.starts_with(prefix) ||
            name[prefix.size()] != '_')
            continue;
        if (name.compare(prefix.size() + 1, tag.size(), tag) != 0) continue;
        const char* first = name.data() + prefix.size() + 1 + tag.size();
        const char* last = name.data() + name.size();
        long pid = 0;
        const auto [stop, perr] = dstd::from_chars(
            {first, static_cast<std::size_t>(last - first)}, pid);
        if (perr != std::errc{} || stop == last || *stop != '_' || pid <= 0 ||
            pid > std::numeric_limits<pid_t>::max())
            continue;
        if (::kill(static_cast<pid_t>(pid), 0) == 0 || errno != ESRCH) continue;
        dstd::fs::remove_all((root / name).view()).discard();
    }
}

dstd::Result<SpillLimit> parse_spill_limit(dstd::StringView text) {
    if (dstd::ascii_iequals(text, "none")) return SpillLimit{};
    const auto share = split_value_unit(text);
    if (share && share->second == "%") {
        if (share->first > 0 && share->first <= 100)
            return SpillLimit{share->first, 0};
    } else if (const auto bytes = parse_bytes(text); bytes && *bytes != 0) {
        return SpillLimit{0, *bytes};
    }
    return make_error<
        "{}: '{}' is not a share of the free space, a byte size or none (use "
        "e.g. 80%, 500GB, none)">(ErrorCode::InvalidArgument,
                                  constants::SPILL_LIMIT_ENV, text);
}

std::uint64_t spill_room(std::uint64_t free_at_start, std::uint64_t free_now,
                         double percent) {
    const auto kept = static_cast<std::uint64_t>(
        static_cast<double>(free_at_start) * (100 - percent) / 100);
    return free_now > kept ? free_now - kept : 0;
}

}  // namespace detail

namespace {

bool is_directory(dstd::PathView dir) {
    return dstd::fs::is_directory(dir).value_or(false);
}

bool is_same_dir(dstd::PathView a, dstd::PathView b) {
    const auto first = dstd::fs::stat(a);
    const auto second = dstd::fs::stat(b);
    return first && second && first->dev == second->dev &&
           first->ino == second->ino;
}

// Login shells set TMPDIR to /tmp and macOS sets it to a folder of its own, so
// neither value is somebody's choice.
bool is_default_temp(dstd::PathView dir) {
    if (is_same_dir(dir, "/tmp")) return true;
#if defined(__APPLE__)
    char name[PATH_MAX];
    const std::size_t size =
        ::confstr(_CS_DARWIN_USER_TEMP_DIR, name, sizeof(name));
    return size != 0 && size <= sizeof(name) && is_same_dir(dir, name);
#else
    return false;
#endif
}

// Where a job or a user wants temporary files.
dstd::Vector<dstd::Path> job_dirs() {
    dstd::Vector<dstd::Path> dirs;
    if (const auto dir = Env::get("FLUX_JOB_TMPDIR"); dir && is_directory(*dir))
        dirs.emplace_back(*dir);
    if (const auto dir = Env::get("TMPDIR");
        dir && is_directory(*dir) && !is_default_temp(*dir))
        dirs.emplace_back(*dir);
    return dirs;
}

dstd::StringView spill_limit_text() {
    return Env::get(constants::SPILL_LIMIT_ENV)
        .value_or(constants::DEFAULT_SPILL_LIMIT);
}

}  // namespace

dstd::Result<SpillLimit> spill_limit() {
    return detail::parse_spill_limit(spill_limit_text());
}

dstd::Result<dstd::Path> spill_dir() {
    if (auto limit = spill_limit(); !limit)
        return dstd::Unexpected(std::move(limit).error());
    const dstd::StringView env =
        Env::get(constants::SPILL_DIR_ENV).value_or(dstd::StringView());
    auto dir = detail::choose_spill_dir(env, {}, job_dirs());
    if (!dir && env.empty()) {
        const dstd::Path temp = dstd::fs::temp_directory();
        const dstd::Path work = dstd::fs::current_path().value_or(dstd::Path());
        dir = detail::choose_own_dir(
            local_spill_root(),
            is_directory(temp) ? temp.view() : dstd::PathView(), work,
            filesystem_kind(work),
            Env::get("HOME").value_or(dstd::StringView()));
    }
    if (dir) {
        // A later change of the working directory must not move it.
        auto full = dstd::fs::absolute(*dir);
        if (!full)
            return spill_error("use spill directory", *dir, full.error());
        dir = std::move(*full);
        static std::atomic<bool> is_logged{false};
        if (!is_logged.exchange(true, std::memory_order_relaxed))
            DFTRACER_UTILS_LOG_INFO("spill directory: {}", dir->c_str());
        spill_dir_in_memory(*dir);
    }
    return dir;
}

dstd::Unexpected<dstd::Error> spill_error(dstd::StringView what,
                                          dstd::PathView dir,
                                          const dstd::Error& cause) {
    ErrorCode code = errorcode_of(cause.condition());
    if (code == ErrorCode::NotFound || code == ErrorCode::InvalidArgument ||
        code == ErrorCode::Unknown)
        code = ErrorCode::Io;
    const bool is_full = code == ErrorCode::NoSpace;
    return make_error<"spill: cannot {} '{}' ({}); {}set {} to {}">(
        code, what, dir.str(), cause.message(),
        is_full ? "free space there or " : "", constants::SPILL_DIR_ENV,
        is_full ? "a directory with more space" : "another writable directory");
}

dstd::Result<void> check_spill_size(dstd::PathView path, std::uint64_t written,
                                    std::uint64_t size) {
    if (size >= written) return {};
    return make_error<
        "spill: the temporary file '{}' was cut from {} to {} bytes while a "
        "query used it">(ErrorCode::Io, path.str(), written, size);
}

namespace {

// Nothing when it cannot be read.
dstd::Optional<std::uint64_t> free_bytes(dstd::PathView dir) {
#if DFTRACER_UTILS_TEST_PROBES
    detail::reach(detail::SpillPoint::FreeRead);
    detail::g_spill_free_reads.fetch_add(1, std::memory_order_relaxed);
    if (const auto set = detail::g_spill_free.load(std::memory_order_relaxed);
        set != -1)
        return set < 0 ? dstd::Optional<std::uint64_t>()
                       : static_cast<std::uint64_t>(set);
#endif
    auto space = dstd::fs::space(dir);
    // Another process can remove an empty folder while our files, which have no
    // name, are open.
    if (!space && space.error().is(dstd::Condition::NotFound))
        space = dstd::fs::space(dir.parent());
    if (!space) return dstd::nullopt;
    return space->available;
}

std::atomic<std::uint64_t> g_live{0};
// Every spill byte so far, and what of it a parent wrote before the fork.
std::atomic<std::uint64_t> g_written{0};
std::atomic<std::uint64_t> g_written_by_parent{0};

}  // namespace

// One spill directory of this process, shared by the charges of its files.
struct SpillFolder {
    explicit SpillFolder(dstd::PathView at)
        : dir(at),
          in_memory(is_memory_filesystem(filesystem_kind(at))),
          free_at_start(free_bytes(at)) {}
    SpillFolder(const SpillFolder&) = delete;
    SpillFolder& operator=(const SpillFolder&) = delete;
    // rmdir takes no link and no folder in which another process has files.
    ~SpillFolder() {
        if (is_ours.load(std::memory_order_relaxed)) ::rmdir(dir.c_str());
    }

    // Adds `bytes` to `live` when they leave what `percent` keeps free, as last
    // read. The free space is read again after MAX_UNCHECKED new bytes, or an
    // eighth of the room when that is less. Writes that run at the same moment
    // see the same free space, so together they can pass the share.
    bool take(std::uint64_t bytes, double percent);
    dstd::Optional<std::uint64_t> start() const;

    dstd::Path dir;
    bool in_memory;
    // Made by spill_dir() in the working directory, so ours to remove.
    std::atomic<bool> is_ours{false};
    // What take() let in and nobody gave back. Leaves zero only under the lock.
    std::atomic<std::uint64_t> live{0};
    // The written total up to which the free space is not read again.
    std::atomic<std::uint64_t> next_check{0};
    // Guarded by Folders::mu. Nothing until it can be read.
    dstd::Optional<std::uint64_t> free_at_start;
};

namespace {

// One lock for the map and for reading the free space, since a process has one
// spill directory as a rule and a forked child has one lock to renew.
struct Folders {
    std::mutex mu;
    dstd::Map<dstd::String, dstd::SharedPtr<SpillFolder>> by_path;
    bool warned = false;
};

}  // namespace

bool SpillFolder::take(std::uint64_t bytes, double percent) {
    constexpr std::uint64_t MAX_UNCHECKED = std::uint64_t{64} << 20;
    const auto end = [&] {
        return g_written.load(std::memory_order_relaxed) + bytes;
    };
    const auto is_due = [&] {
        return end() > next_check.load(std::memory_order_relaxed);
    };
    // Pairs with the release at the end: who sees the first bytes of a new
    // start sees the `next_check` set with them, not the one of the start
    // before.
    std::uint64_t held = live.load(std::memory_order_acquire);
    while (held != 0 && !is_due())
        if (live.compare_exchange_weak(held, held + bytes,
                                       std::memory_order_acquire))
            return true;
    std::lock_guard<std::mutex> lock(dstd::Singleton<Folders>::get().mu);
    held = live.load(std::memory_order_relaxed);
    if (held == 0) free_at_start.reset();
    if (held == 0 || is_due()) {
        std::uint64_t step = MAX_UNCHECKED;
        const auto free_now = free_bytes(dir);
        if (!free_at_start) free_at_start = free_now;
        if (free_now) {
            const std::uint64_t room =
                detail::spill_room(*free_at_start, *free_now, percent);
            if (room < bytes) {
                next_check.store(0, std::memory_order_relaxed);
                return false;
            }
            step = std::min(step, (room - bytes) / 8);
        }
        next_check.store(end() + step, std::memory_order_relaxed);
    }
    live.fetch_add(bytes, std::memory_order_release);
    return true;
}

dstd::Optional<std::uint64_t> SpillFolder::start() const {
    std::lock_guard<std::mutex> lock(dstd::Singleton<Folders>::get().mu);
    return free_at_start;
}

namespace {

template <typename State, auto Member>
void drop(State& held) {
    std::lock_guard<std::mutex> lock(held.mu);
    (held.*Member).clear();
}

struct SpillSlot {
    memory::detail::ExternalSlot slot;
};

memory::detail::ExternalSlot& spill_slot() {
    return dstd::Singleton<SpillSlot>::get().slot;
}

dstd::SharedPtr<SpillFolder> folder_of(dstd::PathView dir) {
    Folders& known = dstd::singleton_cleared_at_shutdown<
        Folders, &drop<Folders, &Folders::by_path>>();
    std::lock_guard<std::mutex> lock(known.mu);
    const auto found = known.by_path.find(dir.str());
    if (found != known.by_path.end()) return found->second;
    // Not at load, where it would start the memory manager. A fork in between
    // finds the lock held, and the child comes here again.
    memory::detail::ExternalSlot& slot = spill_slot();
    if (!slot) slot = memory::detail::attach_external("spill");
    auto folder = dstd::make_shared<SpillFolder>(dir);
    known.by_path.emplace(dstd::String(dir.str()), folder);
    if (folder->in_memory && !known.warned) {
        known.warned = true;
        DFTRACER_UTILS_LOG_WARN(
            "spill directory '{}' is RAM-backed (tmpfs): spilled bytes stay in "
            "memory and count toward the memory budget; set {} to a directory "
            "on a disk",
            dir.str(), constants::SPILL_DIR_ENV);
    }
    return folder;
}

// The live subdirectories by path, so a writer that has only a file path finds
// the charge of the directory holding it.
struct SubdirRegistry {
    std::mutex mu;
    dstd::Map<dstd::String, dstd::WeakPtr<SpillCharge>> by_path;
};

SubdirRegistry& subdirs() { return dstd::Singleton<SubdirRegistry>::get(); }

struct SweptPrefixes {
    std::mutex mu;
    dstd::Set<dstd::String> prefixes;
};

// What another thread of the parent was changing at the fork is made anew, as
// is what it had locked while it read the free space. The live bytes stay, as
// the child has the open files too.
void renew_in_child() noexcept {
    g_written_by_parent.store(g_written.load(std::memory_order_relaxed),
                              std::memory_order_relaxed);
    const auto renew = []<typename State>(State& held) {
        if (!dstd::is_idle_in_child(held.mu)) new (&held) State();
    };
    renew(dstd::Singleton<Folders>::get());
    renew(dstd::Singleton<SweptPrefixes>::get());
    renew(subdirs());
}

[[maybe_unused]] const bool FORK_HOOKED = [] {
    dstd::Singleton<Folders>::get();
    dstd::Singleton<SweptPrefixes>::get();
    subdirs();
    spill_slot();
    memory::detail::add_fork_hook(&renew_in_child);
    return true;
}();

dstd::String size(std::uint64_t n) {
    return human_bytes(static_cast<double>(n));
}

dstd::Unexpected<dstd::Error> limit_error(const SpillFolder& folder,
                                          std::uint64_t bytes) {
    const auto free_text = [](dstd::Optional<std::uint64_t> n) {
        return n ? size(*n) : dstd::String("unknown");
    };
    const dstd::String cause = dstd::fmt<
        "{}={} is reached: {} more asked, {} of spill files held, {} free now, "
        "{} free at the start; raise it to go on">(
        constants::SPILL_LIMIT_ENV, spill_limit_text(), size(bytes),
        size(g_live.load(std::memory_order_relaxed)),
        free_text(free_bytes(folder.dir)), free_text(folder.start()));
    return spill_error("write a file in", folder.dir,
                       dstd::Error(dstd::Condition::NoSpace, cause));
}

std::uint64_t file_size_limit() {
    rlimit limit{};
    return ::getrlimit(RLIMIT_FSIZE, &limit) == 0
               ? static_cast<std::uint64_t>(limit.rlim_cur)
               : std::numeric_limits<std::uint64_t>::max();
}

}  // namespace

namespace detail {

dstd::Result<dstd::Path> choose_own_dir(const dstd::Path& local_root,
                                        dstd::PathView temp,
                                        dstd::PathView work,
                                        FilesystemKind work_kind,
                                        dstd::StringView home) {
    auto dir = choose_spill_dir({}, local_root,
                                spill_fallbacks(temp, work, work_kind, home));
    if (dir && !work.empty() && *dir == work / WORK_SPILL_DIR)
        folder_of(*dir)->is_ours.store(true, std::memory_order_relaxed);
    return dir;
}

}  // namespace detail

bool spill_dir_in_memory(dstd::PathView dir) {
    return folder_of(dir)->in_memory;
}

SpillBytes spill_bytes() noexcept {
    return {g_live.load(std::memory_order_relaxed),
            g_written.load(std::memory_order_relaxed) -
                g_written_by_parent.load(std::memory_order_relaxed)};
}

// spill_dir() has refused a value that is no limit.
SpillCharge::SpillCharge(dstd::PathView dir)
    : folder_(folder_of(dir)),
      limit_(spill_limit().value_or(SpillLimit{})),
      file_limit_(file_size_limit()) {}

void SpillCharge::show(std::ptrdiff_t delta) noexcept {
    using Kind = memory::detail::ExternalSlot::Kind;
    spill_slot().add(delta,
                     folder_->in_memory ? Kind::Counted : Kind::Reported);
}

dstd::Result<void> SpillCharge::admit(std::uint64_t bytes, std::uint64_t end) {
    if (bytes == 0) return {};
    if (end > file_limit_) {
        const dstd::String cause = dstd::fmt<
            "File too large: the limit of this process is {}; raise it with "
            "ulimit -f">(size(file_limit_));
        return spill_error("write a file in", folder_->dir,
                           dstd::Error(dstd::Condition::Io, cause));
    }
    // First, since it can wait for the disk: a child forked in that time must
    // not get bytes in g_live that nobody owns. With a percentage there is no
    // limit in bytes, so nothing below refuses what it took.
    if (limit_.percent != 0 && !folder_->take(bytes, limit_.percent))
        return limit_error(*folder_, bytes);
    std::uint64_t live = g_live.load(std::memory_order_relaxed);
    do {
        if (limit_.bytes != 0 &&
            (live >= limit_.bytes || bytes > limit_.bytes - live))
            return limit_error(*folder_, bytes);
    } while (!g_live.compare_exchange_weak(live, live + bytes,
                                           std::memory_order_relaxed));
    g_written.fetch_add(bytes, std::memory_order_relaxed);
    // The slot stops at zero, so it has the bytes before a release() sees them.
    show(static_cast<std::ptrdiff_t>(bytes));
    bytes_.fetch_add(bytes, std::memory_order_release);
    return {};
}

void SpillCharge::release(std::uint64_t bytes) noexcept {
    std::uint64_t cur = bytes_.load(std::memory_order_relaxed);
    std::uint64_t take = 0;
    do {
        take = std::min(cur, bytes);
    } while (!bytes_.compare_exchange_weak(
        cur, cur - take, std::memory_order_acquire, std::memory_order_relaxed));
    show(-static_cast<std::ptrdiff_t>(take));
    g_live.fetch_sub(take, std::memory_order_relaxed);
    if (limit_.percent != 0)
        folder_->live.fetch_sub(take, std::memory_order_relaxed);
}

SpillCharge::~SpillCharge() { release(bytes()); }

dstd::Result<ScopedSpillSubdir> ScopedSpillSubdir::create(
    dstd::StringView prefix) {
    SweptPrefixes& swept = dstd::singleton_cleared_at_shutdown<
        SweptPrefixes, &drop<SweptPrefixes, &SweptPrefixes::prefixes>>();
    dstd::Path root;
    auto made = detail::make_in_spill_dir(
        "create a directory in", root, [&](dstd::PathView dir) {
            {
                std::lock_guard<std::mutex> lock(swept.mu);
                if (swept.prefixes.insert(dstd::String(prefix)).second)
                    detail::sweep_stale(dir, prefix);
            }
            return dstd::TempDir::create(detail::owned_prefix(prefix), dir);
        });
    if (!made) return dstd::Unexpected(std::move(made).error());
    const dstd::Path dir = made->release();
    auto charge = dstd::make_shared<SpillCharge>(root);
    SubdirRegistry& reg = subdirs();
    {
        std::lock_guard<std::mutex> lock(reg.mu);
        reg.by_path[dstd::String(dir.str())] = charge;
    }
    return ScopedSpillSubdir(dir, std::move(charge));
}

dstd::SharedPtr<SpillCharge> ScopedSpillSubdir::charge_for(
    dstd::PathView file) {
    const dstd::PathView parent = file.parent();
    SubdirRegistry& reg = subdirs();
    std::lock_guard<std::mutex> lock(reg.mu);
    const auto found = reg.by_path.find(parent.str());
    return found == reg.by_path.end() ? nullptr : found->second.lock();
}

ScopedSpillSubdir::ScopedSpillSubdir(ScopedSpillSubdir&& other) noexcept
    : path_(std::exchange(other.path_, dstd::Path())),
      charge_(std::move(other.charge_)),
      maker_(other.maker_) {}

ScopedSpillSubdir& ScopedSpillSubdir::operator=(
    ScopedSpillSubdir&& other) noexcept {
    if (this != &other) {
        remove();
        path_ = std::exchange(other.path_, dstd::Path());
        charge_ = std::move(other.charge_);
        maker_ = other.maker_;
    }
    return *this;
}

ScopedSpillSubdir::~ScopedSpillSubdir() { remove(); }

// A writer that still holds the charge keeps it until it lets go, so the bytes
// leave the gauge once the files are gone and no writer adds more.
void ScopedSpillSubdir::remove() noexcept {
    if (path_.empty()) return;
    // A forked child has a copy of the object, and its parent the directory.
    if (is_maker()) dstd::fs::remove_all(path_.view()).discard();
    SubdirRegistry& reg = subdirs();
    {
        std::lock_guard<std::mutex> lock(reg.mu);
        const auto found = reg.by_path.find(path_.str());
        if (found != reg.by_path.end()) reg.by_path.erase(found);
    }
    path_ = dstd::Path();
    charge_.reset();
}

}  // namespace dftracer::utils::common
