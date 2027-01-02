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
#include <dftracer/utils/dstd/fork.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/path_list.h>
#include <dftracer/utils/dstd/process.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/shutdown_singleton.h>
#include <dftracer/utils/dstd/singleton.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/memory/detail/manager.h>

#if defined(__APPLE__)
#include <limits.h>
#include <unistd.h>
#endif

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <mutex>
#include <new>

namespace dftracer::utils::common {

namespace detail {

dstd::Result<void> make_usable(dstd::PathView dir) {
    const dstd::Path path(dir);
    const auto make = [&]() -> dstd::Result<void> {
        auto made = dstd::fs::create_directories(dir);
        if (!made.has_value()) return dstd::Unexpected(std::move(made).error());
        reach(SpillPoint::DirMade);
        return dstd::internal::check_can_add_files(path);
    };
    auto made = make();
    // Another process can remove an empty folder before the check.
    if (!made && made.error().is(dstd::Condition::NotFound)) made = make();
    return made;
}

bool usable_dir(dstd::PathView dir) { return make_usable(dir).has_value(); }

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

namespace {

constexpr dstd::StringView USE = "use spill directory";

void add_once(dstd::Vector<dstd::Path>& dirs, dstd::PathView dir) {
    if (dir.empty()) return;
    // A later change of the working directory must not move it.
    dstd::Path full = dstd::fs::absolute(dir).value_or(dstd::Path(dir));
    if (std::find(dirs.begin(), dirs.end(), full) == dirs.end())
        dirs.push_back(std::move(full));
}

}  // namespace

SpillDirs named_spill_dirs(dstd::StringView env) {
    SpillDirs out;
    out.is_named = true;
    for (const dstd::StringView dir : dstd::split_path_list(env))
        add_once(out.dirs, dir);
    return out;
}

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
    return dstd::fmt<"-{}">(pids->id.ino);
#else
    return dstd::String();
#endif
}

namespace {

// The name of this host in the name of a directory, where '_' ends a field.
dstd::String host_tag() {
    dstd::String tag = dstd::internal::host_name();
    for (char& c : tag)
        if (c == '/' || c == '_') c = '-';
    return tag;
}

}  // namespace

dstd::String owned_prefix(dstd::StringView prefix) {
    return dstd::fmt<"{}_{}{}_{}_">(prefix, host_tag(),
                                    pid_space().value_or(dstd::String()),
                                    dstd::internal::process_id());
}

void sweep_stale(dstd::PathView root, dstd::StringView prefix) {
    const auto pids = pid_space();
    const dstd::String host = host_tag();
    if (!pids || host.empty()) return;
    const auto dir = dstd::Dir::open(root);
    if (!dir) return;
    auto listing = dir->entries();
    if (!listing) return;
    const dstd::String tag = dstd::fmt<"{}{}_">(host, *pids);
    for (const dstd::DirEntry& entry : *listing) {
        const dstd::StringView name = entry.name;
        if (name.size() <= prefix.size() + 1 || !name.starts_with(prefix) ||
            name[prefix.size()] != '_')
            continue;
        if (name.compare(prefix.size() + 1, tag.size(), tag) != 0) continue;
        const char* first = name.data() + prefix.size() + 1 + tag.size();
        const char* last = name.data() + name.size();
        std::uint64_t pid = 0;
        const auto [stop, perr] = dstd::from_chars(
            {first, static_cast<std::size_t>(last - first)}, pid);
        if (perr != std::errc{} || stop == last || *stop != '_' ||
            !dstd::internal::is_process_id(pid))
            continue;
        if (dstd::process_is_alive(pid)) continue;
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
    return first && second && dstd::fs::same_file(*first, *second);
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
    const auto dirs = detail::spill_dirs();
    if (!dirs) return dirs.error();
    dstd::Path first;
    dstd::Vector<detail::SpillTry> tried;
    auto made = detail::make_in_spill_dirs(*dirs, tried, detail::USE,
                                           [&](dstd::PathView at) {
                                               first = dstd::Path(at);
                                               return detail::make_usable(at);
                                           });
    if (!made) return dstd::Unexpected(std::move(made).error());
    return first;
}

namespace {

dstd::String way_out(bool is_full) {
    return dstd::fmt<"{}set {} to {}">(
        is_full ? "free space there or " : "", constants::SPILL_DIR_ENV,
        is_full ? "a directory with more space" : "another writable directory");
}

}  // namespace

dstd::Unexpected<dstd::Error> spill_error(dstd::StringView what,
                                          dstd::PathView dir,
                                          const dstd::Error& cause) {
    ErrorCode code = errorcode_of(cause.condition());
    if (code == ErrorCode::NotFound || code == ErrorCode::InvalidArgument ||
        code == ErrorCode::Unknown)
        code = ErrorCode::Io;
    return make_error<"spill: cannot {} '{}' ({}); {}">(
        code, what, dir.str(), cause.message(),
        way_out(code == ErrorCode::NoSpace));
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
    if (const auto* fakes = detail::g_spill_fakes.load();
        fakes && fakes->free) {
        const std::int64_t set = fakes->free(dir);
        return set < 0 ? dstd::Optional<std::uint64_t>()
                       : static_cast<std::uint64_t>(set);
    }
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

namespace {

// One lock for the maps and for reading the free space, since a forked child
// then has one lock to renew.
struct Folders {
    std::mutex mu;
    dstd::Map<dstd::String, dstd::SharedPtr<SpillFolder>> by_path;
    dstd::Map<std::uint64_t, dstd::SharedPtr<detail::SpillDisk>> disks;
    // The named folders seen so far, and whether a warning told of each.
    dstd::Map<dstd::String, bool> named;
    // By device. Asked once: on Windows each answer opens the folder and those
    // above it.
    dstd::Map<std::uint64_t, FilesystemKind> kinds;
    bool warned = false;

    void clear() {
        kinds.clear();
        by_path.clear();
        disks.clear();
        named.clear();
    }
};

// Nothing when it cannot be read.
dstd::Optional<std::uint64_t> disk_of(dstd::PathView dir) {
#if DFTRACER_UTILS_TEST_PROBES
    if (const auto* fakes = detail::g_spill_fakes.load(); fakes && fakes->disk)
        return fakes->disk(dir);
#endif
    const auto info = dstd::fs::stat(dir);
    if (!info) return dstd::nullopt;
    return info->id.dev;
}

dstd::String size(std::uint64_t n) {
    return human_bytes(static_cast<double>(n));
}

dstd::String size(dstd::Optional<std::uint64_t> n) {
    return n ? size(*n) : dstd::String("unknown");
}

}  // namespace

SpillFolder::SpillFolder(dstd::PathView at,
                         dstd::SharedPtr<detail::SpillDisk> on)
    : dir(at),
      disk(std::move(on)),
      in_memory(is_memory_filesystem(filesystem_kind(at))) {}

// This takes no link and no folder in which another process has files.
SpillFolder::~SpillFolder() {
    if (is_ours.load(std::memory_order_relaxed) &&
        maker == dstd::internal::process_id())
        (void)dstd::internal::remove_empty_directory(
            dstd::CStringView(dir.c_str()));
}

void SpillFolder::mark_full(const dstd::Error& cause) noexcept {
    (cause.is_code(dstd::OsError::QuotaReached) ? is_over_quota : disk->is_full)
        .store(true, std::memory_order_relaxed);
}

void SpillFolder::clear_full() noexcept {
    is_over_quota.store(false, std::memory_order_relaxed);
    disk->is_full.store(false, std::memory_order_relaxed);
}

dstd::Error SpillFolder::with_room(const dstd::Error& cause) const {
    return dstd::Error::from_format<"{}; {} free, {} of our spill files there">(
        cause.condition(), cause.message(), size(free_bytes(dir)),
        size(held.load(std::memory_order_relaxed)));
}

bool detail::SpillDisk::take(dstd::PathView dir, std::uint64_t bytes,
                             double percent) {
    constexpr std::uint64_t MAX_UNCHECKED = std::uint64_t{64} << 20;
    // The threshold first: `written` has the bytes that came before it.
    const auto is_due = [&] {
        const std::uint64_t end = next_check.load(std::memory_order_seq_cst);
        return written.load(std::memory_order_relaxed) + bytes > end;
    };
    // Pairs with the release at the end: who sees the first bytes of a new
    // start sees the `next_check` set with them, not the one of the start
    // before.
    std::uint64_t held = live.load(std::memory_order_acquire);
    // This and is_due() pair with the two under the lock: `next_check` is zero
    // here, or that one sees the pending bytes.
    pending.fetch_add(bytes, std::memory_order_seq_cst);
    while (held != 0 && !is_due())
        if (live.compare_exchange_weak(held, held + bytes,
                                       std::memory_order_acquire)) {
            written.fetch_add(bytes, std::memory_order_relaxed);
            return true;
        }
    pending.fetch_sub(bytes, std::memory_order_relaxed);
    std::lock_guard<std::mutex> lock(dstd::Singleton<Folders>::get().mu);
    held = live.load(std::memory_order_relaxed);
    if (held == 0) free_at_start.reset();
    std::uint64_t step = MAX_UNCHECKED;
    const bool is_checked = held == 0 || is_due();
    if (is_checked) {
        next_check.store(0, std::memory_order_seq_cst);
        // Before the free space, so bytes that land in between count twice and
        // not never.
        const std::uint64_t coming = pending.load(std::memory_order_seq_cst);
        const auto free_now = free_bytes(dir);
        if (!free_at_start) free_at_start = free_now;
        if (free_now) {
            const std::uint64_t room = detail::spill_room(
                *free_at_start, *free_now - std::min(*free_now, coming),
                percent);
            if (room < bytes) return false;
            step = std::min(step, (room - bytes) / 8);
        }
    }
    const std::uint64_t end =
        written.fetch_add(bytes, std::memory_order_relaxed) + bytes;
    if (is_checked) next_check.store(end + step, std::memory_order_release);
    pending.fetch_add(bytes, std::memory_order_relaxed);
    live.fetch_add(bytes, std::memory_order_release);
    return true;
}

dstd::Optional<std::uint64_t> detail::SpillDisk::start() const {
    std::lock_guard<std::mutex> lock(dstd::Singleton<Folders>::get().mu);
    return free_at_start;
}

namespace {

template <typename State, auto Member>
void drop(State& held) {
    std::lock_guard<std::mutex> lock(held.mu);
    (held.*Member).clear();
}

void drop_folders(Folders& known) {
    std::lock_guard<std::mutex> lock(known.mu);
    known.clear();
}

Folders& folders() {
    return dstd::singleton_cleared_at_shutdown<Folders, &drop_folders>();
}

// filesystem_kind(), asked once for each device.
FilesystemKind kind_of(dstd::PathView dir) {
    const auto info = dstd::fs::stat(dir);
    if (!info) return filesystem_kind(dir);
    Folders& known = folders();
    {
        std::lock_guard<std::mutex> lock(known.mu);
        const auto found = known.kinds.find(info->id.dev);
        if (found != known.kinds.end()) return found->second;
    }
    const FilesystemKind kind = filesystem_kind(dir);
    if (kind == FilesystemKind::Unknown) return kind;
    const auto after = dstd::fs::stat(dir);
    if (!after || after->id.dev != info->id.dev) return kind;
    std::lock_guard<std::mutex> lock(known.mu);
    return known.kinds.emplace(info->id.dev, kind).first->second;
}

// Whether a file went into this folder before.
bool is_in_use(dstd::PathView dir) {
    Folders& known = folders();
    std::lock_guard<std::mutex> lock(known.mu);
    return known.by_path.contains(dir.str());
}

struct SpillSlot {
    memory::detail::ExternalSlot slot;
};

memory::detail::ExternalSlot& spill_slot() {
    return dstd::Singleton<SpillSlot>::get().slot;
}

dstd::SharedPtr<SpillFolder> folder_of(dstd::PathView dir) {
    // The folders outlive the pool of the first query that spills.
    const memory::detail::Scope in_root(memory::root_pool());
    Folders& known = folders();
    std::lock_guard<std::mutex> lock(known.mu);
    const auto found = known.by_path.find(dir.str());
    if (found != known.by_path.end()) return found->second;
    // Not at load, where it would start the memory manager. A fork in between
    // finds the lock held, and the child comes here again.
    memory::detail::ExternalSlot& slot = spill_slot();
    if (!slot) slot = memory::detail::attach_external("spill");
    const auto id = disk_of(dir);
    dstd::SharedPtr<detail::SpillDisk> disk;
    if (id) disk = known.disks[*id];
    if (!disk) disk = dstd::make_shared<detail::SpillDisk>(free_bytes(dir));
    if (id) known.disks[*id] = disk;
    auto folder = dstd::make_shared<SpillFolder>(dir, std::move(disk));
    known.by_path.emplace(dstd::String(dir.str()), folder);
    DFTRACER_UTILS_LOG_INFO("spill directory: {}", dir.str());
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

// With no spill byte held, what was full may have room again.
void forget_full() {
    if (g_live.load(std::memory_order_relaxed) != 0) return;
    Folders& known = folders();
    std::lock_guard<std::mutex> lock(known.mu);
    for (auto& [path, folder] : known.by_path) folder->clear_full();
}

// One warning for each named folder that is passed over.
void warn_passed_over(dstd::PathView dir, const dstd::Error& cause) {
    Folders& known = folders();
    {
        std::lock_guard<std::mutex> lock(known.mu);
        if (std::exchange(known.named[dstd::String(dir.str())], true)) return;
    }
    DFTRACER_UTILS_LOG_WARN(
        "spill directory '{}' of {} cannot be used ({}); spill files go to the "
        "others",
        dir.str(), constants::SPILL_DIR_ENV, cause.message());
}

// The prefixes in each spill directory whose old directories are gone.
struct SweptPrefixes {
    std::mutex mu;
    dstd::Set<dstd::String> prefixes;
};

struct PrivateDirs {
    std::mutex mu;
    dstd::Map<dstd::String, dstd::WeakPtr<ScopedSpillSubdir>> by_root;
};

// What another thread of the parent was changing at the fork is made anew, as
// is what it had locked while it read the free space. The live bytes stay, as
// the child has the open files too.
[[maybe_unused]] void renew_in_child() noexcept {
    g_written_by_parent.store(g_written.load(std::memory_order_relaxed),
                              std::memory_order_relaxed);
    const auto renew = []<typename State>(State& held) {
        if (!dstd::is_idle_in_child(held.mu)) new (&held) State();
    };
    Folders& known = dstd::Singleton<Folders>::get();
    renew(known);
    // The writes of the other threads never end in the child.
    for (auto& [path, folder] : known.by_path)
        folder->disk->pending.store(0, std::memory_order_relaxed);
    renew(dstd::Singleton<SweptPrefixes>::get());
    renew(dstd::Singleton<PrivateDirs>::get());
}

[[maybe_unused]] const bool FORK_HOOKED = [] {
    if constexpr (dstd::internal::CAN_FORK) {
        dstd::Singleton<Folders>::get();
        dstd::Singleton<SweptPrefixes>::get();
        dstd::Singleton<PrivateDirs>::get();
        spill_slot();
        memory::detail::add_fork_hook(&renew_in_child);
    }
    return true;
}();

dstd::Error limit_cause(const SpillFolder& folder, SpillStop stop,
                        std::uint64_t bytes) {
    const std::uint64_t held = stop == SpillStop::Share
                                   ? folder.disk->live.load()
                                   : g_live.load(std::memory_order_relaxed);
    return dstd::Error::from_format<
        "{}={} is reached: {} more asked, {} of spill files held, {} free now, "
        "{} free at the start; raise it to go on">(
        dstd::Condition::NoSpace, constants::SPILL_LIMIT_ENV,
        spill_limit_text(), size(bytes), size(held),
        size(free_bytes(folder.dir)), size(folder.disk->start()));
}

}  // namespace

namespace detail {

dstd::Result<SpillDirs> spill_dirs() {
    if (auto limit = spill_limit(); !limit)
        return dstd::Unexpected(std::move(limit).error());
    SpillDirs all = named_spill_dirs(
        Env::get(constants::SPILL_DIR_ENV).value_or(dstd::StringView()));
    if (!all.dirs.empty()) {
        Folders& known = folders();
        for (const dstd::Path& dir : all.dirs) {
            {
                const memory::detail::Scope in_root(memory::root_pool());
                std::lock_guard<std::mutex> lock(known.mu);
                if (!known.named.emplace(dstd::String(dir.str()), false).second)
                    continue;
            }
            auto usable = make_usable(dir);
            if (!usable && all.dirs.size() > 1)
                warn_passed_over(dir, usable.error());
        }
        return all;
    }
    all.is_named = false;
    for (const dstd::Path& dir : job_dirs()) add_once(all.dirs, dir);
    for (const dstd::Path& dir : local_spill_roots()) add_once(all.dirs, dir);
    const dstd::Path temp = dstd::fs::temp_directory();
    const dstd::Path work = dstd::fs::current_path().value_or(dstd::Path());
    for (const dstd::Path& dir : spill_fallbacks(
             is_directory(temp) ? temp.view() : dstd::PathView(), work,
             kind_of(work), Env::get("HOME").value_or(dstd::StringView())))
        add_once(all.dirs, dir);
    if (!work.empty()) all.work = work / WORK_SPILL_DIR;
    return all;
}

namespace {

// Spilled bytes on a RAM-backed file system stay in memory, which is what
// spilling is meant to avoid.
bool is_on_ram(dstd::PathView dir) {
    const dstd::PathView parent = dir.parent();
    const auto present = dstd::fs::exists(dir);
    const dstd::Path probe(
        (present.has_value() && *present) || parent.empty() ? dir : parent);
    return is_memory_filesystem(kind_of(probe));
}

dstd::Unexpected<dstd::Error> no_spill_dir(dstd::Span<const SpillTry> tried) {
    if (tried.empty())
        return make_error<
            "spill: no spill directory off RAM (no writable local disk, and "
            "the temp and cache directories are RAM-backed or not writable); "
            "set {} to a directory on a disk or a parallel file system">(
            ErrorCode::Io, constants::SPILL_DIR_ENV);
    if (tried.size() == 1)
        return spill_error(tried[0].what, tried[0].dir, tried[0].cause);
    dstd::String list;
    bool is_full = false;
    for (const SpillTry& each : tried) {
        is_full |= each.cause.is(dstd::Condition::NoSpace);
        dstd::fmt_append<"{}cannot {} '{}' ({})">(
            list, list.empty() ? "" : ", ", each.what, each.dir.str(),
            each.cause.message());
    }
    return make_error<"spill: no spill directory can be used: {}; {}">(
        is_full ? ErrorCode::NoSpace : ErrorCode::Io, list, way_out(is_full));
}

}  // namespace

bool has_spill_disk() {
    const auto all = spill_dirs();
    // The first spill gives the error of the settings.
    return !all || all->is_named ||
           std::any_of(all->dirs.begin(), all->dirs.end(),
                       [](const dstd::Path& dir) { return !is_on_ram(dir); });
}

dstd::Result<void> make_in_spill_dirs(
    const SpillDirs& all, dstd::Vector<SpillTry>& tried, dstd::StringView what,
    dstd::FunctionRef<dstd::Result<void>(dstd::PathView)> make) {
    constexpr int RETRIES = 8;
    // Not after a failed write, whose folder was marked a moment ago.
    if (tried.empty()) forget_full();
    for (const bool is_last_round : {false, true})
        for (const dstd::Path& dir : all.dirs) {
            const auto is_dir = [&](const SpillTry& t) { return t.dir == dir; };
            if (std::any_of(tried.begin(), tried.end(), is_dir)) continue;
            if (!all.is_named && is_on_ram(dir)) continue;
            // One that goes away now is made again below.
            auto usable =
                is_in_use(dir) ? dstd::Result<void>() : make_usable(dir);
            if (!usable) {
                if (!all.is_named) continue;
                if (all.dirs.size() > 1) warn_passed_over(dir, usable.error());
                tried.push_back({dir, USE, usable.error(), nullptr});
                continue;
            }
            const auto folder = folder_of(dir);
            const auto full = std::find_if(
                tried.begin(), tried.end(), [&](const SpillTry& t) {
                    return t.full_disk && t.full_disk == folder->disk;
                });
            if (full != tried.end()) {
                auto cause =
                    dstd::Error::from_format<"on the same full disk as '{}'">(
                        dstd::Condition::NoSpace, full->dir.str());
                tried.push_back({dir, what, folder->with_room(cause), nullptr});
                continue;
            }
            if (!is_last_round && folder->is_full()) continue;
            if (dir == all.work)
                folder->is_ours.store(true, std::memory_order_relaxed);
            auto made = make(dir);
            for (int left = RETRIES; left > 0 && !made && usable &&
                                     made.error().is(dstd::Condition::NotFound);
                 --left) {
                usable = make_usable(dir);
                made = usable ? make(dir) : usable;
            }
            if (made) return made;
            const dstd::Error& cause = made.error();
            if (dstd::is_os_exhausted(cause))
                return spill_error(what, dir, cause);
            if (!cause.is(dstd::Condition::NoSpace)) {
                if (all.is_named && all.dirs.size() > 1)
                    warn_passed_over(dir, cause);
                tried.push_back({dir, what, cause, nullptr});
                continue;
            }
            folder->mark_full(cause);
            const bool is_quota = cause.is_code(dstd::OsError::QuotaReached);
            tried.push_back({dir, what, folder->with_room(cause),
                             is_quota ? nullptr : folder->disk});
        }
    return no_spill_dir(tried);
}

dstd::Result<dstd::SharedPtr<ScopedSpillSubdir>> private_dir(
    dstd::PathView root) {
    const memory::detail::Scope in_root(memory::root_pool());
    PrivateDirs& known = dstd::singleton_cleared_at_shutdown<
        PrivateDirs, &drop<PrivateDirs, &PrivateDirs::by_root>>();
    std::lock_guard<std::mutex> lock(known.mu);
    auto& place = known.by_root[dstd::String(root.str())];
    if (auto held = place.lock(); held && held->is_maker()) return held;
    auto made = ScopedSpillSubdir::create_in(root, "dftu_spill");
    if (!made) return dstd::Unexpected(std::move(made).error());
    auto held = dstd::make_shared<ScopedSpillSubdir>(std::move(*made));
    place = held;
    return held;
}

void forget_private_dir(dstd::PathView root) {
    PrivateDirs& known = dstd::Singleton<PrivateDirs>::get();
    std::lock_guard<std::mutex> lock(known.mu);
    known.by_root[dstd::String(root.str())].reset();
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
      file_limit_(dstd::internal::file_size_limit()) {}

void SpillCharge::show(std::ptrdiff_t delta) noexcept {
    using Kind = memory::detail::ExternalSlot::Kind;
    spill_slot().add(delta,
                     folder_->in_memory ? Kind::Counted : Kind::Reported);
}

void SpillCharge::written(std::uint64_t bytes) noexcept {
    if (limit_.percent != 0)
        folder_->disk->pending.fetch_sub(bytes, std::memory_order_release);
}

dstd::Optional<SpillRefusal> SpillCharge::take(std::uint64_t bytes,
                                               std::uint64_t end) {
    if (bytes == 0) return dstd::nullopt;
    if (end > file_limit_)
        return SpillRefusal{
            SpillStop::FileSize,
            dstd::Error::from_format<
                "File too large: the limit of this process is {}; raise it "
                "with ulimit -f">(dstd::Condition::Io, size(file_limit_))};
    // First, since it can wait for the disk: a child forked in that time must
    // not get bytes in g_live that nobody owns. With a percentage there is no
    // limit in bytes, so nothing below refuses what it took.
    if (limit_.percent != 0 &&
        !folder_->disk->take(folder_->dir, bytes, limit_.percent)) {
        folder_->disk->is_full.store(true, std::memory_order_relaxed);
        return SpillRefusal{SpillStop::Share,
                            limit_cause(*folder_, SpillStop::Share, bytes)};
    }
    std::uint64_t live = g_live.load(std::memory_order_relaxed);
    do {
        if (limit_.bytes != 0 &&
            (live >= limit_.bytes || bytes > limit_.bytes - live))
            return SpillRefusal{SpillStop::Bytes,
                                limit_cause(*folder_, SpillStop::Bytes, bytes)};
    } while (!g_live.compare_exchange_weak(live, live + bytes,
                                           std::memory_order_relaxed));
    g_written.fetch_add(bytes, std::memory_order_relaxed);
    folder_->held.fetch_add(bytes, std::memory_order_relaxed);
    // The slot stops at zero, so it has the bytes before a release() sees them.
    show(static_cast<std::ptrdiff_t>(bytes));
    bytes_.fetch_add(bytes, std::memory_order_release);
    return dstd::nullopt;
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
    folder_->held.fetch_sub(take, std::memory_order_relaxed);
    if (limit_.percent != 0)
        folder_->disk->live.fetch_sub(take, std::memory_order_relaxed);
}

SpillCharge::~SpillCharge() { release(bytes()); }

dstd::Result<ScopedSpillSubdir> ScopedSpillSubdir::create_in(
    dstd::PathView root, dstd::StringView prefix) {
    SweptPrefixes& swept = dstd::singleton_cleared_at_shutdown<
        SweptPrefixes, &drop<SweptPrefixes, &SweptPrefixes::prefixes>>();
    {
        std::lock_guard<std::mutex> lock(swept.mu);
        if (swept.prefixes.emplace((root / prefix).str()).second)
            detail::sweep_stale(root, prefix);
    }
    auto made = dstd::TempDir::create(detail::owned_prefix(prefix), root);
    if (!made) return dstd::Unexpected(std::move(made).error());
    return ScopedSpillSubdir(made->release());
}

ScopedSpillSubdir::ScopedSpillSubdir(ScopedSpillSubdir&& other) noexcept
    : path_(std::exchange(other.path_, dstd::Path())), maker_(other.maker_) {}

ScopedSpillSubdir& ScopedSpillSubdir::operator=(
    ScopedSpillSubdir&& other) noexcept {
    if (this != &other) {
        remove();
        path_ = std::exchange(other.path_, dstd::Path());
        maker_ = other.maker_;
    }
    return *this;
}

ScopedSpillSubdir::~ScopedSpillSubdir() { remove(); }

void ScopedSpillSubdir::remove() noexcept {
    if (path_.empty()) return;
    // A forked child has a copy of the object, and its parent the directory.
    if (is_maker()) dstd::fs::remove_all(path_.view()).discard();
    path_ = dstd::Path();
}

}  // namespace dftracer::utils::common
