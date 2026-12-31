// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/scratch.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/shutdown_singleton.h>
#include <dftracer/utils/memory/budget.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <mutex>
#include <new>
#include <utility>

namespace dftracer::utils::common {

namespace {

dstd::String env_str(dstd::StringView name) {
    auto v = Env::get(name);
    return v ? dstd::String(*v) : dstd::String();
}

dstd::String lower(dstd::String s) {
    detail::lower_ascii(s);
    return s;
}

// RAM-backed tmpfs (e.g. /dev/shm) is fastest and needs no fsync; node-local
// disk is the large-capacity fallback. Larger free space breaks ties.
int locality_tier(FilesystemKind kind) {
    if (kind == FilesystemKind::Tmpfs) return 2;
    if (kind == FilesystemKind::Local) return 1;
    return 0;
}

constexpr std::uint64_t MIN_HEADROOM_BYTES = 512ULL << 20;

// A mount can hold an index of `needed` bytes with headroom to spare. A tmpfs
// mount's statvfs free is only its size cap; its pages can spill to swap, but
// building an index through swap would be slow and risk thrashing, so bound it
// by real free RAM and never use more than half of that.
bool mount_has_room(dstd::PathView mount, FilesystemKind kind,
                    std::uint64_t needed) {
    if (needed == 0) return true;
    const auto space = dstd::fs::space(mount);
    if (!space) return false;
    std::uint64_t avail = space->available;
    if (is_memory_filesystem(kind)) {
        const std::uint64_t ram = memory::detect_available_memory();
        if (ram != 0 && ram < avail) avail = ram;
        if (needed * 2 > avail) return false;
    }
    return avail >= needed + MIN_HEADROOM_BYTES;
}

dstd::String current_user() {
    dstd::String u = env_str("USER");
    if (u.empty()) u = env_str("LOGNAME");
    if (u.empty()) u = dstd::internal::user_name();
    return u.empty() ? dstd::String("nobody") : u;
}

// Where our folders go on a mount, empty when we may not write to it. The
// temporary directory when it is on that disk: any user of Windows can make a
// folder in the root of a drive, and ours do not belong there.
dstd::Path place_on(const dstd::Path& mountpoint) {
    if (!detail::usable_dir(mountpoint)) return {};
    dstd::Path temp = dstd::internal::large_temp_directory();
    const auto disk = dstd::fs::stat(mountpoint);
    const auto temp_disk = dstd::fs::stat(temp);
    if (disk && temp_disk && disk->id.dev == temp_disk->id.dev &&
        detail::usable_dir(temp))
        return temp;
    return mountpoint;
}

constexpr dstd::StringView SESSION_PREFIX = "index";

// Where the sessions under `root` have their directories.
dstd::Path session_parent(dstd::PathView root) {
    return root / current_user() / "dftracer-utils";
}

// The space of a build that was killed counts for the next one.
void sweep_sessions(dstd::PathView root) {
    detail::sweep_stale(session_parent(root), SESSION_PREFIX);
}

dstd::Path compute_scratch_root(std::uint64_t needed) {
    const dstd::String forced = env_str("DFTRACER_UTILS_INDEX_SCRATCH");
    if (!forced.empty()) {
        const dstd::String f = lower(forced);
        if (f == "off" || f == "none" || f == "0" || f == "false") return {};
        const dstd::Path forced_path =
            dstd::fs::absolute(dstd::StringView(forced)).value_or(dstd::Path());
        if (!detail::usable_dir(forced_path)) return {};
        sweep_sessions(forced_path);
        return mount_has_room(forced_path.view(), filesystem_kind(forced_path),
                              needed)
                   ? forced_path
                   : dstd::Path();
    }

    dstd::Path best;
    int best_tier = 0;
    std::uint64_t best_avail = 0;
    for (const auto& m : list_mounts()) {
        const int tier = locality_tier(m.kind);
        if (tier == 0) continue;
        dstd::Path place = place_on(m.mountpoint);
        if (place.empty()) continue;
        sweep_sessions(place);
        if (!mount_has_room(place.view(), m.kind, needed)) continue;
        const auto space = dstd::fs::space(place.view());
        if (!space) continue;
        if (tier > best_tier ||
            (tier == best_tier && space->available > best_avail)) {
            best_tier = tier;
            best_avail = space->available;
            best = std::move(place);
        }
    }
    return best;
}

std::atomic<std::uint64_t> g_session_counter{0};

dstd::Vector<dstd::Path> compute_local_spill_roots() {
    // Mount roots and the per-user places on disk compete on free space: a
    // small writable mount must not win over /var/tmp on a large disk.
    dstd::Vector<detail::SpillBase> bases;
    auto add = [&](dstd::Path dir) {
        if (!detail::usable_dir(dir)) return;
        for (const detail::SpillBase& known : bases)
            if (known.dir == dir) return;
        const auto space = dstd::fs::space(dir.view());
        if (!space) return;
        bases.push_back({std::move(dir), space->available});
    };
    for (const auto& m : list_mounts())
        if (m.kind == FilesystemKind::Local) add(place_on(m.mountpoint));
    if (dstd::Path temp = dstd::internal::large_temp_directory();
        filesystem_kind(temp) == FilesystemKind::Local)
        add(std::move(temp));
    // ~/.cache is made only when nothing else can hold spill files.
    if (const dstd::String home = env_str("HOME"); !home.empty()) {
        dstd::Path cache = dstd::PathView(home) / ".cache";
        const auto exists = dstd::fs::is_directory(cache.view());
        if ((bases.empty() || (exists.has_value() && *exists)) &&
            filesystem_kind(cache) == FilesystemKind::Local)
            add(std::move(cache));
    }
    detail::sort_spill_bases(bases);
    dstd::Vector<dstd::Path> roots;
    for (const detail::SpillBase& base : bases)
        roots.push_back(dstd::normalize(base.dir / current_user() /
                                        "dftracer-utils" / "spill"));
    return roots;
}

struct Roots {
    dstd::Optional<dstd::Path> scratch;
    dstd::Optional<dstd::Vector<dstd::Path>> local_spill;
    std::once_flag scratch_once, spill_once;
    void renew_in_child() noexcept {
        new (&scratch_once) std::once_flag();
        new (&spill_once) std::once_flag();
    }
};

[[maybe_unused]] const bool FORK_HOOKED =
    dstd::renew_registry_in_child<Roots>();

void drop_roots(Roots& dropped) {
    std::lock_guard write(dstd::registry_write<Roots>());
    // A caller after shutdown gets an empty path or list.
    if (dropped.scratch) dropped.scratch.emplace();
    if (dropped.local_spill) dropped.local_spill.emplace();
}

Roots& roots() {
    return dstd::singleton_cleared_at_shutdown<Roots, &drop_roots>();
}

}  // namespace

namespace detail {

void sort_spill_bases(dstd::Span<SpillBase> bases) {
    dstd::stable_sort(bases.begin(), bases.end(),
                      [](const SpillBase& a, const SpillBase& b) {
                          return a.available > b.available;
                      });
}

}  // namespace detail

const dstd::Path& scratch_root() noexcept {
    auto& r = roots();
    std::call_once(r.scratch_once, [&] {
        if (r.scratch) return;
        DFTRACER_UTILS_TABLE_PROBE("scratch");
        auto path = compute_scratch_root(0);
        std::lock_guard write(dstd::registry_write<Roots>());
        r.scratch.emplace(std::move(path));
    });
    return *r.scratch;
}

const dstd::Vector<dstd::Path>& local_spill_roots() noexcept {
    auto& r = roots();
    std::call_once(r.spill_once, [&] {
        if (r.local_spill) return;
        DFTRACER_UTILS_TABLE_PROBE("spill");
        auto paths = compute_local_spill_roots();
        std::lock_guard write(dstd::registry_write<Roots>());
        r.local_spill.emplace(std::move(paths));
    });
    return *r.local_spill;
}

bool should_stage(dstd::CStringView dest) noexcept {
    const dstd::String mode = lower(env_str("DFTRACER_UTILS_INDEX_STAGE"));
    if (mode == "never" || mode == "off" || mode == "0") return false;
    // Cheap gate first: a local destination is the common case and never
    // stages, so skip the mount probing and mountpoint walks entirely.
    if (mode != "always" && !is_network_filesystem(filesystem_kind(dest)))
        return false;
    const dstd::Path& root = scratch_root();
    if (root.empty()) return false;
    if (mode == "always") return true;
    // No gain when scratch and destination share a mount.
    return find_mountpoint(root).str() != find_mountpoint(dest).str();
}

ScratchSession::ScratchSession(std::uint64_t estimated_bytes)
    : maker_(dstd::internal::process_id()) {
    const dstd::Path root = compute_scratch_root(estimated_bytes);
    if (root.empty()) return;
    const std::uint64_t id =
        g_session_counter.fetch_add(1, std::memory_order_relaxed);
    const dstd::Path dir = dstd::normalize(
        session_parent(root) /
        dstd::fmt<"{}{}">(detail::owned_prefix(SESSION_PREFIX), id));
    if (!dstd::fs::create_directories(dir.view()).has_value()) return;
    const auto is_dir = dstd::fs::is_directory(dir.view());
    if (is_dir.has_value() && *is_dir) dir_ = dir;
}

ScratchSession::ScratchSession(ScratchSession&& other) noexcept
    : dir_(std::move(other.dir_)), maker_(other.maker_), keep_(other.keep_) {
    other.dir_ = dstd::Path();
}

ScratchSession::~ScratchSession() {
    if (dir_.empty() || keep_ || maker_ != dstd::internal::process_id()) return;
    dstd::fs::remove_all(dir_.view()).discard();
}

dstd::Optional<ScratchSession> staged_build_scratch(
    dstd::Span<const dstd::Path> files) {
    std::uint64_t input_bytes = 0;
    for (const auto& file : files) {
        InputFileStat st;
        if (stat_input(file, st)) input_bytes += st.size;
    }
    const int factor =
        Env::get<int>("DFTRACER_UTILS_INDEX_SIZE_FACTOR").value_or(3);
    dstd::Optional<ScratchSession> scratch(
        std::in_place,
        input_bytes * static_cast<std::uint64_t>(factor > 0 ? factor : 1));
    if (!scratch->valid()) scratch.reset();
    return scratch;
}

}  // namespace dftracer::utils::common
