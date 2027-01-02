// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/trace/index/extensions/kinds/payloads.h>
#include <dftracer/utils/trace/index/extensions/kinds/time_bounds.h>
#include <dftracer/utils/trace/index/tables.h>

#include <algorithm>
#include <cmath>
#include <cstdlib>
#include <system_error>

namespace dftracer::utils::trace::index::extensions::kinds {

namespace {
// Calls `visit(granule, zone)` for each zone of the zonemap of `path`. A
// zonemap that is not current gives no zones.
template <class Visit>
dstd::Result<void> for_each_zone(const trace::index::Snapshot& snapshot,
                                 const trace::index::FileRef& file,
                                 dstd::StringView path, Visit visit) {
    const auto current = trace::index::read_extension_current(
        snapshot, file, trace::index::store::IndexExtension::Zonemap);
    if (!current.has_value()) return current.error();
    if (!*current) return {};
    const auto stored = trace::index::granules(
        snapshot, file, trace::index::store::IndexExtension::Zonemap, path);
    if (!stored) return stored.error();
    for (const auto& [granule, bytes] : *stored) {
        const auto zone = decode_zone(bytes);
        if (zone) visit(granule, *zone);
    }
    return {};
}

// Per chunk, the [min, max] of the zonemap of `path`.
dstd::Result<
    dstd::HashMap<std::uint64_t, dstd::Pair<std::uint64_t, std::uint64_t>>>
chunk_bounds(const trace::index::Snapshot& snapshot,
             const trace::index::FileRef& file, dstd::StringView path) {
    dstd::HashMap<std::uint64_t, dstd::Pair<std::uint64_t, std::uint64_t>> out;
    const auto read = for_each_zone(
        snapshot, file, path, [&out](std::uint64_t granule, const auto& zone) {
            if (!zone.exact()) return;
            const auto lo = zone.min_u64();
            const auto hi = zone.max_u64();
            if (lo && hi)
                out.emplace(granule,
                            dstd::Pair<std::uint64_t, std::uint64_t>{*lo, *hi});
        });
    if (!read) return read.error();
    return out;
}

}  // namespace

dstd::Result<
    dstd::HashMap<std::uint64_t, dstd::Pair<std::uint64_t, std::uint64_t>>>
chunk_time_bounds(const trace::index::Snapshot& snapshot,
                  const trace::index::FileRef& file) {
    auto bounds = chunk_bounds(snapshot, file, "te");
    if (!bounds || bounds->empty()) return bounds;
    const auto starts = chunk_value_ranges(snapshot, file, "ts");
    if (!starts) return starts.error();
    const auto durations = chunk_value_ranges(snapshot, file, "dur");
    if (!durations) return durations.error();
    // An older build let an end past 2^64 wrap to a small one.
    constexpr double WRAPS = 0x1.fffffffffffp63;
    for (auto& [chunk, range] : *bounds) {
        const auto start = starts->find(chunk);
        const auto duration = durations->find(chunk);
        if (start != starts->end() && duration != durations->end() &&
            start->second.second + duration->second.second >= WRAPS)
            range.second = UINT64_MAX;
    }
    return bounds;
}

dstd::Result<
    dstd::HashMap<std::uint64_t, dstd::Pair<std::uint64_t, std::uint64_t>>>
chunk_start_bounds(const trace::index::Snapshot& snapshot,
                   const trace::index::FileRef& file) {
    return chunk_bounds(snapshot, file, "ts");
}

dstd::Result<dstd::HashSet<std::uint64_t>> chunks_without_starts(
    const trace::index::Snapshot& snapshot, const trace::index::FileRef& file,
    std::uint64_t begin, std::uint64_t end) {
    dstd::HashSet<std::uint64_t> out;
    if (!trace::index::extension_current(
            snapshot, file, trace::index::store::IndexExtension::Zonemap))
        return out;
    const auto stored = trace::index::granules(
        snapshot, file, trace::index::store::IndexExtension::Zonemap, "ts");
    if (!stored) return stored.error();
    for (const auto& [granule, bytes] : *stored) {
        auto zone = decode_zone(bytes);
        if (zone && zone->histogram && !zone->histogram->empty() &&
            zone->histogram->count_in_range(begin, end) == 0)
            out.insert(granule);
    }
    return out;
}

dstd::Result<trace::index::gzip::TimeBounds> file_time_bounds(
    const trace::index::Snapshot& snapshot, const trace::index::FileRef& file) {
    trace::index::gzip::TimeBounds bounds;
    const auto chunks = chunk_time_bounds(snapshot, file);
    if (!chunks) return chunks.error();
    for (const auto& [granule, range] : *chunks) {
        if (range.first > range.second) continue;
        bounds.valid = true;
        bounds.min_timestamp_us =
            std::min(bounds.min_timestamp_us, range.first);
        bounds.max_timestamp_us =
            std::max(bounds.max_timestamp_us, range.second);
    }
    return bounds;
}

dstd::Result<dstd::HashMap<std::uint64_t, dstd::Optional<std::uint64_t>>>
chunk_time_minima(const trace::index::Snapshot& snapshot,
                  const trace::index::FileRef& file, dstd::StringView path,
                  double factor) {
    dstd::HashMap<std::uint64_t, dstd::Optional<std::uint64_t>> out;
    const auto read = for_each_zone(
        snapshot, file, path, [&](std::uint64_t granule, const auto& zone) {
            auto& first = out[granule];
            if (!zone.min_exact() || zone.min_is_negative()) return;
            if (factor == 1.0) first = zone.min_u64();
            if (!first) {
                const auto lo = zone.min_double();
                if (lo && *lo >= 0 && *lo * factor < 0x1p64)
                    first =
                        static_cast<std::uint64_t>(std::round(*lo * factor));
            }
        });
    if (!read) return read.error();
    return out;
}

dstd::Result<dstd::HashMap<std::uint64_t, dstd::Pair<double, double>>>
chunk_value_ranges(const trace::index::Snapshot& snapshot,
                   const trace::index::FileRef& file, dstd::StringView path) {
    dstd::HashMap<std::uint64_t, dstd::Pair<double, double>> out;
    const auto read = for_each_zone(
        snapshot, file, path, [&out](std::uint64_t granule, const auto& zone) {
            const auto lo = zone.min_double();
            const auto hi = zone.max_double();
            if (lo && hi && *lo <= *hi)
                out.emplace(granule, dstd::Pair<double, double>{*lo, *hi});
        });
    if (!read) return read.error();
    return out;
}

dstd::Result<dstd::Optional<dstd::Pair<double, double>>> file_value_range(
    const trace::index::Snapshot& snapshot, const trace::index::FileRef& file,
    dstd::StringView path) {
    dstd::Optional<dstd::Pair<double, double>> out;
    const auto ranges = chunk_value_ranges(snapshot, file, path);
    if (!ranges) return ranges.error();
    for (const auto& [granule, range] : *ranges) {
        out =
            out ? dstd::Pair<double, double>{std::min(out->first, range.first),
                                             std::max(out->second,
                                                      range.second)}
                : range;
    }
    return out;
}

}  // namespace dftracer::utils::trace::index::extensions::kinds
