// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/trace/index/extensions/chunk_dimension_stats.h>
#include <dftracer/utils/trace/index/extensions/kinds/payloads.h>
#include <dftracer/utils/trace/index/schemas/dft/merged_statistics.h>

#include <utility>

namespace dftracer::utils::trace::index::schemas::dft {

namespace {

enum class Cover { Whole, Partial, Damaged };

void warn_damaged(const FileRef& file) {
    DFTRACER_UTILS_LOG_WARN(
        "index: damaged value counts of {}; its statistics do not use them",
        file.path());
}

// Adds the count granules of `path` into `into`. They are whole when they
// observed all `events`: a chunk whose counts were left out has no granule.
dstd::Result<Cover> add_counts(const Snapshot& snapshot, const FileRef& file,
                               dstd::StringView path, std::uint64_t events,
                               dstd::StringViewMap<std::uint64_t>& into) {
    auto found = granules(snapshot, file,
                          trace::index::store::IndexExtension::Counts, path);
    if (!found) return dstd::Unexpected<dstd::Error>(found.error());
    std::uint64_t observed = 0;
    for (const auto& [granule, bytes] : *found) {
        auto counts = trace::index::extensions::kinds::decode_counts(bytes);
        if (!counts) return Cover::Damaged;
        if (!counts->compressed) continue;
        const auto values = trace::index::extensions::CountsBuilder::decompress(
            counts->compressed->data(), counts->compressed->size());
        if (!values) {
            if (values.error() ==
                trace::index::extensions::CountsError::Damaged)
                return Cover::Damaged;
            continue;
        }
        observed += counts->observed;
        for (const auto& [k, v] : *values) into[k] += v;
    }
    return observed == events ? Cover::Whole : Cover::Partial;
}

}  // namespace

dstd::Result<bool> add_path_counts(const Snapshot& snapshot,
                                   const FileRef& file, dstd::StringView path,
                                   std::uint64_t events,
                                   dstd::StringViewMap<std::uint64_t>& into) {
    const auto held = read_extension_current(
        snapshot, file, trace::index::store::IndexExtension::Counts);
    if (!held.has_value() || !*held) return held;
    const auto cover = add_counts(snapshot, file, path, events, into);
    if (!cover) return cover.error();
    if (*cover == Cover::Damaged) warn_damaged(file);
    return *cover == Cover::Whole;
}

dstd::Result<dstd::Optional<MergedStatisticsResult>> merged_statistics(
    const Snapshot& snapshot, const FileRef& file) {
    auto rows = chunk_stats(snapshot, file);
    if (!rows) return dstd::Unexpected<dstd::Error>(rows.error());
    if (rows->empty()) return dstd::Optional<MergedStatisticsResult>{};
    MergedStatisticsResult merged;
    for (auto& row : *rows) {
        if (merged.chunk_count == 0)
            merged.stats = std::move(row.stats);
        else
            merged.stats.merge_from(row.stats);
        ++merged.chunk_count;
    }
    const auto has_counts = read_extension_current(
        snapshot, file, trace::index::store::IndexExtension::Counts);
    if (!has_counts.has_value()) return has_counts.error();
    if (*has_counts) {
        const dstd::Pair<dstd::StringView,
                         decltype(merged.stats.category_counts)*>
            counted[] = {{"cat", &merged.stats.category_counts},
                         {"name", &merged.stats.name_counts},
                         {"pid_tid", &merged.stats.pid_tid_counts}};
        bool is_damaged = false;
        for (const auto& [path, counts] : counted) {
            const auto cover = add_counts(snapshot, file, path,
                                          merged.stats.total_events, *counts);
            if (!cover) return cover.error();
            if (*cover != Cover::Whole) counts->clear();
            is_damaged = is_damaged || *cover == Cover::Damaged;
        }
        if (is_damaged) warn_damaged(file);
    }
    return dstd::Optional<MergedStatisticsResult>(std::move(merged));
}

}  // namespace dftracer::utils::trace::index::schemas::dft
