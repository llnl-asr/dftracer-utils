// SPDX-License-Identifier: MIT
#include <dftracer/utils/trace/index/extensions/chunk_dimension_stats.h>
#include <dftracer/utils/trace/index/extensions/kinds/payloads.h>
#include <dftracer/utils/trace/index/schemas/dft/merged_statistics.h>

#include <utility>

namespace dftracer::utils::trace::index::schemas::dft {

dstd::Result<void> add_path_counts(const Snapshot& snapshot,
                                   const FileRef& file, dstd::StringView path,
                                   dstd::StringViewMap<std::uint64_t>& into) {
    auto found = granules(snapshot, file,
                          trace::index::store::IndexExtension::Counts, path);
    if (!found) return dstd::Unexpected<dstd::Error>(found.error());
    for (const auto& [granule, bytes] : *found) {
        auto counts = trace::index::extensions::kinds::decode_counts(bytes);
        if (!counts || !counts->compressed) continue;
        const auto values = trace::index::extensions::CountsBuilder::decompress(
            counts->compressed->data(), counts->compressed->size());
        for (const auto& [k, v] : values) into[k] += v;
    }
    return {};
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
        for (const auto& [path, counts] : counted) {
            auto added = add_path_counts(snapshot, file, path, *counts);
            if (!added) return dstd::Unexpected<dstd::Error>(added.error());
        }
    }
    return dstd::Optional<MergedStatisticsResult>(std::move(merged));
}

}  // namespace dftracer::utils::trace::index::schemas::dft
