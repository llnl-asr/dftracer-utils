// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_TABLE_SOURCE_H
#define DFTRACER_UTILS_ARTIFACT_TABLE_SOURCE_H

#include <dftracer/utils/artifact/item_list.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// A plan over the table @p entry of @p file, which lies in the folder
/// @p beside. Reads the directory of a whole table now, and those of partitions
/// when a scan comes to them. Parts are skipped by their bounds and filters
/// only when @p is_trusted.
dstd::Result<dataframe::LazyFrame> scan_table(
    dstd::SharedPtr<const dstd::File> file, dstd::PathView beside,
    const Entry& entry, bool is_trusted);

/// Test only: the most bytes that one scan had in flight.
std::uint64_t peak_scan_bytes_for_test();
/// Test only: the most partitions that one scan had open or on their way.
std::uint64_t peak_open_partitions_for_test();
/// What a scan of a table with partitions does.
enum class ScanStep : std::uint8_t {
    /// A task opens a partition. The hook may wait.
    Open,
    /// The scan gets a partition that is open, a part of one or an error.
    Arrive
};
/// Test only: every later step calls @p hook first, with the number of the
/// partition in the list, until a call with null.
void watch_scans_for_test(dstd::Function<void(ScanStep, std::size_t)>* hook);
/// Test only: starts both peaks again.
void reset_scan_bytes_for_test();

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_TABLE_SOURCE_H
