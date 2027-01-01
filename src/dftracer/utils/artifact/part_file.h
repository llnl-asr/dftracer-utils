// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_PART_FILE_H
#define DFTRACER_UTILS_ARTIFACT_PART_FILE_H

#include <dftracer/utils/artifact/change.h>
#include <dftracer/utils/artifact/item_list.h>
#include <dftracer/utils/artifact/private_file.h>
#include <dftracer/utils/artifact/staging.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// How long a dropped part file stays for those who read it: a day, and an hour
/// for the end of the change that dropped it.
inline constexpr std::int64_t DROPPED_US = 25 * HOUR_US;
/// How long a part file with no last name stays for the writer that makes it.
inline constexpr std::int64_t UNNAMED_US = 7 * 24 * HOUR_US;

/// The folder for the new part files of the artifact @p path: `<name>.parts`,
/// or an InvalidArgument error when the list cannot hold that name.
dstd::Result<dstd::String> part_folder_of(dstd::PathView path);

/// A new file for a partition in @p folder, which it makes too. Its name is
/// that of a part file of the artifact @p id with `.new` after it.
dstd::Result<PrivateFile> make_part_file(dstd::PathView folder,
                                         std::uint64_t id, std::uint32_t mode);

/// Makes a complete artifact of @p staging, which holds the one table @p entry
/// in a file of @ref make_part_file, and closes it. The commit gives it its
/// last name. Each open of the file reads the meta and the source of @p entry,
/// so the artifact keeps them and they are empty here. Fills what @p partition
/// says about the file, but not that name.
dstd::Result<PrivateFile> finish_part_file(Staging& staging, Entry entry,
                                           Partition& partition);

struct OpenPart {
    dstd::File file;
    /// The one table in it.
    Entry entry;
};

/// Opens the part file of @p partition of the table @p table, whose folder lies
/// in @p beside, and checks that it is the one that the list names.
dstd::Result<OpenPart> open_part(dstd::PathView beside,
                                 const Partition& partition,
                                 dstd::StringView table);

/// Gives the files that @p list, that of the artifact @p path, dropped from
/// place @p first on the time @p now_us, in the list and on the disk. Takes
/// those of DROPPED_US before that out of it and deletes them. A file that
/// another artifact in the same folder uses, or can use because its list cannot
/// be read, stays, and so does one that got a later time on the disk. Under the
/// lock.
void settle_dropped(dstd::PathView path, ItemList& list, std::size_t first,
                    std::int64_t now_us);

/// Deletes the part files in the own folder of the artifact @p path that got no
/// last name for UNNAMED_US before @p now_us, and the folder when nothing is
/// left in it. Best effort.
void delete_unnamed_parts(dstd::PathView path, std::int64_t now_us);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_PART_FILE_H
