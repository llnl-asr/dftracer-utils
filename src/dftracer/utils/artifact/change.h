// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_CHANGE_H
#define DFTRACER_UTILS_ARTIFACT_CHANGE_H

#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/item_list.h>
#include <dftracer/utils/artifact/start_page.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// The path that a change follows from its start to its end: absolute and with
/// no symlink, so that all names of one file share one lock.
dstd::Result<dstd::Path> resolve(dstd::PathView path);

/// `<path>.<random>.new`, the name of a private file.
dstd::Path private_path(dstd::PathView path);

/// The artifact that a change starts from.
struct Target {
    dstd::File file;
    FileState state;
    /// The permission bits.
    std::uint32_t mode = 0;
};

/// Opens the artifact at @p path for a change, or nothing when no file is
/// there. An InvalidArgument error when the file has more than one name,
/// because a change would take the lock of one of them alone. A private name
/// that a crash left does not count, and with @p is_locked it is removed.
dstd::Result<dstd::Optional<Target>> open_target(dstd::PathView path,
                                                 bool is_locked);

/// An InvalidArgument error when @p list is larger than one can be. With
/// @p has_new_schema also when a reader would refuse it in a file whose bytes
/// end at @p end.
dstd::Result<void> check_list(const ItemList& list, bool has_new_schema,
                              std::uint64_t end);

/// Writes @p list after the items of @p out, and gives the start page that
/// names it: @p before with the next generation and at least this version.
dstd::Result<StartPage> write_list(Output& out, const ItemList& list,
                                   const StartPage& before);

/// The @p error of a change that can have worked all the same.
dstd::Result<void> unknown_outcome(const dstd::Error& error);

/// Writes @p page at @p offset and syncs.
dstd::Result<void> write_page(const dstd::File& file, const StartPage& page,
                              std::uint64_t offset,
                              dstd::SyncMode mode = dstd::SyncMode::Data);

/// Removes the private files and lock records beside the artifact @p path that
/// a crash left more than KEPT_US before @p now_us. Best effort.
void remove_leftovers(dstd::PathView path, std::int64_t now_us);

/// Whether @p name is that of a private file or a lock file of any artifact.
bool is_helper_name(dstd::StringView name);

/// Runs @p visit with the name of each entry of @p folder, as far as it can be
/// read. False when that is not all of it.
bool for_each_name(const dstd::Dir& folder,
                   dstd::FunctionRef<void(dstd::StringView)> visit);

/// Removes the file @p name of @p folder when its last change was more than
/// @p kept_us before @p now_us. Best effort.
void remove_if_old(const dstd::Dir& folder, dstd::StringView name,
                   std::int64_t now_us, std::int64_t kept_us);

inline constexpr std::int64_t HOUR_US = std::int64_t{3600} * 1'000'000;
/// How long a private file or a lock record that a crash left stays.
inline constexpr std::int64_t KEPT_US = 24 * HOUR_US;

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_CHANGE_H
