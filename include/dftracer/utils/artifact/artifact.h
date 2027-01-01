// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_ARTIFACT_H
#define DFTRACER_UTILS_ARTIFACT_ARTIFACT_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

/// The `.dfa` artifact file: named tables, notes and blobs in one file that a
/// crash cannot leave half written.
namespace dftracer::utils::artifact {

/// What a change of a file fails with, beyond the conditions of
/// @ref dstd::Condition.
enum class ArtifactError : std::int32_t {
    /// Other writers held the lock file for too long. The message names the
    /// host and process of the last one.
    Busy,
};

inline constexpr dstd::ErrorDomain ARTIFACT_ERROR_DOMAIN =
    dstd::make_error_domain("dftracer.utils.artifact");

inline constexpr auto ARTIFACT_ERROR_INFOS = dstd::detail::make_error_table(
    ARTIFACT_ERROR_DOMAIN, {
                               {dstd::Condition::Timeout, "ARTIFACT_BUSY"},
                           });

constexpr const dstd::ErrorCodeInfo& error_info(ArtifactError code) noexcept {
    return ARTIFACT_ERROR_INFOS[code];
}

enum class Kind : std::uint8_t {
    Table,
    Summary,
    Note,
    Blob,
    /// A kind, or a version of a kind, that this build does not know. A change
    /// of the file keeps such an item as it is.
    Unknown,
};

/// One named thing in a file.
struct Item {
    dstd::String name;
    Kind kind = Kind::Unknown;
    /// The kind as the file spells it, also for @ref Kind::Unknown.
    dstd::String kind_name;
    /// Bytes in the file, and in the part files of a table with partitions.
    std::uint64_t size = 0;
    /// Microseconds since 1970 UTC.
    std::int64_t created_us = 0;
    /// Of a table, 0 for any other kind.
    std::uint64_t rows = 0;
    std::uint64_t columns = 0;
    /// How many partitions are there, 0 for an item that is no table with
    /// partitions.
    std::uint64_t partition_count = 0;
    /// How many partitions make the whole table, when a save said it.
    dstd::Optional<std::uint64_t> num_partitions;
    /// The version of dftracer-utils that wrote the item.
    dstd::String engine;
    /// Each the text of one JSON object.
    dstd::String meta;
    dstd::String source;
};

struct OpenOptions {
    /// Whether the bounds and filters in the file are believed, so that a query
    /// skips the parts they rule out. A false bound hides rows and no checksum
    /// shows it: set this only for a file that a trusted program wrote, never
    /// for an upload or a download.
    bool is_trusted = false;
};

/// How a table is saved.
struct TableOptions {
    /// The text of one JSON object. Each member of it for a partition replaces
    /// the member of that name in the meta that the table has, and the others
    /// stay.
    dstd::StringView meta = "{}";
    /// Saves the rows as this partition of the table, from 0 on, in place of
    /// one with the same number. The rows of a table are those of its
    /// partitions in the order of the numbers, and each has the same columns.
    dstd::Optional<std::uint64_t> partition = {};
    /// How many partitions make the whole table, 1 to 1,000,000. A table with
    /// fewer of them does not open. Only with `partition`.
    dstd::Optional<std::uint64_t> num_partitions = {};
};

/**
 * @brief An open `.dfa` file, as it was when it was opened.
 *
 * A later change or @ref compact of the file does not show, and does not break
 * this File or a plan made from it. Only a partition that was replaced or
 * compacted more than 24 hours ago can be gone, which is an error of the run.
 * Move-only. The const calls may run on many threads at once.
 */
class File {
   public:
    /// Reads the start pages and the list of items. A Parse error when the
    /// file is damaged, cut short or no artifact file, and an Unsupported error
    /// when a later version wrote it in a way this build cannot read.
    static dstd::Result<File> open(dstd::PathView path,
                                   OpenOptions options = {});

    File(const File&) = delete;
    File& operator=(const File&) = delete;
    File(File&& other) noexcept;
    File& operator=(File&& other) noexcept;
    ~File();

    /// Every item, in the order of the list. The view lives as long as the
    /// File.
    dstd::Span<const Item> items() const noexcept;

    /// The table @p name as a plan that reads only the columns and parts the
    /// query needs. The plan keeps the file open, also after this File is gone.
    /// A NotFound error for no such item or a missing partition, an
    /// InvalidArgument error for an item that is no table. Damage in the rows
    /// and a partition that is gone are errors of the run.
    dstd::Result<dataframe::LazyFrame> table(dstd::StringView name) const;

    /// The bytes of an item that is no table, checked and decoded. A NotFound
    /// error for no such item, an InvalidArgument error for a table, an
    /// Unsupported error for a kind that does not say how its bytes are stored.
    dstd::Result<dstd::Vector<std::uint8_t>> bytes(dstd::StringView name) const;

   private:
    struct Impl;
    explicit File(dstd::UniquePtr<Impl> impl) noexcept;

    dstd::UniquePtr<Impl> impl_;
};

/**
 * @brief Any number of new items for a `.dfa` file, made visible at once.
 *
 * Only @ref commit takes the lock file `<path>.lock`, so many writers can
 * prepare their items at the same time. A crash, or an end without a commit,
 * leaves the old state. A call that fails adds nothing. Move-only, not thread
 * safe, an error in a forked child.
 */
class Writer {
   public:
    /// Starts a change of the file at @p path, or of a new file when there is
    /// none. A file with more than one hard link is an InvalidArgument error.
    static dstd::Result<Writer> open(dstd::PathView path);

    Writer(const Writer&) = delete;
    Writer& operator=(const Writer&) = delete;
    Writer(Writer&& other) noexcept;
    Writer& operator=(Writer&& other) noexcept;
    ~Writer();

    /// Adds @p frame, replacing an item of the same name. A name has 1 to 255
    /// bytes of UTF-8 and no control character. An index whose columns do not
    /// stand in the order of the index is an InvalidArgument error, because the
    /// file cannot keep that order.
    dstd::Result<void> add_table(dstd::StringView name,
                                 const dataframe::DataFrame& frame,
                                 const TableOptions& options = {});

    /// Runs @p plan and adds its rows as they come, so the table can be larger
    /// than memory. A plan whose columns only its rows can name is an
    /// InvalidArgument error: collect it, or select its columns.
    dstd::Result<void> add_table(dstd::StringView name,
                                 const dataframe::LazyFrame& plan,
                                 const TableOptions& options = {});

    dstd::Result<void> add_note(dstd::StringView name, dstd::StringView text);

    /// Adds @p bytes with @p media_type, such as `image/png`, as `media_type`
    /// of the meta.
    dstd::Result<void> add_blob(dstd::StringView name,
                                dstd::Span<const std::uint8_t> bytes,
                                dstd::StringView media_type);

    /// Takes @p name out of the list. Its bytes stay until @ref compact. When
    /// there is no such item then, @ref commit gives a NotFound error.
    dstd::Result<void> remove(dstd::StringView name);

    /// Plays the calls in order on the file as it is now, and makes the result
    /// visible and durable. Waits while others hold the lock, up to 30 s with
    /// no sign of life from them and 1 h in all, then fails with
    /// @ref ArtifactError::Busy. It can be called again after any failure to
    /// get the lock. Every other end closes the Writer. An error leaves the old
    /// state unless it says that the outcome is not known. The lock of a writer
    /// that died is taken over only on the same host, before a restart.
    dstd::Result<void> commit();

   private:
    struct Impl;
    explicit Writer(dstd::UniquePtr<Impl> impl) noexcept;

    dstd::UniquePtr<Impl> impl_;
};

/// Writes the file at @p path again without the bytes that no item uses and
/// with all partitions in it, and puts it in place of the old one in one step.
/// Takes the lock as @ref Writer::commit does. A File that is open goes on with
/// the old bytes. A crash leaves the old file or the new one.
///
/// A copy of a file with partitions uses the same part files. It is whole on
/// its own after this call, which it needs before it moves to another folder or
/// gets a name without `.dfa` in it.
dstd::Result<void> compact(dstd::PathView path);

/// Something in a file that is not as it should be.
struct Problem {
    /// The name of the item, empty when the problem is of the file.
    dstd::String item;
    /// Names the partition, the part and the column where there are any.
    dstd::String text;
};

/// What @ref verify found.
struct Report {
    /// The names of the items that were looked at, in the order of the list.
    /// Not there: an item of a kind that does not say how its bytes are stored.
    dstd::Vector<dstd::String> items;
    /// Those of the file, then those of each item. After 20 of one item, one
    /// line says how many more there are.
    dstd::Vector<Problem> problems;

    bool is_ok() const noexcept { return problems.empty(); }
};

/// Checks each item of the file at @p path and its part files: checksums, rows,
/// columns, and that the bounds and filters are true, so that a query with
/// @ref OpenOptions::is_trusted misses no row. It cannot find rows that
/// somebody changed on purpose with new checksums. Damage is a problem in the
/// report, and an error is what kept this from looking, such as no such file, a
/// failed read or a later version of the format. Takes no lock, repairs
/// nothing, and sees the file as it was when it was opened. A table can be
/// larger than memory.
dstd::Result<Report> verify(dstd::PathView path);

}  // namespace dftracer::utils::artifact

#endif  // DFTRACER_UTILS_ARTIFACT_ARTIFACT_H
