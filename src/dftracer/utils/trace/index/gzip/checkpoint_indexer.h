// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_GZIP_CHECKPOINT_INDEXER_H
#define DFTRACER_UTILS_TRACE_INDEX_GZIP_CHECKPOINT_INDEXER_H

#include <dftracer/utils/common/archive_format.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/build/index_visitor.h>
#include <dftracer/utils/trace/index/gzip/gzip_member_record.h>

#include <cstddef>
#include <cstdint>
#include <functional>

namespace dftracer::utils::trace::index::gzip {

/**
 * Abstract base interface for all indexer implementations.
 * This provides a common API for GZIP, TAR.GZ, and other archive indexers.
 */
class CheckpointIndexer {
   public:
    static constexpr std::uint64_t DEFAULT_CHECKPOINT_SIZE =
        common::constants::indexer::DEFAULT_CHECKPOINT_SIZE;

    virtual ~CheckpointIndexer() = default;

    // Core indexer operations
    /// Builds the index. An error result when the index cannot be built or
    /// written.
    virtual coro::CoroTask<dstd::Result<void>> try_build_async() const = 0;

    dstd::Result<void> try_build() const { return try_build_async().get(); }

    /// An error when the process had no descriptor or memory left to look: the
    /// index may be good, so it is not one to build again.
    virtual dstd::Result<bool> need_rebuild() const = 0;
    virtual bool exists() const = 0;

    using VisitorList =
        dstd::Vector<std::reference_wrapper<trace::index::build::IndexVisitor>>;

    virtual void set_visitors(VisitorList) {}

    /// Reads the index once. An error when the index exists and cannot be
    /// read. The accessors below read the loaded index: calling one when this
    /// fails ends the process, so a caller loads first and passes the error
    /// on. A file with no index loads as empty. Thread safe.
    virtual dstd::Result<void> load() const = 0;

    // Metadata accessors
    virtual dstd::PathView index_path() const = 0;
    virtual dstd::PathView archive_path() const = 0;
    virtual std::uint64_t checkpoint_size() const = 0;
    virtual std::uint64_t max_bytes() const = 0;
    virtual std::uint64_t line_count() const = 0;

    /// True when the loaded index holds the file.
    virtual bool is_indexed() const = 0;

    /// True when the file has a member that was cut or damaged, or whose
    /// checksum fails. Its text after the damage can parse as records the
    /// index did not count, so a reader checks that each line it serves
    /// parses to its end.
    virtual bool has_damage() const = 0;

    /// Member record (a member or a piece of one) containing `target_offset`
    /// (uncompressed). A RESTART piece also needs its `restart_window`.
    virtual bool find_member(std::size_t target_offset,
                             GzipMemberRecord &member) const = 0;

    /// Every member record in file order. Empty when the file was never
    /// indexed.
    virtual dstd::Vector<GzipMemberRecord> members() const = 0;

    /// The compressed offsets of the HEAD records, the members too big to hold
    /// whole, ascending. Empty when there are none or the file was never
    /// indexed. Valid while this indexer lives. Thread safe, like every read
    /// of a loaded indexer, so one indexer serves all tasks of a scan.
    virtual dstd::Span<const std::uint64_t> piece_heads() const = 0;

    /// False when a writer can still fill a hole in the file with no change of
    /// its size and mtime, so what this index gives may not be kept under them.
    virtual bool is_settled() const = 0;

    /// The end of the compressed bytes the index covers. A reader stops there,
    /// so it never sees a member the index did not verify. 0 means no bound.
    virtual std::uint64_t compressed_end() const = 0;

    /// The 32 KiB inflate window of RESTART piece `member_idx`; empty when
    /// the index has none for it.
    virtual dstd::String restart_window(std::uint64_t member_idx) const = 0;

    // Archive format identification
    virtual common::ArchiveFormat format_type() const = 0;
    virtual const char *format_name() const = 0;

   protected:
    CheckpointIndexer() = default;
    CheckpointIndexer(const CheckpointIndexer &) = delete;
    CheckpointIndexer &operator=(const CheckpointIndexer &) = delete;
};

}  // namespace dftracer::utils::trace::index::gzip

#endif  // DFTRACER_UTILS_TRACE_INDEX_GZIP_CHECKPOINT_INDEXER_H
