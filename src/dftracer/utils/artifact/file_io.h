// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_FILE_IO_H
#define DFTRACER_UTILS_ARTIFACT_FILE_IO_H

#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/block.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// The reads and writes of artifact files by this process.
struct IoCounters {
    std::uint64_t reads = 0;
    std::uint64_t bytes_read = 0;
    std::uint64_t writes = 0;
    std::uint64_t bytes_written = 0;
    std::uint64_t syncs = 0;
};
IoCounters io_counters();

/// One write or sync, in the order they ran.
struct IoEvent {
    bool is_sync = false;
    /// Of a sync.
    dstd::SyncMode mode = dstd::SyncMode::Data;
    std::uint64_t offset = 0;
    dstd::Vector<std::uint8_t> bytes;
};
/// Test only: every later write and sync goes to @p log too, until a call with
/// null. Not for writers on several threads.
void record_writes(dstd::Vector<IoEvent>* log);
/// Test only: the next read calls @p hook first, once. So does the next file
/// that a clean-up asks.
void call_before_read(dstd::Function<void()>* hook);
/// Calls that hook. For a step that is no read of its own.
void run_read_hook();

/// What changes the disk.
enum class IoStep : std::uint8_t {
    Create,
    Write,
    Sync,
    SyncFolder,
    Link,
    Rename
};
/// Test only: every later step calls @p hook first, until a call with null.
/// When the hook gives an error the step fails with it, and a write then leaves
/// half of its bytes, as on a full disk. Must be safe for the threads that
/// write.
void call_before_change(dstd::Function<dstd::Result<void>(IoStep)>* hook);
/// What the hook says about @p step.
dstd::Result<void> ask_hook(IoStep step);

/// Fills @p out from @p offset of @p file.
dstd::Result<void> read_exact(const dstd::File& file, std::uint64_t offset,
                              dstd::Span<std::uint8_t> out);

struct ByteRange {
    std::uint64_t offset = 0;
    std::uint64_t size = 0;

    std::uint64_t end() const { return offset + size; }
};

/// Some ranges of a file, held in memory. Ranges with less than NEAR_BYTES
/// between them come from one read, as that costs less than two.
class RangeReads {
   public:
    static constexpr std::uint64_t NEAR_BYTES = 64 * 1024;
    static constexpr std::uint64_t MAX_READ = std::uint64_t{8} << 20;

    /// Reads @p ranges, in any order, whose offsets count from @p base. Their
    /// ends must be inside the file. A range may be there twice.
    static dstd::Result<RangeReads> read(const dstd::File& file,
                                         std::uint64_t base,
                                         dstd::Vector<ByteRange> ranges);

    /// The reads that serve @p ranges, in the order of the file. Each range
    /// lies in one of them.
    static dstd::Vector<ByteRange> join(dstd::Vector<ByteRange> ranges);

    /// The bytes of one of the ranges, as long as this lives.
    dstd::ByteView at(const ByteRange& range) const;

   private:
    struct Read {
        ByteRange range;
        memory::BufferView bytes;
    };
    dstd::Vector<Read> reads_;
};

dstd::Result<void> write_all(const dstd::File& file, std::uint64_t offset,
                             dstd::ByteView bytes);
dstd::Result<void> sync_file(const dstd::File& file,
                             dstd::SyncMode mode = dstd::SyncMode::Data);
/// Makes a new or renamed file at @p path, which is absolute, durable.
dstd::Result<void> sync_folder_of(dstd::PathView path);

/// Opens the file at @p path to read it. While @ref rename_over replaces it,
/// Windows can have no file of that name for a moment.
dstd::Result<dstd::File> open_to_read(dstd::PathView path);

/// Makes a new file at @p path and opens it for reads and writes. An error when
/// the name is taken.
dstd::Result<dstd::File> create_file(dstd::PathView path, std::uint32_t mode);

/// Gives the file at @p from the second name @p to with a hard link. False when
/// that name is taken, which a network file system can also say of a link that
/// it made. An Unsupported error where the file system has no hard links.
dstd::Result<bool> make_link(dstd::PathView from, dstd::PathView to);

/// Changes the name of the file at @p from to @p to and replaces nothing. False
/// when something has that name. Without hard links the look and the rename are
/// two steps, so there no other writer may want the name now.
dstd::Result<bool> rename_new(dstd::PathView from, dstd::PathView to);

/// Makes the folder at @p path, or finds it there. Its name is durable then.
dstd::Result<void> make_folder(dstd::PathView path);

/// Changes the name of the file at @p from to @p to, which it replaces.
dstd::Result<void> rename_over(dstd::PathView from, dstd::PathView to);

/// Bytes on their way to a file, in order. A write ends at a multiple of
/// WRITE_BYTES of the file, except the last one, so that one stripe of a
/// parallel file system gets one write.
class Output {
   public:
    static constexpr std::uint64_t WRITE_BYTES = std::uint64_t{4} << 20;

    /// Starts at @p at. @p file must outlive this.
    Output(const dstd::File& file, std::uint64_t at) : file_(&file), at_(at) {}

    std::uint64_t position() const { return at_ + held_.size(); }
    dstd::Result<void> append(dstd::ByteView bytes);
    /// Zeros up to the next multiple of @p align.
    dstd::Result<void> align_to(std::uint64_t align);
    dstd::Result<void> flush();
    /// Goes back to @p position, which this has reached before. The bytes after
    /// it are written over.
    void rewind(std::uint64_t position);

   private:
    /// Room for @p size bytes in `held_`, or false when the process has none.
    bool make_room(std::size_t size);

    const dstd::File* file_;
    std::uint64_t at_;
    Room room_;
    dstd::RawBuffer<std::uint8_t> held_;
};

/// Appends the @p size bytes at @p offset of @p from to @p out.
template <class Out>
dstd::Result<void> copy_bytes(const dstd::File& from, std::uint64_t offset,
                              std::uint64_t size, Out& out) {
    dstd::RawBuffer<std::uint8_t> buffer;
    Room room;
    const std::uint64_t most = std::min(size, Output::WRITE_BYTES);
    DFTRACER_UTILS_TRY_VOID(
        room.need(static_cast<std::size_t>(most), "a copy"));
    buffer.reserve(static_cast<std::size_t>(most));
    for (std::uint64_t at = 0; at < size; at += buffer.size()) {
        buffer.resize(static_cast<std::size_t>(std::min(most, size - at)));
        DFTRACER_UTILS_TRY_VOID(
            read_exact(from, offset + at, {buffer.data(), buffer.size()}));
        DFTRACER_UTILS_TRY_VOID(
            out.append(dstd::ByteView(buffer.data(), buffer.size())));
    }
    return {};
}

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_FILE_IO_H
