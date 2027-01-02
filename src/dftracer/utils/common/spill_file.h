// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_SPILL_FILE_H
#define DFTRACER_UTILS_COMMON_SPILL_FILE_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>
#include <unistd.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <utility>

namespace dftracer::utils::common {

class ScopedSpillSubdir;

namespace detail {
struct SpillDirs;
struct SpillTry;
}  // namespace detail

/// The bytes of a @ref SpillFile in one spill directory. On destruction the
/// file goes, and its charge unless something else holds that.
struct SpillPart {
    ~SpillPart();

    dstd::Path dir;
    /// The offset of its first byte in the spill file.
    std::uint64_t base = 0;
    // Before `home`, whose directory goes first: the charge holds the spill
    // directory, which goes only when it is empty.
    dstd::SharedPtr<SpillCharge> charge;
    /// The directory of `path`, null for a file with no name.
    dstd::SharedPtr<ScopedSpillSubdir> home;
    /// The name of a kept file, else empty.
    dstd::Path path;
    /// The one handle of a file with no name, and the one that writes a kept
    /// file, which is closed once no more goes to the part.
    dstd::File file;

   private:
    friend class SpillFile;
    std::uint64_t size_ = 0;
    // The handle that all readers of a kept file share while one is open. The
    // last reader resets it, else it keeps memory of that reader's pool.
    mutable std::mutex reading_mu_;
    mutable dstd::WeakPtr<const dstd::File> reading_;
};

/// One temp file in the directories of spill_dir(), gone with the object. When
/// a block finds no room in one directory, it and those after it go to the
/// next: a list of parts under one range of offsets. The bytes are in native
/// endianness. The size is charged to the "spill" external slot.
///
/// append() and read() may be called from many threads, and appends run one at
/// a time, so a worker that shares a file enters a coro::BlockingRegion first.
/// In a forked child each call fails with ForkedHandle and nothing is removed.
class SpillFile {
    struct Key {};

   public:
    enum class Name : std::uint8_t {
        /// Unlinked at creation, so a crash leaves nothing behind. Each part
        /// keeps a handle open.
        None,
        /// Named in a directory of this process. After close() a handle is
        /// open only while a @ref Reader or a read() uses it, so there can be
        /// more of these than the process may open.
        Kept,
    };

    /// The error of a file that cannot be created in any spill directory.
    static dstd::Result<dstd::UniquePtr<SpillFile>> create(
        Name name = Name::None);
    /// Use @ref create.
    SpillFile(Key, Name name, dstd::SharedPtr<const detail::SpillDirs> dirs);
    ~SpillFile();
    SpillFile(const SpillFile&) = delete;
    SpillFile& operator=(const SpillFile&) = delete;

    /// Writes `blocks` side by side in one part and returns the offset of the
    /// first byte, whose place in that part is a multiple of `align`. An error
    /// leaves the file as it was: NoSpace when no directory has room or past
    /// the bytes of a @ref SpillLimit, Io for a failed write or a block past
    /// the file size limit of the process.
    dstd::Result<std::uint64_t> append_blocks(
        dstd::Span<const dstd::ByteView> blocks, std::size_t align = 1);
    /// @ref append_blocks of one block.
    dstd::Result<std::uint64_t> append(const void* data, std::size_t n);

    /// Asked between blocks. Its error ends the work.
    using StopCheck = dstd::Function<dstd::Result<void>()>;
    /// What a file needs to go to another directory.
    struct Move {
        /// For the copy of its bytes, not empty.
        dstd::Span<std::uint8_t> buffer;
        /// Asked before each block of the copy, when it is not empty. It must
        /// not use the file.
        const StopCheck& stop;
    };
    /// append() for a file that stays one part, so that it can be mapped as
    /// one buffer. When its directory is full all its bytes go to the next one
    /// that was not full for this file before, and the file there goes. The
    /// errors of append_blocks(), and that of `move.stop`; past the file size
    /// limit of the process a move cannot help, so it is the Io error.
    dstd::Result<std::uint64_t> append_whole(dstd::ByteView block,
                                             const Move& move);
    /// A closed kept file of one part, open for reading. Io error when it was
    /// cut.
    dstd::Result<dstd::File> open_whole() const;

    /// Reads exactly `n` bytes at `offset`, also over the border of two parts.
    /// Io error past the end, or when a kept file was cut.
    dstd::Result<void> read(std::uint64_t offset, void* out,
                            std::size_t n) const;

    /// Drops the bytes from `to` on, an earlier size(), and their charge. For
    /// a file that no other thread writes and with no reader of those bytes.
    /// Clears the error that close() keeps, so `to` is no later than the last
    /// close() that worked.
    void rewind(std::uint64_t to) noexcept;

    /// Closes the handle that writes a kept file. The error is that of bytes
    /// which did not all reach the disk: nothing written since the last close()
    /// may be used then, and each close() fails until a rewind(). The next
    /// append_blocks() opens the file again.
    dstd::Result<void> close();

    std::uint64_t size() const noexcept {
        return size_.load(std::memory_order_relaxed);
    }

    /// Where a byte of the file is, for a caller that maps it.
    struct Place {
        dstd::SharedPtr<const SpillPart> part;
        std::uint64_t at = 0;
    };
    /// The place of `offset`, or for size() the end of the last part. Not in a
    /// forked child, where append_blocks() has told that already.
    Place place(std::uint64_t offset) const;

    class Reader;

   private:
    // A part and the handle to read its first `size` bytes, held open.
    struct Pin {
        dstd::SharedPtr<const SpillPart> part;
        dstd::SharedPtr<const dstd::File> kept;
        std::uint64_t size = 0;
    };
    struct Failure;

    bool is_maker() const noexcept { return maker_ == ::getpid(); }
    // Needs mu_.
    const dstd::SharedPtr<SpillPart>& part_of(std::uint64_t offset) const;
    dstd::Result<void> pin(Pin& held, std::uint64_t offset) const;
    dstd::Result<void> read_pinned(Pin& held, std::uint64_t offset, void* out,
                                   std::size_t n) const;
    static dstd::Result<dstd::File> open_to_read(const SpillPart& part,
                                                 std::uint64_t size);
    static void cut(SpillPart& part) noexcept;
    // The others need write_mu_.
    dstd::Result<dstd::SharedPtr<SpillPart>> make_part(dstd::PathView dir);
    dstd::Result<dstd::SharedPtr<SpillPart>> next_part(
        dstd::Vector<detail::SpillTry>& tried);
    dstd::Optional<Failure> write(SpillPart& part, std::uint64_t at,
                                  dstd::Span<const dstd::ByteView> blocks,
                                  std::uint64_t n);
    dstd::Result<std::uint64_t> append_to(
        dstd::Span<const dstd::ByteView> blocks, std::size_t align,
        const Move* move);
    // Copies the bytes of the last part to `to`. The Failure of a write, or
    // none.
    dstd::Result<dstd::Optional<Failure>> copy_last(SpillPart& to,
                                                    const Move& move);
    dstd::Result<void> publish(dstd::SharedPtr<SpillPart> part,
                               std::uint64_t to);
    dstd::Result<void> close_part(SpillPart& part);

    const Name name_;
    const pid_t maker_ = ::getpid();
    const dstd::SharedPtr<const detail::SpillDirs> dirs_;
    // One append, rewind or close at a time, until its bytes are on the disk.
    std::mutex write_mu_;
    dstd::Optional<dstd::Error> close_error_;  // needs write_mu_
    // The directories that append_whole() left. Needs write_mu_.
    dstd::Vector<detail::SpillTry> left_;
    // For the list of parts and their sizes. Never held while bytes move. A
    // writer also holds write_mu_, so it reads them without this one.
    mutable std::mutex mu_;
    // Never empty once create() is done.
    dstd::Vector<dstd::SharedPtr<SpillPart>> parts_;
    std::atomic<std::uint64_t> size_{0};
};

/// Reads a @ref SpillFile up to the end it had when the reader was made, while
/// others may still append. It holds the part it read last, so a kept file is
/// not opened for each read, and at most one handle. Copies and the readers of
/// one file share the handle of a part. For one thread.
class SpillFile::Reader {
   public:
    /// A reader with the first part open. The errors of SpillFile::read().
    static dstd::Result<Reader> open(dstd::SharedPtr<const SpillFile> file);

    std::uint64_t end() const noexcept { return end_; }
    /// SpillFile::read() of bytes below end().
    dstd::Result<void> read(std::uint64_t offset, void* out, std::size_t n);

   private:
    explicit Reader(dstd::SharedPtr<const SpillFile> file)
        : file_(std::move(file)), end_(file_->size()) {}

    dstd::SharedPtr<const SpillFile> file_;
    std::uint64_t end_;
    Pin pin_;
};

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_SPILL_FILE_H
