// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_SPILL_FILE_H
#define DFTRACER_UTILS_COMMON_SPILL_FILE_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftracer::utils::common {

/// One temp file in spill_dir(), unlinked at creation so a crash leaves
/// nothing behind. append() and read() may be called from many threads; the
/// bytes are in native endianness and never leave the machine. Its size is
/// charged to the "spill" external slot until it and every holder of charge()
/// are gone.
class SpillFile {
   public:
    /// The @ref spill_error of a file that cannot be created.
    static dstd::Result<dstd::UniquePtr<SpillFile>> create();

    SpillFile(const SpillFile&) = delete;
    SpillFile& operator=(const SpillFile&) = delete;

    /// The bytes from `from` to `end` of the file, which reserve() took. Those
    /// of the caller start at `at`, after the padding.
    struct Room {
        std::uint64_t from = 0;
        std::uint64_t at = 0;
        std::uint64_t end = 0;
    };

    /// Writes `n` bytes at a fresh offset and returns it. The @ref spill_error
    /// of a failed write, NoSpace on a full disk or past the @ref SpillLimit.
    /// A failed write gives its room back with @ref give_back.
    dstd::Result<std::uint64_t> append(const void* data, std::size_t n);

    /// Takes `bytes` at an offset that is a multiple of `align` without
    /// writing, for a caller that writes it with write_at() and maps it.
    /// NoSpace past the @ref SpillLimit.
    dstd::Result<Room> reserve(std::size_t bytes, std::size_t align = 1);

    /// Takes back `room`, which the caller could not fill, and its charge. When
    /// other room was taken behind it, it stays in the file and charged. Its
    /// offsets are not the caller's any more.
    void give_back(const Room& room) noexcept;

    /// Writes `n` bytes at `offset`, one taken by reserve(). Fails as append().
    dstd::Result<void> write_at(std::uint64_t offset, const void* data,
                                std::size_t n);

    /// The open file, for a caller that resizes or maps it.
    const dstd::File& file() const noexcept { return file_; }

    /// The charge of the file, for a mapping that keeps its blocks on the disk
    /// after the file is closed.
    dstd::SharedPtr<const SpillCharge> charge() const noexcept {
        return charge_;
    }

    /// The directory the file was made in.
    dstd::PathView dir() const noexcept { return dir_.view(); }

    /// Reads exactly `n` bytes at `offset`. IO error on a short read.
    dstd::Result<void> read(std::uint64_t offset, void* out,
                            std::size_t n) const;

    std::uint64_t size() const noexcept {
        return end_.load(std::memory_order_relaxed);
    }

   private:
    struct Key {};

   public:
    SpillFile(Key, dstd::Path dir)
        : dir_(std::move(dir)), charge_(dstd::make_shared<SpillCharge>(dir_)) {}

   private:
    bool take_from_end(const Room& room) noexcept;

    dstd::Path dir_;
    dstd::SharedPtr<SpillCharge> charge_;
    dstd::File file_;
    std::atomic<std::uint64_t> end_{0};
};

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_SPILL_FILE_H
