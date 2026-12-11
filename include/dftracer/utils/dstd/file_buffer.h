// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_FILE_BUFFER_H
#define DFTRACER_UTILS_DSTD_FILE_BUFFER_H
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/optional.h>

namespace dftracer::utils::dstd {
/// Check @ref flush before closing the file and check @ref File::close.
/// After a write or flush fails, the file holds an unknown part of the data,
/// so every later write and flush returns that same error.
class FileWriter {
   public:
    FileWriter(const File& file, Span<std::uint8_t> buffer,
               std::uint64_t offset = 0);
    FileWriter(const FileWriter&) = delete;
    FileWriter& operator=(const FileWriter&) = delete;
    Expected<void, Error> write(ByteView data);
    Expected<void, Error> flush();
    std::uint64_t offset() const noexcept { return base_ + used_; }

   private:
    const File& file_;
    Span<std::uint8_t> buffer_;
    std::uint64_t base_;
    std::size_t used_ = 0;
    Optional<Error> failed_;
};

class FileReader {
   public:
    FileReader(const File& file, Span<std::uint8_t> buffer,
               std::uint64_t offset = 0);
    FileReader(const FileReader&) = delete;
    FileReader& operator=(const FileReader&) = delete;
    /// The returned bytes stay valid until the next operation.
    Expected<ByteView, Error> view(std::size_t n);
    /// A failure leaves the position and the buffer as they were.
    Expected<void, Error> read_into(Span<std::uint8_t> out);
    void seek(std::uint64_t offset);
    std::uint64_t offset() const noexcept { return offset_; }
    /// Returns zero if the file size is unavailable.
    std::uint64_t size();

   private:
    const File& file_;
    Span<std::uint8_t> buffer_;
    std::uint64_t offset_;
    std::size_t first_ = 0;
    std::size_t end_ = 0;
    Optional<std::uint64_t> size_;
};
}  // namespace dftracer::utils::dstd
#endif
