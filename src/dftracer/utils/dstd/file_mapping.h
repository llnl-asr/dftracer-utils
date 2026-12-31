// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_FILE_MAPPING_H
#define DFTRACER_UTILS_DSTD_FILE_MAPPING_H

#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/span.h>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftracer::utils::dstd {

/// The bytes of a file as memory, to read only. The destructor ends the
/// mapping, not the file.
class FileMapping {
   public:
    FileMapping() = default;
    FileMapping(FileMapping&& other) noexcept
        : bytes_(std::exchange(other.bytes_, {})) {}
    FileMapping& operator=(FileMapping&& other) noexcept {
        FileMapping moved(std::move(other));
        std::swap(bytes_, moved.bytes_);
        return *this;
    }
    ~FileMapping();

    /// Maps the first @p size bytes of @p file, at least one, for a reader that
    /// goes from the start to the end. @p file can close while the mapping
    /// lives. A read past the end of a file that became shorter ends the
    /// process.
    static Expected<FileMapping, Error> open(const File& file,
                                             std::size_t size);

    /// Maps @p size bytes of @p file from @p offset on, a multiple of
    /// @ref alignment. Bytes that this machine writes there later
    /// show in it, but on Windows not those of a write past the system's cache.
    static Expected<FileMapping, Error> open_part(const File& file,
                                                  std::uint64_t offset,
                                                  std::size_t size);
    /// Where in a file a part can start.
    static std::size_t alignment() noexcept;

    Span<const std::uint8_t> bytes() const noexcept { return bytes_; }

   private:
    explicit FileMapping(Span<const std::uint8_t> bytes) noexcept
        : bytes_(bytes) {}

    Span<const std::uint8_t> bytes_;
};

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_FILE_MAPPING_H
