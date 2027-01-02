// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_BYTE_WRITER_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_BYTE_WRITER_H

#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>

#include <cstddef>
#include <cstring>
#include <utility>

namespace dftracer::utils::dataframe {

/// Bytes written one after the other into a block that grows. Once there is no
/// room it takes no more of them, and @ref state gives the error.
class ByteWriter {
   public:
    /// No bytes, and room for `size` of them.
    [[nodiscard]] dstd::Result<void> restart(std::size_t size) {
        // An old block that is too small goes first, as nothing reads it.
        if (size > bytes_.capacity()) bytes_.release();
        bytes_.clear();
        refused_ = 0;
        return bytes_.try_reserve(size);
    }

    /// The place of the next `size` bytes, which the caller writes, or nullptr
    /// when there is no room.
    char* extend(std::size_t size) {
        const std::size_t at = bytes_.size();
        if (refused_ != 0) return nullptr;
        if (!bytes_.try_resize(at + size)) {
            refused_ = at + size;
            return nullptr;
        }
        return bytes_.data() + at;
    }
    void append(const void* data, std::size_t size) {
        if (size == 0) return;
        if (char* const at = extend(size)) std::memcpy(at, data, size);
    }

    /// @ref dstd::Condition::OutOfMemory when some bytes found no room.
    [[nodiscard]] dstd::Result<void> state() const {
        if (refused_ != 0) return dstd::no_memory(refused_);
        return {};
    }
    const char* data() const { return bytes_.data(); }
    std::size_t size() const { return bytes_.size(); }
    std::size_t capacity() const { return bytes_.capacity(); }
    dstd::RawBuffer<char> take() && { return std::move(bytes_); }

   private:
    dstd::RawBuffer<char> bytes_;
    // The size that found no room, or 0.
    std::size_t refused_ = 0;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_BYTE_WRITER_H
