// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_SMALL_BLOCKS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_SMALL_BLOCKS_H

#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/try_reserve.h>

#include <algorithm>
#include <cstddef>

namespace dftracer::utils::dataframe {

/// Asks the heap for many small blocks that a container then takes by itself.
/// They share one request, as one for each costs as much as the block. A
/// request of another thread between the two can still take the room.
class SmallBlocks {
   public:
    /// What the heap can add to a block.
    static constexpr std::size_t BLOCK = 16;

    /// Whether there is room for a block of @p bytes, which stays free.
    bool has_room(std::size_t bytes) { return bytes <= left_ || ask(bytes); }
    /// Whether there is room for a block of @p bytes, which the caller makes.
    bool take(std::size_t bytes) {
        if (!has_room(bytes)) return false;
        left_ -= bytes;
        return true;
    }
    /// The same for the block of a text of @p size characters, if it has one.
    bool take_text(std::size_t size) {
        return size <= inline_size_ || take(size + BLOCK);
    }
    std::size_t left() const { return left_; }
    /// The bytes of the last request.
    std::size_t asked() const { return asked_; }
    /// The error of the last request, when it was refused.
    dstd::Error refusal() const { return dstd::no_memory(asked_); }

   private:
    // The requests double, as most work on few blocks needs no more than one.
    static constexpr std::size_t LEAST = 4096;
    static constexpr std::size_t MOST = std::size_t{64} << 10;

    DFTRACER_UTILS_NOINLINE bool ask(std::size_t bytes) {
        asked_ = std::max(bytes, std::clamp(2 * asked_, LEAST, MOST));
        left_ = dstd::detail::probe_allocation(asked_, BLOCK) ? asked_ : 0;
        return left_ != 0;
    }

    std::size_t left_ = 0;
    std::size_t asked_ = 0;
    std::size_t inline_size_ = dstd::String{}.capacity();
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_SMALL_BLOCKS_H
