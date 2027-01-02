// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_PLAIN_BLOCKS_H
#define DFTRACER_UTILS_MEMORY_PLAIN_BLOCKS_H

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES

#include <cstddef>
#include <span>
#include <string>

namespace dftracer::utils::memory::detail {

/// Code that asks for memory in a way that no caller can hear a refusal.
struct PlainSite {
    static constexpr int MAX_DEPTH = 28;

    std::size_t largest;
    std::size_t total;
    /// It runs a step whose refusal ends the process (see note_ending). The
    /// bytes are 0 then, and those of the step are at their own sites.
    bool is_ending;
    int depth;
    void* frames[MAX_DEPTH];
};

/// The frames of @p site as image and offset, for atos or addr2line.
std::string describe(const PlainSite& site);

/// Records the plain requests of every thread from its construction to
/// stop(), those whose refusal ends the process, and each step that ends it.
/// One at a time.
class PlainBlocks {
   public:
    PlainBlocks() noexcept;
    ~PlainBlocks();
    PlainBlocks(const PlainBlocks&) = delete;
    PlainBlocks& operator=(const PlainBlocks&) = delete;

    void stop() noexcept;
    /// The rest is read after stop(), which no thread records past, and is
    /// valid until the next recording.
    std::size_t largest() const noexcept;
    std::size_t total() const noexcept;
    /// Every place that asked, up to a fixed count.
    std::span<const PlainSite> sites() const noexcept;
};

}  // namespace dftracer::utils::memory::detail

#endif

#endif  // DFTRACER_UTILS_MEMORY_PLAIN_BLOCKS_H
