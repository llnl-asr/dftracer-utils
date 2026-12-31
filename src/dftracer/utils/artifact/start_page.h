// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_START_PAGE_H
#define DFTRACER_UTILS_ARTIFACT_START_PAGE_H

#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/artifact/item_list.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

struct StartPage {
    std::uint16_t major = FORMAT_MAJOR;
    std::uint16_t minor = FORMAT_MINOR;
    /// Counts the changes of the file; the page with the higher one is valid.
    /// From 1 to @ref LAST_GENERATION.
    std::uint64_t generation = 0;
    /// The first byte that no item and no list uses.
    std::uint64_t end = 0;
    Extent list;
};

void encode_start_page(const StartPage& page,
                       dstd::Span<std::uint8_t, PAGE_BYTES> out);

/// The state of a file that its valid start page names.
struct FileState {
    StartPage page;
    /// Where that page lies, @ref PAGE_A or @ref PAGE_B. A change writes the
    /// other one.
    std::uint64_t page_offset = PAGE_A;
    ItemList list;
    /// Of `list`.
    Room room;
};

/// What the first bytes of a file say about it.
enum class FirstBytes : std::uint8_t {
    /// An artifact, also a damaged one.
    Artifact,
    /// Too few or zeros, as in a copy that somebody begins to write.
    NotYet,
    Other
};
dstd::Result<FirstBytes> first_bytes(const dstd::File& file);

enum class PageState : std::uint8_t {
    /// Only zeros, as the second page of a new file.
    Empty,
    Valid,
    /// Also one that a change is writing now.
    Damaged
};
/// Of the page at @p offset, @ref PAGE_A or @ref PAGE_B.
dstd::Result<PageState> page_state(const dstd::File& file,
                                   std::uint64_t offset);

dstd::Result<FileState> read_file_state(const dstd::File& file);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_START_PAGE_H
