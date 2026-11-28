// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_STRING_VIEW_PUT_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_STRING_VIEW_PUT_H

#include <dftracer/utils/dstd/string.h>

#include <cstdint>
#include <cstring>
#include <utility>

constexpr std::int32_t STRING_VIEW_INLINE_MAX = 12;

// Writes the 16 byte view of `s`: a value up to the inline limit sits in the
// view, a longer one keeps its first four bytes and the buffer `index` and
// `offset` where the whole value is.
inline void put_string_view(std::uint8_t* v,
                            dftracer::utils::dstd::StringView s,
                            std::int32_t index, std::int32_t offset) {
    const auto size = static_cast<std::int32_t>(s.size());
    std::memset(v, 0, 16);
    std::memcpy(v, &size, 4);
    if (size <= STRING_VIEW_INLINE_MAX) {
        std::memcpy(v + 4, s.data(), s.size());
    } else {
        std::memcpy(v + 4, s.data(), 4);
        std::memcpy(v + 8, &index, 4);
        std::memcpy(v + 12, &offset, 4);
    }
}

// The storage of a VIEW column over two blobs: row 0 is the inline "short",
// row 1 sits in `blob_a` and row 2 in `blob_b`, and row 3 is left empty.
struct ViewBlobs {
    dftracer::utils::dstd::String blob_a;
    dftracer::utils::dstd::String blob_b;
    std::uint8_t views[4 * 16] = {};
    const void* bufs[2];
    std::int64_t sizes[2];

    ViewBlobs(dftracer::utils::dstd::String a, dftracer::utils::dstd::String b)
        : blob_a(std::move(a)),
          blob_b(std::move(b)),
          bufs{blob_a.data(), blob_b.data()},
          sizes{static_cast<std::int64_t>(blob_a.size()),
                static_cast<std::int64_t>(blob_b.size())} {
        put_string_view(views, "short", 0, 0);
        put_string_view(views + 16, blob_a, 0, 0);
        put_string_view(views + 32, blob_b, 1, 0);
    }
};

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_STRING_VIEW_PUT_H
