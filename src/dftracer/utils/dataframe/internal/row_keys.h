// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_ROW_KEYS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_ROW_KEYS_H

#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace dftracer::utils::dataframe {

/// The rows whose keys share one text, so a key takes no block of its own.
inline constexpr std::int64_t KEY_PART = std::int64_t{1} << 12;

/// The key of each row, a view into the text of its part.
struct RowKeyTexts {
    dstd::Vector<dstd::RawBuffer<char>> texts;
    Scratch<dstd::StringView> keys;
};

/// The end of the text of a part, which the key of a row goes straight into.
class PartKey {
   public:
    PartKey(dstd::RawBuffer<char>& text, TaskRefusals& refusals)
        : text_(text), refusals_(refusals) {}

    void push_back(char c) { append(dstd::StringView(&c, 1)); }
    void append(dstd::StringView bytes) {
        const std::size_t n = bytes.size();
        const std::size_t at = text_.size();
        if (n <= text_.capacity() - at) {
            text_.resize(at + n);
        } else if (!refusals_.granted(text_.try_resize(at + n))) {
            is_whole_ = false;
            return;
        }
        if (n != 0) std::memcpy(text_.data() + at, bytes.data(), n);
    }
    /// False once the memory was refused, with the error kept.
    bool is_whole() const { return is_whole_; }

    /// Ends the key of the last row.
    void begin_row() { row_ = text_.size(); }
    /// The key of the row so far, valid until the next byte.
    dstd::StringView row() const {
        return {text_.data() + row_, text_.size() - row_};
    }

   private:
    dstd::RawBuffer<char>& text_;
    TaskRefusals& refusals_;
    std::size_t row_ = 0;
    bool is_whole_ = true;
};

/// The keys of `n` rows, a part of the rows at a time and the parts in
/// parallel. `add(row, key, refusal)` writes the key of a row to a PartKey. A
/// column type that it leaves in the KeyRefusal is an error.
template <class Add>
dstd::Result<RowKeyTexts> row_keys(std::int64_t n, Add&& add) {
    const std::int64_t parts = (n + KEY_PART - 1) / KEY_PART;
    RowKeyTexts out;
    out.texts.resize(static_cast<std::size_t>(parts));
    DFTRACER_UTILS_TRY(out.keys, Scratch<dstd::StringView>::try_make(
                                     static_cast<std::size_t>(n)));
    ConcurrentKeyRefusal refused;
    TaskRefusals no_memory;
    parallel_for(parts, 1, [&](std::int64_t b, std::int64_t e) {
        KeyRefusal bad;
        for (std::int64_t p = b; p < e && !bad.refused(); ++p) {
            dstd::RawBuffer<char>& text =
                out.texts[static_cast<std::size_t>(p)];
            PartKey key(text, no_memory);
            const std::int64_t from = p * KEY_PART;
            const std::int64_t end = std::min(from + KEY_PART, n);
            for (std::int64_t i = from; i < end && !bad.refused(); ++i) {
                key.begin_row();
                add(i, key, bad);
                if (!key.is_whole()) return;
                out.keys[static_cast<std::size_t>(i)] = key.row();
            }
            if (bad.refused()) break;
            // The text can have moved while it grew. Now it is complete.
            const char* at = text.data();
            for (std::int64_t i = from; i < end; ++i) {
                dstd::StringView& view = out.keys[static_cast<std::size_t>(i)];
                view = dstd::StringView(at, view.size());
                at += view.size();
            }
        }
        refused.merge(bad);
    });
    if (refused.get().refused()) return refused.get().error();
    DFTRACER_UTILS_TRY_VOID(no_memory.result());
    return out;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_ROW_KEYS_H
