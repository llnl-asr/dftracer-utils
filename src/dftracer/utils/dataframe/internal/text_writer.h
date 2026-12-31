// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_TEXT_WRITER_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_TEXT_WRITER_H

#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <utility>

namespace dftracer::utils::dataframe {

/// Whether `bytes` of text are more than 32-bit offsets address.
constexpr bool needs_wide_offsets(std::size_t bytes) noexcept {
    return bytes >
           static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max());
}

/// A flat text column written row by row into its own buffers. `rows` is exact,
/// and all rows have `total` bytes or fewer.
class TextWriter {
   public:
    /// `type` is String, Binary or a Large form of them. The column has the
    /// Large form when `total` needs it.
    TextWriter(TypeId type, std::size_t rows, std::size_t total)
        : wide_(is_wide_offset_type(type) || needs_wide_offsets(total)) {
        auto* col = new dftu_series();
        col_ = Series{col};
        const bool text = narrow_varwidth_type(type) == TypeId::String;
        col->type = !wide_ ? type
                    : text ? TypeId::LargeString
                           : TypeId::LargeBinary;
        col->encoding = Encoding::Flat;
        col->length = static_cast<std::int64_t>(rows);
        col->offsets = new_buffer(
            (rows + 1) * (wide_ ? sizeof(std::int64_t) : sizeof(std::int32_t)));
        col->data = new_buffer(total);
        off_ = writable(col->offsets);
        at_ = writable(col->data);
        end_row();
    }

    /// Adds `text` to the current row.
    void append(dstd::StringView text) {
        if (!text.empty()) std::memcpy(at_ + end_, text.data(), text.size());
        end_ += text.size();
    }
    /// Where the next bytes go, for a caller that writes them itself and then
    /// adds their count with @ref wrote.
    char* next() { return reinterpret_cast<char*>(at_ + end_); }
    void wrote(std::size_t bytes) { end_ += bytes; }
    void end_row() {
        if (wide_)
            reinterpret_cast<std::int64_t*>(off_)[row_++] =
                static_cast<std::int64_t>(end_);
        else
            reinterpret_cast<std::int32_t*>(off_)[row_++] =
                static_cast<std::int32_t>(end_);
    }
    Series finish() && { return std::move(col_); }

   private:
    Series col_;
    std::uint8_t* off_ = nullptr;
    std::uint8_t* at_ = nullptr;
    std::size_t end_ = 0;
    std::size_t row_ = 0;
    bool wide_;
};

/// A flat text column of `values`, of the type @ref TextWriter gives. A row
/// whose bit of `validity` is 0 is null and holds no bytes.
template <class Text>
Series text_column(TypeId type, dstd::Span<const Text> values,
                   const std::uint8_t* validity = nullptr) {
    const std::size_t n = values.size();
    const auto valid = [&](std::size_t i) {
        return !validity || ((validity[i >> 3] >> (i & 7)) & 1u) != 0;
    };
    std::size_t total = 0;
    for (std::size_t i = 0; i < n; ++i)
        if (valid(i)) total += values[i].size();
    TextWriter out(type, n, total);
    std::int64_t nulls = 0;
    for (std::size_t i = 0; i < n; ++i) {
        if (valid(i))
            out.append(values[i]);
        else
            ++nulls;
        out.end_row();
    }
    Series col = std::move(out).finish();
    if (validity) {
        col.handle()->validity =
            copy_bitmap(validity, static_cast<std::int64_t>(n));
        col.handle()->null_count = nulls;
    }
    return col;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_TEXT_WRITER_H
