// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_TEXT_WRITER_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_TEXT_WRITER_H

#include <dftracer/utils/common/export.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <algorithm>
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
    /// Large form when `total` needs it. @ref dstd::Condition::OutOfMemory when
    /// the memory is not available.
    [[nodiscard]] static dstd::Result<TextWriter> try_make(TypeId type,
                                                           std::size_t rows,
                                                           std::size_t total) {
        DFTRACER_UTILS_TRY(BufferView offsets,
                           try_make_buffer(offset_size(type, rows, total)));
        DFTRACER_UTILS_TRY(BufferView data, try_make_buffer(total));
        return TextWriter(type, rows, total, std::move(offsets),
                          std::move(data));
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
    TextWriter(TypeId type, std::size_t rows, std::size_t total,
               BufferView offsets, BufferView data)
        : wide_(is_wide(type, total)) {
        auto* col = new dftu_series();
        col_ = Series{col};
        const bool text = narrow_varwidth_type(type) == TypeId::String;
        col->type = !wide_ ? type
                    : text ? TypeId::LargeString
                           : TypeId::LargeBinary;
        col->encoding = Encoding::Flat;
        col->length = static_cast<std::int64_t>(rows);
        col->offsets = std::move(offsets);
        col->data = std::move(data);
        off_ = writable(col->offsets);
        at_ = writable(col->data);
        end_row();
    }

    static bool is_wide(TypeId type, std::size_t total) {
        return is_wide_offset_type(type) || needs_wide_offsets(total);
    }
    static std::size_t offset_size(TypeId type, std::size_t rows,
                                   std::size_t total) {
        return (rows + 1) * (is_wide(type, total) ? sizeof(std::int64_t)
                                                  : sizeof(std::int32_t));
    }

    Series col_;
    std::uint8_t* off_ = nullptr;
    std::uint8_t* at_ = nullptr;
    std::size_t end_ = 0;
    std::size_t row_ = 0;
    bool wide_;
};

/// A flat text column with 32-bit offsets, written row by row, whose rows and
/// bytes are not known in advance. It takes no more rows once one was refused:
/// @ref finish then gives an empty Series, with the error left by
/// @ref keep_refusal when the memory was not available.
class GrowingText {
   public:
    /// Room for `rows` rows and `bytes` bytes, both guesses.
    GrowingText(std::size_t rows, std::size_t bytes) {
        rows_hint_ = rows;
        is_whole_ = grow(offsets_, 0, (rows + 1) * sizeof(std::int32_t)) &&
                    grow(data_, 0, bytes) && grow(valid_, 0, rows / 8 + 1);
        if (set_places()) ends_[0] = 0;
    }

    /// Adds a row of the bytes of `text`. False once a row was refused.
    bool add(dstd::StringView text) { return append(text) && end_row(); }
    /// A null row, without the bytes added to it.
    bool add_null() {
        if (!is_whole_) return false;
        end_ = static_cast<std::size_t>(ends_[rows_]);
        ++null_count_;
        return end_row(false);
    }

    /// Adds `text` to the row that the next @ref end_row ends.
    bool append(dstd::StringView text) {
        std::uint8_t* const at = extend(text.size());
        if (at && !text.empty()) std::memcpy(at, text.data(), text.size());
        return at != nullptr;
    }
    void push_back(char c) {
        if (std::uint8_t* const at = extend(1))
            *at = static_cast<std::uint8_t>(c);
    }
    /// The same for `bytes` bytes that the caller writes at the pointer, or
    /// nullptr once a row was refused.
    std::uint8_t* extend(std::size_t bytes) {
        if (bytes > bytes_room_ - end_ && !grow_bytes(bytes)) return nullptr;
        std::uint8_t* const at = bytes_ + end_;
        end_ += bytes;
        return at;
    }
    /// Whether @p made, scratch for a row, is not a refusal. One is kept, and
    /// this takes no more rows.
    bool granted(const dstd::Result<void>& made) {
        if (!made) {
            keep_refusal(made.error());
            is_whole_ = false;
            set_places();
        }
        return is_whole_;
    }
    /// Whether no row was refused.
    bool is_whole() const { return is_whole_; }
    bool end_row(bool is_valid = true) {
        if (rows_ == rows_room_ && !grow_rows()) return false;
        std::uint8_t& bits = bits_[rows_ >> 3];
        const auto bit = static_cast<std::uint8_t>(1u << (rows_ & 7));
        if ((rows_ & 7) == 0) bits = 0;
        if (is_valid) bits |= bit;
        ends_[++rows_] = static_cast<std::int32_t>(end_);
        return true;
    }

    std::size_t size() const { return rows_; }

    Series finish() && {
        if (!is_whole_) return {};
        Series made = flat_over(TypeId::String, trimmed(std::move(data_), end_),
                                static_cast<std::int64_t>(rows_));
        made.handle()->offsets =
            trimmed(std::move(offsets_), (rows_ + 1) * sizeof(std::int32_t));
        if (null_count_ != 0) {
            made.handle()->validity =
                trimmed(std::move(valid_), (rows_ + 7) / 8);
            made.handle()->null_count = null_count_;
        }
        return made;
    }

   private:
    // Reads the places to write at from the buffers. Once a row was refused
    // there is no room, not even for no bytes. Gives is_whole_.
    bool set_places() {
        if (!is_whole_) {
            bytes_ = nullptr;
            end_ = bytes_room_ = 0;
            rows_room_ = rows_;
            return false;
        }
        bytes_ = writable(data_);
        ends_ = reinterpret_cast<std::int32_t*>(writable(offsets_));
        bits_ = writable(valid_);
        bytes_room_ = std::min(
            data_.size(),
            static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()));
        rows_room_ = std::min(offsets_.size() / sizeof(std::int32_t) - 1,
                              valid_.size() * 8);
        return true;
    }
    DFTRACER_UTILS_NOINLINE bool grow_bytes(std::size_t bytes) {
        const std::size_t end = end_ + bytes;
        is_whole_ = is_whole_ && !needs_wide_offsets(end) &&
                    grow(data_, end_, end, likely_bytes(end));
        return set_places();
    }
    DFTRACER_UTILS_NOINLINE bool grow_rows() {
        is_whole_ = is_whole_ &&
                    grow(offsets_, (rows_ + 1) * sizeof(std::int32_t),
                         (rows_ + 2) * sizeof(std::int32_t)) &&
                    grow(valid_, (rows_ + 7) / 8, rows_ / 8 + 1);
        return set_places();
    }

    // The bytes of all the rows when the next ones are like the ones so far,
    // which hold `end`, so a text a little over the guess does not take twice
    // the room and then a copy to a smaller block.
    std::size_t likely_bytes(std::size_t end) const {
        if (rows_ == 0 || rows_ >= rows_hint_) return 2 * data_.size();
        const double all = static_cast<double>(end) *
                           static_cast<double>(rows_hint_) /
                           static_cast<double>(rows_);
        const std::size_t least = data_.size() + data_.size() / 8;
        return std::clamp(static_cast<std::size_t>(all * 1.05), least,
                          std::max(least, 2 * data_.size()));
    }

    // `buffer`, whose first `used` bytes are written, with room for `need`, or
    // for the larger `wanted`.
    static bool grow(BufferView& buffer, std::size_t used, std::size_t need,
                     std::size_t wanted = 0) {
        if (buffer.block() && need <= buffer.size()) return true;
        if (wanted == 0) wanted = 2 * buffer.size();
        BufferView more = or_empty(try_make_buffer(std::max(need, wanted)));
        if (!more.block()) return false;
        if (used != 0) std::memcpy(writable(more), buffer.data(), used);
        buffer = std::move(more);
        return true;
    }
    // The first `used` bytes of `buffer`, moved to a smaller block when a
    // quarter of this one is not used and there is memory for it.
    static BufferView trimmed(BufferView buffer, std::size_t used) {
        if (buffer.size() - used > buffer.size() / 4) {
            const memory::detail::EndingScope optional{false};
            BufferView small = try_new_buffer(used);
            if (small.block()) {
                std::memcpy(writable(small), buffer.data(), used);
                return small;
            }
        }
        return std::move(buffer).slice(0, used);
    }

    BufferView offsets_;
    BufferView data_;
    BufferView valid_;
    std::size_t rows_hint_ = 0;
    std::size_t rows_ = 0;
    std::size_t end_ = 0;
    // The first bytes of the buffers, and the bytes and rows that fit.
    std::uint8_t* bytes_ = nullptr;
    std::int32_t* ends_ = nullptr;
    std::uint8_t* bits_ = nullptr;
    std::size_t bytes_room_ = 0;
    std::size_t rows_room_ = 0;
    std::int64_t null_count_ = 0;
    bool is_whole_;
};

/// A flat text column of `values`, of the type @ref TextWriter gives. A row
/// whose bit of `validity` is 0 is null and holds no bytes.
template <class Text>
dstd::Result<Series> try_text_column(TypeId type, dstd::Span<const Text> values,
                                     const std::uint8_t* validity = nullptr) {
    const std::size_t n = values.size();
    const auto valid = [&](std::size_t i) {
        return !validity || ((validity[i >> 3] >> (i & 7)) & 1u) != 0;
    };
    std::size_t total = 0;
    for (std::size_t i = 0; i < n; ++i)
        if (valid(i)) total += values[i].size();
    DFTRACER_UTILS_TRY(TextWriter out, TextWriter::try_make(type, n, total));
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
        DFTRACER_UTILS_TRY(col.handle()->validity,
                           try_copy_buffer(validity, (n + 7) / 8));
        col.handle()->null_count = nulls;
    }
    return col;
}

/// @ref try_text_column for a caller that has no way to give the error.
template <class Text>
Series text_column(TypeId type, dstd::Span<const Text> values,
                   const std::uint8_t* validity = nullptr) {
    return or_end([&] { return try_text_column(type, values, validity); });
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_TEXT_WRITER_H
