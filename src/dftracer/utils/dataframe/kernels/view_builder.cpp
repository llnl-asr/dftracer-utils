// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstring>
#include <limits>

namespace dftracer::utils::dataframe {

namespace {

constexpr std::size_t VIEW_BYTES = 16;
constexpr std::int32_t INLINE_MAX = 12;
constexpr std::size_t PREFIX_BYTES = 4;
constexpr std::int64_t INT32_LIMIT = std::numeric_limits<std::int32_t>::max();

std::size_t bitmap_bytes(std::int64_t rows) {
    return static_cast<std::size_t>(rows + 7) / 8;
}

/// A block over the memory of `bytes`, which it takes over.
BufferView block_over(dstd::RawBuffer<std::uint8_t> bytes) {
    auto held =
        dstd::make_shared<dstd::RawBuffer<std::uint8_t>>(std::move(bytes));
    return borrow_buffer(held->data(), held->size(), held);
}

bool own_null(const dftu_series& c, std::int64_t i) {
    return c.validity.block() && !((c.validity.data()[i >> 3] >> (i & 7)) & 1);
}

}  // namespace

void ViewBuilder::reserve(std::int64_t rows) {
    views_.reserve(views_.size() + static_cast<std::size_t>(rows) * VIEW_BYTES);
    valid_.reserve(bitmap_bytes(length() + rows));
}

dstd::Result<void> ViewBuilder::try_reserve(std::int64_t rows) {
    DFTRACER_UTILS_TRY_VOID(views_.try_reserve(
        views_.size() + static_cast<std::size_t>(rows) * VIEW_BYTES));
    return valid_.try_reserve(bitmap_bytes(length() + rows));
}

std::uint8_t* ViewBuilder::new_view() {
    const std::size_t at = views_.size();
    views_.resize(at + VIEW_BYTES);
    std::memset(views_.data() + at, 0, VIEW_BYTES);
    return views_.data() + at;
}

std::int32_t ViewBuilder::add_buffer(BufferView buffer) {
    const std::uint8_t* key = buffer.data();
    auto [it, fresh] =
        index_of_.try_emplace(key, static_cast<std::int32_t>(buffers_.size()));
    if (fresh) {
        if (buffers_.size() >= static_cast<std::size_t>(INT32_LIMIT))
            dstd::fatal("view column: too many buffers");
        buffers_.push_back(std::move(buffer));
    } else if (auto& held = buffers_[static_cast<std::size_t>(it->second)];
               held.size() < buffer.size()) {
        // Slices of one text buffer share its start but not its size.
        held = std::move(buffer);
    }
    return it->second;
}

std::int32_t ViewBuilder::cached_buffer(const BufferView& buffer) {
    if (buffer.data() != last_data_ || buffer.size() > last_size_) {
        last_index_ = add_buffer(buffer);
        last_data_ = buffer.data();
        last_size_ = buffer.size();
    }
    return last_index_;
}

void ViewBuilder::append_inline(dstd::StringView bytes) {
    if (bytes.size() > static_cast<std::size_t>(INLINE_MAX))
        dstd::fatal("view column: inline value over 12 bytes");
    std::uint8_t* v = new_view();
    const auto size = static_cast<std::int32_t>(bytes.size());
    std::memcpy(v, &size, sizeof(size));
    if (!bytes.empty())
        std::memcpy(v + PREFIX_BYTES, bytes.data(), bytes.size());
}

void ViewBuilder::append(dstd::StringView bytes, std::int32_t buffer_index) {
    if (bytes.size() <= static_cast<std::size_t>(INLINE_MAX))
        return append_inline(bytes);
    if (bytes.size() > static_cast<std::size_t>(INT32_LIMIT))
        dstd::fatal("view column: value over INT32_MAX bytes");
    const std::int64_t offset =
        reinterpret_cast<const std::uint8_t*>(bytes.data()) -
        buffers_[static_cast<std::size_t>(buffer_index)].data();
    if (offset < 0 || offset > INT32_LIMIT)
        dstd::fatal("view column: offset outside int32");
    std::uint8_t* v = new_view();
    const auto size = static_cast<std::int32_t>(bytes.size());
    const auto off = static_cast<std::int32_t>(offset);
    std::memcpy(v, &size, sizeof(size));
    std::memcpy(v + PREFIX_BYTES, bytes.data(), PREFIX_BYTES);
    std::memcpy(v + 8, &buffer_index, sizeof(buffer_index));
    std::memcpy(v + 12, &off, sizeof(off));
}

void ViewBuilder::mark_null(std::int64_t row) {
    const std::size_t had = valid_.size();
    const std::size_t bytes = bitmap_bytes(row + 1);
    if (had < bytes) {
        valid_.resize(bytes);
        std::memset(valid_.data() + had, 0xFF, bytes - had);
    }
    valid_[static_cast<std::size_t>(row >> 3)] &=
        static_cast<std::uint8_t>(~(1u << (row & 7)));
    ++null_count_;
}

void ViewBuilder::append_null() {
    mark_null(length());
    new_view();
}

bool ViewBuilder::append_flat(const dftu_series& c, std::int64_t row) {
    const auto idx = static_cast<std::size_t>(row);
    std::int64_t begin, end;
    if (c.wide_offsets()) {
        const auto* off =
            reinterpret_cast<const std::int64_t*>(c.offsets.data());
        begin = off[idx];
        end = off[idx + 1];
    } else {
        const auto* off =
            reinterpret_cast<const std::int32_t*>(c.offsets.data());
        begin = off[idx];
        end = off[idx + 1];
    }
    const std::int64_t len = end - begin;
    if (len > INLINE_MAX) {
        if (len > INT32_LIMIT)
            dstd::fatal("view column: value over INT32_MAX bytes");
        const char* bytes =
            reinterpret_cast<const char*>(c.data.data()) + begin;
        if (begin > INT32_LIMIT) {
            auto copy = try_copy_buffer(bytes, static_cast<std::size_t>(len));
            if (!copy) {
                refused_bytes_ = static_cast<std::size_t>(len);
                return false;
            }
            const dstd::StringView sv(
                reinterpret_cast<const char*>(copy->data()),
                static_cast<std::size_t>(len));
            append(sv, add_buffer(std::move(*copy)));
            return true;
        }
        append(dstd::StringView(bytes, static_cast<std::size_t>(len)),
               cached_buffer(c.data));
        return true;
    }
    append_inline(dstd::StringView(
        len ? reinterpret_cast<const char*>(c.data.data()) + begin : "",
        static_cast<std::size_t>(len)));
    return true;
}

void ViewBuilder::append_view_row(const dftu_series& c, std::int64_t row) {
    const std::uint8_t* src =
        c.data.data() + static_cast<std::size_t>(row) * VIEW_BYTES;
    std::uint8_t* v = new_view();
    std::memcpy(v, src, VIEW_BYTES);
    const auto decoded = decode_view<false>(src);
    if (decoded.size <= INLINE_MAX) return;
    const std::int32_t mapped = cached_buffer(
        (*c.blobs)[static_cast<std::size_t>(decoded.buffer_index)]);
    std::memcpy(v + 8, &mapped, sizeof(mapped));
}

bool ViewBuilder::append_row(const dftu_series& col, std::int64_t row) {
    const dftu_series* c = &col;
    std::int64_t i = row;
    for (;;) {
        if (own_null(*c, i)) {
            append_null();
            return true;
        }
        switch (c->encoding) {
            case Encoding::Flat:
                return append_flat(*c, i);
            case Encoding::Constant:
                return append_flat(*c, 0);
            case Encoding::View:
                append_view_row(*c, i);
                return true;
            case Encoding::Dictionary:
                i = reinterpret_cast<const std::int32_t*>(
                    c->data.data())[static_cast<std::size_t>(i)];
                c = c->child().get();
                break;
            case Encoding::Selection:
                i = reinterpret_cast<const std::int64_t*>(
                    c->data.data())[static_cast<std::size_t>(i)];
                if (i < 0) {
                    append_null();
                    return true;
                }
                c = c->child().get();
                break;
            case Encoding::Chunked: {
                std::int64_t local = 0;
                c = &c->chunk_at(i, local);
                i = local;
                break;
            }
            default:
                dstd::fatal("view column: unsupported encoding");
        }
    }
}

dstd::Result<void> ViewBuilder::try_append_column(const dftu_series& col) {
    DFTRACER_UTILS_TRY_VOID(try_reserve(col.length));
    if (col.encoding == Encoding::Dictionary && col.child() &&
        col.child()->null_count == 0 && col.child()->length <= col.length) {
        const std::int64_t base = length();
        const std::size_t entries_at = views_.size();
        DFTRACER_UTILS_TRY_VOID(try_append_column(*col.child()));
        const std::size_t entries = views_.size() - entries_at;
        DFTRACER_UTILS_TRY(auto entry_views,
                           Scratch<std::uint8_t>::try_make(entries));
        if (entries != 0)
            std::memcpy(entry_views.data(), views_.data() + entries_at,
                        entries);
        views_.resize(entries_at +
                      static_cast<std::size_t>(col.length) * VIEW_BYTES);
        std::uint8_t* dst = views_.data() + entries_at;
        const auto* codes =
            reinterpret_cast<const std::int32_t*>(col.data.data());
        const std::size_t k = entries / VIEW_BYTES;
        for (std::int64_t i = 0; i < col.length; ++i) {
            const auto code = static_cast<std::uint32_t>(codes[i]);
            if (code < k)
                std::memcpy(dst + static_cast<std::size_t>(i) * VIEW_BYTES,
                            entry_views.data() + code * VIEW_BYTES, VIEW_BYTES);
            else
                std::memset(dst + static_cast<std::size_t>(i) * VIEW_BYTES, 0,
                            VIEW_BYTES);
            if (code >= k || own_null(col, i)) mark_null(base + i);
        }
        return {};
    }
    if (col.encoding != Encoding::View) {
        for (std::int64_t i = 0; i < col.length; ++i)
            if (!append_row(col, i)) return refusal();
        return {};
    }
    const std::int64_t n = col.length;
    if (n == 0) return {};
    dstd::Vector<std::int32_t> remap;
    if (col.blobs) {
        remap.reserve(col.blobs->size());
        for (const auto& b : *col.blobs) remap.push_back(add_buffer(b));
    }
    const std::int64_t base = length();
    const std::size_t at = views_.size();
    views_.resize(at + static_cast<std::size_t>(n) * VIEW_BYTES);
    std::uint8_t* dst = views_.data() + at;
    const std::uint8_t* src = col.data.data();
    std::memcpy(dst, src, static_cast<std::size_t>(n) * VIEW_BYTES);
    const bool nulls = col.validity.block() && col.null_count > 0;
    for (std::int64_t i = 0; i < n; ++i) {
        std::uint8_t* v = dst + static_cast<std::size_t>(i) * VIEW_BYTES;
        // A null row's view may hold any bytes: it becomes an empty view.
        if (nulls && own_null(col, i)) {
            std::memset(v, 0, VIEW_BYTES);
            continue;
        }
        const auto decoded = decode_view<false>(v);
        if (decoded.size <= INLINE_MAX) continue;
        const std::int32_t mapped =
            remap[static_cast<std::size_t>(decoded.buffer_index)];
        std::memcpy(v + 8, &mapped, sizeof(mapped));
    }
    if (nulls)
        for (std::int64_t i = 0; i < n; ++i)
            if (own_null(col, i)) mark_null(base + i);
    return {};
}

Series ViewBuilder::finish(TypeId type, bool json) {
    const std::int64_t n = length();
    auto* out = new dftu_series();
    out->type = type;
    out->set_json(json);
    out->encoding = Encoding::View;
    out->length = n;
    out->data = block_over(std::move(views_));
    out->blobs =
        dstd::make_shared<const dstd::Vector<BufferView>>(std::move(buffers_));
    if (null_count_ != 0) {
        const std::size_t had = valid_.size();
        valid_.resize(bitmap_bytes(n));
        std::memset(valid_.data() + had, 0xFF, valid_.size() - had);
        out->validity = block_over(std::move(valid_));
        out->null_count = null_count_;
    }
    valid_.clear();
    null_count_ = 0;
    views_.clear();
    buffers_.clear();
    index_of_.clear();
    last_data_ = nullptr;
    last_size_ = 0;
    return Series{out};
}

}  // namespace dftracer::utils::dataframe
