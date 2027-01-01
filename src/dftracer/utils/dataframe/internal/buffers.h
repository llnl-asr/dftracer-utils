// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_BUFFERS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_BUFFERS_H

#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/block.h>

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>

namespace dftracer::utils::dataframe {

using memory::BufferView;

/// A new owned block of `bytes` on the memory heap, viewed whole. The bytes
/// are not initialized.
inline BufferView new_buffer(std::size_t bytes,
                             std::size_t align = memory::BLOCK_ALIGN) {
    return BufferView(memory::Block::allocate(bytes, align));
}

/// @ref new_buffer, or an empty view when the memory is not available.
inline BufferView try_new_buffer(std::size_t bytes) {
    memory::BlockRef block = memory::Block::try_allocate(bytes);
    return block ? BufferView(std::move(block)) : BufferView();
}

/// @ref new_buffer, or @ref dstd::Condition::OutOfMemory when the memory is not
/// available.
[[nodiscard]] inline dstd::Result<BufferView> try_make_buffer(
    std::size_t bytes) {
    BufferView view = try_new_buffer(bytes);
    if (!view.block()) return dstd::no_memory(bytes);
    return view;
}

/// Whether `view` is empty or in a block this library allocated. A borrowed
/// block keeps its whole source alive, such as every column of an imported
/// Arrow batch, which its own size does not show.
inline bool is_owned(const BufferView& view) noexcept {
    return !view.block() || view.block().kind() == memory::Block::Kind::Owned;
}

/// Whether the lender of the bytes of `view` may still write them.
inline bool is_lent(const BufferView& view) noexcept {
    return view.block() && view.block().kind() == memory::Block::Kind::Lent;
}

/// The bytes of `view` for writing while the column that holds it is being
/// built. The view must be the only reference to an owned block, so no
/// reader sees the bytes change. Debug builds assert.
inline std::uint8_t* writable(BufferView& view) noexcept {
    assert(view.block() && view.block().kind() == memory::Block::Kind::Owned &&
           view.block().unique());
    return const_cast<std::uint8_t*>(view.data());
}

/// A new owned block holding a copy of the `bytes` bytes at `data`.
inline BufferView copy_buffer(const void* data, std::size_t bytes) {
    BufferView out = new_buffer(bytes);
    if (bytes != 0) std::memcpy(writable(out), data, bytes);
    return out;
}

/// A new owned block holding a copy of the `bytes` bytes at `data`, or @ref
/// dstd::Condition::OutOfMemory when the memory is not available.
[[nodiscard]] inline dstd::Result<BufferView> try_copy_buffer(
    const void* data, std::size_t bytes) {
    DFTRACER_UTILS_TRY(BufferView out, try_make_buffer(bytes));
    if (bytes != 0) std::memcpy(writable(out), data, bytes);
    return out;
}

/// A new owned bitmap block holding a copy of the validity bits of `n` rows.
inline BufferView copy_bitmap(const std::uint8_t* bits, std::int64_t n) {
    return copy_buffer(bits, static_cast<std::size_t>((n + 7) / 8));
}

/// The Arrow bitmap of `flags`, a sized and indexed sequence: bit i, least
/// significant first, is set when `flags[i]` is true.
template <class Flags>
dstd::Vector<std::uint8_t> bitmap_of(const Flags& flags) {
    dstd::Vector<std::uint8_t> bits((flags.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < flags.size(); ++i)
        if (flags[i]) bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    return bits;
}

/// The validity bits of rows that `present` flags, empty when it flags each
/// one.
template <class Flags>
dstd::Vector<std::uint8_t> validity_of(const Flags& present) {
    if (std::all_of(present.begin(), present.end(),
                    [](auto flag) { return static_cast<bool>(flag); }))
        return {};
    return bitmap_of(present);
}

/// `bytes` foreign bytes at `data`, kept alive by a copy of `owner` that is
/// dropped when the last view of the block goes, on that thread.
inline BufferView borrow_buffer(
    const void* data, std::size_t bytes, dstd::SharedPtr<const void> owner,
    memory::Block::Kind kind = memory::Block::Kind::Borrowed) {
    auto held =
        dstd::make_unique<dstd::SharedPtr<const void>>(std::move(owner));
    BufferView view(memory::Block::borrow(
        const_cast<void*>(data), bytes,
        [](void* context) {
            dstd::UniquePtr<dstd::SharedPtr<const void>>(
                static_cast<dstd::SharedPtr<const void>*>(context))
                .reset();
        },
        held.get(), kind));
    held.release();
    return view;
}

/// A scratch array of trivially copyable T in one owned block with no value
/// initialization, the same allocation path as a column. Move only.
template <class T>
class Scratch {
   public:
    Scratch() = default;
    explicit Scratch(std::size_t n) { resize(n); }
    /// `n` elements, or @ref dstd::Condition::OutOfMemory when the memory is
    /// not available or its size overflows.
    [[nodiscard]] static dstd::Result<Scratch> try_make(std::size_t n) {
        const std::size_t bytes = dstd::bits::mul_sat(n, sizeof(T));
        Scratch out;
        out.hold(memory::Block::try_allocate(bytes), n);
        if (!out.buf_) return dstd::no_memory(bytes);
        return out;
    }
    /// The same with each element @p value.
    [[nodiscard]] static dstd::Result<Scratch> try_make(std::size_t n,
                                                        T value) {
        dstd::Result<Scratch> out = try_make(n);
        if (out) std::fill_n(out->data(), n, value);
        return out;
    }
    Scratch(const Scratch&) = delete;
    Scratch& operator=(const Scratch&) = delete;
    Scratch(Scratch&& o) noexcept { swap(o); }
    Scratch& operator=(Scratch&& o) noexcept {
        Scratch taken(std::move(o));
        swap(taken);
        return *this;
    }

    void resize(std::size_t n) {
        hold(memory::Block::allocate(n * sizeof(T)), n);
    }
    void reset() { hold({}, 0); }
    T* data() { return data_; }
    const T* data() const { return data_; }
    std::size_t size() const { return n_; }
    T& operator[](std::size_t i) { return data_[i]; }
    const T& operator[](std::size_t i) const { return data_[i]; }
    T* begin() { return data_; }
    T* end() { return data_ + n_; }
    const T* begin() const { return data_; }
    const T* end() const { return data_ + n_; }
    void swap(Scratch& o) noexcept {
        buf_.swap(o.buf_);
        std::swap(data_, o.data_);
        std::swap(n_, o.n_);
    }

   private:
    void hold(memory::BlockRef block, std::size_t n) {
        buf_ = std::move(block);
        data_ = buf_ ? reinterpret_cast<T*>(buf_.mutable_data()) : nullptr;
        n_ = buf_ ? n : 0;
    }

    memory::BlockRef buf_;
    T* data_ = nullptr;
    std::size_t n_ = 0;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_BUFFERS_H
