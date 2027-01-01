// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_RAW_BUFFER_H
#define DFTRACER_UTILS_DSTD_RAW_BUFFER_H

#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/memory/detail/heap.h>

#include <algorithm>
#include <cstddef>
#include <limits>
#include <new>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dstd {

/**
 * @brief A growable buffer of trivially copyable T that leaves new elements
 * uninitialized.
 *
 * Storage is 64-byte aligned. Growth doubles the capacity from 64 bytes. A
 * moved-from @ref RawBuffer is empty. Not copyable.
 *
 * A plain growth ends the process when the memory is not available. A try_
 * form gives @ref Condition::OutOfMemory then, also for a size that overflows,
 * and leaves the buffer as it was.
 */
template <class T>
class RawBuffer {
    static_assert(std::is_trivially_copyable_v<T>,
                  "RawBuffer holds only trivially copyable types");

   public:
    static constexpr std::size_t ALIGN = 64;

    using value_type = T;
    using size_type = std::size_t;
    using iterator = T*;
    using const_iterator = const T*;

    RawBuffer() noexcept = default;
    /// @p n elements, uninitialized.
    explicit RawBuffer(std::size_t n) { resize(n); }

    RawBuffer(RawBuffer&& other) noexcept
        : data_(std::exchange(other.data_, nullptr)),
          size_(std::exchange(other.size_, 0)),
          capacity_(std::exchange(other.capacity_, 0)) {}

    RawBuffer& operator=(RawBuffer&& other) noexcept {
        if (this != &other) {
            release();
            data_ = std::exchange(other.data_, nullptr);
            size_ = std::exchange(other.size_, 0);
            capacity_ = std::exchange(other.capacity_, 0);
        }
        return *this;
    }

    RawBuffer(const RawBuffer&) = delete;
    RawBuffer& operator=(const RawBuffer&) = delete;

    ~RawBuffer() { release(); }

    T* data() noexcept { return data_; }
    const T* data() const noexcept { return data_; }
    std::size_t size() const noexcept { return size_; }
    std::size_t capacity() const noexcept { return capacity_; }
    bool empty() const noexcept { return size_ == 0; }

    T& operator[](std::size_t i) noexcept { return data_[i]; }
    const T& operator[](std::size_t i) const noexcept { return data_[i]; }

    T* begin() noexcept { return data_; }
    T* end() noexcept { return data_ + size_; }
    const T* begin() const noexcept { return data_; }
    const T* end() const noexcept { return data_ + size_; }

    /// Make room for @p n elements without changing the size. The capacity is
    /// exact.
    void reserve(std::size_t n) {
        if (n > capacity_) set_capacity<true>(n);
    }
    [[nodiscard]] Result<void> try_reserve(std::size_t n) {
        if (n > capacity_ && !set_capacity<false>(n)) return refusal(n);
        return {};
    }

    /// Change the size to @p n. Elements past the old size are not written.
    void resize(std::size_t n) {
        if (n > capacity_) set_capacity<true>(grown(n));
        size_ = n;
    }
    [[nodiscard]] Result<void> try_resize(std::size_t n) {
        if (n > capacity_ && !set_capacity<false>(grown(n)))
            return refusal(grown(n));
        size_ = n;
        return {};
    }

    /// Change the size to @p n, with each element @p value.
    [[nodiscard]] Result<void> try_assign(std::size_t n, T value) {
        DFTRACER_UTILS_TRY_VOID(try_resize(n));
        std::fill_n(data_, n, value);
        return {};
    }

    void push_back(const T& value) {
        if (size_ < capacity_) {
            data_[size_++] = value;
            return;
        }
        // @p value can be an element of this buffer.
        const T copy = value;
        set_capacity<true>(grown(size_ + 1));
        data_[size_++] = copy;
    }
    [[nodiscard]] Result<void> try_push_back(const T& value) {
        if (size_ == capacity_) return try_push_grown(value);
        data_[size_++] = value;
        return {};
    }

    /// Size zero. The capacity stays.
    void clear() noexcept { size_ = 0; }

    /// Free the storage. Size and capacity become zero.
    void release() noexcept {
        memory::detail::deallocate(data_, capacity_ * sizeof(T));
        data_ = nullptr;
        size_ = 0;
        capacity_ = 0;
    }

   private:
    static constexpr std::size_t MIN_CAPACITY =
        (ALIGN + sizeof(T) - 1) / sizeof(T);

    /// The capacity of a growth to @p n elements.
    std::size_t grown(std::size_t n) const noexcept {
        std::size_t doubled =
            capacity_ > max_size() / 2 ? max_size() : capacity_ * 2;
        return std::max({n, doubled, MIN_CAPACITY});
    }

    static constexpr std::size_t max_size() noexcept {
        return std::numeric_limits<std::size_t>::max() / sizeof(T);
    }

    // False only for a try_ form, with the buffer as it was.
    template <bool Fatal>
    bool set_capacity(std::size_t n) {
        if (n > max_size()) {
            if constexpr (Fatal) memory::detail::size_overflow();
            return false;
        }
        const std::size_t held = capacity_ * sizeof(T);
        void* const block = Fatal ? memory::detail::reallocate(
                                        data_, held, n * sizeof(T), ALIGN)
                                  : memory::detail::try_reallocate(
                                        data_, held, n * sizeof(T), ALIGN);
        if (!Fatal && block == nullptr) return false;
        data_ = static_cast<T*>(block);
        capacity_ = n;
        return true;
    }

    // Apart from try_push_back, so that one is short enough to inline. By
    // value, as the element can be one of this buffer.
    Result<void> try_push_grown(T value) {
        const std::size_t n = grown(size_ + 1);
        if (!set_capacity<false>(n)) return refusal(n);
        data_[size_++] = value;
        return {};
    }

    static Error refusal(std::size_t n) {
        return no_memory(bits::mul_sat(n, sizeof(T)));
    }

    T* data_ = nullptr;
    std::size_t size_ = 0;
    std::size_t capacity_ = 0;
};

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_RAW_BUFFER_H
