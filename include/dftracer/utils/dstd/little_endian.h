// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_LITTLE_ENDIAN_H
#define DFTRACER_UTILS_DSTD_LITTLE_ENDIAN_H

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace dftracer::utils::dstd {

// Little-endian fixed-width byte codec. The read_* and write_* functions do not
// check bounds and the caller owns the buffer. LeReader is the checked form.

inline std::uint16_t byte_swap(std::uint16_t v) {
    return static_cast<std::uint16_t>((v >> 8U) | (v << 8U));
}
inline std::uint32_t byte_swap(std::uint32_t v) {
    return ((v & 0x000000FFU) << 24U) | ((v & 0x0000FF00U) << 8U) |
           ((v & 0x00FF0000U) >> 8U) | ((v & 0xFF000000U) >> 24U);
}
inline std::uint64_t byte_swap(std::uint64_t v) {
    return (static_cast<std::uint64_t>(byte_swap(static_cast<std::uint32_t>(v)))
            << 32U) |
           byte_swap(static_cast<std::uint32_t>(v >> 32U));
}

namespace detail {

template <std::endian Order, typename T>
inline T read_ordered(const std::uint8_t* p) {
    T v;
    std::memcpy(&v, p, sizeof v);
    if constexpr (std::endian::native != Order) v = byte_swap(v);
    return v;
}

template <std::endian Order, typename T>
inline void write_ordered(std::uint8_t* p, T v) {
    if constexpr (std::endian::native != Order) v = byte_swap(v);
    std::memcpy(p, &v, sizeof v);
}

template <std::endian Order, typename T, typename Buf>
inline void append_ordered(Buf& out, T v) {
    const std::size_t at = out.size();
    out.resize(at + sizeof v);
    write_ordered<Order>(reinterpret_cast<std::uint8_t*>(out.data()) + at, v);
}

}  // namespace detail

inline std::uint64_t double_bits(double d) {
    return std::bit_cast<std::uint64_t>(d);
}

inline double bits_double(std::uint64_t u) { return std::bit_cast<double>(u); }

/// Emits the byte codec of one byte order: read_SUFFIX, write_SUFFIX and
/// append_SUFFIX over the fixed widths of ORDER, invoked as
/// DFTRACER_UTILS_FIXED_WIDTH_CODEC(le, std::endian::little).
/// A read or write does not check bounds and the caller owns the buffer; an
/// append grows the byte vector it is given. Every value is read and written
/// as its bit pattern, so a double keeps its NaN payload.
#define DFTRACER_UTILS_FIXED_WIDTH_CODEC(SUFFIX, ORDER)                \
    template <typename T>                                              \
    inline T read_##SUFFIX(const std::uint8_t* p) {                    \
        return detail::read_ordered<ORDER, T>(p);                      \
    }                                                                  \
    template <typename T>                                              \
    inline void write_##SUFFIX(std::uint8_t* p, T v) {                 \
        detail::write_ordered<ORDER>(p, v);                            \
    }                                                                  \
    template <typename T, typename Buf>                                \
    inline void append_##SUFFIX(Buf& out, T v) {                       \
        detail::append_ordered<ORDER, T>(out, v);                      \
    }                                                                  \
    inline std::uint16_t read_u16_##SUFFIX(const std::uint8_t* p) {    \
        return read_##SUFFIX<std::uint16_t>(p);                        \
    }                                                                  \
    inline std::uint32_t read_u32_##SUFFIX(const std::uint8_t* p) {    \
        return read_##SUFFIX<std::uint32_t>(p);                        \
    }                                                                  \
    inline std::uint64_t read_u64_##SUFFIX(const std::uint8_t* p) {    \
        return read_##SUFFIX<std::uint64_t>(p);                        \
    }                                                                  \
    inline double read_f64_##SUFFIX(const std::uint8_t* p) {           \
        return bits_double(read_u64_##SUFFIX(p));                      \
    }                                                                  \
    inline void write_u16_##SUFFIX(std::uint8_t* p, std::uint16_t v) { \
        write_##SUFFIX<std::uint16_t>(p, v);                           \
    }                                                                  \
    inline void write_u32_##SUFFIX(std::uint8_t* p, std::uint32_t v) { \
        write_##SUFFIX<std::uint32_t>(p, v);                           \
    }                                                                  \
    inline void write_u64_##SUFFIX(std::uint8_t* p, std::uint64_t v) { \
        write_##SUFFIX<std::uint64_t>(p, v);                           \
    }                                                                  \
    inline void write_f64_##SUFFIX(std::uint8_t* p, double v) {        \
        write_u64_##SUFFIX(p, double_bits(v));                         \
    }                                                                  \
    template <typename Buf>                                            \
    inline void append_u16_##SUFFIX(Buf& out, std::uint16_t v) {       \
        append_##SUFFIX<std::uint16_t>(out, v);                        \
    }                                                                  \
    template <typename Buf>                                            \
    inline void append_u32_##SUFFIX(Buf& out, std::uint32_t v) {       \
        append_##SUFFIX<std::uint32_t>(out, v);                        \
    }                                                                  \
    template <typename Buf>                                            \
    inline void append_u64_##SUFFIX(Buf& out, std::uint64_t v) {       \
        append_##SUFFIX<std::uint64_t>(out, v);                        \
    }                                                                  \
    template <typename Buf>                                            \
    inline void append_f64_##SUFFIX(Buf& out, double v) {              \
        append_##SUFFIX<std::uint64_t>(out, double_bits(v));           \
    }

DFTRACER_UTILS_FIXED_WIDTH_CODEC(le, std::endian::little)

namespace detail {

/// Bounds-checked cursor over a byte range. A read that does not fit returns
/// false, writes nothing and leaves the cursor where it was. Order is the byte
/// order of the fixed-width values.
template <std::endian Order>
class ByteCursor {
   public:
    ByteCursor(const std::uint8_t* data, std::size_t size)
        : p_(data), end_(data + size) {}

    std::size_t remaining() const {
        return static_cast<std::size_t>(end_ - p_);
    }
    const std::uint8_t* position() const { return p_; }

    bool u8(std::uint8_t& out) {
        if (remaining() < 1) return false;
        out = *p_++;
        return true;
    }
    bool u16(std::uint16_t& out) { return read(out); }
    bool u32(std::uint32_t& out) { return read(out); }
    bool u64(std::uint64_t& out) { return read(out); }
    bool f64(double& out) {
        std::uint64_t bits;
        if (!read(bits)) return false;
        out = bits_double(bits);
        return true;
    }

    /// Returns the next n bytes and moves past them, or nullptr if fewer
    /// remain.
    const std::uint8_t* take(std::size_t n) {
        if (remaining() < n) return nullptr;
        const std::uint8_t* at = p_;
        p_ += n;
        return at;
    }

   protected:
    template <typename T>
    bool read(T& out) {
        if (remaining() < sizeof(T)) return false;
        out = read_ordered<Order, T>(p_);
        p_ += sizeof(T);
        return true;
    }

    const std::uint8_t* p_;
    const std::uint8_t* end_;
};

}  // namespace detail

/// Bounds-checked cursor over little-endian bytes. A read that does not fit
/// returns false, writes nothing and leaves the cursor where it was.
class LeReader : public detail::ByteCursor<std::endian::little> {
   public:
    using ByteCursor::ByteCursor;

    bool i32(std::int32_t& out) {
        std::uint32_t bits;
        if (!read(bits)) return false;
        out = static_cast<std::int32_t>(bits);
        return true;
    }
};

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_LITTLE_ENDIAN_H
