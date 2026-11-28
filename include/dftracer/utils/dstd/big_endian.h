// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_BIG_ENDIAN_H
#define DFTRACER_UTILS_DSTD_BIG_ENDIAN_H

#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/varint.h>

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace dftracer::utils::dstd {

// Big-endian fixed-width byte codec, the mirror of little_endian.h. The read_*
// and write_* functions do not check bounds and the caller owns the buffer.
// BeReader is the checked form.

template <typename T>
inline T read_be(const std::uint8_t* p) {
    return detail::read_ordered<std::endian::big, T>(p);
}

template <typename T>
inline void write_be(std::uint8_t* p, T v) {
    detail::write_ordered<std::endian::big>(p, v);
}

template <typename T, typename Buf>
inline void append_be(Buf& out, T v) {
    detail::append_ordered<std::endian::big, T>(out, v);
}

inline std::uint16_t read_u16_be(const std::uint8_t* p) {
    return read_be<std::uint16_t>(p);
}
inline std::uint32_t read_u32_be(const std::uint8_t* p) {
    return read_be<std::uint32_t>(p);
}
inline std::uint64_t read_u64_be(const std::uint8_t* p) {
    return read_be<std::uint64_t>(p);
}
/// The view forms read the first bytes of a view that holds at least that
/// many; they do not check the size.
inline std::uint16_t read_u16_be(ByteView v) {
    return read_be<std::uint16_t>(v.as<std::uint8_t>());
}
inline std::uint32_t read_u32_be(ByteView v) {
    return read_be<std::uint32_t>(v.as<std::uint8_t>());
}
inline std::uint64_t read_u64_be(ByteView v) {
    return read_be<std::uint64_t>(v.as<std::uint8_t>());
}
/// Reads the bit pattern of a double, NaN payloads included.
inline double read_f64_be(const std::uint8_t* p) {
    return bits_double(read_u64_be(p));
}

inline void write_u16_be(std::uint8_t* p, std::uint16_t v) {
    write_be<std::uint16_t>(p, v);
}
inline void write_u32_be(std::uint8_t* p, std::uint32_t v) {
    write_be<std::uint32_t>(p, v);
}
inline void write_u64_be(std::uint8_t* p, std::uint64_t v) {
    write_be<std::uint64_t>(p, v);
}
inline void write_f64_be(std::uint8_t* p, double v) {
    write_u64_be(p, double_bits(v));
}

/// Appends to any byte vector (std::string, dstd::Vector<std::uint8_t>).
template <typename Buf>
inline void append_u16_be(Buf& out, std::uint16_t v) {
    append_be<std::uint16_t>(out, v);
}
template <typename Buf>
inline void append_u32_be(Buf& out, std::uint32_t v) {
    append_be<std::uint32_t>(out, v);
}
template <typename Buf>
inline void append_u64_be(Buf& out, std::uint64_t v) {
    append_be<std::uint64_t>(out, v);
}
template <typename Buf>
inline void append_f64_be(Buf& out, double v) {
    append_be<std::uint64_t>(out, double_bits(v));
}

/// Bounds-checked cursor over big-endian bytes. A read that does not fit
/// returns false, writes nothing and leaves the cursor where it was.
class BeReader : public detail::ByteCursor<std::endian::big> {
   public:
    using ByteCursor::ByteCursor;

    std::size_t remaining() const { return ByteCursor::remaining(); }
    const std::uint8_t* position() const { return ByteCursor::position(); }
    bool u8(std::uint8_t& out) { return ByteCursor::u8(out); }
    bool u16(std::uint16_t& out) { return ByteCursor::u16(out); }
    bool u32(std::uint32_t& out) { return ByteCursor::u32(out); }
    bool u64(std::uint64_t& out) { return ByteCursor::u64(out); }
    bool f64(double& out) { return ByteCursor::f64(out); }
    const std::uint8_t* take(std::size_t n) { return ByteCursor::take(n); }

    bool varint(std::uint64_t& out) { return read_varint(p_, end_, out); }
};

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_BIG_ENDIAN_H
