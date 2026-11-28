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

DFTRACER_UTILS_FIXED_WIDTH_CODEC(be, std::endian::big)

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

/// Bounds-checked cursor over big-endian bytes. A read that does not fit
/// returns false, writes nothing and leaves the cursor where it was.
class BeReader : public detail::ByteCursor<std::endian::big> {
   public:
    using ByteCursor::ByteCursor;

    bool varint(std::uint64_t& out) { return read_varint(p_, end_, out); }
};

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_BIG_ENDIAN_H
