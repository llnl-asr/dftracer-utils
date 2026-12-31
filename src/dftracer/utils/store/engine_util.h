// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_STORE_ENGINE_UTIL_H
#define DFTRACER_UTILS_STORE_ENGINE_UTIL_H

#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/varint.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/varint.h>

#include <cstddef>
#include <cstdint>
#include <cstring>

namespace dftracer::utils::store::engine {

inline dstd::Error damaged_data() {
    return dstd::Error::from_format<"store: cut or damaged data">(
        dstd::Condition::Parse);
}

inline dstd::Unexpected<dstd::Error> parse_error() {
    return dstd::Unexpected<dstd::Error>(damaged_data());
}

inline dstd::Unexpected<dstd::Error> invalid_error() {
    return dstd::Unexpected<dstd::Error>(
        dstd::Error::from_format<"store: invalid argument">(
            dstd::Condition::InvalidArgument));
}

inline dstd::Unexpected<dstd::Error> io_error(const dstd::Error& cause) {
    return dstd::Unexpected<dstd::Error>(dstd::reword_error<"store: {}">(
        cause, dstd::Condition::Io, cause.message()));
}

/// The error of an open of the file or directory `path` that failed.
inline dstd::Unexpected<dstd::Error> open_error(dstd::PathView path,
                                                const dstd::Error& cause) {
    return dstd::Unexpected<dstd::Error>(
        dstd::reword_error<"store: cannot open {}: {}">(
            cause, dstd::Condition::Io, path.str(), cause.message()));
}

/// True when the bytes could not be read, so they are not known to be
/// damaged.
inline bool is_read_failure(const dstd::Error& error) {
    return error.is(dstd::Condition::Io) ||
           error.is(dstd::Condition::NoSpace) ||
           dstd::is_out_of_resources(error);
}

inline dstd::ByteView bytes_of(dstd::Span<const std::uint8_t> bytes) {
    return {reinterpret_cast<const std::byte*>(bytes.data()), bytes.size()};
}

inline dstd::ByteView bytes_of(const dstd::RawBuffer<std::uint8_t>& bytes) {
    return {reinterpret_cast<const std::byte*>(bytes.data()), bytes.size()};
}

inline const std::uint8_t* data_of(dstd::ByteView bytes) {
    return reinterpret_cast<const std::uint8_t*>(bytes.data());
}

/// Appends the bytes as they are.
inline void append_bytes(dstd::Vector<std::uint8_t>& out,
                         dstd::ByteView bytes) {
    if (bytes.empty()) return;
    const auto* begin = data_of(bytes);
    out.insert(out.end(), begin, begin + bytes.size());
}

/// Appends a varint length and then the bytes.
inline void append_byte_view(dstd::Vector<std::uint8_t>& out,
                             dstd::ByteView bytes) {
    encode_varint(out, bytes.size());
    out.insert(out.end(), data_of(bytes), data_of(bytes) + bytes.size());
}

inline void append_byte_string(dstd::Vector<std::uint8_t>& out,
                               dstd::StringView value) {
    encode_varint(out, value.size());
    const auto* begin = reinterpret_cast<const std::uint8_t*>(value.data());
    out.insert(out.end(), begin, begin + value.size());
}

inline void append_byte_vector(dstd::Vector<std::uint8_t>& out,
                               dstd::Span<const std::uint8_t> value) {
    encode_varint(out, value.size());
    out.insert(out.end(), value.begin(), value.end());
}

/// Reads the fields of a record or a table in order; a read that does not
/// fit returns false and leaves the position where it was.
class ByteCursor {
   public:
    explicit ByteCursor(dstd::ByteView bytes) : bytes_(bytes) {}

    bool varint(std::uint64_t& out) {
        if (at_ >= bytes_.size()) return false;
        const auto* begin = data_of(bytes_);
        const std::uint8_t* p = begin + at_;
        if (!dstd::read_varint(p, begin + bytes_.size(), out)) return false;
        at_ = static_cast<std::size_t>(p - begin);
        return true;
    }

    bool u8(std::uint8_t& out) {
        if (bytes_.size() - at_ < 1) return false;
        out = data_of(bytes_)[at_++];
        return true;
    }

    bool u32(std::uint32_t& out) {
        if (bytes_.size() - at_ < 4) return false;
        out = dstd::read_u32_le(data_of(bytes_) + at_);
        at_ += 4;
        return true;
    }

    bool u64(std::uint64_t& out) {
        if (bytes_.size() - at_ < 8) return false;
        out = dstd::read_u64_le(data_of(bytes_) + at_);
        at_ += 8;
        return true;
    }

    bool bytes(dstd::ByteView& out) {
        std::uint64_t length = 0;
        if (!varint(length) || length > bytes_.size() - at_) return false;
        out = bytes_.subspan(at_, static_cast<std::size_t>(length));
        at_ += static_cast<std::size_t>(length);
        return true;
    }

    bool text(dstd::StringView& out) {
        dstd::ByteView view;
        if (!bytes(view)) return false;
        out = dstd::StringView(reinterpret_cast<const char*>(view.data()),
                               view.size());
        return true;
    }

    /// Copies a length-prefixed byte string into `out`.
    bool bytes_into(dstd::Vector<std::uint8_t>& out) {
        dstd::ByteView view;
        if (!bytes(view)) return false;
        out.assign(data_of(view), data_of(view) + view.size());
        return true;
    }

    bool string_into(dstd::String& out) {
        dstd::ByteView view;
        if (!bytes(view)) return false;
        out.assign(reinterpret_cast<const char*>(view.data()), view.size());
        return true;
    }

    bool done() const { return at_ == bytes_.size(); }

    std::size_t remaining() const { return bytes_.size() - at_; }

    std::size_t& position() { return at_; }

   private:
    dstd::ByteView bytes_;
    std::size_t at_ = 0;
};

/// memcmp order of two byte strings, then the shorter first.
// Kept out of line: inlined into the per-entry loop of the scan cursors, it
// makes a fold scan slower.
DFTRACER_UTILS_NOINLINE inline int compare_bytes(dstd::ByteView a,
                                                 dstd::ByteView b) {
    const std::size_t common = a.size() < b.size() ? a.size() : b.size();
    if (common != 0) {
        const int cmp = std::memcmp(a.data(), b.data(), common);
        if (cmp != 0) return cmp;
    }
    if (a.size() < b.size()) return -1;
    if (a.size() > b.size()) return 1;
    return 0;
}

}  // namespace dftracer::utils::store::engine

#endif  // DFTRACER_UTILS_STORE_ENGINE_UTIL_H
