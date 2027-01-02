// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_KEY_VIEW_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_KEY_VIEW_H

#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/float_key.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstdint>
#include <cstring>

namespace dftracer::utils::dataframe {

// The hash every null key cell gets when nulls match each other.
inline constexpr std::uint64_t NULL_KEY_HASH =
    dftracer::utils::dstd::hash::GOLDEN_RATIO;

// A key column as the probe reads it: the buffers resolved once, so the
// per-row hash, null test and compare are pointer arithmetic, not calls
// across the C ABI.
struct KeyView {
    enum Kind { Fixed, Bool, Str32, Str64, StrView } kind = Fixed;
    const std::uint8_t* data = nullptr;
    // The data buffers of a VIEW column, which its views index.
    const BufferView* blobs = nullptr;
    std::size_t nblobs = 0;
    const std::uint8_t* validity = nullptr;
    const std::int32_t* off32 = nullptr;
    const std::int64_t* off64 = nullptr;
    std::size_t width = 0;
    // A null cell is a value: it hashes to one constant and equals only another
    // null cell (the `nulls_equal` join). Off, a null key never matches.
    bool null_safe = false;
    // A float key matches as pandas and Polars match it: -0.0 equals 0.0 and
    // every NaN equals every NaN.
    bool is_float = false;

    explicit KeyView(const Series& c) : KeyView(*c.handle()) {}
    explicit KeyView(const dftu_series& h) {
        if (!is_orderable_type(h.type))
            dstd::fatal(
                "join: a key column with no per-row value reached a "
                "probe");
        const TypeId narrow = narrow_varwidth_type(h.type);
        const bool text = narrow == TypeId::String || narrow == TypeId::Binary;
        if (h.encoding != Encoding::Flat &&
            !(text && h.encoding == Encoding::View))
            dstd::fatal("join: a key column that is not FLAT reached a probe");
        data = h.data.block() ? h.data.data() : nullptr;
        validity = h.validity.block() ? h.validity.data() : nullptr;
        if ((narrow == TypeId::String || narrow == TypeId::Binary) &&
            h.encoding == Encoding::View) {
            kind = StrView;
            if (h.blobs) {
                blobs = h.blobs->data();
                nblobs = h.blobs->size();
            }
        } else if (narrow == TypeId::String || narrow == TypeId::Binary) {
            if (h.wide_offsets()) {
                kind = Str64;
                off64 = reinterpret_cast<const std::int64_t*>(h.offsets.data());
            } else {
                kind = Str32;
                off32 = reinterpret_cast<const std::int32_t*>(h.offsets.data());
            }
        } else if (h.type == TypeId::Bool) {
            kind = Bool;
        } else {
            kind = Fixed;
            width = byte_width(h.type, h.fixed_size()).value_or(0);
            is_float = h.type == TypeId::Float16 || h.type == TypeId::Float32 ||
                       h.type == TypeId::Float64;
        }
    }
    std::uint64_t float_bits(const std::uint8_t* p) const {
        std::uint64_t bits = 0;
        if (width == 8) {
            std::memcpy(&bits, p, 8);
            return canonical_f64_bits(bits);
        }
        std::memcpy(&bits, p, width);
        return canonical_float_bits(bits, static_cast<unsigned>(width));
    }
    bool is_null(std::int64_t i) const {
        return validity && !((validity[i >> 3] >> (i & 7)) & 1);
    }
    dstd::StringView bytes(std::int64_t i) const {
        if (kind == StrView) {
            const DecodedView d =
                decode_view(data + static_cast<std::size_t>(i) * 16);
            if (d.size <= 12)
                return dstd::StringView(
                    reinterpret_cast<const char*>(d.inline_data),
                    static_cast<std::size_t>(d.size));
            if (static_cast<std::size_t>(d.buffer_index) >= nblobs) return {};
            return dstd::StringView(
                reinterpret_cast<const char*>(
                    blobs[static_cast<std::size_t>(d.buffer_index)].data()) +
                    d.offset,
                static_cast<std::size_t>(d.size));
        }
        if (kind == Str64)
            return dstd::StringView(
                reinterpret_cast<const char*>(data) + off64[i],
                static_cast<std::size_t>(off64[i + 1] - off64[i]));
        return dstd::StringView(
            reinterpret_cast<const char*>(data) + off32[i],
            static_cast<std::size_t>(off32[i + 1] - off32[i]));
    }
    // The value's bits for a fixed-width cell (a single integer key hashes
    // to itself), the bytes' hash otherwise.
    std::uint64_t hash(std::int64_t i) const {
        if (null_safe && is_null(i)) return NULL_KEY_HASH;
        switch (kind) {
            case Fixed: {
                std::uint64_t bits = 0;
                const std::uint8_t* p =
                    data + static_cast<std::size_t>(i) * width;
                if (is_float) return float_bits(p);
                if (width == 8) {
                    std::memcpy(&bits, p, 8);
                    return bits;
                }
                std::memcpy(&bits, p,
                            width < sizeof(bits) ? width : sizeof(bits));
                if (width > sizeof(bits))
                    bits ^= dstd::Hash<dstd::StringView>{}(dstd::StringView(
                        reinterpret_cast<const char*>(p), width));
                return bits;
            }
            case Bool:
                return (data[i >> 3] >> (i & 7)) & 1;
            case Str32:
            case Str64:
            case StrView:
                return dstd::Hash<dstd::StringView>{}(bytes(i));
        }
        return 0;
    }
    bool equals(std::int64_t i, const KeyView& o, std::int64_t j) const {
        if (null_safe) {
            const bool an = is_null(i), bn = o.is_null(j);
            if (an || bn) return an && bn;
        }
        switch (kind) {
            case Fixed: {
                const std::uint8_t* a =
                    data + static_cast<std::size_t>(i) * width;
                const std::uint8_t* b =
                    o.data + static_cast<std::size_t>(j) * width;
                if (is_float) return float_bits(a) == o.float_bits(b);
                // The common widths compare as one load each; memcmp is a
                // call per row, which the probe loop cannot afford.
                if (width == 8) {
                    std::uint64_t x, y;
                    std::memcpy(&x, a, 8);
                    std::memcpy(&y, b, 8);
                    return x == y;
                }
                if (width == 4) {
                    std::uint32_t x, y;
                    std::memcpy(&x, a, 4);
                    std::memcpy(&y, b, 4);
                    return x == y;
                }
                return std::memcmp(a, b, width) == 0;
            }
            case Bool:
                return ((data[i >> 3] >> (i & 7)) & 1) ==
                       ((o.data[j >> 3] >> (j & 7)) & 1);
            case Str32:
            case Str64:
            case StrView:
                // Two views differ when their length and prefix words do,
                // with no read of a data buffer.
                if (kind == StrView && o.kind == StrView) {
                    std::uint64_t x, y;
                    std::memcpy(&x, data + static_cast<std::size_t>(i) * 16, 8);
                    std::memcpy(&y, o.data + static_cast<std::size_t>(j) * 16,
                                8);
                    if (x != y) return false;
                }
                return bytes(i) == o.bytes(j);
        }
        return false;
    }
};

// Whether a KeyView reads the rows of `c` where they are.
inline bool reads_in_place(const Series& c) {
    return c.encoding() == Encoding::Flat ||
           (c.encoding() == Encoding::View && is_string_column(*c.handle()));
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_KEY_VIEW_H
