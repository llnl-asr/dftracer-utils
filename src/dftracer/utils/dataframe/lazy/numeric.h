// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_LAZY_NUMERIC_H
#define DFTRACER_UTILS_DATAFRAME_LAZY_NUMERIC_H

#include <dftracer/utils/dataframe/kernels/running.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/vector.h>

namespace dftracer::utils::dataframe::lazy_internal {

enum class NumClass { Signed, Unsigned, Float };

// The first window step of one call that overflowed its type. The call reads
// it once after its row loop and fails with @ref error, so the loop itself
// carries no result.
struct WindowOverflow {
    dstd::StringView func;
    dstd::StringView type;
    bool is_set = false;

    void set(dstd::StringView f, dstd::StringView t) noexcept {
        if (!is_set) {
            is_set = true;
            func = f;
            type = t;
        }
    }
    bool hit() const noexcept { return is_set; }
    dstd::Unexpected<dstd::Error> error() const {
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  steps::overflow_message(func, type));
    }
};

inline bool num_class(TypeId t, NumClass& cls) {
    switch (t) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
            cls = NumClass::Signed;
            return true;
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            cls = NumClass::Unsigned;
            return true;
        case TypeId::Float32:
        case TypeId::Float64:
            cls = NumClass::Float;
            return true;
        default:
            return false;
    }
}

// The cells of a numeric column as 64-bit patterns (an int64, a uint64 or a
// double by the column's class) and whether each is present.
struct NumCells {
    dstd::Vector<std::uint64_t> bits;
    dstd::Vector<std::uint8_t> ok;
};

inline NumCells read_cells(const Series& col) {
    const Series s = col.is_flat() ? col.share() : col.materialize();
    const std::int64_t n = s.length();
    NumCells c;
    c.bits.resize(static_cast<std::size_t>(n));
    c.ok.assign(static_cast<std::size_t>(n), 1);
    std::uint64_t* out = c.bits.data();
    // One data pointer for the column, not a call per row.
    auto fill = [&](const auto* p, auto widen) {
        parallel_for(n, std::int64_t{1} << 16,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t i = b; i < e; ++i)
                             out[i] = widen(p[i]);
                     });
    };
    auto as_signed = [](auto x) {
        return static_cast<std::uint64_t>(static_cast<std::int64_t>(x));
    };
    auto as_unsigned = [](auto x) { return static_cast<std::uint64_t>(x); };
    auto as_double = [](auto x) {
        return dstd::double_bits(static_cast<double>(x));
    };
    switch (s.type()) {
        case TypeId::Int8:
            fill(s.data<std::int8_t>(), as_signed);
            break;
        case TypeId::Int16:
            fill(s.data<std::int16_t>(), as_signed);
            break;
        case TypeId::Int32:
            fill(s.data<std::int32_t>(), as_signed);
            break;
        case TypeId::Int64:
            fill(s.data<std::int64_t>(), as_signed);
            break;
        case TypeId::Uint8:
            fill(s.data<std::uint8_t>(), as_unsigned);
            break;
        case TypeId::Uint16:
            fill(s.data<std::uint16_t>(), as_unsigned);
            break;
        case TypeId::Uint32:
            fill(s.data<std::uint32_t>(), as_unsigned);
            break;
        case TypeId::Uint64:
            fill(s.data<std::uint64_t>(), as_unsigned);
            break;
        case TypeId::Float32:
            fill(s.data<float>(), as_double);
            break;
        case TypeId::Float64:
            fill(s.data<double>(), as_double);
            break;
        default:
            dstd::fatal("group transform: a non-numeric column");
    }
    if (s.null_count() > 0)
        for (std::int64_t i = 0; i < n; ++i)
            if (s.is_null(i)) c.ok[static_cast<std::size_t>(i)] = 0;
    return c;
}

// A column of 64-bit patterns of class `cls`, narrowed or widened to the type
// the plan declares, with a null where `ok` is zero.
inline Series make_numeric(dstd::Span<const std::uint64_t> bits,
                           dstd::Span<const std::uint8_t> ok, NumClass cls,
                           TypeId out) {
    const auto n = static_cast<std::int64_t>(bits.size());
    // The bitmap a byte (8 rows) at a time in parallel; dropped when no row
    // is null.
    const std::int64_t nbytes = (n + 7) / 8;
    dstd::Vector<std::uint8_t> bitmap(static_cast<std::size_t>(nbytes));
    const std::uint8_t* present = ok.data();
    const bool any_null =
        parallel_reduce<int>(
            nbytes, std::int64_t{1} << 13, false,
            [&](std::int64_t b, std::int64_t e) {
                int missing = 0;
                for (std::int64_t k = b; k < e; ++k) {
                    std::uint8_t byte = 0;
                    const std::int64_t hi = std::min(n, k * 8 + 8);
                    for (std::int64_t i = k * 8; i < hi; ++i)
                        byte |= static_cast<std::uint8_t>((present[i] != 0)
                                                          << (i - k * 8));
                    missing |=
                        static_cast<int>(byte != static_cast<std::uint8_t>(
                                                     (1u << (hi - k * 8)) - 1));
                    bitmap[static_cast<std::size_t>(k)] = byte;
                }
                return missing;
            },
            [](int a, int b) { return a | b; }) != 0;
    const std::uint8_t* validity = any_null ? bitmap.data() : nullptr;
    auto as = [&](auto tag) {
        using T = decltype(tag);
        dstd::Vector<T> v(bits.size());
        T* dst = v.data();
        auto convert = [&](auto read) {
            parallel_for(
                n, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
                    for (std::int64_t i = b; i < e; ++i)
                        dst[i] = read(bits[static_cast<std::size_t>(i)]);
                });
        };
        switch (cls) {
            case NumClass::Signed:
                convert([](std::uint64_t x) {
                    return static_cast<T>(static_cast<std::int64_t>(x));
                });
                break;
            case NumClass::Unsigned:
                convert([](std::uint64_t x) { return static_cast<T>(x); });
                break;
            case NumClass::Float:
                convert([](std::uint64_t x) {
                    return static_cast<T>(dstd::bits_double(x));
                });
                break;
        }
        // A borrow of no rows would drop its owner unreleased.
        if (n == 0) return Series::flat(out, v.data(), 0, validity);
        const T* data = v.data();
        return Series::from_borrowed(out, data, n, std::move(v), validity);
    };
    switch (out) {
        case TypeId::Int8:
            return as(std::int8_t{});
        case TypeId::Int16:
            return as(std::int16_t{});
        case TypeId::Int32:
            return as(std::int32_t{});
        case TypeId::Int64:
            return as(std::int64_t{});
        case TypeId::Uint8:
            return as(std::uint8_t{});
        case TypeId::Uint16:
            return as(std::uint16_t{});
        case TypeId::Uint32:
            return as(std::uint32_t{});
        case TypeId::Uint64:
            return as(std::uint64_t{});
        case TypeId::Float32:
            return as(float{});
        case TypeId::Float64:
            return as(double{});
        default:
            dstd::fatal("group transform: a non-numeric output");
    }
}

}  // namespace dftracer::utils::dataframe::lazy_internal

#endif  // DFTRACER_UTILS_DATAFRAME_LAZY_NUMERIC_H
