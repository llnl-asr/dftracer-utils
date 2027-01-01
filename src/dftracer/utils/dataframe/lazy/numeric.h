// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_LAZY_NUMERIC_H
#define DFTRACER_UTILS_DATAFRAME_LAZY_NUMERIC_H

#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/kernels/running.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>

namespace dftracer::utils::dataframe::lazy_internal {

enum class NumClass { Signed, Unsigned, Float };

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
    dstd::RawBuffer<std::uint64_t> bits;
    dstd::RawBuffer<std::uint8_t> ok;

    // `n` cells that are present and 0.
    static dstd::Result<NumCells> try_make(std::size_t n) {
        NumCells c;
        DFTRACER_UTILS_TRY_VOID(c.bits.try_assign(n, 0));
        DFTRACER_UTILS_TRY_VOID(c.ok.try_assign(n, 1));
        return c;
    }
};

inline dstd::Result<NumCells> read_cells(const Series& col) {
    DFTRACER_UTILS_TRY(const Series s, try_materialize(*col.handle()));
    const std::int64_t n = s.length();
    DFTRACER_UTILS_TRY(NumCells c,
                       NumCells::try_make(static_cast<std::size_t>(n)));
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
inline dstd::Result<Series> make_numeric(const NumCells& cells, NumClass cls,
                                         TypeId out) {
    const std::uint64_t* const bits = cells.bits.data();
    const std::uint8_t* const present = cells.ok.data();
    const auto n = static_cast<std::int64_t>(cells.bits.size());
    // The bitmap a byte (8 rows) at a time in parallel; dropped when no row
    // is null.
    const std::int64_t nbytes = (n + 7) / 8;
    DFTRACER_UTILS_TRY(BufferView bitmap,
                       try_make_buffer(static_cast<std::size_t>(nbytes)));
    std::uint8_t* const marks = writable(bitmap);
    const auto valid = parallel_reduce<std::int64_t>(
        nbytes, std::int64_t{1} << 13, 0,
        [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t k = b; k < e; ++k) {
                std::uint8_t byte = 0;
                const std::int64_t hi = std::min(n, k * 8 + 8);
                for (std::int64_t i = k * 8; i < hi; ++i)
                    byte |= static_cast<std::uint8_t>((present[i] != 0)
                                                      << (i - k * 8));
                marks[k] = byte;
            }
            return static_cast<std::int64_t>(dstd::bits::popcount_bytes(
                marks + b, static_cast<std::size_t>(e - b)));
        },
        [](std::int64_t a, std::int64_t b) { return a + b; });
    auto as = [&](auto tag) -> dstd::Result<Series> {
        using T = decltype(tag);
        DFTRACER_UTILS_TRY(
            BufferView data,
            try_make_buffer(static_cast<std::size_t>(n) * sizeof(T)));
        T* const dst = reinterpret_cast<T*>(writable(data));
        auto convert = [&](auto read) {
            parallel_for(n, std::int64_t{1} << 16,
                         [&](std::int64_t b, std::int64_t e) {
                             for (std::int64_t i = b; i < e; ++i)
                                 dst[i] = read(bits[i]);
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
        Series made = flat_over(out, std::move(data), n);
        if (valid != n) {
            made.handle()->null_count = n - valid;
            made.handle()->validity = std::move(bitmap);
        }
        return made;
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
