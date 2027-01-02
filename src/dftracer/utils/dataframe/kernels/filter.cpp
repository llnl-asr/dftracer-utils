// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/filter_simd.h>
#include <dftracer/utils/dataframe/internal/nested_view.h>
#include <dftracer/utils/dataframe/internal/numeric_dispatch.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/pool.h>

#include <algorithm>
#include <cassert>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <numeric>

using dftracer::utils::dataframe::buffer_bytes;
using dftracer::utils::dataframe::BufferView;
using dftracer::utils::dataframe::copy_buffer;
using dftracer::utils::dataframe::decode_view;
using dftracer::utils::dataframe::Encoding;
using dftracer::utils::dataframe::is_wide_offset_type;
using dftracer::utils::dataframe::named;
using dftracer::utils::dataframe::narrow_varwidth_type;
using dftracer::utils::dataframe::new_buffer;
using dftracer::utils::dataframe::offsets_of;
using dftracer::utils::dataframe::or_null;
using dftracer::utils::dataframe::scalar_as;
using dftracer::utils::dataframe::Scratch;
using dftracer::utils::dataframe::Series;
using dftracer::utils::dataframe::try_make_bitmap;
using dftracer::utils::dataframe::try_make_buffer;
using dftracer::utils::dataframe::try_materialize;
using dftracer::utils::dataframe::TypeId;
using dftracer::utils::dataframe::writable;
using dftracer::utils::dstd::Result;
using dftracer::utils::dstd::bits::mul_sat;
using namespace dftracer::utils;

namespace {

using dftracer::utils::dataframe::own_valid;

// Compare in the column's own type domain; the scalar is converted to the
// column type T, so 64-bit integers are exact. `sel` gets `count` rows.
template <class T>
void select_gt(const dftu_series& v, dftu_scalar threshold, std::int64_t* sel,
               std::int64_t& count) {
    const T* p = reinterpret_cast<const T*>(v.data.data());
    const T t = scalar_as<T>(threshold);
    count = 0;
    for (std::int64_t i = 0; i < v.length; ++i)
        if (own_valid(v, i) && p[i] > t) sel[count++] = i;
}

// A FLAT column of `n` rows typed like `base`, its buffers still to fill.
Series flat_like(const dftu_series& base, std::int64_t n) {
    Series made{new dftu_series()};
    dftu_series* const out = made.handle();
    dftracer::utils::dataframe::adopt_type_from(*out, base);
    out->encoding = Encoding::Flat;
    out->length = n;
    return made;
}

// The indices `idx` into a SELECTION column `sel`, resolved to rows of its
// base. A row the selection holds as null (outer fill or its own bitmap)
// becomes -1.
template <class Idx>
Result<BufferView> resolve_through(const dftu_series& sel, const Idx* idx,
                                   std::int64_t n) {
    const std::int64_t* inner =
        reinterpret_cast<const std::int64_t*>(sel.data.data());
    const std::uint8_t* own =
        sel.validity.block() ? sel.validity.data() : nullptr;
    DFTRACER_UTILS_TRY(
        BufferView out,
        try_make_buffer(static_cast<std::size_t>(n) * sizeof(std::int64_t)));
    auto* c = reinterpret_cast<std::int64_t*>(writable(out));
    for (std::int64_t i = 0; i < n; ++i) {
        const std::int64_t k = idx[i];
        c[i] =
            k < 0 || (own && !((own[k >> 3] >> (k & 7)) & 1)) ? -1 : inner[k];
    }
    return out;
}

}  // namespace

// What one pass over an index list establishes: its largest value, whether
// any is negative (the null sentinel) and whether the non-negative indices
// never decrease (a chunked column then gathers run by run). A frame gather
// computes it once and hands it to every column.
struct IdxInfo {
    std::int64_t top = -1;
    bool has_neg = false;
    bool sorted = false;
    // Rising by exactly one from the first index: the take is a slice.
    bool run = false;
};

template <class Idx>
static Result<Series> gather_column(const dftu_series& base, const Idx* idx,
                                    std::int64_t n,
                                    const IdxInfo* known = nullptr);

namespace {

// Build a column over `base` from row indices. A SELECTION base composes its
// indices (still zero copy over the root); any other non-FLAT base is gathered
// by its own layout, except a VIEW base with `keep_view` (a frame filter's
// text), so a selection is always one level over a FLAT or VIEW column.
// `indices` is the index buffer the selection adopts, shared between every
// column of one frame filter; a composed base gets its own.
Result<Series> make_selection(const dftu_series& base, BufferView indices,
                              std::int64_t n, bool keep_view = false) {
    const std::int64_t* sel =
        reinterpret_cast<const std::int64_t*>(indices.data());
    if (base.encoding == Encoding::Selection && base.child()) {
        DFTRACER_UTILS_TRY(BufferView rows, resolve_through(base, sel, n));
        DFTRACER_UTILS_TRY(
            Series out,
            make_selection(*base.child(), std::move(rows), n, keep_view));
        // Rows of an imported int64 dictionary stay that dictionary.
        if (out.encoding() == Encoding::Selection)
            out.handle()->arrow_dictionary = base.arrow_dictionary;
        return out;
    }
    if (base.encoding != Encoding::Flat &&
        !(keep_view && base.encoding == Encoding::View))
        return gather_column(base, sel, n);
    Series out = flat_like(base, n);
    out.handle()->encoding = Encoding::Selection;
    out.handle()->data = std::move(indices);
    out.handle()->set_child(
        dftracer::utils::dstd::make_shared<dftu_series>(base));
    return out;
}

Result<BufferView> index_buffer(
    dftracer::utils::dstd::Span<const std::int64_t> sel) {
    DFTRACER_UTILS_TRY(BufferView buf,
                       try_make_buffer(sel.size() * sizeof(std::int64_t)));
    if (!sel.empty())
        std::memcpy(writable(buf), sel.data(),
                    sel.size() * sizeof(std::int64_t));
    return buf;
}

Result<Series> make_selection(
    const dftu_series& base,
    dftracer::utils::dstd::Span<const std::int64_t> sel) {
    DFTRACER_UTILS_TRY(BufferView indices, index_buffer(sel));
    return make_selection(base, std::move(indices),
                          static_cast<std::int64_t>(sel.size()));
}

Result<Series> try_filter_gt(const dftu_series& v, dftu_scalar threshold) {
    if (v.encoding != Encoding::Flat) {
        DFTRACER_UTILS_TRY(const Series flat,
                           dftracer::utils::dataframe::try_materialize(v));
        if (!flat.valid()) return Series{};
        return try_filter_gt(*flat.handle(), threshold);
    }
    if (v.type == TypeId::Bool || v.type == TypeId::String ||
        v.type == TypeId::Binary)
        return Series{};
    DFTRACER_UTILS_TRY(auto sel, Scratch<std::int64_t>::try_make(
                                     static_cast<std::size_t>(v.length)));
    std::int64_t count = -1;
    if (!v.validity.block())
        count =
            dftracer::utils::dataframe::compact_gt(v, threshold, sel.data());
    if (count < 0) {
        count = 0;
        DFTRACER_UTILS_NUMERIC_DISPATCH(v.type, select_gt, v, threshold,
                                        sel.data(), count)
    }
    return make_selection(v, {sel.data(), static_cast<std::size_t>(count)});
}

}  // namespace

dftu_series* dftu_series_filter_gt(const dftu_series* v,
                                   dftu_scalar threshold) {
    const dftracer::utils::dataframe::EntryName entry_name("filter_gt");
    if (!v) return nullptr;
    return or_null(try_filter_gt(*v, threshold));
}

namespace dftracer::utils::dataframe {

// Two passes over 64-bit words: a popcount per chunk gives each chunk its
// output offset, then every chunk writes its indices in place, in parallel.
dstd::Result<BufferView> mask_to_indices(const std::uint8_t* bits,
                                         std::int64_t n, std::int64_t& count) {
    // Whole words, 256Ki rows a chunk: enough chunks to use every thread.
    constexpr std::int64_t GRAIN = std::int64_t{1} << 12;
    const std::int64_t words = n / 64;
    const std::int64_t chunks = (words + GRAIN - 1) / GRAIN;
    DFTRACER_UTILS_TRY(auto counts,
                       Scratch<std::int64_t>::try_make(
                           static_cast<std::size_t>(chunks) + 1, 0));
    parallel_for(words, GRAIN, [&](std::int64_t b, std::int64_t e) {
        std::int64_t c = 0;
        for (std::int64_t w = b; w < e; ++w) {
            std::uint64_t x;
            std::memcpy(&x, bits + w * 8, sizeof(x));
            c += dstd::bits::popcount_u64(x);
        }
        counts[static_cast<std::size_t>(b / GRAIN) + 1] = c;
    });
    for (std::int64_t c = 0; c < chunks; ++c)
        counts[static_cast<std::size_t>(c) + 1] +=
            counts[static_cast<std::size_t>(c)];
    std::int64_t tail = 0;
    for (std::int64_t i = words * 64; i < n; ++i)
        tail += (bits[i >> 3] >> (i & 7)) & 1;
    const std::int64_t whole = counts[static_cast<std::size_t>(chunks)];
    count = whole + tail;
    DFTRACER_UTILS_TRY(BufferView out,
                       try_make_buffer(static_cast<std::size_t>(count) *
                                       sizeof(std::int64_t)));
    auto* sel = reinterpret_cast<std::int64_t*>(writable(out));
    parallel_for(words, GRAIN, [&](std::int64_t b, std::int64_t e) {
        std::int64_t k = counts[static_cast<std::size_t>(b / GRAIN)];
        for (std::int64_t w = b; w < e; ++w) {
            std::uint64_t x;
            std::memcpy(&x, bits + w * 8, sizeof(x));
            while (x != 0) {
                sel[static_cast<std::size_t>(k++)] =
                    w * 64 + static_cast<unsigned>(dstd::bits::ctz_u64(x));
                x &= x - 1;
            }
        }
    });
    std::int64_t k = whole;
    for (std::int64_t i = words * 64; i < n; ++i)
        if ((bits[i >> 3] >> (i & 7)) & 1)
            sel[static_cast<std::size_t>(k++)] = i;
    return out;
}

namespace {

// The rows a flat Bool mask selects: a null entry selects no row, whatever bit
// its data holds.
dstd::Result<BufferView> flat_mask_to_indices(const dftu_series& mask,
                                              std::int64_t& count) {
    if (!mask.validity.block())
        return mask_to_indices(mask.data.data(), mask.length, count);
    const auto bytes = static_cast<std::size_t>((mask.length + 7) / 8);
    DFTRACER_UTILS_TRY(auto bits, Scratch<std::uint8_t>::try_make(bytes));
    for (std::size_t i = 0; i < bytes; ++i)
        bits[i] = mask.data.data()[i] & mask.validity.data()[i];
    return mask_to_indices(bits.data(), mask.length, count);
}

dstd::Result<BufferView> layered_mask_to_indices(const dftu_series& mask,
                                                 std::int64_t& count) {
    const std::int64_t n = mask.length;
    DFTRACER_UTILS_TRY(auto bits,
                       Scratch<std::uint8_t>::try_make(
                           static_cast<std::size_t>((n + 7) / 8), 0));
    dftracer::utils::dataframe::mask_row_bits(mask, 0, n, bits.data());
    return mask_to_indices(bits.data(), n, count);
}

}  // namespace

dstd::Result<BufferView> mask_to_indices(const dftu_series& mask,
                                         std::int64_t& count) {
    using dftracer::utils::dataframe::MaskBits;
    if (!mask.is_chunked()) {
        if (mask.encoding == Encoding::Flat)
            return flat_mask_to_indices(mask, count);
        return layered_mask_to_indices(mask, count);
    }
    // The index list is built once from one bitmap: a list per chunk costs a
    // copy of every index. A task owns a range of rows that starts on a
    // multiple of 64, so its bitmap bytes are its own whatever the chunk
    // boundaries are.
    const auto* starts =
        reinterpret_cast<const std::int64_t*>(mask.data.data());
    const std::int64_t n = mask.length;
    const std::size_t k = mask.nested.size();
    DFTRACER_UTILS_TRY(auto bits,
                       Scratch<std::uint8_t>::try_make(
                           static_cast<std::size_t>((n + 7) / 8), 0));
    constexpr std::int64_t CAP = MaskBits::CAPACITY;
    parallel_for(n, 64 * CAP, [&](std::int64_t b, std::int64_t e) {
        alignas(64) std::uint8_t buf[(CAP + 7) / 8];
        std::uint8_t valid[(CAP + 7) / 8];
        auto i = static_cast<std::size_t>(
            std::upper_bound(starts, starts + k, b) - starts);
        for (i = i == 0 ? 0 : i - 1; i < k && starts[i] < e; ++i) {
            const dftu_series& chunk = *mask.nested[i].series;
            const std::int64_t lo = std::max(b, starts[i]) - starts[i];
            const std::int64_t hi =
                std::min(e, starts[i] + chunk.length) - starts[i];
            if (lo >= hi) continue;
            const MaskBits block(chunk);
            if (!block.usable()) {
                for (std::int64_t j = lo; j < hi; ++j) {
                    if (cell_u64(&chunk, j) == 0 || cell_is_null(&chunk, j))
                        continue;
                    const std::int64_t p = starts[i] + j;
                    bits[static_cast<std::size_t>(p >> 3)] |=
                        static_cast<std::uint8_t>(1u << (p & 7));
                }
                continue;
            }
            // A FLAT chunk with no nulls is its own bit source: no gather.
            const std::uint8_t* own =
                chunk.encoding == Encoding::Flat && !chunk.validity.block()
                    ? chunk.data.data()
                    : nullptr;
            // Pieces end on a multiple of CAP in the chunk, so every piece
            // after the first starts on a byte boundary.
            for (std::int64_t from = lo; from < hi;) {
                const std::int64_t piece =
                    std::min(hi, (from / CAP + 1) * CAP) - from;
                const std::uint8_t* in = buf;
                if (own != nullptr && (from & 7) == 0)
                    in = own + (from >> 3);
                else
                    block.gather(from, piece, buf, valid);
                const std::int64_t bytes = (piece + 7) / 8;
                const std::int64_t p = starts[i] + from;
                const unsigned shift = static_cast<unsigned>(p & 7);
                std::uint8_t* out = bits.data() + (p >> 3);
                std::int64_t t = 0;
                if (shift == 0) {
                    const std::int64_t whole = piece >> 3;
                    for (; t < whole; ++t) out[t] |= in[t];
                }
                for (; t < bytes; ++t) {
                    std::uint8_t v = in[t];
                    if (t == bytes - 1 && (piece & 7) != 0)
                        v &= static_cast<std::uint8_t>((1u << (piece & 7)) - 1);
                    out[t] |= static_cast<std::uint8_t>(v << shift);
                    // Only a set bit moves into the next byte, and it is a row
                    // of this task, so the byte is this task's too.
                    const auto carry =
                        static_cast<std::uint8_t>(v >> (8 - shift));
                    if (shift != 0 && carry != 0) out[t + 1] |= carry;
                }
                from += piece;
            }
        }
    });
    return mask_to_indices(bits.data(), n, count);
}

dstd::Result<Series> try_mask_index_column(const Series& mask) {
    std::int64_t count = 0;
    DFTRACER_UTILS_TRY(BufferView rows, mask_to_indices(*mask.handle(), count));
    return flat_over(TypeId::Int64, std::move(rows), count);
}

Series mask_index_column(const std::uint8_t* bits, std::int64_t n) {
    return or_end([&]() -> dstd::Result<Series> {
        std::int64_t count = 0;
        DFTRACER_UTILS_TRY(BufferView rows, mask_to_indices(bits, n, count));
        return flat_over(TypeId::Int64, std::move(rows), count);
    });
}

Series mask_index_column(const Series& mask) {
    return or_end([&] { return try_mask_index_column(mask); });
}

dstd::Result<Series> try_filter(const dftu_series& v, const dftu_series& mask) {
    if (mask.type != TypeId::Bool || mask.length != v.length) return Series{};
    std::int64_t count = 0;
    DFTRACER_UTILS_TRY(BufferView rows, mask_to_indices(mask, count));
    return make_selection(v, std::move(rows), count);
}

}  // namespace dftracer::utils::dataframe

dftu_series* dftu_series_filter(const dftu_series* v, const dftu_series* mask) {
    const dftracer::utils::dataframe::EntryName entry_name("filter");
    if (!v || !mask) return nullptr;
    return or_null(dftracer::utils::dataframe::try_filter(*v, *mask));
}

template <class Idx>
static IdxInfo scan_indices(const Idx* idx, std::int64_t n) {
    struct Acc {
        std::int64_t top = -1;
        std::int64_t first = -1;
        std::int64_t last = -1;
        bool neg = false;
        bool sorted = true;
        bool run = true;
    };
    const Acc acc = dftracer::utils::dataframe::parallel_reduce<Acc>(
        n, std::int64_t{1} << 16, Acc{},
        [&](std::int64_t b, std::int64_t e) {
            Acc a;
            if (b >= e) return a;
            // With no negative index, one branch-free pass the compiler
            // vectorizes: the bounds, and the count of steps that fall or
            // skip.
            std::int64_t lo = static_cast<std::int64_t>(idx[b]);
            std::int64_t hi = lo;
            std::int64_t falls = 0;
            std::int64_t skips = 0;
            for (std::int64_t i = b + 1; i < e; ++i) {
                const auto v = static_cast<std::int64_t>(idx[i]);
                const auto p = static_cast<std::int64_t>(idx[i - 1]);
                lo = std::min(lo, v);
                hi = std::max(hi, v);
                falls += v < p;
                // Unsigned, so a negative index cannot overflow the step.
                skips += static_cast<std::uint64_t>(v) -
                             static_cast<std::uint64_t>(p) !=
                         1;
            }
            if (lo >= 0) {
                a.top = hi;
                a.first = static_cast<std::int64_t>(idx[b]);
                a.last = static_cast<std::int64_t>(idx[e - 1]);
                a.sorted = falls == 0;
                a.run = skips == 0;
                return a;
            }
            for (std::int64_t i = b; i < e; ++i) {
                const auto v = static_cast<std::int64_t>(idx[i]);
                a.top = std::max(a.top, v);
                if (v < 0) {
                    a.neg = true;
                    continue;
                }
                if (a.first < 0) a.first = v;
                a.sorted &= v >= a.last;
                a.run &= a.last < 0 || (v > a.last && v - a.last == 1);
                a.last = v;
            }
            return a;
        },
        [](Acc a, Acc b) {
            Acc m{std::max(a.top, b.top), a.first,       b.last, a.neg || b.neg,
                  a.sorted && b.sorted,   a.run && b.run};
            if (a.first < 0) {
                m.first = b.first;
                m.last = b.last;
            } else if (b.first < 0) {
                m.last = a.last;
            } else {
                m.sorted = m.sorted && a.last <= b.first;
                m.run = m.run && b.first > a.last && b.first - a.last == 1;
            }
            return m;
        });
    return IdxInfo{acc.top, acc.neg, acc.sorted,
                   n > 0 && !acc.neg && acc.sorted && acc.run};
}

// Gather `base`'s validity bitmap by `idx`; sets `null_count`. A negative index
// gathers a null (the join OUTER-fill sentinel), so validity is materialized
// when the base has nulls OR any index is negative. Null otherwise.
template <class Idx>
static Result<BufferView> gather_validity(const dftu_series& base,
                                          const Idx* idx, std::int64_t n,
                                          std::int64_t& null_count,
                                          bool has_null_idx) {
    null_count = 0;
    if (!base.validity.block() && !has_null_idx) return BufferView{};
    const std::uint8_t* bm =
        base.validity.block() ? base.validity.data() : nullptr;
    DFTRACER_UTILS_TRY(BufferView out, try_make_bitmap(n));
    std::uint8_t* ob = writable(out);
    // Whole bytes per task (8 rows), so no two tasks write one byte.
    const std::int64_t bytes = (n + 7) / 8;
    null_count = dftracer::utils::dataframe::parallel_reduce<std::int64_t>(
        bytes, std::int64_t{1} << 13, std::int64_t{0},
        [&](std::int64_t b0, std::int64_t b1) {
            std::int64_t nulls = 0;
            for (std::int64_t i = b0 * 8; i < std::min(n, b1 * 8); ++i) {
                const std::int64_t k = idx[i];
                const bool valid =
                    k >= 0 && (!bm || ((bm[k >> 3] >> (k & 7)) & 1));
                if (valid)
                    ob[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
                else
                    ++nulls;
            }
            return nulls;
        },
        [](std::int64_t a, std::int64_t b) { return a + b; });
    if (null_count == 0) return {};
    return out;
}

// String/Binary(/Large): concatenate the selected slices, rebuild offsets at
// the same width as `base` (int32 for String/Binary, int64 for LargeString/
// LargeBinary) - take/gather reproduces the source column reordered, so it
// must not narrow a Large column's offsets.
// Two passes straight into the result's buffers: the lengths become the
// offsets by a prefix sum, then every slice is copied into its exact place,
// so the copy fans out over disjoint ranges and nothing is appended and
// moved again.
// `Off` is the output offset width and `BOff` the base's. A narrow base whose
// gathered bytes pass INT32_MAX gathers again with `Off` int64 into a
// LargeString/LargeBinary column, so the offsets never wrap; the narrow gather
// is then an invalid Series.
template <class Off, class BOff, class Idx>
static Result<Series> gather_varwidth_w(const dftu_series& base, const Idx* idx,
                                        std::int64_t n, const IdxInfo& info) {
    const BOff* boff =
        reinterpret_cast<const BOff*>(offsets_of<BOff>(base).data());
    const char* bdata = reinterpret_cast<const char*>(base.data.data());

    Series made = flat_like(base, n);
    dftu_series* const out = made.handle();
    if (sizeof(Off) > sizeof(BOff))
        out->type = base.type == TypeId::String ? TypeId::LargeString
                                                : TypeId::LargeBinary;
    DFTRACER_UTILS_TRY(
        offsets_of<Off>(*out),
        try_make_buffer((static_cast<std::size_t>(n) + 1) * sizeof(Off)));
    Off* off = reinterpret_cast<Off*>(writable(offsets_of<Off>(*out)));
    constexpr std::int64_t GRAIN = std::int64_t{1} << 15;

    // A run of consecutive rows (a slice, a filter that kept a block) is one
    // rebased offset copy and one data block copy.
    bool contiguous = n > 0 && idx[0] >= 0;
    for (std::int64_t i = 1; contiguous && i < n; ++i)
        contiguous = idx[i] == idx[i - 1] + 1;
    if (contiguous) {
        const BOff first = boff[idx[0]];
        const std::size_t total =
            static_cast<std::size_t>(boff[idx[0] + n] - first);
        dftracer::utils::dataframe::parallel_for(
            n + 1, GRAIN, [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t i = b; i < e; ++i)
                    off[i] = static_cast<Off>(boff[idx[0] + i] - first);
            });
        DFTRACER_UTILS_TRY(out->data, try_make_buffer(total));
        if (total) std::memcpy(writable(out->data), bdata + first, total);
        DFTRACER_UTILS_TRY(
            out->validity,
            gather_validity(base, idx, n, out->null_count, info.has_neg));
        return made;
    }
    // Two passes over task ranges: each task sums its bytes, a scan over the
    // tasks places them, then each task writes its offsets and copies its
    // slices. A short slice copies 16 bytes at once when the source holds
    // them and they stay in the task's own bytes, where its next slices go.
    // Rows read ahead, so the offset and byte misses of a random take
    // overlap instead of following one another.
    constexpr std::int64_t PREFETCH = 16;
    const std::int64_t tasks = (n + GRAIN - 1) / GRAIN;
    DFTRACER_UTILS_TRY(auto starts,
                       Scratch<std::int64_t>::try_make(
                           static_cast<std::size_t>(tasks) + 1, 0));
    dftracer::utils::dataframe::parallel_for(
        n, GRAIN, [&](std::int64_t b, std::int64_t e) {
            std::int64_t bytes = 0;
            for (std::int64_t i = b; i < e; ++i) {
                if (i + PREFETCH < e && idx[i + PREFETCH] >= 0)
                    dftracer::utils::dstd::bits::prefetch_read(
                        boff + idx[i + PREFETCH]);
                const std::int64_t k = idx[i];
                if (k >= 0)
                    bytes += static_cast<std::int64_t>(boff[k + 1] - boff[k]);
            }
            starts[static_cast<std::size_t>(b / GRAIN) + 1] = bytes;
        });
    for (std::size_t t = 1; t < starts.size(); ++t) starts[t] += starts[t - 1];
    const std::int64_t whole = starts[static_cast<std::size_t>(tasks)];
    if (whole > static_cast<std::int64_t>(std::numeric_limits<Off>::max()))
        return Series{};
    const auto total = static_cast<std::size_t>(whole);
    off[n] = static_cast<Off>(whole);
    DFTRACER_UTILS_TRY(out->data, try_make_buffer(total));
    char* dst = reinterpret_cast<char*>(writable(out->data));
    const std::size_t src_bytes = base.data.size();
    constexpr std::size_t WIDE = 16;
    dftracer::utils::dataframe::parallel_for(
        n, GRAIN, [&](std::int64_t b, std::int64_t e) {
            const auto t = static_cast<std::size_t>(b / GRAIN);
            auto at = static_cast<std::size_t>(starts[t]);
            const auto task_end = static_cast<std::size_t>(starts[t + 1]);
            for (std::int64_t i = b; i < e; ++i) {
                if (i + 2 * PREFETCH < e && idx[i + 2 * PREFETCH] >= 0)
                    dftracer::utils::dstd::bits::prefetch_read(
                        boff + idx[i + 2 * PREFETCH]);
                if (i + PREFETCH < e && idx[i + PREFETCH] >= 0)
                    dftracer::utils::dstd::bits::prefetch_read(
                        bdata + boff[idx[i + PREFETCH]]);
                off[i] = static_cast<Off>(at);
                const std::int64_t k = idx[i];
                if (k < 0) continue;  // negative = null: an empty slice
                const auto from = static_cast<std::size_t>(boff[k]);
                const auto len =
                    static_cast<std::size_t>(boff[k + 1] - boff[k]);
                if (len <= WIDE && at + WIDE <= task_end &&
                    from + WIDE <= src_bytes) {
                    std::uint64_t w[2];
                    std::memcpy(&w[0], bdata + from, 8);
                    std::memcpy(&w[1], bdata + from + 8, 8);
                    std::memcpy(dst + at, &w[0], 8);
                    std::memcpy(dst + at + 8, &w[1], 8);
                } else if (len)
                    std::memcpy(dst + at, bdata + from, len);
                at += len;
            }
        });
    DFTRACER_UTILS_TRY(
        out->validity,
        gather_validity(base, idx, n, out->null_count, info.has_neg));
    return made;
}

template <class Idx>
static Result<Series> gather_varwidth(const dftu_series& base, const Idx* idx,
                                      std::int64_t n, const IdxInfo& info) {
    if (is_wide_offset_type(base.type))
        return gather_varwidth_w<std::int64_t, std::int64_t, Idx>(base, idx, n,
                                                                  info);
    DFTRACER_UTILS_TRY(Series out,
                       (gather_varwidth_w<std::int32_t, std::int32_t, Idx>(
                           base, idx, n, info)));
    if (out.valid()) return out;
    return gather_varwidth_w<std::int64_t, std::int32_t, Idx>(base, idx, n,
                                                              info);
}

// VIEW: copy the selected 16-byte views and share the data buffers. A
// negative index gathers an all-zero view (null).
template <class Idx>
static Result<Series> gather_view(const dftu_series& base, const Idx* idx,
                                  std::int64_t n, const IdxInfo& info) {
    constexpr std::size_t VIEW_BYTES = 16;
    Series made = flat_like(base, n);
    dftu_series* const out = made.handle();
    out->encoding = Encoding::View;
    out->blobs = base.blobs;
    DFTRACER_UTILS_TRY(
        out->data, try_make_buffer(static_cast<std::size_t>(n) * VIEW_BYTES));
    const std::uint8_t* src = base.data.data();
    std::uint8_t* dst = writable(out->data);
    dftracer::utils::dataframe::parallel_for(
        n, std::int64_t{1} << 15, [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t i = b; i < e; ++i) {
                std::uint8_t* d =
                    dst + static_cast<std::size_t>(i) * VIEW_BYTES;
                if (idx[i] < 0)
                    std::memset(d, 0, VIEW_BYTES);
                else
                    std::memcpy(
                        d, src + static_cast<std::size_t>(idx[i]) * VIEW_BYTES,
                        VIEW_BYTES);
            }
        });
    DFTRACER_UTILS_TRY(
        out->validity,
        gather_validity(base, idx, n, out->null_count, info.has_neg));
    return made;
}

// Struct: gather every field column by the same row indices.
template <class Idx>
static Result<Series> gather_struct(const dftu_series& base, const Idx* idx,
                                    std::int64_t n, const IdxInfo& info) {
    Series made{new dftu_series()};
    dftu_series* const out = made.handle();
    out->type = TypeId::Struct;
    out->encoding = Encoding::Flat;
    out->length = n;
    out->nested.reserve(base.num_fields());
    for (std::size_t i = 0; i < base.num_fields(); ++i) {
        DFTRACER_UTILS_TRY(
            Series field, gather_column(*base.nested[i].series, idx, n, &info));
        out->nested.push_back(
            {adopt_series(field.release()), base.nested[i].name});
    }
    DFTRACER_UTILS_TRY(
        out->validity,
        gather_validity(base, idx, n, out->null_count, info.has_neg));
    return made;
}

// List(/LargeList): expand the selected rows to child-row indices (each row's
// sublist), gather the child by them, and rebuild per-row offsets at the same
// width as `base`.
template <class Off, class Idx>
static Result<Series> gather_list_w(const dftu_series& base, const Idx* idx,
                                    std::int64_t n, const IdxInfo& info) {
    const Off* boff =
        reinterpret_cast<const Off*>(offsets_of<Off>(base).data());
    std::size_t children = 0;
    for (std::int64_t i = 0; i < n; ++i)
        if (idx[i] >= 0 && boff[idx[i] + 1] > boff[idx[i]])
            children += static_cast<std::size_t>(boff[idx[i] + 1]) -
                        static_cast<std::size_t>(boff[idx[i]]);
    if (children > static_cast<std::size_t>(std::numeric_limits<Off>::max()))
        return dftracer::utils::dataframe::invalid_argument<
            "the rows hold {} list items, more than the offsets address">(
            children);
    DFTRACER_UTILS_TRY(auto child_idx,
                       Scratch<std::int64_t>::try_make(children));
    Series made = flat_like(base, n);
    dftu_series* const out = made.handle();
    DFTRACER_UTILS_TRY(
        offsets_of<Off>(*out),
        try_make_buffer((static_cast<std::size_t>(n) + 1) * sizeof(Off)));
    Off* const offsets =
        reinterpret_cast<Off*>(writable(offsets_of<Off>(*out)));
    offsets[0] = 0;
    std::size_t k = 0;
    for (std::int64_t i = 0; i < n; ++i) {
        const std::int64_t r = idx[i];
        if (r >= 0)  // negative = null: an empty sublist
            for (Off j = boff[r]; j < boff[r + 1]; ++j) child_idx[k++] = j;
        offsets[i + 1] = static_cast<Off>(k);
    }
    DFTRACER_UTILS_TRY(Series child,
                       gather_column(*base.child(), child_idx.data(),
                                     static_cast<std::int64_t>(children)));
    out->set_child(adopt_series(child.release()));
    DFTRACER_UTILS_TRY(
        out->validity,
        gather_validity(base, idx, n, out->null_count, info.has_neg));
    return made;
}

template <class Idx>
static Result<Series> gather_list(const dftu_series& base, const Idx* idx,
                                  std::int64_t n, const IdxInfo& info) {
    return is_wide_offset_type(base.type)
               ? gather_list_w<std::int64_t, Idx>(base, idx, n, info)
               : gather_list_w<std::int32_t, Idx>(base, idx, n, info);
}

// FixedSizeList: row r is child rows [r * size, (r + 1) * size); a null row
// (a negative index) gathers `size` null child rows, so the child keeps its
// length of n * size.
template <class Idx>
static Result<Series> gather_fixed_list(const dftu_series& base, const Idx* idx,
                                        std::int64_t n, const IdxInfo& info) {
    const std::int64_t size = base.fixed_size();
    if (!base.child() || size < 0) return Series{};
    DFTRACER_UTILS_TRY(auto child_idx, Scratch<std::int64_t>::try_make(mul_sat(
                                           static_cast<std::size_t>(n),
                                           static_cast<std::size_t>(size))));
    for (std::int64_t i = 0; i < n; ++i)
        for (std::int64_t j = 0; j < size; ++j)
            child_idx[static_cast<std::size_t>(i * size + j)] =
                idx[i] >= 0 ? static_cast<std::int64_t>(idx[i]) * size + j : -1;
    DFTRACER_UTILS_TRY(
        Series child, gather_column(*base.child(), child_idx.data(), n * size));
    if (!child.valid()) return Series{};
    Series made = flat_like(base, n);
    dftu_series* const out = made.handle();
    out->set_child(adopt_series(child.release()));
    DFTRACER_UTILS_TRY(
        out->validity,
        gather_validity(base, idx, n, out->null_count, info.has_neg));
    return made;
}

// Bool: bit-packed, so a row is a bit, not a byte. A negative index gathers a
// cleared (masked) bit.
template <class Idx>
static Result<Series> gather_bool(const dftu_series& base, const Idx* idx,
                                  std::int64_t n, const IdxInfo& info) {
    Series made = flat_like(base, n);
    dftu_series* const out = made.handle();
    DFTRACER_UTILS_TRY(out->data, try_make_bitmap(n));
    const std::uint8_t* src = base.data.data();
    std::uint8_t* dst = writable(out->data);
    for (std::int64_t i = 0; i < n; ++i) {
        const std::int64_t k = idx[i];
        if (k >= 0 && ((src[k >> 3] >> (k & 7)) & 1))
            dst[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
    DFTRACER_UTILS_TRY(
        out->validity,
        gather_validity(base, idx, n, out->null_count, info.has_neg));
    return made;
}

// Gather `n` rows of a CONSTANT `v` into a FLAT column: its one value, or a
// null for a negative index or a null row of `v`.
template <class Idx>
static Result<Series> gather_constant(const dftu_series& v, const Idx* idx,
                                      std::int64_t n) {
    DFTRACER_UTILS_TRY(
        auto at, Scratch<std::int64_t>::try_make(static_cast<std::size_t>(n)));
    for (std::int64_t i = 0; i < n; ++i)
        at[static_cast<std::size_t>(i)] =
            idx[i] >= 0 && !dftracer::utils::dataframe::cell_is_null(&v, idx[i])
                ? 0
                : -1;
    const dftu_series one = dftracer::utils::dataframe::constant_row(v);
    return gather_column(one, at.data(), n);
}

// The chunks of a CHUNKED column joined into one column: FLAT, or for text the
// view or dictionary layout concat gives. Invalid when they do not join.
static Result<Series> rechunk(const dftu_series& v) {
    Result<Series> joined =
        dftracer::utils::dataframe::join_chunks(Series{dftu_series_share(&v)});
    if (joined ||
        joined.error().is(dftracer::utils::dstd::Condition::OutOfMemory))
        return joined;
    return Series{};
}

// Non-decreasing indices over a CHUNKED column: each chunk gathers its own run
// of them, and the pieces are the chunks of the result (the piece itself when
// there is one). A negative index (a null row) stays in the run it follows.
// Invalid when the pieces' types differ, so the caller joins and gathers.
template <class Idx>
static Result<Series> gather_chunked_runs(const dftu_series& base,
                                          const Idx* idx, std::int64_t n,
                                          const IdxInfo& info) {
    const auto* starts =
        reinterpret_cast<const std::int64_t*>(base.data.data());
    const std::size_t chunks = base.nested.size();
    struct Run {
        std::int64_t begin, end, top;
        std::size_t chunk;
    };
    dftracer::utils::dstd::Vector<Run> runs;
    if (!info.has_neg) {
        // Sorted with no null slot: a binary search per chunk start finds
        // the runs, not a pass over every index.
        std::int64_t begin = 0;
        for (std::size_t k = 0; k < chunks && begin < n; ++k) {
            const std::int64_t end = static_cast<std::int64_t>(
                std::lower_bound(idx + begin, idx + n, starts[k + 1],
                                 [](Idx a, std::int64_t b) {
                                     return static_cast<std::int64_t>(a) < b;
                                 }) -
                idx);
            if (end > begin)
                runs.push_back(
                    {begin, end, static_cast<std::int64_t>(idx[end - 1]), k});
            begin = end;
        }
    } else {
        std::size_t k = 0;
        std::int64_t begin = 0;
        std::int64_t top = -1;
        for (std::int64_t i = 0; i < n; ++i) {
            const std::int64_t v = idx[i];
            if (v < 0) continue;
            if (v >= starts[k + 1]) {
                if (i > begin) runs.push_back({begin, i, top, k});
                begin = i;
                top = -1;
                while (k + 1 < chunks && v >= starts[k + 1]) ++k;
            }
            top = v;
        }
        if (n > begin) runs.push_back({begin, n, top, k});
    }
    if (runs.empty()) return Series{};
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::SharedPtr<dftu_series>>
        pieces(runs.size());
    // One run at a time, so each gather and each index shift spreads over
    // every thread; a frame has few chunks.
    Scratch<Idx> local;
    for (std::size_t r = 0; r < runs.size(); ++r) {
        const Run& run = runs[r];
        const std::int64_t shift = starts[run.chunk];
        const Idx* at = idx + run.begin;
        if (shift != 0) {
            const auto rows = static_cast<std::size_t>(run.end - run.begin);
            if (local.size() < rows) {
                local.reset();
                DFTRACER_UTILS_TRY(local, Scratch<Idx>::try_make(rows));
            }
            dftracer::utils::dataframe::parallel_for(
                run.end - run.begin, std::int64_t{1} << 15,
                [&](std::int64_t b, std::int64_t e) {
                    for (std::int64_t i = b; i < e; ++i) {
                        const Idx v = idx[run.begin + i];
                        local[static_cast<std::size_t>(i)] =
                            v < 0 ? v : static_cast<Idx>(v - shift);
                    }
                });
            at = local.data();
        }
        const IdxInfo run_info{run.top < 0 ? -1 : run.top - shift, info.has_neg,
                               true};
        DFTRACER_UTILS_TRY(Series piece,
                           gather_column(*base.nested[run.chunk].series, at,
                                         run.end - run.begin, &run_info));
        if (!piece.valid()) return Series{};
        pieces[r] = adopt_series(piece.release());
    }
    for (const auto& p : pieces)
        if (p->type != pieces.front()->type) return Series{};
    if (pieces.size() == 1) return Series{new dftu_series(*pieces.front())};
    return Series{dftracer::utils::dataframe::make_chunked(std::move(pieces))};
}

// The chunk holding a row of a CHUNKED column: a table keyed by the high bits
// of the row names a chunk at or before it, and a short forward walk lands on
// it (no binary search per row).
class ChunkLocator {
   public:
    explicit ChunkLocator(const dftu_series& base)
        : starts_(reinterpret_cast<const std::int64_t*>(base.data.data())) {
        const std::size_t chunks = base.nested.size();
        while ((starts_[chunks] >> shift_) >
               static_cast<std::int64_t>(chunks) * 4)
            ++shift_;
        first_.resize(static_cast<std::size_t>(starts_[chunks] >> shift_) + 1);
        for (std::size_t b = 0, c = 0; b < first_.size(); ++b) {
            while (c + 1 < chunks &&
                   starts_[c + 1] <= static_cast<std::int64_t>(b << shift_))
                ++c;
            first_[b] = static_cast<std::uint32_t>(c);
        }
    }
    std::int64_t locate(std::int64_t v, std::size_t& c) const {
        c = first_[static_cast<std::size_t>(v >> shift_)];
        while (v >= starts_[c + 1]) ++c;
        return v - starts_[c];
    }

   private:
    const std::int64_t* starts_;
    int shift_ = 0;
    dftracer::utils::dstd::Vector<std::uint32_t> first_;
};

// Any indices over a CHUNKED String or Binary column whose chunks are FLAT
// (int32 offsets), VIEW, or DICTIONARY over either: a VIEW column whose views
// point into the chunks' own buffers, so no string bytes are copied. Invalid
// for any other layout.
// `at(i)` is the source row of output row i, or a negative value for null.
template <class At>
static Result<Series> gather_chunked_text(const dftu_series& base, At at,
                                          std::int64_t n) {
    constexpr std::size_t VIEW_BYTES = 16;
    constexpr std::int32_t VIEW_INLINE = 12;
    if (base.type != TypeId::String && base.type != TypeId::Binary)
        return Series{};
    struct Src {
        const dftu_series* chunk = nullptr;
        const dftu_series* text = nullptr;
        const std::int32_t* codes = nullptr;
        std::int32_t blob_base = 0;
    };
    const std::size_t chunks = base.nested.size();
    // All-dictionary chunks join into one dictionary whose gather moves only
    // the int32 codes, which is cheaper than writing 16-byte views.
    bool all_dictionary = true;
    for (const dftu_nested& c : base.nested)
        all_dictionary &= c.series->encoding == Encoding::Dictionary;
    if (all_dictionary) return Series{};
    dftracer::utils::dstd::Vector<Src> srcs(chunks);
    auto blobs = dftracer::utils::dstd::make_shared<
        dftracer::utils::dstd::Vector<BufferView>>();
    for (std::size_t c = 0; c < chunks; ++c) {
        Src& src = srcs[c];
        src.chunk = base.nested[c].series.get();
        src.text = src.chunk;
        if (src.chunk->encoding == Encoding::Dictionary) {
            if (!src.chunk->child() || !src.chunk->data.block())
                return Series{};
            src.codes =
                reinterpret_cast<const std::int32_t*>(src.chunk->data.data());
            src.text = src.chunk->child().get();
        }
        const dftu_series& t = *src.text;
        src.blob_base = static_cast<std::int32_t>(blobs->size());
        if (t.encoding == Encoding::Flat) {
            if (!t.offsets.block() || t.wide_offsets()) return Series{};
            BufferView bytes = t.data;
            if (!bytes.block()) {
                DFTRACER_UTILS_TRY(bytes, try_make_buffer(0));
            }
            blobs->push_back(std::move(bytes));
        } else if (t.encoding == Encoding::View) {
            if (!t.data.block()) return Series{};
            if (t.blobs)
                for (const auto& b : *t.blobs) blobs->push_back(b);
        } else {
            return Series{};
        }
        if (blobs->size() >
            static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()))
            return Series{};
    }
    const ChunkLocator locator(base);
    Series made = flat_like(base, n);
    dftu_series* const out = made.handle();
    out->encoding = Encoding::View;
    out->blobs = std::move(blobs);
    DFTRACER_UTILS_TRY(
        out->data, try_make_buffer(static_cast<std::size_t>(n) * VIEW_BYTES));
    DFTRACER_UTILS_TRY(BufferView valid,
                       try_make_buffer(static_cast<std::size_t>((n + 7) / 8)));
    std::uint8_t* dst = writable(out->data);
    std::uint8_t* vbits = writable(valid);
    constexpr std::int64_t BLOCK = std::int64_t{1} << 13;
    const std::int64_t blocks = (n + BLOCK - 1) / BLOCK;
    DFTRACER_UTILS_TRY(auto nulls, Scratch<std::int64_t>::try_make(
                                       static_cast<std::size_t>(blocks), 0));
    auto is_null = [](const dftu_series& c, std::int64_t r) {
        return c.validity.block() &&
               !((c.validity.data()[r >> 3] >> (r & 7)) & 1);
    };
    dftracer::utils::dataframe::parallel_for(
        blocks, 1, [&](std::int64_t bb, std::int64_t be) {
            for (std::int64_t blk = bb; blk < be; ++blk) {
                const std::int64_t lo = blk * BLOCK;
                const std::int64_t hi = std::min(n, lo + BLOCK);
                std::memset(vbits + (lo >> 3), 0,
                            static_cast<std::size_t>((hi - lo + 7) / 8));
                std::int64_t blk_nulls = 0;
                std::size_t c = 0;
                for (std::int64_t i = lo; i < hi; ++i) {
                    std::uint8_t* d =
                        dst + static_cast<std::size_t>(i) * VIEW_BYTES;
                    std::memset(d, 0, VIEW_BYTES);
                    const std::int64_t v = static_cast<std::int64_t>(at(i));
                    bool present = v >= 0;
                    if (present) {
                        std::int64_t r = locator.locate(v, c);
                        const Src& src = srcs[c];
                        if (is_null(*src.chunk, r)) {
                            present = false;
                        } else {
                            if (src.codes) r = src.codes[r];
                            const dftu_series& t = *src.text;
                            if (r < 0 || is_null(t, r)) {
                                present = false;
                            } else if (t.encoding == Encoding::View) {
                                std::memcpy(d,
                                            t.data.data() +
                                                static_cast<std::size_t>(r) *
                                                    VIEW_BYTES,
                                            VIEW_BYTES);
                                const auto decoded = decode_view<false>(d);
                                if (decoded.size > VIEW_INLINE) {
                                    const std::int32_t index =
                                        decoded.buffer_index + src.blob_base;
                                    std::memcpy(d + 8, &index, sizeof(index));
                                }
                            } else {
                                const auto* off =
                                    reinterpret_cast<const std::int32_t*>(
                                        t.offsets.data());
                                const std::int32_t size = off[r + 1] - off[r];
                                const char* bytes =
                                    t.data.block()
                                        ? reinterpret_cast<const char*>(
                                              t.data.data()) +
                                              off[r]
                                        : nullptr;
                                std::memcpy(d, &size, sizeof(size));
                                if (size <= VIEW_INLINE) {
                                    if (size > 0)
                                        std::memcpy(
                                            d + 4, bytes,
                                            static_cast<std::size_t>(size));
                                } else {
                                    std::memcpy(d + 4, bytes, 4);
                                    std::memcpy(d + 8, &src.blob_base, 4);
                                    std::memcpy(d + 12, &off[r], 4);
                                }
                            }
                        }
                    }
                    if (present)
                        vbits[i >> 3] |=
                            static_cast<std::uint8_t>(1u << (i & 7));
                    else
                        ++blk_nulls;
                }
                nulls[static_cast<std::size_t>(blk)] = blk_nulls;
            }
        });
    for (std::size_t k = 0; k < nulls.size(); ++k) out->null_count += nulls[k];
    if (out->null_count > 0) out->validity = std::move(valid);
    return made;
}

// Any indices over a CHUNKED column of FLAT fixed-width chunks: one FLAT
// column read through the chunk lookup, with no join of the chunks. Invalid
// for any other layout.
template <class Idx>
static Result<Series> gather_chunked_lookup(const dftu_series& base,
                                            const Idx* idx, std::int64_t n,
                                            const IdxInfo& info) {
    // Past a quarter of the rows, joining the chunks and gathering once is
    // faster than a chunk lookup per row.
    if (n >= base.length / 4) return Series{};
    const TypeId kind = narrow_varwidth_type(base.type);
    if (kind == TypeId::String || kind == TypeId::Binary ||
        base.type == TypeId::Struct || kind == TypeId::List ||
        base.type == TypeId::Bool)
        return Series{};
    const std::size_t width =
        byte_width(base.type, base.fixed_size()).value_or(0);
    if (width == 0) return Series{};
    const std::size_t chunks = base.nested.size();
    dftracer::utils::dstd::Vector<const std::uint8_t*> data(chunks);
    dftracer::utils::dstd::Vector<const std::uint8_t*> bitmaps(chunks);
    bool any_validity = false;
    for (std::size_t c = 0; c < chunks; ++c) {
        const dftu_series& chunk = *base.nested[c].series;
        if (chunk.encoding != Encoding::Flat || !chunk.data.block())
            return Series{};
        data[c] = chunk.data.data();
        bitmaps[c] = chunk.validity.block() ? chunk.validity.data() : nullptr;
        any_validity |= static_cast<bool>(chunk.validity.block());
    }
    const ChunkLocator locator(base);
    auto locate = [&](std::int64_t v, std::size_t& c) {
        return locator.locate(v, c);
    };

    Series made = flat_like(base, n);
    dftu_series* const out = made.handle();
    DFTRACER_UTILS_TRY(out->data, try_make_buffer(mul_sat(
                                      static_cast<std::size_t>(n), width)));
    std::uint8_t* dst = writable(out->data);
    constexpr std::int64_t GRAIN = std::int64_t{1} << 16;
    auto read_as = [&](auto tag) {
        using T = decltype(tag);
        T* d = reinterpret_cast<T*>(dst);
        dftracer::utils::dataframe::parallel_for(
            n, GRAIN, [&](std::int64_t b, std::int64_t e) {
                std::size_t c = 0;
                for (std::int64_t i = b; i < e; ++i) {
                    const std::int64_t v = idx[i];
                    if (v < 0) {
                        d[i] = T{};
                        continue;
                    }
                    const std::int64_t row = locate(v, c);
                    T cell;
                    std::memcpy(&cell, data[c] + row * sizeof(T), sizeof(T));
                    d[i] = cell;
                }
            });
    };
    if (width == 8) {
        read_as(std::uint64_t{});
    } else if (width == 4) {
        read_as(std::uint32_t{});
    } else {
        dftracer::utils::dataframe::parallel_for(
            n, GRAIN, [&](std::int64_t b, std::int64_t e) {
                std::size_t c = 0;
                for (std::int64_t i = b; i < e; ++i) {
                    std::uint8_t* cell =
                        dst + static_cast<std::size_t>(i) * width;
                    const std::int64_t v = idx[i];
                    if (v < 0) {
                        std::memset(cell, 0, width);
                        continue;
                    }
                    const std::int64_t row = locate(v, c);
                    std::memcpy(cell,
                                data[c] + static_cast<std::size_t>(row) * width,
                                width);
                }
            });
    }
    if (!any_validity && !info.has_neg) return made;
    DFTRACER_UTILS_TRY(BufferView valid, try_make_bitmap(n));
    std::uint8_t* ob = writable(valid);
    const std::int64_t bytes = (n + 7) / 8;
    out->null_count = dftracer::utils::dataframe::parallel_reduce<std::int64_t>(
        bytes, std::int64_t{1} << 13, std::int64_t{0},
        [&](std::int64_t b0, std::int64_t b1) {
            std::int64_t nulls = 0;
            std::size_t c = 0;
            for (std::int64_t i = b0 * 8; i < std::min(n, b1 * 8); ++i) {
                bool is_valid = idx[i] >= 0;
                if (is_valid) {
                    const std::int64_t local = locate(idx[i], c);
                    is_valid = !bitmaps[c] ||
                               ((bitmaps[c][local >> 3] >> (local & 7)) & 1);
                }
                if (is_valid)
                    ob[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
                else
                    ++nulls;
            }
            return nulls;
        },
        [](std::int64_t a, std::int64_t b) { return a + b; });
    if (out->null_count > 0) out->validity = std::move(valid);
    return made;
}

// Gather `n` rows of a FLAT `base` at row indices `idx`, recursively for nested
// types. Propagates validity. Invalid for a base with no gatherable buffer and
// for an index past its end.
template <class Idx>
static Result<Series> gather_column(const dftu_series& base, const Idx* idx,
                                    std::int64_t n, const IdxInfo* known) {
    // A negative index is the null sentinel; past the end is a caller error,
    // not a read of whatever lies there.
    const IdxInfo info = known ? *known : scan_indices(idx, n);
    if (info.top >= base.length) return Series{};
    // The identity gather (every row, in order: a join whose left side all
    // matched, a filter that kept everything) is the column itself.
    if (n == base.length && n > 0 && idx[0] == 0 && idx[n - 1] == n - 1) {
        bool identity = true;
        for (std::int64_t i = 1; identity && i < n; ++i) identity = idx[i] == i;
        if (identity) return Series{dftu_series_share(&base)};
    }
    if (base.is_chunked()) {
        if (n == 0)
            return gather_column(*base.nested.front().series, idx, 0, &info);
        Series out;
        if (info.sorted) {
            DFTRACER_UTILS_TRY(out, gather_chunked_runs(base, idx, n, info));
        } else {
            DFTRACER_UTILS_TRY(
                out, gather_chunked_text(
                         base, [idx](std::int64_t i) { return idx[i]; }, n));
            if (!out.valid()) {
                DFTRACER_UTILS_TRY(out,
                                   gather_chunked_lookup(base, idx, n, info));
            }
        }
        if (out.valid()) return out;
        DFTRACER_UTILS_TRY(const Series one, rechunk(base));
        if (!one.valid()) return Series{};
        return gather_column(*one.handle(), idx, n, &info);
    }
    if (base.encoding == Encoding::Constant)
        return gather_constant(base, idx, n);
    if (base.encoding == Encoding::Selection && base.child()) {
        DFTRACER_UTILS_TRY(const BufferView resolved,
                           resolve_through(base, idx, n));
        return gather_column(
            *base.child(),
            reinterpret_cast<const std::int64_t*>(resolved.data()), n);
    }
    if (base.encoding == Encoding::Dictionary && base.child()) {
        dftu_series codes;
        codes.type = TypeId::Int32;
        codes.encoding = Encoding::Flat;
        codes.length = base.length;
        codes.null_count = base.null_count;
        codes.data = base.data;
        codes.validity = base.validity;
        DFTRACER_UTILS_TRY(Series made, gather_column(codes, idx, n, &info));
        if (!made.valid()) return Series{};
        dftu_series* const out = made.handle();
        dftracer::utils::dataframe::adopt_type_from(*out, base);
        out->encoding = Encoding::Dictionary;
        out->set_child(base.child());
        return made;
    }
    if (base.encoding == Encoding::View) return gather_view(base, idx, n, info);
    const TypeId base_kind = narrow_varwidth_type(base.type);
    if (base_kind == TypeId::String || base_kind == TypeId::Binary)
        return gather_varwidth(base, idx, n, info);
    if (base.type == TypeId::Struct) return gather_struct(base, idx, n, info);
    if (base_kind == TypeId::List || base.type == TypeId::Map)
        return gather_list(base, idx, n, info);
    if (base.type == TypeId::FixedSizeList)
        return gather_fixed_list(base, idx, n, info);
    if (base.type == TypeId::Bool) return gather_bool(base, idx, n, info);

    const auto known_width = byte_width(base.type, base.fixed_size());
    if (!known_width) return Series{};
    const std::size_t width = *known_width;

    Series made = flat_like(base, n);
    dftu_series* const out = made.handle();
    DFTRACER_UTILS_TRY(out->data, try_make_buffer(mul_sat(
                                      static_cast<std::size_t>(n), width)));
    const std::uint8_t* src = base.data.data();
    std::uint8_t* dst = writable(out->data);

    // Contiguous ascending indices (head/tail/slice, and any filter that keeps
    // a run of rows) collapse to a single block copy. The check short-circuits
    // on the first gap, so random indices pay only O(1) before falling through.
    bool contiguous = n > 0 && idx[0] >= 0;
    for (std::int64_t i = 1; contiguous && i < n; ++i)
        contiguous = idx[i] == idx[i - 1] + 1;
    if (width == 0) {
        // A column of cells of no bytes can have no buffer to read.
    } else if (contiguous && idx[n - 1] < base.length) {
        std::memcpy(dst, src + static_cast<std::size_t>(idx[0]) * width,
                    static_cast<std::size_t>(n) * width);
    } else {
        // Random gather: disjoint output slices, read-only source. Latency-
        // bound (random reads), so fanning out hides the misses. Runs serial
        // below the grain (the seam's dispatch guards small n).
        // The 8- and 4-byte widths (every Int64 / Float64 / Int32 column)
        // gather as typed loads and stores; the rest copies `width` bytes.
        auto gather_as = [&](auto tag) {
            using T = decltype(tag);
            const T* s = reinterpret_cast<const T*>(src);
            T* d = reinterpret_cast<T*>(dst);
            dftracer::utils::dataframe::parallel_for(
                n, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
                    for (std::int64_t i = b; i < e; ++i) {
                        if (i + 16 < e && idx[i + 16] >= 0)
                            dftracer::utils::dstd::bits::prefetch_read(
                                s + idx[i + 16]);
                        d[i] = idx[i] < 0 ? T{} : s[idx[i]];
                    }
                });
        };
        if (width == 8) {
            gather_as(std::uint64_t{});
        } else if (width == 4) {
            gather_as(std::uint32_t{});
        } else {
            dftracer::utils::dataframe::parallel_for(
                n, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
                    for (std::int64_t i = b; i < e; ++i) {
                        if (idx[i] < 0)  // negative = null: zero the cell
                            std::memset(
                                dst + static_cast<std::size_t>(i) * width, 0,
                                width);
                        else
                            std::memcpy(
                                dst + static_cast<std::size_t>(i) * width,
                                src + static_cast<std::size_t>(idx[i]) * width,
                                width);
                    }
                });
        }
    }
    DFTRACER_UTILS_TRY(
        out->validity,
        gather_validity(base, idx, n, out->null_count, info.has_neg));
    return made;
}

namespace {

// `v` as a FLAT column of offsets, 64-bit when `wide_type` is a Large type or
// the bytes need them. With `rows`, only the `count` rows of `v` at `rows`
// (of a `v` with no validity), in their order; a `v` with validity is invalid.
Result<Series> materialize_view(const dftu_series& v, TypeId wide_type,
                                const std::int64_t* rows = nullptr,
                                std::int64_t count = -1) {
    constexpr std::size_t VIEW_BYTES = 16;
    constexpr std::int32_t INLINE_BYTES = 12;
    if (count >= 0 && v.validity.block()) return Series{};
    const std::int64_t n = count >= 0 ? count : v.length;
    const std::uint8_t* views = v.data.data();
    auto row = [&](std::int64_t i) { return rows ? rows[i] : i; };
    auto size_of = [&](std::int64_t i) {
        std::int32_t size;
        std::memcpy(&size,
                    views + static_cast<std::size_t>(row(i)) * VIEW_BYTES,
                    sizeof(size));
        return size;
    };
    auto valid = [&](std::int64_t i) {
        return !v.validity.block() ||
               ((v.validity.data()[i >> 3] >> (i & 7)) & 1);
    };
    // Bytes per block in parallel, a prefix over the blocks, then each block
    // copies its rows from its own start.
    constexpr std::int64_t BLOCK = std::int64_t{1} << 15;
    const std::int64_t blocks = (n + BLOCK - 1) / BLOCK;
    DFTRACER_UTILS_TRY(auto start,
                       Scratch<std::uint64_t>::try_make(
                           static_cast<std::size_t>(blocks) + 1, 0));
    dftracer::utils::dataframe::parallel_for(
        blocks, 1, [&](std::int64_t bb, std::int64_t be) {
            for (std::int64_t blk = bb; blk < be; ++blk) {
                std::uint64_t sum = 0;
                const std::int64_t hi = std::min(n, (blk + 1) * BLOCK);
                for (std::int64_t i = blk * BLOCK; i < hi; ++i)
                    if (valid(i)) sum += static_cast<std::uint32_t>(size_of(i));
                start[static_cast<std::size_t>(blk) + 1] = sum;
            }
        });
    for (std::size_t b = 1; b < start.size(); ++b) start[b] += start[b - 1];
    const std::uint64_t total = start[static_cast<std::size_t>(blocks)];
    const bool wide = is_wide_offset_type(wide_type) ||
                      total > static_cast<std::uint64_t>(INT32_MAX);

    Series made = flat_like(v, n);
    dftu_series* const out = made.handle();
    if (wide)
        out->type = v.type == TypeId::String || v.type == TypeId::LargeString
                        ? TypeId::LargeString
                        : TypeId::LargeBinary;
    out->validity = v.validity;
    out->null_count = v.null_count;
    DFTRACER_UTILS_TRY(out->data,
                       try_make_buffer(static_cast<std::size_t>(total)));
    DFTRACER_UTILS_TRY(
        out->offsets,
        try_make_buffer((static_cast<std::size_t>(n) + 1) *
                        (wide ? sizeof(std::int64_t) : sizeof(std::int32_t))));
    std::uint8_t* dst = writable(out->data);
    std::uint8_t* offs = writable(out->offsets);
    auto put_offset = [&](std::int64_t i, std::uint64_t pos) {
        if (wide)
            reinterpret_cast<std::int64_t*>(offs)[i] =
                static_cast<std::int64_t>(pos);
        else
            reinterpret_cast<std::int32_t*>(offs)[i] =
                static_cast<std::int32_t>(pos);
    };
    dftracer::utils::dataframe::parallel_for(
        blocks, 1, [&](std::int64_t bb, std::int64_t be) {
            for (std::int64_t blk = bb; blk < be; ++blk) {
                std::uint64_t pos = start[static_cast<std::size_t>(blk)];
                const std::int64_t hi = std::min(n, (blk + 1) * BLOCK);
                for (std::int64_t i = blk * BLOCK; i < hi; ++i) {
                    put_offset(i, pos);
                    if (!valid(i)) continue;
                    const std::uint8_t* view =
                        views + static_cast<std::size_t>(row(i)) * VIEW_BYTES;
                    const auto decoded = decode_view(view);
                    const std::int32_t size = decoded.size;
                    const std::uint8_t* src = decoded.inline_data;
                    if (size > INLINE_BYTES)
                        src = (*v.blobs)[static_cast<std::size_t>(
                                             decoded.buffer_index)]
                                  .data() +
                              decoded.offset;
                    if (size > 0)
                        std::memcpy(dst + pos, src,
                                    static_cast<std::size_t>(size));
                    pos += static_cast<std::uint32_t>(size);
                }
            }
        });
    put_offset(n, total);
    return made;
}

// The rows of its base that `v` picks, with -1 (a null row) where the bitmap of
// `v` has a null: Arrow lets an index under a null row hold any value, or none.
// False for an index past the base.
Result<bool> indices_with_own_nulls(const dftu_series& v,
                                    Scratch<std::int64_t>& idx) {
    const std::uint8_t* own = v.validity.block() ? v.validity.data() : nullptr;
    const bool wide = v.encoding == Encoding::Selection;
    const std::int64_t rows = v.child()->length;
    DFTRACER_UTILS_TRY(idx, Scratch<std::int64_t>::try_make(
                                static_cast<std::size_t>(v.length)));
    for (std::int64_t i = 0; i < v.length; ++i) {
        std::int64_t& at = idx[static_cast<std::size_t>(i)];
        at = -1;
        if (own && !((own[i >> 3] >> (i & 7)) & 1)) continue;
        at = wide ? reinterpret_cast<const std::int64_t*>(v.data.data())[i]
                  : reinterpret_cast<const std::int32_t*>(v.data.data())[i];
        // A SELECTION's -1 is a null row as well; a DICTIONARY has none.
        if (at >= rows || (at < 0 && !wide)) return false;
    }
    return true;
}

// `made`, a gather of the rows of `v`, with the null rows of `v` itself null
// too, whatever the base entry that such a row points at holds.
Result<Series> with_own_nulls(const dftu_series& v, Series made) {
    if (!made.valid() || !v.validity.block()) return made;
    dftu_series* const out = made.handle();
    const std::int64_t n = out->length;
    const std::size_t bytes = static_cast<std::size_t>((n + 7) / 8);
    DFTRACER_UTILS_TRY(BufferView bits, try_make_buffer(bytes));
    const std::uint8_t* own = v.validity.data();
    const std::uint8_t* gathered =
        out->validity.block() ? out->validity.data() : nullptr;
    for (std::size_t k = 0; k < bytes; ++k)
        writable(bits)[k] =
            static_cast<std::uint8_t>((gathered ? gathered[k] : 0xFF) & own[k]);
    std::int64_t valid = 0;
    for (std::int64_t i = 0; i < n; ++i)
        valid += (bits.data()[i >> 3] >> (i & 7)) & 1;
    out->validity = std::move(bits);
    out->null_count = n - valid;
    return made;
}

}  // namespace

namespace dftracer::utils::dataframe {

dstd::Result<Series> try_materialize(const dftu_series& v) {
    if (v.encoding == Encoding::Flat) return Series{new dftu_series(v)};
    if (v.is_chunked()) {
        DFTRACER_UTILS_TRY(Series one, rechunk(v));
        if (!one.valid() || one.is_flat()) return one;
        // The joined text is a VIEW of the narrow type; it keeps the chunks'
        // Large type, which the column's schema already names.
        if (one.encoding() == Encoding::View)
            return materialize_view(*one.handle(), v.type);
        return try_materialize(*one.handle());
    }
    if (v.encoding == Encoding::View) return materialize_view(v, v.type);
    if (v.encoding == Encoding::Constant) {
        DFTRACER_UTILS_TRY(auto every, Scratch<std::int64_t>::try_make(
                                           static_cast<std::size_t>(v.length)));
        std::iota(every.data(), every.data() + v.length, 0);
        return gather_constant(v, every.data(), v.length);
    }
    if ((v.encoding != Encoding::Selection &&
         v.encoding != Encoding::Dictionary) ||
        !v.child())
        return Series{};

    const dftu_series& base = *v.child();
    // The selected views first, then only those rows are flattened.
    if (base.encoding == Encoding::View && (v.length == 0 || v.data.block())) {
        Scratch<std::int64_t> own;
        const auto* idx = reinterpret_cast<const std::int64_t*>(v.data.data());
        if (v.validity.block() || v.encoding == Encoding::Dictionary) {
            DFTRACER_UTILS_TRY(const bool fits, indices_with_own_nulls(v, own));
            if (!fits) return Series{};
            idx = own.data();
        }
        DFTRACER_UTILS_TRY(const Series rows,
                           gather_column(base, idx, v.length));
        if (!rows.valid()) return Series{};
        return try_materialize(*rows.handle());
    }
    if (base.encoding != Encoding::Flat) {
        DFTRACER_UTILS_TRY(Series flat_base, try_materialize(base));
        if (!flat_base.valid()) return Series{};
        dftu_series with_flat_base(v);
        with_flat_base.set_child(adopt_series(flat_base.release()));
        return try_materialize(with_flat_base);
    }

    if (v.validity.block() && v.null_count > 0) {
        Scratch<std::int64_t> idx;
        DFTRACER_UTILS_TRY(const bool fits, indices_with_own_nulls(v, idx));
        if (!fits) return Series{};
        // Every own null row is -1 here, so the gather sets those nulls.
        return gather_column(base, idx.data(), v.length);
    }
    if (v.encoding == Encoding::Selection) {
        DFTRACER_UTILS_TRY(
            Series rows,
            gather_column(base,
                          reinterpret_cast<const std::int64_t*>(v.data.data()),
                          v.length));
        return with_own_nulls(v, std::move(rows));
    }
    // Dictionary codes are int32 (they index a small distinct-value set);
    // the gather reads them as they are, after a check that none is negative,
    // which the gather would read as a null row.
    const auto* codes = reinterpret_cast<const std::int32_t*>(v.data.data());
    const IdxInfo info = scan_indices(codes, v.length);
    if (info.has_neg) return Series{};
    DFTRACER_UTILS_TRY(Series rows,
                       gather_column(base, codes, v.length, &info));
    return with_own_nulls(v, std::move(rows));
}

}  // namespace dftracer::utils::dataframe

dftu_series* dftu_series_materialize(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("materialize");
    if (!v) return nullptr;
    return or_null(dftracer::utils::dataframe::try_materialize(*v));
}

namespace dftracer::utils::dataframe {
Series select_rows(const Series& v, dstd::Span<const std::int64_t> indices) {
    return or_end([&] { return make_selection(*v.handle(), indices); });
}

namespace {

// make_selection of every column over one index buffer.
dstd::Result<dstd::Vector<Series>> select_all(dstd::Span<const Series> columns,
                                              const BufferView& indices,
                                              std::int64_t n, bool keep_view) {
    dstd::Vector<Series> out;
    out.reserve(columns.size());
    for (const Series& c : columns) {
        DFTRACER_UTILS_TRY(Series rows,
                           make_selection(*c.handle(), indices, n, keep_view));
        out.push_back(std::move(rows));
    }
    return out;
}

}  // namespace

dstd::Vector<Series> select_rows(dstd::Span<const Series> columns,
                                 dstd::Span<const std::int64_t> indices) {
    return or_end([&]() -> dstd::Result<dstd::Vector<Series>> {
        DFTRACER_UTILS_TRY(const BufferView shared, index_buffer(indices));
        return select_all(columns, shared,
                          static_cast<std::int64_t>(indices.size()), false);
    });
}

// Whether the rows of `h` are rows of a VIEW, which view_rows gathers.
static bool selects_view_rows(const dftu_series& h) {
    return h.encoding == Encoding::Selection && !h.validity.block() &&
           h.child() && h.child()->encoding == Encoding::View &&
           (h.length == 0 || h.data.block());
}

dstd::Result<Series> try_view_rows(const Series& c) {
    const dftu_series& h = *c.handle();
    if (!selects_view_rows(h)) return c.share();
    return gather_column(*h.child(),
                         reinterpret_cast<const std::int64_t*>(h.data.data()),
                         h.length);
}

Series view_rows(const Series& c) {
    if (!selects_view_rows(*c.handle())) return c.share();
    return or_end([&] { return try_view_rows(c); });
}

dstd::Result<dstd::Vector<Series>> try_select_rows(
    dstd::Span<const Series> columns, const Series& positions) {
    const dftu_series& p = *positions.handle();
    return select_all(columns, p.data, p.length, true);
}

dstd::Vector<Series> select_rows(dstd::Span<const Series> columns,
                                 const Series& positions) {
    return or_end([&] { return try_select_rows(columns, positions); });
}
}  // namespace dftracer::utils::dataframe

namespace dftracer::utils::dataframe {
static bool is_long_run(std::int64_t rows, std::int64_t n) {
    constexpr std::int64_t SLICE_SHARE = 8;
    return n >= rows / SLICE_SHARE + (rows % SLICE_SHARE != 0);
}

// Adds to `shown` the rows of every level below the nested column `c` that its
// rows [first, first + n) show, and to `held` those that a slice of them keeps.
static void add_child_rows(const dftu_series& c, std::int64_t first,
                           std::int64_t n, std::int64_t& shown,
                           std::int64_t& held) {
    if (!is_nested(c.type)) return;
    if (c.is_chunked()) {
        const auto* starts =
            reinterpret_cast<const std::int64_t*>(c.data.data());
        const auto chunks = c.chunks_of(first, n);
        for (std::size_t k = chunks.begin; k < chunks.end; ++k) {
            const std::int64_t lo = std::max(first, starts[k]);
            const std::int64_t hi = std::min(first + n, starts[k + 1]);
            if (lo < hi)
                add_child_rows(*c.nested[k].series, lo - starts[k], hi - lo,
                               shown, held);
        }
        return;
    }
    if (c.encoding != Encoding::Flat) return;
    const auto rows = child_rows_of(c, first, n);
    // A slice keeps nothing of a child that shows no rows.
    if (!rows || rows->lo == rows->hi) return;
    for (const dftu_nested& child : c.nested) {
        shown += rows->hi - rows->lo;
        held += child.series->length;
        add_child_rows(*child.series, rows->lo, rows->hi - rows->lo, shown,
                       held);
    }
}

// Whether a take of the run of `n` rows from `first` is a slice, which keeps
// the whole buffers of `c` alive: it shows at least one in SLICE_SHARE of the
// rows and of the items below them. The text that they show does not count.
static bool is_long_run(const dftu_series& c, std::int64_t first,
                        std::int64_t n) {
    if (!is_long_run(c.length, n)) return false;
    if (!is_nested(c.type)) return true;
    std::int64_t shown = 0;
    std::int64_t held = 0;
    add_child_rows(c, first, n, shown, held);
    return is_long_run(held, shown);
}

dstd::Result<Series> try_take_flat(const dftu_series& v,
                                   dstd::Span<const std::int64_t> idx) {
    DFTRACER_UTILS_TRY(Series rows, try_take(v, idx));
    if (!rows.valid() || rows.is_flat()) return rows;
    return try_materialize(*rows.handle());
}

}  // namespace dftracer::utils::dataframe

dftu_series* dftu_series_take(const dftu_series* v, const std::int64_t* idx,
                              std::int64_t n) {
    const dftracer::utils::dataframe::EntryName entry_name("take");
    if (!v || n < 0 || (n > 0 && !idx)) return nullptr;
    return or_null(gather_column(*v, idx, n));
}

namespace {

// A null condition is false (SQL CASE: a NULL test takes the ELSE arm).
bool mask_bit(const dftu_series& m, std::int64_t i) {
    if (!own_valid(m, i)) return false;
    const std::uint8_t* b = m.data.data();
    return (b[i >> 3] & (1u << (i & 7))) != 0;
}

// Per-row pick between two nested columns of one type: both columns are
// joined (a copy of every row of both), then the picked rows are taken (a
// second copy). Null when the two columns differ in their nested types, field
// names included: the join would otherwise merge two structs by field name.
dstd::Result<Series> where_nested(const dftu_series& mask, const dftu_series& a,
                                  const dftu_series& b, std::int64_t n) {
    const Series sa{new dftu_series(a)};
    const Series sb{new dftu_series(b)};
    if (sa.data_type() != sb.data_type()) return Series{};
    const Series* parts[2] = {&sa, &sb};
    DFTRACER_UTILS_TRY(const Series joined,
                       dftracer::utils::dataframe::concat_columns(
                           dstd::Span<const Series* const>(parts, 2)));
    DFTRACER_UTILS_TRY(auto pick, Scratch<std::int64_t>::try_make(
                                      static_cast<std::size_t>(n)));
    for (std::int64_t i = 0; i < n; ++i)
        pick[static_cast<std::size_t>(i)] = mask_bit(mask, i) ? i : n + i;
    return gather_column(*joined.handle(), pick.data(), n);
}

// Gives `out` the validity of a per-row pick between two FLAT columns of one
// type. The bit follows the picked side, so a null on the other side never
// leaks through.
dstd::Result<void> set_where_validity(const dftu_series& m,
                                      const dftu_series& a,
                                      const dftu_series& b, dftu_series& out) {
    out.null_count = 0;
    if (!a.validity.block() && !b.validity.block()) return {};
    const std::int64_t n = out.length;
    DFTRACER_UTILS_TRY(out.validity, try_make_bitmap(n));
    std::uint8_t* ob = writable(out.validity);
    for (std::int64_t i = 0; i < n; ++i) {
        const bool valid = mask_bit(m, i) ? own_valid(a, i) : own_valid(b, i);
        if (valid)
            ob[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        else
            ++out.null_count;
    }
    if (out.null_count == 0) out.validity = BufferView{};
    return {};
}

// Invalid when the text passes what `Off` holds.
template <class Off, class BOff>
dstd::Result<Series> where_varwidth(const dftu_series& m, const dftu_series& a,
                                    const dftu_series& b, std::int64_t n) {
    const BOff* ao = reinterpret_cast<const BOff*>(offsets_of<BOff>(a).data());
    const BOff* bo = reinterpret_cast<const BOff*>(offsets_of<BOff>(b).data());
    Series made = flat_like(a, n);
    dftu_series* const r = made.handle();
    if (sizeof(Off) > sizeof(BOff))
        r->type = a.type == TypeId::String ? TypeId::LargeString
                                           : TypeId::LargeBinary;
    BufferView& offsets = offsets_of<Off>(*r);
    DFTRACER_UTILS_TRY(
        offsets,
        try_make_buffer(static_cast<std::size_t>(n + 1) * sizeof(Off)));
    Off* const at = reinterpret_cast<Off*>(writable(offsets));
    std::uint64_t total = 0;
    at[0] = 0;
    for (std::int64_t i = 0; i < n; ++i) {
        const BOff* o = mask_bit(m, i) ? ao : bo;
        total += static_cast<std::uint64_t>(o[i + 1] - o[i]);
        if (sizeof(Off) == sizeof(std::int32_t) && !fits_int32_offsets(total))
            return Series{};
        at[i + 1] = static_cast<Off>(total);
    }
    DFTRACER_UTILS_TRY(r->data, try_make_buffer(total));
    std::uint8_t* const to = writable(r->data);
    for (std::int64_t i = 0; i < n; ++i) {
        const auto bytes = static_cast<std::size_t>(at[i + 1] - at[i]);
        if (bytes == 0) continue;
        std::memcpy(
            to + at[i],
            mask_bit(m, i) ? a.data.data() + ao[i] : b.data.data() + bo[i],
            bytes);
    }
    DFTRACER_UTILS_TRY_VOID(set_where_validity(m, a, b, *r));
    return made;
}

}  // namespace

namespace {

// Calls `copy(src, i)` for each row, with the buffer of `fa` where the mask is
// set and of `fb` where it is not.
template <class Copy>
void select_rows(const dftu_series& mask, const dftu_series& fa,
                 const dftu_series& fb, std::int64_t n, Copy&& copy) {
    const std::uint8_t* ad = fa.data.data();
    const std::uint8_t* bd = fb.data.data();
    for (std::int64_t i = 0; i < n; ++i) copy(mask_bit(mask, i) ? ad : bd, i);
}

// The rows of `a` where `mask` is set and of `b` where it is not, for a FLAT
// mask. Invalid when the two columns differ in type or the type has no copy.
dstd::Result<Series> where_rows(const dftu_series& mask, const dftu_series& a,
                                const dftu_series& b) {
    const std::int64_t n = mask.length;
    DFTRACER_UTILS_TRY(Series flat_a, try_materialize(a));
    DFTRACER_UTILS_TRY(Series flat_b, try_materialize(b));
    if (!flat_a.valid() || !flat_b.valid()) return Series{};
    // Text past 32-bit offsets is made FLAT with wide ones.
    if (is_wide_offset_type(flat_a.type()) !=
        is_wide_offset_type(flat_b.type())) {
        Series& narrow = is_wide_offset_type(flat_a.type()) ? flat_b : flat_a;
        const Series& wide = &narrow == &flat_a ? flat_b : flat_a;
        DFTRACER_UTILS_TRY(narrow, try_cast(narrow, wide.type()));
    }
    const dftu_series& fa = *flat_a.handle();
    const dftu_series& fb = *flat_b.handle();
    const TypeId kind = narrow_varwidth_type(fa.type);
    if (kind == TypeId::String || kind == TypeId::Binary) {
        if (is_wide_offset_type(fa.type))
            return where_varwidth<std::int64_t, std::int64_t>(mask, fa, fb, n);
        DFTRACER_UTILS_TRY(
            Series made,
            (where_varwidth<std::int32_t, std::int32_t>(mask, fa, fb, n)));
        if (made.valid()) return made;
        return where_varwidth<std::int64_t, std::int32_t>(mask, fa, fb, n);
    }
    const std::size_t width = byte_width(fa.type, fa.fixed_size()).value_or(0);
    const bool is_bool = fa.type == TypeId::Bool;
    if (!is_bool &&
        (width == 0 || fa.type == TypeId::Struct || kind == TypeId::List))
        return is_nested(fa.type) ? where_nested(mask, fa, fb, n) : Series{};
    Series made = flat_like(fa, n);
    dftu_series* const out = made.handle();
    if (is_bool) {
        DFTRACER_UTILS_TRY(out->data, try_make_bitmap(n));
        std::uint8_t* dst = writable(out->data);
        select_rows(
            mask, fa, fb, n, [&](const std::uint8_t* src, std::int64_t i) {
                if (src[i >> 3] & (1u << (i & 7)))
                    dst[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
            });
    } else {
        DFTRACER_UTILS_TRY(
            out->data, try_make_buffer(static_cast<std::size_t>(n) * width));
        std::uint8_t* dst = writable(out->data);
        select_rows(
            mask, fa, fb, n, [&](const std::uint8_t* src, std::int64_t i) {
                std::memcpy(dst + static_cast<std::size_t>(i) * width,
                            src + static_cast<std::size_t>(i) * width, width);
            });
    }
    DFTRACER_UTILS_TRY_VOID(set_where_validity(mask, fa, fb, *out));
    return made;
}

}  // namespace

dftu_series* dftu_series_where(const dftu_series* mask, const dftu_series* a,
                               const dftu_series* b) {
    const dftracer::utils::dataframe::EntryName entry_name("where");
    if (!mask || !a || !b) return nullptr;
    DFTU_FLAT_OPERAND(mask, flat_m, dftu_series_where(flat_m, a, b));
    if (mask->type != TypeId::Bool || mask->encoding != Encoding::Flat)
        return nullptr;
    if (a->length != mask->length || b->length != mask->length ||
        a->type != b->type || !a->params.same(a->type, b->params))
        return nullptr;
    return or_null(where_rows(*mask, *a, *b));
}

namespace dftracer::utils::dataframe {

Series filter(const Series& v, const Series& mask) {
    return or_end([&] { return try_filter(*v.handle(), *mask.handle()); });
}

Series materialize(const Series& v) {
    return or_end([&] { return try_materialize(*v.handle()); });
}

namespace {

// A FLAT String or Binary column as 16-byte views into its own data buffer,
// which the result keeps alive: no text byte is copied past the 12 a short
// value holds inline. Invalid for 64-bit offsets.
dstd::Result<Series> flat_text_views(const dftu_series& t) {
    constexpr std::size_t VIEW_BYTES = 16;
    constexpr std::int32_t VIEW_INLINE = 12;
    if (!t.offsets.block() || t.wide_offsets()) return Series{};
    const auto* off = reinterpret_cast<const std::int32_t*>(t.offsets.data());
    const std::int64_t n = t.length;
    Series made = flat_like(t, n);
    dftu_series* const out = made.handle();
    out->encoding = Encoding::View;
    out->params.set_view_of_plain(out->type, true);
    out->validity = t.validity;
    out->null_count = t.null_count;
    auto blobs = dftracer::utils::dstd::make_shared<
        dftracer::utils::dstd::Vector<BufferView>>();
    BufferView text = t.data;
    if (!text.block()) {
        DFTRACER_UTILS_TRY(text, try_make_buffer(0));
    }
    blobs->push_back(std::move(text));
    out->blobs = std::move(blobs);
    DFTRACER_UTILS_TRY(
        out->data, try_make_buffer(static_cast<std::size_t>(n) * VIEW_BYTES));
    std::uint8_t* dst = writable(out->data);
    const auto* bytes =
        t.data.block() ? reinterpret_cast<const char*>(t.data.data()) : nullptr;
    dftracer::utils::dataframe::parallel_for(
        n, std::int64_t{1} << 15, [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t i = b; i < e; ++i) {
                std::uint8_t* d =
                    dst + static_cast<std::size_t>(i) * VIEW_BYTES;
                std::memset(d, 0, VIEW_BYTES);
                const std::int32_t at = off[i];
                const std::int32_t size = off[i + 1] - at;
                std::memcpy(d, &size, sizeof(size));
                if (size <= VIEW_INLINE) {
                    if (size > 0)
                        std::memcpy(d + 4, bytes + at,
                                    static_cast<std::size_t>(size));
                } else {
                    std::memcpy(d + 4, bytes + at, 4);
                    std::memcpy(d + 12, &at, 4);
                }
            }
        });
    return made;
}

}  // namespace

Series text_views(const Series& c) {
    if (!c.valid() || c.is_json()) return Series{};
    const dftu_series& h = *c.handle();
    if (h.type != TypeId::String && h.type != TypeId::Binary) return Series{};
    if (h.encoding == Encoding::View) return c.share();
    if (h.encoding != Encoding::Flat && h.encoding != Encoding::Chunked)
        return Series{};
    // The views are a choice, not a need: with no room for them the column
    // stays as it is.
    const memory::detail::EndingScope optional{false};
    dstd::Result<Series> views =
        h.encoding == Encoding::Flat
            ? flat_text_views(h)
            : gather_chunked_text(
                  h, [](std::int64_t i) { return i; }, h.length);
    if (!views || !views->valid()) return Series{};
    views->handle()->params.set_view_of_plain(h.type, true);
    return std::move(*views);
}

dstd::Result<Series> try_take(const dftu_series& v,
                              dstd::Span<const std::int64_t> indices) {
    return gather_column(v, indices.data(),
                         static_cast<std::int64_t>(indices.size()));
}

Series take(const Series& v, dstd::Span<const std::int64_t> indices) {
    return or_end([&] { return try_take(*v.handle(), indices); });
}

// One gather per column; a run of rising indices slices each column that
// can be sliced in place.
template <class Idx>
static dstd::Result<dstd::Vector<Series>> take_known(
    dstd::Span<const Series> columns, const Idx* idx, std::int64_t n,
    const IdxInfo& info) {
    dstd::Vector<Series> out;
    out.reserve(columns.size());
    for (const Series& c : columns) {
        Series rows;
        if (info.run && info.top < c.length() &&
            is_long_run(*c.handle(), idx[0], n)) {
            DFTRACER_UTILS_TRY(rows, try_slice(*c.handle(), idx[0], n));
        }
        if (!rows.valid()) {
            DFTRACER_UTILS_TRY(rows, gather_column(*c.handle(), idx, n, &info));
        }
        out.push_back(std::move(rows));
    }
    return out;
}

Series take_view_text(const Series& v, dstd::Span<const std::int64_t> rows) {
    const dftu_series& h = *v.handle();
    if (h.encoding != Encoding::View || h.validity.block() || !h.data.block())
        return Series{};
    switch (h.type) {
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
            break;
        default:
            return Series{};
    }
    return or_end([&] {
        return materialize_view(h, h.type, rows.data(),
                                static_cast<std::int64_t>(rows.size()));
    });
}

dstd::Result<dstd::Vector<Series>> try_take_all(
    dstd::Span<const Series> columns, const std::int64_t* idx, std::int64_t n) {
    return take_known(columns, idx, n, scan_indices(idx, n));
}

dstd::Vector<Series> take_all(dstd::Span<const Series> columns,
                              const std::int64_t* idx, std::int64_t n) {
    return or_end([&] { return try_take_all(columns, idx, n); });
}

template <class Idx>
static dstd::Result<dstd::Vector<Series>> take_ascending(
    dstd::Span<const Series> columns, const Idx* idx, std::int64_t n) {
    assert(std::adjacent_find(idx, idx + n, std::greater_equal<>()) ==
               idx + n &&
           (n == 0 || idx[0] >= 0));
    const IdxInfo info{n > 0 ? idx[n - 1] : -1, false, true,
                       n > 0 && idx[n - 1] - idx[0] == n - 1};
    return take_known(columns, idx, n, info);
}

dstd::Result<dstd::Vector<Series>> try_take_all_ascending(
    dstd::Span<const Series> columns, const std::int64_t* idx, std::int64_t n) {
    return take_ascending(columns, idx, n);
}

dstd::Result<dstd::Vector<Series>> try_take_all_ascending(
    dstd::Span<const Series> columns, const std::int32_t* idx, std::int64_t n) {
    return take_ascending(columns, idx, n);
}

namespace {

// A FLAT column of 4- or 8-byte cells that a mask filters from its bits.
bool compacts_by_bits(const Series& c) {
    const dftu_series& h = *c.handle();
    if (h.is_chunked() || h.encoding != Encoding::Flat ||
        h.type == TypeId::Bool)
        return false;
    const std::size_t w = byte_width(h.type, h.fixed_size()).value_or(0);
    return w == 4 || w == 8;
}

// The cells of `base` whose bit is set, in row order. A task owns whole
// 64-row words, and its first output slot is the count of kept rows before
// it, which the rising `idx` gives by a binary search. A task that keeps most
// of its rows reads the indices: a bit loop mispredicts once a word.
template <class T, class Idx>
void compact_cells(const T* src, T* dst, const std::uint8_t* bits,
                   std::int64_t n, const Idx* idx, std::int64_t count) {
    constexpr std::int64_t WORD_GRAIN = std::int64_t{1} << 12;
    constexpr std::int64_t DENSE_PERCENT = 40;
    const std::int64_t words = (n + 63) / 64;
    parallel_for(words, WORD_GRAIN, [&](std::int64_t b, std::int64_t e) {
        const Idx* const lo =
            std::lower_bound(idx, idx + count, static_cast<Idx>(b * 64));
        const Idx* const hi =
            e * 64 >= n
                ? idx + count
                : std::lower_bound(lo, idx + count, static_cast<Idx>(e * 64));
        auto k = static_cast<std::size_t>(lo - idx);
        if ((hi - lo) * 100 >= (std::min(e * 64, n) - b * 64) * DENSE_PERCENT) {
            for (const Idx* p = lo; p != hi; ++p) dst[k++] = src[*p];
            return;
        }
        for (std::int64_t w = b; w < e; ++w) {
            const std::int64_t row = w * 64;
            std::uint64_t x = 0;
            const std::int64_t left = std::min<std::int64_t>(64, n - row);
            std::memcpy(&x, bits + w * 8,
                        static_cast<std::size_t>((left + 7) / 8));
            if (left < 64) x &= (std::uint64_t{1} << left) - 1;
            while (x != 0) {
                dst[k++] = src[row + static_cast<std::int64_t>(
                                         dstd::bits::ctz_u64(x))];
                x &= x - 1;
            }
        }
    });
}

template <class Idx>
dstd::Result<Series> compact_column(const dftu_series& base,
                                    const std::uint8_t* bits, const Idx* idx,
                                    std::int64_t count, const IdxInfo& info) {
    const std::size_t w = byte_width(base.type, base.fixed_size()).value_or(0);
    Series made = flat_like(base, count);
    dftu_series* const out = made.handle();
    DFTRACER_UTILS_TRY(out->data,
                       try_make_buffer(static_cast<std::size_t>(count) * w));
    if (w == 8)
        compact_cells(reinterpret_cast<const std::uint64_t*>(base.data.data()),
                      reinterpret_cast<std::uint64_t*>(writable(out->data)),
                      bits, base.length, idx, count);
    else
        compact_cells(reinterpret_cast<const std::uint32_t*>(base.data.data()),
                      reinterpret_cast<std::uint32_t*>(writable(out->data)),
                      bits, base.length, idx, count);
    DFTRACER_UTILS_TRY(
        out->validity,
        gather_validity(base, idx, count, out->null_count, info.has_neg));
    return made;
}

}  // namespace

template <class Idx>
dstd::Result<dstd::Vector<Series>> try_filter_all(
    dstd::Span<const Series> columns, const std::uint8_t* bits, std::int64_t n,
    const Idx* idx, std::int64_t count) {
    assert(std::adjacent_find(idx, idx + count, std::greater_equal<>()) ==
               idx + count &&
           (count == 0 || idx[0] >= 0));
    const IdxInfo info{
        count > 0 ? static_cast<std::int64_t>(idx[count - 1]) : -1, false, true,
        count > 0 && static_cast<std::int64_t>(idx[count - 1]) -
                             static_cast<std::int64_t>(idx[0]) ==
                         count - 1};
    // A run of rows is a slice, which take_known shares.
    if (info.run) return take_known(columns, idx, count, info);
    dstd::Vector<Series> out;
    out.reserve(columns.size());
    for (const Series& c : columns) {
        DFTRACER_UTILS_TRY(
            Series rows,
            c.length() == n && compacts_by_bits(c)
                ? compact_column(*c.handle(), bits, idx, count, info)
                : gather_column(*c.handle(), idx, count, &info));
        out.push_back(std::move(rows));
    }
    return out;
}

template dstd::Result<dstd::Vector<Series>> try_filter_all(
    dstd::Span<const Series>, const std::uint8_t*, std::int64_t,
    const std::int64_t*, std::int64_t);
template dstd::Result<dstd::Vector<Series>> try_filter_all(
    dstd::Span<const Series>, const std::uint8_t*, std::int64_t,
    const std::int32_t*, std::int64_t);

dstd::Result<Series> try_take(const dftu_series& v,
                              dstd::Span<const std::int32_t> indices) {
    return gather_column(v, indices.data(),
                         static_cast<std::int64_t>(indices.size()));
}

}  // namespace dftracer::utils::dataframe
