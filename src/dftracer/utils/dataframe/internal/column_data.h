// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_COLUMN_DATA_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_COLUMN_DATA_H

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/label_cache.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <climits>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>

struct dftu_series;

/// Whether `total` bytes of a String or Binary column fit its int32 offsets.
inline bool fits_int32_offsets(std::uint64_t total) noexcept {
    return total <=
           static_cast<std::uint64_t>(std::numeric_limits<std::int32_t>::max());
}

/// Turns the row lengths in off[1..n] into offsets with off[0] = 0. False,
/// with `off` left unusable, when a running total passes what `Off` holds.
template <class Off>
inline bool offsets_from_lengths(Off* off, std::int64_t n) noexcept {
    std::int64_t run = 0;
    off[0] = 0;
    for (std::int64_t i = 0; i < n; ++i) {
        run += off[i + 1];
        if (run > static_cast<std::int64_t>(std::numeric_limits<Off>::max()))
            return false;
        off[i + 1] = static_cast<Off>(run);
    }
    return true;
}

/// A nested column of a dftu_series: a Struct field with its name, or the
/// one child of a list-like, SELECTION or DICTIONARY column (no name).
struct dftu_nested {
    dftracer::utils::dstd::SharedPtr<dftu_series> series;
    dftracer::utils::dstd::String name;
};

/// The row labels of a dftu_series: one column per level, each as long as the
/// series. Shared by every handle that copies the series; never modified.
struct dftu_labels {
    dftracer::utils::dstd::Vector<dftu_nested> levels;
    /// The hash of the labels for loc, built on the first lookup (see
    /// dftracer::utils::dataframe::LabelCache); shared by every copy of the
    /// series, as the labels are.
    mutable dftracer::utils::dataframe::LabelCache cache;
};

/// Takes ownership of @p p, freed with dftu_series_free.
inline dftracer::utils::dstd::SharedPtr<dftu_series> adopt_series(
    dftu_series* p) {
    return dftracer::utils::dstd::adopt_shared_ptr(p, dftu_series_free);
}

/// Layout behind the opaque dftu_series handle. Private to the dataframe
/// sources; the public headers only forward-declare it. Members that only
/// some types use share storage keyed by `type` and `encoding`.
struct dftu_series : dftracer::utils::dstd::HeapObject {
    dftracer::utils::dataframe::TypeId type =
        dftracer::utils::dataframe::TypeId::Int64;
    dftracer::utils::dataframe::Encoding encoding =
        dftracer::utils::dataframe::Encoding::Flat;
    std::int64_t length = 0;
    std::int64_t null_count = 0;
    /// FLAT/CONSTANT values, the SELECTION (int64) or DICTIONARY (int32) index
    /// buffer, the byte data of a variable-width String/Binary column, or the
    /// CHUNKED chunk starts (int64, one per chunk plus the length).
    dftracer::utils::dataframe::BufferView data;
    /// Offsets (length+1 entries) of a variable-width column: int32 for
    /// String, Binary, List and Map; int64 for LargeString, LargeBinary and
    /// LargeList. Null for a fixed-width type.
    dftracer::utils::dataframe::BufferView offsets;
    /// Arrow-layout validity bitmap (1 = valid); null when there are no nulls.
    dftracer::utils::dataframe::BufferView validity;
    /// VIEW: the data buffers the 16-byte views in `data` point into, shared
    /// by every column made from this one. Null for any other encoding.
    dftracer::utils::dstd::SharedPtr<const dftracer::utils::dstd::Vector<
        dftracer::utils::dataframe::BufferView>>
        blobs;
    /// A flat Struct's fields, in order; a CHUNKED column's chunks, in order;
    /// otherwise at most one entry, the base of a SELECTION or DICTIONARY or
    /// the values of a list-like column.
    dftracer::utils::dstd::Vector<dftu_nested> nested;
    /// The series name; null when the series has none. Shared by every handle
    /// that copies this one.
    dftracer::utils::dstd::SharedString name;
    /// The row labels (see dftu_series_index_count); null when the series has
    /// none, the positional RangeIndex. A copy of a handle shares them.
    dftracer::utils::dstd::SharedPtr<const dftu_labels> labels;
    dftracer::utils::dataframe::TypeParams params;
    /// SELECTION imported from an Arrow dictionary with int64 indices: it
    /// exports as that dictionary. Any other SELECTION exports as the plain
    /// type of its base.
    bool arrow_dictionary = false;

    /// Whether `nested` holds Struct fields.
    bool has_fields() const noexcept {
        return type == dftracer::utils::dataframe::TypeId::Struct &&
               encoding == dftracer::utils::dataframe::Encoding::Flat;
    }
    /// The one child, null for a Struct's fields, a CHUNKED column's chunks or
    /// none.
    const dftracer::utils::dstd::SharedPtr<dftu_series>& child()
        const noexcept {
        static const dftracer::utils::dstd::SharedPtr<dftu_series> NONE;
        return nested.empty() || has_fields() || is_chunked()
                   ? NONE
                   : nested.front().series;
    }
    bool is_chunked() const noexcept {
        return encoding == dftracer::utils::dataframe::Encoding::Chunked;
    }
    /// A DICTIONARY or a SELECTION that came from an Arrow one: `nested` holds
    /// the dictionary, which is a part of what the column is.
    bool has_dictionary() const noexcept {
        return encoding == dftracer::utils::dataframe::Encoding::Dictionary ||
               (encoding == dftracer::utils::dataframe::Encoding::Selection &&
                arrow_dictionary);
    }
    /// A DICTIONARY whose values column is FLAT.
    bool is_flat_dictionary() const noexcept {
        return encoding == dftracer::utils::dataframe::Encoding::Dictionary &&
               child() &&
               child()->encoding ==
                   dftracer::utils::dataframe::Encoding::Flat &&
               (length == 0 || data.block());
    }
    /// CHUNKED: the number of the chunk holding row `i`.
    std::size_t chunk_index(std::int64_t i) const {
        const auto* starts = reinterpret_cast<const std::int64_t*>(data.data());
        return static_cast<std::size_t>(
            std::upper_bound(starts, starts + nested.size() + 1, i) - starts -
            1);
    }
    /// CHUNKED: the chunk holding row `i`; `local` gets the row inside it.
    const dftu_series& chunk_at(std::int64_t i, std::int64_t& local) const {
        const auto* starts = reinterpret_cast<const std::int64_t*>(data.data());
        const std::size_t k = chunk_index(i);
        local = i - starts[k];
        return *nested[k].series;
    }
    struct ChunkRange {
        std::size_t begin = 0;
        std::size_t end = 0;
    };
    /// CHUNKED: the chunks from that of row `first` to that of the last of `n`
    /// rows, which the column has. None for no rows.
    ChunkRange chunks_of(std::int64_t first, std::int64_t n) const {
        if (n <= 0) return {};
        return {chunk_index(first), chunk_index(first + n - 1) + 1};
    }
    /// CHUNKED: `fn(chunk, first)` for each chunk and the row it starts at,
    /// up to one that gives false. Whether none did.
    template <class Fn>
    bool every_chunk(Fn&& fn) const {
        const auto* starts = reinterpret_cast<const std::int64_t*>(data.data());
        for (std::size_t k = 0; k < nested.size(); ++k)
            if (!fn(nested[k].series.get(), starts[k])) return false;
        return true;
    }
    void set_child(dftracer::utils::dstd::SharedPtr<dftu_series> c) {
        nested.clear();
        if (c) nested.push_back({std::move(c), {}});
    }
    std::size_t num_fields() const noexcept {
        return has_fields() ? nested.size() : 0;
    }

    dftracer::utils::dataframe::TimeUnit time_unit() const noexcept {
        return params.time_unit(type);
    }
    dftracer::utils::dstd::StringView timezone() const {
        return params.timezone(type);
    }
    std::int32_t decimal_precision() const noexcept {
        return params.decimal_precision(type);
    }
    std::int32_t decimal_scale() const noexcept {
        return params.decimal_scale(type);
    }
    std::int32_t fixed_size() const noexcept { return params.fixed_size(type); }
    bool json() const noexcept { return params.is_json(type); }
    /// VIEW text made from plain Arrow text at import: it exports as that
    /// plain type, so the views stay an engine layout. A column made from this
    /// one by row (a gather, a slice) keeps it with the type parameters.
    bool view_of_plain() const noexcept { return params.view_of_plain(type); }
    /// Whether a row's nullness needs `dftu_series_is_null` rather than the
    /// own bitmap: a SELECTION, a CHUNKED column with nulls, or a DICTIONARY
    /// whose values column has nulls or itself needs row-wise nulls.
    bool rowwise_nulls() const noexcept {
        return encoding == dftracer::utils::dataframe::Encoding::Selection ||
               (is_chunked() && null_count > 0) ||
               (encoding == dftracer::utils::dataframe::Encoding::Dictionary &&
                child() &&
                (child()->null_count > 0 || child()->rowwise_nulls()));
    }
    /// Set `type` first: a parameter the type does not use is ignored.
    void set_time_unit(dftracer::utils::dataframe::TimeUnit unit) noexcept {
        params.set_time_unit(type, unit);
    }
    void set_timezone(dftracer::utils::dstd::StringView zone) {
        params.set_timezone(type, zone);
    }
    void set_decimal(std::int32_t precision, std::int32_t scale) noexcept {
        params.set_decimal(type, precision, scale);
    }
    void set_fixed_size(std::int32_t n) noexcept {
        params.set_fixed_size(type, n);
    }
    void set_json(bool json) noexcept { params.set_json(type, json); }
    /// The offsets are int64.
    bool wide_offsets() const noexcept {
        using dftracer::utils::dataframe::TypeId;
        return type == TypeId::LargeString || type == TypeId::LargeBinary ||
               type == TypeId::LargeList;
    }
};

namespace dftracer {
namespace utils {
namespace dataframe {

/// Copies type and every type parameter from src into out, leaving out's
/// data/length/encoding untouched. Use for any op whose result column derives
/// its type from a single source column (gather, slice, sort, unique,
/// reverse, fill_null, drop_nulls, dictionary_encode, ...).
inline void adopt_type_from(dftu_series& out, const dftu_series& src) {
    out.type = src.type;
    out.params = src.params;
}

/// A FLAT column of `type` with no nulls over the `n` cells in `data`.
inline dftracer::utils::dataframe::Series flat_over(TypeId type,
                                                    BufferView data,
                                                    std::int64_t n) {
    dftracer::utils::dataframe::Series made{new dftu_series()};
    dftu_series* const out = made.handle();
    out->type = type;
    out->encoding = Encoding::Flat;
    out->length = n;
    out->data = std::move(data);
    return made;
}

/// A List column of `n` rows with no nulls, whose row i holds the rows
/// [offsets[i], offsets[i + 1]) of `child`.
inline dftracer::utils::dataframe::Series list_over(
    BufferView offsets, dftracer::utils::dataframe::Series child,
    std::int64_t n) {
    auto made = flat_over(TypeId::List, {}, n);
    made.handle()->offsets = std::move(offsets);
    made.handle()->set_child(adopt_series(child.release()));
    return made;
}

/// A FLAT column of `type` with `n` rows, no nulls and a buffer of `bytes`
/// unwritten bytes. NULL when the memory is not available, with the error left
/// by @ref keep_refusal; so give all the makers below.
inline dftu_series* new_flat(TypeId type, std::int64_t n, std::size_t bytes) {
    BufferView cells = try_new_buffer(bytes);
    if (!cells.block()) {
        keep_refusal(dstd::no_memory(bytes));
        return nullptr;
    }
    return flat_over(type, std::move(cells), n).release();
}

/// The same as long as `src`, with its null count and validity.
inline dftu_series* new_flat_like(const dftu_series& src, TypeId type,
                                  std::size_t bytes) {
    dftu_series* const out = new_flat(type, src.length, bytes);
    if (!out) return nullptr;
    out->null_count = src.null_count;
    out->validity = src.validity;
    return out;
}

/// A buffer for a bitmap of `n` rows, every bit 0.
inline dstd::Result<BufferView> try_make_bitmap(std::int64_t n) {
    DFTRACER_UTILS_TRY(BufferView bits,
                       try_make_buffer(buffer_bytes(TypeId::Bool, n)));
    std::memset(writable(bits), 0, bits.size());
    return bits;
}

/// A zeroed bit-packed Bool column of `n` rows with no nulls.
inline dftu_series* new_bool_series(std::int64_t n) {
    BufferView bits = or_empty(try_make_bitmap(n));
    if (!bits.block()) return nullptr;
    return flat_over(TypeId::Bool, std::move(bits), n).release();
}

/// A FLAT column in the making, whose rows are null until they are marked.
template <class T>
class MarkedColumn {
   public:
    /// `n` null rows, whose cells are not written.
    static dstd::Result<MarkedColumn> try_make(std::int64_t n) {
        MarkedColumn out;
        out.rows_ = n;
        DFTRACER_UTILS_TRY(
            out.data_,
            try_make_buffer(static_cast<std::size_t>(n) * sizeof(T)));
        DFTRACER_UTILS_TRY(out.valid_, try_make_bitmap(n));
        out.cells_ = reinterpret_cast<T*>(writable(out.data_));
        out.bits_ = writable(out.valid_);
        return out;
    }
    /// The same with each cell `fill`.
    static dstd::Result<MarkedColumn> try_make(std::int64_t n, T fill) {
        dstd::Result<MarkedColumn> out = try_make(n);
        if (out) std::fill_n(out->cells_, n, fill);
        return out;
    }

    T* cells() { return cells_; }
    T& operator[](std::int64_t i) { return cells_[i]; }
    std::uint8_t* bits() { return bits_; }
    void mark(std::int64_t i) {
        bits_[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
    void set(std::int64_t i, T value) {
        cells_[i] = value;
        mark(i);
    }

    /// The column, with no bitmap when every row is marked.
    dftracer::utils::dataframe::Series finish(TypeId type) && {
        dftracer::utils::dataframe::Series made =
            flat_over(type, std::move(data_), rows_);
        made.handle()->null_count =
            rows_ - static_cast<std::int64_t>(
                        dstd::bits::popcount_bytes(bits_, valid_.size()));
        if (made.handle()->null_count != 0)
            made.handle()->validity = std::move(valid_);
        return made;
    }

   private:
    BufferView data_;
    BufferView valid_;
    T* cells_ = nullptr;
    std::uint8_t* bits_ = nullptr;
    std::int64_t rows_ = 0;
};

/// The same for a Bool column, whose cells are bits.
class MarkedBits {
   public:
    /// `n` null rows.
    static dstd::Result<MarkedBits> try_make(std::int64_t n) {
        MarkedBits out;
        out.rows_ = n;
        DFTRACER_UTILS_TRY(out.bits_, try_make_bitmap(n));
        DFTRACER_UTILS_TRY(out.valid_, try_make_bitmap(n));
        return out;
    }
    /// Whether there was memory for the rows, for one made by @ref or_empty.
    bool is_made() const { return static_cast<bool>(valid_.block()); }
    /// Once for a row.
    void set(std::int64_t i, bool v) {
        const auto bit = static_cast<std::uint8_t>(1u << (i & 7));
        if (v) writable(bits_)[i >> 3] |= bit;
        writable(valid_)[i >> 3] |= bit;
        ++set_;
    }
    /// The column, with no bitmap when every row is set.
    dftracer::utils::dataframe::Series finish() {
        dftracer::utils::dataframe::Series made =
            flat_over(TypeId::Bool, std::move(bits_), rows_);
        made.handle()->null_count = rows_ - set_;
        if (set_ != rows_) made.handle()->validity = std::move(valid_);
        return made;
    }

   private:
    BufferView bits_;
    BufferView valid_;
    std::int64_t rows_ = 0;
    std::int64_t set_ = 0;
};

/// Makes the validity of `out` the AND of the two bitmaps (a missing bitmap
/// means all valid) and recounts null_count, so a result is null where either
/// input is. False when the memory is not available, with the error left by
/// @ref keep_refusal.
[[nodiscard]] inline bool and_validity(const dftu_series* a,
                                       const dftu_series* b, dftu_series* out) {
    if (!a->validity.block() && !b->validity.block()) return true;
    const std::size_t bytes = buffer_bytes(TypeId::Bool, out->length);
    BufferView v = or_empty(try_make_buffer(bytes));
    if (!v.block()) return false;
    std::uint8_t* dst = writable(v);
    const std::uint8_t* va = a->validity.block() ? a->validity.data() : nullptr;
    const std::uint8_t* vb = b->validity.block() ? b->validity.data() : nullptr;
    for (std::size_t i = 0; i < bytes; ++i)
        dst[i] = static_cast<std::uint8_t>((va ? va[i] : 0xFF) &
                                           (vb ? vb[i] : 0xFF));
    std::int64_t nulls = 0;
    for (std::int64_t i = 0; i < out->length; ++i)
        if (!((dst[i >> 3] >> (i & 7)) & 1)) ++nulls;
    if (nulls != 0) out->validity = std::move(v);
    out->null_count = nulls;
    return true;
}

/// A CHUNKED column over `chunks` (at least two, same type, none CHUNKED).
inline dftu_series* make_chunked(
    dstd::Vector<dftracer::utils::dstd::SharedPtr<dftu_series>> chunks) {
    auto* out = new dftu_series();
    adopt_type_from(*out, *chunks.front());
    out->encoding = Encoding::Chunked;
    out->data = new_buffer((chunks.size() + 1) * sizeof(std::int64_t));
    auto* starts = reinterpret_cast<std::int64_t*>(writable(out->data));
    std::int64_t at = 0;
    for (std::size_t k = 0; k < chunks.size(); ++k) {
        starts[k] = at;
        at += chunks[k]->length;
        out->null_count += dftu_series_null_count(chunks[k].get());
    }
    starts[chunks.size()] = at;
    out->length = at;
    out->nested.reserve(chunks.size());
    for (auto& c : chunks) out->nested.push_back({std::move(c), {}});
    return out;
}

/// A flat LargeList as a List over the same child and validity, its offsets
/// narrowed to 32 bits, so the List kernels serve both. Null when `v` is not
/// a flat LargeList, its offsets pass INT32_MAX or the memory is not available,
/// with that error left by @ref keep_refusal. The offsets are a copy of n + 1
/// integers; the child is shared.
inline dftu_series* narrow_large_list(const dftu_series* v) {
    if (!v || v->type != TypeId::LargeList || v->encoding != Encoding::Flat ||
        !v->child())
        return nullptr;
    const std::int64_t* wide = dftu_series_offsets64(v);
    if (!wide) return nullptr;
    const std::int64_t n = v->length;
    if (wide[0] < 0 || wide[n] > INT32_MAX) return nullptr;
    BufferView offsets = or_empty(try_make_buffer(
        static_cast<std::size_t>(n + 1) * sizeof(std::int32_t)));
    if (!offsets.block()) return nullptr;
    auto* out = new dftu_series();
    out->type = TypeId::List;
    out->encoding = Encoding::Flat;
    out->length = n;
    out->null_count = v->null_count;
    out->validity = v->validity;
    out->offsets = std::move(offsets);
    auto* narrow = reinterpret_cast<std::int32_t*>(writable(out->offsets));
    for (std::int64_t i = 0; i <= n; ++i)
        narrow[i] = static_cast<std::int32_t>(wide[i]);
    out->set_child(adopt_series(dftu_series_share(v->child().get())));
    return out;
}

/// A value column a kernel computed on the Float32 copy of a Float16 column,
/// cast back to Float16 (exact when the kernel only moves the half values).
/// Takes ownership of `out`.
inline dftu_series* as_half(dftu_series* out) {
    if (!out) return nullptr;
    dftu_series* half = dftu_series_cast(out, DFTU_TYPE_FLOAT16);
    dftu_series_free(out);
    return half;
}

/// The column that holds the type of `col` with its fields or child: `col`
/// itself, its first chunk, or the base of a SELECTION or DICTIONARY. It is
/// FLAT or CONSTANT, or a VIEW of texts.
inline const dftu_series* type_source(const dftu_series* col) {
    while (col->is_chunked() || col->encoding == Encoding::Selection ||
           col->encoding == Encoding::Dictionary) {
        if (col->nested.empty()) break;
        col = col->nested.front().series.get();
    }
    return col;
}

}  // namespace dataframe
}  // namespace utils
}  // namespace dftracer

/// Runs `call` on the List form of a LargeList `v` (see @ref narrow_large_list)
/// and returns its result; null for a LargeList past 32-bit offsets.
#define DFTU_LIST_OPERAND(v, narrow, call)                                  \
    do {                                                                    \
        if ((v) &&                                                          \
            (v)->type == ::dftracer::utils::dataframe::TypeId::LargeList) { \
            dftu_series* narrow =                                           \
                ::dftracer::utils::dataframe::narrow_large_list(v);         \
            if (!narrow) return nullptr;                                    \
            dftu_series* const result_ = call;                              \
            dftu_series_free(narrow);                                       \
            return result_;                                                 \
        }                                                                   \
    } while (0)

/// Items per task when a kernel fills a flat buffer in parallel.
inline constexpr std::int64_t FILL_GRAIN = std::int64_t{1} << 16;

/// A new flat column of `n` values of T (of type `type`) filled from `at(i)`
/// in parallel, straight into its buffer. NULL when the memory is not
/// available, with the error left by keep_refusal.
template <class T, class At>
dftu_series* dftu_fixed_column(dftracer::utils::dataframe::TypeId type,
                               std::int64_t n, At at) {
    dftu_series* const out = dftracer::utils::dataframe::new_flat(
        type, n, static_cast<std::size_t>(n) * sizeof(T));
    if (!out) return nullptr;
    auto* d =
        reinterpret_cast<T*>(dftracer::utils::dataframe::writable(out->data));
    dftracer::utils::dataframe::parallel_for(
        n, FILL_GRAIN, [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t i = b; i < e; ++i) d[i] = at(i);
        });
    return out;
}

/// A new flat Int64 column of `n` rows filled from `at(i)` in parallel.
template <class At>
dftu_series* dftu_int64_column(std::int64_t n, At at) {
    return dftu_fixed_column<std::int64_t>(
        dftracer::utils::dataframe::TypeId::Int64, n, at);
}

/// The per-chunk results of a row-wise kernel as one CHUNKED column (joined
/// when their types differ), or null when one of them is. Takes ownership of
/// `parts`.
dftu_series* dftu_chunk_results(
    dftracer::utils::dstd::Vector<dftu_series*>& parts);

/// The grain of a run over the chunks of a column: one chunk a task when the
/// chunks are small, else every chunk in turn, since a kernel spreads a large
/// chunk over all threads itself and a few chunks at once would hold only a
/// few threads.
inline std::int64_t chunk_task_grain(const dftu_series& v) {
    constexpr std::int64_t SMALL_CHUNK_ROWS = std::int64_t{1} << 17;
    const auto chunks = static_cast<std::int64_t>(v.nested.size());
    return chunks > 0 && v.length / chunks < SMALL_CHUNK_ROWS
               ? 1
               : std::max<std::int64_t>(chunks, 1);
}

/// `fn(chunk)` on each chunk of the CHUNKED `v`, the results kept as chunks
/// (see @ref chunk_task_grain). Null when any chunk's result is null; a refusal
/// of one is in the scope of the caller then.
template <class F>
dftu_series* dftu_map_chunks(const dftu_series& v, F&& fn) {
    dftracer::utils::dstd::Vector<dftu_series*> parts(v.nested.size(), nullptr);
    dftracer::utils::dataframe::TaskRefusals refusals;
    dftracer::utils::dataframe::parallel_for(
        static_cast<std::int64_t>(parts.size()), chunk_task_grain(v),
        [&](std::int64_t b, std::int64_t e) {
            for (std::int64_t k = b; k < e; ++k)
                refusals.run([&] {
                    parts[static_cast<std::size_t>(k)] =
                        fn(v.nested[static_cast<std::size_t>(k)].series.get());
                });
        });
    refusals.settle();
    return dftu_chunk_results(parts);
}

/// The seam for a row-wise kernel (output row i reads only input row i): on a
/// CHUNKED `v`, the entry runs on each chunk and the results are its chunks.
/// Placed first in the entry point, before DFTU_FLAT_INPUT. `fn` is the entry
/// itself,
/// `...` its remaining arguments.
#define DFTU_PER_CHUNK(v, fn, ...)                                      \
    do {                                                                \
        if ((v) && (v)->is_chunked())                                   \
            return ::dftu_map_chunks(*(v), [&](const dftu_series* c_) { \
                return fn(c_, ##__VA_ARGS__);                           \
            });                                                         \
    } while (0)

/// `fn(x, y)` on the matching rows of two operands of one length, at least
/// one CHUNKED, run per chunk and kept as chunks: a CHUNKED
/// operand gives its chunk (both on the same bounds), a FLAT one a slice.
/// `done` is false when the operands do not line up that way, or when a chunk
/// gives null for another reason than a refusal.
template <class F>
dftu_series* dftu_map_chunk_pairs(const dftu_series& a, const dftu_series& b,
                                  F&& fn, bool& done) {
    using dftracer::utils::dataframe::Encoding;
    done = false;
    const dftu_series& c = a.is_chunked() ? a : b;
    const auto* starts = reinterpret_cast<const std::int64_t*>(c.data.data());
    const std::size_t chunks = c.nested.size();
    auto lines_up = [&](const dftu_series& s) {
        if (!s.is_chunked()) return s.encoding == Encoding::Flat;
        const auto* own = reinterpret_cast<const std::int64_t*>(s.data.data());
        return s.nested.size() == chunks &&
               std::equal(starts, starts + chunks + 1, own);
    };
    if (a.length != b.length || !lines_up(a) || !lines_up(b)) return nullptr;
    dftracer::utils::dstd::Vector<dftu_series*> parts(chunks, nullptr);
    dftracer::utils::dataframe::TaskRefusals refusals;
    dftracer::utils::dataframe::parallel_for(
        static_cast<std::int64_t>(chunks), chunk_task_grain(c),
        [&](std::int64_t lo, std::int64_t hi) {
            for (std::int64_t k = lo; k < hi; ++k) {
                const auto i = static_cast<std::size_t>(k);
                const std::int64_t at = starts[i];
                const std::int64_t len = starts[i + 1] - at;
                auto side = [&](const dftu_series& s, dftu_series*& cut) {
                    if (s.is_chunked())
                        return static_cast<const dftu_series*>(
                            s.nested[i].series.get());
                    cut = dftu_series_slice(&s, at, len);
                    return static_cast<const dftu_series*>(cut);
                };
                refusals.run([&] {
                    dftu_series* cut_a = nullptr;
                    dftu_series* cut_b = nullptr;
                    const dftu_series* x = side(a, cut_a);
                    const dftu_series* y = side(b, cut_b);
                    if (x && y) parts[i] = fn(x, y);
                    if (cut_a) dftu_series_free(cut_a);
                    if (cut_b) dftu_series_free(cut_b);
                });
            }
        });
    const bool refused = !refusals.settle();
    dftu_series* const joined = dftu_chunk_results(parts);
    done = refused || joined != nullptr;
    return joined;
}

/// The two-operand form of DFTU_PER_CHUNK, placed before DFTU_FLAT_OPERAND:
/// `call` is the entry call spelled with `x_` and `y_` for the operands. A
/// null per-chunk result that is no refusal falls through to the flat path.
#define DFTU_PER_CHUNK_PAIR(a, b, call)                               \
    do {                                                              \
        if ((a) && (b) && ((a)->is_chunked() || (b)->is_chunked())) { \
            bool done_ = false;                                       \
            dftu_series* r_ = ::dftu_map_chunk_pairs(                 \
                *(a), *(b),                                           \
                [&](const dftu_series* x_, const dftu_series* y_) {   \
                    return call;                                      \
                },                                                    \
                done_);                                               \
            if (done_) return r_;                                     \
        }                                                             \
    } while (0)

/// The column that `values`, an elementwise op's result over the values of
/// the FLAT-valued DICTIONARY `v`, gives `v`: a DICTIONARY that shares `v`'s
/// code buffer and validity bitmap over `values`, typed as `values`. Its
/// `null_count` stays `v`'s own nulls; a null entry in `values` is seen through
/// `rowwise_nulls` and `dftu_series_null_count`. A Bool `values` is expanded
/// to a FLAT Bool column through the codes in one pass, since mask readers
/// take FLAT input. Takes ownership of `values`; null when `values` is null,
/// not FLAT or not as long as the values of `v`.
dftu_series* dftu_dictionary_elementwise(const dftu_series& v,
                                         dftu_series* values);

/// Whether every non-null row of the DICTIONARY `v`, or of the SELECTION that
/// an Arrow dictionary with int64 codes is, holds a code inside its values
/// column. The wrap and the Bool expansion read codes unchecked.
bool dftu_dictionary_codes_in_range(const dftu_series& v);

/// The seam for an op whose output row i reads only input row i and has one
/// value per input value: on a DICTIONARY over a FLAT values column, the entry
/// runs once on the values and the result keeps the codes (see
/// @ref dftu_dictionary_elementwise). A code outside the values on a valid row
/// gives null, as materializing would. Placed after the argument checks,
/// before DFTU_FLAT_OPERAND. `fn` is the entry itself, `...` its remaining
/// arguments.
#define DFTU_DICTIONARY_ELEMENTWISE(v, fn, ...)                           \
    do {                                                                  \
        if ((v) && (v)->is_flat_dictionary()) {                           \
            if (!::dftu_dictionary_codes_in_range(*(v))) return {};       \
            return ::dftu_dictionary_elementwise(                         \
                *(v), fn((v)->child().get() __VA_OPT__(, ) __VA_ARGS__)); \
        }                                                                 \
    } while (0)

/// A kernel that reads a column's buffers takes FLAT input. Placed first in a
/// C entry point, this runs the same entry on the materialized copy of a view
/// (a SELECTION or DICTIONARY over a base) and frees the copy; a FLAT input
/// falls through. `fn` is the entry itself, `...` its remaining arguments.
#define DFTU_FLAT_INPUT(v, fn, ...)                                          \
    do {                                                                     \
        if ((v)->encoding != ::dftracer::utils::dataframe::Encoding::Flat) { \
            using Result_ = decltype(fn(v, ##__VA_ARGS__));                  \
            dftu_series* flat_ =                                             \
                ::dftracer::utils::dataframe::operand_of<Result_>(           \
                    dftu_series_materialize, v);                             \
            if (!flat_) return Result_{};                                    \
            const Result_ result_ = fn(flat_, ##__VA_ARGS__);                \
            dftu_series_free(flat_);                                         \
            return result_;                                                  \
        }                                                                    \
    } while (0)

/// The same seam for a column operand in any position of an entry that gives a
/// handle: `call` is the full entry call spelled with `flat` where the operand
/// `v` goes.
#define DFTU_FLAT_OPERAND(v, flat, call)                                     \
    do {                                                                     \
        if ((v)->encoding != ::dftracer::utils::dataframe::Encoding::Flat) { \
            dftu_series* flat = dftu_series_materialize(v);                  \
            if (!flat) return nullptr;                                       \
            dftu_series* const result_ = call;                               \
            dftu_series_free(flat);                                          \
            return result_;                                                  \
        }                                                                    \
    } while (0)

/// The seam for a kernel with no Float16 lanes: a Float16 operand `v` runs
/// as its Float32 copy, which holds every half value exactly. `call` is the
/// full entry call spelled with `wide` where `v` goes; its result is returned
/// as it is, so a kernel whose output is a value column casts it back.
#define DFTU_HALF_OPERAND(v, wide, call)                                  \
    do {                                                                  \
        if ((v)->type == ::dftracer::utils::dataframe::TypeId::Float16) { \
            dftu_series* wide = dftu_series_cast(v, DFTU_TYPE_FLOAT32);   \
            if (!wide) return nullptr;                                    \
            dftu_series* const result_ = call;                            \
            dftu_series_free(wide);                                       \
            return result_;                                               \
        }                                                                 \
    } while (0)

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_COLUMN_DATA_H
