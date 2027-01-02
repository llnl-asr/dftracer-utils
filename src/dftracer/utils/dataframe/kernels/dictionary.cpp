// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/key_table.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/hash/hash.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <utility>

namespace dftracer::utils::dataframe {

Series dictionary_encode(const Series& v) {
    return Series{entry(dftu_series_dictionary_encode, v.handle())};
}

Series dictionary_from_codes(Series&& codes, Series&& values) {
    Series out = std::move(codes);
    dftu_series* h = out.handle();
    h->type = TypeId::String;
    h->params = TypeParams{};
    h->encoding = Encoding::Dictionary;
    h->set_child(adopt_series(values.release()));
    return out;
}

Series dictionary_from_codes(dstd::Span<const std::int32_t> codes,
                             Series&& values, const std::uint8_t* validity) {
    return dictionary_from_codes(
        Series::flat(TypeId::Int32, codes.data(),
                     static_cast<std::int64_t>(codes.size()), validity),
        std::move(values));
}

namespace {

// Rows per parallel_encode chunk; also the threshold below which the plain
// single-pass build runs (fan-out plus a merge pass is pure overhead there).
constexpr std::int64_t DICT_ENCODE_GRAIN = 1 << 16;

// Same output as the single-pass build (stable first-seen dict order, same
// codes), computed with two parallel passes: each chunk builds a local
// first-seen map, then the chunks are merged by picking, for each distinct
// value, the smallest global row index it first appeared at - that ordering
// is exactly what the serial single pass would have assigned. `Off` is the
// source column's offset width (int32 for String/Binary, int64 for
// LargeString/LargeBinary); the dictionary's own offsets are built at the
// same width, so a DICTIONARY-encoded Large column's child is still a
// Large-typed, wide-offset column downstream ops can read.
// A string of at most 16 bytes as two little-endian words (zero padded)
// and its length, so two strings compare as three integers.
struct ShortKey {
    std::uint64_t a = 0, b = 0;
    std::uint32_t len = 0;
    static ShortKey of(dstd::StringView s) {
        ShortKey k;
        k.len = static_cast<std::uint32_t>(s.size());
        if (s.size() >= 8) {
            std::memcpy(&k.a, s.data(), 8);
            std::memcpy(&k.b, s.data() + 8, s.size() - 8);
        } else {
            std::memcpy(&k.a, s.data(), s.size());
        }
        return k;
    }
    bool operator==(const ShortKey& o) const {
        return a == o.a && b == o.b && len == o.len;
    }
};
struct ShortKeyHash {
    std::uint64_t operator()(const ShortKey& k) const noexcept {
        std::size_t h = 0;
        dftracer::utils::dstd::hash_combine(
            h, dftracer::utils::dstd::hash::splitmix64(k.a));
        dftracer::utils::dstd::hash_combine(
            h, dftracer::utils::dstd::hash::splitmix64(k.b));
        dftracer::utils::dstd::hash_combine(h, k.len);
        return h;
    }
};

// The values of a dictionary in the making.
template <class Off>
struct DictionaryText {
    dstd::RawBuffer<Off> offsets;
    dstd::RawBuffer<char> text;

    dstd::Result<void> add(dstd::StringView s) {
        const std::size_t at = text.size();
        DFTRACER_UTILS_TRY_VOID(text.try_resize(at + s.size()));
        if (!s.empty()) std::memcpy(text.data() + at, s.data(), s.size());
        return offsets.try_push_back(static_cast<Off>(text.size()));
    }
};

template <class Off>
dstd::Result<void> dictionary_encode_parallel(const Off* off,
                                              dstd::StringView data,
                                              std::int64_t n,
                                              DictionaryText<Off>& dict,
                                              std::int32_t* codes) {
    // One hash per row: each chunk assigns local codes in its own table
    // and records them; the chunk dictionaries are then merged into the
    // global one in row order, as the serial pass would number them, and a
    // per-chunk remap turns local codes into global ones without touching the
    // strings again.
    const std::int64_t nchunks =
        (n + DICT_ENCODE_GRAIN - 1) / DICT_ENCODE_GRAIN;
    // A string of up to 16 bytes is keyed by its bytes as two words plus
    // its length (a whole-word hash and compare, no memcmp call); a longer
    // one by its bytes. Both share a chunk's local code space.
    struct Local {
        KeyTable<ShortKey, ShortKeyHash> shorts;
        KeyTable<dstd::StringView> longs;
        dstd::RawBuffer<std::int64_t> first_row;  // per local code
    };
    auto at = [&](std::int64_t i) {
        return dstd::StringView(data.data() + off[i],
                                static_cast<std::size_t>(off[i + 1] - off[i]));
    };
    dstd::Vector<Local> local(static_cast<std::size_t>(nchunks));
    TaskRefusals refused;
    parallel_for(n, DICT_ENCODE_GRAIN, [&](std::int64_t b, std::int64_t e) {
        if (refused.is_set()) return;
        Local& l = local[static_cast<std::size_t>(b / DICT_ENCODE_GRAIN)];
        for (std::int64_t i = b; i < e; ++i) {
            const dstd::StringView s = at(i);
            const auto next = static_cast<std::int32_t>(l.first_row.size());
            std::int32_t code =
                s.size() <= 16 ? l.shorts.try_find_or_add(ShortKey::of(s), next)
                               : l.longs.try_find_or_add(s, next);
            if (code < 0) {
                if (code == l.longs.REFUSED)
                    return refused.keep(s.size() <= 16 ? l.shorts.refusal()
                                                       : l.longs.refusal());
                if (!refused.push(l.first_row, i)) return;
                code = next;
            }
            codes[i] = code;
        }
    });
    DFTRACER_UTILS_TRY_VOID(refused.result());
    // The chunks hold their first rows in row order, so a value is numbered at
    // its first row.
    KeyTable<dstd::StringView> code_of;
    dstd::Vector<Scratch<std::int32_t>> remap(
        static_cast<std::size_t>(nchunks));
    for (std::size_t c = 0; c < local.size(); ++c) {
        const dstd::RawBuffer<std::int64_t>& rows = local[c].first_row;
        DFTRACER_UTILS_TRY(remap[c],
                           Scratch<std::int32_t>::try_make(rows.size()));
        for (std::size_t j = 0; j < rows.size(); ++j) {
            const dstd::StringView s = at(rows[j]);
            const auto next = static_cast<std::int32_t>(code_of.size());
            const std::int32_t code = code_of.try_find_or_add(s, next);
            if (code == code_of.REFUSED) return code_of.refusal();
            remap[c][j] = code < 0 ? next : code;
            if (code < 0) DFTRACER_UTILS_TRY_VOID(dict.add(s));
        }
    }
    parallel_for(n, DICT_ENCODE_GRAIN, [&](std::int64_t b, std::int64_t e) {
        const std::int32_t* const r =
            remap[static_cast<std::size_t>(b / DICT_ENCODE_GRAIN)].data();
        for (std::int64_t i = b; i < e; ++i) codes[i] = r[codes[i]];
    });
    return {};
}

template <class Off>
dstd::Result<Series> dictionary_encode_w(const dftu_series* v) {
    const Off* off = reinterpret_cast<const Off*>(offsets_of<Off>(*v).data());
    const dstd::StringView data(reinterpret_cast<const char*>(v->data.data()),
                                v->data.size());

    DFTRACER_UTILS_TRY(BufferView code_cells,
                       try_make_buffer(static_cast<std::size_t>(v->length) *
                                       sizeof(std::int32_t)));
    auto* const codes = reinterpret_cast<std::int32_t*>(writable(code_cells));
    DictionaryText<Off> dict;
    DFTRACER_UTILS_TRY_VOID(dict.offsets.try_push_back(0));
    if (parallel_backend_installed() && v->length > DICT_ENCODE_GRAIN) {
        DFTRACER_UTILS_TRY_VOID(
            dictionary_encode_parallel<Off>(off, data, v->length, dict, codes));
    } else {
        KeyTable<dstd::StringView> codes_of;
        for (std::int64_t i = 0; i < v->length; ++i) {
            dstd::StringView s(data.data() + off[i],
                               static_cast<std::size_t>(off[i + 1] - off[i]));
            const auto next = static_cast<std::int32_t>(codes_of.size());
            std::int32_t code = codes_of.try_find_or_add(s, next);
            if (code < 0) {
                if (code == codes_of.REFUSED) return codes_of.refusal();
                DFTRACER_UTILS_TRY_VOID(dict.add(s));
                code = next;
            }
            codes[i] = code;
        }
    }

    DFTRACER_UTILS_TRY(BufferView text,
                       try_copy_buffer(dict.text.data(), dict.text.size()));
    Series values =
        flat_over(v->type, std::move(text),
                  static_cast<std::int64_t>(dict.offsets.size() - 1));
    DFTRACER_UTILS_TRY(offsets_of<Off>(*values.handle()),
                       try_copy_buffer(dict.offsets.data(),
                                       dict.offsets.size() * sizeof(Off)));

    Series made = flat_over(v->type, std::move(code_cells), v->length);
    dftu_series& out = *made.handle();
    out.encoding = Encoding::Dictionary;
    out.null_count = v->null_count;
    out.validity = v->validity;
    out.set_child(adopt_series(values.release()));
    return made;
}

}  // namespace

}  // namespace dftracer::utils::dataframe

namespace {

// A FLAT Bool column of `values[codes[i]]`, null where `v` is null at i or
// the entry is null. One table read per row; the table has one byte per entry.
dftu_series* expand_bool_dictionary(const dftu_series& v,
                                    const dftu_series& values) {
    using namespace dftracer::utils::dataframe;
    constexpr std::uint8_t BIT = 1;
    constexpr std::uint8_t VALID = 2;
    const std::int64_t n = v.length;
    const std::uint8_t* bits =
        values.data.block() ? values.data.data() : nullptr;
    const std::uint8_t* entry_valid =
        values.null_count > 0 && values.validity.block()
            ? values.validity.data()
            : nullptr;
    auto table = or_empty(Scratch<std::uint8_t>::try_make(
        static_cast<std::size_t>(values.length)));
    if (!table.data()) return nullptr;
    for (std::int64_t k = 0; k < values.length; ++k) {
        const bool bit = bits && ((bits[k >> 3] >> (k & 7)) & 1);
        const bool valid =
            !entry_valid || ((entry_valid[k >> 3] >> (k & 7)) & 1);
        table[static_cast<std::size_t>(k)] =
            static_cast<std::uint8_t>((bit ? BIT : 0) | (valid ? VALID : 0));
    }
    const std::uint8_t* own = v.validity.block() ? v.validity.data() : nullptr;
    const auto* codes = reinterpret_cast<const std::int32_t*>(v.data.data());
    const std::size_t bytes = buffer_bytes(TypeId::Bool, n);

    Series made{new_bool_series(n)};
    if (!made.valid()) return nullptr;
    dftu_series* const out = made.handle();
    BufferView validity;
    if (own || entry_valid) {
        validity = or_empty(try_make_bitmap(n));
        if (!validity.block()) return nullptr;
    }
    std::uint8_t* ob = writable(out->data);
    std::uint8_t* ov = validity.block() ? writable(validity) : nullptr;
    // Whole bytes per task (8 rows), so no two tasks write one byte.
    const auto nbytes = static_cast<std::int64_t>(bytes);
    out->null_count = parallel_reduce<std::int64_t>(
        nbytes, std::int64_t{1} << 13, std::int64_t{0},
        [&](std::int64_t b0, std::int64_t b1) {
            std::int64_t nulls = 0;
            for (std::int64_t i = b0 * 8; i < std::min(n, b1 * 8); ++i) {
                if (own && !((own[i >> 3] >> (i & 7)) & 1)) {
                    ++nulls;
                    continue;
                }
                const std::uint8_t t =
                    table[static_cast<std::size_t>(codes[i])];
                if (!(t & VALID)) {
                    ++nulls;
                    continue;
                }
                const auto mask = static_cast<std::uint8_t>(1u << (i & 7));
                if (t & BIT) ob[i >> 3] |= mask;
                if (ov) ov[i >> 3] |= mask;
            }
            return nulls;
        },
        [](std::int64_t a, std::int64_t b) { return a + b; });
    if (out->null_count > 0) out->validity = std::move(validity);
    return made.release();
}

// `Code` is the unsigned type of the code width, so a negative code is past
// every values column.
template <class Code>
bool codes_in_range(const dftu_series& v) {
    if (v.length == 0) return true;
    const auto entries = static_cast<Code>(
        std::min(static_cast<std::uint64_t>(v.child()->length),
                 std::uint64_t{std::numeric_limits<Code>::max() / 2} + 1));
    const auto* codes = reinterpret_cast<const Code*>(v.data.data());
    // Most null rows hold a code in range too, so the bitmap is read only when
    // some row does not.
    Code outside = 0;
    for (std::int64_t i = 0; i < v.length; ++i) outside |= codes[i] >= entries;
    if (outside == 0) return true;
    if (v.null_count == 0 || !v.validity.block()) return false;
    const std::uint8_t* own = v.validity.data();
    for (std::int64_t i = 0; i < v.length; ++i)
        if (((own[i >> 3] >> (i & 7)) & 1) && codes[i] >= entries) return false;
    return true;
}

}  // namespace

bool dftu_dictionary_codes_in_range(const dftu_series& v) {
    return v.encoding == dftracer::utils::dataframe::Encoding::Selection
               ? codes_in_range<std::uint64_t>(v)
               : codes_in_range<std::uint32_t>(v);
}

dftu_series* dftu_dictionary_elementwise(const dftu_series& v,
                                         dftu_series* values) {
    using namespace dftracer::utils::dataframe;
    if (!values) return nullptr;
    auto owned = adopt_series(values);
    if (owned->encoding != Encoding::Flat || owned->length != v.child()->length)
        return nullptr;
    if (owned->type == TypeId::Bool) return expand_bool_dictionary(v, *owned);
    auto* out = new dftu_series();
    adopt_type_from(*out, *owned);
    out->encoding = Encoding::Dictionary;
    out->length = v.length;
    out->null_count = v.null_count;
    out->validity = v.validity;
    out->data = v.data;
    out->set_child(std::move(owned));
    return out;
}

dftu_series* dftu_series_dictionary_encode(const dftu_series* v) {
    const dftracer::utils::dataframe::EntryName entry_name("dictionary_encode");
    using namespace dftracer::utils::dataframe;
    if (!v) return nullptr;
    DFTU_FLAT_OPERAND(v, flat_v, dftu_series_dictionary_encode(flat_v));
    const TypeId base = narrow_varwidth_type(v->type);
    if (base != TypeId::String && base != TypeId::Binary) return nullptr;
    const bool wide = is_wide_offset_type(v->type);
    if (!v->offsets.block() || !v->data.block()) return nullptr;
    return or_null(wide ? dictionary_encode_w<std::int64_t>(v)
                        : dictionary_encode_w<std::int32_t>(v));
}
