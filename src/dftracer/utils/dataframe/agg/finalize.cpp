// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/decimal_arith.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/lost_digits.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/quantile_lerp.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/stats.h>
#include <dftracer/utils/dstd/big_endian.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

// An interval edge: the change of the depth at a time.
struct Edge {
    std::uint64_t at;
    std::int64_t change;
};

// `pts` is scratch.
dstd::Result<DepthSweep> sweep_deltas(const AggState::OccDeltas& deltas,
                                      dstd::RawBuffer<Edge>& pts) {
    DepthSweep out;
    if (deltas.empty()) return out;
    DFTRACER_UTILS_TRY_VOID(pts.try_resize(deltas.size()));
    std::transform(deltas.begin(), deltas.end(), pts.begin(),
                   [](const auto& d) { return Edge{d.first, d.second}; });
    std::sort(pts.begin(), pts.end(),
              [](const Edge& x, const Edge& y) { return x.at < y.at; });
    for (const Edge& e : pts) out.add(e.at, e.change);
    return out;
}

// KMV (bottom-k min-hash) distinct estimate: (k-1) / u_max, where u_max is the
// largest kept hash normalized to [0, 1). Exact (the kept count) while fewer
// than k distinct hashes have been seen.
//
// Bar-Yossef, Jayram, Kumar, Sivakumar, Trevisan, "Counting Distinct Elements
// in a Data Stream", RANDOM 2002.
double kmv_estimate(const KmvMap& m, std::size_t k) {
    if (k < 2 || m.size() < k) return static_cast<double>(m.size());
    const double u_max =
        static_cast<double>(m.rbegin()->first) / std::ldexp(1.0, 64);
    if (!(u_max > 0.0)) return static_cast<double>(m.size());
    return static_cast<double>(k - 1) / u_max;
}

// The null rows of a column.
struct Nulls {
    BufferView validity;  // none when no row is null
    std::int64_t count = 0;

    void give(Series& to) && {
        to.handle()->validity = std::move(validity);
        to.handle()->null_count = count;
    }
};

// Of `n` rows, those where `has(g)` is false.
template <class Has>
dstd::Result<Nulls> find_nulls(std::int64_t n, const Has& has) {
    Nulls out;
    std::int64_t g = 0;
    while (g < n && has(g)) ++g;
    if (g == n) return out;
    DFTRACER_UTILS_TRY(out.validity, try_make_bitmap(n));
    std::uint8_t* const bits = writable(out.validity);
    for (g = 0; g < n; ++g)
        if (has(g))
            bits[g >> 3] |= static_cast<std::uint8_t>(1u << (g & 7));
        else
            ++out.count;
    return out;
}

// A flat `type` column of `n` rows whose row g is `at(g)`, written straight
// into the column's buffer.
template <class T, class At>
dstd::Result<Series> filled_column(TypeId type, std::int64_t n, const At& at,
                                   Nulls nulls = {}) {
    DFTRACER_UTILS_TRY(
        BufferView cells,
        try_make_buffer(static_cast<std::size_t>(n) * sizeof(T)));
    T* const out = reinterpret_cast<T*>(writable(cells));
    for (std::int64_t g = 0; g < n; ++g) out[g] = at(g);
    Series made = flat_over(type, std::move(cells), n);
    std::move(nulls).give(made);
    return made;
}

// A flat column of `type` from 64-bit values: Date32 and Time32 narrow to 32
// bits. It takes the unit and the zone that `type` has.
template <class At>
dstd::Result<Series> temporal_column(const DataType& type, std::int64_t n,
                                     const At& at, Nulls nulls = {}) {
    const bool is_narrow =
        type.id == TypeId::Date32 || type.id == TypeId::Time32;
    const auto narrow = [&](std::int64_t g) {
        return static_cast<std::int32_t>(at(g));
    };
    DFTRACER_UTILS_TRY(
        Series made,
        is_narrow
            ? filled_column<std::int32_t>(type.id, n, narrow, std::move(nulls))
            : filled_column<std::int64_t>(type.id, n, at, std::move(nulls)));
    made.handle()->set_time_unit(type.time_unit());
    made.handle()->set_timezone(type.timezone());
    return made;
}

// A text column whose row g is `at(g)`.
template <class At>
dstd::Result<Series> filled_text(TypeId type, std::int64_t n, const At& at,
                                 Nulls nulls = {}) {
    std::size_t total = 0;
    for (std::int64_t g = 0; g < n; ++g) total += at(g).size();
    DFTRACER_UTILS_TRY(
        TextWriter out,
        TextWriter::try_make(type, static_cast<std::size_t>(n), total));
    for (std::int64_t g = 0; g < n; ++g) {
        out.append(at(g));
        out.end_row();
    }
    Series made = std::move(out).finish();
    std::move(nulls).give(made);
    return made;
}

}  // namespace

DataType field_data_type(const AggState& st, int fi) {
    if (fi < 0) return scalar(TypeId::Unknown);
    const std::size_t i = static_cast<std::size_t>(fi);
    const TypeId id =
        i < st.field_type.size() ? st.field_type[i] : TypeId::Unknown;
    const TimeUnit unit =
        i < st.field_time_unit.size() ? st.field_time_unit[i] : TimeUnit::Micro;
    DataType dt = scalar(id);
    if (id == TypeId::Timestamp || id == TypeId::Duration ||
        id == TypeId::Time32 || id == TypeId::Time64)
        dt.set_time_unit(unit);
    if (id == TypeId::Timestamp)
        dt.set_timezone(i < st.field_timezone.size() ? st.field_timezone[i]
                                                     : dstd::String());
    dt.set_json(i < st.field_json.size() && st.field_json[i] != 0);
    return dt;
}

namespace {

// A flat column of `type` whose row g is the `width` bytes at(g).
// A null key group holds no bytes; it still takes its slot of zeros so the
// groups after it stay at their own offsets.
template <class At>
dstd::Result<Series> bytes_column(const DataType& type, std::size_t width,
                                  std::int64_t n, const At& at) {
    DFTRACER_UTILS_TRY(BufferView cells,
                       try_make_buffer(static_cast<std::size_t>(n) * width));
    std::uint8_t* to = writable(cells);
    for (std::int64_t g = 0; g < n; ++g, to += width) {
        const dstd::StringView v = at(g);
        const std::size_t held = std::min(v.size(), width);
        if (held != 0) std::memcpy(to, v.data(), held);
        std::memset(to + held, 0, width - held);
    }
    Series made = flat_over(type.id, std::move(cells), n);
    made.handle()->set_fixed_size(static_cast<std::int32_t>(width));
    made.handle()->set_decimal(type.decimal_precision(), type.decimal_scale());
    return made;
}

const AggState::StringSet& set_at(const AggState& st, std::size_t slot,
                                  std::int64_t g) {
    return st.sets[static_cast<std::size_t>(g) * st.n_set + slot];
}

// Texts of a group, sorted. The next group reuses the room.
using SortedTexts = dstd::RawBuffer<dstd::StringView>;

template <class Less>
dstd::Result<void> sort_set(const AggState::StringSet& set, SortedTexts& out,
                            const Less& less) {
    DFTRACER_UTILS_TRY_VOID(out.try_resize(set.size()));
    std::copy(set.begin(), set.end(), out.begin());
    std::sort(out.begin(), out.end(), less);
    return {};
}

// The sets of spec `s` as one text column, each group's members sorted
// and joined by AGG_SET_SEP, the text written once in place.
dstd::Result<Series> set_text_column(const AggState& st, std::size_t s,
                                     std::int64_t ng) {
    const auto slot = static_cast<std::size_t>(st.spec_set[s]);
    // The joined length takes no order: the members and a separator between
    // each two.
    std::size_t total = 0;
    for (std::int64_t g = 0; g < ng; ++g) {
        const AggState::StringSet& gset = set_at(st, slot, g);
        for (const dstd::StringView x : gset) total += x.size();
        if (!gset.empty()) total += gset.size() - 1;
    }
    DFTRACER_UTILS_TRY(
        TextWriter out,
        TextWriter::try_make(TypeId::String, static_cast<std::size_t>(ng),
                             total));
    constexpr char SEPARATOR[] = {static_cast<char>(AGG_SET_SEP)};
    SortedTexts sorted;
    for (std::int64_t g = 0; g < ng; ++g) {
        DFTRACER_UTILS_TRY_VOID(
            sort_set(set_at(st, slot, g), sorted, std::less<>{}));
        // An empty string is a member, so the separator goes by position.
        for (std::size_t i = 0; i < sorted.size(); ++i) {
            if (i > 0) out.append({SEPARATOR, 1});
            out.append(sorted[i]);
        }
        out.end_row();
    }
    return std::move(out).finish();
}

// The places of the lists of spec `s`, of `size(g)` items each. An error when
// 32-bit offsets cannot count them.
struct ListPlaces {
    BufferView offsets;
    std::size_t items = 0;
};
template <class Size>
dstd::Result<ListPlaces> list_places(const AggState& st, std::size_t s,
                                     std::int64_t ng, const Size& size) {
    ListPlaces out;
    DFTRACER_UTILS_TRY(out.offsets,
                       try_make_buffer(static_cast<std::size_t>(ng + 1) *
                                       sizeof(std::int32_t)));
    auto* const at = reinterpret_cast<std::int32_t*>(writable(out.offsets));
    at[0] = 0;
    for (std::int64_t g = 0; g < ng; ++g) {
        out.items += size(g);
        at[g + 1] = static_cast<std::int32_t>(out.items);
    }
    std::uint64_t most = std::numeric_limits<std::int32_t>::max();
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::uint64_t set = agg_size_probe().list_column) most = set;
#endif
    if (out.items <= most) return out;
    return dstd::Error::from_format<
        "group_by: the lists of column '{}' hold {} values, more than "
        "the {} of one column">(dstd::Condition::InvalidArgument,
                                st.specs[s].out, out.items, most);
}

}  // namespace

// The two-variable readouts over one slot's central co-moments. Fewer than two
// pairs, or a column with no spread, gives 0.
double co_readout(AggOp op, const CoStat& c) {
    if (c.n < 2) return 0.0;
    const double n = static_cast<double>(c.n);
    const double cxy = c.cxy;
    const double cxx = c.cxx;
    const double cyy = c.cyy;
    auto corr = [&]() -> double {
        return cxx > 0.0 && cyy > 0.0 ? cxy / (std::sqrt(cxx) * std::sqrt(cyy))
                                      : 0.0;
    };
    auto slope = [&]() -> double { return cxx > 0.0 ? cxy / cxx : 0.0; };
    switch (op) {
        case AggOp::CovarPop:
            return cxy / n;
        case AggOp::CovarSamp:
            return cxy / (n - 1.0);
        case AggOp::Corr:
            return corr();
        case AggOp::RegrSlope:
            return slope();
        case AggOp::RegrIntercept:
            return c.mean_y() - slope() * c.mean_x();
        default:  // RegrR2
            return corr() * corr();
    }
}

namespace {

// The IEEE total order as an unsigned key: negative zero sorts before zero and
// NaN last, so the order of a float set never depends on hash order.
std::uint64_t total_order_key(double v) {
    std::uint64_t b = std::bit_cast<std::uint64_t>(v);
    return (b >> 63) ? ~b : (b | (std::uint64_t{1} << 63));
}

template <class T>
T parsed(dstd::StringView text) {
    T out{};
    if constexpr (std::is_floating_point_v<T>)
        dstd::from_chars_double(text, out);
    else
        dstd::from_chars(text, out);
    return out;
}
double parsed_float(dstd::StringView text) {
    return static_cast<double>(static_cast<float>(parsed<double>(text)));
}

// Calls `make` with how the text of a number of type `et` in a set gives its
// value, and with the order of the values.
template <class Make>
auto with_numbers(TypeId et, Make&& make) {
    switch (col_domain(et)) {
        case FieldStatDomain::F64: {
            const auto less = [](double a, double b) {
                return total_order_key(a) < total_order_key(b);
            };
            return et == TypeId::Float32 ? make(&parsed_float, less)
                                         : make(&parsed<double>, less);
        }
        case FieldStatDomain::U64:
            return make(&parsed<std::uint64_t>, std::less<>{});
        case FieldStatDomain::I64:
            break;
    }
    return make(&parsed<std::int64_t>, std::less<>{});
}

// The `n` items of the typed set of spec `spec` as a column. The set holds the
// text of each (decimal, shortest round-trip floats, 0/1 bools, the raw bytes
// of a Decimal128). `texts()` gives those that stay as they are, and
// `numbers(to, parse, less)` writes the values of the others, both in order.
template <class Texts, class Numbers>
dstd::Result<Series> set_items(const AggState& st, std::size_t spec,
                               std::int64_t n, const Texts& texts,
                               const Numbers& numbers) {
    const DataType type = agg_set_item_type(st, spec);
    if (type.id == TypeId::String || type.id == TypeId::Decimal128) {
        DFTRACER_UTILS_TRY(const dstd::Span<const dstd::StringView> all,
                           texts());
        const auto text_at = [&](std::int64_t i) {
            return all[static_cast<std::size_t>(i)];
        };
        return type.id == TypeId::String
                   ? filled_text(type.id, n, text_at)
                   : bytes_column(type, sizeof(I128), n, text_at);
    }
    DFTRACER_UTILS_TRY(
        BufferView cells,
        try_make_buffer(static_cast<std::size_t>(n) * sizeof(std::uint64_t)));
    with_numbers(agg_set_value_type(st, spec),
                 [&]<class T>(T parse(dstd::StringView), const auto& less) {
                     numbers(reinterpret_cast<T*>(writable(cells)), parse,
                             less);
                 });
    const auto value_at = [&](std::int64_t i) {
        return reinterpret_cast<const std::int64_t*>(cells.data())[i];
    };
    if (is_temporal_type(type.id)) return temporal_column(type, n, value_at);
    if (type.id != TypeId::Bool) return flat_over(type.id, std::move(cells), n);
    DFTRACER_UTILS_TRY(MarkedBits out, MarkedBits::try_make(n));
    for (std::int64_t i = 0; i < n; ++i) out.set(i, value_at(i) == 1);
    return out.finish();
}

// A typed SetUnion: each group's set as a list of the element type, ascending.
dstd::Result<Series> set_list_column(const AggState& st, std::size_t spec,
                                     std::int64_t ng) {
    const auto slot = static_cast<std::size_t>(st.spec_set[spec]);
    DFTRACER_UTILS_TRY(ListPlaces places,
                       list_places(st, spec, ng, [&](std::int64_t g) {
                           return set_at(st, slot, g).size();
                       }));
    SortedTexts all;
    const auto texts =
        [&]() -> dstd::Result<dstd::Span<const dstd::StringView>> {
        const bool is_text = agg_set_value_type(st, spec) == TypeId::String;
        SortedTexts sorted;
        DFTRACER_UTILS_TRY_VOID(all.try_reserve(places.items));
        for (std::int64_t g = 0; g < ng; ++g) {
            const AggState::StringSet& gset = set_at(st, slot, g);
            if (is_text)
                DFTRACER_UTILS_TRY_VOID(sort_set(gset, sorted, std::less<>{}));
            else
                DFTRACER_UTILS_TRY_VOID(sort_set(
                    gset, sorted, [](dstd::StringView a, dstd::StringView b) {
                        return load_i128(a.data()) < load_i128(b.data());
                    }));
            for (const dstd::StringView x : sorted) all.push_back(x);
        }
        return dstd::Span<const dstd::StringView>(all.data(), all.size());
    };
    // The values of each group, parsed straight into the child and sorted
    // there.
    const auto numbers = [&]<class T>(T* to, T parse(dstd::StringView),
                                      const auto& less) {
        for (std::int64_t g = 0; g < ng; ++g) {
            T* const from = to;
            for (const dstd::StringView x : set_at(st, slot, g))
                *to++ = parse(x);
            std::sort(from, to, less);
        }
    };
    DFTRACER_UTILS_TRY(
        Series items,
        set_items(st, spec, static_cast<std::int64_t>(places.items), texts,
                  numbers));
    return list_over(std::move(places.offsets), std::move(items), ng);
}

constexpr std::uint64_t SIGN_BIT = std::uint64_t{1} << 63;

// The bytes of `text` from `at` on as a number that compares as they do, with
// zeros for those that it lacks.
std::uint64_t text_word(dstd::StringView text, std::size_t at) {
    std::uint8_t bytes[sizeof(std::uint64_t)] = {};
    if (at < text.size())
        std::memcpy(bytes, text.data() + at,
                    std::min(text.size() - at, sizeof(bytes)));
    return dstd::read_be<std::uint64_t>(bytes);
}

}  // namespace

TypeId agg_set_value_type(const AggState& st, std::size_t spec) {
    const double p = st.specs[spec].param;
    if (p < 2.0) return TypeId::String;
    const auto type = static_cast<TypeId>(static_cast<int>(p) - 1);
    return type == TypeId::LargeString ? TypeId::String : type;
}

DataType agg_set_item_type(const AggState& st, std::size_t spec) {
    const TypeId type = agg_set_value_type(st, spec);
    const auto slot = static_cast<std::size_t>(st.spec_set[spec]);
    const DataType held =
        slot < st.set_elem_type.size() ? st.set_elem_type[slot] : DataType{};
    return set_union_element_type(held.id == type ? held : scalar(type));
}

dstd::Result<Series> agg_set_items(const AggState& st, std::size_t spec,
                                   dstd::Span<const dstd::StringView> texts) {
    return set_items(
        st, spec, static_cast<std::int64_t>(texts.size()),
        [&]() -> dstd::Result<dstd::Span<const dstd::StringView>> {
            return texts;
        },
        [&]<class T>(T* to, T parse(dstd::StringView), const auto&) {
            std::transform(texts.begin(), texts.end(), to, parse);
        });
}

ItemWords agg_set_words(TypeId type, dstd::StringView text) {
    if (type == TypeId::String) return {text_word(text, 0), text_word(text, 8)};
    if (type == TypeId::Decimal128) {
        const I128 v = load_i128(text.data());
        return {static_cast<std::uint64_t>(v >> 64) ^ SIGN_BIT,
                static_cast<std::uint64_t>(v)};
    }
    return with_numbers(type, [&]<class T>(T parse(dstd::StringView),
                                           const auto&) {
        const T value = parse(text);
        if constexpr (std::is_same_v<T, double>)
            return ItemWords{total_order_key(value), 0};
        else if constexpr (std::is_same_v<T, std::int64_t>)
            return ItemWords{static_cast<std::uint64_t>(value) ^ SIGN_BIT, 0};
        else
            return ItemWords{value, 0};
    });
}

ItemWords agg_list_words(const OrderKey& by) {
    // An integer that no double equals is beside the double next to it.
    const auto words = [](auto value) {
        return ItemWords{
            sortable_key(static_cast<double>(value)),
            static_cast<std::uint64_t>(lost_by_double(value)) ^ SIGN_BIT};
    };
    if (by.kind == 2) return words(std::bit_cast<std::int64_t>(by.bits));
    if (by.kind == 3) return words(by.bits);
    return {sortable_key(positive_zero(std::bit_cast<double>(by.bits))),
            SIGN_BIT};
}

// The error for a JSON key column past one column's text: JSON has no Large
// form.
static dstd::Error json_key_too_long(const dstd::SharedString& name,
                                     const Series& key) {
    return common::make_error<
               "group_by: the distinct values of JSON key column '{}' hold {} "
               "bytes, more than one column of JSON does">(
               common::ErrorCode::InvalidArgument, name.view(),
               key.handle()->data.size())
        .error();
}

namespace {

// The key column `k`. A state finalized without accumulating (empty stream) has
// no key layout; its column is text, so the schema is complete.
dstd::Result<Series> key_column(const AggState& st, std::size_t k,
                                const dstd::SharedString& name) {
    const std::int64_t ng = st.ngroups();
    if (k >= st.nkeys)
        return filled_text(TypeId::String, ng,
                           [](std::int64_t) { return dstd::StringView{}; });
    Nulls nulls;
    if (k < st.nkey_cols.size()) {
        const dstd::Vector<std::uint8_t>& null = st.nkey_cols[k];
        DFTRACER_UTILS_TRY(nulls, find_nulls(ng, [&](std::int64_t g) {
                               return null[static_cast<std::size_t>(g)] == 0;
                           }));
    }
    if (st.key_is_bytes[k]) {
        const TypeId kt =
            k < st.key_type.size() ? st.key_type[k] : TypeId::String;
        const auto text_at = [&](std::int64_t g) -> dstd::StringView {
            return st.skey_cols[k][static_cast<std::size_t>(g)];
        };
        if (kt == TypeId::FixedSizeBinary || kt == TypeId::Decimal128 ||
            kt == TypeId::Decimal256) {
            DataType type = scalar(kt);
            type.set_decimal(st.key_decimal_precision[k],
                             st.key_decimal_scale[k]);
            DFTRACER_UTILS_TRY(
                Series key,
                bytes_column(type,
                             static_cast<std::size_t>(st.key_byte_width[k]), ng,
                             text_at));
            std::move(nulls).give(key);
            return key;
        }
        // The seed path (agg_seed_begin) marks every key bytes-domain with a
        // placeholder key_type of Int64: it never sees the column's real type.
        const bool json = k < st.key_json.size() && st.key_json[k];
        const TypeId bt = !json && is_bytes_key_type(kt) ? kt : TypeId::String;
        DFTRACER_UTILS_TRY(Series key,
                           filled_text(bt, ng, text_at, std::move(nulls)));
        if (!json) return key;
        if (is_wide_offset_type(key.type()))
            return json_key_too_long(name, key);
        return key.as_json();
    }
    const FieldStatDomain kd =
        k < st.key_domain.size() ? st.key_domain[k] : FieldStatDomain::I64;
    const TypeId kt = k < st.key_type.size() ? st.key_type[k] : TypeId::Int64;
    const auto bits_at = [&](std::int64_t g) {
        return st.ikey_cols[k][static_cast<std::size_t>(g)];
    };
    if (kd == FieldStatDomain::U64)
        return filled_column<std::int64_t>(TypeId::Uint64, ng, bits_at,
                                           std::move(nulls));
    if (kd == FieldStatDomain::F64 && kt != TypeId::Float16)
        return filled_column<std::int64_t>(TypeId::Float64, ng, bits_at,
                                           std::move(nulls));
    // Keyed on the exact half->double promotion (see col_domain), so narrowing
    // back gives the bits of each value but the payload of a NaN.
    if (kd == FieldStatDomain::F64)
        return filled_column<std::uint16_t>(
            TypeId::Float16, ng,
            [&](std::int64_t g) {
                return float_to_half(
                    static_cast<float>(std::bit_cast<double>(bits_at(g))));
            },
            std::move(nulls));
    if (kt == TypeId::Bool) {
        DFTRACER_UTILS_TRY(MarkedBits key, MarkedBits::try_make(ng));
        for (std::int64_t g = 0; g < ng; ++g) key.set(g, bits_at(g) != 0);
        Series made = key.finish();
        std::move(nulls).give(made);
        return made;
    }
    // A key of time keeps its type, its unit and its zone.
    if (!is_temporal_type(kt))
        return filled_column<std::int64_t>(TypeId::Int64, ng, bits_at,
                                           std::move(nulls));
    DataType type = scalar(kt);
    type.set_time_unit(k < st.key_time_unit.size() ? st.key_time_unit[k]
                                                   : TimeUnit::Micro);
    if (k < st.key_timezone.size()) type.set_timezone(st.key_timezone[k]);
    return temporal_column(type, ng, bits_at, std::move(nulls));
}

double moment_of(AggOp op, const FieldStat& f) {
    switch (op) {
        case AggOp::SumSq:
            return f.sumsq();
        case AggOp::Mean:
            return f.mean();
        case AggOp::Var:
            return f.variance(true);
        case AggOp::Std:
            return f.stddev(true);
        case AggOp::Skew:
            return f.skewness();
        case AggOp::SkewUnbiased:
            return f.skewness_unbiased();
        case AggOp::KurtUnbiased:
            return f.kurtosis_unbiased();
        default:
            return f.kurtosis();
    }
}

// One list<struct{lo,hi,count}> row per group, from the occupied bins of the
// shared sketch (same shape the View emits).
template <class SketchAt>
dstd::Result<Series> histogram_column(const AggState& st, std::size_t s,
                                      const SketchAt& sketch_at) {
    const std::int64_t ng = st.ngroups();
    DFTRACER_UTILS_TRY(ListPlaces places,
                       list_places(st, s, ng, [&](std::int64_t g) {
                           const DDSketch* const sketch = sketch_at(g);
                           return sketch ? sketch->occupied_bins() : 0;
                       }));
    const auto n = static_cast<std::int64_t>(places.items);
    const std::size_t bytes = places.items * sizeof(std::uint64_t);
    DFTRACER_UTILS_TRY(BufferView lower, try_make_buffer(bytes));
    DFTRACER_UTILS_TRY(BufferView upper, try_make_buffer(bytes));
    DFTRACER_UTILS_TRY(BufferView count, try_make_buffer(bytes));
    auto* lo = reinterpret_cast<double*>(writable(lower));
    auto* hi = reinterpret_cast<double*>(writable(upper));
    auto* of = reinterpret_cast<std::uint64_t*>(writable(count));
    for (std::int64_t g = 0; g < ng; ++g) {
        const DDSketch* const sketch = sketch_at(g);
        if (sketch == nullptr) continue;
        for (const HistogramBin& bin : sketch->bins()) {
            *lo++ = bin.lower;
            *hi++ = bin.upper;
            *of++ = bin.count;
        }
    }
    dstd::Vector<Series> fields;
    fields.push_back(flat_over(TypeId::Float64, std::move(lower), n));
    fields.push_back(flat_over(TypeId::Float64, std::move(upper), n));
    fields.push_back(flat_over(TypeId::Uint64, std::move(count), n));
    return list_over(std::move(places.offsets),
                     Series::structs({"lo", "hi", "count"}, std::move(fields)),
                     ng);
}

// list<struct{value, count}>, heaviest first, value breaking ties.
dstd::Result<Series> heavy_hitters_column(const AggState& st, std::size_t s) {
    const std::int64_t ng = st.ngroups();
    const auto at = [&](std::int64_t g) -> const SpaceSavingMap& {
        return st.ss_counters[static_cast<std::size_t>(g) * st.n_ss +
                              static_cast<std::size_t>(st.spec_ss[s])];
    };
    DFTRACER_UTILS_TRY(
        ListPlaces places,
        list_places(st, s, ng, [&](std::int64_t g) { return at(g).size(); }));
    std::size_t total = 0;
    for (std::int64_t g = 0; g < ng; ++g)
        for (const auto& [value, count] : at(g)) total += value.size();
    DFTRACER_UTILS_TRY(
        TextWriter values,
        TextWriter::try_make(TypeId::String, places.items, total));
    DFTRACER_UTILS_TRY(BufferView counts,
                       try_make_buffer(places.items * sizeof(std::uint64_t)));
    auto* to = reinterpret_cast<std::uint64_t*>(writable(counts));
    dstd::RawBuffer<const SpaceSavingMap::value_type*> sorted;
    for (std::int64_t g = 0; g < ng; ++g) {
        sorted.clear();
        for (const auto& counter : at(g))
            DFTRACER_UTILS_TRY_VOID(sorted.try_push_back(&counter));
        std::sort(sorted.begin(), sorted.end(),
                  [](const auto* a, const auto* b) {
                      if (a->second != b->second) return a->second > b->second;
                      return a->first < b->first;
                  });
        for (const auto* counter : sorted) {
            values.append(counter->first);
            values.end_row();
            *to++ = counter->second;
        }
    }
    const auto n = static_cast<std::int64_t>(places.items);
    dstd::Vector<Series> fields;
    fields.push_back(std::move(values).finish());
    fields.push_back(flat_over(TypeId::Uint64, std::move(counts), n));
    return list_over(std::move(places.offsets),
                     Series::structs({"value", "count"}, std::move(fields)),
                     ng);
}

// One list<string> column. `read(g, texts)` leaves the `size(g)` texts of a
// group in order.
template <class Size, class Read>
dstd::Result<Series> texts_column(const AggState& st, std::size_t s,
                                  const Size& size, const Read& read) {
    const std::int64_t ng = st.ngroups();
    DFTRACER_UTILS_TRY(ListPlaces places, list_places(st, s, ng, size));
    SortedTexts all, texts;
    DFTRACER_UTILS_TRY_VOID(all.try_reserve(places.items));
    for (std::int64_t g = 0; g < ng; ++g) {
        DFTRACER_UTILS_TRY_VOID(texts.try_resize(size(g)));
        DFTRACER_UTILS_TRY_VOID(read(g, texts));
        for (const dstd::StringView x : texts) all.push_back(x);
    }
    DFTRACER_UTILS_TRY(
        Series child,
        filled_text(
            TypeId::String, static_cast<std::int64_t>(places.items),
            [&](std::int64_t i) { return all[static_cast<std::size_t>(i)]; }));
    return list_over(std::move(places.offsets), std::move(child), ng);
}

// The values that a sample kept, sorted.
dstd::Result<Series> sample_column(const AggState& st, std::size_t s) {
    const auto at = [&](std::int64_t g) -> const KmvMap& {
        return st.kmv[static_cast<std::size_t>(g) * st.n_kmv +
                      static_cast<std::size_t>(st.spec_kmv[s])];
    };
    return texts_column(
        st, s, [&](std::int64_t g) { return at(g).size(); },
        [&](std::int64_t g, SortedTexts& out) -> dstd::Result<void> {
            std::transform(at(g).begin(), at(g).end(), out.begin(),
                           [](const auto& kept) -> dstd::StringView {
                               return kept.second;
                           });
            std::sort(out.begin(), out.end());
            return {};
        });
}

// The values of a ListSorted, TopK or BottomK in readout order.
dstd::Result<Series> ordered_column(const AggState& st, std::size_t s) {
    const auto slot = static_cast<std::size_t>(st.spec_lst[s]);
    const ListKind kind = st.lst_kind[slot];
    const std::size_t k = st.lst_k[slot];
    const auto at = [&](std::int64_t g) -> const ListItems& {
        return st.lst[static_cast<std::size_t>(g) * st.n_lst + slot];
    };
    dstd::RawBuffer<const ListItem*> sorted;
    return texts_column(
        st, s,
        [&](std::int64_t g) {
            return k > 0 ? std::min(k, at(g).size()) : at(g).size();
        },
        [&](std::int64_t g, SortedTexts& out) -> dstd::Result<void> {
            DFTRACER_UTILS_TRY_VOID(sorted.try_resize(at(g).size()));
            std::transform(at(g).begin(), at(g).end(), sorted.begin(),
                           [](const ListItem& item) { return &item; });
            std::sort(sorted.begin(), sorted.end(),
                      [&](const ListItem* a, const ListItem* b) {
                          return list_item_less(kind, *a, *b);
                      });
            for (std::size_t i = 0; i < out.size(); ++i)
                out[i] = sorted[i]->second;
            return {};
        });
}

dstd::Result<Series> occupancy_column(const AggState& st, std::size_t s) {
    const std::int64_t ng = st.ngroups();
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<double>::try_make(ng));
    dstd::RawBuffer<Edge> edges;
    for (std::int64_t g = 0; g < ng; ++g) {
        DFTRACER_UTILS_TRY(
            const DepthSweep sweep,
            sweep_deltas(
                st.occ_deltas[static_cast<std::size_t>(g) * st.n_occ +
                              static_cast<std::size_t>(st.spec_occ[s])],
                edges));
        out.set(g, agg_occupancy(st, s, g, sweep));
    }
    return std::move(out).finish(TypeId::Float64);
}

dstd::Result<Series> bitwise_column(const AggState& st, std::size_t s) {
    const std::int64_t ng = st.ngroups();
    const auto slot = static_cast<std::size_t>(st.spec_bw[s]);
    TypeId t =
        st.bw_type[slot] != TypeId::Unknown ? st.bw_type[slot] : TypeId::Int64;
    if (st.bw_sign[slot] & BW_MIXED)
        t = st.bw_sign[slot] & BW_BIG ? TypeId::Uint64 : TypeId::Int64;
    const auto at = [&](std::int64_t g) {
        return static_cast<std::size_t>(g) * st.n_bw + slot;
    };
    DFTRACER_UTILS_TRY(Nulls nulls, find_nulls(ng, [&](std::int64_t g) {
                           return st.bw_seen[at(g)] != 0;
                       }));
    const auto cells = [&]<class T>(T) {
        return filled_column<T>(
            t, ng,
            [&](std::int64_t g) {
                return st.bw_seen[at(g)] ? static_cast<T>(st.bw_acc[at(g)])
                                         : T{};
            },
            std::move(nulls));
    };
    switch (t) {
        case TypeId::Int8:
        case TypeId::Uint8:
            return cells(std::uint8_t{});
        case TypeId::Int16:
        case TypeId::Uint16:
            return cells(std::uint16_t{});
        case TypeId::Int32:
        case TypeId::Uint32:
            return cells(std::uint32_t{});
        case TypeId::Bool:
            break;
        default:
            return cells(std::uint64_t{});
    }
    DFTRACER_UTILS_TRY(MarkedBits bits, MarkedBits::try_make(ng));
    for (std::int64_t g = 0; g < ng; ++g)
        if (st.bw_seen[at(g)]) bits.set(g, (st.bw_acc[at(g)] & 1) != 0);
    return bits.finish();
}

// The cells of the first or the last value of each group: null for a group
// with no present value.
dstd::Result<Series> end_column(const AggState& st, std::size_t s) {
    const AggSpec& sp = st.specs[s];
    const std::int64_t ng = st.ngroups();
    const int fi = st.spec_field[s];
    const auto field = static_cast<std::size_t>(fi);
    const bool first = sp.op == AggOp::First;
    const dstd::Vector<std::uint64_t>& bits = first ? st.fl_first : st.fl_last;
    const dstd::Vector<dstd::String>& strs =
        first ? st.fl_first_s : st.fl_last_s;
    const dstd::Vector<std::int64_t>& idx =
        first ? st.fl_first_idx : st.fl_last_idx;
    const auto slot = [&](std::int64_t g) {
        return static_cast<std::size_t>(g) * st.nf + field;
    };
    const auto has = [&](std::int64_t g) { return idx[slot(g)] >= 0; };
    DFTRACER_UTILS_TRY(Nulls nulls, find_nulls(ng, has));
    if (fi >= 0 && st.field_is_str[field])
        return filled_text(
            st.field_type[field], ng,
            [&](std::int64_t g) -> dstd::StringView {
                return has(g) ? dstd::StringView(strs[slot(g)])
                              : dstd::StringView{};
            },
            std::move(nulls));
    const DataType want =
        agg_output_type(sp.op, field_data_type(st, fi), sp.param);
    const auto word = [&](std::int64_t g) { return bits[slot(g)]; };
    const FieldStatDomain dom =
        fi >= 0 ? st.field_domain[field] : FieldStatDomain::I64;
    if (dom == FieldStatDomain::F64 && want.id == TypeId::Float32)
        return filled_column<float>(
            TypeId::Float32, ng,
            [&](std::int64_t g) {
                return static_cast<float>(std::bit_cast<double>(word(g)));
            },
            std::move(nulls));
    if (dom == FieldStatDomain::I64 && is_temporal_type(want.id))
        return temporal_column(
            want, ng,
            [&](std::int64_t g) {
                return std::bit_cast<std::int64_t>(word(g));
            },
            std::move(nulls));
    return filled_column<std::uint64_t>(
        dom == FieldStatDomain::F64   ? TypeId::Float64
        : dom == FieldStatDomain::U64 ? TypeId::Uint64
                                      : TypeId::Int64,
        ng, word, std::move(nulls));
}

dstd::Result<Series> extreme_or_sum_column(const AggState& st, std::size_t s) {
    const AggSpec& sp = st.specs[s];
    const std::int64_t ng = st.ngroups();
    const int fi = st.spec_field[s];
    const auto field = static_cast<std::size_t>(fi);
    const FieldStatDomain dom =
        fi >= 0 ? st.field_domain[field] : FieldStatDomain::I64;
    const auto stat = [&](std::int64_t g) {
        return st.field_stat(static_cast<std::size_t>(g) * st.nf + field);
    };
    // A light state with no wrapped integer sum holds each cell's value in one
    // word, which is read without the field stat.
    const bool direct = st.light_on && st.light_carry.empty() && fi >= 0;
    const std::uint8_t cell = sp.op == AggOp::Sum   ? AggState::LIGHT_SUM
                              : sp.op == AggOp::Min ? AggState::LIGHT_MIN
                                                    : AggState::LIGHT_MAX;
    const auto word = [&](std::int64_t g) {
        return st.light_word(static_cast<std::size_t>(g), field, cell);
    };
    const auto exact_at = [&](std::int64_t g) -> std::int64_t {
        if (direct) return std::bit_cast<std::int64_t>(word(g));
        const FieldStat f = stat(g);
        return sp.op == AggOp::Sum   ? f.esum
               : sp.op == AggOp::Min ? f.emin
                                     : f.emax;
    };
    const auto approx_at = [&](std::int64_t g) -> double {
        if (direct) return std::bit_cast<double>(word(g));
        const FieldStat f = stat(g);
        return sp.op == AggOp::Sum   ? f.exact_sum()
               : sp.op == AggOp::Min ? f.min
                                     : f.max;
    };
    // A group with no present value has no minimum or maximum: null, not the
    // accumulator's seed. Its sum is 0, as SQL and pandas report it. An
    // integer sum that overflowed its type is null.
    Nulls nulls;
    if (sp.op != AggOp::Sum || dom != FieldStatDomain::F64)
        DFTRACER_UTILS_TRY_VOID([&]() -> dstd::Result<void> {
            DFTRACER_UTILS_TRY(
                nulls, find_nulls(ng, [&](std::int64_t g) {
                    if (sp.op == AggOp::Sum)
                        return direct || stat(g).esum_fits();
                    return direct ? st.light_count(static_cast<std::size_t>(g),
                                                   field) != 0
                                  : stat(g).n > 0;
                }));
            return {};
        }());
    const DataType want =
        agg_output_type(sp.op, field_data_type(st, fi), sp.param);
    if (dom == FieldStatDomain::I64 && is_temporal_type(want.id))
        return temporal_column(want, ng, exact_at, std::move(nulls));
    if (dom != FieldStatDomain::F64)
        return filled_column<std::int64_t>(
            dom == FieldStatDomain::U64 ? TypeId::Uint64 : TypeId::Int64, ng,
            exact_at, std::move(nulls));
    if (want.id == TypeId::Float32)
        return filled_column<float>(
            TypeId::Float32, ng,
            [&](std::int64_t g) { return static_cast<float>(approx_at(g)); },
            std::move(nulls));
    return filled_column<double>(TypeId::Float64, ng, approx_at,
                                 std::move(nulls));
}

// Mean, Var, Std and the skew and kurtosis of a field.
dstd::Result<Series> moment_column(const AggState& st, std::size_t s) {
    const AggSpec& sp = st.specs[s];
    const std::int64_t ng = st.ngroups();
    const int fi = st.spec_field[s];
    const auto field = static_cast<std::size_t>(fi);
    const auto stat = [&](std::int64_t g) {
        return st.field_stat(static_cast<std::size_t>(g) * st.nf + field);
    };
    // The pandas estimators return NaN even for an empty group.
    const std::uint64_t needed =
        sp.op == AggOp::Var || sp.op == AggOp::Std                     ? 2
        : sp.op == AggOp::SkewUnbiased || sp.op == AggOp::KurtUnbiased ? 0
                                                                       : 1;
    const DataType want =
        agg_output_type(sp.op, field_data_type(st, fi), sp.param);
    if (is_temporal_type(want.id) || want.id == TypeId::Float32) {
        DFTRACER_UTILS_TRY(Nulls nulls, find_nulls(ng, [&](std::int64_t g) {
                               return stat(g).n >= needed;
                           }));
        if (is_temporal_type(want.id))
            return temporal_column(
                want, ng, [&](std::int64_t g) { return stat(g).mean_int(); },
                std::move(nulls));
        // pandas divides a float32 sum by a float32 count.
        return filled_column<float>(
            TypeId::Float32, ng,
            [&](std::int64_t g) {
                const FieldStat& f = stat(g);
                return f.n == 0 ? 0.0F : float32_mean(f.total(), f.n);
            },
            std::move(nulls));
    }
    // The mean of a light float field is its sum word over its count.
    const bool light_mean = st.light_on && fi >= 0 && sp.op == AggOp::Mean &&
                            st.field_domain[field] == FieldStatDomain::F64;
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<double>::try_make(ng, 0.0));
    for (std::int64_t g = 0; g < ng; ++g) {
        if (light_mean) {
            const auto slot = static_cast<std::size_t>(g);
            const std::uint64_t held = st.light_count(slot, field);
            if (held != 0)
                out.set(g, std::bit_cast<double>(st.light_word(
                               slot, field, AggState::LIGHT_SUM)) /
                               static_cast<double>(held));
            continue;
        }
        const FieldStat f = stat(g);
        out[g] = moment_of(sp.op, f);
        if (f.n >= needed && (sp.op == AggOp::Mean || !f.spread_lost()))
            out.mark(g);
    }
    return std::move(out).finish(TypeId::Float64);
}

dstd::Result<Series> spec_column(const AggState& st, std::size_t s) {
    const AggSpec& sp = st.specs[s];
    const std::int64_t ng = st.ngroups();
    const int fi = st.spec_field[s];
    const auto at = [](std::int64_t g, std::size_t count, int slot) {
        return static_cast<std::size_t>(g) * count +
               static_cast<std::size_t>(slot);
    };
    // The groups that lost the spread of the field have no such value.
    const auto lost_spread = [&]() -> dstd::Result<Nulls> {
        if (fi < 0 || st.light_on) return Nulls{};
        return find_nulls(ng, [&](std::int64_t g) {
            return !st.field_stat(at(g, st.nf, fi)).spread_lost();
        });
    };
    const int shared =
        fi >= 0 ? st.field_sketch[static_cast<std::size_t>(fi)] : -1;
    const auto sketch_at = [&](std::int64_t g) -> const DDSketch* {
        return shared >= 0 ? &st.sketches[at(g, st.n_sketch, shared)] : nullptr;
    };
    switch (sp.op) {
        case AggOp::Udaf:
            return st.udaf_column(s);
        case AggOp::Pct: {
            DFTRACER_UTILS_TRY(Nulls nulls, lost_spread());
            return filled_column<double>(
                TypeId::Float64, ng,
                [&](std::int64_t g) {
                    const DDSketch* const sketch = sketch_at(g);
                    return sketch ? sketch->quantile(sp.param) : 0.0;
                },
                std::move(nulls));
        }
        case AggOp::Hist: {
            DFTRACER_UTILS_TRY(Nulls nulls, lost_spread());
            DFTRACER_UTILS_TRY(Series bins, histogram_column(st, s, sketch_at));
            std::move(nulls).give(bins);
            return bins;
        }
        case AggOp::First:
        case AggOp::Last:
            return end_column(st, s);
        case AggOp::SumSq: {
            DFTRACER_UTILS_TRY(Nulls nulls, lost_spread());
            return filled_column<double>(
                TypeId::Float64, ng,
                [&](std::int64_t g) {
                    return moment_of(sp.op, st.field_stat(at(g, st.nf, fi)));
                },
                std::move(nulls));
        }
        case AggOp::ArgMaxPos:
        case AggOp::ArgMinPos: {
            const int slot = st.spec_apos[s];
            DFTRACER_UTILS_TRY(auto out,
                               MarkedColumn<std::int64_t>::try_make(ng, 0));
            for (std::int64_t g = 0; g < ng; ++g)
                if (st.apos_dom[at(g, st.n_apos, slot)] != 0)
                    out.set(g, st.apos_rank[at(g, st.n_apos, slot)]);
            return std::move(out).finish(TypeId::Int64);
        }
        case AggOp::ArgMax:
        case AggOp::ArgMin:
            return filled_text(
                TypeId::String, ng, [&](std::int64_t g) -> dstd::StringView {
                    if (!st.arg_has[at(g, st.n_arg, st.spec_arg[s])]) return {};
                    return st
                        .arg_repr[at(g, st.n_arg_repr, st.spec_arg_repr[s])];
                });
        case AggOp::BitwiseAnd:
        case AggOp::BitwiseOr:
        case AggOp::BitwiseXor:
            return bitwise_column(st, s);
        case AggOp::BitOr:
            return filled_column<std::uint64_t>(
                TypeId::Uint64, ng, [&](std::int64_t g) {
                    return st.bitor_acc[at(g, st.n_bitor, st.spec_bitor[s])];
                });
        case AggOp::Prod:
            return filled_column<double>(
                TypeId::Float64, ng, [&](std::int64_t g) {
                    return st.prod_acc[at(g, st.n_prod, st.spec_prod[s])];
                });
        case AggOp::Quantile: {
            DFTRACER_UTILS_TRY(auto out,
                               MarkedColumn<double>::try_make(ng, 0.0));
            // The rank of a value reorders them.
            dstd::RawBuffer<double> values;
            for (std::int64_t g = 0; g < ng; ++g) {
                const dstd::Vector<double>& held =
                    st.qv[at(g, st.n_qv, st.spec_qv[s])];
                if (held.empty()) continue;
                DFTRACER_UTILS_TRY_VOID(values.try_resize(held.size()));
                std::copy(held.begin(), held.end(), values.begin());
                out.set(
                    g, quantile_of(values, sp.param, sp.interp, true, sp.form));
            }
            return std::move(out).finish(TypeId::Float64);
        }
        case AggOp::SketchQuantile: {
            DFTRACER_UTILS_TRY(auto out,
                               MarkedColumn<double>::try_make(ng, 0.0));
            for (std::int64_t g = 0; g < ng; ++g)
                if (const MergeSketch& m =
                        st.msk[at(g, st.n_msk, st.spec_msk[s])];
                    !m.empty())
                    out.set(g, m.quantile(sp.param));
            return std::move(out).finish(TypeId::Float64);
        }
        case AggOp::Distinct: {
            const int slot = st.spec_kmv[s];
            const std::size_t k = st.kmv_k[static_cast<std::size_t>(slot)];
            return filled_column<std::int64_t>(
                TypeId::Int64, ng, [&](std::int64_t g) {
                    return static_cast<std::int64_t>(std::llround(
                        kmv_estimate(st.kmv[at(g, st.n_kmv, slot)], k)));
                });
        }
        case AggOp::Sample:
            return sample_column(st, s);
        case AggOp::ListSorted:
        case AggOp::TopK:
        case AggOp::BottomK:
            return ordered_column(st, s);
        case AggOp::ApproxTopK:
            return heavy_hitters_column(st, s);
        case AggOp::Corr:
        case AggOp::CovarPop:
        case AggOp::CovarSamp:
        case AggOp::RegrSlope:
        case AggOp::RegrIntercept:
        case AggOp::RegrR2:
            return filled_column<double>(
                TypeId::Float64, ng, [&](std::int64_t g) {
                    return co_readout(sp.op,
                                      st.co[at(g, st.n_co, st.spec_co[s])]);
                });
        case AggOp::SetUnion:
            return set_typed(sp) ? set_list_column(st, s, ng)
                                 : set_text_column(st, s, ng);
        case AggOp::Busy:
        case AggOp::Concurrency:
        case AggOp::Utilization:
        case AggOp::Active:
            return occupancy_column(st, s);
        case AggOp::Count:
            return filled_column<std::int64_t>(
                TypeId::Int64, ng, [&](std::int64_t g) {
                    return static_cast<std::int64_t>(
                        st.counts[static_cast<std::size_t>(g)]);
                });
        case AggOp::CountValid:
            return filled_column<std::int64_t>(
                TypeId::Int64, ng, [&](std::int64_t g) {
                    return static_cast<std::int64_t>(
                        st.field_stat(at(g, st.nf, fi)).n);
                });
        case AggOp::Sum:
        case AggOp::Min:
        case AggOp::Max:
            return extreme_or_sum_column(st, s);
        case AggOp::Mean:
        case AggOp::Var:
        case AggOp::Std:
        case AggOp::Skew:
        case AggOp::Kurt:
        case AggOp::SkewUnbiased:
        case AggOp::KurtUnbiased:
            return moment_column(st, s);
    }
    return dstd::Error::from_format<"group_by: no aggregate has the code {}">(
        dstd::Condition::Internal, static_cast<int>(sp.op));
}

// The column of the dyn reduction `d` of the name `id`, which is NO_DYN_ID for
// a name that this state never saw: the cells are then empty.
dstd::Result<Series> dyn_column(const AggState& st, const AggDynSpec& d,
                                std::uint32_t id, FieldStatDomain dom) {
    const std::int64_t ng = st.ngroups();
    const bool have = id != AggState::NO_DYN_ID;
    if (d.op == AggOp::Pct)
        return filled_column<double>(TypeId::Float64, ng, [&](std::int64_t g) {
            const DDSketch* const sketch =
                have ? dyn_find_sketch(
                           st.dyn_sketch[static_cast<std::size_t>(g)], id)
                     : nullptr;
            return sketch ? sketch->quantile(d.param) : 0.0;
        });
    const auto stat_at = [&](std::int64_t g, FieldStat& cell) {
        return have && st.dyn_stat_at(g, id, cell);
    };
    if (d.op == AggOp::Count)
        return filled_column<std::int64_t>(
            TypeId::Int64, ng, [&](std::int64_t g) {
                FieldStat f;
                return stat_at(g, f) ? static_cast<std::int64_t>(f.n) : 0;
            });
    const bool is_extreme = d.op == AggOp::Min || d.op == AggOp::Max;
    if ((d.op == AggOp::Sum || is_extreme) && dom != FieldStatDomain::F64) {
        DFTRACER_UTILS_TRY(Nulls nulls, find_nulls(ng, [&](std::int64_t g) {
                               FieldStat f;
                               return d.op != AggOp::Sum || !stat_at(g, f) ||
                                      f.esum_fits();
                           }));
        return filled_column<std::int64_t>(
            dom == FieldStatDomain::U64 ? TypeId::Uint64 : TypeId::Int64, ng,
            [&](std::int64_t g) -> std::int64_t {
                FieldStat f;
                if (!stat_at(g, f)) return 0;
                return d.op == AggOp::Sum   ? f.esum
                       : d.op == AggOp::Min ? f.emin
                                            : f.emax;
            },
            std::move(nulls));
    }
    const bool is_shape = d.op == AggOp::Skew || d.op == AggOp::Kurt;
    DFTRACER_UTILS_TRY(auto out, MarkedColumn<double>::try_make(ng, 0.0));
    for (std::int64_t g = 0; g < ng; ++g) {
        FieldStat f;
        const bool has = stat_at(g, f);
        if (is_shape && (!has || !f.n || f.spread_lost())) continue;
        out.mark(g);
        if (!has) continue;
        if (d.op == AggOp::Sum)
            out[g] = f.exact_sum();
        else if (is_extreme)
            out[g] = f.n == 0 ? 0.0 : d.op == AggOp::Min ? f.min : f.max;
        else
            out[g] = moment_of(d.op, f);
    }
    return std::move(out).finish(TypeId::Float64);
}

// The finalized columns of one state. `with_keys` false leaves the key columns
// out, for a caller that writes them itself (the in-place group-by).
dstd::Result<DataFrame> finalize_columns(
    const AggState& st, dstd::Span<const dstd::String> key_names,
    bool with_keys, const AggDynLayout* layout) {
    // A light state is read cell by cell, never expanded into field stats.
    if (st.has_sketch || st.has_dyn) DFTRACER_UTILS_TRY_VOID(settle(st));
    DataFrame out;
    const auto add = [&](const dstd::SharedString& name,
                         dstd::Result<Series> made) -> dstd::Result<void> {
        DFTRACER_UTILS_TRY(Series column, std::move(made));
        out.names.push_back(name);
        out.columns.push_back(std::move(column));
        return {};
    };
    const std::size_t nk = with_keys ? std::max(st.nkeys, key_names.size()) : 0;
    for (std::size_t k = 0; k < nk; ++k) {
        const dstd::SharedString name{
            k < key_names.size() ? key_names[k] : dstd::fmt<"key{}">(k)};
        DFTRACER_UTILS_TRY_VOID(add(name, key_column(st, k, name)));
    }
    for (std::size_t s = 0; s < st.nspecs(); ++s)
        DFTRACER_UTILS_TRY_VOID(
            add(dstd::SharedString{st.specs[s].out}, spec_column(st, s)));
    if (!st.has_dyn) return out;
    // Union of discovered argument names, sorted so the dyn column order is
    // deterministic. Columns are laid out name-outer, reduction-inner. A name
    // of the layout this state never saw still gets its (all-empty) columns.
    AggDynLayout own;
    if (!layout) {
        agg_dyn_layout_add(own, st);
        layout = &own;
    }
    for (const auto& [name, dom] : *layout)
        for (const AggDynSpec& d : st.dyn_specs)
            DFTRACER_UTILS_TRY_VOID(
                add(dstd::SharedString{d.out_prefix + name},
                    dyn_column(st, d, st.dyn_id_of(name), dom)));
    return out;
}

}  // namespace

dstd::Result<void> narrow_group_keys(dstd::Span<const TypeId> types,
                                     DataFrame& out) {
    for (std::size_t k = 0; k < types.size() && k < out.columns.size(); ++k) {
        const TypeId from = types[k];
        const TypeId got = out.columns[k].type();
        const bool widened =
            (got == TypeId::Int64 &&
             (from == TypeId::Int8 || from == TypeId::Int16 ||
              from == TypeId::Int32)) ||
            (got == TypeId::Uint64 &&
             (from == TypeId::Uint8 || from == TypeId::Uint16 ||
              from == TypeId::Uint32)) ||
            (got == TypeId::Float64 &&
             (from == TypeId::Float16 || from == TypeId::Float32));
        if (!widened) continue;
        DFTRACER_UTILS_TRY(out.columns[k], try_cast(out.columns[k], from));
    }
    return {};
}

static dstd::Result<DataFrame> finalize_impl(
    const AggState& st, dstd::Span<const dstd::String> key_names,
    bool with_keys, const AggDynLayout* layout = nullptr) {
    const memory::detail::GrantedScope granted;
    DFTRACER_UTILS_TRY_VOID(agg_check(st));
    DFTRACER_UTILS_TRY(
        DataFrame out,
        named("group_by", finalize_columns(st, key_names, with_keys, layout)));
    if (with_keys)
        DFTRACER_UTILS_TRY_VOID(named(
            "group_by",
            narrow_group_keys(
                dstd::Span<const TypeId>(
                    st.key_type.data(), std::min(st.nkeys, st.key_type.size())),
                out)));
    return out;
}

dstd::Result<DataFrame> agg_finalize(const AggState& st,
                                     dstd::Span<const dstd::String> key_names) {
    return finalize_impl(st, key_names, true);
}

void agg_dyn_layout_add(AggDynLayout& layout, const AggState& state) {
    if (!state.has_dyn) return;
    for (std::int64_t g = 0; g < state.ngroups(); ++g)
        state.dyn_each_cell(g, [&](std::uint32_t id, const FieldStat&) {
            layout.emplace(dstd::String(state.dyn_name(id)),
                           id < state.dyn_domain.size() ? state.dyn_domain[id]
                                                        : FieldStatDomain::I64);
        });
}

dstd::Result<DataFrame> agg_finalize(const AggState& st,
                                     dstd::Span<const dstd::String> key_names,
                                     const AggDynLayout& layout) {
    return finalize_impl(st, key_names, true, &layout);
}

dstd::Result<DataFrame> agg_finalize_values(const AggState& st) {
    return finalize_impl(st, {}, false);
}

dstd::Result<void> agg_finalize_sorted(const AggState& st, std::size_t slot,
                                       std::size_t count, SortedValues next,
                                       dstd::Span<dstd::Optional<double>> row) {
    struct Read {
        std::size_t rank;
        std::size_t spec;
        bool upper;
    };
    struct Ends {
        double lower = 0.0, upper = 0.0;
    };
    dstd::Vector<Read> reads;
    dstd::Vector<Ends> ends(st.specs.size());
    for (std::size_t s = 0; s < st.specs.size(); ++s) {
        const AggSpec& sp = st.specs[s];
        if (st.spec_qv[s] != static_cast<int>(slot)) continue;
        row[s].reset();
        if (count == 0) continue;
        if (std::isnan(sp.param)) {
            row[s] = std::nan("");
            continue;
        }
        const QuantileSlot at =
            quantile_slot(count, sp.param, sp.interp, sp.form);
        reads.push_back({at.one.value_or(at.lo), s, false});
        if (!at.one) reads.push_back({std::min(at.lo + 1, count - 1), s, true});
    }
    std::sort(reads.begin(), reads.end(),
              [](const Read& x, const Read& y) { return x.rank < y.rank; });

    std::size_t seen = 0;
    auto read = reads.begin();
    for (;;) {
        const auto block = next();
        if (!block) return dstd::Unexpected(block.error());
        if (block->empty()) break;
        for (; read != reads.end() && read->rank - seen < block->size();
             ++read) {
            const double v = (*block)[read->rank - seen];
            // One NaN for all, as the in-memory ranks past the numbers give.
            (read->upper ? ends[read->spec].upper : ends[read->spec].lower) =
                std::isnan(v) ? std::nan("") : v;
        }
        seen += block->size();
    }
    if (seen != count)
        return dstd::Unexpected(
            dstd::Error::from_format<"group_by: read {} sorted values of a "
                                     "group that has {}">(
                dstd::Condition::Internal, seen, count));
    for (const Read& r : reads) {
        if (r.upper) continue;
        const AggSpec& sp = st.specs[r.spec];
        row[r.spec] = positive_zero(slot_value(
            quantile_slot(count, sp.param, sp.interp, sp.form),
            ends[r.spec].lower, ends[r.spec].upper, sp.interp, sp.form));
    }
    return {};
}

double agg_occupancy(const AggState& st, std::size_t s, std::int64_t g,
                     const DepthSweep& sweep) {
    const std::size_t at = static_cast<std::size_t>(g) * st.n_occ +
                           static_cast<std::size_t>(st.spec_occ[s]);
    const auto busy = static_cast<double>(sweep.busy());
    switch (st.specs[s].op) {
        case AggOp::Busy:
            return busy;
        case AggOp::Concurrency:
            return sweep.busy() != 0
                       ? static_cast<double>(st.occ_total[at]) / busy
                       : 0.0;
        case AggOp::Utilization: {
            // A group of no interval has its end before its start.
            const bool has_span = st.occ_te[at] > st.occ_ts[at];
            return has_span ? busy / static_cast<double>(st.occ_te[at] -
                                                         st.occ_ts[at])
                            : 0.0;
        }
        default:  // Active
            return static_cast<double>(sweep.peak());
    }
}

dstd::Result<DataFrame> agg_finalize(const AggState& st,
                                     dstd::StringView key_name) {
    const dstd::String name(key_name);
    return agg_finalize(st, dstd::Span<const dstd::String>(&name, 1));
}

}  // namespace dftracer::utils::dataframe
