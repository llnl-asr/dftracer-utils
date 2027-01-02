// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/exec/eager.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/float_key.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/key_view.h>
#include <dftracer/utils/dataframe/internal/nested_view.h>
#include <dftracer/utils/dataframe/internal/null_row.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/small_blocks.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/join.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/hash_combine.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/try_reserve.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <numeric>
#include <ranges>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

using dstd::bits::add_sat;
using dstd::bits::mul_sat;

namespace {

constexpr const char* DEFAULT_SUFFIX = "_right";

bool keeps_unmatched_left(JoinHow how) {
    return how == JoinHow::Left || how == JoinHow::Outer;
}

bool left_only(JoinHow how) {
    return how == JoinHow::Semi || how == JoinHow::Anti;
}

bool by_value(JoinHow how) {
    return how == JoinHow::Lookup || how == JoinHow::Nest;
}

bool is_float(TypeId t) {
    return t == TypeId::Float16 || t == TypeId::Float32 || t == TypeId::Float64;
}

// The value key of row `r` over `keys`; false when a part has none.
dstd::Result<bool> value_key(dstd::String& out, dstd::Span<const Series> keys,
                             std::int64_t r) {
    out.clear();
    for (const Series& k : keys) {
        auto has_key = dataframe::query::try_append_cell_key(out, k, r);
        if (!has_key.has_value() || !*has_key) return has_key;
    }
    return true;
}

// Whether each value of `key` that is not null has a value key, and equal keys
// mean equal values.
bool has_value_key(const Series& key) {
    switch (key.type()) {
        case TypeId::Bool:
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
        case TypeId::Float16:
        case TypeId::Float32:
        case TypeId::Float64:
            return true;
        case TypeId::String:
        case TypeId::LargeString:
            return !key.is_json();
        default:
            return false;
    }
}

// A key column as KeyView reads it: FLAT, or text VIEW kept as it is (a
// frame filter's view of one too).
bool reads_flat(const Series& c) {
    return c.encoding() == Encoding::Flat ||
           (c.encoding() == Encoding::View && is_string_column(*c.handle()));
}

dstd::Result<Series> flat(const Series& in) {
    DFTRACER_UTILS_TRY(const Series c, try_view_rows(in));
    if (reads_flat(c)) return c.share();
    return try_materialize(*c.handle());
}

template <class Name>
std::int64_t index_of(dstd::Span<const Name> names, dstd::StringView name) {
    for (std::size_t i = 0; i < names.size(); ++i)
        if (dstd::StringView{names[i]} == name)
            return static_cast<std::int64_t>(i);
    return -1;
}

dstd::SharedString shared_name(const dstd::SharedString& name) { return name; }
dstd::SharedString shared_name(dstd::StringView name) {
    return dstd::SharedString{name};
}

// How the index reads a right key for left keys of type `left`. The value keys
// of a lookup and a nest meet two types of numbers.
KeyForm form_beside(const DataType& left, const Series& right, JoinHow how) {
    if (narrow_varwidth_type(left.id) == TypeId::String &&
        narrow_varwidth_type(right.type()) == TypeId::String)
        return right.is_json() && !left.is_json() ? KeyForm::Text
                                                  : KeyForm::Own;
    const bool are_numbers = left.id == TypeId::Float64 &&
                             is_wide_int(right.type()) && !left.is_untyped() &&
                             !right.data_type().is_untyped();
    return are_numbers && !by_value(how) ? KeyForm::Double : KeyForm::Own;
}

std::size_t index_bytes(JoinIndex index, std::size_t rows) {
    return index.slots ? index.slots * sizeof(std::int64_t)
                       : FirstRows::bytes_for(rows);
}

bool can_skip_hashes(JoinIndex index, JoinHow how) {
    return index.slots == 1 && how != JoinHow::Lookup;
}

std::size_t build_row_bytes(std::size_t rows, JoinHow how, JoinIndex index) {
    if (can_skip_hashes(index, how))
        return dstd::bits::mul_sat(
            rows, sizeof(std::int64_t) + keeps_unmatched_right(how));
    // Hash, null flag and chain link. Lookup replaces the first two with
    // one conflict index after the build.
    const std::size_t per_row =
        how == JoinHow::Cross
            ? 0
            : 2 * sizeof(std::int64_t) + 1 + keeps_unmatched_right(how);
    return dstd::bits::mul_sat(rows, per_row);
}

dstd::Vector<KeyView> key_views(dstd::Span<const Series> keys,
                                bool nulls_equal = false) {
    dstd::Vector<KeyView> out;
    out.reserve(keys.size());
    for (const Series& k : keys) {
        out.emplace_back(k);
        out.back().null_safe = nulls_equal;
    }
    return out;
}

bool any_null(dstd::Span<const KeyView> keys, std::int64_t i) {
    for (const KeyView& k : keys)
        if (!k.null_safe && k.is_null(i)) return true;
    return false;
}

std::uint64_t row_hash(dstd::Span<const KeyView> keys, std::int64_t i) {
    if (keys.size() == 1) return keys[0].hash(i);
    std::size_t h = 0;
    for (const KeyView& k : keys)
        dftracer::utils::dstd::hash_combine(
            h, static_cast<std::size_t>(k.hash(i)));
    return h;
}

bool rows_equal(dstd::Span<const KeyView> a, std::int64_t i,
                dstd::Span<const KeyView> b, std::int64_t j) {
    for (std::size_t k = 0; k < a.size(); ++k)
        if (!a[k].equals(i, b[k], j)) return false;
    return true;
}

// The key hash per row, built in parallel; a row with a null key is
// reported through `null_row` and gets no hash.
dstd::Result<Scratch<std::uint64_t>> build_hashes(
    dstd::Span<const KeyView> keys, std::int64_t n,
    Scratch<std::uint8_t>& null_row) {
    const auto rows = static_cast<std::size_t>(n);
    DFTRACER_UTILS_TRY(auto out, Scratch<std::uint64_t>::try_make(rows));
    DFTRACER_UTILS_TRY(null_row, Scratch<std::uint8_t>::try_make(rows, 0));
    parallel_for(n, std::int64_t{1} << 15, [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t i = b; i < e; ++i) {
            if (any_null(keys, i)) {
                null_row[static_cast<std::size_t>(i)] = 1;
                continue;
            }
            out[static_cast<std::size_t>(i)] = row_hash(keys, i);
        }
    });
    return out;
}

std::atomic<std::uint64_t> g_probe_pauses{0};

// The most a listed pair takes with 32-bit rows: two in a chunk's lists, which
// can hold twice the pairs that leave, and two in the joined lists. The step
// that grows a list holds its old one instead of the joined lists.
constexpr std::uint64_t PAIR_BYTES = 6 * sizeof(std::int32_t);
// Left rows a probe thread takes at once.
constexpr std::int64_t PROBE_GRAIN = std::int64_t{1} << 15;
// What a text or nested cell takes besides its values: an offset, a view and
// its validity.
constexpr std::size_t VIEW_BYTES = 16;
constexpr std::size_t VARYING_CELL_BYTES = 8 + VIEW_BYTES + 1;
// What a value in a list takes besides its bytes: its row in the gather and its
// validity.
constexpr std::size_t LIST_VALUE_BYTES = sizeof(std::int64_t) + 1;

std::size_t null_cell_bytes(const dftu_series& c) {
    const bool fills =
        c.type == TypeId::Struct || c.type == TypeId::FixedSizeList;
    return fills ? null_row_bytes(c) : 0;
}

// The value bytes of row `r` of `c`, in any layout, once gathered FLAT, with
// those that a null row spans. None for a null that gathers from no row.
dstd::Optional<std::size_t> cell_bytes(const dftu_series& c, std::int64_t r) {
    using Bytes = dstd::Optional<std::size_t>;
    const dftu_series* held = &c;
    if (!find_row(held, r)) return dstd::nullopt;
    if (held->encoding == Encoding::Constant && cell_is_null(held, r))
        return dstd::nullopt;
    auto child_bytes = [](const dftu_series& child, std::int64_t i) {
        if (const auto width = byte_width(child.type, child.fixed_size()))
            return *width;
        if (const auto bytes = cell_bytes(child, i)) return *bytes;
        return null_cell_bytes(child);
    };
    return at_cell(held, r, [&](const Series& leaf, std::int64_t i) -> Bytes {
        const dftu_series& h = *leaf.handle();
        if (const auto width = byte_width(h.type, h.fixed_size()))
            return *width;
        const TypeId narrow = narrow_varwidth_type(h.type);
        if (narrow == TypeId::String || narrow == TypeId::Binary)
            return leaf.string_at(i).size();
        std::size_t total = 0;
        if (h.type == TypeId::Struct) {
            for (const dftu_nested& f : h.nested)
                total += VARYING_CELL_BYTES + child_bytes(*f.series, i);
            return total;
        }
        auto piece = nested_whole(h);
        if (!piece || piece->num_children() == 0) return std::size_t{0};
        const dftu_series& child = piece->child(0);
        const ValueRange values = piece->values_of(i);
        const auto width = byte_width(child.type, child.fixed_size());
        if (width)
            return static_cast<std::size_t>(values.hi - values.lo) *
                   (LIST_VALUE_BYTES + *width);
        for (std::int64_t v = values.lo; v < values.hi; ++v)
            total += sizeof(std::int64_t) + VARYING_CELL_BYTES +
                     child_bytes(child, v);
        return total;
    });
}

// What the rows of some columns take once gathered FLAT.
struct RowSizer {
    struct Other {
        const dftu_series* column;
        std::size_t null_bytes;
    };
    // A FLAT list column of values of one width.
    struct Lists {
        const std::int32_t* off32 = nullptr;
        const std::int64_t* off64 = nullptr;
        std::size_t each = 0;
        std::size_t bytes(std::int64_t first, std::int64_t last) const {
            const std::int64_t values =
                off64 ? off64[last] - off64[first]
                      : std::int64_t{off32[last]} - off32[first];
            return static_cast<std::size_t>(values) * each;
        }
    };
    std::size_t fixed = 0;
    // What a null row takes besides `fixed`.
    std::size_t nulls = 0;
    dstd::Vector<KeyView> text;
    dstd::Vector<Lists> lists;
    dstd::Vector<Other> others;

    void add(const Series& c) {
        const dftu_series& h = *c.handle();
        // A take through one of these resolves its rows first.
        if (h.encoding == Encoding::Selection ||
            h.encoding == Encoding::Constant)
            fixed += sizeof(std::int64_t);
        if (const auto width = byte_width(h.type, h.fixed_size())) {
            fixed += *width + 1;
            return;
        }
        fixed += VARYING_CELL_BYTES;
        const TypeId narrow = narrow_varwidth_type(h.type);
        if ((narrow == TypeId::String || narrow == TypeId::Binary) &&
            (h.encoding == Encoding::Flat || h.encoding == Encoding::View)) {
            text.emplace_back(c);
            return;
        }
        const auto& child = h.child();
        if (h.encoding == Encoding::Flat && child &&
            (h.type == TypeId::List || h.type == TypeId::LargeList)) {
            if (const auto width =
                    byte_width(child->type, child->fixed_size())) {
                Lists l;
                l.each = LIST_VALUE_BYTES + *width;
                if (h.type == TypeId::LargeList)
                    l.off64 =
                        reinterpret_cast<const std::int64_t*>(h.offsets.data());
                else
                    l.off32 =
                        reinterpret_cast<const std::int32_t*>(h.offsets.data());
                lists.push_back(l);
                return;
            }
        }
        others.push_back({&h, null_cell_bytes(h)});
        nulls += others.back().null_bytes;
    }
    bool varies() const {
        return !text.empty() || !lists.empty() || !others.empty();
    }
    bool empty() const { return fixed == 0; }
    // Row `r`, or the null row that -1 gathers.
    std::size_t at(std::int64_t r) const {
        if (r < 0) return fixed + nulls;
        std::size_t total = fixed;
        // A null view may hold anything, and no gather reads it.
        for (const KeyView& k : text)
            if (k.kind != KeyView::StrView || !k.is_null(r))
                total += k.bytes(r).size();
        for (const Lists& l : lists) total += l.bytes(r, r + 1);
        for (const Other& o : others)
            total += cell_bytes(*o.column, r).value_or(o.null_bytes);
        return total;
    }
    // Each of the rows from `first` on.
    void list(std::int64_t first, dstd::Span<std::size_t> out) const {
        const bool is_plain = lists.empty() && others.empty() &&
                              std::ranges::all_of(text, [](const KeyView& k) {
                                  return k.kind == KeyView::Str32;
                              });
        if (!is_plain) {
            for (std::size_t i = 0; i < out.size(); ++i)
                out[i] = at(first + static_cast<std::int64_t>(i));
            return;
        }
        std::ranges::fill(out, fixed);
        for (const KeyView& k : text) {
            const std::int32_t* const off = k.off32 + first;
            for (std::size_t i = 0; i < out.size(); ++i)
                out[i] += static_cast<std::size_t>(off[i + 1] - off[i]);
        }
    }
    // The rows [first, last), or nothing when that takes a look at each one.
    dstd::Optional<std::size_t> run_bytes(std::int64_t first,
                                          std::int64_t last) const {
        if (!others.empty()) return dstd::nullopt;
        std::size_t total = fixed * static_cast<std::size_t>(last - first);
        if (first == last) return total;
        for (const KeyView& k : text) {
            // Text cells with offsets lie one after the other.
            if (k.kind != KeyView::Str32 && k.kind != KeyView::Str64)
                return dstd::nullopt;
            const dstd::StringView tail = k.bytes(last - 1);
            total += static_cast<std::size_t>(tail.data() + tail.size() -
                                              k.bytes(first).data());
        }
        for (const Lists& l : lists) total += l.bytes(first, last);
        return total;
    }
    std::size_t sum(dstd::Span<const std::int64_t> rows) const {
        if (!varies()) return fixed * rows.size();
        std::size_t total = 0;
        for (const std::int64_t r : rows) total += at(r);
        return total;
    }
    struct Spread {
        std::size_t total = 0;
        std::size_t widest = 0;
    };
    Spread spread(std::int64_t rows) const {
        if (!varies()) return {fixed * static_cast<std::size_t>(rows), fixed};
        return parallel_reduce<Spread>(
            rows, PROBE_GRAIN, Spread{},
            [&](std::int64_t b, std::int64_t e) {
                Spread s;
                for (std::int64_t r = b; r < e; ++r) {
                    const std::size_t one = at(r);
                    s.total += one;
                    s.widest = std::max(s.widest, one);
                }
                return s;
            },
            [](Spread a, Spread b) {
                return Spread{a.total + b.total, std::max(a.widest, b.widest)};
            });
    }
};

// One side of a join output, sized by how it leaves: `copied` when some rows
// leave, or `shared` when all do, in order. A nested column counts as a copy
// also in a slice, which may need new offsets and bits. A shared FLAT column
// takes nothing, and one in another layout takes what the reader of the output
// makes FLAT.
struct SideSizer {
    RowSizer copied;
    RowSizer shared;
    void add(const Series& c, bool sliced = false) {
        const bool is_flat = c.encoding() == Encoding::Flat;
        if (!sliced || !is_flat || is_nested(c.type())) copied.add(c);
        if (!is_flat) shared.add(c);
    }
};

// Whether `idx` is every one of the rows [0, rows) in order, so that a gather
// shares the column.
template <class Idx>
bool every_row(dstd::Span<const Idx> idx, std::int64_t rows) {
    if (static_cast<std::int64_t>(idx.size()) != rows) return false;
    // A block has no early exit, so its loop runs in SIMD.
    constexpr std::size_t BLOCK = 1024;
    for (std::size_t b = 0; b < idx.size(); b += BLOCK) {
        const std::size_t e = std::min(idx.size(), b + BLOCK);
        Idx off = 0;
        for (std::size_t i = b; i < e; ++i) off |= idx[i] ^ static_cast<Idx>(i);
        if (off != 0) return false;
    }
    return true;
}

// Whether a gather of `idx` reads each chunk once and in turn. A null row, -1,
// does not break the order.
template <class Idx>
bool is_ordered(dstd::Span<const Idx> idx) {
    bool ordered = true;
    Idx last = 0;
    for (const Idx r : idx) {
        ordered &= r < 0 || r >= last;
        last = std::max(last, r);
    }
    return ordered;
}

// A text chunk that a gather reads in place beside chunks of other layouts.
bool is_plain_text(const dftu_series& h) {
    const dftu_series& values =
        h.encoding == Encoding::Dictionary && h.child() ? *h.child() : h;
    return values.encoding == Encoding::Flat ||
           values.encoding == Encoding::View;
}

// About the most that joining the chunks of `c` takes: an expanded chunk and
// the joined column, each with a view or an index a row, and the tables that
// merge dictionaries.
std::size_t chunk_join_bytes(const Series& c) {
    constexpr std::size_t COPIES = 2;
    constexpr std::size_t ROW_BYTES = 16;
    constexpr std::size_t ENTRY_BYTES = 128;
    const auto& chunks = c.handle()->nested;
    const TypeId narrow = narrow_varwidth_type(c.type());
    // Text joins as views, but for value buffers too large for them.
    const bool views = (narrow == TypeId::String || narrow == TypeId::Binary) &&
                       std::ranges::all_of(chunks, [](const dftu_nested& n) {
                           return fits_view(*n.series);
                       });
    const auto entries_of = [](const dftu_nested& n) {
        return n.series->encoding == Encoding::Dictionary
                   ? n.series->child().get()
                   : nullptr;
    };
    const dftu_series* const one =
        chunks.empty() ? nullptr : entries_of(chunks[0]);
    const bool codes_only =
        one && views && narrow == TypeId::String && !c.is_json() &&
        std::ranges::all_of(chunks, [&](const dftu_nested& n) {
            const dftu_series* const entries = entries_of(n);
            return entries && keeps_dictionary(*one, *entries);
        });
    std::size_t need = 0;
    for (const dftu_nested& n : chunks) {
        const auto rows = static_cast<std::size_t>(n.series->length);
        need += COPIES * rows * ROW_BYTES;
        const dftu_series* const h = entries_of(n);
        if (h && codes_only) continue;
        if (h && !views) {
            // Each row takes a copy of its entry. The sizer reads the column
            // that it is given.
            const Series chunk{dftu_series_share(n.series.get())};
            RowSizer sizer;
            sizer.add(chunk);
            need += COPIES * sizer.spread(n.series->length).total;
            if (h->encoding == Encoding::Flat) continue;
        }
        need += COPIES * spill::flat_bytes(
                             Series{dftu_series_share(h ? h : n.series.get())});
        if (h) need += static_cast<std::size_t>(h->length) * ENTRY_BYTES;
    }
    return need;
}

struct Fit {
    std::size_t pairs = 0;
    std::size_t bytes = 0;
};

// The first of `pairs` pairs whose rows take at most `limit` bytes, one pair
// at least. `left_at` gives the left row of a pair.
template <class LeftAt, class Idx>
Fit fit_pairs(const RowSizer& left, const RowSizer& right, LeftAt left_at,
              dstd::Span<const Idx> right_idx, std::size_t pairs,
              std::size_t limit) {
    Fit out;
    if (!left.varies() && !right.varies()) {
        const std::size_t pair = left.fixed + right.fixed;
        out.pairs =
            pair == 0 ? pairs
                      : std::min(pairs, std::max<std::size_t>(limit / pair, 1));
        out.bytes = out.pairs * pair;
        return out;
    }
    std::int64_t row = -1;
    std::size_t row_bytes = 0;
    for (; out.pairs < pairs; ++out.pairs) {
        if (const std::int64_t l = left_at(out.pairs);
            l != row && !left.empty()) {
            row = l;
            row_bytes = left.at(row);
        }
        const std::size_t pair =
            row_bytes + (right.empty() ? 0 : right.at(right_idx[out.pairs]));
        if (out.pairs > 0 && out.bytes + pair > limit) break;
        out.bytes += pair;
    }
    return out;
}

// Asks for `bytes` beside `promise` and holds them in `room`, in place of what
// it had. True when this join asks for nothing.
bool take_room(memory::Reservation& room, const memory::Reservation* promise,
               std::size_t bytes) {
    if (!asks_room(promise)) return true;
    room.release();
    if (promise && bytes <= promise->bytes()) return true;
    auto taken = room_beside(promise, bytes);
    if (!taken) return false;
    room = std::move(*taken);
    return true;
}

// What the 32-bit offsets of a list column can count.
constexpr std::size_t MOST_LIST_ITEMS =
    std::numeric_limits<std::int32_t>::max();

// The items that the lists of one nest batch hold at most.
std::size_t most_list_items() {
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::size_t set = g_join_most_items.load()) return set;
#endif
    return MOST_LIST_ITEMS;
}

// The pairs to list at most after a probe that gave `gave`: twice that, so
// the work follows the pairs that leave, and it grows again when they fit.
std::int64_t grown_from(std::int64_t gave, std::int64_t most) {
    return gave > 0 ? std::min(most, dstd::bits::mul_sat<std::int64_t>(gave, 2))
                    : most;
}

dstd::Error no_room(std::size_t bytes) {
    return dstd::Error::from_format<"join: no memory for {} bytes of rows">(
        dstd::Condition::OutOfMemory, bytes);
}

dstd::Error no_index_room(std::size_t bytes) {
    return dstd::Error::from_format<
        "join: no memory for {} bytes to index the right rows">(
        dstd::Condition::OutOfMemory, bytes);
}

// What a cast of `h` to the offset width of `type` writes: the offsets, and
// the text of a column that it reads FLAT first.
std::size_t offset_cast_bytes(const dftu_series& h, TypeId type) {
    std::size_t need = 0;
    if (h.is_chunked()) {
        for (const dftu_nested& chunk : h.nested)
            need += offset_cast_bytes(*chunk.series, type);
        return need;
    }
    if (h.is_flat_dictionary()) return offset_cast_bytes(*h.child(), type);
    if (h.encoding != Encoding::Flat)
        need = spill::flat_bytes(Series{dftu_series_share(&h)});
    const std::size_t width =
        is_wide_offset_type(type) ? sizeof(std::int64_t) : sizeof(std::int32_t);
    return dstd::bits::add_sat(
        need, (static_cast<std::size_t>(h.length) + 1) * width);
}

// Whether `h` holds its values in `nested` as they are, and not the chunks or
// the base of another layout.
bool holds_fields(const dftu_series& h) {
    return h.encoding == Encoding::Flat || h.encoding == Encoding::Constant;
}

// The declared types of the columns of a frame or the parts of a column. A name
// that is there twice gives each its own type: its first column takes the first
// field of that name, in any order of the names.
class DeclaredTypes {
   public:
    DeclaredTypes(dstd::Span<const Field> fields, bool by_name)
        : fields_(fields), by_name_(by_name) {}

    // Null when no field of `name` is left.
    const DataType* next(dstd::StringView name) {
        if (!firsts_) {
            if (first_ == fields_.size()) return nullptr;
            if (!by_name_ || fields_[first_].name == name)
                return &fields_[first_++].type;
            list_names();
        }
        const auto it = firsts_->find(name);
        if (it == firsts_->end() || it->second == fields_.size())
            return nullptr;
        const std::size_t i = it->second;
        it->second = later_[i];
        return &fields_[i].type;
    }

   private:
    // From the first column out of order on, so each column is found in one
    // step also beside many absent fields.
    void list_names() {
        firsts_.emplace();
        later_.resize(fields_.size());
        for (std::size_t i = fields_.size(); i-- > first_;) {
            const auto [it, added] = firsts_->try_emplace(fields_[i].name, i);
            later_[i] = added ? fields_.size() : it->second;
            it->second = i;
        }
    }

    dstd::Span<const Field> fields_;
    std::size_t first_ = 0;  // all fields before it are taken
    // The first field of each name that is not taken, and for each field the
    // next one of its name. fields_.size() is none.
    dstd::Optional<dstd::HashMap<dstd::StringView, std::size_t>> firsts_;
    dstd::Vector<std::size_t> later_;
    bool by_name_;
};

// The declared types of the parts of a column of `type`. Only a struct has
// names to go by: Arrow lets a list and the entries of a map name theirs as
// they like.
DeclaredTypes parts_of(const DataType& type, bool map_entries) {
    return {type.fields, type.id == TypeId::Struct && !map_entries};
}

// Whether `h`, or a column inside it, has offsets of another width than `type`.
// `map_entries` when it is the entries of a map.
bool offsets_differ(const dftu_series& h, const DataType& type,
                    bool map_entries = false) {
    if (same_offset_family(h.type, type.id)) return true;
    if (h.type != type.id || type.fields.empty()) return false;
    if (!holds_fields(h))
        return std::ranges::any_of(h.nested, [&](const dftu_nested& part) {
            return offsets_differ(*part.series, type, map_entries);
        });
    DeclaredTypes declared = parts_of(type, map_entries);
    for (const dftu_nested& part : h.nested) {
        const DataType* want = declared.next(part.name);
        if (want != nullptr &&
            offsets_differ(*part.series, *want, type.id == TypeId::Map))
            return true;
    }
    return false;
}

// `c` with the offsets that differ at the widths of `type`, and all else
// shared. `name` is the column that an error names.
dstd::Result<Series> with_offsets_of(const Series& c, const DataType& type,
                                     dstd::StringView name,
                                     const memory::Reservation* promise,
                                     bool map_entries = false) {
    const bool asks = asks_room(promise);
    memory::Reservation room;
    Series out = c.share();
    if (same_offset_family(c.type(), type.id)) {
        const std::size_t need =
            asks ? offset_cast_bytes(*c.handle(), type.id) : 0;
        if (!take_room(room, promise, need)) return no_room(need);
        DFTRACER_UTILS_TRY(out, try_cast(c, type.id));
        if (!out.valid())
            return invalid_argument<
                "join: the text of column '{}' is too large for its {} type; "
                "cast that column to {}">(name, type_name(type.id),
                                          type_name(c.type()));
    }
    room.release();
    if (!offsets_differ(*out.handle(), type, map_entries)) return out;
    if (!holds_fields(*out.handle())) {
        const std::size_t need = asks ? spill::flat_bytes(out) : 0;
        if (!take_room(room, promise, need)) return no_room(need);
        DFTRACER_UTILS_TRY(out, try_materialize(*out.handle()));
        if (!out.valid() || !holds_fields(*out.handle()))
            return invalid_argument<
                "join: column '{}' cannot take the offsets of its type">(name);
        room.release();
    }
    const bool map = type.id == TypeId::Map;
    DeclaredTypes declared = parts_of(type, map_entries);
    for (dftu_nested& field : out.handle()->nested) {
        const DataType* want = declared.next(field.name);
        if (want == nullptr || !offsets_differ(*field.series, *want, map))
            continue;
        auto typed =
            with_offsets_of(Series{dftu_series_share(field.series.get())},
                            *want, name, promise, map);
        if (!typed) return typed.error();
        field.series = adopt_series(typed->release());
    }
    return out;
}

using RowsByKey = dstd::StringViewMap<dstd::Vector<std::int64_t>>;

// The rows [0, n) of `keys` by their value key, with room asked for each block
// before it is taken.
dstd::Result<RowsByKey> rows_by_key(dstd::Span<const Series> keys,
                                    std::int64_t n) {
    SmallBlocks blocks;
    // Grows full `entries` to twice their size, or by less when the old and the
    // new block have no room side by side.
    const auto grow = [&](auto& entries) {
        const std::size_t size = entries.size();
        for (std::size_t more = std::max<std::size_t>(size, 1); more > size / 8;
             more /= 2) {
            const std::size_t to =
                std::min(static_cast<std::size_t>(n), size + more);
            // The buckets of a table grow after its old entries leave, and take
            // less than those did.
            if (!blocks.take(to * sizeof(*entries.begin()) +
                             SmallBlocks::BLOCK))
                continue;
            entries.reserve(to);
            return true;
        }
        return false;
    };
    RowsByKey out;
    const std::size_t inline_key = dstd::String{}.capacity();
    dstd::String key;
    for (std::int64_t r = 0; r < n; ++r) {
        DFTRACER_UTILS_TRY(const bool has_key, value_key(key, keys, r));
        if (!has_key) continue;
        const std::size_t text =
            key.size() > inline_key ? key.size() + SmallBlocks::BLOCK : 0;
        const bool is_full = out.size() == out.values().capacity();
        const bool is_tight = is_full || text > blocks.left();
        auto it = is_tight ? out.find(key) : out.end();
        if (!is_tight || it == out.end()) {
            // Only a new key takes room.
            if ((is_full && !grow(out)) || (is_tight && !blocks.has_room(text)))
                return no_index_room(blocks.asked());
            const auto added = out.try_emplace(key);
            it = added.first;
            if (added.second) blocks.take(text);
        }
        dstd::Vector<std::int64_t>& rows = it->second;
        if (rows.size() == rows.capacity() && !grow(rows))
            return no_index_room(blocks.asked());
        rows.push_back(r);
    }
    return out;
}

// The entries of text column `c` when a merge can keep them, so that only the
// codes copy.
const dftu_series* entries_of(const DataFrame& f, std::size_t c) {
    if (c >= f.columns.size()) return nullptr;
    const dftu_series& h = *f.columns[c].handle();
    const bool joins = h.encoding == Encoding::Dictionary && !h.json();
    return joins && is_string_column(h) ? h.child().get() : nullptr;
}

dstd::Vector<Field> fields_of(const DataFrame& f) {
    dstd::Vector<Field> out;
    out.reserve(f.names.size());
    for (std::size_t c = 0; c < f.names.size(); ++c)
        out.push_back(Field{dstd::String{f.names[c].view()},
                            f.columns[c].data_type(), true});
    return out;
}

}  // namespace

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<std::uint64_t> g_join_pairs_listed{0};
std::atomic<std::uint64_t> g_join_list_bytes{0};
std::atomic<std::size_t> g_join_most_items{0};
#endif

dstd::Result<void> match_offsets(DataFrame& frame,
                                 dstd::Span<const Field> fields,
                                 const memory::Reservation* promise) {
    DeclaredTypes declared(fields, true);
    for (std::size_t c = 0; c < frame.columns.size(); ++c) {
        const dstd::StringView name = frame.names[c].view();
        const DataType* want = declared.next(name);
        if (want == nullptr ||
            !offsets_differ(*frame.columns[c].handle(), *want))
            continue;
        auto typed = with_offsets_of(frame.columns[c], *want, name, promise);
        if (!typed) return typed.error();
        frame.columns[c] = std::move(*typed);
    }
    return {};
}

std::size_t gathered_bytes(dstd::Span<const Series> columns,
                           dstd::Span<const std::int64_t> picks) {
    RowSizer sizer;
    for (const Series& c : columns) sizer.add(c);
    return sizer.sum(picks);
}

RowBytes::RowBytes(dstd::Span<const Series> columns, std::int64_t rows,
                   dstd::Optional<std::size_t> left_out)
    : rows_(rows) {
    RowSizer sizer;
    for (std::size_t c = 0; c < columns.size(); ++c)
        if (c != left_out) sizer.add(columns[c]);
    fixed_ = sizer.fixed;
    if (!sizer.varies()) return;
    size_rows_ = [sizer = std::move(sizer)](std::int64_t first,
                                            dstd::Span<std::size_t> out) {
        sizer.list(first, out);
    };
}

void RowBytes::move_to(std::int64_t row) {
    first_ = row;
    window_.resize(static_cast<std::size_t>(std::min(WINDOW, rows_ - row)));
    size_rows_(row, window_);
}

RowsThatFit::RowsThatFit(dstd::Span<const Series> columns) {
    RowSizer sizer;
    for (const Series& c : columns) sizer.add(c);
    fixed_ = sizer.fixed;
    if (!sizer.varies()) return;
    varying_ = [sizer = std::move(sizer)](std::int64_t first, std::int64_t last,
                                          std::uint64_t extra,
                                          std::uint64_t& room) -> std::int64_t {
        if (const auto all = sizer.run_bytes(first, last)) {
            const std::uint64_t need = dstd::bits::add_sat<std::uint64_t>(
                *all, dstd::bits::mul_sat<std::uint64_t>(
                          extra, static_cast<std::uint64_t>(last - first)));
            if (need <= room) {
                room -= need;
                return last - first;
            }
        }
        std::int64_t r = first;
        for (; r < last; ++r) {
            const std::uint64_t need =
                dstd::bits::add_sat<std::uint64_t>(sizer.at(r), extra);
            if (need > room) break;
            room -= need;
        }
        return r - first;
    };
}

std::uint64_t join_probe_pauses() {
    return g_probe_pauses.load(std::memory_order_relaxed);
}

bool valid_join_how(JoinHow how) noexcept {
    switch (how) {
        case JoinHow::Inner:
        case JoinHow::Left:
        case JoinHow::Right:
        case JoinHow::Outer:
        case JoinHow::Semi:
        case JoinHow::Anti:
        case JoinHow::Cross:
        case JoinHow::Lookup:
        case JoinHow::Nest:
            return true;
    }
    return false;
}

void JoinBuildPrice::add_merge(const DataFrame& part) {
    // The merge collects the codes and their validity, then copies them.
    constexpr std::size_t CODE_BYTES = 2 * sizeof(std::int32_t) + 1;
    const auto n = static_cast<std::size_t>(part.num_rows());
    merges_.resize(std::max(merges_.size(), part.columns.size()));
    for (std::size_t i = 0; i < merges_.size(); ++i) {
        Merge& merge = merges_[i];
        if (merge.keeps_codes) {
            const dftu_series* const entries = entries_of(part, i);
            merge.keeps_codes =
                entries && part.names[i] == first_->names[i] &&
                keeps_dictionary(*entries_of(*first_, i), *entries);
        }
        if (i >= part.columns.size()) continue;
        const Series& c = part.columns[i];
        if (is_string_column(*c.handle()) &&
            c.encoding() != Encoding::Dictionary && fits_view(*c.handle())) {
            views_ = add_sat(views_, mul_sat(n, VIEW_BYTES));
            continue;
        }
        merge.codes = add_sat(merge.codes, mul_sat(n, CODE_BYTES));
        // The parts can share the column that a selection picks from, and the
        // merge copies only the picked rows.
        merge.bytes = add_sat(merge.bytes, c.encoding() == Encoding::Selection
                                               ? spill::flat_bytes(c)
                                               : spill::columns_bytes({&c, 1}));
    }
}

void JoinKeySpan::add(const DataFrame& part,
                      dstd::Span<const dstd::String> keys) {
    // More rows than can fill an index by value.
    constexpr std::uint64_t MOST_SPAN = std::uint64_t{1} << 48;
    if (!is_dense_) return;
    is_dense_ = false;
    if (keys.size() != 1) return;
    const auto at = index_of<dstd::SharedString>(part.names, keys[0]);
    if (at < 0) return;
    const Series& key = part.columns[static_cast<std::size_t>(at)];
    if (type_ == TypeId::Unknown) type_ = key.type();
    if (key.type() != type_ ||
        (type_ != TypeId::Int64 && type_ != TypeId::Uint64))
        return;
    const dftu_series& h = *key.handle();
    const auto* data = key.data<std::uint64_t>();
    std::uint64_t lo = least_, hi = most_;
    for (std::int64_t i = 0; i < h.length; ++i) {
        std::uint64_t value;
        if (data) {
            if (!own_valid(h, i)) continue;
            value = data[i];
        } else {
            dstd::StringView bytes;
            if (!key_at(&h, i, sizeof(value), false, bytes)) continue;
            std::memcpy(&value, bytes.data(), sizeof(value));
        }
        lo = std::min(lo, value);
        hi = std::max(hi, value);
    }
    least_ = lo;
    most_ = hi;
    is_dense_ = hi < lo || hi - lo < MOST_SPAN;
}

JoinIndex JoinKeySpan::index(std::size_t rows) const {
    if (!is_dense_ || most_ < least_) return {};
    // Compared before one is added: the bits of -1 and 0 span 2^64.
    const std::uint64_t span = most_ - least_;
    if (span >= add_sat<std::size_t>(mul_sat<std::size_t>(rows, 4), 1024))
        return {};
    return {least_, static_cast<std::size_t>(span + 1)};
}

void JoinBuildPrice::add(const DataFrame& part) {
    const auto n = static_cast<std::size_t>(part.num_rows());
    rows_ = add_sat(rows_, n);
    if (++part_count_ == 1) {
        first_ = part.share();
    } else {
        if (part_count_ == 2) {
            for (std::size_t c = 0; c < first_->columns.size(); ++c)
                merges_.push_back(
                    {.keeps_codes = entries_of(*first_, c) != nullptr});
            add_merge(*first_);
        }
        add_merge(part);
    }
    if (!nulls_equal_) span_.add(part, right_on_);
    for (std::size_t k = 0; k < right_on_.size(); ++k) {
        const auto at = index_of<dstd::SharedString>(part.names, right_on_[k]);
        if (at < 0) continue;
        const Series& key = part.columns[static_cast<std::size_t>(at)];
        const auto& h = *key.handle();
        const bool is_view = h.encoding == Encoding::Selection &&
                             !h.validity.block() && h.child() &&
                             h.child()->encoding == Encoding::View;
        const bool needs_flat = !is_view && !reads_flat(key);
        const auto left = std::find_if(
            left_fields_.begin(), left_fields_.end(), [&](const Field& f) {
                return k < left_on_.size() && f.name == left_on_[k];
            });
        const KeyForm form = left == left_fields_.end()
                                 ? KeyForm::Own
                                 : form_beside(left->type, key, how_);
        const auto flat = needs_flat || by_value(how_) || form == KeyForm::Text
                              ? spill::flat_bytes(key)
                              : 0;
        if (needs_flat) copies_ = add_sat(copies_, flat);
        if (is_view) lone_views_ = add_sat(lone_views_, mul_sat(n, VIEW_BYTES));
        has_second_index_ = has_second_index_ || form != KeyForm::Own;
        if (form == KeyForm::Text) second_keys_ = add_sat(second_keys_, flat);
        if (form == KeyForm::Double)
            second_keys_ = add_sat(second_keys_, mul_sat(n, sizeof(double)));
        if (!by_value(how_)) continue;
        has_value_index_ = has_value_index_ || left == left_fields_.end() ||
                           is_float(key.type()) ||
                           narrow_varwidth_type(left->type.id) !=
                               narrow_varwidth_type(key.type());
        has_typed_overlap_ = has_typed_overlap_ || !has_value_key(key);
        value_keys_ = add_sat(value_keys_, flat);
    }
}

std::size_t JoinBuildPrice::kept_bytes() const {
    if (rows_ == 0) return 0;
    const JoinIndex index = span_.index(rows_);
    const std::size_t copies =
        part_count_ == 1 ? add_sat(copies_, lone_views_) : copies_;
    const std::size_t table = index_bytes(index, rows_);
    std::size_t peak = add_sat(build_row_bytes(rows_, how_, index), table);
    if (has_value_index_) {
        const std::size_t map =
            dstd::hash_map_bytes<dstd::String, dstd::Vector<std::int64_t>>(
                rows_);
        // Each value group owns its row list. The typed index can stay
        // beside it for keys that have no value representation.
        const std::size_t lists = mul_sat(rows_, 2 * sizeof(std::int64_t));
        std::size_t values = add_sat(add_sat(map, lists), value_keys_);
        if (has_typed_overlap_)
            values = add_sat(
                values, add_sat(table, mul_sat(rows_, sizeof(std::int64_t))));
        if (how_ == JoinHow::Lookup)
            values =
                add_sat(values, mul_sat(rows_, (has_typed_overlap_ ? 2 : 1) *
                                                   sizeof(std::int64_t)));
        peak = std::max(peak, values);
    }
    // Each key is made FLAT again before it takes its form.
    if (has_second_index_)
        peak = add_sat(
            add_sat(peak, add_sat(second_keys_, copies)),
            add_sat(build_row_bytes(rows_, how_, {}), index_bytes({}, rows_)));
    return add_sat(copies, peak);
}

std::size_t JoinBuildPrice::peak(std::size_t column_bytes) const {
    std::size_t merged = 0;
    for (const Merge& merge : merges_) {
        const std::size_t bytes = merge.keeps_codes ? merge.codes : merge.bytes;
        merged =
            frees_columns_ ? std::max(merged, bytes) : add_sat(merged, bytes);
    }
    // Text views keep the buffers. Fixed-width copies replace their inputs.
    return add_sat(add_sat(column_bytes, views_),
                   std::max(merged, kept_bytes()));
}

dstd::Result<void> check_join_key(TypeId type) {
    if (is_orderable_type(type)) return {};
    return invalid_argument<
        "join: key column type '{}' has no per-row value to key on">(
        type_name(type));
}

dstd::Result<void> HashJoin::check(const DataFrame& right,
                                   dstd::Span<const dstd::String> left_on,
                                   dstd::Span<const dstd::String> right_on,
                                   JoinHow how, dstd::StringView suffix,
                                   bool nulls_equal) {
    if (!valid_join_how(how))
        return invalid_argument<"join: unknown join kind {}">(
            static_cast<int>(how));
    if (nulls_equal && (how == JoinHow::Cross || how == JoinHow::Lookup ||
                        how == JoinHow::Nest))
        return invalid_argument<
            "join: nulls_equal does not apply to a {} join">(
            how == JoinHow::Cross    ? "cross"
            : how == JoinHow::Lookup ? "lookup"
                                     : "nest");
    if (how == JoinHow::Cross) return {};
    if (left_on.empty()) return invalid_argument<"join: no key columns">();
    if (left_on.size() != right_on.size())
        return invalid_argument<
            "join: left_on and right_on differ in length">();
    if (how == JoinHow::Nest && suffix.empty())
        return invalid_argument<
            "join: a nest join names its list column with `suffix`">();
    for (const dstd::String& k : right_on) {
        const std::int64_t ri = index_of<dstd::SharedString>(right.names, k);
        if (ri < 0) return not_found<"join: no right column named {}">(k);
        DFTRACER_UTILS_TRY_VOID(
            check_join_key(right.columns[static_cast<std::size_t>(ri)].type()));
    }
    return {};
}

dstd::Result<HashJoin> HashJoin::make_unindexed(
    DataFrame right, dstd::Vector<dstd::String> left_on,
    dstd::Vector<dstd::String> right_on, JoinHow how, dstd::String suffix,
    bool nulls_equal, const memory::Reservation* promise) {
    DFTRACER_UTILS_TRY_VOID(
        check(right, left_on, right_on, how, suffix, nulls_equal));
    if (how == JoinHow::Cross) {
        left_on.clear();
        right_on.clear();
    }
    return HashJoin(std::move(right), std::move(left_on), std::move(right_on),
                    how, std::move(suffix), nulls_equal, promise);
}

dstd::Result<HashJoin> HashJoin::make_unprobed(
    DataFrame right, dstd::Vector<dstd::String> left_on,
    dstd::Vector<dstd::String> right_on, JoinHow how, dstd::String suffix,
    bool nulls_equal, const memory::Reservation* promise) {
    DFTRACER_UTILS_TRY(HashJoin out,
                       make_unindexed(std::move(right), std::move(left_on),
                                      std::move(right_on), how,
                                      std::move(suffix), nulls_equal, promise));
    DFTRACER_UTILS_TRY_VOID(named("join", out.make_marks()));
    return out;
}

dstd::Result<HashJoin> HashJoin::make(DataFrame right,
                                      dstd::Vector<dstd::String> left_on,
                                      dstd::Vector<dstd::String> right_on,
                                      JoinHow how, dstd::String suffix,
                                      bool nulls_equal,
                                      dstd::Optional<JoinIndex> index,
                                      const memory::Reservation* promise) {
    DFTRACER_UTILS_TRY(HashJoin out,
                       make_unindexed(std::move(right), std::move(left_on),
                                      std::move(right_on), how,
                                      std::move(suffix), nulls_equal, promise));
    if (!index) {
        JoinKeySpan span;
        if (!nulls_equal) span.add(out.right_, out.right_on_);
        index = span.index(static_cast<std::size_t>(out.right_.num_rows()));
    }
    out.own_ = *index;
    DFTRACER_UTILS_TRY_VOID(named("join", out.build_index(*index)));
    return out;
}

HashJoin::HashJoin(DataFrame right, dstd::Vector<dstd::String> left_on,
                   dstd::Vector<dstd::String> right_on, JoinHow how,
                   dstd::String suffix, bool nulls_equal,
                   const memory::Reservation* promise)
    : right_(std::move(right)),
      left_on_(std::move(left_on)),
      right_on_(std::move(right_on)),
      how_(how),
      suffix_(suffix.empty() ? DEFAULT_SUFFIX : suffix),
      nulls_equal_(nulls_equal),
      promise_(promise) {
    index_.forms.resize(right_on_.size());
}

const Series& HashJoin::right_key(std::size_t p) const {
    return right_.columns[static_cast<std::size_t>(
        index_of<dstd::SharedString>(right_.names, right_on_[p]))];
}

dstd::Result<void> HashJoin::make_keys(std::size_t more,
                                       memory::Reservation& room) {
    if (asks_room(promise_)) {
        // The sizer reads these columns until it has its sum.
        dstd::Vector<Series> views;
        views.reserve(right_on_.size());
        RowSizer copied;
        for (std::size_t p = index_.keys.size(); p < right_on_.size(); ++p) {
            DFTRACER_UTILS_TRY(Series view, try_view_rows(right_key(p)));
            const Series& c = views.emplace_back(std::move(view));
            if (!reads_flat(c)) copied.add(c);
            // The FLAT key is there until its other form is made.
            if (index_.forms[p] == KeyForm::Text) copied.add(c);
            if (index_.forms[p] == KeyForm::Double)
                copied.fixed += sizeof(double);
        }
        const auto need =
            dstd::bits::add_sat(copied.spread(right_.num_rows()).total, more);
        if (!take_room(room, promise_, need)) return no_index_room(need);
    }
    index_.keys.reserve(right_on_.size());
    for (std::size_t p = index_.keys.size(); p < right_on_.size(); ++p) {
        DFTRACER_UTILS_TRY(Series key, flat(right_key(p)));
        switch (index_.forms[p]) {
            case KeyForm::Own:
                break;
            case KeyForm::Double: {
                DFTRACER_UTILS_TRY(
                    key, try_series([&] { return key.cast(TypeId::Float64); }));
                break;
            }
            case KeyForm::Text: {
                DFTRACER_UTILS_TRY(key, to_plain_text(key));
                break;
            }
        }
        index_.keys.push_back(std::move(key));
    }
    return {};
}

dstd::Result<void> HashJoin::make_marks() {
    if (!keeps_unmatched_right(how_) || right_matched_.size() != 0) return {};
    const auto rows = static_cast<std::size_t>(right_.num_rows());
    DFTRACER_UTILS_TRY(right_matched_,
                       Scratch<std::atomic<std::uint8_t>>::try_make(rows));
    std::uninitialized_value_construct_n(right_matched_.data(), rows);
    return {};
}

dstd::Result<void> HashJoin::build_index(JoinIndex index) {
    const std::int64_t n = right_.num_rows();
    const auto rows = static_cast<std::size_t>(n);
    memory::Reservation room;
    DFTRACER_UTILS_TRY_VOID(
        make_keys(build_row_bytes(rows, how_, index), room));
    // What a build that was refused left.
    index_.first = FirstRows{};
    index_.direct.release();

    DFTRACER_UTILS_TRY_VOID(make_marks());
    index_.is_typed = how_ == JoinHow::Cross;
    if (index_.is_typed) return {};

    const dstd::Vector<KeyView> views = key_views(index_.keys, nulls_equal_);
    DFTRACER_UTILS_TRY_VOID(index_.next.try_assign(rows, -1));
    if (can_skip_hashes(index, how_)) {
        index_.direct_base = index.base;
        DFTRACER_UTILS_TRY_VOID(index_.direct.try_assign(1, -1));
        for (std::int64_t i = n - 1; i >= 0; --i)
            if (!views[0].is_null(i))
                index_.next[static_cast<std::size_t>(i)] =
                    std::exchange(index_.direct[0], i);
        index_.has_repeats = true;
        index_.is_typed = true;
        return {};
    }
    Scratch<std::uint8_t> null_row;
    DFTRACER_UTILS_TRY(auto hashes, build_hashes(views, n, null_row));
    // These bytes are taken now, so the room for them must not count twice.
    room.release();

    // With no room for the array the hash table serves.
    if (index.slots && !take_room(room, promise_, index_bytes(index, rows)))
        index = {};
    if (!index.slots) {
        const auto map_bytes = index_bytes(index, rows);
        if (!take_room(room, promise_, map_bytes))
            return no_index_room(map_bytes);
    }
    if (index.slots) {
        index_.direct_base = index.base;
        DFTRACER_UTILS_TRY_VOID(index_.direct.try_assign(index.slots, -1));
        for (std::int64_t i = n - 1; i >= 0; --i) {
            if (null_row[static_cast<std::size_t>(i)]) continue;
            std::int64_t& slot = index_.direct[static_cast<std::size_t>(
                hashes[static_cast<std::size_t>(i)] - index_.direct_base)];
            if (slot >= 0) {
                index_.next[static_cast<std::size_t>(i)] = slot;
                index_.has_repeats = true;
            }
            slot = i;
        }
    } else {
        DFTRACER_UTILS_TRY_VOID(index_.first.try_reserve(rows));
        // Insert back to front so each chain lists its rows in ascending
        // order.
        for (std::int64_t i = n - 1; i >= 0; --i) {
            if (null_row[static_cast<std::size_t>(i)]) continue;
            const std::int64_t later = index_.first.try_exchange(
                hashes[static_cast<std::size_t>(i)], i);
            if (later == FirstRows::REFUSED) return index_.first.refusal();
            if (later >= 0) {
                index_.next[static_cast<std::size_t>(i)] = later;
                index_.has_repeats = true;
            }
        }
    }
    if (how_ == JoinHow::Lookup &&
        (!conflicts_given_ || index_.conflicts.empty())) {
        // The list takes less than these two.
        hashes.reset();
        null_row.reset();
        // Those that a caller gave need the first row of each key beside it.
        const std::size_t need =
            rows * sizeof(std::int64_t) * (given_conflicts_.empty() ? 1 : 2);
        if (!take_room(room, promise_, need)) return no_index_room(need);
        DFTRACER_UTILS_TRY_VOID(find_conflicts(true, index_.conflicts));
        if (!given_conflicts_.empty())
            DFTRACER_UTILS_TRY_VOID(
                add_conflicts(true, given_conflicts_, index_.conflicts));
    }
    index_.is_typed = true;
    return {};
}

template <class Name>
dstd::Result<dstd::Vector<std::int64_t>> HashJoin::left_key_indices(
    dstd::Span<const Name> left_names) const {
    dstd::Vector<std::int64_t> idx;
    idx.reserve(left_on_.size());
    for (const dstd::String& k : left_on_) {
        const std::int64_t li = index_of(left_names, k);
        if (li < 0) return not_found<"join: no left column named {}">(k);
        idx.push_back(li);
    }
    return idx;
}

namespace {

// A key is the first column of its name.
template <class Name>
bool is_first_of_name(dstd::Span<const Name> names, std::size_t at) {
    return index_of(names, names[at]) == static_cast<std::int64_t>(at);
}

}  // namespace

template <class Name>
std::int64_t HashJoin::shared_key_of(dstd::Span<const Name> left_names,
                                     std::size_t li) const {
    for (std::size_t p = 0; p < left_on_.size(); ++p)
        if (dstd::StringView{left_on_[p]} == dstd::StringView{left_names[li]} &&
            dstd::StringView{right_on_[p]} ==
                dstd::StringView{left_names[li]} &&
            is_first_of_name(left_names, li))
            return static_cast<std::int64_t>(p);
    return -1;
}

dstd::Result<dstd::Vector<dstd::String>> HashJoin::out_names(
    dstd::Span<const dstd::String> left_names) const {
    return join_out_names<dstd::SharedString>(
        left_names, right_.names, left_on_, right_on_, how_, suffix_);
}

namespace {

template <class LeftName, class RightName>
JoinRightLayout right_layout(dstd::Span<const LeftName> left_names,
                             dstd::Span<const RightName> right_names,
                             dstd::Span<const dstd::String> left_on,
                             dstd::Span<const dstd::String> right_on,
                             JoinHow how, dstd::StringView suffix) {
    JoinRightLayout out;
    if (left_only(how)) return out;
    if (how == JoinHow::Nest) {
        for (std::size_t ri = 0; ri < right_names.size(); ++ri) {
            out.keep.push_back(ri);
            out.names.push_back(shared_name(right_names[ri]));
            out.fills.push_back(-1);
        }
        return out;
    }
    if (how == JoinHow::Lookup) {
        for (std::size_t ri = 0; ri < right_names.size(); ++ri) {
            if (std::find(right_on.begin(), right_on.end(), right_names[ri]) !=
                    right_on.end() &&
                is_first_of_name(right_names, ri))
                continue;
            out.keep.push_back(ri);
            out.names.push_back(shared_name(right_names[ri]));
            out.fills.push_back(index_of(left_names, right_names[ri]));
        }
        return out;
    }
    const dstd::StringView sfx =
        suffix.empty() ? dstd::StringView(DEFAULT_SUFFIX) : suffix;
    for (std::size_t ri = 0; ri < right_names.size(); ++ri) {
        const dstd::StringView name{right_names[ri]};
        bool shared_key = false;
        for (std::size_t p = 0; p < right_on.size(); ++p)
            if (right_on[p] == name && left_on[p] == name) shared_key = true;
        if (shared_key && is_first_of_name(right_names, ri)) continue;
        out.keep.push_back(ri);
        if (index_of(left_names, name) >= 0) {
            dstd::String named{name};
            named += sfx;
            out.names.push_back(dstd::SharedString{std::move(named)});
        } else
            out.names.push_back(shared_name(right_names[ri]));
        out.fills.push_back(-1);
    }
    return out;
}

}  // namespace

template <class LeftName, class RightName>
dstd::Result<JoinRightLayout> join_right_layout(
    dstd::Span<const LeftName> left_names,
    dstd::Span<const RightName> right_names,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix) {
    if (left_on.size() != right_on.size())
        return invalid_argument<
            "join: left_on and right_on differ in length">();
    return right_layout(left_names, right_names, left_on, right_on, how,
                        suffix);
}

template <class RightName>
dstd::Result<dstd::Vector<dstd::String>> join_out_names(
    dstd::Span<const dstd::String> left_names,
    dstd::Span<const RightName> right_names,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix) {
    for (const dstd::String& k : right_on)
        if (index_of(right_names, k) < 0)
            return not_found<"join: no right column named {}">(k);
    for (const dstd::String& k : left_on)
        if (index_of(left_names, k) < 0)
            return not_found<"join: no left column named {}">(k);
    dstd::Vector<dstd::String> out(left_names.begin(), left_names.end());
    if (how == JoinHow::Nest) {
        if (suffix.empty())
            return invalid_argument<
                "join: a nest join names its list column with `suffix`">();
        out.emplace_back(suffix);
        return out;
    }
    auto layout = join_right_layout(left_names, right_names, left_on, right_on,
                                    how, suffix);
    if (!layout) return layout.error();
    for (std::size_t i = 0; i < layout->names.size(); ++i)
        if (layout->fills[i] < 0) out.emplace_back(layout->names[i].view());
    return out;
}

template dstd::Result<JoinRightLayout> join_right_layout(
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>,
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>, JoinHow,
    dstd::StringView);
template dstd::Result<JoinRightLayout> join_right_layout(
    dstd::Span<const dstd::String>, dstd::Span<const dstd::SharedString>,
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>, JoinHow,
    dstd::StringView);
template dstd::Result<JoinRightLayout> join_right_layout(
    dstd::Span<const dstd::SharedString>, dstd::Span<const dstd::SharedString>,
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>, JoinHow,
    dstd::StringView);
template dstd::Result<dstd::Vector<dstd::String>> join_out_names(
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>,
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>, JoinHow,
    dstd::StringView);
template dstd::Result<dstd::Vector<dstd::String>> join_out_names(
    dstd::Span<const dstd::String>, dstd::Span<const dstd::SharedString>,
    dstd::Span<const dstd::String>, dstd::Span<const dstd::String>, JoinHow,
    dstd::StringView);

dstd::Result<dstd::Vector<Field>> join_out_fields(
    dstd::Span<const Field> left, dstd::Span<const Field> right,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix) {
    dstd::Vector<dstd::String> left_names;
    left_names.reserve(left.size());
    for (const Field& f : left) left_names.push_back(f.name);
    dstd::Vector<dstd::String> right_names;
    right_names.reserve(right.size());
    for (const Field& f : right) right_names.push_back(f.name);
    auto names = join_out_names<dstd::String>(left_names, right_names, left_on,
                                              right_on, how, suffix);
    if (!names) return names.error();
    for (std::size_t i = 0; i < left_on.size() && i < right_on.size(); ++i) {
        const auto& a =
            left[index_of<dstd::String>(left_names, left_on[i])].type;
        const auto& b =
            right[index_of<dstd::String>(right_names, right_on[i])].type;
        if (a.id == b.id && (a.time_unit() != b.time_unit() ||
                             a.timezone_id() != b.timezone_id() ||
                             a.decimal_scale() != b.decimal_scale()))
            return invalid_argument<
                "join: key '{}' has different units, zones or scales">(
                left_on[i]);
    }
    dstd::Vector<Field> out;
    out.reserve(left.size() + right.size());
    for (const Field& f : left) out.push_back(Field{f.name, f.type, true});
    if (how == JoinHow::Nest) {
        dstd::Vector<Field> members;
        for (const Field& f : right)
            members.push_back(Field{f.name, f.type, true});
        out.push_back(Field{dstd::String(suffix),
                            list_of(struct_of(std::move(members))), true});
        return out;
    }
    const JoinRightLayout layout = right_layout<dstd::String, dstd::String>(
        left_names, right_names, left_on, right_on, how, suffix);
    for (std::size_t i = 0; i < layout.keep.size(); ++i) {
        const Field f{dstd::String{layout.names[i].view()},
                      right[layout.keep[i]].type, true};
        if (layout.fills[i] >= 0)
            out[static_cast<std::size_t>(layout.fills[i])] = f;
        else
            out.push_back(f);
    }
    return out;
}

dstd::Result<DataFrame> HashJoin::probe(const DataFrame& left,
                                        dstd::Span<std::uint8_t> left_matched) {
    ProbePlace at;
    auto out = probe_some(left, at, memory::NO_SPILL_BUDGET, left_matched);
    if (out && at.left < left.num_rows())
        return invalid_argument<
            "join: the lists of {} left rows have more than the {} items that "
            "one list column holds">(left.num_rows(), most_list_items());
    return out;
}

const RowSpread& HashJoin::right_spread(
    dstd::Span<const dstd::SharedString> left_names) {
    if (spread_) return *spread_;
    spread_.emplace();
    spread_->columns =
        right_layout<dstd::SharedString, dstd::SharedString>(
            left_names, right_.names, left_on_, right_on_, how_, suffix_)
            .keep;
    RowSizer sizer;
    for (const std::size_t c : spread_->columns) sizer.add(right_.columns[c]);
    const std::int64_t rows = right_.num_rows();
    const RowSizer::Spread s = sizer.spread(rows);
    spread_->widest = std::max(s.widest, sizer.at(-1));
    spread_->mean =
        s.total / static_cast<std::size_t>(std::max<std::int64_t>(rows, 1));
    return *spread_;
}

std::uint64_t HashJoin::most_bytes(const DataFrame& left) {
    const auto l = static_cast<std::uint64_t>(left.num_rows());
    const auto r = static_cast<std::uint64_t>(right_.num_rows());
    bool is_once = index_.is_typed && !index_.has_repeats && !left_on_.empty();
    // Keys of two types are indexed once more, and can be equal then.
    for (std::size_t p = 0; is_once && p < left_on_.size(); ++p)
        is_once =
            left.column(left_on_[p]).data_type() == right_key(p).data_type();
    // The right rows that a left row meets.
    const std::uint64_t each = is_once ? 1 : r;
    const std::uint64_t pairs = mul_sat(l, each);
    // The row lists, and for each column an offset and a validity byte.
    const std::uint64_t beside = 3 * sizeof(std::int64_t) +
                                 (left.columns.size() + right_.columns.size()) *
                                     (sizeof(std::int64_t) + 1);
    const std::uint64_t lists = mul_sat(add_sat(pairs, l + r), beside);
    if (lists > Holder::MOST_FLOOR) return lists;
    const std::uint64_t left_bytes =
        mul_sat<std::uint64_t>(spill::columns_bytes(left.columns), each + 1);
    const std::uint64_t right_bytes = mul_sat<std::uint64_t>(
        add_sat(pairs, r), right_spread(left.names).widest);
    return add_sat(lists, add_sat(left_bytes, right_bytes));
}

dstd::Result<DataFrame> HashJoin::probe_some(
    const DataFrame& left, ProbePlace& at, std::uint64_t bytes,
    dstd::Span<std::uint8_t> left_matched) {
    if (failed_) return *failed_;
    auto out = named("join", probe_rows(left, at, bytes, left_matched));
    if (!out && keeps_unmatched_right(how_)) failed_ = out.error();
    return out;
}

dstd::Result<DataFrame> HashJoin::probe_rows(
    const DataFrame& left, ProbePlace& at, std::uint64_t bytes,
    dstd::Span<std::uint8_t> left_matched) {
    auto indices = left_key_indices<dstd::SharedString>(left.names);
    if (!indices) return indices.error();
    const dstd::Vector<std::int64_t>& key_idx = *indices;
    // A key view strides both sides by the left width.
    for (std::size_t p = 0; p < key_idx.size(); ++p) {
        const Series& lc = left.columns[static_cast<std::size_t>(key_idx[p])];
        const Series& rc = right_key(p);
        const std::int32_t lw = lc.handle()->fixed_size();
        const std::int32_t rw = rc.handle()->fixed_size();
        if (lc.type() == rc.type() && lw != rw)
            return invalid_argument<
                "join: key '{}' is {} bytes wide on the left but '{}' is {} "
                "on the right">(left_on_[p], lw, right_on_[p], rw);
    }
    if (by_value(how_)) {
        if (!left_matched.empty() && how_ == JoinHow::Lookup)
            dstd::fatal("join: a lookup join cannot be probed block by block");
        return probe_values(left, key_idx, at, bytes, left_matched);
    }
    std::uint8_t* matched = left_matched.data();
    if (auto kept = keep_keys(left, key_idx, at); !kept) return kept.error();
    const dstd::Vector<Series>& left_keys = at.kept.keys.columns;
    for (std::size_t p = 0; p < key_idx.size(); ++p) {
        const Series& lc = left_keys[p];
        const Series& rc = index_.keys[p];
        // Rows read back from a spill have the narrow type of a wide text.
        if (narrow_varwidth_type(lc.type()) != narrow_varwidth_type(rc.type()))
            return invalid_argument<
                "join: key '{}' is {} on the left but '{}' is {} on the "
                "right">(left_on_[p], type_name(lc.type()), right_on_[p],
                         type_name(rc.type()));
    }

    const std::int64_t n = left.num_rows();
    const std::int64_t nright = right_.num_rows();
    const bool bounded = bytes != memory::NO_SPILL_BUDGET;
    const bool resumed = at.left > 0 || at.right >= 0;
    // The left rows from `at`; a probe that goes on takes one thread's share,
    // since a key with many matches fills the lists from its first rows.
    const std::int64_t from = at.left;
    const std::int64_t to = resumed ? std::min(n, from + PROBE_GRAIN) : n;
    // Probed in parallel: each chunk of left rows writes its own pair lists,
    // stitched in chunk order so the output stays in left order.
    const std::int64_t chunks = (to - from + PROBE_GRAIN - 1) / PROBE_GRAIN;
    constexpr std::int64_t FITS32 = std::numeric_limits<std::int32_t>::max();
    // A cross join lists two 64-bit rows once, which takes less.
    const bool narrow =
        how_ == JoinHow::Cross || (n < FITS32 && nright < FITS32);
    // The pairs to list at most: about what fills `bytes`, more when each left
    // row may leave once and share its columns.
    std::int64_t most = std::numeric_limits<std::int64_t>::max();
    memory::Reservation room;
    if (bounded) {
        if (!at.kept.mean)
            at.kept.mean =
                spill::columns_bytes(left.columns) /
                static_cast<std::size_t>(std::max<std::int64_t>(n, 1));
        const std::uint64_t row = right_spread(left.names).mean + *at.kept.mean;
        const std::uint64_t pair = narrow ? PAIR_BYTES : 2 * PAIR_BYTES;
        most = static_cast<std::int64_t>(std::max<std::uint64_t>(
            std::min(bytes / pair, std::max<std::uint64_t>(
                                       bytes / std::max<std::uint64_t>(row, 1),
                                       static_cast<std::uint64_t>(n - from))),
            1));
        most = grown_from(at.kept.gave, most);
        // Each chunk lists one pair at least.
        while (!take_room(
            room, promise_,
            static_cast<std::size_t>(std::max(most, chunks) * pair))) {
            if (most <= chunks) return no_room(chunks * pair);
            most /= 2;
        }
    }
    // Where the pairs listed end, `to` when all of them fit.
    struct PairAt {
        std::int64_t left;
        std::int64_t right;
    };
    PairAt end{to, -1};
    // Whether some left row met more than one right row. Else the left rows
    // come out in order, each at most once: a filter of the left frame.
    std::atomic<bool> repeats{false};

    // The pair lists a probe writes, then the gathers over them. The index
    // width is the caller's: 32-bit when both sides fit, since the lists
    // and the gathers are memory-bound and polars' are 32-bit.
    auto probe_into =
        [&]<class Idx>(dstd::RawBuffer<Idx>& left_idx,
                       dstd::RawBuffer<Idx>& right_idx) -> dstd::Result<void> {
        const dstd::Vector<KeyView> lviews = key_views(left_keys, nulls_equal_);
        const dstd::Vector<KeyView> rviews =
            key_views(index_.keys, nulls_equal_);
        constexpr std::int64_t GRAIN = PROBE_GRAIN;
        const std::int64_t rows = to - from;
        const auto chunk_most = static_cast<std::size_t>(
            chunks > 1 && bounded ? std::max<std::int64_t>(most / chunks * 2, 1)
                                  : most);
        // The pair a range stopped before, its left row -1 when it did not.
        dstd::Vector<PairAt> stops(static_cast<std::size_t>(chunks),
                                   PairAt{-1, -1});
        dstd::Vector<dstd::RawBuffer<Idx>> lparts(
            static_cast<std::size_t>(chunks));
        dstd::Vector<dstd::RawBuffer<Idx>> rparts(
            static_cast<std::size_t>(chunks));
        TaskRefusals refused;
        const bool track_right = right_matched_.size() != 0;
        const bool semi = how_ == JoinHow::Semi;
        const bool anti = how_ == JoinHow::Anti;
        const bool emits_unmatched =
            !matched && (anti || keeps_unmatched_left(how_));
        // The row loop over three probes: is the key null, the first
        // candidate row, does candidate r equal row i. Each mode below
        // passes its own three, inlined, so the common single 8-byte key
        // reads one word per row and compares one word per candidate.
        // A chunk's pair lists grow by direct stores through a cursor;
        // push_back is a call per row that the loop cannot afford. A pair has
        // one place in both lists, so one check covers them.
        struct Pairs {
            dstd::RawBuffer<Idx>& lv;
            dstd::RawBuffer<Idx>& rv;
            TaskRefusals& refused;
            bool both;
            std::size_t most;
            Idx* l = nullptr;
            Idx* r = nullptr;
            std::size_t held = 0;
            std::size_t n = 0;
            // A resize alone may take more than `to`, which the room asked
            // for the lists does not hold. False, with nothing to write to,
            // when there is no memory.
            bool resize(std::size_t to) {
                for (dstd::RawBuffer<Idx>* list : {&lv, &rv}) {
                    if (list == &rv && !both) break;
                    if (!refused.granted(list->try_reserve(to)) ||
                        !refused.granted(list->try_resize(to)))
                        return false;
                }
                l = lv.data();
                r = rv.data();
                held = to;
                return true;
            }
            // Makes room for more. False at `most`, or for no memory.
            bool grow() {
                return n < most && resize(std::min(most, held * 2 + 1024));
            }
        };
        auto run = [&](auto is_null, auto first_of, auto equal) {
            // The flags are read per row, so each task holds its own copy.
            parallel_for(
                rows, GRAIN,
                [&, matched, semi, anti, emits_unmatched, track_right](
                    std::int64_t b, std::int64_t e) {
                    if (refused.is_set()) return;
                    const auto chunk = static_cast<std::size_t>(b / GRAIN);
                    // A range can span several chunks.
                    const std::size_t limit = std::min(
                        static_cast<std::size_t>(most),
                        dstd::bits::mul_sat(chunk_most,
                                            static_cast<std::size_t>(
                                                (e - b + GRAIN - 1) / GRAIN)));
                    Pairs out{lparts[chunk], rparts[chunk], refused,
                              !left_only(how_), limit};
                    if (!out.resize(
                            std::min(static_cast<std::size_t>(e - b), limit)))
                        return;
                    // The right row the first left row goes on from.
                    std::int64_t next = b == 0 ? at.right : -1;
                    for (std::int64_t i = from + b; i < from + e; ++i) {
                        std::int64_t r = next;
                        next = -1;
                        if (r < 0 && !is_null(i)) {
                            r = first_of(i);
                            // The first chain row whose key really equals; the
                            // rest of the chain is walked below the same way.
                            while (r >= 0 && !equal(i, r))
                                r = index_.next[static_cast<std::size_t>(r)];
                        }
                        if (r < 0 && !emits_unmatched) continue;
                        if (r >= 0 && matched) matched[i] = 1;
                        if (r < 0 || semi) {
                            if (matched) continue;
                            if (out.n == out.held && !out.grow()) {
                                stops[chunk] = {i, -1};
                                break;
                            }
                            out.l[out.n] = static_cast<Idx>(i);
                            if (out.both) out.r[out.n] = Idx{-1};
                            ++out.n;
                            continue;
                        }
                        if (anti) continue;
                        bool met = false;
                        for (; r >= 0;
                             r = index_.next[static_cast<std::size_t>(r)]) {
                            if (!equal(i, r)) continue;
                            if (out.n == out.held && !out.grow()) {
                                stops[chunk] = {i, r};
                                break;
                            }
                            if (met)
                                repeats.store(true, std::memory_order_relaxed);
                            met = true;
                            out.l[out.n] = static_cast<Idx>(i);
                            out.r[out.n] = static_cast<Idx>(r);
                            ++out.n;
                            if (track_right)
                                right_matched_[static_cast<std::size_t>(r)]
                                    .store(1, std::memory_order_relaxed);
                        }
                        if (r >= 0) break;
                    }
                    out.resize(out.n);
                });
        };
        const bool one_word = !nulls_equal_ && lviews.size() == 1 &&
                              lviews[0].kind == KeyView::Fixed &&
                              lviews[0].width == 8 &&
                              lviews[0].is_float == rviews[0].is_float;
        if (one_word && lviews[0].is_float) {
            // The one-word probe over canonical bits: -0.0 is 0.0 and every
            // NaN is one value (the build side hashed the same bits).
            const auto* lk =
                reinterpret_cast<const std::uint64_t*>(lviews[0].data);
            const std::uint8_t* lv = lviews[0].validity;
            run(
                [&](std::int64_t i) {
                    return lv && !((lv[i >> 3] >> (i & 7)) & 1);
                },
                [&](std::int64_t i) {
                    return index_.first.find(canonical_f64_bits(lk[i]));
                },
                // The table is keyed by the whole canonical word, so a chain
                // holds only rows that equal it.
                [&](std::int64_t, std::int64_t) { return true; });
        } else if (one_word && !index_.direct.empty()) {
            const auto* lk =
                reinterpret_cast<const std::uint64_t*>(lviews[0].data);
            const auto* rk =
                reinterpret_cast<const std::uint64_t*>(rviews[0].data);
            const std::uint8_t* lv = lviews[0].validity;
            const std::uint64_t base = index_.direct_base;
            const std::uint64_t span = index_.direct.size();
            const std::int64_t* direct = index_.direct.data();
            run(
                [&](std::int64_t i) {
                    return lv && !((lv[i >> 3] >> (i & 7)) & 1);
                },
                [&](std::int64_t i) {
                    const std::uint64_t slot = lk[i] - base;
                    return slot < span ? direct[slot] : std::int64_t{-1};
                },
                [&](std::int64_t i, std::int64_t r) { return lk[i] == rk[r]; });
        } else if (one_word) {
            const auto* lk =
                reinterpret_cast<const std::uint64_t*>(lviews[0].data);
            const auto* rk =
                reinterpret_cast<const std::uint64_t*>(rviews[0].data);
            const std::uint8_t* lv = lviews[0].validity;
            run(
                [&](std::int64_t i) {
                    return lv && !((lv[i >> 3] >> (i & 7)) & 1);
                },
                [&](std::int64_t i) { return index_.first.find(lk[i]); },
                [&](std::int64_t i, std::int64_t r) { return lk[i] == rk[r]; });
        } else {
            run([&](std::int64_t i) { return any_null(lviews, i); },
                [&](std::int64_t i) {
                    const std::uint64_t h = row_hash(lviews, i);
                    if (!index_.direct.empty()) {
                        const std::uint64_t slot = h - index_.direct_base;
                        return slot < index_.direct.size()
                                   ? index_
                                         .direct[static_cast<std::size_t>(slot)]
                                   : std::int64_t{-1};
                    }
                    return index_.first.find(h);
                },
                [&](std::int64_t i, std::int64_t r) {
                    return rows_equal(lviews, i, rviews, r);
                });
        }
        DFTRACER_UTILS_TRY_VOID(refused.result());
        dstd::Vector<std::size_t> starts(lparts.size() + 1, 0);
        // The pairs that leave are the first `most` in left order, up to the
        // first chunk that stopped.
        for (std::size_t c = 0; c < lparts.size(); ++c) {
            const std::size_t kept = std::min(
                lparts[c].size(), static_cast<std::size_t>(most) - starts[c]);
            starts[c + 1] = starts[c] + kept;
            const bool cut = kept < lparts[c].size();
            if (!cut && stops[c].left < 0) continue;
            end = cut ? PairAt{lparts[c][kept],
                               rparts[c].empty() ? -1 : rparts[c][kept]}
                      : stops[c];
            starts.resize(c + 2);
            break;
        }
        DFTRACER_UTILS_TRY_VOID(left_idx.try_resize(starts.back()));
        if (!left_only(how_))
            DFTRACER_UTILS_TRY_VOID(right_idx.try_resize(starts.back()));
#if DFTRACER_UTILS_TEST_PROBES
        std::uint64_t listed = 0;
        std::uint64_t held = left_idx.capacity() + right_idx.capacity();
        for (std::size_t c = 0; c < lparts.size(); ++c) {
            listed += lparts[c].size();
            held += lparts[c].capacity() + rparts[c].capacity();
        }
        g_join_pairs_listed.fetch_add(listed, std::memory_order_relaxed);
        g_join_list_bytes.store(
            std::max(g_join_list_bytes.load(std::memory_order_relaxed),
                     held * sizeof(Idx)),
            std::memory_order_relaxed);
#endif
        parallel_for(
            static_cast<std::int64_t>(starts.size()) - 1, 1,
            [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t c = b; c < e; ++c) {
                    const auto ci = static_cast<std::size_t>(c);
                    const std::size_t kept = starts[ci + 1] - starts[ci];
                    std::copy_n(lparts[ci].begin(), kept,
                                left_idx.begin() +
                                    static_cast<std::ptrdiff_t>(starts[ci]));
                    if (!rparts[ci].empty())
                        std::copy_n(
                            rparts[ci].begin(), kept,
                            right_idx.begin() +
                                static_cast<std::ptrdiff_t>(starts[ci]));
                }
            });
        return {};
    };
    // Gathers the pairs, as many of the first ones as `bytes` holds, and moves
    // `at` past them.
    auto emit =
        [&]<class Idx>(
            dstd::RawBuffer<Idx>& left_idx,
            dstd::RawBuffer<Idx>& right_idx) -> dstd::Result<DataFrame> {
        room.release();
        // Every left row was seen and leaves at most once: its columns are
        // shared or filtered. Else they are gathered.
        const auto whole = [&] {
            return !resumed && end.left == n && !repeats.load();
        };
        if (bounded && !left_idx.empty()) {
            auto fitted = fit(left, at, dstd::Span<const Idx>(left_idx),
                              dstd::Span<const Idx>(right_idx), bytes, room);
            if (!fitted) return fitted.error();
            if (*fitted < left_idx.size()) {
                end = {left_idx[*fitted],
                       right_idx.empty() ? -1 : right_idx[*fitted]};
                left_idx.resize(*fitted);
                if (!right_idx.empty()) right_idx.resize(*fitted);
            }
        }
        DataFrame out;
        out.names = left.names;
        out.columns.reserve(left.columns.size() + right_.columns.size());
        const auto kept = static_cast<std::int64_t>(left_idx.size());
        if (!whole()) {
            for (const Series& c : left.columns) {
                DFTRACER_UTILS_TRY(
                    Series rows,
                    try_take(*c.handle(), dstd::Span<const Idx>(left_idx)));
                out.columns.push_back(std::move(rows));
            }
        } else if (kept == n) {
            // Every left row once, in order: the left columns as they are.
            for (const Series& c : left.columns)
                out.columns.push_back(c.share());
        } else {
            // The kept rows as a mask, a task owning whole bytes of it.
            DFTRACER_UTILS_TRY(BufferView mask, try_make_bitmap(n));
            std::uint8_t* const bits = writable(mask);
            constexpr std::int64_t BYTE_GRAIN = std::int64_t{1} << 13;
            parallel_for(
                (n + 7) / 8, BYTE_GRAIN, [&](std::int64_t b, std::int64_t e) {
                    const Idx* first = left_idx.data();
                    const Idx* last = first + left_idx.size();
                    const Idx* i =
                        std::lower_bound(first, last, static_cast<Idx>(b * 8));
                    for (; i != last && *i < e * 8; ++i)
                        bits[*i >> 3] |=
                            static_cast<std::uint8_t>(1u << (*i & 7));
                });
            DFTRACER_UTILS_TRY(
                dstd::Vector<Series> kept_cols,
                try_filter_all(left.columns, bits, n, left_idx.data(), kept));
            for (Series& c : kept_cols) out.columns.push_back(std::move(c));
        }
        JoinRightLayout layout =
            right_layout<dstd::SharedString, dstd::SharedString>(
                left.names, right_.names, left_on_, right_on_, how_, suffix_);
        for (std::size_t i = 0; i < layout.keep.size(); ++i) {
            DFTRACER_UTILS_TRY(
                Series rows, try_take(*right_.columns[layout.keep[i]].handle(),
                                      dstd::Span<const Idx>(right_idx)));
            out.names.push_back(layout.names[i]);
            out.columns.push_back(std::move(rows));
        }
        at.left = end.left;
        at.right = end.right;
        if (kept > 0) at.kept.gave = kept;
        if (at.left < n)
            g_probe_pauses.fetch_add(1, std::memory_order_relaxed);
        else
            at.kept = {};
        return out;
    };

    if (how_ == JoinHow::Cross) {
        if (nright > 1) repeats.store(true);
        RowVector left_idx;
        RowVector right_idx;
        const std::int64_t skip = std::max<std::int64_t>(at.right, 0);
        const auto pairs = static_cast<std::size_t>(std::min(
            most, dstd::bits::mul_sat<std::int64_t>(n - from, nright) - skip));
        DFTRACER_UTILS_TRY_VOID(left_idx.try_resize(pairs));
        DFTRACER_UTILS_TRY_VOID(right_idx.try_resize(pairs));
        end = {n, -1};
        std::size_t k = 0;
        std::int64_t r = skip;
        for (std::int64_t i = from; i < n && nright > 0; ++i, r = 0) {
            const std::int64_t stop =
                std::min(nright, r + static_cast<std::int64_t>(pairs - k));
            for (; r < stop; ++r, ++k) {
                left_idx[k] = i;
                right_idx[k] = r;
            }
            if (r < nright) {
                end = {i, r};
                break;
            }
        }
        return emit.template operator()<std::int64_t>(left_idx, right_idx);
    }
    if (narrow) {
        IdVector left_idx;
        IdVector right_idx;
        DFTRACER_UTILS_TRY_VOID(probe_into(left_idx, right_idx));
        return emit.template operator()<std::int32_t>(left_idx, right_idx);
    }
    RowVector left_idx;
    RowVector right_idx;
    DFTRACER_UTILS_TRY_VOID(probe_into(left_idx, right_idx));
    return emit.template operator()<std::int64_t>(left_idx, right_idx);
}

dstd::Result<void> HashJoin::build_value_index() {
    if (index_.has_values) return {};
    const JoinIndex typed{index_.direct_base, index_.direct.size()};
    // This index then serves every left row, unless a key column has values
    // with no value key: left rows of its own type still need the typed one.
    if (std::all_of(index_.keys.begin(), index_.keys.end(), has_value_key)) {
        // It goes first, as both take too much room side by side, but not when
        // its room and what is free are too little for the keys of the other.
        const auto keys = index_.direct.empty()
                              ? index_.first.size()
                              : static_cast<std::size_t>(std::ranges::count_if(
                                    index_.direct,
                                    [](std::int64_t row) { return row >= 0; }));
        const std::size_t need = keys * sizeof(RowsByKey::value_type);
        const std::size_t freed =
            index_bytes(typed, static_cast<std::size_t>(right_.num_rows()));
        if (need > freed &&
            !dstd::detail::probe_allocation(need - freed, alignof(RowsByKey)))
            return no_index_room(need);
        index_.is_typed = false;
        index_.first = FirstRows{};
        index_.direct.release();
        index_.next.release();
    }
    const auto built = index_values();
    index_.has_values = built.has_value();
    if (index_.has_values) return {};
    index_.by_value = RowsByKey{};
    index_.value_conflicts.release();
    // Left rows of the key types go on with the index that they had.
    if (!index_.is_typed) static_cast<void>(build_index(typed));
    return built;
}

dstd::Result<void> HashJoin::index_values() {
    const std::int64_t n = right_.num_rows();
    DFTRACER_UTILS_TRY(index_.by_value, rows_by_key(index_.keys, n));
    if (how_ != JoinHow::Lookup || (!index_.is_typed && conflicts_given_))
        return {};
    memory::Reservation room;
    const std::size_t need = static_cast<std::size_t>(n) *
                             sizeof(std::int64_t) * (conflicts_given_ ? 2 : 1);
    if (index_.is_typed && !take_room(room, promise_, need))
        return no_index_room(need);
    DFTRACER_UTILS_TRY_VOID(find_conflicts(
        false, index_.is_typed ? index_.value_conflicts : index_.conflicts));
    if (!conflicts_given_) return {};
    return add_conflicts(false, index_.conflicts, index_.value_conflicts);
}

dstd::Result<void> HashJoin::set_lookup_conflicts(
    dstd::Span<const std::int64_t> per_row) {
    if (how_ != JoinHow::Lookup ||
        per_row.size() != static_cast<std::size_t>(right_.num_rows()))
        dstd::fatal("join: lookup conflicts do not match the right rows");
    DFTRACER_UTILS_TRY_VOID(
        named("join", add_conflicts(true, per_row, index_.conflicts)));
    // A JSON key can be indexed once more, as plain text.
    bool has_json = false;
    for (std::size_t p = 0; p < right_on_.size(); ++p)
        has_json = has_json || right_key(p).is_json();
    if (has_json) {
        DFTRACER_UTILS_TRY_VOID(
            named("join", given_conflicts_.try_resize(per_row.size())));
        std::ranges::copy(per_row, given_conflicts_.begin());
    }
    conflicts_given_ = true;
    return {};
}

dstd::Result<void> HashJoin::add_conflicts(bool typed,
                                           dstd::Span<const std::int64_t> given,
                                           RowVector& out) const {
    DFTRACER_UTILS_TRY(const RowVector firsts, heads(index_.keys, typed));
    for (std::size_t r = 0; r < firsts.size(); ++r) {
        if (firsts[r] < 0 || given[r] < 0) continue;
        std::int64_t& slot = out[static_cast<std::size_t>(firsts[r])];
        if (slot < 0) slot = given[r];
    }
    return {};
}

dstd::Result<void> HashJoin::find_conflicts(bool typed, RowVector& out) {
    const std::int64_t n = right_.num_rows();
    DFTRACER_UTILS_TRY_VOID(out.try_assign(static_cast<std::size_t>(n), -1));
    dstd::Vector<std::size_t> values;
    for (std::size_t c = 0; c < right_.columns.size(); ++c)
        if (std::find(right_on_.begin(), right_on_.end(), right_.names[c]) ==
            right_on_.end())
            values.push_back(c);
    auto check = [&](std::int64_t head, std::int64_t r) -> dstd::Result<void> {
        std::int64_t& slot = out[static_cast<std::size_t>(head)];
        if (slot >= 0) return {};
        for (const std::size_t c : values) {
            DFTRACER_UTILS_TRY(const bool is_same, dataframe::query::same_cell(
                                                       right_.columns[c], head,
                                                       right_.columns[c], r));
            if (is_same) continue;
            slot = static_cast<std::int64_t>(c);
            break;
        }
        return {};
    };
    if (!typed) {
        for (const auto& [key, rows] : index_.by_value)
            for (std::size_t i = 1; i < rows.size(); ++i)
                DFTRACER_UTILS_TRY_VOID(check(rows.front(), rows[i]));
        return {};
    }
    const dstd::Vector<KeyView> views = key_views(index_.keys);
    for (std::int64_t r = 0; r < n; ++r) {
        if (any_null(views, r)) continue;
        std::int64_t head = -1;
        const std::uint64_t h = row_hash(views, r);
        if (!index_.direct.empty()) {
            head =
                index_.direct[static_cast<std::size_t>(h - index_.direct_base)];
        } else {
            head = index_.first.find(h);
        }
        while (head >= 0 && !rows_equal(views, r, views, head))
            head = index_.next[static_cast<std::size_t>(head)];
        if (head >= 0 && head != r) DFTRACER_UTILS_TRY_VOID(check(head, r));
    }
    return {};
}

dstd::Result<RowVector> HashJoin::heads(dstd::Span<const Series> left_keys,
                                        bool typed) const {
    const std::int64_t n = left_keys.empty() ? 0 : left_keys.front().length();
    RowVector out;
    DFTRACER_UTILS_TRY_VOID(out.try_assign(static_cast<std::size_t>(n), -1));
    constexpr std::int64_t GRAIN = std::int64_t{1} << 15;
    if (!typed) {
        TaskRefusals refused;
        parallel_for(n, GRAIN, [&](std::int64_t b, std::int64_t e) {
            dstd::String key;
            for (std::int64_t i = b; i < e && !refused.is_set(); ++i) {
                const auto has_key = value_key(key, left_keys, i);
                if (!has_key.has_value()) return refused.keep(has_key.error());
                if (!*has_key) continue;
                const auto it = index_.by_value.find(key);
                if (it == index_.by_value.end()) continue;
                out[static_cast<std::size_t>(i)] =
                    how_ == JoinHow::Nest ? it - index_.by_value.begin()
                                          : it->second.front();
            }
        });
        DFTRACER_UTILS_TRY_VOID(refused.result());
        return out;
    }
    const dstd::Vector<KeyView> lviews = key_views(left_keys);
    const dstd::Vector<KeyView> rviews = key_views(index_.keys);
    parallel_for(n, GRAIN, [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t i = b; i < e; ++i) {
            if (any_null(lviews, i)) continue;
            const std::uint64_t h = row_hash(lviews, i);
            std::int64_t r = -1;
            if (!index_.direct.empty()) {
                const std::uint64_t at = h - index_.direct_base;
                if (at < index_.direct.size())
                    r = index_.direct[static_cast<std::size_t>(at)];
            } else {
                r = index_.first.find(h);
            }
            while (r >= 0 && !rows_equal(lviews, i, rviews, r))
                r = index_.next[static_cast<std::size_t>(r)];
            out[static_cast<std::size_t>(i)] = r;
        }
    });
    return out;
}

std::size_t HashJoin::member_count(dstd::Span<const KeyView> views,
                                   std::int64_t head, bool typed) const {
    if (!typed)
        return index_.by_value.values()[static_cast<std::size_t>(head)]
            .second.size();
    std::size_t count = 0;
    for (std::int64_t r = head; r >= 0;
         r = index_.next[static_cast<std::size_t>(r)])
        count += rows_equal(views, head, views, r);
    return count;
}

dstd::Result<void> HashJoin::add_members(dstd::Span<const KeyView> views,
                                         std::int64_t head, bool typed,
                                         RowVector& out) const {
    const std::size_t before = out.size();
    constexpr std::size_t FIRST_ROWS = 64;
    // To twice its size, or to what it needs when that has no room.
    const auto grow = [&](std::size_t size) -> dstd::Result<void> {
        if (size <= out.capacity()) return {};
        const std::size_t twice =
            std::max({size, 2 * out.capacity(), FIRST_ROWS});
        memory::Reservation room;
        if (take_room(room, promise_, twice * sizeof(std::int64_t)) &&
            out.try_reserve(twice))
            return {};
        const std::size_t need = size * sizeof(std::int64_t);
        if (!take_room(room, promise_, need)) return no_room(need);
        return out.try_reserve(size);
    };
    if (!typed) {
        const auto& rows =
            index_.by_value.values()[static_cast<std::size_t>(head)].second;
        DFTRACER_UTILS_TRY_VOID(grow(before + rows.size()));
        out.resize(before + rows.size());
        std::copy(rows.begin(), rows.end(), out.data() + before);
        return {};
    }
    // A slot of the direct table has the rows of one key.
    const bool is_one_key = !index_.direct.empty();
    const auto first_match = [&](std::int64_t r) {
        while (r >= 0 && !is_one_key && !rows_equal(views, head, views, r))
            r = index_.next[static_cast<std::size_t>(r)];
        return r;
    };
    for (std::int64_t r = first_match(head); r >= 0;) {
        std::size_t size = out.size();
        if (size == out.capacity()) {
            auto grown = grow(size + 1);
            if (!grown) {
                out.resize(before);
                return grown;
            }
        }
        const std::size_t room = out.capacity();
        out.resize(room);
        std::int64_t* const rows = out.data();
        for (; r >= 0 && size < room;
             r = first_match(index_.next[static_cast<std::size_t>(r)]))
            rows[size++] = r;
        out.resize(size);
    }
    return {};
}

dstd::Result<void> HashJoin::keep_keys(const DataFrame& left,
                                       dstd::Span<const std::int64_t> key_idx,
                                       ProbePlace& at) {
    // Another chunk may have changed the index.
    if (!at.kept.keys.columns.empty()) return meet_keys(at.kept.keys.columns);
    memory::Reservation room;
    if (asks_room(promise_)) {
        std::size_t need = 0;
        for (const std::int64_t k : key_idx) {
            DFTRACER_UTILS_TRY(
                const Series c,
                try_view_rows(left.columns[static_cast<std::size_t>(k)]));
            if (!reads_flat(c)) need += spill::flat_bytes(c);
        }
        if (!take_room(room, promise_, need)) return no_room(need);
    }
    DataFrame keys;
    for (const std::int64_t k : key_idx) {
        DFTRACER_UTILS_TRY(Series key,
                           flat(left.columns[static_cast<std::size_t>(k)]));
        keys.names.push_back(left.names[static_cast<std::size_t>(k)]);
        keys.columns.push_back(std::move(key));
    }
    DFTRACER_UTILS_TRY_VOID(meet_keys(keys.columns));
    if (promise_) {
        spill::BufferExtents seen;
        for (const std::int64_t k : key_idx)
            spill::new_buffer_bytes(
                {&left.columns[static_cast<std::size_t>(k)], 1}, seen);
        at.kept.key_bytes = spill::new_buffer_bytes(keys.columns, seen);
    }
    at.kept.keys = std::move(keys);
    return dstd::Result<void>{};
}

// A 64-bit word that no cell of `c` holds, with the top bit clear.
static dstd::Result<std::uint64_t> absent_word(const Series& c) {
    const auto n = static_cast<std::size_t>(c.length());
    const auto* words = c.data<std::uint64_t>();
    DFTRACER_UTILS_TRY(auto seen, Scratch<std::uint8_t>::try_make(n + 1, 0));
    for (std::size_t i = 0; i < n; ++i)
        if (words[i] <= n) seen[words[i]] = 1;
    return static_cast<std::uint64_t>(
        std::find(seen.data(), seen.data() + seen.size(), 0) - seen.data());
}

// The cells of `c`, a column of one 64-bit integer type, as `type`, the other
// one. A cell that `type` does not hold becomes `absent`.
static dstd::Result<Series> as_other_int(const Series& c, TypeId type,
                                         std::uint64_t absent) {
    const auto* words = c.data<std::uint64_t>();
    DFTRACER_UTILS_TRY(
        Series out, try_series([&] {
            return Series{new_flat_like(*c.handle(), type,
                                        buffer_bytes(type, c.length()))};
        }));
    auto* cells =
        reinterpret_cast<std::uint64_t*>(writable(out.handle()->data));
    for (std::int64_t i = 0; i < c.length(); ++i)
        cells[i] = words[i] >> 63 != 0 ? absent : words[i];
    return out;
}

bool HashJoin::has_own_keys() const {
    return std::ranges::count(index_.forms, KeyForm::Own) ==
           std::ranges::ssize(index_.forms);
}

dstd::Result<void> HashJoin::index_as(dstd::Vector<KeyForm> forms) {
    if (index_.is_there() && (has_own_keys() || !spare_.is_there()))
        std::swap(index_, spare_);
    for (;;) {
        index_ = {};
        index_.forms = forms;
        const JoinIndex own = has_own_keys() ? own_ : JoinIndex{};
        auto built = build_index(own);
        if (built) return built;
        index_ = {};
        index_.forms.resize(forms.size());
        if (!spare_.is_there()) return built;
        if (!built.error().is(dstd::Condition::OutOfMemory)) {
            std::swap(index_, spare_);
            return built;
        }
        spare_ = {};
    }
}

namespace {

// A key with no value on one side still needs the type of the other side.
dstd::Result<Series> null_key_of(const Series& like, std::int64_t rows,
                                 const memory::Reservation* promise) {
    const DataType type = like.data_type();
    const std::size_t need =
        type.fields.empty()
            ? nulls_bytes(type, rows)
            : spill::null_rows_bytes(like, static_cast<std::size_t>(rows));
    memory::Reservation room;
    if (!take_room(room, promise, need)) return no_room(need);
    return lazy_internal::null_column_of(Field{"key", type, true}, rows, "join",
                                         "a side has only nulls");
}

}  // namespace

dstd::Result<void> HashJoin::meet_keys(dstd::Span<Series> left_keys) {
    dstd::Vector<KeyForm> forms(left_keys.size());
    for (std::size_t p = 0; p < left_keys.size(); ++p) {
        memory::Reservation room;
        Series& lc = left_keys[p];
        const Series& rc = right_key(p);
        forms[p] = form_beside(lc.data_type(), rc, how_);
        if (forms[p] != KeyForm::Own) continue;
        const auto ask = [&](std::size_t bytes) -> dstd::Result<void> {
            if (!take_room(room, promise_, bytes)) return no_room(bytes);
            return {};
        };
        const auto words = [&] {
            return static_cast<std::size_t>(lc.length()) *
                   sizeof(std::uint64_t);
        };
        if (narrow_varwidth_type(lc.type()) == TypeId::String &&
            narrow_varwidth_type(rc.type()) == TypeId::String) {
            if (!lc.is_json() || rc.is_json()) continue;
            DFTRACER_UTILS_TRY_VOID(ask(spill::flat_bytes(lc)));
            DFTRACER_UTILS_TRY(lc, to_plain_text(lc));
            continue;
        }
        // The value keys of a lookup and a nest meet two types of numbers.
        if (by_value(how_) || lc.type() == rc.type()) continue;
        // Nulls with no type of their own match no value of any type.
        if (lc.data_type().is_untyped()) {
            DFTRACER_UTILS_TRY(lc, null_key_of(rc, lc.length(), promise_));
        } else if (rc.data_type().is_untyped()) {
            DFTRACER_UTILS_TRY(
                right_.columns[static_cast<std::size_t>(
                    index_of<dstd::SharedString>(right_.names, right_on_[p]))],
                null_key_of(lc, rc.length(), promise_));
            index_ = {};
            index_.forms.resize(left_keys.size());
            spare_ = {};
            own_ = {};
        } else if (is_wide_int(lc.type()) && is_wide_int(rc.type())) {
            if (absent_.empty()) absent_.resize(left_keys.size());
            if (!absent_[p]) {
                DFTRACER_UTILS_TRY(const Series right, flat(rc));
                DFTRACER_UTILS_TRY(absent_[p], absent_word(right));
            }
            DFTRACER_UTILS_TRY_VOID(ask(words()));
            DFTRACER_UTILS_TRY(lc, as_other_int(lc, rc.type(), *absent_[p]));
        } else if (is_wide_int(lc.type()) && rc.type() == TypeId::Float64) {
            DFTRACER_UTILS_TRY_VOID(ask(words()));
            DFTRACER_UTILS_TRY(
                lc, try_series([&] { return lc.cast(TypeId::Float64); }));
        }
    }
    if (index_.is_there() && forms == index_.forms) return {};
    if (!spare_.is_there() || forms != spare_.forms)
        return index_as(std::move(forms));
    std::swap(index_, spare_);
    return {};
}

template <class Idx>
std::size_t HashJoin::joined_bytes(dstd::Span<const std::size_t> columns,
                                   dstd::Span<const Idx> idx) {
    const auto is_chunked = [&](std::size_t at) {
        return right_.columns[at].encoding() == Encoding::Chunked;
    };
    if (std::ranges::none_of(columns, is_chunked) || is_ordered(idx)) return 0;
    chunk_joins_.resize(right_.columns.size());
    std::size_t total = 0;
    for (const std::size_t at : columns) {
        if (!is_chunked(at)) continue;
        const Series& c = right_.columns[at];
        const dftu_series& h = *c.handle();
        dstd::Optional<ChunkJoin>& join = chunk_joins_[at];
        if (!join) {
            const auto all = [&](auto fits) {
                return std::ranges::all_of(h.nested, [&](const dftu_nested& n) {
                    return fits(*n.series);
                });
            };
            const auto encoded = [](Encoding e) {
                return [e](const dftu_series& n) { return n.encoding == e; };
            };
            if (h.type == TypeId::String || h.type == TypeId::Binary)
                join = all(is_plain_text) && !all(encoded(Encoding::Dictionary))
                           ? ChunkJoin{0, 0}
                           : ChunkJoin{chunk_join_bytes(c), 0};
            else if (h.type != TypeId::Bool &&
                     byte_width(h.type, h.fixed_size()) &&
                     all(encoded(Encoding::Flat)))
                // Few rows of it are looked up chunk by chunk.
                join = ChunkJoin{chunk_join_bytes(c), c.length() / 4};
            else
                join = ChunkJoin{chunk_join_bytes(c), 0};
        }
        if (static_cast<std::int64_t>(idx.size()) >= join->from_rows)
            total += join->bytes;
    }
    return total;
}

template <class Idx>
dstd::Result<std::size_t> HashJoin::fit(const DataFrame& left, ProbePlace& at,
                                        dstd::Span<const Idx> left_idx,
                                        dstd::Span<const Idx> right_idx,
                                        std::size_t limit,
                                        memory::Reservation& room) {
    const bool asks = asks_room(promise_);
    const bool sliced = left_idx.empty();
    const std::int64_t n = left.num_rows();
    const RowSpread& spread = right_spread(left.names);
    std::size_t pairs = sliced ? right_idx.size() : left_idx.size();
    SideSizer lefts;
    for (const Series& c : left.columns) lefts.add(c, sliced);
    SideSizer rights;
    for (const std::size_t c : spread.columns) rights.add(right_.columns[c]);
    // An upper bound for a row in either way to leave.
    auto left_widest = [&](const RowSizer& leaves) {
        if (!leaves.varies()) return leaves.fixed;
        if (!at.kept.widest) at.kept.widest = lefts.copied.spread(n).widest;
        return *at.kept.widest;
    };
    auto left_at = [&](std::size_t k) {
        return sliced ? at.left + static_cast<std::int64_t>(k)
                      : static_cast<std::int64_t>(left_idx[k]);
    };
    auto picked_by = [&](std::size_t k) {
        return right_idx.empty() ? right_idx : right_idx.first(k);
    };
    // Whether the first `k` pairs hold every row of a side, in order.
    auto left_leaves_whole = [&](std::size_t k) {
        return sliced ? at.left == 0 && static_cast<std::int64_t>(k) == n
                      : every_row(left_idx.first(k), n);
    };
    auto right_leaves_whole = [&](std::size_t k) {
        return every_row(picked_by(k), right_.num_rows());
    };
    for (;;) {
        const bool left_whole = left_leaves_whole(pairs);
        const bool right_whole = right_leaves_whole(pairs);
        const dstd::Span<const Idx> picked = picked_by(pairs);
        const RowSizer& l = left_whole ? lefts.shared : lefts.copied;
        const RowSizer& r = right_whole ? rights.shared : rights.copied;
        // What the first `k` pairs take besides their rows.
        const auto beside = [&](std::size_t k) -> std::size_t {
            if (!asks) return 0;
            // The mask of a filter of the left rows.
            std::size_t more =
                left_whole || sliced ? 0 : static_cast<std::size_t>(n / 8);
            if (!right_whole)
                more +=
                    joined_bytes(dstd::Span<const std::size_t>(spread.columns),
                                 picked_by(k));
            return more;
        };
        // An upper bound saves the look at each pair.
        if (!asks || promise_) {
            const std::size_t most = dstd::bits::mul_sat(
                pairs,
                left_widest(l) + (r.varies() ? spread.widest : r.at(-1)));
            if (most <= limit &&
                take_room(room, promise_, most + beside(pairs)))
                return pairs;
        }
        const Fit f = fit_pairs(l, r, left_at, picked, pairs, limit);
        const bool cut = f.pairs < pairs;
        pairs = f.pairs;
        // A cut that changes how a side leaves counts it again.
        if (cut && (left_whole != left_leaves_whole(pairs) ||
                    right_whole != right_leaves_whole(pairs)))
            continue;
        const std::size_t need = f.bytes + beside(pairs);
        if (take_room(room, promise_, need)) return pairs;
        if (pairs == 1) return dstd::Unexpected(no_room(need));
        pairs /= 2;
    }
}

dstd::Result<DataFrame> HashJoin::probe_values(
    const DataFrame& left, dstd::Span<const std::int64_t> key_idx,
    ProbePlace& at, std::uint64_t bytes,
    dstd::Span<std::uint8_t> left_matched) {
    const std::int64_t n = left.num_rows();
    const std::int64_t from = at.left;
    const bool bounded = bytes != memory::NO_SPILL_BUDGET;
    const bool is_priced = bounded && asks_room(promise_);
    // A probe with no bound asks for all of its rows at once.
    const dstd::StringView asks = bounded ? "" : "join";
    if (auto kept = keep_keys(left, key_idx, at); !kept) return kept.error();
    const dstd::Vector<Series>& left_keys = at.kept.keys.columns;
    bool typed = index_.is_typed;
    for (std::size_t p = 0; p < key_idx.size(); ++p) {
        const Series& lc = left_keys[p];
        const Series& rc = index_.keys[p];
        typed = typed &&
                narrow_varwidth_type(lc.type()) ==
                    narrow_varwidth_type(rc.type()) &&
                !is_float(lc.type()) && is_orderable_type(lc.type());
    }
    // The index comes before the rows that must fit beside it.
    if (!typed)
        if (auto built = build_value_index(); !built) return built.error();
    // The left rows [from, from + taken) leave.
    std::int64_t taken = n - from;
    memory::Reservation room;
    if (bounded)
        taken = grown_from(
            at.kept.gave,
            std::min(taken, static_cast<std::int64_t>(std::max<std::uint64_t>(
                                bytes / PAIR_BYTES, 1))));
    while (is_priced && taken > 0 &&
           !take_room(room, promise_,
                      static_cast<std::size_t>(taken) * PAIR_BYTES)) {
        if (taken == 1) return no_room(PAIR_BYTES);
        taken /= 2;
    }
    auto leave = [&](DataFrame out) {
        at.left += taken;
        if (taken > 0) at.kept.gave = taken;
        if (at.left < n)
            g_probe_pauses.fetch_add(1, std::memory_order_relaxed);
        else
            at.kept = {};
        return out;
    };
    // The key of right row `row` and its columns, for an error.
    const auto key_of = [&](std::int64_t row) -> dstd::Result<dstd::String> {
        dstd::String key;
        if (auto made = value_key(key, index_.keys, row); !made.has_value())
            return made.error();
        // The text of the key and the error copy it.
        DFTRACER_UTILS_TRY_VOID(
            dstd::detail::probe_allocation(3 * key.size(), alignof(char)));
        dstd::String on;
        dstd::fmt_append_join<", ">(on, right_on_);
        return dstd::fmt<"{} of '{}'">(duql::key_text(key), on);
    };
    // The left columns of the rows that leave.
    auto left_rows = [&]() -> dstd::Result<DataFrame> {
        if (taken < n) return try_slice({}, left, from, taken);
        DataFrame out;
        out.names = left.names;
        for (const Series& c : left.columns) out.columns.push_back(c.share());
        return out;
    };
    DataFrame some_keys;
    if (taken < n) {
        DFTRACER_UTILS_TRY(some_keys, try_slice({}, at.kept.keys, from, taken));
    }
    DFTRACER_UTILS_TRY(RowVector hs,
                       heads(taken < n ? some_keys.columns : left_keys, typed));

    if (how_ == JoinHow::Nest) {
        const std::int64_t nright = right_.num_rows();
        dstd::Vector<std::size_t> all(right_.columns.size());
        std::iota(all.begin(), all.end(), std::size_t{0});
        SideSizer lefts;
        SideSizer rights;
        if (bounded) {
            for (const Series& c : left.columns)
                lefts.add(c, left_matched.empty());
            for (const Series& c : right_.columns) rights.add(c);
        }
        const dstd::Vector<KeyView> views = key_views(index_.keys);
        IdVector offsets;
        DFTRACER_UTILS_TRY_VOID(
            offsets.try_reserve(static_cast<std::size_t>(taken) + 1));
        offsets.push_back(0);
        RowVector rows;
        // The left rows with a list, when not all have one.
        RowVector kept;
        if (!left_matched.empty())
            DFTRACER_UTILS_TRY_VOID(
                kept.try_reserve(static_cast<std::size_t>(taken)));
        // The lists are there now, and the one of the right rows asks as it
        // grows.
        room.release();
        // The rows that leave, as far as they fit.
        struct Fitted {
            std::int64_t left = 0;
            std::size_t right = 0;
            std::size_t bytes = 0;
        } fitted;
        std::size_t left_bytes = 0;
        std::size_t right_bytes = 0;
        dstd::Optional<std::size_t> right_shared;
        // Whether `rows` may still become every right row in order, which is
        // shared and not copied.
        bool in_order = true;
        const std::size_t most_items = most_list_items();
        for (std::int64_t i = 0; i < taken; ++i) {
            const std::int64_t h = hs[static_cast<std::size_t>(i)];
            if (!left_matched.empty() && h < 0) {
                if (fitted.left == i) fitted.left = i + 1;
                continue;
            }
            const std::size_t before = rows.size();
            if (h >= 0) {
                // No list is longer than the right side.
                const bool can_pass =
                    before + static_cast<std::size_t>(nright) > most_items;
                const std::size_t more =
                    can_pass ? member_count(views, h, typed) : 0;
                if (before + more > most_items) {
                    if (fitted.left > 0) break;
                    DFTRACER_UTILS_TRY(
                        const dstd::String key,
                        key_of(typed
                                   ? h
                                   : index_.by_value
                                         .values()[static_cast<std::size_t>(h)]
                                         .second.front()));
                    return invalid_argument<
                        "join: nest key {} has {} right rows, and one list "
                        "column holds {}">(key, more, most_items);
                }
                if (auto added = add_members(views, h, typed, rows); !added) {
                    if (bounded && fitted.left > 0) break;
                    return added.error();
                }
            }
            offsets.push_back(static_cast<std::int32_t>(rows.size()));
            if (!left_matched.empty()) kept.push_back(from + i);
            if (!bounded) {
                fitted = {i + 1, rows.size(), 0};
                continue;
            }
            right_bytes += rights.copied.sum(
                dstd::Span<const std::int64_t>(rows).subspan(before));
            for (std::size_t k = before; in_order && k < rows.size(); ++k)
                in_order = rows[k] == static_cast<std::int64_t>(k);
            left_bytes += lefts.copied.at(from + i);
            const bool left_whole =
                from == 0 && static_cast<std::int64_t>(offsets.size()) > n;
            const bool right_whole =
                in_order && static_cast<std::int64_t>(rows.size()) == nright;
            if (right_whole && !right_shared)
                right_shared = rights.shared.spread(nright).total;
            const std::size_t need =
                (left_whole ? lefts.shared.spread(n).total : left_bytes) +
                (right_whole ? *right_shared : right_bytes);
            // One list is one cell, so the first one always leaves whole.
            if (need <= bytes || offsets.size() == 2)
                fitted = {i + 1, rows.size(), need};
            else if ((!in_order && right_bytes > bytes) ||
                     rows.size() * sizeof(std::int64_t) > bytes)
                break;
        }
        taken = fitted.left;
        rows.resize(fitted.right);
        while (!kept.empty() && kept[kept.size() - 1] >= from + taken)
            kept.resize(kept.size() - 1);
        offsets.resize((left_matched.empty() ? static_cast<std::size_t>(taken)
                                             : kept.size()) +
                       1);
        if (is_priced) {
            const dstd::Span<const std::int64_t> listed(rows);
            std::size_t need = fitted.bytes;
            if (!every_row(listed, nright))
                need +=
                    joined_bytes(dstd::Span<const std::size_t>(all), listed);
            // Fewer rows when they have no room, down to one.
            if (!take_room(room, promise_, need)) {
                if (taken <= 1) return no_room(need);
                return probe_values(left, key_idx, at,
                                    std::min<std::uint64_t>(bytes, need) / 2,
                                    left_matched);
            }
        }
        DataFrame out;
        if (!left_matched.empty()) {
            out.names = left.names;
            DFTRACER_UTILS_TRY(
                out.columns,
                named(asks,
                      try_take_all(left.columns, kept.data(),
                                   static_cast<std::int64_t>(kept.size()))));
            for (const std::int64_t i : kept)
                left_matched[static_cast<std::size_t>(i)] = 1;
        } else {
            DFTRACER_UTILS_TRY(out, left_rows());
        }
        DFTRACER_UTILS_TRY(
            dstd::Vector<Series> parts,
            named(asks, try_take_all(right_.columns, rows.data(),
                                     static_cast<std::int64_t>(rows.size()))));
        // A view keeps, and counts, the text of all right rows.
        for (Series& part : parts) {
            if (!bounded || part.encoding() != Encoding::View) continue;
            DFTRACER_UTILS_TRY(part,
                               named(asks, try_materialize(*part.handle())));
        }
        out.names.push_back(dstd::SharedString{suffix_});
        DFTRACER_UTILS_TRY(
            BufferView ends,
            try_copy_buffer(offsets.data(),
                            offsets.size() * sizeof(std::int32_t)));
        out.columns.push_back(list_over(
            std::move(ends),
            Series::structs(dstd::to_strings(right_.names), std::move(parts)),
            static_cast<std::int64_t>(offsets.size()) - 1));
        return leave(std::move(out));
    }
    if (bounded && taken > 0) {
        auto fitted = fit(left, at, dstd::Span<const std::int64_t>{},
                          dstd::Span<const std::int64_t>(hs), bytes, room);
        if (!fitted) return fitted.error();
        taken = static_cast<std::int64_t>(*fitted);
        hs.resize(*fitted);
    }
    DFTRACER_UTILS_TRY(DataFrame out, left_rows());

    const RowVector& conflicts = typed || index_.value_conflicts.empty()
                                     ? index_.conflicts
                                     : index_.value_conflicts;
    for (std::int64_t i = 0; i < taken; ++i) {
        const std::int64_t h = hs[static_cast<std::size_t>(i)];
        if (h < 0 || conflicts[static_cast<std::size_t>(h)] < 0) continue;
        DFTRACER_UTILS_TRY(const dstd::String key, key_of(h));
        return invalid_argument<
            "join: lookup key {} has right rows with different values of "
            "'{}'">(key, right_.names[static_cast<std::size_t>(
                             conflicts[static_cast<std::size_t>(h)])]);
    }
    const JoinRightLayout layout =
        right_layout<dstd::SharedString, dstd::SharedString>(
            left.names, right_.names, left_on_, right_on_, how_, suffix_);
    for (std::size_t k = 0; k < layout.keep.size(); ++k) {
        DFTRACER_UTILS_TRY(
            Series values,
            named(asks,
                  try_take(*right_.columns[layout.keep[k]].handle(), hs)));
        const std::int64_t fill = layout.fills[k];
        if (fill < 0) {
            out.names.push_back(layout.names[k]);
            out.columns.push_back(std::move(values));
            continue;
        }
        if (out.columns[static_cast<std::size_t>(fill)].null_count() != taken)
            return invalid_argument<
                "join: lookup fills '{}', which some left rows already hold">(
                layout.names[k]);
        out.columns[static_cast<std::size_t>(fill)] = std::move(values);
    }
    return leave(std::move(out));
}

dstd::Result<DataFrame> HashJoin::flush(
    dstd::Span<const dstd::String> left_names,
    dstd::Span<const Series> left_templates) {
    dstd::Vector<dstd::SharedString> shared;
    shared.reserve(left_names.size());
    for (const dstd::String& n : left_names)
        shared.emplace_back(dstd::StringView{n});
    return flush(shared, left_templates);
}

dstd::Result<DataFrame> HashJoin::flush(
    dstd::Span<const dstd::SharedString> left_names,
    dstd::Span<const Series> left_templates) {
    FlushPlace at;
    return flush_some(left_names, left_templates, at, memory::NO_SPILL_BUDGET);
}

dstd::Result<DataFrame> HashJoin::flush_some(
    dstd::Span<const dstd::SharedString> left_names,
    dstd::Span<const Series> left_templates, FlushPlace& at,
    std::uint64_t bytes) {
    if (failed_) return *failed_;
    return named("join", flush_rows(left_names, left_templates, at, bytes));
}

dstd::Result<DataFrame> HashJoin::flush_rows(
    dstd::Span<const dstd::SharedString> left_names,
    dstd::Span<const Series> left_templates, FlushPlace& at,
    std::uint64_t bytes) {
    DataFrame out;
    if (!keeps_unmatched_right(how_)) return out;
    if (left_templates.size() != left_names.size())
        dstd::fatal("join: left templates do not match the left column count");
    const bool bounded = bytes != memory::NO_SPILL_BUDGET;
    const auto n = static_cast<std::int64_t>(right_matched_.size());
    const auto is_unmatched = [&](std::int64_t r) {
        return !right_matched_[static_cast<std::size_t>(r)].load(
            std::memory_order_relaxed);
    };
    std::int64_t from = at.right;
    while (from < n && !is_unmatched(from)) ++from;
    if (from >= n) {
        at.right = n;
        return out;
    }
    const JoinRightLayout layout =
        right_layout<dstd::SharedString, dstd::SharedString>(
            left_names, right_.names, left_on_, right_on_, how_, suffix_);
    std::int64_t most = n - from;
    memory::Reservation room;
    // Only the keys in their own types are read from here on.
    if (!has_own_keys()) std::swap(index_, spare_);
    spare_ = {};
    index_.forms.resize(right_on_.size());
    for (std::size_t li = 0; li < left_names.size(); ++li) {
        if (shared_key_of(left_names, li) < 0) continue;
        DFTRACER_UTILS_TRY_VOID(make_keys(0, room));
        break;
    }
    SideSizer rights;
    RowVector right_idx;
    if (bounded) {
        RowSizer nulled;
        for (std::size_t li = 0; li < left_names.size(); ++li) {
            const std::int64_t p = shared_key_of(left_names, li);
            if (p >= 0)
                rights.add(index_.keys[static_cast<std::size_t>(p)]);
            else
                nulled.add(left_templates[li]);
        }
        for (const std::size_t c : layout.keep) rights.add(right_.columns[c]);
        // Each row is in the list of null rows too.
        const std::size_t each = nulled.at(-1) + sizeof(std::int64_t);
        rights.copied.fixed += each;
        rights.shared.fixed += each;
        most = std::min(
            most, grown_from(at.gave,
                             static_cast<std::int64_t>(std::max<std::uint64_t>(
                                 bytes / rights.copied.fixed, 1))));
        while (
            !take_room(room, promise_,
                       static_cast<std::size_t>(most) * sizeof(std::int64_t))) {
            if (most == 1) return no_room(sizeof(std::int64_t));
            most /= 2;
        }
        DFTRACER_UTILS_TRY_VOID(
            right_idx.try_reserve(static_cast<std::size_t>(most)));
    }
    TaskRefusals refused;
    for (std::int64_t r = from;
         r < n && static_cast<std::int64_t>(right_idx.size()) < most; ++r)
        if (is_unmatched(r) && !refused.push(right_idx, r)) break;
    DFTRACER_UTILS_TRY_VOID(refused.result());
    while (bounded) {
        const Fit f = fit_pairs(
            RowSizer{}, rights.copied, [](std::size_t) { return -1; },
            dstd::Span<const std::int64_t>(right_idx), right_idx.size(), bytes);
        right_idx.resize(f.pairs);
        // All right rows at once are shared, not copied.
        const std::size_t need = static_cast<std::int64_t>(f.pairs) == n
                                     ? rights.shared.spread(n).total
                                     : f.bytes;
        if (take_room(room, promise_, need)) break;
        if (f.pairs == 1) return no_room(need);
        right_idx.resize(f.pairs / 2);
    }
    RowVector nulls;
    DFTRACER_UTILS_TRY_VOID(nulls.try_assign(right_idx.size(), -1));

    out.names.assign(left_names.begin(), left_names.end());
    for (std::size_t li = 0; li < left_names.size(); ++li) {
        const std::int64_t p = shared_key_of(left_names, li);
        const bool is_shared = p >= 0;
        const Series& from_column =
            is_shared ? index_.keys[static_cast<std::size_t>(p)]
                      : left_templates[li];
        DFTRACER_UTILS_TRY(Series rows,
                           try_take(*from_column.handle(),
                                    dstd::Span<const std::int64_t>(
                                        is_shared ? right_idx : nulls)));
        out.columns.push_back(std::move(rows));
    }
    for (std::size_t i = 0; i < layout.keep.size(); ++i) {
        DFTRACER_UTILS_TRY(Series rows,
                           try_take(*right_.columns[layout.keep[i]].handle(),
                                    dstd::Span<const std::int64_t>(right_idx)));
        out.names.push_back(layout.names[i]);
        out.columns.push_back(std::move(rows));
    }
    at.right = right_idx[right_idx.size() - 1] + 1;
    at.gave = static_cast<std::int64_t>(right_idx.size());
    return out;
}

namespace {

// A join of two tables in memory. What the spans and the text are of must
// outlive it.
struct EagerJoin {
    const DataFrame& left;
    const DataFrame& right;
    dstd::Span<const dstd::String> left_on;
    dstd::Span<const dstd::String> right_on;
    JoinHow how;
    dstd::StringView suffix;
    bool nulls_equal;
    dstd::Vector<Field> left_fields{};
    dstd::Vector<Field> out_fields{};

    /// Finds each error that the rows do not decide.
    dstd::Result<void> prepare();
    /// The rows. `work` holds nothing yet.
    dstd::Result<DataFrame> run(exec::EagerWork& work) const;

   private:
    // What the probe makes of the left keys.
    std::size_t left_key_bytes() const;
};

dstd::Result<void> EagerJoin::prepare() {
    DFTRACER_UTILS_TRY_VOID(
        HashJoin::check(right, left_on, right_on, how, suffix, nulls_equal));
    // A cross join has no keys, whatever the caller names.
    if (how == JoinHow::Cross) left_on = right_on = {};
    left_fields = fields_of(left);
    DFTRACER_UTILS_TRY(out_fields,
                       join_out_fields(left_fields, fields_of(right), left_on,
                                       right_on, how, suffix));
    return {};
}

std::size_t EagerJoin::left_key_bytes() const {
    std::size_t bytes = 0;
    for (std::size_t k = 0; k < left_on.size(); ++k) {
        const std::int64_t l = left.column_index(left_on[k]);
        if (l < 0) continue;
        const Series& key = left.columns[static_cast<std::size_t>(l)];
        const Series other = right.column(right_on[k]);
        const std::size_t flat_bytes = spill::flat_bytes(key);
        if (!reads_flat(key)) bytes = add_sat(bytes, flat_bytes);
        // In the type of the right key it is made once more.
        if (key.data_type() != other.data_type())
            bytes = add_sat(bytes, flat_bytes);
    }
    return bytes;
}

dstd::Result<DataFrame> EagerJoin::run(exec::EagerWork& work) const {
    JoinBuildPrice price(left_fields, left_on, right_on, how, nulls_equal);
    price.add(right);
    const std::uint64_t kept = add_sat(price.kept_bytes(), left_key_bytes());
    DFTRACER_UTILS_TRY_VOID(work.take(kept, "index the right rows"));
    DFTRACER_UTILS_TRY(
        auto hj,
        HashJoin::make(
            right.share(),
            dstd::Vector<dstd::String>(left_on.begin(), left_on.end()),
            dstd::Vector<dstd::String>(right_on.begin(), right_on.end()), how,
            dstd::String(suffix), nulls_equal, price.index(), work.promise()));
    work.hold(kept);
    work.expect(hj.most_bytes(left));
    hj.count_against(work.promise());
    // The lists of a nest stay in memory in any case, so they leave whole.
    const bool is_cut = how != JoinHow::Nest && work.is_counted() &&
                        work.left() != memory::NO_SPILL_BUDGET;
    const std::uint64_t piece =
        is_cut ? work.piece_bytes() : memory::NO_SPILL_BUDGET;
    exec::PartHolder parts(is_cut ? dstd::bits::sub_sat(work.left(), piece)
                                  : memory::NO_SPILL_BUDGET);
    std::uint64_t share = piece;
    const auto take_piece = [&]() -> dstd::Result<void> {
        if (!is_cut) return {};
        work.hold(kept + parts.held_bytes());
        DFTRACER_UTILS_TRY(
            share,
            work.take(std::min<std::uint64_t>(
                          lazy_internal::least_output_piece(piece), piece),
                      piece, "make its rows"));
        return {};
    };
    // The first piece has the types of a result with no row.
    dstd::Optional<DataFrame> no_rows;
    ProbePlace at;
    do {
        const bool is_first = at.left == 0 && at.right < 0;
        DFTRACER_UTILS_TRY_VOID(take_piece());
        DFTRACER_UTILS_TRY(DataFrame rows, hj.probe_some(left, at, share));
        if (rows.num_rows() == 0) {
            if (is_first) no_rows = std::move(rows);
            continue;
        }
        no_rows.reset();
        DFTRACER_UTILS_TRY_VOID(parts.add(std::move(rows), "join"));
    } while (at.left < left.num_rows());
    FlushPlace rest_at;
    while (keeps_unmatched_right(how)) {
        DFTRACER_UTILS_TRY_VOID(take_piece());
        DFTRACER_UTILS_TRY(
            DataFrame rows,
            hj.flush_some(left.names, left.columns, rest_at, share));
        if (rows.num_rows() == 0) break;
        DFTRACER_UTILS_TRY_VOID(match_offsets(rows, out_fields));
        no_rows.reset();
        DFTRACER_UTILS_TRY_VOID(parts.add(std::move(rows), "join"));
    }
    if (no_rows)
        DFTRACER_UTILS_TRY_VOID(parts.add(std::move(*no_rows), "join"));
    // The hash table goes before the pieces are joined.
    {
        const HashJoin done = std::move(hj);
        at = {};
    }
    work.hold(0);
    // A nest gives more than one piece when its lists do not fit one column.
    DFTRACER_UTILS_TRY(DataFrame out,
                       how == JoinHow::Nest
                           ? named("join", exec::join_parts_now(parts.take()))
                           : work.join(std::move(parts)));
    // The concat joins text as views of the narrow type.
    DFTRACER_UTILS_TRY_VOID(match_offsets(out, out_fields));
    return out;
}

dstd::Result<DataFrame> join_raw(const DataFrame& left, const DataFrame& right,
                                 dstd::Span<const dstd::String> left_on,
                                 dstd::Span<const dstd::String> right_on,
                                 JoinHow how, dstd::StringView suffix,
                                 bool nulls_equal) {
    DFTRACER_UTILS_TRY(const std::uint64_t budget,
                       lazy_internal::eager_budget(0));
    EagerJoin join{left, right, left_on, right_on, how, suffix, nulls_equal};
    DFTRACER_UTILS_TRY_VOID(join.prepare());
    DFTRACER_UTILS_TRY(
        DataFrame out,
        exec::run_eager(
            "join", left, right, budget,
            [&](exec::EagerWork& work) { return join.run(work); },
            [&](const LazyFrame& l, LazyFrame r) {
                return l.join(
                    std::move(r),
                    dstd::Vector<dstd::String>(left_on.begin(), left_on.end()),
                    dstd::Vector<dstd::String>(right_on.begin(),
                                               right_on.end()),
                    how, dstd::String(suffix), nulls_equal);
            }));
    DFTRACER_UTILS_TRY_VOID(match_offsets(out, join.out_fields));
    return out;
}

DataFrame prefix_metrics(const DataFrame& b, std::size_t n_key,
                         dstd::StringView prefix) {
    DataFrame out;
    out.names.reserve(b.names.size());
    out.columns.reserve(b.columns.size());
    for (std::size_t i = 0; i < b.names.size(); ++i) {
        out.names.push_back(i < n_key
                                ? b.names[i]
                                : dstd::SharedString{dstd::fmt<"{}{}">(
                                      prefix, dstd::StringView{b.names[i]})});
        out.columns.push_back(b.columns[i].share());
    }
    return out;
}

// The rows of `outer` by its first `nk` columns, with the columns that compare
// the metrics of `base`.
dstd::Result<DataFrame> compare_sorted(const DataFrame& base, std::size_t nk,
                                       DataFrame outer, exec::EagerWork& work) {
    dstd::Vector<const Series*> by;
    for (std::size_t i = 0; i < nk; ++i)
        by.push_back(&outer.columns[static_cast<std::size_t>(
            outer.column_index(base.names[i]))]);
    DFTRACER_UTILS_TRY_VOID(
        work.take(sort_peak_bytes(outer, nk), "sort its rows"));
    DFTRACER_UTILS_TRY(DataFrame joined,
                       sort_in_memory(outer, std::move(by), {}, {}));
    outer = {};
    work.hold(spill::columns_bytes(joined.columns));
    const auto put = [&joined](dstd::StringView prefix, dstd::StringView metric,
                               const Series& col) {
        const dstd::String name = dstd::fmt<"{}{}">(prefix, metric);
        const std::int64_t at = joined.column_index(name);
        if (at >= 0) {
            joined.columns[static_cast<std::size_t>(at)] = col.share();
            return;
        }
        joined.names.emplace_back(name);
        joined.columns.push_back(col.share());
    };

    // A column of numbers and its validity.
    const std::uint64_t column_bytes = mul_sat<std::uint64_t>(
        static_cast<std::uint64_t>(joined.num_rows()), sizeof(double) + 1);
    for (std::size_t i = nk; i < base.names.size(); ++i) {
        const dstd::StringView m{base.names[i]};
        if (joined.column_index(dstd::fmt<"r_{}">(m)) < 0) continue;
        DFTRACER_UTILS_TRY(
            const Series l,
            try_materialize(*joined.column(dstd::fmt<"l_{}">(m)).handle()));
        DFTRACER_UTILS_TRY(
            const Series r,
            try_materialize(*joined.column(dstd::fmt<"r_{}">(m)).handle()));
        if (!is_numeric_dispatchable(l.type()) ||
            !is_numeric_dispatchable(r.type()))
            continue;
        // `delta` to `pct` are there at once, and two of them stay.
        DFTRACER_UTILS_TRY_VOID(
            work.take(5 * column_bytes, "compare its metrics"));
        DFTRACER_UTILS_TRY(const Series delta,
                           try_series([&] { return r.sub(l); }));
        const auto as_reals = [](const Series& v) {
            return try_series([&] { return v.cast(TypeId::Float64); });
        };
        DFTRACER_UTILS_TRY(const Series change, as_reals(delta));
        DFTRACER_UTILS_TRY(const Series before, as_reals(l));
        DFTRACER_UTILS_TRY(const Series ratio,
                           try_series([&] { return change.div(before); }));
        DFTRACER_UTILS_TRY(const Series pct,
                           try_series([&] { return ratio * 100.0; }));
        put("delta_", m, delta);
        put("pct_", m, pct);
        work.hold(work.data() + 2 * column_bytes);
    }
    return joined;
}

dstd::Result<DataFrame> compare_agg_raw(const DataFrame& base,
                                        const DataFrame& variant,
                                        std::int64_t n_key,
                                        std::uint64_t most) {
    DFTRACER_UTILS_TRY(const std::uint64_t budget,
                       lazy_internal::eager_budget(most));
    if (n_key < 1) return invalid_argument<"compare_agg: n_key < 1">();
    const auto nk = static_cast<std::size_t>(n_key);
    if (nk > base.names.size() || nk > variant.names.size())
        return invalid_argument<
            "compare_agg: n_key exceeds a frame's column count">();
    dstd::Vector<dstd::String> keys;
    for (std::size_t i = 0; i < nk; ++i) {
        if (base.names[i] != variant.names[i])
            return invalid_argument<
                "compare_agg: key column {} is '{}' vs '{}'">(
                i, dstd::StringView{base.names[i]},
                dstd::StringView{variant.names[i]});
        keys.emplace_back(base.names[i].view());
    }
    const DataFrame left = prefix_metrics(base, nk, "l_");
    const DataFrame right = prefix_metrics(variant, nk, "r_");
    EagerJoin join{left, right, keys, keys, JoinHow::Outer, "_right", false};
    DFTRACER_UTILS_TRY_VOID(join.prepare());
    return exec::run_eager(
        "compare_agg", left, right, budget,
        [&](exec::EagerWork& work) -> dstd::Result<DataFrame> {
            DFTRACER_UTILS_TRY(DataFrame outer, join.run(work));
            return compare_sorted(base, nk, std::move(outer), work);
        },
        [&](const LazyFrame& l, LazyFrame r) {
            const auto fields = fields_of(base);
            return lazy_internal::compose_compared(
                l, std::move(r), dstd::Span<const Field>(fields).subspan(nk),
                keys);
        });
}

}  // namespace

dstd::Result<DataFrame> join(const DataFrame& left, const DataFrame& right,
                             dstd::Span<const dstd::String> left_on,
                             dstd::Span<const dstd::String> right_on,
                             JoinHow how, dstd::StringView suffix,
                             bool nulls_equal) {
    if (!index_join_keeps(left.index_names(), right.index_names(), left_on,
                          right_on) &&
        (left.row_index || right.row_index)) {
        // The index is dropped, so its columns go with it.
        const DataFrame bare_left = without_index_columns(left, left_on);
        const DataFrame bare_right = without_index_columns(right, right_on);
        return join_raw(bare_left, bare_right, left_on, right_on, how, suffix,
                        nulls_equal);
    }
    dstd::Result<DataFrame> out =
        join_raw(left, right, left_on, right_on, how, suffix, nulls_equal);
    if (out) index_joined<"join">(left, right, left_on, right_on, *out);
    return out;
}

dstd::Result<DataFrame> compare_agg(const DataFrame& base,
                                    const DataFrame& variant,
                                    std::int64_t n_key, std::uint64_t budget) {
    dstd::Result<DataFrame> out = named(
        "compare_agg",
        compare_agg_raw(without_hidden_index_columns(base),
                        without_hidden_index_columns(variant), n_key, budget));
    if (out) index_drop<"compare_agg">(*out);
    return out;
}
}  // namespace dftracer::utils::dataframe
