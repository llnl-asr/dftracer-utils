// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/value_key.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/hash/partition.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/heap_page.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

std::int64_t agg_group_count(const AggState& st) { return st.ngroups(); }

dstd::Result<void> agg_patch_wide(
    AggState& into, const AggState& low, const AggState& high,
    dstd::Span<const std::int32_t> columns,
    dstd::Span<const dstd::StringView> dyn_names) {
    DFTRACER_UTILS_TRY_VOID(agg_check(into));
    DFTRACER_UTILS_TRY_VOID(agg_check(low));
    DFTRACER_UTILS_TRY_VOID(agg_check(high));
    if (!into.inited || !low.inited || !high.inited) return {};
    DFTRACER_UTILS_TRY_VOID(into.settle_light());
    const bool dyn =
        into.has_dyn && low.has_dyn && high.has_dyn && !dyn_names.empty();
    if (dyn) DFTRACER_UTILS_TRY_VOID(into.dyn_settle());
    // The ids, in `low`, of the names whose input the parts replaced.
    dstd::Vector<std::uint8_t> patched;
    if (dyn) {
        patched.assign(low.dyn_names.size(), 0);
        for (const dstd::StringView name : dyn_names) {
            const std::uint32_t id = low.dyn_id_of(name);
            if (id != AggState::NO_DYN_ID)
                patched[static_cast<std::size_t>(id)] = 1;
        }
    }
    // Each patched field: its index in `into` and the one in the parts.
    dstd::Vector<dstd::Pair<std::size_t, std::size_t>> fields;
    for (std::size_t f = 0; f < low.nf; ++f) {
        const std::int32_t column = low.field_vc[f];
        const auto at =
            std::find(into.field_vc.begin(), into.field_vc.end(), column);
        if (at != into.field_vc.end() &&
            std::find(columns.begin(), columns.end(), column) != columns.end())
            fields.push_back(
                {static_cast<std::size_t>(at - into.field_vc.begin()), f});
    }
    dstd::Vector<DynCell> held;
    for (std::int64_t j = 0; j < low.ngroups(); ++j) {
        const std::int64_t g = into.find_group_of_other(low, j);
        const std::int64_t h = high.find_group_of_other(low, j);
        if (g < 0 || h < 0) continue;
        for (const auto& [at, f] : fields) {
            FieldStat& cell =
                into.fstats[static_cast<std::size_t>(g) * into.nf + at];
            if (cell.n == 0 || cell.domain != FieldStatDomain::F64) continue;
            cell.sum =
                low.field_stat(static_cast<std::size_t>(j) * low.nf + f).sum;
            cell.set_hi(
                high.field_stat(static_cast<std::size_t>(h) * high.nf + f).sum);
        }
        if (!dyn) continue;
        held.clear();
        high.dyn_each_cell(h, [&](std::uint32_t id, const FieldStat& f) {
            held.push_back(DynCell{f, id});
        });
        dstd::Vector<DynCell>& mine = into.dyn_fs[static_cast<std::size_t>(g)];
        low.dyn_each_cell(j, [&](std::uint32_t id, const FieldStat& lf) {
            if (patched[static_cast<std::size_t>(id)] == 0 || lf.n == 0 ||
                lf.domain != FieldStatDomain::F64)
                return;
            const dstd::StringView name = low.dyn_name(id);
            const std::uint32_t mine_id = into.dyn_id_of(name);
            const std::uint32_t high_id = high.dyn_id_of(name);
            if (mine_id == AggState::NO_DYN_ID ||
                high_id == AggState::NO_DYN_ID)
                return;
            const auto at = std::lower_bound(mine.begin(), mine.end(), mine_id,
                                             dyn_cell_before<DynCell>);
            const DynCell* top = dyn_slot_find(
                dstd::Span<const DynCell>(held.data(), held.size()), high_id);
            if (at == mine.end() || at->id != mine_id || top == nullptr ||
                at->stat.n == 0 || at->stat.domain != FieldStatDomain::F64)
                return;
            at->stat.sum = lf.sum;
            at->stat.set_hi(top->stat.sum);
        });
    }
    return {};
}

double agg_overlap(const AggState& into, const AggState& other) {
    constexpr std::int64_t SAMPLE = 256;
    const std::int64_t groups = other.ngroups();
    if (!into.inited || !other.inited || groups == 0 || into.ngroups() == 0)
        return 0.0;
    if (into.nkeys == 0 || other.nkeys != into.nkeys) return 1.0;
    // A key held as text in one state only has no cells to compare.
    if (into.key_is_bytes != other.key_is_bytes) return 0.0;
    const std::int64_t step = std::max<std::int64_t>(1, groups / SAMPLE);
    std::int64_t seen = 0, held = 0;
    for (std::int64_t j = 0; j < groups; j += step, ++seen)
        if (into.find_group_of_other(other, j) >= 0) ++held;
    return static_cast<double>(held) / static_cast<double>(seen);
}

const dstd::Vector<AggSpec>& agg_specs(const AggState& st) { return st.specs; }

dstd::Vector<dstd::String> agg_group_key(const AggState& st, std::int64_t g) {
    dstd::Vector<dstd::String> out;
    out.reserve(st.nkeys);
    for (std::size_t k = 0; k < st.nkeys; ++k) {
        if (st.nkey_cols[k][static_cast<std::size_t>(g)]) {
            out.emplace_back();
            continue;
        }
        if (st.key_is_bytes[k]) {
            out.push_back(st.skey_cols[k][static_cast<std::size_t>(g)]);
            continue;
        }
        const std::int64_t bits = st.ikey_cols[k][static_cast<std::size_t>(g)];
        const FieldStatDomain kd =
            k < st.key_domain.size() ? st.key_domain[k] : FieldStatDomain::I64;
        if (kd == FieldStatDomain::U64)
            out.push_back(dstd::to_string(std::bit_cast<std::uint64_t>(bits)));
        else if (kd == FieldStatDomain::F64)
            out.push_back(dftracer::utils::dstd::double_text(
                std::bit_cast<double>(bits)));
        else
            out.push_back(dstd::to_string(bits));
    }
    return out;
}

// A string up to this long lives inside the std::string object.
static const std::size_t SSO_CAPACITY = dstd::String().capacity();

namespace {

// The bookkeeping a tree map node holds beside its value.
constexpr std::size_t MAP_NODE_BYTES = 4 * sizeof(void*);
// The bytes a bucket of a hash table takes.
constexpr std::size_t BUCKET_BYTES = 8;
static_assert(sizeof(AggState::StringSet::bucket_type) == BUCKET_BYTES &&
              sizeof(AggState::OccDeltas::bucket_type) == BUCKET_BYTES);

template <class... V>
std::size_t cap_bytes(const V&... v) {
    return ((v.capacity() * sizeof(typename V::value_type)) + ...);
}

// Heap bytes of a string with this capacity, 0 while it fits in place.
std::size_t heap_bytes(std::size_t capacity) {
    return capacity > SSO_CAPACITY ? capacity + 1 : 0;
}

template <class Text>
std::size_t text_bytes(const Text& v) {
    return heap_bytes(v.capacity());
}

std::size_t list_bytes(const ListItems& items) {
    std::size_t total = cap_bytes(items);
    for (const auto& [by, repr] : items) total += text_bytes(repr);
    return total;
}

// A hash table is an array of buckets and one of values, both with room.
template <class Table>
std::size_t table_bytes(const Table& table) {
    return table.bucket_count() * BUCKET_BYTES + cap_bytes(table.values());
}

std::size_t set_bytes(const AggState::StringSet& set) {
    std::size_t total = table_bytes(set);
    for (const dstd::String& v : set) total += text_bytes(v);
    return total;
}

// Three buckets for each item of a table, which has 2.5 at most, and the four
// that the smallest one has.
constexpr std::size_t ITEM_BUCKET_BYTES = 3 * BUCKET_BYTES;
constexpr std::size_t LEAST_TABLE_BYTES = 4 * BUCKET_BYTES;

// What copies of the items of a growing `Cell` take.
template <class Cell>
struct ItemBytes {
    using Item = typename Cell::value_type;
    static constexpr bool IS_TABLE =
        requires(const Cell& cell) { cell.bucket_count(); };
    static constexpr std::size_t CONTAINER = IS_TABLE ? LEAST_TABLE_BYTES : 0;
    static constexpr std::size_t EACH =
        sizeof(Item) + (IS_TABLE ? ITEM_BUCKET_BYTES : 0);
    static constexpr bool HAS_TEXT =
        std::is_same_v<Item, dstd::String> || std::is_same_v<Item, ListItem>;

    // What `item` holds outside its place.
    static std::size_t text(const Item& item) {
        if constexpr (std::is_same_v<Item, ListItem>)
            return text_bytes(item.second);
        else
            return text_bytes(item);
    }
};

std::size_t kmv_bytes(const KmvMap& map) {
    std::size_t total = 0;
    for (const auto& [h, v] : map)
        total += MAP_NODE_BYTES + sizeof(KmvMap::value_type) + text_bytes(v);
    return total;
}

std::size_t counter_bytes(const SpaceSavingMap& map) {
    std::size_t total = 0;
    for (const auto& [v, c] : map)
        total +=
            MAP_NODE_BYTES + sizeof(SpaceSavingMap::value_type) + text_bytes(v);
    return total;
}

std::size_t bin_bytes(const DDSketch& sketch) {
    return sketch.memory_usage() - sizeof(sketch);
}

std::size_t dyn_light_bytes(const DynLightCells& cells) {
    return cap_bytes(cells.words, cells.carry);
}

template <class Cells>
std::size_t dyn_sketch_bytes(const Cells& cells) {
    std::size_t total = cap_bytes(cells);
    for (const DynSketchCell& c : cells) total += bin_bytes(c.sketch);
    return total;
}

// Calls `each(cells, stride, bytes)` for each array of `st` whose cells hold
// memory of their own, but not for exact quantiles, UDAF states and the text of
// keys. A group has `stride` cells and `bytes(cell)` is what one holds. The
// array of an aggregate that the specs do not have is empty.
template <class Each>
void each_kept(const AggState& st, Each&& each) {
    each(st.fl_first_s, st.nf, text_bytes<dstd::String>);
    each(st.fl_last_s, st.nf, text_bytes<dstd::String>);
    each(st.arg_repr, st.n_arg_repr, text_bytes<dstd::String>);
    each(st.sketches, st.n_sketch, bin_bytes);
    each(st.msk, st.n_msk, bin_bytes);
    each(st.kmv, st.n_kmv, kmv_bytes);
    each(st.lst, st.n_lst, list_bytes);
    each(st.ss_counters, st.n_ss, counter_bytes);
    each(st.sets, st.n_set, set_bytes);
    each(st.occ_deltas, st.n_occ, table_bytes<AggState::OccDeltas>);
    each(st.dyn_fs, 1, cap_bytes<dstd::Vector<DynCell>>);
    each(st.dyn_light, 1, dyn_light_bytes);
    each(st.dyn_sketch, 1, dyn_sketch_bytes<dstd::Vector<DynSketchCell>>);
}

// The same with the text of the keys.
template <class Each>
void each_inner(const AggState& st, Each&& each) {
    for (std::size_t k = 0; k < st.nkeys; ++k)
        if (st.key_is_bytes[k])
            each(st.skey_cols[k], 1, text_bytes<dstd::String>);
    each_kept(st, each);
}

// Calls `each` for each array of `st` with cells for each group. The arrays of
// an aggregate that the specs do not have are empty.
template <class Each>
void each_cells(const AggState& st, Each&& each) {
    const auto all = [&](const auto&... arrays) { (each(arrays), ...); };
    for (std::size_t k = 0; k < st.nkeys; ++k) {
        if (st.key_is_bytes[k])
            each(st.skey_cols[k]);
        else
            each(st.ikey_cols[k]);
        each(st.nkey_cols[k]);
    }
    all(st.group_first_row, st.counts, st.fstats, st.light);
    all(st.fl_first, st.fl_last, st.fl_first_idx, st.fl_last_idx, st.fl_first_s,
        st.fl_last_s);
    all(st.arg_by, st.arg_has, st.arg_row, st.arg_repr);
    all(st.apos_bits, st.apos_rank, st.apos_dom);
    all(st.bitor_acc, st.bw_acc, st.bw_seen, st.prod_acc, st.co);
    all(st.sketches, st.msk, st.qv, st.kmv, st.lst);
    all(st.ss_counters, st.sets);
    all(st.occ_total, st.occ_ts, st.occ_te, st.occ_deltas);
    all(st.dyn_fs, st.dyn_light, st.dyn_sketch);
}

// The same with the arrays that find the group of a key.
template <class Each>
void each_array(const AggState& st, Each&& each) {
    each_cells(st, each);
    each(st.key_buckets.values());
    each(st.next_in_bucket);
    each(st.light_carry.values());
    each(st.fast_words);
    each(st.fast_hash);
}

// The most entries before the buckets of `table` double.
template <class Table>
std::size_t most_entries(const Table& table) {
    return static_cast<std::size_t>(
        static_cast<double>(table.bucket_count()) *
        static_cast<double>(table.max_load_factor()));
}

// As heap_block_bytes(), also for a size that is no power of two.
std::size_t heap_pages_bytes(std::size_t bytes) {
    return std::max(heap_block_bytes(bytes), whole_pages(bytes));
}

// What the old places of `array` take when its values move to a new one: a hash
// table that moves leaves an empty one there, with four buckets.
template <class Array>
std::size_t left_bytes(const Array& array, std::size_t values) {
    if constexpr (requires { array.front().bucket_count(); })
        return dstd::bits::mul_sat(values, 4 * BUCKET_BYTES);
    return 0;
}

}  // namespace

// Each array counts its whole capacity, since a group's slot (a sketch or a map
// object) can be large before it holds any value.
std::size_t agg_cell_bytes(const AggState& st) {
    std::size_t total =
        (st.key_buckets.bucket_count() + st.light_carry.bucket_count()) *
            BUCKET_BYTES +
        cap_bytes(st.direct_groups, st.fast_slots, st.set_elem_type);
    each_array(st, [&](const auto& array) { total += cap_bytes(array); });
    return total;
}

namespace {

AggListGrowth read_list_growth(const AggState& into) {
    using dstd::bits::add_sat;
    AggListGrowth out;
    // An array of `now` bytes with room for `spare` values more.
    const auto grows = [&](std::size_t now, std::size_t next,
                           std::size_t spare) {
        const std::size_t c = std::min<std::size_t>(std::bit_width(spare),
                                                    AggListGrowth::CLASSES - 1);
        const std::size_t more = next + next / 8 - now;
        out.all[c] = add_sat(out.all[c], more);
        out.most[c] = std::max(out.most[c], more);
        out.moved = std::max(out.moved, now);
    };
    const auto list_grows = [&](const auto& list) {
        using T = typename std::remove_cvref_t<decltype(list)>::value_type;
        const std::size_t room = list.capacity();
        grows(room * sizeof(T), list_room<T>(room, room + 1) * sizeof(T),
              room - list.size());
    };
    for (const dstd::Vector<double>& values : into.qv) list_grows(values);
    for (const ListItems& items : into.lst) list_grows(items);
    for (const AggState::StringSet& set : into.sets) {
        const std::size_t values = cap_bytes(set.values());
        grows(values, 2 * values, set.values().capacity() - set.size());
        const std::size_t buckets = set.bucket_count() * BUCKET_BYTES;
        grows(buckets, 2 * buckets,
              dstd::bits::sub_sat(most_entries(set), set.size()));
    }
    out.each = into.n_qv + into.n_lst + 2 * into.n_set;
    return out;
}

}  // namespace

const AggListGrowth& agg_list_growth(const AggState& into) {
    if (!into.kept_lists) into.kept_lists = read_list_growth(into);
    return *into.kept_lists;
}

std::size_t AggListGrowth::bytes(std::size_t groups, std::size_t values) const {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    std::size_t total = 0;
    for (std::size_t c = 0; c < CLASSES; ++c) {
        const std::size_t to_grow = (std::size_t{1} << c) / 2 + 1;
        const std::size_t arrays =
            mul_sat(each, std::min(groups, values / to_grow));
        total = add_sat(total, std::min(all[c], mul_sat(arrays, most[c])));
    }
    return add_sat(total, moved);
}

std::size_t agg_growth_bytes(const AggState& into, const AggListGrowth& lists,
                             std::uint64_t inner, std::uint64_t widest,
                             std::size_t fresh, std::size_t groups,
                             std::size_t values) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    const auto has = static_cast<std::size_t>(into.ngroups());
    if (has == 0) return 0;
    // Without a key the one group is there.
    if (into.nkeys == 0) fresh = 0;
    // A full array that grows is there twice, and they grow one after another.
    std::size_t largest = 0;
    std::size_t cells = 0;
    // `bytes` have room for `room` values and are to hold `wanted`.
    const auto doubles = [&](std::size_t bytes, std::size_t room,
                             std::size_t wanted, std::size_t moved = 0) {
        if (bytes == 0 || wanted <= room) return;
        const std::size_t times = std::bit_ceil(
            dstd::bits::div_ceil(wanted, std::max<std::size_t>(room, 1)));
        cells = add_sat(cells, heap_block_bytes(mul_sat(bytes, times - 1)));
        largest = std::max(
            largest,
            add_sat(heap_block_bytes(mul_sat(bytes, times / 2)), moved));
    };
    // A table of a UDAF can be full at any size.
    doubles(into.udaf_bytes(), has,
            add_sat(has, std::max<std::size_t>(fresh, 1)));
    // With the most groups known the arrays grow together, once the counts are
    // full. One with less room than they have doubles before that.
    const std::size_t grown =
        into.most_groups == 0 ? 0 : into.grown_groups(add_sat(has, fresh));
    each_array(into, [&](const auto& array) {
        if (array.empty()) return;
        const std::size_t each = dstd::bits::div_ceil(array.size(), has);
        const std::size_t bytes = cap_bytes(array);
        const std::size_t moved = left_bytes(array, array.size());
        const std::size_t wanted = add_sat(array.size(), mul_sat(each, fresh));
        if (grown == 0 || wanted <= array.capacity() ||
            array.capacity() < mul_sat(each, into.counts.capacity()))
            return doubles(bytes, array.capacity(), wanted, moved);
        const std::size_t next = heap_pages_bytes(
            mul_sat(mul_sat(each, grown), sizeof(array.front())));
        cells = add_sat(cells, dstd::bits::sub_sat(next, bytes));
        const std::size_t old = std::min(
            next, std::max(bytes, mul_sat(wanted, sizeof(array.front()))));
        largest = std::max(largest, add_sat(heap_block_bytes(old), moved));
    });
    const auto& keys = into.key_buckets;
    doubles(keys.bucket_count() * BUCKET_BYTES, most_entries(keys),
            add_sat(keys.size(), fresh));
    // The word table stays under half full.
    if (!into.fast_slots.empty())
        doubles(cap_bytes(into.fast_slots), into.fast_slots.size() / 2,
                add_sat(into.fast_hash.size(), fresh));
    std::size_t total = add_sat(cells, largest);
    total = add_sat(total, lists.bytes(groups, values));
    // The rest that groups keep is in tables that double, or is text that comes
    // beside the one it replaces.
    bool has_rest = into.has_udaf;
    each_kept(into, [&](const auto& kept, std::size_t, const auto&) {
        using Cell = typename std::remove_cvref_t<decltype(kept)>::value_type;
        if constexpr (!std::is_same_v<Cell, ListItems> &&
                      !std::is_same_v<Cell, AggState::StringSet> &&
                      !std::is_same_v<Cell, DDSketch>)
            has_rest = has_rest || !kept.empty();
    });
    if (into.has_occ || into.has_dyn || into.has_udaf)
        total =
            add_sat(total, static_cast<std::size_t>(std::min(
                               inner, mul_sat<std::uint64_t>(groups, widest))));
    return has_rest ? add_sat(total, static_cast<std::size_t>(widest)) : total;
}

std::size_t agg_wrap_bytes(const AggState& into, double magnitude,
                           std::size_t groups) {
    const double wraps = std::ldexp(magnitude, -63);
    if (!into.light_on || wraps < 1.0) return 0;
    const std::size_t cells = dstd::bits::mul_sat(groups, into.nf);
    const std::size_t entries = wraps < static_cast<double>(cells)
                                    ? static_cast<std::size_t>(wraps)
                                    : cells;
    const auto& carry = into.light_carry;
    std::size_t total = dstd::bits::mul_sat(
        dstd::bits::sub_sat(entries, carry.size()), WRAP_BYTES);
    // A full table doubles for one entry more.
    if (entries > most_entries(carry))
        total = dstd::bits::add_sat(
            total, AGG_GROWTH_COPIES * carry.bucket_count() * BUCKET_BYTES);
    if (entries > carry.values().capacity())
        total = dstd::bits::add_sat(
            total, AGG_GROWTH_COPIES * cap_bytes(carry.values()));
    return total;
}

std::size_t agg_direct_bytes(const AggState& into, std::int64_t least,
                             std::int64_t most, std::int64_t rows) {
    // As bits these are not in order, and far apart.
    if ((least < 0) != (most < 0)) return 0;
    auto low = static_cast<std::uint64_t>(least);
    auto high = static_cast<std::uint64_t>(most);
    const std::uint64_t has = into.direct_groups.size();
    if (has != 0) {
        low = std::min(low, into.direct_lo[0]);
        high = std::max(high, into.direct_lo[0] + has - 1);
    }
    const std::uint64_t span = high - low;
    if (span + 1 == has || span >= direct_limit(rows)) return 0;
    // One that grows can get twice the room that it needs.
    return static_cast<std::size_t>(span + 1) * 2 * sizeof(std::int64_t);
}

std::size_t agg_item_bytes(const AggState& st) {
    std::size_t total = 0;
    for (const ListItems& items : st.lst) total += list_bytes(items);
    for (const AggState::StringSet& set : st.sets) total += set_bytes(set);
    for (const AggState::OccDeltas& points : st.occ_deltas)
        total += table_bytes(points);
    return total;
}

std::size_t agg_name_bytes(const AggState& st) {
    if (!st.has_dyn) return 0;
    std::size_t total =
        cap_bytes(st.dyn_names, st.dyn_domain) + table_bytes(st.dyn_ids);
    for (const dstd::String& name : st.dyn_names) total += text_bytes(name);
    for (const auto& [name, id] : st.dyn_ids) total += text_bytes(name);
    return total;
}

std::size_t agg_approx_bytes(const AggState& st) {
    std::size_t total = agg_cell_bytes(st) + agg_name_bytes(st);
    each_inner(st, [&](const auto& cells, std::size_t, const auto& bytes) {
        for (const auto& cell : cells) total += bytes(cell);
    });
    for (const dstd::Vector<double>& values : st.qv) total += cap_bytes(values);
    if (st.has_udaf) total += st.udaf_bytes();
    return total;
}

bool agg_has_inner(const AggState& st) {
    bool any = !st.qv.empty();
    each_inner(st, [&](const auto& cells, std::size_t, const auto&) {
        any = any || !cells.empty();
    });
    return any;
}

AggInner agg_inner_bytes(const AggState& st, std::size_t g) {
    AggInner out;
    each_inner(st, [&](const auto& cells, std::size_t stride,
                       const auto& bytes) {
        using Cell = typename std::remove_cvref_t<decltype(cells)>::value_type;
        if constexpr (!std::is_same_v<Cell, ListItems> &&
                      !std::is_same_v<Cell, AggState::StringSet> &&
                      !std::is_same_v<Cell, AggState::OccDeltas>) {
            if (cells.empty()) return;
            for (std::size_t i = g * stride; i < (g + 1) * stride; ++i)
                out.rest += bytes(cells[i]);
        }
    });
    for (std::size_t i = 0; i < st.n_lst; ++i)
        if (st.lst_k[i] != 0) out.rest += list_bytes(st.lst[g * st.n_lst + i]);
    agg_each_growing(st, [&](auto cells, std::size_t stride, std::size_t i) {
        const auto& cell = (st.*cells)[g * stride + i];
        using Bytes = ItemBytes<std::remove_cvref_t<decltype(cell)>>;
        const auto& items = agg_items_of(cell);
        std::size_t texts = 0;
        std::size_t longest = 0;
        if constexpr (Bytes::HAS_TEXT)
            for (const auto& item : items) {
                const std::size_t text = Bytes::text(item);
                texts += text;
                longest = std::max(longest, text);
            }
        out.values += cap_bytes(items) + texts;
        if constexpr (Bytes::IS_TABLE)
            out.values += cell.bucket_count() * BUCKET_BYTES;
        if (items.empty()) return;
        out.copied += Bytes::CONTAINER + items.size() * Bytes::EACH + texts;
        out.item = std::max(out.item, Bytes::CONTAINER + Bytes::EACH + longest);
    });
    return out;
}

dstd::Optional<AggItems> agg_next_items(const AggState& st, std::size_t g,
                                        const AggItems& last,
                                        std::size_t limit) {
    dstd::Optional<AggItems> out;
    std::size_t at = 0;
    agg_each_growing(st, [&](auto cells, std::size_t stride, std::size_t i) {
        const std::size_t slot = at++;
        if (out || slot < last.slot) return;
        const auto& cell = (st.*cells)[g * stride + i];
        using Bytes = ItemBytes<std::remove_cvref_t<decltype(cell)>>;
        const auto& items = agg_items_of(cell);
        const std::size_t begin = slot == last.slot ? last.end : 0;
        if (begin == items.size()) return;
        std::size_t bytes = Bytes::CONTAINER + Bytes::EACH;
        std::size_t end = begin + 1;
        if constexpr (Bytes::HAS_TEXT) {
            bytes += Bytes::text(items[begin]);
            for (; end < items.size(); ++end) {
                const std::size_t more = Bytes::EACH + Bytes::text(items[end]);
                if (bytes + more > limit) break;
                bytes += more;
            }
        } else {
            const std::size_t more =
                std::min(dstd::bits::sub_sat(limit, bytes) / Bytes::EACH,
                         items.size() - end);
            end += more;
            bytes += more * Bytes::EACH;
        }
        out = AggItems{slot, begin, end, bytes};
    });
    return out;
}

std::size_t agg_output_bytes(std::size_t specs, std::size_t keys,
                             std::size_t groups, std::size_t inner) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    return mul_sat(
        FINALIZE_COPIES,
        add_sat(mul_sat(groups, (specs + keys) * sizeof(std::int64_t)), inner));
}

AggOutputBytes::AggOutputBytes(const AggState& st,
                               dstd::Span<const dstd::String> keys,
                               const AggDynLayout* layout, std::size_t loose)
    : st_(st),
      columns_(st.nspecs() +
               (layout ? layout->size() * st.dyn_specs.size() : 0)),
      loose_(loose),
      is_fixed_(!agg_has_inner(st)) {
    std::size_t longest = 0;
    const auto name = [&](std::size_t bytes) {
        names_ += bytes;
        longest = std::max(longest, bytes);
    };
    for (const dstd::String& key : keys) name(key.size());
    for (const AggSpec& spec : st.specs) name(spec.out.size());
    if (layout)
        for (const auto& [arg, domain] : *layout)
            for (const AggDynSpec& spec : st.dyn_specs)
                name(spec.out_prefix.size() + arg.size());
    // A block of a few KiB is up to a quarter larger, and its page has a rest.
    names_ += names_ / 2 + longest;
    const auto groups =
        std::max<std::size_t>(static_cast<std::size_t>(st.ngroups()), 1);
    for (const auto& u : st.udafs) {
        if (!u.binding || byte_width(u.binding->result_type().id)) continue;
        udaf_each_ = dstd::bits::div_ceil(st.udaf_bytes(), groups);
        break;
    }
    if (st.has_sketch || st.has_dyn)
        settle_each_ = dstd::bits::div_ceil(agg_full_cell_bytes(st), groups);
}

void AggOutputBytes::add_all() {
    const auto groups = static_cast<std::size_t>(st_.ngroups());
    if (is_fixed_) {
        groups_ = groups;
        return;
    }
    for (std::size_t g = 0; g < groups; ++g) add(g);
}

void AggOutputBytes::Cells::add(const Cells& more) {
    using dstd::bits::add_sat;
    texts = add_sat(texts, more.texts);
    once = add_sat(once, more.once);
    hists = add_sat(hists, more.hists);
    bins = std::max(bins, more.bins);
    values = std::max(values, more.values);
}

void AggOutputBytes::Cells::raise(const Cells& to) {
    texts = std::max(texts, to.texts);
    once = std::max(once, to.once);
    hists = std::max(hists, to.hists);
    bins = std::max(bins, to.bins);
    values = std::max(values, to.values);
}

AggOutputBytes::Cells AggOutputBytes::cells_of(std::size_t g) const {
    using dstd::bits::add_sat;
    Cells out;
    // The size of one slot of the group.
    const auto size_of = [&](const auto& cells, std::size_t stride, int slot,
                             const auto& size) -> std::size_t {
        if (slot < 0 || cells.empty()) return 0;
        return size(cells[g * stride + static_cast<std::size_t>(slot)]);
    };
    // A short text is in its cell.
    const auto text = [&](std::size_t bytes) {
        out.texts = add_sat(out.texts, sizeof(dstd::String) + bytes);
    };
    std::size_t longest = 0;
    const auto list = [&](std::size_t bytes) {
        text(bytes);
        longest = std::max(longest, sizeof(dstd::String) + bytes);
    };
    for (std::size_t k = 0; k < st_.nkeys; ++k) {
        if (!st_.key_is_bytes[k]) continue;
        const dstd::String& key = st_.skey_cols[k][g];
        text(text_bytes(key));
        // A null key of a fixed width takes that width too.
        if (k < st_.key_byte_width.size())
            out.once = add_sat(
                out.once, dstd::bits::sub_sat(
                              static_cast<std::size_t>(st_.key_byte_width[k]),
                              key.size()));
    }
    for (std::size_t s = 0; s < st_.nspecs(); ++s) {
        switch (st_.specs[s].op) {
            case AggOp::Hist: {
                const int field = st_.spec_field[s];
                if (field < 0 || !st_.has_sketch) break;
                const std::size_t bins = size_of(
                    st_.sketches, st_.n_sketch,
                    st_.field_sketch[static_cast<std::size_t>(field)],
                    [](const DDSketch& sketch) {
                        return sketch.occupied_bins() * sizeof(HistogramBin);
                    });
                // Three arrays that grow and the flat columns copied from them.
                out.hists =
                    add_sat(out.hists,
                            dstd::bits::mul_sat(bins, AGG_GROWTH_COPIES + 1));
                out.bins = std::max(out.bins, bins);
                break;
            }
            case AggOp::First:
            case AggOp::Last: {
                const int field = st_.spec_field[s];
                if (field < 0 ||
                    !st_.field_is_str[static_cast<std::size_t>(field)])
                    break;
                text(size_of(st_.specs[s].op == AggOp::First ? st_.fl_first_s
                                                             : st_.fl_last_s,
                             st_.nf, field, text_bytes<dstd::String>));
                break;
            }
            case AggOp::ArgMax:
            case AggOp::ArgMin:
                list(size_of(st_.arg_repr, st_.n_arg_repr, st_.spec_arg_repr[s],
                             text_bytes<dstd::String>));
                break;
            case AggOp::SetUnion:
                list(size_of(st_.sets, st_.n_set, st_.spec_set[s], set_bytes));
                break;
            case AggOp::Sample:
                list(size_of(st_.kmv, st_.n_kmv, st_.spec_kmv[s], kmv_bytes));
                break;
            case AggOp::ListSorted:
            case AggOp::TopK:
            case AggOp::BottomK:
                list(size_of(st_.lst, st_.n_lst, st_.spec_lst[s], list_bytes));
                break;
            case AggOp::ApproxTopK:
                list(size_of(st_.ss_counters, st_.n_ss, st_.spec_ss[s],
                             counter_bytes));
                break;
            case AggOp::Quantile:
                out.values = std::max(
                    out.values, size_of(st_.qv, st_.n_qv, st_.spec_qv[s],
                                        [](dstd::Span<const double> values) {
                                            return values.size_bytes();
                                        }));
                break;
            case AggOp::Busy:
            case AggOp::Concurrency:
            case AggOp::Utilization:
            case AggOp::Active:
                out.values = std::max(
                    out.values,
                    size_of(st_.occ_deltas, st_.n_occ, st_.spec_occ[s],
                            [](const AggState::OccDeltas& deltas) {
                                return deltas.size() *
                                       sizeof(AggState::OccDeltas::value_type);
                            }));
                break;
            default:
                break;
        }
    }
    out.once = add_sat(out.once, longest);
    return out;
}

std::size_t AggOutputBytes::bytes_of(std::size_t groups, const Cells& cells,
                                     std::size_t loose) const {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    const std::size_t texts =
        add_sat(cells.texts, add_sat(loose, mul_sat(groups, udaf_each_)));
    const std::size_t headers = add_sat(
        names_, mul_sat(st_.nkeys + columns_, spill::PIECE_COLUMN_BYTES));
    return add_sat(
        add_sat(headers,
                add_sat(agg_output_bytes(columns_, st_.nkeys, groups, texts),
                        heap_block_bytes(cells.once))),
        add_sat(add_sat(cells.hists, cells.scratch()),
                mul_sat(groups, settle_each_)));
}

std::size_t agg_full_cell_bytes(const AggState& st) {
    return heap_block_bytes(st.settled_cells() * sizeof(FieldStat));
}

bool agg_udaf_allocates(const AggState& st) {
    return std::any_of(st.udafs.begin(), st.udafs.end(),
                       [](const AggState::UdafSlot& slot) {
                           return slot.record && !slot.record->is_pod();
                       });
}

bool agg_replaces(const AggState& st) {
    return st.has_arg || st.has_kmv || st.has_ss ||
           (st.has_fl &&
            std::any_of(st.field_is_str.begin(), st.field_is_str.end(),
                        [](char text) { return text != 0; })) ||
           std::any_of(st.lst_k.begin(), st.lst_k.end(),
                       [](std::size_t most) { return most != 0; });
}

std::uint64_t agg_longest_inner(const AggState& st) {
    std::uint64_t total = 0;
    each_inner(st,
               [&](const auto& cells, std::size_t stride, const auto& bytes) {
                   std::uint64_t most = 0;
                   for (const auto& cell : cells)
                       most = std::max<std::uint64_t>(most, bytes(cell));
                   total = dstd::bits::add_sat(
                       total, dstd::bits::mul_sat<std::uint64_t>(most, stride));
               });
    std::uint64_t most = 0;
    for (const dstd::Vector<double>& values : st.qv)
        most = std::max<std::uint64_t>(most, cap_bytes(values));
    return dstd::bits::add_sat(
        total, dstd::bits::mul_sat<std::uint64_t>(most, st.n_qv));
}

std::size_t agg_fixed_bytes(const AggState& st) {
    return agg_cell_bytes(st) + st.udaf_bytes() + sizeof(AggState) +
           cap_bytes(st.specs);
}

std::uint64_t StateBytes::in(const memory::Pool& pool) {
    // The threads flush one by one, so a sum can be below zero for a moment.
    return static_cast<std::uint64_t>(std::max<std::ptrdiff_t>(
        memory::detail::PoolAccess::own_bytes(pool), 0));
}

void StateBytes::count_spread(States live) {
    spread = most_spread = 0;
    for (const AggStatePtr& st : live) {
        if (!st) continue;
        const AggSketches& all = agg_sketches(*st);
        spread = dstd::bits::add_sat(spread, all.spread);
        most_spread = std::max(most_spread, all.most_spread);
    }
}

void StateBytes::read(const memory::Pool& pool, States live,
                      std::uint64_t limit, std::uint64_t gain) {
    const std::uint64_t before = inner();
    bool any = false;
    bool has_inner = false;
    cells = 0;
    replaces = false;
    for (const AggStatePtr& st : live) {
        if (!st || agg_group_count(*st) == 0) continue;
        any = true;
        cells += agg_fixed_bytes(*st);
        has_inner = has_inner || agg_has_inner(*st) || agg_udaf_allocates(*st);
        replaces = replaces || agg_replaces(*st);
    }
    held = any ? in(pool) : 0;
    count_spread(live);
    if (!has_inner) {
        widest = piece = grown = loose = 0;
        return;
    }
    const std::uint64_t now = inner();
    merged(std::max(dstd::bits::sub_sat(now, before), replaces ? gain : 0));
    if (bound_of(piece) > limit && grown > held / 8) count(pool, live, limit);
}

void StateBytes::count(const memory::Pool& pool, States live,
                       std::uint64_t limit) {
    std::uint64_t longest = 0;
    for (const AggStatePtr& st : live) {
        if (!st) continue;
        longest = agg_udaf_allocates(*st)
                      ? UINT64_MAX
                      : std::max(longest, agg_longest_inner(*st));
        if (longest > limit) return walk(pool, live, limit);
    }
    held = cells = 0;
    for (const AggStatePtr& st : live)
        if (st) cells += agg_fixed_bytes(*st);
    held = in(pool);
    count_spread(live);
    widest = piece = longest;
    grown = loose = 0;
}

void StateBytes::walk(const memory::Pool& pool, States live,
                      std::uint64_t limit) {
    std::uint64_t known = 0;
    widest = piece = loose = 0;
    bool allocates = false;
    cells = 0;
    for (const AggStatePtr& st : live) {
        if (!st) continue;
        cells += agg_fixed_bytes(*st);
        known += agg_name_bytes(*st);
        allocates = allocates || agg_udaf_allocates(*st);
        if (!agg_has_inner(*st)) continue;
        const auto groups = static_cast<std::size_t>(agg_group_count(*st));
        for (std::size_t g = 0; g < groups; ++g) {
            const AggInner in = agg_inner_bytes(*st, g);
            const std::uint64_t all = in.rest + in.values;
            known += all;
            widest = std::max(widest, all);
            piece = std::max<std::uint64_t>(piece, in.rest + in.slice(limit));
        }
    }
    held = in(pool);
    count_spread(live);
    if (allocates) loose = dstd::bits::sub_sat(inner(), known);
    widest += loose;
    piece += loose;
    grown = 0;
}

std::size_t agg_sketch_growth_bytes(const AggState& st) {
    std::size_t total = 0;
    auto count = [&](const DDSketch& sketch) {
        const auto held = sketch.memory_usage() - sizeof(sketch);
        total = dstd::bits::add_sat(
            total, DDSketch::MAX_HEAP_BYTES -
                       std::min(held, DDSketch::MAX_HEAP_BYTES));
    };
    for (const auto& sketch : st.sketches) count(sketch);
    for (const auto& sketch : st.msk) count(sketch);
    for (const auto& cells : st.dyn_sketch)
        for (const auto& cell : cells) count(cell.sketch);
    return total;
}

namespace {

// Calls `each(slot, sketch)` for the sketches of group `g`, with their slot in
// AggSketches.
template <class Each>
void each_sketch(const AggState& st, std::size_t g, Each&& each) {
    const auto all = [&](const auto& sketches, std::size_t stride,
                         std::size_t first) {
        if (sketches.empty()) return;
        for (std::size_t i = 0; i < stride; ++i)
            each(first + i, sketches[g * stride + i]);
    };
    all(st.sketches, st.n_sketch, 0);
    all(st.msk, st.n_msk, st.n_sketch);
    if (!st.dyn_sketch.empty())
        for (const DynSketchCell& cell : st.dyn_sketch[g])
            each(st.n_sketch + st.n_msk, cell.sketch);
}

// What the blob of a sketch takes on top of its memory.
std::size_t spread_bytes(const DDSketch& sketch) {
    return dstd::bits::sub_sat(sizeof(std::uint32_t) + sketch.serialized_size(),
                               sketch.memory_usage());
}

}  // namespace

std::size_t agg_sketch_spill_bytes(const AggState& st, std::size_t g) {
    std::size_t total = 0;
    each_sketch(st, g, [&](std::size_t, const DDSketch& sketch) {
        total += spread_bytes(sketch);
    });
    return total;
}

void AggSketchUse::add(const DDSketch& sketch) {
    ++count;
    const std::size_t bytes = bin_bytes(sketch);
    if (sketch.store_bins() != 0) {
        ++opened;
    } else {
        values = dstd::bits::add_sat<std::uint64_t>(values, sketch.count());
        longest = std::max(longest, sketch.count());
    }
    held += bytes;
    const auto [first, last] = sketch.key_range();
    least = std::min(least, first);
    most = std::max(most, last);
    // Only a sketch with the second sign has bytes beside its bins.
    has_extra |= bytes > sketch.store_bins() * sizeof(std::uint32_t);
}

void AggSketchUse::add(const AggSketchUse& more) {
    count = dstd::bits::add_sat(count, more.count);
    each = std::max(each, more.each);
    opened = dstd::bits::add_sat(opened, more.opened);
    values = dstd::bits::add_sat(values, more.values);
    longest = std::max(longest, more.longest);
    held = dstd::bits::add_sat(held, more.held);
    least = std::min(least, more.least);
    most = std::max(most, more.most);
    has_extra |= more.has_extra;
}

AggSketchUse AggSketchUse::unknown() {
    AggSketchUse use;
    use.least = std::numeric_limits<int>::min();
    use.most = std::numeric_limits<int>::max();
    use.has_extra = true;
    return use;
}

void AggSketches::add(const AggSketches& more) {
    slots.resize(std::max(slots.size(), more.slots.size()));
    for (std::size_t i = 0; i < more.slots.size(); ++i)
        slots[i].add(more.slots[i]);
    spread = dstd::bits::add_sat(spread, more.spread);
    most_spread = std::max(most_spread, more.most_spread);
}

namespace {

AggSketches read_sketches(const AggState& st) {
    // The groups that a thread reads at a time.
    constexpr std::int64_t GRAIN = 1 << 14;
    AggSketches none;
    none.slots.resize(st.n_sketch + st.n_msk + (st.dyn_has_sketch ? 1 : 0));
    if (none.slots.empty()) return none;
    return parallel_reduce(
        st.ngroups(), GRAIN, none,
        [&](std::int64_t first, std::int64_t end) {
            AggSketches part = none;
            for (std::int64_t g = first; g < end; ++g) {
                std::uint64_t spread = 0;
                each_sketch(st, static_cast<std::size_t>(g),
                            [&](std::size_t slot, const DDSketch& sketch) {
                                part.slots[slot].add(sketch);
                                spread += spread_bytes(sketch);
                            });
                part.spread += spread;
                part.most_spread = std::max(part.most_spread, spread);
            }
            return part;
        },
        [](AggSketches all, const AggSketches& part) {
            all.add(part);
            return all;
        });
}

}  // namespace

const AggSketches& agg_sketches(const AggState& st) {
    if (!st.kept_sketches) st.kept_sketches = read_sketches(st);
    return *st.kept_sketches;
}

#if DFTRACER_UTILS_TEST_PROBES
void agg_check_kept(const AggState& st) {
    if ((st.kept_sketches && *st.kept_sketches != read_sketches(st)) ||
        (st.kept_lists && *st.kept_lists != read_list_growth(st)))
        dstd::fatal("group by: a state changed and kept its old counts");
}
#endif

namespace {

// What one sketch can hold when what `has` counts meets `more`.
struct SketchBound {
    SketchBound(const AggSketchUse& has, const AggSketchUse& more) {
        const int least = std::min(has.least, more.least);
        const int most = std::max(has.most, more.most);
        if (has.has_extra || more.has_extra) {
            signs = 2;
            extra = memory::detail::page_small_block_bytes(
                DDSketch::NEGATIVE_STORE_BYTES, alignof(std::max_align_t));
        }
        if (least > most) return;
        constexpr std::size_t MOST_BINS = DDSketch::MAX_BINS;
        // One more than the most when it is wider.
        const auto width = static_cast<std::size_t>(
            std::min(std::int64_t{most} - std::int64_t{least} + 1,
                     std::int64_t{MOST_BINS} + 1));
        blob = std::min(width, MOST_BINS) * sizeof(std::uint32_t);
        // A sketch leaves its bins in place for one key more than fits there,
        // or for a key far from the others or from zero.
        const std::uint64_t longest = std::max(has.longest, more.longest);
        if (width <= MOST_BINS && std::in_range<std::int16_t>(least) &&
            std::in_range<std::int16_t>(most) &&
            longest < DDSketch::INLINE_BINS)
            to_open = DDSketch::INLINE_BINS + 1 - longest;
        if (has.opened == 0 && more.opened == 0 && more.values < to_open)
            return;
        // Bins that grow double.
        store = memory::detail::page_small_block_bytes(
            std::min(2 * width, MOST_BINS) * sizeof(std::uint32_t),
            alignof(std::uint32_t));
    }

    std::size_t bytes() const { return signs * store + extra; }

    // The bins of one sign, and the same in a blob.
    std::size_t store = 0;
    std::size_t blob = 0;
    std::size_t signs = 1;
    std::size_t extra = 0;
    // The fewest values that make a sketch leave its bins in place.
    std::uint64_t to_open = 1;
};

AggSketchUse slot_of(const AggSketches& sketches, std::size_t slot) {
    return slot < sketches.slots.size() ? sketches.slots[slot] : AggSketchUse{};
}

}  // namespace

std::size_t agg_sketch_bytes(const AggSketches& into, const AggSketches& more) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    std::size_t total = 0;
    for (std::size_t i = 0; i < more.slots.size(); ++i) {
        const AggSketchUse has = slot_of(into, i);
        const AggSketchUse& in = more.slots[i];
        const SketchBound one(has, in);
        const std::size_t met = add_sat<std::size_t>(in.values, in.opened);
        const std::size_t count = add_sat(has.count, in.count);
        const std::size_t stores = add_sat(
            add_sat(std::min<std::size_t>(in.values,
                                          mul_sat(has.opened, one.signs)),
                    mul_sat(in.opened, one.signs)),
            std::min<std::size_t>(mul_sat(count - has.opened, one.signs),
                                  in.values / one.to_open));
        const std::size_t gain = std::min(
            add_sat(mul_sat(stores, one.store),
                    mul_sat(std::min(met, count), one.extra)),
            dstd::bits::sub_sat(mul_sat(count, one.bytes()), has.held));
        // Bins that grow are there twice, one array after another.
        if (gain != 0) total = add_sat(total, add_sat(gain, one.store));
    }
    return total;
}

std::size_t agg_started_sketch_bytes(const AggSketches& into,
                                     const AggSketches& more) {
    std::size_t total = 0;
    for (std::size_t i = 0; i < more.slots.size(); ++i) {
        const SketchBound one(slot_of(into, i), more.slots[i]);
        const std::size_t each =
            one.signs * std::max(one.store, one.blob) + one.extra;
        total = dstd::bits::add_sat(
            total, dstd::bits::mul_sat(more.slots[i].each, each));
    }
    return total;
}

std::size_t agg_full_sketch_bytes(dstd::Span<const AggSpec> specs,
                                  dstd::Span<const Series* const> values) {
    const AggStatePtr st =
        agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    return agg_started_sketch_bytes({}, spill::sketches_of(*st, values, 1));
}

namespace {

// A UDAF table is made at the first accumulate, so a fresh state holds none
// and its bytes come from the UDAF's state layout.
std::size_t udaf_spec_bytes(const AggState& st, bool per_group) {
    std::size_t bytes = 0;
    for (const AggState::UdafSlot& slot : st.udafs)
        if (slot.record)
            bytes += per_group ? UdafStates::group_bytes(*slot.record)
                               : UdafStates::table_bytes();
    return bytes;
}

// A new table of a UDAF for `groups` groups, whose states come by a combine.
std::size_t udaf_table_bytes(const AggState::UdafSlot& slot,
                             std::size_t groups) {
    if (!slot.binding) return 0;
    // The combine lists where the states come from.
    return UdafStates::table_bytes() +
           groups * (UdafStates::group_bytes(*slot.record) + sizeof(void*));
}

// What AggState::udaf_permuted takes, which makes a second table of each slot.
std::size_t udaf_permute_bytes(const AggState& st, std::size_t groups,
                               std::size_t loose) {
    std::size_t tables = 0;
    for (const AggState::UdafSlot& slot : st.udafs)
        tables += udaf_table_bytes(slot, groups);
    return tables == 0 ? 0 : tables + loose + groups * sizeof(std::int64_t);
}

// The two maps that take the entries of light_carry, which grow.
std::size_t carry_bytes(const AggState& st) {
    if (st.light_carry.empty()) return 0;
    return AGG_GROWTH_COPIES * (cap_bytes(st.light_carry.values()) +
                                st.light_carry.bucket_count() * BUCKET_BYTES);
}

}  // namespace

std::size_t agg_permute_bytes(const AggState& st, std::size_t loose) {
    const auto groups = static_cast<std::size_t>(st.ngroups());
    constexpr std::size_t INDEX = sizeof(std::int64_t);
    // The order, one group of each of its cycles, a mark for each group, the
    // new numbers and the new chains.
    return groups * INDEX + groups / 2 * INDEX + groups * sizeof(bool) +
           2 * groups * INDEX +
           std::max(udaf_permute_bytes(st, groups, loose), carry_bytes(st));
}

FrontBytes agg_front_bytes(const AggState& st, std::size_t n,
                           std::size_t loose) {
    const auto groups = static_cast<std::size_t>(st.ngroups());
    FrontBytes out;
    out.cells = sizeof(AggState) + agg_name_bytes(st);
    std::size_t tables = 0;
    for (const AggState::UdafSlot& slot : st.udafs)
        tables += udaf_table_bytes(slot, n);
    // An array that held many more groups is copied to a smaller one.
    std::size_t largest = 0;
    each_cells(st, [&](const auto& array) {
        if (array.empty()) return;
        const std::size_t cell = cap_bytes(array) / array.capacity();
        const std::size_t moved = array.size() / groups * n;
        const std::size_t rest = array.size() - moved;
        out.cells += heap_block_bytes(moved * cell);
        std::size_t beside = left_bytes(array, moved);
        if (rest < array.capacity() / 4)
            beside += heap_block_bytes(rest * cell) + left_bytes(array, rest);
        largest = std::max(largest, beside);
    });
    out.cells += tables;
    out.peak = out.cells + largest + carry_bytes(st);
    if (tables != 0)
        out.peak =
            std::max(out.peak, tables + (n + groups) * sizeof(std::int64_t) +
                                   udaf_permute_bytes(st, groups - n, loose));
    return out;
}

AggSpecBytes agg_spec_bytes(dstd::Span<const AggSpec> specs) {
    AggSpecBytes out;
    AggStatePtr st = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    const std::size_t none = agg_approx_bytes(*st);
    out.empty = sizeof(AggState) + none + udaf_spec_bytes(*st, false);
    out.objects = (st->n_sketch + st->n_msk) * sizeof(DDSketch) +
                  st->n_qv * sizeof(dstd::Vector<double>) +
                  st->n_kmv * sizeof(KmvMap) + st->n_lst * sizeof(ListItems) +
                  st->n_ss * sizeof(SpaceSavingMap) +
                  st->n_set * sizeof(AggState::StringSet) +
                  st->n_occ * sizeof(AggState::OccDeltas);
    // The same state with one group, less that with none.
    st->grow_group();
    const std::size_t one = agg_approx_bytes(*st);
    out.group = dstd::bits::sub_sat(one, none) + udaf_spec_bytes(*st, true);
    out.light = out.group;
    if (!st->has_light_form()) return out;
    AggState light;
    light.specs = st->specs;
    light.init_layout();
    light.light_on = true;
    light.init_light();
    const std::size_t none_blob = agg_blob_bytes(light, true);
    const std::size_t none_light = agg_approx_bytes(light);
    light.grow_group();
    out.light =
        agg_approx_bytes(light) - none_light + udaf_spec_bytes(light, true);
    // A blob leaves out what is zero, so nothing is.
    std::fill(light.light.begin(), light.light.end(), ~std::uint64_t{0});
    std::fill(light.light_top.begin(), light.light_top.end(), 1);
    for (std::size_t f = 0; f < light.nf; ++f) {
        light.field_domain[f] = FieldStatDomain::I64;
        light.light_carry[f] = 1;
    }
    out.light = std::max(out.light, agg_blob_bytes(light, true) - none_blob);
    return out;
}

std::size_t agg_group_bytes(dstd::Span<const AggSpec> specs) {
    return agg_spec_bytes(specs).group;
}

std::size_t agg_empty_bytes(dstd::Span<const AggSpec> specs) {
    return agg_spec_bytes(specs).empty;
}

namespace {

double as_double(NumberKey v) {
    using Kind = NumberKey::Kind;
    return v.kind == Kind::Float ? std::bit_cast<double>(v.bits)
           : v.kind == Kind::Uint
               ? static_cast<double>(v.bits)
               : static_cast<double>(static_cast<std::int64_t>(v.bits));
}

// The hash of a key cell that is a number or a bool, the same for equal values
// of every type and for integers that round to one float. NaN hashes as a
// null, which it is once the key meets JSON.
std::size_t hash_number(NumberKey v) {
    if (v.kind == NumberKey::Kind::NaN) return dstd::hash::GOLDEN_RATIO;
    const std::uint64_t bits = number_key(as_double(v)).bits;
    return dstd::Hash<std::int64_t>{}(static_cast<std::int64_t>(bits));
}

// The number of a cell kept as a word of domain `d`.
NumberKey number_of(FieldStatDomain d, std::int64_t bits) {
    if (d == FieldStatDomain::F64)
        return number_key(std::bit_cast<double>(bits));
    const auto word = static_cast<std::uint64_t>(bits);
    return d == FieldStatDomain::U64 ? number_key(word)
                                     : NumberKey{NumberKey::Kind::Int, word};
}

// The hash of cell g of key k, not null: equal values have one hash in every
// type the key can have in another state.
std::size_t hash_key_cell(const AggState& st, std::size_t k, std::size_t g) {
    if (st.key_is_bytes[k] == 0) {
        const std::int64_t word = st.ikey_cols[k][g];
        constexpr std::int64_t EXACT = std::int64_t{1} << 53;
        const std::int64_t least =
            st.key_domain[k] == FieldStatDomain::U64 ? 0 : -EXACT;
        if (st.key_domain[k] != FieldStatDomain::F64 && word >= least &&
            word <= EXACT)
            return dstd::Hash<std::int64_t>{}(word);
        return hash_number(number_of(st.key_domain[k], word));
    }
    const dstd::StringView cell = st.skey_cols[k][g];
    if (k >= st.key_json.size() || st.key_json[k] == 0)
        return dstd::Hash<dstd::StringView>{}(cell);
    dstd::String scratch;
    const JsonCell v = read_json_cell(cell, scratch);
    const bool is_number =
        v.kind == JsonCell::Kind::Number || v.kind == JsonCell::Kind::Bool;
    return is_number ? hash_number(v.number)
                     : dstd::Hash<dstd::StringView>{}(v.text);
}

// The order of the numbers of two cells kept as words of domains `a` and `b`,
// by value. NaN comes last.
int cmp_words(FieldStatDomain a, std::int64_t x, FieldStatDomain b,
              std::int64_t y) {
    const auto three_way = [](auto p, auto q) {
        return p == q ? 0 : p < q ? -1 : 1;
    };
    if (a == FieldStatDomain::I64 && b == FieldStatDomain::I64)
        return three_way(x, y);
    using Kind = NumberKey::Kind;
    const NumberKey p = number_of(a, x);
    const NumberKey q = number_of(b, y);
    if (p.kind == Kind::NaN || q.kind == Kind::NaN)
        return three_way(p.kind == Kind::NaN, q.kind == Kind::NaN);
    if (const int c = three_way(as_double(p), as_double(q)); c != 0) return c;
    // Rounded to one double. Only 2^64 is both a float here and the double of
    // a smaller integer, and two integers of one double have one sign.
    if (p.kind == Kind::Float || q.kind == Kind::Float)
        return three_way(p.kind == Kind::Float, q.kind == Kind::Float);
    return three_way(p.bits, q.bits);
}

}  // namespace

std::uint64_t agg_group_hash(const AggState& st, std::size_t g) {
    std::size_t h = 0;
    for (std::size_t k = 0; k < st.nkeys; ++k)
        dftracer::utils::dstd::hash_combine(
            h, st.nkey_cols[k][g] ? dftracer::utils::dstd::hash::GOLDEN_RATIO
                                  : hash_key_cell(st, k, g));
    return h;
}

dstd::Vector<dstd::Vector<std::int64_t>> agg_split_groups(const AggState& st,
                                                          std::size_t parts,
                                                          int salt) {
    if (parts == 0) dstd::fatal("agg_split_groups: parts must be > 0");
    dstd::Vector<dstd::Vector<std::int64_t>> out(parts);
    const std::int64_t groups = agg_group_count(st);
    for (std::int64_t g = 0; g < groups; ++g)
        out[dstd::hash::partition_of(
                agg_group_hash(st, static_cast<std::size_t>(g)), parts, salt)]
            .push_back(g);
    return out;
}

DataType set_union_element_type(const DataType& type) {
    const TypeId t = type.id;
    switch (t) {
        case TypeId::String:
        case TypeId::LargeString:
            return scalar(TypeId::String);
        case TypeId::Bool:
            return scalar(t);
        case TypeId::Date32:
        case TypeId::Date64:
        case TypeId::Timestamp:
        case TypeId::Decimal128:
            return type;
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
            return scalar(TypeId::Int64);
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return scalar(TypeId::Uint64);
        case TypeId::Float16:
        case TypeId::Float32:
        case TypeId::Float64:
            return scalar(TypeId::Float64);
        default:  // a list column's element type is read from its field
            return scalar(TypeId::Unknown);
    }
}

DataType agg_output_type(AggOp op, const DataType& value, double param) {
    const TypeId value_type = value.id;
    const bool temporal = is_temporal_type(value_type);
    auto widened = [&] {
        if (value_type == TypeId::Unknown) return scalar(TypeId::Unknown);
        if (value_type == TypeId::Decimal128 ||
            value_type == TypeId::Decimal256)
            return scalar(TypeId::Float64);
        switch (col_domain(value_type)) {
            case FieldStatDomain::U64:
                return scalar(TypeId::Uint64);
            case FieldStatDomain::F64:
                // pandas keeps a Float32 sum, minimum or maximum Float32.
                return scalar(value_type == TypeId::Float32 ? TypeId::Float32
                                                            : TypeId::Float64);
            default:
                return scalar(TypeId::Int64);
        }
    };
    switch (op) {
        case AggOp::Count:
        case AggOp::CountValid:
        case AggOp::Distinct:
            return scalar(TypeId::Int64);
        case AggOp::Sum:
            return value_type == TypeId::Duration ? value : widened();
        case AggOp::Min:
        case AggOp::Max:
            return temporal ? value : widened();
        case AggOp::First:
        case AggOp::Last:
            if (temporal) return value;
            // Text keeps its own type: String, Binary or their Large forms.
            return narrow_varwidth_type(value_type) == TypeId::String ||
                           narrow_varwidth_type(value_type) == TypeId::Binary
                       ? scalar(value_type)
                       : widened();
        case AggOp::Mean:
            if (value_type == TypeId::Float32) return scalar(TypeId::Float32);
            return value_type == TypeId::Timestamp ||
                           value_type == TypeId::Duration
                       ? value
                       : scalar(TypeId::Float64);
        case AggOp::Var:
        case AggOp::Std:
        case AggOp::Skew:
        case AggOp::Kurt:
        case AggOp::SkewUnbiased:
        case AggOp::KurtUnbiased:
        case AggOp::Pct:
        case AggOp::Quantile:
        case AggOp::SumSq:
        case AggOp::Busy:
        case AggOp::Concurrency:
        case AggOp::Utilization:
        case AggOp::Active:
        case AggOp::Corr:
        case AggOp::CovarPop:
        case AggOp::CovarSamp:
        case AggOp::RegrSlope:
        case AggOp::RegrIntercept:
        case AggOp::RegrR2:
        case AggOp::Prod:
        case AggOp::SketchQuantile:
            return scalar(TypeId::Float64);
        case AggOp::Udaf:
            return scalar(TypeId::Unknown);
        case AggOp::SetUnion:
            if (param != 0.0) return list_of(set_union_element_type(value));
            return scalar(TypeId::String);
        case AggOp::ArgMax:
        case AggOp::ArgMin:
            return scalar(TypeId::String);
        case AggOp::ArgMaxPos:
        case AggOp::ArgMinPos:
            return scalar(TypeId::Int64);
        case AggOp::BitOr:
            return scalar(TypeId::Uint64);
        case AggOp::BitwiseAnd:
        case AggOp::BitwiseOr:
        case AggOp::BitwiseXor:
            return scalar(value_type);
        case AggOp::Hist:
            return list_of(
                struct_of({Field{"lo", scalar(TypeId::Float64), true},
                           Field{"hi", scalar(TypeId::Float64), true},
                           Field{"count", scalar(TypeId::Uint64), true}}));
        case AggOp::ListSorted:
        case AggOp::TopK:
        case AggOp::BottomK:
        case AggOp::Sample:
            return list_of(scalar(TypeId::String));
        case AggOp::ApproxTopK:
            return list_of(
                struct_of({Field{"value", scalar(TypeId::String), true},
                           Field{"count", scalar(TypeId::Uint64), true}}));
    }
    return scalar(TypeId::Unknown);
}

int agg_key_cmp(const AggState& a, std::int64_t ga, const AggState& b,
                std::int64_t gb) {
    for (std::size_t k = 0; k < a.nkeys; ++k) {
        // A null key sorts last.
        const bool xn = a.nkey_cols[k][static_cast<std::size_t>(ga)] != 0;
        const bool yn = b.nkey_cols[k][static_cast<std::size_t>(gb)] != 0;
        if (xn || yn) {
            if (xn && yn) continue;
            return xn ? 1 : -1;
        }
        if (a.key_is_bytes[k]) {
            const dstd::String& x =
                a.skey_cols[k][static_cast<std::size_t>(ga)];
            const dstd::String& y =
                b.skey_cols[k][static_cast<std::size_t>(gb)];
            if (x != y) return x < y ? -1 : 1;
        } else {
            const int c = cmp_words(
                a.key_domain[k], a.ikey_cols[k][static_cast<std::size_t>(ga)],
                b.key_domain[k], b.ikey_cols[k][static_cast<std::size_t>(gb)]);
            if (c != 0) return c;
        }
    }
    return 0;
}

}  // namespace dftracer::utils::dataframe
