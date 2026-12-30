// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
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
#include <dftracer/utils/memory/heap_page.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <utility>

namespace dftracer::utils::dataframe {

std::int64_t agg_group_count(const AggState& st) { return st.ngroups(); }

void agg_patch_wide(AggState& into, const AggState& low, const AggState& high,
                    dstd::Span<const std::int32_t> columns,
                    dstd::Span<const dstd::StringView> dyn_names) {
    if (!into.inited || !low.inited || !high.inited) return;
    into.settle_light();
    const bool dyn =
        into.has_dyn && low.has_dyn && high.has_dyn && !dyn_names.empty();
    if (dyn) into.dyn_settle();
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
    dstd::Vector<std::size_t> fields;
    for (std::size_t s = 0; s < into.specs.size(); ++s) {
        const AggSpec& sp = into.specs[s];
        const int field = into.spec_field[s];
        if ((sp.op != AggOp::Sum && sp.op != AggOp::Mean) || field < 0 ||
            std::find(columns.begin(), columns.end(), sp.value_col) ==
                columns.end() ||
            std::find(fields.begin(), fields.end(),
                      static_cast<std::size_t>(field)) != fields.end())
            continue;
        fields.push_back(static_cast<std::size_t>(field));
    }
    dstd::Vector<DynCell> held;
    for (std::int64_t j = 0; j < low.ngroups(); ++j) {
        const std::int64_t g = into.find_group_of_other(low, j);
        const std::int64_t h = high.find_group_of_other(low, j);
        if (g < 0 || h < 0) continue;
        for (const std::size_t f : fields) {
            FieldStat& cell =
                into.fstats[static_cast<std::size_t>(g) * into.nf + f];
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

static const std::size_t FULL_STORE_BYTES =
    memory::detail::page_small_block_bytes(
        DDSketch::MAX_BINS * sizeof(std::uint32_t), alignof(std::uint32_t));

namespace {

// The bookkeeping a tree map node and a hash node hold beside their value.
constexpr std::size_t MAP_NODE_BYTES = 4 * sizeof(void*);
constexpr std::size_t HASH_NODE_BYTES = 2 * sizeof(void*);

template <class... V>
std::size_t cap_bytes(const V&... v) {
    return ((v.capacity() * sizeof(typename V::value_type)) + ...);
}

// Heap bytes of a string with this capacity, 0 while it fits in place.
std::size_t heap_bytes(std::size_t capacity) {
    return capacity > SSO_CAPACITY ? capacity + 1 : 0;
}

}  // namespace

std::size_t agg_cell_bytes(const AggState& st) {
    std::size_t total = 0;
    for (std::size_t k = 0; k < st.nkeys; ++k) {
        if (st.key_is_bytes[k]) {
            total += st.skey_cols[k].capacity() * sizeof(dstd::String);
        } else {
            total += st.ikey_cols[k].capacity() * sizeof(std::int64_t);
        }
        total += st.nkey_cols[k].capacity();
    }
    total += st.key_buckets.values().capacity() *
             sizeof(dstd::Pair<std::uint64_t, std::int64_t>);
    total += st.key_buckets.bucket_count() * 8;
    total += st.next_in_bucket.capacity() * sizeof(std::int64_t);
    total += st.direct_groups.capacity() * sizeof(std::int64_t);
    total += (st.fast_slots.capacity() + st.fast_words.capacity() +
              st.fast_hash.capacity()) *
             sizeof(std::uint64_t);
    // Each per-group array counts its whole capacity, since a group's slot
    // (a sketch or a map object) can be large before it holds any value. The
    // arrays of an aggregate that the specs do not have are empty.
    total += cap_bytes(st.counts, st.fstats, st.light);
    total += cap_bytes(st.fl_first, st.fl_last, st.fl_first_idx, st.fl_last_idx,
                       st.fl_first_s, st.fl_last_s);
    total += cap_bytes(st.arg_by, st.arg_has, st.arg_row, st.arg_repr);
    total += cap_bytes(st.apos_bits, st.apos_rank, st.apos_dom);
    total += cap_bytes(st.bitor_acc, st.bw_acc, st.bw_seen, st.prod_acc, st.co);
    total += cap_bytes(st.sketches, st.msk, st.qv, st.kmv, st.lst);
    total += cap_bytes(st.ss_counters, st.sets, st.set_elem_type);
    total += cap_bytes(st.occ_total, st.occ_ts, st.occ_te, st.occ_deltas);
    total += cap_bytes(st.dyn_fs, st.dyn_light, st.dyn_sketch);
    return total;
}

std::size_t agg_text_bytes(const AggState& st,
                           dstd::Span<const std::int64_t> groups) {
    std::size_t total = 0;
    for (const std::int64_t at : groups) {
        const auto g = static_cast<std::size_t>(at);
        for (std::size_t k = 0; k < st.nkeys; ++k)
            if (st.key_is_bytes[k])
                total += heap_bytes(st.skey_cols[k][g].capacity());
        for (std::size_t i = g * st.nf; st.has_fl && i < (g + 1) * st.nf; ++i)
            total += heap_bytes(st.fl_first_s[i].capacity()) +
                     heap_bytes(st.fl_last_s[i].capacity());
    }
    return total;
}

std::size_t agg_item_bytes(const AggState& st) {
    std::size_t total = 0;
    if (st.has_lst)
        for (const ListItems& items : st.lst) {
            total += cap_bytes(items);
            for (const auto& [by, repr] : items)
                total += heap_bytes(repr.capacity());
        }
    if (st.has_set)
        for (const AggState::StringSet& gset : st.sets) {
            total += gset.bucket_count() * sizeof(void*);
            for (const dstd::String& v : gset)
                total += HASH_NODE_BYTES + sizeof(dstd::String) +
                         heap_bytes(v.capacity());
        }
    return total;
}

std::size_t agg_approx_bytes(const AggState& st) {
    std::size_t total = agg_cell_bytes(st) + agg_item_bytes(st);
    for (std::size_t k = 0; k < st.nkeys; ++k)
        if (st.key_is_bytes[k])
            for (const dstd::String& v : st.skey_cols[k])
                total += heap_bytes(v.capacity());
    if (st.has_fl) {
        for (const dstd::String& v : st.fl_first_s)
            total += heap_bytes(v.capacity());
        for (const dstd::String& v : st.fl_last_s)
            total += heap_bytes(v.capacity());
    }
    if (st.has_sketch)
        for (const DDSketch& sk : st.sketches)
            total += sk.memory_usage() - sizeof(DDSketch);
    if (st.has_arg)
        for (const dstd::String& v : st.arg_repr)
            total += heap_bytes(v.capacity());
    if (st.has_qv)
        for (const dstd::Vector<double>& v : st.qv) total += cap_bytes(v);
    if (st.has_msk)
        for (const MergeSketch& sk : st.msk)
            total += sk.memory_usage() - sizeof(MergeSketch);
    if (st.has_kmv)
        for (const KmvMap& m : st.kmv)
            for (const auto& [h, v] : m)
                total += MAP_NODE_BYTES + sizeof(std::uint64_t) +
                         sizeof(dstd::String) + heap_bytes(v.capacity());
    if (st.has_ss)
        for (const SpaceSavingMap& m : st.ss_counters)
            for (const auto& [v, c] : m)
                total += MAP_NODE_BYTES + sizeof(dstd::String) +
                         sizeof(std::uint64_t) + heap_bytes(v.capacity());
    if (st.has_udaf) total += st.udaf_bytes();
    if (st.has_occ)
        for (const AggState::OccDeltas& d : st.occ_deltas)
            total += d.bucket_count() * sizeof(void*) +
                     d.size() * (HASH_NODE_BYTES + sizeof(std::uint64_t) +
                                 sizeof(std::int64_t));
    if (st.has_dyn) {
        total += st.dyn_names.capacity() * sizeof(dstd::String) +
                 st.dyn_domain.capacity() * sizeof(FieldStatDomain) +
                 st.dyn_ids.values().capacity() *
                     sizeof(dstd::Pair<dstd::String, std::uint32_t>) +
                 st.dyn_ids.bucket_count() * sizeof(std::uint32_t);
        for (const dstd::String& n : st.dyn_names)
            total += n.capacity() > SSO_CAPACITY ? n.capacity() + 1 : 0;
        for (const dstd::Vector<DynCell>& cells : st.dyn_fs)
            total += cells.capacity() * sizeof(DynCell);
        for (const DynLightCells& cells : st.dyn_light)
            total += cells.words.capacity() * sizeof(std::uint64_t) +
                     cells.carry.capacity() *
                         sizeof(dstd::Pair<std::uint32_t, std::int64_t>);
        if (st.dyn_has_sketch)
            for (const auto& cells : st.dyn_sketch) {
                total += cap_bytes(cells);
                for (const DynSketchCell& c : cells)
                    total += c.sketch.memory_usage() - sizeof(c.sketch);
            }
    }
    return total;
}

std::size_t agg_sketch_spill_bytes(const AggState& st) {
    std::size_t total = 0;
    auto count = [&](const DDSketch& sketch) {
        const auto bytes = sizeof(std::uint32_t) + sketch.serialized_size();
        const auto live = sketch.memory_usage();
        if (bytes > live) total += bytes - live;
    };
    for (const auto& sketch : st.sketches) count(sketch);
    for (const auto& sketch : st.msk) count(sketch);
    for (const auto& cells : st.dyn_sketch)
        for (const auto& cell : cells) count(cell.sketch);
    return total;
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

std::size_t agg_numeric_sketch_bytes(const AggState& st,
                                     dstd::Span<const Series* const> values,
                                     bool per_row) {
    if (!st.n_sketch) return 0;
    auto bound = [&](std::size_t field) -> std::size_t {
        const auto col = static_cast<std::size_t>(st.field_vc[field]);
        const auto* v = col < values.size() ? values[col] : nullptr;
        if (!v || !v->is_flat() ||
            value_domain(v->type()) != ValueDomain::Numeric)
            return DDSketch::MAX_HEAP_BYTES;
        double lo = std::numeric_limits<double>::infinity(), hi = 0;
        for (std::int64_t i = 0; i < v->length(); ++i) {
            if (v->is_null(i)) continue;
            const double x = read_f64(*v, i);
            if (x < 0 || !std::isfinite(x)) return DDSketch::MAX_HEAP_BYTES;
            if (x == 0) continue;
            lo = std::min(lo, x);
            hi = std::max(hi, x);
        }
        if (hi == 0) return 0;
        std::size_t rows_to_grow = DDSketch::INLINE_BINS + 1;
        if (per_row) {
            const auto slot = static_cast<std::size_t>(st.field_sketch[field]);
            for (auto i = slot; i < st.sketches.size(); i += st.n_sketch) {
                const auto& s = st.sketches[i];
                if (s.empty()) continue;
                if (s.store_bins() || s.count() >= DDSketch::INLINE_BINS)
                    return FULL_STORE_BYTES;
                rows_to_grow = std::min(
                    rows_to_grow, DDSketch::INLINE_BINS + 1 -
                                      static_cast<std::size_t>(s.count()));
                lo = std::min(lo, s.min());
                hi = std::max(hi, s.max());
            }
        }
        if (lo < std::numeric_limits<double>::min()) return FULL_STORE_BYTES;
        // Allow a neighbouring key at either edge for the SIMD logarithm.
        static const double LOG_GAMMA = DDSketch{}.log_gamma();
        const double first = std::ceil(std::log(lo) / LOG_GAMMA) - 1;
        const double last = std::ceil(std::log(hi) / LOG_GAMMA) + 1;
        if (per_row) {
            // Morsels can fold into the same group. Inside one common key
            // range a dense store needs at least INLINE_BINS + 1 rows.
            // An outlier can open a whole store on its own.
            constexpr int HALF = DDSketch::MAX_BINS / 2;
            if (first < -HALF || last >= HALF) return FULL_STORE_BYTES;
            return (FULL_STORE_BYTES + rows_to_grow - 1) / rows_to_grow;
        }
        // The whole column bounds every group. A store doubles its
        // capacity only when the new span needs it.
        const auto width = static_cast<std::size_t>(last - first + 1);
        const auto bins = std::min<std::size_t>(2 * width, DDSketch::MAX_BINS);
        return memory::detail::page_small_block_bytes(
            bins * sizeof(std::uint32_t), alignof(std::uint32_t));
    };
    std::size_t bytes = 0;
    for (std::size_t field = 0; field < st.field_sketch.size(); ++field)
        if (st.field_sketch[field] >= 0)
            bytes = dstd::bits::add_sat(bytes, bound(field));
    return bytes;
}

std::size_t agg_group_object_bytes(dstd::Span<const AggSpec> specs) {
    AggStatePtr st = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    return (st->n_sketch + st->n_msk) * sizeof(DDSketch) +
           st->n_qv * sizeof(dstd::Vector<double>) +
           st->n_kmv * sizeof(KmvMap) + st->n_lst * sizeof(ListItems) +
           st->n_ss * sizeof(SpaceSavingMap) +
           st->n_set * sizeof(AggState::StringSet) +
           st->n_occ * sizeof(AggState::OccDeltas);
}

std::size_t agg_full_sketch_bytes(dstd::Span<const AggSpec> specs,
                                  dstd::Span<const Series* const> values) {
    AggStatePtr st = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    std::size_t bytes = agg_numeric_sketch_bytes(*st, values, false);
    dstd::String scratch;
    for (const auto col : st->msk_val_col) {
        const auto at = static_cast<std::size_t>(col);
        const Series* v = at < values.size() ? values[at] : nullptr;
        bool has_negative =
            !v || !v->is_flat() ||
            (v->type() != TypeId::String && v->type() != TypeId::LargeString);
        if (!has_negative)
            for (std::int64_t i = 0; i < v->length(); ++i)
                if (!v->is_null(i) && DDSketch::may_have_negative_bins(
                                          v->string_at(i), scratch)) {
                    has_negative = true;
                    break;
                }
        bytes += has_negative ? DDSketch::MAX_HEAP_BYTES : FULL_STORE_BYTES;
    }
    return bytes;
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

}  // namespace

std::size_t agg_empty_bytes(dstd::Span<const AggSpec> specs) {
    AggStatePtr st = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    return sizeof(AggState) + agg_approx_bytes(*st) +
           udaf_spec_bytes(*st, false);
}

std::size_t agg_udaf_group_bytes(dstd::Span<const AggSpec> specs) {
    AggStatePtr st = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    return udaf_spec_bytes(*st, true);
}

std::size_t agg_group_bytes(dstd::Span<const AggSpec> specs) {
    // A state of the specs with one group, less the same state with none.
    AggStatePtr st = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    const std::size_t none = agg_approx_bytes(*st);
    st->grow_group();
    return agg_approx_bytes(*st) - std::min(none, agg_approx_bytes(*st)) +
           udaf_spec_bytes(*st, true);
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

dstd::Vector<dstd::Vector<std::int64_t>> agg_split_groups(const AggState& st,
                                                          std::size_t parts,
                                                          int salt) {
    if (parts == 0) dstd::fatal("agg_split_groups: parts must be > 0");
    dstd::Vector<dstd::Vector<std::int64_t>> out(parts);
    const std::int64_t groups = agg_group_count(st);
    for (std::int64_t g = 0; g < groups; ++g) {
        std::size_t h = 0;
        for (std::size_t k = 0; k < st.nkeys; ++k) {
            std::size_t cell = dftracer::utils::dstd::hash::GOLDEN_RATIO;
            if (!st.nkey_cols[k][static_cast<std::size_t>(g)])
                cell = hash_key_cell(st, k, static_cast<std::size_t>(g));
            dftracer::utils::dstd::hash_combine(h, cell);
        }
        out[dftracer::utils::dstd::hash::partition_of(
                static_cast<std::uint64_t>(h), parts, salt)]
            .push_back(g);
    }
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
