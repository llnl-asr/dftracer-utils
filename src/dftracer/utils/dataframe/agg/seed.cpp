// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <numeric>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {
// Reorders `v` (blocks of `stride` elements per group) into `perm` order, in
// place: `heads` holds one group of each cycle of `perm` that moves.
template <class Vec>
void permute_blocks(Vec& v, dstd::Span<const std::int64_t> perm,
                    dstd::Span<const std::int64_t> heads, std::size_t stride) {
    if (stride == 0 || v.empty()) return;
    parallel_for(static_cast<std::int64_t>(heads.size()), 8192,
                 [&](std::int64_t hb, std::int64_t he) {
                     Vec carried(stride);
                     for (std::int64_t i = hb; i < he; ++i) {
                         const auto h = static_cast<std::size_t>(heads[i]);
                         for (std::size_t j = 0; j < stride; ++j)
                             carried[j] = std::move(v[h * stride + j]);
                         std::size_t g = h;
                         for (;;) {
                             const auto src = static_cast<std::size_t>(perm[g]);
                             if (src == h) break;
                             for (std::size_t j = 0; j < stride; ++j)
                                 v[g * stride + j] =
                                     std::move(v[src * stride + j]);
                             g = src;
                         }
                         for (std::size_t j = 0; j < stride; ++j)
                             v[g * stride + j] = std::move(carried[j]);
                     }
                 });
}

// dst[o * stride + j] = src[g * stride + j] for the `stride` cells of a group.
template <class Vec>
void copy_group(Vec& dst, const Vec& src, std::size_t stride, std::size_t o,
                std::size_t g) {
    for (std::size_t j = 0; j < stride; ++j)
        dst[o * stride + j] = src[g * stride + j];
}

}  // namespace

dstd::Result<Scratch<std::int64_t>> iota_to(std::size_t n) {
    DFTRACER_UTILS_TRY(Scratch<std::int64_t> v,
                       Scratch<std::int64_t>::try_make(n));
    std::iota(v.data(), v.data() + n, std::int64_t{0});
    return v;
}

dstd::Result<Scratch<std::int64_t>> groups_of(const AggState& st) {
    return iota_to(static_cast<std::size_t>(st.ngroups()));
}

dstd::Result<void> agg_sort_groups(AggState& st) {
    const memory::detail::GrantedScope granted;
    DFTRACER_UTILS_TRY_VOID(agg_check(st));
    if (st.ngroups() <= 1) return {};
    DFTRACER_UTILS_TRY(Scratch<std::int64_t> perm, groups_of(st));
    std::sort(perm.data(), perm.data() + perm.size(),
              [&](std::int64_t x, std::int64_t y) {
                  return agg_key_cmp(st, x, st, y) < 0;
              });
    return agg_permute_groups(st, perm);
}

// One row per group of optional state members: the flag that guards them,
// the stride they share and the members themselves. The permute path and the
// copy path both spell their work from this list, so a member is added here
// once.
#define DFTRACER_UTILS_AGG_FIXED_ROWS(R)                                    \
    R(has_fl, nf, &AggState::fl_first, &AggState::fl_last,                  \
      &AggState::fl_first_s, &AggState::fl_last_s, &AggState::fl_first_idx, \
      &AggState::fl_last_idx)                                               \
    R(has_arg, n_arg, &AggState::arg_by, &AggState::arg_has,                \
      &AggState::arg_row)                                                   \
    R(has_arg, n_arg_repr, &AggState::arg_repr)                             \
    R(has_apos, n_apos, &AggState::apos_bits, &AggState::apos_rank,         \
      &AggState::apos_dom)                                                  \
    R(has_bw, n_bw, &AggState::bw_acc, &AggState::bw_seen)                  \
    R(has_sketch, n_sketch, &AggState::sketches)                            \
    R(has_bitor, n_bitor, &AggState::bitor_acc)                             \
    R(has_prod, n_prod, &AggState::prod_acc)                                \
    R(has_msk, n_msk, &AggState::msk)                                       \
    R(has_kmv, n_kmv, &AggState::kmv)                                       \
    R(has_ss, n_ss, &AggState::ss_counters)                                 \
    R(has_co, n_co, &AggState::co)                                          \
    R(has_occ, n_occ, &AggState::occ_total, &AggState::occ_ts,              \
      &AggState::occ_te)
// The same and the members with growing slots.
#define DFTRACER_UTILS_AGG_MEMBER_ROWS(R) \
    DFTRACER_UTILS_AGG_FIXED_ROWS(R)      \
    R(has_qv, n_qv, &AggState::qv)        \
    R(has_lst, n_lst, &AggState::lst)     \
    R(has_set, n_set, &AggState::sets)    \
    R(has_occ, n_occ, &AggState::occ_deltas)

// Moves the blocks of `stride` cells of every member to the order of `perm`.
template <class... Vs>
void permute_members(AggState& st, dstd::Span<const std::int64_t> perm,
                     dstd::Span<const std::int64_t> heads, std::size_t stride,
                     Vs AggState::*... members) {
    (permute_blocks(st.*members, perm, heads, stride), ...);
}

// Copies the `stride` cells of every member of group `g` to group `o`.
template <class... Vs>
void copy_members(AggState& dst, const AggState& src, std::size_t stride,
                  std::size_t o, std::size_t g, Vs AggState::*... members) {
    (copy_group(dst.*members, src.*members, stride, o, g), ...);
}

dstd::Result<void> agg_permute_groups(AggState& st,
                                      dstd::Span<const std::int64_t> perm) {
    st.changed();
    const std::int64_t ng = st.ngroups();
    const auto groups = static_cast<std::size_t>(ng);
    dstd::RawBuffer<std::int64_t> heads;
    // A cycle that moves has two groups at least.
    DFTRACER_UTILS_TRY_VOID(heads.try_reserve(groups / 2));
    DFTRACER_UTILS_TRY(Scratch<std::int64_t> at,
                       Scratch<std::int64_t>::try_make(groups));
    dstd::Vector<std::int64_t> next;
    DFTRACER_UTILS_TRY_VOID(dstd::try_reserve(next, groups));
    {
        DFTRACER_UTILS_TRY(Scratch<bool> seen,
                           Scratch<bool>::try_make(groups, false));
        for (std::int64_t g = 0; g < ng; ++g) {
            if (seen[static_cast<std::size_t>(g)]) continue;
            std::int64_t to = g;
            do {
                seen[static_cast<std::size_t>(to)] = true;
                to = perm[static_cast<std::size_t>(to)];
            } while (to != g);
            if (perm[static_cast<std::size_t>(g)] != g) heads.push_back(g);
        }
    }
    DFTRACER_UTILS_TRY(AggState::UdafTables tables, st.udaf_permuted(perm));
    st.udaf_take(std::move(tables));
    for (std::size_t k = 0; k < st.nkeys; ++k) {
        if (st.key_is_bytes[k])
            permute_blocks(st.skey_cols[k], perm, heads, 1);
        else
            permute_blocks(st.ikey_cols[k], perm, heads, 1);
        permute_blocks(st.nkey_cols[k], perm, heads, 1);
    }
    permute_blocks(st.counts, perm, heads, 1);
    if (agg_first_rows_known(st))
        permute_blocks(st.group_first_row, perm, heads, 1);
    permute_blocks(st.fstats, perm, heads, st.nf);
    permute_blocks(st.light, perm, heads, st.light_stride);
#define DFTRACER_UTILS_PERMUTE_ROW(flag, stride, ...) \
    if (st.flag) permute_members(st, perm, heads, st.stride, __VA_ARGS__);
    DFTRACER_UTILS_AGG_MEMBER_ROWS(DFTRACER_UTILS_PERMUTE_ROW)
#undef DFTRACER_UTILS_PERMUTE_ROW
    if (st.has_dyn) {
        if (st.dyn_light_on)
            permute_blocks(st.dyn_light, perm, heads, 1);
        else
            permute_blocks(st.dyn_fs, perm, heads, 1);
        if (st.dyn_has_sketch) permute_blocks(st.dyn_sketch, perm, heads, 1);
    }
    // The caches in front of key_buckets go; the hash chains keep their
    // members, renumbered.
    st.direct_refused = AggState::NO_DIRECT;
    st.direct_groups.clear();
    st.fast_refused = true;
    st.fast_slots.clear();
    st.fast_words.clear();
    st.fast_hash.clear();
    for (std::size_t i = 0; i < groups; ++i)
        at[static_cast<std::size_t>(perm[i])] = static_cast<std::int64_t>(i);
    auto renumber = [&](std::int64_t g) {
        return g < 0 ? g : at[static_cast<std::size_t>(g)];
    };
    if (!st.light_carry.empty()) {
        dstd::HashMap<std::size_t, std::int64_t> carried;
        for (const auto& [slot, wraps] : st.light_carry)
            carried[static_cast<std::size_t>(at[slot / st.nf]) * st.nf +
                    slot % st.nf] = wraps;
        st.light_carry.swap(carried);
    }
    for (auto& [h, g] : st.key_buckets) g = renumber(g);
    for (std::size_t i = 0; i < groups; ++i)
        next.push_back(
            renumber(st.next_in_bucket[static_cast<std::size_t>(perm[i])]));
    st.next_in_bucket.swap(next);
    st.group_room = 0;
    return {};
}

namespace {

// A state with the specs, names and forms of `st` and no group.
AggStatePtr empty_like(const AggState& st) {
    AggStatePtr out(new AggState());
    out->specs = st.specs;
    out->dyn_specs = st.dyn_specs;
    // The name table comes along, so a copied cell keeps its group's id.
    out->dyn_names = st.dyn_names;
    out->dyn_ids = st.dyn_ids;
    out->dyn_domain = st.dyn_domain;
    out->dyn_type = st.dyn_type;
    out->init_layout();
    out->dyn_light_on = st.dyn_light_on;
    out->adopt_keys(st);
    out->adopt_forms(st);
    // The global group of no key can be there before the first batch.
    out->inited = st.inited || st.ngroups() != 0;
    return out;
}

// Gives `out`, which holds no group, the light form of `st`.
void adopt_light(AggState& out, const AggState& st) {
    if (!st.light_on) return;
    out.init_light();
    out.light_on = true;
    out.light_top = st.light_top;
}

// Moves the first `cells` cells of `from` to `to`. An array that held many more
// groups gives its memory back when there is room for the copy.
template <class Vec>
dstd::Result<void> move_front(Vec& to, Vec& from, std::size_t cells) {
    DFTRACER_UTILS_TRY_VOID(dstd::try_reserve(to, cells));
    const auto end = from.begin() + static_cast<std::ptrdiff_t>(cells);
    to.assign(std::make_move_iterator(from.begin()),
              std::make_move_iterator(end));
    from.erase(from.begin(), end);
    if (from.size() < from.capacity() / 4) {
        Vec tight(from.get_allocator());
        if (!dstd::try_reserve(tight, from.size())) return {};
        tight.assign(std::make_move_iterator(from.begin()),
                     std::make_move_iterator(from.end()));
        from.swap(tight);
    }
    return {};
}

template <class... Vs>
dstd::Result<void> move_front_members(AggState& to, AggState& from,
                                      std::size_t cells,
                                      Vs AggState::*... members) {
    dstd::Result<void> done;
    (void)((done = move_front(to.*members, from.*members, cells)).has_value() &&
           ...);
    return done;
}

// Appends a group to `out` with the key of group `g` and empty cells.
void add_group_like(AggState& out, const AggState& st, std::size_t g) {
    for (std::size_t k = 0; k < st.nkeys; ++k) {
        if (st.key_is_bytes[k])
            out.skey_cols[k].push_back(st.skey_cols[k][g]);
        else
            out.ikey_cols[k].push_back(st.ikey_cols[k][g]);
        out.nkey_cols[k].push_back(st.nkey_cols[k][g]);
    }
    out.grow_group();
}

// Copies the cells of group `g` to group `o`, but for the growing slots and the
// UDAF states.
void copy_cells(AggState& out, const AggState& st, std::size_t o,
                std::size_t g) {
    out.counts[o] = st.counts[g];
    if (st.light_on) {
        copy_group(out.light, st.light, st.light_stride, o, g);
        for (std::size_t f = 0; f < st.nf && !st.light_carry.empty(); ++f)
            if (const auto it = st.light_carry.find(g * st.nf + f);
                it != st.light_carry.end())
                out.light_carry[o * st.nf + f] = it->second;
    } else {
        copy_group(out.fstats, st.fstats, st.nf, o, g);
    }
#define DFTRACER_UTILS_COPY_ROW(flag, stride, ...) \
    if (st.flag) copy_members(out, st, st.stride, o, g, __VA_ARGS__);
    DFTRACER_UTILS_AGG_FIXED_ROWS(DFTRACER_UTILS_COPY_ROW)
#undef DFTRACER_UTILS_COPY_ROW
    for (std::size_t i = 0; i < st.n_lst; ++i)
        if (st.lst_k[i] != 0)
            out.lst[o * st.n_lst + i] = st.lst[g * st.n_lst + i];
    if (st.has_dyn) {
        if (st.dyn_light_on)
            out.dyn_light[o] = st.dyn_light[g];
        else
            out.dyn_fs[o] = st.dyn_fs[g];
        if (st.dyn_has_sketch) out.dyn_sketch[o] = st.dyn_sketch[g];
    }
}

}  // namespace

dstd::Result<AggStatePtr> agg_extract_groups(
    const AggState& st, dstd::Span<const std::int64_t> groups) {
    const memory::detail::GrantedScope granted;
    DFTRACER_UTILS_TRY_VOID(agg_check(st));
    AggStatePtr out = empty_like(st);
    adopt_light(*out, st);
    std::size_t room = std::numeric_limits<std::size_t>::max();
    DFTRACER_UTILS_TRY_VOID(out->reserve_slots(groups.size(), true, room));
    for (std::size_t o = 0; o < groups.size(); ++o) {
        const auto g = static_cast<std::size_t>(groups[o]);
        add_group_like(*out, st, g);
        copy_cells(*out, st, o, g);
        agg_each_growing(
            st, [&](auto cells, std::size_t stride, std::size_t i) {
                ((*out).*cells)[o * stride + i] = (st.*cells)[g * stride + i];
            });
    }
    if (!st.has_udaf) return out;
    DFTRACER_UTILS_TRY(const Scratch<std::int64_t> all, groups_of(*out));
    DFTRACER_UTILS_TRY_VOID(out->udaf_combine(st, all, groups));
    return out;
}

namespace {

// Moves the first `n` groups to `out`, which has the forms of `st` and their
// UDAF states. An error leaves some arrays moved.
dstd::Result<void> move_front_groups(AggState& out, AggState& st,
                                     std::size_t n) {
    const auto groups = static_cast<std::size_t>(st.ngroups());
    for (std::size_t k = 0; k < st.nkeys; ++k) {
        if (st.key_is_bytes[k])
            DFTRACER_UTILS_TRY_VOID(
                move_front(out.skey_cols[k], st.skey_cols[k], n));
        else
            DFTRACER_UTILS_TRY_VOID(
                move_front(out.ikey_cols[k], st.ikey_cols[k], n));
        DFTRACER_UTILS_TRY_VOID(
            move_front(out.nkey_cols[k], st.nkey_cols[k], n));
    }
    if (agg_first_rows_known(st))
        DFTRACER_UTILS_TRY_VOID(
            move_front(out.group_first_row, st.group_first_row, n));
    DFTRACER_UTILS_TRY_VOID(move_front(out.counts, st.counts, n));
    if (st.light_on)
        DFTRACER_UTILS_TRY_VOID(
            move_front(out.light, st.light, n * st.light_stride));
    else
        DFTRACER_UTILS_TRY_VOID(move_front(out.fstats, st.fstats, n * st.nf));
    if (!st.light_carry.empty()) {
        dstd::HashMap<std::size_t, std::int64_t> left;
        for (const auto& [slot, wraps] : st.light_carry) {
            if (slot < n * st.nf)
                out.light_carry[slot] = wraps;
            else
                left[slot - n * st.nf] = wraps;
        }
        st.light_carry.swap(left);
    }
#define DFTRACER_UTILS_MOVE_ROW(flag, stride, ...) \
    if (st.flag)                                   \
        DFTRACER_UTILS_TRY_VOID(                   \
            move_front_members(out, st, n* st.stride, __VA_ARGS__));
    DFTRACER_UTILS_AGG_MEMBER_ROWS(DFTRACER_UTILS_MOVE_ROW)
#undef DFTRACER_UTILS_MOVE_ROW
#undef DFTRACER_UTILS_AGG_MEMBER_ROWS
#undef DFTRACER_UTILS_AGG_FIXED_ROWS
    if (st.has_dyn) {
        if (st.dyn_light_on)
            DFTRACER_UTILS_TRY_VOID(move_front(out.dyn_light, st.dyn_light, n));
        else
            DFTRACER_UTILS_TRY_VOID(move_front(out.dyn_fs, st.dyn_fs, n));
        if (st.dyn_has_sketch)
            DFTRACER_UTILS_TRY_VOID(
                move_front(out.dyn_sketch, st.dyn_sketch, n));
    }
    // The groups left have new numbers, so the index over them is made again.
    if (st.counts.size() < groups / 4) {
        st.key_buckets = {};
        dstd::Vector<std::int64_t>().swap(st.next_in_bucket);
        dstd::Vector<std::int64_t>().swap(st.direct_groups);
    }
    DFTRACER_UTILS_TRY_VOID(
        st.reserve_index(static_cast<std::size_t>(st.ngroups())));
    st.rebuild_key_buckets();
    st.direct_refused = 0;
    st.fast_refused = true;
    st.fast_slots.clear();
    st.fast_words.clear();
    st.fast_hash.clear();
    return {};
}

}  // namespace

dstd::Result<AggStatePtr> agg_take_front(AggState& st, std::size_t n) {
    const memory::detail::GrantedScope granted;
    DFTRACER_UTILS_TRY_VOID(agg_check(st));
    st.changed();
    AggStatePtr out = empty_like(st);
    adopt_light(*out, st);
    if (st.has_udaf) {
        // A UDAF state moves by a combine only, which reads both counts.
        DFTRACER_UTILS_TRY_VOID(dstd::try_reserve(out->counts, n));
        out->counts.assign(n, 0);
        DFTRACER_UTILS_TRY(const Scratch<std::int64_t> all,
                           iota_to(static_cast<std::size_t>(st.ngroups())));
        const auto rows = dstd::Span<const std::int64_t>(all);
        DFTRACER_UTILS_TRY_VOID(
            out->udaf_combine(st, rows.first(n), rows.first(n)));
        DFTRACER_UTILS_TRY(AggState::UdafTables rest,
                           st.udaf_permuted(rows.subspan(n)));
        st.udaf_take(std::move(rest));
    }
    DFTRACER_UTILS_TRY_VOID(st.ended(move_front_groups(*out, st, n)));
    return out;
}

dstd::Result<AggStatePtr> agg_extract_group(const AggState& st,
                                            std::int64_t g) {
    return agg_extract_groups(st, dstd::Span<const std::int64_t>(&g, 1));
}

namespace {

// Gives the empty `to` the items [begin, end) of `from`.
template <class Cell>
dstd::Result<void> copy_items(Cell& to, const Cell& from, std::size_t begin,
                              std::size_t end) {
    DFTRACER_UTILS_TRY_VOID(dstd::try_reserve(to, end - begin));
    const auto* items = agg_items_of(from).data();
    if constexpr (requires { to.bucket_count(); })
        to.insert(items + begin, items + end);
    else
        to.assign(items + begin, items + end);
    return {};
}

}  // namespace

dstd::Result<AggStatePtr> agg_extract_slice(const AggState& st, std::int64_t g,
                                            std::size_t slot, std::size_t begin,
                                            std::size_t end, bool rest) {
    const memory::detail::GrantedScope granted;
    DFTRACER_UTILS_TRY_VOID(agg_check(st));
    const auto gi = static_cast<std::size_t>(g);
    AggStatePtr out = empty_like(st);
    adopt_light(*out, st);
    add_group_like(*out, st, gi);
    dstd::Result<void> copied;
    std::size_t at = 0;
    agg_each_growing(st, [&](auto cells, std::size_t stride, std::size_t i) {
        if (at++ == slot)
            copied = copy_items(((*out).*cells)[i],
                                (st.*cells)[gi * stride + i], begin, end);
    });
    DFTRACER_UTILS_TRY_VOID(copied);
    if (!rest) return out;
    copy_cells(*out, st, 0, gi);
    constexpr std::int64_t FIRST[] = {0};
    DFTRACER_UTILS_TRY_VOID(
        out->udaf_combine(st, FIRST, dstd::Span<const std::int64_t>(&g, 1)));
    return out;
}

// The seed path rebuilds a group only from a FieldStat + optional DDSketch;
// First/Last, the extremum/list/sketch ops, SetUnion, the co-moments and
// occupancy keep no such state. No default: -Wswitch keeps this complete.
static bool agg_op_seedable(AggOp op) {
    switch (op) {
        case AggOp::Count:
        case AggOp::Sum:
        case AggOp::Min:
        case AggOp::Max:
        case AggOp::Mean:
        case AggOp::Var:
        case AggOp::Std:
        case AggOp::Skew:
        case AggOp::Kurt:
        case AggOp::SkewUnbiased:
        case AggOp::KurtUnbiased:
        case AggOp::Pct:
        case AggOp::Hist:
        case AggOp::SumSq:
        case AggOp::CountValid:
            return true;
        case AggOp::First:
        case AggOp::Last:
        case AggOp::ArgMax:
        case AggOp::ArgMin:
        case AggOp::ArgMaxPos:
        case AggOp::ArgMinPos:
        case AggOp::SetUnion:
        case AggOp::BitwiseAnd:
        case AggOp::BitwiseOr:
        case AggOp::BitwiseXor:
        case AggOp::BitOr:
        case AggOp::Distinct:
        case AggOp::ListSorted:
        case AggOp::TopK:
        case AggOp::BottomK:
        case AggOp::ApproxTopK:
        case AggOp::Sample:
        case AggOp::Corr:
        case AggOp::CovarPop:
        case AggOp::CovarSamp:
        case AggOp::RegrSlope:
        case AggOp::RegrIntercept:
        case AggOp::RegrR2:
        case AggOp::Busy:
        case AggOp::Concurrency:
        case AggOp::Utilization:
        case AggOp::Active:
        case AggOp::Prod:
        case AggOp::Quantile:
        case AggOp::SketchQuantile:
        case AggOp::Udaf:
            return false;
    }
    return false;
}

void agg_seed_begin(AggState& st, std::size_t nkeys) {
    st.nkeys = nkeys;
    st.key_is_bytes.assign(nkeys, 1);
    st.key_domain.assign(nkeys, FieldStatDomain::I64);
    st.key_type.assign(nkeys, TypeId::Int64);
    st.key_json.assign(nkeys, 0);
    st.key_time_unit.assign(nkeys, TimeUnit::Micro);
    st.key_timezone.assign(nkeys, dstd::String());
    st.key_byte_width.assign(nkeys, 0);
    st.key_decimal_precision.assign(nkeys, 0);
    st.key_decimal_scale.assign(nkeys, 0);
    st.clear_keys();
    st.field_domain.assign(st.nf, FieldStatDomain::F64);
    st.field_is_str.assign(st.nf, 0);
    st.inited = true;
}

dstd::Result<void> agg_seed_group(AggState& st,
                                  dstd::Span<const dstd::String> str_keys,
                                  dstd::Span<const std::uint8_t> null_keys,
                                  std::uint64_t count,
                                  dstd::Span<const AggSeedValue> values) {
    const memory::detail::GrantedScope granted;
    DFTRACER_UTILS_TRY_VOID(agg_check(st));
    st.changed();
    if (!st.inited) agg_seed_begin(st, str_keys.size());
    for (const AggSpec& sp : st.specs)
        if (!agg_op_seedable(sp.op))
            dstd::fatal(
                "agg_seed_group: an aggregate op has no FieldStat/sketch seed "
                "representation (First/Last, the extremum/list/sketch ops, "
                "SetUnion, the co-moments, occupancy, Udaf)");
    const std::int64_t g = st.find_or_add_group(
        [](std::size_t) -> std::int64_t { return 0; },
        [&](std::size_t k) -> dstd::StringView { return str_keys[k]; },
        [&](std::size_t k) { return k < null_keys.size() && null_keys[k]; });
    if (g < 0) return st.group_refused();
    st.counts[static_cast<std::size_t>(g)] += count;
    for (const AggSeedValue& v : values) {
        int fj = -1;
        for (std::size_t f = 0; f < st.nf; ++f)
            if (st.field_vc[f] == v.value_col) {
                fj = static_cast<int>(f);
                break;
            }
        if (fj < 0) continue;
        if (v.stat.n == 0)
            st.field_domain[static_cast<std::size_t>(fj)] = v.stat.domain;
        st.fstats[static_cast<std::size_t>(g) * st.nf +
                  static_cast<std::size_t>(fj)]
            .merge(v.stat);
        if (v.sketch && st.has_sketch) {
            const int sk = st.field_sketch[static_cast<std::size_t>(fj)];
            if (sk >= 0)
                st.sketches[static_cast<std::size_t>(g) * st.n_sketch +
                            static_cast<std::size_t>(sk)]
                    .merge(*v.sketch);
        }
    }
    return {};
}

void agg_seed_finalize(AggState& st) {
    AggState* const one[] = {&st};
    agg_seed_finalize(one);
}

void agg_seed_finalize(dstd::Span<AggState* const> states) {
    agg_seed_finalize(states, {});
}

void agg_seed_finalize(dstd::Span<AggState* const> states,
                       dstd::Span<const AggSeedDomain> other) {
    for (AggState* st : states) st->inited = true;
    const std::size_t nf = states.empty() ? 0 : states[0]->nf;
    for (std::size_t fj = 0; fj < nf; ++fj) {
        // As one column of all the values: a group with no value has no part in
        // the domain, and int64 meets uint64 as uint64 while none is negative.
        AggSeedDomain seen;
        if (!other.empty())
            seen = other[static_cast<std::size_t>(states[0]->field_vc[fj])];
        const auto each = [&](auto&& fn) {
            for (AggState* st : states)
                for (std::size_t at = fj; at < st->fstats.size(); at += nf)
                    if (st->fstats[at].n > 0) fn(st->fstats[at]);
        };
        each([&](const FieldStat& f) { seen.add(f); });
        FieldStatDomain dom =
            seen.has_f64 || (seen.has_u64 && seen.has_negative)
                ? FieldStatDomain::F64
            : seen.has_u64 ? FieldStatDomain::U64
                           : FieldStatDomain::I64;
        if (!seen.has_i64 && !seen.has_u64 && !seen.has_f64) {
            dom = other.empty() ? states[0]->field_domain[fj] : seen.empty;
            for (const AggState* st : states)
                if (st->ngroups() > 0) dom = st->field_domain[fj];
        }
        if (seen.has_i64 && dom == FieldStatDomain::U64)
            each([](FieldStat& f) { f.to_unsigned(); });
        for (AggState* st : states) st->field_domain[fj] = dom;
    }
}

}  // namespace dftracer::utils::dataframe
