// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/hash/partition.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <bit>
#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>

namespace dftracer::utils::dataframe {

std::int64_t agg_group_count(const AggState& st) { return st.ngroups(); }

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

std::size_t agg_approx_bytes(const AggState& st) {
    std::size_t total = 0;
    for (std::size_t k = 0; k < st.nkeys; ++k) {
        if (st.key_is_bytes[k]) {
            total += st.skey_cols[k].capacity() * sizeof(dstd::String);
            for (const dstd::String& v : st.skey_cols[k])
                total += v.capacity() > SSO_CAPACITY ? v.capacity() : 0;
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
    total += st.counts.capacity() * sizeof(std::uint64_t);
    total += st.fstats.capacity() * sizeof(FieldStat);
    total += st.light.capacity() * sizeof(std::uint64_t);
    total += st.light_comp.capacity() * sizeof(double);
    if (st.has_fl) {
        total +=
            (st.fl_first.size() + st.fl_last.size()) * sizeof(std::uint64_t);
        total += (st.fl_first_idx.size() + st.fl_last_idx.size()) *
                 sizeof(std::int64_t);
        for (const dstd::String& v : st.fl_first_s) total += v.size();
        for (const dstd::String& v : st.fl_last_s) total += v.size();
    }
    if (st.has_sketch)
        for (const DDSketch& sk : st.sketches)
            total += sk.bins().size() * 24 + 64;
    if (st.has_arg) {
        total += st.arg_by.size() * sizeof(double) + st.arg_has.size();
        for (const dstd::String& v : st.arg_repr) total += v.size();
    }
    if (st.has_bitor) total += st.bitor_acc.size() * sizeof(std::uint64_t);
    if (st.has_bw)
        total += st.bw_acc.size() * sizeof(std::uint64_t) + st.bw_seen.size();
    if (st.has_prod) total += st.prod_acc.size() * sizeof(double);
    if (st.has_qv)
        for (const dstd::Vector<double>& v : st.qv)
            total += v.capacity() * sizeof(double) + sizeof(v);
    if (st.has_msk)
        for (const MergeSketch& sk : st.msk)
            total += sk.bins().size() * 24 + 64;
    if (st.has_kmv)
        for (const KmvMap& m : st.kmv)
            for (const auto& [h, v] : m)
                total += sizeof(std::uint64_t) + v.size() + 48;
    if (st.has_lst)
        for (const ListItems& items : st.lst)
            for (const auto& [by, repr] : items)
                total += sizeof(double) + repr.size() + sizeof(dstd::String);
    if (st.has_ss)
        for (const SpaceSavingMap& m : st.ss_counters)
            for (const auto& [v, c] : m)
                total += v.size() + sizeof(std::uint64_t) + 48;
    if (st.has_co) total += st.co.size() * sizeof(CoStat);
    if (st.has_udaf) total += st.udaf_bytes();
    if (st.has_set)
        for (const AggState::StringSet& gset : st.sets)
            for (const dstd::String& v : gset) total += v.size() + 32;
    if (st.has_occ) {
        total += (st.occ_total.size() + st.occ_ts.size() + st.occ_te.size()) *
                 sizeof(std::uint64_t);
        for (const AggState::OccDeltas& d : st.occ_deltas)
            total += d.size() * (sizeof(std::uint64_t) + sizeof(std::int64_t));
    }
    if (st.has_dyn) {
        total += st.dyn_names.capacity() * sizeof(dstd::String) +
                 st.dyn_domain.capacity() * sizeof(FieldStatDomain) +
                 st.dyn_ids.values().capacity() *
                     sizeof(dstd::Pair<dstd::String, std::uint32_t>) +
                 st.dyn_ids.bucket_count() * sizeof(std::uint32_t);
        for (const dstd::String& n : st.dyn_names)
            total += n.capacity() > SSO_CAPACITY ? n.capacity() + 1 : 0;
        total += st.dyn_fs.capacity() * sizeof(dstd::Vector<DynCell>);
        for (const dstd::Vector<DynCell>& cells : st.dyn_fs)
            total += cells.capacity() * sizeof(DynCell);
        total += st.dyn_light.capacity() * sizeof(DynLightCells);
        for (const DynLightCells& cells : st.dyn_light)
            total += cells.words.capacity() * sizeof(std::uint64_t) +
                     cells.carry.capacity() *
                         sizeof(dstd::Pair<std::uint32_t, std::int64_t>);
        if (st.dyn_has_sketch) {
            total +=
                st.dyn_sketch.capacity() * sizeof(dstd::Vector<DynSketchCell>);
            for (const dstd::Vector<DynSketchCell>& cells : st.dyn_sketch)
                for (const DynSketchCell& c : cells)
                    total += sizeof(DynSketchCell) +
                             c.sketch.bins().size() * 24 + 64;
        }
    }
    return total;
}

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
                cell = st.key_is_bytes[k]
                           ? dstd::Hash<dstd::StringView>{}(
                                 st.skey_cols[k][static_cast<std::size_t>(g)])
                           : dstd::Hash<std::int64_t>{}(
                                 st.ikey_cols[k][static_cast<std::size_t>(g)]);
            dftracer::utils::dstd::hash_combine(h, cell);
        }
        out[dftracer::utils::dstd::hash::partition_of(
                static_cast<std::uint64_t>(h), parts, salt)]
            .push_back(g);
    }
    return out;
}

DataType set_union_element_type(TypeId t) {
    switch (t) {
        case TypeId::String:
        case TypeId::Bool:
            return scalar(t);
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
            if (param != 0.0)
                return list_of(set_union_element_type(value_type));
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
            const std::int64_t x = a.ikey_cols[k][static_cast<std::size_t>(ga)];
            const std::int64_t y = b.ikey_cols[k][static_cast<std::size_t>(gb)];
            if (x != y) return x < y ? -1 : 1;
        }
    }
    return 0;
}

}  // namespace dftracer::utils::dataframe
