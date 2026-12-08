// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_AGG_LOWER_H
#define DFTRACER_UTILS_DATAFRAME_AGG_LOWER_H

#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe {

/// Whether `specs` hold a UDAF that must not run on two threads at once (one
/// without DFTU_AGG_PARALLEL_SAFE, or one that is not registered): no callback
/// of it, bind and deserialize included. A parallel driver then leaves every
/// state of those specs to one thread at a time.
bool agg_specs_serial(dstd::Span<const AggSpec> specs);

/// The key a resolver dedups a value column by. A column read both as a
/// number and as its raw value takes two slots, so a Decimal one is cast to
/// Float64 for the number ops only.
inline dstd::String agg_value_key(dstd::StringView name, bool raw) {
    dstd::String key;
    key.reserve(name.size() + 1);
    key.push_back(raw ? 'r' : 'n');
    key.append(name.data(), name.size());
    return key;
}

/// The engine spec of `a`. `resolve(name, raw)` maps a column name to its
/// index among the value columns the engine reads (`raw` when the op reads the
/// value itself, see @ref agg_value_key), and returns that index or a Result of
/// it;
/// the lowering fails only with the error of a `resolve` that fails. A Udaf
/// takes `a.column` and then `a.args` as its arguments; its name is not looked
/// up here, the state reports an unknown name at the first accumulate.
template <class Resolve>
dstd::Result<AggSpec> lower_group_agg(const GroupAgg& a, Resolve&& resolve) {
    AggSpec sp;
    sp.op = to_agg_op(a.op);
    const bool raw = sp.op == AggOp::Udaf || agg_uses_raw_value(sp.op);
    auto index = [&](dstd::StringView name) -> dstd::Result<std::int32_t> {
        return resolve(name, raw);
    };
    sp.out = a.out;
    sp.param = a.param;
    sp.interp = a.interp;
    sp.form = a.form;
    sp.sum_order = a.sum_order;
    if (sp.op == AggOp::Udaf) {
        sp.fn = a.fn;
        if (!a.column.empty()) {
            const dstd::Result<std::int32_t> value = index(a.column);
            if (!value) return value.error();
            sp.value_col = *value;
        }
        for (const dstd::String& arg : a.args) {
            const dstd::Result<std::int32_t> at = index(arg);
            if (!at) return at.error();
            sp.args.push_back(*at);
        }
    } else if (sp.op != AggOp::Count) {
        const dstd::Result<std::int32_t> value = index(a.column);
        if (!value) return value.error();
        sp.value_col = *value;
    }
    if (agg_uses_by_col(sp.op)) {
        const dstd::Result<std::int32_t> by = resolve(a.by, false);
        if (!by) return by.error();
        sp.by_col = *by;
    }
    return sp;
}

/// The specs of `aggs`, with each distinct value column named once, in first
/// use order: `add(name)` registers a new column and returns its index (or a
/// Result of it, whose error ends the lowering).
template <class Add>
dstd::Result<dstd::Vector<AggSpec>> lower_group_aggs_with(
    dstd::Span<const GroupAgg> aggs, Add&& add) {
    dstd::HashMap<dstd::String, std::int32_t> col_idx;
    auto resolve = [&](dstd::StringView name,
                       bool raw) -> dstd::Result<std::int32_t> {
        dstd::String key = agg_value_key(name, raw);
        auto it = col_idx.find(key);
        if (it != col_idx.end()) return it->second;
        const dstd::Result<std::int32_t> idx = add(name);
        if (!idx) return idx.error();
        col_idx.emplace(std::move(key), *idx);
        return *idx;
    };
    dstd::Vector<AggSpec> specs;
    specs.reserve(aggs.size());
    for (const GroupAgg& a : aggs) {
        dstd::Result<AggSpec> sp = lower_group_agg(a, resolve);
        if (!sp) return sp.error();
        specs.push_back(std::move(*sp));
    }
    return specs;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_AGG_LOWER_H
