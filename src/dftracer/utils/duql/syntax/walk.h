// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DUQL_SYNTAX_WALK_H
#define DFTRACER_UTILS_DUQL_SYNTAX_WALK_H

#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/syntax/tree.h>

#include <type_traits>
#include <variant>

namespace dftracer::utils::duql::syntax {

// Calls `fn` on every expression slot of the stages of `p`, unions included.
template <class F>
inline void each_slot(Pipeline& p, F&& fn) {
    auto values = [&](auto& v) {
        for (auto& x : v) fn(x.value);
    };
    auto exprs = [&](dstd::Vector<ExprPtr>& v) {
        for (auto& x : v) fn(x);
    };
    auto lookup_keys = [&](auto& n) {
        if (n.side) each_slot(*n.side, fn);
        for (auto& [k, c] : n.keys) {
            fn(k);
            fn(c);
        }
    };
    for (auto& s : p.stages)
        std::visit(
            [&](auto& n) {
                using T = std::decay_t<decltype(n)>;
                if constexpr (std::is_same_v<T, Where>) {
                    fn(n.condition);
                } else if constexpr (std::is_same_v<T, Derive>) {
                    values(n.fields);
                } else if constexpr (std::is_same_v<T, Parse>) {
                    fn(n.pattern);
                } else if constexpr (std::is_same_v<T, Select>) {
                    values(n.items);
                } else if constexpr (std::is_same_v<T, Distinct>) {
                    values(n.keys);
                } else if constexpr (std::is_same_v<T, Group>) {
                    values(n.keys);
                    values(n.aggregates);
                } else if constexpr (std::is_same_v<T, Agg>) {
                    values(n.aggregates);
                } else if constexpr (std::is_same_v<T, Window>) {
                    values(n.partition);
                    values(n.order);
                    values(n.fields);
                } else if constexpr (std::is_same_v<T, Pivot>) {
                    fn(n.key);
                    exprs(n.values);
                    values(n.aggregates);
                } else if constexpr (std::is_same_v<T, Sort>) {
                    values(n.keys);
                } else if constexpr (std::is_same_v<T, Take>) {
                    exprs(n.by);
                    values(n.order);
                } else if constexpr (std::is_same_v<T, Lookup>) {
                    lookup_keys(n);
                } else if constexpr (std::is_same_v<T, OverlapLookup>) {
                    lookup_keys(n);
                } else if constexpr (std::is_same_v<T, AsofLookup>) {
                    lookup_keys(n);
                    fn(n.time.first);
                    fn(n.time.second);
                    fn(n.within);
                } else if constexpr (std::is_same_v<T, Union>) {
                    each_slot(*n.other, fn);
                } else if constexpr (std::is_same_v<T, CallStage> ||
                                     std::is_same_v<T, Use>) {
                    for (auto& a : n.call.args) fn(a.value);
                } else if constexpr (std::is_same_v<T, TimeRange>) {
                    fn(n.low);
                    fn(n.high);
                } else if constexpr (std::is_same_v<T, Bucket>) {
                    fn(n.width);
                    fn(n.every);
                    fn(n.at);
                    fn(n.low);
                    fn(n.high);
                } else if constexpr (std::is_same_v<T, Session>) {
                    values(n.keys);
                    fn(n.gap);
                    fn(n.max);
                }
            },
            s.node);
}

// Calls `fn` on every expression slot directly under `e`; a sub-query
// gives the slots of its stages.
template <class F>
inline void children(Expr& e, F&& fn) {
    std::visit(
        [&](auto& n) {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, Unary>) {
                fn(n.operand);
            } else if constexpr (std::is_same_v<T, Binary>) {
                fn(n.left);
                fn(n.right);
            } else if constexpr (std::is_same_v<T, In>) {
                fn(n.subject);
                for (auto& x : n.list) fn(x);
                if (n.subquery) each_slot(*n.subquery, fn);
            } else if constexpr (std::is_same_v<T, Between>) {
                fn(n.subject);
                fn(n.low);
                fn(n.high);
            } else if constexpr (std::is_same_v<T, Like> ||
                                 std::is_same_v<T, Is>) {
                fn(n.subject);
            } else if constexpr (std::is_same_v<T, Arrow>) {
                fn(n.key);
            } else if constexpr (std::is_same_v<T, Call>) {
                for (auto& a : n.args) fn(a.value);
            } else if constexpr (std::is_same_v<T, Over>) {
                fn(n.call);
                fn(n.width);
            } else if constexpr (std::is_same_v<T, List> ||
                                 std::is_same_v<T, Tuple>) {
                for (auto& x : n.items) fn(x);
            } else if constexpr (std::is_same_v<T, Index>) {
                fn(n.base);
                fn(n.index);
            } else if constexpr (std::is_same_v<T, Subquery>) {
                each_slot(*n.pipeline, fn);
            }
        },
        e.node);
}

}  // namespace dftracer::utils::duql::syntax

#endif  // DFTRACER_UTILS_DUQL_SYNTAX_WALK_H
