// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/numbers.h>
#include <dftracer/utils/duql/subsumption.h>

#include <bit>
#include <cmath>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <variant>

namespace dftracer::utils::duql {

namespace {

// The literal as an exact number, never NaN; nullopt for any other literal.
dstd::Optional<Number> as_number(const LiteralValue& v) {
    if (auto p = std::get_if<std::int64_t>(&v)) return Number{*p};
    if (auto p = std::get_if<std::uint64_t>(&v)) return Number{*p};
    if (auto p = std::get_if<double>(&v); p && !std::isnan(*p))
        return Number{*p};
    return dstd::nullopt;
}

int order(const Number& a, const Number& b) { return *compare_numbers(a, b); }

// Canonical token for one literal, used as a set-membership key. Equal numbers
// have one key, whatever type holds them.
dstd::String literal_key(const LiteralValue& v) {
    constexpr double TWO_POW_63 = 9223372036854775808.0;
    if (auto p = std::get_if<dstd::String>(&v)) return dstd::fmt<"s:{}">(*p);
    if (auto p = std::get_if<bool>(&v)) return *p ? "b:1" : "b:0";
    if (auto p = std::get_if<std::int64_t>(&v)) return dstd::fmt<"n:{}">(*p);
    if (auto p = std::get_if<std::uint64_t>(&v)) return dstd::fmt<"n:{}">(*p);
    const double d = std::get<double>(v);
    if (d == std::floor(d)) {
        if (d >= -TWO_POW_63 && d < TWO_POW_63)
            return dstd::fmt<"n:{}">(static_cast<std::int64_t>(d));
        if (d >= TWO_POW_63 && d < 2 * TWO_POW_63)
            return dstd::fmt<"n:{}">(static_cast<std::uint64_t>(d));
    }
    return dstd::fmt<"d:{}">(std::bit_cast<std::uint64_t>(d));
}

// One side of a numeric range. `strict` distinguishes > / < from >= / <=.
struct Bound {
    Number val;
    bool strict;
};

struct Interval {
    dstd::Optional<Bound> lo;  // lower bound (> or >=), empty = -inf
    dstd::Optional<Bound> hi;  // upper bound (< or <=), empty = +inf
};

// Intersect a conjunction's per-field constraints: keep the tighter bound.
void tighten_lo(dstd::Optional<Bound>& cur, const Bound& cand) {
    const int c = cur ? order(cand.val, cur->val) : 1;
    if (c > 0 || (c == 0 && cand.strict && !cur->strict)) cur = cand;
}
void tighten_hi(dstd::Optional<Bound>& cur, const Bound& cand) {
    const int c = cur ? order(cand.val, cur->val) : -1;
    if (c < 0 || (c == 0 && cand.strict && !cur->strict)) cur = cand;
}

// True if query's bound is at least as restrictive as mv's (so query's
// admitted values are a subset of mv's on that side).
bool lo_within(const dstd::Optional<Bound>& q,
               const dstd::Optional<Bound>& mv) {
    if (!mv) return true;
    if (!q) return false;
    if (const int c = order(q->val, mv->val)) return c > 0;
    return (q->strict ? 1 : 0) >= (mv->strict ? 1 : 0);
}
bool hi_within(const dstd::Optional<Bound>& q,
               const dstd::Optional<Bound>& mv) {
    if (!mv) return true;
    if (!q) return false;
    if (const int c = order(q->val, mv->val)) return c < 0;
    return (mv->strict ? 0 : 1) >= (q->strict ? 0 : 1);
}

bool point_in(const Number& v, const Interval& iv) {
    const Bound at{v, false};
    return lo_within(at, iv.lo) && hi_within(at, iv.hi);
}
dstd::Optional<Number> as_point(const Interval& iv) {
    if (iv.lo && iv.hi && !iv.lo->strict && !iv.hi->strict &&
        order(iv.lo->val, iv.hi->val) == 0)
        return iv.lo->val;
    return dstd::nullopt;
}

// The literals a field may equal, by literal_key.
using Values = dstd::HashMap<dstd::String, dstd::Optional<Number>>;

// A conjunction split into numeric intervals, value sets, and opaque
// residuals (or/not/like/!=/not in) keyed by canonical source.
struct Buckets {
    dstd::HashMap<dstd::String, Interval> intervals;
    dstd::HashMap<dstd::String, Values> sets;
    dstd::HashSet<dstd::String> residual;
};

// Two sets of one field in a conjunction leave the values that are in both.
void narrow_set(Buckets& b, dstd::StringView field, Values vals) {
    auto [it, is_new] = b.sets.try_emplace(dstd::String(field));
    if (is_new) {
        it->second = std::move(vals);
        return;
    }
    std::erase_if(it->second,
                  [&](const auto& e) { return !vals.contains(e.first); });
}

// An `or` made only of equality/IN tests on ONE field is a value set
// (`name == a or name == b` is `name in [a,b]`). Collects the field + values,
// or returns false if the disjunction mixes fields or carries any other op.
bool or_to_set(const detail::QueryNode& node, dstd::String& field,
               Values& vals) {
    return std::visit(
        [&](auto&& n) -> bool {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, detail::OrNode>) {
                return or_to_set(*n.left, field, vals) &&
                       or_to_set(*n.right, field, vals);
            } else if constexpr (std::is_same_v<T, detail::CompareNode>) {
                if (n.op != CompareOp::Eq || n.field.any) return false;
                if (field.empty())
                    field = n.field.path;
                else if (field != n.field.path)
                    return false;
                vals.emplace(literal_key(n.value.value),
                             as_number(n.value.value));
                return true;
            } else if constexpr (std::is_same_v<T, detail::InNode>) {
                if (n.field.any) return false;
                if (field.empty())
                    field = n.field.path;
                else if (field != n.field.path)
                    return false;
                for (const auto& e : n.values.elements)
                    vals.emplace(literal_key(e.value), as_number(e.value));
                return true;
            } else {
                return false;
            }
        },
        node.data);
}

void flatten(const detail::QueryNode& node, Buckets& b) {
    std::visit(
        [&](auto&& n) {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, detail::AndNode>) {
                flatten(*n.left, b);
                flatten(*n.right, b);
            } else if constexpr (std::is_same_v<T, detail::CompareNode>) {
                // Two any() bounds may hold on different elements, so they
                // do not narrow one interval.
                if (n.field.any) {
                    b.residual.insert(to_string(node));
                    return;
                }
                const auto num = as_number(n.value.value);
                if (n.op == CompareOp::Eq) {
                    if (num) {
                        auto& iv = b.intervals[n.field.path];
                        tighten_lo(iv.lo, Bound{*num, false});
                        tighten_hi(iv.hi, Bound{*num, false});
                    } else {
                        narrow_set(b, n.field.path,
                                   {{literal_key(n.value.value), num}});
                    }
                } else if (num &&
                           (n.op == CompareOp::Gt || n.op == CompareOp::Ge)) {
                    tighten_lo(b.intervals[n.field.path].lo,
                               Bound{*num, n.op == CompareOp::Gt});
                } else if (num &&
                           (n.op == CompareOp::Lt || n.op == CompareOp::Le)) {
                    tighten_hi(b.intervals[n.field.path].hi,
                               Bound{*num, n.op == CompareOp::Lt});
                } else {
                    b.residual.insert(to_string(node));  // NE, or non-numeric
                }
            } else if constexpr (std::is_same_v<T, detail::InNode>) {
                if (n.field.any) {
                    b.residual.insert(to_string(node));
                    return;
                }
                Values vals;
                for (const auto& e : n.values.elements)
                    vals.emplace(literal_key(e.value), as_number(e.value));
                narrow_set(b, n.field.path, std::move(vals));
            } else if constexpr (std::is_same_v<T, detail::OrNode>) {
                // An all-equality/IN-on-one-field `or` is a value set; any
                // other disjunction stays an opaque residual.
                dstd::String field;
                Values vals;
                if (or_to_set(node, field, vals))
                    narrow_set(b, field, std::move(vals));
                else
                    b.residual.insert(to_string(node));
            } else {
                // NotInNode, MatchNode, NotNode, ExprLeaf: opaque residual.
                b.residual.insert(to_string(node));
            }
        },
        node.data);
}

// Every value listed for `field` in `q` sets is numeric and inside `iv`.
bool set_within_interval(const Values& vals, const Interval& iv) {
    for (const auto& entry : vals) {
        const auto& num = entry.second;
        if (!num || !point_in(*num, iv)) return false;
    }
    return true;
}

}  // namespace

// Conjunctive containment: both predicates flattened to buckets, no top-level
// disjunction (or is one opaque residual atom here).
static bool conj_subsumes(const detail::QueryNode& mv,
                          const detail::QueryNode& query) {
    Buckets M, Q;
    flatten(mv, M);
    flatten(query, Q);
    for (auto& [field, values] : Q.sets) {
        const auto iv = Q.intervals.find(field);
        if (iv == Q.intervals.end()) continue;
        std::erase_if(values, [&](const auto& e) {
            return !e.second || !point_in(*e.second, iv->second);
        });
    }

    // Every interval mv imposes, the query must impose at least as tightly
    // (directly, or via an all-numeric value set contained in the interval).
    for (const auto& [field, m_iv] : M.intervals) {
        auto qi = Q.intervals.find(field);
        if (qi != Q.intervals.end() && lo_within(qi->second.lo, m_iv.lo) &&
            hi_within(qi->second.hi, m_iv.hi))
            continue;
        auto qs = Q.sets.find(field);
        if (qs != Q.sets.end() && set_within_interval(qs->second, m_iv))
            continue;
        return false;
    }

    // Every value set mv imposes, the query must land within (subset of the
    // set, or a single numeric point equal to a member).
    for (const auto& [field, m_set] : M.sets) {
        auto qs = Q.sets.find(field);
        if (qs != Q.sets.end()) {
            bool subset = true;
            for (const auto& entry : qs->second) {
                const auto& key = entry.first;
                if (!m_set.count(key)) {
                    subset = false;
                    break;
                }
            }
            if (subset) continue;
        }
        auto qi = Q.intervals.find(field);
        if (qi != Q.intervals.end()) {
            if (auto p = as_point(qi->second)) {
                bool member = false;
                for (const auto& entry : m_set) {
                    const auto& num = entry.second;
                    if (num && order(*num, *p) == 0) {
                        member = true;
                        break;
                    }
                }
                if (member) continue;
            }
        }
        return false;
    }

    // Every opaque residual mv imposes must appear verbatim in the query.
    for (const auto& r : M.residual)
        if (!Q.residual.count(r)) return false;

    return true;
}

bool query_subsumes(const detail::QueryNode& mv,
                    const detail::QueryNode& query) {
    // A top-level `or` on the query is a union: mv must subsume every branch.
    // Exact (rows(A or B) subset X iff rows(A) subset X and rows(B) subset X).
    if (auto* o = std::get_if<detail::OrNode>(&query.data))
        return query_subsumes(mv, *o->left) && query_subsumes(mv, *o->right);
    // Conjunctive match first - it also matches a whole `or` as an identical
    // residual (e.g. the query re-uses the mv's disjunction verbatim).
    if (conj_subsumes(mv, query)) return true;
    // Otherwise a top-level `or` on the mv widens it: the query fits if it fits
    // some branch. Sound but incomplete - a query spanning branches is
    // declined.
    if (auto* o = std::get_if<detail::OrNode>(&mv.data))
        return query_subsumes(*o->left, query) ||
               query_subsumes(*o->right, query);
    return false;
}

}  // namespace dftracer::utils::duql
