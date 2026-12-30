// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_OPS_OPS_COMMON_H
#define DFTRACER_UTILS_DATAFRAME_OPS_OPS_COMMON_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cmath>
#include <cstdint>

namespace dftracer::utils::dataframe::ops {

/// The index of the column `name` of `df`; a NotFound error naming `who` when
/// it has none.
inline dstd::Result<std::size_t> column_named(const DataFrame& df,
                                              dstd::StringView name,
                                              dstd::StringView who) {
    const std::int64_t i = df.column_index(name);
    if (i < 0) return not_found<"{}: no column named {}">(who, name);
    return static_cast<std::size_t>(i);
}

/// One view per named column of `df`, in order; an unsupported type is an
/// InvalidArgument error naming `who` and the column.
inline dstd::Result<dstd::Vector<ColumnReader>> views_of(
    const DataFrame& df, dstd::Span<const dstd::String> names,
    dstd::StringView who) {
    dstd::Vector<ColumnReader> out;
    out.reserve(names.size());
    for (const dstd::String& n : names) {
        const dstd::Result<std::size_t> at = column_named(df, n, who);
        if (!at) return at.error();
        const Series& c = df.columns[*at];
        if (!ColumnReader::supports(c.type()))
            return invalid_argument<"{}: column '{}' of type {} has no order">(
                who, n, type_name(c.type()));
        out.emplace_back(c);
    }
    return out;
}

/// A validity bitmap (Arrow layout, 1 = valid) with room for `n` rows, all
/// valid.
inline dstd::Vector<std::uint8_t> valid_bits(std::size_t n) {
    return dstd::Vector<std::uint8_t>((n + 7) / 8, 0xFF);
}

inline void set_null(dstd::Vector<std::uint8_t>& bits, std::size_t i) {
    bits[i >> 3] &= static_cast<std::uint8_t>(~(1U << (i & 7)));
}

/// The value of row `i` of an integer column.
inline dstd::int128_t int_at(const ColumnReader& c, std::int64_t i) {
    return c.kind() == ColumnReader::Kind::Unsigned
               ? static_cast<dstd::int128_t>(c.get_uint(i))
               : static_cast<dstd::int128_t>(c.get_int(i));
}

/// ColumnReader::compare, which takes a signed beside an unsigned column too.
inline int compare_values(const ColumnReader& left, std::int64_t a,
                          const ColumnReader& right, std::int64_t b) {
    if (left.kind() == right.kind()) return left.compare(a, right, b);
    const dstd::int128_t x = int_at(left, a), y = int_at(right, b);
    return (x > y) - (x < y);
}

/// The order of the key tuple of row `a` of `left` against row `b` of `right`
/// (each a run of ColumnReaders of equal kinds): a null sorts after every value
/// and equals a null.
inline int compare_keys(dstd::Span<const ColumnReader> left, std::int64_t a,
                        dstd::Span<const ColumnReader> right, std::int64_t b) {
    for (std::size_t k = 0; k < left.size(); ++k) {
        const bool na = left[k].is_null(a);
        const bool nb = right[k].is_null(b);
        if (na || nb) {
            if (na && nb) continue;
            return na ? 1 : -1;
        }
        const int c = compare_values(left[k], a, right[k], b);
        if (c != 0) return c;
    }
    return 0;
}

/// Whether row `a` of `left` and row `b` of `right` join by their keys: a null
/// key matches nothing, a null one included.
inline bool keys_match(dstd::Span<const ColumnReader> left, std::int64_t a,
                       dstd::Span<const ColumnReader> right, std::int64_t b) {
    for (std::size_t k = 0; k < left.size(); ++k)
        if (left[k].is_null(a) || right[k].is_null(b) ||
            compare_values(left[k], a, right[k], b) != 0)
            return false;
    return true;
}

/// Whether key columns of types `a` and `b` join: a text is one type whatever
/// the width of its offsets, as in the equi-join.
inline bool key_types_match(TypeId a, TypeId b) {
    return narrow_varwidth_type(a) == narrow_varwidth_type(b);
}

/// Whether an asof join compares columns of types `a` and `b` as they are: of
/// one type, or two integers.
inline bool asof_as_is(TypeId a, TypeId b) {
    const auto is_int = [](TypeId t) {
        return is_signed_int_id(t) || is_unsigned_int_id(t);
    };
    return key_types_match(a, b) || (is_int(a) && is_int(b));
}

/// Whether other numbers of types `a` and `b` (a JSON column can hold them)
/// compare as doubles in an asof join.
bool asof_as_doubles(const DataType& a, const DataType& b);

/// asof() for a plan, whose columns can get their types from the rows: an
/// integer beside a float compares as doubles.
dstd::Result<DataFrame> asof_of_rows(const DataFrame& left,
                                     const DataFrame& right,
                                     dstd::StringView on,
                                     dstd::Span<const dstd::String> by,
                                     AsofDirection direction,
                                     dstd::Optional<double> tolerance);

// |left - right| <= tol in the column's own units; a negative tol rejects.
// Integer distances compare against floor(tol), exact for any tol.
inline bool within(const ColumnReader& l, std::int64_t il,
                   const ColumnReader& r, std::int64_t ir, double tol) {
    if (!(tol >= 0)) return false;
    if (l.kind() != r.kind()) {
        const dstd::int128_t d = int_at(l, il) - int_at(r, ir);
        // No distance of two 64-bit integers reaches 2^66.
        return tol >= 0x1p66 ||
               (d < 0 ? -d : d) <= static_cast<dstd::int128_t>(std::floor(tol));
    }
    const bool unbounded = tol >= 18446744073709551616.0;
    const std::uint64_t itol =
        unbounded ? 0 : static_cast<std::uint64_t>(std::floor(tol));
    switch (l.kind()) {
        case ColumnReader::Kind::Unsigned: {
            const std::uint64_t x = l.get_uint(il), y = r.get_uint(ir);
            return unbounded || (x >= y ? x - y : y - x) <= itol;
        }
        case ColumnReader::Kind::Float:
            return std::fabs(l.get_double(il) - r.get_double(ir)) <= tol;
        default: {
            const std::int64_t x = l.get_int(il), y = r.get_int(ir);
            const std::uint64_t d = x >= y ? static_cast<std::uint64_t>(x) -
                                                 static_cast<std::uint64_t>(y)
                                           : static_cast<std::uint64_t>(y) -
                                                 static_cast<std::uint64_t>(x);
            return unbounded || d <= itol;
        }
    }
}

// |left - ra[a]| <= |left - rb[b]|.
inline bool closer_or_equal(const ColumnReader& l, std::int64_t il,
                            const ColumnReader& ra, std::int64_t a,
                            const ColumnReader& rb, std::int64_t b) {
    if (l.kind() != ra.kind()) {
        const auto d = [&](dstd::int128_t y) {
            const dstd::int128_t x = int_at(l, il);
            return x >= y ? x - y : y - x;
        };
        return d(int_at(ra, a)) <= d(int_at(rb, b));
    }
    switch (l.kind()) {
        case ColumnReader::Kind::Unsigned: {
            const std::uint64_t x = l.get_uint(il);
            const std::uint64_t ya = ra.get_uint(a), yb = rb.get_uint(b);
            return (x >= ya ? x - ya : ya - x) <= (x >= yb ? x - yb : yb - x);
        }
        case ColumnReader::Kind::Float: {
            const double x = l.get_double(il);
            return std::fabs(x - ra.get_double(a)) <=
                   std::fabs(x - rb.get_double(b));
        }
        default: {
            const std::int64_t x = l.get_int(il);
            const std::int64_t ya = ra.get_int(a), yb = rb.get_int(b);
            const auto d = [&](std::int64_t y) {
                return x >= y ? static_cast<std::uint64_t>(x) -
                                    static_cast<std::uint64_t>(y)
                              : static_cast<std::uint64_t>(y) -
                                    static_cast<std::uint64_t>(x);
            };
            return d(ya) <= d(yb);
        }
    }
}

/// Checks that the equi columns `by` of `left` and `right` agree in type (two
/// integer types do with `mixes_ints`) and adds the right ones to `skip`; an
/// error names `who`.
inline dstd::Result<void> add_equi_columns(const DataFrame& left,
                                           const DataFrame& right,
                                           dstd::Span<const dstd::String> by,
                                           dstd::StringView who,
                                           dstd::Vector<std::size_t>& skip,
                                           bool mixes_ints = false) {
    for (const dstd::String& n : by) {
        const dstd::Result<std::size_t> lc = column_named(left, n, who);
        if (!lc) return lc.error();
        const dstd::Result<std::size_t> rc = column_named(right, n, who);
        if (!rc) return rc.error();
        const TypeId l = left.columns[*lc].type();
        const TypeId r = right.columns[*rc].type();
        if (!(mixes_ints ? asof_as_is(l, r) : key_types_match(l, r)))
            return invalid_argument<"{}: equi column types differ">(who);
        skip.push_back(*rc);
    }
    return {};
}

/// The equi columns of both sides, and the same followed by the ordering
/// column of each side.
struct EquiKeys {
    dstd::Vector<ColumnReader> lequi;
    dstd::Vector<ColumnReader> requi;
    dstd::Vector<ColumnReader> lkeys;
    dstd::Vector<ColumnReader> rkeys;
};

inline dstd::Result<EquiKeys> equi_keys(const DataFrame& left,
                                        const DataFrame& right,
                                        dstd::Span<const dstd::String> by,
                                        std::size_t left_at,
                                        std::size_t right_at,
                                        dstd::StringView who) {
    dstd::Result<dstd::Vector<ColumnReader>> lviews = views_of(left, by, who);
    if (!lviews) return lviews.error();
    dstd::Result<dstd::Vector<ColumnReader>> rviews = views_of(right, by, who);
    if (!rviews) return rviews.error();
    EquiKeys k;
    k.lequi = std::move(*lviews);
    k.requi = std::move(*rviews);
    k.lkeys = k.lequi;
    k.rkeys = k.requi;
    k.lkeys.emplace_back(left.columns[left_at]);
    k.rkeys.emplace_back(right.columns[right_at]);
    return k;
}

/// A run of right rows with the same equi key: `rep` is its first row, the
/// run is rorder[start, end) and `end` stops at the first row whose ordering
/// column is null, which sorts last.
struct RightPartition {
    std::int64_t rep;
    std::int64_t start;
    std::int64_t end;
};

inline dstd::Vector<RightPartition> right_partitions(
    dstd::Span<const ColumnReader> requi, dstd::Span<const std::int64_t> rorder,
    const ColumnReader& ordering) {
    dstd::Vector<RightPartition> parts;
    const auto count = static_cast<std::int64_t>(rorder.size());
    for (std::int64_t i = 0; i < count;) {
        const std::int64_t j = run_end(requi, rorder, i);
        std::int64_t end = i;
        while (end < j &&
               !ordering.is_missing(rorder[static_cast<std::size_t>(end)]))
            ++end;
        parts.push_back({rorder[static_cast<std::size_t>(i)], i, end});
        i = j;
    }
    return parts;
}

/// Moves `rp` to the first partition whose key is not before the left key of
/// row `lrep`; true when that partition holds the key and no part of it is
/// null.
inline bool seek_partition(dstd::Span<const ColumnReader> lequi,
                           std::int64_t lrep,
                           dstd::Span<const ColumnReader> requi,
                           dstd::Span<const RightPartition> parts,
                           std::size_t& rp) {
    while (rp < parts.size() &&
           compare_keys(lequi, lrep, requi, parts[rp].rep) > 0)
        ++rp;
    return rp < parts.size() && keys_match(lequi, lrep, requi, parts[rp].rep);
}

/// The equi keys of both sides, the row order of each by them and the
/// ordering column, and the right runs of equal equi key.
struct EquiPlan {
    dstd::Vector<ColumnReader> lequi;
    dstd::Vector<ColumnReader> requi;
    dstd::Vector<ColumnReader> lkeys;
    dstd::Vector<ColumnReader> rkeys;
    dstd::Vector<std::int64_t> lorder;
    dstd::Vector<std::int64_t> rorder;
    dstd::Vector<RightPartition> rparts;
};

inline dstd::Result<EquiPlan> equi_plan(const DataFrame& left,
                                        const DataFrame& right,
                                        dstd::Span<const dstd::String> by,
                                        std::size_t left_at,
                                        std::size_t right_at,
                                        dstd::StringView who) {
    dstd::Result<EquiKeys> keys =
        equi_keys(left, right, by, left_at, right_at, who);
    if (!keys) return keys.error();
    EquiPlan plan;
    plan.lorder = order_rows(keys->lkeys, left.num_rows());
    plan.rorder = order_rows(keys->rkeys, right.num_rows());
    plan.rparts =
        right_partitions(keys->requi, plan.rorder, keys->rkeys.back());
    plan.lequi = std::move(keys->lequi);
    plan.requi = std::move(keys->requi);
    plan.lkeys = std::move(keys->lkeys);
    plan.rkeys = std::move(keys->rkeys);
    return plan;
}

/// Calls `body(li, lj, matched, rstart, rend)` for each run [li, lj) of left
/// rows (positions in plan.lorder) that share an equi key; when `matched`, the
/// right run of that key is plan.rorder[rstart, rend).
template <class Body>
void for_each_left_group(const EquiPlan& plan, Body body) {
    const auto count = static_cast<std::int64_t>(plan.lorder.size());
    std::size_t rp = 0;
    for (std::int64_t li = 0; li < count;) {
        const std::int64_t lrep = plan.lorder[static_cast<std::size_t>(li)];
        const std::int64_t lj = run_end(plan.lequi, plan.lorder, li);
        const bool matched =
            seek_partition(plan.lequi, lrep, plan.requi, plan.rparts, rp);
        body(li, lj, matched, matched ? plan.rparts[rp].start : 0,
             matched ? plan.rparts[rp].end : 0);
        li = lj;
    }
}

/// A frame of `left`'s columns gathered at `left_rows` followed by the columns
/// of `right` not in `skip`, gathered at `right_rows` (-1 gathers a null). A
/// right name that a left name or an earlier right name holds gets "_right";
/// a second collision is an InvalidArgument error naming `who`.
inline dstd::Result<DataFrame> join_columns(
    const DataFrame& left, const DataFrame& right,
    dstd::Span<const std::size_t> skip,
    dstd::Span<const std::int64_t> left_rows,
    dstd::Span<const std::int64_t> right_rows, dstd::StringView who) {
    DataFrame out;
    for (std::size_t c = 0; c < left.columns.size(); ++c) {
        out.names.push_back(left.names[c]);
        out.columns.push_back(left.columns[c].take(left_rows));
    }
    for (std::size_t c = 0; c < right.columns.size(); ++c) {
        if (std::find(skip.begin(), skip.end(), c) != skip.end()) continue;
        dstd::SharedString name = right.names[c];
        auto taken = [&](dstd::StringView n) {
            return std::find(out.names.begin(), out.names.end(), n) !=
                   out.names.end();
        };
        if (taken(name)) {
            dstd::String suffixed{name.view()};
            suffixed += "_right";
            if (taken(suffixed))
                return invalid_argument<"{}: output column name collision: {}">(
                    who, suffixed);
            name = dstd::SharedString{suffixed};
        }
        out.names.push_back(std::move(name));
        out.columns.push_back(right.columns[c].take(right_rows));
    }
    return out;
}

}  // namespace dftracer::utils::dataframe::ops

#endif  // DFTRACER_UTILS_DATAFRAME_OPS_OPS_COMMON_H
