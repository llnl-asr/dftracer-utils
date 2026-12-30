// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/ops/ops_common.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::dataframe {

bool ops::asof_as_doubles(const DataType& a, const DataType& b) {
    const auto holds_numbers = [](const DataType& t) {
        return is_numeric(t.id) || t.is_json();
    };
    return !asof_as_is(a.id, b.id) && holds_numbers(a) && holds_numbers(b);
}

// Joins the rows of `left_in` and `right_in`, whose keys and times `left` and
// `right` hold in the types that compare.
static dstd::Result<DataFrame> asof_raw(
    const DataFrame& left_in, const DataFrame& right_in, const DataFrame& left,
    const DataFrame& right, dstd::StringView on,
    dstd::Span<const dstd::String> by, AsofDirection direction,
    dstd::Optional<double> tolerance) {
    const dstd::Result<std::size_t> lt = ops::column_named(left, on, "asof");
    if (!lt) return lt.error();
    const dstd::Result<std::size_t> rt = ops::column_named(right, on, "asof");
    if (!rt) return rt.error();
    const std::size_t lt_at = *lt;
    const std::size_t rt_at = *rt;
    if (!ops::asof_as_is(left.columns[lt_at].type(),
                         right.columns[rt_at].type()))
        return invalid_argument<"asof: ts column types differ">();
    dstd::Vector<std::size_t> skip{rt_at};
    if (auto added = ops::add_equi_columns(left, right, by, "asof", skip, true);
        !added)
        return added.error();
    if (!ColumnReader::supports(left.columns[lt_at].type()))
        return invalid_argument<"asof: ts column must be numeric">();

    dstd::Result<ops::EquiPlan> plan =
        ops::equi_plan(left, right, by, lt_at, rt_at, "asof");
    if (!plan) return plan.error();
    const auto& [lequi, requi, lkeys, rkeys, lorder, rorder, rparts] = *plan;
    const ColumnReader& lts = lkeys.back();
    const ColumnReader& rts = rkeys.back();
    if (lts.is_bytes())
        return invalid_argument<"asof: ts column must be numeric">();
    const std::int64_t L = left.num_rows();

    dstd::Vector<std::int64_t> match(static_cast<std::size_t>(L), -1);
    const bool has_tol = tolerance.has_value();
    ops::for_each_left_group(
        *plan, [&](std::int64_t li, std::int64_t lj, bool matched,
                   std::int64_t rstart, std::int64_t rend) {
            // Left rows are time-ascending within the partition, so the cursors
            // only move forward. `cur` chases the Backward/Forward boundary,
            // and `ge` and `gt` are the first right time >= and > the left
            // time.
            std::int64_t cur = rstart, ge = rstart, gt = rstart;
            const auto right_vs_left = [&](std::int64_t pos, std::int64_t lr) {
                return ops::compare_values(
                    rts, rorder[static_cast<std::size_t>(pos)], lts, lr);
            };
            for (std::int64_t a = li; a < lj; ++a) {
                const std::int64_t lr = lorder[static_cast<std::size_t>(a)];
                if (!matched || lts.is_missing(lr)) continue;
                std::int64_t cand = -1;
                if (direction == AsofDirection::Backward) {
                    while (cur < rend && right_vs_left(cur, lr) < 1) ++cur;
                    if (cur - 1 >= rstart) cand = cur - 1;
                } else if (direction == AsofDirection::Forward) {
                    while (cur < rend && right_vs_left(cur, lr) < 0) ++cur;
                    if (cur < rend) cand = cur;
                } else {
                    while (ge < rend && right_vs_left(ge, lr) < 0) ++ge;
                    while (gt < rend && right_vs_left(gt, lr) <= 0) ++gt;
                    const std::int64_t back = gt - 1 >= rstart ? gt - 1 : -1;
                    const std::int64_t fwd = ge < rend ? ge : -1;
                    if (back < 0)
                        cand = fwd;
                    else if (fwd < 0)
                        cand = back;
                    else
                        cand = ops::closer_or_equal(
                                   lts, lr, rts,
                                   rorder[static_cast<std::size_t>(back)], rts,
                                   rorder[static_cast<std::size_t>(fwd)])
                                   ? back
                                   : fwd;
                }
                if (cand < 0) continue;
                const std::int64_t rr = rorder[static_cast<std::size_t>(cand)];
                if (!has_tol || ops::within(lts, lr, rts, rr, *tolerance))
                    match[static_cast<std::size_t>(lr)] = rr;
            }
        });

    dstd::Vector<std::int64_t> right_rows(static_cast<std::size_t>(L));
    for (std::size_t i = 0; i < right_rows.size(); ++i)
        right_rows[i] = match[static_cast<std::size_t>(lorder[i])];
    return ops::join_columns(left_in, right_in, skip, lorder, right_rows,
                             "asof");
}

dstd::Result<DataFrame> asof(const DataFrame& left, const DataFrame& right,
                             dstd::StringView on,
                             dstd::Span<const dstd::String> by,
                             AsofDirection direction,
                             dstd::Optional<double> tolerance) {
    dstd::Result<DataFrame> out =
        asof_raw(left, right, left, right, on, by, direction, tolerance);
    if (out) index_keep<"asof">(left, *out);
    return out;
}

dstd::Result<DataFrame> ops::asof_of_rows(const DataFrame& left,
                                          const DataFrame& right,
                                          dstd::StringView on,
                                          dstd::Span<const dstd::String> by,
                                          AsofDirection direction,
                                          dstd::Optional<double> tolerance) {
    DataFrame l = left.share();
    DataFrame r = right.share();
    const auto meet = [&](dstd::StringView name) -> dstd::Result<void> {
        const auto lc = column_named(left, name, "asof");
        if (!lc) return lc.error();
        const auto rc = column_named(right, name, "asof");
        if (!rc) return rc.error();
        Series& a = l.columns[*lc];
        Series& b = r.columns[*rc];
        if (!asof_as_doubles(a.data_type(), b.data_type())) return {};
        a = a.cast(TypeId::Float64);
        b = b.cast(TypeId::Float64);
        return {};
    };
    if (auto met = meet(on); !met) return met.error();
    for (const dstd::String& key : by)
        if (auto met = meet(key); !met) return met.error();
    dstd::Result<DataFrame> out =
        asof_raw(left, right, l, r, on, by, direction, tolerance);
    if (out) index_keep<"asof">(left, *out);
    return out;
}
}  // namespace dftracer::utils::dataframe
