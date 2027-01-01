// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/ops/ops_common.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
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

namespace {

// Where the two tables of an as-of join have what it reads, and what it gives.
struct AsofPlan {
    std::size_t left_on = 0;
    std::size_t right_on = 0;
    // The pairs of columns that compare as doubles.
    dstd::Vector<dstd::Pair<std::size_t, std::size_t>> doubles;
    ops::JoinColumns columns;
};

// Finds each error that the rows do not decide.
dstd::Result<AsofPlan> plan_asof(const DataFrame& left, const DataFrame& right,
                                 dstd::StringView on,
                                 dstd::Span<const dstd::String> by) {
    AsofPlan plan;
    dstd::Vector<std::size_t> skip;
    const auto find = [&](dstd::StringView name) -> dstd::Result<void> {
        DFTRACER_UTILS_TRY(const std::size_t l,
                           ops::column_named(left, name, "asof"));
        DFTRACER_UTILS_TRY(const std::size_t r,
                           ops::column_named(right, name, "asof"));
        if (ops::asof_as_doubles(left.columns[l].data_type(),
                                 right.columns[r].data_type()))
            plan.doubles.emplace_back(l, r);
        if (skip.empty()) {
            plan.left_on = l;
            plan.right_on = r;
        }
        skip.push_back(r);
        return {};
    };
    DFTRACER_UTILS_TRY_VOID(find(on));
    for (const dstd::String& key : by) DFTRACER_UTILS_TRY_VOID(find(key));

    const auto meets = [&](std::size_t l, std::size_t r) {
        const Series& a = left.columns[l];
        const Series& b = right.columns[r];
        return ops::asof_as_is(a.type(), b.type()) ||
               ops::asof_as_doubles(a.data_type(), b.data_type());
    };
    const Series& time = left.columns[plan.left_on];
    const bool is_cast = ops::asof_as_doubles(
        time.data_type(), right.columns[plan.right_on].data_type());
    if (!meets(plan.left_on, plan.right_on))
        return invalid_argument<"asof: ts column types differ">();
    for (std::size_t k = 0; k < by.size(); ++k)
        if (!meets(static_cast<std::size_t>(left.column_index(by[k])),
                   skip[k + 1]))
            return invalid_argument<"asof: equi column types differ">();
    if (!is_cast && !ColumnReader::supports(time.type()))
        return invalid_argument<"asof: ts column must be numeric">();
    for (const DataFrame* side : {&left, &right})
        for (const dstd::String& key : by) {
            const TypeId type =
                side->columns[static_cast<std::size_t>(side->column_index(key))]
                    .type();
            if (!ColumnReader::supports(type))
                return invalid_argument<
                    "asof: column '{}' of type {} has no order">(
                    key, type_name(type));
        }
    if (!is_cast && is_bytes_type(time.type()))
        return invalid_argument<"asof: ts column must be numeric">();
    DFTRACER_UTILS_TRY(plan.columns,
                       ops::join_columns(left, right, skip, "asof"));
    return plan;
}

dstd::Result<DataFrame> asof_in_memory(
    const DataFrame& left_in, const DataFrame& right_in, const AsofPlan& at,
    dstd::Span<const dstd::String> by, AsofDirection direction,
    dstd::Optional<double> tolerance, exec::EagerWork& work) {
    DataFrame left = left_in.share();
    DataFrame right = right_in.share();
    for (const auto& [l, r] : at.doubles) {
        for (Series* c : {&left.columns[l], &right.columns[r]}) {
            // A number and its validity.
            const std::uint64_t bytes =
                static_cast<std::uint64_t>(c->length()) * (sizeof(double) + 1);
            DFTRACER_UTILS_TRY_VOID(work.take(bytes, "compare its rows"));
            DFTRACER_UTILS_TRY(*c,
                               named("asof", try_cast(*c, TypeId::Float64)));
            work.hold(work.data() + bytes);
        }
    }
    dstd::Result<ops::EquiPlan> plan =
        ops::equi_plan(left, right, by, at.left_on, at.right_on, "asof", work);
    if (!plan) return plan.error();
    auto& [lequi, requi, lkeys, rkeys, lorder, rorder, rparts] = *plan;
    const ColumnReader& lts = lkeys.back();
    const ColumnReader& rts = rkeys.back();
    const std::int64_t L = left.num_rows();
    // Two lists of the left rows.
    const std::uint64_t lists = 2 * ops::list_bytes(L);
    DFTRACER_UTILS_TRY_VOID(work.take(lists, "match its rows"));

    RowVector match;
    DFTRACER_UTILS_TRY_VOID(
        named("asof", match.try_assign(static_cast<std::size_t>(L), -1)));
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

    RowVector right_rows;
    DFTRACER_UTILS_TRY_VOID(
        named("asof", right_rows.try_resize(static_cast<std::size_t>(L))));
    for (std::size_t i = 0; i < right_rows.size(); ++i)
        right_rows[i] = match[static_cast<std::size_t>(lorder[i])];
    match.release();
    rorder.release();
    work.hold(work.data() + lists - ops::list_bytes(L) -
              ops::list_bytes(right.num_rows()));
    return ops::gather_joined(at.columns, lorder, right_rows, "asof", work);
}

}  // namespace

dstd::Result<DataFrame> asof(const DataFrame& left, const DataFrame& right,
                             dstd::StringView on,
                             dstd::Span<const dstd::String> by,
                             AsofDirection direction,
                             dstd::Optional<double> tolerance) {
    DFTRACER_UTILS_TRY(const std::uint64_t budget,
                       lazy_internal::eager_budget(0));
    DFTRACER_UTILS_TRY(const AsofPlan plan, plan_asof(left, right, on, by));
    DFTRACER_UTILS_TRY(
        DataFrame out,
        exec::run_eager(
            "asof", left, right, budget,
            [&](exec::EagerWork& work) {
                return asof_in_memory(left, right, plan, by, direction,
                                      tolerance, work);
            },
            [&](const LazyFrame& l, const LazyFrame& r) {
                // A tolerance below zero matches nothing, and a plan takes
                // none.
                const bool is_none = tolerance && !(*tolerance >= 0);
                return l.asof(is_none ? r.head(0) : r, dstd::String(on),
                              dstd::Vector<dstd::String>(by.begin(), by.end()),
                              direction, is_none ? dstd::nullopt : tolerance);
            }));
    index_keep<"asof">(left, out);
    return out;
}

}  // namespace dftracer::utils::dataframe
