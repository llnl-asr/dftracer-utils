// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/ops/ops_common.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

// Where the two tables of an interval join have what it reads, and what it
// gives.
struct IntervalPlan {
    std::size_t point = 0;
    std::size_t lo = 0;
    std::size_t hi = 0;
    ops::JoinColumns columns;
};

// Finds each error that the rows do not decide.
dstd::Result<IntervalPlan> plan_interval(const DataFrame& left,
                                         const DataFrame& right,
                                         dstd::StringView point,
                                         dstd::StringView lo,
                                         dstd::StringView hi,
                                         dstd::Span<const dstd::String> by) {
    IntervalPlan plan;
    DFTRACER_UTILS_TRY(plan.point, ops::column_named(left, point, "interval"));
    DFTRACER_UTILS_TRY(plan.lo, ops::column_named(right, lo, "interval"));
    DFTRACER_UTILS_TRY(plan.hi, ops::column_named(right, hi, "interval"));
    const TypeId type = left.columns[plan.point].type();
    if (type != right.columns[plan.lo].type() ||
        type != right.columns[plan.hi].type())
        return invalid_argument<"interval: point/lo/hi types differ">();
    if (!ColumnReader::supports(type) || is_bytes_type(type))
        return invalid_argument<
            "interval: point/lo/hi columns must be numeric">();
    dstd::Vector<std::size_t> skip{plan.lo, plan.hi};
    DFTRACER_UTILS_TRY_VOID(
        ops::add_equi_columns(left, right, by, "interval", skip));
    for (const DataFrame* side : {&left, &right}) {
        const auto views = ops::views_of(*side, by, "interval");
        if (!views) return views.error();
    }
    DFTRACER_UTILS_TRY(plan.columns,
                       ops::join_columns(left, right, skip, "interval"));
    return plan;
}

dstd::Result<DataFrame> interval_in_memory(const DataFrame& left,
                                           const DataFrame& right,
                                           const IntervalPlan& at,
                                           dstd::Span<const dstd::String> by,
                                           bool outer, exec::EagerWork& work) {
    dstd::Result<ops::EquiPlan> plan =
        ops::equi_plan(left, right, by, at.point, at.lo, "interval", work);
    if (!plan) return plan.error();
    auto& [lequi, requi, lkeys, rkeys, lorder, rorder, rparts] = *plan;
    const ColumnReader& points = lkeys.back();
    const ColumnReader& los = rkeys.back();
    const ColumnReader his(right.columns[at.hi]);

    RowVector left_rows;
    RowVector right_rows;
    TaskRefusals refused;
    const auto add_pair = [&](std::int64_t left_row, std::int64_t right_row) {
        if (work.push(refused, left_rows, left_row))
            work.push(refused, right_rows, right_row);
    };
    // A min-heap on hi holds the intervals that started at or before the
    // point; those that ended before it are dropped, so the rest contain it.
    const auto hi_greater = [&](std::int64_t x, std::int64_t y) {
        return his.compare(x, y) > 0;
    };
    RowVector active;
    RowVector ordered;
    ops::for_each_left_group(*plan, [&](std::int64_t li, std::int64_t lj,
                                        bool matched, std::int64_t rstart,
                                        std::int64_t rloend) {
        active.clear();
        bool dirty = true;
        std::int64_t add = rstart;
        for (std::int64_t a = li; a < lj && !refused.is_set(); ++a) {
            const std::int64_t lr = lorder[static_cast<std::size_t>(a)];
            const bool has_point = matched && !points.is_missing(lr);
            if (has_point) {
                while (add < rloend &&
                       los.compare(rorder[static_cast<std::size_t>(add)],
                                   points, lr) <= 0) {
                    const std::int64_t rr =
                        rorder[static_cast<std::size_t>(add)];
                    if (!his.is_missing(rr)) {
                        if (!work.push(refused, active, rr)) return;
                        std::push_heap(active.begin(), active.end(),
                                       hi_greater);
                        dirty = true;
                    }
                    ++add;
                }
                while (!active.empty() &&
                       his.compare(active[0], points, lr) < 0) {
                    std::pop_heap(active.begin(), active.end(), hi_greater);
                    active.resize(active.size() - 1);
                    dirty = true;
                }
            }
            if (!has_point || active.empty()) {
                if (outer) add_pair(lr, -1);
                continue;
            }
            if (dirty) {
                if (!refused.granted(work.make_room(ordered, active.size())))
                    return;
                ordered.resize(active.size());
                std::copy(active.begin(), active.end(), ordered.begin());
                std::sort(ordered.begin(), ordered.end(),
                          [&](std::int64_t x, std::int64_t y) {
                              int c = los.compare(x, y);
                              if (c != 0) return c < 0;
                              c = his.compare(x, y);
                              if (c != 0) return c < 0;
                              return x < y;
                          });
                dirty = false;
            }
            for (const std::int64_t rr : ordered) add_pair(lr, rr);
        }
    });
    DFTRACER_UTILS_TRY_VOID(named("interval", refused.result()));
    for (RowVector* list : {&active, &ordered, &lorder, &rorder}) {
        work.hold(work.data() - list->capacity() * sizeof(std::int64_t));
        list->release();
    }
    return ops::gather_joined(at.columns, left_rows, right_rows, "interval",
                              work);
}

}  // namespace

dstd::Result<DataFrame> interval(const DataFrame& left, const DataFrame& right,
                                 dstd::StringView point, dstd::StringView lo,
                                 dstd::StringView hi,
                                 dstd::Span<const dstd::String> by,
                                 bool outer) {
    DFTRACER_UTILS_TRY(const std::uint64_t budget,
                       lazy_internal::eager_budget(0));
    DFTRACER_UTILS_TRY(const IntervalPlan plan,
                       plan_interval(left, right, point, lo, hi, by));
    DFTRACER_UTILS_TRY(
        DataFrame out,
        exec::run_eager(
            "interval", left, right, budget,
            [&](exec::EagerWork& work) {
                return interval_in_memory(left, right, plan, by, outer, work);
            },
            [&](const LazyFrame& l, LazyFrame r) {
                return l.interval(
                    std::move(r), dstd::String(point), dstd::String(lo),
                    dstd::String(hi),
                    dstd::Vector<dstd::String>(by.begin(), by.end()), outer);
            }));
    index_keep<"interval">(left, out);
    return out;
}
}  // namespace dftracer::utils::dataframe
