// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/ops/ops_common.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::dataframe {

static dstd::Result<DataFrame> interval_raw(
    const DataFrame& left, const DataFrame& right, dstd::StringView point,
    dstd::StringView lo, dstd::StringView hi, dstd::Span<const dstd::String> by,
    bool outer) {
    const dstd::Result<std::size_t> p =
        ops::column_named(left, point, "interval");
    if (!p) return p.error();
    const dstd::Result<std::size_t> lo_col =
        ops::column_named(right, lo, "interval");
    if (!lo_col) return lo_col.error();
    const dstd::Result<std::size_t> hi_col =
        ops::column_named(right, hi, "interval");
    if (!hi_col) return hi_col.error();
    const std::size_t p_at = *p;
    const std::size_t lo_at = *lo_col;
    const std::size_t hi_at = *hi_col;
    const TypeId type = left.columns[p_at].type();
    if (type != right.columns[lo_at].type() ||
        type != right.columns[hi_at].type())
        return invalid_argument<"interval: point/lo/hi types differ">();
    if (!ColumnReader::supports(type) ||
        ColumnReader(left.columns[p_at]).is_bytes())
        return invalid_argument<
            "interval: point/lo/hi columns must be numeric">();
    dstd::Vector<std::size_t> skip{lo_at, hi_at};
    if (auto added = ops::add_equi_columns(left, right, by, "interval", skip);
        !added)
        return added.error();

    dstd::Result<ops::EquiPlan> plan =
        ops::equi_plan(left, right, by, p_at, lo_at, "interval");
    if (!plan) return plan.error();
    const auto& [lequi, requi, lkeys, rkeys, lorder, rorder, rparts] = *plan;
    const ColumnReader& points = lkeys.back();
    const ColumnReader& los = rkeys.back();
    const ColumnReader his(right.columns[hi_at]);

    RowVector left_rows;
    RowVector right_rows;
    TaskRefusals refused;
    const auto add_pair = [&](std::int64_t left_row, std::int64_t right_row) {
        if (refused.push(left_rows, left_row))
            refused.push(right_rows, right_row);
    };
    // A min-heap on hi holds the intervals that started at or before the
    // point; those that ended before it are dropped, so the rest contain it.
    const auto hi_greater = [&](std::int64_t x, std::int64_t y) {
        return his.compare(x, y) > 0;
    };
    RowVector active;
    RowVector ordered;
    ops::for_each_left_group(
        *plan, [&](std::int64_t li, std::int64_t lj, bool matched,
                   std::int64_t rstart, std::int64_t rloend) {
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
                            if (!refused.push(active, rr)) return;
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
                    if (!refused.granted(ordered.try_resize(active.size())))
                        return;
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
    return ops::join_columns(left, right, skip, left_rows, right_rows,
                             "interval");
}

dstd::Result<DataFrame> interval(const DataFrame& left, const DataFrame& right,
                                 dstd::StringView point, dstd::StringView lo,
                                 dstd::StringView hi,
                                 dstd::Span<const dstd::String> by,
                                 bool outer) {
    dstd::Result<DataFrame> out =
        interval_raw(left, right, point, lo, hi, by, outer);
    if (out) index_keep<"interval">(left, *out);
    return out;
}
}  // namespace dftracer::utils::dataframe
