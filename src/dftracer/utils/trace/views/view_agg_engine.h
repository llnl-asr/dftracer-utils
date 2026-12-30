// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_VIEW_AGG_ENGINE_H
#define DFTRACER_UTILS_TRACE_VIEWS_VIEW_AGG_ENGINE_H

#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_plan.h>

// View -> dataframe engine aggregation convergence: every group_by/agg (and
// global) View aggregation runs through the dataframe engine's streaming
// group_by. run_collect_via_engine itself is declared (as a friend of View) in
// view.h; this header adds the finalize/prepare helpers.
namespace dftracer::utils::trace::index::plan {
class GroupResolver;
}  // namespace dftracer::utils::trace::index::plan

namespace dftracer::utils::trace::views::detail {

/// Finalize a raw engine AggState (key layout [time_bucket?, group_by...] with
/// value/text/dyn specs in engine order) to the result DataFrame, applying the
/// same key rendering, resolver relabel, busy_cell_us column and dyn column
/// fixes as the streaming scan path - so a rollup-served result matches a fresh
/// scan byte-for-byte. `plan` supplies the grouping/resolver/occupancy context.
/// The columns an aggregation of `plan` produces, from finalizing an empty
/// state through the same path, so no trace is read. A column whose type
/// follows its input's (sum, sumsq, min, max, argmax) is Unknown.
/// dstd::nullopt for auto_numeric_metrics, whose columns depend on the data.
dstd::Optional<dftracer::utils::dataframe::Schema> aggregated_output_schema(
    const ViewPlan& plan);

dstd::Result<dftracer::utils::dataframe::DataFrame> finalize_engine_result(
    const dftracer::utils::dataframe::AggState& state, const ViewPlan& plan);

/// finalize_engine_result for the state of a run of `plan`. A state that no
/// event reached first takes the types of the columns from a run over no rows,
/// so its answer has the types of one with events.
coro::CoroTask<dstd::Result<dftracer::utils::dataframe::DataFrame>>
finalize_scan_result(dftracer::utils::dataframe::AggState& state,
                     const ViewPlan& plan);
/// The answer of an aggregation of `plan` with no row. It reads no event: the
/// types are those that the scans of the plan noted.
coro::CoroTask<dstd::Result<dataframe::DataFrame>> aggregated_no_rows(
    const ViewPlan& plan);
/// Aggregate the scan itself, without using cached aggregates.
coro::CoroTask<dstd::Result<dataframe::DataFrame>> collect_frames(
    const ViewPlan& plan);

/// Whether a rollup must count producer calls separately from trace rows.
bool counts_producer_calls(const ViewPlan& plan);

/// Whether an aggregation of `plan` reads every event overlapping its window
/// (a windowed occupancy aggregate) rather than those starting in it.
bool scans_by_overlap(const ViewPlan& plan);

/// Scan `plan` through the engine group-by and return the mergeable partial
/// (fine-grain, key layout [time_bucket?, group_by...]) before finalizing. The
/// unit persisted as a rollup and merged across distributed ranks; finalize
/// with finalize_engine_result or coarsen with agg_regroup.
coro::CoroTask<dstd::Result<dftracer::utils::dataframe::AggStatePtr>>
build_engine_agg_state(const ViewPlan& plan);

/// One dyn (auto_numeric_metrics) output column needing a post-finalize fix: a
/// Pct on an absent arg reads an empty sketch (NaN -> 0), a Count is folded as
/// a present-count (Int64) but the dyn convention is Float64.
struct DynFix {
    dstd::String out;
    bool pct = false;
    bool count = false;
};

/// The engine group-by inputs for a bucket-resolved plan: the raw scan
/// LazyFrame with its hidden key/scale columns, the group key column names, the
/// fixed gaggs in [value, text] order, and the name-keyed dyn side-table
/// reductions (auto_numeric_metrics) plus the column-name tag they carry.
struct EnginePrep {
    dstd::Optional<dftracer::utils::dataframe::LazyFrame> lf;
    dstd::Vector<dstd::String> group_key_names;
    dstd::Vector<dftracer::utils::dataframe::GroupAgg> gaggs;
    dstd::Vector<dftracer::utils::dataframe::AggDynSpec> dyn_specs;
    dstd::String dyn_prefix;
};

/// The one derivation of a ViewPlan's aggregation into engine terms, shared by
/// prepare_engine_group (builds the LazyFrame via exprs) and
/// build_agg_input_frame (builds the same columns from an event chunk in C++).
/// Holds the raw-scan select and base time_scale, the final key column names,
/// the fixed gaggs (value then text), the dyn reductions, and the key/value
/// transforms both paths apply on top of the base frame.
struct AggInputSpec {
    dstd::Vector<dstd::String> select;  ///< build_row_frame select tokens
    /// The plan's computed columns, each expression positional against
    /// `select`, appended (or replacing a same-named column) before grouping.
    struct Computed {
        dstd::String name;
        dftracer::utils::dataframe::Expr expr;
    };
    dstd::Vector<Computed> computed;
    double base_time_scale = 1.0;  ///< time_scale passed to build_row_frame
    bool emit_dyn = false;         ///< append build_dyn_numeric_columns
    bool by_path = false;          ///< columns named by path

    dstd::Vector<dstd::String> group_key_names;  ///< final key column names
    dstd::Vector<dftracer::utils::dataframe::GroupAgg> gaggs;
    dstd::Vector<dftracer::utils::dataframe::AggDynSpec> dyn_specs;
    dstd::String dyn_prefix;

    /// cat key(s) lowercased for grouping only; the base column to lower into
    /// the hidden CAT_KEY_COL, or empty when no non-transformed cat key.
    dstd::String cat_lower_src;
    /// Group-key value transforms (dirname/basename/lower/bucket): read
    /// `src_col` from the base frame, resolve+transform each cell into
    /// `out_col`.
    struct Transform {
        GroupKey gk;
        dstd::String src_col;
        dstd::String out_col;
    };
    dstd::Vector<Transform> transforms;
    bool transform_wants_resolver = false;

    struct TimeBucket {
        dstd::String src_col;
        double scale = 1.0;
        std::int64_t width = 0;
        std::int64_t origin = 0;
    };
    TimeBucket bucket;

    /// Unrounded ts/dur/te rescale (agg_fold.h field_scaled), each into its
    /// hidden SCALED_* column; an empty source name skips that field.
    double value_scale = 1.0;
    dstd::String scale_ts_src, scale_dur_src, scale_te_src;
};

/// Derive the shared aggregation input spec for a bucket-resolved,
/// schema-ensured `plan`. The error is that of an index that cannot be read.
dstd::Result<AggInputSpec> make_agg_input_spec(const ViewPlan& plan);

/// Build the engine group-by input frame for one event chunk exactly as the
/// streaming path's morsel-plus-exprs would: build_row_frame over
/// `spec.select`, the optional dyn columns, then the cat-lower /
/// group-transform / time-bucket / value-scale columns `spec` describes.
/// `resolver` is required only when `spec.transform_wants_resolver`. The result
/// feeds agg_accumulate_chunk with `spec.group_key_names`, the gagg value
/// names, and `spec.dyn_prefix`. The error is that of a computed column.
dstd::Result<dftracer::utils::dataframe::DataFrame> build_agg_input_frame(
    dstd::Span<const FoldEvent> events,
    const dftracer::utils::dstd::StringIntern& intern, const AggInputSpec& spec,
    const dftracer::utils::trace::index::plan::GroupResolver* resolver);

/// The base trace field a group-agg value column name reduces over, inverting
/// the scaled-column rename make_agg_input_spec applies (SCALED_{TS,DUR,TE} map
/// back to ts/dur/te); any other name is returned unchanged. The tier's seed
/// path uses this to fill a value column's FieldStat from the stored metric for
/// the underlying field.
dstd::String agg_value_base_field(dstd::StringView value_name);

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_VIEW_AGG_ENGINE_H
