// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DUQL_PIPELINE_H
#define DFTRACER_UTILS_DUQL_PIPELINE_H

#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/variant.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/detail/ast.h>
#include <dftracer/utils/duql/explain_mode.h>
#include <dftracer/utils/duql/parser.h>
#include <dftracer/utils/duql/term.h>
#include <dftracer/utils/duql/wildcard.h>

#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>
#include <variant>

namespace dftracer::utils::duql {

/// The fields of a record schema with a time or duration role, each as
/// nanoseconds per unit of its value, the unit of the time role, and the
/// paths bound to the time and duration roles (empty when unbound).
struct Roles {
    dftracer::utils::dstd::StringViewMap<std::int64_t> fields;
    std::int64_t time_ns_per_unit = 1000;
    dstd::String time;
    dstd::String duration;
    /// The record schema's id, for errors.
    dstd::String schema;
    /// The time is ISO-8601 text in the records and microseconds once
    /// decoded, so a condition on it runs after the scan.
    bool time_text = false;
    /// The columns that the scan makes from other fields. No record holds them,
    /// so a condition on one runs after the scan.
    dstd::Vector<dstd::String> made;
};

using TermRef = dstd::SharedPtr<const Term>;

/// A named expression: a derived column, a select item or a distinct key.
struct PipelineItem {
    dstd::String name;
    TermRef term;
    dstd::String text;  ///< The term's duql text, for explain.
};

struct PipelineWhere {
    TermRef condition;
    dstd::String text;
};
struct PipelineSelect {
    dstd::Vector<PipelineItem> items;
};
struct PipelineDrop {
    dstd::Vector<dstd::String> names;
};
/// Each pair is (new name, old name).
struct PipelineRename {
    dstd::Vector<dstd::Pair<dstd::String, dstd::String>> pairs;
};
struct PipelineDerive {
    dstd::Vector<PipelineItem> items;
};
struct PipelineDistinct {
    dstd::Vector<PipelineItem> items;
};
struct PipelineSortKey {
    PipelineItem key;
    bool descending = false;
    bool nulls_first = false;
};
struct PipelineSort {
    dstd::Vector<PipelineSortKey> keys;
};
struct PipelineTake {
    std::int64_t count = 0;
};
struct PipelineSkip {
    std::int64_t count = 0;
};

/// `take n by k1, k2 [sort s]`.
struct PipelineTakeBy {
    std::int64_t count = 0;
    dstd::Vector<PipelineItem> keys;
    dstd::Vector<PipelineSortKey> order;
};

/// `sample n [seed s]`, or `sample p% [seed s]` when `percent`.
struct PipelineSample {
    double amount = 0;
    bool percent = false;
    std::uint64_t seed = 0;
};

enum class AggFn : std::uint8_t {
    Count,
    CountIf,
    Sum,
    Min,
    Max,
    Mean,
    Var,
    Std,
    First,
    Last,
    Quantile,
    Histogram,
    Busy,
    Concurrency,
    Utilization,
    Active,
    CountDistinct,
    Collect,
    Argmax,
    Argmin,
    Sketch,
    Merge,
    Plugin,
    Udaf,
};

inline bool is_occupancy(AggFn fn) {
    return fn == AggFn::Busy || fn == AggFn::Concurrency ||
           fn == AggFn::Utilization || fn == AggFn::Active;
}

/// The name an aggregate function of the parser's table is spelled with; empty
/// for the extension functions, which spell their own label.
dstd::StringView agg_fn_name(AggFn fn);

/// One `name = fn(arg)` of a `group` or `agg` block. `arg` is null for
/// `count()` and the occupancy aggregates; `by` is the second argument of
/// `arg_max` and `arg_min`; `q` is the quantile level. `merged` marks
/// `quantile(merge(arg), q)`, a quantile of the merged stored sketches.
/// PLUGIN runs the registered reducer `plugin` over each group's non-null
/// `arg` values, `params` filling its operands after the column in order.
/// UDAF runs the registered user-defined aggregate named `plugin` over the
/// columns `arg` and then `rest`, one per argument of the call.
struct PipelineAgg {
    dstd::String name;
    AggFn fn = AggFn::Count;
    TermRef arg;
    double q = 0;
    dstd::String text;
    TermRef by;
    bool merged = false;
    dstd::String plugin;
    dstd::Vector<LiteralValue> params;
    dstd::Vector<TermRef> rest;
};

/// `group k { ... }`, or `agg { ... }` with no keys.
struct PipelineGroup {
    dstd::Vector<PipelineItem> keys;
    dstd::Vector<PipelineAgg> aggs;
};

/// `time_range low .. high [overlap]`, in the unit of the time role, and
/// the same window as a condition on the time and duration fields.
/// `low` or `high` is infinite for an open bound.
struct PipelineTimeRange {
    double low = 0;
    double high = 0;
    bool overlap = false;
    TermRef condition;
    dstd::String text;
};

/// `bucket width [every step] [at origin] [fill [mode] [from low to high]]`, in
/// the unit of the time role; keys the next `group` or `agg`. `key` is the
/// bucket start of a record. A range makes `fill` cover the buckets of `low` to
/// `high`.
struct PipelineBucket {
    double width = 0;
    dstd::Optional<double> low;
    dstd::Optional<double> high;
    syntax::FillMode fill_mode = syntax::FillMode::Zero;
    bool fill = false;
    TermRef key;
    dstd::String text;
    dstd::String name = "bucket";
    dstd::Optional<double> every;
    double origin = 0;
};

struct PipelineCallTree {};

/// `session [keys] gap g [max m] [as name]`: `time` reads the time role and
/// `end` the time plus the duration in the time's unit (null without a
/// duration role); `gap` and `span` are in the time role's unit (`span` 0 = no
/// limit).
struct PipelineSession {
    dstd::Vector<PipelineItem> keys;
    TermRef time;
    TermRef end;
    double gap = 0;
    double span = 0;
    dstd::String name;
    dstd::String text;
};

enum class WinFn : std::uint8_t {
    RowNumber,
    Rank,
    DenseRank,
    Lag,
    Lead,
    RunningSum,
    RunningCount,
    Count,
    Sum,
    Min,
    Max,
    Mean,
    First,
    Last,
    Var,
    Std,
    Quantile,
    Histogram,
    RunningMin,
    RunningMax,
    RunningMean,
    Ntile,
    Nth,
    PercentRank,
    CumeDist,
    FillForward,
    CountIf,
    CountDistinct,
    Collect,
    Argmax,
    Argmin,
    Udaf,
};

/// The frame of `over N rows` (`rows` rows ending at the current one) or
/// `over d` (`range`: the rows whose sort key lies in `[k - width, k]`,
/// `width` in the sort key's units).
struct WinFrame {
    bool range = false;
    std::int64_t rows = 0;
    double width = 0;
};

/// One window function call of a `window` block, computed into the hidden
/// column `column`. `arg` is null for the functions that take none;
/// `offset` is the lag or lead distance, the ntile bucket count or the nth
/// position, `q` the quantile level. `fallback` is the lag or lead default
/// past the partition's edge (null: none). UDAF runs the user-defined aggregate
/// named `plugin` over the columns `arg` and then `rest`.
struct PipelineWinCall {
    dstd::String column;
    WinFn fn = WinFn::RowNumber;
    TermRef arg;
    TermRef fallback;
    TermRef by;
    dstd::Optional<WinFrame> frame;
    std::int64_t offset = 1;
    double q = 0;
    dstd::String plugin;
    dstd::Vector<TermRef> rest;
    dstd::String text;
};

/// `window k1, k2 [sort s] { ... }`: each item reads the calls' columns.
struct PipelineWindow {
    dstd::Vector<PipelineItem> keys;
    dstd::Vector<PipelineSortKey> order;
    dstd::Vector<PipelineWinCall> calls;
    dstd::Vector<PipelineItem> items;
};

/// `expand path [as name] [with_index index] [keep_empty]`.
struct PipelineExpand {
    dstd::String path;
    dstd::String name;
    dstd::String index;
    bool keep_empty = false;
};

/// `pivot key [in [values]] { aggs }`; `fixed` when `in` lists the values.
struct PipelinePivot {
    PipelineItem key;
    bool fixed = false;
    dstd::Vector<TConst> values;
    /// Pairs with `values`; a label names that value's column.
    dstd::Vector<dstd::String> labels;
    dstd::Vector<PipelineAgg> aggs;
};

/// The columns that the listed values of `p` give, in aggregate-major order.
dstd::Vector<dstd::String> pivot_columns(const PipelinePivot& p);

/// `unpivot fields as key, value`.
struct PipelineUnpivot {
    dstd::Vector<dstd::String> fields;
    dstd::String key;
    dstd::String value;
};

/// `into name`: every match as a list column.
struct PipelineNest {
    dstd::String name;
};

/// `asof t == column [direction] [within d]`: the row of the side nearest in
/// time. `tolerance` is in the time column's units.
struct PipelineAsof {
    PipelineItem time;
    dstd::String column;
    syntax::AsofDirection direction = syntax::AsofDirection::Backward;
    dstd::Optional<double> tolerance;
};

/// `overlap [into name]`: the rows of the side whose interval
/// `[time, time + duration)` overlaps the row's. The side carries the
/// `time_column` and `duration_column` fields; `scale` converts a duration
/// to the time unit (1 when equal).
struct PipelineOverlap {
    PipelineItem time;
    PipelineItem duration;
    dstd::String time_column;
    dstd::String duration_column;
    double scale = 1;
    dstd::String into;
};

/// `lookup side on k == k2, ... [into name | asof ... | overlap ...]`: each key
/// pairs this row's term with the side's column. Monostate is the plain form.
struct PipelineLookup {
    std::size_t side = 0;
    dstd::String name;
    dstd::Vector<dstd::Pair<PipelineItem, dstd::String>> keys;
    dstd::Variant<dstd::Monostate, PipelineNest, PipelineAsof, PipelineOverlap>
        mode;
    syntax::LookupKind kind = syntax::LookupKind::Left;
};

struct Pipeline;

/// `union (from ...)`: the rows so far, then the rows of `other`.
struct PipelineUnion {
    dstd::SharedPtr<const Pipeline> other;
};

/// A scalar plugin function: the column `arg.name` from `arg`, the column
/// `arg2->name` from `arg2` when set, then the registered series op `op`
/// run batch by batch over `arg.name` in place, its operands filled in
/// signature order from the second column, `scalars` and `str`.
struct PipelinePlugin {
    dstd::String op;
    PipelineItem arg;
    dstd::Optional<PipelineItem> arg2;
    dstd::Vector<LiteralValue> scalars;
    dstd::Optional<dstd::String> str;
    dstd::String text;
};

/// `call op(args)`: the registered table -> table op `op` over the rows so
/// far, its operands after the frame filled in order from `args`. It ends
/// the pipeline.
struct PipelineCall {
    dstd::String op;
    dstd::Vector<LiteralValue> args;
    dstd::String text;
};

/// `sink "name" key "value" ...`: the rows go to the registered sink `name`,
/// with `options` as they are written; `sink trace "path" ...` and
/// `sink table "path" ...` write a DFTracer trace or table at `name`. It ends
/// the pipeline. duql keeps this as data: the sink registry and the writer are
/// the trace layer's.
struct PipelineSink {
    enum class Kind : std::uint8_t { Plugin, Trace, Table };
    Kind kind = Kind::Plugin;
    dstd::String name;
    dstd::Vector<dstd::Pair<dstd::String, dstd::String>> options;
    dstd::String text;
};

using PipelineStage =
    dstd::Variant<PipelineWhere, PipelineSelect, PipelineDrop, PipelineRename,
                  PipelineDerive, PipelineDistinct, PipelineSort, PipelineTake,
                  PipelineSkip, PipelineTakeBy, PipelineSample, PipelineGroup,
                  PipelineTimeRange, PipelineBucket, PipelineCallTree,
                  PipelineWindow, PipelineExpand, PipelinePivot,
                  PipelineUnpivot, PipelineLookup, PipelineUnion,
                  PipelineSession, PipelinePlugin, PipelineCall, PipelineSink>;

/// The records a pipeline reads: every record of the View's files (`all`),
/// the records the View reads (`data`), the records of the file `path`, or
/// the rows of the source row set `side`.
enum class InputKind : std::uint8_t { All, Data, File, Side };

struct Input {
    InputKind kind = InputKind::Data;
    dstd::String path;
    std::size_t side = 0;
};

/// A compiled pipeline over `input`: the leading `where` stages as one scan
/// filter, a leading field-only `select` as the scan projection, and every
/// later stage in order.
struct Pipeline {
    Input input;
    detail::QueryNodePtr filter;  ///< Null when no stage leads with `where`.
    dstd::String filter_text;
    dstd::Vector<dstd::String> scan_select;
    dstd::Vector<PipelineStage> stages;
};

/// A row set a lookup reads: a `let`, or a sub-query named `__sub_<n>`.
/// `key` is its canonical text with parameters bound, for the lookup cache.
struct Side {
    dstd::String name;
    Pipeline pipeline;
    dstd::String key;
    /// A row set the record schema's source declares.
    bool rowset = false;
};

/// A compiled query: the row sets its lookups read, each reading only
/// earlier ones, and the main pipeline. `args_fallback` is the source's:
/// a bare name absent from a record resolves at `args.<name>`.
struct Program {
    dstd::Vector<Side> sides;
    Pipeline main;
    /// The `explain` prefix of the text; the plan is the same either way.
    ExplainMode explain = ExplainMode::None;
    bool args_fallback = false;
};

/// What a loaded plugin registered under a name: a column -> column
/// function, a table -> table function, a column -> value reducer, another
/// kind, or nothing.
enum class PluginKind : std::uint8_t { None, Column, Table, Aggregate, Other };

/// The argument counts a plugin UDF or UDAF takes.
struct UdfArity {
    std::int32_t min_args = 0;
    std::int32_t max_args = 0;
};

/// The plugin functions a compile may call: `kind` of a dotted name, and
/// the loaded plugin namespaces, sorted, for the unknown-name error.
struct PluginCatalog {
    dstd::Function<PluginKind(dstd::StringView)> kind;
    /// The argument counts of the plugin UDF `name`, nullopt for no such UDF.
    dstd::Function<dstd::Optional<UdfArity>(dstd::StringView)> udf;
    /// The argument counts of the user-defined aggregate `name`, nullopt for
    /// no such UDAF.
    dstd::Function<dstd::Optional<UdfArity>(dstd::StringView)> udaf;
    dstd::Vector<dstd::String> namespaces;
};

/// Compile `text` with `params` bound. With `roles`, durations and the time
/// functions convert to the units of the schema's fields; without, they fail.
/// `source` is the members of the record schema's source (`name = pipeline`
/// and `def ...`, separated by `;`): its row sets are names for `from`,
/// arrows and `lookup`, and its macros expand as the query's do, after the
/// query's own and before those on `$DFTRACER_UTILS_DUQL_PATH`. Without
/// `plugins`, every dotted function name is unknown. `leaves` lists the field
/// paths a wildcard path (`a.*.b`) expands to (see wildcard.h), and without it
/// a wildcard is an error.
dftracer::utils::dstd::Expected<Program, DuqlError> compile_program(
    dstd::StringView text, const Params& params, const Roles* roles,
    dstd::StringView source = {}, const PluginCatalog* plugins = nullptr,
    const LeafPaths* leaves = nullptr);

/// Calls `fn` with every term of `p`'s filter and stages, a union's other
/// pipeline included.
void for_each_pipeline_term(const Pipeline& p,
                            const dstd::Function<void(const Term&)>& fn);

template <class F>
void for_each_item_term(dstd::Span<const PipelineItem> items, F&& on) {
    for (const auto& it : items) on(it.term);
}

template <class F>
void for_each_sort_term(dstd::Span<const PipelineSortKey> keys, F&& on) {
    for (const auto& k : keys) on(k.key.term);
}

/// The argument, the `by` argument and the other arguments of an aggregate or a
/// window call.
template <class Call, class F>
void for_each_call_term(const Call& c, F&& on) {
    on(c.arg);
    on(c.by);
    for (const auto& r : c.rest) on(r);
}

/// Calls `on` with the TermRefs a stage reads, in order, for a stage whose
/// terms need no other bookkeeping: where, select, derive, distinct, sort, take
/// by, group, time_range, bucket, pivot and lookup. Any other stage gives none.
template <class Stage, class F>
void for_each_stage_term(const Stage& s, F&& on) {
    if constexpr (std::is_same_v<Stage, PipelineWhere> ||
                  std::is_same_v<Stage, PipelineTimeRange>) {
        on(s.condition);
    } else if constexpr (std::is_same_v<Stage, PipelineSelect> ||
                         std::is_same_v<Stage, PipelineDerive> ||
                         std::is_same_v<Stage, PipelineDistinct>) {
        for_each_item_term(s.items, on);
    } else if constexpr (std::is_same_v<Stage, PipelineSort>) {
        for_each_sort_term(s.keys, on);
    } else if constexpr (std::is_same_v<Stage, PipelineTakeBy>) {
        for_each_item_term(s.keys, on);
        for_each_sort_term(s.order, on);
    } else if constexpr (std::is_same_v<Stage, PipelineGroup>) {
        for_each_item_term(s.keys, on);
        for (const auto& a : s.aggs) for_each_call_term(a, on);
    } else if constexpr (std::is_same_v<Stage, PipelineBucket>) {
        on(s.key);
    } else if constexpr (std::is_same_v<Stage, PipelinePivot>) {
        on(s.key.term);
        for (const auto& a : s.aggs) {
            on(a.arg);
            on(a.by);
        }
    } else if constexpr (std::is_same_v<Stage, PipelineLookup>) {
        for (const auto& k : s.keys) on(k.first.term);
        if (const auto* a = std::get_if<PipelineAsof>(&s.mode))
            on(a->time.term);
        if (const auto* o = std::get_if<PipelineOverlap>(&s.mode)) {
            on(o->time.term);
            on(o->duration.term);
        }
    }
}

/// The parameter value `text` spells as a duql literal: a number (with an
/// optional `-`), a string, `true`, `false`, or a list of them such as
/// `["a", "b"]`.
dftracer::utils::dstd::Expected<ParamValue, DuqlError> parse_param(
    dstd::StringView text);

}  // namespace dftracer::utils::duql

#endif  // DFTRACER_UTILS_DUQL_PIPELINE_H
