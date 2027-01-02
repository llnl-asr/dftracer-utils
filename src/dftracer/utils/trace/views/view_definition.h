// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_VIEW_DEFINITION_H
#define DFTRACER_UTILS_TRACE_VIEWS_VIEW_DEFINITION_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/duql/types.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/time_metric.h>

#include <utility>

namespace dftracer::utils::trace::views {

using dftracer::utils::duql::Query;

// A uint64 in microseconds can round up to 2^64 when read as a double.
inline bool is_role_time(trace::index::FieldType field, bool is_text,
                         double micros, bool is_exact_uint = false) {
    return (field == trace::index::FieldType::String) == is_text &&
           (is_exact_uint || (micros >= 0 && micros < 0x1p64));
}

/// Named view definition with optional query filter.
struct ViewDefinition {
    dstd::String name;            ///< View name.
    dstd::String description;     ///< Human-readable description.
    dstd::Optional<Query> query;  ///< Event filter (nullopt = match all).
    /// The conditions of `query` that bound `time_path`, by themselves.
    dstd::Optional<Query> time_query;
    /// Return ph=4 metadata records; they bypass `query` unless one of the
    /// two flags below is set.
    bool include_metadata = false;
    /// The scan returns metadata records alone (phase("metadata")), filtered
    /// by `query`.
    bool filter_metadata = false;
    /// Metadata records are rows the query filters, as data events are
    /// (`all`). The recipe key "all" sets this and `include_metadata`.
    bool metadata_records = false;
    /// Keep data records by time: those with begin <= ts < end, or, with
    /// `window_overlap`, those whose [ts, ts + dur) overlaps [begin, end).
    /// Metadata records are not windowed. nullopt keeps every record.
    dstd::Optional<dstd::Pair<TimeBound, TimeBound>> window;
    bool window_overlap = false;
    /// Decode records by exact JSON path (decode_record) rather than as
    /// dftracer events.
    bool by_path = false;
    /// With `by_path`, the paths to decode, sorted and unique; empty decodes
    /// every leaf.
    dstd::Vector<dstd::String> paths;
    /// With `by_path`, the files' record schema (registered, so it lives for
    /// the process); decoding converts its fields and binds its roles.
    const dftracer::utils::trace::index::RecordSchema* record_schema = nullptr;
    /// With `record_schema`, the declared field at each of `paths` (null when
    /// undeclared), aligned with `paths`.
    dstd::Vector<const dftracer::utils::trace::index::FieldSpec*> path_fields;
    /// The fields `window` reads, and microseconds per unit of each; empty
    /// reads "ts" and "dur" in microseconds.
    dstd::String time_path;
    dstd::String duration_path;
    double time_factor = 1;
    double duration_factor = 1;
    trace::index::FieldType time_type = trace::index::FieldType::Int;
    /// A bare name a record lacks reads the field of that name under `args`
    /// (the record schema's `args_fallback`).
    bool args_fallback = true;
    /// How a filter reads the fields of a record: those of a dftracer record
    /// have the types of duql::read_builtin. `line` and
    /// `unfit` are as in FieldRules.
    duql::FieldRules field_rules(std::uint16_t* unfit,
                                 dstd::StringView line = {}) const {
        return {args_fallback, !by_path, line, unfit};
    }
    /// The duql::field_bit() of each built-in field, other than those that
    /// `query` and `window` read, whose values the scan is for. The scan counts
    /// the ones that do not fit their field.
    std::uint16_t reads_builtins = 0;
    /// Drop lines that lack the query's byte needles before parsing them
    /// (trace::index::plan::Prefilter). Results are the same either way.
    bool prefilter = true;

    ViewDefinition& with_name(dstd::StringView n);
    ViewDefinition& with_description(dstd::StringView d);
    /// Set query from a DSL string. Silently ignored if parse fails.
    ViewDefinition& with_query(dstd::StringView query_str);
    /// As above, with `$name` in the text read from `params`.
    ViewDefinition& with_query(dstd::StringView query_str,
                               const duql::Params& params);
    ViewDefinition& with_query(Query q);

    dstd::String to_json() const;
    static ViewDefinition from_json(dstd::StringView json);

    /// POSIX/STDIO I/O operations.
    static ViewDefinition io_view();
    /// AI/HPC compute and framework operations.
    static ViewDefinition compute_view();
    /// DLIO benchmark operations.
    static ViewDefinition dlio_view();
};

}  // namespace dftracer::utils::trace::views

#endif  // DFTRACER_UTILS_TRACE_VIEWS_VIEW_DEFINITION_H
