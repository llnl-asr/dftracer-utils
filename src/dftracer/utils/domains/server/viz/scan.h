// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SCAN_H
#define DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SCAN_H

// Shared viz scan/query plumbing: event ts normalization, the duration
// threshold and target-file selection. Internal to the server.

#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz/record_event.h>
#include <dftracer/utils/domains/server/viz/request_filter.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/builtin_field.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/trace/views/view_definition.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <utility>
#include <variant>

namespace dftracer::utils::domains::server {

using trace::views::ViewDefinition;

// A whole number in a JSON text and its place there.
struct NumberAt {
    std::size_t at;
    std::size_t size;
    EventWhole value;
};

// The "ts" and "dur" of the root of an event, each only as a whole number. The
// first member of a name is its value.
struct RootTimes {
    dstd::Optional<NumberAt> ts;
    dstd::Optional<NumberAt> dur;
};

inline RootTimes root_times(dstd::StringView event_json) {
    thread_local json::Document document;
    RootTimes out;
    auto root = document.parse(event_json);
    if (!root || root->type() != json::Value::Type::Object) return out;
    const char* const begin = root->raw().data();
    const std::size_t lead = event_json.find('{');
    bool has_ts = false;
    bool has_dur = false;
    root->for_each_member([&](dstd::StringView key, json::Value v) {
        const bool is_ts = key == "ts";
        if (!is_ts && key != "dur") return;
        if (std::exchange(is_ts ? has_ts : has_dur, true)) return;
        const auto whole = event_whole(v);
        if (!whole) return;
        const dstd::StringView token = v.raw();
        (is_ts ? out.ts : out.dur) =
            NumberAt{lead + static_cast<std::size_t>(token.data() - begin),
                     token.size(), *whole};
    });
    if (root->is_malformed()) return {};
    return out;
}

/// Normalize a Chrome Trace Event JSON string: subtract `offset` (native units)
/// from "ts" and scale ts/dur from the trace's native unit `metric` into
/// microseconds. The text stays as it is when its "ts" is no whole number. For
/// a US trace this only subtracts the offset (scaling is identity).
inline dstd::String normalize_event_ts(dstd::String event_json,
                                       std::uint64_t offset,
                                       TraceIndex::TimeMetric metric) {
    using dftracer::utils::trace::scale_between;
    using TM = TraceIndex::TimeMetric;
    const auto [ts, dur] = root_times(event_json);
    if (!ts) return event_json;
    const auto set_ts = [&] {
        const std::uint64_t old = ts->value.is_negative ? 0 : ts->value.bits;
        event_json.replace(
            ts->at, ts->size,
            dstd::to_string(scale_between(metric, TM::Us,
                                          old >= offset ? old - offset : 0)));
    };
    const auto set_dur = [&] {
        if (metric == TM::Us || !dur || dur->value.is_negative) return;
        event_json.replace(
            dur->at, dur->size,
            dstd::to_string(scale_between(metric, TM::Us, dur->value.bits)));
    };
    // The later one first, so that the place of the other holds.
    if (dur && dur->at > ts->at) {
        set_dur();
        set_ts();
    } else {
        set_ts();
        set_dur();
    }
    return event_json;
}

/// Compute the minimum event duration threshold for a given summary level.
/// Level 1 = full detail, higher levels filter shorter events.
inline double duration_threshold(double begin, double end, unsigned level,
                                 unsigned viewport_width = 1920) {
    if (level <= 1) return 0.0;
    double range = end - begin;
    return range /
           (static_cast<double>(viewport_width) * static_cast<double>(level));
}

/// Parsed and normalized time window shared by the /viz handlers.
struct VizWindow {
    double begin;              ///< Absolute native time for the scan predicate.
    double end;                ///< Absolute native time for the scan predicate.
    double original_begin;     ///< Client-sent value (normalized us).
    double original_end;       ///< Client-sent value (normalized us).
    std::uint64_t shown_min;   ///< First native time of what is shown, or 0.
    std::uint64_t global_min;  ///< shown_min, or 0 when normalization is off.
    bool normalize;
};

/// Parse begin/end, validate the optional duql filter, then apply timestamp
/// normalization and native-unit conversion so begin/end are absolute native
/// timestamps for the scan. Returns a bad_request response when the query is
/// malformed. Callers keep their own required-parameter checks and any
/// per-handler extras (summary/lookback/min_dur/group_by).
// A bad request when `query` is not a duql filter; an endpoint takes no
// pipeline stage.
inline dstd::Optional<HttpResponse> refuse_duql(dstd::StringView query,
                                                dstd::StringView endpoint) {
    if (query.empty() || duql::try_parse(query)) return dstd::nullopt;
    if (const auto stage = duql::first_stage_after_filter(query);
        !stage.empty())
        return HttpResponse::bad_request(
            dstd::fmt<"endpoint {} takes a filter; stages such as '{}' are "
                      "not supported here">(endpoint, stage));
    return HttpResponse::bad_request(dstd::fmt<"Invalid duql: {}">(query));
}

/// @p v as a uint64: NaN and values below 0 give 0, values past the range
/// give the largest uint64.
inline std::uint64_t saturate_u64(double v) {
    if (!(v > 0)) return 0;
    if (v >= 18446744073709551616.0)
        return std::numeric_limits<std::uint64_t>::max();
    return static_cast<std::uint64_t>(v);
}

/// @p v as an int64: NaN gives 0 and values past the
/// range give the nearest end.
inline std::int64_t saturate_i64(double v) {
    if (v != v) return 0;
    if (v >= 9223372036854775808.0)
        return std::numeric_limits<std::int64_t>::max();
    if (v < -9223372036854775808.0)
        return std::numeric_limits<std::int64_t>::min();
    return static_cast<std::int64_t>(v);
}

/// @p us microseconds in the trace's native unit, as TraceIndex::us_to_native
/// gives for a whole value, also for a negative or outsized one. A
/// microsecond trace keeps the value as it is.
inline double us_to_native_value(const TraceIndex& index, double us) {
    const double unit = static_cast<double>(
        dftracer::utils::trace::time_metric_ns_per_unit(index.time_metric()));
    if (unit == 1000) return us;
    const double whole = std::trunc(us);
    return unit <= 1000 ? whole * (1000 / unit)
                        : std::floor(whole / (unit / 1000));
}

inline dftracer::utils::dstd::Expected<VizWindow, HttpResponse>
parse_viz_window(const QueryParams& params, TraceIndex& index,
                 dstd::StringView endpoint) {
    double begin = params.get_double("begin", 0);
    double end = params.get_double("end", 0);
    auto query = params.get("duql");
    if (auto refused = refuse_duql(query, endpoint))
        return dftracer::utils::dstd::Unexpected(std::move(*refused));

    auto ts_norm_param = params.get("ts_normalize");
    bool normalize = ts_norm_param.empty() || ts_norm_param != "0";
    const auto shown = index.shown_range(params);
    const std::uint64_t shown_min = shown.valid ? shown.min_timestamp_us : 0;
    const std::uint64_t global_min = normalize ? shown_min : 0;
    double original_begin = begin;
    double original_end = end;
    if (index.time_metric() != TraceIndex::TimeMetric::Us) {
        begin = us_to_native_value(index, begin);
        end = us_to_native_value(index, end);
    }
    if (normalize && global_min > 0) {
        begin += static_cast<double>(global_min);
        end += static_cast<double>(global_min);
    }
    // Checked after the unit change, which can scale a large bound past the
    // double range.
    if (!std::isfinite(begin) || !std::isfinite(end) ||
        !std::isfinite(end - begin) ||
        !std::isfinite(original_end - original_begin))
        return dftracer::utils::dstd::Unexpected(HttpResponse::bad_request(
            "begin and end must be finite numbers with a finite span"));
    return VizWindow{begin,     end,        original_begin, original_end,
                     shown_min, global_min, normalize};
}

/// parse_viz_window for an endpoint that needs both `begin` and `end`.
inline dftracer::utils::dstd::Expected<VizWindow, HttpResponse>
require_viz_window(const QueryParams& params, TraceIndex& index,
                   dstd::StringView endpoint) {
    if (!params.has("begin") || !params.has("end"))
        return dftracer::utils::dstd::Unexpected(HttpResponse::bad_request(
            "Missing required parameters: begin, end"));
    return parse_viz_window(params, index, endpoint);
}

/// The key of a response in the viz result cache.
inline dstd::String viz_cache_key(const HttpRequest& req,
                                  const QueryParams& params) {
    return dstd::fmt<"{}?{}">(req.path, params.canonical_key());
}

/// `body` as the response, or its error. It is cached unless the request was
/// cancelled, which can leave it incomplete.
inline HttpResponse cached_ok(const HttpRequest& req, TraceIndex& index,
                              dstd::StringView key,
                              dstd::Result<dstd::String> body) {
    if (body && !req.cancel_token.cancelled())
        index.viz_cache().put(dstd::String(key), *body);
    return HttpResponse::from_body(std::move(body));
}

/// A process and thread, as a hash key.
struct PidTid {
    EventWhole pid;
    EventWhole tid;
    auto operator<=>(const PidTid&) const = default;
};

struct PidTidHash {
    std::uint64_t operator()(const PidTid& k) const noexcept {
        std::uint64_t h =
            dftracer::utils::dstd::hash::FNV1A_OFFSET_BASIS_LEGACY;
        h = (h ^ k.pid.bits) * dftracer::utils::dstd::hash::FNV1A_PRIME;
        h = (h ^ k.tid.bits) * dftracer::utils::dstd::hash::FNV1A_PRIME;
        return h;
    }
};

/// The whole number that all of @p text spells, as a filter reads it.
inline dstd::Optional<EventWhole> whole_from(dstd::StringView text) {
    const auto number = duql::number_from_text(text);
    if (!number) return dstd::nullopt;
    if (const auto* i = std::get_if<std::int64_t>(&*number)) return *i;
    if (const auto* u = std::get_if<std::uint64_t>(&*number)) return *u;
    return dstd::nullopt;
}

/// The `pid` and `tid` parameters. An empty one takes every id, and one that is
/// no whole number takes none.
class PidTidFilter {
   public:
    explicit PidTidFilter(const QueryParams& params)
        : pid_(params.get("pid")), tid_(params.get("tid")) {}

    bool takes(EventWhole pid, EventWhole tid) const {
        return pid_.takes(pid) && tid_.takes(tid);
    }

   private:
    struct Wanted {
        bool is_any;
        dstd::Optional<EventWhole> id;

        explicit Wanted(dstd::StringView text)
            : is_any(text.empty()), id(whole_from(text)) {}
        bool takes(EventWhole v) const { return is_any || id == v; }
    };

    Wanted pid_;
    Wanted tid_;
};

/// The `limit` parameter, with 0 for none; a negative value is none too.
inline int viz_limit(const QueryParams& params) {
    return std::max(0, params.get_int("limit", 0));
}

// Select the files to scan: the explicit ?file= or all indexed files, then drop
// files whose cached time bounds don't overlap [begin, end]. Pure/synchronous.
inline dstd::Vector<const TraceIndex::FileInfo*> select_viz_target_files(
    TraceIndex& index, const QueryParams& params, double begin, double end) {
    auto target_files = collect_candidate_files(index, params);

    // An explicit ?file= is a direct request for that file; never drop it on
    // cached time bounds (which can be wrong, e.g. multi-node clock skew).
    if (!params.get("file").empty()) return target_files;

    dstd::Vector<const TraceIndex::FileInfo*> filtered;
    filtered.reserve(target_files.size());
    for (auto* fi : target_files) {
        // An empty file has no time role to window on.
        if (fi->compressed_size == 0) continue;
        filtered.push_back(fi);
    }
    target_files = std::move(filtered);

    if (begin > 0 || end > 0) {
        dstd::Vector<const TraceIndex::FileInfo*> in_window;
        in_window.reserve(target_files.size());
        for (auto* fi : target_files) {
            if (fi->min_timestamp_us == 0 && fi->max_timestamp_us == 0) {
                in_window.push_back(fi);
                continue;
            }
            double fi_min = static_cast<double>(fi->min_timestamp_us);
            double fi_max = static_cast<double>(fi->max_timestamp_us);
            if (fi_max < begin || fi_min > end) continue;
            in_window.push_back(fi);
        }
        target_files = std::move(in_window);
    }
    return target_files;
}

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SCAN_H
