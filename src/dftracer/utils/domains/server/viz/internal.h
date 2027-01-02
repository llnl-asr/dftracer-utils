// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_VIZ_INTERNAL_H
#define DFTRACER_UTILS_DOMAINS_SERVER_VIZ_INTERNAL_H

// Helpers shared across the viz_api modules (handlers + summary builder).
// Internal to the server; not installed.

#include <dftracer/utils/domains/server/answer_room.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/json_builder.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz/record_event.h>
#include <dftracer/utils/domains/server/viz/scan.h>
#include <dftracer/utils/domains/server/viz_summary.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/trace/io_call.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <simdjson.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>

namespace dftracer::utils::domains::server {

// The number of the member `key` of `root`.
inline dstd::Optional<double> event_number(simdjson::dom::element root,
                                           dstd::StringView key) {
    const auto v = root[key];
    if (v.error()) return dstd::nullopt;
    const auto whole = event_whole(v.value_unsafe());
    return whole ? dstd::Optional<double>(whole->as_double()) : dstd::nullopt;
}

inline dstd::Optional<EventWhole> event_id(simdjson::dom::element root,
                                           dstd::StringView key) {
    const auto v = root[key];
    if (v.error()) return dstd::nullopt;
    return event_whole(v.value_unsafe());
}

// The id that an arg holds, which may be any number.
inline EventWhole arg_id(simdjson::dom::element v) {
    if (const auto whole = event_whole(v)) return *whole;
    const double number = json::json_number(v);
    return number < 0 ? EventWhole(saturate_i64(number))
                      : EventWhole(saturate_u64(number));
}

// The number `v` holds as a double: an integer or a real, a signed infinity
// for one too large for a double; 0 for anything else.
inline double value_number(json::Value& v) {
    switch (v.type()) {
        case json::Value::Type::Int: {
            const auto i = v.as_int();
            return i ? static_cast<double>(*i) : 0;
        }
        case json::Value::Type::Double: {
            const auto d = v.as_double();
            return d ? *d : 0;
        }
        default:
            return 0;
    }
}

// What a record adds to the I/O counts. A record of no I/O category is not
// counted, so a trace that holds the library call and the kernel call of one
// read counts it once. Only a call that trace::io_bytes knows moves bytes.
struct IoRecord {
    bool counted = false;
    trace::IoBytes bytes{};
};

// The fields of `args` that tell the bytes of a call. A key that repeats keeps
// its first value, as a key lookup does.
inline trace::IoCallArgs io_args_of(simdjson::dom::object args) {
    trace::IoCallArgs out;
    const auto keep = [](dstd::Optional<std::int64_t>& to,
                         simdjson::dom::element value) {
        if (!to) to = json::json_integer(value);
    };
    for (const auto [key, value] : args) {
        if (key == "ret")
            keep(out.ret, value);
        else if (key == "size")
            keep(out.size, value);
        else if (key == "ret_len")
            keep(out.ret_len, value);
        else if (key == "str_len")
            keep(out.str_len, value);
    }
    return out;
}

inline IoRecord io_of(const ReadEvent& event) {
    const dstd::StringView cat = event.scalars.cat;
    IoRecord io{.counted = cat == "POSIX" || cat == "STDIO" || cat == "IO"};
    if (!io.counted) return io;
    simdjson::dom::object args;
    if (event.root["args"].get(args) != simdjson::SUCCESS) return io;
    io.bytes = trace::io_bytes(event.scalars.name, io_args_of(args))
                   .value_or(trace::IoBytes{});
    return io;
}

// The hash `key`, "fhash" or "hhash", of the event `root`; empty for none.
// `hold` keeps one that is not text of `root`.
dstd::StringView hash_of(simdjson::dom::element root, dstd::StringView key,
                         dstd::String& hold);

// Parse `event` then extract its scalars. Uses a thread-local document, so the
// borrowed name/cat are valid only until the next parse on this thread.
inline bool parse_event_scalars(dstd::StringView event, EventScalars& out) {
    thread_local json::Document document;
    auto parsed = document.parse(event);
    return parsed && parse_event_scalars(*parsed, out);
}

/// How far the listed length of @p sp can lie from that of its record: the list
/// holds whole times, and the end of an event is a rounded sum past 2^53.
inline double listed_error(const VizSummary::AppSpan& sp) {
    const double stop = static_cast<double>(sp.end);
    return 1 + (std::nextafter(stop, std::numeric_limits<double>::infinity()) -
                stop);
}

/// True when the long event @p sp lasts at least @p min_dur, starts before
/// @p end and is open after @p begin, by the times of its record. An event of
/// no length counts at its start. Only an event that its listed times do not
/// settle is parsed.
inline bool long_event_in(const VizSummary::AppSpan& sp, double begin,
                          double end, double min_dur) {
    double ts = static_cast<double>(sp.begin);
    double stop = static_cast<double>(sp.end);
    double dur = static_cast<double>(sp.end - sp.begin);
    const double error = listed_error(sp);
    // A listed time is its record's rounded down, so less than 1 too early.
    if (ts >= end || begin - stop >= 1 || min_dur - dur >= error) return false;
    const auto inside = [&] {
        return dur >= min_dur && ts < end && (stop > begin || ts >= begin);
    };
    if (end - ts >= 1 && (min_dur <= 0 || dur - min_dur >= error) && inside())
        return true;
    if (EventScalars s; parse_event_scalars(sp.json, s) && s.has_ts) {
        ts = s.ts;
        dur = std::max(0.0, s.dur);
        stop = ts + dur;
    }
    return inside();
}

// Per-name (or per-group) duration aggregate, shared by the stats fold and the
// summary builder.
struct NameStat {
    std::uint64_t count = 0;
    double total = 0;
    double min = 0;
    double max = 0;
    void merge_from(const NameStat& o) {
        if (count == 0) {
            min = o.min;
            max = o.max;
        } else if (o.count > 0) {
            min = std::min(min, o.min);
            max = std::max(max, o.max);
        }
        count += o.count;
        total += o.total;
    }
};

using NameMap = dftracer::utils::dstd::StringViewMap<NameStat>;

// Map selected index files to view sources (path + index + cached sizes).
inline dstd::Vector<trace::views::ViewFile> to_view_files(
    dstd::Span<const TraceIndex::FileInfo* const> fis) {
    dstd::Vector<trace::views::ViewFile> v;
    v.reserve(fis.size());
    for (auto* fi : fis) {
        trace::views::ViewFile vf;
        vf.file_path = fi->path;
        vf.index_path = fi->index_path;
        vf.uncompressed_size = fi->uncompressed_size;
        vf.checkpoint_count = fi->checkpoint_count;
        vf.checkpoint_size = fi->checkpoint_size;
        v.push_back(std::move(vf));
    }
    return v;
}

// The Events-phase view of a viz request over the target files: cancelled with
// the request and cut to [begin, end] unless one time-keyed file is asked for.
inline trace::views::View viz_events_view(
    const HttpRequest& req, const QueryParams& params,
    const ViewDefinition& view, const TraceFields& fields,
    dstd::Span<const TraceIndex::FileInfo* const> target_files, double begin,
    double end) {
    auto v =
        trace::views::View::from_files(to_view_files(target_files))
            .phase(trace::views::Phase::Events)
            .cancel_when([&req]() { return req.cancel_token.cancelled(); });
    if (view.query) v = v.filter(*view.query);
    if (params.get("file").empty() || fields.by_path)
        v = v.time_range(begin, end);
    return v;
}

// Cuts `spans` to the MAX_RESPONSE_SPANS widest, calling `on_dropped` for
// each span it drops.
template <class Dropped>
void keep_widest(dstd::Vector<const VizSummary::AppSpan*>& spans,
                 Dropped&& on_dropped) {
    constexpr std::size_t KEEP = VizSummary::MAX_RESPONSE_SPANS;
    if (spans.size() <= KEEP) return;
    std::nth_element(
        spans.begin(), spans.begin() + KEEP, spans.end(),
        [](const VizSummary::AppSpan* a, const VizSummary::AppSpan* b) {
            return a->end - a->begin > b->end - b->begin;
        });
    for (std::size_t i = KEEP; i < spans.size(); ++i) on_dropped(*spans[i]);
    spans.resize(KEEP);
}

/// The spans of `listed` in the lane that `params` name, and for which `keep`
/// is true.
template <class Keep>
dstd::Vector<const VizSummary::AppSpan*> spans_of_lane(
    dstd::Span<const VizSummary::AppSpan> listed, const QueryParams& params,
    Keep&& keep) {
    const PidTidFilter wanted(params);
    dstd::Vector<const VizSummary::AppSpan*> out;
    for (const auto& span : listed) {
        if (wanted.takes(span.pid, span.tid) && keep(span))
            out.push_back(&span);
    }
    return out;
}

/// Adds the text of each of `spans` to `out`, or gives OutOfMemory.
inline dstd::Result<void> copy_json(
    dstd::Vector<dstd::String>& out,
    dstd::Span<const VizSummary::AppSpan* const> spans, dstd::StringView step) {
    auto added = grow(out, spans.size(), step);
    for (const auto* span : spans) {
        if (!added) break;
        added = add_copy(out, span->json, step);
    }
    return added;
}

// viz_events_view over the plain window [begin, end], with no extra predicate.
inline trace::views::View viz_window_view(
    const HttpRequest& req, const QueryParams& params,
    const TraceFields& fields,
    dstd::Span<const TraceIndex::FileInfo* const> target_files, double begin,
    double end) {
    return viz_events_view(req, params,
                           build_viz_view(params, begin, end, 0, fields),
                           fields, target_files, begin, end);
}

// A dftracer process-spawning call (POSIX fork/clone family or the kernel
// syscalls), used to reconstruct the process hierarchy.
inline bool is_fork_syscall(dstd::StringView name) {
    return name == "fork" || name == "vfork" || name == "clone" ||
           name == "clone3" || name == "posix_spawn" ||
           name == "posix_spawnp" ||
           name.find("sys_clone") != dstd::StringView::npos ||
           name.find("sys_fork") != dstd::StringView::npos ||
           name.find("sys_vfork") != dstd::StringView::npos;
}

// The number in args.ret, or nothing when it has none.
using CallResult = dstd::Optional<simdjson::dom::element>;

inline CallResult call_result(simdjson::dom::object args) {
    const auto ret = args["ret"];
    if (ret.error() || !ret.is_number()) return dstd::nullopt;
    return ret.value_unsafe();
}

// The process in args.ppid that started `pid`, or nothing when it names none.
inline dstd::Optional<EventWhole> parent_of(simdjson::dom::object args,
                                            EventWhole pid) {
    const auto ppid = args["ppid"];
    if (ppid.error()) return dstd::nullopt;
    const auto parent = arg_id(ppid.value_unsafe());
    if (parent <= 0 || parent == pid) return dstd::nullopt;
    return parent;
}

// Sets `kept` to `text` when it is the first or sorts before it, so the order
// of the records does not pick the text of a process that has two.
inline void keep_least(dstd::String& kept, dstd::StringView text) {
    if (!text.empty() && (kept.empty() || text < kept)) kept = text;
}

// Adds `hash` to the host hashes of a process, which are nearly always one.
inline void add_host_hash(dstd::Vector<dstd::String>& hashes,
                          dstd::StringView hash) {
    if (!hash.empty() &&
        std::find(hashes.begin(), hashes.end(), hash) == hashes.end())
        hashes.emplace_back(hash);
}

// The host of a process with these hashes: the name that sorts first, or
// nothing when no hash has a name in `names`.
inline dstd::String host_of(dstd::Span<const dstd::String> hashes,
                            const dstd::StringViewMap<dstd::String>& names) {
    dstd::String host;
    for (const dstd::String& hash : hashes)
        if (const auto it = names.find(hash); it != names.end())
            keep_least(host, it->second);
    return host;
}

// The process that the call `name` made: its pid, -1 when the trace does not
// tell it, or nothing when the call made none. `ret` is args.ret, if present.
// fork returns 0 to the child it made and posix_spawn an error number.
inline dstd::Optional<EventWhole> spawned_child(dstd::StringView name,
                                                CallResult ret) {
    if (!is_fork_syscall(name)) return dstd::nullopt;
    if (!ret) return NO_ID;
    if (name.starts_with("posix_spawn"))
        return json::json_number(*ret) == 0 ? dstd::Optional<EventWhole>(NO_ID)
                                            : dstd::nullopt;
    if (!(json::json_number(*ret) > 0)) return dstd::nullopt;
    return arg_id(*ret);
}

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_VIZ_INTERNAL_H
