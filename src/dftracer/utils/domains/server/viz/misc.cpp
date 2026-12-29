// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/viz/handlers.h>
#include <dftracer/utils/domains/server/viz/internal.h>
#include <dftracer/utils/domains/server/viz/summary_build.h>
#include <dftracer/utils/trace/schema.h>

namespace dftracer::utils::domains::server {

using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::views;
using dftracer::utils::json::json_number;

// The files one trace file declares, and those its I/O events touched.
struct FileCounts {
    dstd::StringViewSet declared;
    dstd::StringViewSet touched;
};

static void count_files(FileCounts& acc,
                        dstd::Span<const dstd::StringView> records) {
    json::RecordParser parser;
    dstd::String buf, hold;
    for (const auto record : records) {
        buf.assign(record);
        auto parsed = parse_string(parser, buf);
        if (parsed.error()) parsed = json::parse_refused(parser, record);
        if (parsed.error()) continue;
        const auto root = parsed.value_unsafe();
        // As in the summary: no counter, no aggregate and no event without a
        // time from 0 on and a duration.
        if (simdjson::dom::element ph; root["ph"].get(ph) == simdjson::SUCCESS)
            if (const auto phase = read_phase(ph);
                phase == RecordPhase::Counter ||
                phase == RecordPhase::Aggregated)
                continue;
        dstd::StringView text;
        if (root["name"].get_string().get(text) == simdjson::SUCCESS &&
            text == "FH") {
            if (root["args"]["name"].is_string() &&
                root["args"]["value"].get_string().get(text) ==
                    simdjson::SUCCESS)
                acc.declared.emplace(text);
            continue;
        }
        const auto ts = root["ts"];
        if (ts.error() || root["dur"].error() ||
            !(json_number(ts.value_unsafe()) >= 0))
            continue;
        const IoRecord io = io_of(root);
        if (!(io.read > 0 || io.write > 0)) continue;
        if (const auto fhash = file_hash_of(root, hold); !fhash.empty())
            acc.touched.emplace(fhash);
    }
}

// GET /api/viz/layers: reference data of all files or of one: the
// operation-name -> category map (a property of the name, not the view, so
// fetched once and always of all files) plus the FH file counts: total declared
// vs. those an I/O event actually touched.
coro::CoroTask<HttpResponse> handle_viz_layers(const HttpRequest& req,
                                               const QueryParams& params,
                                               TraceIndex& index) {
    const dstd::String cache_key = viz_cache_key(req, params);
    if (auto hit = index.viz_cache().get(cache_key))
        co_return HttpResponse::ok(std::move(*hit));
    const auto ensured = co_await ensure_viz_summary(index);
    if (!ensured) co_return HttpResponse::from_error(ensured.error());
    const VizSummary* s = *ensured;
    std::size_t declared = s ? s->total_files : 0;
    std::size_t touched = s ? s->io_files : 0;
    if (!params.get("file").empty()) {
        const View v =
            View::from_files(
                to_view_files(collect_candidate_files(index, params)))
                .phase(Phase::Any)
                .cancel_when([&req]() { return req.cancel_token.cancelled(); });
        // Named callbacks, not temporaries in the co_await: GCC 11-12
        // destroy such temporaries twice.
        dstd::Function<void(FileCounts&, dstd::Span<const dstd::StringView>)>
            fold = count_files;
        dstd::Function<FileCounts(FileCounts&&, FileCounts&&)> merge =
            [](FileCounts&& x, FileCounts&& y) {
                x.declared.insert(y.declared.begin(), y.declared.end());
                x.touched.insert(y.touched.begin(), y.touched.end());
                return std::move(x);
            };
        const auto counted = co_await v.map_batches<FileCounts>(
            std::move(fold), std::move(merge),
            std::max<std::size_t>(1, index.max_concurrent()));
        if (!counted) co_return HttpResponse::from_error(counted.error());
        declared = counted->value.declared.size();
        touched = counted->value.touched.size();
    }
    auto& b = scratch_json_builder();
    b.start_object();
    append_key(b, "layers");
    b.start_object();
    if (s) {
        append_each(b, s->name_cats, [&b](const auto& kv) {
            append_key(b, kv.first);
            b.escape_and_append_with_quotes(kv.second);
        });
    }
    b.end_object();
    b.append_comma();
    append_members(b, "total_files", static_cast<std::int64_t>(declared),
                   "io_files", static_cast<std::int64_t>(touched));
    b.end_object();
    co_return cached_ok(req, index, cache_key, json_string(b));
}

// GET /api/viz/columns: the complete set of groupable columns in the trace
// (top-level scalar fields + args keys), harvested during the summary scan.
coro::CoroTask<HttpResponse> handle_viz_columns(const HttpRequest& /*req*/,
                                                const QueryParams& params,
                                                TraceIndex& index) {
    // Schemaless discovery from the index (no scan): base axis fields, every
    // harvested scalar leaf (nested args as dotted paths), and resolved
    // columns, each with its type. Shares View::column_info() with the
    // C++/Python API instead of re-implementing a column union here.
    views::View v = views::View::from_files(
        to_view_files(collect_candidate_files(index, params)));
    if (auto status = v.schema_status(); !status)
        co_return HttpResponse::bad_request(
            dstd::String(status.error().message()));
    // This endpoint offers groupable columns; the time and duration axis
    // fields, and dftracer's pid/tid lanes, are not group options, so drop
    // them from View::column_info(). A path schema's entity stays groupable.
    const TraceFields fields(index.record_schema());
    auto axis = [&fields](dstd::StringView name) {
        return name == fields.time || name == fields.duration ||
               (!fields.by_path &&
                (name == fields.entity || name == fields.lane));
    };
    auto info = v.column_info();
    if (!info)
        co_return HttpResponse::bad_request(
            dstd::String(info.error().message()));
    dstd::Vector<views::ColumnInfo> schema;
    for (auto& c : *info)
        if (!axis(c.name)) schema.push_back(std::move(c));

    auto& b = scratch_json_builder();
    b.start_object();
    append_key(b, "columns");
    b.start_array();
    append_each(b, schema, [&b](const auto& c) {
        b.escape_and_append_with_quotes(c.name);
    });
    b.end_array();
    // types: {column -> ColumnInfo::type}, additive to columns.
    b.append_comma();
    append_key(b, "types");
    b.start_object();
    append_each(b, schema, [&b](const auto& c) {
        append_key(b, c.name);
        b.escape_and_append_with_quotes(c.type);
    });
    b.end_object();
    b.append_comma();
    b.append_key_value("ready", true);
    b.end_object();
    co_return HttpResponse::ok(json_string(b));
}

// Data events that start before `begin` or after `end` (raw), such as records
// with a bad clock. Metadata records are not windowed, so each data phase is
// counted apart.
static coro::CoroTask<dstd::Result<std::uint64_t>> count_outside(
    const HttpRequest& req, const QueryParams& params, TraceIndex& index,
    double begin, double end) {
    const auto files = collect_candidate_files(index, params);
    const std::size_t slots = std::max<std::size_t>(1, index.max_concurrent());
    constexpr double LOWEST = std::numeric_limits<double>::lowest();
    // Past the latest start the index holds, and below 2^64: the chunk
    // pruning casts the bound to uint64.
    constexpr double BELOW_2_64 = 18446744073709549568.0;
    const double latest = std::min(
        std::nextafter(
            std::max(static_cast<double>(index.global_max_timestamp_us()), end),
            std::numeric_limits<double>::infinity()),
        BELOW_2_64);
    const double after =
        std::nextafter(end, std::numeric_limits<double>::infinity());
    const dstd::Pair<double, double> ranges[] = {{LOWEST, begin},
                                                 {after, latest}};
    std::uint64_t total = 0;
    for (const Phase phase :
         {Phase::Events, Phase::Counters, Phase::Aggregated}) {
        for (const auto& range : ranges) {
            // No start precedes 0, and a window that ends at 0 turns chunk
            // pruning off.
            if (!(range.first < range.second) || range.second <= 0) continue;
            const View v = View::from_files(to_view_files(files))
                               .phase(phase)
                               .time_range(range.first, range.second)
                               .cancel_when([&req]() {
                                   return req.cancel_token.cancelled();
                               });
            // Named callbacks, not temporaries in the co_await: GCC 11-12
            // destroy such temporaries twice.
            dstd::Function<void(std::uint64_t&,
                                dstd::Span<const dstd::StringView>)>
                fold = [](std::uint64_t& n,
                          dstd::Span<const dstd::StringView> evs) {
                    n += evs.size();
                };
            dstd::Function<std::uint64_t(std::uint64_t&&, std::uint64_t&&)>
                combine =
                    [](std::uint64_t&& x, std::uint64_t&& y) { return x + y; };
            auto counted = co_await v.map_batches<std::uint64_t>(
                std::move(fold), std::move(combine), slots);
            if (!counted) co_return counted.error();
            total += counted->value;
        }
    }
    co_return total;
}

// The time spans of the processes in view. A view of one file has the processes
// that start in it, up to the end of the file.
static coro::CoroTask<
    dstd::Result<dstd::Vector<dstd::Pair<std::uint64_t, std::uint64_t>>>>
shown_spans(const HttpRequest& req, const QueryParams& params,
            TraceIndex& index, const VizSummary* s) {
    dstd::Vector<dstd::Pair<std::uint64_t, std::uint64_t>> out;
    if (!s) co_return out;
    if (params.get("file").empty()) {
        for (const auto& sp : s->app_spans) out.emplace_back(sp.begin, sp.end);
        co_return out;
    }
    const auto files = collect_candidate_files(index, params);
    if (files.empty()) co_return out;
    auto query = parsed_query("name == \"start\" and cat == \"dftracer\"");
    if (!query) co_return query.error();
    const View v =
        View::from_files(to_view_files(files))
            .filter(*query)
            .cancel_when([&req]() { return req.cancel_token.cancelled(); });
    const auto records = co_await collect_records(
        v, std::max<std::size_t>(1, index.max_concurrent()));
    if (!records) co_return records.error();
    dstd::Set<dstd::Pair<std::int64_t, std::uint64_t>> starts;
    for (const auto& record : *records)
        if (EventScalars e; parse_event_scalars(record, e))
            starts.emplace(e.pid, saturate_u64(e.ts));
    const std::uint64_t file_end = index.shown_range(params).max_timestamp_us;
    for (const auto& sp : s->app_spans)
        if (starts.contains({sp.pid, sp.begin}))
            out.emplace_back(sp.begin, std::min(sp.end, file_end));
    co_return out;
}

coro::CoroTask<HttpResponse> handle_viz_breaks(const HttpRequest& req,
                                               const QueryParams& params,
                                               TraceIndex& index) {
    const dstd::String cache_key = viz_cache_key(req, params);
    if (auto hit = index.viz_cache().get(cache_key))
        co_return HttpResponse::ok(std::move(*hit));
    auto ts_norm_param = params.get("ts_normalize");
    bool normalize = ts_norm_param.empty() || ts_norm_param != "0";
    const auto shown = index.shown_range(params);
    // An event at 0 can precede the first nonzero time, which is the origin.
    const auto rel = [origin = normalize && shown.valid ? shown.min_timestamp_us
                                                        : 0](std::uint64_t t) {
        return t > origin ? t - origin : 0;
    };
    const auto ensured = co_await ensure_viz_summary(index);
    if (!ensured) co_return HttpResponse::from_error(ensured.error());
    const VizSummary* s = *ensured;

    auto spans = co_await shown_spans(req, params, index, s);
    if (!spans) co_return HttpResponse::from_error(spans.error());
    // The run: from the first process start to the last process end.
    std::uint64_t run_begin = std::numeric_limits<std::uint64_t>::max();
    std::uint64_t run_end = 0;
    for (const auto& [begin, end] : *spans) {
        run_begin = std::min(run_begin, begin);
        run_end = std::max(run_end, end);
    }
    const bool has_run = run_end > run_begin;
    std::uint64_t outside = 0;
    if (has_run) {
        auto counted = co_await count_outside(req, params, index,
                                              static_cast<double>(run_begin),
                                              static_cast<double>(run_end));
        if (!counted) co_return HttpResponse::from_error(counted.error());
        outside = *counted;
    }

    // With no process records, the gaps are the idle times of all lanes. Those
    // are of the whole folder, so a view of one file has none.
    dstd::Vector<dstd::Pair<std::uint64_t, std::uint64_t>> gaps;
    for (const auto& g : s && s->app_spans.empty() && params.get("file").empty()
                             ? s->idle_gaps
                             : gaps_between(std::move(*spans))) {
        const std::uint64_t begin = rel(g.first);
        const std::uint64_t end =
            rel(std::min(g.second, shown.max_timestamp_us));
        if (end > begin) gaps.emplace_back(begin, end);
    }

    auto& b = scratch_json_builder();
    b.start_object();
    append_key(b, "gaps");
    b.start_array();
    append_each(b, gaps, [&](const auto& g) {
        b.start_object();
        append_members(b, "begin", index.native_to_us(g.first), "end",
                       index.native_to_us(g.second));
        b.end_object();
    });
    b.end_array();
    b.append_comma();
    b.append_key_value("multi_run", !gaps.empty());
    if (has_run) {
        b.append_comma();
        append_key(b, "run");
        b.start_object();
        append_members(b, "begin", index.native_to_us(rel(run_begin)), "end",
                       index.native_to_us(rel(run_end)));
        b.end_object();
        b.append_comma();
        b.append_key_value("outside", outside);
    }
    b.end_object();
    dstd::String body = json_string(b);
    co_return cached_ok(req, index, cache_key, std::move(body));
}

}  // namespace dftracer::utils::domains::server
