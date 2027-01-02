// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/domains/server/answer_room.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/viz/handlers.h>
#include <dftracer/utils/domains/server/viz/internal.h>
#include <dftracer/utils/domains/server/viz/summary_build.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/duql/errc.h>
#include <dftracer/utils/memory/pool.h>

#include <cmath>

namespace dftracer::utils::domains::server {

using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::views;
using dftracer::utils::json::json_number;

// Rewrite the unsigned integer value of `key` (e.g. "\"dur\":") in `json` to

// Normalize event timestamps (when global_min > 0) and serialize the collected
// events plus metadata into the Chrome Trace Event Format body. `global_min` is
// the de-normalization base (already 0 unless normalization is active);
// `display_global_min` is the value reported in the metadata. Pure/synchronous.
static dstd::Result<dstd::String> build_viz_events_body(
    dstd::Vector<dstd::String>& events, std::uint64_t global_min,
    double meta_begin, double meta_end, int limit, bool truncated,
    std::uint64_t display_global_min, TraceIndex::TimeMetric metric) {
    // Even without an offset, a non-US trace still needs ts/dur scaled to us.
    if (global_min > 0 || metric != TraceIndex::TimeMetric::Us) {
        for (auto& event : events) {
            event = normalize_event_ts(std::move(event), global_min, metric);
        }
    }

    auto& b = scratch_json_builder();
    b.start_object();
    b.escape_and_append_with_quotes("events");
    b.append_colon();
    b.start_array();
    for (std::size_t i = 0; i < events.size(); ++i) {
        if (i > 0) b.append_comma();
        b.append_raw(events[i]);  // Already JSON
    }
    b.end_array();
    b.append_comma();
    b.escape_and_append_with_quotes("metadata");
    b.append_colon();
    b.start_object();
    append_members(b, "begin", meta_begin, "end", meta_end, "count",
                   events.size(), "limit", limit, "truncated", truncated,
                   "ts_normalized", global_min > 0, "global_min_timestamp_us",
                   display_global_min);
    b.end_object();
    b.end_object();
    return json_string(b);
}

coro::CoroTask<HttpResponse> handle_viz_events(const HttpRequest& req,
                                               const QueryParams& params,
                                               TraceIndex& index) {
    // Required: begin, end, summary
    if (!params.has("begin") || !params.has("end") || !params.has("summary")) {
        co_return HttpResponse::bad_request(
            "Missing required parameters: begin, end, summary");
    }

    int summary = params.get_int("summary", 1);
    if (summary < 1) summary = 1;

    auto win = parse_viz_window(params, index, req.path);
    if (!win) co_return std::move(win.error());
    double begin = win->begin;
    double end = win->end;
    double original_begin = win->original_begin;
    double original_end = win->original_end;
    std::uint64_t global_min = win->global_min;

    double min_dur =
        duration_threshold(begin, end, static_cast<unsigned>(summary));
    // Full detail (summary=1) has no duration floor, so a wide window would
    // return every sub-pixel event (millions on a large trace, hanging the
    // client). Bound it to ~1px at the client width; sub-pixel events cannot
    // be drawn anyway, and zooming in shrinks the window so detail returns.
    if (min_dur <= 0 && end > begin) {
        int px_width = params.get_int("width", DEFAULT_VIEWPORT_WIDTH);
        px_width = std::clamp(px_width, MIN_VIEWPORT_WIDTH, MAX_VIEWPORT_WIDTH);
        min_dur = (end - begin) / static_cast<double>(px_width);
    }

    // Overlap, bounded: look back at most `lookback` (the longest event's
    // duration, supplied by the client) so events that started before the
    // window but extend into it are included, without scanning to time 0.
    // lookback is in us; convert to native so scan_begin (native) is right.
    double lookback = params.get_double("lookback", 0);
    if (!(lookback > 0)) lookback = 0;
    if (lookback > 0 && index.time_metric() != TraceIndex::TimeMetric::Us)
        lookback = us_to_native_value(index, lookback);
    double scan_begin = begin - lookback;
    if (scan_begin < 0) scan_begin = 0;

    const TraceFields fields(index.record_schema());
    ViewDefinition view =
        build_viz_view(params, scan_begin, end, min_dur, fields);

    // Optional limit: 0 (default) means no limit.
    int limit = viz_limit(params);

    // Zoom-out fast path: when nothing is filtered and the duration threshold
    // is at least the summary's long-event threshold, the events that survive
    // are exactly a subset of the summary's cached long_events. Serve them from
    // memory instead of scanning every file (minutes for a large trace).
    if (min_dur > 0 && viz_summary_eligible(params, fields)) {
        const auto ensured = co_await ensure_viz_summary(index);
        if (!ensured) co_return HttpResponse::from_error(ensured.error());
        const VizSummary* s = *ensured;
        // The filter of the scan takes a whole duration, except on a path.
        const double least = fields.by_path ? min_dur : std::floor(min_dur);
        if (s != nullptr && s->long_threshold_us > 0 &&
            least >= s->long_threshold_us) {
            auto hits = spans_of_lane(
                s->long_events, params, [&](const VizSummary::AppSpan& ev) {
                    return long_event_in(ev, begin, end, least);
                });
            // Keep the widest: a shallow zoom can match more of the list than
            // any response should carry.
            keep_widest(hits, [](const VizSummary::AppSpan&) {});
            dstd::Vector<dstd::String> collected;
            const auto copied =
                copy_json(collected, hits, "wide events of the answer");
            if (!copied) co_return HttpResponse::from_error(copied.error());
            const auto app_spans = co_await append_app_spans(
                collected, index, begin, end, params, fields);
            if (!app_spans)
                co_return HttpResponse::from_error(app_spans.error());
            auto body = build_viz_events_body(
                collected, global_min, original_begin, original_end, limit,
                false, index.native_to_us(win->shown_min), index.time_metric());
            co_return HttpResponse::from_body(std::move(body));
        }
    }

    dstd::Vector<const TraceIndex::FileInfo*> target_files =
        select_viz_target_files(index, params, scan_begin, end);
    std::size_t slots = std::max<std::size_t>(1, index.max_concurrent());

    struct EvAcc {
        dstd::Vector<dstd::String> events;
        dstd::Optional<dstd::Error> refusal;  // ends the collection

        bool keep(dstd::Result<void> result) {
            if (result) return true;
            refusal = std::move(result.error());
            dstd::Vector<dstd::String>().swap(events);
            return false;
        }
    };
    static constexpr dstd::StringView STEP = "events of the answer";
    views::View v = viz_events_view(req, params, view, fields, target_files,
                                    scan_begin, end);
    auto mapped = co_await v.map_batches<EvAcc>(
        [&fields](EvAcc& a, dstd::Span<const dstd::StringView> events) {
            fields.for_each_event(
                events, HashUse::Read, [&a](const ReadEvent& ev) {
                    if (!a.refusal) a.keep(add_copy(a.events, ev.text, STEP));
                });
        },
        [](EvAcc&& x, EvAcc&& y) {
            if (x.refusal) return std::move(x);
            if (y.refusal) return std::move(y);
            if (!x.keep(grow(x.events, y.events.size(), STEP)))
                return std::move(x);
            for (auto& s : y.events) x.events.push_back(std::move(s));
            return std::move(x);
        },
        slots, limit > 0 ? static_cast<std::uint64_t>(limit) : 0);
    if (!mapped) co_return HttpResponse::from_error(mapped.error());
    auto& scan = *mapped;

    if (scan.value.refusal)
        co_return HttpResponse::from_error(*scan.value.refusal);

    bool truncated = scan.stats.truncated;
    dstd::Vector<dstd::String> collected_events = std::move(scan.value.events);
    if (limit > 0 && static_cast<int>(collected_events.size()) > limit) {
        collected_events.resize(static_cast<std::size_t>(limit));
        truncated = true;
    }

    const auto app_spans = co_await append_app_spans(
        collected_events, index, begin, end, params, fields);
    if (!app_spans) co_return HttpResponse::from_error(app_spans.error());

    auto body = build_viz_events_body(
        collected_events, global_min, original_begin, original_end, limit,
        truncated, index.native_to_us(win->shown_min), index.time_metric());
    co_return HttpResponse::from_body(std::move(body));
}

namespace {

// A cell as JSON. A `time` cell is a duration: native units scaled to us, or
// `scale` microseconds per unit for a path schema's duration field.
void append_cell(JsonBuilder& b, const dataframe::Series& col, std::int64_t r,
                 const TraceIndex& index, bool time, double scale) {
    using dataframe::TypeId;
    if (col.is_null(r)) {
        b.append_raw("null");
        return;
    }
    if (time && scale != 1 &&
        (col.type() == TypeId::Int64 || col.type() == TypeId::Uint64 ||
         col.type() == TypeId::Float64)) {
        const double v = col.type() == TypeId::Int64
                             ? static_cast<double>(col.data<std::int64_t>()[r])
                         : col.type() == TypeId::Uint64
                             ? static_cast<double>(col.data<std::uint64_t>()[r])
                             : col.data<double>()[r];
        b.append_raw(dstd::to_string(std::llround(v * scale)));
        return;
    }
    switch (col.type()) {
        case TypeId::String:
            b.escape_and_append_with_quotes(col.string_at(r));
            return;
        case TypeId::Int64: {
            const auto v = col.data<std::int64_t>()[r];
            b.append_raw(dstd::to_string(
                time && v > 0 ? static_cast<std::int64_t>(index.native_to_us(
                                    static_cast<std::uint64_t>(v)))
                              : v));
            return;
        }
        case TypeId::Uint64: {
            const auto v = col.data<std::uint64_t>()[r];
            b.append_raw(dstd::to_string(time ? index.native_to_us(v) : v));
            return;
        }
        case TypeId::Float64:
            b.append_raw(dstd::exact_fixed_text(col.data<double>()[r]));
            return;
        default:
            b.append_raw("null");
    }
}

}  // namespace

// The text of every untimed match kept and cached for paging; past it a
// request keeps and caches only its page.
constexpr std::size_t UNTIMED_TEXT_BYTES = VIZ_RESULT_CACHE_BYTES / 16;
// Records written without a clock (ts 0, such as CUDA activity, or a path
// schema's records without a time): events and aggregated records the
// timeline cannot place. `count` covers every match; `events` is the page at
// `offset`, longest first, with dur in us.
coro::CoroTask<HttpResponse> handle_viz_untimed(const HttpRequest& req,
                                                const QueryParams& params,
                                                TraceIndex& index) {
    const int limit = std::clamp(params.get_int("limit", 1000), 0, 10000);
    const int offset = std::max(0, params.get_int("offset", 0));
    const TraceFields fields(index.record_schema());
    if (fields.by_path && fields.time.empty())
        co_return HttpResponse::ok(
            R"({"events":[],"count":0,"offset":0,"limit":0})");
    auto row_query =
        duql::try_parse(fields.by_path ? dstd::fmt<"{} is missing">(fields.time)
                                       : dstd::String("ts == 0"));
    const auto user = params.get("duql");
    if (auto refused = refuse_duql(user, req.path))
        co_return std::move(*refused);
    if (const auto more = duql::try_parse(user); row_query && more)
        row_query = duql::conjoin(*row_query, *more);
    if (!row_query)
        co_return HttpResponse::from_error(
            dstd::Error{duql::DuqlErrc::Parse,
                        "the time field of the schema is no duql field"});

    // Every match, sorted once, is cached as "<count>\n" plus one row object
    // per line while that text fits UNTIMED_TEXT_BYTES, and a page slices
    // lines. Past it only the requested page is kept and cached under its own
    // offset and limit, so memory follows the page, not the match count. A
    // path schema's rows name its label, entity and duration fields as the
    // trace fields they play.
    const auto respond = [&](dstd::StringView page, std::uint64_t count) {
        auto& b = scratch_json_builder();
        b.start_object();
        b.escape_and_append_with_quotes("events");
        b.append_colon();
        b.start_array();
        b.append_raw(page);
        b.end_array();
        b.append_comma();
        append_members(b, "count", count, "offset", offset, "limit", limit);
        b.end_object();
        return json_string(b);
    };
    const dstd::String all_key =
        dstd::fmt<"untimed\n{}\n{}">(params.get("file"), row_query->source());
    const dstd::String page_key =
        dstd::fmt<"{}\n{}\n{}">(all_key, offset, limit);
    // One store read for both keys: a miss on the whole text leaves the page
    // to look for in the same read.
    const dstd::String cache_keys[] = {all_key, page_key};
    auto hits = index.viz_cache().get_many(
        dstd::Span<const dstd::String>(cache_keys, 2));
    if (hits[0]) {
        const auto& hit = *hits[0];
        const dstd::StringView text_rows(hit);
        const std::size_t head = text_rows.find('\n');
        const std::uint64_t count = std::strtoull(hit.c_str(), nullptr, 10);
        // Rows [offset, offset + limit): skip `offset` lines, keep `limit`.
        std::size_t pos =
            head == dstd::StringView::npos ? text_rows.size() : head;
        for (int i = 0; i < offset && pos < text_rows.size(); ++i) {
            const std::size_t nl = text_rows.find('\n', pos + 1);
            pos = nl == dstd::StringView::npos ? text_rows.size() : nl;
        }
        std::size_t end = pos;
        for (int i = 0; i < limit && end < text_rows.size(); ++i) {
            const std::size_t nl = text_rows.find('\n', end + 1);
            end = nl == dstd::StringView::npos ? text_rows.size() : nl;
        }
        dstd::String page;
        if (end > pos) {
            page.assign(text_rows.substr(pos + 1, end - pos - 1));
            std::replace(page.begin(), page.end(), '\n', ',');
        }
        co_return HttpResponse::from_body(respond(page, count));
    }
    if (hits[1]) co_return HttpResponse::ok(std::move(*hits[1]));

    dstd::Vector<dstd::String> columns;
    dstd::Vector<dstd::String> names;
    auto add = [&](dstd::StringView field, dstd::StringView name) {
        if (field.empty()) return;
        columns.emplace_back(field);
        names.emplace_back(name);
    };
    add(fields.label, "name");
    if (!fields.by_path) add("cat", "cat");
    add(fields.entity, "pid");
    add(fields.lane, "tid");
    add(fields.duration, "dur");
    if (!fields.by_path) add("ph", "ph");
    dstd::Vector<dstd::String> order;
    dstd::Vector<bool> descending;
    for (const char* key : {"dur", "pid", "tid", "name"})
        for (std::size_t c = 0; c < names.size(); ++c)
            if (names[c] == key) {
                order.push_back(columns[c]);
                descending.push_back(names[c] == "dur");
            }
    dataframe::LazyFrame sorted =
        views::View::from_files(
            to_view_files(collect_candidate_files(index, params)))
            .filter(std::move(*row_query))
            .cancel_when([&req]() { return req.cancel_token.cancelled(); })
            .select(dstd::Vector<dstd::String>(columns.begin(), columns.end()))
            .sort_by_multi(order, descending);
    dstd::String all_rows;
    bool whole = true;  // all_rows still holds every row so far
    dstd::String page;
    std::uint64_t count = 0;
    const std::uint64_t first = static_cast<std::uint64_t>(offset);
    const std::uint64_t last = first + static_cast<std::uint64_t>(limit);
    auto morsels = sorted.stream();
    for (;;) {
        auto next_part = co_await morsels.next();
        if (!next_part) break;
        if (!*next_part) co_return HttpResponse::from_error(next_part->error());
        auto part = std::move(**next_part);
        auto joined = co_await dataframe::join_chunks(std::move(part));
        if (!joined) co_return HttpResponse::from_error(joined.error());
        const dataframe::DataFrame rows = std::move(*joined);
        for (std::int64_t r = 0; r < rows.num_rows(); ++r, ++count) {
            const bool in_page = count >= first && count < last;
            if (!whole && !in_page) continue;
            // The builder is per thread: no co_await until its text is out.
            auto& rb = scratch_json_builder();
            rb.start_object();
            for (std::size_t c = 0; c < rows.names.size(); ++c) {
                if (c > 0) rb.append_comma();
                const auto it =
                    std::find(columns.begin(), columns.end(), rows.names[c]);
                const dstd::StringView name =
                    it == columns.end()
                        ? rows.names[c].view()
                        : dstd::StringView{names[static_cast<std::size_t>(
                              it - columns.begin())]};
                rb.escape_and_append_with_quotes(name);
                rb.append_colon();
                append_cell(rb, rows.columns[c], r, index, name == "dur",
                            fields.by_path ? fields.duration_us : 1);
            }
            if (fields.by_path) {
                if (fields.lane.empty()) rb.append_raw(R"(,"tid":0)");
                rb.append_raw(R"(,"cat":null,"ph":1)");
            }
            rb.end_object();
            const auto row = json_view(rb);
            if (!row) co_return HttpResponse::from_error(row.error());
            const std::size_t more = row->size() + 1;
            if (whole) {
                whole = grow(all_rows, more, "untimed rows").has_value();
                if (whole) {
                    all_rows += '\n';
                    all_rows += *row;
                    whole = all_rows.size() <= UNTIMED_TEXT_BYTES;
                }
                if (!whole) dstd::String().swap(all_rows);
            }
            if (in_page) {
                auto grown = grow(page, more, "untimed page");
                if (!grown) co_return HttpResponse::from_error(grown.error());
                if (!page.empty()) page += ',';
                page += *row;
            }
        }
    }
    auto body = respond(page, count);
    if (!whole) co_return cached_ok(req, index, page_key, std::move(body));
    const dstd::String head = dstd::to_string(count);
    if (!req.cancel_token.cancelled() &&
        grow(all_rows, head.size(), "untimed rows")) {
        all_rows.insert(0, head);
        index.viz_cache().put(all_key, all_rows);
    }
    co_return HttpResponse::from_body(std::move(body));
}

}  // namespace dftracer::utils::domains::server
