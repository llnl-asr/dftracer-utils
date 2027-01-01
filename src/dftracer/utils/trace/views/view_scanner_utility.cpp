// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/field_ref.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/intern_cache.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/simd.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/duql/lookup.h>
#include <dftracer/utils/duql/numbers.h>
#include <dftracer/utils/json/json.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/json/value_path.h>
#include <dftracer/utils/trace/index/extensions/catalog_fold.h>
#include <dftracer/utils/trace/index/plan/prefilter.h>
#include <dftracer/utils/trace/reader/file_process_types.h>
#include <dftracer/utils/trace/reader/indexed_file_reader_utility.h>
#include <dftracer/utils/trace/reader/internal/reader_factory.h>
#include <dftracer/utils/trace/reader/internal/stream_config.h>
#include <dftracer/utils/trace/reader/internal/trace_reader_shared.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <dftracer/utils/trace/views/view_scanner_utility.h>
#include <simdjson.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>

namespace dftracer::utils::trace::views {

using dftracer::utils::json::JsonValue;

namespace {

// Whether a data record at `ts` lasting `dur` is kept by the view's time
// window; a record without a numeric ts is outside any window.
bool in_window(dstd::Optional<std::uint64_t> ts, std::uint64_t dur,
               const ViewDefinition& view) {
    if (!view.window) return true;
    if (!ts) return false;
    const auto& [begin, end] = *view.window;
    if (!(begin < end) || !end.is_after(*ts)) return false;
    // A zero-duration event overlaps only where it starts.
    if (!view.window_overlap || dur == 0) return !begin.is_after(*ts);
    const std::uint64_t last = *ts + dur;
    return last < *ts || begin.is_before(last);
}

// As above for a time that a record schema names, in microseconds.
bool in_window(double ts, double dur, const ViewDefinition& view) {
    const double begin = view.window->first.us();
    const double end = view.window->second.us();
    if (begin >= end) return false;
    if (!view.window_overlap || dur <= 0) return begin <= ts && ts < end;
    return ts < end && ts + dur > begin;
}

// The time in `v`, the value of `field`. Adds a value that is none to `unfit`.
dstd::Optional<std::uint64_t> as_axis(const duql::BuiltinValue& v,
                                      duql::BuiltinField field,
                                      std::uint16_t& unfit) {
    if (v.kind == duql::BuiltinValue::Kind::Unfit)
        unfit |= duql::field_bit(field);
    if (v.kind != duql::BuiltinValue::Kind::Whole) return dstd::nullopt;
    return v.number;
}

// Only the dftracer decoder uses the DOM scan.
bool in_window(simdjson::dom::object root, const ViewDefinition& view,
               dstd::StringView line, dstd::StringArena& strings,
               std::uint16_t& unfit) {
    if (!view.window) return true;
    const auto axis = [&](duql::BuiltinField field) {
        return as_axis(duql::read_builtin(field, root, strings, line), field,
                       unfit);
    };
    const auto ts = axis(duql::BuiltinField::Ts);
    return in_window(
        ts, view.window_overlap ? axis(duql::BuiltinField::Dur).value_or(0) : 0,
        view);
}

// Whether a scan of `view` returns records of `kind`, before its filters.
bool reads_kind(const ViewDefinition& view, RecordKind kind) {
    if (kind == RecordKind::Metadata) return view.include_metadata;
    return !trace::leaves_out(kind, view.metadata_records);
}

// Whether the query of `view` decides on records of `kind`. Metadata bypasses
// it unless its records are rows the query filters.
bool filters_kind(const ViewDefinition& view, RecordKind kind) {
    return kind != RecordKind::Metadata || view.filter_metadata ||
           view.metadata_records;
}

// `line` from its record on: past the comma a JSON-array trace may put
// before a record instead of after the one before.
dstd::StringView past_lead_comma(dstd::StringView line) {
    if (!line.empty() && line[0] == '{') return line;
    std::size_t at = 0;
    while (at < line.size() &&
           (line[at] == ' ' || line[at] == '\t' || line[at] == '\r'))
        ++at;
    return at < line.size() && line[at] == ',' ? line.substr(at + 1) : line;
}

// The length of the record on a line: without trailing blanks and the comma
// a JSON-array trace ends records with; 0 for the array's "[" and "]" lines.
std::size_t record_size(dstd::StringView text) {
    const char* const line = text.data();
    std::size_t len = text.size();
    while (len > 0 && (line[len - 1] == ' ' || line[len - 1] == '\t' ||
                       line[len - 1] == '\r'))
        --len;
    if (len > 0 && line[len - 1] == ',') --len;
    const dstd::StringView record(line, len);
    return record == "[" || record == "]" ? 0 : len;
}

// What a by-path view decodes of a record. With `schema` every leaf is needed,
// so there is no projection.
detail::DecodeOptions by_path_options(const ViewScannerInput& input,
                                      bool schema, detail::DecodeHints& hints) {
    return {.capture_schema = schema,
            .paths = schema || input.view.paths.empty() ? nullptr
                                                        : &input.view.paths,
            .record_schema = input.view.record_schema,
            .path_fields = &input.view.path_fields,
            .max_children = schema ? detail::INDEX_MAX_CHILDREN : 0,
            .hints = &hints,
            .skip_never_indexed = schema && input.fold_skip_never_indexed};
}

// Decode a parsed record into `ev`, with the view's decoder. A fold that
// captures schema needs every leaf, so it gets no projection.
void decode_into(detail::FoldEvent& ev, simdjson::dom::element root,
                 const ViewScannerInput& input, bool schema,
                 detail::DecodeHints& hints, dstd::StringView line) {
    if (input.view.by_path) {
        detail::decode_record_into(ev, root, *input.fold_intern,
                                   by_path_options(input, schema, hints));
        return;
    }
    detail::extract_fold_event_into(
        ev, root, *input.fold_intern, input.fold_needs_args,
        input.fold_extra_fields, schema, &hints, line);
}

// As decode_into, reading the record on demand, for a line the DOM parser
// refuses. `schema` is whether a dftracer event enumerates its schema leaves.
void decode_into(detail::FoldEvent& ev, json::Value& record,
                 const ViewScannerInput& input, bool schema,
                 detail::DecodeHints& hints,
                 dftracer::utils::dstd::InternCache* cache) {
    if (input.view.by_path) {
        detail::decode_record_into(
            ev, record, *input.fold_intern,
            by_path_options(input, input.fold_capture_schema, hints), cache);
        return;
    }
    detail::extract_fold_event_into(ev, record, *input.fold_intern,
                                    input.fold_needs_args, cache,
                                    input.fold_extra_fields, schema, &hints);
}

dstd::Optional<double> number_of(json::Value& v) {
    const json::Value::Type type = v.type();
    if (type != json::Value::Type::Int && type != json::Value::Type::Double)
        return dstd::nullopt;
    return v.as_double();
}

// A whole number of microseconds that a double can round.
dstd::Optional<std::uint64_t> exact_micros(json::Value& v, double us,
                                           double factor) {
    if (factor != 1 || us < 0x1p53) return dstd::nullopt;
    return json::detail::exact_unsigned(v.raw());
}

bool in_role_window(json::Value& root, const ViewDefinition& view) {
    dstd::Optional<std::uint64_t> whole;
    auto time = [&](json::Value& t) -> dstd::Optional<double> {
        const bool is_text = t.type() == json::Value::Type::String;
        double us;
        if (is_text) {
            const auto text = t.as_string();
            if (!text) return dstd::nullopt;
            const auto start = trace::index::iso8601_micros(*text);
            if (!start) return dstd::nullopt;
            us = static_cast<double>(*start);
            if (us >= 0x1p53) whole = static_cast<std::uint64_t>(*start);
        } else {
            const auto d = number_of(t);
            if (!d) return dstd::nullopt;
            us = *d * view.time_factor;
            whole = exact_micros(t, us, view.time_factor);
        }
        if (!is_role_time(view.time_type, is_text, us, whole.has_value()))
            return dstd::nullopt;
        return us;
    };
    const auto ts = json::at_raw_path(root, view.time_path, time);
    if (!ts || !*ts) return false;
    double dur = 0;
    if (view.window_overlap && !view.duration_path.empty()) {
        auto number = [](json::Value& d) { return number_of(d); };
        const auto d = json::at_raw_path(root, view.duration_path, number);
        if (d && *d) dur = **d * view.duration_factor;
    }
    if (whole)
        return in_window(whole,
                         dur < 0x1p64 ? static_cast<std::uint64_t>(
                                            std::ceil(std::max(dur, 0.0)))
                                      : UINT64_MAX,
                         view);
    return in_window(**ts, dur, view);
}

// The first member of a record named `field`, also when its name is written
// with an escape ("ts"), else the arg of that name (duql::BuiltinPlace).
// `plain` is true for a line known to hold no backslash.
template <class Read>
auto read_member(json::Value& root, duql::BuiltinField field, bool plain,
                 Read&& read) {
    const dstd::StringView name = duql::builtin_name(field);
    // A plain lookup resumes where the last one stopped, so it starts over.
    if (plain) json::detail::ValueAccess::rewind(root);
    if (auto v = plain ? root.find(name) : root.find_first(name))
        return read(*v);
    using Out = decltype(read(root));
    json::detail::ValueAccess::rewind(root);
    if (auto args = root.find_first("args");
        args && args->type() == json::Value::Type::Object)
        if (auto v = args->find_first(name)) return read(*v);
    json::detail::ValueAccess::rewind(root);
    if (auto v = root.find_first(duql::arg_key(field))) return read(*v);
    return Out{};
}

bool in_window(json::Value& root, const ViewDefinition& view, bool plain,
               std::uint16_t& unfit) {
    if (!view.window) return true;
    if (!view.time_path.empty()) return in_role_window(root, view);
    static thread_local dstd::StringArena strings(256);
    strings.clear();
    const auto axis = [&](duql::BuiltinField field) {
        return read_member(
            root, field, plain,
            [&](json::Value& v) -> dstd::Optional<std::uint64_t> {
                return as_axis(duql::read_builtin(field, v.raw(), strings),
                               field, unfit);
            });
    };
    const auto ts = axis(duql::BuiltinField::Ts);
    return in_window(
        ts, view.window_overlap ? axis(duql::BuiltinField::Dur).value_or(0) : 0,
        view);
}

}  // namespace

bool query_matches(json::Value& event, const duql::Query& query,
                   const duql::FieldRules& rules) {
    json::detail::EventView view;
    if (!json::detail::ValueAccess::event(event, view)) return false;
    const duql::OnDemandEvent line(*view.doc, view.text, *view.strings);
    const bool kept =
        duql::evaluate(duql::detail::QueryAccess::root(query), line, rules);
    if (line.broken) json::detail::ValueAccess::mark_broken(event);
    return kept;
}

void PathNotes::start_unit(dstd::StringView file,
                           const dftracer::utils::store::SourceStat& revision) {
    left_ = common::constants::scan::NOTED_UNIT_EVENTS;
    file_ = file;
    revision_ = revision;
    scratch_.reset();
}

void PathNotes::read(json::Value& event, bool plain) {
    using json::detail::ValueAccess;
    constexpr std::size_t SCRATCH_BYTES = std::size_t{1} << 20;
    if (!is_open() || ValueAccess::broken(event)) return;
    ValueAccess::rewind(event);
    if (!view_->by_path && trace::record_kind(event, plain) != RecordKind::Row)
        return;
    ValueAccess::rewind(event);
    if (!scratch_) scratch_ = dstd::make_unique<Scratch>();
    detail::FoldEvent& ev = scratch_->events.append();
    if (view_->by_path)
        detail::decode_record_into(ev, event, scratch_->intern,
                                   {.capture_schema = true,
                                    .record_schema = view_->record_schema,
                                    .max_children = detail::INDEX_MAX_CHILDREN,
                                    .hints = &scratch_->hints});
    else
        detail::extract_fold_event_into(ev, event, scratch_->intern, true,
                                        nullptr, nullptr, true,
                                        &scratch_->hints);
    if (!ValueAccess::broken(event)) {
        auto at = files_.find(file_);
        if (at == files_.end())
            at = files_.try_emplace(dstd::String(file_)).first;
        at->second.revision = revision_;
        at->second.is_partial = true;
        auto& paths = at->second.paths;
        for (const auto& [leaf, tag] : ev.schema_leaves) {
            const dstd::StringView path = scratch_->intern.resolve(leaf);
            auto noted = paths.find(path);
            if (noted == paths.end()) {
                if (path_count_ == common::constants::scan::NOTED_PATHS)
                    continue;
                ++path_count_;
                noted = paths.try_emplace(dstd::String(path)).first;
            }
            trace::index::extensions::observe_catalog_path(noted->second, tag);
        }
    }
    scratch_->events.clear();
    if (scratch_->intern.allocated_bytes() > SCRATCH_BYTES) scratch_.reset();
    --left_;
}

void PathNotes::add_to(detail::ScannedCatalogs& into) const {
    for (const auto& [file, noted] : files_) {
        const auto [at, is_new] = into.try_emplace(file, noted);
        if (is_new) continue;
        for (const auto& [path, stat] : noted.paths)
            trace::index::extensions::add_path_stat(at->second.paths, path,
                                                    stat);
    }
}

// A lookup that failed on a record left its error in its slot, since the
// evaluator returns one value per record.
dstd::Result<void> check_lookups(const duql::Query& query) {
    if (const auto failure =
            duql::lookup_failure(duql::detail::QueryAccess::root(query)))
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  failure->message);
    return {};
}

namespace {

struct LineScan {
    const ViewScannerInput& input;
    const dstd::Optional<duql::Query>* query;
    bool use_query;
    ViewScannerBatch& batch;
    detail::FoldEventBuffer& pool;
    detail::DecodeHints& hints;
    dftracer::utils::dstd::InternCache* cache;
    json::Document& document;
    dftracer::utils::json::RecordParser& parser;
    // Whether the line may hold a backslash, so a name written with an escape.
    bool escaped = true;
    PathNotes* notes = nullptr;
    // Whether the scan gave a data event, with which the notes of a scan for
    // one answer end.
    bool has_row = false;
    // The number of the line in the unit. A first line that is empty holds the
    // end of one that opened before the unit, and does not count.
    std::uint64_t line = 0;

    void note_unfit(std::uint16_t fields) {
        if (fields) batch.unfit.add(fields, input.unit_seq, line);
    }

    bool is_noting() const {
        return notes && !(has_row && !notes->is_shared()) && notes->is_open();
    }
};

// A line that the scan drops unparsed, for its paths alone.
void note_dropped_line(LineScan& ls, dstd::StringView line) {
    if (line.empty()) return;
    auto parsed = ls.document.parse(line);
    if (parsed && parsed->type() == json::Value::Type::Object)
        ls.notes->read(*parsed, !ls.escaped);
}

void emit_event(LineScan& ls, dstd::StringView line) {
    ls.batch.events.emplace_back(line);
}

// Without a query or args, the decode's own walk reads ph, ts and dur, so the
// phase and the window are checked on the decoded event.
void scan_decoded(LineScan& ls, json::Value& event, dstd::StringView line) {
    const ViewScannerInput& input = ls.input;
    const ViewDefinition& view = input.view;
    ViewScannerBatch& batch = ls.batch;
    detail::FoldEvent& ev = ls.pool.append();
    decode_into(ev, event, input, false, ls.hints, ls.cache);
    if (json::detail::ValueAccess::broken(event)) {
        ls.pool.discard_last();
        ++batch.lines_invalid;
        return;
    }
    const RecordKind kind = record_kind(ev);
    if (kind == RecordKind::Row) batch.events_scanned++;
    const bool metadata = kind == RecordKind::Metadata;
    const bool match = reads_kind(view, kind) &&
                       (metadata || !view.window ||
                        in_window(has_mark(ev, detail::FieldMark::NullTs)
                                      ? dstd::nullopt
                                      : dstd::Optional<std::uint64_t>(ev.ts),
                                  ev.dur, view));
    std::uint16_t reads = match ? view.reads_builtins : std::uint16_t{0};
    if (view.window && kind == RecordKind::Row) {
        reads |= duql::field_bit(duql::BuiltinField::Ts);
        if (view.window_overlap)
            reads |= duql::field_bit(duql::BuiltinField::Dur);
    }
    ls.note_unfit(unfit_fields(ev) & reads);
    if (!match) {
        ls.pool.discard_last();
        return;
    }
    batch.values_unconverted += unconverted_count(ev);
    if (input.fold_keep_raw) emit_event(ls, line);
    ls.has_row |= kind == RecordKind::Row;
    batch.events_matched++;
}

// One line read on demand: the window, the query and the fold decode all
// read the same parse, which a syntax error in a part they reach drops.
void scan_event(LineScan& ls, json::Value& event, dstd::StringView line) {
    const ViewScannerInput& input = ls.input;
    ViewScannerBatch& batch = ls.batch;
    if (input.fold_intern && !input.fold_needs_args && !ls.use_query &&
        !input.view.by_path && input.view.time_path.empty() &&
        !input.fold_capture_schema) {
        scan_decoded(ls, event, line);
        return;
    }
    std::uint16_t unfit = 0;
    const duql::FieldRules rules = input.view.field_rules(&unfit);
    const RecordKind kind = input.view.by_path
                                ? RecordKind::Row
                                : trace::record_kind(event, !ls.escaped);
    const bool match = reads_kind(input.view, kind) &&
                       (kind == RecordKind::Metadata ||
                        in_window(event, input.view, !ls.escaped, unfit)) &&
                       (!ls.use_query || !filters_kind(input.view, kind) ||
                        query_matches(event, **ls.query, rules));
    if (json::detail::ValueAccess::broken(event)) {
        ++batch.lines_invalid;
        return;
    }
    if (kind == RecordKind::Row) batch.events_scanned++;
    if (!match) {
        ls.note_unfit(unfit);
        return;
    }
    if (input.fold_intern) {
        json::detail::ValueAccess::rewind(event);
        decode_into(ls.pool.append(), event, input,
                    kind == RecordKind::Row && input.fold_capture_schema,
                    ls.hints, ls.cache);
        if (json::detail::ValueAccess::broken(event)) {
            ls.pool.discard_last();
            ++batch.lines_invalid;
            return;
        }
        if (!input.view.time_path.empty() && !ls.pool.back().has_time_role) {
            ls.pool.discard_last();
            return;
        }
        batch.values_unconverted += unconverted_count(ls.pool.back());
        unfit = static_cast<std::uint16_t>(
            unfit | (unfit_fields(ls.pool.back()) & input.view.reads_builtins));
        if (input.fold_keep_raw) emit_event(ls, line);
    } else {
        emit_event(ls, line);
    }
    ls.note_unfit(unfit);
    ls.has_row |= kind == RecordKind::Row;
    batch.events_matched++;
}

void scan_line(LineScan& ls, dstd::StringView line) {
    auto parsed = ls.document.parse(line);
    if (!parsed || parsed->type() != json::Value::Type::Object) {
        ++ls.batch.lines_invalid;
        return;
    }
    const std::uint64_t matched = ls.batch.events_matched;
    scan_event(ls, *parsed, line);
    if (!ls.is_noting()) return;
    const bool is_kept = ls.batch.events_matched != matched;
    if (is_kept && !ls.input.fold_intern && ls.notes->is_shared()) return;
    ls.notes->read(*parsed, !ls.escaped);
}

// One line read through the DOM, for a dftracer fold that captures schema. A
// line the DOM parser refuses goes to scan_line.
void scan_dom_line(LineScan& ls, dstd::StringView line) {
    const ViewScannerInput& input = ls.input;
    ViewScannerBatch& batch = ls.batch;
    auto result = ls.parser.parse(line.data(), line.size());
    if (result.error()) {
        // A line the DOM parser refuses is read on demand.
        scan_line(ls, line);
        return;
    }
    if (!result.value_unsafe().is_object()) {
        ++batch.lines_invalid;
        return;
    }
    auto root = result.value_unsafe();
    JsonValue json(root);
    static thread_local dstd::StringArena strings(256);
    strings.clear();
    const simdjson::dom::object members = root.get_object().value_unsafe();
    const RecordKind kind = trace::record_kind(members, line);
    std::uint16_t unfit = 0;
    const duql::FieldRules rules = input.view.field_rules(&unfit, line);
    if (kind == RecordKind::Row) batch.events_scanned++;
    const bool match =
        reads_kind(input.view, kind) &&
        (kind == RecordKind::Metadata ||
         in_window(members, input.view, line, strings, unfit)) &&
        (!ls.use_query || !filters_kind(input.view, kind) ||
         duql::evaluate(duql::detail::QueryAccess::root(**ls.query), json,
                        rules));
    if (!match) {
        ls.note_unfit(unfit);
        return;
    }
    decode_into(ls.pool.append(), root, input,
                kind == RecordKind::Row && input.fold_capture_schema, ls.hints,
                line);
    batch.values_unconverted += unconverted_count(ls.pool.back());
    ls.note_unfit(static_cast<std::uint16_t>(
        unfit | (unfit_fields(ls.pool.back()) & input.view.reads_builtins)));
    if (input.fold_keep_raw) emit_event(ls, line);
    batch.events_matched++;
}

}  // namespace

void UnfitValues::add(std::uint16_t fields, std::size_t in_unit,
                      std::uint64_t at_line) {
    if (count == 0) {
        unit = in_unit;
        line = at_line;
        field = static_cast<duql::BuiltinField>(std::countr_zero(fields));
    }
    count += static_cast<std::uint64_t>(std::popcount(fields));
}

void UnfitValues::merge(const UnfitValues& o) {
    if (o.count == 0) return;
    const std::uint64_t total = count + o.count;
    if (count == 0 || o.unit < unit || (o.unit == unit && o.line < line))
        *this = o;
    count = total;
}

void UnfitValues::warn(dstd::PathView file, std::uint64_t at_line) const {
    if (count == 0) return;
    const dstd::String where =
        at_line ? dstd::fmt<"{}:{}">(file, at_line) : dstd::String(file.str());
    DFTRACER_UTILS_LOG_WARN(
        "{} value(s) of built-in fields do not fit their field and read as "
        "null; the first is '{}' in {}",
        count, duql::builtin_name(field), where);
}

void ScanCounts::add_to(ExportStats& st) const {
    st.events_matched += events_matched;
    st.events_scanned += events_scanned;
    st.lines_invalid += lines_invalid;
    st.values_unconverted += values_unconverted;
}

ViewScannerInput& ViewScannerInput::with_file_path(dstd::Path path) {
    file_path = std::move(path);
    return *this;
}

ViewScannerInput& ViewScannerInput::with_index_path(dstd::Path path) {
    index_path = std::move(path);
    return *this;
}

ViewScannerInput& ViewScannerInput::with_checkpoint_size(std::size_t sz) {
    checkpoint_size = sz;
    return *this;
}

ViewScannerInput& ViewScannerInput::with_byte_range(std::size_t start,
                                                    std::size_t end) {
    start_byte = start;
    end_byte = end;
    return *this;
}

ViewScannerInput& ViewScannerInput::with_checkpoint_idx(std::uint64_t idx) {
    checkpoint_idx = idx;
    return *this;
}

ViewScannerInput& ViewScannerInput::with_batch_size(std::size_t sz) {
    batch_size = sz;
    return *this;
}

ViewScannerInput& ViewScannerInput::with_view(const ViewDefinition& v) {
    view = v;
    return *this;
}

// A record's kind, and with a window its ts and dur, read without a DOM.
struct EventProbe {
    RecordKind kind = RecordKind::NoPhase;
    dstd::Optional<std::uint64_t> ts;
    dstd::Optional<std::uint64_t> dur;
    // As FieldRules::unfit.
    std::uint16_t unfit = 0;
};

// Reads what a scan with no query and no metadata records decides on, by
// simdjson On-Demand: structural indexing with no DOM. On-Demand needs the
// padded buffer, which calls reuse.
static EventProbe probe_event(dstd::StringView text,
                              const ViewDefinition& view) {
    using duql::BuiltinField;
    using duql::BuiltinPlace;
    const char* const data = text.data();
    const std::size_t n = text.size();
    thread_local simdjson::ondemand::parser parser;
    thread_local dstd::String padbuf;
    thread_local dstd::StringArena strings(256);
    strings.clear();
    padbuf.assign(data, n);
    padbuf.resize(n + simdjson::SIMDJSON_PADDING);
    EventProbe p;
    simdjson::ondemand::document doc;
    simdjson::error_code code =
        parser.iterate(padbuf.data(), n, padbuf.size()).get(doc);
    if (json::detail::is_repairable(code)) {
        json::detail::repair_line(padbuf.data(), n);
        code = parser.iterate(padbuf.data(), n, padbuf.size()).get(doc);
    }
    simdjson::ondemand::object record;
    if (code || doc.get_object().get(record)) return p;
    const dstd::StringView line(padbuf.data(), n);
    const bool has_window = view.window.has_value();
    // A bit per field still to read, from the record, then from its args. The
    // first member of a name wins, whatever its spelling.
    unsigned left = 1U << static_cast<unsigned>(BuiltinField::Ph);
    if (has_window) left |= 1U << static_cast<unsigned>(BuiltinField::Ts);
    if (has_window && view.window_overlap)
        left |= 1U << static_cast<unsigned>(BuiltinField::Dur);
    bool has_arg_key = false;
    const auto read = [&](simdjson::ondemand::object& object,
                          BuiltinPlace place) {
        for (auto member : object) {
            simdjson::ondemand::field field;
            if (std::move(member).get(field)) break;
            const auto key = json::detail::read_key(field.key(), line, strings);
            if (!key) break;
            has_arg_key |= common::has_args_prefix(*key);
            const BuiltinField which = duql::field_at(place, *key);
            const unsigned bit = 1U << static_cast<unsigned>(which);
            if (which != BuiltinField::None && (left & bit)) {
                left &= ~bit;
                const char* const at = field.value().raw_json_token().data();
                const duql::BuiltinValue v = duql::read_builtin(
                    which,
                    line.substr(static_cast<std::size_t>(at - line.data())),
                    strings);
                if (which == BuiltinField::Ph)
                    p.kind = trace::record_kind(v);
                else
                    (which == BuiltinField::Ts ? p.ts : p.dur) =
                        as_axis(v, which, p.unfit);
                if (left == 0) break;
            }
        }
    };
    read(record, BuiltinPlace::Record);
    if (left == 0 || record.reset().error()) return p;
    const bool may_spell_args = has_arg_key;
    simdjson::ondemand::object args;
    if (!record.find_field_unordered("args").get_object().get(args))
        read(args, BuiltinPlace::Args);
    if (left != 0 && may_spell_args && !record.reset().error())
        read(record, BuiltinPlace::ArgKey);
    return p;
}

coro::AsyncGenerator<dstd::Result<ViewScannerBatch>>
ViewScannerUtility::operator()(const ViewScannerInput& input) {
    DFTRACER_UTILS_TRACE_SCOPE("read view");
    const dstd::Optional<duql::Query>* query_src =
        input.query ? &input.query : &input.view.query;

    const auto& query = *query_src;
    bool use_query = query.has_value();

    // Metadata lines bypass the query, so only a scan returning none may drop
    // lines unparsed.
    dstd::Optional<trace::index::plan::Prefilter> prefilter;
    if (use_query && input.view.prefilter && !input.view.include_metadata)
        prefilter.emplace(*query, !input.view.by_path);
    dstd::Optional<trace::index::plan::Prefilter::Gate> gate;
    if (prefilter && !prefilter->empty()) gate.emplace(*prefilter);

    auto reader_input =
        trace::reader::IndexedReadInput::from_file(input.file_path)
            .with_index(input.index_path);
    if (input.checkpoint_size > 0) {
        reader_input.with_checkpoint_size(input.checkpoint_size);
    }
    dstd::SharedPtr<trace::index::gzip::CheckpointIndexer> indexer =
        input.indexer;
    if (indexer) {
        const auto loaded = indexer->load();
        if (!loaded) {
            co_yield dstd::Result<ViewScannerBatch>(loaded.error());
            co_return;
        }
        // An index that lost the file since the plan is built again below.
        if (!indexer->is_indexed()) indexer.reset();
    }
    dstd::SharedPtr<trace::reader::internal::Reader> reader;
    if (indexer) {
        auto made = trace::reader::internal::ReaderFactory::create(indexer);
        if (!made) {
            co_yield dstd::Result<ViewScannerBatch>(made.error());
            co_return;
        }
        reader = std::move(*made);
    } else {
        trace::reader::IndexedFileReaderUtility reader_utility;
        auto made = co_await reader_utility(reader_input);
        if (!made) {
            co_yield dstd::Result<ViewScannerBatch>(made.error());
            co_return;
        }
        reader = std::move(*made);
    }

    // Candidates are gzip-member-aligned byte ranges. A member's last event has
    // its content in this member but its terminating '\n' as the first byte of
    // the next member, and member-anchored seeking cannot look back past the
    // member start to reclaim it. Extend each range to the next newline so the
    // straddling event is read here; the next member then opens on that '\n'
    // and skips the resulting empty leading line, so nothing is dropped or
    // doubled.
    auto opened = reader->stream(
        trace::reader::internal::StreamConfig()
            .stream_type(trace::reader::internal::StreamType::MultiLinesBytes)
            .range_type(trace::reader::internal::RangeType::ByteRange)
            .buffer_size(input.batch_size)
            .extend_to_line_boundary(true)
            .from(input.start_byte)
            .to(input.end_byte));
    if (!opened) {
        co_yield dstd::Result<ViewScannerBatch>(opened.error());
        co_return;
    }
    auto stream = std::move(*opened);

    ViewScannerBatch batch;
    detail::FoldEventBuffer local_pool;
    detail::FoldEventBuffer& pool =
        input.fold_buffer ? *input.fold_buffer : local_pool;

    dftracer::utils::json::RecordParser parser;
    dftracer::utils::json::Document document;
    detail::DecodeHints hints;
    dstd::Optional<dftracer::utils::dstd::InternCache> local_cache;
    dftracer::utils::dstd::InternCache* cache = input.fold_cache;
    if (!cache && input.fold_intern) {
        local_cache.emplace(*input.fold_intern);
        cache = &*local_cache;
    }
    // A dftracer event that also enumerates its schema leaves has no on-demand
    // form.
    const bool dom_decode =
        input.fold_intern && !input.view.by_path && input.fold_capture_schema;
    LineScan scan{input, query_src, use_query, batch, pool,
                  hints, cache,     document,  parser};
    scan.notes = input.notes;
    const bool whole_lines = reader->has_damage();
    simdjson::dom::parser whole_parser;
    json::Document whole_document;

    while (!stream->done()) {
        auto read = co_await stream->read_async();
        if (!read) {
            co_yield dstd::Result<ViewScannerBatch>(read.error());
            co_return;
        }
        const auto chunk = *read;
        if (chunk.empty()) break;

        const char* data = chunk.data();
        std::size_t bytes_read = chunk.size();
        std::size_t pos = 0;

        // A schema's time field needs the parsed record for the window test.
        const bool probe_lines =
            !use_query && !input.view.include_metadata &&
            input.fold_intern == nullptr &&
            (!input.view.window || input.view.time_path.empty());
        while (pos < bytes_read) {
            const char* line_start = data + pos;
            // Chunks end on a line boundary; bytes after the last newline
            // are the file's last line, which has none.
            const char* const newline =
                data +
                dstd::simd::find_line_end(dstd::StringView(data, bytes_read),
                                          pos, scan.escaped);
            const dstd::StringView raw = past_lead_comma(dstd::StringView(
                line_start, static_cast<std::size_t>(newline - line_start)));
            const std::size_t line_size = raw.size();
            if (scan.line > 0 || line_size > 0) ++scan.line;

            if (whole_lines) {
                const std::size_t record = record_size(raw);
                if (record > 0 &&
                    !trace::reader::internal::is_whole_record(
                        whole_parser, whole_document, raw.substr(0, record))) {
                    ++batch.lines_invalid;
                    pos = (newline - data) + 1;
                    continue;
                }
            }

            // Fast path: with no query and no metadata records, the only
            // decision is to drop the records that are no events, so a
            // targeted probe replaces the full DOM parse. Fold mode needs
            // the full parse to build the FoldEvent, so it skips this.
            if (line_size > 0 && probe_lines) {
                const char* s = raw.data();
                const char* e = raw.data() + line_size;
                while (s < e &&
                       (*s == ' ' || *s == '\t' || *s == '\r' || *s == '\n'))
                    ++s;
                if (s < e && *s == '{') {
                    const EventProbe p = probe_event(raw, input.view);
                    if (input.view.by_path ||
                        !trace::leaves_out(p.kind, false)) {
                        batch.events_scanned++;
                        scan.note_unfit(p.unfit);
                        if (in_window(p.ts, p.dur.value_or(0), input.view)) {
                            batch.events.emplace_back(
                                raw.substr(0, record_size(raw)));
                            scan.has_row = true;
                            batch.events_matched++;
                        } else if (scan.is_noting()) {
                            note_dropped_line(scan,
                                              raw.substr(0, record_size(raw)));
                        }
                    }
                }
                pos = (newline - data) + 1;
                continue;
            }

            if (line_size > 0 && gate && !gate->may_match(raw)) {
                if (scan.is_noting())
                    note_dropped_line(scan, raw.substr(0, record_size(raw)));
                batch.events_scanned++;
                pos = (newline - data) + 1;
                continue;
            }

            const std::size_t json_size = record_size(raw);
            if (json_size > 0) {
                if (dom_decode)
                    scan_dom_line(scan, raw.substr(0, json_size));
                else
                    scan_line(scan, raw.substr(0, json_size));
            }

            pos = (newline - data) + 1;
        }

        if (scan.notes && scan.has_row) scan.notes->end_at_row();
        if (use_query)
            if (auto looked_up = check_lookups(*query); !looked_up) {
                co_yield dstd::Result<ViewScannerBatch>(looked_up.error());
                co_return;
            }

        // Yield at end of each chunk, string_view events point into
        // chunk data which is valid until the next co_await read_async().
        if (!batch.events.empty() || !pool.empty() || batch.lines_invalid > 0 ||
            batch.unfit.count > 0) {
            batch.fold_events = pool.events();
            co_yield dstd::Result<ViewScannerBatch>(std::move(batch));
            batch = ViewScannerBatch{};
            pool.clear();
        }
    }

    // Final batch: normally empty since batches are yielded per chunk above.
    if (!batch.events.empty() || !pool.empty() || batch.lines_invalid > 0 ||
        batch.unfit.count > 0) {
        batch.fold_events = pool.events();
        co_yield dstd::Result<ViewScannerBatch>(std::move(batch));
    }
}

}  // namespace dftracer::utils::trace::views
