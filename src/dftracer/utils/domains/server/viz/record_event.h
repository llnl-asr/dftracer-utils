// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_VIZ_RECORD_EVENT_H
#define DFTRACER_UTILS_DOMAINS_SERVER_VIZ_RECORD_EVENT_H

// The trace fields of the served records, read through their record schema.
// The viz folds read trace events (name, pid, tid, ts, dur in microseconds);
// a path-decoded record becomes one at the scan boundary. Internal to the
// server.

#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/domains/server/viz/event_whole.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/schema.h>
#include <simdjson.h>

#include <cmath>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::domains::server {

// Parse the text of `s` in place. Appends the simdjson padding as zero bytes
// for the parse and removes it after, so simdjson never copies the text and
// never reads unwritten bytes.
template <class Parser>
inline auto parse_string(Parser& parser, dstd::String& s) {
    const std::size_t n = s.size();
    s.append(simdjson::SIMDJSON_PADDING, '\0');
    auto result = parser.parse(s.data(), n, false);
    s.resize(n);
    return result;
}

// The value at the dotted `path` under `root`. A key can hold dots itself, and
// a nested value wins over one. A bracket is a part of its key.
inline dstd::Optional<simdjson::dom::element> find_path(
    simdjson::dom::element root, dstd::StringView path) {
    dstd::String scratch;
    const auto value = json::JsonValue(root).at_column(
        common::column_name_view(path, scratch));
    if (!value.exists()) return dstd::nullopt;
    return value.raw();
}

// `v` as String(v) of JavaScript gives it, which the viewer groups single
// events by.
dstd::String js_number_text(double v);

// A scalar as display text; "" for null, objects and arrays.
inline dstd::String scalar_text(simdjson::dom::element el) {
    if (el.is_string()) return dstd::String(el.get_string().value_unsafe());
    if (el.is_int64()) return dstd::to_string(el.get_int64().value_unsafe());
    if (el.is_uint64()) return dstd::to_string(el.get_uint64().value_unsafe());
    if (el.is_double()) return js_number_text(el.get_double().value_unsafe());
    if (el.is_bool()) return el.get_bool().value_unsafe() ? "true" : "false";
    return "";
}

// The timeline id of an entity or lane value (trace::index::entity_id).
inline EventWhole lane_id(simdjson::dom::element el) {
    if (el.is_int64()) return el.get_int64().value_unsafe();
    if (el.is_uint64()) return el.get_uint64().value_unsafe();
    if (el.is_double()) {
        const double d = el.get_double().value_unsafe();
        if (auto whole = dftracer::utils::trace::index::whole_int64(d))
            return *whole;
        // Not the display text, so the number 1.25 and the text "1.25" have a
        // lane each.
        return dftracer::utils::trace::index::entity_id(
            dstd::exact_fixed_text(d));
    }
    return dftracer::utils::trace::index::entity_id(scalar_text(el));
}

// The whole number `v`, nothing for any other value. A record that spells a
// number another way comes here in its plain form (make_plain).
inline dstd::Optional<EventWhole> event_whole(simdjson::dom::element v) {
    if (v.is_int64()) return EventWhole(v.get_int64().value_unsafe());
    if (v.is_uint64()) return EventWhole(v.get_uint64().value_unsafe());
    return dstd::nullopt;
}

inline dstd::Optional<EventWhole> event_whole(json::Value& v) {
    const dstd::StringView token = v.raw();
    const auto read = [&](auto whole) -> dstd::Optional<EventWhole> {
        const char* const end = token.data() + token.size();
        const auto [at, error] = dstd::from_chars(token, whole);
        if (error != std::errc() || at != end) return dstd::nullopt;
        return EventWhole(whole);
    };
    return token.starts_with('-') ? read(std::int64_t{0})
                                  : read(std::uint64_t{0});
}

// The top-level fields that nearly every viz fold reads. `name` and `cat`
// borrow the parse buffer, so copy them before the next parse.
struct EventScalars {
    double ts = 0;
    double dur = 0;
    bool has_ts = false;
    bool has_dur = false;
    bool has_pid = false;
    // Whether a built-in field is not in its plain form (make_plain).
    bool is_odd = false;
    // The built-in fields that the record has, as duql::field_bit.
    std::uint16_t seen = 0;
    trace::RecordPhase phase = trace::RecordPhase::Unknown;
    EventWhole pid = NO_ID;
    EventWhole tid = NO_ID;
    dstd::StringView name;
    dstd::StringView cat;
};

// Reads the fields of `root` in one walk. A key that repeats keeps its first
// value, as a key lookup does. False when `root` is no object or, read on
// demand, broken.
bool parse_event_scalars(simdjson::dom::element root, EventScalars& out);
bool parse_event_scalars(json::Value& root, EventScalars& out);

enum class PlainForm : std::uint8_t {
    None,       // the record has no phase, so it is no event
    AsIs,       // it already is plain, and `out` is as it was
    Rewritten,  // `out` holds it
};

// Writes the dftracer record `root` to `out` with the value that the engine
// reads for each built-in field in the member of its name: a number as digits,
// a text as a string and a value that does not fit as null.
PlainForm make_plain(json::Value& root, dstd::String& out);

// Whether a fold reads "fhash" or "hhash" or keeps the text of its events. The
// search for a hash that is no text costs one that does not.
enum class HashUse : bool { None, Read };

// The use of a fold that groups by the column or columns `group`.
inline HashUse hash_use(dstd::StringView group) {
    return group.find("hash") == dstd::StringView::npos ? HashUse::None
                                                        : HashUse::Read;
}

// Whether the dftracer record `raw`, whose walk gave `event`, is known to be
// plain, but for its hashes when `use` is None. False when only make_plain can
// tell.
bool is_plain(const EventScalars& event, dstd::StringView raw, HashUse use);

// The event `text` of a fold with HashUse::None, to keep: `hold` gets it when
// a hash of it is no text.
dstd::StringView with_text_hashes(dstd::StringView text, dstd::String& hold);

// A record read as a trace event. The views last until the next read of the
// reader that gave it.
struct ReadEvent {
    simdjson::dom::element root;
    dstd::StringView text;
    EventScalars scalars;
};

class EventReader {
   public:
    // Reads the dftracer record `raw` in its plain form. False when it is no
    // event or no JSON object.
    bool read(dstd::StringView raw, HashUse use, ReadEvent& out);

    // Reads `text`, which is a trace event already.
    bool parse(dstd::StringView text, ReadEvent& out);

   private:
    json::RecordParser parser_;
    json::Document document_;
    dstd::String buffer_;
    dstd::String plain_;
};

// The text of one record in `b`, for a fold that cannot give an error.
inline dstd::StringView record_text(simdjson::builder::string_builder& b) {
    dstd::StringView text;
    if (b.view().get(text)) dstd::fatal("viz: json builder out of memory");
    return text;
}

// Where each trace field of the served records lives. dftracer traces keep
// their own names; a path schema maps them to its roles and a label field.
struct TraceFields {
    bool by_path = false;
    dstd::String time = "ts";
    dstd::String duration = "dur";
    dstd::String entity = "pid";
    dstd::String lane = "tid";
    dstd::String label = "name";
    // The entity field's name, which keys the source's hosts and ranks rows.
    dstd::String entity_name = "pid";
    // Microseconds per unit of time and duration.
    double time_us = 1;
    double duration_us = 1;
    // The event name of a record without a label.
    dstd::String fallback_label;

    explicit TraceFields(const dftracer::utils::trace::index::RecordSchema& s) {
        if (s.decoder != trace::index::Decoder::Path) return;
        by_path = true;
        time = s.roles.time;
        duration = s.roles.duration;
        entity = s.roles.entity;
        lane = s.roles.lane;
        time_us = trace::index::micros_per(s.roles.time_unit);
        duration_us = trace::index::micros_per(s.roles.duration_unit);
        fallback_label = s.id;
        // The label is the name role, else the field named "name", else the
        // first string field without a role.
        label = s.roles.name;
        entity_name.clear();
        for (const auto& f : s.fields) {
            if (f.role == trace::index::Role::Entity) entity_name = f.name;
            if (label.empty() && f.name == "name") label = f.path;
        }
        for (const auto& f : s.fields)
            if (label.empty() && f.role == trace::index::Role::None &&
                f.type == trace::index::FieldType::String)
                label = f.path;
    }

    // `raw` as a trace event: name (the label), pid (the entity), tid (the
    // lane), ts and dur in microseconds (dur 0 for an instant, ts absent for
    // a record without a time), ph 1 and args (the record itself). False
    // when `raw` is not a JSON object.
    bool to_event(dstd::StringView raw, dstd::String& out) const {
        thread_local dftracer::utils::json::RecordParser parser;
        thread_local dstd::String buf;
        thread_local simdjson::builder::string_builder b;
        buf.assign(raw);
        buf.append(simdjson::SIMDJSON_PADDING, '\0');
        auto res = parser.parse(buf.data(), raw.size(), false);
        if (res.error()) res = json::parse_refused(parser, raw);
        if (res.error() || !res.value_unsafe().is_object()) return false;
        const auto root = res.value_unsafe();
        auto at = [&](dstd::StringView path) {
            return path.empty() ? dstd::nullopt : find_path(root, path);
        };
        auto number = [](dstd::Optional<simdjson::dom::element> el)
            -> dstd::Optional<double> {
            if (!el || !(el->is_int64() || el->is_uint64() || el->is_double()))
                return dstd::nullopt;
            return el->get_double().value_unsafe();
        };
        b.clear();
        b.start_object();
        const auto name = at(label);
        const dstd::String text = name ? scalar_text(*name) : dstd::String();
        b.append_key_value(
            "name", dstd::StringView(text.empty() ? fallback_label : text));
        b.append_comma();
        const auto pid = at(entity);
        b.append_key_value("pid", pid ? lane_id(*pid) : EventWhole(0));
        b.append_comma();
        const auto tid = at(lane);
        b.append_key_value("tid", tid ? lane_id(*tid) : EventWhole(0));
        if (const auto ts = number(at(time))) {
            b.append_comma();
            b.append_key_value("ts", std::llround(*ts * time_us));
        }
        const auto dur = number(at(duration));
        b.append_comma();
        b.append_key_value("dur", dur ? std::llround(*dur * duration_us) : 0LL);
        b.append_comma();
        b.append_key_value("ph", 1);
        b.append_comma();
        b.escape_and_append_with_quotes("args");
        b.append_colon();
        b.append_raw(raw);
        b.end_object();
        out.assign(record_text(b));
        return true;
    }

    // Calls `fn(root, event, scalars)` with the record `raw` read as a trace
    // event; all last until `fn` returns. `record` is `raw` read on demand.
    template <typename Fn>
    void with_event(json::Value& record, dstd::StringView raw, HashUse use,
                    Fn&& fn) const {
        thread_local dftracer::utils::json::Document document;
        thread_local dstd::String ev;
        if (by_path) {
            if (!to_event(raw, ev)) return;
        } else {
            EventScalars scalars;
            if (!parse_event_scalars(record, scalars)) return;
            const PlainForm form = is_plain(scalars, raw, use)
                                       ? PlainForm::AsIs
                                       : make_plain(record, ev);
            if (form == PlainForm::AsIs) fn(record, raw, scalars);
            if (form != PlainForm::Rewritten) return;
        }
        auto parsed = document.parse(ev);
        EventScalars scalars;
        if (parsed && parse_event_scalars(*parsed, scalars))
            fn(*parsed, dstd::StringView(ev), scalars);
    }

    // A copy of the event `text` of a fold with HashUse::None, to keep.
    dstd::String kept_text(dstd::StringView text) const {
        dstd::String hold;
        return dstd::String(by_path ? text : with_text_hashes(text, hold));
    }

    // Calls `fn` with each of `events` as a ReadEvent, which lasts until `fn`
    // returns.
    template <typename Fn>
    void for_each_event(dstd::Span<const dstd::StringView> events, HashUse use,
                        Fn&& fn) const {
        thread_local EventReader reader;
        thread_local dstd::String ev;
        ReadEvent event;
        for (const auto raw : events)
            if (by_path ? to_event(raw, ev) && reader.parse(ev, event)
                        : reader.read(raw, use, event))
                fn(event);
    }
};

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_VIZ_RECORD_EVENT_H
