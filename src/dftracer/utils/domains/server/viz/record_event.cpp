// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/field_ref.h>
#include <dftracer/utils/domains/server/json_builder.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/viz/record_event.h>
#include <dftracer/utils/domains/server/viz/scan.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/duql/builtin_field.h>
#include <dftracer/utils/json/value.h>
#include <simdjson.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::domains::server {

namespace {

dstd::Optional<dstd::StringView> event_text(simdjson::dom::element v) {
    if (!v.is_string()) return dstd::nullopt;
    return dstd::StringView(v.get_string().value_unsafe());
}
dstd::Optional<dstd::StringView> event_text(json::Value& v) {
    return v.as_string();
}

template <class Value>
void take_member(dstd::StringView key, Value& v, EventScalars& out) {
    using duql::BuiltinField;
    const BuiltinField field = duql::builtin_field(key);
    if (field == BuiltinField::None) {
        if (common::has_args_prefix(key)) out.is_odd = true;
        return;
    }
    const auto bit = duql::field_bit(field);
    if (out.seen & bit) return;
    out.seen |= bit;
    const auto number = [&] {
        const auto n = event_whole(v);
        if (!n || n->is_negative) out.is_odd = true;
        return n;
    };
    const auto text = [&] {
        const auto t = event_text(v);
        if (!t) out.is_odd = true;
        return t.value_or(dstd::StringView());
    };
    switch (field) {
        case BuiltinField::Ts: {
            const auto ts = number();
            out.has_ts = ts.has_value();
            out.ts = ts ? ts->as_double() : 0;
            return;
        }
        case BuiltinField::Dur: {
            const auto dur = number();
            out.has_dur = dur.has_value();
            out.dur = dur ? dur->as_double() : 0;
            return;
        }
        case BuiltinField::Pid: {
            const auto pid = number();
            out.has_pid = pid.has_value();
            out.pid = pid.value_or(NO_ID);
            return;
        }
        case BuiltinField::Tid: {
            const auto tid = number();
            out.tid = tid.value_or(NO_ID);
            return;
        }
        case BuiltinField::Name:
            out.name = text();
            return;
        case BuiltinField::Cat:
            out.cat = text();
            return;
        case BuiltinField::Fhash:
        case BuiltinField::Hhash:
            text();
            return;
        case BuiltinField::Ph:
            out.phase = trace::read_phase(v);
            if (out.phase == trace::RecordPhase::Unknown) out.is_odd = true;
            return;
        case BuiltinField::None:
            return;
    }
}

}  // namespace

bool parse_event_scalars(simdjson::dom::element root, EventScalars& out) {
    simdjson::dom::object members;
    if (root.get(members) != simdjson::SUCCESS) return false;
    for (auto [key, value] : members) take_member(key, value, out);
    return true;
}

bool parse_event_scalars(json::Value& root, EventScalars& out) {
    if (root.type() != json::Value::Type::Object) return false;
    root.for_each_member([&out](dstd::StringView key, json::Value value) {
        take_member(key, value, out);
    });
    return !root.is_malformed();
}

bool is_plain(const EventScalars& event, dstd::StringView raw, HashUse use) {
    return !event.is_odd &&
           (event.seen & duql::field_bit(duql::BuiltinField::Ph)) &&
           !duql::may_hold_any(raw, static_cast<std::uint16_t>(~event.seen)) &&
           (use == HashUse::None || !duql::may_hold_odd_hash(raw));
}

dstd::StringView with_text_hashes(dstd::StringView text, dstd::String& hold) {
    if (!duql::may_hold_odd_hash(text)) return text;
    json::Document document;
    auto record = document.parse(text);
    if (!record || make_plain(*record, hold) != PlainForm::Rewritten)
        return text;
    return hold;
}

bool EventReader::parse(dstd::StringView text, ReadEvent& out) {
    buffer_.assign(text);
    auto parsed = parse_string(parser_, buffer_);
    if (parsed.error()) parsed = json::parse_refused(parser_, text);
    if (parsed.get(out.root) != simdjson::SUCCESS) return false;
    out.text = text;
    out.scalars = {};
    return parse_event_scalars(out.root, out.scalars);
}

bool EventReader::read(dstd::StringView raw, HashUse use, ReadEvent& out) {
    if (!parse(raw, out)) return false;
    if (is_plain(out.scalars, raw, use)) return true;
    auto record = document_.parse(raw);
    switch (record ? make_plain(*record, plain_) : PlainForm::AsIs) {
        case PlainForm::None:
            return false;
        case PlainForm::AsIs:
            return true;
        case PlainForm::Rewritten:
            return parse(plain_, out);
    }
    return false;
}

PlainForm make_plain(json::Value& root, dstd::String& out) {
    using duql::BuiltinField;
    using duql::BuiltinPlace;
    struct Held {
        dstd::StringView json;
        BuiltinPlace place = BuiltinPlace::Record;
        bool is_odd = false;
    };
    constexpr std::size_t FIELDS = static_cast<std::size_t>(BuiltinField::Ph);
    std::array<Held, FIELDS + 1> held;
    const auto note = [&held](BuiltinPlace place, BuiltinField field,
                              json::Value& value) {
        if (field == BuiltinField::None) return;
        auto& at = held[static_cast<std::size_t>(field)];
        if (!at.json.empty() && at.place <= place) return;
        at.json = value.raw();
        at.place = place;
        const bool is_text = at.json.starts_with('"');
        const bool is_digits =
            at.json.size() < 20 &&
            std::all_of(at.json.begin(), at.json.end(), dstd::is_ascii_digit);
        const bool is_hash =
            field == BuiltinField::Fhash || field == BuiltinField::Hhash;
        at.is_odd = duql::is_number_field(field) ? !is_digits
                    : field == BuiltinField::Ph  ? !is_digits && !is_text
                                                 : !is_text;
        // The readers of a hash look for it in args as well.
        if (place != BuiltinPlace::Record &&
            !(is_hash && place == BuiltinPlace::Args))
            at.is_odd = true;
    };
    bool has_args = false;
    root.for_each_member([&](dstd::StringView key, json::Value value) {
        if (key == "args") {
            if (has_args) return;
            has_args = true;
            value.for_each_member([&](dstd::StringView arg, json::Value v) {
                note(BuiltinPlace::Args,
                     duql::field_at(BuiltinPlace::Args, arg), v);
            });
            return;
        }
        const auto field = duql::field_at(BuiltinPlace::Record, key);
        if (field != BuiltinField::None)
            note(BuiltinPlace::Record, field, value);
        else
            note(BuiltinPlace::ArgKey,
                 duql::field_at(BuiltinPlace::ArgKey, key), value);
    });
    if (root.is_malformed()) return PlainForm::AsIs;
    thread_local dstd::StringArena strings;
    strings.clear();
    const auto read = [&](BuiltinField field) {
        return duql::read_builtin(
            field, held[static_cast<std::size_t>(field)].json, strings);
    };
    const Held& ph = held[static_cast<std::size_t>(BuiltinField::Ph)];
    if (ph.json.empty() || (ph.is_odd && read(BuiltinField::Ph).kind ==
                                             duql::BuiltinValue::Kind::Null))
        return PlainForm::None;
    if (std::none_of(held.begin(), held.end(),
                     [](const Held& at) { return at.is_odd; }))
        return PlainForm::AsIs;

    thread_local simdjson::builder::string_builder b;
    b.clear();
    b.start_object();
    bool is_first = true;
    const auto add_key = [&is_first](dstd::StringView key) {
        if (!is_first) b.append_comma();
        is_first = false;
        b.escape_and_append_with_quotes(key);
        b.append_colon();
    };
    for (std::size_t i = 1; i < held.size(); ++i) {
        const Held& at = held[i];
        if (!at.is_odd) continue;
        const auto field = static_cast<BuiltinField>(i);
        const auto value = read(field);
        add_key(duql::builtin_name(field));
        if (value.kind == duql::BuiltinValue::Kind::Whole)
            b.append(value.number);
        else if (field == BuiltinField::Ph)
            b.append_raw(at.json);
        else if (value.kind == duql::BuiltinValue::Kind::Text)
            b.escape_and_append_with_quotes(value.text);
        else
            b.append_raw("null");
    }
    root.for_each_member([&](dstd::StringView key, json::Value value) {
        const auto field = duql::field_at(BuiltinPlace::Record, key);
        if (held[static_cast<std::size_t>(field)].is_odd) return;
        add_key(key);
        b.append_raw(value.raw());
    });
    b.end_object();
    out.assign(record_text(b));
    return PlainForm::Rewritten;
}

}  // namespace dftracer::utils::domains::server
