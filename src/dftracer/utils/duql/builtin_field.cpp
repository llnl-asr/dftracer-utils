// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/decimal.h>
#include <dftracer/utils/common/field_ref.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/duql/builtin_field.h>
#include <dftracer/utils/duql/substr_simd.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>

namespace dftracer::utils::duql {

namespace {

using Kind = BuiltinValue::Kind;

constexpr std::array<dstd::StringView, 10> NAMES = {
    "", "pid", "tid", "ts", "dur", "name", "cat", "fhash", "hhash", "ph"};
constexpr std::array<dstd::StringView, NAMES.size()> ARG_KEYS = {
    "",          "args.pid", "args.tid",   "args.ts",    "args.dur",
    "args.name", "args.cat", "args.fhash", "args.hhash", "args.ph"};

BuiltinValue of_number(std::uint64_t n) { return {Kind::Whole, n, {}}; }
BuiltinValue of_text(dstd::StringView s) { return {Kind::Text, 0, s}; }

BuiltinValue of_whole(dstd::StringView spelling) {
    if (const auto n = json::detail::exact_unsigned(spelling))
        return of_number(*n);
    return {Kind::Unfit, 0, {}};
}

BuiltinValue from_string(BuiltinField field, dstd::StringView text) {
    if (is_number_field(field)) return of_whole(text);
    if (field == BuiltinField::Ph)
        if (const std::uint8_t code = phase_code(text)) return of_number(code);
    return of_text(text);
}

// `token` spells a JSON number or a bool.
BuiltinValue from_spelling(BuiltinField field, dstd::StringView token) {
    if (is_number_field(field)) return of_whole(token);
    if (field == BuiltinField::Ph)
        if (const auto n = json::detail::exact_unsigned(token);
            n && *n >= 1 && *n <= 4)
            return of_number(*n);
    return of_text(token);
}

// The number that the digits at the front of `json` spell, when nothing else
// belongs to it. Most times, pids and tids take this way.
dstd::Optional<std::uint64_t> plain_digits(dstd::StringView json) {
    constexpr std::size_t MAX_DIGITS = 19;
    std::uint64_t n = 0;
    std::size_t at = 0;
    const std::size_t last = std::min(json.size(), MAX_DIGITS + 1);
    for (; at < last && dstd::is_ascii_digit(json[at]); ++at)
        n = n * 10 + static_cast<std::uint64_t>(json[at] - '0');
    if (at == 0 || at > MAX_DIGITS || (json[0] == '0' && at > 1))
        return dstd::nullopt;
    if (at < json.size() && json[at] != ',' && json[at] != '}')
        return dstd::nullopt;
    return n;
}

BuiltinValue from_container(bool empty) {
    return {empty ? Kind::Null : Kind::Unfit, 0, {}};
}

bool is_empty_container(dstd::StringView json) {
    const std::size_t next = json.find_first_not_of(" \t\r\n", 1);
    return next != dstd::StringView::npos &&
           (json[next] == '}' || json[next] == ']');
}

// The digits `line` has for a number of its record; empty when unreadable.
dstd::StringView spelling_in(dstd::StringView line, BuiltinField field,
                             BuiltinPlace place, dstd::StringArena& strings) {
    static thread_local json::Document document;
    if (line.empty()) return {};
    auto root = document.parse(line);
    if (!root) return {};
    dstd::Optional<json::Value> value;
    if (place == BuiltinPlace::Args) {
        value = root->find_first("args");
        if (value) value = value->find_first(builtin_name(field));
    } else {
        value = root->find_first(place == BuiltinPlace::ArgKey
                                     ? arg_key(field)
                                     : builtin_name(field));
    }
    return value ? strings.push(value->raw()) : dstd::StringView();
}

}  // namespace

BuiltinField builtin_field(dstd::StringView path) {
    // Each record may ask this of all its names.
    switch (path.size()) {
        case 2:
            if (path == "ph") return BuiltinField::Ph;
            if (path == "ts") return BuiltinField::Ts;
            break;
        case 3:
            if (path == "pid") return BuiltinField::Pid;
            if (path == "tid") return BuiltinField::Tid;
            if (path == "dur") return BuiltinField::Dur;
            if (path == "cat") return BuiltinField::Cat;
            break;
        case 4:
            if (path == "name") return BuiltinField::Name;
            break;
        case 5:
            if (path == "fhash") return BuiltinField::Fhash;
            if (path == "hhash") return BuiltinField::Hhash;
            break;
        default:
            break;
    }
    return BuiltinField::None;
}

bool may_hold_any(dstd::StringView record, std::uint16_t fields) {
    constexpr dstd::Pair<BuiltinField, dstd::StringView> QUOTED[] = {
        {BuiltinField::Pid, "\"pid\""},   {BuiltinField::Tid, "\"tid\""},
        {BuiltinField::Ts, "\"ts\""},     {BuiltinField::Dur, "\"dur\""},
        {BuiltinField::Name, "\"name\""}, {BuiltinField::Cat, "\"cat\""}};
    constexpr std::uint16_t QUOTED_BITS = [&] {
        std::uint16_t bits = 0;
        for (const auto& [field, quoted] : QUOTED) bits |= field_bit(field);
        return bits;
    }();
    if (!(fields & QUOTED_BITS)) return false;
    if (record.find('\\') != dstd::StringView::npos) return true;
    for (const auto& [field, quoted] : QUOTED)
        if ((fields & field_bit(field)) &&
            detail::substr_find(record, quoted) >= 0)
            return true;
    return false;
}

bool may_hold_odd_hash(dstd::StringView record) {
    if (record.find('\\') != dstd::StringView::npos) return true;
    const auto skip_space = [&record] {
        while (!record.empty() && dstd::is_ascii_space(record.front()))
            record.remove_prefix(1);
    };
    constexpr dstd::StringView TAIL = "hash\"";
    for (;;) {
        const std::int64_t at = detail::substr_find(record, TAIL);
        if (at < 0) return false;
        const auto pos = static_cast<std::size_t>(at);
        const bool is_ours = pos >= 2 && record[pos - 2] == '"' &&
                             (record[pos - 1] == 'f' || record[pos - 1] == 'h');
        record.remove_prefix(pos + TAIL.size());
        if (!is_ours || record.starts_with(":\"")) continue;
        skip_space();
        if (!record.starts_with(':')) continue;
        record.remove_prefix(1);
        skip_space();
        if (!record.starts_with('"')) return true;
    }
}

dstd::StringView builtin_name(BuiltinField field) {
    return NAMES[static_cast<std::size_t>(field)];
}

dstd::StringView arg_key(BuiltinField field) {
    return ARG_KEYS[static_cast<std::size_t>(field)];
}

BuiltinField field_at(BuiltinPlace place, dstd::StringView key) {
    if (place == BuiltinPlace::Record) return builtin_field(key);
    if (place == BuiltinPlace::ArgKey) {
        if (!key.starts_with(common::ARGS_PREFIX)) return BuiltinField::None;
        key.remove_prefix(common::ARGS_PREFIX.size());
    }
    const BuiltinField field = builtin_field(key);
    return field == BuiltinField::Ph ? BuiltinField::None : field;
}

BuiltinValue read_builtin(BuiltinField field, dstd::StringView json,
                          dstd::StringArena& strings) {
    if (json.empty()) return {};
    switch (json.front()) {
        case '{':
        case '[':
            return from_container(is_empty_container(json));
        case 'n':
            return {};
        case '"': {
            const auto text = json::detail::read_string(
                json::detail::value_extent(json), strings);
            if (!text) return {Kind::Unfit, 0, {}};
            return from_string(field, *text);
        }
        default:
            if (is_number_field(field))
                if (const auto n = plain_digits(json)) return of_number(*n);
            return from_spelling(field, json::detail::value_extent(json));
    }
}

BuiltinValue read_builtin(BuiltinField field, simdjson::dom::element value,
                          dstd::StringArena& strings, dstd::StringView line,
                          BuiltinPlace place) {
    using Type = simdjson::dom::element_type;
    switch (value.type()) {
        case Type::NULL_VALUE:
            return {};
        case Type::OBJECT:
            return from_container(value.get_object().value_unsafe().size() ==
                                  0);
        case Type::ARRAY:
            return from_container(value.get_array().value_unsafe().size() == 0);
        case Type::STRING:
            return from_string(field, value.get_string().value_unsafe());
        case Type::BOOL:
            return from_spelling(
                field, value.get_bool().value_unsafe() ? "true" : "false");
        case Type::UINT64:
        case Type::INT64:
            if (std::uint64_t n = 0;
                is_number_field(field) && !value.get_uint64().get(n))
                return of_number(n);
            break;
        case Type::BIGINT:
            return from_spelling(field, value.get_bigint().value_unsafe());
        default:
            break;
    }
    const dstd::StringView spelled = spelling_in(line, field, place, strings);
    if (!spelled.empty()) return from_spelling(field, spelled);
    char digits[40];
    char* end = digits;
    if (std::int64_t i = 0; !value.get_int64().get(i))
        end = dstd::to_chars_i64(digits, digits + sizeof(digits), i);
    else if (std::uint64_t u = 0; !value.get_uint64().get(u))
        end = dstd::to_chars_u64(digits, digits + sizeof(digits), u);
    else if (double d = 0; !value.get_double().get(d))
        end = dstd::to_chars_double(digits, digits + sizeof(digits), d);
    return from_spelling(field,
                         strings.push(dstd::StringView(
                             digits, static_cast<std::size_t>(end - digits))));
}

dstd::Optional<FoundBuiltin> find_builtin(BuiltinField field,
                                          simdjson::dom::object root) {
    simdjson::dom::element value;
    if (!root.at_key(builtin_name(field)).get(value))
        return FoundBuiltin{value, BuiltinPlace::Record};
    if (field == BuiltinField::Ph) return dstd::nullopt;
    simdjson::dom::object args;
    if (!root.at_key("args").get_object().get(args) &&
        !args.at_key(builtin_name(field)).get(value))
        return FoundBuiltin{value, BuiltinPlace::Args};
    if (!root.at_key(arg_key(field)).get(value))
        return FoundBuiltin{value, BuiltinPlace::ArgKey};
    return dstd::nullopt;
}

BuiltinValue read_builtin(BuiltinField field, simdjson::dom::object root,
                          dstd::StringArena& strings, dstd::StringView line) {
    const auto found = find_builtin(field, root);
    if (!found) return {};
    return read_builtin(field, found->value, strings, line, found->place);
}

dstd::Optional<LiteralValue> number_from_text(dstd::StringView text,
                                              int shift) {
    auto number = common::parse_decimal(text);
    if (!number) return dstd::nullopt;
    number->exponent += shift;
    const auto whole = number->whole();
    if (whole && *whole >= std::numeric_limits<std::int64_t>::min() &&
        *whole <= std::numeric_limits<std::int64_t>::max())
        return static_cast<std::int64_t>(*whole);
    if (whole && *whole >= 0 &&
        *whole <= std::numeric_limits<std::uint64_t>::max())
        return static_cast<std::uint64_t>(*whole);
    return number->nearest();
}

}  // namespace dftracer::utils::duql
