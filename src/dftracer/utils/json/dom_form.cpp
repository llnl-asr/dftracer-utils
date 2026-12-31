// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/buffer_room.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/json/parser_bytes.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::json {

namespace {

constexpr std::size_t MAX_DEPTH = common::constants::reader::MAX_READ_DEPTH;
constexpr dstd::StringView LARGEST_DOUBLE = "1.7976931348623157e308";

void write_string(dstd::String& out, dstd::StringView text) {
    out.push_back('"');
    append_json_escaped(out, text);
    out.push_back('"');
}

void write_double(dstd::String& out, Value& v) {
    const dstd::StringView token = v.raw();
    if (!token.empty() && token.front() != '-' && token.size() <= 20 &&
        detail::is_integer_number(token))
        if (dstd::from_chars<std::uint64_t>(token)) {
            out.append(token);
            return;
        }
    const auto d = v.as_double();
    if (!d) {
        out += "null";
        return;
    }
    if (std::isinf(*d)) {
        if (*d < 0) out.push_back('-');
        out.append(LARGEST_DOUBLE);
        return;
    }
    char buf[32];
    const auto r = dstd::to_chars(buf, buf + sizeof(buf), *d);
    dstd::StringView text(buf, static_cast<std::size_t>(r.ptr - buf));
    if (detail::is_integer_number(text) && text.size() >= 20) {
        if (text.front() == '-') {
            out.push_back('-');
            text.remove_prefix(1);
        }
        const std::size_t exponent = text.size() - 1;
        std::size_t last = text.size();
        while (last > 1 && text[last - 1] == '0') --last;
        out.push_back(text[0]);
        out.push_back('.');
        if (last > 1)
            out.append(text.substr(1, last - 1));
        else
            out.push_back('0');
        out.push_back('e');
        char digits[8];
        const auto e =
            dstd::to_chars(digits, digits + sizeof(digits), exponent);
        out.append(digits, static_cast<std::size_t>(e.ptr - digits));
        return;
    }
    out.append(text);
}

void write_value(dstd::String& out, Value& v, std::size_t depth) {
    switch (v.type()) {
        case Value::Type::Object: {
            if (depth >= MAX_DEPTH) {
                write_string(out, v.raw());
                return;
            }
            out.push_back('{');
            bool first = true;
            v.for_each_member([&](dstd::StringView key, Value child) {
                if (!first) out.push_back(',');
                first = false;
                write_string(out, key);
                out.push_back(':');
                write_value(out, child, depth + 1);
            });
            out.push_back('}');
            return;
        }
        case Value::Type::Array: {
            if (depth >= MAX_DEPTH) {
                write_string(out, v.raw());
                return;
            }
            out.push_back('[');
            bool first = true;
            v.for_each_element([&](Value child) {
                if (!first) out.push_back(',');
                first = false;
                write_value(out, child, depth + 1);
            });
            out.push_back(']');
            return;
        }
        case Value::Type::String: {
            const auto s = v.as_string();
            if (s)
                write_string(out, *s);
            else
                out += "null";
            return;
        }
        case Value::Type::Int: {
            const auto i = v.as_int();
            if (i)
                out += dstd::int_text(*i);
            else
                out += "null";
            return;
        }
        case Value::Type::Double:
            write_double(out, v);
            return;
        case Value::Type::Bool: {
            const auto b = v.as_bool();
            out += b && *b ? "true" : "false";
            return;
        }
        case Value::Type::Null:
            out += "null";
            return;
    }
}

}  // namespace

bool dom_form(dstd::StringView line, dstd::String& out) {
    thread_local Document document;
    out.clear();
    auto parsed = document.parse(line);
    if (!parsed) return false;
    const std::size_t lead = line.find_first_not_of(" \t\r\n");
    const std::size_t used = lead + parsed->raw().size();
    if (used < line.size() &&
        line.find_first_not_of(" \t\r\n", used) != dstd::StringView::npos)
        return false;
    write_value(out, *parsed, 0);
    if (parsed->is_malformed()) {
        out.clear();
        return false;
    }
    return true;
}

simdjson::simdjson_result<simdjson::dom::element> parse_refused(
    simdjson::dom::parser& parser, dstd::StringView line) {
    thread_local dstd::String form;
    if (!dom_form(line, form))
        return simdjson::simdjson_result<simdjson::dom::element>(
            simdjson::TAPE_ERROR);
    return parser.parse(form.data(), form.size());
}

dstd::Result<simdjson::simdjson_result<simdjson::dom::element>> try_parse(
    simdjson::dom::parser& parser, dstd::StringView line,
    dstd::StringView step) {
    const std::size_t bytes =
        dom_parser_bytes(line.size()) + padded_copy_bytes(line.size());
    memory::Reservation room;
    if (parser.capacity() < line.size()) {
        if (auto admitted = dstd::admit(room, bytes, step); !admitted)
            return admitted.error();
    }
    auto parsed = parser.parse(line.data(), line.size());
    if (parsed.error() == simdjson::MEMALLOC)
        return dstd::no_memory(step, bytes);
    return parsed;
}

dstd::Result<simdjson::simdjson_result<simdjson::dom::element>>
try_parse_refused(simdjson::dom::parser& parser, dstd::StringView line,
                  dstd::StringView step) {
    if (!dstd::has_hard_limit()) return parse_refused(parser, line);
    // "1e309," becomes the 22 digits of the largest double and a comma. No
    // other piece grows more.
    constexpr std::size_t LONGEST_FORM = 4;
    dstd::String form;
    if (auto grown = dstd::grow(form, line.size() * LONGEST_FORM, step); !grown)
        return grown.error();
    {
        memory::Reservation room;
        const std::size_t bytes = on_demand_parser_bytes(line.size()) +
                                  padded_copy_bytes(line.size()) +
                                  decoded_text_bytes(line.size());
        if (auto admitted = dstd::admit(room, bytes, step); !admitted)
            return admitted.error();
        if (!dom_form(line, form))
            return simdjson::simdjson_result<simdjson::dom::element>(
                simdjson::TAPE_ERROR);
    }
    return try_parse(parser, form, step);
}

namespace {

// Writes `text` to `out` without what the DOM parser refuses for its value: a
// long run of digits is cut, an exponent is 0 and an escape by number is a
// letter. The result is a JSON value when `text` is one.
void write_plain_form(dstd::StringView text, dstd::String& out) {
    constexpr std::size_t MOST_DIGITS = 18;
    constexpr std::size_t HEX_DIGITS = 4;
    std::size_t digits = 0;
    bool in_string = false;
    bool is_exponent = false;
    for (std::size_t i = 0; i < text.size(); ++i) {
        const char c = text[i];
        if (in_string) {
            out += c;
            if (c == '"') in_string = false;
            if (c != '\\' || i + 1 == text.size()) continue;
            out += text[++i];
            const dstd::StringView code = text.substr(i + 1, HEX_DIGITS);
            if (text[i] != 'u' || code.size() < HEX_DIGITS ||
                !std::ranges::all_of(code, dstd::is_ascii_xdigit))
                continue;
            out += "0041";
            i += HEX_DIGITS;
            continue;
        }
        if (dstd::is_ascii_digit(c)) {
            if (++digits <= MOST_DIGITS) out += is_exponent ? '0' : c;
            continue;
        }
        digits = 0;
        is_exponent =
            c == 'e' || c == 'E' || (is_exponent && (c == '+' || c == '-'));
        in_string = c == '"';
        out += c;
    }
}

}  // namespace

dstd::Result<bool> is_json_value(simdjson::dom::parser& parser,
                                 dstd::StringView text, dstd::StringView step) {
    const auto parsed = try_parse(parser, text, step);
    if (!parsed) return parsed.error();
    switch (parsed->error()) {
        case simdjson::SUCCESS:
            return true;
        case simdjson::NUMBER_ERROR:
        case simdjson::BIGINT_ERROR:
        case simdjson::STRING_ERROR:
        case simdjson::DEPTH_ERROR:
            break;
        default:
            return false;
    }
    dstd::String form;
    if (auto grown = dstd::grow(form, text.size(), step); !grown)
        return grown.error();
    write_plain_form(text, form);
    // Each level takes a byte of the text.
    constexpr std::size_t LEVEL_BYTES = 9;
    const std::size_t bytes = dom_parser_bytes(form.size()) +
                              form.size() * LEVEL_BYTES +
                              padded_copy_bytes(form.size());
    memory::Reservation room;
    if (auto admitted = dstd::admit(room, bytes, step); !admitted)
        return admitted.error();
    simdjson::dom::parser deep;
    if (deep.allocate(form.size(), form.size() + 1) != simdjson::SUCCESS)
        return dstd::no_memory(step, bytes);
    return deep.parse(form.data(), form.size()).error() == simdjson::SUCCESS;
}

}  // namespace dftracer::utils::json
