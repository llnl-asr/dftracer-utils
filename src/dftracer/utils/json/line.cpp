// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/json/line.h>

namespace dftracer::utils::json {
namespace {
inline bool is_json_ws(char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}
}  // namespace

bool trim_and_validate_with_comma(dstd::StringView line,
                                  dstd::StringView& trimmed) {
    const char* start = line.data();
    const char* end = start + line.size() - 1;

    while (start <= end && is_json_ws(*start)) {
        start++;
    }
    while (end >= start && is_json_ws(*end)) {
        end--;
    }

    // The JSON array format puts a comma after a record or before it.
    if (end >= start && *end == ',') {
        end--;
    }
    if (start <= end && *start == ',') {
        start++;
        while (start <= end && is_json_ws(*start)) start++;
    }

    const std::size_t trimmed_size =
        (end >= start) ? static_cast<std::size_t>(end - start + 1) : 0;
    trimmed = dstd::StringView(start, trimmed_size);

    if (trimmed_size == 0 ||
        (trimmed_size == 1 &&
         (*start == '[' || *start == '{' || *start == ']' || *start == '}')) ||
        (trimmed_size == 2 && start[0] == ']' && start[1] == '[')) {
        // Invalid/incomplete JSON or file boundary artifact
        return false;
    }

    return true;
}

dstd::StringView trim_space(dstd::StringView text) {
    while (!text.empty() && is_json_ws(text.front())) text.remove_prefix(1);
    while (!text.empty() && is_json_ws(text.back())) text.remove_suffix(1);
    return text;
}

bool needs_one_line(dstd::StringView text) {
    return trim_space(text).size() != text.size() ||
           text.find_first_of("\n\r") != dstd::StringView::npos;
}

std::size_t write_one_line(dstd::StringView text, char* dst) {
    char* out = dst;
    bool in_string = false;
    for (std::size_t i = 0; i < text.size(); ++i) {
        const char c = text[i];
        if (!in_string && is_json_ws(c)) continue;
        *out++ = c;
        if (in_string && c == '\\' && i + 1 < text.size())
            *out++ = text[++i];
        else if (c == '"')
            in_string = !in_string;
    }
    return static_cast<std::size_t>(out - dst);
}
}  // namespace dftracer::utils::json
