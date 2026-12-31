// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_JSON_LINE_H
#define DFTRACER_UTILS_JSON_LINE_H

#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::json {
/// Sets @p trimmed to @p line without its surrounding whitespace and the comma
/// before or after a record of the JSON array format, a view into @p line.
/// False for a line that is empty or only a bracket or brace.
bool trim_and_validate_with_comma(dstd::StringView line,
                                  dstd::StringView& trimmed);

/// @p text without the JSON white space around it.
dstd::StringView trim_space(dstd::StringView text);

/// Whether the JSON value @p text has white space around it or a line break
/// between its parts, so a writer of lines cannot take it as it is.
bool needs_one_line(dstd::StringView text);

/// Writes the valid JSON value @p text to @p dst without the white space
/// between its parts. @p dst has room for @p text. Returns the bytes written.
std::size_t write_one_line(dstd::StringView text, char* dst);
}  // namespace dftracer::utils::json

#endif  // DFTRACER_UTILS_JSON_LINE_H
