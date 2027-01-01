// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_KERNELS_UNICODE_TEXT_H
#define DFTRACER_UTILS_DATAFRAME_KERNELS_UNICODE_TEXT_H

#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstdint>

// The case maps and character classes of Python's str over UTF-8 text, for the
// rows that the ASCII kernels of strsimd cannot decide. A byte that is not part
// of valid UTF-8 has no case, stays as it is and is in no class.
namespace dftracer::utils::dataframe::text {

enum class CaseMap : std::uint8_t {
    Lower,
    Upper,
    Title,
    Capitalize,
    Swapcase,
    Casefold
};

/// The bytes that @ref write_case writes for `s`, at most three times its size.
std::size_t case_size(CaseMap map, dstd::StringView s);
/// Writes the mapped text of `s` to `dst`, which holds @ref case_size bytes.
void write_case(CaseMap map, dstd::StringView s, std::uint8_t* dst);

/// Whether `s` is in the class `cls` (a dftu_str_class). An empty string is in
/// none.
bool in_class(std::int32_t cls, dstd::StringView s);

/// `s` without the white space of str.isspace at its start or its end.
dstd::StringView strip_start(dstd::StringView s);
dstd::StringView strip_end(dstd::StringView s);

/// str.isspace, str.isalnum and str.isdecimal of one code point.
bool is_space(std::uint32_t c);
bool is_alnum(std::uint32_t c);
bool is_decimal(std::uint32_t c);

}  // namespace dftracer::utils::dataframe::text

#endif  // DFTRACER_UTILS_DATAFRAME_KERNELS_UNICODE_TEXT_H
