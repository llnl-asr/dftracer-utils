// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_KERNELS_STRING_OPS_H
#define DFTRACER_UTILS_DATAFRAME_KERNELS_STRING_OPS_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::duql {
struct CompiledPattern;
struct Substitution;
}  // namespace dftracer::utils::duql

namespace dftracer::utils::dataframe {

/// String predicates over a String/Binary column, each returning a Bool column.
/// A DICTIONARY input evaluates the predicate once per dictionary entry then
/// maps codes (O(dict + n)). Invalid (empty) for non-string inputs.
Series str_eq(const Series& v, dstd::StringView rhs);
Series str_contains(const Series& v, dstd::StringView needle);
Series str_starts_with(const Series& v, dstd::StringView prefix);

/// Bool mask of the duql pattern `p` over a String/Binary column; a row whose
/// match reaches the pattern's work limit is null.
Series str_pattern(const Series& v, const duql::CompiledPattern& p);

/// String column of `s` with every match of `p` replaced per `sub`; null rows
/// and rows whose match reaches the work limit are null.
dstd::Result<Series> str_regex_replace(const Series& v,
                                       const duql::CompiledPattern& p,
                                       const duql::Substitution& sub);

/// Whether `pattern` is a regex for a column of type @p type with at least
/// `group` capture groups, as dftu_series_str_extract needs; the op returns no
/// column for any other.
bool str_extract_accepts(TypeId type, dstd::StringView pattern,
                         std::int64_t group);

/// Whether `fill` is one character of a column of type @p type, as
/// dftu_series_str_pad needs: one byte for a Binary column.
bool str_pad_accepts(TypeId type, dstd::StringView fill);

/// The ASCII maps of duql's lower(), upper() and trim(): `op` is AsciiLower,
/// AsciiUpper or AsciiStrip. NULL for a column that is not a string.
dftu_series* str_ascii_map(const dftu_series* v, StrMapOp op);

/// Each row of a String column with @p piece before it (@p before) or after
/// it; a null row stays null, and a Binary column stays Binary. Invalid for a
/// column that is not a string.
dstd::Result<Series> str_affix(const Series& v, dstd::StringView piece,
                               bool before);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_KERNELS_STRING_OPS_H
