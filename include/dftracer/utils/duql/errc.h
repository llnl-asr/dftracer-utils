// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DUQL_ERRC_H
#define DFTRACER_UTILS_DUQL_ERRC_H

#include <dftracer/utils/dstd/error.h>

#include <cstddef>
#include <cstdint>
#include <iterator>

namespace dftracer::utils::duql {

inline constexpr dstd::ErrorDomain ERROR_DOMAIN =
    dstd::make_error_domain("dftracer.utils.duql");

/// duql error codes. Portable conditions come from error_info.
enum class DuqlErrc : std::int32_t {
    Parse,        ///< syntax / tokenize failure
    Pattern,      ///< invalid match pattern (like / regex)
    Unsupported,  ///< predicate has no columnar (vec-mask) lowering
};

inline constexpr auto DUQL_ERROR_INFOS = dstd::detail::make_error_table(
    ERROR_DOMAIN, {
                      {dstd::Condition::Parse, "PARSE"},
                      {dstd::Condition::InvalidArgument, "PATTERN"},
                      {dstd::Condition::Unsupported, "UNSUPPORTED"},
                  });

constexpr const dstd::ErrorCodeInfo& error_info(DuqlErrc code) noexcept {
    return DUQL_ERROR_INFOS[code];
}

}  // namespace dftracer::utils::duql

#endif  // DFTRACER_UTILS_DUQL_ERRC_H
