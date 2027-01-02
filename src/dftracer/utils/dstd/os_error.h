// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_OS_ERROR_H
#define DFTRACER_UTILS_DSTD_OS_ERROR_H

#include <dftracer/utils/dstd/error.h>

#include <cstdint>

namespace dftracer::utils::dstd {

/// Codes for OS failures that a @ref Condition alone does not tell apart. The
/// condition stays the one of the closest category, so callers that switch on
/// it see no new value.
enum class OsError : std::int32_t {
    TooManyOpenFiles,
    OutOfMemory,
    /// The quota of the user, group or project, not the disk.
    QuotaReached,
};

inline constexpr ErrorDomain OS_ERROR_DOMAIN =
    make_error_domain("dftracer.utils.os");

inline constexpr auto OS_ERROR_INFOS = detail::make_error_table(
    OS_ERROR_DOMAIN, {
                         {Condition::Io, "TOO_MANY_OPEN_FILES"},
                         {Condition::OutOfMemory, "OUT_OF_MEMORY"},
                         {Condition::NoSpace, "QUOTA_REACHED"},
                     });

constexpr const ErrorCodeInfo& error_info(OsError code) noexcept {
    return OS_ERROR_INFOS[code];
}

/// True when the OS refused a call because the process or the machine had no
/// file descriptor or memory left. A memory budget of ours that is full is not
/// such an error.
inline bool is_os_exhausted(const Error& error) noexcept {
    return error.is_code(OsError::TooManyOpenFiles) ||
           error.is_code(OsError::OutOfMemory);
}

/// @ref is_os_exhausted, or a full memory budget. Such an error says nothing
/// about the file, so no caller may take the file for absent, empty or damaged.
inline bool is_out_of_resources(const Error& error) noexcept {
    return is_os_exhausted(error) || error.is(Condition::OutOfMemory);
}

/// An error with the text `S` filled with `a...`. It keeps the condition, and
/// the @ref OsError if any, of a @p cause for which @ref is_out_of_resources
/// holds or that is a full disk or quota. Else its code is @p otherwise.
template <FixedString S, ErrorEnum E, class... A>
Error reword_error(const Error& cause, E otherwise, const A&... a) noexcept {
    if (is_os_exhausted(cause) || cause.is_code(OsError::QuotaReached))
        return Error::from_format<S>(static_cast<OsError>(cause.code()), a...);
    if (cause.is(Condition::OutOfMemory) || cause.is(Condition::NoSpace))
        return Error::from_format<S>(cause.condition(), a...);
    return Error::from_format<S>(otherwise, a...);
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_OS_ERROR_H
