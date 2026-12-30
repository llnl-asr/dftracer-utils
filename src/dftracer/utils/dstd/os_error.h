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

constexpr ErrorCodeInfo os_error_info(OsError code, Condition condition,
                                      StringView name) noexcept {
    return {&OS_ERROR_DOMAIN, static_cast<std::int32_t>(code), condition, name};
}

inline constexpr ErrorCodeInfo OS_ERROR_INFOS[] = {
    os_error_info(OsError::TooManyOpenFiles, Condition::Io,
                  "TOO_MANY_OPEN_FILES"),
    os_error_info(OsError::OutOfMemory, Condition::OutOfMemory,
                  "OUT_OF_MEMORY"),
    os_error_info(OsError::QuotaReached, Condition::NoSpace, "QUOTA_REACHED"),
};

constexpr const ErrorCodeInfo& error_info(OsError code) noexcept {
    return OS_ERROR_INFOS[static_cast<std::size_t>(code)];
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

/// An error with the text `S` filled with `a...`. It has the code of @p cause
/// when @ref is_out_of_resources holds for it, and @p otherwise when not.
template <FixedString S, ErrorEnum E, class... A>
Error reword_error(const Error& cause, E otherwise, const A&... a) noexcept {
    if (is_os_exhausted(cause))
        return Error::from_format<S>(static_cast<OsError>(cause.code()), a...);
    if (cause.is(Condition::OutOfMemory))
        return Error::from_format<S>(Condition::OutOfMemory, a...);
    return Error::from_format<S>(otherwise, a...);
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_OS_ERROR_H
