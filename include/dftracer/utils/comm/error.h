// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMM_ERROR_H
#define DFTRACER_UTILS_COMM_ERROR_H

#include <dftracer/utils/dstd/error.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::comm {

/// What a channel call fails with, which the conditions of @ref dstd::Condition
/// do not name.
enum class ChannelError : std::int32_t {
    /// A send found the stream of its channel full.
    Full,
    /// A receive was given a buffer shorter than the message it found.
    TooBig,
    /// The sender of the channel closed it.
    Closed,
    /// The two ends opened another channel, or another value size.
    WrongChannel,
    /// A receiver ended a send because its sender asked to cancel it.
    Cancelled,
};

inline constexpr dstd::ErrorDomain COMM_ERROR_DOMAIN =
    dstd::make_error_domain("dftracer.utils.comm");

inline constexpr auto COMM_ERROR_INFOS = dstd::detail::make_error_table(
    COMM_ERROR_DOMAIN,
    {
        {dstd::Condition::Unknown, "CHANNEL_FULL"},
        {dstd::Condition::InvalidArgument, "CHANNEL_TOO_BIG"},
        {dstd::Condition::Unknown, "CHANNEL_CLOSED"},
        {dstd::Condition::InvalidArgument, "CHANNEL_WRONG_CHANNEL"},
        {dstd::Condition::Cancelled, "CHANNEL_CANCELLED"},
    });

constexpr const dstd::ErrorCodeInfo& error_info(ChannelError code) noexcept {
    return COMM_ERROR_INFOS[code];
}

/// What a channel does with a send that its stream cannot hold. A depth of 0
/// holds every message, which only the plain sends of a collective do.
enum class Overflow : std::uint8_t {
    /// The send waits for a receive to free the stream.
    Block,
    /// The send fails at once with @ref ChannelError::Full.
    Fail,
    /// The oldest message of the stream is dropped and its send completes as
    /// sent, so the new message takes its place.
    DropOldest,
};

}  // namespace dftracer::utils::comm

#endif  // DFTRACER_UTILS_COMM_ERROR_H
