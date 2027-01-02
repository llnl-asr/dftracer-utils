// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_SOCKET_SYSTEM_H
#define DFTRACER_UTILS_RUNTIME_IO_SOCKET_SYSTEM_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/runtime/io/backend.h>

#include <cstddef>
#include <cstdint>

/// What socket.h needs from each system.
namespace dftracer::utils::runtime::io {

/// The most pieces that one @ref IoOpKind::Sendv takes.
std::size_t max_send_pieces() noexcept;

/// Lets a listener take its port again after a restart, and lets no other
/// program take it meanwhile.
void keep_port(dstd::NativeSocket listener) noexcept;

/// Keeps a send to a closed peer from raising a signal. Gives 0 or an errno.
int stop_send_signal(dstd::NativeSocket socket) noexcept;

/// Stores the address of @p port at the IPv4 address @p text. False when the
/// text is not one.
bool make_ipv4_address(dstd::StringView text, std::uint16_t port,
                       SocketAddress& out) noexcept;

/// The name that the resolver has for @p name, or an empty text.
dstd::String resolved_name(dstd::CStringView name);

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_SOCKET_SYSTEM_H
