// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_SIGNAL_HANDLER_H
#define DFTRACER_UTILS_DOMAINS_SERVER_SIGNAL_HANDLER_H

#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/scoped_socket.h>

#include <atomic>

namespace dftracer::utils::domains::server {

/// Global shutdown flag, set by the signal handler.
extern std::atomic<bool> g_shutdown_requested;

/// Check this in long-running operations. A tool calls it too, because it
/// cannot read a variable of the DLL.
bool is_shutdown_requested() noexcept;

/// The listener whose accept ends on shutdown. The accept loop sets this at its
/// start and calls @ref take_listener_back at its end.
extern std::atomic<dstd::NativeSocket> g_listen_fd;

/// Sets g_shutdown_requested and ends the accept of the socket in g_listen_fd.
/// Safe in a signal handler.
void request_shutdown() noexcept;

/// Clears g_listen_fd. After it no handler uses @p listener, which lets go of
/// its socket when a handler had to close it.
void take_listener_back(dstd::ScopedSocket& listener) noexcept;

/// Has Ctrl-C, SIGTERM and on Windows Ctrl-Break call @ref request_shutdown.
void install_signal_handlers();

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_SIGNAL_HANDLER_H
