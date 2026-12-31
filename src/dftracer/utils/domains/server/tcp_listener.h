// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_TCP_LISTENER_H
#define DFTRACER_UTILS_DOMAINS_SERVER_TCP_LISTENER_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/dstd/string.h>

#include <cstdint>
#include <mutex>

namespace dftracer::utils::coro {
class Scope;
}  // namespace dftracer::utils::coro

namespace dftracer::utils::domains::server {

/// TCP listener that accepts connections and spawns per-connection
/// coroutine handlers using structured concurrency.
class TcpListener {
   public:
    TcpListener(dstd::String addr, std::uint16_t port);

    TcpListener(const TcpListener&) = delete;
    TcpListener& operator=(const TcpListener&) = delete;

    /// Bind and listen.
    dstd::Result<void> start();

    /// Accept loop: yields new client fds via coroutine.
    /// Runs until a signal asks for a shutdown or the listen socket fails, then
    /// ends the connections that still wait for their client.
    /// Spawns handler(client_fd) for each accepted connection and closes the
    /// connection after it. This listener must outlive the join of `scope`.
    using ConnectionHandler =
        dstd::Function<coro::CoroTask<void>(dstd::NativeSocket client_fd)>;
    coro::CoroTask<void> accept_loop(coro::Scope& scope,
                                     ConnectionHandler handler);

    dstd::NativeSocket fd() const { return listener_.get(); }
    std::uint16_t port() const { return port_; }

   private:
    /// An accepted connection that shutdown can interrupt while its handler
    /// waits for a client that keeps it open. It ends with the handler, or
    /// with a spawn that the scope refuses.
    class Connection;

    void shutdown_active();

    dstd::String bind_addr_;
    std::uint16_t port_;
    dstd::ScopedSocket listener_;
    std::mutex active_mu_;
    dstd::HashSet<dstd::NativeSocket> active_fds_;
};

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_TCP_LISTENER_H
