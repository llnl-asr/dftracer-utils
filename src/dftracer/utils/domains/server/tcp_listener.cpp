// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/domains/server/signal_handler.h>
#include <dftracer/utils/domains/server/tcp_listener.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/runtime/io/socket.h>

#include <utility>

namespace dftracer::utils::domains::server {

TcpListener::TcpListener(dstd::String addr, std::uint16_t port)
    : bind_addr_(std::move(addr)), port_(port) {}

dstd::Result<void> TcpListener::start() {
    auto listener = runtime::io::listen_tcp(bind_addr_, port_);
    if (!listener) return dstd::Unexpected(std::move(listener).error());
    listener_ = std::move(*listener);
    return {};
}

class TcpListener::Connection {
   public:
    Connection(TcpListener& listener, dstd::ScopedSocket fd)
        : listener_(listener), fd_(std::move(fd)) {
        std::lock_guard<std::mutex> lock(listener_.active_mu_);
        listener_.active_fds_.insert(fd_.get());
    }
    Connection(Connection&&) = default;
    Connection& operator=(Connection&&) = delete;
    ~Connection() {
        if (!fd_.valid()) return;
        // Before the close, or the number can name a newer client.
        std::lock_guard<std::mutex> lock(listener_.active_mu_);
        listener_.active_fds_.erase(fd_.get());
    }

    dstd::NativeSocket fd() const { return fd_.get(); }

   private:
    TcpListener& listener_;
    dstd::ScopedSocket fd_;
};

coro::CoroTask<void> TcpListener::accept_loop(coro::Scope& scope,
                                              ConnectionHandler handler) {
    // Connections run in the caller's scope and can outlive this frame, so
    // each one shares ownership of the handler.
    const auto shared_handler =
        dstd::make_shared<const ConnectionHandler>(std::move(handler));
    while (!g_shutdown_requested.load(std::memory_order_acquire)) {
        auto accepted =
            co_await runtime::io::accept_connection(listener_.get());
        if (!accepted) {
            if (!g_shutdown_requested.load(std::memory_order_acquire))
                DFTRACER_UTILS_LOG_ERROR("The server takes no more clients: {}",
                                         accepted.error().message());
            break;
        }

        Connection connection(*this, std::move(*accepted));
        scope.spawn(
            [connection = std::move(connection),
             handler = shared_handler]() mutable -> coro::CoroTask<void> {
                // The captures can outlive the join, and this listener with it.
                const Connection active = std::move(connection);
                const auto serve = std::move(handler);
                co_await (*serve)(active.fd());
            });
    }

    // Shutdown requested: unblock any handler parked in recv on a keep-alive
    // connection so the spawned coroutines return and the scope can join.
    shutdown_active();

    // Take the listener back from the signal handler. One that a signal came
    // for before is closed already.
    if (g_listen_fd.exchange(dstd::INVALID_SOCKET_HANDLE,
                             std::memory_order_acq_rel) ==
            dstd::INVALID_SOCKET_HANDLE &&
        g_shutdown_requested.load(std::memory_order_acquire))
        listener_.release();
}

void TcpListener::shutdown_active() {
    std::lock_guard<std::mutex> lock(active_mu_);
    for (const dstd::NativeSocket fd : active_fds_) runtime::io::interrupt(fd);
}

}  // namespace dftracer::utils::domains::server
