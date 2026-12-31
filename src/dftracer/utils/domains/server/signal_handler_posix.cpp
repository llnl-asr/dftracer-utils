// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/signal_handler.h>
#include <dftracer/utils/runtime/io/socket.h>

#include <cerrno>
#include <csignal>

namespace dftracer::utils::domains::server {

void request_shutdown() noexcept {
    g_shutdown_requested.store(true);
    const int interrupted_errno = errno;
    // Its close, which macOS needs to end the accept, is async-signal-safe.
    dstd::ScopedSocket listener(
        g_listen_fd.exchange(dstd::INVALID_SOCKET_HANDLE));
    if (listener.valid()) runtime::io::interrupt(listener.get());
    listener.reset();
    errno = interrupted_errno;
}

void take_listener_back(dstd::ScopedSocket& listener) noexcept {
    if (g_listen_fd.exchange(dstd::INVALID_SOCKET_HANDLE,
                             std::memory_order_acq_rel) ==
            dstd::INVALID_SOCKET_HANDLE &&
        g_shutdown_requested.load(std::memory_order_acquire))
        listener.release();
}

static void signal_handler(int /*sig*/) { request_shutdown(); }

void install_signal_handlers() {
    // Use sigaction instead of std::signal so the handler is NOT
    // reset to SIG_DFL after the first invocation (SA_RESETHAND is
    // not set) and SA_RESTART is not set so that blocked syscalls
    // like accept() return EINTR.
    struct sigaction sa{};
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;  // no SA_RESTART — accept() must return EINTR
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);

    // Ignore SIGPIPE so broken client connections don't kill the server.
    // The send() call will return EPIPE instead.
    std::signal(SIGPIPE, SIG_IGN);
}

}  // namespace dftracer::utils::domains::server
