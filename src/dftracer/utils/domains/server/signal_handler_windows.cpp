// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/signal_handler.h>
#include <dftracer/utils/runtime/io/socket.h>
#include <windows.h>

#include <csignal>
#include <thread>

namespace dftracer::utils::domains::server {

static std::atomic<int> g_handlers{0};

void request_shutdown() noexcept {
    ++g_handlers;
    g_shutdown_requested.store(true);
    // Not closed here: a call of another thread that still holds the socket
    // could then reach a new one.
    const dstd::NativeSocket listener = g_listen_fd.load();
    if (listener != dstd::INVALID_SOCKET_HANDLE)
        runtime::io::interrupt(listener);
    --g_handlers;
}

void take_listener_back(dstd::ScopedSocket&) noexcept {
    g_listen_fd.store(dstd::INVALID_SOCKET_HANDLE);
    while (g_handlers.load() != 0) std::this_thread::yield();
}

// The system runs this on a thread of its own.
static BOOL WINAPI key_handler(DWORD event) {
    if (event != CTRL_C_EVENT && event != CTRL_BREAK_EVENT) return FALSE;
    request_shutdown();
    return TRUE;
}

static void signal_handler(int sig) {
    // The runtime takes the handler away before each call.
    std::signal(sig, signal_handler);
    request_shutdown();
}

void install_signal_handlers() {
    // Not std::signal for the keys: a second press before the handler is set
    // again would end the process.
    (void)::SetConsoleCtrlHandler(key_handler, TRUE);
    std::signal(SIGTERM, signal_handler);
}

}  // namespace dftracer::utils::domains::server
