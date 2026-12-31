// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/signal_handler.h>

namespace dftracer::utils::domains::server {

std::atomic<bool> g_shutdown_requested{false};
std::atomic<dstd::NativeSocket> g_listen_fd{dstd::INVALID_SOCKET_HANDLE};

bool is_shutdown_requested() noexcept {
    return g_shutdown_requested.load(std::memory_order_acquire);
}

}  // namespace dftracer::utils::domains::server
