// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/signal_handler.h>

namespace dftracer::utils::domains::server {

std::atomic<bool> g_shutdown_requested{false};
std::atomic<dstd::NativeSocket> g_listen_fd{dstd::INVALID_SOCKET_HANDLE};

}  // namespace dftracer::utils::domains::server
