// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_HTTP_CONNECTION_H
#define DFTRACER_UTILS_DOMAINS_SERVER_HTTP_CONNECTION_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/native_handle.h>

namespace dftracer::utils::domains::server {

class Router;

/// Handle a single HTTP/1.1 connection: read requests, route them,
/// send responses. Supports keep-alive (HTTP/1.1 default).
coro::CoroTask<void> handle_connection(dstd::NativeSocket client_fd,
                                       Router& router);

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_HTTP_CONNECTION_H
