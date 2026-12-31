// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_SOCKET_TRANSFER_H
#define DFTRACER_UTILS_RUNTIME_IO_SOCKET_TRANSFER_H

#include <dftracer/utils/runtime/io/backend.h>
#include <dftracer/utils/runtime/io/io_thread_pool.h>

#include <cstdint>

namespace dftracer::utils::runtime::io {

/// How long a wait goes on before it looks for a cancel.
constexpr int CANCEL_CHECK_MS = 20;

/// Whether @p fd gets one of the poll @p events within @p timeout_ms. An error,
/// a hang-up or a bad descriptor counts as ready, so that the call reports it.
/// Set @p is_read when a read follows: on macOS only a read, not a poll, sees
/// that the last writer of a named pipe left.
bool is_ready(int fd, short events, int timeout_ms, bool is_read = false);

/// Waits until @p fd is ready as in @ref is_ready and a non-negative @p out_fd
/// has room. False when the pool was cancelled first.
bool wait_ready(int fd, short events, int out_fd, const IoThreadPool& pool,
                bool is_read = false);

/// Whether @ref transfer runs @p op: every send, and each receive that can go
/// on after it took a part.
bool is_transfer(const IoOp& op) noexcept;

/// Sends, receives or reads a socket on the calling thread and waits only where
/// a cancel of
/// @p pool ends the wait. Gives the value for @ref IoOp::result: the bytes
/// moved before the cancel, or -ECANCELED when there are none.
std::int64_t transfer(const IoOp& op, const IoThreadPool& pool) noexcept;

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_SOCKET_TRANSFER_H
