// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_MAKE_OP_H
#define DFTRACER_UTILS_RUNTIME_IO_MAKE_OP_H

#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/runtime/io/awaitable.h>

#include <cstddef>
#include <cstdint>

/// What the wrappers in ops.h and ops_posix.h fill their operations with.
namespace dftracer::utils::runtime::io {

/// Ties @p op to the backend of the calling thread, if it has one.
void use_current_backend(IoAwaitable& op) noexcept;
IoAwaitable dispatch(IoAwaitable op) noexcept;

IoAwaitable make_op(IoOpKind kind, dstd::NativeHandle fd) noexcept;

IoAwaitable make_buffer_op(IoOpKind kind, dstd::NativeHandle fd, void* buf,
                           std::size_t len, std::uint64_t offset = 0) noexcept;

IoAwaitable make_vector_op(IoOpKind kind, dstd::NativeHandle fd,
                           dstd::Span<const Buffer> buffers,
                           std::uint64_t offset = 0) noexcept;

IoAwaitable make_socket_op(IoOpKind kind, dstd::NativeSocket socket) noexcept;

IoAwaitable make_message_op(IoOpKind kind, dstd::NativeSocket socket, void* buf,
                            std::size_t len, MessageFlags flags) noexcept;

IoAwaitable make_address_op(IoOpKind kind, dstd::NativeSocket socket,
                            const SocketAddress& address) noexcept;

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_MAKE_OP_H
