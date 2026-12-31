// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_SCOPED_SOCKET_H
#define DFTRACER_UTILS_DSTD_SCOPED_SOCKET_H

#include <dftracer/utils/dstd/native_handle.h>

namespace dftracer::utils::dstd {

/// Move-only owner of a socket that closes it on destruction. reset() closes
/// any current socket before taking the new one, so a socket is closed exactly
/// once across move, reset and destroy.
class ScopedSocket {
   public:
    ScopedSocket() = default;
    explicit ScopedSocket(NativeSocket socket) noexcept : socket_(socket) {}

    ScopedSocket(const ScopedSocket&) = delete;
    ScopedSocket& operator=(const ScopedSocket&) = delete;

    ScopedSocket(ScopedSocket&& other) noexcept : socket_(other.release()) {}

    ScopedSocket& operator=(ScopedSocket&& other) noexcept {
        if (this != &other) reset(other.release());
        return *this;
    }

    ~ScopedSocket() { reset(); }

    /// Closes the current socket, if any, and adopts @p socket.
    void reset(NativeSocket socket = INVALID_SOCKET_HANDLE) noexcept;

    /// Gives up the socket without closing it. The caller closes it.
    NativeSocket release() noexcept {
        const NativeSocket socket = socket_;
        socket_ = INVALID_SOCKET_HANDLE;
        return socket;
    }

    NativeSocket get() const noexcept { return socket_; }
    bool valid() const noexcept { return socket_ != INVALID_SOCKET_HANDLE; }

   private:
    NativeSocket socket_ = INVALID_SOCKET_HANDLE;
};

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_SCOPED_SOCKET_H
