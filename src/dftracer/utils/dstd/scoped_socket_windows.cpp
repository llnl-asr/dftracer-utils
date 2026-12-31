// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/scoped_socket.h>
#include <winsock2.h>

namespace dftracer::utils::dstd {

void ScopedSocket::reset(NativeSocket socket) noexcept {
    if (valid()) (void)::closesocket(socket_);
    socket_ = socket;
}

}  // namespace dftracer::utils::dstd
