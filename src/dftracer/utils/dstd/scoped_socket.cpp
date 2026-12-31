// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/scoped_socket.h>
#include <unistd.h>

namespace dftracer::utils::dstd {

void ScopedSocket::reset(NativeSocket socket) noexcept {
    if (valid()) ::close(socket_);
    socket_ = socket;
}

}  // namespace dftracer::utils::dstd
