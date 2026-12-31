// SPDX-License-Identifier: MIT
#include <arpa/inet.h>
#include <dftracer/utils/runtime/io/socket.h>
#include <dftracer/utils/runtime/io/socket_system.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <climits>
#include <cstring>

namespace dftracer::utils::runtime::io {

// Max pieces sendmsg(2) accepts. glibc only exposes IOV_MAX under XOPEN
// feature macros and spells it UIO_MAXIOV; sysconf is the portable query.
std::size_t max_send_pieces() noexcept {
    static const std::size_t value = [] {
        long n = ::sysconf(_SC_IOV_MAX);
        if (n > 0) return static_cast<std::size_t>(n);
#if defined(IOV_MAX)
        return static_cast<std::size_t>(IOV_MAX);
#elif defined(UIO_MAXIOV)
        return static_cast<std::size_t>(UIO_MAXIOV);
#else
        return static_cast<std::size_t>(1024);
#endif
    }();
    return value;
}

void keep_port(dstd::NativeSocket listener) noexcept {
    // A restart takes the port again while old connections still wait.
    const int on = 1;
    ::setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
}

int stop_send_signal([[maybe_unused]] dstd::NativeSocket socket) noexcept {
#ifdef SO_NOSIGPIPE
    const int on = 1;
    if (::setsockopt(socket, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on)) != 0)
        return errno;
#endif
    return 0;
}

bool make_ipv4_address(dstd::StringView text, std::uint16_t port,
                       SocketAddress& out) noexcept {
    char digits[INET_ADDRSTRLEN] = {};
    if (text.size() >= sizeof(digits) ||
        text.find('\0') != dstd::StringView::npos)
        return false;
    text.copy(digits, text.size());
    struct sockaddr_in name{};
    name.sin_family = AF_INET;
    name.sin_port = htons(port);
    if (::inet_pton(AF_INET, digits, &name.sin_addr) != 1) return false;
    std::memcpy(out.bytes, &name, sizeof(name));
    out.size = sizeof(name);
    return true;
}

dstd::String resolved_name(dstd::CStringView name) {
    struct addrinfo hints{};
    hints.ai_flags = AI_CANONNAME;
    struct addrinfo* found = nullptr;
    if (::getaddrinfo(name.c_str(), nullptr, &hints, &found) != 0) return {};
    dstd::String known;
    if (found->ai_canonname != nullptr) known = found->ai_canonname;
    ::freeaddrinfo(found);
    return known;
}

void interrupt(dstd::NativeSocket socket) noexcept {
    ::shutdown(socket, SHUT_RDWR);
}

bool peer_has_closed(dstd::NativeSocket socket) noexcept {
    char byte;
    const ssize_t got = ::recv(socket, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
    return got == 0 || (got < 0 && errno != EAGAIN && errno != EWOULDBLOCK);
}

}  // namespace dftracer::utils::runtime::io
