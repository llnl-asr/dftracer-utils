// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_SOCKETS_H
#define DFTRACER_UTILS_TESTS_SOCKETS_H

// Blocking sockets of the tests, which speak to the engine from outside.

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#endif

#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>

#include <cstddef>
#include <cstdint>

namespace dftu_utils_test {

using dftracer::utils::dstd::NativeSocket;
using dftracer::utils::dstd::ScopedSocket;

#ifdef _WIN32
using ByteCount = int;
inline constexpr int NO_MORE_SENDS = SD_SEND;
inline constexpr int NO_MORE_BYTES = SD_BOTH;
#else
using ByteCount = std::size_t;
inline constexpr int NO_MORE_SENDS = SHUT_WR;
inline constexpr int NO_MORE_BYTES = SHUT_RDWR;
#endif

/// A send to a peer that left is then an error and no signal.
inline void ignore_broken_pipes() {
#ifndef _WIN32
    ::signal(SIGPIPE, SIG_IGN);
#endif
}

/// A new TCP socket, not valid when the system gives none.
inline ScopedSocket tcp_socket() {
#ifdef _WIN32
    static const int started = [] {
        WSADATA data;
        return ::WSAStartup(MAKEWORD(2, 2), &data);
    }();
    REQUIRE(started == 0);
#endif
    return ScopedSocket(::socket(AF_INET, SOCK_STREAM, 0));
}

/// The address of @p port on this machine, or of any free port for 0.
inline sockaddr_in local_address(int port) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(static_cast<std::uint16_t>(port));
    return address;
}

inline bool bind_to(NativeSocket socket, int port) {
    const sockaddr_in address = local_address(port);
    return ::bind(socket, reinterpret_cast<const sockaddr*>(&address),
                  sizeof(address)) == 0;
}

inline bool connect_to(NativeSocket socket, int port) {
    const sockaddr_in address = local_address(port);
    return ::connect(socket, reinterpret_cast<const sockaddr*>(&address),
                     sizeof(address)) == 0;
}

/// The local port of @p socket, 0 when it has none.
inline int port_of(NativeSocket socket) {
    sockaddr_in address{};
    socklen_t size = sizeof(address);
    if (::getsockname(socket, reinterpret_cast<sockaddr*>(&address), &size) !=
        0)
        return 0;
    return ntohs(address.sin_port);
}

template <class T>
bool set_option(NativeSocket socket, int option, const T& value) {
    return ::setsockopt(socket, SOL_SOCKET, option,
                        reinterpret_cast<const char*>(&value),
                        sizeof(value)) == 0;
}

/// Ends a wait of @p option, SO_RCVTIMEO or SO_SNDTIMEO, after @p limit_ms.
inline bool set_time_limit(NativeSocket socket, int option, int limit_ms) {
#ifdef _WIN32
    return set_option(socket, option, static_cast<DWORD>(limit_ms));
#else
    timeval limit{};
    limit.tv_sec = limit_ms / 1000;
    limit.tv_usec = (limit_ms % 1000) * 1000;
    return set_option(socket, option, limit);
#endif
}

inline bool stop_blocking(NativeSocket socket) {
#ifdef _WIN32
    u_long is_on = 1;
    return ::ioctlsocket(socket, FIONBIO, &is_on) == 0;
#else
    return ::fcntl(socket, F_SETFL, O_NONBLOCK) == 0;
#endif
}

inline bool send_text(NativeSocket socket,
                      dftracer::utils::dstd::StringView text) {
    return ::send(socket, text.data(), static_cast<ByteCount>(text.size()),
                  0) == static_cast<std::ptrdiff_t>(text.size());
}

/// Appends the next bytes to @p out. False at the end and on an error.
inline bool receive_some(NativeSocket socket,
                         dftracer::utils::dstd::String& out) {
    char chunk[4096];
    const auto got = ::recv(socket, chunk, sizeof(chunk), 0);
    if (got <= 0) return false;
    out.append(chunk, static_cast<std::size_t>(got));
    return true;
}

/// Two sockets that are connected to each other.
struct SocketPair {
    SocketPair() {
#ifdef _WIN32
        const ScopedSocket listener = tcp_socket();
        REQUIRE(bind_to(listener.get(), 0));
        REQUIRE(::listen(listener.get(), 1) == 0);
        client = tcp_socket();
        REQUIRE(connect_to(client.get(), port_of(listener.get())));
        server.reset(::accept(listener.get(), nullptr, nullptr));
        REQUIRE(server.valid());
#else
        int ends[2];
        REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, ends) == 0);
        server.reset(ends[0]);
        client.reset(ends[1]);
#endif
    }

    ScopedSocket server;
    ScopedSocket client;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_SOCKETS_H
