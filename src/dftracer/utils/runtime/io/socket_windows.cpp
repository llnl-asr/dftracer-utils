// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/socket.h>
#include <dftracer/utils/runtime/io/socket_calls_windows.h>
#include <dftracer/utils/runtime/io/socket_system.h>
#include <winsock2.h>
#include <ws2tcpip.h>

#include <cstring>
#include <cwchar>

namespace dftracer::utils::runtime::io {

std::size_t max_send_pieces() noexcept { return MAX_SEND_PIECES; }

void keep_port(dstd::NativeSocket listener) noexcept {
    // Windows gives the port again without an option. SO_REUSEADDR lets another
    // program take it from a listener that runs.
    const BOOL on = TRUE;
    (void)::setsockopt(listener, SOL_SOCKET, SO_EXCLUSIVEADDRUSE,
                       reinterpret_cast<const char*>(&on), sizeof(on));
}

int stop_send_signal(dstd::NativeSocket) noexcept { return 0; }

bool make_ipv4_address(dstd::StringView text, std::uint16_t port,
                       SocketAddress& out) noexcept {
    char digits[INET_ADDRSTRLEN] = {};
    if (text.size() >= sizeof(digits) ||
        text.find('\0') != dstd::StringView::npos)
        return false;
    text.copy(digits, text.size());
    sockaddr_in name{};
    name.sin_family = AF_INET;
    name.sin_port = htons(port);
    if (::inet_pton(AF_INET, digits, &name.sin_addr) != 1) return false;
    std::memcpy(out.bytes, &name, sizeof(name));
    out.size = sizeof(name);
    return true;
}

dstd::String resolved_name(dstd::CStringView name) {
    dstd::Vector<wchar_t> wide;
    if (start_winsock() != 0 || dstd::internal::widen(name, wide) != 0)
        return {};
    ADDRINFOW hints{};
    hints.ai_flags = AI_CANONNAME;
    ADDRINFOW* found = nullptr;
    if (::GetAddrInfoW(wide.data(), nullptr, &hints, &found) != 0) return {};
    dstd::String known;
    if (found->ai_canonname != nullptr)
        known = dstd::internal::narrow(found->ai_canonname,
                                       std::wcslen(found->ai_canonname));
    ::FreeAddrInfoW(found);
    return known;
}

void interrupt(dstd::NativeSocket socket) noexcept { interrupt_socket(socket); }

bool peer_has_closed(dstd::NativeSocket socket) noexcept {
    WSAPOLLFD state{socket, POLLRDNORM, 0};
    if (::WSAPoll(&state, 1, 0) == SOCKET_ERROR) return true;
    if ((state.revents & (POLLERR | POLLNVAL)) != 0) return true;
    if ((state.revents & POLLHUP) == 0) return false;
    // No byte comes after the end, so none can be missed here.
    u_long unread = 0;
    return ::ioctlsocket(socket, FIONREAD, &unread) != 0 || unread == 0;
}

}  // namespace dftracer::utils::runtime::io
