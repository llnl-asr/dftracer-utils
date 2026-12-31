// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/runtime/io/socket_calls_windows.h>
#include <dftracer/utils/runtime/io/socket_transfer.h>
#include <winsock2.h>
#include <winternl.h>
#include <ws2tcpip.h>

// After winsock2.h, whose types it uses.
#include <mswsock.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <new>
#include <type_traits>

namespace dftracer::utils::runtime::io {

namespace {

static_assert(std::is_standard_layout_v<IoOp> &&
                  sizeof(IoOp::request) == sizeof(OVERLAPPED) &&
                  offsetof(IoOp, request) % alignof(OVERLAPPED) == 0 &&
                  alignof(IoOp) >= alignof(OVERLAPPED),
              "the request block of an operation is an OVERLAPPED");
static_assert(sizeof(IoOp::flags) == sizeof(DWORD) &&
                  alignof(decltype(IoOp::flags)) == alignof(DWORD),
              "a receive keeps the flags of the system in the operation");
static_assert(sizeof(SendPieces) == MAX_SEND_PIECES * sizeof(WSABUF) &&
                  alignof(SendPieces) >= alignof(WSABUF),
              "SendPieces has room for the pieces of the system");
static_assert(sizeof(SocketAddress::bytes) == sizeof(sockaddr_storage) &&
                  alignof(SocketAddress) >= alignof(sockaddr_storage),
              "SocketAddress has room for every address of the system");
static_assert(std::is_same_v<dstd::NativeSocket, SOCKET>);

// Timeouts that no program sets by chance. They live in the socket, so they
// cannot outlast it, and overlapped calls do not look at them. A send timeout
// of this value means "interrupted", a receive timeout "receives are over". A
// caller that sets these timeouts afterwards clears the marks.
constexpr DWORD MARK_MS = 0x7ffff1d7;

bool has_mark(SOCKET socket, int option) noexcept {
    DWORD value = 0;
    int size = sizeof(value);
    return ::getsockopt(socket, SOL_SOCKET, option,
                        reinterpret_cast<char*>(&value), &size) == 0 &&
           value == MARK_MS;
}

int set_timeout(SOCKET socket, int option, DWORD value) noexcept {
    return ::setsockopt(socket, SOL_SOCKET, option,
                        reinterpret_cast<const char*>(&value), sizeof(value));
}

bool is_interrupted(SOCKET socket) noexcept {
    return has_mark(socket, SO_SNDTIMEO);
}

OVERLAPPED& request_of(IoOp& op) noexcept {
    return *std::launder(reinterpret_cast<OVERLAPPED*>(op.request));
}

// The low bit keeps the end of the request away from the port of the socket.
OVERLAPPED* new_request(IoOp& op, dstd::NativeHandle event) noexcept {
    auto* const request = ::new (static_cast<void*>(op.request)) OVERLAPPED{};
    if (event != 0) request->hEvent = dstd::internal::to_system(event | 1);
    return request;
}

sockaddr* address_of(const IoOp& op) noexcept {
    return reinterpret_cast<sockaddr*>(op.address->bytes);
}

std::int64_t negative_errno(DWORD error) noexcept {
    return -std::int64_t{dstd::internal::errno_from_windows(error)};
}

std::int64_t result_of(int returned) noexcept {
    return returned == 0
               ? 0
               : negative_errno(static_cast<DWORD>(::WSAGetLastError()));
}

// What a call gives that starts a request: 0 when it is over already, though
// its end still comes, and WSA_IO_PENDING when it waits.
DWORD start_error(bool is_done) noexcept {
    return is_done ? 0 : static_cast<DWORD>(::WSAGetLastError());
}

bool is_started(DWORD start_error) noexcept {
    return start_error == 0 || start_error == WSA_IO_PENDING;
}

// The system reads as many bytes as the size says.
bool fits(const SocketAddress& address) noexcept {
    return address.size >= sizeof(ADDRESS_FAMILY) &&
           address.size <= sizeof(address.bytes);
}

std::size_t wanted_bytes(const IoOp& op) noexcept {
    return std::min(op.length, dstd::File::MAX_IO_BYTES);
}

bool is_stream(SOCKET socket) noexcept {
    int kind = 0;
    int size = sizeof(kind);
    return ::getsockopt(socket, SOL_SOCKET, SO_TYPE,
                        reinterpret_cast<char*>(&kind), &size) == 0 &&
           kind == SOCK_STREAM;
}

bool is_unix(SOCKET socket) noexcept {
    WSAPROTOCOL_INFOW about;
    int size = sizeof(about);
    return ::getsockopt(socket, SOL_SOCKET, SO_PROTOCOL_INFOW,
                        reinterpret_cast<char*>(&about), &size) == 0 &&
           about.iAddressFamily == AF_UNIX;
}

bool is_hung_up(SOCKET socket) noexcept {
    WSAPOLLFD look{socket, POLLRDNORM, 0};
    return ::WSAPoll(&look, 1, 0) > 0 &&
           (look.revents & (POLLHUP | POLLERR)) != 0;
}

bool has_peer(SOCKET socket) noexcept {
    sockaddr_storage peer;
    int size = sizeof(peer);
    return ::getpeername(socket, reinterpret_cast<sockaddr*>(&peer), &size) ==
           0;
}

int system_family(SocketFamily family) noexcept {
    switch (family) {
        case SocketFamily::Ipv4:
            return AF_INET;
        case SocketFamily::Ipv6:
            return AF_INET6;
        case SocketFamily::Unix:
            return AF_UNIX;
    }
    return AF_UNSPEC;
}

SOCKET new_socket(int family, int kind) noexcept {
    return ::WSASocketW(family, kind, 0, nullptr, 0,
                        WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT);
}

// A call that Winsock has for each address family apart.
template <class Call>
class FamilyCall {
   public:
    explicit constexpr FamilyCall(GUID name) noexcept : name_(name) {}

    // The call for @p socket, which is of @p family, or null with the error of
    // Winsock set.
    Call find(int family, SOCKET socket) noexcept {
        std::atomic<Call>& known = known_[family == AF_INET    ? 0
                                          : family == AF_INET6 ? 1
                                                               : 2];
        Call call = known.load(std::memory_order_relaxed);
        if (call != nullptr) return call;
        DWORD size = 0;
        if (::WSAIoctl(socket, SIO_GET_EXTENSION_FUNCTION_POINTER, &name_,
                       sizeof(name_), &call, sizeof(call), &size, nullptr,
                       nullptr) != 0)
            return nullptr;
        known.store(call, std::memory_order_relaxed);
        return call;
    }

   private:
    GUID name_;
    std::atomic<Call> known_[3]{};
};

constinit FamilyCall<LPFN_ACCEPTEX> g_accept(WSAID_ACCEPTEX);
constinit FamilyCall<LPFN_GETACCEPTEXSOCKADDRS> g_accept_addresses(
    WSAID_GETACCEPTEXSOCKADDRS);
constinit FamilyCall<LPFN_CONNECTEX> g_connect(WSAID_CONNECTEX);

// AcceptEx wants 16 bytes more than the longest address.
constexpr DWORD ACCEPT_ADDRESS_BYTES = sizeof(sockaddr_storage) + 16;

// What an accept keeps until its end.
struct Accepting {
    dstd::ScopedSocket socket;
    std::byte addresses[2 * ACCEPT_ADDRESS_BYTES];
    int family = AF_UNSPEC;
};

// The result of a request that ended with an error, as Unix gives it.
std::int64_t failure_of(const IoOp& op, DWORD error) noexcept {
    const bool is_reset =
        error == WSAECONNRESET || error == ERROR_NETNAME_DELETED;
    const bool was_interrupted =
        error == ERROR_OPERATION_ABORTED && is_interrupted(op.socket);
    switch (op.kind) {
        case IoOpKind::Accept:
            // The connection broke before it was taken. The listener is fine.
            if (is_reset) return -ECONNABORTED;
            if (was_interrupted) return -EINVAL;
            break;
        case IoOpKind::Connect:
            if (was_interrupted) return -ECONNABORTED;
            break;
        case IoOpKind::Recv:
            if (was_interrupted || (error == ERROR_OPERATION_ABORTED &&
                                    is_receive_over(op.socket)))
                return 0;
            // For a datagram it means that nobody has the port of the peer.
            if (is_reset && !is_stream(op.socket)) return -ECONNREFUSED;
            break;
        default:
            if (was_interrupted) return -EPIPE;
            break;
    }
    return negative_errno(error);
}

// For a request that waits. Both sides of an interrupt write first and read
// then, so one of them sees the other: the mark is set before the cancel, and
// looked at after the start.
void cancel_if_ended(IoOp& op) noexcept {
    if (is_interrupted(op.socket) ||
        (op.kind == IoOpKind::Recv && is_receive_over(op.socket)))
        cancel_socket_op(op);
}

bool start_accept(IoOp& op, dstd::NativeHandle event) noexcept {
    const auto fail = [&op](DWORD error) {
        fail_socket_op(op, static_cast<int>(-failure_of(op, error)));
        return false;
    };
    if (is_interrupted(op.socket)) return fail(WSAEINVAL);
    sockaddr_storage own;
    int size = sizeof(own);
    if (::getsockname(op.socket, reinterpret_cast<sockaddr*>(&own), &size) != 0)
        return fail(static_cast<DWORD>(::WSAGetLastError()));
    const LPFN_ACCEPTEX accept = g_accept.find(own.ss_family, op.socket);
    if (accept == nullptr) return fail(static_cast<DWORD>(::WSAGetLastError()));
    auto accepting = dstd::make_unique<Accepting>();
    accepting->family = own.ss_family;
    accepting->socket.reset(new_socket(own.ss_family, SOCK_STREAM));
    if (!accepting->socket.valid())
        return fail(static_cast<DWORD>(::WSAGetLastError()));
    DWORD bytes = 0;
    const DWORD error = start_error(
        accept(op.socket, accepting->socket.get(), accepting->addresses, 0,
               ACCEPT_ADDRESS_BYTES, ACCEPT_ADDRESS_BYTES, &bytes,
               new_request(op, event)) != FALSE);
    if (!is_started(error)) return fail(error);
    op.call_context = accepting.release();
    if (error == WSA_IO_PENDING) cancel_if_ended(op);
    return true;
}

void end_accept(IoOp& op, DWORD error) noexcept {
    const dstd::UniquePtr<Accepting> accepting(
        static_cast<Accepting*>(op.call_context));
    const SOCKET made = accepting->socket.get();
    if (error == 0 && ::setsockopt(made, SOL_SOCKET, SO_UPDATE_ACCEPT_CONTEXT,
                                   reinterpret_cast<const char*>(&op.socket),
                                   sizeof(op.socket)) != 0)
        error = static_cast<DWORD>(::WSAGetLastError());
    if (error != 0) {
        fail_socket_op(op, static_cast<int>(-failure_of(op, error)));
        return;
    }
    // The new socket takes the options of the listener, and so its marks.
    for (const int option : {SO_SNDTIMEO, SO_RCVTIMEO})
        if (has_mark(made, option)) (void)set_timeout(made, option, 0);
    if (op.address != nullptr) {
        op.address->size = 0;
        const LPFN_GETACCEPTEXSOCKADDRS addresses =
            g_accept_addresses.find(accepting->family, made);
        sockaddr* own = nullptr;
        sockaddr* peer = nullptr;
        int own_size = 0;
        int peer_size = 0;
        if (addresses != nullptr)
            addresses(accepting->addresses, 0, ACCEPT_ADDRESS_BYTES,
                      ACCEPT_ADDRESS_BYTES, &own, &own_size, &peer, &peer_size);
        if (peer != nullptr && peer_size > 0 &&
            static_cast<std::size_t>(peer_size) <= sizeof(op.address->bytes)) {
            std::memcpy(op.address->bytes, peer,
                        static_cast<std::size_t>(peer_size));
            op.address->size = static_cast<std::uint32_t>(peer_size);
        }
    }
    op.accepted = accepting->socket.release();
    op.result = 0;
}

// An interrupt that came while the socket had no peer could not shut it.
std::int64_t result_of_connected(SOCKET socket) noexcept {
    if (!is_interrupted(socket)) return 0;
    (void)::shutdown(socket, SD_SEND);
    return -ECONNABORTED;
}

bool start_connect(IoOp& op, dstd::NativeHandle event) noexcept {
    const auto fail = [&op](DWORD error) {
        // The memory is valid, so this is an address that is too short.
        op.result = failure_of(op, error == WSAEFAULT ? WSAEINVAL : error);
        return false;
    };
    WSAPROTOCOL_INFOW about;
    int about_size = sizeof(about);
    if (::getsockopt(op.socket, SOL_SOCKET, SO_PROTOCOL_INFOW,
                     reinterpret_cast<char*>(&about), &about_size) != 0)
        return fail(static_cast<DWORD>(::WSAGetLastError()));
    if (is_interrupted(op.socket)) return fail(ERROR_OPERATION_ABORTED);
    if (!fits(*op.address)) return fail(WSAEINVAL);
    const auto size = static_cast<int>(op.address->size);
    if (about.iSocketType != SOCK_STREAM) {
        if (::connect(op.socket, address_of(op), size) != 0)
            return fail(static_cast<DWORD>(::WSAGetLastError()));
        op.result = result_of_connected(op.socket);
        return false;
    }
    const int family = about.iAddressFamily;
    if (address_of(op)->sa_family != family) return fail(WSAEAFNOSUPPORT);
    const LPFN_CONNECTEX connect = g_connect.find(family, op.socket);
    if (connect == nullptr)
        return fail(static_cast<DWORD>(::WSAGetLastError()));
    // ConnectEx wants a bound socket. WSAEINVAL is one that is bound already.
    sockaddr_storage any{};
    any.ss_family = static_cast<ADDRESS_FAMILY>(family);
    const int any_size =
        family == AF_UNIX ? static_cast<int>(sizeof(ADDRESS_FAMILY)) : size;
    if (::bind(op.socket, reinterpret_cast<const sockaddr*>(&any), any_size) !=
        0) {
        const auto error = static_cast<DWORD>(::WSAGetLastError());
        if (error != WSAEINVAL) return fail(error);
    }
    const DWORD error =
        start_error(connect(op.socket, address_of(op), size, nullptr, 0,
                            nullptr, new_request(op, event)) != FALSE);
    if (error == WSA_IO_PENDING) cancel_if_ended(op);
    if (is_started(error)) return true;
    // A Unix socket does not tell why.
    return fail(error == WSAEINVAL && has_peer(op.socket) ? WSAEISCONN : error);
}

void end_connect(IoOp& op, DWORD error) noexcept {
    // A Unix socket refuses a null value here.
    const char none = 0;
    if (error == 0 && ::setsockopt(op.socket, SOL_SOCKET,
                                   SO_UPDATE_CONNECT_CONTEXT, &none, 0) != 0)
        error = static_cast<DWORD>(::WSAGetLastError());
    // After the update, which is what lets a shutdown work.
    op.result =
        error == 0 ? result_of_connected(op.socket) : failure_of(op, error);
}

// `offset` counts the bytes that a receive has.
bool start_receive(IoOp& op, dstd::NativeHandle event) noexcept {
    if (is_receive_over(op.socket)) {
        op.result = op.offset;
        return false;
    }
    const auto start = static_cast<std::size_t>(op.offset);
    WSABUF rest;
    rest.buf = static_cast<char*>(op.buffer) + start;
    rest.len = static_cast<ULONG>(wanted_bytes(op) - start);
    op.flags = has_flag(op.message_flags, MessageFlags::Peek) ? MSG_PEEK : 0;
    const DWORD error =
        start_error(::WSARecv(op.socket, &rest, 1, nullptr,
                              reinterpret_cast<DWORD*>(&op.flags),
                              new_request(op, event), nullptr) == 0);
    if (!is_started(error)) {
        op.result = op.offset > 0 ? op.offset : failure_of(op, error);
        return false;
    }
    op.can_miss_end = error == WSA_IO_PENDING && is_unix(op.socket);
    if (error == WSA_IO_PENDING) cancel_if_ended(op);
    return true;
}

bool end_receive(IoOp& op, DWORD error, std::uint32_t bytes, bool may_go_on,
                 dstd::NativeHandle event) noexcept {
    // A datagram that is longer than the buffer. The rest of it is gone.
    if (error == ERROR_MORE_DATA) error = 0;
    // The cancel of one receive ends every receive of a stream socket.
    if (error == ERROR_OPERATION_ABORTED && may_go_on &&
        !is_interrupted(op.socket) && !is_receive_over(op.socket)) {
        // That cancel may still run on the thread of the port, and would end
        // each new request too, so that neither thread gets on.
        if (event != 0) ::Sleep(1);
        return !start_receive(op, event);
    }
    op.offset += bytes;
    const auto wanted = static_cast<std::int64_t>(wanted_bytes(op));
    // MSG_WAITALL can lose the count of a part that a cancel leaves behind, so
    // the request is made again for the rest.
    if (error == 0 && bytes != 0 && op.offset < wanted && may_go_on &&
        has_flag(op.message_flags, MessageFlags::WaitAll) &&
        is_stream(op.socket))
        return !start_receive(op, event);
    op.result = error == 0 || op.offset > 0 ? op.offset : failure_of(op, error);
    return true;
}

bool start_send(IoOp& op, WSABUF* pieces, DWORD count,
                dstd::NativeHandle event) noexcept {
    const DWORD error =
        start_error(::WSASend(op.socket, pieces, count, nullptr, 0,
                              new_request(op, event), nullptr) == 0);
    if (is_started(error)) return true;
    op.result = failure_of(op, error);
    return false;
}

bool start_send_pieces(IoOp& op, SendPieces& room,
                       dstd::NativeHandle event) noexcept {
    if (op.buffer_count < 0 ||
        static_cast<std::size_t>(op.buffer_count) > MAX_SEND_PIECES) {
        op.result = op.buffer_count < 0 ? -EINVAL : -EMSGSIZE;
        return false;
    }
    auto* const pieces = reinterpret_cast<WSABUF*>(room.bytes);
    // Winsock refuses a send of no pieces.
    pieces[0] = {};
    std::size_t left = dstd::File::MAX_IO_BYTES;
    for (int i = 0; i < op.buffer_count; ++i) {
        const std::size_t size = std::min(op.buffers[i].size, left);
        left -= size;
        pieces[i].buf = static_cast<char*>(op.buffers[i].data);
        pieces[i].len = static_cast<ULONG>(size);
    }
    return start_send(op, pieces,
                      static_cast<DWORD>(std::max(op.buffer_count, 1)), event);
}

std::int64_t shut_down(SOCKET socket, ShutdownSide side) noexcept {
    if (!has_peer(socket)) return result_of(SOCKET_ERROR);
    switch (side) {
        case ShutdownSide::Receive:
            // SD_RECEIVE would reset the connection when more bytes come, and
            // that would end the sends too.
            return result_of(set_timeout(socket, SO_RCVTIMEO, MARK_MS));
        case ShutdownSide::Send:
            return result_of(::shutdown(socket, SD_SEND));
        case ShutdownSide::Both:
            break;
    }
    interrupt_socket(socket);
    return 0;
}

// The result of a kind that never waits for a peer.
std::int64_t run_at_once(IoOp& op) noexcept {
    switch (op.kind) {
        case IoOpKind::Socket: {
            dstd::NativeSocket made = INVALID_SOCKET;
            const int error = make_socket(op.family, op.socket_kind, made);
            if (error == 0) op.socket = made;
            return error;
        }
        case IoOpKind::Bind:
            if (!fits(*op.address)) return -EINVAL;
            return result_of(::bind(op.socket, address_of(op),
                                    static_cast<int>(op.address->size)));
        case IoOpKind::Listen:
            return result_of(::listen(op.socket, op.flags));
        case IoOpKind::Shutdown:
            return shut_down(op.socket, op.side);
        case IoOpKind::CloseSocket:
            return result_of(::closesocket(op.socket));
        default:
            return -ENOSYS;
    }
}

}  // namespace

int start_winsock() noexcept {
    static const int error = [] {
        WSADATA about;
        return ::WSAStartup(MAKEWORD(2, 2), &about);
    }();
    return -dstd::internal::errno_from_windows(static_cast<DWORD>(error));
}

int make_socket(SocketFamily family, SocketKind kind,
                dstd::NativeSocket& made) noexcept {
    const SOCKET socket =
        new_socket(system_family(family),
                   kind == SocketKind::Datagram ? SOCK_DGRAM : SOCK_STREAM);
    if (socket == INVALID_SOCKET)
        return static_cast<int>(result_of(SOCKET_ERROR));
    made = socket;
    return 0;
}

void interrupt_socket(dstd::NativeSocket socket) noexcept {
    (void)set_timeout(socket, SO_SNDTIMEO, MARK_MS);
    // SD_BOTH would drop the bytes that wait in the socket.
    (void)::shutdown(socket, SD_SEND);
    (void)::CancelIoEx(reinterpret_cast<HANDLE>(socket), nullptr);
}

bool is_receive_over(dstd::NativeSocket socket) noexcept {
    return has_mark(socket, SO_RCVTIMEO);
}

bool can_wait_for_peer(IoOpKind kind) noexcept {
    switch (kind) {
        case IoOpKind::Accept:
        case IoOpKind::Connect:
        case IoOpKind::Recv:
        case IoOpKind::Send:
        case IoOpKind::Sendv:
            return true;
        default:
            return false;
    }
}

bool start_socket_op(IoOp& op, SendPieces& pieces,
                     dstd::NativeHandle event) noexcept {
    op.can_miss_end = false;
    switch (op.kind) {
        case IoOpKind::Accept:
            return start_accept(op, event);
        case IoOpKind::Connect:
            return start_connect(op, event);
        case IoOpKind::Recv:
            op.offset = 0;
            // A second peek gives the same bytes, so it cannot go on.
            if (has_flag(op.message_flags, MessageFlags::Peek) &&
                has_flag(op.message_flags, MessageFlags::WaitAll) &&
                is_stream(op.socket)) {
                op.result = -EOPNOTSUPP;
                return false;
            }
            return start_receive(op, event);
        case IoOpKind::Send: {
            WSABUF piece;
            piece.buf = static_cast<char*>(op.buffer);
            piece.len = static_cast<ULONG>(wanted_bytes(op));
            return start_send(op, &piece, 1, event);
        }
        case IoOpKind::Sendv:
            return start_send_pieces(op, pieces, event);
        default:
            op.result = run_at_once(op);
            return false;
    }
}

bool end_socket_op(IoOp& op, std::uint32_t bytes, bool may_go_on,
                   dstd::NativeHandle event) noexcept {
    // Not from the socket, which may be closed by now.
    const DWORD error =
        ::RtlNtStatusToDosError(static_cast<NTSTATUS>(request_of(op).Internal));
    switch (op.kind) {
        case IoOpKind::Accept:
            end_accept(op, error);
            return true;
        case IoOpKind::Connect:
            end_connect(op, error);
            return true;
        case IoOpKind::Recv:
            return end_receive(op, error, bytes, may_go_on, event);
        default:
            op.result = error == 0 || bytes > 0 ? std::int64_t{bytes}
                                                : failure_of(op, error);
            return true;
    }
}

void cancel_socket_op(IoOp& op) noexcept {
    (void)::CancelIoEx(reinterpret_cast<HANDLE>(op.socket), &request_of(op));
}

void repair_missed_end(IoOp& op) noexcept {
    if (is_hung_up(op.socket)) cancel_socket_op(op);
}

void fail_socket_op(IoOp& op, int error) noexcept {
    if (op.kind == IoOpKind::Accept && op.address != nullptr)
        op.address->size = 0;
    op.result = -error;
}

IoOp& op_of_request(void* request) noexcept {
    return *reinterpret_cast<IoOp*>(static_cast<std::byte*>(request) -
                                    offsetof(IoOp, request));
}

std::int64_t run_socket_op(IoOp& op) noexcept {
    if (const int error = start_winsock(); error != 0) {
        fail_socket_op(op, -error);
        return op.result;
    }
    if (!can_wait_for_peer(op.kind)) return op.result = run_at_once(op);
    const HANDLE event = ::CreateEventW(nullptr, TRUE, FALSE, nullptr);
    if (event == nullptr) {
        fail_socket_op(op,
                       dstd::internal::errno_from_windows(::GetLastError()));
        return op.result;
    }
    const dstd::NativeHandle own = dstd::internal::from_system(event);
    SendPieces pieces;
    bool is_running = start_socket_op(op, pieces, own);
    while (is_running) {
        if (op.kind == IoOpKind::Recv)
            while (::WaitForSingleObject(event, CANCEL_CHECK_MS) ==
                   WAIT_TIMEOUT) {
                if (is_receive_over(op.socket)) cancel_socket_op(op);
                if (op.can_miss_end) repair_missed_end(op);
            }
        DWORD bytes = 0;
        (void)::GetOverlappedResult(reinterpret_cast<HANDLE>(op.socket),
                                    &request_of(op), &bytes, TRUE);
        is_running = !end_socket_op(op, bytes, true, own);
    }
    (void)::CloseHandle(event);
    return op.result;
}

}  // namespace dftracer::utils::runtime::io
