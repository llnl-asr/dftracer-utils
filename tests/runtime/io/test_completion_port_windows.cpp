// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/completion_port_windows.h>
#include <dftracer/utils/runtime/io/socket_calls_windows.h>
#include <doctest/doctest.h>
#include <winsock2.h>
#include <ws2tcpip.h>

// After winsock2.h, whose types it uses.
#include <afunix.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::runtime::io;

namespace {

constexpr SocketFamily FAMILIES[] = {SocketFamily::Ipv4, SocketFamily::Ipv6,
                                     SocketFamily::Unix};
constexpr std::uint64_t SECOND_NS = 1000000000;
constexpr std::uint64_t LOOP_NS = 2 * SECOND_NS;

struct Backend {
    std::atomic<std::size_t> in_flight{0};
    PortUser user{in_flight};
    PortLease lease;

    Backend() { REQUIRE(lease.take(user).has_value()); }
    ~Backend() { stop(); }

    void stop() {
        const std::uint64_t start = dstd::steady_now_ns();
        while (in_flight.load() != 0) {
            REQUIRE(dstd::steady_now_ns() - start < 20 * SECOND_NS);
            ::SwitchToThread();
        }
        lease.release();
    }

    void start_again() {
        stop();
        user.is_cancelling.store(false);
        REQUIRE(lease.take(user).has_value());
    }
};

struct Waited {
    IoOp op;
    std::atomic<bool> is_done{false};

    Waited() = default;
    explicit Waited(IoOpKind kind, dstd::NativeSocket socket) {
        op.kind = kind;
        op.socket = socket;
    }

    void submit(Backend& backend) {
        is_done.store(false);
        op.context = this;
        op.complete = [](IoOp& ended) noexcept {
            static_cast<Waited*>(ended.context)->is_done.store(true);
        };
        backend.lease.submit(op);
    }

    bool ends_within(std::uint64_t ms) const {
        const std::uint64_t start = dstd::steady_now_ns();
        while (!is_done.load()) {
            if (dstd::steady_now_ns() - start > ms * 1000000) return false;
            ::SwitchToThread();
        }
        return true;
    }

    std::int64_t result() const {
        REQUIRE(ends_within(60000));
        return op.result;
    }

    std::int64_t run(Backend& backend) {
        submit(backend);
        return result();
    }
};

struct Receive : Waited {
    Receive(dstd::NativeSocket socket, void* buffer, std::size_t size,
            MessageFlags flags = MessageFlags::None)
        : Waited(IoOpKind::Recv, socket) {
        op.buffer = buffer;
        op.length = size;
        op.message_flags = flags;
    }
};

struct Send : Waited {
    Send(dstd::NativeSocket socket, dstd::StringView text)
        : Waited(IoOpKind::Send, socket) {
        op.buffer = const_cast<char*>(text.data());
        op.length = text.size();
    }
};

struct Shutdown : Waited {
    Shutdown(dstd::NativeSocket socket, ShutdownSide side)
        : Waited(IoOpKind::Shutdown, socket) {
        op.side = side;
    }
};

std::int64_t run_outside(Waited&& waited) { return run_socket_op(waited.op); }

sockaddr* name_of(SocketAddress& address) {
    return reinterpret_cast<sockaddr*>(address.bytes);
}

SocketAddress own_address(dstd::NativeSocket socket) {
    SocketAddress address;
    int size = sizeof(address.bytes);
    REQUIRE(::getsockname(socket, name_of(address), &size) == 0);
    address.size = static_cast<std::uint32_t>(size);
    return address;
}

// A free address of this machine.
SocketAddress free_address(SocketFamily family) {
    SocketAddress address;
    if (family == SocketFamily::Ipv4) {
        sockaddr_in name{};
        name.sin_family = AF_INET;
        name.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        std::memcpy(address.bytes, &name, address.size = sizeof(name));
    } else if (family == SocketFamily::Ipv6) {
        sockaddr_in6 name{};
        name.sin6_family = AF_INET6;
        name.sin6_addr = in6addr_loopback;
        std::memcpy(address.bytes, &name, address.size = sizeof(name));
    } else {
        static std::atomic<unsigned> count{0};
        sockaddr_un name{};
        name.sun_family = AF_UNIX;
        char folder[MAX_PATH] = {};
        REQUIRE(::GetTempPathA(sizeof(folder), folder) != 0);
        const auto path = dstd::fmt<"{}dftu-{}-{}.s">(
            folder, ::GetCurrentProcessId(), count.fetch_add(1));
        REQUIRE(path.size() < sizeof(name.sun_path));
        std::memcpy(name.sun_path, path.data(), path.size());
        // A process of the same number that was killed left its file.
        ::DeleteFileA(name.sun_path);
        std::memcpy(address.bytes, &name, address.size = sizeof(name));
    }
    return address;
}

dstd::ScopedSocket new_socket(SocketFamily family,
                              SocketKind kind = SocketKind::Stream) {
    Waited made(IoOpKind::Socket, dstd::INVALID_SOCKET_HANDLE);
    made.op.family = family;
    made.op.socket_kind = kind;
    REQUIRE(run_socket_op(made.op) == 0);
    return dstd::ScopedSocket(made.op.socket);
}

// Without `listens` it only keeps an address that nobody listens on. A port
// that is free can become the port of a listener in another process.
struct Listener {
    SocketFamily family;
    dstd::ScopedSocket socket;
    SocketAddress address;

    explicit Listener(SocketFamily of, bool listens = true)
        : family(of), socket(new_socket(of)) {
        address = free_address(of);
        Waited bound(IoOpKind::Bind, socket.get());
        bound.op.address = &address;
        REQUIRE(run_socket_op(bound.op) == 0);
        if (listens) {
            Waited listening(IoOpKind::Listen, socket.get());
            listening.op.flags = 64;
            REQUIRE(run_socket_op(listening.op) == 0);
        }
        address = own_address(socket.get());
    }
    ~Listener() {
        if (family == SocketFamily::Unix)
            ::DeleteFileA(
                reinterpret_cast<sockaddr_un*>(address.bytes)->sun_path);
    }

    dstd::ScopedSocket connect() {
        dstd::ScopedSocket client = new_socket(family);
        REQUIRE(::connect(client.get(), name_of(address),
                          static_cast<int>(address.size)) == 0);
        return client;
    }
};

struct Pair {
    dstd::ScopedSocket one;
    dstd::ScopedSocket other;

    explicit Pair(Listener& listener) : one(listener.connect()) {
        other.reset(::accept(listener.socket.get(), nullptr, nullptr));
        REQUIRE(other.valid());
    }
};

struct DatagramPair {
    dstd::ScopedSocket one;
    dstd::ScopedSocket other;

    explicit DatagramPair(Backend& backend, SocketFamily family)
        : one(new_socket(family, SocketKind::Datagram)),
          other(new_socket(family, SocketKind::Datagram)) {
        SocketAddress any = free_address(family);
        for (const auto* socket : {&one, &other})
            REQUIRE(::bind(socket->get(), name_of(any),
                           static_cast<int>(any.size)) == 0);
        SocketAddress first = own_address(one.get());
        SocketAddress second = own_address(other.get());
        Waited connect(IoOpKind::Connect, one.get());
        connect.op.address = &second;
        REQUIRE(connect.run(backend) == 0);
        connect.op.socket = other.get();
        connect.op.address = &first;
        REQUIRE(connect.run(backend) == 0);
    }
};

void send_now(dstd::NativeSocket socket, dstd::StringView text) {
    REQUIRE(::send(socket, text.data(), static_cast<int>(text.size()), 0) ==
            static_cast<int>(text.size()));
}

void reset_connection(dstd::ScopedSocket& socket) {
    const linger now{1, 0};
    REQUIRE(::setsockopt(socket.get(), SOL_SOCKET, SO_LINGER,
                         reinterpret_cast<const char*>(&now),
                         sizeof(now)) == 0);
    socket.reset();
}

// Bytes that arrive until the end of the connection.
std::uint64_t count_to_end(dstd::NativeSocket socket) {
    static thread_local char t_room[1 << 16];
    std::uint64_t bytes = 0;
    for (;;) {
        // A receive that waits on a Unix socket can miss the end.
        WSAPOLLFD look{socket, POLLRDNORM, 0};
        while (::WSAPoll(&look, 1, 20) == 0) {
        }
        const int got = ::recv(socket, t_room, sizeof(t_room), 0);
        if (got <= 0) return bytes;
        bytes += static_cast<std::uint64_t>(got);
    }
}

void pause_for(std::uint64_t ns) {
    const std::uint64_t start = dstd::steady_now_ns();
    while (dstd::steady_now_ns() - start < ns) ::YieldProcessor();
}

bool has_one_processor() {
    DWORD_PTR own = 0;
    DWORD_PTR all = 0;
    return ::GetProcessAffinityMask(::GetCurrentProcess(), &own, &all) != 0 &&
           own != 0 && (own & (own - 1)) == 0;
}

// Runs `round` with a delay that changes, for about `ns`, and on a slow machine
// longer until `is_enough` is true.
template <class Round, class Enough>
int repeat_for(std::uint64_t ns, Round round, Enough is_enough) {
    const std::uint64_t start = dstd::steady_now_ns();
    int rounds = 0;
    for (;;) {
        const std::uint64_t passed = dstd::steady_now_ns() - start;
        if (passed > ns && (is_enough() || passed > 10 * ns)) return rounds;
        round(static_cast<std::uint64_t>(rounds * 7919 % 40) * 1000);
        ++rounds;
    }
}

// Returns when the thread of the port did all that was there before the call.
void let_port_run(Backend& backend) {
    for (int i = 0; i < 2; ++i)
        Shutdown(dstd::INVALID_SOCKET_HANDLE, ShutdownSide::Send).run(backend);
}

// Sends until the peer takes no more, so that one send waits. Gives the bytes
// of the sends that ended.
struct StuckSend {
    dstd::Vector<char> block;
    Buffer piece;
    Waited sending;
    std::uint64_t sent = 0;

    StuckSend(Backend& backend, dstd::NativeSocket socket,
              IoOpKind kind = IoOpKind::Send)
        : block(4 << 20, 'x'),
          piece{block.data(), block.size()},
          sending(kind, socket) {
        if (kind == IoOpKind::Sendv) {
            sending.op.buffers = &piece;
            sending.op.buffer_count = 1;
        } else {
            sending.op.buffer = block.data();
            sending.op.length = block.size();
        }
        for (;;) {
            sending.submit(backend);
            if (!sending.ends_within(200)) {
                let_port_run(backend);
                if (!sending.is_done.load()) return;
            }
            REQUIRE(sending.op.result ==
                    static_cast<std::int64_t>(block.size()));
            sent += block.size();
            REQUIRE(sent < (std::uint64_t{1} << 30));
        }
    }
};

// Runs on the port, or on this thread without a backend.
std::int64_t run_on(Backend* backend, Waited& waited) {
    return backend != nullptr ? waited.run(*backend) : run_socket_op(waited.op);
}

// Runs `waited` while another thread interrupts `socket`. Stores the time that
// the interrupt was over.
std::int64_t meet_interrupt(Backend* backend, dstd::NativeSocket socket,
                            Waited& waited, std::uint64_t delay,
                            std::uint64_t* over_ns = nullptr) {
    std::atomic<bool> is_ready{false};
    std::atomic<bool> go{false};
    std::uint64_t over = 0;
    dstd::Thread stopper([&] {
        is_ready.store(true);
        while (!go.load()) ::YieldProcessor();
        pause_for(delay);
        interrupt_socket(socket);
        over = dstd::steady_now_ns();
    });
    while (!is_ready.load()) ::SwitchToThread();
    go.store(true);
    const std::int64_t result = run_on(backend, waited);
    stopper.join();
    if (over_ns != nullptr) *over_ns = over;
    return result;
}

DWORD handle_count() {
    DWORD count = 0;
    REQUIRE(::GetProcessHandleCount(::GetCurrentProcess(), &count));
    return count;
}

}  // namespace

TEST_CASE("an accept gives the socket and the address of the peer") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        SocketAddress peer;
        Waited accept(IoOpKind::Accept, listener.socket.get());
        accept.op.address = &peer;
        for (const bool waits_first : {true, false}) {
            dstd::ScopedSocket client;
            if (!waits_first) client = listener.connect();
            accept.op.accepted = dstd::INVALID_SOCKET_HANDLE;
            accept.submit(backend);
            if (waits_first) {
                CHECK_FALSE(accept.ends_within(20));
                client = listener.connect();
            }
            REQUIRE(accept.result() == 0);
            const dstd::ScopedSocket server(accept.op.accepted);
            REQUIRE(server.valid());
            CHECK(name_of(peer)->sa_family ==
                  name_of(listener.address)->sa_family);
            if (family != SocketFamily::Unix) {
                const SocketAddress expected = own_address(client.get());
                REQUIRE(peer.size == expected.size);
                CHECK(std::memcmp(peer.bytes, expected.bytes, peer.size) == 0);
            }
            // It works with calls that need the context of the listener.
            send_now(client.get(), "hi");
            char text[2];
            CHECK(Receive(server.get(), text, 2, MessageFlags::WaitAll)
                      .run(backend) == 2);
            CHECK(Shutdown(server.get(), ShutdownSide::Send).run(backend) == 0);
            CHECK(count_to_end(client.get()) == 0);
        }
        accept.op.address = nullptr;
        const dstd::ScopedSocket client = listener.connect();
        REQUIRE(accept.run(backend) == 0);
        dstd::ScopedSocket(accept.op.accepted).reset();
    }
}

TEST_CASE("an accept that fails gives no address and no socket") {
    Backend backend;
    SocketAddress peer;
    peer.size = 7;
    Waited accept(IoOpKind::Accept, dstd::INVALID_SOCKET_HANDLE);
    accept.op.address = &peer;
    CHECK(accept.run(backend) == -EBADF);
    CHECK(peer.size == 0);

    dstd::ScopedSocket idle = new_socket(SocketFamily::Ipv4);
    const dstd::NativeSocket number = idle.get();
    accept.op.socket = number;
    CHECK(accept.run(backend) == -EINVAL);
    idle.reset();
    peer.size = 7;
    CHECK(accept.run(backend) == -EBADF);
    CHECK(peer.size == 0);
}

TEST_CASE("a connect works, or tells why it does not") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        SocketAddress address;
        {
            Listener listener(family);
            address = listener.address;
            const dstd::ScopedSocket client = new_socket(family);
            Waited connect(IoOpKind::Connect, client.get());
            connect.op.address = &address;
            REQUIRE(connect.run(backend) == 0);
            const dstd::ScopedSocket server(
                ::accept(listener.socket.get(), nullptr, nullptr));
            send_now(server.get(), "hi");
            char text[2];
            CHECK(Receive(client.get(), text, 2).run(backend) == 2);
            CHECK(connect.run(backend) == -EISCONN);
            CHECK(Shutdown(client.get(), ShutdownSide::Send).run(backend) == 0);
            CHECK(count_to_end(server.get()) == 0);
        }
        Listener nobody(family, false);
        if (family != SocketFamily::Unix) address = nobody.address;
        const dstd::ScopedSocket client = new_socket(family);
        Waited refused(IoOpKind::Connect, client.get());
        refused.op.address = &address;
        CHECK(refused.run(backend) == -ECONNREFUSED);
        CHECK(run_outside(Shutdown(client.get(), ShutdownSide::Receive)) ==
              -ENOTCONN);
    }
}

TEST_CASE("a connect that waits ends with a cancel or an interrupt") {
    Listener nobody(SocketFamily::Ipv4, false);
    // Winsock tries a refused connection again for a while. On a slow machine
    // the refusal can come first.
    for (const bool is_interrupt : {true, false}) {
        std::int64_t result = -ECONNREFUSED;
        for (int i = 0; i < 20 && result == -ECONNREFUSED; ++i) {
            Backend backend;
            const dstd::ScopedSocket client = new_socket(SocketFamily::Ipv4);
            Waited connect(IoOpKind::Connect, client.get());
            connect.op.address = &nobody.address;
            connect.submit(backend);
            if (!connect.ends_within(20)) {
                if (is_interrupt)
                    interrupt_socket(client.get());
                else
                    backend.lease.cancel_pending();
            }
            result = connect.result();
        }
        CHECK(result == (is_interrupt ? -ECONNABORTED : -ECANCELED));
    }
}

TEST_CASE("a connect after an interrupt fails at once") {
    Backend backend;
    for (Backend* const where : {&backend, static_cast<Backend*>(nullptr)}) {
        CAPTURE(where != nullptr);
        for (const SocketFamily family : FAMILIES) {
            CAPTURE(static_cast<int>(family));
            Listener listener(family);
            const dstd::ScopedSocket client = new_socket(family);
            interrupt_socket(client.get());
            Waited connect(IoOpKind::Connect, client.get());
            connect.op.address = &listener.address;
            CHECK(run_on(where, connect) == -ECONNABORTED);
        }
        Listener nobody(SocketFamily::Ipv4, false);
        for (const SocketKind kind :
             {SocketKind::Stream, SocketKind::Datagram}) {
            CAPTURE(static_cast<int>(kind));
            const dstd::ScopedSocket client =
                new_socket(SocketFamily::Ipv4, kind);
            interrupt_socket(client.get());
            Waited connect(IoOpKind::Connect, client.get());
            connect.op.address = &nobody.address;
            CHECK(run_on(where, connect) == -ECONNABORTED);
        }
    }
}

TEST_CASE("an interrupt meets a connect that starts") {
    Backend backend;
    Listener nobody(SocketFamily::Ipv4, false);
    for (Backend* const where : {&backend, static_cast<Backend*>(nullptr)}) {
        CAPTURE(where != nullptr);
        // Nobody answers, so only the interrupt ends it soon.
        int rounds = repeat_for(
            LOOP_NS / 2,
            [&](std::uint64_t delay) {
                const dstd::ScopedSocket client =
                    new_socket(SocketFamily::Ipv4);
                Waited connect(IoOpKind::Connect, client.get());
                connect.op.address = &nobody.address;
                const std::uint64_t start = dstd::steady_now_ns();
                std::uint64_t over = 0;
                const std::int64_t result =
                    meet_interrupt(where, client.get(), connect, delay, &over);
                if (over - start < SECOND_NS) REQUIRE(result == -ECONNABORTED);
            },
            [] { return true; });
        MESSAGE("rounds with nobody " << rounds);
        CHECK(rounds > 0);
        // There, a call that does not wait is over before the interrupt runs.
        const bool may_miss = where == nullptr && has_one_processor();
        for (const SocketFamily family : FAMILIES) {
            CAPTURE(static_cast<int>(family));
            int aborted = 0;
            rounds = repeat_for(
                LOOP_NS / 4,
                [&](std::uint64_t delay) {
                    Listener listener(family);
                    dstd::ScopedSocket client = new_socket(family);
                    Waited connect(IoOpKind::Connect, client.get());
                    connect.op.address = &listener.address;
                    const std::int64_t result = meet_interrupt(
                        where, client.get(), connect, delay * 10);
                    REQUIRE((result == 0 || result == -ECONNABORTED));
                    aborted += result != 0 ? 1 : 0;
                    Send send(client.get(), "x");
                    const std::int64_t sent = run_on(where, send);
                    REQUIRE(
                        (sent == -EPIPE || (result != 0 && sent == -ENOTCONN)));
                    char byte;
                    Receive receive(client.get(), &byte, 1);
                    REQUIRE(run_on(where, receive) <= 0);
                    reset_connection(client);
                },
                [&] { return aborted > 0 || may_miss; });
            MESSAGE("rounds " << rounds << ", aborted " << aborted);
            CHECK((aborted > 0 || may_miss));
        }
    }
}

TEST_CASE("a connect refuses an address that does not fit the socket") {
    Backend backend;
    constexpr SocketFamily OTHER[] = {SocketFamily::Unix, SocketFamily::Unix,
                                      SocketFamily::Ipv4};
    for (std::size_t i = 0; i < std::size(FAMILIES); ++i) {
        const SocketFamily family = FAMILIES[i];
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        SocketAddress wrong = free_address(OTHER[i]);
        const dstd::ScopedSocket client = new_socket(family);
        Waited connect(IoOpKind::Connect, client.get());
        connect.op.address = &wrong;
        CHECK(connect.run(backend) == -EAFNOSUPPORT);
        // The lookup of the other family took nothing wrong from it.
        Listener others(OTHER[i]);
        const dstd::ScopedSocket another = new_socket(OTHER[i]);
        Waited good(IoOpKind::Connect, another.get());
        good.op.address = &others.address;
        CHECK(good.run(backend) == 0);

        SocketAddress address = listener.address;
        name_of(address)->sa_family = AF_UNSPEC;
        connect.op.address = &address;
        CHECK(connect.run(backend) == -EAFNOSUPPORT);
        address = listener.address;
        for (const std::uint32_t size : {0u, 1u, 129u, 4096u}) {
            CAPTURE(size);
            address.size = size;
            CHECK(connect.run(backend) == -EINVAL);
            Waited bind(IoOpKind::Bind, client.get());
            bind.op.address = &address;
            CHECK(bind.run(backend) == -EINVAL);
        }
        if (family != SocketFamily::Unix) {
            address.size = 8;
            CHECK(connect.run(backend) == -EINVAL);
        }
        address.size = listener.address.size;
        CHECK(connect.run(backend) == 0);
    }
    const dstd::ScopedSocket datagram =
        new_socket(SocketFamily::Ipv4, SocketKind::Datagram);
    SocketAddress address = free_address(SocketFamily::Ipv4);
    address.size = 4096;
    Waited connect(IoOpKind::Connect, datagram.get());
    connect.op.address = &address;
    CHECK(connect.run(backend) == -EINVAL);
}

TEST_CASE("a socket that is bound keeps its address when it connects") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        const dstd::ScopedSocket client = new_socket(family);
        SocketAddress own = free_address(family);
        Waited bind(IoOpKind::Bind, client.get());
        bind.op.address = &own;
        REQUIRE(bind.run(backend) == 0);
        own = own_address(client.get());
        Waited connect(IoOpKind::Connect, client.get());
        connect.op.address = &listener.address;
        CHECK(connect.run(backend) == 0);
        const SocketAddress after = own_address(client.get());
        REQUIRE(after.size == own.size);
        CHECK(std::memcmp(after.bytes, own.bytes, own.size) == 0);
        if (family == SocketFamily::Unix)
            ::DeleteFileA(reinterpret_cast<sockaddr_un*>(own.bytes)->sun_path);
    }
}

TEST_CASE("receives peek, wait for all bytes and see the end") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        Pair pair(listener);
        char text[8] = {};
        Receive all(pair.other.get(), text, 6, MessageFlags::WaitAll);

        CHECK(Send(pair.one.get(), "abcdef").run(backend) == 6);
        CHECK(Receive(pair.other.get(), text, 8, MessageFlags::Peek)
                  .run(backend) == 6);
        CHECK(Receive(pair.other.get(), text, 8,
                      MessageFlags::Peek | MessageFlags::WaitAll)
                  .run(backend) == -EOPNOTSUPP);
        CHECK(Receive(pair.other.get(), text, 2).run(backend) == 2);
        all.submit(backend);
        CHECK_FALSE(all.ends_within(20));
        send_now(pair.one.get(), "g");
        CHECK_FALSE(all.ends_within(20));
        send_now(pair.one.get(), "hi");
        CHECK(all.result() == 6);
        CHECK(dstd::StringView(text, 6) == "cdefgh");
        CHECK(Receive(pair.other.get(), text, 8).run(backend) == 1);
        CHECK(text[0] == 'i');

        all.submit(backend);
        send_now(pair.one.get(), "xyz");
        CHECK(Shutdown(pair.one.get(), ShutdownSide::Send).run(backend) == 0);
        CHECK(all.result() == 3);
        CHECK(all.run(backend) == 0);
        CHECK(Send(pair.one.get(), "x").run(backend) == -EPIPE);
    }
}

TEST_CASE("the same results come outside a runtime") {
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        dstd::ScopedSocket client = new_socket(family);
        Waited connect(IoOpKind::Connect, client.get());
        connect.op.address = &listener.address;
        CHECK(run_socket_op(connect.op) == 0);
        SocketAddress peer;
        Waited accept(IoOpKind::Accept, listener.socket.get());
        accept.op.address = &peer;
        REQUIRE(run_socket_op(accept.op) == 0);
        const dstd::ScopedSocket server(accept.op.accepted);
        CHECK(peer.size != 0);

        char text[8] = {};
        CHECK(run_outside(Send(client.get(), "abc")) == 3);
        CHECK(run_outside(Receive(server.get(), text, 8, MessageFlags::Peek)) ==
              3);
        dstd::Thread sender([&] {
            ::Sleep(30);
            send_now(client.get(), "def");
        });
        CHECK(run_outside(
                  Receive(server.get(), text, 6, MessageFlags::WaitAll)) == 6);
        sender.join();
        CHECK(dstd::StringView(text, 6) == "abcdef");
        CHECK(run_outside(Shutdown(client.get(), ShutdownSide::Send)) == 0);
        CHECK(run_outside(Receive(server.get(), text, 8)) == 0);
        Waited closed(IoOpKind::CloseSocket, client.release());
        CHECK(run_socket_op(closed.op) == 0);
        CHECK(run_outside(Receive(dstd::INVALID_SOCKET_HANDLE, text, 1)) ==
              -EBADF);
    }
}

TEST_CASE("a datagram ends a receive whatever its size") {
    Backend backend;
    for (const SocketFamily family : {SocketFamily::Ipv4, SocketFamily::Ipv6}) {
        CAPTURE(static_cast<int>(family));
        DatagramPair pair(backend, family);
        char text[8] = {};
        for (const MessageFlags flags :
             {MessageFlags::None, MessageFlags::WaitAll, MessageFlags::Peek,
              MessageFlags::Peek | MessageFlags::WaitAll}) {
            for (const bool waits_first : {true, false}) {
                CAPTURE(static_cast<int>(flags));
                CAPTURE(waits_first);
                Receive part(pair.other.get(), text, 8, flags);
                Receive cut(pair.other.get(), text, 4, flags);
                if (!waits_first) send_now(pair.one.get(), "abc");
                part.submit(backend);
                if (waits_first) {
                    ::Sleep(10);
                    send_now(pair.one.get(), "abc");
                }
                CHECK(part.result() == 3);
                if (has_flag(flags, MessageFlags::Peek))
                    CHECK(Receive(pair.other.get(), text, 8).run(backend) == 3);
                if (!waits_first) send_now(pair.one.get(), "0123456789");
                cut.submit(backend);
                if (waits_first) {
                    ::Sleep(10);
                    send_now(pair.one.get(), "0123456789");
                }
                CHECK(cut.result() == 4);
                CHECK(dstd::StringView(text, 4) == "0123");
                if (has_flag(flags, MessageFlags::Peek))
                    CHECK(Receive(pair.other.get(), text, 8).run(backend) == 8);
            }
        }
        // The rest of a long one is gone, so nothing is left.
        Receive none(pair.other.get(), text, 8);
        none.submit(backend);
        CHECK_FALSE(none.ends_within(20));
        CHECK(Send(pair.one.get(), "").run(backend) == 0);
        CHECK(none.result() == 0);

        // Nobody has the port of the peer.
        pair.one.reset();
        for (const bool waits_first : {true, false}) {
            CAPTURE(waits_first);
            Receive gone(pair.other.get(), text, 8);
            if (waits_first) gone.submit(backend);
            CHECK(Send(pair.other.get(), "x").run(backend) == 1);
            if (!waits_first) {
                ::Sleep(20);
                gone.submit(backend);
            }
            CHECK(gone.result() == -ECONNREFUSED);
        }
    }
}

TEST_CASE("sendv sends its pieces in order and refuses a wrong count") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        Pair pair(listener);
        dstd::String text;
        for (std::size_t i = 0; i < 3 * MAX_SEND_PIECES; ++i)
            text.push_back(static_cast<char>('a' + i % 23));
        dstd::Vector<Buffer> pieces;
        for (std::size_t i = 0; i <= MAX_SEND_PIECES; ++i)
            pieces.push_back({text.data() + 3 * i, i % 7 == 0 ? 0u : 3u});
        pieces.back().size = 0;
        dstd::String expected;
        for (std::size_t i = 0; i < MAX_SEND_PIECES; ++i)
            expected.append(static_cast<char*>(pieces[i].data), pieces[i].size);

        Waited send(IoOpKind::Sendv, pair.one.get());
        const auto run = [&](int count) {
            send.op.buffers = pieces.data();
            send.op.buffer_count = count;
            return send.run(backend);
        };
        CHECK(run(static_cast<int>(MAX_SEND_PIECES)) ==
              static_cast<std::int64_t>(expected.size()));
        dstd::String got(expected.size(), ' ');
        CHECK(Receive(pair.other.get(), got.data(), got.size(),
                      MessageFlags::WaitAll)
                  .run(backend) == static_cast<std::int64_t>(got.size()));
        CHECK((got == expected));
        CHECK(run(static_cast<int>(MAX_SEND_PIECES) + 1) == -EMSGSIZE);
        CHECK(run(-1) == -EINVAL);
        CHECK(run(0) == 0);
    }
}

TEST_CASE("a peer that resets the connection is an error") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        char text[8] = {};
        for (const MessageFlags flags :
             {MessageFlags::None, MessageFlags::WaitAll}) {
            Pair pair(listener);
            Receive receive(pair.other.get(), text, 8, flags);
            receive.submit(backend);
            CHECK_FALSE(receive.ends_within(10));
            reset_connection(pair.one);
            CHECK(receive.result() == -ECONNRESET);
            CHECK(receive.run(backend) == -ECONNRESET);
        }
        // Bytes that came before are not lost.
        Pair pair(listener);
        Receive receive(pair.other.get(), text, 8, MessageFlags::WaitAll);
        receive.submit(backend);
        send_now(pair.one.get(), "abc");
        ::Sleep(20);
        reset_connection(pair.one);
        CHECK(receive.result() == 3);

        // The listener goes on after a connection that broke before its turn.
        Waited accept(IoOpKind::Accept, listener.socket.get());
        accept.op.address = nullptr;
        std::int64_t broken = 0;
        for (int i = 0; i < 50 && broken == 0; ++i) {
            dstd::ScopedSocket client = listener.connect();
            reset_connection(client);
            ::Sleep(5);
            broken = accept.run(backend);
            if (broken == 0) dstd::ScopedSocket(accept.op.accepted).reset();
        }
        CHECK(broken == -ECONNABORTED);
        const dstd::ScopedSocket client = listener.connect();
        REQUIRE(accept.run(backend) == 0);
        dstd::ScopedSocket(accept.op.accepted).reset();
    }
}

TEST_CASE("a cancel that meets a start and an end loses no byte") {
    for (const SocketFamily family : {SocketFamily::Ipv4, SocketFamily::Unix}) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        Pair pair(listener);
        Backend backend;
        int cancelled = 0;
        int whole = 0;
        int parts = 0;
        const int rounds = repeat_for(
            LOOP_NS,
            [&](std::uint64_t delay) {
                backend.start_again();
                char text[4] = {};
                const bool waits_for_all = (delay / 1000) % 2 == 0;
                Receive receive(
                    pair.other.get(), text, 4,
                    waits_for_all ? MessageFlags::WaitAll : MessageFlags::None);
                std::atomic<bool> is_ready{false};
                std::atomic<bool> go{false};
                dstd::Thread sender([&] {
                    is_ready.store(true);
                    while (!go.load()) ::YieldProcessor();
                    pause_for(delay / 2);
                    send_now(pair.one.get(), "ab");
                    send_now(pair.one.get(), "cd");
                });
                while (!is_ready.load()) ::SwitchToThread();
                go.store(true);
                receive.submit(backend);
                if (delay == 0) {
                    // The one way to an end on a machine with one processor.
                    ::Sleep(1);
                } else {
                    pause_for(delay * 4);
                }
                backend.lease.cancel_pending();
                const std::int64_t result = receive.result();
                sender.join();
                REQUIRE((result == -ECANCELED || result > 0));
                cancelled += result == -ECANCELED ? 1 : 0;
                whole += result == 4 ? 1 : 0;
                parts += result > 0 && result < 4 ? 1 : 0;
                const auto got =
                    static_cast<std::size_t>(std::max<std::int64_t>(result, 0));
                if (got < 4)
                    REQUIRE(::recv(pair.other.get(), text + got,
                                   static_cast<int>(4 - got),
                                   MSG_WAITALL) == static_cast<int>(4 - got));
                REQUIRE(dstd::StringView(text, 4) == "abcd");
            },
            [&] { return cancelled > 0 && whole + parts > 0; });
        MESSAGE("rounds " << rounds << ", cancelled " << cancelled << ", part "
                          << parts << ", whole " << whole);
        CHECK(cancelled > 0);
        CHECK(whole + parts > 0);
    }
}

TEST_CASE("a cancel keeps the part that a receive has") {
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        Pair pair(listener);
        Backend backend;
        char text[8] = {};
        send_now(pair.one.get(), "abc");
        Receive receive(pair.other.get(), text, 8, MessageFlags::WaitAll);
        receive.submit(backend);
        let_port_run(backend);
        CHECK_FALSE(receive.ends_within(20));
        backend.lease.cancel_pending();
        CHECK(receive.result() == 3);
        CHECK(dstd::StringView(text, 3) == "abc");
    }
}

TEST_CASE("an operation after a cancel fails, until the backend starts again") {
    Backend backend;
    Listener listener(SocketFamily::Ipv4);
    Pair pair(listener);
    char text[8];
    send_now(pair.one.get(), "abc");
    backend.lease.cancel_pending();
    SocketAddress peer;
    peer.size = 7;
    Waited accept(IoOpKind::Accept, listener.socket.get());
    accept.op.address = &peer;
    CHECK(accept.run(backend) == -ECANCELED);
    CHECK(peer.size == 0);
    CHECK(Receive(pair.other.get(), text, 8).run(backend) == -ECANCELED);
    CHECK(Send(pair.other.get(), "x").run(backend) == -ECANCELED);
    // It waits for nobody.
    CHECK(Shutdown(pair.other.get(), ShutdownSide::Send).run(backend) == 0);
    backend.start_again();
    CHECK(Receive(pair.other.get(), text, 8).run(backend) == 3);
}

TEST_CASE("two backends share a socket while one stops") {
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        Pair pair(listener);
        Backend stays;
        char text[4];
        Backend stops;
        Receive ends(pair.other.get(), text, 4);
        ends.submit(stops);
        CHECK_FALSE(ends.ends_within(10));
        Receive goes_on(pair.one.get(), text, 4);
        Receive also(pair.other.get(), text, 4);
        goes_on.submit(stays);
        also.submit(stays);
        CHECK_FALSE(also.ends_within(10));
        stops.lease.cancel_pending();
        CHECK(ends.result() == -ECANCELED);
        stops.stop();
        CHECK_FALSE(goes_on.ends_within(20));
        CHECK_FALSE(also.ends_within(1));
        CHECK(Send(pair.one.get(), "ab").run(stays) == 2);
        CHECK(also.result() == 2);
        CHECK(Send(pair.other.get(), "abc").run(stays) == 3);
        CHECK(goes_on.result() == 3);
    }
}

TEST_CASE("a cancel ends a send that waits, and no other send") {
    for (const SocketFamily family : FAMILIES) {
        for (const IoOpKind kind : {IoOpKind::Send, IoOpKind::Sendv}) {
            CAPTURE(static_cast<int>(family));
            CAPTURE(static_cast<int>(kind));
            Listener listener(family);
            Pair pair(listener);
            const dstd::Vector<char> block(1 << 20, 'y');
            Backend stays;
            Backend stops;
            StuckSend stuck(stops, pair.one.get(), kind);
            Send goes_on(pair.one.get(), {block.data(), block.size()});
            goes_on.submit(stays);
            CHECK_FALSE(goes_on.ends_within(20));
            stops.lease.cancel_pending();
            CHECK(stuck.sending.result() == -ECANCELED);
            CHECK_FALSE(goes_on.ends_within(20));
            std::uint64_t arrived = 0;
            dstd::Thread reader(
                [&] { arrived = count_to_end(pair.other.get()); });
            CHECK(goes_on.result() == static_cast<std::int64_t>(block.size()));
            CHECK(Shutdown(pair.one.get(), ShutdownSide::Send).run(stays) == 0);
            reader.join();
            CHECK(arrived >= stuck.sent + block.size());
        }
    }
}

TEST_CASE("a send to a peer that is gone is an error") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        for (const IoOpKind kind : {IoOpKind::Send, IoOpKind::Sendv}) {
            for (const bool is_reset : {true, false}) {
                CAPTURE(static_cast<int>(family));
                CAPTURE(static_cast<int>(kind));
                CAPTURE(is_reset);
                Listener listener(family);
                Pair pair(listener);
                if (is_reset)
                    reset_connection(pair.other);
                else
                    pair.other.reset();
                char byte = 'x';
                Buffer piece{&byte, 1};
                Waited send(kind, pair.one.get());
                // The first ones can go out before the answer of the peer.
                std::int64_t result = 1;
                for (int i = 0; i < 1000 && result > 0; ++i) {
                    if (kind == IoOpKind::Sendv) {
                        send.op.buffers = &piece;
                        send.op.buffer_count = 1;
                    } else {
                        send.op.buffer = &byte;
                        send.op.length = 1;
                    }
                    result = send.run(backend);
                    ::Sleep(1);
                }
                CAPTURE(result);
                CHECK((result == -ECONNRESET || result == -ECONNABORTED ||
                       result == -EPIPE));
            }
        }
    }
}

TEST_CASE("many threads submit to one port") {
    constexpr int THREADS = 6;
    constexpr int ROUNDS = 2000;
    Listener listener(SocketFamily::Unix);
    Backend backend;
    std::atomic<int> good{0};
    dstd::Vector<dstd::Thread> threads;
    for (int i = 0; i < THREADS; ++i)
        threads.emplace_back([&, i, pair = Pair(listener)] {
            for (int round = 0; round < ROUNDS; ++round) {
                char sent = static_cast<char>(i + round);
                char got = 0;
                Receive receive(pair.other.get(), &got, 1);
                Send send(pair.one.get(), {&sent, 1});
                receive.submit(backend);
                send.submit(backend);
                if (send.result() == 1 && receive.result() == 1 && got == sent)
                    ++good;
            }
        });
    threads.clear();
    CHECK(good.load() == THREADS * ROUNDS);
}

TEST_CASE("a datagram receive ends with a cancel, an interrupt or a shutdown") {
    enum class End { Cancel, Interrupt, Shutdown };
    for (const SocketFamily family : {SocketFamily::Ipv4, SocketFamily::Ipv6}) {
        for (const End end : {End::Cancel, End::Interrupt, End::Shutdown}) {
            CAPTURE(static_cast<int>(family));
            CAPTURE(static_cast<int>(end));
            Backend backend;
            DatagramPair pair(backend, family);
            char text[4];
            Receive receive(pair.other.get(), text, 4);
            receive.submit(backend);
            CHECK_FALSE(receive.ends_within(20));
            switch (end) {
                case End::Cancel:
                    backend.lease.cancel_pending();
                    break;
                case End::Interrupt:
                    interrupt_socket(pair.other.get());
                    break;
                case End::Shutdown:
                    CHECK(Shutdown(pair.other.get(), ShutdownSide::Receive)
                              .run(backend) == 0);
                    break;
            }
            CHECK(receive.result() == (end == End::Cancel ? -ECANCELED : 0));
        }
    }
}

TEST_CASE("a lease is taken once") {
    Backend backend;
    CHECK_FALSE(backend.lease.take(backend.user).has_value());
    backend.start_again();
    CHECK(Shutdown(dstd::INVALID_SOCKET_HANDLE, ShutdownSide::Send)
              .run(backend) == -EBADF);
}

TEST_CASE("a cancel leaves a receive outside the runtime alone") {
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        Pair pair(listener);
        Backend backend;
        char bytes[4];
        Receive outside(pair.other.get(), bytes, 3, MessageFlags::WaitAll);
        std::int64_t result = -1;
        const auto wait_for_unread = [&](u_long wanted) {
            u_long unread = 0;
            do {
                ::SwitchToThread();
                REQUIRE(::ioctlsocket(pair.other.get(), FIONREAD, &unread) ==
                        0);
            } while (unread != wanted);
        };
        send_now(pair.one.get(), "a");
        wait_for_unread(1);
        dstd::Thread waits([&] { result = run_socket_op(outside.op); });
        wait_for_unread(0);
        ::Sleep(20);
        Receive ends(pair.other.get(), bytes + 3, 1);
        ends.submit(backend);
        CHECK_FALSE(ends.ends_within(20));
        backend.lease.cancel_pending();
        CHECK(ends.result() == -ECANCELED);
        ::Sleep(20);
        send_now(pair.one.get(), "bc");
        waits.join();
        CHECK(result == 3);
        CHECK(dstd::StringView(bytes, 3) == "abc");
    }
}

TEST_CASE("the last lease ends while a new one starts") {
    Listener listener(SocketFamily::Ipv4);
    Pair pair(listener);
    const dstd::NativeSocket ends[2] = {pair.one.get(), pair.other.get()};
    std::atomic<bool> is_over{false};
    std::atomic<int> rounds[2] = {};
    dstd::Vector<dstd::Thread> threads;
    std::atomic<int> wrong{0};
    for (int i = 0; i < 2; ++i)
        threads.emplace_back([&, i] {
            while (!is_over.load()) {
                Backend backend;
                char byte = 0;
                Receive receive(ends[i], &byte, 1);
                receive.submit(backend);
                backend.lease.cancel_pending();
                if (receive.result() != -ECANCELED) ++wrong;
                ++rounds[i];
            }
        });
    ::Sleep(static_cast<DWORD>(LOOP_NS / 1000000));
    is_over.store(true);
    threads.clear();
    MESSAGE("rounds " << rounds[0].load() << " and " << rounds[1].load());
    CHECK(rounds[0].load() > 0);
    CHECK(rounds[1].load() > 0);
    CHECK(wrong.load() == 0);
}

TEST_CASE("a callback submits the next operation") {
    Listener listener(SocketFamily::Ipv4);
    Pair pair(listener);
    // Each end sends back what it got.
    struct Echo {
        PortLease* lease;
        int left;
        char byte = 'x';
        std::atomic<bool> is_done{false};
        bool is_wrong = false;
    };
    const auto next = [](IoOp& op) noexcept {
        auto& echo = *static_cast<Echo*>(op.context);
        if (op.result != 1) echo.is_wrong = true;
        if (echo.left-- == 0 || echo.is_wrong) {
            echo.is_done.store(true);
            return;
        }
        op.kind = op.kind == IoOpKind::Recv ? IoOpKind::Send : IoOpKind::Recv;
        op.buffer = &echo.byte;
        op.length = 1;
        echo.lease->submit(op);
    };
    constexpr int STEPS = 20001;
    IoOp ops[2];
    Echo echoes[2] = {{nullptr, STEPS}, {nullptr, STEPS}};
    // After them, so that it stops before they go.
    Backend backend;
    for (int i = 0; i < 2; ++i) {
        echoes[i].lease = &backend.lease;
        ops[i].kind = IoOpKind::Recv;
        ops[i].socket = i == 0 ? pair.one.get() : pair.other.get();
        ops[i].buffer = &echoes[i].byte;
        ops[i].length = 1;
        ops[i].context = &echoes[i];
        ops[i].complete = next;
        backend.lease.submit(ops[i]);
    }
    send_now(pair.one.get(), "x");
    const std::uint64_t start = dstd::steady_now_ns();
    while (!(echoes[0].is_done.load() && echoes[1].is_done.load()) &&
           dstd::steady_now_ns() - start < 20 * SECOND_NS)
        ::Sleep(1);
    for (const Echo& echo : echoes) {
        CHECK(echo.is_done.load());
        CHECK_FALSE(echo.is_wrong);
    }
    interrupt_socket(pair.one.get());
    interrupt_socket(pair.other.get());
}

TEST_CASE("work that a callback starts is always counted") {
    Listener listener(SocketFamily::Ipv4);
    Pair pair(listener);
    struct Chain {
        PortLease* lease;
        std::atomic<int> left{200000};
    } chain{nullptr};
    // It waits for nobody, so the chain is fast.
    IoOp op;
    Backend backend;
    chain.lease = &backend.lease;
    op.kind = IoOpKind::Shutdown;
    op.side = ShutdownSide::Send;
    op.socket = pair.one.get();
    op.context = &chain;
    op.complete = [](IoOp& ended) noexcept {
        auto& own = *static_cast<Chain*>(ended.context);
        if (own.left.fetch_sub(1) > 1) own.lease->submit(ended);
    };
    backend.lease.submit(op);
    int missed = 0;
    for (;;) {
        const std::size_t count = backend.in_flight.load();
        if (chain.left.load() == 0) break;
        if (count == 0) ++missed;
    }
    CHECK(missed == 0);
}

TEST_CASE("an interrupt meets an accept or a receive that starts") {
    for (const SocketFamily family : {SocketFamily::Ipv4, SocketFamily::Unix}) {
        for (const bool on_port : {true, false}) {
            CAPTURE(static_cast<int>(family));
            CAPTURE(on_port);
            Backend backend;
            Backend* const where = on_port ? &backend : nullptr;
            const int rounds = repeat_for(
                LOOP_NS / 2,
                [&](std::uint64_t delay) {
                    Listener listener(family);
                    Pair pair(listener);
                    char text[4];
                    Receive receive(pair.other.get(), text, 4);
                    REQUIRE(meet_interrupt(where, pair.other.get(), receive,
                                           delay) == 0);
                    REQUIRE(run_on(where, receive) == 0);
                    Send send(pair.other.get(), "x");
                    REQUIRE(run_on(where, send) == -EPIPE);
                    Waited accept(IoOpKind::Accept, listener.socket.get());
                    accept.op.address = nullptr;
                    REQUIRE(meet_interrupt(where, listener.socket.get(), accept,
                                           delay) == -EINVAL);
                    REQUIRE(run_on(where, accept) == -EINVAL);
                    // A close without it holds a port of the system for
                    // minutes, and this loop would take them all.
                    reset_connection(pair.one);
                    reset_connection(pair.other);
                },
                [] { return true; });
            MESSAGE("rounds " << rounds);
            CHECK(rounds > 0);
        }
    }
}

TEST_CASE("a receive that starts while the peer goes sees the end") {
    Backend backend;
    for (Backend* const where : {&backend, static_cast<Backend*>(nullptr)}) {
        for (const SocketFamily family : FAMILIES) {
            for (const bool closes : {false, true}) {
                CAPTURE(where != nullptr);
                CAPTURE(static_cast<int>(family));
                CAPTURE(closes);
                Listener listener(family);
                const int rounds = repeat_for(
                    LOOP_NS / 8,
                    [&](std::uint64_t delay) {
                        Pair pair(listener);
                        std::atomic<bool> is_ready{false};
                        std::atomic<bool> go{false};
                        dstd::Thread peer([&] {
                            is_ready.store(true);
                            while (!go.load()) ::YieldProcessor();
                            pause_for(delay / 4);
                            if (closes)
                                pair.other.reset();
                            else
                                (void)::shutdown(pair.other.get(), SD_SEND);
                        });
                        while (!is_ready.load()) ::SwitchToThread();
                        char byte;
                        Receive receive(pair.one.get(), &byte, 1);
                        go.store(true);
                        const std::int64_t result = run_on(where, receive);
                        peer.join();
                        REQUIRE(result == 0);
                        reset_connection(pair.one);
                    },
                    [] { return true; });
                MESSAGE("rounds " << rounds);
                CHECK(rounds > 0);
            }
        }
    }
}

TEST_CASE("bytes that wait come after an interrupt, and then the end") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        Pair pair(listener);
        char text[8] = {};
        send_now(pair.one.get(), "abcde");
        ::Sleep(10);
        interrupt_socket(pair.other.get());
        CHECK(Receive(pair.other.get(), text, 2).run(backend) == 2);
        CHECK(run_outside(Receive(pair.other.get(), text, 2)) == 2);
        CHECK(Receive(pair.other.get(), text, 8, MessageFlags::WaitAll)
                  .run(backend) == 1);
        CHECK(Receive(pair.other.get(), text, 8).run(backend) == 0);
        CHECK(run_outside(Receive(pair.other.get(), text, 8)) == 0);
        CHECK(Send(pair.other.get(), "x").run(backend) == -EPIPE);
        CHECK(count_to_end(pair.one.get()) == 0);
    }
}

TEST_CASE("the socket of an accept takes no mark from its listener") {
    REQUIRE(start_winsock() == 0);
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        Waited accept(IoOpKind::Accept, listener.socket.get());
        accept.op.address = nullptr;
        SendPieces pieces;
        const HANDLE event = ::CreateEventW(nullptr, TRUE, FALSE, nullptr);
        const auto own = reinterpret_cast<dstd::NativeHandle>(event);
        REQUIRE(start_socket_op(accept.op, pieces, own));
        const dstd::ScopedSocket client = listener.connect();
        REQUIRE(::WaitForSingleObject(event, 60000) == WAIT_OBJECT_0);
        interrupt_socket(listener.socket.get());
        REQUIRE(end_socket_op(accept.op, 0, true, own));
        REQUIRE(accept.op.result == 0);
        const dstd::ScopedSocket server(accept.op.accepted);
        dstd::Thread sender([&] {
            ::Sleep(20);
            send_now(client.get(), "a");
        });
        char byte;
        CHECK(run_outside(Receive(server.get(), &byte, 1)) == 1);
        sender.join();
        ::CloseHandle(event);
    }
}

TEST_CASE("a shutdown ends its side while a send runs") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        for (const ShutdownSide side :
             {ShutdownSide::Receive, ShutdownSide::Send, ShutdownSide::Both}) {
            CAPTURE(static_cast<int>(family));
            CAPTURE(static_cast<int>(side));
            Listener listener(family);
            Pair pair(listener);
            char byte;
            Receive receive(pair.one.get(), &byte, 1);
            receive.submit(backend);
            StuckSend stuck(backend, pair.one.get());
            CHECK(Shutdown(pair.one.get(), side).run(backend) == 0);
            if (side == ShutdownSide::Send) {
                CHECK_FALSE(receive.ends_within(20));
            } else {
                CHECK(receive.result() == 0);
            }
            if (side == ShutdownSide::Both) {
                CHECK(stuck.sending.result() == -EPIPE);
                CHECK(count_to_end(pair.other.get()) >= stuck.sent);
                continue;
            }
            CHECK_FALSE(stuck.sending.ends_within(20));
            // The bytes that come now do not reset the connection.
            send_now(pair.other.get(), "x");
            std::uint64_t arrived = 0;
            dstd::Thread reader(
                [&] { arrived = count_to_end(pair.other.get()); });
            CHECK(stuck.sending.result() ==
                  static_cast<std::int64_t>(stuck.block.size()));
            if (side == ShutdownSide::Receive) {
                CHECK(receive.run(backend) == 0);
                CHECK(Send(pair.one.get(), "x").run(backend) == 1);
                CHECK(
                    Shutdown(pair.one.get(), ShutdownSide::Send).run(backend) ==
                    0);
                stuck.sent += 1;
            } else {
                CHECK(receive.result() == 1);
                CHECK(Send(pair.one.get(), "x").run(backend) == -EPIPE);
            }
            reader.join();
            CHECK(arrived == stuck.sent + stuck.block.size());
        }
    }
}

TEST_CASE("a receive shutdown ends receives on both sides of the runtime") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        for (const bool receives_on_port : {true, false}) {
            for (const bool shuts_on_port : {true, false}) {
                CAPTURE(receives_on_port);
                CAPTURE(shuts_on_port);
                Pair pair(listener);
                Pair unharmed(listener);
                char bytes[3];
                Receive other(unharmed.one.get(), &bytes[0], 1);
                other.submit(backend);
                Receive receive(pair.one.get(), &bytes[1], 1);
                std::atomic<std::int64_t> result{-1};
                dstd::Thread outside;
                if (receives_on_port) {
                    receive.submit(backend);
                } else {
                    outside = dstd::Thread(
                        [&] { result.store(run_socket_op(receive.op)); });
                }
                ::Sleep(20);
                Shutdown shut(pair.one.get(), ShutdownSide::Receive);
                if (shuts_on_port) {
                    CHECK(shut.run(backend) == 0);
                } else {
                    CHECK(run_socket_op(shut.op) == 0);
                    end_shut_receives();
                }
                if (receives_on_port) {
                    CHECK(receive.result() == 0);
                } else {
                    outside.join();
                    CHECK(result.load() == 0);
                }
                CHECK_FALSE(other.ends_within(5));
                send_now(unharmed.other.get(), "x");
                CHECK(other.result() == 1);
            }
        }
    }
}

TEST_CASE("an interrupt leaves the receives over") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        Listener listener(family);
        Pair pair(listener);
        char text[4];
        send_now(pair.one.get(), "abc");
        ::Sleep(10);
        CHECK(Shutdown(pair.other.get(), ShutdownSide::Receive).run(backend) ==
              0);
        CHECK(Receive(pair.other.get(), text, 4).run(backend) == 0);
        interrupt_socket(pair.other.get());
        CHECK(Receive(pair.other.get(), text, 4).run(backend) == 0);
        CHECK(run_outside(Receive(pair.other.get(), text, 4)) == 0);
    }
}

TEST_CASE("a listener closes after an interrupt ended its accept") {
    Backend backend;
    for (const SocketFamily family : FAMILIES) {
        CAPTURE(static_cast<int>(family));
        for (int round = 0; round < 50; ++round) {
            Listener listener(family);
            SocketAddress peer;
            Waited accept(IoOpKind::Accept, listener.socket.get());
            accept.op.address = &peer;
            accept.submit(backend);
            if (round % 2 == 0) ::Sleep(1);
            interrupt_socket(listener.socket.get());
            CHECK(accept.result() == -EINVAL);
            listener.socket.reset();
            CHECK(peer.size == 0);
        }
    }
}

TEST_CASE("no socket and no handle stays behind") {
    const auto round = [] {
        for (const SocketFamily family : FAMILIES) {
            Backend backend;
            Listener listener(family);
            Waited accept(IoOpKind::Accept, listener.socket.get());
            accept.op.address = nullptr;
            accept.submit(backend);
            dstd::ScopedSocket client = new_socket(family);
            Waited connect(IoOpKind::Connect, client.get());
            connect.op.address = &listener.address;
            REQUIRE(connect.run(backend) == 0);
            REQUIRE(accept.result() == 0);
            const dstd::ScopedSocket server(accept.op.accepted);
            char byte;
            CHECK(run_outside(Send(client.get(), "x")) == 1);
            CHECK(run_outside(Receive(server.get(), &byte, 1)) == 1);
            // One accept ends with a cancel and one with an interrupt.
            accept.submit(backend);
            backend.lease.cancel_pending();
            CHECK(accept.result() == -ECANCELED);
            backend.start_again();
            accept.submit(backend);
            interrupt_socket(listener.socket.get());
            CHECK(accept.result() == -EINVAL);
        }
    };
    for (int i = 0; i < 5; ++i) round();
    const DWORD before = handle_count();
    for (int i = 0; i < 100; ++i) round();
    const DWORD after = handle_count();
    MESSAGE("handles before " << before << ", after " << after);
    // The system keeps a few of its own, but not one for each round.
    CHECK(after <= before + 10);
}
