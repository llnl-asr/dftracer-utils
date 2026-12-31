// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/queue.h>
#include <dftracer/utils/dstd/random.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/io_backend.h>
#include <dftracer/utils/runtime/io/io_backend_factory.h>
#include <dftracer/utils/runtime/io/make_op.h>
#include <dftracer/utils/runtime/io/socket.h>
#include <dftracer/utils/runtime/io/socket_calls_windows.h>
#include <doctest/doctest.h>
#include <winsock2.h>
#include <ws2tcpip.h>

// After winsock2.h, whose types it uses.
#include <afunix.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::runtime;

namespace {

/// Runs one task on the calling thread, as a worker of a runtime does.
class OneWorker final : public coro::Executor {
   public:
    OneWorker() {
        auto made = io::make_io_backend();
        REQUIRE(made.has_value());
        backend_ = std::move(*made);
        REQUIRE(backend_->start().has_value());
        backend_->attach_thread();
        io::set_current_backend(this, backend_.get());
    }
    ~OneWorker() override {
        while (backend_->in_flight() != 0) ::Sleep(1);
        io::set_current_backend(nullptr, nullptr);
        backend_->detach_thread();
        backend_->stop();
    }

    void post(std::coroutine_handle<> handle) noexcept override {
        const std::lock_guard<std::mutex> lock(mutex_);
        ready_.push(handle);
        is_ready_.notify_one();
    }

    bool drive_until(dstd::FunctionRef<bool()> done) override {
        while (!done()) {
            backend_->flush();
            (void)backend_->poll();
            std::coroutine_handle<> next;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                if (!is_ready_.wait_for(lock, std::chrono::milliseconds(1),
                                        [&] { return !ready_.empty(); }))
                    continue;
                next = ready_.front();
                ready_.pop();
            }
            coro::resume_on(*this, next);
        }
        return true;
    }

   private:
    dstd::UniquePtr<io::IoBackend> backend_;
    std::mutex mutex_;
    std::condition_variable is_ready_;
    dstd::Queue<std::coroutine_handle<>> ready_;
};

template <class T>
T run(coro::CoroTask<T> task) {
    OneWorker worker;
    const coro::CurrentScope bind{worker};
    auto result = task.get();
    REQUIRE(result.has_value());
    return std::move(*result);
}

/// With no executor each call runs in place.
template <class T>
T run_in_place(coro::CoroTask<T> task) {
    OneWorker worker;
    io::set_current_backend(nullptr, nullptr);
    const coro::CurrentScope bind{worker};
    auto result = task.get();
    REQUIRE(result.has_value());
    return std::move(*result);
}

dstd::ScopedSocket listen_here() {
    auto listener = io::listen_tcp("127.0.0.1", 0);
    REQUIRE(listener.has_value());
    return std::move(*listener);
}

std::uint16_t port_of(dstd::NativeSocket socket) {
    sockaddr_in name{};
    int size = sizeof(name);
    REQUIRE(::getsockname(socket, reinterpret_cast<sockaddr*>(&name), &size) ==
            0);
    return ::ntohs(name.sin_port);
}

sockaddr_in local_name(std::uint16_t port) {
    sockaddr_in name{};
    name.sin_family = AF_INET;
    name.sin_port = ::htons(port);
    name.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
    return name;
}

dstd::ScopedSocket connect_to(std::uint16_t port) {
    dstd::ScopedSocket client(::socket(AF_INET, SOCK_STREAM, 0));
    const sockaddr_in name = local_name(port);
    REQUIRE(::connect(client.get(), reinterpret_cast<const sockaddr*>(&name),
                      sizeof(name)) == 0);
    return client;
}

/// Two ends of one connection, of the family that a listener here has or of
/// AF_UNIX.
struct Pair {
    dstd::ScopedSocket one;
    dstd::ScopedSocket other;

    explicit Pair(int family) {
        // It starts Winsock.
        const dstd::ScopedSocket listener = listen_here();
        if (family == AF_INET) {
            one = connect_to(port_of(listener.get()));
            other.reset(::accept(listener.get(), nullptr, nullptr));
        } else {
            sockaddr_un name{};
            name.sun_family = AF_UNIX;
            char folder[MAX_PATH] = {};
            REQUIRE(::GetTempPathA(sizeof(folder), folder) != 0);
            const auto path =
                dstd::fmt<"{}dftu-{:016x}.s">(folder, dstd::unique_bits());
            REQUIRE(path.size() < sizeof(name.sun_path));
            std::memcpy(name.sun_path, path.data(), path.size());
            const auto* address = reinterpret_cast<const sockaddr*>(&name);
            const dstd::ScopedSocket local(::socket(AF_UNIX, SOCK_STREAM, 0));
            REQUIRE(::bind(local.get(), address, sizeof(name)) == 0);
            REQUIRE(::listen(local.get(), 1) == 0);
            one.reset(::socket(AF_UNIX, SOCK_STREAM, 0));
            REQUIRE(::connect(one.get(), address, sizeof(name)) == 0);
            other.reset(::accept(local.get(), nullptr, nullptr));
            ::DeleteFileA(path.c_str());
        }
        REQUIRE(other.valid());
    }
};

constexpr int FAMILIES[] = {AF_INET, AF_UNIX};

// The end of the peer comes a little later than the call that made it.
bool closes_soon(dstd::NativeSocket socket) {
    const std::uint64_t start = dstd::steady_now_ns();
    while (!io::peer_has_closed(socket))
        if (dstd::steady_now_ns() - start > 60000000000) return false;
    return true;
}

dstd::String read_to_end(dstd::NativeSocket socket) {
    dstd::String out;
    char buffer[8192];
    int got = 0;
    while ((got = ::recv(socket, buffer, sizeof(buffer), 0)) > 0)
        out.append(buffer, static_cast<std::size_t>(got));
    return out;
}

coro::CoroTask<bool> accept_fails(dstd::NativeSocket listener,
                                  std::atomic<bool>* is_waiting) {
    is_waiting->store(true);
    auto connection = co_await io::accept_connection(listener);
    co_return !connection.has_value();
}

coro::CoroTask<std::int64_t> receive_one(dstd::NativeSocket socket,
                                         std::atomic<bool>* is_waiting) {
    is_waiting->store(true);
    char byte[1];
    auto got = co_await io::receive(socket, byte);
    co_return got ? static_cast<std::int64_t>(*got) : -1;
}

coro::CoroTask<bool> sends(dstd::NativeSocket socket,
                           dstd::Span<const dstd::StringView> pieces,
                           int times) {
    for (int i = 0; i < times; ++i) {
        auto sent = co_await io::send_all(socket, pieces);
        if (!sent) co_return false;
    }
    co_return true;
}

coro::CoroTask<dstd::String> serve_one(
    dstd::NativeSocket listener, dstd::Span<const dstd::StringView> answer) {
    auto connection = co_await io::accept_connection(listener);
    if (!connection) co_return "no connection";
    dstd::String request;
    char buffer[3];
    for (;;) {
        auto got = co_await io::receive(connection->get(), buffer);
        if (!got) co_return "no bytes";
        if (*got == 0) break;
        request.append(buffer, *got);
    }
    auto sent = co_await io::send_all(connection->get(), answer);
    if (!sent) co_return "not sent";
    co_return request;
}

}  // namespace

TEST_CASE("a listener names a wrong address and a taken port") {
    for (const dstd::StringView address :
         {dstd::StringView("localhost"), dstd::StringView("0.0.0.0\0x", 9)}) {
        const auto wrong = io::listen_tcp(address, 0);
        REQUIRE_FALSE(wrong.has_value());
        CHECK(wrong.error().is(dstd::Condition::InvalidArgument));
    }
    const auto first = listen_here();
    const auto second = io::listen_tcp("127.0.0.1", port_of(first.get()));
    REQUIRE_FALSE(second.has_value());
    CHECK(second.error().message().find("127.0.0.1") != dstd::StringView::npos);
}

TEST_CASE("an empty address listens on every one") {
    for (const char* address : {"", "0.0.0.0"}) {
        const auto listener = io::listen_tcp(address, 0);
        REQUIRE(listener.has_value());
        CHECK(connect_to(port_of(listener->get())).valid());
    }
}

TEST_CASE("no other socket takes the port of a listener") {
    const auto listener = listen_here();
    const dstd::ScopedSocket thief(::socket(AF_INET, SOCK_STREAM, 0));
    const BOOL on = TRUE;
    REQUIRE(::setsockopt(thief.get(), SOL_SOCKET, SO_REUSEADDR,
                         reinterpret_cast<const char*>(&on), sizeof(on)) == 0);
    const sockaddr_in name = local_name(port_of(listener.get()));
    CHECK(::bind(thief.get(), reinterpret_cast<const sockaddr*>(&name),
                 sizeof(name)) != 0);
}

TEST_CASE("a listener takes its port again after a connection") {
    auto listener = listen_here();
    const std::uint16_t port = port_of(listener.get());
    auto client = connect_to(port);
    dstd::ScopedSocket served(::accept(listener.get(), nullptr, nullptr));
    REQUIRE(served.valid());
    // This side closes first, so its end stays in the system for a while.
    served.reset();
    client.reset();
    listener.reset();
    CHECK(io::listen_tcp("127.0.0.1", port).has_value());
}

TEST_CASE("an interrupt alone ends an accept") {
    for (const bool has_backend : {true, false}) {
        CAPTURE(has_backend);
        const auto listener = listen_here();
        std::atomic<bool> is_waiting{false};
        dstd::Thread stopper([&] {
            while (!is_waiting.load()) ::Sleep(1);
            ::Sleep(50);
            io::interrupt(listener.get());
        });
        auto task = accept_fails(listener.get(), &is_waiting);
        CHECK((has_backend ? run(std::move(task))
                           : run_in_place(std::move(task))));
        stopper.join();
    }
}

TEST_CASE("an interrupt ends a receive that waits, and the socket stays open") {
    for (const int family : FAMILIES) {
        for (const bool has_backend : {true, false}) {
            CAPTURE(family);
            CAPTURE(has_backend);
            const Pair pair(family);
            std::atomic<bool> is_waiting{false};
            dstd::Thread stopper([&] {
                while (!is_waiting.load()) ::Sleep(1);
                ::Sleep(50);
                io::interrupt(pair.one.get());
            });
            auto task = receive_one(pair.one.get(), &is_waiting);
            CHECK((has_backend ? run(std::move(task))
                               : run_in_place(std::move(task))) == 0);
            stopper.join();
            int kind = 0;
            int size = sizeof(kind);
            CHECK(::getsockopt(pair.one.get(), SOL_SOCKET, SO_TYPE,
                               reinterpret_cast<char*>(&kind), &size) == 0);
            CHECK(closes_soon(pair.other.get()));
        }
    }
}

TEST_CASE("a connection gets every byte in both directions") {
    const auto listener = listen_here();
    // More pieces than one system call takes, and more bytes than the socket
    // buffers hold, so a send stops in the middle of a piece.
    dstd::Vector<dstd::String> texts;
    dstd::Vector<dstd::StringView> pieces;
    dstd::String all;
    for (int i = 0; i < 5000; ++i) {
        texts.push_back(dstd::to_string(i) +
                        dstd::String(static_cast<std::size_t>(i % 3000), 'x'));
        all += texts.back();
    }
    for (const auto& text : texts) {
        pieces.push_back(text);
        pieces.push_back("");
    }
    dstd::String answer;
    dstd::Thread client([&, port = port_of(listener.get())] {
        const auto socket = connect_to(port);
        (void)::send(socket.get(), "hello", 5, 0);
        ::shutdown(socket.get(), SD_SEND);
        answer = read_to_end(socket.get());
    });
    CHECK(run(serve_one(listener.get(), pieces)) == "hello");
    client.join();
    CHECK(answer.size() == all.size());
    CHECK((answer == all));
}

TEST_CASE("a send to a closed peer is an error") {
    for (const int family : FAMILIES) {
        CAPTURE(family);
        Pair pair(family);
        pair.other.reset();
        const dstd::StringView nothing[] = {""};
        CHECK(run(sends(pair.one.get(), nothing, 1)));
        const dstd::String text(1 << 16, 'x');
        const dstd::StringView piece[] = {text};
        CHECK_FALSE(run(sends(pair.one.get(), piece, 1000)));
    }
}

TEST_CASE("a probe sees that the peer left and takes no bytes") {
    for (const int family : FAMILIES) {
        CAPTURE(family);
        Pair pair(family);
        CHECK_FALSE(io::peer_has_closed(pair.one.get()));
        REQUIRE(::send(pair.other.get(), "x", 1, 0) == 1);
        CHECK_FALSE(io::peer_has_closed(pair.one.get()));
        pair.other.reset();
        ::Sleep(50);
        // The byte that the peer sent before is still there.
        CHECK_FALSE(io::peer_has_closed(pair.one.get()));
        char byte = 0;
        CHECK(::recv(pair.one.get(), &byte, 1, 0) == 1);
        CHECK(byte == 'x');
        CHECK(closes_soon(pair.one.get()));
    }
}

TEST_CASE("a probe sees a reset") {
    Pair pair(AF_INET);
    const linger now{1, 0};
    REQUIRE(::setsockopt(pair.other.get(), SOL_SOCKET, SO_LINGER,
                         reinterpret_cast<const char*>(&now),
                         sizeof(now)) == 0);
    pair.other.reset();
    CHECK(closes_soon(pair.one.get()));
}

TEST_CASE("only the text of an IPv4 address is one") {
    for (const dstd::StringView good :
         {dstd::StringView("127.0.0.1"), dstd::StringView("255.255.255.255")})
        CHECK(io::is_ipv4_address(good));
    for (const dstd::StringView bad :
         {dstd::StringView(""), dstd::StringView("localhost"),
          dstd::StringView("256.0.0.1"), dstd::StringView("1.2.3"),
          dstd::StringView("::1"), dstd::StringView("127.0.0.1\0", 10),
          dstd::StringView("127.0.0.1.127.0.0.1")})
        CHECK_FALSE(io::is_ipv4_address(bad));
}

TEST_CASE("the names of the machine hold the host name and its first part") {
    REQUIRE(io::start_winsock() == 0);
    const auto names = io::machine_names(false);
    REQUIRE(names.size() == 2);
    // gethostname() may give a NetBIOS name, which is cut to 15 characters.
    wchar_t host[256];
    DWORD size = 256;
    REQUIRE(::GetComputerNameExW(ComputerNamePhysicalDnsHostname, host, &size));
    CHECK(names[1] == dstd::internal::narrow(host, size));
    CHECK(names[1] == names[0].substr(0, names[0].find('.')));
    // The resolver may know no third name.
    CHECK(io::machine_names(true).size() >= 2);
}
