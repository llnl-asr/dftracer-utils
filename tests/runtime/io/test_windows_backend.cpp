// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/random.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/thread_probe.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/io_backend_factory.h>
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>
#include <dftracer/utils/runtime/io/windows_backend.h>
#include <doctest/doctest.h>
#include <winsock2.h>
#include <ws2tcpip.h>

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iterator>
#include <memory>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::runtime::io;
using dstd::internal::from_system;
using dstd::internal::to_system;

namespace {

constexpr std::uint64_t MS_NS = 1000000;
constexpr std::uint64_t WAIT_LIMIT_NS = 60000 * MS_NS;
constexpr std::size_t POOL_SIZE = 4;
// A number that the system gives to no handle here.
constexpr dstd::NativeHandle NO_HANDLE = 0x0ffffff0;

void pause_for(std::uint64_t ns) {
    const std::uint64_t start = dstd::steady_now_ns();
    while (dstd::steady_now_ns() - start < ns) ::YieldProcessor();
}

struct Pending {
    IoOp op;
    std::atomic<bool> is_done{false};

    Pending() = default;
    explicit Pending(IoOpKind kind) { op.kind = kind; }
    Pending(IoOpKind kind, dstd::NativeHandle handle, void* buffer = nullptr,
            std::size_t size = 0, std::int64_t offset = 0) {
        op.kind = kind;
        op.handle = handle;
        op.buffer = buffer;
        op.length = size;
        op.offset = offset;
    }
    Pending(const Pending&) = delete;
    Pending& operator=(const Pending&) = delete;

    void submit(IoBackend& backend) {
        is_done.store(false);
        op.context = this;
        op.complete = [](IoOp& ended) noexcept {
            static_cast<Pending*>(ended.context)->is_done.store(true);
        };
        backend.submit(op);
        backend.flush();
    }

    bool ends_within(std::uint64_t ns) const {
        const std::uint64_t start = dstd::steady_now_ns();
        while (!is_done.load()) {
            if (dstd::steady_now_ns() - start > ns) return false;
            ::SwitchToThread();
        }
        return true;
    }

    // From a thread that runs no completions itself.
    std::int64_t result() const {
        REQUIRE(ends_within(WAIT_LIMIT_NS));
        return op.result;
    }
};

dstd::UniquePtr<IoBackend> start_backend(IoBackendType type,
                                         std::size_t pool_size = POOL_SIZE) {
    auto made = make_windows_backend(type, WorkerRings::is_available(),
                                     pool_size, 0, IoPoolOptions{});
    REQUIRE(made.has_value());
    REQUIRE((*made)->start().has_value());
    return std::move(*made);
}

/// Runs operations as the thread of one executor would, or as another thread.
class Host {
   public:
    enum class Thread : std::uint8_t { Worker, Other };

    Host(IoBackendType type, Thread thread)
        : backend_(start_backend(type)), thread_(thread) {
        attach();
    }
    ~Host() {
        const std::uint64_t start = dstd::steady_now_ns();
        while (backend_->in_flight() != 0 &&
               dstd::steady_now_ns() - start < WAIT_LIMIT_NS)
            turn();
        CHECK(backend_->in_flight() == 0);
        if (thread_ == Thread::Worker) backend_->detach_thread();
        backend_->stop();
    }
    Host(const Host&) = delete;
    Host& operator=(const Host&) = delete;

    IoBackend& backend() { return *backend_; }
    bool has_ring() const {
        return thread_ == Thread::Worker && backend_->name() == "io_ring";
    }

    void attach() {
        if (thread_ == Thread::Worker) backend_->attach_thread();
    }

    std::int64_t wait(const Pending& pending) {
        const std::uint64_t start = dstd::steady_now_ns();
        while (!pending.is_done.load()) {
            if (dstd::steady_now_ns() - start > WAIT_LIMIT_NS)
                FAIL("an operation did not end");
            turn();
        }
        return pending.op.result;
    }

    std::int64_t run(Pending& pending) {
        pending.submit(*backend_);
        return wait(pending);
    }
    std::int64_t run(Pending&& pending) { return run(pending); }

    void turn() {
        if (thread_ == Thread::Other) {
            ::SwitchToThread();
            return;
        }
        backend_->flush();
        if (backend_->poll() != 0) return;
        if (void* token = backend_->prepare_park()) {
            backend_->park(token, 1);
            backend_->finish_park(token);
        }
    }

   private:
    dstd::UniquePtr<IoBackend> backend_;
    Thread thread_;
};

template <class Check>
void on_each_host(Check check) {
    for (const IoBackendType type :
         {IoBackendType::IoRing, IoBackendType::Iocp}) {
        if (type == IoBackendType::IoRing && !WorkerRings::is_available()) {
            MESSAGE("this Windows has no I/O ring that writes");
            continue;
        }
        for (const auto thread : {Host::Thread::Worker, Host::Thread::Other}) {
            Host host(type, thread);
            const dstd::String name = host.backend().name();
            INFO("backend ", name.c_str());
            CAPTURE(static_cast<int>(thread));
            check(host);
        }
    }
}

class Folder {
   public:
    Folder()
        : path_(dstd::fs::temp_directory() /
                dstd::fmt<"dftu-backend-{:016x}">(dstd::unique_bits())) {
        REQUIRE(dstd::fs::create_directory(path_).has_value());
    }
    ~Folder() { dstd::fs::remove_all(path_).discard(); }
    Folder(const Folder&) = delete;
    Folder& operator=(const Folder&) = delete;

    dstd::String join(dstd::StringView name) const {
        return dstd::String((path_ / name).str());
    }

   private:
    dstd::Path path_;
};

Pending& name_file(Pending& pending, dstd::CStringView path) {
    pending.op.path = path.c_str();
    return pending;
}

std::int64_t run_path(Host& host, IoOpKind kind, dstd::CStringView path) {
    Pending pending(kind);
    return host.run(name_file(pending, path));
}

std::int64_t run_rename(Host& host, dstd::CStringView from,
                        dstd::CStringView to) {
    Pending pending(IoOpKind::Rename);
    pending.op.path2 = to.c_str();
    return host.run(name_file(pending, from));
}

struct Opened {
    std::int64_t result;
    dstd::File file;
};

Opened open_file(Host& host, dstd::CStringView path,
                 dstd::OpenOptions options) {
    Pending pending(IoOpKind::Open);
    std::construct_at(&pending.op.open, options);
    const std::int64_t result = host.run(name_file(pending, path));
    if (result != 0) return {result, {}};
    return {0, dstd::File::from_native_handle(pending.op.handle)};
}

dstd::File make_file(Host& host, dstd::CStringView path, dstd::StringView text,
                     dstd::Access access = dstd::Access::ReadWrite) {
    {
        const Opened made = open_file(
            host, path, {dstd::Access::Write, dstd::Creation::AlwaysNew});
        REQUIRE(made.result == 0);
        REQUIRE(host.run({IoOpKind::Pwrite, made.file.native_handle(),
                          const_cast<char*>(text.data()), text.size()}) ==
                static_cast<std::int64_t>(text.size()));
    }
    Opened again = open_file(host, path, {access});
    REQUIRE(again.result == 0);
    return std::move(again.file);
}

dstd::String text_of(Host& host, dstd::CStringView path) {
    const Opened opened = open_file(host, path, {});
    if (opened.result != 0) return "<missing>";
    char room[256];
    const std::int64_t got = host.run(
        {IoOpKind::Pread, opened.file.native_handle(), room, sizeof(room)});
    REQUIRE(got >= 0);
    return {room, static_cast<std::size_t>(got)};
}

enum class PipeKind : std::uint8_t { Synchronous, Overlapped };
constexpr PipeKind PIPE_KINDS[] = {PipeKind::Synchronous, PipeKind::Overlapped};

dstd::File own(HANDLE handle) {
    REQUIRE(handle != INVALID_HANDLE_VALUE);
    return dstd::File::from_native_handle(from_system(handle));
}

struct Pipe {
    dstd::File reader;
    dstd::File writer;

    explicit Pipe(PipeKind kind) {
        const DWORD flag =
            kind == PipeKind::Overlapped ? FILE_FLAG_OVERLAPPED : 0;
        const auto name =
            dstd::fmt<"\\\\.\\pipe\\dftu-{:016x}">(dstd::unique_bits());
        reader =
            own(::CreateNamedPipeA(name.c_str(), PIPE_ACCESS_INBOUND | flag,
                                   PIPE_TYPE_BYTE, 1, 512, 512, 0, nullptr));
        writer = own(::CreateFileA(name.c_str(), GENERIC_WRITE, 0, nullptr,
                                   OPEN_EXISTING, flag, nullptr));
    }

    DWORD waiting_bytes() const {
        DWORD bytes = 0;
        REQUIRE(::PeekNamedPipe(to_system(reader.native_handle()), nullptr, 0,
                                nullptr, &bytes, nullptr));
        return bytes;
    }
};

dstd::ScopedSocket new_socket(Host& host) {
    Pending made(IoOpKind::Socket);
    made.op.family = SocketFamily::Ipv4;
    made.op.socket_kind = SocketKind::Stream;
    REQUIRE(host.run(made) == 0);
    return dstd::ScopedSocket(made.op.socket);
}

Pending& on_socket(Pending& pending, dstd::NativeSocket socket) {
    pending.op.socket = socket;
    return pending;
}

struct Connection {
    dstd::ScopedSocket one;
    dstd::ScopedSocket other;

    // Uses each kind that makes a connection.
    explicit Connection(Host& host) : one(new_socket(host)) {
        const dstd::ScopedSocket listener = new_socket(host);
        SocketAddress address;
        sockaddr_in name{};
        name.sin_family = AF_INET;
        name.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        std::memcpy(address.bytes, &name, address.size = sizeof(name));
        Pending bound(IoOpKind::Bind);
        bound.op.address = &address;
        REQUIRE(host.run(on_socket(bound, listener.get())) == 0);
        Pending listening(IoOpKind::Listen);
        listening.op.flags = 4;
        REQUIRE(host.run(on_socket(listening, listener.get())) == 0);
        int size = sizeof(address.bytes);
        REQUIRE(::getsockname(listener.get(),
                              reinterpret_cast<sockaddr*>(address.bytes),
                              &size) == 0);

        SocketAddress peer;
        Pending accepting(IoOpKind::Accept);
        accepting.op.address = &peer;
        on_socket(accepting, listener.get()).submit(host.backend());
        Pending connecting(IoOpKind::Connect);
        connecting.op.address = &address;
        REQUIRE(host.run(on_socket(connecting, one.get())) == 0);
        REQUIRE(host.wait(accepting) == 0);
        other.reset(accepting.op.accepted);
        CHECK(peer.size == sizeof(name));
    }
};

struct SocketTransfer : Pending {
    SocketTransfer(IoOpKind kind, dstd::NativeSocket socket, void* buffer,
                   std::size_t size, MessageFlags flags = MessageFlags::None)
        : Pending(kind) {
        op.buffer = buffer;
        op.length = size;
        op.socket = socket;
        op.message_flags = flags;
    }
};

DWORD handle_count() {
    DWORD count = 0;
    REQUIRE(::GetProcessHandleCount(::GetCurrentProcess(), &count));
    return count;
}

/// Sets a variable of the C library, and removes it at the end.
struct Env {
    dstd::CStringView name;
    Env(dstd::CStringView of, dstd::CStringView value) : name(of) {
        REQUIRE(::_putenv_s(name.c_str(), value.c_str()) == 0);
    }
    ~Env() { (void)::_putenv_s(name.c_str(), ""); }
    Env(const Env&) = delete;
    Env& operator=(const Env&) = delete;
};

}  // namespace

TEST_CASE("open takes each access and creation") {
    on_each_host([](Host& host) {
        const Folder folder;
        const auto path = folder.join("file");
        using enum dstd::Access;
        using enum dstd::Creation;
        CHECK(open_file(host, path, {Read}).result == -ENOENT);
        CHECK(open_file(host, path, {Write, TruncateExisting}).result ==
              -ENOENT);
        CHECK(open_file(host, path, {Read, AlwaysNew}).result == -EINVAL);
        CHECK(open_file(host, path, {Read, OpenExisting, dstd::Caching::Bypass})
                  .result == -EINVAL);
        CHECK(open_file(host, path, {Write, OnlyIfNew}).result == 0);
        CHECK(open_file(host, path, {Write, OnlyIfNew}).result == -EEXIST);
        make_file(host, path, "text");
        CHECK(open_file(host, path, {Write, IfNeeded}).result == 0);
        CHECK(text_of(host, path) == "text");
        CHECK(open_file(host, path, {ReadWrite, TruncateExisting}).result == 0);
        CHECK(text_of(host, path).empty());
        const Opened reader = open_file(host, path, {Read});
        CHECK(host.run({IoOpKind::Pwrite, reader.file.native_handle(),
                        const_cast<char*>("x"), 1}) < 0);
    });
}

TEST_CASE("reads and writes at an offset give the counts of Unix") {
    on_each_host([](Host& host) {
        const Folder folder;
        const auto path = folder.join("file");
        const dstd::File file = make_file(host, path, "0123456789");
        const dstd::NativeHandle handle = file.native_handle();
        char room[16] = {};
        CHECK(host.run({IoOpKind::Pread, handle, room, 4, 3}) == 4);
        CHECK(std::memcmp(room, "3456", 4) == 0);
        CHECK(host.run({IoOpKind::Pread, handle, room, 16, 8}) == 2);
        CHECK(host.run({IoOpKind::Pread, handle, room, 16, 10}) == 0);
        CHECK(host.run({IoOpKind::Pread, handle, room, 16, 1000}) == 0);
        CHECK(host.run({IoOpKind::Pread, handle, room, 0, 0}) == 0);
        CHECK(host.run({IoOpKind::Pwrite, handle, const_cast<char*>("ab"), 2,
                        12}) == 2);
        CHECK(
            (text_of(host, path) == dstd::StringView("0123456789\0\0ab", 14)));

        const Buffer in[] = {{const_cast<char*>("XY"), 2},
                             {nullptr, 0},
                             {const_cast<char*>("Z"), 1}};
        Pending writing(IoOpKind::Pwritev, handle, nullptr, 0, 1);
        writing.op.buffers = in;
        writing.op.buffer_count = 3;
        CHECK(host.run(writing) == 3);
        char first[2];
        char second[20];
        const Buffer out[] = {{first, sizeof(first)}, {second, sizeof(second)}};
        Pending reading(IoOpKind::Preadv, handle);
        reading.op.buffers = out;
        reading.op.buffer_count = 2;
        CHECK(host.run(reading) == 14);
        CHECK(std::memcmp(first, "0X", 2) == 0);
        CHECK(std::memcmp(second, "YZ456789", 8) == 0);
        reading.op.offset = 100;
        CHECK(host.run(reading) == 0);
        reading.op.buffer_count = 0;
        CHECK(host.run(reading) == 0);
        reading.op.buffer_count = -1;
        CHECK(host.run(reading) == -EINVAL);
    });
}

TEST_CASE("the calls on an open file give the results of Unix") {
    on_each_host([](Host& host) {
        const Folder folder;
        const auto path = folder.join("file");
        dstd::File file = make_file(host, path, "0123456789");
        const dstd::NativeHandle handle = file.native_handle();
        CHECK(host.run({IoOpKind::Fsync, handle}) == 0);
        const auto size_now = [&] {
            dstd::fs::FileStat found;
            Pending pending(IoOpKind::Fstat, handle);
            pending.op.stat = &found;
            CHECK(host.run(pending) == 0);
            CHECK(found.kind == dstd::fs::FileKind::File);
            return found.size;
        };
        CHECK(size_now() == 10);
        CHECK(host.run({IoOpKind::Ftruncate, handle, nullptr, 0, 4}) == 0);
        CHECK(size_now() == 4);
        CHECK(host.run({IoOpKind::Ftruncate, handle, nullptr, 0, 6}) == 0);
        CHECK((text_of(host, path) == dstd::StringView("0123\0\0", 6)));
        CHECK(host.run({IoOpKind::Close, file.release()}) == 0);
        CHECK(run_path(host, IoOpKind::Unlink, path) == 0);
    });
}

TEST_CASE("each kind refuses a number that is no open file") {
    on_each_host([](Host& host) {
        for (const auto handle : {NO_HANDLE, dstd::INVALID_HANDLE}) {
            char room[8] = {};
            dstd::fs::FileStat found;
            const Buffer piece{room, sizeof(room)};
            for (const IoOpKind kind :
                 {IoOpKind::Read, IoOpKind::Write, IoOpKind::Pread,
                  IoOpKind::Pwrite, IoOpKind::Preadv, IoOpKind::Pwritev,
                  IoOpKind::Fsync, IoOpKind::Ftruncate, IoOpKind::Fstat,
                  IoOpKind::Close}) {
                CAPTURE(static_cast<int>(kind));
                CAPTURE(handle);
                Pending pending(kind, handle, room, sizeof(room));
                if (kind == IoOpKind::Preadv || kind == IoOpKind::Pwritev) {
                    pending.op.buffers = &piece;
                    pending.op.buffer_count = 1;
                } else if (kind == IoOpKind::Fstat) {
                    pending.op.stat = &found;
                }
                CHECK(host.run(pending) == -EBADF);
            }
        }
    });
}

TEST_CASE("an error of dstd leaves its code in the thread") {
    ::SetLastError(ERROR_ACCESS_DENIED);
    const dstd::Error error =
        dstd::internal::windows_error(ERROR_WRITE_PROTECT, "sync");
    CHECK(::GetLastError() == ERROR_WRITE_PROTECT);
}

TEST_CASE("the calls on names give the results of Unix") {
    on_each_host([](Host& host) {
        const Folder folder;
        const auto outer = folder.join("outer");
        const auto file = folder.join("outer/file");
        const auto moved = folder.join("outer/moved");
        const auto missing = folder.join("missing/name");
        CHECK(run_path(host, IoOpKind::Mkdir, missing) == -ENOENT);
        CHECK(run_path(host, IoOpKind::Mkdir, outer) == 0);
        CHECK(run_path(host, IoOpKind::Mkdir, outer) == -EEXIST);
        make_file(host, file, "new");
        make_file(host, moved, "old");
        CHECK(run_path(host, IoOpKind::Mkdir, file) == -EEXIST);
        CHECK(run_path(host, IoOpKind::Rmdir, outer) == -ENOTEMPTY);
        CHECK(run_path(host, IoOpKind::Rmdir, file) == -ENOTDIR);
        CHECK(run_path(host, IoOpKind::Unlink, outer) == -EISDIR);
        CHECK(run_rename(host, file, moved) == 0);
        CHECK(text_of(host, moved) == "new");
        CHECK(text_of(host, file) == "<missing>");
        CHECK(run_rename(host, file, moved) == -ENOENT);
        CHECK(run_path(host, IoOpKind::Unlink, file) == -ENOENT);
        CHECK(run_path(host, IoOpKind::Rmdir, missing) == -ENOENT);
        {
            const Opened open = open_file(host, moved, {});
            CHECK(run_path(host, IoOpKind::Unlink, moved) == 0);
            char room[8];
            CHECK(host.run({IoOpKind::Pread, open.file.native_handle(), room,
                            sizeof(room)}) == 3);
            CHECK(open_file(host, moved, {}).result == -ENOENT);
        }
        CHECK(run_path(host, IoOpKind::Rmdir, outer) == 0);
        CHECK(run_path(host, IoOpKind::Rmdir, outer) == -ENOENT);
    });
}

TEST_CASE("a call runs on the pool and the kinds of Unix give ENOSYS") {
    on_each_host([](Host& host) {
        DWORD ran_on = 0;
        Pending call(IoOpKind::Call);
        call.op.call_context = &ran_on;
        call.op.call = [](void* context) noexcept -> std::int64_t {
            *static_cast<DWORD*>(context) = ::GetCurrentThreadId();
            return 7;
        };
        CHECK(host.run(call) == 7);
        CHECK(ran_on != ::GetCurrentThreadId());
        call.op.call = [](void*) noexcept -> std::int64_t {
            errno = ENOSPC;
            return -1;
        };
        CHECK(host.run(call) == -ENOSPC);
        for (const IoOpKind kind :
             {IoOpKind::Readv, IoOpKind::Writev, IoOpKind::Lseek,
              IoOpKind::Sendfile, IoOpKind::Statx, IoOpKind::Fallocate,
              IoOpKind::Splice, IoOpKind::Linkat, IoOpKind::Sendmsg,
              IoOpKind::Waitid, IoOpKind::FutexWait, IoOpKind::PollAdd}) {
            CAPTURE(static_cast<int>(kind));
            CHECK(host.run(Pending(kind)) == -ENOSYS);
        }
    });
}

TEST_CASE("the socket kinds connect, send, receive and close") {
    on_each_host([](Host& host) {
        Connection pair(host);
        char room[16] = {};
        SocketTransfer receiving(IoOpKind::Recv, pair.other.get(), room, 5,
                                 MessageFlags::WaitAll);
        receiving.submit(host.backend());
        CHECK(host.run(SocketTransfer(IoOpKind::Send, pair.one.get(),
                                      const_cast<char*>("he"), 2)) == 2);
        const Buffer pieces[] = {{const_cast<char*>("l"), 1},
                                 {const_cast<char*>("lo"), 2}};
        Pending sending(IoOpKind::Sendv);
        sending.op.buffers = pieces;
        sending.op.buffer_count = 2;
        CHECK(host.run(on_socket(sending, pair.one.get())) == 3);
        CHECK(host.wait(receiving) == 5);
        CHECK(std::memcmp(room, "hello", 5) == 0);

        Pending ending(IoOpKind::Shutdown);
        ending.op.side = ShutdownSide::Send;
        CHECK(host.run(on_socket(ending, pair.one.get())) == 0);
        CHECK(host.run(SocketTransfer(IoOpKind::Recv, pair.other.get(), room,
                                      sizeof(room))) == 0);
        Pending closing(IoOpKind::CloseSocket);
        CHECK(host.run(on_socket(closing, pair.one.release())) == 0);
    });
}

TEST_CASE("a read of a pipe gives what is there, and 0 at its end") {
    on_each_host([](Host& host) {
        for (const PipeKind kind : PIPE_KINDS) {
            CAPTURE(static_cast<int>(kind));
            Pipe pipe(kind);
            char room[16] = {};
            Pending reading(IoOpKind::Read, pipe.reader.native_handle(), room,
                            sizeof(room));
            reading.submit(host.backend());
            CHECK_FALSE(reading.ends_within(20 * MS_NS));
            CHECK(host.run({IoOpKind::Write, pipe.writer.native_handle(),
                            const_cast<char*>("abc"), 3}) == 3);
            CHECK(host.wait(reading) == 3);
            CHECK(std::memcmp(room, "abc", 3) == 0);
            // Neither waits, as on Unix.
            CHECK(host.run({IoOpKind::Read, pipe.reader.native_handle(), room,
                            0}) == 0);
            CHECK(host.run({IoOpKind::Write, pipe.writer.native_handle(), room,
                            0}) == 0);
            pipe.writer = {};
            CHECK(host.run(reading) == 0);
        }
    });
}

TEST_CASE("a write to a pipe with no reader gives EPIPE") {
    on_each_host([](Host& host) {
        for (const PipeKind kind : PIPE_KINDS) {
            Pipe pipe(kind);
            pipe.reader = {};
            CHECK(host.run({IoOpKind::Write, pipe.writer.native_handle(),
                            const_cast<char*>("x"), 1}) == -EPIPE);
        }
    });
}

TEST_CASE("a call with no backend waits for a pipe too") {
    for (const PipeKind kind : PIPE_KINDS) {
        Pipe pipe(kind);
        dstd::Thread writer([&] {
            ::Sleep(30);
            Pending writing(IoOpKind::Write, pipe.writer.native_handle(),
                            const_cast<char*>("abc"), 3);
            CHECK(run_blocking(writing.op) == 3);
        });
        char room[8];
        Pending reading(IoOpKind::Read, pipe.reader.native_handle(), room,
                        sizeof(room));
        CHECK(run_blocking(reading.op) == 3);
        writer.join();
    }
}

TEST_CASE("a file of the library has no position, except to append") {
    on_each_host([](Host& host) {
        const Folder folder;
        const auto path = folder.join("file");
        char room[8] = {};
        {
            const dstd::File file = make_file(host, path, "one");
            CHECK(host.run({IoOpKind::Read, file.native_handle(), room, 3}) ==
                  -EINVAL);
            CHECK(host.run({IoOpKind::Write, file.native_handle(), room, 3}) ==
                  -EINVAL);
        }
        const Opened appender = open_file(host, path, {dstd::Access::Append});
        REQUIRE(appender.result == 0);
        for (const char* text : {"two", "six"})
            CHECK(host.run({IoOpKind::Write, appender.file.native_handle(),
                            const_cast<char*>(text), 3}) == 3);
        CHECK(text_of(host, path) == "onetwosix");
    });
}

TEST_CASE("a synchronous file moves its position") {
    on_each_host([](Host& host) {
        const Folder folder;
        const auto path = folder.join("file");
        const HANDLE opened =
            ::CreateFileA(path.c_str(), GENERIC_READ | GENERIC_WRITE, 0,
                          nullptr, CREATE_NEW, 0, nullptr);
        REQUIRE(opened != INVALID_HANDLE_VALUE);
        const dstd::File file =
            dstd::File::from_native_handle(from_system(opened));
        for (const char* text : {"ab", "cd"})
            CHECK(host.run({IoOpKind::Write, file.native_handle(),
                            const_cast<char*>(text), 2}) == 2);
        REQUIRE(::SetFilePointer(opened, 0, nullptr, FILE_BEGIN) == 0);
        char room[8];
        CHECK(host.run({IoOpKind::Read, file.native_handle(), room, 3}) == 3);
        CHECK(std::memcmp(room, "abc", 3) == 0);
        CHECK(host.run({IoOpKind::Read, file.native_handle(), room, 3}) == 1);
        CHECK(host.run({IoOpKind::Read, file.native_handle(), room, 3}) == 0);
    });
}

TEST_CASE("a cancel ends each wait, and a restart takes work again") {
    on_each_host([](Host& host) {
        IoBackend& backend = host.backend();
        const Folder folder;
        const dstd::File file = make_file(host, folder.join("file"), "text");
        Connection pair(host);
        dstd::Vector<Pipe> pipes;
        dstd::Vector<dstd::UniquePtr<Pending>> waits;
        static char s_room[1 << 16];
        // More than the pool has threads.
        for (int i = 0; i < 8; ++i) {
            pipes.emplace_back(PIPE_KINDS[i % 2]);
            const Pipe& pipe = pipes.back();
            const bool is_write = i >= 4;
            waits.push_back(dstd::make_unique<Pending>(
                is_write ? IoOpKind::Write : IoOpKind::Read,
                (is_write ? pipe.writer : pipe.reader).native_handle(), s_room,
                sizeof(s_room)));
        }
        char byte = 0;
        waits.push_back(dstd::make_unique<Pending>(
            IoOpKind::Recv, dstd::INVALID_HANDLE, &byte, std::size_t{1}));
        waits.back()->op.socket = pair.one.get();
        // Only a ring lets a pipe wait at an offset. More than it holds.
        const Pipe silent(PipeKind::Overlapped);
        for (int i = 0; host.has_ring() && i < 200; ++i)
            waits.push_back(dstd::make_unique<Pending>(
                IoOpKind::Pread, silent.reader.native_handle(), &byte,
                std::size_t{1}));
        for (const auto& wait : waits) wait->submit(backend);
        CHECK_FALSE(waits.front()->ends_within(30 * MS_NS));
        CHECK(backend.in_flight() == waits.size());
        backend.cancel_pending();
        for (const auto& wait : waits) CHECK(host.wait(*wait) == -ECANCELED);
        for (const auto& wait : waits) CHECK(host.run(*wait) == -ECANCELED);
        char room[8];
        CHECK(host.run({IoOpKind::Pread, file.native_handle(), room, 4}) == 4);

        const std::uint64_t start = dstd::steady_now_ns();
        while (backend.in_flight() != 0) {
            REQUIRE(dstd::steady_now_ns() - start < WAIT_LIMIT_NS);
            host.turn();
        }
        backend.detach_thread();
        backend.stop();
        REQUIRE(backend.start().has_value());
        host.attach();
        Pending again(IoOpKind::Read, pipes[0].reader.native_handle(), room, 1);
        again.submit(backend);
        byte = 'x';
        CHECK(host.run({IoOpKind::Write, pipes[0].writer.native_handle(), &byte,
                        1}) == 1);
        CHECK(host.wait(again) == 1);
        CHECK(host.run({IoOpKind::Pread, file.native_handle(), room, 4}) == 4);
        SocketTransfer receiving(IoOpKind::Recv, pair.one.get(), room, 1);
        receiving.submit(backend);
        CHECK(::send(pair.other.get(), "x", 1, 0) == 1);
        CHECK(host.wait(receiving) == 1);
    });
}

TEST_CASE("a pipe has no offsets where no ring takes the call") {
    on_each_host([](Host& host) {
        if (host.has_ring()) return;
        const Pipe pipe(PipeKind::Overlapped);
        static char s_room[1 << 16];
        CHECK(host.run({IoOpKind::Pread, pipe.reader.native_handle(), s_room,
                        1}) == -ESPIPE);
        CHECK(host.run({IoOpKind::Pwrite, pipe.writer.native_handle(), s_room,
                        sizeof(s_room)}) == -ESPIPE);
    });
}

TEST_CASE("a flush of a pipe does not wait for the reader") {
    Host host(IoBackendType::Iocp, Host::Thread::Other);
    // Only the flush of a server waits.
    const auto name =
        dstd::fmt<"\\\\.\\pipe\\dftu-{:016x}">(dstd::unique_bits());
    const dstd::File writer =
        own(::CreateNamedPipeA(name.c_str(), PIPE_ACCESS_OUTBOUND,
                               PIPE_TYPE_BYTE, 1, 512, 512, 0, nullptr));
    const dstd::File reader = own(::CreateFileA(
        name.c_str(), GENERIC_READ, 0, nullptr, OPEN_EXISTING, 0, nullptr));
    char byte = 'x';
    CHECK(host.run({IoOpKind::Write, writer.native_handle(), &byte, 1}) == 1);
    CHECK(host.run({IoOpKind::Fsync, writer.native_handle()}) == -EINVAL);
}

TEST_CASE("a cancel that meets a byte loses none") {
    for (const PipeKind kind : PIPE_KINDS) {
        CAPTURE(static_cast<int>(kind));
        auto backend = start_backend(IoBackendType::Iocp, 1);
        Pipe pipe(kind);
        std::atomic<int> round{0};
        std::atomic<int> written{0};
        std::atomic<bool> is_over{false};
        dstd::Thread writer([&] {
            for (int seen = 0; !is_over.load();) {
                if (round.load() == seen) {
                    ::YieldProcessor();
                    continue;
                }
                ++seen;
                pause_for(static_cast<std::uint64_t>(seen % 101) * 1000);
                Pending writing(IoOpKind::Write, pipe.writer.native_handle(),
                                const_cast<char*>("x"), 1);
                CHECK(run_blocking(writing.op) == 1);
                written.store(seen);
            }
        });
        int got = 0;
        int cancelled = 0;
        int wrong = 0;
        const std::uint64_t start = dstd::steady_now_ns();
        const auto goes_on = [&] {
            const std::uint64_t spent = dstd::steady_now_ns() - start;
            return spent < 3000 * MS_NS || (spent < WAIT_LIMIT_NS / 2 &&
                                            (got <= 100 || cancelled <= 100));
        };
        for (int i = 1; goes_on(); ++i) {
            char byte = 0;
            Pending reading(IoOpKind::Read, pipe.reader.native_handle(), &byte,
                            1);
            reading.submit(*backend);
            // The read is in its call in some rounds and not yet in others.
            pause_for(static_cast<std::uint64_t>(i % 7) * 100000);
            round.store(i);
            if (i % 2 == 0)
                while (written.load() != i) ::YieldProcessor();
            pause_for(static_cast<std::uint64_t>(i % 103) * 1000);
            backend->cancel_pending();
            const std::int64_t result = reading.result();
            while (written.load() != i) ::YieldProcessor();
            const DWORD left = pipe.waiting_bytes();
            if (result == 1 && byte == 'x' && left == 0) {
                ++got;
            } else if (result == -ECANCELED && left == 1) {
                ++cancelled;
                DWORD read = 0;
                Pending rest(IoOpKind::Read, pipe.reader.native_handle(), &byte,
                             1);
                read = static_cast<DWORD>(run_blocking(rest.op));
                REQUIRE(read == 1);
            } else {
                ++wrong;
                MESSAGE("result " << result << ", bytes left " << left);
                break;
            }
            while (backend->in_flight() != 0) ::YieldProcessor();
            backend->stop();
            REQUIRE(backend->start().has_value());
        }
        is_over.store(true);
        writer.join();
        CHECK(wrong == 0);
        CHECK(got > 100);
        CHECK(cancelled > 100);
        backend->stop();
    }
}

namespace {

/// Operations that each start the next one when they end, on whatever thread
/// ends them.
class Chain {
   public:
    Chain(Host& host, dstd::NativeHandle file, dstd::NativeSocket socket)
        : backend_(host.backend()), file_(file), socket_(socket) {}

    void start(dstd::Span<const IoOpKind> steps) {
        steps_ = steps;
        at_ = 0;
        op_.context = this;
        op_.complete = [](IoOp& ended) noexcept {
            static_cast<Chain*>(ended.context)->go_on();
        };
        is_marked_.store(false);
        submit_step();
        round_.fetch_add(1);
        is_marked_.store(true);
        backend_.flush();
    }

    /// Odd while an operation runs.
    std::uint64_t round() const { return round_.load(); }
    bool is_running() const { return round() % 2 != 0; }
    int wrong_results() const { return wrong_results_.load(); }

   private:
    void submit_step() {
        op_.kind = steps_[at_];
        if (op_.kind == IoOpKind::Fstat) {
            op_.handle = file_;
            op_.stat = &found_;
            expected_ = 0;
        } else {
            op_.buffer = &byte_;
            op_.length = 1;
            op_.offset = 0;
            if (op_.kind == IoOpKind::Recv) {
                op_.socket = socket_;
                op_.message_flags = MessageFlags::Peek;
            } else {
                op_.handle = file_;
            }
            expected_ = 1;
        }
        backend_.submit(op_);
    }

    void go_on() {
        // The first operation can end before start() has marked the round.
        while (!is_marked_.load()) ::YieldProcessor();
        if (op_.result != expected_) wrong_results_.fetch_add(1);
        if (++at_ == steps_.size()) {
            round_.fetch_add(1);
        } else {
            submit_step();
            backend_.flush();
        }
    }

    IoBackend& backend_;
    dstd::NativeHandle file_;
    dstd::NativeSocket socket_;
    dstd::Span<const IoOpKind> steps_;
    std::size_t at_ = 0;
    std::int64_t expected_ = 0;
    IoOp op_;
    char byte_ = 0;
    dstd::fs::FileStat found_;
    std::atomic<std::uint64_t> round_{0};
    std::atomic<int> wrong_results_{0};
    std::atomic<bool> is_marked_{false};
};

}  // namespace

TEST_CASE("the count never reads zero while work moves on") {
    constexpr IoOpKind RING_TO_POOL[] = {IoOpKind::Pread, IoOpKind::Fstat};
    constexpr IoOpKind RING_TO_PORT[] = {IoOpKind::Pread, IoOpKind::Recv};
    constexpr IoOpKind POOL_TO_PORT_AND_BACK[] = {
        IoOpKind::Fstat, IoOpKind::Recv, IoOpKind::Fstat};
    const dstd::Span<const IoOpKind> chains[] = {RING_TO_POOL, RING_TO_PORT,
                                                 POOL_TO_PORT_AND_BACK};
    on_each_host([&](Host& host) {
        const Folder folder;
        const dstd::File file = make_file(host, folder.join("file"), "x");
        Connection pair(host);
        // Each receive only looks at it.
        REQUIRE(::send(pair.other.get(), "x", 1, 0) == 1);
        Chain chain(host, file.native_handle(), pair.one.get());
        std::atomic<bool> is_over{false};
        std::atomic<std::uint64_t> zeros{0};
        std::atomic<std::uint64_t> looks{0};
        dstd::Vector<dstd::Thread> watchers;
        for (int i = 0; i < 2; ++i)
            watchers.emplace_back([&] {
                while (!is_over.load()) {
                    const std::uint64_t round = chain.round();
                    if (round % 2 == 0) continue;
                    const std::size_t count = host.backend().in_flight();
                    if (chain.round() != round) continue;
                    looks.fetch_add(1, std::memory_order_relaxed);
                    if (count == 0) zeros.fetch_add(1);
                }
            });
        for (const auto& steps : chains) {
            const std::uint64_t start = dstd::steady_now_ns();
            while (dstd::steady_now_ns() - start < 300 * MS_NS) {
                chain.start(steps);
                while (chain.is_running()) host.turn();
            }
        }
        is_over.store(true);
        for (auto& watcher : watchers) watcher.join();
        CHECK(zeros.load() == 0);
        CHECK(looks.load() > 1000);
        CHECK(chain.wrong_results() == 0);
    });
}

TEST_CASE("a cancel of one backend leaves the waits of another") {
    Host one(IoBackendType::Auto, Host::Thread::Other);
    Host other(IoBackendType::Iocp, Host::Thread::Other);
    Connection pair(one);
    const Pipe pipes[] = {Pipe(PipeKind::Synchronous),
                          Pipe(PipeKind::Overlapped)};
    char room[3];
    char byte = 'x';
    Pending on_pipe(IoOpKind::Read, pipes[0].reader.native_handle(), &room[0],
                    1);
    Pending on_request(IoOpKind::Read, pipes[1].reader.native_handle(),
                       &room[1], 1);
    SocketTransfer receiving(IoOpKind::Recv, pair.one.get(), &room[2], 1);
    for (Pending* wait :
         {&on_pipe, &on_request, static_cast<Pending*>(&receiving)})
        wait->submit(other.backend());
    CHECK_FALSE(on_pipe.ends_within(20 * MS_NS));
    one.backend().cancel_pending();
    CHECK_FALSE(on_pipe.ends_within(50 * MS_NS));
    CHECK_FALSE(on_request.is_done.load());
    CHECK_FALSE(receiving.is_done.load());
    for (const Pipe& pipe : pipes)
        CHECK(other.run({IoOpKind::Write, pipe.writer.native_handle(), &byte,
                         1}) == 1);
    CHECK(::send(pair.other.get(), "x", 1, 0) == 1);
    CHECK(on_pipe.result() == 1);
    CHECK(on_request.result() == 1);
    CHECK(receiving.result() == 1);
}

TEST_CASE("starts, waits, cancels and stops leave no handle") {
    const auto cycle = [] {
        Host host(IoBackendType::Auto, Host::Thread::Worker);
        const Folder folder;
        const dstd::File file = make_file(host, folder.join("file"), "text");
        const Pipe pipes[] = {Pipe(PipeKind::Synchronous),
                              Pipe(PipeKind::Overlapped)};
        char room[2];
        Pending first(IoOpKind::Read, pipes[0].reader.native_handle(), &room[0],
                      1);
        Pending second(IoOpKind::Read, pipes[1].reader.native_handle(),
                       &room[1], 1);
        first.submit(host.backend());
        second.submit(host.backend());
        ::Sleep(1);
        host.backend().cancel_pending();
        CHECK(host.wait(first) == -ECANCELED);
        CHECK(host.wait(second) == -ECANCELED);
    };
    for (int i = 0; i < 10; ++i) cycle();
    const DWORD before = handle_count();
    for (int i = 0; i < 100; ++i) cycle();
    CHECK(handle_count() < before + 10);
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a start that fails gives back what it took and can run again") {
    auto made = make_windows_backend(IoBackendType::Auto, false, POOL_SIZE, 0,
                                     IoPoolOptions{});
    REQUIRE(made.has_value());
    IoBackend& backend = **made;
    dstd::detail::fail_thread_creates(1000);
    CHECK_FALSE(backend.start().has_value());
    dstd::detail::fail_thread_creates(0);
    CHECK(backend.start().has_value());
    backend.stop();

    // The threads of the pool start, and then the one of the port does not.
    dstd::detail::fail_thread_creates(1, static_cast<int>(POOL_SIZE));
    CHECK_FALSE(backend.start().has_value());
    dstd::detail::fail_thread_creates(0);
    CHECK(backend.start().has_value());
    // A second start changes nothing.
    CHECK(backend.start().has_value());
    const Pipe pipe(PipeKind::Overlapped);
    char room[1] = {'x'};
    Pending write(IoOpKind::Write, pipe.writer.native_handle(), room, 1);
    write.submit(backend);
    CHECK(write.result() == 1);
    backend.stop();
}
#endif

TEST_CASE("the factory takes the names of Windows and refuses the others") {
    const char* const variable = common::constants::io_settings::BACKEND_ENV;
    const bool has_rings = WorkerRings::is_available();
    const auto name_for = [&](dstd::CStringView value) -> dstd::String {
        const Env env(variable, value);
        const auto made = make_io_backend();
        return made ? (*made)->name() : dstd::String(made.error().message());
    };
    CHECK(name_for("auto") == (has_rings ? "io_ring" : "iocp"));
    CHECK(name_for("iocp") == "iocp");
    if (has_rings) CHECK(name_for("io_ring") == "io_ring");
    for (const char* wrong :
         {"io_uring", "epoll", "kqueue", "threadpool", "IOCP", "bogus"}) {
        const dstd::String error = name_for(wrong);
        CAPTURE(error.c_str());
        CHECK(error.find(variable) != dstd::String::npos);
        CHECK(error.find(wrong) != dstd::String::npos);
    }
}

TEST_CASE("a Windows without rings runs iocp and refuses io_ring") {
    const auto name_of = [](IoBackendType type, bool has_rings) {
        const auto made =
            make_windows_backend(type, has_rings, 1, 0, IoPoolOptions{});
        return made ? (*made)->name() : dstd::String("error");
    };
    CHECK(name_of(IoBackendType::Auto, false) == "iocp");
    CHECK(name_of(IoBackendType::IoRing, false) == "error");
    CHECK(name_of(IoBackendType::Iocp, true) == "iocp");
    CHECK(name_of(IoBackendType::Threadpool, true) == "iocp");
    for (const IoBackendType type :
         {IoBackendType::IoUring, IoBackendType::EpollThreadpool,
          IoBackendType::KqueueThreadpool})
        CHECK(name_of(type, true) == "error");
}
