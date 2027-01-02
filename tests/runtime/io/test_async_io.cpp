// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/stop_token.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/scoped_fd.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/io.h>
#include <dftracer/utils/runtime/io/io_backend.h>
#include <dftracer/utils/runtime/io/ops_posix.h>
#include <dftracer/utils/runtime/io/socket.h>
#include <dftracer/utils/runtime/io/thread_pool_backend.h>
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <file_faults.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <small_files.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <memory>

using namespace dftracer::utils;

// Helper: a fresh temp file with `content` written at offset 0; the path goes
// to `path` and the file's open fd comes back.
static int temp_file(dstd::String& path, dstd::StringView content = "") {
    char tmpl[] = "/tmp/dftracer_io_XXXXXX";
    const int fd = ::mkstemp(tmpl);
    REQUIRE(fd >= 0);
    path = dstd::String(tmpl);
    if (!content.empty()) {
        REQUIRE(::write(fd, content.data(), content.size()) ==
                static_cast<ssize_t>(content.size()));
    }
    return fd;
}

// Helper: create a temp file with known content, return path.
static dstd::String create_temp_file(dstd::StringView content) {
    dstd::String path;
    temp_file(path, content);
    return path;
}

// Helper: the bytes of `fd` from its start, which must be the `want` bytes a
// case wrote there.
static dstd::String text_of(int fd, dstd::StringView want) {
    char buf[256] = {};
    ::lseek(fd, 0, SEEK_SET);
    const ssize_t n = ::read(fd, buf, sizeof(buf));
    CHECK(n == static_cast<ssize_t>(want.size()));
    REQUIRE(n >= 0);
    return dstd::String(buf, static_cast<std::size_t>(n));
}

// Helper: open a path for reading and check that it opened.
static dstd::File open_for_read(dstd::PathView path) {
    auto opened = dstd::File::open(path, {});
    REQUIRE(opened);
    return std::move(*opened);
}

// The pieces that writev and pwritev write are the text of `first` and
// `second`, which this only borrows.
struct TwoPieces {
    runtime::io::Buffer pieces[2];

    TwoPieces(dstd::StringView first, dstd::StringView second)
        : pieces{{const_cast<char*>(first.data()), first.size()},
                 {const_cast<char*>(second.data()), second.size()}} {}
};

static void check_pipe_holds_and_close(int (&pipefd)[2],
                                       dstd::StringView data) {
    char buf[128] = {};
    ssize_t n = ::read(pipefd[0], buf, sizeof(buf));
    CHECK(n == static_cast<ssize_t>(data.size()));
    CHECK(dstd::String(buf, static_cast<std::size_t>(n)) == data);

    ::close(pipefd[0]);
    ::close(pipefd[1]);
}

/// Writes `data` to the pipe end `fd` on the runtime and tells whether the
/// whole of it went.
static bool write_pipe_async(Runtime& rt, int fd, dstd::StringView data) {
    std::atomic<bool> success{false};
    auto body = [&]() -> coro::CoroTask<void> {
        ssize_t n = co_await runtime::io::write(fd, data.data(), data.size());
        if (n == static_cast<ssize_t>(data.size())) {
            success.store(true);
        }
        co_return;
    };
    dftu_utils_test::ok(rt.block_on(body()));
    return success.load();
}

/// Opens `path`, reads `length` bytes at offset 0 into `read_data` and closes
/// it; `success` is set when the read and the close both went through.
static coro::CoroTask<void> open_pread_close(dstd::PathView path,
                                             std::size_t length,
                                             dstd::String& read_data,
                                             std::atomic<bool>& success) {
    // The op keeps the raw pointer until it completes.
    const dstd::String path_text(path.str());
    auto opening = runtime::io::open(path_text.c_str());
    auto opened = co_await opening;
    REQUIRE(opened.has_value());
    const int fd = opened->release();

    char buf[128] = {};
    ssize_t n = co_await runtime::io::pread(fd, buf, length, 0);
    if (n == static_cast<ssize_t>(length)) {
        read_data.assign(buf, static_cast<std::size_t>(n));
    }

    ssize_t close_result = co_await runtime::io::close(fd);
    if (close_result == 0 && n == static_cast<ssize_t>(length)) {
        success.store(true);
    }
    co_return;
}

// ============================================================================
// Sync fallback tests (no executor), sequential runtime::io::read /
// runtime::io::write
// ============================================================================

TEST_CASE("AsyncIO - sync fallback: read without executor") {
    dstd::String data = "Hello, async I/O world!";
    auto path = create_temp_file(data);

    auto fd_file = open_for_read(path);
    const int fd = fd_file.native_handle();

    // No executor -- falls back to synchronous ::read()
    char buf[64] = {};
    auto awaitable = runtime::io::read(fd, buf, data.size());
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == static_cast<ssize_t>(data.size()));
    CHECK(dstd::String(buf, static_cast<std::size_t>(awaitable.result)) ==
          data);

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - sync fallback: write without executor") {
    dstd::String path;
    const int fd = temp_file(path);

    dstd::String data = "write test data";
    auto awaitable = runtime::io::write(fd, data.data(), data.size());
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == static_cast<ssize_t>(data.size()));

    // Read back and verify
    CHECK(text_of(fd, data) == data);

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - sync fallback: open/close without executor") {
    dstd::String data = "open test";
    auto path = create_temp_file(data);

    auto open_result = runtime::io::open(path.c_str());
    CHECK(open_result.await_ready());
    auto opened = open_result.await_resume();
    REQUIRE(opened.has_value());

    const int fd = opened->release();
    auto close_result = runtime::io::close(fd);
    // The call starts with the await, so a task stopped before it closed
    // nothing.
    CHECK(::fcntl(fd, F_GETFD) != -1);
    CHECK(close_result.await_ready());
    CHECK(::fcntl(fd, F_GETFD) == -1);
    CHECK(close_result.result == 0);

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - an async close gives back the lock of the file") {
    auto path = create_temp_file("x");
    dstd::File holder = open_for_read(path);
    const dstd::File waiter = open_for_read(path);
    REQUIRE(holder.lock().has_value());
    CHECK_FALSE(waiter.try_lock().value());
    dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
        const int closed = co_await runtime::io::close_file(holder);
        CHECK(closed == 0);
    });
    CHECK(waiter.try_lock().value());
    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - a stop before close_file leaves the file to its owner") {
    auto path = create_temp_file("x");
    dstd::File file = open_for_read(path);
    const int fd = file.native_handle();
    bool stopped = false;
    dftu_utils_test::run_coro([&](coro::Scope& scope) -> coro::CoroTask<void> {
        coro::StopSource source;
        auto closing = [&]() -> coro::CoroTask<void> {
            source.request_stop();
            co_await runtime::io::close_file(file);
        };
        auto waiting = scope.spawn_future(
            coro::with_stop_token(closing(), source.token()));
        auto settled = co_await coro::settle_in_place(waiting);
        stopped = settled.stopped;
        CHECK(file.native_handle() == fd);
        CHECK(::fcntl(fd, F_GETFD) != -1);
        const int closed = co_await runtime::io::close_file(file);
        CHECK(closed == 0);
    });
    CHECK(stopped);
    CHECK(!file.is_open());
    CHECK(::fcntl(fd, F_GETFD) == -1);
    ::unlink(path.c_str());
}

// ============================================================================
// Sync fallback tests, positional runtime::io::pread / runtime::io::pwrite
// ============================================================================

TEST_CASE("AsyncIO - sync fallback: accept without executor") {
    auto listener = runtime::io::listen_tcp("127.0.0.1", 0);
    REQUIRE(listener.has_value());
    struct sockaddr_storage name;
    socklen_t size = sizeof(name);
    auto* const address = reinterpret_cast<struct sockaddr*>(&name);
    REQUIRE(::getsockname(listener->get(), address, &size) == 0);
    const dstd::ScopedSocket client(::socket(AF_INET, SOCK_STREAM, 0));
    REQUIRE(::connect(client.get(), address, size) == 0);

    runtime::io::SocketAddress peer;
    auto accepting = runtime::io::accept(listener->get(), &peer);
    CHECK(accepting.await_ready());
    auto accepted = accepting.await_resume();
    REQUIRE(accepted.has_value());
    CHECK(peer.size == size);
    CHECK((::fcntl(accepted->get(), F_GETFD) & FD_CLOEXEC) != 0);
    CHECK((::fcntl(accepted->get(), F_GETFL) & O_NONBLOCK) == 0);
}

TEST_CASE("AsyncIO - sync fallback: pread without executor") {
    dstd::String data = "Hello, positional I/O!";
    auto path = create_temp_file(data);

    auto fd_file = open_for_read(path);
    const int fd = fd_file.native_handle();

    // Read from offset 7
    char buf[64] = {};
    auto awaitable = runtime::io::pread(fd, buf, 15, 7);
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == 15);
    CHECK(dstd::String(buf, 15) == "positional I/O!");

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - sync fallback: pwrite without executor") {
    // Write initial content
    dstd::String path;
    dstd::String initial = "AAAAAAAAAA";
    const int fd = temp_file(path, initial);

    // Positional write at offset 3
    dstd::String patch = "BBB";
    auto awaitable = runtime::io::pwrite(fd, patch.data(), patch.size(), 3);
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == static_cast<ssize_t>(patch.size()));

    // Read back and verify
    CHECK(text_of(fd, "AAABBBAAAA") == "AAABBBAAAA");

    ::unlink(path.c_str());
}

// ============================================================================
// Key regression test: write to non-seekable fd (pipe)
// ============================================================================

TEST_CASE("AsyncIO - sync fallback: write to pipe (non-seekable fd)") {
    int pipefd[2];
    REQUIRE(::pipe(pipefd) == 0);

    dstd::String data = "pipe write test";

    // runtime::io::write should use ::write() which works on pipes.
    // Previously used ::pwrite() which fails with ESPIPE on pipes.
    auto awaitable = runtime::io::write(pipefd[1], data.data(), data.size());
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == static_cast<ssize_t>(data.size()));

    check_pipe_holds_and_close(pipefd, data);
}

TEST_CASE("AsyncIO - sync fallback: read from pipe (non-seekable fd)") {
    int pipefd[2];
    REQUIRE(::pipe(pipefd) == 0);

    dstd::String data = "pipe read test";
    ssize_t written = ::write(pipefd[1], data.data(), data.size());
    REQUIRE(written == static_cast<ssize_t>(data.size()));
    ::close(pipefd[1]);  // close write end so read sees EOF after data

    // runtime::io::read should use ::read() which works on pipes.
    char buf[64] = {};
    auto awaitable = runtime::io::read(pipefd[0], buf, data.size());
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == static_cast<ssize_t>(data.size()));
    CHECK(dstd::String(buf, static_cast<std::size_t>(awaitable.result)) ==
          data);

    ::close(pipefd[0]);
}

TEST_CASE("AsyncIO - a read of a named pipe ends when its writer leaves") {
    const dftu_utils_test::ScopedTestDir dir("named_pipe");
    const dstd::Path pipe = dir.path() / "pipe";
    REQUIRE(::mkfifo(pipe.c_str(), 0600) == 0);
    const dstd::ScopedFd reader(::open(pipe.c_str(), O_RDONLY | O_NONBLOCK));
    REQUIRE(reader.valid());
    REQUIRE(::fcntl(reader.get(), F_SETFL, 0) == 0);
    dstd::ScopedFd writer(::open(pipe.c_str(), O_WRONLY));
    REQUIRE(writer.valid());
    REQUIRE(::write(writer.get(), "x", 1) == 1);
    bool leaves_early = false;
    SUBCASE("before the read") { leaves_early = true; }
    SUBCASE("during the read") {}
    if (leaves_early) writer.reset();
    Runtime rt(ExecutorConfig{.thread_count = 2});
    std::atomic<bool> is_reading{false};
    auto drain = [&]() -> coro::CoroTask<ssize_t> {
        char byte = 0;
        const ssize_t first =
            co_await runtime::io::read(reader.get(), &byte, 1);
        if (first != 1) co_return -1;
        is_reading.store(true);
        co_return co_await runtime::io::read(reader.get(), &byte, 1);
    };
    auto drained = rt.submit(drain());
    while (!is_reading.load() && !drained.done()) ::usleep(1000);
    // Longer than one wait of the thread pool.
    ::usleep(50000);
    writer.reset();
    CHECK(dftu_utils_test::ok(drained.get()) == 0);
}

TEST_CASE("AsyncIO - a shutdown ends a poll of a named pipe with no writer") {
    const dftu_utils_test::ScopedTestDir dir("named_pipe_poll");
    const dstd::Path pipe = dir.path() / "pipe";
    REQUIRE(::mkfifo(pipe.c_str(), 0600) == 0);
    const dstd::ScopedFd reader(::open(pipe.c_str(), O_RDONLY | O_NONBLOCK));
    REQUIRE(reader.valid());
    // One that came and left would end the poll on Linux.
    std::atomic<bool> is_polling{false};
    auto poll = [&]() -> coro::CoroTask<ssize_t> {
        is_polling.store(true);
        co_return co_await runtime::io::poll_add(reader.get(), POLLIN);
    };
    Runtime rt(ExecutorConfig{.thread_count = 2});
    auto polled = rt.submit(poll());
    while (!is_polling.load()) ::usleep(1000);
    // Longer than one wait of the thread pool.
    ::usleep(50000);
    rt.shutdown();
    CHECK(dftu_utils_test::ok(polled.get()) == -ECANCELED);
}

TEST_CASE("AsyncIO - pwrite fails on pipe (expected ESPIPE)") {
    int pipefd[2];
    REQUIRE(::pipe(pipefd) == 0);

    // pwrite on a pipe should fail with -ESPIPE
    dstd::String data = "should fail";
    auto awaitable =
        runtime::io::pwrite(pipefd[1], data.data(), data.size(), 0);
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == -ESPIPE);

    ::close(pipefd[0]);
    ::close(pipefd[1]);
}

TEST_CASE("AsyncIO - pread fails on pipe (expected ESPIPE)") {
    int pipefd[2];
    REQUIRE(::pipe(pipefd) == 0);

    char buf[16] = {};
    auto awaitable = runtime::io::pread(pipefd[0], buf, sizeof(buf), 0);
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == -ESPIPE);

    ::close(pipefd[0]);
    ::close(pipefd[1]);
}

// ============================================================================
// Sequential read/write maintain file position
// ============================================================================

TEST_CASE("AsyncIO - sequential writes advance file position") {
    dstd::String path;
    const int fd = temp_file(path);

    // Two sequential writes should append
    dstd::String part1 = "Hello, ";
    dstd::String part2 = "World!";
    auto a1 = runtime::io::write(fd, part1.data(), part1.size());
    CHECK(a1.await_ready());
    CHECK(a1.result == static_cast<ssize_t>(part1.size()));

    auto a2 = runtime::io::write(fd, part2.data(), part2.size());
    CHECK(a2.await_ready());
    CHECK(a2.result == static_cast<ssize_t>(part2.size()));

    // Read back
    CHECK(text_of(fd, "Hello, World!") == "Hello, World!");

    ::unlink(path.c_str());
}

TEST_CASE(
    "AsyncIO - a short sequential write moves the position by its count") {
    dstd::String text = "0123456789";
    for (const bool is_vectored : {false, true}) {
        CAPTURE(is_vectored);
        dstd::String path;
        const int fd = temp_file(path);
        ssize_t written = 0;
        ssize_t last = 0;
        const auto write_all = [&]() -> coro::CoroTask<void> {
            while (written < 10) {
                char* const from = text.data() + written;
                const auto left = static_cast<std::size_t>(10 - written);
                const runtime::io::Buffer part[] = {{from, left}};
                last = is_vectored
                           ? co_await runtime::io::writev(fd, part)
                           : co_await runtime::io::write(fd, from, left);
                if (last <= 0) break;
                written += last;
            }
        };
        {
            Runtime rt(1);
            const dftu_utils_test::SmallFiles guard(4);
            dftu_utils_test::ok(rt.submit(write_all()).get());
        }
        CHECK(last == -EFBIG);
        CHECK(written == 4);
        CHECK(text_of(fd, "0123") == "0123");
        ::close(fd);
        ::unlink(path.c_str());
    }
}

TEST_CASE("AsyncIO - sequential reads advance file position") {
    dstd::String data = "ABCDEFGHIJ";
    auto path = create_temp_file(data);

    auto fd_file = open_for_read(path);
    const int fd = fd_file.native_handle();

    // Two sequential reads should advance position
    char buf1[5] = {};
    auto a1 = runtime::io::read(fd, buf1, 5);
    CHECK(a1.await_ready());
    CHECK(a1.result == 5);
    CHECK(dstd::String(buf1, 5) == "ABCDE");

    char buf2[5] = {};
    auto a2 = runtime::io::read(fd, buf2, 5);
    CHECK(a2.await_ready());
    CHECK(a2.result == 5);
    CHECK(dstd::String(buf2, 5) == "FGHIJ");

    ::unlink(path.c_str());
}

// ============================================================================
// Positional read/write do NOT change file position
// ============================================================================

TEST_CASE("AsyncIO - pread does not change file position") {
    dstd::String data = "ABCDEFGHIJ";
    auto path = create_temp_file(data);

    auto fd_file = open_for_read(path);
    const int fd = fd_file.native_handle();

    // pread at offset 5
    char buf1[5] = {};
    auto a1 = runtime::io::pread(fd, buf1, 5, 5);
    CHECK(a1.await_ready());
    CHECK(a1.result == 5);
    CHECK(dstd::String(buf1, 5) == "FGHIJ");

    // File position should still be 0, sequential read should get "ABCDE"
    char buf2[5] = {};
    auto a2 = runtime::io::read(fd, buf2, 5);
    CHECK(a2.await_ready());
    CHECK(a2.result == 5);
    CHECK(dstd::String(buf2, 5) == "ABCDE");

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - pwrite does not change file position") {
    dstd::String path;
    dstd::String initial = "AAAAAAAAAA";
    const int fd = temp_file(path, initial);

    // Seek to position 0
    ::lseek(fd, 0, SEEK_SET);

    // pwrite at offset 5; should NOT change current position
    dstd::String patch = "BBB";
    auto a1 = runtime::io::pwrite(fd, patch.data(), patch.size(), 5);
    CHECK(a1.await_ready());
    CHECK(a1.result == static_cast<ssize_t>(patch.size()));

    // Sequential write at current position (0) should overwrite start
    dstd::String seq = "CC";
    auto a2 = runtime::io::write(fd, seq.data(), seq.size());
    CHECK(a2.await_ready());
    CHECK(a2.result == static_cast<ssize_t>(seq.size()));

    // Read back; expect "CCAAABBBAA"
    CHECK(text_of(fd, "CCAAABBBAA") == "CCAAABBBAA");

    ::unlink(path.c_str());
}

// ============================================================================
// Async tests (with executor + thread pool backend)
// ============================================================================

TEST_CASE("AsyncIO - async read with executor") {
    dstd::String data = "executor async read test data!";
    auto path = create_temp_file(data);

    Runtime rt(2);

    std::atomic<bool> success{false};
    dstd::String read_data;

    auto body = [&]() -> coro::CoroTask<void> {
        auto fd_file = open_for_read(path);
        const int fd = fd_file.native_handle();

        char buf[128] = {};
        ssize_t n = co_await runtime::io::pread(fd, buf, data.size(), 0);
        if (n == static_cast<ssize_t>(data.size())) {
            read_data.assign(buf, static_cast<std::size_t>(n));
            success.store(true);
        }

        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(success.load());
    CHECK(read_data == data);

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - async write with executor") {
    dstd::String path;
    ::close(temp_file(path));

    dstd::String data = "executor async write test!";

    Runtime rt(2);

    std::atomic<bool> success{false};

    auto body = [&]() -> coro::CoroTask<void> {
        auto fd_file = dstd::File::open(
            path, {.access = dstd::Access::Write,
                   .creation = dstd::Creation::TruncateExisting});
        REQUIRE(fd_file);
        const int fd = fd_file->native_handle();

        ssize_t n = co_await runtime::io::write(fd, data.data(), data.size());
        if (n == static_cast<ssize_t>(data.size())) {
            success.store(true);
        }

        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(success.load());

    // Read back and verify
    auto rfd_file = open_for_read(path);
    CHECK(text_of(rfd_file.native_handle(), data) == data);

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - async pread with executor") {
    dstd::String data = "ABCDEFGHIJKLMNOP";
    auto path = create_temp_file(data);

    Runtime rt(2);

    std::atomic<bool> success{false};
    dstd::String read_data;

    auto body = [&]() -> coro::CoroTask<void> {
        auto fd_file = open_for_read(path);
        const int fd = fd_file.native_handle();

        // Read 5 bytes from offset 4
        char buf[16] = {};
        ssize_t n = co_await runtime::io::pread(fd, buf, 5, 4);
        if (n == 5) {
            read_data.assign(buf, 5);
            success.store(true);
        }

        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(success.load());
    CHECK(read_data == "EFGHI");

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - async pwrite with executor") {
    dstd::String path;
    dstd::String initial = "AAAAAAAAAA";
    ::close(temp_file(path, initial));

    Runtime rt(2);

    std::atomic<bool> success{false};

    auto body = [&]() -> coro::CoroTask<void> {
        auto fd_file = dstd::File::open(path, {.access = dstd::Access::Write});
        REQUIRE(fd_file);
        const int fd = fd_file->native_handle();

        dstd::String patch = "BBB";
        ssize_t n =
            co_await runtime::io::pwrite(fd, patch.data(), patch.size(), 3);
        if (n == static_cast<ssize_t>(patch.size())) {
            success.store(true);
        }

        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(success.load());

    // Read back and verify
    auto rfd_file = open_for_read(path);
    CHECK(text_of(rfd_file.native_handle(), "AAABBBAAAA") == "AAABBBAAAA");

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - async write to pipe with executor") {
    int pipefd[2];
    REQUIRE(::pipe(pipefd) == 0);

    Runtime rt(2);

    dstd::String data = "async pipe write";
    CHECK(write_pipe_async(rt, pipefd[1], data));

    check_pipe_holds_and_close(pipefd, data);
}

TEST_CASE("AsyncIO - async open + pread + close lifecycle") {
    dstd::String data = "full lifecycle test";
    auto path = create_temp_file(data);

    Runtime rt(2);

    std::atomic<bool> success{false};
    dstd::String read_data;

    auto body = [&]() -> coro::CoroTask<void> {
        auto lifecycle =
            open_pread_close(path, data.size(), read_data, success);
        co_await lifecycle;
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(success.load());
    CHECK(read_data == data);

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - multiple concurrent async reads") {
    constexpr int N = 8;
    dstd::Vector<dstd::String> paths;
    dstd::Vector<dstd::String> expected;

    for (int i = 0; i < N; ++i) {
        dstd::String content =
            "file " + dstd::to_string(i) + " content that is unique";
        paths.push_back(create_temp_file(content));
        expected.push_back(content);
    }

    Runtime rt(4);

    std::atomic<int> completed{0};
    dstd::Vector<dstd::String> results(N);

    auto body = [&]() -> coro::CoroTask<void> {
        co_await coro::with_scope(
            [&](coro::Scope& scope) -> coro::CoroTask<void> {
                for (int i = 0; i < N; ++i) {
                    auto* path_ptr = &paths[i];
                    auto* expected_ptr = &expected[i];
                    auto* result_ptr = &results[i];
                    auto* completed_ptr = &completed;

                    scope.spawn([path_ptr, expected_ptr, result_ptr,
                                 completed_ptr]() -> coro::CoroTask<void> {
                        auto file = dstd::File::open(*path_ptr, {});
                        if (!file) co_return;
                        const int fd = file->native_handle();

                        char buf[256] = {};
                        ssize_t n = co_await runtime::io::pread(
                            fd, buf, expected_ptr->size(), 0);
                        if (n > 0) {
                            result_ptr->assign(buf,
                                               static_cast<std::size_t>(n));
                        }

                        completed_ptr->fetch_add(1);
                        co_return;
                    });
                }

                co_return;
            });
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(completed.load() == N);
    for (int i = 0; i < N; ++i) {
        CHECK(results[i] == expected[i]);
    }

    for (auto& p : paths) ::unlink(p.c_str());
}

TEST_CASE("AsyncIO - read error handling (invalid fd)") {
    auto awaitable = runtime::io::read(-1, nullptr, 0);
    // With no executor, sync fallback calls read(-1, ...) which fails
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result < 0);
}

TEST_CASE("AsyncIO - IoBackend::name() reports backend type") {
    Runtime rt(1);

    dstd::String backend_name;

    auto body = [&]() -> coro::CoroTask<void> {
        REQUIRE(coro::Executor::current() != nullptr);
        auto* backend = runtime::io::current_backend();
        REQUIRE(backend != nullptr);
        backend_name = backend->name();
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(!backend_name.empty());
    MESSAGE("Active I/O backend: ", backend_name);
    CHECK((backend_name == "threadpool" || backend_name == "io_uring" ||
           backend_name == "epoll+threadpool" ||
           backend_name == "kqueue+threadpool"));
}

TEST_CASE("AsyncIO - async read error handling with executor (invalid fd)") {
    Runtime rt(2);

    std::atomic<ssize_t> result{0};

    auto body = [&]() -> coro::CoroTask<void> {
        char buf[16] = {};
        ssize_t n = co_await runtime::io::read(-1, buf, 16);
        result.store(n);
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(result.load() < 0);
}

TEST_CASE("AsyncIO - large pread with executor") {
    // Write 1MB of data
    constexpr std::size_t SIZE = 1024 * 1024;
    dstd::String data(SIZE, 'A');
    for (std::size_t i = 0; i < SIZE; ++i) {
        data[i] = static_cast<char>('A' + (i % 26));
    }
    auto path = create_temp_file(data);

    Runtime rt(2);

    std::atomic<bool> success{false};

    auto body = [&]() -> coro::CoroTask<void> {
        auto fd_file = open_for_read(path);
        const int fd = fd_file.native_handle();

        dstd::Vector<char> buf(SIZE);
        ssize_t n = co_await runtime::io::pread(fd, buf.data(), SIZE, 0);
        if (n == static_cast<ssize_t>(SIZE) &&
            std::memcmp(buf.data(), data.data(), SIZE) == 0) {
            success.store(true);
        }

        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(success.load());

    ::unlink(path.c_str());
}

// ============================================================================
// Per-backend tests: force each backend and run the full lifecycle
// ============================================================================

/// Helper: run the open+pread+close lifecycle on a forced backend.
static void run_lifecycle_on_backend(runtime::io::IoBackendType type,
                                     dstd::StringView type_name) {
    dstd::String data = dstd::fmt<"backend test: {}">(type_name);
    auto path = create_temp_file(data);

    Runtime rt(ExecutorConfig{.thread_count = 2, .io_backend_type = type});

    std::atomic<bool> success{false};
    dstd::String read_data;
    dstd::String backend_name;

    auto body = [&]() -> coro::CoroTask<void> {
        REQUIRE(coro::Executor::current() != nullptr);
        auto* backend = runtime::io::current_backend();
        REQUIRE(backend != nullptr);
        backend_name = backend->name();

        auto lifecycle =
            open_pread_close(path, data.size(), read_data, success);
        co_await lifecycle;
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    MESSAGE("Backend requested: ", dstd::String(type_name),
            ", actual: ", backend_name);
    CHECK(success.load());
    CHECK(read_data == data);

    ::unlink(path.c_str());
}

/// Helper: run write to pipe on a forced backend (regression test).
static void run_pipe_write_on_backend(runtime::io::IoBackendType type,
                                      dstd::StringView type_name) {
    int pipefd[2];
    REQUIRE(::pipe(pipefd) == 0);

    Runtime rt(ExecutorConfig{.thread_count = 2, .io_backend_type = type});

    dstd::String data = dstd::fmt<"pipe write on {}">(type_name);
    CHECK(write_pipe_async(rt, pipefd[1], data));

    check_pipe_holds_and_close(pipefd, data);
}

TEST_CASE("AsyncIO - lifecycle on threadpool backend (forced)") {
    run_lifecycle_on_backend(runtime::io::IoBackendType::Threadpool,
                             "threadpool");
}

TEST_CASE("AsyncIO - pipe write on threadpool backend (forced)") {
    run_pipe_write_on_backend(runtime::io::IoBackendType::Threadpool,
                              "threadpool");
}

#ifdef __linux__
TEST_CASE("AsyncIO - lifecycle on epoll+threadpool backend (forced)") {
    run_lifecycle_on_backend(runtime::io::IoBackendType::EpollThreadpool,
                             "epoll+threadpool");
}

TEST_CASE("AsyncIO - pipe write on epoll+threadpool backend (forced)") {
    run_pipe_write_on_backend(runtime::io::IoBackendType::EpollThreadpool,
                              "epoll+threadpool");
}
#endif

#ifdef DFTRACER_UTILS_HAVE_IO_URING
TEST_CASE("AsyncIO - lifecycle on io_uring backend (forced)") {
    run_lifecycle_on_backend(runtime::io::IoBackendType::IoUring, "io_uring");
}

TEST_CASE("AsyncIO - pipe write on io_uring backend (forced)") {
    run_pipe_write_on_backend(runtime::io::IoBackendType::IoUring, "io_uring");
}
#endif

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__) || defined(__DragonFly__)
TEST_CASE("AsyncIO - lifecycle on kqueue+threadpool backend (forced)") {
    run_lifecycle_on_backend(runtime::io::IoBackendType::KqueueThreadpool,
                             "kqueue+threadpool");
}

TEST_CASE("AsyncIO - pipe write on kqueue+threadpool backend (forced)") {
    run_pipe_write_on_backend(runtime::io::IoBackendType::KqueueThreadpool,
                              "kqueue+threadpool");
}
#endif

// ============================================================================
// Scatter-gather I/O: readv / writev
// ============================================================================

TEST_CASE("AsyncIO - sync fallback: writev without executor") {
    dstd::String path;
    const int fd = temp_file(path);

    dstd::String p1 = "Hello, ";
    dstd::String p2 = "World!";
    const TwoPieces parts(p1, p2);

    auto awaitable = runtime::io::writev(fd, parts.pieces);
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == static_cast<ssize_t>(p1.size() + p2.size()));

    // Read back
    CHECK(text_of(fd, "Hello, World!") == "Hello, World!");

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - sync fallback: readv without executor") {
    dstd::String data = "ABCDEFGHIJ";
    auto path = create_temp_file(data);

    auto fd_file = open_for_read(path);
    const int fd = fd_file.native_handle();

    char buf1[5] = {};
    char buf2[5] = {};
    const runtime::io::Buffer parts[] = {{buf1, 5}, {buf2, 5}};

    auto awaitable = runtime::io::readv(fd, parts);
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == 10);
    CHECK(dstd::String(buf1, 5) == "ABCDE");
    CHECK(dstd::String(buf2, 5) == "FGHIJ");

    ::unlink(path.c_str());
}

// ============================================================================
// Scatter-gather positional I/O: preadv / pwritev
// ============================================================================

TEST_CASE("AsyncIO - sync fallback: pwritev without executor") {
    dstd::String path;
    dstd::String initial = "AAAAAAAAAA";
    const int fd = temp_file(path, initial);

    dstd::String p1 = "BB";
    dstd::String p2 = "CC";
    const TwoPieces parts(p1, p2);

    auto awaitable = runtime::io::pwritev(fd, parts.pieces, 3);
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == 4);

    CHECK(text_of(fd, "AAABBCCAAA") == "AAABBCCAAA");

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - sync fallback: preadv without executor") {
    dstd::String data = "ABCDEFGHIJ";
    auto path = create_temp_file(data);

    auto fd_file = open_for_read(path);
    const int fd = fd_file.native_handle();

    char buf1[3] = {};
    char buf2[4] = {};
    const runtime::io::Buffer parts[] = {{buf1, 3}, {buf2, 4}};

    auto awaitable = runtime::io::preadv(fd, parts, 2);
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == 7);
    CHECK(dstd::String(buf1, 3) == "CDE");
    CHECK(dstd::String(buf2, 4) == "FGHI");

    // File position should remain at 0
    char pos_buf[5] = {};
    ssize_t n = ::read(fd, pos_buf, 5);
    CHECK(dstd::String(pos_buf, static_cast<std::size_t>(n)) == "ABCDE");

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - writev to pipe (non-seekable fd)") {
    int pipefd[2];
    REQUIRE(::pipe(pipefd) == 0);

    dstd::String p1 = "pipe ";
    dstd::String p2 = "scatter";
    const TwoPieces parts(p1, p2);

    auto awaitable = runtime::io::writev(pipefd[1], parts.pieces);
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == static_cast<ssize_t>(p1.size() + p2.size()));

    char buf[64] = {};
    ssize_t n = ::read(pipefd[0], buf, sizeof(buf));
    CHECK(dstd::String(buf, static_cast<std::size_t>(n)) == "pipe scatter");

    ::close(pipefd[0]);
    ::close(pipefd[1]);
}

// ============================================================================
// lseek
// ============================================================================

TEST_CASE("AsyncIO - sync fallback: lseek without executor") {
    dstd::String data = "ABCDEFGHIJ";
    auto path = create_temp_file(data);

    auto fd_file = open_for_read(path);
    const int fd = fd_file.native_handle();

    // Seek to offset 5
    auto awaitable = runtime::io::lseek(fd, 5, SEEK_SET);
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == 5);

    // Sequential read should start from offset 5
    char buf[5] = {};
    ssize_t n = ::read(fd, buf, 5);
    CHECK(dstd::String(buf, static_cast<std::size_t>(n)) == "FGHIJ");

    // Seek relative
    auto a2 = runtime::io::lseek(fd, -3, SEEK_CUR);
    CHECK(a2.await_ready());
    CHECK(a2.result == 7);

    // Seek to end
    auto a3 = runtime::io::lseek(fd, 0, SEEK_END);
    CHECK(a3.await_ready());
    CHECK(a3.result == static_cast<ssize_t>(data.size()));

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - lseek on pipe fails (expected ESPIPE)") {
    int pipefd[2];
    REQUIRE(::pipe(pipefd) == 0);

    auto awaitable = runtime::io::lseek(pipefd[0], 0, SEEK_SET);
    CHECK(awaitable.await_ready());
    CHECK(awaitable.result == -ESPIPE);

    ::close(pipefd[0]);
    ::close(pipefd[1]);
}

// ============================================================================
// sendfile
// ============================================================================

TEST_CASE("AsyncIO - sync fallback: sendfile without executor") {
    dstd::String data = "sendfile test data for zero-copy";
    auto path = create_temp_file(data);

    auto in_fd_file = open_for_read(path);
    const int in_fd = in_fd_file.native_handle();

    // Create output pipe to receive the data
    int pipefd[2];
    REQUIRE(::pipe(pipefd) == 0);

    auto awaitable = runtime::io::sendfile(pipefd[1], in_fd, 0, data.size());
    CHECK(awaitable.await_ready());

    // Close write end so read won't block if sendfile failed
    // (macOS sendfile requires a socket destination).
    ::close(pipefd[1]);

    if (awaitable.result == static_cast<ssize_t>(data.size())) {
        char buf[128] = {};
        ssize_t n = ::read(pipefd[0], buf, sizeof(buf));
        CHECK(dstd::String(buf, static_cast<std::size_t>(n)) == data);
    }

    ::close(pipefd[0]);
    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - sendfile with offset") {
    dstd::String data = "0123456789ABCDEF";
    auto path = create_temp_file(data);

    auto in_fd_file = open_for_read(path);
    const int in_fd = in_fd_file.native_handle();

    int pipefd[2];
    REQUIRE(::pipe(pipefd) == 0);

    // Send 6 bytes starting at offset 10
    auto awaitable = runtime::io::sendfile(pipefd[1], in_fd, 10, 6);
    CHECK(awaitable.await_ready());

    // Close write end so read won't block if sendfile failed.
    ::close(pipefd[1]);

    if (awaitable.result == 6) {
        char buf[64] = {};
        ssize_t n = ::read(pipefd[0], buf, sizeof(buf));
        CHECK(dstd::String(buf, static_cast<std::size_t>(n)) == "ABCDEF");
    }

    ::close(pipefd[0]);
    ::unlink(path.c_str());
}

// ============================================================================
// Async tests with executor for new ops
// ============================================================================

TEST_CASE("AsyncIO - async readv/writev with executor") {
    dstd::String path;
    ::close(temp_file(path));

    Runtime rt(2);

    std::atomic<bool> success{false};

    auto body = [&]() -> coro::CoroTask<void> {
        auto fd_file = dstd::File::open(
            path, {.access = dstd::Access::ReadWrite,
                   .creation = dstd::Creation::TruncateExisting});
        REQUIRE(fd_file);
        const int fd = fd_file->native_handle();

        // writev
        dstd::String p1 = "Hello, ";
        dstd::String p2 = "World!";
        const TwoPieces parts(p1, p2);

        ssize_t wn = co_await runtime::io::writev(fd, parts.pieces);
        REQUIRE(wn == static_cast<ssize_t>(p1.size() + p2.size()));

        // preadv at offset 0
        char b1[7] = {};
        char b2[6] = {};
        const runtime::io::Buffer room[] = {{b1, 7}, {b2, 6}};

        ssize_t rn = co_await runtime::io::preadv(fd, room, 0);
        if (rn == 13 && dstd::String(b1, 7) == "Hello, " &&
            dstd::String(b2, 6) == "World!") {
            success.store(true);
        }

        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(success.load());

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - async lseek + read with executor") {
    dstd::String data = "ABCDEFGHIJ";
    auto path = create_temp_file(data);

    Runtime rt(2);

    std::atomic<bool> success{false};

    auto body = [&]() -> coro::CoroTask<void> {
        auto fd_file = open_for_read(path);
        const int fd = fd_file.native_handle();

        ssize_t pos = co_await runtime::io::lseek(fd, 5, SEEK_SET);
        REQUIRE(pos == 5);

        char buf[5] = {};
        ssize_t n = co_await runtime::io::read(fd, buf, 5);
        if (n == 5 && dstd::String(buf, 5) == "FGHIJ") {
            success.store(true);
        }

        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(success.load());

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - async sendfile with executor") {
    dstd::String data = "async sendfile test data";
    auto path = create_temp_file(data);

    Runtime rt(2);

    int pipefd[2];
    REQUIRE(::pipe(pipefd) == 0);

    std::atomic<bool> success{false};

    auto body = [&]() -> coro::CoroTask<void> {
        auto in_fd_file = open_for_read(path);
        const int in_fd = in_fd_file.native_handle();

        ssize_t n =
            co_await runtime::io::sendfile(pipefd[1], in_fd, 0, data.size());
        if (n == static_cast<ssize_t>(data.size())) {
            success.store(true);
        }

        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));

    // Close write end so read won't block if sendfile failed
    // (macOS sendfile requires a socket destination, not a pipe).
    ::close(pipefd[1]);

    if (success.load()) {
        char buf[128] = {};
        ssize_t n = ::read(pipefd[0], buf, sizeof(buf));
        CHECK(dstd::String(buf, static_cast<std::size_t>(n)) == data);
    }

    ::close(pipefd[0]);
    ::unlink(path.c_str());
}
TEST_CASE("AsyncIO - open_file opens a file for async pread") {
    dstd::String data = "open_file test data";
    auto path = create_temp_file(data);

    Runtime rt(2);

    dstd::String read_data;

    auto body = [&]() -> coro::CoroTask<void> {
        auto file = co_await runtime::io::open_file(path, {});
        REQUIRE(file);
        char buf[64] = {};
        ssize_t n = co_await runtime::io::pread(file->native_handle(), buf,
                                                data.size(), 0);
        REQUIRE(n == static_cast<ssize_t>(data.size()));
        read_data.assign(buf, static_cast<std::size_t>(n));
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(read_data == data);

    ::unlink(path.c_str());
}

TEST_CASE("AsyncIO - open_file reports NotFound for a missing file") {
    Runtime rt(2);

    bool is_not_found = false;

    auto body = [&]() -> coro::CoroTask<void> {
        auto file = co_await runtime::io::open_file(
            "/tmp/dftracer_io_open_file_missing_path", {});
        is_not_found =
            !file && file.error().condition() == dstd::Condition::NotFound;
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(is_not_found);
}

namespace {

void set_flag(runtime::io::IoOp& op) noexcept {
    static_cast<std::atomic<bool>*>(op.context)->store(true);
}

bool wait_for(const std::atomic<bool>& flag) {
    for (int i = 0; i < 2000 && !flag; ++i) ::usleep(1000);
    return flag;
}

/// A read of a pipe on a pool of one thread.
class PoolRead {
   public:
    PoolRead() {
        REQUIRE(::pipe(ends_) == 0);
        REQUIRE(pool.start().has_value());
    }
    ~PoolRead() {
        pool.stop();
        ::close(ends_[0]);
        ::close(ends_[1]);
    }
    PoolRead(const PoolRead&) = delete;
    PoolRead& operator=(const PoolRead&) = delete;

    void put_byte() { REQUIRE(::write(ends_[1], "x", 1) == 1); }
    void take_byte() {
        char byte = 0;
        REQUIRE(::read(ends_[0], &byte, 1) == 1);
    }

    void start() {
        op_.kind = runtime::io::IoOpKind::Read;
        op_.handle = ends_[0];
        op_.buffer = &byte_;
        op_.length = 1;
        op_.complete = &set_flag;
        op_.context = &has_ended;
        pool.submit(op_);
        pool.flush();
    }

    /// Its result. A read that no cancel ends gets a byte in the end.
    std::int64_t result() {
        if (!wait_for(has_ended)) put_byte();
        REQUIRE(wait_for(has_ended));
        return op_.result;
    }

    runtime::io::ThreadPoolBackend pool{1};
    std::atomic<bool> has_ended{false};

   private:
    int ends_[2] = {-1, -1};
    char byte_ = 0;
    runtime::io::IoOp op_{};
};

std::atomic<int> g_signals{0};

}  // namespace

TEST_CASE("AsyncIO - a cancel ends a read that a signal interrupted") {
    PoolRead read;
    std::atomic<bool> has_thread{false};
    pthread_t thread{};
    runtime::io::IoOp who{};
    who.kind = runtime::io::IoOpKind::Call;
    who.call = [](void* to) noexcept -> std::int64_t {
        *static_cast<pthread_t*>(to) = ::pthread_self();
        return 0;
    };
    who.call_context = &thread;
    who.complete = &set_flag;
    who.context = &has_thread;
    read.pool.submit(who);
    read.pool.flush();
    REQUIRE(wait_for(has_thread));

    struct sigaction counted{};
    struct sigaction before{};
    counted.sa_handler = [](int) { ++g_signals; };
    REQUIRE(::sigaction(SIGUSR1, &counted, &before) == 0);
    read.start();
    ::usleep(50 * 1000);
    for (int sent = 1; sent <= 5; ++sent) {
        REQUIRE(::pthread_kill(thread, SIGUSR1) == 0);
        for (int i = 0; i < 2000 && g_signals < sent; ++i) ::usleep(1000);
        CHECK(g_signals == sent);
        ::usleep(5 * 1000);
    }
    CHECK_FALSE(read.has_ended);
    read.pool.cancel_pending();
    CHECK(read.result() == -ECANCELED);
    ::sigaction(SIGUSR1, &before, nullptr);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("AsyncIO - a close is not one of the probed operations") {
    dftu_utils_test::PlannedFault fault(
        dftu_utils_test::FileCall::IoOp,
        dftu_utils_test::FileFault::Interrupted);
    const int fd = ::dup(STDERR_FILENO);
    auto op = runtime::io::close(fd);
    CHECK(runtime::io::run_blocking(op) == 0);
    CHECK_FALSE(fault.was_taken());
    CHECK(::fcntl(fd, F_GETFD) == -1);
}

namespace {

PoolRead* g_read = nullptr;

void empty_and_cancel() {
    g_read->take_byte();
    g_read->pool.cancel_pending();
}

}  // namespace

TEST_CASE("AsyncIO - an interrupted read waits again before the next try") {
    PoolRead read;
    g_read = &read;
    read.put_byte();
    dftu_utils_test::PlannedFault fault(dftu_utils_test::FileCall::IoOp,
                                        dftu_utils_test::FileFault::Interrupted,
                                        0, &empty_and_cancel);
    read.start();
    CHECK(read.result() == -ECANCELED);
    CHECK(fault.was_taken());
}

TEST_CASE("AsyncIO - an interrupted file operation is tried again") {
    using namespace dftracer::utils::runtime;
    using dftu_utils_test::FileCall;
    using dftu_utils_test::FileFault;
    using dftu_utils_test::PlannedFault;
    dstd::String path;
    const int fd = temp_file(path, "0123456789");
    // Runs `op` with an interrupted first try.
    const auto interrupted = [](io::IoAwaitable op) {
        PlannedFault fault(FileCall::IoOp, FileFault::Interrupted);
        CHECK(op.await_ready());
        CHECK(fault.was_taken());
        return op.result;
    };
    char buf[16];
    io::Buffer part[] = {{buf, 4}};
    CHECK(interrupted(io::pread(fd, buf, 4, 2)) == 4);
    CHECK(interrupted(io::preadv(fd, part, 2)) == 4);
    CHECK(dstd::StringView(buf, 4) == "2345");
    CHECK(interrupted(io::pwrite(fd, "ab", 2, 0)) == 2);
    part[0].size = 2;
    CHECK(interrupted(io::pwritev(fd, part, 2)) == 2);
    CHECK(interrupted(io::lseek(fd, 0, SEEK_SET)) == 0);
    CHECK(interrupted(io::read(fd, buf, 4)) == 4);
    CHECK(dstd::StringView(buf, 4) == "ab23");
    CHECK(interrupted(io::write(fd, "cd", 2)) == 2);
    CHECK(interrupted(io::fsync(fd)) == 0);
    CHECK(interrupted(io::ftruncate(fd, 8)) == 0);
    CHECK(text_of(fd, "ab23cd67") == "ab23cd67");
#if defined(__linux__)
    const std::int64_t grown = interrupted(io::fallocate(fd, 0, 0, 9));
    CHECK((grown == 0 || grown == -EOPNOTSUPP));
#endif
    auto open = io::open(path.c_str());
    {
        PlannedFault fault(FileCall::IoOp, FileFault::Interrupted);
        CHECK(open.await_ready());
        CHECK(fault.was_taken());
    }
    auto opened = open.await_resume();
    REQUIRE(opened);

    const auto closed = [&](FileFault fault, io::IoAwaitable op, int file) {
        PlannedFault close(FileCall::Close, fault);
        CHECK(op.await_ready());
        CHECK(close.was_taken());
        CHECK(::fcntl(file, F_GETFD) == -1);
        return op.result;
    };
    const int file = opened->release();
    CHECK(closed(FileFault::Interrupted, io::close(file), file) == 0);
    CHECK(closed(FileFault::Failed, io::close(fd), fd) == -EIO);
    const int socket = ::socket(AF_INET, SOCK_STREAM, 0);
    CHECK(closed(FileFault::Interrupted, io::close_socket(socket), socket) ==
          0);
    // A server ends its wait on EINTR.
    PlannedFault fault(FileCall::IoOp, FileFault::Interrupted);
    auto accepting = io::accept(-1);
    CHECK(io::run_blocking(accepting) == -EINTR);
    CHECK(fault.was_taken());
    ::unlink(path.c_str());
}

#ifdef DFTRACER_UTILS_HAVE_IO_URING
TEST_CASE("AsyncIO - an interrupted completion of io_uring") {
    using namespace dftracer::utils::runtime;
    using dftu_utils_test::FileCall;
    using dftu_utils_test::FileFault;
    using dftu_utils_test::PlannedFault;
    Runtime rt(ExecutorConfig{.thread_count = 2,
                              .io_backend_type = io::IoBackendType::IoUring});
    io::IoBackend& backend = rt.executor()->io_backend();
    if (!dstd::StringView(backend.name()).starts_with("io_uring")) {
        MESSAGE("no io_uring here");
        return;
    }
    dstd::String path;
    const int fd = temp_file(path, "0123456789");
    // From a worker, on its ring.
    const auto on_worker = [&](const auto& make, FileCall call,
                               FileFault fault) {
        PlannedFault planned(call, fault);
        std::int64_t result = -1;
        const auto body = [&]() -> coro::CoroTask<void> {
            io::IoAwaitable op = make();
            result = co_await op;
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(planned.was_taken());
        return result;
    };
    // From a thread with no ring, on the one of the backend.
    const auto from_here = [&](const auto& make, FileCall call,
                               FileFault fault) {
        io::IoOp op = make();
        PlannedFault planned(call, fault);
        std::atomic<bool> has_ended{false};
        op.complete = &set_flag;
        op.context = &has_ended;
        backend.submit(op);
        backend.flush();
        REQUIRE(wait_for(has_ended));
        CHECK(planned.was_taken());
        return op.result;
    };
    const auto check = [&](const auto& run) {
        constexpr auto Interrupted = FileFault::Interrupted;
        char buf[4] = {};
        CHECK(run([&] { return io::pwrite(fd, "abcd", 4, 2); }, FileCall::IoOp,
                  Interrupted) == 4);
        CHECK(run([&] { return io::pread(fd, buf, 4, 1); }, FileCall::IoOp,
                  Interrupted) == 4);
        CHECK(dstd::StringView(buf, 4) == "1abc");
        CHECK(run([&] { return io::fsync(fd); }, FileCall::IoOp, Interrupted) ==
              0);
        for (const FileFault fault : {Interrupted, FileFault::Failed}) {
            const int copy = ::dup(fd);
            CHECK(run([&] { return io::close(copy); }, FileCall::Close,
                      fault) == (fault == Interrupted ? 0 : -EIO));
            CHECK(::fcntl(copy, F_GETFD) == -1);
        }
        const int socket = ::socket(AF_INET, SOCK_STREAM, 0);
        CHECK(run([&] { return io::close_socket(socket); }, FileCall::Close,
                  Interrupted) == 0);
        CHECK(::fcntl(socket, F_GETFD) == -1);
    };
    check(on_worker);
    check(from_here);

    // The first try finds no file, and the second one does.
    static const char* s_late = nullptr;
    const dstd::String late = dstd::fmt<"{}.late">(path);
    s_late = late.c_str();
    {
        PlannedFault planned(FileCall::IoOp, FileFault::Interrupted, 0,
                             [] { ::close(::creat(s_late, 0600)); });
        std::atomic<bool> has_ended{false};
        io::IoOp op;
        op.kind = io::IoOpKind::Open;
        op.path = s_late;
        std::construct_at(&op.open);
        op.complete = &set_flag;
        op.context = &has_ended;
        backend.submit(op);
        backend.flush();
        REQUIRE(wait_for(has_ended));
        CHECK(planned.was_taken());
        CHECK(op.result == 0);
        CHECK(::close(op.handle) == 0);
    }
    ::unlink(s_late);
    ::close(fd);
    ::unlink(path.c_str());
}
#endif
#endif
