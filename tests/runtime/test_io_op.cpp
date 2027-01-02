// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <arpa/inet.h>
#include <dftracer/utils/common/scratch.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/io_backend.h>
#include <dftracer/utils/runtime/io/io_uring_backend.h>
#include <dftracer/utils/runtime/io/ops.h>
#include <dftracer/utils/runtime/io/ops_posix.h>
#include <dftracer/utils/runtime/io/thread_pool_backend.h>
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/runtime/scheduler/thread_pool_executor.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <file_faults.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>

#ifdef __linux__
#include <sys/epoll.h>
#include <sys/xattr.h>
#endif

#include <atomic>
#include <cerrno>
#include <chrono>
#include <coroutine>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <utility>

using namespace dftracer::utils;

namespace {

using runtime::io::BlockingFn;
using runtime::io::IoOp;
using runtime::io::IoOpKind;

// A folder on a local disk, or an empty path.
dstd::Path local_disk() {
    const auto& roots = common::local_spill_roots();
    for (const dstd::Path& root : roots)
        if (dstd::fs::create_directories(root).has_value()) return root;
    return {};
}

class TempFile {
   public:
    TempFile() : TempFile(dstd::fs::temp_directory()) {}
    explicit TempFile(dstd::PathView folder) {
        fd_ = ::mkstemp(
            dftu_utils_test::temp_template(path_, folder, "dftu_io_op_XXXXXX"));
        REQUIRE(fd_ >= 0);
    }
    ~TempFile() {
        ::close(fd_);
        ::unlink(path_);
    }
    int fd() const { return fd_; }

   private:
    char path_[512];
    int fd_ = -1;
};

class TempDir {
   public:
    TempDir() : TempDir(dstd::fs::temp_directory()) {}
    explicit TempDir(dstd::PathView folder)
        : dir_(dftu_utils_test::make_temp_dir("dftu_io_dir_", folder)) {}
    dstd::Path join(dstd::StringView name) const { return dir_.path() / name; }

   private:
    dstd::TempDir dir_;
};

void write_text(dstd::PathView path, dstd::StringView text) {
    const int fd = ::open(dstd::String(path.str()).c_str(),
                          O_WRONLY | O_CREAT | O_TRUNC, 0644);
    REQUIRE(fd >= 0);
    const auto length = static_cast<ssize_t>(text.size());
    REQUIRE(::write(fd, text.data(), text.size()) == length);
    ::close(fd);
}

dstd::String read_text(dstd::PathView path) {
    char buffer[256] = {};
    const int fd = ::open(dstd::String(path.str()).c_str(), O_RDONLY);
    if (fd < 0) return dstd::String("<missing>");
    const ssize_t got = ::read(fd, buffer, sizeof(buffer) - 1);
    ::close(fd);
    return got < 0 ? dstd::String("<unreadable>") : dstd::String(buffer);
}

bool is_on_disk(dstd::PathView path) {
    return ::access(dstd::String(path.str()).c_str(), F_OK) == 0;
}

struct Write {
    IoOp op;
    std::atomic<int>* done = nullptr;
    std::atomic<int>* bad = nullptr;
    std::uint32_t value = 0;
};

void write_done(IoOp& op) noexcept {
    auto* write = static_cast<Write*>(op.context);
    if (op.result != static_cast<ssize_t>(sizeof(write->value))) {
        write->bad->fetch_add(1, std::memory_order_relaxed);
    }
    write->done->fetch_add(1, std::memory_order_release);
}

// Only a hang reaches this.
constexpr int HANG_MS = 60000;

bool wait_true(const std::atomic<bool>& flag, int milliseconds) {
    for (int waited = 0; waited < milliseconds; ++waited) {
        if (flag.load(std::memory_order_acquire)) return true;
        ::usleep(1000);
    }
    return flag.load(std::memory_order_acquire);
}

void wait_for(const std::atomic<int>& count, int target) {
    while (count.load(std::memory_order_acquire) != target) ::usleep(100);
}

Runtime make_runtime(runtime::io::IoBackendType type) {
    return Runtime(ExecutorConfig{.thread_count = 4, .io_backend_type = type});
}

void check_thread_that_exits(runtime::io::IoBackendType type) {
    Runtime rt = make_runtime(type);
    runtime::io::IoBackend& backend = rt.executor()->io_backend();
    TempFile file;
    constexpr int THREADS = 16;
    constexpr int PER_THREAD = 256;
    dstd::Vector<Write> writes(THREADS * PER_THREAD);
    std::atomic<int> done{0};
    std::atomic<int> bad{0};
    dstd::Vector<dstd::Thread> threads;
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < PER_THREAD; ++i) {
                const int index = t * PER_THREAD + i;
                Write& write = writes[static_cast<std::size_t>(index)];
                write.done = &done;
                write.bad = &bad;
                write.value = static_cast<std::uint32_t>(index);
                write.op.kind = IoOpKind::Pwrite;
                write.op.handle = file.fd();
                write.op.buffer = &write.value;
                write.op.length = sizeof(write.value);
                write.op.offset = static_cast<std::int64_t>(
                    static_cast<std::size_t>(index) * sizeof(write.value));
                write.op.complete = &write_done;
                write.op.context = &write;
                backend.submit(write.op);
            }
            backend.flush();
        });
    }
    for (dstd::Thread& thread : threads) thread.join();
    wait_for(done, THREADS * PER_THREAD);
    CHECK(bad.load() == 0);
    for (int index = 0; index < THREADS * PER_THREAD; ++index) {
        std::uint32_t value = 0;
        const ssize_t got = ::pread(file.fd(), &value, sizeof(value),
                                    static_cast<off_t>(index) * 4);
        REQUIRE(got == static_cast<ssize_t>(sizeof(value)));
        REQUIRE(value == static_cast<std::uint32_t>(index));
    }
}

coro::CoroTask<void> read_one(int fd, std::uint32_t index,
                              std::atomic<int>& bad) {
    std::uint32_t value = 0;
    const ssize_t got = co_await runtime::io::pread(fd, &value, sizeof(value),
                                                    index * sizeof(value));
    if (got != static_cast<ssize_t>(sizeof(value)) || value != index) {
        bad.fetch_add(1, std::memory_order_relaxed);
    }
}

void check_more_ops_than_ring(runtime::io::IoBackendType type) {
    constexpr std::uint32_t OPS = 4000;
    TempFile file;
    for (std::uint32_t i = 0; i < OPS; ++i) {
        REQUIRE(::pwrite(file.fd(), &i, sizeof(i),
                         static_cast<off_t>(i * sizeof(i))) ==
                static_cast<ssize_t>(sizeof(i)));
    }
    Runtime rt = make_runtime(type);
    std::atomic<int> bad{0};
    dftu_utils_test::ok(rt.block_on(
        coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
            for (std::uint32_t i = 0; i < OPS; ++i) {
                scope.spawn(read_one(file.fd(), i, bad));
            }
            co_return;
        })));
    CHECK(bad.load() == 0);
}

struct Chunked {
    IoOp op;
    runtime::io::IoBackend* backend = nullptr;
    const char* data = nullptr;
    std::size_t size = 0;
    std::size_t sent = 0;
    std::atomic<int>* done = nullptr;
};

void chunk_done(IoOp& op) noexcept {
    auto* chunked = static_cast<Chunked*>(op.context);
    if (op.result > 0) chunked->sent += static_cast<std::size_t>(op.result);
    if (op.result <= 0 || chunked->sent == chunked->size) {
        chunked->done->store(1, std::memory_order_release);
        return;
    }
    op.buffer = const_cast<char*>(chunked->data) + chunked->sent;
    op.length = 1;
    op.offset = static_cast<std::int64_t>(chunked->sent);
    chunked->backend->submit(op);
    chunked->backend->flush();
}

void check_callback_submits_again(runtime::io::IoBackendType type) {
    Runtime rt = make_runtime(type);
    TempFile file;
    static const char TEXT[] = "one byte at a time";
    std::atomic<int> done{0};
    Chunked chunked;
    chunked.backend = &rt.executor()->io_backend();
    chunked.data = TEXT;
    chunked.size = sizeof(TEXT) - 1;
    chunked.done = &done;
    chunked.op.kind = IoOpKind::Pwrite;
    chunked.op.handle = file.fd();
    chunked.op.buffer = const_cast<char*>(TEXT);
    chunked.op.length = 1;
    chunked.op.complete = &chunk_done;
    chunked.op.context = &chunked;
    chunked.backend->submit(chunked.op);
    chunked.backend->flush();
    wait_for(done, 1);
    CHECK(chunked.sent == chunked.size);
    char read_back[sizeof(TEXT)] = {};
    REQUIRE(::pread(file.fd(), read_back, chunked.size, 0) ==
            static_cast<ssize_t>(chunked.size));
    CHECK(std::strcmp(read_back, TEXT) == 0);
}

std::int64_t note_thread(void* context) noexcept {
    *static_cast<dstd::Thread::Id*>(context) = dstd::Thread::current_id();
    return 0;
}

void check_call_runs_off_worker(runtime::io::IoBackendType type) {
    Runtime rt = make_runtime(type);
    dstd::Thread::Id worker{};
    dstd::Thread::Id called{};
    auto body = [&]() -> coro::CoroTask<void> {
        worker = dstd::Thread::current_id();
        BlockingFn fn = &note_thread;
        co_await runtime::io::call(fn, &called);
    };
    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(called != worker);
}

struct PeerRead {
    IoOp op;
    char byte = 0;
    std::atomic<int>* done = nullptr;
};

void peer_read_done(IoOp& op) noexcept {
    static_cast<PeerRead*>(op.context)
        ->done->fetch_add(1, std::memory_order_release);
}

// Written only against the public header, apart from the syscall helper.
class CountingBackend final : public runtime::io::IoBackend {
   public:
    explicit CountingBackend(std::atomic<int>& ops) : ops_(ops) {}
    dstd::Result<void> start() override { return {}; }
    void stop() override {}
    void submit(IoOp& op) override {
        ops_.fetch_add(1, std::memory_order_relaxed);
        op.result = runtime::io::run_blocking(op);
        op.complete(op);
    }
    std::size_t poll(int) override { return 0; }
    dstd::String name() const override { return "counting"; }

   private:
    std::atomic<int>& ops_;
};

dstd::UniquePtr<runtime::io::IoBackend> make_counting(void* context) {
    return dstd::make_unique<CountingBackend>(
        *static_cast<std::atomic<int>*>(context));
}

// fsync goes to the kernel's own workers, so it never ends inside the submit.
coro::CoroTask<void> sync_many(int fd, int rounds, std::atomic<int>& bad) {
    std::uint32_t value = 7;
    for (int i = 0; i < rounds; ++i) {
        const ssize_t put =
            co_await runtime::io::pwrite(fd, &value, sizeof(value), 0);
        if (put != static_cast<ssize_t>(sizeof(value))) {
            bad.fetch_add(1, std::memory_order_relaxed);
        }
        const ssize_t synced = co_await runtime::io::fsync(fd);
        if (synced != 0) bad.fetch_add(1, std::memory_order_relaxed);
    }
}

void sync_done(IoOp& op) noexcept {
    static_cast<std::atomic<int>*>(op.context)
        ->fetch_add(op.result == 0 ? 1 : 1000, std::memory_order_release);
}

struct Completion {
    dstd::Thread::Id thread{};
    std::atomic<bool> done{false};
};

void note_done(IoOp& op) noexcept {
    auto* completion = static_cast<Completion*>(op.context);
    completion->thread = dstd::Thread::current_id();
    completion->done.store(true, std::memory_order_release);
}

#ifdef DFTRACER_UTILS_HAVE_IO_URING
// The path of a kernel with no timed enter, whatever this kernel is.
dstd::UniquePtr<runtime::io::IoBackend> make_no_timed_enter(void*) {
    return dstd::make_unique<runtime::io::IoUringBackend>(
        4, runtime::io::IoPoolOptions{}, IORING_FEAT_EXT_ARG);
}

dstd::UniquePtr<runtime::io::IoBackend> make_ring(void*) {
    return dstd::make_unique<runtime::io::IoUringBackend>();
}

bool has_ring() {
#ifdef DFTRACER_UTILS_VALGRIND_MODE
    // Valgrind before 3.23 keeps its thread lock while a thread waits in
    // io_uring_enter, so a completion that needs another thread never comes.
    return false;
#else
    runtime::io::IoUringBackend backend;
    return backend.probe();
#endif
}

/// Runs `body(backend, done)` on an io_uring backend that has no timed enter,
/// with one read of an empty pipe pending, and then lets that read end.
template <class Body>
void run_with_pending_read(Body body) {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    Runtime rt(ExecutorConfig{.thread_count = 1,
                              .io_backend_factory = &make_no_timed_enter});
    runtime::io::IoBackend& backend = rt.executor()->io_backend();
    REQUIRE(backend.name() == "io_uring");
    int fds[2];
    REQUIRE(::pipe(fds) == 0);
    char byte = 0;
    std::atomic<int> done{0};
    IoOp op;
    op.kind = IoOpKind::Pread;
    op.handle = fds[0];
    op.buffer = &byte;
    op.length = 1;
    op.offset = -1;
    op.complete = &sync_done;
    op.context = &done;
    auto run = [&]() -> coro::CoroTask<void> {
        backend.submit(op);
        backend.flush();
        body(backend, done);
        co_return;
    };
    dftu_utils_test::ok(rt.block_on(run()));
    REQUIRE(::write(fds[1], "x", 1) == 1);
    while (done.load(std::memory_order_acquire) == 0) ::usleep(100);
    ::close(fds[0]);
    ::close(fds[1]);
}
#endif

constexpr runtime::io::IoBackendType TYPES[] = {
    runtime::io::IoBackendType::Threadpool, runtime::io::IoBackendType::Auto};

#ifdef DFTRACER_UTILS_HAVE_IO_URING
constexpr std::uint64_t kind_bit(IoOpKind kind) {
    return std::uint64_t{1} << static_cast<unsigned>(kind);
}

constexpr std::uint64_t FILE_KINDS =
    kind_bit(IoOpKind::Ftruncate) | kind_bit(IoOpKind::Statx) |
    kind_bit(IoOpKind::Unlink) | kind_bit(IoOpKind::Rename) |
    kind_bit(IoOpKind::Mkdir) | kind_bit(IoOpKind::Fallocate) |
    kind_bit(IoOpKind::Fadvise) | kind_bit(IoOpKind::SyncFileRange) |
    kind_bit(IoOpKind::Splice) | kind_bit(IoOpKind::Openat2) |
    kind_bit(IoOpKind::Linkat) | kind_bit(IoOpKind::Symlinkat) |
    kind_bit(IoOpKind::Getxattr) | kind_bit(IoOpKind::Setxattr) |
    kind_bit(IoOpKind::Fgetxattr) | kind_bit(IoOpKind::Fsetxattr) |
    kind_bit(IoOpKind::Socket) | kind_bit(IoOpKind::Connect) |
    kind_bit(IoOpKind::Bind) | kind_bit(IoOpKind::Listen) |
    kind_bit(IoOpKind::Shutdown) | kind_bit(IoOpKind::Sendmsg) |
    kind_bit(IoOpKind::Recvmsg) | kind_bit(IoOpKind::Tee) |
    kind_bit(IoOpKind::Pipe) | kind_bit(IoOpKind::Madvise) |
    kind_bit(IoOpKind::Waitid) | kind_bit(IoOpKind::FutexWait) |
    kind_bit(IoOpKind::FutexWake) | kind_bit(IoOpKind::FutexWaitv) |
    kind_bit(IoOpKind::EpollCtl) | kind_bit(IoOpKind::EpollWait) |
    kind_bit(IoOpKind::PollAdd) | kind_bit(IoOpKind::Rmdir) |
    kind_bit(IoOpKind::CloseSocket) | kind_bit(IoOpKind::Sendv);

// The ring hides every file op, so each one takes the thread pool.
dstd::UniquePtr<runtime::io::IoBackend> make_pool_for_files(void*) {
    return dstd::make_unique<runtime::io::IoUringBackend>(
        4, runtime::io::IoPoolOptions{}, 0, FILE_KINDS);
}
#endif

// The body runs on each backend, and on a ring that sends the file ops to the
// pool when the kernel has a ring.
template <class Body>
void on_each_backend(Body body) {
    for (const auto type : TYPES) {
        Runtime rt = make_runtime(type);
        body(rt);
    }
#ifdef DFTRACER_UTILS_HAVE_IO_URING
    if (has_ring()) {
        Runtime rt(ExecutorConfig{.thread_count = 4,
                                  .io_backend_factory = &make_pool_for_files});
        body(rt);
    } else {
        MESSAGE("skipped the pool run: needs the io_uring backend");
    }
#endif
}

}  // namespace

TEST_CASE("io op: writes outlive the thread that submitted them") {
    for (const auto type : TYPES) check_thread_that_exits(type);
}

TEST_CASE("io op: more operations than the ring holds all end") {
    for (const auto type : TYPES) check_more_ops_than_ring(type);
}

TEST_CASE("io op: a completion may submit the operation again") {
    for (const auto type : TYPES) check_callback_submits_again(type);
}

TEST_CASE("io op: a blocking call leaves the worker") {
    for (const auto type : TYPES) check_call_runs_off_worker(type);
}

TEST_CASE("io op: a user backend from the options runs the operations") {
    std::atomic<int> ops{0};
    TempFile file;
    const char text[] = "abc";
    REQUIRE(::pwrite(file.fd(), text, 3, 0) == 3);
    Runtime rt(ExecutorConfig{.thread_count = 2,
                              .io_backend_factory = &make_counting,
                              .io_backend_context = &ops});
    CHECK(rt.executor()->io_backend().name() == "counting");
    char read_back[4] = {};
    ssize_t got = 0;
    auto body = [&]() -> coro::CoroTask<void> {
        got = co_await runtime::io::pread(file.fd(), read_back, 3, 0);
    };
    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(got == 3);
    CHECK(std::strcmp(read_back, "abc") == 0);
    CHECK(ops.load() == 1);
}

TEST_CASE("io op: a cached read on a worker ends inside its flush") {
    // Not the temp directory, which can be tmpfs: a read there goes to a kernel
    // worker.
    const dstd::Path disk = local_disk();
    if (disk.empty()) {
        MESSAGE("skipped: needs a local disk");
        return;
    }
    TempFile file(disk.c_str());
    char data[64] = {};
    REQUIRE(::pwrite(file.fd(), data, sizeof(data), 0) ==
            static_cast<ssize_t>(sizeof(data)));
    Runtime rt(ExecutorConfig{.thread_count = 1});
    runtime::io::IoBackend& backend = rt.executor()->io_backend();
    if (backend.name() != "io_uring") {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    dstd::Thread::Id worker{};
    Completion completed;
    auto body = [&]() -> coro::CoroTask<void> {
        worker = dstd::Thread::current_id();
        IoOp op;
        op.kind = IoOpKind::Pread;
        op.handle = file.fd();
        op.buffer = data;
        op.length = sizeof(data);
        op.complete = &note_done;
        op.context = &completed;
        backend.submit(op);
        backend.flush();
        const bool inside_flush =
            completed.done.load(std::memory_order_acquire);
        // The op lives in this frame, so it must end before the frame does.
        while (!completed.done.load(std::memory_order_acquire)) {
            backend.flush();
            backend.poll(0);
        }
        CHECK(inside_flush);
        CHECK(completed.thread == worker);
        CHECK(op.result == static_cast<ssize_t>(sizeof(data)));
        co_return;
    };
    dftu_utils_test::ok(rt.block_on(body()));
}

TEST_CASE("io op: a read on tmpfs gives the right bytes") {
    if (::access("/dev/shm", W_OK) != 0) {
        MESSAGE("skipped: needs a writable /dev/shm");
        return;
    }
    TempFile file("/dev/shm");
    const char text[] = "tmpfs";
    REQUIRE(::pwrite(file.fd(), text, sizeof(text), 0) ==
            static_cast<ssize_t>(sizeof(text)));
    Runtime rt(ExecutorConfig{.thread_count = 2});
    char read_back[sizeof(text)] = {};
    ssize_t got = 0;
    auto body = [&]() -> coro::CoroTask<void> {
        got = co_await runtime::io::pread(file.fd(), read_back,
                                          sizeof(read_back), 0);
    };
    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(got == static_cast<ssize_t>(sizeof(text)));
    CHECK(std::strcmp(read_back, text) == 0);
}

TEST_CASE("io op: a parked worker resumes when its own fsync ends") {
    TempFile file;
    std::atomic<int> bad{0};
    Runtime rt(ExecutorConfig{.thread_count = 1});
    dftu_utils_test::ok(rt.block_on(sync_many(file.fd(), 200, bad)));
    CHECK(bad.load() == 0);
}

TEST_CASE("io op: a completion arrives while its worker never reaps") {
    // One worker, which spins here without leaving the slice, so only the
    // sysmon can reap its ring.
    TempFile file;
    Runtime rt(ExecutorConfig{.thread_count = 1});
    runtime::io::IoBackend& backend = rt.executor()->io_backend();
    std::atomic<int> done{0};
    bool arrived = false;
    auto body = [&]() -> coro::CoroTask<void> {
        IoOp op;
        op.kind = IoOpKind::Fsync;
        op.handle = file.fd();
        op.complete = &sync_done;
        op.context = &done;
        backend.submit(op);
        backend.flush();
        for (int waited = 0; waited < HANG_MS; ++waited) {
            if (done.load(std::memory_order_acquire) != 0) {
                arrived = true;
                break;
            }
            ::usleep(1000);
        }
        // Past this point the op must have ended, as it lives in this frame.
        while (done.load(std::memory_order_acquire) == 0) ::usleep(1000);
        co_return;
    };
    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(arrived);
    CHECK(done.load() == 1);
}

// Rounds of one operation that starts itself again in its completion.
struct Chain {
    IoOp op;
    runtime::io::IoBackend* backend = nullptr;
    int length = 0;
    int left = 0;
    std::atomic<int> started{0};
    std::atomic<int> ended{0};
    // With another kind than the first one, each step takes the other kind.
    IoOpKind first;
    IoOpKind second;
    dstd::fs::FileStat stat;
    dstd::Thread::Id thief;
    int stolen = 0;

    Chain(IoOpKind kind, IoOpKind other, int fd, int steps)
        : length(steps), first(kind), second(other) {
        op.handle = fd;
        prepare(kind);
        op.context = this;
        op.complete = &Chain::again;
    }

    void prepare(IoOpKind kind) {
        op.kind = kind;
        if (kind == IoOpKind::Fstat) {
            op.stat = &stat;
        } else {
            op.buffer = &stat;
            op.length = 1;
        }
    }

    void start_round() {
        left = length;
        const int round = ended.load(std::memory_order_acquire) + 1;
        submit();
        started.store(round, std::memory_order_release);
    }

    void submit() {
        backend->submit(op);
        backend->flush();
    }

    static void again(IoOp& op) noexcept {
        Chain& own = *static_cast<Chain*>(op.context);
        if (--own.left == 0) {
            own.ended.fetch_add(1, std::memory_order_acq_rel);
            return;
        }
        if (own.thief == dstd::Thread::current_id()) ++own.stolen;
        own.prepare(op.kind == own.first ? own.second : own.first);
        own.submit();
    }

    // How often the backend counted nothing while a round was under way.
    int count_misses(int rounds) const {
        for (int missed = 0;;) {
            const int before = started.load(std::memory_order_acquire);
            const std::size_t count = backend->in_flight();
            const int after = ended.load(std::memory_order_acquire);
            if (after == rounds) return missed;
            if (count == 0 && after < before) ++missed;
        }
    }
};

TEST_CASE("io op: work that a completion starts on a thread pool is counted") {
    // A write at the file position, a stat and an fsync run on different
    // threads.
    for (const IoOpKind other : {IoOpKind::Write, IoOpKind::Fsync}) {
        CAPTURE(static_cast<int>(other));
        TempFile file;
        // Outlives the runtime, whose threads may still return from a
        // completion.
        Chain chain(other, IoOpKind::Fstat, file.fd(), 60000);
        Runtime rt(ExecutorConfig{.thread_count = 1});
        chain.backend = &rt.executor()->io_backend();
        chain.start_round();
        CHECK(chain.count_misses(1) == 0);
    }
}

TEST_CASE("io op: a retired worker's writes all end") {
    // A thread's exit makes the kernel cancel what it submitted, and a ring it
    // destroyed never completes anything, so a worker must drain first.
    TempFile file;
    std::atomic<int> bad{0};
    Runtime rt(ExecutorConfig{.thread_count = 8});
    auto* pool = dynamic_cast<ThreadPoolExecutor*>(rt.executor());
    REQUIRE(pool != nullptr);
    std::atomic<bool> stop{false};
    dstd::Thread churn([&] {
        // The newest goes first, so each batch must run long enough for the new
        // workers to take tasks and open rings.
        while (!stop.load(std::memory_order_acquire)) {
            for (int i = 0; i < 6; ++i) pool->add_worker();
            ::usleep(2000);
            for (int i = 0; i < 6; ++i) pool->retire_worker();
        }
    });
    dftu_utils_test::ok(rt.block_on(
        coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
            for (int task = 0; task < 64; ++task) {
                scope.spawn(sync_many(file.fd(), 128, bad));
            }
            co_return;
        })));
    stop.store(true, std::memory_order_release);
    churn.join();
    CHECK(bad.load() == 0);
}

TEST_CASE("io op: new work wakes a worker parked on its own ring") {
    Runtime rt(ExecutorConfig{.thread_count = 1});
    runtime::io::IoBackend& backend = rt.executor()->io_backend();
    if (backend.name() != "io_uring") {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    int fds[2];
    REQUIRE(::pipe(fds) == 0);
    // Offset -1 reads at the file position, so this waits for the writer and
    // holds the worker's ring in flight for the whole test.
    char byte = 0;
    std::atomic<int> done{0};
    IoOp op;
    op.kind = IoOpKind::Pread;
    op.handle = fds[0];
    op.buffer = &byte;
    op.length = 1;
    op.offset = -1;
    op.complete = &sync_done;
    op.context = &done;
    auto start = [&]() -> coro::CoroTask<void> {
        backend.submit(op);
        backend.flush();
        co_return;
    };
    dftu_utils_test::ok(rt.block_on(start()));

    constexpr int ROUNDS = 100;
    int ran = 0;
    const auto began = dstd::steady_now();
    for (int i = 0; i < ROUNDS; ++i) {
        ::usleep(2000);
        auto step = [&]() -> coro::CoroTask<void> {
            ++ran;
            co_return;
        };
        dftu_utils_test::ok(rt.block_on(step()));
    }
    const auto elapsed = dstd::steady_now() - began;
    CHECK(ran == ROUNDS);
    // A lost wake costs each round the park timeout of 256 ms.
    CHECK(elapsed < std::chrono::seconds(12));

    REQUIRE(::write(fds[1], "x", 1) == 1);
    while (done.load(std::memory_order_acquire) == 0) ::usleep(100);
    ::close(fds[0]);
    ::close(fds[1]);
}

#ifdef DFTRACER_UTILS_HAVE_IO_URING
TEST_CASE("io op: work that a completion starts on a ring is counted") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    constexpr int ROUNDS = 3000;
    TempFile file;
    Chain chain(IoOpKind::Fsync, IoOpKind::Fsync, file.fd(), 4);
    Runtime rt(
        ExecutorConfig{.thread_count = 1, .io_backend_factory = &make_ring});
    runtime::io::IoBackend& backend = rt.executor()->io_backend();
    REQUIRE(backend.name() == "io_uring");
    chain.backend = &backend;
    // The walk over the rings reads the ring of the thief first and the one of
    // the starter last, with many unused places between them.
    std::atomic<int> attached{0};
    dstd::Thread starter([&] {
        backend.attach_thread();
        attached.store(1, std::memory_order_release);
        while (attached.load(std::memory_order_acquire) != 2)
            std::this_thread::yield();
        for (int round = 0; round < ROUNDS; ++round) {
            chain.start_round();
            // Never polls, so another thread ends what is on its ring. The
            // rare flush is for a request that the kernel refused.
            for (int turn = 1;
                 chain.ended.load(std::memory_order_acquire) <= round; ++turn) {
                if (turn % 1000000 == 0) backend.flush();
                std::this_thread::yield();
            }
        }
        backend.detach_thread();
    });
    while (attached.load(std::memory_order_acquire) != 1)
        std::this_thread::yield();
    // Each call takes one more place.
    for (int i = 0; i < 200; ++i) backend.attach_thread();
    dstd::Thread thief([&] {
        backend.attach_thread();
        chain.thief = dstd::Thread::current_id();
        attached.store(2, std::memory_order_release);
        while (chain.ended.load(std::memory_order_acquire) != ROUNDS)
            backend.poll(0);
        backend.detach_thread();
    });
    CHECK(chain.count_misses(ROUNDS) == 0);
    starter.join();
    thief.join();
    backend.detach_thread();
    CHECK(chain.stolen > 0);
}

namespace {

struct RepeatedRead {
    IoOp op;
    runtime::io::IoBackend* backend = nullptr;
    bool is_repeated = false;
    char byte = 0;
    Completion ended;
};

void repeat_read(IoOp& op) noexcept {
    auto* read = static_cast<RepeatedRead*>(op.context);
    if (read->is_repeated) {
        read->is_repeated = false;
        read->backend->submit(op);
        read->backend->flush();
        return;
    }
    read->ended.thread = dstd::Thread::current_id();
    read->ended.done.store(true, std::memory_order_release);
}

}  // namespace

TEST_CASE("io op: what the drain of another ring submits goes to the owner") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    RepeatedRead read;
#if DFTRACER_UTILS_TEST_PROBES
    dstd::Optional<dftu_utils_test::PlannedFault> fault;
#endif
    SUBCASE("a completion that submits again") { read.is_repeated = true; }
#if DFTRACER_UTILS_TEST_PROBES
    SUBCASE("an interrupted operation") {
        fault.emplace(dftu_utils_test::FileCall::IoOp,
                      dftu_utils_test::FileFault::Interrupted);
    }
#endif
    runtime::io::IoUringBackend backend;
    REQUIRE(backend.probe());
    REQUIRE(backend.start().has_value());
    int fds[2];
    REQUIRE(::pipe(fds) == 0);
    // Offset -1 reads at the file position, so each read waits for its byte.
    read.backend = &backend;
    read.op.kind = IoOpKind::Pread;
    read.op.handle = fds[0];
    read.op.buffer = &read.byte;
    read.op.length = 1;
    read.op.offset = -1;
    read.op.complete = &repeat_read;
    read.op.context = &read;

    std::atomic<bool> is_waiting{false};
    std::atomic<bool> is_drained{false};
    dstd::Thread submitter([&] {
        backend.attach_thread();
        backend.submit(read.op);
        backend.flush();
        is_waiting.store(true, std::memory_order_release);
        while (!is_drained.load(std::memory_order_acquire)) ::usleep(100);
        backend.detach_thread();
    });
    while (!is_waiting.load(std::memory_order_acquire)) ::usleep(100);
    CHECK(::write(fds[1], "a", 1) == 1);

    dstd::Thread::Id thief_id{};
    bool has_ended_early = true;
    std::size_t reaped = 0;
    ssize_t written = 0;
    dstd::Thread thief([&] {
        thief_id = dstd::Thread::current_id();
        backend.attach_thread();
        // Never reaps when the submitter got no ring of its own.
        for (int i = 0; i < 100000 && reaped == 0; ++i) {
            reaped = backend.poll(0);
            if (reaped == 0) ::usleep(100);
        }
        is_drained.store(true, std::memory_order_release);
        has_ended_early = read.ended.done.load(std::memory_order_acquire);
        written = ::write(fds[1], "b", 1);
        // Ends here what sits on the ring of this thread.
        backend.detach_thread();
    });
    thief.join();
    submitter.join();
    CHECK(reaped == 1);
    CHECK_FALSE(has_ended_early);
    REQUIRE(written == 1);
    while (backend.in_flight() != 0) ::usleep(100);
    CHECK(read.ended.done.load(std::memory_order_acquire));
    CHECK(read.ended.thread != thief_id);
    CHECK(read.op.result == 1);
    CHECK(read.byte == 'b');
    backend.stop();
    ::close(fds[0]);
    ::close(fds[1]);
}

TEST_CASE("io op: a ring that lacks a feature does not pass the probe") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    runtime::io::IoUringBackend no_position(4, {}, IORING_FEAT_RW_CUR_POS);
    CHECK_FALSE(no_position.probe());
    runtime::io::IoUringBackend no_timed_enter(4, {}, IORING_FEAT_EXT_ARG);
    CHECK(no_timed_enter.probe());
}

namespace {

constexpr std::size_t PAGE_BYTES = 4096;

struct RingCase {
    IoOp op;
    dstd::Path from;
    dstd::Path to;
    runtime::io::Statx out{};
    alignas(4) std::uint32_t word = 0;
    int fds[2] = {-1, -1};
    int socket_fd = -1;
    void* page = MAP_FAILED;
    std::atomic<bool> done{false};

    RingCase() = default;
    RingCase(const RingCase&) = delete;
    RingCase& operator=(const RingCase&) = delete;
    ~RingCase() {
        for (const int fd : fds) {
            if (fd >= 0) ::close(fd);
        }
        if (socket_fd >= 0) ::close(socket_fd);
        if (page != MAP_FAILED) ::munmap(page, PAGE_BYTES);
    }
};

void ring_case_done(IoOp& op) noexcept {
    static_cast<RingCase*>(op.context)
        ->done.store(true, std::memory_order_release);
}

void fill_ring_case(RingCase& c, IoOpKind kind, const TempDir& dir) {
    c.op.kind = kind;
    c.op.complete = &ring_case_done;
    c.op.context = &c;
    c.from = dir.join("from");
    c.to = dir.join("to");
    switch (kind) {
        case IoOpKind::Statx:
            write_text(c.from, "x");
            c.op.path = c.from.c_str();
            c.op.handle = AT_FDCWD;
            c.op.statx_mask = runtime::io::STATX_BASIC_MASK;
            c.op.statx_out = &c.out;
            break;
        case IoOpKind::Mkdir:
            c.op.path = c.from.c_str();
            c.op.mode = 0755;
            break;
        case IoOpKind::Unlink:
            write_text(c.from, "x");
            c.op.path = c.from.c_str();
            break;
        case IoOpKind::Rmdir:
            REQUIRE(::mkdir(c.from.c_str(), 0755) == 0);
            c.op.path = c.from.c_str();
            break;
        case IoOpKind::CloseSocket:
            c.op.socket = ::socket(AF_INET, SOCK_STREAM, 0);
            REQUIRE(c.op.socket >= 0);
            break;
        case IoOpKind::Linkat:
            write_text(c.from, "x");
            c.op.handle = AT_FDCWD;
            c.op.out_fd = AT_FDCWD;
            c.op.path = c.from.c_str();
            c.op.path2 = c.to.c_str();
            break;
        case IoOpKind::Symlinkat:
            c.op.handle = AT_FDCWD;
            c.op.path = c.from.c_str();
            c.op.path2 = c.to.c_str();
            break;
        case IoOpKind::Madvise:
            c.page = ::mmap(nullptr, PAGE_BYTES, PROT_READ | PROT_WRITE,
                            MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
            REQUIRE(c.page != MAP_FAILED);
            c.op.buffer = c.page;
            c.op.length = PAGE_BYTES;
            c.op.flags = MADV_WILLNEED;
            break;
        case IoOpKind::Pipe:
            c.op.pipe_fds = c.fds;
            c.op.flags = O_CLOEXEC;
            break;
        case IoOpKind::FutexWake:
            c.op.futex = &c.word;
            c.op.offset = 1;
            c.op.futex_mask = runtime::io::IO_FUTEX_MATCH_ANY;
            c.op.flags = static_cast<int>(runtime::io::IO_FUTEX_SIZE_U32 |
                                          runtime::io::IO_FUTEX_PRIVATE);
            break;
        case IoOpKind::Write:
            c.fds[0] = ::open(c.to.c_str(), O_CREAT | O_WRONLY, 0644);
            REQUIRE(c.fds[0] >= 0);
            c.op.handle = c.fds[0];
            c.op.buffer = &c.word;
            c.op.length = sizeof(c.word);
            break;
        case IoOpKind::Listen:
            c.socket_fd = ::socket(AF_INET, SOCK_STREAM, 0);
            REQUIRE(c.socket_fd >= 0);
            c.op.socket = c.socket_fd;
            c.op.flags = 1;
            break;
        default:
            write_text(c.from, "x");
            c.op.path = c.from.c_str();
            c.op.path2 = c.to.c_str();
            break;
    }
}

struct BusyCall {
    IoOp op;
    std::atomic<bool> started{false};
    std::atomic<bool> release{false};
    std::atomic<bool> gave_up{false};
    std::atomic<bool> done{false};
};

// Bounded, so a lost release cannot hang the test.
std::int64_t hold_pool_thread(void* context) noexcept {
    auto* call = static_cast<BusyCall*>(context);
    call->started.store(true, std::memory_order_release);
    for (int waited = 0;
         waited < HANG_MS && !call->release.load(std::memory_order_acquire);
         ++waited) {
        ::usleep(1000);
    }
    call->gave_up.store(!call->release.load(std::memory_order_acquire),
                        std::memory_order_release);
    return 0;
}

void busy_call_done(IoOp& op) noexcept {
    static_cast<BusyCall*>(op.context)
        ->done.store(true, std::memory_order_release);
}

dstd::UniquePtr<runtime::io::IoBackend> make_one_thread_ring(void* context) {
    return dstd::make_unique<runtime::io::IoUringBackend>(
        1, runtime::io::IoPoolOptions{}, 0,
        *static_cast<std::uint64_t*>(context));
}

// Whether the op ended while the backend's one pool thread was held. The op
// ends in the end either way.
bool ends_while_pool_busy(IoOpKind kind, std::uint64_t masked_kinds,
                          int window_ms, ssize_t& result) {
    Runtime rt(ExecutorConfig{.thread_count = 1,
                              .io_backend_factory = &make_one_thread_ring,
                              .io_backend_context = &masked_kinds});
    runtime::io::IoBackend& backend = rt.executor()->io_backend();
    TempDir dir;
    RingCase c;
    fill_ring_case(c, kind, dir);
    BusyCall busy;
    busy.op.kind = IoOpKind::Call;
    busy.op.call = &hold_pool_thread;
    busy.op.call_context = &busy;
    busy.op.complete = &busy_call_done;
    busy.op.context = &busy;
    backend.submit(busy.op);
    backend.flush();
    const bool held = wait_true(busy.started, HANG_MS);
    backend.submit(c.op);
    backend.flush();
    const bool ended = held && wait_true(c.done, window_ms) &&
                       !busy.gave_up.load(std::memory_order_acquire);
    busy.release.store(true, std::memory_order_release);
    while (!busy.done.load(std::memory_order_acquire) ||
           !c.done.load(std::memory_order_acquire)) {
        ::usleep(100);
    }
    result = c.op.result;
    return ended;
}

}  // namespace

namespace {

constexpr unsigned SQ_IDLE_MS = 1;

dstd::UniquePtr<runtime::io::IoBackend> make_sq_polled(void* context) {
    return dstd::make_unique<runtime::io::IoUringBackend>(
        4, runtime::io::IoPoolOptions{}, *static_cast<unsigned*>(context), 0U,
        SQ_IDLE_MS);
}

// Sleeps past the idle time each round, so the kernel thread must be woken.
coro::CoroTask<int> run_after_idle(const TempDir& dir, int rounds) {
    const dstd::Path file = dir.join("polled");
    const dstd::Path sub = dir.join("polled_dir");
    write_text(file, "polled");
    int good = 0;
    for (int i = 0; i < rounds; ++i) {
        ::usleep(20000);
        auto opened = co_await runtime::io::open(file.c_str());
        const int fd = opened ? opened->release() : -1;
        char buffer[6] = {};
        const ssize_t got =
            co_await runtime::io::pread(fd, buffer, sizeof(buffer), 0);
        const ssize_t closed = co_await runtime::io::close(fd);
        const ssize_t made = co_await runtime::io::mkdir(sub.c_str());
        const ssize_t removed = co_await runtime::io::rmdir(sub.c_str());
        if (fd >= 0 && got == 6 && closed == 0 && made == 0 && removed == 0) {
            ++good;
        }
    }
    co_return good;
}

coro::CoroTask<void> polled_reader(int fd, std::atomic<int>& good) {
    for (int i = 0; i < 200; ++i) {
        char buffer[6] = {};
        const ssize_t got = co_await runtime::io::pread(fd, buffer, 6, 0);
        if (got == 6) good.fetch_add(1, std::memory_order_relaxed);
    }
}

}  // namespace

TEST_CASE("io op: a polled ring runs ops after its kernel thread sleeps") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    unsigned masked = 0;
    Runtime rt(ExecutorConfig{.thread_count = 2,
                              .io_backend_factory = &make_sq_polled,
                              .io_backend_context = &masked});
    auto& backend =
        static_cast<runtime::io::IoUringBackend&>(rt.executor()->io_backend());
    if (!backend.is_sq_polled()) {
        MESSAGE("skipped: this kernel refuses SQPOLL");
        return;
    }
    TempDir dir;
    CHECK(dftu_utils_test::ok(rt.block_on(run_after_idle(dir, 5))) == 5);
    // More requests at once than the SQ holds, to reach the wait for SQ room.
    const dstd::Path file = dir.join("polled");
    const int fd = ::open(file.c_str(), O_RDONLY);
    REQUIRE(fd >= 0);
    std::atomic<int> good{0};
    dftu_utils_test::ok(rt.block_on(
        coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
            for (int i = 0; i < 400; ++i) scope.spawn(polled_reader(fd, good));
            co_return;
        })));
    ::close(fd);
    CHECK(good.load() == 400 * 200);
}

TEST_CASE(
    "io op: a full SQ on a polled ring waits for room and loses nothing") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    runtime::io::uring::Ring ring;
    // The backend asks for this feature too, and runs without SQPOLL if absent.
    if (!ring.init(8, IORING_SETUP_SQPOLL, SQ_IDLE_MS) ||
        (ring.features() & IORING_FEAT_SQPOLL_NONFIXED) == 0) {
        MESSAGE(
            "skipped: this kernel has no SQPOLL that the backend would use");
        return;
    }
    unsigned submitted = 0;
    for (int round = 0; round < 50; ++round) {
        // Nothing reaches the kernel before the enter, so the SQ is full.
        unsigned filled = 0;
        while (struct io_uring_sqe* sqe = ring.get_sqe()) {
            runtime::io::uring::prep_nop(sqe);
            ++filled;
        }
        REQUIRE(filled > 0);
        submitted += filled;
        REQUIRE(ring.enter(false) == static_cast<int>(filled));
        // The wait for room ended, so the next round finds a free entry.
        struct io_uring_sqe* next = ring.get_sqe();
        REQUIRE(next != nullptr);
        runtime::io::uring::prep_nop(next);
        ++submitted;
        REQUIRE(ring.enter(false) == 1);
        unsigned reaped = 0;
        while (reaped < submitted) {
            ring.flush_completions();
            if (ring.peek_cqe() == nullptr) {
                ::usleep(100);
                continue;
            }
            ring.cqe_seen();
            ++reaped;
        }
        submitted = 0;
    }
}

TEST_CASE("io op: a kernel without unfixed files on SQPOLL runs without it") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    unsigned masked = IORING_FEAT_SQPOLL_NONFIXED;
    Runtime rt(ExecutorConfig{.thread_count = 2,
                              .io_backend_factory = &make_sq_polled,
                              .io_backend_context = &masked});
    auto& backend =
        static_cast<runtime::io::IoUringBackend&>(rt.executor()->io_backend());
    CHECK_FALSE(backend.is_sq_polled());
    TempDir dir;
    CHECK(dftu_utils_test::ok(rt.block_on(run_after_idle(dir, 1))) == 1);
}

TEST_CASE("io op: completions past a full CQ show after a flush") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    runtime::io::uring::Ring ring;
    REQUIRE(ring.init(2));
    const unsigned cq_entries = ring.cq_entries();
    unsigned accepted = 0;
    while (accepted <= cq_entries) {
        for (int i = 0; i < 2; ++i) {
            struct io_uring_sqe* sqe = ring.get_sqe();
            REQUIRE(sqe != nullptr);
            runtime::io::uring::prep_nop(sqe);
        }
        const int taken = ring.enter(false);
        REQUIRE(taken == 2);
        accepted += static_cast<unsigned>(taken);
    }
    unsigned reaped = 0;
    for (int rounds = 0; rounds < 8 && reaped < accepted; ++rounds) {
        while (ring.peek_cqe() != nullptr) {
            ring.cqe_seen();
            ++reaped;
        }
        ring.flush_completions();
    }
    CHECK(reaped == accepted);
    CHECK(reaped > cq_entries);
}

TEST_CASE("io op: file ops end on the ring while the pool thread is busy") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    runtime::io::IoUringBackend kernel;
    REQUIRE(kernel.probe());
    constexpr IoOpKind KINDS[] = {
        IoOpKind::Statx,   IoOpKind::Mkdir,  IoOpKind::Unlink,
        IoOpKind::Rename,  IoOpKind::Linkat, IoOpKind::Symlinkat,
        IoOpKind::Madvise, IoOpKind::Pipe,   IoOpKind::FutexWake,
        IoOpKind::Listen,  IoOpKind::Rmdir,  IoOpKind::CloseSocket};
    int tested = 0;
    for (const IoOpKind kind : KINDS) {
        if (!kernel.has_opcode(kind)) continue;
        ++tested;
        ssize_t on_ring = 1;
        CHECK(ends_while_pool_busy(kind, 0, HANG_MS / 2, on_ring));
        CHECK(on_ring == 0);
        // Red check: with the kind hidden it waits for the pool thread.
        ssize_t on_pool = 1;
        CHECK_FALSE(ends_while_pool_busy(kind, kind_bit(kind), 300, on_pool));
        CHECK(on_pool == 0);
    }
    MESSAGE("kinds tested on the ring: " << tested);
    if (!kernel.has_opcode(IoOpKind::Mkdir)) {
        MESSAGE("nothing was proved: the kernel has no mkdirat opcode");
    }
}

TEST_CASE("io op: a sequential file write ends while the pool thread is busy") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    ssize_t written = 0;
    // Shorter than the hold, so a write that waits for it fails the test.
    CHECK(ends_while_pool_busy(IoOpKind::Write, 0, HANG_MS / 2, written));
    CHECK(written == 4);
}

TEST_CASE("io op: a sequential read that fails in part repeats no bytes") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    // Not the temp directory, which can be tmpfs: it moves the position.
    const dstd::Path disk = local_disk();
    if (disk.empty()) {
        MESSAGE("skipped: needs a local disk");
        return;
    }
    TempFile file(disk.c_str());
    char pages[4][PAGE_BYTES];
    for (int i = 0; i < 4; ++i) std::memset(pages[i], 'a' + i, PAGE_BYTES);
    REQUIRE(::pwrite(file.fd(), pages, sizeof(pages), 0) ==
            static_cast<ssize_t>(sizeof(pages)));
    REQUIRE(::fsync(file.fd()) == 0);
    // Has a size and no space on the disk.
    TempFile sparse(disk.c_str());
    REQUIRE(::ftruncate(sparse.fd(), sizeof(pages)) == 0);
    // The kernel copies one page and then meets memory it may not write, as it
    // meets a bad sector.
    const auto step = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
    REQUIRE(step >= PAGE_BYTES);
    void* const memory = ::mmap(nullptr, 2 * step, PROT_READ | PROT_WRITE,
                                MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    REQUIRE(memory != MAP_FAILED);
    char* const closed = static_cast<char*>(memory) + step;
    REQUIRE(::mprotect(closed, step, PROT_NONE) == 0);
    char* const target = closed - PAGE_BYTES;
    for (const bool is_vectored : {false, true}) {
        CAPTURE(is_vectored);
        REQUIRE(::lseek(file.fd(), 0, SEEK_SET) == 0);
        ssize_t first = 0;
        ssize_t second = 0;
        char next = 0;
        const auto read_twice = [&]() -> coro::CoroTask<void> {
            const runtime::io::Buffer part[] = {{target, 2 * PAGE_BYTES}};
            const runtime::io::Buffer rest[] = {{&next, 1}};
            if (is_vectored) {
                first = co_await runtime::io::readv(file.fd(), part);
                second = co_await runtime::io::readv(file.fd(), rest);
            } else {
                first = co_await runtime::io::read(file.fd(), target,
                                                   2 * PAGE_BYTES);
                second = co_await runtime::io::read(file.fd(), &next, 1);
            }
        };
        Runtime rt = make_runtime(runtime::io::IoBackendType::IoUring);
        dftu_utils_test::ok(rt.block_on(read_twice()));
        CHECK(first == static_cast<ssize_t>(PAGE_BYTES));
        CHECK(second == 1);
        CHECK(next == 'b');

        const auto read_sparse = [&]() -> coro::CoroTask<void> {
            const runtime::io::Buffer part[] = {{target, 2 * PAGE_BYTES}};
            if (is_vectored)
                first = co_await runtime::io::readv(sparse.fd(), part);
            else
                first = co_await runtime::io::read(sparse.fd(), target,
                                                   2 * PAGE_BYTES);
        };
        REQUIRE(::lseek(sparse.fd(), 0, SEEK_SET) == 0);
        dftu_utils_test::ok(rt.block_on(read_sparse()));
        CHECK(first == static_cast<ssize_t>(PAGE_BYTES));
        CHECK(::lseek(sparse.fd(), 0, SEEK_CUR) ==
              static_cast<off_t>(PAGE_BYTES));
    }
    ::munmap(memory, 2 * step);
}

#ifdef __linux__
TEST_CASE("io op: sequential direct reads reach the end of the file") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    const dstd::Path disk = local_disk();
    if (disk.empty()) {
        MESSAGE("skipped: needs a local disk");
        return;
    }
    TempDir dir(disk);
    const dstd::Path path = dir.join("direct");
    alignas(PAGE_BYTES) static char page[PAGE_BYTES];
    const dstd::String text(3 * PAGE_BYTES, 'd');
    write_text(path, text);
    const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECT);
    if (fd < 0) {
        MESSAGE("skipped: the file system has no direct reads");
        return;
    }
    ssize_t total = 0;
    ssize_t last = 0;
    const auto read_all = [&]() -> coro::CoroTask<void> {
        // Bounded, so a position that never moves cannot hang the test.
        for (int i = 0; i < 10; ++i) {
            last = co_await runtime::io::read(fd, page, sizeof(page));
            if (last <= 0) break;
            total += last;
        }
    };
    {
        Runtime rt = make_runtime(runtime::io::IoBackendType::IoUring);
        dftu_utils_test::ok(rt.block_on(read_all()));
    }
    ::close(fd);
    CHECK(last == 0);
    CHECK(total == static_cast<ssize_t>(text.size()));
}
#endif

TEST_CASE(
    "io op: a masked kind is not a ring opcode, and the others follow the "
    "kernel") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    runtime::io::IoUringBackend all;
    REQUIRE(all.probe());
    runtime::io::IoUringBackend masked(4, {}, 0,
                                       kind_bit(IoOpKind::Statx) |
                                           kind_bit(IoOpKind::Unlink) |
                                           kind_bit(IoOpKind::PollAdd));
    REQUIRE(masked.probe());
    CHECK_FALSE(masked.has_opcode(IoOpKind::Statx));
    CHECK_FALSE(masked.has_opcode(IoOpKind::Unlink));
    CHECK(all.has_opcode(IoOpKind::PollAdd));
    CHECK_FALSE(masked.has_opcode(IoOpKind::PollAdd));
    CHECK(masked.has_opcode(IoOpKind::Tee) == all.has_opcode(IoOpKind::Tee));
    CHECK(masked.has_opcode(IoOpKind::Mkdir) ==
          all.has_opcode(IoOpKind::Mkdir));
    CHECK(masked.has_opcode(IoOpKind::Pread));
    CHECK_FALSE(masked.has_opcode(IoOpKind::Fstat));
    CHECK_FALSE(masked.has_opcode(IoOpKind::Call));
}

TEST_CASE("io op: a timed park ends with nothing done, with no timed enter") {
    run_with_pending_read(
        [](runtime::io::IoBackend& backend, std::atomic<int>& done) {
            // Each round must arm a new timeout, so the last one reaped must
            // not read as an operation.
            for (int round = 0; round < 8; ++round) {
                void* token = backend.prepare_park();
                REQUIRE(token != nullptr);
                const auto began = dstd::steady_now();
                backend.park(token, 20);
                const auto elapsed = dstd::steady_now() - began;
                backend.finish_park(token);
                // Each timeout expired before the next arms, so none ends it
                // early.
                CHECK(elapsed >= std::chrono::milliseconds(20));
                CHECK(elapsed < std::chrono::seconds(10));
                CHECK(done.load(std::memory_order_acquire) == 0);
            }
            // The expired timeouts leave the ring free for the next operation.
            TempFile file;
            Completion synced;
            IoOp op;
            op.kind = IoOpKind::Fsync;
            op.handle = file.fd();
            op.complete = &note_done;
            op.context = &synced;
            backend.submit(op);
            backend.flush();
            const auto limit = dstd::steady_now() + std::chrono::seconds(60);
            while (!synced.done.load(std::memory_order_acquire)) {
                REQUIRE(dstd::steady_now() < limit);
                backend.poll(0);
                ::usleep(100);
            }
            CHECK(op.result == 0);
        });
}

TEST_CASE("io op: a long armed timeout does not hold a shorter park") {
    constexpr auto LONG_MS = 60000;
    run_with_pending_read(
        [&](runtime::io::IoBackend& backend, std::atomic<int>&) {
            // A wake ends this park, which leaves its long timeout armed.
            void* token = backend.prepare_park();
            REQUIRE(token != nullptr);
            backend.unpark(token);
            backend.park(token, LONG_MS);
            backend.finish_park(token);

            token = backend.prepare_park();
            REQUIRE(token != nullptr);
            const auto began = dstd::steady_now();
            backend.park(token, 1);
            const auto elapsed = dstd::steady_now() - began;
            backend.finish_park(token);
            CHECK(elapsed < std::chrono::milliseconds(LONG_MS / 2));
        });
}

TEST_CASE("io op: a parked worker resumes, with no timed enter") {
    if (!has_ring()) {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    TempFile file;
    std::atomic<int> bad{0};
    Runtime rt(ExecutorConfig{.thread_count = 1,
                              .io_backend_factory = &make_no_timed_enter});
    dftu_utils_test::ok(rt.block_on(sync_many(file.fd(), 200, bad)));
    CHECK(bad.load() == 0);
}
#endif

TEST_CASE("io op: unlink removes a file, and a missing one gives -ENOENT") {
    on_each_backend([](Runtime& rt) {
        TempDir dir;
        const dstd::Path path = dir.join("file");
        const dstd::Path missing = dir.join("missing");
        write_text(path, "bytes");
        ssize_t unlinked = 1;
        ssize_t unlink_missing = 1;
        auto body = [&]() -> coro::CoroTask<void> {
            unlinked = co_await runtime::io::unlink(path.c_str());
            unlink_missing = co_await runtime::io::unlink(missing.c_str());
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(unlinked == 0);
        CHECK_FALSE(is_on_disk(path));
        CHECK(unlink_missing == -ENOENT);
    });
}

TEST_CASE("io op: the renamed file is found under its new name") {
    on_each_backend([](Runtime& rt) {
        TempDir dir;
        const dstd::Path from = dir.join("from");
        const dstd::Path to = dir.join("to");
        write_text(from, "moved bytes");
        ssize_t renamed = 1;
        auto body = [&]() -> coro::CoroTask<void> {
            renamed = co_await runtime::io::rename(from.c_str(), to.c_str());
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(renamed == 0);
        CHECK_FALSE(is_on_disk(from));
        CHECK(read_text(to) == "moved bytes");
    });
}

TEST_CASE("io op: mkdir makes a directory and rmdir refuses a full one") {
    on_each_backend([](Runtime& rt) {
        TempDir dir;
        const dstd::Path sub = dir.join("sub");
        const dstd::Path inside = sub / "file";
        ssize_t made = 1;
        ssize_t made_again = 0;
        ssize_t full = 0;
        ssize_t emptied = 1;
        ssize_t removed = 1;
        bool was_directory = false;
        auto body = [&]() -> coro::CoroTask<void> {
            made = co_await runtime::io::mkdir(sub.c_str(), 0755);
            struct stat info;
            was_directory =
                ::stat(sub.c_str(), &info) == 0 && S_ISDIR(info.st_mode);
            made_again = co_await runtime::io::mkdir(sub.c_str(), 0755);
            write_text(inside, "x");
            full = co_await runtime::io::rmdir(sub.c_str());
            emptied = co_await runtime::io::unlink(inside.c_str());
            removed = co_await runtime::io::rmdir(sub.c_str());
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(made == 0);
        CHECK(was_directory);
        CHECK(made_again == -EEXIST);
        CHECK(full == -ENOTEMPTY);
        CHECK(emptied == 0);
        CHECK(removed == 0);
        CHECK_FALSE(is_on_disk(sub));
    });
}

TEST_CASE("io op: ftruncate changes the size of a file") {
    on_each_backend([](Runtime& rt) {
        TempFile file;
        REQUIRE(::pwrite(file.fd(), "0123456789", 10, 0) == 10);
        ssize_t shrunk = 1;
        ssize_t grown = 1;
        off_t shrunk_size = -1;
        off_t grown_size = -1;
        auto body = [&]() -> coro::CoroTask<void> {
            struct stat info;
            shrunk = co_await runtime::io::ftruncate(file.fd(), 4);
            if (::fstat(file.fd(), &info) == 0) shrunk_size = info.st_size;
            grown = co_await runtime::io::ftruncate(file.fd(), 64);
            if (::fstat(file.fd(), &info) == 0) grown_size = info.st_size;
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(shrunk == 0);
        CHECK(shrunk_size == 4);
        CHECK(grown == 0);
        CHECK(grown_size == 64);
    });
}

TEST_CASE("io op: fadvise gives zero") {
    on_each_backend([](Runtime& rt) {
        TempFile file;
        REQUIRE(::pwrite(file.fd(), "0123456789", 10, 0) == 10);
        ssize_t advised = 1;
        ssize_t advised_long = 1;
        auto body = [&]() -> coro::CoroTask<void> {
            advised = co_await runtime::io::fadvise(file.fd(), 0, 0, 0);
            const std::uint64_t long_length = std::uint64_t{5} << 30;
            advised_long =
                co_await runtime::io::fadvise(file.fd(), 0, long_length, 0);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(advised == 0);
        CHECK(advised_long == 0);
    });
}

namespace {

// Writes one byte to `fd` from a thread of its own after a delay, so that an
// operation that waits for it really waits.
class DelayedByte {
   public:
    DelayedByte(int fd, int delay_ms)
        : thread_([fd, delay_ms] {
              ::usleep(static_cast<useconds_t>(delay_ms) * 1000);
              const ssize_t put = ::write(fd, "x", 1);
              static_cast<void>(put);
          }) {}
    ~DelayedByte() { thread_.join(); }
    DelayedByte(const DelayedByte&) = delete;
    DelayedByte& operator=(const DelayedByte&) = delete;

   private:
    dstd::Thread thread_;
};

runtime::io::SocketAddress loopback_address(std::uint16_t port) {
    sockaddr_in name{};
    name.sin_family = AF_INET;
    name.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    name.sin_port = htons(port);
    runtime::io::SocketAddress address;
    std::memcpy(address.bytes, &name, sizeof(name));
    address.size = sizeof(name);
    return address;
}

const sockaddr* system_name(const runtime::io::SocketAddress& address) {
    return reinterpret_cast<const sockaddr*>(address.bytes);
}

std::uint16_t port_of(const runtime::io::SocketAddress& address) {
    sockaddr_in name{};
    std::memcpy(&name, address.bytes, sizeof(name));
    return ntohs(name.sin_port);
}

std::uint16_t bound_port(int fd) {
    sockaddr_in address{};
    socklen_t length = sizeof(address);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&address), &length) !=
        0) {
        return 0;
    }
    return ntohs(address.sin_port);
}

}  // namespace

TEST_CASE("io op: linkat makes a second name and symlinkat a link") {
    on_each_backend([](Runtime& rt) {
        TempDir dir;
        const dstd::Path from = dir.join("from");
        const dstd::Path hard = dir.join("hard");
        const dstd::Path soft = dir.join("soft");
        write_text(from, "linked bytes");
        ssize_t linked = 1;
        ssize_t linked_again = 0;
        ssize_t symlinked = 1;
        ssize_t symlinked_again = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            linked = co_await runtime::io::linkat(AT_FDCWD, from.c_str(),
                                                  AT_FDCWD, hard.c_str(), 0);
            linked_again = co_await runtime::io::linkat(
                AT_FDCWD, from.c_str(), AT_FDCWD, hard.c_str(), 0);
            symlinked = co_await runtime::io::symlinkat(from.c_str(), AT_FDCWD,
                                                        soft.c_str());
            symlinked_again = co_await runtime::io::symlinkat(
                from.c_str(), AT_FDCWD, soft.c_str());
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(linked == 0);
        CHECK(linked_again == -EEXIST);
        CHECK(symlinked == 0);
        CHECK(symlinked_again == -EEXIST);
        struct stat first;
        struct stat second;
        REQUIRE(::stat(from.c_str(), &first) == 0);
        REQUIRE(::stat(hard.c_str(), &second) == 0);
        CHECK(first.st_ino == second.st_ino);
        CHECK(first.st_nlink == 2);
        CHECK(read_text(hard) == "linked bytes");
        char target[256] = {};
        REQUIRE(::readlink(soft.c_str(), target, sizeof(target) - 1) > 0);
        CHECK(from.str() == target);
        CHECK(read_text(soft) == "linked bytes");
    });
}

TEST_CASE("io op: madvise gives zero, and -EINVAL for an advice it lacks") {
    on_each_backend([](Runtime& rt) {
        constexpr std::size_t BYTES = 4096;
        void* page = ::mmap(nullptr, BYTES, PROT_READ | PROT_WRITE,
                            MAP_PRIVATE | MAP_ANON, -1, 0);
        REQUIRE(page != MAP_FAILED);
        ssize_t advised = 1;
        ssize_t refused = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            advised = co_await runtime::io::madvise(page, BYTES, MADV_WILLNEED);
            refused = co_await runtime::io::madvise(page, BYTES, 9999);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        ::munmap(page, BYTES);
        CHECK(advised == 0);
        CHECK(refused == -EINVAL);
    });
}

TEST_CASE("io op: a socket connects, sends, receives and sees a shutdown") {
    using runtime::io::SocketFamily;
    using runtime::io::SocketKind;
    on_each_backend([](Runtime& rt) {
        dstd::ScopedSocket listener;
        dstd::ScopedSocket client;
        dstd::ScopedSocket server;
        dstd::ScopedSocket duplicate;
        runtime::io::SocketAddress peer;
        ssize_t bound = 1;
        ssize_t bound_again = 0;
        ssize_t listened = 1;
        ssize_t connected = 1;
        ssize_t refused = 0;
        ssize_t sent = 0;
        ssize_t received = 0;
        ssize_t shut = 1;
        ssize_t eof = -1;
        char text[8] = {};
        auto body = [&]() -> coro::CoroTask<void> {
            auto made = co_await runtime::io::socket(SocketFamily::Ipv4,
                                                     SocketKind::Stream);
            if (!made) co_return;
            listener = std::move(*made);
            const auto any = loopback_address(0);
            bound = co_await runtime::io::bind(listener.get(), any);
            listened = co_await runtime::io::listen(listener.get(), 4);
            const auto server_address =
                loopback_address(bound_port(listener.get()));

            auto second = co_await runtime::io::socket(SocketFamily::Ipv4,
                                                       SocketKind::Stream);
            if (!second) co_return;
            duplicate = std::move(*second);
            bound_again =
                co_await runtime::io::bind(duplicate.get(), server_address);

            auto third = co_await runtime::io::socket(SocketFamily::Ipv4,
                                                      SocketKind::Stream);
            if (!third) co_return;
            client = std::move(*third);
            connected =
                co_await runtime::io::connect(client.get(), server_address);
            auto accepted = co_await runtime::io::accept(listener.get(), &peer);
            if (!accepted) co_return;
            server = std::move(*accepted);

            char ping[] = "ping";
            struct iovec out_vec{ping, 4};
            struct msghdr out_msg{};
            out_msg.msg_iov = &out_vec;
            out_msg.msg_iovlen = 1;
            sent = co_await runtime::io::sendmsg(client.get(), &out_msg);
            struct iovec in_vec{text, sizeof(text) - 1};
            struct msghdr in_msg{};
            in_msg.msg_iov = &in_vec;
            in_msg.msg_iovlen = 1;
            received = co_await runtime::io::recvmsg(server.get(), &in_msg);

            shut = co_await runtime::io::shutdown(
                client.get(), runtime::io::ShutdownSide::Send);
            struct msghdr end_msg{};
            end_msg.msg_iov = &in_vec;
            end_msg.msg_iovlen = 1;
            eof = co_await runtime::io::recvmsg(server.get(), &end_msg);

            dstd::ScopedSocket closed(::socket(AF_INET, SOCK_STREAM, 0));
            const auto gone_any = loopback_address(0);
            (void)::bind(closed.get(), system_name(gone_any), gone_any.size);
            (void)::listen(closed.get(), 1);
            const auto gone_address =
                loopback_address(bound_port(closed.get()));
            closed.reset();
            auto probe = co_await runtime::io::socket(SocketFamily::Ipv4,
                                                      SocketKind::Stream);
            if (!probe) co_return;
            refused = co_await runtime::io::connect(probe->get(), gone_address);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        if (!listener.valid()) {
            MESSAGE("skipped: no TCP socket in this environment");
            return;
        }
        CHECK(bound == 0);
        CHECK(listened == 0);
        CHECK(bound_again == -EADDRINUSE);
        CHECK(connected == 0);
        CHECK(peer.size == sizeof(sockaddr_in));
        CHECK(port_of(peer) == bound_port(client.get()));
        CHECK((::fcntl(listener.get(), F_GETFD) & FD_CLOEXEC) != 0);
        CHECK((::fcntl(listener.get(), F_GETFL) & O_NONBLOCK) == 0);
        CHECK((::fcntl(server.get(), F_GETFD) & FD_CLOEXEC) != 0);
        CHECK((::fcntl(server.get(), F_GETFL) & O_NONBLOCK) == 0);
        CHECK(sent == 4);
        CHECK(received == 4);
        CHECK(std::strcmp(text, "ping") == 0);
        CHECK(shut == 0);
        CHECK(eof == 0);
        CHECK(refused == -ECONNREFUSED);
    });
}

namespace {

struct Connection {
    dstd::ScopedSocket listener;
    runtime::io::SocketAddress address;

    Connection() : listener(::socket(AF_INET, SOCK_STREAM, 0)) {
        REQUIRE(listener.valid());
        const auto any = loopback_address(0);
        REQUIRE(::bind(listener.get(), system_name(any), any.size) == 0);
        REQUIRE(::listen(listener.get(), 16) == 0);
        address = loopback_address(bound_port(listener.get()));
    }

    dstd::ScopedSocket connect() const {
        dstd::ScopedSocket client(::socket(AF_INET, SOCK_STREAM, 0));
        REQUIRE(client.valid());
        REQUIRE(::connect(client.get(), system_name(address), address.size) ==
                0);
        return client;
    }
};

// Waits for the operation and leaves what it made in place.
template <class Op>
struct Untaken {
    Op& op;
    bool await_ready() noexcept { return op.await_ready(); }
    void await_suspend(std::coroutine_handle<> waiter) noexcept {
        op.await_suspend(waiter);
    }
    void await_resume() const noexcept {}
};

coro::CoroTask<void> leave_new_handles(dstd::CStringView path,
                                       const Connection& connection) {
    {
        auto op = runtime::io::open(path);
        Untaken<runtime::io::FileAwaitable> untaken{op};
        co_await untaken;
        CHECK(op.result == 0);
    }
    {
        auto op = runtime::io::socket(runtime::io::SocketFamily::Ipv4,
                                      runtime::io::SocketKind::Stream);
        Untaken<runtime::io::SocketAwaitable> untaken{op};
        co_await untaken;
        CHECK(op.result == 0);
    }
    {
        const dstd::ScopedSocket client = connection.connect();
        auto op = runtime::io::accept(connection.listener.get());
        Untaken<runtime::io::SocketAwaitable> untaken{op};
        co_await untaken;
        CHECK(op.result == 0);
    }
#ifdef __linux__
    {
        runtime::io::OpenHow how{};
        how.flags = O_RDONLY | O_CLOEXEC;
        auto op = runtime::io::openat2(AT_FDCWD, path, how);
        Untaken<runtime::io::FileAwaitable> untaken{op};
        co_await untaken;
        CHECK((op.result == 0 || op.result == -ENOSYS));
    }
#endif
}

struct WaitedOp {
    IoOp op;
    std::atomic<bool> done{false};
};

void waited_op_done(IoOp& op) noexcept {
    static_cast<WaitedOp*>(op.context)
        ->done.store(true, std::memory_order_release);
}

std::int64_t run_op(runtime::io::IoBackend& backend, WaitedOp& waited) {
    waited.done.store(false, std::memory_order_relaxed);
    waited.op.complete = &waited_op_done;
    waited.op.context = &waited;
    backend.submit(waited.op);
    backend.flush();
    REQUIRE(wait_true(waited.done, HANG_MS));
    return waited.op.result;
}

}  // namespace

TEST_CASE("io op: a new file or socket that nobody takes is closed") {
    constexpr int ROUNDS = 32;
    TempDir dir;
    const dstd::Path path = dir.join("file");
    write_text(path, "x");
    const Connection connection;
    on_each_backend([&](Runtime& rt) {
        dftu_utils_test::ok(
            rt.block_on(leave_new_handles(path.c_str(), connection)));
        const int before = dftu_utils_test::open_descriptor_count();
        for (int i = 0; i < ROUNDS; ++i) {
            dftu_utils_test::ok(
                rt.block_on(leave_new_handles(path.c_str(), connection)));
        }
        // A worker may open a ring of its own between the two counts.
        CHECK(dftu_utils_test::open_descriptor_count() - before < ROUNDS);
    });

    const int before = dftu_utils_test::open_descriptor_count();
    for (int i = 0; i < ROUNDS; ++i) {
        auto file = runtime::io::open(path.c_str());
        CHECK(file.await_ready());
        auto socket = runtime::io::socket(runtime::io::SocketFamily::Ipv4,
                                          runtime::io::SocketKind::Stream);
        CHECK(socket.await_ready());
        CHECK(dftu_utils_test::open_descriptor_count() == before + 2);
        auto moved = std::move(file);
        CHECK(moved.result == 0);
    }
    CHECK(dftu_utils_test::open_descriptor_count() == before);
}

TEST_CASE("io op: wrong open options give EINVAL and submit nothing") {
    TempDir dir;
    const dstd::Path path = dir.join("file");
    write_text(path, "kept");
    const dstd::OpenOptions wrong[] = {
        {.creation = dstd::Creation::TruncateExisting},
        {.creation = dstd::Creation::OnlyIfNew},
        {.caching = dstd::Caching::Bypass}};
    std::atomic<int> ops{0};
    Runtime counting(ExecutorConfig{.thread_count = 1,
                                    .io_backend_factory = &make_counting,
                                    .io_backend_context = &ops});
    for (const dstd::OpenOptions options : wrong) {
        int error = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            auto opened = co_await runtime::io::open(path.c_str(), options);
            error = opened ? 0 : opened.error();
        };
        dftu_utils_test::ok(counting.block_on(body()));
        CHECK(error == EINVAL);
        CHECK(ops.load() == 0);
        auto op = runtime::io::open(path.c_str(), options);
        CHECK(op.await_ready());
        CHECK(op.result == -EINVAL);
    }
    on_each_backend([&](Runtime& rt) {
        for (const dstd::OpenOptions options : wrong) {
            WaitedOp waited;
            waited.op.kind = IoOpKind::Open;
            waited.op.path = path.c_str();
            std::construct_at(&waited.op.open, options);
            CHECK(run_op(rt.executor()->io_backend(), waited) == -EINVAL);
            CHECK(waited.op.handle == dstd::INVALID_HANDLE);
        }
    });
    CHECK(read_text(path) == "kept");
}

TEST_CASE("io op: open takes the options of a file") {
    on_each_backend([](Runtime& rt) {
        TempDir dir;
        const dstd::Path path = dir.join("file");
        int again_error = 0;
        int absent_error = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            auto absent = co_await runtime::io::open(path.c_str());
            absent_error = absent ? 0 : absent.error();
            const dstd::OpenOptions create{
                .access = dstd::Access::Write,
                .creation = dstd::Creation::OnlyIfNew,
                .mode = 0600};
            auto made = co_await runtime::io::open(path.c_str(), create);
            CHECK(made.has_value());
            if (!made) co_return;
            const ssize_t put = co_await runtime::io::pwrite(
                made->native_handle(), "abc", 3, 0);
            CHECK(put == 3);
            CHECK((::fcntl(made->native_handle(), F_GETFD) & FD_CLOEXEC) != 0);
            auto again = co_await runtime::io::open(path.c_str(), create);
            again_error = again ? 0 : again.error();
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(absent_error == ENOENT);
        CHECK(again_error == EEXIST);
        CHECK(read_text(path) == "abc");
        struct stat info;
        REQUIRE(::stat(path.c_str(), &info) == 0);
        CHECK((info.st_mode & 0777) == 0600);
    });
}

TEST_CASE("io op: one accept operation takes two connections in turn") {
    on_each_backend([](Runtime& rt) {
        const Connection connection;
        runtime::io::SocketAddress peer;
        WaitedOp waited;
        waited.op.kind = IoOpKind::Accept;
        waited.op.socket = connection.listener.get();
        waited.op.address = &peer;
        for (int round = 0; round < 2; ++round) {
            const dstd::ScopedSocket client = connection.connect();
            waited.op.accepted = dstd::INVALID_SOCKET_HANDLE;
            CHECK(run_op(rt.executor()->io_backend(), waited) == 0);
            const dstd::ScopedSocket accepted(waited.op.accepted);
            CHECK(waited.op.socket == connection.listener.get());
            CHECK(accepted.valid());
            CHECK(accepted.get() != connection.listener.get());
            CHECK(port_of(peer) == bound_port(client.get()));
        }
        // The kernel takes the room as in and out, so a failure must reset it.
        waited.op.socket = -1;
        CHECK(run_op(rt.executor()->io_backend(), waited) == -EBADF);
        CHECK(peer.size == 0);
    });
}

TEST_CASE("io op: an accept that a cancel meets loses no socket") {
    const Connection connection;
    const int before = dftu_utils_test::open_descriptor_count();
    int taken = 0;
    int cancelled = 0;
    for (int round = 0; round < 60; ++round) {
        on_each_backend([&](Runtime& rt) {
            runtime::io::IoBackend& backend = rt.executor()->io_backend();
            WaitedOp waited;
            waited.op.kind = IoOpKind::Accept;
            waited.op.socket = connection.listener.get();
            waited.op.address = nullptr;
            waited.op.complete = &waited_op_done;
            waited.op.context = &waited;
            backend.submit(waited.op);
            backend.flush();
            // First the cancel wins, then the connection, then they race.
            const int order = round % 4;
            if (order > 1) ::usleep(static_cast<useconds_t>(round) * 5);
            dstd::Thread canceller([&] {
                if (order == 1) wait_true(waited.done, HANG_MS);
                backend.cancel_pending();
            });
            if (order == 0) REQUIRE(wait_true(waited.done, HANG_MS));
            const dstd::ScopedSocket client = connection.connect();
            canceller.join();
            REQUIRE(wait_true(waited.done, HANG_MS));
            if (order < 2)
                CHECK(waited.op.result == (order == 0 ? -ECANCELED : 0));
            if (waited.op.result == 0) {
                ++taken;
                CHECK(waited.op.accepted != dstd::INVALID_SOCKET_HANDLE);
                CHECK(::close(waited.op.accepted) == 0);
                return;
            }
            CHECK(waited.op.result == -ECANCELED);
            ++cancelled;
            // The connection must still wait on the listener.
            pollfd ready{connection.listener.get(), POLLIN, 0};
            REQUIRE(::poll(&ready, 1, HANG_MS) == 1);
            const int left =
                ::accept(connection.listener.get(), nullptr, nullptr);
            CHECK(left >= 0);
            ::close(left);
        });
    }
    MESSAGE("accepted " << taken << ", cancelled " << cancelled);
    CHECK(taken > 0);
    CHECK(cancelled > 0);
    CHECK(dftu_utils_test::open_descriptor_count() == before);
}

TEST_CASE("io op: sendv sends its pieces in order, and recv keeps its flags") {
    using runtime::io::MessageFlags;
    on_each_backend([](Runtime& rt) {
        const Connection connection;
        const dstd::ScopedSocket client = connection.connect();
        char peeked[16] = {};
        char text[16] = {};
        ssize_t sent = 0;
        ssize_t too_many = 0;
        ssize_t peek_size = 0;
        ssize_t got = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            auto accepted =
                co_await runtime::io::accept(connection.listener.get());
            CHECK(accepted.has_value());
            if (!accepted) co_return;
            char one[] = "one ";
            char two[] = "two ";
            char three[] = "three";
            const runtime::io::Buffer pieces[] = {
                {one, 4}, {nullptr, 0}, {two, 4}, {three, 5}};
            sent = co_await runtime::io::sendv(accepted->get(), pieces);
            peek_size = co_await runtime::io::recv(
                client.get(), peeked, 13,
                MessageFlags::Peek | MessageFlags::WaitAll);
            got = co_await runtime::io::recv(client.get(), text, 13,
                                             MessageFlags::WaitAll);
            // On a full socket too, where a good send would wait.
            char full[4096] = {};
            // macOS waits here in spite of MSG_DONTWAIT.
            const int flags = ::fcntl(accepted->get(), F_GETFL);
            ::fcntl(accepted->get(), F_SETFL, flags | O_NONBLOCK);
            while (::send(accepted->get(), full, sizeof(full), MSG_DONTWAIT) >
                   0) {
            }
            ::fcntl(accepted->get(), F_SETFL, flags);
            const dstd::Vector<runtime::io::Buffer> many(
                static_cast<std::size_t>(::sysconf(_SC_IOV_MAX)) + 1,
                runtime::io::Buffer{one, 1});
            too_many = co_await runtime::io::sendv(accepted->get(), many);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(sent == 13);
        CHECK(peek_size == 13);
        CHECK(std::strcmp(peeked, "one two three") == 0);
        CHECK(got == 13);
        CHECK(std::strcmp(text, "one two three") == 0);
        CHECK(too_many == -EMSGSIZE);
    });
}

TEST_CASE("io op: a send to a peer that left gives EPIPE, not a signal") {
    on_each_backend([](Runtime& rt) {
        const Connection connection;
        dstd::ScopedSocket client = connection.connect();
        ssize_t sent = 0;
        ssize_t sent_pieces = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            auto accepted =
                co_await runtime::io::accept(connection.listener.get());
            CHECK(accepted.has_value());
            if (!accepted) co_return;
            const ssize_t shut = co_await runtime::io::shutdown(
                accepted->get(), runtime::io::ShutdownSide::Send);
            CHECK(shut == 0);
            char byte = 'x';
            const runtime::io::Buffer pieces[] = {{&byte, 1}, {&byte, 1}};
            sent = co_await runtime::io::send(accepted->get(), &byte, 1);
            sent_pieces = co_await runtime::io::sendv(accepted->get(), pieces);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(sent == -EPIPE);
        CHECK(sent_pieces == -EPIPE);
    });
}

TEST_CASE("io op: close_socket closes a socket once") {
    on_each_backend([](Runtime& rt) {
        dstd::ScopedSocket socket(::socket(AF_INET, SOCK_STREAM, 0));
        REQUIRE(socket.valid());
        const int number = socket.release();
        ssize_t closed = 1;
        ssize_t closed_again = 0;
        bool is_gone = false;
        auto body = [&]() -> coro::CoroTask<void> {
            closed = co_await runtime::io::close_socket(number);
            is_gone = ::fcntl(number, F_GETFD) == -1;
            closed_again = co_await runtime::io::close_socket(-1);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(closed == 0);
        CHECK(is_gone);
        CHECK(closed_again == -EBADF);
    });
}

TEST_CASE("io op: poll_add gives the events of a pipe that a writer fills") {
    on_each_backend([](Runtime& rt) {
        int fds[2];
        REQUIRE(::pipe(fds) == 0);
        ssize_t writable = 0;
        ssize_t readable = 0;
        ssize_t bad = 0;
        DelayedByte writer(fds[1], 20);
        auto body = [&]() -> coro::CoroTask<void> {
            writable = co_await runtime::io::poll_add(fds[1], POLLOUT);
            readable = co_await runtime::io::poll_add(fds[0], POLLIN);
            bad = co_await runtime::io::poll_add(-1, POLLIN);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        char byte = 0;
        CHECK(::read(fds[0], &byte, 1) == 1);
        ::close(fds[0]);
        ::close(fds[1]);
        CHECK(byte == 'x');
        CHECK((writable & POLLOUT) != 0);
        CHECK((readable & POLLIN) != 0);
        CHECK(bad == -EBADF);
    });
}

TEST_CASE("io op: waitid waits for a forked child and reads its status") {
    on_each_backend([](Runtime& rt) {
        const pid_t child = ::fork();
        if (child == 0) {
            ::usleep(20000);
            ::_exit(7);
        }
        REQUIRE(child > 0);
        siginfo_t info{};
        ssize_t waited = 1;
        ssize_t waited_again = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            waited = co_await runtime::io::waitid(
                P_PID, static_cast<id_t>(child), &info, WEXITED);
            siginfo_t none{};
            waited_again = co_await runtime::io::waitid(
                P_PID, static_cast<id_t>(child), &none, WEXITED);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(waited == 0);
        CHECK(info.si_pid == child);
        CHECK(info.si_code == CLD_EXITED);
        CHECK(info.si_status == 7);
        CHECK(waited_again == -ECHILD);
    });
}

namespace {

std::atomic<bool> g_cancelled_op_ended{false};

void note_cancelled_op_end(IoOp&) noexcept {
    g_cancelled_op_ended.store(true, std::memory_order_release);
}

void start_noted(runtime::io::IoBackend& backend, IoOp& op) {
    g_cancelled_op_ended.store(false, std::memory_order_release);
    op.complete = &note_cancelled_op_end;
    backend.submit(op);
    backend.flush();
}

// The op waits on a peer, so only a cancel can end it.
void check_ends_on_cancel(IoOp& op) {
    runtime::io::ThreadPoolBackend pool(1);
    REQUIRE(pool.start().has_value());
    start_noted(pool, op);
    ::usleep(50 * 1000);
    CHECK_FALSE(g_cancelled_op_ended.load(std::memory_order_acquire));
    pool.cancel_pending();
    REQUIRE(wait_true(g_cancelled_op_ended, HANG_MS));
    CHECK(op.result == -ECANCELED);
    pool.stop();
    CHECK(pool.in_flight() == 0);
}

}  // namespace

TEST_CASE(
    "io op: a cancel ends a read of a pipe that has the number of a file") {
    char byte = 0;
    IoOp op{};
    op.kind = IoOpKind::Read;
    op.buffer = &byte;
    op.length = 1;
    {
        const TempFile file;
        op.handle = file.fd();
        CHECK(runtime::io::run_blocking(op) == 0);
        runtime::io::ThreadPoolBackend pool(1);
        REQUIRE(pool.start().has_value());
        start_noted(pool, op);
        REQUIRE(wait_true(g_cancelled_op_ended, HANG_MS));
        pool.stop();
    }
    int ends[2];
    REQUIRE(::pipe(ends) == 0);
    if (ends[0] != op.handle) {
        if (ends[1] == op.handle) ends[1] = ::dup(ends[1]);
        REQUIRE(::dup2(ends[0], op.handle) == op.handle);
        ::close(ends[0]);
    }
    check_ends_on_cancel(op);
    ::close(op.handle);
    ::close(ends[1]);
}

TEST_CASE("io op: a cancel ends the operation that lost its byte to another") {
    const Connection connection;
    const dstd::ScopedSocket client = connection.connect();
    const dstd::ScopedSocket server(
        ::accept(connection.listener.get(), nullptr, nullptr));
    REQUIRE(server.valid());
    int ends[2];
    REQUIRE(::pipe(ends) == 0);
    const int nowhere = ::open("/dev/null", O_WRONLY);
    REQUIRE(nowhere >= 0);
    struct Case {
        IoOpKind first;
        IoOpKind second;
        int from;
        int to;
    };
    const Case cases[] = {
        {IoOpKind::Read, IoOpKind::Read, ends[0], ends[1]},
        {IoOpKind::Read, IoOpKind::PollAdd, ends[0], ends[1]},
#ifdef __linux__
        {IoOpKind::Read, IoOpKind::Splice, ends[0], ends[1]},
#endif
        {IoOpKind::Recv, IoOpKind::Read, server.get(), client.get()},
        {IoOpKind::Accept, IoOpKind::Accept, connection.listener.get(), -1}};
    for (const Case& pair : cases) {
        CAPTURE(static_cast<int>(pair.first));
        CAPTURE(static_cast<int>(pair.second));
        for (int round = 0; round < 40; ++round) {
            char bytes[2] = {};
            IoOp ops[2];
            std::atomic<int> ended{0};
            runtime::io::ThreadPoolBackend pool(2);
            REQUIRE(pool.start().has_value());
            for (int i = 0; i < 2; ++i) {
                IoOp& op = ops[i];
                op.kind = i == 0 ? pair.first : pair.second;
                // The file and the socket share their place.
                op.handle = pair.from;
                if (op.kind == IoOpKind::PollAdd) op.flags = POLLIN;
                if (op.kind == IoOpKind::Splice) {
                    op.offset = -1;
                    op.out_offset = -1;
                    op.out_fd = nowhere;
                    op.length = 1;
                }
                if (op.kind == IoOpKind::Read || op.kind == IoOpKind::Recv) {
                    op.buffer = &bytes[i];
                    op.length = 1;
                }
                op.context = &ended;
                op.complete = [](IoOp& done) noexcept {
                    static_cast<std::atomic<int>*>(done.context)->fetch_add(1);
                };
                pool.submit(op);
            }
            pool.flush();
            ::usleep(2000);
            dstd::ScopedSocket peer;
            if (pair.to >= 0) {
                REQUIRE(::write(pair.to, "x", 1) == 1);
            } else {
                peer = connection.connect();
            }
            while (ended.load() == 0) ::usleep(100);
            ::usleep(1000);
            pool.cancel_pending();
            wait_for(ended, 2);
            pool.stop();
            int taken = 0;
            for (const IoOp& op : ops) {
                if (op.result == -ECANCELED) continue;
                if (op.kind == IoOpKind::PollAdd) {
                    CHECK(op.result == POLLIN);
                    continue;
                }
                ++taken;
                CHECK(op.result == (op.kind == IoOpKind::Accept ? 0 : 1));
                if (op.kind == IoOpKind::Accept) ::close(op.accepted);
            }
            // The cancel can meet the read when the poll ended first.
            if (taken == 0 && pair.second == IoOpKind::PollAdd) {
                char left = 0;
                REQUIRE(::read(pair.from, &left, 1) == 1);
                ++taken;
            }
            CHECK(taken == 1);
        }
    }
    ::close(nowhere);
    ::close(ends[0]);
    ::close(ends[1]);
}

TEST_CASE("io op: a recv ends when what it still wants is below the low mark") {
    using runtime::io::MessageFlags;
    const Connection connection;
    const dstd::ScopedSocket client = connection.connect();
    const dstd::ScopedSocket server(
        ::accept(connection.listener.get(), nullptr, nullptr));
    REQUIRE(server.valid());
    const int low_mark = 4;
    REQUIRE(::setsockopt(server.get(), SOL_SOCKET, SO_RCVLOWAT, &low_mark,
                         sizeof(low_mark)) == 0);
    struct Case {
        IoOpKind kind;
        MessageFlags flags;
        std::size_t head;
    };
    for (const Case& want : {Case{IoOpKind::Recv, MessageFlags::WaitAll, 4},
                             Case{IoOpKind::Recv, MessageFlags::WaitAll, 0},
                             Case{IoOpKind::Recv, MessageFlags::None, 0},
                             Case{IoOpKind::Read, MessageFlags::None, 0},
                             Case{IoOpKind::Readv, MessageFlags::None, 0}}) {
        CAPTURE(static_cast<int>(want.kind));
        CAPTURE(want.head);
        char text[8] = {};
        IoOp recv;
        const runtime::io::Buffer pieces[] = {{text, 1}, {text + 1, 1}};
        recv.kind = want.kind;
        recv.socket = server.get();
        if (want.kind == IoOpKind::Readv) {
            recv.buffers = pieces;
            recv.buffer_count = 2;
        } else {
            recv.buffer = text;
            recv.length = want.head + 2;
            recv.message_flags = want.flags;
        }
        runtime::io::ThreadPoolBackend pool(1);
        REQUIRE(pool.start().has_value());
        start_noted(pool, recv);
        if (want.head > 0) {
            REQUIRE(::send(client.get(), "abcd", 4, 0) == 4);
            CHECK_FALSE(wait_true(g_cancelled_op_ended, 50));
        }
        REQUIRE(::send(client.get(), "ef", 2, 0) == 2);
        CHECK(wait_true(g_cancelled_op_ended, HANG_MS));
        pool.cancel_pending();
        pool.stop();
        CHECK(recv.result == static_cast<std::int64_t>(want.head + 2));
        CHECK(std::strcmp(text, want.head > 0 ? "abcdef" : "ef") == 0);
    }
}

TEST_CASE("io op: a send that need not wait ends at once") {
    int ends[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, ends) == 0);
    const dstd::ScopedSocket silent(ends[0]);
    const dstd::ScopedSocket sender(ends[1]);
    const dstd::ScopedSocket alone(::socket(AF_INET, SOCK_STREAM, 0));
    REQUIRE(alone.valid());
    const TempFile file;
    // After the first send macOS has room for the second, but less than the low
    // mark that its poll waits for.
    char bytes[7000] = {};
    struct Case {
        int socket;
        std::size_t length;
        std::int64_t result;
    };
    for (const Case& send :
         {Case{sender.get(), 7000, 7000}, Case{sender.get(), 100, 100},
          Case{alone.get(), 1, 0}, Case{file.fd(), 1, -ENOTSOCK}}) {
        CAPTURE(send.result);
        IoOp op;
        op.kind = IoOpKind::Send;
        op.socket = send.socket;
        op.buffer = bytes;
        op.length = send.length;
        runtime::io::ThreadPoolBackend pool(1);
        REQUIRE(pool.start().has_value());
        start_noted(pool, op);
        CHECK(wait_true(g_cancelled_op_ended, HANG_MS));
        pool.cancel_pending();
        pool.stop();
        if (send.socket == alone.get())
            CHECK((op.result == -ENOTCONN || op.result == -EPIPE));
        else
            CHECK(op.result == send.result);
    }
}

TEST_CASE("io op: a send ends when its tail fits below the low mark") {
    int ends[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, ends) == 0);
    const dstd::ScopedSocket peer(ends[0]);
    const dstd::ScopedSocket sender(ends[1]);
    // macOS holds 8192 bytes, and its poll tells of 2048 or more.
    char bytes[9000] = {};
    IoOp op;
    op.kind = IoOpKind::Send;
    op.socket = sender.get();
    op.buffer = bytes;
    op.length = sizeof(bytes);
    op.message_flags = runtime::io::MessageFlags::WaitAll;
    runtime::io::ThreadPoolBackend pool(1);
    REQUIRE(pool.start().has_value());
    start_noted(pool, op);
    ::usleep(50 * 1000);
    char taken[1000];
    CHECK(::recv(peer.get(), taken, sizeof(taken), 0) == 1000);
    CHECK(wait_true(g_cancelled_op_ended, HANG_MS));
    pool.cancel_pending();
    pool.stop();
    CHECK(op.result == 9000);
}

#ifndef __linux__
TEST_CASE("io op: an operation of Linux gives ENOSYS at once") {
    int ends[2];
    REQUIRE(::pipe(ends) == 0);
    for (const IoOpKind kind :
         {IoOpKind::EpollWait, IoOpKind::Splice, IoOpKind::Tee}) {
        CAPTURE(static_cast<int>(kind));
        IoOp op;
        op.kind = kind;
        op.handle = ends[0];
        runtime::io::ThreadPoolBackend pool(1);
        REQUIRE(pool.start().has_value());
        start_noted(pool, op);
        CHECK(wait_true(g_cancelled_op_ended, HANG_MS));
        pool.cancel_pending();
        pool.stop();
        CHECK(op.result == -ENOSYS);
    }
    ::close(ends[0]);
    ::close(ends[1]);
}
#endif

TEST_CASE("io op: a read of a socket keeps the rules of read") {
    int ends[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_DGRAM, 0, ends) == 0);
    const dstd::ScopedSocket reader(ends[0]);
    const dstd::ScopedSocket writer(ends[1]);
    char text[8] = {};
    const dstd::Vector<runtime::io::Buffer> many(
        static_cast<std::size_t>(::sysconf(_SC_IOV_MAX)) + 1,
        runtime::io::Buffer{text, 1});
    REQUIRE(::send(writer.get(), "abc", 3, 0) == 3);
    Runtime rt = make_runtime(runtime::io::IoBackendType::Threadpool);
    ssize_t nothing = 1;
    ssize_t too_many = 0;
    ssize_t whole = 0;
    ssize_t bad_read = 0;
    ssize_t bad_recv = 0;
    auto body = [&]() -> coro::CoroTask<void> {
        nothing = co_await runtime::io::read(reader.get(), text, 0);
        too_many = co_await runtime::io::readv(reader.get(), many);
        whole = co_await runtime::io::read(reader.get(), text, sizeof(text));
        bad_read = co_await runtime::io::read(-1, text, 1);
        bad_recv = co_await runtime::io::recv(-1, text, 1);
    };
    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(nothing == 0);
    CHECK(too_many == -EINVAL);
    CHECK(whole == 3);
    CHECK(std::strcmp(text, "abc") == 0);
    CHECK(bad_read == -EBADF);
    CHECK(bad_recv == -EBADF);
}

TEST_CASE("io op: a send that finds little room ends short, and then waits") {
    const Connection connection;
    dstd::Vector<char> bytes(32UL << 20, 'x');
    const runtime::io::Buffer pieces[] = {{bytes.data(), 1},
                                          {bytes.data(), bytes.size() - 1}};
    struct iovec raw_pieces[] = {{bytes.data(), bytes.size()}};
    struct msghdr message{};
    message.msg_iov = raw_pieces;
    message.msg_iovlen = 1;
    for (const IoOpKind kind :
         {IoOpKind::Send, IoOpKind::Sendv, IoOpKind::Sendmsg}) {
        CAPTURE(static_cast<int>(kind));
        const dstd::ScopedSocket silent = connection.connect();
        const dstd::ScopedSocket sender(
            ::accept(connection.listener.get(), nullptr, nullptr));
        REQUIRE(sender.valid());
        IoOp op;
        op.kind = kind;
        op.socket = sender.get();
        if (kind == IoOpKind::Send) {
            op.buffer = bytes.data();
            op.length = bytes.size();
            op.message_flags = runtime::io::MessageFlags::None;
        } else if (kind == IoOpKind::Sendv) {
            op.buffers = pieces;
            op.buffer_count = 2;
            op.message_flags = runtime::io::MessageFlags::None;
        } else {
            op.msg = &message;
        }
        {
            runtime::io::ThreadPoolBackend pool(1);
            REQUIRE(pool.start().has_value());
            start_noted(pool, op);
            REQUIRE(wait_true(g_cancelled_op_ended, HANG_MS));
            CHECK(op.result > 1);
            CHECK(op.result < static_cast<std::int64_t>(bytes.size()));
            // The kernel can move bytes to the peer after a send, so more than
            // one can find room.
            int sends = 0;
            for (;;) {
                start_noted(pool, op);
                if (!wait_true(g_cancelled_op_ended, 300)) break;
                REQUIRE(op.result > 0);
                REQUIRE(++sends < 1000);
            }
            pool.cancel_pending();
            REQUIRE(wait_true(g_cancelled_op_ended, HANG_MS));
            CHECK(op.result == -ECANCELED);
            pool.stop();
        }
    }
}

TEST_CASE("io op: a cancel ends a send and a recv that want every byte") {
    using runtime::io::MessageFlags;
    const Connection connection;
    const dstd::ScopedSocket client = connection.connect();
    const dstd::ScopedSocket server(
        ::accept(connection.listener.get(), nullptr, nullptr));
    REQUIRE(server.valid());
    char text[8] = {};
    REQUIRE(::send(client.get(), "abc", 3, 0) == 3);
    IoOp recv;
    recv.kind = IoOpKind::Recv;
    recv.socket = server.get();
    recv.buffer = text;
    recv.length = sizeof(text);
    recv.message_flags = MessageFlags::WaitAll;
    {
        runtime::io::ThreadPoolBackend pool(1);
        REQUIRE(pool.start().has_value());
        pollfd arrived{server.get(), POLLIN, 0};
        REQUIRE(::poll(&arrived, 1, HANG_MS) == 1);
        start_noted(pool, recv);
        // The cancel must come after the recv took its part.
        char left = 0;
        bool is_taken = false;
        for (int i = 0; i < HANG_MS && !is_taken; ++i) {
            is_taken =
                ::recv(server.get(), &left, 1, MSG_PEEK | MSG_DONTWAIT) == -1;
            ::usleep(1000);
        }
        REQUIRE(is_taken);
        CHECK_FALSE(wait_true(g_cancelled_op_ended, 50));
        pool.cancel_pending();
        REQUIRE(wait_true(g_cancelled_op_ended, HANG_MS));
        CHECK(recv.result == 3);
        CHECK(std::strcmp(text, "abc") == 0);
        pool.stop();
    }

    dstd::Vector<char> bytes(32UL << 20, 'x');
    IoOp send;
    send.kind = IoOpKind::Send;
    send.socket = server.get();
    send.buffer = bytes.data();
    send.length = bytes.size();
    send.message_flags = MessageFlags::WaitAll;
    runtime::io::ThreadPoolBackend pool(1);
    REQUIRE(pool.start().has_value());
    start_noted(pool, send);
    pollfd arrived{client.get(), POLLIN, 0};
    REQUIRE(::poll(&arrived, 1, HANG_MS) == 1);
    CHECK_FALSE(wait_true(g_cancelled_op_ended, 50));
    pool.cancel_pending();
    REQUIRE(wait_true(g_cancelled_op_ended, HANG_MS));
    CHECK(send.result > 0);
    CHECK(send.result < static_cast<std::int64_t>(bytes.size()));
    pool.stop();
}

#ifdef __linux__
// The sender always looks writable, because only the peer has no room.
TEST_CASE("io op: a cancel ends a datagram send to a peer with a full queue") {
    const dstd::ScopedSocket peer(::socket(AF_UNIX, SOCK_DGRAM, 0));
    const dstd::ScopedSocket sender(::socket(AF_UNIX, SOCK_DGRAM, 0));
    REQUIRE(peer.valid());
    REQUIRE(sender.valid());
    struct sockaddr_un name{};
    name.sun_family = AF_UNIX;
    auto* const raw_name = reinterpret_cast<struct sockaddr*>(&name);
    // The kernel picks a name that is not in the file system.
    REQUIRE(::bind(peer.get(), raw_name, sizeof(name.sun_family)) == 0);
    socklen_t name_size = sizeof(name);
    REQUIRE(::getsockname(peer.get(), raw_name, &name_size) == 0);
    char byte = 'x';
    while (::sendto(sender.get(), &byte, 1, MSG_DONTWAIT, raw_name,
                    name_size) == 1) {
    }
    struct iovec piece{&byte, 1};
    struct msghdr message{};
    message.msg_name = &name;
    message.msg_namelen = name_size;
    message.msg_iov = &piece;
    message.msg_iovlen = 1;
    IoOp op;
    op.kind = IoOpKind::Sendmsg;
    op.socket = sender.get();
    op.msg = &message;
    check_ends_on_cancel(op);
}
#endif

TEST_CASE("io op: a recv that wants every byte takes one datagram") {
    int fds[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_DGRAM, 0, fds) == 0);
    const dstd::ScopedSocket reader(fds[0]);
    const dstd::ScopedSocket writer(fds[1]);
    REQUIRE(::send(writer.get(), "abc", 3, 0) == 3);
    REQUIRE(::send(writer.get(), "12345", 5, 0) == 5);
    Runtime rt = make_runtime(runtime::io::IoBackendType::Threadpool);
    char text[16] = {};
    ssize_t got = 0;
    auto body = [&]() -> coro::CoroTask<void> {
        got = co_await runtime::io::recv(reader.get(), text, 8,
                                         runtime::io::MessageFlags::WaitAll);
    };
    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(got == 3);
    CHECK(std::strcmp(text, "abc") == 0);
}

TEST_CASE("io op: a cancel ends a message that also passes a descriptor") {
    int fds[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
    const dstd::ScopedSocket silent(fds[0]);
    const dstd::ScopedSocket sender(fds[1]);
    dstd::Vector<char> bytes(4000, 'x');
    struct iovec piece{bytes.data(), bytes.size()};
    alignas(struct cmsghdr) char control[CMSG_SPACE(sizeof(int))] = {};
    struct msghdr message{};
    message.msg_iov = &piece;
    message.msg_iovlen = 1;
    message.msg_control = control;
    message.msg_controllen = sizeof(control);
    struct cmsghdr* const header = CMSG_FIRSTHDR(&message);
    header->cmsg_level = SOL_SOCKET;
    header->cmsg_type = SCM_RIGHTS;
    header->cmsg_len = CMSG_LEN(sizeof(int));
    const int passed = silent.get();
    std::memcpy(CMSG_DATA(header), &passed, sizeof(passed));
    IoOp op;
    op.kind = IoOpKind::Sendmsg;
    op.socket = sender.get();
    op.msg = &message;
    runtime::io::ThreadPoolBackend pool(1);
    REQUIRE(pool.start().has_value());
#ifdef __APPLE__
    // Leave room for the control data and not one byte more.
    const int low = 1;
    int room = 0;
    socklen_t size = sizeof(room);
    REQUIRE(::setsockopt(sender.get(), SOL_SOCKET, SO_SNDLOWAT, &low,
                         sizeof(low)) == 0);
    REQUIRE(::getsockopt(sender.get(), SOL_SOCKET, SO_SNDBUF, &room, &size) ==
            0);
    const dstd::Vector<char> filler(
        static_cast<std::size_t>(room) - sizeof(control), 'x');
    REQUIRE(::send(sender.get(), filler.data(), filler.size(), 0) ==
            static_cast<ssize_t>(filler.size()));
    start_noted(pool, op);
    CHECK_FALSE(wait_true(g_cancelled_op_ended, 100));
#else
    int sends = 0;
    for (;;) {
        start_noted(pool, op);
        if (!wait_true(g_cancelled_op_ended, 100)) break;
        REQUIRE(op.result > 0);
        REQUIRE(++sends < 1000);
    }
    CHECK(sends > 0);
#endif
    pool.cancel_pending();
    REQUIRE(wait_true(g_cancelled_op_ended, HANG_MS));
    CHECK(op.result == -ECANCELED);
    pool.stop();
}

TEST_CASE("io op: a message call that must not wait gives EAGAIN") {
    int fds[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
    const dstd::ScopedSocket one(fds[0]);
    const dstd::ScopedSocket other(fds[1]);
    dstd::Vector<char> bytes(1UL << 20, 'x');
    struct iovec piece{bytes.data(), bytes.size()};
    struct msghdr message{};
    message.msg_iov = &piece;
    message.msg_iovlen = 1;
    Runtime rt = make_runtime(runtime::io::IoBackendType::Threadpool);
    ssize_t got = 0;
    ssize_t got_all = 0;
    ssize_t sent = 1;
    int sends = 0;
    auto body = [&]() -> coro::CoroTask<void> {
        got = co_await runtime::io::recvmsg(one.get(), &message, MSG_DONTWAIT);
        got_all = co_await runtime::io::recvmsg(one.get(), &message,
                                                MSG_DONTWAIT | MSG_WAITALL);
        while (sent > 0) {
            sent = co_await runtime::io::sendmsg(one.get(), &message,
                                                 MSG_DONTWAIT);
            sends += sent > 0 ? 1 : 0;
        }
    };
    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(got == -EAGAIN);
    CHECK(got_all == -EAGAIN);
    CHECK(sent == -EAGAIN);
    CHECK(sends > 0);
}

TEST_CASE("io op: a message with too many buffers sends nothing") {
    int fds[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
    const dstd::ScopedSocket reader(fds[0]);
    const dstd::ScopedSocket writer(fds[1]);
    dstd::Vector<char> bytes(4096, 'x');
    dstd::Vector<struct iovec> many(
        static_cast<std::size_t>(::sysconf(_SC_IOV_MAX)) + 1,
        iovec{bytes.data(), bytes.size()});
    struct msghdr message{};
    message.msg_iov = many.data();
    message.msg_iovlen = static_cast<decltype(message.msg_iovlen)>(many.size());
    Runtime rt = make_runtime(runtime::io::IoBackendType::Threadpool);
    ssize_t sent = 0;
    auto body = [&]() -> coro::CoroTask<void> {
        sent = co_await runtime::io::sendmsg(writer.get(), &message);
    };
    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(sent == -EMSGSIZE);
    char byte = 0;
    CHECK(::recv(reader.get(), &byte, 1, MSG_DONTWAIT) == -1);
}

TEST_CASE("io op: a send that wants every byte sends them in order") {
    on_each_backend([](Runtime& rt) {
        const Connection connection;
        const dstd::ScopedSocket reader = connection.connect();
        const dstd::ScopedSocket sender(
            ::accept(connection.listener.get(), nullptr, nullptr));
        REQUIRE(sender.valid());
        dstd::Vector<char> bytes((4UL << 20) + 3);
        for (std::size_t i = 0; i < bytes.size(); ++i) {
            bytes[i] = static_cast<char>(i % 251);
        }
        // More buffers than one part holds, and an empty one.
        dstd::Vector<runtime::io::Buffer> pieces;
        std::size_t used = 0;
        for (std::size_t i = 0; i < 40; ++i) {
            pieces.push_back({bytes.data() + used, i * 4096});
            used += i * 4096;
        }
        pieces.push_back({bytes.data() + used, bytes.size() - used});
        dstd::Vector<char> read(bytes.size());
        std::size_t got = 0;
        dstd::Thread peer([&] {
            while (got < read.size()) {
                const ssize_t part =
                    ::recv(reader.get(), read.data() + got,
                           std::min<std::size_t>(read.size() - got, 50000), 0);
                if (part <= 0) break;
                got += static_cast<std::size_t>(part);
            }
        });
        ssize_t sent = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            sent = co_await runtime::io::sendv(
                sender.get(), pieces, runtime::io::MessageFlags::WaitAll);
            ::shutdown(sender.get(), SHUT_WR);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        peer.join();
        CHECK(sent == static_cast<ssize_t>(bytes.size()));
        CHECK(got == bytes.size());
        CHECK(std::memcmp(read.data(), bytes.data(), got) == 0);
    });
}

#ifdef __linux__
TEST_CASE("io op: statx matches stat, and a missing path gives -ENOENT") {
    on_each_backend([](Runtime& rt) {
        TempDir dir;
        const dstd::Path path = dir.join("file");
        const dstd::Path missing = dir.join("missing");
        write_text(path, "five!");
        REQUIRE(::chmod(path.c_str(), 0640) == 0);
        struct stat expected;
        REQUIRE(::stat(path.c_str(), &expected) == 0);
        runtime::io::Statx found{};
        runtime::io::Statx none{};
        ssize_t found_rc = 1;
        ssize_t missing_rc = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            found_rc = co_await runtime::io::statx(
                AT_FDCWD, path.c_str(), 0, runtime::io::STATX_BASIC_MASK,
                &found);
            missing_rc = co_await runtime::io::statx(
                AT_FDCWD, missing.c_str(), 0, runtime::io::STATX_BASIC_MASK,
                &none);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        CHECK(found_rc == 0);
        CHECK(found.size == static_cast<std::uint64_t>(expected.st_size));
        CHECK(found.mode == (expected.st_mode & 0xffffU));
        CHECK(found.ino == static_cast<std::uint64_t>(expected.st_ino));
        CHECK(missing_rc == -ENOENT);
    });
}

TEST_CASE("io op: fallocate grows a file") {
    on_each_backend([](Runtime& rt) {
        TempFile file;
        ssize_t grown = 1;
        auto body = [&]() -> coro::CoroTask<void> {
            grown = co_await runtime::io::fallocate(file.fd(), 0, 0, 8192);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        if (grown == -EOPNOTSUPP || grown == -ENOSYS) {
            MESSAGE("skipped: the file system has no fallocate");
            return;
        }
        CHECK(grown == 0);
        struct stat info;
        REQUIRE(::fstat(file.fd(), &info) == 0);
        CHECK(info.st_size == 8192);
#ifdef __linux__
        ssize_t reserved = 1;
        auto reserve = [&]() -> coro::CoroTask<void> {
            reserved = co_await runtime::io::fallocate(
                file.fd(), FALLOC_FL_KEEP_SIZE, 0, 16384);
        };
        dftu_utils_test::ok(rt.block_on(reserve()));
        // Some file systems grow a file but cannot reserve past its end.
        if (reserved != -EOPNOTSUPP) CHECK(reserved == 0);
        REQUIRE(::fstat(file.fd(), &info) == 0);
        CHECK(info.st_size == 8192);
#endif
    });
}

TEST_CASE("io op: sync_file_range gives zero, and -EBADF for a bad fd") {
    on_each_backend([](Runtime& rt) {
        TempFile file;
        REQUIRE(::pwrite(file.fd(), "0123456789", 10, 0) == 10);
        ssize_t synced = 1;
        ssize_t bad = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            synced = co_await runtime::io::sync_file_range(
                file.fd(), 0, 10, SYNC_FILE_RANGE_WRITE);
            bad = co_await runtime::io::sync_file_range(-1, 0, 10, 0);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        if (synced == -EOPNOTSUPP || synced == -ENOSYS) {
            MESSAGE("skipped: the file system has no sync_file_range");
            return;
        }
        CHECK(synced == 0);
        CHECK(bad == -EBADF);
    });
}

TEST_CASE("io op: splice moves the bytes of a file into a pipe") {
    on_each_backend([](Runtime& rt) {
        TempFile file;
        REQUIRE(::pwrite(file.fd(), "splice me", 9, 0) == 9);
        int fds[2];
        REQUIRE(::pipe(fds) == 0);
        ssize_t moved = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            moved =
                co_await runtime::io::splice(file.fd(), 0, fds[1], -1, 9, 0);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        char bytes[16] = {};
        const ssize_t got = ::read(fds[0], bytes, sizeof(bytes));
        ::close(fds[0]);
        ::close(fds[1]);
        CHECK(moved == 9);
        CHECK(got == 9);
        CHECK(std::strcmp(bytes, "splice me") == 0);
    });
}

#ifdef __linux__
namespace {

void fill_pipe(int write_fd) {
    const int flags = ::fcntl(write_fd, F_GETFL);
    REQUIRE(::fcntl(write_fd, F_SETFL, flags | O_NONBLOCK) == 0);
    char block[4096] = {};
    while (::write(write_fd, block, sizeof(block)) > 0) {
    }
    REQUIRE(::fcntl(write_fd, F_SETFL, flags) == 0);
}

}  // namespace

TEST_CASE("io op: a splice into a full pipe ends on cancel on the pool") {
    TempFile file;
    REQUIRE(::pwrite(file.fd(), "x", 1, 0) == 1);
    int fds[2];
    REQUIRE(::pipe(fds) == 0);
    fill_pipe(fds[1]);
    IoOp op{};
    op.kind = IoOpKind::Splice;
    op.handle = file.fd();
    op.out_fd = fds[1];
    op.offset = 0;
    op.out_offset = -1;
    op.length = 1;
    check_ends_on_cancel(op);
    ::close(fds[0]);
    ::close(fds[1]);
}

TEST_CASE("io op: a splice of a bad file does not wait for room") {
    int fds[2];
    REQUIRE(::pipe(fds) == 0);
    fill_pipe(fds[1]);
    IoOp op{};
    op.kind = IoOpKind::Splice;
    op.handle = -1;
    op.out_fd = fds[1];
    op.offset = -1;
    op.out_offset = -1;
    op.length = 1;
    runtime::io::ThreadPoolBackend pool(1);
    REQUIRE(pool.start().has_value());
    start_noted(pool, op);
    CHECK(wait_true(g_cancelled_op_ended, HANG_MS));
    pool.cancel_pending();
    pool.stop();
    CHECK(op.result == -EBADF);
    ::close(fds[0]);
    ::close(fds[1]);
}

TEST_CASE("io op: a tee into a full pipe ends on cancel on the pool") {
    int in[2];
    int out[2];
    REQUIRE(::pipe(in) == 0);
    REQUIRE(::pipe(out) == 0);
    REQUIRE(::write(in[1], "x", 1) == 1);
    fill_pipe(out[1]);
    IoOp op{};
    op.kind = IoOpKind::Tee;
    op.handle = in[0];
    op.out_fd = out[1];
    op.length = 1;
    check_ends_on_cancel(op);
    for (const int fd : {in[0], in[1], out[0], out[1]}) ::close(fd);
}

TEST_CASE("io op: a send to a closed peer gives EPIPE, not a signal") {
    on_each_backend([](Runtime& rt) {
        int fds[2];
        REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
        ::close(fds[1]);
        char byte = 'x';
        struct iovec part{&byte, 1};
        struct msghdr message{};
        message.msg_iov = &part;
        message.msg_iovlen = 1;
        ssize_t sent = 0;
        ssize_t sent_message = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            sent = co_await runtime::io::send(fds[0], &byte, 1);
            sent_message = co_await runtime::io::sendmsg(fds[0], &message, 0);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        ::close(fds[0]);
        CHECK(sent == -EPIPE);
        CHECK(sent_message == -EPIPE);
    });
}
#endif

namespace {

// Where a file system keeps extended attributes: a local disk when there is
// one, because tmpfs lacks user attributes before Linux 6.6.
dstd::String attribute_folder() {
    const dstd::Path disk = local_disk();
    return dstd::String(disk.empty() ? dstd::fs::temp_directory().c_str()
                                     : disk.c_str());
}

coro::CoroTask<void> futex_waiter(const std::uint32_t* word,
                                  std::atomic<bool>& waiting, ssize_t& result) {
    waiting.store(true, std::memory_order_release);
    result = co_await runtime::io::futex_wait(word, 0);
}

coro::CoroTask<void> futex_waker(std::uint32_t* word,
                                 std::atomic<bool>& waiting, ssize_t& woken) {
    while (!waiting.load(std::memory_order_acquire)) ::usleep(100);
    ::usleep(20000);
    std::atomic_ref<std::uint32_t>(*word).store(1, std::memory_order_release);
    woken = co_await runtime::io::futex_wake(word, 1);
}

coro::CoroTask<void> futexv_waiter(const runtime::io::FutexWaitv* waiters,
                                   std::atomic<bool>& waiting,
                                   ssize_t& result) {
    waiting.store(true, std::memory_order_release);
    result = co_await runtime::io::futex_waitv(waiters, 2);
}

runtime::io::FutexWaitv futex_entry(const std::uint32_t* word) {
    runtime::io::FutexWaitv entry{};
    entry.address = reinterpret_cast<std::uintptr_t>(word);
    entry.flags =
        runtime::io::IO_FUTEX_SIZE_U32 | runtime::io::IO_FUTEX_PRIVATE;
    return entry;
}

constexpr std::uint64_t RESOLVE_NO_SYMLINKS = 0x04;

}  // namespace

TEST_CASE("io op: openat2 opens a file, and its resolve flags refuse a link") {
    on_each_backend([](Runtime& rt) {
        TempDir dir;
        const dstd::Path path = dir.join("file");
        const dstd::Path link = dir.join("link");
        const dstd::Path missing = dir.join("missing");
        write_text(path, "opened");
        REQUIRE(::symlink(path.c_str(), link.c_str()) == 0);
        runtime::io::OpenHow plain{};
        plain.flags = O_RDONLY | O_CLOEXEC;
        runtime::io::OpenHow strict = plain;
        strict.resolve = RESOLVE_NO_SYMLINKS;
        dstd::Vector<dstd::Expected<dstd::File, int>> results;
        auto body = [&]() -> coro::CoroTask<void> {
            results.push_back(
                co_await runtime::io::openat2(AT_FDCWD, path.c_str(), plain));
            results.push_back(
                co_await runtime::io::openat2(AT_FDCWD, link.c_str(), plain));
            results.push_back(
                co_await runtime::io::openat2(AT_FDCWD, link.c_str(), strict));
            results.push_back(co_await runtime::io::openat2(
                AT_FDCWD, missing.c_str(), plain));
        };
        dftu_utils_test::ok(rt.block_on(body()));
        REQUIRE(results.size() == 4);
        const auto& opened = results[0];
        const auto& through_link = results[1];
        const auto& refused = results[2];
        const auto& absent = results[3];
        if (!opened && opened.error() == ENOSYS) {
            for (const auto& result : results) result.discard();
            MESSAGE("skipped: this kernel has no openat2");
            return;
        }
        REQUIRE(opened.has_value());
        const int fd = opened->native_handle();
        char bytes[16] = {};
        CHECK(::read(fd, bytes, sizeof(bytes) - 1) == 6);
        CHECK(std::strcmp(bytes, "opened") == 0);
        CHECK((::fcntl(fd, F_GETFD) & FD_CLOEXEC) != 0);
        CHECK(through_link.has_value());
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error() == ELOOP);
        REQUIRE_FALSE(absent.has_value());
        CHECK(absent.error() == ENOENT);
    });
}

TEST_CASE("io op: an extended attribute is set, read back and missing") {
    on_each_backend([](Runtime& rt) {
        TempDir dir(attribute_folder().c_str());
        const dstd::Path path = dir.join("file");
        write_text(path, "x");
        const int fd = ::open(path.c_str(), O_RDWR);
        REQUIRE(fd >= 0);
        char value[] = "by path";
        char fd_value[] = "by fd";
        char by_path[16] = {};
        char by_fd[16] = {};
        char none[16] = {};
        const runtime::io::XattrArgs set_path{"user.dftu_path", value, 7, 0};
        const runtime::io::XattrArgs get_path{"user.dftu_path", by_path,
                                              sizeof(by_path), 0};
        const runtime::io::XattrArgs set_fd{"user.dftu_fd", fd_value, 5, 0};
        const runtime::io::XattrArgs get_fd{"user.dftu_fd", by_fd,
                                            sizeof(by_fd), 0};
        const runtime::io::XattrArgs get_missing{"user.dftu_missing", none,
                                                 sizeof(none), 0};
        const runtime::io::XattrArgs create_again{"user.dftu_path", value, 7,
                                                  XATTR_CREATE};
        ssize_t set_rc = 1;
        ssize_t get_rc = 0;
        ssize_t fset_rc = 1;
        ssize_t fget_rc = 0;
        ssize_t missing_rc = 0;
        ssize_t fmissing_rc = 0;
        ssize_t again_rc = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            set_rc = co_await runtime::io::setxattr(path.c_str(), set_path);
            get_rc = co_await runtime::io::getxattr(path.c_str(), get_path);
            fset_rc = co_await runtime::io::fsetxattr(fd, set_fd);
            fget_rc = co_await runtime::io::fgetxattr(fd, get_fd);
            missing_rc =
                co_await runtime::io::getxattr(path.c_str(), get_missing);
            fmissing_rc = co_await runtime::io::fgetxattr(fd, get_missing);
            again_rc =
                co_await runtime::io::setxattr(path.c_str(), create_again);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        ::close(fd);
        if (set_rc == -EOPNOTSUPP || set_rc == -ENOSYS) {
            MESSAGE("skipped: the file system has no user attributes");
            return;
        }
        CHECK(set_rc == 0);
        CHECK(get_rc == 7);
        CHECK(std::memcmp(by_path, "by path", 7) == 0);
        CHECK(fset_rc == 0);
        CHECK(fget_rc == 5);
        CHECK(std::memcmp(by_fd, "by fd", 5) == 0);
        CHECK(missing_rc == -ENODATA);
        CHECK(fmissing_rc == -ENODATA);
        CHECK(again_rc == -EEXIST);
    });
}

TEST_CASE("io op: pipe makes a pipe and tee copies its bytes without taking") {
    on_each_backend([](Runtime& rt) {
        TempFile file;
        int source[2] = {-1, -1};
        int copy[2] = {-1, -1};
        ssize_t made = 1;
        ssize_t made_copy = 1;
        ssize_t put = 0;
        ssize_t teed = 0;
        ssize_t not_a_pipe = 0;
        auto body = [&]() -> coro::CoroTask<void> {
            made = co_await runtime::io::pipe(source, O_CLOEXEC);
            made_copy = co_await runtime::io::pipe(copy, 0);
            if (made != 0 || made_copy != 0) co_return;
            put = ::write(source[1], "tee me", 6);
            teed = co_await runtime::io::tee(source[0], copy[1], 6, 0);
            not_a_pipe = co_await runtime::io::tee(file.fd(), copy[1], 6, 0);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        REQUIRE(made == 0);
        REQUIRE(made_copy == 0);
        char first[16] = {};
        char second[16] = {};
        CHECK(put == 6);
        CHECK(teed == 6);
        CHECK(not_a_pipe == -EINVAL);
        CHECK(::read(copy[0], first, sizeof(first) - 1) == 6);
        CHECK(std::strcmp(first, "tee me") == 0);
        CHECK(::read(source[0], second, sizeof(second) - 1) == 6);
        CHECK(std::strcmp(second, "tee me") == 0);
        CHECK((::fcntl(source[0], F_GETFD) & FD_CLOEXEC) != 0);
        CHECK((::fcntl(copy[0], F_GETFD) & FD_CLOEXEC) == 0);
        for (const int fd : {source[0], source[1], copy[0], copy[1]}) {
            ::close(fd);
        }
    });
}

TEST_CASE("io op: a futex wait ends when a futex wake comes") {
    on_each_backend([](Runtime& rt) {
        alignas(4) std::uint32_t other = 9;
        ssize_t mismatch = 0;
        ssize_t empty_wake = -1;
        auto probe = [&]() -> coro::CoroTask<void> {
            mismatch = co_await runtime::io::futex_wait(&other, 0);
            empty_wake = co_await runtime::io::futex_wake(&other, 1);
        };
        dftu_utils_test::ok(rt.block_on(probe()));
        if (mismatch == -ENOSYS) {
            MESSAGE("skipped: this kernel has no futex");
            return;
        }
        CHECK(mismatch == -EAGAIN);
        CHECK(empty_wake == 0);

        alignas(4) std::uint32_t word = 0;
        std::atomic<bool> waiting{false};
        ssize_t wait_rc = 1;
        ssize_t woken = -1;
        dftu_utils_test::ok(rt.block_on(
            coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
                scope.spawn(futex_waiter(&word, waiting, wait_rc));
                scope.spawn(futex_waker(&word, waiting, woken));
                co_return;
            })));
        // The wait queues long before the wake. If it did not, the word had
        // changed already, and the wait gave -EAGAIN with no one to wake.
        CHECK((wait_rc == 0 || wait_rc == -EAGAIN));
        CHECK(woken == (wait_rc == 0 ? 1 : 0));
        CHECK(word == 1);
    });
}

TEST_CASE("io op: futex_waitv gives the index of the futex that woke") {
    on_each_backend([](Runtime& rt) {
        alignas(4) std::uint32_t changed[2] = {0, 1};
        const runtime::io::FutexWaitv stale[2] = {futex_entry(&changed[0]),
                                                  futex_entry(&changed[1])};
        ssize_t mismatch = 0;
        auto probe = [&]() -> coro::CoroTask<void> {
            mismatch = co_await runtime::io::futex_waitv(stale, 2);
        };
        dftu_utils_test::ok(rt.block_on(probe()));
        if (mismatch == -ENOSYS) {
            MESSAGE("skipped: this kernel has no futex_waitv");
            return;
        }
        CHECK(mismatch == -EAGAIN);

        alignas(4) std::uint32_t words[2] = {0, 0};
        const runtime::io::FutexWaitv waiters[2] = {futex_entry(&words[0]),
                                                    futex_entry(&words[1])};
        std::atomic<bool> waiting{false};
        ssize_t wait_rc = 1;
        ssize_t woken = -1;
        dftu_utils_test::ok(rt.block_on(
            coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
                scope.spawn(futexv_waiter(waiters, waiting, wait_rc));
                scope.spawn(futex_waker(&words[1], waiting, woken));
                co_return;
            })));
        CHECK((wait_rc == 1 || wait_rc == -EAGAIN));
        CHECK(woken == (wait_rc == 1 ? 1 : 0));
    });
}

TEST_CASE("io op: epoll_ctl adds a pipe and epoll_wait sees it ready") {
    on_each_backend([](Runtime& rt) {
        const int epoll_fd = ::epoll_create1(EPOLL_CLOEXEC);
        REQUIRE(epoll_fd >= 0);
        int fds[2];
        REQUIRE(::pipe(fds) == 0);
        struct epoll_event interest{};
        interest.events = EPOLLIN;
        interest.data.u64 = 42;
        struct epoll_event ready[2] = {};
        ssize_t added = 1;
        ssize_t added_again = 0;
        ssize_t count = 0;
        ssize_t removed = 1;
        DelayedByte writer(fds[1], 20);
        auto body = [&]() -> coro::CoroTask<void> {
            added = co_await runtime::io::epoll_ctl(epoll_fd, EPOLL_CTL_ADD,
                                                    fds[0], &interest);
            added_again = co_await runtime::io::epoll_ctl(
                epoll_fd, EPOLL_CTL_ADD, fds[0], &interest);
            count = co_await runtime::io::epoll_wait(epoll_fd, ready, 2);
            removed = co_await runtime::io::epoll_ctl(epoll_fd, EPOLL_CTL_DEL,
                                                      fds[0], &interest);
        };
        dftu_utils_test::ok(rt.block_on(body()));
        char byte = 0;
        CHECK(::read(fds[0], &byte, 1) == 1);
        ::close(fds[0]);
        ::close(fds[1]);
        ::close(epoll_fd);
        CHECK(added == 0);
        CHECK(added_again == -EEXIST);
        CHECK(count == 1);
        const std::uint64_t ready_data = ready[0].data.u64;
        CHECK(ready_data == 42);
        CHECK((ready[0].events & EPOLLIN) != 0);
        CHECK(removed == 0);
    });
}
#endif

TEST_CASE(
    "io op: a thread that leaves ends the writes its ring had no room for") {
    Runtime rt = make_runtime(runtime::io::IoBackendType::Auto);
    runtime::io::IoBackend& backend = rt.executor()->io_backend();
    TempFile file;
    constexpr int WRITES = 1000;
    dstd::Vector<Write> writes(WRITES);
    std::atomic<int> done{0};
    std::atomic<int> bad{0};
    dstd::Thread worker([&] {
        backend.attach_thread();
        for (Write& write : writes) {
            write.done = &done;
            write.bad = &bad;
            write.op.kind = IoOpKind::Pwrite;
            write.op.handle = file.fd();
            write.op.buffer = &write.value;
            write.op.length = sizeof(write.value);
            write.op.complete = &write_done;
            write.op.context = &write;
            backend.submit(write.op);
        }
        backend.flush();
        backend.detach_thread();
    });
    worker.join();
    wait_for(done, WRITES);
    CHECK(bad.load() == 0);
}

TEST_CASE("io op: each read submitted after a cancel ends as cancelled") {
    Runtime rt = make_runtime(runtime::io::IoBackendType::Auto);
    runtime::io::IoBackend& backend = rt.executor()->io_backend();
    if (backend.name() != "io_uring") {
        MESSAGE("skipped: needs the io_uring backend");
        return;
    }
    int fds[2];
    REQUIRE(::pipe(fds) == 0);
    backend.cancel_pending();
    std::atomic<int> done{0};
    PeerRead reads[3];
    int submitted = 0;
    for (PeerRead& read : reads) {
        read.done = &done;
        read.op.kind = IoOpKind::Read;
        read.op.handle = fds[0];
        read.op.buffer = &read.byte;
        read.op.length = 1;
        read.op.complete = &peer_read_done;
        read.op.context = &read;
        backend.submit(read.op);
        backend.flush();
        wait_for(done, ++submitted);
        CHECK(read.op.result == -ECANCELED);
    }
    ::close(fds[0]);
    ::close(fds[1]);
}

TEST_CASE("io op: a file write passes reads that wait on a peer") {
    // Before the runtime, whose shutdown completes any read a failure leaves.
    constexpr int READS = 1200;
    dstd::Vector<PeerRead> reads(READS);
    std::atomic<int> read_done{0};
    Runtime rt = make_runtime(runtime::io::IoBackendType::Auto);
    runtime::io::IoBackend& backend = rt.executor()->io_backend();
    // The thread pools run a blocked read on a thread, so only the ring can do
    // this with few threads.
    if (backend.name() != "io_uring") return;
    int fds[2];
    REQUIRE(::pipe(fds) == 0);
    TempFile file;
    // READS is more than both the SQ and the CQ hold.
    for (PeerRead& read : reads) {
        read.done = &read_done;
        read.op.kind = IoOpKind::Read;
        read.op.handle = fds[0];
        read.op.buffer = &read.byte;
        read.op.length = 1;
        read.op.complete = &peer_read_done;
        read.op.context = &read;
        backend.submit(read.op);
    }
    backend.flush();

    std::atomic<int> written{0};
    std::atomic<int> write_bad{0};
    Write write;
    write.done = &written;
    write.bad = &write_bad;
    write.op.kind = IoOpKind::Pwrite;
    write.op.handle = file.fd();
    write.op.buffer = &write.value;
    write.op.length = sizeof(write.value);
    write.op.complete = &write_done;
    write.op.context = &write;
    backend.submit(write.op);
    backend.flush();
    for (int waited = 0; waited < HANG_MS && written.load() == 0; ++waited) {
        ::usleep(1000);
    }
    CHECK(written.load() == 1);
    CHECK(write_bad.load() == 0);

    dstd::Vector<char> bytes(READS, 'x');
    std::size_t sent = 0;
    while (sent < bytes.size()) {
        const ssize_t put =
            ::write(fds[1], bytes.data() + sent, bytes.size() - sent);
        REQUIRE(put > 0);
        sent += static_cast<std::size_t>(put);
    }
    wait_for(read_done, READS);
    ::close(fds[0]);
    ::close(fds[1]);
}
