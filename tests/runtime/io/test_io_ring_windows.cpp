// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/random.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/io_ring_windows.h>
#include <doctest/doctest.h>
#include <mmix_lcg.h>
#include <windows.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <mutex>
#include <thread>
#include <utility>

using namespace dftracer::utils;
using runtime::io::IoOp;
using runtime::io::IoOpKind;
using runtime::io::WorkerRings;

namespace {

constexpr std::size_t PAGE_BYTES = 4096;
constexpr std::size_t PAGE_WORDS = PAGE_BYTES / sizeof(std::uint64_t);
constexpr std::size_t PAGE_COUNT = 2048;
constexpr std::int64_t FILE_BYTES = PAGE_COUNT * PAGE_BYTES;
// The completion queue of a ring holds this many operations.
constexpr std::size_t RING_COMPLETIONS = 128;
// More than both queues of a ring hold.
constexpr std::size_t MORE_THAN_A_RING = 1000;
constexpr std::chrono::seconds RACE_TIME{3};
constexpr std::int64_t LONG_PARK_MS = 10000;
constexpr std::uint64_t LOST_WAKE_NS = 5'000'000'000ULL;

struct alignas(PAGE_BYTES) Page {
    std::uint64_t words[PAGE_WORDS];

    void fill(std::size_t page) {
        for (std::size_t i = 0; i < PAGE_WORDS; ++i)
            words[i] = page * PAGE_WORDS + i;
    }
    bool holds(std::size_t page) const {
        for (std::size_t i = 0; i < PAGE_WORDS; ++i)
            if (words[i] != page * PAGE_WORDS + i) return false;
        return true;
    }
};

/// A file whose words count up, removed at the end.
class CountedFile {
   public:
    CountedFile()
        : path_(dstd::fs::temp_directory() /
                dstd::fmt<"dftu-ring-{:016x}.bin">(dstd::unique_bits())) {
        dstd::Vector<Page> pages(PAGE_COUNT);
        for (std::size_t i = 0; i < PAGE_COUNT; ++i) pages[i].fill(i);
        const dstd::File file =
            open(dstd::Access::ReadWrite, dstd::Creation::AlwaysNew);
        REQUIRE(file.write_all_at(
            0, dstd::ByteView(reinterpret_cast<const char*>(pages.data()),
                              static_cast<std::size_t>(FILE_BYTES))));
    }
    ~CountedFile() { dstd::fs::remove(path_).discard(); }
    CountedFile(const CountedFile&) = delete;
    CountedFile& operator=(const CountedFile&) = delete;

    dstd::File open(dstd::Access access,
                    dstd::Creation creation = dstd::Creation::OpenExisting,
                    dstd::Caching caching = dstd::Caching::Normal) const {
        auto file = dstd::File::open(path_, {access, creation, caching});
        REQUIRE(file);
        return std::move(*file);
    }
    dstd::File cached() const { return open(dstd::Access::Read); }
    dstd::File direct() const {
        return open(dstd::Access::Read, dstd::Creation::OpenExisting,
                    dstd::Caching::Bypass);
    }

   private:
    dstd::Path path_;
};

void count_one(IoOp& ended) noexcept {
    if (ended.context != nullptr)
        static_cast<std::atomic<std::size_t>*>(ended.context)->fetch_add(1);
}

IoOp make_op(IoOpKind kind, const dstd::File& file, void* buffer,
             std::size_t size, std::int64_t offset) {
    IoOp op;
    op.kind = kind;
    op.handle = file.native_handle();
    op.buffer = buffer;
    op.length = size;
    op.offset = offset;
    op.complete = count_one;
    return op;
}

/// The part of a backend that runs what the rings refuse, on one thread.
class Pool {
   public:
    Pool() : thread_([this] { run(); }) {}
    ~Pool() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        wake_.notify_one();
        thread_.join();
    }

    void submit(IoOp& op) {
        count_.fetch_add(1);
        taken_.fetch_add(1);
        {
            std::lock_guard<std::mutex> lock(mutex_);
            waiting_.push_back(&op);
        }
        wake_.notify_one();
    }
    std::size_t count() const { return count_.load(); }
    std::size_t taken() const { return taken_.load(); }

   private:
    void run() {
        std::unique_lock<std::mutex> lock(mutex_);
        for (;;) {
            wake_.wait(lock, [this] { return stopping_ || !waiting_.empty(); });
            if (waiting_.empty()) return;
            IoOp& op = *waiting_.front();
            waiting_.pop_front();
            lock.unlock();
            dstd::File file = dstd::File::from_native_handle(op.handle);
            auto got = file.read_at(
                static_cast<std::uint64_t>(op.offset),
                {static_cast<std::uint8_t*>(op.buffer), op.length});
            (void)file.release();
            op.result = got ? static_cast<std::int64_t>(*got) : -EIO;
            op.complete(op);
            count_.fetch_sub(1);
            lock.lock();
        }
    }

    std::atomic<std::size_t> count_{0};
    std::atomic<std::size_t> taken_{0};
    std::mutex mutex_;
    std::condition_variable wake_;
    dstd::Deque<IoOp*> waiting_;
    bool stopping_ = false;
    dstd::Thread thread_;
};

/// The rings with a pool behind them, as a backend has.
struct Backend {
    WorkerRings rings;
    Pool pool;

    void submit(IoOp& op) {
        if (!rings.submit(op)) pool.submit(op);
    }
    std::size_t in_flight() const {
        // Two statements, as C++ gives the two sides of a + no order and work
        // moves from the rings to the pool.
        const std::size_t on_rings = rings.in_flight();
        return on_rings + pool.count();
    }
};

/// Page reads in a row. Each completion starts the next one until `left` is 0
/// or `should_stop` is set.
struct Chain {
    IoOp op;
    dstd::Vector<Page> page = dstd::Vector<Page>(1);
    Backend* backend = nullptr;
    std::uint64_t random = 0;
    std::size_t at = 0;
    std::size_t left = 0;
    bool should_flush = false;
    bool should_poll = false;
    std::atomic<bool> should_stop{false};
    // Two counts, as the pool can end a chain before start returns.
    std::atomic<std::uint64_t> starts{0};
    std::atomic<std::uint64_t> ends{0};
    std::atomic<std::size_t> done{0};
    std::atomic<std::size_t> wrong{0};

    void start(Backend& to, const dstd::File& file, std::uint64_t seed,
               std::size_t reads) {
        backend = &to;
        random = seed;
        left = reads;
        op = make_op(IoOpKind::Pread, file, page.data(), PAGE_BYTES, 0);
        op.context = this;
        op.complete = [](IoOp& ended) noexcept {
            static_cast<Chain*>(ended.context)->next();
        };
        submit();
        starts.fetch_add(1);
    }
    /// Which life runs, or 0 for none.
    std::uint64_t life() const {
        const std::uint64_t ended = ends.load();
        const std::uint64_t started = starts.load();
        return started > ended ? started : 0;
    }
    bool is_alive() const { return life() != 0; }

    void submit() {
        random = mmix_lcg_step(random);
        at = (random >> 33) % PAGE_COUNT;
        page[0].words[0] = ~std::uint64_t{0};
        op.offset = static_cast<std::int64_t>(at * PAGE_BYTES);
        backend->submit(op);
    }

    void next() {
        if (op.result != static_cast<std::int64_t>(PAGE_BYTES) ||
            !page[0].holds(at))
            wrong.fetch_add(1);
        done.fetch_add(1);
        // Before the count falls, so a zero proves that no chain lives.
        if (--left == 0 || should_stop.load()) {
            ends.fetch_add(1);
            return;
        }
        // Once submitted, another thread can end the chain and start it again.
        Backend& to = *backend;
        const bool flush_now = should_flush;
        const bool poll_now = should_poll;
        submit();
        if (flush_now) to.rings.flush();
        if (poll_now) (void)to.rings.poll();
    }
};

/// Whether the count is zero while @p chain lives.
bool counts_too_few(const Backend& backend, const Chain& chain) {
    const std::uint64_t before = chain.life();
    return backend.in_flight() == 0 && before != 0 && chain.life() == before;
}

/// What an idle worker does until @p done() holds. Gives the count of parks
/// that nothing ended in time.
template <class Done>
std::size_t work_until(WorkerRings& rings, Done done) {
    std::size_t lost = 0;
    while (!done()) {
        rings.flush();
        if (rings.poll() != 0) continue;
        if (done()) break;
        void* const token = rings.prepare_park();
        if (token == nullptr) {
            std::this_thread::yield();
            continue;
        }
        const std::uint64_t before = dstd::steady_now_ns();
        rings.park(token, LONG_PARK_MS);
        if (dstd::steady_now_ns() - before > LOST_WAKE_NS) ++lost;
        rings.finish_park(token);
    }
    return lost;
}

/// A worker that computes: it never looks at its ring.
template <class Done>
bool compute_until(Done done) {
    const auto limit = dstd::steady_now() + std::chrono::seconds(10);
    while (!done()) {
        if (dstd::steady_now() > limit) return false;
        std::this_thread::yield();
    }
    return true;
}

/// Waits until nothing uses the memory of a test, also after a failed check.
void drain(const Backend& backend) {
    while (backend.in_flight() != 0) std::this_thread::yield();
}

bool has_rings() {
    if (WorkerRings::is_available()) return true;
    MESSAGE("skipped: this Windows has no I/O ring that writes");
    return false;
}

struct Pipe {
    HANDLE reader = INVALID_HANDLE_VALUE;
    HANDLE writer = INVALID_HANDLE_VALUE;

    explicit Pipe(DWORD writer_flags = 0) {
        const auto name =
            dstd::fmt<"\\\\.\\pipe\\dftu-ring-{:016x}">(dstd::unique_bits());
        reader = ::CreateNamedPipeA(name.c_str(),
                                    PIPE_ACCESS_INBOUND | FILE_FLAG_OVERLAPPED,
                                    0, 1, 4096, 4096, 0, nullptr);
        writer = ::CreateFileA(name.c_str(), GENERIC_WRITE, 0, nullptr,
                               OPEN_EXISTING, writer_flags, nullptr);
        REQUIRE(reader != INVALID_HANDLE_VALUE);
        REQUIRE(writer != INVALID_HANDLE_VALUE);
    }
    ~Pipe() {
        close(reader);
        close(writer);
    }
    static void close(HANDLE& handle) {
        if (handle != INVALID_HANDLE_VALUE) (void)::CloseHandle(handle);
        handle = INVALID_HANDLE_VALUE;
    }
    IoOp read(char& byte, std::atomic<std::size_t>& done) const {
        IoOp op;
        op.kind = IoOpKind::Pread;
        op.handle = dstd::internal::from_system(reader);
        op.buffer = &byte;
        op.length = 1;
        op.context = &done;
        op.complete = count_one;
        return op;
    }
    void write(std::size_t count) const {
        for (; count > 0; --count) {
            DWORD wrote = 0;
            CHECK(::WriteFile(writer, "x", 1, &wrote, nullptr));
        }
    }
};

}  // namespace

TEST_CASE("reads and writes move the right bytes") {
    if (!has_rings()) return;
    const CountedFile file;
    WorkerRings rings;
    rings.attach_thread();
    for (const bool is_direct : {false, true}) {
        CAPTURE(is_direct);
        const dstd::File reader = is_direct ? file.direct() : file.cached();
        constexpr std::size_t COUNT = 300;
        dstd::Vector<Page> pages(COUNT);
        dstd::Vector<IoOp> ops;
        std::atomic<std::size_t> done{0};
        for (std::size_t i = 0; i < COUNT; ++i) {
            ops.push_back(make_op(
                IoOpKind::Pread, reader, &pages[i], PAGE_BYTES,
                static_cast<std::int64_t>(i * 7 % PAGE_COUNT * PAGE_BYTES)));
            ops.back().context = &done;
        }
        for (IoOp& op : ops) REQUIRE(rings.submit(op));
        CHECK(rings.in_flight() == COUNT);
        CHECK(work_until(rings, [&] { return done.load() == COUNT; }) == 0);
        CHECK(rings.in_flight() == 0);
        std::size_t wrong = 0;
        for (std::size_t i = 0; i < COUNT; ++i) {
            if (ops[i].result != static_cast<std::int64_t>(PAGE_BYTES) ||
                !pages[i].holds(i * 7 % PAGE_COUNT))
                ++wrong;
        }
        CHECK(wrong == 0);
    }

    const dstd::File both = file.open(dstd::Access::ReadWrite);
    constexpr std::size_t WRITES = 200;
    dstd::Vector<Page> written(WRITES);
    dstd::Vector<IoOp> writes;
    std::atomic<std::size_t> done{0};
    for (std::size_t i = 0; i < WRITES; ++i) {
        written[i].fill(PAGE_COUNT + i);
        writes.push_back(
            make_op(IoOpKind::Pwrite, both, &written[i], PAGE_BYTES,
                    static_cast<std::int64_t>((PAGE_COUNT + i) * PAGE_BYTES)));
        writes.back().context = &done;
    }
    for (IoOp& op : writes) REQUIRE(rings.submit(op));
    CHECK(work_until(rings, [&] { return done.load() == WRITES; }) == 0);
    std::size_t wrong = 0;
    for (std::size_t i = 0; i < WRITES; ++i) {
        Page page;
        auto read = both.read_exact_at(
            (PAGE_COUNT + i) * PAGE_BYTES,
            {reinterpret_cast<std::uint8_t*>(&page), PAGE_BYTES});
        if (writes[i].result != static_cast<std::int64_t>(PAGE_BYTES) ||
            !read || !page.holds(PAGE_COUNT + i))
            ++wrong;
    }
    CHECK(wrong == 0);
    rings.detach_thread();
}

TEST_CASE("an operation that fails has its own error and spares the others") {
    if (!has_rings()) return;
    const CountedFile file;
    WorkerRings rings;
    rings.attach_thread();
    const dstd::File reader = file.cached();
    const dstd::File direct = file.direct();
    const dstd::File writer = file.open(dstd::Access::Write);
    // Opens the ring, whose handles could take the number of the closed file.
    IoOp first = make_op(IoOpKind::Pread, reader, nullptr, 0, 0);
    REQUIRE(rings.submit(first));
    CHECK(work_until(rings, [&] { return rings.in_flight() == 0; }) == 0);
    dstd::File closed = file.cached();
    const dstd::NativeHandle stale = closed.native_handle();
    REQUIRE(closed.close());
    const dstd::File none;
    Page pages[16];
    std::memset(pages, 0, sizeof(pages));

    struct Case {
        IoOp op;
        std::int64_t result;
    };
    Case cases[] = {
        {make_op(IoOpKind::Pread, reader, &pages[0], PAGE_BYTES, 0),
         PAGE_BYTES},
        {make_op(IoOpKind::Pread, closed, &pages[1], PAGE_BYTES, 0), -EBADF},
        {make_op(IoOpKind::Pread, none, &pages[2], PAGE_BYTES, 0), -EBADF},
        {make_op(IoOpKind::Pread, writer, &pages[3], PAGE_BYTES, 0), -EACCES},
        {make_op(IoOpKind::Pwrite, reader, &pages[4], PAGE_BYTES, 0), -EACCES},
        {make_op(IoOpKind::Pread, reader, &pages[5], PAGE_BYTES, -1), -EINVAL},
        {make_op(IoOpKind::Pwrite, writer, &pages[6], PAGE_BYTES, -1), -EINVAL},
        {make_op(IoOpKind::Pread, direct, &pages[7], 100, 0), -EINVAL},
        {make_op(IoOpKind::Pread, reader, &pages[8], PAGE_BYTES,
                 FILE_BYTES - 100),
         100},
        {make_op(IoOpKind::Pread, reader, &pages[9], PAGE_BYTES, FILE_BYTES),
         0},
        {make_op(IoOpKind::Pread, direct, &pages[10], PAGE_BYTES,
                 FILE_BYTES + FILE_BYTES),
         0},
        {make_op(IoOpKind::Pread, reader, nullptr, 0, 0), 0},
        {make_op(IoOpKind::Pwrite, writer, nullptr, 0, 0), 0},
        {make_op(IoOpKind::Pread, reader, &pages[11], PAGE_BYTES, PAGE_BYTES),
         PAGE_BYTES},
    };
    cases[1].op.handle = stale;
    std::atomic<std::size_t> done{0};
    for (Case& one : cases) {
        one.op.context = &done;
        REQUIRE(rings.submit(one.op));
    }
    CHECK(work_until(rings, [&] { return done.load() == std::size(cases); }) ==
          0);
    for (std::size_t i = 0; i < std::size(cases); ++i) {
        CAPTURE(i);
        CHECK(cases[i].op.result == cases[i].result);
    }
    CHECK(pages[0].holds(0));
    CHECK(pages[11].holds(1));
    CHECK(rings.in_flight() == 0);
    auto stat = reader.stat();
    REQUIRE(stat);
    CHECK(stat->size == static_cast<std::uint64_t>(FILE_BYTES));

    rings.detach_thread();
}

TEST_CASE("a park returns at once for an operation that never started") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File reader = file.cached();
    // New rings, as an event left from before would end the park too.
    WorkerRings rings;
    rings.attach_thread();
    Page page;
    std::atomic<std::size_t> done{0};
    IoOp op = make_op(IoOpKind::Pread, reader, &page, PAGE_BYTES, -1);
    op.context = &done;
    REQUIRE(rings.submit(op));
    void* const token = rings.prepare_park();
    REQUIRE(token != nullptr);
    const std::uint64_t before = dstd::steady_now_ns();
    rings.park(token, LONG_PARK_MS);
    CHECK(dstd::steady_now_ns() - before < LOST_WAKE_NS);
    CHECK(done.load() == 0);
    rings.finish_park(token);
    CHECK(done.load() == 1);
    CHECK(op.result == -EINVAL);
    rings.detach_thread();
}

TEST_CASE("the rings refuse what has to run elsewhere") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File reader = file.cached();
    WorkerRings rings;
    Page page;
    IoOp op = make_op(IoOpKind::Pread, reader, &page, PAGE_BYTES, 0);
    CHECK_FALSE(rings.submit(op));
    rings.attach_thread();
    CHECK(rings.submit(op));
    CHECK(work_until(rings, [&] { return rings.in_flight() == 0; }) == 0);
    op.kind = IoOpKind::Read;
    CHECK_FALSE(rings.submit(op));
    op.kind = IoOpKind::Fsync;
    CHECK_FALSE(rings.submit(op));
    CHECK(rings.in_flight() == 0);
    CHECK(rings.prepare_park() == nullptr);
    rings.detach_thread();
    op.kind = IoOpKind::Pread;
    CHECK_FALSE(rings.submit(op));
    rings.clear();
    page.words[0] = ~std::uint64_t{0};
    op.result = 0;
    rings.attach_thread();
    CHECK(rings.submit(op));
    rings.detach_thread();
    CHECK(op.result == static_cast<std::int64_t>(PAGE_BYTES));
    CHECK(page.holds(0));
}

TEST_CASE("more operations than a ring holds end while their worker computes") {
    if (!has_rings()) return;
    const CountedFile file;
    WorkerRings rings;
    std::atomic<bool> stop{false};
    dstd::Thread monitor([&] {
        while (!stop.load()) {
            (void)rings.poll();
            std::this_thread::yield();
        }
    });
    rings.attach_thread();
    for (const bool is_direct : {false, true}) {
        CAPTURE(is_direct);
        const dstd::File reader = is_direct ? file.direct() : file.cached();
        dstd::Vector<Page> pages(MORE_THAN_A_RING);
        dstd::Vector<IoOp> ops;
        std::atomic<std::size_t> done{0};
        for (std::size_t i = 0; i < MORE_THAN_A_RING; ++i) {
            ops.push_back(make_op(IoOpKind::Pread, reader, &pages[i],
                                  PAGE_BYTES,
                                  static_cast<std::int64_t>(i * PAGE_BYTES)));
            ops.back().context = &done;
        }
        for (IoOp& op : ops) REQUIRE(rings.submit(op));
        rings.flush();
        CHECK(compute_until([&] { return done.load() == MORE_THAN_A_RING; }));
        CHECK(work_until(rings, [&] { return rings.in_flight() == 0; }) == 0);
        std::size_t wrong = 0;
        for (std::size_t i = 0; i < MORE_THAN_A_RING; ++i)
            if (!pages[i].holds(i)) ++wrong;
        CHECK(wrong == 0);
    }
    stop.store(true);
    monitor.join();
    CHECK(rings.in_flight() == 0);
    rings.detach_thread();
}

TEST_CASE("a chain of cached reads does not hold the thread") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File reader = file.cached();
    Backend backend;
    backend.rings.attach_thread();
    Chain chain;
    chain.should_flush = true;
    chain.start(backend, reader, 1, ~std::size_t{0});
    for (std::size_t i = 0; i < 100; ++i) {
        backend.rings.flush();
        (void)backend.rings.poll();
        if (void* const token = backend.rings.prepare_park()) {
            backend.rings.park(token, LONG_PARK_MS);
            backend.rings.finish_park(token);
        }
        CHECK(chain.is_alive());
    }
    CHECK(chain.done.load() >= 100);
    chain.should_stop.store(true);
    CHECK(work_until(backend.rings, [&] { return !chain.is_alive(); }) == 0);
    drain(backend);
    CHECK(chain.wrong.load() == 0);
    CHECK(backend.in_flight() == 0);
    CHECK(backend.pool.taken() == 0);
    backend.rings.detach_thread();
}

TEST_CASE("a park never sleeps past a completion") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File reader = file.direct();
    for (const std::size_t depth : {std::size_t{1}, std::size_t{8}}) {
        CAPTURE(depth);
        Backend backend;
        std::atomic<std::size_t> lost{0};
        std::atomic<std::size_t> wrong{0};
        dstd::Vector<dstd::Thread> workers;
        for (std::uint64_t w = 0; w < 6; ++w) {
            workers.emplace_back([&, w] {
                backend.rings.attach_thread();
                const auto end = dstd::steady_now() + RACE_TIME;
                dstd::Vector<Chain> chains(depth);
                const auto count_alive = [&] {
                    std::size_t count = 0;
                    for (const Chain& chain : chains) count += chain.is_alive();
                    return count;
                };
                std::uint64_t seed = w;
                while (dstd::steady_now() < end) {
                    for (Chain& chain : chains)
                        if (!chain.is_alive())
                            chain.start(backend, reader, seed += 100, 200);
                    lost += work_until(backend.rings,
                                       [&] { return count_alive() < depth; });
                }
                lost += work_until(backend.rings,
                                   [&] { return count_alive() == 0; });
                for (const Chain& chain : chains) wrong += chain.wrong.load();
                backend.rings.detach_thread();
                // A thief may still use a chain.
                while (backend.in_flight() != 0) std::this_thread::yield();
            });
        }
        for (dstd::Thread& worker : workers) worker.join();
        CHECK(lost.load() == 0);
        CHECK(wrong.load() == 0);
        CHECK(backend.in_flight() == 0);
    }
}

TEST_CASE("an unpark ends a park, also one that comes first") {
    if (!has_rings()) return;
    WorkerRings rings;
    std::atomic<void*> parked{nullptr};
    std::atomic<std::size_t> rounds{0};
    std::atomic<std::size_t> lost{0};
    std::atomic<bool> stop{false};
    const Pipe pipe;
    dstd::Thread worker([&] {
        rings.attach_thread();
        // A read that waits, so there is something to park for.
        char byte = 0;
        IoOp op;
        op.kind = IoOpKind::Pread;
        op.handle = dstd::internal::from_system(pipe.reader);
        op.buffer = &byte;
        op.length = 1;
        op.complete = [](IoOp&) noexcept {};
        CHECK(rings.submit(op));
        while (!stop.load()) {
            rings.flush();
            void* const token = rings.prepare_park();
            if (token == nullptr) break;
            const std::uint64_t before = dstd::steady_now_ns();
            parked.store(token);
            rings.park(token, LONG_PARK_MS);
            if (dstd::steady_now_ns() - before > LOST_WAKE_NS)
                lost.fetch_add(1);
            // Waits for the waker, as the executor does with its lock.
            while (parked.load() != nullptr) std::this_thread::yield();
            rings.finish_park(token);
            rounds.fetch_add(1);
        }
        CHECK(work_until(rings, [&] { return rings.in_flight() == 0; }) == 0);
        CHECK(op.result == 1);
        CHECK(byte == 'x');
        rings.detach_thread();
    });
    const auto end = dstd::steady_now() + RACE_TIME;
    std::uint64_t random = 1;
    while (dstd::steady_now() < end) {
        void* const token = parked.load();
        if (token == nullptr) continue;
        random = mmix_lcg_step(random);
        for (std::uint64_t i = (random >> 33) % 2000; i > 0; --i)
            (void)parked.load();
        WorkerRings::unpark(token);
        parked.store(nullptr);
    }
    stop.store(true);
    DWORD wrote = 0;
    CHECK(::WriteFile(pipe.writer, "x", 1, &wrote, nullptr));
    while (rings.in_flight() != 0) {
        if (void* const token = parked.exchange(nullptr))
            WorkerRings::unpark(token);
        std::this_thread::yield();
    }
    worker.join();
    CHECK(lost.load() == 0);
    CHECK(rounds.load() > 1000);
}

TEST_CASE("a cancel wakes a parked worker and ends the reads of a pipe") {
    if (!has_rings()) return;
    // More than a ring holds.
    constexpr std::size_t COUNT = 300;
    WorkerRings rings;
    const Pipe pipe;
    std::atomic<std::size_t> done{0};
    std::atomic<bool> parks{false};
    char byte = 0;
    dstd::Vector<IoOp> ops;
    for (std::size_t i = 0; i < COUNT; ++i)
        ops.push_back(pipe.read(byte, done));
    dstd::Thread worker([&] {
        rings.attach_thread();
        for (IoOp& op : ops) CHECK(rings.submit(op));
        rings.flush();
        void* const token = rings.prepare_park();
        REQUIRE(token != nullptr);
        parks.store(true);
        const std::uint64_t before = dstd::steady_now_ns();
        rings.park(token, LONG_PARK_MS);
        CHECK(dstd::steady_now_ns() - before < LOST_WAKE_NS);
        rings.finish_park(token);
        CHECK(work_until(rings, [&] { return done.load() == COUNT; }) == 0);
        rings.detach_thread();
    });
    while (!parks.load()) std::this_thread::yield();
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    CHECK(done.load() == 0);
    rings.cancel_pending();
    worker.join();
    for (const IoOp& op : ops) CHECK(op.result == -ECANCELED);
}

TEST_CASE("a read that starts after a cancel leaves the bytes in the pipe") {
    if (!has_rings()) return;
    constexpr std::size_t COUNT = 100;
    WorkerRings rings;
    rings.attach_thread();
    const Pipe pipe;
    pipe.write(COUNT);
    std::atomic<std::size_t> done{0};
    char byte = 0;
    dstd::Vector<IoOp> ops;
    for (std::size_t i = 0; i < COUNT; ++i)
        ops.push_back(pipe.read(byte, done));
    rings.cancel_pending();
    for (IoOp& op : ops) CHECK(rings.submit(op));
    CHECK(work_until(rings, [&] { return done.load() == COUNT; }) == 0);
    for (const IoOp& op : ops) CHECK(op.result == -ECANCELED);
    DWORD left = 0;
    CHECK(::PeekNamedPipe(pipe.reader, nullptr, 0, nullptr, &left, nullptr));
    CHECK(left == COUNT);
    rings.detach_thread();
}

TEST_CASE("what a thief's completion starts goes to the pool") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File reader = file.cached();
    const Pipe pipe;
    Backend backend;
    struct Start {
        Backend& backend;
        IoOp next;
        dstd::Thread::Id by;
    };
    Page page;
    std::atomic<std::size_t> done{0};
    Start start{backend,
                make_op(IoOpKind::Pread, reader, &page, PAGE_BYTES, PAGE_BYTES),
                {}};
    start.next.context = &done;
    char byte = 0;
    IoOp wait;
    wait.kind = IoOpKind::Pread;
    wait.handle = dstd::internal::from_system(pipe.reader);
    wait.buffer = &byte;
    wait.length = 1;
    wait.context = &start;
    wait.complete = [](IoOp& ended) noexcept {
        auto& own = *static_cast<Start*>(ended.context);
        own.by = dstd::Thread::current_id();
        own.backend.submit(own.next);
        own.backend.rings.flush();
    };
    backend.rings.attach_thread();
    REQUIRE(backend.rings.submit(wait));
    backend.rings.flush();
    dstd::Thread::Id thief_id;
    dstd::Thread([&] {
        thief_id = dstd::Thread::current_id();
        backend.rings.attach_thread();
        // Its own ring takes work before and after.
        for (int i = 0; i < 2; ++i) {
            Page other;
            IoOp own = make_op(IoOpKind::Pread, reader, &other, PAGE_BYTES, 0);
            CHECK(backend.rings.submit(own));
            CHECK(work_until(backend.rings, [&] {
                      return own.result ==
                             static_cast<std::int64_t>(PAGE_BYTES);
                  }) == 0);
            if (i == 1) break;
            DWORD wrote = 0;
            CHECK(::WriteFile(pipe.writer, "x", 1, &wrote, nullptr));
            CHECK(compute_until([&] {
                (void)backend.rings.poll();
                return backend.in_flight() == 0;
            }));
        }
        backend.rings.detach_thread();
    }).join();
    backend.rings.detach_thread();
    drain(backend);
    CHECK(start.by == thief_id);
    CHECK(byte == 'x');
    CHECK(backend.pool.taken() == 1);
    CHECK(done.load() == 1);
    CHECK(page.holds(1));
}

TEST_CASE("thieves meet owners that park, leave and compute") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File cached = file.cached();
    const dstd::File direct = file.direct();
    Backend backend;
    constexpr std::size_t OWNERS = 4;
    constexpr std::size_t CHAINS = 5;
    dstd::Vector<Chain> all(OWNERS * CHAINS);
    std::atomic<bool> stop{false};
    std::atomic<std::size_t> zeros{0};
    std::atomic<std::size_t> lost{0};
    std::atomic<std::size_t> wrong{0};
    std::atomic<std::size_t> stolen{0};
    std::atomic<std::size_t> reads{0};
    std::atomic<std::size_t> stuck{0};

    dstd::Vector<dstd::Thread> thieves;
    for (int t = 0; t < 2; ++t) {
        thieves.emplace_back([&] {
            while (!stop.load()) stolen += backend.rings.poll();
        });
    }
    thieves.emplace_back([&] {
        while (!stop.load())
            for (const Chain& chain : all)
                if (counts_too_few(backend, chain)) zeros.fetch_add(1);
    });

    dstd::Vector<dstd::Thread> owners;
    for (std::size_t w = 0; w < OWNERS; ++w) {
        owners.emplace_back([&, w] {
            const auto end = dstd::steady_now() + 2 * RACE_TIME;
            std::uint64_t random = w;
            const dstd::Span<Chain> chains(&all[w * CHAINS], CHAINS);
            while (dstd::steady_now() < end) {
                backend.rings.attach_thread();
                random = mmix_lcg_step(random);
                const std::uint64_t way = (random >> 33) % 3;
                for (Chain& chain : chains) {
                    random = mmix_lcg_step(random);
                    // Without a flush, what the owner's completions start
                    // waits for the owner.
                    chain.should_flush = way == 1 || (random >> 40) % 2 == 0;
                    chain.start(backend,
                                (random >> 41) % 2 == 0 ? cached : direct,
                                random, 1 + (random >> 42) % 20);
                }
                const auto are_done = [&] {
                    for (const Chain& chain : chains)
                        if (chain.is_alive()) return false;
                    return true;
                };
                if (way == 0) {
                    lost += work_until(backend.rings, are_done);
                } else if (way == 1) {
                    backend.rings.flush();
                    if (!compute_until(are_done)) stuck.fetch_add(1);
                }
                backend.rings.detach_thread();
                if (!compute_until(are_done)) stuck.fetch_add(1);
            }
            for (const Chain& chain : chains) {
                wrong += chain.wrong.load();
                reads += chain.done.load();
            }
        });
    }
    for (dstd::Thread& owner : owners) owner.join();
    stop.store(true);
    for (dstd::Thread& thief : thieves) thief.join();
    drain(backend);
    CHECK(wrong.load() == 0);
    CHECK(lost.load() == 0);
    CHECK(stuck.load() == 0);
    CHECK(zeros.load() == 0);
    CHECK(stolen.load() > 0);
    CHECK(backend.pool.taken() > 0);
    CHECK(backend.in_flight() == 0);
    MESSAGE("reads " << reads.load() << ", stolen " << stolen.load()
                     << ", on the pool " << backend.pool.taken());
}

TEST_CASE("the count is never zero while a thief moves a chain to the pool") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File cached = file.cached();
    // Its reads end after the flush, so a thief can take them.
    const dstd::File direct = file.direct();
    Backend backend;
    Chain chain;
    std::atomic<bool> stop{false};
    std::atomic<std::size_t> zeros{0};
    std::atomic<std::size_t> stolen{0};
    dstd::Vector<dstd::Thread> others;
    others.emplace_back([&] {
        while (!stop.load()) stolen += backend.rings.poll();
    });
    for (int i = 0; i < 2; ++i) {
        others.emplace_back([&] {
            while (!stop.load())
                if (counts_too_few(backend, chain)) zeros.fetch_add(1);
        });
    }
    std::size_t stuck = 0;
    std::size_t rounds = 0;
    std::size_t computed = 0;
    const auto end = dstd::steady_now() + RACE_TIME;
    while (dstd::steady_now() < end) {
        ++rounds;
        backend.rings.attach_thread();
        const bool computes = rounds % 3 == 1;
        chain.should_flush = computes || rounds % 2 == 0;
        computed += computes;
        chain.start(backend, computes ? direct : cached, rounds,
                    1 + rounds % 30);
        if (rounds % 3 != 0) backend.rings.flush();
        if (computes && !compute_until([&] { return !chain.is_alive(); }))
            ++stuck;
        backend.rings.detach_thread();
        if (!compute_until([&] { return backend.in_flight() == 0; })) ++stuck;
    }
    stop.store(true);
    for (dstd::Thread& other : others) other.join();
    drain(backend);
    CHECK(zeros.load() == 0);
    CHECK(stuck == 0);
    CHECK(chain.wrong.load() == 0);
    CHECK(computed > 0);
    CHECK(stolen.load() >= computed / 2);
    MESSAGE("rounds with a thief " << computed << ", stolen " << stolen.load());
}

TEST_CASE("a pipe with no writer ends a read and fails a write") {
    if (!has_rings()) return;
    WorkerRings rings;
    rings.attach_thread();
    std::atomic<std::size_t> done{0};
    char byte = 'x';
    Pipe no_writer;
    IoOp read = no_writer.read(byte, done);
    REQUIRE(rings.submit(read));
    rings.flush();
    Pipe::close(no_writer.writer);
    CHECK(work_until(rings, [&] { return done.load() == 1; }) == 0);
    CHECK(read.result == 0);

    Pipe no_reader(FILE_FLAG_OVERLAPPED);
    Pipe::close(no_reader.reader);
    IoOp write = no_reader.read(byte, done);
    write.kind = IoOpKind::Pwrite;
    write.handle = dstd::internal::from_system(no_reader.writer);
    REQUIRE(rings.submit(write));
    CHECK(work_until(rings, [&] { return done.load() == 2; }) == 0);
    CHECK(write.result == -EPIPE);
    rings.detach_thread();
}

TEST_CASE("a length that 32 bits cannot hold is cut and not wrapped") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File reader = file.cached();
    // As much as one operation moves, as the system may check all of it.
    void* const memory =
        ::VirtualAlloc(nullptr, dstd::File::MAX_IO_BYTES,
                       MEM_RESERVE | MEM_COMMIT, PAGE_READWRITE);
    REQUIRE(memory != nullptr);
    WorkerRings rings;
    rings.attach_thread();
    IoOp op = make_op(IoOpKind::Pread, reader, memory, std::size_t{1} << 32, 0);
    CHECK(rings.submit(op));
    rings.detach_thread();
    CHECK(op.result == FILE_BYTES);
    CHECK(
        static_cast<const Page*>(memory)[PAGE_COUNT - 1].holds(PAGE_COUNT - 1));
    CHECK(::VirtualFree(memory, 0, MEM_RELEASE));
}

TEST_CASE("a flush, a poll and a finished park each run a bounded number") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File reader = file.cached();
    WorkerRings rings;
    rings.attach_thread();
    // Each one, or every second one, fails before it reaches the system.
    for (const std::size_t step : {std::size_t{1}, std::size_t{2}}) {
        CAPTURE(step);
        Page page;
        std::atomic<std::size_t> done{0};
        dstd::Vector<IoOp> ops;
        for (std::size_t i = 0; i < 10 * RING_COMPLETIONS; ++i) {
            ops.push_back(make_op(IoOpKind::Pread, reader, &page, PAGE_BYTES,
                                  i % step == 0 ? -1 : 0));
            ops.back().context = &done;
        }
        for (IoOp& op : ops) REQUIRE(rings.submit(op));
        std::size_t before = 0;
        const auto check_new = [&] {
            const std::size_t now = done.load();
            const std::size_t count = now - std::exchange(before, now);
            CHECK(count <= RING_COMPLETIONS);
            CHECK(count > 0);
            if (step == 1) CHECK(count == RING_COMPLETIONS);
        };
        rings.flush();
        check_new();
        CHECK(rings.poll() <= RING_COMPLETIONS);
        check_new();
        for (int i = 0; i < 2; ++i) {
            void* const token = rings.prepare_park();
            REQUIRE(token != nullptr);
            rings.park(token, LONG_PARK_MS);
            CHECK(done.load() == before);
            rings.finish_park(token);
            check_new();
        }
        CHECK(work_until(rings, [&] { return rings.in_flight() == 0; }) == 0);
        CHECK(done.load() == ops.size());
    }
    rings.detach_thread();
}

TEST_CASE("no park when a thief ends the last operation first") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File reader = file.cached();
    WorkerRings rings;
    rings.attach_thread();
    struct Last {
        std::atomic<std::size_t> done{0};
        std::atomic<bool> is_ending{false};
        std::atomic<bool> will_park{false};
    };
    for (int round = 0; round < 20; ++round) {
        Last last;
        // They fail before they reach the system, so no event tells of them.
        dstd::Vector<IoOp> ops;
        for (std::size_t i = 0; i <= RING_COMPLETIONS; ++i) {
            ops.push_back(make_op(IoOpKind::Pread, reader, nullptr, 1, -1));
            ops.back().context = &last.done;
        }
        ops.back().context = &last;
        ops.back().complete = [](IoOp& op) noexcept {
            Last& own = *static_cast<Last*>(op.context);
            own.is_ending.store(true);
            while (!own.will_park.load()) std::this_thread::yield();
            // Until the owner waits for this thread in prepare_park.
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        };
        for (IoOp& op : ops) REQUIRE(rings.submit(op));
        rings.flush();
        CHECK(last.done.load() == RING_COMPLETIONS);
        dstd::Thread thief([&] {
            while (rings.in_flight() != 0) (void)rings.poll();
        });
        while (!last.is_ending.load()) std::this_thread::yield();
        CHECK(rings.in_flight() == 1);
        last.will_park.store(true);
        void* const token = rings.prepare_park();
        CHECK(token == nullptr);
        if (token != nullptr) {
            const std::uint64_t before = dstd::steady_now_ns();
            rings.park(token, LONG_PARK_MS);
            CHECK(dstd::steady_now_ns() - before < LOST_WAKE_NS);
            rings.finish_park(token);
        }
        thief.join();
        if (token != nullptr) break;
        // The ring is open for thieves and for its owner again.
        Page page;
        IoOp next = make_op(IoOpKind::Pread, reader, &page, PAGE_BYTES, 0);
        next.context = &last.done;
        REQUIRE(rings.submit(next));
        rings.flush();
        CHECK(work_until(rings, [&] { return rings.in_flight() == 0; }) == 0);
        CHECK(page.holds(0));
    }
    rings.detach_thread();
}

TEST_CASE("a park that is prepared and not taken keeps nothing back") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File cached = file.cached();
    const dstd::File direct = file.direct();
    WorkerRings rings;
    rings.attach_thread();
    for (int round = 0; round < 100; ++round) {
        Page pages[2];
        std::atomic<std::size_t> done{0};
        IoOp waiting =
            make_op(IoOpKind::Pread, cached, &pages[0], PAGE_BYTES, 0);
        waiting.context = &done;
        REQUIRE(rings.submit(waiting));
        void* const token = rings.prepare_park();
        REQUIRE(token != nullptr);
        CHECK(done.load() == 0);
        rings.finish_park(token);
        CHECK(work_until(rings, [&] { return rings.in_flight() == 0; }) == 0);
        CHECK(pages[0].holds(0));

        IoOp next =
            make_op(IoOpKind::Pread, direct, &pages[1], PAGE_BYTES, PAGE_BYTES);
        next.context = &done;
        REQUIRE(rings.submit(next));
        rings.flush();
        dstd::Thread([&] {
            CHECK(compute_until([&] {
                (void)rings.poll();
                return rings.in_flight() == 0;
            }));
        }).join();
        CHECK(work_until(rings, [&] { return rings.in_flight() == 0; }) == 0);
        CHECK(pages[1].holds(1));
    }
    rings.detach_thread();
}

TEST_CASE("two workers that reap each other's ring may flush") {
    if (!has_rings()) return;
    const Pipe mine;
    const Pipe other;
    struct Meeting {
        WorkerRings rings;
        std::atomic<bool> has_other{false};
        std::atomic<bool> has_mine{false};
    } meeting;
    WorkerRings& rings = meeting.rings;
    std::atomic<std::size_t> unused{0};
    char bytes[2];
    IoOp my_op = mine.read(bytes[0], unused);
    IoOp other_op = other.read(bytes[1], unused);
    my_op.context = other_op.context = &meeting;
    // Each flushes on the other thread, while both hold the ring they reap.
    my_op.complete = [](IoOp& op) noexcept {
        auto& own = *static_cast<Meeting*>(op.context);
        own.has_mine.store(true);
        while (!own.has_other.load()) std::this_thread::yield();
        own.rings.flush();
    };
    other_op.complete = [](IoOp& op) noexcept {
        auto& own = *static_cast<Meeting*>(op.context);
        own.has_other.store(true);
        own.rings.flush();
    };
    rings.attach_thread();
    REQUIRE(rings.submit(my_op));
    rings.flush();
    std::atomic<bool> is_ready{false};
    dstd::Thread thread([&] {
        rings.attach_thread();
        CHECK(rings.submit(other_op));
        rings.flush();
        is_ready.store(true);
        while (!meeting.has_mine.load()) (void)rings.poll();
        CHECK(work_until(rings, [&] { return rings.in_flight() == 0; }) == 0);
        rings.detach_thread();
    });
    while (!is_ready.load()) std::this_thread::yield();
    mine.write(1);
    while (!meeting.has_mine.load()) std::this_thread::yield();
    other.write(1);
    // Needs WorkerSlots to visit the newest slot first: this thread's own ring
    // stays locked until it reaps the other one.
    while (!meeting.has_other.load()) (void)rings.poll();
    thread.join();
    rings.detach_thread();
    CHECK(rings.in_flight() == 0);
}

TEST_CASE("a completion may poll again on its own ring and on a thief") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File cached = file.cached();
    const dstd::File direct = file.direct();
    {
        Backend backend;
        backend.rings.attach_thread();
        Chain chain;
        chain.should_flush = chain.should_poll = true;
        chain.start(backend, cached, 1, 1000);
        CHECK(work_until(backend.rings, [&] { return !chain.is_alive(); }) ==
              0);
        CHECK(chain.done.load() == 1000);
        CHECK(chain.wrong.load() == 0);
        CHECK(backend.pool.taken() == 0);
        backend.rings.detach_thread();
        drain(backend);
    }
    constexpr std::size_t OWNERS = 4;
    constexpr std::size_t CHAINS = 8;
    Backend backend;
    dstd::Vector<Chain> all(OWNERS * CHAINS);
    std::atomic<std::size_t> lost{0};
    std::atomic<std::size_t> stuck{0};
    std::atomic<std::size_t> computing{OWNERS / 2};
    dstd::Vector<dstd::Thread> owners;
    for (std::size_t w = 0; w < OWNERS; ++w) {
        owners.emplace_back([&, w] {
            backend.rings.attach_thread();
            const dstd::Span<Chain> chains(&all[w * CHAINS], CHAINS);
            const auto are_done = [&] {
                for (const Chain& chain : chains)
                    if (chain.is_alive()) return false;
                return true;
            };
            const auto end = dstd::steady_now() + RACE_TIME;
            for (std::uint64_t seed = w; dstd::steady_now() < end; seed += 4) {
                for (Chain& chain : chains) {
                    chain.should_flush = chain.should_poll = true;
                    chain.start(backend, direct, seed, 20);
                }
                // One that computes leaves its reads to the others.
                if (w % 2 == 0) {
                    lost += work_until(backend.rings, are_done);
                } else {
                    backend.rings.flush();
                    if (!compute_until(are_done)) stuck.fetch_add(1);
                }
                while (!are_done()) (void)backend.rings.poll();
            }
            if (w % 2 != 0) computing.fetch_sub(1);
            while (computing.load() != 0) (void)backend.rings.poll();
            backend.rings.detach_thread();
        });
    }
    for (dstd::Thread& owner : owners) owner.join();
    drain(backend);
    std::size_t wrong = 0;
    for (const Chain& chain : all) wrong += chain.wrong.load();
    CHECK(wrong == 0);
    CHECK(lost.load() == 0);
    CHECK(stuck.load() == 0);
    // Only a completion on a thief sends work there.
    CHECK(backend.pool.taken() > 0);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("operations wait for a later submit when the system refuses one") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File reader = file.cached();
    WorkerRings rings;
    rings.attach_thread();
    constexpr std::size_t COUNT = 3 * RING_COMPLETIONS;
    std::atomic<std::uint32_t>& to_refuse =
        runtime::io::g_ring_submits_to_refuse;
    std::atomic<std::size_t> done{0};
    dstd::Vector<Page> pages(COUNT);
    dstd::Vector<IoOp> ops;
    for (std::size_t i = 0; i < COUNT; ++i) {
        ops.push_back(make_op(IoOpKind::Pread, reader, &pages[i], PAGE_BYTES,
                              static_cast<std::int64_t>(i * PAGE_BYTES)));
        ops.back().context = &done;
    }
    for (IoOp& op : ops) REQUIRE(rings.submit(op));
    // One try for each call.
    to_refuse.store(100);
    rings.flush();
    CHECK(to_refuse.load() == 99);
    CHECK(rings.poll() == 0);
    CHECK(to_refuse.load() == 98);
    dstd::Thread([&] { CHECK(rings.poll() == 0); }).join();
    CHECK(to_refuse.load() == 97);
    CHECK(done.load() == 0);
    CHECK(rings.in_flight() == COUNT);
    to_refuse.store(0);
    CHECK(work_until(rings, [&] { return rings.in_flight() == 0; }) == 0);
    std::size_t wrong = 0;
    for (std::size_t i = 0; i < COUNT; ++i)
        if (ops[i].result != static_cast<std::int64_t>(PAGE_BYTES) ||
            !pages[i].holds(i))
            ++wrong;
    CHECK(wrong == 0);

    rings.detach_thread();
}

TEST_CASE("a park does not wait after the system refused a submit") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File reader = file.cached();
    const Pipe pipe;
    // New rings, as an event left from before would end the park too.
    WorkerRings rings;
    rings.attach_thread();
    // The reads of the pipe fill the submission queue and end last. No event
    // tells that the reads behind them can start.
    constexpr std::size_t RING_SUBMISSIONS = 64;
    constexpr std::size_t BEHIND = 10;
    char bytes[RING_SUBMISSIONS];
    std::atomic<std::size_t> pipe_done{0};
    std::atomic<std::size_t> done{0};
    Page page;
    dstd::Vector<IoOp> ops;
    for (char& byte : bytes) ops.push_back(pipe.read(byte, pipe_done));
    for (std::size_t i = 0; i < BEHIND; ++i) {
        ops.push_back(make_op(IoOpKind::Pread, reader, &page, PAGE_BYTES, 0));
        ops.back().context = &done;
    }
    for (IoOp& op : ops) REQUIRE(rings.submit(op));
    void* const token = rings.prepare_park();
    REQUIRE(token != nullptr);
    runtime::io::g_ring_submits_to_refuse.store(1);
    const std::uint64_t before = dstd::steady_now_ns();
    rings.park(token, LONG_PARK_MS);
    CHECK(dstd::steady_now_ns() - before < LOST_WAKE_NS);
    CHECK(runtime::io::g_ring_submits_to_refuse.load() == 0);
    rings.finish_park(token);
    CHECK(work_until(rings, [&] { return done.load() == BEHIND; }) == 0);
    CHECK(pipe_done.load() == 0);
    pipe.write(RING_SUBMISSIONS);
    CHECK(work_until(rings, [&] { return rings.in_flight() == 0; }) == 0);
    CHECK(pipe_done.load() == RING_SUBMISSIONS);
    rings.detach_thread();
}
#endif

TEST_CASE("a thread that ends drains its ring and hands on its slot") {
    if (!has_rings()) return;
    const CountedFile file;
    const dstd::File reader = file.direct();
    Backend backend;
    for (int round = 0; round < 50; ++round) {
        dstd::Vector<Chain> chains(200);
        std::size_t expected = 0;
        std::size_t left_behind = 0;
        dstd::Thread([&] {
            backend.rings.attach_thread();
            for (Chain& chain : chains) {
                const std::size_t reads = 1 + expected % 3;
                expected += reads;
                chain.start(backend, reader, expected, reads);
            }
            if (round % 2 == 0) backend.rings.flush();
            backend.rings.detach_thread();
            left_behind = backend.rings.in_flight();
        }).join();
        CHECK(left_behind == 0);
        CHECK(compute_until([&] { return backend.in_flight() == 0; }));
        drain(backend);
        std::size_t wrong = 0;
        std::size_t done = 0;
        for (const Chain& chain : chains) {
            wrong += chain.wrong.load();
            done += chain.done.load();
        }
        CHECK(wrong == 0);
        CHECK(done == expected);
    }
    CHECK(backend.pool.taken() > 0);
}
