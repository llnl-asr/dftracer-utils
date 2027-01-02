// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/thread_pool_backend.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/crc.h>
#include <dftracer/utils/store/data_file.h>
#include <dftracer/utils/store/extent_codec.h>
#include <dftracer/utils/store/open_extent.h>
#include <dftracer/utils/store/segment.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <thread>
#include <utility>

using namespace dftracer::utils;

namespace dftracer::utils::store::engine {

struct DataFileWriterTestHook {
    static void reopen_read_only(engine::DataFileWriter& writer,
                                 dstd::StringView path) {
        auto file = dstd::File::open(dstd::PathView(path), {});
        if (file) writer.fd_ = std::move(*file);
    }
};

}  // namespace dftracer::utils::store::engine

namespace {

using namespace dftracer::utils::store;

constexpr std::uint32_t FOUR_KIB = 4096;
constexpr std::uint32_t SIXTY_FOUR_KIB = 64 * 1024;
constexpr std::uint32_t EIGHT_KIB = 8 * 1024;
constexpr std::chrono::milliseconds EXTENT_WRITE_DEADLINE{5000};

struct Collector {
    std::mutex mutex;
    std::condition_variable cv;
    dstd::Vector<engine::WrittenExtent> extents;

    void add(engine::WrittenExtent&& extent) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            extents.push_back(std::move(extent));
        }
        cv.notify_all();
    }

    bool wait_for(std::size_t count, std::chrono::milliseconds limit) {
        std::unique_lock<std::mutex> lock(mutex);
        return cv.wait_for(lock, limit,
                           [&] { return extents.size() >= count; });
    }

    dstd::Vector<engine::WrittenExtent> take() {
        std::lock_guard<std::mutex> lock(mutex);
        return std::move(extents);
    }
};

void collect_written(void* context, engine::WrittenExtent&& extent) {
    static_cast<Collector*>(context)->add(std::move(extent));
}

void count_discarded(void* context) {
    static_cast<std::atomic<std::size_t>*>(context)->fetch_add(
        1, std::memory_order_relaxed);
}

/// An I/O backend that queues a positional write and runs it on the thread
/// that calls flush(), the way the thread pool runs a short batch, and that can
/// inject a short write, one -EINTR or one zero result.
class FaultBackend : public runtime::io::ThreadPoolBackend {
   public:
    enum class Fault { None, ShortWrite, EintrOnce, ZeroOnce, NoSpace };

    explicit FaultBackend(Fault fault)
        : runtime::io::ThreadPoolBackend(1, 0),
          fault_(fault),
          eintr_pending_(fault == Fault::EintrOnce),
          zero_pending_(fault == Fault::ZeroOnce) {}

    dstd::String name() const override { return "fault"; }

    void submit(runtime::io::IoOp& op) override {
        std::lock_guard<std::mutex> lock(mutex_);
        pending_.push_back(&op);
    }

    int flush() override {
        dstd::Vector<runtime::io::IoOp*> ops;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ops.swap(pending_);
        }
        for (runtime::io::IoOp* op : ops) run(*op);
        return static_cast<int>(ops.size());
    }

    std::size_t completions() const {
        return completions_.load(std::memory_order_acquire);
    }

   private:
    static ssize_t pwrite_some(int fd, const void* buf, std::size_t len,
                               off_t offset) {
        const ssize_t written = ::pwrite(fd, buf, len, offset);
        return written < 0 ? static_cast<ssize_t>(-errno) : written;
    }

    void run(runtime::io::IoOp& op) {
        const void* buf = op.buffer;
        ssize_t result = 0;
        switch (fault_) {
            case Fault::None:
                result = pwrite_some(op.handle, buf, op.length, op.offset);
                break;
            case Fault::ShortWrite: {
                const std::size_t half =
                    op.length > 1 ? op.length / 2 : op.length;
                result = pwrite_some(op.handle, buf, half, op.offset);
                break;
            }
            case Fault::EintrOnce:
                result =
                    eintr_pending_.exchange(false)
                        ? static_cast<ssize_t>(-EINTR)
                        : pwrite_some(op.handle, buf, op.length, op.offset);
                break;
            case Fault::ZeroOnce:
                result =
                    zero_pending_.exchange(false)
                        ? static_cast<ssize_t>(0)
                        : pwrite_some(op.handle, buf, op.length, op.offset);
                break;
            case Fault::NoSpace:
                result = static_cast<ssize_t>(-ENOSPC);
                break;
        }
        completions_.fetch_add(1, std::memory_order_acq_rel);
        op.result = result;
        op.complete(op);
    }

    Fault fault_;
    std::atomic<bool> eintr_pending_;
    std::atomic<bool> zero_pending_;
    std::atomic<std::size_t> completions_{0};
    std::mutex mutex_;
    dstd::Vector<runtime::io::IoOp*> pending_;
};

void write_id(std::uint8_t* out, std::uint32_t id) {
    dstd::write_u64_le(out, static_cast<std::uint64_t>(id));
}

std::uint32_t read_id(const std::uint8_t* in) {
    return static_cast<std::uint32_t>(dstd::read_u64_le(in));
}

dstd::Vector<std::uint8_t> make_segment(std::uint32_t id,
                                        std::size_t value_bytes) {
    std::uint8_t key[8];
    write_id(key, id);
    dstd::Vector<std::uint8_t> value(value_bytes);
    for (std::size_t i = 0; i < value.size(); ++i) {
        value[i] = static_cast<std::uint8_t>((id + i) & 0xFFU);
    }
    if (value.size() >= sizeof key) write_id(value.data(), id);
    engine::SegmentBuilder builder;
    builder.add(dstd::ByteView(key, sizeof(key)),
                dstd::ByteView(value.data(), value.size()));
    auto sealed = builder.seal(nullptr, nullptr, nullptr);
    REQUIRE(sealed.has_value());
    return dstd::Vector<std::uint8_t>(sealed->begin(), sealed->end());
}

dstd::Vector<std::uint8_t> make_payload(std::uint32_t id, std::size_t length) {
    dstd::Vector<std::uint8_t> bytes(length, 0);
    write_id(bytes.data(), id);
    for (std::size_t i = 8; i < bytes.size(); ++i) {
        bytes[i] = static_cast<std::uint8_t>((id * 31U + i) & 0xFFU);
    }
    return bytes;
}

dstd::Vector<std::uint8_t> make_segment_of(std::uint32_t id,
                                           std::size_t length) {
    std::size_t value_bytes = length > 128 ? length - 128 : 0;
    for (int attempt = 0; attempt < 32; ++attempt) {
        dstd::Vector<std::uint8_t> bytes = make_segment(id, value_bytes);
        if (bytes.size() == length) return bytes;
        if (bytes.size() > length) {
            if (value_bytes == 0) return {};
            --value_bytes;
        } else {
            value_bytes += length - bytes.size();
        }
    }
    return {};
}

dstd::Vector<std::uint8_t> read_range(int fd, std::uint64_t offset,
                                      std::size_t length) {
    dstd::Vector<std::uint8_t> bytes(length);
    std::size_t done = 0;
    while (done < length) {
        const ssize_t read = ::pread(fd, bytes.data() + done, length - done,
                                     static_cast<off_t>(offset + done));
        REQUIRE(read > 0);
        done += static_cast<std::size_t>(read);
    }
    return bytes;
}

dstd::Vector<std::uint8_t> read_extent_raw(
    int fd, const engine::WrittenExtent& extent) {
    const dstd::Vector<std::uint8_t> stored =
        read_range(fd, extent.offset, extent.length);
    CHECK(store::engine::crc32(0, stored.data(), stored.size()) == extent.crc);
    dstd::Vector<std::uint8_t> bytes(stored.begin(), stored.end());
    REQUIRE(store::engine::decode_extent(bytes).has_value());
    return dstd::Vector<std::uint8_t>(bytes.begin(), bytes.end());
}

void check_extent_layout(dstd::Vector<engine::WrittenExtent>& extents,
                         std::uint32_t extent_size) {
    std::sort(
        extents.begin(), extents.end(),
        [](const engine::WrittenExtent& a, const engine::WrittenExtent& b) {
            return a.offset < b.offset;
        });
    for (std::size_t i = 0; i < extents.size(); ++i) {
        CHECK(extents[i].offset % store::engine::EXTENT_ALIGN_BYTES == 0);
        CHECK(extents[i].length % store::engine::EXTENT_ALIGN_BYTES == 0);
        CHECK(extents[i].length <= extent_size);
        CHECK(!extents[i].segments.empty());
        CHECK(extents[i].contexts.size() == extents[i].segments.size());
        if (i != 0) {
            CHECK(extents[i].offset >=
                  extents[i - 1].offset + extents[i - 1].length);
        }
    }
}

void check_extents_on_disk(int fd,
                           dstd::Span<const engine::WrittenExtent> extents,
                           dstd::Vector<int>& seen) {
    for (const engine::WrittenExtent& extent : extents) {
        const dstd::Vector<std::uint8_t> bytes = read_extent_raw(fd, extent);
        std::uint64_t previous_end = 0;
        for (const engine::ExtentSegment& segment : extent.segments) {
            CHECK(segment.offset_in_extent >= previous_end);
            previous_end = segment.offset_in_extent + segment.length;
            CHECK(previous_end <= bytes.size());
            const dstd::ByteView view(bytes.data() + segment.offset_in_extent,
                                      segment.length);
            auto opened = engine::SegmentView::open(view);
            REQUIRE(opened.has_value());
            CHECK(opened->entry_count() == 1);
            auto cursor = opened->lower_bound(dstd::ByteView{});
            REQUIRE(!cursor.at_end());
            const auto entry = cursor.entry();
            REQUIRE(entry.key().size() == 8);
            const std::uint32_t id = read_id(entry.key().as<std::uint8_t>());
            REQUIRE(entry.value().size() >= 8);
            CHECK(read_id(entry.value().as<std::uint8_t>()) == id);
            const std::uint8_t* value = entry.value().as<std::uint8_t>();
            for (std::size_t i = 8; i < entry.value().size(); ++i) {
                CHECK(value[i] == static_cast<std::uint8_t>((id + i) & 0xFFU));
            }
            REQUIRE(id < seen.size());
            ++seen[id];
        }
    }
}

engine::ExtentSegment segment_info(std::uint32_t copy_id,
                                   std::uint64_t entry_count) {
    engine::ExtentSegment info;
    info.copy_id = copy_id;
    info.entry_count = entry_count;
    return info;
}

runtime::io::IoBackend& io_backend_of(Runtime& runtime) {
    auto* executor = runtime.executor();
    REQUIRE(executor->has_io_backend());
    return executor->io_backend();
}

class DiskFile {
   public:
    explicit DiskFile(const dstd::Path& path)
        : file_(dstd::File::open(path, {})) {
        REQUIRE(file_);
    }
    int fd() const { return file_->native_handle(); }

   private:
    dstd::Expected<dstd::File, dstd::Error> file_;
};

struct FileRig {
    dftu_utils_test::ScopedTestDir dir{"dftu_store_open_extent"};
    dstd::Path file_path{dir.path() / "data.dfs"};
    dstd::Expected<engine::DataFileWriter, dstd::Error> file;

    explicit FileRig(std::uint32_t extent_size, bool read_only = false)
        : file(engine::DataFileWriter::create(file_path.str(), extent_size,
                                              "host", "label")) {
        REQUIRE(file.has_value());
        if (read_only) {
            engine::DataFileWriterTestHook::reopen_read_only(*file,
                                                             file_path.str());
        }
    }
};

struct WriterRig : FileRig {
    Runtime runtime;
    Collector collector;
    engine::ExtentWriter writer;

    WriterRig(std::size_t threads, std::uint32_t extent_size,
              runtime::io::IoBackend* backend = nullptr, bool read_only = false,
              engine::DiscardedContextFn on_discarded = nullptr)
        : FileRig(extent_size, read_only),
          runtime(threads),
          writer(*file, backend ? *backend : io_backend_of(runtime),
                 *runtime.executor(), extent_size, &collect_written, &collector,
                 on_discarded) {}
};

void append_segment(engine::ExtentWriter& writer, std::uint32_t namespace_id,
                    dstd::Span<const std::uint8_t> bytes, std::uint32_t copy_id,
                    std::uint64_t entry_count, void* context = nullptr) {
    REQUIRE(writer
                .append(namespace_id,
                        dstd::ByteView(bytes.data(), bytes.size()),
                        segment_info(copy_id, entry_count), context)
                .has_value());
}

void seal_and_wait(engine::ExtentWriter& writer) {
    REQUIRE(writer.seal_all().has_value());
    REQUIRE(writer.wait_idle().has_value());
}

void check_idle_error(engine::ExtentWriter& writer, Collector& collector) {
    REQUIRE(writer.seal_all().has_value());
    auto idle = writer.wait_idle();
    REQUIRE_FALSE(idle.has_value());
    CHECK(idle.error().is(dstd::Condition::Io));
    CHECK(collector.take().empty());
}

dstd::Vector<int> read_seen(const dstd::Path& path,
                            dstd::Span<const engine::WrittenExtent> extents,
                            std::size_t total) {
    DiskFile disk(path);
    dstd::Vector<int> seen(total, 0);
    check_extents_on_disk(disk.fd(), extents, seen);
    return seen;
}

dstd::Vector<engine::WrittenExtent> take_one_extent(WriterRig& rig) {
    dstd::Vector<engine::WrittenExtent> extents = rig.collector.take();
    REQUIRE(extents.size() == 1);
    return extents;
}

void check_id_on_disk(WriterRig& rig,
                      dstd::Span<const engine::WrittenExtent> extents,
                      std::uint32_t id) {
    CHECK(read_seen(rig.file_path, extents, id + 1)[id] == 1);
}

void check_each_seen_once(dstd::Span<const int> seen) {
    for (std::size_t id = 0; id < seen.size(); ++id) {
        CHECK(seen[id] == 1);
    }
}

dstd::Vector<engine::WrittenExtent> check_all_ids_land_once(
    WriterRig& rig, std::uint32_t extent_size, std::uint32_t total) {
    seal_and_wait(rig.writer);
    dstd::Vector<engine::WrittenExtent> extents = rig.collector.take();
    REQUIRE(!extents.empty());
    check_extent_layout(extents, extent_size);
    check_each_seen_once(read_seen(rig.file_path, extents, total));
    return extents;
}

void check_one_short_extent(const engine::WrittenExtent& extent) {
    CHECK(extent.length % store::engine::EXTENT_ALIGN_BYTES == 0);
    CHECK(extent.length < FOUR_KIB);
}

void check_one_segment_extent(WriterRig& rig, std::size_t length,
                              dstd::Span<const std::uint8_t> payload) {
    dstd::Vector<engine::WrittenExtent> extents = rig.collector.take();
    REQUIRE(extents.size() == 1);
    const engine::WrittenExtent& extent = extents.front();
    CHECK(extent.offset % store::engine::EXTENT_ALIGN_BYTES == 0);
    CHECK(extent.length % store::engine::EXTENT_ALIGN_BYTES == 0);
    REQUIRE(extent.segments.size() == 1);
    CHECK(extent.segments.front().offset_in_extent == 0);
    CHECK(extent.segments.front().length == length);
    CHECK(extent.segments.front().entry_count == 5);

    DiskFile disk(rig.file_path);
    CHECK(read_extent_raw(disk.fd(), extent) ==
          dstd::Vector<std::uint8_t>(payload.begin(), payload.end()));
}

std::uint32_t append_from_threads(engine::ExtentWriter& writer,
                                  std::uint32_t thread_count,
                                  std::uint32_t per_thread,
                                  std::size_t value_bytes,
                                  std::uint32_t namespaces,
                                  std::uint32_t sealer_count = 0) {
    std::atomic<bool> appending{true};
    std::atomic<int> failures{0};
    dstd::Vector<dstd::Thread> threads;
    threads.reserve(thread_count + sealer_count);
    for (std::uint32_t t = 0; t < thread_count; ++t) {
        threads.emplace_back([&, t] {
            for (std::uint32_t i = 0; i < per_thread; ++i) {
                const std::uint32_t id = t * per_thread + i;
                const std::uint32_t namespace_id =
                    namespaces == 1 ? 1 : id % namespaces;
                const dstd::Vector<std::uint8_t> bytes =
                    make_segment(id, value_bytes);
                auto appended = writer.append(
                    namespace_id, dstd::ByteView(bytes.data(), bytes.size()),
                    segment_info(namespaces == 1 ? 1 : namespace_id + 1, 1),
                    nullptr);
                if (!appended) ++failures;
            }
        });
    }
    for (std::uint32_t s = 0; s < sealer_count; ++s) {
        threads.emplace_back([&] {
            while (appending.load(std::memory_order_acquire)) {
                if (!writer.seal_all()) ++failures;
            }
        });
    }
    for (std::uint32_t t = 0; t < thread_count; ++t) threads[t].join();
    appending.store(false, std::memory_order_release);
    for (std::uint32_t s = 0; s < sealer_count; ++s) {
        threads[thread_count + s].join();
    }
    return static_cast<std::uint32_t>(failures.load());
}

}  // namespace

TEST_CASE("store open extent: a sealed writer holds no open buffer") {
    WriterRig rig(2, SIXTY_FOUR_KIB);

    for (std::uint32_t ns = 1; ns <= 4; ++ns) {
        append_segment(rig.writer, ns, make_segment(ns, 400), 7, ns);
    }
    CHECK(engine::ExtentWriterTestHook::open_bytes(rig.writer) >=
          4 * SIXTY_FOUR_KIB);
    seal_and_wait(rig.writer);
    CHECK(engine::ExtentWriterTestHook::open_bytes(rig.writer) == 0);

    // The next append installs a buffer again and is written.
    append_segment(rig.writer, 1, make_segment(9, 400), 7, 9);
    seal_and_wait(rig.writer);
    CHECK(rig.collector.take().size() == 5);
}

TEST_CASE("store open extent: one thread fills one namespace") {
    WriterRig rig(4, SIXTY_FOUR_KIB);
    CHECK(rig.file->fd() >= 0);

    constexpr std::uint32_t SEGMENTS = 1000;
    for (std::uint32_t id = 0; id < SEGMENTS; ++id) {
        append_segment(rig.writer, 1, make_segment(id, 400), 7, 1);
    }
    check_all_ids_land_once(rig, SIXTY_FOUR_KIB, SEGMENTS);
}

TEST_CASE("store open extent: many threads across three namespaces") {
    WriterRig rig(4, SIXTY_FOUR_KIB);

    constexpr std::uint32_t THREADS = 16;
    constexpr std::uint32_t PER_THREAD = 2000;
    constexpr std::uint32_t NAMESPACES = 3;
    CHECK(append_from_threads(rig.writer, THREADS, PER_THREAD, 40,
                              NAMESPACES) == 0);
    const dstd::Vector<engine::WrittenExtent> extents =
        check_all_ids_land_once(rig, SIXTY_FOUR_KIB, THREADS * PER_THREAD);

    for (const engine::WrittenExtent& extent : extents) {
        const std::uint32_t namespace_id = extent.segments.front().copy_id - 1;
        for (const engine::ExtentSegment& segment : extent.segments) {
            CHECK(segment.copy_id == namespace_id + 1);
        }
    }
}

TEST_CASE("store open extent: a segment of three extents is written alone") {
    WriterRig rig(4, EIGHT_KIB);

    const std::size_t length = 3U * EIGHT_KIB;
    const dstd::Vector<std::uint8_t> payload = make_segment_of(11, length);
    REQUIRE(payload.size() == length);
    append_segment(rig.writer, 1, payload, 1, 5);
    seal_and_wait(rig.writer);
    check_one_segment_extent(rig, length, payload);
}

TEST_CASE(
    "store open extent: an exact fit fills the extent and one more seals it") {
    WriterRig rig(4, EIGHT_KIB);

    const std::size_t first =
        EIGHT_KIB - store::engine::EXTENT_HEADER_BYTES - 64;
    dstd::Vector<std::uint8_t> a = make_segment_of(1, first);
    dstd::Vector<std::uint8_t> b = make_segment_of(2, 64);
    dstd::Vector<std::uint8_t> c = make_segment(3, 8);
    REQUIRE(a.size() == first);
    REQUIRE(b.size() == 64);

    int context_a = 0;
    int context_b = 0;
    int context_c = 0;
    append_segment(rig.writer, 1, a, 1, 1, &context_a);
    append_segment(rig.writer, 1, b, 1, 1, &context_b);
    append_segment(rig.writer, 1, c, 1, 1, &context_c);
    seal_and_wait(rig.writer);

    dstd::Vector<engine::WrittenExtent> extents = rig.collector.take();
    check_extent_layout(extents, EIGHT_KIB);
    REQUIRE(extents.size() == 2);

    const engine::WrittenExtent& full = extents[0];
    REQUIRE(full.segments.size() == 2);
    CHECK(full.segments[0].offset_in_extent == 0);
    CHECK(full.segments[0].length == first);
    CHECK(full.segments[1].offset_in_extent == first);
    CHECK(full.segments[1].length == 64);
    CHECK(full.length <= EIGHT_KIB);
    REQUIRE(full.contexts.size() == 2);
    CHECK(full.contexts[0] == &context_a);
    CHECK(full.contexts[1] == &context_b);

    const engine::WrittenExtent& rest = extents[1];
    REQUIRE(rest.segments.size() == 1);
    CHECK(rest.segments[0].offset_in_extent == 0);
    CHECK(rest.segments[0].length == c.size());
    check_one_short_extent(rest);
    REQUIRE(rest.contexts.size() == 1);
    CHECK(rest.contexts[0] == &context_c);

    DiskFile disk(rig.file_path);
    dstd::Vector<std::uint8_t> expected = a;
    expected.insert(expected.end(), b.begin(), b.end());
    CHECK(read_extent_raw(disk.fd(), full) == expected);
    CHECK(read_extent_raw(disk.fd(), rest) == c);
}

TEST_CASE("store open extent: a failed write latches and reports no extent") {
    std::atomic<std::size_t> discarded{0};
    WriterRig rig(4, EIGHT_KIB, nullptr, true, &count_discarded);

    const dstd::Vector<std::uint8_t> payload = make_segment(1, 1024);
    append_segment(rig.writer, 1, payload, 1, 1, &discarded);
    check_idle_error(rig.writer, rig.collector);
    CHECK(discarded.load() == 1);

    auto later =
        rig.writer.append(21, dstd::ByteView(payload.data(), payload.size()),
                          segment_info(1, 1), nullptr);
    REQUIRE_FALSE(later.has_value());
    CHECK(later.error().is(dstd::Condition::Io));
    auto sealed = rig.writer.seal_all();
    REQUIRE_FALSE(sealed.has_value());
    CHECK(sealed.error().is(dstd::Condition::Io));
}

TEST_CASE(
    "store open extent: the extents no write took hand back their contexts") {
    Runtime runtime(4);
    FileRig files(EIGHT_KIB);

    Collector collector;
    std::atomic<std::size_t> discarded{0};
    {
        engine::ExtentWriter writer(
            *files.file, io_backend_of(runtime), *runtime.executor(), EIGHT_KIB,
            &collect_written, &collector, &count_discarded);
        constexpr std::uint32_t SEGMENTS = 3;
        for (std::uint32_t id = 0; id < SEGMENTS; ++id) {
            append_segment(writer, 1, make_segment(id, 120), 1, 1, &discarded);
        }
        CHECK(discarded.load() == 0);
    }
    CHECK(discarded.load() == 3);
    CHECK(collector.take().empty());
}

TEST_CASE(
    "store open extent: the file hands out aligned ranges from one counter") {
    FileRig files(SIXTY_FOUR_KIB);
    auto& file = files.file;

    CHECK(file->reserve_range(10, FOUR_KIB) == FOUR_KIB);
    CHECK(file->reserve_range(20, FOUR_KIB) == 2 * FOUR_KIB);
    CHECK(file->reserve_range(100, SIXTY_FOUR_KIB) == SIXTY_FOUR_KIB);
    CHECK(file->reserve_range(20, FOUR_KIB) == SIXTY_FOUR_KIB + FOUR_KIB);

    const dstd::Vector<std::uint8_t> payload = make_payload(4, 512);
    auto extent =
        file->append_extent(dstd::ByteView(payload.data(), payload.size()));
    REQUIRE(extent.has_value());
    // An extent starts at the next EXTENT_ALIGN_BYTES after the file end and
    // is padded only to that; a big value starts at the next 4 KiB.
    CHECK(extent->offset == SIXTY_FOUR_KIB + FOUR_KIB + 24);
    CHECK(extent->length % store::engine::EXTENT_ALIGN_BYTES == 0);
    CHECK(extent->length < FOUR_KIB - 24);
    auto big = file->append_big(dstd::ByteView(payload.data(), payload.size()));
    REQUIRE(big.has_value());
    CHECK(big->offset == SIXTY_FOUR_KIB + 2 * FOUR_KIB);
}

TEST_CASE("store open extent: stress a small extent from many threads") {
    WriterRig rig(4, EIGHT_KIB);

    constexpr std::uint32_t THREADS = 32;
    constexpr std::uint32_t PER_THREAD = 1563;
    CHECK(append_from_threads(rig.writer, THREADS, PER_THREAD, 80, 1) == 0);
    check_all_ids_land_once(rig, EIGHT_KIB, THREADS * PER_THREAD);
}

TEST_CASE("store open extent: a short write is finished with resubmissions") {
    FaultBackend backend(FaultBackend::Fault::ShortWrite);
    WriterRig rig(1, EIGHT_KIB, &backend);

    append_segment(rig.writer, 1, make_segment(3, 200), 1, 1);
    seal_and_wait(rig.writer);
    CHECK(backend.completions() > 1);

    const auto extents = take_one_extent(rig);
    check_one_short_extent(extents.front());
    check_id_on_disk(rig, extents, 3);
}

TEST_CASE("store open extent: an interrupted write is retried in full") {
    FaultBackend backend(FaultBackend::Fault::EintrOnce);
    WriterRig rig(1, EIGHT_KIB, &backend);

    append_segment(rig.writer, 1, make_segment(4, 300), 1, 1);
    seal_and_wait(rig.writer);
    CHECK(backend.completions() > 1);

    check_id_on_disk(rig, take_one_extent(rig), 4);
}

TEST_CASE("store open extent: a zero write result latches an Io error") {
    FaultBackend backend(FaultBackend::Fault::ZeroOnce);
    WriterRig rig(1, EIGHT_KIB, &backend);

    append_segment(rig.writer, 1, make_segment(5, 128), 1, 1);
    check_idle_error(rig.writer, rig.collector);
}

TEST_CASE("store open extent: a full disk keeps its reason") {
    FaultBackend backend(FaultBackend::Fault::NoSpace);
    WriterRig rig(1, EIGHT_KIB, &backend);

    append_segment(rig.writer, 1, make_segment(5, 128), 1, 1);
    REQUIRE(rig.writer.seal_all().has_value());
    const auto idle = rig.writer.wait_idle();
    REQUIRE_FALSE(idle.has_value());
    CHECK(idle.error().is(dstd::Condition::NoSpace));
    CHECK(idle.error().message().ends_with(std::strerror(ENOSPC)));
}

TEST_CASE("store open extent: an extent write needs the backend flush") {
    FaultBackend backend(FaultBackend::Fault::None);
    WriterRig rig(1, EIGHT_KIB, &backend);

    append_segment(rig.writer, 1, make_segment(6, 96), 1, 1);
    REQUIRE(rig.writer.seal_all().has_value());
    REQUIRE(rig.collector.wait_for(1, EXTENT_WRITE_DEADLINE));
    REQUIRE(rig.writer.wait_idle().has_value());

    const auto extents = take_one_extent(rig);
    check_one_short_extent(extents.front());
    check_id_on_disk(rig, extents, 6);
}

TEST_CASE(
    "store open extent: a segment of exactly one extent is written alone") {
    WriterRig rig(4, EIGHT_KIB);

    const dstd::Vector<std::uint8_t> payload = make_segment_of(11, EIGHT_KIB);
    REQUIRE(payload.size() == EIGHT_KIB);
    append_segment(rig.writer, 1, payload, 1, 5);
    REQUIRE(rig.writer.wait_idle().has_value());
    check_one_segment_extent(rig, EIGHT_KIB, payload);
}

TEST_CASE("store open extent: appends concurrent with seal_all land once") {
    WriterRig rig(4, EIGHT_KIB);

    constexpr std::uint32_t APPENDERS = 8;
    constexpr std::uint32_t SEALERS = 2;
    constexpr std::uint32_t PER_THREAD = 1000;
    CHECK(append_from_threads(rig.writer, APPENDERS, PER_THREAD, 40, 1,
                              SEALERS) == 0);
    check_all_ids_land_once(rig, EIGHT_KIB, APPENDERS * PER_THREAD);
}

TEST_CASE(
    "store open extent: an append on a sealed extent goes to the next extent") {
    WriterRig rig(4, EIGHT_KIB);

    const dstd::Vector<std::uint8_t> first = make_segment(1, 300);
    const dstd::Vector<std::uint8_t> second = make_segment(2, 300);
    append_segment(rig.writer, 1, first, 1, 1);
    REQUIRE(store::engine::ExtentWriterTestHook::seal_in_place(rig.writer, 1));
    append_segment(rig.writer, 1, second, 1, 1);
    seal_and_wait(rig.writer);

    dstd::Vector<engine::WrittenExtent> extents = rig.collector.take();
    REQUIRE(extents.size() == 2);
    check_extent_layout(extents, EIGHT_KIB);
    REQUIRE(extents[0].segments.size() == 1);
    REQUIRE(extents[1].segments.size() == 1);

    DiskFile disk(rig.file_path);
    CHECK(read_extent_raw(disk.fd(), extents[0]) == first);
    CHECK(read_extent_raw(disk.fd(), extents[1]) == second);
}

TEST_CASE("store open extent: sealing an empty extent holds no buffer") {
    WriterRig rig(4, EIGHT_KIB);

    append_segment(rig.writer, 1, make_segment(7, 120), 1, 1);

    constexpr int SEALS = 2000;
    for (int i = 0; i < SEALS; ++i) {
        REQUIRE(rig.writer.seal_all().has_value());
    }
    CHECK(store::engine::ExtentWriterTestHook::retired_bytes(rig.writer) <
          2 * std::size_t{EIGHT_KIB});
    CHECK(store::engine::ExtentWriterTestHook::retired_extents(rig.writer) <=
          2);

    REQUIRE(rig.writer.wait_idle().has_value());
    check_id_on_disk(rig, take_one_extent(rig), 7);
}
