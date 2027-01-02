// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/open_dirs.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <utility>

namespace dftracer::utils::artifact::detail {

namespace {

std::atomic<std::uint64_t> g_reads{0};
std::atomic<std::uint64_t> g_bytes_read{0};
std::atomic<std::uint64_t> g_writes{0};
std::atomic<std::uint64_t> g_bytes_written{0};
std::atomic<std::uint64_t> g_syncs{0};
std::atomic<dstd::Vector<IoEvent>*> g_log{nullptr};
std::atomic<dstd::Function<void()>*> g_before_read{nullptr};
std::atomic<dstd::Function<dstd::Result<void>(IoStep)>*> g_before_change{
    nullptr};

void record_write(std::uint64_t offset, dstd::ByteView bytes) {
    auto* log = g_log.load(std::memory_order_relaxed);
    if (log == nullptr) return;
    IoEvent event;
    event.offset = offset;
    const auto* data = bytes.as<std::uint8_t>();
    event.bytes.assign(data, data + bytes.size());
    log->push_back(std::move(event));
}

void record_sync(dstd::SyncMode mode) {
    auto* log = g_log.load(std::memory_order_relaxed);
    if (log == nullptr) return;
    IoEvent event;
    event.is_sync = true;
    event.mode = mode;
    log->push_back(std::move(event));
}

void count(std::atomic<std::uint64_t>& counter, std::uint64_t n = 1) {
    counter.fetch_add(n, std::memory_order_relaxed);
}

}  // namespace

IoCounters io_counters() {
    return {g_reads.load(std::memory_order_relaxed),
            g_bytes_read.load(std::memory_order_relaxed),
            g_writes.load(std::memory_order_relaxed),
            g_bytes_written.load(std::memory_order_relaxed),
            g_syncs.load(std::memory_order_relaxed)};
}

void record_writes(dstd::Vector<IoEvent>* log) {
    g_log.store(log, std::memory_order_relaxed);
}

void call_before_read(dstd::Function<void()>* hook) {
    g_before_read.store(hook, std::memory_order_release);
}

void run_read_hook() {
    if (g_before_read.load(std::memory_order_relaxed) != nullptr)
        if (auto* hook = g_before_read.exchange(nullptr)) (*hook)();
}

void call_before_change(dstd::Function<dstd::Result<void>(IoStep)>* hook) {
    g_before_change.store(hook, std::memory_order_release);
}

dstd::Result<void> ask_hook(IoStep step) {
    auto* hook = g_before_change.load(std::memory_order_acquire);
    if (hook == nullptr) return {};
    return (*hook)(step);
}

dstd::Result<void> read_exact(const dstd::File& file, std::uint64_t offset,
                              dstd::Span<std::uint8_t> out) {
    if (out.empty()) return {};
    run_read_hook();
    count(g_reads);
    count(g_bytes_read, out.size());
    coro::BlockingRegion blocking;
    return file.read_exact_at(offset, out);
}

dstd::Vector<ByteRange> RangeReads::join(dstd::Vector<ByteRange> ranges) {
    std::sort(ranges.begin(), ranges.end(),
              [](const ByteRange& a, const ByteRange& b) {
                  return a.offset < b.offset;
              });
    dstd::Vector<ByteRange> out;
    for (const ByteRange& r : ranges) {
        if (r.size == 0) continue;
        if (!out.empty()) {
            ByteRange& last = out.back();
            const std::uint64_t end = std::max(last.end(), r.end());
            const bool is_near =
                r.offset <= last.end() || r.offset - last.end() < NEAR_BYTES;
            if (r.end() <= last.end() ||
                (is_near && end - last.offset <= MAX_READ)) {
                last.size = end - last.offset;
                continue;
            }
        }
        out.push_back(r);
    }
    return out;
}

dstd::Result<RangeReads> RangeReads::read(const dstd::File& file,
                                          std::uint64_t base,
                                          dstd::Vector<ByteRange> ranges) {
    RangeReads out;
    for (const ByteRange& range : join(std::move(ranges))) {
        DFTRACER_UTILS_TRY(memory::BufferView bytes,
                           room_for(range.size, "a read"));
        DFTRACER_UTILS_TRY_VOID(
            read_exact(file, base + range.offset,
                       {dataframe::writable(bytes),
                        static_cast<std::size_t>(range.size)}));
        out.reads_.push_back({range, std::move(bytes)});
    }
    return out;
}

dstd::ByteView RangeReads::at(const ByteRange& range) const {
    if (range.size == 0) return {};
    // Reads can overlap in a damaged directory, so take the last one that
    // starts early enough and reaches the end.
    auto after = std::upper_bound(reads_.begin(), reads_.end(), range.offset,
                                  [](std::uint64_t offset, const Read& r) {
                                      return offset < r.range.offset;
                                  });
    while (after != reads_.begin()) {
        --after;
        if (range.end() <= after->range.end())
            return {after->bytes.data() + (range.offset - after->range.offset),
                    static_cast<std::size_t>(range.size)};
    }
    return {};
}

dstd::Result<void> write_all(const dstd::File& file, std::uint64_t offset,
                             dstd::ByteView bytes) {
    if (bytes.empty()) return {};
    coro::BlockingRegion blocking;
    if (dstd::Result<void> asked = ask_hook(IoStep::Write); !asked) {
        file.write_all_at(offset, bytes.subspan(0, bytes.size() / 2)).discard();
        return asked;
    }
    count(g_writes);
    count(g_bytes_written, bytes.size());
    record_write(offset, bytes);
    return file.write_all_at(offset, bytes);
}

dstd::Result<void> sync_file(const dstd::File& file, dstd::SyncMode mode) {
    DFTRACER_UTILS_TRY_VOID(ask_hook(IoStep::Sync));
    count(g_syncs);
    record_sync(mode);
    coro::BlockingRegion blocking;
    return file.sync(mode);
}

dstd::Result<void> sync_folder_of(dstd::PathView path) {
    DFTRACER_UTILS_TRY_VOID(ask_hook(IoStep::SyncFolder));
    count(g_syncs);
    coro::BlockingRegion blocking;
    return dstd::fs::sync_directory(path.parent());
}

dstd::Result<dstd::File> open_to_read(dstd::PathView path) {
    coro::BlockingRegion blocking;
    return dstd::internal::retry_on(dstd::Condition::NotFound,
                                    [&] { return dstd::File::open(path, {}); });
}

dstd::Result<dstd::File> create_file(dstd::PathView path, std::uint32_t mode) {
    DFTRACER_UTILS_TRY_VOID(ask_hook(IoStep::Create));
    dstd::OpenOptions options;
    options.access = dstd::Access::ReadWrite;
    options.creation = dstd::Creation::OnlyIfNew;
    options.mode = mode;
    coro::BlockingRegion blocking;
    return dstd::File::open(path, options);
}

dstd::Result<void> make_folder(dstd::PathView path) {
    DFTRACER_UTILS_TRY_VOID(ask_hook(IoStep::Create));
    coro::BlockingRegion blocking;
    // One that is there can be new too, and its writer gone before the sync.
    DFTRACER_UTILS_TRY_VOID(dstd::fs::create_directory(path));
    return sync_folder_of(path);
}

dstd::Result<bool> make_link(dstd::PathView from, dstd::PathView to) {
    DFTRACER_UTILS_TRY_VOID(ask_hook(IoStep::Link));
    coro::BlockingRegion blocking;
    DFTRACER_UTILS_TRY(const dstd::Dir folder, dstd::Dir::open(from.parent()));
    DFTRACER_UTILS_TRY(const dstd::Dir to_folder, dstd::Dir::open(to.parent()));
    return folder.link(from.filename(), to_folder, to.filename());
}

namespace {

/// As @ref make_link, but false only when the file at @p from does not have the
/// name. An error when it cannot find that out.
dstd::Result<bool> link_file(dstd::PathView from, dstd::PathView to) {
    DFTRACER_UTILS_TRY(const bool is_done, make_link(from, to));
    if (is_done) return true;
    coro::BlockingRegion blocking;
    const auto other = dstd::fs::lstat(to);
    if (!other) {
        if (other.error().is(dstd::Condition::NotFound)) return false;
        return other.error();
    }
    DFTRACER_UTILS_TRY(const dstd::fs::FileStat one, dstd::fs::lstat(from));
    return dstd::fs::same_file(one, *other);
}

}  // namespace

dstd::Result<bool> rename_new(dstd::PathView from, dstd::PathView to) {
    const dstd::Result<bool> linked = link_file(from, to);
    coro::BlockingRegion blocking;
    if (linked.has_value()) {
        if (*linked) dstd::fs::remove(from).discard();
        return *linked;
    }
    if (!linked.error().is(dstd::Condition::Unsupported)) return linked.error();
    DFTRACER_UTILS_TRY(const bool is_taken, dstd::fs::exists(to));
    if (is_taken) return false;
    DFTRACER_UTILS_TRY_VOID(rename_over(from, to));
    return true;
}

dstd::Result<void> rename_over(dstd::PathView from, dstd::PathView to) {
    DFTRACER_UTILS_TRY_VOID(ask_hook(IoStep::Rename));
    coro::BlockingRegion blocking;
    return dstd::fs::rename(from, to);
}

namespace {

constexpr std::size_t FIRST_CAPACITY = 4096;

}  // namespace

bool Output::make_room(std::size_t size) {
    if (size <= held_.capacity()) return true;
    const std::size_t capacity = std::clamp<std::size_t>(
        2 * held_.capacity(), std::max(size, FIRST_CAPACITY),
        static_cast<std::size_t>(WRITE_BYTES));
    return room_.take_past_budget(capacity - held_.capacity(),
                                  [&] { held_.reserve(capacity); });
}

dstd::Result<void> Output::append(dstd::ByteView bytes) {
    while (!bytes.empty()) {
        const std::uint64_t room = WRITE_BYTES - position() % WRITE_BYTES;
        const std::size_t n = std::min<std::size_t>(room, bytes.size());
        const dstd::ByteView piece = bytes.subspan(0, n);
        bytes = bytes.subspan(n);
        if (held_.empty() && n == room) {
            DFTRACER_UTILS_TRY_VOID(write_all(*file_, at_, piece));
            at_ += n;
            continue;
        }
        const std::size_t before = held_.size();
        if (!make_room(before + n)) {
            DFTRACER_UTILS_TRY_VOID(flush());
            DFTRACER_UTILS_TRY_VOID(write_all(*file_, at_, piece));
            at_ += n;
            continue;
        }
        held_.resize(before + n);
        std::memcpy(held_.data() + before, piece.data(), n);
        if (n == room) DFTRACER_UTILS_TRY_VOID(flush());
    }
    return {};
}

dstd::Result<void> Output::align_to(std::uint64_t align) {
    static constexpr std::uint8_t ZEROS[4096] = {};
    const std::uint64_t to = dstd::bits::align_up(position(), align);
    while (position() < to) {
        const std::size_t n =
            std::min<std::uint64_t>(to - position(), sizeof ZEROS);
        DFTRACER_UTILS_TRY_VOID(append(dstd::ByteView(ZEROS, n)));
    }
    return {};
}

dstd::Result<void> Output::flush() {
    DFTRACER_UTILS_TRY_VOID(
        write_all(*file_, at_, dstd::ByteView(held_.data(), held_.size())));
    at_ += held_.size();
    held_.clear();
    return {};
}

void Output::rewind(std::uint64_t position) {
    if (position >= at_) {
        held_.resize(static_cast<std::size_t>(position - at_));
        return;
    }
    held_.clear();
    at_ = position;
}

}  // namespace dftracer::utils::artifact::detail
