// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/temp_file.h>

#include <algorithm>

namespace dftracer::utils::common {

namespace {

constexpr dstd::StringView CREATE = "create a file in";
constexpr dstd::StringView WRITE = "write a file in";
constexpr dstd::StringView READ = "read a file in";

// A file with no name keeps a handle for each part, and a small file size
// limit makes many parts.
constexpr std::size_t MAX_UNNAMED_PARTS = 64;

dstd::Unexpected<dstd::Error> forked(dstd::StringView what) {
    return dstd::Unexpected(
        dstd::Error::from_format<
            "spill: a forked child cannot {} a spill file of its parent">(
            dstd::Condition::ForkedHandle, what));
}

std::atomic<std::uint64_t> g_next_name{0};

using Step = detail::SpillStep;

// `done`, or the error that a test wants there.
dstd::Result<void> faked(dstd::Result<void> done, Step step,
                         dstd::PathView dir) {
    if (const int error = done ? detail::fake_errno(step, dir) : 0; error != 0)
        return dstd::Unexpected(dstd::internal::errno_error(error, "spill"));
    return done;
}

}  // namespace

// What a failed write leaves to do.
struct SpillFile::Failure {
    enum class Next : std::uint8_t { Stop, FreshFile, NextDir };
    Next next;
    dstd::Error cause;
    // The other folders on the disk may still have room.
    bool is_quota = false;
};

SpillPart::~SpillPart() {
    if (!home) return;
    file.close().discard();
    if (home->is_maker()) dstd::fs::remove(path).discard();
}

SpillFile::SpillFile(Key, Name name,
                     dstd::SharedPtr<const detail::SpillDirs> dirs)
    : name_(name), dirs_(std::move(dirs)) {}

SpillFile::~SpillFile() = default;

dstd::Result<dstd::UniquePtr<SpillFile>> SpillFile::create(Name name) {
    auto dirs = detail::spill_dirs();
    if (!dirs) return dstd::Unexpected(std::move(dirs).error());
    auto file = dstd::make_unique<SpillFile>(
        Key{}, name,
        dstd::make_shared<const detail::SpillDirs>(std::move(*dirs)));
    dstd::Vector<detail::SpillTry> tried;
    auto first = file->next_part(tried);
    if (!first) return dstd::Unexpected(std::move(first).error());
    file->parts_.push_back(std::move(*first));
    return file;
}

dstd::Result<dstd::SharedPtr<SpillPart>> SpillFile::make_part(
    dstd::PathView dir) {
    auto part = dstd::make_shared<SpillPart>();
    part->dir = dstd::Path(dir);
    part->base = size();
    if (name_ == Name::None) {
        auto temp = dstd::TempFile::create(dir);
        if (!temp) return dstd::Unexpected(std::move(temp).error());
        part->file = std::move(temp->file());
    } else {
        auto home = detail::private_dir(dir);
        if (!home) return dstd::Unexpected(std::move(home).error());
        const dstd::Path path =
            (*home)->path() / dstd::fmt<"{}.bin">(g_next_name.fetch_add(
                                  1, std::memory_order_relaxed));
        auto file =
            dstd::File::open(path, {.access = dstd::Access::Write,
                                    .creation = dstd::Creation::OnlyIfNew,
                                    .mode = 0600});
        if (!file) {
            if (file.error().is(dstd::Condition::NotFound))
                detail::forget_private_dir(dir);
            return dstd::Unexpected(std::move(file).error());
        }
        part->file = std::move(*file);
        part->path = path;
        part->home = std::move(*home);
    }
    if (auto made = faked({}, Step::Create, dir); !made)
        return dstd::Unexpected(std::move(made).error());
    part->charge = dstd::make_shared<SpillCharge>(dir);
    return part;
}

dstd::Result<dstd::SharedPtr<SpillPart>> SpillFile::next_part(
    dstd::Vector<detail::SpillTry>& tried) {
    dstd::SharedPtr<SpillPart> part;
    auto made = detail::make_in_spill_dirs(
        *dirs_, tried, CREATE, [&](dstd::PathView dir) -> dstd::Result<void> {
            auto fresh = make_part(dir);
            if (!fresh) return dstd::Unexpected(std::move(fresh).error());
            part = std::move(*fresh);
            return {};
        });
    if (!made) return dstd::Unexpected(std::move(made).error());
    return part;
}

// Takes the file back to the size of `part`. Bytes that stay on the disk keep
// their charge, and a file that something cut stays short.
void SpillFile::cut(SpillPart& part) noexcept {
    const auto there =
        part.file.is_open() ? part.file.size() : dstd::fs::file_size(part.path);
    if (!there || *there < part.size_) return;
    auto done = part.file.is_open()
                    ? part.file.resize(part.size_)
                    : dstd::fs::resize_file(part.path, part.size_);
    if (faked(std::move(done), Step::Cut, part.dir))
        part.charge->release(part.charge->bytes() - part.size_);
}

dstd::Optional<SpillFile::Failure> SpillFile::write(
    SpillPart& part, std::uint64_t at, dstd::Span<const dstd::ByteView> blocks,
    std::uint64_t n) {
    using Next = Failure::Next;
    // After close(), or a rewind() to a part that was full.
    if (!part.file.is_open()) {
        auto file =
            dstd::File::open(part.path, {.access = dstd::Access::Write});
        if (!file) return Failure{Next::Stop, file.error()};
        const auto there = file->size();
        if (!there) return Failure{Next::Stop, there.error()};
        // Else the gap would read as zeros.
        if (auto whole = check_spill_size(part.path, part.size_, *there);
            !whole)
            return Failure{Next::Stop, whole.error()};
        part.file = std::move(*file);
    }
    // More than the size after a cut that failed.
    const std::uint64_t held = part.charge->bytes();
    const std::uint64_t bytes = at + n - std::min(held, at + n);
    if (auto refused = part.charge->take(bytes, at + n)) {
        const auto next = refused->stop == SpillStop::Share ? Next::NextDir
                          : refused->stop == SpillStop::FileSize && at != 0 &&
                                  n <= part.charge->file_limit()
                              ? Next::FreshFile
                              : Next::Stop;
        return Failure{next, std::move(refused->cause)};
    }
    auto wrote = part.file.write_all_vectored_at(at, blocks);
#if DFTRACER_UTILS_TEST_PROBES
    if (const auto* fakes = detail::g_spill_fakes.load();
        wrote && fakes && fakes->write)
        if (const int error = fakes->write(part.dir, at + n))
            wrote =
                dstd::Unexpected(dstd::internal::errno_error(error, "pwritev"));
#endif
    if (wrote) {
        part.charge->written(bytes);
        return dstd::nullopt;
    }
    part.charge->written(bytes);
    cut(part);
    const dstd::Error& cause = wrote.error();
    if (!cause.is(dstd::Condition::NoSpace)) return Failure{Next::Stop, cause};
    SpillFolder& folder = part.charge->folder();
    folder.mark_full(cause);
    return Failure{Next::NextDir, folder.with_room(cause),
                   cause.is_code(dstd::OsError::QuotaReached)};
}

dstd::Result<void> SpillFile::publish(dstd::SharedPtr<SpillPart> part,
                                      std::uint64_t to) {
    dstd::SharedPtr<SpillPart> last = parts_.back();
    const bool is_new = part != last;
    // The last one has no bytes, or `part` has them too.
    const bool is_in_place = part->base == last->base;
    if (is_new && name_ == Name::Kept) {
        // The blocks before may not all be on the disk.
        auto closed = close_part(*last);
        if (!closed && last->size_ != 0) return closed;
        close_error_.reset();
    }
    SpillFolder& folder = part->charge->folder();
    if (folder.is_full()) folder.clear_full();
    std::lock_guard<std::mutex> lock(mu_);
    part->size_ = to;
    const std::uint64_t end = part->base + to;
    if (is_new && is_in_place)
        parts_.back() = std::move(part);
    else if (is_new)
        parts_.push_back(std::move(part));
    size_.store(end, std::memory_order_relaxed);
    return {};
}

dstd::Result<dstd::Optional<SpillFile::Failure>> SpillFile::copy_last(
    SpillPart& to, const Move& move) {
    SpillPart& from = *parts_.back();
    if (from.size_ == 0) return dstd::Optional<Failure>();
    if (name_ == Name::Kept)
        // The blocks before may not all be on the disk.
        if (auto closed = close_part(from); !closed)
            return dstd::Unexpected(std::move(closed).error());
    Pin held;
    for (std::uint64_t at = 0; at < from.size_;) {
        if (move.stop)
            if (auto go_on = move.stop(); !go_on)
                return dstd::Unexpected(std::move(go_on).error());
        const auto n = static_cast<std::size_t>(
            std::min<std::uint64_t>(move.buffer.size(), from.size_ - at));
        auto got = read_pinned(held, from.base + at, move.buffer.data(), n);
        if (!got) return dstd::Unexpected(std::move(got).error());
        const dstd::ByteView block(move.buffer.data(), n);
        if (auto failure = write(to, at, {&block, 1}, n)) return failure;
        at += n;
    }
    return dstd::Optional<Failure>();
}

dstd::Result<std::uint64_t> SpillFile::append_blocks(
    dstd::Span<const dstd::ByteView> blocks, std::size_t align) {
    return append_to(blocks, align, nullptr);
}

dstd::Result<std::uint64_t> SpillFile::append_whole(dstd::ByteView block,
                                                    const Move& move) {
    return append_to({&block, 1}, 1, &move);
}

dstd::Result<std::uint64_t> SpillFile::append_to(
    dstd::Span<const dstd::ByteView> blocks, std::size_t align,
    const Move* move) {
    if (!is_maker()) return forked("write");
    std::uint64_t n = 0;
    for (const dstd::ByteView& block : blocks) n += block.size();
    std::lock_guard<std::mutex> lock(write_mu_);
    if (n == 0) return size();
    const dstd::SharedPtr<SpillPart> last = parts_.back();
    dstd::SharedPtr<SpillPart> part = last;
    dstd::Vector<detail::SpillTry> tried_now;
    dstd::Vector<detail::SpillTry>& tried = move ? left_ : tried_now;
    for (;;) {
        const std::uint64_t at =
            dstd::bits::align_up(move ? last->size_ : part->size_, align);
        dstd::Optional<Failure> failure;
        if (part != last && move) {
            auto copied = copy_last(*part, *move);
            if (!copied) return dstd::Unexpected(std::move(copied).error());
            failure = std::move(*copied);
        }
        if (!failure) failure = write(*part, at, blocks, n);
        if (!failure) {
            const std::uint64_t offset = part->base + at;
            auto done = publish(std::move(part), at + n);
            if (!done) return dstd::Unexpected(std::move(done).error());
            return offset;
        }
        const dstd::Path dir = part->dir;
        const bool is_last =
            failure->next == Failure::Next::Stop ||
            (move && failure->next == Failure::Next::FreshFile) ||
            (name_ == Name::None && parts_.size() >= MAX_UNNAMED_PARTS);
        if (is_last) return spill_error(WRITE, dir, failure->cause);
        if (failure->next == Failure::Next::NextDir)
            tried.push_back(
                {dir, WRITE, std::move(failure->cause),
                 failure->is_quota ? nullptr : part->charge->folder().disk});
        auto next = next_part(tried);
        if (!next) return dstd::Unexpected(std::move(next).error());
        part = std::move(*next);
        if (move) part->base = last->base;
    }
}

dstd::Result<std::uint64_t> SpillFile::append(const void* data, std::size_t n) {
    const dstd::ByteView block(static_cast<const char*>(data), n);
    return append_blocks(dstd::Span<const dstd::ByteView>(&block, 1));
}

const dstd::SharedPtr<SpillPart>& SpillFile::part_of(
    std::uint64_t offset) const {
    const auto after = std::upper_bound(
        parts_.begin() + 1, parts_.end(), offset,
        [](std::uint64_t at, const auto& part) { return at < part->base; });
    return *(after - 1);
}

SpillFile::Place SpillFile::place(std::uint64_t offset) const {
    std::lock_guard<std::mutex> lock(mu_);
    const auto& part = part_of(offset);
    return {part, offset - part->base};
}

dstd::Result<dstd::File> SpillFile::open_to_read(const SpillPart& part,
                                                 std::uint64_t size) {
    auto file = dstd::File::open(part.path, {});
    if (!file) return spill_error("open a file in", part.dir, file.error());
    const auto there = file->size();
    if (!there) return spill_error(READ, part.dir, there.error());
    if (auto whole = check_spill_size(part.path, size, *there); !whole)
        return dstd::Unexpected(std::move(whole).error());
    return std::move(*file);
}

dstd::Result<dstd::File> SpillFile::open_whole() const {
    if (!is_maker()) return forked("read");
    std::lock_guard<std::mutex> lock(mu_);
    return open_to_read(*parts_.back(), parts_.back()->size_);
}

dstd::Result<void> SpillFile::pin(Pin& held, std::uint64_t offset) const {
    std::lock_guard<std::mutex> lock(mu_);
    const auto& part = part_of(offset);
    // A reader has one handle at most, so the last one goes first.
    if (held.part != part) held = {};
    Pin fresh{part, held.kept, part->size_};
    if (offset - part->base >= fresh.size)
        return spill_error(
            READ, part->dir,
            dstd::Error(dstd::Condition::Io, "end of file before the request"));
    std::lock_guard<std::mutex> reading(part->reading_mu_);
    if (name_ == Name::Kept && !fresh.kept) fresh.kept = part->reading_.lock();
    if (name_ == Name::None || fresh.kept) {
        held = std::move(fresh);
        return {};
    }
    auto file = open_to_read(*part, fresh.size);
    if (!file) return dstd::Unexpected(std::move(file).error());
    fresh.kept = dstd::adopt_shared_ptr<const dstd::File>(
        dstd::make_unique<const dstd::File>(std::move(*file)).release(),
        [weak =
             dstd::WeakPtr<const SpillPart>(part)](const dstd::File* handle) {
            dstd::Delete<const dstd::File>{}(handle);
            const auto held_part = weak.lock();
            // Another thread of the parent may have held the lock at the fork.
            if (!held_part || !held_part->home->is_maker()) return;
            std::lock_guard<std::mutex> last(held_part->reading_mu_);
            if (held_part->reading_.expired()) held_part->reading_.reset();
        });
    part->reading_ = fresh.kept;
    held = std::move(fresh);
    return {};
}

dstd::Result<void> SpillFile::read_pinned(Pin& held, std::uint64_t offset,
                                          void* out, std::size_t n) const {
    auto* to = static_cast<std::uint8_t*>(out);
    while (n != 0) {
        const bool is_held = held.part && offset >= held.part->base &&
                             offset - held.part->base < held.size;
        if (!is_held)
            if (auto got = pin(held, offset); !got) return got;
        const std::uint64_t at = offset - held.part->base;
        const auto step = static_cast<std::size_t>(
            std::min<std::uint64_t>(n, held.size - at));
        const dstd::File& file = held.kept ? *held.kept : held.part->file;
        auto got = file.read_exact_at(at, dstd::Span<std::uint8_t>(to, step));
        if (!got) return spill_error(READ, held.part->dir, got.error());
        to += step;
        offset += step;
        n -= step;
    }
    return {};
}

dstd::Result<void> SpillFile::read(std::uint64_t offset, void* out,
                                   std::size_t n) const {
    if (!is_maker()) return forked("read");
    Pin held;
    return read_pinned(held, offset, out, n);
}

dstd::Result<SpillFile::Reader> SpillFile::Reader::open(
    dstd::SharedPtr<const SpillFile> file) {
    if (!file->is_maker()) return forked("read");
    Reader reader(std::move(file));
    if (reader.end_ != 0)
        if (auto got = reader.file_->pin(reader.pin_, 0); !got)
            return dstd::Unexpected(std::move(got).error());
    return reader;
}

dstd::Result<void> SpillFile::Reader::read(std::uint64_t offset, void* out,
                                           std::size_t n) {
    if (!file_->is_maker()) return forked("read");
    if (offset > end_ || n > end_ - offset)
        return make_error<"spill: a read of {} bytes at {} past the end {}">(
            ErrorCode::Io, n, offset, end_);
    return file_->read_pinned(pin_, offset, out, n);
}

void SpillFile::rewind(std::uint64_t to) noexcept {
    if (!is_maker()) return;
    std::lock_guard<std::mutex> lock(write_mu_);
    close_error_.reset();
    if (to >= size()) return;
    // They remove their files after the lock.
    dstd::Vector<dstd::SharedPtr<SpillPart>> gone;
    std::uint64_t dropped = 0;
    {
        std::lock_guard<std::mutex> list(mu_);
        while (parts_.size() > 1 && parts_.back()->base >= to) {
            gone.push_back(std::move(parts_.back()));
            parts_.pop_back();
        }
        SpillPart& last = *parts_.back();
        dropped = last.size_ - (to - last.base);
        last.size_ = to - last.base;
        size_.store(to, std::memory_order_relaxed);
    }
    // Else a file that something cut would get its size back.
    if (dropped != 0) cut(*parts_.back());
}

dstd::Result<void> SpillFile::close_part(SpillPart& part) {
    if (close_error_) return *close_error_;
    if (!part.file.is_open()) return {};
    auto closed = faked(part.file.close(), Step::Close, part.dir);
    if (closed) return {};
    dstd::Result<void> failed = spill_error(WRITE, part.dir, closed.error());
    close_error_ = failed.error();
    return failed;
}

dstd::Result<void> SpillFile::close() {
    if (!is_maker()) return forked("close");
    std::lock_guard<std::mutex> lock(write_mu_);
    if (name_ == Name::None) return {};
    return close_part(*parts_.back());
}

}  // namespace dftracer::utils::common
