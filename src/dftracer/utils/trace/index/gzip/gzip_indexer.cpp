// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/channel.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/buffer_room.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_stream_inflater.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/fileio/compress/zero_run.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/trace/index/build/index_visitor.h>
#include <dftracer/utils/trace/index/cap_room.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_size.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/index/gzip/gzip_member_scanner.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/store/error.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <exception>
#include <iterator>
#include <limits>
#include <mutex>
#include <utility>

namespace dftracer::utils::trace::index::gzip {

namespace {

// -- Parallel path ---------------------------------------------------------
//
// When the file is multi-member gzip (the dftracer runtime format), divide
// the members across N worker coroutines and stream inflated chunks through
// per-worker channels to a single dispatcher.
//
// Workers report the absolute end of every member they finish; the
// dispatcher turns those into records with global uc_offsets and line
// numbers and appends them to the shared `members` vector in order.

struct ParallelInflateMsg {
    dstd::UniquePtr<dftracer::utils::dstd::RawBuffer<unsigned char>> data;
    // Per-worker monotonic sequence. Load-bearing: moodycamel (our channel
    // backend) does not guarantee strict FIFO without producer tokens, so
    // the dispatcher reorders by this before handing chunks to visitors.
    std::uint64_t lines = 0;
    // Absolute compressed offset just past the member this chunk ended.
    bool member_ended = false;
    /// With member_ended: the member's last line has no newline yet.
    bool has_open_line = false;
    std::uint64_t member_c_end = 0;
    // Uncompressed bytes of this chunk; `data` holds them only when a visitor
    // reads them.
    std::uint64_t data_size = 0;
    // This chunk is the recovered prefix of a member cut at end of file.
    bool truncated = false;
    // Bytes of a partial last line that earlier pieces of a cut member sent
    // and the cut drops.
    std::uint64_t drop_tail = 0;
    // This chunk ends a piece of a member that continues at a restart point
    // (member_c_end is that point). The next piece starts with `bits` bits of
    // the byte before it and the 32 KiB `window`.
    bool restart = false;
    std::uint8_t bits = 0;
    dstd::String window;
    // The first message of a range that found its own start: member_c_end is
    // the offset of its first header.
    bool range_start = false;
    // Ends the range: the bytes after it could not be read.
    dstd::Optional<dstd::Error> failure;
    // Not null in a message that says only that the worker found no room under
    // the hard limit. The dispatcher gives a permit at the turn of the range,
    // once the visitors gave back what they can.
    dstd::SharedPtr<dftracer::utils::coro::AsyncSemaphore> starved;
};

using ParallelChan = dftracer::utils::coro::Channel<ParallelInflateMsg>;

// The bytes a message holds against the budget of its range: its buffer, not
// only the text in it.
static std::uint64_t message_charge(const ParallelInflateMsg& msg,
                                    std::uint64_t cap) noexcept {
    return msg.data ? std::min<std::uint64_t>(msg.data->capacity(), cap) : 0;
}

using Bytes = dftracer::utils::dstd::RawBuffer<unsigned char>;

// A streamed member goes to the dispatcher in pieces of about this size, apart
// from its restart points, so a file in flight holds a few pieces and not a
// checkpoint's worth of text per message.
constexpr std::size_t SHIP_BYTES = std::size_t{1} << 20;
// The output a streamed member grows its piece by.
constexpr std::size_t OUT_STEP = std::size_t{1} << 20;
// The input read at once.
constexpr std::size_t READ_CHUNK = std::size_t{1} << 20;

// The range the dispatcher reads once it stopped early.
constexpr std::size_t NO_RANGE = std::numeric_limits<std::size_t>::max();

// A worker's end of its range's channel. With a budget, a message that carries
// text waits until the dispatcher has consumed enough earlier text of the
// range, so what a range holds is bounded by bytes, not by messages.
struct Outbox {
    dftracer::utils::coro::ChannelProducer<ParallelInflateMsg> producer;
    dstd::SharedPtr<dftracer::utils::coro::AsyncSemaphore> budget;
    std::uint64_t cap = 0;
    std::size_t range = 0;
    // The range the dispatcher reads.
    const std::atomic<std::size_t>* turn = nullptr;
    dstd::SharedPtr<dftracer::utils::coro::AsyncSemaphore> answers;
    // What measures the file, or null.
    trace::index::FileCharge* meter = nullptr;

    auto guard() { return producer.guard(); }

    // Under a hard limit, room for `bytes` that the next step makes. A range
    // ahead of the dispatcher leaves room for the next input and output of the
    // range that is read, and waits for its turn when it finds none. The wait
    // after that has an end, so the worker always sends an error or its text.
    dftracer::utils::coro::CoroTask<dstd::Result<void>> ask(
        dftracer::utils::memory::Reservation& room, std::size_t bytes) {
        static constexpr dstd::StringView STEP = "the text of a gzip range";
        constexpr std::size_t KEPT = READ_CHUNK + SHIP_BYTES + OUT_STEP;
        if (bytes <= UNASKED_BYTES || !dstd::has_hard_limit())
            co_return dstd::Result<void>{};
        const auto past_ticket = [this](std::size_t want) -> std::size_t {
            return meter ? meter->past_ticket(want) : want;
        };
        const bool is_ahead = range > turn->load(std::memory_order_acquire);
        const auto past = [&] {
            return past_ticket(bytes + (is_ahead ? KEPT : 0));
        };
        if (admit_step(meter, room, past, STEP)) co_return dstd::Result<void>{};
        ParallelInflateMsg msg;
        msg.starved = answers;
        const bool is_sent = co_await send(std::move(msg));
        if (is_sent) co_await answers->acquire(1);
        if (!is_sent || turn->load(std::memory_order_acquire) == NO_RANGE)
            co_return dstd::no_memory(STEP, bytes);
        auto waiting = wait_step(room, past_ticket(bytes), STEP);
        co_return co_await std::move(waiting);
    }

    // Under a hard limit, makes `b` hold `n` bytes once there is room.
    dftracer::utils::coro::CoroTask<dstd::Result<void>> grow(Bytes& b,
                                                             std::size_t n) {
        if (n <= b.capacity() || !dstd::has_hard_limit())
            co_return dstd::Result<void>{};
        dftracer::utils::memory::Reservation room;
        auto asked = co_await ask(room, n);
        if (asked) b.reserve(n);
        co_return asked;
    }

    dftracer::utils::coro::CoroTask<bool> send(ParallelInflateMsg msg) {
        const std::uint64_t charge = budget ? message_charge(msg, cap) : 0;
        if (charge > 0) co_await budget->acquire(charge);
        const auto ok = co_await producer.send(std::move(msg));
        co_return static_cast<bool>(ok);
    }
};

constexpr dstd::StringView GZIP_MAGIC("\x1f\x8b\x08", 3);

static void drop_front(Bytes& b, std::size_t n) noexcept {
    if (n == 0) return;
    std::memmove(b.data(), b.data() + n, b.size() - n);
    b.resize(b.size() - n);
}

// Compressed bytes of the file held by one worker: the file bytes
// [off, off + data.size()), of which the first `pos` are consumed. A member
// that ends inside the buffer leaves the bytes after it for the next member,
// so no input byte is read twice by one worker.
struct ReadBuf {
    explicit ReadBuf(Outbox& worker) : outbox(&worker) {}

    Outbox* outbox;
    Bytes data;
    std::uint64_t off = 0;
    std::size_t pos = 0;

    std::size_t avail() const noexcept { return data.size() - pos; }
    const unsigned char* cur() const noexcept { return data.data() + pos; }
    std::uint64_t end_off() const noexcept { return off + data.size(); }

    // Moves to file offset `c`, keeping the held bytes from there on.
    void seek(std::uint64_t c) {
        if (c >= off && c <= end_off()) {
            pos = static_cast<std::size_t>(c - off);
        } else {
            data.clear();
            off = c;
            pos = 0;
        }
    }

    void compact() {
        if (pos == 0) return;
        std::memmove(data.data(), data.data() + pos, avail());
        data.resize(avail());
        off += pos;
        pos = 0;
    }
};

static dstd::Error read_failure(dstd::PathView path, ssize_t got) {
    if (got == 0)
        return dstd::Error::from_format<"{} got shorter while it was read">(
            common::ErrorCode::Io, path);
    return dstd::internal::errno_error(static_cast<int>(-got), path.str());
}

// The refusal of a file whose bytes from `offset` on cannot be read.
static dstd::Error damaged_error(dstd::PathView path, std::uint64_t offset,
                                 dstd::StringView why) {
    return dstd::Error::from_format<"Indexer: {} is damaged: {} at byte {}">(
        common::ErrorCode::InvalidArgument, path, why, offset);
}

// Appends up to `want` bytes, of those the file has after the held bytes.
static dftracer::utils::coro::CoroTask<dstd::Result<void>> read_more(
    int fd, dstd::PathView path, ReadBuf& in, std::uint64_t file_size,
    std::size_t want) {
    const std::uint64_t at = in.end_off();
    want =
        static_cast<std::size_t>(std::min<std::uint64_t>(want, file_size - at));
    in.compact();
    const std::size_t old = in.data.size();
    auto grown = co_await in.outbox->grow(in.data, old + want);
    if (!grown) co_return grown;
    in.data.resize(old + want);
    const ssize_t n = co_await dftracer::utils::runtime::io::pread(
        fd, in.data.data() + old, want, at);
    if (n <= 0) {
        in.data.resize(old);
        co_return read_failure(path, n);
    }
    in.data.resize(old + static_cast<std::size_t>(n));
    co_return dstd::Result<void>{};
}

// A member that crosses its range end is read past it in steps that double
// from the first to the last size, so the bytes read past its end, which the
// next range's worker reads too, stay few.
constexpr std::size_t PAST_END_FIRST_STEP = std::size_t{8} << 10;
constexpr std::size_t PAST_END_LAST_STEP = std::size_t{64} << 10;

// Decode the gzip member at compressed offset `c_off` into `out`, reading it
// through `in`, which the caller reuses. Neither buffer is zeroed. Returns
// the compressed bytes the member consumed, or nullopt when the caller must
// stream it from `in`: the member inflates past `max_out`, or past the output
// held when `stream_input` bytes of it are buffered, or it is not whole in the
// bytes before `read_limit`, or its data is invalid at the end of the file.
// Peak memory is one member.
static dftracer::utils::coro::CoroTask<
    dstd::Result<dstd::Optional<std::uint64_t>>>
decode_member_at(int fd, dstd::PathView path, std::uint64_t c_off,
                 std::uint64_t file_size, std::uint64_t read_limit,
                 const fileio::compress::GzipMemberDecompressor& dec,
                 Bytes& out, ReadBuf& in, std::size_t& out_size,
                 bool& truncated, std::size_t max_out,
                 std::size_t stream_input) {
    using Consumed = dstd::Optional<std::uint64_t>;
    truncated = false;
    // All it holds: a member one byte longer than `out` is decoded twice.
    const std::size_t first_size = std::max(out.capacity(), OUT_STEP);
    auto grown = co_await in.outbox->grow(out, first_size);
    if (!grown) co_return grown.error();
    out.resize(first_size);
    in.seek(c_off);
    fileio::compress::DecompressResult res{};
    while (true) {
        if (in.avail() > 0) {
            const std::size_t out_cap = std::min(out.size(), max_out);
            const fileio::compress::GzipDecode status = dec.decompress_status(
                in.cur(), in.avail(), out.data(), out_cap, res);
            if (status == fileio::compress::GzipDecode::Ok) break;
            if (status == fileio::compress::GzipDecode::InsufficientSpace) {
                if (out_cap >= max_out || in.avail() >= stream_input)
                    co_return Consumed{};
                const std::size_t next_size = std::min(out.size() * 2, max_out);
                grown = co_await in.outbox->grow(out, next_size);
                if (!grown) co_return grown.error();
                out.resize(next_size);
                continue;
            }
            // BadData may just mean the member is not fully buffered yet.
        }
        const std::uint64_t at = in.end_off();
        if (at >= file_size) {
            // The decode of a cut member makes all its text, so a hard limit
            // streams it.
            if (dstd::has_hard_limit() &&
                max_out != std::numeric_limits<std::size_t>::max())
                co_return Consumed{};
            // The text before the cut is no longer than `out`, or the decode
            // above had asked for more space.
            const std::size_t cut_size = out.size() + 1;
            memory::Reservation room;
            auto asked = co_await in.outbox->ask(room, cut_size);
            if (!asked) co_return asked.error();
            dstd::Vector<std::uint8_t> cut(cut_size);
            room.release();
            auto keep = fileio::compress::decode_truncated_member(
                in.cur(), in.avail(), cut);
            if (!keep) co_return Consumed{};
            out.resize(*keep);
            std::memcpy(out.data(), cut.data(), *keep);
            out_size = *keep;
            truncated = true;
            const std::uint64_t used = in.avail();
            in.pos = in.data.size();
            co_return Consumed(used);
        }
        if (at >= read_limit) co_return Consumed{};
        // libdeflate restarts the member on each retry, so at least double
        // the buffered input per retry to keep a large member linear.
        const std::size_t want =
            static_cast<std::size_t>(std::min<std::uint64_t>(
                std::max(READ_CHUNK, in.avail()), read_limit - at));
        const auto got = co_await read_more(fd, path, in, file_size, want);
        if (!got) co_return got.error();
    }
    out_size = res.out_bytes;
    in.pos += static_cast<std::size_t>(res.in_bytes);
    co_return Consumed(res.in_bytes);
}

// Byte-wide counters over blocks of at most 255 bytes let the compiler
// vectorize the compare-and-add; a 64-bit counter per byte does not.
static std::uint64_t count_newlines(const unsigned char* p, std::size_t n) {
    std::uint64_t lines = 0;
    while (n > 0) {
        const std::size_t m = std::min<std::size_t>(n, 255);
        std::uint8_t block = 0;
        for (std::size_t i = 0; i < m; ++i)
            block = static_cast<std::uint8_t>(block + (p[i] == '\n'));
        lines += block;
        p += m;
        n -= m;
    }
    return lines;
}

// Deflate random-access points follow Mark Adler's zran.c from zlib's examples
// (zlib license): https://github.com/madler/zlib/blob/master/examples/zran.c
constexpr std::size_t RESTART_WINDOW = 32768;
// A member that inflates past this is streamed rather than decoded whole, so a
// file in flight does not hold several whole members at once.
constexpr std::size_t WHOLE_MEMBER_BYTES = std::size_t{8} << 20;
// A member that has this much compressed input buffered and still does not fit
// the output is streamed too, so a worker does not grow its output to the
// bound for each large member.
constexpr std::size_t STREAM_INPUT_BYTES = std::size_t{256} << 10;

// Zero bytes an older padded striped writer left before a stripe boundary;
// it wrote fewer than 25.
constexpr std::uint64_t MAX_ZERO_GAP = 32;

// Where the member after one that ends at `end` starts: past a short run of
// zero bytes that reaches the next candidate or the range end, else at `end`.
// Not every real member start is a candidate (the scanner rejects some
// writers' headers), so only zeros are skipped.
static dftracer::utils::coro::CoroTask<std::uint64_t> next_member_start(
    int fd, dstd::Span<const GzipMember> candidates, std::uint64_t end,
    std::uint64_t range_c_end) {
    if (end >= range_c_end) co_return end;
    const auto it = std::lower_bound(
        candidates.begin(), candidates.end(), end,
        [](const GzipMember& m, std::uint64_t v) { return m.c_offset < v; });
    const std::uint64_t to = it == candidates.end()
                                 ? range_c_end
                                 : std::min(it->c_offset, range_c_end);
    if (to == end || to - end > MAX_ZERO_GAP) co_return end;
    unsigned char gap[MAX_ZERO_GAP];
    const std::size_t len = static_cast<std::size_t>(to - end);
    const ssize_t n =
        co_await dftracer::utils::runtime::io::pread(fd, gap, len, end);
    if (n != static_cast<ssize_t>(len)) co_return end;
    for (std::size_t i = 0; i < len; ++i)
        if (gap[i] != 0) co_return end;
    co_return to;
}

// The same for a worker that has no candidate list: past a short run of zero
// bytes that reaches a member or the end of the file. Right after a whole
// member the magic alone tells one, since some writers' headers are odd. The
// bytes come from `in` when it holds them, and a short read stands in when it
// does not.
static dftracer::utils::coro::CoroTask<std::uint64_t> next_member_start(
    int fd, ReadBuf& in, std::uint64_t file_size, std::uint64_t end) {
    if (end >= file_size) co_return end;
    in.seek(end);
    unsigned char peek[MAX_ZERO_GAP + GZIP_MAGIC.size()];
    const unsigned char* p = in.cur();
    std::size_t n = in.avail();
    if (n < sizeof peek && in.end_off() < file_size) {
        if (n > 0 && p[0] != 0) co_return end;
        n = static_cast<std::size_t>(
            std::min<std::uint64_t>(sizeof peek, file_size - end));
        const ssize_t got =
            co_await dftracer::utils::runtime::io::pread(fd, peek, n, end);
        if (got != static_cast<ssize_t>(n)) co_return end;
        p = peek;
    }
    std::size_t zeros = 0;
    while (zeros < n && zeros <= MAX_ZERO_GAP && p[zeros] == 0) ++zeros;
    if (zeros == 0 || zeros > MAX_ZERO_GAP) co_return end;
    if (end + zeros == file_size) co_return end + zeros;
    if (n >= zeros + GZIP_MAGIC.size() &&
        std::memcmp(p + zeros, GZIP_MAGIC.data(), GZIP_MAGIC.size()) == 0)
        co_return end + zeros;
    co_return end;
}

static dftracer::utils::coro::CoroTask<std::uint64_t> following_member_start(
    int fd, ReadBuf& in, std::uint64_t file_size,
    const dstd::Span<const GzipMember>* candidates, std::uint64_t range_c_end,
    std::uint64_t end) {
    if (candidates != nullptr)
        co_return co_await next_member_start(fd, *candidates, end, range_c_end);
    co_return co_await next_member_start(fd, in, file_size, end);
}

using InflateBuffer = dstd::UniquePtr<Bytes>;

// The inflate buffers of one file. A message moves its buffer to the
// dispatcher, which hands it back once the visitors have read it: a fresh
// member-sized buffer per message left gigabytes of freed buffers with the
// allocator. A taken buffer keeps the size it was given back with.
class InflateBuffers {
   public:
    explicit InflateBuffers(std::size_t keep) : keep_(keep) {}
    InflateBuffer take() {
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (!free_.empty()) {
                InflateBuffer b = std::move(free_.back());
                free_.pop_back();
                return b;
            }
        }
        return dstd::make_unique<Bytes>();
    }
    void give(InflateBuffer b) {
        // The copy of a small text is no buffer to decode into.
        if (!b || b->capacity() < SHIP_BYTES) return;
        std::lock_guard<std::mutex> lock(mu_);
        if (free_.size() < keep_) free_.push_back(std::move(b));
    }

    void trim() {
        std::lock_guard<std::mutex> lock(mu_);
        free_.clear();
    }

   private:
    std::mutex mu_;
    dstd::Vector<InflateBuffer> free_;
    std::size_t keep_;
};

// The `n` bytes of `text` in a buffer of their size.
static InflateBuffer copy_text(const unsigned char* text, std::size_t n) {
    auto copy = dstd::make_unique<Bytes>(n);
    std::memcpy(copy->data(), text, n);
    return copy;
}

// A text that fills less than 1 / MIN_FILL_DIVISOR of its buffer is copied out
// of it. Buffers double as they grow, so members of like sizes fill more.
constexpr std::size_t MIN_FILL_DIVISOR = 4;

static bool is_copied(const Bytes& buf, std::size_t text) noexcept {
    return text < buf.capacity() / MIN_FILL_DIVISOR;
}

// The text of `buf` from `start` on, for a message; null when there is none.
// Moves the buffer and takes another one, or copies a small text and keeps it.
static InflateBuffer take_text(InflateBuffer& buf, std::size_t start,
                               InflateBuffers& buffers) {
    const std::size_t n = buf->size() - start;
    if (n == 0) return nullptr;
    if (is_copied(*buf, n)) {
#if DFTRACER_UTILS_TEST_PROBES
        g_texts_copied.fetch_add(1, std::memory_order_relaxed);
#endif
        return copy_text(buf->data() + start, n);
    }
    drop_front(*buf, start);
    InflateBuffer text = std::move(buf);
    buf = buffers.take();
    return text;
}

// Stream the gzip member at `c_off` with zlib, emitting a message per piece:
// a restart point is taken at the first block boundary once the piece holds
// `ckpt_size` output bytes. A member that stays under that is one message.
// `in_bytes` is the compressed size consumed. `stop` is set when the consumer
// is gone or the member was cut with nothing to keep. An error when the bytes
// cannot be read or are no gzip member. The input starts with the bytes `in`
// holds at `c_off`, and `in` holds what follows the member on return.
static dftracer::utils::coro::CoroTask<dstd::Result<void>> stream_member(
    int fd, dstd::PathView path, std::uint64_t c_off, std::uint64_t file_size,
    std::uint64_t read_limit, std::uint64_t ckpt_size,
    const dstd::Span<const GzipMember>* candidates, std::uint64_t range_c_end,
    bool strip_leading_partial, bool ship_bytes, InflateBuffers& buffers,
    Outbox& producer, ReadBuf& in, std::uint64_t& in_bytes, bool& stop) {
    const std::size_t split_at = static_cast<std::size_t>(
        std::max<std::uint64_t>(ckpt_size, RESTART_WINDOW));

    fileio::compress::GzipStreamInflater gz;
    if (!gz.init(31))
        co_return common::make_error<"cannot start a gzip stream for {}">(
            common::ErrorCode::Compression, path);

    in.seek(c_off);
    InflateBuffer buf = buffers.take();
    buf->clear();
    // Growing a piece by doubling would leave a buffer twice the piece.
    auto grown = co_await producer.grow(*buf, SHIP_BYTES + OUT_STEP);
    if (!grown) co_return grown;
    buf->reserve(SHIP_BYTES + OUT_STEP);
    std::uint64_t next_read = in.end_off();
    std::size_t past_step = PAST_END_FIRST_STEP;
    if (in.avail() > 0) gz.set_input(in.cur(), in.avail());
    bool strip = strip_leading_partial;
    bool cut = false;
    std::uint64_t since_newline = 0;
    std::uint64_t since_restart = 0;
    // The text sent since the last restart point, which no record holds yet.
    std::uint64_t unrecorded = 0;
    // The last RESTART_WINDOW bytes of output already shipped, for the window
    // of a restart point whose piece holds less than that.
    dstd::String shipped_tail;
    stop = false;

    auto remember = [&](const Bytes& data) {
        const char* bytes = reinterpret_cast<const char*>(data.data());
        if (data.size() >= RESTART_WINDOW) {
            shipped_tail.assign(bytes + data.size() - RESTART_WINDOW,
                                RESTART_WINDOW);
            return;
        }
        shipped_tail.append(bytes, data.size());
        if (shipped_tail.size() > RESTART_WINDOW)
            shipped_tail.erase(0, shipped_tail.size() - RESTART_WINDOW);
    };

    // What emit() makes: a copy of the piece, or the buffer after it.
    auto emit_bytes = [&]() -> std::size_t {
        if (!ship_bytes) return 0;
        return is_copied(*buf, buf->size()) ? buf->size()
                                            : SHIP_BYTES + OUT_STEP;
    };
    auto emit = [&](ParallelInflateMsg& msg) {
        Bytes& data = *buf;
        remember(data);
        std::size_t start = 0;
        if (strip) {
            start = data.size();
            for (std::size_t i = 0; i < data.size(); ++i) {
                if (data[i] == '\n') {
                    start = i + 1;
                    strip = false;
                    break;
                }
            }
        }
        msg.lines = count_newlines(data.data() + start, data.size() - start);
        std::size_t last = data.size();
        while (last > start && data[last - 1] != '\n') --last;
        since_newline = last > start ? data.size() - last
                                     : since_newline + (data.size() - start);
        msg.data_size = data.size() - start;
        unrecorded = msg.restart ? 0 : unrecorded + msg.data_size;
        if (ship_bytes) {
            msg.data = take_text(buf, start, buffers);
            buf->reserve(SHIP_BYTES + OUT_STEP);
        }
        buf->clear();
    };

    while (true) {
        if (gz.avail_in() == 0 && next_read < file_size) {
            std::uint64_t want =
                std::min<std::uint64_t>(READ_CHUNK, file_size - next_read);
            if (next_read < read_limit) {
                want = std::min(want, read_limit - next_read);
            } else {
                want = std::min<std::uint64_t>(want, past_step);
                past_step = std::min(past_step * 2, PAST_END_LAST_STEP);
            }
            in.data.clear();
            in.off = next_read;
            in.pos = 0;
            const auto got = co_await read_more(fd, path, in, file_size,
                                                static_cast<std::size_t>(want));
            if (!got) co_return got.error();
            gz.set_input(in.cur(), in.avail());
            next_read = in.end_off();
        }

        Bytes& piece = *buf;
        const std::size_t old = piece.size();
        piece.resize(old + OUT_STEP);
        gz.set_output(piece.data() + old, OUT_STEP);
        const fileio::compress::InflateStatus rc =
            gz.inflate(fileio::compress::InflateFlush::Block);
        piece.resize(old + (OUT_STEP - gz.avail_out()));
        since_restart += piece.size() - old;

        if (rc == fileio::compress::InflateStatus::StreamEnd) break;
        if (rc != fileio::compress::InflateStatus::Ok &&
            rc != fileio::compress::InflateStatus::BufError) {
            buffers.give(std::move(buf));
            co_return damaged_error(
                path, c_off,
                gz.trailer_mismatch()
                    ? "the checksum does not match in the gzip member"
                : gz.total_in() <= GZIP_MAGIC.size()
                    ? "there is no gzip member"
                    : "the data is not valid in the gzip member");
        }
        if (gz.avail_in() == 0 && next_read >= file_size &&
            gz.avail_out() != 0) {
            cut = true;
            break;
        }

        const int data_type = gz.data_type();
        if ((data_type & 128) && !(data_type & 64) &&
            since_restart >= split_at) {
            ParallelInflateMsg msg;
            msg.restart = true;
            msg.bits = static_cast<std::uint8_t>(data_type & 7);
            msg.member_c_end = c_off + gz.total_in();
            const char* bytes = reinterpret_cast<const char*>(piece.data());
            if (piece.size() >= RESTART_WINDOW) {
                msg.window.assign(bytes + piece.size() - RESTART_WINDOW,
                                  RESTART_WINDOW);
            } else {
                const std::size_t from_tail = RESTART_WINDOW - piece.size();
                msg.window.assign(shipped_tail, shipped_tail.size() - from_tail,
                                  from_tail);
                msg.window.append(bytes, piece.size());
            }
            since_restart = 0;
            memory::Reservation room;
            auto asked = co_await producer.ask(room, emit_bytes());
            if (!asked) co_return asked;
            emit(msg);
            room.release();
            const auto send_ok = co_await producer.send(std::move(msg));
            if (!send_ok) {
                stop = true;
                co_return dstd::Result<void>{};
            }
        } else if (piece.size() >= SHIP_BYTES) {
            ParallelInflateMsg msg;
            memory::Reservation room;
            auto asked = co_await producer.ask(room, emit_bytes());
            if (!asked) co_return asked;
            emit(msg);
            room.release();
            const auto send_ok = co_await producer.send(std::move(msg));
            if (!send_ok) {
                stop = true;
                co_return dstd::Result<void>{};
            }
        }
    }

    ParallelInflateMsg msg;
    Bytes& piece = *buf;
    if (cut) {
        std::size_t keep = piece.size();
        while (keep > 0 && piece[keep - 1] != '\n') --keep;
        msg.truncated = true;
        if (keep == 0) {
            msg.drop_tail = std::exchange(since_newline, 0);
            if (unrecorded <= msg.drop_tail) {
                co_await producer.send(std::move(msg));
                stop = true;
                co_return dstd::Result<void>{};
            }
        }
        piece.resize(keep);
        in_bytes = file_size - c_off;
    } else {
        in_bytes = gz.total_in();
        in.pos = in.data.size() - gz.avail_in();
    }
    {
        memory::Reservation room;
        auto asked = co_await producer.ask(room, emit_bytes());
        if (!asked) co_return asked;
        emit(msg);
    }
    buffers.give(std::move(buf));
    msg.member_ended = true;
    msg.has_open_line = since_newline > 0;
    msg.member_c_end = co_await following_member_start(
        fd, in, file_size, candidates, range_c_end, c_off + in_bytes);
    const auto send_ok = co_await producer.send(std::move(msg));
    if (!send_ok) stop = true;
    co_return dstd::Result<void>{};
}

// The first byte that is not zero from `from` on, or `to`. Zeros between
// members are padding, or what a parallel writer has not written yet.
static dftracer::utils::coro::CoroTask<dstd::Result<std::uint64_t>> skip_zeros(
    int fd, dstd::PathView path, std::uint64_t from, std::uint64_t to) {
    constexpr std::size_t BLOCK = std::size_t{64} << 10;
    Bytes block;
    std::uint64_t at = from;
    while (at < to) {
        block.resize(
            static_cast<std::size_t>(std::min<std::uint64_t>(BLOCK, to - at)));
        const ssize_t n = co_await dftracer::utils::runtime::io::pread(
            fd, block.data(), block.size(), at);
        if (n <= 0) co_return read_failure(path, n);
        const std::size_t zeros =
            fileio::compress::leading_zeros(dstd::Span<const std::uint8_t>(
                block.data(), static_cast<std::size_t>(n)));
        at += zeros;
        if (zeros != static_cast<std::size_t>(n)) break;
    }
    co_return at;
}

// Looks for the first gzip header that starts in [from, limit) and leaves `in`
// positioned at it with the bytes read, so the decode that follows does not
// read them again. Nullopt when there is none.
static dftracer::utils::coro::CoroTask<
    dstd::Result<dstd::Optional<std::uint64_t>>>
find_range_start(int fd, dstd::PathView path, std::uint64_t file_size,
                 std::uint64_t from, std::uint64_t limit, ReadBuf& in) {
    constexpr std::size_t SEARCH_WINDOW = std::size_t{1} << 20;
    constexpr std::size_t HEADER_BYTES = 10;
    in.data.clear();
    in.off = from;
    in.pos = 0;
    const std::uint64_t target_end = std::min(file_size, limit + 9);
    std::uint64_t at = from;
    while (at < limit && at + HEADER_BYTES <= file_size) {
        in.seek(at);
        if (in.avail() < HEADER_BYTES) {
            const std::uint64_t have = in.end_off();
            if (have >= target_end) break;
            const auto got = co_await read_more(
                fd, path, in, file_size,
                static_cast<std::size_t>(
                    std::min<std::uint64_t>(SEARCH_WINDOW, target_end - have)));
            if (!got) co_return got.error();
            continue;
        }
        const unsigned char* base = in.cur();
        const std::uint64_t last =
            std::min<std::uint64_t>(limit, at + in.avail() - 9);
        const unsigned char* p = base;
        const unsigned char* stop = base + (last - at);
        while (p < stop) {
            p = static_cast<const unsigned char*>(
                std::memchr(p, 0x1F, static_cast<std::size_t>(stop - p)));
            if (!p) break;
            if (gzip_header_looks_valid(p)) {
                const std::uint64_t start =
                    at + static_cast<std::uint64_t>(p - base);
                in.seek(start);
                co_return dstd::Optional<std::uint64_t>(start);
            }
            ++p;
        }
        at = last;
    }
    co_return dstd::Optional<std::uint64_t>{};
}

// Each worker owns a member-aligned compressed range and decodes its members
// one at a time with libdeflate, emitting one message per member. strip and
// extend handle lines that straddle a slice boundary in the distributed
// (member_begin > 0) case; single-process workers use neither and rely on the
// dispatcher accumulator to reassemble lines across worker boundaries.
//
// Without `candidates` the range starts at `range_c_start`, and with
// `search_to` set the worker first looks for the first header in
// [range_c_start, search_to) and reports where it is in a range_start message;
// when there is none it ends the range with no message. Bytes that are neither
// members nor zeros between them are an error, which the caller sends.
static dftracer::utils::coro::CoroTask<dstd::Result<void>> read_range(
    int fd, dstd::PathView path, std::uint64_t file_size,
    std::uint64_t range_c_start, std::uint64_t range_c_end,
    std::uint64_t search_to, std::uint64_t ckpt_size,
    const dstd::Span<const GzipMember>* candidates, bool strip_leading_partial,
    bool extend_to_newline_past_end, bool ship_bytes, InflateBuffers& buffers,
    std::atomic<std::uint64_t>* member_hint, Outbox& producer) {
    fileio::compress::GzipMemberDecompressor dec;
    if (!dec.valid())
        co_return common::make_error<"cannot start a gzip decoder for {}">(
            common::ErrorCode::Compression, path);

    InflateBuffer buf = buffers.take();
    ReadBuf in(producer);
    std::uint64_t c_off = range_c_start;
    bool first = true;
    // Past a range end only a member that began before it is read to its end.
    const std::uint64_t read_limit =
        candidates != nullptr ? file_size : range_c_end;

    if (search_to > 0) {
        const auto start = co_await find_range_start(
            fd, path, file_size, range_c_start, search_to, in);
        if (!start) co_return start.error();
        if (!*start) co_return dstd::Result<void>{};
        c_off = **start;
        ParallelInflateMsg msg;
        msg.range_start = true;
        msg.member_c_end = c_off;
        const bool send_ok = co_await producer.send(std::move(msg));
        if (!send_ok) co_return dstd::Result<void>{};
    }

    auto note_member = [&](std::uint64_t compressed) {
        if (member_hint == nullptr) return;
        std::uint64_t seen = member_hint->load(std::memory_order_relaxed);
        while (seen < compressed &&
               !member_hint->compare_exchange_weak(seen, compressed,
                                                   std::memory_order_relaxed)) {
        }
    };

    while (c_off < range_c_end) {
        const GzipMember* known = nullptr;
        std::uint64_t span = 0;
        if (candidates != nullptr) {
            const auto next =
                std::upper_bound(candidates->begin(), candidates->end(), c_off,
                                 [](std::uint64_t v, const GzipMember& m) {
                                     return v < m.c_offset;
                                 });
            span = (next != candidates->end()
                        ? std::min(next->c_offset, range_c_end)
                        : range_c_end) -
                   c_off;
            known = next != candidates->begin() && next != candidates->end() &&
                            std::prev(next)->c_offset == c_off
                        ? &*std::prev(next)
                        : nullptr;
        }
        // A member larger than a piece is streamed. The header scan gives its
        // size (ISIZE) when the trailer can be trusted. Otherwise the decode
        // below stops at the bound and the member is streamed from its start.
        const std::size_t bound =
            std::min(static_cast<std::size_t>(
                         std::max<std::uint64_t>(ckpt_size, RESTART_WINDOW)),
                     WHOLE_MEMBER_BYTES);
        const bool size_known =
            known != nullptr &&
            known->isize <= known->c_size * fileio::compress::MAX_DEFLATE_RATIO;
        bool stream_it =
            candidates != nullptr &&
            (span >= ckpt_size / 8 || (size_known && known->isize > bound));
        std::size_t out_size = 0;
        bool truncated = false;
        Bytes& out = *buf;
        dstd::Optional<std::uint64_t> in_bytes;
        if (!stream_it) {
            // A buffer shorter than the member's ISIZE would make the decode
            // start over. The last member has no ISIZE to trust, since a cut
            // can end it anywhere.
            if (size_known && out.size() <= known->isize) {
                const std::size_t size = std::size_t{known->isize} + 1;
                auto grown = co_await producer.grow(out, size);
                if (!grown) co_return grown;
                out.resize(size);
            }
            const auto decoded = co_await decode_member_at(
                fd, path, c_off, file_size, read_limit, dec, out, in, out_size,
                truncated, bound, STREAM_INPUT_BYTES);
            if (!decoded) co_return decoded.error();
            in_bytes = *decoded;
            stream_it = !in_bytes;
        }
        if (stream_it) {
            std::uint64_t consumed = 0;
            bool stop = false;
            const auto streamed = co_await stream_member(
                fd, path, c_off, file_size, read_limit, ckpt_size, candidates,
                range_c_end, strip_leading_partial && first, ship_bytes,
                buffers, producer, in, consumed, stop);
            if (!streamed) {
                const auto data =
                    co_await skip_zeros(fd, path, c_off, range_c_end);
                if (!data) co_return data.error();
                if (*data == c_off) co_return streamed.error();
                DFTRACER_UTILS_LOG_WARN(
                    "Indexer: {} has {} zero bytes at byte {}, which no writer "
                    "has filled yet or which are padding.",
                    path, static_cast<unsigned long long>(*data - c_off),
                    static_cast<unsigned long long>(c_off));
                c_off = *data;
                if (c_off >= range_c_end) break;
                ParallelInflateMsg msg;
                msg.range_start = true;
                msg.member_c_end = c_off;
                const bool send_ok = co_await producer.send(std::move(msg));
                if (!send_ok) co_return dstd::Result<void>{};
                continue;
            }
            if (stop) co_return dstd::Result<void>{};
            first = false;
            note_member(consumed);
            c_off = co_await following_member_start(
                fd, in, file_size, candidates, range_c_end, c_off + consumed);
            continue;
        }
        if (truncated && out_size == 0) {
            ParallelInflateMsg msg;
            msg.truncated = true;
            co_await producer.send(std::move(msg));
            co_return dstd::Result<void>{};
        }

        std::size_t emit_start = 0;
        // The first member of a mid-file slice opens mid-line (the tail of a
        // line that began in the previous slice); drop up to its first \n so
        // the dispatcher sees a clean start.
        if (strip_leading_partial && first) {
            emit_start = out_size;
            for (std::size_t i = 0; i < out_size; ++i) {
                if (out[i] == '\n') {
                    emit_start = i + 1;
                    break;
                }
            }
        }
        first = false;

        const std::size_t emit_size = out_size - emit_start;
        ParallelInflateMsg msg;
        msg.lines = count_newlines(out.data() + emit_start, emit_size);
        msg.data_size = emit_size;
        msg.member_ended = true;
        msg.has_open_line = out_size > 0 && out[out_size - 1] != '\n';
        if (ship_bytes) {
            out.resize(out_size);
            memory::Reservation room;
            auto asked = co_await producer.ask(
                room, is_copied(out, emit_size) ? emit_size : 0);
            if (!asked) co_return asked;
            msg.data = take_text(buf, emit_start, buffers);
        }
        note_member(*in_bytes);
        msg.member_c_end = co_await following_member_start(
            fd, in, file_size, candidates, range_c_end, c_off + *in_bytes);
        msg.truncated = truncated;
        c_off = msg.member_c_end;
        const auto send_ok = co_await producer.send(std::move(msg));
        if (!send_ok) co_return dstd::Result<void>{};
    }

    // Non-last slice: capture the line straddling this slice's end by decoding
    // the next slice's first member and emitting up to and including its first
    // \n. No member record for it (member_ended stays false).
    Bytes& out = *buf;
    if (extend_to_newline_past_end && range_c_end < file_size) {
        std::size_t out_size = 0;
        bool truncated = false;
        const auto decoded = co_await decode_member_at(
            fd, path, range_c_end, file_size, file_size, dec, out, in, out_size,
            truncated, std::numeric_limits<std::size_t>::max(),
            std::numeric_limits<std::size_t>::max());
        if (!decoded) co_return decoded.error();
        if (!*decoded)
            co_return damaged_error(path, range_c_end,
                                    "the data is not valid in the gzip member");
        std::size_t take = out_size;
        for (std::size_t i = 0; i < out_size; ++i) {
            if (out[i] == '\n') {
                take = i + 1;
                break;
            }
        }
        ParallelInflateMsg msg;
        msg.lines = count_newlines(out.data(), take);
        msg.data_size = take;
        memory::Reservation room;
        auto asked = co_await producer.ask(room, ship_bytes ? take : 0);
        if (!asked) co_return asked;
        if (ship_bytes) msg.data = copy_text(out.data(), take);
        room.release();
        msg.member_ended = false;
        co_await producer.send(std::move(msg));
    }
    buffers.give(std::move(buf));
    co_return dstd::Result<void>{};
}

// Reads a range and ends its channel, after the error when there is one: only
// the dispatcher knows if the range started at a real member.
static dftracer::utils::coro::CoroTask<void> parallel_worker(
    int fd, dstd::PathView path, std::uint64_t file_size,
    std::uint64_t range_c_start, std::uint64_t range_c_end,
    std::uint64_t search_to, std::uint64_t ckpt_size,
    const dstd::Span<const GzipMember>* candidates, bool strip_leading_partial,
    bool extend_to_newline_past_end, bool ship_bytes, InflateBuffers& buffers,
    std::atomic<std::uint64_t>* member_hint, Outbox producer) {
    auto guard = producer.guard();
    const auto done = co_await read_range(
        fd, path, file_size, range_c_start, range_c_end, search_to, ckpt_size,
        candidates, strip_leading_partial, extend_to_newline_past_end,
        ship_bytes, buffers, member_hint, producer);
    if (done) co_return;
    ParallelInflateMsg msg;
    msg.failure = done.error();
    co_await producer.send(std::move(msg));
}

// A run of consecutive candidates that one worker inflates. `messages` is
// its member count, so a worker ahead of the dispatcher does not block on
// a range of small members.
struct InflateRange {
    std::uint64_t c_start = 0;
    std::uint64_t c_end = 0;
    std::size_t messages = 0;
};

// Ranges of about `target` uncompressed bytes, by ISIZE. A member counts at
// least its compressed size, so a garbage ISIZE or a member above 4 GiB still
// ends its range.
static dstd::Vector<InflateRange> plan_ranges(
    dstd::Span<const GzipMember> members, std::uint64_t slice_c_end,
    std::uint64_t target) {
    dstd::Vector<InflateRange> ranges;
    std::uint64_t acc = 0;
    for (const GzipMember& m : members) {
        if (ranges.empty() || acc >= target) {
            if (!ranges.empty()) ranges.back().c_end = m.c_offset;
            ranges.push_back({m.c_offset, 0, 0});
            acc = 0;
        }
        acc += std::max<std::uint64_t>(m.isize, m.c_size);
        ++ranges.back().messages;
    }
    ranges.back().c_end = slice_c_end;
    return ranges;
}

// A range holds a few members' worth of compressed bytes. A later range
// looks for its first header in its own bytes; what it passes over is the end
// of a member that the range before reads too. While no member is known it
// looks a quarter of a range in, and when the members are longer than a range
// only a short way (a member then hides the headers of the ranges inside it,
// and the dispatcher inflates the rest of those ranges after the member).
constexpr std::uint64_t RANGE_CKPT_DIVISOR = 2;
constexpr std::uint64_t MIN_RANGE_BYTES = std::uint64_t{64} << 10;
constexpr std::uint64_t PROBE_RANGE_DIVISOR = 64;
constexpr std::uint64_t MIN_PROBE_BYTES = std::uint64_t{4} << 10;
// A range's budget counts whole buffers, and a member fills at least a half of
// one, so this is twice the text that keeps a worker ahead of the dispatcher.
constexpr std::uint64_t BYTE_CAP_CKPT_DIVISOR = 2;
constexpr std::uint64_t MIN_BYTE_CAP = std::uint64_t{8} << 20;

static std::uint64_t lazy_range_bytes(std::uint64_t ckpt_size) {
    const auto set = common::Env::get<std::uint64_t>(
        common::constants::indexer::INDEX_RANGE_BYTES_ENV);
    if (set && *set > 0) return std::max(*set, MIN_RANGE_BYTES);
    return std::max(ckpt_size / RANGE_CKPT_DIVISOR,
                    common::constants::indexer::INDEX_RANGE_MIN_BYTES);
}

// A message without bytes is small, so a worker may run far ahead of the
// dispatcher when nothing reads the text.
constexpr std::size_t UNSHIPPED_MESSAGES = 1024;

struct RangeSlot {
    dstd::SharedPtr<ParallelChan> chan;
    dstd::SharedPtr<dftracer::utils::coro::AsyncSemaphore> budget;
    dstd::Optional<dftracer::utils::coro::ChannelProducer<ParallelInflateMsg>>
        producer;
    dstd::SharedPtr<dftracer::utils::coro::AsyncSemaphore> answers;
};

// How the bytes [c_begin, c_end) of a file are cut into the ranges that the
// workers take.
struct InflateCut {
    std::uint64_t c_begin = 0;
    std::uint64_t c_end = 0;
    // Ranges of this many compressed bytes, cut without a look at the file:
    // each worker finds its first header.
    std::uint64_t range_bytes = 0;
    // The headers the ranges start at when the caller knows them, and the
    // ranges. The caller keeps the members.
    dstd::Span<const GzipMember> members;
    dstd::Vector<InflateRange> ranges;

    bool lazy() const noexcept { return members.empty(); }
    std::size_t count() const noexcept {
        if (!lazy()) return ranges.size();
        const std::uint64_t bytes = c_end - c_begin;
        const std::uint64_t more = bytes % range_bytes != 0 ? 1 : 0;
        return static_cast<std::size_t>(
            std::max<std::uint64_t>(bytes / range_bytes + more, 1));
    }
    InflateRange range(std::size_t r) const {
        if (!lazy()) return ranges[r];
        const std::uint64_t at = c_begin + r * range_bytes;
        return {at, std::min(at + range_bytes, c_end), 0};
    }
};

// Workers take ranges in order, each after a window permit; the dispatcher
// returns the permit when it has consumed the range. So at most `ring.size()`
// ranges are inflated and not consumed, and the range the dispatcher waits on
// always has a worker.
struct InflatePlan {
    // Two ranges past the workers' keep them busy while the dispatcher
    // consumes the oldest; each range in the window holds its plaintext.
    InflatePlan(const InflateCut& made, std::size_t workers)
        : InflatePlan(made, workers, std::min(workers + 2, made.count())) {}

    int fd = -1;
    dstd::PathView path;
    std::uint64_t file_size = 0;
    std::uint64_t ckpt_size = 0;
    bool ship_bytes = false;
    trace::index::FileCharge* charge = nullptr;
    bool strip_first = false;
    bool extend_last = false;
    const InflateCut& cut;
    const bool lazy;
    // What the buffers of one range that the dispatcher has not consumed hold,
    // at most (a message above it goes alone).
    std::uint64_t byte_cap = 0;
    // Compressed size of the longest member a worker finished, for how far a
    // later range looks for its first header.
    std::atomic<std::uint64_t> member_hint{0};
    dftracer::utils::coro::AsyncSemaphore permits;
    dstd::Vector<RangeSlot> ring;
    InflateBuffers buffers;
    std::atomic<std::size_t> next{0};
    // The range the dispatcher reads.
    std::atomic<std::size_t> turn{0};

    const dstd::Span<const GzipMember>* candidates() const {
        return lazy ? nullptr : &cut.members;
    }
    // Whether the worker of range `r` looks for the header it starts at. The
    // first range starts at its first byte, whatever is there.
    bool finds_start(std::size_t r) const { return lazy && r != 0; }
    // How far into range `r` its worker looks for a first header. The bytes a
    // later range passes over before it finds one are the end of a member that
    // the range before reads too, so a range looks only a short way when the
    // members are longer than a range (it would pass over a whole range of
    // one), and a quarter of a range until a member is known.
    std::uint64_t search_to(std::size_t r) const {
        if (!finds_start(r)) return 0;
        const std::uint64_t range_bytes = cut.range_bytes;
        const InflateRange range = cut.range(r);
        const std::uint64_t hint = member_hint.load(std::memory_order_relaxed);
        std::uint64_t reach = range_bytes / 4;
        if (hint > 0)
            reach = hint <= range_bytes
                        ? range_bytes
                        : std::max(range_bytes / PROBE_RANGE_DIVISOR,
                                   MIN_PROBE_BYTES);
        return std::min(range.c_start + reach, range.c_end);
    }
    dstd::SharedPtr<dftracer::utils::coro::AsyncSemaphore> make_budget() const {
        if (!lazy || !ship_bytes) return nullptr;
        return dstd::make_shared<dftracer::utils::coro::AsyncSemaphore>(
            byte_cap);
    }
    // One permit that the dispatcher holds: a semaphore clamps what it gives
    // and takes to its capacity, so one of 0 makes no one wait.
    static dstd::SharedPtr<dftracer::utils::coro::AsyncSemaphore>
    make_answers() {
        auto answers =
            dstd::make_shared<dftracer::utils::coro::AsyncSemaphore>(1);
        answers->try_acquire(1);
        return answers;
    }
    dstd::SharedPtr<ParallelChan> channel(std::size_t r) const {
        return dftracer::utils::coro::make_channel<ParallelInflateMsg>(
            ship_bytes && !lazy ? cut.range(r).messages + 1
                                : UNSHIPPED_MESSAGES);
    }
    void open(std::size_t r) {
        RangeSlot& slot = ring[r % ring.size()];
        slot.chan = channel(r);
        slot.budget = make_budget();
        slot.producer.emplace(slot.chan->producer());
        slot.answers = make_answers();
    }
    bool extend(std::size_t r) const {
        return extend_last && r + 1 == cut.count();
    }
    // Ends every worker when the dispatcher stops early: a send to a closed
    // channel fails, and a worker woken by the permits finds no range left.
    void abandon(ParallelChan* redo,
                 dftracer::utils::coro::AsyncSemaphore* redo_budget,
                 dftracer::utils::coro::AsyncSemaphore* redo_answers) {
        next.store(cut.count());
        turn.store(NO_RANGE, std::memory_order_release);
        for (RangeSlot& slot : ring) {
            if (slot.chan) slot.chan->close();
            if (slot.budget) slot.budget->release(byte_cap);
            if (slot.answers) slot.answers->release(1);
        }
        if (redo) redo->close();
        if (redo_answers) redo_answers->release(1);
        if (redo_budget) redo_budget->release(byte_cap);
        permits.release(ring.size());
    }

   private:
    InflatePlan(const InflateCut& made, std::size_t workers, std::size_t window)
        : cut(made),
          lazy(made.lazy()),
          permits(window),
          ring(window),
          buffers(window + workers) {}
};

static dftracer::utils::coro::CoroTask<void> range_worker(InflatePlan* plan) {
    while (true) {
        co_await plan->permits.acquire(1);
        const std::size_t r = plan->next.fetch_add(1);
        if (r >= plan->cut.count()) {
            plan->permits.release(1);
            co_return;
        }
        RangeSlot& slot = plan->ring[r % plan->ring.size()];
        Outbox outbox{std::move(*slot.producer),
                      slot.budget,
                      plan->byte_cap,
                      r,
                      &plan->turn,
                      slot.answers,
                      plan->charge};
        slot.producer.reset();
        const InflateRange range = plan->cut.range(r);
        co_await parallel_worker(
            plan->fd, plan->path, plan->file_size, range.c_start, range.c_end,
            plan->search_to(r), plan->ckpt_size, plan->candidates(),
            plan->strip_first && r == 0, plan->extend(r), plan->ship_bytes,
            plan->buffers, &plan->member_hint, std::move(outbox));
    }
}

// The records and restart windows of a file, in order, as its members end.
class MemberLog {
   public:
    MemberLog(GzipBuildArtifacts& out, const MemberSink& sink)
        : out_(&out), sink_(sink) {}
    MemberLog(const MemberLog&) = delete;
    MemberLog& operator=(const MemberLog&) = delete;

    trace::index::FileCharge* charge() const { return sink_.charge; }

    // Adds a record, and the window of a Restart one. `member_ended` closes the
    // member the record is in.
    coro::CoroTask<dstd::Result<void>> add(const GzipMemberRecord& record,
                                           dstd::StringView window,
                                           bool member_ended) {
        const bool restart = record.kind == GzipRecordKind::Restart;
        trace::index::FileCharge::Allowance room;
        if (const std::uint64_t bytes = growth(restart, window.size());
            bytes != 0 && sink_.charge != nullptr) {
            if (auto open = sink_.charge->open(bytes)) {
                room = std::move(*open);
            } else {
                auto made = co_await make_room(restart, window.size());
                if (!made) co_return made.error();
                room = std::move(*made);
            }
        }
        memory::Reservation asked;
        const auto past = [&] {
            const std::uint64_t bytes = growth(restart, window.size());
            return sink_.charge ? sink_.charge->past_ticket(bytes, room.bytes())
                                : bytes;
        };
        if (!admit_step(sink_.charge, asked, past, STEP)) {
            // Another unit can need the token that the allowance holds.
            room.end();
            auto wrote = co_await write_finished();
            if (!wrote) co_return wrote;
            auto waiting = wait_step(asked, past(), STEP);
            auto waited = co_await std::move(waiting);
            if (!waited) co_return waited;
        }
        dstd::Optional<memory::detail::Scope> kept;
        if (sink_.pool != nullptr) kept.emplace(*sink_.pool);
        auto& members = out_->members;
        auto& windows = out_->restart_windows;
        reserve_next(members);
        members.push_back(record);
        if (restart) {
            reserve_next(windows);
            windows.emplace_back(record.member_idx, dstd::String(window));
        }
        // A later message takes back at most the text after the last newline
        // of the member it is in.
        if (member_ended)
            finished_ = members.size();
        else if (record.last_line_num >= record.first_line_num)
            finished_ = members.size() - 1;
        co_return dstd::Result<void>{};
    }

    void note_hole() { out_->has_hole = true; }

    // Takes the last `left` bytes of text back from the records, and returns
    // what they did not hold. Lowers `member_idx` by the records that go.
    std::uint64_t take_back(std::uint64_t left, std::uint64_t& member_idx) {
        auto& members = out_->members;
        while (left > 0 && !members.empty()) {
            auto& last = members.back();
            const std::uint64_t cut = std::min(left, last.uc_size);
            last.uc_size -= cut;
            left -= cut;
            if (last.uc_size != 0) continue;
            if (last.kind == GzipRecordKind::Restart)
                std::erase_if(out_->restart_windows, [&](const auto& w) {
                    return w.first == last.member_idx;
                });
            members.pop_back();
            --member_idx;
        }
        finished_ = std::min(finished_, members.size());
        return left;
    }

   private:
    static constexpr std::size_t FIRST_RECORDS = 16;
    static constexpr dstd::StringView STEP = "the member records of a file";

    // The capacity one more item grows a full vector to, 0 while it has room.
    static std::size_t next_capacity(std::size_t size, std::size_t capacity) {
        return size < capacity ? 0 : std::max(FIRST_RECORDS, 2 * capacity);
    }
    template <class T>
    static void reserve_next(dstd::Vector<T>& items) {
        const std::size_t grown = next_capacity(items.size(), items.capacity());
        if (grown == 0) return;
#if DFTRACER_UTILS_TEST_PROBES
        if (auto* probe = g_records_grow_probe.load(std::memory_order_relaxed))
            probe(grown * sizeof(T));
#endif
        items.reserve(grown);
    }

    // What the next record allocates.
    std::uint64_t growth(bool restart, std::size_t window) const {
        const auto& members = out_->members;
        const auto& windows = out_->restart_windows;
        std::uint64_t bytes =
            next_capacity(members.size(), members.capacity()) *
            sizeof(GzipMemberRecord);
        if (restart)
            bytes +=
                window + next_capacity(windows.size(), windows.capacity()) *
                             sizeof(windows[0]);
        return bytes;
    }

    // The records found no room: the finished ones go first, then what the
    // rest of the file can release.
    coro::CoroTask<dstd::Result<trace::index::FileCharge::Allowance>> make_room(
        bool restart, std::size_t window) {
        auto wrote = co_await write_finished();
        if (!wrote) co_return wrote.error();
        const std::uint64_t bytes = growth(restart, window);
        co_return co_await trace::index::unit_room(sink_.charge, bytes, STEP,
                                                   nullptr);
    }

    coro::CoroTask<dstd::Result<void>> write_finished() {
        auto& members = out_->members;
        auto& windows = out_->restart_windows;
        if (finished_ == 0) co_return dstd::Result<void>{};
#if DFTRACER_UTILS_TEST_PROBES
        g_member_flushes.fetch_add(1, std::memory_order_relaxed);
#endif
        const std::uint64_t next = members[finished_ - 1].member_idx + 1;
        std::size_t windows_done = 0;
        while (windows_done < windows.size() &&
               windows[windows_done].first < next)
            ++windows_done;
        if (sink_.build != nullptr) {
            auto held = co_await trace::index::claim(*sink_.build);
            for (std::size_t i = 0; i < finished_; ++i) {
                GzipMemberRecord record = members[i];
                record.uc_offset += sink_.uc_base;
                record.first_line_num += sink_.line_base;
                record.last_line_num += sink_.line_base;
                trace::index::put_gzip_member(held->build(), record);
                if (auto* due = trace::index::due_claim(held.get())) {
                    auto staged = co_await due->stage();
                    if (!staged) co_return staged;
                }
            }
            for (std::size_t i = 0; i < windows_done; ++i) {
                trace::index::put_restart_window(
                    held->build(), windows[i].first, windows[i].second);
                dstd::String().swap(windows[i].second);
                if (auto* due = trace::index::due_claim(held.get())) {
                    auto staged = co_await due->stage();
                    if (!staged) co_return staged;
                }
            }
            auto staged = co_await held->stage();
            if (!staged) co_return staged;
        }
        auto& written = out_->written;
        for (std::size_t i = 0; i < finished_; ++i)
            out_->has_mid_line_chunk |= members[i].opens_mid_line;
        written.records += finished_;
        written.next_member_idx = next;
        dstd::Optional<memory::detail::Scope> kept;
        if (sink_.pool != nullptr) kept.emplace(*sink_.pool);
        drop_first(members, finished_);
        drop_first(windows, windows_done);
        finished_ = 0;
        co_return dstd::Result<void>{};
    }

    // Drops the first `n` items and the capacity they took.
    template <class T>
    static void drop_first(dstd::Vector<T>& items, std::size_t n) {
        dstd::Vector<T> rest(
            std::make_move_iterator(items.begin() +
                                    static_cast<std::ptrdiff_t>(n)),
            std::make_move_iterator(items.end()));
        items.swap(rest);
    }

    GzipBuildArtifacts* out_;
    MemberSink sink_;
    // The first records no later message changes.
    std::size_t finished_ = 0;
};

static dftracer::utils::coro::CoroTask<dstd::Result<bool>> parallel_dispatcher(
    coro::Scope* scope, InflatePlan* plan, std::uint64_t member_idx_base,
    std::uint64_t& total_lines, std::uint64_t& total_uc_size, MemberLog& log,
    const CheckpointIndexer::VisitorList& visitors, bool& truncated,
    std::uint64_t& recovered_bytes, bool& has_open_line) {
    const bool has_visitors = !visitors.empty();
    std::uint64_t global_uc = 0;

    std::uint64_t member_idx = member_idx_base;
    std::uint64_t member_c_start = plan->cut.range(0).c_start;
    std::uint64_t member_uc_start = 0;
    std::uint64_t member_first_line = total_lines + 1;
    GzipRecordKind piece_kind = GzipRecordKind::Member;
    std::uint8_t piece_bits = 0;
    bool piece_opens_mid_line = false;
    dstd::String piece_window;
    std::uint64_t member_text_start = 0;
    std::uint64_t recorded_end = member_c_start;

    std::uint64_t total_chunks_received = 0;
    // The record that holds the end of an open line.
    std::uint64_t open_line_member = 0;
    bool has_dropped_tail = false;

    auto process_msg = [&](ParallelInflateMsg& msg)
        -> dftracer::utils::coro::CoroTask<dstd::Result<void>> {
        if (msg.failure) co_return *msg.failure;
        if (msg.range_start) {
            // Zeros that are in no member lie before this header.
            member_c_start = msg.member_c_end;
            piece_kind = GzipRecordKind::Member;
            piece_bits = 0;
            piece_window.clear();
            member_text_start = global_uc;
            co_return dstd::Result<void>{};
        }
        const std::size_t data_size = static_cast<std::size_t>(msg.data_size);
        ++total_chunks_received;
        if (msg.drop_tail > 0) {
            has_dropped_tail = true;
            // The partial line is first in the text no record holds yet.
            std::uint64_t left = msg.drop_tail;
            const std::uint64_t pending =
                std::min(left, global_uc - member_uc_start);
            global_uc -= pending;
            left -= pending;
            global_uc -= left - log.take_back(left, member_idx);
            member_uc_start = std::min(member_uc_start, global_uc);
        }

        if (has_visitors && data_size > 0) {
            const dstd::StringView data(
                reinterpret_cast<const char*>(msg.data->data()), data_size);
            for (auto& v : visitors) {
                auto seen = co_await v.get().on_chunk(data, member_idx);
                if (!seen) co_return seen;
            }
        }

        global_uc += data_size;
        total_lines += msg.lines;
        if (msg.truncated) {
            truncated = true;
            // The cut member runs to the end of the file, with a record or not.
            if (!msg.member_ended) member_c_start = plan->file_size;
            recovered_bytes += global_uc > member_text_start
                                   ? global_uc - member_text_start
                                   : 0;
        }

        // An empty member leaves the line before it as it is.
        if (msg.member_ended && global_uc > member_text_start) {
            has_open_line = msg.has_open_line;
            open_line_member = member_idx;
        }
        if (msg.member_ended || msg.restart) {
            GzipRecordKind kind = piece_kind;
            if (msg.restart && kind == GzipRecordKind::Member)
                kind = GzipRecordKind::Head;
            const GzipMemberRecord record{
                .member_idx = member_idx,
                .c_offset = member_c_start,
                .c_size = msg.member_c_end - member_c_start,
                .uc_offset = member_uc_start,
                .uc_size = global_uc - member_uc_start,
                .first_line_num = member_first_line,
                .last_line_num = total_lines,
                .kind = kind,
                .bits = piece_bits,
                .opens_mid_line = piece_opens_mid_line,
            };
            if (record.c_offset != recorded_end) log.note_hole();
            recorded_end = msg.member_c_end;
            auto added =
                co_await log.add(record, piece_window, msg.member_ended);
            if (!added) co_return added;
            piece_opens_mid_line =
                msg.restart ? msg.window.empty() || msg.window.back() != '\n'
                            : has_open_line;
            if (msg.restart) {
                piece_kind = GzipRecordKind::Restart;
                piece_bits = msg.bits;
                piece_window = std::move(msg.window);
            } else {
                piece_kind = GzipRecordKind::Member;
                piece_bits = 0;
            }
            member_c_start = msg.member_c_end;
            member_uc_start = global_uc;
            if (msg.member_ended) member_text_start = global_uc;
            member_first_line = total_lines + 1;

            if (has_visitors) {
                for (auto& v : visitors) {
                    auto seen = co_await v.get().on_checkpoint(member_idx);
                    if (!seen) co_return seen;
                }
            }
            ++member_idx;
        }

        co_return dstd::Result<void>{};
    };

    auto drain_visitors =
        [&]() -> dftracer::utils::coro::CoroTask<dstd::Result<void>> {
        for (auto& v : visitors) {
            if (v.get().wants_drain()) {
                auto drained = co_await v.get().drain_pending();
                if (!drained) co_return drained;
            }
        }
        co_return dstd::Result<void>{};
    };

    using Budget = dftracer::utils::coro::AsyncSemaphore;
    // The next message of a range, after an answer to each that found no room.
    auto receive = [&](ParallelChan& chan)
        -> dftracer::utils::coro::CoroTask<dstd::Optional<ParallelInflateMsg>> {
        for (;;) {
            auto msg = co_await chan.receive();
            if (!msg || !msg->starved) co_return msg;
            plan->buffers.trim();
            for (auto& v : visitors) {
                // The next call of the visitor gives its error.
                auto drained = co_await v.get().drain_pending();
                std::move(drained).discard();
            }
            msg->starved->release(1);
        }
    };
    auto consume = [&](ParallelChan& chan, Budget* budget)
        -> dftracer::utils::coro::CoroTask<dstd::Result<void>> {
        for (;;) {
            auto msg_opt = co_await receive(chan);
            if (!msg_opt) break;
            const std::uint64_t charge =
                budget ? message_charge(*msg_opt, plan->byte_cap) : 0;
            auto processed = co_await process_msg(*msg_opt);
            if (!processed) co_return processed;
            plan->buffers.give(std::move(msg_opt->data));
            if (charge > 0) budget->release(charge);
            auto drained = co_await drain_visitors();
            if (!drained) co_return drained;
        }
        co_return dstd::Result<void>{};
    };
    auto discard =
        [&](ParallelChan& chan,
            Budget* budget) -> dftracer::utils::coro::CoroTask<void> {
        while (true) {
            auto msg_opt = co_await receive(chan);
            if (!msg_opt) co_return;
            const std::uint64_t charge =
                budget ? message_charge(*msg_opt, plan->byte_cap) : 0;
            plan->buffers.give(std::move(msg_opt->data));
            if (charge > 0) budget->release(charge);
        }
    };

    dstd::SharedPtr<ParallelChan> redo;
    dstd::SharedPtr<Budget> redo_budget;
    dstd::SharedPtr<dftracer::utils::coro::AsyncSemaphore> redo_answers;
    // Inflates the rest of range `r` from `start`, the end of the member
    // before, when the range's own start was not that.
    auto redo_range = [&](std::size_t r, std::uint64_t start)
        -> dftracer::utils::coro::CoroTask<dstd::Result<void>> {
        redo = plan->channel(r);
        redo_budget = plan->make_budget();
        redo_answers = plan->make_answers();
        scope->spawn_future([plan, r, start,
                             outbox =
                                 Outbox{redo->producer(), redo_budget,
                                        plan->byte_cap, r, &plan->turn,
                                        redo_answers, plan->charge}]() mutable {
            const InflateRange rg = plan->cut.range(r);
            return parallel_worker(plan->fd, plan->path, plan->file_size, start,
                                   rg.c_end, 0, plan->ckpt_size,
                                   plan->candidates(), false, plan->extend(r),
                                   plan->ship_bytes, plan->buffers,
                                   &plan->member_hint, std::move(outbox));
        });
        auto consumed = co_await consume(*redo, redo_budget.get());
        if (!consumed) co_return consumed;
        redo.reset();
        redo_budget.reset();
        redo_answers.reset();
        co_return dstd::Result<void>{};
    };
    auto run_ranges =
        [&]() -> dftracer::utils::coro::CoroTask<dstd::Result<void>> {
        const std::size_t ranges = plan->cut.count();
        for (std::size_t r = 0; r < ranges; ++r) {
            plan->turn.store(r, std::memory_order_release);
            const InflateRange range = plan->cut.range(r);
            RangeSlot& slot = plan->ring[r % plan->ring.size()];
            auto chan = slot.chan;
            auto budget = slot.budget;
            if (plan->finds_start(r)) {
                // The worker names its first header. When the member before
                // ended elsewhere, that header is false or follows bytes that
                // no member covers, so the range is inflated from that end.
                // Only zeros leave the end short of the range.
                auto first = co_await receive(*chan);
                const std::uint64_t from =
                    std::max(member_c_start, range.c_start);
                if (first.has_value() && first->range_start &&
                    first->member_c_end == from) {
                    member_c_start = from;
                    auto consumed = co_await consume(*chan, budget.get());
                    if (!consumed) co_return consumed;
                } else {
                    co_await discard(*chan, budget.get());
                    if (from < range.c_end) {
                        member_c_start = from;
                        auto redone = co_await redo_range(r, from);
                        if (!redone) co_return redone;
                    }
                }
            } else if (member_c_start > range.c_start) {
                // The member before runs past this range's start, so the start
                // is a false candidate: inflate the rest of the range from the
                // end of that member instead.
                co_await discard(*chan, budget.get());
                if (member_c_start < range.c_end) {
                    auto redone = co_await redo_range(r, member_c_start);
                    if (!redone) co_return redone;
                }
            } else {
                // A range after zeros starts at its own first member.
                member_c_start = range.c_start;
                auto consumed = co_await consume(*chan, budget.get());
                if (!consumed) co_return consumed;
            }
            if (r + plan->ring.size() < ranges)
                plan->open(r + plan->ring.size());
            plan->permits.release(1);
        }
        co_return dstd::Result<void>{};
    };
    auto ran = co_await run_ranges();
    if (!ran) {
        plan->abandon(redo.get(), redo_budget.get(), redo_answers.get());
        // Visitors finish their own tasks, which may hold their state.
        for (auto& v : visitors) {
            auto flushed = co_await v.get().flush();
            // The first error is the one returned below.
            if (!flushed)
                DFTRACER_UTILS_LOG_WARN(
                    "Indexer: a visitor flush failed after an earlier error: "
                    "{}",
                    flushed.error().format());
        }
        co_return ran.error();
    }

    if (has_visitors) {
        // Visitors take whole lines, so the last one of a file gets the newline
        // that it lacks. After a cut they hold text that the records do not.
        const bool closes_line =
            has_open_line && !has_dropped_tail && !plan->extend_last;
        for (auto& v : visitors) {
            if (closes_line) {
                auto seen = co_await v.get().on_chunk("\n", open_line_member);
                if (!seen) co_return seen.error();
            }
            auto flushed = co_await v.get().flush();
            if (!flushed) co_return flushed.error();
        }
    }
    if (!truncated && recorded_end != plan->cut.c_end) log.note_hole();
    if (truncated && piece_kind == GzipRecordKind::Member &&
        recorded_end < plan->file_size) {
        // The cut member can have no record that shows the zeros before it.
        unsigned char first = 0;
        const ssize_t got =
            co_await runtime::io::pread(plan->fd, &first, 1, recorded_end);
        if (got <= 0) co_return read_failure(plan->path, got);
        if (first == 0) log.note_hole();
    }
    total_uc_size = global_uc;
    co_return true;
}

static dftracer::utils::coro::CoroTask<dstd::Result<bool>>
process_chunks_parallel(int fd, dstd::PathView path, const InflateCut& cut,
                        std::uint64_t file_size, std::uint64_t ckpt_size,
                        std::size_t ways, std::uint64_t member_idx_base,
                        bool strip_slice_leading_partial,
                        std::uint64_t& total_lines,
                        std::uint64_t& total_uc_size, MemberLog& log,
                        const CheckpointIndexer::VisitorList& visitors,
                        bool& truncated, std::uint64_t& recovered_bytes,
                        bool& has_open_line) {
    // Fanning out past the thread count only adds channel and scheduling
    // overhead; on a single-threaded drive (coro::RunLoop, the no-executor
    // .get() path) it collapses to one worker.
    constexpr std::size_t DEFAULT_MAX_WORKERS = 16;
    const std::size_t hw =
        std::max<std::size_t>(1, common::available_parallelism());
    const std::size_t worker_count = std::min<std::size_t>(
        {ways > 0 ? ways : DEFAULT_MAX_WORKERS, cut.count(), hw});
    InflatePlan plan(cut, worker_count);
    plan.fd = fd;
    plan.path = path;
    plan.file_size = file_size;
    plan.ckpt_size = ckpt_size;
    // Without visitors a message carries no bytes, so its channel is
    // unbounded.
    plan.ship_bytes = !visitors.empty();
    plan.charge = log.charge();
    plan.strip_first = strip_slice_leading_partial;
    // The last range of a non-last slice extends past its end to capture the
    // line that straddles the slice boundary.
    plan.extend_last = cut.c_end < file_size;
    plan.byte_cap = std::max(ckpt_size / BYTE_CAP_CKPT_DIVISOR, MIN_BYTE_CAP);
    for (std::size_t r = 0; r < plan.ring.size(); ++r) plan.open(r);

    dstd::Result<bool> dispatched = true;
    InflatePlan* plan_ptr = &plan;
    co_await coro::with_scope(
        [&](coro::Scope& child) -> dftracer::utils::coro::CoroTask<void> {
            for (std::size_t w = 0; w < worker_count; ++w)
                child.spawn([plan_ptr]() { return range_worker(plan_ptr); });
            // In the body, not spawned, so its error leaves the scope after the
            // workers are joined.
            dispatched = co_await parallel_dispatcher(
                &child, plan_ptr, member_idx_base, total_lines, total_uc_size,
                log, visitors, truncated, recovered_bytes, has_open_line);
        });

    co_return dispatched;
}

static dftracer::utils::coro::CoroTask<dstd::Result<bool>> process_chunks(
    int fd, dstd::PathView path, const GzipMemberSlice* slice,
    std::uint64_t ckpt_size, std::size_t ways, std::uint64_t& total_lines,
    std::uint64_t& total_uc_size, MemberLog& log,
    const CheckpointIndexer::VisitorList& visitors, bool& truncated,
    std::uint64_t& recovered_bytes, bool& has_open_line) {
    dstd::fs::FileStat st;
    const std::int64_t stat_result = co_await runtime::io::fstat(fd, &st);
    if (stat_result != 0) co_return false;
    const std::uint64_t file_size = st.size;

    // Pre-scanned slice path: caller supplied the member map and a range.
    // Used by the MPI/distributed indexer to split one file across ranks
    // without re-scanning. Member indices start at `member_begin` so
    // multiple slices of the same file_id produce disjoint entries.
    if (slice != nullptr && slice->members != nullptr &&
        slice->member_end > slice->member_begin) {
        const auto& all = *slice->members;
        const std::size_t mb = slice->member_begin;
        const std::size_t me = slice->member_end;
        if (me > all.size() || mb >= me) co_return false;
        // Slice end: next-member offset if this isn't the last slice of
        // the file, else EOF. Crucial: a non-last slice's workers must
        // not inflate past this boundary into another slice's bytes.
        const std::uint64_t slice_c_end = slice->c_end != 0   ? slice->c_end
                                          : (me < all.size()) ? all[me].c_offset
                                                              : file_size;
        InflateCut cut;
        cut.c_begin = all[mb].c_offset;
        cut.c_end = slice_c_end;
        cut.members = dstd::Span<const GzipMember>(all.data(), all.size())
                          .subspan(mb, me - mb);
        cut.ranges = plan_ranges(cut.members, slice_c_end,
                                 std::max<std::uint64_t>(ckpt_size / 4, 1));
        co_return co_await process_chunks_parallel(
            fd, path, cut, slice->c_end != 0 ? slice->c_end : file_size,
            ckpt_size, ways,
            /*member_idx_base=*/slice->idx_base + mb,
            /*strip_slice_leading_partial=*/mb > 0, total_lines, total_uc_size,
            log, visitors, truncated, recovered_bytes, has_open_line);
    }

    // The inflate pass fans out over ranges of compressed bytes, and each
    // worker finds its first member header in the bytes it reads to inflate.
    InflateCut cut;
    cut.c_end = file_size;
    cut.range_bytes = lazy_range_bytes(ckpt_size);
    if (slice != nullptr && slice->c_end != 0) {
        cut.c_begin = slice->c_begin;
        cut.c_end = slice->c_end;
    }
    co_return co_await process_chunks_parallel(
        fd, path, cut, cut.c_end, ckpt_size, ways,
        /*member_idx_base=*/slice != nullptr ? slice->idx_base : 0,
        /*strip_slice_leading_partial=*/false, total_lines, total_uc_size, log,
        visitors, truncated, recovered_bytes, has_open_line);
}

}  // namespace

dftracer::utils::coro::CoroTask<dstd::Result<GzipBuildArtifacts>>
build_gzip_index_artifacts(dstd::PathView gz_path, std::uint64_t ckpt_size,
                           const CheckpointIndexer::VisitorList& visitors,
                           coro::Scope* scope, const GzipMemberSlice* slice,
                           std::size_t ways) {
    const dstd::OpenOptions open_options;
    auto opening = runtime::io::open_file(gz_path, open_options);
    auto file = co_await std::move(opening);
    if (!file) {
        co_return dstd::reword_error<
            "Build error: Failed to build index for {}: {}">(
            file.error(), common::ErrorCode::Indexer, gz_path,
            file.error().message());
    }
    co_return co_await build_gzip_index_artifacts(file->native_handle(),
                                                  gz_path, ckpt_size, visitors,
                                                  scope, slice, ways);
}

dftracer::utils::coro::CoroTask<dstd::Result<GzipBuildArtifacts>>
build_gzip_index_artifacts(int fd, dstd::PathView gz_path,
                           std::uint64_t ckpt_size,
                           const CheckpointIndexer::VisitorList& visitors,
                           coro::Scope* scope, const GzipMemberSlice* slice,
                           std::size_t ways, MemberSink sink) {
    // Before the stat, so a write that the stat misses is not before it.
    const auto now_s =
        static_cast<std::int64_t>(dstd::system_now_ns() / 1000000000);
    dstd::fs::FileStat fst;
    const std::int64_t fst_result = co_await runtime::io::fstat(fd, &fst);
    const std::uint64_t compressed_bytes = fst_result == 0 ? fst.size : 0;
    if (!visitors.empty()) {
        const std::size_t estimated = static_cast<std::size_t>(
            compressed_bytes / (ckpt_size > 0 ? ckpt_size : 1));
        for (auto& visitor : visitors) {
            visitor.get().begin(estimated);
            visitor.get().bind_scope(scope);
        }
    }

    std::uint64_t total_lines = 0;
    std::uint64_t total_uc_size = 0;
    GzipBuildArtifacts artifacts;
    MemberLog log(artifacts, sink);

    bool truncated = false;
    std::uint64_t recovered_bytes = 0;
    bool has_open_line = false;
    const auto processed = co_await process_chunks(
        fd, gz_path, slice, ckpt_size, ways, total_lines, total_uc_size, log,
        visitors, truncated, recovered_bytes, has_open_line);
    const auto not_gzip = [&] {
        return common::make_error<
            "Indexer: {} is not gzip; an index reads gzip traces only. "
            "Gzip it first">(common::ErrorCode::InvalidArgument, gz_path);
    };
    if (!processed.has_value()) {
        if (slice != nullptr || !is_refused(processed.error()))
            co_return processed.error();
        unsigned char magic[2] = {0, 0};
        const ssize_t magic_read = co_await runtime::io::pread(fd, magic, 2, 0);
        const bool is_gzip =
            magic_read == 2 && magic[0] == 0x1F && magic[1] == 0x8B;
        // A file that opens with zeros lacks its first part.
        const bool opens_empty = magic_read == 2 && magic[0] == 0;
        if (is_gzip || opens_empty) co_return processed.error();
        co_return not_gzip();
    }

    if (!*processed) {
        co_return trace::index::store::indexer_error(
            trace::index::store::IndexerErrorKind::BuildError,
            dstd::fmt<"Failed to build index for {}">(gz_path.str()),
            common::ErrorCode::Compression);
    }

    if (truncated) {
        DFTRACER_UTILS_LOG_WARN(
            "Indexer: {} has a truncated gzip member; recovered {} bytes up to "
            "the cut (not checksum-verified).",
            gz_path, static_cast<unsigned long long>(recovered_bytes));
    } else if (slice == nullptr && artifacts.members.empty() &&
               artifacts.written.records == 0 && compressed_bytes > 0) {
        co_return not_gzip();
    }

    artifacts.checkpoint_size = ckpt_size;
    artifacts.total_lines = total_lines;
    artifacts.total_uc_size = total_uc_size;
    artifacts.truncated = truncated;
    artifacts.recovered_bytes = recovered_bytes;
    artifacts.has_open_line = has_open_line;
    artifacts.is_unsettled =
        artifacts.has_hole &&
        trace::index::can_keep_mtime(common::input_stat_of(fst).mtime, now_s);
    co_return artifacts;
}

bool is_refused(const dstd::Error& error) {
    return error.is_code(common::ErrorCode::InvalidArgument);
}

dstd::Error read_error_of(dstd::PathView gz_path, const dstd::Error& error) {
    if (!is_refused(error)) return error;
    return trace::index::store::index_failure(gz_path, error);
}

static void persist_metadata(trace::index::FileBuild& build,
                             const GzipBuildArtifacts& artifacts) {
    const bool has_mid_line_chunk =
        artifacts.has_mid_line_chunk ||
        std::any_of(artifacts.members.begin(), artifacts.members.end(),
                    [](const GzipMemberRecord& member) {
                        return member.opens_mid_line;
                    });
    // The hash of a file does not show that a hole in it was filled, so no
    // append may go on from this record.
    const std::uint64_t next_member_idx =
        artifacts.has_hole          ? 0
        : artifacts.members.empty() ? artifacts.written.next_member_idx
                                    : artifacts.members.back().member_idx + 1;
    trace::index::put_file_metadata(
        build, artifacts.checkpoint_size, artifacts.total_lines,
        artifacts.total_uc_size, artifacts.truncated, artifacts.has_open_line,
        next_member_idx, has_mid_line_chunk, artifacts.table_rows_complete);
    if (artifacts.is_unsettled) trace::index::mark_unsettled(build);
    build.finish(trace::index::store::IndexExtension::Members, 0);
}

void persist_gzip_index_artifacts(trace::index::FileBuild& build,
                                  const GzipBuildArtifacts& artifacts) {
    for (const auto& member : artifacts.members)
        trace::index::put_gzip_member(build, member);
    for (const auto& [member_idx, window] : artifacts.restart_windows)
        trace::index::put_restart_window(build, member_idx, window);
    persist_metadata(build, artifacts);
}

dftracer::utils::coro::CoroTask<dstd::Result<void>>
persist_gzip_index_artifacts(trace::index::Claim& held,
                             GzipBuildArtifacts& artifacts) {
#if DFTRACER_UTILS_TEST_PROBES
    if (g_fail_members_put.load(std::memory_order_relaxed))
        co_return common::make_error<
            "index: the put of the member records failed">(
            common::ErrorCode::Io);
#endif
    for (const auto& member : artifacts.members) {
        trace::index::put_gzip_member(held.build(), member);
        if (auto* due = trace::index::due_claim(&held)) {
            auto staged = co_await due->stage();
            if (!staged) co_return staged;
        }
    }
    for (auto& [member_idx, window] : artifacts.restart_windows) {
        trace::index::put_restart_window(held.build(), member_idx, window);
        dstd::String().swap(window);
        if (auto* due = trace::index::due_claim(&held)) {
            auto staged = co_await due->stage();
            if (!staged) co_return staged;
        }
    }
    persist_metadata(held.build(), artifacts);
    dstd::Vector<GzipMemberRecord>().swap(artifacts.members);
    artifacts.restart_windows = {};
    co_return dstd::Result<void>{};
}

dstd::Result<void> GzipIndexer::check_arguments(dstd::PathView gz_path,
                                                std::uint64_t ckpt_size) {
    if (gz_path.empty()) {
        return trace::index::store::indexer_error(
            trace::index::store::IndexerErrorKind::InvalidArgument,
            "gz_path must not be empty");
    }
    if (!common::input_exists(gz_path)) {
        return trace::index::store::indexer_error(
            trace::index::store::IndexerErrorKind::FileError,
            dstd::fmt<"gz_path does not exist: {}">(gz_path.str()));
    }
    if (ckpt_size == 0) {
        return trace::index::store::indexer_error(
            trace::index::store::IndexerErrorKind::InvalidArgument,
            "ckpt_size must be greater than 0");
    }
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* probe = g_archive_checked_probe.load()) probe(gz_path);
#endif
    return {};
}

GzipIndexer::GzipIndexer(dstd::Path gz_path, dstd::Path idx_path,
                         std::uint64_t ckpt_size, bool force_rebuild)
    : gz_path_(std::move(gz_path)),
      gz_path_logical_path_(fileio::get_logical_path(gz_path_)),
      index_path_(trace::index::normalize_index_root(idx_path)),
      ckpt_size_(ckpt_size),
      force_rebuild_(force_rebuild),
      cached_is_valid_(false),
      cached_max_bytes_(0),
      cached_line_count_(0),
      cached_checkpoint_size_(0) {
    // Only the arguments are invariant. A file can disappear after the
    // factory checked it. The build or rebuild check reports that error.
    if (gz_path_.empty() || ckpt_size_ == 0)
        dstd::fatal("GzipIndexer: the arguments were not checked");
    open();
}

GzipIndexer::~GzipIndexer() {
    DFTRACER_UTILS_LOG_DEBUG("Destroying GZIP indexer for {}", gz_path_.str());
    close();
}

GzipIndexer::GzipIndexer(GzipIndexer&& other) noexcept
    : gz_path_(std::move(other.gz_path_)),
      gz_path_logical_path_(std::move(other.gz_path_logical_path_)),
      index_path_(std::move(other.index_path_)),
      ckpt_size_(other.ckpt_size_),
      force_rebuild_(other.force_rebuild_),
      visitors_(std::move(other.visitors_)),
      cached_is_valid_(other.cached_is_valid_.load()),
      cached_max_bytes_(other.cached_max_bytes_.load()),
      cached_line_count_(other.cached_line_count_.load()),
      cached_checkpoint_size_(other.cached_checkpoint_size_.load()),
      cached_has_damage_(other.cached_has_damage_.load()),
      cached_members_(std::move(other.cached_members_)),
      cached_heads_(std::move(other.cached_heads_)),
      snapshot_(std::move(other.snapshot_)),
      file_ref_(std::move(other.file_ref_)),
      cached_loaded_(other.cached_loaded_.load()) {}

GzipIndexer& GzipIndexer::operator=(GzipIndexer&& other) noexcept {
    if (this != &other) {
        gz_path_ = std::move(other.gz_path_);
        gz_path_logical_path_ = std::move(other.gz_path_logical_path_);
        index_path_ = std::move(other.index_path_);
        ckpt_size_ = other.ckpt_size_;
        force_rebuild_ = other.force_rebuild_;
        visitors_ = std::move(other.visitors_);
        cached_is_valid_.store(other.cached_is_valid_.load());
        cached_max_bytes_.store(other.cached_max_bytes_.load());
        cached_line_count_.store(other.cached_line_count_.load());
        cached_checkpoint_size_.store(other.cached_checkpoint_size_.load());
        cached_has_damage_.store(other.cached_has_damage_.load());
        cached_loaded_.store(other.cached_loaded_.load());
        std::lock_guard<std::mutex> lock(cached_members_mutex_);
        cached_members_ = std::move(other.cached_members_);
        cached_heads_ = std::move(other.cached_heads_);
        snapshot_ = std::move(other.snapshot_);
        file_ref_ = std::move(other.file_ref_);
    }
    return *this;
}

void GzipIndexer::open() {}

void GzipIndexer::close() {}

dftracer::utils::coro::CoroTask<dstd::Result<void>>
GzipIndexer::try_build_async() const {
    if (!force_rebuild_) {
        const auto stale = need_rebuild();
        if (!stale.has_value()) co_return stale.error();
        if (!*stale) co_return dstd::Result<void>{};
    }

    const auto mtime = dstd::fs::mtime_ns(gz_path_);
    if (!mtime) co_return mtime.error();
    const auto hash = fileio::calculate_file_hash(gz_path_);
    if (!hash) co_return hash.error();
    const std::uint64_t bytes = fileio::file_size_bytes(gz_path_);
    const std::uint64_t final_ckpt_size =
        determine_checkpoint_size(ckpt_size_, gz_path_);
    const dstd::String logical = gz_path_logical_path_;

    dstd::Result<GzipBuildArtifacts> artifacts = GzipBuildArtifacts{};
    co_await coro::with_scope(
        [&](coro::Scope& scope) -> dftracer::utils::coro::CoroTask<void> {
            artifacts = co_await build_gzip_index_artifacts(
                gz_path_, final_ckpt_size, visitors_, &scope);
        });
    if (!artifacts) co_return artifacts.error();

    dstd::Optional<trace::index::Snapshot> snapshot;
    {
        auto opened = trace::index::Index::open(index_path_);
        auto build =
            opened
                ? opened->build(logical,
                                trace::index::SourceStat{*mtime, bytes, *hash})
                : dstd::Expected<trace::index::FileBuild, dstd::Error>(
                      dstd::Unexpected<dstd::Error>(opened.error()));
        dstd::Expected<void, dstd::Error> committed = {};
        if (build) {
            persist_gzip_index_artifacts(*build, *artifacts);
            // The new members renumber the chunks the old copies describe.
            trace::index::clear_chunk_copies(*build);
            committed = co_await build->commit();
        } else {
            committed = dstd::Unexpected<dstd::Error>(build.error());
        }
        if (!committed) {
            co_return dstd::reword_error<
                "Build error: Failed to write the index of {}: {}">(
                committed.error(), common::ErrorCode::Indexer, gz_path_,
                committed.error().message());
        }
        auto taken = opened->snapshot();
        if (!taken) co_return taken.error();
        snapshot.emplace(std::move(*taken));
    }

    const auto found = snapshot->file(logical);
    if (!found) co_return found.error();
    const auto& file = *found;
    if (!file)
        co_return common::make_error<
            "the index {} does not hold {} after its build">(
            common::ErrorCode::Indexer, index_path_, gz_path_);
    store::FileMetadataResult metadata;
    auto stored = trace::index::file_metadata(*snapshot, *file);
    if (!stored) co_return stored.error();
    if (*stored) metadata = **stored;
    auto members = trace::index::members(*snapshot, *file);
    if (!members) co_return members.error();
    cached_is_valid_ = true;
    cached_checkpoint_size_ = final_ckpt_size;
    cached_line_count_ = metadata.line_count;
    cached_max_bytes_ = metadata.max_bytes;
    cached_has_damage_ = metadata.truncated;
    std::lock_guard<std::mutex> lock(cached_members_mutex_);
    cached_members_.assign(members->begin(), members->end());
    cache_heads();
    file_ref_ = file;
    snapshot_ = std::move(snapshot);
    cached_loaded_.store(true, std::memory_order_release);
    co_return dstd::Result<void>{};
}

void GzipIndexer::cache_heads() const {
    cached_heads_.clear();
    for (const auto& m : cached_members_)
        if (m.kind == GzipRecordKind::Head) cached_heads_.push_back(m.c_offset);
}

bool GzipIndexer::is_valid() const { return cached_is_valid_; }

bool GzipIndexer::exists() const {
    const auto found = dstd::fs::is_directory(
        dstd::PathView(trace::index::store_dir(index_path_)));
    return found.has_value() && *found;
}

namespace {

struct IndexedFile {
    trace::index::Snapshot snapshot;
    // None when the index does not hold the file.
    dstd::Optional<trace::index::FileRef> file;
};

dstd::Result<IndexedFile> open_indexed(dstd::PathView index_path,
                                       dstd::StringView logical_path) {
    const auto opened = trace::index::Index::open(index_path);
    if (!opened) return opened.error();
    auto snapshot = opened->snapshot();
    if (!snapshot) return snapshot.error();
    auto file = snapshot->file(logical_path);
    if (!file) return file.error();
    return IndexedFile{std::move(*snapshot), std::move(*file)};
}

}  // namespace

dstd::Result<bool> GzipIndexer::need_rebuild() const {
    if (is_valid()) {
        return false;
    }
    if (!exists()) {
        return true;
    }

    const auto stale = [&]() -> dstd::Result<bool> {
        const auto indexed = open_indexed(index_path_, gz_path_logical_path_);
        if (!indexed) return indexed.error();
        const auto& [snapshot, file] = *indexed;
        if (!file) {
            return true;
        }
        trace::index::SourceStat now;
        dftracer::utils::common::InputFileStat st;
        if (common::stat_input(gz_path_, st)) {
            now.mtime = static_cast<std::uint64_t>(st.mtime_ns);
            now.size = st.size;
        }
        if (snapshot.freshness(gz_path_logical_path_, now) !=
            trace::index::Freshness::Current) {
            return true;
        }
        // A writer can restore the old timestamp after a same-size rewrite.
        const auto stored_hash = trace::index::file_hash(snapshot, *file);
        if (!stored_hash) {
            return true;
        }
        const auto metadata = trace::index::file_metadata(snapshot, *file);
        if (!metadata) return metadata.error();
        if (!*metadata || (*metadata)->checkpoint_size == 0) {
            return true;
        }
        const auto hash = fileio::calculate_file_hash(gz_path_);
        if (!hash) return hash.error();
        return *hash != *stored_hash;
    }();
    if (!stale.has_value()) {
        if (dstd::is_out_of_resources(stale.error())) return stale.error();
        // An unreadable index is stale because the rebuild rewrites it.
        DFTRACER_UTILS_LOG_WARN("Indexer: index {} is unreadable ({}); rebuild",
                                index_path_, stale.error().format());
        return true;
    }
    return stale;
}

dstd::PathView GzipIndexer::index_path() const { return index_path_; }

dstd::PathView GzipIndexer::archive_path() const { return gz_path_; }

dstd::PathView GzipIndexer::gz_path() const { return gz_path_; }

dstd::Result<void> GzipIndexer::load() const {
    if (cached_loaded_.load(std::memory_order_acquire)) {
        return {};
    }
    std::lock_guard<std::mutex> lock(cached_members_mutex_);
    if (cached_loaded_.load(std::memory_order_relaxed)) {
        return {};
    }
    auto indexed = open_indexed(index_path_, gz_path_logical_path_);
    if (!indexed) return indexed.error();
    auto& [snapshot, file] = *indexed;
    if (file) {
        store::FileMetadataResult metadata;
        auto stored = trace::index::file_metadata(snapshot, *file);
        if (!stored) return stored.error();
        if (*stored) metadata = **stored;
        auto members = trace::index::members(snapshot, *file);
        if (!members) return members.error();
        cached_line_count_.store(metadata.line_count,
                                 std::memory_order_relaxed);
        cached_max_bytes_.store(metadata.max_bytes, std::memory_order_relaxed);
        cached_checkpoint_size_.store(metadata.checkpoint_size,
                                      std::memory_order_relaxed);
        cached_has_damage_.store(metadata.truncated, std::memory_order_relaxed);
        cached_members_.assign(members->begin(), members->end());
        cache_heads();
    }
    file_ref_ = std::move(file);
    snapshot_ = std::move(snapshot);
    cached_loaded_.store(true, std::memory_order_release);
    return {};
}

void GzipIndexer::ensure_loaded() const {
    const auto loaded = load();
    if (!loaded)
        dstd::fatal(dstd::fmt<"Indexer: the index {} was read without a "
                              "successful load: {}">(index_path_,
                                                     loaded.error().format())
                        .c_str());
}

std::uint64_t GzipIndexer::max_bytes() const {
    ensure_loaded();
    return cached_max_bytes_.load(std::memory_order_relaxed);
}

std::uint64_t GzipIndexer::checkpoint_size() const {
    ensure_loaded();
    return cached_checkpoint_size_.load(std::memory_order_relaxed);
}

std::uint64_t GzipIndexer::line_count() const {
    ensure_loaded();
    return cached_line_count_.load(std::memory_order_relaxed);
}

bool GzipIndexer::is_indexed() const {
    ensure_loaded();
    return file_ref_.has_value();
}

bool GzipIndexer::has_damage() const {
    ensure_loaded();
    return cached_has_damage_.load(std::memory_order_relaxed);
}

bool GzipIndexer::find_member(std::size_t target_offset,
                              GzipMemberRecord& member) const {
    ensure_loaded();
    const auto at = std::partition_point(
        cached_members_.begin(), cached_members_.end(),
        [target_offset](const GzipMemberRecord& candidate) {
            return target_offset >= candidate.uc_offset + candidate.uc_size;
        });
    if (at == cached_members_.end()) return false;
    member = *at;
    return true;
}

dstd::Vector<GzipMemberRecord> GzipIndexer::members() const {
    ensure_loaded();
    return cached_members_;
}

dstd::Span<const std::uint64_t> GzipIndexer::piece_heads() const {
    ensure_loaded();
    return cached_heads_;
}

bool GzipIndexer::is_settled() const {
    ensure_loaded();
    return !file_ref_ ||
           file_ref_->stat().mtime != trace::index::UNSETTLED_MTIME;
}

std::uint64_t GzipIndexer::compressed_end() const {
    ensure_loaded();
    return file_ref_ ? file_ref_->stat().size : 0;
}

dstd::String GzipIndexer::restart_window(std::uint64_t member_idx) const {
    ensure_loaded();
    if (!file_ref_) return {};
    auto window =
        trace::index::restart_window(*snapshot_, *file_ref_, member_idx);
    if (!window) {
        DFTRACER_UTILS_LOG_ERROR("Indexer: cannot read a restart window: {}",
                                 window.error().format());
        return {};
    }
    if (!*window) return {};
    return dstd::String((*window)->data(), (*window)->size());
}

}  // namespace dftracer::utils::trace::index::gzip
