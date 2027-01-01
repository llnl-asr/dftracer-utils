// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/decimal_text.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/buffer_room.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_member_reader.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/json/parser_bytes.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/gzip/gzip_member_scanner.h>
#include <dftracer/utils/trace/table/table_decode.h>
#include <dftracer/utils/trace/table/table_header.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>

namespace dftracer::utils::trace::table::detail {

namespace {

using common::ErrorCode;
using dataframe::Series;
using dataframe::TypeId;
using detail::Field;
using detail::Kind;
using fileio::compress::GzipDecode;
using fileio::compress::GzipMemberDecompressor;
using fileio::compress::MAX_DEFLATE_RATIO;

constexpr std::size_t MIN_PART_BYTES = std::size_t{256} << 10;
constexpr std::size_t RATIO_SLACK = std::size_t{1} << 20;
// The fewest compressed bytes a slab reader holds before it gives a member
// whose end it cannot find to the in-order inflate.
constexpr std::size_t HOLD_MIN = std::size_t{64} << 20;
constexpr dstd::StringView TEXT_STEP = "read of a table, text";
constexpr dstd::StringView CELLS_STEP = "read of a table, cells";
constexpr dstd::StringView COLUMN_STEP = "read of a table, column";

}  // namespace

dstd::Result<Buffer> Buffer::with_capacity(std::size_t n) {
    auto bytes = dstd::try_new_array<unsigned char>(
        dstd::bits::add_sat(n, PADDING), TEXT_STEP);
    if (!bytes) return bytes.error();
    Buffer b;
    b.data = std::move(*bytes);
    b.capacity = n;
    return b;
}

dstd::Result<void> Buffer::reserve(std::size_t n) {
    if (n <= capacity) return {};
    auto bigger = with_capacity(n);
    if (!bigger) return bigger.error();
    if (size > 0) std::memcpy(bigger->data.get(), data.get(), size);
    bigger->size = size;
    *this = std::move(*bigger);
    return {};
}

void Buffer::seal() { std::memset(data.get() + size, 0, PADDING); }

dstd::Result<Buffer> read_whole(dstd::PathView path) {
    auto file = dstd::File::open(path, {});
    if (!file) return file.error();
    auto size = file->size();
    if (!size) return size.error();
    auto made = Buffer::with_capacity(static_cast<std::size_t>(*size));
    if (!made) return made.error();
    Buffer b = std::move(*made);
    if (*size > 0) {
        auto read = file->read_exact_at(
            0, dstd::Span<std::uint8_t>(b.data.get(), b.capacity));
        if (!read) return read.error();
    }
    b.size = b.capacity;
    b.seal();
    return b;
}

bool has_gzip_magic(const unsigned char* bytes, std::size_t size) {
    return size >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b;
}

namespace {

std::uint32_t trailer_size(const unsigned char* end) {
    return dstd::read_u32_le(end - 4);
}

dstd::Error corrupt() {
    return dstd::Error(ErrorCode::Compression,
                       "gzip data is corrupt or cut short");
}

// The most compressed bytes or member text a slab reader holds before it
// streams the rest of the file in order.
std::size_t hold_bytes(std::size_t slab) {
    return std::max(4 * slab, HOLD_MIN);
}

// Inflates the member at `in` after the `out.size` bytes of `out`, doubling
// `out` up to `limit` while it is too small.
dstd::Result<GzipDecode> inflate_growing(
    GzipMemberDecompressor& dec, const unsigned char* in, std::size_t in_size,
    Buffer& out, std::size_t limit, fileio::compress::DecompressResult& res) {
    for (;;) {
        const GzipDecode status =
            dec.decompress_status(in, in_size, out.data.get() + out.size,
                                  out.capacity - out.size, res);
        if (status != GzipDecode::InsufficientSpace || out.capacity >= limit)
            return status;
        auto grown = out.reserve(std::min(out.capacity * 2, limit));
        if (!grown) return grown.error();
    }
}

// Members decode one after another into a buffer that grows.
dstd::Result<Buffer> inflate_in_order(const unsigned char* comp,
                                      std::size_t comp_size,
                                      InflateStats& stats) {
    stats.inflated_in_order = true;
    const std::size_t limit = comp_size * MAX_DEFLATE_RATIO + RATIO_SLACK;
    GzipMemberDecompressor dec;
    if (!dec.valid())
        return common::make_error(ErrorCode::Compression,
                                  "failed to allocate a gzip decompressor");
    auto made = Buffer::with_capacity(std::min(
        std::max<std::size_t>(comp_size * 4, std::size_t{1} << 20), limit));
    if (!made) return made.error();
    Buffer out = std::move(*made);
    std::size_t at = 0;
    while (at < comp_size) {
        fileio::compress::DecompressResult res{};
        const auto status =
            inflate_growing(dec, comp + at, comp_size - at, out, limit, res);
        if (!status) return status.error();
        if (*status == GzipDecode::InsufficientSpace)
            return common::make_error(
                ErrorCode::Compression,
                "gzip data inflates past the deflate maximum ratio");
        if (*status != GzipDecode::Ok) return corrupt();
        out.size += res.out_bytes;
        at += res.in_bytes;
    }
    out.seal();
    return out;
}

}  // namespace

namespace {

// Appends to `starts` each gzip member mark in bytes [from, size) of `base`: a
// whole header that looks valid. Returns where the next scan starts.
std::size_t find_marks(const unsigned char* base, std::size_t size,
                       std::size_t from, dstd::Vector<std::size_t>& starts) {
    constexpr std::size_t HEADER = 10;
    std::size_t i = std::max<std::size_t>(from, 1);
    while (i + HEADER <= size) {
        const void* hit = std::memchr(base + i, 0x1f, size - (HEADER - 1) - i);
        if (hit == nullptr) break;
        i = static_cast<std::size_t>(static_cast<const unsigned char*>(hit) -
                                     base);
        if (index::gzip::gzip_header_looks_valid(base + i)) starts.push_back(i);
        ++i;
    }
    return size >= HEADER ? std::max<std::size_t>(size - (HEADER - 1), 1) : 1;
}

// The output offset of each of members [0, count) of `base` from their
// trailers, the member m spanning [starts[m], ends(m)). Returns how many lead
// members are sane: a member that is too short or claims more than deflate can
// give ends the count, as a false mark at its end gives.
std::size_t claimed_sizes(const unsigned char* base,
                          dstd::Span<const std::size_t> starts,
                          std::size_t count, std::size_t end_of_last,
                          dstd::Vector<std::size_t>& out_at) {
    out_at.assign(count + 1, 0);
    for (std::size_t m = 0; m < count; ++m) {
        const std::size_t end =
            m + 1 < starts.size() ? starts[m + 1] : end_of_last;
        const std::size_t in_size = end - starts[m];
        if (in_size < 18) return m;
        const std::size_t claimed = trailer_size(base + end);
        if (claimed > in_size * MAX_DEFLATE_RATIO + 64) return m;
        out_at[m + 1] = out_at[m] + claimed;
    }
    return count;
}

// Inflates members [0, count) in parallel into `out`, which holds
// out_at[count] bytes. Returns the first member that is not a whole member of
// its claimed size, as a false mark gives, or `count` when all are.
dstd::Result<std::size_t> inflate_run(const unsigned char* base,
                                      dstd::Span<const std::size_t> starts,
                                      std::size_t count,
                                      std::size_t end_of_last,
                                      dstd::Span<const std::size_t> out_at,
                                      unsigned char* out) {
    dstd::Vector<std::uint8_t> good(count, 0);
    auto ran = default_runtime().parallel_for(
        static_cast<std::int64_t>(count), 1,
        [&](std::int64_t lo, std::int64_t hi) {
            GzipMemberDecompressor dec;
            if (!dec.valid()) return;
            for (std::int64_t m = lo; m < hi; ++m) {
                const auto k = static_cast<std::size_t>(m);
                const std::size_t end =
                    k + 1 < starts.size() ? starts[k + 1] : end_of_last;
                const std::size_t want = out_at[k + 1] - out_at[k];
                fileio::compress::DecompressResult res{};
                const GzipDecode status =
                    dec.decompress_status(base + starts[k], end - starts[k],
                                          out + out_at[k], want, res);
                good[k] = status == GzipDecode::Ok && res.out_bytes == want &&
                          res.in_bytes == end - starts[k];
            }
        });
    if (!ran) return ran.error();
    std::size_t first_bad = 0;
    while (first_bad < count && good[first_bad]) ++first_bad;
    return first_bad;
}

}  // namespace

// A writer that cuts members at line ends leaves a gzip header at each member
// start, and the member's size in its trailer. The members decode in parallel
// from those marks; any mark that is not a member, or a member that ends
// elsewhere, sends the file to the in-order decode.
dstd::Result<Buffer> inflate_gzip(const Buffer& comp, InflateStats& stats) {
    const unsigned char* base = comp.data.get();
    dstd::Vector<std::size_t> starts;
    starts.push_back(0);
    find_marks(base, comp.size, 1, starts);
    dstd::Vector<std::size_t> out_at;
    if (claimed_sizes(base, starts, starts.size(), comp.size, out_at) !=
        starts.size())
        return inflate_in_order(base, comp.size, stats);
    const std::size_t bytes = out_at.back();
    auto made = Buffer::with_capacity(bytes);
    if (!made) return made.error();
    Buffer out = std::move(*made);
    out.size = bytes;
    auto ran = inflate_run(base, starts, starts.size(), comp.size, out_at,
                           out.data.get());
    if (!ran.has_value()) return ran.error();
    if (*ran != starts.size()) return inflate_in_order(base, comp.size, stats);
    stats.members_in_parallel += starts.size();
    out.seal();
    return out;
}

SlabReader::SlabReader(const dstd::File& file, std::uint64_t file_size,
                       bool gzip, std::size_t slab_bytes)
    : file_(file),
      file_size_(file_size),
      gzip_(gzip),
      slab_(std::max<std::size_t>(slab_bytes, 1)) {
    starts_.push_back(0);
}

dstd::Result<void> SlabReader::read_more(std::size_t want) {
    want = static_cast<std::size_t>(
        std::min<std::uint64_t>(want, file_size_ - read_at_));
    if (comp_.size + want > comp_.capacity) {
        auto grown =
            comp_.reserve(std::max(comp_.size + want, comp_.capacity * 2));
        if (!grown) return grown;
    }
    auto read = file_.read_exact_at(
        read_at_,
        dstd::Span<std::uint8_t>(comp_.data.get() + comp_.size, want));
    if (!read) return read.error();
    comp_.size += want;
    read_at_ += want;
    return {};
}

void SlabReader::scan() {
    scanned_ = find_marks(comp_.data.get(), comp_.size, scanned_, starts_);
}

void SlabReader::start_in_order() {
    stats_.inflated_in_order = true;
    in_order_.emplace(fileio::compress::decode_gzip_members(
        file_.native_handle(), file_size_, slab_, false, held_at_));
    comp_ = Buffer{};
    starts_.clear();
}

// Drops the first `used` bytes held, which end at a member end.
void SlabReader::drop(std::size_t used) {
    std::memmove(comp_.data.get(), comp_.data.get() + used, comp_.size - used);
    comp_.size -= used;
    held_at_ += used;
    const auto kept = std::lower_bound(starts_.begin(), starts_.end(), used);
    starts_.erase(starts_.begin(), kept);
    for (std::size_t& at : starts_) at -= used;
    if (starts_.empty() || starts_.front() != 0)
        starts_.insert(starts_.begin(), 0);
    scanned_ = scanned_ > used ? scanned_ - used : 1;
}

// The first member held, inflated alone to find where it truly ends: a false
// mark inside it, or a header the scan does not mark, leaves its end unknown.
// False when it is not held whole yet; past the hold limit the rest of the
// file inflates in order.
dstd::Result<bool> SlabReader::inflate_first(Buffer& out) {
    GzipMemberDecompressor dec;
    if (!dec.valid())
        return dstd::Error(ErrorCode::Compression,
                           "failed to allocate a gzip decompressor");
    const std::size_t hold = hold_bytes(slab_);
    const std::size_t limit =
        std::min(comp_.size * MAX_DEFLATE_RATIO + RATIO_SLACK, hold);
    auto made = Buffer::with_capacity(
        std::min(std::max(slab_, std::size_t{1} << 20), limit));
    if (!made) return made.error();
    out = std::move(*made);
    fileio::compress::DecompressResult res{};
    const auto status =
        inflate_growing(dec, comp_.data.get(), comp_.size, out, limit, res);
    if (!status) return status.error();
    if (*status == GzipDecode::Ok) {
        out.size = res.out_bytes;
        drop(res.in_bytes);
        ++stats_.members_alone;
        out.seal();
        return true;
    }
    // A member whose text passes the hold streams in order.
    if (*status == GzipDecode::InsufficientSpace && limit == hold) {
        out = Buffer{};
        start_in_order();
        return false;
    }
    out = Buffer{};
    if (read_at_ >= file_size_) return corrupt();
    if (comp_.size >= hold) start_in_order();
    return false;
}

// Inflates the whole members held, up to about one slab, into `out`. False
// when more bytes must be read first or the rest of the file is left to the
// in-order inflate.
dstd::Result<bool> SlabReader::inflate_ready(Buffer& out) {
    const bool all = read_at_ >= file_size_;
    // Every member but the last held ends where the next starts; the last
    // ends at the end of the file once it is read.
    const std::size_t whole = all ? starts_.size() : starts_.size() - 1;
    const unsigned char* base = comp_.data.get();
    dstd::Vector<std::size_t> out_at;
    const std::size_t sane =
        claimed_sizes(base, starts_, whole, comp_.size, out_at);
    // A member whose text passes the hold, or whose trailer claims so, is not
    // inflated whole.
    const std::size_t hold = hold_bytes(slab_);
    std::size_t count = 0;
    while (count < sane && out_at[count] < slab_ &&
           out_at[count + 1] - out_at[count] <= hold)
        ++count;
    if (count == 0 && sane > 0) return inflate_first(out);
    if (sane == whole && !all && out_at[count] < slab_ && comp_.size < slab_)
        return false;
    if (count == 0) {
        if (whole == 0 && !all && comp_.size < slab_) return false;
        return inflate_first(out);
    }
    auto made = Buffer::with_capacity(out_at[count]);
    if (!made) return made.error();
    out = std::move(*made);
    auto ran =
        inflate_run(base, starts_, count, comp_.size, out_at, out.data.get());
    if (!ran.has_value()) return ran.error();
    if (*ran == 0) return inflate_first(out);
    count = *ran;
    out.size = out_at[count];
    stats_.members_in_parallel += count;
    drop(count < starts_.size() ? starts_[count] : comp_.size);
    out.seal();
    return true;
}

coro::CoroTask<dstd::Result<Buffer>> SlabReader::next() {
    if (!gzip_) {
        const std::size_t n = static_cast<std::size_t>(
            std::min<std::uint64_t>(slab_, file_size_ - read_at_));
        auto made = Buffer::with_capacity(n);
        if (!made) co_return made.error();
        Buffer out = std::move(*made);
        auto read = file_.read_exact_at(
            read_at_, dstd::Span<std::uint8_t>(out.data.get(), n));
        if (!read) co_return read.error();
        out.size = n;
        read_at_ += n;
        out.seal();
        co_return out;
    }
    while (!in_order_) {
        if (comp_.size == 0 && read_at_ >= file_size_) {
            auto none = Buffer::with_capacity(0);
            if (none) none->seal();
            co_return none;
        }
        Buffer out;
        auto ready = inflate_ready(out);
        if (!ready.has_value()) co_return ready.error();
        // An empty member gives no text, which must not read as the end.
        if (*ready) {
            if (out.size != 0) co_return out;
            continue;
        }
        if (in_order_) break;
        if (read_at_ >= file_size_) co_return corrupt();
        auto read = read_more(std::max(slab_ / 4, std::size_t{1} << 20));
        if (!read) co_return read.error();
        scan();
    }
    auto made = Buffer::with_capacity(slab_);
    if (!made) co_return made.error();
    Buffer out = std::move(*made);
    while (out.size < slab_) {
        auto item = co_await in_order_->next();
        if (!item) break;
        if (!*item) co_return item->error();
        const dstd::StringView bytes = **item;
        if (out.size + bytes.size() > out.capacity) {
            auto grown = out.reserve(
                std::max(out.size + bytes.size(), out.capacity * 2));
            if (!grown) co_return grown.error();
        }
        std::memcpy(out.data.get() + out.size, bytes.data(), bytes.size());
        out.size += bytes.size();
    }
    out.seal();
    co_return out;
}

namespace {

bool is_blank(dstd::StringView line) {
    for (const char c : line)
        if (c != ' ' && c != '\t' && c != '\r') return false;
    return true;
}

bool parse_u64(dstd::StringView text, std::uint64_t& out) {
    if (text.empty() || (text.size() > 1 && text[0] == '0')) return false;
    std::uint64_t n = 0;
    for (const char c : text) {
        if (c < '0' || c > '9') return false;
        const auto digit = static_cast<std::uint64_t>(c - '0');
        if (n > (std::numeric_limits<std::uint64_t>::max() - digit) / 10)
            return false;
        n = n * 10 + digit;
    }
    out = n;
    return true;
}

// Calls fn(line) for each non-blank line of `range`, each cut at '\n'. Stops
// at the first fn that returns false.
template <class Fn>
bool for_each_line(dstd::StringView range, Fn&& fn) {
    while (!range.empty()) {
        const std::size_t nl = range.find('\n');
        const dstd::StringView line = range.substr(0, nl);
        if (!is_blank(line) && !fn(line)) return false;
        range = nl == dstd::StringView::npos ? dstd::StringView()
                                             : range.substr(nl + 1);
    }
    return true;
}

struct Column {
    dstd::Vector<std::uint64_t> words;  ///< one per row, for the numeric kinds
    dstd::Vector<std::uint8_t> valid;   ///< one per row, 1 for a present cell
};

// A cell's size is known only once it is parsed, so each part collects its
// cells here and the column buffer is sized and filled from the parts after.
struct StringPart {
    dstd::String bytes;
    dstd::Vector<std::uint32_t> sizes;
};

// The elements of one List field in a part, flat and in row order. Strings
// are collected like the cells of a String field.
struct ListPart {
    dstd::Vector<std::uint64_t> words;  ///< one per element, numeric kinds
    dstd::Vector<std::uint8_t> valid;  ///< one per element, 1 for a present one
    StringPart strings;                ///< the elements of a String list
    dstd::Vector<std::uint32_t> counts;  ///< the length of each row's list
};

struct Chunk {
    dstd::StringView range;
    std::size_t first_row = 0;
    std::size_t rows = 0;
    std::size_t row_base = 0;        ///< added to a row an error names
    dstd::Optional<dstd::Error> error;
    dstd::Vector<StringPart> parts;  ///< one per String or Raw wanted field
    dstd::Vector<ListPart> lists;    ///< one per List wanted field
};

constexpr double NAN_VALUE = std::bit_cast<double>(0x7ff8000000000000ull);
constexpr std::size_t NOT_WANTED = static_cast<std::size_t>(-1);

// The word of one cell of an Int, UInt, Float or Bool kind, or why it is not
// one.
const char* read_word(Kind kind, unsigned bits, json::Value& v,
                      std::uint64_t& word) {
    switch (kind) {
        case Kind::Int: {
            const auto n = v.as_int();
            if (!n) return "not an integer";
            if (bits < 64) {
                const std::int64_t lim = std::int64_t{1} << (bits - 1);
                if (*n < -lim || *n >= lim) return "outside the integer dtype";
            }
            word = static_cast<std::uint64_t>(*n);
            return nullptr;
        }
        case Kind::UInt: {
            std::uint64_t n = 0;
            if (!parse_u64(v.raw(), n)) return "not an unsigned integer";
            if (bits < 64 && n >> bits != 0) return "outside the integer dtype";
            word = n;
            return nullptr;
        }
        case Kind::Float: {
            double d = 0;
            if (v.type() == json::Value::Type::String) {
                const auto s = v.as_string();
                if (s && *s == "NaN")
                    d = NAN_VALUE;
                else if (s && *s == "Infinity")
                    d = std::numeric_limits<double>::infinity();
                else if (s && *s == "-Infinity")
                    d = -std::numeric_limits<double>::infinity();
                else
                    return "not a float";
            } else {
                const auto n = v.as_double();
                if (!n) return "not a float";
                d = *n;
            }
            word = std::bit_cast<std::uint64_t>(d);
            return nullptr;
        }
        case Kind::Bool: {
            const auto b = v.as_bool();
            if (!b) return "not a boolean";
            word = *b ? 1 : 0;
            return nullptr;
        }
        default:
            return "not a number";
    }
}

// Whether the float in `word`, read from a JSON number, is finite at `bits`.
// NaN and the infinities come only from their strings, which every float
// dtype holds.
bool fits_float(std::uint64_t word, unsigned bits, bool from_string) {
    const double d = std::bit_cast<double>(word);
    if (from_string) return true;
    if (!std::isfinite(d)) return false;
    if (bits == 64) return true;
    if (bits == 32) return std::isfinite(static_cast<float>(d));
    return std::isfinite(
        dataframe::half_to_float(dataframe::double_to_half(d)));
}

class RowParser {
   public:
    RowParser(const Header& header, dstd::Span<const std::size_t> wanted,
              dstd::Span<const std::size_t> position,
              dstd::Vector<Column>& columns,
              dstd::Span<const std::size_t> part_of,
              dstd::Span<const std::size_t> list_of, dstd::StringView padded)
        : header_(header),
          wanted_(wanted),
          position_(position),
          columns_(columns),
          part_of_(part_of),
          list_of_(list_of),
          limit_(padded.data() + padded.size()),
          stamp_(header.fields.size(), 0) {
        for (std::size_t i = 0; i < header.fields.size(); ++i)
            order_.push_back(i);
        std::sort(order_.begin(), order_.end(),
                  [&](std::size_t a, std::size_t b) {
                      return dstd::StringView(header_.fields[a].name) <
                             dstd::StringView(header_.fields[b].name);
                  });
    }

    void run(Chunk& chunk) {
        chunk_ = &chunk;
        for (StringPart& part : chunk.parts) {
            if (!has_room(part.sizes, chunk.rows)) return;
            part.sizes.reserve(chunk.rows);
        }
        for (ListPart& part : chunk.lists) {
            if (!has_room(part.counts, chunk.rows)) return;
            part.counts.reserve(chunk.rows);
        }
        std::size_t row = chunk.first_row;
        const std::size_t stop = chunk.first_row + chunk.rows;
        for_each_line(chunk.range, [&](dstd::StringView line) {
            if (row == stop) {
                chunk.error.emplace(ErrorCode::Parse,
                                    "more rows than were counted");
                return false;
            }
            if (!parse_row(line, row)) return false;
            ++row;
            return true;
        });
    }

   private:
    // Whether `extra` more items can go into `buffer`. When not, the chunk
    // fails with OutOfMemory.
    template <class Items>
    bool has_room(Items& buffer, std::size_t extra) {
        if (!limited_) return true;
        return is_admitted(dstd::grow(buffer, extra, CELLS_STEP));
    }

    bool fail(std::size_t row, dstd::StringView why,
              dstd::StringView field = {}) {
        if (field.empty())
            chunk_->error = dstd::Error::from_format<"row {}: {}">(
                ErrorCode::Parse, chunk_->row_base + row, why);
        else
            chunk_->error = dstd::Error::from_format<"row {}, field {}: {}">(
                ErrorCode::Parse, chunk_->row_base + row, field, why);
        return false;
    }

    std::size_t find_field(dstd::StringView key) const {
        const auto it = std::lower_bound(
            order_.begin(), order_.end(), key,
            [&](std::size_t a, dstd::StringView k) {
                return dstd::StringView(header_.fields[a].name) < k;
            });
        if (it == order_.end() ||
            dstd::StringView(header_.fields[*it].name) != key)
            return header_.fields.size();
        return *it;
    }

    bool put_part(std::size_t pos, std::size_t row, dstd::StringView text) {
        StringPart& part = chunk_->parts[part_of_[pos]];
        if (!has_room(part.bytes, text.size())) return false;
        part.bytes.append(text.data(), text.size());
        part.sizes.push_back(static_cast<std::uint32_t>(text.size()));
        columns_[pos].valid[row] = 1;
        return true;
    }

    // `LIMITED` is limited_, asked once and not for each element.
    template <bool LIMITED>
    bool read_list(const Field& f, std::size_t pos, std::size_t row,
                   json::Value& v) {
        const dstd::StringView name(f.name);
        if (v.type() != json::Value::Type::Array)
            return fail(row, "not a JSON array", name);
        ListPart& part = chunk_->lists[list_of_[pos]];
        const bool text = f.elem_kind == Kind::String;
        std::uint32_t count = 0;
        const char* why = nullptr;
        bool refused = false;
        v.for_each_element([&](json::Value e) {
            if (why || refused) return;
            ++count;
            if constexpr (LIMITED) {
                refused = !has_room(part.valid, 1) ||
                          !(text ? has_room(part.strings.sizes, 1)
                                 : has_room(part.words, 1));
                if (refused) return;
            }
            if (e.type() == json::Value::Type::Null) {
                if (e.raw() != "null") {
                    why = "not a JSON value";
                    return;
                }
                if (text)
                    part.strings.sizes.push_back(0);
                else
                    part.words.push_back(0);
                part.valid.push_back(0);
                return;
            }
            if (text) {
                const auto s = e.as_string();
                if (!s) {
                    why = "not a string";
                    return;
                }
                if constexpr (LIMITED) {
                    refused = !has_room(part.strings.bytes, s->size());
                    if (refused) return;
                }
                part.strings.bytes.append(s->data(), s->size());
                part.strings.sizes.push_back(
                    static_cast<std::uint32_t>(s->size()));
            } else {
                std::uint64_t word = 0;
                why = read_word(f.elem_kind, f.bits, e, word);
                if (why) return;
                if (f.elem_kind == Kind::Float &&
                    !fits_float(word, f.bits,
                                e.type() == json::Value::Type::String)) {
                    why = "outside the float dtype";
                    return;
                }
                part.words.push_back(word);
            }
            part.valid.push_back(1);
        });
        if (refused) return false;
        if (!why && v.is_malformed()) why = "not valid JSON";
        if (why) return fail(row, why, name);
        part.counts.push_back(count);
        columns_[pos].valid[row] = 1;
        return true;
    }

    void put_null(std::size_t pos, std::size_t row) {
        if (list_of_[pos] != NOT_WANTED)
            chunk_->lists[list_of_[pos]].counts.push_back(0);
        else if (part_of_[pos] != NOT_WANTED)
            chunk_->parts[part_of_[pos]].sizes.push_back(0);
        else
            columns_[pos].words[row] = 0;
        columns_[pos].valid[row] = 0;
    }

    bool read_cell(std::size_t col, std::size_t pos, std::size_t row,
                   json::Value& v) {
        const Field& f = header_.fields[col];
        const dstd::StringView name(f.name);
        const auto type = v.type();
        if (type == json::Value::Type::Null) {
            // type() also reports Null for text that is not JSON.
            if (v.raw() != "null") return fail(row, "not a JSON value", name);
            if (!f.nulls_ok)
                return fail(row, "null in a dtype with no nulls", name);
            put_null(pos, row);
            return true;
        }
        Column& c = columns_[pos];
        switch (f.kind) {
            case Kind::Int:
            case Kind::UInt:
            case Kind::Float:
            case Kind::Bool: {
                std::uint64_t word = 0;
                if (const char* why = read_word(f.kind, f.bits, v, word))
                    return fail(row, why, name);
                c.words[row] = word;
                break;
            }
            case Kind::String: {
                const auto s = v.as_string();
                if (!s) return fail(row, "not a string", name);
                return put_part(pos, row, *s);
            }
            case Kind::Raw:
                return put_part(pos, row, v.raw());
            case Kind::List:
                return limited_ ? read_list<true>(f, pos, row, v)
                                : read_list<false>(f, pos, row, v);
        }
        c.valid[row] = 1;
        return true;
    }

    // Asks for what the parse of `line` takes. The copy of a short line to
    // repair is small.
    bool has_parser_room(dstd::StringView line, memory::Reservation& room) {
        const std::size_t size = line.size();
        std::size_t bytes = size > dstd::StringArena::BLOCK_SIZE
                                ? json::padded_copy_bytes(size)
                                : 0;
        if (size > longest_line_) {
            longest_line_ = size;
            bytes += json::on_demand_parser_bytes(size);
        }
        return is_admitted(dstd::admit(room, bytes, CELLS_STEP));
    }

    // Gives the room of the parser back, which holds its arrays now, and asks
    // for the texts that the cells of `line` decode. Those of a short line fit
    // the first block of the document.
    bool has_text_room(dstd::StringView line, memory::Reservation& room) {
        room = {};
        if (line.size() <= dstd::StringArena::BLOCK_SIZE ||
            line.find('\\') == dstd::StringView::npos)
            return true;
        return is_admitted(dstd::admit(
            room, json::decoded_text_bytes(line.size()), CELLS_STEP));
    }

    bool is_admitted(dstd::Result<void> admitted) {
        if (!admitted) chunk_->error = std::move(admitted).error();
        return admitted.has_value();
    }

    bool parse_row(dstd::StringView line, std::size_t row) {
        memory::Reservation room;
        if (limited_ && !has_parser_room(line, room)) return false;
        auto root = doc_.parse_in_place(
            line, static_cast<std::size_t>(limit_ - line.data()));
        if (!root) return fail(row, "not valid JSON");
        if (limited_ && !has_text_room(line, room)) return false;
        auto args = root->find("args");
        const std::size_t nfields = header_.fields.size();
        if (!args) return fail(row, "no args");
        const auto stamp = static_cast<std::uint32_t>(++tick_);
        std::size_t hits = 0;
        std::size_t expect = 0;
        std::size_t last = nfields;
        bool ok = true;
        args->for_each_member([&](dstd::StringView key, json::Value v) {
            if (!ok) return;
            std::size_t col = expect;
            if (col >= nfields ||
                dstd::StringView(header_.fields[col].name) != key)
                col = find_field(key);
            if (col >= nfields) return;
            expect = col + 1;
            const std::size_t pos = position_[col];
            if (pos == NOT_WANTED) return;
            if (stamp_[col] == stamp) return;
            stamp_[col] = stamp;
            ++hits;
            last = col;
            ok = read_cell(col, pos, row, v);
        });
        if (!ok) return false;
        if (args->is_malformed())
            return last == nfields
                       ? fail(row, "not valid JSON")
                       : fail(row, "not valid JSON after the field",
                              dstd::StringView(header_.fields[last].name));
        if (hits != wanted_.size()) {
            for (const std::size_t i : wanted_)
                if (stamp_[i] != stamp)
                    return fail(row, "the row misses the field",
                                dstd::StringView(header_.fields[i].name));
        }
        return true;
    }

    const Header& header_;
    dstd::Span<const std::size_t> wanted_;
    dstd::Span<const std::size_t> position_;
    dstd::Vector<Column>& columns_;
    dstd::Span<const std::size_t> part_of_;
    dstd::Span<const std::size_t> list_of_;
    const char* limit_;
    const bool limited_ = dstd::has_hard_limit();
    json::Document doc_;
    std::size_t longest_line_ = 0;
    dstd::Vector<std::uint32_t> stamp_;
    dstd::Vector<std::size_t> order_;
    std::uint32_t tick_ = 0;
    Chunk* chunk_ = nullptr;
};

void pack_bits(const std::uint8_t* flags, std::size_t n, std::uint8_t* out) {
    std::memset(out, 0, (n + 7) / 8);
    for (std::size_t i = 0; i < n; ++i)
        if (flags[i]) out[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
}

template <class T>
Series narrow_column(TypeId type, const std::uint64_t* words, std::size_t n,
                     const std::uint8_t* validity) {
    dstd::Vector<T> values(n);
    for (std::size_t i = 0; i < n; ++i) {
        if constexpr (std::is_same_v<T, float>)
            values[i] = static_cast<float>(std::bit_cast<double>(words[i]));
        else
            values[i] = static_cast<T>(words[i]);
    }
    return Series::flat(type, values.data(), static_cast<std::int64_t>(n),
                        validity);
}

Series number_column(TypeId type, const std::uint64_t* words, std::size_t n,
                     const std::uint8_t* validity) {
    switch (type) {
        case TypeId::Int8:
            return narrow_column<std::int8_t>(type, words, n, validity);
        case TypeId::Int16:
            return narrow_column<std::int16_t>(type, words, n, validity);
        case TypeId::Int32:
            return narrow_column<std::int32_t>(type, words, n, validity);
        case TypeId::Uint8:
            return narrow_column<std::uint8_t>(type, words, n, validity);
        case TypeId::Uint16:
            return narrow_column<std::uint16_t>(type, words, n, validity);
        case TypeId::Uint32:
            return narrow_column<std::uint32_t>(type, words, n, validity);
        case TypeId::Float32:
            return narrow_column<float>(type, words, n, validity);
        default:
            return Series::flat(type, words, static_cast<std::int64_t>(n),
                                validity);
    }
}

struct Validity {
    dstd::Vector<std::uint8_t> bits;
    const std::uint8_t* data = nullptr;  ///< null when every cell is present
};

Validity validity_of(dstd::Span<const std::uint8_t> flags, std::size_t n) {
    Validity v;
    bool any_null = false;
    for (std::size_t r = 0; r < n && !any_null; ++r) any_null = flags[r] == 0;
    if (any_null) {
        v.bits.resize((n + 7) / 8);
        pack_bits(flags.data(), n, v.bits.data());
        v.data = v.bits.data();
    }
    return v;
}

// The most bytes the validity of `n` rows takes as bits and in the column.
std::size_t validity_bytes(std::size_t n) { return 2 * ((n + 7) / 8); }

dstd::Result<Series> numeric_series(TypeId type, Column& c, std::size_t n) {
    // The narrow types and the bits of a Bool are made twice and take no more
    // than half a word each.
    memory::Reservation room;
    if (auto admitted = dstd::admit(
            room, n * sizeof(std::uint64_t) + validity_bytes(n), COLUMN_STEP);
        !admitted)
        return admitted.error();
    const Validity validity = validity_of(c.valid, n);
    if (type != TypeId::Bool)
        return number_column(type, c.words.data(), n, validity.data);
    for (std::size_t r = 0; r < n; ++r) c.valid[r] = c.words[r] != 0;
    dstd::Vector<std::uint8_t> packed((n + 7) / 8);
    pack_bits(c.valid.data(), n, packed.data());
    return Series::flat(type, packed.data(), static_cast<std::int64_t>(n),
                        validity.data);
}

// The cells of `parts`, in order, as one String column of `n` rows.
dstd::Result<Series> string_series(dstd::Span<const StringPart* const> parts,
                                   dstd::Span<const std::uint8_t> flags,
                                   std::size_t n) {
    std::size_t bytes = 0;
    for (const StringPart* part : parts) bytes += part->bytes.size();
    if (bytes > static_cast<std::size_t>(INT32_MAX))
        return common::make_error(ErrorCode::InvalidArgument,
                                  "a string column holds more than 2 GiB");
    memory::Reservation room;
    if (auto admitted = dstd::admit(
            room, bytes + (n + 1) * sizeof(std::int32_t) + validity_bytes(n),
            COLUMN_STEP);
        !admitted)
        return admitted.error();
    const Validity validity = validity_of(flags, n);
    std::int32_t* offsets = nullptr;
    void* data = nullptr;
    DFTRACER_UTILS_TRY(Series out, dataframe::try_entry(
                                       dftu_series_new_string_uninit,
                                       static_cast<dftu_dtype>(TypeId::String),
                                       static_cast<std::int64_t>(n),
                                       static_cast<std::int64_t>(bytes),
                                       validity.data, &offsets, &data));
    room = {};
    if (!out.valid()) return out;
    std::size_t row = 0;
    std::size_t at = 0;
    for (const StringPart* part : parts) {
        if (!part->bytes.empty())
            std::memcpy(static_cast<char*>(data) + at, part->bytes.data(),
                        part->bytes.size());
        for (const std::uint32_t size : part->sizes) {
            offsets[row] = static_cast<std::int32_t>(at);
            at += size;
            ++row;
        }
    }
    offsets[n] = static_cast<std::int32_t>(at);
    return out;
}

// The items of a list field whose item type its JSON kind does not name,
// from the column `raw` read for that kind (none for float16, which reads
// `elems` alone).
dstd::Result<Series> typed_items(Series raw, const Column& elems,
                                 const Field& field) {
    const dataframe::DataType& item = field.item;
    const std::size_t n = elems.valid.size();
    memory::Reservation room;
    if (item.id == TypeId::Float16 || item.id == TypeId::Decimal128) {
        const std::size_t width =
            item.id == TypeId::Float16 ? sizeof(std::uint16_t) : 16;
        // The items here and in the column.
        if (auto admitted = dstd::admit(room, 2 * n * width + validity_bytes(n),
                                        COLUMN_STEP);
            !admitted)
            return admitted.error();
    }
    if (item.id == TypeId::Float16) {
        dstd::Vector<std::uint16_t> halves(n);
        for (std::size_t i = 0; i < n; ++i)
            halves[i] = dataframe::double_to_half(
                std::bit_cast<double>(elems.words[i]));
        const Validity validity = validity_of(elems.valid, n);
        return Series::flat(TypeId::Float16, halves.data(),
                            static_cast<std::int64_t>(n), validity.data);
    }
    if (item.id == TypeId::Decimal128) {
        dstd::Vector<std::uint8_t> bytes(n * 16, 0);
        for (std::size_t i = 0; i < n; ++i) {
            if (!elems.valid[i]) continue;
            const auto at = static_cast<std::int64_t>(i);
            const auto v = dataframe::parse_decimal128(raw.string_at(at),
                                                       item.decimal_precision(),
                                                       item.decimal_scale());
            if (!v)
                return common::make_error<
                    "list field {}: item {} is not a decimal of the "
                    "dtype">(ErrorCode::Parse, dstd::StringView(field.name),
                             raw.string_at(at));
            dataframe::store_i128(bytes.data() + i * 16, *v);
        }
        const Validity validity = validity_of(elems.valid, n);
        Series out = Series::flat(TypeId::Decimal128, bytes.data(),
                                  static_cast<std::int64_t>(n), validity.data);
        out.handle()->set_decimal(item.decimal_precision(),
                                  item.decimal_scale());
        return out;
    }
    // Dates and timestamps: the stored counts, under the item type.
    dftu_series* h = raw.handle();
    h->type = item.id;
    h->set_time_unit(item.time_unit());
    h->set_timezone(item.timezone());
    return raw;
}

// A List column from the list parts of every chunk. `rows` holds which rows
// are present; the elements are copied once into one child column.
dstd::Result<Series> list_series(dstd::Span<const Chunk> chunks, std::size_t at,
                                 const Field& field, const Column& rows,
                                 std::size_t nrows) {
    std::size_t total = 0;
    for (const Chunk& ch : chunks) total += ch.lists[at].valid.size();
    if (total > static_cast<std::size_t>(INT32_MAX))
        return common::make_error(ErrorCode::InvalidArgument,
                                  "a list column holds more than 2^31 items");
    dstd::Vector<std::int32_t> offsets;
    if (auto grown = dstd::grow(offsets, nrows + 1, COLUMN_STEP); !grown)
        return grown.error();
    offsets.resize(nrows + 1);
    std::size_t row = 0;
    std::size_t run = 0;
    for (const Chunk& ch : chunks)
        for (const std::uint32_t count : ch.lists[at].counts) {
            offsets[row++] = static_cast<std::int32_t>(run);
            run += count;
        }
    offsets[nrows] = static_cast<std::int32_t>(run);

    Column elems;
    if (auto grown = dstd::grow(elems.valid, total, COLUMN_STEP); !grown)
        return grown.error();
    elems.valid.resize(total);
    std::size_t put = 0;
    for (const Chunk& ch : chunks) {
        const ListPart& part = ch.lists[at];
        if (!part.valid.empty())
            std::memcpy(elems.valid.data() + put, part.valid.data(),
                        part.valid.size());
        put += part.valid.size();
    }
    const TypeId type = element_type(field);
    dstd::Result<Series> child = Series();
    if (type == TypeId::String) {
        dstd::Vector<const StringPart*> parts;
        for (const Chunk& ch : chunks) parts.push_back(&ch.lists[at].strings);
        child = string_series(parts, elems.valid, total);
    } else {
        if (auto grown = dstd::grow(elems.words, total, COLUMN_STEP); !grown)
            return grown.error();
        elems.words.resize(total);
        put = 0;
        for (const Chunk& ch : chunks) {
            const ListPart& part = ch.lists[at];
            if (!part.words.empty())
                std::memcpy(elems.words.data() + put, part.words.data(),
                            part.words.size() * sizeof(std::uint64_t));
            put += part.words.size();
        }
        if (field.item.id != TypeId::Float16)
            child = numeric_series(type, elems, total);
    }
    if (!child) return child.error();
    if (field.item.id != TypeId::Unknown) {
        child = typed_items(std::move(*child), elems, field);
        if (!child) return child.error();
    }
    memory::Reservation room;
    if (auto admitted = dstd::admit(
            room, (nrows + 1) * sizeof(std::int32_t) + validity_bytes(nrows),
            COLUMN_STEP);
        !admitted)
        return admitted.error();
    Series list = Series::list(offsets, std::move(*child));
    const Validity present = validity_of(rows.valid, nrows);
    if (present.data) {
        // The null rows hold empty ranges, so the validity bitmap alone makes
        // them null and the child is not copied again.
        dftu_series* handle = list.handle();
        handle->validity = dataframe::new_buffer(present.bits.size());
        std::memcpy(dataframe::writable(handle->validity), present.data,
                    present.bits.size());
        for (std::size_t r = 0; r < nrows; ++r)
            handle->null_count += rows.valid[r] == 0;
    }
    return list;
}

}  // namespace

TypeId element_type(const Field& field) {
    Field elem;
    elem.kind = field.elem_kind;
    elem.bits = field.bits;
    return column_type(elem);
}

TypeId column_type(const Field& field) {
    switch (field.kind) {
        case Kind::Int:
            return field.bits == 8    ? TypeId::Int8
                   : field.bits == 16 ? TypeId::Int16
                   : field.bits == 32 ? TypeId::Int32
                                      : TypeId::Int64;
        case Kind::UInt:
            return field.bits == 8    ? TypeId::Uint8
                   : field.bits == 16 ? TypeId::Uint16
                   : field.bits == 32 ? TypeId::Uint32
                                      : TypeId::Uint64;
        case Kind::Float:
            return field.bits == 32 ? TypeId::Float32 : TypeId::Float64;
        case Kind::Bool:
            return TypeId::Bool;
        case Kind::List:
            return TypeId::List;
        default:
            return TypeId::String;
    }
}

dstd::Result<Decoded> decode_lines(const Header& header,
                                   dstd::Span<const std::size_t> wanted,
                                   dstd::StringView range, std::size_t parts,
                                   std::size_t row_base) {
    const std::size_t nfields = header.fields.size();
    const std::size_t ncols = wanted.size();
    dstd::Vector<std::size_t> position(nfields, NOT_WANTED);
    for (std::size_t k = 0; k < ncols; ++k) {
        if (wanted[k] >= nfields)
            return common::make_error(ErrorCode::InvalidArgument,
                                      "a wanted field is not in the header");
        position[wanted[k]] = k;
    }

    // Parts end at line ends, and are parsed in parallel.
    const char* body = range.data();
    const char* end = body + range.size();
    const std::size_t body_size = range.size();
    Runtime& rt = default_runtime();
    std::size_t nparts = parts;
    if (nparts == 0)
        nparts = std::clamp<std::size_t>(rt.threads() * 4, 1,
                                         body_size / MIN_PART_BYTES + 1);
    dstd::Vector<Chunk> chunks(nparts);
    {
        const char* at = body;
        for (std::size_t i = 0; i < nparts; ++i) {
            const char* next = end;
            if (i + 1 < nparts) {
                const char* guess = body + body_size / nparts * (i + 1);
                if (guess < at) guess = at;
                if (guess > body && guess[-1] != '\n') {
                    const void* nl = std::memchr(
                        guess, '\n', static_cast<std::size_t>(end - guess));
                    guess = nl ? static_cast<const char*>(nl) + 1 : end;
                }
                next = guess;
            }
            chunks[i].range =
                dstd::StringView(at, static_cast<std::size_t>(next - at));
            at = next;
        }
    }
    auto counted =
        rt.parallel_for(static_cast<std::int64_t>(nparts), 1,
                        [&](std::int64_t first, std::int64_t last) {
                            for (std::int64_t i = first; i < last; ++i) {
                                Chunk& c = chunks[static_cast<std::size_t>(i)];
                                std::size_t n = 0;
                                for_each_line(c.range, [&](dstd::StringView) {
                                    ++n;
                                    return true;
                                });
                                c.rows = n;
                            }
                        });
    if (!counted) return counted.error();
    std::size_t total = 0;
    for (Chunk& c : chunks) {
        c.row_base = row_base;
        c.first_row = total;
        total += c.rows;
    }
    const std::size_t nrows = total;

    dstd::Vector<Column> columns(ncols);
    dstd::Vector<std::size_t> part_of(ncols, NOT_WANTED);
    dstd::Vector<std::size_t> list_of(ncols, NOT_WANTED);
    std::size_t nparts_strings = 0;
    std::size_t nparts_lists = 0;
    for (std::size_t k = 0; k < ncols; ++k) {
        if (auto grown = dstd::grow(columns[k].valid, nrows, CELLS_STEP);
            !grown)
            return grown.error();
        columns[k].valid.resize(nrows);
        const TypeId type = column_type(header.fields[wanted[k]]);
        if (type == TypeId::String)
            part_of[k] = nparts_strings++;
        else if (type == TypeId::List)
            list_of[k] = nparts_lists++;
        else {
            if (auto grown = dstd::grow(columns[k].words, nrows, CELLS_STEP);
                !grown)
                return grown.error();
            columns[k].words.resize(nrows);
        }
    }
    for (Chunk& c : chunks) {
        c.parts.resize(nparts_strings);
        c.lists.resize(nparts_lists);
    }

    const dstd::StringView padded(body, body_size + PADDING);
    auto parsed =
        rt.parallel_for(static_cast<std::int64_t>(nparts), 1,
                        [&](std::int64_t first, std::int64_t last) {
                            RowParser parser(header, wanted, position, columns,
                                             part_of, list_of, padded);
                            for (std::int64_t i = first; i < last; ++i)
                                parser.run(chunks[static_cast<std::size_t>(i)]);
                        });
    if (!parsed) return parsed.error();
    for (Chunk& c : chunks)
        if (c.error) return *c.error;

    Decoded out;
    out.rows = nrows;
    out.columns.resize(ncols);
    dstd::Vector<dstd::Optional<dstd::Error>> errors(ncols);
    auto built = rt.parallel_for(
        static_cast<std::int64_t>(ncols), 1,
        [&](std::int64_t first, std::int64_t last) {
            for (std::int64_t k = first; k < last; ++k) {
                const auto i = static_cast<std::size_t>(k);
                Column& c = columns[i];
                const Field& field = header.fields[wanted[i]];
                const TypeId type = column_type(field);
                dstd::Result<Series> made = Series();
                if (type == TypeId::List) {
                    made = list_series(chunks, list_of[i], field, c, nrows);
                } else if (type == TypeId::String) {
                    dstd::Vector<const StringPart*> string_parts;
                    for (const Chunk& ch : chunks)
                        string_parts.push_back(&ch.parts[part_of[i]]);
                    made = string_series(string_parts, c.valid, nrows);
                } else {
                    made = numeric_series(type, c, nrows);
                }
                if (!made) {
                    errors[i] = made.error();
                    continue;
                }
                out.columns[i] = std::move(*made);
                if (!out.columns[i].valid())
                    errors[i].emplace(ErrorCode::Internal,
                                      "failed to build a table column");
            }
        });
    if (!built) return built.error();
    for (const auto& e : errors)
        if (e) return *e;
    return out;
}

}  // namespace dftracer::utils::trace::table::detail
