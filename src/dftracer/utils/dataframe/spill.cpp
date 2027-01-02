// SPDX-License-Identifier: MIT
// The _advanced create functions take the tracked allocator.
#define ZSTD_STATIC_LINKING_ONLY
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/byte_writer.h>
#include <dftracer/utils/dataframe/internal/child_range.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/nested_view.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/ptr_hash.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/try_reserve.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>
#include <zstd.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <stdexcept>
#include <utility>

namespace dftracer::utils::dataframe::spill {

namespace {

template <class T>
void put_pod(ByteWriter& out, T v) {
    out.append(&v, sizeof(T));
}

// The bytes of a blob being read. A read past the end sets `bad` and gives
// zeros, so the reader checks once per column instead of once per field.
struct In {
    const std::uint8_t*& p;
    const std::uint8_t* end;
    bool bad = false;
};

template <class T>
T get_pod(In& in) {
    if (in.bad || static_cast<std::size_t>(in.end - in.p) < sizeof(T)) {
        in.bad = true;
        return T{};
    }
    T v;
    std::memcpy(&v, in.p, sizeof(T));
    in.p += sizeof(T);
    return v;
}

const std::uint8_t* take_bytes(In& in, std::size_t n) {
    if (in.bad || static_cast<std::size_t>(in.end - in.p) < n) {
        in.bad = true;
        return nullptr;
    }
    const std::uint8_t* start = in.p;
    in.p += n;
    return start;
}

dstd::Unexpected<dstd::Error> truncated_read() {
    return common::make_error<"spill: truncated read">(
        common::ErrorCode::Parse);
}

dstd::Unexpected<dstd::Error> short_run_read() {
    return common::make_error<"spill: short run read">(common::ErrorCode::Io);
}

// The error of a step, `what`, that the hard limit has no room for.
dstd::Unexpected<dstd::Error> no_room(std::size_t bytes,
                                      dstd::StringView what) {
    return dstd::Unexpected(
        dstd::Error::from_format<"spill: no memory for {} bytes to {}">(
            dstd::Condition::OutOfMemory, bytes, what));
}

std::size_t validity_size(std::int64_t rows) {
    return static_cast<std::size_t>((rows + 7) / 8);
}

// Writes the validity bitmap of the FLAT column `s`, which has nulls, to `to`.
// The bits past the last row are 0.
void write_validity(const dftu_series& s, void* to) {
    const std::int64_t n = s.length;
    auto* const bits = static_cast<std::uint8_t*>(to);
    std::memcpy(bits, s.validity.data(), validity_size(n));
    if (n % 8 != 0)
        bits[n / 8] &= static_cast<std::uint8_t>((1u << (n % 8)) - 1);
}

void release_use(void* context);

}  // namespace

bool is_in_part_file(const BufferView& view) {
    return view.block() && view.block().get()->is_released_by(release_use);
}

namespace {
void add_new_bytes(const dftu_series* c, BufferExtents& seen,
                   std::size_t& total) {
    auto add = [&](const BufferView& b) {
        if (!b.block() || is_in_part_file(b)) return;
        auto& extent = seen[b.data()];
        if (b.size() <= extent) return;
        total = dstd::bits::add_sat(total, b.size() - extent);
        extent = b.size();
    };
    add(c->data);
    add(c->offsets);
    add(c->validity);
    // Slices share an immutable list of data buffers. Walk it once.
    if (c->blobs && seen.try_emplace(c->blobs.get(), 0).second)
        for (const auto& b : *c->blobs) add(b);
    for (const auto& n : c->nested)
        if (n.series) add_new_bytes(n.series.get(), seen, total);
}
}  // namespace

std::size_t new_buffer_bytes(dstd::Span<const Series> cols,
                             BufferExtents& seen) {
    std::size_t total = 0;
    for (const Series& c : cols)
        if (c.valid()) add_new_bytes(c.handle(), seen, total);
    return total;
}

namespace {
// The bytes the rows of `h` hold. A slice of a FLAT text keeps the text before
// its rows too, which does not count.
std::size_t held_by_rows(const dftu_series& h) {
    if (h.encoding != Encoding::Flat)
        return static_cast<std::size_t>(dftu_series_buffer_bytes(&h));
    std::size_t total = h.validity.size() + h.offsets.size();
    total = dstd::bits::add_sat(total, is_text_field_type(h.type)
                                           ? text_bytes(h, 0, h.length)
                                           : h.data.size());
    for (const dftu_nested& n : h.nested)
        if (n.series)
            total = dstd::bits::add_sat(total, held_by_rows(*n.series));
    return total;
}
}  // namespace

std::size_t columns_bytes(dstd::Span<const Series> cols) {
    std::size_t total = 0;
    for (const Series& c : cols) {
        const std::int64_t n = c.length();
        const TypeId t = c.type();
        const bool nested = t == TypeId::List || t == TypeId::LargeList ||
                            t == TypeId::FixedSizeList || t == TypeId::Map ||
                            t == TypeId::Struct;
        if (nested && c.encoding() == Encoding::Constant) {
            // One value for every row, at its bytes once made flat.
            total = dstd::bits::add_sat<std::size_t>(
                total, dstd::bits::mul_sat<std::size_t>(
                           static_cast<std::size_t>(n),
                           static_cast<std::size_t>(
                               dftu_series_buffer_bytes(c.handle()))));
        } else if (c.encoding() == Encoding::Dictionary ||
                   c.encoding() == Encoding::View ||
                   c.encoding() == Encoding::Chunked ||
                   c.encoding() == Encoding::Selection || nested) {
            // A nested column's bytes are mostly in its children.
            total = dstd::bits::add_sat(total, held_by_rows(*c.handle()));
        } else if (c.encoding() == Encoding::Constant && n > 0 &&
                   (t == TypeId::String || t == TypeId::Binary ||
                    is_wide_offset_type(t))) {
            // One value for every row, at the bytes each row takes once
            // made flat.
            std::size_t one = 0;
            if (is_wide_offset_type(t)) {
                const std::int64_t* offs = c.offsets64();
                if (offs != nullptr)
                    one = static_cast<std::size_t>(offs[1] - offs[0]);
                one += sizeof(std::int64_t);
            } else {
                const std::int32_t* offs = dftu_series_offsets(c.handle());
                if (offs != nullptr)
                    one = static_cast<std::size_t>(offs[1] - offs[0]);
                one += sizeof(std::int32_t);
            }
            total = dstd::bits::add_sat<std::size_t>(
                total, dstd::bits::mul_sat<std::size_t>(
                           static_cast<std::size_t>(n), one));
        } else if (is_wide_offset_type(t)) {  // LargeString / LargeBinary
            const std::int64_t* offs = c.offsets64();
            total = dstd::bits::add_sat<std::size_t>(
                total, static_cast<std::size_t>(n + 1) * sizeof(std::int64_t) +
                           (n > 0 && offs != nullptr
                                ? static_cast<std::size_t>(offs[n] - offs[0])
                                : 0));
        } else if (t == TypeId::String || t == TypeId::Binary) {
            const std::int32_t* offs = dftu_series_offsets(c.handle());
            total = dstd::bits::add_sat<std::size_t>(
                total, static_cast<std::size_t>(n + 1) * sizeof(std::int32_t) +
                           (n > 0 && offs != nullptr
                                ? static_cast<std::size_t>(offs[n] - offs[0])
                                : 0));
        } else if (t == TypeId::FixedSizeBinary) {
            total = dstd::bits::add_sat<std::size_t>(
                total, dstd::bits::mul_sat<std::size_t>(
                           static_cast<std::size_t>(n),
                           static_cast<std::size_t>(
                               dftu_series_fixed_size(c.handle()))));
        } else {
            total = dstd::bits::add_sat<std::size_t>(total, buffer_bytes(t, n));
        }
    }
    return total;
}

namespace {

// Cursor replaying a Spool: in-memory morsels first, then the spilled run.
class SpoolReader : public Cursor {
   public:
    // With `held`, the bytes of `mem`, each morsel of it goes as it is read.
    SpoolReader(dstd::Vector<Morsel>* mem, dstd::SharedPtr<Reader> disk,
                const dstd::Vector<std::uint64_t>* offsets, std::size_t* held)
        : mem_(mem), disk_(std::move(disk)), offsets_(offsets), held_(held) {}
    // Other spools can keep the reader of a shared file for long.
    ~SpoolReader() override {
        if (disk_) disk_->drop_buffer();
    }
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        MorselResult mem;
        if (try_next(max_rows, mem)) co_return std::move(mem);
        if (at_ == offsets_->size()) co_return dstd::nullopt;
        const auto sought = disk_->seek((*offsets_)[at_]);
        if (!sought) co_return sought.error();
        auto reading = disk_->next(max_rows);
        MorselResult read = co_await std::move(reading);
        // A read that failed can be tried again.
        if (read) ++at_;
        co_return read;
    }

    // True only while replaying the in-memory prefix, which shares buffers and
    // never suspends. Once that is drained the run continues on disk, where
    // next() must do the awaiting.
    bool try_next(std::int64_t, MorselResult& out) override {
        if (pos_ >= mem_->size()) return false;
        Morsel& m = (*mem_)[pos_++];
        if (held_) {
            *held_ -= columns_bytes(m.columns);
            out = std::move(m);
            m.rows = 0;
            return true;
        }
        Morsel o;
        o.rows = m.rows;
        o.columns.reserve(m.columns.size());
        for (const Series& c : m.columns) o.columns.push_back(c.share());
        out = std::move(o);
        return true;
    }

   private:
    dstd::Vector<Morsel>* mem_;
    std::size_t pos_ = 0;
    dstd::SharedPtr<Reader> disk_;
    const dstd::Vector<std::uint64_t>* offsets_;
    std::size_t at_ = 0;
    std::size_t* held_;
};

// Cursor replaying two spool cursors in turn, the first to its end.
class SpoolRunPair : public Cursor {
   public:
    SpoolRunPair(dstd::UniquePtr<Cursor> first, dstd::UniquePtr<Cursor> second)
        : first_(std::move(first)), second_(std::move(second)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (first_) {
            auto result = co_await first_->next(max_rows);
            if (!result || *result) co_return std::move(result);
            first_.reset();
        }
        co_return co_await second_->next(max_rows);
    }

   private:
    dstd::UniquePtr<Cursor> first_;
    dstd::UniquePtr<Cursor> second_;
};

// Cursor replaying a Spool backwards: the spilled morsels from the last, then
// the in-memory ones from the last.
class SpoolReverseReader : public Cursor {
   public:
    SpoolReverseReader(const dstd::Vector<Morsel>* mem,
                       dstd::SharedPtr<Reader> disk,
                       dstd::Vector<std::uint64_t> offsets)
        : mem_(mem),
          offsets_(std::move(offsets)),
          left_(mem->size()),
          disk_(std::move(disk)) {}
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (!offsets_.empty()) {
            const auto sought = disk_->seek(offsets_.back());
            if (!sought) co_return sought.error();
            auto reading = disk_->next(max_rows);
            MorselResult read = co_await std::move(reading);
            if (read) offsets_.pop_back();
            co_return read;
        }
        if (left_ == 0) co_return dstd::nullopt;
        const Morsel& m = (*mem_)[--left_];
        Morsel o;
        o.rows = m.rows;
        o.columns.reserve(m.columns.size());
        for (const Series& c : m.columns) o.columns.push_back(c.share());
        co_return std::move(o);
    }

   private:
    const dstd::Vector<Morsel>* mem_;
    dstd::Vector<std::uint64_t> offsets_;
    std::size_t left_;
    dstd::SharedPtr<Reader> disk_;
};

}  // namespace

namespace {

// The first byte holds the JSON flag in bit 0, in bit 1 that a name follows
// the time zone, so an unnamed column keeps its bytes, and in bit 2 the
// untyped flag.
constexpr std::uint8_t TRAILER_JSON = 1;
constexpr std::uint8_t TRAILER_NAMED = 2;
constexpr std::uint8_t TRAILER_UNTYPED = 4;

void put_series_trailer(ByteWriter& out, const Series& s) {
    const dftu_series& h = *s.handle();
    const dstd::StringView name = s.name();
    put_pod<std::uint8_t>(
        out,
        static_cast<std::uint8_t>(
            (h.json() ? TRAILER_JSON : 0) | (name.empty() ? 0 : TRAILER_NAMED) |
            (h.params.is_untyped(h.type) ? TRAILER_UNTYPED : 0)));
    put_pod<std::int32_t>(out, static_cast<std::int32_t>(h.time_unit()));
    put_pod<std::uint32_t>(out,
                           static_cast<std::uint32_t>(h.timezone().size()));
    out.append(h.timezone().data(), h.timezone().size());
    if (name.empty()) return;
    put_pod<std::uint32_t>(out, static_cast<std::uint32_t>(name.size()));
    out.append(name.data(), name.size());
}

// Offsets are written from 0, so a slice that shares its parent's buffers
// costs only its own bytes.
template <class Off>
void put_offsets(ByteWriter& out, const Off* offs, std::int64_t n) {
    char* to = out.extend(static_cast<std::size_t>(n + 1) * sizeof(Off));
    if (to == nullptr) return;
    for (std::int64_t i = 0; i <= n; ++i, to += sizeof(Off)) {
        const Off from_0 = n > 0 ? static_cast<Off>(offs[i] - offs[0]) : Off{0};
        std::memcpy(to, &from_0, sizeof(Off));
    }
}

template <class Off>
void put_offsets_and_data(ByteWriter& out, const Off* offs, std::int64_t n,
                          const std::uint8_t* data) {
    const std::int64_t nbytes = n > 0 ? offs[n] - offs[0] : 0;
    put_pod<std::int64_t>(out, nbytes);
    put_offsets(out, offs, n);
    if (nbytes > 0)
        out.append(data + offs[0], static_cast<std::size_t>(nbytes));
}

// The offsets of the list column `s` and the values between them.
template <class Off>
dstd::Result<void> put_list(ByteWriter& out, const Series& s, const Off* offs) {
    const std::int64_t n = s.length();
    put_offsets(out, offs, n);
    const std::int64_t first = n > 0 ? offs[0] : 0;
    const std::int64_t end = n > 0 ? offs[n] : 0;
    DFTRACER_UTILS_TRY(
        const Series values,
        (child_range<false, "spill: cannot gather a {} list child">(
            s.child(0), first, end - first)));
    return put_series(out, values);
}

// The values, offsets and validity of `c` once it is FLAT.
std::size_t flat_size(const Series& c) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    const dftu_series& h = *c.handle();
    const auto rows = static_cast<std::size_t>(h.length);
    const std::size_t bits = (rows + 7) / 8;
    if (is_text_field_type(h.type)) {
        const std::size_t text = text_bytes(h, 0, h.length);
        const bool is_wide =
            is_wide_offset_type(h.type) || !fits_int32_offsets(text);
        const std::size_t offsets =
            (rows + 1) *
            (is_wide ? sizeof(std::int64_t) : sizeof(std::int32_t));
        return add_sat(text, offsets + bits);
    }
    if (const auto w = byte_width(h.type, h.fixed_size()))
        return add_sat(mul_sat(rows, *w), bits);
    return add_sat(flat_bytes(c), bits);
}

}  // namespace

std::size_t encoded_bytes(const Series& s) {
    using dstd::bits::add_sat;
    // The type, the counts, the parameters and the trailer.
    constexpr std::size_t FIXED = 64;
    const dftu_series& h = *s.handle();
    const std::size_t head = FIXED + h.timezone().size() + s.name().size();
    if (!s.is_flat() || !is_nested(h.type)) return add_sat(head, flat_size(s));
    const auto rows = static_cast<std::size_t>(h.length);
    std::size_t bytes = head + rows / 8 + (rows + 1) * sizeof(std::int64_t);
    for (const dftu_nested& n : h.nested)
        bytes = add_sat(
            bytes, n.name.size() + encoded_bytes(Series{
                                       dftu_series_share(n.series.get())}));
    return bytes;
}

dstd::Result<void> put_series(ByteWriter& out, const Series& s_in) {
    DFTRACER_UTILS_TRY(const Series s, try_materialize(*s_in.handle()));
    const TypeId t = s.type();
    const std::int64_t n = s.length();
    const std::int64_t nulls = s.null_count();
    put_pod<std::int32_t>(out, static_cast<std::int32_t>(t));
    put_pod<std::int64_t>(out, n);
    put_pod<std::int64_t>(out, nulls);
    if (nulls > 0)
        if (char* const to = out.extend(validity_size(n)))
            write_validity(*s.handle(), to);
    if (t == TypeId::FixedSizeList) {
        const std::int32_t width = s.handle()->fixed_size();
        put_pod<std::int32_t>(out, width);
        DFTRACER_UTILS_TRY(
            const Series values,
            (child_range<false, "spill: cannot gather a {} list child">(
                s.child(0), 0, n * width)));
        DFTRACER_UTILS_TRY_VOID(put_series(out, values));
        put_series_trailer(out, s);
        return out.state();
    }
    if (t == TypeId::List || t == TypeId::LargeList || t == TypeId::Map) {
        DFTRACER_UTILS_TRY_VOID(t == TypeId::LargeList
                                    ? put_list(out, s, s.offsets64())
                                    : put_list(out, s, s.offsets()));
        put_series_trailer(out, s);
        return out.state();
    }
    if (t == TypeId::Struct) {
        const std::int64_t fields = s.num_children();
        put_pod<std::int32_t>(out, static_cast<std::int32_t>(fields));
        for (std::int64_t i = 0; i < fields; ++i) {
            const dstd::String name = s.field_name(i);
            put_pod<std::uint32_t>(out,
                                   static_cast<std::uint32_t>(name.size()));
            out.append(name.data(), name.size());
            DFTRACER_UTILS_TRY_VOID(put_series(out, s.child(i)));
        }
        put_series_trailer(out, s);
        return out.state();
    }
    if (t == TypeId::Decimal128 || t == TypeId::Decimal256) {
        // read_f64 divides by 10^decimal_scale, so it must round-trip too.
        const DataType dt = s.data_type();
        put_pod<std::int32_t>(out, dt.decimal_precision());
        put_pod<std::int32_t>(out, dt.decimal_scale());
        out.append(dftu_series_data(s.handle()), buffer_bytes(t, n));
    } else if (t == TypeId::FixedSizeBinary) {
        const std::int32_t width = dftu_series_fixed_size(s.handle());
        put_pod<std::int32_t>(out, width);
        out.append(
            dftu_series_data(s.handle()),
            static_cast<std::size_t>(n) * static_cast<std::size_t>(width));
    } else if (is_wide_offset_type(t)) {  // LargeString / LargeBinary
        put_offsets_and_data(
            out, s.offsets64(), n,
            static_cast<const std::uint8_t*>(dftu_series_data(s.handle())));
    } else if (!byte_width(t)) {  // String / Binary
        put_offsets_and_data(
            out, dftu_series_offsets(s.handle()), n,
            static_cast<const std::uint8_t*>(dftu_series_data(s.handle())));
    } else {
        const std::size_t bytes = buffer_bytes(t, n);
        out.append(dftu_series_data(s.handle()), bytes);
    }
    put_series_trailer(out, s);
    return out.state();
}

namespace {

dstd::Result<Series> get_series_data(In& in);

// A FLAT column of `n` rows that has no values yet and, when there are nulls, a
// copy of the validity bits read for it.
dstd::Result<Series> without_values(TypeId type, std::int64_t n,
                                    const std::uint8_t* validity,
                                    std::int64_t nulls) {
    Series s{new dftu_series()};
    dftu_series& h = *s.handle();
    h.type = type;
    h.encoding = Encoding::Flat;
    h.length = n;
    if (validity == nullptr) return s;
    DFTRACER_UTILS_TRY(h.validity, try_copy_buffer(validity, validity_size(n)));
    h.null_count = nulls;
    return s;
}

dstd::Result<Series> get_series_in(In& in) {
    auto data = get_series_data(in);
    if (!data) return data;
    Series s = std::move(*data);
    const std::uint8_t flags = get_pod<std::uint8_t>(in);
    const bool json = (flags & TRAILER_JSON) != 0;
    const auto unit = static_cast<TimeUnit>(get_pod<std::int32_t>(in));
    const auto zone_bytes = get_pod<std::uint32_t>(in);
    const auto* zone = take_bytes(in, zone_bytes);
    std::uint32_t name_bytes = 0;
    const std::uint8_t* name = nullptr;
    if ((flags & TRAILER_NAMED) != 0) {
        name_bytes = get_pod<std::uint32_t>(in);
        name = take_bytes(in, name_bytes);
    }
    if (in.bad) return truncated_read();
    dftu_series* h = s.handle();
    if (name_bytes > 0)
        h->name = dstd::SharedString{
            dstd::StringView{reinterpret_cast<const char*>(name), name_bytes}};
    h->set_json(json);
    h->params.set_untyped(h->type, (flags & TRAILER_UNTYPED) != 0);
    h->set_time_unit(unit);
    h->set_timezone(
        dstd::StringView(reinterpret_cast<const char*>(zone), zone_bytes));
    return s;
}

}  // namespace

dstd::Result<Series> get_series(const std::uint8_t*& p,
                                const std::uint8_t* end) {
    In in{p, end};
    return get_series_in(in);
}

namespace {

dstd::Result<Series> get_series_data(In& in) {
    const auto type = static_cast<TypeId>(get_pod<std::int32_t>(in));
    const std::int64_t n = get_pod<std::int64_t>(in);
    const std::int64_t nulls = get_pod<std::int64_t>(in);
    if (in.bad) return truncated_read();
    const std::uint8_t* validity = nullptr;
    if (nulls > 0) validity = take_bytes(in, validity_size(n));
    if (in.bad) return truncated_read();
    DFTRACER_UTILS_TRY(Series s, without_values(type, n, validity, nulls));
    dftu_series* const col = s.handle();
    if (type == TypeId::FixedSizeList) {
        const auto width = get_pod<std::int32_t>(in);
        if (in.bad) return truncated_read();
        auto child = get_series_in(in);
        if (!child) return child;
        col->set_fixed_size(width);
        col->set_child(adopt_series(child->release()));
        return s;
    }
    if (type == TypeId::List || type == TypeId::LargeList ||
        type == TypeId::Map) {
        const bool wide = type == TypeId::LargeList;
        const std::size_t width =
            wide ? sizeof(std::int64_t) : sizeof(std::int32_t);
        const std::size_t off_bytes = static_cast<std::size_t>(n + 1) * width;
        const std::uint8_t* offs = take_bytes(in, off_bytes);
        if (in.bad) return truncated_read();
        auto child = get_series_in(in);
        if (!child) return child;
        DFTRACER_UTILS_TRY(col->offsets, try_copy_buffer(offs, off_bytes));
        col->set_child(adopt_series(child->release()));
        return s;
    }
    if (type == TypeId::Struct) {
        const auto fields = get_pod<std::int32_t>(in);
        if (in.bad) return truncated_read();
        for (std::int32_t i = 0; i < fields; ++i) {
            const auto name_bytes = get_pod<std::uint32_t>(in);
            const auto* name = take_bytes(in, name_bytes);
            if (in.bad) return truncated_read();
            dstd::String field(reinterpret_cast<const char*>(name), name_bytes);
            auto child = get_series_in(in);
            if (!child) return child;
            col->nested.push_back(
                {adopt_series(child->release()), std::move(field)});
        }
        return s;
    }
    if (type == TypeId::Decimal128 || type == TypeId::Decimal256) {
        const std::int32_t precision = get_pod<std::int32_t>(in);
        const std::int32_t scale = get_pod<std::int32_t>(in);
        const std::size_t bytes = buffer_bytes(type, n);
        const std::uint8_t* data = take_bytes(in, bytes);
        if (in.bad) return truncated_read();
        col->set_decimal(precision, scale);
        DFTRACER_UTILS_TRY(col->data, try_copy_buffer(data, bytes));
        return s;
    }
    if (type == TypeId::FixedSizeBinary) {
        const std::int32_t width = get_pod<std::int32_t>(in);
        const std::size_t bytes =
            static_cast<std::size_t>(n) * static_cast<std::size_t>(width);
        const std::uint8_t* data = take_bytes(in, bytes);
        if (in.bad) return truncated_read();
        col->set_fixed_size(width);
        DFTRACER_UTILS_TRY(col->data, try_copy_buffer(data, bytes));
        return s;
    }
    if (is_wide_offset_type(type) || !byte_width(type)) {
        // String, Binary, LargeString and LargeBinary. The offsets sit at any
        // byte of the blob, so they are copied, never read in place.
        const std::size_t width = is_wide_offset_type(type)
                                      ? sizeof(std::int64_t)
                                      : sizeof(std::int32_t);
        const std::int64_t nbytes = get_pod<std::int64_t>(in);
        const std::size_t off_bytes = static_cast<std::size_t>(n + 1) * width;
        const std::uint8_t* offs = take_bytes(in, off_bytes);
        const std::uint8_t* data =
            take_bytes(in, static_cast<std::size_t>(nbytes));
        if (in.bad) return truncated_read();
        DFTRACER_UTILS_TRY(col->offsets, try_copy_buffer(offs, off_bytes));
        DFTRACER_UTILS_TRY(
            col->data, try_copy_buffer(data, static_cast<std::size_t>(nbytes)));
        return s;
    }
    const std::size_t bytes = buffer_bytes(type, n);
    const std::uint8_t* data = take_bytes(in, bytes);
    if (in.bad) return truncated_read();
    DFTRACER_UTILS_TRY(col->data, try_copy_buffer(data, bytes));
    return s;
}

}  // namespace

namespace {

constexpr std::size_t REGION_ALIGN = 64;

// Small parts share a mapping of up to this size, since a process has a limited
// number of mappings (65530 on Linux).
constexpr std::uint64_t SEGMENT_BYTES = std::uint64_t{4} << 20;
// The first mapping of a file. Each later one is as large as the file until
// then, since macOS writes zeros to the disk where a file grows.
constexpr std::uint64_t FIRST_SEGMENT_BYTES = std::uint64_t{64} << 10;

struct SegmentUse : dftracer::utils::dstd::HeapObject {
    dstd::SharedPtr<const PartFile::Segment> segment;
};

void release_use(void* context) { delete static_cast<SegmentUse*>(context); }

// The `bytes` bytes from `at` of the file in `segment`, which keep it mapped.
BufferView window_of(dstd::SharedPtr<const PartFile::Segment> segment,
                     std::uint64_t at, std::size_t bytes) {
    auto* const start =
        static_cast<std::uint8_t*>(segment->addr) + (at - segment->at);
    return BufferView(memory::Block::borrow(
        start, bytes, release_use, new SegmentUse{{}, std::move(segment)}));
}

// Maps the `bytes` bytes of `file`, a file of `part`, from the page at `from`
// on.
dstd::Result<dstd::SharedPtr<const PartFile::Segment>> map_file(
    const dstd::File& file, const common::SpillPart& part, std::uint64_t from,
    std::size_t bytes) {
    void* const map = ::mmap(nullptr, bytes, PROT_READ, MAP_SHARED,
                             file.native_handle(), static_cast<off_t>(from));
    const int error = map == MAP_FAILED
                          ? errno
                          : common::detail::fake_errno(
                                common::detail::SpillStep::Map, part.dir);
    if (error == 0)
        return dstd::SharedPtr<const PartFile::Segment>(
            dstd::make_shared<PartFile::Segment>(map, bytes, from,
                                                 part.charge));
    if (map != MAP_FAILED) ::munmap(map, bytes);
    return common::spill_error("map a file in", part.dir,
                               dstd::internal::errno_error(error, "mmap"));
}

// The end of the segment at `from` of a file with `end` bytes: at least `end`,
// and past it no further than the largest file the process may make.
std::uint64_t segment_end(std::uint64_t from, std::uint64_t end) {
    std::uint64_t whole =
        from + std::clamp(end, FIRST_SEGMENT_BYTES, SEGMENT_BYTES);
    rlimit limit{};
    if (::getrlimit(RLIMIT_FSIZE, &limit) != 0) return end;
    if (limit.rlim_cur != RLIM_INFINITY)
        whole = std::min(whole, static_cast<std::uint64_t>(limit.rlim_cur));
    return std::max(end, whole);
}

struct Piece {
    std::size_t bytes = 0;
    std::size_t at = 0;
    // The bytes when they are in a file already.
    BufferView in_file;
};

// The bytes that one append() writes, each piece at REGION_ALIGN.
struct Region {
    dstd::Vector<dstd::ByteView> blocks;
    std::size_t bytes = 0;

    void place(Piece& p, const BufferView& from, std::size_t at,
               std::size_t n) {
        static constexpr char PADDING[REGION_ALIGN] = {};
        p.bytes = n;
        if (n == 0) return;
        if (is_in_part_file(from)) {
            p.in_file = from.slice(at, n);
            return;
        }
        p.at = bytes;
        blocks.emplace_back(reinterpret_cast<const char*>(from.data()) + at, n);
        bytes = dstd::bits::align_up(bytes + n, REGION_ALIGN);
        if (const std::size_t gap = bytes - p.at - n; gap != 0)
            blocks.emplace_back(PADDING, gap);
    }
};

struct ColumnPlan {
    // The column to write, null for one that stays as it is.
    const dftu_series* from = nullptr;
    // The owner of `from` when it is not a part of the input.
    Series made;
    // Whether the values behind the rows of `from` stay in memory.
    bool is_shared = false;
    Piece text, validity, offsets, data;
    BufferView bits, rebased_offsets;
    // One for each child of a nested column.
    dstd::Vector<ColumnPlan> children;
};

bool is_whole_in_part_file(const dftu_series& s) {
    const auto is_there = [](const BufferView& b) {
        return b.size() == 0 || is_in_part_file(b);
    };
    return (s.is_chunked() || is_there(s.data)) && is_there(s.offsets) &&
           is_there(s.validity) &&
           (!s.blobs || std::ranges::all_of(*s.blobs, is_there)) &&
           std::ranges::all_of(s.nested, [](const dftu_nested& n) {
               return is_whole_in_part_file(*n.series);
           });
}

// Whether every level of the nested column `s` is FLAT or a dictionary, so that
// it goes to a file with no copy of its values.
bool has_flat_levels(const dftu_series& s) {
    if (s.encoding == Encoding::Dictionary)
        return s.length == 0 || s.data.block();
    if (s.encoding != Encoding::Flat) return false;
    return !is_nested(s.type) ||
           (child_rows_of(s, 0, s.length).has_value() &&
            std::ranges::all_of(s.nested, [](const dftu_nested& n) {
                return has_flat_levels(*n.series);
            }));
}

dstd::Result<void> plan_validity(ColumnPlan& cp, Region& region) {
    const dftu_series& s = *cp.from;
    if (dftu_series_null_count(&s) == 0) return {};
    const std::size_t bytes = validity_size(s.length);
    if (is_in_part_file(s.validity)) {
        region.place(cp.validity, s.validity, 0, bytes);
        return {};
    }
    DFTRACER_UTILS_TRY(cp.bits, try_make_buffer(bytes));
    write_validity(s, writable(cp.bits));
    region.place(cp.validity, cp.bits, 0, bytes);
    return {};
}

// Places the buffers of the FLAT column `cp.from`, which has rows and is not
// nested.
dstd::Result<void> plan_values(ColumnPlan& cp, Region& region) {
    const dftu_series& s = *cp.from;
    const std::int64_t n = s.length;
    DFTRACER_UTILS_TRY_VOID(plan_validity(cp, region));
    std::size_t first = 0;
    std::size_t bytes = 0;
    const auto place_offsets = [&](const auto* offs) -> dstd::Result<void> {
        first = static_cast<std::size_t>(offs[0]);
        bytes = static_cast<std::size_t>(offs[n] - offs[0]);
        const BufferView* from = &s.offsets;
        if (first != 0) {
            DFTRACER_UTILS_TRY(cp.rebased_offsets, offsets_from_zero(offs, n));
            from = &cp.rebased_offsets;
        }
        region.place(cp.offsets, *from, 0, offsets_bytes(s.type, n));
        return {};
    };
    if (is_wide_offset_type(s.type)) {
        DFTRACER_UTILS_TRY_VOID(place_offsets(dftu_series_offsets64(&s)));
    } else if (is_text_field_type(s.type)) {
        DFTRACER_UTILS_TRY_VOID(place_offsets(dftu_series_offsets(&s)));
    } else if (s.type == TypeId::FixedSizeBinary) {
        bytes = static_cast<std::size_t>(n) *
                static_cast<std::size_t>(s.fixed_size());
    } else {
        bytes = buffer_bytes(s.type, n);
    }
    region.place(cp.data, s.data, first, bytes);
    return {};
}

// Places the buffers of `s` and of each level below it. See has_flat_levels().
dstd::Result<void> plan_levels(const dftu_series& s, ColumnPlan& cp,
                               Region& region) {
    if (s.length == 0) return {};
    if (s.encoding == Encoding::Dictionary) {
        cp.made = Series{dftu_series_dictionary_codes(&s)};
        cp.from = cp.made.handle();
        cp.is_shared = true;
        return plan_values(cp, region);
    }
    cp.from = &s;
    if (!is_nested(s.type)) return plan_values(cp, region);
    if (!is_own_slice(s)) {
        // The slice starts its offsets and its children at 0. The labels, which
        // the file does not keep, may have none.
        const Series rows = Series{dftu_series_share(&s)}.without_index();
        DFTRACER_UTILS_TRY(cp.made, try_slice(*rows.handle(), 0, s.length));
        cp.from = cp.made.handle();
        if (cp.from == nullptr) return {};
    }
    DFTRACER_UTILS_TRY_VOID(plan_validity(cp, region));
    if (cp.from->offsets.block())
        region.place(cp.offsets, cp.from->offsets, 0,
                     offsets_bytes(s.type, s.length));
    cp.children = dstd::Vector<ColumnPlan>(cp.from->nested.size());
    for (std::size_t i = 0; i < cp.children.size(); ++i)
        DFTRACER_UTILS_TRY_VOID(
            plan_levels(*cp.from->nested[i].series, cp.children[i], region));
    return {};
}

// The column of `cp` over the written `region`, for the column `original` that
// it was made of.
dftu_series* mapped_column(const ColumnPlan& cp, const dftu_series& original,
                           const BufferView& region) {
    const auto window = [&](const Piece& p) -> BufferView {
        if (p.bytes == 0) return new_buffer(0);
        if (p.in_file.block()) return p.in_file;
        return region.slice(p.at, p.bytes);
    };
    const dftu_series& h = *cp.from;
    auto* col = new dftu_series();
    col->type = h.type;
    col->length = h.length;
    col->encoding = h.encoding;
    if (h.blobs)
        col->blobs = dstd::make_shared<const dstd::Vector<BufferView>>(
            h.blobs->size(), window(cp.text));
    col->null_count = h.null_count;
    col->params = h.params;
    if (!is_nested(h.type)) col->data = window(cp.data);
    if (cp.offsets.bytes != 0) col->offsets = window(cp.offsets);
    if (cp.validity.bytes != 0) col->validity = window(cp.validity);
    col->nested.reserve(cp.children.size());
    for (std::size_t i = 0; i < cp.children.size(); ++i) {
        const dftu_nested& child = h.nested[i];
        col->nested.push_back({cp.children[i].from
                                   ? adopt_series(mapped_column(
                                         cp.children[i], *child.series, region))
                                   : child.series,
                               child.name});
    }
    if (cp.is_shared) restore_shared(*col, original);
    return col;
}

// The views of a VIEW column, or the row numbers of a selection over one, when
// a flat copy of `c` would take far more than it holds in memory, else an
// invalid Series.
Series repeated_views(const Series& c) {
    constexpr std::size_t FAR_ABOVE = 8;
    constexpr std::int32_t VIEW_BYTES = 16;
    const dftu_series& h = *c.handle();
    const bool is_selection = h.encoding == Encoding::Selection && h.child();
    if ((is_selection ? h.child()->encoding : h.encoding) != Encoding::View ||
        flat_bytes(c) / FAR_ABOVE <=
            static_cast<std::size_t>(dftu_series_buffer_bytes(&h)))
        return Series{};
    Series rows =
        flat_over(is_selection ? TypeId::Int64 : TypeId::FixedSizeBinary,
                  h.data, h.length);
    if (!is_selection) rows.handle()->set_fixed_size(VIEW_BYTES);
    rows.handle()->null_count = h.null_count;
    rows.handle()->validity = h.validity;
    return rows;
}

bool is_one_text(const Series& c) {
    if (c.encoding() != Encoding::View || c.length() < 2 || c.null_count() != 0)
        return false;
    const auto first = c.string_at(0);
    std::int64_t row = 1;
    while (row < c.length() && c.string_at(row) == first) ++row;
    return row == c.length();
}

// The rows of `c`, all one text, as views of one copy of it.
dstd::Result<Series> views_of_one_text(const Series& c) {
    DFTRACER_UTILS_TRY(Series one,
                       try_slice(*c.without_index().handle(), 0, 1));
    DFTRACER_UTILS_TRY(one, try_materialize(*one.handle()));
    ViewBuilder views;
    views.reserve(c.length());
    // The text is at the start of its buffer, so no row makes a copy of it.
    for (std::int64_t i = 0; i < c.length(); ++i)
        (void)views.append_row(*one.handle(), 0);
    Series out = views.finish(c.type(), c.is_json());
    adopt_type_from(*out.handle(), *c.handle());
    return out;
}

}  // namespace

void restore_shared(dftu_series& codes, const dftu_series& original) {
    adopt_type_from(codes, original);
    if (codes.is_chunked()) {
        codes.null_count = 0;
        for (auto& chunk : codes.nested) {
            restore_shared(*chunk.series, original);
            codes.null_count += dftu_series_null_count(chunk.series.get());
        }
    } else {
        codes.encoding = original.encoding;
        codes.arrow_dictionary = original.arrow_dictionary;
        codes.blobs = original.blobs;
        codes.set_child(original.child());
    }
}

PartFile::PartFile(dstd::UniquePtr<common::SpillFile> file)
    : file_(std::move(file)) {}

dstd::Result<dstd::UniquePtr<PartFile>> PartFile::create() {
    auto file = common::SpillFile::create();
    if (!file) return file.error();
    return dstd::make_unique<PartFile>(std::move(*file));
}

PartFile::~PartFile() = default;

PartFile::Segment::~Segment() { ::munmap(addr, bytes); }

dstd::Result<dstd::SharedPtr<const PartFile::Segment>> PartFile::map_segment(
    const dstd::SharedPtr<const common::SpillPart>& part, std::uint64_t base,
    std::uint64_t end) {
    const long page_size = ::sysconf(_SC_PAGESIZE);
    const std::uint64_t page =
        page_size > 0 ? static_cast<std::uint64_t>(page_size) : 4096;
    const std::uint64_t from = base / page * page;
    coro::BlockingRegion blocking;
    // What a mapping shows of pages the file gets later is unspecified, so the
    // file has its size first. The end is a hole until parts are written.
    std::uint64_t to = segment_end(from, end);
    auto resized = part->file.resize(to);
    if (!resized && to != end) {
        to = end;
        resized = part->file.resize(to);
    }
    if (!resized)
        return common::spill_error("extend a file in", part->dir,
                                   resized.error());
    auto mapped =
        map_file(part->file, *part, from, static_cast<std::size_t>(to - from));
    if (!mapped && to != end)
        mapped = map_file(part->file, *part, from,
                          static_cast<std::size_t>(end - from));
    return mapped;
}

dstd::Result<dstd::Vector<BufferView>> PartFile::widen_offsets(
    dstd::Span<const dftu_series* const> texts) {
    DFTRACER_UTILS_TRY(BufferView spare, try_make_buffer(SPOOL_WRITE_BYTES));
    const common::SpillFile::StopCheck never{};
    const BufferWriter::Move move{{writable(spare), spare.size()}, never};
    DFTRACER_UTILS_TRY(BufferWriter out,
                       BufferWriter::try_make(SPOOL_WRITE_BYTES));
    constexpr std::int32_t NO_ROWS = 0;
    for (const dftu_series* text : texts) {
        const std::int32_t* from =
            text->length > 0 ? dftu_series_offsets(text) : &NO_ROWS;
        DFTRACER_UTILS_TRY_VOID(out.put_offsets<std::int64_t>(
            from, text->length + 1, std::int64_t{0}, move));
    }
    DFTRACER_UTILS_TRY(const BufferView all, out.finish(move));
    dstd::Vector<BufferView> each;
    each.reserve(texts.size());
    std::size_t at = 0;
    for (const dftu_series* text : texts) {
        const std::size_t bytes =
            offsets_bytes(TypeId::LargeString, text->length);
        each.push_back(all.slice(at, bytes));
        at += bytes;
    }
    return each;
}

dstd::Result<BufferWriter> BufferWriter::try_make(std::size_t block,
                                                  bool closes) {
    DFTRACER_UTILS_TRY(BufferView wait, try_make_buffer(block));
    return BufferWriter(std::move(wait), closes);
}

dstd::Result<void> BufferWriter::put(dstd::ByteView bytes, const Move& move) {
    while (!bytes.empty()) {
        const std::size_t n = std::min(bytes.size(), room());
        if (n == wait_.size()) {
            DFTRACER_UTILS_TRY_VOID(write(bytes.subspan(0, n), move));
        } else {
            std::memcpy(next(), bytes.data(), n);
            DFTRACER_UTILS_TRY_VOID(wrote(n, move));
        }
        bytes = bytes.subspan(n);
    }
    return {};
}

dstd::Result<void> BufferWriter::flush(const Move& move) {
    const std::size_t n = std::exchange(used_, 0);
    return write({wait_.data(), n}, move);
}

dstd::Result<void> BufferWriter::write(dstd::ByteView block, const Move& move) {
    if (move.stop) DFTRACER_UTILS_TRY_VOID(move.stop());
    coro::BlockingRegion blocking;
    if (!file_) {
        DFTRACER_UTILS_TRY(
            file_, common::SpillFile::create(common::SpillFile::Name::Kept));
    }
    const auto at = file_->append_whole(block, move);
    if (!at) return at.error();
    return closes_ ? file_->close() : dstd::Result<void>{};
}

dstd::Result<BufferView> BufferWriter::finish(const Move& move) {
    if (!file_) {
        DFTRACER_UTILS_TRY(BufferView out,
                           try_copy_buffer(wait_.data(), used_));
        wait_ = {};
        return out;
    }
    if (used_ != 0) DFTRACER_UTILS_TRY_VOID(flush(move));
    wait_ = {};
    coro::BlockingRegion blocking;
    DFTRACER_UTILS_TRY_VOID(file_->close());
    DFTRACER_UTILS_TRY(const dstd::File in, file_->open_whole());
    const auto bytes = static_cast<std::size_t>(file_->size());
    DFTRACER_UTILS_TRY(auto mapped,
                       map_file(in, *file_->place(0).part, 0, bytes));
    // The mapping keeps the bytes and their charge.
    file_.reset();
    return window_of(std::move(mapped), 0, bytes);
}

dstd::Result<dstd::Vector<Series>> PartFile::append(
    dstd::Span<const Series> cols) {
    dstd::Vector<ColumnPlan> plans(cols.size());
    Region region;
    // Four pieces for each column, with a gap after each.
    region.blocks.reserve(8 * plans.size());
    for (std::size_t i = 0; i < cols.size(); ++i) {
        const Series& c = cols[i];
        const dftu_series& h = *c.handle();
        ColumnPlan& cp = plans[i];
        if (c.length() == 0 || c.encoding() == Encoding::Constant ||
            is_whole_in_part_file(h))
            continue;
        if (is_nested(c.type()) || c.encoding() == Encoding::Dictionary) {
            if (has_flat_levels(h))
                DFTRACER_UTILS_TRY_VOID(plan_levels(h, cp, region));
            continue;
        }
        if (is_one_text(c)) {
            DFTRACER_UTILS_TRY(cp.made, views_of_one_text(c));
            cp.from = cp.made.handle();
            const dftu_series& views = *cp.from;
            if (!views.blobs->empty())
                region.place(cp.text, views.blobs->front(), 0,
                             views.blobs->front().size());
            region.place(cp.data, views.data, 0, views.data.size());
            continue;
        }
        cp.made = repeated_views(c);
        cp.is_shared = cp.made.valid();
        if (!cp.is_shared) {
            DFTRACER_UTILS_TRY(cp.made, try_materialize(h));
        }
        cp.from = cp.made.handle();
        DFTRACER_UTILS_TRY_VOID(plan_values(cp, region));
    }

    dstd::Vector<Series> out;
    out.reserve(cols.size());
    if (region.bytes == 0) {
        for (const Series& c : cols) out.push_back(c.share());
        return out;
    }
    const auto wrote = [&] {
        coro::BlockingRegion blocking;
        return file_->append_blocks(region.blocks, REGION_ALIGN);
    }();
    if (!wrote) {
        // The file may be shorter than this mapping now.
        segment_.reset();
        return wrote.error();
    }
    const common::SpillFile::Place room = file_->place(*wrote);
    const std::uint64_t end = room.at + region.bytes;
    if (!segment_ || room.part != mapped_part_ ||
        end > segment_->at + segment_->bytes) {
        auto mapped = map_segment(room.part, room.at, end);
        // The bytes are on the disk, so the file keeps their charge.
        if (!mapped) return mapped.error();
        segment_ = std::move(*mapped);
        mapped_part_ = room.part;
    }
    const BufferView written = window_of(segment_, room.at, region.bytes);
    for (std::size_t i = 0; i < cols.size(); ++i)
        out.push_back(plans[i].from ? Series{mapped_column(
                                          plans[i], *cols[i].handle(), written)}
                                    : cols[i].share());
    return out;
}

namespace {

bool spill_compression_on(dstd::CStringView folder) {
    const auto v = common::Env::get(common::constants::SPILL_COMPRESS_ENV);
    const auto is = [&](dstd::StringView a, dstd::StringView b = {},
                        dstd::StringView c = {}) {
        return v &&
               (::dftracer::utils::dstd::ascii_iequals(*v, a) ||
                (!b.empty() && ::dftracer::utils::dstd::ascii_iequals(*v, b)) ||
                (!c.empty() && ::dftracer::utils::dstd::ascii_iequals(*v, c)));
    };
    if (is("off", "0")) return false;
    if (is("on", "1", "zstd")) return true;
    return common::is_network_filesystem(common::filesystem_kind(folder));
}

// A morsel smaller than this is not worth a compression call.
constexpr std::size_t COMPRESS_MIN_BYTES = 4096;
constexpr int COMPRESS_LEVEL = 1;

// Compresses `raw` into `out` and returns the bytes there. 0 when they would
// not be fewer or the memory is not there: the morsel then goes to disk raw.
// A morsel is one whole frame, so an open file holds no zstd state.
std::size_t compress(dstd::StringView raw, BufferView& out,
                     const memory::Reservation* promise) {
    const std::size_t bound = ZSTD_compressBound(raw.size());
    const std::size_t state_bytes = ZSTD_estimateCCtxSize_usingCParams(
        ZSTD_getCParams(COMPRESS_LEVEL, raw.size(), 0));
    dstd::Optional<memory::Reservation> room;
    if (asks_room(promise)) {
        room = room_beside(promise, dstd::bits::add_sat(bound, state_bytes));
        if (!room) return 0;
    }
    BufferView state = try_new_buffer(state_bytes);
    out = try_new_buffer(bound);
    if (!state.block() || !out.block()) return 0;
    // The heap counts both now.
    room.reset();
    const std::size_t n = ZSTD_compressCCtx(
        ZSTD_initStaticCCtx(writable(state), state_bytes), writable(out), bound,
        raw.data(), raw.size(), COMPRESS_LEVEL);
    return ZSTD_isError(n) || n >= raw.size() ? 0 : n;
}

}  // namespace

std::size_t decompress_bytes(std::size_t stored) {
    return dstd::bits::add_sat(stored, ZSTD_estimateDCtxSize());
}

dstd::Result<Writer> Writer::create() {
    coro::BlockingRegion blocking;
    auto file = common::SpillFile::create(common::SpillFile::Name::Kept);
    if (!file) return file.error();
    Writer w(dstd::to_shared_ptr(std::move(*file)));
    w.choose_compression();
    return w;
}

void Writer::choose_compression() {
    const auto last = file_->place(file_->size()).part;
    if (last->dir == folder_) return;
    folder_ = last->dir;
    is_compressed_ = spill_compression_on(folder_);
}

// Each morsel is [stored bytes][raw bytes][payload]; the payload is zstd when
// the two differ.
dstd::Result<void> Writer::write(dstd::Span<const Series> cols,
                                 std::int64_t rows) {
    // Under a hard cap or a promise the encoded morsel is asked first, with the
    // plain copy of a column that needs one and the numbers of the child rows
    // that the copy takes. It is asked two times, as the read of it holds the
    // encoded bytes and the columns: a caller cuts a piece that is too large.
    dstd::Optional<memory::Reservation> room;
    std::size_t blob_bytes = sizeof(std::int64_t) + sizeof(std::int32_t);
    std::size_t copies = 0;
    for (const Series& c : cols) {
        const std::size_t bytes = encoded_bytes(c);
        blob_bytes = dstd::bits::add_sat(blob_bytes, bytes);
        if (c.is_flat()) continue;
        const std::size_t repeats = c.encoding() == Encoding::Constant
                                        ? static_cast<std::size_t>(c.length())
                                        : 1;
        copies = dstd::bits::add_sat(
            copies,
            dstd::bits::add_sat(
                bytes, dstd::bits::mul_sat(child_index_bytes(c), repeats)));
    }
    if (asks_room(promise_)) {
        const std::size_t need =
            dstd::bits::add_sat(blob_bytes, std::max(blob_bytes, copies));
        room = room_beside(promise_, need);
        if (!room) return no_room(need, "write a morsel");
    }
    DFTRACER_UTILS_TRY_VOID(named("spill", blob_.restart(blob_bytes)));
    put_pod<std::int64_t>(blob_, rows);
    put_pod<std::int32_t>(blob_, static_cast<std::int32_t>(cols.size()));
    for (const Series& c : cols) {
        DFTRACER_UTILS_TRY_VOID(named("spill", put_series(blob_, c)));
    }
    const char* payload = blob_.data();
    std::int64_t stored = static_cast<std::int64_t>(blob_.size());
    const std::int64_t raw = stored;
    // The heap counts the blob now, so the compressor asks for its own room.
    room.reset();
    BufferView packed;
    if (blob_.size() >= COMPRESS_MIN_BYTES && is_compressed_) {
        const std::size_t n =
            compress({blob_.data(), blob_.size()}, packed, promise_);
        if (n != 0) {
            payload = reinterpret_cast<const char*>(packed.data());
            stored = static_cast<std::int64_t>(n);
        }
    }
    const std::size_t payload_bytes = static_cast<std::size_t>(stored);
    max_raw_ = std::max(max_raw_, static_cast<std::size_t>(raw));
    if (stored != raw)
        max_compressed_ = std::max(max_compressed_, payload_bytes);
    const dstd::ByteView parts[] = {
        {reinterpret_cast<const char*>(&stored), sizeof(stored)},
        {reinterpret_cast<const char*>(&raw), sizeof(raw)},
        {payload, payload_bytes}};
    coro::BlockingRegion blocking;
    if (auto wrote = file_->append_blocks(parts); !wrote) return wrote.error();
    ++morsel_count_;
    choose_compression();
#if DFTRACER_UTILS_TEST_PROBES
    g_spill_write_count.fetch_add(1, std::memory_order_relaxed);
#endif
    return {};
}

dstd::Result<void> Writer::close() {
    coro::BlockingRegion blocking;
    return file_->close();
}

std::size_t columns_child_index_bytes(dstd::Span<const Series> cols) {
    std::size_t n = 0;
    for (const Series& c : cols)
        n = dstd::bits::add_sat(n, child_index_bytes(c));
    return n;
}

namespace {

// The most rows from `first` on, near `guess`, that take at most `most` bytes,
// or one.
std::int64_t rows_in_bytes(dstd::Span<const Series> cols, std::int64_t first,
                           std::int64_t rows, std::int64_t guess,
                           std::uint64_t most) {
    const auto fits = [&](std::int64_t n) {
        std::size_t bytes = 0;
        for (const Series& c : cols)
            bytes = dstd::bits::add_sat(bytes, range_gather_bytes(c, first, n));
        return bytes <= most;
    };
    std::int64_t n = std::min(guess, rows);
    if (!fits(n)) {
        while (n > 1 && !fits(n)) n /= 2;
        return std::max<std::int64_t>(n, 1);
    }
    while (n < rows && fits(std::min(2 * n, rows))) n = std::min(2 * n, rows);
    return n;
}

// The rows [first, first + count) of the columns made FLAT, from `whole` when
// it holds them.
dstd::Result<dstd::Vector<Series>> flat_piece(dstd::Span<const Series> cols,
                                              const DataFrame& whole,
                                              std::int64_t first,
                                              std::int64_t count) {
    dstd::Vector<Series> piece;
    piece.reserve(cols.size());
    if (!whole.columns.empty()) {
        DFTRACER_UTILS_TRY(const DataFrame part,
                           try_slice({}, whole, first, count));
        for (const Series& c : part.columns) {
            DFTRACER_UTILS_TRY(Series flat, try_materialize(*c.handle()));
            piece.push_back(std::move(flat));
        }
        return piece;
    }
    for (const Series& c : cols) {
        DFTRACER_UTILS_TRY(
            Series part, try_slice(*c.without_index().handle(), first, count));
        DFTRACER_UTILS_TRY(part, try_materialize(*part.handle()));
        piece.push_back(std::move(part));
    }
    return piece;
}

// With `offsets` or a promise, a piece that finds no room is cut in halves. The
// start of each piece goes to `offsets`.
dstd::Result<RunSize> write_pieces(Writer& w, dstd::Span<const Series> cols,
                                   std::int64_t rows,
                                   std::int64_t rows_per_morsel,
                                   dstd::Vector<std::uint64_t>* offsets,
                                   std::uint64_t most = UINT64_MAX) {
    RunSize largest;
    const bool can_cut = offsets || w.promise();
    rows_per_morsel = std::max<std::int64_t>(rows_per_morsel, 1);
    // A frame slice gathers the columns a plain slice cannot cut: a constant,
    // also below a nested one. Other runs slice each column in place.
    const bool has_gathered =
        std::any_of(cols.begin(), cols.end(), [](auto& c) {
            return c.encoding() == Encoding::Constant || is_nested(c.type());
        });
    DataFrame whole;
    if (has_gathered) {
        whole.names.assign(cols.size(), dstd::SharedString());
        for (const Series& c : cols) whole.columns.push_back(c.without_index());
    }
    std::int64_t off = 0;
    std::int64_t guess = rows_per_morsel;
    while (off < rows) {
        std::int64_t len = std::min(rows_per_morsel, rows - off);
        if (most != UINT64_MAX)
            len = guess = rows_in_bytes(cols, off, len, guess, most);
        const auto piece = named("spill", flat_piece(cols, whole, off, len));
        const auto start = w.bytes();
        const dstd::Result<void> wrote =
            piece ? w.write(*piece, len) : dstd::Result<void>(piece.error());
        if (!wrote && can_cut && len > 1 &&
            wrote.error().is(dstd::Condition::OutOfMemory)) {
            rows_per_morsel = len / 2;
            continue;
        }
        if (!wrote) return wrote.error();
        if (offsets) offsets->push_back(start);
        largest.bytes =
            std::max<std::uint64_t>(largest.bytes, columns_bytes(*piece));
        largest.child_index = std::max<std::uint64_t>(
            largest.child_index, columns_child_index_bytes(*piece));
        largest.rows = std::max(largest.rows, len);
        off += len;
    }
    return largest;
}

}  // namespace

dstd::Result<RunSize> write_run(Writer& w, dstd::Span<const Series> cols,
                                std::int64_t rows, std::int64_t rows_per_morsel,
                                std::uint64_t bytes_per_morsel) {
    return write_pieces(w, cols, rows, rows_per_morsel, nullptr,
                        bytes_per_morsel);
}

Reader::Reader(common::SpillFile::Reader in) : in_(std::move(in)) {}

dstd::Result<dstd::UniquePtr<Reader>> Reader::open(
    dstd::SharedPtr<const common::SpillFile> file) {
    coro::BlockingRegion blocking;
    auto in = common::SpillFile::Reader::open(std::move(file));
    if (!in) return in.error();
    return dstd::make_unique<Reader>(std::move(*in));
}

Reader::~Reader() = default;

dstd::Result<void> Reader::seek(std::uint64_t pos) {
    if (pos > in_.end())
        return common::make_error<"spill: cannot seek in a run file">(
            common::ErrorCode::Io);
    pos_ = pos;
    head_.reset();
    return {};
}

void Reader::drop_buffer() noexcept { raw_.release(); }

dstd::Result<void> Reader::read(std::uint64_t from, void* to, std::size_t n) {
    coro::BlockingRegion blocking;
    return in_.read(from, to, n);
}

dstd::Result<void> Reader::read_head() {
    if (head_) return {};
    const std::uint64_t left = in_.end() - pos_;
    Head head;
    if (left < sizeof(head)) return short_run_read();
    DFTRACER_UTILS_TRY_VOID(read(pos_, &head, sizeof(head)));
    if (head.stored < 0 || head.raw < 0 ||
        static_cast<std::uint64_t>(head.stored) > left - sizeof(head))
        return common::make_error<"spill: corrupt run file (bad morsel size)">(
            common::ErrorCode::Parse);
    head_ = head;
    return {};
}

// The buffers it grows and the columns it decodes, about one raw copy. The
// stored bytes and the decompressor go before the columns are made.
std::size_t Reader::head_bytes() const noexcept {
    const auto stored = static_cast<std::size_t>(head_->stored);
    const auto raw = static_cast<std::size_t>(head_->raw);
    const std::size_t need =
        stored == raw ? raw : std::max(raw, decompress_bytes(stored));
    return raw > raw_.capacity() ? dstd::bits::add_sat(need, raw) : need;
}

dstd::Result<std::uint64_t> Reader::next_bytes() {
    if (!has_next()) return std::uint64_t{0};
    DFTRACER_UTILS_TRY_VOID(read_head());
    return std::uint64_t{head_bytes()};
}

coro::CoroTask<MorselResult> Reader::next(std::int64_t /*max_rows*/) {
    if (pos_ == in_.end()) co_return dstd::nullopt;
    if (auto got = read_head(); !got) co_return got.error();
    const std::uint64_t at = pos_ + sizeof(Head);
    const auto stored = static_cast<std::size_t>(head_->stored);
    const auto raw = static_cast<std::size_t>(head_->raw);
    // Under a hard cap or a promise a read asks room for what it takes, and
    // drops it once that exists.
    dstd::Optional<memory::Reservation> room;
    // A buffer too small for this morsel goes first, so its bytes are room too.
    if (raw > raw_.capacity()) drop_buffer();
    if (asks_room(promise_)) {
        const std::size_t need = head_bytes();
        room = room_beside(promise_, need);
        if (!room) co_return no_room(need, "read a run");
    }
    if (stored == raw) {
        if (auto grown = raw_.try_reserve(raw); !grown)
            co_return no_room(raw, "read a run");
        if (auto got = read(at, raw_.data(), stored); !got)
            co_return got.error();
    } else {
        BufferView packed = try_new_buffer(stored);
        if (!packed.block()) co_return no_room(stored, "read a run");
        if (auto got = read(at, writable(packed), stored); !got)
            co_return got.error();
        if (ZSTD_getFrameContentSize(packed.data(), stored) != raw)
            co_return common::make_error<
                "spill: corrupt run file (bad compressed size)">(
                common::ErrorCode::Parse);
        if (auto grown = raw_.try_reserve(raw); !grown)
            co_return no_room(raw, "read a run");
        // Under the default cap nothing is reserved, and the heap can refuse
        // the decompressor. zstd then takes it from the system.
        const std::size_t state_bytes = ZSTD_estimateDCtxSize();
        BufferView state = try_new_buffer(state_bytes);
        const std::size_t made =
            state.block()
                ? ZSTD_decompressDCtx(
                      ZSTD_initStaticDCtx(writable(state), state_bytes),
                      raw_.data(), raw, packed.data(), stored)
                : ZSTD_decompress(raw_.data(), raw, packed.data(), stored);
        if (made != raw)
            co_return common::make_error<"spill: corrupt compressed morsel">(
                common::ErrorCode::Parse);
    }
    const auto* p = reinterpret_cast<const std::uint8_t*>(raw_.data());
    const std::uint8_t* pend = p + raw;
    In in{p, pend};
    Morsel m;
    m.rows = get_pod<std::int64_t>(in);
    const std::int32_t ncols = get_pod<std::int32_t>(in);
    if (in.bad || ncols < 0 || static_cast<std::size_t>(ncols) > raw)
        co_return truncated_read();
    m.columns.reserve(static_cast<std::size_t>(ncols));
    for (std::int32_t c = 0; c < ncols; ++c) {
        auto column = named("spill", get_series(p, pend));
        if (!column) co_return column.error();
        m.columns.push_back(std::move(*column));
    }
    pos_ = at + stored;
    head_.reset();
    co_return std::move(m);
}

dstd::Optional<dstd::Vector<Series>> join_flat(
    dstd::Span<const dstd::Vector<Series>* const> pieces, std::size_t bytes,
    const memory::Reservation* promise) {
    dstd::Optional<memory::Reservation> room;
    if (asks_room(promise)) {
        room = room_beside(promise, bytes);
        if (!room) return dstd::nullopt;
    }
    dstd::Vector<Series> out;
    out.reserve(pieces.front()->size());
    dstd::Vector<const Series*> chunks(pieces.size());
    for (std::size_t c = 0; c < pieces.front()->size(); ++c) {
        for (std::size_t p = 0; p < pieces.size(); ++p)
            chunks[p] = &(*pieces[p])[c];
        auto column = concat_flat_columns(chunks);
        if (!column) return dstd::nullopt;
        out.push_back(std::move(*column));
    }
    return out;
}

bool same_types(dstd::Span<const Series> a, dstd::Span<const Series> b) {
    return std::equal(a.begin(), a.end(), b.begin(), b.end(),
                      [](const Series& x, const Series& y) {
                          return x.data_type() == y.data_type();
                      });
}

std::uint64_t spool_write_bytes() noexcept {
#if DFTRACER_UTILS_TEST_PROBES
    if (const auto bytes = g_spool_write_bytes.load(std::memory_order_relaxed))
        return bytes;
#endif
    return SPOOL_WRITE_BYTES;
}

RunFiles::RunFiles(std::size_t max_files, std::uint64_t memory,
                   std::uint64_t budget, std::size_t spools)
    : max_files_(max_files),
      memory_(memory),
      most_waiting_bytes_(budget / share::SMALL),
      write_bytes_(
          std::min(spool_write_bytes(),
                   most_waiting_bytes_ / std::max<std::size_t>(spools, 1))) {}

dstd::Result<std::size_t> RunFiles::take() {
    const std::size_t at = taken_ % max_files_;
    if (at == files_.size()) {
        auto writer = Writer::create();
        if (!writer) return writer.error();
        writer->set_promise(promise_);
        auto file = writer->file();
        files_.push_back({std::move(file),
                          dstd::make_unique<Writer>(std::move(*writer)),
                          nullptr});
    }
    ++taken_;
    return at;
}

dstd::Result<dstd::SharedPtr<Reader>> RunFiles::reader(std::size_t file) {
    File& f = files_[file];
    if (!f.reader) {
        // An open that failed can be tried again.
        if (f.writer) {
            auto wrote = write_waiting();
            if (!wrote) return wrote.error();
            auto closed = f.writer->close();
            if (!closed) return closed.error();
            f.writer.reset();
        }
        auto opened = Reader::open(f.file);
        if (!opened) return opened.error();
        f.reader = dstd::to_shared_ptr(std::move(*opened));
        f.reader->set_promise(promise_);
    }
    return f.reader;
}

void RunFiles::set_promise(const memory::Reservation* promise) noexcept {
    promise_ = promise;
    for (File& f : files_) {
        if (f.writer) f.writer->set_promise(promise);
        if (f.reader) f.reader->set_promise(promise);
    }
}

dstd::Result<void> RunFiles::write_waiting() {
    while (!waiting_.empty()) {
        auto wrote = waiting_.back()->write_waiting();
        if (!wrote) return wrote;
    }
    return {};
}

dstd::Result<void> RunFiles::make_room() {
    // To join a large piece with each few new rows would copy it over and over.
    for (const std::int64_t times : {1, 16}) {
        for (Spool* const s : waiting_) s->join_last(times);
        if (waiting_bytes_ <= most_waiting_bytes_ / 2) return {};
    }
    return write_waiting();
}

Spool::Spool(std::uint64_t budget, dstd::SharedPtr<RunFiles> files)
    : budget_(budget), files_(std::move(files)) {}

void Spool::drop() noexcept {
    if (files_) files_->place_bytes_ -= place_bytes();
    mem_ = dstd::Vector<Morsel>();
    offsets_ = dstd::Vector<std::uint64_t>();
    splits_ = dstd::Vector<dstd::Pair<std::size_t, std::size_t>>();
    if (files_) files_->held_ -= bytes_;
    forget_waiting();
    files_.reset();
    bytes_ = 0;
    prefix_.reset();
    writer_.reset();
    run_.reset();
}

void Spool::set_promise(const memory::Reservation* promise) noexcept {
    if (files_) return;
    promise_ = promise;
    if (writer_) writer_->set_promise(promise);
    if (prefix_) prefix_->set_promise(promise);
}

std::size_t Spool::place_bytes() const noexcept {
    return offsets_.capacity() * sizeof(offsets_[0]) +
           splits_.capacity() * sizeof(splits_[0]);
}

std::uint64_t Spool::resident_bytes() const noexcept {
    return memory_bytes() + place_bytes() +
           (prefix_ ? prefix_->resident_bytes() : 0);
}

dstd::Result<void> Spool::write(Writer& writer,
                                dstd::Span<const Series> columns,
                                std::int64_t rows) {
    const std::size_t before = place_bytes();
    const auto places = dstd::defer([&] {
        if (files_) files_->place_bytes_ += place_bytes() - before;
    });
    largest_bytes_ =
        std::max<std::uint64_t>(largest_bytes_, columns_bytes(columns));
    std::int64_t piece_rows = rows;
#if DFTRACER_UTILS_TEST_PROBES
    const auto limit = g_spool_row_limit.load(std::memory_order_relaxed);
    if (limit > 0) piece_rows = std::min(rows, limit);
#endif
    if (piece_rows == rows) {
        const auto start = writer.bytes();
        auto wrote = writer.write(columns, rows);
        if (wrote) {
            offsets_.push_back(start);
            return {};
        }
        if (rows <= 1 || !wrote.error().is(dstd::Condition::OutOfMemory))
            return wrote;
        piece_rows = rows / 2;
    }
    const auto first = offsets_.size();
    auto split = write_pieces(writer, columns, rows, piece_rows, &offsets_);
    if (!split) {
        offsets_.resize(first);
        return split.error();
    }
    splits_.emplace_back(first, offsets_.size());
#if DFTRACER_UTILS_TEST_PROBES
    ++g_spool_split_count;
#endif
    return {};
}

dstd::Result<void> Spool::add(dstd::Vector<Series> columns, std::int64_t rows) {
    if (read_) dstd::fatal("spool: a morsel was added after a reader");
    if (failed_) return *failed_;
    const std::size_t bytes = columns_bytes(columns);
    auto kept = keep(std::move(columns), rows, bytes);
    if (!kept) {
        failed_ = kept.error();
        return kept;
    }
    total_bytes_ += bytes;
    rows_ += rows;
    return kept;
}

dstd::Result<void> Spool::keep(dstd::Vector<Series> columns, std::int64_t rows,
                               std::size_t bytes) {
    if (!spilling_ && files_ &&
        (files_->memory_ == 0 || files_->held_ + bytes > files_->memory_)) {
        auto opened = open_run();
        if (!opened) return opened;
    }
    if (!spilling_) {
        bytes_ += bytes;
        largest_bytes_ = std::max<std::uint64_t>(largest_bytes_, bytes);
        if (files_) files_->held_ += bytes;
        Morsel m;
        m.rows = rows;
        m.columns = std::move(columns);
        mem_.push_back(std::move(m));
        // Later morsels go to disk.
        if (budget_ == 0 || bytes_ > budget_) return open_run();
        return {};
    }
    Writer* const writer =
        files_ ? files_->files_[file_].writer.get() : writer_.get();
    if (!writer) dstd::fatal("spool: a run file was read before its last add");
    if (files_) return gather(*writer, std::move(columns), rows);
    return write(*writer, columns, rows);
}

namespace {
// The whole buffers of a flat column, which a slice shares with its parent.
std::size_t whole_buffers(const Series& c) {
    const dftu_series& h = *c.handle();
    std::size_t bytes = 0;
    for (const BufferView* b : {&h.data, &h.offsets, &h.validity})
        if (b->block()) bytes += b->block().size();
    return bytes;
}

// What a morsel takes besides its buffers. A shared name counts for each.
std::size_t object_bytes(dstd::Span<const Series> columns) {
    std::size_t bytes = sizeof(Morsel) + columns.size() * PIECE_COLUMN_BYTES;
    for (const Series& c : columns) bytes += c.handle()->name.size();
    return bytes;
}

std::size_t kept_bytes(const Morsel& m) {
    std::size_t bytes = object_bytes(m.columns);
    for (const Series& c : m.columns) bytes += whole_buffers(c);
    return bytes;
}

// The most morsels of one spool that wait. No room is asked for the lists of
// them that a join makes.
constexpr std::size_t MOST_WAITING = 1024;

// A borrowed buffer can keep far more than its bytes, and a lent one can
// change before the write. The labels of an index are not counted.
bool can_wait(const Series& c) {
    const dftu_series& h = *c.handle();
    return c.encoding() == Encoding::Flat && !is_nested(c.type()) &&
           !h.labels && is_owned(h.data) && is_owned(h.offsets) &&
           is_owned(h.validity);
}

bool same_names(dstd::Span<const Series> a, dstd::Span<const Series> b) {
    return std::equal(a.begin(), a.end(), b.begin(), b.end(),
                      [](const Series& x, const Series& y) {
                          return x.handle()->name == y.handle()->name;
                      });
}
}  // namespace

dstd::Result<void> Spool::gather(Writer& writer, dstd::Vector<Series> columns,
                                 std::int64_t rows) {
    RunFiles& files = *files_;
    Morsel m;
    m.rows = rows;
    m.columns = std::move(columns);
    const std::size_t objects = object_bytes(m.columns);
    const std::size_t kept = kept_bytes(m);
    // The copy of a nested column can take much more than its bytes.
    const bool is_small = kept - objects < files.write_bytes_ &&
                          kept <= files.most_waiting_bytes_ / 2 &&
                          std::ranges::all_of(m.columns, can_wait);
    if (!is_small || (!waiting_.empty() &&
                      !(same_types(waiting_.front().columns, m.columns) &&
                        same_names(waiting_.front().columns, m.columns)))) {
        auto wrote = write_waiting();
        if (!wrote) return wrote;
    }
    if (!is_small) return write(writer, m.columns, rows);
    if (files.waiting_bytes_ + kept > files.most_waiting_bytes_) {
        auto made = files.make_room();
        if (!made) return made;
    }
    if (waiting_.size() == MOST_WAITING) {
        join_last(1);
        if (waiting_.size() == MOST_WAITING) {
            auto wrote = write_waiting();
            if (!wrote) return wrote;
        }
    }
    if (waiting_.empty()) files.waiting_.push_back(this);
    waiting_.push_back(std::move(m));
    set_waiting_bytes(waiting_bytes_ + kept);
    return waiting_bytes_ - waiting_.size() * objects < files.write_bytes_
               ? dstd::Result<void>{}
               : write_waiting();
}

void Spool::join_last(std::int64_t times) {
    std::size_t first = waiting_.size() - 1;
    std::int64_t rows = waiting_[first].rows;
    while (first > 0 &&
           waiting_[first - 1].rows <= dstd::bits::mul_sat(times, rows))
        rows += waiting_[--first].rows;
    join_from(first);
}

void Spool::join_from(std::size_t first) {
    const auto last = dstd::Span<const Morsel>(waiting_).subspan(first);
    if (last.size() < 2) return;
    // Waking other threads costs more than so small a copy.
    const detail::SerialScope serial(true);
    dstd::Vector<const dstd::Vector<Series>*> pieces;
    std::int64_t rows = 0;
    std::size_t bytes = 0;
    for (const Morsel& m : last) {
        pieces.push_back(&m.columns);
        rows += m.rows;
        bytes += kept_bytes(m);
    }
    // A null map takes a byte a row while it is made.
    auto joined = join_flat(
        pieces, bytes + pieces.front()->size() * static_cast<std::size_t>(rows),
        files_->promise_);
    if (!joined) return;
#if DFTRACER_UTILS_TEST_PROBES
    g_spool_joined_rows.fetch_add(static_cast<std::uint64_t>(rows),
                                  std::memory_order_relaxed);
#endif
    for (std::size_t c = 0; c < joined->size(); ++c)
        (*joined)[c].handle()->name = (*pieces[0])[c].handle()->name;
    waiting_.resize(first + 1);
    // The empty places are not counted.
    dstd::shrink_to_fit(waiting_);
    waiting_.back().columns = std::move(*joined);
    waiting_.back().rows = rows;
    set_waiting_bytes(waiting_bytes_ - bytes + kept_bytes(waiting_.back()));
}

dstd::Result<void> Spool::write_waiting() {
    if (waiting_.empty()) return {};
    join_from(0);
    Writer& writer = *files_->files_[file_].writer;
    std::size_t left = waiting_bytes_;
    for (std::size_t i = 0; i < waiting_.size(); ++i) {
        auto wrote = write(writer, waiting_[i].columns, waiting_[i].rows);
        if (!wrote) {
            // A read that failed can be tried again.
            waiting_.erase(waiting_.begin(),
                           waiting_.begin() + static_cast<std::ptrdiff_t>(i));
            set_waiting_bytes(left);
            return wrote;
        }
        left -= kept_bytes(waiting_[i]);
    }
    forget_waiting();
    return {};
}

void Spool::set_waiting_bytes(std::size_t bytes) noexcept {
    files_->waiting_bytes_ -= waiting_bytes_;
    files_->waiting_bytes_ += bytes;
    waiting_bytes_ = bytes;
}

void Spool::forget_waiting() noexcept {
    if (waiting_.empty()) return;
    waiting_ = dstd::Vector<Morsel>();
    set_waiting_bytes(0);
    auto& all = files_->waiting_;
    // The files write their spools from the back.
    if (all.back() == this)
        all.pop_back();
    else
        all.erase(std::find(all.begin(), all.end(), this));
}

dstd::Result<void> Spool::open_run() {
    if (files_) {
        auto file = files_->take();
        if (!file) return file.error();
        file_ = *file;
        spilling_ = true;
        return {};
    }
    auto writer = Writer::create();
    if (!writer) return writer.error();
    writer->set_promise(promise_);
    run_ = writer->file();
    writer_ = dstd::make_unique<Writer>(std::move(*writer));
    spilling_ = true;
    return {};
}

dstd::Result<std::uint64_t> Spool::spill() {
    if (failed_) return *failed_;
    if (read_ || files_ || (spilling_ && mem_.empty())) return std::uint64_t{0};
    auto prefix = dstd::make_unique<Spool>(0);
    prefix->set_promise(promise_);
    auto opened = prefix->open_run();
    if (!opened) return opened.error();
    for (const Morsel& m : mem_) {
        auto wrote = prefix->write(*prefix->writer_, m.columns, m.rows);
        if (!wrote) return wrote.error();
    }
    if (spilling_) {
        auto closed = prefix->close_run();
        if (!closed) return closed.error();
        prefix_ = std::move(prefix);
    } else {
        run_ = std::move(prefix->run_);
        writer_ = std::move(prefix->writer_);
        offsets_ = std::move(prefix->offsets_);
        splits_ = std::move(prefix->splits_);
        spilling_ = true;
    }
    mem_.clear();
    const std::uint64_t freed = bytes_;
    bytes_ = 0;
    return freed;
}

dstd::Result<void> Spool::close_run() {
    auto closed = writer_->close();
    if (!closed) return closed;
    writer_.reset();
    return {};
}

dstd::Result<dstd::SharedPtr<Reader>> Spool::open_disk() {
    if (failed_) return *failed_;
    // The run is closed by the first reader; any number of readers may follow.
    read_ = true;
    if (files_ && spilling_) return files_->reader(file_);
    if (writer_) {
        auto closed = close_run();
        if (!closed) return closed.error();
    }
    if (!run_) return dstd::SharedPtr<Reader>();
    auto opened = Reader::open(run_);
    if (!opened) return opened.error();
    (*opened)->set_promise(promise_);
    return dstd::to_shared_ptr(std::move(*opened));
}

dstd::Result<dstd::UniquePtr<Cursor>> Spool::reader() {
    return make_reader(false);
}

dstd::Result<dstd::UniquePtr<Cursor>> Spool::last_reader() {
    if (files_) dstd::fatal("spool: the files of others count its morsels");
    return make_reader(true);
}

dstd::Result<dstd::UniquePtr<Cursor>> Spool::make_reader(bool is_last) {
    auto disk = open_disk();
    if (!disk) return disk.error();
    dstd::UniquePtr<Cursor> suffix = dstd::make_unique<SpoolReader>(
        &mem_, std::move(*disk), &offsets_, is_last ? &bytes_ : nullptr);
    if (!prefix_) return suffix;
    auto first = prefix_->make_reader(is_last);
    if (!first) return first.error();
    return dstd::UniquePtr<Cursor>(
        dstd::make_unique<SpoolRunPair>(std::move(*first), std::move(suffix)));
}

dstd::Result<dstd::UniquePtr<Cursor>> Spool::reverse_reader(Reverse order) {
    if (order == Reverse::Blocks && files_ && files_->write_bytes_ != 0)
        dstd::fatal("spool: blocks that were written together have no borders");
    auto disk = open_disk();
    if (!disk) return disk.error();
    auto offsets = offsets_;
    if (order == Reverse::Blocks) {
        for (const auto& [first, end] : splits_)
            std::reverse(offsets.begin() + first, offsets.begin() + end);
    }
    dstd::UniquePtr<Cursor> suffix = dstd::make_unique<SpoolReverseReader>(
        &mem_, std::move(*disk), std::move(offsets));
    if (!prefix_) return suffix;
    auto last = prefix_->reverse_reader(order);
    if (!last) return last.error();
    return dstd::UniquePtr<Cursor>(
        dstd::make_unique<SpoolRunPair>(std::move(suffix), std::move(*last)));
}

dstd::Vector<dstd::UniquePtr<Spool>> make_part_spools(std::size_t count,
                                                      std::uint64_t budget) {
    return make_part_spools(
        count, dstd::make_shared<RunFiles>(std::size_t{1}, std::uint64_t{0},
                                           budget, count));
}

dstd::Vector<dstd::UniquePtr<Spool>> make_part_spools(
    std::size_t count, const dstd::SharedPtr<RunFiles>& files) {
    dstd::Vector<dstd::UniquePtr<Spool>> out;
    out.reserve(count);
    for (std::size_t i = 0; i < count; ++i)
        out.push_back(dstd::make_unique<Spool>(std::uint64_t{0}, files));
    return out;
}

namespace {

// An aggregation run holds many small group states, so they are written
// through a buffer.
constexpr std::size_t AGG_RUN_WRITE_BUFFER_BYTES = 64 * 1024;

// Under the hard cap the buffer is asked first.
dstd::Result<dstd::NoFillVector<std::uint8_t>> write_buffer() {
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        room = memory::detail::current_pool().try_reserve(
            AGG_RUN_WRITE_BUFFER_BYTES);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"agg spill: no memory for {} bytes "
                                         "to write a run">(
                    dstd::Condition::OutOfMemory, AGG_RUN_WRITE_BUFFER_BYTES));
    }
    return dstd::NoFillVector<std::uint8_t>(AGG_RUN_WRITE_BUFFER_BYTES);
}

// Closes `file` after `written`, and takes it back to `mark` when that or the
// close failed.
dstd::Result<void> end_run(common::SpillFile& file, std::uint64_t mark,
                           dstd::Result<void> written) {
    coro::BlockingRegion blocking;
    if (written) written = file.close();
    if (!written) {
        file.close().discard();
        file.rewind(mark);
    }
    return written;
}

}  // namespace

dstd::Result<AggRun> write_agg_run(AggState& state, common::SpillFile& file) {
    DFTRACER_UTILS_TRY_VOID(agg_sort_groups(state));
    auto held = write_buffer();
    if (!held) return held.error();
    const dstd::Span<std::uint8_t> buffer(*held);
    std::size_t used = 0;
    // Writes the buffer, and `more` after it.
    const auto flush = [&](dstd::ByteView more) -> dstd::Result<void> {
        const dstd::ByteView blocks[] = {
            {reinterpret_cast<const char*>(buffer.data()), used}, more};
        used = 0;
        coro::BlockingRegion blocking;
        if (auto wrote = file.append_blocks(blocks); !wrote)
            return wrote.error();
        return {};
    };
    const auto put = [&](dstd::ByteView bytes) -> dstd::Result<void> {
        if (bytes.size() > buffer.size() - used) return flush(bytes);
        std::memcpy(buffer.data() + used, bytes.data(), bytes.size());
        used += bytes.size();
        return {};
    };
    const auto put_groups = [&]() -> dstd::Result<void> {
        const std::int64_t ng = agg_group_count(state);
        for (std::int64_t g = 0; g < ng; ++g) {
            DFTRACER_UTILS_TRY(const AggStatePtr one,
                               agg_extract_group(state, g));
            DFTRACER_UTILS_TRY(const dstd::String blob,
                               agg_serialize(*one, true));
            const std::uint64_t len = blob.size();
            auto wrote =
                put({reinterpret_cast<const char*>(&len), sizeof(len)});
            if (wrote) wrote = put(dstd::ByteView(blob));
            if (!wrote) return wrote;
        }
        return flush({});
    };
    const std::uint64_t mark = file.size();
    if (auto ended = end_run(file, mark, put_groups()); !ended)
        return ended.error();
    return AggRun{mark, file.size()};
}

dstd::Result<void> append_agg_runs(
    dstd::SharedPtr<const common::SpillFile> from, common::SpillFile& to) {
    auto held = write_buffer();
    if (!held) return held.error();
    const dstd::Span<std::uint8_t> buffer(*held);
    const auto copy = [&]() -> dstd::Result<void> {
        coro::BlockingRegion blocking;
        auto in = common::SpillFile::Reader::open(std::move(from));
        if (!in) return in.error();
        for (std::uint64_t done = 0; done < in->end();) {
            const auto n = static_cast<std::size_t>(
                std::min<std::uint64_t>(buffer.size(), in->end() - done));
            if (auto got = in->read(done, buffer.data(), n); !got) return got;
            if (auto wrote = to.append(buffer.data(), n); !wrote)
                return wrote.error();
            done += n;
        }
        return {};
    };
    const std::uint64_t mark = to.size();
    return end_run(to, mark, copy());
}

AggRunReader::AggRunReader(common::SpillFile::Reader file, const AggRun& run,
                           std::size_t group_fixed)
    : in_(std::move(file)),
      pos_(run.first),
      end_(run.end),
      group_fixed_(group_fixed) {}

dstd::Result<dstd::UniquePtr<AggRunReader>> AggRunReader::open(
    common::SpillFile::Reader file, const AggRun& run,
    std::size_t group_fixed) {
    auto reader =
        dstd::make_unique<AggRunReader>(std::move(file), run, group_fixed);
    auto first = reader->advance();
    if (!first) return first.error();
    return reader;
}

dstd::Result<void> AggRunReader::read(dstd::Span<std::uint8_t> out) {
    const std::size_t part = std::min(out.size(), held_ - first_);
    std::memcpy(out.data(), buffer_ + first_, part);
    first_ += part;
    pos_ += part;
    out = out.subspan(part);
    if (out.empty()) return {};
    coro::BlockingRegion blocking;
    if (out.size() >= READ_BUFFER_BYTES) {
        auto got = in_.read(pos_, out.data(), out.size());
        if (got) pos_ += out.size();
        return got;
    }
    held_ = static_cast<std::size_t>(
        std::min<std::uint64_t>(READ_BUFFER_BYTES, end_ - pos_));
    first_ = held_;
    if (auto got = in_.read(pos_, buffer_, held_); !got) return got;
    std::memcpy(out.data(), buffer_, out.size());
    first_ = out.size();
    pos_ += out.size();
    return {};
}

dstd::Result<void> AggRunReader::advance() {
    if (failed_) return *failed_;
    auto made = read_group();
    if (!made) failed_ = made.error();
    return made;
}

dstd::Result<void> AggRunReader::read_group() {
    if (pos_ == end_) {
        valid_ = false;
        return {};
    }
    std::uint64_t stored = 0;
    if (end_ - pos_ < sizeof(stored))
        return common::make_error<"agg spill: truncated run">(
            common::ErrorCode::Io);
    if (auto got =
            read({reinterpret_cast<std::uint8_t*>(&stored), sizeof(stored)});
        !got)
        return got;
    if (stored > end_ - pos_)
        return common::make_error<"agg spill: corrupt run (bad state size)">(
            common::ErrorCode::Parse);
    if (!std::in_range<std::size_t>(stored))
        return dstd::Unexpected(
            dstd::Error::from_format<"agg spill: a state of {} bytes is too "
                                     "large to read">(
                dstd::Condition::OutOfMemory, stored));
    const auto len = static_cast<std::size_t>(stored);
    // Under the hard cap the blob and the one-group state it builds are asked
    // first and held until the state exists. Dyn cells grow the most when
    // read back, so every blob is asked as if it held them.
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        const std::size_t need = dstd::bits::add_sat(
            dstd::bits::mul_sat(len, 1 + DYN_GROWTH), group_fixed_);
        room = memory::detail::current_pool().try_reserve(need);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"agg spill: no memory for {} bytes "
                                         "to read a state">(
                    dstd::Condition::OutOfMemory, need));
    }
    const memory::detail::GrantedScope granted;
    dstd::String blob;
    DFTRACER_UTILS_TRY_VOID(dstd::try_reserve(blob, len));
    blob.resize(len);
    if (auto got =
            read({reinterpret_cast<std::uint8_t*>(blob.data()), blob.size()});
        !got)
        return got;
    auto state = agg_deserialize(blob, true, cur_.get());
    if (!state) return state.error();
    cur_ = std::move(*state);
    room.release();
    valid_ = true;
    return {};
}

}  // namespace dftracer::utils::dataframe::spill
