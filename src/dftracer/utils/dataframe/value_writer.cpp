// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dataframe/internal/value_writer.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dstd/bits.h>

#include <algorithm>
#include <limits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

constexpr std::size_t LEAST_BLOCK = std::size_t{4} << 10;
// A column of more buffers closes each file after a write, as a process may
// open few files.
constexpr std::size_t MOST_OPEN_FILES = 32;

std::int64_t most_items() {
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::int64_t set = g_value_items.load()) return set;
#endif
    return std::numeric_limits<std::int32_t>::max();
}

bool is_past_narrow_offsets(std::size_t bytes) {
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::uint64_t set = g_value_text_bytes.load()) return bytes > set;
#endif
    return needs_wide_offsets(bytes);
}

std::size_t most_open_files() {
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::size_t set = g_value_open_files.load()) return set;
#endif
    return MOST_OPEN_FILES;
}

const DataType& item_of(const DataType& type) {
    return type.id == TypeId::List && !type.fields.empty()
               ? type.fields.front().type
               : type;
}

// Its values, its text offsets and, in a list, the validity of its items.
std::size_t file_count(const DataType& type) {
    return (is_text_field_type(item_of(type).id) ? 2U : 1U) +
           (type.id == TypeId::List ? 1U : 0U);
}

// The 8 bits of `from` at bit `at`, all of which it has.
std::uint8_t byte_at(const std::uint8_t* from, std::int64_t at) {
    const std::uint8_t* const first = from + (at >> 3);
    const auto shift = static_cast<unsigned>(at & 7);
    if (shift == 0) return *first;
    return static_cast<std::uint8_t>((first[0] >> shift) |
                                     (first[1] << (8 - shift)));
}

}  // namespace

dstd::Result<void> ValueWriter::Bits::put(
    const std::uint8_t* from, std::int64_t at, std::int64_t n,
    const spill::BufferWriter::Move& move) {
    const std::int64_t end = at + n;
    while (at < end) {
        const auto bit = static_cast<unsigned>(size & 7);
        if (bit == 0 && end - at >= 8) {
            const auto bytes = static_cast<std::size_t>(std::min(
                (end - at) / 8, static_cast<std::int64_t>(out.room())));
            std::uint8_t* const to = out.next();
            for (std::size_t k = 0; k < bytes; ++k, at += 8)
                to[k] = from ? byte_at(from, at) : std::uint8_t{0xFF};
            size += static_cast<std::int64_t>(bytes) * 8;
            DFTRACER_UTILS_TRY_VOID(out.wrote(bytes, move));
            continue;
        }
        if (!from || ((from[at >> 3] >> (at & 7)) & 1) != 0)
            last |= static_cast<std::uint8_t>(1U << bit);
        ++at;
        ++size;
        if (bit != 7) continue;
        const std::uint8_t whole = std::exchange(last, std::uint8_t{0});
        DFTRACER_UTILS_TRY_VOID(out.put({&whole, 1}, move));
    }
    return {};
}

dstd::Result<BufferView> ValueWriter::Bits::finish(
    const spill::BufferWriter::Move& move) {
    if (size % 8 != 0) DFTRACER_UTILS_TRY_VOID(out.put({&last, 1}, move));
    return out.finish(move);
}

ValueWriter::ValueWriter(dstd::SharedString name, DataType item, bool is_list,
                         std::int64_t rows, StopCheck stop)
    : name_(std::move(name)),
      item_(std::move(item)),
      is_list_(is_list),
      is_wide_(is_wide_offset_type(item_.id)),
      stop_(std::move(stop)),
      rows_(rows) {}

bool ValueWriter::is_text() const noexcept {
    return is_text_field_type(item_.id);
}

std::uint64_t ValueWriter::least_bytes(const DataType& type) noexcept {
    return (file_count(type) + 1) * LEAST_BLOCK;
}

dstd::Result<ValueWriter> ValueWriter::try_make(dstd::SharedString name,
                                                DataType type,
                                                std::int64_t rows,
                                                std::uint64_t room,
                                                StopCheck stop) {
    const DataType& item = item_of(type);
    const bool is_list = type.id == TypeId::List;
    if (!is_text_field_type(item.id) && !(is_list && byte_width(item)))
        return invalid_argument<
            "column '{}': cannot write values of type {} to a file">(
            name.view(), type_name(item.id));
    if (rows < 0)
        return invalid_argument<"column '{}': it cannot have {} rows">(
            name.view(), rows);
    const std::size_t files = file_count(type);
    const std::uint64_t ends =
        is_list ? static_cast<std::uint64_t>(rows) + 1 : 0;
    const std::uint64_t rows_bytes =
        dstd::bits::mul_sat<std::uint64_t>(ends, ROW_BYTES);
    const std::uint64_t share =
        dstd::bits::sub_sat<std::uint64_t>(room, rows_bytes) / (files + 1);
    const auto block = static_cast<std::size_t>(
        std::clamp<std::uint64_t>(share / LEAST_BLOCK * LEAST_BLOCK,
                                  LEAST_BLOCK, spill::SPOOL_WRITE_BYTES));

    const auto starts_bytes =
        static_cast<std::size_t>(ends) * sizeof(std::int64_t);
    const std::size_t now = dstd::bits::add_sat(
        static_cast<std::size_t>((files + 1) * block), starts_bytes);
    const auto more = room_past(room, now);
    auto later =
        room_past(dstd::bits::sub_sat<std::uint64_t>(room, now),
                  static_cast<std::size_t>(ends) * sizeof(std::int32_t));
    if (!more || !later)
        return dstd::Error::from_format<
            "column '{}': no memory for {} bytes to write its values">(
            dstd::Condition::OutOfMemory, name.view(),
            (files + 1) * block + rows_bytes);

    ValueWriter out(std::move(name), DataType(item), is_list, rows,
                    std::move(stop));
    out.closes_ = files > most_open_files();
    out.block_ = block;
    out.room_ = std::move(*later);
    DFTRACER_UTILS_TRY(out.spare_, try_make_buffer(block));
    if (out.is_bool()) {
        DFTRACER_UTILS_TRY(auto made, out.make_buffer());
        out.bits_.emplace(Bits{std::move(made)});
    } else {
        DFTRACER_UTILS_TRY(out.data_, out.make_buffer());
    }
    if (out.is_text()) {
        DFTRACER_UTILS_TRY(out.offsets_, out.make_buffer());
        constexpr std::int64_t FIRST = 0;
        DFTRACER_UTILS_TRY_VOID(out.put_ends(&FIRST, 1, 0));
    }
    if (is_list) {
        DFTRACER_UTILS_TRY(out.starts_, try_make_buffer(starts_bytes));
        reinterpret_cast<std::int64_t*>(writable(out.starts_))[0] = 0;
    }
    return out;
}

template <class Work>
auto ValueWriter::keep(Work&& work) -> decltype(work()) {
    if (failed_) return *failed_;
    auto done = work();
    if (!done) {
        failed_ = done.error();
        data_.reset();
        offsets_.reset();
        bits_.reset();
        validity_.reset();
    }
    return done;
}

dstd::Result<spill::BufferWriter> ValueWriter::make_buffer() const {
    return spill::BufferWriter::try_make(block_, closes_);
}

dstd::Result<void> ValueWriter::add(const Series& items) {
    return keep([&]() -> dstd::Result<void> {
        DFTRACER_UTILS_TRY(const Series flat, try_materialize(*items.handle()));
        const dftu_series& h = *flat.handle();
        if (!is_list_ ||
            narrow_varwidth_type(h.type) != narrow_varwidth_type(item_.id) ||
            !h.params.same(h.type, item_.params))
            return invalid_argument<
                "column '{}': {} values do not go in a {} of {}">(
                name_.view(), type_name(h.type), is_list_ ? "list" : "column",
                type_name(item_.id));
        return add_items(h);
    });
}

dstd::Result<void> ValueWriter::add_items(const dftu_series& items) {
    const std::int64_t n = items.length;
    if (n == 0) return {};
    DFTRACER_UTILS_TRY_VOID(count_items(n));
    DFTRACER_UTILS_TRY_VOID(put_validity(&items, n));
    if (is_bool()) {
        DFTRACER_UTILS_TRY_VOID(bits_->put(items.data.data(), 0, n, move()));
    } else if (!is_text()) {
        const std::size_t width = byte_width(item_).value_or(0);
        DFTRACER_UTILS_TRY_VOID(data_->put(
            {items.data.data(), static_cast<std::size_t>(n) * width}, move()));
    } else {
        const auto put_texts = [&](const auto* offs) -> dstd::Result<void> {
            const std::int64_t first = offs[0];
            const auto bytes = static_cast<std::size_t>(offs[n] - offs[0]);
            DFTRACER_UTILS_TRY_VOID(fit_text(bytes));
            DFTRACER_UTILS_TRY_VOID(put_ends(offs + 1, n, text_bytes_ - first));
            if (bytes != 0)
                DFTRACER_UTILS_TRY_VOID(
                    data_->put({items.data.data() + first, bytes}, move()));
            text_bytes_ += static_cast<std::int64_t>(bytes);
            return {};
        };
        DFTRACER_UTILS_TRY_VOID(items.wide_offsets()
                                    ? put_texts(dftu_series_offsets64(&items))
                                    : put_texts(dftu_series_offsets(&items)));
    }
    items_ += n;
    return {};
}

dstd::Result<void> ValueWriter::count_items(std::int64_t n) {
    const std::int64_t most = most_items();
    if (items_ - row_start_ + n <= most) return {};
    return invalid_argument<
        "column '{}': one list holds more than {} values, the most of one "
        "list">(name_.view(), most);
}

// Null `items` are ones with no null.
dstd::Result<void> ValueWriter::put_validity(const dftu_series* items,
                                             std::int64_t n) {
    const std::int64_t nulls = items ? dftu_series_null_count(items) : 0;
    if (!validity_ && nulls == 0) return {};
    if (!validity_) {
        DFTRACER_UTILS_TRY(auto made, make_buffer());
        validity_.emplace(Bits{std::move(made)});
        DFTRACER_UTILS_TRY_VOID(validity_->put(nullptr, 0, items_, move()));
    }
    nulls_ += nulls;
    return validity_->put(nulls != 0 ? items->validity.data() : nullptr, 0, n,
                          move());
}

dstd::Result<void> ValueWriter::fit_text(std::size_t bytes) {
    if (is_wide_ ||
        !is_past_narrow_offsets(static_cast<std::size_t>(text_bytes_) + bytes))
        return {};
    DFTRACER_UTILS_TRY(const BufferView narrow, offsets_->finish(move()));
    DFTRACER_UTILS_TRY(offsets_, make_buffer());
    is_wide_ = true;
    return put_ends(
        reinterpret_cast<const std::int32_t*>(narrow.data()),
        static_cast<std::int64_t>(narrow.size() / sizeof(std::int32_t)), 0);
}

template <class Off>
dstd::Result<void> ValueWriter::put_ends(const Off* ends, std::int64_t n,
                                         std::int64_t by) {
    return is_wide_ ? offsets_->put_offsets<std::int64_t>(ends, n, by, move())
                    : offsets_->put_offsets<std::int32_t>(ends, n, by, move());
}

dstd::Result<void> ValueWriter::add_text(dstd::StringView bytes) {
    return keep([&]() -> dstd::Result<void> {
        if (!is_text())
            return invalid_argument<
                "column '{}': text does not go in a list "
                "of {}">(name_.view(), type_name(item_.id));
        if (is_list_) {
            DFTRACER_UTILS_TRY_VOID(count_items(1));
            DFTRACER_UTILS_TRY_VOID(put_validity(nullptr, 1));
        }
        DFTRACER_UTILS_TRY_VOID(fit_text(bytes.size()));
        DFTRACER_UTILS_TRY_VOID(data_->put(bytes, move()));
        text_bytes_ += static_cast<std::int64_t>(bytes.size());
        if (!is_list_) return {};
        ++items_;
        return put_ends(&text_bytes_, 1, 0);
    });
}

dstd::Result<void> ValueWriter::end_row() {
    return keep([&]() -> dstd::Result<void> {
        if (row_ == rows_)
            return invalid_argument<"column '{}': more than its {} rows">(
                name_.view(), rows_);
        ++row_;
        row_start_ = is_list_ ? items_ : text_bytes_;
        if (!is_list_) return put_ends(&text_bytes_, 1, 0);
        reinterpret_cast<std::int64_t*>(writable(starts_))[row_] = items_;
        return {};
    });
}

dstd::Result<dstd::Vector<Series>> ValueWriter::finish() {
    return keep([&]() -> dstd::Result<dstd::Vector<Series>> {
        auto made = make_column();
        if (made)
            failed_ = common::make_error<"column '{}': it is finished">(
                          common::ErrorCode::InvalidArgument, name_.view())
                          .error();
        return made;
    });
}

dstd::Result<dstd::Vector<Series>> ValueWriter::make_column() {
    if (row_ != rows_ || row_start_ != (is_list_ ? items_ : text_bytes_))
        return invalid_argument<"column '{}': {} of its {} rows have ended">(
            name_.view(), row_, rows_);
    DFTRACER_UTILS_TRY(BufferView values, is_bool() ? bits_->finish(move())
                                                    : data_->finish(move()));
    Series all = flat_over(is_wide_ ? wide_text_type(item_.id) : item_.id,
                           std::move(values), is_list_ ? items_ : rows_);
    all.handle()->params = item_.params;
    if (is_text()) {
        DFTRACER_UTILS_TRY(all.handle()->offsets, offsets_->finish(move()));
    }
    BufferView valid;
    if (validity_) {
        DFTRACER_UTILS_TRY(valid, validity_->finish(move()));
    }
    dstd::Vector<Series> out;
    if (!is_list_) {
        out.push_back(std::move(all));
        return out;
    }
    room_.release();
    const auto* const starts =
        reinterpret_cast<const std::int64_t*>(starts_.data());
    const std::int64_t most = most_items();
    std::int64_t row = 0;
    do {
        const std::int64_t lo = starts[row];
        const std::int64_t end =
            std::upper_bound(starts + row, starts + rows_ + 1, lo + most) -
            starts - 1;
        const std::int64_t n = end - row;
        DFTRACER_UTILS_TRY(BufferView offsets,
                           try_make_buffer(offsets_bytes(TypeId::List, n)));
        move_offsets(starts + row, n + 1, -lo,
                     reinterpret_cast<std::int32_t*>(writable(offsets)));
        DFTRACER_UTILS_TRY(Series items,
                           items_at(all, valid, lo, starts[end] - lo));
        out.push_back(list_over(std::move(offsets), std::move(items), n));
        row = end;
    } while (row < rows_);
    starts_ = {};
    spare_ = {};
    return out;
}

dstd::Result<Series> ValueWriter::items_at(const Series& all,
                                           const BufferView& valid,
                                           std::int64_t lo, std::int64_t n) {
    // A batch whose bits start or end inside a byte gets a file of its own for
    // them, as they can be too many for memory.
    const auto bits_of =
        [&](const BufferView& from) -> dstd::Result<BufferView> {
        if (lo % 8 == 0 && (n % 8 == 0 || lo + n == items_))
            return from.slice(static_cast<std::size_t>(lo / 8),
                              buffer_bytes(TypeId::Bool, n));
        DFTRACER_UTILS_TRY(auto made, make_buffer());
        Bits part{std::move(made)};
        DFTRACER_UTILS_TRY_VOID(part.put(from.data(), lo, n, move()));
        return part.finish(move());
    };
    Series out;
    if (is_bool()) {
        DFTRACER_UTILS_TRY(BufferView cells, bits_of(all.handle()->data));
        out = flat_over(TypeId::Bool, std::move(cells), n);
    } else {
        DFTRACER_UTILS_TRY(out, try_slice(*all.handle(), lo, n));
    }
    if (nulls_ == 0) return out;
    DFTRACER_UTILS_TRY(BufferView bits, bits_of(valid));
    out.handle()->null_count =
        n == items_ ? nulls_
                    : n - static_cast<std::int64_t>(dstd::bits::popcount_bytes(
                              bits.data(), bits.size()));
    if (out.null_count() != 0) out.handle()->validity = std::move(bits);
    return out;
}

}  // namespace dftracer::utils::dataframe
