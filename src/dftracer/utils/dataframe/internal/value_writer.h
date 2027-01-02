// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_WRITER_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_WRITER_H

#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/pool.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

/// Writes one list or text column whose values can be larger than memory: each
/// buffer of them is a @ref spill::BufferWriter. Its files go with it, and
/// those of a finished column with the last window over them. After an error
/// each call gives that error. For one thread.
///
/// The files must be ones that can be mapped and that leave memory, so the
/// caller checks exec::CAN_MAP_FILES and common::detail::has_spill_disk().
class ValueWriter {
   public:
    using StopCheck = common::SpillFile::StopCheck;

    /// A column of `rows` rows, exact. `type` is a List of texts or of values
    /// of a fixed size, or a text type. `name` is for the errors. The caller
    /// has `room` bytes for the writer while it lives. What that needs past
    /// them is asked here, and is an OutOfMemory error when it is not there.
    /// `stop` is asked once a block, and its error ends the work.
    static dstd::Result<ValueWriter> try_make(dstd::SharedString name,
                                              DataType type, std::int64_t rows,
                                              std::uint64_t room,
                                              StopCheck stop = {});
    /// The buffers of a column of `type` that are live at once, at their least.
    /// A list column also takes ROW_BYTES for each row and for one more.
    static std::uint64_t least_bytes(const DataType& type) noexcept;
    static constexpr std::uint64_t ROW_BYTES =
        sizeof(std::int64_t) + sizeof(std::int32_t);

    /// Adds `items` to the current row of a list column. They have the type of
    /// its items, but for the width of text offsets.
    dstd::Result<void> add(const Series& items);
    /// In a list of texts, one item. In a text column, the next bytes of the
    /// current row, so a joined text takes any number of calls.
    dstd::Result<void> add_text(dstd::StringView bytes);
    /// Ends the current row, which may be empty. The next one starts here, and
    /// the first one with the writer.
    dstd::Result<void> end_row();

    /// The column, once all rows have ended, in batches of at most INT32_MAX
    /// items. They share the files of the items. Text past INT32_MAX bytes
    /// has the Large type. No call may follow.
    dstd::Result<dstd::Vector<Series>> finish();

   private:
    // A bitmap, whose last byte waits until it is whole.
    struct Bits {
        // The `n` bits of `from` at `at`, or `n` ones when it is null.
        dstd::Result<void> put(const std::uint8_t* from, std::int64_t at,
                               std::int64_t n,
                               const spill::BufferWriter::Move& move);
        dstd::Result<BufferView> finish(const spill::BufferWriter::Move& move);

        spill::BufferWriter out;
        std::int64_t size = 0;
        std::uint8_t last = 0;
    };

    ValueWriter(dstd::SharedString name, DataType item, bool is_list,
                std::int64_t rows, StopCheck stop);

    // Runs `work` unless a call failed, and keeps its error.
    template <class Work>
    auto keep(Work&& work) -> decltype(work());
    spill::BufferWriter::Move move() {
        return {{writable(spare_), spare_.size()}, stop_};
    }
    bool is_bool() const noexcept { return item_.id == TypeId::Bool; }
    bool is_text() const noexcept;
    dstd::Result<spill::BufferWriter> make_buffer() const;
    dstd::Result<void> add_items(const dftu_series& items);
    dstd::Result<void> count_items(std::int64_t n);
    dstd::Result<void> put_validity(const dftu_series* items, std::int64_t n);
    // Gives the text offsets 64 bits when `bytes` more need them.
    dstd::Result<void> fit_text(std::size_t bytes);
    template <class Off>
    dstd::Result<void> put_ends(const Off* ends, std::int64_t n,
                                std::int64_t by);
    dstd::Result<dstd::Vector<Series>> make_column();
    // The items [lo, lo + n) of `all`, whose bits are in `valid`.
    dstd::Result<Series> items_at(const Series& all, const BufferView& valid,
                                  std::int64_t lo, std::int64_t n);

    dstd::SharedString name_;
    DataType item_;  // or that of the text column
    bool is_list_;
    bool closes_ = false;
    bool is_wide_;
    StopCheck stop_;
    std::size_t block_ = 0;
    // The promise for the offsets of the lists, which finish() makes.
    memory::Reservation room_;
    // For the copy of a file to another folder.
    BufferView spare_;
    dstd::Optional<spill::BufferWriter> data_;
    dstd::Optional<spill::BufferWriter> offsets_;
    dstd::Optional<Bits> bits_;      // the values of Bool items
    dstd::Optional<Bits> validity_;  // from the first null on
    // The items before each row of a list column, and after the last one.
    BufferView starts_;
    std::int64_t rows_;
    std::int64_t row_ = 0;
    // Where the current row starts, in items, or in bytes of a text column.
    std::int64_t row_start_ = 0;
    std::int64_t items_ = 0;
    std::int64_t nulls_ = 0;
    std::int64_t text_bytes_ = 0;
    dstd::Optional<dstd::Error> failed_;
};

#if DFTRACER_UTILS_TEST_PROBES
/// Stand for the limits of a @ref ValueWriter when they are not 0: the items
/// of a batch, the text bytes of 32-bit offsets and the buffers that keep their
/// file open.
inline std::atomic<std::int64_t> g_value_items{0};
inline std::atomic<std::uint64_t> g_value_text_bytes{0};
inline std::atomic<std::size_t> g_value_open_files{0};
#endif

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_WRITER_H
