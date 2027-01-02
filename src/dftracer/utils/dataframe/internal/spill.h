// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_SPILL_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_SPILL_H

#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dataframe/agg.h>  // AggState, AggStatePtr
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/byte_writer.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/lazyframe.h>  // Cursor, Morsel
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/ptr_hash.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/pool.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>

namespace dftracer::utils::dataframe {
struct AggSketches;
struct AggSpecBytes;
}  // namespace dftracer::utils::dataframe

// On-disk spill for bounded-memory pipeline breakers. Serializes FLAT columns
// to a temp file and reads them back through the same Cursor pull interface, so
// a spilled run and a live input are interchangeable. Same-machine, native
// endianness (temp files never move between hosts).
namespace dftracer::utils::dataframe::spill {

/// Append a Series to `out` (materialized FLAT first). Supports fixed-width,
/// String and Binary columns and list, large list, fixed-size list, map and
/// struct columns of those, and keeps a column's JSON flag, time unit, time
/// zone and name. An InvalidArgument error for a list child that cannot be
/// gathered, and an OutOfMemory one when there is no room.
dstd::Result<void> put_series(ByteWriter& out, const Series& s);

/// At most what put_series of `s` appends.
std::size_t encoded_bytes(const Series& s);

/// Read one Series written by put_series, advancing `p` toward `end`. A Parse
/// error when the bytes end before the column does, and an OutOfMemory one when
/// there is no room for it.
dstd::Result<Series> get_series(const std::uint8_t*& p,
                                const std::uint8_t* end);

/// Approximate in-memory bytes of FLAT columns.
std::size_t columns_bytes(dstd::Span<const Series> cols);
/// What making `c` FLAT allocates, at most: a dictionary, view or selection
/// writes one value a row, so a repeated long value counts once a row.
std::size_t flat_bytes(const Series& c);
/// The most `part` of the `rows` rows of `c` take made FLAT: 0 for no rows.
/// A fixed-width or constant value scales with the rows, a text dictionary or
/// view row counts its longest value, and other text, nested and selection
/// columns can hold all their bytes in a few rows, so all are counted.
std::size_t part_flat_bytes(const Series& c, std::size_t part,
                            std::size_t rows);
/// The most a take of `n` of the `rows` rows of `c` makes FLAT when the
/// indices can repeat: part_flat_bytes, or the largest row times `n` when
/// that is more. A nested column counts the sum of both and its children
/// joined whole, since a gather may join a chunked child first.
std::size_t take_bytes(const Series& c, std::size_t n, std::size_t rows);
/// The gather index a slice or take of a nested column builds for its child
/// values: 8 B for each value below it, at most.
std::size_t child_index_bytes(const Series& c);
/// The most that one row of `c` takes made FLAT.
std::size_t max_row_bytes(const Series& c);
/// Buffers for gathering consecutive rows of a column. Text counts by what
/// these rows hold, in any layout.
std::size_t range_gather_bytes(const Series& c, std::int64_t first,
                               std::int64_t count);
/// The text of the rows [first, first + count) of the text column `h` made
/// FLAT.
std::size_t text_bytes(const dftu_series& h, std::int64_t first,
                       std::int64_t count);
/// What making the rows [first, first + count) of the nested column `c` FLAT
/// allocates. A selection counts the rows that it picks, in any order and as
/// often as it picks them. Chunks are gathered one by one, and then joined when
/// the rows span more than one.
std::size_t nested_gather_bytes(const Series& c, std::int64_t first,
                                std::int64_t count);
/// Child indexes built for one missing row of a fixed-size list or struct.
std::size_t null_child_index_bytes(const dftu_series& h);
/// An upper bound on the encoded length of one row key.
std::size_t max_key_bytes(const dftu_series& h);
/// What a fold of `values` into `state` makes before it reads them: the
/// Float64 copy of each Decimal value read as a number, and the flat copy its
/// cast reads when the value is not FLAT.
std::size_t cast_bytes(const AggState& state,
                       dstd::Span<const Series* const> values);
/// What `rows` nulls in a FLAT column of the type of `like` take, at most.
std::size_t null_rows_bytes(const Series& like, std::size_t rows);
/// The most `c` made a column of the type of `like` allocates: a null and a
/// field that `c` lacks have the width they get there.
std::size_t cast_bytes(const Series& c, const Series& like);
/// The rows of a column that a price counts: all of them, or of a longer column
/// `count` rows from `first` on. No price of a part makes a copy.
struct RowSpan {
    std::int64_t first = 0;
    std::int64_t count = std::numeric_limits<std::int64_t>::max();

    bool is_part(const Series& c) const { return count < c.length(); }
    std::int64_t start(const Series& c) const { return is_part(c) ? first : 0; }
    std::size_t rows(const Series& c) const {
        return static_cast<std::size_t>(std::min(count, c.length()));
    }
    /// What they take made FLAT.
    std::size_t flat_bytes(const Series& c) const;
    /// The most that one of them takes.
    std::size_t max_row_bytes(const Series& c) const;
};
/// What those rows of `values` bring to the sketches of a state like `state`:
/// they start `fresh` groups and are in `fed` groups, each with `dyn_names` dyn
/// cells. The rows of a batch that go into one state add up before
/// @ref agg_sketch_bytes, as the bins of a group open for all of them together.
AggSketches sketches_of(const AggState& state,
                        dstd::Span<const Series* const> values,
                        std::size_t fresh, std::size_t fed = 0,
                        std::size_t dyn_names = 0, const RowSpan& of = {});
/// The most a fresh state of the shape of `state` grows to when it folds
/// `rows` rows of `keys` and `values` with `dyn_names` dyn columns whose names
/// take `dyn_name_bytes`: the state's empty arrays, the name table it interns,
/// a new group a row as its tables grow, room for the sketch bins,
/// and the key and kept value text the new groups copy, a dictionary or view
/// value once a row, and the Float64 copy of a Decimal value.
std::size_t fold_bytes(const AggState& state, std::int64_t rows,
                       dstd::Span<const Series* const> keys,
                       dstd::Span<const Series* const> values,
                       std::size_t dyn_names, std::size_t dyn_name_bytes);
/// The same for rows that open no more than `groups` groups, with `each` as
/// agg_spec_bytes gives it for the specs. With `has_cells` it leaves out the
/// cells of the groups, which @ref agg_growth_bytes has for a state that holds
/// some. The bins of the sketches are not in it: see @ref sketches_of.
std::size_t fold_bytes(const AggState& state, const AggSpecBytes& each,
                       std::int64_t rows, std::int64_t groups,
                       dstd::Span<const Series* const> keys,
                       dstd::Span<const Series* const> values,
                       std::size_t dyn_names, std::size_t dyn_name_bytes,
                       const RowSpan& of = {}, bool has_cells = false);
/// The most that one group gains outside its cells, or in a blob, when such a
/// fold goes into a state that holds groups, but for an array that doubles and
/// the bins of its sketches, which @ref agg_started_sketch_bytes has.
std::size_t group_gain_bytes(const AggState& state, std::int64_t rows,
                             dstd::Span<const Series* const> keys,
                             dstd::Span<const Series* const> values,
                             std::size_t dyn_names, const RowSpan& of = {});
/// The same for all groups of the fold together.
std::size_t groups_gain_bytes(const AggState& state, std::int64_t rows,
                              dstd::Span<const Series* const> keys,
                              dstd::Span<const Series* const> values,
                              std::size_t dyn_names);
using BufferExtents = dstd::HashMap<const void*, std::size_t, dstd::PtrHash>;
/// Bytes each part adds, including growth of shared buffers. A buffer in the
/// file of a @ref PartFile adds none.
std::size_t new_buffer_bytes(dstd::Span<const Series> cols,
                             BufferExtents& seen);

/// Whether the bytes of `view` are in such a file.
bool is_in_part_file(const BufferView& view);

/// Give the private codes of a spill, or its views, the encoding and the shared
/// values of `original`.
void restore_shared(dftu_series& codes, const dftu_series& original);

/// One collect's spill file. It is unlinked as soon as it is created, so
/// nothing stays in the spill directory; the open descriptor and the mappings
/// keep its data. Each spilled part is mapped read-only.
class PartFile {
   public:
    /// The Io error of the spill directory or file when it cannot be made.
    static dstd::Result<dstd::UniquePtr<PartFile>> create();
    /// Use @ref create.
    explicit PartFile(dstd::UniquePtr<common::SpillFile> file);
    ~PartFile();
    PartFile(const PartFile&) = delete;
    PartFile& operator=(const PartFile&) = delete;
    /// Flat values, dictionary codes and the views of much repeated text are
    /// windows over a mapped segment of the file, which small parts share. The
    /// last window to be released unmaps it. A view column of one repeated text
    /// has that text in the file once. A nested column is in the file when each
    /// of its levels is flat or a dictionary. Constants, the values behind
    /// codes and other views and other nested columns stay shared in memory.
    /// Bytes that are in such a file already are not written again. A
    /// common::spill_error() on a write or mapping failure. Call it from one
    /// thread at a time.
    dstd::Result<dstd::Vector<Series>> append(dstd::Span<const Series> cols);

    /// The 32-bit offsets of each FLAT text column of `texts` as 64-bit ones,
    /// for columns whose text stays where it is. They are written block by
    /// block to a file of their own, as a @ref BufferWriter does. `stop` is
    /// asked at each block, and its error comes back. Call it from any thread.
    static dstd::Result<dstd::Vector<BufferView>> widen_offsets(
        dstd::Span<const dftu_series* const> texts,
        const common::SpillFile::StopCheck& stop);

    /// Mapped bytes of a part of the file from `at` on. A mapping keeps the
    /// whole part on the disk, so it holds the charge of that part too.
    struct Segment {
        Segment(void* map, std::size_t size, std::uint64_t from,
                dstd::SharedPtr<const common::SpillCharge> held)
            : addr(map), bytes(size), at(from), charge(std::move(held)) {}
        Segment(const Segment&) = delete;
        Segment& operator=(const Segment&) = delete;
        ~Segment();
        void* addr;
        std::size_t bytes;
        std::uint64_t at;
        dstd::SharedPtr<const common::SpillCharge> charge;
    };

   private:
    /// Maps the written bytes from `base` to `end` of `part`, and room for
    /// later ones where the file may grow to it.
    dstd::Result<dstd::SharedPtr<const Segment>> map_segment(
        const dstd::SharedPtr<const common::SpillPart>& part,
        std::uint64_t base, std::uint64_t end);

    dstd::UniquePtr<common::SpillFile> file_;
    dstd::SharedPtr<const Segment> segment_;
    /// The part of the file that `segment_` maps.
    dstd::SharedPtr<const common::SpillPart> mapped_part_;
};

/// Writes one buffer of a column that can be larger than memory. Its bytes
/// wait in a write buffer, and a full one goes to a file that stays one file in
/// one directory (see common::SpillFile::append_whole), so a short buffer makes
/// none. Needs files that can be mapped. For one thread.
class BufferWriter {
   public:
    using Move = common::SpillFile::Move;

    /// `block` bytes wait, a multiple of the width of what the caller writes
    /// at @ref next. With `closes` the file is closed after each write.
    static dstd::Result<BufferWriter> try_make(std::size_t block,
                                               bool closes = false);

    /// Each call that writes asks `move.stop` once a block.
    dstd::Result<void> put(dstd::ByteView bytes, const Move& move);
    /// @ref move_offsets to the end of the buffer.
    template <class To, class From, class By>
    dstd::Result<void> put_offsets(const From* from, std::int64_t n, By by,
                                   const Move& move) {
        while (n > 0) {
            if (room() < sizeof(To)) DFTRACER_UTILS_TRY_VOID(flush(move));
            const std::int64_t some =
                std::min(n, static_cast<std::int64_t>(room() / sizeof(To)));
            move_offsets(from, some, by, reinterpret_cast<To*>(next()));
            DFTRACER_UTILS_TRY_VOID(
                wrote(static_cast<std::size_t>(some) * sizeof(To), move));
            from += some;
            n -= some;
        }
        return {};
    }
    /// Where the next bytes go and how many fit, at least one, for a caller
    /// that writes them itself and then adds their count with @ref wrote.
    std::uint8_t* next() noexcept { return writable(wait_) + used_; }
    std::size_t room() const noexcept { return wait_.size() - used_; }
    dstd::Result<void> wrote(std::size_t bytes, const Move& move) {
        used_ += bytes;
        return room() == 0 ? flush(move) : dstd::Result<void>{};
    }

    /// The bytes, and the end of the writer: a copy in memory of its size, or
    /// the file, closed and mapped. The space of the file goes with the last
    /// window over them, and its name at once.
    dstd::Result<BufferView> finish(const Move& move);

   private:
    BufferWriter(BufferView wait, bool closes)
        : wait_(std::move(wait)), closes_(closes) {}
    dstd::Result<void> flush(const Move& move);
    dstd::Result<void> write(dstd::ByteView block, const Move& move);

    BufferView wait_;
    std::size_t used_ = 0;
    bool closes_;
    dstd::UniquePtr<common::SpillFile> file_;
};

/// Appends morsels (columns + row count) to a spill file of its own.
class Writer {
   public:
    /// Makes the file. A common::spill_error() when that fails, as for the
    /// other calls when the file cannot be written.
    static dstd::Result<Writer> create();
    dstd::Result<void> write(dstd::Span<const Series> cols, std::int64_t rows);
    dstd::Result<void> close();
    /// The copies count against `promise`, which must outlive the writes, and
    /// only what is more is asked for. With none each write asks for them all.
    void set_promise(const memory::Reservation* promise) noexcept {
        promise_ = promise;
    }
    const memory::Reservation* promise() const noexcept { return promise_; }
    /// The file, for a @ref Reader of what is written so far.
    const dstd::SharedPtr<common::SpillFile>& file() const noexcept {
        return file_;
    }
    std::size_t max_raw_bytes() const noexcept { return max_raw_; }
    std::size_t max_compressed_bytes() const noexcept {
        return max_compressed_;
    }
    /// The bytes written so far: where the next morsel starts.
    std::uint64_t bytes() const noexcept { return file_->size(); }
    std::uint64_t morsel_count() const noexcept { return morsel_count_; }
    /// What it keeps in memory between two writes.
    std::uint64_t buffer_bytes() const noexcept { return blob_.capacity(); }

   private:
    explicit Writer(dstd::SharedPtr<common::SpillFile> file)
        : file_(std::move(file)) {}
    // For the next morsel, by the folder of the last one.
    void choose_compression();

    dstd::SharedPtr<common::SpillFile> file_;
    const memory::Reservation* promise_ = nullptr;
    std::size_t max_raw_ = 0;
    std::size_t max_compressed_ = 0;
    std::uint64_t morsel_count_ = 0;
    ByteWriter blob_;
    dstd::Path folder_;  // that is_compressed_ is for
    bool is_compressed_ = false;
};

/// What reading a morsel of `stored` compressed bytes holds until its columns
/// are made: those bytes and the decompressor.
std::size_t decompress_bytes(std::size_t stored);

/// The size of the largest morsel a run holds, in its bytes, in the child
/// index bytes a take of it builds and in its rows.
struct RunSize {
    std::uint64_t bytes = 0;
    std::uint64_t child_index = 0;
    std::int64_t rows = 0;
};

/// The child index bytes a take of all of `cols` builds.
std::size_t columns_child_index_bytes(dstd::Span<const Series> cols);

/// Writes `cols` (`rows` rows each) to `w` in morsels of at most
/// `rows_per_morsel` rows (at least 1) and `bytes_per_morsel` bytes, or one
/// row, and of fewer when `w` has a promise and there is no room for more.
/// Returns the size of the largest morsel written, or the error of the write.
dstd::Result<RunSize> write_run(Writer& w, dstd::Span<const Series> cols,
                                std::int64_t rows, std::int64_t rows_per_morsel,
                                std::uint64_t bytes_per_morsel = UINT64_MAX);

/// Reads morsels back from a run file. The max_rows hint is ignored: chunks
/// come back exactly as written.
class Reader : public Cursor {
   public:
    /// Reads what `file` holds now, while a writer may still add to it. An Io
    /// error when the file cannot be opened or something cut it.
    static dstd::Result<dstd::UniquePtr<Reader>> open(
        dstd::SharedPtr<const common::SpillFile> file);
    /// Use @ref open.
    explicit Reader(common::SpillFile::Reader in);
    ~Reader() override;
    /// The next morsel, no morsel at the end, or an Io error for a short read
    /// or a Parse one for a corrupt run.
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override;
    /// Moves to `pos`, the start of a morsel (a value of Writer::bytes()), so
    /// the next call of next() reads that morsel. An Io error past the end.
    dstd::Result<void> seek(std::uint64_t pos);
    /// Frees the read buffer, which the next call of next() makes again.
    void drop_buffer() noexcept;
    /// Takes the read buffer of `from`, which makes its own again.
    void take_buffer(Reader& from) noexcept { raw_ = std::move(from.raw_); }
    std::uint64_t buffer_bytes() const noexcept { return raw_.capacity(); }
    /// What the next call of next() takes beside the buffer that it has, and 0
    /// at the end. The errors of next().
    dstd::Result<std::uint64_t> next_bytes();
    /// Whether a morsel is left to read.
    bool has_next() const noexcept { return pos_ < in_.end(); }
    /// As @ref Writer::set_promise, for the buffers and columns of a read.
    void set_promise(const memory::Reservation* promise) noexcept {
        promise_ = promise;
    }

   private:
    // The sizes before the payload of a morsel.
    struct Head {
        std::int64_t stored = 0;
        std::int64_t raw = 0;
    };
    // Reads head_ of the morsel at pos_, when that is not done yet.
    dstd::Result<void> read_head();
    // What the morsel of head_ takes beside raw_.
    std::size_t head_bytes() const noexcept;
    dstd::Result<void> read(std::uint64_t from, void* to, std::size_t n);

    common::SpillFile::Reader in_;
    const memory::Reservation* promise_ = nullptr;
    std::uint64_t pos_ = 0;
    dstd::Optional<Head> head_;
    dstd::RawBuffer<char> raw_;
};

/// The bytes from `first` to `end` of an aggregation run file: one run, the
/// groups of an AggState sorted by composite key.
struct AggRun {
    std::uint64_t first = 0;
    std::uint64_t end = 0;
};

/// Appends the groups of `state` to `file` as one run, each as its
/// agg_extract_group() + agg_serialize() blob behind a u32 length, and closes
/// the file. A common::spill_error() if it cannot be written, which leaves it
/// as long as it was.
dstd::Result<AggRun> write_agg_run(AggState& state, common::SpillFile& file);

/// Appends all runs of `from` to `to` and closes it. A copy that fails leaves
/// `to` as long as it was.
dstd::Result<void> append_agg_runs(
    dstd::SharedPtr<const common::SpillFile> from, common::SpillFile& to);

/// Streams one run's single-group states back in key order.
class AggRunReader {
   public:
    /// Reads the first group of `run` in `file`. The readers of one file share
    /// its handle when they come from copies of one `file`. `group_fixed` is as
    /// for the constructor. An Io error for a short read, a Parse one for a
    /// corrupt run, and under the hard cap an OutOfMemory one when the pool has
    /// no room for a group's state.
    static dstd::Result<dstd::UniquePtr<AggRunReader>> open(
        common::SpillFile::Reader file, const AggRun& run,
        std::size_t group_fixed);
    /// Use @ref open. `group_fixed` is the bytes a state of one group holds
    /// before its values, add_sat(agg_empty_bytes, agg_group_bytes) of its
    /// specs.
    AggRunReader(common::SpillFile::Reader file, const AggRun& run,
                 std::size_t group_fixed);
    AggRunReader(const AggRunReader&) = delete;
    AggRunReader& operator=(const AggRunReader&) = delete;
    bool valid() const { return valid_; }
    const AggState& state() const { return *cur_; }
    /// Reads the next group; the errors of @ref open. After one each later
    /// call gives it again.
    dstd::Result<void> advance();

    /// The read buffer each open reader holds, about one stdio buffer, since
    /// a merge holds a reader for each run.
    static constexpr std::size_t READ_BUFFER_BYTES = 4096;

   private:
    dstd::Result<void> read_group();
    // Fills `out` from pos_, which the run must hold.
    dstd::Result<void> read(dstd::Span<std::uint8_t> out);

    common::SpillFile::Reader in_;
    std::uint64_t pos_ = 0;
    std::uint64_t end_ = 0;
    std::size_t group_fixed_ = 0;
    // The bytes from pos_ on are at [first_, held_) of the buffer.
    std::size_t first_ = 0;
    std::size_t held_ = 0;
    std::uint8_t buffer_[READ_BUFFER_BYTES];
    AggStatePtr cur_;
    dstd::Optional<dstd::Error> failed_;
    bool valid_ = false;
};

/// The columns of `pieces`, at least one, each joined into one FLAT column, or
/// none when there is no room for the `bytes` they take beside `promise` or
/// they cannot be joined. The pieces have the types of the first.
dstd::Optional<dstd::Vector<Series>> join_flat(
    dstd::Span<const dstd::Vector<Series>* const> pieces, std::size_t bytes,
    const memory::Reservation* promise = nullptr);

/// Whether the columns of `a` and `b` have the same types, one by one.
bool same_types(dstd::Span<const Series> a, dstd::Span<const Series> b);

/// What a column of a small piece takes to hold besides its buffers.
inline constexpr std::size_t PIECE_COLUMN_BYTES = 512;

/// The size that small morsels of a spool on RunFiles are written at.
inline constexpr std::uint64_t SPOOL_WRITE_BYTES = std::uint64_t{64} << 10;
/// SPOOL_WRITE_BYTES, or what a test sets in its place.
std::uint64_t spool_write_bytes() noexcept;

class Spool;

/// Up to `max_files` run files that any number of spools write to in turn. The
/// spools hold at most `memory` bytes among them before they go to disk. They
/// share the handle and the buffers of each file, so only one task at a time
/// may use them, and the first reader ends the writes to its file.
///
/// With the `budget` of the operation, the small morsels of a spool that went
/// to disk wait in memory until they make one write of SPOOL_WRITE_BYTES, or of
/// less when those of all `spools` would pass an eighth of the budget. The
/// first reader writes what still waits. Without a budget nothing waits.
class RunFiles {
   public:
    RunFiles(std::size_t max_files, std::uint64_t memory,
             std::uint64_t budget = 0, std::size_t spools = 1);
    RunFiles(const RunFiles&) = delete;
    RunFiles& operator=(const RunFiles&) = delete;

    /// The memory of the morsels that wait, of every spool.
    std::uint64_t waiting_bytes() const noexcept { return waiting_bytes_; }
    /// The rows in memory of every spool, those that wait with them, and what
    /// the spools keep about their files, as @ref Spool::resident_bytes.
    std::uint64_t resident_bytes() const noexcept {
        return held_ + waiting_bytes_ + place_bytes_;
    }
    /// Writes them. No reader may be open.
    dstd::Result<void> write_waiting();
    /// As @ref Writer::set_promise, for the files of all spools here and their
    /// readers, and for the joins of the morsels that wait. It must outlive
    /// them.
    void set_promise(const memory::Reservation* promise) noexcept;

   private:
    friend class Spool;
    struct File {
        dstd::SharedPtr<common::SpillFile> file;
        dstd::UniquePtr<Writer> writer;  // until the first reader
        dstd::SharedPtr<Reader> reader;
    };
    // The file that the next spool writes to.
    dstd::Result<std::size_t> take();
    dstd::Result<dstd::SharedPtr<Reader>> reader(std::size_t file);
    // Joins the morsels that wait, which frees all but their buffers, and
    // writes them when that leaves less than half of the room.
    dstd::Result<void> make_room();

    std::size_t max_files_;
    std::uint64_t memory_;
    std::uint64_t most_waiting_bytes_;
    std::uint64_t write_bytes_;
    std::uint64_t waiting_bytes_ = 0;
    dstd::Vector<Spool*> waiting_;  // those with morsels that wait
    std::uint64_t held_ = 0;
    std::uint64_t place_bytes_ = 0;
    std::size_t taken_ = 0;
    dstd::Vector<File> files_;
    const memory::Reservation* promise_ = nullptr;
};

#if DFTRACER_UTILS_TEST_PROBES
inline std::atomic<std::int64_t> g_spool_row_limit{0};
inline std::atomic<std::uint64_t> g_spool_split_count{0};
/// The morsels that all writers have written.
inline std::atomic<std::uint64_t> g_spill_write_count{0};
/// The rows that the joins of waiting morsels have copied.
inline std::atomic<std::uint64_t> g_spool_joined_rows{0};
/// Stands for SPOOL_WRITE_BYTES when it is not 0.
inline std::atomic<std::uint64_t> g_spool_write_bytes{0};
#endif

/// A replayable copy of a morsel stream: keeps morsels in memory up to `budget`
/// bytes, spilling the overflow to a temp run. Lets a two-pass sink read its
/// upstream once (feed via add) and re-scan it (reader) with bounded memory,
/// regardless of how expensive the source is to reproduce.
class Spool {
   public:
    explicit Spool(std::uint64_t budget) : budget_(budget) {}
    /// The overflow goes to one of `files`.
    Spool(std::uint64_t budget, dstd::SharedPtr<RunFiles> files);
    ~Spool() { drop(); }
    Spool(const Spool&) = delete;
    Spool& operator=(const Spool&) = delete;
    /// Take ownership of one morsel (it may go to memory or disk). An error
    /// when the run file cannot be made or written, which each later call but
    /// @ref drop gives again. Adding after a reader is fatal.
    dstd::Result<void> add(dstd::Vector<Series> columns, std::int64_t rows);
    /// Replay the rows in order. A morsel can arrive in several pieces.
    /// Call after all adds, as often as needed. Returns an Io error if the
    /// run cannot be closed or opened. A read that failed can be called again.
    dstd::Result<dstd::UniquePtr<Cursor>> reader();
    /// As reader(), but the last one: each morsel in memory leaves the spool
    /// when it is read. Fatal on RunFiles.
    dstd::Result<dstd::UniquePtr<Cursor>> last_reader();
    enum class Reverse { Blocks, Pieces };
    /// Replay the last block first. By default the rows of each block stay
    /// in order. Use Reverse::Pieces to walk backwards through the rows of
    /// each piece. The same rules as reader(). Reverse::Blocks is fatal on
    /// RunFiles with a budget, which join blocks.
    dstd::Result<dstd::UniquePtr<Cursor>> reverse_reader(
        Reverse order = Reverse::Blocks);
    /// Move the morsels held in memory to disk, and every later one with them,
    /// and return the bytes freed. Does nothing after a reader or on RunFiles.
    /// The errors of @ref add.
    dstd::Result<std::uint64_t> spill();
    /// Let every morsel and the run file go. No reader may be left, and no
    /// call may follow but this one.
    void drop() noexcept;
    /// As @ref Writer::set_promise, for the writes and for each reader opened
    /// from then on. A spool on RunFiles has the promise of those.
    void set_promise(const memory::Reservation* promise) noexcept;
    /// The rows in memory.
    std::uint64_t memory_bytes() const noexcept {
        return bytes_ + waiting_bytes_;
    }
    /// Those and what it keeps about its file, which no spill frees.
    std::uint64_t resident_bytes() const noexcept;
    /// The bytes that @ref spill would free: none after a reader.
    std::uint64_t spillable_bytes() const noexcept {
        return read_ ? 0 : bytes_;
    }
    /// Whether the overflow went to disk.
    bool spilled() const noexcept { return spilling_; }
    /// The bytes of every morsel added, in memory or on disk.
    std::uint64_t total_bytes() const noexcept { return total_bytes_; }
    /// The rows of every morsel added.
    std::int64_t rows() const noexcept { return rows_; }
    /// The bytes of the largest morsel that a reader gives.
    std::uint64_t largest_bytes() const noexcept { return largest_bytes_; }

   private:
    friend class RunFiles;
    dstd::Result<dstd::UniquePtr<Cursor>> make_reader(bool is_last);
    // The work of add(). `bytes` are those of the columns.
    dstd::Result<void> keep(dstd::Vector<Series> columns, std::int64_t rows,
                            std::size_t bytes);
    dstd::Result<void> write(Writer& writer, dstd::Span<const Series> columns,
                             std::int64_t rows);
    // Keeps a small morsel until there is enough for one write.
    dstd::Result<void> gather(Writer& writer, dstd::Vector<Series> columns,
                              std::int64_t rows);
    // Joins the last of the morsels that wait: each that has at most `times`
    // the rows of those after it.
    void join_last(std::int64_t times);
    // Makes one of those from `first` on when there is room for the copy.
    void join_from(std::size_t first);
    // Writes the morsels that wait as one, or as they are with no room for it.
    dstd::Result<void> write_waiting();
    void forget_waiting() noexcept;
    void set_waiting_bytes(std::size_t bytes) noexcept;
    std::size_t place_bytes() const noexcept;
    dstd::Result<void> open_run();
    dstd::Result<void> close_run();
    // Closes the run and opens a reader on it, or none when nothing spilled.
    dstd::Result<dstd::SharedPtr<Reader>> open_disk();

    std::uint64_t budget_;
    std::size_t bytes_ = 0;
    std::uint64_t total_bytes_ = 0;
    std::uint64_t largest_bytes_ = 0;
    std::int64_t rows_ = 0;
    bool spilling_ = false;
    bool read_ = false;  // reader() ran: the spool no longer takes morsels
    dstd::Vector<Morsel> mem_;
    dstd::Vector<std::uint64_t> offsets_;  // where each spilled morsel starts
    dstd::Vector<dstd::Pair<std::size_t, std::size_t>> splits_;
    dstd::SharedPtr<common::SpillFile> run_;
    dstd::UniquePtr<Writer> writer_;       // until the first reader
    dstd::UniquePtr<Spool> prefix_;
    dstd::SharedPtr<RunFiles> files_;
    std::size_t file_ = 0;                 // its place in `files_`
    dstd::Vector<Morsel> waiting_;         // on their way to the file
    std::size_t waiting_bytes_ = 0;
    dstd::Optional<dstd::Error> failed_;   // of the first add() that failed
    const memory::Reservation* promise_ = nullptr;
};

/// `count` spools for the parts of a hash split, which hold no row in memory.
/// Their run is one file, removed with the last of them, so a split opens one
/// file however many parts it has. As for RunFiles, every write comes before
/// the first read, and with a `budget` small morsels are written together.
dstd::Vector<dstd::UniquePtr<Spool>> make_part_spools(std::size_t count,
                                                      std::uint64_t budget = 0);
/// The same on `files`.
dstd::Vector<dstd::UniquePtr<Spool>> make_part_spools(
    std::size_t count, const dstd::SharedPtr<RunFiles>& files);

}  // namespace dftracer::utils::dataframe::spill

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_SPILL_H
