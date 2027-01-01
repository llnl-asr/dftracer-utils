// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_JOIN_H
#define DFTRACER_UTILS_DATAFRAME_JOIN_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/key_table.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/pool.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <utility>

namespace dftracer::utils::dataframe {

/// The joins that give the right rows no left row matches.
inline bool keeps_unmatched_right(JoinHow how) {
    return how == JoinHow::Right || how == JoinHow::Outer;
}
struct KeyView;

/// Whether `how` is one of the JoinHow enumerators (an int cast from C may
/// not be).
bool valid_join_how(JoinHow how) noexcept;

/// A 64-bit key or key hash to the number of the first row that has it.
using FirstRows =
    KeyTable<std::uint64_t, dstd::Hash<std::uint64_t>, std::int64_t>;

/// Which right columns a join emits, and under what names: every right column
/// except a key sharing its left key's name, suffixed where it collides with a
/// left name. Empty for Semi / Anti. Lookup keeps every right column but the
/// keys, unsuffixed; `fills` holds the left column each fills, or -1 when it
/// is appended. Nest keeps every right column, inside its one list column.
/// An InvalidArgument error on an uneven key list.
struct JoinRightLayout {
    dstd::Vector<std::size_t> keep;
    dstd::Vector<dstd::SharedString> names;
    dstd::Vector<std::int64_t> fills;
};
/// `LeftName` and `RightName` are dstd::String or dstd::SharedString.
template <class LeftName, class RightName>
dstd::Result<JoinRightLayout> join_right_layout(
    dstd::Span<const LeftName> left_names,
    dstd::Span<const RightName> right_names,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix);

/// Output column names of a join: `left_names`, then join_right_layout's.
/// A NotFound error if a key is absent from its side.
template <class RightName>
dstd::Result<dstd::Vector<dstd::String>> join_out_names(
    dstd::Span<const dstd::String> left_names,
    dstd::Span<const RightName> right_names,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix);

/// Output fields of a join: join_out_names zipped with the left / right column
/// types, every field nullable. The errors of @ref join_out_names.
dstd::Result<dstd::Vector<Field>> join_out_fields(
    dstd::Span<const Field> left, dstd::Span<const Field> right,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix);

/// Where the probe of a left chunk goes on: the next left row, and the right
/// row its matches go on from, or -1 for all of them.
struct ProbePlace {
    std::int64_t left = 0;
    std::int64_t right = -1;
    /// What the probes of one chunk keep for the next one, so a new chunk
    /// starts from a new place: the pairs the last one gave, the left keys
    /// FLAT and the size of the left rows, each read once.
    struct Kept {
        std::int64_t gave = 0;
        DataFrame keys;
        /// Those of `keys` that the left rows do not hold, for a join that
        /// counts against a promise: the owner of the place counts them.
        std::uint64_t key_bytes = 0;
        dstd::Optional<std::size_t> mean;
        dstd::Optional<std::size_t> widest;
    } kept;
};

/// Where the flush of the unmatched right rows goes on: the next right row, and
/// the rows that the last piece gave.
struct FlushPlace {
    std::int64_t right = 0;
    std::int64_t gave = 0;
};

/// The probes that stopped before the end of their left chunk, since the
/// process started. For tests.
std::uint64_t join_probe_pauses();

#if DFTRACER_UTILS_TEST_PROBES
/// The pairs that all probes listed, and the most bytes the pair lists of one
/// probe held.
extern std::atomic<std::uint64_t> g_join_pairs_listed;
extern std::atomic<std::uint64_t> g_join_list_bytes;
/// Stands for the most items that the lists of one nest batch hold when it is
/// not 0.
extern std::atomic<std::size_t> g_join_most_items;
#endif

/// An InvalidArgument error for a key type with no value for each row.
dstd::Result<void> check_join_key(TypeId type);

/// Gives each column, and the columns inside it, the offset widths of the field
/// of its name. A column with no such field stays as it is, and so does a
/// difference in more than the offsets. An OutOfMemory error when there is no
/// room beside `promise`, and an InvalidArgument one for more text than 32-bit
/// offsets hold.
dstd::Result<void> match_offsets(DataFrame& frame,
                                 dstd::Span<const Field> fields,
                                 const memory::Reservation* promise = nullptr);

/// The bytes the rows `picks` of `columns` take once gathered FLAT.
std::size_t gathered_bytes(dstd::Span<const Series> columns,
                           dstd::Span<const std::int64_t> picks);

/// The bytes of each of the `rows` rows of some columns once gathered FLAT. It
/// sizes a window of rows at a time, so read them in order. The columns must
/// outlive it.
class RowBytes {
   public:
    /// The most rows it lists at a time.
    static constexpr std::int64_t WINDOW = 1 << 12;

    RowBytes() = default;
    /// All the columns but the one at `left_out`, if any.
    RowBytes(dstd::Span<const Series> columns, std::int64_t rows,
             dstd::Optional<std::size_t> left_out = {});
    /// Whether all rows have one size.
    bool is_fixed() const noexcept { return !size_rows_; }
    std::size_t operator[](std::int64_t row) {
        if (!size_rows_) return fixed_;
        const auto sized = static_cast<std::int64_t>(window_.size());
        if (row < first_ || row >= first_ + sized) move_to(row);
        return window_[static_cast<std::size_t>(row - first_)];
    }

   private:
    void move_to(std::int64_t row);

    std::int64_t rows_ = 0;
    std::size_t fixed_ = 0;
    // Set when the bytes of a row depend on its values: those of the rows from
    // the first one on.
    dstd::Function<void(std::int64_t, dstd::Span<std::size_t>)> size_rows_;
    std::int64_t first_ = 0;
    dstd::Vector<std::size_t> window_;
};

/// Counts leading rows of some columns that fit a room once gathered FLAT. The
/// columns must outlive it.
class RowsThatFit {
   public:
    explicit RowsThatFit(dstd::Span<const Series> columns);

    /// How many leading rows of [first, last) fit `room` bytes with `extra`
    /// bytes more each. Their bytes leave `room`.
    std::int64_t count(std::int64_t first, std::int64_t last,
                       std::uint64_t extra, std::uint64_t& room) const {
        if (varying_) return varying_(first, last, extra, room);
        const std::uint64_t each = dstd::bits::add_sat(fixed_, extra);
        auto rows = static_cast<std::uint64_t>(last - first);
        if (dstd::bits::mul_sat(rows, each) > room) rows = room / each;
        room -= rows * each;
        return static_cast<std::int64_t>(rows);
    }

   private:
    std::uint64_t fixed_ = 0;
    // Set when the bytes of a row depend on its values.
    dstd::Function<std::int64_t(std::int64_t, std::int64_t, std::uint64_t,
                                std::uint64_t&)>
        varying_;
};

/// The size of the right rows a join gathers, once FLAT.
struct RowSpread {
    dstd::Vector<std::size_t> columns;
    std::size_t widest = 0;
    std::size_t mean = 0;
};

/// How an index reads a right key: as it is, an integer as a double, or JSON as
/// plain text.
enum class KeyForm : std::uint8_t { Own, Double, Text };

// Zero slots selects the hash map.
struct JoinIndex {
    std::uint64_t base = 0;
    std::size_t slots = 0;
};

/// The least and the most of one integer key of some right parts, for an index
/// by its value.
class JoinKeySpan {
   public:
    void add(const DataFrame& part, dstd::Span<const dstd::String> keys);
    /// The index of their `rows` rows: the hash map when the keys are far apart
    /// or none came.
    JoinIndex index(std::size_t rows) const;

   private:
    bool is_dense_ = true;
    TypeId type_ = TypeId::Unknown;
    std::uint64_t least_ = ~std::uint64_t{0};
    std::uint64_t most_ = 0;
};

/// What a join of some right parts holds at most before its first probe ends:
/// the rows, their index, and a second one when a declared left key needs it.
/// With `frees_columns` the parts lose each column once it is joined. What it
/// is made of must outlive it.
class JoinBuildPrice {
   public:
    JoinBuildPrice(dstd::Span<const Field> left_fields,
                   dstd::Span<const dstd::String> left_on,
                   dstd::Span<const dstd::String> right_on, JoinHow how,
                   bool nulls_equal, bool frees_columns = false)
        : left_fields_(left_fields),
          left_on_(left_on),
          right_on_(right_on),
          how_(how),
          nulls_equal_(nulls_equal),
          frees_columns_(frees_columns) {}

    void add(const DataFrame& part);
    /// What the parts take at most, when their columns have `column_bytes`.
    std::size_t peak(std::size_t column_bytes) const;
    /// What stays beside the joined rows.
    std::size_t kept_bytes() const;
    JoinIndex index() const { return span_.index(rows_); }

   private:
    struct Merge {
        std::size_t bytes = 0;
        std::size_t codes = 0;
        // Whether every part has the dictionary of the first one.
        bool keeps_codes = false;
    };
    void add_merge(const DataFrame& part);

    dstd::Span<const Field> left_fields_;
    dstd::Span<const dstd::String> left_on_;
    dstd::Span<const dstd::String> right_on_;
    JoinHow how_;
    bool nulls_equal_;
    bool frees_columns_;
    bool has_value_index_ = false;
    bool has_typed_overlap_ = false;
    bool has_second_index_ = false;
    dstd::Optional<DataFrame> first_;
    std::size_t part_count_ = 0;
    std::size_t rows_ = 0;
    std::size_t copies_ = 0;
    // The views of a key that only a join of one part makes.
    std::size_t lone_views_ = 0;
    std::size_t views_ = 0;
    std::size_t value_keys_ = 0;
    std::size_t second_keys_ = 0;
    dstd::Vector<Merge> merges_;
    JoinKeySpan span_;
};

/// The build side of a hash join, probed by one or more left chunks. The
/// right frame is hashed once on `right_on`; each probe() joins one left chunk
/// against it and returns that chunk's output rows in left order. A
/// right-preserving join (Right / Outer) remembers which right rows matched
/// across probes and emits the rest from flush() once every left chunk has
/// been probed. The eager DataFrame join is one probe plus one flush.
class HashJoin {
   public:
    /// Validates `how`, the key arity and the right key columns; a left key is
    /// validated by the first probe. With `nulls_equal` a null key cell matches
    /// another null key cell (never a value); it is refused for a cross, lookup
    /// or nest join. A NotFound or InvalidArgument error naming the offending
    /// key.
    ///
    /// All that the join makes counts against `promise`, which must outlive
    /// it, and only what is more is asked for. With none it asks under a hard
    /// cap that the user set. An OutOfMemory error when there is no room: a
    /// caller that goes on in a smaller form keeps shares of the right columns.
    static dstd::Result<HashJoin> make(
        DataFrame right, dstd::Vector<dstd::String> left_on,
        dstd::Vector<dstd::String> right_on, JoinHow how, dstd::String suffix,
        bool nulls_equal = false, dstd::Optional<JoinIndex> index = {},
        const memory::Reservation* promise = nullptr);

    /// As @ref make for right rows that no left row can match, so without an
    /// index: call nothing but the flush.
    static dstd::Result<HashJoin> make_unprobed(
        DataFrame right, dstd::Vector<dstd::String> left_on,
        dstd::Vector<dstd::String> right_on, JoinHow how, dstd::String suffix,
        bool nulls_equal, const memory::Reservation* promise);

    /// The checks of @ref make.
    static dstd::Result<void> check(const DataFrame& right,
                                    dstd::Span<const dstd::String> left_on,
                                    dstd::Span<const dstd::String> right_on,
                                    JoinHow how, dstd::StringView suffix,
                                    bool nulls_equal);

    /// join_out_names over this build side's column names.
    dstd::Result<dstd::Vector<dstd::String>> out_names(
        dstd::Span<const dstd::String> left_names) const;

    /// Join one left chunk. A NotFound error if a left key is absent; an
    /// InvalidArgument one if a key pair's types differ (not for Lookup or
    /// Nest, nor for two of Int64, UInt64 and Float64), or for a Lookup key
    /// whose right rows differ or a filled left cell that holds a value.
    ///
    /// With `left_matched`, the probe of one block of a right side that is
    /// joined block by block: it sets `left_matched[i]` for each left row i
    /// that matches, and leaves out the rows that depend on no block matching
    /// (the unmatched left rows of Left, Outer, Anti and Nest, and every Semi
    /// row), which the caller emits once all blocks are probed. Not for Lookup.
    dstd::Result<DataFrame> probe(const DataFrame& left,
                                  dstd::Span<std::uint8_t> left_matched = {});

    /// As @ref probe, from `at` on and for about `bytes` of gathered rows: the
    /// probe stops when they are full, and `at` moves past the pairs it gave.
    /// `at.left` is the row count of `left` at the end. The outputs, one after
    /// the other, are the rows of probe() in their order. One can hold no row.
    /// A pair, or the list of a Nest row, larger than `bytes` leaves alone.
    /// NO_SPILL_BUDGET sets no limit. An OutOfMemory error, with `at` not
    /// moved, when there is no room for one row. A Right or Outer join keeps
    /// this error: each later probe and flush gives it. A Nest also stops
    /// before its lists pass the items that 32-bit offsets count, and one
    /// longer list is an InvalidArgument error.
    dstd::Result<DataFrame> probe_some(
        const DataFrame& left, ProbePlace& at, std::uint64_t bytes,
        dstd::Span<std::uint8_t> left_matched = {});

    /// Lookup over a right side that holds one row per key (the first right
    /// row of each key): `per_row[i]` is -1, or the value column in which some
    /// right row of the key of row i differs from row i, as a search
    /// over all the right rows would find. Call before the first probe.
    dstd::Result<void> set_lookup_conflicts(
        dstd::Span<const std::int64_t> per_row);

    /// The unmatched right rows of a Right / Outer join: a left column is
    /// null, except a key sharing its right key's name, which carries the
    /// right value. `left_templates` supplies one Series per left column,
    /// read only for its type (any length). Empty for every other `how`.
    dstd::Result<DataFrame> flush(
        dstd::Span<const dstd::SharedString> left_names,
        dstd::Span<const Series> left_templates);
    dstd::Result<DataFrame> flush(dstd::Span<const dstd::String> left_names,
                                  dstd::Span<const Series> left_templates);

    /// As @ref flush, from `at` on and for at most `bytes` of rows, one row at
    /// least; `at` moves past them. Empty once all rows have left.
    /// NO_SPILL_BUDGET sets no limit. An OutOfMemory error, with `at` not
    /// moved, when there is no room for one row.
    dstd::Result<DataFrame> flush_some(
        dstd::Span<const dstd::SharedString> left_names,
        dstd::Span<const Series> left_templates, FlushPlace& at,
        std::uint64_t bytes);

    JoinHow how() const noexcept { return how_; }
    const DataFrame& right() const noexcept { return right_; }
    /// Up to Holder::MOST_FLOOR, a bound on what the join with `left` makes, as
    /// far as the index tells. More says only that it can pass that floor.
    std::uint64_t most_bytes(const DataFrame& left);
    /// From here on its memory counts against `promise`, as for @ref make.
    void count_against(const memory::Reservation* promise) noexcept {
        promise_ = promise;
    }

   private:
    HashJoin(DataFrame right, dstd::Vector<dstd::String> left_on,
             dstd::Vector<dstd::String> right_on, JoinHow how,
             dstd::String suffix, bool nulls_equal,
             const memory::Reservation* promise);
    static dstd::Result<HashJoin> make_unindexed(
        DataFrame right, dstd::Vector<dstd::String> left_on,
        dstd::Vector<dstd::String> right_on, JoinHow how, dstd::String suffix,
        bool nulls_equal, const memory::Reservation* promise);
    /// Marks no right row as matched.
    dstd::Result<void> make_marks();
    /// @ref probe_some and @ref flush_some without the name in an error.
    dstd::Result<DataFrame> probe_rows(const DataFrame& left, ProbePlace& at,
                                       std::uint64_t bytes,
                                       dstd::Span<std::uint8_t> left_matched);
    dstd::Result<DataFrame> flush_rows(
        dstd::Span<const dstd::SharedString> left_names,
        dstd::Span<const Series> left_templates, FlushPlace& at,
        std::uint64_t bytes);
    /// Makes the keys that `index_` lacks, each FLAT and in its form. `room`
    /// has them and `more` bytes.
    dstd::Result<void> make_keys(std::size_t more, memory::Reservation& room);
    /// Makes those keys and indexes the right rows by them.
    dstd::Result<void> build_index(JoinIndex index);
    const Series& right_key(std::size_t p) const;
    template <class Name>
    dstd::Result<dstd::Vector<std::int64_t>> left_key_indices(
        dstd::Span<const Name> left_names) const;
    /// Lookup and Nest: the probe, rows matched by value.
    dstd::Result<DataFrame> probe_values(const DataFrame& whole,
                                         dstd::Span<const std::int64_t> key_idx,
                                         ProbePlace& at, std::uint64_t bytes,
                                         dstd::Span<std::uint8_t> left_matched);
    const RowSpread& right_spread(
        dstd::Span<const dstd::SharedString> left_names);
    /// The left key columns FLAT, read once a chunk, in the types of
    /// @ref meet_keys.
    dstd::Result<void> keep_keys(const DataFrame& left,
                                 dstd::Span<const std::int64_t> key_idx,
                                 ProbePlace& at);
    /// Gives each left key the type of its right key: two integers match by
    /// their exact value, an integer and a float as doubles, JSON and text as
    /// plain text. A lookup and a nest leave numbers of two types to the value
    /// index. The right keys are indexed once more for a float beside an
    /// integer right key and for text beside a JSON one. Both indexes stay
    /// while there is room, and no left chunk changes what a later one matches.
    dstd::Result<void> meet_keys(dstd::Span<Series> left_keys);
    /// Whether the index reads the right keys in the types they have.
    bool has_own_keys() const;
    /// Makes `index_` one of the keys in `forms`. The one of the keys in their
    /// own types stays beside it, or goes when there is no room for both. After
    /// an OutOfMemory error there is none, and a later probe makes its own.
    dstd::Result<void> index_as(dstd::Vector<KeyForm> forms);
    /// What a gather of right rows `idx` makes before it starts: it joins the
    /// chunks of some columns that it reads out of order. One row is always in
    /// order, so a high count cuts an output and refuses no row.
    template <class Idx>
    std::size_t joined_bytes(dstd::Span<const std::size_t> columns,
                             dstd::Span<const Idx> idx);
    /// How many of the first pairs leave in `limit` bytes, one at least.
    /// The bytes that it asks for are held in `room`, and fewer pairs are tried
    /// until they fit. A side that leaves whole and in
    /// order is shared, and a cut makes it a copy. With no `left_idx` pair k
    /// holds left row `at.left` + k, and the left rows leave as a slice.
    template <class Idx>
    dstd::Result<std::size_t> fit(const DataFrame& left, ProbePlace& at,
                                  dstd::Span<const Idx> left_idx,
                                  dstd::Span<const Idx> right_idx,
                                  std::size_t limit, memory::Reservation& room);
    /// The first right row of each group of equal keys, per left row, -1
    /// when none; by the typed index when it is there and every key pair
    /// shares an exact type, else by value keys. A Nest by value keys gives the
    /// place of the group in `by_value` of the index in its stead.
    dstd::Result<RowVector> heads(dstd::Span<const Series> left_keys,
                                  bool typed) const;
    /// How many rows the group has for which @ref heads gave `head`; `views`
    /// read the right keys.
    std::size_t member_count(dstd::Span<const KeyView> views, std::int64_t head,
                             bool typed) const;
    /// Adds them to `out`, or none of them when there is no room.
    dstd::Result<void> add_members(dstd::Span<const KeyView> views,
                                   std::int64_t head, bool typed,
                                   RowVector& out) const;
    /// Frees the typed index first, unless left rows of the key types still
    /// need it. An OutOfMemory error when there is no room, and then the typed
    /// index is there again if it has the room it had.
    dstd::Result<void> build_value_index();
    /// Fills `by_value` of the index and the conflicts of its groups.
    dstd::Result<void> index_values();
    /// Lookup: sets `out`, per first row of a group of equal keys -1, or a
    /// value column in which some row of the group differs from the first.
    dstd::Result<void> find_conflicts(bool typed, RowVector& out);
    // Gives the first right row of each key the conflict that `given` has for
    // any row of the key, where `out` has none.
    dstd::Result<void> add_conflicts(bool typed,
                                     dstd::Span<const std::int64_t> given,
                                     RowVector& out) const;
    /// The key position whose right key shares the name of left column `li`,
    /// or -1.
    template <class Name>
    std::int64_t shared_key_of(dstd::Span<const Name> left_names,
                               std::size_t li) const;

    DataFrame right_;
    dstd::Vector<dstd::String> left_on_;
    dstd::Vector<dstd::String> right_on_;
    JoinHow how_;
    dstd::String suffix_;
    bool nulls_equal_ = false;  // a null key matches a null key
    const memory::Reservation* promise_ = nullptr;
    // The right rows by their keys, each key in one form.
    struct KeyIndex {
        dstd::Vector<KeyForm> forms;
        dstd::Vector<Series> keys;
        // The 64-bit key hash of each right row to the first row with it; rows
        // sharing a hash chain through `next` (ascending), and a probe compares
        // the key cells exactly along the chain, so a hash collision costs a
        // compare, never a wrong match.
        FirstRows first;
        // In place of `first` for a single integer key over a dense range: the
        // first row of each key value, indexed by value - direct_base.
        RowVector direct;
        std::uint64_t direct_base = 0;
        RowVector next;
        // Whether the index above is there: the one by value takes its place
        // when it holds every right row with a key.
        bool is_typed = false;
        // Lookup and Nest by value: the rows of each value key, in order.
        dstd::StringViewMap<dstd::Vector<std::int64_t>> by_value;
        bool has_values = false;
        // Whether some right rows have one typed key.
        bool has_repeats = false;
        RowVector conflicts;
        // Those of the groups by value, while the typed index stays beside
        // them.
        RowVector value_conflicts;

        bool is_there() const { return is_typed || has_values; }
    };
    KeyIndex index_;
    // Another one, or none.
    KeyIndex spare_;
    // For an index of the keys in their own types.
    JoinIndex own_;
    // The error of a probe that set flags for rows it did not give. Each later
    // call gives it.
    dstd::Optional<dstd::Error> failed_;
    // Per key: a word that no right key holds, once a left key needed it.
    dstd::Vector<dstd::Optional<std::uint64_t>> absent_;
    bool conflicts_given_ = false;
    // What set_lookup_conflicts() got, for a JSON key.
    RowVector given_conflicts_;
    Scratch<std::atomic<std::uint8_t>> right_matched_;
    dstd::Optional<RowSpread> spread_;
    /// The bytes that joining the chunks of a right column takes, for a gather
    /// of `from_rows` rows or more. Read once a column.
    struct ChunkJoin {
        std::size_t bytes = 0;
        std::int64_t from_rows = 0;
    };
    dstd::Vector<dstd::Optional<ChunkJoin>> chunk_joins_;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_JOIN_H
