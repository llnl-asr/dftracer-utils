// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DUQL_LOOKUP_H
#define DFTRACER_UTILS_DUQL_LOOKUP_H

#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/variant.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/duql/numbers.h>
#include <dftracer/utils/duql/term.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {
struct DataFrame;
}  // namespace dftracer::utils::dataframe

namespace dftracer::utils::duql {

/// Keys follow duql value equality: a number by value (an integral double as
/// the integer, exactly past 2^53), a string by its bytes, a bool apart; a
/// tuple concatenates its parts. Null and missing values have no key.
void append_int_key(dstd::String& out, bool negative, std::uint64_t magnitude);
/// False for NaN, which has no key; @ref append_nan_key keys a NaN.
bool append_double_key(dstd::String& out, double v);
/// The one key every NaN has, whatever its sign and payload.
void append_nan_key(dstd::String& out);
/// Appends the key `key`, that of an integer as the key of its double.
void append_rounded_key(dstd::String& out, dstd::StringView key);
void append_string_key(dstd::String& out, dstd::StringView v);
void append_bool_key(dstd::String& out, bool v);
/// The decoded text of a key that append_string_key built, else nullopt.
dstd::Optional<dstd::StringView> string_key_text(dstd::StringView key);
/// `key` as duql text, for messages.
dstd::String key_text(dstd::StringView key);

/// A scalar as duql orders it: numbers by value across their types, strings
/// by bytes, false before true. Values of different kinds do not compare.
using Ordered =
    dstd::Variant<std::int64_t, std::uint64_t, double, dstd::StringView, bool>;

/// -1/0/1 of `a` and `b` in the order of kinds number, string, bool, then
/// by value within a kind. NaN is not an Ordered.
int compare_ordered(const Ordered& a, const Ordered& b);

using RangeWide = ::dftracer::utils::dstd::int128_t;

/// A range lookup's rows: each key's rows sorted by range value, and over
/// them a segment tree of the RangeRead's aggregate.
struct RangeIndex {
    struct Node {
        RangeWide isum = 0;
        double fsum = 0;
        /// Non-null values; COUNT_IF: true ones.
        std::int64_t count = 0;
        /// MIN, MAX: the position of the best value, -1 for none.
        std::int64_t best = -1;
    };
    /// By position: the frame row and its range value; MIN, MAX: its value.
    dstd::Vector<std::int64_t> rows;
    dstd::Vector<Ordered> values;
    dstd::Vector<dstd::Optional<Ordered>> args;
    /// Each key's positions [first, second).
    dstd::StringViewMap<dstd::Pair<std::int64_t, std::int64_t>> keys;
    /// The tree of the key at [b, e) is at [2b, 2e), leaf i at 2b + (e - b)
    /// + i; empty for ROWS and COUNT.
    dstd::Vector<Node> tree;
    /// SUM, MEAN: the value column holds integers.
    bool integral = false;
    /// The strings of `values` and `args` read from JSON cells.
    dstd::Deque<dstd::String> owned;
};

/// Lays out `leaves` (one per position of `index`) as each key's tree.
void build_range_tree(RangeIndex& index, duql::RangeRead read,
                      dstd::Span<const RangeIndex::Node> leaves);

/// A collected row set with its rows by key. Its columns are FLAT.
struct LookupTable {
    dstd::String name;
    dstd::SharedPtr<const dataframe::DataFrame> frame;
    dstd::StringViewMap<dstd::Vector<std::int64_t>> rows;
    /// The columns the rows are keyed by.
    dstd::Vector<std::size_t> key_columns;
    /// ARROW: the column the lookup reads, none when the row set lacks it.
    dstd::Optional<std::size_t> value;
    /// The cells of `value` (SCALAR: of the only column) for the row
    /// evaluator; empty for a list or object cell, which it cannot read.
    dstd::Vector<dstd::Optional<duql::Cell>> cells;
    /// A range lookup's rows by key and range value; `rows` is then empty.
    dstd::SharedPtr<const RangeIndex> range;
    const dstd::Vector<std::int64_t>* find(dstd::StringView key) const;
};

/// What a range lookup gives for one enclosing row: the number of rows in
/// range, and its RangeRead's value: a number (COUNT*, SUM, MEAN) or the
/// frame row that holds it (ROWS: the first row in range, MIN, MAX); neither
/// when it is null.
struct RangeAnswer {
    std::int64_t rows = 0;
    dstd::Optional<duql::Number> number;
    std::int64_t row = -1;
};

/// The rows of `table` with `key` between the bounds `low` and `high` of the
/// range lookup `l`, a bound being nullopt when its value has no order (null,
/// NaN, a container). Records the query error in `l.slot->failure` when a
/// scalar sub-query has several rows in range or an integer SUM passes int64;
/// the answer is then not to be used.
RangeAnswer range_answer(const duql::TLookup& l, const LookupTable& table,
                         dstd::StringView key,
                         const dstd::Optional<Ordered>& low,
                         const dstd::Optional<Ordered>& high);

/// The query error for rows of `table` whose `column` differ at `key`.
duql::DuqlError conflict_error(const LookupTable& table,
                               dstd::StringView column, dstd::StringView key);

/// The query error for the sub-query `name` that gives `rows` rows at `key`.
duql::DuqlError scalar_conflict_error(dstd::StringView name,
                                      dstd::StringView key, std::size_t rows);

/// A query error that reading a lookup's rows raised, with only a message.
duql::DuqlError lookup_error(dstd::String message);

/// The first error a lookup under `node` recorded while rows were evaluated,
/// nullopt for none. The caller of a row evaluation reads it after the scan.
dstd::Optional<duql::DuqlError> lookup_failure(const detail::QueryNode& node);

}  // namespace dftracer::utils::duql

#endif  // DFTRACER_UTILS_DUQL_LOOKUP_H
