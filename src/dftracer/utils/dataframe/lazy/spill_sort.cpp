// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fork.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/queue.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <utility>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// The key cells of one run morsel read once into typed arrays, so a merge
// compares plain values instead of calling the column ABI for every cell.
// Integers compare exactly (an unsigned 64-bit value has its sign bit flipped
// to keep its order as a signed one), floats as doubles, strings as views into
// the morsel; nulls sort last in both directions, as in cmp_cell.
struct KeyData {
    enum class Kind { Int, Uint64, Float, Bytes, Dec128, Dec256 };
    Kind kind = Kind::Int;
    RowVector ints;
    dstd::RawBuffer<double> floats;
    // Strings, binary and decimal cells.
    dstd::RawBuffer<dstd::StringView> bytes;
    dstd::RawBuffer<std::uint8_t> nulls;

    // The key is read by its physical type, so a Date, Timestamp, Time or
    // Duration orders as the integer it is stored as.
    static dstd::Result<KeyData> try_make(const Series& c) {
        KeyData out;
        DFTRACER_UTILS_TRY_VOID(out.read(c));
        return out;
    }

    dstd::Result<void> read(const Series& c) {
        const std::int64_t n = c.length();
        const auto size = static_cast<std::size_t>(n);
        if (c.null_count() > 0) {
            DFTRACER_UTILS_TRY_VOID(nulls.try_resize(size));
            for (std::int64_t i = 0; i < n; ++i)
                nulls[static_cast<std::size_t>(i)] = c.is_null(i) ? 1 : 0;
        }
        const TypeId t = narrow_varwidth_type(physical_type(c.type()));
        switch (t) {
            case TypeId::String:
            case TypeId::Binary:
            case TypeId::FixedSizeBinary:
                kind = Kind::Bytes;
                DFTRACER_UTILS_TRY_VOID(bytes.try_resize(size));
                for (std::int64_t i = 0; i < n; ++i)
                    bytes[static_cast<std::size_t>(i)] =
                        null_at(i) ? dstd::StringView{} : read_bytes(c, i);
                break;
            case TypeId::Decimal128:
            case TypeId::Decimal256: {
                const std::size_t width = t == TypeId::Decimal128 ? 16 : 32;
                kind = t == TypeId::Decimal128 ? Kind::Dec128 : Kind::Dec256;
                DFTRACER_UTILS_TRY_VOID(bytes.try_resize(size));
                const char* base =
                    reinterpret_cast<const char*>(c.data<std::uint8_t>());
                for (std::size_t i = 0; i < size; ++i)
                    bytes[i] = dstd::StringView(base + i * width, width);
                break;
            }
            case TypeId::Float16:
                kind = Kind::Float;
                DFTRACER_UTILS_TRY_VOID(floats.try_resize(size));
                for (std::int64_t i = 0; i < n; ++i)
                    floats[static_cast<std::size_t>(i)] = static_cast<double>(
                        half_to_float(c.data<std::uint16_t>()[i]));
                break;
            case TypeId::Float32:
                kind = Kind::Float;
                DFTRACER_UTILS_TRY_VOID(floats.try_resize(size));
                for (std::int64_t i = 0; i < n; ++i)
                    floats[static_cast<std::size_t>(i)] =
                        static_cast<double>(c.data<float>()[i]);
                break;
            case TypeId::Float64:
                kind = Kind::Float;
                DFTRACER_UTILS_TRY_VOID(floats.try_resize(size));
                for (std::int64_t i = 0; i < n; ++i)
                    floats[static_cast<std::size_t>(i)] = c.data<double>()[i];
                break;
            default:
                kind = t == TypeId::Uint64 ? Kind::Uint64 : Kind::Int;
                DFTRACER_UTILS_TRY_VOID(ints.try_resize(size));
                for (std::int64_t i = 0; i < n; ++i)
                    ints[static_cast<std::size_t>(i)] = int_cell(c, t, i);
        }
        return {};
    }

    bool null_at(std::int64_t i) const {
        return !nulls.empty() && nulls[static_cast<std::size_t>(i)];
    }

    // Negative when row `i` sorts before row `j` of `o`, ascending. Floats
    // order as the sort kernels do: every NaN equal and above infinity.
    int compare(std::int64_t i, const KeyData& o, std::int64_t j) const {
        const auto a = static_cast<std::size_t>(i);
        const auto b = static_cast<std::size_t>(j);
        switch (kind) {
            case Kind::Int:
            case Kind::Uint64:
                return ints[a] < o.ints[b] ? -1 : (ints[a] > o.ints[b] ? 1 : 0);
            case Kind::Bytes:
                return bytes[a] < o.bytes[b] ? -1
                                             : (bytes[a] > o.bytes[b] ? 1 : 0);
            case Kind::Dec128:
                return compare_decimal128(bytes[a].data(), o.bytes[b].data());
            case Kind::Dec256:
                return compare_decimal256(bytes[a].data(), o.bytes[b].data());
            case Kind::Float:
                break;
        }
        return compare_doubles(floats[a], o.floats[b]);
    }

    static bool is_integer_key(TypeId t) {
        return t == TypeId::Bool || t == TypeId::Int8 || t == TypeId::Int16 ||
               t == TypeId::Int32 || t == TypeId::Int64 || t == TypeId::Uint8 ||
               t == TypeId::Uint16 || t == TypeId::Uint32 ||
               t == TypeId::Uint64;
    }

    static std::int64_t int_cell(const Series& c, TypeId t, std::int64_t i) {
        switch (t) {
            case TypeId::Bool:
            case TypeId::Int8:
            case TypeId::Int16:
            case TypeId::Int32:
            case TypeId::Int64:
                return read_signed_flat(c, t, i);
            case TypeId::Uint8:
                return c.data<std::uint8_t>()[i];
            case TypeId::Uint16:
                return c.data<std::uint16_t>()[i];
            case TypeId::Uint32:
                return c.data<std::uint32_t>()[i];
            case TypeId::Uint64:
                return static_cast<std::int64_t>(c.data<std::uint64_t>()[i] ^
                                                 (std::uint64_t{1} << 63));
            default:
                dstd::fatal("sort: a key of this type has no order");
        }
    }
};

// The columns that a sort orders by, first to last, each ascending or
// descending. A null sorts last in both directions, or first for a key whose
// `nulls_last` is false.
struct KeyOrder {
    dstd::Vector<int> at;
    dstd::Vector<bool> descending;
    dstd::Vector<bool> nulls_last;

    // Negative when row `ia` of the keys `a` sorts before row `ib` of `b`.
    int compare(dstd::Span<const KeyData> a, std::int64_t ia,
                dstd::Span<const KeyData> b, std::int64_t ib) const {
        for (std::size_t i = 0; i < at.size(); ++i) {
            const KeyData& x = a[i];
            const KeyData& y = b[i];
            const bool nx = x.null_at(ia);
            const bool ny = y.null_at(ib);
            if (nx || ny) {
                if (nx && ny) continue;
                return (nx == nulls_last[i]) ? 1 : -1;
            }
            const int r =
                descending[i] ? -x.compare(ia, y, ib) : x.compare(ia, y, ib);
            if (r != 0) return r;
        }
        return 0;
    }
};

bool is_varwidth_text(TypeId t) {
    return value_domain(physical_type(t)) == ValueDomain::Bytes;
}

bool is_wide_int(TypeId t) { return t == TypeId::Int64 || t == TypeId::Uint64; }

// Whether `c` can hold an integer that no double equals.
bool has_inexact_ints(const Series& c) {
    if (!is_wide_int(c.type())) return false;
    if (c.encoding() != Encoding::Flat) return true;
    constexpr std::uint64_t EXACT = std::uint64_t{1} << 53;
    const std::uint64_t below = c.type() == TypeId::Int64 ? EXACT : 0;
    const std::uint64_t* const words = c.data<std::uint64_t>();
    // Has a bit of EXACT + below or above it when a value reaches that.
    std::uint64_t all = 0;
    const std::int64_t rows = c.length();
    for (std::int64_t i = 0; i < rows; ++i) all |= words[i] + below;
    return all >= EXACT + below;
}

// Whether two neighbours of a sorted key differ and are one float. With `was`
// only those count that were in the other order.
template <class T>
dstd::Result<bool> has_new_ties(const Series& key,
                                dstd::Span<const std::int64_t> was) {
    constexpr std::int64_t BLOCK_ROWS = 4096;
    for (std::int64_t at = 0; at < key.length() - 1; at += BLOCK_ROWS) {
        // The first row of the next block closes this one.
        const std::int64_t n = std::min(BLOCK_ROWS + 1, key.length() - at);
        DFTRACER_UTILS_TRY(const Series rows, try_slice(*key.handle(), at, n));
        if (!rows.valid()) return true;
        DFTRACER_UTILS_TRY(const Series block, try_materialize(*rows.handle()));
        if (!block.valid()) return true;
        const T* const v = block.data<T>();
        for (std::int64_t i = 0; i < n - 1; ++i) {
            if (v[i] == v[i + 1] ||
                static_cast<double>(v[i]) != static_cast<double>(v[i + 1]) ||
                block.is_null(i) || block.is_null(i + 1))
                continue;
            const auto row = static_cast<std::size_t>(at + i);
            if (was.empty() || was[row] > was[row + 1]) return true;
        }
    }
    return false;
}

// Whether a sort shares the text of `c`: the join of its parts and a take of
// the joined column make views over it.
bool shares_text(const Series& c) {
    const TypeId t = c.type();
    return !c.is_json() && (t == TypeId::String || t == TypeId::LargeString ||
                            t == TypeId::Binary || t == TypeId::LargeBinary);
}

// Whether any rows of `c` gather into at most what widest_row() counts. A piece
// of a list has one offset more than rows.
bool gathers_by_row(const Series& c) {
    return shares_text(c) || (c.is_flat() && !is_nested(c.type()));
}

// A view and its validity bit.
constexpr std::size_t VIEW_ROW_BYTES = 17;
// The copies of a column of merged rows: joined, then in order.
constexpr std::size_t JOIN_AND_TAKE = 2;

// What rows of a sort take in memory.
struct RowBytes {
    std::uint64_t rows = 0;
    // One joined or sorted copy.
    std::uint64_t copy = 0;
    // The rows made FLAT, and the largest of them.
    std::uint64_t flat = 0;
    std::uint64_t widest = 0;

    void add(const RowBytes& o) {
        rows += o.rows;
        copy = dstd::bits::add_sat(copy, o.copy);
        flat = dstd::bits::add_sat(flat, o.flat);
        widest = std::max(widest, o.widest);
    }
    friend RowBytes operator+(RowBytes a, const RowBytes& b) {
        a.add(b);
        return a;
    }
};

std::uint64_t widest_row(dstd::Span<const Series> cols) {
    std::uint64_t bytes = 0;
    for (const Series& c : cols)
        bytes =
            dstd::bits::add_sat<std::uint64_t>(bytes, spill::max_row_bytes(c));
    return bytes;
}

// Of the rows [first, first + n) of `cols`, whose widest row is `widest`.
RowBytes row_bytes(dstd::Span<const Series> cols, std::int64_t first,
                   std::int64_t n, std::uint64_t widest) {
    using dstd::bits::add_sat;
    RowBytes out;
    if (n == 0) return out;
    out.rows = static_cast<std::uint64_t>(n);
    for (const Series& c : cols) {
        const std::uint64_t bytes =
            n == c.length()
                ? add_sat(spill::flat_bytes(c), spill::child_index_bytes(c))
                : spill::range_gather_bytes(c, first, n);
        out.flat = add_sat(out.flat, bytes);
        out.copy = add_sat(out.copy,
                           shares_text(c) ? out.rows * VIEW_ROW_BYTES : bytes);
    }
    out.widest = std::min(widest, out.flat);
    return out;
}

// A k-way merge of sorted runs. On a tie the earlier run comes first, so the
// merge is stable. It holds one morsel per run. Its caller has asked for all
// the memory that it takes.
class RunMerger : public Cursor {
   public:
    // What a row takes for its pick, its place in the output and in the take of
    // its segment, and its part of the segments themselves.
    static constexpr std::uint64_t PICK_BYTES = 72;

    // `keys`, the columns that the runs have together, must outlive the merger.
    // Only the first `columns` of a run go out. A block takes rows until their
    // FLAT copies would pass `block_bytes`, and at least one.
    RunMerger(dstd::Span<const JoinedColumn> keys, KeyOrder order,
              std::size_t columns, std::uint64_t block_bytes,
              const memory::Reservation& promise)
        : keys_(keys),
          order_(std::move(order)),
          columns_(columns),
          block_bytes_(block_bytes),
          promise_(&promise) {}

    // Adds the next run and reads its first morsel.
    coro::CoroTask<dstd::Result<void>> add_run(
        dstd::UniquePtr<spill::Reader> run, std::int64_t max_rows) {
        const std::size_t k = runs_.size();
        runs_.push_back(std::move(run));
        cur_.emplace_back();
        pos_.push_back(0);
        run_keys_.emplace_back();
        cast_keys_.emplace_back();
        widest_.push_back(0);
        gathers_by_row_.push_back(false);
        auto reading = advance(k, max_rows);
        co_return co_await std::move(reading);
    }

    void set_block_bytes(std::uint64_t bytes) { block_bytes_ = bytes; }
    // Whether a morsel of run `k` is in memory, and whether one is left to
    // read.
    bool has_rows(std::size_t k) const { return cur_[k].has_value(); }
    bool has_next(std::size_t k) const {
        return runs_[k] && runs_[k]->has_next();
    }

    // At most `max_rows` rows, or fewer that fill a block.
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (max_rows <= 0) co_return MorselResult(dstd::nullopt);
        // A heap over the run heads picks the next row; the rows taken from one
        // run morsel are gathered once, and one more gather puts the pieces in
        // order, so the cost per row is a few comparisons, not a morsel.
        const auto after = [&](int a, int b) {
            const auto ia = static_cast<std::size_t>(a);
            const auto ib = static_cast<std::size_t>(b);
            const int c = cmp_rows(ia, pos_[ia], ib, pos_[ib]);
            return c > 0 || (c == 0 && a > b);
        };
        dstd::PriorityQueue<int, decltype(after)> heap(after);
        for (std::size_t k = 0; k < cur_.size(); ++k)
            if (cur_[k] && pos_[k] < cur_[k]->rows)
                heap.push(static_cast<int>(k));

        block_ = Block{};
        block_.open.assign(cur_.size(), -1);
        const auto rows = static_cast<std::size_t>(max_rows);
        auto sized = block_.out_segment.try_reserve(rows);
        if (sized) sized = block_.out_at.try_reserve(rows);
        if (!sized) co_return sized.error();
        std::int64_t out_rows = 0;
        while (out_rows < max_rows && !heap.empty()) {
            const int w = heap.top();
            const auto k = static_cast<std::size_t>(w);
            const std::int64_t room = rows_with_room(k);
            if (room == 0 && out_rows > 0) break;
            heap.pop();
            if (block_.open[k] < 0) {
                block_.open[k] = static_cast<int>(block_.segments.size());
                block_.segments.emplace_back();
                block_.segment_rows.push_back(0);
                block_.gathers_by_row &= gathers_by_row_[k];
            }
            const std::size_t segment = segment_of(k);
            // The winner keeps going while its rows still sort before the
            // best head of the other runs (ties go to the earlier run).
            const std::int64_t stop =
                std::min(cur_[k]->rows,
                         pos_[k] + std::min(max_rows - out_rows,
                                            std::max<std::int64_t>(room, 1)));
            std::int64_t take_n = 1;
            if (heap.empty()) {
                take_n = stop - pos_[k];
            } else {
                const auto t = static_cast<std::size_t>(heap.top());
                const int allowed = w < heap.top() ? 1 : 0;
                while (pos_[k] + take_n < stop &&
                       cmp_rows(k, pos_[k] + take_n, t, pos_[t]) < allowed)
                    ++take_n;
            }
            for (std::int64_t i = 0; i < take_n; ++i) {
                block_.out_segment.push_back(static_cast<int>(segment));
                block_.out_at.push_back(block_.segment_rows[segment]++);
            }
            if (room > 1) {
                block_.bytes += static_cast<std::uint64_t>(take_n) * widest_[k];
                block_.is_exact = false;
            } else {
                block_.bytes += gathered(k, pos_[k], take_n);
            }
            pos_[k] += take_n;
            out_rows += take_n;
            if (pos_[k] >= cur_[k]->rows) {
                auto closed = close_segment(k);
                if (!closed) co_return closed.error();
                auto advancing = advance(k, max_rows);
                auto advanced = co_await std::move(advancing);
                if (!advanced) co_return advanced.error();
                if (cur_[k] && cur_[k]->rows > 0) heap.push(w);
            } else {
                heap.push(w);
            }
        }
        for (std::size_t k = 0; k < cur_.size(); ++k)
            if (block_.open[k] >= 0) {
                auto closed = close_segment(k);
                if (!closed) co_return closed.error();
            }
        co_return give(out_rows);
    }

   private:
    // The rows of run `k` that the block still has room for. Rows count as the
    // widest of their morsel until that fills the block, then by what they
    // hold.
    std::int64_t rows_with_room(std::size_t k) {
        constexpr std::uint64_t FEW_ROWS = 16;
        while (true) {
            const std::uint64_t left =
                block_bytes_ - std::min(block_bytes_, block_.bytes);
            const std::uint64_t rows =
                left / std::max<std::uint64_t>(widest_[k], 1);
            if (rows >= FEW_ROWS) return static_cast<std::int64_t>(rows);
            if (block_.is_exact) return gathered(k, pos_[k], 1) <= left ? 1 : 0;
            for (const std::size_t s : std::exchange(block_.uncounted, {}))
                for (const Series& c : block_.segments[s])
                    block_.closed_bytes +=
                        spill::range_gather_bytes(c, 0, c.length());
            block_.bytes = block_.closed_bytes;
            for (std::size_t r = 0; r < cur_.size(); ++r)
                if (block_.open[r] >= 0) {
                    const std::int64_t n = block_.segment_rows[segment_of(r)];
                    block_.bytes += gathered(r, pos_[r] - n, n);
                }
            block_.is_exact = true;
        }
    }

    std::size_t segment_of(std::size_t k) const {
        return static_cast<std::size_t>(block_.open[k]);
    }

    // The FLAT bytes of `n` rows of the morsel of run `k`.
    std::uint64_t gathered(std::size_t k, std::int64_t first,
                           std::int64_t n) const {
        std::uint64_t bytes = 0;
        for (const Series& c : cur_[k]->columns)
            bytes += spill::range_gather_bytes(c, first, n);
        return bytes;
    }

    dstd::Result<void> close_segment(std::size_t k) {
        const std::size_t segment = segment_of(k);
        const std::int64_t rows = block_.segment_rows[segment];
        DFTRACER_UTILS_TRY(const RowVector picked,
                           run_of_rows(pos_[k] - rows, rows));
        dstd::Vector<Series> cols;
        cols.reserve(cur_[k]->columns.size());
        for (const Series& c : cur_[k]->columns) {
            DFTRACER_UTILS_TRY(Series taken, try_take(*c.handle(), picked));
            cols.push_back(std::move(taken));
        }
        block_.segments[segment] = std::move(cols);
        block_.uncounted.push_back(segment);
        block_.open[k] = -1;
        return {};
    }

    // The rows of the block in merge order.
    MorselResult give(std::int64_t rows) {
        Block block = std::exchange(block_, Block{});
        if (rows == 0) return MorselResult(dstd::nullopt);
        Morsel out;
        out.rows = rows;
        if (block.segments.size() == 1) {
            for (const Series& c : block.segments.front())
                out.columns.push_back(c.share());
        } else {
            dstd::Vector<std::int64_t> offset(block.segments.size(), 0);
            for (std::size_t s = 1; s < offset.size(); ++s)
                offset[s] = offset[s - 1] + block.segment_rows[s - 1];
            // The place of each row in all the segments.
            RowVector& order = block.out_at;
            for (std::size_t j = 0; j < order.size(); ++j)
                order[j] +=
                    offset[static_cast<std::size_t>(block.out_segment[j])];
            const std::size_t columns = block.segments.front().size();
            out.columns.reserve(columns);
            // Then no column needs a count of its own.
            const bool has_room =
                block.gathers_by_row &&
                dstd::bits::mul_sat<std::uint64_t>(
                    block.bytes, JOIN_AND_TAKE) <= promise_->bytes();
            for (std::size_t c = 0; c < columns; ++c) {
                auto col = has_room ? gather_column(block.segments, c, order)
                                    : merge_output_column(block.segments, c,
                                                          order, promise_);
                if (!col) return col.error();
                out.columns.push_back(std::move(*col));
            }
        }
        // The merge always takes the globally smallest key across the whole
        // call sequence (pos_/cur_ persist between next() calls), so the
        // concatenation of every morsel this cursor returns is sorted. The
        // leading key is the one ordering claim a morsel carries.
        if (order_.nulls_last.front()) {
            out.ordering = Ordering::ByColumn;
            out.ordered_column = order_.at.front();
            out.ordered_descending = order_.descending.front();
        }
        return MorselResult(std::move(out));
    }

    int cmp_rows(std::size_t a, std::int64_t ia, std::size_t b,
                 std::int64_t ib) const {
        return order_.compare(run_keys_[a], ia, run_keys_[b], ib);
    }

    // Reads the next morsel of run `k` once the last one is gone. A run at its
    // end gives back its buffer and its file.
    coro::CoroTask<dstd::Result<void>> advance(std::size_t k,
                                               std::int64_t max_rows) {
        run_keys_[k].clear();
        cast_keys_[k].clear();
        cur_[k].reset();
        pos_[k] = 0;
        auto task = runs_[k]->next(max_rows);
        auto morsel = co_await std::move(task).or_fail();
        if (!morsel) {
            runs_[k].reset();
            co_return dstd::Result<void>{};
        }
        cur_[k] = std::move(morsel);
        dstd::Vector<Series>& columns = cur_[k]->columns;
        columns.erase(columns.begin() + static_cast<std::ptrdiff_t>(columns_),
                      columns.end());
        widest_[k] = widest_row(cur_[k]->columns);
        if (kinds_.empty())
            for (const Series& c : columns)
                kinds_.emplace_back(c.type(), c.is_json());
        gathers_by_row_[k] = true;
        for (std::size_t c = 0; c < columns.size(); ++c)
            gathers_by_row_[k] =
                gathers_by_row_[k] && gathers_by_row(columns[c]) &&
                kinds_[c] ==
                    dstd::make_pair(columns[c].type(), columns[c].is_json());
        for (std::size_t i = 0; i < order_.at.size(); ++i) {
            const Series& key =
                cur_[k]->columns[static_cast<std::size_t>(order_.at[i])];
            if (!keys_[i].varies()) {
                auto read = KeyData::try_make(key);
                if (!read) co_return read.error();
                run_keys_[k].push_back(std::move(*read));
                continue;
            }
            // The keys of the runs compare in the one type they have together.
            auto cells = keys_[i].cells(key);
            if (!cells) co_return cells.error();
            auto flat = try_materialize(*cells->handle());
            if (!flat) co_return flat.error();
            auto read = KeyData::try_make(*flat);
            if (!read) co_return read.error();
            cast_keys_[k].push_back(std::move(*flat));
            run_keys_[k].push_back(std::move(*read));
        }
        co_return dstd::Result<void>{};
    }

    dstd::Span<const JoinedColumn> keys_;
    KeyOrder order_;
    std::size_t columns_;
    std::uint64_t block_bytes_;
    const memory::Reservation* promise_;
    dstd::Vector<dstd::UniquePtr<spill::Reader>> runs_;
    dstd::Vector<dstd::Optional<Morsel>> cur_;
    // The text of a KeyData can be in the cast key.
    dstd::Vector<dstd::Vector<Series>> cast_keys_;
    dstd::Vector<dstd::Vector<KeyData>> run_keys_;
    dstd::Vector<std::int64_t> pos_;
    // The largest row of each morsel made FLAT, and whether all its columns
    // gather by row and have the kinds_: a join of two kinds can widen a row.
    dstd::Vector<std::uint64_t> widest_;
    dstd::Vector<bool> gathers_by_row_;
    // The type of each column of the first morsel, and whether it is JSON.
    dstd::Vector<dstd::Pair<TypeId, bool>> kinds_;
    // The rows that go out next: those of each run morsel beside each other,
    // and for each output row its segment and its place there.
    struct Block {
        dstd::Vector<dstd::Vector<Series>> segments;
        dstd::Vector<std::int64_t> segment_rows;
        dstd::Vector<int> open;  // the segment that each run adds to, or -1
        IdVector out_segment;
        RowVector out_at;
        // The FLAT bytes of the segments that are done but for those in
        // `uncounted`, and of all, which are counted as the widest rows unless
        // `is_exact`.
        dstd::Vector<std::size_t> uncounted;
        std::uint64_t closed_bytes = 0;
        std::uint64_t bytes = 0;
        bool is_exact = true;
        // Whether the columns of all segments gather by row.
        bool gathers_by_row = true;
    };
    Block block_;
};

// The rows of a run with each key in the type that all runs have together.
class JoinedKeys : public MapCursor<JoinedKeys> {
    friend class MapCursor<JoinedKeys>;

   public:
    // `keys` and `at`, their columns, must outlive it.
    JoinedKeys(dstd::UniquePtr<spill::Reader> run,
               dstd::Span<const JoinedColumn> keys, dstd::Span<const int> at)
        : MapCursor<JoinedKeys>(std::move(run)), keys_(keys), at_(at) {}

   private:
    MorselResult apply(Morsel&& m) {
        for (std::size_t i = 0; i < keys_.size(); ++i) {
            Series& key = m.columns[static_cast<std::size_t>(at_[i])];
            DFTRACER_UTILS_TRY(const Series cells, keys_[i].cells(key));
            DFTRACER_UTILS_TRY(key, try_materialize(*cells.handle()));
        }
        return std::move(m);
    }

    dstd::Span<const JoinedColumn> keys_;
    dstd::Span<const int> at_;
};

// The files that merges are about to open, over all sorts of the process.
std::atomic<std::size_t> g_files_to_open{0};

// The merges of the parent do not go on in a forked child.
[[maybe_unused]] const bool FORK_HANDLER_REGISTERED = [] {
    dstd::internal::on_fork("sort", nullptr, nullptr, [] {
        g_files_to_open.store(0, std::memory_order_relaxed);
    });
    return true;
}();

// The part of `want` files that a merge can open now. It says how many it wants
// before it counts the free ones, so a merge that starts later sees them here
// or as open files. It stays until the files are open.
class FileClaim {
   public:
    // With `can_use_spare` the claim takes most of the spare files too when
    // that gives it all it wants.
    FileClaim(std::size_t want, bool can_use_spare) : count_(want) {
        // For the rest of the process, and the run that the merge writes.
        constexpr std::size_t SPARE_FILES = 32;
        // Enough for a merge of MIN_FILES runs beside it.
        constexpr std::size_t LEAST_SPARE_FILES = 8;
        // A merge of two runs at a time would take too many passes.
        constexpr std::size_t MIN_FILES = 4;
        const std::size_t others =
            g_files_to_open.fetch_add(want, std::memory_order_acq_rel);
        const std::size_t kept = others + SPARE_FILES;
        const std::size_t free = dstd::internal::free_files(want + kept);
        if (can_use_spare && free >= want + others + LEAST_SPARE_FILES) return;
        count_ =
            std::min(want, std::max(MIN_FILES, free > kept ? free - kept : 0));
        g_files_to_open.fetch_sub(want - count_, std::memory_order_acq_rel);
    }
    ~FileClaim() {
        g_files_to_open.fetch_sub(count_, std::memory_order_acq_rel);
    }
    FileClaim(const FileClaim&) = delete;
    FileClaim& operator=(const FileClaim&) = delete;

    std::size_t count() const { return count_; }

   private:
    std::size_t count_;
};

// External merge sort by one or several keys (lexicographic, each ascending or
// descending). Its rows, their work and the merge all ask one Holder, and a run
// goes to disk when that says so. The runs are then k-way range-merged into a
// sorted stream. The merge prefers the earlier run on a tie, so the sort is
// stable.
class SortMergeCursor : public EndingCursor {
   public:
    SortMergeCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
                    dstd::Vector<dstd::String> keys,
                    dstd::Vector<bool> descending, std::uint64_t budget,
                    dstd::Vector<bool> nulls_last)
        : holder_("sort", budget),
          budget_(budget),
          in_(std::move(in)),
          sch_(std::move(sch)),
          keys_(std::move(keys)),
          order_{{}, std::move(descending), std::move(nulls_last)} {
        if (order_.descending.empty()) order_.descending.push_back(false);
        if (order_.descending.size() == 1)
            order_.descending.resize(keys_.size(), order_.descending[0]);
        if (order_.nulls_last.empty()) order_.nulls_last.push_back(true);
        if (order_.nulls_last.size() == 1)
            order_.nulls_last.resize(keys_.size(), order_.nulls_last[0]);
    }

    // Sorting commutes with a row-wise narrowing, and the input is untouched
    // until the first next(), which is when a join sends one.
    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        if (!in_) co_return false;
        co_return co_await in_->narrow(predicate);
    }

    std::uint64_t resident_bytes() const override { return holder_.bytes(); }

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        if (merger_) {
            if (final_input_.runs == 0) co_return dstd::Optional<Morsel>{};
            if (holder_.should_stop()) co_return holder_.refused("merge a row");
            if (fit_block()) {
                grow_block();
            } else {
                auto waiting = wait_for_block();
                const bool has_room = co_await std::move(waiting);
                if (!has_room)
                    co_return holder_.refused("merge a row",
                                              holder_.promise().bytes());
            }
            // Each pull stays within the rows the merge asked for.
            auto merging = merger_->next(std::min(max_rows, final_.rows));
            auto merged = co_await std::move(merging);
            drop_read_runs();
            co_return merged;
        }
        if (empty_) {
            dstd::Optional<Morsel> m = std::move(empty_);
            empty_.reset();
            co_return MorselResult(std::move(m));
        }
        auto task = single_->next(max_rows);
        MorselResult r = co_await std::move(task);
        if (!r || !*r) co_return r;
        dstd::Optional<Morsel> m = std::move(*r);
        if (order_.nulls_last.front()) {
            m->ordering = Ordering::ByColumn;
            m->ordered_column = order_.at.front();
            m->ordered_descending = order_.descending.front();
        }
        co_return MorselResult(std::move(m));
    }

    dstd::StringView step_name() const override { return "sort"; }
    void close() override {
        in_.reset();
        merger_.reset();
        single_.reset();
        empty_.reset();
        run_ = Run{};
        runs_ = dstd::Vector<SpilledRun>();
        holder_.settle();
        holder_.hold({});
    }

   private:
    // The rows in memory that the next run gets.
    struct Run {
        dstd::Vector<dstd::Vector<Series>> parts;
        RowBytes rows;
        std::uint64_t bytes = 0;
        // What is promised for the work on them.
        std::uint64_t work = 0;
    };

    // A run on disk and what a merge needs for a morsel of it.
    struct SpilledRun {
        dstd::SharedPtr<common::SpillFile> file;
        // The read buffer, the columns and the keys.
        std::uint64_t loaded = 0;
        // The most that a read takes at once.
        std::uint64_t read = 0;
        // The rows of its largest morsel.
        std::int64_t rows = 0;
        // The mean of all its morsels.
        std::uint64_t mean_rows = 1;
        // Its last column is the row that each one was, as they would come in
        // another order with their integers made floats.
        bool has_row_numbers = false;
        // A key is text that is not JSON.
        bool has_plain_text = false;

        void add_morsels(const spill::Writer& w, std::uint64_t bytes,
                         std::int64_t row_count, std::uint64_t key_bytes) {
            using dstd::bits::add_sat;
            rows = std::max(rows, row_count);
            const std::uint64_t raw = w.max_raw_bytes();
            loaded = std::max(loaded, add_sat(raw, add_sat(bytes, key_bytes)));
            read = std::max(loaded, read);
            if (w.max_compressed_bytes() > 0)
                read = std::max<std::uint64_t>(
                    read,
                    add_sat<std::uint64_t>(raw, spill::decompress_bytes(
                                                    w.max_compressed_bytes())));
        }
    };

    // What the runs of a merge take.
    struct MergeInput {
        std::uint64_t runs = 0;
        std::uint64_t loaded = 0;
        std::uint64_t read = 0;
        // The smallest mean of the rows of a morsel.
        std::uint64_t mean_rows = UINT64_MAX;

        void add(const MergeInput& o) {
            runs += o.runs;
            loaded = dstd::bits::add_sat(loaded, o.loaded);
            read = std::max(read, o.read);
            mean_rows = std::min(mean_rows, o.mean_rows);
        }
    };

    // The runs that a merge reads, and its blocks.
    struct MergePlan {
        std::size_t runs = 0;
        std::int64_t rows = 0;
        std::uint64_t block_bytes = 0;
        // What stays promised until the last row is out.
        std::uint64_t work = 0;
    };

    // `rows` gets the row of `df` that each row of the result was.
    dstd::Result<DataFrame> sort_rows(DataFrame df,
                                      RowVector* rows = nullptr) const {
        if (keys_.size() == 1)
            return sort_in_memory(
                df, static_cast<std::size_t>(order_.at.front()),
                order_.descending.front(), order_.nulls_last.front(), rows);
        dstd::Vector<std::uint8_t> desc, last;
        dstd::Vector<const Series*> keys;
        for (std::size_t i = 0; i < keys_.size(); ++i) {
            keys.push_back(&df.columns[static_cast<std::size_t>(order_.at[i])]);
            desc.push_back(order_.descending[i] ? 1 : 0);
            last.push_back(order_.nulls_last[i] ? 1 : 0);
        }
        return sort_in_memory(df, std::move(keys), desc, last, rows);
    }

    // Whether the rows of a sorted run stay where they are when any of its
    // integer keys become floats. `was` is the row that each of them was. Two
    // integers that are one float leave the order to the keys after them.
    dstd::Result<bool> keeps_order_as_floats(
        dstd::Span<const Series> cols,
        dstd::Span<const std::int64_t> was) const {
        for (std::size_t i = 0; i < order_.at.size(); ++i) {
            const Series& key = cols[static_cast<std::size_t>(order_.at[i])];
            const auto last = i + 1 == order_.at.size()
                                  ? was
                                  : dstd::Span<const std::int64_t>();
            bool has_ties = false;
            if (key.type() == TypeId::Int64) {
                DFTRACER_UTILS_TRY(has_ties,
                                   has_new_ties<std::int64_t>(key, last));
            } else if (key.type() == TypeId::Uint64) {
                DFTRACER_UTILS_TRY(has_ties,
                                   has_new_ties<std::uint64_t>(key, last));
            }
            if (has_ties) return false;
        }
        return true;
    }

    // Joins the rows in memory and lets go of their morsels.
    dstd::Result<DataFrame> join_run() {
        DataFrame buf;
        buf.names = dstd::make_shared_strings(sch_);
        buf.columns.reserve(sch_.size());
        for (std::size_t c = 0; c < sch_.size(); ++c) {
            dstd::Vector<const Series*> parts;
            parts.reserve(run_.parts.size());
            for (auto& part : run_.parts) parts.push_back(&part[c]);
            auto joined = concat_columns(parts, JoinLabels::OfManyRows);
            if (!joined) return joined.error();
            buf.columns.push_back(std::move(*joined));
        }
        run_.parts.clear();
        return buf;
    }

    // What the sort of `rows` takes beside them: the joined and the sorted copy
    // and the scratch, which was measured for each kind of key.
    std::uint64_t sort_work(const RowBytes& rows) const {
        constexpr std::uint64_t ONE_KEY_WORDS = 4;
        constexpr std::uint64_t MANY_KEY_WORDS = 6;
        const std::uint64_t words =
            keys_.size() == 1 ? ONE_KEY_WORDS : MANY_KEY_WORDS;
        return dstd::bits::add_sat(
            dstd::bits::mul_sat<std::uint64_t>(rows.copy, 2),
            rows.rows * words * sizeof(std::int64_t));
    }

    // What the columns of a morsel take beside their values, which is most of
    // a morsel of one row.
    std::uint64_t piece_bytes() const {
        constexpr std::uint64_t COLUMN_BYTES = 2 * sizeof(dftu_series) + 128;
        return dstd::bits::mul_sat<std::uint64_t>(COLUMN_BYTES, sch_.size());
    }

    // The copies that Writer makes of `rows`: made FLAT and encoded.
    static std::uint64_t write_copies(std::uint64_t bytes) {
        return dstd::bits::mul_sat<std::uint64_t>(bytes, 2);
    }

    // What the sort and then the write of `rows` take beside them.
    std::uint64_t run_work(const RowBytes& rows) const {
        const std::uint64_t numbers =
            has_inexact_ints_ ? rows.rows * sizeof(std::int64_t) : 0;
        return std::max(
            sort_work(rows),
            dstd::bits::add_sat(rows.copy + numbers, batch_copies(rows)));
    }

    // The copies that Writer makes of one batch of `rows`.
    std::uint64_t batch_copies(const RowBytes& rows) const {
        return write_copies(
            std::max(rows.widest, std::min(rows.flat, batch_bytes(rows))));
    }

    // The bytes of a morsel of a run, so that a merge can read many runs.
    std::uint64_t batch_bytes(const RowBytes& rows) const {
        constexpr std::uint64_t BATCH_BYTES = 128 * 1024;
        constexpr std::uint64_t LEAST_BATCH_BYTES = 8 * 1024;
        constexpr std::uint64_t BATCH_ROWS = 256;
        constexpr std::uint64_t PART_OF_BOUND = 32;
        const std::uint64_t mean =
            rows.flat / std::max<std::uint64_t>(rows.rows, 1);
        return std::min(
            std::max(BATCH_BYTES, dstd::bits::mul_sat(mean, BATCH_ROWS)),
            std::max(LEAST_BATCH_BYTES, holder_.bound() / PART_OF_BOUND));
    }

    // Takes a morsel into the run in memory, in parts when it does not fit. It
    // keeps what is not taken yet while it waits for memory.
    coro::CoroTask<dstd::Result<void>> add(dstd::Vector<Series> cols,
                                           std::int64_t rows,
                                           std::int64_t max_rows) {
        if (rows == 0) {
            // One of them gives the types of all that are like it.
            if (!run_.parts.empty() &&
                spill::same_types(run_.parts.back(), cols))
                co_return dstd::Result<void>{};
            for (Series& c : cols) {
                auto none = try_null_column_like(c, 0);
                if (!none.has_value()) co_return none.error();
                if (none->valid()) c = std::move(*none);
            }
            run_.parts.push_back(std::move(cols));
            co_return dstd::Result<void>{};
        }
        if (auto known = check_keys(cols); !known) co_return known.error();
        const std::uint64_t bytes = dstd::bits::add_sat<std::uint64_t>(
            spill::columns_bytes(cols), piece_bytes());
        const std::uint64_t widest = widest_row(cols);
        for (const Series& c : cols)
            has_uneven_copies_ |= is_nested(c.type()) || c.is_json();
        for (const int c : order_.at)
            has_inexact_ints_ =
                has_inexact_ints_ ||
                has_inexact_ints(cols[static_cast<std::size_t>(c)]);
        std::int64_t at = 0;
        // The morsel stays whole until its last row is taken.
        std::uint64_t others = run_.bytes;
        bool has_spilled = false;
        while (at < rows) {
            holder_.hold({others + bytes, run_.bytes, run_.work});
            const RowBytes rest = row_bytes(cols, at, rows - at, widest);
            const RowBytes one =
                rest.rows == 1 ? rest : row_bytes(cols, at, 1, widest);
            Work work = &SortMergeCursor::run_work;
            Reply got = ask_for(one, rest, work);
            // The rows may still all fit in memory, with no write.
            if (got.answer == Answer::Refused || got.answer == Answer::Wait) {
                const Reply with_write = got;
                got = ask_for(one, rest, &SortMergeCursor::sort_work);
                if (got.answer != Answer::Yes &&
                    with_write.answer == Answer::Wait)
                    got = with_write;
                else
                    work = &SortMergeCursor::sort_work;
            }
            if (got.answer == Answer::Wait) {
                auto waiting =
                    wait_for(least_of(one, work),
                             least_of(one, &SortMergeCursor::sort_work));
                const bool has_room = co_await std::move(waiting);
                // The sort alone takes less, and others go on meanwhile.
                if (!has_room) work = &SortMergeCursor::sort_work;
                got = ask_for(one, rest, work);
            }
            if (got.answer == Answer::Refused || got.answer == Answer::Wait)
                co_return holder_.refused("sort a row");
            if (got.answer == Answer::Spill) {
                auto spilled = spill_run(cols, bytes, max_rows);
                if (!spilled) co_return spilled;
                others = 0;
                has_spilled = true;
                continue;
            }
            run_.work += got.bytes;
            RowBytes taken = rest;
            if ((this->*work)(run_.rows + rest) > run_.work)
                taken = rows_in_work(cols, at, one, rest, widest, work);
            const auto n = static_cast<std::int64_t>(taken.rows);
            if (n == rows) {
                run_.parts.push_back(std::move(cols));
            } else {
                auto part = part_of(cols, at, n);
                if (!part) co_return part.error();
                run_.parts.push_back(std::move(*part));
            }
            run_.rows.add(taken);
            at += n;
            run_.bytes = dstd::bits::add_sat(run_.bytes, taken.flat);
        }
        // The last part of a morsel holds all of it, so a small one is copied.
        const bool is_small = has_spilled && run_.rows.flat < bytes / 2;
        run_.bytes = others + bytes;
        if (is_small && copy_run())
            run_.bytes = std::min(run_.bytes, kept_bytes() + piece_bytes());
        cols.clear();
        holder_.hold({run_.bytes, run_.bytes, run_.work});
        co_return dstd::Result<void>{};
    }

    // Keys that no type joins end the sort before their rows are joined, which
    // gives an error with no name.
    dstd::Result<void> check_keys(dstd::Span<const Series> cols) {
        for (std::size_t i = 0; i < order_.at.size(); ++i) {
            const Series& key = cols[static_cast<std::size_t>(order_.at[i])];
            DFTRACER_UTILS_TRY_VOID(joined_keys_[i].add(key));
            if (auto known = joined_keys_[i].check(false); !known)
                return known.error();
            if (key.null_count() == key.length()) continue;
            TypeId& first = key_types_[i];
            if (first == TypeId::Unknown) first = key.type();
            if (is_varwidth_text(first) != is_varwidth_text(key.type()))
                return invalid_argument<
                    "sort_by: column '{}' is '{}' in one part of the input and "
                    "'{}' in another, cast it to one type">(
                    keys_[i], type_name(first), type_name(key.type()));
        }
        return {};
    }

    // What `need` takes beside the work that is promised.
    std::uint64_t lacking(std::uint64_t need) const {
        return need > run_.work ? need - run_.work : 0;
    }

    // Lets go of the work that is done, but not of the room for a merge, which
    // no other operation can take then.
    void keep_merge_room(std::uint64_t resident) {
        run_ = Run{};
        run_.work =
            std::min<std::uint64_t>(merge_room_, holder_.promise().bytes());
        holder_.hold({resident, 0, run_.work});
    }

    using Work = std::uint64_t (SortMergeCursor::*)(const RowBytes&) const;

    std::uint64_t least_of(const RowBytes& one, Work work) const {
        return lacking((this->*work)(run_.rows + one));
    }

    // Waits for memory that other queries hold. Whether it got `bytes`. If not,
    // `least` can have room.
    coro::CoroTask<bool> wait_for(std::uint64_t bytes, std::uint64_t least) {
        auto waiting = holder_.wait(bytes, least);
        const WaitEnd end = co_await std::move(waiting);
        if (end == WaitEnd::Ending) co_await coro::stop_here();
        co_return end == WaitEnd::Granted;
    }

    // Asks for the work that `rest` more rows, and `one` of them at least, add.
    Reply ask_for(const RowBytes& one, const RowBytes& rest, Work work) {
        return holder_.ask(
            least_of(one, work),
            lacking(std::max((this->*work)(run_.rows + rest), merge_room_)));
    }

    // The most of `rest`, the rows of `cols` from `at` on, that the promised
    // work covers, and at least `one`.
    RowBytes rows_in_work(dstd::Span<const Series> cols, std::int64_t at,
                          const RowBytes& one, const RowBytes& rest,
                          std::uint64_t widest, Work work) const {
        RowBytes best = one;
        std::int64_t low = 1;
        auto high = static_cast<std::int64_t>(rest.rows);
        while (high - low > 1) {
            const std::int64_t mid = low + (high - low) / 2;
            const RowBytes rows = row_bytes(cols, at, mid, widest);
            if ((this->*work)(run_.rows + rows) <= run_.work) {
                best = rows;
                low = mid;
            } else {
                high = mid;
            }
        }
        return best;
    }

    // What the buffers behind the rows in memory take.
    std::uint64_t kept_bytes() const {
        spill::BufferExtents seen;
        std::uint64_t bytes = 0;
        for (const dstd::Vector<Series>& part : run_.parts)
            bytes += spill::new_buffer_bytes(part, seen);
        return bytes;
    }

    // Gives the rows in memory buffers of their own when there is room.
    bool copy_run() {
        const auto room = room_beside(&holder_.promise(), run_.rows.flat);
        if (!room) return false;
        for (dstd::Vector<Series>& part : run_.parts)
            for (Series& c : part) {
                if (c.encoding() != Encoding::Flat) {
                    auto flat = try_materialize(*c.handle());
                    if (!flat || !flat->valid()) return false;
                    c = std::move(*flat);
                    continue;
                }
                const Series* const one[] = {&c};
                auto own = concat_flat_columns(one);
                if (!own) return false;
                c = std::move(*own);
            }
        return true;
    }

    static dstd::Result<dstd::Vector<Series>> part_of(
        dstd::Span<const Series> cols, std::int64_t first, std::int64_t n) {
        DataFrame whole;
        whole.columns.reserve(cols.size());
        for (const Series& c : cols) whole.columns.push_back(c.share());
        DFTRACER_UTILS_TRY(DataFrame part, try_slice({}, whole, first, n));
        return std::move(part.columns);
    }

    // Sorts the rows in memory into a run on disk. `rest` is a morsel of
    // `waiting` bytes that is not all taken.
    dstd::Result<void> spill_run(dstd::Span<const Series> rest,
                                 std::uint64_t waiting, std::int64_t max_rows) {
        const RowBytes rows = run_.rows;
        auto joined = join_run();
        if (!joined) return joined.error();
        RowVector was;
        auto sorted =
            sort_rows(std::move(*joined), has_inexact_ints_ ? &was : nullptr);
        if (!sorted) return sorted.error();
        joined = DataFrame{};
        dstd::Vector<Series>& columns = sorted->columns;
        const std::int64_t total = sorted->num_rows();
        bool has_plain_text = false;
        for (std::size_t i = 0; i < order_.at.size(); ++i) {
            const Series& key = columns[static_cast<std::size_t>(order_.at[i])];
            DFTRACER_UTILS_TRY_VOID(joined_keys_[i].add(key));
            has_plain_text |= is_varwidth_text(key.type()) && !key.is_json();
        }
        bool has_row_numbers = false;
        if (!was.empty()) {
            DFTRACER_UTILS_TRY(const bool keeps_order,
                               keeps_order_as_floats(columns, was));
            has_row_numbers = !keeps_order;
        }
        if (has_row_numbers) {
            DFTRACER_UTILS_TRY(
                BufferView cells,
                try_copy_buffer(was.data(), was.size() * sizeof(std::int64_t)));
            columns.push_back(
                flat_over(TypeId::Int64, std::move(cells), total));
        }
        was.release();
        // The sorted rows take the promise of the work that made them. Text can
        // still be in the morsel that waits.
        spill::BufferExtents seen;
        spill::new_buffer_bytes(rest, seen);
        const std::uint64_t bytes = spill::new_buffer_bytes(columns, seen);
        run_.work =
            std::min(run_.work, std::max(merge_room_, batch_copies(rows)));
        holder_.hold({waiting + bytes, bytes, run_.work});
        auto w = spill::Writer::create();
        if (!w) return w.error();
        w->set_promise(&holder_.promise());
        auto wrote =
            spill::write_run(*w, columns, total, max_rows, batch_bytes(rows));
        if (!wrote) return wrote.error();
        spilled_.add(rows);
        SpilledRun run{w->file()};
        run.add_morsels(*w, wrote->bytes, wrote->rows,
                        merge_key_bytes(columns, order_.at, wrote->rows));
        run.mean_rows = static_cast<std::uint64_t>(total) / w->morsel_count();
        run.has_row_numbers = has_row_numbers;
        run.has_plain_text = has_plain_text;
        add_run(std::move(run));
        sorted = DataFrame{};
        keep_merge_room(waiting);
        return w->close();
    }

    void add_run(SpilledRun run) {
        runs_.push_back(std::move(run));
        const MergeInput one = input_of(static_cast<int>(runs_.size()) - 1);
        largest_run_.loaded = std::max(largest_run_.loaded, one.loaded);
        largest_run_.read = std::max(largest_run_.read, one.read);
        largest_run_.mean_rows =
            std::min(largest_run_.mean_rows, one.mean_rows);
        MergeInput two = largest_run_;
        two.add(largest_run_);
        // The rest of a small bound is for the runs, or they get too short.
        constexpr std::uint64_t PART_OF_BOUND = 16;
        merge_room_ = std::min(merge_bytes(two, few_rows(), true),
                               holder_.bound() / PART_OF_BOUND);
    }

    // Opens the first of `ids`, as many as this process can open now.
    dstd::Result<dstd::Vector<dstd::UniquePtr<spill::Reader>>> open_runs(
        dstd::Span<const int> ids, bool can_use_spare) {
        const FileClaim files(ids.size(), can_use_spare);
        dstd::Vector<dstd::UniquePtr<spill::Reader>> runs;
        runs.reserve(files.count());
        for (int id : ids.first(files.count())) {
            auto reader = spill::Reader::open(run_of(id).file);
            if (!reader) return reader.error();
            (*reader)->set_promise(&holder_.promise());
            runs.push_back(std::move(*reader));
        }
        return runs;
    }

    MergeInput input_of(int id) {
        const SpilledRun& run = run_of(id);
        return {1, loaded_bytes(id), run.read, run.mean_rows};
    }

    MergeInput input_of(dstd::Span<const int> ids) {
        MergeInput all;
        for (const int id : ids) all.add(input_of(id));
        return all;
    }

    // What a loaded morsel of run `id` takes with its keys cast.
    std::uint64_t loaded_bytes(int id) {
        std::uint64_t cast = 0;
        for (const JoinedColumn& key : joined_keys_)
            if (key.varies())
                cast += spill::null_rows_bytes(
                    key.like(), static_cast<std::size_t>(run_of(id).rows));
        return dstd::bits::add_sat(run_of(id).loaded, cast);
    }

    SpilledRun& run_of(int id) { return runs_[static_cast<std::size_t>(id)]; }

    // What a merge of `in` that gives `rows` rows at a time keeps for them
    // beside the runs it has loaded.
    MergePlan block_plan(const MergeInput& in, std::int64_t rows,
                         bool is_to_disk) const {
        using dstd::bits::add_sat;
        using dstd::bits::mul_sat;
        const auto n = static_cast<std::uint64_t>(rows);
        const std::uint64_t all = std::max<std::uint64_t>(spilled_.rows, 1);
        const std::uint64_t mean = spilled_.flat / all + 1;
        // Rows near each other can all be wider than the mean.
        constexpr std::uint64_t SPREAD = 2;
        MergePlan plan;
        plan.rows = rows;
        plan.runs = in.runs;
        plan.block_bytes =
            std::max(spilled_.widest,
                     mul_sat(n, std::min(spilled_.widest, SPREAD * mean)));
        // The late copies, joined and in order, start after the last read.
        std::uint64_t late = 0;
        if (n > 1)
            late = mul_sat<std::uint64_t>(
                has_uneven_copies_ ? plan.block_bytes
                                   : mul_sat(n, spilled_.copy / all + 1),
                2);
        if (is_to_disk) late = std::max(late, write_copies(plan.block_bytes));
        // The rows come from so many morsels, each with columns of its own.
        const std::uint64_t pieces =
            std::min(n, in.runs + mul_sat(n, SPREAD) /
                                      std::max<std::uint64_t>(in.mean_rows, 1));
        plan.work = add_sat(add_sat(mul_sat(n, RunMerger::PICK_BYTES),
                                    mul_sat(pieces, piece_bytes())),
                            add_sat(plan.block_bytes, std::max(late, in.read)));
        return plan;
    }

    std::uint64_t merge_bytes(const MergeInput& in, std::int64_t rows,
                              bool is_to_disk) const {
        return dstd::bits::add_sat(in.loaded,
                                   block_plan(in, rows, is_to_disk).work);
    }

    // The rows of the smallest block that a merge starts with while there is
    // room for them, as one of single rows costs a morsel for each.
    std::int64_t few_rows() const {
        constexpr std::int64_t FEW_ROWS = 256;
        return std::min(FEW_ROWS, rows_of_batch());
    }

    // Asks for a merge of `ids`, or of its first runs, `rows` rows at a time.
    coro::CoroTask<dstd::Result<MergePlan>> plan_merge(
        dstd::Span<const int> ids, std::int64_t rows) {
        using dstd::bits::add_sat;
        const bool can_be_last = ids.size() <= 2;
        const MergeInput all = input_of(ids);
        const MergeInput some =
            input_of(ids.first(std::min<std::size_t>(ids.size(), 2)));
        const std::uint64_t least =
            merge_bytes(some, std::min(rows, few_rows()), !can_be_last);
        Reply got =
            holder_.ask(lacking(least), lacking(merge_bytes(all, rows, false)));
        if (got.answer != Answer::Yes) {
            const std::uint64_t one_row =
                lacking(merge_bytes(some, 1, !can_be_last));
            got = holder_.ask(one_row, lacking(least));
            if (got.answer == Answer::Wait) {
                auto waiting = wait_for(one_row, one_row);
                const bool has_room = co_await std::move(waiting);
                if (has_room) got = holder_.ask(one_row, lacking(least));
            }
        }
        if (got.answer != Answer::Yes)
            co_return holder_.refused("merge its runs");
        run_.work += got.bytes;
        // A merge of all runs with small blocks costs less than another pass.
        const MergePlan last = largest_block(all, rows, false);
        if (can_be_last ||
            (add_sat(all.loaded, last.work) <= run_.work &&
             (last.rows == rows || last.work >= run_.work / BLOCK_PART)))
            co_return last;
        co_return plan_to_disk(ids, ids.size() - 1);
    }

    // The plan of `in` with the most rows, up to `rows`, that the promised work
    // covers, and at least one.
    MergePlan largest_block(const MergeInput& in, std::int64_t rows,
                            bool is_to_disk) const {
        MergePlan plan = block_plan(in, rows, is_to_disk);
        while (dstd::bits::add_sat(in.loaded, plan.work) > run_.work &&
               plan.rows > 1)
            plan = block_plan(in, plan.rows / 2, is_to_disk);
        return plan;
    }

    // The part of the promised work that the block of a merge gets at least,
    // when that is of use.
    static constexpr std::uint64_t BLOCK_PART = 4;

    // A merge into a new run of the first of `ids`, two or more and at most
    // `most`, within the promised work.
    MergePlan plan_to_disk(dstd::Span<const int> ids, std::size_t most) {
        using dstd::bits::add_sat;
        const std::uint64_t promised = run_.work;
        MergeInput some = input_of(ids.first(2));
        const std::int64_t batch_rows = rows_of_batch();
        while (some.runs < most) {
            MergeInput more = some;
            more.add(input_of(ids[some.runs]));
            const std::uint64_t block =
                std::max(block_plan(more, 1, true).work,
                         std::min(block_plan(more, batch_rows, true).work,
                                  promised / BLOCK_PART));
            if (add_sat(more.loaded, block) > promised) break;
            some = more;
        }
        return largest_block(some, batch_rows, true);
    }

    // Gives back what the runs of the final merge that are at their end took,
    // and all of it after the last one.
    void drop_read_runs() {
        MergeInput left;
        std::uint64_t read = 0;
        for (std::size_t k = 0; k < final_runs_.size(); ++k) {
            if (merger_->has_rows(k)) left.add(final_runs_[k]);
            if (merger_->has_next(k))
                read = std::max(read, final_runs_[k].read);
        }
        left.read = read;
        if (left.loaded == final_input_.loaded && read == final_input_.read)
            return;
        final_input_ = left;
        final_.work = left.runs == 0
                          ? 0
                          : std::min(final_.work,
                                     block_plan(left, final_.rows, false).work);
        holder_.hold({left.loaded, 0, final_.work});
    }

    // The reader keeps the blocks that it has and asks no one for them. So a
    // block gets smaller when the hard limit cannot hold all that is promised.
    // False when not even one row fits.
    bool fit_block() {
        while (!memory::detail::make_cap_room(0)) {
            if (final_.rows == 1) return false;
            set_block(block_plan(final_input_, final_.rows / 2, false));
        }
        return true;
    }

    void set_block(MergePlan plan) {
        final_ = plan;
        merger_->set_block_bytes(final_.block_bytes);
        holder_.hold({final_input_.loaded, 0, final_.work});
    }

    // A block that got smaller grows again while there is room to spare.
    void grow_block() {
        if (final_.rows >= full_rows_) return;
        const MergePlan twice = block_plan(
            final_input_, std::min(final_.rows * 2, full_rows_), false);
        if (holder_.add_spare(lacking_of(twice))) set_block(twice);
    }

    // After fit_block() found no room: waits until other queries leave some for
    // a small block, or else for one row. False when they do not.
    coro::CoroTask<bool> wait_for_block() {
        // The block has the promise for one row, but the limit is passed.
        constexpr std::uint64_t ONE_ROW = 1;
        const MergePlan few =
            block_plan(final_input_, std::min(full_rows_, few_rows()), false);
        std::uint64_t least = std::max(ONE_ROW, lacking_of(few));
        Reply got = holder_.ask(least, least);
        if (got.answer == Answer::Refused) {
            least = ONE_ROW;
            got = holder_.ask(least, least);
        }
        if (got.answer == Answer::Wait) {
            auto waiting = wait_for(least, ONE_ROW);
            const bool has_room = co_await std::move(waiting);
            if (!has_room) least = ONE_ROW;
            got = holder_.ask(least, least);
        }
        if (got.answer != Answer::Yes) co_return false;
        set_block(least >= lacking_of(few) ? few : final_);
        co_return true;
    }

    // What a block of `plan` takes beside the promise of the block now.
    std::uint64_t lacking_of(const MergePlan& plan) const {
        return plan.work > final_.work ? plan.work - final_.work : 0;
    }

    // The rows of a morsel that a merge writes.
    std::int64_t rows_of_batch() const {
        const std::uint64_t mean =
            spilled_.flat / std::max<std::uint64_t>(spilled_.rows, 1);
        return static_cast<std::int64_t>(std::max<std::uint64_t>(
            batch_bytes(spilled_) / std::max<std::uint64_t>(mean, 1), 1));
    }

    // Reads the first morsels of `runs` of `ids`, each held once it is there.
    coro::CoroTask<dstd::Result<void>> open_merger(
        dstd::Optional<RunMerger>& merger, MergePlan plan,
        dstd::Vector<int> ids,
        dstd::Vector<dstd::UniquePtr<spill::Reader>> runs) {
        merger.emplace(joined_keys_, order_, sch_.size(), plan.block_bytes,
                       holder_.promise());
        std::uint64_t held = 0;
        const std::uint64_t to_load = input_of(ids).loaded;
        for (std::size_t i = 0; i < runs.size(); ++i) {
            auto adding = merger->add_run(std::move(runs[i]), plan.rows);
            auto added = co_await std::move(adding);
            if (!added) co_return added.error();
            held += loaded_bytes(ids[i]);
            holder_.hold({held, 0, to_load - held + plan.work});
        }
        co_return dstd::Result<void>{};
    }

    // Writes the rows of `from`, `rows` at a time, into a new run.
    coro::CoroTask<dstd::Result<SpilledRun>> write_all(Cursor& from,
                                                       std::int64_t rows) {
        auto w = spill::Writer::create();
        if (!w) co_return w.error();
        w->set_promise(&holder_.promise());
        SpilledRun run{w->file()};
        std::uint64_t total = 0;
        for (;;) {
            if (holder_.should_stop()) co_return holder_.refused("merge a row");
            auto task = from.next(rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const dstd::Span<const Series> columns =
                dstd::Span<const Series>(m->columns).first(sch_.size());
            const RowBytes block = row_bytes(columns, 0, m->rows, UINT64_MAX);
            auto wrote = w->write(columns, m->rows);
            if (!wrote) co_return wrote.error();
            run.add_morsels(*w, block.flat, m->rows,
                            merge_key_bytes(columns, order_.at, m->rows));
            total += block.rows;
        }
        run.mean_rows = total / std::max<std::uint64_t>(w->morsel_count(), 1);
        auto closed = w->close();
        if (!closed) co_return closed.error();
        co_return run;
    }

    // Whether the rows of `run` come in another order with their keys in the
    // types that all runs have together. Integers that differ can be one float,
    // and JSON escapes its text.
    bool changes_order(const SpilledRun& run) const {
        return std::any_of(
            joined_keys_.begin(), joined_keys_.end(),
            [&](const JoinedColumn& key) {
                return key.varies() &&
                       ((run.has_row_numbers &&
                         key.like().type() == TypeId::Float64) ||
                        (run.has_plain_text && key.like().is_json()));
            });
    }

    // Sorts the rows of run `id` with their keys in the types that all runs
    // have together. Rows that tie then come in the order of the input.
    coro::CoroTask<dstd::Result<void>> sort_again(int id) {
        auto reader = spill::Reader::open(run_of(id).file);
        if (!reader) co_return reader.error();
        (*reader)->set_promise(&holder_.promise());
        KeyOrder order = order_;
        if (run_of(id).has_row_numbers) {
            order.at.push_back(static_cast<int>(sch_.size()));
            order.descending.push_back(false);
            order.nulls_last.push_back(true);
        }
        // A name for each column, as two of the input can share theirs.
        dstd::Vector<dstd::String> names, keys;
        for (std::size_t c = 0; c <= sch_.size(); ++c)
            names.push_back(dstd::fmt<"{}">(c));
        for (const int at : order.at)
            keys.push_back(names[static_cast<std::size_t>(at)]);
        if (!run_of(id).has_row_numbers) names.pop_back();
        SortMergeCursor sorted(dstd::make_unique<JoinedKeys>(
                                   std::move(*reader), joined_keys_, order_.at),
                               std::move(names), std::move(keys),
                               std::move(order.descending), budget_,
                               std::move(order.nulls_last));
        auto writing = write_all(sorted, rows_of_batch());
        auto run = co_await std::move(writing);
        if (!run) co_return run.error();
        add_run(std::move(*run));
        run_of(id) = std::move(runs_.back());
        runs_.pop_back();
        co_return dstd::Result<void>{};
    }

    // Merges the first of `ids`, as many as can be open, into a new run.
    // Gives their count.
    coro::CoroTask<dstd::Result<std::size_t>> merge_runs(dstd::Vector<int> ids,
                                                         MergePlan plan) {
        {
            auto opened = open_runs(ids, /*can_use_spare=*/false);
            if (!opened) co_return opened.error();
            ids.resize(opened->size());
            dstd::Optional<RunMerger> merger;
            auto opening = open_merger(merger, plan, ids, std::move(*opened));
            auto ready = co_await std::move(opening);
            if (!ready) co_return ready.error();
            auto writing = write_all(*merger, plan.rows);
            auto run = co_await std::move(writing);
            if (!run) co_return run.error();
            add_run(std::move(*run));
        }
        keep_merge_room(0);
        for (int id : ids) run_of(id) = SpilledRun{};
        co_return ids.size();
    }

    // Sorts all rows, which stay in memory.
    dstd::Result<void> sort_all() {
        const bool any = !run_.parts.empty();
        DataFrame buf;
        if (any) {
            auto joined = join_run();
            if (!joined) return joined.error();
            buf = std::move(*joined);
        } else {
            buf.names = dstd::make_shared_strings(sch_);
        }
        // An input that sent only rowless morsels (a group-by of no rows)
        // still hands its typed columns on.
        if (any && buf.num_rows() == 0) {
            empty_.emplace();
            empty_->columns = std::move(buf.columns);
            buf = DataFrame{};
            buf.names = dstd::make_shared_strings(sch_);
        }
        if (buf.num_rows() != 0) {
            holder_.hold({spill::columns_bytes(buf.columns), 0, run_.work});
            auto sorted = sort_rows(std::move(buf));
            if (!sorted) return sorted.error();
            buf = std::move(*sorted);
        }
        run_ = Run{};
        holder_.hold({spill::columns_bytes(buf.columns), 0, 0});
        single_ = dstd::make_unique<InMemoryCursor>(
            dstd::make_shared<const DataFrame>(std::move(buf)));
        return {};
    }

    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) override {
        for (const dstd::String& key : keys_) {
            auto at = require_col(sch_, key, "sort_by");
            if (!at) co_return at.error();
            order_.at.push_back(*at);
            joined_keys_.emplace_back(key);
            key_types_.push_back(TypeId::Unknown);
        }

        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            auto adding = add(std::move(m->columns), m->rows, max_rows);
            auto added = co_await std::move(adding);
            if (!added) co_return added.error();
        }

        holder_.settle();
        in_.reset();
        if (runs_.empty()) co_return sort_all();
        if (run_.rows.rows != 0) {
            auto spilled = spill_run({}, 0, max_rows);
            if (!spilled) co_return spilled.error();
        }
        run_.parts.clear();
        for (const JoinedColumn& key : joined_keys_)
            if (auto known = key.check(); !known) co_return known.error();
        for (int id = 0; id < static_cast<int>(runs_.size()); ++id) {
            if (!changes_order(run_of(id))) continue;
            auto sorting = sort_again(id);
            auto again = co_await std::move(sorting);
            if (!again) co_return again.error();
        }

        const std::size_t spilled_runs = runs_.size();
        dstd::Vector<int> ids(spilled_runs);
        std::iota(ids.begin(), ids.end(), 0);
        // An output morsel holds at most the rows the runs hold.
        const std::int64_t rows = std::max<std::int64_t>(
            std::min(max_rows, static_cast<std::int64_t>(spilled_.rows)), 1);
        // When there are more runs than fit, consecutive groups of runs are
        // merged into longer ones first, which keeps ties in input order. Each
        // round goes over the runs once, from `at` on, and `merged` holds those
        // it is done with.
        dstd::Vector<int> merged;
        std::size_t at = 0;
        for (;;) {
            const std::size_t count = merged.size() + ids.size() - at;
            dstd::Vector<int> left(ids.begin() + at, ids.end());
            left.insert(left.end(), merged.begin(), merged.end());
            auto planning = plan_merge(left, rows);
            auto plan = co_await std::move(planning);
            if (!plan) co_return plan.error();
            if (plan->runs == count) {
                dstd::Vector<int> last = merged;
                last.insert(last.end(), ids.begin() + at, ids.end());
                // A sort that has merged no run goes on as it is when it
                // can open them all. One that merges leaves the spare files
                // to the steps that read it.
                auto opened = open_runs(
                    last, /*can_use_spare=*/runs_.size() == spilled_runs);
                if (!opened) co_return opened.error();
                if (opened->size() == count) {
                    co_return co_await finish(*plan, std::move(last),
                                              std::move(*opened));
                }
                *plan = plan_to_disk(left, opened->size());
            }
            if (ids.size() - at < 2) {
                merged.insert(merged.end(), ids.begin() + at, ids.end());
                ids = std::exchange(merged, {});
                at = 0;
                continue;
            }
            // Only the runs that are too many are merged.
            const std::size_t end = std::min(
                ids.size(), at + std::min(plan->runs, count - plan->runs + 1));
            dstd::Vector<int> group(ids.begin() + at, ids.begin() + end);
            const auto out_id = static_cast<int>(runs_.size());
            auto merging = merge_runs(std::move(group), *plan);
            const auto taken = co_await std::move(merging);
            if (!taken) co_return taken.error();
            at += *taken;
            merged.push_back(out_id);
        }
    }

    // Starts the merge that gives the rows of the sort.
    coro::CoroTask<dstd::Result<void>> finish(
        MergePlan plan, dstd::Vector<int> ids,
        dstd::Vector<dstd::UniquePtr<spill::Reader>> runs) {
        final_ = plan;
        full_rows_ = plan.rows;
        final_input_ = input_of(ids);
        for (const int id : ids) final_runs_.push_back(input_of(id));
        auto opening =
            open_merger(merger_, plan, std::move(ids), std::move(runs));
        auto opened = co_await std::move(opening);
        if (!opened) co_return opened.error();
        drop_read_runs();
        // The readers keep the files.
        runs_ = dstd::Vector<SpilledRun>();
        co_return dstd::Result<void>{};
    }

    // First, so its promise outlives the readers that count against it, and
    // the bytes go before their charge.
    Holder holder_;
    std::uint64_t budget_;
    Run run_;
    // The rows of all runs, and the columns that their keys make together.
    RowBytes spilled_;
    // Whether a joined or sorted copy takes more for some rows than for others.
    bool has_uneven_copies_ = false;
    // Whether a key had an integer that no double equals.
    bool has_inexact_ints_ = false;
    dstd::Vector<JoinedColumn> joined_keys_;
    // The type that each key had with its first value.
    dstd::Vector<TypeId> key_types_;
    dstd::Vector<SpilledRun> runs_;
    // The most that a run takes in a merge, and what a small merge of two of
    // them does. That is promised from the first run on.
    MergeInput largest_run_{.runs = 1};
    std::uint64_t merge_room_ = 0;
    MergeInput final_input_;
    dstd::Vector<MergeInput> final_runs_;
    MergePlan final_;
    // The rows of its blocks while there is room.
    std::int64_t full_rows_ = 0;
    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<dstd::String> keys_;
    KeyOrder order_;
    dstd::Optional<RunMerger> merger_;
    dstd::UniquePtr<Cursor> single_;
    dstd::Optional<Morsel> empty_;
};

}  // namespace

namespace lazy_internal {

std::size_t merge_key_bytes(dstd::Span<const Series> columns,
                            dstd::Span<const int> keys, std::int64_t rows) {
    std::size_t per_row = 0;
    for (int index : keys) {
        const auto& c = columns[static_cast<std::size_t>(index)];
        const auto type = physical_type(c.type());
        const bool views = value_domain(type) == ValueDomain::Bytes ||
                           type == TypeId::Decimal128 ||
                           type == TypeId::Decimal256;
        per_row += (views ? sizeof(dstd::StringView) : sizeof(std::int64_t)) +
                   (c.null_count() > 0 ? sizeof(std::uint8_t) : 0);
    }
    return dstd::bits::mul_sat(static_cast<std::size_t>(rows), per_row);
}

dstd::Result<Series> merge_output_column(
    dstd::Span<const dstd::Vector<Series>> segments, std::size_t c,
    dstd::Span<const std::int64_t> order, const memory::Reservation* promise) {
    dstd::Optional<memory::Reservation> room;
    if (asks_room(promise)) {
        std::size_t bytes = 0;
        for (const auto& segment : segments) {
            const Series& part = segment[c];
            bytes = dstd::bits::add_sat(
                bytes,
                shares_text(part)
                    ? static_cast<std::size_t>(part.length()) * VIEW_ROW_BYTES
                    : spill::range_gather_bytes(part, 0, part.length()));
        }
        bytes = dstd::bits::mul_sat(bytes, JOIN_AND_TAKE);
        room = room_beside(promise, bytes);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<
                    "sort: no memory for {} bytes to gather merge rows">(
                    dstd::Condition::OutOfMemory, bytes));
    }
    return gather_column(segments, c, order);
}

CursorResult make_sort_merge(dstd::UniquePtr<Cursor> in,
                             dstd::Vector<dstd::String> sch,
                             dstd::Vector<dstd::String> keys,
                             dstd::Vector<bool> descending,
                             std::uint64_t budget,
                             dstd::Vector<bool> nulls_last) {
    return dstd::make_unique<SortMergeCursor>(
        std::move(in), std::move(sch), std::move(keys), std::move(descending),
        budget, std::move(nulls_last));
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
