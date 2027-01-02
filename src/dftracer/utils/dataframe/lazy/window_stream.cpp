// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/kernels/running.h>
#include <dftracer/utils/dataframe/lazy/hash_arena.h>
#include <dftracer/utils/dataframe/lazy/numeric.h>
#include <dftracer/utils/dataframe/lazy/window_large.h>
#include <dftracer/utils/dataframe/ops/ops_common.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <limits>
#include <numeric>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// The row of `col` at `at`, or a null for -1.
dstd::Result<Series> one_row(const Series& col, std::int64_t at) {
    return try_take_flat(*col.handle(), {&at, 1});
}

// The rows `at` of `carried`, whose one row is row 0, and of `rows` after it.
// A null for -1.
dstd::Result<Series> take_after(const Series& carried, const Series& rows,
                                dstd::Span<const std::int64_t> at) {
    const Series* const pair[] = {&carried, &rows};
    DFTRACER_UTILS_TRY(const Series all, concat_columns(pair));
    return try_take_flat(*all.handle(), at);
}

// `parts` joined and FLAT.
dstd::Result<Series> join_flat(dstd::Span<const Series* const> parts) {
    if (parts.size() == 1) return try_materialize(*parts.front()->handle());
    DFTRACER_UTILS_TRY(const Series joined, concat_columns(parts));
    return try_materialize(*joined.handle());
}

// The order column as doubles, and whether each value is missing (null or NaN,
// which sort last).
dstd::Result<void> order_values(const Series& col, dstd::RawBuffer<double>& ov,
                                dstd::RawBuffer<char>& miss) {
    NumClass cls = NumClass::Signed;
    if (!num_class(col.type(), cls))
        dstd::fatal("window: a non-numeric order column");
    DFTRACER_UTILS_TRY(const NumCells cells, read_cells(col));
    const std::size_t n = cells.bits.size();
    DFTRACER_UTILS_TRY_VOID(ov.try_resize(n));
    DFTRACER_UTILS_TRY_VOID(miss.try_resize(n));
    for (std::size_t i = 0; i < n; ++i) {
        double v = 0.0;
        switch (cls) {
            case NumClass::Signed:
                v = static_cast<double>(
                    static_cast<std::int64_t>(cells.bits[i]));
                break;
            case NumClass::Unsigned:
                v = static_cast<double>(cells.bits[i]);
                break;
            case NumClass::Float:
                v = dstd::bits_double(cells.bits[i]);
                break;
        }
        ov[i] = v;
        miss[i] = (!cells.ok[i] || v != v) ? 1 : 0;
    }
    return {};
}

double cell_double(NumClass cls, std::uint64_t bits) {
    return cls == NumClass::Float
               ? dstd::bits_double(bits)
               : (cls == NumClass::Signed
                      ? static_cast<double>(static_cast<std::int64_t>(bits))
                      : static_cast<double>(bits));
}

// What one value column of a partition gives.
struct ColumnFigures {
    std::int64_t nonnull = 0;
    steps::Extreme min{}, max{};
    steps::FrameSumInt sum{};
    steps::SumF64 fsum{};    // in the window's order only
    steps::Spread spread{};  // the same, for whole_var
    // The same figures over the rows whose order value is present, for a
    // range frame to the partition end (by_order).
    std::int64_t nm_nonnull = 0;
    steps::FrameSumInt nm_sum{};
};

// The figures of partitions, by their number from 0 on.
class Figures {
   public:
    struct Rows {
        std::int64_t all = 0;
        std::int64_t ordered = 0;  // rows with an order value (by_order)
    };

    Figures() = default;
    // For partitions of `cols` value columns.
    explicit Figures(std::size_t cols) : nc_(cols) {}

    std::size_t size() const { return rows_.size(); }
    Rows& rows(std::size_t p) { return rows_[p]; }
    const Rows& rows(std::size_t p) const { return rows_[p]; }
    ColumnFigures& col(std::size_t p, std::size_t j) {
        return cols_[p * nc_ + j];
    }
    const ColumnFigures& col(std::size_t p, std::size_t j) const {
        return cols_[p * nc_ + j];
    }
    // The bytes of one partition.
    std::size_t part_bytes() const {
        return sizeof(Rows) + nc_ * sizeof(ColumnFigures);
    }

    // Adds a partition with no rows.
    dstd::Result<void> add() {
        const std::size_t p = size();
        DFTRACER_UTILS_TRY_VOID(cols_.try_resize((p + 1) * nc_));
        std::fill_n(cols_.data() + p * nc_, nc_, ColumnFigures{});
        return rows_.try_push_back(Rows{});
    }
    // Adds the partitions of the rows [first, first + n) that pack() gave.
    dstd::Result<void> add(dstd::Span<const Series> packed, std::int64_t first,
                           std::int64_t n) {
        const std::size_t p = size();
        const std::size_t to = p + static_cast<std::size_t>(n);
        DFTRACER_UTILS_TRY_VOID(cols_.try_resize(to * nc_));

        DFTRACER_UTILS_TRY_VOID(rows_.try_resize(to));
        unpack(packed[0], first, n, 1, rows_.data() + p);
        unpack(packed[1], first, n, nc_, cols_.data() + p * nc_);

        return {};
    }
    // Drops all partitions but the last one, which gets the number 0.
    void keep_last() {
        const std::size_t p = size() - 1;
        if (p == 0) return;
        std::copy_n(cols_.data() + p * nc_, nc_, cols_.data());

        rows_[0] = rows_[p];
        rows_.resize(1);
    }
    void clear() { rows_.clear(); }

    // The first `n` partitions as columns of plain bytes, a row for each.
    static constexpr std::size_t PACKED_COLUMNS = 2;
    dstd::Result<dstd::Vector<Series>> pack(std::int64_t n) const {
        dstd::Vector<Series> out;
        DFTRACER_UTILS_TRY(Series rows, packed(rows_.data(), 1, n));
        out.push_back(std::move(rows));
        DFTRACER_UTILS_TRY(Series cols, packed(cols_.data(), nc_, n));
        out.push_back(std::move(cols));

        return out;
    }

   private:
    template <class T>
    static dstd::Result<Series> packed(const T* data, std::size_t each,
                                       std::int64_t n) {
        static_assert(std::is_trivially_copyable_v<T>);
        const auto un = static_cast<std::size_t>(n);
        const std::size_t width = each * sizeof(T);
        DFTRACER_UTILS_TRY(BufferView bytes, try_copy_buffer(data, un * width));
        DFTRACER_UTILS_TRY(BufferView offsets,
                           try_make_buffer((un + 1) * sizeof(std::int64_t)));
        auto* const at = reinterpret_cast<std::int64_t*>(writable(offsets));
        for (std::size_t i = 0; i <= un; ++i)
            at[i] = static_cast<std::int64_t>(i * width);
        Series made = flat_over(TypeId::LargeBinary, std::move(bytes), n);
        made.handle()->offsets = std::move(offsets);
        return made;
    }
    template <class T>
    static void unpack(const Series& col, std::int64_t first, std::int64_t n,
                       std::size_t each, T* to) {
        for (std::int64_t i = first; each > 0 && i < first + n;
             ++i, to += each) {
            const dstd::StringView bytes = read_bytes(col, i);
            if (bytes.size() != each * sizeof(T))
                dstd::fatal("window: a figure of the wrong size");
            std::memcpy(static_cast<void*>(to), bytes.data(), bytes.size());
        }
    }

    std::size_t nc_ = 0;
    // The size of rows_ is the count. cols_ can be longer.
    dstd::RawBuffer<Rows> rows_;
    dstd::RawBuffer<ColumnFigures> cols_;
};

// Figures per partition for the functions that need the size, the totals or
// the last row of a whole partition before they can answer for its first row.
// They come from the table `add` fills while the window's sort reads its
// input, or, for the figures that depend on the sorted order (the last row, a
// float sum or a variance) and for a window with more partitions than the table
// holds, from one pass over the sorted stream (sort_pass).
struct PartitionStats {
    dstd::Vector<std::size_t> part_cols;
    dstd::Vector<std::size_t> value_cols;
    dstd::Vector<std::size_t> last_cols;
    std::uint64_t cap_bytes = 0;
    std::uint64_t bytes = 0;
    bool overflow = false;
    bool sorted = false;
    bool whole_var = false;  // a variance over a whole partition
    bool by_order = false;   // a range frame to the end: split by order value
    std::size_t order_col = 0;
    // The table: the key of a partition gives its number.
    dstd::Optional<HashArena> keys;
    Figures figures;

    std::int32_t find(dstd::StringView key) const {
        return keys ? keys->find(dstd::hash::xxh3_64(key), key) : -1;
    }

    int slot_of(std::size_t column) const {
        for (std::size_t j = 0; j < value_cols.size(); ++j)
            if (value_cols[j] == column) return static_cast<int>(j);
        return -1;
    }

    int last_slot_of(std::size_t column) const {
        for (std::size_t j = 0; j < last_cols.size(); ++j)
            if (last_cols[j] == column) return static_cast<int>(j);
        return -1;
    }

    Figures no_figures() const { return Figures(value_cols.size()); }

    // The value columns of one morsel read once.
    struct Cells {
        dstd::Vector<NumCells> cells;
        dstd::Vector<NumClass> cls;
        dstd::Vector<char> numeric;
        dstd::RawBuffer<char> omiss;  // no order value (by_order)
    };

    dstd::Result<Cells> cells_of(const Morsel& m) const {
        const std::size_t nv = value_cols.size();
        Cells c;
        c.cells.resize(nv);
        c.cls.assign(nv, NumClass::Signed);
        c.numeric.assign(nv, 0);
        for (std::size_t j = 0; j < nv; ++j) {
            const Series& col = m.columns[value_cols[j]];
            c.numeric[j] = num_class(col.type(), c.cls[j]) ? 1 : 0;
            if (!c.numeric[j]) continue;
            DFTRACER_UTILS_TRY(c.cells[j], read_cells(col));
        }
        NumClass oc = NumClass::Signed;
        if (by_order && num_class(m.columns[order_col].type(), oc)) {
            dstd::RawBuffer<double> ov;
            DFTRACER_UTILS_TRY_VOID(
                order_values(m.columns[order_col], ov, c.omiss));
        }
        return c;
    }

    // Adds row `r` of `m` to the partition `p` of `to`. `in_order` says the
    // rows arrive in the order the window reads them, which the rounding of a
    // double depends on.
    void tally(Figures& to, std::size_t p, const Cells& c, const Morsel& m,
               std::int64_t r, bool in_order) const {
        const std::size_t nv = value_cols.size();
        const auto z = static_cast<std::size_t>(r);
        const bool by_nm = by_order && !(z < c.omiss.size() && c.omiss[z]);
        ++to.rows(p).all;
        if (by_nm) ++to.rows(p).ordered;
        for (std::size_t j = 0; j < nv; ++j) {
            const bool ok = c.numeric[j] ? c.cells[j].ok[z] != 0
                                         : !m.columns[value_cols[j]].is_null(r);
            if (!ok) continue;
            ColumnFigures& col = to.col(p, j);
            ++col.nonnull;
            if (by_nm) ++col.nm_nonnull;
            if (!c.numeric[j]) continue;
            const std::uint64_t b = c.cells[j].bits[z];
            double x = 0.0;
            if (c.cls[j] == NumClass::Signed) {
                const auto v = static_cast<std::int64_t>(b);
                col.min.offer_i(v, true);
                col.max.offer_i(v, false);
                col.sum.enter_i(v);
                if (by_nm) col.nm_sum.enter_i(v);
                x = static_cast<double>(v);
            } else if (c.cls[j] == NumClass::Unsigned) {
                col.min.offer_u(b, true);
                col.max.offer_u(b, false);
                col.sum.enter_u(b);
                if (by_nm) col.nm_sum.enter_u(b);
                x = static_cast<double>(b);
            } else {
                x = dstd::bits_double(b);
            }
            if (in_order) {
                if (c.cls[j] == NumClass::Float) col.fsum.add(x);
                if (whole_var) col.spread.add(x);
            }
        }
    }

    dstd::Result<void> add(const Morsel& m) {
        if (overflow || m.rows == 0) return {};
        if (!keys) {
            keys.emplace();
            figures = no_figures();
        }
        DFTRACER_UTILS_TRY(const auto pk, key_columns(m.columns, part_cols));
        DFTRACER_UTILS_TRY(const Cells cells, cells_of(m));
        KeyRefusal refusal;
        for (std::int64_t r = 0; r < m.rows; ++r) {
            const dstd::String key = row_key(pk, r, refusal);
            std::int32_t p = keys->insert(dstd::hash::xxh3_64(key), key);
            // A table with no room is one that is too large: sort_pass gives
            // the figures then.
            if (p == HashArena::REFUSED ||
                (p == HashArena::NEW && !add_part(key.size()))) {
                overflow = true;
                figures = Figures{};
                keys.reset();
                break;
            }
            if (p == HashArena::NEW)
                p = static_cast<std::int32_t>(keys->size()) - 1;
            tally(figures, static_cast<std::size_t>(p), cells, m, r, false);
        }
        if (refusal.refused()) return refusal.error();
        return {};
    }

   private:
    bool add_part(std::size_t key_size) {
        bytes += key_size + figures.part_bytes() + 64;
        return bytes <= cap_bytes && figures.add().has_value();
    }
};

// Passes morsels through and tallies them into PartitionStats.
class StatsCursor : public MapCursor<StatsCursor> {
    friend class MapCursor<StatsCursor>;

   public:
    StatsCursor(dstd::UniquePtr<Cursor> in,
                dstd::SharedPtr<PartitionStats> stats)
        : MapCursor<StatsCursor>(std::move(in)), stats_(std::move(stats)) {}

    coro::CoroTask<bool> narrow(const Expr&) override { co_return false; }

   private:
    MorselResult apply(Morsel&& m) {
        DFTRACER_UTILS_TRY_VOID(stats_->add(m));
        return std::move(m);
    }

    dstd::SharedPtr<PartitionStats> stats_;
};

dstd::Unexpected<dstd::Error> missing_figures() {
    return common::make_error<"window: the figures of a partition are missing">(
        common::ErrorCode::Internal);
}

// Each suffix block comes from one body piece and can split further.
class AppendCursor : public EndingCursor {
   public:
    AppendCursor(dstd::UniquePtr<Cursor> rows, dstd::UniquePtr<Cursor> extra)
        : rows_(std::move(rows)), extra_(std::move(extra)) {}

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        if (!body_) {
            auto task = rows_->next(max_rows);
            body_ = co_await std::move(task).or_fail();
            pos_ = 0;
        }
        auto extra_task = extra_->next(max_rows);
        auto e = co_await std::move(extra_task).or_fail();
        if (!body_ && !e) co_return MorselResult(dstd::nullopt);
        if (!body_ || !e || e->rows > body_->rows - pos_)
            dstd::fatal("window: the suffix columns miss the rows");
        Morsel out;
        if (e->rows == body_->rows) {
            out = std::move(*body_);
            body_.reset();
        } else {
            auto part = try_slice_morsel(*body_, pos_, e->rows);
            if (!part) co_return part.error();
            out = std::move(*part);
            pos_ += e->rows;
            if (pos_ == body_->rows) body_.reset();
        }
        for (Series& c : e->columns) out.columns.push_back(std::move(c));
        co_return MorselResult(std::move(out));
    }

   private:
    dstd::UniquePtr<Cursor> rows_;
    dstd::UniquePtr<Cursor> extra_;
    dstd::Optional<Morsel> body_;
    std::int64_t pos_ = 0;
};

dstd::Vector<WindowSpecInfo> window_specs(const OwnedFrameOpArgs& args,
                                          dstd::Span<const dstd::String> sch) {
    dstd::Vector<dstd::Vector<const char*>> cstrs;
    dstd::Vector<dstd::Vector<dftu_window_spec>> wins;
    dstd::Vector<dstd::Vector<dftu_group_agg>> aggs;
    const dftu_op_arg bag = args.bind(cstrs, wins, aggs);
    const auto& list = bag.args[3].winlist;
    const auto index_of = [&](dstd::StringView name) {
        const auto it = std::find(sch.begin(), sch.end(), name);
        return it == sch.end() ? -1 : static_cast<int>(it - sch.begin());
    };
    dstd::Vector<WindowSpecInfo> out;
    for (std::int32_t k = 0; k < list.n; ++k) {
        const dftu_window_spec& w = list.items[k];
        WindowSpecInfo i;
        i.func = w.func;
        i.out = w.out ? w.out : "";
        i.value = w.value ? index_of(w.value) : -1;
        if (is_offset_func(static_cast<WindowFunc>(w.func)))
            i.offset = w.param.offset;
        switch (w.func) {
            case DFTU_WINDOW_LAG:
                i.before = w.param.offset;
                i.unbounded = w.param.offset < 0;
                break;
            case DFTU_WINDOW_LEAD:
                i.after = w.param.offset;
                i.unbounded = w.param.offset < 0;
                break;
            case DFTU_WINDOW_RATE:
                i.time = w.param.rate.time ? index_of(w.param.rate.time) : -1;
                i.before = 1;
                break;
            case DFTU_WINDOW_DELTA:
                i.before = 1;
                break;
            case DFTU_WINDOW_NTILE:
                i.buckets = w.param.offset;
                break;
            case DFTU_WINDOW_NTH_VALUE:
                i.nth = w.param.offset;
                break;
            case DFTU_WINDOW_SESSIONIZE:
                i.time =
                    w.param.session.time ? index_of(w.param.session.time) : -1;
                i.end =
                    w.param.session.end ? index_of(w.param.session.end) : -1;
                i.gap = w.param.session.gap;
                i.span = w.param.session.span;
                i.unbounded = i.time < 0 || !(i.gap >= 0.0) || !(i.span >= 0.0);
                break;
            case DFTU_WINDOW_FRAME_SUM:
            case DFTU_WINDOW_FRAME_MIN:
            case DFTU_WINDOW_FRAME_MAX:
            case DFTU_WINDOW_FRAME_COUNT:
            case DFTU_WINDOW_FRAME_MEAN:
            case DFTU_WINDOW_FRAME_VAR:
            case DFTU_WINDOW_FRAME_STD:
            case DFTU_WINDOW_FRAME_QUANTILE:
            case DFTU_WINDOW_FRAME_COUNT_DISTINCT:
            case DFTU_WINDOW_FRAME_ARG_MAX:
            case DFTU_WINDOW_FRAME_ARG_MIN:
            case DFTU_WINDOW_FRAME_COLLECT: {
                const auto& f = w.param.frame;
                const bool up = f.preceding == DFTU_WINDOW_UNBOUNDED;
                const bool uf = f.following == DFTU_WINDOW_UNBOUNDED;
                i.min_count = f.min_count;
                i.from_start = up;
                i.to_last = uf;
                i.by_value = f.mode == DFTU_WINDOW_FRAME_RANGE;
                i.preceding = f.preceding;
                i.following = f.following;
                if (w.func == DFTU_WINDOW_FRAME_ARG_MAX ||
                    w.func == DFTU_WINDOW_FRAME_ARG_MIN)
                    i.by = f.by ? index_of(f.by) : -1;
                i.q = f.q;
                if ((f.preceding < 0 && !up) || (f.following < 0 && !uf) ||
                    f.min_count < 0) {
                    i.unbounded = true;
                } else if (up && uf && i.by_value) {
                    // The rows with an order value and those without are two
                    // frames.
                    i.unbounded = true;
                } else if (up && uf) {
                    i.whole = true;
                } else if (uf) {
                    // A frame to the partition end starts from the
                    // partition's figures and only drops rows behind it.
                    if (f.mode == DFTU_WINDOW_FRAME_RANGE) {
                        if (w.func == DFTU_WINDOW_FRAME_COUNT ||
                            w.func == DFTU_WINDOW_FRAME_SUM ||
                            w.func == DFTU_WINDOW_FRAME_MEAN) {
                            i.to_end = true;
                            i.range = true;
                            i.pre = static_cast<double>(f.preceding);
                        } else {
                            i.unbounded = true;
                        }
                    } else {
                        i.to_end = true;
                        i.before = f.preceding;
                    }
                } else {
                    i.start = up;
                    if (f.mode == DFTU_WINDOW_FRAME_RANGE) {
                        i.range = true;
                        i.pre = up ? 0.0 : static_cast<double>(f.preceding);
                        i.fol = static_cast<double>(f.following);
                    } else {
                        i.before = up ? 0 : f.preceding;
                        i.after = f.following;
                    }
                }
                break;
            }
            default:
                break;
        }
        out.push_back(std::move(i));
    }
    return out;
}

// Whether a window needs the figures of PartitionStats, and for which columns.
bool window_needs_stats(dstd::Vector<WindowSpecInfo>& specs, PartitionStats& st,
                        dstd::Span<const dstd::String> sch,
                        dstd::Span<const Field> fields) {
    bool need = false;
    // A column the plan does not type may be float.
    const auto maybe_float = [&](int column) {
        const dstd::String& name = sch[static_cast<std::size_t>(column)];
        for (const Field& f : fields)
            if (f.name == name)
                return f.type.id == TypeId::Unknown ||
                       f.type.id == TypeId::Float64 ||
                       f.type.id == TypeId::Float32 ||
                       f.type.id == TypeId::Float16;
        return true;
    };
    const auto add = [](dstd::Vector<std::size_t>& cols, int column) {
        const auto c = static_cast<std::size_t>(column);
        if (std::find(cols.begin(), cols.end(), c) == cols.end())
            cols.push_back(c);
    };
    for (WindowSpecInfo& w : specs) {
        switch (w.func) {
            case DFTU_WINDOW_NTILE:
            case DFTU_WINDOW_PERCENT_RANK:
            case DFTU_WINDOW_CUME_DIST:
                need = true;
                break;
            case DFTU_WINDOW_FRAME_SUM:
            case DFTU_WINDOW_FRAME_MIN:
            case DFTU_WINDOW_FRAME_MAX:
            case DFTU_WINDOW_FRAME_COUNT:
            case DFTU_WINDOW_FRAME_MEAN:
                if (w.to_end && w.value < 0) need = true;
                if (w.to_end && w.range) st.by_order = true;
                if ((w.whole || w.to_end) && w.value >= 0) {
                    need = true;
                    add(st.value_cols, w.value);
                    // A sum or mean of floats adds in the window's order, and
                    // a min or max to the end reads the sorted spool backwards.
                    const bool in_order = (w.func == DFTU_WINDOW_FRAME_MEAN ||
                                           w.func == DFTU_WINDOW_FRAME_SUM) &&
                                          maybe_float(w.value);
                    if (in_order ||
                        (w.to_end && (w.func == DFTU_WINDOW_FRAME_MIN ||
                                      w.func == DFTU_WINDOW_FRAME_MAX)))
                        st.sorted = true;
                }
                break;
            case DFTU_WINDOW_FRAME_VAR:
            case DFTU_WINDOW_FRAME_STD:
                if ((w.whole || w.to_end) && w.value >= 0) {
                    need = true;
                    st.sorted = true;
                    st.whole_var = st.whole_var || w.whole;
                    add(st.value_cols, w.value);
                }
                break;
            case DFTU_WINDOW_LAST_VALUE:
                if (w.value >= 0) {
                    need = true;
                    st.sorted = true;
                    add(st.last_cols, w.value);
                }
                break;
            default:
                break;
        }
    }
    return need;
}

// The figures that were read and that no chunk has used, in the order of their
// partitions.
class FigureQueue {
   public:
    std::int64_t size() const { return size_; }
    void push(Morsel m) {
        size_ += m.rows;
        held_.push_back(std::move(m));
    }
    // Moves the first `n` partitions to the end of `to`. Each list of `last`
    // gets the parts of a column with the last rows of them.
    dstd::Result<void> pop(std::int64_t n, Figures& to,
                           dstd::Vector<dstd::Vector<Series>>& last) {
        std::size_t used = 0;
        for (size_ -= n; n > 0;) {
            const Morsel& m = held_[used];
            const std::int64_t some = std::min(n, m.rows - at_);
            DFTRACER_UTILS_TRY_VOID(to.add(m.columns, at_, some));
            for (std::size_t j = 0; j < last.size(); ++j) {
                DFTRACER_UTILS_TRY(
                    Series part,
                    try_slice(*m.columns[Figures::PACKED_COLUMNS + j].handle(),
                              at_, some));
                last[j].push_back(std::move(part));
            }
            n -= some;
            at_ += some;
            if (at_ == m.rows) {
                at_ = 0;
                ++used;
            }
        }
        held_.erase(held_.begin(),
                    held_.begin() + static_cast<std::ptrdiff_t>(used));
        return {};
    }

   private:
    dstd::Vector<Morsel> held_;
    std::int64_t at_ = 0;  // the first row of held_ that is left
    std::int64_t size_ = 0;
};

// Runs the window over a stream sorted by (partition, order), a chunk of about
// `chunk_bytes` at a time. When every function can continue across a cut, a
// chunk may end inside a partition and the next one is given what the
// functions need from the rows before it, so memory is a chunk and its
// result, whatever the size of a partition:
//   running functions (product, min, max, forward fill) get a seed row that
//   holds their value so far (set_aside), and a running sum goes on from its
//   state (fold_on); counts and ranks are shifted by
//   the rows already emitted; lag, lead, delta, rate and the frames that are a
//   function of their rows alone (min, max, count, integer sums, quantiles,
//   integer means, distinct counts, arg min and max), over a bounded number of
//   rows or a
//   bounded range of the order value, get the rows around the cut as context,
//   and a chunk holds back the rows that still lack their following context.
//   A frame by order value does so only with no budget, or when the partition
//   cannot go to disk: a range can hold any number of rows.
// Some functions are answered here and not by the kernel: ntile, percent_rank,
// cume_dist, the frames over a whole partition and last_value from figures per
// partition; sessionize, first and nth value, the
// frames from the partition start, the float sums and means of a frame, and
// variance, from state carried across the cut (the rounding of a
// steps::FrameFold depends on where its stretches end, so only the frames from
// the partition's first row on give the same
// bits). The figures come from the table the sort fills while it reads its
// input, or, when they depend on the sorted order or the table overflowed, from
// one pass over the sorted stream that spools it (sort_pass).
// A frame that ends at the partition end starts from those figures and drops
// the rows behind it. Its other answers are those of the rows from each row on:
// suffix_pass reads the spool backwards and writes them in the morsels of the
// rows, and a chunk carries those columns.
// Any other function (a quantile, a distinct count, arg min or max or a collect
// from the partition start or to the partition end, a min or max over a range
// to the partition end, a variance over a range to the partition end, running
// functions that share a column or that mix with
// ranks or look-around) needs its whole partition, so a chunk then ends at a
// partition boundary. A partition larger than a chunk is answered from disk
// (SpilledPartition), or held whole when one of its functions cannot be.
// The window kernel is the same in every case: the chunk's rows leave in the
// kernel's own (partition, order) order, which the sort has already given.
class WindowStreamCursor : public EndingCursor {
   public:
    WindowStreamCursor(dstd::UniquePtr<Cursor> sorted,
                       dstd::Vector<dstd::String> sch,
                       dstd::Vector<std::size_t> part,
                       dstd::Vector<std::size_t> order,
                       dstd::Vector<WindowSpecInfo> specs, dstd::String name,
                       OpDesc op, dstd::SharedPtr<const OwnedFrameOpArgs> args,
                       dstd::SharedPtr<PartitionStats> stats,
                       std::uint64_t budget)
        : in_(std::move(sorted)),
          sch_(std::move(sch)),
          part_(std::move(part)),
          order_(std::move(order)),
          name_(std::move(name)),
          op_(std::move(op)),
          args_(std::move(args)),
          stats_(std::move(stats)),
          budget_(budget),
          chunk_bytes_(budget / share::CHUNK),
          can_spill_(has_cap(budget) && std::all_of(specs.begin(), specs.end(),
                                                    answers_from_disk)) {
        for (WindowSpecInfo& w : specs) {
            SpecState s;
            s.info = std::move(w);
            s.info.result = specs_.size();
            specs_.push_back(std::move(s));
        }
    }

    std::uint64_t resident_bytes() const override {
        return gov_.reserved() + (large_ ? large_->resident_bytes() : 0);
    }

    // Plans for rows of the types of `head` and says whether chunks can cut
    // inside a partition. The rows are on disk already, so none go there.
    bool cuts(dstd::Span<const Series> head) {
        can_spill_ = false;
        plan(head, 1);
        planned_ = true;
        return mode_ != Carry::Aligned;
    }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return out_names_;
    }

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        auto task = next_chunk(max_rows);
        MorselResult out = co_await std::move(task);
        co_return named(name_, std::move(out));
    }

    coro::CoroTask<MorselResult> next_chunk(std::int64_t max_rows) {
        if (std::exchange(output_reserved_, false))
            gov_.gave_out(held_bytes_, partition_bytes());
        while (true) {
            if (large_) {
                auto reading = large_->next(max_rows);
                auto m = co_await std::move(reading).or_fail();
                if (m) co_return MorselResult(std::move(m));
                large_.reset();
            }
            while (!eof_ && !pressed_ &&
                   (held_rows_ <= after_ || held_bytes_ < chunk_bytes_ ||
                    held_bytes_ < grow_to_ || need_more_)) {
                need_more_ = false;
                auto task = in_->next(max_rows);
                auto m = co_await std::move(task).or_fail();
                if (!m) {
                    end_input();
                    break;
                }
                if (!planned_) {
                    plan(m->columns, m->rows);
                    planned_ = true;
                    if (mode_ == Carry::Aligned)
                        DFTRACER_UTILS_LOG_DEBUG(
                            "window: whole partitions, because of {}", why_);
                    else
                        DFTRACER_UTILS_LOG_DEBUG(
                            "window: chunks cut inside partitions ({})",
                            mode_ == Carry::Seed ? "seed row" : "context rows");
                    if (mode_ != Carry::Aligned && seq_) {
                        auto sorting = sort_pass(std::move(*m), max_rows);
                        auto sorted = co_await std::move(sorting);
                        if (!sorted) co_return sorted.error();
                        continue;
                    }
                }
                held_bytes_ += spill::columns_bytes(m->columns);
                held_rows_ += m->rows;
                held_.push_back(std::move(*m));
                auto governed = govern();
                if (!governed) co_return governed.error();
            }
            if (held_rows_ == 0) co_return MorselResult(dstd::nullopt);

            const std::size_t ncols = sch_.size();
            const std::size_t wide = ncols + suffix_.size();
            dstd::Vector<Series> cols;
            cols.reserve(wide);
            for (std::size_t c = 0; c < wide; ++c) {
                dstd::Vector<const Series*> parts;
                for (const Morsel& m : held_) parts.push_back(&m.columns[c]);
                auto joined = join_flat(parts);
                if (!joined) co_return joined.error();
                cols.push_back(std::move(*joined));
            }
            held_.clear();
            const std::int64_t n = held_rows_;
            const auto pk = key_columns(cols, part_);
            if (!pk) co_return pk.error();
            KeyRefusal refusal;
            const auto key = [&](std::int64_t i) {
                return row_key(*pk, i, refusal);
            };

            const auto ready = emit_count(cols, n, key, refusal);
            if (!ready) co_return ready.error();
            if (refusal.refused()) co_return refusal.error();
            const std::int64_t emit = *ready;
            const bool pressed = std::exchange(pressed_, false);
            // Rows of this partition that left before cannot be read again.
            if (emit <= 0 && can_spill_ &&
                held_bytes_ >=
                    std::max(pressed ? 0 : chunk_bytes_, LARGE_PARTITION_MIN) &&
                (e_ == 0 || key(0) != last_key_) && key(0) == key(n - 1)) {
                Morsel rows;
                rows.rows = n;
                rows.columns = std::move(cols);
                auto spilling =
                    spill_partition(std::move(rows), key(0), max_rows);
                co_await std::move(spilling).or_fail();
                continue;
            }
            if (emit <= 0) {
                // One partition (or tie group) spans everything held: read as
                // much again before looking for its end, so the rows are
                // concatenated O(log) times and not once per morsel.
                Morsel all;
                all.rows = n;
                all.columns = std::move(cols);
                held_.push_back(std::move(all));
                grow_to_ = held_bytes_ * 2;
                need_more_ = true;
                continue;
            }
            grow_to_ = 0;

            const std::int64_t ctx_n = ctx_rows_;
            const std::int64_t take_n = mode_ == Carry::Aligned ? emit : n;
            dstd::Vector<Series> fcols;
            fcols.reserve(ncols);
            RowVector head;
            for (std::size_t c = 0; c < ncols + aside_.size(); ++c) {
                const Series& from = cols[c < ncols ? c : aside_[c - ncols]];
                Series body = from.share();
                if (take_n < n) {
                    auto first = try_run(*from.handle(), 0, take_n, head);
                    if (!first) co_return first.error();
                    body = std::move(*first);
                }
                if (ctx_n > 0) {
                    const Series* const pair[] = {&ctx_[c], &body};
                    auto joined = join_flat(pair);
                    if (!joined) co_return joined.error();
                    body = std::move(*joined);
                }
                fcols.push_back(std::move(body));
            }
            if (seq_) {
                auto fetching = fetch_figures(emit, key);
                auto fetched = co_await std::move(fetching);
                if (!fetched) co_return fetched.error();
                if (refusal.refused()) co_return refusal.error();
            }
            if (!aside_.empty() && !kernel_args_) {
                auto set = set_aside();
                if (!set) co_return set.error();
            }
            DataFrame frame;
            frame.names = kernel_names_;
            for (const Series& c : fcols) frame.columns.push_back(c.share());
            auto running =
                run_frame_op(op_.get(), kernel_args_ ? *kernel_args_ : *args_,
                             std::move(frame), name_, sch_);
            DataFrame out = co_await std::move(running).or_fail();
            auto results = try_slice({}, out, ctx_n, emit);
            if (!results) co_return results.error();
            DataFrame res = std::move(*results);
            for (SpecState& s : specs_)
                if (s.kind == Kind::Dense)
                    s.ctx_rank = ctx_n > 0
                                     ? out.columns[result_index(s.info)]
                                           .data<std::int64_t>()[ctx_n - 1]
                                     : 0;
            if (!aside_.empty()) {
                const std::size_t at = ncols - (has_rest(sch_) ? 1 : 0);
                const auto drop = [&](auto& list) {
                    const auto first =
                        list.begin() + static_cast<std::ptrdiff_t>(at);
                    list.erase(first, first + static_cast<std::ptrdiff_t>(
                                                  aside_.size()));
                };
                drop(res.names);
                drop(res.columns);
            }
            for (Series& c : res.columns) {
                auto flat = try_materialize(*c.handle());
                if (!flat) co_return flat.error();
                c = std::move(*flat);
            }

            if (mode_ != Carry::Aligned) {
                auto carried = carry(cols, fcols, res, key, refusal, n, emit);
                if (!carried) co_return carried.error();
                if (refusal.refused()) co_return refusal.error();
            }

            held_rows_ = n - emit;
            held_bytes_ = 0;
            if (n > emit) {
                auto tail = take_run(cols, emit, n - emit);
                if (!tail) co_return tail.error();
                Morsel rest;
                rest.rows = n - emit;
                rest.columns = std::move(*tail);
                held_bytes_ = spill::columns_bytes(rest.columns);
                held_.push_back(std::move(rest));
            }
            // The caller holds the rows of the output until it asks for more,
            // so they stay reserved unless another holder waits for them.
            if (mode_ == Carry::Aligned && has_cap(budget_)) {
                if (pressed)
                    gov_.gave_out(held_bytes_, partition_bytes());
                else
                    gov_.settle(partition_bytes());
                output_reserved_ = !pressed;
            }
            out_names_ = dstd::to_strings(res.names);
            co_return morsel_of(name_, res);
        }
    }

    void close() override {
        large_.reset();
        in_.reset();
        figures_reader_.reset();
        figures_.reset();
        body_.reset();
        suffix_spool_.reset();
        stats_.reset();
        specs_ = dstd::Vector<SpecState>();
        figs_queue_ = FigureQueue();
        figs_ = Figures();
        figs_last_ = dstd::Vector<Series>();
        held_ = dstd::Vector<Morsel>();
        ctx_ = dstd::Vector<Series>();
        gov_.spilled(0);
    }

   private:
    enum class Carry { Aligned, Seed, Halo };
    enum class Acc { None, Seed, Fold };
    enum class Kind {
        Kernel,
        Count,
        Rank,
        Dense,
        Percent,
        Cume,
        Ntile,
        Whole,
        Session,
        Frame,
        Pick,
        Last,
        Extreme
    };

    struct SpecState {
        WindowSpecInfo info;
        Acc acc = Acc::None;
        Kind kind = Kind::Kernel;
        int slot = -1;              // the column's slot in PartitionStats
        std::int64_t last_i = 0;
        std::int64_t ctx_rank = 0;  // the kernel's rank of the last context row
        // percent_rank
        std::int64_t rank_pos = 0;
        std::int64_t rank_last = 1;
        // sessionize
        SessionSteps session;
        // frames answered from state
        struct Cell {
            double v = 0.0;
            double ov = 0.0;
            std::uint64_t bits = 0;
            bool present = false;
            bool miss = false;
        };
        steps::SlidingRows<Cell> win;
        std::int64_t win_lo = 0;
        std::int64_t win_hi = -1;
        std::int64_t win_count = 0;
        std::int64_t first_missing = -1;
        steps::FrameSumInt win_isum;
        steps::FrameFold<steps::FrameSum> win_sum;
        steps::FrameFold<steps::Spread> win_spread;
        // A running sum (Acc::Fold): its step and whether it had a value.
        steps::SumI64 run_i;
        steps::SumU64 run_u;
        steps::SumF64 run_f;
        bool run_any = false;
        bool has_best = false;
        std::uint64_t best = 0;
        // first_value and nth_value: the row carried across the cut
        Series pick;
        bool have_pick = false;
        // EXTREME: the best value so far of the partition, and its rows.
        Series ext;
        bool have_ext = false;
        std::int64_t ext_count = 0;
        // A frame to the partition end that reads a column of suffix_pass:
        // its place among the columns of a chunk, and for a min or max the
        // suffix extremes of the rows behind the cut (a null row first).
        std::size_t ext_at = 0;
        Series hist;
        bool have_hist = false;
    };

    // A column suffix_pass adds to the sorted rows, for a frame to the
    // partition end: the answer of `func` over the values from each row on. In
    // a range frame the rows with an order value and those without are apart.
    struct Suffix {
        int value;
        dftu_window_func func;
        bool range;

        bool folds() const {
            return func != DFTU_WINDOW_FRAME_MIN &&
                   func != DFTU_WINDOW_FRAME_MAX;
        }
    };

    static bool is_spread(const WindowSpecInfo& w) {
        return w.func == DFTU_WINDOW_FRAME_VAR ||
               w.func == DFTU_WINDOW_FRAME_STD;
    }
    static bool narrow_int(TypeId t) {
        return t == TypeId::Int8 || t == TypeId::Int16 || t == TypeId::Int32 ||
               t == TypeId::Uint8 || t == TypeId::Uint16 || t == TypeId::Uint32;
    }
    static bool any_int(TypeId t) {
        return narrow_int(t) || t == TypeId::Int64 || t == TypeId::Uint64;
    }

    // The rows [first, first + n) of each column, FLAT and apart from the rest.
    static dstd::Result<dstd::Vector<Series>> take_run(
        dstd::Span<const Series> cols, std::int64_t first, std::int64_t n) {
        DFTRACER_UTILS_TRY(const RowVector rows, run_of_rows(first, n));
        dstd::Vector<Series> out;
        out.reserve(cols.size());
        for (const Series& c : cols) {
            DFTRACER_UTILS_TRY(Series run, try_take_flat(*c.handle(), rows));
            out.push_back(std::move(run));
        }
        return out;
    }

    // What the functions of the spec list ask of a cut.
    struct Needs {
        bool acc = false, halo = false, rank = false, rows = false;
        bool need_stats = false, need_sorted = false, range = false;
        bool tie = false;
        bool order = false;  // reads the order value without a context range
        std::int64_t before = 0, after = 0;
        double rpre = 0.0, rfol = 0.0;
        dstd::Vector<int> acc_cols;
    };

    // The rows or the range of the order value a frame reads around a row.
    static void frame_reach(const WindowSpecInfo& w, Needs& n) {
        if (w.range) {
            n.range = true;
            n.rpre = std::max(n.rpre, w.pre);
            n.rfol = std::max(n.rfol, w.fol);
        } else {
            n.rows = true;
            n.before = std::max(n.before, w.before);
            n.after = std::max(n.after, w.after);
        }
    }

    // A frame this cursor answers from state carried across the cut. Only the
    // rows ahead of a row are read, so the chunk holds those back. A frame
    // from the partition start never drops the rows behind it, so it keeps
    // none.
    static void frame_native(const WindowSpecInfo& w, Needs& n) {
        if (w.range) {
            n.range = true;
            n.rfol = std::max(n.rfol, w.fol);
        } else {
            n.after = std::max(n.after, w.after);
        }
    }

    // Whether one function can stream across a cut, and what it needs. Sets
    // `why_` to the reason it cannot.
    bool classify(SpecState& s, dstd::Span<const Series> cols, Needs& n) {
        const WindowSpecInfo& w = s.info;
        why_ =
            dstd::fmt<"function {} of '{}'">(static_cast<int>(w.func), w.out);
        const TypeId vt = w.value >= 0
                              ? cols[static_cast<std::size_t>(w.value)].type()
                              : TypeId::Unknown;
        NumClass cls = NumClass::Signed;
        const bool numeric = w.value >= 0 && num_class(vt, cls);
        if (w.unbounded) return false;
        switch (w.func) {
            case DFTU_WINDOW_ROW_NUMBER:
            case DFTU_WINDOW_RUNNING_COUNT:
                s.kind = Kind::Count;
                break;
            case DFTU_WINDOW_RANK:
                s.kind = Kind::Rank;
                n.rank = true;
                n.before = std::max<std::int64_t>(n.before, 1);
                break;
            case DFTU_WINDOW_DENSE_RANK:
                s.kind = Kind::Dense;
                n.rank = true;
                n.before = std::max<std::int64_t>(n.before, 1);
                break;
            case DFTU_WINDOW_PERCENT_RANK:
                s.kind = Kind::Percent;
                n.need_stats = true;
                n.tie = true;
                break;
            case DFTU_WINDOW_CUME_DIST:
                s.kind = Kind::Cume;
                n.need_stats = true;
                n.tie = true;
                tie_cut_ = true;
                break;
            case DFTU_WINDOW_NTILE:
                s.kind = Kind::Ntile;
                n.need_stats = true;
                break;
            case DFTU_WINDOW_SESSIONIZE: {
                NumClass tc = NumClass::Signed;
                if (!num_class(cols[static_cast<std::size_t>(w.time)].type(),
                               tc))
                    return false;
                if (w.end >= 0 &&
                    !num_class(cols[static_cast<std::size_t>(w.end)].type(),
                               tc))
                    return false;
                s.kind = Kind::Session;
                break;
            }
            case DFTU_WINDOW_RUNNING_SUM:
                // A row of the sum cannot seed the next chunk: a sum past its
                // type is null.
                if (!any_int(vt) && vt != TypeId::Float64) return false;
                s.acc = Acc::Fold;
                n.acc = true;
                n.acc_cols.push_back(w.value);
                break;
            case DFTU_WINDOW_RUNNING_PROD:
                if (vt != TypeId::Float64 && vt != TypeId::Int64 &&
                    vt != TypeId::Uint64)
                    return false;
                s.acc = Acc::Seed;
                n.acc = true;
                n.acc_cols.push_back(w.value);
                break;
            case DFTU_WINDOW_RUNNING_MIN:
            case DFTU_WINDOW_RUNNING_MAX:
            case DFTU_WINDOW_FILL_FORWARD:
                s.acc = Acc::Seed;
                n.acc = true;
                n.acc_cols.push_back(w.value);
                break;
            case DFTU_WINDOW_LAG:
            case DFTU_WINDOW_LEAD:
            case DFTU_WINDOW_DELTA:
            case DFTU_WINDOW_RATE:
                n.halo = true;
                n.rows = true;
                n.before = std::max(n.before, w.before);
                n.after = std::max(n.after, w.after);
                break;
            case DFTU_WINDOW_FRAME_COUNT:
            case DFTU_WINDOW_FRAME_MIN:
            case DFTU_WINDOW_FRAME_MAX:
            case DFTU_WINDOW_FRAME_SUM:
            case DFTU_WINDOW_FRAME_MEAN: {
                const bool is_count = w.func == DFTU_WINDOW_FRAME_COUNT;
                const bool is_sum = w.func == DFTU_WINDOW_FRAME_SUM;
                const bool is_mean = w.func == DFTU_WINDOW_FRAME_MEAN;
                const bool folds =
                    (is_mean || is_sum) && numeric && cls == NumClass::Float;
                if (w.to_end) {
                    if (!is_count && !is_sum && !is_mean) {
                        // The best of the rows still ahead of the frame's
                        // first row: the sorted spool read backwards gives it
                        // for every row (suffix_pass).
                        if (w.range || w.value < 0 ||
                            !ColumnReader::supports(vt) || !stats_ ||
                            !stats_->sorted)
                            return false;
                    } else if (!is_count && !numeric) {
                        return false;
                    } else if (folds) {
                        if (!stats_ || !stats_->sorted) return false;
                        n.need_sorted = true;
                    }
                    if (!is_count && !is_sum && !is_mean) n.need_sorted = true;
                    if (w.range) n.order = true;
                    n.need_stats = true;
                    s.kind = Kind::Frame;
                    break;
                }
                if (w.whole) {
                    if (folds) {
                        if (!stats_ || !stats_->sorted) return false;
                        n.need_sorted = true;
                    } else if (!is_count &&
                               (!numeric || cls == NumClass::Float)) {
                        return false;
                    }
                    s.kind = Kind::Whole;
                    n.need_stats = true;
                    break;
                }
                const bool is_total = is_sum || is_mean;
                if (folds) {
                } else if (w.start) {
                    if (is_total ? !any_int(vt) : (!is_count && !numeric)) {
                        // A text min or max up to the row, or to a few rows
                        // after it, carries its best value across the cut.
                        if (is_total || w.range || w.value < 0 ||
                            !ColumnReader::supports(vt))
                            return false;
                        n.after = std::max(n.after, w.after);
                        s.kind = Kind::Extreme;
                        break;
                    }
                } else {
                    if (is_total && !any_int(vt)) return false;
                    n.halo = true;
                    frame_reach(w, n);
                    break;
                }
                frame_native(w, n);
                s.kind = Kind::Frame;
                break;
            }
            case DFTU_WINDOW_FRAME_VAR:
            case DFTU_WINDOW_FRAME_STD:
                if (!numeric) return false;
                s.kind = w.whole ? Kind::Whole : Kind::Frame;
                if (!w.whole && !w.to_end) {
                    frame_native(w, n);
                    break;
                }
                if (!stats_ || !stats_->sorted) return false;
                n.need_stats = true;
                n.need_sorted = true;
                break;
            case DFTU_WINDOW_FRAME_QUANTILE:
            case DFTU_WINDOW_FRAME_COUNT_DISTINCT:
            case DFTU_WINDOW_FRAME_ARG_MAX:
            case DFTU_WINDOW_FRAME_ARG_MIN:
            case DFTU_WINDOW_FRAME_COLLECT:
                if (w.whole || w.start || w.to_end) return false;
                n.halo = true;
                frame_reach(w, n);
                break;
            case DFTU_WINDOW_FIRST_VALUE:
            case DFTU_WINDOW_NTH_VALUE:
                if (w.value < 0) return false;
                s.kind = Kind::Pick;
                if (w.func == DFTU_WINDOW_NTH_VALUE && w.nth > 1)
                    n.after = std::max(n.after, w.nth - 1);
                break;
            case DFTU_WINDOW_LAST_VALUE:
                if (w.value < 0) return false;
                s.kind = Kind::Last;
                n.need_sorted = true;
                break;
            default:
                return false;
        }
        return true;
    }

    // Moves the held rows, all of the partition `part_key`, and the rest of
    // that partition to disk and answers it from there. The rows read past
    // its end stay held.
    coro::CoroTask<dstd::Result<void>> spill_partition(Morsel rows,
                                                       dstd::String part_key,
                                                       std::int64_t max_rows) {
        const auto own = static_cast<std::ptrdiff_t>(sch_.size());
        dstd::Vector<WindowSpecInfo> infos;
        for (const SpecState& s : specs_) infos.push_back(s.info);
        auto large = make_in_pool(gov_.run(), [&] {
            return make_spilled_partition(sch_, order_, std::move(infos), name_,
                                          op_, args_, budget_);
        });
        rows.columns.erase(rows.columns.begin() + own, rows.columns.end());
        auto added = large->add(rows);
        if (!added) co_return added;
        rows = Morsel{};
        held_rows_ = 0;
        held_bytes_ = 0;
        gov_.spilled(0);
        while (!eof_ && held_rows_ == 0) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) {
                end_input();
                break;
            }
            const auto pk = key_columns(m->columns, part_);
            if (!pk) co_return pk.error();
            KeyRefusal refusal;
            std::int64_t same = 0, other = m->rows;
            while (same < other) {
                const std::int64_t mid = same + (other - same) / 2;
                if (row_key(*pk, mid, refusal) == part_key)
                    same = mid + 1;
                else
                    other = mid;
            }
            if (refusal.refused()) co_return refusal.error();
            if (same < m->rows) {
                auto rest = try_slice_morsel(*m, same, m->rows - same);
                if (!rest) co_return rest.error();
                held_rows_ = rest->rows;
                held_bytes_ = spill::columns_bytes(rest->columns);
                held_.push_back(std::move(*rest));
            }
            if (same == 0) continue;
            auto mine = try_slice_morsel(*m, 0, same);
            if (!mine) co_return mine.error();
            mine->columns.erase(mine->columns.begin() + own,
                                mine->columns.end());
            added = large->add(*mine);
            if (!added) co_return added;
        }
        if (seq_) {
            auto reading = read_figures(1);
            co_await std::move(reading).or_fail();
            // The partition answers for itself.
            Figures unread = stats_->no_figures();
            dstd::Vector<dstd::Vector<Series>> none;
            auto popped = figs_queue_.pop(1, unread, none);
            if (!popped) co_return popped;
        }
        ctx_.clear();
        ctx_rows_ = 0;
        e_ = 0;
        grow_to_ = 0;
        auto answering = large->answer();
        co_await std::move(answering).or_fail();
        out_names_ = large->out_names();
        large_ = std::move(large);
        co_return dstd::Result<void>{};
    }

    // Whether the rows a chunk keeps around a cut, and what the frames keep of
    // theirs, would fill a chunk.
    bool keeps_too_much(const Needs& n, dstd::Span<const Series> cols,
                        std::int64_t rows) const {
        const double row = static_cast<double>(spill::columns_bytes(cols)) /
                           static_cast<double>(std::max<std::int64_t>(rows, 1));
        double kept =
            (static_cast<double>(n.before) + static_cast<double>(n.after)) *
            row;
        for (const SpecState& s : specs_) {
            const WindowSpecInfo& w = s.info;
            if (s.kind != Kind::Frame || w.start) continue;
            std::size_t cell = sizeof(SpecState::Cell);
            if (!w.to_end)
                cell += is_spread(w) ? sizeof(steps::Spread)
                                     : sizeof(steps::FrameSum);
            kept += (static_cast<double>(w.before) +
                     static_cast<double>(w.after) + 1.0) *
                    static_cast<double>(cell);
            // An extreme to the partition end keeps the values themselves.
            if (w.to_end && w.value >= 0)
                kept += (static_cast<double>(w.before) + 1.0) *
                        static_cast<double>(spill::columns_bytes(
                            {&cols[static_cast<std::size_t>(w.value)], 1})) /
                        static_cast<double>(std::max<std::int64_t>(rows, 1));
        }
        return kept >
               static_cast<double>(std::max(chunk_bytes_, LARGE_PARTITION_MIN));
    }

    // Chooses how a cut may fall from the functions and the column types, of
    // which `cols` holds the first `rows` rows.
    void plan(dstd::Span<const Series> cols, std::int64_t rows) {
        mode_ = Carry::Aligned;
        Needs n;
        for (SpecState& s : specs_)
            if (!classify(s, cols, n)) return;
        why_ = "running functions mixed with ranks or look-around";
        if (n.acc && (n.halo || n.rank)) return;
        why_ = "rank with a look-around of more than one row";
        if (n.rank && n.before > 1) return;
        why_ = "a range frame needs one numeric order column";
        if (n.range || n.order) {
            if (order_.size() != 1) return;
            NumClass oc = NumClass::Signed;
            if (!num_class(cols[order_.front()].type(), oc)) return;
        }
        why_ = "figures for a whole-partition function are missing";
        if ((n.need_stats || n.need_sorted) && !stats_) return;
        why_ = "two running functions read one column";
        std::sort(n.acc_cols.begin(), n.acc_cols.end());
        if (std::adjacent_find(n.acc_cols.begin(), n.acc_cols.end()) !=
            n.acc_cols.end())
            return;
        why_ = "a whole-partition function without figures";
        for (SpecState& s : specs_) {
            const auto value = static_cast<std::size_t>(s.info.value);
            if (s.kind == Kind::Whole ||
                (s.kind == Kind::Frame && s.info.to_end))
                s.slot = stats_->slot_of(value);
            else if (s.kind == Kind::Last)
                s.slot = stats_->last_slot_of(value);
            else
                continue;
            // A row count to the partition end reads the partition's rows.
            if (s.slot < 0 && !(s.info.to_end && s.info.value < 0)) return;
        }
        // How many rows a range holds is known only once they are read, when
        // the rows before them are gone. So a partition larger than a chunk
        // goes to disk whole.
        why_ = "a frame by order value within a budget";
        if (can_spill_ && (n.range || n.order)) return;
        why_ = "a look-around as large as a chunk";
        if (can_spill_ && keeps_too_much(n, cols, rows)) return;
        seq_ = n.need_sorted ||
               (n.need_stats && (stats_->overflow || stats_->sorted));
        for (SpecState& s : specs_) {
            const WindowSpecInfo& w = s.info;
            if (s.kind != Kind::Frame || !w.to_end) continue;
            NumClass cls = NumClass::Signed;
            if (w.func == DFTU_WINDOW_FRAME_COUNT ||
                ((w.func == DFTU_WINDOW_FRAME_SUM ||
                  w.func == DFTU_WINDOW_FRAME_MEAN) &&
                 num_class(cols[static_cast<std::size_t>(w.value)].type(),
                           cls) &&
                 cls != NumClass::Float))
                continue;
            s.ext_at = sch_.size() + suffix_.size();
            suffix_.push_back({w.value, w.func, w.range});
        }
        for (const int c : n.acc_cols) {
            const auto at = static_cast<std::size_t>(c);
            if (std::find(part_.begin(), part_.end(), at) != part_.end() ||
                std::find(order_.begin(), order_.end(), at) != order_.end())
                aside_.push_back(at);
        }
        mode_ = n.acc ? Carry::Seed : Carry::Halo;
        before_ = n.before;
        after_ = n.after;
        range_ = n.range;
        rpre_ = n.rpre;
        rfol_ = n.rfol;
        need_tie_ = n.tie;
    }

    // Gives the kernel a second copy of each column of `aside_` and points the
    // running function over it there. The seed row then keeps the keys of the
    // row before the cut, so it still sorts before the rows after it. A
    // partition on disk has no such copy and takes `args_`.
    dstd::Result<void> set_aside() {
        dstd::Vector<dstd::Vector<const char*>> cstrs;
        dstd::Vector<dstd::Vector<dftu_window_spec>> wins;
        dstd::Vector<dstd::Vector<dftu_group_agg>> aggs;
        OpArgs args(args_->bind(cstrs, wins, aggs));
        dstd::Vector<dstd::String> names;
        for (const std::size_t c : aside_) {
            dstd::String name = sch_[c];
            do name += " so far";
            while (column_index_of(sch_, name) >= 0 ||
                   column_index_of(names, name) >= 0);
            names.push_back(std::move(name));
        }
        dstd::Vector<dftu_window_spec>& specs = wins[3];
        for (std::size_t k = 0; k < specs_.size(); ++k) {
            const auto at =
                std::find(aside_.begin(), aside_.end(),
                          static_cast<std::size_t>(specs_[k].info.value));
            if (specs_[k].acc != Acc::None && at != aside_.end())
                specs[k].value =
                    names[static_cast<std::size_t>(at - aside_.begin())]
                        .c_str();
        }
        args.winlist(3, specs);
        auto owned = OwnedFrameOpArgs::make(*op_.get(), args, {});
        if (!owned) return owned.error();
        kernel_args_ = std::move(*owned);
        for (const dstd::String& name : names)
            kernel_names_.push_back(dstd::SharedString{name});
        return {};
    }

    // Reads the rest of the sorted stream into a spool, tallying the figures
    // of each partition in sorted order into a second spool, and then reads
    // both back in step. `first` is the morsel already read.
    coro::CoroTask<dstd::Result<void>> sort_pass(Morsel first,
                                                 std::int64_t max_rows) {
        body_ = dstd::make_unique<spill::Spool>(budget_ / share::SPOOL);
        figures_ = dstd::make_unique<spill::Spool>(budget_ / share::SMALL);
        const PartitionStats& st = *stats_;
        const std::size_t nl = st.last_cols.size();
        // The partitions that end in a morsel, then the one still open.
        Figures figs = st.no_figures();
        dstd::String cur_key;
        dstd::Vector<Series> prev_last(nl);  // the last row before the morsel
        RowVector ends;  // of those that end, 0 for prev_last
        dstd::Optional<Morsel> m = std::move(first);
        while (m) {
            if (m->rows > 0) {
                const auto pk = key_columns(m->columns, st.part_cols);
                if (!pk) co_return pk.error();
                const auto cells = st.cells_of(*m);
                if (!cells) co_return cells.error();
                KeyRefusal refusal;
                ends.clear();
                for (std::int64_t r = 0; r < m->rows; ++r) {
                    dstd::String key = row_key(*pk, r, refusal);
                    if (figs.size() == 0 || key != cur_key) {
                        if (figs.size() > 0) {
                            auto ended = ends.try_push_back(r);
                            if (!ended) co_return ended;
                        }
                        auto opened = figs.add();
                        if (!opened) co_return opened;
                        cur_key = std::move(key);
                    }
                    st.tally(figs, figs.size() - 1, *cells, *m, r, true);
                }
                if (refusal.refused()) co_return refusal.error();
                dstd::Vector<Series> last(nl);
                for (std::size_t j = 0; j < nl; ++j) {
                    const Series& col = m->columns[st.last_cols[j]];
                    if (!ends.empty()) {
                        auto none = prev_last[j].valid() ? prev_last[j].share()
                                                         : one_row(col, -1);
                        if (!none) co_return none.error();
                        auto rows = take_after(*none, col, ends);
                        if (!rows) co_return rows.error();
                        last[j] = std::move(*rows);
                    }
                    auto end = one_row(col, m->rows - 1);
                    if (!end) co_return end.error();
                    prev_last[j] = std::move(*end);
                }
                if (!ends.empty()) {
                    auto written = write_figures(
                        figs, static_cast<std::int64_t>(ends.size()),
                        std::move(last), *figures_);
                    if (!written) co_return written;
                    figs.keep_last();
                }
                auto added = body_->add(std::move(m->columns), m->rows);
                if (!added) co_return added;
                auto governed = govern();
                if (!governed) co_return governed;
            }
            auto task = in_->next(max_rows);
            m = co_await std::move(task).or_fail();
        }
        gov_.settle();
        if (figs.size() > 0) {
            auto written =
                write_figures(figs, 1, std::move(prev_last), *figures_);
            if (!written) co_return written;
        }
        if (suffix_.empty()) {
            auto reader = body_->reader();
            if (!reader) co_return reader.error();
            in_ = std::move(*reader);
        } else {
            auto suffixing = suffix_pass(max_rows);
            auto suffixed = co_await std::move(suffixing);
            if (!suffixed) co_return suffixed;
            gov_.settle();
            auto body_reader = body_->reader();
            if (!body_reader) co_return body_reader.error();
            auto back_reader = suffix_spool_->reverse_reader();
            if (!back_reader) co_return back_reader.error();
            in_ = dstd::make_unique<AppendCursor>(std::move(*body_reader),
                                                  std::move(*back_reader));
        }
        auto figures_read = figures_->reader();
        if (!figures_read) co_return figures_read.error();
        figures_reader_ = std::move(*figures_read);
        co_return dstd::Result<void>{};
    }

    template <class Sum>
    static double sum_answer(dftu_window_func func, const Sum& s,
                             std::int64_t count) {
        return func == DFTU_WINDOW_FRAME_MEAN ? s.mean(count) : s.total();
    }
    static double spread_answer(dftu_window_func func, const steps::Spread& s) {
        return func == DFTU_WINDOW_FRAME_STD ? std::sqrt(s.variance())
                                             : s.variance();
    }

    // Adds the first `n` partitions of `figs` to `to`, with the columns that
    // hold the last row of each.
    static dstd::Result<void> write_figures(const Figures& figs, std::int64_t n,
                                            dstd::Vector<Series> last,
                                            spill::Spool& to) {
        DFTRACER_UTILS_TRY(auto cols, figs.pack(n));
        for (Series& l : last) cols.push_back(std::move(l));
        return to.add(std::move(cols), n);
    }

    // The columns of `suffix_`, from the sorted rows read backwards: for each
    // row, what the rows from it to the end of its partition give. They are
    // written in the morsels of the rows, last first, and read back from the
    // end, so they arrive with the rows. For a min or max, the best value
    // among the present rows from the row on, an equal value that comes later
    // winning as in the window kernel; for a sum, a mean or a variance, the
    // state that steps::FrameFold keeps of those rows, as the answer.
    coro::CoroTask<dstd::Result<void>> suffix_pass(std::int64_t max_rows) {
        struct Back {
            Series best;  // one row: the best of the rows after
            bool have = false;
            steps::FrameSum sum;
            steps::Spread spread;
            std::int64_t count = 0;
        };
        struct Work {
            NumCells cells;
            NumClass cls = NumClass::Signed;
            dstd::Optional<ColumnReader> view;
            dstd::Optional<ColumnReader> carried_view;
            Series carried;
            RowVector out;
            BufferView answer;
            double* answers = nullptr;  // in `answer`
            std::int64_t best = -1;     // the row of the best, -1 the carried
        };
        suffix_spool_ = dstd::make_unique<spill::Spool>(budget_ / share::SPOOL);
        dstd::Vector<Back> back(suffix_.size());
        auto rev_opened = body_->reverse_reader(spill::Spool::Reverse::Pieces);
        if (!rev_opened) co_return rev_opened.error();
        auto rev = std::move(*rev_opened);
        dstd::String cur_key;
        bool open = false;
        bool after_missing = false;  // the row after has no order value
        const bool by_order =
            std::any_of(suffix_.begin(), suffix_.end(),
                        [](const Suffix& x) { return x.range; });
        for (;;) {
            auto task = rev->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const auto pk = key_columns(m->columns, part_);
            if (!pk) co_return pk.error();
            KeyRefusal refusal;
            const auto rows = static_cast<std::size_t>(m->rows);
            dstd::Vector<Work> work(suffix_.size());
            for (std::size_t j = 0; j < suffix_.size(); ++j) {
                const Series& col =
                    m->columns[static_cast<std::size_t>(suffix_[j].value)];
                Work& wk = work[j];
                if (suffix_[j].folds()) {
                    auto made = try_make_buffer(rows * sizeof(double));
                    if (!made) co_return made.error();
                    wk.answer = std::move(*made);
                    wk.answers = reinterpret_cast<double*>(writable(wk.answer));
                    std::fill_n(wk.answers, rows, 0.0);
                    num_class(col.type(), wk.cls);
                    auto read = read_cells(col);
                    if (!read) co_return read.error();
                    wk.cells = std::move(*read);
                } else {
                    auto made = wk.out.try_assign(rows, -1);
                    if (!made) co_return made;
                    wk.view.emplace(col);
                    auto best =
                        back[j].have ? back[j].best.share() : one_row(col, -1);
                    if (!best) co_return best.error();
                    wk.carried = std::move(*best);
                    wk.carried_view.emplace(wk.carried);
                }
            }
            dstd::RawBuffer<double> ov;
            dstd::RawBuffer<char> miss;
            if (by_order) {
                auto ordered =
                    order_values(m->columns[order_.front()], ov, miss);
                if (!ordered) co_return ordered;
            }
            for (std::int64_t i = m->rows - 1; i >= 0; --i) {
                dstd::String key = row_key(*pk, i, refusal);
                if (by_order) {
                    const bool missing = miss[static_cast<std::size_t>(i)] != 0;
                    if (std::exchange(after_missing, missing) && !missing)
                        for (std::size_t j = 0; j < suffix_.size(); ++j)
                            if (suffix_[j].range) back[j] = Back{};
                }
                if (!open || key != cur_key) {
                    for (Back& b : back) b = Back{};
                    for (Work& wk : work) wk.best = -1;
                    cur_key = std::move(key);
                    open = true;
                }
                const auto z = static_cast<std::size_t>(i);
                for (std::size_t j = 0; j < suffix_.size(); ++j) {
                    Back& b = back[j];
                    Work& wk = work[j];
                    if (suffix_[j].folds()) {
                        const bool ok = wk.cells.ok[z] != 0;
                        const double x =
                            ok ? cell_double(wk.cls, wk.cells.bits[z]) : 0.0;
                        b.count += ok;
                        switch (suffix_[j].func) {
                            case DFTU_WINDOW_FRAME_VAR:
                            case DFTU_WINDOW_FRAME_STD:
                                if (ok) b.spread.add(x);
                                if (b.count > 1)
                                    wk.answers[z] = spread_answer(
                                        suffix_[j].func, b.spread);
                                break;
                            default:
                                if (ok) b.sum.add(x);
                                if (b.count > 0)
                                    wk.answers[z] = sum_answer(suffix_[j].func,
                                                               b.sum, b.count);
                                break;
                        }
                        continue;
                    }
                    const Series& col =
                        m->columns[static_cast<std::size_t>(suffix_[j].value)];
                    if (!col.is_null(i)) {
                        const bool here = wk.best >= 0;
                        if (!b.have ||
                            steps::beats(
                                *wk.view, i, here ? *wk.view : *wk.carried_view,
                                here ? wk.best : 0,
                                suffix_[j].func == DFTU_WINDOW_FRAME_MIN)) {
                            wk.best = i;
                            b.have = true;
                        }
                    }
                    if (b.have) wk.out[z] = wk.best >= 0 ? 1 + wk.best : 0;
                }
            }
            if (refusal.refused()) co_return refusal.error();
            dstd::Vector<Series> cols;
            for (std::size_t j = 0; j < suffix_.size(); ++j) {
                const Series& col =
                    m->columns[static_cast<std::size_t>(suffix_[j].value)];
                Work& wk = work[j];
                if (suffix_[j].folds()) {
                    cols.push_back(flat_over(TypeId::Float64,
                                             std::move(wk.answer), m->rows));
                    continue;
                }
                auto best = take_after(wk.carried, col, wk.out);
                if (!best) co_return best.error();
                cols.push_back(std::move(*best));
                if (wk.best >= 0) {
                    auto row = one_row(col, wk.best);
                    if (!row) co_return row.error();
                    back[j].best = std::move(*row);
                }
            }
            auto added = suffix_spool_->add(std::move(cols), m->rows);
            if (!added) co_return added;
            auto governed = govern();
            if (!governed) co_return governed;
        }
        co_return dstd::Result<void>{};
    }

    std::uint64_t held_and_spooled_bytes() const noexcept {
        return held_bytes_ + carried_bytes() +
               (body_ ? body_->memory_bytes() : 0) +
               (suffix_spool_ ? suffix_spool_->memory_bytes() : 0);
    }
    // What the frames keep of the rows that left, and the context rows.
    std::uint64_t carried_bytes() const noexcept {
        std::uint64_t bytes = spill::columns_bytes(ctx_);
        for (const SpecState& s : specs_) {
            bytes += s.win.bytes() + s.win_sum.bytes() + s.win_spread.bytes();
            if (s.have_hist) bytes += spill::columns_bytes({&s.hist, 1});
        }
        return bytes;
    }
    // Every row is read, so what gave them goes. The held rows leave with the
    // output, so none is on offer.
    void end_input() {
        eof_ = true;
        in_.reset();
        body_.reset();
        suffix_spool_.reset();
        gov_.spilled(held_and_spooled_bytes(), 0);
    }

    // The held rows of a partition large enough for SpilledPartition.
    std::uint64_t partition_bytes() const noexcept {
        return can_spill_ && mode_ == Carry::Aligned &&
                       held_bytes_ >= LARGE_PARTITION_MIN
                   ? held_bytes_
                   : 0;
    }
    std::uint64_t spillable_bytes() const noexcept {
        return partition_bytes() + (body_ ? body_->spillable_bytes() : 0) +
               (suffix_spool_ ? suffix_spool_->spillable_bytes() : 0);
    }

    // The rows held for a chunk that cuts partitions cannot leave before the
    // kernel runs. The spools of a sequential pass can, when the governor asks,
    // and so can the rows of a partition that SpilledPartition can answer.
    dstd::Result<void> govern() {
        if (!has_cap(budget_)) return {};
        if (gov_.check(held_and_spooled_bytes(), spillable_bytes()) == 0)
            return {};
        // These rows leave in next(), which answers the governor then.
        pressed_ = partition_bytes() > 0;
        if (pressed_) return {};
        if (body_) {
            auto spilled = body_->spill();
            if (!spilled) return spilled.error();
        }
        if (suffix_spool_) {
            auto spilled = suffix_spool_->spill();
            if (!spilled) return spilled.error();
        }
        gov_.spilled(held_and_spooled_bytes(), spillable_bytes());
        return {};
    }

    // Reads the figures of the partitions that start among the first `emit`
    // rows of the held chunk.
    template <class Key>
    coro::CoroTask<dstd::Result<void>> fetch_figures(std::int64_t emit,
                                                     const Key& key) {
        std::int64_t starts = e_ > 0 && key(0) == last_key_ ? 0 : 1;
        dstd::String prev = key(0);
        for (std::int64_t r = 1; r < emit; ++r) {
            dstd::String k = key(r);
            if (k != prev) {
                ++starts;
                prev = std::move(k);
            }
        }
        auto reading = read_figures(starts);
        co_await std::move(reading).or_fail();
        figs_need_ = starts;
        co_return dstd::Result<void>{};
    }

    // Reads until the figures of the next `n` partitions are held.
    coro::CoroTask<dstd::Result<void>> read_figures(std::int64_t n) {
        while (figs_queue_.size() < n) {
            auto task = figures_reader_->next(1 << 20);
            auto m = co_await std::move(task).or_fail();
            if (!m) co_return missing_figures();
            figs_queue_.push(std::move(*m));
        }
        co_return dstd::Result<void>{};
    }

    // The rows of the held chunk that can leave now.
    template <class Key>
    dstd::Result<std::int64_t> emit_count(dstd::Span<const Series> cols,
                                          std::int64_t n, const Key& key,
                                          KeyRefusal& refusal) {
        if (mode_ == Carry::Aligned) {
            if (eof_) return n;
            const dstd::String last = key(n - 1);
            std::int64_t emit = n - 1;
            while (emit > 0 && key(emit - 1) == last) --emit;
            return emit;
        }
        if (eof_) return n;
        std::int64_t emit = n - after_;
        if (range_) {
            dstd::RawBuffer<double> ov;
            dstd::RawBuffer<char> miss;
            DFTRACER_UTILS_TRY_VOID(
                order_values(cols[order_.front()], ov, miss));
            const dstd::String last = key(n - 1);
            std::int64_t i = n - 1;
            while (i > 0 && key(i - 1) == last) --i;
            std::int64_t done = i;
            const bool last_missing =
                miss[static_cast<std::size_t>(n - 1)] != 0;
            while (done < n && !miss[static_cast<std::size_t>(done)] &&
                   (last_missing || ov[static_cast<std::size_t>(done)] + rfol_ <
                                        ov[static_cast<std::size_t>(n - 1)]))
                ++done;
            emit = std::min(emit, done);
        }
        if (tie_cut_) {
            DFTRACER_UTILS_TRY(auto tk, key_columns(cols, part_));
            DFTRACER_UTILS_TRY(auto ordered, key_columns(cols, order_));
            for (Series& c : ordered) tk.push_back(std::move(c));
            const dstd::String last = row_key(tk, n - 1, refusal);
            std::int64_t t = n - 1;
            while (t > 0 && row_key(tk, t - 1, refusal) == last) --t;
            emit = std::min(emit, t);
        }
        return emit;
    }

    // The result `col` of type T with `fn` over its first `run` cells.
    template <class T, class Fn>
    static dstd::Result<void> patch(Series& col, std::int64_t run, Fn fn) {
        const std::int64_t n = col.length();
        DFTRACER_UTILS_TRY(
            BufferView data,
            try_copy_buffer(col.data<T>(),
                            static_cast<std::size_t>(n) * sizeof(T)));
        T* const v = reinterpret_cast<T*>(writable(data));
        for (std::int64_t i = 0; i < run; ++i) v[i] = fn(v[i]);
        col = flat_over(col.type(), std::move(data), n);
        return {};
    }

    // The place of the result of `w` among the columns the kernel gave. By
    // position: an input column or another result can have its name.
    std::size_t result_index(const WindowSpecInfo& w) const {
        return sch_.size() - (has_rest(sch_) ? 1 : 0) + w.result;
    }
    // The column of a native result, with the type the kernel gives it.
    void put(DataFrame& res, const WindowSpecInfo& w, Series col) const {
        res.columns[result_index(w)] = std::move(col);
    }
    dstd::Result<void> put(DataFrame& res, const WindowSpecInfo& w,
                           const NumCells& cells, NumClass cls,
                           TypeId type) const {
        DFTRACER_UTILS_TRY(Series col, make_numeric(cells, cls, type));
        put(res, w, std::move(col));
        return {};
    }

    // The functions this cursor answers itself, over the emitted rows of the
    // chunk. `cols` holds all `n` rows held (the ones after `emit` are only
    // read ahead), `continuing` says the first row continues the partition
    // emitted before.
    // Per-row facts of one chunk that the native functions read.
    struct RowInfo {
        dstd::RawBuffer<char> new_part, tie_prev;
        RowVector pos, group_end, run_last;
        const Figures* figs = nullptr;
        RowVector part_of;  // the number of the partition in `figs`
        dstd::RawBuffer<double> ov;
        dstd::RawBuffer<char> miss;

        const Figures::Rows& rows(std::size_t r) const {
            return figs->rows(static_cast<std::size_t>(part_of[r]));
        }
        const ColumnFigures& col(std::size_t r, int slot) const {
            return figs->col(static_cast<std::size_t>(part_of[r]),
                             static_cast<std::size_t>(slot));
        }
    };

    dstd::Result<void> native_ntile(SpecState& s, DataFrame& res,
                                    std::size_t ue, const RowInfo& row) {
        const WindowSpecInfo& w = s.info;
        DFTRACER_UTILS_TRY(NumCells out, NumCells::try_make(ue));
        for (std::size_t r = 0; r < ue; ++r) {
            if (w.buckets <= 0)
                out.ok[r] = 0;
            else
                out.bits[r] = static_cast<std::uint64_t>(
                    ntile_of(row.pos[r] - 1, row.rows(r).all, w.buckets));
        }
        return put(res, w, out, NumClass::Signed, TypeId::Int64);
    }

    dstd::Result<void> native_distribution(SpecState& s, DataFrame& res,
                                           std::size_t ue, const RowInfo& row) {
        const WindowSpecInfo& w = s.info;
        DFTRACER_UTILS_TRY(NumCells cells, NumCells::try_make(ue));
        for (std::size_t r = 0; r < ue; ++r) {
            const std::int64_t sz = row.rows(r).all;
            double out = 0.0;
            if (s.kind == Kind::Percent) {
                if (row.new_part[r] || !row.tie_prev[r]) {
                    s.rank_pos = row.pos[r];
                    s.rank_last = row.pos[r];
                }
                out = sz > 1 ? static_cast<double>(s.rank_last - 1) /
                                   static_cast<double>(sz - 1)
                             : 0.0;
            } else {
                out = static_cast<double>(row.group_end[r]) /
                      static_cast<double>(sz);
            }
            cells.bits[r] = dstd::double_bits(out);
        }
        return put(res, w, cells, NumClass::Float, TypeId::Float64);
    }

    dstd::Result<void> native_whole(SpecState& s, dstd::Span<const Series> cols,
                                    DataFrame& res, std::size_t ue,
                                    const RowInfo& row) {
        const WindowSpecInfo& w = s.info;
        const TypeId vt = cols[static_cast<std::size_t>(w.value)].type();
        NumClass cls = NumClass::Signed;
        const bool numeric = num_class(vt, cls);
        DFTRACER_UTILS_TRY(NumCells out, NumCells::try_make(ue));
        auto& [bits, okv] = out;
        TypeId out_type = TypeId::Int64;
        NumClass out_cls = NumClass::Signed;
        const bool is_mean = w.func == DFTU_WINDOW_FRAME_MEAN;
        if (is_spread(w)) {
            for (std::size_t r = 0; r < ue; ++r) {
                const steps::Spread& all = row.col(r, s.slot).spread;
                if (all.n < 2 || all.n < w.min_count) {
                    okv[r] = 0;
                    continue;
                }
                bits[r] = dstd::double_bits(spread_answer(w.func, all));
            }
            return put(res, w, out, NumClass::Float, TypeId::Float64);
        }
        const bool as_double = is_mean || (w.func == DFTU_WINDOW_FRAME_SUM &&
                                           cls == NumClass::Float);
        for (std::size_t r = 0; r < ue; ++r) {
            const ColumnFigures& c = row.col(r, s.slot);
            if (w.func == DFTU_WINDOW_FRAME_COUNT) {
                bits[r] = static_cast<std::uint64_t>(c.nonnull);
                continue;
            }
            if (c.nonnull == 0 || c.nonnull < w.min_count) {
                okv[r] = 0;
                continue;
            }
            if (as_double) {
                bits[r] = dstd::double_bits(
                    cls == NumClass::Float
                        ? sum_answer(w.func, c.fsum, c.nonnull)
                        : rounded_mean(c.sum.sum,
                                       static_cast<std::uint64_t>(c.nonnull)));
            } else if (w.func == DFTU_WINDOW_FRAME_SUM) {
                okv[r] = cls == NumClass::Unsigned ? c.sum.fits_u64()
                                                   : c.sum.fits_i64();
                bits[r] = cls == NumClass::Unsigned
                              ? c.sum.u64()
                              : static_cast<std::uint64_t>(c.sum.i64());
            } else {
                const steps::Extreme& e =
                    w.func == DFTU_WINDOW_FRAME_MIN ? c.min : c.max;
                bits[r] = cls == NumClass::Unsigned
                              ? e.value.u
                              : static_cast<std::uint64_t>(e.value.i);
            }
        }
        if (as_double) {
            out_cls = NumClass::Float;
            out_type = TypeId::Float64;
        } else if (w.func == DFTU_WINDOW_FRAME_SUM) {
            out_cls = cls;
            out_type =
                cls == NumClass::Unsigned ? TypeId::Uint64 : TypeId::Int64;
        } else if (w.func != DFTU_WINDOW_FRAME_COUNT && numeric) {
            out_cls = cls;
            out_type = vt;
        }
        return put(res, w, out, out_cls, out_type);
    }

    template <class Key>
    dstd::Result<void> native(dstd::Span<const Series> cols, DataFrame& res,
                              std::int64_t n, std::int64_t emit,
                              bool continuing, const Key& key,
                              KeyRefusal& refusal) {
        bool any = false;
        for (const SpecState& s : specs_) any = any || s.kind >= Kind::Percent;
        if (!any) return {};
        const auto un = static_cast<std::size_t>(n);
        RowInfo row;
        dstd::RawBuffer<char>& new_part = row.new_part;
        dstd::RawBuffer<char>& tie_prev = row.tie_prev;
        RowVector& pos = row.pos;
        DFTRACER_UTILS_TRY_VOID(new_part.try_resize(un));
        DFTRACER_UTILS_TRY_VOID(tie_prev.try_resize(un));
        DFTRACER_UTILS_TRY_VOID(pos.try_resize(un));
        DFTRACER_UTILS_TRY(const auto ok, key_columns(cols, order_));
        dstd::String prev_key, prev_order;
        for (std::int64_t r = 0; r < n; ++r) {
            const auto z = static_cast<std::size_t>(r);
            dstd::String k = key(r);
            dstd::String o =
                need_tie_ ? row_key(ok, r, refusal) : dstd::String();
            if (r == 0) {
                new_part[z] = continuing ? 0 : 1;
                pos[z] = continuing ? e_ + 1 : 1;
                tie_prev[z] = continuing && o == last_order_key_ ? 1 : 0;
            } else {
                new_part[z] = k != prev_key ? 1 : 0;
                pos[z] = new_part[z] ? 1 : pos[z - 1] + 1;
                tie_prev[z] = !new_part[z] && o == prev_order ? 1 : 0;
            }
            prev_key = std::move(k);
            prev_order = std::move(o);
        }
        // The position of the last row of each row's tie group.
        RowVector& group_end = row.group_end;
        DFTRACER_UTILS_TRY_VOID(group_end.try_resize(un));
        for (std::int64_t r = n - 1; r >= 0; --r) {
            const auto z = static_cast<std::size_t>(r);
            group_end[z] = (r + 1 < n && !new_part[z + 1] && tie_prev[z + 1])
                               ? group_end[z + 1]
                               : pos[z];
        }
        DFTRACER_UTILS_TRY_VOID(row.run_last.try_assign(un, n - 1));
        for (std::int64_t r = n - 2; r >= 0; --r) {
            const auto z = static_cast<std::size_t>(r);
            row.run_last[z] = new_part[z + 1] ? r : row.run_last[z + 1];
        }
        for (const SpecState& s : specs_)
            if (s.kind == Kind::Frame && s.info.range) {
                DFTRACER_UTILS_TRY_VOID(
                    order_values(cols[order_.front()], row.ov, row.miss));
                break;
            }
        // The stats of the partition of each row.
        RowVector& part_of = row.part_of;
        DFTRACER_UTILS_TRY_VOID(part_of.try_resize(un));
        const auto ue = static_cast<std::size_t>(emit);
        if (seq_) {
            DFTRACER_UTILS_TRY_VOID(next_figures(continuing));
            row.figs = &figs_;
            std::int64_t cur = continuing ? 0 : -1;
            for (std::size_t z = 0; z < ue; ++z) {
                if (new_part[z] &&
                    ++cur >= static_cast<std::int64_t>(figs_.size()))
                    return missing_figures();
                part_of[z] = cur;
            }
        } else if (stats_) {
            row.figs = &stats_->figures;
            std::int64_t cur = -1;
            for (std::int64_t r = 0; r < n; ++r) {
                const auto z = static_cast<std::size_t>(r);
                if (r == 0 || new_part[z]) cur = stats_->find(key(r));
                if (cur < 0) return missing_figures();
                part_of[z] = cur;
            }
        }
        for (SpecState& s : specs_) {
            switch (s.kind) {
                case Kind::Ntile:
                    DFTRACER_UTILS_TRY_VOID(native_ntile(s, res, ue, row));
                    break;
                case Kind::Percent:
                case Kind::Cume:
                    DFTRACER_UTILS_TRY_VOID(
                        native_distribution(s, res, ue, row));
                    break;
                case Kind::Whole:
                    DFTRACER_UTILS_TRY_VOID(
                        native_whole(s, cols, res, ue, row));
                    break;
                case Kind::Session:
                    DFTRACER_UTILS_TRY_VOID(
                        native_session(s, cols, res, ue, new_part));
                    break;
                case Kind::Frame:
                    DFTRACER_UTILS_TRY_VOID(
                        native_frame(s, cols, res, ue, row));
                    break;
                case Kind::Pick:
                    DFTRACER_UTILS_TRY_VOID(native_pick(s, cols, res, ue, row));
                    break;
                case Kind::Extreme:
                    DFTRACER_UTILS_TRY_VOID(
                        native_extreme(s, cols, res, ue, row));
                    break;
                case Kind::Last:
                    DFTRACER_UTILS_TRY_VOID(native_last(s, res, ue, row));
                    break;
                default:
                    break;
            }
        }
        if (need_tie_) last_order_key_ = row_key(ok, emit - 1, refusal);
        return {};
    }

    // Puts the figures of the partitions of a chunk in `figs_`: the last one
    // of the chunk before, when this one goes on with it, and those that
    // fetch_figures read.
    dstd::Result<void> next_figures(bool continuing) {
        if (!continuing)
            figs_ = stats_->no_figures();
        else
            figs_.keep_last();
        const std::size_t nl = stats_->last_cols.size();
        dstd::Vector<dstd::Vector<Series>> last(nl);
        for (std::size_t j = 0; continuing && j < nl; ++j) {
            DFTRACER_UTILS_TRY(
                Series row, one_row(figs_last_[j], figs_last_[j].length() - 1));
            last[j].push_back(std::move(row));
        }
        DFTRACER_UTILS_TRY_VOID(figs_queue_.pop(figs_need_, figs_, last));
        figs_last_.resize(nl);
        for (std::size_t j = 0; j < nl; ++j) {
            DFTRACER_UTILS_TRY(figs_last_[j], join_flat(column_ptrs(last[j])));
        }
        return {};
    }

    dstd::Result<void> native_session(SpecState& s,
                                      dstd::Span<const Series> cols,
                                      DataFrame& res, std::size_t emit,
                                      dstd::Span<const char> new_part) {
        const WindowSpecInfo& w = s.info;
        DFTRACER_UTILS_TRY(const NumCells t,
                           read_cells(cols[static_cast<std::size_t>(w.time)]));
        NumClass tc = NumClass::Signed;
        num_class(cols[static_cast<std::size_t>(w.time)].type(), tc);
        NumCells e;
        NumClass ec = NumClass::Signed;
        if (w.end >= 0) {
            DFTRACER_UTILS_TRY(
                e, read_cells(cols[static_cast<std::size_t>(w.end)]));
            num_class(cols[static_cast<std::size_t>(w.end)].type(), ec);
        }
        DFTRACER_UTILS_TRY(NumCells out, NumCells::try_make(emit));
        for (std::size_t r = 0; r < emit; ++r) {
            if (new_part[r]) s.session = SessionSteps{};
            if (!t.ok[r]) {
                out.ok[r] = 0;
                continue;
            }
            const double at = cell_double(tc, t.bits[r]);
            double end = at;
            if (w.end >= 0 && e.ok[r])
                end = std::max(at, cell_double(ec, e.bits[r]));
            out.bits[r] = static_cast<std::uint64_t>(
                s.session.step(at, end, w.gap, w.span));
        }
        return put(res, w, out, NumClass::Signed, TypeId::Int64);
    }

    // A frame answered by the kernel's own steps, from the state of the rows
    // that entered it before the cut, so a sum, a mean or a variance of doubles
    // gives the same bits. A frame from the partition start never drops a row,
    // so it keeps none of them.
    dstd::Result<void> native_frame(SpecState& s, dstd::Span<const Series> cols,
                                    DataFrame& res, std::size_t emit,
                                    const RowInfo& row) {
        const WindowSpecInfo& w = s.info;
        const Series& vcol = cols[static_cast<std::size_t>(w.value)];
        NumClass cls = NumClass::Signed;
        const bool numeric = num_class(vcol.type(), cls);
        NumCells cells;
        if (numeric) {
            DFTRACER_UTILS_TRY(cells, read_cells(vcol));
        } else {
            const auto len = static_cast<std::size_t>(vcol.length());
            DFTRACER_UTILS_TRY(cells, NumCells::try_make(len));
            for (std::size_t i = 0; i < len; ++i)
                cells.ok[i] =
                    vcol.is_null(static_cast<std::int64_t>(i)) ? 0 : 1;
        }
        const bool count_fn = w.func == DFTU_WINDOW_FRAME_COUNT;
        const bool var_fn = is_spread(w);
        const bool mean_fn = w.func == DFTU_WINDOW_FRAME_MEAN;
        const bool sum_fn = mean_fn || w.func == DFTU_WINDOW_FRAME_SUM;
        const bool float_acc = sum_fn && cls == NumClass::Float;
        const bool smallest = w.func == DFTU_WINDOW_FRAME_MIN;
        const bool extreme_fn = smallest || w.func == DFTU_WINDOW_FRAME_MAX;
        const bool keep = !w.start;
        const auto beats = [&](std::uint64_t a, std::uint64_t b) {
            switch (cls) {
                case NumClass::Signed: {
                    const auto x = static_cast<std::int64_t>(a);
                    const auto y = static_cast<std::int64_t>(b);
                    return smallest ? x < y : x > y;
                }
                case NumClass::Unsigned:
                    return smallest ? a < b : a > b;
                case NumClass::Float:
                    break;
            }
            return steps::beats(dstd::bits_double(a), dstd::bits_double(b),
                                smallest);
        };
        const bool suffix = w.to_end && extreme_fn;
        // The answer of the rows from each row to the partition end.
        const bool to_end_fold = w.to_end && (float_acc || var_fn);
        NumCells rest;
        if (to_end_fold) {
            DFTRACER_UTILS_TRY(rest, read_cells(cols[s.ext_at]));
        }
        Series hist;
        std::int64_t hist_size = 0;
        RowVector src;
        if (suffix) {
            DFTRACER_UTILS_TRY(hist, s.have_hist ? s.hist.share()
                                                 : one_row(cols[s.ext_at], -1));
            hist_size = hist.length();
            DFTRACER_UTILS_TRY_VOID(src.try_assign(emit, -1));
        }
        const auto cell_at = [&](std::size_t i) {
            SpecState::Cell c;
            c.present = cells.ok[i] != 0;
            c.bits = cells.bits[i];
            if (to_end_fold)
                c.v = dstd::bits_double(rest.bits[i]);
            else if (c.present && (float_acc || var_fn))
                c.v = cell_double(cls, c.bits);
            if (w.range) {
                c.ov = row.ov[i];
                c.miss = row.miss[i] != 0;
            }
            return c;
        };
        TaskRefusals refused;
        // False with no room for the row, which `refused` tells.
        const auto enter = [&](const SpecState::Cell& c) {
            if (c.present) {
                if (sum_fn && !float_acc) {
                    if (cls == NumClass::Unsigned)
                        s.win_isum.enter_u(c.bits);
                    else
                        s.win_isum.enter_i(static_cast<std::int64_t>(c.bits));
                } else if (extreme_fn) {
                    if (!s.has_best || !beats(s.best, c.bits)) {
                        s.best = c.bits;
                        s.has_best = true;
                    }
                }
                ++s.win_count;
            }
            return !keep || s.win.push(c, refused);
        };
        const auto leave = [&]() {
            const SpecState::Cell c = s.win.front();
            s.win.pop_front();
            if (!c.present) return;
            --s.win_count;
            if (!sum_fn || float_acc) return;
            if (cls == NumClass::Unsigned)
                s.win_isum.leave_u(c.bits);
            else
                s.win_isum.leave_i(static_cast<std::int64_t>(c.bits));
        };

        DFTRACER_UTILS_TRY(NumCells out, NumCells::try_make(emit));
        auto& [bits, okv] = out;
        const double inf = std::numeric_limits<double>::infinity();
        for (std::size_t r = 0; r < emit; ++r) {
            if (row.new_part[r]) {
                s.win.clear();
                s.win_lo = 0;
                s.win_hi = -1;
                s.win_count = 0;
                s.first_missing = -1;
                s.win_sum = steps::FrameFold<steps::FrameSum>(w.start);
                s.win_spread = steps::FrameFold<steps::Spread>(w.start);
                s.win_isum = steps::FrameSumInt{};
                s.has_best = false;
                if (w.to_end) {
                    // Every row of the partition (of a range frame, every row
                    // with an order value) is in the frame of its first row.
                    const Figures::Rows& p = row.rows(r);
                    const std::int64_t in_frame = w.range ? p.ordered : p.all;
                    if (s.slot >= 0) {
                        const ColumnFigures& c = row.col(r, s.slot);
                        s.win_count = w.range ? c.nm_nonnull : c.nonnull;
                        s.win_isum = w.range ? c.nm_sum : c.sum;
                    } else {
                        s.win_count = in_frame;
                    }
                    s.win_hi = in_frame - 1;
                }
            }
            const auto ri = static_cast<std::int64_t>(r);
            const std::int64_t local = row.pos[r] - 1;
            const std::int64_t end = local + (row.run_last[r] - ri);
            const auto at = [&](std::int64_t q) {
                return static_cast<std::size_t>(ri + (q - local));
            };
            std::int64_t lo = 0;
            std::int64_t hi = 0;
            if (w.to_end && w.range && row.miss[r]) {
                // The rows whose order value is missing are peers of each
                // other: the frame of each is those rows.
                if (s.first_missing < 0) {
                    const Figures::Rows& p = row.rows(r);
                    s.first_missing = p.ordered;
                    s.win.clear();
                    if (!s.win.push(cell_at(r), refused))
                        return refused.result();
                    if (s.slot >= 0) {
                        const ColumnFigures& c = row.col(r, s.slot);
                        s.win_count = c.nonnull - c.nm_nonnull;
                        s.win_isum.sum = c.sum.sum - c.nm_sum.sum;
                    } else {
                        s.win_count = p.all - p.ordered;
                    }
                    s.win_lo = p.ordered;
                    s.win_hi = p.all - 1;
                }
                lo = s.win_lo;
                hi = s.win_hi;
            } else if (w.to_end) {
                if (!s.win.push(cell_at(r), refused)) return refused.result();
                lo = std::max<std::int64_t>(0, local - w.before);
                if (w.range) {
                    const double lo_val = row.ov[r] - w.pre;
                    lo = s.win_lo;
                    while (lo < local &&
                           s.win[static_cast<std::size_t>(lo - s.win_lo)].ov <
                               lo_val)
                        ++lo;
                }
                hi = s.win_hi;
            } else if (!w.range) {
                lo = w.start ? 0 : std::max<std::int64_t>(0, local - w.before);
                hi = std::min(local + w.after, end);
            } else if (row.miss[r]) {
                if (s.first_missing < 0) {
                    s.first_missing = local;
                    if (!keep) {
                        s.win_count = 0;
                        s.win_isum = steps::FrameSumInt{};
                        s.has_best = false;
                    }
                }
                lo = std::max(s.win_lo, s.first_missing);
                hi = end;
            } else {
                const double ov = row.ov[r];
                const double lo_val = w.start ? -inf : ov - w.pre;
                const double hi_val = ov + w.fol;
                lo = s.win_lo;
                if (keep)
                    while (lo < local) {
                        const SpecState::Cell& c =
                            s.win[static_cast<std::size_t>(lo - s.win_lo)];
                        if (c.miss || !(c.ov < lo_val)) break;
                        ++lo;
                    }
                hi = std::max(s.win_hi, local);
                while (hi + 1 <= end && !row.miss[at(hi + 1)] &&
                       row.ov[at(hi + 1)] <= hi_val)
                    ++hi;
            }
            for (std::int64_t q = s.win_hi + 1; q <= hi; ++q)
                if (!enter(cell_at(at(q)))) return refused.result();
            if (keep)
                for (std::int64_t q = s.win_lo; q < lo; ++q) leave();
            s.win_lo = lo;
            s.win_hi = hi;

            const std::int64_t cnt = s.win_count;
            // A fold reads each row once, so it takes this step in each row.
            const auto read = [&](auto& to, std::int64_t q) {
                const SpecState::Cell c =
                    keep ? s.win[static_cast<std::size_t>(q - lo)]
                         : cell_at(at(q));
                if (c.present) to.add(c.v);
            };
            double folded = 0.0;
            if (to_end_fold)
                folded = s.win.front().v;
            else if (var_fn)
                folded = spread_answer(
                    w.func, s.win_spread.move(lo, hi, refused, read));
            else if (float_acc)
                folded = sum_answer(w.func,
                                    s.win_sum.move(lo, hi, refused, read), cnt);

            if (count_fn) {
                bits[r] = static_cast<std::uint64_t>(cnt);
            } else if (cnt < (var_fn ? 2 : 1) || cnt < w.min_count) {
                okv[r] = 0;
            } else if (suffix) {
                src[r] = hist_size + ri - std::min(w.before, local);
            } else if (var_fn || float_acc) {
                bits[r] = dstd::double_bits(folded);
            } else if (mean_fn) {
                bits[r] = dstd::double_bits(rounded_mean(
                    s.win_isum.sum, static_cast<std::uint64_t>(cnt)));
            } else if (sum_fn) {
                okv[r] = cls == NumClass::Unsigned ? s.win_isum.fits_u64()
                                                   : s.win_isum.fits_i64();
                bits[r] = cls == NumClass::Unsigned
                              ? s.win_isum.u64()
                              : static_cast<std::uint64_t>(s.win_isum.i64());
            } else {
                bits[r] = s.best;
            }
        }
        DFTRACER_UTILS_TRY_VOID(refused.result());
        if (suffix) {
            const Series* const pair[] = {&hist, &cols[s.ext_at]};
            DFTRACER_UTILS_TRY(const Series all, concat_columns(pair));
            DFTRACER_UTILS_TRY(Series best, try_take_flat(*all.handle(), src));
            put(res, w, std::move(best));
            const auto rows = static_cast<std::int64_t>(emit);
            const std::int64_t keep_n =
                std::min(w.before, hist_size - 1 + rows);
            RowVector idx;
            DFTRACER_UTILS_TRY_VOID(
                idx.try_resize(static_cast<std::size_t>(keep_n) + 1));
            idx[0] = -1;
            std::iota(idx.begin() + 1, idx.end(), hist_size + rows - keep_n);
            DFTRACER_UTILS_TRY(s.hist, try_take_flat(*all.handle(), idx));
            s.have_hist = true;
            return {};
        }
        if (count_fn) return put(res, w, out, NumClass::Signed, TypeId::Int64);
        if (var_fn || float_acc || mean_fn)
            return put(res, w, out, NumClass::Float, TypeId::Float64);
        if (sum_fn)
            return put(
                res, w, out, cls,
                cls == NumClass::Unsigned ? TypeId::Uint64 : TypeId::Int64);
        return put(res, w, out, cls, vcol.type());
    }

    // A min or max of a text column from the partition start to the row, or
    // to a few rows after it: the best row entered so far, a later equal value
    // taking its place as in the window kernel. A row of this chunk is read
    // from it, and the best of the rows before the cut from the copy carried
    // across it. A row that a frame reaches ahead of the emitted ones is
    // entered now and not again in the next chunk (`win_hi` is the position of
    // the last one entered).
    dstd::Result<void> native_extreme(SpecState& s,
                                      dstd::Span<const Series> cols,
                                      DataFrame& res, std::size_t emit,
                                      const RowInfo& row) {
        const WindowSpecInfo& w = s.info;
        const Series& vcol = cols[static_cast<std::size_t>(w.value)];
        const bool smallest = w.func == DFTU_WINDOW_FRAME_MIN;
        const ColumnReader view(vcol);
        DFTRACER_UTILS_TRY(const Series carried,
                           s.have_ext ? s.ext.share() : one_row(vcol, -1));
        const ColumnReader carried_view(carried);
        // 0 is the carried row, 1 + i the row i of the chunk, -1 a null.
        RowVector src;
        DFTRACER_UTILS_TRY_VOID(src.try_assign(emit, -1));
        bool have = s.have_ext;
        std::int64_t best = -1;  // the chunk row of the best, -1 the carried
        std::int64_t count = s.ext_count;
        std::int64_t hi = s.win_hi;
        for (std::size_t r = 0; r < emit; ++r) {
            const auto ri = static_cast<std::int64_t>(r);
            if (row.new_part[r]) {
                have = false;
                best = -1;
                count = 0;
                hi = -1;
            }
            const std::int64_t local = row.pos[r] - 1;
            const std::int64_t to =
                local + std::min(w.after, row.run_last[r] - ri);
            // Rows (hi, to]; written without hi + 1, which GCC 12 reports
            // under -Wstrict-overflow when it folds the bound with the max.
            for (; hi < to;) {
                ++hi;
                const std::int64_t at = ri + (hi - local);
                if (vcol.is_null(at)) continue;
                ++count;
                if (!have || !steps::beats(best >= 0 ? view : carried_view,
                                           std::max<std::int64_t>(best, 0),
                                           view, at, smallest)) {
                    best = at;
                    have = true;
                }
            }
            if (have && count >= w.min_count) src[r] = best >= 0 ? 1 + best : 0;
        }
        DFTRACER_UTILS_TRY(Series out, take_after(carried, vcol, src));
        put(res, w, std::move(out));
        s.have_ext = have;
        s.ext_count = count;
        s.win_hi = hi;
        if (best >= 0) {
            DFTRACER_UTILS_TRY(s.ext, one_row(vcol, best));
        }
        return {};
    }

    // first_value and nth_value: the row at one position of the partition. A
    // row of this chunk is read from it, and an earlier one from the copy
    // carried across the cut.
    dstd::Result<void> native_pick(SpecState& s, dstd::Span<const Series> cols,
                                   DataFrame& res, std::size_t emit,
                                   const RowInfo& row) {
        const WindowSpecInfo& w = s.info;
        const Series& vcol = cols[static_cast<std::size_t>(w.value)];
        const std::int64_t k =
            w.func == DFTU_WINDOW_FIRST_VALUE ? std::int64_t{1} : w.nth;
        DFTRACER_UTILS_TRY(const Series carried,
                           s.have_pick ? s.pick.share() : one_row(vcol, -1));
        // 0 is the carried row, 1 + i the row i of the chunk, -1 a null.
        RowVector src;
        DFTRACER_UTILS_TRY_VOID(src.try_assign(emit, -1));
        std::int64_t pick_at = -1;
        for (std::size_t r = 0; r < emit && k >= 1; ++r) {
            const auto ri = static_cast<std::int64_t>(r);
            const std::int64_t at = ri + (k - 1) - (row.pos[r] - 1);
            if (at < 0)
                src[r] = s.have_pick ? 0 : -1;
            else if (at <= row.run_last[r])
                src[r] = 1 + at;
            if (r + 1 == emit) pick_at = at;
        }
        DFTRACER_UTILS_TRY(Series out, take_after(carried, vcol, src));
        put(res, w, std::move(out));
        if (emit == 0) return {};
        const auto last = static_cast<std::int64_t>(emit) - 1;
        if (row.pos[emit - 1] - 1 <= last) s.have_pick = false;
        if (k >= 1 && pick_at >= 0 && pick_at <= last) {
            DFTRACER_UTILS_TRY(s.pick, one_row(vcol, pick_at));
            s.have_pick = true;
        }
        return {};
    }

    // last_value: the last row of the partition, which the figures collected
    // in sorted order hold.
    dstd::Result<void> native_last(SpecState& s, DataFrame& res,
                                   std::size_t emit, const RowInfo& row) {
        if (emit == 0) return {};
        DFTRACER_UTILS_TRY(
            Series out,
            try_take_flat(
                *figs_last_[static_cast<std::size_t>(s.slot)].handle(),
                {row.part_of.data(), emit}));
        put(res, s.info, std::move(out));
        return {};
    }

    // A running sum across the cut: the first `run` rows of `out` are summed on
    // from the state of the rows before them, and the state is then that of the
    // partition of the last row, which begins at `start`.
    static dstd::Result<void> fold_on(SpecState& s, const Series& value,
                                      std::int64_t run, std::int64_t start,
                                      Series& out) {
        const ColumnReader v(value);
        switch (v.kind()) {
            case ColumnReader::Kind::Float:
                return fold_on(s.run_f, s.run_any, v, run, start, out,
                               [&](std::int64_t i) { return v.get_double(i); });
            case ColumnReader::Kind::Unsigned:
                return fold_on(s.run_u, s.run_any, v, run, start, out,
                               [&](std::int64_t i) { return v.get_uint(i); });
            default:
                return fold_on(s.run_i, s.run_any, v, run, start, out,
                               [&](std::int64_t i) { return v.get_int(i); });
        }
    }
    template <class Step, class Get>
    static dstd::Result<void> fold_on(Step& step, bool& any,
                                      const ColumnReader& v, std::int64_t run,
                                      std::int64_t start, Series& out,
                                      Get get) {
        const std::int64_t n = out.length();
        const auto feed = [&](std::int64_t i) {
            if (v.is_null(i)) return;
            step.add(get(i));
            any = true;
        };
        if (run > 0) {
            using T = decltype(steps::value_of(step));
            DFTRACER_UTILS_TRY(auto rows, MarkedColumn<T>::try_make(n));
            for (std::int64_t i = 0; i < run; ++i) {
                feed(i);
                if (any && steps::has_value_of(step))
                    rows.set(i, steps::value_of(step));
            }
            const T* const held = out.data<T>();
            for (std::int64_t i = run; i < n; ++i)
                if (!out.is_null(i)) rows.set(i, held[i]);
            out = std::move(rows).finish(out.type());
        }
        if (run == n) return {};
        step = Step{};
        any = false;
        for (std::int64_t i = start; i < n; ++i) feed(i);
        return {};
    }

    // The state after a chunk: the rows of the continuing partition are
    // corrected for the rows before the cut, then the context for the next
    // chunk is taken. `cols` are the chunk's rows, `fcols` the kernel input
    // (context first), `res` the emitted result.
    template <class Key>
    dstd::Result<void> carry(dstd::Span<const Series> cols,
                             dstd::Span<const Series> fcols, DataFrame& res,
                             const Key& key, KeyRefusal& refusal,
                             std::int64_t n, std::int64_t emit) {
        const std::int64_t ctx_n = ctx_rows_;
        const bool continuing = e_ > 0 && key(0) == last_key_;
        std::int64_t run = 0;
        if (continuing) {
            if (key(emit - 1) == last_key_) {
                run = emit;
            } else {
                std::int64_t lo = 0, hi = emit - 1;
                while (hi - lo > 1) {
                    const std::int64_t mid = lo + (hi - lo) / 2;
                    (key(mid) == last_key_ ? lo : hi) = mid;
                }
                run = hi;
            }
        }
        std::int64_t k_same = 0;
        if (continuing) {
            if (mode_ == Carry::Seed) {
                k_same = 1;
            } else if (ctx_n > 0) {
                DFTRACER_UTILS_TRY(const auto ck, key_columns(ctx_, part_));
                while (k_same < ctx_n &&
                       row_key(ck, ctx_n - 1 - k_same, refusal) == last_key_)
                    ++k_same;
            }
        }
        const std::int64_t shift = e_ - k_same;
        // Where the partition of the last row starts.
        const dstd::String new_last = key(emit - 1);
        std::int64_t start = 0;
        if (key(0) != new_last) {
            std::int64_t lo = 0, hi = emit - 1;
            while (hi - lo > 1) {
                const std::int64_t mid = lo + (hi - lo) / 2;
                (key(mid) == new_last ? hi : lo) = mid;
            }
            start = hi;
        }

        for (SpecState& s : specs_) {
            Series& col = res.columns[result_index(s.info)];
            const bool is_rank = s.kind == Kind::Rank;
            const bool is_dense = s.kind == Kind::Dense;
            if (continuing && run > 0) {
                if (s.kind == Kind::Count && shift != 0) {
                    DFTRACER_UTILS_TRY_VOID(patch<std::int64_t>(
                        col, run, [&](std::int64_t v) { return v + shift; }));
                } else if (is_rank) {
                    DFTRACER_UTILS_TRY_VOID(
                        patch<std::int64_t>(col, run, [&](std::int64_t v) {
                            return v == 1 ? s.last_i : v + shift;
                        }));
                } else if (is_dense) {
                    DFTRACER_UTILS_TRY_VOID(
                        patch<std::int64_t>(col, run, [&](std::int64_t v) {
                            return v - std::max<std::int64_t>(s.ctx_rank, 1) +
                                   s.last_i;
                        }));
                }
            }
            if (is_rank || is_dense)
                s.last_i = col.data<std::int64_t>()[emit - 1];
            if (s.acc == Acc::Fold)
                DFTRACER_UTILS_TRY_VOID(
                    fold_on(s, cols[static_cast<std::size_t>(s.info.value)],
                            run, start, col));
        }

        auto natived = native(cols, res, n, emit, continuing, key, refusal);
        if (!natived) return natived;

        ctx_.clear();
        if (mode_ == Carry::Seed) {
            for (std::size_t k = 0; k < sch_.size() + aside_.size(); ++k) {
                const bool copy = k >= sch_.size();
                const std::size_t c = copy ? aside_[k - sch_.size()] : k;
                // The copy holds the value so far, the key column a key.
                const bool holds =
                    copy ||
                    std::find(aside_.begin(), aside_.end(), c) == aside_.end();
                const SpecState* acc = nullptr;
                for (const SpecState& s : specs_)
                    if (holds && s.acc != Acc::None &&
                        s.info.value == static_cast<int>(c))
                        acc = &s;
                const bool carries = acc && acc->acc != Acc::Fold;
                const Series& from =
                    carries ? res.columns[result_index(acc->info)] : cols[c];
                DFTRACER_UTILS_TRY(
                    Series row, one_row(from, acc && !carries ? -1 : emit - 1));
                ctx_.push_back(std::move(row));
            }
            ctx_rows_ = 1;
        } else if (range_) {
            DFTRACER_UTILS_TRY_VOID(
                range_context(fcols, ctx_n, emit, n, refusal));
        } else {
            const std::int64_t total = ctx_n + emit;
            DFTRACER_UTILS_TRY_VOID(
                keep_tail(fcols, total, std::min(before_, total)));
        }

        e_ = (start == 0 && continuing) ? e_ + emit : emit - start;
        last_key_ = new_last;
        return {};
    }

    // The context of a range frame: the emitted rows of the partition the next
    // row belongs to whose order value is within the preceding bound of it.
    dstd::Result<void> range_context(dstd::Span<const Series> fcols,
                                     std::int64_t ctx_n, std::int64_t emit,
                                     std::int64_t n, KeyRefusal& refusal) {
        const std::int64_t total = ctx_n + emit;
        dstd::RawBuffer<double> ov;
        dstd::RawBuffer<char> miss;
        DFTRACER_UTILS_TRY_VOID(order_values(fcols[order_.front()], ov, miss));
        DFTRACER_UTILS_TRY(const auto pk, key_columns(fcols, part_));
        const std::int64_t target = emit < n ? total : total - 1;
        const dstd::String tkey = row_key(pk, target, refusal);
        std::int64_t keep = 0;
        if (row_key(pk, total - 1, refusal) == tkey) {
            const auto zt = static_cast<std::size_t>(target);
            const bool tmiss = miss[zt] != 0;
            const double thr = ov[zt] - rpre_;
            std::int64_t i = total - 1;
            while (i >= 0 && row_key(pk, i, refusal) == tkey) {
                const auto z = static_cast<std::size_t>(i);
                if (tmiss ? !miss[z] : (!miss[z] && ov[z] < thr)) break;
                --i;
            }
            keep = total - 1 - i;
        }
        // Row frames in the same window read the rows behind the cut by count.
        keep = std::max(keep, std::min(before_, total));
        return keep_tail(fcols, total, keep);
    }

    // Keeps the last `keep` of the `total` rows of `fcols` as the context.
    dstd::Result<void> keep_tail(dstd::Span<const Series> fcols,
                                 std::int64_t total, std::int64_t keep) {
        ctx_rows_ = keep;
        if (keep <= 0) return {};
        DFTRACER_UTILS_TRY(ctx_, take_run(fcols, total - keep, keep));
        return {};
    }

    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<std::size_t> part_;
    dstd::Vector<std::size_t> order_;
    dstd::String name_;
    OpDesc op_;
    const dstd::SharedPtr<const OwnedFrameOpArgs> args_;
    // What the kernel runs with: `sch_` and `args_`, or those of set_aside.
    dstd::Vector<dstd::SharedString> kernel_names_ =
        dstd::make_shared_strings(sch_);
    dstd::SharedPtr<const OwnedFrameOpArgs> kernel_args_;
    dstd::SharedPtr<PartitionStats> stats_;
    std::uint64_t budget_;
    std::uint64_t chunk_bytes_;
    bool can_spill_;        // a large partition can be answered from disk
    bool pressed_ = false;  // the governor wants the held rows gone
    // The reservation still counts the rows of the last output.
    bool output_reserved_ = false;
    dstd::UniquePtr<SpilledPartition> large_;
    Governor gov_{"window"};
    dstd::Vector<SpecState> specs_;
    dstd::Vector<Suffix> suffix_;
    // The key columns that a running function reads (set_aside).
    dstd::Vector<std::size_t> aside_;
    bool seq_ = false;
    dstd::UniquePtr<spill::Spool> body_;
    dstd::UniquePtr<spill::Spool> suffix_spool_;
    dstd::UniquePtr<spill::Spool> figures_;
    dstd::UniquePtr<Cursor> figures_reader_;
    FigureQueue figs_queue_;
    std::int64_t figs_need_ = 0;  // of figs_queue_ for the next chunk
    // Of the partitions of the last chunk, with the last row of each.
    Figures figs_;
    dstd::Vector<Series> figs_last_;
    Carry mode_ = Carry::Aligned;
    std::int64_t before_ = 0;
    std::int64_t after_ = 0;
    bool range_ = false;
    double rpre_ = 0.0;
    double rfol_ = 0.0;
    bool need_tie_ = false;
    bool tie_cut_ = false;
    bool planned_ = false;
    dstd::Vector<Morsel> held_;
    std::int64_t held_rows_ = 0;
    std::uint64_t held_bytes_ = 0;
    dstd::Vector<Series> ctx_;
    std::int64_t ctx_rows_ = 0;
    std::int64_t e_ = 0;
    dstd::String last_key_;
    dstd::String last_order_key_;
    dstd::String why_;
    bool eof_ = false;
    bool need_more_ = false;
    std::uint64_t grow_to_ = 0;
    dstd::Optional<dstd::Vector<dstd::String>> out_names_;
};

}  // namespace

namespace lazy_internal {

dstd::UniquePtr<Cursor> cutting_window(
    dstd::UniquePtr<Cursor> rows, dstd::Vector<dstd::String> sch,
    dstd::Vector<std::size_t> order, dstd::Vector<WindowSpecInfo> specs,
    dstd::StringView name, const OpDesc& op,
    dstd::SharedPtr<const OwnedFrameOpArgs> args, dstd::Span<const Series> head,
    std::uint64_t budget) {
    auto window = dstd::make_unique<WindowStreamCursor>(
        std::move(rows), std::move(sch), dstd::Vector<std::size_t>{},
        std::move(order), std::move(specs), dstd::String(name), op,
        std::move(args), nullptr, budget);
    if (!window->cuts(head)) return nullptr;
    return window;
}

CursorResult make_window(dstd::UniquePtr<Cursor> in,
                         dstd::Span<const dstd::String> sch,
                         dstd::Span<const Field> in_fields,
                         dstd::StringView name, OpDesc op,
                         dstd::SharedPtr<const OwnedFrameOpArgs> args,
                         std::uint64_t budget) {
    const dstd::Vector<dstd::String>& part = args->strings_at(1);
    const dstd::Vector<dstd::String>& order = args->strings_at(2);
    dstd::Vector<dstd::String> sort_keys = part;
    for (const dstd::String& n : order) sort_keys.push_back(n);
    dstd::Vector<std::size_t> part_idx, order_idx;
    for (const dstd::String& n : part) {
        auto at = require_col(sch, n, "window");
        if (!at) return at.error();
        part_idx.push_back(static_cast<std::size_t>(*at));
    }
    for (const dstd::String& n : order) {
        auto at = require_col(sch, n, "window");
        if (!at) return at.error();
        order_idx.push_back(static_cast<std::size_t>(*at));
    }
    dstd::Vector<WindowSpecInfo> specs = window_specs(*args, sch);
    dstd::UniquePtr<Cursor> source = std::move(in);
    dstd::SharedPtr<PartitionStats> stats = dstd::make_shared<PartitionStats>();
    if (window_needs_stats(specs, *stats, sch, in_fields)) {
        stats->part_cols = part_idx;
        if (stats->by_order) {
            if (order_idx.size() == 1)
                stats->order_col = order_idx.front();
            else
                stats->by_order = false;
        }
        stats->cap_bytes =
            std::max<std::uint64_t>(budget / share::SMALL, 1 << 20);
        if (!stats->sorted)
            source = dstd::make_unique<StatsCursor>(std::move(source), stats);
    } else {
        stats.reset();
    }
    dstd::UniquePtr<Cursor> sorted = std::move(source);
    if (!sort_keys.empty()) {
        auto made = make_sort_merge(
            std::move(sorted),
            dstd::Vector<dstd::String>(sch.begin(), sch.end()), sort_keys,
            dstd::Vector<bool>(sort_keys.size(), false), budget);
        if (!made) return made.error();
        sorted = std::move(*made);
    }
    return dstd::make_unique<WindowStreamCursor>(
        std::move(sorted), dstd::Vector<dstd::String>(sch.begin(), sch.end()),
        std::move(part_idx), std::move(order_idx), std::move(specs),
        dstd::String(name), std::move(op), std::move(args), std::move(stats),
        budget);
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
