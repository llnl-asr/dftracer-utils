// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_KERNELS_RUNNING_H
#define DFTRACER_UTILS_DATAFRAME_KERNELS_RUNNING_H

// The per-row steps of the window functions that walk a partition in order:
// running sum, product and extreme, delta, lag, lead and forward fill. One
// copy of the arithmetic, its overflow checks and its order, used by the window
// op, the native group-wise transform and the lazy window stream.
//
// Every step is a small state struct fed one row at a time: no virtual call,
// no allocation per row. A null is not fed to a running step (the running
// functions skip nulls); the caller decides what a null row outputs. A sum that
// does not fit its type is a null of that row (has_value_of).

#include <dftracer/utils/common/export.h>
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

namespace dftracer::utils::dataframe::steps {

using Wide = ::dftracer::utils::dstd::int128_t;

inline bool fits_int64(Wide v) {
    return v >= std::numeric_limits<std::int64_t>::min() &&
           v <= std::numeric_limits<std::int64_t>::max();
}

inline bool fits_uint64(Wide v) {
    return v >= 0 &&
           v <= static_cast<Wide>(std::numeric_limits<std::uint64_t>::max());
}

/// RUNNING_SUM of integers, exact: the sum is `acc + wraps * 2^64`. The narrow
/// unsigned types sum as int64, so only a 64-bit unsigned column uses SumU64. A
/// row whose sum does not fit the type is null, as the group-by sum is.
struct SumI64 {
    std::int64_t acc = 0;
    std::int64_t wraps = 0;
    void add(std::int64_t v) {
        if (dstd::bits::add_overflow(acc, v, &acc)) [[unlikely]]
            wraps += v < 0 ? -1 : 1;
    }
    void merge(const SumI64& o) {
        add(o.acc);
        wraps += o.wraps;
    }
    bool fits() const { return wraps == 0; }
};
struct SumU64 {
    std::uint64_t acc = 0;
    std::uint64_t wraps = 0;
    void add(std::uint64_t v) {
        if (dstd::bits::add_overflow(acc, v, &acc)) [[unlikely]]
            ++wraps;
    }
    void merge(const SumU64& o) {
        add(o.acc);
        wraps += o.wraps;
    }
    bool fits() const { return wraps == 0; }
};
/// A sum of doubles that may pass the largest double on the way: the sum is
/// `acc + hi * 2^64`, kept as FieldStat keeps a wide sum, so the sum and the
/// mean are infinite only where the answer itself is.
struct SumF64 {
    double acc = 0.0;
    double hi = 0.0;
    void add(double v) {
        const double t = acc + v;
        if (std::isfinite(t)) [[likely]]
            acc = t;
        else
            add_past(v);
    }
    /// Adds a value that takes `acc` to an infinity or a NaN. Not inlined, so
    /// the loop over the rows stays small.
    DFTRACER_UTILS_NOINLINE void add_past(double v) { *this = past(*this, v); }
    /// The same by value: a loop over one sum then keeps it in registers.
    DFTRACER_UTILS_NOINLINE static SumF64 past(SumF64 s, double v) {
        if (!std::isfinite(s.acc) || !std::isfinite(v))
            return {s.acc + v, s.hi};
        return {0.0, s.hi + (s.acc * SUM_SCALE_DOWN + v * SUM_SCALE_DOWN)};
    }
    void merge(const SumF64& o) {
        add(o.acc);
        hi += o.hi;
    }
    double total() const { return hi == 0.0 ? acc : join_wide(acc, hi); }
    double mean(std::int64_t count) const {
        const double n = static_cast<double>(count);
        return hi == 0.0 ? acc / n : mean_wide(acc, hi, n);
    }
};

/// The sum of the doubles in a frame: a SumF64 with the digits that its adds
/// round off kept beside it (the two-sum of Knuth), so the answer does not
/// show where the parts that it joins begin.
struct FrameSum : SumF64 {
    /// The state of the running function over the same rows.
    using Running = SumF64;
    double lost = 0.0;

    void add(double v) {
        const double t = acc + v;
        const double kept = lost + rounded_off(acc, v, t);
        // Also not finite where a step of the two-sum passes the largest
        // double.
        if (!std::isfinite(kept)) [[unlikely]] {
            *this = past(*this, v);
            return;
        }
        acc = t;
        lost = kept;
    }
    void merge(const FrameSum& o) {
        add(o.acc);
        const double t = hi + o.hi;
        lost += o.lost + rounded_off(hi, o.hi, t) * SUM_SCALE_UP;
        hi = t;
    }
    double total() const {
        if (hi == 0.0 && std::isfinite(acc + lost)) return acc + lost;
        if (!std::isfinite(acc)) return acc;
        const Joined s = joined();
        const double sum = s.hi * SUM_SCALE_UP + s.lo;
        if (std::isfinite(sum)) return sum;
        return (s.hi + s.lo * SUM_SCALE_DOWN) * SUM_SCALE_UP;
    }
    double mean(std::int64_t count) const {
        const double n = static_cast<double>(count);
        const double sum = total();
        if (std::isfinite(sum) || !std::isfinite(acc)) return sum / n;
        const Joined s = joined();
        return mean_wide(s.lo, s.hi, n);
    }

   private:
    /// The sum as `lo + hi * 2^64`, with `lo` small beside the other part.
    struct Joined {
        double lo;
        double hi;
    };
    Joined joined() const {
        const double low = acc * SUM_SCALE_DOWN;
        const double t = low + hi;
        return {lost + rounded_off(low, hi, t) * SUM_SCALE_UP, t};
    }
    /// What the add `t = a + b` rounds off.
    static double rounded_off(double a, double b, double t) {
        const double rounded = t - a;
        return (a - (t - rounded)) + (b - rounded);
    }
    DFTRACER_UTILS_NOINLINE static FrameSum past(FrameSum s, double v) {
        if (!std::isfinite(s.acc) || !std::isfinite(v)) {
            s.acc += v;
            return s;
        }
        const double a = s.acc * SUM_SCALE_DOWN;
        const double b = v * SUM_SCALE_DOWN;
        const double both = a + b;
        const double t = s.hi + both;
        s.lost += (rounded_off(a, b, both) + rounded_off(s.hi, both, t)) *
                  SUM_SCALE_UP;
        s.acc = 0.0;
        s.hi = t;
        return s;
    }
};

/// RUNNING_SUM of a Float32 column as pandas groupby adds it: a Kahan sum in
/// float32. An infinity stays, as SumF64 keeps it, where the compensation
/// would turn the next row into NaN.
struct SumF32 {
    float acc = 0.0f;
    float comp = 0.0f;
    void add(double v) {
        const float y = static_cast<float>(v) - comp;
        const float t = acc + y;
        comp = std::isfinite(t) ? (t - acc) - y : 0.0f;
        acc = t;
    }
};

/// RUNNING_PROD of a float column.
struct Prod {
    double acc = 1.0;
    void mul(double v) { acc *= v; }
};
/// RUNNING_PROD of a Float32 column, rounded to float32 at each row as pandas
/// groupby multiplies it.
struct ProdF32 {
    float acc = 1.0f;
    void mul(double v) { acc *= static_cast<float>(v); }
};
/// RUNNING_PROD of an integer column: wraps on overflow, as pandas does.
struct ProdI64 {
    std::int64_t acc = 1;
    void mul(std::int64_t v) {
        acc = static_cast<std::int64_t>(static_cast<std::uint64_t>(acc) *
                                        static_cast<std::uint64_t>(v));
    }
};
struct ProdU64 {
    std::uint64_t acc = 1;
    void mul(std::uint64_t v) { acc *= v; }
};

/// What a running step has so far, as the output of a row.
template <class Step>
auto value_of(const Step& s) {
    if constexpr (requires { s.total(); })
        return s.total();
    else
        return s.acc;
}

/// Whether value_of() is what the step has so far; else that is a null.
template <class Step>
bool has_value_of(const Step& s) {
    if constexpr (requires { s.fits(); })
        return s.fits();
    else
        return true;
}

/// RUNNING_MIN and RUNNING_MAX: the extreme value so far. The first of equal
/// values wins, and a number wins over a NaN wherever it stands. The value
/// is read as the type of the column, so one state is fed only through one of
/// offer_i, offer_u and offer_f.
struct Extreme {
    bool has = false;
    union Value {
        std::int64_t i = 0;
        std::uint64_t u;
        double d;
    } value{};

    static bool wins(int order, bool smallest) {
        return smallest ? order < 0 : order > 0;
    }
    /// True when `v` became the extreme.
    bool offer_i(std::int64_t v, bool smallest) {
        if (has && !wins(v < value.i ? -1 : (v > value.i ? 1 : 0), smallest))
            return false;
        value.i = v;
        has = true;
        return true;
    }
    bool offer_u(std::uint64_t v, bool smallest) {
        if (has && !wins(v < value.u ? -1 : (v > value.u ? 1 : 0), smallest))
            return false;
        value.u = v;
        has = true;
        return true;
    }
    bool offer_f(double v, bool smallest) {
        if (has && !(smallest ? v < value.d : v > value.d) &&
            !(std::isnan(value.d) && !std::isnan(v)))
            return false;
        value.d = v;
        has = true;
        return true;
    }
};

/// The sum of a frame that rows enter and leave, in the exact integers the
/// FRAME_SUM and FRAME_MEAN kernels use: a 128-bit sum that the caller turns
/// into int64 or uint64 once per output, after checking fits_i64 or fits_u64.
struct FrameSumInt {
    Wide sum = 0;
    void enter_i(std::int64_t v) { sum += static_cast<Wide>(v); }
    void enter_u(std::uint64_t v) { sum += static_cast<Wide>(v); }
    void leave_i(std::int64_t v) { sum -= static_cast<Wide>(v); }
    void leave_u(std::uint64_t v) { sum -= static_cast<Wide>(v); }
    bool fits_i64() const { return fits_int64(sum); }
    bool fits_u64() const { return fits_uint64(sum); }
    std::int64_t i64() const { return static_cast<std::int64_t>(sum); }
    std::uint64_t u64() const { return static_cast<std::uint64_t>(sum); }
};

/// The count, mean and sum of squared distances to the mean of doubles, by the
/// updates that FieldStat makes and cites: a row joins, or the state of the
/// rows beside it. Equal values have a variance of exactly 0.
struct Spread {
    using Running = Spread;
    std::int64_t n = 0;
    // The mean is `shift + cmean`, so a mean far from 0 keeps its digits.
    double shift = 0.0;
    double cmean = 0.0;
    double m2 = 0.0;

    void add(double x) {
        if (n == 0) shift = x;
        const double before = static_cast<double>(n);
        const double d = (x - shift) - cmean;
        const double step = d / static_cast<double>(++n);
        cmean += step;
        m2 += d * step * before;
    }
    void merge(const Spread& o) {
        if (o.n == 0) return;
        if (n == 0) {
            *this = o;
            return;
        }
        const double na = static_cast<double>(n);
        const double nb = static_cast<double>(o.n);
        const double part = nb / (na + nb);
        const double d = (o.shift - shift) + (o.cmean - cmean);
        m2 += o.m2 + na * part * d * d;
        cmean += d * part;
        n += o.n;
    }
    /// The sample variance; NaN when a value was infinite or NaN. Needs two
    /// values.
    double variance() const {
        if (!std::isfinite(m2)) return std::numeric_limits<double>::quiet_NaN();
        return std::max(m2, 0.0) / static_cast<double>(n - 1);
    }
};

/// The state of the rows in a frame [lo, hi] whose ends only move forward.
/// No row is ever taken out, because a large value, an infinity or a NaN would
/// leave its mark on the rows that stay. Rows up to an `end` are folded from
/// the end backward, one state for each start, and the rows after it forward
/// into one more; a frame joins the two. When `lo` passes the end, the rows of
/// the frame make the next stretch. So a row is folded twice whatever the
/// frame, and the states kept are one stretch, at most the longest frame.
template <class State>
class FrameFold {
   public:
    FrameFold() = default;
    /// `from_start` is for a frame that begins with the partition: it is one
    /// forward fold, with the bits of the running function.
    explicit FrameFold(bool from_start) : from_start_(from_start) {}

    /// Forgets the rows, for the next partition.
    void clear() {
        head_ = State{};
        first_ = 0;
        end_ = at_ = -1;
    }

    /// The state of [lo, hi], never empty. `read(state, pos)` adds row `pos` to
    /// `state` if it has a value. With no room `refused` gets the error, and
    /// the state says nothing.
    template <class Read>
    State move(std::int64_t lo, std::int64_t hi, TaskRefusals& refused,
               Read&& read) {
        if (from_start_) {
            if (lo != first_) {
                head_ = State{};
                first_ = lo;
                at_ = lo - 1;
            }
            while (at_ < hi)
                read(static_cast<typename State::Running&>(head_), ++at_);
            return head_;
        }
        if (lo > end_) {
            const auto rows = static_cast<std::size_t>(hi - lo + 1);
            if (refused.is_set() || !refused.granted(tail_.try_resize(rows)))
                return State{};
            first_ = lo;
            end_ = at_ = hi;
            head_ = State{};
            State s{};
            for (std::int64_t pos = hi; pos >= lo; --pos) {
                read(s, pos);
                tail_[static_cast<std::size_t>(pos - lo)] = s;
            }
        }
        while (at_ < hi) read(head_, ++at_);
        State out = tail_[static_cast<std::size_t>(lo - first_)];
        out.merge(head_);
        return out;
    }

    /// The memory of the states that wait for a later frame.
    std::size_t bytes() const { return tail_.capacity() * sizeof(State); }

   private:
    bool from_start_ = false;
    std::int64_t first_ = 0;
    std::int64_t end_ = -1;
    std::int64_t at_ = -1;
    State head_{};
    dstd::RawBuffer<State> tail_;
};

/// Whether `x` is a better smallest (or largest) value than `m`, by the rule
/// that Series.min and max fold with (@ref fold_tie), so an extreme does not
/// depend on the place of a NaN or of a signed zero.
inline bool beats(double x, double m, bool smallest) {
    if (smallest ? x < m : x > m) return true;
    if (smallest ? x > m : x < m) return false;
    return std::bit_cast<std::uint64_t>(fold_tie(m, x, smallest)) !=
           std::bit_cast<std::uint64_t>(m);
}
/// The same for row `i` of `x` against row `k` of `m`, two columns of one kind.
inline bool beats(const ColumnReader& x, std::int64_t i, const ColumnReader& m,
                  std::int64_t k, bool smallest) {
    if (x.kind() == ColumnReader::Kind::Float)
        return beats(x.get_double(i), m.get_double(k), smallest);
    const int c = x.compare(i, m, k);
    return smallest ? c < 0 : c > 0;
}

/// The rows of a window that slides forward: they enter at the back and leave
/// at the front. The room of the rows that left is used again.
template <class T>
class SlidingRows {
   public:
    /// Adds @p row at the back. False with no room, with the error in
    /// @p refused and the row left out.
    bool push(const T& row, TaskRefusals& refused) {
        if (end_ == rows_.size() && !make_room(refused)) return false;
        rows_[end_++] = row;
        return true;
    }
    void pop_front() { ++first_; }
    void pop_back() { --end_; }
    void clear() { first_ = end_ = 0; }
    bool empty() const { return first_ == end_; }
    const T& front() const { return rows_[first_]; }
    const T& back() const { return rows_[end_ - 1]; }
    /// The row @p i after the front.
    T& operator[](std::size_t i) { return rows_[first_ + i]; }
    /// The memory of the rows and of the room for more.
    std::size_t bytes() const { return rows_.capacity() * sizeof(T); }

   private:
    // Apart from push(), so that one is short enough to inline.
    DFTRACER_UTILS_NOINLINE bool make_room(TaskRefusals& refused) {
        // The rows that left make room once they are half of the list.
        if (first_ > 0 && first_ >= end_ - first_) {
            std::copy(rows_.data() + first_, rows_.data() + end_, rows_.data());
            end_ -= std::exchange(first_, 0);
            return true;
        }
        if (!refused.granted(rows_.try_resize(end_ + 1))) return false;
        rows_.resize(rows_.capacity());
        return true;
    }

    // The rows are at [first_, end_), the rest is room.
    dstd::RawBuffer<T> rows_;
    std::size_t first_ = 0;
    std::size_t end_ = 0;
};

/// FRAME_MIN and FRAME_MAX over a window that slides forward: the positions
/// that can still be the extreme, best first. A row that enters pops the
/// positions `beats` says it beats; whether that includes an equal value
/// decides if the front is the first or the last of the equal extremes.
class SlidingExtreme {
   public:
    /// `beats(back)` is true when the entering row removes position `back`.
    /// With no room `refused` gets the error, and the row is left out.
    template <class Beats>
    void enter(std::int64_t pos, TaskRefusals& refused, Beats&& beats) {
        while (!rows_.empty() && beats(rows_.back())) rows_.pop_back();
        rows_.push(pos, refused);
    }
    /// Drops the positions before `lo`, which left the window.
    void drop_before(std::int64_t lo) {
        while (!empty() && best() < lo) rows_.pop_front();
    }
    void clear() { rows_.clear(); }
    bool empty() const { return rows_.empty(); }
    std::int64_t best() const { return rows_.front(); }

   private:
    SlidingRows<std::int64_t> rows_;
};

/// DELTA of two 64-bit cells, exact: the difference of two cells of a 64-bit
/// type passes int64, so it is kept in 128 bits and the caller rounds it once
/// into the float the column's difference type gives. A delta is null when the
/// row or the one before it is null.
inline Wide delta_exact(std::int64_t cur, std::int64_t prev) {
    return static_cast<Wide>(cur) - static_cast<Wide>(prev);
}
inline Wide delta_exact(std::uint64_t cur, std::uint64_t prev) {
    return static_cast<Wide>(cur) - static_cast<Wide>(prev);
}
inline double delta_f64(double cur, double prev) { return cur - prev; }

/// LAG by `n` rows of a group: the cell `n` rows back. A cell is whatever the
/// caller carries (a row position, a value and its presence).
template <class Cell>
struct Lag {
    /// Room for `n` cells, which the caller owns. None for an `n` of 0.
    Cell* ring = nullptr;
    std::int64_t seen = 0;

    /// Feeds the next row's cell. True, with the cell `n` rows back in `out`,
    /// when the group has that many rows before this one.
    bool step(std::int64_t n, const Cell& in, Cell& out) {
        if (n == 0) {
            out = in;
            return true;
        }
        Cell& slot = ring[static_cast<std::size_t>(seen % n)];
        const bool have = seen >= n;
        if (have) out = slot;
        slot = in;
        ++seen;
        return have;
    }
};

/// LEAD / LAG by position: the position `n` rows after `local` (before it for
/// a negative `n`) in a partition of `size` rows, or -1 outside it.
inline std::int64_t offset_position(std::int64_t local, std::int64_t size,
                                    std::int64_t n) {
    const std::int64_t at = local + n;
    return at >= 0 && at < size ? at : -1;
}

/// FILL_FORWARD: the last present cell so far.
template <class Cell>
struct FillForward {
    bool has = false;
    Cell last{};

    /// Feeds one row; true, with the cell to output in `out`, once a present
    /// one has been seen.
    bool step(bool present, const Cell& in, Cell& out) {
        if (present) {
            last = in;
            has = true;
        }
        if (has) out = last;
        return has;
    }
};

}  // namespace dftracer::utils::dataframe::steps

#endif  // DFTRACER_UTILS_DATAFRAME_KERNELS_RUNNING_H
