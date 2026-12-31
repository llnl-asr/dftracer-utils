// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/key_table.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/internal/value_key.h>
#include <dftracer/utils/dataframe/kernels/running.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazy/hash_arena.h>
#include <dftracer/utils/dataframe/lazy/numeric.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/fmt.h>
#include <dftracer/utils/memory/arena.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <memory>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// A value of a group's column and whether it is present.
struct RingCell {
    std::uint64_t bits = 0;
    std::uint8_t ok = 0;
};

// The state of one value column in one group: the step of the transform's
// kind (the kind and the column's class say which member is live) and what the
// steps that look at the row before need.
struct TransformCell {
    union Step {
        Step() {}  // start() constructs the member a kind and class use
        steps::Extreme ext;
        steps::SumI64 sum_i;
        steps::SumU64 sum_u;
        steps::SumF64 sum_f;
        steps::SumF32 sum_f32;
        steps::Prod prod;
        steps::ProdF32 prod_f32;
        steps::ProdI64 prod_i;
        steps::ProdU64 prod_u;
        steps::FillForward<std::uint64_t> fill;
    } step;
    std::uint64_t last = 0;  // the previous row's value
    std::int64_t seen = 0;   // rows of the group so far
    bool last_ok = false;    // the previous row is present
};
static_assert(sizeof(TransformCell::Step) <= 16,
              "a step of the group transform grew past 16 bytes");

// The group-wise transforms over numeric columns, one morsel at a time: each
// group keeps its state (an accumulator, the previous row, a ring of the last
// `n` rows) across morsels. The results are those of the window plan the
// transform otherwise composes, including its null handling: a null input gives
// a null output for the running ops, which skip it, and so a NaN one under
// NanRule::Missing.
class GroupTransformCore {
   public:
    GroupTransformCore(GroupwiseOp kind, std::int64_t shift, NanRule nan,
                       dstd::Vector<std::size_t> in,
                       dstd::Vector<TypeId> declared)
        : kind_(kind),
          shift_(shift),
          skips_nan_(nan == NanRule::Missing),
          in_(std::move(in)),
          declared_(std::move(declared)),
          ring_room_(shift > 0 ? dstd::make_unique<memory::Arena>(
                                     "group transform rings")
                               : nullptr) {}

    // `gid[r]` is the group of row r; `starts[r]`, when given, restarts that
    // group's state before the row (a sorted stream reuses one group id).
    dstd::Result<dstd::Vector<Series>> run(dstd::Span<const Series> cols,
                                           std::int64_t rows,
                                           const std::int32_t* gid,
                                           const std::uint8_t* starts) {
        dstd::Vector<Series> out;
        const auto n = static_cast<std::size_t>(rows);
        if (kind_ == GroupwiseOp::CumCount) {
            DFTRACER_UTILS_TRY(BufferView data,
                               try_make_buffer(n * sizeof(std::int64_t)));
            auto* const v = reinterpret_cast<std::int64_t*>(writable(data));
            DFTRACER_UTILS_TRY_VOID(ensure(gid, rows));
            for (std::size_t r = 0; r < n; ++r) {
                const auto g = static_cast<std::size_t>(gid[r]);
                if (starts && starts[r]) counts_[g] = 0;
                v[r] = counts_[g]++;
            }
            out.push_back(flat_over(TypeId::Int64, std::move(data), rows));
            return out;
        }
        classes_.resize(in_.size());
        is_f32_.resize(in_.size());
        for (std::size_t c = 0; c < in_.size(); ++c) {
            if (!num_class(cols[in_[c]].type(), classes_[c]))
                dstd::fatal("group transform: a non-numeric column");
            is_f32_[c] = cols[in_[c]].type() == TypeId::Float32;
        }
        DFTRACER_UTILS_TRY_VOID(ensure(gid, rows));
        for (std::size_t c = 0; c < in_.size(); ++c) {
            const NumClass cls = classes_[c];
            DFTRACER_UTILS_TRY(const NumCells cells, read_cells(cols[in_[c]]));
            DFTRACER_UTILS_TRY(NumCells made, NumCells::try_make(n));
            NumClass produced = cls;
            bool is_done = false;
            if (!starts) {
                DFTRACER_UTILS_TRY(
                    is_done,
                    run_chunked(c, cls, cells, gid, rows, made.bits.data(),
                                made.ok.data(), produced));
            }
            if (is_done) {
                DFTRACER_UTILS_TRY(Series column,
                                   make_numeric(made, produced, declared_[c]));
                out.push_back(std::move(column));
                continue;
            }
            for (std::size_t r = 0; r < n; ++r) {
                const auto g = static_cast<std::size_t>(gid[r]);
                TransformCell& st = cell(g, c);
                if (starts && starts[r]) {
                    st = TransformCell{};
                    start(st, c);
                    if (shift_ > 0) ring_of(g, c).seen = 0;
                }
                produced = step(st, g, c, cls, cells.bits[r], cells.ok[r] != 0,
                                made.bits[r], made.ok[r]);
            }
            DFTRACER_UTILS_TRY(Series column,
                               make_numeric(made, produced, declared_[c]));
            out.push_back(std::move(column));
        }
        return out;
    }

   private:
    // Rows of a chunk of the parallel pass.
    static constexpr std::int64_t CHUNK_ROWS = std::int64_t{1} << 16;

    // The groups of a chunk of the parallel pass, each with its state.
    struct Part {
        dstd::RawBuffer<std::int32_t> group;
        dstd::RawBuffer<TransformCell> state;
        NumClass produced = NumClass::Signed;
    };

    // The kinds whose state a chunk can start fresh and then combine with
    // the state its groups enter with.
    static bool chunkable(GroupwiseOp kind) {
        switch (kind) {
            case GroupwiseOp::CumSum:
            case GroupwiseOp::CumProd:
            case GroupwiseOp::CumMax:
            case GroupwiseOp::CumMin:
            case GroupwiseOp::Diff:
            case GroupwiseOp::FFill:
                return true;
            default:
                return false;
        }
    }

    // Column `c` of a batch in parallel. Each chunk of rows first runs from
    // fresh group states to find each group's end state; one pass in chunk
    // order then gives every chunk the states its groups enter with, and each
    // chunk runs its rows again from those. The rows get what one pass in row
    // order gives. False, with no state changed, for a small batch, more
    // groups than per-chunk tables can hold, or a float sum or product.
    dstd::Result<bool> run_chunked(std::size_t c, NumClass cls,
                                   const NumCells& cells,
                                   const std::int32_t* gid, std::int64_t n,
                                   std::uint64_t* ob, std::uint8_t* ook,
                                   NumClass& produced) {
        // A float product of a chunk can overflow or vanish where the row
        // order does not (0 * inf), and a float running sum adds in row order
        // (a Float32 one with Kahan compensation, as pandas does), so both
        // keep the row loop.
        if (!chunkable(kind_) || n < 2 * CHUNK_ROWS ||
            !parallel_backend_installed() ||
            ((kind_ == GroupwiseOp::CumProd || kind_ == GroupwiseOp::CumSum) &&
             cls == NumClass::Float))
            return false;
        const std::int64_t chunks = (n + CHUNK_ROWS - 1) / CHUNK_ROWS;
        const std::size_t groups = counts_.size();
        if (static_cast<std::uint64_t>(chunks) * groups >
            static_cast<std::uint64_t>(n))
            return false;
        dstd::Vector<Part> parts(static_cast<std::size_t>(chunks));
        // Per chunk, the slot of each group in its Part, -1 before its row.
        DFTRACER_UTILS_TRY(auto slot,
                           Scratch<std::int32_t>::try_make(
                               static_cast<std::size_t>(chunks) * groups));
        TaskRefusals refused;
        auto pass = [&](bool first) {
            parallel_for(chunks, 1, [&](std::int64_t kb, std::int64_t ke) {
                for (std::int64_t k = kb; k < ke && !refused.is_set(); ++k) {
                    Part& p = parts[static_cast<std::size_t>(k)];
                    std::int32_t* sk =
                        slot.data() + static_cast<std::size_t>(k) * groups;
                    if (first) std::fill(sk, sk + groups, -1);
                    const std::int64_t lo = k * CHUNK_ROWS;
                    const std::int64_t hi = std::min(n, lo + CHUNK_ROWS);
                    std::uint64_t scratch = 0;
                    std::uint8_t scratch_ok = 1;
                    if (first && light_first_pass()) {
                        end_states(p, sk, c, cls, cells, gid, lo, hi, refused);
                        continue;
                    }
                    for (std::int64_t r = lo; r < hi; ++r) {
                        const auto g = static_cast<std::size_t>(gid[r]);
                        TransformCell* const st =
                            chunk_state(p, sk, c, gid[r], refused);
                        if (!st) return;
                        const auto i = static_cast<std::size_t>(r);
                        p.produced =
                            step(*st, g, c, cls, cells.bits[i],
                                 cells.ok[i] != 0, first ? scratch : ob[r],
                                 first ? scratch_ok : ook[r]);
                    }
                }
            });
        };
        pass(true);
        DFTRACER_UTILS_TRY_VOID(refused.result());
        for (Part& p : parts) {
            for (std::size_t j = 0; j < p.group.size(); ++j) {
                TransformCell& entering =
                    cell(static_cast<std::size_t>(p.group[j]), c);
                const TransformCell end = p.state[j];
                p.state[j] = entering;
                combine(entering, end, cls);
            }
        }
        pass(false);
        produced = parts.back().produced;
        return true;
    }

    // Whether the first pass can find a chunk's end states without the full
    // step: a difference needs each group's last row, a sum its total.
    bool light_first_pass() const {
        return kind_ == GroupwiseOp::Diff || kind_ == GroupwiseOp::CumSum;
    }

    // Starts group `id` in a chunk's Part at its first row. Its slot, or -1
    // when there is no room for it.
    DFTRACER_UTILS_NOINLINE std::int32_t add_chunk_group(
        Part& p, std::size_t c, std::int32_t id, TaskRefusals& refused) const {
        const auto at = static_cast<std::int32_t>(p.group.size());
        TransformCell fresh{};
        start(fresh, c);
        return refused.push(p.group, id) && refused.push(p.state, fresh) ? at
                                                                         : -1;
    }

    // The state of group `id` in a chunk's Part, null when there is no room for
    // it. Only the first row of a group goes to the cold start above.
    DFTRACER_UTILS_ALWAYS_INLINE TransformCell* chunk_state(
        Part& p, std::int32_t* sk, std::size_t c, std::int32_t id,
        TaskRefusals& refused) const {
        std::int32_t& at = sk[static_cast<std::size_t>(id)];
        if (at < 0) [[unlikely]] {
            at = add_chunk_group(p, c, id, refused);
            if (at < 0) return nullptr;
        }
        return &p.state[static_cast<std::size_t>(at)];
    }

    // The end states of the rows [lo, hi) of a chunk for a kind that
    // light_first_pass names, as the full step would leave them.
    void end_states(Part& p, std::int32_t* sk, std::size_t c, NumClass cls,
                    const NumCells& cells, const std::int32_t* gid,
                    std::int64_t lo, std::int64_t hi,
                    TaskRefusals& refused) const {
        for (std::int64_t r = lo; r < hi; ++r) {
            TransformCell* const found = chunk_state(p, sk, c, gid[r], refused);
            if (!found) return;
            TransformCell& st = *found;
            const auto i = static_cast<std::size_t>(r);
            if (kind_ == GroupwiseOp::Diff) {
                st.last = cells.bits[i];
                st.last_ok = cells.ok[i] != 0;
                ++st.seen;
            } else if (cells.ok[i] == 0) {
                continue;
            } else if (cls == NumClass::Signed) {
                st.step.sum_i.add(static_cast<std::int64_t>(cells.bits[i]));
            } else if (cls == NumClass::Unsigned) {
                st.step.sum_u.add(cells.bits[i]);
            } else {
                st.step.sum_f.add(dstd::bits_double(cells.bits[i]));
            }
        }
    }

    // `into`, the state of a group before a chunk, after the chunk's rows
    // that ended in `end` (run from a fresh state).
    void combine(TransformCell& into, const TransformCell& end,
                 NumClass cls) const {
        TransformCell::Step& a = into.step;
        const TransformCell::Step& b = end.step;
        const bool smallest = kind_ == GroupwiseOp::CumMin;
        switch (kind_) {
            case GroupwiseOp::CumSum:
                if (cls == NumClass::Signed) {
                    a.sum_i.merge(b.sum_i);
                } else if (cls == NumClass::Unsigned) {
                    a.sum_u.merge(b.sum_u);
                } else {
                    a.sum_f.merge(b.sum_f);
                }
                break;
            case GroupwiseOp::CumProd:
                if (cls == NumClass::Signed)
                    a.prod_i.mul(b.prod_i.acc);
                else if (cls == NumClass::Unsigned)
                    a.prod_u.mul(b.prod_u.acc);
                else
                    a.prod.mul(b.prod.acc);
                break;
            case GroupwiseOp::CumMax:
            case GroupwiseOp::CumMin:
                if (!b.ext.has) break;
                if (cls == NumClass::Signed)
                    a.ext.offer_i(b.ext.value.i, smallest);
                else if (cls == NumClass::Unsigned)
                    a.ext.offer_u(b.ext.value.u, smallest);
                else
                    a.ext.offer_f(b.ext.value.d, smallest);
                break;
            case GroupwiseOp::FFill:
                if (b.fill.has) a.fill = b.fill;
                break;
            default:
                break;
        }
        if (end.seen > 0) {
            into.last = end.last;
            into.last_ok = end.last_ok;
        }
        into.seen += end.seen;
    }

    // Gives each group of the `rows` ids at `gid` its state.
    dstd::Result<void> ensure(const std::int32_t* gid, std::int64_t rows) {
        const std::int32_t top = parallel_reduce<std::int32_t>(
            rows, std::int64_t{1} << 16, -1,
            [&](std::int64_t b, std::int64_t e) {
                std::int32_t m = -1;
                for (std::int64_t r = b; r < e; ++r) m = std::max(m, gid[r]);
                return m;
            },
            [](std::int32_t a, std::int32_t b) { return std::max(a, b); });
        const auto groups = static_cast<std::size_t>(top + 1);
        return groups > counts_.size() ? grow(groups) : dstd::Result<void>{};
    }

    // A new group gets every cell's step member constructed once, so a row
    // never checks. A refusal ends the transform, so no state is put back.
    dstd::Result<void> grow(std::size_t groups) {
        const std::size_t known = counts_.size();
        DFTRACER_UTILS_TRY_VOID(counts_.try_resize(groups));
        std::fill(counts_.begin() + known, counts_.end(), 0);
        const std::size_t before = known * in_.size();
        const std::size_t cells = groups * in_.size();
        DFTRACER_UTILS_TRY_VOID(cells_.try_resize(cells));
        for (std::size_t i = before; i < cells; ++i) {
            cells_[i] = TransformCell{};
            start(cells_[i], i % in_.size());
        }
        if (shift_ <= 0 || cells == before) return {};
        const auto length = static_cast<std::size_t>(shift_);
        DFTRACER_UTILS_TRY_VOID(rings_.try_resize(cells));
        const std::size_t bytes = dstd::bits::mul_sat(
            dstd::bits::mul_sat(cells - before, length), sizeof(RingCell));
        auto* const room = static_cast<RingCell*>(
            ring_room_->try_allocate(bytes, alignof(RingCell)));
        if (room == nullptr) return dstd::no_memory(bytes);
        for (std::size_t i = before; i < cells; ++i)
            rings_[i] = {room + (i - before) * length};
        return {};
    }
    TransformCell& cell(std::size_t g, std::size_t c) {
        return cells_[g * in_.size() + c];
    }
    steps::Lag<RingCell>& ring_of(std::size_t g, std::size_t c) {
        return rings_[g * in_.size() + c];
    }

    // Constructs the member of `st.step` that this kind and column `c` use.
    void start(TransformCell& st, std::size_t c) const {
        const NumClass cls = classes_[c];
        TransformCell::Step& s = st.step;
        switch (kind_) {
            case GroupwiseOp::CumSum:
                if (cls == NumClass::Signed)
                    std::construct_at(&s.sum_i);
                else if (cls == NumClass::Unsigned)
                    std::construct_at(&s.sum_u);
                else if (is_f32_[c])
                    std::construct_at(&s.sum_f32);
                else
                    std::construct_at(&s.sum_f);
                break;
            case GroupwiseOp::CumProd:
                if (cls == NumClass::Signed)
                    std::construct_at(&s.prod_i);
                else if (cls == NumClass::Unsigned)
                    std::construct_at(&s.prod_u);
                else if (is_f32_[c])
                    std::construct_at(&s.prod_f32);
                else
                    std::construct_at(&s.prod);
                break;
            case GroupwiseOp::CumMax:
            case GroupwiseOp::CumMin:
                std::construct_at(&s.ext);
                break;
            case GroupwiseOp::FFill:
                std::construct_at(&s.fill);
                break;
            default:
                break;
        }
    }

    // One row of one column; returns the class of the value it produced. The
    // kernels are the shared steps; what stays here is the window plan's
    // post-step: a null input gives a null output for the running ops and a
    // NaN that they skip a NaN one.
    NumClass step(TransformCell& st, std::size_t g, std::size_t c, NumClass cls,
                  std::uint64_t b, bool ok, std::uint64_t& out,
                  std::uint8_t& out_ok) {
        const double x = cls == NumClass::Float ? dstd::bits_double(b) : 0.0;
        const bool skips = std::isnan(x) && skips_nan_;
        TransformCell::Step& s = st.step;
        switch (kind_) {
            case GroupwiseOp::CumSum: {
                if (!ok) {
                    out_ok = 0;
                    return cls;
                }
                if (cls == NumClass::Signed) {
                    s.sum_i.add(static_cast<std::int64_t>(b));
                    out_ok = s.sum_i.fits();
                    out = static_cast<std::uint64_t>(s.sum_i.acc);
                } else if (cls == NumClass::Unsigned) {
                    s.sum_u.add(b);
                    out_ok = s.sum_u.fits();
                    out = s.sum_u.acc;
                } else if (skips) {
                    out = b;
                } else if (is_f32_[c]) {
                    s.sum_f32.add(x);
                    out = dstd::double_bits(static_cast<double>(s.sum_f32.acc));
                } else {
                    s.sum_f.add(x);
                    out = dstd::double_bits(s.sum_f.total());
                }
                return cls;
            }
            case GroupwiseOp::CumProd: {
                if (!ok) {
                    out_ok = 0;
                    return cls;
                }
                if (cls == NumClass::Signed) {
                    s.prod_i.mul(static_cast<std::int64_t>(b));
                    out = static_cast<std::uint64_t>(s.prod_i.acc);
                } else if (cls == NumClass::Unsigned) {
                    s.prod_u.mul(b);
                    out = s.prod_u.acc;
                } else if (skips) {
                    out = b;
                } else if (is_f32_[c]) {
                    s.prod_f32.mul(x);
                    out =
                        dstd::double_bits(static_cast<double>(s.prod_f32.acc));
                } else {
                    s.prod.mul(x);
                    out = dstd::double_bits(s.prod.acc);
                }
                return cls;
            }
            case GroupwiseOp::CumMax:
            case GroupwiseOp::CumMin: {
                if (!ok) {
                    out_ok = 0;
                    return cls;
                }
                const bool smallest = kind_ == GroupwiseOp::CumMin;
                if (cls == NumClass::Signed) {
                    s.ext.offer_i(static_cast<std::int64_t>(b), smallest);
                    out = static_cast<std::uint64_t>(s.ext.value.i);
                } else if (cls == NumClass::Unsigned) {
                    s.ext.offer_u(b, smallest);
                    out = s.ext.value.u;
                } else if (skips) {
                    out = b;
                } else {
                    s.ext.offer_f(x, smallest);
                    out = dstd::double_bits(s.ext.value.d);
                }
                return cls;
            }
            case GroupwiseOp::Shift: {
                if (shift_ == 0) {
                    out = b;
                    out_ok = ok ? 1 : 0;
                    return cls;
                }
                RingCell back;
                const RingCell in{b, static_cast<std::uint8_t>(ok ? 1 : 0)};
                if (ring_of(g, c).step(shift_, in, back) && back.ok)
                    out = back.bits;
                else
                    out_ok = 0;
                return cls;
            }
            case GroupwiseOp::Diff: {
                const bool have = st.seen > 0 && st.last_ok && ok;
                const std::uint64_t prev = st.last;
                st.last = b;
                st.last_ok = ok;
                ++st.seen;
                if (!have) {
                    out_ok = 0;
                    return NumClass::Float;
                }
                // A difference is the column's difference type, a float: the
                // exact difference of two cells is rounded once when the
                // column is written.
                if (cls == NumClass::Float) {
                    out = dstd::double_bits(
                        steps::delta_f64(x, dstd::bits_double(prev)));
                    return NumClass::Float;
                }
                const steps::Wide d =
                    cls == NumClass::Signed
                        ? steps::delta_exact(static_cast<std::int64_t>(b),
                                             static_cast<std::int64_t>(prev))
                        : steps::delta_exact(b, prev);
                out = dstd::double_bits(dstd::int128_cast<double>(d));
                return NumClass::Float;
            }
            case GroupwiseOp::FFill: {
                if (!s.fill.step(ok && !skips, b, out)) {
                    // Nothing to fill with: a NaN keeps a NaN, a null a null.
                    out = b;
                    out_ok = ok ? 1 : 0;
                }
                return cls;
            }
            default:
                dstd::fatal("group transform: an unsupported kind");
        }
    }

    GroupwiseOp kind_;
    std::int64_t shift_;
    bool skips_nan_;
    dstd::Vector<std::size_t> in_;
    dstd::Vector<TypeId> declared_;
    dstd::Vector<NumClass> classes_;
    dstd::Vector<std::uint8_t> is_f32_;
    dstd::RawBuffer<std::int64_t> counts_;
    dstd::RawBuffer<TransformCell> cells_;
    dstd::RawBuffer<steps::Lag<RingCell>> rings_;
    // The cells of the rings of a shift.
    dstd::UniquePtr<memory::Arena> ring_room_;
};

// A float key groups by value: negative zero is zero and every NaN is one
// value. `bits` are the bits of the double.
inline std::uint64_t canonical_float_bits(std::uint64_t bits) {
    double v = dstd::bits_double(bits);
    if (v == 0) v = 0.0;
    if (std::isnan(v)) v = std::numeric_limits<double>::quiet_NaN();
    return dstd::double_bits(v);
}

// Rows grouped on one numeric key column with no key string, for tests to see
// that the fast path ran.
std::atomic<std::uint64_t> g_single_numeric_key_rows{0};

// Gives each row of the key columns a group id (hash mode) or marks the rows
// that start a run of equal keys (sorted mode). Up to four numeric key columns
// and one string key column are grouped on the cell values with no key string;
// any other keys build one. Floats group by value: negative zero is zero and
// every NaN is one value. A null is its own value.
class GroupKeys {
   public:
    /// `names` are those of the key columns, for @ref meet.
    GroupKeys(dstd::Vector<dstd::String> names, bool sorted)
        : names_(std::move(names)), sorted_(sorted) {}

    std::size_t groups() const { return static_cast<std::size_t>(groups_); }

    /// Gives `cols`, the key columns of the next `rows` rows, the types that
    /// all batches so far join to, and the groups so far the keys of these
    /// types. An error that names the column when a group cannot be told.
    dstd::Result<void> meet(dstd::Vector<Series>& cols, std::int64_t rows) {
        if (columns_.empty())
            for (const dstd::String& name : names_) {
                DFTRACER_UTILS_TRY(Series none, null_keys(0));
                columns_.push_back({JoinedColumn(name), std::move(none)});
            }
        dstd::Vector<Series> before, now;
        dstd::Vector<std::size_t> moved;
        for (std::size_t c = 0; c < cols.size(); ++c) {
            Column& column = columns_[c];
            before.push_back(column.keyed.share());
            const auto is_moved = column.take(cols[c]);
            if (!is_moved.has_value()) return is_moved.error();
            if (*is_moved) moved.push_back(c);
            now.push_back(column.keyed.share());
        }
        DFTRACER_UTILS_TRY(cols, key_cells(cols, rows));
        const Path last = path_;
        path_ = path_of(now);
        if (groups_ == 0) return {};
        // The null of one column is its own group on each path but for Text.
        const bool has_only_null = groups_ == 1 && null_id_ == 0;
        if (last != Path::Text && moved.empty() &&
            (path_ == last || (has_only_null && path_ != Path::Text)))
            return {};
        path_ = Path::Text;
        if (last != Path::Text)
            DFTRACER_UTILS_TRY_VOID(keys_to_text(before, last));
        if (moved.empty()) return {};
        return move_groups(before, moved);
    }

    /// The end of a stream, or the error of a key column whose parts of nulls
    /// have no one type or no type with a key.
    MorselResult finish() const {
        for (const Column& c : columns_) {
            if (auto one = c.joined.check(); !one) return one.error();
            if (auto keyed = require_key(c.joined); !keyed)
                return keyed.error();
        }
        return dstd::nullopt;
    }

    // `gid` gets the id of each row (hash mode), `starts` a 1 for each row
    // that starts a run (sorted mode). Each has `rows` entries.
    dstd::Result<void> add(dstd::Span<const Series> cols, std::int64_t rows,
                           std::int32_t* gid, std::uint8_t* starts) {
        const auto n = static_cast<std::size_t>(rows);
        switch (columns_.empty() ? path_of(cols) : path_) {
            case Path::Word:
                return add_numeric1(cols[0], n, gid, starts);
            case Path::Wide:
                return add_numeric(cols, n, gid, starts);
            case Path::Bytes:
                return add_bytes(cols[0], n, gid, starts);
            case Path::Text:
                break;
        }
        return add_text(cols, n, gid, starts);
    }

   private:
    static constexpr std::size_t MAX_NUMERIC = 4;

    // Word 0 has a bit for each null, and the others the values.
    struct Wide {
        std::array<std::uint64_t, MAX_NUMERIC + 1> w{};
        bool operator==(const Wide& o) const { return w == o.w; }
        dstd::StringView bytes(std::size_t columns) const {
            return {reinterpret_cast<const char*>(w.data()),
                    (columns + 1) * sizeof(w[0])};
        }
        std::uint64_t hash(std::size_t columns) const {
            std::uint64_t h = 0;
            for (std::size_t i = 0; i <= columns; ++i)
                h = dstd::hash::splitmix64(h ^ w[i]);
            return h;
        }
    };

    // How the rows of a batch find their groups: by one 64-bit value, by up to
    // four of them, by the bytes of one cell or by a key string.
    enum class Path : std::uint8_t { Word, Wide, Bytes, Text };

    static Path path_of(dstd::Span<const Series> cols) {
        NumClass cls = NumClass::Signed;
        const bool are_numbers = std::ranges::all_of(
            cols, [&](const Series& c) { return num_class(c.type(), cls); });
        if (are_numbers && !cols.empty() && cols.size() <= MAX_NUMERIC)
            return cols.size() == 1 ? Path::Word : Path::Wide;
        return cols.size() == 1 &&
                       value_domain(cols[0].type()) == ValueDomain::Bytes
                   ? Path::Bytes
                   : Path::Text;
    }

    // A key column over all batches, and what its keys as floats lost of the
    // cells. A JSON column tells apart what they do not.
    struct Column {
        JoinedColumn joined;
        // No rows of the type that the keys of the values so far have.
        Series keyed;
        bool has_values = false;
        // Whether each value so far was plain text. Nulls can make the joined
        // column JSON, or no more, which does not tell its keys apart.
        bool is_text = true;
        bool has_moved_field = false;
        bool has_minus_zero = false;
        bool has_integers = false;
        bool has_rounded = false;

        // Takes the next part and gives it the type of the keys. Whether the
        // keys of the values so far have another type now. Nulls change none.
        dstd::Result<bool> take(Series& part) {
            DFTRACER_UTILS_TRY(const bool is_moved, joined.add(part));
            has_moved_field |= is_moved && has_values;
            if (auto one = joined.check(false); !one) return one.error();
            if (part.null_count() == part.length()) return false;
            const bool is_first = !std::exchange(has_values, true);
            is_text = is_text && !part.is_json() &&
                      narrow_varwidth_type(part.type()) == TypeId::String;
            if (is_text) {
                if (is_first) {
                    DFTRACER_UTILS_TRY(keyed, try_null_column_like(part, 0));
                }
                return false;
            }
            note(part);
            auto cells = joined.cells(part);
            if (!cells) return cells.error();
            part = std::move(*cells);
            const Series before = std::move(keyed);
            keyed = joined.like().share();
            // A struct may get a new field, which its keys do not have.
            return !is_first && before.data_type() != keyed.data_type() &&
                   (before.type() != TypeId::Struct || has_moved_field);
        }

        // Notes the cells of `part`, which get the joined type.
        void note(const Series& part) {
            const TypeId type = part.type();
            if (!is_float_id(joined.like().type())) return;
            if (is_float_id(type)) {
                has_minus_zero = has_minus_zero || may_have_minus_zero(part);
                return;
            }
            has_integers = true;
            for (std::int64_t i = 0; !has_rounded && i < part.length(); ++i) {
                if (part.is_null(i)) continue;
                const std::uint64_t bits = cell_u64(part.handle(), i);
                const NumberKey own =
                    type == TypeId::Uint64
                        ? number_key(bits)
                        : NumberKey{NumberKey::Kind::Int, bits};
                const NumberKey real = number_key(
                    own.kind == NumberKey::Kind::Uint
                        ? static_cast<double>(bits)
                        : static_cast<double>(static_cast<std::int64_t>(bits)));
                has_rounded = real.kind != own.kind || real.bits != own.bits;
            }
        }

        // Whether two cells of one of `keys`, floats, can have two JSON texts.
        bool is_ambiguous(const Series& keys) const {
            if (has_rounded) return true;
            for (std::int64_t i = 0; i < keys.length(); ++i) {
                if (keys.is_null(i)) continue;
                const double v = read_f64(keys, i);
                if (v == 0 && has_minus_zero) return true;
                const NumberKey key = number_key(v);
                if (!has_integers || key.kind == NumberKey::Kind::Float ||
                    key.kind == NumberKey::Kind::NaN)
                    continue;
                const dstd::String own =
                    key.kind == NumberKey::Kind::Uint
                        ? dstd::to_string(key.bits)
                        : dstd::to_string(static_cast<std::int64_t>(key.bits));
                if (own != json::double_text(v)) return true;
            }
            return false;
        }
    };

    using KeyLength = std::uint32_t;

    // Appends cell `i` of `c` to a key string: '\0' for a null of any type.
    // Else '\1', the length of a struct as for bytes, and the cell.
    static void append_key_cell(dstd::String& key, const Series& c,
                                std::int64_t i, KeyRefusal& refusal) {
        if (c.type() != TypeId::Struct || c.is_null(i))
            return append_cell(key, c, i, refusal);
        key.push_back('\1');
        const std::size_t at = key.size();
        key.append(sizeof(KeyLength), '\0');
        append_cell(key, c, i, refusal);
        const auto size =
            static_cast<KeyLength>(key.size() - at - sizeof(KeyLength));
        std::memcpy(key.data() + at, &size, sizeof(size));
    }

    // Splits the first cell, one of a column like `like`, off `key`. Empty when
    // `key` ends before the cell does.
    static dstd::StringView split_cell(dstd::StringView& key,
                                       const Series& like) {
        std::size_t size = 1;
        if (!key.empty() && key.front() != '\0') {
            const TypeId type = like.type();
            const bool has_length = type == TypeId::Struct ||
                                    value_domain(type) == ValueDomain::Bytes;
            KeyLength length = 0;
            if (has_length && key.size() > sizeof(length))
                std::memcpy(&length, key.data() + 1, sizeof(length));
            size += has_length ? sizeof(length) + length : cell_width(type);
        }
        if (size > key.size()) return {};
        const dstd::StringView cell = key.substr(0, size);
        key.remove_prefix(size);
        return cell;
    }

    static std::size_t cell_width(TypeId type) {
        return type == TypeId::Bool ? 1 : byte_width(type).value_or(0);
    }

    // The group of `key` in texts_, a new one for a key that is not there.
    // Negative when there is no room for it.
    std::int32_t text_group(std::uint64_t hash, dstd::StringView key) {
        const std::int32_t known = texts_->insert(hash, key);
        if (known == HashArena::NEW) return groups_++;
        // The null of the Bytes path is a group with no key.
        return known + (null_id_ >= 0 && known >= null_id_ ? 1 : 0);
    }
    std::int32_t text_group(dstd::StringView key) {
        return text_group(dstd::hash::xxh3_64(key), key);
    }
    std::int32_t word_group(std::uint64_t bits) {
        const std::int32_t known = words_.try_find_or_add(bits, groups_);
        return known == words_.NEW ? groups_++ : known;
    }
    std::int32_t null_group() {
        if (null_id_ < 0) null_id_ = groups_++;
        return null_id_;
    }
    dstd::Error no_room_for_texts() const {
        return dstd::no_memory(texts_->bytes());
    }

    // The key of each group in texts_.
    dstd::Result<Scratch<dstd::StringView>> texts_by_group() const {
        DFTRACER_UTILS_TRY(auto keys,
                           Scratch<dstd::StringView>::try_make(groups(), {}));
        texts_->for_each([&](dstd::StringView key, std::int32_t id) {
            const bool is_past_null = null_id_ >= 0 && id >= null_id_;
            keys[static_cast<std::size_t>(id) + (is_past_null ? 1 : 0)] = key;
        });
        return keys;
    }

    // Gives the groups so far, which came by `last`, their key strings. `like`
    // has the key columns of the batches so far.
    dstd::Result<void> keys_to_text(dstd::Span<const Series> like, Path last) {
        const auto append_word = [](dstd::String& key, TypeId type,
                                    std::uint64_t bits) {
            const std::size_t width = cell_width(type);
            if (type == TypeId::Float32)
                bits = std::bit_cast<std::uint32_t>(
                    static_cast<float>(dstd::bits_double(bits)));
            key.push_back('\1');
            key.append(reinterpret_cast<const char*>(&bits), width);
        };
        DFTRACER_UTILS_TRY(auto words,
                           Scratch<std::uint64_t>::try_make(groups(), 0));
        words_.for_each([&](std::uint64_t bits, std::int32_t id) {
            words[static_cast<std::size_t>(id)] = bits;
        });
        DFTRACER_UTILS_TRY(const auto texts, texts_by_group());
        auto keyed = dstd::make_unique<HashArena>(pool_);
        dstd::String key;
        for (std::size_t g = 0; g < groups(); ++g) {
            key.clear();
            if (static_cast<std::int32_t>(g) == null_id_) {
                key.push_back('\0');
            } else if (last == Path::Word) {
                append_word(key, like[0].type(), words[g]);
            } else if (last == Path::Wide) {
                Wide wide;
                std::memcpy(wide.w.data(), texts[g].data(), texts[g].size());
                for (std::size_t c = 0; c < like.size(); ++c)
                    if ((wide.w[0] >> c & 1) != 0)
                        key.push_back('\0');
                    else
                        append_word(key, like[c].type(), wide.w[c + 1]);
            } else {
                const auto size = static_cast<KeyLength>(texts[g].size());
                key.push_back('\1');
                key.append(reinterpret_cast<const char*>(&size), sizeof(size));
                key.append(texts[g]);
            }
            if (keyed->insert(dstd::hash::xxh3_64(key), key) ==
                HashArena::REFUSED)
                return dstd::no_memory(keyed->bytes());
        }
        texts_ = std::move(keyed);
        words_ = {};
        null_id_ = -1;
        return {};
    }

    // The column like `like`, with no nested values, that gave the `keys`.
    static dstd::Result<Series> cells_of(
        dstd::Span<const dstd::StringView> keys, const Series& like) {
        constexpr std::size_t HEAD = 1 + sizeof(KeyLength);
        const TypeId type = like.type();
        const bool is_bytes = value_domain(type) == ValueDomain::Bytes;
        const TypeId family = narrow_varwidth_type(type);
        const bool has_offsets =
            family == TypeId::String || family == TypeId::Binary;
        DFTRACER_UTILS_TRY(
            Series out,
            try_null_column_like(like, static_cast<std::int64_t>(keys.size())));
        dftu_series& h = *out.handle();
        DFTRACER_UTILS_TRY(auto texts, Scratch<dstd::StringView>::try_make(
                                           has_offsets ? keys.size() : 0, {}));
        std::uint8_t* data = has_offsets ? nullptr : writable(h.data);
        for (std::size_t i = 0; i < keys.size(); ++i) {
            if (keys[i].front() == '\0') continue;
            const auto bit = static_cast<std::uint8_t>(1U << (i & 7));
            writable(h.validity)[i >> 3] |= bit;
            --h.null_count;
            const dstd::StringView cell = keys[i].substr(is_bytes ? HEAD : 1);
            if (has_offsets)
                texts[i] = cell;
            else if (type != TypeId::Bool)
                std::memcpy(data + i * cell.size(), cell.data(), cell.size());
            else if (cell.front() != '\0')
                data[i >> 3] |= bit;
        }
        if (!has_offsets) return out;
        // The keys of all groups can be more than 32-bit offsets hold.
        DFTRACER_UTILS_TRY(
            Series wide, try_text_column<dstd::StringView>(
                             family == TypeId::String ? TypeId::LargeString
                                                      : TypeId::LargeBinary,
                             dstd::Span<const dstd::StringView>(texts.data(),
                                                                texts.size())));
        wide.handle()->validity = h.validity;
        wide.handle()->null_count = h.null_count;
        return wide;
    }

    // Gives the groups so far the keys of the joined columns. `before` has the
    // columns as they were, and those at `moved` have another type now.
    dstd::Result<void> move_groups(dstd::Span<const Series> before,
                                   dstd::Span<const std::size_t> moved) {
        const auto refuse =
            [&](std::size_t c) -> dstd::Unexpected<dstd::Error> {
            return invalid_argument<
                "over: key column '{}' changes its type from {} to {}, and "
                "rows that were counted have two keys or one where they had "
                "the other, cast it to one type">(
                names_[c], type_name(before[c].type()),
                type_name(columns_[c].joined.like().type()));
        };
        const std::size_t count = groups();
        DFTRACER_UTILS_TRY(const auto texts, texts_by_group());
        dstd::Vector<Scratch<dstd::StringView>> cells;
        for (std::size_t c = 0; c < before.size(); ++c) {
            DFTRACER_UTILS_TRY(auto column,
                               Scratch<dstd::StringView>::try_make(count));
            cells.push_back(std::move(column));
        }
        for (std::size_t g = 0; g < count; ++g) {
            // A longer cell has no length that a key holds.
            if (texts[g].size() > static_cast<std::size_t>(
                                      std::numeric_limits<std::int32_t>::max()))
                return refuse(moved.front());
            dstd::StringView rest = texts[g];
            for (std::size_t c = 0; c < before.size(); ++c) {
                const dstd::StringView cell = split_cell(rest, before[c]);
                if (cell.empty()) return refuse(c);
                cells[c][g] = cell;
            }
            if (!rest.empty()) return refuse(moved.front());
        }
        dstd::Vector<Series> now(before.size());
        for (const std::size_t c : moved) {
            Column& column = columns_[c];
            if (before[c].type() == TypeId::Struct) return refuse(c);
            DFTRACER_UTILS_TRY(const Series keys,
                               cells_of({cells[c].data(), count}, before[c]));
            if (column.joined.like().is_json() && is_float_id(keys.type()) &&
                column.is_ambiguous(keys))
                return refuse(c);
            column.note(keys);
            auto joined = column.joined.cells(keys);
            if (!joined) return joined.error();
            now[c] = joined->materialize();
        }
        auto keyed = dstd::make_unique<HashArena>(pool_);
        KeyRefusal refusal;
        dstd::String key;
        for (std::size_t g = 0; g < count; ++g) {
            key.clear();
            for (std::size_t c = 0; c < before.size(); ++c)
                if (now[c].valid())
                    append_key_cell(key, now[c], static_cast<std::int64_t>(g),
                                    refusal);
                else
                    key.append(cells[c][g]);
            const std::int32_t known =
                keyed->insert(dstd::hash::xxh3_64(key), key);
            if (known == HashArena::REFUSED)
                return dstd::no_memory(keyed->bytes());
            if (known != HashArena::NEW) return refuse(moved.front());
        }
        if (refusal.refused()) return refusal.error();
        texts_ = std::move(keyed);
        return {};
    }

    void start(bool is_start, std::size_t r, std::uint8_t* starts) {
        starts[r] = is_start ? 1 : 0;
        have_last_ = true;
    }

    // One numeric key column: the key is its 64-bit value, with a flag for a
    // null.
    dstd::Result<void> add_numeric1(const Series& col, std::size_t n,
                                    std::int32_t* gid, std::uint8_t* starts) {
        NumClass cls = NumClass::Signed;
        num_class(col.type(), cls);
        DFTRACER_UTILS_TRY(const NumCells cells, read_cells(col));
        const bool is_float = cls == NumClass::Float;
        g_single_numeric_key_rows.fetch_add(n, std::memory_order_relaxed);
        // A long batch is numbered in parallel by value_ids (first-seen
        // order, nulls one value, floats by value); only its distinct values
        // then meet the shared map, in that order, so every id is the one the
        // row-by-row loop gives.
        constexpr std::size_t PARALLEL_ROWS = std::size_t{1} << 16;
        ValueIds local;
        bool is_numbered = false;
        if (!sorted_ && n >= PARALLEL_ROWS &&
            static_cast<std::size_t>(col.length()) == n &&
            parallel_backend_installed()) {
            DFTRACER_UTILS_TRY(is_numbered, value_ids(*col.handle(), local));
        }
        if (is_numbered) {
            IdVector global;
            DFTRACER_UTILS_TRY_VOID(global.try_resize(local.first.size()));
            for (std::size_t k = 0; k < local.first.size(); ++k) {
                const auto r = static_cast<std::size_t>(local.first[k]);
                std::uint64_t bits = cells.bits[r];
                if (is_float) bits = canonical_float_bits(bits);
                global[k] = cells.ok[r] == 0 ? null_group() : word_group(bits);
                if (global[k] < 0) return words_.refusal();
            }
            const std::int32_t* ids = local.ids.data();
            parallel_for(static_cast<std::int64_t>(n), std::int64_t{1} << 16,
                         [&](std::int64_t b, std::int64_t e) {
                             for (std::int64_t r = b; r < e; ++r)
                                 gid[r] =
                                     global[static_cast<std::size_t>(ids[r])];
                         });
            return {};
        }
        for (std::size_t r = 0; r < n; ++r) {
            const bool ok = cells.ok[r] != 0;
            std::uint64_t bits = cells.bits[r];
            if (is_float) bits = canonical_float_bits(bits);
            if (sorted_) {
                start(
                    !have_last_ || ok != last_ok_ || (ok && bits != last_bits_),
                    r, starts);
                last_ok_ = ok;
                last_bits_ = bits;
            } else {
                gid[r] = ok ? word_group(bits) : null_group();
                if (gid[r] < 0) return words_.refusal();
            }
        }
        return {};
    }

    dstd::Result<void> add_numeric(dstd::Span<const Series> cols, std::size_t n,
                                   std::int32_t* gid, std::uint8_t* starts) {
        dstd::Vector<NumCells> cells;
        dstd::Vector<NumClass> cls(cols.size(), NumClass::Signed);
        cells.reserve(cols.size());
        for (std::size_t c = 0; c < cols.size(); ++c) {
            num_class(cols[c].type(), cls[c]);
            DFTRACER_UTILS_TRY(NumCells read, read_cells(cols[c]));
            cells.push_back(std::move(read));
        }
        for (std::size_t r = 0; r < n; ++r) {
            Wide k;
            for (std::size_t c = 0; c < cols.size(); ++c) {
                if (!cells[c].ok[r]) {
                    k.w[0] |= std::uint64_t{1} << c;
                    continue;
                }
                std::uint64_t bits = cells[c].bits[r];
                if (cls[c] == NumClass::Float)
                    bits = canonical_float_bits(bits);
                k.w[c + 1] = bits;
            }
            if (sorted_) {
                start(!have_last_ || !(k == last_wide_), r, starts);
                last_wide_ = k;
            } else {
                gid[r] = text_group(k.hash(cols.size()), k.bytes(cols.size()));
                if (gid[r] < 0) return no_room_for_texts();
            }
        }
        return {};
    }

    dstd::Result<void> add_bytes(const Series& col, std::size_t n,
                                 std::int32_t* gid, std::uint8_t* starts) {
        for (std::size_t r = 0; r < n; ++r) {
            const auto i = static_cast<std::int64_t>(r);
            const bool null = col.is_null(i);
            const dstd::StringView v =
                null ? dstd::StringView() : read_bytes(col, i);
            if (sorted_) {
                const bool same = have_last_ && null == last_null_ &&
                                  (null || v == last_bytes_);
                start(!same, r, starts);
                last_null_ = null;
                if (!null && !same) last_bytes_.assign(v);
            } else {
                gid[r] = null ? null_group() : text_group(v);
                if (gid[r] < 0) return no_room_for_texts();
            }
        }
        return {};
    }

    dstd::Result<void> add_text(dstd::Span<const Series> cols, std::size_t n,
                                std::int32_t* gid, std::uint8_t* starts) {
        KeyRefusal refusal;
        const bool has_struct = std::ranges::any_of(
            cols, [](const Series& c) { return c.type() == TypeId::Struct; });
        dstd::String key;
        for (std::size_t r = 0; r < n; ++r) {
            const auto row = static_cast<std::int64_t>(r);
            key.clear();
            for (const Series& c : cols)
                if (has_struct)
                    append_key_cell(key, c, row, refusal);
                else
                    append_cell(key, c, row, refusal);
            if (sorted_) {
                start(!have_last_ || key != last_text_, r, starts);
                std::swap(last_text_, key);
            } else {
                gid[r] = text_group(key);
                if (gid[r] < 0) return no_room_for_texts();
            }
        }
        if (refusal.refused()) return refusal.error();
        return {};
    }

    dstd::Vector<dstd::String> names_;
    bool sorted_;
    dstd::Vector<Column> columns_;
    // Where the groups so far are. Once Text, it stays.
    Path path_ = Path::Word;
    std::int32_t groups_ = 0;
    std::int32_t null_id_ = -1;
    bool have_last_ = false;
    bool last_null_ = false;
    bool last_ok_ = false;
    std::uint64_t last_bits_ = 0;
    Wide last_wide_;
    dstd::String last_bytes_;
    dstd::String last_text_;
    memory::Pool& pool_ = memory::detail::current_pool();
    // The groups by the key of the Word path, and by that of the others, with
    // the ids of text_group().
    KeyTable<std::uint64_t> words_;
    dstd::UniquePtr<HashArena> texts_ = dstd::make_unique<HashArena>(pool_);
};

// Runs a GroupTransformCore over a stream. Rows are grouped by a hash of the
// key columns, or, when the stream is sorted by them, by runs of equal keys
// that keep one group's state; with `keep_row` the last input column (the row
// number) follows the results.
class TransformPassCursor : public EndingCursor {
   public:
    TransformPassCursor(dstd::UniquePtr<Cursor> in,
                        dstd::Vector<std::size_t> keys,
                        dstd::Vector<dstd::String> key_names, bool sorted,
                        bool keep_row, GroupTransformCore core)
        : in_(std::move(in)),
          keys_(std::move(keys)),
          sorted_(sorted),
          keep_row_(keep_row),
          core_(std::move(core)),
          keys_state_(std::move(key_names), sorted) {}

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        if (pending_.rows > pending_at_) co_return take(max_rows);
        while (true) {
            // A hash pass reads large batches, so the parallel pass of the
            // core has chunks to spread; the caller gets slices of its size.
            const std::int64_t want =
                sorted_ ? max_rows : std::max(max_rows, PASS_ROWS);
            auto task = in_->next(want);
            auto m = co_await std::move(task).or_fail();
            if (!m) co_return keys_state_.finish();
            if (m->rows == 0) continue;
            const auto n = static_cast<std::size_t>(m->rows);
            dstd::RawBuffer<std::int32_t> gid;
            dstd::RawBuffer<std::uint8_t> starts;
            auto made = gid.try_assign(n, 0);
            if (made && !keys_.empty()) made = starts.try_assign(n, 0);
            if (!made) co_return made.error();
            if (!keys_.empty()) {
                auto flat = key_columns(m->columns, keys_);
                if (!flat) co_return flat.error();
                dstd::Vector<Series> cols = std::move(*flat);
                // Rows sorted by their keys have one type in each.
                if (!sorted_) {
                    auto met = keys_state_.meet(cols, m->rows);
                    if (!met) co_return met.error();
                }
                auto grouped =
                    keys_state_.add(cols, m->rows, gid.data(), starts.data());
                if (!grouped) co_return grouped.error();
                if (!sorted_) starts.clear();
            }
            Morsel out;
            out.rows = m->rows;
            auto columns = core_.run(m->columns, m->rows, gid.data(),
                                     starts.empty() ? nullptr : starts.data());
            if (!columns) co_return columns.error();
            out.columns = std::move(*columns);
            if (keep_row_) out.columns.push_back(m->columns.back().share());
            if (out.rows <= max_rows) co_return MorselResult(std::move(out));
            pending_ = std::move(out);
            pending_at_ = 0;
            co_return take(max_rows);
        }
    }

   private:
    static constexpr std::int64_t PASS_ROWS = std::int64_t{1} << 22;

    // The next slice of at most `max_rows` rows of the pending results.
    MorselResult take(std::int64_t max_rows) {
        const std::int64_t len =
            std::min(max_rows, pending_.rows - pending_at_);
        Morsel part;
        part.rows = len;
        for (const Series& col : pending_.columns) {
            DFTRACER_UTILS_TRY(Series rows,
                               try_slice(*col.handle(), pending_at_, len));
            part.columns.push_back(std::move(rows));
        }
        pending_at_ += len;
        if (pending_at_ == pending_.rows) pending_ = Morsel{};
        return MorselResult(std::move(part));
    }

    Morsel pending_;
    std::int64_t pending_at_ = 0;
    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<std::size_t> keys_;
    bool sorted_;
    bool keep_row_;
    GroupTransformCore core_;
    GroupKeys keys_state_;
};

// The name of the row column a spooled input is sorted back by: one that no
// column of the input or the output has.
dstd::String free_row_column(dstd::Span<const dstd::String> input,
                             dstd::Span<const dstd::String> output) {
    dstd::String name = "__dftu_trow__";
    const auto taken = [&](dstd::StringView n) {
        return std::find(input.begin(), input.end(), n) != input.end() ||
               std::find(output.begin(), output.end(), n) != output.end();
    };
    while (taken(name)) name += "_";
    return name;
}

// The native group transform of a plan step. Unbounded budgets stream through
// the hash pass. Under a budget the input is spooled first; when it stays in
// memory and its groups fit a quarter of the budget, the hash pass runs over
// the spool in input order. Otherwise the spool is sorted by (keys, row),
// streamed through a pass that keeps one group's state, and the results are
// sorted back by row, so memory is the budget however many groups there are.
class NativeTransformCursor : public EndingCursor {
   public:
    NativeTransformCursor(dstd::UniquePtr<Cursor> in,
                          dstd::Vector<dstd::String> sch,
                          dstd::Vector<std::size_t> keys, GroupwiseOp kind,
                          std::int64_t shift, NanRule nan,
                          dstd::Vector<std::size_t> value,
                          dstd::Vector<TypeId> declared,
                          dstd::Vector<dstd::String> out_names,
                          std::uint64_t budget)
        : in_(std::move(in)),
          sch_(std::move(sch)),
          keys_(std::move(keys)),
          kind_(kind),
          shift_(shift),
          nan_(nan),
          value_(std::move(value)),
          declared_(std::move(declared)),
          out_names_(std::move(out_names)),
          budget_(budget) {}

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return out_names_;
    }

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        auto task = tail_->next(max_rows);
        MorselResult out = co_await std::move(task);
        // The sorts read every spooled row for their first one.
        if (sorted_) spool_.reset();
        co_return out;
    }

    void close() override {
        in_.reset();
        tail_.reset();
        spool_.reset();
    }

   private:
    GroupTransformCore core() const {
        return GroupTransformCore(kind_, shift_, nan_, value_, declared_);
    }

    dstd::Vector<dstd::String> key_names() const {
        dstd::Vector<dstd::String> names;
        for (const std::size_t k : keys_) names.push_back(sch_[k]);
        return names;
    }

    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) override {
        const bool bounded = budget_ != memory::NO_SPILL_BUDGET && budget_ > 0;
        if (!bounded || keys_.empty()) {
            tail_ = dstd::make_unique<TransformPassCursor>(
                std::move(in_), keys_, key_names(), false, false, core());
            co_return dstd::Result<void>{};
        }
        // Per-group state: a cell per value column and a counter, and the
        // ring of a shift, doubled for the table around them.
        const std::uint64_t per_group =
            2 *
            (sizeof(TransformCell) * std::max<std::size_t>(1, value_.size()) +
             sizeof(std::int64_t) +
             static_cast<std::uint64_t>(shift_) * 16 * value_.size() + 48);
        const std::uint64_t cap_groups =
            std::max<std::uint64_t>(1, (budget_ / share::CHUNK) / per_group);
        spool_ = dstd::make_shared<spill::Spool>(budget_ / share::SPOOL);
        spill::Spool& spool = *spool_;
        GroupKeys groups({}, false);
        dstd::Vector<JoinedColumn> joined(sch_.size());
        for (const std::size_t k : keys_) joined[k] = JoinedColumn(sch_[k]);
        bool too_many = false;
        std::int64_t row = 0;
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            if (m->rows == 0) continue;
            for (const std::size_t k : keys_) {
                auto taken = joined[k].add(m->columns[k]);
                if (!taken.has_value()) co_return taken.error();
            }
            if (!too_many && !spool.spilled()) {
                IdVector scratch;
                auto made =
                    scratch.try_resize(static_cast<std::size_t>(m->rows));
                if (!made) co_return made;
                // Only a count, so values keep the types they have here.
                auto flat = key_columns(m->columns, keys_);
                if (!flat) co_return flat.error();
                auto cells = key_cells(*flat, m->rows);
                if (!cells) co_return cells.error();
                auto grouped =
                    groups.add(*cells, m->rows, scratch.data(), nullptr);
                if (!grouped) co_return grouped;
                too_many = groups.groups() > cap_groups;
            }
            auto idx = row_numbers(row, m->rows);
            if (!idx) co_return idx.error();
            row += m->rows;
            dstd::Vector<Series> cols = std::move(m->columns);
            cols.push_back(std::move(*idx));
            auto added = spool.add(std::move(cols), m->rows);
            if (!added) co_return added;
        }
        in_.reset();
        for (const JoinedColumn& c : joined)
            if (auto one = c.check(); !one) co_return one.error();
        if (!spool.spilled() && !too_many) {
            auto reader = spool.reader();
            if (!reader) co_return reader.error();
            tail_ = dstd::make_unique<TransformPassCursor>(
                as_joined(std::move(*reader), std::move(joined),
                          JoinedFor::Keys),
                keys_, key_names(), false, false, core());
            co_return dstd::Result<void>{};
        }
        const dstd::String row_column = free_row_column(sch_, out_names_);
        dstd::Vector<dstd::String> names = sch_;
        names.push_back(row_column);
        dstd::Vector<dstd::String> sort_keys;
        for (std::size_t k : keys_) sort_keys.push_back(sch_[k]);
        sort_keys.push_back(row_column);
        auto reader = spool.reader();
        if (!reader) co_return reader.error();
        memory::detail::Scope scope{run_};
        auto sorted = make_sort_merge(
            as_joined(std::move(*reader), std::move(joined)), names, sort_keys,
            dstd::Vector<bool>(sort_keys.size(), false), budget_);
        if (!sorted) co_return sorted.error();
        dstd::Vector<dstd::String> pass_names = out_names_;
        pass_names.push_back(row_column);
        auto pass = dstd::make_unique<TransformPassCursor>(
            std::move(*sorted), keys_, key_names(), true, true, core());
        auto restored = make_sort_merge(std::move(pass), pass_names,
                                        dstd::Vector<dstd::String>{row_column},
                                        dstd::Vector<bool>{false}, budget_);
        if (!restored) co_return restored.error();
        dstd::Vector<std::size_t> pick(out_names_.size());
        std::iota(pick.begin(), pick.end(), std::size_t{0});
        tail_ = dstd::make_unique<ProjectCursor>(std::move(*restored),
                                                 std::move(pick));
        sorted_ = true;
        co_return dstd::Result<void>{};
    }

    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<std::size_t> keys_;
    GroupwiseOp kind_;
    std::int64_t shift_;
    NanRule nan_;
    dstd::Vector<std::size_t> value_;
    dstd::Vector<TypeId> declared_;
    dstd::Vector<dstd::String> out_names_;
    std::uint64_t budget_;
    memory::Pool& run_ = memory::detail::current_pool();
    dstd::SharedPtr<spill::Spool> spool_;
    dstd::UniquePtr<Cursor> tail_;
    bool sorted_ = false;
};

// ---- plan ops (tagged union) ------------------------------------------------

}  // namespace

std::uint64_t native_transform_single_key_rows() {
    return g_single_numeric_key_rows.load(std::memory_order_relaxed);
}

namespace lazy_internal {

CursorResult make_native_transform(dstd::UniquePtr<Cursor> in,
                                   dstd::Span<const dstd::String> sch,
                                   const OwnedFrameOpArgs& args,
                                   dstd::Span<const dstd::String> out_names,
                                   dstd::Span<const DataType> out_types,
                                   std::uint64_t budget) {
    dstd::Vector<std::size_t> keys, value;
    for (const dstd::String& name : args.strings_at(1)) {
        auto at = require_col(sch, name, "group_by");
        if (!at) return at.error();
        keys.push_back(static_cast<std::size_t>(*at));
    }
    const auto kind = static_cast<GroupwiseOp>(args.i32_at(2));
    dstd::Vector<TypeId> declared;
    for (std::size_t i = 0; i < out_names.size(); ++i) {
        declared.push_back(out_types[i].id);
        if (kind == GroupwiseOp::CumCount) continue;
        auto at = require_col(sch, out_names[i], "group_by");
        if (!at) return at.error();
        value.push_back(static_cast<std::size_t>(*at));
    }
    return dstd::make_unique<NativeTransformCursor>(
        std::move(in), dstd::Vector<dstd::String>(sch.begin(), sch.end()),
        std::move(keys), kind, args.i64_at(3),
        static_cast<NanRule>(args.i32_at(4)), std::move(value),
        std::move(declared),
        dstd::Vector<dstd::String>(out_names.begin(), out_names.end()), budget);
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
