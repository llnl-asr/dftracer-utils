// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/platform_compat.h>  // hardware_concurrency
#include <dftracer/utils/dataframe/agg/computed.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/batch_ops.h>     // concat, take
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>  // dftu_series
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/expr_windows.h>
#include <dftracer/utils/dataframe/internal/key_view.h>
#include <dftracer/utils/dataframe/internal/reshape.h>
#include <dftracer/utils/dataframe/internal/type_promotion.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/kernels/field_stat.h>
#include <dftracer/utils/dataframe/kernels/filter.h>  // take_all_ascending
#include <dftracer/utils/dataframe/kernels/reduce.h>  // sum
#include <dftracer/utils/dataframe/kernels/sort.h>    // argsort
#include <dftracer/utils/dataframe/kernels/stats.h>   // quantile
#include <dftracer/utils/dataframe/parallel.h>        // parallel_for
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/concurrent_queue.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>  // row hashing
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {
std::atomic<std::uint64_t> in_place_finalizes{0};
std::atomic<std::uint64_t> lane_folds[3] = {0, 0, 0};
}  // namespace

std::uint64_t agg_in_place_finalizes() {
    return in_place_finalizes.load(std::memory_order_relaxed);
}

std::uint64_t agg_lane_folds(LaneRoute route) {
    return lane_folds[static_cast<std::size_t>(route)].load(
        std::memory_order_relaxed);
}

namespace {
constexpr std::int64_t AGG_GRAIN = 1 << 16;
// Groups in a probe of the first rows from which a partitioned driver pays off.
constexpr std::int64_t MANY_GROUPS = 2048;
// Rows the by-key driver folds to decide whether the groups are many; in a
// frame the lanes can hold, the lanes win until the groups reach
// LANE_MANY_GROUPS, which a probe of LANE_ROUTE_PROBE rows estimates.
constexpr std::int64_t LANE_MANY_GROUPS = 10000;
// Above 4 * AGG_GRAIN rows the fixed lanes still win while the estimated
// groups stay under this cap and the lanes' states stay small: each of the 16
// lanes holds every group. More groups take the by-key driver.
constexpr std::int64_t LANES = 16;
constexpr std::size_t LANE_CAP_GROUPS = 16384;
constexpr std::size_t LANE_CAP_CELLS = std::size_t{1} << 22;
constexpr std::int64_t LANE_ROUTE_PROBE = AGG_GRAIN / 16;
constexpr std::int64_t ROUTE_PROBE = AGG_GRAIN / 4;
}  // namespace

namespace {
bool by_ref(const Series& c) {
    const Encoding e = c.encoding();
    return (e == Encoding::Dictionary || e == Encoding::View) &&
           (c.type() == TypeId::String || c.type() == TypeId::Binary);
}

// A column the drivers below read as it is: FLAT, or a by-reference view the
// accumulator takes without a copy.
bool in_place_keep(const Series& c) {
    return c.encoding() == Encoding::Flat || by_ref(c);
}

Series flat_or_ref(const Series& in, bool key) {
    // A frame filter's view of VIEW text first becomes that VIEW's rows.
    const Series c = view_rows(in);
    return c.encoding() == Encoding::Flat || (key && by_ref(c))
               ? c.share()
               : c.materialize();
}

// A whole input column as a driver holds it: a chunked column stays as it is,
// and the driver folds it a window at a time (see load_window), so no call
// joins its chunks.
Series held_input(const Series& c, bool key) {
    return c.encoding() == Encoding::Chunked ? c.share() : flat_or_ref(c, key);
}

// The rows [b, b + len) of an input as one flat column: a view when they sit
// in one chunk. slice() refuses a nested or constant column, which is
// gathered instead.
Series window_slice(const Series& c, std::int64_t b, std::int64_t len) {
    Series s = c.slice(b, len);
    if (s.valid()) return flat_or_ref(s, false);
    dstd::Vector<std::int64_t> idx(static_cast<std::size_t>(len));
    for (std::int64_t i = 0; i < len; ++i)
        idx[static_cast<std::size_t>(i)] = b + i;
    return flat_or_ref(c.take(idx), false);
}

// The rows `idx` of `f`, which rise with no null slot (a partition's rows of
// a morsel), so the gather skips the scan of the row list.
DataFrame rows_of(const DataFrame& f, dstd::Span<const std::int64_t> idx) {
    DataFrame out;
    out.names = f.names;
    out.columns = take_all_ascending(f.columns, idx.data(),
                                     static_cast<std::int64_t>(idx.size()));
    return out;
}

bool any_chunked(dstd::Span<const Series* const> cols) {
    return std::any_of(cols.begin(), cols.end(), [](const Series* c) {
        return c != nullptr && c->encoding() == Encoding::Chunked;
    });
}

// How many groups n rows hold, from how often a probe of them saw each one
// (Chao1: the groups seen plus those that singletons suggest).
std::size_t estimate_groups(const AggState& probe, std::int64_t n) {
    double f1 = 0, f2 = 0;
    for (const std::uint64_t c : probe.counts) {
        f1 += c == 1;
        f2 += c == 2;
    }
    const double seen = static_cast<double>(probe.ngroups());
    return static_cast<std::size_t>(
        std::min(static_cast<double>(n), seen + f1 * f1 / (2.0 * (f2 + 1))));
}

// The groups `rows` of the frame are expected to show when it holds `groups`
// in all (uniformly drawn, with a margin).
std::size_t lane_groups(std::size_t groups, std::int64_t rows) {
    const auto all = std::max(static_cast<double>(groups), 1.0);
    const double seen =
        all * (1.0 - std::exp(-static_cast<double>(rows) / all));
    return static_cast<std::size_t>(seen * 1.05) + 16;
}

// The first error a parallel pass reports; the rest are dropped.
struct FirstError {
    std::mutex mutex;
    dstd::Optional<dstd::Error> error;
    void note(dstd::Result<void>&& r) {
        if (r.has_value()) return;
        const std::lock_guard<std::mutex> lock(mutex);
        if (!error) error = r.error();
    }
};

// The computed value columns of a group-by, compiled once: `windows` gives
// them for a row window and `slots[j]` is the value index its column j fills.
struct Computed {
    dstd::Optional<ExprWindows> windows;
    dstd::Vector<std::size_t> slots;
    std::int64_t rows = 0;
    bool any() const { return windows.has_value(); }
};

dstd::Result<Computed> compile_computed(const AggComputed* c) {
    Computed out;
    if (c == nullptr) return out;
    dstd::Vector<Expr> roots;
    for (std::size_t i = 0; i < c->roots.size(); ++i)
        if (c->roots[i].valid()) {
            roots.push_back(c->roots[i]);
            out.slots.push_back(i);
        }
    if (roots.empty()) return out;
    dstd::Result<ExprWindows> w = ExprWindows::compile(roots, c->inputs);
    if (!w) return w.error();
    out.windows.emplace(std::move(*w));
    out.rows = c->inputs.empty() ? 0 : c->inputs[0]->length();
    return out;
}

// The rows a driver folds: the keys', else a value column's, else the
// computed columns'.
std::int64_t fold_rows(dstd::Span<const Series* const> keys,
                       dstd::Span<const Series* const> values,
                       const Computed* cw) {
    if (!keys.empty()) return keys[0]->length();
    for (const Series* v : values)
        if (v != nullptr) return v->length();
    return cw != nullptr ? cw->rows : 0;
}

// The windows of a group-by with no computed values.
const Computed NO_COMPUTED{};

// Rows [b, e) of the keys and values as flat columns of e - b rows, the
// computed values evaluated for those rows alone.
struct Window {
    dstd::Vector<Series> owned;
    dstd::Vector<const Series*> keys;
    dstd::Vector<const Series*> values;
};

dstd::Result<void> load_window(dstd::Span<const Series* const> keys,
                               dstd::Span<const Series* const> values,
                               const Computed& cw, std::int64_t b,
                               std::int64_t e, Window& w) {
    dstd::Vector<Series> made;
    if (cw.any()) {
        dstd::Result<dstd::Vector<Series>> eval = cw.windows->eval(b, e - b);
        if (!eval) return eval.error();
        made = std::move(*eval);
    }
    w.owned.clear();
    w.owned.reserve(keys.size() + values.size());
    w.keys.clear();
    w.values.assign(values.size(), nullptr);
    for (const Series* k : keys) {
        w.owned.push_back(window_slice(*k, b, e - b));
        w.keys.push_back(&w.owned.back());
    }
    for (std::size_t j = 0; j < cw.slots.size(); ++j) {
        w.owned.push_back(flat_or_ref(made[j], false));
        w.values[cw.slots[j]] = &w.owned.back();
    }
    for (std::size_t i = 0; i < values.size(); ++i)
        if (w.values[i] == nullptr && values[i] != nullptr) {
            w.owned.push_back(window_slice(*values[i], b, e - b));
            w.values[i] = &w.owned.back();
        }
    return {};
}
}  // namespace

static dstd::Result<AggStatePtr> group_agg_lanes(
    dstd::Span<const Series* const> in_keys,
    dstd::Span<const Series* const> in_values, dstd::Vector<AggSpec> specs,
    std::atomic<bool>* many = nullptr, const Computed* cw = nullptr) {
    // The accumulator reads FLAT columns and text keys held by reference (a
    // dictionary or views); any other layout is materialized once here.
    dstd::Vector<Series> owned;
    owned.reserve(in_keys.size() + in_values.size());
    auto flat = [&](dstd::Span<const Series* const> cols, bool key) {
        dstd::Vector<const Series*> out;
        out.reserve(cols.size());
        for (const Series* c : cols) {
            if (c == nullptr || c->encoding() == Encoding::Flat ||
                c->encoding() == Encoding::Chunked || (key && by_ref(*c))) {
                out.push_back(c);
            } else {
                owned.push_back(c->materialize());
                out.push_back(&owned.back());
            }
        }
        return out;
    };
    const dstd::Vector<const Series*> keys = flat(in_keys, true);
    const dstd::Vector<const Series*> values = flat(in_values, false);
    // Computed values and chunked columns are folded a window at a time.
    const bool computed = (cw != nullptr && cw->any()) || any_chunked(keys) ||
                          any_chunked(values);
    const Computed& windows = cw != nullptr ? *cw : NO_COMPUTED;
    const std::int64_t n = fold_rows(keys, values, cw);
    // A UDAF that two threads must not feed at once takes this single state.
    if (n <= AGG_GRAIN || agg_specs_serial(specs)) {
        auto st = agg_new(std::move(specs));
        if (!computed) {
            dstd::Result<void> done = agg_accumulate(*st, keys, values);
            if (!done) return done.error();
            return st;
        }
        // One chunk of computed values at a time, in row order.
        Window w;
        std::int64_t b = 0;
        do {
            const std::int64_t e = std::min(n, b + AGG_GRAIN);
            if (dstd::Result<void> ok =
                    load_window(keys, values, windows, b, e, w);
                !ok)
                return ok.error();
            agg_set_row_base(*st, b);
            if (dstd::Result<void> done = agg_accumulate(*st, w.keys, w.values);
                !done)
                return done.error();
            b = e;
        } while (b < n);
        agg_set_row_base(*st, 0);
        return st;
    }
    // Fixed lanes, not a partial per thread: lane l folds chunks l, l+LANES,
    // ... in row order and the lanes merge in an order fixed by the frame
    // (agg_merge_many starts from the widest lane), so the association of a
    // float sum is the same on every run and for every thread count.
    // Every lane re-discovers every group, as the per-thread partials did.
    constexpr std::int64_t LANE_PROBE = AGG_GRAIN / 8;
    constexpr std::int64_t LANE_STEP = AGG_GRAIN / 4;
    const std::int64_t chunks = (n + AGG_GRAIN - 1) / AGG_GRAIN;
    const std::int64_t nl = std::min(LANES, chunks);
    dstd::Vector<AggStatePtr> lanes(static_cast<std::size_t>(nl));
    FirstError failed;
    parallel_for(nl, 1, [&](std::int64_t l0, std::int64_t l1) {
        for (std::int64_t l = l0; l < l1; ++l) {
            AggStatePtr st = agg_new(specs);
            st->rows_hint = AGG_GRAIN;
            std::int64_t lane_rows = 0;
            for (std::int64_t c = l; c < chunks; c += nl)
                lane_rows += std::min(n, (c + 1) * AGG_GRAIN) - c * AGG_GRAIN;
            Window w;
            for (std::int64_t c = l; c < chunks; c += nl) {
                std::int64_t b = c * AGG_GRAIN;
                const std::int64_t e = std::min(n, (c + 1) * AGG_GRAIN);
                // Computed values exist for this chunk's rows alone, which
                // the state then counts from its first row.
                const std::int64_t at = computed ? b : 0;
                if (computed) {
                    dstd::Result<void> ok =
                        load_window(keys, values, windows, b, e, w);
                    if (!ok) {
                        failed.note(std::move(ok));
                        return;
                    }
                    agg_set_row_base(*st, b);
                }
                // The lane's first rows size its tables, so they are
                // allocated once and not regrown (and freed) as the groups
                // come in; lane 0's also tell whether the groups are many.
                const bool first = c == l;
                const bool decides = first && l == 0 && many != nullptr;
                const std::int64_t piece = decides ? LANE_ROUTE_PROBE
                                           : first ? LANE_PROBE
                                                   : e - b;
                // A lane that can be dropped folds in pieces and looks.
                const std::int64_t step = many != nullptr ? LANE_STEP : e - b;
                while (b < e) {
                    if (many != nullptr &&
                        many->load(std::memory_order_relaxed))
                        return;
                    const std::int64_t pe = std::min(
                        e, b + (b == c * AGG_GRAIN && first ? piece : step));
                    dstd::Result<void> done =
                        computed ? agg_accumulate(*st, w.keys, w.values, b - at,
                                                  pe - at)
                                 : agg_accumulate(*st, keys, values, b, pe);
                    if (!done) {
                        failed.note(std::move(done));
                        return;
                    }
                    if (first && b == c * AGG_GRAIN) {
                        const std::size_t all = estimate_groups(*st, n);
                        if (decides &&
                            all >= static_cast<std::size_t>(LANE_MANY_GROUPS)) {
                            many->store(true, std::memory_order_relaxed);
                            return;
                        }
                        if (all >= static_cast<std::size_t>(MANY_GROUPS))
                            st->reserve_groups(lane_groups(all, lane_rows));
                    }
                    b = pe;
                }
            }
            agg_set_row_base(*st, 0);
            lanes[static_cast<std::size_t>(l)] = std::move(st);
        }
    });
    if (failed.error) return *failed.error;
    if (many != nullptr && many->load()) return AggStatePtr();
    // The merged groups go back into the order the frame first shows them.
    AggStatePtr merged = agg_in_first_seen_order(agg_merge_many(lanes));
    if (!merged) return agg_new(std::move(specs));
    if (dstd::Result<void> checked = agg_check(*merged); !checked)
        return checked.error();
    return merged;
}

dstd::Result<AggStatePtr> group_agg_state(
    dstd::Span<const Series* const> in_keys,
    dstd::Span<const Series* const> in_values, dstd::Vector<AggSpec> specs) {
    return group_agg_lanes(in_keys, in_values, std::move(specs));
}

namespace {

// Partition results (disjoint groups) joined, the groups back in the order the
// frame first shows them; `first[p]` holds the original first row of each of
// partition p's groups. Nullopt when no partition has a group.
dstd::Optional<DataFrame> stitch_in_first_seen_order(
    dstd::Vector<DataFrame>& parts,
    dstd::Vector<dstd::Vector<std::int64_t>>& first, std::size_t drop_keys) {
    // A pass whose caller already has the key columns leaves them out: they
    // are not joined and put in order only to be thrown away.
    if (drop_keys != 0)
        for (DataFrame& d : parts)
            if (d.columns.size() >= drop_keys) {
                d.names.erase(
                    d.names.begin(),
                    d.names.begin() + static_cast<std::ptrdiff_t>(drop_keys));
                d.columns.erase(
                    d.columns.begin(),
                    d.columns.begin() + static_cast<std::ptrdiff_t>(drop_keys));
            }
    dstd::Vector<std::size_t> live;
    dstd::Vector<std::int64_t> first_all;
    for (std::size_t p = 0; p < parts.size(); ++p) {
        if (parts[p].columns.empty()) continue;
        live.push_back(p);
        first_all.insert(first_all.end(), first[p].begin(), first[p].end());
    }
    if (live.empty()) return dstd::nullopt;
    const Series first_col = Series::flat_i64(
        first_all.data(), static_cast<std::int64_t>(first_all.size()));
    const Series order = argsort(first_col, false);
    // One column at a time: the partitions' copies of it joined and put in
    // order, then dropped, so what is held beside the result is a column or
    // two and not a second and third copy of the whole output.
    DataFrame out;
    const std::size_t ncols = parts[live[0]].columns.size();
    for (std::size_t c = 0; c < ncols; ++c) {
        dstd::Vector<DataFrame> ones;
        ones.reserve(live.size());
        for (const std::size_t p : live) {
            DataFrame one;
            one.names.push_back(parts[p].names[c]);
            one.columns.push_back(std::move(parts[p].columns[c]));
            ones.push_back(std::move(one));
        }
        dstd::Vector<const DataFrame*> ptrs;
        ptrs.reserve(ones.size());
        for (const DataFrame& one : ones) ptrs.push_back(&one);
        auto joined = concat(ptrs, ConcatHow::Vertical);
        if (!joined)
            dstd::fatal("group_by: partition columns differ in type",
                        joined.error().c_str());
        DataFrame cat = std::move(*joined);
        ones.clear();
        DataFrame ordered = take(cat, order);
        out.names.push_back(std::move(ordered.names[0]));
        out.columns.push_back(std::move(ordered.columns[0]));
    }
    return out;
}

// The bytes of one cell of a flat numeric column the in-place finalize can
// copy by width; 0 for a type it leaves to the stitch path.
std::size_t scatter_width(TypeId t) {
    switch (t) {
        case TypeId::Int8:
        case TypeId::Uint8:
            return 1;
        case TypeId::Int16:
        case TypeId::Uint16:
            return 2;
        case TypeId::Int32:
        case TypeId::Uint32:
        case TypeId::Float32:
            return 4;
        case TypeId::Int64:
        case TypeId::Uint64:
        case TypeId::Float64:
            return 8;
        default:
            return 0;
    }
}

// A key column the in-place finalize writes from the states: a String, or an
// integer that finalize writes as Int64 or Uint64. Other keys (temporal,
// decimal, binary, json) take the stitch path.
enum class KeyKind { None, Str, I64, U64 };

KeyKind key_kind(const AggState& st, std::size_t k) {
    if (st.key_is_bytes[k]) {
        const TypeId kt =
            k < st.key_type.size() ? st.key_type[k] : TypeId::String;
        const bool json = k < st.key_json.size() && st.key_json[k];
        return kt == TypeId::String && !json ? KeyKind::Str : KeyKind::None;
    }
    const FieldStatDomain kd =
        k < st.key_domain.size() ? st.key_domain[k] : FieldStatDomain::I64;
    const TypeId kt = k < st.key_type.size() ? st.key_type[k] : TypeId::Int64;
    if (kd == FieldStatDomain::U64) return KeyKind::U64;
    if (kd == FieldStatDomain::I64 &&
        (kt == TypeId::Int8 || kt == TypeId::Int16 || kt == TypeId::Int32 ||
         kt == TypeId::Int64))
        return KeyKind::I64;
    return KeyKind::None;
}

// The partition results written straight into the output. Every partition
// holds disjoint groups, so once all have folded, each group's final row is
// known (its rank by first row); the output columns are allocated once at full
// size and each partition's cells are copied to their rows as it is finalized.
// What is held beside the output is one partition's small columns per thread,
// not every partition's columns at once, and there is no concat or reorder
// copy. The values are the ones finalize writes: a partition's columns come
// from the same code, only their destination differs. Nullopt, with the
// states untouched, for a shape it does not write: a key that is not a string
// or a plain integer, a column that is not a flat number, dynamic columns.
dstd::Optional<DataFrame> finalize_in_place(
    dstd::Vector<AggStatePtr>& states, dstd::Span<const dstd::String> key_names,
    std::size_t drop_keys) {
    if constexpr (std::endian::native != std::endian::little)
        return dstd::nullopt;  // the validity words are written as words
    if (common::Env::get("DFTRACER_UTILS_GROUPBY_STITCH"))
        return dstd::nullopt;  // a test switch: the stitch path as the oracle

    dstd::Vector<std::size_t> live;   // partitions that hold groups
    dstd::Vector<std::int64_t> base;  // first group index of each live one
    std::int64_t G = 0;
    for (std::size_t p = 0; p < states.size(); ++p) {
        const AggState* st = states[p].get();
        if (st == nullptr || st->ngroups() == 0) continue;
        if (st->has_dyn || st->has_udaf || !agg_first_rows_known(*st))
            return dstd::nullopt;
        live.push_back(p);
        base.push_back(G);
        G += st->ngroups();
    }
    if (live.empty() || G > INT32_MAX) return dstd::nullopt;
    const AggState& s0 = *states[live[0]];

    // Keys: the same kind in every partition, and a string column's bytes
    // must fit 32-bit offsets.
    dstd::Vector<KeyKind> kinds;
    if (drop_keys == 0) {
        if (s0.nkeys != key_names.size()) return dstd::nullopt;
        for (std::size_t k = 0; k < s0.nkeys; ++k) {
            const KeyKind kk = key_kind(s0, k);
            if (kk == KeyKind::None) return dstd::nullopt;
            std::uint64_t bytes = 0;
            for (const std::size_t p : live) {
                const AggState& st = *states[p];
                if (st.nkeys != s0.nkeys || key_kind(st, k) != kk)
                    return dstd::nullopt;
                if (kk == KeyKind::Str)
                    for (const dstd::String& v : st.skey_cols[k])
                        bytes += v.size();
            }
            if (bytes > static_cast<std::uint64_t>(INT32_MAX))
                return dstd::nullopt;
            kinds.push_back(kk);
        }
    }

    const dstd::Vector<TypeId> key_types(
        s0.key_type.begin(),
        s0.key_type.begin() + static_cast<std::ptrdiff_t>(kinds.size()));
    // The aggregate columns' schema, from the first partition's cells.
    DataFrame piece0 = agg_finalize_values(s0);
    const std::size_t ncols = piece0.columns.size();
    dstd::Vector<std::size_t> width(ncols);
    dstd::Vector<TypeId> ctype(ncols);
    for (std::size_t c = 0; c < ncols; ++c) {
        const dftu_series* h = piece0.columns[c].handle();
        width[c] = scatter_width(h->type);
        if (width[c] == 0 || h->encoding != Encoding::Flat ||
            h->offsets.block() || !h->nested.empty())
            return dstd::nullopt;
        ctype[c] = h->type;
    }

    // Each group's final row: the rank of its first row among all groups.
    dstd::Vector<std::int64_t> first_all;
    first_all.reserve(static_cast<std::size_t>(G));
    dstd::Vector<std::uint16_t> li_of(static_cast<std::size_t>(G));
    for (std::size_t li = 0; li < live.size(); ++li) {
        const AggState& st = *states[live[li]];
        first_all.insert(first_all.end(), st.group_first_row.begin(),
                         st.group_first_row.end());
        std::fill_n(li_of.begin() + base[li], st.ngroups(),
                    static_cast<std::uint16_t>(li));
    }
    dstd::Vector<std::int32_t> order(static_cast<std::size_t>(G));
    const std::int64_t last_first =
        first_all.empty()
            ? 0
            : *std::max_element(first_all.begin(), first_all.end());
    if (last_first <= static_cast<std::int64_t>(UINT32_MAX)) {
        // Each group's first row and index in one word, sorted in parallel:
        // first rows are distinct, so the words sort by first row.
        dstd::Vector<std::uint64_t> packed(static_cast<std::size_t>(G));
        parallel_for(G, std::int64_t{1} << 16,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t i = b; i < e; ++i)
                             packed[static_cast<std::size_t>(i)] =
                                 (static_cast<std::uint64_t>(
                                      first_all[static_cast<std::size_t>(i)])
                                  << 32) |
                                 static_cast<std::uint64_t>(i);
                     });
        parallel_packed_sort(
            packed.data(), packed.size(),
            [](std::uint64_t a, std::uint64_t b) { return a < b; });
        parallel_for(G, std::int64_t{1} << 16,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t i = b; i < e; ++i)
                             order[static_cast<std::size_t>(i)] =
                                 static_cast<std::int32_t>(
                                     packed[static_cast<std::size_t>(i)] &
                                     0xFFFFFFFFULL);
                     });
    } else {
        std::iota(order.begin(), order.end(), 0);
        std::sort(order.begin(), order.end(),
                  [&](std::int32_t a, std::int32_t b) {
                      return first_all[static_cast<std::size_t>(a)] <
                             first_all[static_cast<std::size_t>(b)];
                  });
    }
    dstd::Vector<std::int32_t> rank(static_cast<std::size_t>(G));
    for (std::int64_t i = 0; i < G; ++i)
        rank[static_cast<std::size_t>(order[static_cast<std::size_t>(i)])] =
            static_cast<std::int32_t>(i);
    first_all = {};

    DataFrame out;
    // A validity bitmap for output rows, all valid, with `clear` marking nulls.
    const auto validity_bytes = static_cast<std::size_t>((G + 7) / 8);
    // Key columns, from the states, in output order.
    for (std::size_t k = 0; k < kinds.size(); ++k) {
        auto* h = new dftu_series();
        Series col{h};
        h->length = G;
        dstd::Vector<std::uint8_t> null_row;  // output row is a null key
        std::int64_t nulls = 0;
        auto resolve = [&](std::int64_t i, const AggState*& st,
                           std::int64_t& g) {
            const std::int32_t idx = order[static_cast<std::size_t>(i)];
            const std::size_t li = li_of[static_cast<std::size_t>(idx)];
            st = states[live[li]].get();
            g = idx - base[li];
        };
        if (kinds[k] == KeyKind::Str) {
            h->type = TypeId::String;
            h->offsets = new_buffer(static_cast<std::size_t>(G + 1) *
                                    sizeof(std::int32_t));
            auto* off = reinterpret_cast<std::int32_t*>(writable(h->offsets));
            std::int64_t total = 0;
            off[0] = 0;
            for (std::int64_t i = 0; i < G; ++i) {
                const AggState* st;
                std::int64_t g;
                resolve(i, st, g);
                total += static_cast<std::int64_t>(
                    st->skey_cols[k][static_cast<std::size_t>(g)].size());
                Series::check_string_bytes(static_cast<std::size_t>(total));
                off[i + 1] = static_cast<std::int32_t>(total);
            }
            h->data = new_buffer(static_cast<std::size_t>(total));
            std::uint8_t* bytes = writable(h->data);
            parallel_for(G, 1 << 14, [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t i = b; i < e; ++i) {
                    const AggState* st;
                    std::int64_t g;
                    resolve(i, st, g);
                    const dstd::String& v =
                        st->skey_cols[k][static_cast<std::size_t>(g)];
                    if (!v.empty())
                        std::memcpy(bytes + off[i], v.data(), v.size());
                }
            });
        } else {
            h->type = kinds[k] == KeyKind::U64 ? TypeId::Uint64 : TypeId::Int64;
            h->data = new_buffer(static_cast<std::size_t>(G) * 8);
            auto* dst = reinterpret_cast<std::int64_t*>(writable(h->data));
            parallel_for(G, 1 << 14, [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t i = b; i < e; ++i) {
                    const AggState* st;
                    std::int64_t g;
                    resolve(i, st, g);
                    dst[i] = st->ikey_cols[k][static_cast<std::size_t>(g)];
                }
            });
        }
        // Null key groups, as finalize marks them.
        for (std::int64_t i = 0; i < G; ++i) {
            const AggState* st;
            std::int64_t g;
            resolve(i, st, g);
            if (st->nkey_cols[k][static_cast<std::size_t>(g)] == 0) continue;
            if (null_row.empty()) null_row.assign(validity_bytes, 0xFF);
            null_row[static_cast<std::size_t>(i >> 3)] &=
                static_cast<std::uint8_t>(~(1u << (i & 7)));
            ++nulls;
        }
        if (nulls > 0) {
            h->validity = new_buffer(validity_bytes);
            std::memcpy(writable(h->validity), null_row.data(), validity_bytes);
            h->null_count = nulls;
        }
        out.names.push_back(dstd::SharedString{key_names[k]});
        out.columns.push_back(std::move(col));
    }

    // The fold reserved each partition's cells from a group estimate; give
    // back the rows no group took before the output columns are allocated.
    parallel_for(static_cast<std::int64_t>(live.size()), 1,
                 [&](std::int64_t l0, std::int64_t l1) {
                     for (std::int64_t li = l0; li < l1; ++li) {
                         AggState& st = *states[live[li]];
                         dstd::shrink_to_fit(st.light);
                         // The rows are folded; their compensations are done.
                         st.light_comp.clear();
                         dstd::shrink_to_fit(st.light_comp);
                         st.light_comp_n = 0;
                         dstd::shrink_to_fit(st.fstats);
                     }
                 });
    // Aggregate columns: allocated once, filled partition by partition.
    dstd::Vector<dftu_series*> handle(ncols);
    dstd::Vector<std::uint8_t*> dst(ncols);
    const auto words = static_cast<std::size_t>((G + 63) / 64);
    dstd::Vector<std::atomic<std::uint64_t*>> vbits(ncols);
    dstd::Vector<std::mutex> vmu(ncols);
    dstd::Vector<std::atomic<std::int64_t>> nulls_of(ncols);
    for (std::size_t c = 0; c < ncols; ++c) {
        auto* h = new dftu_series();
        Series col{h};
        h->type = ctype[c];
        h->length = G;
        h->data = new_buffer(static_cast<std::size_t>(G) * width[c]);
        handle[c] = h;
        dst[c] = writable(h->data);
        vbits[c].store(nullptr);
        nulls_of[c].store(0);
        out.names.push_back(piece0.names[c]);
        out.columns.push_back(std::move(col));
    }
    auto validity_of = [&](std::size_t c) {
        std::uint64_t* b = vbits[c].load(std::memory_order_acquire);
        if (b != nullptr) return b;
        const std::lock_guard<std::mutex> lock(vmu[c]);
        b = vbits[c].load(std::memory_order_relaxed);
        if (b == nullptr) {
            handle[c]->validity = new_buffer(words * 8);
            std::memset(writable(handle[c]->validity), 0xFF, words * 8);
            b = reinterpret_cast<std::uint64_t*>(writable(handle[c]->validity));
            vbits[c].store(b, std::memory_order_release);
        }
        return b;
    };
    auto scatter = [&](std::size_t li, DataFrame& piece) {
        const std::int64_t at = base[li];
        const std::int64_t ng = states[live[li]]->ngroups();
        if (piece.columns.size() != ncols)
            dstd::fatal("group_by: partition columns differ");
        for (std::size_t c = 0; c < ncols; ++c) {
            const dftu_series* ph = piece.columns[c].handle();
            if (ph->type != ctype[c] || ph->length != ng ||
                ph->encoding != Encoding::Flat || ph->offsets.block())
                dstd::fatal("group_by: partition columns differ");
            const std::size_t w = width[c];
            const std::uint8_t* src =
                ph->data.block() ? ph->data.data() : nullptr;
            std::uint8_t* out_c = dst[c];
            if (w == 8) {
                for (std::int64_t g = 0; g < ng; ++g)
                    std::memcpy(
                        out_c + static_cast<std::size_t>(
                                    rank[static_cast<std::size_t>(at + g)]) *
                                    8,
                        src + static_cast<std::size_t>(g) * 8, 8);
            } else {
                for (std::int64_t g = 0; g < ng; ++g)
                    std::memcpy(
                        out_c + static_cast<std::size_t>(
                                    rank[static_cast<std::size_t>(at + g)]) *
                                    w,
                        src + static_cast<std::size_t>(g) * w, w);
            }
            if (!ph->validity.block()) continue;
            std::uint64_t* bits = validity_of(c);
            const std::uint8_t* pv = ph->validity.data();
            std::int64_t nulls = 0;
            for (std::int64_t g = 0; g < ng; ++g) {
                if ((pv[g >> 3] >> (g & 7)) & 1) continue;
                const auto r = static_cast<std::uint64_t>(
                    rank[static_cast<std::size_t>(at + g)]);
                // The builtin, not std::atomic_ref: Apple's libc++ of the
                // wheel toolchain does not have it.
                __atomic_fetch_and(&bits[r >> 6],
                                   ~(std::uint64_t{1} << (r & 63)),
                                   __ATOMIC_RELAXED);
                ++nulls;
            }
            nulls_of[c].fetch_add(nulls, std::memory_order_relaxed);
        }
    };
    scatter(0, piece0);
    piece0 = DataFrame{};
    states[live[0]].reset();  // frees the settled moments
    parallel_for(static_cast<std::int64_t>(live.size()), 1,
                 [&](std::int64_t l0, std::int64_t l1) {
                     for (std::int64_t li = l0; li < l1; ++li) {
                         if (li == 0) continue;
                         DataFrame piece =
                             agg_finalize_values(*states[live[li]]);
                         scatter(static_cast<std::size_t>(li), piece);
                         states[live[li]].reset();
                     }
                 });
    for (std::size_t c = 0; c < ncols; ++c) {
        const std::int64_t nulls = nulls_of[c].load();
        if (nulls == 0)
            handle[c]->validity = {};  // a bitmap with no null in it
        handle[c]->null_count = nulls;
    }
    in_place_finalizes.fetch_add(1, std::memory_order_relaxed);
    narrow_group_keys(key_types, out);
    return out;
}

// A float sum or mean, whose bits pandas gets by folding each group's rows in
// row order with Kahan compensation. Only the by-key driver folds so, so such a
// group-by over more than AGG_GRAIN rows has by-key fold it in row order; when
// by-key refuses the keys, the lanes run and miss pandas' bits. A computed slot
// is read first, as load_window lets it replace the value column.
bool row_order_sums(dstd::Span<const AggSpec> specs,
                    dstd::Span<const Series* const> values,
                    const Computed& cw) {
    // A plain Float16 column keeps the lanes: its short values seldom round
    // in a double sum, so the lanes gave pandas' bits on every input tried.
    const auto float_sum = [](TypeId t) {
        return t == TypeId::Float32 || t == TypeId::Float64;
    };
    const dstd::Span<const TypeId> made =
        cw.any() ? cw.windows->types() : dstd::Span<const TypeId>{};
    for (const AggSpec& sp : specs) {
        if (sp.op != AggOp::Sum && sp.op != AggOp::Mean) continue;
        if (sp.value_col < 0 ||
            static_cast<std::size_t>(sp.value_col) >= values.size())
            continue;
        const auto col = static_cast<std::size_t>(sp.value_col);
        // A computed root's compiled type can name the input type of an
        // arithmetic kernel that promotes it (Float16 to Float32, a decimal to
        // Float64).
        bool computed = false;
        for (std::size_t j = 0; j < cw.slots.size() && j < made.size(); ++j)
            if (cw.slots[j] == col) {
                computed = true;
                if (float_sum(arithmetic_type(made[j]))) return true;
                break;
            }
        if (!computed && values[col] != nullptr &&
            float_sum(values[col]->type()))
            return true;
    }
    return false;
}

// Aggregates whose bits do not depend on the order rows reach a group: count,
// min, max and an integer sum or mean. The packed driver's pages arrive in no
// fixed order, so it takes only these; a float sum or mean goes to the by-key
// driver, which folds a group's rows in row order.
bool order_free(dstd::Span<const AggSpec> specs,
                dstd::Span<const Series* const> values) {
    for (const AggSpec& sp : specs) {
        switch (sp.op) {
            case AggOp::Count:
            case AggOp::CountValid:
            case AggOp::Min:
            case AggOp::Max:
                break;
            // An integer mean is its exact sum over its count.
            case AggOp::Sum:
            case AggOp::Mean:
                if (sp.value_col < 0) return false;
                switch (
                    values[static_cast<std::size_t>(sp.value_col)]->type()) {
                    case TypeId::Int8:
                    case TypeId::Int16:
                    case TypeId::Int32:
                    case TypeId::Int64:
                    case TypeId::Uint8:
                    case TypeId::Uint16:
                    case TypeId::Uint32:
                    case TypeId::Uint64:
                        break;
                    default:
                        return false;
                }
                break;
            default:
                return false;
        }
    }
    return true;
}

// Many groups on a string key: each chunk scatters its rows (row and
// hash, key words, values) into a page per partition by hash, and a full
// page goes to the partition's queue, where the thread that filled it (or
// whoever holds the partition) folds it into the partition's state, whose
// table fits the first-level cache; no barrier between packing and
// aggregating, and the pages in flight stay few. The groups go back into
// first-seen order. Nullopt when the shape does not pack or the groups
// are few, where the chunked partials are cheaper than the scatter.
dstd::Optional<DataFrame> group_agg_partitioned(
    dstd::Span<const Series* const> in_keys,
    dstd::Span<const Series* const> in_values, dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::String> key_names, std::size_t drop_keys = 0) {
    // Four partitions per thread: tables small enough for the first-level
    // cache, and the final drain's rounds divide the thread count.
    const auto threads = static_cast<std::int64_t>(std::max<std::size_t>(
        2, dftracer::utils::common::hardware_concurrency()));
    const auto PARTITIONS = static_cast<std::size_t>(4 * threads);
    const std::int64_t n = in_keys.empty() ? 0 : in_keys[0]->length();
    if (n <= 16 * AGG_GRAIN) return dstd::nullopt;
    if (!order_free(specs, in_values)) return dstd::nullopt;
    // It packs rows of whole columns; chunked ones go to the windowed drivers.
    if (any_chunked(in_keys) || any_chunked(in_values)) return dstd::nullopt;
    if (std::none_of(in_keys.begin(), in_keys.end(), [](const Series* c) {
            switch (c->type()) {
                case TypeId::String:
                case TypeId::Binary:
                case TypeId::LargeString:
                case TypeId::LargeBinary:
                    return true;
                default:
                    return false;
            }
        }))
        return dstd::nullopt;
    dstd::Vector<Series> owned;
    owned.reserve(in_keys.size() + in_values.size());
    auto flat = [&](dstd::Span<const Series* const> cols, bool key) {
        dstd::Vector<const Series*> out;
        for (const Series* c : cols) {
            owned.push_back(flat_or_ref(*c, key));
            out.push_back(&owned.back());
        }
        return out;
    };
    const dstd::Vector<const Series*> keys = flat(in_keys, true);
    const dstd::Vector<const Series*> values = flat(in_values, false);
    AggPacked shape;
    AggStatePtr probe =
        agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    // Integer keys have the direct table, which the scatter cannot beat.
    if (!agg_pack_shape(*probe, keys, values, shape) || !shape.strings)
        return dstd::nullopt;
    // A rejected layout is reported by the plain driver, which runs next.
    if (!agg_accumulate(*probe, keys, values, 0, AGG_GRAIN / 4))
        return dstd::nullopt;
    if (probe->ngroups() < MANY_GROUPS) return dstd::nullopt;

    // No barriers: a thread packs its chunk into a page per partition and,
    // when a page fills, queues it on the partition and drains that queue
    // into the partition's state if no one else holds it (else the holder
    // will). The pages in flight are the ones filled while a holder was
    // busy, so memory is the partial pages plus little.
    struct Partition {
        std::atomic<bool> held{false};  // the state's owner
        dstd::ConcurrentQueue<dstd::UniquePtr<std::uint64_t[]>> queue;
        AggStatePtr state;
    };
    dstd::Vector<Partition> partitions(PARTITIONS);
    for (Partition& part : partitions)
        part.state = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    const std::size_t per_page = AggPages::PAGE_WORDS / shape.stride;
    auto drain = [&](std::size_t p) {
        Partition& part = partitions[p];
        if (part.held.exchange(true, std::memory_order_acquire)) return;
        for (;;) {
            AggPages view;
            view.open(shape.stride);
            view.pages.resize(64);
            const std::size_t got =
                part.queue.try_dequeue_bulk(view.pages.begin(), 64);
            if (got == 0) break;
            view.pages.resize(got);
            view.count = got * per_page;
            agg_accumulate_packed(*part.state, keys, values, shape, view);
        }
        part.held.store(false, std::memory_order_release);
    };
    using Pages = dstd::Vector<AggPages>;
    dstd::Vector<dstd::UniquePtr<Pages>> pool;
    std::mutex pool_mutex;
    std::atomic<bool> packed{true};
    parallel_for(n, AGG_GRAIN, [&](std::int64_t b, std::int64_t e) {
        if (!packed.load(std::memory_order_relaxed)) return;
        dstd::UniquePtr<Pages> pages;
        {
            const std::lock_guard<std::mutex> lock(pool_mutex);
            if (!pool.empty()) {
                pages = std::move(pool.back());
                pool.pop_back();
            }
        }
        if (!pages) pages = dstd::make_unique<Pages>(PARTITIONS);
        auto full = [&](std::size_t p) {
            for (auto& page : (*pages)[p].release())
                partitions[p].queue.enqueue(std::move(page));
            drain(p);
        };
        if (!agg_pack(*probe, keys, values, b, e, shape, *pages, full))
            packed.store(false, std::memory_order_relaxed);
        const std::lock_guard<std::mutex> lock(pool_mutex);
        pool.push_back(std::move(pages));
    });
    if (!packed.load()) return dstd::nullopt;
    // The partial pages and whatever is still queued, one partition per
    // task, no holder to wait for.
    dstd::Vector<AggStatePtr> states(PARTITIONS);
    parallel_for(static_cast<std::int64_t>(PARTITIONS), 1,
                 [&](std::int64_t p0, std::int64_t p1) {
                     for (std::int64_t p = p0; p < p1; ++p) {
                         const auto pi = static_cast<std::size_t>(p);
                         drain(pi);
                         for (const dstd::UniquePtr<Pages>& pages : pool) {
                             AggPages& rest = (*pages)[pi];
                             if (rest.count > 0)
                                 agg_accumulate_packed(*partitions[pi].state,
                                                       keys, values, shape,
                                                       rest);
                             rest.pages.clear();
                         }
                         states[pi] = std::move(partitions[pi].state);
                     }
                 });
    pool.clear();
    if (dstd::Optional<DataFrame> out =
            finalize_in_place(states, key_names, drop_keys))
        return out;
    dstd::Vector<DataFrame> parts(PARTITIONS);
    dstd::Vector<dstd::Vector<std::int64_t>> first(PARTITIONS);
    parallel_for(static_cast<std::int64_t>(PARTITIONS), 1,
                 [&](std::int64_t p0, std::int64_t p1) {
                     for (std::int64_t p = p0; p < p1; ++p) {
                         const auto pi = static_cast<std::size_t>(p);
                         if (states[pi]->ngroups() == 0) continue;
                         first[pi] = states[pi]->group_first_row;
                         parts[pi] = agg_finalize(*states[pi], key_names);
                         states[pi].reset();  // frees the settled moments
                     }
                 });
    return stitch_in_first_seen_order(parts, first, drop_keys);
}

// Whether the by-key driver can take these keys and aggregates: keys whose
// equality is the equality of their bytes, and no state that depends on the
// order of rows (a tie, a bounded counter), which would change with the order
// the morsels reach a partition.
bool by_key_eligible(dstd::Span<const Series* const> in_keys,
                     dstd::Span<const AggSpec> specs) {
    for (const Series* c : in_keys) {
        switch (c->type()) {
            case TypeId::String:
            case TypeId::Int8:
            case TypeId::Int16:
            case TypeId::Int32:
            case TypeId::Int64:
            case TypeId::Uint8:
            case TypeId::Uint16:
            case TypeId::Uint32:
            case TypeId::Uint64:
                break;
            default:
                return false;
        }
    }
    AggStatePtr probe =
        agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    return !(probe->has_arg || probe->has_apos || probe->has_lst ||
             probe->has_ss);
}

// Many groups on a key the packed driver cannot hold (a string over 16 bytes,
// an integer): every row goes to a partition by a hash of its key, a morsel at
// a time, and is folded into a state of that partition, so the groups are
// disjoint, nothing is merged, and the state is one copy of the groups where
// the per-thread partials hold one copy per thread. No array or copy has a
// size in rows beyond the morsels in flight. Each row keeps its original row
// number, so First, Last and the group order hold. Nullopt for a key whose
// equality is not the equality of its bytes (floats, decimals, lists), state
// that depends on the order of rows (arg_max, top-k, space-saving), a small
// frame, or few groups unless @p keep_few (a float sum needs row order).
dstd::Result<dstd::Optional<DataFrame>> group_agg_by_key_hash(
    dstd::Span<const Series* const> in_keys,
    dstd::Span<const Series* const> in_values, dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::String> key_names, std::size_t drop_keys = 0,
    const Computed* cw = nullptr, bool keep_few = false) {
    using Maybe = dstd::Result<dstd::Optional<DataFrame>>;
    auto none = [] { return Maybe(dstd::Optional<DataFrame>()); };
    // Threshold set from benchmarks/groupby_analyzer_bench.py; below it the
    // single state wins. Up to 4 * AGG_GRAIN rows the lanes win until the
    // groups are estimated at LANE_MANY_GROUPS; above, until a probe shows
    // MANY_GROUPS and LANE_CAP_GROUPS. In the by-key driver a group sees its
    // rows in row order, so its bits do not depend on the frame size or the
    // thread count; the lanes give the same bits for one frame on every run
    // and thread count.
    constexpr std::int64_t MIN_ROWS = AGG_GRAIN;
    const std::int64_t n = in_keys.empty() ? 0 : in_keys[0]->length();
    if (n <= MIN_ROWS || agg_specs_serial(specs)) return none();
    if (!by_key_eligible(in_keys, specs)) return none();
    dstd::Vector<Series> owned;
    owned.reserve(in_keys.size() + in_values.size());
    auto flat = [&](dstd::Span<const Series* const> cols, bool key) {
        dstd::Vector<const Series*> out;
        for (const Series* c : cols) {
            if (c == nullptr) {
                out.push_back(nullptr);
                continue;
            }
            owned.push_back(held_input(*c, key));
            out.push_back(&owned.back());
        }
        return out;
    };
    const dstd::Vector<const Series*> keys = flat(in_keys, true);
    const dstd::Vector<const Series*> values = flat(in_values, false);
    const bool computed = cw != nullptr && cw->any();
    const bool windowed = computed || any_chunked(keys) || any_chunked(values);
    const Computed& windows = cw != nullptr ? *cw : NO_COMPUTED;
    std::size_t groups_hint = 0;
    {
        AggStatePtr probe =
            agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
        // A rejected layout is reported by the state driver, which runs next.
        const bool lane_range = n <= 4 * AGG_GRAIN;
        const std::int64_t rows =
            std::min(n, lane_range ? LANE_ROUTE_PROBE : ROUTE_PROBE);
        Window w;
        if (windowed && !load_window(keys, values, windows, 0, rows, w))
            return none();
        const bool folded =
            windowed
                ? agg_accumulate(*probe, w.keys, w.values).has_value()
                : agg_accumulate(*probe, keys, values, 0, rows).has_value();
        if (!folded) return none();
        const std::size_t cells_cap =
            LANE_CAP_CELLS / (static_cast<std::size_t>(LANES) *
                              std::max<std::size_t>(specs.size(), 1));
        const bool few = lane_range
                             ? estimate_groups(*probe, n) <
                                   static_cast<std::size_t>(LANE_MANY_GROUPS)
                             : probe->ngroups() < MANY_GROUPS ||
                                   estimate_groups(*probe, n) <
                                       std::min(LANE_CAP_GROUPS, cells_cap);
        if (few && !keep_few) return none();
        groups_hint = estimate_groups(*probe, n);
    }

    // Four partitions per thread keep each table small, but each partition
    // also holds its own specs and a reserve, which outweigh a few hundred
    // groups: a partition takes at least MIN_PARTITION_GROUPS groups, and
    // every thread still gets one.
    constexpr std::size_t MIN_PARTITION_GROUPS = 1024;
    const auto threads = std::max<std::size_t>(
        2, dftracer::utils::common::hardware_concurrency());
    const std::size_t PARTITIONS =
        std::clamp(groups_hint / MIN_PARTITION_GROUPS, threads, 4 * threads);
    dstd::Vector<bool> nullable(keys.size());
    for (std::size_t j = 0; j < keys.size(); ++j)
        nullable[j] = keys[j]->null_count() > 0;
    constexpr std::uint64_t NULL_KEY =
        dftracer::utils::dstd::hash::GOLDEN_RATIO;

    // The key and value columns, shared, not copied. A computed value is not
    // in it: each morsel evaluates its rows into `made`.
    DataFrame src;
    for (const Series* c : keys) {
        src.names.push_back(
            dstd::SharedString{dstd::fmt<"k{}">(src.columns.size())});
        src.columns.push_back(c->share());
    }
    dstd::Vector<std::size_t> src_at(values.size(), 0);
    for (std::size_t j = 0; j < values.size(); ++j) {
        if (values[j] == nullptr) continue;
        src_at[j] = src.columns.size();
        src.names.push_back(
            dstd::SharedString{dstd::fmt<"v{}">(src.columns.size())});
        src.columns.push_back(values[j]->share());
    }
    dstd::Vector<std::size_t> made_at(values.size(), 0);
    if (computed)
        for (std::size_t j = 0; j < cw->slots.size(); ++j)
            made_at[cw->slots[j]] = j;
    dstd::Vector<AggStatePtr> states(PARTITIONS);
    for (AggStatePtr& st : states) {
        st = agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
        // An equal share, and a fifth over for the partitions a hash makes
        // larger than the mean.
        st->groups_hint = groups_hint / PARTITIONS * 6 / 5 + 16;
    }
    // Morsels go through in windows. A window's morsels are hashed together,
    // each into its rows in order of partition, then every partition folds
    // its rows from the window's morsels in morsel order, so a group sees its
    // rows in row order whatever the threads do: the same bits on every run
    // and for every thread count. What is held at once is one window's row
    // numbers and the few thousand rows a partition gathers, not the frame.
    // A window holds a morsel per thread, so the hash pass keeps every
    // thread busy. Its row numbers (a 4-byte word a row) and its computed
    // values (a word a value) each stay under WINDOW_BYTES, so what is held
    // does not grow with the thread count; four morsels are always allowed.
    constexpr std::int64_t WINDOW_BYTES = std::int64_t{8} << 20;
    std::int64_t window_cap = std::min<std::int64_t>(
        static_cast<std::int64_t>(threads),
        std::max<std::int64_t>(4, WINDOW_BYTES / (AGG_GRAIN * 4)));
    if (computed) {
        const auto per_morsel =
            AGG_GRAIN * 8 * static_cast<std::int64_t>(cw->slots.size());
        window_cap = std::min(
            window_cap, std::max<std::int64_t>(4, WINDOW_BYTES / per_morsel));
    }
    const std::int64_t WINDOW = std::max<std::int64_t>(1, window_cap);
    const std::int64_t nmorsels = (n + AGG_GRAIN - 1) / AGG_GRAIN;
    struct Bucketed {
        dstd::Vector<std::uint32_t> rows;  // row - morsel start, by partition
        dstd::Vector<std::int64_t> off;    // PARTITIONS + 1 offsets into rows
    };
    dstd::Vector<Bucketed> win(static_cast<std::size_t>(WINDOW));
    // The computed values of each morsel in the window, its rows from 0.
    dstd::Vector<DataFrame> made(static_cast<std::size_t>(WINDOW));
    // A chunked input is read through each morsel's flat slice of it, so a
    // partition's gather never spans chunks.
    const bool chunked_src = std::any_of(
        src.columns.begin(), src.columns.end(),
        [](const Series& c) { return c.encoding() == Encoding::Chunked; });
    dstd::Vector<DataFrame> held(
        static_cast<std::size_t>(chunked_src ? WINDOW : 0));
    // Keys hash from their buffers, a column at a time. A key that is not one
    // flat buffer (chunked, or text held by reference) is read through the
    // morsel's own flat slice.
    const bool flat_keys = std::all_of(
        keys.begin(), keys.end(),
        [](const Series* c) { return c->encoding() == Encoding::Flat; });
    dstd::Vector<KeyView> views;
    if (flat_keys)
        for (const Series* c : keys) views.emplace_back(*c);
    auto bucket_morsel = [&](std::int64_t m, Bucketed& out) {
        const std::int64_t b = m * AGG_GRAIN;
        const std::int64_t e = std::min(n, b + AGG_GRAIN);
        dstd::Vector<std::int32_t> bucket(static_cast<std::size_t>(e - b));
        dstd::Vector<std::uint64_t> hs(static_cast<std::size_t>(e - b), 0);
        out.off.assign(PARTITIONS + 1, 0);
        dstd::Vector<Series> sliced;
        dstd::Vector<KeyView> local;
        std::int64_t at = 0;
        if (!flat_keys) {
            sliced.reserve(keys.size());
            local.reserve(keys.size());
            for (const Series* c : keys) {
                sliced.push_back(window_slice(*c, b, e - b));
                local.emplace_back(sliced.back());
            }
            at = b;
        }
        const dstd::Vector<KeyView>& kvs = flat_keys ? views : local;
        for (std::size_t j = 0; j < kvs.size(); ++j) {
            const KeyView& kv = kvs[j];
            for (std::int64_t i = b; i < e; ++i) {
                const std::uint64_t v = nullable[j] && kv.is_null(i - at)
                                            ? NULL_KEY
                                            : kv.hash(i - at);
                std::uint64_t& h = hs[static_cast<std::size_t>(i - b)];
                h = dftracer::utils::dstd::hash::splitmix64(h ^ v);
            }
        }
        for (std::int64_t i = b; i < e; ++i) {
            const std::uint64_t h = hs[static_cast<std::size_t>(i - b)];
            const auto p =
                static_cast<std::int32_t>(((h >> 32) * PARTITIONS) >> 32);
            bucket[static_cast<std::size_t>(i - b)] = p;
            ++out.off[static_cast<std::size_t>(p) + 1];
        }
        for (std::size_t p = 0; p < PARTITIONS; ++p)
            out.off[p + 1] += out.off[p];
        out.rows.resize(static_cast<std::size_t>(e - b));
        dstd::Vector<std::int64_t> cur(out.off.begin(), out.off.end() - 1);
        for (std::int64_t i = b; i < e; ++i)
            out.rows[static_cast<std::size_t>(cur[static_cast<std::size_t>(
                bucket[static_cast<std::size_t>(i - b)])]++)] =
                static_cast<std::uint32_t>(i - b);
    };
    FirstError failed;
    for (std::int64_t w0 = 0; w0 < nmorsels; w0 += WINDOW) {
        const std::int64_t wn = std::min(WINDOW, nmorsels - w0);
        parallel_for(wn, 1, [&](std::int64_t m0, std::int64_t m1) {
            for (std::int64_t m = m0; m < m1; ++m) {
                bucket_morsel(w0 + m, win[static_cast<std::size_t>(m)]);
                const std::int64_t b = (w0 + m) * AGG_GRAIN;
                if (chunked_src) {
                    const std::int64_t len = std::min(n, b + AGG_GRAIN) - b;
                    DataFrame& h = held[static_cast<std::size_t>(m)];
                    h = DataFrame{};
                    h.names = src.names;
                    for (const Series& c : src.columns)
                        h.columns.push_back(window_slice(c, b, len));
                }
                if (!computed) continue;
                dstd::Result<dstd::Vector<Series>> cols =
                    cw->windows->eval(b, std::min(n, b + AGG_GRAIN) - b);
                if (!cols) {
                    failed.note(dstd::Result<void>(cols.error()));
                    continue;
                }
                DataFrame& out = made[static_cast<std::size_t>(m)];
                out = DataFrame{};
                for (Series& c : *cols) {
                    out.names.push_back(dstd::SharedString{
                        dstd::fmt<"c{}">(out.columns.size())});
                    out.columns.push_back(flat_or_ref(c, false));
                }
            }
        });
        if (failed.error) return *failed.error;
        parallel_for(
            static_cast<std::int64_t>(PARTITIONS), 1,
            [&](std::int64_t p0, std::int64_t p1) {
                for (std::int64_t p = p0; p < p1; ++p) {
                    const auto pi = static_cast<std::size_t>(p);
                    AggState& st = *states[pi];
                    for (std::int64_t m = 0; m < wn; ++m) {
                        const Bucketed& bk = win[static_cast<std::size_t>(m)];
                        if (bk.off[pi + 1] == bk.off[pi]) continue;
                        const std::int64_t at = (w0 + m) * AGG_GRAIN;
                        dstd::Vector<std::int64_t> mine;
                        mine.reserve(static_cast<std::size_t>(bk.off[pi + 1] -
                                                              bk.off[pi]));
                        for (std::int64_t r = bk.off[pi]; r < bk.off[pi + 1];
                             ++r)
                            mine.push_back(
                                at + bk.rows[static_cast<std::size_t>(r)]);
                        dstd::Vector<std::int64_t> local;
                        if (computed || chunked_src) {
                            local.reserve(mine.size());
                            for (const std::int64_t r : mine)
                                local.push_back(r - at);
                        }
                        const DataFrame sub =
                            chunked_src
                                ? rows_of(held[static_cast<std::size_t>(m)],
                                          local)
                                : rows_of(src, mine);
                        DataFrame sub_made;
                        if (computed)
                            sub_made = rows_of(
                                made[static_cast<std::size_t>(m)], local);
                        dstd::Vector<const Series*> sk, sv;
                        for (std::size_t j = 0; j < keys.size(); ++j)
                            sk.push_back(&sub.columns[j]);
                        for (std::size_t j = 0; j < values.size(); ++j)
                            sv.push_back(values[j] != nullptr
                                             ? &sub.columns[src_at[j]]
                                             : &sub_made.columns[made_at[j]]);
                        st.row_ids = mine.data();
                        dstd::Result<void> done = agg_accumulate(st, sk, sv);
                        st.row_ids = nullptr;
                        if (!done) {
                            failed.note(std::move(done));
                            return;
                        }
                    }
                }
            });
        if (failed.error) return *failed.error;
    }
    if (dstd::Optional<DataFrame> out =
            finalize_in_place(states, key_names, drop_keys))
        return Maybe(std::move(out));
    dstd::Vector<DataFrame> parts(PARTITIONS);
    dstd::Vector<dstd::Vector<std::int64_t>> first(PARTITIONS);
    std::atomic<bool> ok{true};
    parallel_for(static_cast<std::int64_t>(PARTITIONS), 1,
                 [&](std::int64_t p0, std::int64_t p1) {
                     for (std::int64_t p = p0; p < p1; ++p) {
                         const auto pi = static_cast<std::size_t>(p);
                         AggState& st = *states[pi];
                         if (!st.inited || st.ngroups() == 0) continue;
                         if (!agg_first_rows_known(st)) {
                             ok.store(false, std::memory_order_relaxed);
                             continue;
                         }
                         first[pi] = st.group_first_row;
                         parts[pi] = agg_finalize(st, key_names);
                         failed.note(agg_check(st));
                         states[pi].reset();  // frees the settled moments
                     }
                 });
    if (failed.error) return *failed.error;
    if (!ok.load()) return none();
    return Maybe(stitch_in_first_seen_order(parts, first, drop_keys));
}

// `drop_keys` leaves the first columns (the keys) out of the result: a column
// batch after the first has them already.
dstd::Result<DataFrame> group_agg_whole(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::String> key_names, std::size_t drop_keys = 0,
    const AggComputed* computed = nullptr) {
    dstd::Result<Computed> compiled = compile_computed(computed);
    if (!compiled) return compiled.error();
    const Computed& cw = *compiled;
    // The packed driver reads whole columns; computed values go to the
    // drivers below, which evaluate them a window at a time.
    if (!cw.any())
        if (dstd::Optional<DataFrame> out = group_agg_partitioned(
                keys, values, specs, key_names, drop_keys))
            return std::move(*out);
    // A frame the lanes can hold is folded in lanes at once, and lane 0's
    // first rows decide whether the groups are many: then the lanes are
    // dropped and the by-key driver runs, else nothing waited.
    const std::int64_t n = keys.empty() ? 0 : keys[0]->length();
    std::atomic<bool> many{false};
    AggStatePtr folded;
    const bool row_order = n > AGG_GRAIN && row_order_sums(specs, values, cw);
    if (n > AGG_GRAIN && n <= 4 * AGG_GRAIN && !agg_specs_serial(specs) &&
        by_key_eligible(keys, specs) && !row_order) {
        dstd::Result<AggStatePtr> lanes = group_agg_lanes(
            keys, values, dstd::Vector<AggSpec>(specs), &many, &cw);
        if (!lanes) return lanes.error();
        folded = std::move(*lanes);
    }
    if (!folded) {
        dstd::Result<dstd::Optional<DataFrame>> hashed = group_agg_by_key_hash(
            keys, values, specs, key_names, drop_keys, &cw, row_order);
        if (!hashed) return hashed.error();
        if (*hashed) return std::move(**hashed);
        dstd::Result<AggStatePtr> lanes =
            group_agg_lanes(keys, values, std::move(specs), nullptr, &cw);
        if (!lanes) return lanes.error();
        folded = std::move(*lanes);
    }
    dstd::Result<AggStatePtr> state = std::move(folded);
    DataFrame whole = agg_finalize(**state, key_names);
    if (dstd::Result<void> checked = agg_check(**state); !checked)
        return checked.error();
    if (drop_keys != 0 && whole.columns.size() >= drop_keys) {
        whole.names.erase(
            whole.names.begin(),
            whole.names.begin() + static_cast<std::ptrdiff_t>(drop_keys));
        whole.columns.erase(
            whole.columns.begin(),
            whole.columns.begin() + static_cast<std::ptrdiff_t>(drop_keys));
    }
    return whole;
}

// Aggregates whose state is a FieldStat of one value column and nothing else.
bool one_column_state(AggOp op) {
    switch (op) {
        case AggOp::Count:
        case AggOp::CountValid:
        case AggOp::Sum:
        case AggOp::Min:
        case AggOp::Max:
        case AggOp::Mean:
        case AggOp::Var:
        case AggOp::Std:
        case AggOp::Skew:
        case AggOp::Kurt:
        case AggOp::SkewUnbiased:
        case AggOp::KurtUnbiased:
        case AggOp::SumSq:
            return true;
        default:
            return false;
    }
}

// Bytes of one (column, group) cell of state for the aggregates over it: a
// light row's words (count, then sum, min, max as asked, and the three moment
// words of a variance or standard deviation), or a whole FieldStat when a
// skew, a kurtosis or a sum of squares needs its higher moments.
std::int64_t cell_bytes(dstd::Span<const AggSpec> specs, std::int32_t col) {
    bool sum = false, min = false, max = false, mom = false;
    for (const AggSpec& sp : specs) {
        if (sp.value_col != col) continue;
        switch (sp.op) {
            case AggOp::Count:
            case AggOp::CountValid:
                break;
            case AggOp::Sum:
            case AggOp::Mean:
                sum = true;
                break;
            case AggOp::Min:
                min = true;
                break;
            case AggOp::Max:
                max = true;
                break;
            case AggOp::Var:
            case AggOp::Std:
                mom = true;
                break;
            default:
                return static_cast<std::int64_t>(sizeof(FieldStat));
        }
    }
    if (!mom) return 32;  // the count, sum, min and max cells
    return static_cast<std::int64_t>(8 * (1 + 3 + static_cast<int>(sum) +
                                          static_cast<int>(min) +
                                          static_cast<int>(max)));
}

// Many groups over many value columns: the state of every (column, group)
// cell would be held at once. The columns are aggregated a few at a time
// instead, each batch its own pass over the keys, so the state held is that of
// the batch, and the groups come out in first-seen order in every pass.
// Nullopt when the aggregates, or the number of groups, do not call for it.
dstd::Result<dstd::Optional<DataFrame>> group_agg_in_batches(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::String> key_names, const AggComputed* computed) {
    using Maybe = dstd::Result<dstd::Optional<DataFrame>>;
    auto none = [] { return Maybe(dstd::Optional<DataFrame>()); };
    // The state one batch may hold. The passes over the keys grow as columns /
    // batch width.
    constexpr std::int64_t BATCH_STATE_BYTES = 8 << 20;
    constexpr std::size_t FIRST_BATCH = 1;
    const std::int64_t n = keys.empty() ? 0 : keys[0]->length();
    if (n <= 4 * AGG_GRAIN) return none();
    for (const AggSpec& sp : specs)
        if (!one_column_state(sp.op)) return none();
    // The value columns the aggregates read, in order of first use.
    dstd::Vector<std::int32_t> used;
    for (const AggSpec& sp : specs)
        if (sp.value_col >= 0 &&
            std::find(used.begin(), used.end(), sp.value_col) == used.end())
            used.push_back(sp.value_col);
    if (used.size() <= FIRST_BATCH) return none();
    // The count, sum, min and max cells are small next to the output; it is
    // the moments (a FieldStat a cell) that a batch bounds.
    if (std::none_of(used.begin(), used.end(),
                     [&](std::int32_t c) { return cell_bytes(specs, c) > 32; }))
        return none();
    {
        dstd::Vector<Series> owned;
        owned.reserve(keys.size());
        dstd::Vector<const Series*> ks;
        for (const Series* c : keys) {
            owned.push_back(held_input(*c, true));
            ks.push_back(&owned.back());
        }
        dstd::Result<Computed> cw = compile_computed(computed);
        if (!cw) return cw.error();
        Window w;
        dstd::Vector<Series> owned_values;
        owned_values.reserve(values.size());
        dstd::Vector<const Series*> vs;
        if (cw->any() || any_chunked(ks) || any_chunked(values)) {
            if (!load_window(ks, values, *cw, 0, AGG_GRAIN / 4, w))
                return none();
            ks = w.keys;
            vs = w.values;
        } else {
            for (const Series* c : values) {
                owned_values.push_back(flat_or_ref(*c, false));
                vs.push_back(&owned_values.back());
            }
        }
        AggStatePtr probe =
            agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
        // A rejected layout is reported by the whole-frame driver, which runs
        // next.
        if (!agg_accumulate(*probe, ks, vs, 0, AGG_GRAIN / 4)) return none();
        if (probe->ngroups() < MANY_GROUPS) return none();
    }
    // One batch: the aggregates over `cols`, reading a values list of those
    // columns alone. Count (no column) rides with the first batch.
    auto run = [&](std::size_t from, std::size_t count, bool with_counts) {
        const dstd::Vector<std::int32_t> cols(used.begin() + from,
                                              used.begin() + from + count);
        dstd::Vector<AggSpec> sub;
        for (const AggSpec& sp : specs) {
            AggSpec s = sp;
            if (sp.value_col < 0) {
                if (!with_counts) continue;
            } else {
                const auto at =
                    std::find(cols.begin(), cols.end(), sp.value_col);
                if (at == cols.end()) continue;
                s.value_col = static_cast<std::int32_t>(at - cols.begin());
            }
            sub.push_back(std::move(s));
        }
        dstd::Vector<const Series*> vs;
        dstd::Vector<Expr> roots;
        for (const std::int32_t c : cols) {
            vs.push_back(values[static_cast<std::size_t>(c)]);
            if (computed != nullptr)
                roots.push_back(computed->roots[static_cast<std::size_t>(c)]);
        }
        const AggComputed part{roots, computed != nullptr
                                          ? computed->inputs
                                          : dstd::Span<const Series* const>()};
        return group_agg_whole(keys, vs, std::move(sub), key_names,
                               from == 0 ? 0 : keys.size(),
                               computed != nullptr ? &part : nullptr);
    };
    dstd::Vector<dstd::SharedString> made_names;
    dstd::Vector<Series> made;
    dstd::Vector<Series> key_cols;
    auto keep = [&](DataFrame& df, bool first) {
        for (std::size_t j = 0; j < df.columns.size(); ++j) {
            if (first && j < keys.size()) {
                key_cols.push_back(std::move(df.columns[j]));
            } else {
                made_names.push_back(df.names[j]);
                made.push_back(std::move(df.columns[j]));
            }
        }
    };
    dstd::Result<DataFrame> head_run = run(0, FIRST_BATCH, true);
    if (!head_run) return head_run.error();
    DataFrame head = std::move(*head_run);
    const std::int64_t groups =
        head.columns.empty() ? 0 : head.columns[0].length();
    keep(head, true);
    std::int64_t widest = 0;
    for (const std::int32_t c : used)
        widest = std::max(widest, cell_bytes(specs, c));
    const std::int64_t width = std::max<std::int64_t>(
        1, BATCH_STATE_BYTES / std::max<std::int64_t>(1, groups * widest));
    for (std::size_t at = FIRST_BATCH; at < used.size();) {
        const std::size_t count =
            static_cast<std::size_t>(std::min<std::int64_t>(
                width, static_cast<std::int64_t>(used.size() - at)));
        dstd::Result<DataFrame> next_run = run(at, count, false);
        if (!next_run) return next_run.error();
        DataFrame next = std::move(*next_run);
        keep(next, false);
        at += count;
    }
    // The columns back in the order the aggregates were asked for.
    DataFrame out;
    for (std::size_t k = 0; k < keys.size(); ++k) {
        out.names.push_back(dstd::SharedString{key_names[k]});
        out.columns.push_back(std::move(key_cols[k]));
    }
    for (const AggSpec& sp : specs)
        for (std::size_t j = 0; j < made.size(); ++j)
            if (made_names[j] == sp.out) {
                out.names.push_back(made_names[j]);
                out.columns.push_back(std::move(made[j]));
                break;
            }
    return Maybe(std::move(out));
}

}  // namespace

namespace {

// The sum of a FLAT Float64 column in the fixed pairwise order. The fold
// starts at -0.0, so a zero total is -0.0 when every value is -0.0.
dstd::Optional<double> keyless_float_sum(const Series& v) {
    const dstd::Result<dftu_scalar> total = sum(v);
    if (!total || total->kind != DFTU_SCALAR_TAG_F64) return dstd::nullopt;
    if (total->value.d != 0.0) return total->value.d;
    if (v.count() == 0) return dstd::nullopt;
    const double* x = v.data<double>();
    for (std::int64_t i = 0; i < v.length(); ++i)
        if (!v.is_null(i) && !std::signbit(x[i])) return 0.0;
    return -0.0;
}

// The sum of a FLAT Int64 column when its bounds rule out a sum past the
// int64 range, where the fold gives null. A null-free column takes one pass
// for the sum and the bounds.
dstd::Optional<std::int64_t> keyless_int_sum(const Series& v) {
    std::int64_t lo = 0, hi = 0, total = 0;
    if (v.null_count() == 0 && v.handle()->data.block()) {
        struct Bounds {
            std::int64_t lo, hi;
            std::uint64_t sum;
        };
        const std::int64_t* x = v.data<std::int64_t>();
        const Bounds b = parallel_reduce<Bounds>(
            v.length(), std::int64_t{1} << 16, Bounds{INT64_MAX, INT64_MIN, 0},
            [&](std::int64_t begin, std::int64_t end) {
                Bounds r{INT64_MAX, INT64_MIN, 0};
                for (std::int64_t i = begin; i < end; ++i) {
                    r.lo = x[i] < r.lo ? x[i] : r.lo;
                    r.hi = x[i] > r.hi ? x[i] : r.hi;
                    r.sum += static_cast<std::uint64_t>(x[i]);
                }
                return r;
            },
            [](const Bounds& l, const Bounds& r) {
                return Bounds{l.lo < r.lo ? l.lo : r.lo,
                              l.hi > r.hi ? l.hi : r.hi, l.sum + r.sum};
            });
        lo = b.lo;
        hi = b.hi;
        total = static_cast<std::int64_t>(b.sum);
    } else {
        const dstd::Result<dftu_scalar> a = min(v);
        const dstd::Result<dftu_scalar> z = max(v);
        if (!a || !z) return dstd::nullopt;
        if (a->kind != DFTU_SCALAR_TAG_I64 || z->kind != DFTU_SCALAR_TAG_I64) {
            // No valid row: the sum of nothing.
            const dstd::Result<dftu_scalar> s = sum(v);
            if (!s || s->kind != DFTU_SCALAR_TAG_I64) return dstd::nullopt;
            return s->value.i;
        }
        lo = a->value.i;
        hi = z->value.i;
        const dstd::Result<dftu_scalar> s = sum(v);
        if (!s || s->kind != DFTU_SCALAR_TAG_I64) return dstd::nullopt;
        total = s->value.i;
    }
    if (lo == INT64_MIN) return dstd::nullopt;
    const std::int64_t bound = std::max(lo < 0 ? -lo : lo, hi < 0 ? -hi : hi);
    if (bound != 0 && v.count() > INT64_MAX / bound) return dstd::nullopt;
    return total;
}

bool quantile_key(const Series& c);

// A reduction with no keys that one column kernel answers as the group fold
// does: the fold would push every value into one group's state and sort it,
// where the kernel selects. A float sum, mean, var or std adds in a fixed
// pairwise order, so it can differ from the serial fold in the last bits.
// Null when the spec needs the fold.
dstd::Optional<Series> keyless_reduce(const AggSpec& spec,
                                      dstd::Span<const Series* const> values,
                                      std::int64_t rows) {
    if (spec.op == AggOp::Count) {
        const std::int64_t n = rows;
        return Series::flat_i64(&n, 1);
    }
    if (spec.value_col < 0 ||
        static_cast<std::size_t>(spec.value_col) >= values.size())
        return dstd::nullopt;
    const Series* v = values[static_cast<std::size_t>(spec.value_col)];
    if (v != nullptr && spec.op == AggOp::Distinct && quantile_key(*v)) {
        // The sketch keeps k values and is exact below k; there the exact
        // count is the same number.
        const std::int64_t distinct = v->nunique();
        if (distinct >= static_cast<std::int64_t>(
                            agg_param_k(spec.param, AGG_DISTINCT_DEFAULT_K)))
            return dstd::nullopt;
        return Series::flat_i64(&distinct, 1);
    }
    if (v == nullptr || v->encoding() != Encoding::Flat) return dstd::nullopt;
    const TypeId t = v->type();
    switch (spec.op) {
        case AggOp::CountValid: {
            const std::int64_t n = v->count();
            return Series::flat_i64(&n, 1);
        }
        case AggOp::Sum: {
            if (t == TypeId::Float64) {
                const dstd::Optional<double> total = keyless_float_sum(*v);
                if (!total) return dstd::nullopt;
                return Series::flat_f64(&*total, 1);
            }
            if (t != TypeId::Int64) return dstd::nullopt;
            const dstd::Optional<std::int64_t> total = keyless_int_sum(*v);
            if (!total) return dstd::nullopt;
            return Series::flat_i64(&*total, 1);
        }
        case AggOp::Mean: {
            if (t != TypeId::Float64 && t != TypeId::Int64)
                return dstd::nullopt;
            const std::int64_t n = v->count();
            if (n == 0) return Series::nulls(TypeId::Float64, 1);
            double total = 0.0;
            if (t == TypeId::Float64) {
                const dstd::Optional<double> s = keyless_float_sum(*v);
                if (!s) return dstd::nullopt;
                total = *s;
            } else {
                const dstd::Optional<std::int64_t> s = keyless_int_sum(*v);
                if (!s) return dstd::nullopt;
                total = static_cast<double>(*s);
            }
            const double mean = total / static_cast<double>(n);
            return Series::flat_f64(&mean, 1);
        }
        case AggOp::Var:
        case AggOp::Std: {
            if (t != TypeId::Float64 && t != TypeId::Int64)
                return dstd::nullopt;
            // The fold's own moments, reduced over the whole column at once;
            // below two values the cell is null, as the fold has it.
            const FieldStat fs = field_stat_reduce(*v, 0, v->length());
            if (fs.n < 2) return Series::nulls(TypeId::Float64, 1);
            const double r =
                spec.op == AggOp::Var ? fs.variance(true) : fs.stddev(true);
            return Series::flat_f64(&r, 1);
        }
        case AggOp::Min:
        case AggOp::Max: {
            // The fold widens a narrow integer to 64 bits.
            if (t != TypeId::Int64 && t != TypeId::Uint64 &&
                t != TypeId::Float64)
                return dstd::nullopt;
            const std::int64_t at =
                spec.op == AggOp::Min ? v->arg_min() : v->arg_max();
            if (at < 0) return Series::nulls(t, 1);
            return v->take(dstd::Span<const std::int64_t>(&at, 1));
        }
        case AggOp::Quantile: {
            // A level outside [0, 1] or NaN goes to the fold, which reports it.
            if (!is_arithmetic_type(t) || !(spec.param >= 0.0) ||
                !(spec.param <= 1.0))
                return dstd::nullopt;
            if (v->count() == 0) return Series::nulls(TypeId::Float64, 1);
            const double q = quantile(*v, spec.param, spec.interp, spec.form);
            return Series::flat_f64(&q, 1);
        }
        default:
            return dstd::nullopt;
    }
}

// One cell per spec; a spec the kernels cannot answer gets an invalid
// Series, for the fold to fill. An exact distinct count is a full pass that
// the fold redoes as a sketch, so it runs only when every other spec is done.
DataFrame keyless_agg(dstd::Span<const Series* const> values,
                      dstd::Span<const AggSpec> specs, std::int64_t rows) {
    DataFrame out;
    out.names.reserve(specs.size());
    out.columns.resize(specs.size());
    bool all = true;
    for (std::size_t i = 0; i < specs.size(); ++i) {
        out.names.push_back(dstd::SharedString{specs[i].out});
        if (specs[i].op == AggOp::Distinct) continue;
        dstd::Optional<Series> one = keyless_reduce(specs[i], values, rows);
        if (one) out.columns[i] = std::move(*one);
        all = all && one.has_value();
    }
    if (all)
        for (std::size_t i = 0; i < specs.size(); ++i)
            if (specs[i].op == AggOp::Distinct)
                if (dstd::Optional<Series> one =
                        keyless_reduce(specs[i], values, rows))
                    out.columns[i] = std::move(*one);
    return out;
}

bool quantile_key(const Series& c) {
    if (c.encoding() != Encoding::Flat && c.encoding() != Encoding::View)
        return false;
    switch (c.type()) {
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return true;
        default:
            return false;
    }
}

// A key the by-id route takes: what quantile_key takes, or an integer
// SELECTION over a FLAT column, read through its indices.
bool by_ids_key(const Series& c) {
    if (c.encoding() != Encoding::Selection) return quantile_key(c);
    switch (c.type()) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return flat_rows(*c.handle()).base != nullptr;
        default:
            return false;
    }
}

bool quantile_value(const Series& c) {
    if (!flat_rows(*c.handle()).base) return false;
    switch (c.type()) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
        case TypeId::Float32:
        case TypeId::Float64:
            return true;
        default:
            return false;
    }
}

bool bit_set(const std::uint8_t* m, std::int64_t r) {
    return !m || ((m[r >> 3] >> (r & 7)) & 1);
}

template <class T>
void scatter_values(const void* data, const std::uint8_t* validity,
                    const std::int64_t* idx, const std::uint8_t* also,
                    const std::int32_t* gid, std::int64_t b, std::int64_t e,
                    std::int64_t* pos, double* out) {
    const T* v = static_cast<const T*>(data);
    if (idx) {
        for (std::int64_t r = b; r < e; ++r) {
            const std::int64_t j = idx[r];
            if (j < 0 || !bit_set(validity, j) || !bit_set(also, r)) continue;
            out[pos[gid[r]]++] = static_cast<double>(v[j]);
        }
        return;
    }
    for (std::int64_t r = b; r < e; ++r) {
        if (!bit_set(validity, r) || !bit_set(also, r)) continue;
        out[pos[gid[r]]++] = static_cast<double>(v[r]);
    }
}

// Whether row `r` of `rows` holds a value.
bool row_present(const FlatRows& rows, const std::uint8_t* m, std::int64_t r) {
    const std::int64_t j = rows.idx ? rows.idx[r] : r;
    return j >= 0 && bit_set(m, j);
}

// The present cells of rows `b` .. `e` of `c` (where `also`, a validity
// bitmap or null, is set too) into `out` at `pos` of each row's group.
void scatter_column(const Series& c, const std::uint8_t* also,
                    const std::int32_t* gid, std::int64_t b, std::int64_t e,
                    std::int64_t* pos, double* out) {
    const FlatRows rows = flat_rows(*c.handle());
    const dftu_series& h = *rows.base;
    const void* d = h.data.data();
    const std::int64_t* x = rows.idx;
    const std::uint8_t* m = h.validity.block() ? h.validity.data() : nullptr;
    switch (c.type()) {
        case TypeId::Int8:
            return scatter_values<std::int8_t>(d, m, x, also, gid, b, e, pos,
                                               out);
        case TypeId::Int16:
            return scatter_values<std::int16_t>(d, m, x, also, gid, b, e, pos,
                                                out);
        case TypeId::Int32:
            return scatter_values<std::int32_t>(d, m, x, also, gid, b, e, pos,
                                                out);
        case TypeId::Int64:
            return scatter_values<std::int64_t>(d, m, x, also, gid, b, e, pos,
                                                out);
        case TypeId::Uint8:
            return scatter_values<std::uint8_t>(d, m, x, also, gid, b, e, pos,
                                                out);
        case TypeId::Uint16:
            return scatter_values<std::uint16_t>(d, m, x, also, gid, b, e, pos,
                                                 out);
        case TypeId::Uint32:
            return scatter_values<std::uint32_t>(d, m, x, also, gid, b, e, pos,
                                                 out);
        case TypeId::Uint64:
            return scatter_values<std::uint64_t>(d, m, x, also, gid, b, e, pos,
                                                 out);
        case TypeId::Float32:
            return scatter_values<float>(d, m, x, also, gid, b, e, pos, out);
        default:
            return scatter_values<double>(d, m, x, also, gid, b, e, pos, out);
    }
}

// Exact sums and present counts of an integer column by group id, when no
// partial sum of a group can pass 2^53. pandas' Kahan fold in row order then
// never rounds, so its sum is this exact one and the rows add in any order.
template <class T, class Ids>
bool exact_int_sums(const FlatRows& rows, const Ids& gid, std::int64_t n,
                    std::size_t G, dstd::Vector<std::int64_t>& sum,
                    dstd::Vector<std::int64_t>& cnt) {
    const T* v = reinterpret_cast<const T*>(rows.base->data.data());
    const std::uint8_t* m =
        rows.base->validity.block() ? rows.base->validity.data() : nullptr;
    const std::int64_t* idx = rows.idx;
    // A table of G sums a part, at most 64 parts and n / 8 entries past
    // the first: the count does not depend on the threads.
    constexpr std::int64_t MAX_PARTS = 64;
    const auto g = static_cast<std::int64_t>(G);
    const std::int64_t parts = std::max<std::int64_t>(
        1, std::min<std::int64_t>(MAX_PARTS,
                                  n / std::max<std::int64_t>(1, 8 * g)));
    const std::int64_t step = (n + parts - 1) / parts;
    auto magnitude = [](T x) {
        if constexpr (std::is_signed_v<T>)
            if (x < 0) return std::uint64_t{0} - static_cast<std::uint64_t>(x);
        return static_cast<std::uint64_t>(x);
    };
    // The sums wrap (no overflow) while the largest magnitude is found, and
    // they stand only when that magnitude keeps every partial sum within
    // 2^53, where they are the exact ones. Large tables first check the
    // magnitudes in a pass of their own: that read costs less than writing
    // tables a column that falls back would throw away.
    dstd::Vector<std::uint64_t> big(static_cast<std::size_t>(parts), 0);
    constexpr std::int64_t SMALL_TABLES = std::int64_t{1} << 16;
    if (parts * g > SMALL_TABLES) {
        parallel_for(parts, 1, [&](std::int64_t c0, std::int64_t c1) {
            for (std::int64_t c = c0; c < c1; ++c) {
                std::uint64_t b = 0;
                const std::int64_t e = std::min(n, (c + 1) * step);
                for (std::int64_t r = c * step; r < e; ++r) {
                    const std::int64_t j = idx ? idx[r] : r;
                    if (j < 0 || !bit_set(m, j)) continue;
                    b = std::max(b, magnitude(v[j]));
                }
                big[static_cast<std::size_t>(c)] = b;
            }
        });
        const std::uint64_t most = *std::max_element(big.begin(), big.end());
        if (most != 0 &&
            static_cast<std::uint64_t>(n) > (std::uint64_t{1} << 53) / most)
            return false;
    }
    sum.assign(static_cast<std::size_t>(parts) * G, 0);
    cnt.assign(static_cast<std::size_t>(parts) * G, 0);
    parallel_for(parts, 1, [&](std::int64_t c0, std::int64_t c1) {
        for (std::int64_t c = c0; c < c1; ++c) {
            auto* s = reinterpret_cast<std::uint64_t*>(sum.data()) +
                      static_cast<std::size_t>(c) * G;
            std::int64_t* k = cnt.data() + static_cast<std::size_t>(c) * G;
            const std::int64_t e = std::min(n, (c + 1) * step);
            std::uint64_t b = 0;
            if constexpr (requires { gid.plain_id(0); }) {
                // Every row present and read in place: no checks per row.
                if (!idx && !m && gid.plain()) {
                    for (std::int64_t r = c * step; r < e; ++r) {
                        const std::int32_t gr = gid.plain_id(r);
                        s[gr] += static_cast<std::uint64_t>(
                            static_cast<std::int64_t>(v[r]));
                        ++k[gr];
                        b = std::max(b, magnitude(v[r]));
                    }
                    big[static_cast<std::size_t>(c)] = b;
                    continue;
                }
            }
            for (std::int64_t r = c * step; r < e; ++r) {
                const std::int64_t j = idx ? idx[r] : r;
                if (j < 0 || !bit_set(m, j)) continue;
                const std::int32_t gr = gid(r);
                s[gr] +=
                    static_cast<std::uint64_t>(static_cast<std::int64_t>(v[j]));
                ++k[gr];
                b = std::max(b, magnitude(v[j]));
            }
            big[static_cast<std::size_t>(c)] = b;
        }
    });
    const std::uint64_t most = *std::max_element(big.begin(), big.end());
    if (most != 0 &&
        static_cast<std::uint64_t>(n) > (std::uint64_t{1} << 53) / most)
        return false;
    for (std::int64_t c = 1; c < parts; ++c)
        for (std::size_t i = 0; i < G; ++i) {
            sum[i] += sum[static_cast<std::size_t>(c) * G + i];
            cnt[i] += cnt[static_cast<std::size_t>(c) * G + i];
        }
    sum.resize(G);
    cnt.resize(G);
    return true;
}

template <class Ids>
bool exact_int_column_sums(const Series& c, const Ids& gid, std::int64_t n,
                           std::size_t G, dstd::Vector<std::int64_t>& sum,
                           dstd::Vector<std::int64_t>& cnt) {
    const FlatRows rows = flat_rows(*c.handle());
    if (!rows.base) return false;
    switch (c.type()) {
        case TypeId::Int8:
            return exact_int_sums<std::int8_t>(rows, gid, n, G, sum, cnt);
        case TypeId::Int16:
            return exact_int_sums<std::int16_t>(rows, gid, n, G, sum, cnt);
        case TypeId::Int32:
            return exact_int_sums<std::int32_t>(rows, gid, n, G, sum, cnt);
        case TypeId::Int64:
            return exact_int_sums<std::int64_t>(rows, gid, n, G, sum, cnt);
        case TypeId::Uint8:
            return exact_int_sums<std::uint8_t>(rows, gid, n, G, sum, cnt);
        case TypeId::Uint16:
            return exact_int_sums<std::uint16_t>(rows, gid, n, G, sum, cnt);
        case TypeId::Uint32:
            return exact_int_sums<std::uint32_t>(rows, gid, n, G, sum, cnt);
        case TypeId::Uint64:
            return exact_int_sums<std::uint64_t>(rows, gid, n, G, sum, cnt);
        default:
            return false;
    }
}

// The first row of each range id of the key column of `kr`, -1 for an id
// no row takes. Each part marks its ids' first rows; the first part that
// holds an id names its first row. Parts hold at most n / 8 entries past
// the first, whatever the thread count.
void range_first_rows(const KeyRange& kr, std::int64_t n, std::int64_t* first) {
    const auto G = static_cast<std::int64_t>(kr.width);
    const std::int64_t parts = std::max<std::int64_t>(
        1, std::min<std::int64_t>(64, n / std::max<std::int64_t>(1, 8 * G)));
    const std::int64_t step = (n + parts - 1) / parts;
    dstd::Vector<std::int64_t> at(static_cast<std::size_t>(parts * G), -1);
    auto go = [&](auto tag) {
        using K = decltype(tag);
        const RangeIds<K> ids(kr);
        parallel_for(parts, 1, [&](std::int64_t c0, std::int64_t c1) {
            for (std::int64_t c = c0; c < c1; ++c) {
                std::int64_t* f = at.data() + c * G;
                const std::int64_t e = std::min(n, (c + 1) * step);
                for (std::int64_t r = e - 1; r >= c * step; --r)
                    f[ids.plain() ? ids.plain_id(r) : ids(r)] = r;
            }
        });
    };
    switch (kr.type) {
        case TypeId::Int8:
            go(std::int8_t{});
            break;
        case TypeId::Int16:
            go(std::int16_t{});
            break;
        case TypeId::Int32:
            go(std::int32_t{});
            break;
        case TypeId::Int64:
            go(std::int64_t{});
            break;
        case TypeId::Uint8:
            go(std::uint8_t{});
            break;
        case TypeId::Uint16:
            go(std::uint16_t{});
            break;
        case TypeId::Uint32:
            go(std::uint32_t{});
            break;
        default:
            go(std::uint64_t{});
            break;
    }
    parallel_for(G, 1024, [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t g = b; g < e; ++g) {
            first[g] = -1;
            for (std::int64_t c = 0; c < parts; ++c)
                if (at[static_cast<std::size_t>(c * G + g)] >= 0) {
                    first[g] = at[static_cast<std::size_t>(c * G + g)];
                    break;
                }
        }
    });
}

// exact_int_column_sums over the range ids of the key column of `kr`.
bool exact_int_range_sums(const Series& c, const KeyRange& kr, std::int64_t n,
                          dstd::Vector<std::int64_t>& sum,
                          dstd::Vector<std::int64_t>& cnt) {
    auto go = [&](auto tag) {
        using K = decltype(tag);
        return exact_int_column_sums(c, RangeIds<K>(kr), n, kr.width, sum, cnt);
    };
    switch (kr.type) {
        case TypeId::Int8:
            return go(std::int8_t{});
        case TypeId::Int16:
            return go(std::int16_t{});
        case TypeId::Int32:
            return go(std::int32_t{});
        case TypeId::Int64:
            return go(std::int64_t{});
        case TypeId::Uint8:
            return go(std::uint8_t{});
        case TypeId::Uint16:
            return go(std::uint16_t{});
        case TypeId::Uint32:
            return go(std::uint32_t{});
        default:
            return go(std::uint64_t{});
    }
}

constexpr std::int64_t BY_IDS_ROWS = std::int64_t{1} << 17;
constexpr dstd::StringView BY_IDS_FIRST_ROW = "__dftu_by_ids_first_row";

dstd::Result<DataFrame> group_agg_impl(dstd::Span<const Series* const> keys,
                                       dstd::Span<const Series* const> values,
                                       dstd::Vector<AggSpec> specs,
                                       dstd::Span<const dstd::String> key_names,
                                       const AggComputed* computed);

// The output groups of the by-id path: their ids, and the first row of each,
// in the order of the output rows.
struct IdGroups {
    dstd::Vector<std::int32_t> id;
    dstd::Vector<std::int64_t> first;
};

template <class T>
void co_accumulate_typed(const dftu_series& y, const dftu_series& x,
                         const std::int32_t* gid, std::int64_t b,
                         std::int64_t e, CoStat* st) {
    const T* vy = reinterpret_cast<const T*>(y.data.data());
    const T* vx = reinterpret_cast<const T*>(x.data.data());
    const std::uint8_t* my = y.validity.block() ? y.validity.data() : nullptr;
    const std::uint8_t* mx = x.validity.block() ? x.validity.data() : nullptr;
    for (std::int64_t r = b; r < e; ++r)
        if (bit_set(my, r) && bit_set(mx, r))
            st[gid[r]].add(static_cast<double>(vx[r]),
                           static_cast<double>(vy[r]));
}

// Two columns of one type the direct co-moment pass reads.
bool co_direct_type(const Series& y, const Series& x) {
    return y.type() == x.type() &&
           (y.type() == TypeId::Int64 || y.type() == TypeId::Int32 ||
            y.type() == TypeId::Float64);
}

// Rows `b` .. `e` of the pairs (x, y) into the co-moments `st` of each
// row's group; the columns pass co_direct_type.
void co_accumulate(const Series& y, const Series& x, const std::int32_t* gid,
                   std::int64_t b, std::int64_t e, CoStat* st) {
    switch (y.type()) {
        case TypeId::Int64:
            return co_accumulate_typed<std::int64_t>(*y.handle(), *x.handle(),
                                                     gid, b, e, st);
        case TypeId::Int32:
            return co_accumulate_typed<std::int32_t>(*y.handle(), *x.handle(),
                                                     gid, b, e, st);
        default:
            return co_accumulate_typed<double>(*y.handle(), *x.handle(), gid, b,
                                               e, st);
    }
}

// A key column as the drivers give it: integers widened to 64 bits, text
// views as flat text.
Series group_key_column(Series c) {
    switch (c.type()) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
            return c.cast(TypeId::Int64);
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
            return c.cast(TypeId::Uint64);
        default:
            if (c.encoding() == Encoding::View) return c.materialize();
            return c;
    }
}

bool co_op(AggOp op) {
    switch (op) {
        case AggOp::Corr:
        case AggOp::CovarPop:
        case AggOp::CovarSamp:
        case AggOp::RegrSlope:
        case AggOp::RegrIntercept:
        case AggOp::RegrR2:
            return true;
        default:
            return false;
    }
}

bool by_ids_op(AggOp op) { return op == AggOp::Quantile || co_op(op); }

// A Float64 sum or mean, or an integer mean, which pandas folds in row order
// with Kahan compensation (row_order_sums): the grouped buffer holds each
// group's values in row order, so the groups fold in parallel to the same bits.
bool by_ids_sum(const AggSpec& sp, dstd::Span<const Series* const> values) {
    if ((sp.op != AggOp::Sum && sp.op != AggOp::Mean) || sp.value_col < 0 ||
        static_cast<std::size_t>(sp.value_col) >= values.size() ||
        values[static_cast<std::size_t>(sp.value_col)] == nullptr)
        return false;
    switch (values[static_cast<std::size_t>(sp.value_col)]->type()) {
        case TypeId::Float64:
            return true;
        // pandas takes the mean of integers as a float sum in row order too;
        // an integer sum stays exact on the drivers.
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return sp.op == AggOp::Mean;
        default:
            return false;
    }
}

// The specs this route folds. A row count comes along with them; alone it
// stays on the drivers.
bool by_ids_takes(const AggSpec& sp, dstd::Span<const Series* const> values) {
    return by_ids_op(sp.op) || by_ids_sum(sp, values) || sp.op == AggOp::Count;
}

// Each group's row count. Many groups: the rows add in parallel; few: each
// chunk counts into its own table, at most n cells in all.
dstd::Vector<std::int64_t> group_row_counts(const std::int32_t* gid,
                                            std::int64_t n, std::size_t G,
                                            std::int64_t chunks,
                                            std::int64_t step) {
    dstd::Vector<std::int64_t> cnt(G, 0);
    if (chunks < 2) {
        std::int64_t* c = cnt.data();
        parallel_for(
            n, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t r = b; r < e; ++r)
                    __atomic_fetch_add(&c[gid[static_cast<std::size_t>(r)]], 1,
                                       __ATOMIC_RELAXED);
            });
        return cnt;
    }
    dstd::Vector<std::int64_t> part(static_cast<std::size_t>(chunks) * G, 0);
    parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
        for (std::int64_t c = c0; c < c1; ++c) {
            std::int64_t* t = part.data() + static_cast<std::size_t>(c) * G;
            const std::int64_t e = std::min(n, (c + 1) * step);
            for (std::int64_t r = c * step; r < e; ++r)
                ++t[gid[static_cast<std::size_t>(r)]];
        }
    });
    parallel_for(static_cast<std::int64_t>(G), std::int64_t{1} << 12,
                 [&](std::int64_t g0, std::int64_t g1) {
                     for (std::int64_t g = g0; g < g1; ++g)
                         for (std::int64_t c = 0; c < chunks; ++c)
                             cnt[static_cast<std::size_t>(g)] +=
                                 part[static_cast<std::size_t>(c) * G +
                                      static_cast<std::size_t>(g)];
                 });
    return cnt;
}

// The present cells of value columns grouped by row id: `buf` holds group
// g's cells at start[g] .. start[g + 1], in row order.
struct Grouped {
    dstd::Vector<std::int64_t> start;
    // The parallel scatter writes every cell first: no zero fill.
    Scratch<double> x, y;
};

// Each group's Kahan sum of the present cells of `rows` in row order, from
// 0.0, and its present count; `ids(r)` is row r's group. The rows go a block
// at a time, so the block's cells stay in cache. Each sub-chunk of a block
// splits its own cells by range of groups into its own region (regions start
// on whole lines), then each range adds its cells region by region, while
// the next block splits into the other buffer. A group still adds its cells
// in row order, so the sums do not depend on the blocks or the threads. With
// `first`, each group's first row (with a value or not) goes there, -1 for a
// group with no row.
template <class T, class Ids>
void blocked_row_order_sums(const FlatRows& rows, const Ids& ids,
                            std::int64_t n, std::size_t groups,
                            std::int64_t threads, double* sum,
                            std::int64_t* cnt, std::int64_t* first) {
    const T* v = reinterpret_cast<const T*>(rows.base->data.data());
    const std::uint8_t* m =
        rows.base->validity.block() ? rows.base->validity.data() : nullptr;
    const std::int64_t* idx = rows.idx;
    const auto G = static_cast<std::int64_t>(groups);
    constexpr std::int64_t BLOCK = std::int64_t{1} << 20;
    const std::int64_t block = std::min(BLOCK, n);
    const std::int64_t blocks = (n + block - 1) / block;
    const std::int64_t subs =
        std::max<std::int64_t>(1, std::min<std::int64_t>(threads, block >> 14));
    // About 4 ranges a thread, at most MAX_RANGES, each a power of two of
    // groups: the offset tables stay a fixed size for any thread count.
    constexpr std::int64_t MAX_RANGES = 256;
    const std::int64_t want = std::min(MAX_RANGES, 4 * threads);
    int shift = 0;
    while ((G >> shift) > want) ++shift;
    const std::int64_t ranges = ((G - 1) >> shift) + 1;
    // A block's buffers: its cells, their groups, and for each sub-chunk s
    // and range q the cells from[s * stride + q] .. to[s * stride + q] of
    // the region of s. Each sub-chunk's row of a table fills whole lines.
    constexpr std::int64_t LINE = 64 / sizeof(std::int32_t);
    const std::int64_t stride = (ranges + LINE - 1) / LINE * LINE;
    struct Buffers {
        Scratch<double> y;
        Scratch<std::int32_t> g;
        dstd::Vector<std::int32_t> from, to;
    };
    Buffers buf[2];
    for (Buffers& x : buf) {
        x.y.resize(static_cast<std::size_t>(block));
        x.g.resize(static_cast<std::size_t>(block));
        x.from.resize(static_cast<std::size_t>(subs * stride));
        x.to.resize(static_cast<std::size_t>(subs * stride));
    }
    if (first) std::fill(first, first + G, std::int64_t{-1});
    // The groups still to see, the groups each step saw first, and whether
    // the blocks still look for first rows.
    std::int64_t unseen = G - ids.surely_absent();
    std::atomic<std::int64_t> newly{0};
    bool looking = first != nullptr && unseen > 0;
    // A group's fold state in one line: its sum, compensation and count.
    // Each range's states start a cache line, so no two threads folding
    // two ranges write one line.
    struct alignas(32) State {
        double sum = 0.0;
        double comp = 0.0;
        std::int64_t cnt = 0;
    };
    constexpr std::int64_t PER_LINE = 64 / sizeof(State);
    const std::int64_t span =
        ((std::int64_t{1} << shift) + PER_LINE - 1) / PER_LINE * PER_LINE;
    // Each range's states are set on the thread that sets them, not by one
    // thread for all.
    Scratch<State> slots(static_cast<std::size_t>(ranges * span + 1));
    State* const state =
        slots.data() +
        (reinterpret_cast<std::uintptr_t>(slots.data()) % 64 == 0 ? 0 : 1);
    parallel_for(ranges, 1, [&](std::int64_t r0, std::int64_t r1) {
        std::fill(state + r0 * span, state + r1 * span, State{});
    });
    const std::int64_t mask = (std::int64_t{1} << shift) - 1;
    auto slot = [&](std::int32_t g) -> State& {
        return state[(g >> shift) * span + (g & mask)];
    };
    const bool plain_values = !idx && !m;
    auto present = [&](std::int64_t r) {
        const std::int64_t j = idx ? idx[r] : r;
        return j >= 0 && bit_set(m, j);
    };
    auto rows_of = [&](std::int64_t k, std::int64_t s) {
        const std::int64_t b0 = k * block;
        const std::int64_t b1 = std::min(n, b0 + block);
        // Sub-chunks of whole lines of cells and of ids.
        constexpr std::int64_t ALIGN = 16;
        const std::int64_t step =
            ((b1 - b0 + subs - 1) / subs + ALIGN - 1) / ALIGN * ALIGN;
        const std::int64_t r0 = std::min(b1, b0 + s * step);
        return dstd::Pair<std::int64_t, std::int64_t>{r0,
                                                      std::min(b1, r0 + step)};
    };
    auto split = [&](std::int64_t k, std::int64_t s) {
        Buffers& x = buf[k & 1];
        std::int32_t* f = x.from.data() + s * stride;
        std::int32_t* c = x.to.data() + s * stride;
        const auto [r0, r1] = rows_of(k, s);
        double* out = x.y.data() + (r0 - k * block);
        std::int32_t* out_g = x.g.data() + (r0 - k * block);
        std::fill(c, c + ranges, 0);
        if (looking) {
            // Each group's first row is the least row any sub-chunk offers.
            std::int64_t fresh = 0;
            // The builtins, not std::atomic_ref: Apple's libc++ of the
            // wheel toolchain does not have it.
            for (std::int64_t r = r0; r < r1; ++r) {
                std::int64_t* at = &first[ids(r)];
                std::int64_t cur = __atomic_load_n(at, __ATOMIC_RELAXED);
                while ((cur < 0 || r < cur) &&
                       !__atomic_compare_exchange_n(at, &cur, r, true,
                                                    __ATOMIC_RELAXED,
                                                    __ATOMIC_RELAXED));
                fresh += cur < 0 ? 1 : 0;
            }
            newly.fetch_add(fresh, std::memory_order_relaxed);
        }
        if (plain_values)
            for (std::int64_t r = r0; r < r1; ++r) ++c[ids(r) >> shift];
        else
            for (std::int64_t r = r0; r < r1; ++r)
                if (present(r)) ++c[ids(r) >> shift];
        std::int32_t at = 0;
        for (std::int64_t q = 0; q < ranges; ++q) {
            const std::int32_t len = c[q];
            f[q] = at;
            c[q] = at;
            at += len;
        }
        if (plain_values)
            for (std::int64_t r = r0; r < r1; ++r) {
                const std::int32_t g = ids(r);
                const std::int32_t i = c[g >> shift]++;
                out[i] = static_cast<double>(v[r]);
                out_g[i] = g;
            }
        else
            for (std::int64_t r = r0; r < r1; ++r) {
                if (!present(r)) continue;
                const std::int32_t g = ids(r);
                const std::int32_t i = c[g >> shift]++;
                out[i] = static_cast<double>(v[idx ? idx[r] : r]);
                out_g[i] = g;
            }
    };
    auto fold = [&](std::int64_t k, std::int64_t q) {
        const Buffers& x = buf[k & 1];
        for (std::int64_t s = 0; s < subs; ++s) {
            const std::int64_t at = rows_of(k, s).first - k * block;
            const double* cells = x.y.data() + at;
            const std::int32_t* gs = x.g.data() + at;
            const auto t = static_cast<std::size_t>(s * stride + q);
            const std::int32_t e = x.to[t];
            for (std::int32_t i = x.from[t]; i < e; ++i) {
                State& st = slot(gs[i]);
                kahan_add(st.sum, st.comp, cells[i], false);
                ++st.cnt;
            }
        }
    };
    // Step k splits block k and folds block k - 1.
    for (std::int64_t k = 0; k <= blocks; ++k) {
        const std::int64_t splits = k < blocks ? subs : 0;
        const std::int64_t folds = k > 0 ? ranges : 0;
        parallel_for(splits + folds, 1, [&](std::int64_t t0, std::int64_t t1) {
            for (std::int64_t t = t0; t < t1; ++t) {
                if (t < splits)
                    split(k, t);
                else
                    fold(k - 1, t - splits);
            }
        });
        if (looking && k < blocks) {
            unseen -= newly.exchange(0, std::memory_order_relaxed);
            looking = unseen > 0;
        }
    }
    parallel_for(G, std::int64_t{1} << 16,
                 [&](std::int64_t g0, std::int64_t g1) {
                     for (std::int64_t g = g0; g < g1; ++g) {
                         const State& st = slot(static_cast<std::int32_t>(g));
                         sum[g] = st.sum;
                         cnt[g] = st.cnt;
                     }
                 });
}

// SumOrder::Chunked: each fixed chunk of rows folds its own Kahan sums, then
// each group adds its chunks' sums in chunk order. The chunk count follows n
// and groups only, so the bits are the same for any thread count. False when
// the rows are too few or the groups too many for two chunks.
template <class T, class Ids>
bool chunked_group_sums(const FlatRows& rows, const Ids& ids, std::int64_t n,
                        std::size_t groups, double* sum, std::int64_t* cnt,
                        std::int64_t* first) {
    const T* v = reinterpret_cast<const T*>(rows.base->data.data());
    const std::uint8_t* m =
        rows.base->validity.block() ? rows.base->validity.data() : nullptr;
    const std::int64_t* idx = rows.idx;
    const auto G = static_cast<std::int64_t>(groups);
    struct State {
        double sum;
        double comp;
        std::int64_t cnt;
        std::int64_t first;
    };
    constexpr std::int64_t MAX_CHUNKS = 64;
    constexpr std::int64_t CHUNK_ROWS = std::int64_t{1} << 17;
    constexpr std::int64_t TABLE_BYTES = std::int64_t{64} << 20;
    if (G < 1) return false;
    std::int64_t chunks = std::min(MAX_CHUNKS, n / CHUNK_ROWS);
    chunks = std::min<std::int64_t>(
        chunks, TABLE_BYTES / (G * static_cast<std::int64_t>(sizeof(State))));
    if (chunks < 2) return false;
    Scratch<State> table(static_cast<std::size_t>(chunks * G));
    parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
        for (std::int64_t c = c0; c < c1; ++c) {
            State* st = table.data() + c * G;
            std::fill(st, st + G, State{0.0, 0.0, 0, -1});
            const std::int64_t r0 = n * c / chunks;
            const std::int64_t r1 = n * (c + 1) / chunks;
            for (std::int64_t r = r0; r < r1; ++r) {
                State& g = st[ids(r)];
                if (g.first < 0) g.first = r;
                const std::int64_t j = idx ? idx[r] : r;
                if (j < 0 || !bit_set(m, j)) continue;
                kahan_add(g.sum, g.comp, static_cast<double>(v[j]), false);
                ++g.cnt;
            }
        }
    });
    // A block of groups at a time, each chunk's states of the block in turn.
    constexpr std::int64_t MERGE_GROUPS = 256;
    parallel_for(G, MERGE_GROUPS, [&](std::int64_t g0, std::int64_t g1) {
        double s[MERGE_GROUPS], comp[MERGE_GROUPS];
        std::int64_t k[MERGE_GROUPS], f[MERGE_GROUPS];
        for (std::int64_t a = g0; a < g1; a += MERGE_GROUPS) {
            const std::int64_t w = std::min(MERGE_GROUPS, g1 - a);
            std::fill(s, s + w, 0.0);
            std::fill(comp, comp + w, 0.0);
            std::fill(k, k + w, std::int64_t{0});
            std::fill(f, f + w, std::int64_t{-1});
            for (std::int64_t c = 0; c < chunks; ++c) {
                const State* st = table.data() + c * G + a;
                for (std::int64_t i = 0; i < w; ++i) {
                    if (st[i].first < 0) continue;
                    kahan_add(s[i], comp[i], st[i].sum, false);
                    kahan_add(s[i], comp[i], -st[i].comp, false);
                    k[i] += st[i].cnt;
                    if (f[i] < 0) f[i] = st[i].first;
                }
            }
            std::copy(s, s + w, sum + a);
            std::copy(k, k + w, cnt + a);
            if (first) std::copy(f, f + w, first + a);
        }
    });
    return true;
}

// blocked_row_order_sums for the value type of `c`, or chunked_group_sums
// when `chunked` and the rows allow it.
template <class Ids>
void column_group_sums(const Series& c, const Ids& ids, std::int64_t n,
                       std::size_t groups, std::int64_t threads, double* sum,
                       std::int64_t* cnt, std::int64_t* first, bool chunked) {
    const FlatRows rows = flat_rows(*c.handle());
    auto go = [&](auto tag) {
        using T = decltype(tag);
        if (chunked &&
            chunked_group_sums<T>(rows, ids, n, groups, sum, cnt, first))
            return;
        blocked_row_order_sums<T>(rows, ids, n, groups, threads, sum, cnt,
                                  first);
    };
    switch (c.type()) {
        case TypeId::Int8:
            return go(std::int8_t{});
        case TypeId::Int16:
            return go(std::int16_t{});
        case TypeId::Int32:
            return go(std::int32_t{});
        case TypeId::Int64:
            return go(std::int64_t{});
        case TypeId::Uint8:
            return go(std::uint8_t{});
        case TypeId::Uint16:
            return go(std::uint16_t{});
        case TypeId::Uint32:
            return go(std::uint32_t{});
        case TypeId::Uint64:
            return go(std::uint64_t{});
        case TypeId::Float32:
            return go(float{});
        default:
            return go(double{});
    }
}

// Row ids read from an id buffer.
struct GidIds {
    const std::int32_t* gid;
    std::int32_t operator()(std::int64_t r) const { return gid[r]; }
    std::int64_t surely_absent() const { return 0; }
};

// column_group_sums over the range ids of the key column of `kr`.
void range_row_order_sums(const Series& c, const KeyRange& kr, std::int64_t n,
                          std::int64_t threads, double* sum, std::int64_t* cnt,
                          std::int64_t* first, bool chunked) {
    auto go = [&](auto tag) {
        using K = decltype(tag);
        const RangeIds<K> ids(kr);
        column_group_sums(c, ids, n, kr.width, threads, sum, cnt, first,
                          chunked);
    };
    switch (kr.type) {
        case TypeId::Int8:
            return go(std::int8_t{});
        case TypeId::Int16:
            return go(std::int16_t{});
        case TypeId::Int32:
            return go(std::int32_t{});
        case TypeId::Int64:
            return go(std::int64_t{});
        case TypeId::Uint8:
            return go(std::uint8_t{});
        case TypeId::Uint16:
            return go(std::uint16_t{});
        case TypeId::Uint32:
            return go(std::uint32_t{});
        default:
            return go(std::uint64_t{});
    }
}

// Exact quantiles and co-moments by group, which the row-by-row driver keeps
// per group (a list of values, a CoStat). Here each row gets a group id, the
// present cells go into one buffer grouped by id in row order, and each group
// is read in parallel: a selection for its quantiles, the one-pass co-moment
// update for its pairs. Few groups skip the buffer: each chunk adds its pairs
// into its own co-moments, merged in row order (equal to the row loop to
// about one ulp). When every spec is one of
// these the groups and their keys come from the ids in first-seen order, as
// the drivers give them (a null key is its own group). Else the other specs
// and the keys come from the drivers, with each of these specs replaced by the
// minimum of a row number column: the first row of each output group names its
// id. Nullopt when the shape does not fit.
dstd::Result<dstd::Optional<DataFrame>> group_agg_by_ids(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::String> key_names) {
    using Maybe = dstd::Result<dstd::Optional<DataFrame>>;
    const std::int64_t n = keys.empty() ? 0 : keys[0]->length();
    if (n < BY_IDS_ROWS || n > std::numeric_limits<std::int32_t>::max() ||
        !parallel_backend_installed())
        return Maybe(dstd::nullopt);
    if (std::none_of(specs.begin(), specs.end(), [&](const AggSpec& sp) {
            return by_ids_op(sp.op) || by_ids_sum(sp, values);
        }))
        return Maybe(dstd::nullopt);
    if (key_names.size() != keys.size()) return Maybe(dstd::nullopt);
    for (const Series* k : keys)
        if (!by_ids_key(*k) || k->length() != n) return Maybe(dstd::nullopt);
    auto numeric = [&](std::int32_t c) {
        return c >= 0 && static_cast<std::size_t>(c) < values.size() &&
               quantile_value(*values[static_cast<std::size_t>(c)]) &&
               values[static_cast<std::size_t>(c)]->length() == n;
    };
    bool only_own = true;
    for (const AggSpec& sp : specs) {
        if (!by_ids_takes(sp, values)) {
            only_own = false;
            continue;
        }
        if (sp.op == AggOp::Count) continue;
        if (!numeric(sp.value_col)) return Maybe(dstd::nullopt);
        if (co_op(sp.op) && !numeric(sp.by_col)) return Maybe(dstd::nullopt);
        // The co-moments read their columns row by row, not through indices.
        if (co_op(sp.op) &&
            (values[static_cast<std::size_t>(sp.value_col)]->encoding() !=
                 Encoding::Flat ||
             values[static_cast<std::size_t>(sp.by_col)]->encoding() !=
                 Encoding::Flat))
            return Maybe(dstd::nullopt);
        // A bad level, interpolation or form is the drivers' error to give.
        if (sp.op == AggOp::Quantile &&
            (!(sp.param >= 0.0 && sp.param <= 1.0) ||
             sp.interp < Interpolation::Linear ||
             sp.interp > Interpolation::Midpoint ||
             (sp.form != QuantileForm::PandasGroup &&
              sp.form != QuantileForm::Numpy)))
            return Maybe(dstd::nullopt);
    }
    // A row-order sum or mean here (by_ids_sum) takes the specs left to the
    // drivers out of its fold, which would move them to another route than a
    // serial run takes, so it comes here only with no such spec.
    if (!only_own &&
        std::any_of(specs.begin(), specs.end(),
                    [&](const AggSpec& sp) { return by_ids_sum(sp, values); }))
        return Maybe(dstd::nullopt);
    // The drivers would gather a selection for the other specs and this
    // route would read it again: mixed specs take the gathered inputs.
    auto selection = [](const Series* c) {
        return c && c->encoding() == Encoding::Selection;
    };
    if (!only_own && (std::any_of(keys.begin(), keys.end(), selection) ||
                      std::any_of(values.begin(), values.end(), selection)))
        return Maybe(dstd::nullopt);
    // The output columns are found by name, so every name must be distinct.
    for (const dstd::String& k : key_names)
        if (k == BY_IDS_FIRST_ROW) return Maybe(dstd::nullopt);
    for (std::size_t s = 0; s < specs.size(); ++s) {
        if (specs[s].out == BY_IDS_FIRST_ROW) return Maybe(dstd::nullopt);
        for (const dstd::String& k : key_names)
            if (k == specs[s].out) return Maybe(dstd::nullopt);
        for (std::size_t t = s + 1; t < specs.size(); ++t)
            if (specs[t].out == specs[s].out) return Maybe(dstd::nullopt);
    }

    const auto threads = static_cast<std::int64_t>(std::max<std::size_t>(
        1, dftracer::utils::common::hardware_concurrency()));
    // One integer key of a short range and only sums and means (an integer
    // column has means alone): the folds read each row's id from the key
    // itself, with no id buffer.
    KeyRange range;
    const bool by_range = only_own && keys.size() == 1 &&
                          std::all_of(specs.begin(), specs.end(),
                                      [&](const AggSpec& sp) {
                                          return by_ids_sum(sp, values);
                                      }) &&
                          key_range(*keys[0]->handle(), n, range);
    std::size_t groups = 0;
    IdVector gid;
    dstd::Vector<std::int64_t> dense_first;
    // by_range: the first summed column's sums and counts by id, folded
    // first for each id's first row; the other columns fold one at a time
    // below.
    // A Float64 column first, if any: its fold gives each id's first row and
    // its own sums at once. With none, the first rows come from the key
    // alone and each integer column's exact sums come apart.
    // A column's sums fold in chunks only when each of its sums asks so.
    auto chunked_col = [&](std::int32_t col) {
        bool any = false;
        for (const AggSpec& sp : specs) {
            if (!by_ids_sum(sp, values) || sp.value_col != col) continue;
            if (sp.sum_order != SumOrder::Chunked) return false;
            any = true;
        }
        return any;
    };
    std::int32_t first_col = -1;
    for (const AggSpec& sp : specs)
        if (by_ids_sum(sp, values) &&
            values[static_cast<std::size_t>(sp.value_col)]->type() ==
                TypeId::Float64) {
            first_col = sp.value_col;
            break;
        }
    dstd::Vector<double> first_sum;
    dstd::Vector<std::int64_t> first_cnt;
    dstd::Vector<std::int64_t> range_first;
    if (by_range) {
        groups = range.width;
        range_first.resize(groups);
        if (first_col < 0) {
            range_first_rows(range, n, range_first.data());
        } else {
            first_sum.resize(groups);
            first_cnt.resize(groups);
            range_row_order_sums(*values[static_cast<std::size_t>(first_col)],
                                 range, n, threads, first_sum.data(),
                                 first_cnt.data(), range_first.data(),
                                 chunked_col(first_col));
        }
    } else {
        dstd::Vector<const dftu_series*> handles;
        for (const Series* k : keys) handles.push_back(k->handle());
        if (!key_group_ids(handles, n, gid, groups, &dense_first, true))
            return Maybe(dstd::nullopt);
    }
    const auto G = groups;
    // Per-chunk tables of groups cost chunks * groups words; at most n. The
    // count does not depend on the threads, so the co-moments that merge
    // chunk by chunk have the same bits for every thread count.
    constexpr std::int64_t MAX_CHUNKS = 64;
    constexpr std::int64_t MIN_DIRECT = 16;
    std::int64_t chunks = std::min<std::int64_t>(
        MAX_CHUNKS, (n + (std::int64_t{1} << 16) - 1) >> 16);
    chunks = std::max<std::int64_t>(
        1, std::min<std::int64_t>(
               chunks,
               n / std::max<std::int64_t>(1, static_cast<std::int64_t>(G))));
    const std::int64_t step = (n + chunks - 1) / chunks;

    DataFrame out;
    IdGroups og;
    if (only_own) {
        if (by_range) {
            // The ids in the order of their first rows.
            dstd::Vector<dstd::Pair<std::int64_t, std::int32_t>> order;
            for (std::size_t g = 0; g < G; ++g)
                if (range_first[g] >= 0)
                    order.push_back(
                        {range_first[g], static_cast<std::int32_t>(g)});
            std::sort(order.begin(), order.end());
            for (const auto& [r, g] : order) {
                og.first.push_back(r);
                og.id.push_back(g);
            }
        } else {
            og.first = dense_first.empty() ? first_rows_of_ids(gid, G)
                                           : std::move(dense_first);
        }
        for (std::size_t k = 0; k < keys.size(); ++k) {
            out.names.push_back(dstd::SharedString{key_names[k]});
            Series key = take_view_text(*keys[k], og.first);
            if (!key.valid()) key = keys[k]->take(og.first);
            if (key.encoding() == Encoding::Selection) key = key.materialize();
            out.columns.push_back(group_key_column(std::move(key)));
        }
        for (const AggSpec& sp : specs) {
            out.names.push_back(dstd::SharedString{sp.out});
            out.columns.push_back(Series{});
        }
    } else {
        const Series row_col{
            dftu_int64_column(n, [](std::int64_t r) { return r; })};
        dstd::Vector<const Series*> with_rows(values.begin(), values.end());
        with_rows.push_back(&row_col);
        const auto rn = static_cast<std::int32_t>(values.size());
        dstd::Vector<AggSpec> rest(specs.begin(), specs.end());
        for (AggSpec& sp : rest)
            if (by_ids_takes(sp, values)) {
                sp.op = AggOp::Min;
                sp.value_col = rn;
                sp.by_col = -1;
            }
        AggSpec first_row;
        first_row.op = AggOp::Min;
        first_row.value_col = rn;
        first_row.out = dstd::String(BY_IDS_FIRST_ROW);
        rest.push_back(std::move(first_row));
        dstd::Result<DataFrame> folded = group_agg_impl(
            keys, with_rows, std::move(rest), key_names, nullptr);
        if (!folded) return folded.error();
        out = std::move(*folded);
        std::int64_t fr = -1;
        for (std::size_t c = 0; c < out.names.size(); ++c)
            if (out.names[c] == BY_IDS_FIRST_ROW)
                fr = static_cast<std::int64_t>(c);
        if (fr < 0 ||
            out.columns[static_cast<std::size_t>(fr)].type() != TypeId::Int64 ||
            out.columns[static_cast<std::size_t>(fr)].encoding() !=
                Encoding::Flat)
            return Maybe(dstd::nullopt);
        const Series& firsts = out.columns[static_cast<std::size_t>(fr)];
        const std::int64_t* f = firsts.data<std::int64_t>();
        og.first.assign(f, f + firsts.length());
        out.names.erase(out.names.begin() + fr);
        out.columns.erase(out.columns.begin() + fr);
    }
    if (!by_range) {
        og.id.resize(og.first.size());
        parallel_for(static_cast<std::int64_t>(og.first.size()),
                     std::int64_t{1} << 16,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t j = b; j < e; ++j)
                             og.id[static_cast<std::size_t>(j)] =
                                 gid[static_cast<std::size_t>(
                                     og.first[static_cast<std::size_t>(j)])];
                     });
    }
    const auto ng = static_cast<std::int64_t>(og.id.size());
    const std::int64_t grain = std::max<std::int64_t>(1, ng / (16 * threads));
    auto column_of = [&](dstd::StringView name) -> std::int64_t {
        for (std::size_t c = 0; c < out.names.size(); ++c)
            if (out.names[c] == name) return static_cast<std::int64_t>(c);
        return -1;
    };
    auto validity_of = [](const dftu_series& h) -> const std::uint8_t* {
        return h.validity.block() ? h.validity.data() : nullptr;
    };

    // The present cells of `vc` (and of `bc`, when given, as pairs on the
    // rows where both are present), grouped by id in row order.
    auto group_cells = [&](const Series& vc, const Series* bc) {
        const FlatRows rv = flat_rows(*vc.handle());
        const std::uint8_t* mv = validity_of(*rv.base);
        // A pair's columns are FLAT (co ops refuse a SELECTION), so `mv`
        // and `mb` are read by row.
        const std::uint8_t* mb = bc ? validity_of(*bc->handle()) : nullptr;
        // pos[c * G + g]: where chunk c writes its next cell of group g.
        dstd::Vector<std::int64_t> pos(static_cast<std::size_t>(chunks) * G, 0);
        parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
            for (std::int64_t c = c0; c < c1; ++c) {
                std::int64_t* cnt =
                    pos.data() + static_cast<std::size_t>(c) * G;
                const std::int64_t e = std::min(n, (c + 1) * step);
                for (std::int64_t r = c * step; r < e; ++r)
                    if (row_present(rv, mv, r) && bit_set(mb, r))
                        ++cnt[gid[static_cast<std::size_t>(r)]];
            }
        });
        Grouped out_cells;
        out_cells.start.assign(G + 1, 0);
        std::int64_t total = 0;
        for (std::size_t g = 0; g < G; ++g) {
            out_cells.start[g] = total;
            for (std::int64_t c = 0; c < chunks; ++c) {
                std::int64_t& p = pos[static_cast<std::size_t>(c) * G + g];
                const std::int64_t k = p;
                p = total;
                total += k;
            }
        }
        out_cells.start[G] = total;
        out_cells.y.resize(static_cast<std::size_t>(total));
        if (bc) out_cells.x.resize(static_cast<std::size_t>(total));
        // The pairs' second scatter starts from the same places.
        dstd::Vector<std::int64_t> pos_x;
        if (bc) pos_x = pos;
        parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
            for (std::int64_t c = c0; c < c1; ++c) {
                const std::int64_t b = c * step;
                const std::int64_t e = std::min(n, (c + 1) * step);
                const auto at = static_cast<std::size_t>(c) * G;
                scatter_column(vc, mb, gid.data(), b, e, pos.data() + at,
                               out_cells.y.data());
                if (bc)
                    scatter_column(*bc, mv, gid.data(), b, e, pos_x.data() + at,
                                   out_cells.x.data());
            }
        });
        return out_cells;
    };

    dstd::Vector<std::int32_t> done_cols;
    for (const AggSpec& sp : specs) {
        if (sp.op != AggOp::Quantile) continue;
        if (std::find(done_cols.begin(), done_cols.end(), sp.value_col) !=
            done_cols.end())
            continue;
        done_cols.push_back(sp.value_col);
        Grouped cells = group_cells(
            *values[static_cast<std::size_t>(sp.value_col)], nullptr);
        // Each output group's quantiles, for every spec on this column.
        for (const AggSpec& q : specs) {
            if (q.op != AggOp::Quantile || q.value_col != sp.value_col)
                continue;
            const std::int64_t oc = column_of(q.out);
            if (oc < 0) return Maybe(dstd::nullopt);
            dstd::Vector<double> v(static_cast<std::size_t>(ng), 0.0);
            dstd::Vector<std::uint8_t> valid(
                (static_cast<std::size_t>(ng) + 7) / 8, 0);
            parallel_for(ng, grain, [&](std::int64_t g0, std::int64_t g1) {
                for (std::int64_t r = g0; r < g1; ++r) {
                    const auto g = static_cast<std::size_t>(
                        og.id[static_cast<std::size_t>(r)]);
                    const std::int64_t at = cells.start[g];
                    const std::int64_t len = cells.start[g + 1] - at;
                    if (len == 0) continue;
                    v[static_cast<std::size_t>(r)] = select_quantile(
                        dstd::Span<double>(cells.y.data() + at,
                                           static_cast<std::size_t>(len)),
                        q.param, q.interp, q.form);
                }
            });
            for (std::int64_t r = 0; r < ng; ++r) {
                const auto g = static_cast<std::size_t>(
                    og.id[static_cast<std::size_t>(r)]);
                if (cells.start[g + 1] > cells.start[g])
                    valid[static_cast<std::size_t>(r) >> 3] |=
                        static_cast<std::uint8_t>(1u << (r & 7));
            }
            out.columns[static_cast<std::size_t>(oc)] =
                Series::flat_f64(v.data(), ng, valid.data());
        }
    }

    // Each group's Float64 sum, Kahan-compensated in row order from 0.0 (as
    // the row-by-row fold adds it), and its mean over its present count.
    // A summed column with no nulls counts every row of each group, so the
    // row counts below need no pass of their own.
    dstd::Vector<std::int64_t> known_rows;
    const bool counting =
        std::any_of(specs.begin(), specs.end(),
                    [](const AggSpec& sp) { return sp.op == AggOp::Count; });
    auto every_row = [&](const Series& c) {
        if (!counting || c.encoding() != Encoding::Flat) return false;
        const dftu_series& h = *c.handle();
        if (!h.validity.block()) return true;
        // Every bit set, read from the bits, not a kept count.
        const std::uint8_t* m = h.validity.data();
        const std::int64_t whole = h.length >> 3;
        for (std::int64_t i = 0; i < whole; ++i)
            if (m[i] != 0xFF) return false;
        for (std::int64_t r = whole << 3; r < h.length; ++r)
            if (!((m[r >> 3] >> (r & 7)) & 1)) return false;
        return true;
    };
    dstd::Vector<std::int32_t> summed_cols;
    for (const AggSpec& sp : specs) {
        if (!by_ids_sum(sp, values)) continue;
        if (std::find(summed_cols.begin(), summed_cols.end(), sp.value_col) !=
            summed_cols.end())
            continue;
        summed_cols.push_back(sp.value_col);
        const Series& vcol = *values[static_cast<std::size_t>(sp.value_col)];
        // An integer column here has only means (by_ids_sum).
        if (dstd::Vector<std::int64_t> isum, icnt;
            vcol.type() != TypeId::Float64 &&
            (by_range ? exact_int_range_sums(vcol, range, n, isum, icnt)
                      : exact_int_column_sums(vcol, GidIds{gid.data()}, n, G,
                                              isum, icnt))) {
            dstd::Vector<double> v(static_cast<std::size_t>(ng), 0.0);
            dstd::Vector<std::uint8_t> valid(
                (static_cast<std::size_t>(ng) + 7) / 8, 0);
            for (std::int64_t r = 0; r < ng; ++r) {
                const auto g = static_cast<std::size_t>(
                    og.id[static_cast<std::size_t>(r)]);
                if (icnt[g] == 0) continue;
                v[static_cast<std::size_t>(r)] =
                    static_cast<double>(isum[g]) / static_cast<double>(icnt[g]);
                valid[static_cast<std::size_t>(r) >> 3] |=
                    static_cast<std::uint8_t>(1u << (r & 7));
            }
            for (const AggSpec& q : specs) {
                if (!by_ids_sum(q, values) || q.value_col != sp.value_col)
                    continue;
                const std::int64_t oc = column_of(q.out);
                if (oc < 0) return Maybe(dstd::nullopt);
                out.columns[static_cast<std::size_t>(oc)] =
                    Series::flat_f64(v.data(), ng, valid.data());
            }
            if (known_rows.empty() && every_row(vcol))
                known_rows = std::move(icnt);
            continue;
        }
        // Each raw id's sum and count, then the output groups' in order.
        dstd::Vector<double> gsum;
        dstd::Vector<std::int64_t> gcnt;
        if (by_range && sp.value_col == first_col) {
            gsum = std::move(first_sum);
            gcnt = std::move(first_cnt);
        } else if (by_range) {
            gsum.resize(G);
            gcnt.resize(G);
            range_row_order_sums(vcol, range, n, threads, gsum.data(),
                                 gcnt.data(), nullptr,
                                 chunked_col(sp.value_col));
        } else {
            gsum.resize(G);
            gcnt.resize(G);
            column_group_sums(vcol, GidIds{gid.data()}, n, G, threads,
                              gsum.data(), gcnt.data(), nullptr,
                              chunked_col(sp.value_col));
        }
        Series sums_col{dftu_float64_column(ng, [&](std::int64_t r) {
            return gsum[static_cast<std::size_t>(
                og.id[static_cast<std::size_t>(r)])];
        })};
        const double* sums = sums_col.data<double>();
        for (const AggSpec& q : specs) {
            if (!by_ids_sum(q, values) || q.value_col != sp.value_col) continue;
            const std::int64_t oc = column_of(q.out);
            if (oc < 0) return Maybe(dstd::nullopt);
            if (q.op == AggOp::Sum) {
                out.columns[static_cast<std::size_t>(oc)] =
                    Series{dftu_series_share(sums_col.handle())};
                continue;
            }
            dstd::Vector<double> v(static_cast<std::size_t>(ng), 0.0);
            dstd::Vector<std::uint8_t> valid(
                (static_cast<std::size_t>(ng) + 7) / 8, 0);
            for (std::int64_t r = 0; r < ng; ++r) {
                const auto g = static_cast<std::size_t>(
                    og.id[static_cast<std::size_t>(r)]);
                const std::int64_t len = gcnt[g];
                if (len == 0) continue;
                v[static_cast<std::size_t>(r)] =
                    sums[static_cast<std::size_t>(r)] /
                    static_cast<double>(len);
                valid[static_cast<std::size_t>(r) >> 3] |=
                    static_cast<std::uint8_t>(1u << (r & 7));
            }
            out.columns[static_cast<std::size_t>(oc)] =
                Series::flat_f64(v.data(), ng, valid.data());
        }
        if (known_rows.empty() && every_row(vcol)) known_rows = std::move(gcnt);
    }

    if (counting) {
        // by_range takes no Count spec; this keeps a later change honest.
        if (by_range) return Maybe(dstd::nullopt);
        const dstd::Vector<std::int64_t> rows =
            known_rows.empty()
                ? group_row_counts(gid.data(), n, G, chunks, step)
                : std::move(known_rows);
        const Series counts{dftu_int64_column(ng, [&](std::int64_t r) {
            return rows[static_cast<std::size_t>(
                og.id[static_cast<std::size_t>(r)])];
        })};
        for (const AggSpec& q : specs) {
            if (q.op != AggOp::Count) continue;
            const std::int64_t oc = column_of(q.out);
            if (oc < 0) return Maybe(dstd::nullopt);
            out.columns[static_cast<std::size_t>(oc)] =
                Series{dftu_series_share(counts.handle())};
        }
    }

    dstd::Vector<dstd::Pair<std::int32_t, std::int32_t>> done_pairs;
    for (const AggSpec& sp : specs) {
        if (!co_op(sp.op)) continue;
        const dstd::Pair<std::int32_t, std::int32_t> key{sp.value_col,
                                                         sp.by_col};
        if (std::find(done_pairs.begin(), done_pairs.end(), key) !=
            done_pairs.end())
            continue;
        done_pairs.push_back(key);
        // x is the by column and y the value column, as the CoStat slots.
        const Series& yc = *values[static_cast<std::size_t>(sp.value_col)];
        const Series& xc = *values[static_cast<std::size_t>(sp.by_col)];
        dstd::Vector<CoStat> stats(static_cast<std::size_t>(ng));
        auto per_group = [&](auto fill) {
            parallel_for(ng, grain, [&](std::int64_t g0, std::int64_t g1) {
                for (std::int64_t r = g0; r < g1; ++r)
                    fill(stats[static_cast<std::size_t>(r)],
                         static_cast<std::size_t>(
                             og.id[static_cast<std::size_t>(r)]));
            });
        };
        // Few groups: each chunk adds its rows into its own co-moments and
        // the chunks merge in row order, with no grouped buffer. A table of
        // co-moments per chunk is 8 words a group, at most n words in all.
        const std::int64_t direct = std::min<std::int64_t>(
            chunks,
            n / std::max<std::int64_t>(1, 8 * static_cast<std::int64_t>(G)));
        if (direct >= std::min<std::int64_t>(MIN_DIRECT, chunks) &&
            co_direct_type(yc, xc)) {
            const std::int64_t dstep = (n + direct - 1) / direct;
            dstd::Vector<CoStat> part(static_cast<std::size_t>(direct) * G);
            parallel_for(direct, 1, [&](std::int64_t c0, std::int64_t c1) {
                for (std::int64_t c = c0; c < c1; ++c)
                    co_accumulate(
                        yc, xc, gid.data(), c * dstep,
                        std::min(n, (c + 1) * dstep),
                        part.data() + static_cast<std::size_t>(c) * G);
            });
            per_group([&](CoStat& c, std::size_t g) {
                for (std::int64_t ch = 0; ch < direct; ++ch)
                    c.merge(part[static_cast<std::size_t>(ch) * G + g]);
            });
        } else {
            Grouped cells = group_cells(yc, &xc);
            per_group([&](CoStat& c, std::size_t g) {
                for (std::int64_t i = cells.start[g]; i < cells.start[g + 1];
                     ++i)
                    c.add(cells.x[static_cast<std::size_t>(i)],
                          cells.y[static_cast<std::size_t>(i)]);
            });
        }
        for (const AggSpec& q : specs) {
            if (!co_op(q.op) || q.value_col != sp.value_col ||
                q.by_col != sp.by_col)
                continue;
            const std::int64_t oc = column_of(q.out);
            if (oc < 0) return Maybe(dstd::nullopt);
            dstd::Vector<double> v(static_cast<std::size_t>(ng), 0.0);
            for (std::int64_t r = 0; r < ng; ++r)
                v[static_cast<std::size_t>(r)] =
                    co_readout(q.op, stats[static_cast<std::size_t>(r)]);
            out.columns[static_cast<std::size_t>(oc)] =
                Series::flat_f64(v.data(), ng);
        }
    }
    return Maybe(std::move(out));
}

// The aggregates the id lanes fold: the row count and the present count, sum,
// mean, minimum and maximum of a value column.
bool lane_op(AggOp op) {
    switch (op) {
        case AggOp::Count:
        case AggOp::CountValid:
        case AggOp::Sum:
        case AggOp::Mean:
        case AggOp::Min:
        case AggOp::Max:
            return true;
        default:
            return false;
    }
}

bool lane_value(const Series& c) {
    return c.encoding() == Encoding::Flat && c.handle()->data.block() &&
           (c.type() == TypeId::Int64 || c.type() == TypeId::Float64);
}

// A key the lanes number from its values: flat 64- or 32-bit integers with
// no nulls.
bool lane_key(const Series& c) {
    return c.encoding() == Encoding::Flat && c.handle()->data.block() &&
           !c.handle()->validity.block() &&
           (c.type() == TypeId::Int64 || c.type() == TypeId::Int32);
}

// A text key the lanes hash: string or binary cells, flat or views, with no
// nulls.
bool lane_text(const Series& c) {
    const dftu_series& h = *c.handle();
    if (h.validity.block()) return false;
    switch (c.type()) {
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
            break;
        default:
            return false;
    }
    if (c.encoding() == Encoding::View)
        return static_cast<bool>(h.data.block());
    return c.encoding() == Encoding::Flat && h.offsets.block();
}

// What the lanes keep of one value column.
struct LaneField {
    std::int32_t col = -1;
    bool is_float = false;
    bool sum = false, lo = false, hi = false;
    const void* data = nullptr;
    const std::uint8_t* validity = nullptr;
};

// One lane's cells of one value column, one a group, as the drivers' light
// cells keep them: a float sum starts at -0.0 (so a lone -0.0 stays), a float
// minimum or maximum at NaN (a NaN gives way to the first number).
struct LaneCells {
    dstd::Vector<double> fs, flo, fhi;
    dstd::Vector<std::int64_t> is, ilo, ihi, carry, n;
};

constexpr double LANE_NAN = std::numeric_limits<double>::quiet_NaN();
constexpr std::int64_t LANE_I64_MAX = std::numeric_limits<std::int64_t>::max();
constexpr std::int64_t LANE_I64_MIN = std::numeric_limits<std::int64_t>::min();

// Cells `f` keeps, grown to `w` with their seeds.
void lane_cells_grow(const LaneField& f, LaneCells& c, std::size_t w) {
    if (f.is_float) {
        if (f.sum) c.fs.resize(w, -0.0);
        if (f.lo) c.flo.resize(w, LANE_NAN);
        if (f.hi) c.fhi.resize(w, LANE_NAN);
    } else {
        if (f.sum) {
            c.is.resize(w, 0);
            c.carry.resize(w, 0);
        }
        if (f.lo) c.ilo.resize(w, LANE_I64_MAX);
        if (f.hi) c.ihi.resize(w, LANE_I64_MIN);
    }
    if (f.validity) c.n.resize(w, 0);
}

// Cell `from` of `c` moved to cell to[from] of a table `w` cells wide.
void lane_cells_move(LaneCells& c, std::size_t w,
                     dstd::Span<const std::size_t> to) {
    auto move = [&](auto& v, auto init) {
        if (v.empty()) return;
        std::remove_reference_t<decltype(v)> nv(w, init);
        for (std::size_t i = 0; i < to.size(); ++i) nv[to[i]] = v[i];
        v.swap(nv);
    };
    move(c.fs, -0.0);
    move(c.flo, LANE_NAN);
    move(c.fhi, LANE_NAN);
    move(c.is, std::int64_t{0});
    move(c.carry, std::int64_t{0});
    move(c.ilo, LANE_I64_MAX);
    move(c.ihi, LANE_I64_MIN);
    move(c.n, std::int64_t{0});
}

// Rows `b` .. `b + len` of a column, row b + i in cell ids[i].
template <class T, bool Nulls>
void lane_fold(const T* v, const std::uint8_t* m, std::int64_t b,
               const std::int32_t* ids, std::int64_t len, T* s,
               std::int64_t* carry, T* lo, T* hi, std::int64_t* cnt) {
    for (std::int64_t i = 0; i < len; ++i) {
        const std::int64_t r = b + i;
        if constexpr (Nulls)
            if (!((m[r >> 3] >> (r & 7)) & 1)) continue;
        const auto g = static_cast<std::size_t>(ids[i]);
        const T x = v[r];
        if (s) {
            if constexpr (std::is_same_v<T, double>) {
                s[g] += x;
            } else {
                T t;
                if (dstd::bits::add_overflow(s[g], x, &t)) [[unlikely]]
                    carry[g] += x < 0 ? -1 : 1;
                s[g] = t;
            }
        }
        if constexpr (std::is_same_v<T, double>) {
            if (lo && (x < lo[g] || std::isnan(lo[g]))) lo[g] = x;
            if (hi && (x > hi[g] || std::isnan(hi[g]))) hi[g] = x;
        } else {
            if (lo) lo[g] = std::min(lo[g], x);
            if (hi) hi[g] = std::max(hi[g], x);
        }
        if constexpr (Nulls) ++cnt[g];
    }
}

void lane_fold_field(const LaneField& f, LaneCells& c, std::int64_t b,
                     const std::int32_t* ids, std::int64_t len) {
    std::int64_t* carry = c.carry.empty() ? nullptr : c.carry.data();
    std::int64_t* cnt = c.n.empty() ? nullptr : c.n.data();
    if (f.is_float) {
        const auto* v = static_cast<const double*>(f.data);
        double* s = f.sum ? c.fs.data() : nullptr;
        double* lo = f.lo ? c.flo.data() : nullptr;
        double* hi = f.hi ? c.fhi.data() : nullptr;
        if (f.validity)
            lane_fold<double, true>(v, f.validity, b, ids, len, s, carry, lo,
                                    hi, cnt);
        else
            lane_fold<double, false>(v, nullptr, b, ids, len, s, carry, lo, hi,
                                     cnt);
        return;
    }
    const auto* v = static_cast<const std::int64_t*>(f.data);
    std::int64_t* s = f.sum ? c.is.data() : nullptr;
    std::int64_t* lo = f.lo ? c.ilo.data() : nullptr;
    std::int64_t* hi = f.hi ? c.ihi.data() : nullptr;
    if (f.validity)
        lane_fold<std::int64_t, true>(v, f.validity, b, ids, len, s, carry, lo,
                                      hi, cnt);
    else
        lane_fold<std::int64_t, false>(v, nullptr, b, ids, len, s, carry, lo,
                                       hi, cnt);
}

// A lane's tables: the row count and first row of each cell, and the cells
// of each value column. A lane that numbers its keys from their values keeps
// the range they cover; one that hashes them keeps a dictionary of each key,
// a cell being the keys' codes, key j's code weighted by the product of the
// radixes before it.
constexpr std::size_t LANE_KEYS = 3;
constexpr std::size_t LANE_WORDS = 3;

// One key's values in first-seen order, `words` a value (an integer one, text
// its length and two words of bytes), in an open table. `radix` is
// at least the count of values: a lane's cells leave room for that many.
struct LaneDict {
    std::size_t words = 1, size = 0, radix = 1;
    dstd::Vector<std::uint64_t> value, hash;
    dstd::Vector<std::int32_t> slots = dstd::Vector<std::int32_t>(16, -1);

    // The code of `w` (hash `h`), added when it is new.
    std::int32_t code(const std::uint64_t* w, std::uint64_t h) {
        std::size_t mask = slots.size() - 1;
        std::size_t pos = static_cast<std::size_t>(h) & mask;
        for (std::int32_t c = slots[pos]; c >= 0; c = slots[pos]) {
            const auto at = static_cast<std::size_t>(c);
            const std::uint64_t* v = value.data() + at * words;
            if (hash[at] == h && v[0] == w[0] &&
                (words == 1 || (v[1] == w[1] && v[2] == w[2])))
                return c;
            pos = (pos + 1) & mask;
        }
        const auto c = static_cast<std::int32_t>(size++);
        value.insert(value.end(), w, w + words);
        hash.push_back(h);
        slots[pos] = c;
        if (size * 2 > slots.size()) {
            slots.assign(slots.size() * 2, -1);
            mask = slots.size() - 1;
            for (std::size_t i = 0; i < size; ++i) {
                std::size_t p = static_cast<std::size_t>(hash[i]) & mask;
                while (slots[p] >= 0) p = (p + 1) & mask;
                slots[p] = static_cast<std::int32_t>(i);
            }
        }
        return c;
    }
};

struct Lane {
    std::size_t width = 0;
    std::int64_t lo[LANE_KEYS] = {};
    std::uint64_t span[LANE_KEYS] = {};
    LaneDict dict[LANE_KEYS];
    dstd::Vector<std::int64_t> rows, first;
    dstd::Vector<LaneCells> cells;
};

// The lowest and highest value of key `k` over rows `b` .. `e`, widened to 64
// bits.
void lane_key_range(const Series& k, std::int64_t b, std::int64_t e,
                    std::int64_t& lo, std::int64_t& hi) {
    auto run = [&](const auto* v) {
        auto l = v[b], h = v[b];
        for (std::int64_t r = b + 1; r < e; ++r) {
            l = std::min(l, v[r]);
            h = std::max(h, v[r]);
        }
        lo = l;
        hi = h;
    };
    if (k.type() == TypeId::Int32)
        run(reinterpret_cast<const std::int32_t*>(k.handle()->data.data()));
    else
        run(reinterpret_cast<const std::int64_t*>(k.handle()->data.data()));
}

// Key `k`'s offset from `lo` at rows `b` .. `e`, times `stride`, into `ids`
// (set by the first key, added by the others).
void lane_key_ids(const Series& k, std::int64_t b, std::int64_t e,
                  std::int64_t lo, std::uint64_t stride, bool first,
                  std::int32_t* ids) {
    auto run = [&](const auto* v) {
        const auto base = static_cast<std::uint64_t>(lo);
        for (std::int64_t r = b; r < e; ++r) {
            const auto at = static_cast<std::int32_t>(
                (static_cast<std::uint64_t>(static_cast<std::int64_t>(v[r])) -
                 base) *
                stride);
            if (first)
                ids[r - b] = at;
            else
                ids[r - b] += at;
        }
    };
    if (k.type() == TypeId::Int32)
        run(reinterpret_cast<const std::int32_t*>(k.handle()->data.data()));
    else
        run(reinterpret_cast<const std::int64_t*>(k.handle()->data.data()));
}

// Count, sum, mean, minimum and maximum over few groups. Fixed lanes, each a
// range of rows, fold their rows in row order into a table of every group,
// and the lanes merge in lane order. The lane count comes from the frame
// alone (its rows and the groups a fixed probe sees), so a float sum has the
// same bits on every run and for every thread count. A lane numbers its
// groups a block at a time, so the frame is read once: integer keys of a
// small range from their values, other integer and short text keys in a small
// dictionary per key. Keys with nulls, long text and groups that do not fit
// get each row's group id first (key_group_ids). The groups come out in
// first-seen order, as the drivers give them. Nullopt when the shape does not
// fit or the groups are many.
dstd::Result<dstd::Optional<DataFrame>> group_agg_lanes_by_ids(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::String> key_names) {
    using Maybe = dstd::Result<dstd::Optional<DataFrame>>;
    constexpr std::int64_t MAX_LANES = 64;
    // Rows a lane at least per group the probe sees, and the cells all lanes
    // may hold: one per 16 rows.
    constexpr std::int64_t LANE_ROWS_PER_GROUP = 32;
    constexpr std::int64_t ROWS_PER_CELL = 16;
    constexpr std::int64_t MAX_IDS = std::int64_t{1} << 16;
    // The probe that keeps many groups away (they would fill the lanes,
    // then leave): about 20k groups show near 11k distinct keys in its 16k
    // rows; 30k groups show more than this.
    constexpr std::int64_t PROBES = 8;
    constexpr std::int64_t PROBE_ROWS = 2048;
    constexpr std::int64_t PROBE_GROUPS = PROBES * PROBE_ROWS * 3 / 4;
    // A lane goes over its rows a block at a time, every column in turn, so
    // the block's ids are read from cache.
    constexpr std::int64_t BLOCK = std::int64_t{1} << 12;
    const std::int64_t n = keys.empty() ? 0 : keys[0]->length();
    if (n < BY_IDS_ROWS || n > std::numeric_limits<std::int32_t>::max() ||
        specs.empty())
        return Maybe(dstd::nullopt);
    if (key_names.size() != keys.size()) return Maybe(dstd::nullopt);
    for (const Series* k : keys)
        if (!quantile_key(*k) || k->length() != n) return Maybe(dstd::nullopt);
    for (const AggSpec& sp : specs) {
        if (!lane_op(sp.op)) return Maybe(dstd::nullopt);
        if (sp.op == AggOp::Count) continue;
        if (sp.value_col < 0 ||
            static_cast<std::size_t>(sp.value_col) >= values.size())
            return Maybe(dstd::nullopt);
        const Series* v = values[static_cast<std::size_t>(sp.value_col)];
        if (v == nullptr || !lane_value(*v) || v->length() != n)
            return Maybe(dstd::nullopt);
    }
    for (std::size_t s = 0; s < specs.size(); ++s) {
        for (const dstd::String& k : key_names)
            if (k == specs[s].out) return Maybe(dstd::nullopt);
        for (std::size_t t = s + 1; t < specs.size(); ++t)
            if (specs[t].out == specs[s].out) return Maybe(dstd::nullopt);
    }
    std::int64_t probed = 0;
    {
        AggSpec count;
        count.op = AggOp::Count;
        count.out = dstd::String("n");
        dstd::Vector<AggSpec> one;
        one.push_back(std::move(count));
        AggStatePtr probe = agg_new(std::move(one));
        const std::int64_t gap = (n - PROBE_ROWS) / (PROBES - 1);
        for (std::int64_t p = 0; p < PROBES; ++p) {
            const std::int64_t b = p * gap;
            if (!agg_accumulate(*probe, keys, dstd::Span<const Series* const>{},
                                b, b + PROBE_ROWS))
                return Maybe(dstd::nullopt);
        }
        probed = probe->ngroups();
        if (probed >= PROBE_GROUPS) return Maybe(dstd::nullopt);
    }

    dstd::Vector<LaneField> fields;
    for (const AggSpec& sp : specs) {
        if (sp.op == AggOp::Count) continue;
        LaneField* f = nullptr;
        for (LaneField& x : fields)
            if (x.col == sp.value_col) f = &x;
        if (f == nullptr) {
            const Series& c = *values[static_cast<std::size_t>(sp.value_col)];
            LaneField x;
            x.col = sp.value_col;
            x.is_float = c.type() == TypeId::Float64;
            x.data = c.handle()->data.data();
            x.validity = c.handle()->validity.block()
                             ? c.handle()->validity.data()
                             : nullptr;
            fields.push_back(x);
            f = &fields.back();
        }
        f->sum |= sp.op == AggOp::Sum || sp.op == AggOp::Mean;
        f->lo |= sp.op == AggOp::Min;
        f->hi |= sp.op == AggOp::Max;
    }

    const std::int64_t lanes = std::clamp<std::int64_t>(
        n / (LANE_ROWS_PER_GROUP * std::max<std::int64_t>(1, probed)), 1,
        MAX_LANES);
    const std::int64_t step = (n + lanes - 1) / lanes;
    const auto lane_cap = static_cast<std::size_t>(
        std::max<std::int64_t>(1024, n / (ROWS_PER_CELL * lanes)));
    dstd::Vector<Lane> lane(static_cast<std::size_t>(lanes));
    // A lane's tables grown to `w` cells, the new ones empty.
    auto size_lane = [&](Lane& ln, std::size_t w) {
        ln.width = w;
        ln.rows.resize(w, 0);
        ln.first.resize(w, -1);
        ln.cells.resize(fields.size());
        for (std::size_t j = 0; j < fields.size(); ++j)
            lane_cells_grow(fields[j], ln.cells[j], w);
    };
    // One block of a lane: the rows' cells `ids` counted and folded.
    auto fold_block = [&](Lane& ln, std::int64_t b, const std::int32_t* ids,
                          std::int64_t len) {
        std::int64_t* rows = ln.rows.data();
        std::int64_t* first = ln.first.data();
        for (std::int64_t i = 0; i < len; ++i) {
            const auto g = static_cast<std::size_t>(ids[i]);
            if (rows[g]++ == 0) first[g] = b + i;
        }
        for (std::size_t j = 0; j < fields.size(); ++j)
            lane_fold_field(fields[j], ln.cells[j], b, ids, len);
    };
    // A lane's cell c moved to cell to[c] of a table `w` cells wide.
    auto move_cells = [&](Lane& ln, dstd::Span<const std::size_t> to,
                          std::size_t w) {
        auto move = [&](dstd::Vector<std::int64_t>& v, std::int64_t init) {
            dstd::Vector<std::int64_t> nv(w, init);
            for (std::size_t c = 0; c < to.size(); ++c) nv[to[c]] = v[c];
            v.swap(nv);
        };
        move(ln.rows, 0);
        move(ln.first, -1);
        for (std::size_t j = 0; j < fields.size(); ++j)
            lane_cells_move(ln.cells[j], w, to);
        ln.width = w;
    };

    const std::size_t nk = keys.size();
    bool by_value = nk <= LANE_KEYS;
    for (const Series* k : keys) by_value = by_value && lane_key(*k);
    // Keys the lanes hash: an integer is one word, text its length and two
    // words of bytes.
    struct HashKey {
        const dftu_series* h = nullptr;
        const std::uint8_t* views = nullptr;
        bool text = false, narrow = false;
    };
    dstd::Vector<HashKey> hkeys;
    bool by_hash = nk <= LANE_KEYS;
    for (const Series* k : keys) {
        HashKey hk;
        hk.h = k->handle();
        if (lane_key(*k)) {
            hk.narrow = k->type() == TypeId::Int32;
        } else if (lane_text(*k)) {
            hk.text = true;
            hk.views =
                k->encoding() == Encoding::View ? hk.h->data.data() : nullptr;
        } else {
            by_hash = false;
        }
        hkeys.push_back(hk);
    }
    LaneRoute route = by_value  ? LaneRoute::Value
                      : by_hash ? LaneRoute::Hash
                                : LaneRoute::Ids;
    // The global layout the lanes merge into: a key's lowest value and span
    // (by value), or the width of the row ids.
    std::int64_t glo[LANE_KEYS] = {};
    std::uint64_t gspan[LANE_KEYS] = {1, 1, 1};
    std::size_t gwidth = 0;
    IdVector gid;
    if (by_value) {
        std::atomic<bool> wide{false};
        parallel_for(lanes, 1, [&](std::int64_t l0, std::int64_t l1) {
            std::int32_t ids[BLOCK];
            for (std::int64_t l = l0; l < l1; ++l) {
                Lane& ln = lane[static_cast<std::size_t>(l)];
                const std::int64_t end = std::min(n, (l + 1) * step);
                for (std::int64_t b = l * step; b < end; b += BLOCK) {
                    if (wide.load(std::memory_order_relaxed)) return;
                    const std::int64_t e = std::min(end, b + BLOCK);
                    // The block's range of each key, joined to the lane's.
                    std::int64_t lo[LANE_KEYS], hi[LANE_KEYS];
                    for (std::size_t j = 0; j < nk; ++j) {
                        lane_key_range(*keys[j], b, e, lo[j], hi[j]);
                        if (ln.width != 0) {
                            lo[j] = std::min(lo[j], ln.lo[j]);
                            hi[j] = std::max(
                                hi[j],
                                static_cast<std::int64_t>(
                                    static_cast<std::uint64_t>(ln.lo[j]) +
                                    ln.span[j] - 1));
                        }
                    }
                    bool same = ln.width != 0;
                    std::uint64_t w = 1;
                    std::uint64_t span[LANE_KEYS];
                    for (std::size_t j = 0; j < nk; ++j) {
                        span[j] = static_cast<std::uint64_t>(hi[j]) -
                                  static_cast<std::uint64_t>(lo[j]) + 1;
                        same =
                            same && lo[j] == ln.lo[j] && span[j] == ln.span[j];
                        if (span[j] == 0 || span[j] > lane_cap ||
                            w > lane_cap / span[j]) {
                            wide.store(true, std::memory_order_relaxed);
                            return;
                        }
                        w *= span[j];
                    }
                    if (!same) {
                        if (ln.width == 0) {
                            size_lane(ln, static_cast<std::size_t>(w));
                        } else {
                            // The cells move to their place in the wider
                            // table.
                            dstd::Vector<std::size_t> to(ln.width);
                            for (std::size_t c = 0; c < ln.width; ++c) {
                                std::size_t at = 0, stride = 1, rest = c;
                                for (std::size_t j = 0; j < nk; ++j) {
                                    const std::uint64_t d = rest % ln.span[j];
                                    rest /= ln.span[j];
                                    at +=
                                        static_cast<std::size_t>(
                                            static_cast<std::uint64_t>(
                                                ln.lo[j]) +
                                            d -
                                            static_cast<std::uint64_t>(lo[j])) *
                                        stride;
                                    stride *= span[j];
                                }
                                to[c] = at;
                            }
                            move_cells(ln,
                                       dstd::Span<const std::size_t>(to.data(),
                                                                     to.size()),
                                       static_cast<std::size_t>(w));
                        }
                        for (std::size_t j = 0; j < nk; ++j) {
                            ln.lo[j] = lo[j];
                            ln.span[j] = span[j];
                        }
                    }
                    std::uint64_t stride = 1;
                    for (std::size_t j = 0; j < nk; ++j) {
                        lane_key_ids(*keys[j], b, e, ln.lo[j], stride, j == 0,
                                     ids);
                        stride *= ln.span[j];
                    }
                    fold_block(ln, b, ids, e - b);
                }
            }
        });
        // The lanes' ranges joined.
        std::uint64_t w = 1;
        for (std::size_t j = 0; j < nk && !wide.load(); ++j) {
            std::int64_t lo = LANE_I64_MAX, hi = LANE_I64_MIN;
            for (const Lane& ln : lane) {
                if (ln.width == 0) continue;
                lo = std::min(lo, ln.lo[j]);
                hi = std::max(hi, static_cast<std::int64_t>(
                                      static_cast<std::uint64_t>(ln.lo[j]) +
                                      ln.span[j] - 1));
            }
            glo[j] = lo;
            gspan[j] = static_cast<std::uint64_t>(hi) -
                       static_cast<std::uint64_t>(lo) + 1;
            if (gspan[j] == 0 ||
                gspan[j] > static_cast<std::uint64_t>(MAX_IDS) ||
                w > static_cast<std::uint64_t>(MAX_IDS) / gspan[j])
                wide.store(true);
            w *= gspan[j];
        }
        gwidth = static_cast<std::size_t>(w);
        // Values too far apart for a table: the keys are hashed.
        if (wide.load()) {
            route = by_hash ? LaneRoute::Hash : LaneRoute::Ids;
            lane.assign(static_cast<std::size_t>(lanes), Lane{});
        }
    }
    // Hashed keys: each lane numbers each key's values in its own dictionary,
    // and the dictionaries then meet, lane by lane, in one per key that
    // numbers them for all lanes. `to_lane[(l * nk + j)]` maps a global code
    // of key j to lane l's.
    dstd::Vector<dstd::Vector<std::int32_t>> to_lane;
    std::size_t gsize[LANE_KEYS] = {1, 1, 1};
    if (route == LaneRoute::Hash) {
        std::atomic<bool> failed{false};
        // Row r of key `hk` as its words and their hash; false for a long text
        // cell.
        auto words_at = [](const HashKey& hk, std::int64_t r, std::uint64_t* w,
                           std::uint64_t& h) {
            if (hk.text) {
                ShortText t;
                if (!short_text(*hk.h, hk.views, r, t)) return false;
                w[0] = t.len;
                w[1] = t.a;
                w[2] = t.b;
                h = dstd::hash::splitmix64(
                    t.a ^ (t.b * dstd::hash::GOLDEN_RATIO) ^ (t.len << 56));
                return true;
            }
            w[0] = hk.narrow
                       ? static_cast<std::uint64_t>(static_cast<std::int64_t>(
                             reinterpret_cast<const std::int32_t*>(
                                 hk.h->data.data())[r]))
                       : static_cast<std::uint64_t>(
                             reinterpret_cast<const std::int64_t*>(
                                 hk.h->data.data())[r]);
            h = dstd::hash::splitmix64(w[0]);
            return true;
        };
        parallel_for(lanes, 1, [&](std::int64_t l0, std::int64_t l1) {
            dstd::Vector<std::int32_t> codes(nk *
                                             static_cast<std::size_t>(BLOCK));
            dstd::Vector<std::int32_t> ids(static_cast<std::size_t>(BLOCK));
            for (std::int64_t l = l0; l < l1; ++l) {
                Lane& ln = lane[static_cast<std::size_t>(l)];
                for (std::size_t j = 0; j < nk; ++j)
                    ln.dict[j].words = hkeys[j].text ? 3 : 1;
                size_lane(ln, 1);
                const std::int64_t end = std::min(n, (l + 1) * step);
                for (std::int64_t b = l * step; b < end; b += BLOCK) {
                    if (failed.load(std::memory_order_relaxed)) return;
                    const std::int64_t e = std::min(end, b + BLOCK);
                    for (std::size_t j = 0; j < nk; ++j) {
                        LaneDict& d = ln.dict[j];
                        std::int32_t* cj =
                            codes.data() + j * static_cast<std::size_t>(BLOCK);
                        std::uint64_t w[LANE_WORDS];
                        std::uint64_t h = 0;
                        for (std::int64_t r = b; r < e; ++r) {
                            if (!words_at(hkeys[j], r, w, h)) {
                                failed.store(true, std::memory_order_relaxed);
                                return;
                            }
                            cj[r - b] = d.code(w, h);
                        }
                    }
                    // A key that outgrew its radix takes the count of its
                    // values after the lane's first block (most values show
                    // there) and half again after, and the cells move to their
                    // place in the wider table.
                    std::size_t radix[LANE_KEYS];
                    std::size_t cells = 1;
                    bool grew = false;
                    for (std::size_t j = 0; j < nk; ++j) {
                        radix[j] = ln.dict[j].radix;
                        if (radix[j] < ln.dict[j].size)
                            radix[j] = radix[j] == 1
                                           ? ln.dict[j].size
                                           : std::max(ln.dict[j].size,
                                                      radix[j] + radix[j] / 2);
                        grew = grew || radix[j] != ln.dict[j].radix;
                        cells *= radix[j];
                    }
                    if (cells > lane_cap) {
                        failed.store(true, std::memory_order_relaxed);
                        return;
                    }
                    if (grew) {
                        dstd::Vector<std::size_t> to(ln.width);
                        for (std::size_t c = 0; c < ln.width; ++c) {
                            std::size_t at = 0, stride = 1, rest = c;
                            for (std::size_t j = 0; j < nk; ++j) {
                                at += rest % ln.dict[j].radix * stride;
                                rest /= ln.dict[j].radix;
                                stride *= radix[j];
                            }
                            to[c] = at;
                        }
                        move_cells(
                            ln,
                            dstd::Span<const std::size_t>(to.data(), to.size()),
                            cells);
                        for (std::size_t j = 0; j < nk; ++j)
                            ln.dict[j].radix = radix[j];
                    }
                    const std::int64_t len = e - b;
                    std::copy(codes.data(), codes.data() + len, ids.data());
                    std::int32_t stride = 1;
                    for (std::size_t j = 1; j < nk; ++j) {
                        stride *= static_cast<std::int32_t>(radix[j - 1]);
                        const std::int32_t* cj =
                            codes.data() + j * static_cast<std::size_t>(BLOCK);
                        for (std::int64_t i = 0; i < len; ++i)
                            ids[static_cast<std::size_t>(i)] += cj[i] * stride;
                    }
                    fold_block(ln, b, ids.data(), len);
                }
            }
        });
        // A long text cell, or more cells than a lane holds: the row ids
        // number the groups.
        if (failed.load()) {
            route = LaneRoute::Ids;
            lane.assign(static_cast<std::size_t>(lanes), Lane{});
        } else {
            to_lane.resize(lane.size() * nk);
            std::size_t w = 1;
            for (std::size_t j = 0; j < nk; ++j) {
                LaneDict all;
                all.words = hkeys[j].text ? 3 : 1;
                dstd::Vector<dstd::Vector<std::int32_t>> global(lane.size());
                for (std::size_t l = 0; l < lane.size(); ++l) {
                    const LaneDict& d = lane[l].dict[j];
                    global[l].resize(d.size);
                    for (std::size_t c = 0; c < d.size; ++c)
                        global[l][c] =
                            all.code(d.value.data() + c * d.words, d.hash[c]);
                }
                gsize[j] = all.size;
                if (w > static_cast<std::size_t>(MAX_IDS) / gsize[j])
                    return Maybe(dstd::nullopt);
                w *= gsize[j];
                for (std::size_t l = 0; l < lane.size(); ++l) {
                    dstd::Vector<std::int32_t>& back = to_lane[l * nk + j];
                    back.assign(all.size, -1);
                    for (std::size_t c = 0; c < global[l].size(); ++c)
                        back[static_cast<std::size_t>(global[l][c])] =
                            static_cast<std::int32_t>(c);
                }
            }
            gwidth = w;
        }
    }
    if (route == LaneRoute::Ids) {
        dstd::Vector<std::int64_t> unused;
        dstd::Vector<const dftu_series*> handles;
        for (const Series* k : keys) handles.push_back(k->handle());
        if (!key_group_ids(handles, n, gid, gwidth, &unused))
            return Maybe(dstd::nullopt);
        if (gwidth > static_cast<std::size_t>(MAX_IDS) ||
            static_cast<std::int64_t>(gwidth) * lanes >
                n / ROWS_PER_CELL + 1024)
            return Maybe(dstd::nullopt);
        parallel_for(lanes, 1, [&](std::int64_t l0, std::int64_t l1) {
            for (std::int64_t l = l0; l < l1; ++l) {
                Lane& ln = lane[static_cast<std::size_t>(l)];
                size_lane(ln, gwidth);
                const std::int64_t end = std::min(n, (l + 1) * step);
                for (std::int64_t b = l * step; b < end; b += BLOCK)
                    fold_block(ln, b, gid.data() + b,
                               std::min(end, b + BLOCK) - b);
            }
        });
    }

    // Lane l's cell of global cell g, or none when the lane has no such cell.
    auto lane_cell = [&](std::size_t l, std::size_t g) -> std::int64_t {
        const Lane& ln = lane[l];
        if (ln.width == 0) return -1;
        if (route == LaneRoute::Ids) return static_cast<std::int64_t>(g);
        if (route == LaneRoute::Hash) {
            std::size_t at = 0, stride = 1, rest = g;
            for (std::size_t j = 0; j < nk; ++j) {
                const std::int32_t c = to_lane[l * nk + j][rest % gsize[j]];
                if (c < 0) return -1;
                rest /= gsize[j];
                at += static_cast<std::size_t>(c) * stride;
                stride *= ln.dict[j].radix;
            }
            return static_cast<std::int64_t>(at);
        }
        std::size_t at = 0, stride = 1, rest = g;
        for (std::size_t j = 0; j < nk; ++j) {
            const std::uint64_t key =
                static_cast<std::uint64_t>(glo[j]) + rest % gspan[j];
            rest /= gspan[j];
            const std::uint64_t off =
                key - static_cast<std::uint64_t>(ln.lo[j]);
            if (off >= ln.span[j]) return -1;
            at += static_cast<std::size_t>(off) * stride;
            stride *= static_cast<std::size_t>(ln.span[j]);
        }
        return static_cast<std::int64_t>(at);
    };

    // The merged cells of every global cell, the lanes in lane order.
    struct Merged {
        dstd::Vector<std::int64_t> n, ilo, ihi;
        dstd::Vector<dstd::int128_t> isum;
        dstd::Vector<double> fs, flo, fhi;
    };
    dstd::Vector<std::int64_t> grows(gwidth, 0), gfirst(gwidth, -1);
    dstd::Vector<Merged> merged(fields.size());
    for (std::size_t j = 0; j < fields.size(); ++j) {
        const LaneField& f = fields[j];
        Merged& m = merged[j];
        m.n.assign(gwidth, 0);
        if (f.is_float) {
            if (f.sum) m.fs.assign(gwidth, 0.0);
            if (f.lo) m.flo.assign(gwidth, 0.0);
            if (f.hi) m.fhi.assign(gwidth, 0.0);
        } else {
            if (f.sum) m.isum.assign(gwidth, 0);
            if (f.lo) m.ilo.assign(gwidth, 0);
            if (f.hi) m.ihi.assign(gwidth, 0);
        }
    }
    const auto gw = static_cast<std::int64_t>(gwidth);
    parallel_for(
        gw, std::max<std::int64_t>(256, gw / 64),
        [&](std::int64_t g0, std::int64_t g1) {
            dstd::Vector<std::int64_t> at(lane.size());
            for (std::int64_t gi = g0; gi < g1; ++gi) {
                const auto g = static_cast<std::size_t>(gi);
                std::int64_t c = 0, first = -1;
                for (std::size_t l = 0; l < lane.size(); ++l) {
                    at[l] = lane_cell(l, g);
                    if (at[l] < 0) continue;
                    const auto a = static_cast<std::size_t>(at[l]);
                    const std::int64_t k = lane[l].rows[a];
                    if (k == 0) {
                        at[l] = -1;
                        continue;
                    }
                    c += k;
                    if (first < 0) first = lane[l].first[a];
                }
                grows[g] = c;
                gfirst[g] = first;
                if (c == 0) continue;
                for (std::size_t j = 0; j < fields.size(); ++j) {
                    const LaneField& f = fields[j];
                    Merged& m = merged[j];
                    std::int64_t present = 0;
                    double fs = -0.0, flo = LANE_NAN, fhi = LANE_NAN;
                    dstd::int128_t isum = 0;
                    std::int64_t ilo = LANE_I64_MAX, ihi = LANE_I64_MIN;
                    for (std::size_t l = 0; l < lane.size(); ++l) {
                        if (at[l] < 0) continue;
                        const auto a = static_cast<std::size_t>(at[l]);
                        const LaneCells& lc = lane[l].cells[j];
                        if (f.validity) present += lc.n[a];
                        if (f.is_float) {
                            if (f.sum) fs += lc.fs[a];
                            if (f.lo) {
                                const double x = lc.flo[a];
                                if (x < flo || std::isnan(flo)) flo = x;
                            }
                            if (f.hi) {
                                const double x = lc.fhi[a];
                                if (x > fhi || std::isnan(fhi)) fhi = x;
                            }
                        } else {
                            if (f.sum)
                                isum +=
                                    static_cast<dstd::int128_t>(lc.is[a]) +
                                    static_cast<dstd::int128_t>(lc.carry[a]) *
                                        (dstd::int128_t{1} << 64);
                            if (f.lo) ilo = std::min(ilo, lc.ilo[a]);
                            if (f.hi) ihi = std::max(ihi, lc.ihi[a]);
                        }
                    }
                    m.n[g] = f.validity ? present : c;
                    if (f.is_float) {
                        if (f.sum) m.fs[g] = m.n[g] == 0 ? 0.0 : fs;
                        if (f.lo) m.flo[g] = flo;
                        if (f.hi) m.fhi[g] = fhi;
                    } else {
                        if (f.sum) m.isum[g] = isum;
                        if (f.lo) m.ilo[g] = m.n[g] == 0 ? 0 : ilo;
                        if (f.hi) m.ihi[g] = m.n[g] == 0 ? 0 : ihi;
                    }
                }
            }
        });

    // The groups in first-seen order.
    dstd::Vector<std::int64_t> order;
    for (std::size_t g = 0; g < gwidth; ++g)
        if (grows[g] > 0) order.push_back(static_cast<std::int64_t>(g));
    std::sort(order.begin(), order.end(), [&](std::int64_t a, std::int64_t b) {
        return gfirst[static_cast<std::size_t>(a)] <
               gfirst[static_cast<std::size_t>(b)];
    });
    const auto ng = static_cast<std::int64_t>(order.size());
    const auto g = order.size();
    dstd::Vector<std::int64_t> first(g);
    for (std::size_t o = 0; o < g; ++o)
        first[o] = gfirst[static_cast<std::size_t>(order[o])];

    DataFrame out;
    for (std::size_t k = 0; k < nk; ++k) {
        out.names.push_back(dstd::SharedString{key_names[k]});
        out.columns.push_back(group_key_column(keys[k]->take(first)));
    }
    // A column of the merged cells `v` in output order.
    auto gather = [&](const auto& v) {
        std::remove_cvref_t<decltype(v)> o(g);
        for (std::size_t i = 0; i < g; ++i)
            o[i] = v[static_cast<std::size_t>(order[i])];
        return o;
    };
    // A validity bitmap of the groups where `ok` holds; empty when all do.
    auto valid_where = [&](auto&& ok) {
        dstd::Vector<std::uint8_t> valid((g + 7) / 8, 0);
        bool any_null = false;
        for (std::size_t o = 0; o < g; ++o) {
            if (ok(static_cast<std::size_t>(order[o])))
                valid[o >> 3] |= static_cast<std::uint8_t>(1u << (o & 7));
            else
                any_null = true;
        }
        if (!any_null) valid.clear();
        return valid;
    };
    auto ptr = [](dstd::Span<const std::uint8_t> v) {
        return v.empty() ? nullptr : v.data();
    };
    for (const AggSpec& sp : specs) {
        out.names.push_back(dstd::SharedString{sp.out});
        if (sp.op == AggOp::Count) {
            out.columns.push_back(Series::flat_i64(gather(grows).data(), ng));
            continue;
        }
        std::size_t j = 0;
        while (fields[j].col != sp.value_col) ++j;
        const LaneField& f = fields[j];
        const Merged& m = merged[j];
        const auto present = [&](std::size_t c) { return m.n[c] > 0; };
        switch (sp.op) {
            case AggOp::CountValid:
                out.columns.push_back(Series::flat_i64(gather(m.n).data(), ng));
                break;
            case AggOp::Sum:
                if (f.is_float) {
                    out.columns.push_back(
                        Series::flat_f64(gather(m.fs).data(), ng));
                } else {
                    // An integer sum that left its type is null, as the
                    // drivers give it.
                    const auto fits = [&](std::size_t c) {
                        return m.isum[c] >= LANE_I64_MIN &&
                               m.isum[c] <= LANE_I64_MAX;
                    };
                    dstd::Vector<std::int64_t> v(g, 0);
                    for (std::size_t o = 0; o < g; ++o) {
                        const auto c = static_cast<std::size_t>(order[o]);
                        if (fits(c))
                            v[o] = static_cast<std::int64_t>(m.isum[c]);
                    }
                    const dstd::Vector<std::uint8_t> valid = valid_where(fits);
                    out.columns.push_back(
                        Series::flat_i64(v.data(), ng, ptr(valid)));
                }
                break;
            case AggOp::Mean: {
                dstd::Vector<double> v(g, 0.0);
                for (std::size_t o = 0; o < g; ++o) {
                    const auto c = static_cast<std::size_t>(order[o]);
                    if (m.n[c] == 0) continue;
                    const double sum =
                        f.is_float ? m.fs[c] : static_cast<double>(m.isum[c]);
                    v[o] = sum / static_cast<double>(m.n[c]);
                }
                const dstd::Vector<std::uint8_t> valid = valid_where(present);
                out.columns.push_back(
                    Series::flat_f64(v.data(), ng, ptr(valid)));
                break;
            }
            default: {  // Min, Max
                const bool lo = sp.op == AggOp::Min;
                const dstd::Vector<std::uint8_t> valid = valid_where(present);
                if (f.is_float)
                    out.columns.push_back(Series::flat_f64(
                        gather(lo ? m.flo : m.fhi).data(), ng, ptr(valid)));
                else
                    out.columns.push_back(Series::flat_i64(
                        gather(lo ? m.ilo : m.ihi).data(), ng, ptr(valid)));
            }
        }
    }
    lane_folds[static_cast<std::size_t>(route)].fetch_add(
        1, std::memory_order_relaxed);
    return Maybe(std::move(out));
}

// A SELECTION with no bitmap of its own over a FLAT column: its rows are the
// base's rows at its indices.
bool gathers_with_base(const Series* c) {
    if (c == nullptr) return false;
    const dftu_series& h = *c->handle();
    return h.encoding == Encoding::Selection && h.child() &&
           h.child()->encoding == Encoding::Flat && !h.validity.block() &&
           (h.length == 0 || h.data.block());
}

dstd::Result<DataFrame> group_agg_impl(dstd::Span<const Series* const> keys,
                                       dstd::Span<const Series* const> values,
                                       dstd::Vector<AggSpec> specs,
                                       dstd::Span<const dstd::String> key_names,
                                       const AggComputed* computed) {
    // The by-id route reads a SELECTION over a FLAT column through its
    // indices, so a frame filter's columns go there with no gather. It is
    // the first route the fold below tries, so the route does not change.
    const bool no_roots =
        computed == nullptr ||
        std::none_of(computed->roots.begin(), computed->roots.end(),
                     [](const Expr& e) { return e.valid(); });
    auto selection = [](const Series* c) {
        return c && c->encoding() == Encoding::Selection;
    };
    if (no_roots && !keys.empty() &&
        (std::any_of(keys.begin(), keys.end(), selection) ||
         std::any_of(values.begin(), values.end(), selection))) {
        dstd::Result<dstd::Optional<DataFrame>> q =
            group_agg_by_ids(keys, values, specs, key_names);
        if (!q) return q.error();
        if (*q) return std::move(**q);
    }
    dstd::Vector<Series> joined;
    joined.reserve(keys.size() + values.size());
    // The SELECTION inputs over one index buffer (the columns of one frame
    // filter) are gathered together, the indices scanned once.
    dstd::Vector<const Series*> picked;
    dstd::Vector<Series> picked_rows;
    {
        dstd::Vector<const Series*> sel;
        auto add = [&](dstd::Span<const Series* const> in) {
            for (const Series* c : in)
                if (gathers_with_base(c) &&
                    std::find(sel.begin(), sel.end(), c) == sel.end())
                    sel.push_back(c);
        };
        add(keys);
        add(values);
        dstd::Vector<bool> done(sel.size(), false);
        for (std::size_t i = 0; i < sel.size(); ++i) {
            if (done[i]) continue;
            const dftu_series& h = *sel[i]->handle();
            dstd::Vector<const Series*> group;
            dstd::Vector<Series> bases;
            for (std::size_t j = i; j < sel.size(); ++j) {
                const dftu_series& o = *sel[j]->handle();
                if (done[j] || o.data.data() != h.data.data() ||
                    o.length != h.length)
                    continue;
                done[j] = true;
                group.push_back(sel[j]);
                bases.emplace_back(dftu_series_share(o.child().get()));
            }
            if (group.size() < 2) continue;
            dstd::Vector<Series> rows = take_all(
                bases, reinterpret_cast<const std::int64_t*>(h.data.data()),
                h.length);
            for (std::size_t g = 0; g < group.size(); ++g) {
                picked.push_back(group[g]);
                picked_rows.push_back(std::move(rows[g]));
            }
        }
    }
    auto flat = [&](dstd::Span<const Series* const> in)
        -> dstd::Result<dstd::Vector<const Series*>> {
        dstd::Vector<const Series*> out;
        out.reserve(in.size());
        for (const Series* c : in) {
            const auto at = std::find(picked.begin(), picked.end(), c);
            if (at != picked.end()) {
                out.push_back(&picked_rows[static_cast<std::size_t>(
                    at - picked.begin())]);
                continue;
            }
            // A chunked column stays in its chunks: the drivers fold it a
            // window at a time. Any other view is gathered once here, in
            // place of once per driver below: the accumulator reads FLAT
            // columns.
            if (c && c->encoding() != Encoding::Chunked && !in_place_keep(*c)) {
                joined.push_back(flat_or_ref(*c, false));
                c = &joined.back();
            }
            out.push_back(c);
        }
        return out;
    };
    const dstd::Result<dstd::Vector<const Series*>> keys_flat = flat(keys);
    if (!keys_flat) return keys_flat.error();
    const dstd::Result<dstd::Vector<const Series*>> values_flat = flat(values);
    if (!values_flat) return values_flat.error();
    const dstd::Vector<const Series*>& flat_keys = *keys_flat;
    const dstd::Vector<const Series*>& flat_values = *values_flat;
    const bool none_computed = no_roots;
    // The drivers that fold row by row, fastest first.
    auto fold = [&](dstd::Vector<AggSpec> todo) -> dstd::Result<DataFrame> {
        if (none_computed) {
            dstd::Result<dstd::Optional<DataFrame>> q =
                group_agg_by_ids(flat_keys, flat_values, todo, key_names);
            if (!q) return q.error();
            if (*q) return std::move(**q);
            // The lanes add a float sum out of row order (row_order_sums);
            // they take only frames past AGG_GRAIN rows.
            if (!row_order_sums(todo, flat_values, NO_COMPUTED)) {
                dstd::Result<dstd::Optional<DataFrame>> l =
                    group_agg_lanes_by_ids(flat_keys, flat_values, todo,
                                           key_names);
                if (!l) return l.error();
                if (*l) return std::move(**l);
            }
        }
        dstd::Result<dstd::Optional<DataFrame>> batched = group_agg_in_batches(
            flat_keys, flat_values, todo, key_names, computed);
        if (!batched) return batched.error();
        if (*batched) return std::move(**batched);
        return group_agg_whole(flat_keys, flat_values, std::move(todo),
                               key_names, 0, computed);
    };
    if (flat_keys.empty() && none_computed && !flat_values.empty() &&
        flat_values.front() != nullptr && flat_values.front()->length() > 0) {
        DataFrame whole =
            keyless_agg(flat_values, specs, flat_values.front()->length());
        dstd::Vector<AggSpec> rest;
        for (std::size_t i = 0; i < specs.size(); ++i)
            if (!whole.columns[i].valid()) rest.push_back(specs[i]);
        if (rest.empty()) return whole;
        if (rest.size() < specs.size()) {
            // The fold answers only the specs the kernels could not.
            dstd::Result<DataFrame> folded = fold(std::move(rest));
            if (!folded) return folded.error();
            std::size_t next = 0;
            for (Series& c : whole.columns)
                if (!c.valid()) c = std::move(folded->columns[next++]);
            return whole;
        }
    }
    return fold(std::move(specs));
}

// The by-id and lane folds key a narrow number by its 64-bit form too. Each
// key column keeps its input type, as polars does and the plan schema says.
dstd::Result<DataFrame> keep_key_types(dstd::Span<const Series* const> keys,
                                       dstd::Result<DataFrame> out) {
    if (!out) return out;
    dstd::Vector<TypeId> types;
    for (const Series* k : keys)
        types.push_back(k == nullptr ? TypeId::Unknown : k->type());
    narrow_group_keys(types, *out);
    return out;
}

}  // namespace

dstd::Result<DataFrame> group_agg(dstd::Span<const Series* const> keys,
                                  dstd::Span<const Series* const> values,
                                  dstd::Vector<AggSpec> specs,
                                  dstd::Span<const dstd::String> key_names) {
    return keep_key_types(keys, group_agg_impl(keys, values, std::move(specs),
                                               key_names, nullptr));
}

dstd::Result<DataFrame> group_agg_computed(
    dstd::Span<const Series* const> keys,
    dstd::Span<const Series* const> values, dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::String> key_names, const AggComputed& computed) {
    return keep_key_types(keys, group_agg_impl(keys, values, std::move(specs),
                                               key_names, &computed));
}

dstd::Result<DataFrame> group_agg(const Series& key,
                                  dstd::Span<const Series* const> values,
                                  dstd::Vector<AggSpec> specs,
                                  dstd::StringView key_name) {
    const Series* const key_ptr = &key;
    const dstd::String name(key_name);
    return group_agg(dstd::Span<const Series* const>(&key_ptr, 1), values,
                     std::move(specs),
                     dstd::Span<const dstd::String>(&name, 1));
}

dstd::Optional<GroupDistinct> group_distinct_counts(
    dstd::Span<const Series> keys, const Series& value) {
    const std::int64_t n = value.length();
    if (keys.empty() || n > std::numeric_limits<std::int32_t>::max())
        return dstd::nullopt;
    const TypeId vt = value.type();
    if (value_domain(vt) == ValueDomain::None || vt == TypeId::Float16 ||
        vt == TypeId::Float32 || vt == TypeId::Float64)
        return dstd::nullopt;
    // Every key is checked here: the numbering stops at a key that already
    // tells every row apart and would not read the rest.
    dstd::Vector<const dftu_series*> handles;
    for (const Series& k : keys) {
        if (k.length() != n || value_domain(k.type()) == ValueDomain::None ||
            !by_ids_key(k))
            return dstd::nullopt;
        handles.push_back(k.handle());
    }
    IdVector gid;
    std::size_t groups = 0;
    dstd::Vector<std::int64_t> first;
    if (!key_group_ids(handles, n, gid, groups, &first, false))
        return dstd::nullopt;
    if (first.empty() && n > 0) first = first_rows_of_ids(gid, groups);
    const dftu_series* vh = value.handle();
    IdVector vid;
    std::size_t width = 0;
    if (!key_group_ids(dstd::Span<const dftu_series* const>(&vh, 1), n, vid,
                       width, nullptr, false))
        return dstd::nullopt;
    // Every null row has the id of the first one.
    std::int32_t null_id = -1;
    if (cell_null_count(*vh) > 0) {
        std::int64_t r = 0;
        // A flat column skips whole bytes of present rows.
        if (vh->encoding == Encoding::Flat && vh->validity.block()) {
            const std::uint8_t* m = vh->validity.data();
            while (r + 8 <= n && m[r >> 3] == 0xFF) r += 8;
        }
        for (; r < n; ++r)
            if (cell_is_null(vh, r)) {
                null_id = vid[static_cast<std::size_t>(r)];
                break;
            }
    }
    dstd::Vector<std::int64_t> counts(groups, 0);
    const std::size_t words = (width + 63) / 64;
    if (groups * words <= static_cast<std::size_t>(n) / 8 + 1024) {
        // One bit per (group, value): read first and set once, so a hot word
        // is mostly read and not written by every thread.
        dstd::Vector<std::uint64_t> bits(groups * words, 0);
        parallel_for(
            n, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
                for (std::int64_t r = b; r < e; ++r) {
                    const std::int32_t v = vid[static_cast<std::size_t>(r)];
                    if (v == null_id) continue;
                    std::uint64_t* w =
                        &bits[static_cast<std::size_t>(
                                  gid[static_cast<std::size_t>(r)]) *
                                  words +
                              static_cast<std::size_t>(v >> 6)];
                    const std::uint64_t bit = std::uint64_t{1} << (v & 63);
                    if (!(__atomic_load_n(w, __ATOMIC_RELAXED) & bit))
                        __atomic_fetch_or(w, bit, __ATOMIC_RELAXED);
                }
            });
        parallel_for(static_cast<std::int64_t>(groups), 64,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t g = b; g < e; ++g) {
                             std::int64_t c = 0;
                             const std::uint64_t* w =
                                 &bits[static_cast<std::size_t>(g) * words];
                             for (std::size_t i = 0; i < words; ++i)
                                 c += std::popcount(w[i]);
                             counts[static_cast<std::size_t>(g)] = c;
                         }
                     });
    } else {
        // Many (group, value) pairs: number the pairs of the two id columns,
        // then each pair of a present value adds one to its group.
        IdVector pid(gid.begin(), gid.end());
        dstd::Vector<std::int64_t> pfirst(first.begin(), first.end());
        combine_value_ids(pid, vid, pfirst, false);
        parallel_for(static_cast<std::int64_t>(pfirst.size()),
                     std::int64_t{1} << 16,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t p = b; p < e; ++p) {
                             const auto r = static_cast<std::size_t>(
                                 pfirst[static_cast<std::size_t>(p)]);
                             if (vid[r] == null_id) continue;
                             __atomic_fetch_add(
                                 &counts[static_cast<std::size_t>(gid[r])], 1,
                                 __ATOMIC_RELAXED);
                         }
                     });
    }
    const auto ng = static_cast<std::int64_t>(first.size());
    GroupDistinct out;
    // Each key keeps its input type, as the other group folds give it.
    DataFrame narrowed;
    dstd::Vector<TypeId> types;
    for (const Series& k : keys) {
        narrowed.columns.push_back(group_key_column(k.take(first)));
        types.push_back(k.type());
    }
    narrow_group_keys(types, narrowed);
    for (Series& k : narrowed.columns) out.keys.push_back(std::move(k));
    out.count = Series{dftu_int64_column(ng, [&](std::int64_t j) {
        return counts[static_cast<std::size_t>(
            gid[static_cast<std::size_t>(first[static_cast<std::size_t>(j)])])];
    })};
    return out;
}

}  // namespace dftracer::utils::dataframe
