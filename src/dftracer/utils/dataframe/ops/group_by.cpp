// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/group_sample.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/key_view.h>
#include <dftracer/utils/dataframe/join.h>  // gathered_bytes
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <limits>
#include <numeric>
#include <utility>

namespace dftracer::utils::dataframe::ops {

using namespace lazy_internal;
using memory::detail::PoolAccess;

namespace {

// A fold asks for this much at least when it has more rows than one: a text key
// can take more than its price says.
constexpr std::uint64_t MIN_FOLD_BYTES = std::uint64_t{16} << 10;

// A fold that takes no more, in a large budget, is not worth a cut.
constexpr std::uint64_t SMALL_FOLD_BYTES = std::uint64_t{1} << 20;

// A partial of fewer rows is mostly what a state has beside its groups.
constexpr std::int64_t MIN_PARTIAL_ROWS = 1024;
// A merge of one group takes the time of a fold of about 16 rows, and threads
// that wait for it make that more.
constexpr std::int64_t PARTIAL_ROWS_PER_GROUP = 48;

// Rows in hand that are no more than this fold straight into the state: the
// partials of a few small morsels and their merge cost more than the fold.
constexpr std::int64_t SMALL_BATCH_ROWS = 8192;

// The first fold takes this many rows when the worst that the rows in hand can
// become does not fit.
constexpr std::int64_t FIRST_ROWS = 8192;
// The price of a step reads at most this many times the rows of the last one,
// so that small steps do not read a long queue again and again.
constexpr std::int64_t LOOK_GROWTH = 8;
// Until then a morsel is taken to become this many times its bytes.
constexpr std::uint64_t FIRST_GUESS = 3;

// The rows of a first sample of a morsel, and of a batch that are looked up in
// the groups so far: with none new of them, about one row in 40 can be.
constexpr std::size_t FIRST_SAMPLE = 128;
// A last sample has this many rows for each root of the groups. About 500 pairs
// of them then share a group. With half of that, a guess beside busy keys is
// often too low by more than CLEARLY_MORE.
constexpr double LAST_SAMPLE = 32.0;
constexpr std::size_t SAMPLE_GROWTH = 4;

constexpr double SUM_LIMIT = std::numeric_limits<double>::max();

std::atomic<std::uint64_t> g_group_columns_runs{0};

// Whether something else, such as the frame that a plan reads, holds the values
// below `h` too.
bool is_shared(const dftu_series& h) {
    if (h.child() && h.child().use_count() > 1) return true;
    const dftu_series& below = h.child() ? *h.child() : h;
    return (below.data.block() && below.data.block().use_count() > 1) ||
           (below.blobs && below.blobs.use_count() > 1);
}

// What rows [first, first + rows) of `c` take made flat, with the index of the
// gather.
std::size_t flat_rows_bytes(const Series& c, std::int64_t first,
                            std::int64_t rows) {
    return dstd::bits::add_sat(
        is_nested(c.type()) ? spill::nested_gather_bytes(c, first, rows)
                            : spill::range_gather_bytes(c, first, rows),
        static_cast<std::size_t>(rows) * sizeof(std::int64_t));
}

// The keys of `m`, or nothing when the rows of one have no hash, which the fold
// reports.
dstd::Optional<dstd::Vector<const Series*>> hashed_keys(
    const Morsel& m, dstd::Span<const int> keys) {
    dstd::Vector<const Series*> out;
    out.reserve(keys.size());
    for (const int k : keys) {
        const Series& c = m.columns[static_cast<std::size_t>(k)];
        if (!is_orderable_type(c.type()) || c.length() != m.rows)
            return dstd::nullopt;
        out.push_back(&c);
    }
    return out;
}

struct PartBytes {
    std::size_t bytes = 0;
    bool is_copy = false;
};

// What part_of() takes for one column.
PartBytes part_bytes(const Series& c, std::int64_t first, std::int64_t rows) {
    if (rows == c.length()) return {};
    bool has_slice = true;
    const std::size_t bytes =
        slice_repack_bytes(*c.handle(), first, rows, has_slice);
    if (has_slice) return {bytes, false};
    return {flat_rows_bytes(c, first, rows), true};
}

// The rows [first, first + rows) of `c`, invalid when it has no slice. That
// takes no more than new null maps and offsets.
dstd::Result<Series> slice_of(const Series& c, std::int64_t first,
                              std::int64_t rows) {
    if (rows == c.length()) return c.share();
    const memory::detail::GrantedScope granted;
    return named("group_by", try_slice(*c.handle(), first, rows));
}

// The rows [first, first + rows) of `columns`. A column with no slice gives a
// copy, for which the caller asked before.
dstd::Result<dstd::Vector<Series>> part_of(dstd::Span<const Series> columns,
                                           std::int64_t first,
                                           std::int64_t rows) {
    const memory::detail::GrantedScope granted;
    dstd::Vector<Series> out;
    out.reserve(columns.size());
    Scratch<std::int64_t> index;
    for (const Series& c : columns) {
        DFTRACER_UTILS_TRY(Series part, slice_of(c, first, rows));
        if (!part.valid()) {
            const auto n = static_cast<std::size_t>(rows);
            if (index.size() == 0) {
                DFTRACER_UTILS_TRY(
                    index,
                    named("group_by", Scratch<std::int64_t>::try_make(n)));
                std::iota(index.data(), index.data() + n, first);
            }
            DFTRACER_UTILS_TRY(
                part, named("group_by", try_take(*c.handle(),
                                                 dstd::Span<const std::int64_t>(
                                                     index.data(), n))));
        }
        out.push_back(std::move(part));
    }
    return out;
}

// Whether a cut of `m` after its first `rows` rows copies no value.
bool can_cut(const Morsel& m, std::int64_t rows) {
    return std::none_of(m.columns.begin(), m.columns.end(),
                        [&](const Series& c) {
                            return part_bytes(c, 0, rows).is_copy ||
                                   part_bytes(c, rows, m.rows - rows).is_copy;
                        });
}

// The row of the sample that is `pick` of 2^32 into `m`.
std::int64_t row_at(const Morsel& m, std::uint32_t pick) {
    return static_cast<std::int64_t>(
        (pick * static_cast<std::uint64_t>(m.rows)) >> 32);
}

std::uint32_t share_of_pick(std::size_t i) {
    return static_cast<std::uint32_t>(dstd::hash::splitmix64(i) >> 32);
}

// What sample_morsel() takes for `picks` rows, or nothing when a key has no
// hash.
dstd::Optional<std::size_t> sample_bytes(const Morsel& m,
                                         dstd::Span<const int> keys,
                                         std::size_t picks) {
    const auto columns = hashed_keys(m, keys);
    if (!columns) return dstd::nullopt;
    std::size_t bytes = picks * (SAMPLE_ROW_BYTES + sizeof(std::int64_t));
    if (std::all_of(columns->begin(), columns->end(),
                    [](const Series* c) { return reads_in_place(*c); }))
        return bytes;
    // A gather of a dictionary has codes and an index too.
    bytes += picks * columns->size() * 2 * sizeof(std::int64_t);
    std::int64_t rows[FIRST_SAMPLE];
    for (std::size_t first = 0; first < picks; first += FIRST_SAMPLE) {
        const std::size_t n = std::min(FIRST_SAMPLE, picks - first);
        for (std::size_t i = 0; i < n; ++i)
            rows[i] = row_at(m, share_of_pick(first + i));
        for (const Series* c : *columns)
            bytes = dstd::bits::add_sat(
                bytes, gathered_bytes(dstd::Span<const Series>(c, 1),
                                      dstd::Span<const std::int64_t>(rows, n)));
    }
    return bytes;
}

// The groups of the rows of `m` at the shares `at` of it, which ascend. Nothing
// when a key cannot be read or memory is refused.
dstd::Optional<GroupSample> sample_morsel(const Morsel& m,
                                          dstd::Span<const int> keys,
                                          dstd::Span<const std::uint32_t> at) {
    const auto columns = hashed_keys(m, keys);
    if (!columns) return dstd::nullopt;
    auto rows = Scratch<std::int64_t>::try_make(at.size());
    if (!rows) return dstd::nullopt;
    std::transform(at.begin(), at.end(), rows->data(),
                   [&](std::uint32_t pick) { return row_at(m, pick); });
    auto sample = sample_groups(
        *columns, dstd::Span<const std::int64_t>(rows->data(), at.size()));
    if (!sample) return dstd::nullopt;
    return *sample;
}

// The cells of a key where they are, also those of a dictionary or a selection.
class KeyCells {
   public:
    static bool can_read(const Series& c) {
        const dftu_series& h = *c.handle();
        return reads_in_place(c) ||
               (has_base(h) && (h.child()->encoding == Encoding::Flat ||
                                h.child()->encoding == Encoding::View));
    }
    explicit KeyCells(const Series& c)
        : values_(has_base(*c.handle()) ? *c.handle()->child() : *c.handle()) {
        if (has_base(*c.handle())) rows_.emplace(*c.handle());
    }
    // As AggState::key_hash() takes it.
    std::size_t hash(std::int64_t row) const {
        if (rows_) row = (*rows_)(row);
        return static_cast<std::size_t>(row < 0 || values_.is_null(row)
                                            ? dstd::hash::GOLDEN_RATIO
                                            : values_.hash(row));
    }

   private:
    static bool has_base(const dftu_series& h) {
        return (h.encoding == Encoding::Dictionary ||
                h.encoding == Encoding::Selection) &&
               h.child();
    }
    KeyView values_;
    dstd::Optional<BaseRows> rows_;
};

// The most of the rows of `batch` that are likely to have a group that `known`
// lacks, as a share of them when each morsel is as long as the longest.
double most_new(dstd::Span<const Morsel> batch, dstd::Span<const int> keys,
                const AggState& known) {
    const memory::detail::GrantedScope granted;
    const std::size_t each = FIRST_SAMPLE / batch.size() + 1;
    dstd::Vector<KeyCells> cells;
    cells.reserve(keys.size());
    std::uint64_t pick = 0;
    double fresh = 0.0;
    for (const Morsel& m : batch) {
        cells.clear();
        const auto columns = hashed_keys(m, keys);
        if (!columns) return 1.0;
        for (const Series* c : *columns) {
            if (!KeyCells::can_read(*c)) return 1.0;
            cells.emplace_back(*c);
        }
        for (std::size_t i = 0; i < each; ++i) {
            const auto row = static_cast<std::int64_t>(
                ((dstd::hash::splitmix64(pick++) >> 32) *
                 static_cast<std::uint64_t>(m.rows)) >>
                32);
            // One that differs from AggState::key_hash() is only new.
            std::size_t hash = 0;
            for (const KeyCells& key : cells)
                dstd::hash_combine(hash, key.hash(row));
            fresh += known.key_buckets.contains(hash) ? 0.0 : 1.0;
        }
    }
    return std::min(
        (fresh + 2.0 * std::sqrt(fresh) + 3.0) / static_cast<double>(pick),
        1.0);
}

#if DFTRACER_UTILS_TEST_PROBES
bool is_chosen(std::int64_t at, std::uint64_t fold) {
    return at == GroupByProbe::EVERY || at == static_cast<std::int64_t>(fold);
}
#endif

}  // namespace

std::uint64_t rows_bytes(const Morsel& m) {
    std::uint64_t total = 0;
    for (const Series& c : m.columns) {
        std::uint64_t bytes =
            spill::columns_bytes(dstd::Span<const Series>(&c, 1));
        if (c.encoding() != Encoding::Flat && is_shared(*c.handle()))
            bytes = std::min<std::uint64_t>(bytes, spill::flat_bytes(c));
        total = dstd::bits::add_sat(total, bytes);
    }
    return total;
}

std::uint64_t group_columns_runs() {
    return g_group_columns_runs.load(std::memory_order_relaxed);
}

#if DFTRACER_UTILS_TEST_PROBES
GroupByProbe& group_by_probe() {
    static GroupByProbe probe;
    return probe;
}
#endif

void GroupMemory::add(GroupByOp& op) {
    ops_.push_back(&op);
    std::uint64_t least = 0;
    for (const GroupByOp* each : ops_) least += each->least_budget();
    loop_.raise_budget(least);
}

void GroupMemory::remove(const GroupByOp& op) {
    std::erase(ops_, &op);
    hold();
}

Holder::Room GroupMemory::held() const noexcept {
    Holder::Room now;
    // No write makes the rows in hand fewer. When they alone fill the bound,
    // the states still get their share of it, or each fold writes a few groups.
    std::uint64_t rows = kept_;
    for (const GroupByOp* op : ops_) {
        rows += op->row_bytes();
        now.resident += op->held_bytes();
        if (op->can_write()) now.spillable += op->held_bytes();
        if (pays_writes()) now.work = std::max(now.work, op->write_work());
    }
    now.resident += std::min(rows, bound() / share::SPILL_STATE);
    return now;
}

bool GroupMemory::is_settled() const noexcept {
    return !ops_.empty() &&
           std::all_of(ops_.begin(), ops_.end(),
                       [](const auto* op) { return op->is_leaving(); });
}

std::uint64_t GroupMemory::write_room(const GroupByOp& op) const noexcept {
    std::uint64_t others = 0;
    for (const GroupByOp* other : ops_)
        if (other != &op) others = std::max(others, other->write_work());
    return dstd::bits::sub_sat<std::uint64_t>(loop_.kept_work(), others);
}

GroupByOp* GroupMemory::largest_on_offer() const noexcept {
    GroupByOp* largest = nullptr;
    for (GroupByOp* op : ops_)
        if (op->can_write() &&
            (!largest || op->held_bytes() > largest->held_bytes()))
            largest = op;
    return largest;
}

std::uint64_t GroupMemory::next_spill() const noexcept {
    const GroupByOp* const largest = largest_on_offer();
    return largest ? largest->held_bytes() : 0;
}

dstd::Result<void> GroupMemory::spill() {
    const auto wrote = largest_on_offer()->spill();
    if (!wrote.has_value()) return wrote.error();
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().spills.fetch_add(*wrote ? 1 : 0);
#endif
    return {};
}

bool GroupMemory::has_room(std::uint64_t rows, std::uint64_t partials,
                           std::uint64_t next) noexcept {
    using dstd::bits::add_sat;
    const std::uint64_t held =
        dstd::bits::sub_sat<std::uint64_t>(bytes(), loop_.given());
    if (loop_.has_request() ||
        add_sat(add_sat(held, rows), add_sat(partials, next)) > bound())
        return false;
    // The source asks for the room of the next morsel, up to twice its bytes.
    return PoolAccess::free_room(memory::detail::AdmitMode::PastBudget) / 2 >=
           next;
}

StepLoop::Ask GroupMemory::ask_for(const GroupWork& work) {
    StepLoop::Ask ask{work.least, work.want, work.what};
#if DFTRACER_UTILS_TEST_PROBES
    GroupByProbe& probe = group_by_probe();
    if (work.kind == GroupWork::Kind::Output) {
        if (probe.refused_outputs <= 0) {
            if (const std::uint64_t most = probe.output_room; most != 0)
                ask.want =
                    std::min(ask.want, dstd::bits::add_sat(ask.least, most));
            return ask;
        }
        --probe.refused_outputs;
    } else if (work.kind == GroupWork::Kind::Merge) {
        if (probe.refused_merges <= 0) return ask;
        --probe.refused_merges;
    } else if (work.kind == GroupWork::Kind::Fold) {
        probe.most_asks = std::max(probe.most_asks.load(), ++asks_);
        if (!is_chosen(probe.refuse_at, folds_) || asks_ > probe.refusals)
            return ask;
    } else {
        return ask;
    }
    ask.refusal = probe.refusals == GroupByProbe::ALWAYS
                      ? StepLoop::Ask::Refusal::Always
                      : StepLoop::Ask::Refusal::Once;
#endif
    return ask;
}

#if DFTRACER_UTILS_TEST_PROBES
bool GroupMemory::ends_fold_with_spill() {
    asks_ = 0;
    return is_chosen(group_by_probe().spill_at, folds_++);
}
#endif

GroupByOp::GroupByOp(Bound, GroupBySpec spec, std::uint64_t budget,
                     dstd::SharedPtr<GroupMemory> memory)
    : in_(std::move(spec)),
      budget_(within_hard_cap(budget)),
      memory_(memory ? std::move(memory)
                     : dstd::make_shared<GroupMemory>(budget, false)) {}

dstd::Result<dstd::UniquePtr<GroupByOp>> GroupByOp::bind(
    GroupBySpec spec, std::uint64_t budget,
    dstd::SharedPtr<GroupMemory> memory) {
    auto op = dstd::make_unique<GroupByOp>(Bound{}, std::move(spec), budget,
                                           std::move(memory));
    const dstd::Vector<dstd::String>& sch = op->in_.columns;
    auto index_in = [&](dstd::StringView n) {
        return require_col(sch, n, "group_by");
    };
    op->key_idx_.reserve(op->in_.keys.size());
    for (const dstd::String& k : op->in_.keys) {
        auto at = index_in(k);
        if (!at) return at.error();
        op->key_idx_.push_back(*at);
    }
    dstd::HashMap<dstd::String, std::int32_t> dedup;
    dstd::Optional<dstd::Error> resolve_error;
    auto resolve = [&](dstd::StringView name, bool raw) -> std::int32_t {
        dstd::String key = agg_value_key(name, raw);
        auto it = dedup.find(key);
        if (it != dedup.end()) return it->second;
        const std::int32_t idx =
            static_cast<std::int32_t>(op->value_idx_.size());
        auto at = index_in(name);
        if (!at) {
            if (!resolve_error) resolve_error = at.error();
            return 0;
        }
        op->value_idx_.push_back(*at);
        dedup.emplace(std::move(key), idx);
        return idx;
    };
    op->specs_.reserve(op->in_.aggs.size());
    for (const GroupAgg& a : op->in_.aggs)
        op->specs_.push_back(*lower_group_agg(a, resolve));
    if (resolve_error) return *resolve_error;

    // Dyn columns are the prefix-tagged plan columns, and the
    // prefix-tagged fields of the rest column.
    const dstd::String& prefix = op->in_.dyn_prefix;
    if (!op->in_.dyn.empty() && !prefix.empty()) {
        for (std::size_t i = 0; i < sch.size(); ++i)
            if (sch[i].rfind(prefix, 0) == 0)
                op->dyn_columns_.emplace_back(static_cast<int>(i),
                                              sch[i].substr(prefix.size()));
        op->rest_dyn_ = has_rest(sch);
    }
    if (auto opened = op->open(); !opened) return opened.error();
    for (const AggDynSpec& d : op->in_.dyn) {
        if (d.op == AggOp::Sum || d.op == AggOp::Mean) op->dyn_sums_ = true;
        if (d.op != AggOp::Pct) op->blob_growth_ = DYN_GROWTH;
    }
    return op;
}

dstd::Result<dstd::UniquePtr<GroupByOp>> GroupByOp::bind(
    dstd::Span<const dstd::String> keys, std::size_t values,
    dstd::Vector<AggSpec> specs, std::uint64_t budget,
    dstd::SharedPtr<GroupMemory> memory) {
    GroupBySpec spec;
    spec.keys.assign(keys.begin(), keys.end());
    auto op = dstd::make_unique<GroupByOp>(Bound{}, std::move(spec), budget,
                                           std::move(memory));
    op->key_idx_.resize(keys.size());
    std::iota(op->key_idx_.begin(), op->key_idx_.end(), 0);
    op->value_idx_.resize(values);
    std::iota(op->value_idx_.begin(), op->value_idx_.end(),
              static_cast<int>(keys.size()));
    op->specs_ = std::move(specs);
    if (auto opened = op->open(); !opened) return opened.error();
    return op;
}

dstd::Result<void> GroupByOp::open() {
    states_ = memory::detail::current_pool().child("group_by.state",
                                                   memory::PoolKind::Results);
    if (!states_)
        return dstd::Unexpected(
            dstd::Error::from_format<"group by: no memory pool is free">(
                dstd::Condition::OutOfMemory));
    sum_cols_ = agg_float_sum_columns(specs_);
    shape_ = agg_new(specs_, in_.dyn);
    spec_bytes_ = agg_spec_bytes(specs_);
    blob_growth_ = in_.dyn.empty() ? DESERIALIZE_GROWTH : DYN_SKETCH_GROWTH;
    serial_ = agg_specs_serial(specs_);
    memory_->add(*this);
    for (const AggSpec& sp : specs_) {
        if (sp.op != AggOp::Udaf) continue;
        const auto add = [&](std::int32_t v) {
            if (v >= 0)
                udaf_idx_.push_back(value_idx_[static_cast<std::size_t>(v)]);
        };
        add(sp.value_col);
        for (const std::int32_t v : sp.args) add(v);
    }
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().runs.fetch_add(1);
#endif
    return {};
}

AggStatePtr GroupByOp::new_state() const {
    const StateScope in_states(*states_);
    return agg_new_like(*shape_);
}

std::size_t GroupByOp::state_bytes() const { return StateBytes::in(*states_); }

std::uint64_t GroupByOp::sort_held_bytes() const {
    return pass_.sort ? pass_.sort->held_bytes() : 0;
}

void GroupByOp::read_states(std::uint64_t gain) {
    with_states([&](StateBytes::States live) {
#if DFTRACER_UTILS_TEST_PROBES
        for (const AggStatePtr& st : live)
            if (st) agg_check_kept(*st);
#endif
        bytes_.read(*states_, live, cut_at(piece_limit(), state_bytes()), gain);
        return true;
    });
#if DFTRACER_UTILS_TEST_PROBES
    GroupByProbe& probe = group_by_probe();
    if (partials_.empty())
        probe.most_held = std::max(probe.most_held.load(), bytes_.held);
#endif
}

void GroupByOp::drop_base() {
    base_.reset();
    given_ = 0;
    bytes_ = {};
    if (!partials_.empty()) read_states();
    memory_->hold();
}

// Whether the fold reads text held by reference in column `at`. A UDAF takes
// flat columns, and a copy that it makes under a hard cap asks for room while
// the fold holds its own.
bool GroupByOp::reads_by_ref(int at) const {
    return memory::explicit_hard_cap() == 0 ||
           std::find(udaf_idx_.begin(), udaf_idx_.end(), at) == udaf_idx_.end();
}

bool GroupByOp::reads_as_is(int at, const Series& c) const {
    return reads_by_ref(at) ? in_place_keep(c) : c.encoding() == Encoding::Flat;
}

template <class F>
void GroupByOp::each_input(F&& fn) const {
    for (const int i : key_idx_) fn(i);
    for (const int i : value_idx_) fn(i);
    for (const auto& column : dyn_columns_) fn(column.first);
}

std::size_t GroupByOp::flat_need(const Morsel& m) const {
    std::size_t bytes = 0;
    each_input([&](int i) {
        const Series& c = m.columns[static_cast<std::size_t>(i)];
        if (c.length() != m.rows || reads_as_is(i, c)) return;
        bytes = dstd::bits::add_sat(bytes, is_nested(c.type())
                                               ? flat_rows_bytes(c, 0, m.rows)
                                               : spill::flat_bytes(c));
    });
    return bytes;
}

dstd::Result<void> GroupByOp::make_flat(Morsel& m) const {
    dstd::Result<void> made;
    each_input([&](int i) {
        Series& c = m.columns[static_cast<std::size_t>(i)];
        if (!made || reads_as_is(i, c)) return;
        auto flat = flat_or_ref(c, reads_by_ref(i));
        if (flat)
            c = std::move(*flat);
        else
            made = flat.error();
    });
    return made;
}

// The columns of a morsel at `at`, in order.
dstd::Vector<const Series*> GroupByOp::pick(const Morsel& m,
                                            dstd::Span<const int> at) const {
    dstd::Vector<const Series*> out;
    out.reserve(at.size());
    for (int i : at) out.push_back(&m.columns[static_cast<std::size_t>(i)]);
    return out;
}

// The dyn inputs of a morsel; `rest` holds the fields read out of its
// rest column and must outlive them.
dstd::Vector<AggDynInput> GroupByOp::dyn_inputs(const Morsel& m,
                                                DataFrame& rest) const {
    dstd::Vector<AggDynInput> dyn;
    if (rest_dyn_) rest = or_end([&] { return rest_fields(m.columns.back()); });
    dyn.reserve(dyn_columns_.size() + rest.columns.size());
    for (const auto& [ci, name] : dyn_columns_)
        dyn.push_back({name, &m.columns[static_cast<std::size_t>(ci)]});
    for (std::size_t i = 0; i < rest.columns.size(); ++i)
        if (rest.names[i].view().rfind(in_.dyn_prefix, 0) == 0)
            dyn.push_back({rest.names[i].view().substr(in_.dyn_prefix.size()),
                           &rest.columns[i]});
    return dyn;
}

// The names and types of dyn_inputs(), with no copy of a rest column.
dstd::Vector<dstd::Pair<dstd::StringView, TypeId>> GroupByOp::dyn_types(
    const Morsel& m) const {
    dstd::Vector<dstd::Pair<dstd::StringView, TypeId>> out;
    for (const auto& [ci, name] : dyn_columns_)
        out.emplace_back(name, m.columns[static_cast<std::size_t>(ci)].type());
    if (!rest_dyn_ || m.columns.empty()) return out;
    const dftu_series& rest = *type_source(m.columns.back().handle());
    for (std::size_t f = 0; f < rest.num_fields(); ++f) {
        const dstd::StringView name = rest.nested[f].name;
        if (name.starts_with(in_.dyn_prefix))
            out.emplace_back(name.substr(in_.dyn_prefix.size()),
                             rest.nested[f].series->type);
    }
    return out;
}

// Each row can open a group. Integer keys have as many places as there are
// steps between them, and some have a group in the base.
GroupByOp::RowGroups GroupByOp::most_groups(const Morsel& m,
                                            std::int64_t first) const {
    // A price that is far below the budget is not worth a look at the keys.
    const auto is_small = [&] {
        return !has_cap(budget_) ||
               static_cast<std::uint64_t>(m.rows) * cells_of_group(false) <
                   budget_ / 1024;
    };
    if (m.rows == 0 || key_idx_.size() != 1 ||
        (in_.range.step == 0 && is_small()))
        return {m.rows, m.rows};
    const Series& key = m.columns[static_cast<std::size_t>(key_idx_.front())];
    // A flat copy that memory refuses is an empty column.
    if (key.encoding() != Encoding::Flat || key.length() < m.rows ||
        (in_.range.step == 0 && key.type() != TypeId::Int64))
        return {m.rows, m.rows};
    const auto keys = key.values<std::int64_t>().subspan(
        static_cast<std::size_t>(key.length() == m.rows ? 0 : first),
        static_cast<std::size_t>(m.rows));
    const auto step =
        static_cast<std::uint64_t>(std::max<std::int64_t>(in_.range.step, 1));
    // Not minmax_element, which compilers do not vectorize.
    std::int64_t least = keys.front();
    std::int64_t most = least;
    for (const std::int64_t at : keys) {
        least = std::min(least, at);
        most = std::max(most, at);
    }
    const std::uint64_t places = dstd::bits::add_sat<std::uint64_t>(
        (static_cast<std::uint64_t>(most) - static_cast<std::uint64_t>(least)) /
            step,
        // A null is a group too.
        key.null_count() == 0 ? 1 : 2);
    std::uint64_t there = 0;
    const auto held =
        base_ ? static_cast<std::uint64_t>(agg_group_count(*base_)) : 0;
    // With more places than that, each row can still open a group.
    if (held != 0 && base_->key_domain.front() == FieldStatDomain::I64 &&
        places < held + static_cast<std::uint64_t>(m.rows)) {
        const dstd::Vector<std::int64_t>& has = base_->ikey_cols.front();
        there = static_cast<std::uint64_t>(std::count_if(
            has.begin(), has.end(),
            [&](std::int64_t at) { return least <= at && at <= most; }));
        const dstd::Vector<std::uint8_t>& nulls = base_->nkey_cols.front();
        there = dstd::bits::sub_sat<std::uint64_t>(
            there, static_cast<std::uint64_t>(std::count_if(
                       nulls.begin(), nulls.end(),
                       [](std::uint8_t null) { return null != 0; })));
    }
    const auto up_to_rows = [&](std::uint64_t groups) {
        return static_cast<std::int64_t>(
            std::min(groups, static_cast<std::uint64_t>(m.rows)));
    };
    return {up_to_rows(places),
            up_to_rows(dstd::bits::sub_sat<std::uint64_t>(places, there)),
            agg_direct_bytes(base_ ? *base_ : *shape_, least, most, m.rows)};
}

// The most that the groups which `m` opens take, and the values of its rows.
std::size_t GroupByOp::fold_need(const Morsel& m, const RowGroups& groups,
                                 std::int64_t first, bool has_cells) const {
    std::size_t dyn_names = dyn_columns_.size();
    std::size_t name_bytes = 0;
    for (const auto& [ci, name] : dyn_columns_) name_bytes += name.size();
    // A rest column's fields are read as flat columns, with a copy of their
    // names and the gather index of each field when the rest is not FLAT.
    std::size_t rest_bytes = 0;
    if (rest_dyn_ && !m.columns.empty()) {
        const Series& rest = m.columns.back();
        const std::int64_t fields = rest.num_children();
        dyn_names += static_cast<std::size_t>(fields);
        const dftu_series& in = *type_source(rest.handle());
        for (std::size_t f = 0; f < in.num_fields(); ++f)
            rest_bytes += in.nested[f].name.size();
        name_bytes += rest_bytes;
        if (rest.encoding() != Encoding::Flat && rest.length() == m.rows)
            rest_bytes = dstd::bits::add_sat(
                rest_bytes,
                dstd::bits::add_sat(spill::flat_bytes(rest),
                                    spill::child_index_bytes(rest)));
    }
    return dstd::bits::add_sat(
        spill::fold_bytes(*shape_, spec_bytes_, m.rows, groups.fresh,
                          pick(m, key_idx_), pick(m, value_idx_), dyn_names,
                          name_bytes, {first, m.rows}, has_cells),
        dstd::bits::add_sat(rest_bytes, groups.table));
}

std::size_t GroupByOp::fold_gain(const Morsel& m, std::int64_t first,
                                 bool of_all) const {
    const std::size_t names = dyn_name_count(m);
    const dstd::Vector<const Series*> keys = pick(m, key_idx_);
    const dstd::Vector<const Series*> values = pick(m, value_idx_);
    if (of_all)
        return spill::groups_gain_bytes(*shape_, m.rows, keys, values, names);
    return spill::group_gain_bytes(*shape_, m.rows, keys, values, names,
                                   {first, m.rows});
}

std::size_t GroupByOp::dyn_name_count(const Morsel& m) const {
    std::size_t names = dyn_columns_.size();
    if (rest_dyn_ && !m.columns.empty())
        names += static_cast<std::size_t>(m.columns.back().num_children());
    return names;
}

AggSketches GroupByOp::sketches_of(const Morsel& m, const RowGroups& groups,
                                   std::int64_t first) const {
    return spill::sketches_of(*shape_, pick(m, value_idx_),
                              static_cast<std::size_t>(groups.fresh),
                              static_cast<std::size_t>(groups.all),
                              dyn_name_count(m), {first, m.rows});
}

const AggSketches& GroupByOp::base_sketches() const {
    return agg_sketches(base_ ? *base_ : *shape_);
}

dstd::Pair<double, std::size_t> GroupByOp::float_sums(const Morsel& m) const {
    double growth = 0.0;
    std::size_t bytes = 0;
    const auto add = [&](const Series& c) {
        if (c.type() != TypeId::Float64) return;
        growth = std::max(growth, agg_float_sum_growth(c, m.rows));
        bytes = dstd::bits::add_sat(bytes, agg_wide_part_bytes(c));
    };
    for (const std::int32_t v : sum_cols_)
        add(m.columns[static_cast<std::size_t>(
            value_idx_[static_cast<std::size_t>(v)])]);
    if (!dyn_sums_) return {growth, bytes};
    for (const auto& [at, name] : dyn_columns_)
        add(m.columns[static_cast<std::size_t>(at)]);
    if (rest_dyn_ && !m.columns.empty()) {
        const Series& rest = m.columns.back();
        // A child of a rest that is not flat is a copy, so take the worst.
        if (rest.encoding() != Encoding::Flat)
            return {SUM_LIMIT,
                    dstd::bits::add_sat(bytes, spill::flat_bytes(rest))};
        for (std::int64_t f = 0; f < rest.num_children(); ++f)
            add(rest.child(f));
    }
    return {growth, bytes};
}

// The most that a fold of `m` takes in a state of its own, or beside one whose
// sums are at most `bound`, which it raises.
std::size_t GroupByOp::fresh_need(const Morsel& m, const RowGroups& groups,
                                  double& bound, AggSketches& rows,
                                  std::int64_t first, bool has_cells) const {
    const auto [growth, part_bytes] = float_sums(m);
    bound += growth;
    // Sums that can pass the largest double fold a morsel into a partial and
    // merge it. A morsel that can pass it alone folds into two more, one for
    // each part of its float columns.
    std::size_t folds = bound >= SUM_LIMIT ? 2 : 1;
    const bool has_parts = growth >= SUM_LIMIT;
    if (has_parts) folds += 2;
    RowGroups opened = groups;
    if (folds != 1) opened.fresh = groups.all;
    const AggSketches one = sketches_of(m, opened, first);
    rows.add(one);
    // Each fold but the last has sketches of its own.
    const std::size_t apart = folds == 1 ? 0 : agg_sketch_bytes({}, one);
    return dstd::bits::add_sat(
        dstd::bits::add_sat(
            dstd::bits::mul_sat(
                fold_need(m, opened, first, has_cells && folds == 1), folds),
            dstd::bits::mul_sat(apart, folds - 1)),
        has_parts ? part_bytes : 0);
}

std::size_t GroupByOp::need(dstd::Span<const Morsel> batch,
                            std::int64_t first) const {
    Added more;
    return need(batch, first, more);
}

std::size_t GroupByOp::need(dstd::Span<const Morsel> batch, std::int64_t first,
                            Added& more) const {
    std::size_t bytes = 0;
    dstd::Vector<RowGroups> groups;
    groups.reserve(batch.size());
    std::size_t rows = 0;
    bool has_lists = false;
    for (const Morsel& m : batch) {
        rows += static_cast<std::size_t>(m.rows);
        // A row of a list column can have many values.
        has_lists = has_lists || std::any_of(m.columns.begin(), m.columns.end(),
                                             [](const Series& c) {
                                                 return is_nested(c.type());
                                             });
        groups.push_back(most_groups(m, first));
        more.groups += static_cast<std::uint64_t>(groups.back().fresh);
    }
    if (base_) {
        dstd::Vector<AggBatch> all;
        all.reserve(batch.size());
        for (std::size_t b = 0; b < batch.size(); ++b) {
            const Morsel& m = batch[b];
            all.push_back(
                {pick(m, key_idx_), pick(m, value_idx_), dyn_types(m)});
        }
        const std::size_t values =
            has_lists ? std::numeric_limits<std::size_t>::max() : rows;
        const std::size_t rewrite = agg_rewrite_bytes(*base_, all);
        more.settles = rewrite != 0;
        bytes = dstd::bits::add_sat(
            agg_growth_bytes(*base_, agg_list_growth(*base_), bytes_.inner(),
                             bytes_.most_inner(), more.groups, rows, values),
            rewrite);
    } else {
        more.settles = true;
    }
    // The price of its growth has the cells of a base that keeps its form.
    const std::size_t had =
        base_ ? static_cast<std::size_t>(agg_group_count(*base_)) : 0;
    const bool has_cells = had != 0 && !more.settles;
    if (has_cells)
        bytes = dstd::bits::add_sat(
            bytes,
            agg_wrap_bytes(*base_, int_magnitude_,
                           dstd::bits::add_sat(
                               had, static_cast<std::size_t>(more.groups))));
    double bound = base_ ? base_->float_bound : 0.0;
    const bool was_wide = bound >= SUM_LIMIT;
    // The bins of a group open for the rows of all morsels together.
    AggSketches in_all;
    for (std::size_t b = 0; b < batch.size(); ++b)
        bytes = dstd::bits::add_sat(
            bytes,
            fresh_need(batch[b], groups[b], bound, in_all, first, has_cells));
    bytes =
        dstd::bits::add_sat(bytes, agg_sketch_bytes(base_sketches(), in_all));
    more.gain = dstd::bits::add_sat<std::uint64_t>(
        more.gain, agg_started_sketch_bytes(base_sketches(), in_all));
    // A light sum has no place for what is past the largest double.
    if (base_ && !was_wide && bound >= SUM_LIMIT) {
        more.settles = true;
        bytes = dstd::bits::add_sat(bytes, agg_settle_bytes(*base_));
    }
    return bytes;
}

dstd::Result<void> GroupByOp::fold(AggState& st, const Morsel& m,
                                   std::int64_t row_base) const {
    agg_set_row_base(st, row_base);
    const dstd::Vector<const Series*> keys = pick(m, key_idx_);
    const dstd::Vector<const Series*> values = pick(m, value_idx_);
    // A flat copy that memory refuses is an empty column.
    for (const dstd::Span<const Series* const> in :
         {dstd::Span<const Series* const>(keys),
          dstd::Span<const Series* const>(values)})
        for (const Series* c : in)
            if (!c->valid())
                return dstd::Unexpected(
                    dstd::Error::from_format<"group by: no memory for the flat "
                                             "copy of a column">(
                        dstd::Condition::OutOfMemory));
    DataFrame rest;
    dstd::Vector<AggDynInput> dyn;
    if (!in_.dyn.empty()) dyn = dyn_inputs(m, rest);
    // need() has the room of the parts.
    st.parts_asked = true;
    const StateScope in_states(*states_);
    return agg_accumulate_exact(st, keys, values, dyn, m.rows);
}

// Where most rows are groups of their own a merge is as much work as a fold,
// which pays only while the partials of a few whole morsels fit side by side.
bool GroupByOp::merges_pay() const {
    if (!has_cap(budget_) || !are_most_new_ || measured_rows_ == 0) return true;
    const std::uint64_t row =
        measured_.bytes / static_cast<std::uint64_t>(measured_rows_);
    return dstd::bits::mul_sat<std::uint64_t>(
               row, 4 * static_cast<std::uint64_t>(DEFAULT_BATCH_SIZE)) <=
           memory_->bound() / 4;
}

// Whether a morsel of `rows` rows may fold into a partial. Two threads must not
// feed some specs.
bool GroupByOp::partials_pay(std::int64_t rows) const {
    if (serial_ || !merges_pay()) return false;
    // With no hard cap a sum keeps the rounding of one partial for each morsel,
    // whatever that costs.
    if (!asks_room(nullptr)) return true;
    const auto groups = static_cast<std::int64_t>(
        base_ ? agg_group_count(*base_) : measured_.groups);
    return parallel_threads() > 2 && rows / PARTIAL_ROWS_PER_GROUP >= groups;
}

// The same for the rows in hand.
bool GroupByOp::partials_pay() const {
    std::int64_t rows = 0;
    for (const Morsel& m : rows_) rows += m.rows;
    return (measured_rows_ == 0 || rows > SMALL_BATCH_ROWS) &&
           partials_pay(rows / static_cast<std::int64_t>(rows_.size()));
}

// Room for the first `count` morsels, or fewer, to fold side by side, when the
// grant of `bytes` has only what they are expected to take. None for fewer than
// two.
memory::Reservation GroupByOp::partials_room(std::size_t& count,
                                             std::uint64_t bytes) const {
    // Only a cap that the user set refuses what the states take past a guess.
    if (!asks_room(nullptr)) return {};
    const auto threads = static_cast<std::size_t>(parallel_threads());
    for (; count > 1; count /= 2) {
        Added all;
        for (const Morsel& m : dstd::Span<const Morsel>(rows_).first(count)) {
            double bound = 0.0;
            AggSketches rows;
            const std::size_t made =
                fresh_need(m, {m.rows, m.rows}, bound, rows);
            all.add(alone(m, made, rows));
        }
        const std::uint64_t need = dstd::bits::add_sat<std::uint64_t>(
            price(all), std::min(count, threads) * WORKER_BYTES);
        if (auto room = room_past(bytes, need)) return std::move(*room);
    }
    return {};
}

// Each state of the run takes the binding of the first morsel.
dstd::Result<void> GroupByOp::bind_udafs(const Morsel& first) {
    if (std::exchange(any_morsel_, true) || !shape_->init_error.empty())
        return {};
    return shape_->udaf_prepare(pick(first, value_idx_));
}

// Folds the batch into the base in turn. `after` gets the place of each morsel
// that is folded.
template <class F>
dstd::Result<void> GroupByOp::fold_in_turn(
    dstd::Span<const Morsel> batch, dstd::Span<const std::int64_t> row_base,
    F&& after) {
    const bool is_fresh = !base_;
    if (is_fresh) base_ = new_state();
    std::int64_t rows = 0;
    std::size_t gain = 0;
    AggSketches in_all;
    for (std::size_t z = 0; z < batch.size(); ++z) {
        auto folded = fold(*base_, batch[z], row_base[z]);
        if (!folded) return folded;
        rows += batch[z].rows;
        if (agg_replaces(*base_)) {
            const Morsel& m = batch[z];
            gain = dstd::bits::add_sat(gain, fold_gain(m));
            in_all.add(sketches_of(m, {m.rows, m.rows}));
        }
        DFTRACER_UTILS_TRY_VOID(after(z));
    }
    gain = dstd::bits::add_sat(
        gain, agg_started_sketch_bytes(base_sketches(), in_all));
    base_rows_ += rows;
    is_one_morsel_ = is_fresh && batch.size() == 1 && !spilled_;
    count_new();
    read_states(gain);
    measure_base();
    return {};
}

// Lets go of the partials after `why`, and gives it.
dstd::Error GroupByOp::drop_partials(dstd::Error why) {
    partials_.clear();
    read_states();
    memory_->hold();
    return why;
}

// Each morsel into a partial of its own on all threads. The partials merge in
// row order, so the threads change no order and no type.
dstd::Result<void> GroupByOp::fold_partials(
    dstd::Span<const Morsel> batch, dstd::Span<const std::int64_t> row_base) {
    dstd::Vector<dstd::Optional<dstd::Error>> failed(batch.size());
    const std::size_t before = state_bytes();
    // One more for the base in with_states().
    partials_.reserve(batch.size() + 1);
    partials_.resize(batch.size());
    parallel_for(static_cast<std::int64_t>(batch.size()), 1,
                 [&](std::int64_t b, std::int64_t e) {
                     for (auto z = static_cast<std::size_t>(b);
                          z < static_cast<std::size_t>(e); ++z) {
                         partials_[z] = new_state();
                         auto folded =
                             fold(*partials_[z], batch[z], row_base[z]);
                         if (!folded)
                             failed[z] = folded.error();
                         else
                             // Each thread reads its own for read_states().
                             agg_sketches(*partials_[z]);
                     }
                 });
    for (auto& f : failed)
        if (f) return drop_partials(std::move(*f));
    partial_rows_ = 0;
    for (const Morsel& m : batch) partial_rows_ += m.rows;
    base_rows_ += partial_rows_;
    const std::size_t at = count_partials(before);
    const std::uint64_t each = partial_inner_ / partials_.size();
    measure({static_cast<std::uint64_t>(agg_group_count(*partials_[at])),
             agg_fixed_bytes(*partials_[at]) + each, each,
             !partials_[at]->light_on},
            batch[at].rows);
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().partials.fetch_add(partials_.size());
#endif
    return {};
}

std::size_t GroupByOp::count_partials(std::uint64_t before) {
    const std::uint64_t made =
        dstd::bits::sub_sat<std::uint64_t>(state_bytes(), before);
    std::uint64_t all = 0;
    std::uint64_t largest = 0;
    std::size_t at = 0;
    for (std::size_t z = 0; z < partials_.size(); ++z) {
        const std::uint64_t cells = agg_fixed_bytes(*partials_[z]);
        all += cells;
        if (cells <= largest) continue;
        largest = cells;
        at = z;
    }
    partial_inner_ = dstd::bits::sub_sat<std::uint64_t>(made, all);
#if DFTRACER_UTILS_TEST_PROBES
    GroupByProbe& probe = group_by_probe();
    probe.most_partial_bytes = std::max(probe.most_partial_bytes.load(), made);
#endif
    read_states();
    return at;
}

void GroupByOp::count_new() {
    are_most_new_ = agg_group_count(*base_) > base_rows_ / 2;
}

void GroupByOp::measure_base() {
    if (base_rows_ == 0) return;
    measure({static_cast<std::uint64_t>(agg_group_count(*base_)), bytes_.held,
             bytes_.inner(), !base_->light_on},
            base_rows_);
}

// Few rows do not say how many share a group.
void GroupByOp::measure(const Added& of, std::int64_t rows) {
    if (rows < measured_rows_ / 2) return;
    measured_ = of;
    measured_rows_ = std::max<std::int64_t>(rows, 1);
}

// When the base holds most of the groups, the partials merge into it all at
// once, in parallel over the groups, which takes partials with work for every
// thread. Smaller ones of rows that share their groups merge in pairs. Else
// most groups are new, or have large values that pairs move many times, and one
// after another is best.
dstd::Result<void> GroupByOp::merge_partials() {
    const StateScope in_states(*states_);
    // The merge order sets the rounding of a sum, so a first morsel that folded
    // alone merges as the partial that it is with more room.
    if (base_ && is_one_morsel_)
        partials_.insert(partials_.begin(), std::move(base_));
    bool at_once = false;
    std::int64_t largest = 0;
    if (base_) {
        const std::int64_t held = agg_group_count(*base_);
        double bound = base_->float_bound;
        std::int64_t groups = 0;
        // A base with no value yet for a column has no form to widen to.
        bool alike = true;
        for (const AggStatePtr& p : partials_) {
            alike = alike && same_forms(*base_, *p);
            bound += p->float_bound;
            groups += agg_group_count(*p);
            largest = std::max(largest, agg_group_count(*p));
        }
        // agg_merge_many merges into the first state with the most groups. That
        // must be the base, or the groups leave their row order.
        at_once = !serial_ && alike && bound < SUM_LIMIT && groups >= held &&
                  largest <= held &&
                  agg_overlap(*base_, *partials_.back()) >= 0.5;
    }
    const bool wide =
        largest >= MERGE_GRAIN * static_cast<std::int64_t>(parallel_threads());
    const bool in_pairs =
        can_pair() && !(at_once && wide) && pairs_pay(partials_);
    if (in_pairs) {
        DFTRACER_UTILS_TRY_VOID(merge_in_pairs(partials_));
    } else if (at_once) {
        partials_.insert(partials_.begin(), std::move(base_));
        DFTRACER_UTILS_TRY(base_, agg_merge_many(std::move(partials_)));
        partials_.clear();
    }
    for (AggStatePtr& p : partials_) {
        if (!p) continue;
        if (base_)
            DFTRACER_UTILS_TRY_VOID(agg_merge(*base_, *p));
        else
            base_ = std::move(p);
        p.reset();
    }
    partials_.clear();
    return {};
}

// The base alone, with the first of the partials when there is none.
void GroupByOp::take_first() {
    if (base_ || partials_.empty()) return;
    base_ = std::move(partials_.front());
    partials_.erase(partials_.begin());
}

dstd::Result<void> GroupByOp::merge_first() {
    take_first();
    const StateScope in_states(*states_);
    DFTRACER_UTILS_TRY_VOID(agg_merge(*base_, *partials_.front()));
    partials_.erase(partials_.begin());
    return {};
}

dstd::Result<void> GroupByOp::count_merge() {
    is_one_morsel_ = false;
    if (pass_.sort)
        if (auto sorted = sort_values(); !sorted) return sorted;
    bytes_.merged(partial_inner_);
    // A list or a text that a merge copies can get twice the room it needs.
    read_states(
        dstd::bits::mul_sat<std::uint64_t>(AGG_GROWTH_COPIES, partial_inner_));
    partial_inner_ =
        partials_.empty() ? 0 : std::min(partial_inner_, bytes_.inner());
    if (partials_.empty()) {
        count_new();
        measure_base();
    }
    return {};
}

void GroupByOp::Added::add(const Added& more) {
    groups = dstd::bits::add_sat(groups, more.groups);
    bytes = dstd::bits::add_sat(bytes, more.bytes);
    gain = dstd::bits::add_sat(gain, more.gain);
    settles = settles || more.settles;
}

std::uint64_t GroupByOp::price(const Added& more) const {
    if (!(can_write_ || pass_.sort) || !memory_->pays_writes())
        return more.bytes;
    return dstd::bits::add_sat(more.bytes, dstd::bits::sub_sat<std::uint64_t>(
                                               write_work(more), write_work()));
}

GroupByOp::Added GroupByOp::worst(dstd::Span<const Morsel> batch,
                                  std::uint64_t most_gain,
                                  std::int64_t first) const {
    Added out;
    out.bytes = need(batch, first, out);
    const auto has_text = [](const Series& c) { return !byte_width(c.type()); };
    for (const Morsel& m : batch) {
        const bool has_most =
            m.rows > MIN_PARTIAL_ROWS && most_gain != UINT64_MAX &&
            std::any_of(m.columns.begin(), m.columns.end(), has_text);
        // That one has the sketches too.
        if (has_most) out.gain = 0;
        out.add({0, flat_need(m), has_most ? most_gain : fold_gain(m, first)});
    }
    return out;
}

GroupByOp::Added GroupByOp::alone(const Morsel& m, std::uint64_t made,
                                  const AggSketches& rows) const {
    using dstd::bits::add_sat;
    return {static_cast<std::uint64_t>(m.rows),
            add_sat(made, add_sat<std::uint64_t>(flat_need(m),
                                                 agg_sketch_bytes({}, rows))),
            add_sat<std::uint64_t>(
                fold_gain(m), agg_started_sketch_bytes(base_sketches(), rows)),
            true};
}

dstd::Result<GroupByOp::Added> GroupByOp::worst_front(
    std::int64_t rows, std::uint64_t most_gain) const {
    using dstd::bits::add_sat;
    const Morsel& first = rows_.front();
    if (rows == first.rows) return worst(dstd::Span<const Morsel>(&first, 1));
    std::size_t cut = 0;
    Morsel part;
    part.rows = rows;
    part.columns.reserve(first.columns.size());
    for (const Series& c : first.columns) {
        const PartBytes some = part_bytes(c, done_, rows);
        cut = add_sat(cut, some.bytes);
        // The copy of a column with no slice is priced and not made.
        if (some.is_copy) {
            part.columns.push_back(c.share());
            continue;
        }
        const PartBytes rest =
            part_bytes(c, done_ + rows, first.rows - done_ - rows);
        if (!rest.is_copy) cut = add_sat(cut, rest.bytes);
        DFTRACER_UTILS_TRY(Series cells, slice_of(c, done_, rows));
        part.columns.push_back(std::move(cells));
    }
    Added out = worst(dstd::Span<const Morsel>(&part, 1), most_gain, done_);
    out.bytes = add_sat<std::uint64_t>(out.bytes, cut);
    return out;
}

GroupByOp::Added GroupByOp::expected(const Morsel& m,
                                     std::uint64_t least_groups) const {
    using dstd::bits::add_sat;
    const auto rows = static_cast<std::uint64_t>(m.rows);
    const RowGroups own{m.rows, m.rows};
    // What a state has beside its groups says nothing about many rows.
    if (measured_rows_ == 0 ||
        (measured_rows_ <= TINY_BATCH_ROWS && m.rows > TINY_BATCH_ROWS))
        return alone(m, fold_need(m, own), sketches_of(m, own));
    // Fewer rows can have as many groups, up to one each.
    const double more = std::max(
        1.0, static_cast<double>(m.rows) / static_cast<double>(measured_rows_));
    const auto scaled = [](std::uint64_t of, double by) {
        return static_cast<std::uint64_t>(static_cast<double>(of) * by);
    };
    const std::uint64_t as_last =
        std::min(rows, scaled(measured_.groups, more));
    const std::uint64_t groups = std::max(as_last, least_groups);
    std::uint64_t gain = scaled(measured_.gain, more);
    if (groups > as_last)
        gain = scaled(
            gain, static_cast<double>(groups) /
                      static_cast<double>(std::max<std::uint64_t>(as_last, 1)));
    // The rows have no more to keep than their own values.
    if (gain != 0 && (m.rows < measured_rows_ || groups > as_last))
        gain = std::min<std::uint64_t>(
            gain, add_sat(fold_gain(m, 0, true),
                          agg_sketch_bytes({}, sketches_of(m, own))));
    // Most arrays of a state double, and the others follow its groups.
    const std::uint64_t had = std::max<std::uint64_t>(measured_.groups, 1);
    const auto ratio = [](std::uint64_t of, std::uint64_t to) {
        return static_cast<double>(of) / static_cast<double>(to);
    };
    const std::uint64_t cells = scaled(
        dstd::bits::sub_sat<std::uint64_t>(measured_.bytes, measured_.gain),
        std::max(ratio(groups, had),
                 ratio(std::bit_ceil(groups), std::bit_ceil(had))));
    return {
        groups,
        add_sat(add_sat(cells, gain), static_cast<std::uint64_t>(flat_need(m))),
        gain, measured_.settles};
}

dstd::Pair<std::size_t, GroupByOp::Added> GroupByOp::side_by_side(
    std::uint64_t bytes) const {
    const std::uint64_t most = memory_->bound() / 4;
    const auto threads = static_cast<std::size_t>(parallel_threads());
    std::size_t count = 0;
    Added first;
    Added all;
    for (const Morsel& m : rows_) {
        if (std::min(count + 1, threads) * WORKER_BYTES > 2 * most) break;
        Added next = all;
        next.add(expected(m));
        if (next.bytes > most || price(next) > bytes) break;
        // Most of a guess that does not fit is wrong: the first one shows it.
        if (count == 0) first = next;
        all = next;
        ++count;
    }
    // Under a hard cap it also shows whether partials pay.
    if (measured_rows_ == 0 && count > 1 &&
        (count < rows_.size() || asks_room(nullptr)))
        return {1, first};
    return {count, all};
}

// The rows in hand that no fold frees, as something else holds their values
// too, such as the frame that the plan reads. The memory counts them as its
// own.
std::uint64_t GroupByOp::borrowed_rows() const {
    dstd::HashMap<const void*, std::int64_t> uses;
    const auto each_block = [&](auto&& fn) {
        for (const Morsel& m : rows_)
            for (const Series& c : m.columns)
                if (!c.handle()->child() && c.handle()->data.block())
                    fn(c, c.handle()->data.block());
    };
    each_block([&](const Series&, const auto& block) { ++uses[block.get()]; });
    std::uint64_t bytes = 0;
    each_block([&](const Series& c, const auto& block) {
        if (block.use_count() > uses[block.get()])
            bytes = dstd::bits::add_sat<std::uint64_t>(
                bytes, spill::columns_bytes(dstd::Span<const Series>(&c, 1)));
    });
    const std::uint64_t most = memory_->bound() / share::SPILL_STATE;
    return std::min(rows_in_hand_, most) -
           std::min(dstd::bits::sub_sat(rows_in_hand_, bytes), most);
}

std::size_t GroupByOp::within_budget(std::size_t count, const Added& all,
                                     std::uint64_t bytes) const {
    if (count < 2 || !has_cap(budget_) || measured_rows_ == 0) return count;
    const auto batch = dstd::Span<const Morsel>(rows_).first(count);
    const std::uint64_t room = dstd::bits::add_sat(
        bytes, std::min<std::uint64_t>(
                   dstd::bits::sub_sat(memory_->bound(), memory_->bytes()),
                   PoolAccess::free_room(memory::detail::AdmitMode::Budget)));
    if (fits_any_keys(batch, all, room) || fits_known_keys(batch, room))
        return count;
    return sampled_count(batch, room, bytes);
}

bool GroupByOp::fits_any_keys(dstd::Span<const Morsel> batch, const Added& all,
                              std::uint64_t room) const {
    std::int64_t rows = 0;
    std::int64_t longest = 0;
    for (const Morsel& m : batch) {
        rows += m.rows;
        longest = std::max(longest, m.rows);
    }
    // Arrays that double can take twice as much for it.
    const std::uint64_t times =
        2 * (static_cast<std::uint64_t>(std::min(longest, measured_rows_)) /
                 std::max<std::uint64_t>(measured_.groups, 1) +
             1);
    return price({static_cast<std::uint64_t>(rows),
                  dstd::bits::mul_sat(all.bytes, times),
                  dstd::bits::mul_sat(all.gain, times), all.settles}) <= room;
}

bool GroupByOp::fits_known_keys(dstd::Span<const Morsel> batch,
                                std::uint64_t room) const {
    // A spill leaves no groups.
    if (!base_ || agg_group_count(*base_) == 0) return false;
    std::int64_t longest = 0;
    for (const Morsel& m : batch) longest = std::max(longest, m.rows);
    const std::uint64_t groups =
        static_cast<std::uint64_t>(agg_group_count(*base_)) +
        static_cast<std::uint64_t>(most_new(batch, key_idx_, *base_) *
                                   static_cast<double>(longest));
    Added real;
    for (const Morsel& m : batch)
        real.add(
            expected(m, std::min(groups, static_cast<std::uint64_t>(m.rows))));
    return price(real) <= room;
}

bool GroupByOp::sample_round(
    dstd::Span<const Morsel> batch, dstd::Span<const std::size_t> which,
    std::size_t picks, std::uint64_t bytes,
    dstd::Span<dstd::Optional<GroupSample>> seen) const {
#if DFTRACER_UTILS_TEST_PROBES
    if (group_by_probe().refused_samples.load() > 0 &&
        group_by_probe().refused_samples.fetch_sub(1) > 0)
        return false;
#endif
    std::size_t most = 0;
    for (const std::size_t z : which) {
        const auto need = sample_bytes(batch[z], key_idx_, picks);
        if (!need) return false;
        most = std::max(most, *need);
    }
    // The grant is for the fold, which starts after the samples are gone.
    const auto lack = [&](std::size_t workers) {
        return dstd::bits::sub_sat<std::uint64_t>(
            dstd::bits::add_sat<std::uint64_t>(
                dstd::bits::mul_sat<std::uint64_t>(workers, most),
                picks * sizeof(std::uint32_t)),
            bytes);
    };
    std::size_t workers =
        std::min(which.size(), static_cast<std::size_t>(parallel_threads()));
    while (workers != 0 && lack(workers) != 0 &&
           !memory_->loop().add_spare(lack(workers)))
        workers /= 2;
    if (workers == 0) return false;
    bool has_all = false;
    {
        const memory::detail::GrantedScope granted;
        if (auto shares = Scratch<std::uint32_t>::try_make(picks)) {
            std::uint32_t* const at = shares->data();
            for (std::size_t i = 0; i < picks; ++i) at[i] = share_of_pick(i);
            // Rows that ascend share their pages, and a take of them joins no
            // chunks.
            std::sort(at, at + picks);
            std::atomic<bool> has_failed{false};
            parallel_for(
                static_cast<std::int64_t>(which.size()),
                static_cast<std::int64_t>((which.size() + workers - 1) /
                                          workers),
                [&](std::int64_t b, std::int64_t e) {
                    const memory::detail::GrantedScope in_worker;
                    for (auto i = static_cast<std::size_t>(b);
                         i < static_cast<std::size_t>(e); ++i) {
                        if (auto sample = sample_morsel(
                                batch[which[i]], key_idx_,
                                dstd::Span<const std::uint32_t>(at, picks)))
                            seen[which[i]] = *sample;
                        else
                            has_failed.store(true, std::memory_order_relaxed);
                    }
                });
            has_all = !has_failed.load(std::memory_order_relaxed);
        }
    }
    memory_->loop().drop_spare(lack(workers));
    return has_all;
}

std::size_t GroupByOp::sampled_count(dstd::Span<const Morsel> batch,
                                     std::uint64_t room,
                                     std::uint64_t bytes) const {
    const std::size_t count = batch.size();
    dstd::Vector<Added> each;
    each.reserve(count);
    for (const Morsel& m : batch) each.push_back(expected(m));
    std::size_t picks = FIRST_SAMPLE;
    dstd::Vector<dstd::Optional<GroupSample>> seen(count);
    dstd::Vector<std::size_t> next(count);
    std::iota(next.begin(), next.end(), std::size_t{0});
    const auto groups_of = [&](std::size_t z, bool is_most) {
        return estimate_hidden_groups(*seen[z], batch[z].rows, is_most);
    };
    // The first morsels with a sample that fit, with the most groups that are
    // likely or with those that the samples show.
    const auto fitting = [&](bool is_most) {
        Added real;
        for (std::size_t z = 0; z < count; ++z) {
            if (!seen[z]) return z;
            const std::size_t groups = groups_of(z, is_most);
            const bool has_more =
                is_most ||
                static_cast<double>(groups) >
                    CLEARLY_MORE * static_cast<double>(each[z].groups);
            real.add(has_more ? expected(batch[z], groups) : each[z]);
            if (price(real) > room) return z;
        }
        return count;
    };
    bool has_borrowed = false;
    while (!next.empty()) {
        const bool has_all = sample_round(batch, next, picks, bytes, seen);
        if (fitting(true) == count) return count;
        if (!std::exchange(has_borrowed, true)) {
            room = dstd::bits::add_sat(room, borrowed_rows());
            if (fitting(true) == count) return count;
        }
        if (!has_all) return fitting(true);
        // Those that seem to have the most groups ask for a larger sample,
        // until it says enough.
        next.clear();
        std::int64_t largest = 0;
        std::size_t most = 0;
        for (const bool is_last : {false, true})
            for (std::size_t z = 0; z < count; ++z) {
                const std::size_t groups = groups_of(z, true);
                if (static_cast<double>(seen[z]->rows) >=
                    LAST_SAMPLE * std::sqrt(static_cast<double>(groups)))
                    continue;
                if (!is_last) {
                    most = std::max(most, groups);
                } else if (groups >= most / 2) {
                    next.push_back(z);
                    largest = std::max(largest, seen[z]->rows);
                }
            }
        picks = static_cast<std::size_t>(largest) * SAMPLE_GROWTH;
    }
    return fitting(false);
}

// What the first `states` of the base and the partials take to become one.
std::uint64_t GroupByOp::merge_need(std::size_t states) const {
    dstd::Vector<const AggState*> parts;
    parts.reserve(partials_.size() + 1);
    if (base_) parts.push_back(base_.get());
    for (const AggStatePtr& p : partials_) parts.push_back(p.get());
    parts.resize(states);
    using dstd::bits::add_sat;
    std::size_t groups = 0;
    std::uint64_t cells = 0;
    for (std::size_t p = 1; p < states; ++p) {
        groups += static_cast<std::size_t>(agg_group_count(*parts[p]));
        cells = add_sat<std::uint64_t>(
            cells, agg_cell_bytes(*parts[p]) + parts[p]->udaf_bytes());
    }
    // Those that merge in pairs grow side by side.
    if (states < 3 || !can_pair()) cells = 0;
    std::uint64_t bytes = add_sat<std::uint64_t>(add_sat(cells, partial_inner_),
                                                 groups * sizeof(std::int64_t));
    // With no base the first partial has some of what the partials hold.
    const std::uint64_t inner =
        base_ ? dstd::bits::sub_sat(bytes_.inner(), partial_inner_)
              : bytes_.inner();
    bytes = add_sat<std::uint64_t>(
        bytes, agg_growth_bytes(*parts.front(), agg_list_growth(*parts.front()),
                                inner, bytes_.most_inner(), groups, groups,
                                partial_inner_ / sizeof(double)));
    AggSketches more;
    for (std::size_t p = 1; p < states; ++p) more.add(agg_sketches(*parts[p]));
    bytes = add_sat<std::uint64_t>(
        bytes, agg_sketch_bytes(agg_sketches(*parts.front()), more));
    const std::size_t rewrite = agg_rewrite_bytes(parts);
    bytes = add_sat<std::uint64_t>(bytes, rewrite);
    if (rewrite == 0)
        bytes = add_sat<std::uint64_t>(
            bytes, agg_wrap_bytes(
                       *parts.front(), int_magnitude_,
                       add_sat(groups, static_cast<std::size_t>(
                                           agg_group_count(*parts.front())))));
    return price({0, bytes, partial_inner_, rewrite != 0});
}

GroupWork GroupByOp::merge_work() const {
    GroupWork work;
    work.what = "merge partial states";
    work.kind = GroupWork::Kind::Merge;
    const std::size_t states = partials_.size() + (base_ ? 1 : 0);
    work.least = merge_need(2);
    work.want = std::max(work.least, merge_need(states));
    return work;
}

dstd::Result<GroupWork> GroupByOp::fold_work() {
    GroupWork work;
    work.what = "fold a morsel";
    work.kind = GroupWork::Kind::Fold;
    const std::int64_t left_rows = std::min(rows_.front().rows - done_, look_);
    DFTRACER_UTILS_TRY(front_, worst_front(left_rows));
    const std::uint64_t whole = price(front_);
    work.want = whole;
    if (const std::size_t count = in_look(); count > 1) {
        Added all;
        if (partials_pay())
            all = side_by_side(UINT64_MAX).second;
        else
            all = worst(dstd::Span<const Morsel>(rows_).first(count));
        work.want = std::max(work.want, price(all));
    }
    work.least = work.want;
    const std::uint64_t free_bytes = std::min<std::uint64_t>(
        memory_->bound(),
        PoolAccess::free_room(memory::detail::AdmitMode::PastBudget));
    if (work.want <= MIN_FOLD_BYTES ||
        work.want <= std::min(free_bytes / 64, SMALL_FOLD_BYTES))
        return work;
    DFTRACER_UTILS_TRY(const Added one_row, worst_front(1));
    std::uint64_t least = price(one_row);
    least_front_ = {1, least};
    if (can_write() && memory_->pays_writes() && least < whole) {
        // Most of the price of a row is that of the growth of the state,
        // whatever the rows. A spill is worth more than many folds of a few, so
        // this many bytes are for the rows alone.
        const std::uint64_t some =
            std::max(bytes_.held / share::SMALL, MIN_FOLD_BYTES);
        const std::uint64_t each =
            (whole - least) / static_cast<std::uint64_t>(left_rows - 1) + 1;
        const std::int64_t rows = std::min<std::int64_t>(
            left_rows, static_cast<std::int64_t>(some / each) + 1);
        DFTRACER_UTILS_TRY(const Added some_rows,
                           worst_front(rows, front_.gain));
        least = std::max(least, price(some_rows));
        least_front_ = {rows, least};
    }
    work.least = std::min(work.want, std::max(least, MIN_FOLD_BYTES));
    return work;
}

std::size_t GroupByOp::loose_bytes() const {
    if (!agg_udaf_allocates(*base_)) return 0;
    std::uint64_t known = 0;
    const auto groups = static_cast<std::size_t>(agg_group_count(*base_));
    for (std::size_t g = 0; agg_has_inner(*base_) && g < groups; ++g) {
        const AggInner in = agg_inner_bytes(*base_, g);
        known += in.values + in.rest;
    }
    return dstd::bits::sub_sat<std::uint64_t>(bytes_.inner(), known);
}

dstd::Optional<GroupWork> GroupByOp::ready_work() const {
    GroupWork work;
    work.what = "put the groups in order";
    work.kind = GroupWork::Kind::Ready;
    if (leaves_in_order()) {
        if (!in_.dyn.empty())
            dstd::fatal("group by: groups in key order have no dyn columns");
        const dstd::Vector<std::int64_t>& keys = base_->ikey_cols.front();
        if (std::is_sorted(keys.begin(), keys.end())) return dstd::nullopt;
        work.want = agg_permute_bytes(*base_, loose_bytes());
    } else if (!in_.dyn.empty() && !spilled_ && !has_layout_) {
        work.want = dstd::bits::add_sat(agg_full_cell_bytes(*base_),
                                        agg_name_bytes(*base_));
    } else {
        return dstd::nullopt;
    }
    work.least = work.want;
    return work;
}

dstd::Result<void> GroupByOp::make_ready() {
    const bool sorts = leaves_in_order();
    {
        const StateScope in_states(*states_);
        DFTRACER_UTILS_TRY_VOID(sorts ? agg_sort_groups(*base_)
                                      : settle(*base_));
    }
    if (!sorts) {
        agg_dyn_layout_add(layout_, *base_);
        has_layout_ = true;
    }
    read_states();
    return {};
}

dstd::Optional<GroupWork> GroupByOp::close_work() {
    if (!close_to_) return dstd::nullopt;
    const auto closes = [&](std::int64_t key) { return key <= *close_to_; };
    if (spilled_ || !base_ || agg_group_count(*base_) == 0 ||
        std::none_of(base_->ikey_cols.front().begin(),
                     base_->ikey_cols.front().end(), closes)) {
        close_to_.reset();
        return dstd::nullopt;
    }
    if (auto ready = ready_work()) return ready;
    const dstd::Vector<std::int64_t>& keys = base_->ikey_cols.front();
    const auto closed = static_cast<std::size_t>(
        std::partition_point(keys.begin(), keys.end(), closes) - keys.begin());
    const std::size_t loose = loose_bytes();
    AggOutputBytes output(*base_, in_.keys, &layout_, loose);
    for (std::size_t g = 0; g < closed; ++g) output.add(g);
    std::size_t peak = output.bytes();
    if (closed < keys.size()) {
        const FrontBytes front = agg_front_bytes(*base_, closed, loose);
        peak = std::max(
            front.peak,
            dstd::bits::add_sat(dstd::bits::add_sat(front.cells, loose), peak));
    }
    GroupWork work;
    work.least = work.want = peak;
    work.what = "close groups";
    work.kind = GroupWork::Kind::Close;
    return work;
}

dstd::Result<void> GroupByOp::close_groups() {
    const std::int64_t key = *std::exchange(close_to_, dstd::nullopt);
    const dstd::Vector<std::int64_t>& keys = base_->ikey_cols.front();
    AggStatePtr front;
    {
        const StateScope in_states(*states_);
        const auto n = static_cast<std::size_t>(
            std::upper_bound(keys.begin(), keys.end(), key) - keys.begin());
        if (n == keys.size()) {
            front = std::move(base_);
        } else {
            DFTRACER_UTILS_TRY(front, agg_take_front(*base_, n));
        }
    }
    auto closed = finalize(*front);
    if (!closed) return closed.error();
    closed_ = std::move(*closed);
    front.reset();
    read_states();
    return {};
}

std::uint64_t GroupByOp::empty_copy() const {
    return spec_bytes_.empty + agg_name_bytes(*base_);
}

std::uint64_t GroupByOp::copy_bytes(std::uint64_t inner) const {
    return dstd::bits::add_sat<std::uint64_t>(
        cells_of_group(base_->light_on) + sizeof(std::int64_t), inner);
}

std::uint64_t GroupByOp::slice_limit() const {
    const std::uint64_t empty = dstd::bits::add_sat<std::uint64_t>(
        empty_copy(), AggOutputBytes(*base_, in_.keys, &layout_).bytes());
    return dstd::bits::add_sat(empty, std::max(empty, piece_limit()));
}

dstd::Pair<std::size_t, std::uint64_t> GroupByOp::slice_from(
    std::size_t first, std::uint64_t most) const {
    const AggState& st = *base_;
    const auto groups = static_cast<std::size_t>(agg_group_count(st));
    AggOutputBytes output(st, in_.keys, &layout_);
    std::uint64_t copy = empty_copy();
    dstd::Pair<std::size_t, std::uint64_t> out{first, 0};
    while (out.first < groups) {
        const std::size_t g = out.first;
        output.add(g);
        const AggInner in = agg_inner_bytes(st, g);
        copy = dstd::bits::add_sat(copy, copy_bytes(in.values + in.rest));
        const std::uint64_t bytes =
            dstd::bits::add_sat<std::uint64_t>(copy, output.bytes());
        if (bytes > most && g != first) break;
        out = {g + 1, bytes};
    }
    return out;
}

GroupWork GroupByOp::output_work() const {
    GroupWork work;
    work.what = "give the groups";
    work.kind = GroupWork::Kind::Output;
    if (given_ != 0) {
        work.least = slice_from(given_, 0).second;
        work.want = slice_from(given_, slice_limit()).second;
        return work;
    }
    // No array says which group has the memory of a UDAF, and a sort gives its
    // values one time.
    const bool can_slice = !pass_.sort && !agg_udaf_allocates(*base_);
    AggOutputBytes all(*base_, in_.keys, &layout_, loose_bytes());
    all.add_all();
    work.least = work.want = all.bytes();
    const std::uint64_t limit = slice_limit();
    if (can_slice && work.want > limit) {
        // The groups after the first slice cannot go to disk, so that one
        // leaves with room for a slice of the largest.
        const std::uint64_t largest = dstd::bits::add_sat<std::uint64_t>(
            dstd::bits::add_sat(empty_copy(),
                                copy_bytes(agg_longest_inner(*base_))),
            all.largest_bytes());
        work.least =
            std::min(work.want, std::max(largest, slice_from(0, limit).second));
    }
    if (pass_.sort) {
        const std::uint64_t others =
            dstd::bits::add_sat(work.want, sorted_read_bytes());
        const ItemsWork items = items_work();
        work.least = dstd::bits::add_sat(others, items.least);
        work.want = dstd::bits::add_sat(others, items.want);
    }
    // The groups are written or given, and not both.
    if (!pass_.sort) work.has = memory_->write_room(*this);
    work.least = dstd::bits::sub_sat<std::uint64_t>(work.least, work.has);
    work.want = dstd::bits::sub_sat<std::uint64_t>(work.want, work.has);
    return work;
}

// The groups that `bytes` cover beside the room of `work`: all of them, or else
// a slice, after which the others cannot go to disk.
dstd::Result<void> GroupByOp::give_groups(const GroupWork& work,
                                          std::uint64_t bytes) {
    const auto groups = static_cast<std::size_t>(agg_group_count(*base_));
    can_write_ = false;
    if (pass_.sort) {
        given_ = groups;
        DFTRACER_UTILS_TRY(
            output_,
            finalize_sorted(bytes > work.least ? bytes - work.least : 0));
        return {};
    }
    dstd::Result<DataFrame> out{DataFrame{}};
    if (given_ == 0 && bytes >= work.want) {
        out = finalize(*base_);
        given_ = groups;
    } else {
        const std::size_t end =
            slice_from(given_, std::min(dstd::bits::add_sat(bytes, work.has),
                                        slice_limit()))
                .first;
        const memory::detail::GrantedScope granted;
        DFTRACER_UTILS_TRY(Scratch<std::int64_t> at,
                           Scratch<std::int64_t>::try_make(end - given_));
        std::iota(at.data(), at.data() + at.size(),
                  static_cast<std::int64_t>(given_));
        DFTRACER_UTILS_TRY(const AggStatePtr some,
                           agg_extract_groups(*base_, at));
        out = finalize(*some);
        given_ = end;
    }
    if (!out) return out.error();
    output_.push_back(std::move(*out));
    return {};
}

dstd::Result<dstd::Optional<GroupWork>> GroupByOp::next_work() {
    using Next = dstd::Optional<GroupWork>;
    // Groups that become one join before a sort knows them by their number.
    if (pass_.share != 0)
        if (auto meeting = meet_work()) return meeting;
    // One state alone is the base, and that asks for nothing.
    if (partials_.size() == 1) take_first();
    if (!partials_.empty()) return Next(merge_work());
    if (!rows_.empty()) {
        if (done_ == 0 && partials_pay())
            DFTRACER_UTILS_TRY_VOID(cut_for_partials());
        DFTRACER_UTILS_TRY(const GroupWork folding, fold_work());
        return Next(folding);
    }
    if (auto closing = close_work()) return closing;
    if (auto reading = read_work()) return reading;
    if (auto meeting = meet_work()) return meeting;
    // What a split has some of goes there whole.
    if (!finished_ || !base_ || pass_.split.file ||
        agg_group_count(*base_) == 0)
        return Next();
    if (given_ == 0)
        if (auto ready = ready_work()) return ready;
    return Next(output_work());
}

dstd::Result<void> GroupByOp::do_work(const GroupWork& work,
                                      std::uint64_t bytes) {
    switch (work.kind) {
        case GroupWork::Kind::Fold:
            return fold_rows(work, bytes);
        case GroupWork::Kind::Merge:
            DFTRACER_UTILS_TRY_VOID(bytes >= work.want ? merge_partials()
                                                       : merge_first());
            return count_merge();
        case GroupWork::Kind::Close:
            return close_groups();
        case GroupWork::Kind::Read:
            return read_blobs(bytes);
        case GroupWork::Kind::Meet:
            return meet_states();
        case GroupWork::Kind::Ready:
            return make_ready();
        case GroupWork::Kind::Output:
            return give_groups(work, bytes);
        case GroupWork::Kind::Copy:
            break;
    }
    return {};
}

// The first whole morsels that a price reads.
std::size_t GroupByOp::in_look() const {
    if (done_ != 0) return 0;
    std::int64_t rows = look_;
    std::size_t count = 0;
    while (count < rows_.size() && rows_[count].rows <= rows)
        rows -= rows_[count++].rows;
    return count;
}

// The most rows of the first morsel that `bytes` cover, one at least, for the
// state that fold_work() read.
dstd::Result<std::int64_t> GroupByOp::rows_that_fit(std::uint64_t bytes) const {
    const std::int64_t most = std::min(rows_.front().rows - done_, look_);
    if (price(front_) <= bytes) return most;
    // Each price reads its rows, so a few tries on the line between the last
    // two have to do. The first ones fit, as the grant has the least of the
    // work.
    auto [low, low_price] = least_front_;
    std::int64_t high = most;
    std::uint64_t high_price = price(front_);
    while (high - low > 1 + low / 4) {
        const double share =
            static_cast<double>(dstd::bits::sub_sat(bytes, low_price)) /
            static_cast<double>(std::max<std::uint64_t>(
                dstd::bits::sub_sat(high_price, low_price), 1));
        // A little less than the line says, as most of its misses are above.
        const auto more = static_cast<std::int64_t>(
            static_cast<double>(high - low) * std::min(share, 1.0) * 0.875);
        const std::int64_t rows = std::clamp(low + more, low + 1, high - 1);
        DFTRACER_UTILS_TRY(const Added some, worst_front(rows, front_.gain));
        const std::uint64_t now = price(some);
        const bool fits = now <= bytes;
        (fits ? low : high) = rows;
        (fits ? low_price : high_price) = now;
    }
    return low;
}

// Makes the first `rows` rows of morsel `at` one of their own. The others keep
// its bytes, as they hold all of it.
dstd::Result<void> GroupByOp::cut(std::size_t at, std::int64_t rows) {
    Morsel& first = rows_[at];
    Morsel rest;
    rest.rows = first.rows - rows;
    DFTRACER_UTILS_TRY(rest.columns, part_of(first.columns, rows, rest.rows));
    DFTRACER_UTILS_TRY(first.columns, part_of(first.columns, 0, rows));
    first.rows = rows;
    const auto next = static_cast<std::ptrdiff_t>(at) + 1;
    rows_.insert(rows_.begin() + next, std::move(rest));
    row_base_.insert(row_base_.begin() + next, row_base_[at] + rows);
    morsel_bytes_.insert(morsel_bytes_.begin() + next - 1, 0);
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().splits.fetch_add(1);
#endif
    return {};
}

// Cuts long morsels, so that the partials of a few fit side by side. With room
// for whole ones no cut changes the rounding of a sum.
dstd::Result<void> GroupByOp::cut_for_partials() {
    if (!has_cap(budget_)) return {};
    if (measured_rows_ == 0) {
        if (rows_.front().rows > FIRST_ROWS &&
            can_cut(rows_.front(), FIRST_ROWS) &&
            side_by_side(UINT64_MAX).first == 0)
            return cut(0, FIRST_ROWS);
        return {};
    }
    const std::uint64_t most = memory_->bound() / (4 * share::CHUNK);
    for (std::size_t z = 0; z < rows_.size(); ++z) {
        const std::int64_t rows = rows_[z].rows;
        const std::uint64_t bytes = expected(rows_[z]).bytes;
        if (rows <= MIN_PARTIAL_ROWS || bytes <= most) continue;
        const auto some = static_cast<std::int64_t>(static_cast<double>(rows) *
                                                    static_cast<double>(most) /
                                                    static_cast<double>(bytes));
        Morsel piece;
        piece.rows = std::max(some, MIN_PARTIAL_ROWS);
        if (!can_cut(rows_[z], piece.rows)) continue;
        DFTRACER_UTILS_TRY(piece.columns,
                           part_of(rows_[z].columns, 0, piece.rows));
        // Fewer rows can have as many groups, which each piece then holds.
        if (static_cast<double>(expected(piece).groups) *
                static_cast<double>(measured_rows_) >
            2.0 * static_cast<double>(measured_.groups) *
                static_cast<double>(piece.rows))
            continue;
        DFTRACER_UTILS_TRY_VOID(cut(z, piece.rows));
    }
    return {};
}

dstd::Result<void> GroupByOp::fold_rows(const GroupWork& work,
                                        std::uint64_t bytes) {
    if (auto bound = bind_udafs(rows_.front()); !bound) return bound;
    const bool has_all = bytes >= work.want;
    const bool is_whole = has_all && in_look() != 0;
    const bool can_part = done_ == 0 && partials_pay();
    std::size_t count = 1;
    memory::Reservation room;
    if (can_part) {
        const auto [most, taken] = side_by_side(bytes);
        count = std::max<std::size_t>(within_budget(most, taken, bytes), 1);
        room = partials_room(count, bytes);
    } else if (done_ == 0) {
        for (count = std::max<std::size_t>(in_look(), 1);
             count > 1 && !is_whole &&
             price(worst(dstd::Span<const Morsel>(rows_).first(count))) >
                 bytes;)
            count /= 2;
    }
    const std::int64_t looked = look_;
    if (has_all) look_ = dstd::bits::mul_sat(look_, LOOK_GROWTH);
    if (count == 1 && !is_whole) {
        std::int64_t rows = std::min(rows_.front().rows - done_, looked);
        if (!has_all) {
            DFTRACER_UTILS_TRY(rows, rows_that_fit(bytes));
        }
        if (!has_all) look_ = dstd::bits::mul_sat(rows, LOOK_GROWTH);
        // A cut reads the nulls of all the rows that stay.
        if (!can_part || !can_cut(rows_.front(), rows)) return fold_front(rows);
        if (rows < rows_.front().rows) DFTRACER_UTILS_TRY_VOID(cut(0, rows));
    }
    const auto batch = dstd::Span<Morsel>(rows_).first(count);
    const auto row_base =
        dstd::Span<const std::int64_t>(row_base_).first(count);
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().folds.fetch_add(1);
    for (const Morsel& m : batch)
        group_by_probe().rows.fetch_add(static_cast<std::uint64_t>(m.rows));
#endif
    dstd::Result<void> folded;
    if (!can_part || count == 1) {
        DFTRACER_UTILS_TRY_VOID(make_flat(batch.front()));
        // The rows of a morsel go before the next one is made flat.
        folded = fold_in_turn(batch, row_base, [&](std::size_t z) {
            batch[z].columns = dstd::Vector<Series>{};
            return z + 1 < batch.size() ? make_flat(batch[z + 1])
                                        : dstd::Result<void>{};
        });
    } else {
        if (std::any_of(batch.begin(), batch.end(),
                        [&](const Morsel& m) { return flat_need(m) != 0; })) {
            TaskRefusals refused;
            parallel_for(
                static_cast<std::int64_t>(count), 1,
                [&](std::int64_t b, std::int64_t e) {
                    for (std::int64_t z = b; z < e && !refused.is_set(); ++z)
                        refused.granted(
                            make_flat(batch[static_cast<std::size_t>(z)]));
                });
            DFTRACER_UTILS_TRY_VOID(refused.result());
        }
        folded = fold_partials(batch, row_base);
    }
    if (!folded) return folded;
    drop_front(count);
    return {};
}

// Folds the next `rows` rows of a morsel that is not cut.
dstd::Result<void> GroupByOp::fold_front(std::int64_t rows) {
    Morsel part;
    part.rows = rows;
    DFTRACER_UTILS_TRY(part.columns,
                       part_of(rows_.front().columns, done_, rows));
    const std::int64_t row_base = row_base_.front() + done_;
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().folds.fetch_add(1);
    group_by_probe().rows.fetch_add(static_cast<std::uint64_t>(rows));
    if (rows < rows_.front().rows - done_) group_by_probe().splits.fetch_add(1);
#endif
    done_ += rows;
    if (done_ == rows_.front().rows) drop_front(1);
    DFTRACER_UTILS_TRY_VOID(make_flat(part));
    return fold_in_turn(dstd::Span<const Morsel>(&part, 1),
                        dstd::Span<const std::int64_t>(&row_base, 1),
                        [](std::size_t) { return dstd::Result<void>{}; });
}

// Lets go of the first morsels, which are folded.
void GroupByOp::drop_front(std::size_t count) {
    const auto n = static_cast<std::ptrdiff_t>(count);
    for (std::size_t z = 0; z < count; ++z) rows_in_hand_ -= morsel_bytes_[z];
    rows_.erase(rows_.begin(), rows_.begin() + n);
    row_base_.erase(row_base_.begin(), row_base_.begin() + n);
    morsel_bytes_.erase(morsel_bytes_.begin(), morsel_bytes_.begin() + n);
    done_ = 0;
}

bool GroupByOp::take(Morsel m) {
    if (m.rows == 0) {
        if (!any_morsel_ && rows_.empty()) typed_ = std::move(m);
        // A source can go on for long with no row.
        return !can_write() || !memory_->loop().has_request();
    }
    // A value wraps a sum one time at most, so a few rows need no look at
    // theirs.
    const std::uint64_t limit =
        has_cap(budget_) ? budget_ : memory::detail::hard_cap();
    const bool are_few =
        limit == 0 || static_cast<std::uint64_t>(rows_seen_ + m.rows) <
                          limit / 64 / WRAP_BYTES;
    for (const std::int32_t v : sum_cols_)
        int_magnitude_ +=
            static_cast<double>(m.rows) *
            (are_few ? 0x1p63
                     : agg_int_peak(m.columns[static_cast<std::size_t>(
                           value_idx_[static_cast<std::size_t>(v)])]));
    const bool in_turn = !partials_pay(m.rows);
    if (rows_.empty()) foreseen_ = 0;
    const std::uint64_t bytes = rows_bytes(m);
    std::uint64_t taken = FIRST_GUESS * bytes;
    if (in_turn) {
        const RowGroups groups = most_groups(m);
        taken = dstd::bits::add_sat(
            fold_need(m, groups), agg_sketch_bytes({}, sketches_of(m, groups)));
    } else if (measured_rows_ != 0) {
        taken = expected(m).bytes;
    }
    foreseen_ = dstd::bits::add_sat(foreseen_, taken);
    rows_in_hand_ += bytes;
    morsel_bytes_.push_back(bytes);
    row_base_.push_back(m.ids == RowIds::Rows ? m.row_id() : rows_seen_);
    rows_seen_ = std::max(rows_seen_, row_base_.back() + m.rows);
    rows_.push_back(std::move(m));
    if (rows_.size() == MAX_ACCUMULATE_BATCH) return false;
    // More rows for one thread save an ask and nothing else.
    if (in_turn && foreseen_ > memory_->bound() / 8) return false;
    return memory_->has_room(rows_in_hand_, foreseen_, bytes);
}

dstd::Result<bool> GroupByOp::advance(bool has_waited) {
    // A wait has left its room in the promise.
    if (!has_waited) memory_->hold();
#if DFTRACER_UTILS_TEST_PROBES
    bool should_spill = false;
#endif
    while (true) {
        dstd::Optional<GroupWork> work;
        const auto price =
            [&]() -> dstd::Result<dstd::Optional<StepLoop::Ask>> {
            DFTRACER_UTILS_TRY(work, next_work());
            if (!work) return dstd::Optional<StepLoop::Ask>();
            return dstd::Optional<StepLoop::Ask>(memory_->ask_for(*work));
        };
        const auto got = memory_->loop().step(price, has_waited);
        if (!got) return got.error();
        if (!work) break;
        if (!*got) return false;
        has_waited = false;
        if (auto done = do_work(*work, **got); !done) return done.error();
        memory_->hold();
        if (work->kind == GroupWork::Kind::Output) return true;
#if DFTRACER_UTILS_TEST_PROBES
        if (work->kind == GroupWork::Kind::Fold)
            should_spill = memory_->ends_fold_with_spill();
        if (should_spill && partials_.empty()) {
            should_spill = false;
            auto wrote = spill();
            if (!wrote.has_value()) return wrote.error();
            group_by_probe().spills.fetch_add(1);
        }
#endif
    }
    if (can_write()) DFTRACER_UTILS_TRY_VOID(memory_->loop().answer_request());
    return true;
}

dstd::Result<bool> GroupByOp::spill() {
    take_first();
    if (pass_.share != 0) {
        auto opened = open_sort();
        if (!opened) return opened.error();
        return true;
    }
    const bool wrote = base_ && agg_group_count(*base_) > 0;
    if (wrote) {
        auto spilled = spill_base();
        if (!spilled) return spilled.error();
        // A state with no group stays, as it has the types of the columns.
        drop_base();
        base_rows_ = partials_.empty() ? 0 : partial_rows_;
    }
    return wrote;
}

// A morsel of no row with the typed key and value columns, or false when the
// plan gives one of them no type.
bool GroupByOp::empty_input(Morsel& out) const {
    const dstd::Vector<Field>& fields = in_.typed;
    if (fields.empty()) return false;
    out.rows = 0;
    out.columns.resize(in_.columns.size());
    const auto bind = [&](int i) {
        const dstd::String& name = in_.columns[static_cast<std::size_t>(i)];
        const auto f =
            std::find_if(fields.begin(), fields.end(),
                         [&](const Field& g) { return g.name == name; });
        if (f == fields.end() || f->type.id == TypeId::Unknown) return false;
        auto column =
            null_column_of(*f, 0, "group_by", "the input has no rows");
        if (!column) return false;
        out.columns[static_cast<std::size_t>(i)] = std::move(*column);
        return true;
    };
    return std::all_of(key_idx_.begin(), key_idx_.end(), bind) &&
           std::all_of(value_idx_.begin(), value_idx_.end(), bind);
}

dstd::Result<void> GroupByOp::flatten(DataFrame& f) {
    for (Series& c : f.columns) {
        DFTRACER_UTILS_TRY(c, named("group_by", try_materialize(*c.handle())));
    }
    return {};
}

// Gives an input of no row a state with the types of its columns.
dstd::Result<void> GroupByOp::bind_no_rows() {
    if (any_morsel_ || spilled_) return {};
    if (typed_) {
        const std::int64_t first_row = 0;
        if (auto bound = bind_udafs(*typed_); !bound) return bound;
        return fold_in_turn(dstd::Span<const Morsel>(&*typed_, 1),
                            dstd::Span<const std::int64_t>(&first_row, 1),
                            [](std::size_t) { return dstd::Result<void>{}; });
    }
    // The state binds to the types the plan gives its columns, as the eager
    // group-by binds to the frame's.
    base_ = new_state();
    Morsel none;
    if (in_.dyn.empty() && empty_input(none)) return fold(*base_, none, 0);
    if (in_.keys.empty()) {
        const StateScope in_states(*states_);
        return agg_open_global_group(*base_);
    }
    return {};
}

// With dyn columns every piece finalizes under the names of all groups.
dstd::Result<DataFrame> GroupByOp::finalize(const AggState& st) const {
    const memory::detail::GrantedScope granted;
    DFTRACER_UTILS_TRY(DataFrame r, in_.dyn.empty()
                                        ? agg_finalize(st, in_.keys)
                                        : agg_finalize(st, in_.keys, layout_));
    DFTRACER_UTILS_TRY_VOID(flatten(r));
    return r;
}

dstd::Result<dstd::Optional<DataFrame>> GroupByOp::finish_next(
    std::int64_t rows) {
    const auto made = make_piece(rows, false);
    if (!made.has_value()) return made.error();
    if (!*made) dstd::fatal("group by: finish_next() cannot wait");
    return take_piece();
}

namespace {

// The rows of whole columns for `op`, the keys first and then the values, those
// of `computed` made for the rows at hand alone. A frame of no row gives one
// morsel, so the op sees the types. With `numbered` the row numbers are one
// more value.
class ColumnRows {
   public:
    ColumnRows(dstd::Span<const Series* const> keys,
               dstd::Span<const Series* const> values, const Computed& computed,
               GroupByOp& op, GroupMemory& memory, bool numbered)
        : computed_(computed),
          op_(op),
          memory_(memory),
          keys_(keys.size()),
          numbered_(numbered) {
        columns_.reserve(keys.size() + values.size());
        for (const dstd::Span<const Series* const> in : {keys, values})
            for (const Series* c : in)
                if (c) columns_.push_back(c->share());
        left_ = fold_rows(keys, values, &computed);
    }

    // Rows that memory refuses are asked for again once the rows in hand are
    // folded, once the groups are on disk, and then fewer of them.
    MorselResult next() {
        if (left_ == 0 && at_ >= 0) return dstd::Optional<Morsel>();
        at_ = std::max<std::int64_t>(at_, 0);
        std::int64_t rows = std::min(DEFAULT_BATCH_SIZE, left_);
        while (rows > 1 && copy_bytes(rows) > op_.batch_bytes()) rows /= 2;
        while (true) {
            auto m = take(rows);
            if (m) {
                at_ += m->rows;
                left_ -= m->rows;
                return dstd::Optional<Morsel>(std::move(*m));
            }
            if (m.error().condition() != dstd::Condition::OutOfMemory)
                return m.error();
            if (op_.has_rows()) {
                auto folded = op_.advance(false);
                if (!folded.has_value()) return folded.error();
                continue;
            }
            auto wrote = op_.spill();
            if (!wrote.has_value()) return wrote.error();
            if (*wrote) continue;
            if (rows < 2) return m.error();
            memory_.hold();
            rows /= 2;
        }
    }

   private:
    // What the next `n` rows take beside the columns.
    std::size_t copy_bytes(std::int64_t n) const {
        std::size_t bytes = 0;
        for (const Series& c : columns_)
            bytes = dstd::bits::add_sat(bytes, part_bytes(c, at_, n).bytes);
        return bytes;
    }

    // The next `n` rows, with a place for each value.
    dstd::Result<Morsel> take(std::int64_t n) {
        if (const std::size_t bytes = n > 0 ? copy_bytes(n) : 0; bytes != 0) {
            const auto room =
                memory_.loop().room(bytes, bytes, "copy rows", false);
            if (!room) return room.error();
        }
        Morsel out;
        out.rows = n;
        DFTRACER_UTILS_TRY(out.columns, part_of(columns_, at_, n));
        if (computed_.any()) {
            // A refusal of more than one row is asked again for fewer.
            auto made = computed_.windows->eval_admitted(at_, n, n < 2);
            if (!made) return made.error();
            for (std::size_t j = 0; j < made->size(); ++j)
                out.columns.insert(
                    out.columns.begin() +
                        static_cast<std::ptrdiff_t>(keys_ + computed_.slots[j]),
                    std::move((*made)[j]));
        }
        if (numbered_) {
            dstd::Vector<std::int64_t> rows(static_cast<std::size_t>(n));
            std::iota(rows.begin(), rows.end(), at_);
            out.columns.push_back(Series::flat_i64(rows.data(), n));
        }
        return out;
    }

    dstd::Vector<Series> columns_;
    const Computed& computed_;
    GroupByOp& op_;
    GroupMemory& memory_;
    std::size_t keys_;
    bool numbered_;
    // The row of the next pull, -1 before the first one.
    std::int64_t at_ = -1;
    std::int64_t left_ = 0;
};

}  // namespace

dstd::Result<DataFrame> group_columns(dstd::Span<const Series* const> keys,
                                      dstd::Span<const Series* const> values,
                                      dstd::Vector<AggSpec> specs,
                                      dstd::Span<const dstd::String> key_names,
                                      const AggComputed* computed,
                                      std::uint64_t budget) {
    g_group_columns_runs.fetch_add(1, std::memory_order_relaxed);
    const auto windows = compile_computed(computed);
    if (!windows) return windows.error();
    const bool in_order = budget != 0;
    if (!in_order) budget = spill_retry_budget(0);
    if (budget == 0) budget = memory::NO_SPILL_BUDGET;
    dstd::String first_row = "first row";
    if (in_order) {
        const auto taken = [&](const auto& name) { return name == first_row; };
        while (std::any_of(key_names.begin(), key_names.end(), taken) ||
               std::any_of(specs.begin(), specs.end(),
                           [&](const AggSpec& sp) { return taken(sp.out); }))
            first_row += '_';
        specs.push_back(AggSpec{
            AggOp::Min, static_cast<std::int32_t>(values.size()), first_row});
    }
    const auto memory = dstd::make_shared<GroupMemory>(budget, false);
    // The lists and the empty states are made with no way to fail, each at
    // worst on a heap page of its own.
    const auto start =
        memory->loop().room(WORKER_BYTES, WORKER_BYTES, "start", false);
    if (!start) return start.error();
    auto bound = GroupByOp::bind(key_names, values.size() + (in_order ? 1 : 0),
                                 std::move(specs), budget, memory);
    if (!bound) return bound.error();
    dstd::UniquePtr<GroupByOp> op = std::move(*bound);
    ColumnRows rows(keys, values, *windows, *op, *memory, in_order);
    for (bool more = true; more;) {
        auto m = rows.next();
        if (!m) return m.error();
        more = m->has_value();
        if (more && op->take(std::move(**m))) continue;
        auto folded = op->advance(false);
        if (!folded.has_value()) return folded.error();
    }
    exec::PartHolder parts(budget);
    while (true) {
        auto piece = op->finish_next();
        if (!piece) return piece.error();
        if (!*piece) break;
        auto added = parts.add(std::move(**piece));
        if (!added) return added.error();
    }
    const bool sorted = !in_order || !op->spilled();
    op.reset();
    auto out = exec::join_parts_now(parts.take(),
                                    [&memory] { return memory->check_stop(); });
    if (out && !sorted) out = sort_by(*out, first_row, false);
    if (out && in_order) {
        out->names.pop_back();
        out->columns.pop_back();
    }
    return out;
}

}  // namespace dftracer::utils::dataframe::ops
