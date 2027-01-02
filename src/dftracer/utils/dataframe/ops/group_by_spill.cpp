// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/external_sort.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/quantile_lerp.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/try_reserve.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <iterator>
#include <limits>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {
std::atomic<std::uint64_t> group_by_spills_{0};
}  // namespace

std::uint64_t lazy_internal::group_by_spills() {
    return group_by_spills_.load(std::memory_order_relaxed);
}

namespace ops {

using namespace lazy_internal;

namespace {

// A piece of fewer bytes leaves joined with the next ones.
constexpr std::size_t MIN_PIECE_BYTES = std::size_t{64} << 10;

constexpr int GROUP_SPILL_MAX_DEPTH = 3;

constexpr std::size_t GROUP_SPILL_PARTS = 64;

// The most entries of its blob list that a part holds in memory. Older ones go
// to its file, so the lists of a long input stay small.
constexpr std::size_t MAX_HELD_BLOBS = 128;

// The room kept for a sort of a large part. With less it takes more passes.
constexpr std::uint64_t MIN_SORT_BYTES = std::uint64_t{1} << 20;

// The fewest values of a slice, whatever the room.
constexpr std::uint64_t MIN_SLICE_BYTES = 1024 * sizeof(double);

constexpr std::uint64_t MIN_PIECE_LIMIT = std::uint64_t{64} << 10;
constexpr std::uint64_t MAX_PIECE_LIMIT = std::uint64_t{4} << 20;

// The sorted records read at a time.
constexpr std::size_t SORTED_BLOCK = 1024;

int max_depth() {
#if DFTRACER_UTILS_TEST_PROBES
    if (const int set = group_by_probe().max_depth; set >= 0) return set;
#endif
    return GROUP_SPILL_MAX_DEPTH;
}

// The most bytes that the sorts of what the groups keep in a part of `bytes`
// bytes hold. A share near all of them would free nothing.
std::uint64_t sort_bytes(std::uint64_t budget, std::uint64_t bytes) {
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::uint64_t set = group_by_probe().sort_bytes) return set;
#endif
    return std::min(bytes / 4, std::max(budget / share::SMALL,
                                        std::min(budget / 2, MIN_SORT_BYTES)));
}

// The groups of a state in the order of their parts, as write_state() holds
// them.
std::size_t order_bytes(std::size_t groups) {
    return (groups + GROUP_SPILL_PARTS + 1) * sizeof(std::int64_t) + groups;
}

#if DFTRACER_UTILS_TEST_PROBES
struct WriteCount {
    WriteCount() {
        GroupByProbe& probe = group_by_probe();
        probe.states_written.fetch_add(1);
        const std::uint64_t now = probe.writing.fetch_add(1) + 1;
        probe.most_writing = std::max(probe.most_writing.load(), now);
    }
    ~WriteCount() { group_by_probe().writing.fetch_sub(1); }
    WriteCount(const WriteCount&) = delete;
    WriteCount& operator=(const WriteCount&) = delete;
};
#endif

}  // namespace

// Opens the split that the states of this pass go to.
dstd::Result<void> GroupByOp::open_split() {
    coro::BlockingRegion blocking;
    auto file = common::SpillFile::create(common::SpillFile::Name::Kept);
    if (!file) return file.error();
    pass_.split.file = dstd::to_shared_ptr(std::move(*file));
    pass_.split.parts.resize(GROUP_SPILL_PARTS);
    for (Part& part : pass_.split.parts) part.depth = pass_.part.depth + 1;
    return {};
}

dstd::Result<void> GroupByOp::append_blobs(
    dstd::Span<const dstd::String> blobs,
    dstd::Span<const dstd::Pair<std::size_t, Blob>> to) {
    common::SpillFile& file = *pass_.split.file;
    dstd::Vector<dstd::ByteView> blocks;
    blocks.reserve(blobs.size());
    for (const dstd::String& blob : blobs)
        blocks.emplace_back(blob.data(), blob.size());
    coro::BlockingRegion blocking;
    const auto at = file.append_blocks(blocks);
    if (!at) return at.error();
    std::uint64_t next = *at;
    for (std::size_t z = 0; z < blobs.size(); ++z) {
        Part& part = pass_.split.parts[to[z].first];
        if (part.blobs.size() == MAX_HELD_BLOBS) {
            const auto list = file.append(part.blobs.data(),
                                          part.blobs.size() * sizeof(Blob));
            if (!list) return list.error();
            part.lists.push_back(*list);
            part.blobs.clear();
        }
        Blob of = to[z].second;
        of.at = next;
        of.bytes = blobs[z].size();
        next += of.bytes;
        part.blobs.push_back(of);
        part.bytes += of.bytes;
        part.groups += of.groups;
    }
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().blobs_written.fetch_add(blobs.size());
#endif
    return {};
}

// Closes the split after its last write and lists its parts that hold groups.
dstd::Result<void> GroupByOp::close_split() {
    Split split = std::exchange(pass_.split, {});
    coro::BlockingRegion blocking;
    if (auto closed = split.file->close(); !closed) return closed;
    const auto before = static_cast<std::ptrdiff_t>(todo_.size());
    for (Part& part : split.parts) {
        if (part.blobs.empty() && part.lists.empty()) continue;
        part.file = split.file;
        todo_.push_back(std::move(part));
    }
    // The last one is merged first.
    const auto first = todo_.begin() + before;
    if (in_.range.step != 0) {
        std::reverse(first, todo_.end());
    } else if (first != todo_.end()) {
        // The largest is merged last, so the file is gone soon after a split of
        // it is written.
        std::iter_swap(first,
                       std::max_element(first, todo_.end(),
                                        [](const Part& a, const Part& b) {
                                            return a.bytes < b.bytes;
                                        }));
    }
    return {};
}

// The base is cut into hash parts, each appended to the file of the split as
// blobs, so equal keys from every flush end up in the same part and a part can
// later be merged in memory on its own.
dstd::Result<void> GroupByOp::spill_base() {
    const bool reads_rows = pass_.part.depth < 0;
    if (reads_rows) {
        forms_.add(*base_);
        if (auto met = forms_.check_types(*base_); !met) return met;
        if (auto meet = forms_.check_keys("group_by", in_.keys); !meet)
            return meet;
    }
    if (!pass_.split.file) {
        if (reads_rows && in_.range.step != 0) {
            const dstd::Vector<std::int64_t>& keys = base_->ikey_cols.front();
            const auto [least, most] =
                std::minmax_element(keys.begin(), keys.end());
            range_.first = *least;
            range_.last =
                std::max({range_.last, *most,
                          dstd::bits::add_sat(range_.first, in_.range.width)});
            pass_.part.span = range_;
        }
        if (auto opened = open_split(); !opened) return opened;
        if (reads_rows) {
            spilled_ = true;
            group_by_spills_.fetch_add(1, std::memory_order_relaxed);
        }
    }
    if (reads_rows) agg_dyn_layout_add(layout_, *base_);
    const AggState& state = *base_;
    const auto room = with_states(
        [&](StateBytes::States live) { return ask_write(state, live); });
    if (!room) return room.error();
    return write_state(*base_, *room);
}

// The most bytes of a piece that has more than one group, and of a slice that
// has more than one item, which is less where less room may be left to read it
// back.
std::uint64_t GroupByOp::piece_limit() const {
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::uint64_t set = group_by_probe().piece_limit) return set;
#endif
    return std::clamp(
        budget_ / share::SMALL, MIN_PIECE_LIMIT,
        shape_ && sort_count() != 0 ? MIN_SORT_BYTES : MAX_PIECE_LIMIT);
}

std::size_t GroupByOp::cells_of_group(bool is_light) const {
    std::size_t bytes = (is_light ? spec_bytes_.light : spec_bytes_.group) +
                        GROUP_KEY_BYTES + KEY_CELL_BYTES * in_.keys.size();
    if (!in_.dyn.empty())
        bytes += sizeof(dstd::Vector<DynCell>) + sizeof(DynLightCells) +
                 sizeof(dstd::Vector<DynSketchCell>);
    return bytes;
}

GroupByOp::WriteRoom GroupByOp::write_shape(const AggState& state) const {
    WriteRoom out;
    out.promise = &memory_->promise();
    out.limit = piece_limit();
    out.empty = spec_bytes_.empty + agg_name_bytes(state);
    out.group = cells_of_group(state.light_on);
    // An adapter makes the bytes of a state before it hands them over.
    if (agg_udaf_allocates(state)) out.copies = 3;
    return out;
}

// A state with one small group for each part, whose arrays double while it
// takes in one like it, and the write of it.
std::uint64_t GroupByOp::least_budget() const {
    const WriteRoom write = write_shape(*shape_);
    const std::uint64_t state =
        write.empty + GROUP_SPILL_PARTS * cells_of_group(true);
    return 4 * state + write.need(GROUP_SPILL_PARTS, state, 0, 0);
}

// The groups in part order, and one piece with its blob. `held` is what the
// states hold, `inner` its part outside the cells and `widest` the most of one
// group there.
std::size_t GroupByOp::WriteRoom::need(std::size_t groups, std::uint64_t held,
                                       std::uint64_t inner,
                                       std::uint64_t widest) const {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    const std::uint64_t all =
        std::max(held, add_sat<std::uint64_t>(mul_sat(group, groups), inner));
    const std::uint64_t piece = std::min(
        all,
        std::max(cut_at(limit, all), add_sat<std::uint64_t>(group, widest)));
    return add_sat(
        order_bytes(groups),
        mul_sat<std::size_t>(copies, add_sat<std::size_t>(empty, piece)));
}

// A piece can be a few times the mean part of a state, so most parts are one
// piece and a write takes far less than the state.
std::uint64_t GroupByOp::cut_at(std::uint64_t limit, std::uint64_t held) {
    constexpr std::uint64_t PIECES = GROUP_SPILL_PARTS / share::CHUNK;
    return std::min(limit, std::max(held / PIECES, MIN_SLICE_BYTES));
}

std::uint64_t GroupByOp::write_work(const Added& more) const {
    std::uint64_t groups = more.groups;
    const AggState* any = shape_.get();
    bool is_light = !more.settles;
    const auto count = [&](const AggStatePtr& st) {
        if (!st) return;
        groups += static_cast<std::uint64_t>(agg_group_count(*st));
        is_light = is_light && st->light_on;
        any = st.get();
    };
    for (const AggStatePtr& st : partials_) count(st);
    count(base_);
    if (groups == 0) return 0;
    if (pass_.share != 0) {
        const std::uint64_t work =
            dstd::bits::add_sat(sort_work(pass_.share, groups),
                                pass_.sort ? pass_.sort->list_bytes() : 0);
        return dstd::bits::sub_sat<std::uint64_t>(work, sort_held_bytes());
    }
    WriteRoom write = write_shape(*any);
    write.group = cells_of_group(is_light);
    return write.need(static_cast<std::size_t>(groups),
                      dstd::bits::add_sat(bytes_.held, more.bytes),
                      dstd::bits::add_sat(bytes_.blob_inner(), more.gain),
                      dstd::bits::add_sat(bytes_.most_piece(), more.gain));
}

// The room for the write of `state`, one of the `live` states: that of the
// promise, and what the smallest pieces lack beside it. With less room the
// pieces are smaller, down to the largest group, whose growing slots go out in
// slices.
dstd::Result<GroupByOp::WriteRoom> GroupByOp::ask_write(
    const AggState& state, StateBytes::States live) const {
    const std::size_t groups = agg_group_count(state);
    WriteRoom out = write_shape(state);
    StateBytes bytes;
    bytes.count(*states_, live, out.limit);
    if (agg_udaf_allocates(state)) {
        out.loose = bytes.loose;
        std::size_t owners = 0;
        for (const AggStatePtr& st : live)
            if (st) owners += static_cast<std::size_t>(agg_group_count(*st));
        out.loose_each = out.loose / std::max<std::size_t>(owners, 1);
    }
    out.total = std::max(bytes.held, dstd::bits::add_sat<std::uint64_t>(
                                         dstd::bits::mul_sat(out.group, groups),
                                         bytes.blob_inner()));
    out.limit = std::min(cut_at(out.limit, out.total), out.total);
    const auto need_of = [&] {
        out.spread = bytes.most_spread;
        return out.need(groups, bytes.held, bytes.blob_inner(),
                        dstd::bits::add_sat(bytes.piece, bytes.most_spread));
    };
    std::size_t need = need_of();
    // The limit of a piece with which the write takes the promise alone.
    const std::uint64_t each = dstd::bits::sub_sat<std::uint64_t>(
                                   out.promise->bytes(), order_bytes(groups)) /
                               out.copies;
    const std::uint64_t fits =
        dstd::bits::sub_sat<std::uint64_t>(each, out.empty);
    for (const std::uint64_t least : {MIN_PIECE_LIMIT, MIN_SLICE_BYTES}) {
        if (need > out.promise->bytes()) {
            out.limit = std::min(out.limit, std::max(fits, least));
            bytes.count(*states_, live, out.limit);
            need = need_of();
        }
#if DFTRACER_UTILS_TEST_PROBES
        group_by_probe().split_room = need;
#endif
        auto more = room_beside(out.promise, need);
        if (!more) continue;
        out.room = std::move(*more);
        return out;
    }
    return merge_out_of_memory(need);
}

// Appends the groups of `state` to the parts of the split: by a salted hash of
// the key, or with a KeyRange by the place of the key in the span of the pass.
// The span of a part is that of the keys it holds, so a gap between them,
// however wide, leaves no split with one part.
dstd::Result<void> GroupByOp::write_state(const AggState& state,
                                          const WriteRoom& room) {
    DFTRACER_UTILS_TRY_VOID(agg_check(state));
    const memory::detail::GrantedScope granted;
#if DFTRACER_UTILS_TEST_PROBES
    const WriteCount counted;
#endif
    const std::size_t groups = agg_group_count(state);
    const bool ranged = in_.range.step != 0;
    const KeySpan& span = pass_.part.span;
    dstd::Vector<Part>& to = pass_.split.parts;
    // Unsigned, as the distance of two keys can pass INT64_MAX.
    const auto place_of = [&](std::int64_t key) {
        return (static_cast<std::uint64_t>(key) -
                static_cast<std::uint64_t>(span.first)) /
               static_cast<std::uint64_t>(in_.range.step);
    };
    const std::uint64_t places = ranged ? place_of(span.last) : 0;
    const int shift = std::max(static_cast<int>(std::bit_width(places)) -
                                   std::countr_zero(GROUP_SPILL_PARTS),
                               0);
    // The part of group `g`, which then knows its key.
    const auto part_of = [&](std::size_t g) -> std::size_t {
        if (!ranged) {
            const std::uint64_t hash = agg_group_hash(state, g);
            const std::size_t p = dstd::hash::partition_of(
                hash, GROUP_SPILL_PARTS, to.front().depth);
            if (!to[p].hash) to[p].hash = hash;
            to[p].has_more |= *to[p].hash != hash;
            return p;
        }
        const std::int64_t key = state.ikey_cols.front()[g];
        const std::size_t p =
            key <= span.first ? 0 : std::min(place_of(key), places) >> shift;
        KeySpan& held = to[p].span;
        held.first = std::min(held.first, key);
        held.last = std::max(held.last, key);
        to[p].has_more = held.first < held.last;
        return p;
    };
    static_assert(GROUP_SPILL_PARTS <= 256);
    dstd::Vector<std::uint8_t> parts(groups);
    std::size_t ends[GROUP_SPILL_PARTS] = {};
    for (std::size_t g = 0; g < groups; ++g) {
        const std::size_t p = part_of(g);
        parts[g] = static_cast<std::uint8_t>(p);
        ++ends[p];
    }
    std::size_t before = 0;
    for (std::size_t& end : ends) before += std::exchange(end, before);
    dstd::Vector<std::int64_t> order(groups);
    // Each start becomes the end of its part.
    for (std::size_t g = 0; g < groups; ++g)
        order[ends[parts[g]]++] = static_cast<std::int64_t>(g);

    struct Piece {
        std::size_t part = 0;
        std::size_t begin = 0;
        std::size_t end = 0;
        // Of the state that it becomes, or of its blob when that is more.
        std::size_t bytes = 0;
        // One group whose growing slots go out in slices.
        bool is_sliced = false;
    };
    const bool has_inner = agg_has_inner(state);
    const auto groups_of = [&](std::size_t count) {
        Blob of;
        of.groups = count;
        of.cells = cells_of_group(state.light_on);
        return of;
    };
    const std::uint64_t longest =
        has_inner && state.n_qv == 0 ? agg_longest_inner(state) : 0;
    std::size_t at = 0;
    std::size_t part = 0;
    const auto cut = [&] {
        while (at == ends[part]) ++part;
        Piece piece{part, at, at, room.empty};
        if (longest != 0) {
            // Most parts are one piece, also when each group is as large as the
            // largest.
            const std::uint64_t most = dstd::bits::mul_sat<std::uint64_t>(
                ends[part] - at,
                room.group + room.loose_each + longest + room.spread);
            if (most <=
                dstd::bits::sub_sat<std::uint64_t>(room.limit, room.empty)) {
                piece.end = at = ends[part];
                piece.bytes += std::min(most, room.total);
                return piece;
            }
        }
        for (; piece.end < ends[part]; ++piece.end) {
            std::size_t bytes = room.group + room.loose_each;
            if (has_inner) {
                const auto g = static_cast<std::size_t>(order[piece.end]);
                const AggInner inner = agg_inner_bytes(state, g);
                piece.is_sliced = inner.copied > room.limit;
                bytes += inner.rest + agg_sketch_spill_bytes(state, g) +
                         (piece.is_sliced ? 0 : inner.copied);
            }
            const bool is_first = piece.end == piece.begin;
            if (!is_first &&
                (piece.is_sliced || piece.bytes + bytes > room.limit))
                break;
            piece.bytes += bytes;
            if (!piece.is_sliced) continue;
            ++piece.end;
            at = piece.end;
            return piece;
        }
        piece.is_sliced = false;
        at = piece.end;
        return piece;
    };

    const std::size_t in_order = order_bytes(groups);
    const auto blob_of = [&](const AggState& piece) {
        return agg_serialize_piece(piece, room.bytes(), in_order + room.loose);
    };
    // Whether `bytes` have the room of the write beside its order, and what
    // they lack is there.
    dstd::Optional<memory::Reservation> more;
    dstd::Optional<memory::Reservation> side_by_side;
    const auto has_room = [&](std::size_t bytes) {
        more =
            room_past(room.bytes() + (side_by_side ? side_by_side->bytes() : 0),
                      dstd::bits::add_sat(in_order, bytes));
        return more.has_value();
    };
    // The growing slots of one group. The first slice has the rest of the
    // group, so that it merges one time.
    const auto write_sliced = [&](const Piece& piece) -> dstd::Result<void> {
        const std::int64_t g = order[piece.begin];
        bool rest = true;
#if DFTRACER_UTILS_TEST_PROBES
        group_by_probe().sliced_groups.fetch_add(1);
#endif
        AggItems items;
        while (true) {
            const auto next = agg_next_items(state, static_cast<std::size_t>(g),
                                             items, room.limit);
            if (!next) return {};
            items = *next;
            const std::size_t need = dstd::bits::mul_sat(
                room.copies,
                (rest ? piece.bytes : room.empty + room.group) + items.bytes);
            if (!has_room(need)) return merge_out_of_memory(need);
            DFTRACER_UTILS_TRY(const AggStatePtr slice,
                               agg_extract_slice(state, g, items.slot,
                                                 items.begin, items.end, rest));
            rest = false;
            DFTRACER_UTILS_TRY(dstd::String blob, blob_of(*slice));
            const dstd::Pair<std::size_t, Blob> target{piece.part,
                                                       groups_of(1)};
            auto wrote = append_blobs({&blob, 1}, {&target, 1});
            if (!wrote) return wrote;
#if DFTRACER_UTILS_TEST_PROBES
            group_by_probe().slices.fetch_add(1);
#endif
        }
    };

    // Several pieces are made at once and written side by side while they stay
    // in a small share of the budget. No array says which group has the memory
    // of a UDAF.
    const std::uint64_t share = budget_ / share::SMALL;
    bool together = !state.has_udaf;
    std::size_t all = 0;
    if (together) {
        // A piece has one group at least.
        all = std::min<std::size_t>(
            share, dstd::bits::mul_sat<std::uint64_t>(
                       room.copies, dstd::bits::add_sat<std::uint64_t>(
                                        dstd::bits::mul_sat(groups, room.empty),
                                        room.total)));
#if DFTRACER_UTILS_TEST_PROBES
        group_by_probe().batch_room = all;
#endif
        side_by_side =
            room_past(room.bytes(),
                      dstd::bits::add_sat<std::size_t>(
                          in_order + all, parallel_threads() * WORKER_BYTES));
        together = side_by_side.has_value();
        if (!together) all = 0;
    }
    dstd::Vector<Piece> pieces;
    dstd::Vector<dstd::String> blobs;
    dstd::Vector<dstd::Result<void>> made;
    dstd::Vector<dstd::Pair<std::size_t, Blob>> targets;
    dstd::Optional<Piece> ahead;
    while (ahead || at < groups) {
        pieces.clear();
        std::size_t bytes = 0;
        while (ahead || at < groups) {
            if (!ahead) ahead = cut();
            const std::size_t sum = bytes + room.copies * ahead->bytes;
            if (!pieces.empty() &&
                (!together || sum > all || ahead->is_sliced ||
                 pieces.front().is_sliced))
                break;
            bytes = sum;
            pieces.push_back(*ahead);
            ahead.reset();
        }
        if (pieces.front().is_sliced) {
            auto wrote = write_sliced(pieces.front());
            if (!wrote) return wrote;
            continue;
        }
        if (bytes > all && !has_room(bytes)) return merge_out_of_memory(bytes);
        blobs.resize(pieces.size());
        made.resize(pieces.size());
#if DFTRACER_UTILS_TEST_PROBES
        std::atomic<std::uint64_t> bytes_made{0};
#endif
        const auto put = [&](const Piece& piece,
                             dstd::String& blob) -> dstd::Result<void> {
            DFTRACER_UTILS_TRY(
                const AggStatePtr some,
                agg_extract_groups(
                    state, dstd::Span<const std::int64_t>(order).subspan(
                               piece.begin, piece.end - piece.begin)));
            DFTRACER_UTILS_TRY(blob, blob_of(*some));
#if DFTRACER_UTILS_TEST_PROBES
            bytes_made.fetch_add(agg_approx_bytes(*some) + blob.capacity());
#endif
            return {};
        };
        const auto count = static_cast<std::int64_t>(pieces.size());
        const auto in_batch =
            static_cast<std::int64_t>(pieces.back().end - pieces.front().begin);
        parallel_for(count,
                     std::max<std::int64_t>(count * MERGE_GRAIN / in_batch, 1),
                     [&](std::int64_t b, std::int64_t e) {
                         for (auto z = static_cast<std::size_t>(b);
                              z < static_cast<std::size_t>(e); ++z)
                             made[z] = put(pieces[z], blobs[z]);
                     });
#if DFTRACER_UTILS_TEST_PROBES
        if (pieces.size() > 1) {
            GroupByProbe& probe = group_by_probe();
            probe.piece_batches.fetch_add(1);
            probe.batch_price =
                std::max<std::uint64_t>(probe.batch_price, bytes);
            probe.most_piece_bytes =
                std::max(probe.most_piece_bytes.load(), bytes_made.load());
        }
#endif
        targets.clear();
        for (std::size_t z = 0; z < pieces.size(); ++z) {
            if (!made[z]) return made[z];
            targets.emplace_back(pieces[z].part,
                                 groups_of(pieces[z].end - pieces[z].begin));
        }
        if (auto wrote = append_blobs(blobs, targets); !wrote) return wrote;
        blobs.clear();
    }
    return {};
}

std::uint64_t GroupByOp::batch_bytes() const {
    return std::max<std::uint64_t>(budget_ / share::SMALL, 1 << 16);
}

namespace {

// The rows of `pieces`, of `bytes` bytes, as one frame, or none when there is
// no room for it. The join only saves the column headers.
dstd::Optional<DataFrame> join_pieces(dstd::Span<const DataFrame> pieces,
                                      std::size_t bytes) {
    dstd::Vector<const dstd::Vector<Series>*> columns;
    for (const DataFrame& p : pieces) columns.push_back(&p.columns);
    auto joined = spill::join_flat(columns, bytes);
    if (!joined) return dstd::nullopt;
    DataFrame out;
    out.names = pieces.front().names;
    out.columns = std::move(*joined);
    return out;
}

// Whether a join of `a` and `b` changes no value. JSON makes the text next to
// it JSON too.
bool same_types(const DataFrame& a, const DataFrame& b) {
    return a.names == b.names && spill::same_types(a.columns, b.columns);
}

}  // namespace

// A reader that stops early leaves a piece that is an error unread.
GroupByOp::~GroupByOp() {
    for (const auto& piece : ready_) piece.discard();
    memory_->remove(*this);
#if DFTRACER_UTILS_TEST_PROBES
    base_.reset();
    partials_.clear();
    shape_.reset();
    if (states_) group_by_probe().left_bytes.fetch_add(state_bytes());
#endif
}

// Starts the walk over the next part.
dstd::Result<void> GroupByOp::open_pass() {
    pass_ = Pass{};
    pass_.part = std::move(todo_.back());
    todo_.pop_back();
    const Part& part = pass_.part;
    {
        coro::BlockingRegion blocking;
        auto in = common::SpillFile::Reader::open(part.file);
        if (!in) return in.error();
        pass_.in.emplace(std::move(*in));
    }
    // No split makes a part of one key smaller, but a sort does.
    const bool splits = part.depth < max_depth() && part.has_more;
    if (!splits && sort_count() != 0)
        pass_.share =
            std::max(std::min(sort_bytes(budget_, part.bytes), MIN_SORT_BYTES),
                     least_sort_bytes());
    can_write_ = splits || pass_.share != 0;
    return load_list();
}

// Once the entries at hand are read, loads the next ones of the blob list.
dstd::Result<void> GroupByOp::load_list() {
    Pass& pass = pass_;
    if (pass.next < pass.blobs.size() || pass.lists > pass.part.lists.size())
        return {};
    pass.next = 0;
    const std::size_t at = pass.lists++;
    if (at == pass.part.lists.size()) {
        pass.blobs = pass.part.blobs;
    } else {
        pass.blobs.resize(MAX_HELD_BLOBS);
        coro::BlockingRegion blocking;
        auto got = pass.in->read(pass.part.lists[at], pass.blobs.data(),
                                 pass.blobs.size() * sizeof(Blob));
        if (!got) return got;
    }
    for (const Blob& blob : pass.blobs) {
        if (blob.at < pass.end || blob.at > pass.in->end() ||
            blob.bytes > pass.in->end() - blob.at)
            return common::make_error<"group_by spill: corrupt part file">(
                common::ErrorCode::Io);
        pass.end = blob.at + blob.bytes;
    }
    return {};
}

std::size_t GroupByOp::blobs_ahead() const {
    std::uint64_t bytes = 0;
    std::size_t at = pass_.next;
    while (at < pass_.blobs.size() && bytes < batch_bytes()) {
        const Blob& blob = pass_.blobs[at++];
        // The cells can take several times the bytes of the blob.
        bytes += std::max(blob.bytes, dstd::bits::mul_sat<std::uint64_t>(
                                          blob.groups, blob.cells));
    }
    return at - pass_.next;
}

GroupByOp::Added GroupByOp::read_back(std::size_t count) const {
    Added out;
    out.bytes = count * spec_bytes_.empty;
    for (std::size_t z = 0; z < count; ++z) {
        const Blob& blob = pass_.blobs[pass_.next + z];
        out.add(
            {blob.groups,
             agg_read_bytes(blob.bytes, blob_growth_, blob.groups, blob.cells),
             dstd::bits::mul_sat<std::uint64_t>(blob.bytes, blob_growth_),
             blob.cells != cells_of_group(true)});
    }
    return out;
}

dstd::Optional<GroupWork> GroupByOp::read_work() const {
    const std::size_t count = blobs_ahead();
    if (count == 0) return dstd::nullopt;
    GroupWork work;
    work.what = "read groups back";
    work.kind = GroupWork::Kind::Read;
    work.least = price(read_back(1));
    work.want = std::max(work.least, price(read_back(count)));
    return work;
}

// Each blob into a partial of its own, as many as `bytes` cover.
dstd::Result<void> GroupByOp::read_blobs(std::uint64_t bytes) {
    std::size_t count = blobs_ahead();
    while (count > 1 && price(read_back(count)) > bytes) count /= 2;
#if DFTRACER_UTILS_TEST_PROBES
    const std::uint64_t most = read_back(count).bytes;
#endif
    dstd::Vector<dstd::String> raw(count);
    {
        coro::BlockingRegion blocking;
        const memory::detail::GrantedScope granted;
        for (dstd::String& blob : raw) {
            const Blob& stored = pass_.blobs[pass_.next++];
            DFTRACER_UTILS_TRY_VOID(dstd::try_reserve(blob, stored.bytes));
            blob.resize(stored.bytes);
            auto got = pass_.in->read(stored.at, blob.data(), blob.size());
            if (!got) return got;
#if DFTRACER_UTILS_TEST_PROBES
            GroupByProbe& probe = group_by_probe();
            probe.blobs_read.fetch_add(1);
            probe.longest_blob =
                std::max<std::uint64_t>(probe.longest_blob.load(), blob.size());
#endif
        }
    }
    const std::uint64_t before = state_bytes();
    // One more for the base in with_states().
    partials_.reserve(count + 1);
    partials_.resize(count);
    dstd::Vector<dstd::Optional<dstd::Error>> failed(count);
    auto load = [&](std::int64_t b, std::int64_t e) {
        const StateScope in_states(*states_);
        for (auto z = static_cast<std::size_t>(b);
             z < static_cast<std::size_t>(e); ++z) {
            auto state = agg_deserialize(raw[z], true, shape_.get());
            if (state) {
                partials_[z] = std::move(*state);
                partials_[z]->most_groups = pass_.part.groups;
            } else {
                failed[z] = state.error();
            }
            dstd::String().swap(raw[z]);
        }
    };
    // Under a hard cap the heap pages of the workers have their room too.
    dstd::Optional<memory::Reservation> workers;
    if (!serial_ && count > 1)
        workers = room_past(
            bytes, dstd::bits::add_sat<std::size_t>(
                       bytes, std::min<std::size_t>(count, parallel_threads()) *
                                  WORKER_BYTES));
    if (workers)
        parallel_for(static_cast<std::int64_t>(count), 1, load);
    else
        load(0, static_cast<std::int64_t>(count));
    for (auto& f : failed)
        if (f) return drop_partials(std::move(*f));
    count_partials(before);
#if DFTRACER_UTILS_TEST_PROBES
    if (state_bytes() > before + most)
        group_by_probe().reads_past_price.fetch_add(1);
#endif
    pass_.is_met = false;
    return load_list();
}

dstd::Optional<GroupWork> GroupByOp::meet_work() const {
    if (pass_.part.depth < 0 || pass_.is_met || pass_.split.file ||
        (!base_ && partials_.empty()))
        return dstd::nullopt;
    std::uint64_t bytes = base_ ? forms_.meet_bytes(*base_) : 0;
    for (const AggStatePtr& st : partials_)
        bytes =
            dstd::bits::add_sat<std::uint64_t>(bytes, forms_.meet_bytes(*st));
    GroupWork work;
    work.what = "bring the groups to one type";
    work.kind = GroupWork::Kind::Meet;
    work.least = work.want = price({0, bytes, bytes, bytes != 0});
    return work;
}

dstd::Result<void> GroupByOp::meet_states() {
    pass_.is_met = true;
    const std::uint64_t before = state_bytes();
    const auto meet = [&](const AggStatePtr& st) -> dstd::Result<void> {
        if (!st) return {};
        const StateScope in_states(*states_);
        return forms_.meet(*st);
    };
    if (auto met = meet(base_); !met) return met;
    for (const AggStatePtr& st : partials_)
        if (auto met = meet(st); !met) return met;
    const std::uint64_t now = state_bytes();
    partial_inner_ += dstd::bits::sub_sat<std::uint64_t>(now, before);
    read_states();
    return {};
}

bool GroupByOp::has_items() const {
    const AggState& st = *shape_;
    return st.n_set != 0 ||
           std::find(st.lst_k.begin(), st.lst_k.end(), 0U) != st.lst_k.end();
}

bool GroupByOp::sorts_items() const {
    return exec::CAN_MAP_FILES && has_items();
}

std::uint64_t GroupByOp::least_sort_bytes() const {
    std::uint64_t each = shape_->has_qv ? KeptSorter::least_bytes() : 0;
    if (shape_->n_occ != 0) each = std::max(each, PointSorter::least_bytes());
    if (sorts_items()) each = std::max(each, ItemSorter::least_bytes());
    return each * sort_count();
}

// The buffers of the sorts double until they have their share, and the merges
// keep to one share after that. The lists of the runs come on top.
std::uint64_t GroupByOp::sort_work(std::uint64_t share,
                                   std::uint64_t groups) const {
    using dstd::bits::mul_sat;
    const std::uint64_t counts =
        mul_sat<std::uint64_t>(shape_->n_qv * sizeof(std::size_t), groups);
    return dstd::bits::add_sat(
        mul_sat<std::uint64_t>(share, 2),
        mul_sat<std::uint64_t>(counts, AGG_GROWTH_COPIES + 1));
}

// No key of the part can go elsewhere, so what its groups keep leaves the state
// for a sort on disk, and so does that of each blob that is read later.
dstd::Result<void> GroupByOp::open_sort() {
    can_write_ = false;
    const auto groups = static_cast<std::uint64_t>(agg_group_count(*base_));
    const std::uint64_t least = least_sort_bytes();
    std::uint64_t share =
        std::max(sort_bytes(budget_, pass_.part.bytes), least);
    std::uint64_t leaves = 0;
    // Items that stay are in these bytes too.
    if (sorts_items() == has_items())
        for (std::size_t g = 0; g < groups; ++g)
            leaves += agg_inner_bytes(*base_, g).values;
    // The step that waits takes the room of what leaves too.
    const std::uint64_t waiting =
        dstd::bits::sub_sat(memory_->waiting(), leaves);
    dstd::Optional<memory::Reservation> room;
    while (true) {
        const bool is_least = share == least;
        const std::uint64_t work = sort_work(share, groups);
        room = room_beside(&memory_->promise(),
                           dstd::bits::add_sat(work, is_least ? 0 : waiting));
        if (room) break;
        if (is_least) return merge_out_of_memory(work);
        share = std::max(share / 2, least);
    }
    pass_.share = share;
    pass_.sort = dstd::make_unique<KeptSort>(share / sort_count(), *memory_);
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().sorted_parts.fetch_add(1);
#endif
    if (auto sorted = sort_values(); !sorted) return sorted;
    read_states();
    return {};
}

// Moves what the groups of the base keep into the sorts.
dstd::Result<void> GroupByOp::sort_values() {
    KeptSort& sort = *pass_.sort;
    base_->changed();
    sort.counts.resize(base_->qv.size());
    dstd::Vector<TypeId> set_types(base_->n_set, TypeId::String);
    for (std::size_t s = 0; s < base_->specs.size(); ++s)
        if (base_->spec_set[s] >= 0)
            set_types[static_cast<std::size_t>(base_->spec_set[s])] =
                agg_set_value_type(*base_, s);
    dstd::Result<void> added;
    std::uint32_t slot = 0;
    const auto take = [&](auto cells, std::size_t stride, std::size_t i) {
        auto& all = (*base_).*cells;
        using Cell = typename std::remove_cvref_t<decltype(all)>::value_type;
        const std::uint32_t number = slot++;
        for (std::size_t at = i; added && at < all.size(); at += stride) {
            const auto group = static_cast<std::uint32_t>(at / stride);
            if constexpr (std::is_same_v<Cell, dstd::Vector<double>>) {
                const Cell values = std::exchange(all[at], Cell{});
                for (const double v : values) {
                    added = sort.values.add({group, number, sortable_key(v)});
                    if (!added) return;
                }
                sort.counts[at] += values.size();
            } else if constexpr (std::is_same_v<Cell, AggState::OccDeltas>) {
                const Cell points = std::exchange(all[at], Cell{});
                for (const auto& [time, change] : points) {
                    added = sort.points.add({number, group, time, change});
                    if (!added) return;
                }
            } else if constexpr (std::is_same_v<Cell, ListItems>) {
                if (!sorts_items()) return;
                const Cell items = std::exchange(all[at], Cell{});
                for (const auto& [by, text] : items) {
                    const ItemWords words = agg_list_words(by);
                    added = sort.items.add(
                        {number, group, words.first, words.second, 0}, text);
                    if (!added) return;
                }
            } else {
                static_assert(std::is_same_v<Cell, AggState::StringSet>);
                if (!sorts_items()) return;
                const Cell items = std::exchange(all[at], Cell{});
                for (const dstd::String& text : items) {
                    const ItemWords words = agg_set_words(set_types[i], text);
                    added = sort.items.add({number | KeptItem::SET, group,
                                            words.first, words.second, 0},
                                           text);
                    if (!added) return;
                }
            }
        }
    };
    agg_each_growing(*base_, take);
    return added;
}

// The values of an aggregate that come from a sort.
struct GroupByOp::SortedColumn {
    dstd::Vector<double> cells;
    dstd::Vector<std::uint8_t> valid;

    void set(std::size_t g, double value) {
        cells[g] = value;
        valid[g >> 3] |= static_cast<std::uint8_t>(1U << (g & 7));
    }
};

std::uint64_t GroupByOp::sorted_read_bytes() const {
    constexpr std::size_t RECORD =
        std::max(sizeof(KeptPoint), sizeof(KeptValue) + sizeof(double));
    // A column is in memory two times while it gets its form.
    return dstd::bits::add_sat<std::uint64_t>(
        SORTED_BLOCK * RECORD,
        dstd::bits::mul_sat<std::uint64_t>(
            static_cast<std::uint64_t>(agg_group_count(*base_)),
            sizeof(double) + 1));
}

// The groups of the base, with what the sorts took read from them.
dstd::Result<dstd::Deque<DataFrame>> GroupByOp::finalize_sorted(
    std::uint64_t spare) {
    // The blobs are read, and the sorts have files of their own.
    pass_.in.reset();
    pass_.part.file.reset();
    auto out = finalize(*base_);
    if (!out) return out.error();

    const AggState& merged = *base_;
    const auto groups = static_cast<std::size_t>(agg_group_count(merged));
    const auto is_sorted = [&](std::size_t s) {
        return merged.spec_qv[s] >= 0 || merged.spec_occ[s] >= 0;
    };
    dstd::Vector<SortedColumn> columns(specs_.size());
    for (std::size_t s = 0; s < columns.size(); ++s) {
        if (!is_sorted(s)) continue;
        // It is empty, as the state gave its values to the sort.
        out->columns[in_.keys.size() + s] = Series{};
        columns[s].cells.resize(groups);
        columns[s].valid.resize((groups + 7) / 8);
    }
    if (merged.has_qv)
        if (auto read = read_quantiles(columns); !read) return read.error();
    if (merged.n_occ != 0)
        if (auto read = sweep_points(columns); !read) return read.error();
    for (std::size_t s = 0; s < columns.size(); ++s) {
        if (!is_sorted(s)) continue;
        out->columns[in_.keys.size() + s] = Series::flat_f64(
            columns[s].cells.data(), static_cast<std::int64_t>(groups),
            columns[s].valid.data());
        columns[s] = {};
    }
    dstd::Vector<Batches> items;
    if (sorts_items()) {
        DFTRACER_UTILS_TRY(items, read_items(*out, spare));
    }
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().sorted_runs.fetch_add(pass_.sort->values.runs() +
                                           pass_.sort->points.runs() +
                                           pass_.sort->items.runs());
#endif
    return in_ranges(std::move(*out), std::move(items));
}

dstd::Result<void> GroupByOp::read_quantiles(dstd::Span<SortedColumn> columns) {
    KeptSort& sort = *pass_.sort;
    const std::size_t slots = base_->n_qv;
    dstd::Vector<KeptValue> records(SORTED_BLOCK);
    dstd::Vector<double> values(SORTED_BLOCK);
    std::size_t left = 0;
    auto next = [&]() -> dstd::Result<dstd::Span<const double>> {
        auto got = sort.values.next(dstd::Span<KeptValue>(
            records.data(), std::min(left, records.size())));
        if (!got) return dstd::Unexpected(got.error());
        left -= *got;
        for (std::size_t i = 0; i < *got; ++i)
            values[i] = key_value(records[i].key);
        return dstd::Span<const double>(values.data(), *got);
    };
    dstd::Vector<dstd::Optional<double>> row(columns.size());
    for (std::size_t at = 0; at < sort.counts.size(); ++at) {
        left = sort.counts[at];
        if (left == 0) continue;
        std::fill(row.begin(), row.end(), dstd::nullopt);
        auto done = agg_finalize_sorted(*base_, at % slots, left, next, row);
        if (!done) return done;
        for (std::size_t s = 0; s < row.size(); ++s)
            if (row[s]) columns[s].set(at / slots, *row[s]);
    }
    return {};
}

dstd::Result<void> GroupByOp::sweep_points(dstd::Span<SortedColumn> columns) {
    const AggState& st = *base_;
    dstd::Vector<KeptPoint> block(SORTED_BLOCK);
    std::size_t count = block.size();
    std::size_t at = count;
    // The points of one group in one slot, which come next or are none.
    const auto sweep = [&](std::uint32_t slot,
                           std::uint32_t group) -> dstd::Result<DepthSweep> {
        DepthSweep out;
        while (true) {
            for (; at < count; ++at) {
                const KeptPoint& p = block[at];
                if (p.slot != slot || p.group != group) return out;
                out.add(p.time, p.change);
            }
            if (count < block.size()) return out;
            DFTRACER_UTILS_TRY(count, pass_.sort->points.next(block));
            at = 0;
        }
    };
    const std::int64_t groups = agg_group_count(st);
    dstd::Result<void> done;
    std::uint32_t slot = 0;
    agg_each_growing(st, [&](auto cells, std::size_t, std::size_t i) {
        using Cell =
            typename std::remove_cvref_t<decltype(st.*cells)>::value_type;
        const std::uint32_t number = slot++;
        if constexpr (std::is_same_v<Cell, AggState::OccDeltas>)
            for (std::int64_t g = 0; done && g < groups; ++g) {
                const auto depths =
                    sweep(number, static_cast<std::uint32_t>(g));
                if (!depths) {
                    done = dstd::Unexpected(depths.error());
                    return;
                }
                for (std::size_t s = 0; s < columns.size(); ++s)
                    if (st.spec_occ[s] == static_cast<int>(i))
                        columns[s].set(static_cast<std::size_t>(g),
                                       agg_occupancy(st, s, g, *depths));
            }
    });
    if (done && at < count)
        return common::make_error<"group_by: a sorted point has no group">(
            common::ErrorCode::Internal);
    return done;
}

// Gives the groups of the rows when none went to disk, else those of the next
// part that has some, and none after the last one. False when it waits.
dstd::Result<bool> GroupByOp::next_groups(dstd::Optional<DataFrame>& out,
                                          bool has_waited) {
    while (true) {
        if (output_.empty()) {
            const auto done = advance(has_waited);
            if (!done.has_value()) return done.error();
            if (!*done) return false;
        }
        has_waited = false;
        if (!output_.empty()) {
            out = std::move(output_.front());
            output_.pop_front();
            if (output_.empty() &&
                given_ == static_cast<std::size_t>(agg_group_count(*base_))) {
                pass_ = Pass{};
                drop_base();
            }
            return true;
        }
        if (base_ && !spilled_) {
            auto none = finalize(*base_);
            if (!none) return none.error();
            out = std::move(*none);
            drop_base();
            return true;
        }
        if (auto wrote = spill(); !wrote.has_value()) return wrote.error();
        drop_base();
        if (pass_.split.file)
            if (auto closed = close_split(); !closed) return closed.error();
        if (todo_.empty()) {
            pass_ = Pass{};
            return true;
        }
        if (auto opened = open_pass(); !opened) return opened.error();
    }
}

// Takes the groups of small parts up to the first part that cannot join them,
// which is large, of other column types or an error, and then that one. It
// stops once they hold `rows` groups.
dstd::Result<bool> GroupByOp::make_piece(std::int64_t rows, bool has_waited) {
    if (!std::exchange(finished_, true)) {
        if (auto bound = bind_no_rows(); !bound) return bound.error();
        if (!spilled_ && !base_) base_ = std::move(shape_);
    }
    while (ready_.empty() && small_bytes_ < MIN_PIECE_BYTES &&
           small_rows_ < rows) {
        dstd::Optional<DataFrame> groups;
        const auto made = next_groups(groups, has_waited);
        has_waited = false;
        if (!made.has_value()) {
            ready_.emplace_back(made.error());
            // Nothing follows an error.
            todo_.clear();
            partials_.clear();
            pass_ = Pass{};
            drop_base();
            break;
        }
        if (!*made) return false;
        if (!groups) break;
        const std::size_t size = spill::columns_bytes(groups->columns);
        // Such as a dyn column that has another type in this part.
        if (size >= MIN_PIECE_BYTES ||
            (!small_.empty() && !same_types(small_.front(), *groups))) {
            ready_.emplace_back(std::move(*groups));
            break;
        }
        small_rows_ += groups->num_rows();
        small_bytes_ +=
            size + groups->columns.size() * spill::PIECE_COLUMN_BYTES;
        for (const auto& name : groups->names) small_bytes_ += name.size();
        small_.push_back(std::move(*groups));
    }
    queue_small();
    return true;
}

// Puts the small pieces before the others, as one when that has room.
void GroupByOp::queue_small() {
    dstd::Optional<DataFrame> joined;
    if (small_.size() > 1) joined = join_pieces(small_, small_bytes_);
    if (joined) {
        ready_.emplace_front(std::move(*joined));
    } else {
        for (std::size_t z = small_.size(); z-- > 0;)
            ready_.emplace_front(std::move(small_[z]));
    }
    small_.clear();
    small_bytes_ = 0;
    small_rows_ = 0;
}

dstd::Result<dstd::Optional<DataFrame>> GroupByOp::take_piece() {
    if (ready_.empty()) return dstd::Optional<DataFrame>{};
    dstd::Result<DataFrame> piece = std::move(ready_.front());
    ready_.pop_front();
    if (!piece) return piece.error();
    return dstd::Optional<DataFrame>(std::move(*piece));
}

}  // namespace ops

}  // namespace dftracer::utils::dataframe
