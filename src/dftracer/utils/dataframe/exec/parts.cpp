// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/heap_page.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::dataframe::exec {

namespace {

// Whether make_flat() and a join of flat parts can take each column.
bool can_join(dstd::Span<const Series> columns) {
    return std::ranges::all_of(columns, [](const Series& c) {
        return !is_nested(c.type()) && !c.handle()->labels &&
               (c.encoding() == Encoding::Flat ||
                c.encoding() == Encoding::View);
    });
}

// Views that are joined would stay views, which hold all the text of their
// parts. False when there is no room.
bool make_flat(dstd::Vector<Series>& columns) {
    for (Series& c : columns) {
        if (c.encoding() == Encoding::Flat) continue;
        auto flat = try_materialize(*c.handle());
        if (!flat) return false;
        flat->handle()->name = c.handle()->name;
        c = std::move(*flat);
    }
    return true;
}

bool is_in_file(const dftu_series& s) {
    // Texts that are all empty have only offsets there.
    return spill::is_in_part_file(s.data) ||
           spill::is_in_part_file(s.offsets) ||
           std::ranges::any_of(s.nested, [](const dftu_nested& n) {
               return is_in_file(*n.series);
           });
}

// Whether `a` and `b` have one type but for the width of the offsets of texts,
// and all their texts are FLAT.
bool is_same_but_width(const dftu_series& a, const dftu_series& b) {
    if (narrow_varwidth_type(a.type) != narrow_varwidth_type(b.type) ||
        !a.params.same(a.type, b.params))
        return false;
    if (a.type != b.type && !is_text_field_type(a.type)) return false;
    if (!is_nested(a.type) && !is_text_field_type(a.type)) return true;
    return a.encoding == Encoding::Flat && b.encoding == Encoding::Flat &&
           std::ranges::equal(a.nested, b.nested,
                              [](const dftu_nested& x, const dftu_nested& y) {
                                  return x.name == y.name &&
                                         is_same_but_width(*x.series,
                                                           *y.series);
                              });
}

// Gives the texts of `pieces`, which are is_same_but_width() and have no other
// owner, one width.
dstd::Result<void> meet_widths(dstd::Span<dftu_series* const> pieces,
                               const common::SpillFile::StopCheck& stop) {
    if (is_text_field_type(pieces.front()->type)) {
        dstd::Vector<dftu_series*> narrow;
        for (dftu_series* piece : pieces)
            if (!piece->wide_offsets()) narrow.push_back(piece);
        if (narrow.empty() || narrow.size() == pieces.size()) return {};
        const dstd::Vector<const dftu_series*> texts(narrow.begin(),
                                                     narrow.end());
        DFTRACER_UTILS_TRY(auto offsets,
                           spill::PartFile::widen_offsets(texts, stop));
        for (std::size_t i = 0; i < narrow.size(); ++i) {
            narrow[i]->offsets = std::move(offsets[i]);
            narrow[i]->type = wide_text_type(narrow[i]->type);
        }
        return {};
    }
    if (!is_nested(pieces.front()->type)) return {};
    for (std::size_t c = 0; c < pieces.front()->nested.size(); ++c) {
        dstd::Vector<dftu_series*> children;
        children.reserve(pieces.size());
        for (dftu_series* piece : pieces) {
            auto& child = piece->nested[c].series;
            child = adopt_series(new dftu_series(*child));
            children.push_back(child.get());
        }
        DFTRACER_UTILS_TRY_VOID(meet_widths(children, stop));
    }
    return {};
}

// The chunks of one column whose types differ, joined.
dstd::Result<Series> join_types(dstd::Vector<Series> chunks,
                                const common::SpillFile::StopCheck& stop) {
    const bool keeps_text =
        std::ranges::any_of(
            chunks, [](const Series& s) { return is_in_file(*s.handle()); }) &&
        std::ranges::all_of(chunks, [&](const Series& s) {
            return is_same_but_width(*chunks.front().handle(), *s.handle());
        });
    if (!keeps_text) return join_parts(lazy_internal::column_ptrs(chunks));
    dstd::Vector<dftu_series*> pieces;
    pieces.reserve(chunks.size());
    for (Series& s : chunks) {
        s = s.share();
        pieces.push_back(s.handle());
    }
    DFTRACER_UTILS_TRY_VOID(meet_widths(pieces, stop));
    return chunked_column(std::move(chunks));
}

}  // namespace

dstd::Result<void> PartHolder::add(DataFrame&& df, dstd::StringView who,
                                   std::int64_t place) {
    const std::uint64_t data = spill::columns_bytes(df.columns);
    const bool is_small = place < 0 && data < piece_bytes_ && !df.row_index &&
                          df.num_rows() > 0 && can_join(df.columns);
    if (!is_small ||
        (!small_.empty() &&
         !(small_.front().names == df.names &&
           spill::same_types(small_.front().columns, df.columns)))) {
        auto kept = keep_small(who);
        if (!kept) return kept;
    }
    if (!is_small) return keep(std::move(df), who, place);
    small_bytes_ += data + df.columns.size() * spill::PIECE_COLUMN_BYTES;
    small_.push_back(std::move(df));
    return small_bytes_ < small_most() ? dstd::Result<void>{} : keep_small(who);
}

bool PartHolder::join_small(dstd::Span<DataFrame> parts, std::uint64_t data) {
    if (parts.size() < 2) return true;
    dstd::Vector<const dstd::Vector<Series>*> pieces;
    pieces.reserve(parts.size());
    std::int64_t rows = 0;
    for (DataFrame& piece : parts) {
        if (!make_flat(piece.columns)) return false;
        pieces.push_back(&piece.columns);
        rows += piece.num_rows();
    }
    // Waking other threads costs more than so small a copy.
    const detail::SerialScope serial(true);
    // A null map takes a byte a row while it is made.
    auto joined = spill::join_flat(
        pieces, data + pieces.front()->size() * static_cast<std::size_t>(rows));
    if (!joined) return false;
    parts[0].columns = std::move(*joined);
    return true;
}

dstd::Result<void> PartHolder::keep_small(dstd::StringView who) {
    const bool joins = small_bytes_ >= small_most();
    small_bytes_ = 0;
    dstd::Vector<DataFrame> parts = std::exchange(small_, {});
    for (std::size_t from = 0, to = 0; from < parts.size(); from = to) {
        std::uint64_t data = 0;
        do {
            data += spill::columns_bytes(parts[to].columns);
        } while (++to < parts.size() && joins && data < piece_bytes_);
        const bool is_one = join_small(
            dstd::Span<DataFrame>(parts).subspan(from, to - from), data);
        for (std::size_t i = from; i < (is_one ? from + 1 : to); ++i) {
            auto kept = keep(std::move(parts[i]), who, -1);
            if (!kept) return kept;
        }
    }
    return {};
}

dstd::Result<void> PartHolder::keep(DataFrame&& df, dstd::StringView who,
                                    std::int64_t place) {
    std::uint64_t held = held_;
    if (counts_ && !file_)
        held = dstd::bits::add_sat<std::uint64_t>(
            held, spill::new_buffer_bytes(df.columns, seen_));
    if (!file_ && held > budget_) {
        is_over_budget_ = true;
        if (can_spill_()) {
            auto file = spill::PartFile::create();
            if (!file) return file.error();
            file_ = std::move(*file);
        } else {
            budget_ = memory::NO_SPILL_BUDGET;
        }
    }
    if (file_) {
        auto spilled = named(who, file_->append(df.columns));
        if (!spilled) return spilled.error();
        df.columns = std::move(*spilled);
    } else {
        held_ = held;
    }
    // A part of no rows only says types, so it stays with the one before it.
    if (df.num_rows() == 0 && !parts_.empty()) place = parts_.back().place;
    parts_.push_back({std::move(df), place});
    return {};
}

dstd::Vector<DataFrame> PartHolder::take() {
    small_bytes_ = 0;
    for (DataFrame& piece : std::exchange(small_, {}))
        parts_.push_back({std::move(piece), -1});
#ifdef DFTRACER_UTILS_EXPECTED_CHECKS
    dstd::Optional<bool> is_placed;
    for (const Part& part : parts_) {
        if (part.df.num_rows() == 0) continue;
        if (is_placed.value_or(part.place >= 0) != (part.place >= 0))
            dstd::fatal("collect: only some of the rows have a place");
        is_placed = part.place >= 0;
    }
#endif
    dstd::stable_sort(
        parts_.begin(), parts_.end(),
        [](const Part& a, const Part& b) { return a.place < b.place; });
    dstd::Vector<DataFrame> out;
    out.reserve(parts_.size());
    for (Part& part : parts_) out.push_back(std::move(part.df));
    parts_.clear();
    return out;
}

PartJoin::PartJoin(dstd::Vector<DataFrame> parts, ConcatPlan plan,
                   memory::Reservation room, StopCheck stop)
    : room_(std::move(room)),
      parts_(std::move(parts)),
      plan_(std::move(plan)),
      stop_(std::move(stop)) {
    out_.names = plan_.names();
    out_.columns.resize(out_.names.size());
    failed_.resize(out_.columns.size());
}

dstd::Result<PartJoin> PartJoin::make(dstd::Vector<DataFrame> parts,
                                      StopCheck stop) {
    // Room for a chunk of each part and column, with its first row, and two
    // lists of the parts for the column at hand.
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0 && !parts.empty()) {
        constexpr std::size_t CHUNK_BYTES =
            sizeof(dftu_series) + lazy_internal::SHARE_BLOCK_BYTES +
            sizeof(dftu_nested) + sizeof(std::int64_t);
        constexpr std::size_t LISTED_BYTES =
            sizeof(Series) + sizeof(dstd::SharedPtr<dftu_series>);
        const std::size_t need = dstd::bits::mul_sat(
            parts.size(),
            dstd::bits::add_sat(
                dstd::bits::mul_sat(parts.front().columns.size(), CHUNK_BYTES),
                LISTED_BYTES));
        // A few parts take less than what the limit keeps for small state.
        const bool asks = need > memory::detail::HEAP_PAGE_SIZE;
        if (asks) room = memory::detail::current_pool().try_reserve(need);
        if (asks && !room)
            return dstd::Unexpected(
                dstd::Error::from_format<"collect: no memory for {} bytes to "
                                         "join {} parts">(
                    dstd::Condition::OutOfMemory, need, parts.size()));
    }
    dstd::Vector<const DataFrame*> ptrs;
    ptrs.reserve(parts.size());
    for (const DataFrame& p : parts) ptrs.push_back(&p);
    auto plan = ConcatPlan::make(ptrs, concat_how_for(parts));
    if (!plan) return plan.error();
    return PartJoin(std::move(parts), std::move(*plan), std::move(room),
                    std::move(stop));
}

void PartJoin::join(std::size_t c) {
    auto chunks = plan_.chunks(c);
    if (!chunks) {
        failed_[c] = chunks.error();
        return;
    }
    const bool is_one_type = std::ranges::all_of(*chunks, [&](const Series& s) {
        return s.data_type() == chunks->front().data_type();
    });
    auto column = is_one_type ? chunked_column(std::move(*chunks))
                              : join_types(std::move(*chunks), stop_);
    if (column)
        out_.columns[c] = std::move(*column);
    else
        failed_[c] = column.error();
}

dstd::Result<DataFrame> PartJoin::finish() {
    for (auto& f : failed_)
        if (f) return *f;
    return std::move(out_);
}

dstd::Result<DataFrame> join_parts_now(dstd::Vector<DataFrame> parts,
                                       PartJoin::StopCheck stop) {
    if (parts.empty()) return DataFrame{};
    // Concat cannot rejoin a nested column, which a single part may carry.
    if (parts.size() == 1) return std::move(parts.front());
    auto made = PartJoin::make(std::move(parts), std::move(stop));
    if (!made) return made.error();
    for (std::size_t c = 0; c < made->num_columns(); ++c) made->join(c);
    return made->finish();
}

dstd::Result<DataFrame> join_held(PartHolder held, dstd::StringView who) {
    dstd::Vector<DataFrame> parts = held.take();
    if (held.is_over_budget() || parts.size() < 2)
        return join_parts_now(std::move(parts));
    dstd::Vector<const DataFrame*> each;
    each.reserve(parts.size());
    for (const DataFrame& p : parts) each.push_back(&p);
    return try_concat(who, each);
}

}  // namespace dftracer::utils::dataframe::exec
