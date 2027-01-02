// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/value_writer.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fmt.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <utility>

// How the items of lists and sets leave their sort on disk as columns.
namespace dftracer::utils::dataframe::ops {

namespace {

// The items whose values are made at a time, and the bytes of their texts.
constexpr std::size_t BLOCK_ITEMS = 512;
constexpr std::size_t BLOCK_TEXT = std::size_t{16} << 10;
// What these take, with two copies of their values.
constexpr std::uint64_t BLOCK_BYTES =
    BLOCK_TEXT +
    BLOCK_ITEMS * (sizeof(dstd::StringView) + 2 * sizeof(std::uint64_t));

// The type of the column of spec `s`.
DataType column_type(const AggState& st, std::size_t s) {
    if (st.spec_lst[s] >= 0) return list_of(scalar(TypeId::String));
    if (!set_typed(st.specs[s])) return scalar(TypeId::String);
    return list_of(agg_set_item_type(st, s));
}

// The least room of its writer, and after that of the offsets in memory.
std::uint64_t column_bytes(const DataType& type, std::uint64_t groups) {
    const std::uint64_t rows =
        type.id == TypeId::List
            ? dstd::bits::mul_sat(groups + 1, ValueWriter::ROW_BYTES)
            : 0;
    return dstd::bits::add_sat(ValueWriter::least_bytes(type), rows);
}

// The column of one spec while its items come in order.
class ItemColumn {
   public:
    static dstd::Result<ItemColumn> make(const AggState& st, std::size_t spec,
                                         std::int64_t groups,
                                         std::uint64_t spare,
                                         ValueWriter::StopCheck stop) {
        const DataType type = column_type(st, spec);
        const std::uint64_t room = dstd::bits::add_sat(
            column_bytes(type, static_cast<std::uint64_t>(groups)), spare);
        DFTRACER_UTILS_TRY(
            ValueWriter out,
            ValueWriter::try_make(dstd::SharedString(st.specs[spec].out), type,
                                  groups, room, std::move(stop)));
        return ItemColumn(st, spec, type, std::move(out));
    }

    dstd::Result<void> add(dstd::StringView text) {
        if (form_ == Form::Texts) return out_.add_text(text);
        if (form_ == Form::Joined) {
            constexpr char SEPARATOR[] = {AGG_SET_SEP};
            if (std::exchange(has_item_, true))
                DFTRACER_UTILS_TRY_VOID(out_.add_text({SEPARATOR, 1}));
            return out_.add_text(text);
        }
        if (ends_.size() == BLOCK_ITEMS ||
            text_.size() + text.size() > BLOCK_TEXT)
            DFTRACER_UTILS_TRY_VOID(put_values());
        text_ += text;
        ends_.push_back(text_.size());
        return {};
    }
    dstd::Result<void> end_row() {
        DFTRACER_UTILS_TRY_VOID(put_values());
        has_item_ = false;
        return out_.end_row();
    }
    dstd::Result<dstd::Vector<Series>> finish() { return out_.finish(); }

   private:
    enum class Form : std::uint8_t { Texts, Joined, Values };

    ItemColumn(const AggState& st, std::size_t spec, const DataType& type,
               ValueWriter out)
        : st_(&st),
          spec_(spec),
          form_(type.id != TypeId::List                         ? Form::Joined
                : type.fields.front().type.id == TypeId::String ? Form::Texts
                                                                : Form::Values),
          out_(std::move(out)) {}

    dstd::Result<void> put_values() {
        if (ends_.empty()) return {};
        dstd::StringView texts[BLOCK_ITEMS];
        std::size_t from = 0;
        for (std::size_t i = 0; i < ends_.size(); ++i) {
            texts[i] = {text_.data() + from, ends_[i] - from};
            from = ends_[i];
        }
        DFTRACER_UTILS_TRY(const Series values,
                           agg_set_items(*st_, spec_, {texts, ends_.size()}));
        text_.clear();
        ends_.clear();
        return out_.add(values);
    }

    const AggState* st_;
    std::size_t spec_;
    Form form_;
    ValueWriter out_;
    bool has_item_ = false;
    // The items that wait, one after the other, and where each one ends.
    dstd::String text_;
    dstd::Vector<std::size_t> ends_;
};

// The group `g` of a result whose first columns are `keys`, for an error.
dstd::String group_name(dstd::Span<const Series> keys,
                        dstd::Span<const dstd::SharedString> names,
                        std::int64_t g) {
    dstd::String out;
    for (std::size_t k = 0; k < keys.size(); ++k) {
        dstd::fmt_append<"{}{} = ">(out, k == 0 ? "" : ", ", names[k].view());
        const auto cell = try_slice(*keys[k].handle(), g, 1);
        const Series text =
            cell ? try_cast(*cell, TypeId::String).value_or(Series{})
                 : Series{};
        if (text.length() == 0)
            out += '?';
        else if (text.is_null(0))
            out += "null";
        else
            out += text.string_at(0);
    }
    return out;
}

}  // namespace

GroupByOp::ItemsWork GroupByOp::items_work() const {
    ItemsWork out;
    if (!sorts_items()) return out;
    const AggState& st = *base_;
    const auto groups = static_cast<std::uint64_t>(agg_group_count(st));
    for (std::size_t s = 0; s < specs_.size(); ++s)
        if (st.spec_set[s] >= 0 ||
            (st.spec_lst[s] >= 0 &&
             st.lst_k[static_cast<std::size_t>(st.spec_lst[s])] == 0))
            out.least = dstd::bits::add_sat(
                out.least, column_bytes(column_type(st, s), groups));
    // A merge holds the longest text a few times, which its share may lack.
    out.least =
        dstd::bits::add_sat(out.least + BLOCK_BYTES,
                            dstd::bits::sub_sat(pass_.sort->items.floor_bytes(),
                                                pass_.share / sort_count()));
    out.want = dstd::bits::add_sat(out.least, budget_ / share::SMALL);
    return out;
}

dstd::Result<dstd::Vector<GroupByOp::Batches>> GroupByOp::read_items(
    const DataFrame& out, std::uint64_t spare) {
    const AggState& st = *base_;
    const std::int64_t groups = agg_group_count(st);
    // The specs that read one slot. The items of it come one time.
    struct Slot {
        std::uint32_t number;
        dstd::Vector<std::size_t> specs;
    };
    dstd::Vector<Slot> slots;
    std::uint32_t number = 0;
    agg_each_growing(st, [&](auto cells, std::size_t, std::size_t i) {
        using Cell =
            typename std::remove_cvref_t<decltype(st.*cells)>::value_type;
        constexpr bool IS_SET = std::is_same_v<Cell, AggState::StringSet>;
        const std::uint32_t at = number++;
        if constexpr (IS_SET || std::is_same_v<Cell, ListItems>) {
            Slot slot{IS_SET ? at | KeptItem::SET : at, {}};
            const dstd::Vector<int>& of = IS_SET ? st.spec_set : st.spec_lst;
            for (std::size_t s = 0; s < of.size(); ++s)
                if (of[s] == static_cast<int>(i)) slot.specs.push_back(s);
            if (!slot.specs.empty()) slots.push_back(std::move(slot));
        }
    });

    dstd::Vector<Batches> columns(specs_.size());
    // The place of the next item.
    std::size_t at = 0;
    std::int64_t row = 0;
    dstd::Optional<ItemColumn> column;
    const auto end_rows = [&](std::int64_t to) -> dstd::Result<void> {
        if (!column) {
            DFTRACER_UTILS_TRY(
                column, ItemColumn::make(st, slots[at].specs.front(), groups,
                                         spare / slots.size(), [this] {
                                             return memory_->check_stop();
                                         }));
        }
        for (; row < to; ++row) DFTRACER_UTILS_TRY_VOID(column->end_row());
        return {};
    };
    const auto end_slots = [&](std::uint32_t to) -> dstd::Result<void> {
        for (; at < slots.size() && slots[at].number < to; ++at) {
            DFTRACER_UTILS_TRY_VOID(end_rows(groups));
            DFTRACER_UTILS_TRY(const Batches made, column->finish());
            column.reset();
            row = 0;
            for (const std::size_t s : slots[at].specs)
                for (const Series& batch : made)
                    columns[s].push_back(batch.share());
        }
        return {};
    };
    const auto put = [&](const ItemOrder::Item& item) -> dstd::Result<void> {
        const KeptItem& of = item.record;
        DFTRACER_UTILS_TRY_VOID(end_slots(of.slot));
        if (at == slots.size() || slots[at].number != of.slot ||
            of.group < row || of.group >= groups)
            return common::make_error<"group_by: a sorted item has no group">(
                common::ErrorCode::Internal);
        DFTRACER_UTILS_TRY_VOID(end_rows(of.group));
        return column->add(item.text());
    };
    dstd::Result<void> done;
    DFTRACER_UTILS_TRY_VOID(
        pass_.sort->items.read_while([&](const ItemOrder::Item& item) {
            done = put(item);
            return done.has_value();
        }));
    if (done) done = end_slots(std::numeric_limits<std::uint32_t>::max());
    if (done) return columns;
    // The one that says that a list is too long.
    if (!done.error().is(dstd::Condition::InvalidArgument)) return done.error();
    const std::size_t keys = in_.keys.size();
    if (keys == 0)
        return dstd::Error::from_format<"group_by: {}">(
            dstd::Condition::InvalidArgument, done.error().c_str());
    return dstd::Error::from_format<"group_by: the group {}: {}">(
        dstd::Condition::InvalidArgument,
        group_name(dstd::Span<const Series>(out.columns).first(keys),
                   dstd::Span<const dstd::SharedString>(out.names).first(keys),
                   row),
        done.error().c_str());
}

dstd::Result<dstd::Deque<DataFrame>> GroupByOp::in_ranges(
    DataFrame out, dstd::Vector<Batches> columns) const {
    const std::size_t keys = in_.keys.size();
    const auto groups = static_cast<std::int64_t>(agg_group_count(*base_));
    dstd::Deque<DataFrame> frames;
    // Where a batch of some column starts, but the first one.
    dstd::Vector<std::int64_t> cuts;
    for (std::size_t s = 0; s < columns.size(); ++s) {
        std::int64_t start = 0;
        for (const Series& batch : columns[s]) {
            if (start != 0) cuts.push_back(start);
            start += batch.length();
        }
        if (columns[s].size() == 1)
            out.columns[keys + s] = std::move(columns[s].front());
    }
    if (cuts.empty()) {
        frames.push_back(std::move(out));
        return frames;
    }
    std::sort(cuts.begin(), cuts.end());

    const auto add_range = [&](std::int64_t from,
                               std::int64_t n) -> dstd::Result<void> {
        DataFrame range;
        range.names = out.names;
        range.columns.reserve(out.columns.size());
        for (std::size_t c = 0; c < out.columns.size(); ++c) {
            const Series* whole = &out.columns[c];
            std::int64_t at = from;
            if (c >= keys && c - keys < columns.size() &&
                columns[c - keys].size() > 1) {
                whole = columns[c - keys].data();
                while (at >= whole->length()) at -= (whole++)->length();
            }
            DFTRACER_UTILS_TRY(Series part, try_slice(*whole->handle(), at, n));
            range.columns.push_back(std::move(part));
        }
        frames.push_back(std::move(range));
        return {};
    };
    DFTRACER_UTILS_TRY(Scratch<std::int64_t> order, groups_of(*base_));
    if (in_.range.step != 0)
        std::sort(order.data(), order.data() + order.size(),
                  [&](std::int64_t x, std::int64_t y) {
                      return agg_key_cmp(*base_, x, *base_, y) < 0;
                  });
    for (std::int64_t i = 0; i < groups;) {
        const std::int64_t from = order.data()[i];
        const auto cut = std::upper_bound(cuts.begin(), cuts.end(), from);
        const std::int64_t end = cut == cuts.end() ? groups : *cut;
        std::int64_t n = 1;
        while (from + n < end && i + n < groups &&
               order.data()[i + n] == from + n)
            ++n;
        DFTRACER_UTILS_TRY_VOID(add_range(from, n));
        i += n;
    }
    return frames;
}

}  // namespace dftracer::utils::dataframe::ops
