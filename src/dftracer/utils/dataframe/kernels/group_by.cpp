// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/float_key.h>
#include <dftracer/utils/dataframe/internal/numeric_dispatch.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/kernels/group_by.h>
#include <dftracer/utils/dataframe/plugin_frame.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

constexpr std::int32_t MOST_VALUES = 5;

// The distinct keys of `k` as a FLAT column, row `first[g]` for group g. Text
// has 32-bit offsets, and the column is invalid for more bytes than those hold.
dstd::Result<Series> key_column(const dftu_series& k, const ValueIds& groups) {
    const std::size_t count = groups.first.size();
    const auto rows = static_cast<std::int64_t>(count);
    Series keys;
    if (is_string_column(k)) {
        DFTRACER_UTILS_TRY(auto texts,
                           Scratch<dstd::StringView>::try_make(count, {}));
        std::size_t bytes = 0;
        for (std::size_t g = 0; g < count; ++g)
            if (str_at(&k, groups.first[g], texts[g])) bytes += texts[g].size();
        if (needs_wide_offsets(bytes)) return Series{};
        DFTRACER_UTILS_TRY(
            keys, try_text_column<dstd::StringView>(
                      narrow_varwidth_type(k.type), {texts.data(), count}));
    } else {
        const std::size_t width =
            byte_width(k.type, k.fixed_size()).value_or(0);
        const bool is_bool = k.type == TypeId::Bool;
        const bool is_float = k.type == TypeId::Float16 ||
                              k.type == TypeId::Float32 ||
                              k.type == TypeId::Float64;
        DFTRACER_UTILS_TRY(
            BufferView cells,
            is_bool ? try_make_bitmap(rows) : try_make_buffer(count * width));
        std::uint8_t* const data = writable(cells);
        for (std::size_t g = 0; g < count; ++g) {
            std::uint8_t* const at = data + g * width;
            dstd::StringView cell;
            const bool has_value =
                key_at(&k, groups.first[g], width, is_bool, cell);
            if (is_bool) {
                if (has_value && cell[0] != '\0')
                    data[g >> 3] |= static_cast<std::uint8_t>(1u << (g & 7));
            } else if (has_value) {
                std::memcpy(at, cell.data(), width);
                if (is_float)
                    canonicalize_float(at, static_cast<unsigned>(width));
            } else {
                std::memset(at, 0, width);
            }
        }
        keys = flat_over(k.type, std::move(cells), rows);
        adopt_type_from(*keys.handle(), k);
    }
    if (groups.null_id >= 0) {
        DFTRACER_UTILS_TRY(BufferView valid,
                           try_make_buffer(buffer_bytes(TypeId::Bool, rows)));
        std::uint8_t* const bits = writable(valid);
        std::memset(bits, 0xff, valid.size());
        bits[groups.null_id >> 3] &=
            static_cast<std::uint8_t>(~(1u << (groups.null_id & 7)));
        keys.handle()->validity = std::move(valid);
        keys.handle()->null_count = 1;
    }
    return keys;
}

// A sum is in the 64-bit type of the sign of the values, or a double.
template <class T>
using SumOf = std::conditional_t<
    std::is_floating_point_v<T>, double,
    std::conditional_t<std::is_unsigned_v<T>, std::uint64_t, std::int64_t>>;

// The fold of the values of one group.
template <class T>
struct GroupCell {
    using Sum = SumOf<T>;

    Sum sum;
    std::int64_t count;
    // The times an integer sum left its type, up less down, for the mean.
    std::int64_t wraps;
    T min;
    T max;

    void add(T x) {
        if (count == 0)
            min = max = x;
        else
            widen(x, x);
        add_sum(static_cast<Sum>(x));
        ++count;
    }

    void merge(const GroupCell& other) {
        if (other.count == 0) return;
        if (count == 0) {
            *this = other;
            return;
        }
        widen(other.min, other.max);
        add_sum(other.sum);
        wraps += other.wraps;
        count += other.count;
    }

    double mean() const {
        if (count == 0) return 0.0;
        // An integer sum divides as it is, so the mean is rounded once.
        if constexpr (std::is_integral_v<T>)
            return rounded_mean(static_cast<dstd::int128_t>(sum) +
                                    static_cast<dstd::int128_t>(wraps) *
                                        (dstd::int128_t{1} << 64),
                                static_cast<std::uint64_t>(count));
        else
            return sum / static_cast<double>(count);
    }

   private:
    // A float folds as Series.min and max do, so the bits do not depend on the
    // row order.
    void widen(T low, T high) {
        if constexpr (std::is_floating_point_v<T>) {
            fold_min(min, low);
            fold_max(max, high);
        } else {
            min = std::min(min, low);
            max = std::max(max, high);
        }
    }

    void add_sum(Sum x) {
        if constexpr (std::is_floating_point_v<T>)
            sum += x;
        else if (dstd::bits::add_overflow(sum, x, &sum)) [[unlikely]]
            wraps += x > Sum{0} ? 1 : -1;
    }
};

// One fold for each range of rows of an integer column that is not FLAT. False,
// with nothing in `out`, for one that has to fold row by row.
template <class T>
bool fold_ranges(const dftu_series& v, dstd::Span<const std::int32_t> ids,
                 Scratch<GroupCell<T>>& out) {
    if constexpr (std::is_integral_v<T>) {
        constexpr std::int64_t GRAIN = BLOCK_GRAIN<T>;
        constexpr std::int64_t MOST_CELLS = std::int64_t{1} << 20;
        const RowBlock<T> block(v);
        const auto groups = static_cast<std::int64_t>(out.size());
        const std::int64_t ranges = (v.length + GRAIN - 1) / GRAIN;
        if (!block.usable() || groups == 0 || ranges <= 1 ||
            groups * ranges > MOST_CELLS)
            return false;
        auto made = Scratch<GroupCell<T>>::try_make(
            static_cast<std::size_t>(groups * ranges), {});
        if (!made) return false;
        GroupCell<T>* const cells = made->data();
        const GroupCell<T>* const all = each_block<T>(
            block, 0, v.length, static_cast<GroupCell<T>*>(nullptr),
            [&](GroupCell<T>*& part, std::int64_t from, std::int64_t count,
                const T* values, const std::uint8_t* valid, std::int64_t) {
                if (!part) part = cells + from / GRAIN * groups;
                for (std::int64_t i = 0; i < count; ++i)
                    if (bit_at(valid, i))
                        part[ids[static_cast<std::size_t>(from + i)]].add(
                            values[i]);
            },
            [groups](GroupCell<T>* a, GroupCell<T>* b) {
                if (!a || !b) return a ? a : b;
                for (std::int64_t g = 0; g < groups; ++g) a[g].merge(b[g]);
                return a;
            });
        std::copy_n(all, groups, out.data());
        return true;
    } else {
        return false;
    }
}

template <class C, class T, class Value>
dstd::Result<Series> value_column(const Scratch<GroupCell<T>>& groups,
                                  Value value) {
    DFTRACER_UTILS_TRY(BufferView data,
                       try_make_buffer(groups.size() * sizeof(C)));
    C* const out = reinterpret_cast<C*>(writable(data));
    for (std::size_t g = 0; g < groups.size(); ++g) out[g] = value(groups[g]);
    return flat_over(detail::type_id_of<C>(), std::move(data),
                     static_cast<std::int64_t>(groups.size()));
}

struct GroupColumns {
    Series keys;
    Series values[MOST_VALUES];
    std::int32_t value_count = 0;
};

// Folds the rows of each group and adds the column of each flag, in the order
// of the flags.
template <class T>
void aggregate(const dftu_series& v, IdVector& group_of, std::int32_t op_mask,
               std::int32_t max_values, dstd::Result<GroupColumns>& out) {
    using Cell = GroupCell<T>;
    auto made = Scratch<Cell>::try_make(
        static_cast<std::size_t>(out->keys.length()), {});
    if (!made) {
        out = made.error();
        return;
    }
    Scratch<Cell>& groups = *made;
    const dstd::Span<const std::int32_t> ids(group_of.data(), group_of.size());
    if (v.encoding == Encoding::Flat || !fold_ranges<T>(v, ids, groups)) {
        const ColumnCells<T> cells(v);
        const bool has_null = cells.maybe_null();
        cells.read([&](auto at) {
            for (std::int64_t i = 0; i < v.length; ++i)
                if (!has_null || cells.valid(i))
                    groups[static_cast<std::size_t>(
                               ids[static_cast<std::size_t>(i)])]
                        .add(at(i));
        });
    }
    group_of.release();
    const auto add = [&](std::int32_t flag, auto column) {
        if (!out || (op_mask & flag) == 0 || out->value_count >= max_values)
            return;
        dstd::Result<Series> values = column();
        if (values)
            out->values[out->value_count++] = std::move(*values);
        else
            out = values.error();
    };
    add(DFTU_REDUCE_SUM, [&] {
        return value_column<SumOf<T>>(groups,
                                      [](const Cell& c) { return c.sum; });
    });
    add(DFTU_REDUCE_MIN, [&] {
        return value_column<T>(groups, [](const Cell& c) { return c.min; });
    });
    add(DFTU_REDUCE_MAX, [&] {
        return value_column<T>(groups, [](const Cell& c) { return c.max; });
    });
    add(DFTU_REDUCE_COUNT, [&] {
        return value_column<std::int64_t>(
            groups, [](const Cell& c) { return c.count; });
    });
    add(DFTU_REDUCE_MEAN, [&] {
        return value_column<double>(groups,
                                    [](const Cell& c) { return c.mean(); });
    });
}

// The keys are invalid when the two columns cannot be grouped.
dstd::Result<GroupColumns> group_columns(const dftu_series& keys,
                                         const dftu_series& values,
                                         std::int32_t op_mask,
                                         std::int32_t max_values) {
    dstd::Result<GroupColumns> out = GroupColumns{};
    if (keys.length != values.length || values.type == TypeId::Bool ||
        values.type == TypeId::String || values.type == TypeId::Binary)
        return out;
    if (!is_orderable_type(keys.type)) {
        DFTRACER_UTILS_LOG_ERROR(
            "group_by: key type '{}' has no per-row value to group on",
            type_name(keys.type));
        return out;
    }
    Series flat;
    // value_ids numbers only a FLAT column of numbers in parallel.
    if (!is_string_column(keys) && (keys.encoding == Encoding::Selection ||
                                    keys.encoding == Encoding::Chunked)) {
        DFTRACER_UTILS_TRY(flat, try_materialize(keys));
    }
    const dftu_series& k = flat.valid() ? *flat.handle() : keys;
    ValueIds rows;
    DFTRACER_UTILS_TRY_VOID(need_value_ids(k, rows));
    DFTRACER_UTILS_TRY(out->keys, key_column(k, rows));
    if (!out->keys.valid()) return out;
    rows.first.release();
    flat = {};
    DFTRACER_UTILS_NUMERIC_DISPATCH(values.type, aggregate, values, rows.ids,
                                    op_mask, max_values, out)
    return out;
}

}  // namespace

dstd::Result<DataFrame> group_by(const Series& keys, const Series& values,
                                 std::int32_t ops) {
    DFTRACER_UTILS_TRY(
        GroupColumns made,
        named("group_by", group_columns(*keys.handle(), *values.handle(), ops,
                                        MOST_VALUES)));
    DataFrame b;
    b.names.push_back(dstd::SharedString{"key"});
    b.columns.push_back(std::move(made.keys));
    struct Named {
        std::int32_t flag;
        const char* name;
    };
    static const Named order[] = {{DFTU_REDUCE_SUM, "sum"},
                                  {DFTU_REDUCE_MIN, "min"},
                                  {DFTU_REDUCE_MAX, "max"},
                                  {DFTU_REDUCE_COUNT, "count"},
                                  {DFTU_REDUCE_MEAN, "mean"}};
    std::int32_t idx = 0;
    for (const Named& o : order)
        if ((ops & o.flag) && idx < made.value_count) {
            b.names.push_back(dstd::SharedString{o.name});
            b.columns.push_back(std::move(made.values[idx++]));
        }
    return b;
}

}  // namespace dftracer::utils::dataframe

std::int32_t dftu_series_group_by(const dftu_series* keys,
                                  const dftu_series* values,
                                  std::int32_t op_mask, dftu_series** out_keys,
                                  dftu_series** out_values,
                                  std::int32_t max_values) {
    using namespace dftracer::utils::dataframe;
    const EntryName name("dftu_series_group_by");
    GroupColumns made =
        or_empty(group_columns(*keys, *values, op_mask, max_values));
    *out_keys = made.keys.release();
    for (std::int32_t i = 0; i < made.value_count; ++i)
        out_values[i] = made.values[i].release();
    return made.value_count;
}
