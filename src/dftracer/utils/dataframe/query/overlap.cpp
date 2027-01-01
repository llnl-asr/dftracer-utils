// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/query/keyed_rows.h>
#include <dftracer/utils/dataframe/query/overlap.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <type_traits>

namespace dftracer::utils::dataframe::query {

namespace {

bool is_int64_safe(dataframe::TypeId t) {
    return t == dataframe::TypeId::Int8 || t == dataframe::TypeId::Int16 ||
           t == dataframe::TypeId::Int32 || t == dataframe::TypeId::Int64 ||
           t == dataframe::TypeId::Uint8 || t == dataframe::TypeId::Uint16 ||
           t == dataframe::TypeId::Uint32;
}

bool is_number(dataframe::TypeId t) {
    return is_int64_safe(t) || t == dataframe::TypeId::Uint64 ||
           t == dataframe::TypeId::Float32 || t == dataframe::TypeId::Float64;
}

template <class T>
struct Numbers {
    dstd::RawBuffer<T> value;
    dstd::RawBuffer<std::uint8_t> ok;
};

template <class T, class U>
void copy_column(const dataframe::Series& s, Numbers<T>& out) {
    const U* p = s.data<U>();
    for (std::int64_t i = 0; i < s.length(); ++i) {
        const auto at = static_cast<std::size_t>(i);
        out.ok[at] = !s.is_null(i);
        out.value[at] = static_cast<T>(p[at]);
    }
}

template <class T>
dstd::Result<Numbers<T>> read_numbers(const dataframe::Series& s,
                                      dstd::StringView what) {
    if (!is_number(s.type()))
        return common::make_error<"overlap: the {} is {}, not a number">(
            common::ErrorCode::InvalidArgument, what,
            dataframe::type_name(s.type()));
    const auto n = static_cast<std::size_t>(s.length());
    Numbers<T> out;
    DFTRACER_UTILS_TRY_VOID(out.value.try_resize(n));
    DFTRACER_UTILS_TRY_VOID(out.ok.try_resize(n));
    switch (s.type()) {
        case dataframe::TypeId::Int8:
            copy_column<T, std::int8_t>(s, out);
            break;
        case dataframe::TypeId::Int16:
            copy_column<T, std::int16_t>(s, out);
            break;
        case dataframe::TypeId::Int32:
            copy_column<T, std::int32_t>(s, out);
            break;
        case dataframe::TypeId::Int64:
            copy_column<T, std::int64_t>(s, out);
            break;
        case dataframe::TypeId::Uint8:
            copy_column<T, std::uint8_t>(s, out);
            break;
        case dataframe::TypeId::Uint16:
            copy_column<T, std::uint16_t>(s, out);
            break;
        case dataframe::TypeId::Uint32:
            copy_column<T, std::uint32_t>(s, out);
            break;
        case dataframe::TypeId::Uint64:
            copy_column<T, std::uint64_t>(s, out);
            break;
        case dataframe::TypeId::Float32:
            copy_column<T, float>(s, out);
            break;
        default:
            copy_column<T, double>(s, out);
            break;
    }
    return out;
}

template <class T>
T add_saturating(T a, T b) {
    if constexpr (std::is_floating_point_v<T>) {
        return a + b;
    } else {
        T r;
        if (!dstd::bits::add_overflow(a, b, &r)) return r;
        return b > 0 ? std::numeric_limits<T>::max()
                     : std::numeric_limits<T>::lowest();
    }
}

template <class T>
bool valid_interval(T start, T duration, bool ok) {
    if (!ok) return false;
    if constexpr (std::is_floating_point_v<T>)
        if (std::isnan(start) || std::isnan(duration)) return false;
    return duration >= 0;
}

// One frame's intervals as numbers; a row that cannot match has ok == 0.
template <class T>
struct Intervals {
    dstd::RawBuffer<T> start;
    dstd::RawBuffer<T> duration;
    dstd::RawBuffer<std::uint8_t> ok;
};

template <class T>
dstd::Result<Intervals<T>> read_intervals(const OverlapColumns& c) {
    DFTRACER_UTILS_TRY(Numbers<T> s, read_numbers<T>(c.start, "start"));
    DFTRACER_UTILS_TRY(Numbers<T> d, read_numbers<T>(c.duration, "duration"));
    if (s.value.size() != d.value.size())
        dstd::fatal("overlap: start and duration differ in length");
    for (std::size_t i = 0; i < s.value.size(); ++i) {
        if constexpr (std::is_floating_point_v<T>) d.value[i] *= c.scale;
        s.ok[i] = valid_interval<T>(s.value[i], d.value[i], s.ok[i] && d.ok[i]);
    }
    return Intervals<T>{std::move(s.value), std::move(d.value),
                        std::move(s.ok)};
}

dstd::Vector<const Series*> pointers(dstd::Span<const Series> columns) {
    dstd::Vector<const Series*> out;
    for (const Series& c : columns) out.push_back(&c);
    return out;
}

// The side rows of one key, by start, and a max-end tree over them. The left
// child of a node is the next one, and the right child follows the tree of the
// left one.
template <class T>
struct Item {
    T start;
    std::int64_t row;
};

template <class T>
class Group {
   public:
    Group(dstd::Span<const Item<T>> items, dstd::Span<const T> tree)
        : items_(items), tree_(tree) {}

    // Appends the side rows overlapping `[a, a + d)` to `out`, unordered.
    dstd::Result<void> matches(T a, T d, RowVector& out) const {
        const auto from = items_.begin();
        const auto first_after = std::partition_point(
            from, items_.end(),
            [&](const Item<T>& i) { return !(a < i.start); });
        const auto prefix = d > 0 ? first_after
                                  : std::partition_point(from, first_after,
                                                         [&](const Item<T>& i) {
                                                             return i.start < a;
                                                         });
        DFTRACER_UTILS_TRY_VOID(report(0, 0, items_.size(),
                                       static_cast<std::size_t>(prefix - from),
                                       a, out));
        if (!(d > 0)) return {};
        const T stop = add_saturating(a, d);
        const auto last = std::partition_point(
            first_after, items_.end(),
            [&](const Item<T>& i) { return i.start < stop; });
        for (auto i = first_after; i != last; ++i)
            DFTRACER_UTILS_TRY_VOID(out.try_push_back(i->row));
#if DFTRACER_UTILS_TEST_PROBES
        g_overlap_steps.fetch_add(
            static_cast<std::uint64_t>(last - first_after),
            std::memory_order_relaxed);
#endif
        return {};
    }

   private:
    // The items of `[lo, hi)` below `prefix` with an end after `a`.
    dstd::Result<void> report(std::size_t node, std::size_t lo, std::size_t hi,
                              std::size_t prefix, T a, RowVector& out) const {
#if DFTRACER_UTILS_TEST_PROBES
        g_overlap_steps.fetch_add(1, std::memory_order_relaxed);
#endif
        if (lo >= prefix || !(tree_[node] > a)) return {};
        if (hi - lo == 1) return out.try_push_back(items_[lo].row);
        const std::size_t mid = lo + (hi - lo) / 2;
        DFTRACER_UTILS_TRY_VOID(report(node + 1, lo, mid, prefix, a, out));
        return report(node + 2 * (mid - lo), mid, hi, prefix, a, out);
    }

    dstd::Span<const Item<T>> items_;
    dstd::Span<const T> tree_;
};

// Fills the tree of a Group whose items `[lo, hi)` end at `end(i)`. Gives the
// last of the ends.
template <class T, class End>
T build_tree(dstd::Span<T> tree, std::size_t lo, std::size_t hi,
             const End& end) {
    T last;
    if (hi - lo == 1) {
        last = end(lo);
    } else {
        const std::size_t mid = lo + (hi - lo) / 2;
        last = std::max(build_tree(tree.subspan(1), lo, mid, end),
                        build_tree(tree.subspan(2 * (mid - lo)), mid, hi, end));
    }
    return tree[0] = last;
}

template <class T>
dstd::Result<OverlapMatches> run(const OverlapColumns& rows,
                                 const OverlapColumns& side) {
    DFTRACER_UTILS_TRY(const Intervals<T> mine, read_intervals<T>(rows));
    DFTRACER_UTILS_TRY(const Intervals<T> theirs, read_intervals<T>(side));
    DFTRACER_UTILS_TRY(
        const KeyedRows by_key,
        keyed_rows(pointers(side.keys), theirs.start.size(),
                   [&](std::int64_t r) -> dstd::Result<bool> {
                       return theirs.ok[static_cast<std::size_t>(r)] != 0;
                   }));
    // The group of the rows [b, e) of `by_key` has the items [b, e) and the
    // tree nodes [2b, 2e).
    dstd::RawBuffer<Item<T>> items;
    DFTRACER_UTILS_TRY_VOID(items.try_resize(by_key.rows.size()));
    for (std::size_t i = 0; i < items.size(); ++i) {
        const std::int64_t r = by_key.rows[i];
        items[i] = {theirs.start[static_cast<std::size_t>(r)], r};
    }
    dstd::RawBuffer<T> trees;
    DFTRACER_UTILS_TRY_VOID(trees.try_resize(2 * items.size()));
    const auto of_group = [&](auto&& all, std::size_t k, std::size_t each) {
        const auto b = static_cast<std::size_t>(by_key.starts[k]);
        const auto e = static_cast<std::size_t>(by_key.starts[k + 1]);
        using Cell = std::remove_pointer_t<decltype(all.data())>;
        return dstd::Span<Cell>(all).subspan(each * b, each * (e - b));
    };
    for (std::size_t k = 0; k + 1 < by_key.starts.size(); ++k) {
        const auto of_key = of_group(items, k, 1);
        std::sort(of_key.begin(), of_key.end(),
                  [](const Item<T>& a, const Item<T>& b) {
                      return a.start != b.start ? a.start < b.start
                                                : a.row < b.row;
                  });
        build_tree(of_group(trees, k, 2), 0, of_key.size(), [&](std::size_t i) {
            return add_saturating(
                of_key[i].start,
                theirs.duration[static_cast<std::size_t>(of_key[i].row)]);
        });
    }

    OverlapMatches out;
    const std::size_t n = mine.start.size();
    DFTRACER_UTILS_TRY_VOID(out.offsets.try_reserve(n + 1));
    out.offsets.push_back(0);
    const dstd::Vector<const Series*> keys = pointers(rows.keys);
    dstd::String key;
    for (std::size_t i = 0; i < n; ++i) {
        bool has_key = mine.ok[i] != 0;
        if (has_key) {
            DFTRACER_UTILS_TRY(
                has_key, set_row_key(key, keys, static_cast<std::int64_t>(i)));
        }
        if (const std::int64_t id = has_key ? by_key.id_of(key) : -1; id >= 0) {
            const auto k = static_cast<std::size_t>(id);
            const Group<T> group(of_group(std::as_const(items), k, 1),
                                 of_group(std::as_const(trees), k, 2));
            const std::size_t from = out.rows.size();
            DFTRACER_UTILS_TRY_VOID(
                group.matches(mine.start[i], mine.duration[i], out.rows));
            std::sort(out.rows.begin() + from, out.rows.end());
        }
        out.offsets.push_back(static_cast<std::int64_t>(out.rows.size()));
    }
    return out;
}

}  // namespace

dstd::Result<OverlapMatches> overlap_matches(const OverlapColumns& rows,
                                             const OverlapColumns& side) {
    if (rows.keys.size() != side.keys.size())
        dstd::fatal("overlap: the key columns differ in count");
    const bool exact = rows.scale == 1 && side.scale == 1 &&
                       is_int64_safe(rows.start.type()) &&
                       is_int64_safe(rows.duration.type()) &&
                       is_int64_safe(side.start.type()) &&
                       is_int64_safe(side.duration.type());
    return exact ? run<std::int64_t>(rows, side) : run<double>(rows, side);
}

}  // namespace dftracer::utils::dataframe::query
