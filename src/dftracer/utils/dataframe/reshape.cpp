// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/reshape.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <numeric>

namespace dftracer::utils::dataframe {

namespace {

// `n` rows of Int64, their cells to be written through the second.
dstd::Result<dstd::Pair<Series, std::int64_t*>> new_rows(std::int64_t n) {
    DFTRACER_UTILS_TRY(
        BufferView cells,
        try_make_buffer(static_cast<std::size_t>(n) * sizeof(std::int64_t)));
    Series out = flat_over(TypeId::Int64, std::move(cells), n);
    auto* const at =
        reinterpret_cast<std::int64_t*>(writable(out.handle()->data));
    return dstd::Pair<Series, std::int64_t*>(std::move(out), at);
}

}  // namespace

dstd::Result<RowNumbers> number_rows(dstd::Span<const Series> keys,
                                     bool sorted) {
    const std::int64_t n = keys.empty() ? 0 : keys.front().length();
    IdVector comb;
    RowVector first;
    for (const Series& key : keys)
        if (value_domain(key.type()) == ValueDomain::None)
            return invalid_argument<
                "unstack: a level of type '{}' has no value to compare">(
                type_name(key.type()));
    for (std::size_t c = 0; n > 0 && c < keys.size(); ++c) {
        DFTRACER_UTILS_TRY(
            const bool is_each_row,
            add_value_ids_column(*keys[c].handle(), c, n, comb, first));
        if (is_each_row) break;
    }
    const auto count = static_cast<std::int64_t>(first.size());
    DFTRACER_UTILS_TRY(auto ids, new_rows(n));
    DFTRACER_UTILS_TRY(auto firsts, new_rows(count));
    std::int64_t* const out = ids.second;
    if (!sorted || count < 2) {
        for (std::int64_t i = 0; i < n; ++i)
            out[i] = comb[static_cast<std::size_t>(i)];
        std::copy_n(first.data(), count, firsts.second);
        return RowNumbers{std::move(ids.first), std::move(firsts.first)};
    }
    DataFrame reps;
    dstd::Vector<dstd::String> names;
    for (std::size_t c = 0; c < keys.size(); ++c) {
        names.push_back(dstd::fmt<"k{}">(c));
        reps.names.emplace_back(dstd::StringView(names.back()));
        DFTRACER_UTILS_TRY(Series rep, try_take(*keys[c].handle(), first));
        reps.columns.push_back(std::move(rep));
    }
    DFTRACER_UTILS_TRY(auto group, new_rows(count));
    std::iota(group.second, group.second + count, std::int64_t{0});
    reps.names.emplace_back(dstd::StringView("g"));
    reps.columns.push_back(std::move(group.first));
    const std::uint8_t ascending[] = {0};
    const std::uint8_t nulls_first[] = {0};
    dstd::Result<DataFrame> ordered =
        reps.sort_by_multi(names, dstd::Span<const std::uint8_t>(ascending),
                           dstd::Span<const std::uint8_t>(nulls_first));
    if (!ordered) return ordered.error();
    const Series sorted_ids = ordered->column("g");
    DFTRACER_UTILS_TRY(const Series order,
                       try_materialize(*sorted_ids.handle()));
    const std::int64_t* old_of = order.data<std::int64_t>();
    DFTRACER_UTILS_TRY(auto rank, Scratch<std::int64_t>::try_make(
                                      static_cast<std::size_t>(count)));
    for (std::int64_t j = 0; j < count; ++j) {
        rank[static_cast<std::size_t>(old_of[j])] = j;
        firsts.second[j] = first[static_cast<std::size_t>(old_of[j])];
    }
    for (std::int64_t i = 0; i < n; ++i)
        out[i] =
            rank[static_cast<std::size_t>(comb[static_cast<std::size_t>(i)])];
    return RowNumbers{std::move(ids.first), std::move(firsts.first)};
}

dstd::Result<Series> unstack_positions(const Series& rows, const Series& cols,
                                       std::int64_t row_count,
                                       std::int64_t col_count) {
    if (row_count > 0 &&
        col_count > std::numeric_limits<std::int32_t>::max() / row_count)
        return invalid_argument<
            "Unstacked DataFrame is too big, causing int32 overflow">();
    DFTRACER_UTILS_TRY(const Series r, try_materialize(*rows.handle()));
    DFTRACER_UTILS_TRY(const Series c, try_materialize(*cols.handle()));
    const std::int64_t n = r.length();
    const std::int64_t* ri = r.data<std::int64_t>();
    const std::int64_t* ci = c.data<std::int64_t>();
    const std::int64_t cells = row_count * col_count;
    DFTRACER_UTILS_TRY(auto made, new_rows(cells));
    std::int64_t* const pos = made.second;
    std::fill_n(pos, cells, std::int64_t{-1});
    for (std::int64_t i = 0; i < n; ++i) {
        std::int64_t& cell = pos[ci[i] * row_count + ri[i]];
        if (cell >= 0)
            return invalid_argument<"unstack: two rows fill the same cell">();
        cell = i;
    }
    return std::move(made.first);
}

dstd::Result<dstd::Vector<Series>> unstack_columns(const Series& values,
                                                   const Series& positions,
                                                   std::int64_t row_count) {
    DFTRACER_UTILS_TRY(const Series p, try_materialize(*positions.handle()));
    const std::int64_t cells = p.length();
    DFTRACER_UTILS_TRY(
        const Series rows,
        try_take(*values.handle(),
                 dstd::Span<const std::int64_t>(
                     p.data<std::int64_t>(), static_cast<std::size_t>(cells))));
    DFTRACER_UTILS_TRY(const Series all, try_materialize(*rows.handle()));
    dstd::Vector<Series> out;
    if (row_count == 0) return out;
    out.reserve(static_cast<std::size_t>(cells / row_count));
    for (std::int64_t at = 0; at < cells; at += row_count) {
        DFTRACER_UTILS_TRY(Series column,
                           try_slice(*all.handle(), at, row_count));
        out.push_back(std::move(column));
    }
    return out;
}

dstd::Result<Series> dictionary_of(const Series& codes, const Series& values) {
    if (!codes.valid() || !values.valid() || !codes.is_flat() ||
        codes.type() != TypeId::Int32)
        return invalid_argument<
            "dictionary codes must be a flat Int32 column">();
    const dftu_series& c = *codes.handle();
    const std::int64_t n = c.length;
    const std::int64_t size = values.length();
    const auto* in = reinterpret_cast<const std::int32_t*>(c.data.data());
    const std::uint8_t* bits = c.validity.block() ? c.validity.data() : nullptr;
    auto is_valid = [&](std::int64_t i) {
        return bits == nullptr || ((bits[i >> 3] >> (i & 7)) & 1) != 0;
    };

    bool rewrite = false;
    for (std::int64_t i = 0; i < n; ++i) {
        const bool out_of_range = in[i] < 0 || in[i] >= size;
        if (!out_of_range) continue;
        if (is_valid(i) && in[i] >= size)
            return invalid_argument<
                "dictionary code {} is out of range for {} "
                "values">(in[i], size);
        rewrite = true;
    }
    // A dictionary child is FLAT: a lazy one (a selection) counts its nulls
    // only on demand, which a code lookup would miss, so it is made flat (a
    // copy). No values: every row is null (any valid code failed above), so
    // the dictionary is one null entry that no code may miss.
    Series dictionary;
    if (size == 0) {
        DFTRACER_UTILS_TRY(dictionary, try_null_column_like(values, 1));
        if (!dictionary.valid())
            return invalid_argument<
                "an empty dictionary of type '{}' cannot hold null rows">(
                type_name(values.type()));
        rewrite = true;
    } else {
        DFTRACER_UTILS_TRY(dictionary, try_materialize(*values.handle()));
        if (!dictionary.valid())
            return invalid_argument<
                "the values of a dictionary of type '{}' cannot be made "
                "flat">(type_name(values.type()));
    }

    auto* h = new dftu_series();
    Series out{h};
    adopt_type_from(*h, *dictionary.handle());
    h->encoding = Encoding::Dictionary;
    h->length = n;
    h->set_child(adopt_series(dictionary.release()));
    if (!rewrite) {
        h->data = c.data;
        h->validity = c.validity;
        h->null_count = c.null_count;
        return out;
    }
    DFTRACER_UTILS_TRY(auto kept, MarkedColumn<std::int32_t>::try_make(n, 0));
    for (std::int64_t i = 0; i < n; ++i) {
        if (is_valid(i) && in[i] >= 0 && in[i] < size) {
            kept[i] = in[i];
            kept.mark(i);
        }
    }
    const Series codes_out = std::move(kept).finish(TypeId::Int32);
    h->data = codes_out.handle()->data;
    h->validity = codes_out.handle()->validity;
    h->null_count = codes_out.handle()->null_count;
    return out;
}

}  // namespace dftracer::utils::dataframe
