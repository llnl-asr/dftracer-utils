// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg/group_sample.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <bit>
#include <cmath>

namespace dftracer::utils::dataframe {

namespace {

template <class Count>
GroupSample count_groups(dstd::Span<const Count> group_rows) {
    GroupSample out;
    for (const Count rows : group_rows) {
        out.rows += static_cast<std::int64_t>(rows);
        out.seen += rows != 0;
        out.once += rows == 1;
        out.twice += rows == 2;
        out.thrice += rows == 3;
        out.top = std::max<std::uint64_t>(out.top, rows);
    }
    return out;
}

// The rows `row(0)` to `row(rows - 1)`, counted in a table of their hashes: no
// state, and no value read.
template <class Row>
dstd::Result<GroupSample> sample_hashes(dstd::Span<const KeyView> keys,
                                        std::int64_t rows, Row row) {
    const std::size_t cap = std::bit_ceil(static_cast<std::size_t>(rows) * 2);
    const unsigned shift = 64U - static_cast<unsigned>(std::countr_zero(cap));
    DFTRACER_UTILS_TRY(Scratch<std::uint64_t> slot,
                       Scratch<std::uint64_t>::try_make(cap, 0));
    DFTRACER_UTILS_TRY(Scratch<std::uint32_t> times,
                       Scratch<std::uint32_t>::try_make(cap, 0));
    for (std::int64_t i = 0; i < rows; ++i) {
        std::uint64_t h = 0;
        for (const KeyView& key : keys)
            h = dstd::hash::splitmix64(h ^ key.hash(row(i)));
        h |= 1;
        std::size_t at = static_cast<std::size_t>(h >> shift);
        while (slot[at] != 0 && slot[at] != h) at = (at + 1) & (cap - 1);
        slot[at] = h;
        ++times[at];
    }
    return count_groups(dstd::Span<const std::uint32_t>(times.data(), cap));
}

}  // namespace

GroupSample sample_of(dstd::Span<const std::uint64_t> group_rows) {
    return count_groups(group_rows);
}

bool reads_in_place(const Series& c) {
    const TypeId narrow = narrow_varwidth_type(c.type());
    return c.encoding() == Encoding::Flat ||
           (c.encoding() == Encoding::View &&
            (narrow == TypeId::String || narrow == TypeId::Binary));
}

dstd::Result<GroupSample> sample_groups(dstd::Span<const KeyView> keys,
                                        std::int64_t rows) {
    return sample_hashes(keys, rows, [](std::int64_t i) { return i; });
}

dstd::Result<GroupSample> sample_groups(dstd::Span<const Series* const> keys,
                                        dstd::Span<const std::int64_t> at) {
    const bool in_place =
        std::all_of(keys.begin(), keys.end(),
                    [](const Series* c) { return reads_in_place(*c); });
    dstd::Vector<Series> gathered;
    dstd::Vector<KeyView> views;
    gathered.reserve(in_place ? 0 : keys.size());
    views.reserve(keys.size());
    for (const Series* c : keys) {
        if (!in_place) {
            DFTRACER_UTILS_TRY(Series cells, try_take_flat(*c->handle(), at));
            if (!cells.valid())
                return common::make_error(common::ErrorCode::InvalidArgument,
                                          "a row of a key has no value");
            c = &gathered.emplace_back(std::move(cells));
        }
        views.emplace_back(*c).null_safe = true;
    }
    const auto rows = static_cast<std::int64_t>(at.size());
    if (!in_place) return sample_groups(views, rows);
    return sample_hashes(
        dstd::Span<const KeyView>(views), rows,
        [&](std::int64_t i) { return at[static_cast<std::size_t>(i)]; });
}

// Chao1: the groups seen, and those that the ones seen once suggest.
std::size_t estimate_groups(const GroupSample& sample, std::int64_t rows) {
    const auto once = static_cast<double>(sample.once);
    return static_cast<std::size_t>(std::min(
        static_cast<double>(rows),
        static_cast<double>(sample.seen) +
            once * once / (2.0 * (static_cast<double>(sample.twice) + 1))));
}

std::size_t estimate_hidden_groups(const GroupSample& sample, std::int64_t rows,
                                   bool is_most) {
    if (sample.rows == 0) return 0;
    const auto seen = static_cast<double>(sample.seen);
    const auto once = static_cast<double>(sample.once);
    const auto twice = static_cast<double>(sample.twice);
    const auto thrice = static_cast<double>(sample.thrice);
    // One sample of 20 that shows as many has fewer to expect.
    const auto least = [](double groups) {
        const double root = std::max(std::sqrt(groups) - 0.82, 0.0);
        return root * root;
    };
    const double pairs = is_most ? least(twice) : twice + 1.0;
    // Each row can open a group as often as one is alone in the sample.
    const double each =
        once / static_cast<double>(sample.rows) * static_cast<double>(rows);
    const double most = std::min(static_cast<double>(rows), seen + each);
    if (pairs == 0.0) return static_cast<std::size_t>(most);
    // Keys that show as many twice and three times show this many once. The
    // rest are keys of few rows, which busy ones would hide. A sample with none
    // three times cannot tell, so the most counts one, and a guess needs a
    // clear sign.
    const double threes = is_most ? thrice + 1.0 : least(thrice) / CLEARLY_MORE;
    const double busy =
        threes == 0.0 ? once
                      : std::min(once, 2.0 * twice * twice / (3.0 * threes));
    const double groups = seen + busy * busy / (2.0 * pairs) +
                          (1.0 - busy / std::max(once, 1.0)) * each;
    // Beside busy keys that is a low guess, and arrays that double take twice
    // as much for a few groups more.
    return static_cast<std::size_t>(
        std::min(most, busy < once ? CLEARLY_MORE * groups : groups));
}

}  // namespace dftracer::utils::dataframe
