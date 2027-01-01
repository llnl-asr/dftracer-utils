// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/join.h>  // gathered_bytes
#include <dftracer/utils/dataframe/ops/ops_common.h>

namespace dftracer::utils::dataframe::ops {

dstd::Result<JoinColumns> join_columns(const DataFrame& left,
                                       const DataFrame& right,
                                       dstd::Span<const std::size_t> skip,
                                       dstd::StringView who) {
    JoinColumns out;
    out.names.reserve(left.names.size() + right.names.size());
    out.names.assign(left.names.begin(), left.names.end());
    out.left.reserve(left.columns.size());
    out.right.reserve(right.columns.size());
    for (const Series& c : left.columns) out.left.push_back(c.share());
    for (std::size_t c = 0; c < right.columns.size(); ++c) {
        if (std::find(skip.begin(), skip.end(), c) != skip.end()) continue;
        dstd::SharedString name = right.names[c];
        auto taken = [&](dstd::StringView n) {
            return std::find(out.names.begin(), out.names.end(), n) !=
                   out.names.end();
        };
        if (taken(name)) {
            dstd::String suffixed{name.view()};
            suffixed += "_right";
            if (taken(suffixed))
                return invalid_argument<"{}: output column name collision: {}">(
                    who, suffixed);
            name = dstd::SharedString{suffixed};
        }
        out.names.push_back(std::move(name));
        out.right.push_back(right.columns[c].share());
    }
    return out;
}

dstd::Result<DataFrame> gather_joined(const JoinColumns& from,
                                      dstd::Span<const std::int64_t> left_rows,
                                      dstd::Span<const std::int64_t> right_rows,
                                      dstd::StringView who,
                                      exec::EagerWork& work) {
    using Piece = dstd::Optional<DataFrame>;
    const auto rows = static_cast<std::int64_t>(left_rows.size());
    const auto bytes_of = [&](std::int64_t at, std::int64_t n) {
        const auto b = static_cast<std::size_t>(at);
        const auto len = static_cast<std::size_t>(n);
        return std::uint64_t{dstd::bits::add_sat(
            gathered_bytes(from.left, left_rows.subspan(b, len)),
            gathered_bytes(from.right, right_rows.subspan(b, len)))};
    };
    const auto gather = [&](std::int64_t at,
                            std::int64_t n) -> dstd::Result<DataFrame> {
        DataFrame out;
        out.names = from.names;
        DFTRACER_UTILS_TRY(
            out.columns,
            named(who, try_take_all(from.left, left_rows.data() + at, n)));
        out.columns.reserve(from.names.size());
        const auto picks = right_rows.subspan(static_cast<std::size_t>(at),
                                              static_cast<std::size_t>(n));
        for (const Series& c : from.right) {
            DFTRACER_UTILS_TRY(Series column,
                               named(who, try_take(*c.handle(), picks)));
            out.columns.push_back(std::move(column));
        }
        return out;
    };
    constexpr dstd::StringView WHAT = "make its rows";
    const std::uint64_t whole = bytes_of(0, rows);
    if (whole <= work.left() || !work.can_stream()) {
        DFTRACER_UTILS_TRY_VOID(work.take(whole, WHAT));
        return gather(0, rows);
    }
    const std::uint64_t lists = work.data();
    const std::uint64_t share = work.piece_bytes();
    exec::PartHolder parts(dstd::bits::sub_sat(work.left(), share));
    const auto make = [&](std::int64_t at,
                          std::int64_t n) -> dstd::Result<Piece> {
        work.hold(lists + parts.held_bytes());
        const std::uint64_t bytes = bytes_of(at, n);
        if (bytes > share && n > 1) return Piece{};
        DFTRACER_UTILS_TRY_VOID(work.take(bytes, WHAT));
        DFTRACER_UTILS_TRY(DataFrame piece, gather(at, n));
        return Piece{std::move(piece)};
    };
    const auto most = static_cast<std::int64_t>(static_cast<double>(rows) *
                                                static_cast<double>(share) /
                                                static_cast<double>(whole));
    DFTRACER_UTILS_TRY_VOID(exec::add_slices(
        parts, rows, std::max<std::int64_t>(most, 1), who, make));
    return work.join(std::move(parts));
}

}  // namespace dftracer::utils::dataframe::ops
