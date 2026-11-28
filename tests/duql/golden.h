// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DUQL_GOLDEN_H
#define DFTRACER_UTILS_TESTS_DUQL_GOLDEN_H

// Walks over the golden filter file, whose path each test gets as
// DUQL_GOLDEN_PATH, and over the trees of its filters.

#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/parser.h>
#include <doctest/doctest.h>
#include <simdjson.h>
#include <testing_utilities.h>

#include <type_traits>
#include <variant>

namespace duql_test {

/// Calls @p fn with each row of the golden filter file.
template <class Fn>
void for_each_golden_row(Fn&& fn) {
    const auto golden = dftracer::utils::dstd::fs::read_file(DUQL_GOLDEN_PATH);
    REQUIRE(golden.has_value());
    dftu_utils_test::LineStream in(*golden);
    simdjson::dom::parser json;
    for (dftracer::utils::dstd::String line; in.next(line);) {
        if (line.empty()) continue;
        simdjson::dom::element row;
        const simdjson::padded_string padded(line);
        REQUIRE(json.parse(padded).get(row) == simdjson::SUCCESS);
        fn(row);
    }
}

/// Calls @p fn with the text of each golden filter that the recorded parser
/// accepted.
template <class Fn>
void for_each_golden_filter(Fn&& fn) {
    for_each_golden_row([&](simdjson::dom::element row) {
        if (!row["ok"].get_bool().value()) return;
        const dftracer::utils::dstd::String text(row["q"].get_string().value());
        fn(dftracer::utils::dstd::StringView(text));
    });
}

/// Calls @p fn(node, value) for each node under @p node that is not an and, an
/// or or a not, where `value` is what the node holds.
template <class Fn>
void for_each_leaf(const dftracer::utils::duql::detail::QueryNode& node,
                   Fn&& fn) {
    std::visit(
        [&](const auto& n) {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<
                              T, dftracer::utils::duql::detail::AndNode> ||
                          std::is_same_v<
                              T, dftracer::utils::duql::detail::OrNode>) {
                for_each_leaf(*n.left, fn);
                for_each_leaf(*n.right, fn);
            } else if constexpr (std::is_same_v<
                                     T,
                                     dftracer::utils::duql::detail::NotNode>) {
                for_each_leaf(*n.operand, fn);
            } else {
                fn(node, n);
            }
        },
        node.data);
}

}  // namespace duql_test

#endif  // DFTRACER_UTILS_TESTS_DUQL_GOLDEN_H
