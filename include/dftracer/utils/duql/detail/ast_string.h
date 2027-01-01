// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DUQL_DETAIL_AST_STRING_H
#define DFTRACER_UTILS_DUQL_DETAIL_AST_STRING_H

#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/duql/detail/ast.h>
#include <dftracer/utils/duql/detail/string_literal.h>

#include <cmath>
#include <cstddef>
#include <type_traits>
#include <variant>

// Header-only renderer from a query AST back to the DSL string. Inline and free
// of any non-inline dependency, so a plugin renders an Expr with include/ only
// and links nothing.
namespace dftracer::utils::duql {

namespace detail {

// Operator keyword for a like/regex MatchNode ("in" is handled separately since
// its serialization is literal-first).
inline const char* match_op_str(MatchOp op, bool negated) {
    switch (op) {
        case MatchOp::Like:
            return negated ? "not like" : "like";
        case MatchOp::Ilike:
            return negated ? "not ilike" : "ilike";
        case MatchOp::Regex:
            return negated ? "!~" : "~";
        case MatchOp::Iregex:
            return negated ? "!~*" : "~*";
        case MatchOp::Icontains:
            break;
    }
    return "??";
}

inline void string_to_string(dstd::String& os, dstd::StringView v) {
    os += quote_string(v);
}

inline void literal_to_string(dstd::String& os, const LiteralNode& lit) {
    std::visit(
        [&os](auto&& v) {
            using T = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<T, dstd::String>) {
                string_to_string(os, v);
            } else if constexpr (std::is_same_v<T, bool>) {
                os += v ? "true" : "false";
            } else if constexpr (std::is_same_v<T, std::int64_t> ||
                                 std::is_same_v<T, std::uint64_t>) {
                os += dstd::int_text(v);
            } else if constexpr (std::is_same_v<T, double>) {
                // The shortest text that reads back as `v`. The language has no
                // literal for the others, so their texts do not parse.
                if (!std::isfinite(v)) {
                    os += std::isnan(v) ? "null" : v < 0 ? "-1e999" : "1e999";
                    return;
                }
                const dstd::String text = dstd::double_text(v);
                os += text;
                // Digits alone would read as an integer above the int64 range,
                // which is an error.
                constexpr double INT64_END = 9223372036854775808.0;
                if (std::abs(v) >= INT64_END &&
                    text.find_first_of(".e") == dstd::String::npos)
                    os += ".0";
            }
        },
        lit.value);
}

inline void array_to_string(dstd::String& os, const ArrayNode& arr) {
    os += '[';
    dstd::fmt_append_join<", ">(
        os, arr.elements,
        [](dstd::String& o, const auto& el) { literal_to_string(o, el); });
    os += ']';
}

inline void node_to_string(dstd::String& os, const QueryNode& node) {
    std::visit(
        [&os](auto&& n) {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, CompareNode>) {
                os += field_text(n.field);
                os += ' ';
                os += compare_op_str(n.op);
                os += ' ';
                literal_to_string(os, n.value);
            } else if constexpr (std::is_same_v<T, InNode>) {
                os += field_text(n.field);
                os += " in ";
                array_to_string(os, n.values);
            } else if constexpr (std::is_same_v<T, NotInNode>) {
                os += field_text(n.field);
                os += " not in ";
                array_to_string(os, n.values);
            } else if constexpr (std::is_same_v<T, MatchNode>) {
                if (n.op == MatchOp::Icontains) {
                    string_to_string(os, n.pattern);
                    os += n.negated ? " not in " : " in ";
                    os += field_text(n.field);
                } else {
                    os += field_text(n.field);
                    os += ' ';
                    os += match_op_str(n.op, n.negated);
                    os += ' ';
                    string_to_string(os, n.pattern);
                    if (n.escape) {
                        os += " escape ";
                        string_to_string(os, dstd::String(1, *n.escape));
                    }
                }
            } else if constexpr (std::is_same_v<T, AndNode> ||
                                 std::is_same_v<T, OrNode>) {
                os += '(';
                node_to_string(os, *n.left);
                os += std::is_same_v<T, AndNode> ? " and " : " or ";
                node_to_string(os, *n.right);
                os += ')';
            } else if constexpr (std::is_same_v<T, NotNode>) {
                os += "not (";
                node_to_string(os, *n.operand);
                os += ')';
            } else if constexpr (std::is_same_v<T, ExprLeaf>) {
                os += n.text;
            }
        },
        node.data);
}

/// Human-readable string for a CompareOp (e.g., "==", "!=").
inline const char* compare_op_str(CompareOp op) {
    switch (op) {
        case CompareOp::Eq:
            return "==";
        case CompareOp::Ne:
            return "!=";
        case CompareOp::Gt:
            return ">";
        case CompareOp::Lt:
            return "<";
        case CompareOp::Ge:
            return ">=";
        case CompareOp::Le:
            return "<=";
    }
    return "??";
}

/// Serialize an AST back to query DSL string.
inline dstd::String to_string(const QueryNode& node) {
    dstd::String os;
    node_to_string(os, node);
    return os;
}

}  // namespace detail

}  // namespace dftracer::utils::duql

#endif  // DFTRACER_UTILS_DUQL_DETAIL_AST_STRING_H
