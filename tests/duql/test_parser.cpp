// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/detail/ast.h>
#include <dftracer/utils/duql/parser.h>
#include <dftracer/utils/duql/syntax/parser.h>
#include <dftracer/utils/duql/syntax/tree.h>
#include <doctest/doctest.h>

using namespace dftracer::utils;

using namespace dftracer::utils::duql;

/// The node of type @p Node that @p node holds.
template <class Node>
static const Node& as_node(const duql::detail::QueryNode& node) {
    CHECK(std::holds_alternative<Node>(node.data));
    return std::get<Node>(node.data);
}

/// As @ref as_node, and ends the test when @p node holds another type.
template <class Node>
static const Node& require_node(const duql::detail::QueryNode& node) {
    REQUIRE(std::holds_alternative<Node>(node.data));
    return std::get<Node>(node.data);
}

TEST_CASE("parse - simple comparison") {
    auto result = parse(R"(cat == "POSIX")");
    REQUIRE(result.has_value());
    const auto& cmp = as_node<duql::detail::CompareNode>(**result);
    CHECK(cmp.field.path == "cat");
    CHECK(cmp.op == CompareOp::Eq);
    CHECK(std::get<dstd::String>(cmp.value.value) == "POSIX");
}

TEST_CASE("parse - and expression") {
    auto result = parse(R"(cat == "POSIX" and dur > 1000)");
    REQUIRE(result.has_value());
    CHECK(std::holds_alternative<duql::detail::AndNode>((*result)->data));
}

TEST_CASE("parse - or expression") {
    auto result = parse(R"(cat == "POSIX" or cat == "STDIO")");
    REQUIRE(result.has_value());
    CHECK(std::holds_alternative<duql::detail::OrNode>((*result)->data));
}

TEST_CASE("parse - not expression") {
    auto result = parse(R"(not cat == "POSIX")");
    REQUIRE(result.has_value());
    CHECK(std::holds_alternative<duql::detail::NotNode>((*result)->data));
}

TEST_CASE("parse - in expression") {
    auto result = parse(R"(cat in ["POSIX", "STDIO"])");
    REQUIRE(result.has_value());
    const auto& in = as_node<duql::detail::InNode>(**result);
    CHECK(in.field.path == "cat");
    CHECK(in.values.elements.size() == 2);
}

TEST_CASE("parse - not in expression") {
    auto result = parse(R"(cat not in ["POSIX"])");
    REQUIRE(result.has_value());
    CHECK(std::holds_alternative<duql::detail::NotInNode>((*result)->data));
}

TEST_CASE("parse - precedence: and binds tighter than or") {
    auto result = parse(R"(a == 1 or b == 2 and c == 3)");
    REQUIRE(result.has_value());
    // Should parse as: a == 1 or (b == 2 and c == 3)
    const auto& or_node = as_node<duql::detail::OrNode>(**result);
    CHECK(
        std::holds_alternative<duql::detail::CompareNode>(or_node.left->data));
    CHECK(std::holds_alternative<duql::detail::AndNode>(or_node.right->data));
}

TEST_CASE("parse - parenthesized grouping") {
    auto result = parse(R"((a == 1 or b == 2) and c == 3)");
    REQUIRE(result.has_value());
    const auto& and_node = as_node<duql::detail::AndNode>(**result);
    CHECK(std::holds_alternative<duql::detail::OrNode>(and_node.left->data));
}

TEST_CASE("parse - case-insensitive keywords") {
    auto result = parse(R"(a == 1 AND b == 2 OR c == 3)");
    REQUIRE(result.has_value());
    CHECK(std::holds_alternative<duql::detail::OrNode>((*result)->data));
}

TEST_CASE("parse - error reporting") {
    auto result = parse(R"(cat ==)");
    REQUIRE_FALSE(result.has_value());
    auto& err = result.error();
    CHECK(err.column == 6);
    auto formatted = err.format();
    CHECK(formatted.find("column 6") != dstd::String::npos);
}

TEST_CASE("to_string round-trip") {
    auto result = parse(R"(cat == "POSIX" and dur > 1000)");
    REQUIRE(result.has_value());
    auto str = to_string(**result);
    CHECK(str == R"((cat == "POSIX" and dur > 1000))");
}

TEST_CASE("parse - like / ilike / regex nodes") {
    for (const char* q :
         {R"(name like "%Send%")", R"(name ilike "%send%")", R"(name ~ "Send")",
          R"(name ~* "send")", R"(name !~ "Send")", R"(name not like "%x%")"}) {
        auto result = parse(q);
        REQUIRE_MESSAGE(result.has_value(), q);
        CHECK(std::holds_alternative<duql::detail::MatchNode>((*result)->data));
    }
}

TEST_CASE("parse - substring 'sub' in field") {
    auto result = parse(R"('send' in name)");
    REQUIRE(result.has_value());
    const auto& m = require_node<duql::detail::MatchNode>(**result);
    CHECK(m.field.path == "name");
    CHECK(m.op == MatchOp::Icontains);
    CHECK_FALSE(m.negated);
    CHECK(m.pattern == "send");
}

TEST_CASE("parse - substring 'sub' not in field") {
    auto result = parse(R"('send' not in name)");
    REQUIRE(result.has_value());
    auto& m = std::get<duql::detail::MatchNode>((*result)->data);
    CHECK(m.op == MatchOp::Icontains);
    CHECK(m.negated);
}

TEST_CASE("parse - field in [array] still membership") {
    auto result = parse(R"(name in ["a", "b"])");
    REQUIRE(result.has_value());
    CHECK(std::holds_alternative<duql::detail::InNode>((*result)->data));
}

TEST_CASE("parse - invalid regex reports error") {
    auto result = parse(R"(name ~ "(unclosed")");
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error().message.find("Invalid pattern") != dstd::String::npos);
}

TEST_CASE("to_string round-trip - patterns") {
    for (const char* q :
         {R"(name like "%Send%")", R"(name ilike "%s%")", R"(name ~ "Send")",
          R"(name ~* "s")", R"(name !~ "Send")", R"(name not like "%x%")",
          R"("send" in name)", R"("send" not in name)"}) {
        auto result = parse(q);
        REQUIRE_MESSAGE(result.has_value(), q);
        CHECK(to_string(**result) == q);
    }
}

TEST_CASE("parse - any(path) with every field operator round-trips") {
    for (const char* text :
         {R"(any(tags) == "a")", R"(any(tags) != "a")", "any(sizes) > 10",
          "any(sizes) <= 10", R"(any(tags) in ["a", "b"])",
          R"(any(tags) not in ["a", "b"])", R"(any(tags) like "a%")",
          R"(any(tags) ~ "^a")", R"("sub" in any(tags))",
          R"((any(tags) == "a" and not (x == 1)))"}) {
        auto ast = parse(text);
        INFO(dstd::String(text));
        CHECK_MESSAGE(ast.has_value(),
                      (ast ? dstd::String() : ast.error().format()));
        if (ast) CHECK(to_string(**ast) == text);
    }
    auto ast = parse(R"(any(args.tags) == "a")");
    REQUIRE(ast.has_value());
    const auto& cmp = std::get<duql::detail::CompareNode>((*ast)->data);
    CHECK(cmp.field.any);
    CHECK(cmp.field.path == "args.tags");
}

TEST_CASE("parse - a field named any still parses") {
    auto ast = parse("any == 1");
    REQUIRE(ast.has_value());
    const auto& cmp = std::get<duql::detail::CompareNode>((*ast)->data);
    CHECK_FALSE(cmp.field.any);
    CHECK(cmp.field.path == "any");
    CHECK_FALSE(parse("any( == 1").has_value());
    CHECK_FALSE(parse("any(tags == 1").has_value());
    CHECK(parse(R"("x" in any.tags)").has_value());
}

TEST_CASE("parse - a duql version too large to read is refused") {
    CHECK(parse("duql 0.0 x == 1").has_value());
    CHECK_FALSE(parse("duql 99999999999999999999.0 x == 1").has_value());
}

TEST_CASE("duql::detail::field_node reads the any form") {
    CHECK(duql::detail::field_node("any(tags)").any);
    CHECK(duql::detail::field_node("any(tags)").path == "tags");
    CHECK_FALSE(duql::detail::field_node("tags").any);
    CHECK_FALSE(duql::detail::field_node("any()").any);
    CHECK(duql::detail::field_text(duql::detail::field_node("any(a.b)")) ==
          "any(a.b)");
}

TEST_CASE("wildcard paths parse as flagged steps and round-trip") {
    for (const char* q :
         {"select a.*.b, c", "select args.*", "drop args.*.size, tmp",
          "unpivot m.*.count as k, v", "where any(args.*.size) > 1",
          "where all(a.*.b) == 0 and x * 2 > 1", "select a * b, a.b * 2"}) {
        INFO(q);
        auto a = duql::syntax::parse(q);
        REQUIRE_MESSAGE(a.has_value(),
                        (a ? dstd::String() : a.error().format()));
        auto b = duql::syntax::parse(duql::syntax::to_text(*a));
        REQUIRE(b.has_value());
        CHECK(duql::syntax::equal(*a, *b));
    }
    auto q = duql::syntax::parse("select a.*.b");
    REQUIRE(q.has_value());
    const auto& sel =
        std::get<duql::syntax::Select>(q->pipeline->stages.front().node);
    const auto& path =
        std::get<duql::syntax::Path>(sel.items.front().value->node);
    REQUIRE(path.steps.size() == 3);
    CHECK_FALSE(path.steps[0].wildcard());
    CHECK(path.steps[1].wildcard());
    CHECK_FALSE(path.steps[2].wildcard());
}

TEST_CASE("wildcard paths outside their places are syntax errors") {
    for (const char* q :
         {"select *", "select *.a", "select a.*.b + 1", "select 2 * a.*",
          "select a.*.b as x", "select x = a.*.b", "where a.*.b > 1",
          "where any(1 + a.*) > 1", "select a.*x", "derive y = a.*.b"})
        CHECK_MESSAGE(!duql::syntax::parse(q).has_value(), q);
}
