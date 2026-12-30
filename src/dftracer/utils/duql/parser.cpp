// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/lower.h>
#include <dftracer/utils/duql/parser.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/duql/syntax/parser.h>

#include <algorithm>

namespace dftracer::utils::duql {

dstd::String DuqlError::format() const {
    dstd::String out = "duql parse error at line ";
    out += dstd::int_text(line);
    out += ", column ";
    out += dstd::int_text(column);
    out += ":\n  ";
    out += source;
    out += "\n  ";
    out += indicator;
    out += "\n  ";
    out += message;
    out += '\n';
    return out;
}

dftracer::utils::dstd::Expected<detail::QueryNodePtr, DuqlError> parse(
    dstd::StringView input, const Params& params) {
    auto tree = duql::syntax::parse(input);
    if (!tree) return dftracer::utils::dstd::Unexpected(tree.error());
    return duql::lower_filter(std::move(*tree), params, input);
}

dftracer::utils::dstd::Expected<detail::QueryNodePtr, DuqlError> parse(
    dstd::StringView input) {
    return parse(input, Params{});
}

dstd::StringView first_stage_after_filter(dstd::StringView text) {
    const auto tree = duql::syntax::parse(text);
    if (!tree || !tree->pipeline) return {};
    if (!tree->pipeline->sources.empty()) return "from";
    const auto& stages = tree->pipeline->stages;
    for (std::size_t i = 0; i < stages.size(); ++i) {
        // A leading call, such as `exists(a)`, is a filter too.
        if (i == 0 &&
            (std::holds_alternative<duql::syntax::Where>(stages[i].node) ||
             std::holds_alternative<duql::syntax::Use>(stages[i].node)))
            continue;
        const dstd::StringView rest = text.substr(stages[i].span.offset);
        const auto end = std::ranges::find_if_not(
            rest, [](char c) { return dstd::is_ascii_alnum(c) || c == '_'; });
        return rest.substr(0, static_cast<std::size_t>(end - rest.begin()));
    }
    return {};
}

}  // namespace dftracer::utils::duql
