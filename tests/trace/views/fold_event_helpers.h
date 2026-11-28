// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_VIEWS_FOLD_EVENT_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_VIEWS_FOLD_EVENT_HELPERS_H
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <doctest/doctest.h>
#include <simdjson.h>

namespace fold_event_helpers {

inline dftracer::utils::trace::views::detail::FoldEvent extract_fold_event(
    simdjson::dom::element root, dftracer::utils::dstd::StringIntern& intern,
    bool needs_args,
    const dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>* extra =
        nullptr,
    bool capture_schema = false) {
    dftracer::utils::trace::views::detail::FoldEvent ev;
    dftracer::utils::trace::views::detail::extract_fold_event_into(
        ev, root, intern, needs_args, extra, capture_schema);
    return ev;
}

inline dftracer::utils::dstd::String padded(dftracer::utils::dstd::String s) {
    s.resize(s.size() + simdjson::SIMDJSON_PADDING, '\0');
    return s;
}

inline dftracer::utils::dstd::Vector<
    dftracer::utils::trace::views::detail::FoldEvent>
events_of(
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::String> lines,
    dftracer::utils::dstd::StringIntern& intern) {
    dftracer::utils::dstd::Vector<
        dftracer::utils::trace::views::detail::FoldEvent>
        out;
    out.reserve(lines.size());
    simdjson::dom::parser parser;
    for (const auto& l : lines) {
        dftracer::utils::dstd::String buf = padded(l);
        auto doc = parser.parse(buf.data(), l.size(), false);
        REQUIRE_FALSE(doc.error());
        out.push_back(extract_fold_event(doc.value_unsafe(), intern, true));
    }
    return out;
}

}  // namespace fold_event_helpers

#endif
