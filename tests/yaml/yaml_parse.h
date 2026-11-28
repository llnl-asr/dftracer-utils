// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_YAML_PARSE_H
#define DFTRACER_UTILS_TESTS_YAML_PARSE_H

#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/yaml/document.h>
#include <doctest/doctest.h>

#include <utility>

namespace dftu_yaml_test {

inline dftracer::utils::yaml::Document must_parse(
    dftracer::utils::dstd::StringView text) {
    auto doc = dftracer::utils::yaml::Document::parse(
        dftracer::utils::dstd::String(text), "");
    REQUIRE(doc.has_value());
    return std::move(*doc);
}

/// Checks that @p text parses, and gives the error message that the file
/// @p file gets once @p again follows it.
inline dftracer::utils::dstd::String error_once_appended(
    dftracer::utils::dstd::String text, dftracer::utils::dstd::StringView again,
    dftracer::utils::dstd::StringView file) {
    CHECK(dftracer::utils::yaml::Document::parse(text, "").has_value());
    text += again;
    auto doc = dftracer::utils::yaml::Document::parse(text, file);
    REQUIRE_FALSE(doc.has_value());
    return dftracer::utils::dstd::String(doc.error().message());
}

}  // namespace dftu_yaml_test

#endif  // DFTRACER_UTILS_TESTS_YAML_PARSE_H
