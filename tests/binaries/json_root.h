// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_BINARIES_JSON_ROOT_H
#define DFTRACER_UTILS_TESTS_BINARIES_JSON_ROOT_H

#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <simdjson.h>

namespace dftu_utils_test {

/// `json` parsed to its root element, which must parse.
struct JsonRoot {
    simdjson::dom::parser parser;
    simdjson::dom::element root;

    explicit JsonRoot(dftracer::utils::dstd::StringView json) {
        auto result = parser.parse(simdjson::padded_string(json));
        REQUIRE(!result.error());
        root = result.value_unsafe();
    }
};

/// The kind of a JSON member.
enum class JsonKind { String, Number, Bool, Array, Object };

struct JsonMember {
    const char* name;
    JsonKind kind;
};

/// Every member of `object` is there with its kind.
template <class Element>
void check_json_members(const Element& object,
                        dftracer::utils::dstd::Span<const JsonMember> members) {
    for (const JsonMember& m : members) {
        INFO("member " << m.name);
        const auto value = object[m.name];
        switch (m.kind) {
            case JsonKind::String:
                CHECK(value.is_string());
                break;
            case JsonKind::Number:
                CHECK(value.is_number());
                break;
            case JsonKind::Bool:
                CHECK(value.is_bool());
                break;
            case JsonKind::Array:
                CHECK(value.is_array());
                break;
            case JsonKind::Object:
                CHECK(value.is_object());
                break;
        }
    }
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_BINARIES_JSON_ROOT_H
