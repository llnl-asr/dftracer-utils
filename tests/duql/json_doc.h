// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DUQL_JSON_DOC_H
#define DFTRACER_UTILS_TESTS_DUQL_JSON_DOC_H

#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/json/json_value.h>
#include <simdjson.h>

/// A parsed JSON record and the parser that owns it; root() is empty when the
/// text does not parse.
struct JsonDoc {
    simdjson::dom::parser parser;
    simdjson::dom::element elem;
    bool valid = false;

    explicit JsonDoc(dftracer::utils::dstd::StringView json) {
        auto result = parser.parse(json.data(), json.size());
        if (!result.error()) {
            elem = result.value_unsafe();
            valid = true;
        }
    }
    dftracer::utils::json::JsonValue root() {
        return valid ? dftracer::utils::json::JsonValue(elem)
                     : dftracer::utils::json::JsonValue();
    }
};

#endif  // DFTRACER_UTILS_TESTS_DUQL_JSON_DOC_H
