// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_JSON_BUILDER_H
#define DFTRACER_UTILS_DOMAINS_SERVER_JSON_BUILDER_H

#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/string.h>
#include <simdjson.h>

namespace dftracer::utils::domains::server {

/// Callers must not co_await between acquiring this and reading the result out.
inline simdjson::builder::string_builder& scratch_json_builder() {
    thread_local simdjson::builder::string_builder builder;
    builder.clear();
    return builder;
}

/// The text written to `builder`. The builder fails only when its buffer cannot
/// grow, which ends the process.
inline dstd::StringView json_view(
    const simdjson::builder::string_builder& builder) {
    dstd::StringView text;
    if (builder.view().get(text))
        dstd::fatal("viz: json builder out of memory");
    return text;
}

/// Writes `key, value` pairs as comma separated members of the open object.
template <class Builder, class Key, class Value, class... Rest>
void append_members(Builder& b, const Key& key, const Value& value,
                    const Rest&... rest) {
    b.append_key_value(key, value);
    if constexpr (sizeof...(Rest) > 0) {
        b.append_comma();
        append_members(b, rest...);
    }
}

/// Writes `key:` so the caller can write a value next.
template <class Builder, class Key>
void append_key(Builder& b, const Key& key) {
    b.escape_and_append_with_quotes(key);
    b.append_colon();
}

/// Calls `write(item)` for each item of `items`, comma separated.
template <class Builder, class Items, class Write>
void append_each(Builder& b, const Items& items, Write&& write) {
    bool first = true;
    for (const auto& item : items) {
        if (!first) b.append_comma();
        first = false;
        write(item);
    }
}

inline dstd::String json_string(
    const simdjson::builder::string_builder& builder) {
    return dstd::String(json_view(builder));
}

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_JSON_BUILDER_H
