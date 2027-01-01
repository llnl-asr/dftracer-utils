// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_JSON_BUILDER_H
#define DFTRACER_UTILS_DOMAINS_SERVER_JSON_BUILDER_H

#include <dftracer/utils/domains/server/answer_room.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <simdjson.h>

#include <cstddef>
#include <type_traits>
#include <utility>

namespace dftracer::utils::domains::server {

/// simdjson's string_builder over a text that the hard limit can refuse. The
/// first refusal drops the text, and nothing is added to it until clear().
/// json_view() and json_string() give the text or that refusal. A type with a
/// simdjson `tag_invoke` is written by it.
class JsonBuilder {
   public:
    void clear() {
        piece_.clear();
        text_.clear();
        refusal_.reset();
    }

    void start_object() { room(1).start_object(); }
    void end_object() { room(1).end_object(); }

    /// Text that is JSON already.
    void append_raw(dstd::StringView json) {
        if (json.size() <= PIECE) {
            room(json.size()).append_raw(json);
        } else {
            flush();
            if (grow(json.size())) text_.append(json);
        }
    }

    void start_array() { room(1).start_array(); }
    void end_array() { room(1).end_array(); }

    void escape_and_append_with_quotes(dstd::StringView text) {
        if (text.size() <= PIECE / 8) {
            room(6 * text.size() + 2).escape_and_append_with_quotes(text);
        } else {
            append_raw("\"");
            for (std::size_t at = 0; at < text.size(); at += PIECE / 8)
                room(PIECE).escape_and_append(text.substr(at, PIECE / 8));
            append_raw("\"");
        }
    }

    void append_comma() { room(1).append_comma(); }
    void append_colon() { room(1).append_colon(); }

    template <class T>
    void append(const T& value) {
        if constexpr (std::is_arithmetic_v<T>) {
            room(NUMBER).append(value);
        } else if constexpr (std::is_convertible_v<const T&,
                                                   dstd::StringView>) {
            escape_and_append_with_quotes(value);
        } else if constexpr (requires { value.begin(); }) {
            start_array();
            bool first = true;
            for (const auto& item : value) {
                if (!first) append_comma();
                first = false;
                append(item);
            }
            end_array();
        } else {
            tag_invoke(simdjson::serialize_tag{}, *this, value);
        }
    }

    template <class T>
    void append_key_value(dstd::StringView key, const T& value) {
        escape_and_append_with_quotes(key);
        append_colon();
        append(value);
    }

   private:
    friend dstd::Result<dstd::StringView> json_view(JsonBuilder& builder);
    friend dstd::Result<dstd::String> json_string(JsonBuilder& builder);

    static constexpr std::size_t PIECE = std::size_t{16} << 10;
    static constexpr std::size_t NUMBER = 32;  // longer than any number

    /// The piece with room for `bytes`, at most PIECE, so that it never grows.
    simdjson::builder::string_builder& room(std::size_t bytes) {
        if (piece_.size() + bytes > PIECE) [[unlikely]]
            flush();
        return piece_;
    }

    void flush() {
        const dstd::StringView piece = piece_.view().value_unsafe();
        if (grow(piece.size())) text_.append(piece);
        piece_.clear();
    }

    bool grow(std::size_t bytes) {
        if (refusal_) return false;
        auto grown = server::grow(text_, bytes, "json answer");
        if (grown) return true;
        refusal_ = std::move(grown.error());
        dstd::String().swap(text_);
        return false;
    }

    simdjson::builder::string_builder piece_{PIECE};
    dstd::String text_;  // what came before `piece_`
    dstd::Optional<dstd::Error> refusal_;
};

/// Callers must not co_await between acquiring this and reading the result out.
inline JsonBuilder& scratch_json_builder() {
    thread_local JsonBuilder builder;
    builder.clear();
    return builder;
}

/// The text written to `builder`, or OutOfMemory. It lasts until the next
/// write.
inline dstd::Result<dstd::StringView> json_view(JsonBuilder& builder) {
    if (builder.text_.empty() && !builder.refusal_)
        return builder.piece_.view().value_unsafe();
    builder.flush();
    if (builder.refusal_) return *builder.refusal_;
    return dstd::StringView(builder.text_);
}

/// Takes the text written to `builder`, or gives OutOfMemory.
inline dstd::Result<dstd::String> json_string(JsonBuilder& builder) {
    builder.flush();
    if (builder.refusal_) return *builder.refusal_;
    return std::exchange(builder.text_, {});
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

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_JSON_BUILDER_H
