// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/path_index.h>
#include <dftracer/utils/json/path_walk.h>

#include <cstddef>

namespace dftracer::utils::json {

namespace {

dstd::Optional<std::int64_t> whole_part(double d) {
    constexpr double LIMIT = 9223372036854775808.0;  // 2^63
    if (!(d >= -LIMIT && d < LIMIT)) return dstd::nullopt;
    return static_cast<std::int64_t>(d);
}

// The size of the first key of `path`. A column name keeps an escaped bracket.
std::size_t key_end(dstd::StringView path, bool column) {
    if (column) return common::column_key_end(path);
    const std::size_t at = path.find_first_of(".[");
    return at == dstd::StringView::npos ? path.size() : at;
}

// The key the first `end` bytes of `path` spell.
dstd::StringView key_text(dstd::StringView path, std::size_t end, bool column,
                          dstd::String& scratch) {
    return column ? common::column_key_view(path, end, scratch)
                  : path.substr(0, end);
}

// The value `segments[i..]` reach below `node`. A member whose name spells
// several keys joined by dots is tried after the shorter ones, so a nested
// value wins, and a miss below a member backtracks to a longer name, except
// through a key the walk reached before. The first member of a repeated name is
// its value.
JsonValue descend(const JsonValue& node,
                  dstd::Span<const detail::PathKey> segments, std::size_t i,
                  dstd::StringView joined, detail::ReachedKeys& reached) {
    if (!reached.first(i)) return JsonValue();
    if (i == segments.size()) return node;
    if (node.is_array()) {
        std::size_t idx = 0;
        const detail::PathKey& s = segments[i];
        if (!detail::read_digit_key(joined.substr(s.begin, s.end - s.begin),
                                    idx))
            return JsonValue();
        const JsonValue item = node[idx];
        return item.exists() ? descend(item, segments, i + 1, joined, reached)
                             : JsonValue();
    }
    simdjson::dom::object obj;
    if (!node.is_object() || node.raw().get_object().get(obj))
        return JsonValue();
    const std::size_t from = segments[i].begin;
    for (std::size_t j = i; j < segments.size(); ++j) {
        const dstd::StringView name =
            joined.substr(from, segments[j].end - from);
        for (const auto field : obj) {
            if (field.key != name) continue;
            JsonValue found = descend(JsonValue(field.value), segments, j + 1,
                                      joined, reached);
            if (found.exists()) return found;
            break;
        }
    }
    return JsonValue();
}

JsonValue walk(const JsonValue& root, dstd::StringView path, bool column) {
    if (!root.exists()) return JsonValue();
    detail::ReachedKeys reached;
    if (detail::plain_key(path)) {
        const detail::PathKey whole{0, path.size()};
        return descend(root, dstd::Span<const detail::PathKey>(&whole, 1), 0,
                       path, reached);
    }
    // Callers walk once per record, so the buffers live on the thread.
    static thread_local dstd::String scratch;
    static thread_local dstd::String joined;
    static thread_local dstd::Vector<detail::PathKey> keys;
    if (!detail::join_path(path, column, false, joined, keys, scratch))
        return JsonValue();
    return descend(root, keys, 0, joined, reached);
}

}  // namespace

bool detail::join_path(dstd::StringView path, bool column, bool rest,
                       dstd::String& joined, dstd::Vector<PathKey>& keys,
                       dstd::String& scratch) {
#if DFTRACER_UTILS_TEST_PROBES
    g_path_joins.fetch_add(1, std::memory_order_relaxed);
#endif
    joined.clear();
    keys.clear();
    const char* p = path.data();
    const char* const pend = p + path.size();
    // A path with no list step and no escape is its own joined form. A path is
    // short, so one pass beats two calls to memchr.
    bool plain = true;
    for (const char c : path)
        if (c == '[' || (column && c == '\\')) {
            plain = false;
            break;
        }
    if (plain) {
        joined.assign(path);
        p = pend;
    }
    while (p < pend) {
        if (*p == '.') {
            joined.push_back(*p++);
            continue;
        }
        if (*p == '[') {
            ++p;
            if (p == pend || *p < '0' || *p > '9') return false;
            if (p - 1 != path.data()) joined.push_back('.');
            while (p < pend && *p >= '0' && *p <= '9') joined.push_back(*p++);
            if (p < pend && *p == ']') ++p;
            continue;
        }
        const dstd::StringView tail(p, static_cast<std::size_t>(pend - p));
        const std::size_t end = key_end(tail, column);
        joined.append(key_text(tail, end, column, scratch));
        p += end;
    }
    if (joined.empty()) return true;
    for (std::size_t begin = rest && joined.front() == '.' ? 1 : 0, i = begin;;
         ++i) {
        if (i < joined.size() && joined[i] != '.') continue;
        keys.push_back({begin, i});
        if (i == joined.size()) return true;
        begin = i + 1;
    }
}

JsonValue detail::walk_keys(const JsonValue& root, dstd::StringView joined,
                            dstd::Span<const PathKey> keys) {
    if (!root.exists()) return JsonValue();
    ReachedKeys reached;
    return descend(root, keys, 0, joined, reached);
}

JsonValue JsonValue::at(dstd::StringView path) const {
    return walk(*this, path, false);
}

JsonValue JsonValue::at_column(dstd::StringView name) const {
    return walk(*this, name, true);
}

dstd::Optional<std::int64_t> json_integer(simdjson::dom::element el) {
    if (el.is_int64()) return el.get_int64().value_unsafe();
    if (el.is_uint64())
        return static_cast<std::int64_t>(el.get_uint64().value_unsafe());
    if (el.is_double()) return whole_part(el.get_double().value_unsafe());
    if (!el.is_string()) return dstd::nullopt;
    const dstd::StringView text = el.get_string().value_unsafe();
    if (const auto whole = dstd::from_chars<std::int64_t>(text)) return *whole;
    if (const auto real = dstd::from_chars<double>(text))
        return whole_part(*real);
    return dstd::nullopt;
}

}  // namespace dftracer::utils::json
