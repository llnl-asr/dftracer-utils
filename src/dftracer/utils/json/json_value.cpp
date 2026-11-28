// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/path_index.h>

#include <cstddef>

namespace dftracer::utils::json {

JsonValue JsonValue::at(dstd::StringView path) const {
    if (!valid_) return JsonValue();

    JsonValue current = *this;
    const char* p = path.data();
    const char* const pend = p + path.size();

    while (p < pend) {
        if (*p == '.') {
            ++p;
            continue;
        }
        if (*p == '[') {
            ++p;
            std::size_t idx = 0;
            std::size_t used = 0;
            const bool any = detail::read_bracket_index(
                dstd::StringView(p, static_cast<std::size_t>(pend - p)), used,
                idx);
            p += used;
            if (!any) return JsonValue();
            current = current[idx];
            if (!current.exists()) return JsonValue();
            continue;
        }

        const char* start = p;
        while (p < pend && *p != '.' && *p != '[') ++p;
        dstd::StringView key_sv(start, static_cast<std::size_t>(p - start));

        JsonValue next = current[key_sv];
        // A numeric segment addresses an array element when the object-key
        // lookup found nothing and the current node is an array (e.g.
        // "tags.0.name").
        if (!next.exists() && current.is_array()) {
            std::size_t idx = 0;
            if (detail::read_digit_key(key_sv, idx)) next = current[idx];
        }
        // Flat-key fallback: an object member name may itself contain dots
        // (e.g. the arg key "cqe.raw_ns" is one flat member, not a nested
        // object). The single-segment lookup above is the nested attempt and
        // wins when it exists; only on its miss do we try progressively longer
        // dot-joined keys, longest first, then continue the walk from the end
        // of the matched key so a value nested under a flat key still resolves.
        if (!next.exists() && current.is_object() && p < pend && *p == '.') {
            const char* run_end = p;
            while (run_end < pend && *run_end != '[') ++run_end;
            for (const char* end = run_end; end > p;) {
                dstd::StringView cand(start,
                                      static_cast<std::size_t>(end - start));
                JsonValue c = current[cand];
                if (c.exists()) {
                    next = c;
                    p = end;
                    break;
                }
                --end;
                while (end > p && *end != '.') --end;
            }
        }
        current = next;
        if (!current.exists()) return JsonValue();
    }

    return current;
}

}  // namespace dftracer::utils::json
