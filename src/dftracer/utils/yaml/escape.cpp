// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/escape_letters.h>
#include <dftracer/utils/dstd/hex.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/utf8.h>
#include <dftracer/utils/yaml/escape.h>

#include <cstdint>
#include <cstring>

namespace dftracer::utils::yaml {

namespace {

constexpr bool is_ascii_special(unsigned char u) {
    return dstd::ESCAPE_LETTER[u] != 0 || u < 0x20 || u == 0x7F;
}

// What a sequence that starts at a byte of 0x80 or more is.
struct Sequence {
    std::size_t length;  // bytes it takes
    bool is_raw;         // written as is
    std::uint32_t code;  // the code point of an escaped one; 0xFFFD if invalid
};

Sequence classify(dstd::StringView rest) {
    const auto* const p = reinterpret_cast<const unsigned char*>(rest.data());
    const std::size_t length = dstd::utf8_sequence_size(p, rest.size());
    if (length == 0) return {1, false, 0xFFFD};
    const std::uint32_t cp = dstd::utf8_code_point(p, length);
    const bool special = (cp >= 0x80 && cp <= 0xA0) || cp == 0x2028 ||
                         cp == 0x2029 || cp == 0xFEFF || cp == 0xFFFE ||
                         cp == 0xFFFF;
    return {length, !special, cp};
}

}  // namespace

std::size_t escaped_yaml_size(dstd::StringView s) {
    std::size_t size = 0;
    const char* p = s.data();
    const char* const end = p + s.size();
    while (p != end) {
        const unsigned char u = static_cast<unsigned char>(*p);
        if (u < 0x80) {
            if (!is_ascii_special(u))
                size += 1;
            else
                size += dstd::ESCAPE_LETTER[u] != 0 ? 2 : 6;
            ++p;
            continue;
        }
        const Sequence q =
            classify(dstd::StringView(p, static_cast<std::size_t>(end - p)));
        size += q.is_raw ? q.length : 6;
        p += q.length;
    }
    return size;
}

char* escape_yaml_to(char* dst, dstd::StringView s) {
    const char* const end = s.data() + s.size();
    const char* run = s.data();
    const char* p = run;
    while (p != end) {
        const unsigned char u = static_cast<unsigned char>(*p);
        std::size_t length = 1;
        std::uint32_t code = u;
        if (u < 0x80) {
            if (!is_ascii_special(u)) {
                ++p;
                continue;
            }
        } else {
            const Sequence q = classify(
                dstd::StringView(p, static_cast<std::size_t>(end - p)));
            if (q.is_raw) {
                p += q.length;
                continue;
            }
            length = q.length;
            code = q.code;
        }
        const std::size_t clean = static_cast<std::size_t>(p - run);
        if (clean != 0) {
            std::memcpy(dst, run, clean);
            dst += clean;
        }
        *dst++ = '\\';
        if (u < 0x80 && dstd::ESCAPE_LETTER[u] != 0) {
            *dst++ = dstd::ESCAPE_LETTER[u];
        } else {
            *dst++ = 'u';
            *dst++ = dstd::HEX_LOWER[(code >> 12) & 15];
            *dst++ = dstd::HEX_LOWER[(code >> 8) & 15];
            *dst++ = dstd::HEX_LOWER[(code >> 4) & 15];
            *dst++ = dstd::HEX_LOWER[code & 15];
        }
        p += length;
        run = p;
    }
    const std::size_t clean = static_cast<std::size_t>(end - run);
    if (clean != 0) {
        std::memcpy(dst, run, clean);
        dst += clean;
    }
    return dst;
}

}  // namespace dftracer::utils::yaml
