// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/base64.h>

#include <array>

namespace dftracer::utils::dstd {

namespace {

constexpr char BASE64_CHARS[] =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

}  // namespace

String base64_encode(const void* data, std::size_t len) {
    auto* bytes = static_cast<const unsigned char*>(data);
    String out;
    out.reserve(4 * ((len + 2) / 3));
    for (std::size_t i = 0; i < len; i += 3) {
        unsigned val = static_cast<unsigned>(bytes[i]) << 16;
        if (i + 1 < len) val |= static_cast<unsigned>(bytes[i + 1]) << 8;
        if (i + 2 < len) val |= static_cast<unsigned>(bytes[i + 2]);
        out.push_back(BASE64_CHARS[(val >> 18) & 0x3F]);
        out.push_back(BASE64_CHARS[(val >> 12) & 0x3F]);
        out.push_back((i + 1 < len) ? BASE64_CHARS[(val >> 6) & 0x3F] : '=');
        out.push_back((i + 2 < len) ? BASE64_CHARS[val & 0x3F] : '=');
    }
    return out;
}

bool base64_decode_into(StringView sv, String& out) {
    static constexpr auto DEC_TABLE = [] {
        std::array<unsigned char, 256> table{};
        for (auto& entry : table) entry = 64;
        for (unsigned char i = 0; i < 64; ++i) {
            table[static_cast<unsigned char>(BASE64_CHARS[i])] = i;
        }
        return table;
    }();

    out.clear();
    if (sv.size() % 4 != 0) return false;
    out.reserve(sv.size() / 4 * 3);
    for (std::size_t i = 0; i < sv.size(); i += 4) {
        auto a = DEC_TABLE[static_cast<unsigned char>(sv[i])];
        auto b = DEC_TABLE[static_cast<unsigned char>(sv[i + 1])];
        auto c = DEC_TABLE[static_cast<unsigned char>(sv[i + 2])];
        auto d = DEC_TABLE[static_cast<unsigned char>(sv[i + 3])];
        if (a == 64 || b == 64) return false;
        unsigned val = (a << 18) | (b << 12);
        out.push_back(static_cast<char>(val >> 16));
        if (c != 64) {
            val |= (c << 6);
            out.push_back(static_cast<char>((val >> 8) & 0xFF));
        }
        if (d != 64) {
            val |= d;
            out.push_back(static_cast<char>(val & 0xFF));
        }
    }
    return true;
}

Optional<String> base64_decode(StringView sv) {
    String out;
    if (!base64_decode_into(sv, out)) return nullopt;
    return out;
}

}  // namespace dftracer::utils::dstd
