// SPDX-License-Identifier: MIT
// The string kernels against a per-row reference: every length 0..130 (a
// string ending the buffer, one crossing every vector block), random ASCII and
// bytes that are not valid UTF-8, nulls, an empty and an all-null column, a
// column cut from a larger one, a dictionary column; once with the vector
// kernels and once with the byte-at-a-time reference forced, both equal to the
// reference. Then the letters of all languages against recorded answers of
// Python's str.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/nullable_strings.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/string_simd.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <iterator>
#include <limits>
#include <random>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

using Row = dstd::Optional<dstd::String>;
using Rows = dstd::Vector<Row>;

bool alpha(unsigned char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}
bool digit(unsigned char c) { return c >= '0' && c <= '9'; }
bool lower(unsigned char c) { return c >= 'a' && c <= 'z'; }
bool upper(unsigned char c) { return c >= 'A' && c <= 'Z'; }
bool space(unsigned char c) {
    return (c >= 9 && c <= 13) || (c >= 0x1C && c <= 0x20);
}
// Bytes above ASCII that are in no valid UTF-8 text in any order.
bool invalid(unsigned char c) { return c >= 0x80; }
char invalid_byte(std::uint64_t r) {
    static constexpr unsigned char BYTES[] = {0x80, 0x85, 0xA0, 0xBF,
                                              0xC0, 0xC1, 0xF5, 0xFF};
    return static_cast<char>(BYTES[r % sizeof BYTES]);
}
// 0..127, and one time in 32 an invalid byte.
char random_byte(std::uint64_t r) {
    return r % 32 == 0 ? invalid_byte(r >> 8)
                       : static_cast<char>((r >> 8) & 0x7F);
}

// ---- references: Python str semantics over ASCII and invalid bytes --

dstd::String r_capitalize(dstd::StringView s) {
    dstd::String o(s);
    for (std::size_t i = 0; i < o.size(); ++i) {
        const auto c = static_cast<unsigned char>(o[i]);
        if (i == 0) {
            if (lower(c)) o[i] = static_cast<char>(c - 32);
        } else if (upper(c)) {
            o[i] = static_cast<char>(c + 32);
        }
    }
    return o;
}
dstd::String r_title(dstd::StringView s) {
    dstd::String o(s);
    bool start = true;
    for (char& ch : o) {
        const auto c = static_cast<unsigned char>(ch);
        if (alpha(c)) {
            if (start && lower(c)) ch = static_cast<char>(c - 32);
            if (!start && upper(c)) ch = static_cast<char>(c + 32);
            start = false;
        } else {
            start = true;
        }
    }
    return o;
}
dstd::String r_swapcase(dstd::StringView s) {
    dstd::String o(s);
    for (char& ch : o) {
        const auto c = static_cast<unsigned char>(ch);
        if (lower(c))
            ch = static_cast<char>(c - 32);
        else if (upper(c))
            ch = static_cast<char>(c + 32);
    }
    return o;
}
template <class P>
bool all_nonempty(dstd::StringView s, P p) {
    if (s.empty()) return false;
    for (char c : s)
        if (!p(static_cast<unsigned char>(c))) return false;
    return true;
}
bool r_is(dstd::StringView s, int cls) {
    for (char c : s)
        if (invalid(static_cast<unsigned char>(c))) return false;
    switch (cls) {
        case DFTU_STR_ALNUM:
            return all_nonempty(
                s, [](unsigned char c) { return alpha(c) || digit(c); });
        case DFTU_STR_ALPHA:
            return all_nonempty(s, alpha);
        case DFTU_STR_DIGIT:
        case DFTU_STR_DECIMAL:
        case DFTU_STR_NUMERIC:
            return all_nonempty(s, digit);
        case DFTU_STR_SPACE:
            return all_nonempty(s, space);
        case DFTU_STR_LOWER: {
            bool cased = false;
            for (char ch : s) {
                const auto c = static_cast<unsigned char>(ch);
                if (upper(c)) return false;
                if (lower(c)) cased = true;
            }
            return cased;
        }
        case DFTU_STR_UPPER: {
            bool cased = false;
            for (char ch : s) {
                const auto c = static_cast<unsigned char>(ch);
                if (lower(c)) return false;
                if (upper(c)) cased = true;
            }
            return cased;
        }
        default: {  // title
            bool cased = false, prev = false;
            for (char ch : s) {
                const auto c = static_cast<unsigned char>(ch);
                if (upper(c)) {
                    if (prev) return false;
                    prev = cased = true;
                } else if (lower(c)) {
                    if (!prev) return false;
                    prev = cased = true;
                } else {
                    prev = false;
                }
            }
            return cased;
        }
    }
}
// A byte that is not a UTF-8 continuation byte starts a character.
std::int64_t r_chars(dstd::StringView s) {
    return std::count_if(s.begin(), s.end(), [](char c) {
        return (static_cast<unsigned char>(c) & 0xC0) != 0x80;
    });
}
dstd::String r_pad(dstd::StringView s, std::int64_t w, char f, int mode) {
    const std::int64_t len = r_chars(s);
    if (len >= w) return dstd::String(s);
    const std::int64_t gap = w - len;
    const std::int64_t left = mode == 0   ? gap
                              : mode == 1 ? 0
                                          : gap / 2 + (gap & w & 1);
    return dstd::fmt<"{}{}{}">(
        dstd::String(static_cast<std::size_t>(left), f), s,
        dstd::String(static_cast<std::size_t>(gap - left), f));
}
dstd::String r_zfill(dstd::StringView s, std::int64_t w) {
    const std::int64_t len = r_chars(s);
    if (len >= w) return dstd::String(s);
    const auto n = static_cast<std::size_t>(w - len);
    if (!s.empty() && (s[0] == '+' || s[0] == '-'))
        return dstd::fmt<"{}{}{}">(s.substr(0, 1), dstd::String(n, '0'),
                                   s.substr(1));
    return dstd::fmt<"{}{}">(dstd::String(n, '0'), s);
}
dstd::String r_slice(dstd::StringView s, std::int64_t start,
                     std::int64_t length) {
    dstd::Vector<std::size_t> starts;
    for (std::size_t i = 0; i < s.size(); ++i)
        if ((static_cast<unsigned char>(s[i]) & 0xC0) != 0x80)
            starts.push_back(i);
    const auto len = static_cast<std::int64_t>(starts.size());
    std::int64_t b = start < 0 ? start + len : start;
    b = std::clamp<std::int64_t>(b, 0, len);
    std::int64_t e = length < 0 ? len : b + length;
    e = std::clamp<std::int64_t>(e, b, len);
    auto at = [&](std::int64_t k) {
        return k == len ? s.size() : starts[static_cast<std::size_t>(k)];
    };
    if (e <= b) return {};
    // Bytes before the first character go with it.
    const std::size_t from = b == 0 ? 0 : at(b);
    return dstd::String(s.substr(from, at(e) - from));
}
dstd::Vector<dstd::String> r_split(dstd::StringView s, dstd::StringView sep) {
    if (sep.empty()) return {dstd::String(s)};
    dstd::Vector<dstd::String> out;
    std::size_t pos = 0;
    for (;;) {
        const std::size_t hit = s.find(sep, pos);
        if (hit == dstd::StringView::npos) {
            out.emplace_back(s.substr(pos));
            return out;
        }
        out.emplace_back(s.substr(pos, hit - pos));
        pos = hit + sep.size();
    }
}
// Python's str.split / str.rsplit with maxsplit `max` (<= 0: every split).
dstd::Vector<dstd::String> r_split_n(dstd::StringView s, dstd::StringView sep,
                                     std::int64_t max, bool right) {
    if (sep.empty()) return {dstd::String(s)};
    dstd::Vector<std::size_t> hits;
    const auto room = [&] {
        return max <= 0 || static_cast<std::int64_t>(hits.size()) < max;
    };
    if (!right) {
        std::size_t pos = 0;
        while (room()) {
            const std::size_t hit = s.find(sep, pos);
            if (hit == dstd::StringView::npos) break;
            hits.push_back(hit);
            pos = hit + sep.size();
        }
    } else {
        std::size_t end = s.size();
        while (room() && end >= sep.size()) {
            const std::size_t hit = s.rfind(sep, end - sep.size());
            if (hit == dstd::StringView::npos) break;
            hits.push_back(hit);
            end = hit;
        }
        std::reverse(hits.begin(), hits.end());
    }
    dstd::Vector<dstd::String> out;
    std::size_t from = 0;
    for (const std::size_t h : hits) {
        out.emplace_back(s.substr(from, h - from));
        from = h + sep.size();
    }
    out.emplace_back(s.substr(from));
    return out;
}
dstd::Vector<dstd::String> r_partition(dstd::StringView s, dstd::StringView sep,
                                       bool right) {
    const std::size_t hit = right ? s.rfind(sep) : s.find(sep);
    if (hit == dstd::StringView::npos)
        return right ? dstd::Vector<dstd::String>{"", "", dstd::String(s)}
                     : dstd::Vector<dstd::String>{dstd::String(s), "", ""};
    return {dstd::String(s.substr(0, hit)), dstd::String(sep),
            dstd::String(s.substr(hit + sep.size()))};
}

// ---- data ----

// The rows after `junk` leading bytes of the data buffer: offsets[0] == junk.
Series make_offset(const Rows& rows, std::size_t junk) {
    dstd::String data(junk, '#');
    dstd::Vector<std::int32_t> offsets{static_cast<std::int32_t>(junk)};
    dstd::Vector<std::uint8_t> validity((rows.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < rows.size(); ++i) {
        if (rows[i]) {
            data += *rows[i];
            validity[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        }
        offsets.push_back(static_cast<std::int32_t>(data.size()));
    }
    return Series{dftu_series_new_string(
        static_cast<dftu_dtype>(TypeId::String), offsets.data(), data.data(),
        static_cast<std::int64_t>(rows.size()), validity.data())};
}

Rows corpus(unsigned seed, bool bytes) {
    std::mt19937_64 rng(seed);
    static const dstd::String ALPHABET = "abcxyzABCXYZ0189 \t\n+-_,.|ab--,,";
    Rows rows;
    auto add = [&](std::size_t len) {
        dstd::String s;
        for (std::size_t k = 0; k < len; ++k)
            s.push_back(bytes ? random_byte(rng())
                              : ALPHABET[rng() % ALPHABET.size()]);
        rows.emplace_back(rng() % 7 == 0 ? Row{} : Row{std::move(s)});
    };
    for (std::size_t len = 0; len <= 130; ++len) add(len);  // 0..130 in a row
    for (int k = 0; k < 400; ++k) add(rng() % 300);
    add(129);  // a long string ends the buffer
    rows.back() = dstd::String(129, 'q');
    return rows;
}

dstd::Vector<Rows> corpora() {
    return {corpus(1, false), corpus(2, true),        Rows{},
            Rows(37, Row{}),  Rows{Row{""}, Row{""}}, Rows{Row{"x"}}};
}

void expect_strings(const Series& got, const Rows& want,
                    dstd::CStringView what) {
    INFO(what.c_str());
    INFO(want.size());
    REQUIRE(got.valid());
    REQUIRE(got.length() == static_cast<std::int64_t>(want.size()));
    for (std::size_t i = 0; i < want.size(); ++i) {
        const auto ii = static_cast<std::int64_t>(i);
        REQUIRE(got.is_null(ii) == !want[i].has_value());
        if (want[i]) REQUIRE(dstd::String(got.string_at(ii)) == *want[i]);
    }
}

void expect_bools(const Series& got, const Rows& in,
                  dstd::Span<const std::uint8_t> want, dstd::CStringView what) {
    INFO(what.c_str());
    REQUIRE(got.valid());
    REQUIRE(got.type() == TypeId::Bool);
    const std::uint8_t* b = got.data<std::uint8_t>();
    for (std::size_t i = 0; i < in.size(); ++i) {
        const auto ii = static_cast<std::int64_t>(i);
        REQUIRE(got.is_null(ii) == !in[i].has_value());
        if (in[i]) REQUIRE((((b[i >> 3] >> (i & 7)) & 1) != 0) == want[i]);
    }
}

Rows map_rows(const Rows& in,
              const dstd::Function<dstd::String(dstd::StringView)>& f) {
    Rows out;
    for (const Row& r : in) out.push_back(r ? Row{f(*r)} : Row{});
    return out;
}

// Run `body` with the vector kernels, then with the byte reference forced.
template <class Body>
void both_modes(Body body) {
    strsimd::set_force_scalar(false);
    body("simd");
    strsimd::set_force_scalar(true);
    body("scalar");
    strsimd::set_force_scalar(false);
}

// Python's lower, upper, capitalize, title, swapcase and casefold.
struct CaseRow {
    dstd::StringView text, lower, upper, capitalize, title, swapcase, fold;
};
constexpr CaseRow CASE_ROWS[] = {
    {"caf\xC3\xA9 \xC3\x89T\xC3\x89", "caf\xC3\xA9 \xC3\xA9t\xC3\xA9",
     "CAF\xC3\x89 \xC3\x89T\xC3\x89", "Caf\xC3\xA9 \xC3\xA9t\xC3\xA9",
     "Caf\xC3\xA9 \xC3\x89t\xC3\xA9", "CAF\xC3\x89 \xC3\xA9t\xC3\xA9",
     "caf\xC3\xA9 \xC3\xA9t\xC3\xA9"},
    {"stra\xC3\x9F"
     "e \xC3\x9F",
     "stra\xC3\x9F"
     "e \xC3\x9F",
     "STRASSE SS",
     "Stra\xC3\x9F"
     "e \xC3\x9F",
     "Stra\xC3\x9F"
     "e Ss",
     "STRASSE SS", "strasse ss"},
    {"\xEF\xAC\x83x", "\xEF\xAC\x83x", "FFIX", "Ffix", "Ffix", "FFIX", "ffix"},
    {"\xC4\xB0stanbul \xC4\xB1", "i\xCC\x87stanbul \xC4\xB1",
     "\xC4\xB0STANBUL I", "\xC4\xB0stanbul \xC4\xB1", "\xC4\xB0stanbul I",
     "i\xCC\x87STANBUL I", "i\xCC\x87stanbul \xC4\xB1"},
    {"\xCE\x9F\xCE\xA3 \xCE\xA3 \xCE\x9F\xCE\x94\xCE\x9F\xCE\xA3",
     "\xCE\xBF\xCF\x82 \xCF\x83 \xCE\xBF\xCE\xB4\xCE\xBF\xCF\x82",
     "\xCE\x9F\xCE\xA3 \xCE\xA3 \xCE\x9F\xCE\x94\xCE\x9F\xCE\xA3",
     "\xCE\x9F\xCF\x82 \xCF\x83 \xCE\xBF\xCE\xB4\xCE\xBF\xCF\x82",
     "\xCE\x9F\xCF\x82 \xCE\xA3 \xCE\x9F\xCE\xB4\xCE\xBF\xCF\x82",
     "\xCE\xBF\xCF\x82 \xCF\x83 \xCE\xBF\xCE\xB4\xCE\xBF\xCF\x82",
     "\xCE\xBF\xCF\x83 \xCF\x83 \xCE\xBF\xCE\xB4\xCE\xBF\xCF\x83"},
    {"\xCE\xB1\xCC\x81\xCE\xA3\xCC\x81.", "\xCE\xB1\xCC\x81\xCF\x82\xCC\x81.",
     "\xCE\x91\xCC\x81\xCE\xA3\xCC\x81.", "\xCE\x91\xCC\x81\xCF\x82\xCC\x81.",
     "\xCE\x91\xCC\x81\xCE\xA3\xCC\x81.", "\xCE\x91\xCC\x81\xCF\x82\xCC\x81.",
     "\xCE\xB1\xCC\x81\xCF\x83\xCC\x81."},
    {"\xC7\x86 \xC7\x85 \xC7\x84", "\xC7\x86 \xC7\x86 \xC7\x86",
     "\xC7\x84 \xC7\x84 \xC7\x84", "\xC7\x85 \xC7\x86 \xC7\x86",
     "\xC7\x85 \xC7\x85 \xC7\x85", "\xC7\x84 \xC7\x85 \xC7\x86",
     "\xC7\x86 \xC7\x86 \xC7\x86"},
    {"\xE1\xBE\xB3\xE1\xBE\x80 \xE1\xBE\xBC",
     "\xE1\xBE\xB3\xE1\xBE\x80 \xE1\xBE\xB3",
     "\xCE\x91\xCE\x99\xE1\xBC\x88\xCE\x99 \xCE\x91\xCE\x99",
     "\xE1\xBE\xBC\xE1\xBE\x80 \xE1\xBE\xB3",
     "\xE1\xBE\xBC\xE1\xBE\x80 \xE1\xBE\xBC",
     "\xCE\x91\xCE\x99\xE1\xBC\x88\xCE\x99 \xE1\xBE\xBC",
     "\xCE\xB1\xCE\xB9\xE1\xBC\x80\xCE\xB9 \xCE\xB1\xCE\xB9"},
    {"\xC5\x89", "\xC5\x89", "\xCA\xBCN", "\xCA\xBCN", "\xCA\xBCN", "\xCA\xBCN",
     "\xCA\xBCn"},
    {"\xE1\xBA\x9E", "\xC3\x9F", "\xE1\xBA\x9E", "\xE1\xBA\x9E", "\xE1\xBA\x9E",
     "\xC3\x9F", "ss"},
    {"\xE1\x83\x90\xE1\x82\xA0", "\xE1\x83\x90\xE2\xB4\x80",
     "\xE1\xB2\x90\xE1\x82\xA0", "\xE1\x83\x90\xE2\xB4\x80",
     "\xE1\x83\x90\xE2\xB4\x80", "\xE1\xB2\x90\xE2\xB4\x80",
     "\xE1\x83\x90\xE2\xB4\x80"},
    {"\xD0\xBF\xD1\x80\xD0\xB8\xD0\x92\xD0\x95\xD0\xA2",
     "\xD0\xBF\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82",
     "\xD0\x9F\xD0\xA0\xD0\x98\xD0\x92\xD0\x95\xD0\xA2",
     "\xD0\x9F\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82",
     "\xD0\x9F\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82",
     "\xD0\x9F\xD0\xA0\xD0\x98\xD0\xB2\xD0\xB5\xD1\x82",
     "\xD0\xBF\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82"},
    {"\xF0\x90\x90\xA8\xF0\x90\x90\x80", "\xF0\x90\x90\xA8\xF0\x90\x90\xA8",
     "\xF0\x90\x90\x80\xF0\x90\x90\x80", "\xF0\x90\x90\x80\xF0\x90\x90\xA8",
     "\xF0\x90\x90\x80\xF0\x90\x90\xA8", "\xF0\x90\x90\x80\xF0\x90\x90\xA8",
     "\xF0\x90\x90\xA8\xF0\x90\x90\xA8"},
    {"\xE6\x97\xA5\xE6\x9C\xAC a", "\xE6\x97\xA5\xE6\x9C\xAC a",
     "\xE6\x97\xA5\xE6\x9C\xAC A", "\xE6\x97\xA5\xE6\x9C\xAC a",
     "\xE6\x97\xA5\xE6\x9C\xAC A", "\xE6\x97\xA5\xE6\x9C\xAC A",
     "\xE6\x97\xA5\xE6\x9C\xAC a"},
    {"\xCE\x90\xCE\xB0", "\xCE\x90\xCE\xB0",
     "\xCE\x99\xCC\x88\xCC\x81\xCE\xA5\xCC\x88\xCC\x81",
     "\xCE\x99\xCC\x88\xCC\x81\xCE\xB0", "\xCE\x99\xCC\x88\xCC\x81\xCE\xB0",
     "\xCE\x99\xCC\x88\xCC\x81\xCE\xA5\xCC\x88\xCC\x81",
     "\xCE\xB9\xCC\x88\xCC\x81\xCF\x85\xCC\x88\xCC\x81"},
    {"\xE1\x8E\xA0\xEA\xAD\xB0", "\xEA\xAD\xB0\xEA\xAD\xB0",
     "\xE1\x8E\xA0\xE1\x8E\xA0", "\xE1\x8E\xA0\xEA\xAD\xB0",
     "\xE1\x8E\xA0\xEA\xAD\xB0", "\xEA\xAD\xB0\xE1\x8E\xA0",
     "\xE1\x8E\xA0\xE1\x8E\xA0"},
    {"a\xCD\x85"
     "b",
     "a\xCD\x85"
     "b",
     "A\xCE\x99"
     "B",
     "A\xCD\x85"
     "b",
     "A\xCD\x85"
     "b",
     "A\xCE\x99"
     "B",
     "a\xCE\xB9"
     "b"},
};

// One letter for each dftu_str_class, in its order.
constexpr dstd::StringView CLASS_LETTERS = "wadcnslut";
struct ClassRow {
    dstd::StringView text, classes;
};
constexpr ClassRow CLASS_ROWS[] = {
    {"\xC3\xA9", "wal"},
    {"\xC3\x89"
     "a",
     "wat"},
    {"\xC7\x85", "wat"},
    {"\xE6\x97\xA5\xE6\x9C\xAC", "wa"},
    {"\xD9\xA0\xD9\xA1", "wdcn"},
    {"\xC2\xB2", "wdn"},
    {"\xC2\xBD", "wn"},
    {"\xE2\x85\xA7", "wnut"},
    {"\xE3\x80\x87", "wn"},
    {"\xC2\xA0\xE2\x80\x83", "s"},
    {"\x1C\x1F", "s"},
    {"\xC2\x85 ", "s"},
    {"\xE2\x80\x8B", ""},
    {"a\xCC\x81", "l"},
    {"\xCC\x81", ""},
    {"\xC2\xAA", "wal"},
    {"\xE2\x85\xB0", "wnl"},
    {"\xE4\xB8\x89", "wan"},
    {"\xC3\xA9\xD9\xA1", "wl"},
    {"\xF0\x9D\x9F\x8E", "wdcn"},
    {"\xF0\x9F\x98\x80", ""},
    {"\xC3\x9F"
     "1",
     "wl"},
    {"\xCE\x94\xCE\xB1", "wat"},
};

Series case_of(const Series& s, std::size_t map) {
    switch (map) {
        case 0:
            return Series{dftu_series_to_lowercase(s.handle())};
        case 1:
            return Series{dftu_series_to_uppercase(s.handle())};
        case 2:
            return Series{
                dftu_series_str_case(s.handle(), DFTU_STR_CAPITALIZE)};
        case 3:
            return Series{
                dftu_series_str_case(s.handle(), DFTU_STR_TITLE_CASE)};
        case 4:
            return Series{dftu_series_str_case(s.handle(), DFTU_STR_SWAPCASE)};
        default:
            return Series{dftu_series_str_case(s.handle(), DFTU_STR_CASEFOLD)};
    }
}

// `body(column, name)` for `rows` flat, cut from a larger buffer, as
// LargeString and as a dictionary, in both modes.
template <class Body>
void each_layout(const Rows& rows, Body body) {
    const Series flat = strings_with_nulls(rows);
    const Series cut = make_offset(rows, 77);
    const Series wide = flat.cast(TypeId::LargeString);
    const Series dict = flat.dictionary_encode();
    REQUIRE(wide.valid());
    REQUIRE(dict.valid());
    both_modes([&](dstd::CStringView mode) {
        INFO(mode.c_str());
        body(flat, "flat");
        body(cut, "cut");
        body(wide, "large");
        body(dict, "dictionary");
    });
}

dstd::Vector<dstd::String> list_row(const Series& list, std::int64_t i) {
    const std::int32_t* off = dftu_series_offsets(list.handle());
    Series child{dftu_series_child(list.handle(), 0)};
    dstd::Vector<dstd::String> out;
    for (std::int32_t k = off[i]; k < off[i + 1]; ++k)
        out.emplace_back(child.string_at(k));
    return out;
}

}  // namespace

TEST_SUITE("string simd") {
    TEST_CASE("reports the dispatched target") {
        std::printf("string kernels: Highway target %s\n",
                    strsimd::target_name());
        CHECK(dstd::String(strsimd::target_name()).size() > 0);
    }

    TEST_CASE("bit helpers") {
        dstd::Vector<std::uint64_t> b(4, 0);
        for (std::size_t i : {0u, 63u, 64u, 130u, 255u})
            b[i >> 6] |= std::uint64_t{1} << (i & 63);
        CHECK(strsimd::bits_any(b.data(), 0, 1));
        CHECK(!strsimd::bits_any(b.data(), 1, 63));
        CHECK(strsimd::bits_any(b.data(), 1, 64));
        CHECK(strsimd::bits_next(b.data(), 1, 256) == 63);
        CHECK(strsimd::bits_next(b.data(), 131, 255) == 255);  // none: e
        CHECK(strsimd::bits_next(b.data(), 64, 65) == 64);
        CHECK(strsimd::bits_prev(b.data(), 0, 256) == 255);
        CHECK(strsimd::bits_prev(b.data(), 1, 63) == strsimd::NPOS);
        CHECK(strsimd::bits_prev(b.data(), 0, 130) == 64);
        CHECK(strsimd::bits_prev(b.data(), 65, 131) == 130);
    }

    TEST_CASE("case maps") {
        for (const Rows& in : corpora()) {
            Series s = strings_with_nulls(in);
            both_modes([&](dstd::CStringView mode) {
                expect_strings(Series{dftu_series_str_case(
                                   s.handle(), DFTU_STR_CAPITALIZE)},
                               map_rows(in, r_capitalize), mode);
                expect_strings(Series{dftu_series_str_case(
                                   s.handle(), DFTU_STR_TITLE_CASE)},
                               map_rows(in, r_title), mode);
                expect_strings(
                    Series{dftu_series_str_case(s.handle(), DFTU_STR_SWAPCASE)},
                    map_rows(in, r_swapcase), mode);
            });
        }
    }

    TEST_CASE("character classes") {
        for (const Rows& in : corpora()) {
            Series s = strings_with_nulls(in);
            for (int cls = DFTU_STR_ALNUM; cls <= DFTU_STR_TITLE; ++cls) {
                dstd::Vector<std::uint8_t> want;
                for (const Row& r : in)
                    want.push_back(r ? r_is(*r, cls) : false);
                both_modes([&](dstd::CStringView mode) {
                    expect_bools(Series{dftu_series_str_is(s.handle(), cls)},
                                 in, want, mode);
                });
            }
        }
    }

    TEST_CASE("character classes by row and by whole-buffer bit mask") {
        // Long strings take the early-exit per-row path; every length 0..300,
        // a bad byte first / last / nowhere / random, equal to the reference
        // under both strategies, the vector kernels and the forced byte loop.
        std::mt19937 rng(7);
        auto build = [&](int kind, std::size_t len, int cls) {
            dstd::String s(len, 'a');  // good for alnum/alpha/lower
            if (cls == DFTU_STR_DIGIT || cls == DFTU_STR_DECIMAL ||
                cls == DFTU_STR_NUMERIC)
                s.assign(len, '5');
            else if (cls == DFTU_STR_SPACE)
                s.assign(len, ' ');
            else if (cls == DFTU_STR_UPPER)
                s.assign(len, 'A');
            else if (cls == DFTU_STR_TITLE)
                for (std::size_t i = 0; i < len; ++i) s[i] = i % 5 ? 'a' : 'A';
            if (kind == 1 && len) s[0] = '\x01';
            if (kind == 2 && len) s[len - 1] = '\x01';
            if (kind == 3)
                for (char& c : s) c = random_byte(rng());
            return s;
        };
        for (int cls = DFTU_STR_ALNUM; cls <= DFTU_STR_TITLE; ++cls) {
            Rows in;
            for (std::size_t len = 0; len <= 300; ++len)
                for (int kind = 0; kind < 4; ++kind)
                    in.push_back(build(kind, len, cls));
            in.push_back(Row{});
            dstd::Vector<std::uint8_t> want;
            for (const Row& r : in) want.push_back(r ? r_is(*r, cls) : false);
            Series s = strings_with_nulls(in);
            for (strsimd::PredStrategy st :
                 {strsimd::PredStrategy::Bits, strsimd::PredStrategy::Rows,
                  strsimd::PredStrategy::Auto}) {
                strsimd::set_pred_strategy(st);
                both_modes([&](dstd::CStringView mode) {
                    expect_bools(Series{dftu_series_str_is(s.handle(), cls)},
                                 in, want, mode);
                });
            }
            strsimd::set_pred_strategy(strsimd::PredStrategy::Auto);
        }
    }

    TEST_CASE("pad, zfill, repeat, remove, slice") {
        for (const Rows& in : corpora()) {
            Series s = strings_with_nulls(in);
            both_modes([&](dstd::CStringView mode) {
                for (std::int64_t w : {0, 1, 5, 64, 131}) {
                    expect_strings(
                        Series{dftu_series_str_pad_start(s.handle(), w, '*')},
                        map_rows(in,
                                 [&](dstd::StringView x) {
                                     return r_pad(x, w, '*', 0);
                                 }),
                        mode);
                    expect_strings(
                        Series{dftu_series_str_pad_end(s.handle(), w, '*')},
                        map_rows(in,
                                 [&](dstd::StringView x) {
                                     return r_pad(x, w, '*', 1);
                                 }),
                        mode);
                    expect_strings(
                        Series{dftu_series_str_center(s.handle(), w, '*')},
                        map_rows(in,
                                 [&](dstd::StringView x) {
                                     return r_pad(x, w, '*', 2);
                                 }),
                        mode);
                    expect_strings(Series{dftu_series_str_zfill(s.handle(), w)},
                                   map_rows(in,
                                            [&](dstd::StringView x) {
                                                return r_zfill(x, w);
                                            }),
                                   mode);
                }
                for (std::int64_t n : {0, 1, 3}) {
                    expect_strings(
                        Series{dftu_series_str_repeat(s.handle(), n)},
                        map_rows(in,
                                 [&](dstd::StringView x) {
                                     dstd::String o;
                                     for (std::int64_t k = 0; k < n; ++k)
                                         o += x;
                                     return o;
                                 }),
                        mode);
                }
                for (const dstd::String p : {"a", "ab", "", "--"}) {
                    expect_strings(
                        Series{dftu_series_str_remove_prefix(
                            s.handle(), p.data(),
                            static_cast<std::int32_t>(p.size()))},
                        map_rows(in,
                                 [&](dstd::StringView x) {
                                     return dstd::String(
                                         !p.empty() &&
                                                 x.compare(0, p.size(), p) == 0
                                             ? x.substr(p.size())
                                             : x);
                                 }),
                        mode);
                    expect_strings(
                        Series{dftu_series_str_remove_suffix(
                            s.handle(), p.data(),
                            static_cast<std::int32_t>(p.size()))},
                        map_rows(in,
                                 [&](dstd::StringView x) {
                                     return dstd::String(
                                         !p.empty() && x.size() >= p.size() &&
                                                 x.compare(x.size() - p.size(),
                                                           p.size(), p) == 0
                                             ? x.substr(0, x.size() - p.size())
                                             : x);
                                 }),
                        mode);
                }
                for (auto [st, ln] :
                     dstd::Vector<dstd::Pair<std::int64_t, std::int64_t>>{
                         {0, 3}, {2, -1}, {-3, 2}, {100, 5}, {0, 0}}) {
                    expect_strings(
                        Series{dftu_series_str_slice(s.handle(), st, ln)},
                        map_rows(in,
                                 [&](dstd::StringView x) {
                                     return r_slice(x, st, ln);
                                 }),
                        mode);
                }
            });
        }
    }

    // Row i of `parts` is null where `in[i]` is, and elsewhere the list that
    // `want` gives for the row's text.
    template <class Want>
    void check_list_rows(const Series& parts, const Rows& in, Want want) {
        for (std::size_t i = 0; i < in.size(); ++i) {
            const auto ii = static_cast<std::int64_t>(i);
            REQUIRE(parts.is_null(ii) == !in[i].has_value());
            if (in[i]) REQUIRE(list_row(parts, ii) == want(*in[i]));
        }
    }

    TEST_CASE("split, partition, join, rfind") {
        for (const Rows& in : corpora()) {
            Series s = strings_with_nulls(in);
            both_modes([&](dstd::CStringView mode) {
                INFO(mode);
                for (const dstd::String sep : {",", "--", "ab", "", "abc"}) {
                    Series parts{dftu_series_str_split(
                        s.handle(), sep.data(),
                        static_cast<std::int32_t>(sep.size()))};
                    REQUIRE(parts.valid());
                    check_list_rows(parts, in, [&](dstd::StringView row) {
                        return r_split(row, sep);
                    });
                    Series joined{
                        dftu_series_list_join(parts.handle(), "|", 1)};
                    REQUIRE(joined.valid());
                    for (std::size_t i = 0; i < in.size(); ++i) {
                        if (!in[i]) continue;
                        dstd::String want;
                        const auto p = r_split(*in[i], sep);
                        for (std::size_t k = 0; k < p.size(); ++k)
                            want += (k ? "|" : "") + p[k];
                        REQUIRE(dstd::String(joined.string_at(
                                    static_cast<std::int64_t>(i))) == want);
                    }
                    Series glued{dftu_series_list_join(parts.handle(), "", 0)};
                    REQUIRE(glued.valid());
                }
                for (const dstd::String sep : {",", "--", "aa", "ab", ""}) {
                    for (const std::int64_t max : {-1, 0, 1, 2, 5}) {
                        for (int right : {0, 1}) {
                            Series parts{dftu_series_str_split_n(
                                s.handle(), sep.data(),
                                static_cast<std::int32_t>(sep.size()), max,
                                right)};
                            REQUIRE(parts.valid());
                            check_list_rows(
                                parts, in, [&](dstd::StringView row) {
                                    return r_split_n(row, sep, max, right != 0);
                                });
                        }
                    }
                }
                for (const dstd::String sep : {",", "--", "ab", "abc"}) {
                    for (int right : {0, 1}) {
                        Series parts{dftu_series_str_partition(
                            s.handle(), sep.data(),
                            static_cast<std::int32_t>(sep.size()), right)};
                        REQUIRE(parts.valid());
                        check_list_rows(parts, in, [&](dstd::StringView row) {
                            return r_partition(row, sep, right != 0);
                        });
                    }
                }
                for (const dstd::String n :
                     {",", "--", "ab", "", "abc", "b-"}) {
                    Series r{dftu_series_str_rfind(
                        s.handle(), n.data(),
                        static_cast<std::int32_t>(n.size()))};
                    REQUIRE(r.valid());
                    for (std::size_t i = 0; i < in.size(); ++i) {
                        const auto ii = static_cast<std::int64_t>(i);
                        REQUIRE(r.is_null(ii) == !in[i].has_value());
                        if (!in[i]) continue;
                        const std::size_t hit = in[i]->rfind(n);
                        const std::int64_t want =
                            hit == dstd::String::npos
                                ? -1
                                : r_chars(
                                      dstd::StringView(*in[i]).substr(0, hit));
                        REQUIRE(r.data<std::int64_t>()[i] == want);
                    }
                }
            });
        }
    }

    TEST_CASE("cat keeps the nulls of both sides") {
        const Rows a = corpus(3, false);
        Rows b = corpus(4, false);
        b.resize(a.size());
        Series sa = strings_with_nulls(a), sb = strings_with_nulls(b);
        Rows want;
        for (std::size_t i = 0; i < a.size(); ++i)
            want.push_back(a[i] && b[i] ? Row{*a[i] + *b[i]} : Row{});
        expect_strings(Series{dftu_series_str_cat(sa.handle(), sb.handle())},
                       want, "cat");
    }

    TEST_CASE("a column cut from a larger one and a dictionary column") {
        const Rows in = corpus(5, false);
        Series s = strings_with_nulls(in);
        // A column whose offsets start past 0 (a window of a larger buffer):
        // 77 bytes of junk, then the rows.
        const Rows cut_rows(in.begin() + 40, in.begin() + 160);
        Series cut = make_offset(cut_rows, 77);
        both_modes([&](dstd::CStringView mode) {
            expect_strings(
                Series{dftu_series_str_case(cut.handle(), DFTU_STR_TITLE_CASE)},
                map_rows(cut_rows, r_title), mode);
            expect_strings(
                Series{dftu_series_str_pad_start(cut.handle(), 20, '.')},
                map_rows(
                    cut_rows,
                    [](dstd::StringView x) { return r_pad(x, 20, '.', 0); }),
                mode);
            Series parts{dftu_series_str_split(cut.handle(), ",", 1)};
            REQUIRE(parts.valid());
            for (std::size_t i = 0; i < cut_rows.size(); ++i)
                if (cut_rows[i])
                    REQUIRE(list_row(parts, static_cast<std::int64_t>(i)) ==
                            r_split(*cut_rows[i], ","));
        });
        Series dict = s.dictionary_encode();
        if (dict.valid()) {
            expect_strings(
                Series{dftu_series_str_case(dict.handle(), DFTU_STR_SWAPCASE)},
                map_rows(in, r_swapcase), "dictionary");
        }
    }

    TEST_CASE("a case map of a tail slice holds only the slice bytes") {
        dstd::Vector<dstd::String> values;
        for (int i = 0; i < 10000; ++i)
            values.push_back(dstd::String(200, 'a') + dstd::fmt<"{}">(i));
        const Series big = Series::strings(values);
        const Series tail = big.slice(9990, 10);
        REQUIRE(dftu_series_offsets(tail.handle())[0] != 0);
        for (int kind : {0, 1, 2}) {
            Series out{kind == 0
                           ? dftu_series_to_uppercase(tail.handle())
                           : dftu_series_str_case(
                                 tail.handle(), kind == 1 ? DFTU_STR_TITLE_CASE
                                                          : DFTU_STR_SWAPCASE)};
            REQUIRE(out.valid());
            CHECK(dftu_series_buffer_bytes(out.handle()) < 3000);
            for (std::int64_t i = 0; i < 10; ++i) {
                const dstd::StringView got = out.string_at(i);
                CHECK(got.size() == values[9990 + i].size());
                CHECK(got[0] == 'A');
            }
        }
    }

    TEST_CASE("case maps know the letters of all languages") {
        for (const CaseRow& c : CASE_ROWS) {
            const dstd::StringView want[] = {c.lower, c.upper,    c.capitalize,
                                             c.title, c.swapcase, c.fold};
            for (std::size_t m = 0; m < std::size(want); ++m) {
                // The row alone, after and before ASCII rows, and by a null.
                const Rows in{Row{c.text}, Row{}, Row{"plain Text"}, Row{""},
                              Row{c.text}};
                const Rows ascii{Row{"plain Text"}};
                const Series plain = case_of(strings_with_nulls(ascii), m);
                const Rows out{Row{want[m]}, Row{},
                               Row{dstd::String(plain.string_at(0))}, Row{""},
                               Row{want[m]}};
                each_layout(in, [&](const Series& s, dstd::CStringView layout) {
                    INFO(m);
                    expect_strings(case_of(s, m), out, layout);
                });
            }
        }
    }

    TEST_CASE("character classes know the letters of all languages") {
        for (const ClassRow& c : CLASS_ROWS) {
            const Rows in{Row{c.text}, Row{}, Row{c.text}};
            for (int cls = DFTU_STR_ALNUM; cls <= DFTU_STR_TITLE; ++cls) {
                const std::uint8_t is = c.classes.find(CLASS_LETTERS[cls]) !=
                                        dstd::StringView::npos;
                const std::uint8_t want[] = {is, 0, is};
                for (strsimd::PredStrategy st : {strsimd::PredStrategy::Bits,
                                                 strsimd::PredStrategy::Rows}) {
                    strsimd::set_pred_strategy(st);
                    each_layout(
                        in, [&](const Series& s, dstd::CStringView layout) {
                            INFO(cls);
                            INFO(c.text);
                            expect_bools(
                                Series{dftu_series_str_is(s.handle(), cls)}, in,
                                want, layout);
                        });
                }
                strsimd::set_pred_strategy(strsimd::PredStrategy::Auto);
            }
        }
    }

    TEST_CASE("find and rfind give character positions") {
        struct Case {
            dstd::StringView needle;
            std::int64_t first[4], last[4];
        };
        // Python's str.find and str.rfind of each row.
        const Rows in{Row{"caf\xC3\xA9 bar b"}, Row{"plain b, b"}, Row{},
                      Row{"\xF0\x9F\x98\x80\xE6\x97\xA5\xC3\xA9"}};
        const Case cases[] = {
            {"b", {5, 6, 0, -1}, {9, 9, 0, -1}},
            {"\xC3\xA9", {3, -1, 0, 2}, {3, -1, 0, 2}},
            {"c", {0, -1, 0, -1}, {0, -1, 0, -1}},
            {"", {0, 0, 0, 0}, {10, 10, 0, 3}},
        };
        const auto check = [&](const Series& got, const std::int64_t* want) {
            REQUIRE(got.valid());
            for (std::int64_t i = 0; i < 4; ++i) {
                CAPTURE(i);
                REQUIRE(got.is_null(i) == (i == 2));
                if (i != 2) CHECK(got.data<std::int64_t>()[i] == want[i]);
            }
        };
        each_layout(in, [&](const Series& s, dstd::CStringView layout) {
            INFO(layout.c_str());
            for (const Case& c : cases) {
                CAPTURE(c.needle);
                check(s.str_find(c.needle), c.first);
                check(s.str_rfind(c.needle), c.last);
            }
        });
    }

    TEST_CASE("str_count_matches counts the matches of a regex") {
        const Rows in{Row{"caf\xC3\xA9 12"}, Row{}, Row{"a.b.c"}, Row{""}};
        const auto check = [&](const Series& s, dstd::StringView pattern,
                               std::int64_t a, std::int64_t b, std::int64_t c) {
            CAPTURE(pattern);
            const Series got = s.str_count_matches(pattern);
            REQUIRE(got.valid());
            const auto* v = got.data<std::int64_t>();
            CHECK(v[0] == a);
            CHECK(got.is_null(1));
            CHECK(v[2] == b);
            CHECK(v[3] == c);
        };
        each_layout(in, [&](const Series& s, dstd::CStringView layout) {
            INFO(layout.c_str());
            check(s, "\\w", 6, 3, 0);
            check(s, ".", 7, 5, 0);
            check(s, "\\.", 0, 2, 0);
            check(s, "a", 1, 1, 0);
            check(s, "a|b", 1, 2, 0);
            check(s, "", 8, 6, 1);
            check(s, "x*", 8, 6, 1);
            CHECK_FALSE(s.str_count_matches("(").valid());
            CHECK_FALSE(s.str_count_matches("(a)\\1").valid());
        });
        // A match that reaches its work limit has no count. The bad byte keeps
        // the value off the engine without a limit.
        const Rows hard{Row{dstd::String(10000, 'a') + "!\xFF"}, Row{"aa"}};
        const Series got =
            strings_with_nulls(hard).str_count_matches("^(a|aa)+$");
        REQUIRE(got.valid());
        CHECK(got.is_null(0));
        CHECK(got.data<std::int64_t>()[1] == 1);
        CHECK_FALSE(
            Series::nulls(TypeId::Int64, 1).str_count_matches("a").valid());
    }

    TEST_CASE("strips trim the white space of str.isspace") {
        const dstd::String ws =
            "\xC2\x85\xC2\xA0\xE1\x9A\x80\xE2\x80\x83\xE2\x80\xA8"
            "\xE3\x80\x80\x1C\x1F \t";
        // U+200B is not white space, and a cut character is not one either.
        for (const dstd::String core :
             {"a b", "\xE2\x80\x8B", "\x85", "\xC2", "\xA0x\xE3\x80", ""}) {
            const Rows in{Row{ws + core + ws}, Row{}, Row{core}};
            each_layout(in, [&](const Series& s, dstd::CStringView layout) {
                expect_strings(Series{dftu_series_str_strip(s.handle())},
                               Rows{Row{core}, Row{}, Row{core}}, layout);
                expect_strings(
                    Series{dftu_series_str_lstrip(s.handle())},
                    Rows{Row{core.empty() ? "" : core + ws}, Row{}, Row{core}},
                    layout);
                expect_strings(
                    Series{dftu_series_str_rstrip(s.handle())},
                    Rows{Row{core.empty() ? "" : ws + core}, Row{}, Row{core}},
                    layout);
            });
        }
    }

    TEST_CASE("invalid UTF-8 has no case, no class and no lost byte") {
        // A cut, an overlong, a surrogate and an out of range sequence, each
        // between letters and at the end of the buffer.
        for (const dstd::String bad :
             {"\xC3", "\xE1\xBC", "\xF0\x90\x90", "\xC0\xAF", "\xED\xA0\x80",
              "\xF4\x90\x80\x80", "\xF8\x88\x80\x80\x80", "\xBF"}) {
            const Rows in{Row{"\xC3\xA9" + bad + "a"}, Row{bad}};
            each_layout(in, [&](const Series& s, dstd::CStringView layout) {
                expect_strings(case_of(s, 0), in, layout);
                expect_strings(case_of(s, 1),
                               Rows{Row{"\xC3\x89" + bad + "A"}, Row{bad}},
                               layout);
                expect_strings(case_of(s, 3),
                               Rows{Row{"\xC3\x89" + bad + "A"}, Row{bad}},
                               layout);
                expect_strings(Series{dftu_series_str_strip(s.handle())}, in,
                               layout);
                const std::uint8_t none[] = {0, 0};
                for (int cls = DFTU_STR_ALNUM; cls <= DFTU_STR_TITLE; ++cls)
                    expect_bools(Series{dftu_series_str_is(s.handle(), cls)},
                                 in, none, layout);
            });
        }
    }

    TEST_CASE("a constant column maps its one value") {
        const Series one =
            strings_with_nulls(Rows{Row{"\xC3\x9F"
                                        "a\xE2\x80\x83"}});
        Series same = one.slice(0, 1);
        same.handle()->encoding = Encoding::Constant;
        same.handle()->length = 3;
        const auto rows = [](dstd::StringView text) {
            return Rows(3, Row{dstd::String(text)});
        };
        expect_strings(Series{dftu_series_to_uppercase(same.handle())},
                       rows("SSA\xE2\x80\x83"), "upper");
        expect_strings(
            Series{dftu_series_str_case(same.handle(), DFTU_STR_CASEFOLD)},
            rows("ssa\xE2\x80\x83"), "casefold");
        expect_strings(Series{dftu_series_str_strip(same.handle())},
                       rows("\xC3\x9F"
                            "a"),
                       "strip");
        const std::uint8_t none[] = {0, 0, 0};
        expect_bools(Series{dftu_series_str_is(same.handle(), DFTU_STR_ALPHA)},
                     rows(""), none, "isalpha");
    }

    TEST_CASE("a large column maps the few rows outside ASCII") {
        constexpr std::int64_t N = 50000;
        dstd::Vector<dstd::String> values, upper;
        for (std::int64_t i = 0; i < N; ++i) {
            const bool letters = i % 997 == 0;
            values.push_back(dstd::fmt<"row {} {}">(i, letters ? "stra\xC3\x9F"
                                                                 "e"
                                                               : "abc"));
            upper.push_back(
                dstd::fmt<"ROW {} {}">(i, letters ? "STRASSE" : "ABC"));
        }
        const Series out = Series::strings(values).to_uppercase();
        REQUIRE(out.length() == N);
        for (std::int64_t i = 0; i < N; ++i)
            REQUIRE(out.string_at(i) == upper[static_cast<std::size_t>(i)]);
    }

    TEST_CASE("a Binary column keeps the ASCII rules of Python's bytes") {
        const dstd::String text =
            "\xC3\xA9"
            "a\xC2\xA0";
        const std::int32_t offsets[] = {0,
                                        static_cast<std::int32_t>(text.size())};
        const Series s{
            dftu_series_new_string(static_cast<dftu_dtype>(TypeId::Binary),
                                   offsets, text.data(), 1, nullptr)};
        const Series up{dftu_series_to_uppercase(s.handle())};
        REQUIRE(up.valid());
        CHECK(up.type() == TypeId::Binary);
        CHECK(up.string_at(0) ==
              "\xC3\xA9"
              "A\xC2\xA0");
        const Series strip{dftu_series_str_strip(s.handle())};
        CHECK(strip.string_at(0) == text);
        const Series lower{dftu_series_str_is(s.handle(), DFTU_STR_LOWER)};
        CHECK((lower.data<std::uint8_t>()[0] & 1) == 1);
        CHECK(s.str_find("a").data<std::int64_t>()[0] == 2);
        CHECK(s.str_rfind("").data<std::int64_t>()[0] == 5);
        const Series alpha_{dftu_series_str_is(s.handle(), DFTU_STR_ALPHA)};
        CHECK((alpha_.data<std::uint8_t>()[0] & 1) == 0);
    }

    TEST_CASE("every op on a Binary column gives bytes, by the byte rules") {
        const dstd::String bad = "\xFF";
        // U+00E9 is two bytes, and the last row is not UTF-8.
        Series s = strings_with_nulls(Rows{Row{"\xC3\xA9"
                                               "a"},
                                           Row{}, Row{bad + "a"}});
        s.handle()->type = TypeId::Binary;
        const auto is = [](const Series& got, const Rows& want) {
            REQUIRE(got.valid());
            CHECK(got.type() == TypeId::Binary);
            expect_strings(got, want, "binary");
        };
        const Rows upper{Row{"\xC3\xA9"
                             "A"},
                         Row{}, Row{bad + "A"}};
        for (std::size_t map = 0; map < 6; ++map) {
            const Series got = case_of(s, map);
            CHECK(got.type() == TypeId::Binary);
        }
        is(s.str_case(DFTU_STR_SWAPCASE), upper);
        is(s.str_strip(), Rows{Row{"\xC3\xA9"
                                   "a"},
                               Row{}, Row{bad + "a"}});
        is(s.str_extract("(.)", 1), Rows{Row{"\xC3"}, Row{}, Row{bad}});
        is(s.str_extract("(\\w)", 1), Rows{Row{"a"}, Row{}, Row{"a"}});
        is(s.str_regex_replace(".", "-"), Rows{Row{"---"}, Row{}, Row{"--"}});
        is(s.str_replace_all("a", bad),
           Rows{Row{"\xC3\xA9" + bad}, Row{}, Row{bad + bad}});
        is(s.str_center(5, bad), Rows{Row{bad +
                                          "\xC3\xA9"
                                          "a" +
                                          bad},
                                      Row{}, Row{bad + bad + bad + "a" + bad}});
        CHECK_FALSE(s.str_center(5, "\xC3\xA9").valid());
        is(s.str_repeat(2), Rows{Row{"\xC3\xA9"
                                     "a\xC3\xA9"
                                     "a"},
                                 Row{}, Row{bad + "a" + bad + "a"}});
        const auto list = [&](const Series& got, const Rows& items) {
            REQUIRE(got.valid());
            is(got.child(0), items);
        };
        list(s.str_findall("[^a]"), Rows{Row{"\xC3"}, Row{"\xA9"}, Row{bad}});
        list(s.str_split("a"),
             Rows{Row{"\xC3\xA9"}, Row{""}, Row{bad}, Row{""}});
        list(s.str_partition("a"), Rows{Row{"\xC3\xA9"}, Row{"a"}, Row{""},
                                        Row{bad}, Row{"a"}, Row{""}});
        is(s.str_split("a").list_join("-"),
           Rows{Row{"\xC3\xA9-"}, Row{}, Row{bad + "-"}});
        const Series dots = s.str_count_matches(".");
        CHECK(dots.data<std::int64_t>()[0] == 3);
        CHECK(dots.data<std::int64_t>()[2] == 2);
        const auto mask = [&](const Series& got, std::uint8_t want) {
            REQUIRE(got.valid());
            CHECK((got.data<std::uint8_t>()[0] & 0b101) == want);
        };
        mask(s.str_search("^\\w"), 0);
        mask(s.str_search("(?i)^\xC3\x89"), 0);
        mask(s.str_search("(?i)^\xC3\xA9"
                          "A"),
             0b001);
        mask(s.str_matches("..."), 0b001);
        mask(s.str_search("^\\xFF"), 0b100);
        // A character that no byte holds.
        CHECK_FALSE(s.str_search("\\x{100}").valid());
    }

    TEST_CASE("a pad takes any width") {
        constexpr std::int64_t LEAST = std::numeric_limits<std::int64_t>::min();
        constexpr std::int64_t MOST = std::numeric_limits<std::int64_t>::max();
        const Rows in{Row{"a"}, Row{}, Row{"\xC3\xA9"}, Row{""}};
        each_layout(in, [&](const Series& s, dstd::CStringView layout) {
            for (const std::int64_t w :
                 {LEAST, LEAST + 1, std::int64_t{-1}, std::int64_t{0}}) {
                expect_strings(s.str_pad_start(w), in, layout);
                expect_strings(s.str_pad_end(w, "\xC3\xA9"), in, layout);
                expect_strings(s.str_center(w), in, layout);
                expect_strings(s.str_zfill(w), in, layout);
            }
            for (const std::int64_t w :
                 {MOST, MOST - 1, MOST / 2 + 2, std::int64_t{1} << 32,
                  std::int64_t{1} << 31}) {
                CHECK_FALSE(s.str_pad_start(w).valid());
                CHECK_FALSE(s.str_pad_end(w, "\xC3\xA9").valid());
                CHECK_FALSE(s.str_center(w, "\xF0\x9F\x99\x82").valid());
                CHECK_FALSE(s.str_zfill(w).valid());
                CHECK_FALSE(s.str_repeat(w).valid());
            }
        });
    }

    TEST_CASE("a pad takes one character of any language") {
        const Rows in{Row{"\xCF\x80"}, Row{}, Row{"ab"}};
        const dstd::String e = "\xC3\xA9";
        each_layout(in, [&](const Series& s, dstd::CStringView layout) {
            expect_strings(s.str_center(3, e),
                           Rows{Row{e + "\xCF\x80" + e}, Row{}, Row{e + "ab"}},
                           layout);
            expect_strings(
                s.str_pad_start(4, e),
                Rows{Row{e + e + e + "\xCF\x80"}, Row{}, Row{e + e + "ab"}},
                layout);
            expect_strings(s.str_pad_end(3, e),
                           Rows{Row{"\xCF\x80" + e + e}, Row{}, Row{"ab" + e}},
                           layout);
            for (const dstd::StringView fill : {"", "ab", "\xC3", "\xC3\xA9x"})
                CHECK_FALSE(s.str_center(3, fill).valid());
        });
    }

    TEST_CASE("output past the int32 offsets is refused, not wrapped") {
        const Rows in{Row{dstd::String(1 << 20, 'a')},
                      Row{dstd::String(1 << 20, 'b')}};
        Series s = strings_with_nulls(in);
        CHECK(dftu_series_str_repeat(s.handle(), 1 << 12) == nullptr);
    }
}
