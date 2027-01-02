// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/kernels/unicode_text.h>
#include <dftracer/utils/dataframe/kernels/unicode_text_tables.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/utf8.h>
#include <utf8proc.h>

#include <algorithm>

namespace dftracer::utils::dataframe::text {

namespace {

constexpr std::uint32_t SMALL_SHARP_S = 0xDF;
constexpr std::uint32_t CAPITAL_I_WITH_DOT = 0x130;
constexpr std::uint32_t SMALL_N_WITH_APOSTROPHE = 0x149;
constexpr std::uint32_t COMBINING_DOT_ABOVE = 0x307;
constexpr std::uint32_t COMBINING_IOTA = 0x345;
constexpr std::uint32_t CAPITAL_SIGMA = 0x3A3;
constexpr std::uint32_t SMALL_IOTA = 0x3B9;
constexpr std::uint32_t SMALL_FINAL_SIGMA = 0x3C2;
constexpr std::uint32_t CAPITAL_SHARP_S = 0x1E9E;

// One step through a text: a code point of `size` bytes, or one byte that is
// not valid UTF-8.
struct Step {
    std::uint32_t cp;
    std::uint32_t size;
    bool valid;
};

const std::uint8_t* bytes_of(dstd::StringView s) {
    return reinterpret_cast<const std::uint8_t*>(s.data());
}

// The step at byte `i` of `s`, which has more than `i` bytes.
Step step_at(dstd::StringView s, std::size_t i) {
    const std::uint8_t* p = bytes_of(s) + i;
    if (*p < 0x80) return {*p, 1, true};
    const std::size_t n = dstd::utf8_sequence_size(p, s.size() - i);
    if (n == 0) return {*p, 1, false};
    return {dstd::utf8_code_point(p, n), static_cast<std::uint32_t>(n), true};
}

// The step that ends before byte `end` of `s`, which is not 0.
Step step_before(dstd::StringView s, std::size_t end) {
    const std::uint8_t* p = bytes_of(s);
    std::size_t i = end - 1;
    while (i > 0 && end - i < 4 && (p[i] & 0xC0) == 0x80) --i;
    const Step step = step_at(s, i);
    if (step.valid && i + step.size == end) return step;
    return {p[end - 1], 1, false};
}

template <std::size_t N>
bool in_ranges(const CodePointRange (&ranges)[N], std::uint32_t c) {
    const auto* const it = std::lower_bound(
        std::begin(ranges), std::end(ranges), c,
        [](const CodePointRange& r, std::uint32_t k) { return r.last < k; });
    return it != std::end(ranges) && it->first <= c;
}

utf8proc_category_t category(std::uint32_t c) {
    return utf8proc_category(static_cast<utf8proc_int32_t>(c));
}

bool is_letter(std::uint32_t c) {
    const auto k = category(c);
    return k >= UTF8PROC_CATEGORY_LU && k <= UTF8PROC_CATEGORY_LO;
}
bool is_digit(std::uint32_t c) {
    return is_decimal(c) || in_ranges(OTHER_DIGITS, c);
}
bool is_numeric(std::uint32_t c) {
    const auto k = category(c);
    return (k >= UTF8PROC_CATEGORY_ND && k <= UTF8PROC_CATEGORY_NO) ||
           in_ranges(NUMERIC_LETTERS, c);
}

enum class Case : std::uint8_t { None, Lower, Upper, Title };

Case case_of(std::uint32_t c) {
    if (c < 0x80) {
        const char ch = static_cast<char>(c);
        if (dstd::is_ascii_lower(ch)) return Case::Lower;
        return dstd::is_ascii_upper(ch) ? Case::Upper : Case::None;
    }
    const auto u = static_cast<utf8proc_int32_t>(c);
    if (utf8proc_isupper(u) != 0) return Case::Upper;
    if (utf8proc_islower(u) != 0) return Case::Lower;
    return category(c) == UTF8PROC_CATEGORY_LT ? Case::Title : Case::None;
}

bool is_case_ignorable(std::uint32_t c) {
    switch (category(c)) {
        case UTF8PROC_CATEGORY_MN:
        case UTF8PROC_CATEGORY_ME:
        case UTF8PROC_CATEGORY_CF:
        case UTF8PROC_CATEGORY_LM:
        case UTF8PROC_CATEGORY_SK:
            return true;
        default:
            return in_ranges(IGNORABLE_MARKS, c);
    }
}

// Whether `step` is a cased letter. A step that final sigma skips is not asked.
bool is_cased(const Step& step) {
    return step.valid && case_of(step.cp) != Case::None;
}

// The Final_Sigma rule of the Unicode SpecialCasing data, for the sigma at
// bytes [begin, end) of `s`: a cased letter before it and none after it, the
// case-ignorable ones skipped.
bool is_final_sigma(dstd::StringView s, std::size_t begin, std::size_t end) {
    bool cased_before = false;
    while (begin > 0) {
        const Step step = step_before(s, begin);
        if (!step.valid || !is_case_ignorable(step.cp)) {
            cased_before = is_cased(step);
            break;
        }
        begin -= step.size;
    }
    if (!cased_before) return false;
    while (end < s.size()) {
        const Step step = step_at(s, end);
        if (!step.valid || !is_case_ignorable(step.cp)) return !is_cased(step);
        end += step.size;
    }
    return true;
}

// The code points that one becomes.
struct Mapped {
    utf8proc_int32_t cp[4];
    std::size_t size;
};

Mapped one(utf8proc_int32_t c) { return {{c}, 1}; }

Mapped to_fold(std::uint32_t c) {
    Mapped out;
    int boundary = 0;
    out.size = static_cast<std::size_t>(
        utf8proc_decompose_char(static_cast<utf8proc_int32_t>(c), out.cp, 4,
                                UTF8PROC_CASEFOLD, &boundary));
    return out;
}

// Whether `c` has a special upper case of more than one code point, which is
// then the upper case of each code point of its fold.
bool has_special_upper(std::uint32_t c, Mapped& fold) {
    if (utf8proc_get_property(static_cast<utf8proc_int32_t>(c))
                ->casefold_seqindex == UINT16_MAX ||
        c == CAPITAL_I_WITH_DOT || c == CAPITAL_SHARP_S)
        return false;
    fold = to_fold(c);
    return fold.size > 1;
}

Mapped to_upper(std::uint32_t c) {
    Mapped out;
    if (!has_special_upper(c, out))
        return one(utf8proc_toupper(static_cast<utf8proc_int32_t>(c)));
    for (std::size_t i = 0; i < out.size; ++i)
        out.cp[i] = utf8proc_toupper(out.cp[i]);
    return out;
}

Mapped to_title(std::uint32_t c) {
    const auto u = static_cast<utf8proc_int32_t>(c);
    const utf8proc_int32_t title = utf8proc_totitle(u);
    Mapped out;
    // utf8proc gives U+00DF the title case U+1E9E, which Unicode does not.
    const bool simple = title != u && c != SMALL_SHARP_S;
    if (simple || case_of(c) != Case::Lower || !has_special_upper(c, out))
        return one(title);
    if (c == SMALL_N_WITH_APOSTROPHE) return to_upper(c);
    out.cp[0] = utf8proc_totitle(out.cp[0]);
    utf8proc_int32_t& last = out.cp[out.size - 1];
    if (last == SMALL_IOTA) last = COMBINING_IOTA;
    return out;
}

Mapped to_lower(dstd::StringView s, std::size_t i, const Step& step) {
    if (step.cp == CAPITAL_I_WITH_DOT) return {{'i', COMBINING_DOT_ABOVE}, 2};
    if (step.cp == CAPITAL_SIGMA && is_final_sigma(s, i, i + step.size))
        return one(SMALL_FINAL_SIGMA);
    return one(utf8proc_tolower(static_cast<utf8proc_int32_t>(step.cp)));
}

// Calls `put(char)` for each byte of the mapped text of `s`.
template <class Put>
void map_case(CaseMap map, dstd::StringView s, Put&& put) {
    bool prev_cased = false;
    for (std::size_t i = 0; i < s.size();) {
        const Step step = step_at(s, i);
        const std::uint32_t c = step.cp;
        const bool first = i == 0;
        if (!step.valid) {
            put(static_cast<char>(c));
            prev_cased = false;
            ++i;
            continue;
        }
        Mapped out{};
        switch (map) {
            case CaseMap::Lower:
                out = to_lower(s, i, step);
                break;
            case CaseMap::Upper:
                out = to_upper(c);
                break;
            case CaseMap::Title:
                out = prev_cased ? to_lower(s, i, step) : to_title(c);
                prev_cased = case_of(c) != Case::None;
                break;
            case CaseMap::Capitalize:
                out = first ? to_title(c) : to_lower(s, i, step);
                break;
            case CaseMap::Swapcase: {
                const Case k = case_of(c);
                out = k == Case::Upper ? to_lower(s, i, step)
                      : k == Case::Lower
                          ? to_upper(c)
                          : one(static_cast<utf8proc_int32_t>(c));
                break;
            }
            case CaseMap::Casefold:
                out = to_fold(c);
                break;
        }
        for (std::size_t k = 0; k < out.size; ++k)
            dstd::utf8_encode(static_cast<std::uint32_t>(out.cp[k]), put);
        i += step.size;
    }
}

template <class Pred>
bool all_of(dstd::StringView s, Pred pred) {
    for (std::size_t i = 0; i < s.size();) {
        const Step step = step_at(s, i);
        if (!step.valid || !pred(step.cp)) return false;
        i += step.size;
    }
    return !s.empty();
}

// str.islower (`want` Lower) and str.isupper (`want` Upper): a letter of that
// case and none of another.
bool all_cased(dstd::StringView s, Case want) {
    bool seen = false;
    return all_of(s,
                  [&](std::uint32_t c) {
                      const Case k = case_of(c);
                      seen = seen || k == want;
                      return k == Case::None || k == want;
                  }) &&
           seen;
}

bool is_title(dstd::StringView s) {
    bool prev_cased = false;
    bool seen = false;
    return all_of(s,
                  [&](std::uint32_t c) {
                      const Case k = case_of(c);
                      const bool ok =
                          k == Case::None || prev_cased == (k == Case::Lower);
                      prev_cased = k != Case::None;
                      seen = seen || prev_cased;
                      return ok;
                  }) &&
           seen;
}

}  // namespace

bool is_space(std::uint32_t c) {
    return (c >= 9 && c <= 13) || (c >= 0x1C && c <= 0x20) || c == 0x85 ||
           c == 0xA0 || c == 0x1680 || (c >= 0x2000 && c <= 0x200A) ||
           c == 0x2028 || c == 0x2029 || c == 0x202F || c == 0x205F ||
           c == 0x3000;
}

bool is_decimal(std::uint32_t c) { return category(c) == UTF8PROC_CATEGORY_ND; }

bool is_alnum(std::uint32_t c) { return is_letter(c) || is_numeric(c); }

std::size_t case_size(CaseMap map, dstd::StringView s) {
    std::size_t n = 0;
    map_case(map, s, [&](char) { ++n; });
    return n;
}

void write_case(CaseMap map, dstd::StringView s, std::uint8_t* dst) {
    map_case(map, s, [&](char c) { *dst++ = static_cast<std::uint8_t>(c); });
}

bool in_class(std::int32_t cls, dstd::StringView s) {
    switch (cls) {
        case DFTU_STR_ALNUM:
            return all_of(s, is_alnum);
        case DFTU_STR_ALPHA:
            return all_of(s, is_letter);
        case DFTU_STR_DIGIT:
            return all_of(s, is_digit);
        case DFTU_STR_DECIMAL:
            return all_of(s, is_decimal);
        case DFTU_STR_NUMERIC:
            return all_of(s, is_numeric);
        case DFTU_STR_SPACE:
            return all_of(s, is_space);
        case DFTU_STR_LOWER:
            return all_cased(s, Case::Lower);
        case DFTU_STR_UPPER:
            return all_cased(s, Case::Upper);
        case DFTU_STR_TITLE:
            return is_title(s);
        default:
            return false;
    }
}

dstd::StringView strip_start(dstd::StringView s) {
    std::size_t i = 0;
    while (i < s.size()) {
        const Step step = step_at(s, i);
        if (!step.valid || !is_space(step.cp)) break;
        i += step.size;
    }
    return s.substr(i);
}

dstd::StringView strip_end(dstd::StringView s) {
    std::size_t end = s.size();
    while (end > 0) {
        const Step step = step_before(s, end);
        if (!step.valid || !is_space(step.cp)) break;
        end -= step.size;
    }
    return s.substr(0, end);
}

}  // namespace dftracer::utils::dataframe::text
