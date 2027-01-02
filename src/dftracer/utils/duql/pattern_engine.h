// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DUQL_PATTERN_ENGINE_H
#define DFTRACER_UTILS_DUQL_PATTERN_ENGINE_H

#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/pattern.h>
#include <dftracer/utils/duql/substr_simd.h>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftracer::utils::duql {

/// The rules of the text functions and the regex classes. A stored result has
/// them in its key, so a copy made under other rules is not used. The server
/// writes the same text in TraceIndex::compute_folder_fingerprint().
inline constexpr dstd::StringView TEXT_RULES = "text=unicode";

/// The outcome of one match: LIMIT when a regex reached its work limit.
enum class MatchResult : std::uint8_t { No, Yes, Limit };

namespace detail {

enum class Kind : std::uint8_t {
    Exact,
    Prefix,
    Suffix,
    Contains,
    Segments,
    Glob,
    Regex
};

enum class GlobKind : std::uint8_t { Literal, AnyRun, AnyOne };

struct GlobToken {
    GlobKind kind;
    char ch = 0;
};

struct RegexCode;

inline char fold(char c) { return dstd::to_ascii_lower(c); }

inline bool continuation(char c) {
    return (static_cast<unsigned char>(c) & 0xC0) == 0x80;
}

inline std::size_t next_char(dstd::StringView s, std::size_t i) {
    ++i;
    while (i < s.size() && continuation(s[i])) ++i;
    return i;
}

// Below this haystack length the SIMD dispatch costs more than it saves.
inline constexpr std::size_t SIMD_MIN_HAY = 64;

inline std::int64_t find(dstd::StringView hay, dstd::StringView needle,
                         bool icase) {
    if (hay.size() < SIMD_MIN_HAY) {
        if (!icase) {
            const auto at = hay.find(needle);
            return at == dstd::StringView::npos ? -1
                                                : static_cast<std::int64_t>(at);
        }
        if (needle.size() > hay.size()) return -1;
        for (std::size_t i = 0; i + needle.size() <= hay.size(); ++i) {
            std::size_t k = 0;
            while (k < needle.size() && fold(hay[i + k]) == needle[k]) ++k;
            if (k == needle.size()) return static_cast<std::int64_t>(i);
        }
        return -1;
    }
    return icase ? detail::substr_find_icase(hay, needle)
                 : detail::substr_find(hay, needle);
}

inline bool equal_at(dstd::StringView s, std::size_t at, dstd::StringView lit,
                     bool icase) {
    if (at + lit.size() > s.size()) return false;
    if (!icase) return s.compare(at, lit.size(), lit) == 0;
    for (std::size_t k = 0; k < lit.size(); ++k)
        if (fold(s[at + k]) != lit[k]) return false;
    return true;
}

}  // namespace detail

/// A compiled pattern; read-only after compile.
struct CompiledPattern {
    detail::Kind kind = detail::Kind::Exact;
    bool icase = false;
    dstd::String literal;
    // SEGMENTS: the literal pieces between `%`; GLOB: the literal runs, which
    // must all occur.
    dstd::Vector<dstd::String> segments;
    bool anchored_start = false;
    bool anchored_end = false;
    // SEGMENTS and GLOB: the tokens, letters folded when `icase`.
    dstd::Vector<detail::GlobToken> glob;
    dstd::Vector<dstd::String> required;
    dstd::SharedPtr<detail::RegexCode> regex;
};

namespace detail {

// Two-pointer wildcard match: `%` any run, `_` one UTF-8 character.
// The byte after the UTF-8 character at `i`.
inline std::size_t step_char(dstd::StringView s, std::size_t i) {
    if (static_cast<unsigned char>(s[i]) < 0x80) [[likely]]
        return i + 1;
    return next_char(s, i);
}

// Two-pointer wildcard match: `%` any run, `_` one UTF-8 character. Without
// `_` (ANY_ONE false) a restart may land on any byte: a literal never
// matches a UTF-8 continuation byte.
template <bool ICASE, bool AnyOne>
bool glob_match_t(dstd::Span<const GlobToken> toks, dstd::StringView s) {
    std::size_t si = 0, pi = 0;
    std::size_t star = dstd::StringView::npos;
    std::size_t star_si = 0;
    const std::size_t n = s.size();
    const std::size_t m = toks.size();
    while (si < n) {
        if (AnyOne && pi < m && toks[pi].kind == GlobKind::AnyOne) {
            si = step_char(s, si);
            ++pi;
        } else if (pi < m && toks[pi].kind == GlobKind::Literal &&
                   (ICASE ? fold(s[si]) : s[si]) == toks[pi].ch) {
            ++si;
            ++pi;
        } else if (pi < m && toks[pi].kind == GlobKind::AnyRun) {
            star = pi;
            star_si = si;
            ++pi;
        } else if (star != dstd::StringView::npos) {
            pi = star + 1;
            star_si = AnyOne ? step_char(s, star_si) : star_si + 1;
            si = star_si;
        } else {
            return false;
        }
    }
    while (pi < m && toks[pi].kind == GlobKind::AnyRun) ++pi;
    return pi == m;
}

inline bool glob_match(dstd::Span<const GlobToken> toks, dstd::StringView s,
                       bool icase, bool any_one) {
    if (any_one)
        return icase ? glob_match_t<true, true>(toks, s)
                     : glob_match_t<false, true>(toks, s);
    return icase ? glob_match_t<true, false>(toks, s)
                 : glob_match_t<false, false>(toks, s);
}

inline bool segments_match(const CompiledPattern& p, dstd::StringView s) {
    const auto& seg = p.segments;
    std::size_t pos = 0;
    std::size_t first = 0;
    std::size_t last = seg.size();
    if (p.anchored_start) {
        if (!equal_at(s, 0, seg.front(), p.icase)) return false;
        pos = seg.front().size();
        first = 1;
    }
    if (p.anchored_end) {
        const dstd::String& tail = seg.back();
        if (tail.size() > s.size() || s.size() - tail.size() < pos ||
            !equal_at(s, s.size() - tail.size(), tail, p.icase))
            return false;
        s = s.substr(0, s.size() - tail.size());
        last = seg.size() - 1;
    }
    for (std::size_t i = first; i < last; ++i) {
        const auto at = find(s.substr(pos), seg[i], p.icase);
        if (at < 0) return false;
        pos += static_cast<std::size_t>(at) + seg[i].size();
    }
    return true;
}

/// Shortest value, in bytes, that a Vectorscan-backed regex scans with
/// Vectorscan; shorter values stay on PCRE2.
inline constexpr std::size_t HS_MIN_VALUE = 256;

MatchResult match_regex(const CompiledPattern& p, dstd::StringView s);

// Strict UTF-8: no overlong forms, surrogates, or code points past U+10FFFF.
bool valid_utf8(dstd::StringView s);

// The PCRE2 path alone, bypassing Vectorscan; for tests.
MatchResult match_regex_pcre2(const CompiledPattern& p, dstd::StringView s);

}  // namespace detail

/// Safe from any thread; a compiled pattern is read-only.
inline MatchResult match(const CompiledPattern& p, dstd::StringView s) {
    using detail::Kind;
    auto yes = [](bool b) { return b ? MatchResult::Yes : MatchResult::No; };
    switch (p.kind) {
        case Kind::Exact:
            return yes(s.size() == p.literal.size() &&
                       detail::equal_at(s, 0, p.literal, p.icase));
        case Kind::Prefix:
            return yes(detail::equal_at(s, 0, p.literal, p.icase));
        case Kind::Suffix:
            return yes(s.size() >= p.literal.size() &&
                       detail::equal_at(s, s.size() - p.literal.size(),
                                        p.literal, p.icase));
        case Kind::Contains:
            return yes(detail::find(s, p.literal, p.icase) >= 0);
        case Kind::Segments:
            // A short string is cheaper to walk than to search part by part.
            if (s.size() < detail::SIMD_MIN_HAY)
                return yes(detail::glob_match(p.glob, s, p.icase, false));
            return yes(detail::segments_match(p, s));
        case Kind::Glob:
            // On a long string, rule out a missing literal part before the
            // character-by-character glob.
            if (s.size() >= detail::SIMD_MIN_HAY)
                for (const auto& seg : p.segments)
                    if (detail::find(s, seg, p.icase) < 0)
                        return MatchResult::No;
            return yes(detail::glob_match(p.glob, s, p.icase, true));
        case Kind::Regex:
            break;
    }
    return detail::match_regex(p, s);
}

/// A pattern that failed to compile: the reason and its byte offset in the
/// pattern text.
struct PatternError {
    dstd::String message;
    std::size_t offset = 0;
};

using PatternPtr = dstd::SharedPtr<const CompiledPattern>;
using PatternResult = dftracer::utils::dstd::Expected<PatternPtr, PatternError>;

/// SQL LIKE over the whole string: `%` any run (newlines included), `_` one
/// UTF-8 character; `escape` makes `c%`, `c_` and `cc` literal. `icase` folds
/// ASCII letters.
PatternResult compile_like(dstd::StringView pattern, bool icase,
                           dstd::Optional<char> escape);

/// Whether `text` occurs in the string; `icase` folds ASCII letters.
PatternResult compile_contains(dstd::StringView text, bool icase);

/// A regex in the duql dialect, searched anywhere in the string, or matched
/// against the whole string when `whole`. `icase` ignores case (Unicode).
/// The classes (`\w`, `\d`, `\s`, `\b`, POSIX) are Unicode too. With `bytes`
/// a character is one byte, and the case and the classes are ASCII.
PatternResult compile_regex(dstd::StringView pattern, bool icase,
                            bool whole = false, bool bytes = false);

/// `p` for the values of a Binary column: a regex compiled with `bytes`, and
/// any other pattern as it is. It lives as long as `p`; null when the regex has
/// no byte form, such as `\x{100}`. Safe from any thread.
const CompiledPattern* bytes_pattern(const CompiledPattern& p);

/// Capture `group` (0 = the whole match) of the first match of a regex into
/// `out`; NO when nothing matches or the group took no part.
MatchResult extract(const CompiledPattern& p, dstd::StringView s,
                    std::size_t group, dstd::StringView& out);

/// The capture `group` (0 = the whole match) of every non-overlapping match of
/// a regex, in order; empty text for a group that took no part. Stops at LIMIT.
/// As Python's re, a match that is not empty can follow an empty one at the
/// same place. The same matches as regex_replace.
MatchResult findall(const CompiledPattern& p, dstd::StringView s,
                    std::size_t group,
                    const dstd::Function<void(dstd::StringView)>& fn);

/// The plain string test a pattern reduces to, for callers that inline it
/// in a loop over many strings. `text` is ASCII-folded when `icase`, and
/// lives as long as the pattern.
struct LiteralTest {
    enum class Op : std::uint8_t { Equals, StartsWith, EndsWith, Contains };
    Op op;
    dstd::StringView text;
    bool icase;
};

/// The literal test of `p`, or nullopt when it needs the matcher.
dstd::Optional<LiteralTest> literal_test(const CompiledPattern& p);

/// Capture groups of a regex; 0 for the other kinds.
std::size_t capture_count(const CompiledPattern& p);

/// The named groups of a regex as (group number, name), in group-number
/// order; empty for the other kinds.
dstd::Vector<dstd::Pair<std::size_t, dstd::String>> capture_names(
    const CompiledPattern& p);

/// A replacement template compiled against one pattern: literal text and
/// group references. Valid for that pattern only.
struct Substitution {
    struct Piece {
        dstd::String text;
        std::size_t group = 0;
        bool is_group = false;
    };
    dstd::Vector<Piece> pieces;
};

/// Compile `to`: `$n` and `${n}` insert group n, `${name}` a named group,
/// `$$` a dollar sign. A non-regex pattern, an unknown group or name, and a
/// `$` followed by anything else are errors whose offset is in `to`.
dftracer::utils::dstd::Expected<Substitution, PatternError>
compile_substitution(const CompiledPattern& p, dstd::StringView to);

/// Gives `add` the text of `s` with every non-overlapping match of a regex
/// replaced, a piece at a time from left to right; a group that took no part
/// inserts nothing. After NO the text is `s`; after LIMIT it is not complete.
MatchResult regex_replace(const CompiledPattern& p, const Substitution& sub,
                          dstd::StringView s,
                          dstd::FunctionRef<void(dstd::StringView)> add);

/// Case-sensitive literals every match contains (empty when none is known).
const dstd::Vector<dstd::String>& required_literals(const CompiledPattern& p);

}  // namespace dftracer::utils::duql

#endif  // DFTRACER_UTILS_DUQL_PATTERN_ENGINE_H
